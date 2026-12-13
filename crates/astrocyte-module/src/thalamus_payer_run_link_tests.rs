use super::{sql, ThalamusPayerSource};
use crate::refresher::{
    harness_drain::HarnessSource,
    thalamus_payer_join::{WaitQueue, WaitingCall},
};
use crate::state::{test_state, SharedState};
use crate::test_support::thalamus_payer::{insert_recorded_row, open_store};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::sync::atomic::AtomicBool;

const SAMPLE: &str = include_str!("../test-vectors/thalamus-payer-runs-v1/payer-turns.json");
const AT: i64 = 10_000;
static STOP: AtomicBool = AtomicBool::new(false);

fn sample() -> Value {
    serde_json::from_str(SAMPLE).unwrap()
}

fn schema_two(store: &Connection) {
    store
        .execute_batch(
            "ALTER TABLE payer_record ADD COLUMN admission_id TEXT;
             UPDATE payer_meta SET value='2' WHERE key='schema_version';",
        )
        .unwrap();
}

fn add_link_columns(store: &Connection) {
    // The column order is deliberately the reverse of the sample writer's.
    store
        .execute_batch(
            "ALTER TABLE payer_record ADD COLUMN turn_id TEXT;
             ALTER TABLE payer_record ADD COLUMN run_id TEXT;",
        )
        .unwrap();
}

fn seed(store: &Connection, sample: &Value) {
    for session in sample["payer_session"].as_array().unwrap() {
        store
            .execute(
                "INSERT INTO payer_session VALUES (?1,?2,?3,?4)",
                params![
                    session["harness"].as_str().unwrap(),
                    session["session"].as_str().unwrap(),
                    session["owner_principal"].as_str().unwrap(),
                    session["declared_at_ms"].as_i64().unwrap(),
                ],
            )
            .unwrap();
    }
    for row in sample["payer_record"].as_array().unwrap() {
        insert_recorded_row(store, row);
    }
}

fn set_link(store: &Connection, row: &Value) {
    store
        .execute(
            "UPDATE payer_record SET turn_id=?2,run_id=?3 WHERE attempt_id=?1",
            params![
                row["attempt_id"].as_str().unwrap(),
                row["turn_id"].as_str(),
                row["run_id"].as_str(),
            ],
        )
        .unwrap();
}

fn transcript_call(state: &SharedState, row: &Value, owner_session: &str, at: i64) {
    let harness = row["harness"].as_str().unwrap();
    let call = WaitingCall {
        request: serde_json::from_value(json!({
            "producer": harness, "producer_ref": row["step_ref"], "session": owner_session,
            "provider": row["provider"], "model": row["model"],
            "occurred_at_ms": at, "charge_basis": "unknown",
            "measurements": [{"role":"cache_write","unit":"token","kind":"billed",
                              "source":"transcript","quantity_units":24576,"quantity_exponent":0}]
        }))
        .unwrap(),
        completed_at_ms: Some(at),
        native_session: row["session"].as_str().map(str::to_owned),
        pi_location: None,
    };
    state
        .ordered_write(|tx| {
            let result = WaitQueue::default().resolve_in_tx(tx, harness, &[call], AT, false)?;
            assert!(result.next.is_empty());
            let [request] = <[_; 1]>::try_from(result.ready).expect("one transcript call");
            assert_eq!(request.auth_selection.as_deref(), Some("cred-1"));
            state
                .record_read_event_in_tx(tx, &request, AT)
                .map_err(|error| format!("record transcript call: {error:?}"))?;
            Ok(((), true))
        })
        .unwrap();
}

fn rows(state: &SharedState, sql_text: &str) -> Vec<Vec<rusqlite::types::Value>> {
    state
        .with_conn(|conn| {
            let mut statement = conn.prepare(sql_text).map_err(sql)?;
            let width = statement.column_count();
            let values = statement
                .query_map([], |row| (0..width).map(|i| row.get(i)).collect())
                .map_err(sql)?
                .collect::<rusqlite::Result<_>>()
                .map_err(sql)?;
            Ok(values)
        })
        .unwrap()
}

const ATTEMPT_LINKS: &str =
    "SELECT attempt_id,turn_id,run_id FROM thalamus_payer_run_link ORDER BY attempt_id";
const CALL_LINKS: &str =
    "SELECT e.producer_ref,e.session,l.runner,l.turn_id,l.run_id FROM usage_event AS e
     LEFT JOIN thalamus_payer_call_run AS l ON l.event_key=e.event_key ORDER BY e.producer_ref";

fn expected_text(row: &[&str]) -> Vec<rusqlite::types::Value> {
    row.iter().map(|text| (*text).to_owned().into()).collect()
}

#[test]
fn thalamus_payer_run_links_replay_frozen_head_and_worker_attempts() {
    let home = tempfile::tempdir().unwrap();
    let source = ThalamusPayerSource::from_data_home(home.path().to_owned());
    let store = open_store(home.path());
    let state = test_state();
    let sample = sample();
    let [head, retry, worker] =
        <&[_; 3]>::try_from(sample["payer_record"].as_array().unwrap().as_slice()).unwrap();
    let head_turn = sample["turns"][0]["events"][0]["turn_id"].as_str().unwrap();
    let worker_turn = sample["turns"][1]["events"][0]["turn_id"].as_str().unwrap();

    schema_two(&store);
    add_link_columns(&store);
    seed(&store, &sample);
    for row in [head, retry, worker] {
        set_link(&store, row);
    }
    source.drain_for_health(&state, AT, &STOP).unwrap();
    transcript_call(&state, head, "bound-head-conversation", 1000);
    transcript_call(&state, worker, "ses_sample_worker", 1000);

    assert_eq!(
        rows(&state, ATTEMPT_LINKS),
        [
            expected_text(&["sample-head-attempt", head_turn, "run_sample_head"]),
            expected_text(&["sample-worker-attempt", worker_turn, "run_sample_worker"]),
            expected_text(&["sample-worker-first-send", worker_turn, "run_sample_worker"]),
        ]
    );
    assert_eq!(
        rows(&state, CALL_LINKS),
        [
            expected_text(&[
                "entry_sample_worker",
                "ses_sample_worker",
                "thalamus",
                worker_turn,
                "run_sample_worker"
            ]),
            expected_text(&[
                "pi:response:msg_sample-head-attempt",
                "bound-head-conversation",
                "thalamus",
                head_turn,
                "run_sample_head"
            ]),
            expected_text(&[
                "sample-worker-first-send",
                "ses_sample_worker",
                "thalamus",
                worker_turn,
                "run_sample_worker"
            ]),
        ]
    );
    assert_eq!(
        store
            .query_row(
                "SELECT value FROM payer_meta WHERE key='schema_version'",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "2"
    );
}

fn v1_sessions(state: &SharedState) -> Value {
    crate::ops::dispatch_with_clock(
        state,
        crate::ops::OP_RUNS_LIST,
        json!({"from_ms":-3_600_000,"to_ms":7_200_000}),
        || AT,
    )
    .unwrap()
}

#[test]
fn thalamus_payer_run_links_fill_already_mirrored_rows_and_dirty_only_linked_hours() {
    use rusqlite::types::Value::{Integer, Null};

    let home = tempfile::tempdir().unwrap();
    let source = ThalamusPayerSource::from_data_home(home.path().to_owned());
    let store = open_store(home.path());
    let state = test_state();
    state.acknowledge_module_hello();
    let sample = sample();
    let [head, retry, worker] =
        <&[_; 3]>::try_from(sample["payer_record"].as_array().unwrap().as_slice()).unwrap();

    schema_two(&store);
    seed(&store, &sample);
    source.drain_for_health(&state, AT, &STOP).unwrap();
    transcript_call(&state, head, "bound-head-conversation", -1);
    transcript_call(&state, worker, "ses_sample_worker", 3_600_001);
    let mut atoms = astrocyte_core::report::AtomMaintenance::default();
    crate::refresher::summaries::atom_tick(
        &state,
        &mut atoms,
        &STOP,
        std::time::Duration::from_secs(1),
    );

    const MIRROR: &str = "SELECT * FROM thalamus_payer_record ORDER BY seq";
    const HOURS: &str = "SELECT hour_number,revision FROM summary_atom_hour ORDER BY hour_number";
    const DIRTY: &str = "SELECT hour_number FROM summary_atom_dirty_hour ORDER BY hour_number";
    const ATTRIBUTION: &str =
        "SELECT hour_number,revision FROM attribution_hour ORDER BY hour_number";
    const CURSOR: &str = "SELECT through_seq,link_through_seq FROM thalamus_payer_cursor";
    let mirror = rows(&state, MIRROR);
    assert_eq!(mirror.len(), 3);
    let sessions = v1_sessions(&state);
    assert_eq!(sessions["totals"]["steps"], 2);
    let calls = rows(&state, "SELECT * FROM usage_event ORDER BY event_key");
    assert!(rows(&state, ATTEMPT_LINKS).is_empty());
    assert_eq!(rows(&state, CURSOR), [vec![Integer(3), Null]]);
    const EXECUTIONS: &str = "SELECT k.name,s.value FROM execution e
        JOIN execution_local_id k ON k.local_id=e.execution_id
        JOIN summary_value s ON s.value_id=e.start_source ORDER BY k.name";
    const REVISION: &str = "SELECT revision FROM execution_revision";
    assert!(rows(&state, EXECUTIONS).is_empty());
    assert_eq!(rows(&state, REVISION), [vec![Integer(0)]]);
    let before = rows(&state, HOURS);
    assert_eq!(before.len(), 3);
    assert!(rows(&state, DIRTY).is_empty());
    let attribution = rows(&state, ATTRIBUTION);

    add_link_columns(&store);
    for row in [head, retry, worker] {
        set_link(&store, row);
    }
    store
        .execute("DELETE FROM payer_record WHERE seq=2", [])
        .unwrap();
    source.drain_for_health(&state, AT + 1, &STOP).unwrap();
    assert_eq!(rows(&state, CURSOR), [vec![Integer(3), Integer(3)]]);
    assert_eq!(rows(&state, ATTEMPT_LINKS).len(), 2);
    let linked = rows(&state, CALL_LINKS);
    assert_eq!(linked.len(), 3);
    assert_eq!(
        linked[0][3],
        worker["turn_id"].as_str().unwrap().to_owned().into()
    );
    assert_eq!(
        linked[1][3],
        head["turn_id"].as_str().unwrap().to_owned().into()
    );
    assert_eq!(linked[2][2..], [Null, Null, Null]);
    assert_eq!(
        rows(&state, EXECUTIONS),
        [
            expected_text(&[head["turn_id"].as_str().unwrap(), "first_call"]),
            expected_text(&[worker["turn_id"].as_str().unwrap(), "first_call"]),
        ]
    );
    assert_eq!(rows(&state, REVISION), [vec![Integer(1)]]);

    let after = rows(&state, HOURS);
    for (old, new) in before.iter().zip(&after) {
        let [Integer(hour), Integer(revision)] = old[..] else {
            panic!("expected hour and revision")
        };
        assert_eq!(
            *new,
            [Integer(hour), Integer(revision + i64::from(hour != 0))]
        );
    }
    assert_eq!(after.len(), before.len());
    assert_eq!(rows(&state, DIRTY), [vec![Integer(-1)], vec![Integer(1)]]);
    assert_eq!(rows(&state, ATTRIBUTION), attribution);

    // A restart and another full drain must not redirty an already linked hour.
    let restarted = ThalamusPayerSource::from_data_home(home.path().to_owned());
    restarted.drain_for_health(&state, AT + 2, &STOP).unwrap();
    assert_eq!(rows(&state, HOURS), after);
    assert_eq!(rows(&state, DIRTY), [vec![Integer(-1)], vec![Integer(1)]]);
    assert_eq!(rows(&state, CALL_LINKS), linked);
    assert_eq!(rows(&state, MIRROR), mirror);
    assert_eq!(rows(&state, REVISION), [vec![Integer(1)]]);
    assert_eq!(
        rows(&state, "SELECT * FROM usage_event ORDER BY event_key"),
        calls
    );
    assert_eq!(v1_sessions(&state), sessions);

    state.with_conn(|conn| {
        for sql_text in [
            "UPDATE thalamus_payer_run_link SET run_id='different'",
            "DELETE FROM thalamus_payer_run_link",
            "INSERT OR REPLACE INTO thalamus_payer_run_link VALUES ('sample-head-attempt','wrong-turn',NULL)",
        ] {
            let error = conn.execute(sql_text, []).unwrap_err();
            assert!(error.to_string().contains("append-only"), "{error}");
        }
        Ok(())
    }).unwrap();
}

#[test]
fn thalamus_payer_run_links_cover_each_rowless_model_and_claude_step() {
    let home = tempfile::tempdir().unwrap();
    let source = ThalamusPayerSource::from_data_home(home.path().to_owned());
    let store = open_store(home.path());
    let state = test_state();
    let mut sample = sample();
    sample["payer_session"][0]["harness"] = json!("claude-code");
    let rows_to_seed = sample["payer_record"].as_array_mut().unwrap();
    rows_to_seed.pop();
    rows_to_seed[0]["harness"] = json!("claude-code");
    rows_to_seed[0]["step_ref"] = json!("claude-step");
    rows_to_seed[1]["usage_json"] = json!(
        r#"{"usage_by_model":[{"model_used":"one","usage":{"input_tokens":1}},{"model_used":"two","usage":{"input_tokens":2}}]}"#
    );

    schema_two(&store);
    add_link_columns(&store);
    seed(&store, &sample);
    let head = &sample["payer_record"][0];
    let worker = &sample["payer_record"][1];
    set_link(&store, head);
    set_link(&store, worker);
    source.drain_for_health(&state, AT, &STOP).unwrap();
    transcript_call(&state, head, "bound-claude-conversation", 1000);

    let head_turn = head["turn_id"].as_str().unwrap();
    let worker_turn = worker["turn_id"].as_str().unwrap();
    assert_eq!(
        rows(&state, CALL_LINKS),
        [
            expected_text(&[
                "claude-step",
                "bound-claude-conversation",
                "thalamus",
                head_turn,
                "run_sample_head"
            ]),
            expected_text(&[
                "sample-worker-first-send#1",
                "ses_sample_worker",
                "thalamus",
                worker_turn,
                "run_sample_worker"
            ]),
            expected_text(&[
                "sample-worker-first-send#2",
                "ses_sample_worker",
                "thalamus",
                worker_turn,
                "run_sample_worker"
            ]),
        ]
    );
}
