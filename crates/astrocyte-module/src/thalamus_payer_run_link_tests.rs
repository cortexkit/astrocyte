use super::{sql, ThalamusPayerSource};
use crate::refresher::{
    harness_drain::HarnessSource,
    thalamus_payer_join::{PayerReads, WaitQueue, WaitingCall},
};
use crate::state::{test_state, CallDelivery, SharedState};
use crate::test_support::{
    record_run_event_for_test,
    thalamus_payer::{insert_recorded_row, open_store},
};
use astrocyte_core::{
    execution,
    run_event::{Kind, RunEvent, Runner},
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::Path;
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

pub(crate) fn seed_frozen_end_examples(home: &Path) -> (Connection, Value) {
    let store = open_store(home);
    let sample = sample();
    schema_two(&store);
    add_link_columns(&store);
    seed(&store, &sample);
    for row in sample["payer_record"].as_array().unwrap() {
        set_link(&store, row);
    }
    (store, sample)
}

pub(crate) fn append_run_link(store: &Connection, row: &Value) {
    insert_recorded_row(store, row);
    set_link(store, row);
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
        requires_payer_usage: false,
    };
    state
        .ordered_write(|tx| {
            let result = WaitQueue::default().resolve_in_tx(
                tx,
                harness,
                &[call],
                AT,
                false,
                PayerReads::Excluded,
            )?;
            assert!(result.next.is_empty());
            let [request] = <[_; 1]>::try_from(result.ready).expect("one transcript call");
            assert_eq!(request.auth_selection.as_deref(), Some("cred-1"));
            state
                .record_call_in_tx(tx, &request, AT, CallDelivery::Transcript)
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
    let mut valuations = astrocyte_core::report::valuation::ValuationMaintenance::default();
    crate::refresher::summaries::valuation_tick(
        &state,
        &mut valuations,
        &STOP,
        std::time::Duration::from_secs(10),
    );

    const MIRROR: &str = "SELECT * FROM thalamus_payer_record ORDER BY seq";
    const HOURS: &str = "SELECT hour_number,revision FROM summary_atom_hour ORDER BY hour_number";
    const DIRTY: &str = "SELECT hour_number FROM valuation_run_dirty_hour ORDER BY hour_number";
    const ATTRIBUTION: &str =
        "SELECT hour_number,revision FROM attribution_hour ORDER BY hour_number";
    const CURSOR: &str = "SELECT through_seq,link_through_seq FROM thalamus_payer_cursor";
    let mirror = rows(&state, MIRROR);
    assert_eq!(mirror.len(), 3);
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

fn antigravity_sample() -> (Value, Value) {
    let directory =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/thalamus-antigravity-on-v1");
    let manifest = std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "5b0873fe23be88dbf9951f4636c94b3879ab12239a18d0241e3e9b8e8557c804"
    );
    for line in manifest.lines() {
        let (expected, file) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(directory.join(file)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{file}");
    }
    let read =
        |file| serde_json::from_slice(&std::fs::read(directory.join(file)).unwrap()).unwrap();
    (read("payer-declaration.json"), read("payer-usage-row.json"))
}

fn rowless_measurements(state: &SharedState) -> Vec<Vec<rusqlite::types::Value>> {
    rows(
        state,
        "SELECT e.producer_ref,m.role,m.unit,m.kind,m.source,m.quantity_units,m.quantity_exponent,
                x.event_key IS NOT NULL
         FROM usage_event e JOIN measurement m USING(event_key)
         LEFT JOIN measurement_estimate x USING(event_key,role,unit)
         ORDER BY e.producer_ref,m.role,m.unit",
    )
}

fn token_row(
    attempt: &str,
    role: &str,
    source: &str,
    count: i64,
    estimated: bool,
) -> Vec<rusqlite::types::Value> {
    let mut row = expected_text(&[attempt, role, "token", "billed", source]);
    row.extend([count, 0, i64::from(estimated)].map(rusqlite::types::Value::Integer));
    row
}

#[test]
fn thalamus_payer_antigravity_records_attempts_and_links_runs() {
    const ATTEMPT: &str = "f5216bb6-3774-4d24-8735-c39456e9c168";
    let (declaration, main) = antigravity_sample();
    let synthetic = |attempt, kind, outcome, usage| {
        let mut row = main.clone();
        row["attempt_id"] = json!(attempt);
        row["request_kind"] = json!(kind);
        row["outcome"] = json!(outcome);
        row["usage_json"] = json!(usage);
        row["admission_id"] = Value::Null;
        row["turn_id"] = json!(format!("{attempt}-turn"));
        row["run_id"] = json!(format!("{attempt}-run"));
        row
    };
    let cut = synthetic(
        "cut",
        "main",
        "cut",
        r#"{"usage":{"input_tokens":8,"output_tokens":5},"estimated":["output_tokens"]}"#,
    );
    let failed = synthetic("failed", "main", "failed", r#"{"usage":{}}"#);
    let title = synthetic(
        "title",
        "title",
        "completed",
        r#"{"usage":{"input_tokens":6,"output_tokens":1}}"#,
    );

    let home = tempfile::tempdir().unwrap();
    let source = ThalamusPayerSource::from_data_home(home.path().to_owned());
    let store = open_store(home.path());
    let state = test_state();
    schema_two(&store);
    add_link_columns(&store);
    let fixture = json!({"payer_session":[declaration],"payer_record":[main,cut,failed,title]});
    seed(&store, &fixture);
    for row in fixture["payer_record"].as_array().unwrap() {
        set_link(&store, row);
        store
            .execute(
                "UPDATE payer_record SET admission_id=?2 WHERE attempt_id=?1",
                params![
                    row["attempt_id"].as_str().unwrap(),
                    row["admission_id"].as_str()
                ],
            )
            .unwrap();
    }
    source.drain_for_health(&state, AT, &STOP).unwrap();

    assert_eq!(
        rows(
            &state,
            "SELECT producer_ref,terminal_status FROM usage_event ORDER BY producer_ref"
        ),
        [
            expected_text(&["cut", "cut"]),
            expected_text(&[ATTEMPT, "completed"]),
            expected_text(&["failed", "failed"]),
            expected_text(&["title", "completed"]),
        ]
    );
    assert_eq!(
        rows(
            &state,
            "SELECT e.producer,e.producer_lineage,e.session,e.harness,e.runner,e.work_class,
                    e.provider,e.model,e.auth_selection,e.account_ref,e.charge_basis,e.vendor_request_id
             FROM usage_event e JOIN thalamus_payer_record p ON p.attempt_id=e.producer_ref
             WHERE p.request_kind='main' AND p.outcome='completed'",
        ),
        [expected_text(&[
            "thalamus-harness", "demo-native-session", "demo-native-session", "antigravity",
            "thalamus", "prefrontal-core", "google", "antigravity-gemini-4-neon", "demo-credential",
            "demo-account", "unknown", "demo-request",
        ])]
    );
    assert_eq!(
        rowless_measurements(&state),
        [
            token_row("cut", "input", "usage.input_tokens", 8, false),
            token_row("cut", "output", "usage.output_tokens", 5, true),
            token_row(ATTEMPT, "cache_read", "usage.cached_input_tokens", 3, false),
            token_row(ATTEMPT, "input", "usage.input_tokens", 7, false),
            token_row(ATTEMPT, "output", "usage.output_tokens", 2, false),
            token_row(ATTEMPT, "reasoning", "usage.reasoning_tokens", 4, false),
            token_row("title", "input", "usage.input_tokens", 6, false),
            token_row("title", "output", "usage.output_tokens", 1, false),
        ]
    );
    assert_eq!(
        crate::refresher::price_unpriced_events(&state, AT, &STOP).unwrap(),
        0
    );
    assert!(rows(&state, "SELECT 1 FROM priced_charge").is_empty());
    let [id] = <[_; 1]>::try_from(rows(&state,
        "SELECT e.event_id FROM usage_event e JOIN thalamus_payer_record p ON p.attempt_id=e.producer_ref
         WHERE p.request_kind='main' AND p.outcome='completed'"
    )).unwrap();
    let rusqlite::types::Value::Text(id) = &id[0] else {
        panic!("expected a text event ID");
    };
    let explain =
        crate::ops::dispatch(&state, "spend.charge.explain", json!({"event_id":id})).unwrap();
    let measurements = explain["measurements"].as_array().unwrap();
    assert_eq!(measurements.len(), 4);
    for measurement in measurements {
        assert_eq!(measurement["charges"], json!([]));
        assert_eq!(measurement["derived_charge"]["outcome"], "unpriced");
        assert_eq!(
            measurement["derived_charge"]["unpriced_reason"],
            "charge_basis_unknown"
        );
    }
    assert_antigravity_runs_detail(&state, ATTEMPT);
}

fn assert_antigravity_runs_detail(state: &SharedState, attempt: &str) {
    let computer = "00000000000000000000000000000001";
    state.identify_budget_computer(Some(computer.parse().unwrap()));
    record_run_event_for_test(
        state,
        &RunEvent {
            event_key: "antigravity-turn-started",
            runner: Runner::Thalamus {
                turn_id: "demo-run",
                harness: "antigravity",
                ended_at_ms: None,
            },
            kind: Kind::Started,
            session_ref: "demo-bound-session",
            epoch: None,
            seq: None,
            at_ms: 900,
            terminal: None,
            error_class: None,
            body: b"antigravity-turn-started",
        },
    );
    state
        .ordered_write(|tx| Ok(((), execution::drain_batch(tx)? != 0)))
        .unwrap();
    let key =
        json!({"computer":computer,"kind":"run","id":{"runner":"thalamus","turn_id":"demo-run"}});
    let detail = crate::ops::dispatch_with_clock(
        state,
        crate::ops::OP_RUNS_DETAIL,
        json!({"v":2,"key":key}),
        || AT,
    )
    .unwrap();
    assert_eq!(detail["row"]["key"], key);
    assert_eq!(detail["row"]["transcript"]["host_harness"], "antigravity");
    assert_eq!(
        detail["row"]["transcript"]["host_session"],
        "demo-native-session"
    );
    assert_eq!(detail["row"]["transcript"]["run_id"], "demo-run");
    let items = detail["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["step_ref"], attempt);
    assert_eq!(items[0]["provider"], "google");
    assert_eq!(items[0]["model"], "antigravity-gemini-4-neon");
}

#[test]
fn thalamus_payer_rowless_estimates_preserve_unmarked_opencode_usage() {
    let home = tempfile::tempdir().unwrap();
    let source = ThalamusPayerSource::from_data_home(home.path().to_owned());
    let store = open_store(home.path());
    let state = test_state();
    let sample = sample();
    let worker = &sample["payer_record"][1];
    let mut marked = worker.clone();
    let mut usage: Value = serde_json::from_str(worker["usage_json"].as_str().unwrap()).unwrap();
    usage["estimated"] = json!(["output_tokens"]);
    marked["usage_json"] = json!(usage.to_string());
    marked["attempt_id"] = json!("stopped-resend");
    seed(
        &store,
        &json!({"payer_session":sample["payer_session"],"payer_record":[worker,marked]}),
    );
    source.drain_for_health(&state, AT, &STOP).unwrap();

    let expected = [
        ("sample-worker-first-send", false),
        ("stopped-resend", true),
    ]
    .into_iter()
    .flat_map(|(attempt, marked)| {
        [
            token_row(
                attempt,
                "cache_read",
                "usage.cached_input_tokens",
                8192,
                false,
            ),
            token_row(attempt, "cache_write", "usage.cache_write_tokens", 0, false),
            token_row(attempt, "input", "usage.input_tokens", 96, false),
            token_row(attempt, "output", "usage.output_tokens", 16, marked),
        ]
    })
    .collect::<Vec<_>>();
    assert_eq!(rowless_measurements(&state), expected);
}

/// The lookup runs for every linked Claude Code response, so it must seek the few
/// calls inside this one, whatever the number of the producer's calls.
#[test]
fn the_calls_inside_a_response_are_found_by_one_seek() {
    let state = test_state();
    let plan = rows(
        &state,
        &format!(
            "EXPLAIN QUERY PLAN {}",
            super::RECORDED_PARTS_SQL.replace("?1", "'req'")
        ),
    );
    let [step] = &plan[..] else {
        panic!("more than one step: {plan:?}");
    };
    let rusqlite::types::Value::Text(step) = &step[3] else {
        panic!("a plan step is text: {step:?}");
    };
    assert!(
        step.contains("USING COVERING INDEX sqlite_autoindex_usage_event_")
            && step.ends_with(
                "(producer=? AND producer_lineage=? AND producer_ref>? AND producer_ref<?)"
            ),
        "{step}"
    );
}
