use super::{ThalamusPayerSource, SOURCE_KEY};
use crate::ops::{budget_verdict_for_module_with_clock, dispatch_with_clock, OP_LIMITS_STATUS};
use crate::refresher::{
    harness_drain::{DrainMode, HarnessSource},
    opencode_follow::{Follower, Outcome, ReadOptions, StoreHome},
    opencode_thalamus_source,
};
use crate::state::{leased_test_state, test_state, SharedState};
use crate::test_support::thalamus_payer::{insert_recorded_row, open_store};
use astrocyte_readers::sessions::opencode_rows::Layout;
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::atomic::AtomicBool;

const README: &str = include_str!("../test-vectors/thalamus-payer-schema-v2-1212/README.md");
const CHECKSUMS: &str = include_str!("../test-vectors/thalamus-payer-schema-v2-1212/SHA256SUMS");
const SCHEMA_ONE_ROW: &str =
    include_str!("../test-vectors/thalamus-payer-schema-v2-1212/schema-one-row.sql");
const PAYER_RECORDS: &str =
    include_str!("../test-vectors/thalamus-payer-schema-v2-1212/payer-records.json");
const AT: i64 = 10_000;
const ADMISSION: &str = "placement-for-hold";
const ESTIMATE: i64 = 3_000;
const PRICE: i64 = 3_000;
static STOP: AtomicBool = AtomicBool::new(false);

#[test]
fn thalamus_payer_schema_two_samples_match_upstream_checksums() {
    assert_eq!(
        format!("{:x}", Sha256::digest(CHECKSUMS)),
        "1c39ac62356a2398e9f2914e4dc66257c058d754d5199a5a5feb53bb411063af"
    );
    for (name, sample) in [
        ("README.md", README),
        ("schema-one-row.sql", SCHEMA_ONE_ROW),
        ("payer-records.json", PAYER_RECORDS),
    ] {
        let actual = format!("{:x}  {name}", Sha256::digest(sample));
        assert!(CHECKSUMS.lines().any(|line| line == actual), "{actual}");
    }
}

fn samples() -> Value {
    serde_json::from_str(PAYER_RECORDS).unwrap()
}

pub(super) fn upgrade(store: &Connection, version: &str) {
    store
        .execute_batch("ALTER TABLE payer_record ADD COLUMN admission_id TEXT")
        .unwrap();
    store
        .execute(
            "UPDATE payer_meta SET value=?1 WHERE key='schema_version'",
            [version],
        )
        .unwrap();
}

pub(super) fn insert_schema_two_row(store: &Connection, row: &Value) {
    insert_recorded_row(store, row);
    assert_eq!(
        store
            .execute(
                "UPDATE payer_record SET admission_id=?1 WHERE attempt_id=?2",
                params![
                    row["admission_id"].as_str(),
                    row["attempt_id"].as_str().unwrap()
                ],
            )
            .unwrap(),
        1
    );
}

fn mirrored_records(state: &SharedState) -> Value {
    state
        .with_conn(|conn| {
            let mut rows = conn
                .prepare(
                    "SELECT json_object('seq',seq,'attempt_id',attempt_id,'harness',harness,
                        'session',session,'request_kind',request_kind,'step_ref',step_ref,
                        'recorded_at_ms',recorded_at_ms,'provider',provider,'model',model,
                        'charge_basis',charge_basis,'auth_selection',auth_selection,
                        'account_ref',account_ref,'outcome',outcome,
                        'provider_request_id',provider_request_id,
                        'provider_response_id',provider_response_id,'usage_json',usage_json,
                        'admission_id',admission_id)
                     FROM thalamus_payer_record ORDER BY seq",
                )
                .map_err(|e| e.to_string())?;
            let records = rows
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| e.to_string())?
                .map(|row| serde_json::from_str(&row.unwrap()).unwrap())
                .collect();
            Ok(Value::Array(records))
        })
        .unwrap()
}

#[test]
fn thalamus_payer_schema_two_reads_both_pinned_rows_and_schema_one_still_reads() {
    let home = tempfile::tempdir().unwrap();
    let store = open_store(home.path());
    let source = ThalamusPayerSource::from_data_home(home.path().to_owned());
    let pinned = samples();
    let rows = pinned["payer_record"].as_array().unwrap();
    store.execute_batch(SCHEMA_ONE_ROW).unwrap();

    let schema_one = test_state();
    source.drain_for_health(&schema_one, AT, &STOP).unwrap();
    assert_eq!(mirrored_records(&schema_one), json!([rows[0]]));

    upgrade(&store, pinned["schema_version"].as_str().unwrap());
    insert_schema_two_row(&store, &rows[1]);
    let schema_two = test_state();
    source.drain_for_health(&schema_two, AT, &STOP).unwrap();
    assert_eq!(mirrored_records(&schema_two), pinned["payer_record"]);
}

fn payer_store(home: &Path) -> (Connection, ThalamusPayerSource) {
    let store = open_store(home);
    upgrade(&store, "2");
    store
        .execute(
            "INSERT INTO payer_session VALUES ('opencode','ses_1','owner-a',?1)",
            [AT - 1],
        )
        .unwrap();
    (store, ThalamusPayerSource::from_data_home(home.to_owned()))
}

fn held_row() -> Value {
    let mut row = samples()["payer_record"][1].clone();
    row["recorded_at_ms"] = json!(AT);
    row["model"] = json!("claude"); // The pricing peer serves this model.
    row
}

fn rowless(row: &mut Value) {
    row["request_kind"] = json!("keep_warm");
    row["step_ref"] = Value::Null;
    row["usage_json"] = json!(r#"{"usage":{"input_tokens":1000000}}"#);
}

fn transcript(home: &Path) -> (Connection, Follower) {
    let path = home.join("opencode.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
          time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);
         CREATE TABLE session (id TEXT PRIMARY KEY, directory TEXT NOT NULL,
          tokens_output INTEGER NOT NULL);",
    )
    .unwrap();
    let data = json!({
        "role":"assistant", "agent":"build", "modelID":"transcript-model",
        "providerID":"anthropic", "path":{"root":"/project"}, "finish":"stop",
        "time":{"created":AT,"completed":AT}, "tokens":{"input":1_000_000}
    });
    db.execute(
        "INSERT INTO message VALUES ('msg_held','ses_1',?1,?1,?2)",
        params![AT, data.to_string()],
    )
    .unwrap();
    let home = StoreHome::Declared {
        source_key: opencode_thalamus_source::SOURCE_KEY,
        store: path.to_str().unwrap().into(),
    };
    (db, Follower::new(Layout::V1, Ok(path), home))
}

fn read(transcript: &Follower, state: &SharedState, at: i64) -> Outcome {
    transcript
        .drain(state, at, &STOP, DrainMode::Full, &ReadOptions::default())
        .unwrap()
}

pub(super) fn place_hold(state: &SharedState) {
    let mut config = state.desired_config();
    config.spend_limits = serde_json::from_value(json!({"overall":{"day_usd":1}})).unwrap();
    state.publish_desired(config, 1);
    state.reconcile_budget_in_utc_for_test(AT);
    // The reserved route supplies the daemon-verified module ID to this handler.
    let reply = budget_verdict_for_module_with_clock(
        state,
        &json!({"request_id": ADMISSION, "kind": "model", "est_cost_nanos": ESTIMATE,
                "credential_id": "hold-credential"}),
        "thalamus-harness",
        || AT,
    )
    .unwrap();
    assert_eq!(reply["decision"], "allow");
    assert!(reply["hold_id"].is_string());
    assert_status(state, AT, 0, ESTIMATE);
}

pub(super) fn assert_status(state: &SharedState, at: i64, priced: i64, held: i64) {
    let reply = dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || at).unwrap();
    let day = &reply["overall"]["day"];
    assert_eq!(day["priced_nanos"], priced);
    assert_eq!(day["held_nanos"], held);
}

fn price_call(state: &SharedState) {
    use astrocyte_core::catalog_client::CatalogClient;
    use std::sync::Arc;

    let peer = crate::test_support::catalog::CatalogPeer::start(AT - 1, 9, AT);
    let connection = crate::fusiform_client::FusiformClient::for_test(peer.path.clone()).unwrap();
    state
        .install_catalog(Some(CatalogClient::connect(Arc::new(connection)).unwrap()))
        .unwrap();
    assert_eq!(
        crate::refresher::price_unpriced_events(state, AT, &STOP).unwrap(),
        1
    );
    state.install_catalog(None).unwrap();
    let _ = peer.finish();
    state.reconcile_budget_in_utc_for_test(AT);
}

#[derive(Debug, PartialEq, Eq)]
struct RecordedCall {
    id: String,
    producer: String,
    basis: String,
    credential: String,
    model: String,
    stamp: Option<String>,
    link: Option<String>,
    link_credential: Option<String>,
    linked_at: Option<i64>,
}

fn recorded_call(state: &SharedState) -> RecordedCall {
    state
        .with_conn(|conn| {
            let mut statement = conn
                .prepare(
                    "SELECT e.event_id,e.producer,e.charge_basis,e.auth_selection,e.model,
                            s.budget_request_id,l.request_id,l.credential_id,l.linked_at_ms
                     FROM usage_event e
                     LEFT JOIN budget_event_stamp s ON s.event_id=e.event_key
                     LEFT JOIN budget_event_link l ON l.event_id=e.event_key",
                )
                .map_err(|e| e.to_string())?;
            let rows = statement
                .query_map([], |r| {
                    Ok(RecordedCall {
                        id: r.get(0)?,
                        producer: r.get(1)?,
                        basis: r.get(2)?,
                        credential: r.get(3)?,
                        model: r.get(4)?,
                        stamp: r.get(5)?,
                        link: r.get(6)?,
                        link_credential: r.get(7)?,
                        linked_at: r.get(8)?,
                    })
                })
                .map_err(|e| e.to_string())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|e| e.to_string())?;
            let [call]: [RecordedCall; 1] = rows.try_into().expect("one recorded call");
            Ok(call)
        })
        .unwrap()
}

fn assert_payer_facts(call: &RecordedCall, producer: &str) {
    assert_eq!(call.producer, producer);
    assert_eq!(call.basis, "metered_api");
    assert_eq!(call.credential, "cred-1");
    assert_eq!(call.model, "claude");
}

fn assert_call_priced_under_hold(state: &SharedState, producer: &str) -> RecordedCall {
    let call = recorded_call(state);
    assert_payer_facts(&call, producer);
    assert_eq!(call.stamp.as_deref(), Some(ADMISSION));
    assert_eq!(call.link.as_deref(), Some(ADMISSION));
    assert_eq!(call.link_credential.as_deref(), Some("hold-credential"));
    assert_status(state, AT, 0, ESTIMATE);
    price_call(state);
    assert_status(state, AT, PRICE, 0);
    call
}

#[test]
fn thalamus_payer_schema_two_held_rowless_call_settles_reservation() {
    let home = tempfile::tempdir().unwrap();
    let (store, source) = payer_store(home.path());
    let state = test_state();
    place_hold(&state);
    let mut row = held_row();
    rowless(&mut row);
    insert_schema_two_row(&store, &row);
    source.drain_for_health(&state, AT, &STOP).unwrap();
    let first = assert_call_priced_under_hold(&state, "thalamus-harness");

    // A replacement history replays the same attempt, not just an empty cursor page.
    store
        .execute(
            "UPDATE payer_meta SET value='second' WHERE key='incarnation'",
            [],
        )
        .unwrap();
    source.drain_for_health(&state, AT + 1, &STOP).unwrap();
    assert_eq!(mirrored_records(&state).as_array().unwrap().len(), 1);
    assert_eq!(recorded_call(&state), first);
    assert_status(&state, AT + 1, PRICE, 0);
}

#[test]
fn thalamus_payer_late_bill_uses_the_sign_in_of_the_call_not_the_next_step() {
    let home = tempfile::tempdir().unwrap();
    let (store, source) = payer_store(home.path());
    let (_db, history) = transcript(home.path());
    let state = test_state();
    let mut config = state.desired_config();
    let first = "apikey:anthropic:earlier";
    let second = "apikey:anthropic:later";
    config.spend_limits = serde_json::from_value(json!({
        "time_zone":"UTC", "overall":{"day_usd":10}, "at_limit":"refuse",
        "sign_in":{(first):{"day_usd":1},(second):{"day_usd":1}}
    }))
    .unwrap();
    state.publish_desired(config, 1);
    state.reconcile_budget_in_utc_for_test(AT - 1);
    let ask = |id: &str, key: &str, hold: Option<&Value>, nanos: i64, at: i64| {
        let mut body =
            json!({"request_id":id,"kind":"model","credential_id":key,"est_cost_nanos":nanos});
        if let Some(hold) = hold {
            body["hold_id"] = hold.clone();
        }
        budget_verdict_for_module_with_clock(&state, &body, "thalamus-harness", || at).unwrap()
    };
    let placed = ask(ADMISSION, first, None, ESTIMATE, AT - 1);
    assert!(placed["hold_id"].is_string(), "{placed}");
    // The next step was admitted on a different sign-in before the first bill arrived.
    let next = ask(
        "second-step",
        second,
        Some(&placed["hold_id"]),
        ESTIMATE,
        AT + 1,
    );
    assert_eq!(next["hold_id"], placed["hold_id"], "{next}");
    let mut row = held_row();
    row["auth_selection"] = json!(first);
    insert_schema_two_row(&store, &row);
    source.drain_for_health(&state, AT + 2, &STOP).unwrap();
    assert_eq!(read(&history, &state, AT + 2).recorded, 1);
    let call = recorded_call(&state);
    assert_eq!(call.credential, first);
    assert_eq!(call.link.as_deref(), Some(ADMISSION));
    assert_eq!(call.link_credential.as_deref(), Some(second));
    price_call(&state);
    state.reconcile_budget_in_utc_for_test(AT + 3);
    let reply = dispatch_with_clock(&state, OP_LIMITS_STATUS, json!({}), || AT + 3).unwrap();
    for period in ["day", "month"] {
        assert_eq!(reply["overall"][period]["priced_nanos"], PRICE);
        assert_eq!(reply["sign_in"][first][period]["priced_nanos"], PRICE);
        assert_eq!(reply["sign_in"][second][period]["priced_nanos"], 0);
    }
    let earlier = &reply["sign_in"][first]["day"];
    let ask_nanos = 1_000_000_000 - PRICE - earlier["held_nanos"].as_i64().unwrap() + 1;
    let probe = ask("one-over", first, None, ask_nanos, AT + 4);
    assert_eq!(probe["decision"], "refuse", "{probe}");
    let fits = ask("exactly", first, None, ask_nanos - 1, AT + 5);
    assert_eq!(fits["decision"], "allow", "{fits}");
}

#[test]
fn thalamus_payer_schema_two_held_transcript_call_settles_reservation() {
    let home = tempfile::tempdir().unwrap();
    let (store, source) = payer_store(home.path());
    let (db, transcript) = transcript(home.path());
    let state = test_state();
    place_hold(&state);
    insert_schema_two_row(&store, &held_row());
    source.drain_for_health(&state, AT, &STOP).unwrap();
    assert_eq!(read(&transcript, &state, AT).recorded, 1);
    let first = assert_call_priced_under_hold(&state, "opencode");

    // A look over the whole store meets the same call again.
    db.execute("UPDATE message SET time_updated=?1", [AT + 1])
        .unwrap();
    transcript.want_whole_look();
    assert_eq!(read(&transcript, &state, AT + 1).skipped_recorded, 1);
    assert_eq!(recorded_call(&state), first);
    assert_status(&state, AT + 1, PRICE, 0);
}

#[test]
fn thalamus_payer_schema_two_null_and_unmatched_ids_record_without_links() {
    for admission in [None, Some("unmatched")] {
        let home = tempfile::tempdir().unwrap();
        let (store, source) = payer_store(home.path());
        let state = test_state();
        place_hold(&state);
        let mut row = held_row();
        rowless(&mut row);
        row["admission_id"] = json!(admission);
        insert_schema_two_row(&store, &row);
        source.drain_for_health(&state, AT, &STOP).unwrap();

        let call = recorded_call(&state);
        assert_payer_facts(&call, "thalamus-harness");
        assert_eq!(call.stamp.as_deref(), admission);
        assert_eq!(call.link, None);
        price_call(&state);
        assert_status(&state, AT, PRICE, ESTIMATE);
    }
}

fn transcript_with_sibling(admission: Option<&str>) -> RecordedCall {
    let home = tempfile::tempdir().unwrap();
    let (store, source) = payer_store(home.path());
    let (_db, transcript) = transcript(home.path());
    let state = test_state();
    let mut sibling = held_row();
    sibling["attempt_id"] = json!("first-sibling");
    sibling["admission_id"] = json!(admission);
    insert_schema_two_row(&store, &sibling);
    insert_schema_two_row(&store, &held_row());
    source.drain_for_health(&state, AT, &STOP).unwrap();
    assert_eq!(read(&transcript, &state, AT).recorded, 1);
    recorded_call(&state)
}

#[test]
fn thalamus_payer_schema_two_transcript_uses_non_null_id_among_siblings() {
    let call = transcript_with_sibling(None);
    assert_payer_facts(&call, "opencode");
    assert_eq!(call.stamp.as_deref(), Some(ADMISSION));
}

#[test]
fn thalamus_payer_schema_two_transcript_disagreement_leaves_only_the_id_unset() {
    let call = transcript_with_sibling(Some("different-admission"));
    assert_payer_facts(&call, "opencode");
    assert_eq!(call.stamp, None);
    assert_eq!(call.link, None);
}

#[test]
fn thalamus_payer_credit_invalid_flags_set_the_row_aside_and_keep_draining() {
    use crate::refresher::thalamus_payer_join::PAYER_WAIT_MS;

    for valid_sibling in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let (store, source) = payer_store(home.path());
        let (_db, transcript) = transcript(home.path());
        let state = test_state();
        store
            .execute_batch(
                "ALTER TABLE payer_record ADD COLUMN paid_credits;
                 ALTER TABLE payer_record ADD COLUMN provider_paid_credits;",
            )
            .unwrap();
        let invalid = [
            ("0", "NULL"),
            ("2", "0"),
            ("1.0", "NULL"),
            ("'1'", "NULL"),
            ("x'01'", "NULL"),
            ("NULL", "2"),
            ("1", "0.0"),
            ("NULL", "'0'"),
            ("NULL", "x'00'"),
        ];
        let mut row = held_row();
        for (index, (paid, answer)) in invalid.into_iter().enumerate() {
            row["attempt_id"] = json!(format!("bad-{index}"));
            row["charge_basis"] = json!("subscription_included");
            insert_schema_two_row(&store, &row);
            store
                .execute(
                    &format!(
                        "UPDATE payer_record SET paid_credits={paid},provider_paid_credits={answer}
                         WHERE attempt_id=?1"
                    ),
                    [row["attempt_id"].as_str().unwrap()],
                )
                .unwrap();
        }
        let mut good = held_row();
        if !valid_sibling {
            good["step_ref"] = json!("msg_other");
        }
        insert_schema_two_row(&store, &good);

        source.drain_for_health(&state, AT, &STOP).unwrap();
        assert_eq!(state.set_aside_watch().counted(SOURCE_KEY), (9, 1));
        assert_eq!(mirrored_records(&state).as_array().unwrap().len(), 1);
        assert_eq!(
            mirrored_records(&state)[0]["attempt_id"],
            good["attempt_id"]
        );
        state
            .with_conn(|conn| {
                for (sql, expected) in [
                    ("SELECT COUNT(*) FROM set_aside_record", 9),
                    ("SELECT through_seq FROM thalamus_payer_cursor", 10),
                ] {
                    assert_eq!(
                        conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap(),
                        expected
                    );
                }
                Ok(())
            })
            .unwrap();

        if valid_sibling {
            assert_eq!(read(&transcript, &state, AT).recorded, 1);
            assert_payer_facts(&recorded_call(&state), "opencode");
        } else {
            assert_eq!(read(&transcript, &state, AT).recorded, 0);
            let expired = AT + PAYER_WAIT_MS + 1;
            source.drain_for_health(&state, expired, &STOP).unwrap();
            assert_eq!(read(&transcript, &state, expired).recorded, 1);
            state.with_conn(|conn| {
                let payer = conn.query_row(
                    "SELECT charge_basis,auth_selection FROM usage_event WHERE producer_ref='msg_held'",
                    [], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
                ).unwrap();
                assert_eq!(payer, ("unknown".to_owned(), None));
                Ok(())
            }).unwrap();
        }
    }
}

#[test]
fn thalamus_payer_credit_columns_are_independent_of_schema_and_run_links() {
    for (with_links, paid, answer, expected_basis) in [
        (false, Some(1), None, "metered_api"),
        (true, None, Some(0), "subscription_included"),
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = open_store(home.path());
        let mut row = held_row();
        rowless(&mut row);
        row["auth_selection"] = json!("oauth:anthropic:personal");
        if with_links {
            upgrade(&store, "2");
            store
                .execute_batch(
                    "ALTER TABLE payer_record ADD COLUMN provider_paid_credits INTEGER DEFAULT 0;
                 ALTER TABLE payer_record ADD COLUMN turn_id TEXT DEFAULT 'turn-a';
                 ALTER TABLE payer_record ADD COLUMN run_id TEXT DEFAULT 'run-a';",
                )
                .unwrap();
            insert_schema_two_row(&store, &row);
        } else {
            store
                .execute_batch("ALTER TABLE payer_record ADD COLUMN paid_credits INTEGER DEFAULT 1")
                .unwrap();
            insert_recorded_row(&store, &row);
        }
        let state = test_state();
        ThalamusPayerSource::from_data_home(home.path().to_owned())
            .drain_for_health(&state, AT, &STOP)
            .unwrap();

        state.with_conn(|conn| {
            let mirrored = conn.query_row(
                "SELECT paid_credits,provider_paid_credits,admission_id FROM thalamus_payer_record",
                [], |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<i64>>(1)?, row.get::<_, Option<String>>(2)?)),
            ).unwrap();
            assert_eq!(mirrored, (paid, answer, with_links.then(|| ADMISSION.to_owned())));
            let evidence = conn.query_row(
                "SELECT charge_basis,paid_credits,provider_paid_credits
                 FROM usage_event JOIN plan_credit USING(event_key)",
                [], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, Option<i64>>(2)?)),
            ).unwrap();
            assert_eq!(evidence, (expected_basis.to_owned(), paid.unwrap_or(0), answer));
            assert_eq!(conn.query_row(
                "SELECT COUNT(*) FROM thalamus_payer_run_link WHERE turn_id='turn-a' AND run_id='run-a'",
                [], |row| row.get::<_, i64>(0),
            ).unwrap(), i64::from(with_links));
            Ok(())
        }).unwrap();
    }
}

#[test]
fn thalamus_payer_credit_stopped_rowless_keeps_first_mirror_after_restart() {
    let home = tempfile::tempdir().unwrap();
    let (store, source) = payer_store(home.path());
    let state = leased_test_state(&home);
    store
        .execute_batch(
            "UPDATE payer_session SET owner_principal=NULL;
         ALTER TABLE payer_record ADD COLUMN paid_credits INTEGER DEFAULT 1;
         ALTER TABLE payer_record ADD COLUMN provider_paid_credits INTEGER DEFAULT 1;",
        )
        .unwrap();
    let mut row = held_row();
    rowless(&mut row);
    row["provider"] = json!("anthropic-platform");
    row["auth_selection"] = json!("oauth:anthropic");
    row["outcome"] = json!("stopped");
    row["charge_basis"] = json!("subscription_included");
    row["usage_json"] = json!(r#"{"usage":{"input_tokens":17},"estimated":["input_tokens"]}"#);
    insert_schema_two_row(&store, &row);
    source.drain_for_health(&state, AT, &STOP).unwrap();
    let first = recorded_call(&state);
    assert_eq!(first.basis, "metered_api");
    drop(state);
    drop(source);

    store
        .execute_batch(
            "UPDATE payer_meta SET value='second' WHERE key='incarnation';
         UPDATE payer_record SET provider_paid_credits=0,model='replayed-model';",
        )
        .unwrap();
    let state = leased_test_state(&home);
    ThalamusPayerSource::from_data_home(home.path().to_owned())
        .drain_for_health(&state, AT + 1, &STOP)
        .unwrap();
    assert_eq!(recorded_call(&state), first);
    state.with_conn(|conn| {
        for (sql, expected) in [
            ("SELECT COUNT(*) FROM thalamus_payer_record WHERE incarnation='first'
                AND provider='anthropic-platform' AND model='claude'
                AND paid_credits=1 AND provider_paid_credits=1", 1),
            ("SELECT COUNT(*) FROM thalamus_payer_cursor WHERE incarnation='second' AND through_seq=1", 1),
            ("SELECT COUNT(*) FROM usage_event JOIN plan_credit USING(event_key)
                JOIN measurement USING(event_key) JOIN measurement_estimate USING(event_key,role,unit)
                WHERE terminal_status='stopped' AND provider='anthropic' AND work_class IS NULL
                AND paid_credits=1 AND provider_paid_credits=1 AND role='input' AND quantity_units=17", 1),
            ("SELECT COUNT(*) FROM rejected_delivery", 0),
            ("SELECT COUNT(*) FROM set_aside_record", 0),
        ] {
            assert_eq!(conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap(), expected, "{sql}");
        }
        Ok(())
    }).unwrap();
}
