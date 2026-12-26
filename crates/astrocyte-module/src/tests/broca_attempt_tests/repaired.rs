//! Model Runner can recover usage when the record of sending the request is lost.
use super::*;

const COMPLETE: &str = "repaired-complete.model_attempt";
const UNKNOWN: &str = "repaired-unknown.model_attempt";
const SEGMENT: &str = "repaired-run.segment";

fn sample(name: &str) -> String {
    std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/vectors/broca-repaired-spend-v1")
            .join(format!("{name}.json")),
    )
    .unwrap()
}

fn insert(path: &Path, seq: i64, name: &str) {
    let raw = sample(name);
    let fact: Value = serde_json::from_str(&raw).unwrap();
    add_segment(path, seq, fact["fact_id"].as_str().unwrap(), &raw);
}

fn history(state: &SharedState) -> Value {
    crate::ops::dispatch(
        state,
        crate::ops::OP_CACHE_STEPS,
        json!({"harness":"broca","session":"s"}),
    )
    .unwrap()
}

#[test]
fn repaired_attempts_keep_only_the_usage_that_survived() {
    for order in [[COMPLETE, UNKNOWN, SEGMENT], [SEGMENT, UNKNOWN, COMPLETE]] {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "repair", 1);
        let state = test_state();
        for (i, name) in order.into_iter().enumerate() {
            insert(&path, i64::try_from(i + 1).unwrap(), name);
            drain(&state, &path);
        }
        Connection::open(&path)
            .unwrap()
            .execute("UPDATE export_meta SET source_epoch=2", [])
            .unwrap();
        drain(&state, &path);
        assert!(set_aside_rows(&state).is_empty());
        assert_eq!(count(&state, "rejected_delivery"), 0);
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(count(&state, "broca_segment_evidence"), 1);
        assert_eq!(check_segments(&state, 3_603_001), 1);
        assert_eq!(count(&state, "broca_segment_mismatch"), 0);
        let calls = read_rows(
            &state,
            "SELECT json_array(a.outcome,a.attempt_id,e.auth_selection,e.occurred_at_ms,
                e.charge_basis,m.role,m.quantity_units)
             FROM usage_event e JOIN broca_attempt_detail a USING(event_key)
             LEFT JOIN measurement m USING(event_key) ORDER BY a.step_id",
            |r| r.get::<_, String>(0),
        );
        assert_eq!(
            calls,
            [
                r#"["complete",null,null,null,"unknown","input",3]"#,
                r#"["unknown",null,null,null,"unknown",null,null]"#
            ]
        );
        price(&state, false, false);
        assert_eq!(count(&state, "priced_charge"), 0);
        assert_eq!(history(&state)["undated_steps"], 0);
    }
}

#[test]
fn attempt_id_and_paying_key_are_independent() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "repair", 1);
    let mut recorded: Value = serde_json::from_str(&sample(COMPLETE)).unwrap();
    recorded["auth_selection"] = json!("apikey:example");
    recorded["recorded_at_ms"] = json!(750);
    recorded["sent_at_ms"] = json!(125);
    let mut anonymous: Value = serde_json::from_str(&sample(UNKNOWN)).unwrap();
    anonymous["attempt_id"] = json!("second");
    anonymous["recorded_at_ms"] = json!(900);
    append_values(&path, &[recorded, anonymous]);
    let state = test_state();
    assert_eq!(drain(&state, &path).events_recorded, 2);
    let fields = read_rows(
        &state,
        "SELECT json_array(a.attempt_id,e.auth_selection,e.occurred_at_ms,a.recorded_at_ms)
         FROM usage_event e JOIN broca_attempt_detail a USING(event_key) ORDER BY a.step_id",
        |r| r.get::<_, String>(0),
    );
    assert_eq!(
        fields,
        [
            r#"[null,"apikey:example",125,750]"#,
            r#"["second",null,900,900]"#
        ]
    );
    let page = history(&state);
    assert_eq!(page["steps"].as_array().unwrap().len(), 1);
    assert_eq!(page["steps"][0]["step_ref"], "second");
    assert_eq!(page["earlier_steps"], false);
}

#[test]
fn repaired_attempt_uses_the_known_sign_in_and_terminal_time_once() {
    use astrocyte_core::{
        charge_basis::{VaultBasis, VaultBasisSource},
        fact::ChargeBasis,
    };
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "repair", 1);
    let state = test_state();
    state.replace_vault_charge_bases(
        [(
            "fixture-key".into(),
            VaultBasis {
                basis: ChargeBasis::MeteredApi,
                source: Some(VaultBasisSource::Method),
            },
        )]
        .into(),
    );
    insert(&path, 1, "dated.segment");
    assert_eq!(drain(&state, &path).events_recorded, 0);
    insert(&path, 2, "dated.model_attempt");
    assert_eq!(drain(&state, &path).events_recorded, 1);
    assert!(set_aside_rows(&state).is_empty());
    price(&state, false, false);
    assert_eq!(count(&state, "usage_event"), 1);
    assert_eq!(count(&state, "measurement"), 1);
    assert_eq!(count(&state, "priced_charge"), 1);
    let charged = read_rows(
        &state,
        "SELECT json_array(a.attempt_id,e.auth_selection,e.resolved_credential,e.account_ref,
                          e.occurred_at_ms,m.role,m.quantity_units,p.charge_nanos)
         FROM usage_event e JOIN broca_attempt_detail a USING(event_key)
         JOIN measurement m USING(event_key) JOIN priced_charge p USING(event_key)",
        |r| r.get::<_, String>(0),
    );
    assert_eq!(
        charged,
        [r#"[null,"apikey:example","fixture-key","fixture-account",1790000000000,"input",3,3000]"#]
    );
    assert_eq!(history(&state)["steps"], json!([]));
    assert_eq!(count(&state, "step_feed"), 0);
}

#[test]
fn failed_decisions_distinguish_missing_output_from_reported_zero() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "decisions", 1);
    insert(&path, 1, "workers-ai-unusable-measured.system_one");
    insert(&path, 2, "jev-unusable-measured.system_one");
    let state = test_state();
    assert_eq!(drain(&state, &path).events_recorded, 2);
    let readings = read_rows(
        &state,
        "SELECT json_array(e.model,m.role,m.quantity_units) FROM usage_event e
         JOIN measurement m USING(event_key) ORDER BY e.model,m.role",
        |r| r.get::<_, String>(0),
    );
    assert_eq!(
        readings,
        [
            r#"["@cf/cloudflare/clef","input",100]"#,
            r#"["jev-1.13.0","input",19]"#,
            r#"["jev-1.13.0","output",0]"#,
        ]
    );
}
