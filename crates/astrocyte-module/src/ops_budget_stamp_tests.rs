use super::tests::schema_accepts;
use super::*;
use crate::state::test_state;
use astrocyte_core::ingest::EventRecordRequest;

fn push() -> Value {
    json!({
        "producer":"fixture", "producer_ref":"request-a", "charge_basis":"metered_api",
        "occurred_at_ms":1, "provider":"fixture-provider",
        "measurements":[{"role":"input", "unit":"token", "kind":"billed",
            "source":"fixture", "quantity_units":12, "quantity_exponent":0}]
    })
}

fn count(state: &SharedState, table: &str) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

#[test]
fn budget_stamp_wire_is_optional_closed_and_preserves_legacy_bytes() {
    let legacy: EventRecordRequest = serde_json::from_str(
        r#"{"producer":"fixture","producer_ref":"legacy","charge_basis":"metered_api"}"#,
    )
    .unwrap();
    assert_eq!(
        serde_json::to_string(&legacy).unwrap(),
        concat!(
            r#"{"producer":"fixture","producer_lineage":null,"producer_ref":"legacy","prior_event_ref":null,"#,
            r#""harness":null,"project_root":null,"session":null,"run_ref":null,"work_class":null,"#,
            r#""occurred_at_ms":null,"emitted_at_ms":null,"terminal_status":null,"attempt_ordinal":null,"#,
            r#""vendor_request_id":null,"provider":null,"model":null,"account_ref":null,"#,
            r#""auth_selection":null,"charge_basis":"metered_api","measurements":[]}"#,
        )
    );

    let schema = operation_params_schema(OP_EVENT_INGEST);
    let state = test_state();
    for (index, (owner, expected)) in [
        (json!({"agent_id":"agent-a"}), json!({"agent_id":"agent-a"})),
        (
            json!({"project_id":"project-a"}),
            json!({"project_id":"project-a"}),
        ),
        (json!({"project_id":null}), json!({})),
        (Value::Null, Value::Null),
    ]
    .into_iter()
    .enumerate()
    {
        let body = json!({"producer":"fixture", "producer_ref":format!("wire-{index}"),
            "charge_basis":"metered_api", "budget_request_id":"req-1", "owner":owner});
        schema_accepts(&schema, &body).unwrap();
        let decoded: EventRecordRequest = serde_json::from_value(body.clone()).unwrap();
        let encoded = serde_json::to_value(decoded).unwrap();
        assert_eq!(encoded["budget_request_id"], "req-1");
        assert_eq!(
            encoded.get("owner"),
            (!expected.is_null()).then_some(&expected)
        );
        assert_eq!(
            dispatch(&state, OP_EVENT_INGEST, body).unwrap()["disposition"],
            "recorded"
        );
    }
    for owner in [json!({"unexpected":"x"}), json!({"agent_id":1}), json!([])] {
        let mut body = push();
        body["owner"] = owner;
        assert!(schema_accepts(&schema, &body).is_err());
        assert_eq!(
            dispatch(&state, OP_EVENT_INGEST, body).unwrap_err().0,
            "malformed"
        );
    }

    let mut empty_owner = push();
    empty_owner["owner"] = json!({});
    dispatch(&state, OP_EVENT_INGEST, empty_owner).unwrap();
    let empty: i64 = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT count(*) FROM budget_event_stamp
            WHERE budget_request_id IS NULL AND agent_id IS NULL AND project_id IS NULL",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(empty, 1);
}

#[test]
fn budget_stamp_redelivery_keeps_the_first_stamp_and_report() {
    let plain = test_state();
    let stamped = test_state();
    let legacy = push();
    let plain_result = dispatch(&plain, OP_EVENT_INGEST, legacy.clone()).unwrap();
    let mut body = legacy.clone();
    body["budget_request_id"] = json!("req-1");
    body["owner"] = json!({"agent_id":"agent-a", "project_id":"project-a"});
    assert_eq!(
        dispatch(&stamped, OP_EVENT_INGEST, body.clone()).unwrap(),
        plain_result
    );
    assert_eq!(count(&plain, "budget_event_stamp"), 0);

    for incoming in [body.clone(), legacy] {
        let duplicate = dispatch(&stamped, OP_EVENT_INGEST, incoming).unwrap();
        assert_eq!(duplicate["disposition"], "exact_redelivery");
        assert_eq!(duplicate["event_id"], plain_result["event_id"]);
    }
    for (field, different) in [
        ("budget_request_id", json!("req-2")),
        (
            "owner",
            json!({"agent_id":"agent-b", "project_id":"project-a"}),
        ),
        ("owner", json!({"agent_id":"agent-a"})),
    ] {
        let mut incoming = body.clone();
        incoming[field] = different;
        let contradiction = dispatch(&stamped, OP_EVENT_INGEST, incoming).unwrap();
        assert_eq!(contradiction["disposition"], "quarantined_redelivery");
        assert_eq!(contradiction["event_id"], plain_result["event_id"]);
    }
    assert_eq!(count(&stamped, "usage_event"), 1);
    assert_eq!(count(&stamped, "measurement"), 1);
    assert_eq!(count(&stamped, "redelivery_log"), 2);
    assert_eq!(count(&stamped, "rejected_delivery"), 0);
    assert_eq!(count(&stamped, "budget_event_stamp"), 1);
    assert_eq!(count(&stamped, "budget_event_link"), 0);
    let stamp = stamped.with_conn(|conn| {
        conn.query_row(
            "SELECT e.event_id, s.budget_request_id, s.agent_id, s.project_id FROM budget_event_stamp s
             JOIN usage_event e ON e.event_key=s.event_id",
            [],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, String>(3)?)),
        ).map_err(|error| error.to_string())
    }).unwrap();
    assert_eq!(
        stamp,
        (
            plain_result["event_id"].as_str().unwrap().into(),
            "req-1".into(),
            "agent-a".into(),
            "project-a".into()
        )
    );

    let report = |state| {
        dispatch_with_report_clock(state, OP_REPORT,
        json!({"grouping":["provider"], "grain":"day", "timezone":"UTC", "from_ms":0, "to_ms":3_600_000}),
        || 3_600_000,
    ).unwrap()
    };
    let baseline = report(&plain);
    assert_eq!(baseline["rows"].as_array().unwrap().len(), 1);
    assert_eq!(report(&stamped), baseline);

    let mut contradictory_fact = body.clone();
    contradictory_fact["provider"] = json!("other-provider");
    let contradiction = dispatch(&stamped, OP_EVENT_INGEST, contradictory_fact).unwrap();
    assert_eq!(contradiction["disposition"], "quarantined_redelivery");
    let payload: String = stamped
        .with_conn(|conn| {
            conn.query_row(
                "SELECT incoming_payload FROM rejected_delivery",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let facts: Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(facts["provider"], "other-provider");
    assert!(facts.get("budget_request_id").is_none());
    assert!(facts.get("owner").is_none());

    stamped
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TEMP TRIGGER fail_measurement BEFORE INSERT ON measurement BEGIN
             SELECT RAISE(ABORT, 'measurement write failed');
         END;",
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    body["producer_ref"] = json!("failed-event");
    body["budget_request_id"] = json!("req-failed");
    let (code, message) = dispatch(&stamped, OP_EVENT_INGEST, body).unwrap_err();
    assert_eq!(code, "internal");
    assert!(message.contains("measurement write failed"));
    assert_eq!(count(&stamped, "usage_event"), 1);
    assert_eq!(count(&stamped, "measurement"), 1);
    assert_eq!(count(&stamped, "budget_event_stamp"), 1);
}
