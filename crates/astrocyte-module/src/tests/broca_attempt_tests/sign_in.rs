use super::*;

#[test]
fn broca_plan_credit_uses_the_credential_name_when_sign_in_is_not_an_object() {
    let mut segment = credit_segment("malformed-segment");
    segment["export_seq"] = json!(1);
    segment["paid_credits"] = json!(true);
    segment["sign_in"] = json!(["openai", "apikey"]);
    let event = crate::wire_map::map_fact(serde_json::from_value(segment).unwrap()).unwrap();
    assert!(event.plan_credit.is_some_and(|credit| credit.is_paid()));

    let mut attempt = credit_attempt("malformed-attempt");
    attempt["provider_paid_credits"] = json!(true);
    attempt["sign_in"] = json!(17);
    let attempt = crate::wire_map::map_attempt(serde_json::from_value(attempt).unwrap()).unwrap();
    assert!(attempt.calls[0]
        .event
        .plan_credit
        .is_some_and(|credit| credit.is_paid()));
}

#[test]
fn broca_plan_credit_bills_and_limits_the_stated_older_sign_in_without_rejudging_replays() {
    use crate::ops::{dispatch_with_clock, OP_CHARGE_EXPLAIN, OP_LIMITS_STATUS, OP_REPORT};

    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "first", 1);
    let mut marked = [
        credit_attempt("stated-attempt"),
        credit_segment("stated-segment"),
    ];
    let mut controls = [
        credit_attempt("control-attempt"),
        credit_segment("control-segment"),
    ];
    for row in marked.iter_mut().chain(&mut controls) {
        row["auth_selection"] = json!("example-route");
        row["resolved_credential_id"] = json!("older-login");
        row["paid_credits"] = json!(true);
    }
    let sign_in = json!({"provider":"openai", "auth_method":"chatgpt", "future_member":42});
    for row in &mut marked {
        row["sign_in"] = sign_in.clone();
    }
    // Both an absent statement and a malformed one leave the raw marks intact.
    controls[1]["sign_in"] = json!(["not an object"]);
    append_values(&path, &[marked.clone(), controls.clone()].concat());

    let state = test_state();
    let mut config = state.desired_config();
    config.spend_limits = serde_json::from_value(json!({
        "sign_in":{"older-login":{"day_usd":1}, "example-route":{"day_usd":1}}
    }))
    .unwrap();
    state.publish_desired(config, 1);
    crate::charge_basis_cache::read_credit_timeline(
        &state,
        1,
        json!([{
            "provider_id":"openai", "auth_method":"chatgpt", "basis":"list_price",
            "established_at_ms":1, "source":{"ref":"fixture","quote":"Synthetic rule."}
        }]),
    )
    .unwrap();
    assert_eq!(drain(&state, &path).events_recorded, 4);
    assert!(set_aside_rows(&state).is_empty());
    price(&state, false, false);

    let recorded = || {
        read_rows(
            &state,
            "SELECT json_array(e.producer_ref,e.resolved_credential,e.charge_basis,p.paid_credits,
                           c.charge_nanos,c.pricing_generation)
         FROM usage_event e LEFT JOIN plan_credit p USING(event_key)
         LEFT JOIN priced_charge c USING(event_key) ORDER BY e.producer_ref",
            |r| r.get::<_, String>(0),
        )
    };
    let bills = recorded();
    let rows = bills
        .iter()
        .map(|row| serde_json::from_str::<Value>(row).unwrap())
        .collect::<Vec<_>>();
    for (row, paid) in rows.iter().zip([false, false, true, true]) {
        assert_eq!(row[1], "older-login", "{row}");
        assert_eq!(
            row[2],
            if paid {
                "metered_api"
            } else {
                "subscription_included"
            },
            "{row}"
        );
        if paid {
            assert_eq!(row[3], 1, "{row}");
            assert_eq!(row[4], 9_000, "{row}");
        } else {
            assert!(row[3].is_null(), "{row}");
        }
    }
    assert_eq!(rows.len(), 4);
    let id = read_rows(
        &state,
        "SELECT event_id FROM usage_event WHERE producer_ref='model_attempt:stated-attempt:0'",
        |row| row.get::<_, String>(0),
    );
    let explanation =
        dispatch_with_clock(&state, OP_CHARGE_EXPLAIN, json!({"event_id":id[0]}), || {
            4_000
        })
        .unwrap();
    assert_eq!(
        explanation["measurements"][0]["charges"][0]["catalog_entry"]["credit_billing"]
            ["auth_method"],
        "chatgpt"
    );
    state.reconcile_budget_in_utc_for_test(4_000);
    let limits = dispatch_with_clock(&state, OP_LIMITS_STATUS, json!({}), || 4_000).unwrap();
    assert_eq!(
        limits["sign_in"]["older-login"]["day"]["priced_nanos"],
        18_000
    );
    assert_eq!(limits["sign_in"]["example-route"]["day"]["priced_nanos"], 0);
    let report = dispatch_with_clock(
        &state,
        OP_REPORT,
        json!({
            "from_ms":0,"to_ms":86_400_000,"timezone":"UTC","grain":"range","grouping":["model"]
        }),
        || 4_000,
    )
    .unwrap();
    let paid: Vec<_> = report["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row.get("paid_extras"))
        .collect();
    assert_eq!(paid.len(), 1, "{report}");
    assert_eq!(paid[0]["calls"], 2, "{report}");
    assert_eq!(paid[0]["nanos"], 18_000, "{report}");

    let replay = directory.path().join("replay.db");
    create_store(&replay, "second", 1);
    marked[0].as_object_mut().unwrap().remove("sign_in");
    marked[1]["sign_in"]["auth_method"] = json!("apikey");
    for row in &mut controls {
        row["sign_in"] = sign_in.clone();
    }
    append_values(&replay, &[marked, controls].concat());
    let outcome = drain(&state, &replay);
    assert_eq!(outcome.consumed_ordinal, Some(4));
    assert_eq!(outcome.quarantined_redeliveries, 0);
    assert_eq!(count(&state, "rejected_delivery"), 0);
    assert_eq!(count(&state, "redelivery_log"), 0);
    assert!(set_aside_rows(&state).is_empty());
    assert_eq!(recorded(), bills);
}

#[test]
fn broca_plan_credit_replays_producer_sign_in_samples() {
    let vectors =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/broca-credit-signin-v1-pretag");
    for (sample, expected_payer, paid) in [
        ("both", "chatgpt:openai:a", true),
        ("custom", "example-older-name", true),
        ("provider", "example-paid-b", false),
        ("replaced", "example-before", true),
        ("unknown", "example-paid-c", false),
        ("unproven", "example-unproven", false),
    ] {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "sample", 1);
        let records =
            std::fs::read_to_string(vectors.join(format!("sign-in-{sample}.jsonl"))).unwrap();
        for (index, line) in records.lines().enumerate() {
            let fact: Value = serde_json::from_str(line).unwrap();
            add_segment(
                &path,
                i64::try_from(index + 1).unwrap(),
                fact["fact_id"].as_str().unwrap(),
                line,
            );
        }
        let state = test_state();
        assert_eq!(drain(&state, &path).events_recorded, 1, "{sample}");
        assert!(set_aside_rows(&state).is_empty(), "{sample}");
        assert_eq!(
            read_rows(
                &state,
                "SELECT e.resolved_credential,p.paid_credits FROM usage_event e
                 LEFT JOIN plan_credit p USING(event_key)",
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<bool>>(1)?)),
            ),
            [(expected_payer.into(), paid.then_some(true))],
            "{sample}"
        );
    }
}
