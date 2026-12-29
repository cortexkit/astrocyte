use super::*;

const VECTORS: &str = "test-vectors/broca-stopped-step-usage-v1.1";

fn sample(name: &str) -> Vec<u8> {
    std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(VECTORS)
            .join(name),
    )
    .unwrap()
}

fn captured_attempt(name: &str) -> Value {
    serde_json::from_slice(&sample(name)).unwrap()
}

fn append_attempt(path: &Path, sequence: i64, fact: Value) {
    // The v1.1 captures already carry the required `auth_selection`
    // (`oauth:anthropic:acct-1`), so the test replays them verbatim; the
    // production decoder still requires it.
    add_segment(
        path,
        sequence,
        fact["fact_id"].as_str().unwrap(),
        &fact.to_string(),
    );
}

fn declare_subscription(state: &SharedState) {
    // The v1.1 captures bill to a subscription. Price against an active plan
    // for account `acct-1` without changing the producer bytes.
    state
        .ordered_write(|tx| {
            astrocyte_core::subscription::set_subscription_in_tx(
                tx,
                &astrocyte_core::subscription::SetSubscriptionRequest {
                    account_ref: "acct-1".into(),
                    provider: "anthropic".into(),
                    plan_name: "replay-plan".into(),
                    recurring_cost_minor: 2_000,
                    currency: "USD".into(),
                    amount_exponent: 2,
                    period: astrocyte_core::subscription::SubscriptionPeriod::Month,
                    effective_from: 0,
                },
                None,
            )
            .map_err(|error| error.message())?;
            Ok(((), true))
        })
        .unwrap();
}

#[test]
fn broca_stopped_attempt_samples_keep_estimates_and_price_present_counters() {
    type Reading = (&'static str, i64, bool);
    type Sample = (&'static str, Value, &'static [Reading]);
    let interrupt = captured_attempt("interrupt.model_attempt.json");
    let step: Value = serde_json::from_slice(&sample("interrupt.step.finished.v1.json")).unwrap();
    assert_eq!(interrupt["attempt_id"], step["attempt_id"]);
    let samples: [Sample; 5] = [
        (
            "cancel-arguments.model_attempt.json",
            captured_attempt("cancel-arguments.model_attempt.json"),
            &[("input", 102, true), ("output", 4, true)],
        ),
        (
            "cancel-text.model_attempt.json",
            captured_attempt("cancel-text.model_attempt.json"),
            &[("input", 102, true), ("output", 2, true)],
        ),
        (
            "hard-crash.model_attempt.json",
            captured_attempt("hard-crash.model_attempt.json"),
            &[("input", 102, true)],
        ),
        (
            "interrupt.model_attempt.json",
            interrupt,
            &[("cache_read", 9, false), ("input", 31, false)],
        ),
        (
            "completed-bytes.writer.canonical.json",
            completed_attempt(),
            &[("input", 20, false), ("output", 3, false)],
        ),
    ];
    for (name, fact, expected) in samples {
        assert_eq!(fact["auth_selection"], "oauth:anthropic:acct-1", "{name}");
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "stopped-attempt", 1);
        append_attempt(&path, 1, fact);
        let state = test_state();
        declare_subscription(&state);
        drain(&state, &path);
        assert!(set_aside_rows(&state).is_empty(), "{name}");
        assert_eq!(count(&state, "broca_attempt_detail"), 1, "{name}");
        price(&state, false, false);

        let explanation = charge_explanation(&state);
        let measurements = explanation["measurements"].as_array().unwrap();
        assert_eq!(measurements.len(), expected.len(), "{name}");
        for (row, &(role, quantity, estimated)) in measurements.iter().zip(expected) {
            assert_eq!(row["measurement"]["role"], role, "{name}");
            assert_eq!(
                row["measurement"]["quantity_units"], quantity,
                "{name}: {role}"
            );
            assert_eq!(
                row.get("estimated"),
                estimated.then_some(&Value::Bool(true)),
                "{name}: {role}"
            );
            assert_eq!(row["charges"][0]["outcome"], "covered", "{name}: {role}");
            assert_eq!(row["charges"][0]["charge_nanos"], 0, "{name}: {role}");
        }
        assert_eq!(
            read_rows(
                &state,
                "SELECT role FROM measurement_estimate ORDER BY role",
                |row| row.get::<_, String>(0)
            ),
            expected
                .iter()
                .filter_map(|&(role, _, estimated)| estimated.then_some(role))
                .collect::<Vec<_>>(),
            "{name}",
        );
    }
}

fn completed_attempt() -> Value {
    let reader = sample("completed-bytes.reader.canonical.json");
    let writer = sample("completed-bytes.writer.canonical.json");
    assert_eq!(reader, writer);
    assert_eq!(
        format!("{:x}", Sha256::digest(&writer)),
        "d558fa860e43b2c57293a7a04131dd059ef5dcd990573182403e4255c1b9a464"
    );
    let canonical: Value = serde_json::from_slice(&writer).unwrap();
    serde_json::from_str(canonical["model_attempt"].as_str().unwrap()).unwrap()
}

#[test]
fn broca_plan_credit_keeps_stopped_and_unmeasured_attempts() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "credit-stopped", 1);
    let mut stopped = captured_attempt("cancel-text.model_attempt.json");
    stopped["fact_id"] = json!("stopped");
    stopped["resolved_credential_id"] = json!("oauth:anthropic:personal");
    stopped["paid_credits"] = json!(true);
    let mut unmeasured = credit_attempt("no-usage");
    unmeasured.as_object_mut().unwrap().remove("usage_by_model");
    unmeasured["outcome"] = json!("chunk_error");
    unmeasured["content_received"] = json!(false);
    unmeasured["response_bytes"] = json!(0);
    unmeasured["provider_paid_credits"] = json!(true);
    append_values(&path, &[stopped, unmeasured]);

    let state = test_state();
    assert_eq!(drain(&state, &path).events_recorded, 2);
    assert!(set_aside_rows(&state).is_empty());
    assert_eq!(read_rows(&state,
        "SELECT e.producer_ref,e.charge_basis,p.paid_credits,p.provider_paid_credits,COUNT(m.role)
         FROM usage_event e JOIN broca_attempt_detail a USING(event_key) JOIN plan_credit p USING(event_key)
         LEFT JOIN measurement m USING(event_key) GROUP BY e.event_key ORDER BY e.producer_ref",
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?,
                r.get::<_, Option<i64>>(3)?, r.get::<_, i64>(4)?)),
    ), [
        ("model_attempt:no-usage:0".into(), "metered_api".into(), 0, Some(1), 0),
        ("model_attempt:stopped:0".into(), "metered_api".into(), 1, None, 2),
    ]);
    assert_eq!(count(&state, "measurement_estimate"), 2);
    crate::charge_basis_cache::read_credit_timeline(&state, 1, json!([])).unwrap();
    price(&state, false, false);
    assert_eq!(
        read_rows(
            &state,
            "SELECT e.producer_ref,c.role,c.unpriced_reason,c.charge_nanos FROM usage_event e
         JOIN priced_charge c USING(event_key) ORDER BY e.producer_ref,c.role",
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<i64>>(3)?
            )),
        ),
        [
            (
                "model_attempt:stopped:0".into(),
                "input".into(),
                "no_rate".into(),
                None
            ),
            (
                "model_attempt:stopped:0".into(),
                "output".into(),
                "no_rate".into(),
                None
            ),
        ]
    );
}

#[test]
fn broca_stopped_attempt_exact_redelivery_is_a_noop_but_changed_marks_quarantine() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "stopped-attempt-redelivery", 1);
    let mut fact = captured_attempt("cancel-text.model_attempt.json");
    append_attempt(&path, 1, fact.clone());
    let state = test_state();
    drain(&state, &path);
    price(&state, false, false);

    let tables = [
        "usage_event",
        "measurement",
        "measurement_estimate",
        "priced_charge",
        "broca_attempt_detail",
        "redelivery_log",
    ];
    let before = tables.map(|table| count(&state, table));
    assert_eq!(before, [1, 2, 2, 2, 1, 0]);

    let export = Connection::open(&path).unwrap();
    let replay = || {
        export
            .execute("UPDATE export_meta SET source_epoch=source_epoch+1", [])
            .unwrap();
        drain(&state, &path)
    };
    assert_eq!(replay().quarantined_redeliveries, 0);
    assert_eq!(count(&state, "rejected_delivery"), 0);
    assert_eq!(tables.map(|table| count(&state, table)), before);

    fact["estimated"] = json!(["input_tokens"]);
    export
        .execute(
            "UPDATE export_facts SET segment_json=?1",
            [fact.to_string()],
        )
        .unwrap();
    assert_eq!(replay().quarantined_redeliveries, 1);
    assert_eq!(tables.map(|table| count(&state, table)), before);
    assert_eq!(
        read_rows(&state, "SELECT json_extract(incoming_payload,'$.shares[0].estimated_measurements') FROM rejected_delivery", |row| row.get::<_, String>(0)),
        [r#"[["input","token"]]"#],
    );
}

#[test]
fn broca_stopped_attempt_bad_marks_are_set_aside_without_blocking_the_source() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "bad-stopped-attempt", 1);
    let good = captured_attempt("hard-crash.model_attempt.json");
    let mut unknown = good.clone();
    unknown["fact_id"] = json!("synthetic-unknown-counter");
    unknown["estimated"] = json!(["future_tokens"]);
    append_attempt(&path, 1, unknown);
    let mut absent = good.clone();
    absent["fact_id"] = json!("synthetic-absent-counter");
    absent["estimated"] = json!(["output_tokens"]);
    append_attempt(&path, 2, absent);
    append_attempt(&path, 3, good);
    let state = test_state();
    drain(&state, &path);
    let set_aside = set_aside_rows(&state);
    assert_eq!(set_aside.len(), 2);
    assert!(set_aside[0].1.contains("future_tokens"), "{set_aside:?}");
    assert!(set_aside[1].1.contains("has no counter"), "{set_aside:?}");
    assert_eq!(runtime(&state).unwrap().1, Some(3));
    assert_eq!(count(&state, "usage_event"), 1);
}

#[test]
fn broca_stopped_attempt_marks_only_the_shares_and_derived_readings_that_use_estimates() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "derived-estimates", 1);
    let mut fact = captured_attempt("cancel-text.model_attempt.json");
    let mut second_share = fact["usage_by_model"][0].clone();
    second_share["segment_fact_id"] = json!("synthetic-second-share");
    second_share["usage"] = json!({
        "output_tokens": 9,
        "cache_write_tokens": 8,
        "cache_write_5m_tokens": 5,
        "cache_write_1h_tokens": 3,
    });
    fact["usage_by_model"][0]["usage"] = json!({
        "input_tokens": 5,
        "output_tokens": 13,
        "reasoning_tokens": 3,
    });
    fact["usage_by_model"]
        .as_array_mut()
        .unwrap()
        .push(second_share);
    fact["estimated"] = json!(["input_tokens", "cache_write_tokens", "reasoning_tokens"]);
    append_attempt(&path, 1, fact);
    let state = test_state();
    drain(&state, &path);
    assert!(set_aside_rows(&state).is_empty());
    assert_eq!(count(&state, "broca_attempt_detail"), 2);
    assert_eq!(
        read_rows(
            &state,
            "SELECT a.share_index,m.role,m.unit,m.quantity_units,x.event_key IS NOT NULL
         FROM broca_attempt_detail a JOIN measurement m USING(event_key)
         LEFT JOIN measurement_estimate x USING(event_key,role,unit)
         ORDER BY a.share_index,m.role,m.unit",
            |r| Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, bool>(4)?
            ))
        ),
        [
            (0, "input", "token", 5, true),
            (0, "output", "token", 10, true),
            (0, "reasoning", "token", 3, true),
            (1, "cache_write", "token_cache_1h", 3, true),
            (1, "cache_write", "token_cache_5m", 5, true),
            (1, "output", "token", 9, false),
        ]
        .map(|(share, role, unit, quantity, estimated)| (
            share,
            role.into(),
            unit.into(),
            quantity,
            estimated
        ))
    );
}
