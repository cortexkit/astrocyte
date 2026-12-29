#[test]
fn multiplier_event_scan_seeks_the_bounded_time_index() {
    let conn = conn();
    account_event(
        &conn,
        "plan-call",
        "pi",
        "openai",
        "m",
        "subscription_included",
        1,
        &[("input", "fixture", 10)],
    );
    for sql in [
        for_events_sql(&plan_call_predicate()),
        plan_or_nameless_calls_sql(),
    ] {
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([0, HOUR_MS], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .join("\n");
        assert!(
            plan.lines().any(|line| line.starts_with("SEARCH e ")
                && line
                    .contains("usage_event_summary_time (occurred_at_ms>? AND occurred_at_ms<?)")),
            "{plan}"
        );
        assert!(
            !plan.lines().any(|line| line.starts_with("SCAN e")),
            "{plan}"
        );
    }
}

#[test]
fn multiplier_event_scan_results_do_not_depend_on_event_key_order() {
    use crate::rate_era;

    let end = 3 * DAY;
    let run = |reverse: bool| {
        let mut conn = conn();
        let rate = json!({
            "from_ms": 0, "state": "value", "value": {
                "state": "priced", "currency": "USD", "exponent": 0,
                "units": 2, "unit_provenance": {"kind": "stated"}
            }
        });
        let history = serde_json::from_value(json!({
            "source": "fixture", "provider_id": "openai", "model_id": "m",
            "fact_prefix": "rate.", "eras": [],
            "served_by_key": {"rate.input": [&rate], "rate.output": [&rate]}
        }))
        .unwrap();
        let fetched = rate_era::fetched(history, "openai", "m", None).unwrap();
        rate_era::publish(&conn, &fetched, 1).unwrap();
        let rates = rate_era::resolved_rates(
            &conn,
            &BTreeSet::from([("openai".into(), "m".into())]),
            end,
        )
        .unwrap();

        // Pace requires a routing-eligible observation. Three steady days qualify.
        for minute in (0..=3 * 24 * 60).step_by(5) {
            reset_reading(
                &conn,
                "acct",
                minute * 60_000,
                minute as f64 / 60.0,
                14 * DAY,
            );
        }
        let mut hours: Vec<_> = (3..72).step_by(6).collect();
        if reverse {
            hours.reverse();
        }
        for hour in hours {
            account_event(
                &conn,
                &format!("call-{hour}"),
                "pi",
                "openai",
                "m",
                "subscription_included",
                hour * HOUR_MS + 1,
                &[("input", "fixture", 250_000), ("output", "fixture", 50_000)],
            );
        }

        let valuation = calibration_pool_row(&conn, end, &rates);
        assert!(
            valuation.routing_eligible,
            "{:?}",
            valuation.eligibility_reasons
        );
        let tx = conn.transaction().unwrap();
        insert_observation_in_tx(&tx, &valuation).unwrap();
        tx.commit().unwrap();
        let pace = multiplier_pace(&conn, &pace_request(end, None, None)).unwrap();
        let tx = conn.transaction().unwrap();
        let hours = fleet::read_multiplier_hours(
            &tx,
            &fleet::MultiplierHoursRequest {
                provider: "codex".into(),
                interval_start_ms: 0,
                interval_end_ms: end,
                snapshot_at_ms: end,
                cuts_ms: Vec::new(),
            },
            end,
        )
        .unwrap();
        tx.commit().unwrap();
        (valuation, pace, hours)
    };

    let (valuation, pace, hours) = run(true);
    assert_eq!(valuation.api_nanos, 7_200_000_000);
    assert_eq!(valuation.api_nanos_by_model[0].events, 12);
    assert_eq!(pace["hours"][3]["producers"]["pi"]["list_nanos"], 600_000_000);
    assert_eq!(pace["hours"][3]["producers"]["pi"]["events"], 1);
    assert_eq!(hours.slices.len(), 12);
    assert_eq!(hours.slices[0].start_ms, 3 * HOUR_MS);
    assert_eq!(hours.slices[0].state, fleet::SliceState::Clean);
    assert_eq!(hours.slices[0].usage.tokens.input, 250_000);
    assert_eq!(hours.slices[0].usage.tokens.output, 50_000);
    assert_eq!((valuation, pace, hours), run(false));
}
