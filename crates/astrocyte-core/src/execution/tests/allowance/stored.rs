use super::*;

#[test]
fn fast_runs_paid_list_and_rows_match_raw_across_filters_and_day_cuts() {
    let conn = test_support::conn();
    two_days(&conn);
    paid(&conn, "a-full", Some("a"), "free", FROM + HOUR, 2_000_001);
    paid(&conn, "b-full", Some("b"), "paid", FROM + HOUR, 12_000_001);
    paid(&conn, "a-zero", Some("a"), "zero", FROM + HOUR, 0);
    rebuild_hours(&conn);
    // The hour was built before this key became eligible for free usage.
    allow(&conn, "paid", "2025-01");
    assert_eq!(text(&conn, "SELECT DISTINCT p.value FROM valuation_run_paid_cell c JOIN summary_value p ON p.value_id=c.payer ORDER BY 1"), ["free", "paid"]);
    let keys = list(&conn, &json!({}), Kolkata)["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["key"].clone())
        .collect::<Vec<_>>();
    let read = |conn: &Connection, zone, filter: &Value| {
        let query = serde_json::from_value(json!({"v":2,"from_ms":FROM,"to_ms":TO,
            "include_unmanaged":true,"where":filter}))
        .unwrap();
        let list = read::list(
            conn,
            &query,
            Some(COMPUTER),
            StatusSnapshot::default(),
            TO,
            zone,
        )
        .unwrap();
        let query = serde_json::from_value(json!({"v":2,"from_ms":FROM,"to_ms":TO,"keys":keys,
            "include_unmanaged":true,"where":filter}))
        .unwrap();
        let rows = read::rows(
            conn,
            &query,
            Some(COMPUTER),
            StatusSnapshot::default(),
            TO,
            zone,
            &read::TotalsCache::default(),
        )
        .unwrap();
        (
            serde_json::to_string(&list).unwrap(),
            serde_json::to_string(&rows).unwrap(),
        )
    };
    let tx = conn.unchecked_transaction().unwrap();
    let filters = [
        json!({}),
        json!({"runner":[{"runner":"broca"}]}),
        json!({"workspace":[null],"alfonso":[null],"project_id":[null]}),
        json!({"work":[{"workload":"interactive"}]}),
        json!({"status":["running"]}),
    ];
    for zone in [Kolkata, UTC] {
        for filter in &filters {
            let built = read(&tx, zone, filter);
            tx.execute_batch("SAVEPOINT raw; UPDATE valuation_run_hour SET paid_built=0; DELETE FROM valuation_run_paid_cell;").unwrap();
            assert_eq!(read(&tx, zone, filter), built, "{zone}: {filter}");
            tx.execute_batch("ROLLBACK TO raw; RELEASE raw").unwrap();
        }
    }
    tx.rollback().unwrap();
    // The paid cells stay with the run when it moves to a job.
    facts(
        &conn,
        vec![
            job_fact("owner", "job", None),
            run_fact("owned", "b", Some("job"), None),
        ],
    );
    let runs = list(&conn, &json!({}), Kolkata);
    assert!(runs["rows"]
        .as_array()
        .unwrap()
        .iter()
        .any(|r| r["key"]["kind"] == "job"));
    let after_move = read(&conn, Kolkata, &json!({}));
    conn.execute_batch(
        "UPDATE valuation_run_hour SET paid_built=0; DELETE FROM valuation_run_paid_cell;",
    )
    .unwrap();
    assert_eq!(read(&conn, Kolkata, &json!({})), after_move);
}

#[test]
fn fast_runs_paid_late_payer_link_and_price_are_visible_before_upkeep() {
    let conn = test_support::conn();
    call(
        &conn,
        "thalamus",
        "pi",
        "late",
        json!({"auth_selection":"free",
        "measurements":[test_support::measurement("input", Some(1))]}),
        FROM + HOUR,
    );
    charge(&conn, "late", 12_000_000);
    allow(&conn, "free", "2025-01");
    rebuild_hours(&conn);
    let all = json!({});
    let original = list(&conn, &all, UTC);
    assert_eq!(original["totals"]["cost"], usd(2_000_000));
    assert_eq!(
        original["totals"]["earlier_calls"][0]["cost"],
        usd(2_000_000)
    );
    assert_eq!(original["rows"], json!([]));

    payer_link(&conn, "late", "attempt", "turn", "session", "raw-run");
    let linked = list(&conn, &all, UTC);
    assert_eq!(linked["rows"][0]["range"]["cost"], usd(2_000_000));
    assert_eq!(linked["totals"]["earlier_calls"], json!([]));
    assert_eq!(linked["totals"]["cost"], usd(2_000_000));
    rebuild_hours(&conn);
    assert_eq!(list(&conn, &all, UTC), linked);

    write(&conn, |tx| {
        tx.execute_batch("UPDATE usage_event SET pricing_generation=2;
        INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
        charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,
        catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,supersedes)
        SELECT event_key,role,unit,2,outcome,charge_basis,basis_covered,currency,13000000,
            rate_units,rate_exponent,floor_state,catalog_source,101,catalog_entry,origin,101,charge_key
        FROM priced_charge WHERE pricing_generation=1;").unwrap()
    });
    let repriced = list(&conn, &all, UTC);
    assert_eq!(repriced["totals"]["cost"], usd(3_000_000));
    rebuild_hours(&conn);
    assert_eq!(list(&conn, &all, UTC), repriced);
}
