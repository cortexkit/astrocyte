use super::super::super::perf_tests::captured;
use super::*;

const KOLKATA: Tz = chrono_tz::Asia::Kolkata;
const MIDNIGHT_IN_KOLKATA: i64 = 18 * HOUR_MS + HOUR_MS / 2;

fn finish_spans(conn: &mut Connection, zone: Tz, now: i64, days: usize) -> SummaryMaintenance {
    let mut maintenance = SummaryMaintenance::default();
    for _ in 0..(5 * days + 2) {
        span_step(conn, &mut maintenance, now, zone);
    }
    maintenance
}

fn report(conn: &Connection, query: &ReportRequest, now: i64, zone: Tz) -> SpendReport {
    crate::report::spend_report_in_zone(conn, query, now, zone).unwrap()
}

fn json_report(reply: &SpendReport) -> String {
    serde_json::to_string(reply).unwrap()
}

fn reads(sql: &[String], table: &str) -> usize {
    let needle = format!("FROM {table} WHERE");
    sql.iter().filter(|query| query.contains(&needle)).count()
}

fn ledger_reads(sql: &[String]) -> usize {
    sql.iter()
        .filter(|query| {
            query.starts_with("SELECT event_key,occurred_at_ms,currency")
                && query.contains("occurred_at_ms>=")
        })
        .count()
}

#[test]
fn fast_reports_ordinary_month_uses_whole_and_split_spans_instead_of_live_calls() {
    for zone in [Tz::UTC, KOLKATA] {
        let mut conn = conn();
        let mut offsets = vec![HOUR_MS, 2 * HOUR_MS];
        if zone == KOLKATA {
            offsets.extend([MIDNIGHT_IN_KOLKATA - 1, MIDNIGHT_IN_KOLKATA]);
        }
        let mut calls: Vec<_> = (0..30)
            .flat_map(|day| offsets.iter().map(move |&offset| (day, offset)))
            .collect();
        let mut seed = if zone == Tz::UTC { 41_u64 } else { 77_u64 };
        calls.sort_by_cached_key(|_| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            seed
        });
        for (day, offset) in calls {
            paid_call_in_folder(
                &mut conn,
                &format!("{day}-{offset}"),
                Some(day * DAY_MS + offset),
                Some("payer"),
                1,
                Some(&format!("/workspace/{offset}")),
            );
        }
        summary_fixture(&mut conn);
        let now = 30 * DAY_MS;
        let mut maintenance = finish_spans(&mut conn, zone, now, 30);
        let query = request(json!({"grouping":["harness"], "grain":"range",
            "timezone":zone.name(), "to_ms":now}));
        let read = || report(&conn, &query, now, zone);
        let (fast, fast_sql, fast_steps) = captured(&conn, read);
        let ((), idle, idle_steps) = captured(&conn, || {
            assert!(!maintenance.read_span(&conn, now, zone).unwrap());
        });
        assert_eq!(idle.len(), 1);
        assert!(idle[0].contains("INDEXED BY attribution_span_stale"));
        assert!(idle_steps < 50, "{idle_steps} idle steps");
        conn.execute("UPDATE attribution_span SET built=0", [])
            .unwrap();
        let (slow, slow_sql, slow_steps) = captured(&conn, read);
        let split = zone == KOLKATA;
        assert_eq!(fast.totals[0].events_total, if split { 120 } else { 60 });
        assert_eq!(json_report(&fast), json_report(&slow), "{zone}");
        assert_eq!(
            reads(&fast_sql, "valuation_span_cell"),
            if split { 90 } else { 30 }
        );
        assert_eq!(
            reads(&fast_sql, "valuation_cell"),
            if split { 30 } else { 0 }
        );
        assert_eq!(
            reads(&slow_sql, "valuation_cell"),
            if split { 90 } else { 60 }
        );
        assert_eq!(ledger_reads(&fast_sql), 0);
        assert_eq!(ledger_reads(&slow_sql), if split { 60 } else { 0 });
        let rows: i64 = conn
            .query_row("SELECT count(*) FROM valuation_span_cell", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            rows,
            if split { 90 } else { 30 },
            "folders share a span cell"
        );
        println!("{zone}: {} -> {} SQL statements, {slow_steps} -> {fast_steps} VM steps; idle {idle_steps}", slow_sql.len(), fast_sql.len());
    }
}

#[test]
fn fast_reports_ordinary_span_bytes_match_by_grain_origin_and_filter() {
    // Both folders collapse to one key. The two payers and the two plan
    // records must remain separate even when the report doesn't name them.
    let mut conn = conn();
    allowance(&conn, "payer", "1", "request");
    allowance(&conn, "other", "2", "token");
    plan(
        &conn,
        PlanLedger::Account,
        "provider",
        "account",
        0,
        Some(10 * HOUR_MS),
    );
    plan(
        &conn,
        PlanLedger::Account,
        "provider",
        "account",
        10 * HOUR_MS,
        None,
    );
    for (id, offset, payer, folder) in [
        ("late", MIDNIGHT_IN_KOLKATA, "payer", "/home/a"),
        ("first", HOUR_MS, "payer", "/home/a"),
        ("outside", 2 * HOUR_MS, "other", "/home/b"),
        ("cross", MIDNIGHT_IN_KOLKATA - 1, "other", "/home/b"),
        ("second", 2 * HOUR_MS, "payer", "/home/b"),
    ] {
        paid_call_in_folder(&mut conn, id, Some(offset), Some(payer), 1, Some(folder));
    }
    paid_call(&mut conn, "undated", None, "payer", 2);
    for (id, hour) in [("plan-before", 3), ("plan-after", 11)] {
        call(
            &mut conn,
            id,
            hour * HOUR_MS,
            "session-a",
            "a",
            "subscription_included",
            hour,
        );
    }
    summary_fixture(&mut conn);
    for zone in [Tz::UTC, chrono_tz::Europe::Madrid, KOLKATA] {
        finish_spans(&mut conn, zone, DAY_MS, 1);
        let mut cached = Vec::new();
        for grain in ["range", "day", "week", "month", "hour"] {
            if grain == "hour" && zone == KOLKATA {
                continue;
            }
            for origin in ["cortexkit", "unmanaged"] {
                for (grouping, filter) in [
                    (json!(["harness"]), json!({"provider":["provider"]})),
                    (json!(["runner", "charge_basis"]), json!({"model":["a"]})),
                    (
                        json!(["account", "plan_account"]),
                        json!({"auth_selection":["selected-key",null]}),
                    ),
                    (json!(["plan"]), json!({"harness":["opencode",null]})),
                    (json!(["producer", "work_class"]), json!({"plan":["api"]})),
                    (json!(["project"]), json!({})),
                    (json!(["harness"]), json!({"project":["/home/a"]})),
                ] {
                    let mut filters = filter.as_object().unwrap().clone();
                    filters.insert("origin".into(), json!([origin]));
                    let query = request(json!({"grouping":grouping, "where":filters,
                        "timezone":zone.name(), "grain":grain}));
                    let (reply, sql, _) = captured(&conn, || report(&conn, &query, DAY_MS, zone));
                    if grouping == json!(["project"]) || filters.contains_key("project") {
                        assert_eq!(reads(&sql, "valuation_span_cell"), 0);
                    }
                    cached.push((query, json_report(&reply)));
                }
            }
        }
        let unbounded = request(json!({"grouping":["harness"],"from_ms":null,"to_ms":null}));
        let (reply, sql, _) = captured(&conn, || report(&conn, &unbounded, DAY_MS, zone));
        assert_eq!(reply.undated.events_undated, 1);
        assert_eq!(reads(&sql, "valuation_span_cell"), 0);
        let tx = conn.transaction().unwrap();
        tx.execute("DELETE FROM valuation_span_cell", []).unwrap();
        for (query, expected) in cached {
            assert_eq!(
                json_report(&report(&tx, &query, DAY_MS, zone)),
                expected,
                "{zone}: {} {:?} {:?}",
                query.grain,
                query.grouping,
                query.filters
            );
        }
    }
}

#[test]
fn fast_reports_ordinary_split_rejects_wrong_ranges_and_partial_populations() {
    let mut conn = conn();
    for (id, offset) in [("before", -1), ("after", 0)] {
        paid_call(
            &mut conn,
            id,
            Some(MIDNIGHT_IN_KOLKATA + offset),
            "payer",
            2,
        );
    }
    summary_fixture(&mut conn);
    finish_spans(&mut conn, KOLKATA, DAY_MS, 1);
    let query = request(json!({"grouping":["harness"], "timezone":KOLKATA.name()}));
    let read = || report(&conn, &query, DAY_MS, KOLKATA);
    let (cached, sql, _) = captured(&conn, read);
    let expected = json_report(&cached);
    assert_eq!(reads(&sql, "valuation_span_cell"), 2);
    assert_eq!(ledger_reads(&sql), 0);

    conn.execute(
        "UPDATE attribution_span SET to_ms=to_ms+1 WHERE to_ms=?1",
        [MIDNIGHT_IN_KOLKATA],
    )
    .unwrap();
    let (wrong_end, sql, _) = captured(&conn, read);
    assert_eq!(reads(&sql, "valuation_span_cell"), 0);
    assert_eq!(ledger_reads(&sql), 2);
    assert_eq!(json_report(&wrong_end), expected);

    conn.execute(
        "UPDATE attribution_span SET to_ms=to_ms-1 WHERE to_ms=?1",
        [MIDNIGHT_IN_KOLKATA + 1],
    )
    .unwrap();
    conn.execute(
        "DELETE FROM valuation_span_cell WHERE span_id IN (
        SELECT span_id FROM attribution_span WHERE to_ms=?1)",
        [MIDNIGHT_IN_KOLKATA],
    )
    .unwrap();
    let (missing, sql, _) = captured(&conn, read);
    assert_eq!(reads(&sql, "valuation_span_cell"), 2);
    assert_eq!(ledger_reads(&sql), 2);
    assert_eq!(json_report(&missing), expected);
}

#[test]
fn fast_reports_ordinary_span_without_a_payer_falls_back_to_hours() {
    let mut conn = conn();
    allowance(&conn, "payer", "1", "request");
    paid_call(&mut conn, "known-one", Some(HOUR_MS), "payer", 1);
    paid_call(&mut conn, "known-two", Some(2 * HOUR_MS), "payer", 1);
    paid_call_in_folder(&mut conn, "unknown", Some(3 * HOUR_MS), None, 2, None);
    summary_fixture(&mut conn);
    finish_spans(&mut conn, Tz::UTC, DAY_MS, 1);
    let query = request(json!({"grouping":["harness"]}));
    let read = || report(&conn, &query, DAY_MS, Tz::UTC);
    let (reply, sql, _) = captured(&conn, read);
    assert_eq!(reads(&sql, "valuation_span_cell"), 1);
    assert_eq!(reads(&sql, "valuation_cell"), 3);
    assert_eq!(reply.totals[0].metered_nanos, 9);
    conn.execute("UPDATE attribution_span SET built=0", [])
        .unwrap();
    assert_eq!(json_report(&reply), json_report(&read()));
}

#[test]
fn fast_runs_fee_days_use_complete_spans_and_match_hourly_replies() {
    use crate::execution::{read, StatusSnapshot};

    let now = 30 * DAY_MS;
    let mut conn = conn();
    plan(
        &conn,
        PlanLedger::Account,
        "provider",
        "account",
        0,
        Some(15 * DAY_MS),
    );
    plan(
        &conn,
        PlanLedger::Account,
        "provider",
        "account",
        15 * DAY_MS,
        None,
    );
    for day in 0..30 {
        for (number, offset) in [
            HOUR_MS,
            2 * HOUR_MS,
            MIDNIGHT_IN_KOLKATA - 1,
            MIDNIGHT_IN_KOLKATA,
        ]
        .into_iter()
        .enumerate()
        {
            event(
                &mut conn,
                &format!("covered-{day}-{number}"),
                day * DAY_MS + offset,
                "a",
                Some("account"),
                None,
                "subscription_included",
                8,
            );
        }
    }
    event_with_runner(
        &mut conn,
        "outside",
        HOUR_MS,
        "a",
        Some("account"),
        None,
        "subscription_included",
        100,
        None,
    );
    rate(&conn, "a", 1_000_000_000);
    summary_fixture(&mut conn);
    for zone in [Tz::UTC, KOLKATA] {
        finish_spans(&mut conn, zone, now, 30);
        let query = serde_json::from_value(json!({"v":2,"from_ms":HOUR_MS + 1,"to_ms":now,
            "include_unmanaged":true}))
        .unwrap();
        let list = |conn: &Connection| {
            let reply = read::list(
                conn,
                &query,
                Some("computer"),
                StatusSnapshot::default(),
                now,
                zone,
            )
            .unwrap();
            serde_json::to_string(&reply).unwrap()
        };
        let (fast, fast_sql, fast_steps) = captured(&conn, || list(&conn));
        let tx = conn.transaction().unwrap();
        tx.execute("DELETE FROM valuation_span_cell", []).unwrap();
        let (slow, slow_sql, slow_steps) = captured(&tx, || list(&tx));
        assert_eq!(fast, slow, "{zone}");
        let weight_reads = |sql: &[String]| {
            sql.iter()
                .filter(|query| query.contains("FROM valuation_cell\n"))
                .count()
        };
        assert_eq!(weight_reads(&fast_sql), 0, "{zone}");
        assert_eq!(weight_reads(&slow_sql), 30, "{zone}");
        println!(
            "{zone}: fee days {} -> {} SQL statements, {slow_steps} -> {fast_steps} VM steps",
            slow_sql.len(),
            fast_sql.len()
        );
        tx.rollback().unwrap();
        if zone == Tz::UTC {
            let tx = conn.transaction().unwrap();
            // A built span must not hide that its valuation belongs to an old
            // generation, even if its attribution and population still match.
            tx.execute(
                "UPDATE valuation_hour SET config_generation=NULL WHERE kind=0 AND hour_number=1",
                [],
            )
            .unwrap();
            let (stale, sql, _) = captured(&tx, || list(&tx));
            assert_eq!(weight_reads(&sql), 1);
            tx.execute("DELETE FROM valuation_span_cell", []).unwrap();
            assert_eq!(stale, list(&tx));
            assert_ne!(stale, fast);
        }
    }
}
