use super::*;

#[path = "half_hour_report_tests.rs"]
mod half_hour_report_tests;
#[path = "ordinary_span_tests.rs"]
mod ordinary_span_tests;
#[path = "runs_paid_tests.rs"]
mod runs_paid_tests;
#[path = "worker_folder_tests.rs"]
mod worker_folder_tests;

fn paid_call(conn: &mut Connection, id: &str, at: Option<i64>, payer: &str, tokens: i64) -> i64 {
    paid_call_in_folder(conn, id, at, Some(payer), tokens, None)
}

fn paid_call_in_folder(
    conn: &mut Connection,
    id: &str,
    at: Option<i64>,
    payer: Option<&str>,
    tokens: i64,
    folder: Option<&str>,
) -> i64 {
    let mut event: ingest::EventRecordRequest = serde_json::from_value(json!({
        "producer":"opencode", "producer_ref":id, "provider":"provider", "model":"a",
        "harness":"opencode", "session":"session-a", "occurred_at_ms":at, "charge_basis":"metered_api",
        "project_root":folder,
        "measurements":[
            {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":tokens,"quantity_exponent":0},
            {"role":"request","unit":"request","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
    })).unwrap();
    event.runner = (id != "outside").then(|| "thalamus".into());
    event.auth_selection = payer.map(|_| "selected-key".into());
    event.resolved_credential = payer.map(str::to_owned);
    let saved = ingest::record_event(conn, &event, 1).unwrap();
    let key = conn
        .query_row(
            "SELECT event_key FROM usage_event WHERE event_id=?1",
            [saved.event_id],
            |r| r.get(0),
        )
        .unwrap();
    price(conn, key, "metered_api", tokens);
    key
}

fn paid_drain(conn: &mut Connection, now: i64, hours: usize) {
    paid_drain_in(conn, now, hours, Tz::UTC);
}

fn paid_drain_in(conn: &mut Connection, now: i64, hours: usize, zone: Tz) {
    let mut build = SummaryMaintenance::default();
    for _ in 0..hours {
        let reader = conn.transaction().unwrap();
        assert!(build.read_paid(&reader, now, zone).unwrap());
        reader.commit().unwrap();
        let writer = conn.transaction().unwrap();
        assert!(build.publish_paid(&writer).unwrap());
        writer.commit().unwrap();
    }
    assert!(
        !build.read_paid(conn, now, zone).unwrap(),
        "paid hours remain"
    );
}

fn allowance(conn: &Connection, payer: &str, amount: &str, unit: &str) {
    conn.execute(
        "INSERT INTO vault_allowance_history VALUES(?1,'1970-01',?2,?3,1)",
        params![payer, amount, unit],
    )
    .unwrap();
}

fn spend(conn: &mut Connection, query: &ReportRequest, zone: Tz) -> SpendReport {
    let tx = conn.transaction().unwrap();
    crate::report::spend_report_in_zone(&tx, query, 2 * DAY_MS, zone).unwrap()
}

#[test]
fn fast_reports_paid_credit_rounds_once_per_local_day_and_includes_new_keys() {
    let mut conn = conn();
    for hour in [1, 2] {
        paid_call(
            &mut conn,
            &format!("hour-{hour}"),
            Some(hour * HOUR_MS),
            "new-key",
            1,
        );
    }
    summaries(&mut conn);
    drain(&mut conn);
    paid_drain(&mut conn, DAY_MS, 2);
    let query = request(json!({"grouping":["model","workload"],"grain":"range"}));
    assert_eq!(spend(&mut conn, &query, Tz::UTC).totals[0].total_nanos, 6);
    // Both hours were cached before the key had an allowance. Two three-nano
    // calls at half price bill three nanos together, not two nanos per hour.
    allowance(&conn, "new-key", "1", "request");
    let cached = spend(&mut conn, &query, Tz::UTC);
    assert_eq!(cached.totals[0].total_nanos, 3);
    assert_eq!(cached.rows[0].metered_nanos, 3);
    conn.execute_batch(
        "DELETE FROM paid_call_cell; DELETE FROM paid_key_usage;
                        UPDATE attribution_hour SET paid_revision=NULL;",
    )
    .unwrap();
    assert_eq!(
        serde_json::to_string(&cached).unwrap(),
        serde_json::to_string(&spend(&mut conn, &query, Tz::UTC)).unwrap()
    );
}

#[test]
fn fast_reports_paid_late_call_is_visible_before_rebuild() {
    let mut conn = conn();
    allowance(&conn, "payer", "1", "request");
    paid_call(&mut conn, "early", Some(HOUR_MS + 1), "payer", 1);
    summaries(&mut conn);
    drain(&mut conn);
    paid_drain(&mut conn, DAY_MS, 1);
    let query = request(json!({"grouping":["workload"],"grain":"range"}));
    assert_eq!(spend(&mut conn, &query, Tz::UTC).totals[0].total_nanos, 0);
    paid_call(&mut conn, "late", Some(HOUR_MS + 2), "payer", 3);
    let late = spend(&mut conn, &query, Tz::UTC);
    assert_eq!(late.totals[0].events_total, 2);
    assert_eq!(late.totals[0].total_nanos, 6);
    assert_eq!(late.rows[0].metered_nanos, 6);
    conn.execute_batch(
        "DELETE FROM paid_call_cell; DELETE FROM paid_key_usage;
                        UPDATE attribution_hour SET paid_revision=NULL;",
    )
    .unwrap();
    assert_eq!(
        serde_json::to_string(&late).unwrap(),
        serde_json::to_string(&spend(&mut conn, &query, Tz::UTC)).unwrap()
    );
}

fn span_step(
    conn: &mut Connection,
    maintenance: &mut SummaryMaintenance,
    now: i64,
    zone: Tz,
) -> bool {
    let read = conn.transaction().unwrap();
    let ready = maintenance.read_span(&read, now, zone).unwrap();
    read.commit().unwrap();
    if !ready {
        return false;
    }
    let tx = conn.transaction().unwrap();
    let published = maintenance.publish_span(&tx).unwrap();
    tx.commit().unwrap();
    published
}

fn summary_fixture(conn: &mut Connection) {
    rate(conn, "a", 1_000_000_000);
    summaries(conn);
    drain(conn);
}

fn cached_spans(conn: &Connection) -> Vec<(i64, i64, bool)> {
    conn.prepare("SELECT first_hour,last_hour,built FROM attribution_span ORDER BY 1,2")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn fast_reports_span_stale_and_calendar_work_take_turns() {
    let mut conn = conn();
    // Both old spans are queued but still waiting for their hourly inputs.
    // The restart walk has a different, empty day it can build right away.
    conn.execute_batch(
        "INSERT INTO summary_hour(kind,hour_number,revision) VALUES(0,0,1),(0,24,1);
         INSERT INTO attribution_span(first_hour,last_hour,from_ms,to_ms,built)
         VALUES(0,23,0,86400000,0),(24,47,86400000,172800000,0);",
    )
    .unwrap();
    let mut maintenance = SummaryMaintenance::default();
    let now = 3 * DAY_MS;
    assert!(maintenance.read_span(&conn, now, Tz::UTC).unwrap());
    let tx = conn.transaction().unwrap();
    assert!(
        !maintenance.publish_span(&tx).unwrap(),
        "select stale work first"
    );
    tx.commit().unwrap();
    assert_eq!(cached_spans(&conn), [(0, 23, false), (24, 47, false)]);
    assert!(span_step(&mut conn, &mut maintenance, now, Tz::UTC));
    assert_eq!(
        cached_spans(&conn),
        [(0, 23, false), (24, 47, false), (48, 71, true)]
    );
}

#[test]
fn fast_reports_span_walk_skips_at_most_32_complete_days() {
    let mut conn = conn();
    conn.execute_batch(
        "INSERT INTO summary_hour(kind,hour_number,revision) VALUES(0,0,1);
         WITH RECURSIVE days(d) AS (VALUES(1) UNION ALL SELECT d+1 FROM days WHERE d<32)
         INSERT INTO attribution_span(first_hour,last_hour,from_ms,to_ms,built)
         SELECT d*24,d*24+23,d*86400000,(d+1)*86400000,1 FROM days;",
    )
    .unwrap();
    let mut maintenance = SummaryMaintenance::default();
    let now = 33 * DAY_MS;
    assert!(!maintenance.read_span(&conn, now, Tz::UTC).unwrap());
    assert_eq!(cached_spans(&conn).len(), 32);
    assert!(span_step(&mut conn, &mut maintenance, now, Tz::UTC));
    assert_eq!(cached_spans(&conn)[0], (0, 23, false));
}

#[test]
fn fast_reports_span_is_rejected_if_any_hour_changes_or_a_new_hour_appears() {
    let mut conn = conn();
    paid_call(&mut conn, "early", Some(HOUR_MS + 1), "payer", 1);
    let second = paid_call(&mut conn, "later", Some(10 * HOUR_MS), "payer", 2);
    summary_fixture(&mut conn);
    let mut spans = SummaryMaintenance::default();
    assert!(span_step(&mut conn, &mut spans, DAY_MS, Tz::UTC));
    assert_eq!(cached_spans(&conn), [(0, 23, true)]);
    let query = request(json!({"grouping":["workload"],"grain":"range"}));

    // Replace a price head without changing population. The span's count alone
    // cannot tell the report that the old value is no longer current.
    conn.execute(
        "UPDATE usage_event SET pricing_generation=2 WHERE event_key=?1",
        [second],
    )
    .unwrap();
    conn.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,supersedes)
      SELECT event_key,role,unit,2,outcome,charge_basis,basis_covered,currency,12,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,charge_key
      FROM priced_charge WHERE event_key=?1", [second]).unwrap();
    // Even an incorrect completion mark must not override the per-hour check.
    conn.execute("UPDATE attribution_span SET built=1", [])
        .unwrap();
    let (repriced, sql, _) = super::super::perf_tests::captured(&conn, || {
        crate::report::spend_report_in_zone(&conn, &query, 2 * DAY_MS, Tz::UTC).unwrap()
    });
    assert_eq!(repriced.totals[0].total_nanos, 15);
    assert!(!sql
        .iter()
        .any(|q| q.contains("FROM attribution_span_cell WHERE")));

    summary_fixture(&mut conn);
    assert!(span_step(&mut conn, &mut spans, DAY_MS, Tz::UTC));
    paid_call(&mut conn, "new-hour", Some(15 * HOUR_MS), "payer", 3);
    assert_eq!(cached_spans(&conn), [(0, 23, false)]);
    let late = spend(&mut conn, &query, Tz::UTC);
    assert_eq!(late.totals[0].events_total, 3);
    assert_eq!(late.totals[0].total_nanos, 24);
    summary_fixture(&mut conn);
    // The ordered retry walk may finish its previous turn before restarting.
    span_step(&mut conn, &mut spans, DAY_MS, Tz::UTC);
    if cached_spans(&conn) == [(0, 23, false)] {
        assert!(span_step(&mut conn, &mut spans, DAY_MS, Tz::UTC));
    }
    assert_eq!(cached_spans(&conn), [(0, 23, true)]);
    let (late_cached, sql, _) = super::super::perf_tests::captured(&conn, || {
        crate::report::spend_report_in_zone(&conn, &query, 2 * DAY_MS, Tz::UTC).unwrap()
    });
    assert!(sql
        .iter()
        .any(|q| q.contains("FROM attribution_span_cell WHERE")));
    assert_eq!(late_cached.totals[0].total_nanos, 24);
}

#[test]
fn fast_reports_span_falls_back_for_new_owners_plans_and_catalog_prices() {
    let mut conn = conn();
    let event = call(
        &mut conn,
        "covered",
        HOUR_MS,
        "session-a",
        "a",
        "subscription_included",
        1,
    );
    let query = request(json!({"grouping":["alfonso"],"grain":"range"}));
    let ordinary = request(json!({"grouping":["harness"],"grain":"range"}));
    let read = |conn: &Connection| {
        crate::report::spend_report_in_zone(conn, &query, 2 * DAY_MS, Tz::UTC).unwrap()
    };
    let rebuild = |conn: &mut Connection| {
        summaries(conn);
        // A new owner queues attribution without making the ordinary summary dirty.
        if attribution::next_summary(conn, None).unwrap().is_some() {
            let mut summary = SummaryMaintenance::default();
            let tx = conn.transaction().unwrap();
            assert!(summary.read_chunk(&tx, AFTER_EVERY_HOUR_MS).unwrap());
            assert!(summary.publish(&tx, AFTER_EVERY_HOUR_MS).unwrap().published);
            tx.commit().unwrap();
        }
        drain(conn);
        let mut spans = SummaryMaintenance::default();
        // A fresh worker first checks the existing day, then its stale index.
        for _ in 0..2 {
            if span_step(conn, &mut spans, DAY_MS, Tz::UTC) {
                break;
            }
        }
        assert_eq!(cached_spans(conn), [(0, 23, true)]);
    };
    let check_fallback = |conn: &Connection| {
        // A stale built mark cannot authorize a span if any input is not current.
        conn.execute("UPDATE attribution_span SET built=1", [])
            .unwrap();
        let (actual, sql, _) = super::super::perf_tests::captured(conn, || read(conn));
        assert!(!sql
            .iter()
            .any(|q| q.contains("FROM attribution_span_cell WHERE")));
        let ordinary_read =
            || crate::report::spend_report_in_zone(conn, &ordinary, 2 * DAY_MS, Tz::UTC).unwrap();
        let (ordinary_before, sql, _) = super::super::perf_tests::captured(conn, ordinary_read);
        assert!(!sql
            .iter()
            .any(|q| q.contains("FROM valuation_span_cell WHERE")));
        conn.execute("UPDATE attribution_span SET built=0", [])
            .unwrap();
        assert_eq!(json!(ordinary_before), json!(ordinary_read()));
        assert_eq!(
            serde_json::to_string(&actual).unwrap(),
            serde_json::to_string(&read(conn)).unwrap()
        );
        actual
    };
    rate(&conn, "a", 1_000_000_000);
    rebuild(&mut conn);
    conn.execute(
        "INSERT INTO media_caller(event_key,agent_id) VALUES(?1,'new-owner')",
        [event],
    )
    .unwrap();
    assert_eq!(cached_spans(&conn), [(0, 23, false)]);
    assert_eq!(
        check_fallback(&conn).rows[0].grouping["alfonso"].as_deref(),
        Some("new-owner")
    );
    rebuild(&mut conn);
    plan(&conn, PlanLedger::Account, "provider", "account", 0, None);
    check_fallback(&conn);
    rebuild(&mut conn);
    rate(&conn, "a", 2_000_000_000);
    check_fallback(&conn);
}

#[test]
fn fast_reports_span_respects_local_midnight_and_matches_uncached_json() {
    let mut peer = conn();
    let mut conn = conn();
    let madrid = chrono_tz::Europe::Madrid;
    allowance(&conn, "payer", "1", "request");
    allowance(&conn, "other", "2", "token");
    for (id, hour, payer) in [
        ("a", 0, "payer"),
        ("b", 22, "other"),
        ("c", 23, "other"),
        ("outside", 23, "payer"),
    ] {
        paid_call(&mut conn, id, Some(hour * HOUR_MS + 1), payer, 1);
    }
    paid_call(&mut conn, "disputed", Some(22 * HOUR_MS + 2), "conflict", 1);
    paid_call(&mut conn, "undated", None, "payer", 1);
    for db in [&mut conn, &mut peer] {
        plan(db, PlanLedger::Account, "provider", "account", 0, None);
    }
    call(
        &mut conn,
        "covered-local",
        22 * HOUR_MS,
        "session-a",
        "a",
        "subscription_included",
        1,
    );
    call(
        &mut peer,
        "covered-peer",
        22 * HOUR_MS,
        "session-a",
        "a",
        "subscription_included",
        3,
    );
    summary_fixture(&mut conn);
    summary_fixture(&mut peer);
    paid_drain(&mut conn, DAY_MS, 3);
    let mut spans = SummaryMaintenance::default();
    assert!(span_step(&mut conn, &mut spans, DAY_MS, madrid));
    assert!(span_step(&mut conn, &mut spans, DAY_MS, madrid));
    assert_eq!(cached_spans(&conn), [(0, 22, true), (23, 23, true)]);

    let mut replies = Vec::new();
    for zone in [madrid, Tz::UTC, chrono_tz::Asia::Kolkata] {
        for grain in ["range", "day", "week", "month", "hour"] {
            // Hour grain requires a bounded range and a whole-hour offset.
            if grain == "hour" && zone == chrono_tz::Asia::Kolkata {
                continue;
            }
            let range = (grain == "hour").then_some((0, DAY_MS));
            for origin in ["cortexkit", "unmanaged"] {
                let query = request(json!({"grouping":["model","workload"],"grain":grain,
                    "timezone":zone.name(), "from_ms":range.map(|(from,_)| from),
                    "to_ms":range.map(|(_,to)| to), "where":{"origin":[origin]}}));
                replies.push((
                    serde_json::to_string(&spend(&mut conn, &query, zone)).unwrap(),
                    query,
                    zone,
                ));
            }
        }
    }
    let fleet_query = request(
        json!({"grouping":["workload"], "grain":"range", "timezone":madrid.name(), "from_ms":null, "to_ms":null}),
    );
    let fleet = |conn: &Connection| {
        use crate::report::{allowances, fleet};
        let plan = allowances::Plan::load(conn, &fleet_query, madrid, Some(2 * DAY_MS)).unwrap();
        let billing = plan
            .billing(
                plan.local_usage(conn).unwrap(),
                [plan.local_usage(&peer).unwrap()],
            )
            .unwrap();
        let conflicts = allowances::shared::CreditConflicts::decode(
            json!({
                "time_zone":madrid.name(), "pairs":[["conflict","1970-01"]]
            }),
            Some(&billing),
        )
        .unwrap();
        let (local, hits) =
            fleet::read_billed_part_with_hits(conn, &fleet_query, 2 * DAY_MS, &billing, &conflicts)
                .unwrap();
        assert_eq!(hits, [0]);
        let remote = fleet::read_billed_part(&peer, &fleet_query, 2 * DAY_MS, &billing).unwrap();
        let merged = fleet::merge(
            &fleet_query,
            2 * DAY_MS,
            "local",
            BTreeMap::from([("local".into(), local), ("peer".into(), remote)]),
        )
        .unwrap();
        serde_json::to_string(&(&merged.report, &merged.computers)).unwrap()
    };
    let cached_fleet = fleet(&conn);
    // Rebuild using UTC: the old Madrid split is removed, and this whole UTC
    // day must not be used by a Madrid request, even with week-sized buckets.
    assert!(span_step(&mut conn, &mut spans, DAY_MS, Tz::UTC));
    assert_eq!(cached_spans(&conn), [(0, 23, true)]);
    let across_midnight =
        request(json!({"grain":"week", "timezone":madrid.name(), "from_ms":null, "to_ms":null}));
    let (_, sql, _) = super::super::perf_tests::captured(&conn, || {
        crate::report::spend_report_in_zone(&conn, &across_midnight, 2 * DAY_MS, madrid).unwrap()
    });
    assert!(!sql
        .iter()
        .any(|q| q.contains("FROM attribution_span_cell WHERE")));
    conn.execute_batch(
        "DELETE FROM attribution_span; DELETE FROM paid_call_cell; DELETE FROM paid_key_usage;
                        UPDATE attribution_hour SET paid_revision=NULL;",
    )
    .unwrap();
    assert_eq!(cached_fleet, fleet(&conn));
    for (cached, query, zone) in replies {
        assert_eq!(
            cached,
            serde_json::to_string(&spend(&mut conn, &query, zone)).unwrap(),
            "{query:?}"
        );
    }
}

fn month_fixture() -> (Connection, SummaryMaintenance) {
    let mut conn = conn();
    allowance(&conn, "payer", "1", "request");
    for day in 0..30 {
        for hour in [1, 2] {
            paid_call(
                &mut conn,
                &format!("{day}-{hour}"),
                Some(day * DAY_MS + hour * HOUR_MS),
                "payer",
                1,
            );
        }
    }
    summary_fixture(&mut conn);
    paid_drain(&mut conn, 30 * DAY_MS, 60);
    let mut spans = SummaryMaintenance::default();
    for _ in 0..30 {
        assert!(span_step(&mut conn, &mut spans, 30 * DAY_MS, Tz::UTC));
    }
    (conn, spans)
}

#[test]
fn fast_reports_span_matches_hourly_on_madrids_clock_change() {
    let mut conn = conn();
    let zone = chrono_tz::Europe::Madrid;
    let start = Utc
        .with_ymd_and_hms(2026, 3, 29, 0, 0, 0)
        .unwrap()
        .timestamp_millis();
    for (id, hour) in [("before-jump", 0), ("after-jump", 1), ("next-day", 22)] {
        paid_call(&mut conn, id, Some(start + hour * HOUR_MS + 1), "payer", 1);
    }
    summary_fixture(&mut conn);
    let mut spans = SummaryMaintenance::default();
    assert!(span_step(&mut conn, &mut spans, start + DAY_MS, zone));
    assert!(span_step(&mut conn, &mut spans, start + DAY_MS, zone));
    let query = request(
        json!({"grouping":["workload"],"timezone":zone.name(), "from_ms":null, "to_ms":null}),
    );
    let read = || crate::report::spend_report_in_zone(&conn, &query, start + DAY_MS, zone).unwrap();
    let (cached, sql, _) = super::super::perf_tests::captured(&conn, read);
    assert_eq!(
        cached
            .rows
            .iter()
            .map(|row| row.events_total)
            .collect::<Vec<_>>(),
        [2, 1]
    );
    assert!(sql
        .iter()
        .any(|q| q.contains("FROM attribution_span_cell WHERE")));
    let ordinary = request(json!({"grouping":["harness"], "timezone":zone.name(),
        "from_ms":start, "to_ms":start + DAY_MS}));
    let read_ordinary =
        || crate::report::spend_report_in_zone(&conn, &ordinary, start + DAY_MS, zone).unwrap();
    let (cached_ordinary, sql, _) = super::super::perf_tests::captured(&conn, read_ordinary);
    assert!(sql
        .iter()
        .any(|q| q.contains("FROM valuation_span_cell WHERE")));
    conn.execute("DELETE FROM attribution_span", []).unwrap();
    assert_eq!(json!(cached_ordinary), json!(read_ordinary()));
    assert_eq!(
        serde_json::to_string(&cached).unwrap(),
        serde_json::to_string(&read()).unwrap()
    );
}

#[test]
fn fast_reports_zone_change_rebuilds_overlapping_stale_spans() {
    let mut conn = conn();
    let madrid = chrono_tz::Europe::Madrid;
    let mut spans = SummaryMaintenance::default();
    assert!(!span_step(&mut conn, &mut spans, DAY_MS, Tz::UTC));
    paid_call(&mut conn, "early", Some(HOUR_MS), "payer", 1);
    summary_fixture(&mut conn);
    assert!(span_step(&mut conn, &mut spans, DAY_MS, Tz::UTC));

    paid_call(&mut conn, "late", Some(10 * HOUR_MS), "payer", 1);
    assert!(span_step(&mut conn, &mut spans, DAY_MS, madrid));
    assert!(span_step(&mut conn, &mut spans, DAY_MS, madrid));
    assert_eq!(
        cached_spans(&conn),
        [(0, 22, false), (0, 23, false), (23, 23, true)]
    );
    summary_fixture(&mut conn);

    // Both stale spans begin at hour zero. Visiting the former UTC span
    // must not skip the Madrid span that must replace it.
    assert!(!span_step(&mut conn, &mut spans, DAY_MS, madrid));
    assert!(span_step(&mut conn, &mut spans, DAY_MS, madrid));
    assert_eq!(cached_spans(&conn), [(0, 22, true), (23, 23, true)]);
}

#[test]
fn fast_reports_month_uses_spans_and_one_paid_call_query() {
    let (conn, _) = month_fixture();
    let query =
        request(json!({"grouping":["model","workload"], "grain":"range", "to_ms":30 * DAY_MS}));
    let (report, sql, _) = super::super::perf_tests::captured(&conn, || {
        crate::report::spend_report_in_zone(&conn, &query, 30 * DAY_MS, Tz::UTC).unwrap()
    });
    assert_eq!(report.totals[0].events_total, 60);
    assert_eq!(report.totals[0].metered_nanos, 177);
    assert_eq!(
        sql.iter()
            .filter(|q| q.contains("FROM attribution_span_cell WHERE"))
            .count(),
        30
    );
    assert_eq!(
        sql.iter()
            .filter(|q| q.contains("LEFT JOIN paid_call_cell"))
            .count(),
        1
    );
    assert!(!sql
        .iter()
        .any(|q| q.contains("FROM attribution_valuation_cell WHERE")
            || q.contains("WHERE charge_basis='metered_api' AND occurred_at_ms>=?1")
                && q.starts_with("SELECT event_key,occurred_at_ms,currency")));
}

#[test]
fn fast_reports_idle_steps_probe_only_indexed_work_metadata() {
    let (conn, mut maintenance) = month_fixture();
    let ((), sql, steps) = super::super::perf_tests::captured(&conn, || {
        assert!(!maintenance.read_paid(&conn, 30 * DAY_MS, Tz::UTC).unwrap());
        assert!(!maintenance.read_span(&conn, 30 * DAY_MS, Tz::UTC).unwrap());
    });
    assert_eq!(sql.len(), 2, "{sql:?}");
    assert!(sql[0].contains("INDEXED BY attribution_paid_stale"));
    assert!(sql[1].contains("INDEXED BY attribution_span_stale"));
    assert!(
        steps < 100,
        "idle projections should only seek their indexes: {steps}"
    );
}

fn forget_paid(conn: &Connection) {
    conn.execute_batch(
        "DELETE FROM paid_call_cell; DELETE FROM paid_key_usage;
         UPDATE attribution_hour SET paid_revision=NULL;",
    )
    .unwrap();
}

#[test]
fn fast_reports_paid_credit_follows_an_owner_that_becomes_known_later() {
    let mut conn = conn();
    allowance(&conn, "payer", "1", "request");
    let event = paid_call(&mut conn, "call", Some(HOUR_MS), "payer", 1);
    summaries(&mut conn);
    drain(&mut conn);
    paid_drain(&mut conn, DAY_MS, 1);
    conn.execute(
        "INSERT INTO media_caller(event_key,agent_id) VALUES(?1,'new-owner')",
        [event],
    )
    .unwrap();
    let query = request(json!({"grouping":["alfonso"],"grain":"range"}));
    let reply = spend(&mut conn, &query, Tz::UTC);
    assert_eq!(
        reply.rows[0].grouping["alfonso"].as_deref(),
        Some("new-owner")
    );
    assert_eq!(reply.rows[0].total_nanos, 0);
    forget_paid(&conn);
    assert_eq!(
        serde_json::to_string(&reply).unwrap(),
        serde_json::to_string(&spend(&mut conn, &query, Tz::UTC)).unwrap()
    );
}

#[test]
fn fast_reports_paid_usage_reads_an_hour_between_stored_hours() {
    let mut conn = conn();
    allowance(&conn, "payer", "2", "request");
    for hour in 1..=3 {
        let id = format!("hour-{hour}");
        paid_call(&mut conn, &id, Some(hour * HOUR_MS), "payer", 1);
    }
    summaries(&mut conn);
    drain(&mut conn);
    paid_drain(&mut conn, DAY_MS, 3);
    conn.execute(
        "UPDATE attribution_hour SET paid_revision=NULL WHERE hour_number=2",
        [],
    )
    .unwrap();
    let query = request(json!({"grouping":["workload"],"grain":"range"}));
    let reply = spend(&mut conn, &query, Tz::UTC);
    // Three requests with two free ones: a third of the nine nanos is billed.
    assert_eq!(reply.totals[0].total_nanos, 3);
    forget_paid(&conn);
    assert_eq!(
        serde_json::to_string(&reply).unwrap(),
        serde_json::to_string(&spend(&mut conn, &query, Tz::UTC)).unwrap()
    );
}

#[test]
fn fast_reports_span_keeps_the_count_of_disagreeing_owners() {
    let mut conn = conn();
    broca_call(&mut conn, "different", HOUR_MS, "native-run");
    broca_stamp(
        &mut conn,
        "different",
        CallKind::SystemOne,
        ScopeStamp {
            agent_id: Some("stamped-agent".into()),
            agent_run_id: Some("native-run".into()),
            flow_id: None,
        },
    );
    publish_facts(
        &mut conn,
        Publisher::Prefrontal,
        json!([{
            "fact_id":"owner","subject":{"kind":"run","harness":"broca","run_id":"native-run"},
            "alfonso":"publisher-agent","workload":"publisher-workload",
            "effective_from_ms":0,"recorded_at_ms":0
        }]),
    );
    summary_fixture(&mut conn);
    let mut spans = SummaryMaintenance::default();
    assert!(span_step(&mut conn, &mut spans, DAY_MS, Tz::UTC));
    let query = request(json!({"grouping":["alfonso"],"grain":"range"}));
    let (reply, sql, _) = super::super::perf_tests::captured(&conn, || {
        crate::report::spend_report_in_zone(&conn, &query, 2 * DAY_MS, Tz::UTC).unwrap()
    });
    assert!(sql
        .iter()
        .any(|q| q.contains("FROM attribution_span_cell WHERE")));
    let coverage = reply.attribution_coverage.unwrap();
    assert_eq!(coverage.stamp_disagreement_calls, 1);
}

#[test]
fn fast_reports_by_model_read_finished_days_and_stay_the_same() {
    let mut conn = conn();
    allowance(&conn, "payer", "1", "request");
    plan(&conn, PlanLedger::Account, "provider", "account", 0, None);
    let paid = paid_call(&mut conn, "early", Some(HOUR_MS), "payer", 1);
    paid_call(&mut conn, "later", Some(9 * HOUR_MS), "payer", 2);
    paid_call(&mut conn, "outside", Some(9 * HOUR_MS), "payer", 4);
    let at = 5 * HOUR_MS;
    call(
        &mut conn,
        "covered",
        at,
        "session-a",
        "a",
        "subscription_included",
        1,
    );
    summary_fixture(&mut conn);
    let mut spans = SummaryMaintenance::default();
    assert!(span_step(&mut conn, &mut spans, DAY_MS, Tz::UTC));
    let read = |conn: &Connection, query: &ReportRequest| {
        let (reply, sql, _) = super::super::perf_tests::captured(conn, || {
            crate::report::spend_report_in_zone(conn, query, 2 * DAY_MS, Tz::UTC).unwrap()
        });
        let reads = |table: &str| sql.iter().any(|q| q.contains(table));
        (
            serde_json::to_string(&reply).unwrap(),
            reads("FROM attribution_span_cell WHERE"),
            reads("FROM valuation_cell WHERE"),
        )
    };
    let queries = [
        json!({"grouping":["model"],"grain":"range"}),
        json!({"grouping":["provider","model"],"grain":"day"}),
        json!({"grouping":[],"grain":"day"}),
        json!({"grouping":["model"],"grain":"range","where":{"provider":["provider"]}}),
        json!({"grouping":["provider"],"grain":"day","where":{"model":["other"]}}),
        json!({"grouping":["model"],"grain":"range","where":{"origin":["unmanaged"]}}),
    ]
    .map(request);
    let fast: Vec<_> = queries.iter().map(|query| read(&conn, query)).collect();
    assert!(fast.iter().all(|(_, spans, hours)| *spans && !hours));
    assert!(!fast[0].0.contains("attribution_coverage"));

    // An owner that becomes known later leaves the ordinary hours valid, and
    // they answer until the owners' rows have caught up.
    conn.execute(
        "INSERT INTO media_caller(event_key,agent_id) VALUES(?1,'new-owner')",
        [paid],
    )
    .unwrap();
    conn.execute("UPDATE attribution_span SET built=1", [])
        .unwrap();
    for (query, (expected, ..)) in queries.iter().zip(&fast) {
        let (reply, spans, hours) = read(&conn, query);
        assert!(!spans && hours);
        assert_eq!(&reply, expected);
    }
}

#[test]
fn all_time_ordinary_reports_read_finished_days_without_changing_json() {
    let mut conn = conn();
    let now = 2 * DAY_MS;
    allowance(&conn, "payer", "1", "request");
    plan(&conn, PlanLedger::Account, "provider", "account", 0, None);
    let owned = paid_call(&mut conn, "early", Some(HOUR_MS), "payer", 1);
    paid_call(&mut conn, "later", Some(9 * HOUR_MS), "payer", 2);
    paid_call(&mut conn, "outside", Some(9 * HOUR_MS), "payer", 4);
    paid_call(&mut conn, "undated", None, "payer", 8);
    call(
        &mut conn,
        "covered",
        5 * HOUR_MS,
        "session-b",
        "b",
        "subscription_included",
        3,
    );
    rate(&conn, "b", 1_000_000_000);
    summary_fixture(&mut conn);
    assert!(span_step(
        &mut conn,
        &mut SummaryMaintenance::default(),
        DAY_MS,
        Tz::UTC
    ));
    // The finished day and a later, not yet summarized hour are in one reply.
    paid_call(&mut conn, "live", Some(DAY_MS + 1), "payer", 16);

    let check = |ready: bool| {
        for grain in ["range", "day", "week", "month"] {
            for (grouping, filters) in [
                (json!([]), json!({})),
                (json!(["provider"]), json!({})),
                (json!(["model"]), json!({"provider":["provider"]})),
                (json!(["provider", "model"]), json!({"model":["a"]})),
                (json!(["model"]), json!({"origin":["unmanaged"]})),
                (json!(["model"]), json!({"model":["absent"]})),
                (json!(["account"]), json!({})),
            ] {
                let query = request(json!({"grouping":grouping,"where":filters,"grain":grain,
                    "from_ms":null,"to_ms":null}));
                let daily = ReportRequest {
                    grain: if grain == "range" {
                        "day".into()
                    } else {
                        grain.into()
                    },
                    ..query.clone()
                };
                let tx = conn.unchecked_transaction().unwrap();
                let billing = crate::report::local_billing(&tx, &query, Tz::UTC).unwrap();
                let ordinary =
                    surface::report(&tx, &daily, now, grain == "range", &billing).unwrap();
                let (served, sql, _) = super::super::perf_tests::captured(&tx, || {
                    crate::report::spend_report_in_zone(&tx, &query, now, Tz::UTC).unwrap()
                });
                assert_eq!(
                    json!(served),
                    json!(ordinary),
                    "{grain} {grouping} {filters}"
                );
                let used_spans = sql
                    .iter()
                    .any(|q| q.contains("FROM attribution_span_cell WHERE"));
                assert_eq!(
                    used_spans,
                    ready && grouping != json!(["account"]),
                    "{grain} {grouping} {filters}"
                );
                if !used_spans {
                    assert!(sql.iter().any(|q| q.contains("FROM valuation_cell WHERE")));
                }
                let old_share = surface::read(&tx, &daily, now, (&billing).into())
                    .unwrap()
                    .into_part(&tx, &daily)
                    .unwrap();
                let share =
                    crate::report::fleet::read_billed_part(&tx, &query, now, &billing).unwrap();
                assert_eq!(
                    json!(share),
                    json!(old_share),
                    "share: {grain} {grouping} {filters}"
                );
            }
        }
    };
    check(true);
    conn.execute(
        "INSERT INTO media_caller(event_key,agent_id) VALUES(?1,'late-owner')",
        [owned],
    )
    .unwrap();
    check(false);
}
