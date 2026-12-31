use super::super::super::perf_tests::captured;
use super::*;

const MINUTE: i64 = 60_000;
const CUT: i64 = 18 * HOUR_MS;
const KOLKATA: Tz = chrono_tz::Asia::Kolkata;
const MADRID: Tz = chrono_tz::Europe::Madrid;

fn query(zone: Tz, from: i64, to: i64, grain: &str) -> ReportRequest {
    request(
        json!({"grouping":["model","alfonso"], "timezone":zone.name(), "from_ms":from,
        "to_ms":to, "grain":grain}),
    )
}

fn read(conn: &Connection, query: &ReportRequest, now: i64, zone: Tz) -> SpendReport {
    crate::report::spend_report_in_zone(conn, query, now, zone).unwrap()
}

fn timed_loads(sql: &[String]) -> usize {
    sql.iter()
        .filter(|q| {
            q.starts_with("SELECT event_key,occurred_at_ms,currency")
                && q.contains("occurred_at_ms>=")
        })
        .count()
}

fn span_reads(sql: &[String]) -> usize {
    sql.iter()
        .filter(|q| q.contains("FROM attribution_span_cell WHERE"))
        .count()
}

fn step_days(
    conn: &mut Connection,
    maintenance: &mut SummaryMaintenance,
    now: i64,
    zone: Tz,
    days: usize,
) {
    for _ in 0..(days * 5 + 2) {
        span_step(conn, maintenance, now, zone);
    }
}

fn partial_rows(conn: &Connection, table: &str) -> Vec<(i64, i64)> {
    conn.prepare(&format!(
        "SELECT DISTINCT from_ms,to_ms FROM {table}
        WHERE (from_ms%3600000<>0 OR to_ms%3600000<>0) ORDER BY 1,2"
    ))
    .unwrap()
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

fn split_fixture(conn: &mut Connection) -> i64 {
    paid_call(conn, "before", Some(CUT + 10 * MINUTE), "payer", 1);
    let after = paid_call(conn, "after", Some(CUT + 30 * MINUTE), "payer", 3);
    allowance(conn, "payer", "1", "request");
    summary_fixture(conn);
    after
}

fn json_report(report: &SpendReport) -> String {
    serde_json::to_string(report).unwrap()
}

#[test]
fn fast_reports_migration_126_preserves_json_without_using_cut_hours_whole() {
    let mut conn = Connection::open_in_memory().unwrap();
    crate::store::initialize_connection(&conn).unwrap();
    let (before, migration) = crate::store::migration_parts(126);
    for step in before {
        conn.execute_batch(step.statements).unwrap();
    }
    split_fixture(&mut conn);
    // Both calls share one attribution cell and one paying credential. The
    // old UTC span can use the single hour's cells without merging anything.
    conn.execute_batch(
        "INSERT INTO attribution_span VALUES(1,0,23,1);
         INSERT INTO attribution_span_cell
         SELECT 1,currency,attribution,provider,model,plan_key,plan,plan_account,plan_record,recorded,list_numerator,unvalued
         FROM attribution_valuation_cell WHERE kind=0 AND hour_number=18;
         INSERT INTO paid_call_cell
         SELECT hour_number,(SELECT value_id FROM summary_value WHERE value='payer'),attribution,provider,model,'12'
         FROM attribution_valuation_cell WHERE kind=0 AND hour_number=18;
         INSERT INTO paid_key_usage SELECT 18,value_id,'request','2000000000' FROM summary_value WHERE value='payer';
         UPDATE attribution_hour SET paid_revision=(SELECT revision FROM summary_hour WHERE kind=0 AND hour_number=18),
             paid_attribution_revision=revision WHERE kind=0 AND hour_number=18;",
    )
    .unwrap();
    let reports = [(Tz::UTC, "day"), (KOLKATA, "day"), (KOLKATA, "range")].map(|(zone, grain)| {
        let query = query(zone, 0, DAY_MS, grain);
        let before = json_report(&read(&conn, &query, DAY_MS, zone));
        (zone, query, before)
    });
    conn.execute_batch(migration.statements).unwrap();
    for (zone, query, before) in reports {
        let (after, sql, _) = captured(&conn, || read(&conn, &query, DAY_MS, zone));
        assert_eq!(json_report(&after), before, "{zone}");
        assert_eq!(span_reads(&sql), usize::from(zone == Tz::UTC), "{zone}");
    }
    let marked = |conn: &Connection| {
        conn.query_row(
            "SELECT paid_revision IS NOT NULL AND paid_parts IS NULL
             FROM attribution_hour WHERE kind=0 AND hour_number=18",
            [],
            |r| r.get::<_, bool>(0),
        )
        .unwrap()
    };
    assert!(marked(&conn));
    // The report assertions exercised the migration in isolation. Upkeep now
    // publishes ordinary cells too, so bring the fixture up to that schema.
    let (_, migration_127) = crate::store::migration_parts(127);
    let (_, migration_129) = crate::store::migration_parts(129);
    conn.execute_batch(migration_127.statements).unwrap();
    conn.execute_batch(migration_129.statements).unwrap();
    assert!(span_step(
        &mut conn,
        &mut SummaryMaintenance::default(),
        DAY_MS,
        KOLKATA
    ));
    assert!(
        !marked(&conn),
        "the day walk must invalidate the UTC paid layout"
    );
}

#[test]
fn fast_reports_cut_parts_match_json_and_reject_a_wrong_end() {
    let jan_2026 = Utc
        .with_ymd_and_hms(2026, 1, 2, 0, 0, 0)
        .unwrap()
        .timestamp_millis();
    for (zone, base, minutes, cuts) in [
        (KOLKATA, jan_2026 + CUT, &[10, 30][..], &[0, 30, 60][..]),
        (
            chrono_tz::Asia::Kathmandu,
            jan_2026 + CUT,
            &[10, 15],
            &[0, 15, 60],
        ),
        (
            chrono_tz::America::St_Johns,
            1_257_040_800_000,
            &[29, 30, 31, 89, 90],
            &[0, 30, 31, 60, 90, 120],
        ),
        (MADRID, jan_2026 + 23 * HOUR_MS, &[10, 30], &[]),
    ] {
        let mut conn = conn();
        for &minute in minutes {
            paid_call(
                &mut conn,
                &format!("minute-{minute}"),
                Some(base + minute * MINUTE),
                "payer",
                minute,
            );
        }
        summary_fixture(&mut conn);
        let now = (base.div_euclid(DAY_MS) + 1) * DAY_MS;
        let query = query(zone, base, base + 2 * HOUR_MS, "day");
        let uncached = json_report(&read(&conn, &query, now, zone));
        let mut maintenance = SummaryMaintenance::default();
        step_days(&mut conn, &mut maintenance, now, zone, 1);
        paid_drain_in(&mut conn, now, if minutes.len() > 2 { 2 } else { 1 }, zone);
        let expected = cuts
            .windows(2)
            .map(|p| (base + p[0] * MINUTE, base + p[1] * MINUTE))
            .collect::<Vec<_>>();
        for table in ["attribution_span", "paid_call_cell", "paid_key_usage"] {
            assert_eq!(partial_rows(&conn, table), expected, "{zone}: {table}");
        }
        let report = || read(&conn, &query, now, zone);
        assert_eq!(json_report(&report()), uncached, "{zone}");
        if zone == KOLKATA {
            // The first part's count still looks right, but its interval no longer fits.
            conn.execute(
                "UPDATE attribution_span SET to_ms=to_ms+1 WHERE from_ms=?1",
                [base],
            )
            .unwrap();
            let (fallback, sql, _) = captured(&conn, report);
            assert_eq!(json_report(&fallback), uncached);
            assert_eq!(span_reads(&sql), 0, "a mismatch must reject both sides");
            assert_eq!(timed_loads(&sql), 2);

            conn.execute(
                "UPDATE attribution_span SET to_ms=to_ms-1 WHERE from_ms=?1",
                [base],
            )
            .unwrap();
            conn.execute(
                "DELETE FROM attribution_span_cell WHERE span_id IN (
                    SELECT span_id FROM attribution_span WHERE from_ms=?1)",
                [base],
            )
            .unwrap();
            let (fallback, sql, _) = captured(&conn, report);
            assert_eq!(json_report(&fallback), uncached);
            assert_eq!(
                timed_loads(&sql),
                2,
                "incomplete parts must fall back together"
            );
        }
    }
}

#[test]
fn fast_reports_cut_parts_reject_a_changed_hour_even_if_marked_built() {
    for change in ["late-before", "late-after", "price", "owner"] {
        let mut conn = conn();
        let after = split_fixture(&mut conn);
        let mut maintenance = SummaryMaintenance::default();
        step_days(&mut conn, &mut maintenance, DAY_MS, KOLKATA, 1);
        paid_drain_in(&mut conn, DAY_MS, 1, KOLKATA);
        let query = query(KOLKATA, CUT, CUT + HOUR_MS, "day");
        let report = |conn: &Connection| read(conn, &query, 2 * DAY_MS, KOLKATA);
        assert_eq!(span_reads(&captured(&conn, || report(&conn)).1), 2);

        match change {
            "price" => {
                conn.execute(
                    "UPDATE usage_event SET pricing_generation=2 WHERE event_key=?1",
                    [after],
                )
                .unwrap();
                conn.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,supersedes)
                    SELECT event_key,role,unit,2,outcome,charge_basis,basis_covered,currency,21,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,charge_key
                    FROM priced_charge WHERE event_key=?1", [after]).unwrap();
            }
            "owner" => {
                conn.execute(
                    "INSERT INTO media_caller(event_key,agent_id) VALUES(?1,'new-owner')",
                    [after],
                )
                .unwrap();
            }
            late => {
                let offset = if late == "late-before" { 20 } else { 40 };
                paid_call(&mut conn, late, Some(CUT + offset * MINUTE), "other", 2);
            }
        }
        let built: i64 = conn
            .query_row(
                "SELECT count(*) FROM attribution_span WHERE first_hour=18 AND built=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(built, 0, "{change}");
        // A forged built mark with the same population still cannot authorize stale cells.
        conn.execute(
            "UPDATE attribution_span SET built=1 WHERE first_hour=18",
            [],
        )
        .unwrap();
        let (actual, sql, _) = captured(&conn, || report(&conn));
        assert_eq!(span_reads(&sql), 0, "{change}");
        assert!(timed_loads(&sql) >= 2, "{change}");
        match change {
            "price" => assert_eq!(actual.totals[0].total_nanos, 21),
            "owner" => assert!(actual
                .rows
                .iter()
                .any(|r| r.grouping["alfonso"].as_deref() == Some("new-owner"))),
            _ => assert_eq!(actual.totals[0].events_total, 3),
        }
        conn.execute("DELETE FROM attribution_span", []).unwrap();
        forget_paid(&conn);
        assert_eq!(
            json_report(&actual),
            json_report(&report(&conn)),
            "{change}"
        );
    }
}

#[test]
fn fast_reports_cut_month_skips_the_loader_and_rounds_credit_per_local_day() {
    let mut conn = conn();
    allowance(&conn, "payer", "30", "request");
    for day in 0..30 {
        let base = day * DAY_MS;
        for offset in [0, 30 * MINUTE] {
            paid_call(
                &mut conn,
                &format!("{day}-{offset}"),
                Some(base + CUT + offset),
                "payer",
                1,
            );
        }
    }
    summary_fixture(&mut conn);
    let now = 30 * DAY_MS;
    let month_query = query(KOLKATA, 0, now, "range");
    let report = |conn: &Connection| read(conn, &month_query, now, KOLKATA);
    let uncached = json_report(&report(&conn));
    let mut maintenance = SummaryMaintenance::default();
    step_days(&mut conn, &mut maintenance, now, KOLKATA, 30);
    paid_drain_in(&mut conn, now, 30, KOLKATA);
    let (cached, sql, _) = captured(&conn, || report(&conn));
    assert_eq!(timed_loads(&sql), 0, "{sql:?}");
    assert_eq!(span_reads(&sql), 60);
    // The 30-request allowance runs out between two 3-nano calls on the
    // same local date. Those calls bill 3 nanos together, not 2 nanos each.
    assert_eq!(cached.totals[0].total_nanos, 90);
    assert_eq!(json_report(&cached), uncached);

    // Both October parts share one rounding. The October-only request also
    // reads the part that falls after the first November midnight.
    let mut conn = crate::test_support::conn();
    let zone = chrono_tz::America::St_Johns;
    let base = 1_257_040_800_000_i64;
    let now = (base.div_euclid(DAY_MS) + 1) * DAY_MS;
    conn.execute(
        "INSERT INTO vault_allowance_history VALUES('payer','2009-10','1','request',1)",
        [],
    )
    .unwrap();
    for (minute, payer) in [(29, "payer"), (30, "other"), (31, "payer")] {
        paid_call(
            &mut conn,
            &format!("call-{minute}"),
            Some(base + minute * MINUTE),
            payer,
            1,
        );
    }
    summary_fixture(&mut conn);
    let queries = [
        query(zone, base, base + HOUR_MS, "day"),
        query(zone, base, base + 2 * HOUR_MS, "day"),
    ];
    let uncached = queries
        .each_ref()
        .map(|q| json_report(&read(&conn, q, now, zone)));
    step_days(&mut conn, &mut SummaryMaintenance::default(), now, zone, 1);
    paid_drain_in(&mut conn, now, 1, zone);
    for (q, expected) in queries.iter().zip(uncached) {
        let (cached, sql, _) = captured(&conn, || read(&conn, q, now, zone));
        assert_eq!(timed_loads(&sql), 0, "{sql:?}");
        assert_eq!(span_reads(&sql), 3);
        assert_eq!(json_report(&cached), expected);
        if q.to_ms == Some(base + 2 * HOUR_MS) {
            assert_eq!(
                cached
                    .rows
                    .iter()
                    .map(|r| r.metered_nanos)
                    .collect::<Vec<_>>(),
                [3, 3]
            );
        }
    }
}

#[test]
fn fast_reports_zone_change_removes_obsolete_cut_parts_from_all_projections() {
    let mut conn = conn();
    split_fixture(&mut conn);
    let mut maintenance = SummaryMaintenance::default();
    let reports = |conn: &Connection, zone| {
        read(
            conn,
            &query(zone, CUT, CUT + HOUR_MS, "day"),
            2 * DAY_MS,
            zone,
        )
    };
    let madrid = json_report(&reports(&conn, MADRID));
    let kolkata = json_report(&reports(&conn, KOLKATA));
    let tables = ["attribution_span", "paid_call_cell", "paid_key_usage"];
    let sides = [(CUT, CUT + 30 * MINUTE), (CUT + 30 * MINUTE, CUT + HOUR_MS)];

    paid_drain_in(&mut conn, DAY_MS, 1, KOLKATA);
    step_days(&mut conn, &mut maintenance, DAY_MS, KOLKATA, 1);
    for table in tables {
        assert_eq!(partial_rows(&conn, table), sides, "{table}");
    }
    assert_eq!(
        json_report(&reports(&conn, MADRID)),
        madrid,
        "before replacement"
    );
    assert!(span_step(&mut conn, &mut maintenance, DAY_MS, MADRID));
    assert!(
        !partial_rows(&conn, "paid_call_cell").is_empty(),
        "paid replacement has not run yet"
    );
    assert_eq!(
        json_report(&reports(&conn, MADRID)),
        madrid,
        "during replacement"
    );
    paid_drain_in(&mut conn, DAY_MS, 1, MADRID);
    step_days(&mut conn, &mut maintenance, DAY_MS, MADRID, 1);
    for table in tables {
        assert!(partial_rows(&conn, table).is_empty(), "{table}");
    }

    step_days(&mut conn, &mut maintenance, DAY_MS, KOLKATA, 1);
    assert_eq!(
        json_report(&reports(&conn, KOLKATA)),
        kolkata,
        "before paid replacement back"
    );
    paid_drain_in(&mut conn, DAY_MS, 1, KOLKATA);
    for table in tables {
        assert_eq!(partial_rows(&conn, table), sides, "{table}");
    }
    assert_eq!(json_report(&reports(&conn, KOLKATA)), kolkata);
}
