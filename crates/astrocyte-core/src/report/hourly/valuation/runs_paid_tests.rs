use super::super::super::perf_tests::captured;
use super::*;
use crate::{
    execution::{read, StatusSnapshot},
    fleet_runs::Read,
    report::allowances::{shared::CreditConflicts, Billing},
};

const COMPUTER: &str = "fixture-computer";

#[test]
fn fast_runs_paid_month_skips_ledger_and_keeps_fleet_credit_and_conflicts() {
    let mut conn = conn();
    let now = 30 * DAY_MS;
    for hour in 0..30 * 24 {
        paid_call(
            &mut conn,
            &format!("hour-{hour}"),
            Some(hour * HOUR_MS),
            "free",
            1,
        );
    }
    for day in 0..30 {
        for payer in ["disputed", "no-allowance"] {
            paid_call(
                &mut conn,
                &format!("{day}-{payer}"),
                Some(day * DAY_MS + 23 * HOUR_MS),
                payer,
                1,
            );
        }
    }
    paid_call(&mut conn, "outside", Some(HOUR_MS), "disputed", 2);
    paid_call_in_folder(&mut conn, "no-payer", Some(HOUR_MS), None, 2, None);
    rate(&conn, "a", 1_000_000_000);
    // The full month has separate ordinary and Runs summary work for 720 hours.
    summaries_with_limit(&mut conn, 4 * 30 * 24);
    drain(&mut conn);
    let rows: i64 = conn
        .query_row("SELECT count(*) FROM valuation_run_paid_cell", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(rows, 30 * (24 + 2));
    let billing = Billing::from_part(
        serde_json::from_value(json!({
            "time_zone":"UTC", "fractions":{"free":{"1970-01-01":["1","2"]}},
        }))
        .unwrap(),
    )
    .unwrap();
    let conflicts = CreditConflicts::new(
        Tz::UTC,
        [("disputed".into(), "1970-01".parse().unwrap())].into(),
        None,
    )
    .unwrap();
    let request = serde_json::from_value(json!({
        "v":2,"from_ms":0,"to_ms":now,"include_unmanaged":true,"where":{"alfonso":[null]},
    }))
    .unwrap();
    let share = |conn: &Connection| {
        let (reply, hits, row_hits) = read::runs_part_with_hits(
            conn,
            &request,
            Some(COMPUTER),
            StatusSnapshot::default(),
            now,
            Read {
                computer: COMPUTER,
                position: None,
                first_revision: None,
                figures_only: true,
                limit: 1,
            },
            &billing,
            &conflicts,
        )
        .unwrap();
        (serde_json::to_string(&reply).unwrap(), hits, row_hits)
    };
    let (built, built_sql, built_steps) = captured(&conn, || share(&conn));
    assert_eq!(built.1, [0]);
    let read_paid =
        |sql: &[String], source: &str| sql.iter().filter(|query| query.contains(source)).count();
    assert_eq!(read_paid(&built_sql, "FROM priced_charge c"), 0);
    assert_eq!(read_paid(&built_sql, "JOIN valuation_run_paid_cell"), 1);

    conn.execute_batch(
        "DELETE FROM valuation_run_paid_cell; UPDATE valuation_run_hour SET paid_built=0;",
    )
    .unwrap();
    let (raw, raw_sql, raw_steps) = captured(&conn, || share(&conn));
    assert_eq!(built, raw);
    assert_eq!(read_paid(&raw_sql, "FROM priced_charge c"), 1);
    println!(
        "Runs paid month: {} -> {} SQL statements, {raw_steps} -> {built_steps} VM steps",
        raw_sql.len(),
        built_sql.len()
    );

    let mut upkeep = ValuationMaintenance::default();
    let ((), sql, steps) = captured(&conn, || {
        assert!(upkeep.read_chunk(&conn, now).unwrap());
        let write = conn.unchecked_transaction().unwrap();
        assert!(upkeep.publish(&write).unwrap());
        write.commit().unwrap();
    });
    assert_eq!(read_paid(&sql, "FROM priced_charge c"), 1);
    assert!(!sql
        .iter()
        .any(|statement| statement.starts_with("INSERT INTO valuation_run_cell")));
    let mut stmt = conn
        .prepare("SELECT hour_number,nanos FROM valuation_run_paid_cell ORDER BY payer")
        .unwrap();
    let cells = stmt
        .query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(cells, vec![(30 * 24 - 1, "3".into()); 3]);
    assert_eq!(share(&conn), built);
    println!("Runs paid upgrade upkeep for one hour with 3 paid calls: {} SQL statements, {steps} VM steps", sql.len());
}

#[test]
fn fast_runs_paid_upkeep_stops_probing_when_backfill_is_done() {
    let mut conn = conn();
    paid_call(&mut conn, "paid", Some(HOUR_MS), "key", 1);
    summary_fixture(&mut conn);
    conn.execute_batch(
        "DELETE FROM valuation_run_paid_cell; UPDATE valuation_run_hour SET paid_built=0;",
    )
    .unwrap();
    let mut upkeep = ValuationMaintenance::default();
    assert!(upkeep.read_chunk(&conn, DAY_MS).unwrap());
    let tx = conn.transaction().unwrap();
    assert!(upkeep.publish(&tx).unwrap());
    tx.commit().unwrap();
    assert!(!upkeep.read_chunk(&conn, DAY_MS).unwrap());
    let (due, sql, _) = captured(&conn, || upkeep.read_chunk(&conn, DAY_MS).unwrap());
    assert!(!due);
    assert!(sql
        .iter()
        .all(|statement| !statement.contains("paid_built")));
}
