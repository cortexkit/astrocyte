use super::*;
use crate::{
    execution::StatusSnapshot,
    paid_extras::PaidExtrasSum,
    report::{allowances::Billing, valuation::ValuationMaintenance, SummaryMaintenance},
};
use serde_json::json;

const NOW: i64 = 3 * DAY_MS;
const CONFIRMED_PRICE: &str = r#"{"credit_billing":{"price_is_estimated":false}}"#;
const ESTIMATED_PRICE: &str = r#"{"credit_billing":{"price_is_estimated":true}}"#;

fn call(conn: &Connection, id: &str, run: &str, at: i64, mark: Option<bool>) -> i64 {
    let key = conn
        .query_row(
            "INSERT INTO usage_event(event_id,producer,producer_ref,runner,run_ref,resolved_credential,
                                     occurred_at_ms,recorded_at_ms,charge_basis)
             VALUES (?1,'broca',?1,'broca',?2,'chatgpt:fixture',?3,?3,'metered_api') RETURNING event_key",
            params![id, run, at],
            |r| r.get(0),
        )
        .unwrap();
    if let Some(estimated) = mark {
        let provider = (!estimated).then_some(true);
        conn.execute(
            "INSERT INTO plan_credit VALUES (?1,?2,?3)",
            params![key, estimated, provider],
        )
        .unwrap();
    }
    key
}

fn measure_input(conn: &Connection, key: i64) {
    conn.execute(
        "INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
         VALUES (?1,'input','token','billed','fixture',9,0)",
        [key],
    )
    .unwrap();
}

fn price(conn: &Connection, key: i64, currency: &str, nanos: i64, catalog: &str) {
    conn.execute(
        "UPDATE usage_event SET currency=?2,pricing_generation=pricing_generation+1 WHERE event_key=?1",
        params![key, currency],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
            basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,
            resolved_at_ms,catalog_entry,supersedes,origin,recorded_at_ms)
         SELECT ?1,'input','token',pricing_generation,'priced','metered_api',0,?2,?3,1,9,
                'unknown','fixture',recorded_at_ms,?4,
                (SELECT max(charge_key) FROM priced_charge WHERE event_key=?1),'pricing_pass',recorded_at_ms
         FROM usage_event WHERE event_key=?1",
        params![key, currency, nanos, catalog],
    )
    .unwrap();
}

fn write(conn: &Connection, run: impl FnOnce(&rusqlite::Transaction<'_>)) {
    let tx = conn.unchecked_transaction().unwrap();
    run(&tx);
    tx.commit().unwrap();
}

fn project_runs(conn: &Connection) {
    write(conn, |tx| crate::execution::rebuild(tx).unwrap());
}

fn rebuild(conn: &Connection) {
    let mut summaries = SummaryMaintenance::default();
    for step in 0.. {
        assert!(step < 100, "summaries did not drain");
        if summaries.read_chunk(conn, NOW).unwrap() {
            write(conn, |tx| {
                summaries.publish(tx, NOW).unwrap();
            });
        } else if !summaries.has_pending() {
            break;
        }
    }
    write(conn, |tx| ValuationMaintenance::prepare(tx).unwrap());
    let mut values = ValuationMaintenance::default();
    for step in 0.. {
        assert!(step < 100, "Runs/valuation queues did not drain");
        if values.read_chunk(conn, NOW).unwrap() {
            write(conn, |tx| assert!(values.publish(tx).unwrap()));
        } else if !values.has_pending() {
            break;
        }
    }
}

fn range(
    conn: &Connection,
    from: i64,
    to: i64,
    filters: &super::super::Filters,
) -> Result<Range, ReportError> {
    let request = RangeRequest {
        from_ms: from,
        to_ms: to,
        filters,
        include_unmanaged: false,
    };
    Range::read(
        conn,
        &mut Valuer::new(conn, NOW)?,
        &request,
        &Query::new(&request, StatusSnapshot::default(), NOW)?,
        &mut Billed::from(&Billing::in_zone(chrono_tz::UTC)),
    )
}

fn credit(
    nanos: i128,
    estimated_nanos: i128,
    calls: u64,
    estimated_calls: u64,
    unpriced_calls: u64,
) -> PaidExtrasSum {
    PaidExtrasSum {
        nanos,
        estimated_nanos,
        calls,
        estimated_calls,
        unpriced_calls,
    }
}

fn cell_group(conn: &Connection, run: &str) -> (Option<i64>, bool, bool) {
    conn.query_row(
        "SELECT c.extra,c.other_money,c.has_extra_weight FROM execution_local_id k
         CROSS JOIN valuation_run_cell c ON c.owner_id=k.local_id WHERE k.kind='broca' AND k.name=?1",
        [run],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )
    .unwrap()
}

#[test]
fn runs_paid_extras_live_hour_day_and_filtered_keep_independent_money() {
    let conn = crate::test_support::conn();
    let pending = call(&conn, "pending", "credit-only", 1, Some(true));
    let usd = call(&conn, "usd", "mixed", 2, Some(false));
    let eur = call(&conn, "eur", "mixed", 3, Some(true));
    let ordinary = call(&conn, "ordinary", "unmarked", 4, None);
    for (key, currency, nanos, catalog) in [
        (usd, "USD", 32, ESTIMATED_PRICE),
        (eur, "EUR", 14, CONFIRMED_PRICE),
        (ordinary, "USD", 6, "{}"),
    ] {
        measure_input(&conn, key);
        price(&conn, key, currency, nanos, catalog);
    }
    project_runs(&conn);

    let all = super::super::Filters::default();
    let filtered = serde_json::from_value(json!({"runner":[{"runner":"broca"}]})).unwrap();
    let assert_read = |to, filter, extras, usd| {
        let values = range(&conn, 0, to, filter).unwrap().executions.recorded;
        assert_eq!(values.paid_extras.as_deref(), Some(&extras));
        assert_eq!(values.calls, 4);
        assert_eq!(
            values.cost,
            BTreeMap::from([("EUR".into(), 14), ("USD".into(), usd)])
        );
    };
    assert_read(HOUR_MS, &filtered, credit(32, 32, 2, 2, 1), 38);
    rebuild(&conn);

    let (credit_only, other_money, extra_weight) = cell_group(&conn, "credit-only");
    assert!(credit_only.is_some());
    assert!(!other_money && !extra_weight);
    let (mixed, other_money, extra_weight) = cell_group(&conn, "mixed");
    assert!(mixed.is_some() && other_money);
    assert!(!extra_weight);
    assert_eq!(cell_group(&conn, "unmarked"), (None, false, false));

    let mut valuer = Valuer::new(&conn, NOW).unwrap();
    let ready = valuer.ready_hours(0, DAY_MS).unwrap();
    assert_eq!(ready, BTreeSet::from([0]));
    assert_eq!(
        valuer.ready_days(0, DAY_MS, &ready).unwrap(),
        BTreeSet::from([0])
    );
    for to in [HOUR_MS, DAY_MS] {
        for filter in [&all, &filtered] {
            assert_read(to, filter, credit(32, 32, 2, 2, 1), 38);
        }
    }

    price(&conn, usd, "USD", 50, CONFIRMED_PRICE);
    assert!(!Valuer::new(&conn, NOW)
        .unwrap()
        .ready_hours(0, HOUR_MS)
        .unwrap()
        .contains(&0));
    assert_read(DAY_MS, &filtered, credit(50, 0, 2, 1, 1), 56);
    rebuild(&conn);
    assert_eq!(cell_group(&conn, "mixed").0, mixed);
    assert_read(DAY_MS, &filtered, credit(50, 0, 2, 1, 1), 56);

    conn.execute("UPDATE usage_event SET charge_basis='subscription_included',pricing_generation=pricing_generation+1 WHERE event_key=?1", [pending]).unwrap();
    let items = crate::runs::detail_items(&conn, &[pending]).unwrap();
    assert_eq!(items.len(), 1);
    assert!(items[0].paid_extra.is_none());
    assert!(!Valuer::new(&conn, NOW)
        .unwrap()
        .ready_hours(0, HOUR_MS)
        .unwrap()
        .contains(&0));
    assert_read(DAY_MS, &all, credit(50, 0, 1, 0, 0), 56);
    rebuild(&conn);
    assert_eq!(cell_group(&conn, "credit-only"), (None, false, false));
    let leftover: i64 = conn
        .query_row(
            "SELECT count(*) FROM runs_extra_credit WHERE extra=?1",
            [credit_only],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(leftover, 0);
    assert_read(DAY_MS, &filtered, credit(50, 0, 1, 0, 0), 56);
}

#[test]
fn runs_paid_extras_keep_earlier_calls_separate_across_two_hours_and_a_day() {
    let conn = crate::test_support::conn();
    for (id, run, at, estimated, nanos) in [
        ("first", "chat", 1, false, 11),
        ("outside-run", "", 2, true, 23),
        ("second", "chat", HOUR_MS + 1, true, 17),
        ("later", "later-run", DAY_MS + 1, false, 41),
    ] {
        let key = call(&conn, id, run, at, Some(estimated));
        measure_input(&conn, key);
        price(&conn, key, "USD", nanos, CONFIRMED_PRICE);
    }
    project_runs(&conn);
    let check = || {
        for (until, expected) in [
            (HOUR_MS, credit(11, 0, 1, 0, 0)),
            (2 * HOUR_MS, credit(28, 17, 2, 1, 0)),
            (DAY_MS, credit(28, 17, 2, 1, 0)),
            (DAY_MS + 2, credit(69, 17, 3, 1, 0)),
        ] {
            let all = range(&conn, 0, until, &Default::default()).unwrap();
            assert_eq!(
                all.executions.recorded.paid_extras.as_deref(),
                Some(&expected)
            );
            assert_eq!(all.earlier.len(), 1);
            assert_eq!(
                all.earlier["not_a_run"].recorded.paid_extras.as_deref(),
                Some(&credit(23, 23, 1, 1, 0))
            );
            let filter = serde_json::from_value(json!({"runner":[{"runner":"broca"}]})).unwrap();
            let selected = range(&conn, 0, until, &filter).unwrap();
            assert!(selected.earlier.is_empty());
            assert_eq!(
                selected.executions.recorded.paid_extras.as_deref(),
                Some(&expected)
            );
        }
    };
    check();
    rebuild(&conn);
    check();
}

#[test]
fn runs_paid_extras_fault_leaves_hour_dirty_but_another_day_rolls_up() {
    let conn = crate::test_support::conn();
    let bad = call(&conn, "bad", "", 1, Some(false));
    let neighbor = call(&conn, "neighbor", "first-run", 2, Some(false));
    let later = call(&conn, "later", "later-run", DAY_MS + 1, Some(false));
    for (key, nanos, catalog) in [
        (bad, 11, "{}"),
        (neighbor, 24, CONFIRMED_PRICE),
        (later, 33, ESTIMATED_PRICE),
    ] {
        measure_input(&conn, key);
        price(&conn, key, "USD", nanos, catalog);
    }
    project_runs(&conn);
    let all = super::super::Filters::default();
    let filtered = serde_json::from_value(json!({"runner":[{"runner":"broca"}]})).unwrap();
    let read = || {
        assert!(range(&conn, 0, HOUR_MS, &all)
            .is_err_and(|e| crate::paid_extras::PaidExtraError::is_integrity(&e)));
        let selected = range(&conn, 0, HOUR_MS, &filtered).unwrap();
        assert_eq!(
            selected.executions.recorded.paid_extras.as_deref(),
            Some(&credit(24, 0, 1, 0, 0))
        );
        assert_eq!(selected.executions.recorded.cost["USD"], 24);
    };
    read();

    write(&conn, |tx| ValuationMaintenance::prepare(tx).unwrap());
    let mut values = ValuationMaintenance::default();
    assert!(values
        .read_chunk(&conn, NOW)
        .is_err_and(|e| crate::paid_extras::PaidExtraError::is_integrity(&e)));
    for _ in 0..8 {
        match values.read_chunk(&conn, NOW) {
            Ok(true) => write(&conn, |tx| assert!(values.publish(tx).unwrap())),
            Ok(false) => (),
            Err(error) if crate::paid_extras::PaidExtraError::is_integrity(&error) => break,
            Err(error) => panic!("unexpected valuation error: {error:?}"),
        }
        if values_day_ready(&conn) {
            break;
        }
    }
    assert!(
        values_day_ready(&conn),
        "the faulty Runs hour pinned the later daily rollup"
    );
    assert_eq!(
        conn.query_row(
            "SELECT hour_number FROM valuation_run_dirty_hour",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    let ready = Valuer::new(&conn, NOW)
        .unwrap()
        .ready_hours(0, 2 * DAY_MS)
        .unwrap();
    assert_eq!(ready, BTreeSet::from([24]));
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM valuation_run_cell WHERE hour_number=0",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    read();
    assert_eq!(
        range(&conn, DAY_MS, 2 * DAY_MS, &filtered)
            .unwrap()
            .executions
            .recorded
            .paid_extras
            .as_deref(),
        Some(&credit(33, 33, 1, 1, 0))
    );
}

fn values_day_ready(conn: &Connection) -> bool {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM valuation_run_day WHERE day=1 AND owner_id=0)",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn runs_paid_extras_replies_keep_current_heads_through_maintenance_restart_and_stale_values() {
    // The estimated price can be on either side of the confirmed one in detail order.
    check_mixed_prices(ESTIMATED_PRICE, CONFIRMED_PRICE, 42);
    check_mixed_prices(CONFIRMED_PRICE, ESTIMATED_PRICE, 8);
}

fn check_mixed_prices(input: &str, output: &str, estimated: i64) {
    use super::super::{detail, list, DetailRequest, ListRequest};
    use rusqlite::backup::{Backup, StepResult};

    let conn = crate::test_support::conn();
    let key = call(&conn, "mixed", "chat", 1, Some(false));
    measure_input(&conn, key);
    price(&conn, key, "USD", 10, "{}");
    price(&conn, key, "USD", 42, input);
    conn.execute(
        "INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
         VALUES (?1,'output','token','billed','fixture',9,0),
                (?1,'cache_read','token','billed','fixture',1,0)",
        [key],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
            basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,
            resolved_at_ms,catalog_entry,origin,recorded_at_ms)
         SELECT ?1,'output','token',pricing_generation,'priced','metered_api',0,'USD',8,1,9,
                'unknown','fixture',recorded_at_ms,?2,'pricing_pass',recorded_at_ms
         FROM usage_event WHERE event_key=?1",
        params![key, output],
    )
    .unwrap();
    let confirmed = call(&conn, "confirmed", "chat", 2, Some(false));
    measure_input(&conn, confirmed);
    price(&conn, confirmed, "USD", 15, ESTIMATED_PRICE);
    price(&conn, confirmed, "USD", 20, CONFIRMED_PRICE);
    project_runs(&conn);

    let expected = json!({"nanos":70,"estimated_nanos":estimated,"calls":2,"estimated_calls":1,"unpriced_calls":1});
    let check = |conn: &Connection| {
        let clock = StatusSnapshot::default();
        let zone = chrono_tz::UTC;
        for to in [HOUR_MS, DAY_MS] {
            let request: ListRequest =
                serde_json::from_value(json!({"v":2,"from_ms":0,"to_ms":to})).unwrap();
            let reply = list(conn, &request, Some("computer"), clock, NOW, zone).unwrap();
            let reply = serde_json::to_value(reply).unwrap();
            assert_eq!(reply["totals"]["paid_extras"], expected);
            let row = &reply["rows"][0];
            for entry in [row, &row["models"][0]] {
                for period in ["range", "whole"] {
                    assert_eq!(entry[period]["paid_extras"], expected);
                }
            }
            let request: DetailRequest =
                serde_json::from_value(json!({"v":2,"key":row["key"]})).unwrap();
            let reply = detail(conn, &request, Some("computer"), clock, NOW, zone).unwrap();
            let reply = serde_json::to_value(reply).unwrap();
            assert_eq!(reply["row"]["whole"]["paid_extras"], expected);
            assert_eq!(
                reply["items"][0]["paid_extra"],
                json!({"payer_is_estimated":false,"price_is_estimated":true})
            );
            assert_eq!(
                reply["items"][1]["paid_extra"],
                json!({"payer_is_estimated":false,"price_is_estimated":false})
            );
        }
    };
    check(&conn);
    rebuild(&conn);
    check(&conn);

    struct Scratch(std::path::PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let dir = std::env::temp_dir().join(format!("astrocyte-runs-credit-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let scratch = Scratch(dir);
    let path = scratch.0.join("store.sqlite3");
    let mut disk = Connection::open(&path).unwrap();
    assert_eq!(
        Backup::new(&conn, &mut disk).unwrap().step(-1).unwrap(),
        StepResult::Done
    );
    drop(disk);
    drop(conn);
    let conn = Connection::open(&path).unwrap();
    crate::store::initialize_connection(&conn).unwrap();
    check(&conn);

    conn.execute("UPDATE valuation_state SET config='stale' WHERE id=1", [])
        .unwrap();
    let mut valuer = Valuer::new(&conn, NOW).unwrap();
    assert_eq!(valuer.ready_hours(0, HOUR_MS).unwrap(), BTreeSet::from([0]));
    assert!(!valuer.values_current(0));
    check(&conn);
}
