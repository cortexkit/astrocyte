//! What a start takes over from the store, and what it reads again.

use super::*;
use crate::budget_hours::saved::FORMAT;

const NOW: &str = "2026-03-20T12:30:00Z";
/// The hours with paid calls that `ledger` records.
const PAID_HOURS: usize = 42;

type Units<'a> = BTreeMap<String, &'a str>;
/// Why hours are read again, the change that causes it, the zone and units after
/// it, and how many hours that takes.
type Reason<'a> = (&'a str, &'a dyn Fn(), Tz, &'a Units<'a>, usize);

fn token_units() -> Units<'static> {
    BTreeMap::from([("key".to_owned(), "token")])
}

/// The memory of a new process after its first refresh.
fn start(tx: &Transaction<'_>, now: i64, zone: Tz, units: &Units<'_>) -> HourlySpend {
    let mut spend = HourlySpend::default();
    refresh(&mut spend, tx, now, zone, units);
    spend
}

fn refresh(spend: &mut HourlySpend, tx: &Transaction<'_>, now: i64, zone: Tz, units: &Units<'_>) {
    let periods = BudgetPeriods::at(now, zone).unwrap();
    spend.refresh(tx, periods, zone, now, units).unwrap();
    // The reference has its zone from the start, so it takes over no saved hour.
    let mut empty = HourlySpend {
        zone: Some(zone),
        units: units
            .iter()
            .map(|(id, unit)| (id.clone(), (*unit).to_owned()))
            .collect(),
        ..HourlySpend::default()
    };
    empty.refresh(tx, periods, zone, now, units).unwrap();
    assert_eq!(empty.reads().saved, 0);
    assert_eq!(
        spend.usage(periods, now).unwrap(),
        empty.usage(periods, now).unwrap()
    );
    assert_eq!(
        spend.totals(periods, None).unwrap(),
        empty.totals(periods, None).unwrap()
    );
    assert_eq!(
        spend.matched(periods, None).unwrap(),
        empty.matched(periods, None).unwrap()
    );
    assert_eq!(
        spend.unresolved_unmatched(periods).unwrap(),
        empty.unresolved_unmatched(periods).unwrap()
    );
}

/// Save everything that differs, as a graceful stop does.
fn save(tx: &Transaction<'_>, spend: &mut HourlySpend) -> usize {
    let unsaved = spend.unsaved(tx, None).unwrap();
    let saved = spend.save(tx, &unsaved, &BTreeSet::new()).unwrap();
    spend.mark_saved(&saved);
    saved.len()
}

fn saved_rows(tx: &Transaction<'_>, hour: Option<Hour>) -> i64 {
    let number = hour.map(|hour| hour.number);
    tx.query_row(
        "SELECT count(*) FROM budget_hour_saved WHERE ?1 IS NULL OR hour_number=?1",
        [number],
        |row| row.get(0),
    )
    .unwrap()
}

fn paid_by_key(run: &str) -> Call<'_> {
    Call {
        paid_by: Some("key"),
        ..plain_call(run)
    }
}

/// One call in each of the last 40 hours, an undated one, one that is older than
/// every detail, and one that a plan covers. The calls of the hours 8 and 9 are
/// linked. The first five and the undated one have no price.
fn ledger(tx: &Transaction<'_>, now: i64) -> Vec<i64> {
    let mut events = Vec::new();
    for hour in 0..40 {
        let moment = now - hour * HOUR_MS;
        let run = if hour == 6 { "corrected" } else { "other" };
        let event = record(tx, &hour.to_string(), &paid_by_key(run), Some(moment), now);
        if hour >= 5 {
            price(tx, event, "metered_api", "USD", || Some(Some(5 + hour)));
        }
        events.push(event);
    }
    for index in [8, 9] {
        store::save_link(tx, events[index], "request", &HoldOwner::default(), now).unwrap();
    }
    record(tx, "undated", &plain_call("other"), None, now);
    let old = now - 100 * DAY;
    let event = record(tx, "old", &plain_call("other"), Some(old), old);
    price(tx, event, "metered_api", "USD", || Some(Some(1_000)));
    let covered = Call {
        basis: "subscription_included",
        ..plain_call("other")
    };
    record(tx, "covered", &covered, Some(now - 200 * DAY), now);
    events
}

#[test]
fn budget_saved_hours_spare_the_next_start_every_unchanged_call() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let (now, zone, units) = (at(NOW), chrono_tz::UTC, token_units());
    ledger(&tx, now);

    let mut spend = start(&tx, now, zone, &units);
    let first = Reads {
        saved: 0,
        hours: PAID_HOURS,
        measurements: PAID_HOURS,
    };
    assert_eq!(spend.reads(), first);
    // While it runs, only hours that ended two hours ago are saved. That leaves
    // out this hour, the two before it and the undated calls.
    let ended = spend.unsaved(&tx, Some(now - 2 * HOUR_MS)).unwrap();
    assert_eq!(ended.len(), PAID_HOURS - 4);
    assert_eq!(save(&tx, &mut spend), PAID_HOURS);
    assert_eq!(saved_rows(&tx, None), i64::try_from(PAID_HOURS).unwrap());
    assert!(spend.unsaved(&tx, None).unwrap().is_empty());

    let unchanged = Reads {
        saved: PAID_HOURS,
        hours: 0,
        measurements: 0,
    };
    assert_eq!(start(&tx, now, zone, &units).reads(), unchanged);
    // Another month with other details doesn't need the calls either.
    let next_month = at("2026-04-01T00:00:00Z");
    let mut spend = start(&tx, next_month, zone, &units);
    assert_eq!(spend.reads(), unchanged);
    assert_eq!(save(&tx, &mut spend), 0);
}

#[test]
fn budget_saved_hours_upgrade_discards_unmanaged_correction_without_changing_evidence() {
    use crate::{
        fact::ChargeBasis,
        ingest, subscription,
        test_support::{priced_era, TimelineCatalog},
    };

    let conn = Connection::open_in_memory().unwrap();
    crate::store::initialize_connection(&conn).unwrap();
    for migration in crate::store::MIGRATIONS.iter().filter(|m| m.version < 114) {
        conn.execute_batch(migration.statements).unwrap();
    }
    crate::test_support::add_plan_credit_schema_for_historical_report(&conn);
    let (now, zone, units) = (at(NOW), chrono_tz::UTC, token_units());
    let periods = BudgetPeriods::at(now, zone).unwrap();
    let occurrence = now - MINUTE;
    let outside = serde_json::from_value(json!({
        "producer":"pi","producer_ref":"outside","provider":"provider","model":"A",
        "occurred_at_ms":occurrence,"auth_selection":"key","charge_basis":"unknown",
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
    })).unwrap();
    let event_id = {
        let tx = conn.unchecked_transaction().unwrap();
        let managed = record(&tx, "managed", &paid_by_key("run"), Some(occurrence), now);
        price(&tx, managed, "metered_api", "USD", || Some(Some(40)));
        let event_id = ingest::record_event_in_tx(&tx, &outside, now, DeliveryPath::Read)
            .unwrap()
            .event_id;
        tx.commit().unwrap();
        event_id
    };
    let correction = subscription::read_basis_correction(
        &conn,
        &ingest::BasisCorrectRequest {
            event_id,
            corrected_basis: ChargeBasis::MeteredApi,
            reason: "fixture correction".into(),
        },
    )
    .unwrap();
    let catalog = TimelineCatalog::client(&[(
        "provider/A",
        json!({"rate.input":[priced_era(0, None, 120_000_000)]}),
    )]);
    let resolved = subscription::resolve_reprice(&correction, &catalog).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    ingest::correct_basis_in_tx(&tx, &correction, &resolved, now).unwrap();
    let evidence = |conn: &Connection| {
        conn.query_row("SELECT c.charge_nanos,c.origin,c.charge_key,e.charge_basis,e.pricing_generation
            FROM priced_charge c JOIN usage_event e USING(event_key) WHERE e.producer_ref='outside'", [],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?, r.get::<_, String>(3)?, r.get::<_, i64>(4)?))).unwrap()
    };
    let correction_before = evidence(&tx);
    assert_eq!(correction_before.0, 120);
    assert_eq!(correction_before.1, "basis_correction");
    assert_eq!(save(&tx, &mut start(&tx, now, zone, &units)), 1);
    let body: String = tx
        .query_row("SELECT body FROM budget_hour_saved", [], |row| row.get(0))
        .unwrap();
    let mut legacy: serde_json::Value = serde_json::from_str(&body).unwrap();
    // Both calls went on the same key and local day in the old cache.
    legacy["charges"][0]["nanos"] = json!(160);
    legacy["usage"][0]["days"][0][1] = json!(2 * UNIT_SCALE);
    legacy["usage"][0]["points"]
        .as_array_mut()
        .unwrap()
        .push(json!([occurrence, 120, UNIT_SCALE]));
    tx.execute("UPDATE budget_hour_saved SET body=?1", [legacy.to_string()])
        .unwrap();
    let gross = |spend: &HourlySpend| {
        spend.totals(periods, None).unwrap().scopes[&Scope::Overall].month_nanos
    };
    // With current-format metadata this same body would take over unchanged.
    let mut old = HourlySpend::default();
    old.refresh(&tx, periods, zone, now, &units).unwrap();
    assert_eq!(old.reads().saved, 1);
    assert_eq!(gross(&old), 160);
    tx.execute("UPDATE budget_hour_saved_for SET format=1", [])
        .unwrap();
    // Check the format alone before the migration also changes the hour's
    // attribution revision. Either change must invalidate the saved total.
    let reread = start(&tx, now, zone, &units);
    assert_eq!(reread.reads().saved, 0);
    assert_eq!(gross(&reread), 40);
    tx.commit().unwrap();
    conn.execute_batch(
        crate::store::MIGRATIONS
            .iter()
            .find(|m| m.version == 114)
            .unwrap()
            .statements,
    )
    .unwrap();

    let tx = conn.unchecked_transaction().unwrap();
    let mut upgraded = start(&tx, now, zone, &units);
    assert_eq!(upgraded.reads().saved, 0);
    let check = |spend: &HourlySpend| {
        assert_eq!(gross(spend), 40);
        let usage = spend.usage(periods, now).unwrap();
        assert_eq!(usage["key"].days.values().sum::<i128>(), UNIT_SCALE);
        let keys = BTreeMap::from([(
            "key".to_owned(),
            day_fractions(UNIT_SCALE / 2, &usage["key"].days),
        )]);
        let billing = Billing {
            zone,
            month: periods.month,
            keys: &keys,
        };
        assert_eq!(
            spend.totals(periods, Some(&billing)).unwrap().scopes[&Scope::Overall].month_nanos,
            20
        );
    };
    check(&upgraded);
    assert_eq!(save(&tx, &mut upgraded), 1);
    let mut restarted = start(&tx, now, zone, &units);
    assert_eq!(restarted.reads().saved, 1);
    check(&restarted);
    assert!(restarted.rebuild(&tx, periods, now).unwrap().is_empty());
    check(&restarted);
    assert_eq!(evidence(&tx), correction_before);
}

#[test]
fn budget_saved_hours_are_read_again_for_each_reason_and_saved_anew() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let (now, zone, units) = (at(NOW), chrono_tz::UTC, token_units());
    let events = ledger(&tx, now);
    save(&tx, &mut start(&tx, now, zone, &units));

    let hour_7 = Hour::dated(now - 7 * HOUR_MS).number;
    let kolkata: Tz = "Asia/Kolkata".parse().unwrap();
    let in_usd = BTreeMap::from([("key".to_owned(), "usd")]);
    let run = |sql: &str| {
        tx.execute_batch(sql).unwrap();
    };
    let none: &dyn Fn() = &|| {};
    let cases: [Reason<'_>; 12] = [
        ("nothing", none, zone, &units, 0),
        (
            "a new call",
            &|| {
                let moment = Some(now - DAY);
                let event = record(&tx, "late", &plain_call("other"), moment, now);
                price(&tx, event, "metered_api", "USD", || Some(Some(7)));
            },
            zone,
            &units,
            1,
        ),
        (
            "a new price",
            &|| price(&tx, events[7], "metered_api", "USD", || Some(Some(900))),
            zone,
            &units,
            1,
        ),
        (
            "a new owner fact",
            &|| {
                let subject = json!({"kind":"run","harness":"broca","run_id":"corrected"});
                fact(&tx, "owner", subject, json!({"alfonso":"agent"}));
            },
            zone,
            &units,
            1,
        ),
        (
            "a new link",
            &|| store::save_link(&tx, events[7], "late", &HoldOwner::default(), now).unwrap(),
            zone,
            &units,
            1,
        ),
        (
            "removed links",
            &|| assert!(store::prune(&tx, &[], now + 1).unwrap()),
            zone,
            &units,
            2,
        ),
        (
            "an owner stamp",
            &|| {
                run(&format!(
                    "INSERT INTO budget_event_stamp(event_id,agent_id) VALUES({},'stamped')",
                    events[7]
                ));
            },
            zone,
            &units,
            1,
        ),
        ("another zone", none, kolkata, &units, PAID_HOURS),
        ("another unit", none, zone, &in_usd, PAID_HOURS),
        (
            "another format",
            &|| run("UPDATE budget_hour_saved_for SET format=1"),
            zone,
            &units,
            PAID_HOURS,
        ),
        (
            "other rules of the same zone",
            &|| run("UPDATE budget_hour_saved_for SET zone='UTC'"),
            zone,
            &units,
            PAID_HOURS,
        ),
        (
            "a damaged body",
            &|| {
                run(&format!(
                    "UPDATE budget_hour_saved SET body='{{}}' WHERE hour_number={hour_7}"
                ));
            },
            zone,
            &units,
            1,
        ),
    ];
    for (reason, change, zone, units, read) in cases {
        tx.execute_batch("SAVEPOINT reason").unwrap();
        change();
        let mut spend = start(&tx, now, zone, units);
        let reads = spend.reads();
        assert_eq!(
            (reads.saved, reads.hours),
            (PAID_HOURS - read, read),
            "{reason}"
        );
        assert_eq!(save(&tx, &mut spend), read, "{reason}");
        let reads = start(&tx, now, zone, units).reads();
        assert_eq!((reads.saved, reads.hours), (PAID_HOURS, 0), "{reason}");
        tx.execute_batch("ROLLBACK TO reason; RELEASE reason")
            .unwrap();
    }
}

/// Both writes commit after the refresh, so memory holds neither. The new price
/// advances the hour's revision. The link advances none, so only its mark keeps
/// the hour from being saved without it.
#[test]
fn budget_saving_leaves_out_an_hour_that_changed_after_the_refresh() {
    let conn = crate::test_support::conn();
    install_hour_marks(&conn).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let (now, zone, units) = (at(NOW), chrono_tz::UTC, token_units());
    let events = ledger(&tx, now);
    let mut spend = start(&tx, now, zone, &units);
    take_hour_marks(&tx).unwrap();
    let unsaved = spend.unsaved(&tx, None).unwrap();

    store::save_link(&tx, events[7], "late", &HoldOwner::default(), now).unwrap();
    price(&tx, events[12], "metered_api", "USD", || Some(Some(900)));
    let marked: BTreeSet<_> = take_hour_marks(&tx).unwrap().into_iter().collect();
    let [linked, repriced] = [7, 12].map(|hours| Hour::dated(now - hours * HOUR_MS));
    assert_eq!(marked, BTreeSet::from([linked]));

    let saved = spend.save(&tx, &unsaved, &marked).unwrap();
    assert_eq!(saved.len(), PAID_HOURS - 2);
    for hour in [linked, repriced] {
        assert_eq!(saved_rows(&tx, Some(hour)), 0, "{hour}");
    }
    assert_eq!(start(&tx, now, zone, &units).reads().hours, 2);

    spend.forget(linked);
    refresh(&mut spend, &tx, now, zone, &units);
    assert_eq!(spend.unsaved(&tx, None).unwrap(), [repriced, linked]);
}

/// The saved row can be the one that a late mark is about, and its revisions look
/// current then.
#[test]
fn budget_an_hour_read_again_for_its_mark_is_saved_again() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let (now, zone, units) = (at(NOW), chrono_tz::UTC, token_units());
    ledger(&tx, now);
    let mut spend = start(&tx, now, zone, &units);
    assert_eq!(save(&tx, &mut spend), PAID_HOURS);
    assert!(spend.unsaved(&tx, None).unwrap().is_empty());

    let hour = Hour::dated(now - 7 * HOUR_MS);
    spend.forget(hour);
    refresh(&mut spend, &tx, now, zone, &units);
    assert_eq!(spend.unsaved(&tx, None).unwrap(), [hour]);
    assert_eq!(save(&tx, &mut spend), 1);
    assert!(spend.unsaved(&tx, None).unwrap().is_empty());
}

/// An hour that was saved after its details left the window lacks them for a
/// clock that was set back. It is read once, not at every start.
#[test]
fn budget_saved_hours_follow_a_clock_that_was_set_back() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let (now, zone, units) = (at(NOW), chrono_tz::UTC, token_units());
    let events = ledger(&tx, now);
    save(&tx, &mut start(&tx, now, zone, &units));

    let later = at("2026-05-02T00:00:00Z");
    price(&tx, events[7], "metered_api", "USD", || Some(Some(900)));
    let mut spend = start(&tx, later, zone, &units);
    assert_eq!(spend.reads().hours, 1);
    assert_eq!(save(&tx, &mut spend), 1);

    for read in [1, 0] {
        let mut spend = start(&tx, now, zone, &units);
        assert_eq!(spend.reads().hours, read);
        assert_eq!(save(&tx, &mut spend), read);
    }
}

/// A wrong hour in memory can have been saved with the revisions it has now.
#[test]
fn budget_saved_hours_are_replaced_after_a_repair() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let (now, zone, units) = (at(NOW), chrono_tz::UTC, token_units());
    ledger(&tx, now);
    let mut spend = start(&tx, now, zone, &units);
    let wrong = Hour::dated(now - 7 * HOUR_MS);
    spend.hours.get_mut(&wrong).unwrap().charges[0].1 += 1;
    assert_eq!(save(&tx, &mut spend), PAID_HOURS);
    assert!(spend.unsaved(&tx, None).unwrap().is_empty());

    let mut spend = HourlySpend::default();
    let periods = BudgetPeriods::at(now, zone).unwrap();
    spend.refresh(&tx, periods, zone, now, &units).unwrap();
    assert_eq!(spend.reads().hours, 0);
    assert_eq!(spend.rebuild(&tx, periods, now).unwrap(), [wrong]);
    assert_eq!(save(&tx, &mut spend), 1);
    assert_eq!(start(&tx, now, zone, &units).reads().hours, 0);
}

/// A changed zone or allowance unit voids every row, so the first save after it
/// must leave none of the old ones under the new terms.
#[test]
fn budget_saving_for_another_zone_removes_the_earlier_rows_first() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let (now, units) = (at(NOW), token_units());
    ledger(&tx, now);
    let mut spend = start(&tx, now, chrono_tz::UTC, &units);
    assert_eq!(save(&tx, &mut spend), PAID_HOURS);

    let kolkata: Tz = "Asia/Kolkata".parse().unwrap();
    refresh(&mut spend, &tx, now, kolkata, &units);
    let unsaved = spend.unsaved(&tx, None).unwrap();
    assert_eq!(unsaved.len(), PAID_HOURS);
    spend.save(&tx, &unsaved[..3], &BTreeSet::new()).unwrap();
    assert_eq!(saved_rows(&tx, None), 3);
    let reads = start(&tx, now, kolkata, &units).reads();
    assert_eq!((reads.saved, reads.hours), (3, PAID_HOURS - 3));
}

#[test]
fn budget_saved_hour_of_fixed_calls_matches_its_format() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let (now, units) = (at(NOW), token_units());
    let tokens = |quantity| vec![measurement("input", "token", Some((quantity, 0)))];
    let owned = Call {
        owner: Some(("agent", Some("project"))),
        measurements: tokens(3),
        ..paid_by_key("run")
    };
    let event = record(&tx, "owned", &owned, Some(now - 20 * MINUTE), now);
    price(&tx, event, "metered_api", "USD", || Some(Some(5)));
    let linked = Call {
        measurements: tokens(2),
        ..paid_by_key("run")
    };
    let event = record(&tx, "linked", &linked, Some(now - 10 * MINUTE), now);
    store::save_link(&tx, event, "request", &HoldOwner::default(), now).unwrap();
    record(&tx, "unpriced", &plain_call("run"), Some(now), now);

    save(&tx, &mut start(&tx, now, chrono_tz::UTC, &units));
    let body: String = tx
        .query_row("SELECT body FROM budget_hour_saved", [], |row| row.get(0))
        .unwrap();
    let without_first_call_time = concat!(
        r#"{"charges":[{"date":"2026-03-20","agent":"agent","project":"project","#,
        r#""sign_in":"key","payer":"key","nanos":5}],"#,
        r#""usage":[{"payer":"key","days":[["2026-03-20",5000000000]],"#,
        r#""points":[[1774008600000,5,3000000000]],"#,
        r#""linked":[["request",1774009200000,2000000000]]}],"#,
        r#""matched":[{"request":"request","billed":["key","2026-03-20"],"nanos":0,"#,
        r#""unresolved_ms":1774009200000}],"linked":["request"],"unresolved":[["2026-03-20",1]]}"#
    );
    let expected = without_first_call_time.replace(
        r#""unresolved_ms":1774009200000"#,
        r#""unresolved_ms":1774009200000,"first_at_ms":1774009200000"#,
    );
    assert_eq!(
        (FORMAT, body.as_str()),
        (7, expected.as_str()),
        "the same calls now give an hour other contents: raise FORMAT in budget_hours/saved.rs, \
         or a start counts the hours that the earlier version saved, and then update both here"
    );

    // Load a saved hour without its first call time, then read the exact time.
    // A call made before the current hold was granted must not reduce its reserve.
    tx.execute(
        "UPDATE budget_hour_saved SET body=?1",
        [without_first_call_time],
    )
    .unwrap();
    let reloaded = start(&tx, now, chrono_tz::UTC, &units);
    assert_eq!(reloaded.reads().saved, 1);
    assert_eq!(
        reloaded
            .run_match_overrides(
                &tx,
                None,
                &BTreeMap::from([("request".into(), now - 5 * MINUTE)]),
            )
            .unwrap(),
        BTreeMap::from([("request".into(), None)]),
    );
}
