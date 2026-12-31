//! Runs takes the free part of a key's month off the cost, as `spend.report` does.
use super::{run_figures::rebuild_hours, *};
use crate::report::{spend_report_in_zone, SpendReport};
use chrono_tz::{Asia::Kolkata, Tz, UTC};

#[path = "allowance/stored.rs"]
mod stored;
#[path = "allowance/witnesses.rs"]
mod witnesses;

const COMPUTER: &str = "fixture-computer";
const HOUR: i64 = 3_600_000;
/// Two local dates in Kolkata, 4 and 5 January 2025. Midnight there falls inside a
/// UTC hour, so a stored hour can hold calls of both dates.
const FROM: i64 = 1_735_929_000_000;
const SECOND_DAY: i64 = FROM + 24 * HOUR;
const TO: i64 = FROM + 48 * HOUR;
const DECEMBER: i64 = 1_733_832_000_000; // 10 December 2024

fn allow(conn: &Connection, key: &str, month: &str) {
    conn.execute(
        "INSERT INTO vault_allowance_history VALUES(?1,?2,'0.01','usd',1)",
        params![key, month],
    )
    .unwrap();
}

/// A pay-per-use call that `key` paid for at a list price of `nanos`.
fn paid(conn: &Connection, name: &str, run: Option<&str>, key: &str, at: i64, nanos: i64) {
    call(
        conn,
        "broca",
        "broca",
        name,
        json!({
            "run_ref":run,"auth_selection":key,"session":name,
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture",
                "quantity_units":1,"quantity_exponent":0}],
        }),
        at,
    );
    charge(conn, name, nanos);
}

fn charge(conn: &Connection, name: &str, nanos: i64) {
    write(conn, |tx| {
        tx.execute(
            "UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE producer_ref=?1",
            [name],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
             SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',?2,1,9,'unknown','fixture',100,'{}','pricing_pass',100
             FROM usage_event WHERE producer_ref=?1",
            params![name, nanos],
        )
        .unwrap();
    });
}

fn list(conn: &Connection, filter: &Value, zone: Tz) -> Value {
    let request =
        serde_json::from_value(json!({"v":2,"from_ms":FROM,"to_ms":TO,"where":filter})).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let reply = read::list(
        &tx,
        &request,
        Some(COMPUTER),
        StatusSnapshot::default(),
        TO,
        zone,
    )
    .unwrap();
    serde_json::to_value(reply).unwrap()
}

fn row<'a>(reply: &'a Value, run: &str) -> &'a Value {
    reply["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["key"]["id"]["run_id"] == run)
        .unwrap()
}

fn report(conn: &Connection, filter: &Value, zone: Tz) -> SpendReport {
    let request = serde_json::from_value(json!({
        "grain":"range","timezone":zone.name(),"grouping":[],"from_ms":FROM,"to_ms":TO,
        "where":filter,
    }))
    .unwrap();
    spend_report_in_zone(conn, &request, TO, zone).unwrap()
}

fn usd(nanos: i64) -> Value {
    json!([{"currency":"USD","nanos":nanos}])
}

fn nanos(cost: &Value) -> i64 {
    cost[0]["nanos"].as_i64().unwrap()
}

/// The allowance pays for the first day and for 3,000,000 of the 6,000,003 nanos of
/// the second.
fn two_days(conn: &Connection) {
    allow(conn, "free", "2025-01");
    for (name, run, key, at, nanos) in [
        ("a-first", Some("a"), "free", FROM + 1, 3_000_000),
        ("loose-first", None, "free", SECOND_DAY - 1, 4_000_000),
        ("a-second", Some("a"), "free", SECOND_DAY, 1_000_001),
        ("b-second", Some("b"), "free", SECOND_DAY + 1, 3_000_001),
        (
            "loose-second",
            None,
            "free",
            SECOND_DAY + 5 * HOUR,
            2_000_001,
        ),
        ("b-paid", Some("b"), "paid", SECOND_DAY + 2, 500),
    ] {
        paid(conn, name, run, key, at, nanos);
    }
}

#[test]
fn allowance_runs_and_earlier_calls_add_up_to_the_spend_report() {
    let conn = test_support::conn();
    two_days(&conn);
    facts(
        &conn,
        vec![json!({
            "fact_id":"loose","subject":{"kind":"session","runner":"broca","harness":"broca",
                "session":"loose-second"},
            "recorded_at_ms":100,"effective_from_ms":100,"alfonso":"head","workload":"interactive",
        })],
    );
    let everything = json!({});
    let one_alfonso = json!({"alfonso":["head"]});
    // Once from the calls themselves and once from the stored hours.
    for stored in [false, true] {
        if stored {
            rebuild_hours(&conn);
        }
        let runs = list(&conn, &everything, Kolkata);
        let totals = &runs["totals"];
        let explore = &report(&conn, &everything, Kolkata).totals[0];
        assert_eq!(explore.total_nanos, 3_000_503);
        assert_eq!(totals["cost"], usd(3_000_503), "stored: {stored}");
        assert_eq!(
            totals["allowance_credit"],
            json!({"currency":"USD","nanos":10_000_000})
        );
        assert_eq!(
            totals["allowance_credit"],
            json!(explore.allowance_credit.as_ref().unwrap())
        );
        // The first day is free. Half of the second, rounded to whole nanos, isn't.
        let (a, b) = (row(&runs, "a"), row(&runs, "b"));
        assert_eq!(a["range"]["cost"], usd(500_001));
        assert_eq!(b["range"]["cost"], usd(1_500_501));
        for row in [a, b] {
            assert_eq!(row["whole"]["cost"], row["range"]["cost"]);
            assert_eq!(row["models"][0]["range"]["cost"], row["range"]["cost"]);
            assert_eq!(row["models"][0]["whole"]["cost"], row["range"]["cost"]);
        }
        let earlier = &totals["earlier_calls"][0];
        assert_eq!(earlier["cost"], usd(1_000_001));
        assert_eq!(
            nanos(&a["range"]["cost"]) + nanos(&b["range"]["cost"]) + nanos(&earlier["cost"]),
            explore.total_nanos
        );

        let runs = list(&conn, &one_alfonso, Kolkata);
        let explore = &report(&conn, &one_alfonso, Kolkata).totals[0];
        assert_eq!(runs["rows"], json!([]));
        assert_eq!(runs["totals"]["cost"], usd(1_000_001), "stored: {stored}");
        assert_eq!(explore.total_nanos, 1_000_001);
    }
}

#[test]
fn allowance_free_run_costs_nothing_and_deduces_nothing() {
    let conn = test_support::conn();
    allow(&conn, "free", "2025-01");
    paid(&conn, "call", Some("run"), "free", FROM + 1, 9_000_000);
    let runs = list(&conn, &json!({}), Kolkata);
    let row = row(&runs, "run");
    for figures in [
        &row["range"],
        &row["whole"],
        &row["models"][0]["whole"],
        &runs["totals"],
    ] {
        assert_eq!(figures["cost"], usd(0));
        assert_eq!(figures["deduced"]["nanos"], 0);
    }
}

#[test]
fn allowance_of_another_key_leaves_a_cost_unchanged() {
    let conn = test_support::conn();
    allow(&conn, "free", "2025-01");
    paid(&conn, "call", Some("run"), "paid", FROM + 1, 9_000_000);
    let runs = list(&conn, &json!({}), Kolkata);
    assert_eq!(row(&runs, "run")["range"]["cost"], usd(9_000_000));
    assert_eq!(runs["totals"]["cost"], usd(9_000_000));
    assert!(runs["totals"].get("allowance_credit").is_none());
}

/// Two keys each bill half a nano for the run. Rounding each of them would give zero.
#[test]
fn allowance_run_figures_are_rounded_once() {
    let conn = test_support::conn();
    for key in ["one", "two"] {
        allow(&conn, key, "2025-01");
        paid(&conn, &format!("run-{key}"), Some("run"), key, FROM + 1, 1);
        paid(
            &conn,
            &format!("rest-{key}"),
            None,
            key,
            FROM + 2,
            19_999_999,
        );
    }
    let runs = list(&conn, &json!({}), Kolkata);
    assert_eq!(row(&runs, "run")["whole"]["cost"], usd(1));
    assert_eq!(runs["totals"]["cost"], usd(20_000_000));
}

/// A run's whole figures count calls from before the range, in a month of its own.
#[test]
fn allowance_whole_run_uses_the_months_of_all_its_calls() {
    let conn = test_support::conn();
    allow(&conn, "free", "2024-12");
    paid(&conn, "old", Some("run"), "free", DECEMBER, 15_000_000);
    paid(&conn, "new", Some("run"), "free", FROM + 1, 12_000_000);
    let runs = list(&conn, &json!({}), Kolkata);
    let row = row(&runs, "run");
    assert_eq!(row["range"]["cost"], usd(2_000_000));
    assert_eq!(row["whole"]["cost"], usd(7_000_000));
}

/// Neither a changed allowance nor a changed time zone records a call, and both change
/// what is free.
#[test]
fn allowance_or_zone_change_replaces_cached_totals() {
    let conn = test_support::conn();
    let cache = read::TotalsCache::default();
    let refresh = |zone| {
        let request = serde_json::from_value(json!({
            "v":2,"from_ms":FROM,"to_ms":TO,
            "keys":[{"computer":COMPUTER,"kind":"run","id":{"runner":"broca","run_id":"run"}}],
        }))
        .unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        let clock = StatusSnapshot::default();
        let reply = read::rows(&tx, &request, Some(COMPUTER), clock, TO, zone, &cache).unwrap();
        let reply = serde_json::to_value(reply).unwrap();
        assert_eq!(
            reply["rows"][0]["range"]["cost"], reply["totals"]["cost"],
            "the row and the totals use the same allowance"
        );
        nanos(&reply["totals"]["cost"])
    };
    // The second call is from 31 December, 19:30 UTC. That is January only in Kolkata,
    // where it uses up most of the month's free amount.
    paid(&conn, "run-call", Some("run"), "free", FROM + 1, 12_000_000);
    let new_years_eve = FROM - 71 * HOUR;
    paid(&conn, "eve", None, "free", new_years_eve, 7_000_000);
    assert_eq!(refresh(UTC), 12_000_000);
    allow(&conn, "free", "2025-01");
    assert_eq!(refresh(UTC), 2_000_000);
    assert_eq!(refresh(Kolkata), 9_000_000);
}
