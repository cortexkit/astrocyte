use rusqlite::{params, types::Value};

use super::super::{load_scoped_ledger_bound, Ledger};
use super::*;
use crate::{
    paid_extras::{PaidExtra, PaidExtrasSum},
    report::tests::{measurement, unpriced_head},
};

const CONFIRMED_PRICE: &str = r#"{"credit_billing":{"price_is_estimated":false}}"#;
const ESTIMATED_PRICE: &str = r#"{"credit_billing":{"price_is_estimated":true}}"#;

fn event(conn: &Connection, id: &str, at: i64, currency: Option<&str>) -> i64 {
    let key = conn.query_row(
        "INSERT INTO usage_event(event_id,producer,producer_ref,runner,occurred_at_ms,recorded_at_ms,
                                 provider,model,resolved_credential,charge_basis)
         VALUES (?1,'broca',?1,'broca',?2,100,'openai','fixture-model','chatgpt:openai','metered_api')
         RETURNING event_key",
        params![id, at],
        |r| r.get(0),
    )
    .unwrap();
    if let Some(currency) = currency {
        conn.execute(
            "UPDATE usage_event SET currency=?1 WHERE event_key=?2",
            params![currency, key],
        )
        .unwrap();
    }
    key
}

fn mark(conn: &Connection, key: i64, routing: i64, provider: Option<i64>) {
    conn.execute(
        "INSERT INTO plan_credit VALUES (?1,?2,?3)",
        params![key, routing, provider],
    )
    .unwrap();
}

fn priced_head(conn: &Connection, key: i64, role: &str, nanos: i64, catalog: &str) {
    conn.execute(
        "UPDATE usage_event SET pricing_generation=pricing_generation+1 WHERE event_key=?1",
        [key],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
            basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,
            resolved_at_ms,catalog_entry,supersedes,origin,recorded_at_ms)
         SELECT ?1,?2,'token',pricing_generation,'priced','metered_api',0,currency,?3,1,9,
                'unknown','fixture',100,?4,
                (SELECT charge_key FROM priced_charge WHERE event_key=?1 AND role=?2
                 ORDER BY pricing_generation DESC LIMIT 1),'pricing_pass',100
         FROM usage_event WHERE event_key=?1",
        params![key, role, nanos, catalog],
    )
    .unwrap();
}

fn read(conn: &Connection, from: i64, to: i64, credits: Option<&mut LedgerCredits>) -> Ledger {
    load_scoped_ledger_bound(
        conn,
        &[],
        Some("occurred_at_ms>=?1 AND occurred_at_ms<?2"),
        &[from.into(), to.into()],
        true,
        credits,
    )
    .unwrap()
}

#[test]
fn paid_extras_scoped_ledger_counts_only_current_heads_before_adjustment() {
    let conn = crate::test_support::conn();
    let split = event(&conn, "split", 1, Some("USD"));
    mark(&conn, split, 0, Some(1));
    measurement(&conn, "split", "input", "token", 11);
    measurement(&conn, "split", "output", "token", 8);
    measurement(&conn, "split", "reasoning", "token", 1);
    priced_head(&conn, split, "input", 999, "{}"); // Bad evidence on a superseded head.
    priced_head(&conn, split, "input", 200, CONFIRMED_PRICE);
    priced_head(&conn, split, "output", 50, ESTIMATED_PRICE);
    conn.execute(
        "INSERT INTO adjustment(adjustment_id,event_key,currency,amount_nanos,reason,occurred_at_ms,recorded_at_ms,origin)
         VALUES ('adjusted',?1,'USD',-21,'refund',1,100,'operator')",
        [split],
    )
    .unwrap();

    let pending = event(&conn, "pending", 2, None);
    mark(&conn, pending, 1, None);
    measurement(&conn, "pending", "input", "token", 2);
    let no_measurements = event(&conn, "unmeasured", 3, None);
    mark(&conn, no_measurements, 0, Some(1));
    let declined_zero = event(&conn, "declined-zero", 4, None);
    mark(&conn, declined_zero, 0, Some(1));
    measurement(&conn, "declined-zero", "input", "token", 0);
    unpriced_head(&conn, "declined-zero", "input", "token", "no_rate");
    let priced_zero = event(&conn, "priced-zero", 5, Some("USD"));
    mark(&conn, priced_zero, 1, None);
    measurement(&conn, "priced-zero", "input", "token", 0);
    priced_head(&conn, priced_zero, "input", 0, ESTIMATED_PRICE);
    let euros = event(&conn, "eur", 6, Some("EUR"));
    mark(&conn, euros, 1, None);
    measurement(&conn, "eur", "input", "token", 4);
    priced_head(&conn, euros, "input", 9, CONFIRMED_PRICE);

    let explicit_false = event(&conn, "declined-mark", 7, Some("USD"));
    mark(&conn, explicit_false, 1, Some(0));
    measurement(&conn, "declined-mark", "input", "token", 1);
    priced_head(&conn, explicit_false, "input", 7, "{}");
    let unmarked = event(&conn, "ordinary", 8, Some("USD"));
    measurement(&conn, "ordinary", "input", "token", 3);
    priced_head(&conn, unmarked, "input", 88, "{}");

    let mut credits = LedgerCredits::default();
    let ledger = read(&conn, 0, 10, Some(&mut credits));
    assert_eq!(ledger.events.len(), 8);
    let event = ledger
        .events
        .iter()
        .find(|event| event.key == split)
        .unwrap();
    assert_eq!(event.report_total().unwrap(), 229);
    assert!(!event.is_fully_priced());

    for (key, (nanos, estimated_nanos, estimated_calls, unpriced_calls), (payer, price)) in [
        (split, (250, 50, 1, 1), (false, true)),
        (pending, (0, 0, 1, 1), (true, false)),
        (no_measurements, (0, 0, 0, 1), (false, false)),
        (declined_zero, (0, 0, 0, 0), (false, false)),
        (priced_zero, (0, 0, 1, 0), (true, true)),
        (euros, (9, 9, 1, 0), (true, false)),
    ] {
        let contribution = credits[&key].unwrap();
        assert_eq!(
            contribution.flags,
            PaidExtra {
                payer_is_estimated: payer,
                price_is_estimated: price
            }
        );
        assert_eq!(
            serde_json::to_value(contribution.sum.finish().unwrap().unwrap()).unwrap(),
            serde_json::json!({"nanos": nanos, "estimated_nanos": estimated_nanos,
                "calls": 1, "estimated_calls": estimated_calls, "unpriced_calls": unpriced_calls})
        );
    }
    assert_eq!(credits.len(), 6);
    assert!(!credits.contains_key(&unmarked));
    assert!(!credits.contains_key(&explicit_false));
}

#[test]
fn paid_extras_estimate_each_charge_but_count_the_call_only_once() {
    for (provider, expected) in [(Some(true), 30), (None, 42)] {
        for order in [[true, false], [false, true]] {
            let mut call = PaidExtraCall::new(
                crate::fact::ChargeBasis::MeteredApi,
                PlanCredit::new(true, provider),
            )
            .unwrap();
            for estimated in order {
                let (amount, entry) = if estimated {
                    (30, ESTIMATED_PRICE)
                } else {
                    (12, CONFIRMED_PRICE)
                };
                call.observe_priced_head(amount, rusqlite::types::ValueRef::Text(entry.as_bytes()))
                    .unwrap();
            }
            let contribution = call.finish(true);
            assert!(contribution.flags.price_is_estimated);
            assert_eq!(contribution.flags.payer_is_estimated, provider.is_none());
            assert_eq!(contribution.sum.nanos, 42);
            assert_eq!(contribution.sum.estimated_nanos, expected);
            assert_eq!(contribution.sum.estimated_calls, 1);
            assert_eq!(contribution.sum.unpriced_calls, 0);
        }
    }
}

#[test]
fn paid_extras_scoped_ledger_defers_bad_marks_and_price_evidence() {
    let conn = crate::test_support::conn();
    let good = event(&conn, "good", 1, None);
    mark(&conn, good, 0, Some(1));
    let bad_mark = event(&conn, "bad-mark", 2, None);
    conn.pragma_update(None, "ignore_check_constraints", true)
        .unwrap();
    mark(&conn, bad_mark, 2, None);
    conn.pragma_update(None, "ignore_check_constraints", false)
        .unwrap();
    let bad_prices = [
        ("missing", "{}"),
        ("null", r#"{"credit_billing":{"price_is_estimated":null}}"#),
        ("number", r#"{"credit_billing":{"price_is_estimated":1}}"#),
        ("array", r#"{"credit_billing":[true]}"#),
    ]
    .map(|(id, entry)| {
        let key = event(&conn, id, 3, Some("USD"));
        mark(&conn, key, 0, Some(1));
        measurement(&conn, id, "input", "token", 1);
        priced_head(&conn, key, "input", 30, entry);
        key
    });

    let ledger = read(&conn, 0, 4, None);
    assert_eq!(ledger.events.len(), 6);
    for key in bad_prices {
        let matching = ledger.events.iter().find(|event| event.key == key).unwrap();
        assert_eq!(matching.report_total().unwrap(), 30);
        assert!(matching.is_fully_priced());
    }
    let mut scoped = LedgerCredits::default();
    read(&conn, 0, 2, Some(&mut scoped));
    assert_eq!(scoped.len(), 1);
    assert_eq!(scoped[&good].unwrap().sum.calls, 1);

    let mut credits = LedgerCredits::default();
    read(&conn, 0, 4, Some(&mut credits));
    assert_eq!(credits.len(), 6);
    assert_eq!(credits[&good], scoped[&good]);
    assert_eq!(credits[&bad_mark], Err(PaidExtraError::Mark));
    for key in bad_prices {
        assert_eq!(credits[&key], Err(PaidExtraError::PriceEstimate));
        assert!(matches!(
            ReportError::from(credits[&key].unwrap_err()),
            ReportError::Integrity(_)
        ));
    }

    conn.execute_batch("DROP TABLE plan_credit").unwrap();
    assert_eq!(read(&conn, 0, 4, None).events.len(), 6);
}

#[test]
fn paid_extras_scoped_ledger_uses_effective_basis_and_retains_original_mark() {
    let conn = crate::test_support::conn();
    let key = event(&conn, "corrected", 1, None);
    mark(&conn, key, 1, None);
    let count = || {
        let mut credits = LedgerCredits::default();
        read(&conn, 0, 2, Some(&mut credits));
        credits
            .get(&key)
            .map(|credit| credit.unwrap().sum.estimated_calls)
    };
    assert_eq!(count(), Some(1));
    for (basis, expected) in [("subscription_included", None), ("metered_api", Some(1))] {
        conn.execute(
            "UPDATE usage_event SET charge_basis=?1,pricing_generation=pricing_generation+1 WHERE event_key=?2",
            params![basis, key],
        )
        .unwrap();
        assert_eq!(count(), expected);
    }
}

#[test]
fn paid_extras_scoped_ledger_accepts_historical_unmarked_rows() {
    let conn = Connection::open_in_memory().unwrap();
    crate::store::initialize_connection(&conn).unwrap();
    let (steps, _) = crate::store::migration_parts(116);
    for step in steps {
        conn.execute_batch(step.statements).unwrap();
    }
    let old = event(&conn, "old", 1, Some("USD"));
    measurement(&conn, "old", "input", "token", 10);
    priced_head(&conn, old, "input", 40, "{}");
    crate::test_support::add_plan_credit_schema_for_historical_report(&conn);

    let mut credits = LedgerCredits::default();
    let ledger = read(&conn, 0, 2, Some(&mut credits));
    assert_eq!(ledger.events[0].report_total().unwrap(), 40);
    assert!(credits.is_empty());
}

#[test]
fn paid_extras_sum_checks_counts_and_narrows_only_at_finish() {
    let mut sum = PaidExtrasSum::default();
    assert_eq!(sum.finish().unwrap(), None);
    let large = PaidExtrasSum {
        nanos: i128::from(i64::MAX),
        estimated_nanos: 4,
        calls: 1,
        estimated_calls: 1,
        unpriced_calls: 1,
    };
    sum.checked_add(large).unwrap();
    sum.checked_add(large).unwrap();
    assert_eq!(sum.nanos, 18_446_744_073_709_551_614);
    assert_eq!(sum.estimated_nanos, 8);
    assert_eq!(
        (sum.calls, sum.estimated_calls, sum.unpriced_calls),
        (2, 2, 2)
    );
    assert!(matches!(sum.finish(), Err(ReportError::Arithmetic)));

    let mut full = PaidExtrasSum {
        calls: u64::MAX,
        ..PaidExtrasSum::default()
    };
    assert!(matches!(
        full.checked_add(large),
        Err(ReportError::Arithmetic)
    ));
    assert_eq!(full.calls, u64::MAX);
    assert_eq!(full.nanos, 0);
}

#[test]
fn paid_extras_scoped_ledger_seeks_selected_evidence_and_priced_heads() {
    let conn = crate::test_support::conn();
    let filter = "occurred_at_ms>=?1 AND occurred_at_ms<?2";
    let mut plan = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {}", credit_sql(Some(filter))))
        .unwrap();
    let binds = [Value::Integer(0), Value::Integer(10)];
    let details: Vec<String> = plan
        .query_map(rusqlite::params_from_iter(&binds), |r| r.get(3))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    for seek in [
        "SEARCH credit USING PRIMARY KEY (event_key=?)",
        "SEARCH head USING INDEX",
        "usage_event_summary_time",
    ] {
        assert!(
            details.iter().any(|line| line.contains(seek)),
            "{seek}: {details:?}"
        );
    }
    assert!(
        details.iter().any(|line| line
            .contains("SEARCH next USING COVERING INDEX priced_charge_supersedes_identity")),
        "{details:?}"
    );
}
