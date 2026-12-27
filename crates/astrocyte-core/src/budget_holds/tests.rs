use super::{store as durable, *};
use crate::budget_periods::previous_month_start_ms;
use crate::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest, MeasurementInput};
use rusqlite::{params, Connection, Transaction};
use serde_json::json;

const NOW: i64 = 1_767_340_800_000; // 2 January 2026, 08:00 UTC.
const MINUTE: i64 = 60_000;
const DAY: i64 = 24 * 60 * MINUTE;
const DOLLAR: i64 = 1_000_000_000;

fn periods(now: i64) -> BudgetPeriods {
    BudgetPeriods::at(now, chrono_tz::UTC).unwrap()
}

fn owner() -> HoldOwner {
    HoldOwner {
        agent_id: Some("agent".into()),
        project_id: Some("project".into()),
        credential_id: Some("a".into()),
    }
}

fn grant(id: &str, dollars: i64, sign_in: &str, now: i64) -> Increment {
    Increment {
        request_id: id.into(),
        estimated_nanos: dollars * DOLLAR,
        credential_id: Some(sign_in.into()),
        granted_at_ms: now,
    }
}

fn event(tx: &Transaction<'_>, id: &str, basis: &str, date: i64, measures: usize) -> i64 {
    let measurements: Vec<_> = ["input", "output"]
        .into_iter()
        .take(measures)
        .map(|role| crate::test_support::measurement(role, Some(1)))
        .collect();
    record(
        tx,
        json!({"producer_ref":id, "charge_basis":basis, "measurements":measurements}),
        date,
    )
}

/// A metered call dated `date`.
fn dated_call(tx: &Transaction<'_>, id: &str, date: i64, measurements: &[MeasurementInput]) -> i64 {
    let call = json!({"producer_ref":id, "charge_basis":"metered_api",
        "occurred_at_ms":date, "measurements":measurements});
    record(tx, call, date)
}

fn record(tx: &Transaction<'_>, mut call: serde_json::Value, date: i64) -> i64 {
    if call.get("producer").is_none() {
        call["producer"] = json!("fixture");
    }
    let request: EventRecordRequest = serde_json::from_value(call).unwrap();
    let recorded = record_event_in_tx(tx, &request, date, DeliveryPath::Pushed).unwrap();
    tx.query_row(
        "SELECT event_key FROM usage_event WHERE event_id=?1",
        [recorded.event_id],
        |r| r.get(0),
    )
    .unwrap()
}

fn price(
    tx: &Transaction<'_>,
    key: i64,
    role: &str,
    generation: i64,
    charge: Option<i64>,
    currency: &str,
) {
    tx.execute(
        "UPDATE usage_event SET pricing_generation=?2,currency=?3 WHERE event_key=?1",
        params![key, generation, currency],
    )
    .unwrap();
    let (currency, outcome, reason, rate, exponent) = if charge.is_some() {
        (Some(currency), "priced", None, Some(1), Some(9))
    } else {
        (None, "unpriced", Some("no_rate"), None, None)
    };
    tx.execute(
        "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
             charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,
             floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,unpriced_reason,supersedes)
         VALUES (?1,?2,'token',?3,?4,'metered_api',0,?5,?6,?7,?8,
             CASE WHEN ?6 IS NOT NULL THEN 'none' END,'fixture',?9,'{}',
             CASE WHEN ?3=1 THEN 'pricing_pass' ELSE 'operator_reprice' END,?9,?10,
             (SELECT charge_key FROM priced_charge WHERE event_key=?1 AND role=?2 ORDER BY pricing_generation DESC LIMIT 1))",
        params![key, role, generation, outcome, currency, charge, rate, exponent, NOW, reason],
    ).unwrap();
}

fn reload(conn: &Connection) -> HoldIndex {
    let tx = conn.unchecked_transaction().unwrap();
    let holds = durable::load_holds(&tx).unwrap();
    tx.commit().unwrap();
    holds
}

#[test]
fn budget_holds_observed_measurements_do_not_keep_an_estimate_unresolved() {
    let conn = crate::test_support::conn();
    let mut index = HoldIndex::default();
    index
        .place("hold".into(), owner(), grant("request", 7, "a", NOW))
        .unwrap();
    let hold = index.release("hold", NOW + 1).unwrap();
    let after_close = hold.deadline_ms();
    let mut observed = crate::test_support::measurement("output", Some(1));
    observed.kind = "observed".into();
    let measurements = [crate::test_support::measurement("input", Some(1)), observed];
    let tx = conn.unchecked_transaction().unwrap();
    durable::save_hold(&tx, hold).unwrap();
    let linked = dated_call(&tx, "linked", NOW, &measurements);
    let unmatched = dated_call(&tx, "unmatched", NOW, &measurements);
    durable::save_link(&tx, linked, "request", &owner(), NOW).unwrap();
    tx.commit().unwrap();

    let matched = durable::read_matched(&conn).unwrap();
    let counted = index
        .reservations(&matched, periods(after_close), after_close)
        .unwrap();
    assert_eq!(counted[&Scope::Overall].day.held_nanos, 0);
    assert_eq!(
        counted[&Scope::Overall].day.estimated_nanos,
        i128::from(7 * DOLLAR)
    );
    assert_eq!(unresolved_this_month(&conn), 1);

    let tx = conn.unchecked_transaction().unwrap();
    for key in [linked, unmatched] {
        price(&tx, key, "input", 1, Some(3 * DOLLAR), "USD");
    }
    dated_call(&tx, "observed-only", NOW, &measurements[1..]);
    tx.commit().unwrap();

    let matched = durable::read_matched(&conn).unwrap();
    assert_eq!(matched["request"].priced_nanos, i128::from(3 * DOLLAR));
    let counted = index
        .reservations(&matched, periods(after_close), after_close)
        .unwrap();
    let estimated = counted
        .get(&Scope::Overall)
        .map_or(0, |overall| overall.day.estimated_nanos);
    let unresolved = unresolved_this_month(&conn);
    assert_eq!(
        (estimated, unresolved),
        (0, 0),
        "closed estimate, unmatched unresolved calls"
    );
}

fn unresolved_this_month(conn: &Connection) -> i64 {
    durable::count_unresolved_unmatched(conn, periods(NOW)).unwrap()
}

#[test]
fn plan_credit_pricing_refusal_keeps_positive_usage_reservation_unresolved() {
    use crate::{plan_credit::PlanCredit, pricing::PricingOrigin, subscription};

    let conn = crate::test_support::conn();
    let mut index = HoldIndex::default();
    index
        .place("hold".into(), owner(), grant("request", 7, "a", NOW))
        .unwrap();
    let hold = index.release("hold", NOW + 1).unwrap();
    let after_close = hold.deadline_ms();
    let mut request: EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca", "producer_ref":"paid-attempt", "occurred_at_ms":NOW,
        "provider":"openai", "model":"model", "account_ref":"account",
        "auth_selection":"chatgpt:openai", "charge_basis":"subscription_included",
        "measurements":[crate::test_support::measurement("input", Some(10))],
    }))
    .unwrap();
    request.plan_credit = PlanCredit::new(true, None);

    let tx = conn.unchecked_transaction().unwrap();
    subscription::set_subscription_in_tx(
        &tx,
        &subscription::SetSubscriptionRequest {
            account_ref: "account".into(),
            provider: "openai".into(),
            plan_name: "plan".into(),
            recurring_cost_minor: 100,
            currency: "USD".into(),
            amount_exponent: 2,
            period: subscription::SubscriptionPeriod::Month,
            effective_from: NOW - DAY,
        },
        None,
    )
    .unwrap();
    durable::save_hold(&tx, hold).unwrap();
    let id = record_event_in_tx(&tx, &request, NOW, DeliveryPath::Read)
        .unwrap()
        .event_id;
    let key = tx
        .query_row(
            "SELECT event_key FROM usage_event WHERE event_id=?1",
            [&id],
            |r| r.get(0),
        )
        .unwrap();
    durable::save_link(&tx, key, "request", &owner(), NOW).unwrap();
    tx.commit().unwrap();

    let plan = subscription::read_reprice(&conn, &id).unwrap();
    let resolved = subscription::resolve_reprice_without_catalog(&plan).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    subscription::commit_reprice_in_tx(&tx, &plan, &resolved, NOW + 1, PricingOrigin::PricingPass)
        .unwrap();
    tx.commit().unwrap();

    let matched = durable::read_matched(&conn).unwrap();
    assert_eq!(matched["request"].earliest_unresolved_ms, Some(NOW));
    assert_eq!(matched["request"].priced_nanos, 0);
    let counted = reload(&conn)
        .reservations(&matched, periods(after_close), after_close)
        .unwrap();
    assert_eq!(
        counted[&Scope::Overall].day.estimated_nanos,
        i128::from(7 * DOLLAR)
    );
    let refusal: String = conn
        .query_row("SELECT unpriced_reason FROM priced_charge", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(refusal, "no_rate");
}

/// A run used three dollars of input and reports a cache read that has no
/// price. A cache read of zero tokens costs nothing at any price, so the run
/// closes at its exact amount.
#[test]
fn budget_holds_close_when_only_a_zero_quantity_has_no_price() {
    for (cache_read, estimated, unresolved) in [
        (Some(0), 0, 0),
        (Some(5), 4 * DOLLAR, 1),
        // A producer that states no quantity has not said zero.
        (None, 4 * DOLLAR, 1),
    ] {
        let conn = crate::test_support::conn();
        let mut index = HoldIndex::default();
        index
            .place("hold".into(), owner(), grant("request", 7, "a", NOW))
            .unwrap();
        let after_close = index.release("hold", NOW + 1).unwrap().deadline_ms();
        let measurements = [
            crate::test_support::measurement("input", Some(1)),
            crate::test_support::measurement("cache_read", cache_read),
        ];
        let tx = conn.unchecked_transaction().unwrap();
        let linked = dated_call(&tx, "linked", NOW, &measurements);
        let unmatched = dated_call(&tx, "unmatched", NOW, &measurements);
        durable::save_link(&tx, linked, "request", &owner(), NOW).unwrap();
        for key in [linked, unmatched] {
            price(&tx, key, "input", 1, Some(3 * DOLLAR), "USD");
        }
        // No pricing pass has looked at the cache read yet.
        let matched = durable::read_matched(&tx).unwrap();
        assert_eq!(matched["request"].earliest_unresolved_ms, Some(NOW));
        assert_eq!(unresolved_this_month(&tx), 1, "{cache_read:?}");

        for key in [linked, unmatched] {
            price(&tx, key, "cache_read", 2, None, "USD");
        }
        let matched = durable::read_matched(&tx).unwrap();
        assert_eq!(matched["request"].priced_nanos, i128::from(3 * DOLLAR));
        let counted = index
            .reservations(&matched, periods(after_close), after_close)
            .unwrap();
        let day = counted
            .get(&Scope::Overall)
            .map(|scope| scope.day)
            .unwrap_or_default();
        assert_eq!(
            (day.estimated_nanos, unresolved_this_month(&tx)),
            (i128::from(estimated), unresolved),
            "{cache_read:?}"
        );
    }
}

/// A rate with a minimum quantity charges for no usage. In another currency
/// that amount is not known in dollars.
#[test]
fn budget_holds_zero_usage_in_another_currency_is_settled_only_at_a_zero_amount() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let nothing = [crate::test_support::measurement("input", Some(0))];
    for (id, charge, unresolved) in [("nothing", 0, 0), ("minimum", 5, 1)] {
        let key = dated_call(&tx, id, NOW, &nothing);
        price(&tx, key, "input", 1, Some(charge), "EUR");
        assert_eq!(unresolved_this_month(&tx), unresolved, "{id}");
    }
}

/// Older broca calls store an output count that includes reasoning. What counts
/// is the output without it, as in the event totals.
#[test]
fn budget_holds_judge_an_inclusive_output_by_the_quantity_without_reasoning() {
    let conn = crate::test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    // Output, reasoning, and whether the call stays unresolved. Less output
    // than reasoning is a contradiction, not a zero.
    for (index, (output, reasoning, unresolved)) in
        [(4, 4, false), (9, 4, true), (0, 4, true), (0, 0, false)]
            .into_iter()
            .enumerate()
    {
        let before = unresolved_this_month(&tx);
        let mut inclusive = crate::test_support::measurement("output", Some(output));
        inclusive.source = crate::ingest::INCLUSIVE_OUTPUT_SOURCE.into();
        let call = json!({"producer":"broca", "producer_ref":index.to_string(),
            "provider":"anthropic", "charge_basis":"metered_api", "occurred_at_ms":NOW,
            "measurements":[inclusive,
                crate::test_support::measurement("reasoning", Some(reasoning))]});
        let key = record(&tx, call, NOW);
        price(&tx, key, "reasoning", 1, Some(DOLLAR), "USD");
        price(&tx, key, "output", 2, None, "USD");
        assert_eq!(
            unresolved_this_month(&tx) - before,
            i64::from(unresolved),
            "output {output}, reasoning {reasoning}"
        );
    }
}

#[test]
fn budget_holds_pool_grants_and_rederive_after_each_reprice_and_reload() {
    let conn = crate::test_support::conn();
    let mut holds = HoldIndex::default();
    let hold = holds
        .place("hold".into(), owner(), grant("request", 2, "a", NOW))
        .unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    durable::save_hold(&tx, hold).unwrap();
    let key = event(&tx, "linked", "metered_api", NOW - DAY, 1);
    durable::save_link(&tx, key, "request", &owner(), NOW).unwrap();
    tx.commit().unwrap();

    for (generation, charged, expected) in [(1, 6, 0), (2, 5, 0), (3, 1, 1)] {
        let tx = conn.unchecked_transaction().unwrap();
        price(&tx, key, "input", generation, Some(charged * DOLLAR), "USD");
        tx.commit().unwrap();
        let matched = durable::read_matched(&conn).unwrap();
        assert_eq!(
            matched
                .get("request")
                .copied()
                .unwrap_or_default()
                .priced_nanos,
            i128::from(charged * DOLLAR)
        );
        for index in [&holds, &reload(&conn)] {
            assert_eq!(
                index
                    .by_request("request")
                    .unwrap()
                    .reservation(matched["request"])
                    .unwrap(),
                i128::from(expected * DOLLAR)
            );
        }
    }

    holds
        .extend("hold", grant("extension", 5, "b", NOW + 1))
        .unwrap();
    let hold = holds
        .extend("hold", grant("extension-a", 0, "a", NOW + 1))
        .unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    durable::save_hold(&tx, hold).unwrap();
    price(&tx, key, "input", 4, Some(6 * DOLLAR), "USD");
    tx.commit().unwrap();
    let matched = durable::read_matched(&conn).unwrap();
    for index in [&holds, &reload(&conn)] {
        assert_eq!(
            index
                .by_hold_id("hold")
                .unwrap()
                .reservation(matched["request"])
                .unwrap(),
            i128::from(DOLLAR)
        );
        let counted = index.reservations(&matched, periods(NOW), NOW + 1).unwrap();
        for scope in [
            Scope::Overall,
            Scope::Alfonso("agent".into()),
            Scope::Project("project".into()),
            Scope::SignIn("a".into()),
            Scope::SignIn("b".into()),
        ] {
            assert_eq!(counted[&scope].day.held_nanos, i128::from(DOLLAR));
            assert_eq!(counted[&scope].month.held_nanos, i128::from(DOLLAR));
        }
    }
}

#[test]
fn budget_holds_repeat_ignores_terms_and_only_new_grants_reopen() {
    let mut index = HoldIndex::default();
    index
        .place("hold".into(), owner(), grant("request", 2, "a", NOW))
        .unwrap();
    let at_twenty = NOW + 20 * MINUTE;
    let unrelated = HoldOwner {
        agent_id: Some("different-agent".into()),
        project_id: Some("different-project".into()),
        credential_id: None,
    };
    let repeat = index
        .place(
            "different-hold".into(),
            unrelated,
            grant("request", 80, "c", at_twenty),
        )
        .unwrap();
    assert_eq!(repeat.owner(), &owner());
    assert_eq!(repeat.deadline_ms(), NOW + 30 * MINUTE);
    // A rejected increment is not a grant and cannot renew the idle deadline.
    assert!(index
        .extend("hold", grant("rejected", -1, "c", at_twenty))
        .is_err());
    assert!(index.by_increment("rejected").is_none());
    assert!(!index.by_hold_id("hold").unwrap().is_open(NOW + 30 * MINUTE));

    let expiry = NOW + 30 * MINUTE;
    assert_eq!(index.release("hold", expiry).unwrap().deadline_ms(), expiry);
    let hold = index
        .extend("hold", grant("extension", 5, "b", expiry))
        .unwrap();
    assert_eq!(hold.request_id(), "request");
    assert_eq!(hold.hold_id(), "hold");
    assert_eq!(hold.owner(), &owner());
    assert_eq!(hold.sign_ins(), BTreeSet::from(["a", "b"]));
    let repeat = index
        .extend("unknown", grant("extension", 99, "c", expiry + MINUTE))
        .unwrap();
    assert_eq!(repeat.hold_id(), "hold");
    assert_eq!(repeat.deadline_ms(), expiry + 30 * MINUTE);
    assert_eq!(
        repeat.reservation(MatchedSpend::default()).unwrap(),
        i128::from(7 * DOLLAR)
    );

    let release = expiry + MINUTE;
    assert!(index
        .release("hold", release)
        .unwrap()
        .is_open(release + 2 * MINUTE - 1));
    assert!(!index
        .release("hold", release + MINUTE)
        .unwrap()
        .is_open(release + 2 * MINUTE));
    let reopened = index
        .extend("hold", grant("after-release", 1, "a", release + MINUTE))
        .unwrap();
    assert_eq!(reopened.deadline_ms(), release + 31 * MINUTE);
    let late = reopened.deadline_ms();
    assert_eq!(
        index.release("hold", late - MINUTE).unwrap().deadline_ms(),
        late
    );
}

#[test]
fn budget_holds_closed_counts_only_unresolved_metered_measurements_and_their_periods() {
    let conn = crate::test_support::conn();
    let mut index = HoldIndex::default();
    let tx = conn.unchecked_transaction().unwrap();
    for (id, basis, date, measures) in [
        ("partial", "metered_api", NOW, 2),
        ("unpriced", "metered_api", NOW - DAY, 1),
        ("foreign", "metered_api", NOW, 1),
        ("no-measurements", "metered_api", NOW, 0),
        ("subscription", "subscription_included", NOW, 1),
    ] {
        index
            .place(id.into(), owner(), grant(id, 7, "a", NOW - 60 * MINUTE))
            .unwrap();
        let hold = index.release(id, NOW - 45 * MINUTE).unwrap();
        durable::save_hold(&tx, hold).unwrap();
        let key = event(&tx, id, basis, date, measures);
        durable::save_link(&tx, key, id, &owner(), NOW).unwrap();
        match id {
            "partial" => price(&tx, key, "input", 1, Some(3 * DOLLAR), "USD"),
            "unpriced" => {
                price(&tx, key, "input", 1, Some(5 * DOLLAR), "USD");
                price(&tx, key, "input", 2, None, "USD");
            }
            "foreign" => price(&tx, key, "input", 1, Some(6 * DOLLAR), "EUR"),
            _ => {}
        }
    }
    let later = event(&tx, "later", "metered_api", NOW, 1);
    durable::save_link(&tx, later, "unpriced", &owner(), NOW).unwrap();
    tx.commit().unwrap();
    let matched = durable::read_matched(&conn).unwrap();
    assert_eq!(
        matched.get("partial").copied().unwrap_or_default(),
        MatchedSpend {
            priced_nanos: i128::from(3 * DOLLAR),
            newest_priced_ms: Some(NOW),
            earliest_unresolved_ms: Some(NOW)
        }
    );
    assert_eq!(
        matched["unpriced"],
        MatchedSpend {
            priced_nanos: 0,
            newest_priced_ms: None,
            earliest_unresolved_ms: Some(NOW - DAY)
        }
    );
    assert_eq!(
        matched["foreign"],
        MatchedSpend {
            priced_nanos: 0,
            newest_priced_ms: None,
            earliest_unresolved_ms: Some(NOW)
        }
    );
    for id in ["no-measurements", "subscription"] {
        assert_eq!(
            matched.get(id).copied().unwrap_or_default(),
            MatchedSpend::default()
        );
    }

    for index in [&index, &reload(&conn)] {
        let counted = index.reservations(&matched, periods(NOW), NOW).unwrap();
        let overall = counted[&Scope::Overall];
        assert_eq!(
            overall.day,
            ReservationAmounts {
                held_nanos: 0,
                estimated_nanos: i128::from(11 * DOLLAR)
            }
        );
        assert_eq!(
            overall.month,
            ReservationAmounts {
                held_nanos: 0,
                estimated_nanos: i128::from(18 * DOLLAR)
            }
        );
        let next_month = periods(NOW).month.resets_at_ms;
        assert!(index
            .reservations(&matched, periods(next_month), next_month)
            .unwrap()
            .is_empty());
    }

    let tx = conn.unchecked_transaction().unwrap();
    let key = tx
        .query_row(
            "SELECT event_key FROM usage_event WHERE producer_ref='partial'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    price(&tx, key, "output", 1, Some(2 * DOLLAR), "USD");
    tx.commit().unwrap();
    let matched = durable::read_matched(&conn).unwrap();
    for index in [&index, &reload(&conn)] {
        let counted = index.reservations(&matched, periods(NOW), NOW).unwrap();
        assert_eq!(
            counted[&Scope::Overall].day.estimated_nanos,
            i128::from(7 * DOLLAR)
        );
        let settled = index
            .by_request("partial")
            .unwrap()
            .reservation(matched["partial"])
            .unwrap();
        assert_eq!(settled, 0);
        assert_eq!(matched["partial"].earliest_unresolved_ms, None);
    }
}

/// Adding up the grants of a hold with this much priced spend overflows, so a
/// check that succeeds never added them.
#[test]
fn budget_holds_skip_a_closed_settled_hold_before_adding_its_grants() {
    let mut index = HoldIndex::default();
    index
        .place(
            "closed".into(),
            owner(),
            grant("closed", 7, "a", NOW - 60 * MINUTE),
        )
        .unwrap();
    index.release("closed", NOW - 45 * MINUTE);
    index
        .place("open".into(), owner(), grant("open", 3, "a", NOW))
        .unwrap();
    let last_month = periods(NOW).month.start_ms - 1;
    let overflowing = |earliest_unresolved_ms| {
        let spend = MatchedSpend {
            priced_nanos: i128::MIN,
            newest_priced_ms: None,
            earliest_unresolved_ms,
        };
        MatchedByRequest::from([("closed".to_owned(), spend)])
    };
    for settled in [None, Some(last_month)] {
        let counted = index
            .reservations(&overflowing(settled), periods(NOW), NOW)
            .unwrap();
        let amounts = ReservationAmounts {
            held_nanos: i128::from(3 * DOLLAR),
            estimated_nanos: 0,
        };
        let expected = ReservedSpend {
            day: amounts,
            month: amounts,
        };
        assert_eq!(counted[&Scope::Overall], expected);
        assert_eq!(counted[&Scope::SignIn("a".into())], expected);
    }
    // The same amounts are added once a call of the hold is unresolved.
    index
        .reservations(&overflowing(Some(NOW)), periods(NOW), NOW)
        .unwrap_err();
}

#[test]
fn budget_holds_prune_old_uncounted_rows_and_idempotency_survives_only_for_retained_grants() {
    let conn = crate::test_support::conn();
    let mut index = HoldIndex::default();
    let cutoff = previous_month_start_ms(NOW, chrono_tz::UTC).unwrap();
    assert_eq!(cutoff, periods(NOW - 32 * DAY).month.start_ms);
    let tx = conn.unchecked_transaction().unwrap();
    for (id, granted, linked) in [
        ("prune", cutoff - 2, cutoff - 1),
        ("counted", cutoff - 2, NOW),
        ("boundary", cutoff, cutoff),
    ] {
        let hold = index
            .place(id.into(), owner(), grant(id, 7, "a", granted))
            .unwrap();
        durable::save_hold(&tx, hold).unwrap();
        let key = event(
            &tx,
            id,
            "metered_api",
            if id == "counted" { NOW } else { granted },
            1,
        );
        durable::save_link(&tx, key, id, &owner(), linked).unwrap();
        tx.execute(
            "INSERT INTO budget_card(card_id,request_id,hold_request_id,scope,scope_id,period_kind,
              period_start_ms,limit_nanos,estimated_nanos,created_at_ms,sent_state,state)
             VALUES (?1,?1,?1,'overall','overall','day',?2,0,1,?2,'sent','approved')",
            params![id, granted],
        )
        .unwrap();
    }
    let old = index
        .extend("prune", grant("old-extension", 1, "b", cutoff - 1))
        .unwrap();
    durable::save_hold(&tx, old).unwrap();
    let orphan = event(&tx, "orphan", "metered_api", cutoff - 1, 0);
    durable::save_link(&tx, orphan, "orphan", &owner(), cutoff - 1).unwrap();
    tx.commit().unwrap();

    let matched = durable::read_matched(&conn).unwrap();
    assert_eq!(reload(&conn), index);
    let prunable = index.prunable(&matched, periods(NOW), NOW, cutoff).unwrap();
    assert_eq!(prunable, ["prune"]);
    let tx = conn.unchecked_transaction().unwrap();
    durable::prune(&tx, &prunable, cutoff).unwrap();
    tx.commit().unwrap();
    index.remove("prune").unwrap();
    let mut restored = reload(&conn);
    assert_eq!(restored, index);
    assert!(restored.by_increment("old-extension").is_none());
    for table in [
        "budget_hold",
        "budget_increment",
        "budget_card",
        "budget_event_link",
    ] {
        let sql = format!("SELECT request_id FROM {table} ORDER BY request_id");
        let rows = conn
            .prepare(&sql)
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(rows, ["boundary", "counted"], "{table}");
    }
    let replacement = restored
        .place("replacement".into(), owner(), grant("prune", 1, "a", NOW))
        .unwrap();
    assert_eq!(replacement.hold_id(), "replacement");
    assert_eq!(
        replacement
            .reservation(
                durable::read_matched(&conn)
                    .unwrap()
                    .get("prune")
                    .copied()
                    .unwrap_or_default()
            )
            .unwrap(),
        i128::from(DOLLAR)
    );
}

#[test]
fn free_units_held_shrink_by_linked_usage_since_the_hold_last_opened() {
    use crate::allowance::LinkedCall;

    let grant = |holds: &mut HoldIndex, request: &str, free_quantity| {
        holds.set_allowance_grant(
            request,
            AllowanceGrant {
                unit: "request".into(),
                month_start_ms: 0,
                free_quantity,
                reused_quantity: 0,
                original_estimate: 0,
            },
        );
    };
    let increment = |request: &str, at| Increment {
        request_id: request.into(),
        estimated_nanos: 0,
        credential_id: Some("key".into()),
        granted_at_ms: at,
    };
    let call = |at_ms, quantity| LinkedCall { at_ms, quantity };
    let mut holds = HoldIndex::default();
    holds
        .place("hold".into(), HoldOwner::default(), increment("run", 100))
        .unwrap();
    grant(&mut holds, "run", 5);
    let held = |holds: &HoldIndex, request: &str, calls: Vec<LinkedCall>, now| {
        let linked = LinkedUsage::from([(request.into(), calls)]);
        holds.allowance_held("key", "request", 0, &linked, now)
    };
    assert_eq!(held(&holds, "run", vec![], 200), 5);
    assert_eq!(held(&holds, "another-run", vec![call(150, 2)], 200), 5);
    assert_eq!(held(&holds, "run", vec![call(150, 2)], 200), 3);
    assert_eq!(
        held(&holds, "run", vec![call(150, 2), call(160, 4)], 200),
        0
    );

    holds.release("hold", 200);
    holds.extend("hold", increment("run-again", 300)).unwrap();
    grant(&mut holds, "run-again", 4);
    assert_eq!(held(&holds, "run", vec![call(150, 5)], 400), 4);
    assert_eq!(
        held(&holds, "run", vec![call(150, 5), call(350, 1)], 400),
        3
    );
}

#[test]
fn a_call_uses_only_the_free_units_granted_before_it() {
    use crate::allowance::LinkedCall;

    let increment = |request: &str, at| Increment {
        request_id: request.into(),
        estimated_nanos: 0,
        credential_id: Some("key".into()),
        granted_at_ms: at,
    };
    let mut holds = HoldIndex::default();
    holds
        .place("hold".into(), HoldOwner::default(), increment("run", 100))
        .unwrap();
    // The placement had no estimate and so no free units.
    for (request, at, free_quantity) in [("step-2", 200, 3), ("step-3", 300, 4)] {
        holds.extend("hold", increment(request, at)).unwrap();
        holds.set_allowance_grant(
            request,
            AllowanceGrant {
                unit: "request".into(),
                month_start_ms: 0,
                free_quantity,
                reused_quantity: 0,
                original_estimate: 0,
            },
        );
    }
    for (calls, expected) in [
        (vec![], 7),
        // Before the first grant.
        (vec![(150, 9)], 7),
        // At the time of a grant, the grant comes first.
        (vec![(200, 2)], 5),
        // Using more than was granted doesn't touch the next grant.
        (vec![(250, 9)], 4),
        (vec![(150, 9), (250, 1), (300, 5)], 1),
        (vec![(250, 9), (350, 9)], 0),
    ] {
        let linked = calls
            .iter()
            .map(|&(at_ms, quantity)| LinkedCall { at_ms, quantity })
            .collect();
        let linked = LinkedUsage::from([("run".into(), linked)]);
        assert_eq!(
            holds.allowance_held("key", "request", 0, &linked, 400),
            expected,
            "{calls:?}"
        );
    }
}

#[test]
fn budget_run_estimate_allowance_only_uses_a_step_share_after_it_was_granted() {
    use crate::allowance::LinkedCall;

    let mut holds = HoldIndex::default();
    let increment = |request: &str, at| Increment {
        request_id: request.into(),
        estimated_nanos: 0,
        credential_id: Some("key".into()),
        granted_at_ms: at,
    };
    holds
        .place("hold".into(), HoldOwner::default(), increment("run", 100))
        .unwrap();
    holds.set_terms(
        "run",
        RequestTerms {
            media: None,
            est_cost_nanos: Some(80),
            max_cost_nanos: None,
            workspace_id: None,
            est_covers: Some("run".into()),
            stack_media: false,
            step_after_ms: None,
            prior_overrun_nanos: 0,
        },
    );
    holds.extend("hold", increment("later-step", 200)).unwrap();
    for (request, free_quantity, reused_quantity) in [("run", 80, 0), ("later-step", 0, 30)] {
        holds.set_allowance_grant(
            request,
            AllowanceGrant {
                unit: "request".into(),
                month_start_ms: 0,
                free_quantity,
                reused_quantity,
                original_estimate: 0,
            },
        );
    }
    let hold = holds.by_request("run").unwrap();
    for (at_ms, expected) in [(99, 50), (150, 30), (200, 50)] {
        let linked = LinkedUsage::from([(
            "run".into(),
            vec![LinkedCall {
                at_ms,
                quantity: 20,
            }],
        )]);
        assert_eq!(
            hold.run_allowance_headroom("key", "request", 0, &linked, MatchedSpend::default(), 300),
            expected
        );
    }
}

/// Each step of a run is reserved until its own price is there. An estimate that was
/// too high doesn't stay behind, and one that was too low doesn't hide the next step.
#[test]
fn a_priced_call_ends_the_reservation_of_the_steps_up_to_it() {
    let mut holds = HoldIndex::default();
    // Routing places a worker's hold with what the whole task may cost.
    holds
        .place("hold".into(), owner(), grant("run", 20, "a", NOW))
        .unwrap();
    let reserved = |holds: &HoldIndex, paid: i64, newest: Option<i64>, unpriced: Option<i64>| {
        let matched = MatchedSpend {
            priced_nanos: i128::from(paid * DOLLAR),
            newest_priced_ms: newest,
            earliest_unresolved_ms: unpriced,
        };
        let hold = holds.by_request("run").unwrap();
        hold.reservation(matched).unwrap() / i128::from(DOLLAR)
    };
    let step = |holds: &mut HoldIndex, number: i64, estimate| {
        let id = format!("run:step-{number}");
        let at = NOW + number * MINUTE;
        holds.extend("hold", grant(&id, estimate, "a", at)).unwrap();
        at + 1_000
    };
    let first = step(&mut holds, 1, 3);
    assert_eq!(reserved(&holds, 0, None, None), 23);
    assert_eq!(reserved(&holds, 1, Some(first), None), 0);
    let second = step(&mut holds, 2, 3);
    assert_eq!(reserved(&holds, 1, Some(first), None), 3);
    // The second step's call is recorded, but its price is missing.
    assert_eq!(reserved(&holds, 1, Some(first), Some(second)), 3);
    let third = step(&mut holds, 3, 3);
    assert_eq!(reserved(&holds, 1, Some(first), None), 6);
    assert_eq!(reserved(&holds, 2, Some(third), Some(second)), 6);
    assert_eq!(reserved(&holds, 2, Some(second), None), 3);
    assert_eq!(reserved(&holds, 3, Some(third), None), 0);
    // A live call reserves minute after minute, and its usage can be dated at its
    // start. Then all estimates less what was priced are the smaller amount.
    assert_eq!(reserved(&holds, 28, Some(NOW), None), 1);
}
