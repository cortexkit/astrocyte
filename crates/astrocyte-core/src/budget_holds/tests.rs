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
    event_with_measurements(tx, id, basis, date, &measurements)
}

fn event_with_measurements(
    tx: &Transaction<'_>,
    id: &str,
    basis: &str,
    date: i64,
    measurements: &[MeasurementInput],
) -> i64 {
    let request: EventRecordRequest = serde_json::from_value(json!({
        "producer":"fixture", "producer_ref":id, "charge_basis":basis,
        "measurements": measurements,
    }))
    .unwrap();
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
    let linked = event_with_measurements(&tx, "linked", "metered_api", NOW, &measurements);
    let unmatched = event_with_measurements(&tx, "unmatched", "metered_api", NOW, &measurements);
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
    assert_eq!(durable::count_unresolved_unmatched(&conn).unwrap(), 1);

    let tx = conn.unchecked_transaction().unwrap();
    for key in [linked, unmatched] {
        price(&tx, key, "input", 1, Some(3 * DOLLAR), "USD");
    }
    event_with_measurements(&tx, "observed-only", "metered_api", NOW, &measurements[1..]);
    tx.commit().unwrap();

    let matched = durable::read_matched(&conn).unwrap();
    assert_eq!(matched["request"].priced_nanos, i128::from(3 * DOLLAR));
    let counted = index
        .reservations(&matched, periods(after_close), after_close)
        .unwrap();
    let estimated = counted
        .get(&Scope::Overall)
        .map_or(0, |overall| overall.day.estimated_nanos);
    let unresolved = durable::count_unresolved_unmatched(&conn).unwrap();
    assert_eq!(
        (estimated, unresolved),
        (0, 0),
        "closed estimate, unmatched unresolved calls"
    );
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
            earliest_unresolved_ms: Some(NOW)
        }
    );
    assert_eq!(
        matched["unpriced"],
        MatchedSpend {
            priced_nanos: 0,
            earliest_unresolved_ms: Some(NOW - DAY)
        }
    );
    assert_eq!(
        matched["foreign"],
        MatchedSpend {
            priced_nanos: 0,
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
        assert_eq!(settled, i128::from(2 * DOLLAR));
        assert_eq!(matched["partial"].earliest_unresolved_ms, None);
    }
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
