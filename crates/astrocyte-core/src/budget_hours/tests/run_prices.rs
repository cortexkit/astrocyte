use super::*;
use crate::budget_holds::PlacementId;
use crate::budget_hours::run_prices::{AmountProof, PriceCandidates, PricePeriod, RunPrices};
use crate::verdict::run_offer::covers;

const UTC: Tz = chrono_tz::UTC;

fn placement(request_id: &str, incarnation: i64) -> PlacementId {
    PlacementId {
        request_id: request_id.into(),
        hold_id: "hold".into(),
        incarnation,
    }
}

fn half() -> BTreeMap<String, DayFractions> {
    BTreeMap::from([(
        "K2".into(),
        BTreeMap::from([(
            20,
            BilledFraction {
                billed: 1,
                total: 2,
            },
        )]),
    )])
}

fn published(
    tx: &Transaction<'_>,
    now: i64,
    billing: Option<&Billing<'_>>,
    candidates: &PriceCandidates,
    hours: &mut HourlySpend,
) -> (RunPrices, BudgetTotals) {
    let periods = BudgetPeriods::at(now, UTC).unwrap();
    for hour in take_hour_marks(tx).unwrap() {
        hours.forget(hour);
    }
    let units = [("K2".to_owned(), "token")].into();
    hours.refresh(tx, periods, UTC, now, &units).unwrap();
    let totals = hours.totals(periods, billing).unwrap();
    assert_eq!(
        totals,
        match billing {
            Some(billing) => read_billed(tx, periods, billing),
            None => read_priced(tx, periods),
        }
        .unwrap()
    );
    let prices = hours
        .run_prices(tx, periods, billing, Some(candidates))
        .unwrap();
    (prices, totals)
}

fn save_hours(tx: &Transaction<'_>, hours: &mut HourlySpend) {
    let unsaved = hours.unsaved(tx, None).unwrap();
    let saved = hours.save(tx, &unsaved, &BTreeSet::new()).unwrap();
    assert!(!saved.is_empty());
    hours.mark_saved(&saved);
}

#[test]
fn budget_run_prices_keep_a_link_even_if_the_call_has_no_measurements() {
    let conn = crate::test_support::conn();
    install_hour_marks(&conn).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let now = at("2026-03-20T12:30:00Z");
    let id = placement("unmeasured", 1);
    let call = Call {
        measurements: Vec::new(),
        ..plain_call("run")
    };
    let event = record(&tx, "empty", &call, Some(now), now);
    store::save_link(&tx, event, &id.request_id, &HoldOwner::default(), now).unwrap();
    for restart in [false, true] {
        let mut hours = HourlySpend::default();
        let (prices, totals) = published(&tx, now, None, &PriceCandidates::new(), &mut hours);
        assert!(matches!(
            prices.placement(&id),
            Err(AmountProof::AwaitsPass)
        ));
        assert_eq!(
            totals
                .scopes
                .get(&Scope::Overall)
                .copied()
                .unwrap_or_default(),
            PricedSpend::default()
        );
        let candidates = [(id.clone(), BTreeSet::new())].into();
        let covered = hours
            .run_prices(&tx, totals.periods, None, Some(&candidates))
            .unwrap();
        assert_eq!(
            covered
                .placement(&id)
                .unwrap()
                .unwrap()
                .whole(&Scope::Overall, PricePeriod::Day),
            0
        );
        if restart {
            assert_eq!(hours.reads().saved, 1);
        } else {
            save_hours(&tx, &mut hours);
        }
    }
}

#[test]
fn budget_run_prices_count_a_late_thalamus_call_under_its_own_sign_in() {
    let conn = crate::test_support::conn();
    install_hour_marks(&conn).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let now = at("2026-03-20T12:30:00Z");
    let id = placement("placement", 1);
    let mut request: EventRecordRequest = serde_json::from_value(json!({
        "producer":"opencode", "producer_ref":"earlier", "auth_selection":"K2",
        "charge_basis":"metered_api", "occurred_at_ms":now-1,
        "measurements":[measurement("input","token",Some((1,0)))]
    }))
    .unwrap();
    request.runner = Some("thalamus".into());
    let event_id = record_event_in_tx(&tx, &request, now, DeliveryPath::Read)
        .unwrap()
        .event_id;
    let event = tx
        .query_row(
            "SELECT event_key FROM usage_event WHERE event_id=?1",
            [event_id],
            |row| row.get(0),
        )
        .unwrap();
    price(&tx, event, "metered_api", "USD", || Some(Some(10)));
    store::save_link(
        &tx,
        event,
        &id.request_id,
        &HoldOwner {
            credential_id: Some("K1".into()),
            ..HoldOwner::default()
        },
        now,
    )
    .unwrap();
    let keys = half();
    let billing = Billing {
        zone: UTC,
        month: BudgetPeriods::at(now, UTC).unwrap().month,
        keys: &keys,
    };
    let candidates = [(id.clone(), BTreeSet::from([now]))].into();
    for restart in [false, true] {
        let mut hours = HourlySpend::default();
        let (prices, totals) = published(&tx, now, Some(&billing), &candidates, &mut hours);
        let priced = prices.placement(&id).unwrap().unwrap();
        for (key, amount) in [("K1", 0), ("K2", 5)] {
            let scope = Scope::SignIn(key.into());
            assert_eq!(totals.scopes.get(&scope).map_or(0, |p| p.day_nanos), amount);
            for period in [PricePeriod::Month, PricePeriod::Day] {
                assert_eq!(priced.whole(&scope, period), amount);
                assert_eq!(
                    i128::from(priced.joining_deduction(&scope, period, now).unwrap()),
                    amount
                );
            }
        }
        if restart {
            assert_eq!(hours.reads().saved, 1);
        } else {
            save_hours(&tx, &mut hours);
        }
    }
}

#[test]
fn budget_run_prices_distinguish_sign_in_scope_from_allowance_key_after_reload() {
    for resolved in [None, Some("K2")] {
        let conn = crate::test_support::conn();
        install_hour_marks(&conn).unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        let now = at("2026-03-20T12:30:00Z");
        let id = placement("placement", 1);
        let call = Call {
            paid_by: resolved,
            selected: Some("K2"),
            ..plain_call("run")
        };
        let event = record(&tx, "call", &call, Some(now), now);
        price(&tx, event, "metered_api", "USD", || Some(Some(10)));
        store::save_link(
            &tx,
            event,
            &id.request_id,
            &HoldOwner {
                credential_id: Some("K1".into()),
                ..HoldOwner::default()
            },
            now,
        )
        .unwrap();
        let keys = half();
        let billing = Billing {
            zone: UTC,
            month: BudgetPeriods::at(now, UTC).unwrap().month,
            keys: &keys,
        };
        let candidates = [(id.clone(), BTreeSet::new())].into();
        for restart in [false, true] {
            let mut hours = HourlySpend::default();
            let (prices, totals) = published(&tx, now, Some(&billing), &candidates, &mut hours);
            let priced = prices.placement(&id).unwrap().unwrap();
            for key in ["K1", "K2"] {
                let expected = if resolved.unwrap_or("K1") == key {
                    5
                } else {
                    0
                };
                let scope = Scope::SignIn(key.into());
                assert_eq!(
                    totals.scopes.get(&scope).map_or(0, |p| p.day_nanos),
                    expected
                );
                assert_eq!(priced.whole(&scope, PricePeriod::Day), expected);
            }
            if restart {
                assert_eq!(hours.reads().saved, 1);
            } else {
                save_hours(&tx, &mut hours);
            }
        }
    }
}

#[test]
fn budget_run_prices_round_join_sides_independently_across_correction_and_reload() {
    let conn = crate::test_support::conn();
    install_hour_marks(&conn).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let now = at("2026-03-20T12:30:00Z");
    let join = now - MINUTE;
    let id = placement("join", 1);
    let other = placement("other", 2);
    let keys = half();
    let billing = Billing {
        zone: UTC,
        month: BudgetPeriods::at(now, UTC).unwrap().month,
        keys: &keys,
    };
    let call = Call {
        paid_by: Some("K2"),
        ..plain_call("run")
    };
    let add = |reference, id: &PlacementId, occurred, nanos| {
        let event = record(&tx, reference, &call, Some(occurred), now);
        store::save_link(&tx, event, &id.request_id, &HoldOwner::default(), now).unwrap();
        price(&tx, event, "metered_api", "USD", || Some(Some(nanos)));
        event
    };
    let before = add("before", &id, join - 1, 4);
    let candidate = [(id.clone(), BTreeSet::new())].into();
    let mut hours = HourlySpend::default();
    let (prices, _) = published(&tx, now, Some(&billing), &candidate, &mut hours);
    let whole = Scope::Overall;
    let day = PricePeriod::Day;
    let deduction = prices
        .placement(&id)
        .unwrap()
        .unwrap()
        .joining_deduction(&whole, day, join)
        .unwrap();
    assert_eq!(deduction, 2);
    add("after", &id, join, 2);
    add("other", &other, join, 2);
    let candidates = [
        (id.clone(), [join].into()),
        (other.clone(), BTreeSet::new()),
    ]
    .into();
    for corrected in [false, true] {
        if corrected {
            price(&tx, before, "metered_api", "USD", || Some(Some(3)));
        }
        let (prices, totals) = published(&tx, now, Some(&billing), &candidates, &mut hours);
        assert_eq!(totals.scopes[&whole].day_nanos, 4);
        let priced = prices.placement(&id).unwrap().unwrap();
        assert_eq!(priced.whole(&whole, day), if corrected { 2 } else { 3 });
        assert_eq!(
            priced.after_deduction(&whole, day, join, 0),
            Ok(if corrected { 2 } else { 3 })
        );
        let joined = priced
            .after_deduction(&whole, day, join, deduction)
            .unwrap();
        assert_eq!(joined, 1);
        let beside = prices
            .placement(&other)
            .unwrap()
            .unwrap()
            .whole(&whole, day);
        assert_eq!(beside, 1);
        // The extra run nanodollar forbids a step even though the whole
        // projection is within the higher, already-over-limit ceiling.
        assert!(!covers(
            2,
            4,
            0,
            1,
            4,
            u64::try_from(beside + joined).unwrap()
        ));
        assert!(covers(2, 4, 0, 1, 4, u64::try_from(beside).unwrap()));
        save_hours(&tx, &mut hours);
        hours = HourlySpend::default();
    }
    let (unsplit, _) = published(&tx, now, Some(&billing), &candidate, &mut hours);
    assert!(hours.reads().saved > 0);
    let priced = unsplit.placement(&id).unwrap().unwrap();
    assert_eq!(priced.joining_deduction(&whole, day, join), Ok(0));
    assert_eq!(
        priced.after_deduction(&whole, day, join, deduction),
        Err(AmountProof::AwaitsPass)
    );
}

#[test]
fn budget_run_prices_use_recording_time_and_guard_the_represented_incarnation() {
    let conn = crate::test_support::conn();
    install_hour_marks(&conn).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let now = at("2026-03-20T12:30:00Z");
    let old = placement("placement", 1);
    let replacement = placement("placement", 2);
    let unlisted = placement("previous-month", 3);
    for (reference, id, occurred, recorded, charge) in [
        ("previous", &old, None, at("2026-02-20T12:00:00Z"), 90),
        ("yesterday", &old, None, now - DAY, 6),
        ("today", &replacement, None, now, 4),
        (
            "only-old",
            &unlisted,
            Some(at("2026-02-21T12:00:00Z")),
            now,
            100,
        ),
    ] {
        let event = record(&tx, reference, &plain_call("run"), occurred, recorded);
        store::save_link_with_terms(
            &tx,
            event,
            &id.request_id,
            &HoldOwner::default(),
            now,
            None,
            Some(id.incarnation),
        )
        .unwrap();
        price(&tx, event, "metered_api", "USD", || Some(Some(charge)));
    }
    let mut hours = HourlySpend::default();
    let candidates = [(replacement.clone(), BTreeSet::new())].into();
    let (prices, totals) = published(&tx, now, None, &candidates, &mut hours);
    let priced = prices.placement(&replacement).unwrap().unwrap();
    assert_eq!(priced.whole(&Scope::Overall, PricePeriod::Day), 4);
    assert_eq!(priced.whole(&Scope::Overall, PricePeriod::Month), 10);
    assert_eq!(
        totals.scopes[&Scope::Overall],
        PricedSpend {
            day_nanos: 4,
            month_nanos: 10
        }
    );
    assert!(matches!(
        prices.placement(&old),
        Err(AmountProof::AwaitsPass)
    ));
    assert!(matches!(prices.placement(&unlisted), Ok(None)));
}

#[test]
fn budget_run_prices_round_each_requests_half_to_even_without_clamping() {
    let conn = crate::test_support::conn();
    install_hour_marks(&conn).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let now = at("2026-03-20T12:30:00Z");
    let keys = half();
    let billing = Billing {
        zone: UTC,
        month: BudgetPeriods::at(now, UTC).unwrap().month,
        keys: &keys,
    };
    let mut candidates = PriceCandidates::new();
    for (id, incarnation) in [("a", 1), ("b", 2)] {
        let p = placement(id, incarnation);
        let call = Call {
            paid_by: Some("K2"),
            ..plain_call("run")
        };
        let event = record(&tx, id, &call, Some(now), now);
        store::save_link(&tx, event, id, &HoldOwner::default(), now).unwrap();
        price(&tx, event, "metered_api", "USD", || Some(Some(3)));
        candidates.insert(p, BTreeSet::new());
    }
    let (prices, totals) = published(
        &tx,
        now,
        Some(&billing),
        &candidates,
        &mut HourlySpend::default(),
    );
    assert_eq!(totals.scopes[&Scope::Overall].day_nanos, 3);
    let amounts: Vec<_> = candidates
        .keys()
        .map(|p| {
            prices
                .placement(p)
                .unwrap()
                .unwrap()
                .whole(&Scope::Overall, PricePeriod::Day)
        })
        .collect();
    assert_eq!(amounts, [2, 2]);
}
