use super::*;
use cortexkit_role_budget::{Period, Scope as WireScope, SpendLimit};

fn set_day_limit(state: &SharedState, dollars: u64) {
    limits(state, json!({"overall": {"day_usd": dollars}}));
}

fn seed_eight_dollars(state: &SharedState) {
    let event = ingest(state, "eight-dollars", NOW, "metered_api");
    price_amount(state, &event, 8_000_000_000);
    state.reconcile_budget_at(NOW, zone("UTC"));
}

fn stored_events(state: &SharedState) -> Vec<(i64, store::LimitEvent)> {
    state
        .with_conn(|conn| store::load_events(conn).map_err(|error| error.to_string()))
        .unwrap()
}

fn day_limit_reached(state: &SharedState) -> bool {
    let desired = state.0.desired.read().unwrap();
    let cap = desired
        .config
        .spend_limits
        .overall
        .day
        .as_ref()
        .unwrap()
        .nanos();
    state.with_budget_ledger(|ledger, totals, _| {
        let totals = totals.unwrap();
        let priced = totals.scopes[&Scope::Overall].day_nanos;
        let reserved = totals
            .reservations
            .get(&Scope::Overall)
            .copied()
            .unwrap_or_default()
            .day;
        let counted = priced + reserved.held_nanos + reserved.estimated_nanos;
        let limit = SpendLimit::new(
            WireScope::Overall,
            Period::Day,
            u64::try_from(cap).unwrap(),
            u64::try_from(counted).unwrap(),
            u64::try_from(totals.periods.day.resets_at_ms).unwrap(),
        );
        ledger.limit_reached(&limit, totals.periods)
    })
}

#[test]
fn budget_limit_events_latch_a_refusal_below_the_cap_by_value_even_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    seed_eight_dollars(&state);
    set_day_limit(&state, 10);
    assert!(!day_limit_reached(&state));

    let first = verdict(&state, request("first-refusal", 3), NOW);
    assert_eq!(first["decision"], "refuse");
    assert_eq!(first["limit"]["spent_nanos"], 8_000_000_000_u64);
    assert!(day_limit_reached(&state));
    assert_eq!(
        state.with_budget_ledger(|ledger, _, _| ledger.events().len()),
        1
    );
    assert_eq!(state.budget_events_cursor(), 0);
    assert!(stored_events(&state).is_empty());

    assert_eq!(
        verdict(&state, request("second-refusal", 3), NOW + 1),
        first
    );
    assert!(state.flush_budget_mirror().unwrap());
    let rows = stored_events(&state);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.request_id, "first-refusal");
    assert_eq!(rows[0].1.at_ms, NOW);
    assert_eq!(rows[0].1.decision, "refuse");
    assert!(rows[0].1.card_id.is_none());
    assert_eq!(rows[0].1.spent_nanos, 8_000_000_000);
    assert_eq!(
        Some(rows[0].1.resets_at_ms),
        first["limit"]["resets_at_ms"].as_i64()
    );
    assert_eq!(state.budget_events_cursor(), rows[0].0);

    set_day_limit(&state, 12);
    assert!(!day_limit_reached(&state));
    drop(state);
    let state = leased_test_state(&directory);
    set_day_limit(&state, 12);
    state.reconcile_budget_at(NOW + 2, zone("UTC"));
    assert!(!day_limit_reached(&state));
    set_day_limit(&state, 10);
    assert!(day_limit_reached(&state));
    assert_eq!(verdict(&state, request("third-refusal", 3), NOW + 2), first);
    assert!(!state.flush_budget_mirror().unwrap());
    assert_eq!(stored_events(&state), rows);
    assert_eq!(state.budget_events_cursor(), rows[0].0);
}

#[test]
fn budget_limit_events_an_exact_cap_grant_reaches_the_limit_without_an_event() {
    let state = test_state();
    seed_eight_dollars(&state);
    set_day_limit(&state, 10);
    assert!(!day_limit_reached(&state));

    hold(&verdict(&state, request("exact-fit", 2), NOW));
    state.reconcile_budget_at(NOW + 1, zone("UTC"));
    assert!(day_limit_reached(&state));
    assert!(state.flush_budget_mirror().unwrap());
    assert!(stored_events(&state).is_empty());
    assert_eq!(state.budget_events_cursor(), 0);
}

#[test]
fn budget_limit_events_retry_replaces_an_unflushed_event_lost_in_a_crash() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    seed_eight_dollars(&state);
    set_day_limit(&state, 10);

    let params = request("run", 3);
    let first = verdict(&state, params.clone(), NOW);
    assert_eq!(first["decision"], "refuse");
    assert_eq!(
        state.with_budget_ledger(|ledger, _, _| ledger.events().len()),
        1
    );
    drop(state); // The verdict was acknowledged, but its event was not flushed.

    let state = leased_test_state(&directory);
    set_day_limit(&state, 10);
    state.reconcile_budget_at(NOW + 1, zone("UTC"));
    assert!(state.with_budget_ledger(|ledger, _, _| ledger.events().is_empty()));
    assert!(!day_limit_reached(&state));
    assert_eq!(state.budget_events_cursor(), 0);
    assert_eq!(verdict(&state, params, NOW + 1), first);
    assert!(day_limit_reached(&state));
    assert!(state.flush_budget_mirror().unwrap());
    let rows = stored_events(&state);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.at_ms, NOW + 1);
    assert_eq!(rows[0].1.request_id, "run");
    assert_eq!(state.budget_events_cursor(), rows[0].0);
}

#[test]
fn budget_limit_events_prune_only_rows_older_than_ninety_days() {
    let state = test_state();
    set_day_limit(&state, 1);
    let day_start = BudgetPeriods::at(NOW, zone("UTC").zone())
        .unwrap()
        .day
        .start_ms;
    for (id, when) in [("old", day_start - 1), ("on-the-boundary", day_start)] {
        state.reconcile_budget_at(when, zone("UTC"));
        assert_eq!(verdict(&state, request(id, 2), when)["decision"], "refuse");
    }
    assert!(state.flush_budget_mirror().unwrap());
    let before = stored_events(&state);
    assert_eq!(before.len(), 2);
    let last_cursor = before[1].0;

    const NINETY_DAYS: i64 = 90 * 86_400_000;
    state.reconcile_budget_inner(day_start + NINETY_DAYS, zone("UTC"), true);
    assert_eq!(
        state.with_budget_ledger(|ledger, _, _| ledger.events().len()),
        1
    );
    assert!(state.flush_budget_mirror().unwrap());
    assert_eq!(stored_events(&state), before[1..]);

    state.reconcile_budget_inner(day_start + NINETY_DAYS + 1, zone("UTC"), true);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert!(stored_events(&state).is_empty());
    assert!(state.with_budget_ledger(|ledger, _, _| ledger.events().is_empty()));
    assert_eq!(state.budget_events_cursor(), last_cursor);
}
