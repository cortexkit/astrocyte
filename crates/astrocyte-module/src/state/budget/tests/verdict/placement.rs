use super::*;

#[test]
fn budget_placement_same_hold_id_replaces_owner_time_and_old_increments_on_disk() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":20}}));
    state.reconcile_budget_at(NOW, zone("UTC"));

    let mut initial = extension("placement", 7, "same-hold");
    initial["agent_id"] = json!("old-agent");
    assert_eq!(hold(&verdict(&state, initial, NOW)), "same-hold");
    let first = state.with_budget_ledger(|ledger, _, _| {
        ledger.holds.by_request("placement").unwrap().placement_id()
    });
    let extended = verdict(&state, extension("old-step", 1, "same-hold"), NOW + 1);
    assert_eq!(hold(&extended), "same-hold");
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(
            ledger
                .holds
                .by_increment("old-step")
                .unwrap()
                .placement_id(),
            first
        );
    });
    assert!(state.flush_budget_mirror().unwrap());

    let later = NOW + 1 + HOLD_TIME;
    assert_eq!(
        hold(&verdict(
            &state,
            extension("placement", 3, "same-hold"),
            later
        )),
        "same-hold"
    );
    let replacement = state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger.holds.by_request("placement").unwrap();
        assert!(hold.incarnation() > first.incarnation);
        assert_eq!(hold.owner().agent_id, None);
        assert_eq!(hold.placed_at_ms(), later);
        assert!(ledger.holds.by_increment("old-step").is_none());
        hold.clone()
    });
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.holds.by_request("placement"), Some(&replacement));
        assert!(ledger.holds.by_increment("old-step").is_none());
        assert_eq!(
            ledger.holds.highest_incarnation(),
            replacement.incarnation()
        );
    });
}
