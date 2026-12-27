use super::*;

#[tokio::test]
async fn run_card_claim_checks_afresh_after_the_named_limit_or_period_changes() {
    for next_day in [false, true] {
        let state = test_state();
        ready(&state, 5);
        let mut ask = step("step", 6 * ONE_DOLLAR, None);
        let id = approve(&state, &approve_again(&state, &ask, AT), ALLOW_RUN, None).await;
        reload_at(&state, AT + 3);
        let now = if next_day {
            FIRST_OF_MONTH + 86_400_000
        } else {
            AT + 3
        };
        if next_day {
            state.reconcile_budget_at(
                now,
                crate::state::budget::BudgetTimezone::Local("UTC".parse().unwrap()),
            );
        } else {
            limits(&state, 6, 100);
        }
        ask["card"] = json!("never");
        let checked = approve_again(&state, &ask, now);
        assert_eq!(
            checked["decision"],
            if next_day { "refuse" } else { "allow" }
        );
        assert_eq!(holds(&state, "step").is_none(), next_day);
        reload_at(&state, now + 1);
        assert_eq!(saved(&state, &id).state, "abandoned");
        assert!(saved(&state, &id).first_use().is_none());
    }
}

#[tokio::test]
async fn run_card_claim_rechecks_the_once_ceiling_even_for_a_bare_lookup() {
    let state = test_state();
    ready(&state, 5);
    let original = step("step", 11 * ONE_DOLLAR, None);
    let pending = approve_again(&state, &original, AT);
    let id = pending_id(&pending);
    let paid = approve_again(&state, &request("other", 1, None), AT);
    assert_eq!(paid["decision"], "allow");
    assert_eq!(pending_id(&approve_again(&state, &original, AT)), id);
    let id = approve(&state, &pending, ALLOW, None).await;
    let lookup = json!({"kind":"model", "request_id":"step", "est_cost_nanos":0, "card":"never"});
    let refusal = approve_again(&state, &lookup, AT + 3);
    assert_eq!(refusal["decision"], "refuse");
    assert!(holds(&state, "step").is_none());
    reload_at(&state, AT + 4);
    assert_eq!(saved(&state, &id).state, "abandoned");
    assert_eq!(saved(&state, &id).estimated_nanos, 11_000_000_000);
    assert_ne!(pending_id(&approve_again(&state, &original, AT + 4)), id);
}

#[tokio::test]
async fn run_card_claim_losing_a_participant_can_allow_only_under_the_ordinary_limit() {
    let state = test_state();
    ready(&state, 5);
    let prior = approve_again(&state, &step("prior", 3 * ONE_DOLLAR, None), AT);
    assert_eq!(prior["decision"], "allow");
    let mut ask = step("step", 3 * ONE_DOLLAR, None);
    let id = approve(&state, &approve_again(&state, &ask, AT), ALLOW_RUN, None).await;
    let now = AT + FORTY_MINUTES;
    let placed = admit(&state, &request("prior", 1, None), "striatum", now);
    assert_ne!(prior["hold_id"], placed["hold_id"]);
    reload_at(&state, now + 1);
    ask["card"] = json!("never");
    assert_eq!(approve_again(&state, &ask, now + 1)["decision"], "allow");
    assert_eq!(
        holds(&state, "step").unwrap().original_estimate("step"),
        Some(3 * ONE_DOLLAR)
    );
    reload_at(&state, now + 2);
    assert_eq!(saved(&state, &id).state, "abandoned");
    assert!(saved(&state, &id).first_use().is_none());
}

#[test]
fn run_card_claim_run_bound_recheck_uses_committed_match_state_not_kept_reservations() {
    use astrocyte_core::budget_holds::MatchedSpend;

    let state = test_state();
    ready(&state, 5);
    let before = approve_again(&state, &step("placement", ONE_DOLLAR, None), AT);
    assert!(state.budget_release(before["hold_id"].as_str().unwrap(), AT + 1));
    reload_at(&state, AT + 2);
    // The correction of the last metered link has settled, but the latest
    // pass still supplies the old amount for ordinary reservation accounting.
    state
        .0
        .budget
        .published
        .write()
        .unwrap()
        .matched
        .replace_amounts(
            [(
                "placement".into(),
                MatchedSpend {
                    priced_nanos: 1,
                    ..MatchedSpend::default()
                },
            )]
            .into(),
        );
    let mut next = step("placement", ONE_DOLLAR + 1, None);
    next["run_id"] = json!("changed-run");
    next["credential_id"] = json!("K2");
    let after = approve_again(&state, &next, AT + 2);
    assert_eq!(after["decision"], "allow");
    assert_ne!(after["hold_id"], before["hold_id"]);
    reload_at(&state, AT + 3);
    let placed = holds(&state, "placement").unwrap();
    assert_eq!(placed.original_estimate("placement"), Some(ONE_DOLLAR + 1));
    assert_eq!(placed.increment_credential("placement"), Some("K2"));
    assert_eq!(
        placed
            .placement_terms()
            .unwrap()
            .run_binding
            .as_ref()
            .unwrap()
            .run
            .run_id,
        "changed-run"
    );
}
