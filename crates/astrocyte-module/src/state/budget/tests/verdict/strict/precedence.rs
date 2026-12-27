use super::*;

#[test]
fn budget_strict_placement_refused_extension_always_mismatches() {
    for refusal in ["denied", "timed_out"] {
        let state = test_state();
        ask_at_limit(&state, NOW);
        let original = routing(&state, &quote(100), NOW);
        let pending = verdict(&state, extension("step", 2, hold(&original)), NOW + 1);
        assert_eq!(pending["decision"], "pending");
        let card_id = pending["card_id"].as_str().unwrap();
        let snapshot = state.with_budget_ledger(|ledger, _, _| {
            let mut card = ledger.cards()[card_id].clone();
            card.state = refusal.into();
            card.answered_at_ms = Some(NOW + 1);
            ledger.stage_card(card.clone(), NOW + 1);
            card
        });
        let original_hold = placed(&state);
        assert!(state.flush_budget_mirror().unwrap());
        for restart in [false, true] {
            if restart {
                state.reload_budget().unwrap();
            }
            let mut retry = quote(1);
            retry["request_id"] = json!("step");
            assert_mismatch(&state, &retry, NOW + 2);
            assert_eq!(placed(&state), original_hold);
            state.with_budget_ledger(|ledger, _, _| {
                assert_eq!(ledger.cards()[card_id], snapshot);
                assert!(ledger.holds.by_increment("step").is_none());
            });
            assert!(!state.flush_budget_mirror().unwrap());
        }
    }
}

#[test]
fn budget_strict_placement_reopening_old_hold_abandons_superseding_question() {
    for answer in ["pending", "approved", "denied", "timed_out"] {
        let state = test_state();
        ask_at_limit(&state, OLD);
        let original = routing(&state, &quote(100), OLD);
        let b = quote(2_000_000_000);
        ask_at_limit(&state, NOW);
        let pending = routing(&state, &b, NOW);
        let card_id = pending["card_id"].as_str().unwrap();
        state.with_budget_ledger(|ledger, _, _| {
            let mut card = ledger.cards()[card_id].clone();
            card.state = answer.into();
            card.answered_at_ms = (answer != "pending").then_some(NOW);
            ledger.stage_card(card, NOW);
        });
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        if matches!(answer, "pending" | "approved") {
            // After a clock rollback the old hold looks open, but the replacement
            // question still decides this request ID.
            assert_mismatch(&state, &quote(2_000_000_001), OLD + 1);
        } else {
            let result = routing(&state, &quote(2_000_000_001), NOW + 1);
            assert_eq!(result["decision"], "refuse");
        }
        assert!(!state.flush_budget_mirror().unwrap());
        let reopened = verdict(&state, extension("step", 0, hold(&original)), NOW + 2);
        assert_eq!(hold(&reopened), hold(&original));
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        state.with_budget_ledger(|ledger, _, _| {
            assert_eq!(ledger.cards()[card_id].state, "abandoned")
        });
        assert_mismatch(&state, &b, NOW + 3);
        assert_eq!(routing(&state, &quote(100), NOW + 3), reopened);
        assert!(!state.flush_budget_mirror().unwrap());
    }
}
