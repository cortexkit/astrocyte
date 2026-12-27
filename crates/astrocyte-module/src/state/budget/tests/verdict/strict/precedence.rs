use super::*;

#[test]
fn budget_strict_placement_denial_stands_after_a_late_bill_for_the_original() {
    let state = test_state();
    ask_at_limit(&state, OLD);
    let original = quote(100);
    let first = routing(&state, &original, OLD);
    assert!(state.flush_budget_mirror().unwrap());
    ask_at_limit(&state, NOW);
    let pending = routing(&state, &quote(2_000_000_000), NOW);
    assert_eq!(pending["decision"], "pending");
    let id = pending["card_id"].as_str().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        let mut card = ledger.cards()[id].clone();
        card.state = "denied".into();
        card.answered_at_ms = Some(NOW);
        ledger.stage_card(card, NOW);
    });
    assert!(state.flush_budget_mirror().unwrap());
    linked(&state, "delayed-original", "metered_api");
    for reload in [false, true] {
        if reload {
            state.reload_budget().unwrap();
        }
        ask_at_limit(&state, NOW + 1);
        assert_eq!(placed(&state).unwrap().hold_id(), hold(&first));
        for retry in [&original, &quote(2_000_000_001)] {
            let reply = routing(&state, retry, NOW + 2);
            assert_eq!(reply["decision"], "refuse");
            assert_eq!(reply["limit"]["scope"], "overall");
        }
        assert!(!state.flush_budget_mirror().unwrap());
    }
}

#[test]
fn budget_strict_placement_failed_pass_never_revives_an_expired_grant() {
    let state = test_state();
    ask_at_limit(&state, OLD);
    let proposal = quote(100);
    let first = routing(&state, &proposal, OLD);
    assert!(state.flush_budget_mirror().unwrap());
    let snapshot = placed(&state).unwrap();
    state.reconcile_budget_at(i64::MAX, zone("UTC"));
    assert!(state
        .0
        .budget
        .detail()
        .unwrap()
        .contains("reconciliation failed"));
    assert_eq!(routing(&state, &proposal, OLD + 1), first);
    assert_mismatch(&state, &quote(101), NOW);
    let blocked = routing(&state, &proposal, NOW);
    assert_eq!(blocked["decision"], "refuse");
    assert_eq!(blocked["limit"]["scope"], "overall");
    limits(&state, json!({}));
    assert_eq!(routing(&state, &proposal, NOW), json!({"decision":"allow"}));
    assert_eq!(placed(&state), Some(snapshot));
    assert!(!state.flush_budget_mirror().unwrap());
    ask_at_limit(&state, NOW);
    let next = routing(&state, &quote(101), NOW);
    assert_ne!(hold(&first), hold(&next));
}

#[test]
fn budget_strict_placement_uses_both_unmarked_quotes_after_a_clock_rollback() {
    let state = test_state();
    ask_at_limit(&state, OLD);
    let unmarked = |cost| {
        let mut proposal = quote(cost);
        proposal.as_object_mut().unwrap().remove("strict_placement");
        proposal
    };
    let grant = routing(&state, &unmarked(200), OLD);
    ask_at_limit(&state, NOW);
    let mut second = unmarked(2_000_000_000);
    second["credential_id"] = json!("b");
    let pending = routing(&state, &second, NOW);
    assert_eq!(pending["decision"], "pending");
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    let mut key_b = quote(100);
    key_b["credential_id"] = json!("b");
    // At the earlier time one quote covers the old hold, the other the new card.
    // Neither covers both. An ordinary lookup still recovers the old hold.
    assert_mismatch(&state, &quote(100), OLD + 1);
    assert_mismatch(&state, &key_b, OLD + 1);
    assert_eq!(routing(&state, &second, OLD + 1), grant);
    assert_eq!(
        routing(&state, &key_b, NOW + 1)["card_id"],
        pending["card_id"]
    );
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_strict_placement_release_does_not_cancel_the_replacement() {
    let state = test_state();
    ask_at_limit(&state, NOW);
    let first = routing(&state, &quote(100), NOW);
    let id = hold(&first);
    assert!(state.budget_release(id, NOW + 1));
    let second = quote(2_000_000_000);
    let pending = routing(&state, &second, NOW + 2);
    assert_eq!(pending["decision"], "pending");
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert!(state.budget_release(id, NOW + 3));
    let mut cleanup = request(ID, 0);
    cleanup["card"] = json!("never");
    assert_eq!(verdict(&state, cleanup, NOW + 4)["decision"], "refuse");
    assert_eq!(placed(&state).unwrap().hold_id(), id);
    assert_eq!(
        routing(&state, &second, NOW + 5)["card_id"],
        pending["card_id"]
    );
    assert!(!state.flush_budget_mirror().unwrap());
    linked(&state, "late", "metered_api");
    assert!(state
        .0
        .budget
        .published
        .read()
        .unwrap()
        .matched
        .known_link(ID));
}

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
