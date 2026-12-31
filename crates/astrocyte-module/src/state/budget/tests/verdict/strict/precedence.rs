use super::*;

#[test]
fn budget_strict_placement_denial_stands_after_a_late_bill_for_the_original() {
    for refusal in ["denied", "timed_out"] {
        check_late_bill_beside_refusal(refusal);
    }
}

fn check_late_bill_beside_refusal(refusal: &str) {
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
        card.state = refusal.into();
        card.answered_at_ms = Some(NOW);
        ledger.stage_card(card, NOW);
    });
    assert!(state.flush_budget_mirror().unwrap());
    state.reconcile_budget_at(i64::MAX, zone("UTC"));
    for retry in [&original, &quote(2_000_000_001)] {
        let reply = routing(&state, retry, NOW + 1);
        assert_eq!(reply["decision"], "refuse");
        assert_eq!(waiting_reader(&state, retry, "striatum", NOW + 1), reply);
        assert_eq!(reply["limit"]["scope"], "overall");
        let expected = (refusal == "denied").then(|| json!("declined"));
        assert_eq!(reply["limit"].get("reason"), expected.as_ref());
    }
    assert!(!state.flush_budget_mirror().unwrap());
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

    limits(&state, json!({"overall":{"day_usd":3}, "at_limit":"card"}));
    if refusal == "timed_out" {
        assert_eq!(routing(&state, &original, NOW + 3)["decision"], "refuse");
        assert_eq!(routing(&state, &quote(101), NOW + 3)["decision"], "refuse");
    } else {
        assert_eq!(routing(&state, &original, NOW + 3), first);
        assert_mismatch(&state, &quote(101), NOW + 3);
    }
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_unsettled_strict_retry_cannot_override_the_fleet_stop_rule() {
    let state = test_state();
    ask_at_limit(&state, OLD);
    let q = quote(100);
    hold(&routing(&state, &q, OLD));
    let before = placed(&state);
    limits(
        &state,
        json!({"overall":{"day_usd":1},"when_unreachable":"stop"}),
    );
    state.reconcile_budget_at(i64::MAX, zone("UTC"));
    let reply = waiting_reader(&state, &q, "striatum", NOW);
    assert_eq!(reply["decision"], "refuse");
    assert_eq!(reply["limit"]["reason"], "totals_unsynced");
    let legacy = routing(&state, &q, NOW);
    assert_eq!(legacy["decision"], "refuse");
    assert!(legacy["limit"].get("reason").is_none());
    assert_eq!(placed(&state), before);
}

#[test]
fn budget_strict_placement_failed_pass_never_revives_an_expired_grant() {
    let state = test_state();
    ask_at_limit(&state, OLD);
    let proposal = quote(100);
    let first = routing(&state, &proposal, OLD);
    assert!(state.flush_budget_mirror().unwrap());
    let snapshot = placed(&state).unwrap();
    state.replace_vault_answers(BTreeMap::from([(
        "a".into(),
        crate::state::budget::tests::allowances::answer("1", "usd", "anthropic", OLD),
    )]));
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert!(state
        .0
        .budget
        .published
        .read()
        .unwrap()
        .allowances
        .keys
        .contains_key("a"));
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
fn budget_strict_placement_media_card_and_hold_override_placement_refusals() {
    for grant_media in [false, true] {
        let state = test_state();
        ask_at_limit(&state, NOW);
        if grant_media {
            limits(
                &state,
                json!({"media":[{
                    "id":"video", "scope":{"overall":true}, "kind":"video",
                    "mode":{"period":"day", "limit":1}
                }]}),
            );
        }
        let media = json!({"request_id":ID, "kind":"media", "agent_id":"agent",
            "est_cost_nanos":100, "media":{"kind":"video", "use":"alfonso",
            "provider":"example-provider", "model":"example-model", "output":"one video"}});
        let result = verdict(&state, media, NOW);
        let card = if grant_media {
            assert_eq!(placed(&state).unwrap().hold_id(), hold(&result));
            None
        } else {
            assert_eq!(result["decision"], "ask");
            let id = result["card_id"].as_str().unwrap();
            Some(state.with_budget_ledger(|ledger, _, _| {
                let mut card = ledger.cards()[id].clone();
                card.state = "timed_out".into();
                card.answered_at_ms = Some(NOW);
                ledger.stage_card(card.clone(), NOW);
                card
            }))
        };
        let original = placed(&state);
        assert!(state.flush_budget_mirror().unwrap());
        for restart in [false, true] {
            if restart {
                state.reload_budget().unwrap();
            }
            assert_mismatch(&state, &quote(100), NOW + 1);
            assert_eq!(placed(&state), original);
            state.with_budget_ledger(|ledger, _, _| {
                assert_eq!(ledger.active_card(ID), card.as_ref());
            });
            assert!(!state.flush_budget_mirror().unwrap());
        }
    }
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

    assert_eq!(approve(&state, &second, NOW + 2), pending["card_id"]);
    state.reload_budget().unwrap();
    assert_mismatch(&state, &key_b, OLD + 1);
    assert_eq!(routing(&state, &second, OLD + 1), grant);
    assert!(!state.flush_budget_mirror().unwrap());

    ask_at_limit(&state, NOW + 2);
    let replaced = routing(&state, &key_b, NOW + 3);
    assert_ne!(hold(&replaced), hold(&grant));
    assert_eq!(
        placed(&state).unwrap().original_estimate(ID),
        Some(2_000_000_000)
    );
}

#[test]
fn budget_strict_placement_refile_marks_the_replacement_question() {
    let state = test_state();
    ask_at_limit(&state, OLD);
    let original = routing(&state, &quote(100), OLD);
    ask_at_limit(&state, NOW);
    let mut second = quote(2_000_000_000);
    second["credential_id"] = json!("b");
    let mut unmarked = second.clone();
    unmarked.as_object_mut().unwrap().remove("strict_placement");
    let old_card = approve(&state, &unmarked, NOW);

    limits(
        &state,
        json!({"overall":{"day_usd":1}, "sign_in":{"b":{"day_usd":1}}, "at_limit":"card"}),
    );
    // The cheaper retry is covered. Its estimate must not replace the
    // approved quote, or the original would no longer replay after restart.
    let mut cheaper = second.clone();
    cheaper["est_cost_nanos"] = json!(500_000_000);
    let replacement = routing(&state, &cheaper, NOW + 1);
    assert_eq!(replacement["decision"], "pending");
    assert_eq!(replacement["limit"]["scope"], "sign_in");
    assert_ne!(replacement["card_id"], old_card);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();

    // The strict refile, not the older hold, decides even if the clock rolls back.
    let mut higher = second.clone();
    higher["est_cost_nanos"] = json!(2_000_000_001_u64);
    assert_mismatch(&state, &higher, OLD + 1);
    let replay = routing(&state, &second, OLD + 1);
    assert_eq!(replay["decision"], "pending");
    assert_eq!(replay["card_id"], replacement["card_id"]);
    assert_eq!(placed(&state).unwrap().hold_id(), hold(&original));
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_strict_placement_release_does_not_cancel_the_replacement() {
    let state = test_state();
    ask_at_limit(&state, NOW);
    let first = routing(&state, &quote(100), NOW);
    let id = hold(&first);
    assert!(release(&state, id, NOW + 1));
    let second = quote(2_000_000_000);
    let pending = routing(&state, &second, NOW + 2);
    assert_eq!(pending["decision"], "pending");
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert!(release(&state, id, NOW + 3));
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

#[test]
fn budget_strict_placement_reopening_old_hold_leaves_unmarked_question_untouched() {
    let state = test_state();
    ask_at_limit(&state, NOW);
    let unmarked = |cost| {
        let mut proposal = quote(cost);
        proposal.as_object_mut().unwrap().remove("strict_placement");
        proposal
    };
    let original = routing(&state, &unmarked(100), NOW);
    let id = hold(&original);
    assert!(release(&state, id, NOW + 1));
    assert!(state.flush_budget_mirror().unwrap());
    let mut second = unmarked(2_000_000_000);
    second["credential_id"] = json!("b");
    let card_id = approve(&state, &second, NOW + 2);
    state.reload_budget().unwrap();
    let card = state.with_budget_ledger(|ledger, _, _| ledger.cards()[&card_id].clone());
    let reopened = verdict(&state, extension("reopen", 0, id), NOW + 3);
    assert_eq!(hold(&reopened), id);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.active_card(ID), Some(&card));
    });
    let mut strict = second.clone();
    strict["strict_placement"] = json!(true);
    assert_mismatch(&state, &strict, NOW + 4);
    assert_eq!(routing(&state, &second, NOW + 4), reopened);
    assert!(!state.flush_budget_mirror().unwrap());
}
