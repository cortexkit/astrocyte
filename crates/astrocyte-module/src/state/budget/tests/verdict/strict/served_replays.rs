use super::*;
use std::sync::Barrier;

#[derive(Debug, PartialEq)]
struct Saved {
    hold: Option<astrocyte_core::budget_holds::Hold>,
    cards: Vec<store::BudgetCard>,
    events: Vec<(i64, store::LimitEvent)>,
}

fn saved(state: &SharedState) -> Saved {
    state
        .with_conn(|conn| {
            let read = || -> rusqlite::Result<_> {
                Ok(Saved {
                    hold: store::load_holds(conn)?.by_request(ID).cloned(),
                    cards: store::load_cards(conn)?,
                    events: store::load_events(conn)?,
                })
            };
            read().map_err(|error| error.to_string())
        })
        .unwrap()
}

fn race(state: &SharedState, a: &Value, b: &Value, now: i64) -> (Value, Value) {
    let start = Barrier::new(2);
    std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            start.wait();
            routing(state, a, now)
        });
        start.wait();
        let second = routing(state, b, now);
        (first.join().unwrap(), second)
    })
}

#[test]
fn budget_limits_known_strict_replay_uses_current_limits_not_saved_terms() {
    let state = test_state();
    ask_at_limit(&state, NOW);
    state.confirm_limit_settings(true);
    let proposal = quote(10);
    let original = routing(&state, &proposal, NOW);
    assert!(original["hold_id"].is_string());
    assert!(state.flush_budget_mirror().unwrap());
    let rows = saved(&state);
    let ask = |p: &Value| {
        let format = crate::ops::VerdictFormat {
            limits_known: true,
            ..Default::default()
        };
        crate::ops::op_verdict(&state, p, "striatum", format, || NOW + 1).unwrap()
    };
    for (settings, word) in [
        (json!({"overall":{"day_usd":1}}), "set"),
        (json!({}), "none"),
    ] {
        limits(&state, settings);
        state.confirm_limit_settings(true);
        let mut reply = ask(&proposal);
        assert_eq!(
            reply.as_object_mut().unwrap().remove("limits"),
            Some(json!(word))
        );
        assert_eq!(reply, original);
        assert_eq!(ask(&quote(11)), json!({"decision":"placement_mismatch"}));
        assert!(!state.flush_budget_mirror().unwrap());
        assert_eq!(saved(&state), rows);
    }
}

#[test]
fn budget_strict_placement_serializes_racing_initial_placements() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    ask_at_limit(&state, NOW);
    let a = quote(10);
    let mut b = quote(20);
    b["credential_id"] = json!("b");
    let (a_reply, b_reply) = race(&state, &a, &b, NOW);
    let (winner, grant, loser, denied) = if a_reply["decision"] == "allow" {
        (&a, &a_reply, &b, &b_reply)
    } else {
        (&b, &b_reply, &a, &a_reply)
    };
    assert_eq!(*denied, json!({"decision":"placement_mismatch"}));
    assert_eq!(placed(&state).unwrap().hold_id(), hold(grant));
    assert!(state.flush_budget_mirror().unwrap());
    let rows = saved(&state);
    assert!(rows.cards.is_empty());
    assert!(rows.events.is_empty());
    drop(state);

    let state = leased_test_state(&directory);
    ask_at_limit(&state, NOW + 1);
    let mut equal_maximum = winner.clone();
    equal_maximum["max_cost_nanos"] = winner["est_cost_nanos"].clone();
    assert_eq!(
        race(&state, &equal_maximum, loser, NOW + 1),
        (grant.clone(), denied.clone())
    );
    assert!(!state.flush_budget_mirror().unwrap());
    assert_eq!(saved(&state), rows);
}

#[test]
fn budget_strict_placement_conflict_cannot_change_a_pending_or_approved_question() {
    let state = test_state();
    ask_at_limit(&state, NOW);
    let mut a = quote(1_100_000_000);
    a["max_cost_nanos"] = json!(1_200_000_000);
    let pending = routing(&state, &a, NOW);
    assert_eq!(pending["decision"], "pending");
    let id = pending["card_id"].as_str().unwrap().to_owned();
    let mut b = a.clone();
    b["credential_id"] = json!("b");
    let mismatch = json!({"decision":"placement_mismatch"});
    assert!(state.flush_budget_mirror().unwrap());
    let pending_rows = saved(&state);
    state.reload_budget().unwrap();
    assert_eq!(race(&state, &a, &b, NOW + 1), (pending, mismatch.clone()));
    assert!(!state.flush_budget_mirror().unwrap());
    assert_eq!(saved(&state), pending_rows);

    state.with_budget_ledger(|ledger, _, _| {
        let mut card = ledger.cards()[&id].clone();
        card.state = "approved".into();
        card.answered_at_ms = Some(NOW + 2);
        ledger.stage_card(card, NOW + 2);
    });
    assert!(state.flush_budget_mirror().unwrap());
    let approved_rows = saved(&state);
    state.reload_budget().unwrap();
    assert_mismatch(&state, &b, NOW + 3);
    assert!(!state.flush_budget_mirror().unwrap());
    assert_eq!(saved(&state), approved_rows);

    let mut covered = a;
    covered["est_cost_nanos"] = json!(1_099_999_999);
    covered["max_cost_nanos"] = json!(1_199_999_999);
    covered["decision_id"] = json!("another-decision");
    let (grant, refused) = race(&state, &covered, &b, NOW + 4);
    assert_eq!(refused, mismatch);
    let placed = placed(&state).unwrap();
    assert_eq!(placed.hold_id(), hold(&grant));
    assert_eq!(placed.original_estimate(ID), Some(1_200_000_000));
    assert_eq!(
        placed.placement_terms().unwrap().est_cost_nanos,
        Some(1_100_000_000)
    );
    assert!(state.flush_budget_mirror().unwrap());
    let claimed_rows = saved(&state);
    assert_eq!(claimed_rows.hold, Some(placed));
    assert_eq!(claimed_rows.cards.len(), 1);
    assert_eq!(claimed_rows.cards[0].state, "abandoned");
    state.reload_budget().unwrap();
    assert_eq!(race(&state, &covered, &b, NOW + 5), (grant, mismatch));
    assert!(!state.flush_budget_mirror().unwrap());
    assert_eq!(saved(&state), claimed_rows);
}

#[test]
fn budget_strict_placement_lapsed_legacy_terms_need_a_match_to_block_a_fresh_check() {
    for released in [false, true] {
        for matched in [false, true] {
            let state = test_state();
            ask_at_limit(&state, OLD);
            let mut original = quote(10);
            original.as_object_mut().unwrap().remove("strict_placement");
            let grant = routing(&state, &original, OLD);
            // Older placements had no attested placement terms to compare.
            state.with_budget_ledger(|ledger, _, _| {
                ledger.holds.set_terms(ID, Default::default());
                assert!(ledger.stage_hold(ID, OLD));
            });
            let now = if released {
                assert!(release(&state, hold(&grant), OLD + 1));
                OLD + 2
            } else {
                NOW
            };
            if matched {
                linked(&state, "legacy-paid", "metered_api");
            }
            assert!(state.flush_budget_mirror().unwrap());
            let before = saved(&state);
            state.reload_budget().unwrap();
            ask_at_limit(&state, now);
            let mut retry = quote(20);
            retry["credential_id"] = json!("b");
            if matched {
                for retry in [&quote(10), &retry] {
                    assert_mismatch(&state, retry, now);
                }
                assert!(!state.flush_budget_mirror().unwrap());
                assert_eq!(saved(&state), before);
            } else {
                let new = routing(&state, &retry, now);
                assert_ne!(hold(&grant), hold(&new));
                assert!(state.flush_budget_mirror().unwrap());
                state.reload_budget().unwrap();
                assert_eq!(routing(&state, &retry, now + 1), new);
                assert_eq!(saved(&state).hold.unwrap().original_estimate(ID), Some(20));
                assert!(!state.flush_budget_mirror().unwrap());
            }
        }
    }
}

fn saved_card(state: &SharedState, id: &str) -> store::BudgetCard {
    state.with_budget_ledger(|ledger, _, _| ledger.cards()[id].clone())
}

fn cleanup(state: &SharedState, now: i64) -> Value {
    let params = json!({"request_id":ID, "kind":"model", "est_cost_nanos":0, "card":"never"});
    crate::ops::budget_verdict_for_module_with_clock(state, &params, "broca", || now).unwrap()
}

#[tokio::test]
async fn budget_strict_placement_late_bill_leaves_the_replacement_question_in_charge() {
    for approved in [false, true] {
        for restart_before_bill in [false, true] {
            for zero_before_bill in [false, true] {
                check_late_bill(approved, restart_before_bill, zero_before_bill).await;
            }
        }
    }
}

#[tokio::test]
async fn budget_strict_placement_zero_lookup_can_claim_an_approved_replacement_before_the_bill() {
    let state = test_state();
    ask_at_limit(&state, NOW);
    let a = quote(100);
    let first = routing(&state, &a, NOW);
    assert!(release(&state, hold(&first), NOW + 1));
    let mut b = quote(2_000_000_000);
    b["credential_id"] = json!("b");
    let pending = routing(&state, &b, NOW + 2);
    assert_eq!(pending["decision"], "pending");
    let id = pending["card_id"].as_str().unwrap();
    cards::tests::approve_once(&state, id, NOW + 3).await;
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    let new = cleanup(&state, NOW + 4);
    assert_ne!(hold(&new), hold(&first));
    let replacement = placed(&state).unwrap();
    assert_eq!(replacement.original_estimate(ID), Some(2_000_000_000));
    assert_eq!(replacement.owner().credential_id.as_deref(), Some("b"));
    assert!(state.flush_budget_mirror().unwrap());
    let before = saved(&state);
    assert_eq!(before.cards.len(), 1);
    assert_eq!(before.cards[0].state, "abandoned");
    linked(&state, "after-approved-lookup", "metered_api");
    state.reload_budget().unwrap();
    assert_eq!(routing(&state, &b, NOW + 5), new);
    assert_mismatch(&state, &a, NOW + 5);
    assert_eq!(saved(&state), before);
    assert!(!state.flush_budget_mirror().unwrap());
}

async fn check_late_bill(approved: bool, restart_before_bill: bool, zero_before_bill: bool) {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    ask_at_limit(&state, NOW);
    let mut a = quote(100);
    a["agent_id"] = json!("original-owner");
    a["project_id"] = json!("original-project");
    let first = routing(&state, &a, NOW);
    let old_id = hold(&first);
    assert!(release(&state, old_id, NOW + 1));
    assert!(state.flush_budget_mirror().unwrap());
    let original = placed(&state).unwrap();

    let mut b = quote(2_000_000_000);
    b["credential_id"] = json!("b");
    b["agent_id"] = json!("replacement-owner");
    b["project_id"] = json!("replacement-project");
    b["max_cost_nanos"] = json!(2_100_000_000);
    let pending = routing(&state, &b, NOW + 2);
    assert_eq!(pending["decision"], "pending");
    let card_id = pending["card_id"].as_str().unwrap();
    assert!(state.flush_budget_mirror().unwrap());
    if zero_before_bill {
        let before = saved(&state);
        assert_eq!(cleanup(&state, NOW + 3)["decision"], "refuse");
        assert_eq!(placed(&state), Some(original.clone()));
        assert!(!state.flush_budget_mirror().unwrap());
        assert_eq!(saved(&state), before);
    }
    if approved {
        cards::tests::approve_once(&state, card_id, NOW + 4).await;
        assert!(state.flush_budget_mirror().unwrap());
        assert_eq!(saved_card(&state, card_id).state, "approved");
    }
    let before_bill = saved(&state);
    if restart_before_bill {
        state.reload_budget().unwrap();
        assert!(release(&state, old_id, NOW + 5));
        assert!(!state.flush_budget_mirror().unwrap());
        assert_eq!(saved(&state), before_bill);
    }

    let event = linked_with_measurements(
        &state,
        "late-original",
        "metered_api",
        json!([
            {"role":"input", "unit":"token", "kind":"billed", "source":"fixture",
             "quantity_units":1, "quantity_exponent":0}
        ]),
    );
    price_amount(&state, &event, 7);
    for reload in [false, true] {
        if reload {
            state.reload_budget().unwrap();
            assert!(release(&state, old_id, NOW + 6));
        }
        state.reconcile_budget_at(NOW + 7, zone("UTC"));
        let totals = state.budget_totals().unwrap();
        assert_eq!(totals.scopes[&Scope::Overall].day_nanos, 7);
        assert_eq!(totals.scopes[&Scope::SignIn("a".into())].day_nanos, 7);
        assert!(!totals.scopes.contains_key(&Scope::SignIn("b".into())));
        assert_mismatch(&state, &a, NOW + 7);
        if !approved {
            assert_eq!(routing(&state, &b, NOW + 7), pending);
        }
        assert_eq!(placed(&state), Some(original.clone()));
        assert_eq!(saved_card(&state, card_id), before_bill.cards[0]);
        assert!(!state.flush_budget_mirror().unwrap());
        assert_eq!(saved(&state), before_bill);
    }
    assert_original_link(&state, original.incarnation());

    if approved {
        let mut covered = b;
        covered["max_cost_nanos"] = json!(2_099_999_999);
        let reply = if zero_before_bill {
            cleanup(&state, NOW + 8)
        } else {
            routing(&state, &covered, NOW + 8)
        };
        assert_ne!(hold(&reply), old_id);
        let replacement = placed(&state).unwrap();
        assert_eq!(replacement.original_estimate(ID), Some(2_100_000_000));
        assert_eq!(
            replacement.placement_terms().unwrap().est_cost_nanos,
            Some(2_000_000_000)
        );
        assert_eq!(replacement.owner().credential_id.as_deref(), Some("b"));
        assert_eq!(saved_card(&state, card_id).state, "abandoned");
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        assert_eq!(routing(&state, &covered, NOW + 9), reply);
        assert_eq!(placed(&state), Some(replacement));
    } else {
        cards::tests::withdraw_pending(&state, ID, card_id, "striatum", NOW + 8).await;
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        assert!(state.with_budget_ledger(|ledger, _, _| ledger.active_card(ID).is_none()));
        let replay = routing(&state, &a, NOW + 9);
        assert_eq!(hold(&replay), old_id);
        assert_eq!(replay["hold_expires_at_ms"], original.deadline_ms());
        assert_mismatch(&state, &b, NOW + 9);
        assert_eq!(placed(&state), Some(original.clone()));
    }
    assert_original_link(&state, original.incarnation());
    let final_rows = saved(&state);
    assert_eq!(final_rows.cards.len(), 1);
    assert_eq!(final_rows.cards[0].state, "abandoned");
    assert_eq!(final_rows.events, before_bill.events);
    assert!(!state.flush_budget_mirror().unwrap());
}

fn assert_original_link(state: &SharedState, incarnation: i64) {
    state.with_conn(|conn| {
        let row: (String, String, String, i64) = conn.query_row(
            "SELECT agent_id,project_id,credential_id,incarnation FROM budget_event_link WHERE request_id=?1",
            [ID],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        ).unwrap();
        assert_eq!(row, ("original-owner".into(), "original-project".into(), "a".into(), incarnation));
        Ok(())
    }).unwrap();
}

#[test]
fn budget_strict_placement_keeps_legacy_release_replies_and_card_states() {
    for (released, reload) in [(true, false), (true, true), (false, false), (false, true)] {
        for approved in [false, true] {
            let state = test_state();
            ask_at_limit(&state, OLD);
            let legacy = |amount, credential| {
                let mut params = quote(amount);
                params["credential_id"] = json!(credential);
                params.as_object_mut().unwrap().remove("strict_placement");
                params
            };
            let first = routing(&state, &legacy(100, "a"), OLD);
            let old_id = hold(&first);
            if released {
                assert!(release(&state, old_id, OLD + 1));
            }
            assert!(state.flush_budget_mirror().unwrap());

            ask_at_limit(&state, NOW);
            let pending = routing(&state, &legacy(2_000_000_000, "b"), NOW);
            assert_eq!(pending["decision"], "pending");
            let id = pending["card_id"].as_str().unwrap();
            if approved {
                state.with_budget_ledger(|ledger, _, _| {
                    let mut card = ledger.cards()[id].clone();
                    card.state = "approved".into();
                    card.answered_at_ms = Some(NOW);
                    ledger.stage_card(card, NOW);
                });
            }
            assert!(state.flush_budget_mirror().unwrap());
            let before = saved(&state);
            if reload {
                state.reload_budget().unwrap();
            }
            let represented = !released || reload;
            assert_eq!(release(&state, old_id, NOW + 1), represented);
            assert_eq!(
                state.flush_budget_mirror().unwrap(),
                represented && !approved
            );
            state.reload_budget().unwrap();

            let after = saved(&state);
            assert_eq!(before.hold, after.hold);
            assert_eq!(before.events, after.events);
            assert_eq!(after.cards.len(), 1);
            let mut expected = before.cards[0].clone();
            if represented && !approved {
                expected.state = "abandoned".into();
            }
            assert_eq!(after.cards[0], expected);
            assert_eq!(saved_card(&state, id), expected);
            assert!(!state.flush_budget_mirror().unwrap());
        }
    }
}

#[test]
fn budget_strict_placement_rejects_a_legacy_card_without_original_kind() {
    for approved in [false, true] {
        let state = test_state();
        ask_at_limit(&state, NOW);
        let strict = quote(2_000_000_000);
        let mut legacy = strict.clone();
        legacy.as_object_mut().unwrap().remove("strict_placement");
        let pending = routing(&state, &legacy, NOW);
        assert_eq!(pending["decision"], "pending");
        let id = pending["card_id"].as_str().unwrap();
        state.with_budget_ledger(|ledger, _, _| {
            let mut card = ledger.cards()[id].clone();
            assert!(card
                .original_placement_terms()
                .unwrap()
                .placement
                .as_ref()
                .is_some());
            card.proof = Default::default();
            assert!(card.original_placement_terms().is_none());
            if approved {
                card.state = "approved".into();
                card.answered_at_ms = Some(NOW);
            }
            ledger.stage_card(card, NOW);
        });
        assert!(state.flush_budget_mirror().unwrap());
        let before = saved(&state);
        for reload in [false, true] {
            if reload {
                state.reload_budget().unwrap();
            }
            assert_mismatch(&state, &strict, NOW + 1);
            assert!(placed(&state).is_none());
            assert_eq!(saved_card(&state, id), before.cards[0]);
            assert!(!state.flush_budget_mirror().unwrap());
            assert_eq!(saved(&state), before);
        }
        let ordinary = routing(&state, &legacy, NOW + 2);
        if approved {
            assert_eq!(placed(&state).unwrap().hold_id(), hold(&ordinary));
        } else {
            assert_eq!(ordinary, pending);
        }
    }
}

#[test]
fn budget_strict_placement_matches_a_late_bill_after_a_whole_run_replacement_expires() {
    let state = test_state();
    let mut a = quote(100);
    a["est_covers"] = json!("run");
    ask_at_limit(&state, OLD);
    let original = routing(&state, &a, OLD);
    assert!(release(&state, hold(&original), OLD + 1));
    let mut b = quote(150);
    b["est_covers"] = json!("run");
    b["credential_id"] = json!("b");
    let replacement = routing(&state, &b, OLD + 2);
    assert_ne!(hold(&original), hold(&replacement));
    assert!(state.flush_budget_mirror().unwrap());
    let before = saved(&state);
    assert!(!before.hold.as_ref().unwrap().is_open(NOW));
    state.reconcile_budget_at(NOW, zone("UTC"));
    linked(&state, "late-whole-run", "metered_api");
    for reload in [false, true] {
        if reload {
            state.reload_budget().unwrap();
        }
        assert_eq!(routing(&state, &b, NOW), replacement);
        assert_mismatch(&state, &a, NOW);
        assert!(!state.flush_budget_mirror().unwrap());
        assert_eq!(saved(&state), before);
    }
}

#[test]
fn budget_strict_placement_does_not_replay_a_search_placement_as_model() {
    let state = test_state();
    ask_at_limit(&state, NOW);
    let search = json!({"request_id":ID,"kind":"search","credential_id":"a","est_cost_nanos":100});
    let original = routing(&state, &search, NOW);
    assert!(original["hold_id"].is_string());
    assert!(state.flush_budget_mirror().unwrap());
    let before = saved(&state);
    state.reload_budget().unwrap();
    assert_mismatch(&state, &quote(100), NOW + 1);
    assert_eq!(routing(&state, &search, NOW + 1), original);
    assert!(!state.flush_budget_mirror().unwrap());
    assert_eq!(saved(&state), before);
}

#[test]
fn budget_strict_placement_leaves_a_pruned_media_bill_without_a_reservation() {
    let state = test_state();
    ask_at_limit(&state, OLD);
    limits(
        &state,
        json!({"media":[{
            "id":"video", "scope":{"overall":true}, "kind":"video",
            "mode":{"period":"day", "limit":1}
        }]}),
    );
    let media = json!({"request_id":ID, "kind":"media", "agent_id":"agent",
        "est_cost_nanos":0, "media":{"kind":"video", "use":"alfonso",
        "provider":"example-provider", "model":"example-model", "output":"one video"}});
    assert!(verdict(&state, media, OLD)["hold_id"].is_string());
    assert!(state.flush_budget_mirror().unwrap());
    let event = linked_with_measurements(
        &state,
        "old-media",
        "metered_api",
        json!([
            {"role":"input", "unit":"token", "kind":"billed", "source":"fixture",
             "quantity_units":1, "quantity_exponent":0}
        ]),
    );
    price_amount(&state, &event, 3_000_000_000);
    state.with_budget_ledger(|ledger, _, _| ledger.stage_prune(vec![ID.into()], 0, 0));
    assert!(state.flush_budget_mirror().unwrap());
    limits(&state, json!({"overall":{"day_usd":5},"at_limit":"card"}));
    let before = saved(&state);
    assert!(before.hold.is_none());
    assert!(before.cards.is_empty());
    for reload in [false, true] {
        if reload {
            state.reload_budget().unwrap();
        }
        state.reconcile_budget_at(NOW, zone("UTC"));
        let totals = state.budget_totals().unwrap();
        assert_eq!(totals.scopes[&Scope::Overall].day_nanos, 3_000_000_000);
        assert!(totals.reservations.is_empty());
        assert_mismatch(&state, &quote(2_000_000_000), NOW);
        assert!(placed(&state).is_none());
        assert!(!state.flush_budget_mirror().unwrap());
        assert_eq!(saved(&state), before);
    }
}

#[test]
fn budget_strict_placement_preserves_free_units_and_compares_the_original_ceiling() {
    let state = test_state();
    ask_at_limit(&state, NOW);
    state.replace_vault_answers(BTreeMap::from([(
        "a".into(),
        crate::state::budget::tests::allowances::answer("1", "usd", "tavily", NOW),
    )]));
    // A previous bill gives admission a price for converting the quote into
    // free units. The public balance reports usage, not reservations.
    crate::state::budget::tests::allowances::seed_call(&state, "a", NOW - 1, 1, 100_000_000);
    state.reconcile_budget_at(NOW, zone("UTC"));
    let held = |now| {
        state.with_budget_ledger(|ledger, totals, _| {
            ledger.holds.allowance_held(
                "a",
                "usd",
                totals.unwrap().periods.month.start_ms,
                &Default::default(),
                now,
            )
        })
    };
    let allowance = |now| {
        dispatch_with_clock(
            &state,
            crate::ops::OP_ALLOWANCE_LEFT,
            json!({"credentials":["a"]}),
            || now,
        )
        .unwrap()
    };
    let before_grant = allowance(NOW);
    assert_eq!(before_grant["keys"][0]["left"], "0.9");
    assert_eq!(held(NOW), 0);
    let mut original = quote(10);
    original["max_cost_nanos"] = json!(20);
    let grant = routing(&state, &original, NOW);
    assert!(grant["hold_id"].is_string());
    assert!(state.flush_budget_mirror().unwrap());
    let before = saved(&state);
    let reserved = held(NOW);
    assert_eq!(reserved, 20);
    for reload in [false, true] {
        if reload {
            state.reload_budget().unwrap();
        }
        let mut too_high = original.clone();
        too_high["max_cost_nanos"] = json!(21);
        assert_mismatch(&state, &too_high, NOW + 1);
        let mut covered = original.clone();
        covered["est_cost_nanos"] = json!(9);
        covered["max_cost_nanos"] = json!(19);
        assert_eq!(routing(&state, &covered, NOW + 1), grant);
        assert_eq!(allowance(NOW + 1), before_grant);
        assert_eq!(held(NOW + 1), reserved);
        assert!(!state.flush_budget_mirror().unwrap());
        assert_eq!(saved(&state), before);
    }
}

#[test]
fn budget_strict_placement_failed_first_or_later_pass_cannot_revive_a_lapsed_hold() {
    for (released, late_failure) in [(false, false), (false, true), (true, false), (true, true)] {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        ask_at_limit(&state, OLD);
        let proposal = quote(100);
        let grant = routing(&state, &proposal, OLD);
        if released {
            assert!(release(&state, hold(&grant), OLD + 1));
        }
        assert!(state.flush_budget_mirror().unwrap());
        let before = saved(&state);
        drop(state);

        let state = leased_test_state(&directory);
        limits(
            &state,
            json!({"sign_in":{"a":{"day_usd":1}}, "at_limit":"card"}),
        );
        state.replace_vault_answers(BTreeMap::from([(
            "a".into(),
            crate::state::budget::tests::allowances::answer("1", "usd", "anthropic", NOW),
        )]));
        if late_failure {
            state.reconcile_budget_at(NOW, zone("UTC"));
        }
        state.reconcile_budget_at(i64::MAX, zone("UTC"));
        assert!(state
            .0
            .budget
            .detail()
            .unwrap()
            .contains("reconciliation failed"));
        let mut changed = proposal.clone();
        changed["credential_id"] = json!("b");
        assert_mismatch(&state, &changed, NOW);
        let blocked = routing(&state, &proposal, NOW);
        assert_eq!(blocked["decision"], "refuse");
        assert_eq!(blocked["limit"]["scope"], "sign_in");
        assert_eq!(blocked["limit"]["id"], "a");
        assert!(blocked.get("hold_id").is_none());
        assert_unsettled(&state, &proposal, "striatum", NOW);
        assert_eq!(
            waiting_reader(&state, &changed, "striatum", NOW),
            json!({"decision":"placement_mismatch"})
        );
        assert_eq!(saved(&state), before);
        limits(&state, json!({}));
        let allowance = || {
            dispatch_with_clock(
                &state,
                crate::ops::OP_ALLOWANCE_LEFT,
                json!({"credentials":["a"]}),
                || NOW,
            )
            .unwrap()
        };
        let before_allowance = allowance();
        assert_eq!(routing(&state, &proposal, NOW), json!({"decision":"allow"}));
        assert_eq!(allowance(), before_allowance);
        assert_eq!(placed(&state), before.hold);
        assert!(!state.flush_budget_mirror().unwrap());
        assert_eq!(saved(&state), before);
    }
}
