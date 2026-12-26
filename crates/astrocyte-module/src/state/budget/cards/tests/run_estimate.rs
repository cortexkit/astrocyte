use super::*;

fn served(state: &SharedState, params: &Value, now: i64) -> Value {
    let reply = crate::ops::budget_verdict_for_module_with_clock(state, params, "routing", || now);
    let subc_client_rs::HandlerOutcome::Response(body) =
        crate::route_reply::from_dispatch(OP_VERDICT, reply)
    else {
        panic!("expected a serialized verdict for {params}");
    };
    cortexkit_role_budget::decode_verdict_reply_with_approval(&body).unwrap();
    serde_json::from_slice::<Value>(&body).unwrap()["result"].clone()
}

#[tokio::test]
async fn budget_model_cleanup_neither_files_nor_consumes_a_pending_card() {
    let now = FIRST_OF_MONTH;
    let state = test_state();
    prepare(&state, 0, 50);
    let cleanup = |id| json!({"request_id":id,"kind":"model","est_cost_nanos":0,"card":"never"});
    let mut placed = request("run", 7, None);
    placed["est_covers"] = json!("run");
    let pending = served(&state, &placed, now);
    let card = pending_id(&pending);
    let peer = Fake::default();
    flush_and_file(&state, &peer, now + 1).await;
    state.reload_budget().unwrap();
    let refused = served(&state, &cleanup("run"), now + 2);
    assert_eq!(
        refused,
        json!({"decision":"refuse", "limit":pending["limit"]})
    );
    assert_eq!(pending_id(&served(&state, &placed, now + 3)), card);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[card].state, "pending");
        assert!(ledger.holds.by_request("run").is_none());
    });

    let first = served(&state, &cleanup("missing"), now + 4);
    assert_eq!(first["decision"], "allow");
    assert!(first["hold_id"].is_string());
    let fresh = served(&state, &cleanup("missing"), now + FORTY_MINUTES);
    assert_eq!(fresh["decision"], "allow");
    assert_ne!(fresh["hold_id"], first["hold_id"]);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards().len(), 1);
        let hold = ledger.holds.by_request("missing").unwrap();
        assert_eq!(hold.original_estimate("missing"), Some(0));
        assert_eq!(hold.hold_id(), fresh["hold_id"].as_str().unwrap());
    });
}

#[tokio::test]
async fn budget_run_estimate_card_deadline_and_paired_amounts_replay_after_restart() {
    let state = test_state();
    let peer = Fake::default();
    let now = FIRST_OF_MONTH + 10_000;
    prepare(&state, 5, 50);
    let other = served(&state, &request("other", 3, None), now);
    let mut params = request("run", 8, None);
    params["est_covers"] = json!("run");
    let asked = served(&state, &params, now + 1);
    let id = pending_id(&asked);
    assert_eq!(asked["limit"]["spent_nanos"], 3 * ONE_DOLLAR);
    assert!(asked["limit"].get("held_nanos").is_none());
    crate::state::budget::assert_reserved(&state, &params, now + 1, 3 * ONE_DOLLAR);
    assert!(asked.get("card_expires_at_ms").is_none());

    flush_and_file(&state, &peer, now + 2).await;
    let filed = served(&state, &params, now + 3);
    assert_eq!(filed["approval"]["elicitation_id"], "el_1");
    assert!(filed.get("card_expires_at_ms").is_none());
    tick(&state, &peer, now + 4).await;
    assert_eq!(served(&state, &params, now + 4), filed);

    let expiry = now + 300_000;
    let set_expiry = |at| {
        peer.0.lock().unwrap().records.get_mut(id).unwrap()["expires_at_ms"] = json!(at);
    };
    set_expiry(expiry);
    tick(&state, &peer, now + 5).await;
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    set_expiry(expiry + 1);
    tick(&state, &peer, now + 6).await;

    let release = dispatch_with_clock(
        &state,
        OP_BUDGET_RELEASE,
        json!({"hold_id":other["hold_id"]}),
        || now + 7,
    )
    .unwrap();
    assert_eq!(release["released"], true);
    let pending = served(&state, &params, now + 130_000);
    assert_eq!(pending["card_id"], id);
    assert_eq!(pending["card_expires_at_ms"], expiry);
    assert_eq!(pending["limit"], asked["limit"]);
    crate::state::budget::assert_reserved(&state, &params, now + 130_000, 3 * ONE_DOLLAR);
    // The local time alone cannot settle a still-pending Approvals answer.
    assert_eq!(served(&state, &params, expiry + 1), pending);
    peer.answer(id, "expired", None, false);
    tick(&state, &peer, expiry + 2).await;
    let refused = served(&state, &params, expiry + 3);
    assert_eq!(refused["decision"], "refuse");
    assert!(refused.get("card_expires_at_ms").is_none());
    assert!(refused.get("approval").is_none());
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[id].state, "timed_out");
        assert!(ledger.holds.by_request("run").is_none());
    });
}

#[tokio::test]
async fn budget_run_estimate_card_repeat_grants_the_first_amount_and_marker() {
    for marked in [false, true] {
        for approved in [false, true] {
            let state = test_state();
            let peer = Fake::default();
            let now = FIRST_OF_MONTH;
            prepare(&state, 5, 50);
            let mut positive = request("run", 8, None);
            let mut zero = request("run", 0, None);
            positive["credential_id"] = json!("reviewed-payer");
            let mut changed = request("run", 3, None);
            changed["credential_id"] = json!("other-payer");
            changed["max_cost_nanos"] = json!(4 * ONE_DOLLAR);
            if marked {
                positive["est_covers"] = json!("run");
                positive["max_cost_nanos"] = json!(9 * ONE_DOLLAR);
            } else {
                zero["est_covers"] = json!("run");
                changed["est_covers"] = json!("run");
            }
            let pending = served(&state, &positive, now);
            let id = pending_id(&pending);
            assert_eq!(served(&state, &zero, now + 1), pending);
            flush_and_file(&state, &peer, now + 2).await;
            state.reload_budget().unwrap();
            assert_eq!(served(&state, &changed, now + 2)["card_id"], id);
            peer.answer(
                id,
                "answered",
                Some(if approved { ALLOW } else { DENY }),
                true,
            );
            tick(&state, &peer, now + 3).await;
            assert!(state.flush_budget_mirror().unwrap());
            state.reload_budget().unwrap();
            let answered = served(&state, &changed, now + 4);
            assert!(answered.get("card_expires_at_ms").is_none());
            assert_eq!(
                answered["decision"],
                if approved { "allow" } else { "refuse" }
            );
            state.with_budget_ledger(|ledger, _, _| {
                let expected = match (approved, marked) {
                    (true, true) => 9,
                    (true, false) => 8,
                    (false, _) => 0,
                };
                let held = ledger.holds.by_request("run");
                assert_eq!(held.is_some(), approved);
                if let Some(held) = held {
                    assert_eq!(held.covers_run(), marked);
                    assert_eq!(
                        held.original_estimate("run"),
                        Some(u64::try_from(expected).unwrap() * ONE_DOLLAR)
                    );
                    assert_eq!(
                        held.owner().credential_id.as_deref(),
                        Some("reviewed-payer")
                    );
                    assert_eq!(
                        held.sign_ins(),
                        std::collections::BTreeSet::from(["reviewed-payer"])
                    );
                }
                assert_eq!(
                    held.map_or(0, |hold| hold.reservation(Default::default()).unwrap()),
                    expected * i128::from(ONE_DOLLAR)
                );
            });
            if approved {
                assert_eq!(served(&state, &zero, now + 5), answered);
            }
        }
    }
}

#[tokio::test]
async fn budget_media_ask_deadline_is_not_returned_when_approvals_declines() {
    let state = test_state();
    let peer = Fake::default();
    let now = FIRST_OF_MONTH;
    prepare(&state, 50, 50);
    let params = json!({"request_id":"image", "kind":"media", "agent_id":"example",
        "est_cost_nanos":ONE_DOLLAR, "media":{"kind":"image","use":"alfonso",
        "provider":"example","model":"example","output":"one image"}});
    let asked = served(&state, &params, now);
    assert_eq!(asked["decision"], "ask");
    assert!(asked.get("card_expires_at_ms").is_none());
    let id = asked["card_id"].as_str().unwrap();
    flush_and_file(&state, &peer, now + 1).await;
    let expires = now + 120_000;
    peer.0.lock().unwrap().records.get_mut(id).unwrap()["expires_at_ms"] = json!(expires);
    tick(&state, &peer, now + 2).await;
    let asked = served(&state, &params, now + 3);
    assert_eq!(asked["card_expires_at_ms"], expires);
    assert_eq!(asked["approval"]["elicitation_id"], "el_1");
    assert!(state.flush_budget_mirror().unwrap());
    peer.answer(id, "answered", Some(DENY), true);
    tick(&state, &peer, now + 4).await;
    let declined = served(&state, &params, now + 5);
    assert_eq!(declined["decision"], "declined");
    assert_eq!(declined["approval"], asked["approval"]);
    assert!(declined.get("card_expires_at_ms").is_none());
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_request("image").is_none());
    });
}
