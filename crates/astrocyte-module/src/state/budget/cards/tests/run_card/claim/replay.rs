use super::*;

fn media_hold(state: &SharedState) -> Value {
    crate::managed_settings::apply(
        state,
        json!({"spend_limits":{"media":[{
            "id":"allow-video", "scope":{"overall":true}, "kind":"all",
            "mode":{"limit":20, "period":"once", "since_ms":AT}
        }]}}),
    )
    .unwrap();
    state.reconcile_budget_at(
        AT,
        crate::state::budget::BudgetTimezone::Local("UTC".parse().unwrap()),
    );
    let reply = admit(
        state,
        &json!({"request_id":"media", "kind":"media", "agent_id":"sage",
        "est_cost_nanos":ONE_DOLLAR, "media":{"kind":"video", "use":"alfonso",
            "provider":"test-provider", "model":"test-model", "output":"one video"}}),
        "alfonso",
        AT,
    );
    assert!(reply["hold_id"].is_string(), "{reply}");
    reply["hold_id"].clone()
}

fn assert_media_rejected(state: &SharedState, id: &str, media: &Value, now: i64) {
    let mut ask = step(id, 1, media.as_str());
    ask["run_id"] = json!("conflicting-run");
    assert!(
        matches!(crate::ops::budget_verdict_for_module_with_clock(state, &ask, "broca", || now),
        Err((reason, field)) if reason == "malformed" && field == "hold_id")
    );
}

fn refusal(limit: &Value, counted: u64) -> Value {
    let mut limit = limit.clone();
    limit["spent_nanos"] = json!(counted);
    limit.as_object_mut().unwrap().remove("held_nanos");
    json!({"decision":"refuse", "limit":limit})
}

fn assert_conflicts(state: &SharedState, original: &Value, expected: &Value, now: i64) {
    for (field, value) in [
        ("run_id", "other-run"),
        ("credential_id", "other-key"),
        ("hold_id", "other-hold"),
        ("agent_id", "other-fonso"),
        ("project_id", "other-project"),
    ] {
        let mut retry = original.clone();
        retry[field] = json!(value);
        assert_eq!(&approve_again(state, &retry, now), expected, "{field}");
    }
    assert_eq!(&admit(state, original, "thalamus-harness", now), expected);
}

#[tokio::test]
async fn run_card_replay_media_precedes_every_conflict_and_saved_limit_precedes_new_terms() {
    for (marked, choice) in [(false, ALLOW_RUN), (true, ALLOW)] {
        let state = test_state();
        let media = media_hold(&state);
        ready(&state, 5);
        if marked {
            set_sign_in_limit(&state, 5);
        }
        let placement = admit(&state, &request("placement", 1, None), "striatum", AT);
        let held = holds(&state, "placement").unwrap();
        let original_media = holds(&state, "media").unwrap();
        let ask = step("step", 6 * ONE_DOLLAR, placement["hold_id"].as_str());
        let pending = approve_again(&state, &ask, AT);
        let card = pending_id(&pending);
        let snapshot = saved(&state, card);
        let reset = pending["limit"]["resets_at_ms"].as_i64().unwrap();
        assert_eq!(snapshot.saved_run_reset(), Some(reset));
        let expected = refusal(
            &pending["limit"],
            u64::try_from(snapshot.counted_nanos).unwrap(),
        );
        for approved in [false, true] {
            if approved {
                approve(&state, &pending, choice, None).await;
            }
            reload_at(&state, AT + 3);
            let question = saved(&state, card);
            assert_media_rejected(&state, "step", &media, AT + 3);
            assert_media_rejected(&state, "wholly-new", &media, AT + 3);
            assert_conflicts(&state, &ask, &expected, AT + 3);
            assert!(holds(&state, "step").is_none());
            assert!(holds(&state, "wholly-new").is_none());
            assert_eq!(holds(&state, "placement").unwrap(), held);
            assert_eq!(holds(&state, "media").unwrap(), original_media);
            assert_eq!(saved(&state, card), question);
            assert!(!state.flush_budget_mirror().unwrap());
        }
        let taken = approve_again(&state, &ask, AT + 4);
        assert_eq!(taken["hold_id"], placement["hold_id"]);
        reload_at(&state, AT + 5);
        let bound = holds(&state, "step").unwrap();
        let settlement = saved(&state, card);
        assert_media_rejected(&state, "step", &media, AT + 5);
        assert_conflicts(&state, &ask, &expected, AT + 5);
        assert_eq!(holds(&state, "step").unwrap(), bound);
        assert_eq!(holds(&state, "media").unwrap(), original_media);
        assert_eq!(saved(&state, card), settlement);
        assert!(!state.flush_budget_mirror().unwrap());
    }
}

#[tokio::test]
async fn run_card_replay_empty_key_is_unproved_not_a_new_run_question() {
    let state = test_state();
    ready(&state, 5);
    let ask = step("with-key", 6 * ONE_DOLLAR, None);
    let mut empty = step("with-empty-key", 6 * ONE_DOLLAR, None);
    empty["credential_id"] = json!("");
    let ordinary = approve_again(&state, &empty, AT);
    assert!(!saved(&state, pending_id(&ordinary)).names_run());
    let pending = approve_again(&state, &ask, AT);
    empty["request_id"] = json!("with-key");
    assert_eq!(approve_again(&state, &empty, AT), pending);
    let id = approve(&state, &pending, ALLOW_RUN, None).await;
    reload_at(&state, AT + 3);
    let taken = approve_again(&state, &empty, AT + 3);
    assert_eq!(taken["decision"], "allow");
    let hold = holds(&state, "with-key").unwrap();
    assert_eq!(hold.increment_credential("with-key"), Some("original"));
    assert_eq!(saved(&state, &id).state, "abandoned");
    assert!(saved(&state, &id).first_use().is_none());
    assert_eq!(approve_again(&state, &ask, AT + 4), taken);
}

fn linked_call(state: &SharedState, hold: &astrocyte_core::budget_holds::Hold) {
    let event = crate::state::budget::tests::ingest(state, "linked", AT, "metered_api");
    state
        .ordered_write(|tx| {
            let link = || -> rusqlite::Result<()> {
                let key = tx.query_row(
                    "SELECT event_key FROM usage_event WHERE event_id=?1",
                    [&event],
                    |r| r.get(0),
                )?;
                store::save_link(tx, key, hold.request_id(), hold.owner(), AT)
            };
            link()
                .map(|()| ((), false))
                .map_err(|error| error.to_string())
        })
        .unwrap();
}

fn clear_limits(state: &SharedState) {
    state.0.desired.write().unwrap().config.spend_limits.overall = Default::default();
}

fn assert_replayed(reply: &Value, before: &astrocyte_core::budget_holds::Hold) {
    assert_eq!(
        *reply,
        json!({"decision":"allow", "hold_id":before.hold_id(),
        "hold_expires_at_ms":before.deadline_ms()})
    );
}

#[test]
fn run_card_replay_bound_extension_open_matched_or_unknown_uses_the_old_target() {
    for (released, matched) in [(false, false), (true, false), (false, true), (true, true)] {
        let state = test_state();
        ready(&state, 5);
        let placement = admit(&state, &request("placement", 1, None), "striatum", AT);
        let hold_id = placement["hold_id"].as_str().unwrap();
        let ask = step("extension", ONE_DOLLAR, Some(hold_id));
        let granted = approve_again(&state, &ask, AT + 1);
        assert_eq!(granted["hold_id"], hold_id);
        let extension = holds(&state, "extension").unwrap();
        let binding = extension
            .terms("extension")
            .unwrap()
            .run_binding
            .as_ref()
            .unwrap();
        assert!(holds(&state, "placement")
            .unwrap()
            .placement_terms()
            .unwrap()
            .run_binding
            .is_absent());
        let expected = json!({"decision":"refuse", "limit":{
            "scope":"overall", "period":"day", "limit_nanos":5 * ONE_DOLLAR,
            "spent_nanos":binding.counted_nanos, "resets_at_ms":binding.resets_at_ms
        }});
        assert_conflicts(&state, &ask, &expected, AT + 2);
        assert_eq!(approve_again(&state, &ask, AT + 2), granted);
        if released {
            assert!(state.budget_release(hold_id, AT + 2));
        }
        if matched {
            linked_call(&state, &extension);
        }
        let now = AT + FORTY_MINUTES;
        reload_at(&state, now);
        if !matched {
            state
                .0
                .budget
                .published
                .write()
                .unwrap()
                .matched
                .pass_failed(true);
        }
        let before = holds(&state, "extension").unwrap();
        assert!(!before.is_open(now));
        for with_limit in [true, false] {
            if !with_limit {
                clear_limits(&state);
            }
            for explicit in [false, true] {
                let mut retry = ask.clone();
                if !explicit {
                    retry.as_object_mut().unwrap().remove("hold_id");
                }
                let regular = approve_again(&state, &retry, now);
                if matched || (released && explicit) {
                    assert_replayed(&regular, &before);
                } else if with_limit {
                    assert_eq!(regular["decision"], "refuse");
                    assert_eq!(regular["limit"]["scope"], "overall");
                    assert!(regular["limit"].get("held_nanos").is_none());
                    crate::state::budget::tests::assert_unsettled(&state, &retry, "broca", now);
                } else {
                    assert_eq!(regular, json!({"decision":"allow"}));
                }
                let mut conflict = retry;
                conflict["run_id"] = json!("other-run");
                assert_eq!(approve_again(&state, &conflict, now), expected);
                assert_eq!(
                    crate::state::budget::tests::waiting_reader(&state, &conflict, "broca", now),
                    expected
                );
                assert_eq!(holds(&state, "extension").unwrap(), before);
                assert!(!state.flush_budget_mirror().unwrap());
            }
        }
    }
}

#[test]
fn run_card_replay_bound_placement_after_expiry_or_release() {
    for released in [false, true] {
        let state = test_state();
        ready(&state, 5);
        let original = step("placement", ONE_DOLLAR, None);
        let granted = approve_again(&state, &original, AT);
        let hold_id = granted["hold_id"].as_str().unwrap();
        let now = AT + FORTY_MINUTES;
        // Releasing an already expired hold does not save a release timestamp.
        assert!(state.budget_release(hold_id, if released { AT + 1 } else { now }));
        reload_at(&state, now + 1);
        let old = holds(&state, "placement").unwrap();
        assert_eq!(old.is_released(), released);
        let mut explicit = original.clone();
        explicit["hold_id"] = json!(hold_id);
        let mut wrong_hold = explicit.clone();
        wrong_hold["hold_id"] = json!("another-hold");
        let mut changed_key = explicit.clone();
        changed_key["credential_id"] = json!("another-key");
        assert_eq!(
            approve_again(&state, &wrong_hold, now + 1)["decision"],
            "refuse"
        );
        assert_eq!(
            approve_again(&state, &changed_key, now + 1)["decision"],
            "refuse"
        );

        state
            .0
            .budget
            .published
            .write()
            .unwrap()
            .matched
            .pass_failed(true);
        let bare =
            json!({"kind":"model", "request_id":"placement", "est_cost_nanos":0, "card":"never"});
        assert_eq!(approve_again(&state, &bare, now + 1)["decision"], "refuse");
        assert_eq!(
            approve_again(&state, &original, now + 1)["decision"],
            "refuse"
        );
        let reply = approve_again(&state, &explicit, now + 1);
        if released {
            assert_replayed(&reply, &old);
        } else {
            assert_eq!(reply["decision"], "refuse");
        }
        assert_eq!(holds(&state, "placement").unwrap(), old);

        state.reconcile_budget_at(
            now + 2,
            crate::state::budget::BudgetTimezone::Local("UTC".parse().unwrap()),
        );
        if released {
            assert_replayed(&approve_again(&state, &explicit, now + 2), &old);
            assert_eq!(holds(&state, "placement").unwrap(), old);
        } else {
            explicit.as_object_mut().unwrap().remove("agent_id");
            assert_eq!(
                approve_again(&state, &explicit, now + 2)["hold_id"],
                hold_id
            );
            reload_at(&state, now + 3);
            let replaced = holds(&state, "placement").unwrap();
            assert_ne!(replaced.placement_id(), old.placement_id());
            assert_eq!(replaced.owner().agent_id, old.owner().agent_id);
        }
    }
}

#[test]
fn run_card_replay_fresh_placement_uses_new_terms_and_keeps_the_old_target_until_granted() {
    for released in [false, true] {
        let state = test_state();
        ready(&state, 5);
        let original = step("placement", ONE_DOLLAR, None);
        let first = approve_again(&state, &original, AT);
        if released {
            assert!(state.budget_release(first["hold_id"].as_str().unwrap(), AT + 1));
        }
        let now = AT + FORTY_MINUTES;
        reload_at(&state, now);
        let old = holds(&state, "placement").unwrap();
        let mut next = step("placement", 6 * ONE_DOLLAR, None);
        next["run_id"] = json!("changed-run");
        next["credential_id"] = json!("changed-key");
        next["card"] = json!("never");
        let refused = approve_again(&state, &next, now);
        assert_eq!(refused["decision"], "refuse");
        assert_eq!(holds(&state, "placement").unwrap(), old);
        reload_at(&state, now + 1);
        assert_eq!(holds(&state, "placement").unwrap(), old);
        next["est_cost_nanos"] = json!(ONE_DOLLAR + 17);
        let granted = approve_again(&state, &next, now + 1);
        assert_eq!(granted["decision"], "allow");
        assert_ne!(granted["hold_id"], first["hold_id"]);
        reload_at(&state, now + 2);
        let hold = holds(&state, "placement").unwrap();
        assert_eq!(hold.original_estimate("placement"), Some(ONE_DOLLAR + 17));
        assert_eq!(hold.increment_credential("placement"), Some("changed-key"));
        assert_eq!(
            hold.placement_terms()
                .unwrap()
                .run_binding
                .as_ref()
                .unwrap()
                .run
                .run_id,
            "changed-run"
        );
    }
}

#[tokio::test]
async fn run_card_replay_reopened_placement_retires_the_other_keys_question() {
    for released in [false, true] {
        for approved in [false, true] {
            let state = test_state();
            ready(&state, 5);
            let original = step("placement", ONE_DOLLAR, None);
            let granted = approve_again(&state, &original, AT);
            let hold = granted["hold_id"].as_str().unwrap();
            if released {
                assert!(state.budget_release(hold, AT + 1));
            }
            let now = AT + FORTY_MINUTES;
            reload_at(&state, now);
            let old = holds(&state, "placement").unwrap();

            let mut other_key = step("placement", 6 * ONE_DOLLAR, None);
            other_key["credential_id"] = json!("other-key");
            let pending = approve_again(&state, &other_key, now);
            let id = pending_id(&pending);
            assert_eq!(
                saved(&state, id).credential_id.as_deref(),
                Some("other-key")
            );
            let conflict = refusal(&pending["limit"], 0);
            if approved {
                approve(&state, &pending, ALLOW_RUN, None).await;
            }
            reload_at(&state, now + 3);
            let question = saved(&state, id);
            let before = if released { now + 3 } else { AT + 3 };
            assert_eq!(approve_again(&state, &original, before), conflict);
            assert_eq!(holds(&state, "placement").unwrap(), old);
            assert_eq!(saved(&state, id), question);
            assert!(!state.flush_budget_mirror().unwrap());

            let reopened = approve_again(&state, &step("reopen", 1, Some(hold)), now + 4);
            assert_eq!(reopened["hold_id"], hold);
            reload_at(&state, now + 5);
            assert_eq!(saved(&state, id).state, "abandoned");
            assert!(saved(&state, id).first_use().is_none());
            let restored = holds(&state, "placement").unwrap();
            assert_eq!(restored.placement_id(), old.placement_id());
            assert_eq!(restored.original_estimate("placement"), Some(ONE_DOLLAR));
            assert_eq!(restored.original_estimate("reopen"), Some(1));
            assert_replayed(&approve_again(&state, &original, now + 5), &restored);
            assert_eq!(approve_again(&state, &other_key, now + 5), conflict);
            assert!(!state.flush_budget_mirror().unwrap());
        }
    }
}

#[tokio::test]
async fn run_card_replay_refused_replacement_decides_even_after_the_original_bill() {
    for timed_out in [false, true] {
        let state = test_state();
        ready(&state, 5);
        let original = step("placement", ONE_DOLLAR, None);
        assert_eq!(approve_again(&state, &original, AT)["decision"], "allow");
        let now = AT + FORTY_MINUTES;
        reload_at(&state, now);
        let held = holds(&state, "placement").unwrap();
        let mut next = step("placement", 6 * ONE_DOLLAR, None);
        next["credential_id"] = json!("other-key");
        let pending = approve_again(&state, &next, now);
        let id = pending_id(&pending);
        let peer = Fake::default();
        flush_and_file(&state, &peer, now + 1).await;
        if timed_out {
            peer.answer(id, "expired", None, false);
        } else {
            peer.answer(id, "answered", Some(DENY), true);
        }
        tick(&state, &peer, now + 2).await;
        linked_call(&state, &held);
        reload_at(&state, now + 3);
        let settled = saved(&state, id);
        assert_eq!(
            settled.state,
            if timed_out { "timed_out" } else { "denied" }
        );
        let refused = approve_again(&state, &next, now + 3);
        assert_eq!(refused["decision"], "refuse");
        let expected = (!timed_out).then(|| json!("declined"));
        assert_eq!(refused["limit"].get("reason"), expected.as_ref());
        assert_eq!(approve_again(&state, &original, now + 3), refused);
        assert_eq!(holds(&state, "placement").unwrap(), held);
        assert_eq!(saved(&state, id), settled);
        assert!(!state.flush_budget_mirror().unwrap());

        if !timed_out {
            limits(&state, 8, 100);
            assert_replayed(&approve_again(&state, &original, now + 4), &held);
            assert_eq!(
                approve_again(&state, &next, now + 4),
                refusal(&pending["limit"], 0)
            );
            reload_at(&state, now + 5);
            assert_eq!(saved(&state, id).state, "abandoned");
            assert_eq!(holds(&state, "placement").unwrap(), held);
        }
    }
}

#[test]
fn run_card_replay_lapsed_placement_without_key_uses_its_represented_sign_in() {
    for (released, matched) in [(false, false), (true, false), (false, true), (true, true)] {
        let state = test_state();
        ready(&state, 5);
        clear_limits(&state);
        set_sign_in_limit(&state, 5);
        let original = step("placement", ONE_DOLLAR, None);
        let granted = approve_again(&state, &original, AT);
        if released {
            assert!(state.budget_release(granted["hold_id"].as_str().unwrap(), AT + 1));
        }
        let before = holds(&state, "placement").unwrap();
        if matched {
            linked_call(&state, &before);
        }
        let now = AT + FORTY_MINUTES;
        reload_at(&state, now);
        if !matched {
            state
                .0
                .budget
                .published
                .write()
                .unwrap()
                .matched
                .pass_failed(true);
        }
        for reply in [
            approve_again(&state, &original, now),
            approve_again(
                &state,
                &json!({"kind":"model", "request_id":"placement", "est_cost_nanos":0, "card":"never"}),
                now,
            ),
        ] {
            if matched {
                assert_replayed(&reply, &before);
            } else {
                assert_eq!(reply["decision"], "refuse");
                assert_eq!(reply["limit"]["scope"], "sign_in");
                assert_eq!(reply["limit"]["id"], "original");
            }
        }
        let mut changed_key = original;
        changed_key["credential_id"] = json!("other");
        let conflict = approve_again(&state, &changed_key, now);
        assert_eq!(conflict["decision"], "refuse");
        assert_eq!(conflict["limit"]["id"], "original");
        assert_eq!(holds(&state, "placement").unwrap(), before);
        assert!(!state.flush_budget_mirror().unwrap());
    }
}

#[test]
fn run_card_replay_strict_placement_does_not_apply_the_runs_conflict_rule() {
    let state = test_state();
    ready(&state, 5);
    let original = step("placement", ONE_DOLLAR, None);
    approve_again(&state, &original, AT);
    let next = step("placement", 6 * ONE_DOLLAR, None);
    let pending = approve_again(&state, &next, AT + FORTY_MINUTES);
    let id = pending_id(&pending);
    // The clock moved back into the old hold's window; its replacement still decides.
    reload_at(&state, AT + 1);
    let old = holds(&state, "placement").unwrap();
    assert!(old.is_open(AT + 1));
    let question = saved(&state, id);
    let mut strict = request("placement", 1, None);
    strict["strict_placement"] = json!(true);
    let reply =
        crate::ops::budget_verdict_for_module_with_clock(&state, &strict, "striatum", || AT + 1)
            .unwrap();
    assert_eq!(reply, json!({"decision":"placement_mismatch"}));
    assert_eq!(holds(&state, "placement").unwrap(), old);
    assert_eq!(saved(&state, id), question);
    assert!(!state.flush_budget_mirror().unwrap());
    assert_eq!(pending_id(&approve_again(&state, &next, AT + 1)), id);
}

#[tokio::test]
async fn run_card_pause_zero_on_an_abandoned_step_id_keeps_legacy_repeat_behavior() {
    let state = test_state();
    ready(&state, 5);
    let placement = admit(&state, &request("placement", 1, None), "striatum", AT);
    let hold_id = placement["hold_id"].as_str().unwrap();
    let step = step("step", 6 * ONE_DOLLAR, Some(hold_id));
    let pending = approve_again(&state, &step, AT);
    let card = approve(&state, &pending, ALLOW_RUN, None).await;
    assert!(state.budget_release(hold_id, AT + 3));
    reload_at(&state, AT + 4);
    assert_eq!(saved(&state, &card).state, "abandoned");

    // Callers recover a hold by its placement ID, not its step ID.
    // An unknown ID still allows a new zero hold.
    let zero = json!({"request_id":"step", "kind":"model", "est_cost_nanos":0, "card":"never"});
    let reply = approve_again(&state, &zero, AT + 4);
    assert_eq!(reply["decision"], "allow");
    assert_ne!(reply["hold_id"], hold_id);
    reload_at(&state, AT + 5);
    let empty = holds(&state, "step").unwrap();
    assert_eq!(empty.original_estimate("step"), Some(0));
    assert_eq!(approve_again(&state, &step, AT + 5), reply);
    assert_eq!(holds(&state, "step").unwrap(), empty);
    assert!(saved(&state, &card).first_use().is_none());
    assert_eq!(saved(&state, &card).state, "abandoned");
    assert!(!state.flush_budget_mirror().unwrap());
}
