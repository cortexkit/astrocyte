use super::*;

fn lookup(id: &str, cleanup: bool) -> Value {
    let mut params = json!({"kind":"model", "request_id":id, "est_cost_nanos":0});
    if cleanup {
        params["card"] = json!("never");
    }
    params
}

fn fail_pass(state: &SharedState) {
    state
        .0
        .budget
        .published
        .write()
        .unwrap()
        .matched
        .pass_failed(true);
}

#[tokio::test]
async fn run_card_pause_broca_locates_expired_hold_before_repeating_the_step() {
    for (two_limits, choice) in [(false, ALLOW_RUN), (true, ALLOW)] {
        let state = test_state();
        ready(&state, 5);
        if two_limits {
            set_sign_in_limit(&state, 5);
        }
        state.confirm_limit_settings(true);
        let placement = admit(&state, &request("placement", 2, None), "striatum", AT);
        let hold_id = placement["hold_id"].as_str().unwrap();
        let held = holds(&state, "placement").unwrap();
        assert!(held.placement_terms().unwrap().run_binding.is_absent());
        let ask = step("step", 4 * ONE_DOLLAR, Some(hold_id));
        let pending = approve_again(&state, &ask, AT);
        let id = pending_id(&pending);
        let now = AT + FORTY_MINUTES;
        assert!(!held.is_open(now));

        for approved in [false, true] {
            if approved {
                assert_eq!(approve(&state, &pending, choice, None).await, id);
            }
            reload_at(&state, now);
            for unknown in [false, true] {
                if unknown {
                    fail_pass(&state);
                }
                let question = saved(&state, id);
                for cleanup in [false, true] {
                    let mut probe = lookup("placement", cleanup);
                    if cleanup {
                        probe["max_cost_nanos"] = json!(0);
                        probe["agent_id"] = json!("sage");
                    }
                    let located = approve_again(&state, &probe, now);
                    assert_eq!(
                        located, placement,
                        "two_limits={two_limits} approved={approved} unknown={unknown}"
                    );
                    let served = crate::ops::budget_verdict_for_module_with_clock(
                        &state,
                        &probe,
                        "broca",
                        || now,
                    )
                    .unwrap();
                    assert_eq!(served, placement);
                    let format = crate::ops::VerdictFormat {
                        limits_known: true,
                        ..Default::default()
                    };
                    let mut known =
                        crate::ops::op_verdict(&state, &probe, "broca", format, || now).unwrap();
                    assert_eq!(
                        known.as_object_mut().unwrap().remove("limits"),
                        Some(json!("set"))
                    );
                    assert_eq!(known, placement);
                    assert_eq!(holds(&state, "placement").unwrap(), held);
                    assert_eq!(saved(&state, id), question);
                    assert!(holds(&state, "step").is_none());
                    assert!(!state.flush_budget_mirror().unwrap());
                }
            }
            if !approved {
                assert_eq!(pending_id(&approve_again(&state, &ask, now)), id);
            }
            state.reconcile_budget_at(
                now,
                crate::state::budget::BudgetTimezone::Local("UTC".parse().unwrap()),
            );
        }
        let taken = approve_again(&state, &ask, now);
        assert_eq!(taken["hold_id"], hold_id);
        let extended = holds(&state, "step").unwrap();
        assert_eq!(extended.placement_id(), held.placement_id());
        assert_eq!(extended.original_estimate("step"), Some(4 * ONE_DOLLAR));
        assert!(extended.is_open(now));
        assert_eq!(saved(&state, id).first_use().is_some(), !two_limits);
    }
}

#[tokio::test]
async fn run_card_pause_locator_stops_at_answer_deadline_or_first_use() {
    for consumed in [false, true] {
        let state = test_state();
        ready(&state, 5);
        let placement = admit(&state, &request("placement", 2, None), "striatum", AT);
        let id = placement["hold_id"].as_str().unwrap();
        let ask = step("step", 4 * ONE_DOLLAR, Some(id));
        let pending = approve_again(&state, &ask, AT);
        let end = AT + 2 * FORTY_MINUTES;
        let card = approve(&state, &pending, ALLOW_RUN, Some(end)).await;
        if consumed {
            assert_eq!(approve_again(&state, &ask, AT + 3)["hold_id"], id);
        }
        let now = AT + FORTY_MINUTES;
        reload_at(&state, now);
        let before = holds(&state, "placement").unwrap();
        assert!(!before.is_open(now));
        assert_eq!(saved(&state, &card).first_use().is_some(), consumed);
        let probe = lookup("placement", true);
        if !consumed {
            // No poll or upkeep runs between this lookup and the one at the deadline.
            assert_eq!(approve_again(&state, &probe, end - 1), placement);
            assert_eq!(holds(&state, "placement").unwrap(), before);
        }
        let at = if consumed { now } else { end };
        let fresh = approve_again(&state, &probe, at);
        assert_eq!(fresh["decision"], "allow");
        assert_ne!(fresh["hold_id"], id);
        assert_ne!(
            holds(&state, "placement").unwrap().placement_id(),
            before.placement_id()
        );
    }
}

#[tokio::test]
async fn run_card_pause_thalamus_repeats_identical_question_after_reload() {
    let state = test_state();
    ready(&state, 5);
    let runner = "thalamus-harness";
    let placement = admit(&state, &step("placement", 2 * ONE_DOLLAR, None), runner, AT);
    let hold_id = placement["hold_id"].as_str().unwrap();
    let held = holds(&state, "placement").unwrap();
    let ask = step("step", 4 * ONE_DOLLAR, Some(hold_id));
    let pending = admit(&state, &ask, runner, AT);
    let id = pending_id(&pending);
    reload_at(&state, AT + 1);
    assert_eq!(admit(&state, &ask, runner, AT + 1), pending);
    assert_eq!(holds(&state, "placement").unwrap(), held);
    approve(&state, &pending, ALLOW_RUN, None).await;
    reload_at(&state, AT + 3);
    let reply = admit(&state, &ask, runner, AT + 3);
    assert_eq!(reply["hold_id"], hold_id);
    assert_eq!(admit(&state, &ask, runner, AT + 4), reply);
    assert!(saved(&state, id).first_use().is_some());

    let mut next = step("next-question", 6 * ONE_DOLLAR, Some(hold_id));
    next["credential_id"] = json!("other");
    let pending = admit(&state, &next, runner, AT + 4);
    let next_id = pending_id(&pending);
    assert!(state.budget_release(hold_id, AT + 5));
    reload_at(&state, AT + 6);
    assert_eq!(saved(&state, next_id).state, "abandoned");
    let mut readmission = step("other-key-admission", 6 * ONE_DOLLAR, None);
    readmission["credential_id"] = json!("other");
    let new_question = admit(&state, &readmission, runner, AT + 6);
    assert_ne!(pending_id(&new_question), next_id);
    assert!(holds(&state, "other-key-admission").is_none());
}

#[test]
fn run_card_pause_near_misses_and_missing_questions_check_the_quote_afresh() {
    for near_miss in [
        "max",
        "key",
        "key and run",
        "hold",
        "owner",
        "unpriced",
        "no question",
    ] {
        let state = test_state();
        ready(&state, 5);
        let placement = admit(&state, &request("placement", 2, None), "striatum", AT);
        let hold_id = placement["hold_id"].as_str().unwrap();
        let held = holds(&state, "placement").unwrap();
        if near_miss != "no question" {
            let ask = step("step", 4 * ONE_DOLLAR, Some(hold_id));
            assert_eq!(approve_again(&state, &ask, AT)["decision"], "pending");
        }
        let now = AT + FORTY_MINUTES;
        reload_at(&state, now);
        let mut probe = lookup("placement", false);
        match near_miss {
            "max" => probe["max_cost_nanos"] = json!(1),
            "key" => probe["credential_id"] = json!("original"),
            "key and run" => {
                probe["credential_id"] = json!("original");
                probe["run_id"] = json!("run");
            }
            "hold" => probe["hold_id"] = json!(hold_id),
            "owner" => probe["agent_id"] = json!("other-fonso"),
            "unpriced" => {
                probe.as_object_mut().unwrap().remove("est_cost_nanos");
            }
            "no question" => {}
            _ => unreachable!(),
        }
        let reply = approve_again(&state, &probe, now);
        assert_eq!(reply["decision"], "allow", "{near_miss}: {reply}");
        let replaced = holds(&state, "placement").unwrap();
        assert!(replaced.is_open(now), "{near_miss}");
        assert_ne!(replaced.placement_id(), held.placement_id(), "{near_miss}");
        if near_miss == "hold" {
            assert_eq!(replaced.hold_id(), hold_id);
        } else {
            assert_ne!(replaced.hold_id(), hold_id);
        }
    }
}

#[tokio::test]
async fn run_card_pause_placement_question_decides_before_the_steps_question() {
    for allow in [true, false] {
        let state = test_state();
        ready(&state, 5);
        let placement = admit(&state, &request("placement", 2, None), "striatum", AT);
        let hold_id = placement["hold_id"].as_str().unwrap();
        let held = holds(&state, "placement").unwrap();
        let mut ask = step("step", 4 * ONE_DOLLAR, Some(hold_id));
        let pending = approve_again(&state, &ask, AT);
        let step_id = approve(&state, &pending, ALLOW_RUN, None).await;
        let step_answer = saved(&state, &step_id);
        let now = AT + FORTY_MINUTES;
        let replacement = admit(&state, &request("placement", 6, None), "striatum", now);
        let replacement_id = pending_id(&replacement);
        reload_at(&state, now + 1);
        assert_eq!(
            pending_id(&approve_again(&state, &lookup("placement", false), now + 1)),
            replacement_id
        );
        assert_eq!(
            approve_again(&state, &lookup("placement", true), now + 1)["decision"],
            "refuse"
        );
        assert_eq!(holds(&state, "placement").unwrap(), held);
        assert_eq!(saved(&state, &step_id), step_answer);
        assert!(!state.flush_budget_mirror().unwrap());

        if !allow {
            deny_once(&state, replacement_id, now + 1).await;
            reload_at(&state, now + 3);
            let denied = saved(&state, replacement_id);
            assert_eq!(denied.state, "denied");
            for cleanup in [false, true] {
                let result = approve_again(&state, &lookup("placement", cleanup), now + 3);
                assert_eq!(result["decision"], "refuse");
                assert_eq!(holds(&state, "placement").unwrap(), held);
                assert_eq!(saved(&state, &step_id), step_answer);
                assert_eq!(saved(&state, replacement_id), denied);
            }
            assert!(!state.flush_budget_mirror().unwrap());
            continue;
        }
        approve(&state, &replacement, ALLOW, None).await;
        reload_at(&state, now + 3);
        let reply = approve_again(&state, &lookup("placement", true), now + 3);
        assert_eq!(reply["decision"], "allow");
        assert_ne!(reply["hold_id"], hold_id);
        assert_eq!(
            holds(&state, "placement")
                .unwrap()
                .original_estimate("placement"),
            Some(6 * ONE_DOLLAR)
        );
        assert_eq!(saved(&state, &step_id), step_answer);
        ask["card"] = json!("never");
        assert_eq!(approve_again(&state, &ask, now + 4)["decision"], "refuse");
        assert_eq!(saved(&state, &step_id).state, "abandoned");
        assert!(holds(&state, "step").is_none());
    }
}
