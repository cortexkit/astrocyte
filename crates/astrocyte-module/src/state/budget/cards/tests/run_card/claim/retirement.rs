use cortexkit_role_budget::ReleaseRequest;

use super::*;

fn release(state: &SharedState, hold: &str, spender: &str, ended: bool, now: i64) -> bool {
    let request = ReleaseRequest::new(hold);
    let request = if ended {
        request.with_ended_run_id("run")
    } else {
        request
    };
    state
        .budget_release_for_module(request, spender, now)
        .unwrap()
}

#[tokio::test]
async fn run_card_retirement_terminal_release_abandons_the_entire_runs_live_authority() {
    for unknown_hold in [false, true] {
        let state = test_state();
        ready(&state, 50);
        state.0.desired.write().unwrap().config.spend_limits.sign_in =
            serde_json::from_value(json!({
                "original":{"month_usd":5}, "k2":{"month_usd":5},
                "k3":{"month_usd":5}, "k4":{"month_usd":5}, "decoy":{"month_usd":5}
            }))
            .unwrap();
        let grant_ask = step("grant", 6 * ONE_DOLLAR, None);
        let grant_id = approve(
            &state,
            &approve_again(&state, &grant_ask, AT),
            ALLOW_RUN,
            None,
        )
        .await;
        let grant = approve_again(&state, &grant_ask, AT + 3);
        let grant_hold = grant["hold_id"].as_str().unwrap();

        let mut placement = step("placement", ONE_DOLLAR, None);
        placement["credential_id"] = json!("k2");
        let placed = approve_again(&state, &placement, AT + 3);
        let mut answer_ask = step("answer", 5 * ONE_DOLLAR, placed["hold_id"].as_str());
        answer_ask["credential_id"] = json!("k2");
        let answer_id = approve(
            &state,
            &approve_again(&state, &answer_ask, AT + 3),
            ALLOW_RUN,
            None,
        )
        .await;

        let mut pending = step("pending", 6 * ONE_DOLLAR, None);
        pending["credential_id"] = json!("k3");
        let pending_id = pending_id(&approve_again(&state, &pending, AT + 6)).to_owned();
        let sent = saved(&state, &pending_id);
        state.publish_card_capabilities(Some(capabilities_with_presence(false)));
        let mut marked = step("marked", 6 * ONE_DOLLAR, Some("unplaced"));
        marked["credential_id"] = json!("k4");
        let marked_reply = approve_again(&state, &marked, AT + 6);
        let marked_id = super::pending_id(&marked_reply).to_owned();
        assert!(run_question(&saved(&state, &marked_id)).is_none());
        let mut decoy = step("decoy", 6 * ONE_DOLLAR, None);
        decoy["credential_id"] = json!("decoy");
        // A release that ends Broca's run must not touch the Thalamus question
        // with the same run ID.
        let decoy_id =
            super::pending_id(&admit(&state, &decoy, "thalamus-harness", AT + 6)).to_owned();

        let mut unrelated = request("unrelated", 1, None);
        unrelated["credential_id"] = json!("unrelated");
        let other = approve_again(&state, &unrelated, AT + 7);
        assert!(release(
            &state,
            other["hold_id"].as_str().unwrap(),
            "striatum",
            true,
            AT + 8
        ));
        assert_eq!(saved(&state, &grant_id).state, "approved");
        assert!(!release(
            &state,
            "unplaced",
            "thalamus-harness",
            false,
            AT + 8
        ));
        assert_eq!(saved(&state, &marked_id).state, "pending");
        if unknown_hold {
            approve(&state, &marked_reply, ALLOW, None).await;
        }
        reload_at(&state, AT + 9);

        let now = AT + FORTY_MINUTES;
        let target = if unknown_hold {
            "never-placed"
        } else {
            grant_hold
        };
        assert!(!holds(&state, "grant").unwrap().is_open(now));
        assert_eq!(release(&state, target, "broca", true, now), !unknown_hold);
        reload_at(&state, now + 1);
        let record = serde_json::from_value(json!({
            "kind":"consent", "state":"answered", "elicitation_id":"late-answer",
            "requester_ref":pending_id, "answered_choice_id":ALLOW_RUN, "presence":"verified"
        }))
        .unwrap();
        let update = PeerUpdate::answer(&sent, record).unwrap();
        state.apply_peer_update(&sent, update, now + 1, &|| now + 1, false);
        for id in [&grant_id, &answer_id, &pending_id, &marked_id] {
            assert_eq!(saved(&state, id).state, "abandoned", "{id}");
        }
        assert_eq!(saved(&state, &decoy_id).state, "pending");
        assert!(holds(&state, "answer").is_none());
        assert!(holds(&state, "pending").is_none());
        assert!(holds(&state, "marked").is_none());
    }
}

#[tokio::test]
async fn run_card_retirement_checks_further_limits_at_settings_upkeep_and_reload() {
    let next_day = FIRST_OF_MONTH + 86_400_000;
    for (hook, approved) in ["change", "remove", "disable", "upkeep", "reload"]
        .into_iter()
        .flat_map(|hook| [(hook, false), (hook, true)])
    {
        let state = test_state();
        ready(&state, 5);
        set_sign_in_limit(&state, 5);
        let mut ask = step("both", 6 * ONE_DOLLAR, None);
        let pending = approve_again(&state, &ask, AT);
        let id = pending_id(&pending);
        if approved {
            approve(&state, &pending, ALLOW, None).await;
        }
        let before = saved(&state, id);
        assert_eq!(before.limit.scope, "sign_in");
        assert_eq!(before.limit.period_kind, "month");
        assert_eq!(before.further_limits[0]["scope"], "overall");
        assert_eq!(before.further_limits[0]["period"], "day");
        let old_config = state.desired_config();
        let changed_at = match hook {
            "upkeep" => {
                state.upkeep_run_cards(|| next_day);
                next_day
            }
            "reload" => {
                reload_at(&state, next_day);
                next_day
            }
            _ => {
                let mut config = old_config.clone();
                match hook {
                    "change" => {
                        config.spend_limits.overall.day = config.spend_limits.overall.month.clone()
                    }
                    "remove" => config.spend_limits.overall.day = None,
                    _ => config.spend_limits.at_limit = crate::config::AtLimit::Refuse,
                }
                state.retire_changed_questions(&config.spend_limits, AT + 3);
                AT + 3
            }
        };
        assert_eq!(saved(&state, id).state, "abandoned", "{hook}: {approved}");
        state.retire_changed_questions(&old_config.spend_limits, AT + 4);
        reload_at(&state, AT + 4);
        state.apply_peer_update(
            &before,
            PeerUpdate::outcome("approved"),
            changed_at,
            &|| changed_at,
            false,
        );
        ask["card"] = json!("never");
        assert_eq!(approve_again(&state, &ask, AT + 4)["decision"], "refuse");
        assert_eq!(saved(&state, id).state, "abandoned");
        assert!(holds(&state, "both").is_none());
    }
}

#[tokio::test]
async fn run_card_retirement_same_start_but_different_reset_ends_the_question() {
    use crate::state::budget::BudgetTimezone;

    // London and UTC start 29 March 2026 together. The London day is an hour shorter.
    let midnight = 1_774_742_400_000;
    let now = midnight + 60_000;
    for approved in [false, true] {
        let state = test_state();
        ready(&state, 5);
        let utc = BudgetTimezone::Local("UTC".parse().unwrap());
        let london = BudgetTimezone::Local("Europe/London".parse().unwrap());
        state.reconcile_budget_at(now, utc);
        let ask = step("first", 6 * ONE_DOLLAR, None);
        let first = approve_again(&state, &ask, now);
        let id = pending_id(&first);
        assert_eq!(first["limit"]["resets_at_ms"], midnight + 86_400_000);
        if approved {
            approve(&state, &first, ALLOW_RUN, None).await;
        }
        state.0.budget.update_timezone(Some(london));
        let work = state.pending_card_work(|| now + 3);
        assert!(work.is_empty());
        assert_eq!(saved(&state, id).state, "abandoned");
        state.reconcile_budget_at(now + 4, london);
        let next = approve_again(&state, &ask, now + 4);
        assert_ne!(pending_id(&next), id);
        assert_eq!(next["limit"]["resets_at_ms"], midnight + 82_800_000);
        assert_eq!(
            saved(&state, id).limit.period_start_ms,
            saved(&state, pending_id(&next)).limit.period_start_ms
        );
        assert!(holds(&state, "first").is_none());
    }
}

#[tokio::test]
async fn run_card_retirement_of_a_saved_grant_survives_reload_and_clock_rollback() {
    let next_day = FIRST_OF_MONTH + 86_400_000;
    for reason in [
        "period",
        "reload-settings",
        "before-use",
        "machine",
        "saved-abandonment",
    ] {
        let state = test_state();
        ready(&state, 5);
        let ask = step("grant", 6 * ONE_DOLLAR, None);
        let id = approve(&state, &approve_again(&state, &ask, AT), ALLOW_RUN, None).await;
        let grant = approve_again(&state, &ask, AT + 3);
        assert_eq!(grant["decision"], "allow");
        let mut next = step("next", 1, grant["hold_id"].as_str());
        next["card"] = json!("never");
        reload_at(&state, AT + 4);
        match reason {
            "period" => state.upkeep_run_cards(|| next_day),
            "reload-settings" => {
                limits(&state, 4, 100);
                reload_at(&state, AT + 5);
            }
            "before-use" => {
                limits(&state, 4, 100);
                assert_eq!(approve_again(&state, &next, AT + 5)["decision"], "refuse");
            }
            "machine" => state.identify_budget_computer_from_hello_at(
                Some("00000000000000000000000000000002"),
                AT + 5,
            ),
            _ => {
                // Restore retires the saved card itself, not just its former
                // in-memory grant index. Keep the saved first-use record.
                let mut abandoned = saved(&state, &id);
                abandoned.state = "abandoned".into();
                state
                    .ordered_write(|tx| {
                        store::save_card(tx, &abandoned).map_err(|error| error.to_string())?;
                        Ok(((), true))
                    })
                    .unwrap();
                reload_at(&state, AT + 5);
            }
        }
        assert_eq!(saved(&state, &id).state, "abandoned", "{reason}");
        limits(&state, 5, 100);
        state.identify_budget_computer_from_hello_at(Some(MACHINE), AT + 4);
        reload_at(&state, AT + 4);
        assert_eq!(
            approve_again(&state, &next, AT + 4)["decision"],
            "refuse",
            "{reason}"
        );
        assert!(holds(&state, "next").is_none());
        assert!(saved(&state, &id).first_use().is_some());
    }
}

#[tokio::test]
async fn run_card_retirement_swap_cancels_the_target_questions_but_not_the_grant() {
    let state = test_state();
    ready(&state, 5);
    let first = step("first", 6 * ONE_DOLLAR, None);
    let grant_id = approve(&state, &approve_again(&state, &first, AT), ALLOW_RUN, None).await;
    let granted = approve_again(&state, &first, AT + 3);
    let hold = granted["hold_id"].as_str().unwrap();

    let mut next = step("unclaimed", 1, Some(hold));
    next["credential_id"] = json!("k2");
    let next_id = approve(
        &state,
        &approve_again(&state, &next, AT + 3),
        ALLOW_RUN,
        None,
    )
    .await;
    assert!(release(&state, hold, "broca", false, AT + 6));
    let mut unplaced = step("unplaced", 1, Some("new-hold"));
    unplaced["credential_id"] = json!("k2");
    let pending = approve_again(&state, &unplaced, AT + 6);
    let id = pending_id(&pending);
    let sent = saved(&state, id);
    assert!(!release(&state, "new-hold", "broca", false, AT + 7));
    reload_at(&state, AT + 8);
    state.apply_peer_update(
        &sent,
        PeerUpdate::outcome("approved"),
        AT + 8,
        &|| AT + 8,
        false,
    );
    assert_eq!(saved(&state, id).state, "abandoned");
    assert_eq!(saved(&state, &next_id).state, "abandoned");
    assert_eq!(saved(&state, &grant_id).state, "approved");
    assert!(holds(&state, "unclaimed").is_none());
    assert!(holds(&state, "unplaced").is_none());

    // The run can continue under the grant on a later hold.
    let new = approve_again(&state, &step("new", 1, None), AT + 9);
    assert_eq!(new["decision"], "allow");
    assert_ne!(new["hold_id"], hold);
}

#[tokio::test]
async fn run_card_retirement_serializes_fitting_and_excess_steps_in_either_order() {
    use std::sync::mpsc;
    use std::time::Duration;

    for fitting_first in [true, false] {
        let state = test_state();
        ready(&state, 5);
        let first = step("first", 6 * ONE_DOLLAR, None);
        let id = approve(&state, &approve_again(&state, &first, AT), ALLOW_RUN, None).await;
        let grant = approve_again(&state, &first, AT + 3);
        let mut fitting = step("fits", 1, grant["hold_id"].as_str());
        let mut excess = step("excess", 20 * ONE_DOLLAR, grant["hold_id"].as_str());
        fitting["card"] = json!("never");
        excess["card"] = json!("never");
        let (first, second) = if fitting_first {
            (&fitting, &excess)
        } else {
            (&excess, &fitting)
        };
        let timeout = Duration::from_secs(5);
        let (a, b) = std::thread::scope(|scope| {
            let (entered, lock_held) = mpsc::channel();
            let (proceed, can_finish) = mpsc::channel();
            let (attempting, ready) = mpsc::channel();
            let state = &state;
            let a = scope.spawn(move || {
                let ask = cortexkit_role_budget::decode_verdict_ask(first).unwrap();
                let (reply, limited) = state
                    .budget_verdict_with_clock(ask, "broca", false, || {
                        entered.send(()).unwrap();
                        can_finish.recv_timeout(timeout).unwrap();
                        AT + 4
                    })
                    .unwrap();
                assert!(limited);
                json!(reply)
            });
            lock_held.recv_timeout(timeout).unwrap();
            let b = scope.spawn(move || {
                attempting.send(()).unwrap();
                approve_again(state, second, AT + 5)
            });
            ready.recv_timeout(timeout).unwrap();
            proceed.send(()).unwrap();
            (a.join().unwrap(), b.join().unwrap())
        });
        assert_eq!(
            a["decision"],
            if fitting_first { "allow" } else { "refuse" }
        );
        assert_eq!(b["decision"], "refuse");
        reload_at(&state, AT + 6);
        assert_eq!(saved(&state, &id).state, "abandoned");
        assert_eq!(holds(&state, "fits").is_some(), fitting_first);
        assert!(holds(&state, "excess").is_none());
    }
}

#[tokio::test]
async fn run_card_retirement_keeps_a_fitting_grant_when_another_limit_refuses() {
    let state = test_state();
    ready(&state, 5);
    let first = step("first", 6 * ONE_DOLLAR, None);
    let id = approve(&state, &approve_again(&state, &first, AT), ALLOW_RUN, None).await;
    let grant = approve_again(&state, &first, AT + 3);
    let before = saved(&state, &id);
    set_sign_in_limit(&state, 5);
    let mut next = step("next", 1, grant["hold_id"].as_str());
    next["card"] = json!("never");
    let refused = approve_again(&state, &next, AT + 4);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["scope"], "sign_in");
    assert_eq!(saved(&state, &id), before);
    assert!(holds(&state, "next").is_none());

    set_sign_in_limit(&state, 10);
    assert_eq!(approve_again(&state, &next, AT + 5)["decision"], "allow");
    assert_eq!(
        holds(&state, "next").unwrap().original_estimate("next"),
        Some(1)
    );
}
