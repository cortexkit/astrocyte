use super::*;

fn assert_busy(reply: &Value, scope: &str) {
    assert_eq!(reply["decision"], "refuse", "{reply}");
    assert_eq!(reply["limit"]["scope"], scope);
    assert!(reply.get("card_id").is_none());
    assert!(reply.get("approval").is_none());
}

#[tokio::test]
async fn run_card_one_question_does_not_block_after_its_placement_is_replaced() {
    for approved in [false, true] {
        let state = test_state();
        ready(&state, 5);
        set_sign_in_limit(&state, 5);
        let placement = request("placement", 1, None);
        let placed = approve_again(&state, &placement, AT);
        let ask = step("old-target", 5 * ONE_DOLLAR, placed["hold_id"].as_str());
        let pending = approve_again(&state, &ask, AT);
        let id = pending_id(&pending);
        assert!(run_question(&saved(&state, id)).is_none());
        if approved {
            approve(&state, &pending, ALLOW, None).await;
        }
        let next = step("next", 6 * ONE_DOLLAR, None);
        assert_busy(&approve_again(&state, &next, AT + 3), "sign_in");
        let now = AT + FORTY_MINUTES;
        let renewed = approve_again(&state, &placement, now);
        assert_eq!(renewed["decision"], "allow");
        assert_ne!(renewed["hold_id"], placed["hold_id"]);
        reload_at(&state, now + 1);
        assert_ne!(pending_id(&approve_again(&state, &next, now + 1)), id);
        assert!(holds(&state, "old-target").is_none());
    }
}

#[tokio::test]
async fn run_card_one_question_reports_the_first_contested_limit_in_check_order() {
    let state = test_state();
    ready(&state, 5);
    set_sign_in_limit(&state, 4);
    let mut other = step("overall", 6 * ONE_DOLLAR, None);
    other["credential_id"] = json!("other");
    let overall = approve_again(&state, &other, AT);
    assert_eq!(overall["limit"]["scope"], "overall");
    let both = step("both", 6 * ONE_DOLLAR, None);
    // The sign-in limit is checked first, but nobody has asked about it yet.
    assert_busy(&approve_again(&state, &both, AT), "overall");
    let key = step("sign-in", 5 * ONE_DOLLAR, None);
    let sign_in = approve_again(&state, &key, AT);
    assert_eq!(sign_in["limit"]["scope"], "sign_in");
    assert_ne!(pending_id(&overall), pending_id(&sign_in));
    reload_at(&state, AT + 1);
    assert_busy(&approve_again(&state, &both, AT + 1), "sign_in");
    assert!(holds(&state, "both").is_none());
    assert_eq!(approve_again(&state, &other, AT + 1), overall);
    assert_eq!(approve_again(&state, &key, AT + 1), sign_in);
}

#[tokio::test]
async fn run_card_one_question_prefers_day_when_both_periods_have_questions() {
    let state = test_state();
    ready(&state, 5);
    limits(&state, 5, 10);
    let now = AT + 86_400_000;
    state.reconcile_budget_at(
        now,
        crate::state::budget::BudgetTimezone::Local("UTC".parse().unwrap()),
    );
    let day = approve_again(&state, &step("daily", 6 * ONE_DOLLAR, None), now);
    assert_eq!(day["limit"]["period"], "day");
    // A bill from yesterday arrives after the daily question was filed.
    {
        let mut published = state.0.budget.published.write().unwrap();
        let totals = std::sync::Arc::make_mut(published.totals.as_mut().unwrap());
        totals
            .scopes
            .entry(astrocyte_core::budget_totals::Scope::Overall)
            .or_default()
            .month_nanos = i128::from(9 * ONE_DOLLAR);
    }
    let month = approve_again(&state, &step("monthly", 2 * ONE_DOLLAR, None), now + 1);
    assert_eq!(month["limit"]["period"], "month");
    assert_ne!(pending_id(&day), pending_id(&month));
    let reply = approve_again(&state, &step("both", 6 * ONE_DOLLAR, None), now + 2);
    assert_busy(&reply, "overall");
    assert_eq!(reply["limit"]["period"], "day");
}

#[tokio::test]
async fn run_card_one_question_blocks_thalamus_on_either_key_until_claim() {
    let state = test_state();
    ready(&state, 5);
    let runner = "thalamus-harness";
    let first = step("first", 6 * ONE_DOLLAR, None);
    let pending = admit(&state, &first, runner, AT);
    let first_id = pending_id(&pending);
    let same_key = step("same", 6 * ONE_DOLLAR, None);
    let mut other_key = step("other", 6 * ONE_DOLLAR, None);
    other_key["credential_id"] = json!("other");
    let mut below = step("below", 1, None);
    below["credential_id"] = json!("other");
    assert_eq!(admit(&state, &below, runner, AT)["decision"], "allow");

    for approved in [false, true] {
        if approved {
            approve(&state, &pending, ALLOW_RUN, None).await;
        }
        reload_at(&state, AT + 3);
        let before = saved(&state, first_id);
        assert_eq!(before.state, if approved { "approved" } else { "pending" });
        for ask in [&same_key, &other_key] {
            assert_busy(&admit(&state, ask, runner, AT + 3), "overall");
            let request_id = ask["request_id"].as_str().unwrap();
            assert!(holds(&state, request_id).is_none());
            state.with_budget_ledger(|ledger, _, _| {
                assert!(ledger.run_card(request_id).is_none());
            });
        }
        assert_eq!(saved(&state, first_id), before);
    }
    assert_eq!(admit(&state, &first, runner, AT + 4)["decision"], "allow");
    assert!(saved(&state, first_id).first_use().is_some());
    assert_ne!(
        pending_id(&admit(&state, &other_key, runner, AT + 4)),
        first_id
    );

    // The failed attempt did not save its quote. The smaller retry fits its own
    // grant even while another key has a question for the overall limit.
    let next = step("same", 1, None);
    assert_eq!(admit(&state, &next, runner, AT + 4)["decision"], "allow");
    assert_eq!(
        holds(&state, "same").unwrap().original_estimate("same"),
        Some(1)
    );
}

#[tokio::test]
async fn run_card_one_question_checks_first_and_further_limits_after_reload() {
    for scope in ["sign_in", "overall"] {
        let state = test_state();
        ready(&state, 5);
        set_sign_in_limit(&state, 5);
        let first = step("both", 6 * ONE_DOLLAR, None);
        let pending = approve_again(&state, &first, AT);
        let id = pending_id(&pending);
        let card = saved(&state, id);
        assert!(card.names_run() && run_question(&card).is_none());
        assert_eq!(card.limit.scope, "sign_in");
        assert_eq!(card.further_limits[0]["scope"], "overall");
        let mut next = step("only-one", 1, None);
        if scope == "sign_in" {
            set_paid(&state, 5 * ONE_DOLLAR, 0);
        } else {
            next["credential_id"] = json!("other");
            set_paid(&state, 0, 5 * ONE_DOLLAR);
        }
        for approved in [false, true] {
            if approved {
                approve(&state, &pending, ALLOW, None).await;
            }
            reload_at(&state, AT + 3);
            let saved_question = saved(&state, id);
            assert_busy(&approve_again(&state, &next, AT + 3), scope);
            assert_eq!(saved(&state, id), saved_question);
            assert!(holds(&state, "only-one").is_none());
        }
        assert_eq!(approve_again(&state, &first, AT + 4)["decision"], "allow");
        assert_eq!(saved(&state, id).state, "abandoned");
        assert_ne!(pending_id(&approve_again(&state, &next, AT + 4)), id);
    }
}

#[tokio::test]
async fn run_card_one_question_frees_the_limit_after_denial_withdrawal_or_deadline() {
    for outcome in [
        "denied",
        "withdrawn",
        "timed_out",
        "expired-answer",
        "expired-marked",
    ] {
        let state = test_state();
        ready(&state, 5);
        if outcome == "expired-marked" {
            state.publish_card_capabilities(Some(capabilities_with_presence(false)));
        }
        let first = step("first", 6 * ONE_DOLLAR, None);
        let id = pending_id(&approve_again(&state, &first, AT)).to_owned();
        let second = step("second", 6 * ONE_DOLLAR, None);
        let deadline = AT + 10;
        let peer = Fake::default();
        flush_and_file(&state, &peer, AT + 1).await;
        let expected = match outcome {
            "denied" => {
                peer.answer(&id, "answered", Some(DENY), true);
                tick(&state, &peer, AT + 4).await;
                "denied"
            }
            "withdrawn" => {
                assert!(state
                    .withdraw_card_using("first", "broca", &peer, AT + 4)
                    .await
                    .unwrap());
                "abandoned"
            }
            _ => {
                peer.0.lock().unwrap().records.get_mut(&id).unwrap()["expires_at_ms"] =
                    json!(deadline);
                if outcome.starts_with("expired") {
                    let choice = if outcome == "expired-answer" {
                        ALLOW_RUN
                    } else {
                        ALLOW
                    };
                    peer.answer(&id, "answered", Some(choice), true);
                }
                tick(&state, &peer, AT + 4).await;
                reload_at(&state, deadline - 1);
                assert_busy(&approve_again(&state, &second, deadline - 1), "overall");
                if outcome == "timed_out" {
                    "timed_out"
                } else {
                    "abandoned"
                }
            }
        };
        let next = approve_again(&state, &second, deadline);
        assert_ne!(pending_id(&next), id);
        assert_eq!(saved(&state, &id).state, expected);
        assert!(holds(&state, "first").is_none());
        reload_at(&state, deadline + 1);
        assert_eq!(approve_again(&state, &second, deadline + 1), next);
    }
}
