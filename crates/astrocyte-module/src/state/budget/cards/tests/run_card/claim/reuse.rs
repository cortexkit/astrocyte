use super::*;

#[tokio::test]
async fn run_card_served_offer_freezes_the_amount_and_files_the_choice() {
    for (cap, counted, estimate, max, extra, choice) in [
        (5, 280 * CENT, 400 * CENT, None, 500 * CENT, ALLOW_RUN),
        (5, 280 * CENT, 800 * CENT, None, 580 * CENT, ALLOW),
        (
            100,
            100 * ONE_DOLLAR,
            8 * CENT,
            Some(60 * CENT),
            10 * ONE_DOLLAR,
            ALLOW_RUN,
        ),
    ] {
        let state = test_state();
        // The monthly limit must leave the daily limit as the only crossing.
        ready(&state, cap);
        limits(&state, cap, 200);
        let mut existing = request("existing", 0, None);
        existing["est_cost_nanos"] = json!(counted);
        assert_eq!(approve_again(&state, &existing, AT)["decision"], "allow");
        let mut ask = step("step", estimate, None);
        if let Some(max) = max {
            ask["max_cost_nanos"] = json!(max);
        }
        let pending = approve_again(&state, &ask, AT + 1);
        let id = approve(&state, &pending, choice, None).await;
        reload_at(&state, AT + 4);
        let answer = saved(&state, &id);
        let offer = run_question(&answer).unwrap();
        let quote = max.unwrap_or(estimate);
        assert_eq!(u64::try_from(answer.counted_nanos).unwrap(), counted);
        assert_eq!(u64::try_from(answer.estimated_nanos).unwrap(), quote);
        assert_eq!(offer.projected_nanos, counted + quote);
        assert_eq!(offer.extra_nanos, extra);
        assert_eq!(offer.reusable, choice == ALLOW_RUN);
        assert_eq!(approve_again(&state, &ask, AT + 4)["decision"], "allow");
        reload_at(&state, AT + 5);
        assert_eq!(
            holds(&state, "step").unwrap().original_estimate("step"),
            Some(quote)
        );
        assert_eq!(
            saved(&state, &id).first_use().is_some(),
            choice == ALLOW_RUN
        );
    }
}

#[tokio::test]
async fn run_card_grant_keeps_both_frozen_bounds_after_another_job_releases() {
    for (released, added, fits) in [
        (1, ONE_DOLLAR, true),
        (1, ONE_DOLLAR + 1, false),
        (3, 2 * ONE_DOLLAR, true),
        (3, 2 * ONE_DOLLAR + 1, false),
        (4, 250 * CENT, true),
    ] {
        let state = test_state();
        ready(&state, 8);
        let other = approve_again(&state, &request("release", released, None), AT);
        assert_eq!(other["decision"], "allow");
        assert_eq!(
            approve_again(&state, &request("keep", 7 - released, None), AT)["decision"],
            "allow"
        );
        limits(&state, 5, 100);
        let first = step("first", 8 * CENT, None);
        let pending = approve_again(&state, &first, AT + 1);
        let id = approve(&state, &pending, ALLOW_RUN, None).await;
        let answer = saved(&state, &id);
        let question = run_question(&answer).unwrap();
        assert_eq!(answer.counted_nanos, 7_000_000_000);
        assert_eq!(question.extra_nanos, ONE_DOLLAR);
        assert_eq!(question.run_counted_nanos, 0);
        assert_eq!(question.projected_nanos, 7_080_000_000);
        let taken = approve_again(&state, &first, AT + 4);
        assert_eq!(taken["decision"], "allow");
        let hold = taken["hold_id"].as_str().unwrap();

        assert!(state.budget_release(other["hold_id"].as_str().unwrap(), AT + 5));
        let now = AT + 120_006;
        reload_at(&state, now);
        let mut next = step("next", added - 8 * CENT, Some(hold));
        next["card"] = json!("never");
        let reply = approve_again(&state, &next, now);
        assert_eq!(
            reply["decision"],
            if fits { "allow" } else { "refuse" },
            "released {released} dollars, run added {added} nanodollars: {reply}"
        );
        reload_at(&state, now + 1);
        let settled = saved(&state, &id);
        assert_eq!(run_question(&settled).unwrap(), question);
        assert_eq!(settled.counted_nanos, answer.counted_nanos);
        assert_eq!(settled.state, if fits { "approved" } else { "abandoned" });
        assert_eq!(
            holds(&state, "next").and_then(|hold| hold.original_estimate("next")),
            fits.then_some(added - 8 * CENT)
        );
    }
}

#[tokio::test]
async fn run_card_grant_never_follows_a_different_owner_or_runner() {
    let state = test_state();
    ready(&state, 5);
    let mut original = step("first", 6 * ONE_DOLLAR, None);
    original["project_id"] = json!("alpha");
    let id = approve(
        &state,
        &approve_again(&state, &original, AT),
        ALLOW_RUN,
        None,
    )
    .await;
    let granted = approve_again(&state, &original, AT + 3);
    assert_eq!(granted["decision"], "allow");
    reload_at(&state, AT + 4);
    let used = saved(&state, &id);
    for (field, value) in [
        ("agent_id", "another"),
        ("project_id", "beta"),
        ("run_id", "another"),
        ("credential_id", "another"),
        ("runner", "thalamus-harness"),
        ("est_covers", "run"),
        ("unpriced", ""),
    ] {
        let mut next = step(field, 1, None);
        next["card"] = json!("never");
        next["project_id"] = json!("alpha");
        let mut runner = "broca";
        match field {
            "runner" => runner = value,
            "unpriced" => {
                next.as_object_mut().unwrap().remove("est_cost_nanos");
            }
            _ => next[field] = json!(value),
        }
        let result = admit(&state, &next, runner, AT + 5);
        assert_eq!(result["decision"], "refuse", "{field}");
        assert!(holds(&state, field).is_none());
        assert_eq!(saved(&state, &id), used);
    }
    let mut next = step("continues", 1, None);
    next["project_id"] = json!("alpha");
    next["card"] = json!("never");
    assert_eq!(approve_again(&state, &next, AT + 6)["decision"], "allow");
    reload_at(&state, AT + 7);
    let joined = holds(&state, "continues").unwrap().placement_id();
    let card = saved(&state, &id);
    let participants = card.proof.as_ref().unwrap().participants.as_ref().unwrap();
    assert_eq!(participants.len(), 2);
    let later = participants.iter().find(|p| p.placement == joined).unwrap();
    let join = later.join.as_ref().unwrap();
    assert_eq!(join.joined_at_ms, AT + 6);
    assert_eq!(join.deduction_nanos, Some(0));
    assert_eq!(card.first_use(), used.first_use());
}

#[tokio::test]
async fn run_card_grants_for_two_keys_count_the_same_run_without_pooling_ceilings() {
    let state = test_state();
    ready(&state, 5);
    assert_eq!(
        approve_again(&state, &request("other", 5, None), AT)["decision"],
        "allow"
    );
    let k1 = step("k1", 50 * CENT, None);
    let mut k2 = step("k2", 3 * ONE_DOLLAR, None);
    k2["credential_id"] = json!("K2");
    let first = approve(&state, &approve_again(&state, &k1, AT), ALLOW_RUN, None).await;
    assert_eq!(
        run_question(&saved(&state, &first)).unwrap().extra_nanos,
        5 * ONE_DOLLAR
    );
    assert_eq!(approve_again(&state, &k1, AT + 3)["decision"], "allow");
    let no_card = |params: &Value| {
        let mut params = params.clone();
        params["card"] = json!("never");
        params
    };
    assert_eq!(
        approve_again(&state, &no_card(&k2), AT + 3)["decision"],
        "refuse"
    );
    assert!(holds(&state, "k2").is_none());
    let second = approve(&state, &approve_again(&state, &k2, AT + 3), ALLOW_RUN, None).await;
    assert_eq!(
        run_question(&saved(&state, &second))
            .unwrap()
            .run_counted_nanos,
        50 * CENT
    );
    assert_eq!(approve_again(&state, &k2, AT + 6)["decision"], "allow");
    reload_at(&state, AT + 7);

    let back = no_card(&step("back", 150 * CENT, None));
    assert_eq!(approve_again(&state, &back, AT + 7)["decision"], "allow");
    assert_eq!(
        holds(&state, "back").unwrap().original_estimate("back"),
        Some(150 * CENT)
    );
    assert_eq!(
        approve_again(&state, &no_card(&step("too-large", 1, None)), AT + 8)["decision"],
        "refuse"
    );
    reload_at(&state, AT + 9);
    assert_eq!(saved(&state, &first).state, "abandoned");
    assert!(saved(&state, &second).first_use().is_some());
    assert_eq!(saved(&state, &second).state, "approved");
}

#[tokio::test]
async fn run_card_grant_zero_step_projects_the_whole_reservation_on_a_new_sign_in() {
    let state = test_state();
    ready(&state, 100);
    set_sign_in_limit(&state, 1);
    let ask = step("permission", 110 * CENT, None);
    let id = approve(&state, &approve_again(&state, &ask, AT), ALLOW_RUN, None).await;
    assert_eq!(approve_again(&state, &ask, AT + 3)["decision"], "allow");

    let mut routing = request("placement", 2, None);
    routing["credential_id"] = json!("K2");
    let placed = admit(&state, &routing, "striatum", AT + 4);
    let mut zero = step("zero", 0, placed["hold_id"].as_str());
    zero["card"] = json!("never");
    reload_at(&state, AT + 5);
    let reply = approve_again(&state, &zero, AT + 5);
    assert_eq!(reply["decision"], "refuse");
    assert_eq!(reply["limit"]["scope"], "sign_in");
    assert!(holds(&state, "zero").is_none());
    assert_eq!(saved(&state, &id).state, "abandoned");

    zero.as_object_mut().unwrap().remove("card");
    let reply = approve_again(&state, &zero, AT + 6);
    let card = saved(&state, pending_id(&reply));
    assert!(card.names_run());
    assert!(run_question(&card).is_none());
    assert_eq!(card.estimated_nanos, 0);
    assert_eq!(
        holds(&state, "placement")
            .unwrap()
            .sign_ins()
            .iter()
            .copied()
            .collect::<Vec<_>>(),
        ["K2"]
    );
}

#[tokio::test]
async fn run_card_grant_adjusted_only_excess_retires_without_a_crossing_or_new_card() {
    use astrocyte_core::budget_holds::MatchedSpend;

    let state = test_state();
    ready(&state, 5);
    let routing = admit(&state, &request("placement", 0, None), "striatum", AT);
    let hold = routing["hold_id"].as_str();
    set_paid(&state, 0, 5 * ONE_DOLLAR);
    let first = step("first", 8 * CENT, hold);
    let id = approve(&state, &approve_again(&state, &first, AT), ALLOW_RUN, None).await;
    assert_eq!(approve_again(&state, &first, AT + 3)["decision"], "allow");

    // The total includes other jobs' priced spend. A settling bill comes in
    // after both verdicts but carries the same millisecond as both grants.
    set_paid(&state, 0, 4 * ONE_DOLLAR);
    let settle_at = |millisecond| {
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
                        newest_priced_ms: Some(millisecond),
                        ..MatchedSpend::default()
                    },
                )]
                .into(),
            );
    };
    settle_at(AT + 4);
    let events_before = state.with_budget_ledger(|ledger, _, _| ledger.events().clone());
    for name in ["second", "third"] {
        let ask = step(name, 90 * CENT, hold);
        assert_eq!(approve_again(&state, &ask, AT + 5)["decision"], "allow");
        assert_eq!(saved(&state, &id).state, "approved");
    }
    settle_at(AT + 5);
    reload_at(&state, AT + 7);
    let ask = step("fourth", 90 * CENT, hold);
    assert_eq!(approve_again(&state, &ask, AT + 7)["decision"], "allow");
    assert_eq!(
        holds(&state, "fourth").unwrap().original_estimate("fourth"),
        Some(90 * CENT)
    );
    assert_eq!(saved(&state, &id).state, "abandoned");
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(*ledger.events(), events_before);
        assert!(ledger.run_card("fourth").is_none());
    });
}
