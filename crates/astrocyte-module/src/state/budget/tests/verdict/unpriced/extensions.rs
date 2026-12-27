use super::*;

mod model;

const IDLE: i64 = 30 * 60_000;

#[test]
fn budget_next_step_checks_and_keeps_its_full_estimate_after_an_overrun() {
    for (prior, at) in [(1, NOW + 1), (4, NOW + 1), (1, NOW + 3), (1, NOW + 10)] {
        let state = five_dollar_limit("refuse", 0);
        let placed = verdict(&state, request("hold", prior), NOW);
        let id = hold(&placed);
        let event = report(&state, "hold", at);
        price_amount(&state, &event, 4 * DOLLAR);
        state.reconcile_budget_at(NOW + 2, zone("UTC"));
        assert_counts(&status(&state, NOW + 2), 4 * DOLLAR);

        let mut next = extension("next", 2, id);
        for estimate in [2 * DOLLAR, DOLLAR + 1] {
            next["est_cost_nanos"] = json!(estimate);
            let reply = verdict(&state, next.clone(), NOW + 3);
            assert_eq!(reply["decision"], "refuse", "{prior} at {at}: {reply}");
            assert_eq!(reply["limit"]["spent_nanos"], 4 * DOLLAR);
            assert_counts(&status(&state, NOW + 3), 4 * DOLLAR);
        }
        next["est_cost_nanos"] = json!(DOLLAR);
        let granted = verdict(&state, next.clone(), NOW + 3);
        assert_eq!(hold(&granted), id);
        for restart in [false, true] {
            if restart {
                assert!(state.flush_budget_mirror().unwrap());
                state.reload_budget().unwrap();
                state.reconcile_budget_at(NOW + 4, zone("UTC"));
            }
            assert_eq!(verdict(&state, next.clone(), NOW + 4), granted);
            assert_eq!(day(&state, NOW + 4)["held_nanos"], DOLLAR);
            assert_eq!(
                verdict(&state, with_estimate("other", 1), NOW + 4)["decision"],
                "refuse"
            );
        }
        report_call(&state, "hold", NOW + 11, Some(1), NOW + 12);
        assert_counts(&status(&state, NOW + 12), 5 * DOLLAR);
    }
}

#[test]
fn budget_next_step_after_two_bills_still_needs_room_for_the_third_step() {
    for (first_bill, expected) in [(3, "allow"), (4, "refuse")] {
        let state = five_dollar_limit("refuse", 0);
        let placed = verdict(&state, request("hold", 1), NOW);
        let id = hold(&placed);
        report_call(&state, "hold", NOW + 1, Some(first_bill), NOW + 2);
        let second = verdict(&state, extension("second", 1, id), NOW + 3);
        assert_eq!(hold(&second), id);
        report_call(&state, "hold", NOW + 4, Some(1), NOW + 5);
        // Both replies have a final price. The first overrun must not pay
        // for another step, even if the second reply cost exactly its estimate.
        let paid = (first_bill + 1) * DOLLAR;
        assert_counts(&status(&state, NOW + 5), paid);
        let third = extension("third", 1, id);
        let reply = verdict(&state, third.clone(), NOW + 6);
        assert_eq!(reply["decision"], expected);
        let reserved = if expected == "allow" { DOLLAR } else { 0 };
        assert_eq!(day(&state, NOW + 6)["held_nanos"], reserved);
        state.flush_budget_mirror().unwrap();
        state.reload_budget().unwrap();
        state.reconcile_budget_at(NOW + 7, zone("UTC"));
        assert_eq!(verdict(&state, third, NOW + 7), reply);
        let after = day(&state, NOW + 7);
        assert_eq!(after["priced_nanos"], paid);
        assert_eq!(after["held_nanos"], reserved);
    }
}

#[test]
fn budget_next_step_partial_price_reduces_only_its_own_reservation() {
    for steps in [1, 2] {
        check_partial_price(steps);
    }
}

fn check_partial_price(steps: i64) {
    let state = five_dollar_limit("refuse", 0);
    let first = verdict(&state, request("hold", 1), NOW);
    report_call(&state, "hold", NOW + 1, Some(5 - steps), NOW + 2);
    let next = extension("next", 1, hold(&first));
    assert_eq!(hold(&verdict(&state, next, NOW + 3)), hold(&first));
    if steps == 2 {
        let last = extension("last", 1, hold(&first));
        assert_eq!(hold(&verdict(&state, last, NOW + 5)), hold(&first));
    }
    let measure = |role| {
        json!({"role":role,"unit":"token","kind":"billed",
        "source":"fixture","quantity_units":1,"quantity_exponent":0})
    };
    let event = dispatch(
        &state,
        OP_EVENT_INGEST,
        json!({
            "producer":"fixture", "producer_ref":"second", "budget_request_id":"hold",
            "occurred_at_ms":NOW+4, "charge_basis":"metered_api",
            "measurements":[measure("input"),measure("output")]
        }),
    )
    .unwrap();
    // Only the input has a price. An overrun seen by two later grants is
    // still just one overrun, and cannot settle the unpriced output.
    price_amount(&state, event["event_id"].as_str().unwrap(), DOLLAR / 4);
    let remaining = steps * DOLLAR - DOLLAR / 4;
    for restart in [false, true] {
        if restart {
            state.flush_budget_mirror().unwrap();
            state.reload_budget().unwrap();
        }
        state.reconcile_budget_at(NOW + 5, zone("UTC"));
        let current = day(&state, NOW + 5);
        assert_eq!(current["priced_nanos"], 5 * DOLLAR - remaining);
        assert_eq!(current["held_nanos"], remaining);
        assert_eq!(
            verdict(&state, with_estimate("other", 1), NOW + 6)["decision"],
            "refuse"
        );
    }
    assert_eq!(day(&state, AFTER_EXPIRY)["estimated_nanos"], remaining);
}

#[test]
fn budget_next_step_live_minutes_can_share_a_final_bill_dated_at_the_start() {
    let state = five_dollar_limit("refuse", 0);
    let mut minute = json!({"kind":"media", "request_id":"stream", "est_cost_nanos":DOLLAR});
    let placed = verdict(&state, minute.clone(), NOW);
    let id = hold(&placed);
    minute["request_id"] = json!("second-minute");
    minute["hold_id"] = json!(id);
    assert_eq!(hold(&verdict(&state, minute.clone(), NOW + 60_000)), id);
    assert_eq!(spent_today(&state, NOW + 60_000), [0, 2, 0]);
    report_call(&state, "stream", NOW, Some(4), NOW + 90_000);
    assert_eq!(spent_today(&state, NOW + 90_000), [4, 0, 0]);
    minute["request_id"] = json!("third-minute");
    assert_eq!(hold(&verdict(&state, minute, NOW + 120_000)), id);
    assert_eq!(spent_today(&state, NOW + 120_000), [4, 1, 0]);
}

#[test]
fn budget_next_step_survives_a_late_earlier_bill_but_not_its_own() {
    let state = five_dollar_limit("refuse", 0);
    let placed = verdict(&state, request("hold", 1), NOW);
    let id = hold(&placed);
    for (key, at) in [("a", 2), ("b", 3)] {
        let mut next = extension(key, 1, id);
        next["credential_id"] = json!(key);
        assert_eq!(hold(&verdict(&state, next, NOW + at)), id);
    }
    report_call(&state, "hold", NOW + 1, Some(4), NOW + 4);
    assert_eq!(spent_today(&state, NOW + 4), [4, 2, 0]);
    report_call(&state, "hold", NOW + 2, Some(1), NOW + 5);
    assert_eq!(spent_today(&state, NOW + 5), [5, 1, 0]);
    report_call(&state, "hold", NOW + 3, Some(1), NOW + 6);
    assert_eq!(spent_today(&state, NOW + 6), [6, 0, 0]);
}

#[tokio::test]
async fn budget_next_step_approval_keeps_the_quoted_amount_after_an_overrun() {
    let state = five_dollar_limit("card", 0);
    let placed = verdict(&state, request("hold", 1), NOW);
    let id = hold(&placed);
    report_call(&state, "hold", NOW + 1, Some(4), NOW + 2);
    let next = extension("next", 2, id);
    let pending = verdict(&state, next, NOW + 3);
    assert_eq!(pending["decision"], "pending");
    assert_eq!(pending["limit"]["spent_nanos"], 4 * DOLLAR);
    assert!(state.flush_budget_mirror().unwrap());
    cards::tests::approve_once(&state, pending["card_id"].as_str().unwrap(), NOW + 4).await;
    let retry = extension("next", 0, id);
    assert_eq!(hold(&verdict(&state, retry, NOW + 5)), id);
    assert_eq!(spent_today(&state, NOW + 5), [4, 2, 0]);
}

#[test]
fn a_model_step_keeps_its_first_quote_across_a_restart_and_a_price_change() {
    use crate::ops::budget_verdict_for_module_with_clock;

    let ask = |state: &SharedState, mut params: Value, now| {
        params["kind"] = json!("model");
        params["credential_id"] = json!("apikey:example:one");
        budget_verdict_for_module_with_clock(state, &params, "broca", || now).unwrap()
    };
    for (first, retry) in [(Some(DOLLAR), None), (None, Some(6 * DOLLAR))] {
        let directory = tempfile::tempdir().unwrap();
        let open = || {
            let state = crate::state::leased_test_state(&directory);
            limits(&state, json!({"overall":{"day_usd":5},"at_limit":"refuse"}));
            crate::hydrate_startup(&state);
            state.reconcile_budget_in_utc_for_test(NOW);
            state
        };
        let state = open();
        let placed = ask(&state, with_estimate("placement", DOLLAR), NOW);
        let id = hold(&placed);
        let granted = ask(&state, step("step-one", id, first), NOW + 1);
        assert_eq!(hold(&granted), id);
        assert!(state.flush_budget_mirror().unwrap());
        drop(state);

        let state = open();
        let before = state.with_budget_ledger(|ledger, _, _| ledger.holds.clone());
        assert_eq!(ask(&state, step("step-one", id, retry), NOW + 2), granted);
        assert_eq!(
            day(&state, NOW + 2)["held_nanos"],
            DOLLAR + first.unwrap_or_default()
        );
        assert_eq!(
            state.with_budget_ledger(|ledger, _, _| ledger.holds.clone()),
            before
        );
        assert!(!state.flush_budget_mirror().unwrap());
        // The same price is too high on a genuinely new step.
        assert_eq!(
            ask(&state, step("step-two", id, Some(6 * DOLLAR)), NOW + 3)["decision"],
            "refuse"
        );
    }
}

pub(super) fn step(request_id: &str, id: &str, estimate: Option<i64>) -> Value {
    let mut params =
        estimate.map_or_else(|| unpriced(request_id), |n| with_estimate(request_id, n));
    params["hold_id"] = json!(id);
    params
}

fn day(state: &SharedState, at: i64) -> Value {
    status(state, at)["overall"]["day"].clone()
}

#[test]
fn budget_unpriced_extension_preserves_the_reservation_and_refreshes_expiry() {
    for opening in [None, Some(DOLLAR)] {
        let state = five_dollar_limit("refuse", 0);
        let placed = verdict(
            &state,
            opening.map_or_else(|| unpriced("run"), |n| with_estimate("run", n)),
            NOW,
        );
        let id = hold(&placed);
        let priced = step("priced", id, Some(DOLLAR));
        let priced_reply = verdict(&state, priced.clone(), NOW + 1);
        assert_eq!(hold(&priced_reply), id);
        let estimated = DOLLAR + opening.unwrap_or_default();
        assert_eq!(day(&state, NOW + 1)["held_nanos"], estimated);

        let unknown = step("unknown", id, None);
        let extended = verdict(&state, unknown.clone(), NOW + 2);
        assert_eq!(hold(&extended), id);
        assert_eq!(extended["hold_expires_at_ms"], NOW + 2 + IDLE);
        assert_eq!(day(&state, NOW + 2)["held_nanos"], estimated);
        let saved = state.with_budget_ledger(|ledger, _, _| ledger.holds.clone());
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        assert_eq!(
            state.with_budget_ledger(|ledger, _, _| ledger.holds.clone()),
            saved
        );
        assert_eq!(day(&state, NOW + 3)["held_nanos"], estimated);
        assert_eq!(verdict(&state, unknown, NOW + 3), extended);
        assert_eq!(verdict(&state, priced, NOW + 4), extended);
        assert_eq!(
            verdict(&state, step("unknown", id, Some(0)), NOW + 5),
            extended
        );
        assert_eq!(verdict(&state, step("priced", id, None), NOW + 6), extended);
        assert!(!state.flush_budget_mirror().unwrap());
    }
}

#[tokio::test]
async fn budget_unpriced_extension_uses_the_same_hold_rules_as_a_priced_step() {
    for estimate in [None, Some(1)] {
        let state = five_dollar_limit("refuse", 0);
        let missing = verdict(&state, step("recover", "old-hold", estimate), NOW);
        assert_eq!(hold(&missing), "old-hold");
        let placed = verdict(&state, with_estimate("run", DOLLAR), NOW);
        let id = hold(&placed);
        let released =
            dispatch_with_clock(&state, OP_BUDGET_RELEASE, json!({"hold_id":id}), || NOW + 1)
                .unwrap();
        assert_eq!(released["released"], true);

        for (request_id, at) in [("released", NOW + 2), ("expired", NOW + IDLE + 3)] {
            let mut params = step(request_id, id, estimate);
            params["agent_id"] = json!("other-agent");
            params["project_id"] = json!("other-project");
            let reply = crate::ops::budget_verdict_for_module_with_clock(
                &state,
                &params,
                "other-spender",
                || at,
            )
            .unwrap();
            assert_eq!(hold(&reply), id);
            assert_eq!(reply["hold_expires_at_ms"], at + IDLE);
            state.with_budget_ledger(|ledger, _, _| {
                let current = ledger.holds.by_increment(request_id).unwrap();
                assert_eq!(current.owner().project_id.as_deref(), Some("pj-example"));
                assert_eq!(current.owner().agent_id, None);
                assert!(!current.is_released());
            });
        }

        let mut media = with_estimate("media", 1);
        media["kind"] = json!("media");
        media["agent_id"] = json!("example-agent");
        media["media"] = json!({"kind":"speech", "use":"alfonso", "provider":"example-provider",
            "model":"example-model", "output":"one greeting"});
        let ask = verdict(&state, media.clone(), NOW + IDLE + 4);
        assert_eq!(ask["decision"], "ask");
        let card_id = ask["card_id"].as_str().unwrap();
        // The approved media placement itself is valid; ordinary steps can't join it.
        cards::tests::approve_once(&state, card_id, NOW + IDLE + 5).await;
        let media = verdict(&state, media, NOW + IDLE + 6);
        assert_eq!(
            refusal(&state, step("media-step", hold(&media), estimate)),
            malformed("hold_id")
        );
    }
}

#[tokio::test]
async fn budget_unpriced_extension_at_the_limit_keeps_the_hold_until_card_approval() {
    let state = five_dollar_limit("card", 0);
    let placement = verdict(&state, with_estimate("run", 5 * DOLLAR), NOW);
    let id = hold(&placement);
    let unknown = step("step", id, None);
    let mut quiet = unknown.clone();
    quiet["card"] = json!("never");
    assert_eq!(verdict(&state, quiet, NOW + 1)["decision"], "refuse");
    let pending = verdict(&state, unknown.clone(), NOW + 2);
    assert_eq!(pending["decision"], "pending");
    assert_eq!(pending["limit"]["spent_nanos"], 5 * DOLLAR);
    let card_id = pending["card_id"].as_str().unwrap();
    let card = state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment("step").is_none());
        assert_eq!(
            ledger.holds.by_hold_id(id).unwrap().deadline_ms(),
            NOW + IDLE
        );
        ledger.cards()[card_id].clone()
    });
    assert_eq!(card.hold_id.as_deref(), Some(id));
    assert_eq!(
        cards::filing(&card).unwrap()["facts"][2],
        json!({"label":"Price", "value":"Not known"})
    );
    assert_eq!(
        verdict(&state, step("step", id, Some(DOLLAR)), NOW + 3),
        pending
    );
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(verdict(&state, unknown.clone(), NOW + 3), pending);
    cards::tests::approve_once(&state, card_id, NOW + 4).await;
    let approved = verdict(&state, step("step", id, Some(DOLLAR)), NOW + 5);
    assert_eq!(hold(&approved), id);
    assert_eq!(approved["hold_expires_at_ms"], NOW + 5 + IDLE);
    assert_eq!(day(&state, NOW + 5)["held_nanos"], 5 * DOLLAR);
}

#[test]
fn budget_unpriced_extension_expiry_distinguishes_silence_from_an_unresolved_report() {
    let state = five_dollar_limit("refuse", 0);
    for request in ["silent", "released", "unresolved", "reported"] {
        let placed = verdict(&state, with_estimate(request, DOLLAR), NOW);
        let id = hold(&placed);
        for n in 1..=2 {
            let extended = verdict(&state, step(&format!("{request}:{n}"), id, None), NOW + n);
            assert_eq!(hold(&extended), id);
        }
        if request == "released" {
            dispatch_with_clock(&state, OP_BUDGET_RELEASE, json!({"hold_id":id}), || NOW + 3)
                .unwrap();
        }
    }
    let event = report(&state, "reported", NOW + 4);
    price_amount(&state, &event, 7);
    let unresolved = report(&state, "unresolved", NOW + 5);
    state.reconcile_budget_at(AFTER_EXPIRY, zone("UTC"));
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    let expired = status(&state, AFTER_EXPIRY);
    assert_eq!(expired["unknown_cost_requests"], 2);
    for period in ["day", "month"] {
        let row = &expired["overall"][period];
        assert_eq!(row["held_nanos"], 0);
        assert_eq!(row["priced_nanos"], 7);
        assert_eq!(row["estimated_nanos"], DOLLAR);
    }

    price_amount(&state, &unresolved, 11);
    state.reconcile_budget_at(AFTER_EXPIRY, zone("UTC"));
    let only_silent = status(&state, AFTER_EXPIRY);
    assert_eq!(only_silent["unknown_cost_requests"], 1);
    assert_counts(&only_silent, 18);

    let late = report(&state, "silent", NOW + 6);
    price_amount(&state, &late, 13);
    state.reconcile_budget_at(AFTER_EXPIRY, zone("UTC"));
    let settled = status(&state, AFTER_EXPIRY);
    assert!(settled.get("unknown_cost_requests").is_none());
    assert_counts(&settled, 31);
}
