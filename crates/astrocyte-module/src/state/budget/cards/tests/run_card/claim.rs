use super::*;

mod clean_close;
mod end_evidence;
mod one_question;
mod pause;
mod placement;
mod proof;
mod recheck;
mod replay;
mod retirement;
mod reuse;

const AT: i64 = FIRST_OF_MONTH + 10;
const MACHINE: &str = "00000000000000000000000000000001";

fn saved(state: &SharedState, id: &str) -> BudgetCard {
    state.with_budget_ledger(|ledger, _, _| ledger.cards()[id].clone())
}

fn ready(state: &SharedState, day: u64) {
    prepare(state, day, 100);
    state.identify_budget_computer_from_hello_at(Some(MACHINE), AT);
}

fn step(id: &str, nanos: u64, hold: Option<&str>) -> Value {
    let mut params = request(id, 0, hold);
    params["est_cost_nanos"] = json!(nanos);
    params["run_id"] = json!("run");
    params
}

fn admit(state: &SharedState, params: &Value, spender: &str, now: i64) -> Value {
    crate::ops::budget_verdict_for_module_with_clock(state, params, spender, || now).unwrap()
}

async fn approve(state: &SharedState, reply: &Value, choice: &str, expires: Option<i64>) -> String {
    let id = pending_id(reply).to_owned();
    let created = saved(state, &id).created_at_ms;
    let peer = Fake::default();
    state.flush_budget_mirror().unwrap();
    tick(state, &peer, created + 1).await;
    assert!(state.flush_budget_mirror().unwrap());
    {
        let mut observed = peer.0.lock().unwrap();
        let filed = observed
            .filings
            .iter()
            .find(|f| f["requester_ref"] == id)
            .unwrap();
        assert_eq!(filed["options"][0]["id"], choice);
        if let Some(expires) = expires {
            observed.records.get_mut(&id).unwrap()["expires_at_ms"] = json!(expires);
        }
    }
    peer.answer(&id, "answered", Some(choice), true);
    tick(state, &peer, created + 2).await;
    assert_eq!(saved(state, &id).state, "approved");
    id
}

fn reload_at(state: &SharedState, now: i64) {
    state.flush_budget_mirror().unwrap();
    state.reload_budget_with_clock(|| now).unwrap();
}

fn holds(state: &SharedState, id: &str) -> Option<astrocyte_core::budget_holds::Hold> {
    state.with_budget_ledger(|ledger, _, _| ledger.holds.by_increment(id).cloned())
}

fn approve_again(state: &SharedState, params: &Value, now: i64) -> Value {
    admit(state, params, "broca", now)
}

#[tokio::test]
async fn copy_restore_limit_change_before_identification_withdraws_only_at_home() {
    let away = "00000000000000000000000000000002";
    for owner in [MACHINE, away] {
        let dir = tempfile::tempdir().unwrap();
        let state = leased_test_state(&dir);
        ready(&state, 5);
        let placed = approve_again(&state, &step("run", ONE_DOLLAR, None), AT);
        let hold = placed["hold_id"].as_str().unwrap();
        let question = approve_again(&state, &step("extra", 5 * ONE_DOLLAR, Some(hold)), AT + 1);
        let id = pending_id(&question);
        let peer = Fake::default();
        flush_and_file(&state, &peer, AT + 2).await;
        let filed = saved(&state, id);
        assert!(filed.elicitation_id.is_some());
        peer.0.lock().unwrap().calls.clear();
        drop(state);

        // The new settings can retire the question before the service names
        // this computer. Only the original computer may withdraw the filing.
        let state = leased_test_state(&dir);
        prepare(&state, 10, 100);
        state.reload_budget_with_clock(|| AT + 3).unwrap();
        let stale = saved(&state, id);
        assert_eq!(stale.state, "abandoned");
        assert_eq!(stale.elicitation_id, filed.elicitation_id);
        state.with_budget_ledger(|ledger, _, _| {
            let h = ledger.holds.by_increment("run").unwrap();
            assert!(ledger.run_cards_targeting(h).next().is_none());
            assert!(ledger.live_run_cards().next().is_none());
        });
        let batch = state.cards_to_take_back(AT + 3);
        assert_eq!(batch, [stale]);
        tick(&state, &peer, AT + 4).await;
        assert!(peer.0.lock().unwrap().calls.is_empty());
        state.identify_budget_computer_from_hello_at(Some(owner), AT + 5);
        state.take_back_cards(&peer, batch, AT + 6).await;
        tick(&state, &peer, AT + 7).await;
        {
            let seen = peer.0.lock().unwrap();
            assert_eq!(seen.calls.len(), usize::from(owner == MACHINE));
            assert_eq!(
                seen.records[id]["state"],
                if owner == MACHINE {
                    "withdrawn"
                } else {
                    "pending"
                }
            );
        }
        assert!(state.cards_to_take_back(AT + 7).is_empty());
        reload_at(&state, AT + 8);
        let restored = saved(&state, id);
        assert_eq!(restored.state, "abandoned");
        assert_eq!(restored.elicitation_id.is_some(), owner == MACHINE);
        assert!(state.cards_to_take_back(AT + 8).is_empty());
    }
}

#[tokio::test]
async fn copy_restore_rechecks_a_claimed_grant_before_another_step() {
    let away = "00000000000000000000000000000002";
    for history in [true, false] {
        for owner in [MACHINE, away] {
            let dir = tempfile::tempdir().unwrap();
            let state = leased_test_state(&dir);
            ready(&state, 5);
            if history {
                state.save_fleet_totals(AT).unwrap();
            }
            let original = step("paid", 6 * ONE_DOLLAR, None);
            let id = approve(
                &state,
                &approve_again(&state, &original, AT),
                ALLOW_RUN,
                None,
            )
            .await;
            let yes = approve_again(&state, &original, AT + 3);
            let hold = yes["hold_id"].as_str().unwrap();
            let mut next = step("next", 1, Some(hold));
            next["card"] = json!("never");
            let used = saved(&state, &id);
            assert_eq!(used.first_use().unwrap().used_at_ms, AT + 3);
            assert!(state.flush_budget_mirror().unwrap());
            state.close_budget_ledger(true).unwrap();
            drop(state);

            let state = leased_test_state(&dir);
            prepare(&state, 5, 100);
            state.reload_budget_with_clock(|| AT + 4).unwrap();
            assert_eq!(approve_again(&state, &next, AT + 4)["decision"], "refuse");
            assert!(holds(&state, "next").is_none());
            assert_eq!(saved(&state, &id), used);
            state.identify_budget_computer_from_hello_at(Some(owner), AT + 5);
            let result = approve_again(&state, &next, AT + 5);
            if owner == MACHINE {
                assert_eq!(result["hold_id"], hold);
                assert_eq!(
                    holds(&state, "next").unwrap().original_estimate("next"),
                    Some(1)
                );
            } else {
                assert_eq!(result["decision"], "refuse");
                assert!(holds(&state, "next").is_none());
                assert!(state.cards_to_take_back(AT + 5).is_empty());
                reload_at(&state, AT + 6);
                state.identify_budget_computer_from_hello_at(Some(MACHINE), AT + 7);
                assert_eq!(approve_again(&state, &next, AT + 7)["decision"], "refuse");
                assert!(holds(&state, "next").is_none());
                assert_eq!(saved(&state, &id).state, "abandoned");
                assert_eq!(saved(&state, &id).elicitation_id, None);
            }
            assert_eq!(
                holds(&state, "paid").unwrap().original_estimate("paid"),
                Some(6 * ONE_DOLLAR)
            );
            assert_eq!(saved(&state, &id).first_use(), used.first_use());
        }
    }
}

#[tokio::test]
async fn run_card_claim_below_limit_reloads_then_uses_exact_ceiling_and_retires_one_nano_over() {
    let state = test_state();
    ready(&state, 5);
    let other = approve_again(&state, &request("other", 5, None), AT);
    let initial = step("initial", 8 * CENT, None);
    let pending = approve_again(&state, &initial, AT);
    let id = approve(&state, &pending, ALLOW_RUN, None).await;
    let question = saved(&state, &id);
    assert_eq!(run_question(&question).unwrap().extra_nanos, ONE_DOLLAR);
    assert!(state.budget_release(other["hold_id"].as_str().unwrap(), AT + 3));
    let now = AT + 120_004;
    let first = approve_again(&state, &initial, now);
    assert_eq!(first["decision"], "allow");
    let hold = first["hold_id"].as_str().unwrap();
    reload_at(&state, now);
    assert_eq!(saved(&state, &id).first_use().unwrap().used_at_ms, now);
    assert!(state.with_budget_ledger(|ledger, _, _| ledger.run_card("initial").is_none()));
    assert_eq!(approve_again(&state, &initial, now), first);

    let mut exact = step("exact", 6 * ONE_DOLLAR - 8 * CENT, Some(hold));
    exact["card"] = json!("never");
    assert_eq!(approve_again(&state, &exact, now + 1)["hold_id"], hold);
    let after = holds(&state, "exact").unwrap();
    assert_eq!(
        after.original_estimate("exact"),
        Some(6 * ONE_DOLLAR - 8 * CENT)
    );
    assert_eq!(saved(&state, &id).state, "approved");

    let mut too_large = step("excess", 1, Some(hold));
    too_large["card"] = json!("never");
    assert_eq!(
        approve_again(&state, &too_large, now + 2)["decision"],
        "refuse"
    );
    assert!(holds(&state, "excess").is_none());
    reload_at(&state, now + 3);
    let retired = saved(&state, &id);
    assert_eq!(retired.state, "abandoned");
    assert_eq!(retired.first_use().unwrap().used_at_ms, now);
}

#[tokio::test]
async fn run_card_claim_unproved_lookup_and_once_cannot_activate_reuse() {
    for (quote, choice, omit) in [
        (6, ALLOW_RUN, "run_id"),
        (6, ALLOW_RUN, "lookup"),
        (11, ALLOW, ""),
    ] {
        let state = test_state();
        ready(&state, 5);
        let ask = step("permission", quote * ONE_DOLLAR, None);
        let pending = approve_again(&state, &ask, AT);
        let mut retry = ask.clone();
        if omit == "lookup" {
            retry = json!({"kind":"model", "request_id":"permission", "est_cost_nanos":0, "card":"never"});
        } else if !omit.is_empty() {
            retry.as_object_mut().unwrap().remove(omit);
        }
        let replay = approve_again(&state, &retry, AT);
        if omit == "lookup" {
            assert_eq!(replay["decision"], "refuse");
        } else {
            assert_eq!(pending_id(&replay), pending_id(&pending));
        }
        let id = approve(&state, &pending, choice, None).await;
        reload_at(&state, AT + 3);
        let taken = approve_again(&state, &retry, AT + 3);
        assert_eq!(taken["decision"], "allow");
        let hold = holds(&state, "permission").unwrap();
        assert_eq!(
            hold.original_estimate("permission"),
            Some(quote * ONE_DOLLAR)
        );
        assert_eq!(
            hold.placement_terms()
                .unwrap()
                .run_binding
                .as_ref()
                .unwrap()
                .run
                .run_id,
            "run"
        );
        reload_at(&state, AT + 4);
        assert_eq!(saved(&state, &id).state, "abandoned");
        assert!(saved(&state, &id).first_use().is_none());
        assert_eq!(approve_again(&state, &ask, AT + 4), taken);
        let mut different = ask.clone();
        different["run_id"] = json!("other-run");
        assert_eq!(
            approve_again(&state, &different, AT + 4)["decision"],
            "refuse"
        );
        let mut next = step("next", 1, taken["hold_id"].as_str());
        next["card"] = json!("never");
        assert_eq!(approve_again(&state, &next, AT + 4)["decision"], "refuse");
        assert_eq!(holds(&state, "permission").unwrap(), hold);
    }
}

#[tokio::test]
async fn run_card_claim_unmarked_served_lookup_by_the_runner_claims_only_once() {
    let state = test_state();
    ready(&state, 5);
    let ask = step("permission", 6 * ONE_DOLLAR, None);
    let pending = approve_again(&state, &ask, AT);
    let id = approve(&state, &pending, ALLOW_RUN, None).await;
    reload_at(&state, AT + 3);
    let before = saved(&state, &id);
    let lookup =
        json!({"kind":"model", "request_id":"permission", "est_cost_nanos":0, "card":"never"});
    let reply = admit(&state, &lookup, "unknown", AT + 3);
    assert_eq!(reply["decision"], "refuse");
    assert_eq!(saved(&state, &id), before);
    assert!(holds(&state, "permission").is_none());

    let claimed = approve_again(&state, &lookup, AT + 3);
    assert_eq!(claimed["decision"], "allow");
    reload_at(&state, AT + 4);
    assert_eq!(approve_again(&state, &ask, AT + 4), claimed);
    let consumed = saved(&state, &id);
    assert_eq!(consumed.state, "abandoned");
    assert!(consumed.first_use().is_none());
    assert_eq!(
        holds(&state, "permission")
            .unwrap()
            .original_estimate("permission"),
        Some(6 * ONE_DOLLAR)
    );
}

fn set_sign_in_limit(state: &SharedState, amount: u64) {
    state.0.desired.write().unwrap().config.spend_limits.sign_in = serde_json::from_value(json!({
        "original": {"month_usd": amount}
    }))
    .unwrap();
}

fn set_paid(state: &SharedState, sign_in: u64, overall: u64) {
    use astrocyte_core::budget_totals::Scope;
    let mut published = state.0.budget.published.write().unwrap();
    let totals = std::sync::Arc::make_mut(published.totals.as_mut().unwrap());
    totals
        .scopes
        .entry(Scope::SignIn("original".into()))
        .or_default()
        .month_nanos = i128::from(sign_in);
    totals.scopes.entry(Scope::Overall).or_default().day_nanos = i128::from(overall);
}

#[tokio::test]
async fn run_card_claim_and_reuse_distinguish_named_overflow_from_other_overflow() {
    use cortexkit_role_budget::MAX_NANOS;
    for (reuse, quote, choice) in [
        (false, 6, ALLOW_RUN),
        (false, 11, ALLOW),
        (true, 6, ALLOW_RUN),
    ] {
        for named_sign_in in [false, true] {
            for named_overflows in [false, true] {
                let state = test_state();
                ready(&state, if named_sign_in { 30 } else { 5 });
                set_sign_in_limit(&state, if named_sign_in { 5 } else { 30 });
                let mut ask = step("permission", quote * ONE_DOLLAR, None);
                let pending = approve_again(&state, &ask, AT);
                let id = approve(&state, &pending, choice, None).await;
                if reuse {
                    let claimed = approve_again(&state, &ask, AT + 3);
                    assert_eq!(claimed["decision"], "allow");
                    ask = step("use", 1, claimed["hold_id"].as_str());
                }
                reload_at(&state, AT + 4);
                let target = if named_overflows == named_sign_in {
                    "sign_in"
                } else {
                    "overall"
                };
                if target == "sign_in" {
                    set_paid(&state, MAX_NANOS, 0);
                } else {
                    set_paid(&state, 0, MAX_NANOS);
                }
                let refused = approve_again(&state, &ask, AT + 4);
                assert_eq!(refused["decision"], "refuse");
                assert_eq!(
                    refused["limit"]["scope"],
                    if named_overflows { "sign_in" } else { target }
                );
                assert!(holds(&state, ask["request_id"].as_str().unwrap()).is_none());
                reload_at(&state, AT + 5);
                let card = saved(&state, &id);
                assert_eq!(
                    card.state,
                    if named_overflows {
                        "abandoned"
                    } else {
                        "approved"
                    }
                );
                assert_eq!(card.first_use().is_some(), reuse);
            }
        }
    }
}

#[tokio::test]
async fn run_card_claim_on_second_limit_only_consumes_the_answer_when_replaced() {
    for may_file in [false, true] {
        let state = test_state();
        ready(&state, 10);
        set_sign_in_limit(&state, 5);
        let mut ask = step("permission", 6 * ONE_DOLLAR, None);
        let pending = approve_again(&state, &ask, AT);
        let id = approve(&state, &pending, ALLOW_RUN, None).await;
        if !may_file {
            ask["card"] = json!("never");
        }
        set_paid(&state, 0, 5 * ONE_DOLLAR);
        reload_at(&state, AT + 3);
        let reply = approve_again(&state, &ask, AT + 3);
        assert!(holds(&state, "permission").is_none());
        if may_file {
            let new = pending_id(&reply);
            assert_ne!(id, new);
            let card = saved(&state, new);
            assert!(card.names_run());
            assert!(run_question(&card).is_none());
            assert_eq!(card.limit.scope, "sign_in");
            assert_eq!(card.further_limits[0]["scope"], "overall");
            assert_eq!(saved(&state, &id).state, "abandoned");
        } else {
            assert_eq!(reply["decision"], "refuse");
            assert_eq!(reply["limit"]["scope"], "overall");
            assert_eq!(saved(&state, &id).state, "approved");
            set_paid(&state, 0, 0);
            assert_eq!(approve_again(&state, &ask, AT + 4)["decision"], "allow");
        }
    }
}

#[tokio::test]
async fn run_card_claim_failed_pass_keeps_the_answer_and_an_oversized_grant() {
    let fail = |state: &SharedState| {
        // An unrepresentable reconciliation clock fails the pass without
        // replacing the totals that the next verdict would otherwise use.
        state.reconcile_budget_at(
            i64::MAX,
            crate::state::budget::BudgetTimezone::Local("UTC".parse().unwrap()),
        );
    };
    for presence in [false, true] {
        let state = test_state();
        ready(&state, 5);
        state.publish_card_capabilities(Some(capabilities_with_presence(presence)));
        let ask = step("permission", 6 * ONE_DOLLAR, None);
        let pending = approve_again(&state, &ask, AT);
        let id = approve(
            &state,
            &pending,
            if presence { ALLOW_RUN } else { ALLOW },
            None,
        )
        .await;
        let recover = || {
            state.reconcile_budget_at(
                AT + 5,
                crate::state::budget::BudgetTimezone::Local("UTC".parse().unwrap()),
            )
        };
        let events = || state.with_budget_ledger(|ledger, _, _| ledger.events().clone());
        fail(&state);
        let before = events();
        let refused = approve_again(&state, &ask, AT + 3);
        assert_eq!(refused["decision"], "refuse");
        assert_eq!(refused["limit"]["scope"], "overall");
        let prior = saved(&state, &id);
        for at in [AT + 3, AT + 4] {
            crate::state::budget::tests::assert_unsettled(&state, &ask, "broca", at);
            assert_eq!(saved(&state, &id), prior);
        }
        assert!(holds(&state, "permission").is_none());
        assert_eq!(before, events());
        assert_eq!(saved(&state, &id).state, "approved");
        recover();
        let allowed = approve_again(&state, &ask, AT + 5);
        assert_eq!(allowed["decision"], "allow");
        assert_eq!(saved(&state, &id).first_use().is_some(), presence);
        if presence {
            let mut large = step("large", 10 * ONE_DOLLAR, allowed["hold_id"].as_str());
            large["card"] = json!("never");
            fail(&state);
            assert_eq!(approve_again(&state, &large, AT + 5)["decision"], "refuse");
            crate::state::budget::tests::assert_unsettled(&state, &large, "broca", AT + 5);
            assert_eq!(saved(&state, &id).state, "approved");
            assert_eq!(before, events());
            assert!(holds(&state, "large").is_none());
            recover();
            assert_eq!(approve_again(&state, &large, AT + 6)["decision"], "refuse");
            assert_eq!(
                crate::state::budget::tests::waiting_reader(&state, &large, "broca", AT + 6)
                    ["decision"],
                "refuse"
            );
            assert_eq!(saved(&state, &id).state, "abandoned");
        }
    }

    let state = test_state();
    ready(&state, 5);
    let plain = request("unmarked", 6, None);
    let pending = approve_again(&state, &plain, AT);
    let id = approve(&state, &pending, ALLOW, None).await;
    assert!(!saved(&state, &id).names_run());
    fail(&state);
    assert_eq!(approve_again(&state, &plain, AT + 3)["decision"], "allow");
    assert_eq!(
        holds(&state, "unmarked")
            .unwrap()
            .original_estimate("unmarked"),
        Some(6 * ONE_DOLLAR)
    );
}

#[tokio::test]
async fn run_card_claim_after_forty_minutes_requires_saved_hold_but_not_its_owner_fields() {
    for (omit_hold, expired_answer) in [(false, false), (true, false), (true, true)] {
        let state = test_state();
        ready(&state, 5);
        let placement = admit(&state, &request("placement", 2, None), "striatum", AT);
        let hold_id = placement["hold_id"].as_str().unwrap();
        let target = holds(&state, "placement").unwrap();
        let ask = step("extension", 4 * ONE_DOLLAR, Some(hold_id));
        let pending = approve_again(&state, &ask, AT);
        let now = AT + FORTY_MINUTES;
        let id = approve(&state, &pending, ALLOW_RUN, expired_answer.then_some(now)).await;
        reload_at(&state, now - 1);
        let mut retry = ask;
        let fields = retry.as_object_mut().unwrap();
        fields.remove("agent_id");
        if omit_hold {
            fields.remove("hold_id");
        }
        retry["card"] = json!("never");
        let reply = approve_again(&state, &retry, now);
        if expired_answer {
            assert_eq!(reply["decision"], "refuse");
            assert!(holds(&state, "extension").is_none());
            assert_eq!(holds(&state, "placement").unwrap(), target);
        } else {
            assert_eq!(reply["hold_id"], hold_id);
            let extended = holds(&state, "extension").unwrap();
            assert_eq!(extended.placement_id(), target.placement_id());
            assert_eq!(
                extended.original_estimate("extension"),
                Some(4 * ONE_DOLLAR)
            );
            assert!(extended.is_open(now));
        }
        reload_at(&state, now + 1);
        let card = saved(&state, &id);
        assert_eq!(card.first_use().is_some(), !omit_hold);
        assert_eq!(card.state, if omit_hold { "abandoned" } else { "approved" });
    }
}

#[tokio::test]
async fn run_card_claim_lost_target_uses_only_the_retrys_run_and_key() {
    for (key, run, spender, binds) in [
        ("K2", Some("run"), "broca", true),
        ("original", Some("R2"), "broca", true),
        ("K2", Some("R2"), "striatum", false),
        ("K2", None, "broca", false),
    ] {
        for ask_for_card in [false, true] {
            let state = test_state();
            ready(&state, 5);
            let first = admit(&state, &request("placement", 2, None), "striatum", AT);
            let id = first["hold_id"].as_str().unwrap();
            let before = holds(&state, "placement").unwrap().placement_id();
            let pending = approve_again(&state, &step("extension", 4 * ONE_DOLLAR, Some(id)), AT);
            let answered = approve(&state, &pending, ALLOW_RUN, None).await;
            let now = AT + FORTY_MINUTES;
            assert_eq!(
                admit(&state, &request("placement", 1, Some(id)), "striatum", now)["hold_id"],
                id
            );
            reload_at(&state, now);
            assert_ne!(holds(&state, "placement").unwrap().placement_id(), before);
            let mut retry = step(
                "extension",
                if ask_for_card { 5 * ONE_DOLLAR } else { 1 },
                Some(id),
            );
            retry["credential_id"] = json!(key);
            if let Some(run) = run {
                retry["run_id"] = json!(run);
            } else {
                retry.as_object_mut().unwrap().remove("run_id");
            }
            let reply = admit(&state, &retry, spender, now + 1);
            reload_at(&state, now + 2);
            assert_eq!(saved(&state, &answered).state, "abandoned");
            if ask_for_card {
                let new = saved(&state, pending_id(&reply));
                assert_eq!(new.credential_id.as_deref(), Some(key));
                assert_eq!(
                    new.named_run().map(|(r, _)| r.run_id),
                    run.filter(|_| binds).map(str::to_owned)
                );
                assert!(holds(&state, "extension").is_none());
            } else {
                assert_eq!(reply["hold_id"], id);
                let hold = holds(&state, "extension").unwrap();
                assert_eq!(hold.increment_credential("extension"), Some(key));
                assert_eq!(
                    hold.terms("extension")
                        .and_then(|terms| terms.run_binding.as_ref())
                        .map(|binding| binding.run.run_id.as_str()),
                    run.filter(|_| binds)
                );
            }
        }
    }
}

#[tokio::test]
async fn run_card_claim_with_unplaced_hold_id_is_intact_until_the_id_is_taken() {
    for taken in [false, true] {
        let state = test_state();
        ready(&state, 5);
        let mut ask = step("extension", 6 * ONE_DOLLAR, Some("unplaced"));
        let pending = approve_again(&state, &ask, AT);
        let id = pending_id(&pending);
        reload_at(&state, AT);
        assert_eq!(pending_id(&approve_again(&state, &ask, AT)), id);
        let id = approve(&state, &pending, ALLOW_RUN, None).await;
        if taken {
            assert_eq!(
                admit(
                    &state,
                    &request("taker", 1, Some("unplaced")),
                    "striatum",
                    AT + 3
                )["hold_id"],
                "unplaced"
            );
            ask["est_cost_nanos"] = json!(1);
        }
        reload_at(&state, AT + 4);
        let allowed = approve_again(&state, &ask, AT + 4);
        assert_eq!(allowed["hold_id"], "unplaced");
        assert_eq!(
            holds(&state, "extension").unwrap().request_id(),
            if taken { "taker" } else { "extension" }
        );
        reload_at(&state, AT + 5);
        assert_eq!(
            saved(&state, &id).state,
            if taken { "abandoned" } else { "approved" }
        );
        assert_eq!(saved(&state, &id).first_use().is_some(), !taken);
    }
}
