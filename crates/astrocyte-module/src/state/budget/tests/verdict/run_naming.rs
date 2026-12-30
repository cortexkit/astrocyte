use super::*;
use astrocyte_core::budget_holds::{
    store::{BudgetCard, CardTarget, FirstUse},
    RunBinding, RunIdentity, RunSpender, SavedField,
};
use cortexkit_role_budget::{decode_verdict_ask, ReleaseRequest};

const DOLLAR: u64 = 1_000_000_000;
const HOME: &str = "00000000000000000000000000000001";
const OTHER: &str = "00000000000000000000000000000002";
const BROCA: &str = "broca";
const HARNESS: &str = "thalamus-harness";

fn hello(state: &SharedState, machine: Option<&str>) {
    state.identify_budget_computer_from_hello_at(machine, NOW);
}

fn prepare(state: &SharedState, machine: Option<&str>, settings: Value, presence: bool) {
    limits(state, settings);
    hello(state, machine);
    state.publish_card_capabilities(Some(cards::tests::capabilities_with_presence(presence)));
    state.reconcile_budget_at(NOW, zone("UTC"));
}

fn settings() -> Value {
    json!({"overall":{"day_usd":5},"at_limit":"card"})
}

fn step(id: &str, run: &str, key: &str, nanos: u64, target: Option<&str>) -> Value {
    let mut params = json!({
        "request_id": id, "kind": "model", "run_id": run,
        "credential_id": key, "est_cost_nanos": nanos,
    });
    if let Some(target) = target {
        params["hold_id"] = json!(target);
    }
    params
}

fn ask(state: &SharedState, module: &str, params: &Value, at: i64) -> Value {
    let ask = decode_verdict_ask(params).unwrap();
    json!(state.budget_verdict(ask, module, at).unwrap())
}

fn card(state: &SharedState, reply: &Value) -> BudgetCard {
    assert_eq!(reply["decision"], "pending");
    let id = reply["card_id"].as_str().unwrap();
    state.with_budget_ledger(|ledger, _, _| ledger.cards()[id].clone())
}

fn binding(state: &SharedState, id: &str) -> Option<RunBinding> {
    state.with_budget_ledger(|ledger, _, _| {
        ledger
            .holds
            .by_increment(id)?
            .terms(id)?
            .run_binding
            .as_ref()
            .cloned()
    })
}

fn approve(state: &SharedState, mut card: BudgetCard, first_use: bool) -> BudgetCard {
    card.state = "approved".into();
    card.answered_at_ms = Some(NOW + 1);
    card.sent_state = "sent".into();
    card.elicitation_id = Some("example-approval".into());
    if first_use {
        card.proof.as_mut().unwrap().first_use = SavedField::Valid(FirstUse {
            used_at_ms: NOW + 1,
        });
    }
    state.with_budget_ledger(|ledger, _, _| ledger.stage_card(card.clone(), NOW + 1));
    card
}

#[test]
fn budget_run_naming_drops_only_the_claim_on_an_unbound_request() {
    for (module, key, bad_field) in [
        ("worker", "key", None),
        (BROCA, "", None),
        (BROCA, "key", Some("agent_id")),
        (HARNESS, "key", Some("project_id")),
    ] {
        let state = test_state();
        prepare(
            &state,
            Some(HOME),
            json!({"alfonso":{"owner":{"day_usd":5}},"at_limit":"card"}),
            true,
        );
        let placed = ask(
            &state,
            "striatum",
            &json!({"request_id":"place", "kind":"model", "est_cost_nanos":0,
            "agent_id":"owner", "project_id":"home", "credential_id":"key"}),
            NOW,
        );
        let mut claim = step("step", "run", key, 6 * DOLLAR, Some(hold(&placed)));
        if let Some(field) = bad_field {
            claim[field] = json!("wrong");
        }
        let pending = ask(&state, module, &claim, NOW + 1);
        let saved = card(&state, &pending);
        assert_eq!(saved.limit.scope_id, "owner");
        assert_eq!(saved.agent_id.as_deref(), Some("owner"));
        assert_eq!(saved.project_id.as_deref(), Some("home"));
        assert!(!saved.names_run());
        assert!(binding(&state, "step").is_none());
        assert!(!state.with_budget_ledger(|ledger, _, _| ledger
            .holds
            .by_request("place")
            .unwrap()
            .has_run_binding()));
    }
}

#[test]
fn budget_run_naming_cannot_upgrade_an_ordinary_question_on_either_sign_in() {
    for key in ["original", "other"] {
        let state = test_state();
        prepare(&state, Some(HOME), settings(), true);
        let first = json!({"request_id":"place", "kind":"model", "est_cost_nanos":6 * DOLLAR,
            "credential_id":"original", "agent_id":"owner"});
        let original = card(&state, &ask(&state, "striatum", &first, NOW));
        let claim = step("place", "run", key, 8 * DOLLAR, None);
        assert_eq!(card(&state, &ask(&state, BROCA, &claim, NOW + 1)), original);
        approve(&state, original, false);

        limits(
            &state,
            json!({"overall":{"day_usd":5},"alfonso":{"owner":{"day_usd":4}},"at_limit":"card"}),
        );
        let replacement = card(&state, &ask(&state, BROCA, &claim, NOW + 2));
        assert!(!replacement.names_run());
        assert_eq!(replacement.credential_id.as_deref(), Some("original"));
        assert_eq!(
            replacement.filing_request.as_ref().unwrap().spender_module,
            "striatum"
        );
        assert_eq!(replacement.estimate(), Some(6_000_000_000));
        assert_eq!(replacement.limit.scope, "alfonso");
        assert_eq!(replacement.further_limits[0]["scope"], "overall");
        approve(&state, replacement, false);
        let granted = ask(&state, BROCA, &claim, NOW + 3);
        assert!(binding(&state, "place").is_none());
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        assert_eq!(ask(&state, "striatum", &first, NOW + 4), granted);
        assert!(binding(&state, "place").is_none());
        assert_eq!(
            hold(&granted),
            state.with_budget_ledger(|ledger, _, _| {
                let hold = ledger.holds.by_request("place").unwrap();
                assert_eq!(hold.original_estimate("place"), Some(6 * DOLLAR));
                hold.hold_id().to_owned()
            })
        );
    }
}

#[test]
fn budget_run_naming_binding_survives_reload_and_never_upgrades_a_repeat() {
    let state = test_state();
    let key = "apikey:openai:cash";
    state.replace_vault_answers(BTreeMap::from([(
        key.into(),
        super::super::allowances::answer("0.50", "usd", "openai", NOW),
    )]));
    prepare(&state, Some(HOME), json!({}), true);
    let old = step("place", "old-run", key, DOLLAR, None);
    let placed = ask(&state, BROCA, &old, NOW);
    let id = hold(&placed);
    assert!(binding(&state, "place").is_none());
    limits(&state, settings());
    assert_eq!(
        ask(
            &state,
            BROCA,
            &step("place", "new-run", key, 9 * DOLLAR, None),
            NOW + 1
        ),
        placed
    );
    assert!(binding(&state, "place").is_none());

    let owner = |state: &SharedState| {
        state.with_budget_ledger(|ledger, _, _| {
            ledger.holds.by_request("place").unwrap().owner().clone()
        })
    };
    let original_owner = owner(&state);
    let first = step("first", "actual-run", key, DOLLAR, Some(id));
    let second = step("second", "actual-run", key, DOLLAR, Some(id));
    assert_eq!(hold(&ask(&state, HARNESS, &first, NOW + 2)), id);
    assert_eq!(hold(&ask(&state, HARNESS, &second, NOW + 2)), id);
    let saved = binding(&state, "first").unwrap();
    assert_eq!(
        saved.run,
        RunIdentity {
            runner: RunSpender::ThalamusHarness,
            run_id: "actual-run".into()
        }
    );
    assert_eq!(saved.limit.scope, "overall");
    assert_eq!(saved.limit.limit_nanos, 5_000_000_000);
    assert_eq!(saved.ordinal, 1);
    assert_eq!(binding(&state, "second").unwrap().ordinal, 2);
    assert_ne!(saved.counted_nanos, 0);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(binding(&state, "first"), Some(saved.clone()));
    assert_eq!(owner(&state), original_owner);
    assert!(binding(&state, "place").is_none());
    assert_eq!(hold(&ask(&state, HARNESS, &first, NOW + 3)), id);
    assert_eq!(binding(&state, "first"), Some(saved));
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_run_naming_saves_an_offer_only_for_an_eligible_quote_and_scope() {
    for (conditions, presence, covers, is_question) in [
        (settings(), true, false, true),
        (settings(), false, false, false),
        (settings(), true, true, false),
        (
            json!({"overall":{"day_usd":0},"at_limit":"card"}),
            true,
            false,
            false,
        ),
        (
            json!({"overall":{"day_usd":5},"sign_in":{"old":{"day_usd":5}},"at_limit":"card"}),
            true,
            false,
            false,
        ),
        (
            json!({"sign_in":{"old":{"day_usd":5}},"at_limit":"card"}),
            true,
            false,
            false,
        ),
    ] {
        let state = test_state();
        prepare(&state, Some(HOME), conditions, presence);
        let placed = ask(
            &state,
            "striatum",
            &json!({"request_id":"place", "kind":"model", "est_cost_nanos":4 * DOLLAR,
            "credential_id":"old"}),
            NOW,
        );
        // The zero-limit case has no positive reservation to start from.
        let target = placed.get("hold_id").and_then(Value::as_str);
        let mut claim = step("step", "run", "key", 0, target);
        claim["max_cost_nanos"] = json!(2 * DOLLAR);
        if covers {
            claim.as_object_mut().unwrap().remove("hold_id");
            claim["est_cost_nanos"] = json!(6 * DOLLAR);
            claim["max_cost_nanos"] = json!(6 * DOLLAR);
            claim["est_covers"] = json!("run");
        }
        let pending = card(&state, &ask(&state, BROCA, &claim, NOW + 1));
        assert!(pending.names_run());
        let question = pending.filing_request.as_ref().unwrap().run.as_ref();
        assert_eq!(question.is_some(), is_question);
        if let Some(question) = question {
            assert_eq!(pending.estimate(), Some(2_000_000_000));
            assert_eq!(question.run_counted_nanos, 4 * DOLLAR);
            assert_eq!(question.projected_nanos, 6 * DOLLAR);
            assert!(matches!(
                pending.proof.as_ref().unwrap().target.as_ref(),
                Some(CardTarget::Existing { .. })
            ));
            assert_eq!(
                cards::filing(&pending).unwrap()["options"][0]["id"],
                "allow_run"
            );
        }
        assert!(binding(&state, "step").is_none());
    }
}

#[test]
fn budget_run_naming_unknown_machine_defers_claim_and_use_until_identified() {
    for machine in [None, Some("not-a-machine-id")] {
        let state = test_state();
        prepare(&state, Some(HOME), settings(), true);
        let placed = ask(
            &state,
            BROCA,
            &step("place", "run", "key", 4 * DOLLAR, None),
            NOW,
        );
        let hold_id = hold(&placed);
        let over = |id| step(id, "run", "key", 2 * DOLLAR, Some(hold_id));
        let mut pending_ask = over("pending");
        pending_ask["run_id"] = json!("pending-run");
        let pending_reply = ask(&state, BROCA, &pending_ask, NOW + 1);
        let pending = card(&state, &pending_reply);
        let answer = approve(
            &state,
            card(&state, &ask(&state, BROCA, &over("answer"), NOW + 1)),
            false,
        );
        // Model a prior use in the same scope without staging a second open
        // question there. The answer's first use must replace that grant.
        let grant = approve(
            &state,
            BudgetCard {
                card_id: "prior-grant".into(),
                request_id: "grant".into(),
                ..answer.clone()
            },
            true,
        );
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget_with_clock(|| NOW + 2).unwrap();
        hello(&state, machine);
        let alone =
            json!({"request_id":"answer", "kind":"model", "est_cost_nanos":0, "card":"never"});
        for claim in [over("answer"), alone, over("next")] {
            let reply = ask(&state, BROCA, &claim, NOW + 2);
            assert_eq!(reply["decision"], "refuse");
            assert_eq!(waiting_reader(&state, &claim, BROCA, NOW + 2), reply);
            assert_eq!(reply["limit"]["scope"], "overall");
            assert_eq!(reply["limit"]["spent_nanos"], 4 * DOLLAR);
            assert!(!state.flush_budget_mirror().unwrap());
        }
        assert_eq!(ask(&state, BROCA, &pending_ask, NOW + 2), pending_reply);
        let new_run = step("new-crossing", "other-run", "key", 2 * DOLLAR, None);
        assert_eq!(ask(&state, BROCA, &new_run, NOW + 2)["decision"], "refuse");
        assert_eq!(
            hold(&ask(
                &state,
                BROCA,
                &step("low", "run", "key", 1, Some(hold_id)),
                NOW + 2
            )),
            hold_id
        );
        assert_eq!(binding(&state, "low").unwrap().run.run_id, "run");
        state.with_budget_ledger(|ledger, _, _| {
            for unchanged in [&pending, &answer, &grant] {
                assert_eq!(&ledger.cards()[&unchanged.card_id], unchanged);
            }
            assert_eq!(ledger.cards().len(), 3);
        });
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget_with_clock(|| NOW + 3).unwrap();
        hello(&state, Some(HOME));
        assert_eq!(hold(&ask(&state, BROCA, &over("answer"), NOW + 3)), hold_id);
        assert_eq!(hold(&ask(&state, BROCA, &over("next"), NOW + 3)), hold_id);
        state.with_budget_ledger(|ledger, _, _| {
            assert!(ledger.cards()[&answer.card_id].first_use().is_some());
            assert_eq!(ledger.cards()[&grant.card_id].state, "abandoned");
        });
        assert!(state.flush_budget_mirror().unwrap());

        state.reload_budget_with_clock(|| NOW + 4).unwrap();
        hello(&state, Some(OTHER));
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        state.with_budget_ledger(|ledger, _, _| {
            assert!(ledger
                .cards()
                .values()
                .all(|card| card.state == "abandoned"));
            let hold = ledger.holds.by_hold_id(hold_id).unwrap();
            assert_eq!(hold.original_estimate("answer"), Some(2 * DOLLAR));
            assert_eq!(hold.original_estimate("next"), Some(2 * DOLLAR));
        });
        assert_eq!(binding(&state, "low").unwrap().run.run_id, "run");
    }
}

#[test]
fn budget_run_naming_shared_hold_retires_authority_across_placements() {
    let state = test_state();
    prepare(&state, Some(HOME), settings(), true);
    let p1 = ask(
        &state,
        BROCA,
        &step("p1", "r1", "key", 2 * DOLLAR, None),
        NOW,
    );
    let p2 = ask(
        &state,
        BROCA,
        &step("p2", "r1", "key", 2 * DOLLAR, None),
        NOW,
    );
    let for_run = |id: &str, run: &str, incremental, target: &Value| {
        step(id, run, "key", incremental, Some(hold(target)))
    };
    let grant = approve(
        &state,
        card(
            &state,
            &ask(
                &state,
                BROCA,
                &for_run("original", "r1", 2 * DOLLAR, &p2),
                NOW + 1,
            ),
        ),
        true,
    );
    let foreign = card(
        &state,
        &ask(
            &state,
            BROCA,
            &for_run("foreign", "r2", 2 * DOLLAR, &p1),
            NOW + 1,
        ),
    );
    assert!(foreign.proof.as_ref().unwrap().run_mark.as_ref().is_some());
    assert!(binding(&state, "foreign").is_none());

    let joined = ask(
        &state,
        BROCA,
        &for_run("join", "r2", DOLLAR / 2, &p1),
        NOW + 2,
    );
    assert_eq!(hold(&joined), hold(&p1));
    assert_eq!(binding(&state, "join").unwrap().run.run_id, "r2");
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    for (run, target) in [("r1", &p2), ("r2", &p1)] {
        let next = card(
            &state,
            &ask(
                &state,
                BROCA,
                &for_run(&format!("next-{run}"), run, 2 * DOLLAR, target),
                NOW + 3,
            ),
        );
        assert!(next.proof.as_ref().unwrap().run_mark.as_ref().is_some());
        assert!(next.filing_request.as_ref().unwrap().run.is_absent());
    }
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[&grant.card_id].state, "abandoned");
        assert!(ledger.holds.by_increment("next-r1").is_none());
        assert!(ledger.holds.by_increment("next-r2").is_none());
    });
}

#[test]
fn budget_run_naming_release_requires_the_runner_and_the_exact_run_id() {
    let state = test_state();
    prepare(
        &state,
        Some(HOME),
        json!({"overall":{"day_usd":5},"sign_in":{"swap-key":{"day_usd":0}},"at_limit":"card"}),
        true,
    );
    let placed = ask(
        &state,
        BROCA,
        &step("placement", "run", "key", 4 * DOLLAR, None),
        NOW,
    );
    let id = hold(&placed);
    let grant = approve(
        &state,
        card(
            &state,
            &ask(
                &state,
                BROCA,
                &step("start", "run", "key", 2 * DOLLAR, Some(id)),
                NOW,
            ),
        ),
        true,
    );
    let decoy = card(
        &state,
        &ask(
            &state,
            HARNESS,
            &step("decoy", "run", "key", 6 * DOLLAR, None),
            NOW,
        ),
    );
    let missing = card(
        &state,
        &ask(
            &state,
            BROCA,
            &step("missing", "run", "other", 6 * DOLLAR, Some("gone")),
            NOW,
        ),
    );
    let swapped = card(
        &state,
        &ask(
            &state,
            BROCA,
            &step("swapped", "run", "swap-key", 1, Some("swap")),
            NOW,
        ),
    );
    assert_eq!(swapped.limit.scope, "sign_in");
    let release = |module: &str, hold_id: &str, run: &str| {
        state.budget_release_for_module(
            ReleaseRequest::new(hold_id).with_ended_run_id(run),
            module,
            NOW + 1,
        )
    };
    for malformed in ["".to_owned(), "\n".to_owned(), "x".repeat(513)] {
        assert_eq!(
            release(BROCA, id, malformed.as_str()),
            Err(("malformed".into(), "ended_run_id".into()))
        );
        assert!(!state.with_budget_ledger(|ledger, _, _| ledger
            .holds
            .by_hold_id(id)
            .unwrap()
            .is_released()));
    }
    assert!(release("striatum", id, "run").unwrap());
    assert!(release(HARNESS, id, "other").unwrap());
    assert!(!release(BROCA, "any", "run-extra").unwrap());
    let swap =
        |module| state.budget_release_for_module(ReleaseRequest::new("swap"), module, NOW + 1);
    assert!(!swap(HARNESS).unwrap());
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_hold_id(id).unwrap().is_released());
        assert_eq!(ledger.cards()[&grant.card_id], grant);
        assert_eq!(ledger.cards()[&decoy.card_id], decoy);
        assert_eq!(ledger.cards()[&swapped.card_id], swapped);
    });
    assert!(!swap(BROCA).unwrap());
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[&swapped.card_id].state, "abandoned");
        assert_eq!(ledger.cards()[&missing.card_id], missing);
        assert_eq!(ledger.cards()[&grant.card_id], grant);
    });
    assert!(!release(BROCA, "any", "run").unwrap());
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget_with_clock(|| NOW + 2).unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[&grant.card_id].state, "abandoned");
        assert_eq!(ledger.cards()[&missing.card_id].state, "abandoned");
        assert_eq!(ledger.cards()[&decoy.card_id], decoy);
    });
}

#[test]
fn budget_run_naming_replacement_retires_an_obsolete_denial_before_reload() {
    let state = test_state();
    prepare(&state, Some(HOME), settings(), true);
    let claim = step("step", "run", "key", 6 * DOLLAR, None);
    let mut previous = card(&state, &ask(&state, BROCA, &claim, NOW));
    state.with_budget_ledger(|ledger, _, _| {
        // Simulate an earlier filing whose ID sorts after its replacement.
        ledger.abandon_card(previous.clone(), NOW);
        previous.card_id = "budget-ffffffffffffffff-1-0".into();
        previous.state = "denied".into();
        previous.sent_state = "sent".into();
        previous.answered_at_ms = Some(NOW + 1);
        ledger.stage_card(previous.clone(), NOW + 1);
    });
    assert_eq!(ask(&state, BROCA, &claim, NOW + 2)["decision"], "refuse");
    limits(&state, json!({"overall":{"day_usd":4},"at_limit":"card"}));
    let second = ask(&state, BROCA, &claim, NOW + 3);
    assert_eq!(card(&state, &second).limit.limit_nanos, 4_000_000_000);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget_with_clock(|| NOW + 4).unwrap();
    assert_eq!(ask(&state, BROCA, &claim, NOW + 4), second);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[&previous.card_id].state, "abandoned");
        assert_eq!(
            ledger
                .cards()
                .values()
                .filter(|c| c.is_outstanding())
                .count(),
            1
        );
    });
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_run_naming_zero_step_checks_the_existing_reservation_on_a_new_key() {
    let state = test_state();
    prepare(
        &state,
        Some(HOME),
        json!({"overall":{"day_usd":5},"sign_in":{"second":{"day_usd":1}},"at_limit":"card"}),
        true,
    );
    let placed = ask(
        &state,
        BROCA,
        &step("initial", "run", "first", 2 * DOLLAR, None),
        NOW,
    );
    let claim = step("step", "run", "second", 0, Some(hold(&placed)));
    let pending = ask(&state, BROCA, &claim, NOW + 1);
    let saved = card(&state, &pending);
    assert_eq!(saved.limit.scope_id, "second");
    assert_eq!(saved.counted_nanos, 0);
    assert!(saved.proof.as_ref().unwrap().run_mark.as_ref().is_some());
    assert!(saved.filing_request.as_ref().unwrap().run.is_absent());
    assert!(binding(&state, "step").is_none());
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget_with_clock(|| NOW + 2).unwrap();
    assert_eq!(ask(&state, BROCA, &claim, NOW + 2), pending);
}

#[test]
fn budget_run_naming_quote_is_before_free_credit_but_projection_is_after_it() {
    for (has_price, projected) in [(false, 5_200_000_000), (true, 5_050_000_000)] {
        check_free_credit(has_price, projected);
    }
}

fn check_free_credit(has_price: bool, projected: u64) {
    let state = test_state();
    let key = "apikey:openai:cash";
    state.replace_vault_answers(BTreeMap::from([(
        key.into(),
        super::super::allowances::answer("0.15", "usd", "openai", NOW),
    )]));
    if has_price {
        // Last month's call establishes a price without consuming this month's credit.
        super::super::allowances::seed_call(&state, key, NOW - 3 * 86_400_000, 1, 10_000_000);
    }
    prepare(&state, Some(HOME), settings(), true);
    let first = step("initial", "run", "first", 5 * DOLLAR, None);
    let id = ask(&state, BROCA, &first, NOW);
    let mut claim = step("step", "run", key, 100_000_000, Some(hold(&id)));
    claim["max_cost_nanos"] = json!(200_000_000);
    let saved = card(&state, &ask(&state, BROCA, &claim, NOW + 1));
    let q = saved.filing_request.as_ref().unwrap().run.as_ref().unwrap();
    assert_eq!(saved.estimate(), Some(200_000_000));
    assert_eq!(q.extra_nanos, 2 * DOLLAR);
    assert_eq!(q.projected_nanos, projected);
    assert_eq!(q.run_counted_nanos, 5 * DOLLAR);
    assert_eq!(
        saved
            .proof
            .as_ref()
            .unwrap()
            .participants
            .as_ref()
            .unwrap()
            .len(),
        1
    );
    assert!(binding(&state, "step").is_none());
}

#[test]
fn budget_run_naming_uses_the_pinned_verdict_decoder() {
    let standard = step("step", "run", "key", DOLLAR, None);
    let mut invalid_kind = standard.clone();
    invalid_kind["kind"] = json!("search");
    let mut no_key = standard.clone();
    no_key.as_object_mut().unwrap().remove("credential_id");
    let invalid_ids = [String::new(), "a\u{7f}".into(), "x".repeat(513)];
    let invalid = invalid_ids.into_iter().map(|id| {
        let mut params = standard.clone();
        params["run_id"] = json!(id);
        params
    });
    for params in invalid.chain([invalid_kind, no_key]) {
        let error = decode_verdict_ask(&params).unwrap_err();
        assert_eq!(error.code, "malformed");
        assert_eq!(error.field, "run_id");
    }
    let state = test_state();
    let mut both = standard;
    both["strict_placement"] = json!(true);
    assert_eq!(
        state
            .budget_verdict(decode_verdict_ask(&both).unwrap(), BROCA, NOW)
            .unwrap_err(),
        ("malformed".into(), "strict_placement".into()),
    );
    assert_no_acknowledgement(&state, "step");
}

/// A router that only knows a tiny estimate places a run for zero once a key's
/// limit is used up. The person is then asked once, with the step's own price.
#[test]
fn budget_run_naming_placement_for_zero_leaves_the_only_card_to_the_step() {
    for (limit, spent) in [(5, 5 * DOLLAR), (4, 5 * DOLLAR)] {
        for strict in [false, true] {
            for card_named in [false, true] {
                let state = test_state();
                let day = |usd| json!({"sign_in":{"key":{"day_usd":usd}},"at_limit":"card"});
                prepare(&state, Some(HOME), day(5), true);
                let place = |id: &str, nanos: u64| {
                    let mut params = json!({"request_id":id, "kind":"model",
                        "est_cost_nanos":nanos, "agent_id":"owner", "credential_id":"key"});
                    if strict {
                        params["strict_placement"] = json!(true);
                    }
                    params
                };
                hold(&ask(&state, "striatum", &place("earlier", spent), NOW));
                limits(&state, day(limit));

                let mut search = place("message", 548_000);
                search["card"] = json!("never");
                assert_eq!(ask(&state, "striatum", &search, NOW)["decision"], "refuse");
                let mut zero = place("message", 0);
                if card_named {
                    zero["card"] = json!("never");
                }
                let placed = ask(&state, "striatum", &zero, NOW);
                let target = hold(&placed).to_owned();
                state.with_budget_ledger(|ledger, _, _| assert!(ledger.cards().is_empty()));

                let first = step(
                    "message:step-1",
                    "message",
                    "key",
                    37_644_000,
                    Some(&target),
                );
                let question = card(&state, &ask(&state, BROCA, &first, NOW));
                assert_eq!(question.estimated_nanos, 37_644_000);
                assert!(question.names_run());
                approve(&state, question, false);
                let allowed = ask(&state, BROCA, &first, NOW + 2);
                assert_eq!(hold(&allowed), target);
                state.with_budget_ledger(|ledger, _, _| {
                    assert_eq!(ledger.cards().len(), 1);
                    // Usage names the message, so it finds the step's reservation.
                    let hold = ledger.holds.by_request("message").unwrap();
                    assert_eq!(hold.hold_id(), target);
                });
            }
        }
    }
}

/// Steps on a subscription cost nothing extra. They name their run like any
/// other step, and must not ask a person to approve $0.00 at a passed limit.
#[test]
fn budget_run_naming_free_step_over_a_limit_asks_nobody() {
    for at_limit in ["card", "refuse"] {
        for (day_usd, spent) in [(5, 5 * DOLLAR), (5, 5 * DOLLAR + 1), (5, 9 * DOLLAR)] {
            for reserved in [0, 1] {
                let state = test_state();
                let day = |usd| json!({"overall":{"day_usd":usd},"at_limit":at_limit});
                prepare(&state, Some(HOME), day(100), true);
                let placed = step("run", "run", "plan", reserved, None);
                let target = hold(&ask(&state, BROCA, &placed, NOW)).to_owned();
                let other = step("other", "other", "paid", spent - reserved, None);
                hold(&ask(&state, BROCA, &other, NOW));
                limits(&state, day(day_usd));

                let free = step("run:step-2", "run", "plan", 0, Some(&target));
                assert_eq!(hold(&ask(&state, BROCA, &free, NOW + 1)), target);
                assert_eq!(hold(&ask(&state, BROCA, &free, NOW + 2)), target);
                state.with_budget_ledger(|ledger, _, _| assert!(ledger.cards().is_empty()));

                let paid = step("run:step-3", "run", "plan", 1, Some(&target));
                let expected = if at_limit == "card" {
                    "pending"
                } else {
                    "refuse"
                };
                assert_eq!(ask(&state, BROCA, &paid, NOW + 3)["decision"], expected);
            }
        }
    }
}
