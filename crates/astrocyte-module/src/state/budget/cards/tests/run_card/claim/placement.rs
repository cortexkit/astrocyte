//! Routing asks for a hold and names the run that a runner takes with it.

use super::*;
use crate::ops::budget_verdict_for_module_with_clock as serve;

mod release;
mod samples;
mod saved_card;

const AWAY: &str = "00000000000000000000000000000002";
/// What the first step costs in these tests. The card then offers one dollar.
const FIRST: u64 = 8 * CENT;

fn place(id: &str, nanos: u64) -> Value {
    let mut params = request(id, 0, None);
    params["est_cost_nanos"] = json!(nanos);
    params["strict_placement"] = json!(true);
    params["run"] = json!({"runner":"broca", "run_id":"run"});
    params
}

fn routing(state: &SharedState, params: &Value, now: i64) -> Value {
    admit(state, params, "striatum", now)
}

fn without(params: &Value, member: &str) -> Value {
    let mut params = params.clone();
    params.as_object_mut().unwrap().remove(member);
    params
}

fn with(params: &Value, member: &str, value: Value) -> Value {
    let mut params = params.clone();
    params[member] = value;
    params
}

fn no_card(params: &Value) -> Value {
    with(params, "card", json!("never"))
}

/// Reserve this much for other work with the same key.
fn reserve(state: &SharedState, id: &str, nanos: u64) {
    let other = with(&request(id, 0, None), "est_cost_nanos", json!(nanos));
    assert_eq!(admit(state, &other, "broca", AT)["decision"], "allow");
}

fn card_count(state: &SharedState) -> usize {
    state.with_budget_ledger(|ledger, _, _| ledger.cards().len())
}

fn bound_run(state: &SharedState, id: &str) -> Option<RunIdentity> {
    holds(state, id)?
        .terms(id)?
        .run_binding
        .as_ref()
        .map(|binding| binding.run.clone())
}

fn the_run() -> RunIdentity {
    RunIdentity {
        runner: RunSpender::Broca,
        run_id: "run".into(),
    }
}

/// A used-up limit, a yes on the placement's card, and the hold it gave.
async fn placed_by_a_yes(state: &SharedState, ask: &Value) -> (String, String) {
    reserve(state, "other", 5 * ONE_DOLLAR);
    let id = approve(state, &routing(state, ask, AT), ALLOW_RUN, None).await;
    let placed = routing(state, ask, AT + 3);
    let hold = placed["hold_id"].as_str().unwrap().to_owned();
    (id, hold)
}

fn mismatch() -> Value {
    json!({"decision":"placement_mismatch"})
}

#[tokio::test]
async fn placement_run_one_yes_covers_later_steps_up_to_the_amount_on_the_card() {
    // The limit is used up, or the first step passes it by one nanodollar.
    for left in [0, FIRST - 1] {
        let state = test_state();
        ready(&state, 5);
        let counted = 5 * ONE_DOLLAR - left;
        reserve(&state, "other", counted);
        let ask = place("message", FIRST);
        let pending = routing(&state, &ask, AT);
        reload_at(&state, AT);
        assert_eq!(routing(&state, &ask, AT), pending);

        let question = saved(&state, pending_id(&pending));
        assert_eq!(question.named_run(), Some((the_run(), MACHINE)));
        let offer = run_question(&question).unwrap();
        assert!(offer.reusable);
        assert_eq!(offer.extra_nanos, ONE_DOLLAR);
        // The person reads what a runner's own step would have asked.
        let twin = test_state();
        ready(&twin, 5);
        reserve(&twin, "other", counted);
        let own = saved(
            &twin,
            pending_id(&approve_again(&twin, &step("message", FIRST, None), AT)),
        );
        let same_id = BudgetCard {
            card_id: question.card_id.clone(),
            ..own
        };
        assert_eq!(filing(&question).unwrap(), filing(&same_id).unwrap());

        let id = approve(&state, &pending, ALLOW_RUN, None).await;
        assert_eq!(id, question.card_id);
        reload_at(&state, AT + 3);
        let placed = routing(&state, &ask, AT + 3);
        let hold = placed["hold_id"].as_str().unwrap();
        reload_at(&state, AT + 4);
        assert_eq!(routing(&state, &ask, AT + 4), placed);
        assert_eq!(bound_run(&state, "message"), Some(the_run()));
        assert_eq!(
            saved(&state, &id).first_use().map(|used| used.used_at_ms),
            Some(AT + 3)
        );

        // The first step doesn't ask. The second one uses up the amount exactly.
        let rest = ONE_DOLLAR + left - FIRST;
        let second = no_card(&step("step-2", rest, Some(hold)));
        assert_eq!(approve_again(&state, &second, AT + 5)["hold_id"], hold);
        reload_at(&state, AT + 6);
        assert_eq!(saved(&state, &id).state, "approved");
        assert_eq!(card_count(&state), 1);
        let excess = no_card(&step("step-3", 1, Some(hold)));
        assert_eq!(approve_again(&state, &excess, AT + 6)["decision"], "refuse");
        assert!(holds(&state, "step-3").is_none());
        assert_eq!(saved(&state, &id).state, "abandoned");
    }
}

#[test]
fn placement_run_that_reaches_the_limit_exactly_needs_no_card() {
    let state = test_state();
    ready(&state, 5);
    reserve(&state, "other", 5 * ONE_DOLLAR - FIRST);
    let ask = place("message", FIRST);
    let placed = routing(&state, &ask, AT);
    let hold = placed["hold_id"].as_str().unwrap();
    assert_eq!(card_count(&state), 0);
    assert_eq!(bound_run(&state, "message"), Some(the_run()));
    reload_at(&state, AT + 1);
    assert_eq!(routing(&state, &ask, AT + 1), placed);

    let over = approve_again(&state, &step("step-2", 1, Some(hold)), AT + 2);
    let card = saved(&state, pending_id(&over));
    assert_eq!(card.named_run(), Some((the_run(), MACHINE)));
    assert!(!card.names_run_for_routing());
}

#[tokio::test]
async fn placement_run_yes_counts_for_no_other_run_runner_key_fonso_or_project() {
    let state = test_state();
    ready(&state, 5);
    let ask = with(&place("message", FIRST), "project_id", json!("alpha"));
    let (id, hold) = placed_by_a_yes(&state, &ask).await;
    reload_at(&state, AT + 4);
    let used = saved(&state, &id);
    let own = |name: &str, hold| no_card(&with(&step(name, 1, hold), "project_id", json!("alpha")));
    for (member, value) in [
        ("run_id", "another"),
        ("credential_id", "another"),
        ("agent_id", "another"),
        ("project_id", "beta"),
        ("runner", "thalamus-harness"),
    ] {
        // On a hold of its own, on the run's hold, and at a placement by Routing.
        for hold in [None, Some(hold.as_str())] {
            let mut next = own(member, hold);
            let mut runner = "broca";
            if member == "runner" {
                runner = value;
            } else {
                next[member] = json!(value);
            }
            let reply = admit(&state, &next, runner, AT + 5);
            assert_eq!(reply["decision"], "refuse", "{member} {hold:?}");
            assert!(holds(&state, member).is_none());
        }
        let mut other = no_card(&with(&ask, "request_id", json!("other-message")));
        other["est_cost_nanos"] = json!(1);
        match member {
            "run_id" | "runner" => other["run"][member] = json!(value),
            _ => other[member] = json!(value),
        }
        assert_eq!(
            routing(&state, &other, AT + 5)["decision"],
            "refuse",
            "{member}"
        );
        assert!(holds(&state, "other-message").is_none());
        assert_eq!(saved(&state, &id), used, "{member}");
    }
    assert_eq!(
        approve_again(&state, &own("step-2", Some(&hold)), AT + 6)["hold_id"],
        hold
    );
}

#[tokio::test]
async fn placement_run_yes_counts_on_no_other_computer() {
    for owner in [MACHINE, AWAY] {
        let dir = tempfile::tempdir().unwrap();
        let state = leased_test_state(&dir);
        ready(&state, 5);
        let (id, hold) = placed_by_a_yes(&state, &place("message", FIRST)).await;
        assert!(state.flush_budget_mirror().unwrap());
        state.close_budget_ledger(true).unwrap();
        drop(state);

        let state = leased_test_state(&dir);
        prepare(&state, 5, 100);
        state.reload_budget_with_clock(|| AT + 4).unwrap();
        let next = no_card(&step("step-2", 1, Some(&hold)));
        assert_eq!(approve_again(&state, &next, AT + 4)["decision"], "refuse");
        assert_eq!(saved(&state, &id).state, "approved");
        state.identify_budget_computer_from_hello_at(Some(owner), AT + 5);
        let reply = approve_again(&state, &next, AT + 5);
        if owner == MACHINE {
            assert_eq!(reply["hold_id"], hold);
        } else {
            assert_eq!(reply["decision"], "refuse");
            assert!(holds(&state, "step-2").is_none());
            assert_eq!(saved(&state, &id).state, "abandoned");
        }
    }
}

#[test]
fn placement_run_is_refused_from_other_modules_and_beside_what_excludes_it() {
    let state = test_state();
    ready(&state, 5);
    reserve(&state, "other", 5 * ONE_DOLLAR);
    let ask = place("message", FIRST);
    let refused = |params: &Value, module: &str| {
        let (code, field) = serve(&state, params, module, || AT).unwrap_err();
        assert_eq!((code.as_str(), field.as_str()), ("malformed", "run"));
    };
    for module in ["broca", "thalamus-harness", "plexus", "unknown"] {
        for params in [
            ask.clone(),
            without(&ask, "strict_placement"),
            without(&ask, "est_cost_nanos"),
        ] {
            refused(&params, module);
        }
    }
    for params in [
        with(&ask, "run_id", json!("run")),
        with(&ask, "hold_id", json!("hold")),
        with(&ask, "est_covers", json!("run")),
        with(&ask, "kind", json!("search")),
        with(&ask, "kind", json!("embedding")),
        without(&ask, "credential_id"),
        with(&ask, "run", Value::Null),
        with(&ask, "run", json!({"runner":"broca"})),
        with(&ask, "run", json!({"run_id":"run"})),
        with(&ask, "run", json!({"runner":"", "run_id":"run"})),
        with(&ask, "run", json!({"runner":"broca", "run_id":""})),
        with(
            &ask,
            "run",
            json!({"runner":"broca", "run_id":"r".repeat(513)}),
        ),
        with(
            &ask,
            "run",
            json!({"runner":"broca", "run_id":"run", "computer":MACHINE}),
        ),
    ] {
        refused(&params, "striatum");
        refused(&without(&params, "strict_placement"), "striatum");
    }
    assert_eq!(card_count(&state), 0);
    assert!(holds(&state, "message").is_none());
}

#[tokio::test]
async fn placement_run_of_an_unknown_runner_is_an_ordinary_request() {
    let ask = place("message", FIRST);
    let unknown = with(&ask, "run", json!({"runner":"colliculus", "run_id":"run"}));
    let ask_with = |params: &Value| {
        let state = test_state();
        ready(&state, 5);
        reserve(&state, "other", 5 * ONE_DOLLAR);
        let pending = routing(&state, params, AT);
        let card = saved(&state, pending_id(&pending));
        (state, pending, card)
    };
    let (_, _, plain) = ask_with(&without(&ask, "run"));
    let (state, pending, card) = ask_with(&unknown);
    assert!(!card.names_run());
    assert_eq!(
        card,
        BudgetCard {
            card_id: card.card_id.clone(),
            ..plain
        }
    );
    assert_eq!(routing(&state, &unknown, AT), pending);
    let id = approve(&state, &pending, ALLOW, None).await;
    let placed = routing(&state, &unknown, AT + 3);
    assert_eq!(placed["decision"], "allow");
    assert_eq!(routing(&state, &unknown, AT + 4), placed);
    assert_eq!(bound_run(&state, "message"), None);
    assert_eq!(saved(&state, &id).state, "abandoned");
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Stage {
    Pending,
    Approved,
    Placed,
}

#[tokio::test]
async fn placement_run_strict_repeat_must_name_the_same_run_and_cost_no_more() {
    for stage in [Stage::Pending, Stage::Approved, Stage::Placed] {
        let state = test_state();
        ready(&state, 5);
        reserve(&state, "other", 5 * ONE_DOLLAR);
        let ask = with(&place("message", FIRST), "max_cost_nanos", json!(10 * CENT));
        let pending = routing(&state, &ask, AT);
        let id = pending_id(&pending).to_owned();
        if stage != Stage::Pending {
            approve(&state, &pending, ALLOW_RUN, None).await;
        }
        if stage == Stage::Placed {
            assert_eq!(routing(&state, &ask, AT + 3)["decision"], "allow");
        }
        reload_at(&state, AT + 4);
        let before = (saved(&state, &id), holds(&state, "message"));
        for differs in [
            with(&ask, "run", json!({"runner":"broca", "run_id":"another"})),
            with(
                &ask,
                "run",
                json!({"runner":"thalamus-harness", "run_id":"run"}),
            ),
            without(&ask, "run"),
            with(&ask, "run", json!({"runner":"colliculus", "run_id":"run"})),
            with(&ask, "credential_id", json!("another")),
            with(&ask, "agent_id", json!("another")),
            with(&ask, "project_id", json!("another")),
            with(&ask, "est_cost_nanos", json!(FIRST + 1)),
            with(&ask, "max_cost_nanos", json!(10 * CENT + 1)),
            without(&without(&ask, "est_cost_nanos"), "max_cost_nanos"),
        ] {
            assert_eq!(
                routing(&state, &differs, AT + 4),
                mismatch(),
                "{stage:?} {differs}"
            );
        }
        assert_eq!((saved(&state, &id), holds(&state, "message")), before);
        assert!(!state.flush_budget_mirror().unwrap(), "{stage:?}");

        // A cheaper repeat without a maximum is covered. It gets what the card said,
        // and the approval still counts for the whole run.
        let cheaper = without(
            &with(&ask, "est_cost_nanos", json!(FIRST - 1)),
            "max_cost_nanos",
        );
        let reply = routing(&state, &cheaper, AT + 5);
        if stage == Stage::Pending {
            assert_eq!(pending_id(&reply), id);
            continue;
        }
        assert_eq!(reply["decision"], "allow");
        assert_eq!(
            holds(&state, "message")
                .unwrap()
                .original_estimate("message"),
            Some(10 * CENT)
        );
        assert!(saved(&state, &id).first_use().is_some());
        let next = no_card(&step("step-2", 1, reply["hold_id"].as_str()));
        assert_eq!(approve_again(&state, &next, AT + 6)["decision"], "allow");
    }
}

#[tokio::test]
async fn placement_run_ordinary_repeat_keeps_the_first_run() {
    let ask = without(&place("message", FIRST), "strict_placement");
    for repeat in [
        ask.clone(),
        without(&ask, "run"),
        with(&ask, "run", json!({"runner":"broca", "run_id":"another"})),
        with(&ask, "credential_id", json!("another")),
    ] {
        let state = test_state();
        ready(&state, 5);
        reserve(&state, "other", 5 * ONE_DOLLAR);
        let pending = routing(&state, &ask, AT);
        assert_eq!(routing(&state, &repeat, AT), pending);
        let id = approve(&state, &pending, ALLOW_RUN, None).await;
        reload_at(&state, AT + 3);
        let placed = routing(&state, &repeat, AT + 3);
        assert_eq!(placed["decision"], "allow", "{repeat}");
        reload_at(&state, AT + 4);
        assert_eq!(routing(&state, &repeat, AT + 4), placed);
        assert_eq!(bound_run(&state, "message"), Some(the_run()));
        let hold = holds(&state, "message").unwrap();
        assert_eq!(hold.original_estimate("message"), Some(FIRST));
        assert_eq!(hold.increment_credential("message"), Some("original"));
        // Only the full question shows that its sender still knows the run. Any
        // other repeat gets the placement alone.
        let whole = repeat == ask;
        assert_eq!(saved(&state, &id).first_use().is_some(), whole);
        let next = no_card(&step("step-2", 1, Some(hold.hold_id())));
        assert_eq!(
            approve_again(&state, &next, AT + 5)["decision"],
            if whole { "allow" } else { "refuse" }
        );
    }
}

#[tokio::test]
async fn placement_run_can_be_looked_up_by_its_runner_only() {
    let lookup =
        json!({"kind":"model", "request_id":"message", "est_cost_nanos":0, "card":"never"});
    let state = test_state();
    ready(&state, 5);
    reserve(&state, "other", 5 * ONE_DOLLAR);
    let ask = place("message", FIRST);
    let pending = routing(&state, &ask, AT);
    for module in ["broca", "thalamus-harness", "unknown"] {
        assert_eq!(
            admit(&state, &lookup, module, AT)["decision"],
            "refuse",
            "{module}"
        );
    }
    // A step of the run needs the same answer, so it gets no card of its own.
    let early = approve_again(&state, &step("early", FIRST, None), AT);
    assert_eq!(early["decision"], "refuse");
    assert_eq!(card_count(&state), 1);

    let id = approve(&state, &pending, ALLOW_RUN, None).await;
    let answered = saved(&state, &id);
    for module in ["thalamus-harness", "unknown"] {
        assert_eq!(admit(&state, &lookup, module, AT + 3)["decision"], "refuse");
    }
    assert_eq!(saved(&state, &id), answered);
    let placed = routing(&state, &ask, AT + 3);
    reload_at(&state, AT + 4);
    assert_eq!(approve_again(&state, &lookup, AT + 4), placed);
    for module in ["thalamus-harness", "unknown"] {
        assert_eq!(admit(&state, &lookup, module, AT + 4)["decision"], "refuse");
    }
    // Routing asked for the placement, but the run's steps are the runner's.
    let step = step("step-2", 1, placed["hold_id"].as_str());
    assert_eq!(approve_again(&state, &step, AT + 5)["decision"], "allow");
    let of_step = with(&lookup, "request_id", json!("step-2"));
    assert_eq!(routing(&state, &of_step, AT + 6)["decision"], "refuse");
    assert!(saved(&state, &id).first_use().is_some());
}

#[test]
fn placement_run_for_zero_never_asks_a_person() {
    for sign_in in [false, true] {
        for spent in [5 * ONE_DOLLAR, 5 * ONE_DOLLAR + 1] {
            for never in [false, true] {
                let state = test_state();
                ready(&state, 10);
                reserve(&state, "other", spent);
                if sign_in {
                    set_sign_in_limit(&state, 5);
                } else {
                    limits(&state, 5, 100);
                }
                let mut ask = place("message", 0);
                if never {
                    ask = no_card(&ask);
                }
                let placed = routing(&state, &ask, AT + 1);
                let hold = placed["hold_id"].as_str().unwrap();
                reload_at(&state, AT + 2);
                assert_eq!(routing(&state, &ask, AT + 2), placed);
                assert_eq!(card_count(&state), 0);
                assert_eq!(bound_run(&state, "message"), None);
                for differs in [
                    without(&ask, "run"),
                    with(&ask, "run", json!({"runner":"broca", "run_id":"another"})),
                ] {
                    assert_eq!(routing(&state, &differs, AT + 2), mismatch());
                }
                let step = step("step-1", FIRST, Some(hold));
                let card = saved(&state, pending_id(&approve_again(&state, &step, AT + 3)));
                assert_eq!(card.named_run(), Some((the_run(), MACHINE)));
                assert!(run_question(&card).unwrap().reusable);
            }
        }
    }
}

#[tokio::test]
async fn placement_run_after_a_search_for_a_key_opens_one_card_for_that_key() {
    let state = test_state();
    ready(&state, 100);
    state.0.desired.write().unwrap().config.spend_limits.sign_in =
        serde_json::from_value(json!({"first":{"month_usd":1}, "second":{"month_usd":1}})).unwrap();
    for key in ["first", "second"] {
        let other = with(&request(key, 1, None), "credential_id", json!(key));
        assert_eq!(approve_again(&state, &other, AT)["decision"], "allow");
    }
    let ask = |key: &str| with(&place("message", FIRST), "credential_id", json!(key));
    for key in ["first", "second"] {
        let reply = routing(&state, &no_card(&ask(key)), AT);
        assert_eq!(reply["decision"], "refuse");
        assert_eq!(reply["limit"]["id"], key);
    }
    assert_eq!(card_count(&state), 0);
    let pending = routing(&state, &ask("first"), AT);
    assert_eq!(pending["limit"]["id"], "first");
    let id = approve(&state, &pending, ALLOW_RUN, None).await;
    assert_eq!(routing(&state, &ask("second"), AT + 3), mismatch());
    let placed = routing(&state, &ask("first"), AT + 3);
    let hold = placed["hold_id"].as_str().unwrap();
    assert_eq!(routing(&state, &ask("second"), AT + 4), mismatch());

    let next = |name: &str, key: &str, hold| {
        no_card(&with(&step(name, 1, hold), "credential_id", json!(key)))
    };
    let second = approve_again(&state, &next("step-2", "second", None), AT + 5);
    assert_eq!(second["decision"], "refuse");
    assert_eq!(second["limit"]["id"], "second");
    let first = approve_again(&state, &next("step-3", "first", Some(hold)), AT + 5);
    assert_eq!(first["hold_id"], hold);
    assert_eq!(card_count(&state), 1);
    assert_eq!(saved(&state, &id).state, "approved");
}

#[tokio::test]
async fn placement_run_without_a_price_asks_for_one_request() {
    // One nanodollar is left: no limit is reached yet, so nobody is asked.
    let state = test_state();
    ready(&state, 5);
    reserve(&state, "other", 5 * ONE_DOLLAR - 1);
    let ask = without(&place("message", 0), "est_cost_nanos");
    let placed = routing(&state, &ask, AT);
    assert_eq!(placed["decision"], "allow");
    assert_eq!(bound_run(&state, "message"), Some(the_run()));
    reload_at(&state, AT + 1);
    assert_eq!(routing(&state, &ask, AT + 1), placed);

    let state = test_state();
    ready(&state, 5);
    reserve(&state, "other", 5 * ONE_DOLLAR);
    let pending = routing(&state, &ask, AT);
    reload_at(&state, AT);
    assert_eq!(routing(&state, &ask, AT), pending);
    let card = saved(&state, pending_id(&pending));
    assert_eq!(card.named_run(), Some((the_run(), MACHINE)));
    assert!(run_question(&card).is_none());
    assert_eq!(card.estimate(), None);
    let another = with(&ask, "run", json!({"runner":"broca", "run_id":"another"}));
    assert_eq!(routing(&state, &another, AT), mismatch());
    assert_eq!(routing(&state, &place("message", 1), AT), mismatch());

    let id = approve(&state, &pending, ALLOW, None).await;
    reload_at(&state, AT + 3);
    let placed = routing(&state, &ask, AT + 3);
    let hold = placed["hold_id"].as_str().unwrap();
    reload_at(&state, AT + 4);
    assert_eq!(routing(&state, &ask, AT + 4), placed);
    assert_eq!(routing(&state, &another, AT + 4), mismatch());
    assert_eq!(bound_run(&state, "message"), Some(the_run()));
    assert_eq!(saved(&state, &id).state, "abandoned");
    let next = approve_again(&state, &step("step-2", 1, Some(hold)), AT + 5);
    assert_ne!(pending_id(&next), id);
}

#[tokio::test]
async fn placement_run_a_no_counts_for_every_strict_repeat() {
    let state = test_state();
    ready(&state, 5);
    reserve(&state, "other", 5 * ONE_DOLLAR);
    let ask = place("message", FIRST);
    let pending = routing(&state, &ask, AT);
    let peer = Fake::default();
    flush_and_file(&state, &peer, AT + 1).await;
    peer.answer(pending_id(&pending), "answered", Some(DENY), true);
    tick(&state, &peer, AT + 2).await;
    for repeat in [
        ask.clone(),
        without(&ask, "run"),
        with(&ask, "run", json!({"runner":"broca", "run_id":"another"})),
    ] {
        reload_at(&state, AT + 3);
        assert_eq!(routing(&state, &repeat, AT + 3)["decision"], "refuse");
    }
    assert_eq!(card_count(&state), 1);

    // A higher limit makes it a new question, and the old answer is put aside.
    limits(&state, 6, 100);
    assert_eq!(routing(&state, &ask, AT + 4)["decision"], "allow");
    assert_eq!(saved(&state, pending_id(&pending)).state, "abandoned");
}
