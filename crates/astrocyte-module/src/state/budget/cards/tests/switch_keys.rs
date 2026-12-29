//! A caller that finds one key at its limit may ask for another one. The other
//! limits have to hold for that key as well, and at most one card may open.

use super::*;

const NOW: i64 = FIRST_OF_MONTH;
const FIRST: &str = "apikey:first";
const SECOND: &str = "apikey:second";
const CENT: u64 = ONE_DOLLAR / 100;

fn state_with(overall: u64, project: u64) -> SharedState {
    let state = test_state();
    prepare(&state, overall, 100);
    state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
        "overall": {"day_usd": overall}, "project": {"garden": {"day_usd": project}},
        "sign_in": {(FIRST): {"day_usd": 1}, (SECOND): {"day_usd": 2}}, "at_limit": "card"
    }))
    .unwrap();
    state
}

fn step(id: &str, key: &str, cents: u64) -> Value {
    json!({"request_id": id, "kind": "model", "est_cost_nanos": cents * CENT, "agent_id": "sage",
        "project_id": "garden", "credential_id": key, "card": "never"})
}

fn refused_by(reply: &Value) -> (&str, Option<&str>) {
    assert_eq!(reply["decision"], "refuse", "{reply}");
    let limit = &reply["limit"];
    (limit["scope"].as_str().unwrap(), limit["id"].as_str())
}

fn hold(reply: &Value) -> &str {
    assert_eq!(reply["decision"], "allow", "{reply}");
    reply["hold_id"].as_str().unwrap()
}

#[test]
fn budget_key_switch_can_reuse_the_id_after_a_refusal_but_not_after_a_grant() {
    let state = state_with(100, 100);
    let refusal = verdict(&state, step("step", FIRST, 150), NOW);
    assert_eq!(refused_by(&refusal), ("sign_in", Some(FIRST)));
    let granted = verdict(&state, step("step", SECOND, 150), NOW + 1);
    let placed = hold(&granted).to_owned();
    // The same id now stands for the second key, whatever a repeat names.
    let repeat = verdict(&state, step("step", FIRST, 10), NOW + 2);
    assert_eq!(hold(&repeat), placed);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(
            ledger.holds.by_hold_id(&placed).unwrap().sign_ins(),
            [SECOND].into()
        );
        assert!(ledger.cards().is_empty());
    });
}

#[test]
fn budget_key_switch_opens_one_card_only_after_every_key_was_refused() {
    let state = state_with(100, 100);
    for (at, key) in [(NOW, FIRST), (NOW + 1, SECOND)] {
        let refusal = verdict(&state, step("step", key, 250), at);
        assert_eq!(refused_by(&refusal), ("sign_in", Some(key)));
    }
    let mut ordinary = step("step", FIRST, 250);
    ordinary.as_object_mut().unwrap().remove("card");
    let pending = verdict(&state, ordinary.clone(), NOW + 2);
    assert_eq!(pending["limit"]["id"], FIRST);
    let card = pending_id(&pending).to_owned();
    assert_eq!(pending_id(&verdict(&state, ordinary, NOW + 3)), card);
    state.with_budget_ledger(|ledger, _, _| assert_eq!(ledger.cards().len(), 1));
}

#[test]
fn budget_key_switch_cannot_get_around_a_shared_limit_named_second() {
    for (overall, project, scope, id) in [
        (100, 1, "project", Some("garden")),
        (1, 100, "overall", None),
    ] {
        let state = state_with(overall, project);
        // Both limits are crossed. The refusal names the key's.
        let first = verdict(&state, step("step", FIRST, 150), NOW);
        assert_eq!(refused_by(&first), ("sign_in", Some(FIRST)));
        let second = verdict(&state, step("step", SECOND, 150), NOW + 1);
        assert_eq!(refused_by(&second), (scope, id));
    }
}

#[test]
fn budget_key_switch_in_a_run_needs_a_new_placement() {
    let state = state_with(100, 100);
    let run = hold(&verdict(&state, step("run", FIRST, 50), NOW)).to_owned();
    for key in [FIRST, SECOND] {
        // The run's hold keeps counting toward its first key.
        let mut extension = step("next", key, 100);
        extension["hold_id"] = json!(run);
        let refusal = verdict(&state, extension, NOW + 1);
        assert_eq!(refused_by(&refusal), ("sign_in", Some(FIRST)));
    }
    let placed = verdict(&state, step("next", SECOND, 100), NOW + 2);
    assert_ne!(hold(&placed), run);
    assert!(state.budget_release(&run, NOW + 3));
}

/// What the first key's hold still reserves counts toward the shared limits. A
/// release ends that only after two minutes, because a bill can still arrive.
#[test]
fn budget_key_switch_waits_two_minutes_for_a_released_reservation() {
    let state = state_with(1, 100);
    let run = hold(&verdict(&state, step("run", FIRST, 50), NOW)).to_owned();
    let next = |at| verdict(&state, step("next", SECOND, 80), at);
    assert_eq!(refused_by(&next(NOW + 1)), ("overall", None));
    assert!(state.budget_release(&run, NOW + 2));
    assert_eq!(refused_by(&next(NOW + 119_000)), ("overall", None));
    hold(&next(NOW + 121_000));
}
