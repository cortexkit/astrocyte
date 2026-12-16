use super::*;
use crate::ops::budget_verdict_for_module_with_clock;
use crate::state::budget::BudgetTimezone;
use std::sync::Arc;

const SPENDER: &str = "example-magic-context";
const NOW: i64 = FIRST_OF_MONTH;

fn embedding(id: &str, nanos: u64) -> Value {
    json!({
        "request_id": id, "kind": "embedding", "est_cost_nanos": nanos,
        "project_id": "example-project", "credential_id": "apikey:voyage", "card": "never"
    })
}

fn ask(state: &SharedState, params: &Value, now: i64) -> Value {
    budget_verdict_for_module_with_clock(state, params, SPENDER, || now).unwrap()
}

#[tokio::test]
async fn budget_card_never_refuses_instead_of_opening_a_card() {
    let state = test_state();
    prepare(&state, 1, 10);
    let params = embedding("example-embedding", 2 * ONE_DOLLAR);
    let refusal = ask(&state, &params, NOW);
    assert_eq!(refusal["decision"], "refuse", "{refusal}");
    assert!(refusal.get("hold_id").is_none());
    assert!(refusal.get("card_id").is_none());
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment("example-embedding").is_none());
        assert!(ledger.cards().is_empty());
        let mut events = ledger.events().values();
        let event = events.next().unwrap();
        assert!(events.next().is_none());
        assert_eq!(event.decision, "refuse");
        assert_eq!(event.request_id, "example-embedding");
        assert!(event.card_id.is_none());
    });
    let peer = Fake::default();
    tick(&state, &peer, NOW).await;
    assert!(peer.0.lock().unwrap().calls.is_empty());

    limits(&state, 3, 10);
    let retry = ask(&state, &params, NOW + 1);
    assert_eq!(retry["decision"], "allow");
    assert!(retry.get("hold_id").is_some());
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment("example-embedding").is_some());
    });
}

#[tokio::test]
async fn budget_card_never_leaves_a_filed_open_card_untouched() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let params = embedding("example-embedding", 2 * ONE_DOLLAR);
    let mut waiting = params.clone();
    waiting.as_object_mut().unwrap().remove("card");
    let pending = ask(&state, &waiting, NOW);
    let id = pending_id(&pending);
    flush_and_file(&state, &peer, NOW).await;
    let filed = ask(&state, &waiting, NOW + 1);
    assert_eq!(filed["approval"]["elicitation_id"], "el_1");
    let calls = peer.0.lock().unwrap().calls.clone();

    assert_eq!(
        ask(&state, &params, NOW + 2),
        json!({"decision":"refuse", "limit":pending["limit"]})
    );
    assert!(!state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards().len(), 1);
        assert_eq!(ledger.cards()[id].state, "pending");
        assert!(ledger.holds.by_increment("example-embedding").is_none());
    });
    assert_eq!(ask(&state, &waiting, NOW + 3), filed);
    assert_eq!(peer.0.lock().unwrap().calls, calls);
}

#[tokio::test]
async fn budget_card_never_retires_a_stale_card_without_replacing_it() {
    let state = test_state();
    prepare(&state, 1, 10);
    let params = embedding("example-embedding", 3 * ONE_DOLLAR);
    let mut waiting = params.clone();
    waiting.as_object_mut().unwrap().remove("card");
    let pending = ask(&state, &waiting, NOW);
    let stale = pending_id(&pending);

    limits(&state, 2, 10);
    let refusal = ask(&state, &params, NOW + 1);
    assert_eq!(refusal["decision"], "refuse");
    assert_eq!(refusal["limit"]["limit_nanos"], 2 * ONE_DOLLAR);
    assert!(refusal.get("card_id").is_none());
    assert!(refusal.get("hold_id").is_none());
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards().len(), 1);
        assert_eq!(ledger.cards()[stale].state, "abandoned");
        assert!(ledger.active_card("example-embedding").is_none());
    });
    let peer = Fake::default();
    tick(&state, &peer, NOW + 1).await;
    assert!(peer.0.lock().unwrap().calls.is_empty());
}

#[test]
fn budget_card_never_keeps_ordinary_card_cleanup_when_a_retry_allows_or_refuses() {
    for (settings, decision, has_hold) in [
        (json!({"at_limit":"card"}), "allow", false),
        (
            json!({"overall":{"day_usd":3},"at_limit":"card"}),
            "allow",
            true,
        ),
        (
            json!({"overall":{"day_usd":1},"at_limit":"refuse"}),
            "refuse",
            false,
        ),
    ] {
        let state = test_state();
        prepare(&state, 1, 10);
        let params = embedding("example-embedding", 2 * ONE_DOLLAR);
        let mut waiting = params.clone();
        waiting.as_object_mut().unwrap().remove("card");
        let pending = ask(&state, &waiting, NOW);
        let id = pending_id(&pending);

        state.0.desired.write().unwrap().config.spend_limits =
            serde_json::from_value(settings).unwrap();
        let reply = ask(&state, &params, NOW + 1);
        assert_eq!(reply["decision"], decision);
        assert_eq!(reply.get("hold_id").is_some(), has_hold);
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        state.with_budget_ledger(|ledger, _, _| {
            assert_eq!(ledger.cards().len(), 1);
            assert_eq!(ledger.cards()[id].state, "abandoned");
            assert_eq!(
                ledger.holds.by_increment("example-embedding").is_some(),
                has_hold
            );
        });
    }
}

#[tokio::test]
async fn budget_card_never_preserves_an_approved_grant() {
    let state = test_state();
    prepare(&state, 1, 10);
    let params = embedding("example-embedding", 2 * ONE_DOLLAR);
    let mut waiting = params.clone();
    waiting.as_object_mut().unwrap().remove("card");
    let pending = ask(&state, &waiting, NOW);
    approve_once(&state, pending_id(&pending), NOW + 1).await;
    let reply = ask(&state, &params, NOW + 2);
    assert_eq!(reply["decision"], "allow");
    let hold_id = reply["hold_id"].as_str().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger.holds.by_increment("example-embedding").unwrap();
        assert_eq!(hold.hold_id(), hold_id);
    });
}

#[tokio::test]
async fn budget_card_never_replays_the_budget_v1_contract() {
    const NOW: i64 = 1_900_000_000_000;
    let state = test_state();
    prepare(&state, 1, 10);
    state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
        "project": {"example-project": {"day_usd": 0.2}}, "at_limit": "card"
    }))
    .unwrap();
    state.reconcile_budget_at(NOW, BudgetTimezone::Local("UTC".parse().unwrap()));
    {
        // The contract uses a synthetic reset timestamp rather than a local midnight.
        let mut published = state.0.budget.published.write().unwrap();
        Arc::make_mut(published.totals.as_mut().unwrap())
            .periods
            .day
            .resets_at_ms = 1_900_000_300_000;
    }
    let already_counted = embedding("example-other-embedding", 199_000_000);
    assert_eq!(ask(&state, &already_counted, NOW)["decision"], "allow");

    let params = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/budget-card-never-v1/role-budget-verdict-request-card-never.json"
    )))
    .unwrap();
    let expected: Value = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/budget-card-never-v1/role-budget-verdict-refuse-card-never.json"
    )))
    .unwrap();
    let subc_client_rs::HandlerOutcome::Response(body) = crate::route_reply::from_dispatch(
        OP_VERDICT,
        budget_verdict_for_module_with_clock(&state, &params, SPENDER, || NOW + 1),
    ) else {
        panic!("expected a served verdict");
    };
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"result": expected})
    );
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.cards().is_empty());
        assert!(ledger
            .holds
            .by_increment("example-embedding-search")
            .is_none());
    });
    let peer = Fake::default();
    tick(&state, &peer, NOW + 1).await;
    assert!(peer.0.lock().unwrap().calls.is_empty());
}
