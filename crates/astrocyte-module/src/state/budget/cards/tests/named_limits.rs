//! Which limits an ordinary card names, and what its approval passes.

use super::*;

const NOW: i64 = FIRST_OF_MONTH;

fn settings(state: &SharedState, limits: Value) {
    state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(limits).unwrap();
}

/// Ask for `id`, approve its card and return the card's ID. The request itself isn't
/// repeated yet, so nothing is granted.
async fn approved(state: &SharedState, id: &str) -> String {
    let reply = verdict(state, request(id, 2, None), NOW);
    let card = pending_id(&reply).to_owned();
    approve_once(state, &card, NOW).await;
    card
}

#[test]
fn budget_card_names_every_limit_that_the_request_passes() {
    let state = test_state();
    prepare(&state, 1, 1);
    settings(
        &state,
        json!({"at_limit": "card",
            "sign_in": {"original": {"day_usd": 1, "month_usd": 100}},
            "alfonso": {"sage": {"month_usd": 1}},
            "project": {"project": {"day_usd": 1}},
            "overall": {"day_usd": 10, "month_usd": 1}}),
    );
    let earlier = json!({"request_id": "earlier", "est_cost_nanos": ONE_DOLLAR, "kind": "model"});
    assert_eq!(verdict(&state, earlier, NOW)["decision"], "allow");
    let mut over = request("over", 2, None);
    over["project_id"] = json!("project");
    let reply = verdict(&state, over, NOW);
    assert_eq!(reply["limit"]["scope"], "sign_in");
    assert_eq!(reply["limit"]["period"], "day");

    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    let body = state
        .with_budget_ledger(|ledger, _, _| filing(&ledger.cards()[pending_id(&reply)]).unwrap());
    assert_eq!(
        body["prompt"],
        "This sign-in's $1.00 daily limit has $1.00 left, counting reservations. \
         This request could cost $2.00. \
         This Fonso's $1.00 monthly limit has $1.00 left, counting reservations. \
         This project's $1.00 daily limit has $1.00 left, counting reservations. \
         Your $1.00 monthly limit is used up. Allow it once?"
    );
    assert_eq!(
        body["facts"],
        json!([
            {"label": "Sign-in daily limit", "value": "$1.00"},
            {"label": "Paid today", "value": "$0.00"},
            {"label": "Reserved", "value": "$0.00"},
            {"label": "Estimated, price pending", "value": "$0.00"},
            {"label": "Estimated request cost", "value": "$2.00"},
            {"label": "Fonso monthly limit", "value": "$1.00 limit, $0.00 counted, $1.00 left"},
            {"label": "Project daily limit", "value": "$1.00 limit, $0.00 counted, $1.00 left"},
            {"label": "Overall monthly limit", "value": "$1.00 limit, $1.00 counted, $0.00 left"},
        ])
    );
    assert_eq!(
        body["scope"],
        json!({"spend_kind": "limit", "limit": "sign_in", "agent_id": "sage",
            "credential_id": "original"})
    );

    // The same card saved before balances were keeps the text it was filed with.
    remove_saved_balance(&state, pending_id(&reply));
    let earlier = state
        .with_budget_ledger(|ledger, _, _| filing(&ledger.cards()[pending_id(&reply)]).unwrap());
    assert_eq!(
        earlier["prompt"],
        "This sign-in reached its $1.00 daily limit. This needs about $2.00 more. \
         It also passes this Fonso's $1.00 monthly limit. \
         It also passes this project's $1.00 daily limit. \
         It also passes your $1.00 monthly limit. Allow it once?"
    );
    assert_eq!(
        earlier["facts"],
        json!([
            {"label": "Daily limit", "value": "$1.00"},
            {"label": "Spent today", "value": "$0.00"},
            {"label": "This needs about", "value": "$2.00"},
            {"label": "Fonso monthly limit", "value": "$1.00 limit, $0.00 spent"},
            {"label": "Project daily limit", "value": "$1.00 limit, $0.00 spent"},
            {"label": "Overall monthly limit", "value": "$1.00 limit, $1.00 spent"},
        ])
    );
}

/// Two requests fit the month when their cards are made, but not both of them.
#[tokio::test]
async fn budget_card_approval_does_not_pass_a_limit_that_it_did_not_name() {
    let state = test_state();
    prepare(&state, 1, 3);
    approved(&state, "first").await;
    let silent = approved(&state, "second").await;
    assert_eq!(
        verdict(&state, request("first", 2, None), NOW)["decision"],
        "allow"
    );

    let again = verdict(&state, request("second", 2, None), NOW);
    let card = pending_id(&again).to_owned();
    assert_ne!(card, silent);
    assert_eq!(again["limit"]["period"], "day");
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[&silent].state, "abandoned");
        assert!(ledger.holds.by_increment("second").is_none());
        let named = &ledger.cards()[&card].further_limits;
        assert_eq!(named.len(), 1);
        assert_eq!(named[0]["period"], "month");
        assert_eq!(named[0]["spent_nanos"], 2 * ONE_DOLLAR);
    });

    // The new card named both, so its approval passes both.
    approve_once(&state, &card, NOW).await;
    assert_eq!(
        verdict(&state, request("second", 2, None), NOW)["decision"],
        "allow"
    );
}

#[tokio::test]
async fn budget_card_approval_passes_a_further_limit_when_the_first_was_raised() {
    let state = test_state();
    prepare(&state, 1, 1);
    approved(&state, "over").await;
    limits(&state, 10, 1);
    assert_eq!(
        verdict(&state, request("over", 2, None), NOW)["decision"],
        "allow"
    );
}

/// A card from before cards named more than one limit.
#[tokio::test]
async fn budget_card_saved_without_further_limits_names_only_its_own() {
    for (month, decision) in [(1, "pending"), (10, "allow")] {
        let state = test_state();
        prepare(&state, 1, 1);
        let card = approved(&state, "over").await;
        change_saved(
            &state,
            &card,
            "json_remove(media_context,'$.further_limits')",
        );
        limits(&state, 1, month);
        let reply = verdict(&state, request("over", 2, None), NOW);
        assert_eq!(reply["decision"], decision, "{month}: {reply}");
    }
}

#[tokio::test]
async fn budget_card_with_a_damaged_further_limit_is_refused_and_not_filed() {
    let state = test_state();
    prepare(&state, 1, 1);
    let reply = verdict(&state, request("over", 2, None), NOW);
    change_saved(
        &state,
        pending_id(&reply),
        "json_remove(media_context,'$.further_limits[0].spent_nanos')",
    );
    let peer = Fake::default();
    tick(&state, &peer, NOW).await;
    assert!(peer.0.lock().unwrap().filings.is_empty());
    let refused = dispatch_with_clock(&state, OP_VERDICT, request("over", 2, None), || NOW);
    assert_eq!(refused.unwrap_err().0, "internal");
}
