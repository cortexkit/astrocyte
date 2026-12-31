//! The balance saved with an ordinary card, and cards from before it was saved.

use super::*;

const NOW: i64 = FIRST_OF_MONTH;

fn saved_details(state: &SharedState, card: &str) -> Value {
    let saved: String = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT media_context FROM budget_card WHERE card_id=?1",
                [card],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    serde_json::from_str(&saved).unwrap()
}

/// Approvals can have a card although its reply was lost. Whatever is spent before the
/// restart, the card is sent again with the same body, old or new.
#[tokio::test]
async fn budget_card_sends_the_same_body_after_a_restart_and_more_spending() {
    for (saved_before_balances, title, prompt) in [
        (
            false,
            "Allow this request to exceed a spending limit?",
            "Your $5.00 daily limit has $3.00 left, counting reservations. \
             This request could cost $4.00. Allow it once?",
        ),
        (
            true,
            "Spending limit reached",
            "Your $5.00 daily limit is reached. This needs about $4.00 more. Allow it once?",
        ),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let state = leased_test_state(&temp);
        prepare(&state, 5, 50);
        assert_eq!(
            verdict(&state, request("earlier", 2, None), NOW)["decision"],
            "allow"
        );
        let pending = verdict(&state, request("over", 4, None), NOW);
        let card = pending_id(&pending);
        assert!(state.flush_budget_mirror().unwrap());
        assert_eq!(
            saved_details(&state, card)["filing_request"]["balance"],
            json!({"paid_nanos": 0, "held_nanos": 2 * ONE_DOLLAR, "estimated_nanos": 0})
        );
        if saved_before_balances {
            remove_saved_balance(&state, card);
        }

        let peer = Fake::default();
        peer.0.lock().unwrap().lose_next_reply = true;
        tick(&state, &peer, NOW).await;
        assert_eq!(
            verdict(&state, request("later", 1, None), NOW + 1)["decision"],
            "allow"
        );
        while state.flush_budget_mirror().unwrap() {}
        drop(state);

        let state = leased_test_state(&temp);
        prepare(&state, 5, 50);
        tick(&state, &peer, NOW + 2).await;
        let rows = peer.0.lock().unwrap();
        assert_eq!(rows.filings.len(), 2);
        assert_eq!(rows.filings[0], rows.filings[1]);
        assert_eq!(rows.filings[0]["title"], title);
        assert_eq!(rows.filings[0]["prompt"], prompt);
    }
}

#[tokio::test]
async fn budget_card_that_replaces_another_shows_its_own_check() {
    for first_saved_before_balances in [false, true] {
        let state = test_state();
        prepare(&state, 1, 3);
        let ask = |id| verdict(&state, request(id, 2, None), NOW);
        approve_once(&state, pending_id(&ask("first")), NOW).await;
        let earlier = pending_id(&ask("second")).to_owned();
        if first_saved_before_balances {
            remove_saved_balance(&state, &earlier);
        }
        approve_once(&state, &earlier, NOW).await;
        assert_eq!(ask("first")["decision"], "allow");

        let again = pending_id(&ask("second")).to_owned();
        assert_ne!(again, earlier);
        assert!(state.flush_budget_mirror().unwrap());
        assert_eq!(
            saved_details(&state, &again)["filing_request"],
            json!({"spender_module": "unknown", "format":"english", "round_money":true, "round_run_total":true,
                "balance":{"paid_nanos": 0, "held_nanos": 2 * ONE_DOLLAR, "estimated_nanos": 0}})
        );
        assert_eq!(
            filed(&state, NOW).await[0]["prompt"],
            "Your daily limit is $1.00. Today's total is already $2.00, including reservations. This request could cost $2.00. \
             Your $3.00 monthly limit has $1.00 left, counting reservations. Allow it once?"
        );
    }
}

#[tokio::test]
async fn budget_card_with_a_damaged_balance_is_refused_and_not_filed() {
    for change in [
        "json_set(media_context,'$.filing_request.balance.paid_nanos',1)",
        "json_set(media_context,'$.filing_request.balance.paid_nanos',-1,
            '$.filing_request.balance.held_nanos',1)",
        "json_set(media_context,'$.filing_request.balance.increase_nanos',-1)",
    ] {
        let state = test_state();
        prepare(&state, 1, 10);
        let reply = verdict(&state, request("over", 2, None), NOW);
        change_saved(&state, pending_id(&reply), change);
        assert!(filed(&state, NOW).await.is_empty(), "{change}");
        let refused = dispatch_with_clock(&state, OP_VERDICT, request("over", 2, None), || NOW);
        assert_eq!(refused.unwrap_err().0, "internal", "{change}");
    }
}

#[tokio::test]
async fn budget_media_card_saves_no_balance() {
    let state = test_state();
    prepare(&state, 1, 10);
    let media = json!({"request_id": "video", "kind": "media", "agent_id": "sage",
        "est_cost_nanos": 2 * ONE_DOLLAR, "media": {"kind": "video", "use": "alfonso",
            "provider": "Provider A", "model": "Model B", "output": "one video"}});
    let reply = verdict(&state, media, NOW);
    assert_eq!(reply["decision"], "ask");
    assert!(state.flush_budget_mirror().unwrap());
    let details = saved_details(&state, reply["card_id"].as_str().unwrap());
    assert_eq!(details["crossed_ordinary"].as_array().unwrap().len(), 1);
    assert_eq!(
        details["filing_request"],
        json!({"spender_module": "unknown", "format":"english", "round_money":true, "round_run_total":true})
    );
}
