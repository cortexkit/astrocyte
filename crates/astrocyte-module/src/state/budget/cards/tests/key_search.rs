//! Routing's recorded search for another key, answered by the real handler.

use super::*;

const NOW: i64 = FIRST_OF_MONTH;

fn ask(state: &SharedState, params: Value, now: i64) -> Value {
    let ask = cortexkit_role_budget::decode_verdict_ask(&params).unwrap();
    let verdict = state.budget_verdict(ask, "striatum", now).unwrap();
    serde_json::to_value(verdict).unwrap()
}

fn recorded_state(case: &str, old: bool, at_limit: &str) -> SharedState {
    let state = test_state();
    prepare(&state, 100, 100);
    // The recorded steps cost $0.13. The questions name no project, so the
    // overall limit stands in for the recorded project's.
    let (overall, keys) = match case {
        "no-other-key" => (
            100.0,
            json!({"credential-1": {"day_usd": 1}, "credential-2": {"day_usd": 0.1}}),
        ),
        "wider-limit" if old => (0.1, json!({})),
        "wider-limit" => (0.1, json!({"credential-1": {"day_usd": 0.1}})),
        _ => (
            100.0,
            json!({"credential-1": {"day_usd": 0.1}, "credential-2": {"day_usd": 0.1}}),
        ),
    };
    state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
        "overall": {"day_usd": overall}, "sign_in": keys, "at_limit": at_limit
    }))
    .unwrap();
    state
}

#[test]
fn routing_key_search_recordings_get_the_recorded_answers() {
    let packet: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/route-key-search-v1/pairs.json"
    ))
    .unwrap();
    let mut asked = 0;
    let mut cards = 0;
    for at_limit in ["refuse", "card"] {
        for (index, case) in packet.as_array().unwrap().iter().enumerate() {
            let name = case["case"].as_str().unwrap();
            let old = case["tracker_capabilities"] == json!(["budget/v1"]);
            let state = recorded_state(name, old, at_limit);
            let mut now = NOW;
            let mut pending: Option<(Value, String)> = None;
            for step in case["steps"].as_array().unwrap() {
                let exchanges = step["tracker"].as_array().unwrap();
                assert!(!old || exchanges.len() == 1, "{index} {name}");
                for exchange in exchanges {
                    asked += 1;
                    now += 1_000;
                    let question = &exchange["question"];
                    assert_eq!(question["method"], OP_VERDICT);
                    let reply = ask(&state, question["params"].clone(), now);
                    let context =
                        format!("{index} {name} at_limit={at_limit} {question} -> {reply}");
                    // A lost answer: the Tracker answered all the same. The repeat is recorded.
                    let recorded = &exchange["answer"]["body"]["result"];
                    let recorded_limit = if recorded.is_null() {
                        json!({"scope": "sign_in", "id": question["params"]["credential_id"]})
                    } else {
                        recorded["limit"].clone()
                    };
                    if recorded["decision"] == "allow" {
                        assert_eq!(reply["decision"], "allow", "{context}");
                        assert!(reply["hold_id"].is_string(), "{context}");
                        continue;
                    }
                    let may_ask = question["params"].get("card").is_none() && at_limit == "card";
                    let expected = if may_ask { "pending" } else { "refuse" };
                    assert_eq!(reply["decision"], expected, "{context}");
                    let limit = &reply["limit"];
                    if recorded_limit["scope"] == "project" {
                        assert_eq!(limit["scope"], "overall", "{context}");
                    } else {
                        assert_eq!(limit["scope"], recorded_limit["scope"], "{context}");
                        assert_eq!(limit["id"], recorded_limit["id"], "{context}");
                    }
                    if may_ask {
                        let card = pending_id(&reply).to_owned();
                        match &pending {
                            Some((params, first)) => {
                                assert_eq!(params, &question["params"], "{context}");
                                assert_eq!(first, &card, "{context}");
                            }
                            None => pending = Some((question["params"].clone(), card)),
                        }
                    }
                }
            }
            let open = state.with_budget_ledger(|ledger, _, _| ledger.cards().len());
            assert_eq!(
                open,
                usize::from(pending.is_some()),
                "{index} {name} {at_limit}"
            );
            cards += open;
        }
    }
    assert_eq!((asked, cards), (128, 8));
}

/// The recordings leave out a lost answer that was a yes.
#[test]
fn routing_key_search_repeats_a_lost_grant_once() {
    for strict in [false, true] {
        let state = recorded_state("no-other-key", false, "card");
        state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
            "overall": {"day_usd": 100}, "at_limit": "card",
            "sign_in": {"credential-1": {"day_usd": 0.1}, "credential-2": {"day_usd": 1}}
        }))
        .unwrap();
        let search = |key: &str, at| {
            let mut question = json!({"card": "never", "credential_id": key,
                "decision_id": "dec_000000000000", "est_cost_nanos": 130_048_000,
                "kind": "model", "request_id": "serial-search-run"});
            if strict {
                question["strict_placement"] = json!(true);
            }
            ask(&state, question, at)
        };
        assert_eq!(search("credential-1", NOW)["decision"], "refuse");
        let lost = search("credential-2", NOW + 1);
        assert_eq!(lost["decision"], "allow", "{lost}");
        let repeat = search("credential-2", NOW + 2);
        assert_eq!(repeat["decision"], "allow", "{repeat}");
        assert_eq!(repeat["hold_id"], lost["hold_id"]);
        // A runner that restarts its search from the first key meets the grant.
        let restarted = search("credential-1", NOW + 3);
        // A strict router learns that the grant is for another key. An ordinary
        // one is told about the hold that it has.
        let expected = if strict {
            "placement_mismatch"
        } else {
            "allow"
        };
        assert_eq!(
            restarted["decision"], expected,
            "strict={strict} {restarted}"
        );
        state.with_budget_ledger(|ledger, _, _| assert!(ledger.cards().is_empty()));
    }
}

/// The answer to the final question was lost, and the person says yes meanwhile.
#[test]
fn routing_key_search_repeat_takes_up_the_answer_once() {
    let state = recorded_state("missing-final", false, "card");
    let question = |key: &str, final_question: bool| {
        let mut question = json!({"credential_id": key, "decision_id": "dec_000000000000",
            "est_cost_nanos": 130_048_000, "kind": "model", "request_id": "serial-search-run",
            "strict_placement": true});
        if !final_question {
            question["card"] = json!("never");
        }
        question
    };
    for (at, key) in [(NOW, "credential-1"), (NOW + 1, "credential-2")] {
        assert_eq!(ask(&state, question(key, false), at)["decision"], "refuse");
    }
    let card_id = pending_id(&ask(&state, question("credential-1", true), NOW + 2)).to_owned();
    state.with_budget_ledger(|ledger, _, _| {
        let mut card = ledger.cards()[&card_id].clone();
        card.state = "approved".into();
        card.answered_at_ms = Some(NOW + 3);
        ledger.stage_card(card, NOW + 3);
    });
    let granted = ask(&state, question("credential-1", true), NOW + 4);
    assert_eq!(granted["decision"], "allow", "{granted}");
    let again = ask(&state, question("credential-1", true), NOW + 5);
    assert_eq!(again["hold_id"], granted["hold_id"], "{again}");
    // Asking for the other key must neither spend that yes nor open a card.
    let other = ask(&state, question("credential-2", false), NOW + 6);
    assert_eq!(other["decision"], "placement_mismatch", "{other}");
    state.with_budget_ledger(|ledger, _, _| assert_eq!(ledger.cards().len(), 1));
}
