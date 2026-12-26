//! A media provider with several sign-ins asks before one of them is chosen, and
//! repeats its question with the chosen one before it sends anything.

use super::*;

const FIRST_KEY: &str = "apikey:example-first";
const SECOND_KEY: &str = "apikey:example-second";

/// Both keys may spend a dollar a day, and media needs no approval below $20.
fn limited_keys(at_limit: &str) -> SharedState {
    let state = prepared();
    settings(
        &state,
        json!({
            "overall": {"day_usd": 50}, "at_limit": at_limit,
            "sign_in": {(FIRST_KEY): {"day_usd": 1}, (SECOND_KEY): {"day_usd": 1}},
            "media": [rule("all", json!({"overall":true}), "all", json!({"limit":20,"period":"day"}))]
        }),
    );
    state
}

fn with_key(mut request: Value, key: &str) -> Value {
    request["credential_id"] = json!(key);
    request
}

fn held(state: &SharedState, key: &str) -> Value {
    status(state, NOW)["sign_in"][key]["day"]["held_nanos"].clone()
}

#[test]
fn media_key_named_after_the_first_question_is_held_to_its_limits() {
    for at_limit in ["refuse", "card"] {
        for usage in ["alfonso", "stack"] {
            let state = limited_keys(at_limit);
            let one = request("one", usage, DOLLAR);
            let placed = verdict(&state, one.clone(), NOW);
            assert!(placed["hold_id"].is_string(), "{placed}");
            assert_eq!(held(&state, FIRST_KEY), 0);
            // The repeats, and one that lost its key, all get the same hold.
            for repeat in [with_key(one.clone(), FIRST_KEY), one.clone()] {
                for _ in 0..2 {
                    assert_eq!(verdict(&state, repeat.clone(), NOW), placed);
                    assert_eq!(held(&state, FIRST_KEY), DOLLAR);
                    assert_eq!(overall_held(&state, NOW), DOLLAR);
                }
            }

            // The first key has no room left. The hold stays with the other limits
            // until its spender gives it back or finds another key.
            let two = request("two", usage, DOLLAR);
            let other = verdict(&state, two.clone(), NOW);
            let refused = verdict(&state, with_key(two.clone(), FIRST_KEY), NOW);
            assert_eq!(refused["decision"], "refuse", "{at_limit}: {refused}");
            assert_eq!(refused["limit"]["scope"], "sign_in");
            assert_eq!(refused["limit"]["id"], FIRST_KEY);
            assert_eq!(refused["limit"]["spent_nanos"], DOLLAR);
            assert_eq!(held(&state, FIRST_KEY), DOLLAR);
            assert_eq!(overall_held(&state, NOW), 2 * DOLLAR);
            assert_eq!(verdict(&state, with_key(two, SECOND_KEY), NOW), other);
            assert_eq!(held(&state, SECOND_KEY), DOLLAR);

            // Moving the first order to the full second key is refused, too, and
            // the order keeps the key it had.
            let refused = verdict(&state, with_key(one, SECOND_KEY), NOW);
            assert_eq!(refused["limit"]["id"], SECOND_KEY, "{refused}");
            assert!(state.flush_budget_mirror().unwrap());
            state.reload_budget().unwrap();
            for key in [FIRST_KEY, SECOND_KEY] {
                assert_eq!(held(&state, key), DOLLAR, "{usage}: {key} after a restart");
            }
            state.with_budget_ledger(|ledger, _, _| {
                assert!(ledger.cards().is_empty());
                assert_eq!(ledger.events().len(), 2);
            });
        }
    }
}

/// The key is checked against the most that the order can cost, as the hold was.
#[test]
fn media_key_named_later_counts_the_most_that_the_order_can_cost() {
    let state = limited_keys("refuse");
    let mut order = request("order", "alfonso", DOLLAR / 2);
    order["max_cost_nanos"] = json!(2 * DOLLAR);
    assert_eq!(verdict(&state, order.clone(), NOW)["decision"], "allow");
    let refused = verdict(&state, with_key(order, FIRST_KEY), NOW);
    assert_eq!(refused["decision"], "refuse", "{refused}");
    assert_eq!(refused["limit"]["spent_nanos"], 0);
}

/// Only media asks before its key is chosen. A run looks for its hold with the key
/// it began with, also after it moved to another one, and must find it.
#[test]
fn media_only_a_run_that_names_another_key_keeps_its_hold() {
    let state = limited_keys("refuse");
    let run = json!({"request_id":"run", "kind":"model", "est_cost_nanos":DOLLAR,
        "credential_id":FIRST_KEY});
    let placed = verdict(&state, run.clone(), NOW);
    let mut full = run.clone();
    full["request_id"] = json!("other-run");
    full["credential_id"] = json!(SECOND_KEY);
    assert_eq!(verdict(&state, full, NOW)["decision"], "allow");
    let mut moved = run;
    moved["credential_id"] = json!(SECOND_KEY);
    assert_eq!(verdict(&state, moved, NOW), placed);
    assert_eq!(held(&state, FIRST_KEY), DOLLAR);
    assert_eq!(held(&state, SECOND_KEY), DOLLAR);
}
