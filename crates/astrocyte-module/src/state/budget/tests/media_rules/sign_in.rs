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
fn media_stack_late_key_never_files_a_card_when_only_the_key_has_a_limit() {
    for with_details in [false, true] {
        let state = prepared();
        settings(
            &state,
            json!({"sign_in":{(FIRST_KEY):{"day_usd":0}}, "at_limit":"card"}),
        );
        let mut job = request("two-keys", "stack", DOLLAR);
        if !with_details {
            job.as_object_mut().unwrap().remove("media");
        }
        let placed = verdict(&state, job.clone(), NOW);
        assert_eq!(placed["decision"], "allow");
        state.flush_budget_mirror().unwrap();
        state.reload_budget().unwrap();
        let refused = verdict(&state, with_key(job.clone(), FIRST_KEY), NOW + 1);
        assert_eq!(refused["decision"], "refuse", "{refused}");
        assert_eq!(refused["limit"]["id"], FIRST_KEY);
        state.with_budget_ledger(|ledger, _, _| assert!(ledger.cards().is_empty()));

        // A key known from the start is an ordinary spending question.
        job["request_id"] = json!("known-key");
        let asked = verdict(&state, with_key(job, FIRST_KEY), NOW + 2);
        assert_eq!(asked["decision"], "pending");
    }
}

#[test]
fn budget_unsettled_late_media_key_keeps_its_one_reservation_until_rechecked() {
    let state = limited_keys("card");
    let job = request("late-key", "stack", DOLLAR);
    let tomorrow = state.budget_totals().unwrap().periods.day.resets_at_ms;
    let initial = verdict(&state, job.clone(), tomorrow - 1);
    assert!(initial["hold_id"].is_string());
    let named = with_key(job, FIRST_KEY);
    state.flush_budget_mirror().unwrap();
    assert_unsettled(&state, &named, "colliculus", tomorrow);
    assert!(!state.flush_budget_mirror().unwrap());
    state.reconcile_budget_at(tomorrow, zone("UTC"));
    for _ in 0..2 {
        assert_eq!(
            waiting_reader(&state, &named, "colliculus", tomorrow),
            initial
        );
    }
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.cards().is_empty());
        assert!(ledger.events().is_empty());
    });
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

#[test]
fn media_stack_without_facts_names_a_key_at_the_original_amount_after_reload() {
    let state = limited_keys("card");
    let order =
        |id, estimate| json!({"request_id": id, "kind": "media", "est_cost_nanos": estimate});
    let expensive = verdict(&state, order("expensive", 2 * DOLLAR), NOW);
    let fits = verdict(&state, order("fits", DOLLAR), NOW);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();

    let refused = verdict(&state, with_key(order("expensive", 0), FIRST_KEY), NOW);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["id"], FIRST_KEY);
    assert_eq!(verdict(&state, order("expensive", 0), NOW), expensive);
    assert_eq!(held(&state, FIRST_KEY), 0);
    assert_eq!(
        verdict(&state, with_key(order("fits", 9 * DOLLAR), SECOND_KEY), NOW),
        fits
    );
    assert_eq!(held(&state, SECOND_KEY), DOLLAR);
    assert_eq!(overall_held(&state, NOW), 3 * DOLLAR);
    state.with_budget_ledger(|ledger, _, _| assert!(ledger.cards().is_empty()));
}

#[test]
fn media_cannot_name_a_key_on_an_ordinary_or_unidentified_old_hold() {
    let state = limited_keys("card");
    let made = |kind, id| json!({"request_id": id, "kind": kind, "est_cost_nanos": 2 * DOLLAR});
    let ordinary = verdict(&state, made("model", "ordinary"), NOW);
    let unknown = verdict(&state, made("media", "legacy"), NOW);
    assert!(state.flush_budget_mirror().unwrap());
    state
        .with_conn(|conn| {
            conn.execute(
                "UPDATE budget_increment SET request_terms=NULL WHERE request_id='legacy'",
                [],
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    state.reload_budget().unwrap();

    for (id, placed) in [("ordinary", ordinary), ("legacy", unknown)] {
        let changed = with_key(made("media", id), FIRST_KEY);
        let error =
            crate::ops::budget_verdict_for_module_with_clock(&state, &changed, "example", || NOW)
                .unwrap_err();
        assert_eq!(error, ("malformed".to_owned(), "kind".to_owned()));
        let zero = json!({"request_id": id, "kind": "model", "est_cost_nanos": 0});
        assert_eq!(verdict(&state, zero, NOW), placed);
    }
    assert_eq!(held(&state, FIRST_KEY), 0);
    assert!(!state.flush_budget_mirror().unwrap());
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

/// Whether the request's hold exists, and the state of its card.
fn hold_and_card(state: &SharedState, id: &str, card: &str) -> (bool, String) {
    state.with_budget_ledger(|ledger, _, _| {
        let held = ledger.holds.by_request(id).is_some();
        (held, ledger.cards()[card].state.clone())
    })
}

/// While the person decides, the first key can run out. The approval was about the
/// limits that its card named, and those of the key named with the retry are not
/// among them.
#[tokio::test]
async fn media_key_named_after_the_approval_is_held_to_its_limits() {
    for usage in ["alfonso", "stack", "without-facts"] {
        for first in [None, Some(FIRST_KEY)] {
            for second_is_full in [true, false] {
                let case = format!("{usage}, first {first:?}, second full: {second_is_full}");
                let state = prepared();
                settings(
                    &state,
                    json!({
                        "overall": {"day_usd": 1}, "at_limit": "card",
                        "sign_in": {(FIRST_KEY): {"day_usd": 5}, (SECOND_KEY): {"day_usd": 2}},
                    }),
                );
                let used = if second_is_full { DOLLAR } else { 0 };
                if second_is_full {
                    let other = json!({"request_id":"other", "kind":"model",
                        "est_cost_nanos":DOLLAR, "credential_id":SECOND_KEY});
                    assert_eq!(verdict(&state, other, NOW)["decision"], "allow");
                }
                let mut order = request("order", "stack", 2 * DOLLAR);
                if usage == "without-facts" {
                    order.as_object_mut().unwrap().remove("media");
                } else {
                    order["media"]["use"] = json!(usage);
                }
                let question = first.map_or(order.clone(), |key| with_key(order.clone(), key));
                let asked = verdict(&state, question, NOW);
                let card = asked["card_id"].as_str().unwrap().to_owned();
                cards::tests::approve_once(&state, &card, NOW).await;
                if usage == "without-facts" {
                    order["est_cost_nanos"] = json!(0);
                }

                let answer = verdict(&state, with_key(order.clone(), SECOND_KEY), NOW);
                if !second_is_full {
                    assert_eq!(answer["decision"], "allow", "{case}: {answer}");
                    assert_eq!(held(&state, SECOND_KEY), 2 * DOLLAR, "{case}");
                    assert_eq!(held(&state, FIRST_KEY), 0, "{case}");
                    assert_eq!(verdict(&state, order, NOW), answer, "{case}");
                    assert_eq!(overall_held(&state, NOW), 2 * DOLLAR, "{case}");
                    continue;
                }
                assert_eq!(answer["decision"], "refuse", "{case}: {answer}");
                assert_eq!(answer["limit"]["id"], SECOND_KEY, "{case}");
                assert_eq!(answer["limit"]["spent_nanos"], DOLLAR, "{case}");
                assert_eq!(
                    hold_and_card(&state, "order", &card),
                    (false, "approved".into()),
                    "{case}"
                );
                assert_eq!(overall_held(&state, NOW), used, "{case}");

                // The same approval still serves a key with room, but only once.
                let retry = with_key(order, FIRST_KEY);
                let granted = verdict(&state, retry.clone(), NOW);
                assert_eq!(granted["decision"], "allow", "{case}: {granted}");
                assert_eq!(
                    hold_and_card(&state, "order", &card),
                    (true, "abandoned".into()),
                    "{case}"
                );
                assert_eq!(verdict(&state, retry, NOW), granted, "{case}");
                assert_eq!(held(&state, FIRST_KEY), 2 * DOLLAR, "{case}");
                assert_eq!(held(&state, SECOND_KEY), used, "{case}");
                assert_eq!(overall_held(&state, NOW), used + 2 * DOLLAR, "{case}");
            }
        }
    }
}

/// The limit that was asked about can be gone by the time of the retry. Then only the
/// key named with the retry has one.
#[tokio::test]
async fn media_key_named_after_the_approval_is_checked_when_no_other_limit_is_left() {
    let state = prepared();
    let limited = json!({(SECOND_KEY): {"day_usd": 1}});
    settings(
        &state,
        json!({"overall": {"day_usd": 1}, "at_limit": "card", "sign_in": limited}),
    );
    let order = request("order", "stack", 2 * DOLLAR);
    let asked = verdict(&state, order.clone(), NOW);
    cards::tests::approve_once(&state, asked["card_id"].as_str().unwrap(), NOW).await;
    settings(&state, json!({"at_limit": "card", "sign_in": limited}));
    let refused = verdict(&state, with_key(order, SECOND_KEY), NOW);
    assert_eq!(refused["decision"], "refuse", "{refused}");
    assert_eq!(refused["limit"]["id"], SECOND_KEY);
}
