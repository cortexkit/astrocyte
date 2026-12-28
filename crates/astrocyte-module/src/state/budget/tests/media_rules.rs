use serde_json::Value;

use super::*;
use crate::ops::{dispatch_with_clock, OP_LIMITS_MEDIA_CHECK, OP_LIMITS_STATUS, OP_VERDICT};

const AGENT: &str = "example-agent";
const PROJECT: &str = "example-project";
const WORKSPACE: &str = "example-workspace";
const DOLLAR: u64 = 1_000_000_000;

mod fleet;
mod sign_in;
mod vectors;
mod words;
pub(super) use fleet::{shared_zone_samples, zone_samples};

fn settings(state: &SharedState, limits: Value) {
    crate::managed_settings::apply(state, json!({"spend_limits": limits})).unwrap();
}

fn prepared() -> SharedState {
    prepared_with_presence(false)
}

fn prepared_with_presence(presence: bool) -> SharedState {
    let state = test_state();
    state.reconcile_budget_at(NOW, zone("UTC"));
    state.publish_card_capabilities(Some(cards::tests::capabilities_with_presence(presence)));
    state
}

fn rule(id: &str, scope: Value, kind: &str, mode: Value) -> Value {
    json!({"id":id,"scope":scope,"kind":kind,"mode":mode})
}

fn once(amount: u64, since: i64) -> Value {
    json!({"limit": amount,"period":"once","since_ms":since})
}

fn request(id: &str, usage: &str, estimate: u64) -> Value {
    json!({"request_id": id, "kind": "media", "agent_id": AGENT, "project_id": PROJECT,
        "est_cost_nanos": estimate, "media": {"kind":"video", "use":usage,
        "provider":"example-provider", "model":"example-model", "output":"one short video"}})
}

fn verdict(state: &SharedState, request: Value, now: i64) -> Value {
    dispatch_with_clock(state, OP_VERDICT, request, || now).unwrap()
}

fn status(state: &SharedState, now: i64) -> Value {
    dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || now).unwrap()
}

fn check(state: &SharedState, project: Option<&str>, now: i64) -> Value {
    dispatch_with_clock(
        state,
        OP_LIMITS_MEDIA_CHECK,
        json!({"agent_id":AGENT,"project_id":project}),
        || now,
    )
    .unwrap()
}

fn placement(state: &SharedState, id: &str, workspace: &str, since: i64) {
    state
        .ordered_write(|tx| {
            let page = Page {
                facts: vec![
                    json!({"fact_id":id,"project_id":PROJECT,"workspace_id":workspace,
                "effective_from_ms":since,"recorded_at_ms":since}),
                ],
                next: None,
                through: json!(id),
            };
            let changed = commit_page(tx, Publisher::Entorhinal, None, &page, since)?;
            Ok(((), changed))
        })
        .unwrap();
}

/// A card whose approval passes a limit or an allowance needs the device check,
/// also when a rule asks each time anyway. Other cards are approved with one tap.
#[test]
fn media_card_presence_requirements_follow_what_is_crossed_and_the_capability() {
    let ask = rule("ask", json!({"project":PROJECT}), "video", json!("ask"));
    let allowance = |limit| {
        rule(
            "allowance",
            json!({"overall":true}),
            "video",
            once(limit, NOW),
        )
    };
    for (reason, limits, needs_presence) in [
        ("default_ask", json!({}), false),
        (
            "default_ask",
            json!({"overall":{"day_usd":5},"at_limit":"card"}),
            false,
        ),
        (
            "default_ask",
            json!({"overall":{"day_usd":1},"at_limit":"card"}),
            true,
        ),
        ("rule_ask", json!({"media":[ask, allowance(5)]}), false),
        ("rule_ask", json!({"media":[ask, allowance(1)]}), true),
        ("allowance", json!({"media":[allowance(1)]}), true),
        (
            "limit",
            json!({"media":[allowance(5)],"overall":{"day_usd":1},"at_limit":"card"}),
            true,
        ),
    ] {
        for presence in [true, false] {
            let state = prepared_with_presence(presence);
            settings(&state, limits.clone());
            let reply = verdict(&state, request("presence", "alfonso", 2 * DOLLAR), NOW);
            state.with_budget_ledger(|ledger, _, _| {
                let card = &ledger.cards()[reply["card_id"].as_str().unwrap()];
                let filing = cards::filing(card).unwrap();
                assert_eq!(filing["scope"]["media"]["reason"], reason);
                assert_eq!(
                    filing.get("require_presence"),
                    (presence && needs_presence).then_some(&json!(true)),
                    "reason={reason}, presence capability={presence}"
                );
            });
        }
    }
}

fn assert_media_card_cost(maximum: Option<u64>, cost: &str, prompt_start: &str) {
    let state = prepared();
    let mut body = request("cost-wording", "alfonso", 1_120_000_000);
    if let Some(maximum) = maximum {
        body["max_cost_nanos"] = json!(maximum);
    }
    let reply = verdict(&state, body, NOW);
    let card = state.with_budget_ledger(|ledger, _, _| {
        cards::filing(&ledger.cards()[reply["card_id"].as_str().unwrap()]).unwrap()
    });
    assert_eq!(
        card["prompt"],
        format!("{prompt_start} No allowance set. Allow it once?")
    );
    assert!(card["facts"]
        .as_array()
        .unwrap()
        .contains(&json!({"label":"Cost", "value":cost})));
    assert_eq!(card["scope"]["media"]["est_cost_nanos"], 1_120_000_000_u64);
    assert_eq!(
        card["scope"]["media"].get("max_cost_nanos"),
        maximum.map(|value| json!(value)).as_ref()
    );
}

#[test]
fn media_card_cost_without_maximum() {
    assert_media_card_cost(None, "$1.12", "Make one short video for $1.12?");
}

#[test]
fn media_card_cost_with_equal_maximum() {
    assert_media_card_cost(
        Some(1_120_000_000),
        "$1.12",
        "Make one short video for $1.12?",
    );
}

#[test]
fn media_card_cost_with_higher_maximum() {
    assert_media_card_cost(
        Some(1_680_000_000),
        "Estimated $1.12, $1.68 to reserve",
        "Make one short video? Estimated cost $1.12, $1.68 to reserve.",
    );
}

fn pushed(state: &SharedState, request: &str, at: i64) -> String {
    dispatch(state, OP_EVENT_INGEST, json!({
        "producer":"media-fixture", "producer_ref":request, "budget_request_id":request,
        "provider":"example-provider", "model":"example-model", "occurred_at_ms":at, "charge_basis":"metered_api",
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
    })).unwrap()["event_id"].as_str().unwrap().to_owned()
}

#[test]
fn media_status_lists_no_rules_as_an_empty_array() {
    // The phone tells a Tracker with no media rules apart from one without
    // media support by the explicit empty list.
    let state = prepared();
    let reply = status(&state, NOW);
    assert_eq!(reply["media"], json!([]));
}

#[test]
fn media_status_once_row_carries_since_ms_only() {
    // One-off allowances count from a saved start, so status surfaces it for
    // an editor confirming the new start. Day and month rows reset on
    // schedule and ask rows carry no spend, so they leave it out. Verdict
    // rules and card scopes leave it out too.
    let state = prepared();
    let since = NOW - 1_000;
    settings(
        &state,
        json!({"media":[
            rule("once-video", json!({"overall":true}), "video", once(10, since)),
            rule("day-image", json!({"overall":true}), "image", json!({"limit":10,"period":"day"})),
            rule("month-speech", json!({"overall":true}), "speech", json!({"limit":10,"period":"month"})),
            rule("ask-music", json!({"overall":true}), "music", json!("ask")),
        ]}),
    );
    let reply = status(&state, NOW);
    let by_id = |id: &str| {
        reply["media"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["rule_id"] == id)
            .cloned()
            .unwrap()
    };
    let once_row = by_id("once-video");
    assert_eq!(once_row["period"], "once");
    assert_eq!(once_row["since_ms"], since);
    assert!(once_row.get("resets_at_ms").is_none());
    for id in ["day-image", "month-speech"] {
        let row = by_id(id);
        assert!(row.get("since_ms").is_none(), "{id}");
        assert!(row["resets_at_ms"].is_number(), "{id}");
    }
    let ask_row = by_id("ask-music");
    assert!(ask_row.get("since_ms").is_none());
    assert!(ask_row.get("period").is_none());
    let check_row = check(&state, Some(PROJECT), NOW)["media"]["video"]["limits"][0].clone();
    assert_eq!(check_row["since_ms"], since);
}

#[test]
fn media_rules_scope_beats_kind_and_maximum_is_held() {
    let state = prepared();
    settings(
        &state,
        json!({"media":[
            rule("public-video", json!({"overall":true}), "video", json!("ask")),
            rule("agent-all", json!({"alfonso":AGENT}), "all", once(20, NOW)),
        ]}),
    );
    let mut body = request("video-1", "alfonso", DOLLAR);
    body["max_cost_nanos"] = json!(2 * DOLLAR);
    let reply = verdict(&state, body.clone(), NOW);
    assert_eq!(reply["decision"], "allow");
    assert!(reply["hold_id"].is_string());
    assert_eq!(verdict(&state, body, NOW), reply);
    assert_eq!(status(&state, NOW)["media"][1]["held_nanos"], 2 * DOLLAR);
    assert_eq!(
        check(&state, Some(PROJECT), NOW)["media"]["video"]["rule_id"],
        "agent-all"
    );
    state.with_budget_ledger(|ledger, _, _| assert!(ledger.cards().is_empty()));
}

#[test]
fn media_rules_ordinary_refusal_wins_and_crossed_project_names_its_rule() {
    let state = prepared();
    let rules = json!([
        rule("agent-all", json!({"alfonso":AGENT}), "all", once(20, NOW)),
        rule(
            "project-video",
            json!({"project":PROJECT}),
            "video",
            once(1, NOW)
        ),
    ]);
    settings(&state, json!({"media":rules,"overall":{"day_usd":1}}));
    let ordinary = verdict(&state, request("ordinary-wins", "alfonso", 2 * DOLLAR), NOW);
    assert_eq!(ordinary["decision"], "refuse");
    assert_eq!(ordinary["limit"]["scope"], "overall");
    assert!(ordinary.get("rule").is_none());
    state.with_budget_ledger(|ledger, _, _| assert!(ledger.cards().is_empty()));
    settings(&state, json!({"media":rules}));
    let reply = verdict(
        &state,
        request("project-crossed", "alfonso", 2 * DOLLAR),
        NOW,
    );
    assert_eq!(reply["decision"], "ask");
    assert_eq!(reply["rule"]["scope"], "project");
    assert_eq!(reply["rule"]["id"], PROJECT);
    assert_eq!(reply["rule"]["covers"], "video");

    settings(
        &state,
        json!({"media":[rule("project-all", json!({"project":PROJECT}), "all", once(20, NOW))],"overall":{"day_usd":1}}),
    );
    let no_bypass = verdict(
        &state,
        request("project-cannot-bypass", "alfonso", 2 * DOLLAR),
        NOW,
    );
    assert_eq!(no_bypass["decision"], "refuse");
    assert_eq!(no_bypass["limit"]["scope"], "overall");
}

#[test]
fn media_check_reports_current_room_after_a_refusal_and_release() {
    let state = prepared();
    settings(
        &state,
        json!({"alfonso_default":{"day_usd":5},"at_limit":"refuse"}),
    );
    let held = verdict(&state, request("first", "stack", 3 * DOLLAR), NOW);
    let second = request("second", "stack", 3 * DOLLAR);
    let denied = verdict(&state, second.clone(), NOW + 1);
    assert_eq!(denied["decision"], "refuse");
    let balance = |at| {
        let body = dispatch_with_clock(
            &state,
            OP_LIMITS_MEDIA_CHECK,
            json!({"agent_id":AGENT}),
            || at,
        )
        .unwrap();
        let limits = body["ordinary_limits"].as_array().unwrap();
        assert_eq!(limits.len(), 1);
        let row = &limits[0];
        assert_eq!(row["scope"], "alfonso");
        assert_eq!(row["reached"], true, "the refusal is still in the history");
        row["remaining_nanos"].as_u64().unwrap()
    };
    assert_eq!(balance(NOW + 1), 2 * DOLLAR);
    assert!(state.budget_release(held["hold_id"].as_str().unwrap(), NOW + 2));
    let expired = NOW + 2 + 120_000;
    assert_eq!(balance(expired - 1), 2 * DOLLAR);
    assert_eq!(balance(expired), 5 * DOLLAR);
    assert_eq!(verdict(&state, second, expired)["decision"], "allow");
    assert_eq!(balance(expired), 2 * DOLLAR);
}

#[test]
fn media_rules_stack_keeps_ordinary_limits_and_missing_cards_fail_closed() {
    let state = test_state();
    state.reconcile_budget_at(NOW, zone("UTC"));
    let params = request("approval-unavailable", "alfonso", DOLLAR);
    assert_eq!(
        dispatch_with_clock(&state, OP_VERDICT, params, || NOW),
        Err((
            "unavailable".into(),
            "Media spending approval is unavailable.".into()
        ))
    );
    settings(
        &state,
        json!({"media":[rule("everyone",json!({"overall":true}),"all",once(0,NOW))],"overall":{"day_usd":2}}),
    );
    let stack = verdict(&state, request("stack-use", "stack", DOLLAR), NOW);
    assert_eq!(stack["decision"], "allow");
    assert!(stack["hold_id"].is_string());
    let mut legacy = request("legacy-use", "stack", 2 * DOLLAR);
    legacy.as_object_mut().unwrap().remove("media");
    let legacy = verdict(&state, legacy, NOW);
    assert_eq!(legacy["decision"], "refuse");
    assert_eq!(legacy["limit"]["scope"], "overall");
    assert_eq!(status(&state, NOW)["media"][0]["held_nanos"], 0);
    state.with_budget_ledger(|ledger, _, _| assert!(ledger.cards().is_empty()));
}

#[test]
fn media_rules_workspace_at_verdict_and_check_share_the_deciding_rule() {
    let state = prepared();
    settings(
        &state,
        json!({"media":[
            rule("workspace-all", json!({"workspace":WORKSPACE}), "all", once(20,NOW)),
            rule("workspace-video", json!({"workspace":WORKSPACE}), "video", json!("ask"))
        ]}),
    );
    placement(&state, "old-placement", WORKSPACE, NOW);
    placement(&state, "future-placement", "other-workspace", NOW + 100);
    let result = check(&state, Some(PROJECT), NOW);
    assert_eq!(result["workspace_id"], WORKSPACE);
    assert_eq!(result["media"]["video"]["rule_id"], "workspace-video");
    assert_eq!(
        result["media"]["video"]["limits"][0]["rule_id"],
        "workspace-all"
    );
    let asked = verdict(&state, request("located", "alfonso", DOLLAR), NOW);
    assert_eq!(
        asked["rule"],
        json!({"scope":"workspace","id":WORKSPACE,"covers":"video","mode":"ask"})
    );
    for project in [None, Some("unplaced-project")] {
        let result = check(&state, project, NOW);
        assert!(result.get("workspace_id").is_none());
        assert_eq!(result["media"]["video"]["default"], true);
    }
    let mut unplaced = request("unplaced", "alfonso", DOLLAR);
    unplaced["project_id"] = json!("unplaced-project");
    assert_eq!(verdict(&state, unplaced, NOW)["rule"]["default"], true);
    assert_eq!(
        check(&state, Some(PROJECT), NOW + 100)["workspace_id"],
        "other-workspace"
    );
}

#[test]
fn media_rules_once_counts_only_matched_alfonso_spend_since_creation_across_pruning_and_edits() {
    let state = prepared();
    let allowance = |limit, since| rule("once", json!({"overall":true}), "all", once(limit, since));
    settings(
        &state,
        json!({"media":[allowance(30,NOW-10)],"overall":{"month_usd":100}}),
    );
    for (id, usage, at, amount) in [
        ("pre-rule", "alfonso", NOW - 5, 3 * DOLLAR),
        ("matches-rule", "alfonso", NOW + 1, 5 * DOLLAR),
        ("stack-priced", "stack", NOW + 1, 7 * DOLLAR),
    ] {
        let reply = verdict(&state, request(id, usage, 10 * DOLLAR), at);
        assert!(reply["hold_id"].is_string(), "{reply}");
        price_amount(
            &state,
            &pushed(&state, id, at),
            i64::try_from(amount).unwrap(),
        );
    }
    let unmatched = pushed(&state, "no-hold", NOW + 1);
    price(&state, &unmatched);
    let unresolved = verdict(
        &state,
        request("unresolved-media", "alfonso", 2 * DOLLAR),
        NOW + 1,
    );
    assert_eq!(unresolved["decision"], "allow");
    pushed(&state, "unresolved-media", NOW + 1);
    assert!(state.flush_budget_mirror().unwrap());
    settings(
        &state,
        json!({"media":[allowance(8,NOW)],"overall":{"month_usd":100}}),
    );
    let future = NOW + 68 * 24 * 60 * 60 * 1_000;
    state.reconcile_budget_inner(future, Some(zone("UTC")), PRUNE);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.reconcile_budget_at(future, zone("UTC"));
    let totals = &status(&state, future)["media"][0];
    assert_eq!(totals["priced_nanos"], 5 * DOLLAR);
    assert_eq!(totals["held_nanos"], 0);
    assert_eq!(totals["estimated_nanos"], 2 * DOLLAR);
    assert!(totals.get("resets_at_ms").is_none());
    let reply = verdict(
        &state,
        request("one-off-exhausted", "alfonso", 2 * DOLLAR),
        future,
    );
    assert_eq!(reply["decision"], "ask");
    assert_eq!(reply["rule"]["spent_nanos"], 7 * DOLLAR);
    settings(&state, json!({"media":[allowance(10,NOW)]}));
    let check = check(&state, Some(PROJECT), future);
    assert_eq!(
        check["media"]["video"]["limits"][0]["remaining_nanos"],
        3 * DOLLAR
    );
    assert_eq!(
        verdict(
            &state,
            request("amount-edited", "alfonso", 2 * DOLLAR),
            future
        )["decision"],
        "allow"
    );
}

#[tokio::test]
async fn media_rules_default_card_approves_once_and_pins_exact_request_across_reload() {
    let state = prepared_with_presence(true);
    let mut body = request("approval", "alfonso", DOLLAR);
    body["max_cost_nanos"] = json!(2 * DOLLAR);
    let ask = verdict(&state, body.clone(), NOW);
    assert_eq!(ask["decision"], "ask");
    assert_eq!(
        ask["rule"],
        json!({"scope":"overall", "covers":"media", "mode":"ask", "default":true})
    );
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(verdict(&state, body.clone(), NOW), ask);
    for (path, value, field) in [
        ("/media/provider", json!("changed-provider"), "media"),
        ("/media/model", json!("changed-model"), "media"),
        ("/media/output", json!("another video"), "media"),
        ("/est_cost_nanos", json!(0), "est_cost_nanos"),
        ("/max_cost_nanos", json!(3 * DOLLAR), "max_cost_nanos"),
    ] {
        let mut changed = body.clone();
        *changed.pointer_mut(path).unwrap() = value;
        assert_eq!(
            dispatch_with_clock(&state, OP_VERDICT, changed, || NOW),
            Err(("malformed".into(), field.into()))
        );
    }
    settings(
        &state,
        json!({"media":[rule("new-rule",json!({"overall":true}),"all",once(5,NOW))]}),
    );
    assert_eq!(
        verdict(&state, body.clone(), NOW),
        ask,
        "setting edits do not replace a pending card"
    );
    cards::tests::approve_once_without_presence(&state, ask["card_id"].as_str().unwrap(), NOW)
        .await;
    let granted = verdict(&state, body.clone(), NOW);
    assert_eq!(granted["decision"], "allow");
    assert_eq!(status(&state, NOW)["media"][0]["held_nanos"], 2 * DOLLAR);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(verdict(&state, body.clone(), NOW), granted);
    body["media"]["provider"] = json!("changed-provider");
    assert_eq!(
        dispatch_with_clock(&state, OP_VERDICT, body, || NOW),
        Err(("malformed".into(), "media".into()))
    );
}

/// Ask for `id` at a dollar, approve its card and return the card's ID. The
/// request itself isn't repeated yet, so nothing is granted.
async fn approved(state: &SharedState, id: &str) -> String {
    let ask = verdict(state, request(id, "alfonso", DOLLAR), NOW);
    assert_eq!(ask["decision"], "ask", "{ask}");
    let card = ask["card_id"].as_str().unwrap().to_owned();
    cards::tests::approve_once_without_presence(state, &card, NOW).await;
    card
}

/// The request of an approved card was refused: it has no hold, and its card
/// still waits for a retry.
fn assert_still_approved(state: &SharedState, id: &str, card: &str) {
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_request(id).is_none());
        assert_eq!(ledger.cards()[card].state, "approved");
    });
}

fn overall_held(state: &SharedState, now: i64) -> Value {
    status(state, now)["overall"]["day"]["held_nanos"].clone()
}

#[tokio::test]
async fn media_rules_approved_cards_cannot_both_spend_the_last_dollar() {
    let state = prepared();
    settings(&state, json!({"overall":{"day_usd":1}}));
    // Neither card holds money, so each request fits when it is asked.
    approved(&state, "first").await;
    let waiting = approved(&state, "second").await;

    let first = verdict(&state, request("first", "alfonso", DOLLAR), NOW);
    assert_eq!(first["decision"], "allow");
    let refused = verdict(&state, request("second", "alfonso", DOLLAR), NOW);
    assert_eq!(refused["decision"], "refuse", "{refused}");
    assert_eq!(refused["limit"]["scope"], "overall");
    assert_eq!(refused["limit"]["period"], "day");
    assert_eq!(refused["limit"]["spent_nanos"], DOLLAR);
    assert_still_approved(&state, "second", &waiting);
    state.with_budget_ledger(|ledger, _, _| {
        let events: Vec<_> = ledger
            .events()
            .values()
            .map(|event| (event.request_id.as_str(), event.decision.as_str()))
            .collect();
        assert_eq!(events, [("second", "refuse")]);
    });

    // The granted hold is replayed although the limit is now reached.
    assert_eq!(
        verdict(&state, request("first", "alfonso", DOLLAR), NOW),
        first
    );
    assert_eq!(overall_held(&state, NOW), DOLLAR);

    // Unused money comes back at most two minutes after a release.
    assert!(state.budget_release(first["hold_id"].as_str().unwrap(), NOW));
    let later = NOW + 2 * 60_000;
    let second = verdict(&state, request("second", "alfonso", DOLLAR), later);
    assert_eq!(second["decision"], "allow", "{second}");
    assert_eq!(overall_held(&state, later), DOLLAR);
}

/// An approval answers the limits that its card named. It was given without the
/// device check when the card named none, so it doesn't pass a limit that other
/// spending has reached since.
#[tokio::test]
async fn media_rules_a_limit_reached_after_the_approval_is_asked_about() {
    let state = prepared_with_presence(true);
    settings(&state, json!({"overall":{"day_usd":1},"at_limit":"card"}));
    approved(&state, "first").await;
    let silent = approved(&state, "second").await;
    let first = verdict(&state, request("first", "alfonso", DOLLAR), NOW);
    assert_eq!(first["decision"], "allow", "{first}");

    let body = request("second", "alfonso", DOLLAR);
    let again = verdict(&state, body.clone(), NOW);
    assert_eq!(again["decision"], "ask", "{again}");
    let card = again["card_id"].as_str().unwrap();
    assert_ne!(card, silent);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[&silent].state, "abandoned");
        let card = &ledger.cards()[card];
        assert!(card.require_presence);
        let named = &card.media_context.as_ref().unwrap().crossed_ordinary;
        assert_eq!(named.len(), 1);
        assert_eq!(named[0]["scope"], "overall");
        assert_eq!(named[0]["period"], "day");
    });
    assert_eq!(overall_held(&state, NOW), DOLLAR);

    // This card named the limit, so its approval passes it without another.
    cards::tests::approve_once(&state, card, NOW).await;
    assert_eq!(verdict(&state, body, NOW)["decision"], "allow");
    assert_eq!(overall_held(&state, NOW), 2 * DOLLAR);
}

/// The approval was for the limit of one day. The next day's spending is asked about
/// again, and the old card is kept until there is a new one.
#[tokio::test]
async fn media_rules_an_approval_passes_the_limit_of_its_own_day_only() {
    let tomorrow = NOW + 24 * 60 * 60_000;
    let state = prepared_with_presence(true);
    settings(&state, json!({"overall":{"day_usd":1},"at_limit":"card"}));
    approved(&state, "today").await;
    let today = verdict(&state, request("today", "alfonso", DOLLAR), NOW);
    assert_eq!(today["decision"], "allow", "{today}");
    let body = request("late", "alfonso", DOLLAR);
    let ask = verdict(&state, body.clone(), NOW);
    let card = ask["card_id"].as_str().unwrap();
    cards::tests::approve_once(&state, card, NOW).await;

    state.reconcile_budget_at(tomorrow, zone("UTC"));
    let next = request("tomorrow", "alfonso", DOLLAR);
    let first = verdict(&state, next.clone(), tomorrow);
    let first = first["card_id"].as_str().unwrap();
    cards::tests::approve_once_without_presence(&state, first, tomorrow).await;
    assert_eq!(verdict(&state, next, tomorrow)["decision"], "allow");

    state.publish_card_capabilities(None);
    assert_eq!(
        dispatch_with_clock(&state, OP_VERDICT, body.clone(), || tomorrow)
            .unwrap_err()
            .0,
        "unavailable"
    );
    assert_still_approved(&state, "late", card);
    state.publish_card_capabilities(Some(cards::tests::capabilities_with_presence(true)));
    let again = verdict(&state, body, tomorrow);
    assert_eq!(again["decision"], "ask", "{again}");
    assert_ne!(again["card_id"], ask["card_id"]);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[card].state, "abandoned");
    });
}

/// Other media used the allowance up between the card and the approval. The card was
/// approved with one tap, and passing an allowance needs the device check.
#[tokio::test]
async fn media_rules_an_allowance_used_up_after_the_approval_is_asked_about() {
    let state = prepared_with_presence(true);
    settings(
        &state,
        json!({"media":[
            rule("ask", json!({"project":PROJECT}), "video", json!("ask")),
            rule("shared", json!({"overall":true}), "all", once(1, NOW)),
        ]}),
    );
    approved(&state, "first").await;
    let silent = approved(&state, "second").await;
    let first = verdict(&state, request("first", "alfonso", DOLLAR), NOW);
    assert_eq!(first["decision"], "allow", "{first}");

    let body = request("second", "alfonso", DOLLAR);
    let again = verdict(&state, body.clone(), NOW);
    assert_eq!(again["decision"], "ask", "{again}");
    let card = again["card_id"].as_str().unwrap();
    assert_ne!(card, silent);
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_request("second").is_none());
        assert_eq!(ledger.cards()[&silent].state, "abandoned");
        let filing = cards::filing(&ledger.cards()[card]).unwrap();
        assert_eq!(filing["require_presence"], true);
        let allowances = filing["scope"]["media"]["allowances"].as_array().unwrap();
        assert_eq!(allowances.len(), 1);
        assert_eq!(allowances[0]["rule_id"], "shared");
        assert_eq!(allowances[0]["remaining_nanos"], 0);
    });
    let held = || status(&state, NOW)["media"][1]["held_nanos"].clone();
    assert_eq!(held(), DOLLAR);

    // This card named the allowance, so its approval passes it without another.
    cards::tests::approve_once(&state, card, NOW).await;
    assert_eq!(verdict(&state, body, NOW)["decision"], "allow");
    assert_eq!(held(), 2 * DOLLAR);
}

/// An approval passes the allowance that its card named. Another rule, another
/// amount or a new start is another allowance, and the rules in force decide.
#[tokio::test]
async fn media_rules_an_approval_passes_only_the_allowance_that_its_card_named() {
    let allowance = |id, amount, since| {
        json!([rule(
            id,
            json!({"overall":true}),
            "video",
            once(amount, since)
        )])
    };
    for (change, media, decision) in [
        ("none", allowance("video", 1, NOW), "allow"),
        ("a smaller amount", allowance("video", 0, NOW), "ask"),
        ("a new start", allowance("video", 1, NOW - 1), "ask"),
        ("another rule", allowance("other", 1, NOW), "ask"),
        ("a larger amount", allowance("video", 5, NOW), "allow"),
        ("no rule", json!([]), "allow"),
    ] {
        let state = prepared_with_presence(true);
        settings(&state, json!({"media":allowance("video", 1, NOW)}));
        let body = request("named", "alfonso", 2 * DOLLAR);
        let ask = verdict(&state, body.clone(), NOW);
        assert_eq!(ask["decision"], "ask", "{ask}");
        let card = ask["card_id"].as_str().unwrap();
        cards::tests::approve_once(&state, card, NOW).await;
        // What the card named is still known after a restart.
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();

        settings(&state, json!({"media":media}));
        let reply = verdict(&state, body, NOW);
        assert_eq!(reply["decision"], decision, "{change}: {reply}");
        assert_ne!(reply["card_id"], ask["card_id"], "{change}");
        state.with_budget_ledger(|ledger, _, _| {
            assert_eq!(ledger.cards()[card].state, "abandoned", "{change}");
            assert_eq!(
                ledger.holds.by_request("named").is_some(),
                decision == "allow",
                "{change}"
            );
        });
    }
}

#[tokio::test]
async fn media_rules_approved_card_waits_for_current_and_synced_totals() {
    let tomorrow = NOW + 24 * 60 * 60_000;
    let state = prepared();
    settings(&state, json!({"overall":{"day_usd":5}}));
    let card = approved(&state, "new-day").await;
    let body = request("new-day", "alfonso", DOLLAR);
    let refused = verdict(&state, body.clone(), tomorrow);
    assert_eq!(refused["decision"], "refuse", "{refused}");
    assert_eq!(refused["limit"]["spent_nanos"], 0);
    assert_unsettled(&state, &body, "colliculus", tomorrow);
    assert_still_approved(&state, "new-day", &card);
    state.reconcile_budget_at(tomorrow, zone("UTC"));
    assert_eq!(verdict(&state, body, tomorrow)["decision"], "allow");

    let state = fleet::computer(fleet::OWN);
    settings(
        &state,
        json!({"overall":{"day_usd":5},"when_unreachable":"stop"}),
    );
    let sync = |at| {
        state.note_fleet_totals_published(at, at, None);
        state.note_fleet_totals_read(at);
    };
    sync(NOW);
    let card = approved(&state, "unsynced").await;
    let body = request("unsynced", "alfonso", DOLLAR);
    let later = NOW + 61_000;
    let refused = verdict(&state, body.clone(), later);
    assert_eq!(refused["decision"], "refuse", "{refused}");
    assert_eq!(refused["limit"]["reason"], "totals_unsynced");
    assert_eq!(waiting_reader(&state, &body, "colliculus", later), refused);
    assert_still_approved(&state, "unsynced", &card);
    state.with_budget_ledger(|ledger, _, _| assert!(ledger.events().is_empty()));
    sync(later);
    assert_eq!(verdict(&state, body, later)["decision"], "allow");
}

#[test]
fn budget_unsettled_media_allowance_without_ordinary_limit_has_no_invented_balance() {
    let state = prepared();
    settings(
        &state,
        json!({"media":[rule("video",json!({"overall":true}),"video",json!({"limit":1,"period":"day"}))]}),
    );
    let question = request("only-media", "alfonso", DOLLAR);
    let tomorrow = NOW + 86_400_000;
    assert_eq!(
        dispatch_with_clock(&state, OP_VERDICT, question.clone(), || tomorrow)
            .unwrap_err()
            .0,
        "internal"
    );
    assert_unsettled(&state, &question, "colliculus", tomorrow);
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment("only-media").is_none());
        assert!(ledger.events().is_empty());
        assert!(ledger.cards().is_empty());
    });
    state.reconcile_budget_at(tomorrow, zone("UTC"));
    let grant = waiting_reader(&state, &question, "colliculus", tomorrow);
    assert_eq!(grant["decision"], "allow");
    assert!(grant["hold_id"].is_string());
    assert_eq!(
        waiting_reader(&state, &question, "colliculus", tomorrow),
        grant
    );
}

#[tokio::test]
async fn media_rules_allowance_card_does_not_grant_without_verified_presence() {
    let state = prepared_with_presence(true);
    settings(
        &state,
        json!({"media":[rule("allowance",json!({"overall":true}),"video",once(1,NOW))]}),
    );
    let body = request("allowance-presence", "alfonso", 2 * DOLLAR);
    let ask = verdict(&state, body.clone(), NOW);
    assert_eq!(ask["decision"], "ask");
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    cards::tests::approve_once_without_presence(&state, ask["card_id"].as_str().unwrap(), NOW)
        .await;
    assert_eq!(verdict(&state, body, NOW)["decision"], "declined");
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_request("allowance-presence").is_none());
    });
}

#[tokio::test]
async fn media_rules_decline_replays_and_an_ordinary_card_stays_pending_when_media_fits() {
    let state = prepared();
    let ask_terms = request("declined-media", "alfonso", DOLLAR);
    let ask = verdict(&state, ask_terms.clone(), NOW);
    cards::tests::deny_once(&state, ask["card_id"].as_str().unwrap(), NOW).await;
    let mut declined = ask.clone();
    declined["decision"] = json!("declined");
    declined["approval"] = json!({"elicitation_id":"el_1"});
    assert_eq!(verdict(&state, ask_terms.clone(), NOW), declined);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(verdict(&state, ask_terms, NOW), declined);
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_request("declined-media").is_none());
        assert_eq!(ledger.cards().len(), 1);
    });
    settings(
        &state,
        json!({"media":[rule("allow",json!({"overall":true}),"all",once(5,NOW))],
        "overall":{"day_usd":0},"at_limit":"card"}),
    );
    let ordinary_terms = request("ordinary-card", "alfonso", DOLLAR);
    let ordinary = verdict(&state, ordinary_terms.clone(), NOW);
    assert_eq!(ordinary["decision"], "pending");
    assert!(ordinary.get("rule").is_none());
    cards::tests::approve_once(&state, ordinary["card_id"].as_str().unwrap(), NOW).await;
    assert_eq!(verdict(&state, ordinary_terms, NOW)["decision"], "allow");
    assert_eq!(status(&state, NOW)["media"][0]["held_nanos"], DOLLAR);
}

#[test]
fn run_card_conflict_with_a_media_hold_keeps_the_media_refusal_even_when_only_the_hold_changed() {
    let state = prepared_with_presence(true);
    settings(
        &state,
        json!({
            "media":[rule("allow",json!({"overall":true}),"all",once(20,NOW))],
            "overall":{"day_usd":5},"at_limit":"card"
        }),
    );
    state.identify_budget_computer_from_hello_at(Some("00000000000000000000000000000001"), NOW);
    let media = verdict(&state, request("media", "alfonso", DOLLAR), NOW);
    assert!(media["hold_id"].is_string());
    let model = |params: &Value| {
        let ask = cortexkit_role_budget::decode_verdict_ask(params).unwrap();
        state
            .budget_verdict(ask, "broca", NOW + 1)
            .map(|v| json!(v))
    };
    let mut step = json!({"request_id":"paid", "kind":"model", "run_id":"run",
        "credential_id":"a", "est_cost_nanos": 6 * DOLLAR});
    let question = model(&step).unwrap();
    assert_eq!(question["decision"], "pending");
    let id = question["card_id"].as_str().unwrap();
    let before = state.with_budget_ledger(|ledger, _, _| ledger.cards()[id].clone());
    assert!(before.names_run());
    step["hold_id"] = media["hold_id"].clone();
    assert_eq!(model(&step), Err(("malformed".into(), "hold_id".into())));
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(before, ledger.cards()[id]);
        assert!(ledger.holds.by_increment("paid").is_none());
    });
    step["request_id"] = json!("fresh");
    assert_eq!(model(&step), Err(("malformed".into(), "hold_id".into())));
}

#[test]
fn budget_strict_placement_model_step_cannot_extend_a_fonso_media_hold() {
    let state = prepared();
    settings(
        &state,
        json!({"media":[rule("allow",json!({"overall":true}),"all",once(20,NOW))]}),
    );
    let reply = verdict(&state, request("media", "alfonso", DOLLAR), NOW);
    assert!(reply["hold_id"].is_string());
    assert!(state.flush_budget_mirror().unwrap());
    for reload in [false, true] {
        if reload {
            state.reload_budget().unwrap();
        }
        for id in ["media", "next-model-step"] {
            let step = json!({"request_id":id,"kind":"model","credential_id":"a",
                "hold_id":reply["hold_id"],"est_cost_nanos":1});
            assert_eq!(
                crate::ops::budget_verdict_for_module_with_clock(&state, &step, "broca", || NOW
                    + 1),
                Err(("malformed".into(), "hold_id".into()))
            );
            assert_eq!(status(&state, NOW)["media"][0]["held_nanos"], DOLLAR);
            assert!(!state.flush_budget_mirror().unwrap());
        }
    }
}

#[test]
fn media_rules_ordinary_card_retry_refuses_changed_media_without_replacing_the_card() {
    let state = prepared();
    settings(&state, json!({"overall":{"day_usd":0},"at_limit":"card"}));
    let mut ordinary = request("shared-card-id", "alfonso", DOLLAR);
    ordinary.as_object_mut().unwrap().remove("media");
    ordinary["kind"] = json!("model");
    let pending = verdict(&state, ordinary.clone(), NOW);
    assert_eq!(pending["decision"], "pending");
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();

    let media = request("shared-card-id", "alfonso", DOLLAR);
    let reply = dispatch_with_clock(&state, OP_VERDICT, media, || NOW);
    assert_eq!(reply, Err(("malformed".into(), "media".into())));
    assert_eq!(verdict(&state, ordinary, NOW), pending);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards().len(), 1);
        assert!(ledger.holds.by_request("shared-card-id").is_none());
    });
}

#[test]
fn media_rules_corrupt_saved_card_returns_internal_instead_of_granting_or_refiling() {
    let state = prepared();
    let body = request("corrupt-card", "alfonso", DOLLAR);
    assert_eq!(verdict(&state, body.clone(), NOW)["decision"], "ask");
    assert!(state.flush_budget_mirror().unwrap());
    state.ordered_write(|tx| {
        let changed = tx.execute(
            "UPDATE budget_card SET media_context=json_remove(media_context,'$.terms.media') WHERE request_id='corrupt-card'",
            [],
        ).map_err(|error| error.to_string())?;
        assert_eq!(changed, 1);
        Ok(((), true))
    }).unwrap();
    state.reload_budget().unwrap();

    let (code, _) = dispatch_with_clock(&state, OP_VERDICT, body, || NOW).unwrap_err();
    assert_eq!(code, "internal");
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards().len(), 1);
        assert!(ledger.holds.by_request("corrupt-card").is_none());
    });
}

#[test]
fn media_rules_validate_terms_and_forbid_alfonso_hold_extensions_both_ways() {
    let state = prepared();
    for (path, value, field) in [
        ("/kind", json!("model"), "media"),
        ("/media/kind", json!("unknown"), "media.kind"),
        ("/media/use", json!("unknown"), "media.use"),
        ("/media/provider", json!("é".repeat(257)), "media.provider"),
        ("/media/model", json!(""), "media.model"),
        ("/media/output", json!("two\nlines"), "media.output"),
        ("/media/output", json!("two\u{b}lines"), "media.output"),
        ("/est_cost_nanos", json!(1_u64 << 63), "est_cost_nanos"),
    ] {
        let mut body = request("bad-terms", "alfonso", DOLLAR);
        *body.pointer_mut(path).unwrap() = value;
        assert_eq!(
            dispatch_with_clock(&state, OP_VERDICT, body, || NOW),
            Err(("malformed".into(), field.into()))
        );
    }
    for (member, value, field) in [
        ("agent_id", None, "agent_id"),
        ("max_cost_nanos", Some(json!(1)), "max_cost_nanos"),
        ("max_cost_nanos", Some(json!(1_u64 << 63)), "max_cost_nanos"),
        ("hold_id", Some(json!("ordinary-hold")), "hold_id"),
    ] {
        let mut body = request("bad-terms", "alfonso", DOLLAR);
        if let Some(value) = value {
            body[member] = value;
        } else {
            body.as_object_mut().unwrap().remove(member);
        }
        assert_eq!(
            dispatch_with_clock(&state, OP_VERDICT, body, || NOW),
            Err(("malformed".into(), field.into()))
        );
    }
    settings(
        &state,
        json!({"media":[rule("allow",json!({"overall":true}),"all",once(20,NOW))]}),
    );
    let reply = verdict(&state, request("alfonso-hold", "alfonso", DOLLAR), NOW);
    let mut extension = request("stack-extension", "stack", DOLLAR);
    extension["hold_id"] = reply["hold_id"].clone();
    assert_eq!(
        dispatch_with_clock(&state, OP_VERDICT, extension, || NOW),
        Err(("malformed".into(), "hold_id".into()))
    );
    assert_eq!(status(&state, NOW)["media"][0]["held_nanos"], DOLLAR);
}
