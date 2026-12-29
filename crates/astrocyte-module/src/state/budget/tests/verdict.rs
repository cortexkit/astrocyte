use super::*;

mod aft_spend_samples;
mod broca_samples;
mod card_balance;
mod events;
pub(super) mod fleet;
mod limit_room;
mod mc_spend_samples;
mod placement;
mod plan_extras;
mod plexus_samples;
mod renewed;
mod routing_samples;
mod run_estimate;
mod run_naming;
mod samples;
mod second_admission;
pub(super) mod strict;
mod unpriced;
use crate::ops::{dispatch_with_clock, OP_BUDGET_RELEASE, OP_VERDICT};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

fn sample_dir(set: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors")
        .join(set)
}

fn assert_checksums(set: &str, manifest_digest: &str) {
    let dir = sample_dir(set);
    let checksums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(checksums.as_bytes())),
        manifest_digest
    );
    for line in checksums.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(dir.join(name)).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
    }
}

fn read_sample(set: &str, name: &str) -> Value {
    let path = sample_dir(set).join(name);
    let bytes = std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn limits(state: &SharedState, value: Value) {
    state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(value).unwrap();
}

fn request(id: &str, dollars: u64) -> Value {
    json!({"request_id": id, "kind": "model", "est_cost_nanos": dollars * 1_000_000_000})
}

fn verdict(state: &SharedState, params: Value, now: i64) -> Value {
    dispatch_with_clock(state, OP_VERDICT, params, || now).unwrap()
}

fn hold(reply: &Value) -> &str {
    assert_eq!(reply["decision"], "allow");
    reply["hold_id"].as_str().expect("allow with a hold")
}

fn extension(id: &str, dollars: u64, hold_id: &str) -> Value {
    let mut params = request(id, dollars);
    params["hold_id"] = json!(hold_id);
    params
}

fn assert_no_acknowledgement(state: &SharedState, id: &str) {
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment(id).is_none());
        assert!(ledger.cards().is_empty());
        assert!(ledger.events().is_empty());
    });
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_verdict_no_limit_writes_nothing_and_a_repeat_can_place_a_hold() {
    let state = test_state();
    let params = request("run", 7);
    assert_eq!(
        dispatch(&state, OP_VERDICT, params.clone()).unwrap(),
        json!({"decision":"allow"})
    );
    assert!(!state.flush_budget_mirror().unwrap());

    limits(&state, json!({"overall": {"day_usd": 10}}));
    state.reconcile_budget();
    let granted = dispatch(&state, OP_VERDICT, params.clone()).unwrap();
    assert_eq!(granted["decision"], "allow");
    assert!(granted["hold_id"].is_string());
    assert!(state.flush_budget_mirror().unwrap());

    limits(&state, json!({}));
    assert_eq!(dispatch(&state, OP_VERDICT, params).unwrap(), granted);
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_verdict_before_first_reconciliation_refuses_without_side_effects() {
    let state = test_state();
    limits(
        &state,
        json!({"overall": {"day_usd": 10}, "at_limit": "card"}),
    );
    let params = request("run", 7);
    assert_eq!(
        dispatch(&state, OP_VERDICT, params.clone()).unwrap()["decision"],
        "refuse"
    );
    assert!(state.budget_totals().is_none());
    assert_no_acknowledgement(&state, "run");

    state.reconcile_budget();
    let granted = dispatch(&state, OP_VERDICT, params).unwrap();
    assert_eq!(granted["decision"], "allow");
    assert!(granted["hold_id"].is_string());
}

#[test]
fn budget_zero_estimate_places_and_reopens_a_hold_over_the_limit_without_a_card_or_event() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":4},"at_limit":"card"}));
    state.0.budget.published.write().unwrap().card_capabilities =
        Some(cards::Capabilities::default());
    let event = ingest(&state, "already-over-limit", NOW, "metered_api");
    price(&state, &event);
    state.reconcile_budget_at(NOW, zone("UTC"));

    let opening = request("run", 0);
    let grant = verdict(&state, opening.clone(), NOW);
    let id = hold(&grant);
    assert_eq!(verdict(&state, opening, NOW + 1), grant);
    let release =
        dispatch_with_clock(&state, OP_BUDGET_RELEASE, json!({"hold_id":id}), || NOW + 2).unwrap();
    assert_eq!(release["released"], true);
    let reopened_at = NOW + 3 * 60_000;
    let reopened = verdict(&state, extension("reopen", 0, id), reopened_at);
    assert_eq!(hold(&reopened), id);
    assert_eq!(reopened["hold_expires_at_ms"], reopened_at + 30 * 60_000);

    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.cards().is_empty());
        assert!(ledger.events().is_empty());
        assert_eq!(
            ledger.holds.by_increment("reopen").unwrap().request_id(),
            "run"
        );
    });
    let status =
        dispatch_with_clock(&state, "spend.limits.status", json!({}), || reopened_at).unwrap();
    assert_eq!(status["overall"]["day"]["priced_nanos"], PRICE);
    assert_eq!(status["overall"]["day"]["held_nanos"], 0);
}

#[test]
fn budget_zero_estimate_can_open_before_reconciliation_but_a_paid_step_still_refuses() {
    let state = test_state();
    let opening = request("run", 0);
    assert_eq!(
        verdict(&state, opening.clone(), NOW),
        json!({"decision":"allow"})
    );
    limits(&state, json!({"overall":{"day_usd":4}}));
    assert!(state.budget_totals().is_none());
    let grant = verdict(&state, opening.clone(), NOW);
    let charged = extension("run:step-1", 1, hold(&grant));
    assert_eq!(verdict(&state, charged, NOW + 1)["decision"], "refuse");
    assert_eq!(verdict(&state, opening, NOW + 2), grant);
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment("run:step-1").is_none());
        assert!(ledger.cards().is_empty());
        assert!(ledger.events().is_empty());
    });
}

#[test]
fn budget_zero_estimate_lookup_does_not_bypass_a_pending_card() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":0},"at_limit":"card"}));
    state.0.budget.published.write().unwrap().card_capabilities =
        Some(cards::Capabilities::default());
    state.reconcile_budget_at(NOW, zone("UTC"));

    let pending = verdict(&state, request("run", 1), NOW);
    assert_eq!(pending["decision"], "pending");
    assert_eq!(verdict(&state, request("run", 0), NOW + 1), pending);
    let status = dispatch_with_clock(&state, "spend.limits.status", json!({}), || NOW + 1).unwrap();
    assert_eq!(status["overall"]["day"]["held_nanos"], 0);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.events().len(), 1);
        assert_eq!(ledger.cards().len(), 1);
        assert!(ledger.holds.by_increment("run").is_none());
        assert_eq!(
            ledger.cards()[pending["card_id"].as_str().unwrap()].state,
            "pending"
        );
    });
}

#[test]
fn budget_card_requires_cingulate_capability_and_reports_why_it_refused() {
    let state = test_state();
    limits(
        &state,
        json!({"overall": {"day_usd": 1}, "at_limit": "card"}),
    );
    state.reconcile_budget_at(NOW, zone("UTC"));

    assert_eq!(
        verdict(&state, request("over", 2), NOW)["decision"],
        "refuse"
    );
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment("over").is_none());
        assert!(ledger.cards().is_empty());
        let event = ledger.events().values().next().unwrap();
        assert_eq!(event.decision, "refuse");
        assert!(event.card_id.is_none());
    });
    assert!(state
        .public_projection()
        .health(NOW)
        .degraded_reason
        .is_some_and(|detail| detail.contains("card-requester-astrocyte/v1")));
}

#[test]
fn budget_verdict_checks_the_full_projected_hold_and_replays_a_granted_extension() {
    let state = test_state();
    limits(&state, json!({"overall": {"day_usd": 10}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let placed = verdict(&state, request("run", 7), NOW);
    let id = hold(&placed);
    let before =
        state.with_budget_ledger(|ledger, _, _| ledger.holds.by_hold_id(id).unwrap().clone());
    let crossed = verdict(&state, extension("step-too-big", 5, id), NOW + 60_000);
    assert_eq!(crossed["decision"], "refuse");
    assert_eq!(crossed["limit"]["spent_nanos"], 7_000_000_000_u64);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.holds.by_hold_id(id).unwrap(), &before);
        assert!(ledger.holds.by_increment("step-too-big").is_none());
    });
    let extended = verdict(&state, extension("step", 3, id), NOW + 60_000);
    assert_eq!(hold(&extended), id);
    assert!(state.flush_budget_mirror().unwrap());
    assert_eq!(
        verdict(&state, extension("step", 100, "ignored"), NOW + 90_000),
        extended
    );
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_verdict_returns_a_grant_before_considering_failed_reconciliation() {
    let state = test_state();
    limits(&state, json!({"overall": {"day_usd": 10}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let granted = verdict(&state, request("run", 7), NOW);
    hold(&granted);
    assert!(state.flush_budget_mirror().unwrap());
    state
        .with_conn(|conn| {
            conn.execute_batch(
                "ALTER TABLE budget_event_stamp RENAME TO missing_budget_event_stamp",
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    state.reconcile_budget_at(NOW + 1, zone("UTC"));
    assert!(state
        .0
        .budget
        .detail()
        .unwrap()
        .contains("reconciliation failed"));
    assert_eq!(verdict(&state, request("run", 7), NOW + 1), granted);
    assert_eq!(
        waiting_reader(&state, &request("run", 7), "broca", NOW + 1),
        granted
    );
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_verdict_sign_ins_use_old_and_new_credentials_in_sorted_order_after_reload() {
    let state = test_state();
    limits(
        &state,
        json!({"sign_in":{"a":{"day_usd": 7}}, "overall":{"day_usd": 10}}),
    );
    state.reconcile_budget_at(NOW, zone("UTC"));
    let mut a = request("run", 6);
    a["credential_id"] = json!("a");
    let placed = verdict(&state, a, NOW);
    let id = hold(&placed);
    let mut b = extension("step", 2, id);
    b["credential_id"] = json!("b");
    let crossed = verdict(&state, b.clone(), NOW + 1);
    assert_eq!(crossed["decision"], "refuse");
    assert_eq!(crossed["limit"]["id"], "a");
    assert!(state.with_budget_ledger(|ledger, _, _| ledger.holds.by_increment("step").is_none()));

    limits(&state, json!({"overall":{"day_usd": 10}}));
    b["est_cost_nanos"] = json!(0);
    assert_eq!(hold(&verdict(&state, b, NOW + 2)), id);
    limits(
        &state,
        json!({"sign_in": {"b": {"day_usd": 7}, "a": {"day_usd": 7, "month_usd": 7}}}),
    );
    let mut next = extension("another-step", 2, id);
    next["credential_id"] = json!("b");
    let crossed = verdict(&state, next.clone(), NOW + 3);
    assert_eq!(crossed["limit"]["id"], "a");
    assert_eq!(crossed["limit"]["period"], "day");
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.reconcile_budget_at(NOW + 4, zone("UTC"));
    assert_eq!(verdict(&state, next, NOW + 4), crossed);
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment("another-step").is_none());
        assert_eq!(ledger.events().len(), 1);
    });
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_verdict_extensions_keep_placement_scope_and_use_alfonso_period_fallback() {
    let state = test_state();
    state.reconcile_budget_at(NOW, zone("UTC"));
    limits(&state, json!({"overall":{"day_usd":10}}));
    let mut params = request("run", 6);
    params["agent_id"] = json!("original-agent");
    params["project_id"] = json!("original-project");
    let placed = verdict(&state, params, NOW);
    let mut extension = extension("step", 2, hold(&placed));
    extension["agent_id"] = json!("different-agent");
    extension["project_id"] = json!("different-project");
    for (settings, scope, id, period) in [
        (
            json!({"alfonso_default":{"day_usd":7,"month_usd":7},"alfonso":{"original-agent":{"day_usd":10}},
            "project":{"original-project":{"day_usd":7}},"overall":{"day_usd":7}}),
            "alfonso",
            json!("original-agent"),
            "month",
        ),
        (
            json!({"project":{"original-project":{"day_usd":7,"month_usd":7}},"overall":{"day_usd":7}}),
            "project",
            json!("original-project"),
            "day",
        ),
        (
            json!({"overall":{"day_usd":7,"month_usd":7}}),
            "overall",
            Value::Null,
            "day",
        ),
    ] {
        limits(&state, settings);
        let reply = verdict(&state, extension.clone(), NOW + 1);
        assert_eq!(reply["decision"], "refuse");
        assert_eq!(reply["limit"]["scope"], scope);
        assert_eq!(reply["limit"]["id"], id);
        assert_eq!(reply["limit"]["period"], period);
    }
}

#[test]
fn budget_verdict_parallel_calls_cannot_both_spend_the_same_headroom() {
    let state = test_state();
    limits(&state, json!({"overall": {"day_usd": 10}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let (ready, waiting) = std::sync::mpsc::channel();
    let (go, begin) = std::sync::mpsc::channel();
    let other_state = state.clone();
    let other = std::thread::spawn(move || {
        ready.send(()).unwrap();
        begin.recv_timeout(HANG_GUARD).unwrap();
        verdict(&other_state, request("other", 7), NOW)
    });
    waiting.recv_timeout(HANG_GUARD).unwrap();
    go.send(()).unwrap();
    let first = verdict(&state, request("first", 7), NOW);
    let other = crate::test_support::join_within(other, "the competing verdict");
    let mut decisions = [first["decision"].as_str(), other["decision"].as_str()];
    decisions.sort_unstable();
    assert_eq!(decisions, [Some("allow"), Some("refuse")]);
    state.with_budget_ledger(|ledger, _, _| {
        assert_ne!(
            ledger.holds.by_increment("first").is_some(),
            ledger.holds.by_increment("other").is_some()
        );
    });
}

#[test]
fn budget_verdict_release_keeps_only_the_unsettled_reservation_until_grace_ends() {
    let state = test_state();
    limits(&state, json!({"overall": {"day_usd": 10}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let placed = verdict(&state, request("run", 7), NOW);
    let id = hold(&placed);
    let event = dispatch(&state, OP_EVENT_INGEST, json!({
        "producer":"fixture", "producer_ref":"call", "budget_request_id":"run",
        "occurred_at_ms":NOW, "charge_basis":"metered_api",
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
    })).unwrap();
    price_amount(&state, event["event_id"].as_str().unwrap(), 3_000_000_000);
    state.reconcile_budget_at(NOW + 1, zone("UTC"));
    // The next step's usage is still on its way when the run ends.
    let mut step = request("run:step-2", 4);
    step["hold_id"] = json!(id);
    assert_eq!(hold(&verdict(&state, step, NOW + 1)), id);
    let release_at = NOW + 2;
    let release = |id| {
        dispatch_with_clock(&state, "budget.release", json!({"hold_id": id}), || {
            release_at
        })
        .unwrap()
    };
    assert_eq!(release("unknown"), json!({"released": false}));
    assert_eq!(release(id), json!({"released": true}));
    let params = request("next", 5);
    let refused = verdict(&state, params.clone(), release_at + 119_999);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["spent_nanos"], 7_000_000_000_u64);
    hold(&verdict(&state, params, release_at + 120_000));
}

/// Routing gives a hold back when the chosen sign-in changes before the run starts,
/// and asks again under the same request.
#[test]
fn budget_verdict_judges_a_request_afresh_after_its_hold_was_given_back() {
    let state = test_state();
    limits(
        &state,
        json!({"sign_in": {"full": {"day_usd": 1}}, "overall": {"day_usd": 10}}),
    );
    state.reconcile_budget_at(NOW, zone("UTC"));
    let ask = |sign_in: &str, dollars| {
        let mut params = request("run", dollars);
        params["credential_id"] = json!(sign_in);
        verdict(&state, params, NOW)
    };
    let release = |id: &str| {
        dispatch_with_clock(&state, "budget.release", json!({"hold_id": id}), || NOW).unwrap()
    };
    let first = ask("free", 7);
    let first = hold(&first);
    assert_eq!(release(first), json!({"released": true}));
    // The store already has the first hold when the second one takes its place.
    while state.flush_budget_mirror().unwrap() {}

    let refused = ask("full", 7);
    assert_eq!(refused["decision"], "refuse", "{refused}");
    assert_eq!(refused["limit"]["id"], "full");
    let second = ask("other", 6);
    let second = hold(&second);
    assert_ne!(second, first);
    // A late repeat of the first release doesn't take the new hold away.
    assert_eq!(release(first), json!({"released": false}));

    let held = |holds: &astrocyte_core::budget_holds::HoldIndex| {
        let hold = holds.by_request("run").unwrap();
        assert_eq!(hold.hold_id(), second);
        assert!(!hold.is_released());
        assert_eq!(hold.sign_ins(), std::collections::BTreeSet::from(["other"]));
        assert_eq!(hold.reservation(Default::default()), Ok(6 * 1_000_000_000));
    };
    state.with_budget_ledger(|ledger, _, _| held(&ledger.holds));
    while state.flush_budget_mirror().unwrap() {}
    state
        .with_conn(|conn| {
            held(&astrocyte_core::budget_holds::store::load_holds(conn).unwrap());
            Ok(())
        })
        .unwrap();
}

/// Once a call was linked to the hold, its spender did spend, and a repeat only
/// asks for the same hold again.
#[test]
fn budget_verdict_returns_a_released_hold_that_was_spent_on() {
    let state = test_state();
    limits(&state, json!({"overall": {"day_usd": 10}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let placed = verdict(&state, request("run", 7), NOW);
    let event = dispatch(&state, OP_EVENT_INGEST, json!({
        "producer":"fixture", "producer_ref":"call", "budget_request_id":"run",
        "occurred_at_ms":NOW, "charge_basis":"metered_api",
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
    })).unwrap();
    price_amount(&state, event["event_id"].as_str().unwrap(), 3_000_000_000);
    state.reconcile_budget_at(NOW + 1, zone("UTC"));
    assert!(state.budget_release(hold(&placed), NOW + 2));
    let repeated = verdict(&state, request("run", 7), NOW + 3);
    assert_eq!(hold(&repeated), hold(&placed));
}

const HOLD_TIME: i64 = 30 * 60_000;

/// Report a call under `request`, priced at `dollars` or without a price.
fn report_call(state: &SharedState, request: &str, at: i64, dollars: Option<i64>, now: i64) {
    let event = dispatch(state, OP_EVENT_INGEST, json!({
        "producer":"fixture", "producer_ref":format!("{request}-{at}"),
        "budget_request_id":request, "occurred_at_ms":at, "charge_basis":"metered_api",
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
    })).unwrap();
    if let Some(dollars) = dollars {
        price_amount(
            state,
            event["event_id"].as_str().unwrap(),
            dollars * 1_000_000_000,
        );
    }
    state.reconcile_budget_at(now, zone("UTC"));
}

/// Dollars priced, held and estimated today.
fn spent_today(state: &SharedState, now: i64) -> [u64; 3] {
    let status = dispatch_with_clock(state, "spend.limits.status", json!({}), || now).unwrap();
    ["priced_nanos", "held_nanos", "estimated_nanos"]
        .map(|member| status["overall"]["day"][member].as_u64().unwrap() / 1_000_000_000)
}

/// A computer can sleep in the middle of a run. Its question comes again when the hold
/// is over and others have used the room.
#[test]
fn budget_verdict_judges_a_request_afresh_after_its_hold_expired() {
    let state = test_state();
    limits(&state, json!({"overall": {"day_usd": 10}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let ended = NOW + HOLD_TIME;
    let mut run = request("run", 7);
    run["agent_id"] = json!("example-agent");
    let first = verdict(&state, run.clone(), NOW);
    assert_eq!(verdict(&state, run.clone(), ended - 1), first);
    hold(&verdict(&state, request("other", 5), ended));

    let refused = verdict(&state, run.clone(), ended);
    assert_eq!(refused["decision"], "refuse", "{refused}");
    assert_eq!(refused["limit"]["spent_nanos"], 5_000_000_000_u64);
    // A late report still finds whom the refused request was for.
    state.with_budget_ledger(|ledger, _, _| {
        let expired = ledger.holds.by_request("run").unwrap();
        assert_eq!(expired.hold_id(), hold(&first));
        assert_eq!(expired.owner().agent_id.as_deref(), Some("example-agent"));
    });

    limits(&state, json!({"overall": {"day_usd": 12}}));
    let second = verdict(&state, run.clone(), ended);
    assert_ne!(hold(&second), hold(&first));
    assert_eq!(second["hold_expires_at_ms"], ended + HOLD_TIME);
    assert_eq!(spent_today(&state, ended), [0, 12, 0]);
    assert_eq!(verdict(&state, run, ended + 1), second);
}

/// The call of the expired hold can be reported after the fresh hold. Its price must
/// not use up what the fresh one reserves, and nothing may be reserved twice.
#[test]
fn budget_verdict_a_late_call_of_an_expired_hold_leaves_the_fresh_one_alone() {
    // A run asks once, and a later step asks under the hold of its run.
    for step in [false, true] {
        let state = test_state();
        limits(&state, json!({"overall": {"day_usd": 50}}));
        state.reconcile_budget_at(NOW, zone("UTC"));
        let mut question = request("run", 7);
        if step {
            let placed = verdict(&state, request("run", 0), NOW);
            question = extension("run:step-1", 7, hold(&placed));
        }
        let first = verdict(&state, question.clone(), NOW);
        let ended = NOW + HOLD_TIME;
        let second = verdict(&state, question.clone(), ended);
        assert_eq!(second["hold_expires_at_ms"], ended + HOLD_TIME, "{step}");
        assert_eq!(hold(&first) == hold(&second), step);
        assert_eq!(spent_today(&state, ended), [0, 7, 0], "{step}");

        report_call(&state, "run", NOW + 60_000, Some(3), ended + 1);
        assert_eq!(spent_today(&state, ended + 1), [3, 7, 0], "{step}");
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        assert_eq!(
            spent_today(&state, ended + 1),
            [3, 7, 0],
            "{step}: after a restart"
        );

        // The fresh hold settles with its own call.
        report_call(&state, "run", ended + 60_000, Some(6), ended + 60_001);
        assert_eq!(spent_today(&state, ended + 60_001), [9, 0, 0], "{step}");
        // Now that calls are matched, a repeat gets the hold back, also when it is over.
        assert_eq!(verdict(&state, question, ended + 2 * HOLD_TIME), second);
    }
}

/// A late call without a price counts with one estimate, not with that of each hold.
#[test]
fn budget_verdict_a_late_call_without_a_price_counts_one_estimate() {
    let state = test_state();
    limits(&state, json!({"overall": {"day_usd": 50}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let ended = NOW + HOLD_TIME;
    for at in [NOW, ended] {
        hold(&verdict(&state, request("run", 7), at));
    }
    report_call(&state, "run", NOW + 60_000, None, ended + 1);
    assert_eq!(spent_today(&state, ended + 1), [0, 7, 0]);
    assert_eq!(spent_today(&state, ended + HOLD_TIME), [0, 0, 7]);
}

/// A step is judged like a placement. If it is refused, its hold stays as it was.
#[test]
fn budget_verdict_judges_a_step_afresh_after_its_hold_expired() {
    let state = test_state();
    limits(&state, json!({"overall": {"day_usd": 10}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let run = verdict(&state, request("run", 1), NOW);
    let step = extension("run:step-1", 4, hold(&run));
    verdict(&state, step.clone(), NOW);
    let ended = NOW + HOLD_TIME;
    hold(&verdict(&state, request("other", 8), ended));
    for _ in 0..2 {
        let refused = verdict(&state, step.clone(), ended);
        assert_eq!(refused["decision"], "refuse", "{refused}");
        assert_eq!(refused["limit"]["spent_nanos"], 8_000_000_000_u64);
    }
    limits(&state, json!({"overall": {"day_usd": 13}}));
    let mut without_id = step;
    without_id.as_object_mut().unwrap().remove("hold_id");
    let granted = verdict(&state, without_id, ended);
    assert_eq!(hold(&granted), hold(&run));
    assert_eq!(spent_today(&state, ended), [0, 13, 0]);
}

#[test]
fn budget_verdict_overflow_or_out_of_wire_range_names_the_first_set_limit() {
    use cortexkit_role_budget::MAX_NANOS;

    let state = test_state();
    limits(
        &state,
        json!({"sign_in":{"a":{"month_usd": 7}}, "overall":{"day_usd": 10}}),
    );
    state.reconcile_budget_at(NOW, zone("UTC"));
    let mut params = request("run", 1);
    params["credential_id"] = json!("a");
    for outside in [i128::from(MAX_NANOS), i128::from(MAX_NANOS) + 1, i128::MAX] {
        let mut published = state.0.budget.published.write().unwrap();
        let totals = Arc::make_mut(published.totals.as_mut().unwrap());
        totals.scopes.get_mut(&Scope::Overall).unwrap().day_nanos = outside;
        drop(published);
        let refused = verdict(&state, params.clone(), NOW);
        assert_eq!(refused["decision"], "refuse");
        assert_eq!(refused["limit"]["id"], "a");
        assert_eq!(refused["limit"]["period"], "month");
        state.with_budget_ledger(|ledger, _, _| {
            assert!(ledger.holds.by_increment("run").is_none());
            assert!(ledger.cards().is_empty());
            assert_eq!(ledger.events().len(), 1);
        });
    }
}

/// The deadline for midnight stands still while the computer sleeps, so the budget
/// thread looks at the clock as well each time it wakes.
#[test]
fn budget_verdict_reads_a_day_that_began_during_sleep_at_once() {
    let state = test_state();
    let mut new_day = NewDay::default();
    assert!(!new_day.first_seen(&state, NOW), "no totals yet");
    state.reconcile_budget_at(NOW, zone("UTC"));
    let next_day = state.budget_totals().unwrap().periods.day.resets_at_ms;
    assert!(!new_day.first_seen(&state, next_day - 1));
    assert!(new_day.first_seen(&state, next_day));
    // That pass failed: the usual rhythm repeats it.
    assert!(!new_day.first_seen(&state, next_day + 1_000));
    state.reconcile_budget_at(next_day, zone("UTC"));
    assert!(!new_day.first_seen(&state, next_day + 2_000));
    assert!(new_day.first_seen(&state, next_day + 86_400_000));
}

#[test]
fn budget_unsettled_does_not_replace_an_open_question_or_a_free_request() {
    let state = test_state();
    let q = request("charged", 1);
    assert_eq!(
        waiting_reader(&state, &q, "broca", NOW),
        json!({"decision":"allow"})
    );
    limits(&state, json!({"overall":{"day_usd":5},"at_limit":"card"}));
    let free = request("free", 0);
    hold(&waiting_reader(&state, &free, "broca", NOW));
    state.publish_card_capabilities(Some(cards::Capabilities::default()));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let over = request("over", 6);
    let pending = verdict(&state, over.clone(), NOW);
    assert_eq!(pending["decision"], "pending");
    let tomorrow = state.budget_totals().unwrap().periods.day.resets_at_ms;
    assert_eq!(waiting_reader(&state, &over, "broca", tomorrow), pending);
    state.with_budget_ledger(|ledger, _, _| assert_eq!(ledger.cards().len(), 1));
}

#[test]
fn budget_unsettled_checks_unknown_prices_without_weakening_a_zero_limit() {
    let state = test_state();
    let params = json!({"kind":"model","request_id":"no-quote"});
    limits(&state, json!({"overall":{"day_usd":0}}));
    assert_unsettled(&state, &params, "broca", NOW);
    assert_no_acknowledgement(&state, "no-quote");
    state.reconcile_budget_at(NOW, zone("UTC"));
    let refused = waiting_reader(&state, &params, "broca", NOW + 1_000);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["limit_nanos"], 0);
    assert_eq!(refused["limit"]["spent_nanos"], 0);
}

#[test]
fn budget_unsettled_retries_wake_one_pass_without_delaying_a_real_charge() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":5}}));
    let budget = &state.0.budget;
    let ask = request("first", 1);
    assert_eq!(verdict(&state, ask.clone(), NOW)["decision"], "refuse");
    assert_eq!(budget.wait(Instant::now()), Some(false));
    assert_unsettled(&state, &ask, "broca", NOW);
    assert_eq!(budget.wait(Instant::now()), Some(true));
    // Exercise both sides of the refresh interval without depending on test speed.
    let first = budget.signal.lock().unwrap().last_catch_up.unwrap();
    budget.request_catch_up(first + Duration::from_millis(999));
    assert_eq!(budget.wait(Instant::now()), Some(false));
    ingest(&state, "charged", NOW, "metered_api");
    assert_eq!(budget.wait(Instant::now()), Some(true));
    budget.request_catch_up(first + Duration::from_secs(1));
    assert_eq!(budget.wait(Instant::now()), Some(true));
}

#[test]
fn budget_unsettled_waits_for_current_totals_and_reserves_only_after_the_retry() {
    for kind in ["model", "embedding", "connector", "search", "media"] {
        for cold in [false, true] {
            let state = test_state();
            limits(&state, json!({"overall":{"day_usd":5},"at_limit":"card"}));
            state.publish_card_capabilities(Some(cards::Capabilities::default()));
            let now = if cold {
                NOW
            } else {
                state.reconcile_budget_at(NOW, zone("UTC"));
                state.budget_totals().unwrap().periods.day.resets_at_ms
            };
            let mut params = request("initial", 5);
            params["kind"] = json!(kind);
            let legacy = verdict(&state, params.clone(), now);
            assert_eq!(legacy["decision"], "refuse");
            assert!(legacy["limit"].get("reason").is_none());
            for delay in [0, 1_000, 29_999] {
                assert_unsettled(&state, &params, "broca", now + delay);
                assert_no_acknowledgement(&state, "initial");
            }
            state.reconcile_budget_at(now + 29_999, zone("UTC"));
            let grant = waiting_reader(&state, &params, "broca", now + 29_999);
            hold(&grant);
            assert_eq!(
                waiting_reader(&state, &params, "broca", now + 29_999),
                grant
            );
            assert_eq!(spent_today(&state, now + 29_999), [0, 5, 0]);
            params["request_id"] = json!("extra");
            limits(&state, json!({"overall":{"day_usd":5},"at_limit":"refuse"}));
            let real_limit = waiting_reader(&state, &params, "broca", now + 29_999);
            assert_eq!(real_limit["decision"], "refuse");
            assert_eq!(real_limit["limit"]["spent_nanos"], 5_000_000_000_u64);
        }
    }
}

#[test]
fn budget_verdict_at_rollover_refuses_without_side_effects_until_fresh_totals() {
    let state = test_state();
    limits(
        &state,
        json!({"overall": {"day_usd": 10}, "at_limit":"card"}),
    );
    let event = ingest(&state, "yesterday", NOW, "metered_api");
    price(&state, &event);
    state.reconcile_budget_at(NOW, zone("UTC"));
    let next_day = state.budget_totals().unwrap().periods.day.resets_at_ms;
    assert_eq!(
        next_reconcile_delay(&state, RECONCILE_INTERVAL, next_day - 1),
        Duration::from_millis(1)
    );
    assert_eq!(
        next_reconcile_delay(&state, RECONCILE_INTERVAL, next_day),
        RECONCILE_INTERVAL
    );
    let params = request("run", 7);
    let refused = verdict(&state, params.clone(), next_day);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["resets_at_ms"], next_day + 86_400_000);
    assert_no_acknowledgement(&state, "run");
    state.reconcile_budget_at(next_day, zone("UTC"));
    hold(&verdict(&state, params, next_day));
}

/// The settings change is published before the worker reads the spend of the new
/// day, so a request can arrive while only the old day's totals are there.
#[test]
fn budget_verdict_right_after_a_time_zone_change_does_not_use_the_old_day() {
    let state = test_state();
    let apply = |zone: &str, dollars: u64| {
        let limits = json!({"overall": {"day_usd": dollars}, "time_zone": zone});
        crate::managed_settings::apply(&state, json!({"spend_limits": limits})).unwrap();
    };
    // 23:30 on 1 January in UTC is 00:30 on 2 January in Madrid. NOW is 2 January.
    let call = ingest(&state, "late", NOW - 510 * 60_000, "metered_api");
    price(&state, &call);
    apply("UTC", 5);
    state.reconcile_budget_inner(NOW, None, Upkeep::default());
    let counted = |totals: &BudgetTotals| totals.scopes[&Scope::Overall].day_nanos;
    assert_eq!(counted(&state.budget_totals().unwrap()), 0);

    apply("Europe/Madrid", 5);
    let refused = verdict(&state, request("run", 1), NOW);
    let madrid = BudgetPeriods::at(NOW, zone("Europe/Madrid").zone()).unwrap();
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["resets_at_ms"], madrid.day.resets_at_ms);
    assert_eq!(refused["limit"]["spent_nanos"], 0);
    assert_no_acknowledgement(&state, "run");

    // Paris has the same days as Madrid, so the totals still fit there.
    state.reconcile_budget_inner(NOW, None, Upkeep::default());
    assert_eq!(counted(&state.budget_totals().unwrap()), i128::from(PRICE));
    let refused = verdict(&state, request("run", 1), NOW);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["spent_nanos"], PRICE);
    apply("Europe/Paris", 6);
    hold(&verdict(&state, request("run", 1), NOW));
}

#[test]
fn budget_verdict_places_a_hold_and_stages_a_refusal_while_the_store_is_unavailable() {
    let state = test_state();
    limits(&state, json!({"overall": {"day_usd": 10}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let writer = state.0.writer.lock().unwrap();
    let StateStore::Direct(connection) = &state.0.store else {
        unreachable!()
    };
    let store = connection.lock().unwrap();
    let (done, reply) = std::sync::mpsc::channel();
    let worker_state = state.clone();
    let thread = std::thread::spawn(move || {
        let granted = verdict(&worker_state, request("run", 7), NOW);
        let refused = verdict(&worker_state, request("second-run", 4), NOW);
        let _ = done.send((granted, refused));
    });
    let result = reply.recv_timeout(HANG_GUARD);
    drop(store);
    drop(writer);
    crate::test_support::join_within(thread, "the budget verdict thread");
    let (granted, refused) = result.expect("verdict waited for a store lock");
    let id = hold(&granted);
    assert_eq!(refused["decision"], "refuse");
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.holds.by_increment("run").unwrap().hold_id(), id);
        assert_eq!(
            ledger.events().values().next().unwrap().request_id,
            "second-run"
        );
    });
    assert!(state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_owner_latency_is_bounded_even_when_the_store_cannot_read_or_write() {
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::mpsc;

    for (decision, mode, dollars) in [
        ("allow", "refuse", 1),
        ("refuse", "refuse", 6),
        ("pending", "card", 6),
    ] {
        let state = test_state();
        limits(&state, json!({"overall":{"day_usd":10}, "at_limit":mode}));
        let event = ingest(&state, "seed", NOW, "metered_api");
        price(&state, &event);
        state.reconcile_budget_at(NOW, zone("UTC"));
        state.0.budget.published.write().unwrap().card_capabilities =
            Some(cards::Capabilities::default());
        let StateStore::Direct(connection) = &state.0.store else {
            unreachable!()
        };
        // Poison only the test store lock, so every read fails instead of blocking.
        assert!(catch_unwind(AssertUnwindSafe(|| {
            let _guard = connection.lock().unwrap();
            panic!("simulate a store that cannot read after reconciliation");
        }))
        .is_err());
        assert_eq!(
            state.with_conn(|_| Ok(())).unwrap_err(),
            "store mutex poisoned"
        );

        let writer = state.0.writer.lock().unwrap();
        let (ready, start) = mpsc::sync_channel(0);
        let (sent, reply) = mpsc::channel();
        let worker_state = state.clone();
        let thread = std::thread::spawn(move || {
            ready.send(()).unwrap();
            let answer = verdict(&worker_state, request("latency-request", dollars), NOW);
            let _ = sent.send(answer);
        });
        start.recv_timeout(HANG_GUARD).unwrap();
        let result = reply.recv_timeout(Duration::from_millis(50));
        drop(writer);
        crate::test_support::join_within(thread, "the budget latency verdict");
        let result = result
            .unwrap_or_else(|error| panic!("{decision} did not answer within 50 ms: {error}"));
        assert_eq!(result["decision"], decision);
        state.with_budget_ledger(|ledger, _, _| match decision {
            "allow" => assert_eq!(
                ledger
                    .holds
                    .by_increment("latency-request")
                    .unwrap()
                    .hold_id(),
                hold(&result)
            ),
            "refuse" | "pending" => {
                assert_eq!(result["limit"]["spent_nanos"], PRICE);
                assert_eq!(ledger.events().len(), 1);
                assert_eq!(
                    ledger.events().values().next().unwrap().request_id,
                    "latency-request"
                );
                if decision == "pending" {
                    assert_eq!(ledger.cards().len(), 1);
                    assert!(ledger
                        .cards()
                        .contains_key(result["card_id"].as_str().unwrap()));
                }
            }
            _ => unreachable!(),
        });
    }
}

#[test]
fn budget_verdict_round_trips_the_published_budget_v1_samples() {
    use cortexkit_role_budget::{
        validate_verdict_request, ReleaseReply, ReleaseRequest, SpendLimitReached, Verdict,
    };
    use serde::de::DeserializeOwned;
    use serde::Serialize;

    fn round_trip<T: DeserializeOwned + Serialize>(sample: &str) -> Value {
        let expected = serde_json::from_str::<Value>(sample).unwrap();
        let encoded = serde_json::to_value(serde_json::from_str::<T>(sample).unwrap()).unwrap();
        assert_eq!(encoded, expected);
        expected
    }

    // Samples from cortexkit-role-budget 0.1.0, test-vectors/budget-v1.
    let initial: Value = serde_json::from_str(r#"{"request_id":"example-admission-17","kind":"model","est_cost_nanos":1500000,"agent_id":"example-agent","project_id":"example-project","credential_id":"example-sign-in","decision_id":"example-decision","hold_id":"example-hold"}"#).unwrap();
    let extension: Value = serde_json::from_str(r#"{"request_id":"example-step-18","kind":"model","est_cost_nanos":2000000,"hold_id":"example-hold"}"#).unwrap();
    for sample in [&initial, &extension] {
        assert_eq!(
            serde_json::to_value(validate_verdict_request(sample).unwrap()).unwrap(),
            *sample
        );
    }
    let allow = round_trip::<Verdict>(r#"{"decision":"allow"}"#);
    let granted = round_trip::<Verdict>(
        r#"{"decision":"allow","hold_id":"example-hold","hold_expires_at_ms":1900000120000}"#,
    );
    round_trip::<Verdict>(
        r#"{"decision":"refuse","limit":{"scope":"overall","period":"month","limit_nanos":1000000000,"spent_nanos":1000000000,"resets_at_ms":1900000900000}}"#,
    );
    round_trip::<Verdict>(
        r#"{"decision":"pending","limit":{"scope":"project","id":"example-project","period":"day","limit_nanos":200000000,"spent_nanos":199000000,"resets_at_ms":1900000300000},"card_id":"example-card"}"#,
    );
    let release = round_trip::<ReleaseRequest>(r#"{"hold_id":"example-hold"}"#);
    let released = round_trip::<ReleaseReply>(r#"{"released":true}"#);
    let unknown = round_trip::<ReleaseReply>(r#"{"released":false}"#);
    round_trip::<subc_protocol::ErrorBody>(
        r#"{"code":"malformed","message":"The estimated cost must be an integer number of nanodollars.","detail":{"field":"est_cost_nanos"}}"#,
    );
    round_trip::<subc_protocol::ErrorBody>(
        r#"{"code":"not_permitted","message":"Only reserved module principals can request budget verdicts."}"#,
    );
    let spender_refusal = round_trip::<subc_protocol::ErrorBody>(
        r#"{"code":"spend_limit_reached","message":"The project spending limit was reached.","detail":{"limit":{"scope":"project","id":"example-project","period":"day","limit_nanos":200000000,"spent_nanos":199000000,"resets_at_ms":1900000300000},"card_id":"example-card"}}"#,
    );
    let detail = spender_refusal["detail"].clone();
    assert_eq!(
        serde_json::to_value(serde_json::from_value::<SpendLimitReached>(detail.clone()).unwrap())
            .unwrap(),
        detail
    );

    let state = test_state();
    let now = 1_900_000_120_000 - 30 * 60_000;
    let release_at =
        |params| dispatch_with_clock(&state, OP_BUDGET_RELEASE, params, || now).unwrap();
    assert_eq!(release_at(release.clone()), unknown);
    assert_eq!(verdict(&state, initial.clone(), now), allow);
    limits(&state, json!({"overall": {"day_usd": 1}}));
    state.reconcile_budget_at(now, zone("UTC"));
    assert_eq!(verdict(&state, initial, now), granted);
    assert_eq!(verdict(&state, extension, now), granted);
    assert_eq!(release_at(release), released);
}
