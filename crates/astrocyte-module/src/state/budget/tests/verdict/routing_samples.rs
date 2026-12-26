use super::*;
use crate::ops::OP_LIMITS_STATUS;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

const ALLOW: &str = "01-admission-allow";
const REFUSE: &str = "02-admission-refuse";
const PENDING: &str = "03-admission-pending";
const RECHECK: &str = "04-admission-pending-recheck";
const EXTEND: &str = "05-continuation-extend";
const FRESH: &str = "06-continuation-fresh";
const RELEASE: &str = "07-release-moved-login";
const ESTIMATE: u64 = 195_072_000;

/// Routing sends one estimate for a whole task. Unpriced steps use that
/// reservation first, then grow it only by what the steps need beyond it.
#[test]
fn route_budget_run_estimate_covers_the_first_steps_without_adding_them_twice() {
    const SET: &str = "route-budget-run-estimate-v1";
    assert_checksums(
        SET,
        "dbb99c9a6429038c4951017b224d8b020bf4104972ac68ae5ac8e965d095e2bf",
    );
    let body = super::read_sample(SET, "whole-run.request.json");
    let state = test_state();
    set_daily_limit(&state, 0.01, "refuse");
    state.reconcile_budget_at(NOW, zone("UTC"));
    let first = send(&state, SET, &body, NOW);
    let id = hold(&first);
    assert_placement(&state, SET, &body, &first);
    assert_eq!(hold(&send(&state, SET, &body, NOW + 1)), id);
    assert_held(&state, SET, NOW + 1, 3_000_000);

    for (n, estimate, held) in [(1, 2_000_000, 3_000_000), (2, 6_000_000, 8_000_000)] {
        let mut step = extension(&format!("sample-whole-run:step-{n}"), 0, id);
        step["est_cost_nanos"] = json!(estimate);
        step["credential_id"] = body["params"]["credential_id"].clone();
        assert_eq!(hold(&verdict(&state, step, NOW + 1 + n)), id);
        assert_held(&state, SET, NOW + 1 + n, held);
    }
    let refused = verdict(&state, request("other-task", 1), NOW + 4);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["spent_nanos"], 8_000_000);
    assert!(refused["limit"].get("held_nanos").is_none());
    crate::state::budget::assert_reserved(&state, &request("other-task", 1), NOW + 4, 8_000_000);
}

fn vector_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-vectors/route-budget-requests-v1")
}

#[test]
fn route_budget_request_samples_match_the_published_checksums() {
    let dir = vector_dir();
    let checksums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(checksums.as_bytes())),
        "43af677215c7a1fd9751dfa2dc67525f84e548d29bce8980c1fe174c1e5f4da7"
    );
    for line in checksums.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(dir.join(name)).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
    }
}

fn read_sample(name: &str, part: &str) -> Value {
    let path = vector_dir().join(format!("{name}.{part}.json"));
    let bytes = std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn reply_shape(name: &str, mut reply: Value) -> Value {
    // In the captured shape, discard owner-specific values, keeping scope and period.
    for path in ["/hold_id", "/card_id"] {
        if let Some(value) = reply.pointer_mut(path) {
            assert!(
                value.as_str().is_some_and(|id| !id.is_empty()),
                "{name}: {path} must be a nonempty string, got {value}"
            );
            *value = json!("id");
        }
    }
    for path in [
        "/hold_expires_at_ms",
        "/limit/limit_nanos",
        "/limit/spent_nanos",
        "/limit/resets_at_ms",
    ] {
        if let Some(value) = reply.pointer_mut(path) {
            assert!(
                value.is_u64(),
                "{name}: {path} must be an integer, got {value}"
            );
            *value = json!(0);
        }
    }
    reply
}

fn send(state: &SharedState, name: &str, body: &Value, now: i64) -> Value {
    let method = body["method"].as_str().unwrap();
    dispatch_with_clock(state, method, body["params"].clone(), || now)
        .unwrap_or_else(|error| panic!("{name}: {error:?}"))
}

fn replay(state: &SharedState, name: &str, body: &Value, now: i64) -> Value {
    let reply = send(state, name, body, now);
    assert_eq!(
        reply_shape(name, reply.clone()),
        reply_shape(name, read_sample(name, "reply")),
        "{name}"
    );
    reply
}

fn set_daily_limit(state: &SharedState, day_usd: f64, mode: &str) {
    limits(
        state,
        json!({"overall":{"day_usd":day_usd},"at_limit":mode}),
    );
    if mode == "card" {
        state.0.budget.published.write().unwrap().card_capabilities =
            Some(cards::Capabilities::default());
    }
}

fn request_id(body: &Value) -> &str {
    body["params"]["request_id"].as_str().unwrap()
}

fn seed_hold(state: &SharedState, placement: &str, now: i64) -> Value {
    let mut body = read_sample(ALLOW, "request");
    body["params"]["request_id"] = json!(placement);
    send(state, placement, &body, now)
}

fn request_for_hold(name: &str, sample_id: &str, hold_id: &str) -> Value {
    let mut body = read_sample(name, "request");
    assert_eq!(body["params"]["hold_id"], sample_id, "{name}");
    body["params"]["hold_id"] = json!(hold_id);
    body
}

fn assert_held(state: &SharedState, name: &str, now: i64, nanos: u64) {
    let status = dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || now).unwrap();
    assert_eq!(status["overall"]["day"]["held_nanos"], nanos, "{name}");
}

fn assert_placement(state: &SharedState, name: &str, body: &Value, reply: &Value) {
    let admission = request_id(body);
    state.with_budget_ledger(|ledger, _, _| {
        let placed = ledger
            .holds
            .by_request(admission)
            .unwrap_or_else(|| panic!("{name}: missing hold for {admission}"));
        assert_eq!(placed.hold_id(), hold(reply), "{name}");
    });
}

fn assert_no_grant(state: &SharedState, name: &str, body: &Value) {
    state.with_budget_ledger(|ledger, _, _| {
        assert!(
            ledger.holds.by_increment(request_id(body)).is_none(),
            "{name}: unexpected reservation"
        );
    });
}

fn assert_pending_card(state: &SharedState, name: &str, body: &Value, reply: &Value, count: usize) {
    let id = reply["card_id"].as_str().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        let card = &ledger.cards()[id];
        assert_eq!(card.state, "pending", "{name}");
        assert_eq!(card.request_id, request_id(body), "{name}");
        assert_eq!(card.hold_request_id, request_id(body), "{name}");
        assert!(card.hold_id.is_none(), "{name}");
        assert_eq!(ledger.cards().len(), count, "{name}");
    });
}

#[tokio::test]
async fn route_budget_request_samples_replay_through_dispatch() {
    let state = test_state();
    set_daily_limit(&state, 1.0, "refuse");
    state.reconcile_budget_at(NOW, zone("UTC"));

    let allow = read_sample(ALLOW, "request");
    let granted = replay(&state, ALLOW, &allow, NOW);
    assert_placement(&state, ALLOW, &allow, &granted);
    assert_held(&state, ALLOW, NOW, ESTIMATE);

    // The first hold leaves less headroom than another admission needs.
    set_daily_limit(&state, 0.30, "refuse");
    let refuse = read_sample(REFUSE, "request");
    replay(&state, REFUSE, &refuse, NOW + 1);
    assert_no_grant(&state, REFUSE, &refuse);
    assert_held(&state, REFUSE, NOW + 1, ESTIMATE);

    set_daily_limit(&state, 0.30, "card");
    let pending = read_sample(PENDING, "request");
    let asked = replay(&state, PENDING, &pending, NOW + 2);
    assert_pending_card(&state, PENDING, &pending, &asked, 1);
    assert_no_grant(&state, PENDING, &pending);
    assert_held(&state, PENDING, NOW + 2, ESTIMATE);

    cards::tests::approve_once(&state, asked["card_id"].as_str().unwrap(), NOW + 3).await;
    let recheck = read_sample(RECHECK, "request");
    assert_eq!(recheck, pending, "{RECHECK}");
    let approved = replay(&state, RECHECK, &recheck, NOW + 4);
    assert_placement(&state, RECHECK, &recheck, &approved);
    assert_eq!(
        state.with_budget_ledger(|ledger, _, _| ledger.cards().len()),
        1,
        "{RECHECK}"
    );
    assert_held(&state, RECHECK, NOW + 4, 2 * ESTIMATE);

    // Routing already had a hold for this run before the captured extension.
    set_daily_limit(&state, 0.70, "refuse");
    let seed = seed_hold(&state, "sample-run-extend", NOW + 5);
    let extend_id = hold(&seed);
    let extend = request_for_hold(EXTEND, "sample-hold-extend", extend_id);
    let before = state
        .with_budget_ledger(|ledger, _, _| ledger.holds.by_hold_id(extend_id).unwrap().clone());
    replay(&state, EXTEND, &extend, NOW + 6);
    assert_no_grant(&state, EXTEND, &extend);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(
            ledger.holds.by_hold_id(extend_id),
            Some(&before),
            "{EXTEND}"
        );
    });
    assert_held(&state, EXTEND, NOW + 6, 3 * ESTIMATE);

    set_daily_limit(&state, 0.70, "card");
    let fresh = read_sample(FRESH, "request");
    let asked = replay(&state, FRESH, &fresh, NOW + 7);
    assert_pending_card(&state, FRESH, &fresh, &asked, 2);
    assert_no_grant(&state, FRESH, &fresh);
    assert_held(&state, FRESH, NOW + 7, 3 * ESTIMATE);

    // Routing releases the first hold after choosing a different paid login.
    set_daily_limit(&state, 1.0, "card");
    let seed = seed_hold(&state, "sample-admission-moved", NOW + 8);
    let moved_id = hold(&seed);
    let release = request_for_hold(RELEASE, "sample-hold-moved", moved_id);
    let release_at = NOW + 9;
    replay(&state, RELEASE, &release, release_at);
    state.with_budget_ledger(|ledger, _, _| {
        assert!(
            ledger.holds.by_hold_id(moved_id).unwrap().is_released(),
            "{RELEASE}"
        );
        assert!(
            !ledger.holds.by_hold_id(extend_id).unwrap().is_released(),
            "{RELEASE}"
        );
    });
    assert_held(&state, RELEASE, release_at, 4 * ESTIMATE);
    assert_held(&state, RELEASE, release_at + 120_000, 3 * ESTIMATE);
}

#[test]
fn route_budget_request_recheck_before_approval_keeps_the_same_card() {
    let state = test_state();
    set_daily_limit(&state, 0.10, "card");
    state.reconcile_budget_at(NOW, zone("UTC"));

    let pending = replay(&state, PENDING, &read_sample(PENDING, "request"), NOW);
    let recheck = read_sample(RECHECK, "request");
    let repeated = send(&state, RECHECK, &recheck, NOW + 1);
    assert_eq!(repeated, pending, "{RECHECK}");
    assert_pending_card(&state, RECHECK, &recheck, &repeated, 1);
    assert_no_grant(&state, RECHECK, &recheck);
    assert_held(&state, RECHECK, NOW + 1, 0);
}

#[test]
fn route_budget_request_extension_with_headroom_grows_the_same_hold() {
    let state = test_state();
    set_daily_limit(&state, 1.0, "refuse");
    state.reconcile_budget_at(NOW, zone("UTC"));

    let admission = "sample-run-extend";
    let seed = seed_hold(&state, admission, NOW);
    let id = hold(&seed);
    let extend = request_for_hold(EXTEND, "sample-hold-extend", id);
    let extended = send(&state, EXTEND, &extend, NOW + 1);
    assert_eq!(hold(&extended), id, "{EXTEND}");
    state.with_budget_ledger(|ledger, _, _| {
        let held = ledger.holds.by_increment(request_id(&extend)).unwrap();
        assert_eq!(held.hold_id(), id, "{EXTEND}");
        assert_eq!(held.request_id(), admission, "{EXTEND}");
    });
    assert_held(&state, EXTEND, NOW + 1, 2 * ESTIMATE);
}

#[tokio::test]
async fn route_budget_request_approved_fresh_continuation_reserves_under_admission() {
    let state = test_state();
    set_daily_limit(&state, 0.10, "card");
    state.reconcile_budget_at(NOW, zone("UTC"));

    let fresh = read_sample(FRESH, "request");
    let asked = replay(&state, FRESH, &fresh, NOW);
    cards::tests::approve_once(&state, asked["card_id"].as_str().unwrap(), NOW + 1).await;
    let granted = send(&state, FRESH, &fresh, NOW + 2);
    assert_placement(&state, FRESH, &fresh, &granted);
    assert_held(&state, FRESH, NOW + 2, ESTIMATE);
}
