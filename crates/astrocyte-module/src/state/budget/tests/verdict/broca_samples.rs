use super::*;
use crate::ops::OP_LIMITS_STATUS;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

const OPEN: &str = "01-open-hold";
const STEP_ONE: &str = "02-step-one-extension";
const STEP_TWO: &str = "03-step-two-extension";
const RECOVER: &str = "04-recover-hold";
const RETRY: &str = "05-step-two-retry";
const RELEASE: &str = "06-release";
const STEP_ONE_NANOS: u64 = 32_912_000;
const STEP_TWO_NANOS: u64 = 2_160_000;

fn vector_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-vectors/broca-spend-limit-writer-v1")
}

fn read_vector(name: &str) -> Vec<u8> {
    std::fs::read(vector_dir().join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

#[test]
fn broca_budget_request_samples_match_the_published_checksums() {
    let checksums = read_vector("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&checksums)),
        "0b4d7136e910f510430cb435cb5a418b9eab53f41d06d425e86c2ec8f87fe8ab"
    );
    for line in std::str::from_utf8(&checksums).unwrap().lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(read_vector(name))),
            expected,
            "{name}"
        );
    }
}

fn read_sample(name: &str, part: &str) -> Value {
    let filename = format!("{name}.{part}.json");
    serde_json::from_slice(&read_vector(&filename))
        .unwrap_or_else(|error| panic!("{filename}: {error}"))
}

fn send_sample(state: &SharedState, name: &str, hold_id: Option<&str>, now: i64) -> Value {
    let mut body = read_sample(name, "request");
    if let Some(id) = body["params"].get_mut("hold_id") {
        assert_eq!(*id, "example-hold", "{name}.request.json");
        *id = json!(hold_id.unwrap_or_else(|| panic!("{name}: missing minted hold ID")));
    }
    let method = body["method"].as_str().unwrap();
    dispatch_with_clock(state, method, body["params"].clone(), || now)
        .unwrap_or_else(|error| panic!("{name}.request.json: {error:?}"))
}

fn replay(state: &SharedState, name: &str, hold_id: Option<&str>, now: i64) -> Value {
    let reply = send_sample(state, name, hold_id, now);
    let captured = read_sample(name, "reply");
    let expected = captured["result"].as_object().expect("captured result");
    for key in ["decision", "released"] {
        assert_eq!(
            reply.get(key),
            expected.get(key),
            "{name}.reply.json: {key}"
        );
    }
    assert_eq!(
        reply.get("hold_id").is_some(),
        expected.contains_key("hold_id"),
        "{name}.reply.json: hold presence"
    );
    reply
}

fn overall_day(state: &SharedState, now: i64) -> Value {
    let mut status = dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || now).unwrap();
    status["overall"]["day"].take()
}

fn assert_held(state: &SharedState, name: &str, now: i64, nanos: u64) {
    assert_eq!(overall_day(state, now)["held_nanos"], nanos, "{name}");
}

#[test]
fn broca_budget_request_samples_replay_through_dispatch() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":1},"at_limit":"refuse"}));
    state.reconcile_budget_at(NOW, zone("UTC"));

    let opened = replay(&state, OPEN, None, NOW);
    let id = hold(&opened);
    assert_held(&state, OPEN, NOW, 0);

    let one = replay(&state, STEP_ONE, Some(id), NOW + 1);
    assert_eq!(hold(&one), id, "{STEP_ONE}");
    assert_held(&state, STEP_ONE, NOW + 1, STEP_ONE_NANOS);

    let total = STEP_ONE_NANOS + STEP_TWO_NANOS;
    let two = replay(&state, STEP_TWO, Some(id), NOW + 2);
    assert_eq!(hold(&two), id, "{STEP_TWO}");
    assert_held(&state, STEP_TWO, NOW + 2, total);

    let recovered = replay(&state, RECOVER, None, NOW + 3);
    assert_eq!(hold(&recovered), id, "{RECOVER}");
    assert_held(&state, RECOVER, NOW + 3, total);

    assert_eq!(
        read_vector(&format!("{RETRY}.request.json")),
        read_vector(&format!("{STEP_TWO}.request.json")),
        "the retry must send the original second-step bytes"
    );
    let retried = replay(&state, RETRY, Some(id), NOW + 4);
    assert_eq!(retried, two, "{RETRY}: replay the same allow reply");
    assert_held(&state, RETRY, NOW + 4, total);

    let release_at = NOW + 5;
    replay(&state, RELEASE, Some(id), release_at);
    state.with_budget_ledger(|ledger, _, _| {
        assert!(
            ledger.holds.by_hold_id(id).unwrap().is_released(),
            "{RELEASE}"
        );
    });
    // The released reservation still counts during the grace period for late usage.
    assert_held(&state, RELEASE, release_at, total);
    assert_held(&state, RELEASE, release_at + 120_000, 0);
}

#[test]
fn broca_budget_request_samples_allow_zero_estimates_over_the_limit() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":4},"at_limit":"refuse"}));
    let event = ingest(&state, "already-over-limit", NOW, "metered_api");
    price(&state, &event);
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(overall_day(&state, NOW)["priced_nanos"], PRICE);

    let opened = replay(&state, OPEN, None, NOW);
    let id = hold(&opened);
    assert_held(&state, OPEN, NOW, 0);

    let refused = send_sample(&state, STEP_ONE, Some(id), NOW + 1);
    assert_eq!(refused["decision"], "refuse", "{STEP_ONE}");
    assert!(refused.get("hold_id").is_none(), "{STEP_ONE}");
    assert_held(&state, STEP_ONE, NOW + 1, 0);

    let recovered = replay(&state, RECOVER, None, NOW + 2);
    assert_eq!(hold(&recovered), id, "{RECOVER}");
    assert_held(&state, RECOVER, NOW + 2, 0);
}
