//! What `spend.limits.status` says about another computer's settings, from
//! the records that real Spending Trackers publish.

use super::*;

pub(super) fn computer(id: &str, limits: Value) -> SharedState {
    let state = test_state();
    state.identify_budget_computer(Some(MachineId::parse(id).unwrap()));
    crate::managed_settings::apply(&state, json!({"spend_limits": limits})).unwrap();
    state.reconcile_budget_inner(NOW, None, Upkeep::default());
    state.reset_budget_watch_clock_for_test();
    state
}

fn published(state: &SharedState, name: &str) -> Vec<u8> {
    state
        .fleet_totals_record(NOW, Some(name.into()))
        .unwrap()
        .unwrap()
}

/// This computer's status after it has read `peer`.
fn status_with(here: Value, peer: &Value) -> Value {
    let state = computer(OWN, here);
    state.note_fleet_totals_published(NOW, NOW, Some("Studio Desk".into()));
    assert!(receive(&state, peer, NOW).unwrap());
    state.note_fleet_totals_read(NOW);
    let read = status(&state, NOW);
    assert!(read["computers"][0].get("differs").is_none());
    read
}

pub(super) fn peer_record(there: Value) -> Value {
    serde_json::from_slice(&published(&computer(PEER, there), "Workshop Desk")).unwrap()
}

fn assert_differs(reply: &Value, expected: &Value) {
    let peer = &reply["computers"][1];
    assert_eq!(peer["differs"], *expected);
    assert_eq!(peer["limits_match"], json!(expected == &json!([])));
}

pub(super) fn limited(rest: Value) -> Value {
    let mut limits = json!({"overall":{"day_usd":1000}, "time_zone":"Europe/Madrid"});
    limits
        .as_object_mut()
        .unwrap()
        .extend(rest.as_object().unwrap().clone());
    limits
}

fn scenarios() -> Vec<(&'static str, Vec<u8>)> {
    let mut files = Vec::new();
    for (file, here, there, expected) in [
        ("status-same.reply.json", json!({}), json!({}), json!([])),
        (
            "status-amounts-differ.reply.json",
            json!({}),
            json!({"overall":{"day_usd":500}}),
            json!([{"what":"limits"}]),
        ),
        (
            "status-at-limit-differs.reply.json",
            json!({"at_limit":"card"}),
            json!({}),
            json!([{"what":"at_limit", "here":"card", "there":"refuse"}]),
        ),
        (
            "status-when-unreachable-differs.reply.json",
            json!({}),
            json!({"when_unreachable":"stop"}),
            json!([{"what":"when_unreachable", "here":"keep_going", "there":"stop"}]),
        ),
        (
            "status-time-zone-differs.reply.json",
            json!({}),
            json!({"time_zone":"Europe/London"}),
            json!([{"what":"time_zone", "here":"Europe/Madrid", "there":"Europe/London"}]),
        ),
        (
            "status-several-differ.reply.json",
            json!({}),
            json!({"overall":{"day_usd":500}, "at_limit":"card", "when_unreachable":"stop",
                "time_zone":"Europe/London"}),
            json!([
                {"what":"limits"},
                {"what":"at_limit", "here":"refuse", "there":"card"},
                {"what":"when_unreachable", "here":"keep_going", "there":"stop"},
                {"what":"time_zone", "here":"Europe/Madrid", "there":"Europe/London"},
            ]),
        ),
    ] {
        let reply = status_with(limited(here), &peer_record(limited(there)));
        assert_differs(&reply, &expected);
        files.push((file, vectors::reply_bytes(reply)));
    }

    let mut newer = peer_record(limited(json!({})));
    newer["settings"]["at_limit"] = json!("some_later_choice");
    newer["limits_fingerprint"] = json!("b".repeat(64));
    let reply = status_with(limited(json!({})), &newer);
    assert_differs(
        &reply,
        &json!([{"what":"at_limit", "here":"refuse", "there":"some_later_choice"}]),
    );
    files.push((
        "status-unknown-choice.reply.json",
        vectors::reply_bytes(reply),
    ));

    let mut older = peer_record(limited(json!({"at_limit":"card"})));
    older.as_object_mut().unwrap().remove("settings").unwrap();
    let reply = status_with(limited(json!({})), &older);
    assert!(reply["computers"][1].get("differs").is_none());
    assert_eq!(reply["computers"][1]["limits_match"], false);
    files.push((
        "status-older-tracker.reply.json",
        vectors::reply_bytes(reply),
    ));

    let own = computer(OWN, limited(json!({"at_limit":"card"})));
    files.push(("totals-record.json", published(&own, "Studio Desk")));
    files
}

/// Without a limit on both computers, what happens at one makes no difference.
#[test]
fn budget_fleet_choices_differ_only_between_two_limited_computers() {
    let zone = json!({"time_zone":"Europe/Madrid"});
    let asks = json!({"time_zone":"Europe/Madrid", "at_limit":"card", "when_unreachable":"stop"});
    let reply = status_with(zone.clone(), &peer_record(asks.clone()));
    assert_differs(&reply, &json!([]));
    let limits = json!([{"what":"limits"}]);
    let reply = status_with(limited(json!({})), &peer_record(asks.clone()));
    assert_differs(&reply, &limits);
    let reply = status_with(limited(asks), &peer_record(zone));
    assert_differs(&reply, &limits);
}

/// Every setting that changes the fingerprint has a name in `differs`, or the
/// apps could only say that something is different.
#[test]
fn budget_fleet_differs_names_every_limit() {
    for there in [
        json!({"overall":{"day_usd":1000, "month_usd":5000}}),
        json!({"alfonso_default":{"day_usd":5}}),
        json!({"alfonso":{"example-agent":{"day_usd":5}}}),
        json!({"project":{"example-project":{"month_usd":5}}}),
        json!({"sign_in":{"apikey:example":{"day_usd":5}}}),
    ] {
        let reply = status_with(limited(json!({})), &peer_record(limited(there)));
        assert_differs(&reply, &json!([{"what":"limits"}]));
    }
}

#[test]
fn budget_fleet_differs_vectors_match_real_dispatch_and_sha256sums() {
    let live: BTreeMap<_, _> = scenarios().into_iter().collect();
    let dir = sample_dir("budget-fleet-v1.4");
    if let Some(output) = std::env::var_os("ASTROCYTE_WRITE_FLEET_VECTORS") {
        vectors::write_exact_set(&dir, Path::new(&output), &live);
    } else {
        vectors::check_exact_set(&dir, &live);
    }
}
