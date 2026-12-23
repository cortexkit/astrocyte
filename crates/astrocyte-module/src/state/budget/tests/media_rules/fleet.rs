use super::*;
use subc_protocol::MachineId;

pub(super) const OWN: &str = "00000000000000000000000000000001";
pub(super) const PEER: &str = "00000000000000000000000000000002";
pub(super) const OTHER: &str = "00000000000000000000000000000003";

pub(super) fn computer(id: &str) -> SharedState {
    let state = prepared();
    state.identify_budget_computer(Some(MachineId::parse(id).unwrap()));
    state
}

pub(super) fn receive(state: &SharedState, record: &Value, now: i64) {
    let id = MachineId::parse(record["computer"].as_str().unwrap()).unwrap();
    assert!(state
        .receive_fleet_totals(&id, &serde_json::to_vec(record).unwrap(), now)
        .unwrap());
}

/// Removes `differs` from each computer of a status. The replies pinned in
/// `test-vectors/budget-media-*` and up to `budget-fleet-v1.3` are older than
/// that member.
pub(super) fn take_differs(status: &mut Value) -> Vec<Option<Value>> {
    let computers = status["computers"].as_array_mut().unwrap().iter_mut();
    computers
        .map(|computer| computer.as_object_mut().unwrap().remove("differs"))
        .collect()
}

pub(in crate::state::budget::tests) fn shared_zone_samples() -> (Value, Value, Vec<u8>) {
    let make = |id, zone, name: &str, spend| {
        let state = computer(id);
        settings(
            &state,
            json!({"time_zone":zone, "overall":{"day_usd":20}, "media":[
                rule("video-day", json!({"overall":true}), "video", json!({"period":"day","limit":10}))
            ]}),
        );
        state.reconcile_budget_inner(NOW, None, false);
        let reply = verdict(&state, request(id, "alfonso", spend * DOLLAR), NOW);
        assert_eq!(reply["decision"], "allow");
        assert!(reply["hold_id"].is_string());
        let record = state
            .fleet_totals_record(NOW, Some(name.into()))
            .unwrap()
            .unwrap();
        (state, record)
    };
    let (own, own_record) = make(OWN, "Europe/Madrid", "Studio Desk", 2);
    let (_, peer) = make(PEER, "Europe/Madrid", "Workshop Desk", 3);
    let (_, other) = make(OTHER, "America/New_York", "New York Desk", 8);
    own.reset_budget_watch_clock_for_test();
    own.note_fleet_totals_published(NOW, NOW, Some("Studio Desk".into()));
    receive(&own, &serde_json::from_slice(&peer).unwrap(), NOW);
    own.note_fleet_totals_read(NOW);
    let mut shared = status(&own, NOW);
    receive(&own, &serde_json::from_slice(&other).unwrap(), NOW + 1);
    let mut mismatch = status(&own, NOW + 1);
    let computers = mismatch["computers"].as_array().unwrap();
    assert_eq!(computers.len(), 3);
    assert_eq!(computers[2]["time_zone"], "America/New_York");
    assert_eq!(computers[2]["limits_match"], false);
    assert_eq!(mismatch["media"][0]["spent_nanos"], 5 * DOLLAR);
    let media = &mismatch["media"][0]["by_computer"];
    assert_eq!(media[OWN]["held_nanos"], 2 * DOLLAR);
    assert_eq!(media[PEER]["held_nanos"], 3 * DOLLAR);
    assert!(media.get(OTHER).is_none());
    assert!(mismatch["overall"]["day"]["by_computer"]
        .get(OTHER)
        .is_none());
    let zones = json!([{"what":"time_zone", "here":"Europe/Madrid", "there":"America/New_York"}]);
    assert_eq!(take_differs(&mut shared), [None, Some(json!([]))]);
    assert_eq!(
        take_differs(&mut mismatch),
        [None, Some(json!([])), Some(zones)]
    );
    let own_record = super::super::verdict::fleet::vectors::without_settings(own_record);
    (shared, mismatch, own_record)
}

#[test]
fn media_fleet_counts_exact_rule_and_window_matches_in_status_check_and_cards() {
    let own = computer(OWN);
    let peer = computer(PEER);
    let configure = |state, amount, since| {
        settings(
            state,
            json!({"when_unreachable":"stop", "media":[
                rule("video", json!({"overall":true}), "video", once(amount, since))
            ]}),
        );
    };
    for (state, id, spend) in [(&own, "own", 2), (&peer, "peer", 3)] {
        configure(state, 6, NOW);
        let reply = verdict(state, request(id, "alfonso", spend * DOLLAR), NOW);
        assert_eq!(reply["decision"], "allow");
        assert!(reply["hold_id"].is_string());
    }
    let peer_record: Value =
        serde_json::from_slice(&peer.fleet_totals_record(NOW, None).unwrap().unwrap()).unwrap();
    assert_eq!(peer_record["media"][0]["held_nanos"], 3 * DOLLAR);
    assert_eq!(peer_record["media"][0]["window_start_ms"], NOW);

    for (offset, field, wrong) in [
        (1, "rule_id", json!("other")),
        (2, "rule_digest", json!("0".repeat(64))),
        (3, "window_start_ms", json!(NOW - 1)),
    ] {
        let mut bad = peer_record.clone();
        bad["media"][0][field] = wrong;
        receive(&own, &bad, NOW + offset);
        let media = &status(&own, NOW + offset)["media"][0];
        assert_eq!(media["spent_nanos"], 2 * DOLLAR, "{field}");
        assert!(media["by_computer"].get(PEER).is_none(), "{field}");
    }
    let now = NOW + 4;
    receive(&own, &peer_record, now);
    configure(&own, 7, NOW);
    let state = status(&own, now);
    assert!(state["synced_at_ms"].is_null());
    let media = &state["media"][0];
    assert_eq!(media["spent_nanos"], 5 * DOLLAR);
    assert_eq!(media["held_nanos"], 5 * DOLLAR);
    assert_eq!(
        media["by_computer"][OWN],
        json!({"priced_nanos":0,"held_nanos":2*DOLLAR,"estimated_nanos":0})
    );
    assert_eq!(
        media["by_computer"][PEER],
        json!({"priced_nanos":0,"held_nanos":3*DOLLAR,"estimated_nanos":0})
    );
    let media = &check(&own, None, now)["media"]["video"]["limits"][0];
    assert_eq!(media["remaining_nanos"], 2 * DOLLAR);
    assert!(media.get("by_computer").is_none());

    let ask = verdict(&own, request("over-fleet", "alfonso", 3 * DOLLAR), now);
    assert_eq!(ask["decision"], "ask");
    let filing = own.with_budget_ledger(|ledger, _, _| {
        cards::filing(&ledger.cards()[ask["card_id"].as_str().unwrap()]).unwrap()
    });
    assert_eq!(filing["scope"]["media"]["reason"], "allowance");
    assert_eq!(
        filing["scope"]["media"]["allowances"][0]["remaining_nanos"],
        2 * DOLLAR
    );

    configure(&own, 7, NOW + 1);
    let media = &status(&own, now)["media"][0];
    assert_eq!(media["spent_nanos"], 0);
    assert!(media["by_computer"].get(PEER).is_none());
}
