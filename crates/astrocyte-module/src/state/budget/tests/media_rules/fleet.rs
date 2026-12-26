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

/// The scenario of [`zone_samples`] as it is pinned up to `budget-fleet-v1.3` and
/// `budget-media-v1.7`, from Trackers of that time.
pub(in crate::state::budget::tests) fn shared_zone_samples() -> (Value, Value, Vec<u8>) {
    use super::super::verdict::fleet::vectors::{without_settings, without_unlimited_scopes};

    let (mut shared, mut mismatch, own_record) = zone_samples(without_unlimited_scopes);
    let zones = json!([{"what":"time_zone", "here":"Europe/Madrid", "there":"America/New_York"}]);
    assert_eq!(take_differs(&mut shared), [None, Some(json!([]))]);
    assert_eq!(
        take_differs(&mut mismatch),
        [None, Some(json!([])), Some(zones)]
    );
    (shared, mismatch, without_settings(own_record))
}

/// Two computers in one time zone and a third in another: the status with two of
/// them, the status with all three, and the first one's record. `sent` turns the
/// record that a computer makes into the one that the others read.
pub(in crate::state::budget::tests) fn zone_samples(
    sent: fn(Vec<u8>) -> Vec<u8>,
) -> (Value, Value, Vec<u8>) {
    let make = |id, zone, name: &str, spend| {
        let state = computer(id);
        settings(
            &state,
            json!({"time_zone":zone, "overall":{"day_usd":20}, "media":[
                rule("video-day", json!({"overall":true}), "video", json!({"period":"day","limit":10}))
            ]}),
        );
        state.reconcile_budget_inner(NOW, None, Upkeep::default());
        let reply = verdict(&state, request(id, "alfonso", spend * DOLLAR), NOW);
        assert_eq!(reply["decision"], "allow");
        assert!(reply["hold_id"].is_string());
        let record = state
            .fleet_totals_record(NOW, Some(name.into()))
            .unwrap()
            .unwrap();
        (state, sent(record))
    };
    let (own, own_record) = make(OWN, "Europe/Madrid", "Studio Desk", 2);
    let (_, peer) = make(PEER, "Europe/Madrid", "Workshop Desk", 3);
    let (_, other) = make(OTHER, "America/New_York", "New York Desk", 8);
    own.reset_budget_watch_clock_for_test();
    own.note_fleet_totals_published(NOW, NOW, Some("Studio Desk".into()));
    receive(&own, &serde_json::from_slice(&peer).unwrap(), NOW);
    own.note_fleet_totals_read(NOW);
    let shared = status(&own, NOW);
    receive(&own, &serde_json::from_slice(&other).unwrap(), NOW + 1);
    let mismatch = status(&own, NOW + 1);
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

const JANUARY_FIRST: i64 = 1_767_225_600_000;
const FEBRUARY_TENTH: i64 = JANUARY_FIRST + 40 * 24 * 60 * 60_000;

fn media_record_at_month_boundary(mode: &Value) -> Value {
    let peer = test_state();
    configure_retention(&peer, mode);
    peer.identify_budget_computer_at(Some(PEER.parse().unwrap()), JANUARY_FIRST);
    peer.reconcile_budget_at(JANUARY_FIRST, zone("UTC"));
    let hold = verdict(
        &peer,
        request("peer-media", "alfonso", 4 * DOLLAR),
        JANUARY_FIRST,
    );
    assert_eq!(hold["decision"], "allow");
    let mut record: Value = serde_json::from_slice(
        &peer
            .fleet_totals_record(JANUARY_FIRST, None)
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    for window in [
        &record["day_start_ms"],
        &record["month_start_ms"],
        &record["media"][0]["window_start_ms"],
    ] {
        assert_eq!(*window, JANUARY_FIRST);
    }
    assert_eq!(record["media"][0]["held_nanos"], 4 * DOLLAR);
    // The video was made and priced. A reservation alone would have ended long before
    // these tests read the record again.
    record["media"][0]["held_nanos"] = json!(0);
    record["media"][0]["priced_nanos"] = json!(4 * DOLLAR);
    record
}

/// A one-off allowance would otherwise count what a sleeping computer had reserved
/// for good.
#[test]
fn media_fleet_reservations_of_a_sleeping_computer_end_after_thirty_minutes() {
    let own = computer(OWN);
    let peer = computer(PEER);
    for state in [&own, &peer] {
        settings(
            state,
            json!({"media":[rule("video", json!({"overall":true}), "video", once(6, NOW))]}),
        );
    }
    let held = verdict(&peer, request("peer", "alfonso", 3 * DOLLAR), NOW);
    assert_eq!(held["decision"], "allow");
    let mut record: Value =
        serde_json::from_slice(&peer.fleet_totals_record(NOW, None).unwrap().unwrap()).unwrap();
    record["media"][0]["priced_nanos"] = json!(DOLLAR);
    record["media"][0]["estimated_nanos"] = json!(DOLLAR);
    receive(&own, &record, NOW);
    for (id, now, held, decision) in [
        ("before", NOW + 30 * 60_000 - 1, 3, "ask"),
        ("after", NOW + 30 * 60_000, 0, "allow"),
    ] {
        let media = &status(&own, now)["media"][0];
        assert_eq!(media["held_nanos"], held * DOLLAR);
        assert_eq!(media["spent_nanos"], (held + 2) * DOLLAR);
        assert_eq!(
            media["by_computer"][PEER],
            json!({"priced_nanos":DOLLAR,"held_nanos":held*DOLLAR,"estimated_nanos":DOLLAR})
        );
        let reply = verdict(&own, request(id, "alfonso", 4 * DOLLAR), now);
        assert_eq!(reply["decision"], decision, "{reply}");
    }
}

fn configure_retention(state: &SharedState, mode: &Value) {
    settings(
        state,
        json!({"time_zone":"UTC", "media":[
            rule("video", json!({"overall":true}), "video", mode.clone())
        ]}),
    );
}

#[test]
fn media_fleet_restart_keeps_one_off_from_an_ended_month_at_a_calendar_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let own = crate::state::leased_test_state(&dir);
    let mode = once(4, JANUARY_FIRST);
    configure_retention(&own, &mode);
    own.identify_budget_computer_at(Some(OWN.parse().unwrap()), JANUARY_FIRST);
    receive(&own, &media_record_at_month_boundary(&mode), JANUARY_FIRST);
    own.save_fleet_totals(JANUARY_FIRST).unwrap();
    own.save_fleet_totals(FEBRUARY_TENTH).unwrap();
    drop(own);

    let own = crate::state::leased_test_state(&dir);
    own.identify_budget_computer_at(Some(OWN.parse().unwrap()), FEBRUARY_TENTH);
    own.reconcile_budget_at(FEBRUARY_TENTH, zone("UTC"));
    let totals = status(&own, FEBRUARY_TENTH);
    assert_eq!(
        totals["media"][0]["by_computer"][PEER]["priced_nanos"],
        4 * DOLLAR
    );
    assert_eq!(totals["media"][0]["spent_nanos"], 4 * DOLLAR);
    let refusal = dispatch_with_clock(
        &own,
        OP_VERDICT,
        request("over-retained-media-limit", "alfonso", DOLLAR),
        || FEBRUARY_TENTH,
    )
    .unwrap_err();
    assert_eq!(refusal.0, "unavailable");
    assert_eq!(refusal.1, "Media spending approval is unavailable.");
}

#[test]
fn media_fleet_restart_skips_and_deletes_ended_calendar_media() {
    let dir = tempfile::tempdir().unwrap();
    let own = crate::state::leased_test_state(&dir);
    let mode = json!({"limit":4,"period":"month"});
    // Same ID and start as our one-off rule, but the peer's calendar rule has
    // a different digest and does not keep its old record alive.
    configure_retention(&own, &once(4, JANUARY_FIRST));
    own.identify_budget_computer_at(Some(OWN.parse().unwrap()), JANUARY_FIRST);
    receive(&own, &media_record_at_month_boundary(&mode), JANUARY_FIRST);
    own.save_fleet_totals(JANUARY_FIRST).unwrap();
    drop(own);

    let own = crate::state::leased_test_state(&dir);
    own.identify_budget_computer_at(Some(OWN.parse().unwrap()), FEBRUARY_TENTH);
    own.reconcile_budget_at(FEBRUARY_TENTH, zone("UTC"));
    let totals = status(&own, FEBRUARY_TENTH);
    assert_eq!(totals["computers"].as_array().unwrap().len(), 1);
    assert_eq!(totals["media"][0]["spent_nanos"], 0);
    own.save_fleet_totals(FEBRUARY_TENTH).unwrap();
    let rows = own
        .with_conn(|conn| {
            astrocyte_core::budget_fleet::load_records(conn).map_err(|error| error.to_string())
        })
        .unwrap();
    assert!(rows.is_empty());
}
