//! Records of other computers that this version can't read, for example because the
//! other computer has a newer one. What such a computer spent is unknown.

use super::*;
use crate::state::leased_test_state;

const DAY: i64 = 24 * 60 * 60_000;

/// Deliver bytes under `id` that aren't a readable record of that computer.
fn receive_unreadable(state: &SharedState, id: &str, bytes: &[u8], now: i64) {
    let id = MachineId::parse(id).unwrap();
    assert!(state.receive_fleet_totals(&id, bytes, now).is_err());
}

fn newer(mut record: Value) -> Vec<u8> {
    record["v"] = json!(2);
    serde_json::to_vec(&record).unwrap()
}

/// The two sides of a sync that succeeded at `now`.
fn exchange(state: &SharedState, now: i64) {
    state.note_fleet_totals_published(now, now, None);
    state.note_fleet_totals_read(now);
}

fn listed(state: &SharedState, id: &str, now: i64) -> Option<Value> {
    let status = status(state, now);
    let mut computers = status["computers"].as_array().unwrap().iter();
    computers.find(|entry| entry["computer"] == id).cloned()
}

#[test]
fn budget_fleet_unreadable_record_of_another_computer_is_not_a_sync() {
    let good = retained::peer_record(PEER, NOW, 2);
    let mut unknown_zone = good.clone();
    unknown_zone["time_zone"] = json!("Europe/A_New_Zone");
    let of_another = retained::peer_record(OTHER, NOW, 2);
    for unreadable in [
        newer(good.clone()),
        serde_json::to_vec(&unknown_zone).unwrap(),
        serde_json::to_vec(&of_another).unwrap(),
        b"{".to_vec(),
        vec![0xff],
    ] {
        let state = tracked_state();
        state
            .ordered_write(|tx| {
                tx.execute("DELETE FROM source_runtime", [])
                    .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        let mode = |mode: &str| {
            limits(
                &state,
                json!({"overall":{"month_usd":10}, "when_unreachable":mode}),
            );
        };
        mode("stop");
        exchange(&state, NOW);
        assert!(receive(&state, &good, NOW).unwrap());
        hold(&verdict(&state, request("read", 1), NOW));
        assert_eq!(listed(&state, PEER, NOW).unwrap()["stale"], false);

        receive_unreadable(&state, PEER, &unreadable, NOW);
        let refused = verdict(&state, request("unreadable", 1), NOW);
        assert_eq!(refused["decision"], "refuse");
        assert_eq!(refused["limit"]["reason"], "totals_unsynced");
        // What was read before still counts.
        assert_eq!(refused["limit"]["spent_nanos"], 3 * DOLLAR);
        let entry = listed(&state, PEER, NOW).unwrap();
        assert_eq!(entry["stale"], true);
        assert_eq!(entry["written_at_ms"], NOW);
        assert_eq!(entry["time_zone"], "UTC");
        let health = state.public_projection().health(NOW);
        assert_eq!(health.status.as_str(), "degraded");
        assert_eq!(
            health.degraded_reason.as_deref(),
            Some("spend_totals_unsynced")
        );
        assert_eq!(
            health.summary.as_deref(),
            Some("Paid work under a spending limit is stopped, because the totals of one of your computers can't be read. Updating CortexKit on all of them usually fixes this.")
        );
        mode("keep_going");
        hold(&verdict(&state, request("keep-going", 1), NOW));
        assert_eq!(listed(&state, PEER, NOW).unwrap()["stale"], true);

        mode("stop");
        assert!(receive(&state, &retained::peer_record(PEER, NOW + 1, 3), NOW + 1).unwrap());
        hold(&verdict(&state, request("readable-again", 1), NOW + 1));
        assert_eq!(listed(&state, PEER, NOW + 1).unwrap()["stale"], false);
    }
}

/// The hub keeps the last record of a computer that a person has removed, and delivers
/// it after every restart. It must not stop paid work for good.
#[test]
fn budget_fleet_unreadable_record_counts_for_a_month_across_restarts() {
    let record = newer(retained::peer_record(PEER, NOW, 2));
    let dir = tempfile::tempdir().unwrap();
    let state = leased_test_state(&dir);
    retained::configure(&state, OWN, "stop", NOW);
    receive_unreadable(&state, PEER, &record, NOW);
    state.save_fleet_totals(NOW).unwrap();
    drop(state);

    let reason = |state: &SharedState, id: &str, now| {
        exchange(state, now);
        verdict(state, request(id, 1), now)["limit"]["reason"].clone()
    };
    for (days, counts) in [(1, true), (32, true), (33, false), (40, false)] {
        let now = NOW + days * DAY;
        let state = leased_test_state(&dir);
        retained::configure(&state, OWN, "stop", now);
        // Known from the store, before the hub delivers it again.
        for delivery in ["from-the-store", "from-the-hub"] {
            let expected = if counts {
                json!("totals_unsynced")
            } else {
                Value::Null
            };
            assert_eq!(
                reason(&state, delivery, now),
                expected,
                "day {days}, {delivery}"
            );
            let shown = listed(&state, PEER, now);
            assert_eq!(shown.is_some(), counts, "day {days}, {delivery}");
            if let Some(shown) = shown {
                assert_eq!(shown["written_at_ms"], NOW, "day {days}, {delivery}");
            }
            receive_unreadable(&state, PEER, &record, now);
        }
        state.save_fleet_totals(now).unwrap();
    }

    // Another unreadable record is news from that computer.
    let now = NOW + 41 * DAY;
    let state = leased_test_state(&dir);
    retained::configure(&state, OWN, "stop", now);
    let later = newer(retained::peer_record(PEER, now, 2));
    receive_unreadable(&state, PEER, &later, now);
    assert_eq!(reason(&state, "later", now), "totals_unsynced");
    state.save_fleet_totals(now).unwrap();
    assert!(receive(&state, &retained::peer_record(PEER, now + 1, 2), now + 1).unwrap());
    state.save_fleet_totals(now + 1).unwrap();
    let saved = state
        .with_conn(|conn| {
            astrocyte_core::budget_fleet::load_unreadable(conn).map_err(|error| error.to_string())
        })
        .unwrap();
    assert!(saved.is_empty(), "a readable record ends it: {saved:?}");
}

/// A computer whose ledger moved to a new one doesn't count any more, whether its
/// last record can be read or not.
#[test]
fn budget_fleet_unreadable_record_of_a_replaced_computer_does_not_count() {
    let state = tracked_state();
    limits(
        &state,
        json!({"overall":{"month_usd":10}, "when_unreachable":"stop"}),
    );
    receive_unreadable(&state, PEER, b"{", NOW);
    let mut replacing = retained::peer_record(OTHER, NOW + 1, 1);
    replacing["replaces"] = json!([{"computer":PEER,"until_ms":NOW + 1}]);
    assert!(receive(&state, &replacing, NOW + 1).unwrap());
    exchange(&state, NOW + 1);
    hold(&verdict(&state, request("moved", 1), NOW + 1));
    assert!(listed(&state, PEER, NOW + 1).is_none());
}

/// The computer that was never read has no time zone in the reply, and only the other
/// one has amounts. The set also shows that old records hold nothing any more.
#[test]
fn budget_fleet_unreadable_vectors_match_real_dispatch_and_sha256sums() {
    let here = || {
        let state = differs::computer(OWN, differs::limited(json!({})));
        state.note_fleet_totals_published(NOW, NOW, Some("Studio Desk".into()));
        state.note_fleet_totals_read(NOW);
        state
    };
    let mut peer = differs::peer_record(differs::limited(json!({})));
    peer["scopes"] = json!([{"scope":"overall", "day":amounts(3, 0, 0), "month":amounts(3, 0, 0)}]);

    let never_read = here();
    receive_unreadable(&never_read, PEER, &newer(peer.clone()), NOW);
    let never = status(&never_read, NOW);
    assert_eq!(
        never["computers"][1],
        json!({"computer":PEER, "this":false, "written_at_ms":NOW, "stale":true,
            "limits_match":true})
    );
    assert!(never["overall"]["day"]["by_computer"].get(PEER).is_none());

    let read_before = here();
    assert!(receive(&read_before, &peer, NOW).unwrap());
    receive_unreadable(&read_before, PEER, &newer(peer), NOW + 60_000);
    let before = status(&read_before, NOW + 60_000);
    assert_eq!(before["computers"][1]["stale"], true);
    assert_eq!(before["computers"][1]["written_at_ms"], NOW);
    assert_eq!(
        before["overall"]["day"]["by_computer"][PEER],
        amounts(3, 0, 0)
    );

    let mut scenarios: BTreeMap<_, _> = vectors::original_scenarios().into_iter().collect();
    let sleeping = scenarios
        .remove("status-stale-rollover.reply.json")
        .unwrap();
    let live = BTreeMap::from([
        ("status-sleeping-computer.reply.json", sleeping),
        (
            "status-unreadable-computer.reply.json",
            vectors::reply_bytes(never),
        ),
        (
            "status-unreadable-after-a-readable-record.reply.json",
            vectors::reply_bytes(before),
        ),
    ]);
    let dir = sample_dir("budget-fleet-v1.6");
    if let Some(output) = std::env::var_os("ASTROCYTE_WRITE_FLEET_VECTORS") {
        vectors::write_exact_set(&dir, Path::new(&output), &live);
    } else {
        vectors::check_exact_set(&dir, &live);
    }
}
