//! Fleet reports price shared allowances with the usage a silent computer last
//! synced for the current month.

use super::allowance_vectors::{seed, AT, KEY, NOW};
use super::*;

const DAY_MS: i64 = 86_400_000;
const JANUARY: i64 = 1_735_689_600_000; // 2025-01-01 00:00 UTC
const FEBRUARY: i64 = JANUARY + 31 * DAY_MS;

#[derive(Clone, Copy)]
enum Peer {
    Offline,
    Failing,
    Live,
}

/// Report January's calls as of `now`. This computer used $0.006 on the 15th of a
/// key's $0.01 allowance. `synced` is the other computer's month start and usage
/// on the 14th in its last totals record.
fn january_report(peer: Peer, synced: (i64, &str, &str), marked: bool, now: i64) -> Value {
    let local = state(LOCAL);
    seed(&local, true);
    local.reconcile_budget_in_utc_for_test(now);
    let (month_start_ms, unit, usage) = synced;
    let written_at_ms = month_start_ms + 14 * DAY_MS;
    let mut record = json!({
        "v":1, "computer":OWNER, "written_at_ms":written_at_ms, "time_zone":"UTC",
        "day_start_ms":written_at_ms, "month_start_ms":month_start_ms,
        "limits_fingerprint":"a".repeat(64), "scopes":[{"scope":"overall"}],
        "allowance_usage":{(KEY):{"unit":unit, "days":[[14, usage]]}}
    });
    if marked {
        record["managed_usage"] = json!(true);
    }
    assert!(local
        .receive_fleet_totals(
            &OWNER.parse().unwrap(),
            &serde_json::to_vec(&record).unwrap(),
            now,
        )
        .unwrap());

    let remote = state(OWNER);
    seed(&remote, false);
    let daemon = Daemon::start(move |target, request| {
        let remote = remote.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                let reachable = !matches!(peer, Peer::Offline);
                return roster(vec![computer(
                    OWNER,
                    "owner",
                    json!("Peer"),
                    true,
                    reachable,
                )]);
            }
            if matches!(peer, Peer::Failing) {
                return Reply::Refusal("internal", "store is busy");
            }
            tokio::task::spawn_blocking(move || {
                dispatch_share_read(&remote, request["params"].clone())
            })
            .await
            .unwrap()
            .into()
        }
    });
    daemon.install(&local);
    ops::dispatch_with_clock(
        &local,
        ops::OP_REPORT,
        json!({"grain":"day","timezone":"UTC","grouping":["model"],"from_ms":AT,"to_ms":AT+1,
            "computers":"fleet"}),
        || now,
    )
    .unwrap()
}

fn remote_entry(report: &Value) -> &Value {
    let computers = report["computers"].as_array().unwrap();
    computers.iter().find(|c| c["computer"] == OWNER).unwrap()
}

#[test]
fn allowance_fleet_report_counts_the_synced_usage_of_a_computer_that_does_not_answer() {
    for (peer, reason) in [(Peer::Offline, "offline"), (Peer::Failing, "error")] {
        let report = january_report(peer, (JANUARY, "usd", "8000000"), true, NOW);
        assert_eq!(report["rows"][0]["metered_nanos"], 4_000_000);
        assert_eq!(report["rows"][0]["list_value"]["nanos"], 6_000_000);
        let entry = remote_entry(&report);
        assert_eq!(entry["included"], false);
        assert_eq!(entry["reason"], reason);
        assert!(entry.get("totals").is_none());
    }
}

#[test]
fn allowance_fleet_report_replaces_synced_usage_with_a_live_answer() {
    let report = january_report(Peer::Live, (JANUARY, "usd", "8000000"), true, NOW);
    // Each computer used $0.006, so $0.002 is past the $0.01 allowance.
    assert_eq!(report["rows"][0]["metered_nanos"], 2_000_000);
    assert_eq!(report["rows"][0]["list_value"]["nanos"], 12_000_000);
    assert_eq!(remote_entry(&report)["included"], true);
}

#[test]
fn allowance_fleet_report_ignores_synced_usage_for_other_months_and_units() {
    let in_february = FEBRUARY + 15 * DAY_MS;
    for (synced, now) in [
        ((FEBRUARY, "usd", "8000000"), in_february),
        ((JANUARY, "usd", "8000000"), in_february),
        ((JANUARY, "request", "8"), NOW),
    ] {
        let report = january_report(Peer::Offline, synced, true, now);
        assert_eq!(report["rows"][0]["metered_nanos"], 0);
        assert_eq!(remote_entry(&report)["included"], false);
    }
}

#[test]
fn allowance_fleet_report_never_counts_unmarked_synced_usage() {
    let report = january_report(Peer::Offline, (JANUARY, "usd", "8000000"), false, NOW);
    assert_eq!(report["rows"][0]["metered_nanos"], 0);
    assert_eq!(report["totals"][0]["allowance_credit"]["nanos"], 6_000_000);
    assert_eq!(remote_entry(&report)["reason"], "offline");
    assert!(remote_entry(&report).get("totals").is_none());
}

/// A report first asks every computer what it used of the allowances, and then
/// for its figures. The caller goes away during the first round.
#[test]
fn a_cancelled_allowance_report_never_asks_for_the_figures() {
    let local = state(LOCAL);
    seed(&local, true);
    let gone = Arc::new(AtomicBool::new(false));
    let leaving = Arc::clone(&gone);
    let daemon = Daemon::start(move |target, request| {
        let leaving = Arc::clone(&leaving);
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)]);
            }
            leaving.store(true, Ordering::SeqCst);
            Reply::Refusal("internal", "store is busy")
        }
    });
    daemon.install(&local);
    let report = for_caller(&gone, || {
        ops::dispatch_with_clock(
            &local,
            ops::OP_REPORT,
            json!({"grain":"day","timezone":"UTC","grouping":["model"],"from_ms":AT,"to_ms":AT+1,
                "computers":"fleet"}),
            || NOW,
        )
    });
    assert_eq!(report.unwrap_err(), crate::abandoned_read::refusal());
    let parts: Vec<_> = daemon
        .requests()
        .iter()
        .filter(|(target, _)| target != "callosum")
        .map(|(_, request)| request["params"]["part"].clone())
        .collect();
    assert_eq!(parts, ["allowance_usage"]);
}
