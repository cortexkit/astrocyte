use super::allowance_vectors::{seed, AT, KEY, NOW};
use super::*;

mod limits;
mod retained;

const DAY: i64 = 86_400_000;
const JANUARY: i64 = 1_735_689_600_000;
const FEBRUARY: i64 = JANUARY + 31 * DAY;

pub(super) fn report_params() -> Value {
    json!({"grouping":["model"],"grain":"day","timezone":"UTC","computers":"fleet",
        "credit_history":"shared","from_ms":AT,"to_ms":AT+1})
}

pub(super) fn report(state: &SharedState, params: Value) -> ops::OpResult {
    ops::dispatch_with_clock(state, ops::OP_REPORT, params, || NOW)
}

pub(super) fn entry<'a>(reply: &'a Value, computer: &str) -> &'a Value {
    reply["computers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["computer"] == computer)
        .unwrap()
}

fn setting(state: &SharedState, month: &str, amount: Option<&str>, unit: Option<&str>) {
    state
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO vault_allowance_history VALUES(?1,?2,?3,?4,?5)",
                (KEY, month, amount, unit, NOW),
            )
            .unwrap();
            Ok(())
        })
        .unwrap();
}

fn serve_peer(id: &str, peer: &SharedState) -> Daemon {
    let id = id.to_owned();
    let peer = peer.clone();
    Daemon::start(move |target, request| {
        let peer = peer.clone();
        let id = id.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(&id, "peer", json!("Peer"), true, true)]);
            }
            let params = request["params"].clone();
            assert!(params.get("credit_history").is_none());
            tokio::task::spawn_blocking(move || dispatch_share_read(&peer, params))
                .await
                .unwrap()
                .into()
        }
    })
}

#[test]
fn shared_credit_report_obeys_january_history_in_both_directions() {
    let spent = state(LOCAL);
    seed(&spent, true);
    let unused = state(OWNER);
    setting(&unused, "2025-01", None, None);
    setting(&unused, "2025-02", Some("0.01"), Some("usd"));
    for (asking, peer, peer_id, before) in [
        (&spent, &unused, OWNER, 0),
        (&unused, &spent, LOCAL, 6_000_000),
    ] {
        asking.reconcile_budget_in_utc_for_test(NOW);
        let daemon = serve_peer(peer_id, peer);
        daemon.install(asking);
        let mut legacy = report_params();
        legacy.as_object_mut().unwrap().remove("credit_history");
        let original = report(asking, legacy).unwrap();
        assert!(original.get("credit_warnings").is_none());
        assert_eq!(original["rows"][0]["metered_nanos"], before);

        let shared = report(asking, report_params()).unwrap();
        assert_eq!(shared["rows"][0]["metered_nanos"], 0);
        assert_eq!(shared["rows"][0]["list_value"]["nanos"], 6_000_000);
        assert_eq!(shared["totals"][0]["allowance_credit"]["nanos"], 6_000_000);
        assert_eq!(shared["credit_warnings"], json!([]));
        assert!(shared.get("credit_hits").is_none());
        assert_eq!(entry(&shared, peer_id)["included"], true);
        let requests = daemon.requests();
        let parts: Vec<_> = requests
            .iter()
            .skip(1)
            .map(|(_, req)| req["params"]["part"].as_str().unwrap())
            .collect();
        let remaining = if before == 0 { &parts[1..] } else { &parts[..] };
        assert_eq!(
            remaining,
            [
                "report",
                "allowance_calendar",
                "allowance_evidence",
                "report"
            ]
        );
        assert_eq!(
            requests.last().unwrap().1["params"]["allowance"]["fractions"][KEY]["2025-01-15"],
            json!(["0", "6000000"])
        );
        assert!(requests.last().unwrap().1["params"]
            .get("credit_conflicts")
            .is_none());
    }
}

#[test]
fn shared_credit_overview_witnesses_priced_usage_after_the_previous_cutoff() {
    let local = state(LOCAL);
    seed(&local, true);
    local.reconcile_budget_in_utc_for_test(NOW);
    let peer = state(OWNER);
    seed(&peer, false);
    // Both computers participated, but the peer's setting is in a different unit.
    setting(&peer, "2025-01", Some("10"), Some("request"));
    let daemon = serve_peer(OWNER, &peer);
    daemon.install(&local);
    let mut params = report_params();
    let combined = report(&local, params.clone()).unwrap();
    assert_eq!(combined["rows"][0]["metered_nanos"], 12_000_000);
    assert_eq!(
        combined["credit_warnings"],
        json!([{"month":"2025-01","keys":1}])
    );
    params = json!({"grain":"day","timezone":"UTC","split":"model","lists":["provider"],
        "computers":"fleet","credit_history":"shared",
        "current":{"from_ms":FEBRUARY,"to_ms":FEBRUARY+DAY,"compare_to_ms":FEBRUARY},
        "previous":{"from_ms":AT,"to_ms":AT+1,"compare_to_ms":AT}});
    let overview = ops::dispatch_with_clock(&local, ops::OP_OVERVIEW, params, || NOW).unwrap();
    assert_eq!(overview["credit_warnings"], combined["credit_warnings"]);
    assert_eq!(entry(&overview, OWNER)["included"], true);
    assert!(overview.get("credit_hits").is_none());
    for part in daemon.requests().iter().filter_map(|(_, request)| {
        let part = &request["params"];
        matches!(part["part"].as_str(), Some("report" | "overview")).then_some(part)
    }) {
        assert!(part.get("allowance").is_none());
        assert_eq!(part["credit_conflicts"]["pairs"], json!([[KEY, "2025-01"]]));
    }
}

#[test]
fn shared_credit_discards_incomplete_evidence_but_keeps_it_when_figures_fail() {
    for complete in [false, true] {
        let local = state(LOCAL);
        seed(&local, true);
        local.reconcile_budget_in_utc_for_test(NOW);
        local
            .with_conn(|conn| {
                for index in 0..64 {
                    conn.execute(
                        "INSERT INTO vault_allowance_history VALUES(?1,'2025-01','1','usd',?2)",
                        (format!("z-{index}"), AT),
                    )
                    .unwrap();
                }
                Ok(())
            })
            .unwrap();
        let daemon = Daemon::start(move |target, request| async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)]);
            }
            let part = &request["params"];
            match part["part"].as_str().unwrap() {
                "allowance_calendar" => Reply::Result(json!({"periods":[]})),
                "allowance_evidence" => {
                    let credentials = part["credentials"].as_array().unwrap();
                    if credentials.len() == 1 && !complete {
                        return Reply::Invalid;
                    }
                    let entries: Vec<_> = credentials.iter().map(|key| json!({
                        "credential":key,"state":if key == KEY { "missing" } else { "unused" }
                    })).collect();
                    Reply::Result(json!({"months":[{"month":"2025-01","entries":entries}]}))
                }
                "report" if complete => Reply::Invalid,
                other => panic!("unexpected part {other}"),
            }
        });
        daemon.install(&local);
        let result = report(&local, report_params()).unwrap();
        assert_eq!(entry(&result, OWNER)["reason"], "error");
        assert_eq!(
            result["rows"][0]["metered_nanos"],
            if complete { 6_000_000 } else { 0 }
        );
        assert_eq!(
            result["credit_warnings"],
            if complete {
                json!([{"month":"2025-01","keys":1}])
            } else {
                json!([])
            }
        );
        assert_eq!(daemon.requests().len(), if complete { 5 } else { 4 });
    }
}

#[test]
fn shared_credit_cancellation_stops_before_discovery_or_inside_a_credit_phase() {
    for cancel_at in [None, Some("allowance_calendar"), Some("allowance_evidence")] {
        let local = state(LOCAL);
        seed(&local, true);
        let gone = CancellationToken::new();
        if cancel_at.is_none() {
            gone.cancel();
        }
        let leaving = gone.clone();
        let daemon = Daemon::start(move |target, request| {
            let leaving = leaving.clone();
            async move {
                if open(&request) {
                    return Reply::Invalid;
                }
                if target == "callosum" {
                    return roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)]);
                }
                let part = request["params"]["part"].as_str();
                if part == cancel_at {
                    leaving.cancel();
                    return Reply::Invalid;
                }
                assert_eq!(part, Some("allowance_calendar"));
                Reply::Result(json!({"periods":[]}))
            }
        });
        daemon.install(&local);
        let outcome = for_caller(&gone, || report(&local, report_params()));
        assert_eq!(outcome.unwrap_err(), crate::abandoned_read::refusal());
        let requests = daemon.requests();
        assert_eq!(
            requests.len(),
            match cancel_at {
                None => 0,
                Some("allowance_calendar") => 2,
                _ => 3,
            }
        );
    }
}
