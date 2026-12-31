use std::collections::BTreeMap;

use super::super::allowance_vectors::{seed_call, Call};
use super::readers::list_params;
use super::*;

fn list(local: &SharedState, params: Value) -> ops::OpResult {
    // The other computers answer from this process. How long a slow machine takes for
    // that must not count toward the read's own deadlines.
    crate::fleet::reads::PAUSE_SESSION_CLOCK.set(Some(Arc::default()));
    ops::dispatch_with_clock(local, ops::OP_RUNS_LIST, params, || NOW)
}

#[test]
fn shared_credit_runs_warns_on_peer_range_totals_without_a_returned_run() {
    let local = state(LOCAL);
    let peer = state(OWNER);
    let daemon = range_hits(&local, &peer, Arc::default());
    let result = list(&local, list_params(AT, AT + 100)).unwrap();
    assert_eq!(result["rows"][0]["key"]["computer"], LOCAL);
    assert_eq!(
        result["credit_warnings"],
        json!([{"month":"2025-01","keys":1}])
    );
    assert_eq!(entry(&result, OWNER)["included"], true);
    assert!(daemon
        .requests()
        .iter()
        .any(|(_, request)| request["params"]["part"] == "runs_list"));
}

#[test]
fn shared_credit_runs_ignores_range_hits_of_a_walk_excluded_peer() {
    let local = state(LOCAL);
    let peer = state(OWNER);
    let stale = Arc::<AtomicBool>::default();
    let _daemon = range_hits(&local, &peer, Arc::clone(&stale));
    let mut params = list_params(AT, AT + 100);
    let first = list(&local, params.clone()).unwrap();
    assert_eq!(first["rows"][0]["key"]["computer"], LOCAL);
    assert!(first["next"].is_string());
    stale.store(true, Ordering::SeqCst);
    params["after"] = first["next"].clone();
    let result = list(&local, params).unwrap();
    assert_eq!(entry(&result, OWNER)["included"], false);
    assert_eq!(entry(&result, OWNER)["reason"], "error");
    assert_eq!(result["rows"], json!([]));
    assert_eq!(result["credit_warnings"], json!([]));
}

fn range_hits(local: &SharedState, peer: &SharedState, stale: Arc<AtomicBool>) -> Daemon {
    local.reconcile_budget_in_utc_for_test(NOW);
    setting(local, "2025-01", Some("0.01"), Some("usd"));
    seed_call(
        local,
        false,
        "broca",
        "earlier",
        Call {
            at: AT - DAY,
            ..Call::default()
        },
    );
    seed_run(local, "newer", AT + 50);
    seed_run(peer, "older", AT);
    seed_call(
        peer,
        false,
        "broca",
        "not-in-a-run",
        Call {
            at: AT + 1,
            ..Call::default()
        },
    );
    let peer = peer.clone();
    let daemon = Daemon::start(move |target, request| {
        let peer = peer.clone();
        let stale = Arc::clone(&stale);
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)]);
            }
            let params = request["params"].clone();
            let figures = params["part"] == "runs_list";
            let mut answer =
                tokio::task::spawn_blocking(move || dispatch_share_read(&peer, params))
                    .await
                    .unwrap()
                    .unwrap();
            if figures {
                assert_eq!(answer["credit_hits"], json!([0]));
                assert_eq!(answer["row_hits"], json!([[]]));
                if stale.load(Ordering::SeqCst) {
                    answer["figures"]["revision"] = json!(-1);
                }
            }
            Reply::Result(answer)
        }
    });
    daemon.install(local);
    daemon
}

fn page_fixture(key: &str) -> (SharedState, Daemon, Value) {
    let local = state(LOCAL);
    local.reconcile_budget_in_utc_for_test(NOW);
    seed_call(
        &local,
        false,
        "broca",
        "disputed-outside-walk",
        Call {
            at: AT - DAY,
            key,
            ..Call::default()
        },
    );
    let owner = state(OWNER);
    let other = state(OTHER);
    seed_run(&owner, "first", AT + 50);
    seed_run(&other, "second", AT + 1);
    let daemon = Daemon::start(move |target, request| {
        let owner = owner.clone();
        let other = other.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![
                    computer(OWNER, "owner", json!("First peer"), true, true),
                    computer(OTHER, "other", json!("Second peer"), true, true),
                ]);
            }
            let mut params = request["params"].clone();
            let peer = if target == "fed:owner:astrocyte" {
                owner
            } else {
                other
            };
            match params["part"].as_str().unwrap() {
                "allowance_evidence" => {
                    assert_eq!(params["first"], "2025-01");
                    assert_eq!(params["last"], "2025-01");
                    let credential = params["credentials"][0].take();
                    Reply::Result(
                        json!({"months":[{"month":"2025-01","entries":[{"credential":credential,"state":"missing"}]}]}),
                    )
                }
                _ => tokio::task::spawn_blocking(move || dispatch_share_read(&peer, params))
                    .await
                    .unwrap()
                    .into(),
            }
        }
    });
    daemon.install(&local);
    let mut params = list_params(AT, AT + 100);
    params.as_object_mut().unwrap().remove("credit_history");
    let first = list(&local, params.clone()).unwrap();
    assert_eq!(first["rows"][0]["key"]["computer"], OWNER);
    assert!(first["next"].is_string());
    set_credit(&local, key, "2025-01", Some("0.01"), Some("usd"));
    params["after"] = first["next"].clone();
    (local, daemon, params)
}

fn page_requests(daemon: &Daemon, since: usize) -> BTreeMap<String, Value> {
    daemon
        .requests()
        .into_iter()
        .skip(since)
        .filter(|(_, req)| req["params"]["part"] == "runs_list")
        .collect()
}

#[test]
fn shared_credit_runs_forwards_the_same_walk_members_as_legacy() {
    let (local, daemon, mut params) = page_fixture(KEY);
    let start = daemon.requests().len();
    let legacy = list(&local, params.clone()).unwrap();
    let mut legacy_requests = page_requests(&daemon, start);
    let start = daemon.requests().len();
    params["credit_history"] = json!("shared");
    let shared = list(&local, params).unwrap();
    assert_eq!(shared["rows"], legacy["rows"]);
    let mut requests = page_requests(&daemon, start);
    assert_eq!(requests.len(), 2);
    for (peer, request) in &mut requests {
        let params = request["params"].as_object_mut().unwrap();
        assert!(params.contains_key("position"));
        assert!(params["first_revision"].is_i64());
        assert_eq!(
            params.get("figures_only"),
            (peer == "fed:owner:astrocyte").then_some(&Value::Bool(true))
        );
        assert_eq!(
            params.remove("credit_conflicts").unwrap()["pairs"],
            json!([[KEY, "2025-01"]])
        );
        params.remove("allowance");
        legacy_requests.get_mut(peer).unwrap()["params"]
            .as_object_mut()
            .unwrap()
            .remove("allowance");
    }
    assert_eq!(requests, legacy_requests);
}

#[test]
fn shared_credit_runs_preflights_every_peers_page_members_before_sending_figures() {
    let (local, daemon, mut params) = page_fixture(KEY);
    let start = daemon.requests().len();
    params["credit_history"] = json!("shared");
    list(&local, params).unwrap();
    let requests = page_requests(&daemon, start);
    let fits = &requests["fed:other:astrocyte"];
    let exhausted = &requests["fed:owner:astrocyte"];
    assert_eq!(
        fits["params"]["credit_conflicts"]["pairs"],
        json!([[KEY, "2025-01"]])
    );
    assert_eq!(exhausted["params"]["figures_only"], true);
    let fits_len = serde_json::to_vec(fits).unwrap().len();
    let exhausted_len = serde_json::to_vec(exhausted).unwrap().len();
    assert!(exhausted_len > fits_len);
    drop(daemon);

    // Keep the non-exhausted computer's complete request at the body limit;
    // only the exhausted computer's extra page members put it over the limit.
    let key = "x".repeat(crate::route_reply::BODY_LIMIT - (fits_len - KEY.len()));
    let (local, daemon, mut params) = page_fixture(&key);
    let start = daemon.requests().len();
    params["credit_history"] = json!("shared");
    assert_eq!(
        list(&local, params).unwrap_err(),
        (
            "credit_history_too_large".into(),
            "The monthly credit history is too large to combine.".into()
        )
    );
    assert!(page_requests(&daemon, start).is_empty());
    assert_eq!(daemon.requests().len() - start, 4);
}
