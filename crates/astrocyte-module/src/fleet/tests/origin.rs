use super::allowance_vectors::{seed_metered, AT, KEY, NOW};
use super::*;

const USED: i64 = 8_000_000;

fn report_params() -> Value {
    json!({"computers":"fleet","grouping":["model"],"grain":"day","timezone":"UTC",
        "from_ms":AT,"to_ms":AT+1})
}

fn fleet_report(state: &SharedState, params: Value) -> Value {
    ops::dispatch_with_clock(state, ops::OP_REPORT, params, || NOW).unwrap()
}

fn entry<'a>(reply: &'a Value, computer: &str) -> &'a Value {
    reply["computers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["computer"] == computer)
        .unwrap()
}

#[test]
fn fleet_report_counts_managed_allowance_usage_even_when_the_figure_read_fails() {
    // Both computers use $0.008 of a $0.01 allowance on the same day. The
    // remote additionally has a recorded outside charge of $0.008 on that key.
    for upgraded in [false, true] {
        let local = state(LOCAL);
        let remote = state(OWNER);
        seed_metered(&local, true, USED, "broca");
        seed_metered(&remote, false, USED, "broca");
        seed_metered(&remote, false, USED, "pi");
        local.reconcile_budget_in_utc_for_test(NOW);
        let daemon = Daemon::start(move |target, request| {
            let remote = remote.clone();
            async move {
                if open(&request) {
                    return Reply::Invalid;
                }
                if target == "callosum" {
                    return roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)]);
                }
                let params = &request["params"];
                if params["part"] == "allowance_usage" {
                    assert_eq!(params["keys"], json!([{"credential":KEY,"unit":"usd"}]));
                    if !upgraded {
                        if params.get("origin").is_some() {
                            return Reply::Refusal("malformed", "share read params: unknown field `origin`, expected one of `keys`, `time_zone`, `from_ms`, `to_ms`");
                        }
                        return Reply::Result(json!({(KEY):[["2025-01-15","8000000"]]}));
                    }
                    assert_eq!(params["origin"], "cortexkit");
                    let reply = tokio::task::spawn_blocking(move || {
                        dispatch_share_read(&remote, request["params"].clone()).unwrap()
                    })
                    .await
                    .unwrap();
                    assert_eq!(reply, json!({(KEY):[["2025-01-15","8000000"]]}));
                    return Reply::Result(reply);
                }
                assert_eq!(params["part"], "report");
                assert_eq!(params["where"]["origin"], json!(["cortexkit"]));
                assert_eq!(params["now_ms"], NOW);
                assert_eq!(
                    params["allowance"]["fractions"][KEY]["2025-01-15"],
                    json!(["6000000", "16000000"])
                );
                Reply::Refusal("unexpected", "other")
            }
        });
        daemon.install(&local);

        let reply = fleet_report(&local, report_params());
        let peer = entry(&reply, OWNER);
        assert_eq!(peer["included"], false);
        assert_eq!(
            peer["reason"],
            if upgraded { "error" } else { "older_build" }
        );
        assert!(peer.get("totals").is_none());
        assert_eq!(reply["rate_staleness"]["as_of_ms"], NOW);
        assert_eq!(reply["totals"][0]["events_total"], 1);
        assert_eq!(reply["totals"][0]["list_value"]["nanos"], USED);
        let billed = if upgraded { 3_000_000 } else { 0 };
        assert_eq!(reply["rows"][0]["metered_nanos"], billed);
        assert_eq!(
            reply["totals"][0]["allowance_credit"]["nanos"],
            USED - billed
        );
        let parts: Vec<_> = daemon
            .requests()
            .into_iter()
            .filter(|(target, _)| target == "fed:owner:astrocyte")
            .map(|(_, request)| request["params"]["part"].clone())
            .collect();
        let expected = if upgraded {
            vec!["allowance_usage", "report"]
        } else {
            vec!["allowance_usage"]
        };
        assert_eq!(parts, expected, "no unfiltered retry");
    }
}

#[test]
fn fleet_report_separates_origins_without_asking_for_unmanaged_allowance_usage() {
    let local = state(LOCAL);
    let remote = state(OWNER);
    seed_metered(&local, true, USED, "broca");
    seed_metered(&remote, false, USED, "pi");
    local.reconcile_budget_in_utc_for_test(NOW);
    let daemon = Daemon::start(move |target, request| {
        let remote = remote.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)]);
            }
            let params = &request["params"];
            if params["part"] == "allowance_usage" {
                return Reply::Refusal("internal", "store is busy");
            }
            assert_eq!(params["now_ms"], NOW);
            assert_eq!(
                params["where"],
                json!({"origin":["unmanaged"],"runner":[null]})
            );
            assert!(params.get("allowance").is_none());
            tokio::task::spawn_blocking(move || {
                dispatch_share_read(&remote, request["params"].clone())
            })
            .await
            .unwrap()
            .into()
        }
    });
    daemon.install(&local);

    let mut params = report_params();
    let managed = fleet_report(&local, params.clone());
    assert_eq!(entry(&managed, OWNER)["reason"], "error");
    assert_eq!(managed["totals"][0]["metered_nanos"], 0);
    assert_eq!(entry(&managed, LOCAL)["totals"][0]["events_total"], 1);

    params["where"] = json!({"origin":["unmanaged"],"runner":[null]});
    let outside = fleet_report(&local, params.clone());
    assert_eq!(outside["rate_staleness"]["as_of_ms"], NOW);
    assert_eq!(outside["totals"][0]["metered_nanos"], USED);
    assert!(outside["totals"][0].get("allowance_credit").is_none());
    assert_eq!(outside["totals"][0]["events_total"], 1);
    assert_eq!(entry(&outside, LOCAL)["totals"], json!([]));
    assert_eq!(entry(&outside, OWNER)["totals"][0]["events_total"], 1);
    assert_eq!(entry(&outside, OWNER)["included"], true);

    // Credit doesn't apply here, so the choice changes nothing but the empty warnings.
    params["credit_history"] = json!("shared");
    let mut shared = fleet_report(&local, params.clone());
    let warnings = shared.as_object_mut().unwrap().remove("credit_warnings");
    assert_eq!(warnings, Some(json!([])));
    assert_eq!(shared, outside);
    params.as_object_mut().unwrap().remove("credit_history");

    params["where"] = json!({"origin":["cortexkit"]});
    assert_eq!(fleet_report(&local, params), managed);
    let parts: Vec<_> = daemon
        .requests()
        .into_iter()
        .filter(|(target, _)| target == "fed:owner:astrocyte")
        .map(|(_, request)| request["params"]["part"].clone())
        .collect();
    assert_eq!(
        parts,
        ["allowance_usage", "report", "report", "allowance_usage"]
    );
}
