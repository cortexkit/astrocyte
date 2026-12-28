use super::*;

fn retain(state: &SharedState, days: Value, written_at: i64) {
    let record = json!({
        "v":1, "computer":OWNER, "written_at_ms":written_at, "time_zone":"UTC",
        "day_start_ms":JANUARY+14*DAY, "month_start_ms":JANUARY, "managed_usage":true,
        "limits_fingerprint":"a".repeat(64), "scopes":[{"scope":"overall"}],
        "allowance_usage":{(KEY):{"unit":"request", "days":days}}
    });
    assert!(state
        .receive_fleet_totals(
            &OWNER.parse().unwrap(),
            &serde_json::to_vec(&record).unwrap(),
            NOW
        )
        .unwrap());
}

#[test]
fn shared_credit_uses_one_retained_snapshot_and_ignores_empty_keys() {
    for (days, complete) in [
        (json!([]), false),
        (json!([[14, "8"]]), false),
        (json!([[14, "8"]]), true),
    ] {
        let local = state(LOCAL);
        seed(&local, false);
        local.reconcile_budget_in_utc_for_test(NOW);
        let has_days = days != json!([]);
        retain(&local, days, NOW - 1);
        let asking = local.clone();
        let daemon = Daemon::start(move |target, request| {
            let asking = asking.clone();
            async move {
                if open(&request) {
                    return Reply::Invalid;
                }
                if target == "callosum" {
                    return roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)]);
                }
                let part = &request["params"];
                match part["part"].as_str().unwrap() {
                    "allowance_calendar" => Reply::Result(json!({"periods":[]})),
                    "allowance_evidence" if has_days => {
                        assert_eq!(part["credentials"], json!([KEY]));
                        // The retained key is the only candidate. The local reader sees
                        // the new setting in evidence, but must not re-read sync records.
                        tokio::task::spawn_blocking(move || {
                            setting(&asking, "2025-01", Some("0.01"), Some("usd"));
                            retain(&asking, json!([]), NOW);
                        })
                        .await
                        .unwrap();
                        if complete {
                            Reply::Result(
                                json!({"months":[{"month":"2025-01","entries":[{"credential":KEY,"state":"unused"}]}]}),
                            )
                        } else {
                            Reply::Invalid
                        }
                    }
                    "report" if complete || !has_days => Reply::Invalid,
                    other => panic!("unexpected part {other}"),
                }
            }
        });
        daemon.install(&local);
        let result = report(&local, report_params()).unwrap();
        assert_eq!(entry(&result, OWNER)["reason"], "error");
        let expected = if has_days && !complete {
            json!([{"month":"2025-01","keys":1}])
        } else {
            json!([])
        };
        assert_eq!(result["credit_warnings"], expected);
        assert_eq!(
            result["rows"][0]["metered_nanos"],
            if complete { 0 } else { 6_000_000 }
        );
        assert_eq!(
            daemon
                .requests()
                .iter()
                .filter(|(_, req)| req["params"]["part"] == "allowance_evidence")
                .count(),
            usize::from(has_days)
        );
    }
}
