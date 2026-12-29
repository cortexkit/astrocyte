use super::*;

fn unbounded() -> Value {
    let mut params = report_params();
    params.as_object_mut().unwrap().remove("from_ms");
    params.as_object_mut().unwrap().remove("to_ms");
    params
}

#[test]
fn shared_credit_rejects_the_union_before_any_evidence_request() {
    let local = state(LOCAL);
    let daemon = Daemon::start(|target, request| async move {
        if open(&request) {
            return Reply::Invalid;
        }
        if target == "callosum" {
            return roster(vec![
                computer(OWNER, "owner", json!("First"), true, true),
                computer(OTHER, "other", json!("Second"), true, true),
            ]);
        }
        assert_eq!(request["params"]["part"], "allowance_calendar");
        let (first, last) = if target == "fed:owner:astrocyte" {
            ("1900-01", "1960-12")
        } else {
            ("1965-01", "2025-01")
        };
        Reply::Result(json!({"periods":[{"credential":KEY,"first":first,"last":last}]}))
    });
    daemon.install(&local);
    let error = report(&local, unbounded()).unwrap_err();
    assert_eq!(
        error,
        (
            "credit_history_too_large".into(),
            "The monthly credit history is too large to combine.".into()
        )
    );
    assert_eq!(daemon.requests().len(), 3);
}

#[test]
fn shared_credit_excludes_an_oversized_calendar_without_losing_healthy_figures() {
    for byte_bound in [false, true] {
        oversized_calendar(byte_bound);
    }
}

fn oversized_calendar(byte_bound: bool) {
    let local = state(LOCAL);
    let healthy = state(OWNER);
    seed(&healthy, true);
    let daemon = Daemon::start(move |target, request| {
        let healthy = healthy.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![
                    computer(OWNER, "owner", json!("Healthy"), true, true),
                    computer(OTHER, "other", json!("Oversized"), true, true),
                ]);
            }
            let params = &request["params"];
            if target == "fed:other:astrocyte" {
                assert_eq!(params["part"], "allowance_calendar");
                let period = if byte_bound {
                    // This single interval has exactly 1,200 months. Counting
                    // the encoded reference once per month exceeds the byte limit.
                    let credential = "x".repeat(subc_protocol::MAX_DELIVERED_FRAME_LEN / 1200);
                    json!({"credential":credential,"first":"1925-02","last":"2025-01"})
                } else {
                    json!({"credential":"long","first":"1900-01","last":"2000-01"})
                };
                return Reply::Result(json!({"periods":[period]}));
            }
            let params = params.clone();
            tokio::task::spawn_blocking(move || dispatch_share_read(&healthy, params))
                .await
                .unwrap()
                .into()
        }
    });
    daemon.install(&local);
    let reply = report(&local, unbounded()).unwrap();
    assert_eq!(entry(&reply, OTHER)["reason"], "error");
    assert_eq!(entry(&reply, OWNER)["included"], true);
    assert_eq!(reply["rows"][0]["metered_nanos"], 0);
    assert_eq!(reply["credit_warnings"], json!([]));
}

#[test]
fn shared_credit_checks_local_month_bounds_before_asking_peers() {
    let local = state(LOCAL);
    setting(&local, "1925-01", Some("1"), Some("usd"));
    let daemon = Daemon::start(|target, request| async move {
        if open(&request) {
            return Reply::Invalid;
        }
        assert_eq!(target, "callosum");
        roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)])
    });
    daemon.install(&local);
    assert_eq!(
        report(&local, unbounded()).unwrap_err(),
        (
            "credit_history_too_large".into(),
            "The monthly credit history is too large to combine.".into()
        )
    );
    assert_eq!(daemon.requests().len(), 1);
}

#[test]
fn shared_credit_checks_the_local_calendar_before_asking_peers() {
    let local = state(LOCAL);
    local.with_conn(|conn| {
        conn.execute("WITH RECURSIVE ids(id) AS (VALUES(1) UNION ALL SELECT id+1 FROM ids WHERE id<4097)
            INSERT INTO vault_allowance_history SELECT 'key-' || id, '2025-01', '1', 'usd', ?1 FROM ids", [NOW]).unwrap();
        Ok(())
    }).unwrap();
    let daemon = Daemon::start(|target, request| async move {
        assert_eq!(target, "callosum");
        if open(&request) {
            return Reply::Invalid;
        }
        roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)])
    });
    daemon.install(&local);
    let overview = json!({"timezone":"UTC","grain":"day","split":"model","lists":[],
        "computers":"fleet","credit_history":"shared",
        "current":{"from_ms":AT,"to_ms":AT+1,"compare_to_ms":AT},
        "previous":{"from_ms":AT-DAY,"to_ms":AT-DAY+1,"compare_to_ms":AT-DAY}});
    for (method, params) in [
        (ops::OP_REPORT, report_params()),
        (ops::OP_OVERVIEW, overview),
    ] {
        let error = ops::dispatch_with_clock(&local, method, params, || NOW).unwrap_err();
        assert_eq!(
            error,
            (
                "credit_history_too_large".into(),
                "The monthly credit history is too large to combine.".into()
            )
        );
    }
    assert_eq!(daemon.requests().len(), 1);
}
