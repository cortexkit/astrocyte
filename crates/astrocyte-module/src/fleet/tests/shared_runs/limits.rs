use super::*;

fn too_large(result: ops::OpResult) {
    assert_eq!(
        result.unwrap_err(),
        (
            "credit_history_too_large".into(),
            "The monthly credit history is too large to combine.".into(),
        )
    );
}

#[test]
fn shared_credit_runs_refuses_an_over_limit_local_calendar_or_complete_union() {
    for local_calendar in [false, true] {
        let local = state(LOCAL);
        if local_calendar {
            local.with_conn(|conn| {
                conn.execute("WITH RECURSIVE ids(id) AS (VALUES(1) UNION ALL SELECT id+1 FROM ids WHERE id<4097)
                    INSERT INTO vault_allowance_history SELECT 'key-' || id, '2025-01', '1', 'usd', ?1 FROM ids", [NOW])
                    .map_err(|error| error.to_string())?;
                Ok(())
            }).unwrap();
        }
        let daemon = Daemon::start(move |target, request| async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![
                    owner(),
                    computer(OTHER, "other", json!("Peer"), true, true),
                ]);
            }
            assert!(
                !local_calendar,
                "the local calendar precedes all peer parts"
            );
            assert_eq!(request["params"]["part"], "allowance_calendar");
            let (first, last) = if target == "fed:owner:astrocyte" {
                ("1900-01", "1960-12")
            } else {
                ("1965-01", "2025-01")
            };
            Reply::Result(json!({"periods":[{"credential":KEY,"first":first,"last":last}]}))
        });
        daemon.install(&local);
        too_large(read(&local, ops::OP_RUNS_LIST, list()));
        too_large(read(&local, ops::OP_RUNS_DETAIL, summary(OWNER, "run")));
        assert_eq!(daemon.requests().len(), if local_calendar { 1 } else { 5 });
    }
}

#[test]
fn shared_credit_runs_preflights_oversized_fractions_only_for_outbound_figures() {
    let local = state(LOCAL);
    local.reconcile_budget_in_utc_for_test(NOW);
    // The peer can receive the one-month question. Adding the daily discounts
    // for the same credential makes the figure request exceed the frame limit.
    let key = "a".repeat(crate::route_reply::BODY_LIMIT - 240);
    local
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO vault_allowance_history VALUES(?1,'2025-01','1','usd',?2)",
                (&key, NOW),
            )
            .map_err(|error| error.to_string())?;
            Ok(())
        })
        .unwrap();
    seed_run(&local, "local-run", AT);
    for day in 0..8 {
        let at = AT + (day - 7) * DAY + 2;
        priced(
            &local,
            &format!("spend-{day}"),
            (day == 7).then_some("local-run"),
            at,
            &key,
            false,
        );
    }
    drop(key);
    let roster_changed = Arc::new(AtomicBool::new(false));
    let paired = roster_changed.clone();
    let daemon = Daemon::start(move |target, mut request| {
        let paired = paired.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(if paired.load(Ordering::SeqCst) {
                    vec![owner()]
                } else {
                    Vec::new()
                });
            }
            let params = &mut request["params"];
            match params["part"].as_str().unwrap() {
                "allowance_calendar" => Reply::Result(json!({"periods":[]})),
                "allowance_evidence" => {
                    assert_eq!(params["first"], "2025-01");
                    assert_eq!(params["last"], "2025-01");
                    let credential = params["credentials"][0].take();
                    Reply::Result(
                        json!({"months":[{"month":"2025-01","entries":[{"credential":credential,"state":"unused"}]}]}),
                    )
                }
                part => panic!("oversized figure request was sent: {part}"),
            }
        }
    });
    daemon.install(&local);
    let result = read(&local, ops::OP_RUNS_DETAIL, summary(LOCAL, "local-run")).unwrap();
    assert_eq!(result["credit_warnings"], json!([]));
    assert_eq!(result["row"]["whole"]["cost"], usd(0));
    let result = read(&local, ops::OP_RUNS_LIST, list()).unwrap();
    assert_eq!(result["credit_warnings"], json!([]));
    assert_eq!(result["totals"]["cost"], usd(0));
    assert_eq!(
        result["totals"]["allowance_credit"],
        json!({"currency":"USD","nanos":PAID})
    );
    assert_eq!(daemon.requests().len(), 1);

    roster_changed.store(true, Ordering::SeqCst);
    local.fleet_client().expire_roster_for_test();
    too_large(read(&local, ops::OP_RUNS_LIST, list()));
    too_large(read(
        &local,
        ops::OP_RUNS_DETAIL,
        summary(OWNER, "peer-run"),
    ));
    let requests = daemon.requests();
    let parts: Vec<_> = requests
        .iter()
        .filter_map(|(_, request)| request["params"]["part"].as_str())
        .collect();
    assert_eq!(
        parts,
        [
            "allowance_calendar",
            "allowance_evidence",
            "allowance_calendar",
            "allowance_evidence"
        ]
    );
}
