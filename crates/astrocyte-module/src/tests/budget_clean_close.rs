use super::*;

pub(super) fn clean_marker(state: &SharedState) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT clean FROM budget_clean_close WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn budget_clean_close_uncertain_or_failed_drain_is_not_proof() {
    for (outcome, end) in [
        (Ok(LoopEnd::Sigterm), None),
        (
            Err(ModuleError::Message("drain failed".into())),
            Some(ConnectionEnd::Closed),
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let state = state::leased_test_state(&dir);
        close_budget(&state, &outcome, end);
        assert_eq!(clean_marker(&state), 0);
        assert!(state.begin_budget_handler().is_none());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn budget_clean_close_reset_vetoes_successful_sigterm_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let state = state::leased_test_state(&dir);
    close_budget(&state, &Ok(LoopEnd::Sigterm), Some(ConnectionEnd::Reset));
    assert_eq!(clean_marker(&state), 0);
    assert!(state.begin_budget_handler().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn budget_clean_close_tcp_owner_drains_after_serving_and_real_boot_consumes_proof() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("budget.db");
    let path = path.to_str().unwrap();
    let state = open_state_at_store(path).unwrap();
    managed_settings::apply(&state, json!({"spend_limits":{"overall":{"day_usd":5}}})).unwrap();
    assert_eq!(clean_marker(&state), 0);
    let daemon = FakeDaemon::start().await;
    let refresher = IdleRefresher::new();
    let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
    let mut stream = daemon.accept_and_ack().await;
    send(
        &mut stream,
        control_request(
            2,
            bind_body_as(
                2,
                3,
                None,
                Principal::Reserved {
                    module_id: "broca".into(),
                },
                "h",
            ),
        ),
    )
    .await;
    loop {
        let reply = next_frame(&mut stream).await;
        if reply.header.channel == 0 && reply.header.corr == 2 {
            assert_eq!(reply.header.ty, FrameType::Response);
            break;
        }
    }
    send(
        &mut stream,
        route_frame(
            FrameType::Request,
            2,
            3,
            43,
            serde_json::to_vec(&json!({"method": ops::OP_VERDICT, "params":{
                "request_id":"final-hold", "kind":"model", "est_cost_nanos":0,
            }}))
            .unwrap(),
        ),
    )
    .await;
    let reply = next_frame(&mut stream).await;
    assert_eq!(
        (reply.header.ty, reply.header.corr),
        (FrameType::Response, 43)
    );
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    let hold_id = body["result"]["hold_id"].as_str().unwrap();
    let stored_hold = |state: &SharedState| {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM budget_hold WHERE hold_id=?1",
                    [hold_id],
                    |row| row.get::<_, i64>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    };
    assert_eq!(stored_hold(&state), 0, "verdict must not wait for SQLite");
    assert_eq!(clean_marker(&state), 0);

    send(
        &mut stream,
        Frame::build(
            FrameType::Goodbye,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            0,
            Vec::new(),
        )
        .unwrap(),
    )
    .await;
    assert!(matches!(
        served(serving, "owner did not close").await,
        Ok(LoopEnd::Goodbye)
    ));
    assert_eq!(stored_hold(&state), 1);
    assert_eq!(clean_marker(&state), 1);
    assert_eq!(
        ops::budget_release_for_module(&state, json!({"hold_id":hold_id}), "broca")
            .unwrap_err()
            .0,
        "internal"
    );
    drop(state);

    let restarted = open_state_at_store(path).unwrap();
    assert_eq!(clean_marker(&restarted), 0);
    assert_eq!(stored_hold(&restarted), 1);
}

#[test]
fn budget_clean_close_boot_fails_if_consumption_fails_and_keeps_previous_proof() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("budget.db");
    let path = path.to_str().unwrap();
    let state = open_state_at_store(path).unwrap();
    state.close_budget_ledger(true).unwrap();
    assert_eq!(clean_marker(&state), 1);
    state
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_running_marker BEFORE INSERT ON budget_clean_close
         BEGIN SELECT RAISE(ABORT, 'interrupted startup'); END;",
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    drop(state);
    let Err(error) = open_state_at_store(path) else {
        panic!("started without consuming the clean-close proof");
    };
    assert!(
        error
            .to_string()
            .contains("mark budget running: interrupted startup"),
        "{error}"
    );
    let conn = rusqlite::Connection::open(path).unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT clean FROM budget_clean_close WHERE id=1",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
}
