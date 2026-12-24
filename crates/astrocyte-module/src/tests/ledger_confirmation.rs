use super::*;

struct ConfirmationRig {
    state: Arc<SharedState>,
    stream: TcpStream,
    serving: tokio::task::JoinHandle<()>,
    _daemon: FakeDaemon,
}

impl ConfirmationRig {
    async fn start(required: bool, advertise_confirmation: bool) -> Self {
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let handler = AstrocyteHandler {
            module_id: DEFAULT_MODULE_ID.into(),
            shutdown: None,
            state: Arc::clone(&state),
            routes: RouteBinds::default(),
            connection_end: Arc::new(Mutex::new(None)),
            subscriptions_stopping: tokio::sync::watch::channel(false).0,
            confirmation_required: required,
        };
        let path = daemon.config.connection_file_path.clone();
        let declaration = manifest(DEFAULT_MODULE_ID);
        let serving = tokio::spawn(async move {
            ServeOptions::default()
                .serve_with(&path, declaration, handler)
                .await
                .unwrap();
        });
        let (mut stream, _) = daemon.accept().await;
        let mut ack = hello_ack();
        let mut body: Value = serde_json::from_slice(&ack.body).unwrap();
        if advertise_confirmation {
            body["subc_ops"] = json!(["operator.confirm"]);
        }
        ack.body = serde_json::to_vec(&body).unwrap();
        // Rebuild after changing the body so the wire header has the right length.
        send(
            &mut stream,
            route_frame(FrameType::HelloAck, 0, 0, 1, ack.body),
        )
        .await;
        bind_as(&mut stream, 5, 1, Principal::Direct, "h").await;
        Self {
            state,
            stream,
            serving,
            _daemon: daemon,
        }
    }

    async fn finish(self) {
        drop(self.stream);
        tokio::time::timeout(HANG_GUARD, self.serving)
            .await
            .expect("confirmation test serving did not end at EOF")
            .unwrap();
    }
}

fn subscription_params(account: &str) -> Value {
    json!({"account_ref": account, "provider": "provider", "plan_name": "plan",
        "recurring_cost_minor": 100, "currency": "USD", "amount_exponent": 2,
        "period": "month", "effective_from": 1})
}

fn subscription_rows(state: &SharedState) -> Vec<(String, i64)> {
    state
        .with_conn(|conn| {
            let mut query = conn
                .prepare("SELECT account_ref, recurring_cost_minor FROM account_subscription ORDER BY account_ref")
                .map_err(|e| e.to_string())?;
            let rows = query
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .map_err(|e| e.to_string())?;
            rows.collect::<Result<_, _>>().map_err(|e| e.to_string())
        })
        .unwrap()
}

// Compare every stored value, not just row counts: refusals must not change money
// or existing rows, nor append audit or redelivery rows.
fn store_snapshot(state: &SharedState) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
    state
        .with_conn(|conn| {
            let tables = conn
                .prepare("SELECT name FROM sqlite_schema WHERE type = 'table' ORDER BY name")
                .map_err(|e| e.to_string())?
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| e.to_string())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            tables
                .into_iter()
                .map(|table| {
                    let mut query = conn
                        .prepare(&format!("SELECT * FROM \"{}\"", table.replace('"', "\"\"")))
                        .map_err(|e| e.to_string())?;
                    let columns = query.column_count();
                    let values = query
                        .query_map([], |row| {
                            (0..columns).map(|column| row.get(column)).collect()
                        })
                        .map_err(|e| e.to_string())?
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| e.to_string())?;
                    Ok((table, values))
                })
                .collect()
        })
        .unwrap()
}

fn assert_route_response(frame: &Frame, channel: u16, corr: u64) {
    assert_eq!(
        frame.header.channel, channel,
        "unexpected prompt: {frame:?}"
    );
    assert_eq!(frame.header.corr, corr);
    assert_eq!(frame.header.ty, FrameType::Response, "{frame:?}");
}

async fn expect_confirmation(stream: &mut TcpStream, method: &str, target: &str) -> Frame {
    let frame = next_frame(stream).await;
    assert_eq!(
        frame.header.channel, 0,
        "write dispatched without confirmation"
    );
    assert_eq!(frame.header.ty, FrameType::Request);
    let body: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(body["op"], "operator.confirm");
    assert_eq!(body["kind"], "operation");
    assert_eq!(body["operation"], method);
    assert_eq!(body["route_channel"], 5);
    assert_eq!(body["route_epoch"], 1);
    let summary = body["summary"].as_str().unwrap();
    assert!(summary.contains(target), "{summary}");
    assert!(summary.chars().count() <= 200, "{summary}");
    frame
}

#[tokio::test(flavor = "multi_thread")]
async fn ledger_confirmation_off_direct_write_is_unprompted() {
    let mut rig = ConfirmationRig::start(false, true).await;
    send(
        &mut rig.stream,
        request_frame(
            5,
            10,
            ops::OP_SUBSCRIPTION_SET,
            subscription_params("off-account"),
        ),
    )
    .await;
    assert_route_response(&next_frame(&mut rig.stream).await, 5, 10);
    assert_eq!(
        subscription_rows(&rig.state),
        vec![("off-account".into(), 100)]
    );
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ledger_confirmation_approved_dispatches_each_write_without_holding_writer() {
    let mut rig = ConfirmationRig::start(true, true).await;
    bind_as(
        &mut rig.stream,
        6,
        2,
        Principal::Reserved {
            module_id: "peer".into(),
        },
        "peer",
    )
    .await;
    for (corr, account) in [(10, "confirmed-a"), (11, "confirmed-b")] {
        send(
            &mut rig.stream,
            request_frame(
                5,
                corr,
                ops::OP_SUBSCRIPTION_SET,
                subscription_params(account),
            ),
        )
        .await;
        let prompt = expect_confirmation(&mut rig.stream, ops::OP_SUBSCRIPTION_SET, account).await;
        assert!(!subscription_rows(&rig.state)
            .iter()
            .any(|(key, _)| key == account));
        // A module write completes while the person's direct write is waiting.
        // It goes through the real lock that serializes ledger writes and the
        // real store transaction, so it shows the waiting write holds neither.
        let peer_account = format!("peer-{corr}");
        send(
            &mut rig.stream,
            request_frame(
                6,
                corr,
                ops::OP_SUBSCRIPTION_SET,
                subscription_params(&peer_account),
            ),
        )
        .await;
        assert_route_response(&next_frame(&mut rig.stream).await, 6, corr);
        assert!(subscription_rows(&rig.state).contains(&(peer_account, 100)));
        send(
            &mut rig.stream,
            route_frame(
                FrameType::Response,
                0,
                0,
                prompt.header.corr,
                serde_json::to_vec(&json!({"op": "operator.confirm", "outcome": "confirmed"}))
                    .unwrap(),
            ),
        )
        .await;
        assert_route_response(&next_frame(&mut rig.stream).await, 5, corr);
        assert!(subscription_rows(&rig.state).contains(&(account.into(), 100)));
    }
    assert_eq!(subscription_rows(&rig.state).len(), 4);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ledger_confirmation_refusal_or_failure_leaves_store_unchanged() {
    let mut rig = ConfirmationRig::start(true, true).await;
    let before = store_snapshot(&rig.state);
    for (index, (code, detail, sentence)) in [
        ("operator_declined", Value::Null, "declined the write"),
        (
            "operator_declined",
            json!({"reason": "backoff", "retry_after_ms": 5_000}),
            "a recent decline",
        ),
        (
            "operator_presence_unavailable",
            Value::Null,
            "didn't complete.",
        ),
        (
            "operator_presence_unavailable",
            json!({"reason": "timeout"}),
            "didn't complete in time",
        ),
        (
            "operator_presence_unavailable",
            json!({"reason": "unsupported_platform"}),
            "can't show the Verify it's you prompt",
        ),
        (
            "operator_presence_unavailable",
            json!({"reason": "account_without_password"}),
            "password",
        ),
        (
            "operator_presence_unavailable",
            json!({"reason": "app_only"}),
            "only from the Alfonso app",
        ),
        (
            "operator_summary_invalid",
            Value::Null,
            "summary is invalid",
        ),
        (
            "operator_request_not_permitted",
            Value::Null,
            "not permitted for this route",
        ),
        ("unsupported_control_frame", Value::Null, "does not support"),
        ("unknown_failure", Value::Null, "didn't complete."),
        ("malformed_reply", Value::Null, "lost the connection"),
    ]
    .into_iter()
    .enumerate()
    {
        let corr = 10 + u64::try_from(index).unwrap();
        send(
            &mut rig.stream,
            request_frame(
                5,
                corr,
                ops::OP_SUBSCRIPTION_SET,
                subscription_params("refused-account"),
            ),
        )
        .await;
        let prompt =
            expect_confirmation(&mut rig.stream, ops::OP_SUBSCRIPTION_SET, "refused-account").await;
        let (ty, body) = if code == "malformed_reply" {
            (FrameType::Response, json!({"confirmed": "not a boolean"}))
        } else {
            (
                FrameType::Error,
                json!({"code": code, "message": "SECRET_DAEMON_DETAIL", "detail": detail}),
            )
        };
        send(
            &mut rig.stream,
            route_frame(
                ty,
                0,
                0,
                prompt.header.corr,
                serde_json::to_vec(&body).unwrap(),
            ),
        )
        .await;
        let reply = next_frame(&mut rig.stream).await;
        assert_eq!(reply.header.channel, 5);
        assert_eq!(reply.header.corr, corr);
        assert_eq!(refusal_code_of(&reply), "operator_confirmation_refused");
        let error: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
        assert!(!error.message.contains("SECRET_DAEMON_DETAIL"));
        assert!(error.message.starts_with("The ledger wasn't changed: "));
        assert!(error.message.contains(sentence), "{error:?}");
        assert_eq!(store_snapshot(&rig.state), before, "{code}");
    }
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ledger_confirmation_module_write_never_prompts() {
    let mut rig = ConfirmationRig::start(true, true).await;
    bind_as(
        &mut rig.stream,
        6,
        2,
        Principal::Reserved {
            module_id: "peer".into(),
        },
        "peer",
    )
    .await;
    send(
        &mut rig.stream,
        request_frame(
            6,
            10,
            ops::OP_SUBSCRIPTION_SET,
            subscription_params("module-account"),
        ),
    )
    .await;
    assert_route_response(&next_frame(&mut rig.stream).await, 6, 10);

    assert_eq!(
        subscription_rows(&rig.state),
        vec![("module-account".into(), 100)]
    );
    rig.finish().await;
}

/// Neither a paired device behind Connected Devices nor a caller the daemon
/// couldn't identify may change the ledger or a budget, and nobody is asked.
#[tokio::test(flavor = "multi_thread")]
async fn ledger_confirmation_relayed_and_unidentified_writes_are_refused() {
    let mut rig = ConfirmationRig::start(true, true).await;
    let callosum = Principal::Reserved {
        module_id: "callosum".into(),
    };
    let phone = "fed-phone:0123456789abcdef0123456789abcdef";
    let desktop = "fed-app:fedcba9876543210fedcba9876543210";
    bind_as(&mut rig.stream, 6, 2, callosum.clone(), phone).await;
    bind_as(&mut rig.stream, 7, 3, callosum.clone(), desktop).await;
    bind_as(&mut rig.stream, 8, 4, callosum, "callosum").await;
    bind_as(&mut rig.stream, 9, 5, Principal::Unverified, "h").await;
    // A bind without any principal, as a daemon that stamps none would send it.
    let mut unstamped: Value = serde_json::from_slice(&bind_body(10, 1, None)).unwrap();
    assert!(unstamped
        .as_object_mut()
        .unwrap()
        .remove("principal")
        .is_some());
    send(
        &mut rig.stream,
        control_request(6, serde_json::to_vec(&unstamped).unwrap()),
    )
    .await;
    let bound = frame_for(&mut rig.stream, 0, 6).await;
    assert_eq!(bound.header.ty, FrameType::Response, "route.bind refused");
    let before = store_snapshot(&rig.state);
    let mut corr = 20;
    for channel in 6..=10 {
        for method in ops::LEDGER_WRITE_OPERATIONS.into_iter().chain([
            ops::OP_VERDICT,
            ops::OP_BUDGET_RELEASE,
            ops::OP_BUDGET_WITHDRAW,
        ]) {
            corr += 1;
            send(
                &mut rig.stream,
                request_frame(channel, corr, method, subscription_params("relayed")),
            )
            .await;
            let reply = next_frame(&mut rig.stream).await;
            assert_eq!(
                (reply.header.channel, reply.header.corr),
                (channel, corr),
                "{method} asked the person or got no answer"
            );
            assert_eq!(refusal_code_of(&reply), "not_permitted", "{method}");
        }
    }
    assert_eq!(store_snapshot(&rig.state), before);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ledger_confirmation_direct_read_never_prompts() {
    let mut rig = ConfirmationRig::start(true, true).await;
    let before = store_snapshot(&rig.state);
    send(
        &mut rig.stream,
        request_frame(
            5,
            11,
            ops::OP_REPORT,
            json!({"grouping": [], "grain": "day", "timezone": "UTC"}),
        ),
    )
    .await;
    let read = next_frame(&mut rig.stream).await;
    assert_route_response(&read, 5, 11);
    assert!(answer_of(&read).is_object());
    assert_eq!(store_snapshot(&rig.state), before);
    rig.finish().await;
}

#[test]
fn ledger_confirmation_manifest_declares_only_the_routine_writes() {
    // Only writes the person can undo in the app with another write may skip
    // the trusted app's prompt. Edits to recorded spending stay prompted.
    let declaration = manifest(DEFAULT_MODULE_ID);
    let names = declaration
        .confirm_operations
        .expect("confirm_operations must be declared");
    assert_eq!(names.len(), 3);
    assert_eq!(
        names.into_iter().collect::<std::collections::BTreeSet<_>>(),
        std::collections::BTreeSet::from(
            [
                "spend.subscription.set",
                "spend.subscription.close",
                "spend.multiplier.recompute",
            ]
            .map(str::to_string)
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn ledger_confirmation_all_nine_writes_say_what_they_change_without_secrets() {
    let mut rig = ConfirmationRig::start(true, true).await;
    let before = store_snapshot(&rig.state);
    let cases = [
        (
            "spend.event.ingest",
            json!({"producer": "p", "producer_ref": "r", "charge_basis": "unknown", "auth_selection": "SECRET"}),
            "add a call to your recorded spending, reported by p as r",
        ),
        (
            "spend.correction.ingest",
            json!({"correction_id": "c", "event_id": "e", "currency": "USD", "amount_nanos": 100, "reason": "refund", "occurred_at_ms": 1, "note": "SECRET"}),
            "change the recorded cost of call e by 0.0000001 USD",
        ),
        (
            "spend.chargeability.settle",
            json!({"event_id": "e", "to_state": "written_off", "reason": "SECRET"}),
            "mark call e as written off",
        ),
        (
            "spend.statement.import",
            json!({"path": "SECRET", "provider": "provider", "account_ref": "account", "period_start": 1, "period_end": 2, "amount_exponent": 2, "currency": "USD"}),
            "import a statement of provider, account account",
        ),
        (
            "spend.subscription.set",
            subscription_params("account"),
            "add a plan that you pay for: provider plan, 1.00 USD per month, account account",
        ),
        (
            "spend.subscription.close",
            json!({"provider": "provider", "account_ref": "account", "effective_to": 2}),
            "end a plan that was entered by hand: provider, account account",
        ),
        (
            "spend.event.reprice",
            json!({"event_id": "e"}),
            "work out the price of call e again",
        ),
        (
            "spend.basis.correct",
            json!({"event_id": "e", "corrected_basis": "unknown", "reason": "SECRET"}),
            "count call e as paid in an unknown way",
        ),
        (
            "spend.multiplier.recompute",
            json!({"observation_day": "2026-07-10", "quota_provider": "provider"}),
            "measure again what provider plans were worth on 2026-07-10",
        ),
    ];
    for (index, (method, params, target)) in cases.into_iter().enumerate() {
        let corr = 10 + u64::try_from(index).unwrap();
        send(&mut rig.stream, request_frame(5, corr, method, params)).await;
        let prompt = expect_confirmation(&mut rig.stream, method, target).await;
        let body: Value = serde_json::from_slice(&prompt.body).unwrap();
        assert_eq!(body["summary"], target);
        assert!(!body["summary"].as_str().unwrap().contains("SECRET"));
        send(
            &mut rig.stream,
            route_frame(
                FrameType::Error,
                0,
                0,
                prompt.header.corr,
                serde_json::to_vec(&json!({"code": "operator_declined", "message": "declined"}))
                    .unwrap(),
            ),
        )
        .await;
        let reply = next_frame(&mut rig.stream).await;
        assert_eq!(reply.header.channel, 5);
        assert_eq!(reply.header.corr, corr);
        assert_eq!(refusal_code_of(&reply), "operator_confirmation_refused");
        assert_eq!(store_snapshot(&rig.state), before, "{method}");
    }
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ledger_confirmation_unavailable_daemon_refuses_without_a_write() {
    let mut rig = ConfirmationRig::start(true, false).await;
    let before = store_snapshot(&rig.state);
    send(
        &mut rig.stream,
        request_frame(
            5,
            10,
            ops::OP_SUBSCRIPTION_SET,
            subscription_params("unavailable"),
        ),
    )
    .await;
    let reply = next_frame(&mut rig.stream).await;
    assert_eq!(reply.header.channel, 5);
    assert_eq!(reply.header.corr, 10);
    assert_eq!(refusal_code_of(&reply), "operator_confirmation_refused");
    let error: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
    assert!(error.message.contains("does not support"));
    assert_eq!(store_snapshot(&rig.state), before);
    rig.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn ledger_confirmation_enabled_flow_write_keeps_existing_refusal() {
    let mut rig = ConfirmationRig::start(true, true).await;
    send(
        &mut rig.stream,
        control_request(2, bind_body(6, 1, Some("flow-a"))),
    )
    .await;
    assert_route_response(&next_frame(&mut rig.stream).await, 0, 2);
    let before = store_snapshot(&rig.state);
    send(
        &mut rig.stream,
        request_frame(
            6,
            10,
            ops::OP_SUBSCRIPTION_SET,
            subscription_params("flow-account"),
        ),
    )
    .await;
    let reply = next_frame(&mut rig.stream).await;
    assert_eq!(reply.header.channel, 6);
    assert_eq!(refusal_code_of(&reply), "flow_scopes_unsupported");
    assert_eq!(store_snapshot(&rig.state), before);
    rig.finish().await;
}

#[test]
fn ledger_confirmation_summary_bounds_unicode_and_preserves_both_target_parts() {
    let params = json!({"provider": format!("p\n{}", "供".repeat(200)), "account_ref": "賬".repeat(200),
        "plan_name": "名".repeat(200), "currency": "幣".repeat(200), "period": "期".repeat(200),
        "recurring_cost_minor": i64::MIN, "amount_exponent": 9});
    let summary = ledger_write_summary(&RouteRequest {
        method: ops::OP_SUBSCRIPTION_SET.into(),
        params,
    });
    assert!(summary.starts_with("add a plan that you pay for: p 供"));
    assert!(summary.contains(", account 賬"));
    assert!(
        summary.ends_with('…'),
        "{} {summary}",
        summary.chars().count()
    );
    assert!(!summary.contains('\n'));
    assert!(summary.chars().count() <= 200);
}

#[test]
fn ledger_confirmation_summary_says_amounts_and_payers_in_words() {
    let summary = |method: &str, params: Value| {
        ledger_write_summary(&RouteRequest {
            method: method.into(),
            params,
        })
    };
    for (nanos, amount) in [
        (json!(-3_500_000_000_i64), "-3.50 USD"),
        (json!(0), "0.00 USD"),
        (json!(-1), "-0.000000001 USD"),
        (json!(1_234_000_000_000_i64), "1234.00 USD"),
        (json!("12"), "(no amount) USD"),
    ] {
        assert_eq!(
            summary(
                ops::OP_CORRECTION_INGEST,
                json!({"event_id": "e", "currency": "USD", "amount_nanos": nanos})
            ),
            format!("change the recorded cost of call e by {amount}")
        );
    }
    for (basis, words) in [
        ("metered_api", "pay per use"),
        ("subscription_included", "covered by a plan"),
        ("unknown", "paid in an unknown way"),
    ] {
        assert_eq!(
            summary(
                ops::OP_BASIS_CORRECT,
                json!({"event_id": "e", "corrected_basis": basis})
            ),
            format!("count call e as {words}")
        );
    }
    assert_eq!(
        summary(
            ops::OP_SUBSCRIPTION_SET,
            json!({"provider": "p", "plan_name": "n", "recurring_cost_minor": 200, "amount_exponent": 0,
                "currency": "JPY", "period": "year", "account_ref": "a"})
        ),
        "add a plan that you pay for: p n, 200.00 JPY per year, account a"
    );
    assert_eq!(
        summary(
            ops::OP_MULTIPLIER_RECOMPUTE,
            json!({"observation_day": "2026-07-10"})
        ),
        "measure again what all plans were worth on 2026-07-10"
    );
    assert_eq!(
        summary(ops::OP_EVENT_INGEST, json!({"producer_ref": 7})),
        "add a call to your recorded spending, reported by (not given) as (not given)"
    );
}

/// The person is asked in words, so a new write needs a sentence of its own.
#[test]
fn ledger_confirmation_every_write_has_a_sentence() {
    for method in ops::LEDGER_WRITE_OPERATIONS {
        let summary = ledger_write_summary(&RouteRequest {
            method: method.into(),
            params: json!({}),
        });
        assert!(!summary.contains(method), "{summary}");
    }
}

// Every serving fixture injects its own policy, so only this test notices when
// the shipped program stops asking the person.
#[test]
fn ledger_confirmation_is_on_in_the_shipped_program() {
    assert!(ledger_write_confirmation_required());
}
