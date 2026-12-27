use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn budget_unsettled_requires_this_routes_exact_declaration() {
    let state = Arc::new(test_state());
    let mut desired = config::default_desired().config;
    desired.spend_limits = serde_json::from_value(json!({"overall":{"day_usd":5}})).unwrap();
    state.publish_desired(desired, 1);
    let daemon = FakeDaemon::start().await;
    let refresher = IdleRefresher::new();
    let serving = serve_idle(&daemon, state.clone(), &refresher);
    let mut stream = daemon.accept_and_ack().await;
    for (channel, caps) in [
        (5, json!(["limits-known/v1", "open-spend-limit/v1"])),
        (6, json!(["spending-unsettled/v1"])),
        (7, json!(["spending-unsettled/v10"])),
        (
            8,
            json!([
                "spending-unsettled/v1",
                "limits-known/v1",
                "open-spend-limit/v1"
            ]),
        ),
    ] {
        let body = bind_body_as(channel, 1, None, thalamus_harness(), "fixture-transport");
        let mut bind: Value = serde_json::from_slice(&body).unwrap();
        bind["consumer_capabilities"] = caps;
        let corr = u64::from(channel);
        send(
            &mut stream,
            control_request(corr, serde_json::to_vec(&bind).unwrap()),
        )
        .await;
        assert_eq!(
            frame_for(&mut stream, 0, corr).await.header.ty,
            FrameType::Response
        );
    }
    let ask = json!({"kind":"model","request_id":"waiting","est_cost_nanos":1_000_000_000});
    for (channel, corr) in [(6, 20), (5, 21), (8, 22), (7, 23), (6, 24)] {
        send(
            &mut stream,
            request_frame(channel, corr, ops::OP_VERDICT, ask.clone()),
        )
        .await;
        let reply = answer_of(&frame_for(&mut stream, channel, corr).await);
        if matches!(channel, 6 | 8) {
            assert_eq!(reply, json!({"decision":"wait","retry_after_ms":1000}));
        } else {
            assert_eq!(reply["decision"], "refuse");
            assert!(reply.get("retry_after_ms").is_none());
        }
    }
    astrocyte_module::hydrate_startup(&state);
    let mut previous = None;
    for (channel, corr) in [(8, 25), (5, 26), (6, 27)] {
        send(
            &mut stream,
            request_frame(channel, corr, ops::OP_VERDICT, ask.clone()),
        )
        .await;
        let reply = answer_of(&frame_for(&mut stream, channel, corr).await);
        assert_eq!(reply["decision"], "allow");
        let id = reply["hold_id"].as_str().unwrap().to_owned();
        if let Some(first) = previous.replace(id.clone()) {
            assert_eq!(id, first);
        }
    }
    drop(stream);
    let _ = served(serving, "serving did not end at EOF").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn budget_reserved_amount_depends_only_on_the_asking_route() {
    let state = Arc::new(test_state());
    let mut desired = config::default_desired().config;
    desired.spend_limits = serde_json::from_value(json!({"overall":{"day_usd":5}})).unwrap();
    state.publish_desired(desired, 1);
    astrocyte_module::hydrate_startup(&state);
    let daemon = FakeDaemon::start().await;
    let refresher = IdleRefresher::new();
    let serving = serve_idle(&daemon, state.clone(), &refresher);
    let mut stream = daemon.accept_and_ack().await;

    // Same spender on independent routes. A different or future
    // capability is not an agreement to accept additional limit fields.
    for (channel, caps) in [
        (5, None),
        (6, Some(json!(["causes/v1", "open-spend-limit/v1"]))),
        (7, Some(json!(["open-spend-limit/v10", "limits-known/v10"]))),
        (8, Some(json!(["limits-known/v1"]))),
        (9, Some(json!(["limits-known/v1", "open-spend-limit/v1"]))),
    ] {
        let body = bind_body_as(channel, 1, None, thalamus_harness(), "fixture-transport");
        let mut bind: Value = serde_json::from_slice(&body).unwrap();
        if let Some(caps) = caps {
            bind["consumer_capabilities"] = caps;
        }
        let corr = u64::from(channel);
        send(
            &mut stream,
            control_request(corr, serde_json::to_vec(&bind).unwrap()),
        )
        .await;
        assert_eq!(
            frame_for(&mut stream, 0, corr).await.header.ty,
            FrameType::Response
        );
    }
    let ask = |id: &str, amount: u64| {
        json!({
            "request_id":id,"kind":"model","est_cost_nanos":amount,
            "project_id":"fixture-project","agent_id":"fixture-agent"
        })
    };
    send(
        &mut stream,
        request_frame(5, 10, ops::OP_VERDICT, ask("reserved", 1_800_000_000)),
    )
    .await;
    let granted = answer_of(&frame_for(&mut stream, 5, 10).await);
    assert_eq!(granted["decision"], "allow");
    assert!(granted["hold_id"].is_string());
    assert!(granted.get("limits").is_none());
    for channel in [8, 6, 9, 7, 5] {
        let corr = u64::from(channel) + 100;
        send(
            &mut stream,
            request_frame(
                channel,
                corr,
                ops::OP_VERDICT,
                ask("reserved", 1_800_000_000),
            ),
        )
        .await;
        let frame = frame_for(&mut stream, channel, corr).await;
        let mut reply = answer_of(&frame);
        check_allow(
            &frame.body,
            matches!(channel, 8 | 9).then_some(cortexkit_role_budget::Limits::Set),
        );
        let word = reply.as_object_mut().unwrap().remove("limits");
        assert_eq!(word, matches!(channel, 8 | 9).then(|| json!("set")));
        assert_eq!(reply, granted);
    }
    let mut previous = None;
    for (channel, corr) in [
        (5, 11),
        (6, 12),
        (7, 13),
        (6, 14),
        (5, 15),
        (8, 16),
        (9, 17),
    ] {
        let request = ask("refused", 4_000_000_000);
        send(
            &mut stream,
            request_frame(channel, corr, ops::OP_VERDICT, request),
        )
        .await;
        let mut reply = answer_of(&frame_for(&mut stream, channel, corr).await);
        assert_eq!(reply["decision"], "refuse");
        assert!(reply.get("limits").is_none());
        assert_eq!(reply["limit"]["spent_nanos"], 1_800_000_000);
        let held = reply["limit"].as_object_mut().unwrap().remove("held_nanos");
        assert_eq!(held, matches!(channel, 6 | 9).then(|| json!(1_800_000_000)));
        if let Some(last) = previous.replace(reply.clone()) {
            assert_eq!(reply, last);
        }
    }
    // A replay retains its hold, not the settings that held when it was placed.
    managed_settings::apply(&state, json!({})).unwrap();
    state.confirm_limit_settings(true);
    send(
        &mut stream,
        request_frame(8, 18, ops::OP_VERDICT, ask("reserved", 1_800_000_000)),
    )
    .await;
    let frame = frame_for(&mut stream, 8, 18).await;
    let mut reply = answer_of(&frame);
    check_allow(&frame.body, Some(cortexkit_role_budget::Limits::None));
    assert_eq!(
        reply.as_object_mut().unwrap().remove("limits"),
        Some(json!("none"))
    );
    assert_eq!(reply, granted);
    drop(stream);
    let _ = served(serving, "serving did not end at EOF").await;
}

fn check_allow(body: &[u8], expected: Option<cortexkit_role_budget::Limits>) {
    use cortexkit_role_budget::{
        decode_verdict_reply_with_limits, encode_verdict_reply_with_limits, Verdict,
    };
    let (verdict, limits) = decode_verdict_reply_with_limits(body).unwrap();
    assert!(matches!(verdict, Verdict::Allow { .. }));
    assert_eq!(limits, expected);
    let encoded = encode_verdict_reply_with_limits(&verdict, limits.as_ref()).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(body).unwrap(),
        serde_json::from_slice::<Value>(&encoded).unwrap()
    );
}
