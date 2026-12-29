use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn step_hosts_are_not_served_to_flows() {
    assert_flow_read_refused(ops::OP_STEPS_HOSTS, Principal::Direct).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn step_hosts_check_the_bind_before_serving_a_result() {
    let state = Arc::new(test_state());
    let daemon = FakeDaemon::start().await;
    let refresher = IdleRefresher::new();
    let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
    let mut stream = daemon.accept_and_ack().await;
    record_now(&state, "hosted-chat", "step-1").await;
    let changes = state.with_conn(|conn| Ok(conn.total_changes())).unwrap();
    let callosum = || Principal::Reserved {
        module_id: "callosum".into(),
    };
    let desktop = "fed-app:0123456789abcdef0123456789abcdef";
    for (channel, principal, harness, allowed) in [
        (5, Principal::Direct, "local-app", true),
        (6, callosum(), desktop, true),
        (
            7,
            callosum(),
            "fed-sim:0123456789abcdef0123456789abcdef",
            false,
        ),
        (
            8,
            callosum(),
            "fed-computer:0123456789abcdef0123456789abcdef",
            false,
        ),
        (
            9,
            Principal::Reserved {
                module_id: "prefrontal".into(),
            },
            desktop,
            false,
        ),
    ] {
        bind_as(&mut stream, channel, u64::from(channel), principal, harness).await;
        send(
            &mut stream,
            request_frame(
                channel,
                20,
                ops::OP_STEPS_HOSTS,
                json!({"session":"hosted-chat"}),
            ),
        )
        .await;
        let reply = frame_for(&mut stream, channel, 20).await;
        if allowed {
            assert_eq!(reply.header.ty, FrameType::Response);
            let through =
                astrocyte_core::step_feed::encode_cursor(state.step_feed().through().unwrap());
            assert_eq!(
                serde_json::from_slice::<Value>(&reply.body).unwrap(),
                json!({
                    "result": {"through":through,"live":["pi"],"history":["pi"]}
                })
            );
        } else {
            assert_eq!(refusal_code_of(&reply), "not_permitted");
        }
    }
    assert_eq!(
        state.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
        changes
    );
    drop(stream);
    let _ = served(serving, "serving did not end at EOF").await;
}
