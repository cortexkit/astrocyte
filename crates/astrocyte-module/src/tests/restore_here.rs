use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn restore_here_requires_a_local_direct_caller() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(test_support::leased_test_state(&directory));
    let daemon = FakeDaemon::start().await;
    let refresher = IdleRefresher::new();
    let serving = serve_idle(&daemon, state, &refresher);
    let mut stream = daemon.accept_and_ack().await;
    for (channel, principal, harness) in [
        (8, Principal::Direct, "local"),
        (
            9,
            Principal::Reserved {
                module_id: "callosum".into(),
            },
            "fed-app:example",
        ),
        (
            10,
            Principal::Reserved {
                module_id: "broca".into(),
            },
            "local",
        ),
    ] {
        bind_as(&mut stream, channel, u64::from(channel), principal, harness).await;
        send(
            &mut stream,
            request_frame(channel, 100, ops::OP_RESTORE_HERE, json!({})),
        )
        .await;
        let reply = frame_for(&mut stream, channel, 100).await;
        if channel == 8 {
            assert_eq!(reply.header.ty, FrameType::Response);
            assert_eq!(
                serde_json::from_slice::<Value>(&reply.body).unwrap(),
                json!({"result":{"here_now":[]}})
            );
        } else {
            assert_eq!(refusal_code_of(&reply), "not_permitted");
        }
    }
    drop(stream);
    let _ = served(serving, "serving did not end at EOF").await;
    assert_flow_read_refused(ops::OP_RESTORE_HERE, Principal::Direct).await;
}
