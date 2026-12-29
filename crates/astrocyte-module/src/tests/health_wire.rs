use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn health_check_delivers_causes_beside_the_original_report() {
    let daemon = FakeDaemon::start().await;
    let state = Arc::new(test_state());
    let refresher = IdleRefresher::new();
    let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
    let mut stream = daemon.accept_and_ack().await;

    for corr in [1, 2, 3] {
        if corr == 2 {
            // The idle refresher has not yet read Model Runner. Record its first
            // successful read and publish the resulting health snapshot.
            let updated = state
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE source_runtime SET last_success_ms=?1 WHERE source_key='broca'",
                        [now_ms()],
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap();
            assert_eq!(updated, 1);
            state.publish_desired(state.desired_config(), 1);
        } else if corr == 3 {
            managed_settings::record_apply_failure(&state, "operator-only detail".into());
        }
        send(
            &mut stream,
            control_request(corr, br#"{"op":"health.check"}"#.to_vec()),
        )
        .await;
        let frame = frame_for(&mut stream, 0, corr).await;
        assert_eq!(frame.header.ty, FrameType::Response);
        let mut wire: Value = serde_json::from_slice(&frame.body).unwrap();
        let answer: HealthAnswer = serde_json::from_slice(&frame.body).unwrap();
        let (report, causes) = answer.into_parts();
        if corr == 1 {
            assert_eq!(causes.unwrap().first().code, "records_late");
            assert_eq!(wire["causes"][0]["values"]["module"]["id"], "broca");
        } else if corr == 2 {
            assert_eq!(wire["status"], "ok");
            assert!(causes.is_none(), "{wire}");
            assert!(wire.get("causes").is_none());
        } else {
            let causes = causes.unwrap();
            assert_eq!(causes.first().code, "settings_not_applied");
            assert_eq!(wire["causes"], json!(causes));
            assert!(wire["detail"]
                .as_str()
                .unwrap()
                .contains("operator-only detail"));
            assert!(!wire["causes"].to_string().contains("operator-only detail"));
            assert_eq!(wire["status"], "degraded");
            assert!(wire["summary"].is_string());
        }
        wire.as_object_mut().unwrap().remove("causes");
        assert_eq!(wire, json!(HealthAnswer::new(report)));
    }
    drop(stream);
    let _ = served(serving, "serving did not end at EOF").await;
}
