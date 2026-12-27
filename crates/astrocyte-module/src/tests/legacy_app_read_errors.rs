use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn app_reads_keep_legacy_error_codes_and_messages() {
    let daemon = FakeDaemon::start().await;
    let refresher = IdleRefresher::new();
    let serving = serve_idle(&daemon, Arc::new(test_state()), &refresher);
    let mut stream = daemon.accept_and_ack().await;
    let channel = 8;
    bind_as(&mut stream, channel, 1, Principal::Direct, "desktop").await;

    let cases = [
        (
            ops::OP_REPORT,
            json!({"grouping":[],"grain":"day","timezone":"UTC","from_ms":1}),
            "invalid_range",
            "from_ms and to_ms must be supplied together, with from_ms < to_ms",
        ),
        (
            ops::OP_REPORT,
            json!({"grouping":["task"],"grain":"day","timezone":"UTC"}),
            "dimension_unavailable",
            "dimension 'task' is not available",
        ),
        (
            ops::OP_REPORT,
            json!({"grouping":[],"grain":"day","timezone":"UTC","where":{"model":[]}}),
            "invalid_filter",
            "filter 'model' must contain at least one value",
        ),
        (
            ops::OP_REPORT,
            json!({"grouping":[],"grain":"hour","timezone":"Asia/Kolkata","from_ms":0,"to_ms":1}),
            "hour_timezone_unsupported",
            "hour grain requires whole-hour UTC offsets throughout the range",
        ),
        (
            ops::OP_REPORT,
            json!({"grouping":[],"grain":"day","timezone":"Mars/Olympus"}),
            "invalid_timezone",
            "unknown IANA timezone 'Mars/Olympus'",
        ),
        (
            ops::OP_CHARGE_EXPLAIN,
            json!({"event_id":"missing-event"}),
            "not_found",
            "event 'missing-event' was not found",
        ),
        (
            ops::OP_RUNS_LIST,
            json!({"v":2,"from_ms":0,"to_ms":32 * 86_400_000_i64}),
            "range_too_large",
            "runs request refused: range_too_large",
        ),
        (
            ops::OP_CACHE_SESSIONS,
            json!({"harness":"invented-harness"}),
            "unknown_harness",
            "harness 'invented-harness' is not one of antigravity, claude-code, codex, gemini, \
             kimi, omp, opencode, pi",
        ),
        (
            ops::OP_REPORT,
            json!({"grouping":[],"grain":"day","timezone":"UTC","computers":"fleet"}),
            "fleet_unavailable",
            "Fleet reads are unavailable",
        ),
    ];
    let expected = [
        "invalid_date_range",
        "breakdown_unavailable",
        "filter_empty",
        "hour_offset_unsupported",
        "unknown_time_zone",
        "call_not_found",
        "period_too_long",
        "history_not_supported",
        "combined_read_unavailable",
    ];
    assert_eq!(expected.len(), cases.len());
    for (corr, ((method, params, code, message), cause)) in
        (100..).zip(cases.into_iter().zip(expected))
    {
        let context = format!("{method} {params}");
        send(&mut stream, request_frame(channel, corr, method, params)).await;
        let reply = frame_for(&mut stream, channel, corr).await;
        assert_eq!(reply.header.ty, FrameType::Error, "{context}");
        let body: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body.code, code, "{context}");
        assert_eq!(body.message, message, "{context}");
        let detail = body.detail.expect("missing error detail");
        let causes = cortexkit_causes::Causes::from_detail(&detail).unwrap();
        assert_eq!(causes.first().code, cause, "{context}");
        astrocyte_module::causes::list()
            .allows(causes.first())
            .unwrap();
    }

    drop(stream);
    let _ = served(serving, "serving did not end at EOF").await;
}
