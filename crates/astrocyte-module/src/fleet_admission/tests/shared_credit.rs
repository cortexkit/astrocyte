use super::*;
use astrocyte_core::report::allowances::shared::MAX_PERIODS;
use subc_protocol::{HEADER_LEN, MAX_DELIVERED_FRAME_LEN};

async fn bind_computer(route: &mut ServingRoute) {
    route
        .bind(
            7,
            reserved("callosum"),
            &format!("fed-computer:{PEER_FINGERPRINT}"),
            Some(FederatedPeerClass::Computer),
            false,
        )
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_credit_share_history_parts_are_only_served_to_computer_peers() {
    let mut route = ServingRoute::start().await;
    route
        .bind(
            6,
            reserved("callosum"),
            &format!("fed-app:{PEER_FINGERPRINT}"),
            Some(FederatedPeerClass::App),
            false,
        )
        .await;
    bind_computer(&mut route).await;
    for (params, result) in [
        (
            json!({"v":1,"part":"allowance_calendar","origin":"cortexkit","time_zone":"UTC",
            "spans":[{"last":"2026-01"}]}),
            json!({"periods":[]}),
        ),
        (
            json!({"v":1,"part":"allowance_evidence","origin":"cortexkit","time_zone":"UTC",
            "first":"2026-01","last":"2026-01","credentials":["payer"]}),
            json!({"months":[{"month":"2026-01","entries":[{"credential":"payer","state":"unused"}]}]}),
        ),
    ] {
        let denied = route.call(6, ops::OP_SHARE_READ, &params).await;
        assert_refused(
            &denied,
            "not_permitted",
            "paired apps cannot read peer evidence",
        );
        let served = route.call(7, ops::OP_SHARE_READ, &params).await;
        assert_eq!(served.header.ty, FrameType::Response);
        assert_eq!(
            serde_json::from_slice::<Value>(&served.body).unwrap(),
            json!({"result":result})
        );
    }
    route.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_credit_share_oversize_evidence_refuses_with_exact_body_bytes() {
    let months = [
        "2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06", "2026-07", "2026-08",
        "2026-09", "2026-10", "2026-11", "2026-12", "2027-01", "2027-02",
    ];
    // The references alone fit the credential-byte budget. Entry and reply
    // structure push the full encoded reply over the frame limit.
    let credential = "x".repeat(MAX_DELIVERED_FRAME_LEN / months.len() - 2);
    let params = json!({"v":1,"part":"allowance_evidence","origin":"cortexkit","time_zone":"UTC",
        "first":months[0],"last":months[13],"credentials":[credential]});
    let expected = json!({"months":months.map(|month| json!({"month":month,
        "entries":[{"credential":credential,"state":"unused"}]}))});
    let reply_bytes = serde_json::to_vec(&json!({"result":expected}))
        .unwrap()
        .len();
    assert!(reply_bytes > MAX_DELIVERED_FRAME_LEN);

    let state = test_state();
    assert_eq!(
        ops::dispatch_share_read(&state, params.clone()).unwrap(),
        expected
    );

    let mut route = ServingRoute::start_with(state, LOCAL_BOX).await;
    bind_computer(&mut route).await;
    let reply = route.call(7, ops::OP_SHARE_READ, &params).await;
    assert_refused(
        &reply,
        "reply_too_large",
        "oversized evidence is refused, not truncated",
    );
    let error: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(
        error.detail,
        Some(json!({"reply_bytes":reply_bytes,
        "limit_bytes":MAX_DELIVERED_FRAME_LEN-HEADER_LEN}))
    );
    route.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shared_credit_share_calendar_interval_limit_is_not_a_byte_overflow() {
    let state = test_state();
    let interval_count = i64::try_from(MAX_PERIODS + 1).unwrap();
    state.with_conn(|conn| {
        conn.execute("WITH RECURSIVE counter(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM counter WHERE n < ?1)
            INSERT INTO vault_allowance_history (credential_id,effective_month,amount,unit,recorded_at_ms)
            SELECT printf('payer-%04d', n),'2026-01','1','usd',1 FROM counter", [interval_count])
            .map_err(|error| error.to_string())
    }).unwrap();
    let params = json!({"v":1,"part":"allowance_calendar","origin":"cortexkit","time_zone":"UTC",
        "spans":[{"last":"2026-01"}]});
    let code = "credit_history_too_large";
    let message = "The monthly credit history is too large to combine.";
    assert_eq!(
        ops::dispatch_share_read(&state, params.clone()).unwrap_err(),
        (code.into(), message.into())
    );

    let mut route = ServingRoute::start_with(state, LOCAL_BOX).await;
    bind_computer(&mut route).await;
    let reply = route.call(7, ops::OP_SHARE_READ, &params).await;
    assert_refused(&reply, code, "too many calendar intervals");
    let error: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(error.message, message);
    assert_eq!(error.detail, None);
    route.finish().await;
}
