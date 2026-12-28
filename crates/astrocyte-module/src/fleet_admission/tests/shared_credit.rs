use super::*;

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
    route
        .bind(
            7,
            reserved("callosum"),
            &format!("fed-computer:{PEER_FINGERPRINT}"),
            Some(FederatedPeerClass::Computer),
            false,
        )
        .await;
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
