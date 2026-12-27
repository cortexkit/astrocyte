use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn overview_is_served_on_desktop_routes_but_not_phones_flows_or_computers() {
    use FederatedPeerClass::{App, Computer, Phone};

    let mut route = ServingRoute::start().await;
    let app = format!("fed-app:{PEER_FINGERPRINT}");
    let phone = format!("fed-phone:{PEER_FINGERPRINT}");
    let peer = format!("fed-computer:{PEER_FINGERPRINT}");
    let params = json!({
        "timezone":"UTC", "grain":"day", "split":"model", "lists":["provider"],
        "current":{"from_ms":4,"to_ms":5,"compare_to_ms":5},
        "previous":{"from_ms":2,"to_ms":3,"compare_to_ms":2},
    });
    route.bind(5, Principal::Direct, "local", None, false).await;
    route
        .bind(6, reserved("callosum"), &app, Some(App), false)
        .await;
    for channel in [5, 6] {
        let reply = route.call(channel, ops::OP_OVERVIEW, &params).await;
        assert_eq!(reply.header.ty, FrameType::Response);
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["result"]["current"]["rows"], json!([]));
        assert_eq!(body["result"]["lists"]["provider"]["rows"], json!([]));
        assert!(body["result"].get("computers").is_none());
    }

    for (channel, harness, class, flow, code) in [
        (7, &phone, Some(Phone), false, "not_permitted"),
        (8, &app, Some(Phone), false, "not_permitted"),
        (9, &peer, Some(Computer), false, "not_permitted"),
        (10, &app, Some(App), true, "flow_scopes_unsupported"),
    ] {
        route
            .bind(channel, reserved("callosum"), harness, class, flow)
            .await;
        let reply = route.call(channel, ops::OP_OVERVIEW, &params).await;
        assert_refused(&reply, code, harness);
    }

    route.bind(11, Principal::Direct, "local", None, true).await;
    let reply = route.call(11, ops::OP_OVERVIEW, &params).await;
    assert_refused(&reply, "flow_scopes_unsupported", "local flow");

    let mut share = params;
    share["v"] = json!(1);
    share["part"] = json!("overview");
    share["now_ms"] = json!(500);
    share["where"] = json!({"origin":["cortexkit"]});
    for channel in [5, 6, 7] {
        let reply = route.call(channel, ops::OP_SHARE_READ, &share).await;
        assert_refused(
            &reply,
            "not_permitted",
            "only a paired computer may read the share",
        );
    }
    let reply = route.call(9, ops::OP_SHARE_READ, &share).await;
    assert_eq!(reply.header.ty, FrameType::Response);
    let body: Value = serde_json::from_slice(&reply.body).unwrap();
    let encoded = body["result"]["overview_v1"]
        .as_str()
        .expect("overview share result must contain an overview_v1 string");
    assert_eq!(body, json!({"result":{"overview_v1":encoded}}));
    let part = astrocyte_core::report::overview::OverviewPart::decode_compact(encoded).unwrap();
    assert_eq!(part.now_ms, 500);
    assert_eq!(part.reports.len(), 3);
    route.finish().await;
}
