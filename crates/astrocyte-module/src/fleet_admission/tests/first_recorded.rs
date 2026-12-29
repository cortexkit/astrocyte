use super::*;
use astrocyte_module::test_support::{computer, roster, FleetDaemon, FleetReply};
use sha2::{Digest, Sha256};

const CASES: &str = include_str!("../../../test-vectors/first-recorded-v1/cases.json");
const SCHEMA: &str = include_str!("../../../test-vectors/first-recorded-v1/schema.json");
const SUMS: &str = include_str!("../../../test-vectors/first-recorded-v1/SHA256SUMS");
const GOOD: &str = "00000000000000000000000000000001";
const OLD: &str = "00000000000000000000000000000002";
const WRONG: &str = "00000000000000000000000000000003";
const NO_ORIGIN: &str = "00000000000000000000000000000004";
const NO_DATE: &str = "00000000000000000000000000000005";
const BAD_DATE: &str = "00000000000000000000000000000006";
const OFFLINE: &str = "00000000000000000000000000000007";
const REACHABLE: [&str; 6] = [GOOD, OLD, WRONG, NO_ORIGIN, NO_DATE, BAD_DATE];

fn fixtures() -> Value {
    serde_json::from_str(CASES).unwrap()
}

fn seed(state: &SharedState, dated: bool) {
    state.with_conn(|conn| {
        conn.execute_batch("INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms)
            VALUES ('undated','fixture','undated','unknown',NULL,100)").unwrap();
        if dated {
            conn.execute_batch("INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms)
                VALUES ('managed','fixture','managed','unknown',-3,100),
                       ('unmanaged','claude-code','unmanaged','unknown',0,100)").unwrap();
        }
        Ok(())
    }).unwrap();
}

async fn sample(route: &mut ServingRoute, channel: u16, examples: &Value, name: &str) {
    let case = &examples[name];
    let frame = route
        .raw(channel, &serde_json::to_vec(&case["request"]).unwrap())
        .await;
    assert_eq!(
        frame.header.ty,
        FrameType::Response,
        "{name}: {:?}",
        frame.body
    );
    let body: Value = serde_json::from_slice(&frame.body).unwrap();
    assert_eq!(body, case["reply"], "{name}");
}

#[test]
fn first_recorded_vectors_match_checksums_and_published_schemas() {
    let sums = [("cases.json", CASES), ("schema.json", SCHEMA)]
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)));
    assert_eq!(SUMS, sums.concat());

    let artifact = ops::operation_schemas();
    let params = |name| {
        &artifact["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["name"] == name)
            .unwrap()["params"]
    };
    let part = params(ops::OP_SHARE_READ)["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["properties"]["part"]["enum"] == json!(["first_recorded"]))
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(SCHEMA).unwrap(),
        json!({
            "spend.first_recorded": params(ops::OP_FIRST_RECORDED),
            "spend.share.read": part,
        })
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn first_recorded_local_and_share_serve_exact_dates_without_peer_calls() {
    let daemon =
        FleetDaemon::start(|_, _| async { panic!("a local read contacted another module") });
    let examples = fixtures();
    let app = format!("fed-app:{PEER_FINGERPRINT}");
    let peer = format!("fed-computer:{PEER_FINGERPRINT}");
    for (dated, public_cases, share_case) in [
        (false, &["public_undated_only"][..], "peer_null"),
        (true, &["public_negative", "public_zero"][..], "peer_zero"),
    ] {
        let state = test_state();
        seed(&state, dated);
        daemon.install(&state);
        let mut route = ServingRoute::start_with(state, LOCAL_BOX).await;
        route.bind(5, Principal::Direct, "local", None, false).await;
        route
            .bind(
                6,
                reserved("callosum"),
                &app,
                Some(FederatedPeerClass::App),
                false,
            )
            .await;
        route
            .bind(
                7,
                reserved("callosum"),
                &peer,
                Some(FederatedPeerClass::Computer),
                false,
            )
            .await;
        for name in public_cases {
            sample(&mut route, 5, &examples, name).await;
            sample(&mut route, 6, &examples, name).await;
        }
        sample(&mut route, 7, &examples, share_case).await;
        let reply = route
            .call(
                7,
                ops::OP_SHARE_READ,
                &json!({"v":1,"part":"first_recorded","origin":"unmanaged","computers":"fleet"}),
            )
            .await;
        assert_refused(&reply, "malformed", "a share cannot fan out");
        route.finish().await;
    }
    assert!(daemon.requests().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn first_recorded_fleet_rejects_bad_parts_without_fallback() {
    let daemon = FleetDaemon::start(|target, request| async move {
        if request["op"] == "route.open" {
            return FleetReply::Invalid;
        }
        if target == "callosum" {
            assert_eq!(
                request,
                json!({"method":"callosum.remote_providers_read","params":{}})
            );
            return roster(
                REACHABLE
                    .into_iter()
                    .chain([OFFLINE])
                    .map(|id| computer(id, id, Value::Null, true, id != OFFLINE))
                    .collect(),
            );
        }
        let origin = &request["params"]["origin"];
        assert!(origin == "cortexkit" || origin == "unmanaged");
        assert_eq!(
            request,
            json!({"method":"spend.share.read","params":{
                "v":1,"part":"first_recorded","origin":origin
            }})
        );
        let id = target
            .strip_prefix("fed:")
            .unwrap()
            .strip_suffix(":astrocyte")
            .unwrap();
        match id {
            GOOD => {
                let date = (origin == "cortexkit").then_some(-7);
                FleetReply::Result(json!({"origin":origin,"first_recorded_ms":date}))
            }
            OLD => FleetReply::Refusal("malformed", "share_part_unsupported: unknown part"),
            WRONG => {
                let wrong = if origin == "cortexkit" {
                    "unmanaged"
                } else {
                    "cortexkit"
                };
                FleetReply::Result(json!({"origin":wrong,"first_recorded_ms":-100}))
            }
            NO_ORIGIN => FleetReply::Result(json!({"first_recorded_ms":-200})),
            NO_DATE => FleetReply::Result(json!({"origin":origin})),
            BAD_DATE => FleetReply::Result(json!({"origin":origin,"first_recorded_ms":"-300"})),
            _ => panic!("contacted unselected computer {id}"),
        }
    });
    let state = test_state();
    seed(&state, true);
    daemon.install(&state);
    let examples = fixtures();
    let mut route = ServingRoute::start_with(state, LOCAL_BOX).await;
    route
        .bind(
            5,
            reserved("callosum"),
            &format!("fed-app:{PEER_FINGERPRINT}"),
            Some(FederatedPeerClass::App),
            false,
        )
        .await;
    for (name, origin) in [("fleet_negative", "cortexkit"), ("fleet_zero", "unmanaged")] {
        let before = daemon.requests().len();
        sample(&mut route, 5, &examples, name).await;
        let calls = daemon.requests();
        // Discovery can run again if the roster cache expires; only the share round counts here.
        let mut shares: Vec<_> = calls[before..]
            .iter()
            .filter(|(target, _)| target != "callosum")
            .map(|(target, request)| {
                assert_eq!(request["params"]["origin"], origin);
                target.as_str()
            })
            .collect();
        shares.sort_unstable();
        assert_eq!(shares, REACHABLE.map(|id| format!("fed:{id}:astrocyte")));
    }
    route.finish().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn first_recorded_refuses_wrong_routes_and_strictly_checks_params() {
    use FederatedPeerClass::{App, Computer, Phone};

    let mut route = ServingRoute::start().await;
    let app = format!("fed-app:{PEER_FINGERPRINT}");
    let peer = format!("fed-computer:{PEER_FINGERPRINT}");
    let phone = format!("fed-phone:{PEER_FINGERPRINT}");
    let good_part = json!({"v":1,"part":"first_recorded","origin":"cortexkit"});
    for (channel, harness, class, flow, code) in [
        (5, phone.as_str(), Some(Phone), false, "not_permitted"),
        (6, &app, Some(Phone), false, "not_permitted"),
        (7, "fed-app:", None, false, "not_permitted"),
        (8, &peer, Some(Computer), false, "not_permitted"),
        (9, &app, Some(App), true, "flow_scopes_unsupported"),
    ] {
        route
            .bind(channel, reserved("callosum"), harness, class, flow)
            .await;
        let reply = route
            .call(
                channel,
                ops::OP_FIRST_RECORDED,
                &json!({"computers":"fleet"}),
            )
            .await;
        assert_refused(&reply, code, harness);
    }
    route
        .bind(10, reserved("callosum"), &app, None, false)
        .await;
    sample(&mut route, 10, &fixtures(), "public_undated_only").await;
    let reply = route.call(10, ops::OP_SHARE_READ, &good_part).await;
    assert_refused(
        &reply,
        "not_permitted",
        "a desktop cannot read the peer share",
    );
    for params in [
        Value::Null,
        json!([]),
        json!(["unmanaged"]),
        json!(false),
        json!({"origin":null}),
        json!({"origin":["cortexkit","cortexkit"]}),
        json!({"origin":"other"}),
        json!({"computers":null}),
        json!({"computers":["this","this"]}),
        json!({"computers":"other"}),
        json!({"origin":"cortexkit","where":{}}),
        json!({"computers":"fleet","part":"report"}),
    ] {
        let reply = route.call(10, ops::OP_FIRST_RECORDED, &params).await;
        assert_refused(&reply, "malformed", &params.to_string());
    }
    for params in [
        json!({"v":1,"part":"first_recorded"}),
        json!({"v":1,"part":"first_recorded","origin":null}),
        json!({"v":1,"part":"first_recorded","origin":["unmanaged"]}),
        json!({"v":1,"part":"first_recorded","origin":"other"}),
        json!({"v":1,"part":"first_recorded","origin":"cortexkit","now_ms":1}),
    ] {
        let reply = route.call(8, ops::OP_SHARE_READ, &params).await;
        assert_refused(&reply, "malformed", &params.to_string());
    }
    let reply = route
        .call(
            8,
            ops::OP_SHARE_READ,
            &json!({"v":2,"part":"first_recorded","origin":"cortexkit"}),
        )
        .await;
    assert_refused(&reply, "malformed", "unsupported share version");
    let error: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
    assert!(error.message.starts_with("share_part_unsupported"));
    route.finish().await;
}
