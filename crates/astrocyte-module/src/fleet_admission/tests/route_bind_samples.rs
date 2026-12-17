//! Connected Devices' recorded route binds, replayed through the serving
//! handler. The daemon passes federated scope facts only to a module that
//! declares `scope-federated/v1`, so once the Tracker declares it every
//! relayed route arrives with them: phones and paired desktops must keep the
//! access they had, and another computer may read only the spending figures.

use super::*;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use subc_protocol::{scope::SCOPE_FEDERATED_CAPABILITY, FLAG_SUBSCRIPTION};

/// Connected Devices' tag `provider-route-binds-vectors-v1.1`: two phone
/// binds, a paired desktop app and a paired computer, as a provider receives
/// them.
const ROUTE_BINDS: &str = "provider-route-binds-v1";
const ROUTE_BINDS_SUMS: &str = "05745d40a54ecf762cb38767f5ba174971d6efb80d74bdb2b80de8ea1cbd7f20";
/// Connected Devices' tag `fleet-share-relay-v1.0`: the binds and requests a
/// paired computer's relayed share calls carry.
const SHARE_RELAY: &str = "fleet-share-relay-v1";
const SHARE_RELAY_SUMS: &str = "1e0ecc3decab4c8e2b58fc4897057c2aa13a5ccfeba63752c626c2fa378c477a";

const WATCHES: [&str; 3] = [
    ops::OP_STEPS_SUBSCRIBE,
    ops::OP_RUNS_SUBSCRIBE,
    ops::OP_LIMITS_SUBSCRIBE,
];

/// Reads a sample set after checking its `SHA256SUMS`, and the bytes of that
/// file itself, so an edited sample cannot be replayed under the old name.
fn pinned_cases(set: &str, sums_hash: &str) -> Vec<Value> {
    let dir: PathBuf = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/vectors")
        .join(set);
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(sums.as_bytes())),
        sums_hash,
        "{set}/SHA256SUMS"
    );
    for line in sums.lines() {
        let (expected, path) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(dir.join(path)).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            expected,
            "{set}/{path}"
        );
    }
    let cases: Value =
        serde_json::from_slice(&std::fs::read(dir.join("cases.json")).unwrap()).unwrap();
    cases["cases"].as_array().unwrap().clone()
}

fn management_surface() -> Value {
    serde_json::to_value(RouteTarget::ManagementSurface {
        module_id: DEFAULT_MODULE_ID.into(),
    })
    .unwrap()
}

/// A quota part of the share, which an empty ledger answers with no windows.
fn share_part() -> Value {
    json!({"v":1,"part":"quota","from_ms":0,"to_ms":300,"grain":"hour"})
}

impl ServingRoute {
    /// Sends a `route.bind` body as the daemon would and waits for its ack.
    async fn bind_body(&mut self, channel: u16, body: &Value) {
        let corr = u64::from(channel);
        send(
            &mut self.stream,
            control_request(corr, serde_json::to_vec(body).unwrap()),
        )
        .await;
        let reply = self.reply(0, corr).await;
        assert_eq!(reply.header.ty, FrameType::Response, "route.bind refused");
    }

    /// Opens `method` as a held watch, flagged as a client opens one.
    async fn watch(&mut self, channel: u16, method: &str) -> Frame {
        let corr = 101;
        let mut frame = route_frame(
            FrameType::Request,
            channel,
            1,
            corr,
            serde_json::to_vec(&json!({"method": method, "params": {}})).unwrap(),
        );
        frame.header.flags.0 |= FLAG_SUBSCRIPTION;
        send(&mut self.stream, frame).await;
        self.reply(channel, corr).await
    }

    async fn assert_served_share(&mut self, channel: u16, context: &str) {
        let reply = self.call(channel, ops::OP_SHARE_READ, &share_part()).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{context}: {}",
            String::from_utf8_lossy(&reply.body)
        );
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(
            body,
            json!({"result":{"windows":[],"earliest_sample_ms":null}}),
            "{context}"
        );
    }

    /// Every operation but the share, and every watch, is refused on a
    /// computer's route before its params are read.
    async fn assert_only_share(&mut self, channel: u16, context: &str) {
        for method in ops::PUBLIC_OPERATION_NAMES {
            if method == ops::OP_SHARE_READ {
                continue;
            }
            let reply = self.call(channel, method, &json!({})).await;
            assert_refused(&reply, "not_permitted", &format!("{context}: {method}"));
        }
        for method in WATCHES {
            let reply = self.watch(channel, method).await;
            assert_refused(
                &reply,
                "not_permitted",
                &format!("{context}: watch {method}"),
            );
        }
    }
}

/// A recorded bind pointed at this module's management surface on
/// `channel`. The recording targets Connected Devices' sample provider and
/// numbers routes from one; every other member is replayed as recorded.
fn retargeted(bind: &Value, channel: u16) -> Value {
    let mut bind = bind.clone();
    bind["route_channel"] = json!(channel);
    bind["target"] = management_surface();
    bind
}

#[tokio::test(flavor = "multi_thread")]
async fn provider_route_bind_samples_keep_devices_and_confine_the_computer() {
    // The daemon sends these scopes only to a module that declares the
    // capability, so the replay is only meaningful while the manifest does.
    let manifest = crate::manifest(DEFAULT_MODULE_ID);
    assert!(
        manifest
            .capabilities
            .as_ref()
            .unwrap()
            .provides
            .iter()
            .any(|capability| capability == SCOPE_FEDERATED_CAPABILITY),
        "the Tracker must declare {SCOPE_FEDERATED_CAPABILITY} to receive these binds"
    );

    let cases = pinned_cases(ROUTE_BINDS, ROUTE_BINDS_SUMS);
    let names: Vec<&str> = cases
        .iter()
        .map(|case| case["case"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        ["phone_production", "phone_no_proof", "computer", "app"]
    );
    let mut route = ServingRoute::start().await;
    let mut channel = 4;
    for case in &cases {
        let name = case["case"].as_str().unwrap();
        for bind in case["binds"].as_array().unwrap() {
            channel += 1;
            route.bind_body(channel, &retargeted(bind, channel)).await;
            let class = &bind["scope"]["attributes"]["federated"]["peer_class"];
            if name == "computer" {
                assert_eq!(class, "computer");
                assert!(bind["scope"]["attributes"]["federated"]
                    .get("origin_principal")
                    .is_none());
                route.assert_served_share(channel, name).await;
                route.assert_only_share(channel, name).await;
                continue;
            }
            assert!(class == "phone" || class == "app", "{name}: {class}");
            // Phones and paired desktops keep the feed, Runs, Analytics and
            // spend-limit reads they had before the scope reached them.
            for (method, params) in [
                (ops::OP_STEPS_READ, json!({})),
                (ops::OP_RUNS_LIST, json!({"v":2,"from_ms":0,"to_ms":300})),
                (
                    ops::OP_REPORT,
                    json!({"grouping":[],"grain":"day","timezone":"UTC"}),
                ),
                (
                    ops::OP_QUOTA_HISTORY,
                    json!({"from_ms":0,"to_ms":300,"grain":"hour"}),
                ),
                (ops::OP_LIMITS_STATUS, json!({})),
            ] {
                let reply = route.call(channel, method, &params).await;
                assert_eq!(
                    reply.header.ty,
                    FrameType::Response,
                    "{name}: {method}: {}",
                    String::from_utf8_lossy(&reply.body)
                );
            }
            let reply = route.call(channel, ops::OP_SHARE_READ, &share_part()).await;
            assert_refused(&reply, "not_permitted", &format!("{name}: share"));
        }
    }
    route.finish().await;
}

/// The share relay's recording keeps only selected bind members. This fills
/// the required ones it left out (the session, the scope's owner, reference
/// and epoch, and the pairing's id and name) and keeps every recorded member.
fn relay_bind(recorded: &Value, channel: u16) -> Value {
    let mut federated = recorded["scope"]["attributes"]["federated"].clone();
    federated["pairing_id"] = json!("pair:1");
    federated["peer_name"] = json!("Paired computer");
    let harness = recorded["harness"].as_str().unwrap();
    json!({
        "op": "route.bind",
        "route_channel": channel,
        "epoch": 1,
        "target": management_surface(),
        "identity": BindIdentity::new(harness, "fed-peer"),
        "principal": recorded["principal"],
        "scope": {
            "owner": recorded["principal"],
            "ref": format!("fed-base:{channel}"),
            "scope_epoch": 1,
            "kind": "federated",
            "attributes": {"federated": federated},
            "owner_authorized": false
        }
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn share_relay_samples_admit_only_the_share_on_computer_binds() {
    let cases = pinned_cases(SHARE_RELAY, SHARE_RELAY_SUMS);
    let requests: Vec<&Value> = cases
        .iter()
        .filter_map(|case| case.get("request"))
        .collect();
    assert!(!requests.is_empty());
    let mut route = ServingRoute::start().await;
    let mut channel = 4;
    for case in cases.iter().filter(|case| case.get("bind").is_some()) {
        let name = case["case"].as_str().unwrap();
        channel += 1;
        route
            .bind_body(channel, &relay_bind(&case["bind"], channel))
            .await;
        route.assert_served_share(channel, name).await;
        // The recorded requests name another module's share; relayed to the
        // Tracker they are refused like any operation other than the share.
        for request in &requests {
            let reply = route
                .raw(channel, &serde_json::to_vec(request).unwrap())
                .await;
            assert_refused(
                &reply,
                "not_permitted",
                &format!("{name}: {}", request["method"]),
            );
        }
        route.assert_only_share(channel, name).await;
    }
    assert_eq!(channel, 7, "the three recorded computer binds");
    route.finish().await;
}

/// Either the scope's `peer_class` or the `fed-computer:` harness alone
/// confines a route to the share, even where the other fact names a desktop
/// or is missing.
#[tokio::test(flavor = "multi_thread")]
async fn one_computer_fact_confines_a_route_to_the_share() {
    let mut route = ServingRoute::start().await;
    let app = format!("fed-app:{PEER_FINGERPRINT}");
    let computer = format!("fed-computer:{PEER_FINGERPRINT}");
    for (channel, harness, class) in [
        (5, app.as_str(), Some(FederatedPeerClass::Computer)),
        (6, computer.as_str(), None),
        (7, computer.as_str(), Some(FederatedPeerClass::App)),
    ] {
        route
            .bind(channel, reserved("callosum"), harness, class, false)
            .await;
        let context = format!("{harness} class {class:?}");
        route.assert_only_share(channel, &context).await;
        // Without both facts the share itself is refused too.
        let reply = route.call(channel, ops::OP_SHARE_READ, &share_part()).await;
        assert_refused(&reply, "not_permitted", &context);
    }
    route.finish().await;
}
