use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};

use super::{fixtures::CatalogPeer, *};

const CASES: &[u8] = include_bytes!("../../test-vectors/fusiform-service-levels-v1/cases.json");
const SERVED: &[u8] =
    include_bytes!("../../test-vectors/fusiform-service-levels-v1/served-payloads.json");
const SUMS: &str = include_str!("../../test-vectors/fusiform-service-levels-v1/SHA256SUMS");
const PROVIDER: &str = "fireworks-ai";
const BASE: &str = "accounts/fireworks/models/deepseek-v4p1-flash-1214";
const SPOT_TWIN: &str = "accounts/fireworks/routers/deepseek-v4p1-flash-1214-spot";

fn checked_vectors(name: &str, bytes: &[u8]) -> BTreeMap<String, Value> {
    assert!(SUMS
        .lines()
        .any(|line| line == format!("{:x}  {name}", Sha256::digest(bytes))));
    serde_json::from_slice(bytes).unwrap()
}

fn fireworks_peer() -> CatalogPeer {
    let vectors = checked_vectors("cases.json", CASES);
    let replies: BTreeMap<_, _> = vectors
        .into_values()
        .map(|case| {
            let model = case["request"]["arguments"]["model_id"].as_str().unwrap();
            (model.to_owned(), case["response"].clone())
        })
        .collect();
    assert_eq!(replies.len(), 2);
    CatalogPeer::start_replay(Box::new(move |call| {
        if call["name"] != OP_CATALOG_GET {
            return None;
        }
        assert_eq!(call["arguments"]["provider_id"], PROVIDER);
        let model = call["arguments"]["model_id"].as_str().unwrap();
        Some((FrameType::Response, replies[model].clone()))
    }))
}

#[test]
fn service_levels_replay_decodes_fireworks_base_and_spot_twin() {
    let peer = fireworks_peer();
    let client = FusiformClient::for_test(&peer.path).unwrap();
    let read = |model: &str| {
        client
            .catalog_get(decode_arguments(
                &json!({"provider_id": PROVIDER, "model_id": model}),
            ))
            .unwrap_or_else(|error| panic!("{model}: {}: {}", error.code, error.message))
    };
    let twin = read(SPOT_TWIN);
    let base = read(BASE);
    assert_eq!(
        twin.models[&format!("{PROVIDER}/{SPOT_TWIN}")]["model.mode_of"],
        json!({"mode": "spot", "model_id": BASE})
    );
    let row = &base.models[&format!("{PROVIDER}/{BASE}")];
    assert_eq!(
        row["route.mode_labels"],
        json!({"flex": "Flex", "spot": "Spot", "ultrafast": "Ultra-fast"})
    );
    assert_eq!(row["route.mode_wire_ids"]["spot"], SPOT_TWIN);
}

fn decode_arguments<T: DeserializeOwned>(args: &Value) -> T {
    serde_json::from_value(args.clone())
        .unwrap_or_else(|error| panic!("invalid golden request {args}: {error}"))
}

#[test]
fn service_levels_replay_decodes_full_served_corpus() {
    let next_reply = Arc::new(Mutex::new(None::<(String, FrameType, Value)>));
    let peer_reply = Arc::clone(&next_reply);
    let peer = CatalogPeer::start_replay(Box::new(move |call| {
        let (op, frame, body) = peer_reply.lock().unwrap().take().unwrap();
        assert_eq!(call["name"], op);
        Some((frame, body))
    }));
    let client = FusiformClient::for_test(&peer.path).unwrap();
    let mut decoded = BTreeMap::new();
    let mut expected_refusals = 0;
    for (label, case) in checked_vectors("served-payloads.json", SERVED) {
        let requests = &case["request"];
        let (frame, replies) = if let Some(reply) = case.get("response") {
            (FrameType::Response, reply)
        } else {
            (FrameType::Error, &case["error"])
        };
        let (requests, replies) = match (requests.as_array(), replies.as_array()) {
            (Some(requests), Some(replies)) => (requests.as_slice(), replies.as_slice()),
            (None, None) => (
                std::slice::from_ref(requests),
                std::slice::from_ref(replies),
            ),
            _ => panic!("{label}: request and reply shapes differ"),
        };
        assert_eq!(requests.len(), replies.len(), "{label}");
        for (request, reply) in requests.iter().zip(replies) {
            let op = request["name"].as_str().unwrap();
            if !matches!(
                op,
                OP_CATALOG_GET | "catalog.history" | OP_CATALOG_STATUS | OP_PLAN_PRICES
            ) {
                continue;
            }
            *next_reply.lock().unwrap() = Some((op.to_owned(), frame, reply.clone()));
            let args = &request["arguments"];
            let result = match op {
                OP_CATALOG_GET => client.catalog_get(decode_arguments(args)).map(drop),
                "catalog.history" => client
                    .catalog_history(decode_arguments(args), REQUEST_TIMEOUT)
                    .map(drop),
                OP_CATALOG_STATUS => client.catalog_status(decode_arguments(args)).map(drop),
                OP_PLAN_PRICES => client.plan_prices(decode_arguments(args)).map(drop),
                _ => unreachable!(),
            };
            if frame == FrameType::Error {
                let refusal = result.expect_err(&label);
                assert_eq!(refusal.code, reply["code"], "{label}");
                assert_eq!(refusal.message, reply["message"], "{label}");
                expected_refusals += 1;
            } else {
                result.unwrap_or_else(|error| panic!("{label}: {}: {}", error.code, error.message));
                *decoded.entry(op.to_owned()).or_default() += 1;
            }
        }
    }
    assert_eq!(expected_refusals, 5);
    assert_eq!(
        decoded,
        BTreeMap::from([
            (OP_CATALOG_GET.to_owned(), 164),
            ("catalog.history".to_owned(), 9),
            (OP_CATALOG_STATUS.to_owned(), 5),
            (OP_PLAN_PRICES.to_owned(), 11),
        ])
    );
}
