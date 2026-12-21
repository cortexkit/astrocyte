use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};

use super::{fixtures::CatalogPeer, *};

const CASES: &[u8] = include_bytes!("../../test-vectors/fusiform-service-levels-v1/cases.json");
const SERVED: &[u8] =
    include_bytes!("../../test-vectors/fusiform-service-levels-v1/served-payloads.json");
const SUMS: &str = include_str!("../../test-vectors/fusiform-service-levels-v1/SHA256SUMS");
const VARIANT_CASES: &[u8] =
    include_bytes!("../../test-vectors/fusiform-service-levels-v2/cases.json");
const VARIANT_README: &[u8] =
    include_bytes!("../../test-vectors/fusiform-service-levels-v2/README.md");
const VARIANT_SUMS: &str = include_str!("../../test-vectors/fusiform-service-levels-v2/SHA256SUMS");
const PROVIDER: &str = "fireworks-ai";
const BASE: &str = "accounts/fireworks/models/deepseek-v4p1-flash-1214";
const SPOT_TWIN: &str = "accounts/fireworks/routers/deepseek-v4p1-flash-1214-spot";

fn check_sha256(name: &str, bytes: &[u8], sums: &str) {
    let expected_line = format!("{:x}  {name}", Sha256::digest(bytes));
    assert!(sums.lines().any(|line| line == expected_line), "{name}");
}

fn checked_vectors(name: &str, bytes: &[u8], sums: &str) -> BTreeMap<String, Value> {
    check_sha256(name, bytes, sums);
    serde_json::from_slice(bytes).unwrap()
}

fn fireworks_peer(vectors: &BTreeMap<String, Value>, status: Option<Value>) -> CatalogPeer {
    let replies: BTreeMap<_, _> = vectors
        .values()
        .map(|case| {
            let model = case["request"]["arguments"]["model_id"].as_str().unwrap();
            (model.to_owned(), case["response"].clone())
        })
        .collect();
    assert_eq!(replies.len(), vectors.len());
    CatalogPeer::start_replay(Box::new(move |call| {
        if call["name"] == OP_CATALOG_STATUS {
            return status.clone().map(|reply| (FrameType::Response, reply));
        }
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
    let vectors = checked_vectors("cases.json", CASES, SUMS);
    assert_eq!(vectors.len(), 2);
    let peer = fireworks_peer(&vectors, None);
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
    for (label, case) in checked_vectors("served-payloads.json", SERVED, SUMS) {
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

#[test]
fn service_levels_replay_preserves_variant_facts() {
    check_sha256("README.md", VARIANT_README, VARIANT_SUMS);
    let cases = checked_vectors("cases.json", VARIANT_CASES, VARIANT_SUMS);
    assert_eq!(cases.len(), 5);
    let peer = fireworks_peer(
        &cases,
        Some(json!({
            "source": "models.dev", "catalog_version": 0,
            "model_count": 5, "era_count": 0, "recent_polls": [],
            "served_facts": ["model.mode_of", "model.variant_of"]
        })),
    );
    let client = FusiformClient::for_test(&peer.path).unwrap();
    let status = client.catalog_status(decode_arguments(&json!({}))).unwrap();
    assert!(status
        .served_facts
        .iter()
        .any(|key| key == "model.variant_of"));
    for (label, case) in cases {
        let args = &case["request"]["arguments"];
        let model = args["model_id"].as_str().unwrap();
        let key = format!("{PROVIDER}/{model}");
        let response = client
            .catalog_get(decode_arguments(args))
            .unwrap_or_else(|error| panic!("{label}: {}: {}", error.code, error.message));
        let expected = case["response"]["models"][&key].as_object().unwrap();
        let row = &response.models[&key];
        for fact in [
            "model.variant_of",
            "model.mode_of",
            "route.mode_labels",
            "route.mode_wire_ids",
        ] {
            assert_eq!(row.get(fact), expected.get(fact), "{label}: {fact}");
        }
        println!("PASS {label}");
    }
}
