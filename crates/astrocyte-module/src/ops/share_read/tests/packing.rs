use std::io::Read;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use ruzstd::decoding::StreamingDecoder;

use super::*;

fn report_params() -> Value {
    json!({"v":1,"part":"report","where":{"origin":["cortexkit"]},"now_ms":1,
        "grouping":["project"],"grain":"range","timezone":"UTC","worker_folders":"in_repository"})
}

fn assert_malformed(params: Value) {
    assert!(ops::tests::schema_accepts(&published_schema(), &params).is_err());
    assert!(matches!(dispatch_routed(&fixture(), params),
        HandlerOutcome::Error { code, .. } if code == "malformed"));
}

#[test]
fn packed_share_request_refuses_pack_without_worker_folders() {
    let mut params = report_params();
    params.as_object_mut().unwrap().remove("worker_folders");
    params["pack"] = json!("zstd");
    assert_malformed(params);
}

#[test]
fn packed_share_request_refuses_unknown_pack_value() {
    let mut params = report_params();
    params["pack"] = json!("gzip");
    assert_malformed(params);
}

#[test]
fn packed_share_request_refuses_non_string_pack() {
    let mut params = report_params();
    params["pack"] = json!(["zstd"]);
    assert_malformed(params);
}

#[test]
fn packed_share_request_refuses_null_pack() {
    let mut params = report_params();
    params["pack"] = Value::Null;
    assert_malformed(params);
}

#[test]
fn packed_share_request_refuses_pack_on_another_part() {
    assert_malformed(json!({"v":1,"part":"first_recorded","origin":"cortexkit","pack":"zstd"}));
}

#[test]
fn packed_share_request_publishes_pack_only_on_report() {
    let mut params = report_params();
    params["pack"] = json!("zstd");
    assert!(ops::tests::schema_accepts(&published_schema(), &params).is_ok());
    assert!(matches!(
        dispatch_routed(&fixture(), params),
        HandlerOutcome::Response(_)
    ));
}

#[test]
fn packed_share_request_leaves_report_refusals_unpacked() {
    let state = fixture();
    let mut params = report_params();
    params["from_ms"] = json!(10);
    params["to_ms"] = json!(2);
    let error = |params| match dispatch_routed(&state, params) {
        HandlerOutcome::Error { code, message } => (code, message),
        other => panic!("expected a refusal, got {other:?}"),
    };
    let plain = error(params.clone());
    params["pack"] = json!("zstd");
    assert_eq!(error(params), plain);
}

#[test]
fn packed_share_result_is_the_exact_unpacked_json_with_or_without_credit_hits() {
    let state = fixture();
    let result = |params| {
        let HandlerOutcome::Response(body) = dispatch_routed(&state, params) else {
            panic!("expected a report share");
        };
        serde_json::from_slice::<Value>(&body).unwrap()["result"].take()
    };
    for disputed in [false, true] {
        let mut params = report_params();
        if disputed {
            params["credit_conflicts"] =
                json!({"time_zone":"UTC","pairs":[["sample-key","2025-01"]]});
        }
        let plain = result(params.clone());
        assert_eq!(plain.get("credit_hits").is_some(), disputed);
        let plain = serde_json::to_vec(&plain).unwrap();

        params["pack"] = json!("zstd");
        let packed = result(params);
        assert_eq!(packed.as_object().unwrap().len(), 1);
        assert_eq!(packed["packed"].as_object().unwrap().len(), 2);
        assert_eq!(packed["packed"]["bytes"], plain.len());
        let encoded = packed["packed"]["zstd"].as_str().unwrap();
        let compressed = STANDARD.decode(encoded).unwrap();
        assert_eq!(STANDARD.encode(&compressed), encoded);
        let mut decoder = StreamingDecoder::new(compressed.as_slice()).unwrap();
        let mut decoded = Vec::new();
        decoder.read_to_end(&mut decoded).unwrap();
        assert!(decoder.into_inner().is_empty());
        assert_eq!(decoded, plain);
    }
}
