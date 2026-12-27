use super::{dispatch_share_read, encode, fixture, ops, published_schema, seed_call_and_run};
use super::{Value, HOUR};
use crate::{ops::share_read::SharePart, state::SharedState};
use astrocyte_core::report::overview::{check_peer, OverviewPart, SelectionRequest};
use serde_json::json;

fn request() -> Value {
    json!({
        "part":"overview", "v":1, "now_ms":400,
        "timezone":"UTC", "where":{"origin":["cortexkit"],"model":[null,"sample-model"]},
        "current":{"from_ms":1,"to_ms":300,"compare_to_ms":1},
        "previous":{"from_ms":1-HOUR,"to_ms":90,"compare_to_ms":90},
        "grain":"day", "split":"model", "lists":["provider","alfonso"],
        "compare_grain":"hour"
    })
}

fn without_envelope(mut request: Value) -> Value {
    let members = request.as_object_mut().unwrap();
    for name in ["v", "part", "now_ms", "allowance"] {
        members.remove(name);
    }
    request
}

fn decode(result: &Value) -> OverviewPart {
    OverviewPart::decode_compact(result["overview_v1"].as_str().unwrap()).unwrap()
}

fn assert_refusal(state: &SharedState, schema: &Value, request: Value, valid: bool, code: &str) {
    assert_eq!(
        ops::tests::schema_accepts(schema, &request).is_ok(),
        valid,
        "schema: {request}"
    );
    let (actual, message) = dispatch_share_read(state, request.clone()).unwrap_err();
    assert_eq!(actual, code, "decoder: {request}: {message}");
    assert!(!message.starts_with("share_part_unsupported"), "{message}");
}

#[test]
fn overview_share_returns_typed_ordered_pre_fee_parts_from_local_reports() {
    let state = fixture();
    seed_call_and_run(&state);
    let schema = published_schema();
    let mut params = request();
    let allowance = json!({"time_zone":"UTC","fractions":{"fixture":{"1970-01-01":["1","2"]}}});
    params["allowance"] = allowance.clone();
    assert!(ops::tests::schema_accepts(&schema, &params).is_ok());

    let selection_json = without_envelope(params.clone());
    let selection = serde_json::from_value::<SelectionRequest>(selection_json.clone())
        .unwrap()
        .validate()
        .unwrap();
    let mut outbound = selection_json.clone();
    outbound["now_ms"] = json!(400);
    outbound["allowance"] = allowance.clone();
    assert_eq!(encode(SharePart::Overview, outbound).unwrap(), params);

    let result = dispatch_share_read(&state, params).unwrap();
    let decoded = decode(&result);
    let reply = serde_json::to_value(&decoded).unwrap();
    assert_eq!(reply["selection"], selection_json);
    assert_eq!(reply["now_ms"], 400);
    let parts = reply["reports"].as_array().unwrap();
    let controls = [
        ("current", json!(["model"]), "day", 1, 300),
        ("previous", json!(["model"]), "day", 1 - HOUR, 90),
        ("compare", json!([]), "hour", 1 - HOUR, 90),
        ("provider", json!(["provider"]), "range", 1, 300),
        ("alfonso", json!(["alfonso"]), "range", 1, 300),
    ];
    assert_eq!(parts.len(), controls.len());
    for (part, (slot, grouping, grain, from_ms, to_ms)) in parts.iter().zip(controls) {
        let control = dispatch_share_read(
            &state,
            json!({"v":1,"part":"report","now_ms":400,"timezone":"UTC",
                "from_ms":from_ms,"to_ms":to_ms,"grouping":grouping,"grain":grain,
                "where":selection_json["where"],"allowance":allowance}),
        )
        .unwrap();
        assert_eq!(*part, json!({"slot":slot,"report":control}), "{slot}");
    }
    assert_eq!(parts[0]["report"]["rows"][0]["model"], "sample-model");
    assert_eq!(
        parts[0]["report"]["rows"][0]["list_value"]["numerator"],
        "575000"
    );
    assert_eq!(parts[0]["report"]["first_recorded_ms"], 70);
    check_peer(&selection, 400, super::COMPUTER, &decoded).unwrap();
    let round_trip: OverviewPart = serde_json::from_value(reply).unwrap();
    assert_eq!(
        round_trip.encode_compact().unwrap(),
        result["overview_v1"].as_str().unwrap()
    );
}

#[test]
fn overview_share_keeps_explicit_unmanaged_origin_and_omits_optional_compare() {
    let state = fixture();
    seed_call_and_run(&state);
    let mut params = request();
    params["where"]["origin"] = json!(["unmanaged"]);
    params["lists"] = json!([]);
    params.as_object_mut().unwrap().remove("compare_grain");
    assert!(ops::tests::schema_accepts(&published_schema(), &params).is_ok());
    let result = dispatch_share_read(&state, params.clone()).unwrap();
    let reply = serde_json::to_value(decode(&result)).unwrap();
    assert_eq!(reply["selection"], without_envelope(params));
    let parts = reply["reports"].as_array().unwrap();
    assert_eq!(parts.len(), 2);
    for (part, slot) in parts.iter().zip(["current", "previous"]) {
        assert_eq!(part["slot"], slot);
        assert_eq!(part["report"]["rows"], json!([]));
        assert!(part["report"].get("first_recorded_ms").is_none());
    }
}

#[test]
fn overview_share_decoder_and_schema_refuse_malformed_requests() {
    let state = fixture();
    let schema = published_schema();
    let valid = request();
    for member in [
        "part", "v", "now_ms", "timezone", "where", "current", "previous", "grain", "split",
        "lists",
    ] {
        let mut invalid = valid.clone();
        invalid.as_object_mut().unwrap().remove(member);
        assert_refusal(&state, &schema, invalid, false, "malformed");
        let mut invalid = valid.clone();
        invalid[member] = Value::Null;
        assert_refusal(&state, &schema, invalid, false, "malformed");
    }
    for (member, value) in [
        ("now_ms", json!("400")),
        ("now_ms", json!(u64::MAX)),
        ("computers", json!("this")),
        ("unexpected", json!(true)),
        ("timezone", json!(false)),
        ("current", json!([1, 300, 1])),
        ("previous", json!({"from_ms":0,"to_ms":300})),
        (
            "current",
            json!({"from_ms":1,"to_ms":300,"compare_to_ms":1,"extra":0}),
        ),
        (
            "current",
            json!({"from_ms":1,"to_ms":null,"compare_to_ms":1}),
        ),
        ("grain", json!("range")),
        ("compare_grain", json!("week")),
        ("compare_grain", Value::Null),
        ("split", json!("task")),
        ("lists", json!("provider")),
        ("lists", json!(["project"])),
        ("lists", json!([null])),
        (
            "lists",
            json!(["provider", "alfonso", "harness", "workload", "project_id"]),
        ),
        ("where", json!([])),
        ("where", json!({"origin":["cortexkit"],"model":null})),
        ("allowance", Value::Null),
        ("allowance", json!(["UTC", {}])),
        ("allowance", json!({"time_zone":"UTC","fractions":null})),
        (
            "allowance",
            json!({"time_zone":"UTC","fractions":{"fixture":{"1970-01-01":[null,"2"]}}}),
        ),
    ] {
        let mut invalid = valid.clone();
        invalid[member] = value;
        assert_refusal(&state, &schema, invalid, false, "malformed");
    }
}

#[test]
fn overview_share_distinguishes_malformed_origin_from_invalid_origin_arrays() {
    let state = fixture();
    let schema = published_schema();
    let mut missing = request();
    missing["where"].as_object_mut().unwrap().remove("origin");
    assert_refusal(&state, &schema, missing, false, "malformed");
    for (origin, code) in [
        (Value::Null, "malformed"),
        (json!("cortexkit"), "malformed"),
        (json!([1]), "malformed"),
        (json!([]), "invalid_filter"),
        (json!([null]), "invalid_filter"),
        (json!(["other"]), "invalid_filter"),
        (json!(["cortexkit", "unmanaged"]), "invalid_filter"),
    ] {
        let mut invalid = request();
        invalid["where"]["origin"] = origin;
        assert_refusal(&state, &schema, invalid, false, code);
    }
    let mut unmanaged_billing = request();
    unmanaged_billing["where"]["origin"] = json!(["unmanaged"]);
    unmanaged_billing["allowance"] = json!({"time_zone":"UTC","fractions":{}});
    assert_refusal(&state, &schema, unmanaged_billing, false, "malformed");
}

#[test]
fn overview_share_validates_distinct_lists_and_both_windows_cutoffs() {
    let state = fixture();
    let schema = published_schema();
    for lists in [
        json!(["provider", "provider"]),
        json!(["provider", "model"]),
    ] {
        let mut repeated = request();
        repeated["lists"] = lists;
        assert_refusal(&state, &schema, repeated, true, "invalid_grouping");
    }
    for (window, cutoff) in [("current", 0), ("previous", 91)] {
        let mut outside = request();
        outside[window]["compare_to_ms"] = json!(cutoff);
        assert_refusal(&state, &schema, outside, true, "invalid_range");
    }
}

#[test]
fn overview_share_propagates_ordinary_report_refusals_even_from_optional_slots() {
    let state = fixture();
    let schema = published_schema();
    let mut reversed = request();
    reversed["previous"]["from_ms"] = json!(100);
    let mut expanded = request();
    // The daily split fits, but widening the hourly comparison exceeds 31 days.
    expanded["previous"] = json!({"from_ms":1,"to_ms":31*24*HOUR+1,"compare_to_ms":1});
    let mut filter = request();
    filter["where"]["model"] = json!([]);
    let mut combination = request();
    combination["where"]
        .as_object_mut()
        .unwrap()
        .remove("model");
    combination["where"]["alfonso"] = json!([null]);
    combination["lists"] = json!(["harness"]);
    let mut timezone = request();
    timezone["timezone"] = json!("not/a/zone");
    for (params, window, groups, grain) in [
        (reversed, "previous", json!(["model"]), "day"),
        (expanded, "previous", json!([]), "hour"),
        (filter, "current", json!(["model"]), "day"),
        (combination, "current", json!(["harness"]), "range"),
        (timezone, "current", json!(["model"]), "day"),
    ] {
        let control = ops::dispatch(
            &state,
            ops::OP_REPORT,
            json!({"grouping":groups,"grain":grain,"timezone":params["timezone"],
                "from_ms":params[window]["from_ms"],"to_ms":params[window]["to_ms"],
                "where":params["where"]}),
        )
        .unwrap_err();
        assert_refusal(&state, &schema, params, true, &control.0);
    }
}
