use super::*;
use crate::{
    ops::{dispatch_with_clock, tests::schema_accepts, OP_OVERVIEW, OP_REPORT},
    state::test_state,
    test_support::FleetDaemon,
};
use serde_json::json;

const DAY: i64 = 86_400_000;

#[test]
fn overview_dispatch_defaults_to_local_managed_and_accepts_both_compare_grains() {
    let state = test_state();
    state.with_conn(|conn| {
        conn.execute_batch("INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms)
            VALUES ('managed','fixture','managed','unknown',-3,100),
                   ('unmanaged','claude-code','unmanaged','unknown',0,100)")
            .unwrap();
        Ok(())
    }).unwrap();
    let schema = params_schema();
    let call = |input: Value| {
        assert!(schema_accepts(&schema, &input).is_ok(), "{input}");
        dispatch_with_clock(&state, OP_OVERVIEW, input, || 2 * DAY).unwrap()
    };
    let managed = call(params());
    assert_eq!(managed["first_recorded_ms"], -3);
    assert_eq!(managed["current"]["rows"], json!([]));
    assert_eq!(managed["lists"]["provider"]["rows"], json!([]));
    assert!(managed.get("compare").is_none());
    assert!(managed.get("computers").is_none());
    for filters in [json!({}), json!({"origin":["cortexkit"]})] {
        let mut explicit = params();
        explicit["where"] = filters;
        explicit["computers"] = json!("this");
        assert_eq!(call(explicit), managed);
    }
    for (grain, end) in [("hour", DAY / 24), ("day", DAY)] {
        let mut input = params();
        input["where"] = json!({"origin":["unmanaged"],"model":[null,"sample"]});
        input["compare_grain"] = json!(grain);
        let reply = call(input);
        assert_eq!(reply["first_recorded_ms"], 0);
        let row = &reply["compare"]["rows"][0];
        assert_eq!(row["bucket_start_ms"], 0);
        assert_eq!(row["bucket_end_ms"], end);
        assert!(row.get("model").is_none());
    }
}

#[test]
fn overview_refuses_bad_requests_before_clock_or_discovery() {
    let state = test_state();
    state.identify_budget_computer(Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".parse().unwrap()));
    let daemon = FleetDaemon::start(|_, _| async { panic!("invalid request contacted a peer") });
    daemon.install(&state);
    let schema = params_schema();
    let refuse = |mut input: Value, accepted: bool, code: &str| {
        if input.is_object() && input.get("computers").is_none() {
            input["computers"] = json!("fleet");
        }
        assert_eq!(schema_accepts(&schema, &input).is_ok(), accepted, "{input}");
        let (actual, message) = dispatch_with_clock(&state, OP_OVERVIEW, input.clone(), || {
            panic!("invalid request took a valuation clock")
        })
        .unwrap_err();
        assert_eq!(actual, code, "{input}: {message}");
    };
    for input in [Value::Null, json!([]), json!(false)] {
        refuse(input, false, "malformed");
    }
    for key in ["timezone", "current", "previous", "grain", "split", "lists"] {
        let mut input = params();
        input.as_object_mut().unwrap().remove(key);
        refuse(input, false, "malformed");
        let mut input = params();
        input[key] = Value::Null;
        refuse(input, false, "malformed");
    }
    for (field, invalid) in [
        ("unknown", json!(true)),
        ("timezone", json!(true)),
        ("where", Value::Null),
        ("where", json!({"model":null})),
        ("current", json!([1, 5, 5])),
        ("previous", json!({"from_ms":0,"to_ms":5})),
        (
            "previous",
            json!({"from_ms":0,"to_ms":5,"compare_to_ms":null}),
        ),
        (
            "previous",
            json!({"from_ms":0,"to_ms":"5","compare_to_ms":5}),
        ),
        (
            "current",
            json!({"from_ms":0,"to_ms":5,"compare_to_ms":u64::MAX}),
        ),
        ("grain", json!("range")),
        ("compare_grain", json!("week")),
        ("compare_grain", Value::Null),
        ("split", json!("producer")),
        ("lists", json!("provider")),
        ("lists", json!(["project"])),
        (
            "lists",
            json!(["provider", "alfonso", "harness", "workload", "project_id"]),
        ),
        ("computers", Value::Null),
        ("computers", json!("other")),
    ] {
        let mut input = params();
        input[field] = invalid;
        refuse(input, false, "malformed");
    }
    for (origin, code) in [
        (Value::Null, "malformed"),
        (json!("cortexkit"), "malformed"),
        (json!([1]), "malformed"),
        (json!([]), "invalid_filter"),
        (json!([null]), "invalid_filter"),
        (json!(["other"]), "invalid_filter"),
        (json!(["cortexkit", "unmanaged"]), "invalid_filter"),
    ] {
        let mut input = params();
        input["where"] = json!({"origin":origin});
        refuse(input, false, code);
    }
    for lists in [json!(["provider", "provider"]), json!(["model"])] {
        let mut input = params();
        input["lists"] = lists;
        refuse(input, true, "invalid_grouping");
    }
    for (window, cutoff) in [("current", DAY - 1), ("previous", DAY + 1)] {
        let mut input = params();
        input[window]["compare_to_ms"] = json!(cutoff);
        refuse(input, true, "invalid_range");
    }

    let mut reversed = params();
    reversed["previous"]["from_ms"] = json!(DAY + 1);
    let mut expanded = params();
    expanded["compare_grain"] = json!("hour");
    expanded["previous"] = json!({"from_ms":1,"to_ms":31*DAY+1,"compare_to_ms":1});
    let mut filter = params();
    filter["where"] = json!({"model":[]});
    let mut combination = params();
    combination["where"] = json!({"alfonso":[null]});
    combination["lists"] = json!(["harness"]);
    let mut timezone = params();
    timezone["timezone"] = json!("not/a/zone");
    for (input, window, groups, grain) in [
        (reversed, "previous", json!(["model"]), "day"),
        (expanded, "previous", json!([]), "hour"),
        (filter, "current", json!(["model"]), "day"),
        (combination, "current", json!(["harness"]), "range"),
        (timezone, "current", json!(["model"]), "day"),
    ] {
        let control = dispatch_with_clock(
            &state,
            OP_REPORT,
            json!({"grouping":groups,"grain":grain,"timezone":input["timezone"],
                "from_ms":input[window]["from_ms"],"to_ms":input[window]["to_ms"],
                "where":input.get("where").cloned().unwrap_or_else(|| json!({}))}),
            || 2 * DAY,
        )
        .unwrap_err();
        refuse(input, true, &control.0);
    }
    assert!(daemon.requests().is_empty());
}

#[test]
fn overview_refuses_a_public_reply_over_the_frame_limit() {
    let state = test_state();
    state.with_conn(|conn| {
        conn.execute("INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms,model)
            VALUES ('large','fixture','large','unknown',?1,?1,?2)", (DAY, "m".repeat(2_200_000))).unwrap();
        Ok(())
    }).unwrap();
    let outcome = dispatch_with_clock(&state, OP_OVERVIEW, params(), || 2 * DAY);
    let reply = outcome.as_ref().unwrap();
    assert_eq!(reply["current"]["rows"].as_array().unwrap().len(), 1);
    assert_eq!(
        reply["changes"]["calls"]["rows"].as_array().unwrap().len(),
        1
    );
    let served = crate::route_reply::finish(
        OP_OVERVIEW,
        crate::route_reply::from_dispatch(OP_OVERVIEW, outcome),
    );
    let subc_client_rs::HandlerOutcome::ErrorWithDetail { code, detail, .. } = served else {
        panic!("Oversized Overview should be refused");
    };
    assert_eq!(code, "reply_too_large");
    let limit = 4 * 1024 * 1024 - subc_protocol::HEADER_LEN;
    assert_eq!(detail["limit_bytes"], limit);
    assert!(detail["reply_bytes"].as_u64().unwrap() > u64::try_from(limit).unwrap());
}
