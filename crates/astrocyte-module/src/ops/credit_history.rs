use astrocyte_core::usage_origin::Origin;
use serde_json::{json, Value};

use super::{computers_member::Computers, decode::Refusal};

pub(super) fn take(params: &mut Value, code: &str) -> Result<bool, Refusal> {
    match params
        .as_object_mut()
        .and_then(|params| params.remove("credit_history"))
    {
        None => Ok(false),
        Some(value) if value.as_str() == Some("shared") => Ok(true),
        Some(_) => Err((code.into(), "credit_history must be \"shared\"".into())),
    }
}

pub(super) fn validate(computers: Computers, origin: Origin, code: &str) -> Result<(), Refusal> {
    if computers == Computers::Fleet && origin == Origin::CortexKit {
        Ok(())
    } else {
        Err((
            code.into(),
            "credit_history requires fleet computers and CortexKit origin".into(),
        ))
    }
}

pub(super) fn fleet_schema(mut schema: Value) -> Value {
    schema["properties"]["credit_history"] = json!({"enum":["shared"]});
    schema["allOf"] = json!([{"not": {"required":["credit_history"], "not": {
        "required":["computers"], "properties":{"computers":{"enum":["fleet"]}}
    }}}]);
    schema
}

pub(super) fn schema(schema: Value) -> Value {
    let mut schema = fleet_schema(schema);
    schema["allOf"].as_array_mut().unwrap().push(json!(
        {"not": {"required":["credit_history","where"], "properties":{"where": {
            "required":["origin"], "properties":{"origin":{"enum":[["unmanaged"]]}}
        }}}}
    ));
    schema
}

#[test]
fn shared_credit_public_options_match_both_dispatchers_and_schemas() {
    use crate::{ops, state::test_state};

    let state = test_state();
    for (method, base) in [
        (
            ops::OP_REPORT,
            json!({"grain":"day","timezone":"UTC","grouping":[]}),
        ),
        (ops::OP_OVERVIEW, ops::overview::params()),
    ] {
        let schema = ops::operation_params_schema(method);
        let mut fleet = base.clone();
        fleet["computers"] = json!("fleet");
        fleet["credit_history"] = json!("shared");
        for origin in [None, Some("cortexkit")] {
            let mut selected = fleet.clone();
            if let Some(origin) = origin {
                selected["where"]["origin"] = json!([origin]);
            }
            assert!(
                ops::tests::schema_accepts(&schema, &selected).is_ok(),
                "{method}"
            );
            let error = ops::dispatch_with_clock(&state, method, selected, || 500).unwrap_err();
            assert_eq!(error.0, "fleet_unavailable", "{method}");
        }
        let mut invalid = Vec::new();
        for member in [Value::Null, json!(true), json!([]), json!("other")] {
            let mut input = fleet.clone();
            input["credit_history"] = member;
            invalid.push(input);
        }
        let mut input = base;
        input["credit_history"] = json!("shared");
        invalid.push(input.clone());
        input["computers"] = json!("this");
        invalid.push(input);
        fleet["where"]["origin"] = json!(["unmanaged"]);
        invalid.push(fleet);
        for input in invalid {
            assert!(
                ops::tests::schema_accepts(&schema, &input).is_err(),
                "{method}: {input}"
            );
            let error = ops::dispatch_with_clock(&state, method, input, || {
                panic!("refused before dispatch")
            })
            .unwrap_err();
            assert_eq!(error.0, "malformed", "{method}");
        }
    }
}

#[test]
fn shared_credit_runs_public_and_share_schemas_keep_the_opt_in_separate() {
    use crate::{ops, state::test_state};

    let state = test_state();
    let detail = json!({"v":2,"key":{"computer":"dddddddddddddddddddddddddddddddd",
        "kind":"run","id":{"runner":"broca","run_id":"fixture"}}});
    let mut summary = detail.clone();
    summary["view"] = json!("summary");
    let mut ranged = summary.clone();
    ranged["from_ms"] = json!(0);
    ranged["to_ms"] = json!(100);
    for (method, part, mut params) in [
        (
            ops::OP_RUNS_LIST,
            "runs_list",
            json!({"v":2,"from_ms":0,"to_ms":100,"include_unmanaged":true}),
        ),
        (ops::OP_RUNS_DETAIL, "runs_detail", detail),
        (ops::OP_RUNS_DETAIL, "runs_detail", summary),
        (ops::OP_RUNS_DETAIL, "runs_detail", ranged),
    ] {
        let schema = ops::operation_params_schema(method);
        params["computers"] = json!("fleet");
        params["credit_history"] = json!("shared");
        assert!(ops::tests::schema_accepts(&schema, &params).is_ok());
        assert_eq!(
            ops::dispatch_with_clock(&state, method, params.clone(), || 500)
                .unwrap_err()
                .0,
            "fleet_unavailable"
        );
        let before_discovery = |bad: Value| {
            assert!(ops::tests::schema_accepts(&schema, &bad).is_err());
            assert_eq!(
                ops::dispatch_with_clock(&state, method, bad, || panic!(
                    "refused before the clock"
                ))
                .unwrap_err()
                .0,
                "invalid_request"
            );
        };
        for invalid in [Value::Null, json!(true), json!([]), json!("other")] {
            let mut bad = params.clone();
            bad["credit_history"] = invalid;
            before_discovery(bad);
        }
        params["computers"] = json!("this");
        before_discovery(params.clone());
        params.as_object_mut().unwrap().remove("computers");
        before_discovery(params.clone());

        params["v"] = json!(1);
        params["part"] = json!(part);
        params["now_ms"] = json!(500);
        let schema = ops::operation_params_schema(ops::OP_SHARE_READ);
        assert!(ops::tests::schema_accepts(&schema, &params).is_err());
        assert_eq!(
            ops::dispatch_share_read(&state, params.clone())
                .unwrap_err()
                .0,
            "malformed"
        );
        params.as_object_mut().unwrap().remove("credit_history");
        params["credit_conflicts"] = json!({"time_zone":"UTC","pairs":[["payer","1970-01"]]});
        assert!(
            ops::tests::schema_accepts(&schema, &params).is_ok(),
            "{params}"
        );
    }
}
