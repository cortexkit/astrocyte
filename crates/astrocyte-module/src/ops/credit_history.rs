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

pub(super) fn schema(mut schema: Value) -> Value {
    schema["properties"]["credit_history"] = json!({"enum":["shared"]});
    schema["allOf"] = json!([
        {"not": {"required":["credit_history"], "not": {
            "required":["computers"], "properties":{"computers":{"enum":["fleet"]}}
        }}},
        {"not": {"required":["credit_history","where"], "properties":{"where": {
            "required":["origin"], "properties":{"origin":{"enum":[["unmanaged"]]}}
        }}}}
    ]);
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
