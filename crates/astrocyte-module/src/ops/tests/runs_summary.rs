use super::{schema_accepts, *};

fn share_request(mut params: Value) -> Value {
    params["v"] = json!(1);
    params["part"] = json!("runs_detail");
    params["now_ms"] = json!(500);
    params
}

#[test]
fn runs_summary_request_shapes_match_the_public_and_share_schemas() {
    let state = test_state();
    let computer = "00000000000000000000000000000001";
    state.identify_budget_computer(Some(computer.parse().unwrap()));
    let params = json!({"v":2,"key":{"computer":computer,"kind":"run",
        "id":{"runner":"broca","run_id":"missing"}}});
    let public = operation_params_schema(OP_RUNS_DETAIL);
    let share = share_read::params_schema();
    for (fields, schema_valid, public_code, share_code) in [
        (json!({"view":"summary"}), true, "not_found", "not_found"),
        (
            json!({"view":"summary","from_ms":0,"to_ms":20}),
            true,
            "not_found",
            "not_found",
        ),
        (
            json!({"view":"summary","from_ms":0}),
            false,
            "invalid_range",
            "invalid_range",
        ),
        (
            json!({"view":"summary","to_ms":20}),
            false,
            "invalid_range",
            "invalid_range",
        ),
        (
            json!({"view":"summary","from_ms":null,"to_ms":20}),
            false,
            "invalid_request",
            "malformed",
        ),
        (json!({"view":null}), false, "invalid_request", "malformed"),
        (
            json!({"view":"page"}),
            false,
            "invalid_request",
            "malformed",
        ),
        (
            json!({"view":"summary","limit":null}),
            false,
            "invalid_request",
            "malformed",
        ),
        (
            json!({"view":"summary","after":null}),
            false,
            "invalid_request",
            "malformed",
        ),
        (
            json!({"view":"summary","limit":50}),
            false,
            "invalid_request",
            "malformed",
        ),
        (
            json!({"view":"summary","after":"cursor"}),
            false,
            "invalid_request",
            "malformed",
        ),
        (
            json!({"view":"summary","extra":true}),
            false,
            "invalid_request",
            "malformed",
        ),
    ] {
        let mut candidate = params.clone();
        candidate
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let share_candidate = share_request(candidate.clone());
        assert_eq!(
            schema_accepts(&public, &candidate).is_ok(),
            schema_valid,
            "{candidate}"
        );
        assert_eq!(
            schema_accepts(&share, &share_candidate).is_ok(),
            schema_valid,
            "{share_candidate}"
        );
        assert_eq!(
            dispatch(&state, OP_RUNS_DETAIL, candidate).unwrap_err().0,
            public_code,
            "{fields}"
        );
        assert_eq!(
            dispatch_share_read(&state, share_candidate).unwrap_err().0,
            share_code,
            "{fields}"
        );
    }

    let mut legacy = params;
    legacy["limit"] = Value::Null;
    legacy["after"] = Value::Null;
    assert!(schema_accepts(&public, &legacy).is_ok());
    assert_eq!(
        dispatch(&state, OP_RUNS_DETAIL, legacy.clone())
            .unwrap_err()
            .0,
        "not_found"
    );
    assert_eq!(
        dispatch_share_read(&state, share_request(legacy))
            .unwrap_err()
            .0,
        "malformed"
    );
}
