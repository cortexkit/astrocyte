//! Scope selection before the existing closed public request decoders.

use serde_json::{json, Value};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Computers {
    This,
    Fleet,
}

pub(crate) fn take(
    params: &mut Value,
    code: &str,
    method_params: &str,
) -> Result<Computers, (String, String)> {
    match params
        .as_object_mut()
        .and_then(|object| object.remove("computers"))
    {
        None => Ok(Computers::This),
        Some(value) => match value.as_str() {
            Some("this") => Ok(Computers::This),
            Some("fleet") => Ok(Computers::Fleet),
            _ => Err((
                code.into(),
                format!("{method_params}: computers must be \"this\" or \"fleet\""),
            )),
        },
    }
}

pub(super) fn schema() -> Value {
    json!({"enum": ["this", "fleet"]})
}

impl Computers {
    pub(super) fn require_this(self) -> Result<(), (String, String)> {
        match self {
            Self::This => Ok(()),
            Self::Fleet => Err((
                "fleet_unavailable".into(),
                "Fleet reads are unavailable".into(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ops, state::test_state};

    #[test]
    fn computers_member_matches_the_public_read_schemas_and_preserves_local_replies() {
        let state = test_state();
        let reads = [
            (
                ops::OP_REPORT,
                json!({"grouping":[],"grain":"day","timezone":"UTC"}),
                "malformed",
            ),
            (
                ops::OP_QUOTA_HISTORY,
                json!({"from_ms":0,"to_ms":300,"grain":"hour"}),
                "malformed",
            ),
            (
                ops::OP_RUNS_LIST,
                json!({"v":2,"from_ms":0,"to_ms":300,"limit":null}),
                "invalid_request",
            ),
            (
                ops::OP_RUNS_DETAIL,
                json!({"v":2,"key":{"computer":"fixture","kind":"run","id":{"runner":"broca","run_id":"run"}},"after":null}),
                "invalid_request",
            ),
        ];
        for (method, params, code) in reads {
            let schema = ops::operation_params_schema(method);
            let call = |params| ops::dispatch_with_clock(&state, method, params, || 400);
            let mut selected = params.clone();
            selected["computers"] = json!("this");
            assert!(
                ops::tests::schema_accepts(&schema, &params).is_ok(),
                "{method}"
            );
            assert!(
                ops::tests::schema_accepts(&schema, &selected).is_ok(),
                "{method}"
            );
            assert_eq!(call(selected.clone()), call(params), "{method}");
            selected["computers"] = json!("fleet");
            assert!(
                ops::tests::schema_accepts(&schema, &selected).is_ok(),
                "{method}"
            );
            assert_eq!(
                call(selected.clone()).unwrap_err().0,
                "fleet_unavailable",
                "{method}"
            );
            for invalid in [Value::Null, json!("other"), json!([])] {
                selected["computers"] = invalid;
                assert!(
                    ops::tests::schema_accepts(&schema, &selected).is_err(),
                    "{method}"
                );
                assert_eq!(call(selected.clone()).unwrap_err().0, code, "{method}");
            }
        }
    }

    #[test]
    fn runs_v1_still_rejects_the_computers_member_for_both_version_forms() {
        let state = test_state();
        for (method, params) in [
            (ops::OP_RUNS_LIST, json!({"from_ms":0,"to_ms":300})),
            (
                ops::OP_RUNS_DETAIL,
                json!({"key":{"kind":"session","harness":"pi","session":"fixture"}}),
            ),
        ] {
            for computers in [json!("this"), json!("fleet"), Value::Null] {
                let mut supplied = params.clone();
                supplied["computers"] = computers;
                let schema = ops::operation_params_schema(method);
                assert!(ops::tests::schema_accepts(&schema, &supplied).is_err());
                assert_eq!(
                    ops::dispatch(&state, method, supplied.clone())
                        .unwrap_err()
                        .0,
                    "malformed"
                );
                supplied["v"] = json!(1);
                assert!(ops::tests::schema_accepts(&schema, &supplied).is_err());
                assert_eq!(
                    ops::dispatch(&state, method, supplied).unwrap_err().0,
                    "malformed"
                );
            }
        }
    }
}
