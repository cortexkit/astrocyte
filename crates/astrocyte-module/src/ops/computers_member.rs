//! Takes a read's optional `computers` member (`"this"` or `"fleet"`) out of its
//! params before the public request decoders run, because those decoders refuse
//! unknown members.

use serde::de::DeserializeOwned;
use serde_json::{json, Value};

use super::decode::Refusal;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Computers {
    This,
    Fleet,
}

/// A decoded read that can cover this computer or the whole fleet.
pub(crate) struct ComputersRead<T> {
    pub(crate) computers: Computers,
    pub(crate) request: T,
    /// The params `request` was decoded from. A fleet read sends their members
    /// on to the other computers.
    pub(crate) params: Value,
}

pub(super) fn decode<T: DeserializeOwned>(
    mut params: Value,
    code: &str,
    method_params: &str,
) -> Result<ComputersRead<T>, Refusal> {
    let computers = take(&mut params, code, method_params)?;
    let request = T::deserialize(&params)
        .map_err(|error| (code.into(), format!("{method_params}: {error}")))?;
    Ok(ComputersRead {
        computers,
        request,
        params,
    })
}

fn take(params: &mut Value, code: &str, method_params: &str) -> Result<Computers, Refusal> {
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
}
