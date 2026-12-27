use astrocyte_core::step_feed::hosts::{self, Request};
use serde_json::{json, Value};

use crate::ops::{decode::Refusal, OpResult};
use crate::state::SharedState;

pub(crate) fn decode(params: Value) -> Result<Request, Refusal> {
    let request: Request = super::typed(params, "steps hosts")?;
    if request.session.is_empty() {
        return Err(("invalid_request".into(), "session must not be empty".into()));
    }
    Ok(request)
}

pub(crate) fn read(state: &SharedState, params: Value) -> OpResult {
    let request = decode(params)?;
    let snapshot = state.with_read_op(|conn| {
        hosts::read(conn, state.step_feed().now_ms(), &request)
            .map_err(|error| ("internal".to_owned(), format!("steps hosts: {error}")))
    })?;
    Ok(json!(snapshot))
}
