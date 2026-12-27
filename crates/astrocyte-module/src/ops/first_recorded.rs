use astrocyte_core::{fleet_runs::Computer, report::first_recorded_ms, usage_origin::Origin};
use serde::Serialize;
use serde_json::{json, Value};

use super::{computers_member::Computers, decode, map_report_error, OpResult};
use crate::{fleet, state::SharedState};

#[derive(Serialize)]
struct Reply {
    #[serde(skip_serializing_if = "Option::is_none")]
    first_recorded_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    computers: Option<Vec<Computer>>,
}

pub(super) fn dispatch(state: &SharedState, params: Value) -> OpResult {
    let read = decode::first_recorded(params)?;
    let origin = read.request.origin;
    let (first_recorded_ms, computers) = match read.computers {
        Computers::This => (local(state, origin)?, None),
        Computers::Fleet => {
            let (date, computers) = fleet::read_first_recorded(state, origin)?;
            (date, Some(computers))
        }
    };
    serde_json::to_value(Reply {
        first_recorded_ms,
        computers,
    })
    .map_err(|error| ("internal".into(), format!("first recorded reply: {error}")))
}

pub(in crate::ops) fn local(
    state: &SharedState,
    origin: Origin,
) -> Result<Option<i64>, decode::Refusal> {
    state.with_read_op(|conn| first_recorded_ms(conn, origin).map_err(map_report_error))
}

pub(super) fn origin_schema() -> Value {
    json!({"enum": [Origin::CortexKit, Origin::Unmanaged]})
}
