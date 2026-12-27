use astrocyte_core::report::overview::{self, Selection, SelectionRequest};
use serde_json::Value;

use super::{computers_member, decode::Refusal, map_report_error, share_read, OpResult};
use crate::{fleet, state::SharedState};

pub(super) fn params_schema() -> Value {
    let mut schema = share_read::overview::selection_schema();
    schema["properties"]["computers"] = computers_member::schema();
    schema
}

pub(super) fn decode(params: Value) -> Result<(computers_member::Computers, Selection), Refusal> {
    let read = computers_member::decode::<SelectionRequest>(params, "malformed", "spend.overview")?;
    let selection = read.request.validate().map_err(map_report_error)?;
    Ok((read.computers, selection))
}

pub(super) fn dispatch(
    state: &SharedState,
    params: Value,
    clock: impl FnOnce() -> i64,
) -> OpResult {
    let (computers, selection) = decode(params)?;
    let now = clock();
    if computers == computers_member::Computers::Fleet {
        return fleet::read_overview(state, &selection, now);
    }
    let zone = state.allowance_time_zone().zone();
    let reports = state.with_read_op(|conn| {
        overview::read_local(conn, &selection, now, zone).map_err(map_report_error)
    })?;
    let response = overview::project(&selection, &reports).map_err(map_report_error)?;
    serde_json::to_value(response)
        .map_err(|error| ("internal".into(), format!("overview reply: {error}")))
}

#[cfg(test)]
pub(super) fn params() -> Value {
    serde_json::json!({
        "timezone": "UTC",
        "current": {"from_ms": 86_400_000, "to_ms": 172_800_000, "compare_to_ms": 172_800_000},
        "previous": {"from_ms": 0, "to_ms": 86_400_000, "compare_to_ms": 0},
        "grain": "day",
        "split": "model",
        "lists": ["provider"],
    })
}

#[cfg(test)]
mod tests;
