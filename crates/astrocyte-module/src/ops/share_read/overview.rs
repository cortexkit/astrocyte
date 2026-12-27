use astrocyte_core::report::overview::{
    read_billed_parts, ListDimension, OverviewGrain, OverviewPart, Selection, SelectionRequest,
    Split,
};

use super::{
    billing, closed_object, decode_members, json, malformed, map_report_error,
    operation_params_schema, valuation_clock, Billing, Map, OpResult, Origin, Refusal, SharedState,
    Value,
};

pub(super) struct Request {
    selection: Selection,
    now_ms: i64,
    billing: Billing,
}

impl Request {
    pub(super) fn decode(mut members: Map<String, Value>) -> Result<Self, Refusal> {
        let now_ms = valuation_clock(&mut members)?;
        let allowance = members.remove("allowance");
        if allowance.as_ref().is_some_and(|part| !part.is_object()) {
            return Err(malformed("allowance must be an object"));
        }
        let request: SelectionRequest = decode_members(members)?;
        if !request.has_explicit_origin() {
            return Err(malformed("overview requires where.origin"));
        }
        let selection = request.validate().map_err(map_report_error)?;
        if selection.origin() == Origin::Unmanaged && allowance.is_some() {
            return Err(malformed("allowance is not allowed with unmanaged origin"));
        }
        Ok(Self {
            selection,
            now_ms,
            billing: billing(allowance)?,
        })
    }

    pub(super) fn read(self, state: &SharedState) -> OpResult {
        let reports = state.with_read_op(|conn| {
            read_billed_parts(conn, &self.selection, self.now_ms, &self.billing)
                .map_err(map_report_error)
        })?;
        let part = OverviewPart {
            selection: self.selection.request().clone(),
            now_ms: self.now_ms,
            reports,
        };
        let encoded = part.encode_compact().map_err(map_report_error)?;
        Ok(json!({"overview_v1":encoded}))
    }
}

/// The common selection shape before adding routing or peer-only members.
pub(in crate::ops) fn selection_schema() -> Value {
    let integer = json!({"type":"integer", "minimum": i64::MIN, "maximum": i64::MAX});
    let window = closed_object(
        &["from_ms", "to_ms", "compare_to_ms"],
        json!({"from_ms":integer,"to_ms":integer,"compare_to_ms":integer}),
    );
    let grain = json!({"enum": OverviewGrain::NAMES});
    let report = operation_params_schema(crate::ops::OP_REPORT);
    closed_object(
        &["timezone", "current", "previous", "grain", "split", "lists"],
        json!({
            "timezone": {"type":"string"},
            "where": report["properties"]["where"],
            "current": window,
            "previous": window,
            "grain": grain,
            "compare_grain": grain,
            "split": {"enum": Split::NAMES},
            "lists": {"type":"array", "maxItems":SelectionRequest::MAX_LISTS,
                "items":{"enum": ListDimension::NAMES}},
        }),
    )
}
