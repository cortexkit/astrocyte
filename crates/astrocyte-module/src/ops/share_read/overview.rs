use astrocyte_core::report::overview::{
    read_billed_parts, read_billed_parts_with_hits, ListDimension, OverviewGrain, OverviewPart,
    Selection, SelectionRequest, Split,
};

use super::{
    closed_object, decode_members, json, malformed, map_report_error, operation_params_schema,
    refuse_unmanaged_credit, valuation_clock, wire_value, FigureCredit, FigureReply, Map, Origin,
    Refusal, ShareResult, SharedState, Value,
};

pub(super) struct Request {
    selection: Selection,
    now_ms: i64,
    credit: FigureCredit,
}

impl Request {
    pub(super) fn decode(mut members: Map<String, Value>) -> Result<Self, Refusal> {
        let now_ms = valuation_clock(&mut members)?;
        let allowance = members.remove("allowance");
        let conflicts = members.remove("credit_conflicts");
        if allowance.as_ref().is_some_and(|part| !part.is_object()) {
            return Err(malformed("allowance must be an object"));
        }
        let request: SelectionRequest = decode_members(members)?;
        if !request.has_explicit_origin() {
            return Err(malformed("overview requires where.origin"));
        }
        let selection = request.validate().map_err(map_report_error)?;
        if selection.origin() == Origin::Unmanaged {
            refuse_unmanaged_credit(&allowance, &conflicts)?;
        }
        Ok(Self {
            selection,
            now_ms,
            credit: FigureCredit::decode(allowance, conflicts)?,
        })
    }

    pub(super) fn read(self, state: &SharedState, routed: bool) -> ShareResult {
        let (reports, hits) = state.with_read_op(|conn| {
            if let Some(conflicts) = &self.credit.conflicts {
                read_billed_parts_with_hits(
                    conn,
                    &self.selection,
                    self.now_ms,
                    &self.credit.billing,
                    conflicts,
                )
                .map(|(reports, hits)| (reports, Some(hits)))
            } else {
                read_billed_parts(conn, &self.selection, self.now_ms, &self.credit.billing)
                    .map(|reports| (reports, None))
            }
            .map_err(map_report_error)
        })?;
        let part = OverviewPart {
            selection: self.selection.request().clone(),
            now_ms: self.now_ms,
            reports,
        };
        let encoded = part.encode_compact().map_err(map_report_error)?;
        let figures = json!({"overview_v1":encoded});
        if let Some(credit_hits) = hits {
            wire_value(
                FigureReply {
                    figures,
                    credit_hits,
                    row_hits: None,
                },
                routed,
            )
        } else {
            Ok(figures)
        }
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
