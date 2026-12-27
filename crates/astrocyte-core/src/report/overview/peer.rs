use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::super::fleet::{self, FleetReport, ReportPart};
use super::{ReportError, Selection, SelectionRequest, SlotReport};

/// Private reply carrying one computer's pre-fee reports for an `overview`
/// request to `spend.share.read`.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OverviewPart {
    pub selection: SelectionRequest,
    pub now_ms: i64,
    pub reports: Vec<SlotReport<ReportPart>>,
}

/// Check a peer's entire reply against the original selection and valuation
/// clock. The asker must discard all of the peer's parts on any failure.
pub fn check_peer(
    selection: &Selection,
    now_ms: i64,
    computer: &str,
    reply: &OverviewPart,
) -> Result<(), ReportError> {
    if &reply.selection != selection.request() || reply.now_ms != now_ms {
        return Err(ReportError::Integrity(
            "overview peer echoed a different selection or clock",
        ));
    }
    selection.check_order(&reply.reports)?;
    let first_recorded_ms = reply
        .reports
        .first()
        .and_then(|entry| entry.report.first_recorded_ms());
    for (selected, entry) in selection.reports().iter().zip(&reply.reports) {
        let part = &entry.report;
        if part.first_recorded_ms() != first_recorded_ms {
            return Err(ReportError::Integrity(
                "overview peer slots disagree on the earliest date",
            ));
        }
        if part.has_attribution_coverage() != selected.is_attribution() {
            return Err(ReportError::Integrity(
                "overview peer slot has unexpected attribution coverage",
            ));
        }
        let (timezone, grain) = selected.bucket_grid();
        let request = selected.request();
        part.check_buckets(
            &request.grouping,
            selected.normalized_range(),
            timezone,
            grain,
        )?;
        fleet::check_single_part(request, now_ms, computer, part)?;
    }
    Ok(())
}

/// Merge every slot from the local read and the peers accepted by `check_peer`.
/// No comparison or chart is ranked until all slots have merged successfully.
pub fn merge(
    selection: &Selection,
    now_ms: i64,
    local_id: &str,
    parts: BTreeMap<String, Vec<SlotReport<ReportPart>>>,
) -> Result<Vec<SlotReport<FleetReport>>, ReportError> {
    for reports in parts.values() {
        selection.check_order(reports)?;
    }
    let mut computers: Vec<_> = parts
        .into_iter()
        .map(|(id, reports)| (id, reports.into_iter()))
        .collect();
    selection
        .reports()
        .iter()
        .map(|selected| {
            let parts = computers
                .iter_mut()
                .map(|(id, reports)| {
                    let entry = reports
                        .next()
                        .ok_or(ReportError::Integrity("missing overview merge slot"))?;
                    Ok((id.clone(), entry.report))
                })
                .collect::<Result<_, ReportError>>()?;
            let merged = fleet::merge(selected.request(), now_ms, local_id, parts)?;
            Ok(SlotReport {
                slot: selected.slot(),
                report: merged.report,
            })
        })
        .collect()
}
