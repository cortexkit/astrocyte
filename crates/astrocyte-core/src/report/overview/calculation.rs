use chrono_tz::Tz;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use super::super::{
    allowances::{shared::CreditConflicts, Billing, ReportBilling},
    fleet, read_billed_report,
    valuation::surface::{attribution_report::Batch, OrdinaryBatch},
    ReportError, ReportRequest, SpendReport,
};
use super::{SelectedReport, Selection, Slot};

/// A report or pre-fee part, identified by its slot in the validated selection.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotReport<T> {
    pub slot: Slot,
    pub report: T,
}

/// Read the entire local selection and its allowance inputs in one caller-owned
/// snapshot. `zone` is the allowance calendar, not the report time zone.
pub fn read_local(
    conn: &Connection,
    selection: &Selection,
    now_ms: i64,
    zone: Tz,
) -> Result<Vec<SlotReport<SpendReport>>, ReportError> {
    let billing = match selection.allowance_plan(conn, zone)? {
        Some(plan) => plan.billing(plan.local_usage(conn)?, [])?,
        None => Billing::in_zone(zone),
    };
    read_set(
        selection,
        |request| read_billed_report(conn, request, now_ms, &billing),
        |requests| Batch::new(requests)?.reports(conn, now_ms, &billing),
        |requests| OrdinaryBatch::new(requests)?.reports(conn, now_ms, &billing),
    )
}

/// Read the selection's pre-fee parts in one caller-owned snapshot, using the
/// established allowance fractions and the supplied valuation time (`now_ms`).
pub fn read_billed_parts(
    conn: &Connection,
    selection: &Selection,
    now_ms: i64,
    billing: &Billing,
) -> Result<Vec<SlotReport<fleet::ReportPart>>, ReportError> {
    read_projected_parts(conn, selection, now_ms, billing.into())
}

/// Collect witnesses across every selected slot before comparing or ranking them.
pub fn read_billed_parts_with_hits(
    conn: &Connection,
    selection: &Selection,
    now_ms: i64,
    billing: &Billing,
    conflicts: &CreditConflicts,
) -> Result<(Vec<SlotReport<fleet::ReportPart>>, Vec<usize>), ReportError> {
    ReportBilling::collect(billing, conflicts, |projection| {
        read_projected_parts(conn, selection, now_ms, projection)
    })
}

fn read_projected_parts(
    conn: &Connection,
    selection: &Selection,
    now_ms: i64,
    billing: ReportBilling<'_>,
) -> Result<Vec<SlotReport<fleet::ReportPart>>, ReportError> {
    read_set(
        selection,
        |request| fleet::read_projected_part(conn, request, now_ms, billing),
        |requests| Batch::new(requests)?.parts(conn, now_ms, billing),
        |requests| OrdinaryBatch::new(requests)?.parts(conn, now_ms, billing),
    )
}

fn read_set<T>(
    selection: &Selection,
    single: impl Fn(&ReportRequest) -> Result<T, ReportError>,
    batch: impl FnOnce(&[ReportRequest]) -> Result<Vec<T>, ReportError>,
    ordinary: impl Fn(&[&ReportRequest]) -> Result<Vec<T>, ReportError>,
) -> Result<Vec<SlotReport<T>>, ReportError> {
    let requests: Vec<_> = selection
        .reports()
        .iter()
        .filter(|report| is_current_batch_member(report))
        .map(|report| report.request().clone())
        .collect();
    let mut batched = if requests.is_empty() {
        Vec::new()
    } else {
        batch(&requests)?
    }
    .into_iter();

    let selected = selection.reports();
    let mut reports: Vec<_> = (0..selected.len()).map(|_| None).collect();
    for (index, report) in selected.iter().enumerate() {
        if is_current_batch_member(report) {
            reports[index] = batched.next();
        } else if report.is_attribution() {
            reports[index] = Some(single(report.request())?);
        } else if reports[index].is_none() {
            let (indices, requests): (Vec<_>, Vec<_>) = selected
                .iter()
                .enumerate()
                .skip(index)
                .filter(|(_, other)| compatible_ordinary(report, other))
                .map(|(index, report)| (index, report.request()))
                .unzip();
            for (index, output) in indices.into_iter().zip(ordinary(&requests)?) {
                reports[index] = Some(output);
            }
        }
    }
    selected
        .iter()
        .zip(reports)
        .map(|(selected, report)| {
            Ok(SlotReport {
                slot: selected.slot(),
                report: report
                    .ok_or(ReportError::Integrity("missing overview report projection"))?,
            })
        })
        .collect()
}

fn compatible_ordinary(first: &SelectedReport, other: &SelectedReport) -> bool {
    let current = |slot| matches!(slot, Slot::Current | Slot::List(_));
    !other.is_attribution()
        && current(first.slot()) == current(other.slot())
        && first.normalized_range() == other.normalized_range()
        && first.bucket_grid() == other.bucket_grid()
        && first.request().filters == other.request().filters
}

fn is_current_batch_member(report: &SelectedReport) -> bool {
    // Lists select the same current window as the split but read day buckets.
    // Batch preserves the original range grain so finished lists can fold days.
    report.is_attribution()
        && match report.slot() {
            Slot::Current => report.request().grain == "day",
            Slot::List(_) => true,
            Slot::Previous | Slot::Compare => false,
        }
}
