use std::collections::BTreeMap;

use serde::{Serialize, Serializer};

use super::super::{
    fleet::FleetReport, valuation::surface::RowValuation, AttributionCoverage, UsageQuantities,
};
use super::{
    Comparisons, ReportError, Selection, Slot, SlotReport, SpendReport, SpendRow, SpendTotal,
};
use crate::{paid_extras::PaidExtras, runs::Tokens};

/// The public display fields, borrowing amounts from finished reports. Fleet
/// callers add the transport's computer inclusion list beside these fields.
#[derive(Debug, Serialize)]
pub struct Overview<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    first_recorded_ms: Option<i64>,
    current: Chart<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compare: Option<Chart<'a>>,
    lists: Lists<'a>,
    #[serde(flatten)]
    comparisons: Comparisons,
}

#[derive(Debug, Serialize)]
struct Chart<'a> {
    totals: Totals<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows: Option<Rows<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attribution_coverage: Option<&'a AttributionCoverage>,
}

#[derive(Debug, Serialize)]
struct List<'a> {
    rows: Rows<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    attribution_coverage: Option<&'a AttributionCoverage>,
}

#[derive(Debug)]
struct Lists<'a>(Vec<(&'static str, List<'a>)>);

impl Serialize for Lists<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(key, value)| (*key, value)))
    }
}

struct ReportView<'a> {
    totals: &'a [SpendTotal],
    rows: &'a [SpendRow],
    first_recorded_ms: Option<i64>,
    coverage: Option<&'a AttributionCoverage>,
}

/// Project the ordered reports produced by `read_local`.
pub fn project<'a>(
    selection: &Selection,
    reports: &'a [SlotReport<SpendReport>],
) -> Result<Overview<'a>, ReportError> {
    project_reports(selection, reports, |report| ReportView {
        totals: &report.totals,
        rows: &report.rows,
        first_recorded_ms: report.first_recorded_ms,
        coverage: report.attribution_coverage.as_ref(),
    })
}

/// Project the ordered, fully merged reports returned by `merge`.
pub fn project_fleet<'a>(
    selection: &Selection,
    reports: &'a [SlotReport<FleetReport>],
) -> Result<Overview<'a>, ReportError> {
    project_reports(selection, reports, |report| ReportView {
        totals: &report.totals,
        rows: &report.rows,
        first_recorded_ms: report.first_recorded_ms(),
        coverage: report.attribution_coverage(),
    })
}

fn project_reports<'a, T>(
    selection: &Selection,
    reports: &'a [SlotReport<T>],
    view: impl Fn(&'a T) -> ReportView<'a>,
) -> Result<Overview<'a>, ReportError> {
    selection.check_order(reports)?;
    let [current, previous, rest @ ..] = reports else {
        return Err(ReportError::Integrity(
            "overview needs current and previous reports",
        ));
    };
    let current = view(&current.report);
    let previous = view(&previous.report);
    let comparisons = selection.compare_rows(current.rows, current.totals, previous.rows)?;
    let mut compare = None;
    let mut lists = Vec::new();
    for entry in rest {
        let report = view(&entry.report);
        match entry.slot {
            Slot::Compare => {
                compare = Some(Chart {
                    totals: Totals {
                        values: report.totals,
                        current: false,
                    },
                    rows: Some(Rows::buckets(report.rows)),
                    attribution_coverage: None,
                })
            }
            Slot::List(dimension) => lists.push((
                dimension.as_str(),
                List {
                    rows: Rows {
                        rows: report.rows,
                        bucketed: false,
                    },
                    attribution_coverage: report.coverage,
                },
            )),
            Slot::Current | Slot::Previous => {
                return Err(ReportError::Integrity(
                    "unexpected split in overview projection",
                ));
            }
        }
    }
    Ok(Overview {
        first_recorded_ms: current.first_recorded_ms,
        current: Chart {
            totals: Totals {
                values: current.totals,
                current: true,
            },
            rows: comparisons
                .paths
                .is_none()
                .then(|| Rows::buckets(current.rows)),
            attribution_coverage: current.coverage,
        },
        compare,
        lists: Lists(lists),
        comparisons,
    })
}

#[derive(Debug)]
struct Rows<'a> {
    rows: &'a [SpendRow],
    bucketed: bool,
}

impl<'a> Rows<'a> {
    fn buckets(rows: &'a [SpendRow]) -> Self {
        Self {
            rows,
            bucketed: true,
        }
    }
}

impl Serialize for Rows<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.rows.iter().map(|row| Row {
            figures: Figures {
                currency: row.currency.as_deref(),
                total_nanos: row.total_nanos,
                events_total: row.events_total,
                events_unpriced: row.events_unpriced,
                usage: (&row.usage).into(),
                valuation: (&row.valuation).into(),
            },
            bucket: self.bucketed.then_some(Bucket {
                bucket_start_ms: row.bucket_start_ms,
                bucket_end_ms: row.bucket_end_ms,
            }),
            grouping: &row.grouping,
        }))
    }
}

#[derive(Serialize)]
struct Row<'a> {
    #[serde(flatten)]
    figures: Figures<'a>,
    #[serde(flatten)]
    bucket: Option<Bucket>,
    #[serde(flatten)]
    grouping: &'a BTreeMap<String, Option<String>>,
}

#[derive(Serialize)]
struct Bucket {
    bucket_start_ms: i64,
    bucket_end_ms: i64,
}

#[derive(Debug)]
struct Totals<'a> {
    values: &'a [SpendTotal],
    current: bool,
}

impl Serialize for Totals<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.values.iter().map(|total| Total {
            figures: Figures {
                currency: total.currency.as_deref(),
                total_nanos: total.total_nanos,
                events_total: total.events_total,
                events_unpriced: total.events_unpriced,
                usage: (&total.usage).into(),
                valuation: (&total.valuation.row).into(),
            },
            paid_extras: if self.current {
                total.paid_extras
            } else {
                None
            },
            deduced_unspread_nanos: total.valuation.deduced_unspread_nanos,
            deduced_non_usd_plans: total.valuation.deduced_non_usd_plans,
            deduced_conflict_plans: total.valuation.deduced_conflict_plans,
        }))
    }
}

#[derive(Serialize)]
struct Total<'a> {
    #[serde(flatten)]
    figures: Figures<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    paid_extras: Option<PaidExtras>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deduced_unspread_nanos: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deduced_non_usd_plans: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    deduced_conflict_plans: Option<usize>,
}

#[derive(Serialize)]
struct Figures<'a> {
    currency: Option<&'a str>,
    total_nanos: i64,
    events_total: u64,
    events_unpriced: u64,
    #[serde(flatten)]
    usage: Usage<'a>,
    #[serde(flatten)]
    valuation: Valuation,
}

#[derive(Serialize)]
struct Usage<'a> {
    tokens: &'a Tokens,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    unknown_quantities: &'a BTreeMap<String, u64>,
}

impl<'a> From<&'a UsageQuantities> for Usage<'a> {
    fn from(usage: &'a UsageQuantities) -> Self {
        Self {
            tokens: &usage.tokens.counts,
            unknown_quantities: &usage.unknown_quantities,
        }
    }
}

#[derive(Serialize)]
struct Valuation {
    list_value: ListValue,
    #[serde(skip_serializing_if = "Option::is_none")]
    deduced: Option<Deduced>,
}

impl From<&RowValuation> for Valuation {
    fn from(valuation: &RowValuation) -> Self {
        let list = &valuation.list_value;
        Self {
            list_value: ListValue {
                nanos: list.nanos,
                not_yet_valued_hours: list.not_yet_valued_hours,
                base_rate_tier_untested_tokens: (list.base_rate_tier_untested_tokens != 0)
                    .then_some(list.base_rate_tier_untested_tokens),
                unvalued: Unvalued {
                    measurements: list.unvalued.measurements,
                },
            },
            deduced: valuation.deduced.as_ref().map(|deduced| Deduced {
                nanos: deduced.nanos,
                pending_days: deduced.pending_days,
            }),
        }
    }
}

#[derive(Serialize)]
struct ListValue {
    nanos: i64,
    not_yet_valued_hours: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_rate_tier_untested_tokens: Option<i64>,
    unvalued: Unvalued,
}

#[derive(Serialize)]
struct Unvalued {
    measurements: u64,
}

#[derive(Serialize)]
struct Deduced {
    nanos: i64,
    pending_days: usize,
}
