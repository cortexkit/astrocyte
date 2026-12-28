//! Select the reports behind Overview and compare their results for display.

mod amounts;
mod calculation;
mod paths;
mod peer;
mod projection;
mod selection;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use serde::Serialize;

use super::{ReportError, SpendReport, SpendRow, SpendTotal};
use amounts::{main_currency, Amounts};
pub use calculation::{read_billed_parts, read_billed_parts_with_hits, read_local, SlotReport};
use paths::{BucketGroups, PathChart};
pub use peer::{check_peer, merge, OverviewPart};
pub use projection::{project, project_fleet, Overview};
pub use selection::{
    ListDimension, OverviewGrain, SelectedReport, Selection, SelectionRequest, Slot, Split,
};

#[derive(Debug, Serialize)]
pub struct Comparisons {
    changes: Metrics<Changes>,
    #[serde(skip_serializing_if = "Option::is_none")]
    paths: Option<Metrics<PathChart>>,
}

#[derive(Debug, Serialize)]
struct Metrics<T> {
    deduced: T,
    list: T,
    paid: T,
    saved: T,
    tokens: T,
    calls: T,
}

impl<T> Metrics<T> {
    fn try_from_fn(
        mut run: impl FnMut(Metric) -> Result<T, ReportError>,
    ) -> Result<Self, ReportError> {
        Ok(Self {
            deduced: run(Metric::Deduced)?,
            list: run(Metric::List)?,
            paid: run(Metric::Paid)?,
            saved: run(Metric::Saved)?,
            tokens: run(Metric::Tokens)?,
            calls: run(Metric::Calls)?,
        })
    }
}

#[derive(Clone, Copy)]
enum Metric {
    Deduced,
    List,
    Paid,
    Saved,
    Tokens,
    Calls,
}

impl Metric {
    fn zero(self) -> Amount {
        match self {
            Self::Deduced | Self::List | Self::Paid | Self::Saved => Amount::Money(0),
            Self::Tokens | Self::Calls => Amount::Count(0),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(untagged)]
enum Amount {
    Money(i64),
    Count(u64),
}

impl Amount {
    fn display_units(self) -> f64 {
        match self {
            Self::Money(nanos) => nanos as f64 / 1e9,
            Self::Count(count) => count as f64,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
struct Figure {
    amount: Option<Amount>,
    bound: bool,
}

impl Figure {
    fn new(amount: Amount, bound: bool) -> Self {
        Self {
            amount: Some(amount),
            bound,
        }
    }

    fn score(self) -> f64 {
        self.amount.map_or(0.0, Amount::display_units).max(0.0)
    }
}

// Derived ordering puts Unknown after every named key, including on score ties.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Group<'a> {
    Named(&'a str),
    Unknown,
}

impl Group<'_> {
    fn wire_key(self) -> Option<String> {
        match self {
            Self::Named(name) => Some(name.to_owned()),
            Self::Unknown => None,
        }
    }
}

type Groups<'a> = BTreeMap<Group<'a>, Amounts>;

#[derive(Default)]
struct Aggregates<'a> {
    comparable: Groups<'a>,
    chart: Option<ChartAggregates<'a>>,
}

#[derive(Default)]
struct ChartAggregates<'a> {
    period: Groups<'a>,
    buckets: BucketGroups<'a>,
}

impl<'a> Aggregates<'a> {
    fn collect(
        rows: &'a [SpendRow],
        split: &str,
        cutoff: Option<i64>,
        currency: &str,
        chart: bool,
    ) -> Result<Self, ReportError> {
        let mut result = Self {
            chart: chart.then(ChartAggregates::default),
            ..Self::default()
        };
        for row in rows {
            let comparable = cutoff.is_some_and(|end| row.bucket_start_ms < end);
            if !comparable && !chart {
                continue;
            }
            let key = row
                .grouping
                .get(split)
                .ok_or(ReportError::Integrity("overview row lacks its split key"))?
                .as_deref()
                .map_or(Group::Unknown, Group::Named);
            let amounts = Amounts::from_row(row, currency)?;
            if comparable {
                result.comparable.entry(key).or_default().merge(amounts)?;
            }
            if let Some(chart) = &mut result.chart {
                chart.period.entry(key).or_default().merge(amounts)?;
                chart
                    .buckets
                    .entry((row.bucket_start_ms, row.bucket_end_ms))
                    .or_default()
                    .observe(
                        key,
                        amounts,
                        row.valuation
                            .deduced
                            .as_ref()
                            .map_or(0, |value| value.pending_days),
                    )?;
            }
        }
        Ok(result)
    }
}

#[derive(Debug, Serialize)]
struct Changes {
    unvalued: bool,
    rows: Vec<Change>,
}

#[derive(Debug, Serialize)]
struct Change {
    key: Option<String>,
    previous: Amount,
    current: Amount,
}

fn comparable_amount(
    group: Option<&Amounts>,
    metric: Metric,
) -> Result<Option<Amount>, ReportError> {
    let Some(group) = group else {
        return Ok(Some(metric.zero()));
    };
    let value = group.figure(metric)?;
    if matches!(metric, Metric::Deduced) && value.bound {
        Ok(None)
    } else {
        Ok(value.amount)
    }
}

fn changes(
    current: &Groups<'_>,
    previous: &Groups<'_>,
    metric: Metric,
) -> Result<Changes, ReportError> {
    let keys = current
        .keys()
        .chain(previous.keys().filter(|key| !current.contains_key(*key)));
    let mut unvalued = false;
    let mut rows = Vec::new();
    for &key in keys {
        let (Some(prior), Some(now)) = (
            comparable_amount(previous.get(&key), metric)?,
            comparable_amount(current.get(&key), metric)?,
        ) else {
            unvalued = true;
            continue;
        };
        let difference = (now.display_units() - prior.display_units()).abs();
        if difference > 0.0 {
            rows.push((difference, key, prior, now));
        }
    }
    rows.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let rows = rows
        .into_iter()
        .take(6)
        .map(|(_, key, previous, current)| Change {
            key: key.wire_key(),
            previous,
            current,
        })
        .collect();
    Ok(Changes { unvalued, rows })
}

/// Rank changes in the comparable buckets of two reports at `split`. For a
/// `project` split, also reduce the whole current report to path chart series.
pub fn comparisons(
    current: &SpendReport,
    previous: &SpendReport,
    split: &str,
    current_compare_to_ms: i64,
    previous_compare_to_ms: i64,
) -> Result<Comparisons, ReportError> {
    comparisons_with_cutoffs(
        &current.rows,
        &current.totals,
        &previous.rows,
        split,
        Some(current_compare_to_ms),
        Some(previous_compare_to_ms),
    )
}

fn comparisons_with_cutoffs(
    current: &[SpendRow],
    totals: &[SpendTotal],
    previous: &[SpendRow],
    split: &str,
    current_compare_to_ms: Option<i64>,
    previous_compare_to_ms: Option<i64>,
) -> Result<Comparisons, ReportError> {
    let currency = main_currency(totals)?;
    let current = Aggregates::collect(
        current,
        split,
        current_compare_to_ms,
        currency,
        split == "project",
    )?;
    let previous = Aggregates::collect(previous, split, previous_compare_to_ms, currency, false)?;
    Ok(Comparisons {
        changes: Metrics::try_from_fn(|metric| {
            changes(&current.comparable, &previous.comparable, metric)
        })?,
        paths: current
            .chart
            .map(|chart| Metrics::try_from_fn(|metric| paths::chart(&chart, metric)))
            .transpose()?,
    })
}
