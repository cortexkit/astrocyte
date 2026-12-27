use std::collections::BTreeMap;

use serde::Serialize;

use super::{Amounts, ChartAggregates, Figure, Group, Groups, Metric, ReportError};

pub(super) type BucketGroups<'a> = BTreeMap<(i64, i64), Bucket<'a>>;

#[derive(Default)]
pub(super) struct Bucket<'a> {
    groups: Groups<'a>,
    whole: Amounts,
    pending_days: usize,
}

impl<'a> Bucket<'a> {
    pub(super) fn observe(
        &mut self,
        key: Group<'a>,
        amounts: Amounts,
        pending_days: usize,
    ) -> Result<(), ReportError> {
        self.groups.entry(key).or_default().merge(amounts)?;
        self.whole.merge(amounts)?;
        self.pending_days = self
            .pending_days
            .checked_add(pending_days)
            .ok_or(ReportError::Arithmetic)?;
        Ok(())
    }

    fn other(&self, selected: &[Group<'_>], metric: Metric) -> Result<Cell, ReportError> {
        let mut tail: Option<Amounts> = None;
        let mut has_calls = false;
        for (&key, &amounts) in &self.groups {
            if !selected.contains(&key) {
                tail.get_or_insert_with(Amounts::default)
                    .merge_for(metric, amounts)?;
                has_calls |= amounts.has_calls();
            }
        }
        match tail {
            Some(tail) => Ok(Cell {
                figure: tail.figure(metric)?,
                has_calls,
            }),
            None => Ok(Cell::missing(metric)),
        }
    }
}

#[derive(Debug, Serialize)]
pub(super) struct PathChart {
    keys: Vec<ChartKey>,
    bars: Vec<Bar>,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum ChartKey {
    Group(Option<String>),
    Other { other: bool },
}

#[derive(Debug, Serialize)]
struct Bar {
    bucket_start_ms: i64,
    bucket_end_ms: i64,
    cells: Vec<Cell>,
    whole: Cell,
    pending_days: usize,
}

#[derive(Debug, Serialize)]
struct Cell {
    #[serde(flatten)]
    figure: Figure,
    has_calls: bool,
}

impl Cell {
    fn missing(metric: Metric) -> Self {
        // Paid and count charts render empty space as zero. Keep has_calls false
        // so this display-only zero is distinct from a group's measured zero.
        let figure = match metric {
            Metric::Paid | Metric::Tokens | Metric::Calls => Figure::new(metric.zero(), false),
            Metric::Deduced | Metric::List | Metric::Saved => Figure::default(),
        };
        Self {
            figure,
            has_calls: false,
        }
    }

    fn from_amounts(amounts: Amounts, metric: Metric) -> Result<Self, ReportError> {
        Ok(Self {
            figure: amounts.figure(metric)?,
            has_calls: amounts.has_calls(),
        })
    }
}

pub(super) fn chart(input: &ChartAggregates<'_>, metric: Metric) -> Result<PathChart, ReportError> {
    let mut ranked = Vec::new();
    for (&key, amounts) in &input.period {
        if matches!(key, Group::Named(_)) {
            ranked.push((amounts.figure(metric)?.score(), key));
        }
    }
    ranked.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let has_other = ranked.len() > 6;
    let mut selected: Vec<_> = ranked.into_iter().take(6).map(|(_, key)| key).collect();
    if input.period.contains_key(&Group::Unknown) {
        selected.push(Group::Unknown);
    }
    let mut keys: Vec<_> = selected
        .iter()
        .map(|key| ChartKey::Group(key.wire_key()))
        .collect();
    if has_other {
        keys.push(ChartKey::Other { other: true });
    }

    let mut bars = Vec::with_capacity(input.buckets.len());
    for (&(bucket_start_ms, bucket_end_ms), bucket) in &input.buckets {
        let mut cells = Vec::with_capacity(keys.len());
        for key in &selected {
            cells.push(match bucket.groups.get(key) {
                Some(&amounts) => Cell::from_amounts(amounts, metric)?,
                None => Cell::missing(metric),
            });
        }
        if has_other {
            cells.push(bucket.other(&selected, metric)?);
        }
        bars.push(Bar {
            bucket_start_ms,
            bucket_end_ms,
            cells,
            whole: Cell::from_amounts(bucket.whole, metric)?,
            pending_days: bucket.pending_days,
        });
    }
    Ok(PathChart { keys, bars })
}
