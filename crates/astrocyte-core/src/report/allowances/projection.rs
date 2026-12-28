use std::{cell::RefCell, collections::BTreeSet};

use super::{local_date, one_local_day, possible_local_dates, Billing, DayFractions, ReportError};
use crate::allowance::BilledFraction;
use crate::report::allowances::shared::CreditConflicts;
use chrono::NaiveDate;

#[derive(Clone, Copy)]
pub(crate) struct Projection<'a> {
    billing: &'a Billing,
    conflicts: Option<&'a CreditConflicts>,
}

pub(crate) enum Adjustment {
    Discount(BilledFraction),
    Conflict(usize),
}

pub(crate) struct Day<'a> {
    pub(crate) date: NaiveDate,
    fractions: Option<&'a DayFractions>,
    conflicts: Option<&'a super::shared::conflicts::MonthKeys>,
}

impl Day<'_> {
    pub(crate) fn lookup(&self, key: &str) -> Option<Adjustment> {
        if let Some(&index) = self.conflicts.and_then(|keys| keys.get(key)) {
            return Some(Adjustment::Conflict(index));
        }
        self.fractions?.get(key).copied().map(Adjustment::Discount)
    }
}

impl<'a> Projection<'a> {
    pub(crate) fn new(billing: &'a Billing, conflicts: Option<&'a CreditConflicts>) -> Self {
        Self { billing, conflicts }
    }

    pub(crate) fn day(self, at: i64) -> Result<Option<Day<'a>>, ReportError> {
        let Some(conflicts) = self.conflicts else {
            return Ok(self.billing.day(at)?.map(|(date, fractions)| Day {
                date,
                fractions: Some(fractions),
                conflicts: None,
            }));
        };
        let date = local_date(at, conflicts.time_zone()).ok_or(ReportError::Calendar)?;
        let fractions = self.billing.days.get(&date);
        let conflicts = conflicts.month_keys(date);
        Ok((fractions.is_some() || conflicts.is_some()).then_some(Day {
            date,
            fractions,
            conflicts,
        }))
    }

    pub(in crate::report) fn one_local_day(self, from: i64, to: i64) -> Result<bool, ReportError> {
        match self.conflicts {
            Some(conflicts) => one_local_day(conflicts.time_zone(), from, to),
            None => self.billing.one_local_day(from, to),
        }
    }

    pub(crate) fn interval_keys(
        self,
        from: i64,
        to: i64,
    ) -> Result<BTreeSet<&'a str>, ReportError> {
        let mut keys = self.billing.interval_keys(from, to)?;
        if let Some(conflicts) = self.conflicts {
            if self.one_local_day(from, to)? {
                let date = local_date(from, conflicts.time_zone()).ok_or(ReportError::Calendar)?;
                keys.extend(conflicts.keys_between(date, date));
            } else {
                let (first, last) = possible_local_dates(from, to)?;
                keys.extend(conflicts.keys_between(first, last));
            }
        }
        Ok(keys)
    }

    pub(crate) fn span(self, from: i64, to: i64) -> Result<Option<(i64, i64)>, ReportError> {
        let free = self.billing.free_span(from, to)?;
        let Some(conflicts) = self.conflicts else {
            return Ok(free);
        };
        let (first, after) = conflicts.span()?;
        let first = first.max(from);
        let after = after.min(to);
        if first >= after {
            return Ok(free);
        }
        Ok(Some(free.map_or((first, after), |(start, end)| {
            (start.min(first), end.max(after))
        })))
    }
}

/// A selection covers several report projections with the same hit collector.
/// Only the opt-in figure entry points construct a collector.
#[derive(Clone, Copy)]
pub(in crate::report) struct ReportBilling<'a> {
    pub(in crate::report) projection: Projection<'a>,
    hits: Option<&'a RefCell<BTreeSet<usize>>>,
}

impl<'a> From<&'a Billing> for ReportBilling<'a> {
    fn from(billing: &'a Billing) -> Self {
        Self {
            projection: Projection::new(billing, None),
            hits: None,
        }
    }
}

impl ReportBilling<'_> {
    pub(in crate::report) fn collect<T>(
        billing: &Billing,
        conflicts: &CreditConflicts,
        read: impl FnOnce(ReportBilling<'_>) -> Result<T, ReportError>,
    ) -> Result<(T, Vec<usize>), ReportError> {
        let hits = RefCell::default();
        let figures = read(ReportBilling {
            projection: Projection::new(billing, Some(conflicts)),
            hits: Some(&hits),
        })?;
        Ok((figures, hits.into_inner().into_iter().collect()))
    }

    pub(in crate::report) fn hit(self, index: usize) {
        if let Some(hits) = self.hits {
            hits.borrow_mut().insert(index);
        }
    }
}
