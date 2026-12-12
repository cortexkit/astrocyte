//! Local calendar periods for spend limits.

use chrono::{Datelike, Months, NaiveDate};
use chrono_tz::Tz;

use crate::calendar::{local_date, local_midnight_ms};

/// The system's IANA zone, or UTC if it could not be resolved. The module
/// publishes [`Self::health_detail`] in served health.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetTimezone {
    Local(Tz),
    UtcFallback,
}

impl BudgetTimezone {
    /// Reads the current system zone. Reconciliation resolves it afresh so
    /// a system zone change does not require restarting the module.
    pub fn system() -> Self {
        Self::from_system_name(iana_time_zone::get_timezone().ok().as_deref())
    }

    fn from_system_name(name: Option<&str>) -> Self {
        name.and_then(Self::from_iana).unwrap_or(Self::UtcFallback)
    }

    pub fn from_iana(name: &str) -> Option<Self> {
        name.parse().ok().map(Self::Local)
    }

    pub const fn zone(self) -> Tz {
        match self {
            Self::Local(zone) => zone,
            Self::UtcFallback => chrono_tz::UTC,
        }
    }

    pub const fn health_detail(self) -> Option<&'static str> {
        match self {
            Self::Local(_) => None,
            Self::UtcFallback => {
                Some("The system time zone is unavailable for spend limits; using UTC.")
            }
        }
    }
}

/// Half-open period in UTC milliseconds: `[start_ms, resets_at_ms)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeriodBounds {
    pub start_ms: i64,
    pub resets_at_ms: i64,
}

impl PeriodBounds {
    fn from_dates(zone: Tz, start: NaiveDate, end: NaiveDate) -> Option<Self> {
        Some(Self {
            start_ms: local_midnight_ms(zone, start)?,
            resets_at_ms: local_midnight_ms(zone, end)?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetPeriods {
    pub day: PeriodBounds,
    pub month: PeriodBounds,
}

impl BudgetPeriods {
    /// The local calendar day and month at `instant_ms`, or `None` if the
    /// instant or a required calendar boundary is out of range.
    pub fn at(instant_ms: i64, zone: Tz) -> Option<Self> {
        let date = local_date(instant_ms, zone)?;
        let first = date.with_day(1)?;
        let next_first = first.checked_add_months(Months::new(1))?;
        Some(Self {
            day: PeriodBounds::from_dates(zone, date, date.succ_opt()?)?,
            month: PeriodBounds::from_dates(zone, first, next_first)?,
        })
    }
}

/// Retention cutoff in the same local calendar as the current budget periods.
pub fn previous_month_start_ms(instant_ms: i64, zone: Tz) -> Option<i64> {
    let first = local_date(instant_ms, zone)?.with_day(1)?;
    local_midnight_ms(zone, first.checked_sub_months(Months::new(1))?)
}

/// The same instant as `COALESCE(occurred_at_ms, recorded_at_ms)` in the ledger.
/// A producer's occurred time is used as stated, even if it is in the future.
pub const fn budget_date_ms(occurred_at_ms: Option<i64>, recorded_at_ms: i64) -> i64 {
    match occurred_at_ms {
        Some(occurred) => occurred,
        None => recorded_at_ms,
    }
}

#[cfg(test)]
mod tests;
