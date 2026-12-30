//! Monthly allowance arithmetic. Quantities use billionths of a unit; for
//! dollars this is the ledger's nanodollar scale.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

mod history;
mod usage;
pub(crate) use history::{append_history, settings_at};
pub(crate) use usage::{
    add, hour_units, measured_quantity, read_dates, read_dates_into, recent_window_start_ms,
    DatedUsage, Dates,
};
pub use usage::{read_usage, KeyUsage, LinkedCall, LinkedUsage, RecentPrice};

pub const UNIT_SCALE: i128 = 1_000_000_000;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Setting {
    pub amount: String,
    pub unit: String,
}

impl Setting {
    pub fn quantity(&self) -> Option<i128> {
        if self.unit.is_empty()
            || !self.unit.bytes().next()?.is_ascii_lowercase()
            || !self
                .unit
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        {
            return None;
        }
        let digits = if self.unit == "usd" { 2 } else { 0 };
        parse_quantity(&self.amount, digits).filter(|amount| *amount > 0)
    }
}

pub fn parse_quantity(text: &str, max_fraction_digits: usize) -> Option<i128> {
    let (whole, fraction) = match text.split_once('.') {
        Some((whole, fraction)) if !fraction.is_empty() => (whole, fraction),
        Some(_) => return None,
        None => (text, ""),
    };
    if whole.is_empty()
        || fraction.len() > max_fraction_digits.min(9)
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let fractional = if fraction.is_empty() {
        0
    } else {
        fraction.parse::<i128>().ok()? * 10_i128.pow(9 - u32::try_from(fraction.len()).ok()?)
    };
    whole
        .parse::<i128>()
        .ok()?
        .checked_mul(UNIT_SCALE)?
        .checked_add(fractional)
}

pub fn format_quantity(quantity: i128) -> String {
    let absolute = quantity.unsigned_abs();
    let scale = UNIT_SCALE.unsigned_abs();
    let sign = if quantity < 0 { "-" } else { "" };
    let whole = absolute / scale;
    let remainder = absolute % scale;
    if remainder == 0 {
        format!("{sign}{whole}")
    } else {
        let fraction = format!("{remainder:09}");
        format!("{sign}{whole}.{}", fraction.trim_end_matches('0'))
    }
}

pub type Days = BTreeMap<u32, i128>;

pub type DayFractions = BTreeMap<u32, BilledFraction>;

pub struct Billing<'a> {
    pub zone: chrono_tz::Tz,
    pub month: crate::budget_periods::PeriodBounds,
    pub keys: &'a BTreeMap<String, DayFractions>,
}

impl Billing<'_> {
    pub fn fraction(
        &self,
        at: i64,
        resolved: Option<&str>,
        selected: Option<&str>,
    ) -> Option<(&str, u32, BilledFraction)> {
        if !(self.month.start_ms..self.month.resets_at_ms).contains(&at) {
            return None;
        }
        // A producer selection may name the routing alias, not the key that paid.
        let (key, days) = self.keys.get_key_value(resolved.or(selected)?)?;
        let day = local_day(at, self.zone)?;
        let fraction = *days.get(&day)?;
        Some((key, day, fraction))
    }
}

pub fn local_day(at: i64, zone: chrono_tz::Tz) -> Option<u32> {
    use chrono::Datelike;
    Some(
        chrono::DateTime::from_timestamp_millis(at)?
            .with_timezone(&zone)
            .day(),
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BilledFraction {
    pub billed: i128,
    pub total: i128,
}

impl BilledFraction {
    pub fn apply(self, nanos: i128) -> Result<i128, String> {
        if self.billed == self.total || nanos == 0 {
            return Ok(nanos);
        }
        let divisor = gcd(self.billed, self.total);
        let numerator = nanos
            .checked_mul(self.billed / divisor)
            .ok_or("allowance value overflow")?;
        crate::money::round_nano_ratio_wide(numerator, self.total / divisor)
            .map_err(|_| "billed allowance value out of range".into())
    }
}

fn gcd(mut a: i128, mut b: i128) -> i128 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

pub fn billed_fraction(amount: i128, before: i128, today: i128) -> BilledFraction {
    if today <= 0 {
        return BilledFraction {
            billed: 1,
            total: 1,
        };
    }
    let left = amount.saturating_sub(before).max(0);
    BilledFraction {
        billed: today - left.min(today),
        total: today,
    }
}

/// Usage is grouped by local calendar day, regardless of arrival order.
pub fn day_fractions(amount: i128, days: &Days) -> DayFractions {
    let mut before = 0_i128;
    days.iter()
        .map(|(&day, &usage)| {
            let fraction = billed_fraction(amount, before, usage);
            before = before.saturating_add(usage);
            (day, fraction)
        })
        .collect()
}

#[cfg(test)]
mod tests;
