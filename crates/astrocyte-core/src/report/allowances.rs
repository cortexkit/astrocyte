//! Whole-month usage and the fractions applied by spend reports.
use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Datelike, Months, NaiveDate, Offset};
use chrono_tz::Tz;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use super::{analytics, ParsedReport, ReportError, ReportRequest};
use crate::allowance::{
    billed_fraction, format_quantity, parse_quantity, BilledFraction, Days, Setting,
};
use crate::budget_periods::PeriodBounds;
use crate::calendar::{local_date, local_midnight_ms};

const MAX_KEYS: usize = 64;
const MAX_MONTHS: u32 = 14;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageKey {
    credential: String,
    unit: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageRequest {
    keys: Vec<UsageKey>,
    time_zone: String,
    from_ms: i64,
    to_ms: i64,
}

pub type UsagePart = BTreeMap<String, Vec<(String, String)>>;
type Usage = BTreeMap<String, BTreeMap<NaiveDate, i128>>;

pub struct UsageTotals(Usage);

fn month_of(date: NaiveDate) -> NaiveDate {
    date.with_day(1).expect("every month has a first day")
}

fn midnight(zone: Tz, date: NaiveDate) -> Result<i64, ReportError> {
    local_midnight_ms(zone, date).ok_or(ReportError::Calendar)
}

impl UsageRequest {
    pub fn validate(&self) -> Result<Tz, &'static str> {
        if !(1..=MAX_KEYS).contains(&self.keys.len()) {
            return Err("allowance usage needs 1 to 64 keys");
        }
        let mut ids = BTreeSet::new();
        for key in &self.keys {
            if key.credential.is_empty()
                || !ids.insert(&key.credential)
                || (Setting {
                    amount: "1".into(),
                    unit: key.unit.clone(),
                })
                .quantity()
                .is_none()
            {
                return Err("allowance usage needs distinct credentials and valid units");
            }
        }
        let zone = self
            .time_zone
            .parse()
            .map_err(|_| "invalid allowance time zone")?;
        let first = month_of(local_date(self.from_ms, zone).ok_or("invalid allowance range")?);
        let whole_months = local_midnight_ms(zone, first) == Some(self.from_ms)
            && (1..=MAX_MONTHS).any(|months| {
                first
                    .checked_add_months(Months::new(months))
                    .and_then(|date| local_midnight_ms(zone, date))
                    == Some(self.to_ms)
            });
        if !whole_months {
            return Err("allowance usage range must cover 1 to 14 whole months");
        }
        Ok(zone)
    }

    fn read(&self, conn: &Connection, zone: Tz) -> Result<Usage, ReportError> {
        let units = self
            .keys
            .iter()
            .map(|key| (key.credential.as_str(), key.unit.as_str()))
            .collect();
        crate::allowance::read_dates(conn, self.from_ms, self.to_ms, zone, &units)
            .map_err(ReportError::Allowance)
    }

    pub fn read_part(&self, conn: &Connection) -> Result<UsagePart, ReportError> {
        let zone = self.validate().map_err(ReportError::Integrity)?;
        let mut usage = self.read(conn, zone)?;
        Ok(self
            .keys
            .iter()
            .map(|key| {
                let days = usage.remove(&key.credential).unwrap_or_default();
                let days = days
                    .into_iter()
                    .map(|(date, amount)| {
                        let amount = if key.unit == "usd" {
                            amount.to_string()
                        } else {
                            format_quantity(amount)
                        };
                        (date.to_string(), amount)
                    })
                    .collect();
                (key.credential.clone(), days)
            })
            .collect())
    }

    fn decode(&self, zone: Tz, mut part: UsagePart) -> Option<Usage> {
        if part.len() != self.keys.len() {
            return None;
        }
        self.keys
            .iter()
            .map(|key| {
                let mut days = BTreeMap::new();
                for (day, amount) in part.remove(&key.credential)? {
                    let date: NaiveDate = day.parse().ok()?;
                    let at = local_midnight_ms(zone, date)?;
                    let amount = if key.unit == "usd" {
                        amount.parse().ok()?
                    } else {
                        parse_quantity(&amount, 9)?
                    };
                    if !(self.from_ms..self.to_ms).contains(&at)
                        || amount <= 0
                        || days.insert(date, amount).is_some()
                    {
                        return None;
                    }
                }
                Some((key.credential.clone(), days))
            })
            .collect()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AllowancePart {
    time_zone: String,
    fractions: BTreeMap<String, BTreeMap<String, [String; 2]>>,
}

type DayFractions = BTreeMap<String, BilledFraction>;
type BillingDay<'a> = (NaiveDate, &'a DayFractions);

pub struct Billing {
    pub(super) zone: Tz,
    days: BTreeMap<NaiveDate, DayFractions>,
}

impl Default for Billing {
    fn default() -> Self {
        Self {
            zone: chrono_tz::UTC,
            days: BTreeMap::new(),
        }
    }
}

impl Billing {
    pub fn from_part(part: AllowancePart) -> Result<Self, &'static str> {
        let zone = part
            .time_zone
            .parse()
            .map_err(|_| "invalid allowance time zone")?;
        let mut billing = Self {
            zone,
            days: BTreeMap::new(),
        };
        for (key, dates) in part.fractions {
            if key.is_empty() || dates.is_empty() {
                return Err("empty allowance key or dates");
            }
            for (date, [billed, total]) in dates {
                let date = date.parse().map_err(|_| "invalid allowance date")?;
                let billed = billed.parse().map_err(|_| "invalid allowance numerator")?;
                let total = total.parse().map_err(|_| "invalid allowance denominator")?;
                if billed < 0 || billed >= total {
                    return Err("allowance fractions must be nonnegative and less than one");
                }
                if billing
                    .days
                    .entry(date)
                    .or_default()
                    .insert(key.clone(), BilledFraction { billed, total })
                    .is_some()
                {
                    return Err("duplicate allowance date");
                }
            }
        }
        Ok(billing)
    }

    pub fn part(&self) -> Option<AllowancePart> {
        if self.days.is_empty() {
            return None;
        }
        let mut fractions = BTreeMap::<_, BTreeMap<_, _>>::new();
        for (date, keys) in &self.days {
            for (key, fraction) in keys {
                fractions.entry(key.clone()).or_default().insert(
                    date.to_string(),
                    [fraction.billed.to_string(), fraction.total.to_string()],
                );
            }
        }
        Some(AllowancePart {
            time_zone: self.zone.name().into(),
            fractions,
        })
    }

    pub(super) fn day(&self, at: i64) -> Result<Option<BillingDay<'_>>, ReportError> {
        if self.days.is_empty() {
            return Ok(None);
        }
        let date = local_date(at, self.zone).ok_or(ReportError::Calendar)?;
        Ok(self.days.get(&date).map(|keys| (date, keys)))
    }

    pub(super) fn one_local_day(&self, from: i64, to: i64) -> Result<bool, ReportError> {
        if self.days.is_empty() {
            return Ok(true);
        }
        let first = DateTime::from_timestamp_millis(from).ok_or(ReportError::Calendar)?;
        let last = DateTime::from_timestamp_millis(to - 1).ok_or(ReportError::Calendar)?;
        // Even when the endpoints are on the same date, a clock change near
        // midnight can visit another date in the middle of the hour.
        Ok(first.with_timezone(&self.zone).offset().fix()
            == last.with_timezone(&self.zone).offset().fix()
            && local_date(from, self.zone) == local_date(to - 1, self.zone))
    }

    pub(super) fn interval_keys(&self, from: i64, to: i64) -> Result<BTreeSet<&str>, ReportError> {
        if self.one_local_day(from, to)? {
            return Ok(self
                .day(from)?
                .into_iter()
                .flat_map(|(_, keys)| keys.keys().map(String::as_str))
                .collect());
        }
        // An IANA offset is less than a day in either direction. Include every
        // possible local date, then look up each stored call's actual local date.
        let first = local_date(from, chrono_tz::UTC)
            .and_then(|date| date.pred_opt())
            .ok_or(ReportError::Calendar)?;
        let last = local_date(to - 1, chrono_tz::UTC)
            .and_then(|date| date.succ_opt())
            .ok_or(ReportError::Calendar)?;
        Ok(self
            .days
            .range(first..=last)
            .flat_map(|(_, keys)| keys.keys().map(String::as_str))
            .collect())
    }
}

pub struct Plan {
    zone: Tz,
    requests: Vec<UsageRequest>,
    settings: BTreeMap<NaiveDate, BTreeMap<String, Setting>>,
}

impl Plan {
    pub fn load(
        conn: &Connection,
        request: &ReportRequest,
        zone: Tz,
        fleet_now: Option<i64>,
    ) -> Result<Self, ReportError> {
        let mut plan = Self {
            zone,
            requests: Vec::new(),
            settings: BTreeMap::new(),
        };
        let mut ordinary = request.clone();
        if ordinary.grain == "range" {
            ordinary.grain = "day".into();
        }
        if analytics::attribution_request(request)? {
            ordinary
                .grouping
                .retain(|name| !analytics::is_attribution_dimension(name));
            ordinary
                .filters
                .retain(|name, _| !analytics::is_attribution_dimension(name));
        }
        let parsed = ParsedReport::new(&ordinary)?;
        // Historical report readers can still open stores from before the
        // allowance migration. Those stores have no historical credit to apply.
        if !conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='vault_allowance_history' AND type='table')",
            [],
            |row| row.get::<_, bool>(0),
        )? {
            return Ok(plan);
        }
        let first_history: Option<String> = conn.query_row(
            "SELECT MIN(effective_month) FROM vault_allowance_history WHERE amount IS NOT NULL",
            [],
            |row| row.get(0),
        )?;
        let Some(first_history) = first_history else {
            return Ok(plan);
        };
        let first_history: NaiveDate = format!("{first_history}-01")
            .parse()
            .map_err(|_| ReportError::Integrity("invalid allowance history month"))?;
        let date = |instant| {
            local_date(instant, zone)
                .map(month_of)
                .ok_or(ReportError::Calendar)
        };
        let (mut month, last) = if let Some((from, to)) = parsed.range {
            (date(from)?.max(first_history), date(to - 1)?)
        } else if let Some(now) = fleet_now {
            (first_history, date(now)?)
        } else {
            let (first, last): (Option<i64>, Option<i64>) = conn.query_row(
                "SELECT MIN(hour_number),MAX(hour_number) FROM summary_hour WHERE kind=0",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            let Some((first, last)) = first.zip(last) else {
                return Ok(plan);
            };
            let hour_ms = |hour: i64| hour.checked_mul(3_600_000).ok_or(ReportError::Calendar);
            (
                date(hour_ms(first)?)?.max(first_history),
                date(
                    hour_ms(last)?
                        .checked_add(3_599_999)
                        .ok_or(ReportError::Calendar)?,
                )?,
            )
        };
        let mut batches = BTreeMap::<Vec<UsageKey>, (NaiveDate, usize)>::new();
        while month <= last {
            let settings = crate::allowance::settings_at(conn, &month.format("%Y-%m").to_string())?;
            let next = month
                .checked_add_months(Months::new(1))
                .ok_or(ReportError::Calendar)?;
            let from_ms = midnight(zone, month)?;
            let to_ms = midnight(zone, next)?;
            let keys = settings
                .iter()
                .map(|(credential, setting)| UsageKey {
                    credential: credential.clone(),
                    unit: setting.unit.clone(),
                })
                .collect::<Vec<_>>();
            for chunk in keys.chunks(MAX_KEYS) {
                if let Some(&(first, index)) = batches.get(chunk) {
                    let request = &mut plan.requests[index];
                    if request.to_ms == from_ms
                        && first
                            .checked_add_months(Months::new(MAX_MONTHS))
                            .is_some_and(|end| next <= end)
                    {
                        request.to_ms = to_ms;
                        continue;
                    }
                }
                batches.insert(chunk.to_vec(), (month, plan.requests.len()));
                plan.requests.push(UsageRequest {
                    keys: chunk.to_vec(),
                    time_zone: zone.name().into(),
                    from_ms,
                    to_ms,
                });
            }
            if !settings.is_empty() {
                plan.settings.insert(month, settings);
            }
            month = next;
        }
        Ok(plan)
    }

    pub fn requests(&self) -> &[UsageRequest] {
        &self.requests
    }

    pub fn local_usage(&self, conn: &Connection) -> Result<UsageTotals, ReportError> {
        let mut usage = Usage::new();
        for request in &self.requests {
            add_usage(&mut usage, request.read(conn, self.zone)?)?;
        }
        Ok(UsageTotals(usage))
    }

    pub fn peer_usage(&self, parts: Vec<UsagePart>) -> Option<UsageTotals> {
        if parts.len() != self.requests.len() {
            return None;
        }
        let mut usage = Usage::new();
        for (request, part) in self.requests.iter().zip(parts) {
            add_usage(&mut usage, request.decode(self.zone, part)?).ok()?;
        }
        Some(UsageTotals(usage))
    }

    /// Credentials and units with an allowance in `month`, or none when the report
    /// does not price that month.
    pub fn keys_in(&self, month: PeriodBounds) -> Result<Vec<(&str, &str)>, ReportError> {
        let first = local_date(month.start_ms, self.zone).ok_or(ReportError::Calendar)?;
        Ok(self
            .settings
            .get(&first)
            .into_iter()
            .flatten()
            .map(|(key, setting)| (key.as_str(), setting.unit.as_str()))
            .collect())
    }

    /// Convert usage by day of `month` to the dated usage a live answer gives.
    pub fn synced_usage(
        &self,
        month: PeriodBounds,
        keys: BTreeMap<String, Days>,
    ) -> Result<UsageTotals, ReportError> {
        let first = local_date(month.start_ms, self.zone).ok_or(ReportError::Calendar)?;
        keys.into_iter()
            .map(|(key, days)| {
                let dates = days
                    .into_iter()
                    .map(|(day, quantity)| Some((first.with_day(day)?, quantity)))
                    .collect::<Option<_>>()
                    .ok_or(ReportError::Calendar)?;
                Ok((key, dates))
            })
            .collect::<Result<_, _>>()
            .map(UsageTotals)
    }

    pub fn billing(
        &self,
        UsageTotals(mut usage): UsageTotals,
        peers: impl IntoIterator<Item = UsageTotals>,
    ) -> Result<Billing, ReportError> {
        for UsageTotals(peer) in peers {
            add_usage(&mut usage, peer)?;
        }
        let mut billing = Billing {
            zone: self.zone,
            days: BTreeMap::new(),
        };
        for (month, settings) in &self.settings {
            let end = month
                .checked_add_months(Months::new(1))
                .ok_or(ReportError::Calendar)?;
            for (key, setting) in settings {
                let amount = setting
                    .quantity()
                    .ok_or(ReportError::Integrity("invalid historical allowance"))?;
                let Some(days) = usage.get(key) else {
                    continue;
                };
                let mut before = 0_i128;
                for (&day, &quantity) in days.range(*month..end) {
                    let fraction = billed_fraction(amount, before, quantity);
                    before = before
                        .checked_add(quantity)
                        .ok_or(ReportError::Arithmetic)?;
                    if fraction.billed < fraction.total {
                        billing
                            .days
                            .entry(day)
                            .or_default()
                            .insert(key.clone(), fraction);
                    }
                }
            }
        }
        Ok(billing)
    }
}

fn add_usage(into: &mut Usage, part: Usage) -> Result<(), ReportError> {
    for (id, days) in part {
        let target = into.entry(id).or_default();
        for (date, amount) in days {
            let value = target.entry(date).or_default();
            *value = value.checked_add(amount).ok_or(ReportError::Arithmetic)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowance_interval_does_not_use_cells_when_the_clock_leaves_and_reenters_a_date() {
        let billing = Billing::from_part(
            serde_json::from_value(serde_json::json!({
                "time_zone": "America/St_Johns",
                "fractions": {
                    "oct-key": {"2009-10-31": ["0", "1"]},
                    "nov-key": {"2009-11-01": ["0", "1"]},
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let at = |instant| {
            DateTime::parse_from_rfc3339(instant)
                .unwrap()
                .timestamp_millis()
        };
        let from = at("2009-11-01T02:25:00Z");
        let to = at("2009-11-01T03:00:00Z");
        // This transition turned the clock back from 00:01 to 23:01.
        assert_eq!(
            billing.day(from).unwrap().unwrap().0,
            billing.day(to - 1).unwrap().unwrap().0
        );
        assert!(!billing.one_local_day(from, to).unwrap());
        assert_eq!(
            billing.interval_keys(from, to).unwrap(),
            BTreeSet::from(["oct-key", "nov-key"])
        );
    }
}
