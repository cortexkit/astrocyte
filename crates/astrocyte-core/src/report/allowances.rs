//! Whole-month usage and the fractions applied by spend reports and Runs.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::{DateTime, Datelike, Months, NaiveDate, Offset};
use chrono_tz::Tz;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use super::{analytics, hourly::valuation::fees::Fraction, ReportError, ReportRequest};
use crate::allowance::{
    billed_fraction, format_quantity, parse_quantity, BilledFraction, Days, Setting,
};
use crate::budget_periods::PeriodBounds;
use crate::calendar::{local_date, local_midnight_ms};

mod projection;
pub mod shared;

pub(super) use projection::ReportBilling;
pub(crate) use projection::{Adjustment, Projection};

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

pub(crate) fn month_at(zone: Tz, at: i64) -> Result<NaiveDate, ReportError> {
    local_date(at, zone)
        .map(month_of)
        .ok_or(ReportError::Calendar)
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

type DayFractions = BTreeMap<Arc<str>, BilledFraction>;
type BillingDay<'a> = (NaiveDate, &'a DayFractions);

#[derive(Clone)]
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
            let key: Arc<str> = key.into();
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
                    .insert(Arc::clone(&key), BilledFraction { billed, total })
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
        let mut fractions = BTreeMap::<&str, BTreeMap<_, _>>::new();
        for (date, keys) in &self.days {
            for (key, fraction) in keys {
                fractions.entry(key).or_default().insert(
                    date.to_string(),
                    [fraction.billed.to_string(), fraction.total.to_string()],
                );
            }
        }
        Some(AllowancePart {
            time_zone: self.zone.name().into(),
            fractions: fractions
                .into_iter()
                .map(|(key, days)| (key.to_owned(), days))
                .collect(),
        })
    }

    /// A sparse wire view for size checks and remote requests. It borrows keys
    /// and fractions rather than allocating the encoded day values in advance.
    pub fn part_ref(&self) -> Option<impl Serialize + '_> {
        #[derive(Serialize)]
        struct Wire<'a> {
            time_zone: &'static str,
            fractions: BTreeMap<&'a str, Dates<'a>>,
        }

        #[derive(Default)]
        struct Dates<'a>(Vec<(NaiveDate, &'a BilledFraction)>);
        impl Serialize for Dates<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_map(self.0.iter().map(|(date, fraction)| {
                    (
                        AsString(date),
                        [AsString(fraction.billed), AsString(fraction.total)],
                    )
                }))
            }
        }

        struct AsString<T>(T);
        impl<T: std::fmt::Display> Serialize for AsString<T> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_str(&self.0)
            }
        }

        if self.days.is_empty() {
            return None;
        }
        let mut fractions = BTreeMap::<_, Dates<'_>>::new();
        for (&date, keys) in &self.days {
            for (key, fraction) in keys {
                fractions
                    .entry(key.as_ref())
                    .or_default()
                    .0
                    .push((date, fraction));
            }
        }
        Some(Wire {
            time_zone: self.zone.name(),
            fractions,
        })
    }

    fn apply_month(
        &mut self,
        key: &Arc<str>,
        amount: i128,
        usage: impl IntoIterator<Item = (NaiveDate, i128)>,
    ) -> Result<(), ReportError> {
        let mut before = 0_i128;
        for (day, quantity) in usage {
            let fraction = billed_fraction(amount, before, quantity);
            before = before
                .checked_add(quantity)
                .ok_or(ReportError::Arithmetic)?;
            if fraction.billed < fraction.total {
                self.days
                    .entry(day)
                    .or_default()
                    .insert(Arc::clone(key), fraction);
            }
        }
        Ok(())
    }

    pub(crate) fn in_zone(zone: Tz) -> Self {
        Self {
            zone,
            ..Self::default()
        }
    }

    /// Add the days of months that `self` doesn't have yet.
    pub(crate) fn extend(&mut self, months: Self) {
        self.days.extend(months.days);
    }

    /// The part of a range outside which no day has free usage. It has a spare day at
    /// the end, because a clock change around midnight can bring back a date after the
    /// next one began.
    pub(crate) fn free_span(&self, from: i64, to: i64) -> Result<Option<(i64, i64)>, ReportError> {
        let Some(((&first, _), (&last, _))) =
            self.days.first_key_value().zip(self.days.last_key_value())
        else {
            return Ok(None);
        };
        let after = last
            .succ_opt()
            .and_then(|next| next.succ_opt())
            .ok_or(ReportError::Calendar)?;
        let span = (
            from.max(midnight(self.zone, first)?),
            to.min(midnight(self.zone, after)?),
        );
        Ok((span.0 < span.1).then_some(span))
    }

    /// Every key that has a free day.
    pub(crate) fn keys(&self) -> BTreeSet<&str> {
        self.days
            .values()
            .flat_map(|keys| keys.keys().map(AsRef::as_ref))
            .collect()
    }

    pub(crate) fn day(&self, at: i64) -> Result<Option<BillingDay<'_>>, ReportError> {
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
        one_local_day(self.zone, from, to)
    }

    pub(super) fn interval_keys(&self, from: i64, to: i64) -> Result<BTreeSet<&str>, ReportError> {
        if self.one_local_day(from, to)? {
            return Ok(self
                .day(from)?
                .into_iter()
                .flat_map(|(_, keys)| keys.keys().map(AsRef::as_ref))
                .collect());
        }
        let (first, last) = possible_local_dates(from, to)?;
        Ok(self
            .days
            .range(first..=last)
            .flat_map(|(_, keys)| keys.keys().map(AsRef::as_ref))
            .collect())
    }
}

pub(super) fn one_local_day(zone: Tz, from: i64, to: i64) -> Result<bool, ReportError> {
    let first = DateTime::from_timestamp_millis(from).ok_or(ReportError::Calendar)?;
    let last = DateTime::from_timestamp_millis(to - 1).ok_or(ReportError::Calendar)?;
    // Even when the endpoints are on the same date, a clock change near
    // midnight can visit another date in the middle of the hour.
    Ok(
        first.with_timezone(&zone).offset().fix() == last.with_timezone(&zone).offset().fix()
            && local_date(from, zone) == local_date(to - 1, zone),
    )
}

fn possible_local_dates(from: i64, to: i64) -> Result<(NaiveDate, NaiveDate), ReportError> {
    // An IANA offset is less than a day in either direction. Include every
    // possible local date, then look up each stored call's actual local date.
    let first = local_date(from, chrono_tz::UTC)
        .and_then(|date| date.pred_opt())
        .ok_or(ReportError::Calendar)?;
    let last = local_date(to - 1, chrono_tz::UTC)
        .and_then(|date| date.succ_opt())
        .ok_or(ReportError::Calendar)?;
    Ok((first, last))
}

/// List prices of the calls that an allowance pays for in part or in full, by local
/// date and key.
#[derive(Clone, Default)]
pub(crate) struct Credits(BTreeMap<(NaiveDate, String), (BilledFraction, i128)>);

impl Credits {
    pub(crate) fn observe(
        &mut self,
        date: NaiveDate,
        key: &str,
        fraction: BilledFraction,
        list: i128,
    ) -> Result<(), ReportError> {
        let (_, total) = self
            .0
            .entry((date, key.to_owned()))
            .or_insert((fraction, 0));
        *total = total.checked_add(list).ok_or(ReportError::Arithmetic)?;
        Ok(())
    }

    pub(crate) fn merge(&mut self, other: &Self) -> Result<(), ReportError> {
        for ((date, key), &(fraction, list)) in &other.0 {
            self.observe(*date, key, fraction, list)?;
        }
        Ok(())
    }

    /// The free nanos, with each key's day rounded once.
    pub(crate) fn by_day(&self) -> Result<i128, ReportError> {
        self.0.values().try_fold(0_i128, |sum, &(fraction, list)| {
            let billed = fraction.apply(list).map_err(ReportError::Allowance)?;
            list.checked_sub(billed)
                .and_then(|credit| sum.checked_add(credit))
                .ok_or(ReportError::Arithmetic)
        })
    }

    /// The free nanos before any rounding.
    pub(crate) fn exact(&self) -> Result<Fraction, ReportError> {
        self.0
            .values()
            .try_fold(Fraction::default(), |sum, &(fraction, list)| {
                let free = Fraction::new(fraction.total - fraction.billed, fraction.total)?;
                sum.checked_add(&free.checked_mul(&Fraction::new(list, 1)?)?)
            })
    }
}

/// The first month in which any key had an allowance.
pub(crate) fn first_month(conn: &Connection) -> Result<Option<NaiveDate>, ReportError> {
    // Historical report readers can still open stores from before the
    // allowance migration. Those stores have no historical credit to apply.
    if !conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='vault_allowance_history' AND type='table')",
        [],
        |row| row.get::<_, bool>(0),
    )? {
        return Ok(None);
    }
    let month: Option<String> = conn.query_row(
        "SELECT MIN(effective_month) FROM vault_allowance_history WHERE amount IS NOT NULL",
        [],
        |row| row.get(0),
    )?;
    month
        .map(|month| {
            format!("{month}-01")
                .parse()
                .map_err(|_| ReportError::Integrity("invalid allowance history month"))
        })
        .transpose()
}

pub struct Plan {
    zone: Tz,
    requests: Vec<UsageRequest>,
    settings: BTreeMap<NaiveDate, BTreeMap<String, Setting>>,
}

fn month_starts(
    zone: Tz,
    first: NaiveDate,
    from: Option<i64>,
    last: i64,
) -> Result<impl Iterator<Item = NaiveDate>, ReportError> {
    let first = match from {
        Some(from) => first.max(month_at(zone, from)?),
        None => first,
    };
    let last = month_at(zone, last)?;
    // Like a single report, use the local months at the bounds. A rollback
    // that briefly enters another month and returns doesn't add that month.
    Ok(std::iter::successors(Some(first), |month| {
        month.checked_add_months(Months::new(1))
    })
    .take_while(move |month| *month <= last))
}

impl Plan {
    pub fn load(
        conn: &Connection,
        request: &ReportRequest,
        zone: Tz,
        fleet_now: Option<i64>,
    ) -> Result<Self, ReportError> {
        let (parsed, _) = analytics::validate(request)?;
        if let Some((from, to)) = parsed.range {
            return Self::between(conn, zone, from, to);
        }
        if let Some(now) = fleet_now {
            return Self::up_to(conn, zone, now);
        }
        let (first, last): (Option<i64>, Option<i64>) = conn.query_row(
            "SELECT MIN(hour_number),MAX(hour_number) FROM summary_hour WHERE kind=0",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let Some((first, last)) = first.zip(last) else {
            return Ok(Self::empty(zone));
        };
        let hour_ms = |hour: i64| hour.checked_mul(3_600_000).ok_or(ReportError::Calendar);
        let end = last.checked_add(1).ok_or(ReportError::Calendar)?;
        Self::between(conn, zone, hour_ms(first)?, hour_ms(end)?)
    }

    fn empty(zone: Tz) -> Self {
        Self {
            zone,
            requests: Vec::new(),
            settings: BTreeMap::new(),
        }
    }

    /// The local months of the instants from `from` up to, but not at, `to`.
    fn between(conn: &Connection, zone: Tz, from: i64, to: i64) -> Result<Self, ReportError> {
        Self::months(conn, zone, Some(from), to - 1)
    }

    pub(crate) fn month(
        conn: &Connection,
        zone: Tz,
        month: NaiveDate,
    ) -> Result<Self, ReportError> {
        let at = midnight(zone, month)?;
        Self::months(conn, zone, Some(at), at)
    }

    /// Every month from the first with an allowance to the one `now` is in.
    pub fn up_to(conn: &Connection, zone: Tz, now: i64) -> Result<Self, ReportError> {
        Self::months(conn, zone, None, now)
    }

    fn months(
        conn: &Connection,
        zone: Tz,
        from: Option<i64>,
        last: i64,
    ) -> Result<Self, ReportError> {
        let Some(first) = first_month(conn)? else {
            return Ok(Self::empty(zone));
        };
        Self::load_months(conn, zone, month_starts(zone, first, from, last)?)
    }

    fn load_months(
        conn: &Connection,
        zone: Tz,
        months: impl IntoIterator<Item = NaiveDate>,
    ) -> Result<Self, ReportError> {
        let mut plan = Self::empty(zone);
        let mut batches = BTreeMap::<Vec<UsageKey>, (NaiveDate, usize)>::new();
        for month in months {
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
        }
        Ok(plan)
    }

    pub fn requests(&self) -> &[UsageRequest] {
        &self.requests
    }

    pub fn local_usage(&self, conn: &Connection) -> Result<UsageTotals, ReportError> {
        let mut usage = Usage::new();
        for request in &self.requests {
            let units = request
                .keys
                .iter()
                .map(|key| (key.credential.as_str(), key.unit.as_str()))
                .collect();
            add_usage(
                &mut usage,
                super::hourly::paid::read_usage(
                    conn,
                    (request.from_ms, request.to_ms),
                    self.zone,
                    &units,
                )?,
            )?;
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
                billing.apply_month(
                    &Arc::from(key.as_str()),
                    amount,
                    days.range(*month..end)
                        .map(|(&day, &quantity)| (day, quantity)),
                )?;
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
    use serde_json::json;

    fn at(instant: &str) -> i64 {
        DateTime::parse_from_rfc3339(instant)
            .unwrap()
            .timestamp_millis()
    }

    fn allowance_history(first_month: &str, keys: usize) -> Connection {
        let conn = crate::test_support::conn();
        for key in 0..keys {
            conn.execute(
                "INSERT INTO vault_allowance_history VALUES(?1,?2,'1','token',1)",
                (format!("key-{key:02}"), first_month),
            )
            .unwrap();
        }
        conn
    }

    fn report_request(from_ms: i64, to_ms: i64, grain: &str) -> ReportRequest {
        serde_json::from_value(json!({"grain":grain,"timezone":"UTC","grouping":["model"],
            "from_ms":from_ms,"to_ms":to_ms}))
        .unwrap()
    }

    fn request_spans(plan: &Plan, zone: Tz) -> Vec<(i64, i64)> {
        plan.requests()
            .iter()
            .map(|request| {
                assert_eq!(request.validate().unwrap(), zone);
                (request.from_ms, request.to_ms)
            })
            .collect()
    }

    #[test]
    fn report_allowance_months_use_the_bucket_ends_at_the_st_johns_rollback() {
        let conn = allowance_history("2009-10", 1);
        let zone = chrono_tz::America::St_Johns;
        // Both ends of the request's UTC hour bucket fall in October, but the clock
        // visits November for one minute between them on November 1 UTC.
        for from in [at("2009-11-01T02:25:00Z"), at("2009-10-25T02:25:00Z")] {
            let plan =
                Plan::load(&conn, &report_request(from, from + 1, "hour"), zone, None).unwrap();
            assert_eq!(
                request_spans(&plan, zone),
                [(
                    at("2009-10-01T00:00:00-02:30"),
                    at("2009-11-01T00:00:00-02:30")
                )]
            );
        }
    }

    #[test]
    fn report_allowance_months_use_normalized_bounds_in_the_allowance_zone() {
        let conn = allowance_history("2024-10", 1);
        let zone = chrono_tz::Asia::Kolkata;
        for (start, months) in [
            (
                "2024-10-10T05:30:00Z",
                ("2024-10-01T00:00:00+05:30", "2024-11-01T00:00:00+05:30"),
            ),
            // This request starts in February here, but its UTC bucket also covers January.
            (
                "2025-01-31T18:31:00Z",
                ("2025-01-01T00:00:00+05:30", "2025-03-01T00:00:00+05:30"),
            ),
        ] {
            let from = at(start);
            let plan =
                Plan::load(&conn, &report_request(from, from + 1, "hour"), zone, None).unwrap();
            assert_eq!(request_spans(&plan, zone), [(at(months.0), at(months.1))]);
        }
        let from = at("2025-01-31T18:31:00Z");
        let mut query = report_request(from, from + 1, "hour");
        query
            .filters
            .insert("origin".into(), vec![Some("unmanaged".into())]);
        conn.execute("DROP TABLE vault_allowance_history", [])
            .unwrap();
        assert!(
            super::super::spend_report_in_zone(&conn, &query, from, zone)
                .unwrap()
                .rows
                .is_empty()
        );
    }

    #[test]
    fn report_allowance_key_batches_count_each_peers_usage_once() {
        let conn = allowance_history("2025-01", 65);
        let start = at("2025-01-01T00:00:00Z");
        let day = 86_400_000;
        let zone = chrono_tz::UTC;
        let plan = Plan::load(
            &conn,
            &report_request(start, start + 3 * day, "day"),
            zone,
            None,
        )
        .unwrap();
        assert_eq!(request_spans(&plan, zone), [(start, start + 31 * day); 2]);
        let parts = plan
            .requests()
            .iter()
            .zip([64, 1])
            .map(|(request, size)| {
                assert_eq!(request.keys.len(), size);
                request
                    .keys
                    .iter()
                    .map(|key| {
                        (
                            key.credential.clone(),
                            vec![("2025-01-02".into(), "2".into())],
                        )
                    })
                    .collect()
            })
            .collect();
        let usage = plan.peer_usage(parts).unwrap();
        let billing = plan
            .billing(plan.local_usage(&conn).unwrap(), [usage])
            .unwrap();
        let expected: BTreeMap<_, _> = (0..65)
            .map(|key| {
                (
                    format!("key-{key:02}"),
                    json!({"2025-01-02":["1000000000","2000000000"]}),
                )
            })
            .collect();
        assert_eq!(json!(billing.part().unwrap())["fractions"], json!(expected));
    }

    #[test]
    fn report_allowance_requests_keep_the_fourteen_month_batch_limit() {
        let conn = allowance_history("2024-01", 1);
        let start = at("2024-02-01T00:00:00Z");
        let end = at("2026-03-01T00:00:00Z");
        let seam = at("2025-04-01T00:00:00Z");
        let zone = chrono_tz::UTC;
        let plan = Plan::up_to(&conn, zone, end - 1).unwrap();
        assert_eq!(
            request_spans(&plan, zone),
            [
                (at("2024-01-01T00:00:00Z"), at("2025-03-01T00:00:00Z")),
                (at("2025-03-01T00:00:00Z"), end),
            ]
        );
        // The bounded planner uses the report's selected months rather than all history.
        let plan = Plan::between(&conn, zone, start, end).unwrap();
        assert_eq!(request_spans(&plan, zone), [(start, seam), (seam, end)]);
    }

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
