//! Spend-limit inputs kept in memory by UTC hour, so that bringing the totals
//! up to date costs only the hours whose calls changed.
//!
//! The ledger stays the authority. The store's triggers advance
//! `summary_hour.revision` when a call, its basis or its charges change, and
//! `attribution_hour.revision` when the evidence of who a call was for changes.
//! [`HourlySpend::refresh`] compares both against the hours it holds, in the same
//! read snapshot it reads calls from, and re-reads only the hours that moved.
//! Budget links and owner stamps advance neither revision, so
//! [`install_hour_marks`] records the hours those writes touch.
//!
//! `budget_hours/saved.rs` keeps the hours in the store between two starts, so a start
//! reads only the hours that changed since the last one.
//!
//! Each hour holds list-price sums. Rounding depends on a whole day's usage of a
//! free allowance, so it is applied to the sums over all hours, exactly as the
//! full scans in `budget_totals`, `budget_holds::store` and `allowance` do.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use chrono::{DateTime, Datelike, NaiveDate};
use chrono_tz::Tz;
use rusqlite::{params, Connection, Row, Statement};

use crate::allowance::{
    self, measured_quantity, recent_window_start_ms, BilledFraction, Billing, KeyUsage, LinkedCall,
    RecentPrice,
};
use crate::attribution::Resolver;
use crate::budget_holds::store::{
    read_billed_matched_for_run, unresolved_sql, CURRENT_HEAD, PRICEABLE_MEASUREMENT, SETTLES_STEP,
};
use crate::budget_holds::{MatchedByRequest, MatchedSpend};
use crate::budget_periods::BudgetPeriods;
use crate::budget_totals::{self, BudgetTotals, PricedSpend, Scope, SIGN_IN_SQL};
use crate::calendar::local_date;

mod credit;
pub mod run_prices;
mod saved;

pub use credit::{PaidExtrasByScope, PeriodPaidExtras};

const HOUR_MS: i64 = 3_600_000;

/// One row of `summary_hour`: a UTC hour of dated calls, or all undated calls.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Hour {
    kind: i64,
    number: i64,
}

impl Hour {
    const UNDATED: Self = Self { kind: 1, number: 0 };

    fn dated(at_ms: i64) -> Self {
        Self {
            kind: 0,
            number: at_ms.div_euclid(HOUR_MS),
        }
    }

    fn is_dated(self) -> bool {
        self.kind == 0
    }

    fn start_ms(self) -> i64 {
        self.number.saturating_mul(HOUR_MS)
    }

    /// Whether every call in this hour is before `at_ms`. Undated calls are
    /// counted by when they were recorded, so theirs can be at any time.
    fn ends_by(self, at_ms: i64) -> bool {
        self.is_dated() && self.start_ms().saturating_add(HOUR_MS) <= at_ms
    }

    /// Whether details that were read from `held_from_ms` on are all that a
    /// window from `from_ms` on needs of this hour. The window normally moves
    /// forward. It moves back when the clock does.
    fn has_details(self, held_from_ms: i64, from_ms: i64) -> bool {
        held_from_ms <= from_ms || self.ends_by(from_ms)
    }
}

impl fmt::Display for Hour {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.is_dated() {
            return formatter.write_str("undated");
        }
        match DateTime::from_timestamp_millis(self.start_ms()) {
            Some(start) => write!(formatter, "{}", start.format("%Y-%m-%dT%HZ")),
            None => write!(formatter, "hour {}", self.number),
        }
    }
}

/// An hour's `summary_hour` and `attribution_hour` revisions.
type Revisions = (i64, i64);

/// Record the hours touched by the writes that advance no stored revision. The
/// marks live in a TEMP table, so a rolled-back write leaves none behind. The
/// store's `budget_hour_saved_*` triggers cover the same writes for the saved
/// hours; a further kind of write must be added to both.
pub fn install_hour_marks(conn: &Connection) -> rusqlite::Result<()> {
    let mark = |event: &str| {
        format!(
            "INSERT OR IGNORE INTO budget_dirty_hour
             SELECT occurred_at_ms IS NULL,
                    COALESCE(occurred_at_ms/3600000-(occurred_at_ms%3600000<0),0)
             FROM usage_event WHERE event_key={event} AND charge_basis='metered_api'"
        )
    };
    conn.execute_batch(&format!(
        "CREATE TEMP TABLE budget_dirty_hour (
             kind INTEGER NOT NULL, hour_number INTEGER NOT NULL, PRIMARY KEY(kind,hour_number)
         ) WITHOUT ROWID;
         CREATE TEMP TRIGGER budget_dirty_hour_link AFTER INSERT ON main.budget_event_link BEGIN {inserted}; END;
         CREATE TEMP TRIGGER budget_dirty_hour_unlink AFTER DELETE ON main.budget_event_link BEGIN {deleted}; END;
         CREATE TEMP TRIGGER budget_dirty_hour_stamp AFTER INSERT ON main.budget_event_stamp BEGIN {inserted}; END;",
        inserted = mark("NEW.event_id"),
        deleted = mark("OLD.event_id"),
    ))
}

/// Take the marks of the open transaction. Pass them to [`HourlySpend::forget`]
/// only after it commits: a pass that ran before the commit would otherwise
/// re-read the old rows and use up the mark.
pub fn take_hour_marks(conn: &Connection) -> rusqlite::Result<Vec<Hour>> {
    conn.prepare_cached("DELETE FROM temp.budget_dirty_hour RETURNING kind,hour_number")?
        .query_map([], |row| {
            Ok(Hour {
                kind: row.get(0)?,
                number: row.get(1)?,
            })
        })?
        .collect()
}

/// Who a group of calls was for, and what turns its list price into billed spend.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct ChargeKey {
    date: NaiveDate,
    agent: Option<Arc<str>>,
    project: Option<Arc<str>>,
    sign_in: Option<Arc<str>>,
    /// Set only for a credential that has a free allowance.
    payer: Option<Arc<str>>,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct MatchedKey {
    request: Arc<str>,
    /// The allowance credential and local date that can discount these calls.
    billed: Option<(Arc<str>, NaiveDate)>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct HourMatch {
    spend: MatchedSpend,
    /// Old saved hours did not record the first linked call's time.
    first_at_ms: Option<i64>,
}

/// What one priced call adds to a key's recent price. Calls stay separate
/// because the 30-day window starts and ends within an hour.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct PricePoint {
    at_ms: i64,
    price: RecentPrice,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct HourUsage {
    days: BTreeMap<NaiveDate, i128>,
    points: Vec<PricePoint>,
    linked: Vec<(Arc<str>, LinkedCall)>,
}

#[derive(Default)]
struct Building {
    charges: BTreeMap<ChargeKey, i128>,
    usage: BTreeMap<Arc<str>, HourUsage>,
    matched: BTreeMap<MatchedKey, HourMatch>,
    linked: BTreeSet<Arc<str>>,
    unresolved: BTreeMap<NaiveDate, i64>,
}

struct Entry {
    revisions: Revisions,
    /// Calls before this are left out of `charges`, `usage` and `unresolved`.
    detail_from_ms: i64,
    /// Whether the hour has a metered measurement or a paid credit mark.
    /// An older call can mark the hour paid without contributing detail.
    paid: bool,
    charges: Box<[(ChargeKey, i128)]>,
    usage: Box<[(Arc<str>, HourUsage)]>,
    matched: Box<[(MatchedKey, HourMatch)]>,
    /// Link presence is independent of whether the call has a reservation amount.
    linked: Box<[Arc<str>]>,
    /// Dated metered calls without a budget link that have an unresolved
    /// measurement, by local date. In a zone with a half-hour offset a month
    /// starts inside a UTC hour, so one number per hour would not do.
    unresolved: Box<[(NaiveDate, i64)]>,
    credit: Option<Box<credit::CreditHour>>,
}

impl Entry {
    fn new(
        revisions: Revisions,
        detail_from_ms: i64,
        built: Option<Building>,
        credit: Option<credit::CreditHour>,
    ) -> Self {
        let paid = built.is_some() || credit.is_some();
        let built = built.unwrap_or_default();
        Self {
            revisions,
            detail_from_ms,
            paid,
            charges: built.charges.into_iter().collect(),
            usage: built
                .usage
                .into_iter()
                .map(|(key, mut usage)| {
                    usage.points.shrink_to_fit();
                    usage.linked.shrink_to_fit();
                    (key, usage)
                })
                .collect(),
            matched: built.matched.into_iter().collect(),
            linked: built.linked.into_iter().collect(),
            unresolved: built.unresolved.into_iter().collect(),
            credit: credit.map(Box::new),
        }
    }

    fn is_current(&self, hour: Hour, revisions: Revisions, detail_from_ms: i64) -> bool {
        self.revisions == revisions && hour.has_details(self.detail_from_ms, detail_from_ms)
    }

    fn has_credit_fault(&self) -> bool {
        self.credit
            .as_ref()
            .is_some_and(|credit| !credit.faults.is_empty())
    }

    fn same_facts(&self, other: &Self) -> bool {
        self.unresolved == other.unresolved
            && self.matched == other.matched
            && self.linked == other.linked
            && self.charges == other.charges
            && self.usage == other.usage
            && self.credit == other.credit
    }
}

/// See the module documentation.
#[derive(Default)]
pub struct HourlySpend {
    zone: Option<Tz>,
    /// The unit of each credential's free allowance.
    units: BTreeMap<String, String>,
    hours: BTreeMap<Hour, Entry>,
    /// Hours whose saved row is wrong or damaged although its revisions can be
    /// right. They are saved again.
    outdated: BTreeSet<Hour>,
    warned_credit_faults: BTreeSet<(i64, crate::paid_extras::PaidExtraError)>,
    reads: Reads,
}

/// What a refresh took.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Reads {
    /// Hours that the first refresh took over from the store.
    pub saved: usize,
    /// Hours whose paid calls were read from the ledger.
    pub hours: usize,
    /// Rows of `measurement` read for them, each with its charge.
    pub measurements: usize,
}

impl HourlySpend {
    /// What the last successful refresh took.
    pub fn reads(&self) -> Reads {
        self.reads
    }

    /// Re-read an hour on the next refresh even if its revisions stand still. It is
    /// also saved again: if its mark came later than the write that left it, a save
    /// in between could have kept the hour without that write.
    pub fn forget(&mut self, hour: Hour) {
        self.hours.remove(&hour);
        self.outdated.insert(hour);
    }

    /// Bring every hour up to the caller's read snapshot, and return how many
    /// hours were read from the ledger. After an error the hours already held
    /// still carry the revisions they were read at, so the next call retries.
    ///
    /// The first refresh starts from the hours that an earlier process saved.
    pub fn refresh(
        &mut self,
        conn: &Connection,
        periods: BudgetPeriods,
        zone: Tz,
        now: i64,
        units: &BTreeMap<String, &str>,
    ) -> Result<usize, String> {
        let same_units = self.units.len() == units.len()
            && self
                .units
                .iter()
                .zip(units)
                .all(|((id, unit), (other, other_unit))| id == other && unit == other_unit);
        let first = self.zone.is_none();
        if self.zone != Some(zone) || !same_units {
            // Dates and allowance quantities are fixed when an hour is read.
            self.hours.clear();
            self.zone = Some(zone);
            self.units = units
                .iter()
                .map(|(id, unit)| (id.clone(), (*unit).to_owned()))
                .collect();
        }
        if first {
            if let Err(error) = self.load(conn) {
                tracing::warn!(%error, "saved spend-limit hours not usable; reading their calls");
                self.hours.clear();
            }
        }
        let from = recent_window_start_ms(now).min(periods.month.start_ms);
        let revisions = read_revisions(conn)?;
        let mut stale = Vec::<(Hour, Revisions)>::new();
        let mut runs = Vec::<std::ops::Range<usize>>::new();
        let mut previous_stale = None;
        let mut reads = Reads::default();
        let mut credit_faults = BTreeSet::new();
        for (index, &(hour, revision)) in revisions.iter().enumerate() {
            if let Some(entry) = self.hours.get_mut(&hour) {
                if entry.is_current(hour, revision, from) {
                    if hour.ends_by(from) && entry.detail_from_ms < from {
                        entry.detail_from_ms = from;
                        entry.charges = Box::default();
                        entry.usage = Box::default();
                        entry.unresolved = Box::default();
                        if let Some(credit) = &mut entry.credit {
                            credit.groups.clear();
                            if credit.faults.is_empty() {
                                entry.credit = None;
                            }
                        }
                    }
                    credit_faults
                        .extend(entry.credit.iter().flat_map(|credit| credit.fault_keys()));
                    reads.saved += usize::from(first);
                    continue;
                }
            }
            // Neighbouring hours are read by one range scan, which keeps the
            // first pass over a whole ledger as cheap as a full scan.
            if index > 0 && previous_stale == Some(index - 1) && hour.is_dated() {
                runs.last_mut().expect("the previous hour opened a run").end += 1;
            } else {
                runs.push(stale.len()..stale.len() + 1);
            }
            previous_stale = Some(index);
            stale.push((hour, revision));
        }
        let mut reader = CallReader {
            conn,
            zone,
            from,
            units: &self.units,
            resolver: Resolver::default(),
            names: BTreeSet::new(),
            measurements: 0,
        };
        for run in runs {
            let run = &stale[run];
            let mut built = reader.read(run[0].0, run[run.len() - 1].0)?;
            let mut credits = reader.read_credit_hours(run[0].0, run[run.len() - 1].0)?;
            reads.hours += built.len()
                + credits
                    .keys()
                    .filter(|hour| !built.contains_key(hour))
                    .count();
            for &(hour, revision) in run {
                let credit = credits.remove(&hour);
                credit_faults.extend(credit.iter().flat_map(credit::CreditHour::fault_keys));
                self.hours.insert(
                    hour,
                    Entry::new(revision, from, built.remove(&hour), credit),
                );
            }
        }
        reads.measurements = reader.measurements;
        self.reads = reads;
        if self.hours.len() != revisions.len() {
            self.hours.retain(|hour, _| {
                revisions
                    .binary_search_by_key(hour, |(known, _)| *known)
                    .is_ok()
            });
        }
        self.warn_credit_faults(credit_faults);
        Ok(stale.len())
    }

    /// The result of [`allowance::read_usage`] at the last refresh.
    pub fn usage(
        &self,
        periods: BudgetPeriods,
        now: i64,
    ) -> Result<BTreeMap<String, KeyUsage>, String> {
        let month = self.month(periods)?;
        let since = recent_window_start_ms(now);
        let mut keys = BTreeMap::<&str, KeyUsage>::new();
        for (key, hour) in self.hours.values().flat_map(|entry| &entry.usage) {
            let usage = keys.entry(key).or_default();
            for (date, quantity) in &hour.days {
                if month.contains(*date) {
                    allowance::add(usage.days.entry(date.day()).or_default(), *quantity)?;
                }
            }
            for (request, call) in &hour.linked {
                if (periods.month.start_ms..periods.month.resets_at_ms).contains(&call.at_ms) {
                    match usage.linked.get_mut(&**request) {
                        Some(calls) => calls.push(*call),
                        None => {
                            usage.linked.insert(request.to_string(), vec![*call]);
                        }
                    }
                }
            }
            for point in &hour.points {
                if (since..=now).contains(&point.at_ms) {
                    usage.recent_price.add(point.price)?;
                }
            }
        }
        Ok(keys
            .into_iter()
            .map(|(key, mut usage)| {
                usage.linked.values_mut().for_each(|calls| calls.sort());
                (key.to_owned(), usage)
            })
            .filter(|(_, usage)| *usage != KeyUsage::default())
            .collect())
    }

    /// The result of [`budget_totals::read_billed`] at the last refresh, or of
    /// [`budget_totals::read_priced`] when no allowance discounts any day.
    pub fn totals(
        &self,
        periods: BudgetPeriods,
        billing: Option<&Billing<'_>>,
    ) -> Result<BudgetTotals, String> {
        let month = self.month(periods)?;
        let mut scopes = HashMap::<(ScopeKind, &str), PricedSpend>::new();
        scopes.insert((ScopeKind::Overall, ""), PricedSpend::default());
        let mut discounted = DiscountedScopes::new();
        for (key, nanos) in self.hours.values().flat_map(|entry| &entry.charges) {
            if !month.contains(key.date) {
                continue;
            }
            let fraction = key
                .payer
                .as_deref()
                .zip(billing)
                .and_then(|(payer, billing)| {
                    let fraction = *billing.keys.get(payer)?.get(&key.date.day())?;
                    (fraction.billed != fraction.total).then_some((payer, fraction))
                });
            for (kind, id) in [
                (ScopeKind::Overall, Some("")),
                (ScopeKind::Alfonso, key.agent.as_deref()),
                (ScopeKind::Project, key.project.as_deref()),
                (ScopeKind::SignIn, key.sign_in.as_deref()),
            ] {
                let Some(id) = id else { continue };
                if let Some((payer, fraction)) = fraction {
                    let entry = discounted
                        .entry((payer, key.date, kind, id))
                        .or_insert((0, fraction));
                    entry.0 = budget_totals::add(entry.0, *nanos)?;
                } else {
                    let day = key.date == month.today;
                    scopes.entry((kind, id)).or_default().add(day, *nanos)?;
                }
            }
        }
        for ((_, date, kind, id), (list, fraction)) in discounted {
            let day = date == month.today;
            let spend = scopes.entry((kind, id)).or_default();
            spend.add(day, fraction.apply(list)?)?;
        }
        Ok(BudgetTotals {
            periods,
            scopes: scopes
                .into_iter()
                .map(|((kind, id), spend)| (kind.scope(id), spend))
                .collect(),
            reservations: BTreeMap::new(),
        })
    }

    /// The result of `budget_holds::store::read_billed_matched` at the last refresh.
    pub fn matched(
        &self,
        periods: BudgetPeriods,
        billing: Option<&Billing<'_>>,
    ) -> Result<MatchedByRequest, String> {
        let month = self.month(periods)?;
        let mut requests = HashMap::<&str, MatchedSpend>::new();
        let mut discounted = BTreeMap::<(&str, &str, NaiveDate), (i128, BilledFraction)>::new();
        for (key, matched) in self.hours.values().flat_map(|entry| &entry.matched) {
            let matched = matched.spend;
            let spend = requests.entry(&key.request).or_default();
            spend.newest_priced_ms = spend.newest_priced_ms.max(matched.newest_priced_ms);
            spend.earliest_unresolved_ms = spend
                .earliest_unresolved_ms
                .into_iter()
                .chain(matched.earliest_unresolved_ms)
                .min();
            let fraction = key
                .billed
                .as_ref()
                .zip(billing)
                .and_then(|((payer, date), billing)| {
                    let days = billing.keys.get(&**payer)?;
                    let fraction = month.contains(*date).then(|| days.get(&date.day()))??;
                    Some((&**payer, *date, *fraction))
                });
            if let Some((payer, date, fraction)) = fraction {
                let entry = discounted
                    .entry((&key.request, payer, date))
                    .or_insert((0, fraction));
                entry.0 = budget_totals::add(entry.0, matched.priced_nanos)?;
            } else {
                spend.priced_nanos = budget_totals::add(spend.priced_nanos, matched.priced_nanos)?;
            }
        }
        for ((request, _, _), (list, fraction)) in discounted {
            let spend = requests.entry(request).or_default();
            spend.priced_nanos = budget_totals::add(spend.priced_nanos, fraction.apply(list)?)?;
        }
        Ok(requests
            .into_iter()
            .map(|(request, spend)| (request.to_owned(), spend))
            .collect())
    }

    /// The cached sums already have the right window unless a match key was
    /// used before the current grant. Only affected keys need an indexed lookup.
    pub fn run_match_overrides(
        &self,
        conn: &Connection,
        billing: Option<&Billing<'_>>,
        placements: &BTreeMap<String, i64>,
    ) -> Result<BTreeMap<String, Option<MatchedSpend>>, String> {
        if placements.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut affected = BTreeMap::new();
        for (hour, entry) in &self.hours {
            for (key, matched) in &entry.matched {
                let Some(&placed_at_ms) = placements.get(&*key.request) else {
                    continue;
                };
                let first = matched
                    .first_at_ms
                    .or_else(|| hour.is_dated().then(|| hour.start_ms()));
                if first.is_none_or(|first| first < placed_at_ms) {
                    affected.insert(&*key.request, placed_at_ms);
                }
            }
        }
        affected
            .into_iter()
            .map(|(request, at)| {
                let matched = read_billed_matched_for_run(conn, billing, request, at)?;
                Ok((request.to_owned(), matched))
            })
            .collect()
    }

    /// The result of `budget_holds::store::count_unresolved_unmatched` at the
    /// last refresh.
    pub fn unresolved_unmatched(&self, periods: BudgetPeriods) -> Result<i64, String> {
        let month = self.month(periods)?;
        Ok(self
            .hours
            .values()
            .flat_map(|entry| &entry.unresolved)
            .filter(|(date, _)| month.contains(*date))
            .map(|(_, calls)| calls)
            .sum())
    }

    /// Read every hour from the ledger again, and return the hours whose facts
    /// were different.
    pub fn rebuild(
        &mut self,
        conn: &Connection,
        periods: BudgetPeriods,
        now: i64,
    ) -> Result<Vec<Hour>, String> {
        let zone = self.zone.ok_or("hourly spend was never refreshed")?;
        let units = self
            .units
            .iter()
            .map(|(id, unit)| (id.clone(), unit.as_str()))
            .collect();
        // With the zone set this is not a first refresh, so it takes over no
        // saved hour.
        let mut fresh = Self {
            zone: self.zone,
            units: self.units.clone(),
            warned_credit_faults: self.warned_credit_faults.clone(),
            ..Self::default()
        };
        fresh.refresh(conn, periods, zone, now, &units)?;
        let differing = self.differing(&fresh);
        // What was wrong in memory may have been saved, or come from there.
        fresh.outdated.clone_from(&self.outdated);
        fresh.outdated.extend(differing.iter().copied());
        *self = fresh;
        Ok(differing)
    }

    fn differing(&self, other: &Self) -> Vec<Hour> {
        let hours: BTreeSet<_> = self.hours.keys().chain(other.hours.keys()).collect();
        hours
            .into_iter()
            .filter(|hour| match (self.hours.get(hour), other.hours.get(hour)) {
                (Some(one), Some(other)) => !one.same_facts(other),
                _ => true,
            })
            .copied()
            .collect()
    }

    fn month(&self, periods: BudgetPeriods) -> Result<Month, String> {
        // A period starts at the first instant of its first local date, so an
        // instant is inside it exactly when its local date is.
        self.zone
            .and_then(|zone| local_date(periods.day.start_ms, zone))
            .map(|today| Month { today })
            .ok_or_else(|| "hourly spend has no current local date".into())
    }
}

/// List price by paying credential, local date, scope kind and scope ID.
type DiscountedScopes<'a> =
    BTreeMap<(&'a str, NaiveDate, ScopeKind, &'a str), (i128, BilledFraction)>;

#[derive(Clone, Copy)]
struct Month {
    today: NaiveDate,
}

impl Month {
    fn contains(&self, date: NaiveDate) -> bool {
        (date.year(), date.month()) == (self.today.year(), self.today.month())
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
enum ScopeKind {
    Overall,
    Alfonso,
    Project,
    SignIn,
}

impl ScopeKind {
    fn scope(self, id: &str) -> Scope {
        match self {
            Self::Overall => Scope::Overall,
            Self::Alfonso => Scope::Alfonso(id.to_owned()),
            Self::Project => Scope::Project(id.to_owned()),
            Self::SignIn => Scope::SignIn(id.to_owned()),
        }
    }
}

const REVISIONS: &str = "SELECT s.kind,s.hour_number,s.revision,a.revision
    FROM summary_hour s LEFT JOIN attribution_hour a USING(kind,hour_number)";

/// Decode a row of [`REVISIONS`].
fn hour_revisions(row: &Row<'_>) -> rusqlite::Result<(Hour, Revisions)> {
    Ok((
        Hour {
            kind: row.get(0)?,
            number: row.get(1)?,
        },
        (row.get(2)?, row.get::<_, Option<i64>>(3)?.unwrap_or(-1)),
    ))
}

fn read_revisions(conn: &Connection) -> Result<Vec<(Hour, Revisions)>, String> {
    let mut statement =
        sql(conn.prepare_cached(&format!("{REVISIONS} ORDER BY s.kind,s.hour_number")))?;
    let rows = sql(statement.query_map([], hour_revisions))?;
    rows.map(sql).collect()
}

const DATED_CALLS: &str = "SELECT event_key,occurred_at_ms AS budget_date
    FROM usage_event INDEXED BY usage_event_budget_occurred
    WHERE charge_basis='metered_api' AND occurred_at_ms>=?1 AND occurred_at_ms<?2";
const UNDATED_CALLS: &str = "SELECT event_key,recorded_at_ms AS budget_date
    FROM usage_event INDEXED BY usage_event_budget_undated_recorded
    WHERE charge_basis='metered_api' AND occurred_at_ms IS NULL";

/// One row per measurement, with a call's measurements next to each other.
/// Columns 5 to 12 are the attribution evidence `budget_totals::attribution` reads.
fn calls_sql(calls: &str) -> String {
    let unresolved = unresolved_sql();
    let managed = crate::usage_origin::event_sql(crate::usage_origin::Origin::CortexKit);
    format!(
        "SELECT calls.budget_date,
                CASE WHEN c.charge_basis='metered_api' AND c.currency='USD' THEN c.charge_nanos END,
                COALESCE(l.agent_id,s.agent_id,b.agent_id,v.agent_id),COALESCE(l.project_id,s.project_id),
                {SIGN_IN_SQL},
                e.runner,e.session,e.run_ref,e.flow_ref,b.agent_id,b.agent_run_id,b.flow_id,b.call_kind,
                COALESCE(e.resolved_credential,e.auth_selection),l.request_id,
                calls.event_key,COALESCE(({PRICEABLE_MEASUREMENT}),0),m.unit,m.quantity_units,m.quantity_exponent,
                c.outcome IS 'priced',({unresolved}),{SETTLES_STEP}
         FROM ({calls} AND {managed}) calls
         CROSS JOIN usage_event e ON e.event_key=calls.event_key
         LEFT JOIN budget_event_link l ON l.event_id=calls.event_key
         LEFT JOIN budget_event_stamp s ON s.event_id=calls.event_key
         LEFT JOIN broca_scope_stamp b ON b.event_key=calls.event_key
         LEFT JOIN media_caller v ON v.event_key=calls.event_key
          LEFT JOIN measurement m ON m.event_key=calls.event_key
         LEFT JOIN priced_charge c ON {CURRENT_HEAD}"
    )
}

/// The call whose measurements are being read.
struct Call {
    event_key: i64,
    at_ms: i64,
    hour: Hour,
    /// `None` when the call is before the detail window.
    date: Option<NaiveDate>,
    payer: Option<Arc<str>>,
    request: Option<Arc<str>>,
    /// Resolved for the first priced charge that needs it.
    charge_key: Option<ChargeKey>,
    unresolved: bool,
    price: Option<RecentPrice>,
}

struct CallReader<'a> {
    conn: &'a Connection,
    zone: Tz,
    from: i64,
    units: &'a BTreeMap<String, String>,
    resolver: Resolver,
    /// Owners and credentials repeat across calls, so the hours share their text.
    names: BTreeSet<Arc<str>>,
    measurements: usize,
}

impl CallReader<'_> {
    /// Read the calls of consecutive hours, `first` through `last`.
    fn read(&mut self, first: Hour, last: Hour) -> Result<BTreeMap<Hour, Building>, String> {
        if first.is_dated() {
            let mut statement = sql(self.conn.prepare_cached(&calls_sql(DATED_CALLS)))?;
            let end = last.start_ms().saturating_add(HOUR_MS);
            self.read_rows(&mut statement, params![first.start_ms(), end], true)
        } else {
            let mut statement = sql(self.conn.prepare_cached(&calls_sql(UNDATED_CALLS)))?;
            self.read_rows(&mut statement, params![], false)
        }
    }

    fn read_rows(
        &mut self,
        statement: &mut Statement<'_>,
        parameters: &[&dyn rusqlite::ToSql],
        dated: bool,
    ) -> Result<BTreeMap<Hour, Building>, String> {
        let mut hours = BTreeMap::<Hour, Building>::new();
        let mut current: Option<Call> = None;
        let mut rows = sql(statement.query(parameters))?;
        while let Some(row) = sql(rows.next())? {
            self.measurements += 1;
            let event_key: i64 = sql(row.get(15))?;
            if current
                .as_ref()
                .is_none_or(|call| call.event_key != event_key)
            {
                let next = self.call(row, event_key, dated)?;
                if let Some(done) = current.replace(next) {
                    done.finish(&mut hours);
                }
            }
            let call = current.as_mut().expect("a row belongs to a call");
            let hour = hours.entry(call.hour).or_default();
            self.add_measurement(row, call, hour)?;
        }
        if let Some(done) = current {
            done.finish(&mut hours);
        }
        Ok(hours)
    }

    fn call(&mut self, row: &Row<'_>, event_key: i64, dated: bool) -> Result<Call, String> {
        let at_ms: i64 = sql(row.get(0))?;
        let payer = text(row, 13)?.filter(|id| self.units.contains_key(*id));
        let (payer, request) = (self.name(payer), self.name(text(row, 14)?));
        Ok(Call {
            event_key,
            at_ms,
            hour: if dated {
                Hour::dated(at_ms)
            } else {
                Hour::UNDATED
            },
            date: (at_ms >= self.from)
                .then(|| local_date(at_ms, self.zone))
                .flatten(),
            payer,
            request,
            charge_key: None,
            unresolved: false,
            price: None,
        })
    }

    fn add_measurement(
        &mut self,
        row: &Row<'_>,
        call: &mut Call,
        hour: &mut Building,
    ) -> Result<(), String> {
        let nanos = sql(row.get::<_, Option<i64>>(1))?.map(i128::from);
        if let (Some(nanos), Some(date)) = (nanos, call.date) {
            if call.charge_key.is_none() {
                call.charge_key = Some(self.charge_key(row, date, call.payer.clone())?);
            }
            let key = call.charge_key.as_ref().expect("the owner was resolved");
            match hour.charges.get_mut(key) {
                Some(sum) => *sum = budget_totals::add(*sum, nanos)?,
                None => {
                    hour.charges.insert(key.clone(), nanos);
                }
            }
        }
        if !sql(row.get::<_, bool>(16))? {
            return Ok(());
        }
        let priced: bool = sql(row.get(20))?;
        let nanos = nanos.filter(|_| priced);
        let unresolved: bool = sql(row.get(21))?;
        if let Some(request) = &call.request {
            let key = MatchedKey {
                request: request.clone(),
                billed: call.payer.clone().zip(call.date),
            };
            let matched = hour.matched.entry(key).or_default();
            matched.first_at_ms = Some(
                matched
                    .first_at_ms
                    .map_or(call.at_ms, |at| at.min(call.at_ms)),
            );
            let spend = &mut matched.spend;
            if let Some(nanos) = nanos {
                spend.priced_nanos = budget_totals::add(spend.priced_nanos, nanos)?;
                if sql(row.get::<_, bool>(22))? {
                    spend.newest_priced_ms = spend.newest_priced_ms.max(Some(call.at_ms));
                }
            }
            if unresolved {
                spend.earliest_unresolved_ms = Some(
                    spend
                        .earliest_unresolved_ms
                        .map_or(call.at_ms, |earliest| earliest.min(call.at_ms)),
                );
            }
        } else {
            call.unresolved |= unresolved;
        }
        let (Some(payer), Some(date)) = (&call.payer, call.date) else {
            return Ok(());
        };
        let unit = self.units[&**payer].as_str();
        if unit != "usd" && text(row, 17)? != Some(unit) {
            return Ok(());
        }
        let measured = sql(row.get::<_, Option<i64>>(18))?.zip(sql(row.get(19))?);
        let quantity = measured_quantity(unit, measured, nanos)?;
        if quantity == 0 {
            return Ok(());
        }
        let usage = hour.usage.entry(payer.clone()).or_default();
        allowance::add(usage.days.entry(date).or_default(), quantity)?;
        if let Some(request) = &call.request {
            let at_ms = call.at_ms;
            usage
                .linked
                .push((request.clone(), LinkedCall { at_ms, quantity }));
        }
        if let Some(nanos) = nanos {
            let price = call.price.get_or_insert_default();
            price.add(RecentPrice { nanos, quantity })?;
        }
        Ok(())
    }

    fn charge_key(
        &mut self,
        row: &Row<'_>,
        date: NaiveDate,
        payer: Option<Arc<str>>,
    ) -> Result<ChargeKey, String> {
        let mut agent = self.name(text(row, 2)?);
        let mut project = self.name(text(row, 3)?);
        if agent.is_none() || project.is_none() {
            let (fact_agent, fact_project) =
                budget_totals::attribution(&mut self.resolver, self.conn, row)?;
            agent = agent.or_else(|| self.name(fact_agent.as_deref()));
            project = project.or_else(|| self.name(fact_project.as_deref()));
        }
        Ok(ChargeKey {
            date,
            agent,
            project,
            sign_in: self.name(text(row, 4)?),
            payer,
        })
    }

    fn name(&mut self, text: Option<&str>) -> Option<Arc<str>> {
        Some(intern(&mut self.names, text?))
    }
}

/// The shared copy of `text` in `names`.
fn intern(names: &mut BTreeSet<Arc<str>>, text: &str) -> Arc<str> {
    if let Some(known) = names.get(text) {
        return known.clone();
    }
    let name: Arc<str> = text.into();
    names.insert(name.clone());
    name
}

impl Call {
    fn finish(self, hours: &mut BTreeMap<Hour, Building>) {
        let hour = hours.entry(self.hour).or_default();
        if let Some(request) = self.request {
            hour.linked.insert(request);
        }
        // An undated call has no month, so it is in no month's count.
        if let Some(date) = self
            .date
            .filter(|_| self.unresolved && self.hour.is_dated())
        {
            *hour.unresolved.entry(date).or_default() += 1;
        }
        if let (Some(payer), Some(price)) = (&self.payer, self.price) {
            hour.usage
                .entry(payer.clone())
                .or_default()
                .points
                .push(PricePoint {
                    at_ms: self.at_ms,
                    price,
                });
        }
    }
}

fn text<'a>(row: &'a Row<'_>, column: usize) -> Result<Option<&'a str>, String> {
    sql(row.get_ref(column))?
        .as_str_or_null()
        .map_err(|error| error.to_string())
}

fn sql<T>(result: rusqlite::Result<T>) -> Result<T, String> {
    result.map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests;
