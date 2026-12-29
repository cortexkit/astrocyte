//! The hours in memory as the store keeps them between two starts.
//!
//! A saved row carries the revisions its hour was read at. The writes that
//! change an hour without advancing a revision delete its row by trigger. So a
//! row that is there and has the store's revisions holds what reading the hour's
//! calls again would give, and every other row costs only that read.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::NaiveDate;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::{
    credit::CreditHour, hour_revisions, intern, sql, ChargeKey, Entry, Hour, HourMatch, HourUsage,
    HourlySpend, LinkedCall, MatchedKey, MatchedSpend, PricePoint, RecentPrice, Revisions,
    REVISIONS,
};
use crate::paid_extras::PaidExtrasSum;

/// The version of what an hour holds. Raise it with every change after which the
/// same calls give an hour other contents: another query, another rule for the
/// owner, the price or the usage, or an incompatible shape of [`Body`]. A start would
/// otherwise count hours that the earlier version computed, until the first
/// comparison with the whole ledger finds them.
pub(super) const FORMAT: i64 = 7;

const SAVED_REVISIONS: &str = "SELECT kind,hour_number,summary_revision,attribution_revision,
    detail_from_ms FROM budget_hour_saved";
const SAVED_HOURS: &str = "SELECT kind,hour_number,summary_revision,attribution_revision,
    detail_from_ms,body FROM budget_hour_saved";

/// The contents of an [`Entry`]. `T` is borrowed text for writing and owned text
/// for reading.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Body<T> {
    charges: Vec<Charge<T>>,
    usage: Vec<Usage<T>>,
    matched: Vec<Matched<T>>,
    linked: Vec<T>,
    unresolved: Vec<(Day, i64)>,
    #[serde(default = "Vec::new", skip_serializing_if = "Vec::is_empty")]
    credit: Vec<Credit<T>>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Credit<T> {
    date: Day,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    project: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sign_in: Option<T>,
    extras: PaidExtrasSum,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Charge<T> {
    date: Day,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    project: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sign_in: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    payer: Option<T>,
    nanos: i128,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Usage<T> {
    payer: T,
    days: Vec<(Day, i128)>,
    /// Time, list price in nanodollars and quantity.
    points: Vec<(i64, i128, i128)>,
    /// Request, time and quantity.
    linked: Vec<(T, i64, i128)>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Matched<T> {
    request: T,
    #[serde(skip_serializing_if = "Option::is_none")]
    billed: Option<(T, Day)>,
    nanos: i128,
    #[serde(skip_serializing_if = "Option::is_none")]
    priced_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    unresolved_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    first_at_ms: Option<i64>,
}

/// A local date, written as `2026-03-20`.
struct Day(NaiveDate);

impl Serialize for Day {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for Day {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
}

fn encode(entry: &Entry) -> Result<String, String> {
    let days = |days: &BTreeMap<NaiveDate, i128>| {
        days.iter()
            .map(|(date, quantity)| (Day(*date), *quantity))
            .collect()
    };
    let body = Body::<&str> {
        charges: entry
            .charges
            .iter()
            .map(|(key, nanos)| Charge {
                date: Day(key.date),
                agent: key.agent.as_deref(),
                project: key.project.as_deref(),
                sign_in: key.sign_in.as_deref(),
                payer: key.payer.as_deref(),
                nanos: *nanos,
            })
            .collect(),
        usage: entry
            .usage
            .iter()
            .map(|(payer, usage)| Usage {
                payer: &**payer,
                days: days(&usage.days),
                points: usage
                    .points
                    .iter()
                    .map(|point| (point.at_ms, point.price.nanos, point.price.quantity))
                    .collect(),
                linked: usage
                    .linked
                    .iter()
                    .map(|(request, call)| (&**request, call.at_ms, call.quantity))
                    .collect(),
            })
            .collect(),
        matched: entry
            .matched
            .iter()
            .map(|(key, matched)| Matched {
                request: &*key.request,
                billed: key
                    .billed
                    .as_ref()
                    .map(|(payer, date)| (&**payer, Day(*date))),
                nanos: matched.spend.priced_nanos,
                priced_ms: matched.spend.newest_priced_ms,
                unresolved_ms: matched.spend.earliest_unresolved_ms,
                first_at_ms: matched.first_at_ms,
            })
            .collect(),
        linked: entry.linked.iter().map(|request| &**request).collect(),
        unresolved: entry
            .unresolved
            .iter()
            .map(|(date, calls)| (Day(*date), *calls))
            .collect(),
        credit: entry
            .credit
            .iter()
            .flat_map(|credit| &credit.groups)
            .map(|(key, extras)| Credit {
                date: Day(key.date),
                agent: key.agent.as_deref(),
                project: key.project.as_deref(),
                sign_in: key.sign_in.as_deref(),
                extras: *extras,
            })
            .collect(),
    };
    serde_json::to_string(&body).map_err(|error| error.to_string())
}

/// The saved hour, or `None` when its body is damaged.
fn decode(
    body: &str,
    revisions: Revisions,
    detail_from_ms: i64,
    names: &mut BTreeSet<Arc<str>>,
) -> Option<Entry> {
    let body: Body<String> = serde_json::from_str(body).ok()?;
    let mut name = |text: &str| intern(names, text);
    let charges = body
        .charges
        .iter()
        .map(|charge| {
            let key = ChargeKey {
                date: charge.date.0,
                agent: charge.agent.as_deref().map(&mut name),
                project: charge.project.as_deref().map(&mut name),
                sign_in: charge.sign_in.as_deref().map(&mut name),
                payer: charge.payer.as_deref().map(&mut name),
            };
            (key, charge.nanos)
        })
        .collect();
    let usage = body
        .usage
        .iter()
        .map(|usage| {
            let hour = HourUsage {
                days: usage
                    .days
                    .iter()
                    .map(|(date, quantity)| (date.0, *quantity))
                    .collect(),
                points: usage
                    .points
                    .iter()
                    .map(|&(at_ms, nanos, quantity)| PricePoint {
                        at_ms,
                        price: RecentPrice { nanos, quantity },
                    })
                    .collect(),
                linked: usage
                    .linked
                    .iter()
                    .map(|(request, at_ms, quantity)| {
                        let call = LinkedCall {
                            at_ms: *at_ms,
                            quantity: *quantity,
                        };
                        (name(request), call)
                    })
                    .collect(),
            };
            (name(&usage.payer), hour)
        })
        .collect();
    let matched = body
        .matched
        .iter()
        .map(|matched| {
            let key = MatchedKey {
                request: name(&matched.request),
                billed: matched
                    .billed
                    .as_ref()
                    .map(|(payer, date)| (name(payer), date.0)),
            };
            let spend = MatchedSpend {
                priced_nanos: matched.nanos,
                newest_priced_ms: matched.priced_ms,
                earliest_unresolved_ms: matched.unresolved_ms,
            };
            (
                key,
                HourMatch {
                    spend,
                    first_at_ms: matched.first_at_ms,
                },
            )
        })
        .collect();
    let credit = (!body.credit.is_empty()).then(|| {
        Box::new(CreditHour {
            groups: body
                .credit
                .iter()
                .map(|credit| {
                    (
                        ChargeKey {
                            date: credit.date.0,
                            agent: credit.agent.as_deref().map(&mut name),
                            project: credit.project.as_deref().map(&mut name),
                            sign_in: credit.sign_in.as_deref().map(&mut name),
                            payer: None,
                        },
                        credit.extras,
                    )
                })
                .collect(),
            faults: BTreeSet::new(),
        })
    });
    Some(Entry {
        revisions,
        detail_from_ms,
        paid: true,
        charges,
        usage,
        matched,
        linked: body.linked.iter().map(|request| name(request)).collect(),
        credit,
        unresolved: body
            .unresolved
            .iter()
            .map(|(date, calls)| (date.0, *calls))
            .collect(),
    })
}

impl HourlySpend {
    /// Take over the saved hours, whether they are current or not. The refresh
    /// that follows in the same snapshot reads the ones that aren't.
    pub(super) fn load(&mut self, conn: &Connection) -> Result<(), String> {
        if !self.saved_alike(conn)? {
            return Ok(());
        }
        let mut names = BTreeSet::new();
        let mut statement = sql(conn.prepare_cached(SAVED_HOURS))?;
        let mut rows = sql(statement.query([]))?;
        while let Some(row) = sql(rows.next())? {
            let hour = Hour {
                kind: sql(row.get(0))?,
                number: sql(row.get(1))?,
            };
            let revisions = (sql(row.get(2))?, sql(row.get(3))?);
            let detail_from_ms = sql(row.get(4))?;
            let entry = sql(row.get_ref(5))?
                .as_str()
                .ok()
                .and_then(|body| decode(body, revisions, detail_from_ms, &mut names));
            match entry {
                Some(entry) => {
                    self.hours.insert(hour, entry);
                }
                // Its revisions can be right, so only this gets it written again.
                None => {
                    self.outdated.insert(hour);
                }
            }
        }
        Ok(())
    }

    /// What the bodies depend on besides the ledger: format, zone and units. The
    /// zone comes with the version of its rules, because the bodies hold local dates.
    fn computed_for(&self) -> Result<(i64, String, String), String> {
        let zone = self.zone.ok_or("hourly spend was never refreshed")?;
        let units = serde_json::to_string(&self.units).map_err(|error| error.to_string())?;
        let zone = format!("{} {}", zone.name(), chrono_tz::IANA_TZDB_VERSION);
        Ok((FORMAT, zone, units))
    }

    /// Whether the saved bodies were computed as the ones in memory are.
    fn saved_alike(&self, conn: &Connection) -> Result<bool, String> {
        let mut statement =
            sql(conn.prepare_cached("SELECT format,zone,units FROM budget_hour_saved_for"))?;
        let stored: Option<(i64, String, String)> = sql(statement
            .query_row([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .optional())?;
        Ok(stored == Some(self.computed_for()?))
    }

    /// The hours whose saved row is missing or no longer serves, oldest first.
    /// With `ended_by`, only the hours that ended by then.
    pub fn unsaved(&self, conn: &Connection, ended_by: Option<i64>) -> Result<Vec<Hour>, String> {
        if self.hours.is_empty() {
            return Ok(Vec::new());
        }
        let mut saved = BTreeMap::<Hour, (Revisions, i64)>::new();
        if self.saved_alike(conn)? {
            let mut statement = sql(conn.prepare_cached(SAVED_REVISIONS))?;
            let mut rows = sql(statement.query([]))?;
            while let Some(row) = sql(rows.next())? {
                let hour = Hour {
                    kind: sql(row.get(0))?,
                    number: sql(row.get(1))?,
                };
                let revisions = (sql(row.get(2))?, sql(row.get(3))?);
                saved.insert(hour, (revisions, sql(row.get(4))?));
            }
        }
        let unsaved = |hour: Hour, entry: &Entry| match saved.get(&hour) {
            existing if entry.has_credit_fault() => existing.is_some(),
            None => entry.paid,
            // After the clock was set back, the row can lack details that the
            // hour in memory has again.
            Some(&(revisions, detail_from_ms)) => {
                self.outdated.contains(&hour)
                    || revisions != entry.revisions
                    || !hour.has_details(detail_from_ms, entry.detail_from_ms)
            }
        };
        Ok(self
            .hours
            .iter()
            .filter(|(hour, _)| ended_by.is_none_or(|at_ms| hour.ends_by(at_ms)))
            .filter(|(hour, entry)| unsaved(**hour, entry))
            .map(|(hour, _)| *hour)
            .collect())
    }

    /// Save `hours` in the caller's transaction and return the ones that now
    /// agree with memory. Report those with [`HourlySpend::mark_saved`] once it
    /// commits. `marked` are the hours of committed writes that no refresh has
    /// taken into account yet.
    ///
    /// The caller must hold the writer lock while it reads `marked` and until the
    /// commit. A write can commit between the refresh and this transaction. If it
    /// advanced a revision, the row would carry the old one and cost only a read;
    /// but a link, an unlink or a stamp advances none. Its trigger has already
    /// deleted the saved row, and writing the hour from memory now would bring the
    /// contents from before the link back under revisions that look current. No
    /// later write would remove them. `marked` names exactly these hours. The
    /// revisions are compared as well, so that no row is written that is already
    /// known to be old.
    pub fn save(
        &self,
        tx: &Transaction<'_>,
        hours: &[Hour],
        marked: &BTreeSet<Hour>,
    ) -> Result<Vec<Hour>, String> {
        if !self.saved_alike(tx)? {
            let (format, zone, units) = self.computed_for()?;
            sql(tx.execute("DELETE FROM budget_hour_saved", []))?;
            sql(tx.execute(
                "INSERT OR REPLACE INTO budget_hour_saved_for(id,format,zone,units)
                 VALUES (1,?1,?2,?3)",
                params![format, zone, units],
            ))?;
        }
        let mut revisions =
            sql(tx.prepare_cached(&format!("{REVISIONS} WHERE s.kind=?1 AND s.hour_number=?2")))?;
        let mut write = sql(tx.prepare_cached(
            "INSERT OR REPLACE INTO budget_hour_saved(kind,hour_number,summary_revision,
                 attribution_revision,detail_from_ms,body) VALUES (?1,?2,?3,?4,?5,?6)",
        ))?;
        let mut remove = sql(
            tx.prepare_cached("DELETE FROM budget_hour_saved WHERE kind=?1 AND hour_number=?2")
        )?;
        let mut saved = Vec::new();
        for &hour in hours {
            let Some(entry) = self.hours.get(&hour).filter(|_| !marked.contains(&hour)) else {
                continue;
            };
            let stored = sql(revisions
                .query_row([hour.kind, hour.number], hour_revisions)
                .optional())?;
            if stored != Some((hour, entry.revisions)) {
                continue;
            }
            if entry.paid && !entry.has_credit_fault() {
                sql(write.execute(params![
                    hour.kind,
                    hour.number,
                    entry.revisions.0,
                    entry.revisions.1,
                    entry.detail_from_ms,
                    encode(entry)?
                ]))?;
            } else {
                // Do not keep a saved answer for an empty hour or one with a fault.
                sql(remove.execute([hour.kind, hour.number]))?;
            }
            saved.push(hour);
        }
        Ok(saved)
    }

    /// The transaction in which [`HourlySpend::save`] returned `hours` committed.
    pub fn mark_saved(&mut self, hours: &[Hour]) {
        for hour in hours {
            self.outdated.remove(hour);
        }
    }
}
