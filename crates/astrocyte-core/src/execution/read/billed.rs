//! What the monthly allowances of keys take off the cost in Runs.
//!
//! The stored Runs cells hold list prices and don't name the key that paid. The free
//! part of a day changes with every call that the key pays for in that month, so
//! nothing of it is stored: each read looks up the calls that an allowance pays for.
use super::{json_text, ReportError};
use crate::{
    allowance::BilledFraction,
    report::allowances::{first_month, month_at, Billing, Credits, Plan},
};
use chrono::{Months, NaiveDate};
use chrono_tz::Tz;
use rusqlite::{types::Value, Connection};
use std::collections::{BTreeMap, BTreeSet};

/// The same daily fractions as in `spend.report`.
#[derive(Clone)]
pub(super) struct Billed {
    billing: Billing,
    /// How far this computer's own usage is read. None if another computer or the
    /// caller supplied every fraction.
    local: Option<Loaded>,
}

#[derive(Clone)]
struct Loaded {
    zone: Tz,
    first: Option<NaiveDate>,
    months: BTreeSet<NaiveDate>,
}

/// A call whose key has free usage on the call's day.
pub(super) struct FreeCall {
    pub at: i64,
    pub model: (Option<String>, Option<String>),
    date: NaiveDate,
    key: String,
    fraction: BilledFraction,
    list_nanos: i128,
}

impl FreeCall {
    pub(super) fn credit(&self, credits: &mut Credits) -> Result<(), ReportError> {
        credits.observe(self.date, &self.key, self.fraction, self.list_nanos)
    }
}

impl From<&Billing> for Billed {
    fn from(billing: &Billing) -> Self {
        Self {
            billing: billing.clone(),
            local: None,
        }
    }
}

impl Billed {
    pub(super) fn local(conn: &Connection, zone: Tz) -> Result<Self, ReportError> {
        Ok(Self {
            billing: Billing::in_zone(zone),
            local: Some(Loaded {
                zone,
                first: first_month(conn)?,
                months: BTreeSet::new(),
            }),
        })
    }

    /// Read the usage of the local months that a range touches. A run can reach far
    /// outside the range of a page, so its months are known only with its calls.
    fn load(&mut self, conn: &Connection, from: i64, to: i64) -> Result<(), ReportError> {
        let Some(loaded) = &mut self.local else {
            return Ok(());
        };
        let Some(first) = loaded.first else {
            return Ok(());
        };
        let mut month = month_at(loaded.zone, from)?.max(first);
        let last = month_at(loaded.zone, to - 1)?;
        while month <= last {
            if loaded.months.insert(month) {
                let plan = Plan::month(conn, loaded.zone, month)?;
                self.billing
                    .extend(plan.billing(plan.local_usage(conn)?, [])?);
            }
            month = month
                .checked_add_months(Months::new(1))
                .ok_or(ReportError::Calendar)?;
        }
        Ok(())
    }

    /// The calls of a range that an allowance pays for, by event key.
    pub(super) fn in_range(
        &mut self,
        conn: &Connection,
        from: i64,
        to: i64,
    ) -> Result<BTreeMap<i64, FreeCall>, ReportError> {
        self.load(conn, from, to)?;
        let Some((from, to)) = self.billing.free_span(from, to)? else {
            return Ok(BTreeMap::new());
        };
        self.calls(
            conn,
            "usage_event e INDEXED BY usage_event_budget_occurred
             WHERE e.occurred_at_ms>=? AND e.occurred_at_ms<?",
            vec![from.into(), to.into()],
        )
    }

    /// Those of a run's calls that an allowance pays for. An undated call has no
    /// day, so it stays at list price.
    pub(super) fn of_run(
        &mut self,
        conn: &Connection,
        calls: &BTreeMap<i64, Option<i64>>,
    ) -> Result<BTreeMap<i64, FreeCall>, ReportError> {
        let dated = || calls.values().flatten().copied();
        if let Some((first, last)) = dated().min().zip(dated().max()) {
            self.load(conn, first, last.saturating_add(1))?;
        }
        let mut free = BTreeSet::new();
        for (&key, at) in calls {
            if let Some(at) = at {
                if self.billing.day(*at)?.is_some() {
                    free.insert(key);
                }
            }
        }
        if free.is_empty() {
            return Ok(BTreeMap::new());
        }
        self.calls(
            conn,
            "usage_event e WHERE e.event_key IN (SELECT value FROM json_each(?))",
            vec![json_text(&free)?.into()],
        )
    }

    fn calls(
        &self,
        conn: &Connection,
        source: &str,
        mut bindings: Vec<Value>,
    ) -> Result<BTreeMap<i64, FreeCall>, ReportError> {
        bindings.push(json_text(&self.billing.keys())?.into());
        let managed = crate::usage_origin::columns_sql(
            crate::usage_origin::Origin::CortexKit,
            "e.producer",
            "e.runner",
        );
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT e.event_key,e.occurred_at_ms,COALESCE(e.resolved_credential,e.auth_selection),
                    e.provider,e.model,
                    (SELECT SUM(c.charge_nanos) FROM priced_charge c
                      WHERE c.event_key=e.event_key AND c.outcome='priced' AND NOT EXISTS (
                          SELECT 1 FROM priced_charge next WHERE next.supersedes=c.charge_key))
             FROM {source} AND e.charge_basis='metered_api' AND e.currency='USD' AND {managed}
               AND COALESCE(e.resolved_credential,e.auth_selection) IN (SELECT value FROM json_each(?))"
        ))?;
        let mut rows = stmt.query(rusqlite::params_from_iter(bindings))?;
        let mut calls = BTreeMap::new();
        while let Some(row) = rows.next()? {
            let Some(list_nanos) = row.get::<_, Option<i64>>(5)?.filter(|nanos| *nanos != 0) else {
                continue;
            };
            let at = row.get(1)?;
            let Some((date, fractions)) = self.billing.day(at)? else {
                continue;
            };
            let key: String = row.get(2)?;
            let Some(&fraction) = fractions.get(key.as_str()) else {
                continue;
            };
            calls.insert(
                row.get(0)?,
                FreeCall {
                    at,
                    model: (row.get(3)?, row.get(4)?),
                    date,
                    key,
                    fraction,
                    list_nanos: list_nanos.into(),
                },
            );
        }
        Ok(calls)
    }
}
