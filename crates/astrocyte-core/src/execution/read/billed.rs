//! What the monthly allowances of keys take off the cost in Runs.
//!
//! The stored Runs cells hold list prices and don't name the key that paid. The free
//! part of a day changes with every call that the key pays for in that month, so
//! nothing of it is stored: each read looks up the calls that an allowance pays for.
use super::{json_text, ReportError};
use crate::{
    allowance::BilledFraction,
    report::allowances::{
        first_month, month_at, shared::CreditConflicts, Adjustment, Billing, Credits, Plan,
        Projection,
    },
};
use chrono::{Months, NaiveDate};
use chrono_tz::Tz;
use rusqlite::{types::Value, Connection};
use std::collections::{BTreeMap, BTreeSet};

/// The same daily fractions as in `spend.report`.
#[derive(Clone)]
pub(super) struct Billed {
    billing: Billing,
    conflicts: Option<Conflicts>,
    /// How far this computer's own usage is read. None if another computer or the
    /// caller supplied every fraction.
    local: Option<Loaded>,
}

#[derive(Clone)]
struct Conflicts {
    index: CreditConflicts,
    hits: BTreeSet<usize>,
}

pub(super) enum PricedCall {
    Discount(FreeCall),
    Conflict(usize),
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
            conflicts: None,
            local: None,
        }
    }
}

impl Billed {
    pub(super) fn local(conn: &Connection, zone: Tz) -> Result<Self, ReportError> {
        Ok(Self {
            billing: Billing::in_zone(zone),
            conflicts: None,
            local: Some(Loaded {
                zone,
                first: first_month(conn)?,
                months: BTreeSet::new(),
            }),
        })
    }

    pub(super) fn with_conflicts(billing: &Billing, conflicts: &CreditConflicts) -> Self {
        Self {
            conflicts: Some(Conflicts {
                index: conflicts.clone(),
                hits: BTreeSet::new(),
            }),
            ..Self::from(billing)
        }
    }

    pub(super) fn hit(&mut self, index: usize) {
        if let Some(conflicts) = &mut self.conflicts {
            conflicts.hits.insert(index);
        }
    }

    pub(super) fn take_hits(&mut self) -> Option<Vec<usize>> {
        let conflicts = self.conflicts.as_mut()?;
        Some(std::mem::take(&mut conflicts.hits).into_iter().collect())
    }

    fn projection(&self) -> Projection<'_> {
        Projection::new(
            &self.billing,
            self.conflicts.as_ref().map(|plan| &plan.index),
        )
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

    /// Priced calls that can affect allowance credit or witness a dispute.
    pub(super) fn in_range(
        &mut self,
        conn: &Connection,
        from: i64,
        to: i64,
    ) -> Result<BTreeMap<i64, PricedCall>, ReportError> {
        self.load(conn, from, to)?;
        let Some((from, to)) = self.projection().span(from, to)? else {
            return Ok(BTreeMap::new());
        };
        self.calls(
            conn,
            "usage_event e INDEXED BY usage_event_budget_occurred
             WHERE e.occurred_at_ms>=? AND e.occurred_at_ms<?",
            vec![from.into(), to.into()],
            (from, to),
        )
    }

    /// An undated call stays at list price and cannot witness a dispute.
    pub(super) fn of_run(
        &mut self,
        conn: &Connection,
        calls: &BTreeMap<i64, Option<i64>>,
    ) -> Result<BTreeMap<i64, PricedCall>, ReportError> {
        let dated = || calls.values().flatten().copied();
        let Some((first, last)) = dated().min().zip(dated().max()) else {
            return Ok(BTreeMap::new());
        };
        let after = last.saturating_add(1);
        self.load(conn, first, after)?;
        let projection = self.projection();
        let mut free = BTreeSet::new();
        for (&key, at) in calls {
            if let Some(at) = at {
                if projection.day(*at)?.is_some() {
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
            (first, after),
        )
    }

    fn calls(
        &self,
        conn: &Connection,
        source: &str,
        mut bindings: Vec<Value>,
        (from, to): (i64, i64),
    ) -> Result<BTreeMap<i64, PricedCall>, ReportError> {
        let projection = self.projection();
        let keys = if self.conflicts.is_some() {
            projection.interval_keys(from, to)?
        } else {
            self.billing.keys()
        };
        if keys.is_empty() {
            return Ok(BTreeMap::new());
        }
        bindings.push(json_text(&keys)?.into());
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
            let Some(day) = projection.day(at)? else {
                continue;
            };
            let key = row.get_ref(2)?;
            let key = key
                .as_str()
                .map_err(|_| ReportError::Integrity("invalid allowance key"))?;
            let call = match day.lookup(key) {
                Some(Adjustment::Conflict(index)) => PricedCall::Conflict(index),
                Some(Adjustment::Discount(fraction)) => PricedCall::Discount(FreeCall {
                    at,
                    model: (row.get(3)?, row.get(4)?),
                    date: day.date,
                    key: key.to_owned(),
                    fraction,
                    list_nanos: list_nanos.into(),
                }),
                None => continue,
            };
            calls.insert(row.get(0)?, call);
        }
        Ok(calls)
    }
}
