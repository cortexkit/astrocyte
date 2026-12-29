//! Priced spend by budget scope in the current calendar periods.

use std::collections::BTreeMap;

use rusqlite::{params, Connection, Row, StatementStatus};

use crate::allowance::{BilledFraction, Billing};
use crate::attribution::Resolver;
use crate::broca::ScopeStamp;
use crate::budget_holds::ReservedSpend;
use crate::budget_periods::BudgetPeriods;
use crate::usage_origin::{columns_sql, Origin};

// For Thalamus, auth_selection comes from the attempt's payer record. The
// hold can already name the next step's sign-in when the bill arrives.
// Elsewhere the selection can be a route, not a credential that paid.
pub(crate) const SIGN_IN_SQL: &str = "COALESCE(e.resolved_credential,
    CASE WHEN e.runner='thalamus' THEN NULLIF(e.auth_selection,'') END,
    l.credential_id,NULLIF(e.auth_selection,''))";

// Keep the date branches separate so each uses its partial index. Drive the
// head lookups from those calls, not the charge history.
const METERED: &str = "SELECT event_key,occurred_at_ms FROM usage_event INDEXED BY usage_event_budget_occurred
    WHERE charge_basis='metered_api' AND occurred_at_ms>=?1 AND occurred_at_ms<?2
    UNION ALL
    SELECT event_key,recorded_at_ms FROM usage_event INDEXED BY usage_event_budget_undated_recorded
    WHERE charge_basis='metered_api' AND occurred_at_ms IS NULL AND recorded_at_ms>=?1 AND recorded_at_ms<?2";

pub(crate) fn charge_heads_sql(metered: &str) -> String {
    let managed = columns_sql(Origin::CortexKit, "e.producer", "e.runner");
    format!(
        "WITH metered(event_key,budget_date) AS ({metered})
SELECT m.budget_date,c.charge_nanos,
       COALESCE(l.agent_id,s.agent_id,b.agent_id,v.agent_id),COALESCE(l.project_id,s.project_id),
       {SIGN_IN_SQL},
       e.runner,e.session,e.run_ref,e.flow_ref,b.agent_id,b.agent_run_id,b.flow_id,b.call_kind,
       e.resolved_credential,e.auth_selection
FROM metered m
CROSS JOIN priced_charge c ON c.event_key=m.event_key
CROSS JOIN usage_event e ON e.event_key=m.event_key
LEFT JOIN budget_event_link l ON l.event_id=m.event_key
LEFT JOIN budget_event_stamp s ON s.event_id=m.event_key
LEFT JOIN broca_scope_stamp b ON b.event_key=m.event_key
LEFT JOIN media_caller v ON v.event_key=m.event_key
WHERE c.charge_basis='metered_api' AND c.currency='USD' AND c.charge_nanos IS NOT NULL AND {managed}
   AND NOT EXISTS (SELECT 1 FROM priced_charge next WHERE next.supersedes=c.charge_key)"
    )
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Scope {
    Overall,
    Alfonso(String),
    Project(String),
    SignIn(String),
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PricedSpend {
    pub day_nanos: i128,
    pub month_nanos: i128,
}

impl PricedSpend {
    pub(crate) fn add(&mut self, day: bool, nanos: i128) -> Result<(), String> {
        self.month_nanos = add(self.month_nanos, nanos)?;
        if day {
            self.day_nanos = add(self.day_nanos, nanos)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BudgetTotals {
    pub periods: BudgetPeriods,
    pub scopes: BTreeMap<Scope, PricedSpend>,
    pub reservations: BTreeMap<Scope, ReservedSpend>,
}

/// Recompute priced spend from ledger facts in the caller's read transaction.
/// A read transaction keeps the charge heads and attribution on one snapshot.
pub fn read_priced(conn: &Connection, periods: BudgetPeriods) -> Result<BudgetTotals, String> {
    scan(conn, periods).map(|(totals, _, _)| totals)
}

fn scan(conn: &Connection, periods: BudgetPeriods) -> Result<(BudgetTotals, u64, i32), String> {
    scan_billed(conn, periods, None)
}

pub fn read_billed(
    conn: &Connection,
    periods: BudgetPeriods,
    billing: &Billing<'_>,
) -> Result<BudgetTotals, String> {
    scan_billed(conn, periods, Some(billing)).map(|(totals, _, _)| totals)
}

fn scan_billed(
    conn: &Connection,
    periods: BudgetPeriods,
    billing: Option<&Billing<'_>>,
) -> Result<(BudgetTotals, u64, i32), String> {
    let mut totals = BudgetTotals {
        periods,
        scopes: BTreeMap::from([(Scope::Overall, PricedSpend::default())]),
        reservations: BTreeMap::new(),
    };
    let mut resolver = Resolver::default();
    let mut statement = sql(conn.prepare(&charge_heads_sql(METERED)))?;
    let mut rows =
        sql(statement.query(params![periods.month.start_ms, periods.month.resets_at_ms]))?;
    let mut returned = 0;
    let mut list_by_key_day = BTreeMap::<(&str, u32, Scope), (i128, bool, BilledFraction)>::new();
    while let Some(row) = sql(rows.next())? {
        returned += 1;
        let at: i64 = sql(row.get(0))?;
        let nanos = i128::from(sql(row.get::<_, i64>(1))?);
        let mut agent: Option<String> = sql(row.get(2))?;
        let mut project: Option<String> = sql(row.get(3))?;
        let credential: Option<String> = sql(row.get(4))?;
        if agent.is_none() || project.is_none() {
            let (fact_agent, fact_project) = attribution(&mut resolver, conn, row)?;
            agent = agent.or(fact_agent);
            project = project.or(fact_project);
        }
        let day = (periods.day.start_ms..periods.day.resets_at_ms).contains(&at);
        let fraction = if let Some(billing) = billing.filter(|billing| !billing.keys.is_empty()) {
            let resolved: Option<String> = sql(row.get(13))?;
            let selected: Option<String> = sql(row.get(14))?;
            billing
                .fraction(at, resolved.as_deref(), selected.as_deref())
                .filter(|(_, _, ratio)| ratio.billed != ratio.total)
        } else {
            None
        };
        for scope in [
            Some(Scope::Overall),
            agent.map(Scope::Alfonso),
            project.map(Scope::Project),
            credential.map(Scope::SignIn),
        ]
        .into_iter()
        .flatten()
        {
            if let Some((id, local_day, fraction)) = fraction {
                let entry = list_by_key_day
                    .entry((id, local_day, scope))
                    .or_insert((0, day, fraction));
                entry.0 = add(entry.0, nanos)?;
            } else {
                add_charge(&mut totals, scope, day, nanos)?;
            }
        }
    }
    for ((_, _, scope), (list, day, fraction)) in list_by_key_day {
        add_charge(&mut totals, scope, day, fraction.apply(list)?)?;
    }
    drop(rows);
    Ok((
        totals,
        returned,
        statement.get_status(StatementStatus::VmStep),
    ))
}

fn add_charge(
    totals: &mut BudgetTotals,
    scope: Scope,
    day: bool,
    nanos: i128,
) -> Result<(), String> {
    totals.scopes.entry(scope).or_default().add(day, nanos)
}

/// Resolve who a call was for from the evidence in columns 5 to 12 of `row`.
pub(crate) fn attribution(
    resolver: &mut Resolver,
    conn: &Connection,
    row: &Row<'_>,
) -> Result<(Option<String>, Option<String>), String> {
    let runner: Option<String> = sql(row.get(5))?;
    let session: Option<String> = sql(row.get(6))?;
    let run: Option<String> = sql(row.get(7))?;
    let flow: Option<String> = sql(row.get(8))?;
    // Budgets use the same per-call attribution evidence as spend reports,
    // but do not need a workspace at the time of the call.
    let tuple = resolver.resolve(
        conn,
        runner.as_deref(),
        session.as_deref(),
        run.as_deref(),
        flow.as_deref(),
        None,
    )?;
    let kind: Option<String> = sql(row.get(12))?;
    let tuple = if let Some(kind) = kind {
        let stamp = ScopeStamp {
            agent_id: sql(row.get(9))?,
            agent_run_id: sql(row.get(10))?,
            flow_id: sql(row.get(11))?,
        };
        resolver.apply_stamp(conn, tuple, &stamp, &kind, None)?.0
    } else {
        tuple
    };
    Ok((tuple.alfonso, tuple.project_id))
}

fn sql<T>(result: rusqlite::Result<T>) -> Result<T, String> {
    result.map_err(|error| error.to_string())
}

pub(crate) fn add(left: i128, right: i128) -> Result<i128, String> {
    left.checked_add(right)
        .ok_or_else(|| "priced budget total exceeds the signed 128-bit range".into())
}

#[cfg(test)]
mod tests;
