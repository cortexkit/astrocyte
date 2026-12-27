use super::{
    sql, text, CallReader, ChargeKey, Hour, HourlySpend, Month, ScopeKind, DATED_CALLS, HOUR_MS,
    UNDATED_CALLS,
};
use crate::budget_holds::store::CURRENT_HEAD;
use crate::budget_periods::BudgetPeriods;
use crate::budget_totals::Scope;
use crate::calendar::local_date;
use crate::fact::ChargeBasis;
use crate::paid_extras::{PaidExtraCall, PaidExtraError, PaidExtrasSum};
use crate::plan_credit::PlanCredit;
use crate::report::{blocks_event_total, has_complete_price, ReportError};
use chrono::NaiveDate;
use rusqlite::{params, Connection, Row, ToSql};
use std::collections::{BTreeMap, BTreeSet};

/// Paid credit spend by scope, kept apart from the amounts used to enforce limits.
pub type PaidExtrasByScope = BTreeMap<Scope, PeriodPaidExtras>;

#[derive(Debug, Default, PartialEq, Eq)]
pub struct PeriodPaidExtras {
    pub day: PaidExtrasSum,
    pub month: PaidExtrasSum,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Fault {
    date: NaiveDate,
    event_key: i64,
    error: PaidExtraError,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct CreditHour {
    pub(super) groups: BTreeMap<ChargeKey, PaidExtrasSum>,
    pub(super) faults: BTreeSet<Fault>,
}

impl CreditHour {
    pub(super) fn fault_keys(&self) -> impl Iterator<Item = (i64, PaidExtraError)> + '_ {
        self.faults
            .iter()
            .map(|fault| (fault.event_key, fault.error))
    }

    fn groups_in(&self, month: Month) -> impl Iterator<Item = (&ChargeKey, &PaidExtrasSum)> {
        self.groups
            .iter()
            .filter(move |(key, _)| month.contains(key.date))
    }

    fn faults_in(&self, month: Month) -> impl Iterator<Item = &Fault> {
        self.faults
            .iter()
            .filter(move |fault| month.contains(fault.date))
    }
}

// Stay on the budget date indexes, and probe measurements and current heads
// only for the selected marks. The catalog is not part of the ordinary read.
// The attribution columns match the ordinary budget scan (2 through 12).
fn credit_sql(calls: &str) -> String {
    format!(
        "SELECT calls.budget_date,calls.event_key,
                COALESCE(l.agent_id,s.agent_id,b.agent_id,v.agent_id),COALESCE(l.project_id,s.project_id),
                COALESCE(e.resolved_credential,l.credential_id,NULLIF(e.auth_selection,'')),
                e.runner,e.session,e.run_ref,e.flow_ref,b.agent_id,b.agent_run_id,b.flow_id,b.call_kind,
                credit.paid_credits,credit.provider_paid_credits,e.currency IS NOT NULL,
                m.kind<>'observed',m.quantity_units IS 0,c.outcome,c.charge_nanos,
                CASE WHEN c.outcome='priced' AND COALESCE(credit.provider_paid_credits,credit.paid_credits)=1
                     THEN c.catalog_entry END
         FROM ({calls}) calls
         CROSS JOIN plan_credit credit ON credit.event_key=calls.event_key
         CROSS JOIN usage_event e ON e.event_key=calls.event_key
         LEFT JOIN budget_event_link l ON l.event_id=calls.event_key
         LEFT JOIN budget_event_stamp s ON s.event_id=calls.event_key
         LEFT JOIN broca_scope_stamp b ON b.event_key=calls.event_key
         LEFT JOIN media_caller v ON v.event_key=calls.event_key
         LEFT JOIN measurement m ON m.event_key=calls.event_key
             AND COALESCE(credit.provider_paid_credits,credit.paid_credits)=1
         LEFT JOIN priced_charge c ON {CURRENT_HEAD}
         WHERE e.currency IS NULL OR e.currency='USD'"
    )
}

struct CreditCall {
    event: i64,
    hour: Hour,
    date: Option<NaiveDate>,
    scope: Option<ChargeKey>,
    measurements: u32,
    examined: u32,
    blocked: bool,
    evidence: Result<Option<PaidExtraCall>, PaidExtraError>,
}

impl CreditCall {
    fn add(&mut self, row: &Row<'_>) -> Result<(), String> {
        let Ok(Some(call)) = &mut self.evidence else {
            return Ok(());
        };
        let outcome = text(row, 18)?;
        let billed = sql(row.get::<_, Option<bool>>(16))? == Some(true);
        let Some(measurements) = self.measurements.checked_add(u32::from(billed)) else {
            self.evidence = Err(PaidExtraError::Arithmetic);
            return Ok(());
        };
        let Some(examined) = self.examined.checked_add(u32::from(outcome.is_some())) else {
            self.evidence = Err(PaidExtraError::Arithmetic);
            return Ok(());
        };
        self.measurements = measurements;
        self.examined = examined;
        if outcome.is_some() {
            self.blocked |= blocks_event_total(outcome, billed && sql(row.get(17))?);
        }
        if outcome == Some("priced") {
            let Some(nanos) = sql(row.get::<_, Option<i64>>(19))? else {
                self.evidence = Err(PaidExtraError::PriceEstimate);
                return Ok(());
            };
            let nanos = if sql(row.get(15))? { nanos } else { 0 };
            if let Err(fault) = call.observe_priced_head(nanos, sql(row.get_ref(20))?) {
                self.evidence = Err(fault);
            }
        }
        Ok(())
    }

    fn finish(self, hours: &mut BTreeMap<Hour, CreditHour>) -> Result<(), String> {
        match (self.evidence, self.date, self.scope) {
            (Err(error), Some(date), _) => {
                hours.entry(self.hour).or_default().faults.insert(Fault {
                    date,
                    event_key: self.event,
                    error,
                });
            }
            (Ok(Some(call)), _, Some(scope)) => {
                let fully_priced =
                    has_complete_price(self.measurements, self.examined, self.blocked);
                hours
                    .entry(self.hour)
                    .or_default()
                    .groups
                    .entry(scope)
                    .or_default()
                    .checked_add(call.finish(fully_priced).sum)
                    .map_err(|error| format!("{error:?}"))?;
            }
            _ => {}
        }
        Ok(())
    }
}

impl CallReader<'_> {
    pub(super) fn read_credit_hours(
        &mut self,
        first: Hour,
        last: Hour,
    ) -> Result<BTreeMap<Hour, CreditHour>, String> {
        let mut hours = BTreeMap::new();
        if first.is_dated() {
            let end = last.start_ms().saturating_add(HOUR_MS);
            self.read_credits(
                DATED_CALLS,
                params![first.start_ms(), end],
                true,
                &mut hours,
            )?;
        } else {
            self.read_credits(UNDATED_CALLS, params![], false, &mut hours)?;
        }
        Ok(hours)
    }

    fn read_credits(
        &mut self,
        calls: &str,
        parameters: &[&dyn ToSql],
        dated: bool,
        hours: &mut BTreeMap<Hour, CreditHour>,
    ) -> Result<(), String> {
        let mut statement = sql(self.conn.prepare_cached(&credit_sql(calls)))?;
        let mut rows = sql(statement.query(parameters))?;
        let mut current: Option<CreditCall> = None;
        while let Some(row) = sql(rows.next())? {
            let event: i64 = sql(row.get(1))?;
            if current.as_ref().is_none_or(|call| call.event != event) {
                if let Some(done) = current.take() {
                    done.finish(hours)?;
                }
                let at: i64 = sql(row.get(0))?;
                let date = local_date(at, self.zone);
                let evidence = PlanCredit::read_joined(row, 13)
                    .map(|mark| PaidExtraCall::new(ChargeBasis::MeteredApi, mark))
                    .map_err(|_| PaidExtraError::Mark);
                let scope = match (date, &evidence) {
                    (Some(date), Ok(Some(_))) if at >= self.from => {
                        Some(self.charge_key(row, date, None)?)
                    }
                    _ => None,
                };
                current = Some(CreditCall {
                    event,
                    hour: if dated {
                        Hour::dated(at)
                    } else {
                        Hour::UNDATED
                    },
                    date,
                    scope,
                    measurements: 0,
                    examined: 0,
                    blocked: false,
                    evidence,
                });
            }
            current
                .as_mut()
                .expect("a row belongs to a call")
                .add(row)?;
        }
        if let Some(done) = current {
            done.finish(hours)?;
        }
        Ok(())
    }
}

impl HourlySpend {
    /// Visit the UTC hours that overlap the window. The caller still filters by
    /// local date inside the first and last hour, and for undated calls.
    fn credit_window(&self, start: i64, end: i64) -> impl Iterator<Item = (&Hour, &super::Entry)> {
        self.hours
            .range(Hour::dated(start)..=Hour::dated(end.saturating_sub(1).max(start)))
            .chain(self.hours.get_key_value(&Hour::UNDATED))
    }

    /// The display subset before allowances, independent of priced spend and
    /// reservations. A fault in the month makes even its day subtotal unknown.
    pub fn paid_extras(&self, periods: BudgetPeriods) -> Result<PaidExtrasByScope, String> {
        let month = self.month(periods)?;
        let credits = || {
            self.credit_window(periods.month.start_ms, periods.month.resets_at_ms)
                .filter_map(|(_, entry)| entry.credit.as_deref())
        };
        if credits().any(|credit| credit.faults_in(month).next().is_some()) {
            return Ok(BTreeMap::new());
        }
        let mut totals: PaidExtrasByScope = BTreeMap::new();
        for (key, sum) in credits().flat_map(|credit| credit.groups_in(month)) {
            for (kind, id) in [
                (ScopeKind::Overall, Some("")),
                (ScopeKind::Alfonso, key.agent.as_deref()),
                (ScopeKind::Project, key.project.as_deref()),
                (ScopeKind::SignIn, key.sign_in.as_deref()),
            ] {
                let Some(id) = id else { continue };
                let totals = totals.entry(kind.scope(id)).or_default();
                totals
                    .month
                    .checked_add(*sum)
                    .map_err(|error| format!("{error:?}"))?;
                if key.date == month.today {
                    totals
                        .day
                        .checked_add(*sum)
                        .map_err(|error| format!("{error:?}"))?;
                }
            }
        }
        Ok(totals)
    }

    /// The daily check reads only this month's paid credit groups and evidence
    /// faults, without rebuilding all of the budget hours.
    pub fn audit_paid_extras(
        &self,
        conn: &Connection,
        periods: BudgetPeriods,
    ) -> Result<bool, String> {
        let month = self.month(periods)?;
        let start = periods.month.start_ms.min(periods.day.start_ms);
        let end = periods.month.resets_at_ms.max(periods.day.resets_at_ms);
        let mut reader = CallReader {
            conn,
            zone: self.zone.ok_or("hourly spend has no current local date")?,
            from: start,
            units: &self.units,
            resolver: Default::default(),
            names: BTreeSet::new(),
            measurements: 0,
        };
        let mut actual = BTreeMap::new();
        reader.read_credits(DATED_CALLS, params![start, end], true, &mut actual)?;
        reader.read_credits(
            &format!("{UNDATED_CALLS} AND recorded_at_ms>=?1 AND recorded_at_ms<?2"),
            params![start, end],
            false,
            &mut actual,
        )?;
        let empty = CreditHour::default();
        for (hour, entry) in self.credit_window(start, end) {
            let kept = entry.credit.as_deref().unwrap_or(&empty);
            let fresh = actual.remove(hour).unwrap_or_default();
            if !kept.groups_in(month).eq(fresh.groups_in(month))
                || !kept.faults_in(month).eq(fresh.faults_in(month))
            {
                return Ok(false);
            }
        }
        Ok(actual.is_empty())
    }

    pub(super) fn warn_credit_faults(&mut self, faults: BTreeSet<(i64, PaidExtraError)>) {
        for &(event_key, fault) in faults.difference(&self.warned_credit_faults) {
            let error = ReportError::from(fault);
            tracing::warn!(
                event_key,
                ?error,
                "paid extras evidence is not usable for spend limits"
            );
        }
        self.warned_credit_faults = faults;
    }
}
