use super::{
    billed::{Billed, FreeCall, PricedCall},
    detail::WholePricing,
    json_text,
    selection::Query,
    Count, Model, RangeRequest,
};
use crate::{
    execution::Identity,
    fleet_runs::{self, ExactListValue, Money, ShareTotals},
    paid_extras::{PaidExtras, PaidExtrasSum},
    report::{
        allowances::Credits,
        hourly::{
            atoms, runs_storage,
            valuation::{
                execution::{
                    cells::{Cell, Ungrouped},
                    Call, Valuer,
                },
                fees::{Allocation, DayMember, Deduced, Fraction, Weights, DAY_MS},
                surface::ListValue,
            },
        },
        ReportError, ReportTokens,
    },
    store::read_sql_integer,
};
use rusqlite::{params, types::Value, Connection};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[cfg(test)]
mod paid_extras_tests;

const HOUR_MS: i64 = 3_600_000;

fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T, ReportError> {
    serde_json::from_str(value).map_err(|_| ReportError::Integrity("invalid Runs valuation cell"))
}

fn usd(nanos: i64) -> Money {
    Money {
        currency: "USD".into(),
        nanos,
    }
}

fn money(cost: &BTreeMap<String, i128>) -> Result<Vec<Money>, ReportError> {
    cost.iter()
        .map(|(currency, nanos)| {
            Ok(Money {
                currency: currency.clone(),
                nanos: i64::try_from(*nanos).map_err(|_| ReportError::Arithmetic)?,
            })
        })
        .collect()
}

#[derive(Debug, Serialize)]
pub struct Figures {
    calls: u64,
    tokens: ReportTokens,
    cost: Vec<Money>,
    list_value: ListValue,
    deduced: Option<Deduced>,
    fee_share: Option<Money>,
    covered_by_plan_calls: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    paid_extras: Option<PaidExtras>,
}

#[derive(Clone, Debug, Serialize)]
struct Other {
    calls: u64,
    tokens: ReportTokens,
    cost: Vec<Money>,
    list_value: ListValue,
    deduced: Option<Deduced>,
}

impl From<Figures> for Other {
    fn from(value: Figures) -> Self {
        Self {
            calls: value.calls,
            tokens: value.tokens,
            cost: value.cost,
            list_value: value.list_value,
            deduced: value.deduced,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
struct Earlier {
    reason: &'static str,
    #[serde(flatten)]
    figures: Other,
    #[serde(skip_serializing_if = "Option::is_none")]
    paid_extras: Option<PaidExtras>,
}

#[derive(Clone, Debug, Serialize)]
struct Unmanaged {
    harness: String,
    #[serde(flatten)]
    figures: Other,
}

#[derive(Clone, Debug, Serialize)]
struct DeducedCoverage {
    valued_calls: u64,
    calls: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct Totals {
    pub executions: u64,
    pub running: u64,
    pub unknown: u64,
    cost: Vec<Money>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allowance_credit: Option<Money>,
    unpriced_measurements: u64,
    pending_measurements: u64,
    deduced: Option<Deduced>,
    deduced_coverage: DeducedCoverage,
    covered_by_plan_calls: u64,
    earlier_calls: Vec<Earlier>,
    #[serde(skip_serializing_if = "Option::is_none")]
    unmanaged: Option<Vec<Unmanaged>>,
    unspread_fees: Option<Money>,
    #[serde(skip_serializing_if = "Option::is_none")]
    paid_extras: Option<PaidExtras>,
}

#[derive(Default)]
struct Amount {
    recorded: atoms::Figures,
    numerator: i128,
    unvalued: crate::valuation::Unvalued,
    base_tokens: i64,
    pending: BTreeSet<Option<i64>>,
    valued_calls: u64,
    weights: Weights,
    credits: Credits,
}

/// How the free part of a key's calls is rounded to whole nanos.
#[derive(Clone, Copy)]
enum Rounding {
    /// Once for each key and local date, as `spend.report` rounds, so that Runs and
    /// Explore show the same totals.
    ByDay,
    /// Once over the whole figure, as for list value. A run's share of a day can be a
    /// fraction of a nano.
    Once,
}

fn add<T>(left: &mut T, right: T) -> Result<(), ReportError>
where
    T: Copy + num_traits::CheckedAdd,
{
    *left = left.checked_add(&right).ok_or(ReportError::Arithmetic)?;
    Ok(())
}

impl Amount {
    fn call(&mut self, call: &Call) -> Result<(), ReportError> {
        if let Some(fault) = call.credit_fault {
            return Err(fault.into());
        }
        self.recorded.merge(&call.recorded)?;
        if let Some(value) = &call.value {
            add(&mut self.numerator, value.numerator)?;
            add(&mut self.base_tokens, value.base_rate_tier_untested_tokens)?;
            self.unvalued(&value.unvalued)?;
            if value.unvalued.measurements == 0 {
                add(&mut self.valued_calls, 1)?;
            }
        } else {
            self.pending
                .insert(call.at.map(|at| at.div_euclid(HOUR_MS)));
        }
        if let Some(at) = call.at.filter(|_| call.plan.record.is_some()) {
            let day_start_ms = at
                .div_euclid(DAY_MS)
                .checked_mul(DAY_MS)
                .ok_or(ReportError::Arithmetic)?;
            self.weights.checked_add(
                DayMember {
                    day_start_ms,
                    member: call.plan.clone(),
                },
                call.value.as_ref().map_or(0, |value| value.numerator),
            )?;
        }
        Ok(())
    }

    fn cached(&mut self, hour: i64, current: bool, cell: &Cell) -> Result<(), ReportError> {
        self.recorded.merge(&cell.recorded)?;
        if current {
            add(&mut self.numerator, cell.numerator)?;
            add(&mut self.base_tokens, cell.base_tokens)?;
            self.unvalued(&cell.unvalued)?;
            add(&mut self.valued_calls, cell.valued_calls)?;
        }
        if !current || cell.pending {
            self.pending.insert(Some(hour));
        }
        self.cached_weights(hour, current, &cell.weights)
    }

    fn cached_day(
        &mut self,
        day: i64,
        mut cell: Cell,
        pending_hours: u32,
    ) -> Result<(), ReportError> {
        let first = day.checked_mul(24).ok_or(ReportError::Arithmetic)?;
        cell.pending = false;
        self.cached(first, true, &cell)?;
        for offset in 0..24 {
            if pending_hours & (1 << offset) != 0 {
                self.pending.insert(Some(first + offset));
            }
        }
        Ok(())
    }

    fn cached_weights(
        &mut self,
        hour: i64,
        current: bool,
        weights: &[(crate::report::hourly::valuation::PlanMember, i128)],
    ) -> Result<(), ReportError> {
        let day_start_ms = hour
            .div_euclid(24)
            .checked_mul(DAY_MS)
            .ok_or(ReportError::Arithmetic)?;
        for (member, weight) in weights {
            let weight = if current { *weight } else { 0 };
            self.weights.checked_add(
                DayMember {
                    day_start_ms,
                    member: member.clone(),
                },
                weight,
            )?;
        }
        Ok(())
    }

    fn unvalued(&mut self, value: &crate::valuation::Unvalued) -> Result<(), ReportError> {
        add(&mut self.unvalued.measurements, value.measurements)?;
        add(&mut self.unvalued.tokens, value.tokens)?;
        for (&reason, &count) in &value.by_reason {
            add(self.unvalued.by_reason.entry(reason).or_default(), count)?;
        }
        Ok(())
    }

    fn merge(&mut self, other: &Self) -> Result<(), ReportError> {
        self.recorded.merge(&other.recorded)?;
        add(&mut self.numerator, other.numerator)?;
        add(&mut self.base_tokens, other.base_tokens)?;
        self.unvalued(&other.unvalued)?;
        self.pending.extend(&other.pending);
        add(&mut self.valued_calls, other.valued_calls)?;
        for (member, &weight) in &other.weights.0 {
            self.weights.checked_add(member.clone(), weight)?;
        }
        self.credits.merge(&other.credits)
    }

    /// Recorded cost less what monthly allowances pay for, and that free part.
    fn cost(&self, rounding: Rounding) -> Result<(BTreeMap<String, i128>, i64), ReportError> {
        let mut cost = self.recorded.cost.clone();
        let credit = match rounding {
            Rounding::ByDay => Fraction::new(self.credits.by_day()?, 1)?,
            Rounding::Once => self.credits.exact()?,
        };
        if credit == Fraction::default() {
            return Ok((cost, 0));
        }
        let usd = cost.get_mut("USD").ok_or(ReportError::Integrity(
            "allowance credit without a recorded cost",
        ))?;
        let recorded = i64::try_from(*usd).map_err(|_| ReportError::Arithmetic)?;
        let billed = Fraction::new(*usd, 1)?
            .checked_add(&credit.checked_mul(&Fraction::new(-1, 1)?)?)?
            .round()?;
        *usd = billed.into();
        Ok((
            cost,
            recorded
                .checked_sub(billed)
                .ok_or(ReportError::Arithmetic)?,
        ))
    }

    fn exact_list_value(&self) -> ExactListValue {
        ExactListValue {
            currency: fleet_runs::ListCurrency::Usd,
            numerator: self.numerator,
            unvalued: self.unvalued.clone(),
            not_yet_valued_hours: self.pending.len(),
            base_rate_tier_untested_tokens: self.base_tokens,
        }
    }

    fn share_usage(
        &self,
        rounding: Rounding,
    ) -> Result<fleet_runs::Usage<ExactListValue>, ReportError> {
        Ok(fleet_runs::Usage {
            calls: self.recorded.calls,
            tokens: self.recorded.tokens()?.into(),
            cost: money(&self.cost(rounding)?.0)?,
            list_value: self.exact_list_value(),
        })
    }

    fn share_row_figures(&self) -> Result<fleet_runs::Figures<ExactListValue>, ReportError> {
        Ok(fleet_runs::Figures {
            usage: self.share_usage(Rounding::Once)?,
            covered_by_plan_calls: self.recorded.covered_by_plan_calls,
            paid_extras: self.paid_extras()?,
        })
    }

    fn paid_extras(&self) -> Result<Option<PaidExtras>, ReportError> {
        self.recorded
            .paid_extras
            .as_deref()
            .copied()
            .map_or(Ok(None), PaidExtrasSum::finish)
    }

    fn render(&self, allocation: &Allocation, rounding: Rounding) -> Result<Figures, ReportError> {
        let recorded = &self.recorded;
        let (cost, _) = self.cost(rounding)?;
        let (deduced, fee_share) = self.deduced(&cost, allocation, &Fraction::default())?;
        Ok(Figures {
            calls: recorded.calls,
            tokens: recorded.tokens()?,
            cost: money(&cost)?,
            list_value: self.exact_list_value().render()?,
            deduced,
            fee_share: (fee_share != 0).then(|| usd(fee_share)),
            covered_by_plan_calls: recorded.covered_by_plan_calls,
            paid_extras: self.paid_extras()?,
        })
    }

    fn deduced(
        &self,
        cost: &BTreeMap<String, i128>,
        allocation: &Allocation,
        unspread: &Fraction,
    ) -> Result<(Option<Deduced>, i64), ReportError> {
        let (mut share, pending) = allocation.row(&self.weights)?;
        let fee_share = share.fee.round()?;
        share.fee = share.fee.checked_add(unspread)?;
        let usd_cost = cost.get("USD").copied();
        let deduced = if usd_cost.is_some() || share.fee != Fraction::default() {
            share.deduced(
                "USD",
                i64::try_from(usd_cost.unwrap_or_default()).map_err(|_| ReportError::Arithmetic)?,
                pending.len(),
            )?
        } else {
            None
        };
        Ok((deduced, fee_share))
    }
}

#[derive(Default)]
pub(super) struct Set {
    total: Amount,
    models: BTreeMap<(Option<String>, Option<String>), Amount>,
}

impl Set {
    fn call(&mut self, call: &Call) -> Result<(), ReportError> {
        self.total.call(call)?;
        self.models
            .entry(call.model.clone())
            .or_default()
            .call(call)
    }

    fn cached(
        &mut self,
        hour: i64,
        current: bool,
        model: (Option<String>, Option<String>),
        cell: &Cell,
    ) -> Result<(), ReportError> {
        self.total.cached(hour, current, cell)?;
        self.models
            .entry(model)
            .or_default()
            .cached(hour, current, cell)
    }

    fn credit(&mut self, call: &FreeCall) -> Result<(), ReportError> {
        call.credit(&mut self.total.credits)?;
        let model = self
            .models
            .get_mut(&call.model)
            .ok_or(ReportError::Integrity(
                "allowance credit without a run's model",
            ))?;
        call.credit(&mut model.credits)
    }
}

enum Owner {
    Execution,
    Earlier(&'static str),
    Unmanaged(String),
}

/// Which figures each call belongs to. `calls` is a condition on `c`, a call and its
/// atom, with its bindings. Calls that the request leaves out are absent.
fn owners(
    conn: &Connection,
    (calls, bindings): (&str, Vec<Value>),
    query: &Query,
    request: &RangeRequest<'_>,
) -> Result<BTreeMap<i64, Owner>, ReportError> {
    let mut stmt = conn.prepare_cached(&format!(
        "WITH matched AS ({}) SELECT c.event_key,c.atom,m.execution_id,e.runner,e.producer
        FROM execution_call_atom c CROSS JOIN usage_event e USING(event_key)
        LEFT JOIN execution_local_id k ON (k.kind,k.name)=(substr(c.atom,1,instr(c.atom,':')-1),
                                                          substr(c.atom,instr(c.atom,':')+1))
        LEFT JOIN execution_atom a ON a.atom_id=k.local_id
        LEFT JOIN matched m ON m.execution_id=a.execution_id
        WHERE {calls}",
        query.matched()
    ))?;
    let bindings = query.params.iter().cloned().chain(bindings);
    let mut rows = stmt.query(rusqlite::params_from_iter(bindings))?;
    let mut result = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let event_key = row.get(0)?;
        let atom: Option<String> = row.get(1)?;
        let owner = if atom.is_some() {
            if row.get::<_, Option<i64>>(2)?.is_none() {
                continue;
            }
            Owner::Execution
        } else {
            if request.filters.executions_only() {
                continue;
            }
            let runner: Option<String> = row.get(3)?;
            match Ungrouped::classify(runner.as_deref(), row.get(4)?) {
                Ungrouped::Earlier(reason) => Owner::Earlier(reason),
                Ungrouped::Unmanaged(harness) if request.include_unmanaged => {
                    Owner::Unmanaged(harness)
                }
                Ungrouped::Unmanaged(_) => continue,
            }
        };
        result.insert(event_key, owner);
    }
    Ok(result)
}

fn groups(keys: impl Iterator<Item = i64>) -> impl Iterator<Item = String> {
    let mut keys = keys.peekable();
    std::iter::from_fn(move || {
        keys.peek()?;
        // Integer event keys are from the ledger, not the request. Keeping each
        // reduction bounded also bounds its measurements and timeline lookups.
        let list = keys
            .by_ref()
            .take(5_000)
            .map(|key| key.to_string())
            .collect::<Vec<_>>()
            .join(",");
        Some(format!("event_key IN ({list})"))
    })
}

#[derive(Default)]
pub(super) struct Range {
    executions: Amount,
    earlier: BTreeMap<&'static str, Amount>,
    unmanaged: BTreeMap<String, Amount>,
}

struct AggregateQuery {
    cte: String,
    from: String,
    params: Vec<Value>,
    daily: bool,
}

fn summed_inline_weight(row: &rusqlite::Row<'_>, at: usize) -> Result<i128, ReportError> {
    let limb = |column| row.get::<_, i64>(column).map(i128::from);
    let mut lower = limb(at + 1)? << 64;
    add(&mut lower, limb(at + 2)? << 32)?;
    add(&mut lower, limb(at + 3)?)?;
    let upper = i32::try_from(limb(at)? + (lower >> 96)).map_err(|_| ReportError::Arithmetic)?;
    Ok((i128::from(upper) << 96) | (lower & ((1_i128 << 96) - 1)))
}

impl Range {
    pub(super) fn read(
        conn: &Connection,
        valuer: &mut Valuer<'_>,
        request: &RangeRequest<'_>,
        query: &Query,
        billed: &mut Billed,
    ) -> Result<Self, ReportError> {
        let hours = valuer.ready_hours(request.from_ms, request.to_ms)?;
        let mut result = Self::default();
        let days = if crate::execution::has_pending(conn)? {
            BTreeSet::new()
        } else {
            valuer.ready_days(request.from_ms, request.to_ms, &hours)?
        };
        let hourly = hours
            .iter()
            .copied()
            .filter(|hour| !days.contains(&hour.div_euclid(24)))
            .collect();
        super::measure("range_days", || {
            result.cached_days(conn, valuer, request, query, &days)
        })?;
        let hourly = if request.filters.is_empty() && !crate::execution::has_pending(conn)? {
            super::measure("range_global_hours", || {
                result.cached_global_hours(conn, valuer, request, hourly)
            })?
        } else {
            hourly
        };
        super::measure("range_cache", || {
            result.cached(conn, valuer, request, query, &hourly)
        })?;
        let mut at = request.from_ms;
        for hour in hours.into_iter().map(Some).chain([None]) {
            let end = hour.map_or(request.to_ms, |hour| hour * HOUR_MS);
            while at < end {
                let until = at.saturating_add(DAY_MS).min(end);
                result.exact(conn, valuer, request, query, at, until)?;
                at = until;
            }
            at = end.saturating_add(HOUR_MS);
        }
        super::measure("range_credits", || {
            result.credit(conn, valuer, request, query, billed)
        })?;
        Ok(result)
    }

    /// Assign the calls that an allowance pays for to the figures that count them,
    /// whether those came from stored cells or from the calls themselves.
    fn credit(
        &mut self,
        conn: &Connection,
        valuer: &mut Valuer<'_>,
        request: &RangeRequest<'_>,
        query: &Query,
        billed: &mut Billed,
    ) -> Result<(), ReportError> {
        let Some((from, to)) = billed.range(conn, request.from_ms, request.to_ms)? else {
            return Ok(());
        };
        let mut stored = BTreeSet::new();
        let mut gaps = Vec::new();
        let mut at = from;
        for &hour in valuer
            .paid_hours()
            .range(from.div_euclid(HOUR_MS)..to.div_euclid(HOUR_MS))
        {
            let start = hour * HOUR_MS;
            let end = start + HOUR_MS;
            if start < from || !billed.projection().one_local_day(start, end)? {
                continue;
            }
            if at < start {
                gaps.push((at, start));
            }
            stored.insert(hour);
            at = end;
        }
        if at < to {
            gaps.push((at, to));
        }
        self.cached_credit(conn, request, query, billed, &stored)?;
        let free = billed.in_gaps(conn, &gaps, (from, to))?;
        let keys: Vec<_> = free.keys().copied().collect();
        for keys in keys.chunks(5_000) {
            let selected = (
                "c.event_key IN (SELECT value FROM json_each(?))",
                vec![Value::Text(json_text(&keys)?)],
            );
            let mut owners = owners(conn, selected, query, request)?;
            if !request.filters.is_empty() {
                Self::retain_attributed(valuer, request, &mut owners)?;
            }
            for (key, owner) in owners {
                let call = match &free[&key] {
                    PricedCall::Discount(call) => call,
                    PricedCall::Conflict(index) => {
                        billed.hit(*index);
                        continue;
                    }
                };
                let amount = match owner {
                    Owner::Execution => &mut self.executions,
                    Owner::Earlier(reason) => self.earlier.entry(reason).or_default(),
                    Owner::Unmanaged(harness) => self.unmanaged.entry(harness).or_default(),
                };
                call.credit(&mut amount.credits)?;
            }
        }
        Ok(())
    }

    fn cached_credit(
        &mut self,
        conn: &Connection,
        request: &RangeRequest<'_>,
        query: &Query,
        billed: &mut Billed,
        hours: &BTreeSet<i64>,
    ) -> Result<(), ReportError> {
        let (Some(&first), Some(&last)) = (hours.first(), hours.last()) else {
            return Ok(());
        };
        let keys = billed
            .projection()
            .interval_keys(first * HOUR_MS, (last + 1) * HOUR_MS)?;
        if keys.is_empty() {
            return Ok(());
        }
        let bindings = query.params.iter().cloned().chain([
            json_text(&keys)?.into(),
            first.into(),
            last.into(),
            json_text(hours)?.into(),
            (!request.filters.executions_only()).into(),
        ]);
        let mut stmt = conn.prepare_cached(&format!(
            "WITH matched AS ({}) SELECT c.hour_number,p.value,c.nanos,c.owner_id,k.kind,k.name,t.value
              FROM summary_value p CROSS JOIN valuation_run_paid_cell c INDEXED BY valuation_run_paid_payer
                ON c.payer=p.value_id
              LEFT JOIN execution_atom a ON a.atom_id=c.owner_id
              LEFT JOIN matched m ON m.execution_id=a.execution_id
              LEFT JOIN execution_local_id k ON k.local_id=c.owner_id AND c.owner_id<0
              LEFT JOIN summary_value t ON t.value_id=c.attribution AND c.owner_id<0
              WHERE p.value IN (SELECT value FROM json_each(?))
                AND c.hour_number BETWEEN ? AND ? AND +c.hour_number IN (SELECT value FROM json_each(?))
                AND (m.execution_id IS NOT NULL OR (? AND k.kind='earlier'))",
            query.matched(),
        ))?;
        let mut rows = stmt.query(rusqlite::params_from_iter(bindings))?;
        while let Some(row) = rows.next()? {
            let hour: i64 = row.get(0)?;
            let key: String = row.get(1)?;
            if row.get::<_, i64>(3)? < 0 && !request.filters.is_empty() {
                let tuple = decode(&row.get::<_, String>(6)?)?;
                if !request.filters.ungrouped(&tuple) {
                    continue;
                }
            }
            let Some(day) = billed.projection().day(hour * HOUR_MS)? else {
                continue;
            };
            match day.lookup(&key) {
                Some(crate::report::allowances::Adjustment::Conflict(index)) => billed.hit(index),
                Some(crate::report::allowances::Adjustment::Discount(fraction)) => {
                    let nanos = runs_storage::paid_nanos(row, 2)?;
                    let amount = if row.get::<_, i64>(3)? > 0 {
                        &mut self.executions
                    } else {
                        self.other_group(&row.get::<_, String>(4)?, row.get(5)?)?
                    };
                    amount.credits.observe(day.date, &key, fraction, nanos)?;
                }
                None => {}
            }
        }
        Ok(())
    }

    /// Drop the ungrouped calls that the filters exclude by their own attribution.
    fn retain_attributed(
        valuer: &mut Valuer<'_>,
        request: &RangeRequest<'_>,
        owners: &mut BTreeMap<i64, Owner>,
    ) -> Result<(), ReportError> {
        let ungrouped: Vec<_> = owners
            .iter()
            .filter(|(_, owner)| !matches!(owner, Owner::Execution))
            .map(|(&key, _)| key)
            .collect();
        for filter in groups(ungrouped.into_iter()) {
            valuer.calls(
                &filter,
                false,
                |_| true,
                |call| {
                    if call
                        .attribution
                        .as_ref()
                        .is_none_or(|a| !request.filters.ungrouped(a))
                    {
                        owners.remove(&call.key);
                    }
                    Ok(())
                },
            )?;
        }
        Ok(())
    }

    fn cached_global_hours(
        &mut self,
        conn: &Connection,
        valuer: &Valuer<'_>,
        request: &RangeRequest<'_>,
        mut hours: BTreeSet<i64>,
    ) -> Result<BTreeSet<i64>, ReportError> {
        if hours.is_empty() {
            return Ok(hours);
        }
        let mut stmt = conn.prepare_cached(
            "SELECT value FROM json_each(?1) h WHERE NOT EXISTS (
            SELECT 1 FROM valuation_run_day_dirty d WHERE d.day=h.value/24-(h.value%24<0))",
        )?;
        let eligible: BTreeSet<i64> = stmt
            .query_map([json_text(&hours)?], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let mut stmt = conn.prepare_cached(&format!("SELECT c.hour_number,k.kind,k.name,{},{}
            FROM valuation_run_hour_global c CROSS JOIN execution_local_id k ON k.local_id=c.owner_id
            WHERE c.hour_number IN (SELECT value FROM json_each(?1)) AND (?2 OR k.kind<>'sum-unmanaged')",
            runs_storage::RECORDED, runs_storage::VALUED))?;
        let mut rows = stmt.query(params![json_text(&eligible)?, request.include_unmanaged])?;
        while let Some(row) = rows.next()? {
            let hour = row.get(0)?;
            let kind: String = row.get(1)?;
            let (cell, _) = runs_storage::read_cell(conn, row, 3, kind != "sum-unmanaged")?;
            let amount = if kind == "sum-execution" {
                &mut self.executions
            } else {
                self.other_group(kind.trim_start_matches("sum-"), row.get(2)?)?
            };
            amount.cached(hour, valuer.values_current(hour), &cell)?;
        }
        hours.retain(|hour| !eligible.contains(hour));
        Ok(hours)
    }

    fn cached_days(
        &mut self,
        conn: &Connection,
        valuer: &Valuer<'_>,
        request: &RangeRequest<'_>,
        query: &Query,
        days: &BTreeSet<i64>,
    ) -> Result<(), ReportError> {
        let (Some(first), Some(last)) = (days.first(), days.last()) else {
            return Ok(());
        };
        let serialized = Value::Text(json_text(days)?);
        let (cte, from, mut params) = if request.filters.is_empty() {
            (
                String::new(),
                "FROM valuation_run_day c WHERE (c.owner_id,c.attribution)=(0,0)",
                Vec::new(),
            )
        } else {
            // Stored days are only read when no run waits in the queue of
            // `execution::has_pending`, so the activity bounds of an execution
            // cover all of its calls.
            let mut params = query.params.clone();
            params.extend([
                first.saturating_mul(DAY_MS).into(),
                last.saturating_add(1).saturating_mul(DAY_MS).into(),
            ]);
            (
                format!("WITH matched AS ({}) ", query.matched_activity()),
                "FROM matched m CROSS JOIN valuation_run_day c
                  ON (c.owner_id,c.attribution)=(m.execution_id,0) WHERE true",
                params,
            )
        };
        let from = format!(
            "{from} AND c.day BETWEEN ? AND ? AND +c.day IN (SELECT value FROM json_each(?))"
        );
        params.extend([(*first).into(), (*last).into(), serialized.clone()]);
        self.aggregate_executions(
            conn,
            valuer,
            AggregateQuery {
                cte,
                from,
                params,
                daily: true,
            },
        )?;
        if !request.filters.executions_only() {
            let filtered = !request.filters.is_empty();
            let table_filter = if filtered {
                "k.kind IN ('earlier','unmanaged') AND (?2 OR k.kind='earlier')"
            } else {
                "k.kind IN ('sum-earlier','sum-unmanaged') AND (?2 OR k.kind='sum-earlier')"
            };
            let mut stmt = conn.prepare_cached(&format!("SELECT c.day,k.kind,k.name,t.value,{},{}
                FROM valuation_run_day c CROSS JOIN execution_local_id k ON k.local_id=c.owner_id
                CROSS JOIN summary_value t ON t.value_id=c.attribution
                WHERE c.day IN (SELECT value FROM json_each(?1)) AND c.owner_id<0 AND {table_filter}",
                runs_storage::RECORDED, runs_storage::VALUED))?;
            let mut rows = stmt.query(params![serialized, request.include_unmanaged])?;
            while let Some(row) = rows.next()? {
                if filtered
                    && !request
                        .filters
                        .ungrouped(&decode(&row.get::<_, String>(3)?)?)
                {
                    continue;
                }
                let kind: String = row.get(1)?;
                let amount = self.other_group(kind.trim_start_matches("sum-"), row.get(2)?)?;
                let (cell, pending) =
                    runs_storage::read_cell(conn, row, 4, !kind.ends_with("unmanaged"))?;
                amount.cached_day(row.get(0)?, cell, pending)?;
            }
        }
        Ok(())
    }

    fn other_group(&mut self, kind: &str, id: String) -> Result<&mut Amount, ReportError> {
        if kind == "unmanaged" {
            Ok(self.unmanaged.entry(id).or_default())
        } else {
            let reason = match id.as_str() {
                "not_a_run" => "not_a_run",
                "recorded_before_run_data" => "recorded_before_run_data",
                _ => return Err(ReportError::Integrity("invalid earlier-call reason")),
            };
            Ok(self.earlier.entry(reason).or_default())
        }
    }

    fn exact(
        &mut self,
        conn: &Connection,
        valuer: &mut Valuer<'_>,
        request: &RangeRequest<'_>,
        query: &Query,
        from: i64,
        to: i64,
    ) -> Result<(), ReportError> {
        let selected = (
            "c.occurred_at_ms>=? AND c.occurred_at_ms<?",
            vec![from.into(), to.into()],
        );
        let owners = super::measure("range_owners", || owners(conn, selected, query, request))?;
        let unattributed = |key| {
            !request.filters.is_empty()
                && matches!(
                    owners.get(&key),
                    Some(Owner::Earlier(_) | Owner::Unmanaged(_))
                )
        };
        for filter in groups(owners.keys().copied()) {
            super::measure("range_valuation", || {
                valuer.calls(&filter, true, unattributed, |call| {
                    match owners
                        .get(&call.key)
                        .ok_or(ReportError::Integrity("unselected runs call"))?
                    {
                        Owner::Execution => self.executions.call(&call),
                        _ if call
                            .attribution
                            .as_ref()
                            .is_some_and(|a| !request.filters.ungrouped(a)) =>
                        {
                            Ok(())
                        }
                        Owner::Earlier(reason) => {
                            self.earlier.entry(*reason).or_default().call(&call)
                        }
                        Owner::Unmanaged(harness) => self
                            .unmanaged
                            .entry(harness.clone())
                            .or_default()
                            .call(&call),
                    }
                })
            })?;
        }
        Ok(())
    }

    fn cached(
        &mut self,
        conn: &Connection,
        valuer: &Valuer<'_>,
        request: &RangeRequest<'_>,
        query: &Query,
        hours: &BTreeSet<i64>,
    ) -> Result<(), ReportError> {
        if hours.is_empty() {
            return Ok(());
        }
        super::measure("range_cache_executions", || {
            if request.filters.is_empty() {
                return self.cached_executions(conn, valuer, request, query, hours);
            }
            let mut days = BTreeMap::<i64, BTreeSet<i64>>::new();
            for hour in hours {
                days.entry(hour.div_euclid(24)).or_default().insert(*hour);
            }
            for hours in days.values() {
                self.cached_executions(conn, valuer, request, query, hours)?;
            }
            Ok(())
        })?;
        if !request.filters.executions_only() {
            super::measure("range_cache_ungrouped", || {
                self.cached_ungrouped(conn, valuer, request, hours)
            })?;
        }
        Ok(())
    }

    fn cached_executions(
        &mut self,
        conn: &Connection,
        valuer: &Valuer<'_>,
        request: &RangeRequest<'_>,
        query: &Query,
        hours: &BTreeSet<i64>,
    ) -> Result<(), ReportError> {
        let hour_binding = Value::Text(json_text(hours)?);
        let filtered = !request.filters.is_empty();
        let pending = crate::execution::has_pending(conn)?;
        let narrow = filtered && !pending;
        let cte = if narrow {
            format!("WITH matched AS ({}) ", query.matched_activity())
        } else if filtered {
            format!("WITH matched AS ({}) ", query.matched())
        } else {
            String::new()
        };
        let table = if !filtered && pending {
            "FROM valuation_run_cell c CROSS JOIN execution_atom a ON a.atom_id=c.owner_id"
        } else {
            // Filtered totals check membership below. Once every dated run
            // atom has been assigned to an execution, unfiltered totals need
            // no owner lookup.
            "FROM valuation_run_cell c"
        };
        let mut from = format!(
            "{table} WHERE c.kind=0 AND c.hour_number BETWEEN ? AND ?
             AND +c.hour_number IN (SELECT value FROM json_each(?)) AND c.owner_id>0"
        );
        if filtered {
            // Build the matching atom set once. Unary + keeps the
            // hour scan from turning into one seek per atom per hour.
            from.push_str(" AND +c.owner_id IN (
                SELECT a.atom_id FROM matched m CROSS JOIN execution_atom a INDEXED BY execution_atom_owner
                   ON a.execution_id=m.execution_id)");
        }
        let first = *hours
            .first()
            .ok_or(ReportError::Integrity("missing first cached hour"))?;
        let last = *hours
            .last()
            .ok_or(ReportError::Integrity("missing last cached hour"))?;
        let mut params = if filtered {
            query.params.clone()
        } else {
            Vec::new()
        };
        if narrow {
            params.extend([
                first.saturating_mul(HOUR_MS).into(),
                last.saturating_add(1).saturating_mul(HOUR_MS).into(),
            ]);
        }
        params.extend([first.into(), last.into(), hour_binding]);
        self.aggregate_executions(
            conn,
            valuer,
            AggregateQuery {
                cte,
                from,
                params,
                daily: false,
            },
        )
    }

    fn aggregate_executions(
        &mut self,
        conn: &Connection,
        valuer: &Valuer<'_>,
        query: AggregateQuery,
    ) -> Result<(), ReportError> {
        let AggregateQuery {
            cte,
            from,
            params,
            daily,
        } = query;
        let bindings = || rusqlite::params_from_iter(&params);
        // An hour contributes at most MAX_PUBLICATION_ROWS cells. Even for a
        // day, SQLite can sum 32-bit limbs without overflowing i64. Group by
        // the inline member so single-plan cells need no separate detail lookup.
        let period = if daily { "c.day" } else { "c.hour_number" };
        let sql = format!(
            "{cte}SELECT {period},sum(c.calls),sum(c.unpriced),
             sum(c.pending),sum(c.covered),sum(c.valued),count(c.usd_nanos),
             sum(c.usd_nanos >> 32),sum(c.usd_nanos & 4294967295),max(c.other_money),
              group_concat(c.extra) FILTER (WHERE c.has_extra_weight),
              group_concat(DISTINCT c.zero_weight_members) FILTER (WHERE c.zero_weight_members IS NOT NULL),
              c.weight_member,sum(c.weight_hi >> 32),sum(c.weight_hi & 4294967295),
               sum((c.weight_lo >> 32) & 4294967295),sum(c.weight_lo & 4294967295),
               group_concat(c.extra) FILTER (WHERE c.extra IS NOT NULL)
              {from} GROUP BY {period},c.weight_member"
        );
        #[cfg(test)]
        if daily {
            super::profile::explain(conn, &sql, &params)?;
        }
        let mut stmt = conn.prepare_cached(&sql)?;
        let mut rows = stmt.query(bindings())?;
        let mut other_money = false;
        let query_stage = if daily {
            "range_days_execution_sql"
        } else {
            "range_cache_execution_sql"
        };
        let weight_stage = if daily {
            "range_days_execution_weights"
        } else {
            "range_cache_execution_weights"
        };
        while let Some(row) = super::measure(query_stage, || rows.next())? {
            let period: i64 = row.get(0)?;
            let hour = if daily {
                period.checked_mul(24).ok_or(ReportError::Arithmetic)?
            } else {
                period
            };
            let current = daily || valuer.values_current(hour);
            add(
                &mut self.executions.recorded.calls,
                read_sql_integer(row, 1)?,
            )?;
            add(
                &mut self.executions.recorded.unpriced_measurements,
                read_sql_integer(row, 2)?,
            )?;
            add(
                &mut self.executions.recorded.pending_measurements,
                read_sql_integer(row, 3)?,
            )?;
            add(
                &mut self.executions.recorded.covered_by_plan_calls,
                read_sql_integer(row, 4)?,
            )?;
            if current {
                add(&mut self.executions.valued_calls, read_sql_integer(row, 5)?)?;
            }
            if row.get::<_, i64>(6)? > 0 {
                let hi = i128::from(row.get::<_, i64>(7)?);
                let lo = i128::from(row.get::<_, i64>(8)?);
                add(
                    self.executions
                        .recorded
                        .cost
                        .entry("USD".into())
                        .or_default(),
                    (hi << 32) + lo,
                )?;
            }
            other_money |= row.get::<_, i64>(9)? > 0;
            // Only selected sparse groups need an indexed lookup. The covering
            // scan already has their IDs, independent of money and fee weights.
            if let Some(ids) = row.get::<_, Option<String>>(17)? {
                runs_storage::aggregate_credit(conn, &ids, &mut self.executions.recorded)?;
            }
            super::measure(weight_stage, || {
                if let Some(id) = row.get::<_, Option<i64>>(12)? {
                    let weight = if current {
                        summed_inline_weight(row, 13)?
                    } else {
                        0
                    };
                    self.executions.cached_weights(
                        hour,
                        current,
                        &[(runs_storage::read_weight_member(conn, id)?, weight)],
                    )?;
                }
                if let Some(ids) = row.get::<_, Option<String>>(10)? {
                    let mut stmt = conn.prepare_cached(&format!(
                        "SELECT {}
                        FROM json_each(?1) i CROSS JOIN runs_extra_weight w ON w.extra=i.value {}",
                        runs_storage::WEIGHT_COLUMNS,
                        runs_storage::WEIGHT_VALUES
                    ))?;
                    let mut weights = stmt.query([format!("[{ids}]")])?;
                    while let Some(row) = weights.next()? {
                        self.executions.cached_weights(
                            hour,
                            current,
                            &[runs_storage::read_weight(row)?],
                        )?;
                    }
                }
                if let Some(ids) = row.get::<_, Option<String>>(11)? {
                    for id in decode::<Vec<i64>>(&format!("[{ids}]"))? {
                        self.executions.cached_weights(
                            hour,
                            current,
                            &runs_storage::read_zero_weights(conn, id)?,
                        )?;
                    }
                }
                Ok::<_, ReportError>(())
            })?;
        }
        if other_money {
            let mut stmt = conn.prepare_cached(&format!(
                "{cte}SELECT x.currency,x.hi,x.lo
                FROM (SELECT c.extra {from} AND c.other_money) m
                CROSS JOIN runs_extra_money x ON x.extra=m.extra"
            ))?;
            let mut rows = stmt.query(bindings())?;
            while let Some(row) = rows.next()? {
                let (currency, amount) = runs_storage::read_money(row, 0)?;
                add(
                    self.executions.recorded.cost.entry(currency).or_default(),
                    amount,
                )?;
            }
        }
        Ok(())
    }

    fn cached_ungrouped(
        &mut self,
        conn: &Connection,
        valuer: &Valuer<'_>,
        request: &RangeRequest<'_>,
        hours: &BTreeSet<i64>,
    ) -> Result<(), ReportError> {
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT c.hour_number,k.kind,k.name,t.value,{},{}
                FROM valuation_run_cell c CROSS JOIN execution_local_id k ON k.local_id=c.owner_id
                CROSS JOIN summary_value t ON t.value_id=c.attribution
                WHERE c.kind=0 AND c.hour_number IN (SELECT value FROM json_each(?1))
                AND c.owner_id<0 AND (?2 OR k.kind='earlier')",
            runs_storage::RECORDED,
            runs_storage::VALUED
        ))?;
        let mut rows = stmt.query(params![json_text(hours)?, request.include_unmanaged])?;
        while let Some(row) = super::measure("range_cache_ungrouped_sql", || rows.next())? {
            if !request.filters.is_empty() {
                let tuple: crate::attribution::Attribution = decode(&row.get::<_, String>(3)?)?;
                if !request.filters.ungrouped(&tuple) {
                    continue;
                }
            }
            let kind: String = row.get(1)?;
            let amount = self.other_group(&kind, row.get(2)?)?;
            let hour = row.get(0)?;
            let (cell, _) = runs_storage::read_cell(conn, row, 4, kind != "unmanaged")?;
            amount.cached(hour, valuer.values_current(hour), &cell)?;
        }
        Ok(())
    }

    pub(super) fn totals(
        &self,
        request: &RangeRequest<'_>,
        count: Count,
        allocation: &Allocation,
    ) -> Result<Totals, ReportError> {
        let total = self.combined()?;
        let (cost, credit) = total.cost(Rounding::ByDay)?;
        let render = |amount: &Amount| amount.render(allocation, Rounding::ByDay).map(Other::from);
        let earlier_calls = self
            .earlier
            .iter()
            .map(|(reason, amount)| {
                Ok(Earlier {
                    reason,
                    figures: render(amount)?,
                    paid_extras: amount.paid_extras()?,
                })
            })
            .collect::<Result<_, ReportError>>()?;
        let unmanaged = request
            .include_unmanaged
            .then(|| {
                self.unmanaged
                    .iter()
                    .map(|(harness, amount)| {
                        Ok(Unmanaged {
                            harness: harness.clone(),
                            figures: render(amount)?,
                        })
                    })
                    .collect::<Result<_, ReportError>>()
            })
            .transpose()?;
        let unspread = if request.filters.is_empty() {
            allocation.unspread_exact(|_| true)?
        } else {
            Fraction::default()
        };
        let (deduced, _) = total.deduced(&cost, allocation, &Fraction::default())?;
        let unspread = unspread.round()?;
        Ok(Totals {
            executions: count.executions,
            running: count.running,
            unknown: count.unknown,
            cost: money(&cost)?,
            allowance_credit: (credit != 0).then(|| usd(credit)),
            unpriced_measurements: total.recorded.unpriced_measurements,
            pending_measurements: total.recorded.pending_measurements,
            deduced,
            deduced_coverage: DeducedCoverage {
                valued_calls: total.valued_calls,
                calls: total.recorded.calls,
            },
            covered_by_plan_calls: total.recorded.covered_by_plan_calls,
            earlier_calls,
            unmanaged,
            unspread_fees: (unspread != 0).then(|| usd(unspread)),
            paid_extras: total.paid_extras()?,
        })
    }

    pub(super) fn share_totals(
        &self,
        request: &RangeRequest<'_>,
        count: Count,
    ) -> Result<ShareTotals, ReportError> {
        let total = self.combined()?;
        let (cost, credit) = total.cost(Rounding::ByDay)?;
        Ok(ShareTotals {
            executions: count.executions,
            running: count.running,
            unknown: count.unknown,
            cost: money(&cost)?,
            allowance_credit: (credit != 0).then(|| usd(credit)),
            unpriced_measurements: total.recorded.unpriced_measurements,
            pending_measurements: total.recorded.pending_measurements,
            covered_by_plan_calls: total.recorded.covered_by_plan_calls,
            earlier_calls: self
                .earlier
                .iter()
                .map(|(reason, amount)| {
                    Ok(fleet_runs::Earlier {
                        reason: (*reason).into(),
                        figures: amount.share_usage(Rounding::ByDay)?,
                        paid_extras: amount.paid_extras()?,
                    })
                })
                .collect::<Result<_, ReportError>>()?,
            unmanaged: request
                .include_unmanaged
                .then(|| {
                    self.unmanaged
                        .iter()
                        .map(|(harness, amount)| {
                            Ok(fleet_runs::Unmanaged {
                                harness: harness.clone(),
                                figures: amount.share_usage(Rounding::ByDay)?,
                            })
                        })
                        .collect::<Result<_, ReportError>>()
                })
                .transpose()?,
            paid_extras: total.paid_extras()?,
        })
    }

    fn combined(&self) -> Result<Amount, ReportError> {
        let mut total = Amount::default();
        total.merge(&self.executions)?;
        for amount in self.earlier.values().chain(self.unmanaged.values()) {
            total.merge(amount)?;
        }
        Ok(total)
    }
}

pub(super) struct RowAmounts<F> {
    pub range: Option<F>,
    pub whole: F,
    pub models: Vec<Model<F>>,
    pub no_calls: Option<bool>,
    pub whole_pricing: WholePricing,
}

pub(super) fn row(
    conn: &Connection,
    valuer: &mut Valuer<'_>,
    id: &Identity,
    range: Option<((i64, i64), &Allocation)>,
    billed: &mut Billed,
    keys: Option<&atoms::CallTimes>,
) -> Result<RowAmounts<Figures>, ReportError> {
    let values = row_values(
        conn,
        valuer,
        id,
        range.map(|(bounds, _)| bounds),
        billed,
        keys,
    )?;
    let owned_allocation;
    let whole_allocation = match range {
        Some((bounds, allocation))
            if values
                .span
                .is_none_or(|(first, last)| bounds.0 <= first && last < bounds.1) =>
        {
            allocation
        }
        _ => {
            let (first, last) = values
                .span
                .map_or((0, 0), |(first, last)| (first, last.saturating_add(1)));
            owned_allocation = valuer.allocation(first, last)?;
            &owned_allocation
        }
    };
    values.render(
        range.map(|(_, allocation)| allocation),
        whole_allocation,
        |amount, allocation| amount.render(allocation, Rounding::Once),
    )
}

pub(super) fn share_row(
    conn: &Connection,
    valuer: &mut Valuer<'_>,
    id: &Identity,
    bounds: Option<(i64, i64)>,
    billed: &mut Billed,
    keys: Option<&atoms::CallTimes>,
) -> Result<RowAmounts<fleet_runs::Figures<ExactListValue>>, ReportError> {
    row_values(conn, valuer, id, bounds, billed, keys)?.render(
        bounds.map(|_| ()),
        (),
        |amount, ()| amount.share_row_figures(),
    )
}

pub(super) fn observed_measurements(
    conn: &Connection,
    keys: &atoms::CallTimes,
) -> Result<u64, ReportError> {
    if keys.is_empty() {
        return Ok(0);
    }
    // Recorded figures expect observed measurements never to carry a charge.
    // Check that assumption without reading charge records for billed measurements.
    let (observed, charged): (u64, u64) = conn
        .prepare_cached(
            "SELECT count(*), count(*) FILTER (WHERE EXISTS (
           SELECT 1 FROM priced_charge h INDEXED BY priced_charge_generation_identity
           WHERE (h.event_key,h.role,h.unit)=(m.event_key,m.role,m.unit)))
         FROM json_each(?1) k CROSS JOIN measurement m ON m.event_key=k.value
         WHERE m.kind='observed'",
        )?
        .query_row([json_text(&keys.keys().collect::<Vec<_>>())?], |row| {
            Ok((read_sql_integer(row, 0)?, read_sql_integer(row, 1)?))
        })?;
    if charged != 0 {
        return Err(ReportError::Integrity(
            "observed Runs measurement has a charge",
        ));
    }
    Ok(observed)
}

struct RowValues {
    span: Option<(i64, i64)>,
    whole: Set,
    ranged: Set,
}

fn row_values(
    conn: &Connection,
    valuer: &mut Valuer<'_>,
    id: &Identity,
    bounds: Option<(i64, i64)>,
    billed: &mut Billed,
    keys: Option<&atoms::CallTimes>,
) -> Result<RowValues, ReportError> {
    let owned_keys;
    let keys = if let Some(keys) = keys {
        keys
    } else {
        owned_keys = atoms::call_times(conn, id)?;
        &owned_keys
    };
    let free = billed.of_run(conn, keys)?;
    let span = keys.values().flatten().copied().fold(None, |span, at| {
        Some(span.map_or((at, at), |(first, last): (i64, i64)| {
            (first.min(at), last.max(at))
        }))
    });
    let mut ranged = Set::default();
    let mut whole = Set::default();
    let mut whole_ready = BTreeSet::new();
    let mut range_ready = BTreeSet::new();
    if let Some((first, last)) = span {
        let from = first.div_euclid(HOUR_MS).saturating_mul(HOUR_MS);
        let to = last
            .div_euclid(HOUR_MS)
            .saturating_add(1)
            .saturating_mul(HOUR_MS);
        whole_ready = valuer.ready_hours(from, to)?;
        if let Some(bounds) = bounds {
            range_ready.extend(whole_ready.iter().copied().filter(|hour| {
                hour.saturating_mul(HOUR_MS) >= bounds.0
                    && hour.saturating_add(1).saturating_mul(HOUR_MS) <= bounds.1
            }));
        }
        let (kind, id) = id.storage_parts();
        let mut stmt = conn.prepare_cached(&format!("SELECT c.hour_number,p.value,m.value,{},{}
            FROM execution_local_id k CROSS JOIN execution_atom a ON a.execution_id=k.local_id
            CROSS JOIN valuation_run_cell c INDEXED BY valuation_run_cell_owner
              ON c.owner_id=a.atom_id
            CROSS JOIN summary_value p ON p.value_id=c.provider
            CROSS JOIN summary_value m ON m.value_id=c.model
            WHERE (k.kind,k.name)=(?1,?2) AND c.owner_id>0 AND c.kind=0 AND c.hour_number IN (SELECT value FROM json_each(?3))",
            runs_storage::RECORDED, runs_storage::VALUED))?;
        let mut rows = stmt.query(params![kind, id, json_text(&whole_ready)?])?;
        while let Some(row) = rows.next()? {
            let hour = row.get(0)?;
            let model = (row.get(1)?, row.get(2)?);
            let (cell, _) = runs_storage::read_cell(conn, row, 3, true)?;
            if range_ready.contains(&hour) {
                ranged.cached(hour, valuer.values_current(hour), model.clone(), &cell)?;
            }
            whole.cached(hour, valuer.values_current(hour), model, &cell)?;
        }
    }
    let exact_whole =
        |at: Option<i64>| at.is_none_or(|at| !whole_ready.contains(&at.div_euclid(HOUR_MS)));
    let exact_range = |at: Option<i64>| {
        bounds.is_some_and(|bounds| {
            at.is_some_and(|at| {
                (bounds.0..bounds.1).contains(&at) && !range_ready.contains(&at.div_euclid(HOUR_MS))
            })
        })
    };
    let exact = keys
        .iter()
        .filter_map(|(&key, &at)| (exact_whole(at) || exact_range(at)).then_some(key));
    for filter in groups(exact) {
        valuer.calls(
            &filter,
            true,
            |_| false,
            |call| {
                if exact_whole(call.at) {
                    whole.call(&call)?;
                }
                if exact_range(call.at) {
                    ranged.call(&call)?;
                }
                Ok(())
            },
        )?;
    }
    for call in free.values() {
        match call {
            PricedCall::Conflict(index) => billed.hit(*index),
            PricedCall::Discount(call) => {
                whole.credit(call)?;
                if bounds.is_some_and(|(from, to)| (from..to).contains(&call.at)) {
                    ranged.credit(call)?;
                }
            }
        }
    }
    Ok(RowValues {
        span,
        whole,
        ranged,
    })
}

impl RowValues {
    fn render<F, T: Copy>(
        &self,
        range: Option<T>,
        whole_context: T,
        render: impl Fn(&Amount, T) -> Result<F, ReportError>,
    ) -> Result<RowAmounts<F>, ReportError> {
        let no_calls = (self.whole.total.recorded.calls == 0).then_some(true);
        let empty = Amount::default();
        let models = self
            .whole
            .models
            .iter()
            .map(|(key, whole)| {
                let (provider, model) = key.clone();
                let range = range
                    .map(|context| render(self.ranged.models.get(key).unwrap_or(&empty), context))
                    .transpose()?;
                Ok(Model {
                    provider,
                    model,
                    range,
                    whole: render(whole, whole_context)?,
                })
            })
            .collect::<Result<_, ReportError>>()?;
        Ok(RowAmounts {
            range: range
                .map(|context| render(&self.ranged.total, context))
                .transpose()?,
            whole: render(&self.whole.total, whole_context)?,
            models,
            no_calls,
            whole_pricing: WholePricing {
                calls: self.whole.total.recorded.calls,
                unpriced_measurements: self.whole.total.recorded.unpriced_measurements,
                pending_measurements: self.whole.total.recorded.pending_measurements,
            },
        })
    }
}
