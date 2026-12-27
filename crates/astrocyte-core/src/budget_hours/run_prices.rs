//! Priced parts of represented placements, paired with one budget snapshot.

use super::{budget_totals, sql, BilledFraction, Billing, BudgetPeriods, Connection, HourlySpend};
use crate::attribution::Resolver;
use crate::budget_holds::PlacementId;
use crate::budget_totals::{PricedSpend, Scope};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub type PriceCandidates = BTreeMap<PlacementId, BTreeSet<i64>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AmountProof {
    AwaitsPass,
    Lost,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PricePeriod {
    Day,
    Month,
}

/// No stored price survives a new totals pass by itself. A covered placement
/// with no charges is different from one the pass could not cover.
#[derive(Default)]
pub struct RunPrices {
    coherent: bool,
    listed: BTreeSet<Arc<str>>,
    covered: BTreeMap<PlacementId, Option<PlacementPrices>>,
}

impl RunPrices {
    pub fn placement(&self, id: &PlacementId) -> Result<Option<&PlacementPrices>, AmountProof> {
        if !self.coherent {
            return Err(AmountProof::AwaitsPass);
        }
        if !self.listed.contains(id.request_id.as_str()) {
            return Ok(None);
        }
        self.covered
            .get(id)
            .ok_or(AmountProof::AwaitsPass)?
            .as_ref()
            .map(Some)
            .ok_or(AmountProof::Lost)
    }
}

type Prices = BTreeMap<Scope, PricedSpend>;

#[derive(Default)]
pub struct PlacementPrices {
    whole: Prices,
    splits: BTreeMap<i64, [Prices; 2]>,
    newest_priced_ms: Option<i64>,
}

fn amount(prices: &Prices, scope: &Scope, period: PricePeriod) -> i128 {
    let spend = prices.get(scope).copied().unwrap_or_default();
    match period {
        PricePeriod::Day => spend.day_nanos,
        PricePeriod::Month => spend.month_nanos,
    }
}

impl PlacementPrices {
    pub fn whole(&self, scope: &Scope, period: PricePeriod) -> i128 {
        amount(&self.whole, scope, period)
    }

    fn split(&self, scope: &Scope, period: PricePeriod, join: i64) -> Option<(i128, i128)> {
        if let Some([before, after]) = self.splits.get(&join) {
            Some((amount(before, scope, period), amount(after, scope, period)))
        } else if self.newest_priced_ms.is_none_or(|newest| newest < join) {
            Some((self.whole(scope, period), 0))
        } else {
            None
        }
    }

    /// With no split, only a wholly pre-join amount is safe to deduct.
    pub fn joining_deduction(
        &self,
        scope: &Scope,
        period: PricePeriod,
        join: i64,
    ) -> Result<u64, AmountProof> {
        let before = self
            .split(scope, period, join)
            .map_or(0, |(before, _)| before);
        u64::try_from(before).map_err(|_| AmountProof::Lost)
    }

    /// A deferred deduction belongs to the saved join time, not the next pass.
    pub fn deferred_deduction(
        &self,
        scope: &Scope,
        period: PricePeriod,
        join: i64,
    ) -> Result<u64, AmountProof> {
        let (before, _) = self
            .split(scope, period, join)
            .ok_or(AmountProof::AwaitsPass)?;
        u64::try_from(before).map_err(|_| AmountProof::Lost)
    }

    pub fn after_deduction(
        &self,
        scope: &Scope,
        period: PricePeriod,
        join: i64,
        deduction: u64,
    ) -> Result<i128, AmountProof> {
        if deduction == 0 {
            return Ok(self.whole(scope, period));
        }
        let (before, after) = self
            .split(scope, period, join)
            .ok_or(AmountProof::AwaitsPass)?;
        let excess = before.saturating_sub(i128::from(deduction)).max(0);
        after.checked_add(excess).ok_or(AmountProof::Lost)
    }
}

impl HourlySpend {
    /// Read only listed requests with a represented placement that may take
    /// part in a run. Joins request separate rounding buckets in the same read.
    pub fn run_prices(
        &self,
        conn: &Connection,
        periods: BudgetPeriods,
        billing: Option<&Billing<'_>>,
        candidates: Option<&PriceCandidates>,
    ) -> Result<RunPrices, String> {
        let listed = self
            .hours
            .iter()
            .filter(|(hour, _)| {
                !hour.ends_by(periods.month.start_ms)
                    && (!hour.is_dated() || hour.start_ms() < periods.month.resets_at_ms)
            })
            .flat_map(|(_, entry)| entry.linked.iter().cloned())
            .collect::<BTreeSet<_>>();
        let mut result = RunPrices {
            coherent: candidates.is_some(),
            listed,
            covered: BTreeMap::new(),
        };
        let Some(candidates) = candidates else {
            return Ok(result);
        };
        let mut stmt = sql(conn.prepare_cached(&budget_totals::charge_heads_sql(LINKED)))?;
        let mut resolver = Resolver::default();
        for (id, joins) in candidates {
            if result.listed.contains(id.request_id.as_str()) {
                let prices =
                    read_placement(conn, &mut stmt, &mut resolver, periods, billing, id, joins)?;
                result.covered.insert(id.clone(), prices);
            }
        }
        Ok(result)
    }
}

const LINKED: &str = "SELECT e.event_key,COALESCE(e.occurred_at_ms,e.recorded_at_ms)
    FROM budget_event_link l INDEXED BY budget_event_link_request
    CROSS JOIN usage_event e ON e.event_key=l.event_id
    WHERE l.request_id=?1 AND e.charge_basis='metered_api'
    AND COALESCE(e.occurred_at_ms,e.recorded_at_ms)>=?2
    AND COALESCE(e.occurred_at_ms,e.recorded_at_ms)<?3";

fn read_placement(
    conn: &Connection,
    stmt: &mut rusqlite::Statement<'_>,
    resolver: &mut Resolver,
    periods: BudgetPeriods,
    billing: Option<&Billing<'_>>,
    id: &PlacementId,
    joins: &BTreeSet<i64>,
) -> Result<Option<PlacementPrices>, String> {
    let mut rows = sql(stmt.query(rusqlite::params![
        id.request_id,
        periods.month.start_ms,
        periods.month.resets_at_ms,
    ]))?;
    let mut whole = GroupedPrices::default();
    let mut splits: BTreeMap<_, [GroupedPrices; 2]> = joins
        .iter()
        .map(|&join| (join, Default::default()))
        .collect();
    let mut newest_priced_ms = None;
    while let Some(row) = sql(rows.next())? {
        let at: i64 = sql(row.get(0))?;
        let nanos = i128::from(sql(row.get::<_, i64>(1))?);
        newest_priced_ms = newest_priced_ms.max(Some(at));
        let mut agent: Option<String> = sql(row.get(2))?;
        let mut project: Option<String> = sql(row.get(3))?;
        let sign_in: Option<String> = sql(row.get(4))?;
        if agent.is_none() || project.is_none() {
            let (fact_agent, fact_project) = budget_totals::attribution(resolver, conn, row)?;
            agent = agent.or(fact_agent);
            project = project.or(fact_project);
        }
        let billed = if let Some(billing) = billing {
            let resolved: Option<String> = sql(row.get(13))?;
            let selected: Option<String> = sql(row.get(14))?;
            billing
                .fraction(at, resolved.as_deref(), selected.as_deref())
                .filter(|(_, _, ratio)| ratio.billed != ratio.total)
        } else {
            None
        };
        let day = (periods.day.start_ms..periods.day.resets_at_ms).contains(&at);
        for scope in [
            Some(Scope::Overall),
            agent.map(Scope::Alfonso),
            project.map(Scope::Project),
            sign_in.map(Scope::SignIn),
        ]
        .into_iter()
        .flatten()
        {
            if whole.add(&scope, billed, day, nanos).is_err()
                || splits.iter_mut().any(|(&join, groups)| {
                    groups[usize::from(at >= join)]
                        .add(&scope, billed, day, nanos)
                        .is_err()
                })
            {
                return Ok(None);
            }
        }
    }
    let rounded = || -> Result<_, String> {
        Ok(PlacementPrices {
            whole: whole.finish()?,
            splits: splits
                .into_iter()
                .map(|(join, [before, after])| Ok((join, [before.finish()?, after.finish()?])))
                .collect::<Result<_, String>>()?,
            newest_priced_ms,
        })
    };
    Ok(rounded().ok())
}

#[derive(Default)]
struct GroupedPrices<'a> {
    undiscounted: Prices,
    discounted: BTreeMap<(&'a str, u32, Scope), (i128, bool, BilledFraction)>,
}

impl<'a> GroupedPrices<'a> {
    fn add(
        &mut self,
        scope: &Scope,
        billed: Option<(&'a str, u32, BilledFraction)>,
        day: bool,
        nanos: i128,
    ) -> Result<(), String> {
        if let Some((key, date, ratio)) = billed {
            let group = self
                .discounted
                .entry((key, date, scope.clone()))
                .or_insert((0, day, ratio));
            group.0 = budget_totals::add(group.0, nanos)?;
        } else {
            self.undiscounted
                .entry(scope.clone())
                .or_default()
                .add(day, nanos)?;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Prices, String> {
        for ((_, _, scope), (list, day, ratio)) in self.discounted {
            self.undiscounted
                .entry(scope)
                .or_default()
                .add(day, ratio.apply(list)?)?;
        }
        Ok(self.undiscounted)
    }
}
