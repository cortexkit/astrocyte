//! Spending evidence for a run. Admission must check the original question
//! and the retry's identity; this module cannot authorize a step.

use super::{BudgetLedger, BudgetState, Published};
use astrocyte_core::budget_holds::store::{BudgetCard, CardParticipant, LimitKey, ParticipantJoin};
use astrocyte_core::budget_holds::{Hold, MatchedSpend, PlacementId, RunIdentity};
use astrocyte_core::budget_hours::run_prices::{
    AmountProof, PriceCandidates, PricePeriod, RunPrices,
};
use astrocyte_core::budget_periods::BudgetPeriods;
use astrocyte_core::budget_totals::Scope;

impl BudgetLedger {
    pub(super) fn index_price_card(&mut self, card: &BudgetCard) {
        if matches!(card.state.as_str(), "pending" | "approved")
            && card
                .filing_request
                .as_ref()
                .is_some_and(|request| request.run.as_ref().is_some())
        {
            self.price_cards.insert(card.card_id.clone());
        } else {
            self.price_cards.remove(&card.card_id);
        }
    }

    pub(super) fn price_candidates(&mut self, now: i64) -> PriceCandidates {
        self.noted_placements.retain(|id| {
            self.holds
                .by_request(&id.request_id)
                .is_some_and(|hold| hold.placement_id() == *id)
        });
        let mut candidates: PriceCandidates = self
            .holds
            .placements()
            .filter(|hold| {
                hold.has_run_binding() || (hold.is_open(now) && hold.placed_by_routing())
            })
            .map(|hold| (hold.placement_id(), Default::default()))
            .collect();
        for id in &self.noted_placements {
            candidates.entry(id.clone()).or_default();
        }
        for id in &self.price_cards {
            for entry in participants(&self.cards()[id]) {
                if self
                    .holds
                    .by_request(&entry.placement.request_id)
                    .is_some_and(|hold| hold.placement_id() == entry.placement)
                {
                    let joins = candidates.entry(entry.placement.clone()).or_default();
                    if let Some(join) = &entry.join {
                        if join.deduction_nanos != Some(0) {
                            joins.insert(join.joined_at_ms);
                        }
                    }
                }
            }
        }
        candidates
    }

    /// Freeze a deferred routing deduction from the first covered pass. Only
    /// participant accounting changes; the filed terms and consent do not.
    pub(super) fn freeze_pending_deductions(
        &mut self,
        prices: &RunPrices,
        periods: BudgetPeriods,
        now: i64,
    ) {
        let changed: Vec<_> = self
            .price_cards
            .iter()
            .filter_map(|id| {
                let card = &self.cards()[id];
                let (scope, period) = price_scope(&card.limit)?;
                let bounds = match period {
                    PricePeriod::Day => periods.day,
                    PricePeriod::Month => periods.month,
                };
                let question = card.filing_request.as_ref()?.run.as_ref()?;
                if card.limit.period_start_ms != bounds.start_ms
                    || question.resets_at_ms != bounds.resets_at_ms
                {
                    return None;
                }
                let mut changed = card.clone();
                let mut dirty = false;
                for entry in changed.proof.as_mut()?.participants.as_mut()? {
                    let Some(join) = entry
                        .join
                        .as_mut()
                        .filter(|join| join.deduction_nanos.is_none())
                    else {
                        continue;
                    };
                    if !self
                        .holds
                        .by_request(&entry.placement.request_id)
                        .is_some_and(|hold| hold.placement_id() == entry.placement)
                    {
                        continue;
                    }
                    if let Ok(placement) = prices.placement(&entry.placement) {
                        join.deduction_nanos = placement
                            .map_or(Ok(0), |price| {
                                price.deferred_deduction(&scope, period, join.joined_at_ms)
                            })
                            .ok();
                        dirty |= join.deduction_nanos.is_some();
                    }
                }
                dirty.then_some(changed)
            })
            .collect();
        for card in changed {
            self.stage_card(card, now);
        }
    }
}

impl Published {
    /// Only a granted increment joins a placement. Freeze a routing deduction
    /// separately for each question because its spending scope can differ.
    pub(super) fn note_run_join(
        &mut self,
        run: &RunIdentity,
        id: &PlacementId,
        routing: bool,
        now: i64,
    ) {
        let changed: Vec<_> = self
            .ledger
            .cards_for_run(run)
            .filter_map(|card| {
                let (scope, period) = price_scope(&card.limit)?;
                let mut changed = card.clone();
                let participants = changed.proof.as_mut()?.participants.as_mut()?;
                if participants.iter().any(|entry| entry.placement == *id) {
                    return None;
                }
                let deduction_nanos = if routing {
                    self.run_prices
                        .placement(id)
                        .and_then(|priced| {
                            priced
                                .map_or(Ok(0), |price| price.joining_deduction(&scope, period, now))
                        })
                        .ok()
                } else {
                    Some(0)
                };
                participants.push(CardParticipant {
                    placement: id.clone(),
                    last_ordinal: 0,
                    join: Some(ParticipantJoin {
                        joined_at_ms: now,
                        deduction_nanos,
                    }),
                });
                Some(changed)
            })
            .collect();
        for card in changed {
            self.ledger.stage_card(card, now);
        }
    }
}

fn participants(card: &BudgetCard) -> impl Iterator<Item = &CardParticipant> {
    card.proof
        .as_ref()
        .and_then(|proof| proof.participants.as_ref())
        .into_iter()
        .flatten()
}

fn price_scope(key: &LimitKey) -> Option<(Scope, PricePeriod)> {
    let scope = match key.scope.as_str() {
        "overall" => Scope::Overall,
        "alfonso" => Scope::Alfonso(key.scope_id.clone()),
        "project" => Scope::Project(key.scope_id.clone()),
        "sign_in" => Scope::SignIn(key.scope_id.clone()),
        _ => return None,
    };
    let period = match key.period_kind.as_str() {
        "day" => PricePeriod::Day,
        "month" => PricePeriod::Month,
        _ => return None,
    };
    Some((scope, period))
}

/// A precomputed ordinary projection at one limit. Admission supplies the
/// projected reservation for its target, including reopen and sign-in effects.
pub(super) struct RunCheck<'a> {
    pub run: &'a RunIdentity,
    pub limit: &'a LimitKey,
    pub participants: Option<&'a [CardParticipant]>,
    pub target: Option<&'a PlacementId>,
    pub target_reserved: i128,
    pub step_nanos: i128,
    pub ordinary_total: i128,
    pub now: i64,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct RunProjection {
    pub run_nanos: u64,
    pub adjusted_total: i128,
}

impl BudgetState {
    pub(super) fn project_run(
        &self,
        published: &mut super::Published,
        check: RunCheck<'_>,
    ) -> Result<RunProjection, AmountProof> {
        if published.matched.repair_needed() || !published.matched.pass_succeeded() {
            return Err(AmountProof::AwaitsPass);
        }
        let periods = published
            .current_totals(check.now)
            .ok_or(AmountProof::AwaitsPass)?
            .periods;
        let (scope, period) = price_scope(check.limit).ok_or(AmountProof::Lost)?;
        let holds = &published.ledger.holds;
        let saved = check.participants.unwrap_or_default();
        for id in saved
            .iter()
            .map(|entry| &entry.placement)
            .chain(check.target)
        {
            if holds
                .by_request(&id.request_id)
                .is_none_or(|hold| hold.placement_id() != *id)
            {
                return Err(AmountProof::Lost);
            }
        }
        let mut run = if check.target.is_none() {
            check.target_reserved
        } else {
            0
        };
        let mut added = 0;
        let mut awaiting = false;
        for hold in holds.placements() {
            let id = hold.placement_id();
            let participant = saved.iter().find(|entry| entry.placement == id);
            let target = check.target == Some(&id);
            if !target && participant.is_none() && !hold.binds_run(check.run) {
                continue;
            }
            if hold.excludes_run(check.run) {
                return Err(AmountProof::Lost);
            }
            let price = priced_part(
                &published.run_prices,
                hold,
                &id,
                participant,
                &scope,
                period,
                &check,
            );
            let price = match price {
                Ok(price) => price,
                Err(AmountProof::AwaitsPass) => {
                    awaiting = true;
                    if published.ledger.noted_placements.insert(id) {
                        published.ledger.close.note_change();
                        self.wake();
                    }
                    continue;
                }
                Err(AmountProof::Lost) => return Err(AmountProof::Lost),
            };
            let matched = published
                .matched
                .get(hold.request_id())
                .copied()
                .unwrap_or_default();
            let reserved = if target {
                check.target_reserved
            } else {
                reservation(hold, matched, periods, &scope, period, check.now)?
            };
            let extra = if check.participants.is_some()
                && (target || (hold.is_open(check.now) && in_scope(hold, &scope)))
            {
                hold.run_reservation_extra(
                    matched,
                    if target { check.step_nanos } else { 0 },
                    participant.map_or(0, |p| p.last_ordinal),
                )
                .map_err(|_| AmountProof::Lost)?
            } else {
                0
            };
            run = sum(sum(sum(run, price)?, reserved)?, extra)?;
            added = sum(added, extra)?;
        }
        if awaiting {
            return Err(AmountProof::AwaitsPass);
        }
        checked_projection(run, check.ordinary_total, added)
    }
}

fn priced_part(
    prices: &RunPrices,
    hold: &Hold,
    id: &PlacementId,
    participant: Option<&CardParticipant>,
    scope: &Scope,
    period: PricePeriod,
    check: &RunCheck<'_>,
) -> Result<i128, AmountProof> {
    let Some(price) = prices.placement(id)? else {
        return Ok(0);
    };
    if let Some(join) = participant.and_then(|entry| entry.join.as_ref()) {
        let deduction = join.deduction_nanos.ok_or(AmountProof::AwaitsPass)?;
        price.after_deduction(scope, period, join.joined_at_ms, deduction)
    } else if check.participants.is_some()
        && participant.is_none()
        && hold.placed_by_routing()
        && check.target == Some(id)
        && !hold.has_run_binding()
    {
        let deduction = price.joining_deduction(scope, period, check.now)?;
        price.after_deduction(scope, period, check.now, deduction)
    } else {
        Ok(price.whole(scope, period))
    }
}

fn reservation(
    hold: &Hold,
    matched: MatchedSpend,
    periods: BudgetPeriods,
    scope: &Scope,
    period: PricePeriod,
    now: i64,
) -> Result<i128, AmountProof> {
    if !in_scope(hold, scope) {
        return Ok(0);
    }
    let reserved = hold
        .counted(matched, periods, now)
        .map_err(|_| AmountProof::Lost)?;
    let amount = match period {
        PricePeriod::Day => reserved.day,
        PricePeriod::Month => reserved.month,
    };
    sum(amount.held_nanos, amount.estimated_nanos)
}

fn in_scope(hold: &Hold, scope: &Scope) -> bool {
    match scope {
        Scope::Overall => true,
        Scope::Alfonso(id) => hold.owner().agent_id.as_ref() == Some(id),
        Scope::Project(id) => hold.owner().project_id.as_ref() == Some(id),
        Scope::SignIn(id) => hold.sign_ins().contains(id.as_str()),
    }
}

fn sum(a: i128, b: i128) -> Result<i128, AmountProof> {
    a.checked_add(b).ok_or(AmountProof::Lost)
}

fn checked_projection(run: i128, total: i128, added: i128) -> Result<RunProjection, AmountProof> {
    let adjusted_total = sum(total, added)?;
    if run > adjusted_total {
        return Err(AmountProof::Lost);
    }
    Ok(RunProjection {
        run_nanos: u64::try_from(run).map_err(|_| AmountProof::Lost)?,
        adjusted_total,
    })
}

#[cfg(test)]
#[test]
fn budget_run_amount_is_unproved_if_per_placement_rounding_exceeds_the_total() {
    assert_eq!(checked_projection(4, 3, 0), Err(AmountProof::Lost));
    assert_eq!(checked_projection(7, i128::MAX, 1), Err(AmountProof::Lost));
    assert_eq!(
        checked_projection(4, 4, 0),
        Ok(RunProjection {
            run_nanos: 4,
            adjusted_total: 4
        })
    );
}
