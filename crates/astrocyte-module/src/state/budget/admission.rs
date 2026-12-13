use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};

use astrocyte_core::budget_holds::{
    store::BudgetCard, Hold, HoldOwner, Increment, ReservationAmounts, ReservedSpend,
};
use astrocyte_core::budget_totals::{BudgetTotals, Scope};
use astrocyte_core::verdict::project_spend;
use cortexkit_role_budget::{
    Period, Scope as WireScope, SpendLimit, Verdict, VerdictRequest, MAX_NANOS,
};

use super::{
    cards, fleet::LocalSpend, mirror::limit_key, BudgetLedger, BudgetPeriods, Published,
    SharedState,
};
use crate::config::{AtLimit, PeriodLimits, SpendLimits, WhenUnreachable};

impl SharedState {
    pub(crate) fn budget_verdict(
        &self,
        request: VerdictRequest,
        spender_module: &str,
        now: i64,
    ) -> Result<Verdict, String> {
        let desired = self
            .0
            .desired
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A competing request must see the grant as soon as its limit check finishes.
        published.verdict(&desired.config.spend_limits, request, spender_module, now)
    }

    pub(crate) fn budget_release(&self, hold_id: &str, now: i64) -> bool {
        self.with_budget_ledger(|ledger, _, _| {
            let Some(hold) = ledger.holds.by_hold_id(hold_id) else {
                return false;
            };
            let request_id = hold.request_id().to_owned();
            if hold.is_open(now) && !hold.is_released() {
                ledger.holds.release(hold_id, now);
                ledger.stage_hold(&request_id, now);
            }
            ledger.abandon_open_cards(&request_id, now);
            true
        })
    }
}

impl Published {
    fn verdict(
        &mut self,
        settings: &SpendLimits,
        mut request: VerdictRequest,
        spender_module: &str,
        now: i64,
    ) -> Result<Verdict, String> {
        if let Some(hold) = self.ledger.holds.by_increment(&request.request_id) {
            return Ok(granted(hold));
        }

        let mut active = self.ledger.active_card(&request.request_id).cloned();
        if settings.at_limit != AtLimit::Card {
            self.card_unavailable = false;
            if let Some(card) = active.take() {
                self.ledger.abandon_card(card, now);
            }
        }
        let retry_estimate = request.est_cost_nanos;
        let existing = if let Some(card) = &active {
            request.hold_id.clone_from(&card.hold_id);
            request.credential_id.clone_from(&card.credential_id);
            request.agent_id.clone_from(&card.agent_id);
            request.project_id.clone_from(&card.project_id);
            if retry_estimate != 0 {
                request.est_cost_nanos =
                    u64::try_from(card.estimated_nanos).map_err(|error| error.to_string())?;
            }
            self.ledger.holds.by_request(&card.hold_request_id)
        } else {
            request
                .hold_id
                .as_deref()
                .and_then(|id| self.ledger.holds.by_hold_id(id))
        };
        let owner = existing.map_or_else(
            || HoldOwner {
                agent_id: request.agent_id.clone(),
                project_id: request.project_id.clone(),
                credential_id: request.credential_id.clone(),
            },
            |hold| hold.owner().clone(),
        );
        let old_sign_ins = existing.map_or_else(BTreeSet::new, Hold::sign_ins);
        let mut sign_ins = old_sign_ins.clone();
        sign_ins.extend(request.credential_id.as_deref());
        let limits = configured_limits(settings, &owner, sign_ins);
        let Some(first) = limits.first() else {
            if let Some(card) = active {
                self.ledger.abandon_card(card, now);
            }
            return Ok(Verdict::allow());
        };

        let hold_id = existing.map(|hold| hold.hold_id().to_owned());
        // Opening a hold without spending does not need current totals or approval.
        if retry_estimate == 0 {
            return self.grant_increment(request, owner, hold_id, active, now);
        }
        if settings.when_unreachable == WhenUnreachable::Stop && !self.fleet.synced(now) {
            let periods = BudgetPeriods::at(now, self.zone.zone());
            let spent = periods.map_or(0, |periods| {
                self.counted_for_unsynced_refusal(first, periods, now)
            });
            return Ok(refuse_totals_unsynced(first.wire(periods, spent)));
        }

        let totals = self.totals.as_deref().filter(|totals| {
            (totals.periods.day.start_ms..totals.periods.day.resets_at_ms).contains(&now)
        });
        let Some(totals) = totals else {
            let periods = BudgetPeriods::at(now, self.zone.zone());
            return Ok(Verdict::Refuse {
                limit: first.wire(periods, 0),
            });
        };

        let periods = totals.periods;
        let projection =
            self.first_crossing(totals, &limits, existing, &old_sign_ins, &request, now);
        let placement = existing
            .map_or(request.request_id.as_str(), Hold::request_id)
            .to_owned();
        let record = |ledger: &mut BudgetLedger, reply| {
            ledger.stage_verdict_event(
                &reply,
                periods,
                &request.request_id,
                spender_module,
                &owner,
                now,
            );
            Ok(reply)
        };
        let crossing = match projection {
            Ok(crossing) => crossing,
            Err(limit) => return record(&mut self.ledger, Verdict::Refuse { limit }),
        };
        if let Some(limit) = crossing {
            let key = limit_key(&limit, periods);
            let matching = active.as_ref().filter(|card| card.limit == key);
            if settings.at_limit != AtLimit::Card {
                return record(&mut self.ledger, Verdict::Refuse { limit });
            }
            // After a denial, a cheaper increment that now fits needs no exception.
            let fits = matching.is_some_and(|card| cards::refused(&card.state))
                && retry_estimate < request.est_cost_nanos
                && {
                    let mut cheaper = request.clone();
                    cheaper.est_cost_nanos = retry_estimate;
                    matches!(
                        self.first_crossing(
                            totals,
                            &limits,
                            existing,
                            &old_sign_ins,
                            &cheaper,
                            now
                        ),
                        Ok(None)
                    )
                };
            if fits {
                request.est_cost_nanos = retry_estimate;
            } else {
                if matching.is_none() {
                    if let Some(card) = active.take() {
                        self.ledger.abandon_card(card, now);
                    }
                }
                let Some(capabilities) = self.card_capabilities else {
                    self.card_unavailable = true;
                    return record(&mut self.ledger, Verdict::Refuse { limit });
                };
                match &active {
                    Some(card) if card.state == "approved" => {}
                    Some(card) if card.state == "pending" => {
                        return record(&mut self.ledger, cards::pending(card, limit));
                    }
                    Some(_) => return record(&mut self.ledger, Verdict::Refuse { limit }),
                    None => {
                        let card = cards::new_card(
                            &request,
                            &owner,
                            placement,
                            key,
                            &limit,
                            capabilities,
                            now,
                        );
                        let reply = cards::pending(&card, limit);
                        self.ledger.stage_card(card, now);
                        return record(&mut self.ledger, reply);
                    }
                }
            }
        }
        self.grant_increment(request, owner, hold_id, active, now)
    }

    fn grant_increment(
        &mut self,
        request: VerdictRequest,
        owner: HoldOwner,
        hold_id: Option<String>,
        active: Option<BudgetCard>,
        now: i64,
    ) -> Result<Verdict, String> {
        let increment = Increment {
            request_id: request.request_id,
            estimated_nanos: i64::try_from(request.est_cost_nanos)
                .map_err(|error| error.to_string())?,
            credential_id: request.credential_id,
            granted_at_ms: now,
        };
        let hold = if let Some(id) = hold_id {
            self.ledger.holds.extend(&id, increment)?
        } else {
            let id = request.hold_id.unwrap_or_else(|| self.mint_hold_id(now));
            self.ledger.holds.place(id, owner, increment)?
        };
        let reply = granted(hold);
        let placement = hold.request_id().to_owned();
        self.ledger.stage_hold(&placement, now);
        if let Some(card) = active {
            self.ledger.abandon_card(card, now);
        }
        Ok(reply)
    }

    fn first_crossing(
        &self,
        totals: &BudgetTotals,
        limits: &[ConfiguredLimit],
        existing: Option<&Hold>,
        old_sign_ins: &BTreeSet<&str>,
        request: &VerdictRequest,
        now: i64,
    ) -> Result<Option<SpendLimit>, SpendLimit> {
        let Some(first) = limits.first() else {
            return Ok(None);
        };
        let match_key = existing.map_or(request.request_id.as_str(), Hold::request_id);
        let matched = self.matched.get(match_key).copied().unwrap_or_default();
        let estimate = i128::from(request.est_cost_nanos);
        let projection = || -> Option<_> {
            let reservations = self
                .ledger
                .holds
                .reservations(&self.matched, totals.periods, now)
                .ok()?;
            let (own_before, own_after) = if let Some(hold) = existing {
                (
                    hold.counted(matched, totals.periods, now).ok()?,
                    hold.reservation_after(matched, estimate).ok()?,
                )
            } else {
                (
                    ReservedSpend::default(),
                    matched.reservation_for(estimate).ok()?,
                )
            };
            Some((reservations, own_before, own_after))
        };
        let periods = Some(totals.periods);
        let Some((reservations, own_before, own_after)) = projection() else {
            return Err(first.wire(periods, MAX_NANOS));
        };

        let mut first_spent = None;
        let mut crossed = None;
        for limit in limits {
            let key = &limit.scope;
            let before = limit.reservation(reservations.get(key).copied().unwrap_or_default());
            let priced = totals.scopes.get(key).copied().unwrap_or_default();
            let priced = match limit.period {
                LimitPeriod::Day => priced.day_nanos,
                LimitPeriod::Month => priced.month_nanos,
            };
            // A newly named sign-in did not count the old reservation. All other
            // affected scopes already include this hold, so replace its contribution.
            let own = match key {
                Scope::SignIn(id) if !old_sign_ins.contains(id.as_str()) => {
                    ReservationAmounts::default()
                }
                _ => limit.reservation(own_before),
            };
            let projection = project_spend(priced, before, own, own_after);
            let remote = self.fleet.counted(key, limit.wire_period(), totals.periods);
            let fleet_amount = |local: i128| local.checked_add(remote).and_then(wire_amount);
            let spent_wire = projection.before_nanos.and_then(fleet_amount);
            let first_spent = *first_spent.get_or_insert(spent_wire.unwrap_or(MAX_NANOS));
            let after = projection.after_nanos.and_then(fleet_amount);
            let (Some(spent), Some(after)) = (spent_wire, after) else {
                return Err(first.wire(periods, first_spent));
            };
            if after > limit.nanos && crossed.is_none() {
                crossed = Some(limit.wire(periods, spent));
            }
        }
        Ok(crossed)
    }

    fn counted_for_unsynced_refusal(
        &self,
        limit: &ConfiguredLimit,
        periods: BudgetPeriods,
        now: i64,
    ) -> u64 {
        let Ok(reservations) = self.ledger.holds.reservations(&self.matched, periods, now) else {
            return MAX_NANOS;
        };
        let local = LocalSpend {
            totals: self.totals.as_deref(),
            reservations: &reservations,
            periods,
        };
        let local = match limit.period {
            LimitPeriod::Day => local.day(&limit.scope),
            LimitPeriod::Month => local.month(&limit.scope),
        }
        .as_status()
        .counted();
        let remote = self
            .fleet
            .counted(&limit.scope, limit.wire_period(), periods);
        wire_amount(local.saturating_add(remote)).unwrap_or(MAX_NANOS)
    }

    fn mint_hold_id(&self, now: i64) -> String {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
            let id = format!("hold-{now:x}-{sequence:x}");
            if self.ledger.holds.by_hold_id(&id).is_none() {
                return id;
            }
        }
    }
}

fn granted(hold: &Hold) -> Verdict {
    Verdict::allow_with_hold(
        hold.hold_id(),
        u64::try_from(hold.deadline_ms()).unwrap_or(0),
    )
}

fn refuse_totals_unsynced(limit: SpendLimit) -> Verdict {
    Verdict::Refuse {
        limit: limit.with_reason(cortexkit_role_budget::RefuseReason::TotalsUnsynced),
    }
}

pub(super) fn wire_amount(amount: i128) -> Option<u64> {
    u64::try_from(amount)
        .ok()
        .filter(|&amount| amount <= MAX_NANOS)
}

#[derive(Clone, Copy)]
enum LimitPeriod {
    Day,
    Month,
}

struct ConfiguredLimit {
    scope: Scope,
    period: LimitPeriod,
    nanos: u64,
}

impl ConfiguredLimit {
    fn wire_period(&self) -> Period {
        match self.period {
            LimitPeriod::Day => Period::Day,
            LimitPeriod::Month => Period::Month,
        }
    }

    fn reservation(&self, spend: ReservedSpend) -> ReservationAmounts {
        match self.period {
            LimitPeriod::Day => spend.day,
            LimitPeriod::Month => spend.month,
        }
    }

    fn wire(&self, periods: Option<BudgetPeriods>, spent_nanos: u64) -> SpendLimit {
        let (scope, id) = match &self.scope {
            Scope::Overall => (WireScope::Overall, None),
            Scope::Alfonso(id) => (WireScope::Alfonso, Some(id)),
            Scope::Project(id) => (WireScope::Project, Some(id)),
            Scope::SignIn(id) => (WireScope::SignIn, Some(id)),
        };
        let (period, bounds) = match self.period {
            LimitPeriod::Day => (Period::Day, periods.map(|p| p.day)),
            LimitPeriod::Month => (Period::Month, periods.map(|p| p.month)),
        };
        let resets_at_ms = bounds
            .and_then(|bounds| u64::try_from(bounds.resets_at_ms).ok())
            .unwrap_or(0);
        let limit = SpendLimit::new(scope, period, self.nanos, spent_nanos, resets_at_ms);
        if let Some(id) = id {
            limit.with_id(id)
        } else {
            limit
        }
    }
}

fn configured_limits(
    settings: &SpendLimits,
    owner: &HoldOwner,
    sign_ins: BTreeSet<&str>,
) -> Vec<ConfiguredLimit> {
    let mut limits = Vec::new();
    let mut push = |scope: Scope, amounts: Option<&PeriodLimits>, fallback: &PeriodLimits| {
        for (period, amount) in [
            (
                LimitPeriod::Day,
                amounts
                    .and_then(|p| p.day.as_ref())
                    .or(fallback.day.as_ref()),
            ),
            (
                LimitPeriod::Month,
                amounts
                    .and_then(|p| p.month.as_ref())
                    .or(fallback.month.as_ref()),
            ),
        ] {
            if let Some(amount) = amount {
                limits.push(ConfiguredLimit {
                    scope: scope.clone(),
                    period,
                    // LimitAmount validates and rounds settings before admission sees them.
                    nanos: u64::try_from(amount.nanos()).unwrap_or(0),
                });
            }
        }
    };
    let unset = PeriodLimits::default();
    for id in sign_ins {
        push(
            Scope::SignIn(id.to_owned()),
            settings.sign_in.get(id),
            &unset,
        );
    }
    if let Some(id) = &owner.agent_id {
        push(
            Scope::Alfonso(id.clone()),
            settings.alfonso.get(id),
            &settings.alfonso_default,
        );
    }
    if let Some(id) = &owner.project_id {
        push(Scope::Project(id.clone()), settings.project.get(id), &unset);
    }
    push(Scope::Overall, Some(&settings.overall), &unset);
    limits
}
