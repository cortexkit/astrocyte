use astrocyte_core::budget_holds::store::{CardTarget, FirstUse, RunQuestion};
use astrocyte_core::budget_hours::run_prices::AmountProof;

use super::super::run_amount::RunCheck;
use super::projection::FrozenFit;
use super::*;

#[derive(Clone)]
pub(super) struct Retry {
    pub(super) card: BudgetCard,
    pub(super) proved: bool,
    pub(super) approved: bool,
}

impl Retry {
    pub(super) fn is_placement(&self) -> bool {
        matches!(
            self.card.proof.as_ref().and_then(|p| p.target.as_ref()),
            Some(CardTarget::New { .. })
        )
    }
}

pub(super) fn question(card: &BudgetCard) -> Option<&RunQuestion> {
    card.filing_request.as_ref()?.run.as_ref()
}

pub(super) enum Permission {
    Fresh,
    Deferred(Verdict),
    Allow { limit: SpendLimit, activate: bool },
    Other { limit: SpendLimit, fileable: bool },
}

impl Published {
    pub(super) fn run_proof_temporarily_unavailable(&self) -> bool {
        self.fleet.own().is_none() || !self.matched.pass_succeeded() || self.matched.repair_needed()
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn check_run_permission(
        &mut self,
        budget: &BudgetState,
        request: &Ask,
        owner: &HoldOwner,
        target: Option<&run::ExistingTarget>,
        crossings: &Crossings,
        periods: BudgetPeriods,
        now: i64,
    ) -> Result<Permission, String> {
        let Some(run) = request.run.as_ref().filter(|_| request.run_permissions) else {
            return Ok(Permission::Fresh);
        };
        let step_nanos = i128::from(self.billed_estimate(request, now).0);
        let claim = request.run_retry.as_deref();
        let scoped = |card: &BudgetCard, limit: &RunLimitProjection| {
            card.limit == limit.key
                && question(card).is_some_and(|q| {
                    u64::try_from(q.resets_at_ms).ok() == Some(limit.limit.resets_at_ms)
                })
        };
        let computer = self.fleet.own();
        let temporary = self.run_proof_temporarily_unavailable();
        let candidates: Vec<_> = if let Some(retry) = claim {
            if !retry.approved {
                return Ok(Permission::Fresh);
            }
            vec![retry.card.clone()]
        } else if request.run_recheck == super::run_replay::Recheck::No
            && request.kind == Kind::Model
            && request.estimate.is_some()
            && !request.covers_run()
        {
            let grants: Vec<_> = self
                .ledger
                .cards_for_run(run)
                .filter(|card| {
                    card.first_use().is_some()
                        && card.credential_id == request.credential_id
                        && card.agent_id == owner.agent_id
                        && card.project_id == owner.project_id
                        && computer.is_none_or(|id| {
                            card.named_run()
                                .is_some_and(|(_, saved)| id.as_str() == saved)
                        })
                })
                .collect();
            crossings
                .run_limits
                .iter()
                .flat_map(|limit| {
                    grants
                        .iter()
                        .filter(|card| scoped(card, limit))
                        .map(|card| (*card).clone())
                })
                .collect()
        } else {
            return Ok(Permission::Fresh);
        };
        let mut blocked_by_other = None;
        for card in candidates {
            let Some(named) = crossings
                .run_limits
                .iter()
                .find(|limit| limit.key == card.limit)
            else {
                continue;
            };
            let crosses_named = crossings
                .limits
                .iter()
                .any(|entry| limit_key(&entry.limit, periods) == card.limit);
            if temporary {
                if claim.is_some() || crosses_named {
                    return self
                        .deferred_run_refusal(&card, now)
                        .map(Permission::Deferred);
                }
                continue;
            }
            let Some(question) = question(&card) else {
                // A run-marked ordinary answer covers its named limits, not a
                // frozen reusable amount. The ordinary card path handles it.
                return Ok(Permission::Fresh);
            };
            let participants = card.proof.as_ref().and_then(|p| p.participants.as_ref());
            let projection = match (named.after, participants) {
                (Some(ordinary_total), Some(participants)) => budget.project_run(
                    self,
                    RunCheck {
                        run,
                        limit: &card.limit,
                        participants: Some(participants),
                        target: target.map(|t| &t.placement),
                        target_reserved: named.target_reserved,
                        step_nanos,
                        ordinary_total,
                        now,
                    },
                ),
                _ => Err(AmountProof::Lost),
            };
            let projection = match projection {
                Err(AmountProof::AwaitsPass) => {
                    if claim.is_some() || crosses_named {
                        return self
                            .deferred_run_refusal(&card, now)
                            .map(Permission::Deferred);
                    }
                    continue;
                }
                Err(AmountProof::Lost) => {
                    self.ledger.abandon_card(card, now);
                    continue;
                }
                Ok(projection) => projection,
            };
            match crossings.frozen_fit(
                &card,
                periods,
                projection.adjusted_total,
                projection.run_nanos,
            ) {
                FrozenFit::DoesNotFit => self.ledger.abandon_card(card, now),
                FrozenFit::Fits if claim.is_some() || crosses_named => {
                    return Ok(Permission::Allow {
                        limit: named.limit.clone(),
                        activate: claim.is_some_and(|retry| retry.proved) && question.reusable,
                    })
                }
                FrozenFit::OtherLimit { first, fileable } if claim.is_some() || crosses_named => {
                    blocked_by_other.get_or_insert(Permission::Other {
                        limit: first.clone(),
                        fileable,
                    });
                }
                _ => {}
            }
        }
        Ok(blocked_by_other.unwrap_or(Permission::Fresh))
    }
}

impl BudgetLedger {
    pub(super) fn activate_run_grant(&mut self, mut card: BudgetCard, now: i64) {
        let Some((run, computer)) = card.named_run() else {
            return;
        };
        let replaced: Vec<_> = self
            .cards_for_run(&run)
            .filter(|prior| {
                prior.first_use().is_some()
                    && prior.card_id != card.card_id
                    && prior.limit == card.limit
                    && prior.credential_id == card.credential_id
                    && prior.agent_id == card.agent_id
                    && prior.project_id == card.project_id
                    && prior
                        .named_run()
                        .is_some_and(|(_, saved)| saved == computer)
                    && question(prior).map(|q| q.resets_at_ms)
                        == question(&card).map(|q| q.resets_at_ms)
            })
            .cloned()
            .collect();
        for prior in replaced {
            self.abandon_card(prior, now);
        }
        card.proof
            .as_mut()
            .expect("approved run question has proof")
            .first_use = SavedField::Valid(FirstUse { used_at_ms: now });
        self.stage_card(card, now);
    }
}
