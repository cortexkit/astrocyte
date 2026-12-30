use astrocyte_core::budget_holds::{
    store::{CardParticipant, CardTarget, RunMark, RunQuestion},
    PlacementId, RunSpender,
};
use astrocyte_core::verdict::run_offer::{offer, Offer};

use super::super::run_amount::RunCheck;
use super::*;

pub(super) fn identity(module: &str, run_id: String) -> Option<RunIdentity> {
    Some(RunIdentity {
        runner: RunSpender::from_module(module)?,
        run_id,
    })
}

/// The run that a request is for: a runner's own step names `run_id`, and Routing
/// names the runner and its run for a hold that it places. A runner that isn't
/// known here makes an ordinary request, so its `run` is taken out. Otherwise
/// a strict repeat would differ from what is saved about the first request.
pub(super) fn requested(
    ask: &mut VerdictAsk,
    module: &str,
) -> Result<Option<RunIdentity>, (String, String)> {
    let (placed_for, step_of, credential) = match ask {
        VerdictAsk::Priced(ask) => (&mut ask.run, &ask.run_id, &ask.credential_id),
        VerdictAsk::Unpriced(ask) => (&mut ask.run, &ask.run_id, &ask.credential_id),
        _ => return Ok(None),
    };
    if placed_for.is_some() && module != ROUTING_MODULE {
        return Err(malformed("run"));
    }
    if credential.as_ref().is_none_or(String::is_empty) {
        *placed_for = None;
        return Ok(None);
    }
    if let Some(run) = placed_for {
        let named = identity(&run.runner, run.run_id.clone());
        if named.is_none() {
            *placed_for = None;
        }
        return Ok(named);
    }
    Ok(step_of.clone().and_then(|id| identity(module, id)))
}

pub(super) fn conflicting_owner(request: &Ask, owner: &HoldOwner) -> bool {
    fn differs(supplied: &Option<String>, saved: &Option<String>) -> bool {
        supplied.is_some() && supplied != saved
    }
    differs(&request.agent_id, &owner.agent_id) || differs(&request.project_id, &owner.project_id)
}

pub(super) struct ExistingTarget {
    pub(super) placement: PlacementId,
    released_at_ms: Option<i64>,
}

impl From<&Hold> for ExistingTarget {
    fn from(hold: &Hold) -> Self {
        Self {
            placement: hold.placement_id(),
            released_at_ms: hold.released_at_ms(),
        }
    }
}

pub(super) struct FirstProjection {
    pub(super) after: u64,
    pub(super) target_counted: i128,
}

impl Published {
    pub(super) fn new_run_binding(
        &self,
        request: &Ask,
        existing: Option<&Hold>,
        first: &SpendLimit,
        periods: BudgetPeriods,
    ) -> Result<Option<RunBinding>, String> {
        let Some(run) = request.run.as_ref() else {
            return Ok(None);
        };
        let ordinal = existing
            .map_or(0, Hold::last_run_ordinal)
            .checked_add(1)
            .ok_or("run increment ordinal out of range")?;
        let newest_priced_ms = existing
            .and_then(|hold| self.matched.get(hold.request_id()))
            .and_then(|matched| matched.newest_priced_ms);
        Ok(Some(RunBinding {
            run: run.clone(),
            newest_priced_ms,
            limit: limit_key(first, periods),
            counted_nanos: first.spent_nanos,
            resets_at_ms: i64::try_from(first.resets_at_ms).map_err(|error| error.to_string())?,
            ordinal,
        }))
    }

    pub(super) fn deferred_run_refusal(
        &self,
        request: &Ask,
        card: &BudgetCard,
        now: i64,
    ) -> Result<Verdict, String> {
        let configured = ConfiguredLimit::from_key(&card.limit)?;
        let periods = BudgetPeriods::at(now, self.zone.zone());
        let spent = periods.map_or(0, |periods| {
            self.counted_for_unsynced_refusal(&configured, periods, now)
        });
        let saved_period = BudgetPeriods::at(card.limit.period_start_ms, self.zone.zone());
        let mut limit = configured.wire(saved_period, spent);
        if let Some(reset) = card
            .saved_run_reset()
            .and_then(|reset| u64::try_from(reset).ok())
        {
            limit.resets_at_ms = reset;
        }
        // A missing computer identity is not a missing bill. Do not promise
        // that adding up the charges could prove ownership of this approval.
        if self.fleet.own().is_none() {
            return Ok(Verdict::Refuse { limit });
        }
        Ok(request.unsettled(limit))
    }

    pub(super) fn attach_run_draft(
        &mut self,
        budget: &BudgetState,
        card: &mut BudgetCard,
        request: &Ask,
        target: Option<&ExistingTarget>,
        crossing: Option<FirstProjection>,
        resets_at_ms: u64,
    ) {
        let (Some(run), Some(computer)) = (&request.run, self.fleet.own()) else {
            return;
        };
        let computer = computer.as_str().to_owned();
        let asked_by_runner = card
            .filing_request
            .as_ref()
            .is_some_and(|request| request.spender_module == run.runner.as_str());
        let question = crossing
            .filter(|_| request.run_retry.as_ref().is_none_or(|retry| retry.proved))
            .and_then(|crossing| {
                self.run_question(budget, card, request, target, run, &computer, crossing)
            });
        let target_proof = target.map_or_else(
            || CardTarget::New {
                highest_issued_incarnation: self.ledger.holds.highest_incarnation(),
            },
            |target| CardTarget::Existing {
                placement: target.placement.clone(),
                released_at_ms: target.released_at_ms,
            },
        );
        if card.proof.is_absent() {
            card.proof = SavedField::Valid(CardProof::default());
        }
        let proof = card.proof.as_mut().expect("new card proof is readable");
        proof.target = SavedField::Valid(target_proof);
        // A question holds no runner. If another module asked, the mark says whose
        // run it is.
        if question.is_none() || !asked_by_runner {
            proof.run_mark = SavedField::Valid(RunMark {
                run: run.clone(),
                computer,
                resets_at_ms: i64::try_from(resets_at_ms).ok(),
            });
        }
        if let Some(question) = question {
            proof.participants = SavedField::Valid(
                self.ledger
                    .holds
                    .placements()
                    .filter(|hold| {
                        hold.binds_run(run)
                            || target.is_some_and(|t| hold.placement_id() == t.placement)
                    })
                    .map(|hold| CardParticipant {
                        placement: hold.placement_id(),
                        last_ordinal: hold.last_run_ordinal(),
                        join: None,
                    })
                    .collect(),
            );
            card.filing_request
                .as_mut()
                .expect("new filing request")
                .run = SavedField::Valid(question);
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn run_question(
        &mut self,
        budget: &BudgetState,
        card: &BudgetCard,
        request: &Ask,
        target: Option<&ExistingTarget>,
        run: &RunIdentity,
        computer: &str,
        crossing: FirstProjection,
    ) -> Option<RunQuestion> {
        if !card.require_presence
            || !card.further_limits.is_empty()
            || request.covers_run()
            || card.limit.limit_nanos <= 0
            || (card.limit.scope == "sign_in"
                && card.credential_id.as_ref() != Some(&card.limit.scope_id))
        {
            return None;
        }
        let step_quote = request.max_cost_nanos.unwrap_or(request.estimate?);
        if step_quote == 0 {
            return None;
        }
        let counted = u64::try_from(card.counted_nanos).ok()?;
        if !card
            .filing_request
            .as_ref()?
            .balance
            .is_some_and(|balance| balance.accounts_for(card.counted_nanos))
        {
            return None;
        }
        let now = card.created_at_ms;
        let periods = self.current_totals(now)?.periods;
        let resets_at_ms = if card.limit.period_kind == "day" {
            periods.day
        } else {
            periods.month
        }
        .resets_at_ms;
        let projection = budget
            .project_run(
                self,
                RunCheck {
                    run,
                    limit: &card.limit,
                    participants: None,
                    target: target.map(|t| &t.placement),
                    target_reserved: crossing.target_counted,
                    step_nanos: 0,
                    ordinary_total: i128::from(counted),
                    now,
                },
            )
            .ok()?;
        let limit = u64::try_from(card.limit.limit_nanos).ok()?;
        let (extra_nanos, reusable) = match offer(
            limit,
            counted,
            projection.run_nanos,
            crossing.after,
            step_quote,
        ) {
            Offer::Once { extra } => (extra, false),
            Offer::Run(terms) => (terms.extra(), true),
        };
        Some(RunQuestion {
            run_id: run.run_id.clone(),
            computer: computer.into(),
            resets_at_ms,
            run_counted_nanos: projection.run_nanos,
            projected_nanos: crossing.after,
            extra_nanos,
            reusable,
        })
    }
}
