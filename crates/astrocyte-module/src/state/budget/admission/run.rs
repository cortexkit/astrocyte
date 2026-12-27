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

pub(super) fn requested(ask: &VerdictAsk, module: &str) -> Option<RunIdentity> {
    let (run, credential) = match ask {
        VerdictAsk::Priced(ask) => (&ask.run_id, &ask.credential_id),
        VerdictAsk::Unpriced(ask) => (&ask.run_id, &ask.credential_id),
        _ => return None,
    };
    credential.as_ref().filter(|id| !id.is_empty())?;
    identity(module, run.clone()?)
}

pub(super) fn conflicting_owner(request: &Ask, owner: &HoldOwner) -> bool {
    fn differs(supplied: &Option<String>, saved: &Option<String>) -> bool {
        supplied.is_some() && supplied != saved
    }
    differs(&request.agent_id, &owner.agent_id) || differs(&request.project_id, &owner.project_id)
}

pub(super) struct ExistingTarget {
    placement: PlacementId,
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

    pub(super) fn replay_run_card(
        &mut self,
        settings: &SpendLimits,
        request: &Ask,
        now: i64,
    ) -> Result<Option<Verdict>, (String, String)> {
        let Some(card) = self.ledger.run_card(&request.request_id) else {
            return Ok(None);
        };
        // A saved answer must never pass through ordinary approval replay.
        // Until claim checks the frozen ceilings, only pending replay and
        // non-spending refusals are safe here, even on the right computer.
        if card.state == "approved" {
            let unsynced =
                settings.when_unreachable == WhenUnreachable::Stop && !self.fleet.synced(now);
            if unsynced || self.current_totals(now).is_none() {
                let owner = HoldOwner {
                    agent_id: card.agent_id.clone(),
                    project_id: card.project_id.clone(),
                    credential_id: card.credential_id.clone(),
                };
                let mut sign_ins = self
                    .ledger
                    .holds
                    .by_request(&card.hold_request_id)
                    .map_or_else(BTreeSet::new, Hold::sign_ins);
                sign_ins.extend(card.credential_id.as_deref());
                if let Some(first) = configured_limits(settings, &owner, sign_ins).first() {
                    let periods = BudgetPeriods::at(now, self.zone.zone());
                    let refusal = if unsynced {
                        let spent =
                            periods.map_or(0, |p| self.counted_for_unsynced_refusal(first, p, now));
                        refuse_totals_unsynced(first.wire(periods, spent))
                    } else {
                        Verdict::Refuse {
                            limit: first.wire(periods, 0),
                        }
                    };
                    return Ok(Some(refusal));
                }
            }
            return self
                .deferred_run_refusal(card, now)
                .map(Some)
                .map_err(internal);
        }
        if card.state == "pending"
            || card.state == "timed_out"
            || (cards::refused(&card.state) && self.same_challenge(card, settings, now))
        {
            return self
                .replay_blocked_card(card, request, settings, now)
                .map(Some)
                .map_err(internal);
        }
        // A refusal that no longer applies must not compete with the new
        // question on reload. Card IDs are opaque, not a time ordering.
        if cards::refused(&card.state) {
            self.ledger.abandon_card(card.clone(), now);
        }
        Ok(None)
    }

    fn deferred_run_refusal(&self, card: &BudgetCard, now: i64) -> Result<Verdict, String> {
        let configured = ConfiguredLimit::from_key(&card.limit)?;
        let periods = BudgetPeriods::at(now, self.zone.zone());
        let spent = periods.map_or(0, |periods| {
            self.counted_for_unsynced_refusal(&configured, periods, now)
        });
        let saved_period = BudgetPeriods::at(card.limit.period_start_ms, self.zone.zone());
        let mut limit = configured.wire(saved_period, spent);
        if let Some(reset) = card
            .filing_request
            .as_ref()
            .and_then(|file| file.run.as_ref())
            .and_then(|question| u64::try_from(question.resets_at_ms).ok())
        {
            limit.resets_at_ms = reset;
        }
        Ok(Verdict::Refuse { limit })
    }

    pub(super) fn attach_run_draft(
        &mut self,
        budget: &BudgetState,
        card: &mut BudgetCard,
        request: &Ask,
        target: Option<&ExistingTarget>,
        crossing: Option<FirstProjection>,
    ) {
        let (Some(run), Some(computer)) = (&request.run, self.fleet.own()) else {
            return;
        };
        let computer = computer.as_str().to_owned();
        let question = crossing.and_then(|crossing| {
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
        } else {
            proof.run_mark = SavedField::Valid(RunMark {
                run: run.clone(),
                computer,
            });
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
        let estimate = request
            .estimate?
            .max(request.max_cost_nanos.unwrap_or_default());
        if estimate == 0 {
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
            estimate,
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

    /// Find a grant in scope without using its permission. When two runs have
    /// used the same hold, its spend cannot be split between them, even if the
    /// step being checked now is on another hold.
    pub(super) fn defer_run_grant(
        &mut self,
        request: &Ask,
        owner: &HoldOwner,
        target: Option<&ExistingTarget>,
        (configured, crossed): (&[ConfiguredLimit], &[SpendLimit]),
        periods: BudgetPeriods,
        now: i64,
    ) -> Result<Option<Verdict>, String> {
        let Some(run) = request
            .run
            .as_ref()
            .filter(|_| request.estimate.is_some() && !request.covers_run())
        else {
            return Ok(None);
        };
        let grants: Vec<_> = self
            .ledger
            .cards_for_run(run)
            .filter(|card| {
                card.first_use().is_some()
                    && card.credential_id == request.credential_id
                    && card.agent_id == owner.agent_id
                    && card.project_id == owner.project_id
                    && configured.iter().any(|limit| {
                        let limit = limit.wire(Some(periods), 0);
                        limit_key(&limit, periods) == card.limit
                            && card
                                .filing_request
                                .as_ref()
                                .and_then(|f| f.run.as_ref())
                                .is_some_and(|q| {
                                    u64::try_from(q.resets_at_ms).ok() == Some(limit.resets_at_ms)
                                })
                    })
            })
            .cloned()
            .collect();
        for card in grants {
            let temporary = self.fleet.own().is_none()
                || !self.matched.pass_succeeded()
                || self.matched.repair_needed();
            if !temporary
                && self.ledger.holds.placements().any(|hold| {
                    hold.excludes_run(run)
                        && (hold.binds_run(run)
                            || target.is_some_and(|target| target.placement == hold.placement_id())
                            || card
                                .proof
                                .as_ref()
                                .and_then(|p| p.participants.as_ref())
                                .is_some_and(|ps| {
                                    ps.iter().any(|p| p.placement == hold.placement_id())
                                }))
                })
            {
                self.ledger.abandon_card(card, now);
                continue;
            }
            if crossed
                .iter()
                .any(|limit| limit_key(limit, periods) == card.limit)
            {
                return self.deferred_run_refusal(&card, now).map(Some);
            }
        }
        Ok(None)
    }
}
