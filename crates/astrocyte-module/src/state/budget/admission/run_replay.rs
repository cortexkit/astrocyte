use astrocyte_core::budget_holds::store::CardTarget;

use super::super::match_index::MatchState;
use super::run_permission::Retry;
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Recheck {
    No,
    LostCard,
    BoundIncrement,
}

pub(super) enum PauseLookup<'a> {
    NotPaused,
    CheckPlacementCard,
    ReplayBlocked(&'a BudgetCard),
    Hold(&'a Hold),
}

fn differs(supplied: Option<&str>, saved: Option<&str>) -> bool {
    supplied.is_some() && supplied != saved
}

fn conflicts(
    request: &Ask,
    spender: &str,
    run: &RunIdentity,
    owner: &HoldOwner,
    key: Option<&str>,
    hold_id: Option<&str>,
) -> bool {
    spender != run.runner.as_str()
        || differs(request.stated_run.as_deref(), Some(&run.run_id))
        || differs(
            request.credential_id.as_deref().filter(|id| !id.is_empty()),
            key,
        )
        || differs(request.hold_id.as_deref(), hold_id)
        || run::conflicting_owner(request, owner)
}

impl Published {
    pub(super) fn pause_lookup(
        &self,
        settings: &SpendLimits,
        request: &Ask,
        now: i64,
    ) -> PauseLookup<'_> {
        if request.kind != Kind::Model
            || request.estimate != Some(0)
            || request.max_cost_nanos.is_some_and(|max| max != 0)
            || request.card.is_some_and(|card| card != CardPolicy::Never)
            || request.hold_id.is_some()
            || request.credential_id.is_some()
            || request.stated_run.is_some()
            || request.est_covers.is_some()
        {
            return PauseLookup::NotPaused;
        }
        let Some(hold) = self.ledger.holds.by_request(&request.request_id) else {
            return PauseLookup::NotPaused;
        };
        if run::conflicting_owner(request, hold.owner()) {
            return PauseLookup::NotPaused;
        }
        let periods = BudgetPeriods::at(now, self.zone.zone());
        let paused = self.ledger.run_cards_targeting(hold).any(|card| {
            if cards::expired_run_question(card, now) || self.run_card_target(card).is_none() {
                return false;
            }
            let mut sign_ins = hold.sign_ins();
            sign_ins.extend(card.credential_id.as_deref());
            self.run_card_limits_current(card, settings, hold.owner(), sign_ins, periods)
        });
        if !paused {
            return PauseLookup::NotPaused;
        }

        // A question on the placement ID can decide the lookup, but the step's
        // question only pins its target. It is never consumed by this lookup.
        if let Some(card) = self.ledger.active_card(&request.request_id) {
            if card.state == "timed_out"
                || (cards::refused(&card.state) && self.same_challenge(card, settings, now))
            {
                return PauseLookup::ReplayBlocked(card);
            }
            if card.is_outstanding()
                && (BudgetLedger::is_marked_placement_card(card)
                    || hold.is_released()
                    || !hold.is_open(now))
            {
                return PauseLookup::CheckPlacementCard;
            }
        }
        PauseLookup::Hold(hold)
    }

    pub(super) fn prepare_run_retry(
        &mut self,
        settings: &SpendLimits,
        request: &mut Ask,
        terms: &mut Option<RequestTerms>,
        spender: &str,
        now: i64,
    ) -> Result<Option<Verdict>, String> {
        let Some(card) = self.ledger.run_card(&request.request_id).cloned() else {
            return Ok(None);
        };
        if cards::refused(&card.state) {
            if card.state == "timed_out" || self.same_challenge(&card, settings, now) {
                return self
                    .replay_blocked_card(&card, request, settings, now)
                    .map(Some);
            }
            self.ledger.abandon_card(card, now);
            return Ok(None);
        }
        if !request.run_permissions {
            self.ledger.expire_run_request(&request.request_id, now);
            let Some(card) = self.ledger.run_card(&request.request_id) else {
                return Ok(None);
            };
            if card.state == "approved" {
                return self.deferred_run_refusal(card, now).map(Some);
            }
            return self
                .replay_blocked_card(card, request, settings, now)
                .map(Some);
        }

        let Some((run, computer)) = card.named_run() else {
            return Ok(None);
        };
        let Some(existing) = self.run_card_target(&card) else {
            self.ledger.abandon_card(card, now);
            request.run_recheck = Recheck::LostCard;
            return Ok(None);
        };
        let owner = HoldOwner {
            agent_id: card.agent_id.clone(),
            project_id: card.project_id.clone(),
            credential_id: card.credential_id.clone(),
        };
        let mut sign_ins = existing.map_or_else(BTreeSet::new, Hold::sign_ins);
        sign_ins.extend(card.credential_id.as_deref());
        let periods = BudgetPeriods::at(now, self.zone.zone());
        let valid = self.run_card_limits_current(&card, settings, &owner, sign_ins, periods)
            && self.fleet.own().is_none_or(|id| id.as_str() == computer);
        let expired = cards::expired_run_question(&card, now);
        if card.state == "pending" {
            if expired {
                let mut timed_out = card;
                timed_out.state = "timed_out".into();
                self.ledger.stage_card(timed_out.clone(), now);
                return self
                    .replay_blocked_card(&timed_out, request, settings, now)
                    .map(Some);
            }
            if !valid {
                self.ledger.abandon_card(card, now);
                return Ok(None);
            }
        }
        if valid
            && !expired
            && conflicts(
                request,
                spender,
                &run,
                &owner,
                card.credential_id.as_deref(),
                card.hold_id.as_deref(),
            )
        {
            let limit = ConfiguredLimit::from_key(&card.limit)?;
            return Ok(Some(saved_refusal(
                &limit,
                periods,
                card.counted_nanos,
                card.saved_run_reset(),
            )));
        }
        if card.state == "pending" {
            return self
                .replay_blocked_card(&card, request, settings, now)
                .map(Some);
        }

        let saved_terms = card
            .media_context
            .as_ref()
            .map(|context| &context.terms)
            .or_else(|| card.original_placement_terms());
        // The retry proves it still has the quote by supplying its fields.
        // Only the saved amounts can authorize or reserve spending.
        let has_quote = (card.estimate().is_none() || request.estimate.is_some())
            && saved_terms.is_none_or(|terms| {
                (terms.max_cost_nanos.is_none() || request.max_cost_nanos.is_some())
                    && (terms.est_covers.is_none() || request.est_covers.is_some())
            });
        let proved = request.kind == Kind::Model
            && has_quote
            && request.run.as_ref() == Some(&run)
            && self.fleet.own().is_some_and(|id| id.as_str() == computer)
            && request.credential_id == card.credential_id
            && request.hold_id == card.hold_id
            && !run::conflicting_owner(request, &owner)
            && (existing.is_some()
                || (request.agent_id == card.agent_id && request.project_id == card.project_id));
        // The card still targets its original placement or extension. If its
        // answer has to be abandoned, recheck the card's saved target and quote.
        // An omitted hold_id does not turn an extension into a new placement.
        request.kind = Kind::Model;
        request.run = Some(run);
        request.hold_id.clone_from(&card.hold_id);
        request.agent_id.clone_from(&card.agent_id);
        request.project_id.clone_from(&card.project_id);
        request.credential_id.clone_from(&card.credential_id);
        request.placement_terms = card.original_placement_terms().cloned();
        *terms = card
            .media_context
            .as_ref()
            .map(|context| context.terms.clone());
        request.estimate = card.estimate().and_then(|n| u64::try_from(n).ok());
        request.max_cost_nanos = terms.as_ref().and_then(|terms| terms.max_cost_nanos);
        request.est_covers = terms
            .as_ref()
            .filter(|terms| terms.covers_run())
            .map(|_| EstCovers::Run);
        request.media = None;
        let approved = valid && !expired;
        if !approved {
            self.ledger.abandon_card(card.clone(), now);
        }
        request.run_retry = Some(Box::new(Retry {
            card,
            proved,
            approved,
        }));
        Ok(None)
    }

    /// Outer None is a lost target. Inner None is an intact new placement.
    fn run_card_target(&self, card: &BudgetCard) -> Option<Option<&Hold>> {
        match card.proof.as_ref()?.target.as_ref()? {
            CardTarget::Existing {
                placement,
                released_at_ms,
            } => self
                .ledger
                .holds
                .by_request(&placement.request_id)
                .filter(|hold| hold.placement_id() == *placement)
                .filter(|hold| {
                    hold.released_at_ms().is_none() || hold.released_at_ms() == *released_at_ms
                })
                .map(Some),
            CardTarget::New {
                highest_issued_incarnation,
            } => {
                let taken = card
                    .hold_id
                    .as_deref()
                    .and_then(|id| self.ledger.holds.by_hold_id(id))
                    .is_some_and(|hold| hold.incarnation() > *highest_issued_incarnation);
                (!taken).then_some(None)
            }
        }
    }

    fn run_card_limits_current(
        &self,
        card: &BudgetCard,
        settings: &SpendLimits,
        owner: &HoldOwner,
        sign_ins: BTreeSet<&str>,
        periods: Option<BudgetPeriods>,
    ) -> bool {
        let Some(periods) = periods else { return false };
        if settings.at_limit != AtLimit::Card {
            return false;
        }
        let limits = configured_limits(settings, owner, sign_ins);
        let wire: Vec<_> = limits
            .iter()
            .map(|limit| limit.wire(Some(periods), 0))
            .collect();
        wire.iter().any(|limit| {
            limit_key(limit, periods) == card.limit
                && card
                    .saved_run_reset()
                    .is_none_or(|reset| u64::try_from(reset).ok() == Some(limit.resets_at_ms))
        }) && card.further_limits.iter().all(|saved| {
            wire.iter()
                .any(|limit| cards::names_limit(std::slice::from_ref(saved), limit))
        })
    }

    pub(super) fn replay_bound_increment(
        &self,
        settings: &SpendLimits,
        request: &mut Ask,
        spender: &str,
        now: i64,
    ) -> Result<Option<Verdict>, String> {
        if self
            .ledger
            .active_card(&request.request_id)
            .is_some_and(|card| {
                (card.is_outstanding() && BudgetLedger::is_marked_placement_card(card))
                    || card.state == "timed_out"
                    || (cards::refused(&card.state) && self.same_challenge(card, settings, now))
            })
        {
            return Ok(None);
        }
        let Some(hold) = self.ledger.holds.by_increment(&request.request_id) else {
            return Ok(None);
        };
        let Some(binding) = hold
            .terms(&request.request_id)
            .and_then(|terms| terms.run_binding.as_ref())
        else {
            return Ok(None);
        };
        let placement = hold.request_id() == request.request_id;
        let open = hold.is_open(now) && !hold.is_released();
        let state = self.matched.state(hold.request_id());
        if placement && !open && state == MatchState::Unrecorded && request.hold_id.is_none() {
            request.run_recheck = Recheck::BoundIncrement;
            return Ok(None);
        }
        let saved_key = hold.increment_credential(&request.request_id);
        if conflicts(
            request,
            spender,
            &binding.run,
            hold.owner(),
            saved_key,
            Some(hold.hold_id()),
        ) {
            let limit = ConfiguredLimit::from_key(&binding.limit)?;
            let periods = BudgetPeriods::at(now, self.zone.zone());
            return Ok(Some(saved_refusal(
                &limit,
                periods,
                i64::try_from(binding.counted_nanos).unwrap_or_default(),
                Some(binding.resets_at_ms),
            )));
        }
        if open || state == MatchState::Matched || (hold.is_released() && request.hold_id.is_some())
        {
            return Ok(Some(granted(hold)));
        }
        if state == MatchState::Unknown {
            let key = request.credential_id.as_deref().filter(|id| !id.is_empty());
            return Ok(Some(self.unknown_lapsed_replay(settings, key, hold, now)));
        }
        if placement && request.hold_id.is_some() {
            request.agent_id = request
                .agent_id
                .take()
                .or_else(|| hold.owner().agent_id.clone());
            request.project_id = request
                .project_id
                .take()
                .or_else(|| hold.owner().project_id.clone());
        }
        // A committed correction can remove the last metered link before
        // the next budget pass removes its amount from reservation accounting.
        request.run_recheck = Recheck::BoundIncrement;
        Ok(None)
    }

    pub(super) fn unknown_lapsed_replay(
        &self,
        settings: &SpendLimits,
        key: Option<&str>,
        hold: &Hold,
        now: i64,
    ) -> Verdict {
        let mut sign_ins = hold.sign_ins();
        sign_ins.extend(key);
        let limits = configured_limits(settings, hold.owner(), sign_ins);
        limits.first().map_or_else(Verdict::allow, |limit| {
            let periods = BudgetPeriods::at(now, self.zone.zone());
            let spent = periods.map_or(0, |p| self.counted_for_unsynced_refusal(limit, p, now));
            Verdict::Refuse {
                limit: limit.wire(periods, spent),
            }
        })
    }
}

fn saved_refusal(
    limit: &ConfiguredLimit,
    periods: Option<BudgetPeriods>,
    counted: i64,
    reset: Option<i64>,
) -> Verdict {
    let mut limit = limit.wire(periods, u64::try_from(counted).unwrap_or_default());
    if let Some(reset) = reset.and_then(|reset| u64::try_from(reset).ok()) {
        limit.resets_at_ms = reset;
    }
    Verdict::Refuse { limit }
}
