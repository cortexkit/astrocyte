use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};

use astrocyte_core::budget_holds::{
    store::{BudgetCard, CardBalance, CardContext, CardFilingRequest, CardProof, LimitKey},
    AllowanceGrant, Hold, HoldOwner, Increment, Lapsed, RequestTerms, ReservationAmounts,
    ReservedSpend, RunBinding, RunIdentity, SavedField, ROUTING_MODULE,
};
use astrocyte_core::budget_totals::{BudgetTotals, Scope};
use astrocyte_core::verdict::project_spend;
use cortexkit_role_budget::{
    is_wire_id, ApprovalCard, CardPolicy, EstCovers, Kind, MediaSpend, Period, RefuseReason,
    ReleaseRequest, Scope as WireScope, SpendLimit, Verdict, VerdictAsk, VerdictReply, MAX_NANOS,
};
use serde_json::json;

use super::{
    cards, fleet::LocalSpend, media, mirror::limit_key, BudgetLedger, BudgetPeriods, BudgetState,
    Published, SharedState,
};
use crate::config::{AtLimit, PeriodLimits, SpendLimits, WhenUnreachable};

mod media_admission;
mod projection;
mod run;
mod run_lifecycle;
mod run_permission;
mod run_replay;
mod strict;

use projection::{Crossings, LimitCrossing, RunLimitProjection};
use run_permission::Permission;
use run_replay::PauseLookup;

/// Why a request is refused whose own card the person answered with no.
const DECLINED: &str = "declined";

type VerdictResult = Result<Verdict, (String, String)>;

fn malformed(field: &str) -> (String, String) {
    (
        cortexkit_role_budget::MALFORMED.to_owned(),
        field.to_owned(),
    )
}

fn internal(error: String) -> (String, String) {
    ("internal".to_owned(), error)
}

/// A decoded `budget.verdict`. `estimate` is `None` when the spender couldn't
/// know the price; nothing may read that as zero, which means free.
#[derive(Clone)]
pub(super) struct Ask {
    pub(super) request_id: String,
    pub(super) kind: Kind,
    pub(super) estimate: Option<u64>,
    pub(super) max_cost_nanos: Option<u64>,
    pub(super) agent_id: Option<String>,
    pub(super) project_id: Option<String>,
    pub(super) credential_id: Option<String>,
    pub(super) hold_id: Option<String>,
    pub(super) media: Option<MediaSpend>,
    pub(super) card: Option<CardPolicy>,
    pub(super) est_covers: Option<EstCovers>,
    run: Option<RunIdentity>,
    stated_run: Option<String>,
    run_retry: Option<Box<run_permission::Retry>>,
    run_recheck: run_replay::Recheck,
    activate_run: bool,
    binding: Option<RunBinding>,
    placement_terms: Option<RequestTerms>,
    replaces_lapsed: bool,
    // This belongs to the calling route, never to saved terms or an earlier retry.
    can_wait: bool,
}

impl Ask {
    fn unsettled(&self, legacy: SpendLimit) -> Verdict {
        if self.can_wait {
            wait_for_spending()
        } else {
            Verdict::Refuse { limit: legacy }
        }
    }

    fn covers_run(&self) -> bool {
        self.est_covers == Some(EstCovers::Run)
    }
}

impl TryFrom<VerdictAsk> for Ask {
    type Error = (String, String);

    fn try_from(ask: VerdictAsk) -> Result<Self, Self::Error> {
        Ok(match ask {
            VerdictAsk::Priced(request) => Self {
                request_id: request.request_id,
                kind: request.kind,
                estimate: Some(request.est_cost_nanos),
                max_cost_nanos: request.max_cost_nanos,
                agent_id: request.agent_id,
                project_id: request.project_id,
                credential_id: request.credential_id,
                hold_id: request.hold_id,
                media: request.media,
                card: request.card,
                est_covers: request.est_covers,
                run: None,
                stated_run: request.run_id,
                run_retry: None,
                run_recheck: run_replay::Recheck::No,
                activate_run: false,
                binding: None,
                placement_terms: None,
                replaces_lapsed: false,
                can_wait: false,
            },
            VerdictAsk::Unpriced(request) => Self {
                request_id: request.request_id,
                kind: request.kind,
                estimate: None,
                max_cost_nanos: None,
                agent_id: request.agent_id,
                project_id: request.project_id,
                credential_id: request.credential_id,
                hold_id: request.hold_id,
                media: None,
                card: request.card,
                est_covers: None,
                run: None,
                stated_run: request.run_id,
                run_retry: None,
                run_recheck: run_replay::Recheck::No,
                activate_run: false,
                binding: None,
                placement_terms: None,
                replaces_lapsed: false,
                can_wait: false,
            },
            _ => return Err(malformed("params")),
        })
    }
}

impl SharedState {
    #[cfg(test)]
    pub(crate) fn budget_verdict(
        &self,
        ask: VerdictAsk,
        spender_module: &str,
        now: i64,
    ) -> Result<VerdictReply, (String, String)> {
        self.budget_verdict_with_clock(ask, spender_module, false, || now)
            .map(|(reply, _)| reply)
    }

    pub(crate) fn budget_verdict_with_clock(
        &self,
        ask: VerdictAsk,
        spender_module: &str,
        can_wait: bool,
        clock: impl FnOnce() -> i64,
    ) -> Result<(VerdictReply, bool), (String, String)> {
        let result = self.check_spending(ask, spender_module, can_wait, clock)?;
        if matches!(result.0.verdict, Verdict::Wait { .. }) {
            // The next regular pass can be a full 30 seconds away. Ask for a
            // refresh without holding the ledger lock or waiting on the store.
            self.0.budget.request_catch_up(std::time::Instant::now());
        }
        Ok(result)
    }

    fn check_spending(
        &self,
        mut ask: VerdictAsk,
        spender_module: &str,
        can_wait: bool,
        clock: impl FnOnce() -> i64,
    ) -> Result<(VerdictReply, bool), (String, String)> {
        let run = run::requested(&mut ask, spender_module)?;
        let strict = strict::requested(&ask, spender_module)?;
        let strict_ask = strict.then(|| ask.clone());
        let placed_for = run.clone().filter(|_| spender_module == ROUTING_MODULE);
        let mut request = Ask::try_from(ask)?;
        request.can_wait = can_wait;
        // A placement for zero asks nobody anything, whatever it names. It needs no
        // approval, so the run joins the hold only at a step that costs something.
        let free = request.estimate == Some(0);
        request.run = run.filter(|_| placed_for.is_none() || !free);
        if request.kind == Kind::Model {
            request.placement_terms = Some(strict::original_terms(
                &request,
                spender_module,
                strict,
                placed_for,
            ));
        }
        let mut terms = media::request_terms(&request);
        let mut clock = Some(clock);
        let media_now = if let Some(terms) = terms
            .as_mut()
            .filter(|terms| terms.alfonso_kind().is_some())
        {
            let now = clock.take().expect("clock not yet read")();
            terms.workspace_id = self
                .media_workspace(request.project_id.as_deref(), now)
                .map_err(internal)?;
            Some(now)
        } else {
            None
        };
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
        if published.ledger.is_closed() {
            return Err(internal("the budget ledger is closed".into()));
        }
        let now = media_now.unwrap_or_else(|| clock.expect("clock not yet read")());
        // A competing request must see the grant as soon as its limit check finishes.
        let settings = &desired.config.spend_limits;
        // Take this from the same view as the decision, even on an early replay.
        // The spender remembers whether *any* request of this kind could be limited.
        let limited = desired.limits.for_kind(request.kind);
        if request
            .hold_id
            .as_deref()
            .and_then(|id| published.ledger.holds.by_hold_id(id))
            .and_then(Hold::placement_terms)
            .and_then(RequestTerms::alfonso_kind)
            .is_some()
        {
            return Err(malformed("hold_id"));
        }
        let mut check_placement_card = false;
        if let Some(ask) = strict_ask.as_ref() {
            if let Some(verdict) =
                published.strict_replay(settings, &request, ask, spender_module, now)?
            {
                return Ok((VerdictReply::new(verdict), limited));
            }
        }
        // A strict repeat that gets here asks for no more than its card said. Only
        // a card about a run that Routing named can be one of its own.
        if !strict
            || published
                .ledger
                .run_card(&request.request_id)
                .is_some_and(BudgetCard::names_run_for_routing)
        {
            if let Some(verdict) = published
                .prepare_run_retry(
                    settings,
                    &mut request,
                    &mut terms,
                    (spender_module, strict),
                    now,
                )
                .map_err(internal)?
            {
                return Ok((published.with_card_reply(verdict), limited));
            }
        }
        if !strict && request.run_retry.is_none() && request.run_recheck == run_replay::Recheck::No
        {
            match published.pause_lookup(settings, &request, now) {
                PauseLookup::Hold(hold) => return Ok((VerdictReply::new(granted(hold)), limited)),
                PauseLookup::ReplayBlocked(card) => {
                    let verdict = published
                        .replay_blocked_card(card, &request, settings, now)
                        .map_err(internal)?;
                    return Ok((published.with_card_reply(verdict), limited));
                }
                PauseLookup::CheckPlacementCard => check_placement_card = true,
                PauseLookup::NotPaused => {
                    if let Some(verdict) = published
                        .replay_bound_increment(settings, &mut request, spender_module, now)
                        .map_err(internal)?
                    {
                        return Ok((VerdictReply::new(verdict), limited));
                    }
                }
            }
        }
        // A spender that gave its hold back without spending asks again when its
        // plan changed, perhaps for another sign-in. The old hold is over, so
        // returning it would let the request pass unchecked. For two minutes it
        // still reserves its amount for usage that arrives late. That isn't waited
        // for: who asks again says that nothing was spent.
        if !strict
            && !check_placement_card
            && request.hold_id.is_none()
            && !published.matched.contains_key(&request.request_id)
            && !published.keeps_released_placement(&request.request_id)
        {
            let holds = &mut published.ledger.holds;
            let was_held = holds.by_request(&request.request_id).is_some();
            holds.forget_released(&request.request_id);
            if was_held && holds.by_request(&request.request_id).is_none() {
                published.ledger.note_change();
            }
        }
        let replacement = request
            .run_retry
            .as_ref()
            .is_some_and(|retry| retry.is_placement());
        let lapsed = published.take_lapsed(
            &mut request,
            now,
            strict || replacement || check_placement_card,
        );
        let reply = published.answer(
            &self.0.budget,
            settings,
            request,
            terms,
            spender_module,
            now,
        );
        if let Some(lapsed) = lapsed {
            if let Some(placement) = published.ledger.holds.settle_lapsed(lapsed) {
                published.ledger.stage_hold(&placement, now);
            }
        }
        reply.map(|answer| (answer, limited))
    }

    #[cfg(test)]
    pub(crate) fn budget_release(&self, hold_id: &str, now: i64) -> bool {
        self.budget_release_for_module(ReleaseRequest::new(hold_id), "unknown", now)
            .expect("release without a run ID is valid")
    }

    pub(crate) fn budget_release_for_module(
        &self,
        request: ReleaseRequest,
        spender_module: &str,
        now: i64,
    ) -> Result<bool, (String, String)> {
        request
            .validate()
            .map_err(|error| (error.code.to_owned(), error.field))?;
        let hold_id = &request.hold_id;
        self.with_budget_ledger_and_links(|ledger, matched| {
            if ledger.is_closed() {
                return None;
            }
            if let Some(run) = request
                .ended_run_id
                .and_then(|id| run::identity(spender_module, id))
            {
                ledger.abandon_run(&run, now);
            }
            let Some(hold) = ledger.holds.by_hold_id(hold_id) else {
                ledger.abandon_unplaced_run_cards(hold_id, spender_module, now);
                return Some(false);
            };
            let request_id = hold.request_id().to_owned();
            // An expired hold counts here, too: giving it back says that nothing used
            // it. Expiry alone doesn't, because its first call can still be running.
            let called = matched.known_link(&request_id);
            let used = hold.was_extended() || called;
            if request.nothing_sent && !called && hold.is_open(now) {
                ledger.holds.release_unused(hold_id, now);
                ledger.stage_hold(&request_id, now);
            } else if hold.is_open(now) && !hold.is_released() {
                ledger.holds.release(hold_id, now);
                ledger.stage_hold(&request_id, now);
            }
            ledger.abandon_open_cards(&request_id, hold_id, now);
            if !used {
                ledger.abandon_placement_approval(&request_id, now);
            }
            Some(true)
        })
        .ok_or_else(|| internal("the budget ledger is closed".into()))
    }
}

impl Published {
    /// A hold ends by itself after half an hour without a grant. It reserves nothing
    /// then, and other spending can have used its room. So if no call was matched to
    /// it, its question is a new one. A hold with a call was spent on, and its spender
    /// only asks for it again.
    fn take_lapsed(
        &mut self,
        request: &mut Ask,
        now: i64,
        force_placement: bool,
    ) -> Option<Lapsed> {
        let active = self.ledger.placement_check_card(&request.request_id);
        let fresh_card = active.is_some_and(|card| card.hold_id.is_none());
        let marked_replacement = active.is_some_and(|card| {
            card.is_outstanding() && BudgetLedger::is_marked_placement_card(card)
        });
        let keep_released = self.keeps_released_placement(&request.request_id);
        let holds = &mut self.ledger.holds;
        let hold = holds.by_increment(&request.request_id)?;
        let placement = hold.request_id() == request.request_id;
        let bound_recheck = request.run_recheck == run_replay::Recheck::BoundIncrement;
        let force_placement = force_placement || (bound_recheck && placement);
        // A late bill may match an older grant while its replacement is still
        // on a card. Keep attributing the bill, but do not replay the old grant.
        let superseded = (fresh_card || marked_replacement || force_placement) && placement;
        let matched = !bound_recheck && self.matched.contains_key(hold.request_id());
        if matched && !superseded {
            return None;
        }
        let released_to_recheck = !matched
            && placement
            && request.hold_id.is_none()
            && hold.is_released()
            && (hold.has_attribution_evidence() || keep_released);
        // A step that has lost its hold's ID still belongs to that hold.
        let step_of = (!placement).then(|| hold.hold_id().to_owned());
        let lapsed = holds.take_lapsed(
            &request.request_id,
            now,
            force_placement
                || marked_replacement
                || (superseded && hold.is_released())
                || released_to_recheck,
        )?;
        request.hold_id = request.hold_id.take().or(step_of);
        request.replaces_lapsed = placement && (superseded || request.hold_id.is_none());
        Some(lapsed)
    }

    fn keeps_released_placement(&self, request_id: &str) -> bool {
        self.ledger
            .active_card(request_id)
            .is_some_and(BudgetCard::is_strict_placement)
            || self
                .ledger
                .holds
                .by_request(request_id)
                .is_some_and(|hold| {
                    hold.has_attribution_evidence()
                        || hold
                            .placement_terms()
                            .is_some_and(RequestTerms::is_strict_placement)
                })
    }

    /// Answer a decoded question from its open hold or card, or judge it.
    fn answer(
        &mut self,
        budget: &BudgetState,
        settings: &SpendLimits,
        mut request: Ask,
        terms: Option<RequestTerms>,
        spender_module: &str,
        now: i64,
    ) -> Result<VerdictReply, (String, String)> {
        if let Some(hold) = self.ledger.holds.by_increment(&request.request_id) {
            if let Some(field) =
                media::differing_media_terms(hold.terms(&request.request_id), terms.as_ref())
            {
                return Err(malformed(field));
            }
            let named = request
                .credential_id
                .take_if(|id| !hold.sign_ins().contains(id.as_str()));
            if let (Kind::Media, Some(credential_id)) = (request.kind, named) {
                if !hold
                    .terms(&request.request_id)
                    .is_some_and(RequestTerms::is_media)
                {
                    return Err(malformed("kind"));
                }
                if hold.request_id() == request.request_id {
                    return self
                        .name_media_sign_in(settings, request, credential_id, spender_module, now)
                        .map(VerdictReply::new)
                        .map_err(internal);
                }
            }
            return Ok(VerdictReply::new(granted(hold)));
        }
        let saved_media = if let Some(card) = self.ledger.active_card(&request.request_id) {
            let saved_media =
                media::saved_card_media(card).map_err(|error| internal(error.into()))?;
            let saved = card.media_context.as_ref().map(|context| &context.terms);
            if let Some(field) = media::differing_media_terms(saved, terms.as_ref()) {
                return Err(malformed(field));
            }
            if media_admission::named_beside_card(&request, card).is_some()
                && !saved.is_some_and(RequestTerms::is_media)
            {
                return Err(malformed("kind"));
            }
            saved_media
        } else {
            None
        };
        if let Some(maximum) = terms.as_ref().and_then(|terms| terms.max_cost_nanos) {
            request.estimate = Some(maximum);
        }
        let verdict = match terms {
            Some(terms) if terms.alfonso_kind().is_some() => {
                self.media_verdict(settings, request, terms, saved_media, spender_module, now)
            }
            terms => self
                .verdict(budget, settings, request, terms, spender_module, now)
                .map_err(internal),
        }?;
        Ok(self.with_card_reply(verdict))
    }

    fn with_card_reply(&self, verdict: Verdict) -> VerdictReply {
        let (card_id, pending) = match &verdict {
            Verdict::Pending { card_id, .. } | Verdict::Ask { card_id, .. } => (card_id, true),
            Verdict::Declined { card_id, .. } => (card_id, false),
            _ => return VerdictReply::new(verdict),
        };
        let Some(card) = self.ledger.cards().get(card_id) else {
            return VerdictReply::new(verdict);
        };
        let mut reply = VerdictReply::new(verdict);
        if let Some(id) = card.elicitation_id.as_deref().filter(|id| is_wire_id(id)) {
            reply = reply.with_approval(ApprovalCard::new(id));
            if pending && card.state == "pending" {
                if let Some(expires_at_ms) = card.card_expires_at_ms {
                    reply = reply.with_card_expires_at_ms(expires_at_ms);
                }
            }
        }
        reply
    }

    fn verdict(
        &mut self,
        budget: &BudgetState,
        settings: &SpendLimits,
        mut request: Ask,
        mut terms: Option<RequestTerms>,
        spender_module: &str,
        now: i64,
    ) -> Result<Verdict, String> {
        let strict = request
            .placement_terms
            .as_ref()
            .is_some_and(RequestTerms::is_strict_placement);
        let mut active = self.ledger.active_card(&request.request_id).cloned();
        if let Some(card) = &active {
            if matches!(card.state.as_str(), "pending" | "timed_out")
                || (cards::refused(&card.state) && self.same_challenge(card, settings, now))
            {
                return self.replay_blocked_card(card, &request, settings, now);
            }
        }
        if settings.at_limit != AtLimit::Card {
            self.card_unavailable = false;
        }
        if active
            .as_ref()
            .is_some_and(|card| cards::refused(&card.state))
        {
            if let Some(card) = active.take() {
                self.ledger.abandon_card(card, now);
            }
        }
        let mut named = None;
        // An ordinary question still decides on its own terms. A retry cannot
        // use it to bind the request (or a replacement question) to a run.
        let saved_spender = if let (Some(card), Some(_)) = (&active, &request.run) {
            request.run = None;
            card.filing_request
                .as_ref()
                .map(|f| f.spender_module.clone())
        } else {
            None
        };
        let spender_module = saved_spender.as_deref().unwrap_or(spender_module);
        if let Some(run) = &request.run {
            let periods = BudgetPeriods::at(now, self.zone.zone());
            self.ledger.retire_stale_grants(run, settings, periods, now);
        }
        let existing = if let Some(card) = &active {
            named = media_admission::named_beside_card(&request, card);
            request.hold_id.clone_from(&card.hold_id);
            request.credential_id.clone_from(&card.credential_id);
            request.agent_id.clone_from(&card.agent_id);
            request.project_id.clone_from(&card.project_id);
            request.estimate = card
                .estimate()
                .map(u64::try_from)
                .transpose()
                .map_err(|error| error.to_string())?;
            // Reserve the first request's amount and coverage, not the terms
            // supplied when the spender asks for the approval's result.
            terms = card
                .media_context
                .as_ref()
                .map(|context| context.terms.clone());
            request.placement_terms = card.original_placement_terms().cloned();
            request.est_covers = terms
                .as_ref()
                .filter(|terms| terms.covers_run())
                .map(|_| EstCovers::Run);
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
        if existing.is_some() && run::conflicting_owner(&request, &owner) {
            request.run = None;
        }
        let old_sign_ins = existing.map_or_else(BTreeSet::new, Hold::sign_ins);
        let mut sign_ins = old_sign_ins.clone();
        sign_ins.extend(request.credential_id.as_deref());
        let limits = configured_limits(settings, &owner, sign_ins);
        let Some(first) = limits.first() else {
            let needs_hold = |id: &String| {
                self.allowances.keys.contains_key(id)
                    || settings
                        .sign_in
                        .get(id)
                        .is_some_and(|limits| !limits.is_empty())
            };
            // Without a hold we cannot distinguish a later key selection from
            // a new request. Only the latter may ask for approval. Keep the
            // first amount while a media job waits to choose its sign-in.
            let awaiting_key = request.kind == Kind::Media
                && request.hold_id.is_none()
                && request.credential_id.is_none()
                && settings.at_limit == AtLimit::Card
                && settings.sign_in.values().any(|limit| !limit.is_empty());
            if active.is_some()
                || awaiting_key
                || named
                    .as_ref()
                    .or(request.credential_id.as_ref())
                    .is_some_and(needs_hold)
            {
                let hold_id = existing.map(|hold| hold.hold_id().to_owned());
                return self.grant_with_named_key(
                    settings,
                    request,
                    named,
                    owner,
                    hold_id,
                    active,
                    terms,
                    spender_module,
                    now,
                );
            }
            return Ok(Verdict::allow());
        };

        let hold_id = existing.map(|hold| hold.hold_id().to_owned());
        // A new zero estimate needs no totals, unless it would reopen a whole
        // run and restore its unused reservation.
        let reopens_run = existing.is_some_and(|hold| hold.covers_run() && !hold.is_open(now));
        if request.estimate == Some(0) && !reopens_run && request.run.is_none() {
            return self.grant_with_named_key(
                settings,
                request,
                named,
                owner,
                hold_id,
                active,
                terms,
                spender_module,
                now,
            );
        }
        if settings.when_unreachable == WhenUnreachable::Stop && !self.fleet.synced(now) {
            let periods = BudgetPeriods::at(now, self.zone.zone());
            let spent = periods.map_or(0, |periods| {
                self.counted_for_unsynced_refusal(first, periods, now)
            });
            return Ok(refuse_totals_unsynced(first.wire(periods, spent)));
        }

        let Some(totals) = self.current_totals(now) else {
            let periods = BudgetPeriods::at(now, self.zone.zone());
            return Ok(request.unsettled(first.wire(periods, 0)));
        };

        if let Some(retry) = request.run_retry.as_ref().filter(|retry| retry.approved) {
            if self.run_proof_temporarily_unavailable() {
                return self.deferred_run_refusal(&request, &retry.card, now);
            }
        }

        let periods = totals.periods;
        let projection = self.crossings(totals, &limits, existing, &old_sign_ins, &request, now);
        let target = existing.map(run::ExistingTarget::from);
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
        let projection = match projection {
            Ok(crossings) => crossings,
            Err(limit) => return record(&mut self.ledger, Verdict::Refuse { limit: *limit }),
        };
        let permission = if settings.at_limit == AtLimit::Card {
            self.check_run_permission(
                budget,
                &request,
                &owner,
                target.as_ref(),
                &projection,
                periods,
                now,
            )?
        } else {
            Permission::Fresh
        };
        let (other, allowed) = match permission {
            Permission::Deferred(reply) => return Ok(reply),
            Permission::Other {
                limit,
                fileable: false,
            } => {
                return record(&mut self.ledger, Verdict::Refuse { limit });
            }
            Permission::Other {
                limit,
                fileable: true,
            } => (Some(limit), None),
            Permission::Allow { limit, activate } => {
                request.activate_run = activate;
                (None, Some(limit))
            }
            Permission::Fresh => (None, None),
        };
        if projection.unfileable() {
            let limit = first.wire(Some(periods), projection.first_counted);
            return record(&mut self.ledger, Verdict::Refuse { limit });
        }
        let Crossings {
            limits: crossings,
            balance,
            first_projection,
            first_counted,
            ..
        } = projection;
        let crossed: Vec<_> = crossings
            .into_iter()
            .map(|crossing| crossing.limit)
            .collect();
        if let Some(retry) = request.run_retry.as_ref() {
            active = self.ledger.run_card(&retry.card.request_id).cloned();
        }
        let marked_allow = active.as_ref().filter(|card| {
            card.names_run()
                && run_permission::question(card).is_none()
                && cards::names_limits(card, &crossed, periods)
        });
        let binding_limit = allowed.or_else(|| {
            let card = marked_allow?;
            let limit = ConfiguredLimit::from_key(&card.limit).ok()?;
            let spent = self.counted_for_unsynced_refusal(&limit, periods, now);
            Some(limit.wire(Some(periods), spent))
        });
        // A permission for one limit never stacks with another permission.
        // Otherwise grant or file using the ordinary crossed limits.
        let permitted = binding_limit.is_some();
        let binding_limit =
            binding_limit.unwrap_or_else(|| first.wire(Some(periods), first_counted));
        request.binding = self.new_run_binding(
            &request,
            hold_id
                .as_deref()
                .and_then(|id| self.ledger.holds.by_hold_id(id)),
            &binding_limit,
            periods,
        )?;
        if let Some(limit) = crossed.first().cloned() {
            let key = limit_key(&limit, periods);
            // Other spending can have reached a limit that an approved card said
            // nothing about. The request is then asked about again.
            let approved = permitted
                || active.as_ref().is_some_and(|card| {
                    !card.names_run() && cards::names_limits(card, &crossed, periods)
                });
            if !approved {
                let refusal = || Verdict::Refuse {
                    limit: other.clone().unwrap_or_else(|| limit.clone()),
                };
                if settings.at_limit != AtLimit::Card
                    || request.card == Some(CardPolicy::Never)
                    || (request.run.is_some() && self.fleet.own().is_none())
                {
                    return record(&mut self.ledger, refusal());
                }
                let Some(capabilities) = self.card_capabilities else {
                    self.card_unavailable = true;
                    return record(&mut self.ledger, refusal());
                };
                if let Some(limit) =
                    self.open_question_limit(settings, &request, &crossed, periods, now)
                {
                    return record(&mut self.ledger, Verdict::Refuse { limit });
                }
                let filing_request = active.take().and_then(|card| {
                    let filing_request = card.filing_request.clone();
                    self.ledger.abandon_card(card, now);
                    filing_request
                });
                let mut card =
                    cards::new_card(&request, &owner, placement, key, &limit, capabilities, now);
                let filing_request = filing_request
                    .unwrap_or_else(|| cards::filing_request(&request, spender_module));
                // A card that replaces another one shows the amounts of its own check.
                card.filing_request = Some(CardFilingRequest {
                    balance,
                    format: capabilities.format(),
                    round_money: true,
                    round_run_total: true,
                    run: Default::default(),
                    ..filing_request
                });
                card.further_limits = crossed[1..].iter().map(|limit| json!(limit)).collect();
                if let Some(mut terms) = request
                    .placement_terms
                    .clone()
                    .filter(|_| hold_id.is_none())
                {
                    // A strict retry can file a new question at a second limit.
                    // Keep the approved quote, but mark the new question as strict
                    // so it supersedes the older placement even on clock rollback.
                    if let Some(placement) = terms.placement.as_mut() {
                        placement.strict |= strict;
                    }
                    card.proof = SavedField::Valid(CardProof {
                        request_terms: SavedField::Valid(terms),
                        ..CardProof::default()
                    });
                }
                card.media_context = terms.map(|terms| CardContext {
                    terms,
                    rule_id: None,
                    rule: None,
                    crossed_media: Vec::new(),
                    crossed_ordinary: Vec::new(),
                });
                self.attach_run_draft(
                    budget,
                    &mut card,
                    &request,
                    target.as_ref(),
                    first_projection,
                    limit.resets_at_ms,
                );
                let reply = cards::pending(&card, limit);
                self.ledger.stage_card(card, now);
                return record(&mut self.ledger, reply);
            }
        }
        self.grant_with_named_key(
            settings,
            request,
            named,
            owner,
            hold_id,
            active,
            terms,
            spender_module,
            now,
        )
    }

    pub(super) fn same_challenge(
        &self,
        card: &BudgetCard,
        settings: &SpendLimits,
        now: i64,
    ) -> bool {
        let Some(periods) = BudgetPeriods::at(now, self.zone.zone()) else {
            return true;
        };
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
        settings.at_limit == AtLimit::Card
            && configured_limits(settings, &owner, sign_ins)
                .iter()
                .any(|limit| limit_key(&limit.wire(Some(periods), 0), periods) == card.limit)
    }

    fn replay_blocked_card(
        &self,
        card: &BudgetCard,
        request: &Ask,
        settings: &SpendLimits,
        now: i64,
    ) -> Result<Verdict, String> {
        let key = &card.limit;
        let limit = ConfiguredLimit::from_key(key)?;
        if card.state == "pending" {
            let periods = BudgetPeriods::at(key.period_start_ms, self.zone.zone());
            return Ok(match cards::pending(card, limit.wire(periods, 0)) {
                Verdict::Pending { limit, .. } if request.card == Some(CardPolicy::Never) => {
                    Verdict::Refuse { limit }
                }
                pending => pending,
            });
        }
        let periods = BudgetPeriods::at(now, self.zone.zone());
        let spent = periods.map_or(0, |periods| {
            self.counted_for_unsynced_refusal(&limit, periods, now)
        });
        let held = periods
            .filter(|_| self.current_totals(now).is_some())
            .filter(|_| {
                settings.when_unreachable != WhenUnreachable::Stop || self.fleet.synced(now)
            })
            .and_then(|periods| {
                let reservations = self
                    .ledger
                    .holds
                    .reservations(&self.matched, periods, now)
                    .ok()?;
                let local =
                    limit.reservation(reservations.get(&limit.scope).copied().unwrap_or_default());
                let remote =
                    self.fleet
                        .counted_parts(&limit.scope, limit.wire_period(), periods, now);
                local
                    .held_nanos
                    .checked_add(remote.held_nanos)
                    .and_then(wire_amount)
            });
        let mut limit = limit.wire_with_held(periods, spent, held);
        // A spender waits for room under a limit. After a no it must not: the person
        // refused this request, and room that comes later doesn't change that.
        if card.state == "denied" {
            limit = limit.with_reason(RefuseReason::Other(DECLINED.into()));
        }
        Ok(Verdict::Refuse { limit })
    }

    fn grant_increment(
        &mut self,
        mut request: Ask,
        owner: HoldOwner,
        hold_id: Option<String>,
        active: Option<BudgetCard>,
        terms: Option<RequestTerms>,
        now: i64,
    ) -> Result<Verdict, String> {
        let (billed, allowance) = self.billed_estimate(&request, now);
        let covers_run = request.covers_run();
        let mut terms = terms;
        if let Some(hold) = hold_id
            .as_deref()
            .filter(|_| billed > 0)
            .and_then(|id| self.ledger.holds.by_hold_id(id))
        {
            let matched = self
                .matched
                .get(hold.request_id())
                .copied()
                .unwrap_or_default();
            let saved = terms.get_or_insert_with(|| media::terms_for_grant(&request));
            hold.protect_step(saved, matched, now);
        }
        if hold_id.is_none() {
            terms = request.placement_terms.take().or(terms);
        }
        let routing_join = hold_id
            .as_deref()
            .and_then(|id| self.ledger.holds.by_hold_id(id))
            .is_some_and(|hold| hold.placed_by_routing() && !hold.has_run_binding());
        let joined_run = request.binding.as_ref().map(|binding| binding.run.clone());
        if let Some(binding) = request.binding.take() {
            terms
                .get_or_insert_with(|| media::terms_for_grant(&request))
                .run_binding = SavedField::Valid(binding);
        }
        let request_id = request.request_id;
        let increment = Increment {
            request_id: request_id.clone(),
            estimated_nanos: i64::try_from(billed).map_err(|error| error.to_string())?,
            credential_id: request.credential_id,
            granted_at_ms: now,
        };
        let reopens = hold_id.as_deref().is_some_and(|id| {
            self.ledger
                .holds
                .by_hold_id(id)
                .is_some_and(|hold| hold.is_released() || !hold.is_open(now))
        });
        let hold = if let Some(id) = hold_id {
            self.ledger.holds.extend(&id, increment)?
        } else {
            let id = request.hold_id.unwrap_or_else(|| self.mint_hold_id(now));
            let hold = self.ledger.place_hold(id, owner, increment)?;
            if covers_run {
                self.matched.remove(&request_id);
            }
            hold
        };
        let reply = granted(hold);
        let placement = hold.request_id().to_owned();
        let placement_id = hold.placement_id();
        if let Some(terms) = terms {
            self.ledger.holds.set_terms(&request_id, terms);
        }
        if let Some(grant) = allowance {
            self.ledger.holds.set_allowance_grant(&request_id, grant);
        }
        self.ledger.stage_grant(&placement, &request_id, now);
        if let Some(card) = active {
            if request.activate_run {
                self.ledger.activate_run_grant(card, now);
            } else {
                self.ledger.abandon_card(card, now);
            }
        }
        if let Some(run) = joined_run {
            self.note_run_join(&run, &placement_id, routing_join, now);
        }
        if reopens {
            self.ledger.abandon_superseding_cards(&placement, now);
        }
        Ok(reply)
    }

    /// What the request reserves: its billed estimate and any free units it
    /// takes. An unknown price reserves nothing.
    fn billed_estimate(&self, request: &Ask, now: i64) -> (u64, Option<AllowanceGrant>) {
        request.estimate.map_or((0, None), |estimate| {
            self.allowance_estimate(
                request.credential_id.as_deref(),
                estimate,
                request.hold_id.as_deref(),
                now,
            )
        })
    }

    fn crossings(
        &self,
        totals: &BudgetTotals,
        limits: &[ConfiguredLimit],
        existing: Option<&Hold>,
        old_sign_ins: &BTreeSet<&str>,
        request: &Ask,
        now: i64,
    ) -> Result<Crossings, Box<SpendLimit>> {
        let Some(first) = limits.first() else {
            return Ok(Crossings::default());
        };
        let match_key = existing.map_or(request.request_id.as_str(), Hold::request_id);
        let matched = if existing.is_none() && (request.covers_run() || request.replaces_lapsed) {
            // A new placement must not spend any of its reservation on calls
            // made before it was granted.
            Default::default()
        } else {
            self.matched.get(match_key).copied().unwrap_or_default()
        };
        let estimate = i128::from(self.billed_estimate(request, now).0);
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
            return Err(Box::new(first.wire(periods, MAX_NANOS)));
        };

        let mut first_spent = None;
        let mut crossed = Crossings::default();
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
            let remote = self
                .fleet
                .counted_parts(key, limit.wire_period(), totals.periods, now);
            let add = |local: i128, remote| local.checked_add(remote).and_then(wire_amount);
            let remote_counted = remote.counted();
            let fleet_amount = |local| add(local, remote_counted);
            let spent_wire = projection.before_nanos.and_then(fleet_amount);
            first_spent.get_or_insert(spent_wire.unwrap_or(MAX_NANOS));
            let after_wide = projection
                .after_nanos
                .and_then(|local| local.checked_add(remote_counted));
            if request.run.is_some() {
                let wire = limit.wire(periods, spent_wire.unwrap_or(MAX_NANOS));
                crossed.run_limits.push(RunLimitProjection {
                    key: limit_key(&wire, totals.periods),
                    limit: wire,
                    after: after_wide,
                    target_reserved: own_after,
                });
            }
            let after = after_wide.and_then(wire_amount);
            let (Some(spent), Some(after)) = (spent_wire, after) else {
                crossed.limits.push(LimitCrossing {
                    limit: limit.wire(periods, spent_wire.unwrap_or(MAX_NANOS)),
                    unrepresentable: true,
                });
                continue;
            };
            // An unpriced step adds no estimate, but it can reopen an expired
            // hold. Its restored reservation must still fit in the limit.
            // A run's free step that adds nothing here has nothing to ask about,
            // as a free placement hasn't. On another sign-in, or on an expired
            // hold, it brings the hold's reservation along and is checked.
            let adds_nothing = request.estimate == Some(0) && after <= spent;
            let crosses = (after > limit.nanos && !adds_nothing)
                || (request.estimate.is_none() && spent >= limit.nanos);
            if crosses {
                let held = add(before.held_nanos, remote.held_nanos);
                if crossed.limits.is_empty() {
                    crossed.first_projection =
                        own.held_nanos
                            .checked_add(own.estimated_nanos)
                            .map(|target_counted| run::FirstProjection {
                                after,
                                target_counted,
                            });
                    let increase = after
                        .checked_sub(spent)
                        .filter(|&nanos| nanos > request.estimate.unwrap_or_default());
                    crossed.balance = card_balance(
                        add(priced, remote.priced_nanos),
                        held,
                        add(before.estimated_nanos, remote.estimated_nanos),
                        increase,
                    );
                }
                crossed.limits.push(LimitCrossing {
                    limit: limit.wire_with_held(periods, spent, held),
                    unrepresentable: false,
                });
            }
        }
        crossed.first_counted = first_spent.unwrap_or_default();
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
            .counted(&limit.scope, limit.wire_period(), periods, now);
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

fn card_balance(
    paid: Option<u64>,
    held: Option<u64>,
    estimated: Option<u64>,
    increase: Option<u64>,
) -> Option<CardBalance> {
    let saved = |nanos: Option<u64>| i64::try_from(nanos?).ok();
    Some(CardBalance {
        paid_nanos: saved(paid)?,
        held_nanos: saved(held)?,
        estimated_nanos: saved(estimated)?,
        increase_nanos: saved(increase),
    })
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

fn wait_for_spending() -> Verdict {
    Verdict::wait(cortexkit_role_budget::SPENDING_UNSETTLED_DEFAULT_RETRY_MS)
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
    fn from_key(key: &LimitKey) -> Result<Self, String> {
        Ok(Self {
            scope: match key.scope.as_str() {
                "overall" => Scope::Overall,
                "alfonso" => Scope::Alfonso(key.scope_id.clone()),
                "project" => Scope::Project(key.scope_id.clone()),
                "sign_in" => Scope::SignIn(key.scope_id.clone()),
                _ => return Err("Saved budget card has an invalid scope.".into()),
            },
            period: match key.period_kind.as_str() {
                "day" => LimitPeriod::Day,
                "month" => LimitPeriod::Month,
                _ => return Err("Saved budget card has an invalid period.".into()),
            },
            nanos: u64::try_from(key.limit_nanos).map_err(|error| error.to_string())?,
        })
    }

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

    fn wire_with_held(
        &self,
        periods: Option<BudgetPeriods>,
        spent: u64,
        held: Option<u64>,
    ) -> SpendLimit {
        let limit = self.wire(periods, spent);
        if let Some(held) = held.filter(|&held| held <= spent) {
            limit.with_held_nanos(held)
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
