use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};

use astrocyte_core::budget_holds::{
    store::{BudgetCard, CardContext},
    AllowanceGrant, Hold, HoldOwner, Increment, Lapsed, RequestTerms, ReservationAmounts,
    ReservedSpend,
};
use astrocyte_core::budget_totals::{BudgetTotals, Scope};
use astrocyte_core::verdict::project_spend;
use cortexkit_role_budget::{
    is_wire_id, ApprovalCard, CardPolicy, EstCovers, Kind, MediaSpend, Period, Scope as WireScope,
    SpendLimit, Verdict, VerdictAsk, VerdictReply, MAX_NANOS,
};
use serde_json::json;

use super::{
    cards, fleet::LocalSpend, media, mirror::limit_key, BudgetLedger, BudgetPeriods, Published,
    SharedState,
};
use crate::config::{AtLimit, PeriodLimits, SpendLimits, WhenUnreachable};

mod media_admission;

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
    replaces_lapsed: bool,
}

impl Ask {
    fn covers_run(&self) -> bool {
        self.est_covers == Some(EstCovers::Run)
    }

    fn zero_placement_probe(&self) -> bool {
        self.estimate == Some(0)
            && self.hold_id.is_none()
            && self.media.is_none()
            && self.max_cost_nanos.is_none()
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
                replaces_lapsed: false,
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
                replaces_lapsed: false,
            },
            _ => return Err(malformed("params")),
        })
    }
}

impl SharedState {
    pub(crate) fn budget_verdict(
        &self,
        ask: VerdictAsk,
        spender_module: &str,
        now: i64,
    ) -> Result<VerdictReply, (String, String)> {
        let mut request = Ask::try_from(ask)?;
        let mut terms = media::request_terms(&request);
        if let Some(terms) = terms
            .as_mut()
            .filter(|terms| terms.alfonso_kind().is_some())
        {
            terms.workspace_id = self
                .media_workspace(request.project_id.as_deref(), now)
                .map_err(internal)?;
        }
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
        let settings = &desired.config.spend_limits;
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
        // A placement keeps the same whole-run marker even when its old hold
        // no longer reserves anything and the amount will be checked afresh.
        if let Some(hold) = published.ledger.holds.by_increment(&request.request_id) {
            if media::changed_coverage(hold.terms(&request.request_id), terms.as_ref()) {
                return Err(malformed("est_covers"));
            }
        }
        // A spender that gave its hold back without spending asks again when its
        // plan changed, perhaps for another sign-in. The old hold is over, so
        // returning it would let the request pass unchecked. For two minutes it
        // still reserves its amount for usage that arrives late. That isn't waited
        // for: who asks again says that nothing was spent.
        if request.hold_id.is_none() && !published.matched.contains_key(&request.request_id) {
            published.ledger.holds.forget_released(&request.request_id);
        }
        let lapsed = published.take_lapsed(&mut request, now);
        request.replaces_lapsed = lapsed.is_some() && request.hold_id.is_none();
        let reply = published.answer(settings, request, terms, spender_module, now);
        if let Some(lapsed) = lapsed {
            if let Some(placement) = published.ledger.holds.settle_lapsed(lapsed) {
                published.ledger.stage_hold(&placement, now);
            }
        }
        reply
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

// A step can start with either kind of estimate, but must keep that choice on retry.
fn check_step_estimate(stored: Option<u64>, retry: Option<u64>) -> Result<(), (String, String)> {
    if stored.is_some() == retry.is_some() {
        Ok(())
    } else {
        Err(malformed("est_cost_nanos"))
    }
}

impl Published {
    /// A hold ends by itself after half an hour without a grant. It reserves nothing
    /// then, and other spending can have used its room. So if no call was matched to
    /// it, its question is a new one. A hold with a call was spent on, and its spender
    /// only asks for it again.
    fn take_lapsed(&mut self, request: &mut Ask, now: i64) -> Option<Lapsed> {
        let fresh_card = self
            .ledger
            .active_card(&request.request_id)
            .is_some_and(|card| card.hold_id.is_none());
        let holds = &mut self.ledger.holds;
        let hold = holds.by_increment(&request.request_id)?;
        let placement = hold.request_id() == request.request_id;
        // A late bill may match an older grant while its replacement is still
        // on a card. Keep attributing the bill, but do not replay the old grant.
        if self.matched.contains_key(hold.request_id()) && !(fresh_card && placement) {
            return None;
        }
        // A step that has lost its hold's ID still belongs to that hold.
        let step_of = (!placement).then(|| hold.hold_id().to_owned());
        let lapsed = holds.take_lapsed(&request.request_id, now)?;
        request.hold_id = request.hold_id.take().or(step_of);
        Some(lapsed)
    }

    /// Answer a decoded question from its open hold or card, or judge it.
    fn answer(
        &mut self,
        settings: &SpendLimits,
        mut request: Ask,
        terms: Option<RequestTerms>,
        spender_module: &str,
        now: i64,
    ) -> Result<VerdictReply, (String, String)> {
        if let Some(hold) = self.ledger.holds.by_increment(&request.request_id) {
            let estimate = hold.original_estimate(&request.request_id);
            if request.hold_id.is_some() || hold.request_id() != request.request_id {
                check_step_estimate(estimate, request.estimate)?;
            }
            let probe = hold.covers_run()
                && hold.request_id() == request.request_id
                && request.zero_placement_probe();
            if let Some(field) = media::differing_terms(
                hold.terms(&request.request_id),
                terms.as_ref(),
                estimate,
                request.estimate,
            )
            .filter(|_| !probe)
            {
                return Err(malformed(field));
            }
            let placement = hold.request_id() == request.request_id;
            let named = request
                .credential_id
                .take_if(|id| !hold.sign_ins().contains(id.as_str()));
            if let (Kind::Media, true, Some(credential_id)) = (request.kind, placement, named) {
                return self
                    .name_media_sign_in(settings, request, credential_id, spender_module, now)
                    .map(VerdictReply::new)
                    .map_err(internal);
            }
            return Ok(VerdictReply::new(granted(hold)));
        }
        if let Some(card) = self.ledger.active_card(&request.request_id) {
            media::saved_card_media(card).map_err(|error| internal(error.into()))?;
            let estimate = card.estimate().and_then(|nanos| u64::try_from(nanos).ok());
            if request.hold_id.is_some() || card.hold_id.is_some() {
                check_step_estimate(estimate, request.estimate)?;
            }
            let saved = card.media_context.as_ref().map(|context| &context.terms);
            if media::changed_coverage(saved, terms.as_ref()) {
                return Err(malformed("est_covers"));
            }
            let probe =
                card.hold_id.is_none() && request.covers_run() && request.zero_placement_probe();
            if let Some(field) =
                media::differing_terms(saved, terms.as_ref(), estimate, request.estimate)
                    .filter(|_| !probe)
            {
                return Err(malformed(field));
            }
        }
        if let Some(maximum) = terms.as_ref().and_then(|terms| terms.max_cost_nanos) {
            request.estimate = Some(maximum);
        }
        let verdict = match terms {
            Some(terms) if terms.alfonso_kind().is_some() => {
                self.media_verdict(settings, request, terms, spender_module, now)
            }
            terms => self
                .verdict(settings, request, terms, spender_module, now)
                .map_err(internal),
        }?;
        let (card_id, pending) = match &verdict {
            Verdict::Pending { card_id, .. } | Verdict::Ask { card_id, .. } => (card_id, true),
            Verdict::Declined { card_id, .. } => (card_id, false),
            _ => return Ok(VerdictReply::new(verdict)),
        };
        let Some(card) = self.ledger.cards().get(card_id) else {
            return Ok(VerdictReply::new(verdict));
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
        Ok(reply)
    }

    fn verdict(
        &mut self,
        settings: &SpendLimits,
        mut request: Ask,
        mut terms: Option<RequestTerms>,
        spender_module: &str,
        now: i64,
    ) -> Result<Verdict, String> {
        let mut active = self.ledger.active_card(&request.request_id).cloned();
        if let Some(card) = &active {
            if card.state == "timed_out"
                || (request.estimate == Some(0) && card.state != "approved")
            {
                return self.replay_blocked_card(card, &request, settings, now);
            }
        }
        if settings.at_limit != AtLimit::Card {
            self.card_unavailable = false;
            if let Some(card) = active.take() {
                self.ledger.abandon_card(card, now);
            }
        }
        let retry_estimate = request.estimate;
        let mut named = None;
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
            // The card's terms are the ones reviewed. A retry that no longer
            // knows the price must not turn a priced approval into an unpriced one.
            terms = card
                .media_context
                .as_ref()
                .map(|context| context.terms.clone());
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
            let needs_hold = |id: &String| {
                self.allowances.keys.contains_key(id)
                    || settings
                        .sign_in
                        .get(id)
                        .is_some_and(|limits| !limits.is_empty())
            };
            if named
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
            if let Some(card) = active {
                self.ledger.abandon_card(card, now);
            }
            return Ok(Verdict::allow());
        };

        let hold_id = existing.map(|hold| hold.hold_id().to_owned());
        // A new zero estimate needs no totals, unless it would reopen a whole
        // run and restore its unused reservation.
        let reopens_run = existing.is_some_and(|hold| hold.covers_run() && !hold.is_open(now));
        if request.estimate == Some(0) && !reopens_run {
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
            return Ok(Verdict::Refuse {
                limit: first.wire(periods, 0),
            });
        };

        let periods = totals.periods;
        let projection = self.crossings(totals, &limits, existing, &old_sign_ins, &request, now);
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
        let crossed = match projection {
            Ok(crossed) => crossed,
            Err(limit) => return record(&mut self.ledger, Verdict::Refuse { limit: *limit }),
        };
        if let Some(limit) = crossed.first().cloned() {
            let key = limit_key(&limit, periods);
            // Other spending can have reached a limit that an approved card said
            // nothing about. The request is then asked about again.
            let matching = active.as_ref().filter(|card| {
                if card.state == "approved" {
                    cards::names_limits(card, &crossed, periods)
                } else {
                    card.limit == key
                }
            });
            if settings.at_limit != AtLimit::Card {
                return record(&mut self.ledger, Verdict::Refuse { limit });
            }
            // After a denial, a cheaper increment that now fits needs no exception.
            let fits = matching.is_some_and(|card| cards::refused(&card.state))
                && retry_estimate
                    .zip(request.estimate)
                    .is_some_and(|(retry, carded)| retry < carded)
                && {
                    let mut cheaper = request.clone();
                    cheaper.estimate = retry_estimate;
                    self.crossings(totals, &limits, existing, &old_sign_ins, &cheaper, now)
                        .is_ok_and(|limits| limits.is_empty())
                };
            if fits {
                request.estimate = retry_estimate;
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
                    _ if request.card == Some(CardPolicy::Never) => {
                        return record(&mut self.ledger, Verdict::Refuse { limit });
                    }
                    Some(card) if card.state == "pending" => {
                        return record(&mut self.ledger, cards::pending(card, limit));
                    }
                    Some(_) => return record(&mut self.ledger, Verdict::Refuse { limit }),
                    None => {
                        let mut card = cards::new_card(
                            &request,
                            &owner,
                            placement,
                            key,
                            &limit,
                            capabilities,
                            now,
                        );
                        cards::record_filing_request(&mut card, &request, spender_module);
                        card.further_limits =
                            crossed[1..].iter().map(|limit| json!(limit)).collect();
                        card.media_context = terms.map(|terms| CardContext {
                            terms,
                            rule_id: None,
                            rule: None,
                            crossed_media: Vec::new(),
                            crossed_ordinary: Vec::new(),
                        });
                        let reply = cards::pending(&card, limit);
                        self.ledger.stage_card(card, now);
                        return record(&mut self.ledger, reply);
                    }
                }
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

    fn replay_blocked_card(
        &self,
        card: &BudgetCard,
        request: &Ask,
        settings: &SpendLimits,
        now: i64,
    ) -> Result<Verdict, String> {
        let key = &card.limit;
        let limit = ConfiguredLimit {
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
        };
        if card.state == "pending" && request.card != Some(CardPolicy::Never) {
            let periods = BudgetPeriods::at(key.period_start_ms, self.zone.zone());
            return Ok(cards::pending(card, limit.wire(periods, 0)));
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
                let (_, remote) =
                    self.fleet
                        .counted_parts(&limit.scope, limit.wire_period(), periods, now);
                local.held_nanos.checked_add(remote).and_then(wire_amount)
            });
        Ok(Verdict::Refuse {
            limit: limit.wire_with_held(periods, spent, held),
        })
    }

    fn grant_increment(
        &mut self,
        request: Ask,
        owner: HoldOwner,
        hold_id: Option<String>,
        active: Option<BudgetCard>,
        terms: Option<RequestTerms>,
        now: i64,
    ) -> Result<Verdict, String> {
        let (billed, allowance) = self.billed_estimate(&request, now);
        let covers_run = request.covers_run();
        let request_id = request.request_id;
        let increment = Increment {
            request_id: request_id.clone(),
            estimated_nanos: i64::try_from(billed).map_err(|error| error.to_string())?,
            credential_id: request.credential_id,
            granted_at_ms: now,
        };
        let hold = if let Some(id) = hold_id {
            self.ledger.holds.extend(&id, increment)?
        } else {
            let id = request.hold_id.unwrap_or_else(|| self.mint_hold_id(now));
            let hold = self.ledger.holds.place(id, owner, increment)?;
            if covers_run {
                self.matched.remove(&request_id);
            }
            hold
        };
        let reply = granted(hold);
        let placement = hold.request_id().to_owned();
        if let Some(terms) = terms {
            self.ledger.holds.set_terms(&request_id, terms);
        }
        if let Some(grant) = allowance {
            self.ledger.holds.set_allowance_grant(&request_id, grant);
        }
        self.ledger.stage_hold(&placement, now);
        if let Some(card) = active {
            self.ledger.abandon_card(card, now);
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
    ) -> Result<Vec<SpendLimit>, Box<SpendLimit>> {
        let Some(first) = limits.first() else {
            return Ok(Vec::new());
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
        let mut crossed = Vec::new();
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
            let (remote, remote_held) =
                self.fleet
                    .counted_parts(key, limit.wire_period(), totals.periods, now);
            let fleet_amount = |local: i128| local.checked_add(remote).and_then(wire_amount);
            let spent_wire = projection.before_nanos.and_then(fleet_amount);
            let first_spent = *first_spent.get_or_insert(spent_wire.unwrap_or(MAX_NANOS));
            let after = projection.after_nanos.and_then(fleet_amount);
            let (Some(spent), Some(after)) = (spent_wire, after) else {
                return Err(Box::new(first.wire(periods, first_spent)));
            };
            // Whether a request of unknown price crosses the limit can't be told,
            // so it is stopped only once the limit is already reached.
            let crosses = match request.estimate {
                Some(_) => after > limit.nanos,
                None => spent >= limit.nanos,
            };
            if crosses {
                let held = before
                    .held_nanos
                    .checked_add(remote_held)
                    .and_then(wire_amount);
                crossed.push(limit.wire_with_held(periods, spent, held));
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
