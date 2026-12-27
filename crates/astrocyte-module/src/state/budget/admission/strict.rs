use astrocyte_core::budget_holds::{
    store::BudgetCard, Hold, PlacementKind, PlacementTerms, PredecessorSummary, RequestTerms,
    SavedField,
};
use cortexkit_role_budget::{
    EstCovers, Kind, UnpricedVerdictRequest, Verdict, VerdictAsk, VerdictRequest,
};

use super::super::match_index::MatchState;
use super::{
    cards, configured_limits, granted, internal, malformed, media, Ask, BudgetLedger,
    BudgetPeriods, Published, SpendLimits,
};

pub(super) fn requested(ask: &VerdictAsk, spender: &str) -> Result<bool, (String, String)> {
    let (strict, kind, extension, names_run) = match ask {
        VerdictAsk::Priced(ask) => (
            ask.strict_placement,
            ask.kind,
            ask.hold_id.is_some(),
            ask.run_id.is_some(),
        ),
        VerdictAsk::Unpriced(ask) => (
            ask.strict_placement,
            ask.kind,
            ask.hold_id.is_some(),
            ask.run_id.is_some(),
        ),
        _ => return Err(malformed("params")),
    };
    match strict {
        None => Ok(false),
        Some(true) if kind == Kind::Model && spender == "striatum" && !extension && !names_run => {
            Ok(true)
        }
        Some(_) => Err(malformed("strict_placement")),
    }
}

pub(super) fn original_terms(request: &Ask, spender: &str, strict: bool) -> RequestTerms {
    RequestTerms {
        placement: SavedField::Valid(PlacementTerms {
            kind: PlacementKind::Model,
            spender_module: spender.into(),
            strict,
        }),
        ..media::terms_for_grant(request)
    }
}

fn saved_ask(
    id: &str,
    terms: Option<&RequestTerms>,
    spender: &str,
    agent: Option<&String>,
    project: Option<&String>,
    credential: Option<&String>,
) -> Option<VerdictAsk> {
    let terms = terms?;
    let placement = terms.placement.as_ref()?;
    if placement.spender_module != spender || terms.is_media() {
        return None;
    }
    let kind = match placement.kind {
        PlacementKind::Model => Kind::Model,
    };
    let coverage = match terms.est_covers.as_deref() {
        None => None,
        Some("run") => Some(EstCovers::Run),
        _ => return None,
    };
    if let Some(estimate) = terms.est_cost_nanos {
        let mut ask = VerdictRequest::new(id, kind, estimate);
        ask.agent_id = agent.cloned();
        ask.project_id = project.cloned();
        ask.credential_id = credential.cloned();
        ask.max_cost_nanos = terms.max_cost_nanos;
        ask.est_covers = coverage;
        ask.validate().ok()?;
        Some(VerdictAsk::Priced(ask))
    } else if terms.max_cost_nanos.is_none() && coverage.is_none() {
        let mut ask = UnpricedVerdictRequest::new(id, kind);
        ask.agent_id = agent.cloned();
        ask.project_id = project.cloned();
        ask.credential_id = credential.cloned();
        ask.validate().ok()?;
        Some(VerdictAsk::Unpriced(ask))
    } else {
        None
    }
}

fn covered_hold(ask: &VerdictAsk, hold: &Hold, spender: &str) -> bool {
    let owner = hold.owner();
    let original = saved_ask(
        hold.request_id(),
        hold.placement_terms(),
        spender,
        owner.agent_id.as_ref(),
        owner.project_id.as_ref(),
        owner.credential_id.as_ref(),
    );
    ask.strict_placement_is_covered_by(original.as_ref())
}

fn covered_card(ask: &VerdictAsk, card: &BudgetCard, spender: &str) -> bool {
    let original = saved_ask(
        &card.request_id,
        card.original_placement_terms(),
        spender,
        card.agent_id.as_ref(),
        card.project_id.as_ref(),
        card.credential_id.as_ref(),
    );
    ask.strict_placement_is_covered_by(original.as_ref())
}

impl Published {
    /// Decide before changing a hold, taking up an answer, or checking a new quote.
    /// `None` leaves admission to handle the request or replay its card normally.
    pub(super) fn strict_replay(
        &self,
        settings: &SpendLimits,
        request: &Ask,
        ask: &VerdictAsk,
        spender: &str,
        now: i64,
    ) -> Result<Option<Verdict>, (String, String)> {
        let id = &request.request_id;
        let hold = self.ledger.holds.by_increment(id);
        let card = self.ledger.placement_check_card(id);
        let mismatch = Some(Verdict::PlacementMismatch);
        if hold.is_some_and(|hold| {
            hold.request_id() != id
                || hold
                    .placement_terms()
                    .and_then(RequestTerms::alfonso_kind)
                    .is_some()
        }) || card
            .is_some_and(|card| card.hold_request_id != *id || media::is_alfonso_card(card))
        {
            return Ok(mismatch);
        }
        if let Some(card) = card.filter(|card| {
            card.state == "timed_out"
                || (cards::refused(&card.state) && self.same_challenge(card, settings, now))
        }) {
            return self
                .replay_blocked_card(card, request, settings, now)
                .map(Some)
                .map_err(internal);
        }

        let open = hold.filter(|hold| !hold.is_released() && hold.is_open(now));
        let lost = hold
            .is_some_and(|hold| *hold.predecessor_summary() == PredecessorSummary::LostSuccessor);
        if let Some(card) = card.filter(|card| card.is_outstanding()) {
            if card.names_run() || !covered_card(ask, card, spender) {
                return Ok(mismatch);
            }
            if BudgetLedger::is_marked_placement_card(card) {
                // Startup abandons older questions when a link proves they were spent.
                return Ok(None);
            }
            if lost {
                return Ok(mismatch);
            }
            if let Some(hold) = open {
                return Ok(if covered_hold(ask, hold, spender) {
                    Some(granted(hold))
                } else {
                    mismatch
                });
            }
            return Ok(None);
        }

        let Some(hold) = hold else {
            return Ok(if self.matched.known_link(id) {
                mismatch
            } else {
                None
            });
        };
        if lost {
            return Ok(mismatch);
        }
        let state = self.matched.state(id);
        if open.is_none() && state == MatchState::Unrecorded {
            return Ok(None);
        }
        if !covered_hold(ask, hold, spender) {
            return Ok(mismatch);
        }
        if open.is_some() || state == MatchState::Matched {
            return Ok(Some(granted(hold)));
        }

        let mut sign_ins = hold.sign_ins();
        sign_ins.extend(request.credential_id.as_deref());
        let limits = configured_limits(settings, hold.owner(), sign_ins);
        let verdict = limits.first().map_or_else(Verdict::allow, |limit| {
            let periods = BudgetPeriods::at(now, self.zone.zone());
            let spent = periods.map_or(0, |periods| {
                self.counted_for_unsynced_refusal(limit, periods, now)
            });
            Verdict::Refuse {
                limit: limit.wire(periods, spent),
            }
        });
        Ok(Some(verdict))
    }
}
