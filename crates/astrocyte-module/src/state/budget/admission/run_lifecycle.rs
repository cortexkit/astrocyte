use super::*;

pub(super) fn limits_current(
    card: &BudgetCard,
    settings: &SpendLimits,
    periods: Option<BudgetPeriods>,
) -> bool {
    let Some(periods) = periods else { return false };
    if settings.at_limit != AtLimit::Card {
        return false;
    }
    let owner = HoldOwner {
        agent_id: card.agent_id.clone(),
        project_id: card.project_id.clone(),
        credential_id: card.credential_id.clone(),
    };
    // The question names the limits it depends on. A grant can outlive its
    // original target, and a further limit can name a different sign-in.
    let mut sign_ins: BTreeSet<_> = card
        .further_limits
        .iter()
        .filter(|row| row["scope"] == "sign_in")
        .filter_map(|row| row["id"].as_str())
        .collect();
    if card.limit.scope == "sign_in" {
        sign_ins.insert(&card.limit.scope_id);
    }
    let wire: Vec<_> = configured_limits(settings, &owner, sign_ins)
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

impl BudgetLedger {
    pub(in crate::state::budget) fn retire_obsolete_run_cards(
        &mut self,
        settings: &SpendLimits,
        periods: Option<BudgetPeriods>,
        now: i64,
    ) {
        let obsolete: Vec<_> = self
            .live_run_cards()
            .filter(|card| !limits_current(card, settings, periods))
            .cloned()
            .collect();
        for card in obsolete {
            self.abandon_card(card, now);
        }
    }

    pub(super) fn retire_stale_grants(
        &mut self,
        run: &RunIdentity,
        settings: &SpendLimits,
        periods: Option<BudgetPeriods>,
        now: i64,
    ) {
        let obsolete: Vec<_> = self
            .cards_for_run(run)
            .filter(|card| card.first_use().is_some() && !limits_current(card, settings, periods))
            .cloned()
            .collect();
        for card in obsolete {
            self.abandon_card(card, now);
        }
    }
}

impl Published {
    /// Only a step that would stage a new card competes with the run's other
    /// questions. A step admitted independently needs no new card.
    pub(super) fn open_question_limit(
        &mut self,
        settings: &SpendLimits,
        request: &Ask,
        crossed: &[SpendLimit],
        periods: BudgetPeriods,
        now: i64,
    ) -> Option<SpendLimit> {
        let (Some(run), Some(computer)) = (&request.run, self.fleet.own()) else {
            return None;
        };
        let mut blocked = None;
        let mut obsolete = Vec::new();
        let mut expired = Vec::new();
        for card in self.ledger.cards_for_run(run).filter(|card| {
            card.is_outstanding()
                && card.request_id != request.request_id
                && card
                    .named_run()
                    .is_some_and(|(_, saved)| saved == computer.as_str())
        }) {
            if !limits_current(card, settings, Some(periods)) {
                obsolete.push(card.clone());
            } else if cards::expired_run_question(card, now) {
                expired.push(card.clone());
            } else if self.run_card_target(card).is_some() {
                let matches = |limit: &SpendLimit| {
                    limit_key(limit, periods) == card.limit
                        || cards::names_limit(&card.further_limits, limit)
                };
                let candidates = &crossed[..blocked.unwrap_or(crossed.len())];
                if let Some(first) = candidates.iter().position(matches) {
                    blocked = Some(first);
                }
            }
        }
        for card in obsolete {
            self.ledger.abandon_card(card, now);
        }
        for card in expired {
            self.ledger.expire_run_question(card, now);
        }
        blocked.map(|first| crossed[first].clone())
    }
}
