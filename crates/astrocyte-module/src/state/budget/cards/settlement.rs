use super::*;

pub(in crate::state::budget) fn expired_run_question(card: &BudgetCard, now: i64) -> bool {
    card.names_run()
        && card.is_outstanding()
        && match card.card_expires_at_ms {
            Some(deadline) => u64::try_from(now).is_ok_and(|now| now >= deadline),
            None => now >= card.created_at_ms.saturating_add(CARD_LIFETIME_MS),
        }
}

/// A peer reply can settle the card or supply its ID or deadline. It must not
/// change the filed amounts or overwrite participant accounting.
#[derive(Default)]
pub(super) struct PeerUpdate {
    pub(super) outcome: Option<&'static str>,
    elicitation_id: Option<String>,
    expires_at_ms: Option<u64>,
    sent_state: Option<&'static str>,
    english_only: bool,
}

impl PeerUpdate {
    pub(super) fn english() -> Self {
        Self {
            english_only: true,
            ..Self::default()
        }
    }

    pub(super) fn recovered(card: &BudgetCard, record: ConsentRecord) -> Option<Self> {
        let id = record.elicitation_id.clone();
        let mut update = if record.state == "pending" && record.is_for(card) {
            Self::poll(card, record)
        } else {
            Self::answer(card, record)?
        };
        update.note_filed(id);
        Some(update)
    }

    pub(super) fn answer(card: &BudgetCard, record: ConsentRecord) -> Option<Self> {
        let mut update = Self::outcome(record.outcome(card)?);
        if card.names_run() {
            update.elicitation_id = Some(record.elicitation_id);
            update.expires_at_ms = record.expires_at_ms;
        }
        Some(update)
    }

    pub(super) fn poll(card: &BudgetCard, record: ConsentRecord) -> Self {
        if record.state == "pending" && record.is_for(card) {
            return Self {
                expires_at_ms: record.expires_at_ms,
                ..Self::default()
            };
        }
        Self::answer(card, record).unwrap_or_default()
    }

    pub(super) fn outcome(outcome: &'static str) -> Self {
        Self {
            outcome: Some(outcome),
            ..Self::default()
        }
    }

    pub(super) fn unknown() -> Self {
        Self {
            sent_state: Some("unknown"),
            ..Self::default()
        }
    }

    pub(super) fn filed(id: String) -> Self {
        let mut update = Self::default();
        update.note_filed(id);
        update
    }

    pub(super) fn note_filed(&mut self, id: String) {
        self.elicitation_id = Some(id);
        self.sent_state = Some("sent");
    }
}

pub(super) fn same_pending_question(current: &BudgetCard, sent: &BudgetCard) -> bool {
    // The card ID designates one immutable filing. A join can change its
    // participant baselines, and a pending poll can publish its deadline.
    sent.state == "pending"
        && current.state == "pending"
        && current.card_id == sent.card_id
        && current.elicitation_id == sent.elicitation_id
        && current.filing_request == sent.filing_request
}

impl SharedState {
    pub(super) fn is_current_card(&self, card: &BudgetCard, clock: &impl Fn() -> i64) -> bool {
        self.with_open_budget_ledger(|ledger| {
            if card.names_run() {
                ledger.expire_run_request(&card.request_id, clock());
            }
            ledger
                .pending_peer_card(&card.request_id)
                .is_some_and(|current| same_pending_question(current, card))
        })
        .unwrap_or(false)
    }

    pub(super) fn apply_peer_update(
        &self,
        sent: &BudgetCard,
        update: PeerUpdate,
        ordinary_now: i64,
        clock: &impl Fn() -> i64,
        take_back: bool,
    ) {
        self.with_open_budget_ledger(|ledger| {
            let now = if sent.names_run() {
                clock()
            } else {
                ordinary_now
            };
            if sent.names_run() {
                ledger.expire_run_request(&sent.request_id, now);
            }
            if let Some(current) = ledger
                .pending_peer_card(&sent.request_id)
                .filter(|current| same_pending_question(current, sent))
            {
                let mut current = current.clone();
                // Save the fallback before sending it. A retry must reproduce
                // the same filing even if Approvals has since been updated.
                if update.english_only {
                    if let Some(request) = &mut current.filing_request {
                        request.format = CardFormat::English;
                    }
                }
                current.card_expires_at_ms = current.card_expires_at_ms.or(update.expires_at_ms);
                if let Some(id) = update.elicitation_id {
                    current.elicitation_id = Some(id);
                }
                if let Some(state) = update.sent_state {
                    current.sent_state = state.into();
                }
                // An answer may be the first record to reveal an earlier deadline.
                if expired_run_question(&current, now) {
                    ledger.expire_run_question(current, now);
                    return;
                }
                if let Some(outcome) = update.outcome {
                    settle(&mut current, outcome, now);
                }
                ledger.stage_card(current, now);
            } else if take_back && update.sent_state == Some("sent") {
                // A verdict or a release may have abandoned a filing while it
                // was in flight. Keep the ID only so it can be withdrawn.
                let abandoned = ledger
                    .cards()
                    .get(&sent.card_id)
                    .filter(|card| card.state == "abandoned" && card.elicitation_id.is_none());
                if let (Some(abandoned), Some(id)) = (abandoned, update.elicitation_id) {
                    let filed = BudgetCard {
                        elicitation_id: Some(id),
                        sent_state: "sent".into(),
                        ..abandoned.clone()
                    };
                    ledger.stage_card(filed, now);
                }
            }
        });
    }
}
