use std::collections::{btree_map::Entry, BTreeMap, BTreeSet};
use std::sync::Arc;

use astrocyte_core::budget_holds::{
    store, Hold, HoldIndex, HoldOwner, Increment, PlacementId, RunIdentity, SavedField,
};
use cortexkit_role_budget::{Period, SpendLimit, Verdict};
use store::{BudgetCard, CardProof, CardTarget, LimitEvent, LimitKey};

use super::{close::CloseState, BudgetPeriods, SharedState};

type RunQuestions = BTreeMap<(LimitKey, Option<String>), BTreeSet<String>>;

pub(super) fn limit_key(limit: &SpendLimit, periods: BudgetPeriods) -> LimitKey {
    let start = if limit.period == Period::Day {
        periods.day.start_ms
    } else {
        periods.month.start_ms
    };
    LimitKey {
        scope: limit.scope.as_str().into(),
        scope_id: limit.id.clone().unwrap_or_else(|| "overall".into()),
        period_kind: limit.period.as_str().into(),
        period_start_ms: start,
        // Settings cap allowance amounts below the budget/v1 maximum of 2^53 - 1 nanos.
        limit_nanos: i64::try_from(limit.limit_nanos).expect("budget wire amounts fit in i64"),
    }
}

/// In-memory grants, cards and reached events, shared by verdicts and ingest.
#[derive(Default)]
pub struct BudgetLedger {
    pub holds: HoldIndex,
    cards: BTreeMap<String, BudgetCard>,
    active_cards: BTreeMap<String, String>,
    opted_cards: BTreeMap<String, BTreeSet<String>>,
    run_cards: BTreeMap<RunIdentity, RunQuestions>,
    run_targets: BTreeMap<PlacementId, BTreeSet<String>>,
    // An abandoned question can still have an Approvals ID waiting for withdrawal.
    restorable_cards: BTreeSet<String>,
    pub(super) price_cards: BTreeSet<String>,
    pub(super) noted_placements: BTreeSet<astrocyte_core::budget_holds::PlacementId>,
    new_unsent_cards: BTreeSet<String>,
    events: BTreeMap<LimitKey, LimitEvent>,
    newest_committed_cursor: i64,
    pending: Batch,
    flushing: Option<Arc<Batch>>,
    pub(super) close: CloseState,
}

#[derive(Default)]
struct Batch {
    oldest_ms: Option<i64>,
    holds: BTreeMap<String, Hold>,
    grants: store::GrantChanges,
    taken_hold_ids: BTreeMap<String, i64>,
    cards: BTreeMap<String, BudgetCard>,
    events: Vec<LimitEvent>,
    prune: Option<Prune>,
    retires_copied_cards: bool,
}

struct Prune {
    request_ids: BTreeSet<String>,
    links_before_ms: i64,
    events_before_ms: i64,
}

impl Batch {
    fn note_acknowledgement(&mut self, now: i64) {
        self.oldest_ms = Some(self.oldest_ms.map_or(now, |oldest| oldest.min(now)));
    }
}

fn ordinary_replay_eligible(card: &BudgetCard) -> bool {
    // Do not replay run questions or run-marked cards as ordinary cards.
    // The ordinary path cannot verify the runner, machine, or original placement.
    card.state != "abandoned"
        && card
            .filing_request
            .as_ref()
            .is_none_or(|request| request.run.is_absent())
        && !card.proof.is_damaged()
        && card.proof.as_ref().is_none_or(|proof| {
            !proof.is_damaged() && proof.run_mark.is_absent() && proof.first_use.is_absent()
        })
}

fn staged_incarnation(card: &BudgetCard) -> Option<i64> {
    let CardTarget::New {
        highest_issued_incarnation,
    } = card.proof.as_ref()?.target.as_ref()?
    else {
        return None;
    };
    Some(*highest_issued_incarnation)
}

fn tracks_placement(card: &BudgetCard) -> bool {
    card.names_run() || card.is_strict_placement() || staged_incarnation(card).is_some()
}

impl BudgetLedger {
    pub(super) fn is_closed(&self) -> bool {
        matches!(self.close, CloseState::Closed)
    }

    pub(super) fn start_closing(&mut self) -> bool {
        if !matches!(self.close, CloseState::Open) {
            return false;
        }
        self.close = CloseState::Closing { changed: false };
        true
    }

    pub(super) fn note_change(&mut self) {
        self.close.note_change();
    }

    pub(super) fn ready_to_close_cleanly(&self) -> bool {
        matches!(self.close, CloseState::Closing { changed: false })
            && self.flushing.is_none()
            && self.pending.oldest_ms.is_none()
            && self.pending.prune.is_none()
    }

    pub(super) fn close(&mut self) {
        self.close = CloseState::Closed;
    }

    pub(super) fn stage_grant(&mut self, placement: &str, request: &str, now: i64) {
        let hold = self.holds.by_request(placement).expect("just granted");
        self.pending.grants.note(hold, request);
        self.stage_hold(placement, now);
    }

    pub(super) fn place_hold(
        &mut self,
        hold_id: String,
        owner: HoldOwner,
        increment: Increment,
    ) -> Result<&Hold, String> {
        let previous = self.holds.highest_incarnation();
        let now = increment.granted_at_ms;
        let hold = self.holds.place(hold_id, owner, increment)?;
        if hold.incarnation() > previous {
            // A later placement or prune can remove the queued hold without
            // undoing its displacement of an older holder of this ID.
            self.pending
                .taken_hold_ids
                .insert(hold.hold_id().into(), hold.incarnation());
            self.pending.note_acknowledgement(now);
            self.close.note_change();
        }
        Ok(hold)
    }

    /// Stage a changed hold and its grants before releasing the budget lock.
    /// Returns false if the request has no hold.
    pub fn stage_hold(&mut self, request_id: &str, now: i64) -> bool {
        let Some(hold) = self.holds.by_request(request_id) else {
            return false;
        };
        self.pending
            .holds
            .insert(request_id.to_owned(), hold.clone());
        self.pending.note_acknowledgement(now);
        self.note_change();
        true
    }

    pub fn cards(&self) -> &BTreeMap<String, BudgetCard> {
        &self.cards
    }

    pub fn stage_card(&mut self, mut card: BudgetCard, now: i64) {
        if !self.cards.contains_key(&card.card_id)
            && card.is_outstanding()
            && card.hold_request_id == card.request_id
            && (card.names_run() || card.is_strict_placement())
            && card
                .proof
                .as_ref()
                .is_none_or(|proof| proof.target.is_absent())
        {
            if card.proof.is_absent() {
                card.proof = SavedField::Valid(CardProof::default());
            }
            if let Some(proof) = card.proof.as_mut() {
                proof.target = SavedField::Valid(CardTarget::New {
                    highest_issued_incarnation: self.holds.highest_incarnation(),
                });
            }
        }
        if self.cards.get(&card.card_id) == Some(&card) {
            return;
        }
        self.index_price_card(&card);
        self.index_opted_card(&card);
        self.index_run_card(&card);
        self.index_restorable_card(&card);
        let eligible = ordinary_replay_eligible(&card);
        if (eligible || card.names_run()) && card.state == "pending" && card.sent_state == "unsent"
        {
            // Only a draft created in this process is known not to have reached Cingulate.
            if !self.cards.contains_key(&card.card_id) {
                self.new_unsent_cards.insert(card.card_id.clone());
            }
        } else {
            self.new_unsent_cards.remove(&card.card_id);
        }
        if !eligible {
            if self.active_cards.get(&card.request_id) == Some(&card.card_id) {
                self.active_cards.remove(&card.request_id);
            }
        } else {
            self.active_cards
                .insert(card.request_id.clone(), card.card_id.clone());
        }
        self.cards.insert(card.card_id.clone(), card.clone());
        self.pending.cards.insert(card.card_id.clone(), card);
        self.pending.note_acknowledgement(now);
        self.note_change();
    }

    pub(super) fn active_card(&self, request_id: &str) -> Option<&BudgetCard> {
        self.cards.get(self.active_cards.get(request_id)?)
    }

    fn index_opted_card(&mut self, card: &BudgetCard) {
        if card.state != "abandoned" && card.first_use().is_none() && tracks_placement(card) {
            self.opted_cards
                .entry(card.request_id.clone())
                .or_default()
                .insert(card.card_id.clone());
        } else if let Entry::Occupied(mut entry) = self.opted_cards.entry(card.request_id.clone()) {
            entry.get_mut().remove(&card.card_id);
            if entry.get().is_empty() {
                entry.remove();
            }
        }
    }

    fn index_run_card(&mut self, card: &BudgetCard) {
        let Some((run, _)) = card.named_run() else {
            return;
        };
        if let Some(CardTarget::Existing { placement, .. }) =
            card.proof.as_ref().and_then(|proof| proof.target.as_ref())
        {
            if card.is_outstanding() {
                self.run_targets
                    .entry(placement.clone())
                    .or_default()
                    .insert(card.card_id.clone());
            } else if let Entry::Occupied(mut targets) = self.run_targets.entry(placement.clone()) {
                targets.get_mut().remove(&card.card_id);
                if targets.get().is_empty() {
                    targets.remove();
                }
            }
        }
        let scope = (card.limit.clone(), card.credential_id.clone());
        if matches!(card.state.as_str(), "pending" | "approved") {
            self.run_cards
                .entry(run)
                .or_default()
                .entry(scope)
                .or_default()
                .insert(card.card_id.clone());
        } else if let Entry::Occupied(mut entry) = self.run_cards.entry(run) {
            if let Entry::Occupied(mut questions) = entry.get_mut().entry(scope) {
                questions.get_mut().remove(&card.card_id);
                if questions.get().is_empty() {
                    questions.remove();
                }
            }
            if entry.get().is_empty() {
                entry.remove();
            }
        }
    }

    pub(super) fn run_card(&self, request_id: &str) -> Option<&BudgetCard> {
        self.opted_cards
            .get(request_id)?
            .iter()
            .rev()
            .filter_map(|id| self.cards.get(id))
            .find(|card| card.names_run())
    }

    pub(super) fn cards_for_run(&self, run: &RunIdentity) -> impl Iterator<Item = &BudgetCard> {
        self.run_cards
            .get(run)
            .into_iter()
            .flat_map(|questions| questions.values().flatten())
            .map(|id| &self.cards[id])
    }

    pub(super) fn live_run_cards(&self) -> impl Iterator<Item = &BudgetCard> {
        self.run_cards
            .values()
            .flat_map(|questions| questions.values().flatten())
            .map(|id| &self.cards[id])
    }

    pub(super) fn live_runs(&self) -> impl Iterator<Item = &RunIdentity> {
        self.run_cards.keys()
    }

    pub(super) fn run_cards_targeting(&self, hold: &Hold) -> impl Iterator<Item = &BudgetCard> {
        self.run_targets
            .get(&hold.placement_id())
            .into_iter()
            .flatten()
            .map(|id| &self.cards[id])
    }

    pub(super) fn abandon_run(&mut self, run: &RunIdentity, now: i64) {
        let cards: Vec<_> = self.cards_for_run(run).cloned().collect();
        for card in cards {
            self.abandon_card(card, now);
        }
    }

    /// End the approval that was given for a run when Routing asked for this hold, if
    /// the hold is given back before the run used it. No runner reports the end of a
    /// run that never started, so the approval would otherwise last all period.
    pub(super) fn abandon_placement_approval(&mut self, request_id: &str, now: i64) {
        let Some(run) = self
            .holds
            .by_request(request_id)
            .and_then(Hold::placement_terms)
            .and_then(|terms| terms.placed_for.as_ref())
        else {
            return;
        };
        let given: Vec<_> = self
            .cards_for_run(run)
            .filter(|card| {
                card.names_run_for_routing()
                    && card.first_use().is_some()
                    && card.request_id == request_id
            })
            .cloned()
            .collect();
        for card in given {
            self.abandon_card(card, now);
        }
    }

    pub(super) fn abandon_unplaced_run_cards(&mut self, hold_id: &str, spender: &str, now: i64) {
        let cards: Vec<_> = self
            .run_cards
            .iter()
            .filter(|(run, _)| run.runner.as_str() == spender)
            .flat_map(|(_, questions)| questions.values().flatten())
            .map(|id| &self.cards[id])
            .filter(|card| card.is_outstanding() && card.hold_id.as_deref() == Some(hold_id))
            .cloned()
            .collect();
        for card in cards {
            self.abandon_card(card, now);
        }
    }

    pub(super) fn placement_check_card(&self, request_id: &str) -> Option<&BudgetCard> {
        self.active_card(request_id)
            .or_else(|| self.run_card(request_id))
    }

    pub(super) fn pending_peer_card(&self, request_id: &str) -> Option<&BudgetCard> {
        self.placement_check_card(request_id)
            .filter(|card| card.state == "pending")
    }

    pub(super) fn expire_run_questions(&mut self, now: i64) {
        let due: Vec<_> = self
            .live_run_cards()
            .filter(|card| super::cards::expired_run_question(card, now))
            .cloned()
            .collect();
        for card in due {
            self.expire_run_question(card, now);
        }
    }

    pub(super) fn expire_run_request(&mut self, request_id: &str, now: i64) {
        if let Some(card) = self
            .run_card(request_id)
            .filter(|card| super::cards::expired_run_question(card, now))
            .cloned()
        {
            self.expire_run_question(card, now);
        }
    }

    pub(super) fn expire_run_question(&mut self, mut card: BudgetCard, now: i64) {
        if card.state == "pending" {
            card.state = "timed_out".into();
            self.stage_card(card, now);
        } else {
            self.abandon_card(card, now);
        }
    }

    pub(super) fn is_marked_placement_card(card: &BudgetCard) -> bool {
        card.hold_request_id == card.request_id && tracks_placement(card)
    }

    pub(super) fn abandon_superseding_cards(&mut self, request_id: &str, now: i64) {
        let superseding: Vec<_> = self
            .opted_cards
            .get(request_id)
            .into_iter()
            .flatten()
            .filter_map(|id| self.cards.get(id))
            .filter(|card| Self::is_marked_placement_card(card))
            .cloned()
            .collect();
        for card in superseding {
            self.abandon_card(card, now);
        }
    }

    pub(super) fn never_attempted_card(&self, card_id: &str) -> bool {
        self.new_unsent_cards.contains(card_id)
    }

    pub(super) fn note_card_send_attempt(&mut self, card_id: &str) {
        if self.new_unsent_cards.remove(card_id) {
            self.note_change();
        }
    }

    pub(super) fn abandon_card(&mut self, mut card: BudgetCard, now: i64) {
        card.state = "abandoned".into();
        self.stage_card(card, now);
    }

    fn index_restorable_card(&mut self, card: &BudgetCard) {
        if matches!(card.state.as_str(), "pending" | "approved")
            || (card.state == "abandoned"
                && card.answered_at_ms.is_none()
                && card.elicitation_id.is_some())
        {
            self.restorable_cards.insert(card.card_id.clone());
        } else {
            self.restorable_cards.remove(&card.card_id);
        }
    }

    pub(super) fn retire_copied_cards(&mut self, computer: &str, moved: bool, now: i64) -> bool {
        // A run card can reach disk before the ledger first saves the ID of
        // its host computer. In that case use the computer ID on the card.
        let copied: Vec<_> = self
            .restorable_cards
            .iter()
            .map(|id| &self.cards[id])
            .filter(|card| moved || card.named_run().is_some_and(|(_, saved)| saved != computer))
            .cloned()
            .collect();
        if copied.is_empty() {
            return false;
        }
        self.pending.retires_copied_cards = true;
        for mut card in copied {
            card.elicitation_id = None;
            self.abandon_card(card, now);
        }
        true
    }

    pub(super) fn copy_retirement_pending(&self) -> bool {
        self.pending.retires_copied_cards
            || self
                .flushing
                .as_ref()
                .is_some_and(|batch| batch.retires_copied_cards)
    }

    pub(super) fn abandon_open_cards(&mut self, hold_request_id: &str, hold_id: &str, now: i64) {
        let open: Vec<_> = self
            .active_cards
            .values()
            .chain(self.opted_cards.values().flatten().filter(|id| {
                self.cards
                    .get(*id)
                    .is_some_and(|card| !ordinary_replay_eligible(card))
            }))
            .filter_map(|id| self.cards.get(id))
            .filter(|card| {
                card.hold_request_id == hold_request_id
                    && card.is_outstanding()
                    && if tracks_placement(card) {
                        card.hold_id.as_deref() == Some(hold_id)
                    } else {
                        card.state == "pending"
                            || self.holds.by_increment(&card.request_id).is_none()
                    }
            })
            .cloned()
            .collect();
        for card in open {
            self.abandon_card(card, now);
        }
    }

    pub(super) fn ordinary_cards(&self) -> impl Iterator<Item = &BudgetCard> {
        self.active_cards
            .values()
            .filter_map(|id| self.cards.get(id))
            .filter(|card| !super::media::is_alfonso_card(card))
    }

    /// Put aside the cards about a day or a month that is over. The next question of
    /// their request is about the new one.
    pub(super) fn abandon_ended_cards(&mut self, periods: BudgetPeriods, now: i64) {
        let ended: Vec<_> = self
            .ordinary_cards()
            .filter(|card| card.state == "pending")
            .filter(|card| {
                let current = if card.limit.period_kind == "day" {
                    periods.day.start_ms
                } else {
                    periods.month.start_ms
                };
                card.limit.period_start_ms != current
            })
            .cloned()
            .collect();
        for card in ended {
            self.abandon_card(card, now);
        }
    }

    /// Cards that were put aside without an answer, so that a person can still see
    /// them although an answer changes nothing any more.
    pub(super) fn unanswered_abandoned_cards(&self) -> impl Iterator<Item = &BudgetCard> {
        self.restorable_cards
            .iter()
            .map(|id| &self.cards[id])
            .filter(|card| card.state == "abandoned")
    }

    pub(super) fn durable_pending_cards(&self) -> impl Iterator<Item = &BudgetCard> {
        let run = self.run_cards.values().flat_map(|q| q.values().flatten());
        self.active_cards.values().chain(run).filter_map(|id| {
            let card = self.cards.get(id)?;
            (card.state == "pending"
                && !self.pending.cards.contains_key(id)
                && !self
                    .flushing
                    .as_ref()
                    .is_some_and(|batch| batch.cards.contains_key(id)))
            .then_some(card)
        })
    }

    pub fn events(&self) -> &BTreeMap<LimitKey, LimitEvent> {
        &self.events
    }

    /// Interpret a configured limit with its current counted spend and period bounds.
    pub fn limit_reached(&self, limit: &SpendLimit, periods: BudgetPeriods) -> bool {
        limit.spent_nanos >= limit.limit_nanos
            || self.events.contains_key(&limit_key(limit, periods))
    }

    pub(super) fn stage_verdict_event(
        &mut self,
        reply: &Verdict,
        periods: BudgetPeriods,
        request_id: &str,
        spender_module: &str,
        owner: &HoldOwner,
        now: i64,
    ) {
        let (limit, decision, card_id) = match reply {
            Verdict::Refuse { limit } => (limit, "refuse", None),
            Verdict::Pending { limit, card_id } => (limit, "pending", Some(card_id.clone())),
            _ => return,
        };
        self.stage_event(
            LimitEvent {
                at_ms: now,
                limit: limit_key(limit, periods),
                // Verdict projection caps counted spend at the budget/v1 maximum of 2^53 - 1 nanos.
                spent_nanos: i64::try_from(limit.spent_nanos)
                    .expect("budget wire amounts fit in i64"),
                resets_at_ms: i64::try_from(limit.resets_at_ms)
                    .expect("budget reset boundary was computed as i64"),
                decision: decision.into(),
                card_id,
                request_id: request_id.into(),
                spender_module: spender_module.into(),
                agent_id: owner.agent_id.clone(),
                project_id: owner.project_id.clone(),
            },
            now,
        );
    }

    /// Latch the event immediately in memory. Its database cursor is only visible after commit.
    pub fn stage_event(&mut self, event: LimitEvent, now: i64) -> bool {
        let Entry::Vacant(slot) = self.events.entry(event.limit.clone()) else {
            return false;
        };
        slot.insert(event.clone());
        self.pending.events.push(event);
        self.pending.note_acknowledgement(now);
        self.note_change();
        true
    }

    pub fn newest_committed_cursor(&self) -> i64 {
        self.newest_committed_cursor
    }

    pub fn mirror_lag_ms(&self, now: i64) -> i64 {
        [
            self.pending.oldest_ms,
            self.flushing.as_ref().and_then(|batch| batch.oldest_ms),
        ]
        .into_iter()
        .flatten()
        .min()
        .map_or(0, |oldest| now.saturating_sub(oldest).max(0))
    }

    pub(super) fn load(conn: &rusqlite::Connection) -> rusqlite::Result<Self> {
        let mut holds = store::load_holds(conn)?;
        let linked = store::linked_incarnations(conn)?;
        let cards = store::load_cards(conn)?;
        let events = store::load_events(conn)?;
        let newest_committed_cursor = store::newest_event_cursor(conn)?;
        for card in &cards {
            if let Some(proof) = card.proof.as_ref() {
                holds.observe_incarnation(proof.highest_incarnation());
            }
        }
        let mut ledger = Self {
            holds,
            events: events
                .into_iter()
                .map(|(_, event)| (event.limit.clone(), event))
                .collect(),
            newest_committed_cursor,
            ..Self::default()
        };
        let now = crate::state::now_ms();
        for (request, incarnation) in &linked {
            if ledger.holds.note_lost_successor(request, *incarnation) {
                ledger.stage_hold(request, now);
            }
        }
        for card in cards {
            let spent = card.is_outstanding()
                && staged_incarnation(&card).is_some_and(|staged| {
                    linked
                        .get(&card.request_id)
                        .is_some_and(|&latest| latest > staged)
                });
            if spent || (card.state != "abandoned" && super::cards::damaged_saved_authority(&card))
            {
                ledger.abandon_card(card, now);
            } else {
                if ordinary_replay_eligible(&card) {
                    ledger
                        .active_cards
                        .insert(card.request_id.clone(), card.card_id.clone());
                }
                ledger.index_price_card(&card);
                ledger.index_opted_card(&card);
                ledger.index_run_card(&card);
                ledger.index_restorable_card(&card);
                ledger.cards.insert(card.card_id.clone(), card);
            }
        }
        Ok(ledger)
    }

    pub(super) fn stage_prune(
        &mut self,
        requests: Vec<String>,
        links_before_ms: i64,
        events_before_ms: i64,
    ) {
        let protected: BTreeSet<_> = self
            .opted_cards
            .values()
            .flatten()
            .filter_map(|id| self.cards.get(id))
            .filter(|card| card.is_outstanding())
            .map(|card| card.hold_request_id.as_str())
            .collect();
        let requests: BTreeSet<_> = requests
            .into_iter()
            .filter(|request| !protected.contains(request.as_str()))
            .collect();
        for request in &requests {
            self.holds.remove(request);
            self.pending.holds.remove(request);
        }
        self.cards
            .retain(|_, card| !requests.contains(&card.hold_request_id));
        self.active_cards
            .retain(|_, id| self.cards.contains_key(id));
        self.new_unsent_cards
            .retain(|id| self.cards.contains_key(id));
        self.price_cards.retain(|id| self.cards.contains_key(id));
        self.restorable_cards
            .retain(|id| self.cards.contains_key(id));
        self.opted_cards.retain(|_, ids| {
            ids.retain(|id| self.cards.contains_key(id));
            !ids.is_empty()
        });
        self.run_targets.retain(|_, ids| {
            ids.retain(|id| self.cards.contains_key(id));
            !ids.is_empty()
        });
        self.run_cards.retain(|_, questions| {
            questions.retain(|_, ids| {
                ids.retain(|id| self.cards.contains_key(id));
                !ids.is_empty()
            });
            !questions.is_empty()
        });
        self.pending
            .cards
            .retain(|_, card| !requests.contains(&card.hold_request_id));
        self.events
            .retain(|_, event| event.at_ms >= events_before_ms);
        self.pending
            .events
            .retain(|event| event.at_ms >= events_before_ms);

        let prune = self.pending.prune.get_or_insert_with(|| Prune {
            request_ids: BTreeSet::new(),
            links_before_ms,
            events_before_ms,
        });
        prune.request_ids.extend(requests);
        prune.links_before_ms = prune.links_before_ms.max(links_before_ms);
        prune.events_before_ms = prune.events_before_ms.max(events_before_ms);
        self.note_change();
    }

    fn start_flush(&mut self) -> Option<Arc<Batch>> {
        if self.is_closed() {
            return None;
        }
        if self.flushing.is_none()
            && (self.pending.oldest_ms.is_some() || self.pending.prune.is_some())
        {
            self.flushing = Some(Arc::new(std::mem::take(&mut self.pending)));
        }
        self.flushing.clone()
    }
}

impl SharedState {
    // The budget worker flushes until it joins, then the sealer does the final drain.
    // Keep a failed batch separate so its retry cannot overwrite newer work.
    pub(super) fn flush_budget_mirror(&self) -> Result<bool, String> {
        let Some(batch) = self.with_budget_ledger(|ledger, _, _| ledger.start_flush()) else {
            return Ok(false);
        };
        let (cursor, links_pruned) = self.ordered_write(|tx| {
            let write = || -> rusqlite::Result<_> {
                let mut links_pruned = false;
                if let Some(prune) = &batch.prune {
                    // A request can place a new hold after being pruned in memory. Delete the
                    // old row first so the same batch can save the new hold and its increments.
                    let request_ids: Vec<_> = prune.request_ids.iter().cloned().collect();
                    links_pruned = store::prune(tx, &request_ids, prune.links_before_ms)?;
                    tx.execute(
                        "DELETE FROM spend_limit_event WHERE at_ms<?1",
                        [prune.events_before_ms],
                    )?;
                }
                batch.grants.save(tx, &batch.holds)?;
                for (id, incarnation) in &batch.taken_hold_ids {
                    store::displace_hold(tx, id, *incarnation)?;
                }
                for card in batch.cards.values() {
                    store::save_card(tx, card)?;
                }
                for event in &batch.events {
                    store::append_event(tx, event)?;
                }
                let cursor = if batch.events.is_empty() {
                    None
                } else {
                    Some(store::newest_event_cursor(tx)?)
                };
                Ok((cursor, links_pruned))
            };
            // Budget-table writes do not change the report or usage watermark.
            write()
                .map(|cursor| (cursor, false))
                .map_err(|error| error.to_string())
        })?;
        self.with_budget_ledger(|ledger, _, _| {
            ledger.flushing = None;
            if let Some(cursor) = cursor {
                ledger.newest_committed_cursor = cursor;
            }
        });
        if links_pruned {
            // Removing old links can change both ownership and matched totals.
            self.0.budget.wake();
        }
        Ok(true)
    }
}
