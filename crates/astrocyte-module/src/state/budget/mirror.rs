use std::collections::{btree_map::Entry, BTreeMap, BTreeSet};
use std::sync::Arc;

use astrocyte_core::budget_holds::{store, Hold, HoldIndex};
use store::{BudgetCard, LimitEvent, LimitKey};

use super::SharedState;

/// In-memory grants, cards and reached events, shared by verdicts and ingest.
#[derive(Default)]
pub struct BudgetLedger {
    pub holds: HoldIndex,
    cards: BTreeMap<String, BudgetCard>,
    active_cards: BTreeMap<String, String>,
    events: BTreeMap<LimitKey, LimitEvent>,
    newest_committed_cursor: i64,
    pending: Batch,
    flushing: Option<Arc<Batch>>,
}

#[derive(Default)]
struct Batch {
    oldest_ms: Option<i64>,
    holds: BTreeMap<String, Hold>,
    cards: BTreeMap<String, BudgetCard>,
    events: Vec<LimitEvent>,
    prune: Option<Prune>,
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

impl BudgetLedger {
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
        true
    }

    pub fn cards(&self) -> &BTreeMap<String, BudgetCard> {
        &self.cards
    }

    pub fn stage_card(&mut self, card: BudgetCard, now: i64) {
        if self.cards.get(&card.card_id) == Some(&card) {
            return;
        }
        if card.state == "abandoned" {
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
    }

    pub(super) fn active_card(&self, request_id: &str) -> Option<&BudgetCard> {
        self.cards.get(self.active_cards.get(request_id)?)
    }

    pub(super) fn abandon_card(&mut self, mut card: BudgetCard, now: i64) {
        card.state = "abandoned".into();
        self.stage_card(card, now);
    }

    pub(super) fn abandon_open_cards(&mut self, hold_request_id: &str, now: i64) {
        let open: Vec<_> = self
            .active_cards
            .values()
            .filter_map(|id| self.cards.get(id))
            .filter(|card| {
                card.hold_request_id == hold_request_id
                    && (card.state == "pending"
                        || (card.state == "approved"
                            && self.holds.by_increment(&card.request_id).is_none()))
            })
            .cloned()
            .collect();
        for card in open {
            self.abandon_card(card, now);
        }
    }

    pub(super) fn abandon_all_cards(&mut self, now: i64) {
        let active: Vec<_> = self
            .active_cards
            .values()
            .filter_map(|id| self.cards.get(id))
            .cloned()
            .collect();
        for card in active {
            self.abandon_card(card, now);
        }
    }

    pub(super) fn durable_pending_cards(&self) -> impl Iterator<Item = &BudgetCard> {
        self.active_cards.values().filter_map(|id| {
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

    /// Latch the event immediately in memory. Its database cursor is only visible after commit.
    pub fn stage_event(&mut self, event: LimitEvent, now: i64) -> bool {
        let Entry::Vacant(slot) = self.events.entry(event.limit.clone()) else {
            return false;
        };
        slot.insert(event.clone());
        self.pending.events.push(event);
        self.pending.note_acknowledgement(now);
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
        let holds = store::load_holds(conn)?;
        let cards = store::load_cards(conn)?;
        let events = store::load_events(conn)?;
        let newest_committed_cursor = store::newest_event_cursor(conn)?;
        Ok(Self {
            holds,
            active_cards: cards
                .iter()
                .filter(|card| card.state != "abandoned")
                .map(|card| (card.request_id.clone(), card.card_id.clone()))
                .collect(),
            cards: cards
                .into_iter()
                .map(|card| (card.card_id.clone(), card))
                .collect(),
            events: events
                .into_iter()
                .map(|(_, event)| (event.limit.clone(), event))
                .collect(),
            newest_committed_cursor,
            ..Self::default()
        })
    }

    pub(super) fn stage_prune(
        &mut self,
        requests: Vec<String>,
        links_before_ms: i64,
        events_before_ms: i64,
    ) {
        let requests: BTreeSet<_> = requests.into_iter().collect();
        for request in &requests {
            self.holds.remove(request);
            self.pending.holds.remove(request);
        }
        self.cards
            .retain(|_, card| !requests.contains(&card.hold_request_id));
        self.active_cards
            .retain(|_, id| self.cards.contains_key(id));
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
    }

    fn start_flush(&mut self) -> Option<Arc<Batch>> {
        if self.flushing.is_none()
            && (self.pending.oldest_ms.is_some() || self.pending.prune.is_some())
        {
            self.flushing = Some(Arc::new(std::mem::take(&mut self.pending)));
        }
        self.flushing.clone()
    }
}

impl SharedState {
    // Only the budget worker flushes. Keep the failed batch in flight and let new
    // acknowledgements accumulate separately, so a retry cannot overwrite newer work.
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
                for hold in batch.holds.values() {
                    store::save_hold(tx, hold)?;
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
