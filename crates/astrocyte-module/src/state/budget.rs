use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use astrocyte_core::allowance::{read_usage, Billing, DayFractions};
use astrocyte_core::budget_holds::{store, MatchedByRequest, ReservationMatches, RunIdentity};
use astrocyte_core::budget_hours::run_prices::RunPrices;
use astrocyte_core::budget_hours::{
    install_hour_marks, take_hour_marks, Hour, HourlySpend, PaidExtrasByScope,
};
use astrocyte_core::budget_periods::{previous_month_start_ms, BudgetPeriods, BudgetTimezone};
use astrocyte_core::budget_totals::{read_billed, read_priced, BudgetTotals};
use astrocyte_core::ingest::{EventRecordOutcome, RecordDisposition};
use astrocyte_core::run_event::budget_ends;
use rusqlite::{Connection, Transaction};

use super::{now_ms, SharedState, StateOpenError, StateStore, StoreFailure};

mod admission;
mod allowance;
mod cards;
mod close;
mod fleet;
mod match_index;
mod media;
mod mirror;
mod paid_extras;
mod run_amount;
mod status;
mod unknown_payer;

pub(super) use close::consume_close_proof;
pub use close::BudgetHandlerGuard;
use match_index::{LinkDelta, MatchIndex};
pub use mirror::BudgetLedger;

const RECONCILE_INTERVAL: Duration = Duration::from_secs(30);
const MIRROR_INTERVAL: Duration = Duration::from_secs(1);
/// How often a pass also drops old holds.
const PRUNE_INTERVAL: Duration = Duration::from_secs(60 * 60);
/// How often a pass also checks the totals kept in memory against the whole ledger,
/// and how long the first check waits after a start. It reads every paid call, which
/// is gigabytes on a ledger with months of them.
const CHECK_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
const FIRST_CHECK_AFTER: Duration = Duration::from_secs(60 * 60);
/// How often the running budget thread saves the hours kept in memory.
const SAVE_INTERVAL: Duration = Duration::from_secs(10 * 60);
/// While it runs, only hours that ended this long ago are saved. A later hour
/// and the undated calls still grow, and each call would make the row old again.
const SAVE_AFTER_MS: i64 = 2 * 60 * 60 * 1_000;
/// The most hours one transaction saves, so that a save never holds up other
/// writes for long.
const SAVE_HOURS: usize = 500;
const EVENT_RETENTION_MS: i64 = 90 * 24 * 60 * 60 * 1_000;

/// What a pass does beside bringing the totals up to date.
#[derive(Clone, Copy, Default)]
struct Upkeep {
    /// Drop old holds.
    prune: bool,
    /// Compare the totals kept in memory with the whole ledger.
    check: bool,
}

pub(super) fn install_writer_marker(conn: &Connection) -> rusqlite::Result<()> {
    // The marker follows transaction and savepoint rollback. Keep its table
    // and triggers TEMP so this writer's notification adds no durable schema.
    conn.execute_batch(
        "CREATE TEMP TABLE budget_dirty (touched INTEGER PRIMARY KEY CHECK(touched=1));
         CREATE TEMP TRIGGER budget_dirty_event AFTER INSERT ON main.usage_event
         WHEN NEW.charge_basis='metered_api' BEGIN
             INSERT OR IGNORE INTO budget_dirty VALUES (1);
         END;
         CREATE TEMP TRIGGER budget_dirty_basis AFTER UPDATE OF charge_basis ON main.usage_event
         WHEN OLD.charge_basis IS NOT NEW.charge_basis
              AND (NEW.charge_basis='metered_api' OR OLD.charge_basis='metered_api') BEGIN
             INSERT OR IGNORE INTO budget_dirty VALUES (1);
         END;
         CREATE TEMP TRIGGER budget_dirty_charge AFTER INSERT ON main.priced_charge
         WHEN NEW.charge_basis='metered_api' OR EXISTS (
             SELECT 1 FROM usage_event e WHERE e.event_key=NEW.event_key AND e.charge_basis='metered_api'
         ) BEGIN
             INSERT OR IGNORE INTO budget_dirty VALUES (1);
         END;
         CREATE TEMP TRIGGER budget_dirty_broca_owner AFTER INSERT ON main.broca_scope_stamp
         WHEN EXISTS (SELECT 1 FROM usage_event e WHERE e.event_key=NEW.event_key AND e.charge_basis='metered_api') BEGIN
             INSERT OR IGNORE INTO budget_dirty VALUES (1);
         END;
         CREATE TEMP TRIGGER budget_dirty_media_owner AFTER INSERT ON main.media_caller
         WHEN EXISTS (SELECT 1 FROM usage_event e WHERE e.event_key=NEW.event_key AND e.charge_basis='metered_api') BEGIN
             INSERT OR IGNORE INTO budget_dirty VALUES (1);
         END;",
    )?;
    match_index::install_link_marks(conn)?;
    install_hour_marks(conn)
}

/// What one write transaction means for the budget, read before it commits and
/// applied by [`BudgetState::settle_write`] after.
struct Writes {
    reconcile: bool,
    /// Hours to read again although their revisions did not move.
    hours: Vec<Hour>,
    links: Vec<LinkDelta>,
}

/// Owns the announcements of one ordered writer, including those made while
/// reading a hold. Drop clears them on every rollback path.
pub(super) struct BudgetWrite<'a>(Option<&'a BudgetState>);

impl<'a> BudgetWrite<'a> {
    pub(super) fn new(budget: &'a BudgetState) -> Self {
        Self(Some(budget))
    }

    pub(super) fn discard_leftovers(tx: &Transaction<'_>) -> rusqlite::Result<()> {
        match_index::clear_link_marks(tx)
    }

    pub(super) fn prepare(
        &self,
        tx: &mut Transaction<'_>,
        discarded: rusqlite::Result<()>,
    ) -> PreparedWrite {
        let budget = self.0.expect("budget write is open");
        let take = || -> rusqlite::Result<Writes> {
            discarded?;
            // If any read fails, leave all the marks in their tables. In particular,
            // the next write must discard, not apply, these link deltas.
            let marks = tx.savepoint()?;
            let changes = marks
                .prepare_cached("DELETE FROM temp.budget_dirty")?
                .execute([])?;
            let hours = take_hour_marks(&marks)?;
            #[cfg(test)]
            if budget
                .fail_next_mark_read
                .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                return Err(rusqlite::Error::InvalidQuery);
            }
            let links = match_index::take_link_marks(&marks)?;
            marks.commit()?;
            Ok(Writes {
                // Remember links to subscription calls for retries without
                // recalculating spending. A pay-per-use link marks its hour;
                // changing who paid marks the event itself.
                reconcile: changes != 0 || !hours.is_empty(),
                hours,
                links,
            })
        };
        let writes = take().inspect_err(|error| {
            tracing::warn!(%error, "could not read budget reconciliation marks");
        });
        {
            let mut published = budget
                .published
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match &writes {
                Ok(writes) => {
                    published
                        .matched
                        .announce_marks(&writes.links, false, !writes.hours.is_empty())
                }
                Err(_) => published.matched.announce_marks(&[], true, false),
            }
        }
        PreparedWrite(writes)
    }

    pub(super) fn committed(mut self, prepared: PreparedWrite) {
        self.0
            .take()
            .expect("budget write is open")
            .settle_write(Some(prepared));
    }
}

pub(super) struct PreparedWrite(rusqlite::Result<Writes>);

impl Drop for BudgetWrite<'_> {
    fn drop(&mut self) {
        if let Some(budget) = self.0.take() {
            budget.settle_write(None);
        }
    }
}

enum LimitProblem {
    TimeZone(&'static str),
    Reconciliation(String),
}

impl LimitProblem {
    fn detail(&self) -> &str {
        match self {
            Self::TimeZone(message) => message,
            Self::Reconciliation(message) => message,
        }
    }
}

struct Published {
    running_handlers: usize,
    handler_panicked: bool,
    ledger: BudgetLedger,
    fleet: fleet::FleetTotals,
    matched: MatchIndex,
    run_prices: RunPrices,
    /// Hours committed writes marked since the last pass took them.
    marked_hours: BTreeSet<Hour>,
    allowances: allowance::Snapshot,
    media_prices: media::Prices,
    totals: Option<Arc<BudgetTotals>>,
    undo_spending: UndoSpending,
    paid_extras: paid_extras::LocalPaidExtras,
    merged_paid_extras_overflows: status::PaidExtrasOverflows,
    zone: BudgetTimezone,
    problem: Option<LimitProblem>,
    card_capabilities: Option<cards::Capabilities>,
    card_unavailable: bool,
    unresolved_unmatched_metered_calls: i64,
    last_status: Option<Arc<status::StatusBody>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum UndoSpending {
    Ready,
    Importing,
    RefreshTotals,
}

impl Published {
    fn retire_obsolete_run_cards(&mut self, settings: &crate::config::SpendLimits, now: i64) {
        let periods = BudgetPeriods::at(now, self.zone.zone());
        self.ledger
            .retire_obsolete_run_cards(settings, periods, now);
    }

    fn new(zone: BudgetTimezone) -> Self {
        Self {
            running_handlers: 0,
            handler_panicked: false,
            ledger: BudgetLedger::default(),
            fleet: fleet::FleetTotals::default(),
            matched: MatchIndex::default(),
            run_prices: RunPrices::default(),
            marked_hours: BTreeSet::new(),
            allowances: allowance::Snapshot::default(),
            media_prices: media::Prices::default(),
            totals: None,
            undo_spending: UndoSpending::Ready,
            paid_extras: paid_extras::LocalPaidExtras::default(),
            merged_paid_extras_overflows: status::PaidExtrasOverflows::default(),
            zone,
            problem: None,
            card_capabilities: None,
            card_unavailable: false,
            unresolved_unmatched_metered_calls: 0,
            last_status: None,
        }
    }

    /// The last totals, if they cover the day and the month that contain `now`
    /// in the time zone in effect. They don't after midnight, or after a change of
    /// the time zone moved midnight, until the next pass has read the new day.
    fn current_totals(&self, now: i64) -> Option<&Arc<BudgetTotals>> {
        if self.undo_spending != UndoSpending::Ready {
            return None;
        }
        let periods = BudgetPeriods::at(now, self.zone.zone())?;
        self.totals
            .as_ref()
            .filter(|totals| totals.periods == periods)
    }
}

#[derive(Default)]
struct Signal {
    pending: bool,
    stopping: bool,
    running: bool,
    last_catch_up: Option<Instant>,
}

pub(super) struct BudgetState {
    published: RwLock<Published>,
    fleet_disk: Mutex<fleet::StoredFleet>,
    card_gates: cards::Gates,
    status_watch: status::StatusWatch,
    allowance_catalog: RwLock<allowance::CatalogUnits>,
    unknown_payers: Mutex<Option<unknown_payer::Counts>>,
    signal: Mutex<Signal>,
    ready: Condvar,
    /// The spend inputs kept between passes. Only a pass and a save take this
    /// lock. A pass holds it from before its read snapshot opens until the results
    /// are ready, and a save takes the writer lock while holding it.
    hours: Mutex<HourlySpend>,
    /// Tests compare every pass with the whole ledger and fail on a difference.
    /// Turn it off to run the passes as the service does.
    #[cfg(test)]
    check_every_pass: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    checks: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    fail_next_mark_read: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    mark_settlement_pause: Mutex<MarkSettlementPause>,
}

#[cfg(test)]
type MarkSettlementPause = [Option<Box<dyn FnOnce() + Send>>; 2];

impl BudgetState {
    pub(super) fn new(configured: Option<BudgetTimezone>) -> Self {
        Self {
            published: RwLock::new(Published::new(
                configured.unwrap_or_else(BudgetTimezone::system),
            )),
            fleet_disk: Mutex::default(),
            card_gates: cards::Gates::default(),
            status_watch: status::StatusWatch::default(),
            allowance_catalog: RwLock::default(),
            unknown_payers: Mutex::default(),
            signal: Mutex::default(),
            ready: Condvar::new(),
            hours: Mutex::default(),
            #[cfg(test)]
            check_every_pass: true.into(),
            #[cfg(test)]
            checks: 0.into(),
            #[cfg(test)]
            fail_next_mark_read: false.into(),
            #[cfg(test)]
            mark_settlement_pause: Mutex::default(),
        }
    }

    fn settle_write(&self, prepared: Option<PreparedWrite>) {
        let mut published = self
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (deltas, reconcile) = match prepared.map(|value| value.0) {
            Some(Ok(writes)) => {
                published.marked_hours.extend(writes.hours);
                (Some(writes.links), writes.reconcile)
            }
            Some(Err(_)) => (Some(Vec::new()), true),
            None => (None, false),
        };
        let (retry, inconsistent) = published.matched.settle(deltas);
        drop(published);
        if let Some(request_id) = inconsistent {
            tracing::warn!(%request_id, "inconsistent committed budget link counts");
        }
        if retry || reconcile {
            self.wake();
        }
    }

    #[cfg(test)]
    pub(super) fn pause_mark_settlement_for_test(&self, after_commit: bool) {
        let pause = self.mark_settlement_pause.lock().unwrap()[usize::from(after_commit)].take();
        if let Some(pause) = pause {
            pause();
        }
    }

    pub(super) fn update_timezone(&self, configured: Option<BudgetTimezone>) {
        let zone = configured.unwrap_or_else(BudgetTimezone::system);
        let mut published = self
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if published.ledger.is_closed() {
            return;
        }
        published.zone = zone;
        published.problem = zone.health_detail().map(LimitProblem::TimeZone);
        published.ledger.note_change();
        self.wake();
    }

    pub(super) fn wake(&self) {
        let mut signal = self
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        signal.pending = true;
        self.ready.notify_one();
    }

    // Simultaneous retries must not start one read per spender when the store
    // is slow. Real spending changes still wake the worker immediately.
    fn request_catch_up(&self, now: Instant) {
        let mut signal = self
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if signal
            .last_catch_up
            .is_some_and(|last| now.saturating_duration_since(last) < Duration::from_secs(1))
        {
            return;
        }
        signal.last_catch_up = Some(now);
        signal.pending = true;
        self.ready.notify_one();
    }

    pub(super) fn detail(&self) -> Option<String> {
        let published = self
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let detail = published.problem.as_ref().map(LimitProblem::detail);
        if !published.card_unavailable {
            return detail.map(str::to_owned);
        }
        let card = format!(
            "Spend limit cards require a serving Cingulate with {}",
            cards::REQUESTER
        );
        Some(detail.map_or_else(|| card.clone(), |detail| format!("{detail}; {card}")))
    }

    /// Which of its problems the budget part of health has, for the sentence
    /// that people see.
    pub(super) fn name_problems(&self, reasons: &mut super::health_summary::Reasons<'_>) {
        let published = self
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        reasons.approvals_missing = published.card_unavailable;
        reasons.time_zone_unknown = matches!(published.problem, Some(LimitProblem::TimeZone(_)));
        reasons.limits_failed = matches!(published.problem, Some(LimitProblem::Reconciliation(_)));
    }

    fn wait(&self, deadline: Instant) -> Option<bool> {
        let signal = self
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (mut signal, _) = self
            .ready
            .wait_timeout_while(
                signal,
                deadline.saturating_duration_since(Instant::now()),
                |signal| !signal.stopping && !signal.pending,
            )
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (!signal.stopping).then(|| std::mem::take(&mut signal.pending))
    }
}

impl SharedState {
    pub(super) fn await_undo_spending(&self) {
        self.0.budget.published.write().unwrap().undo_spending = UndoSpending::Importing;
    }

    pub(crate) fn finish_undo_spending(&self) {
        self.0.budget.published.write().unwrap().undo_spending = UndoSpending::RefreshTotals;
        self.0.budget.wake();
    }

    pub(crate) fn allowance_time_zone(&self) -> BudgetTimezone {
        self.0.budget.published.read().unwrap().zone
    }

    /// Settings, not a repeat from a spender, retire a question about an old limit.
    pub(super) fn retire_changed_questions(&self, settings: &crate::config::SpendLimits, now: i64) {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if published.ledger.is_closed() {
            return;
        }
        let disabled = settings.at_limit == crate::config::AtLimit::Refuse;
        let obsolete: Vec<_> = published
            .ledger
            .ordinary_cards()
            .filter(|card| {
                disabled
                    || (card.state == "pending" && !published.same_challenge(card, settings, now))
            })
            .cloned()
            .collect();
        for card in obsolete {
            published.ledger.abandon_card(card, now);
        }
        published.retire_obsolete_run_cards(settings, now);
        if disabled {
            published.card_unavailable = false;
        }
    }

    /// Snapshot the owner from the in-memory hold, even if it is closed or not yet durable.
    pub(super) fn link_budget_event(
        &self,
        tx: &Transaction<'_>,
        outcome: &EventRecordOutcome,
        request_id: Option<&str>,
        at: i64,
    ) -> rusqlite::Result<()> {
        let Some(request_id) =
            request_id.filter(|_| outcome.disposition == RecordDisposition::Recorded)
        else {
            return Ok(());
        };
        let hold = {
            let mut published = self
                .0
                .budget
                .published
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let hold = published.ledger.holds.by_request(request_id).map(|hold| {
                (
                    hold.link_owner(),
                    hold.placement_terms().cloned(),
                    hold.incarnation(),
                )
            });
            if hold.is_some() {
                published.matched.announce_link(request_id);
            }
            hold
        };
        if let Some((owner, terms, incarnation)) = hold {
            let event_key = tx
                .prepare_cached("SELECT event_key FROM usage_event WHERE event_id=?1")?
                .query_row([&outcome.event_id], |row| row.get(0))?;
            store::save_link_with_terms(
                tx,
                event_key,
                request_id,
                &owner,
                at,
                terms.as_ref(),
                Some(incarnation),
            )?;
        }
        Ok(())
    }

    /// Read or update the budget ledger with the matching totals snapshot. The closure must
    /// not perform I/O or call back into shared state while the budget lock is held.
    pub fn with_budget_ledger<T>(
        &self,
        operation: impl FnOnce(&mut BudgetLedger, Option<&BudgetTotals>, &dyn ReservationMatches) -> T,
    ) -> T {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Published {
            ledger,
            totals,
            matched,
            ..
        } = &mut *published;
        operation(ledger, totals.as_deref(), matched)
    }

    /// Like [`Self::with_budget_ledger`], but with the links of calls to holds, also
    /// those of calls that aren't priced.
    fn with_budget_ledger_and_links<T>(
        &self,
        operation: impl FnOnce(&mut BudgetLedger, &MatchIndex) -> T,
    ) -> T {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Published {
            ledger, matched, ..
        } = &mut *published;
        operation(ledger, matched)
    }

    fn with_open_budget_ledger<T>(
        &self,
        operation: impl FnOnce(&mut BudgetLedger) -> T,
    ) -> Option<T> {
        self.with_budget_ledger(|ledger, _, _| (!ledger.is_closed()).then(|| operation(ledger)))
    }

    fn with_budget_reader<T>(
        &self,
        read: impl FnOnce(&Connection) -> Result<T, String>,
    ) -> Result<T, String> {
        self.with_budget_reader_typed(|conn| read(conn).map_err(StateOpenError::from))
            .map_err(|error| error.message)
    }

    fn with_budget_reader_typed<T>(
        &self,
        read: impl FnOnce(&Connection) -> Result<T, StateOpenError>,
    ) -> Result<T, StateOpenError> {
        let reader = match &self.0.store {
            StateStore::Leased { budget_reader, .. } => budget_reader,
            #[cfg(any(test, feature = "test-support"))]
            StateStore::Direct(connection) => connection,
        };
        let reader = reader
            .lock()
            .map_err(|_| "budget reader mutex poisoned".to_string())?;
        self.run_read_transaction(&reader, read)
            .map_err(|failure| match failure {
                StoreFailure::Operation(reason) | StoreFailure::Store(reason) => reason,
            })
    }

    pub(super) fn reload_budget(&self) -> Result<(), StateOpenError> {
        self.reload_budget_with_clock(now_ms)
    }

    fn reload_budget_with_clock(&self, clock: impl FnOnce() -> i64) -> Result<(), StateOpenError> {
        let (ledger, counts, ended) = self
            .with_budget_reader_typed(|conn| {
                let ledger = BudgetLedger::load(conn)?;
                let counts = match_index::read_counts(conn)?;
                let mut ended = Vec::new();
                for run in ledger.live_runs() {
                    if budget_ends::has_ended(conn, run)? {
                        ended.push(run.clone());
                    }
                }
                Ok((ledger, counts, ended))
            })
            .map_err(|error| error.at("reload budget ledger"))?;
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
        let now = clock();
        published.ledger = ledger;
        for run in ended {
            published.ledger.abandon_run(&run, now);
        }
        published.retire_obsolete_run_cards(&desired.config.spend_limits, now);
        published.ledger.expire_run_questions(now);
        published.matched.replace_counts(counts);
        Ok(())
    }

    /// Called only after the writer has accepted the evidence. This retires
    /// current approvals, not future requests or holds for the same run.
    pub(crate) fn retire_ended_runs(&self, runs: impl IntoIterator<Item = RunIdentity>) {
        let mut runs = runs.into_iter().peekable();
        if runs.peek().is_none() {
            return;
        }
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if published.ledger.is_closed() {
            return;
        }
        let now = now_ms();
        for run in runs {
            published.ledger.abandon_run(&run, now);
        }
    }

    fn upkeep_run_cards(&self, clock: impl FnOnce() -> i64) {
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
        let now = clock();
        published.retire_obsolete_run_cards(&desired.config.spend_limits, now);
        published.ledger.expire_run_questions(now);
    }

    pub fn budget_mirror_lag_ms(&self, now: i64) -> i64 {
        self.0
            .budget
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ledger
            .mirror_lag_ms(now)
    }

    pub fn budget_events_cursor(&self) -> i64 {
        self.0
            .budget
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ledger
            .newest_committed_cursor()
    }

    /// The last complete priced and reservation totals, or `None` before reconciliation.
    pub fn budget_totals(&self) -> Option<Arc<BudgetTotals>> {
        self.0
            .budget
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .totals
            .clone()
    }

    /// The first pass of a process, before it connects.
    pub(crate) fn load_budget(&self) {
        let started = Instant::now();
        self.reconcile_budget();
        let reads = self
            .0
            .budget
            .hours
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .reads();
        tracing::info!(
            elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            hours_from_store = reads.saved,
            hours_read = reads.hours,
            "spend limits loaded"
        );
    }

    /// Save the hours kept in memory, so that the next start reads only the hours
    /// that changed after this. `stopping` saves all of them, with the current
    /// one; otherwise what doesn't fit into one transaction waits for the next save.
    fn save_budget_hours(&self, now: i64, stopping: bool) -> Result<(), String> {
        let budget = &self.0.budget;
        let mut hours = budget
            .hours
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let ended_by = (!stopping).then(|| now.saturating_sub(SAVE_AFTER_MS));
        let unsaved = self.with_budget_reader(|conn| hours.unsaved(conn, ended_by))?;
        for batch in unsaved.chunks(SAVE_HOURS) {
            // A write commits and leaves its marks under the lock that this
            // transaction holds, so `marked` misses none that is committed.
            let saved = self.ordered_tail_write(|tx| {
                let marked = {
                    let published = budget
                        .published
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if published.matched.repair_needed() {
                        return Ok((None, false));
                    }
                    batch
                        .iter()
                        .copied()
                        .filter(|hour| published.marked_hours.contains(hour))
                        .collect()
                };
                // `false`: saving changes nothing that is served, so it must neither
                // refresh the health copy nor wake this thread for another pass.
                hours
                    .save(tx, batch, &marked)
                    .map(|saved| (Some(saved), false))
            })?;
            let Some(saved) = saved else { break };
            hours.mark_saved(&saved);
            if !stopping {
                break;
            }
        }
        Ok(())
    }

    pub(crate) fn reconcile_budget(&self) {
        self.reconcile_budget_inner(now_ms(), None, Upkeep::default());
    }

    #[cfg(test)]
    pub(crate) fn reconcile_budget_in_utc_for_test(&self, now: i64) {
        self.reconcile_budget_in_zone_for_test(now, "UTC");
    }

    #[cfg(test)]
    pub(crate) fn reconcile_budget_in_zone_for_test(&self, now: i64, zone: &str) {
        self.reconcile_budget_at(now, BudgetTimezone::from_iana(zone).unwrap());
    }

    #[cfg(test)]
    fn reconcile_budget_at(&self, now: i64, zone: BudgetTimezone) {
        self.reconcile_budget_inner(now, Some(zone), Upkeep::default());
    }

    fn reconcile_budget_inner(
        &self,
        now: i64,
        zone_override: Option<BudgetTimezone>,
        upkeep: Upkeep,
    ) {
        // A pass that started during the import may not have seen its last
        // commit. Only a pass started after import releases the gate.
        let after_undo =
            self.0.budget.published.read().unwrap().undo_spending == UndoSpending::RefreshTotals;
        let configured = self
            .0
            .desired
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .config
            .spend_limits
            .configured_timezone();
        let zone = zone_override
            .or(configured)
            .unwrap_or_else(BudgetTimezone::system);
        let (run_placements, price_candidates) = self.with_budget_ledger(|ledger, _, _| {
            let run_placements: BTreeMap<_, _> = ledger
                .holds
                .run_placements()
                .map(|hold| {
                    (
                        hold.request_id().to_owned(),
                        (hold.placement_id(), hold.placed_at_ms()),
                    )
                })
                .collect();
            (run_placements, ledger.price_candidates(now))
        });
        let placement_times = run_placements
            .iter()
            .map(|(id, (_, at))| (id.clone(), *at))
            .collect();
        let result = BudgetPeriods::at(now, zone.zone())
            .ok_or_else(|| "could not resolve the current day and month".to_string())
            .and_then(|periods| {
                let budget = &self.0.budget;
                let mut hours = budget
                    .hours
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                // Take the marks before the snapshot opens, so it holds every write
                // they stand for.
                let (match_read, marked) = {
                    let mut published = budget
                        .published
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let read = published.matched.begin_read(upkeep.prune || upkeep.check);
                    let marked = std::mem::take(&mut published.marked_hours);
                    (read, marked)
                };
                for hour in marked {
                    hours.forget(hour);
                }
                self.with_budget_reader(|conn| {
                    // A deferred transaction alone does not pin the snapshot.
                    // Check that the marks still match its first read, without
                    // SQL under the budget lock. A racing writer costs one pass.
                    conn.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))
                        .map_err(|error| error.to_string())?;
                    let coherent = budget
                        .published
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .matched
                        .matches_snapshot(match_read);
                    let counts = match_read
                        .refresh
                        .then(|| match_index::read_counts(conn))
                        .transpose()
                        .map_err(|error| error.to_string())?;
                    let (spend, allowances, extras) = self.read_ledger_spend(
                        conn,
                        &mut hours,
                        periods,
                        zone,
                        now,
                        (upkeep.check, match_read.rebuild_hours),
                    )?;
                    let keys = allowances.fractions();
                    let billing = billing(&keys, periods, zone);
                    let charges = store::read_billed_media_charges(conn, billing.as_ref())?;
                    let run_matches =
                        hours.run_match_overrides(conn, billing.as_ref(), &placement_times)?;
                    let run_prices = hours
                        .run_prices(
                            conn,
                            periods,
                            billing.as_ref(),
                            coherent.then_some(&price_candidates),
                        )
                        .unwrap_or_else(|error| {
                            tracing::warn!(%error, "could not read priced run placements");
                            RunPrices::default()
                        });
                    Ok((
                        spend,
                        allowances,
                        media::Prices::from(charges),
                        run_matches,
                        match_read,
                        counts,
                        run_prices,
                        coherent,
                        extras,
                    ))
                })
            });
        // A live edit can arrive during the store read. Do not publish periods from the old setting.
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
        if configured != desired.config.spend_limits.configured_timezone() {
            published.matched.pass_failed(upkeep.prune || upkeep.check);
            return;
        }
        let result = result.and_then(
            |(
                mut spend,
                allowances,
                prices,
                mut run_matches,
                read,
                counts,
                run_prices,
                coherent,
                extras,
            )| {
                let LedgerSpend {
                    totals, matched, ..
                } = &mut spend;
                for hold in published.ledger.holds.run_placements() {
                    let id = hold.request_id();
                    if run_placements
                        .get(id)
                        .is_none_or(|(placement, _)| *placement != hold.placement_id())
                    {
                        // This placement was not part of the read. Do not spend its
                        // reservation on old calls while waiting for the next snapshot.
                        matched.remove(id);
                    } else if let Some(window) = run_matches.remove(id) {
                        if let Some(window) = window {
                            matched.insert(id.to_owned(), window);
                        } else {
                            matched.remove(id);
                        }
                    }
                }
                totals.reservations =
                    published
                        .ledger
                        .holds
                        .reservations(matched, totals.periods, now)?;
                if upkeep.prune {
                    let cutoff = previous_month_start_ms(now, zone.zone())
                        .ok_or("could not resolve the budget retention cutoff")?;
                    let requests =
                        published
                            .ledger
                            .holds
                            .prunable(matched, totals.periods, now, cutoff)?;
                    published.ledger.stage_prune(
                        requests,
                        cutoff,
                        now.saturating_sub(EVENT_RETENTION_MS),
                    );
                }
                Ok((
                    spend, allowances, prices, read, counts, run_prices, coherent, extras,
                ))
            },
        );
        match result {
            Ok((spend, allowances, prices, read, counts, run_prices, coherent, extras)) => {
                if published.matched.publish_read(read, counts) || !coherent {
                    self.0.budget.wake();
                }
                if !published.matched.repair_needed() {
                    published.ledger.freeze_pending_deductions(
                        &run_prices,
                        spend.totals.periods,
                        now,
                    );
                }
                published.run_prices = run_prices;
                published.paid_extras.replace(spend.totals.periods, extras);
                published.totals = Some(Arc::new(spend.totals));
                if after_undo {
                    published.undo_spending = UndoSpending::Ready;
                }
                published.matched.replace_amounts(spend.matched);
                published.allowances = allowances;
                published.media_prices = prices;
                published.zone = zone;
                published.unresolved_unmatched_metered_calls = spend.unresolved_unmatched;
                published.problem = zone.health_detail().map(LimitProblem::TimeZone);
            }
            Err(error) => {
                published.matched.pass_failed(upkeep.prune || upkeep.check);
                published.problem = Some(LimitProblem::Reconciliation(format!(
                    "Spend limit reconciliation failed: {error}"
                )))
            }
        }
    }

    /// Read this computer's spend from the hours kept in memory, bringing them up
    /// to date first. With `check`, also add up the whole ledger, and use that
    /// result and fresh hours if the two differ.
    fn read_ledger_spend(
        &self,
        conn: &Connection,
        hours: &mut HourlySpend,
        periods: BudgetPeriods,
        zone: BudgetTimezone,
        now: i64,
        (check, repair): (bool, bool),
    ) -> Result<(LedgerSpend, allowance::Snapshot, PaidExtrasByScope), String> {
        #[cfg(test)]
        let every_pass = self
            .0
            .budget
            .check_every_pass
            .load(std::sync::atomic::Ordering::Relaxed);
        #[cfg(test)]
        let check = check || every_pass;
        let mut differs = false;
        let allowances = self.read_allowances(periods, zone, now, None, |units| {
            hours.refresh(conn, periods, zone.zone(), now, units)?;
            if repair {
                hours.rebuild(conn, periods, now)?;
            }
            let kept = hours.usage(periods, now)?;
            if !check {
                return Ok(kept);
            }
            let whole = read_usage(conn, periods, zone.zone(), now, units)?;
            differs = whole != kept;
            Ok(whole)
        })?;
        let keys = allowances.fractions();
        let billing = billing(&keys, periods, zone);
        let billing = billing.as_ref();
        let mut spend = LedgerSpend {
            totals: hours.totals(periods, billing)?,
            matched: hours.matched(periods, billing)?,
            unresolved_unmatched: hours.unresolved_unmatched(periods)?,
        };
        if check {
            let started = Instant::now();
            #[cfg(test)]
            self.0
                .budget
                .checks
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let whole = LedgerSpend {
                totals: match billing {
                    Some(billing) => read_billed(conn, periods, billing)?,
                    None => read_priced(conn, periods)?,
                },
                matched: store::read_billed_matched(conn, billing)?,
                unresolved_unmatched: store::count_unresolved_unmatched(conn, periods)
                    .map_err(|error| error.to_string())?,
            };
            if differs || whole != spend || !hours.audit_paid_extras(conn, periods)? {
                let hours = hours.rebuild(conn, periods, now)?;
                let hours = hours.iter().map(Hour::to_string).collect::<Vec<_>>();
                let hours = hours.join(" ");
                #[cfg(test)]
                assert!(!every_pass, "spend kept in memory differed in {hours}");
                tracing::warn!(
                    %hours,
                    "Spend limit totals kept in memory differed from the ledger; replaced them"
                );
                spend = whole;
            }
            let elapsed_ms = started.elapsed().as_millis();
            tracing::info!(
                elapsed_ms,
                "checked the spend limit totals against the ledger"
            );
        }
        let extras = hours.paid_extras(periods).unwrap_or_else(|error| {
            tracing::warn!(%error, "could not sum paid extras for spend limits");
            PaidExtrasByScope::default()
        });
        Ok((spend, allowances, extras))
    }

    pub(crate) fn start_budget_worker(&self) -> Result<BudgetWorker<'_>, String> {
        BudgetWorker::start(self, RECONCILE_INTERVAL)
    }
}

/// This computer's spend in one read snapshot of the ledger.
#[derive(PartialEq)]
struct LedgerSpend {
    totals: BudgetTotals,
    matched: MatchedByRequest,
    unresolved_unmatched: i64,
}

fn billing<'a>(
    keys: &'a BTreeMap<String, DayFractions>,
    periods: BudgetPeriods,
    zone: BudgetTimezone,
) -> Option<Billing<'a>> {
    (!keys.is_empty()).then_some(Billing {
        zone: zone.zone(),
        month: periods.month,
        keys,
    })
}

pub(crate) struct BudgetWorker<'a> {
    state: &'a SharedState,
    thread: Option<JoinHandle<()>>,
}

impl<'a> BudgetWorker<'a> {
    fn start(state: &'a SharedState, interval: Duration) -> Result<Self, String> {
        let budget = &state.0.budget;
        let mut signal = budget
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if signal.running {
            return Err("a budget reconciliation worker is already running".into());
        }
        let owned = state.clone();
        let thread = thread::Builder::new()
            .name("astrocyte-budget".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    Self::run(&owned, interval);
                }));
                if result.is_err() {
                    owned.report_crash("budget reconciliation worker panicked".into());
                }
            })
            .map_err(|error| error.to_string())?;
        signal.running = true;
        signal.stopping = false;
        Ok(Self {
            state,
            thread: Some(thread),
        })
    }

    fn run(state: &SharedState, interval: Duration) {
        let mut reconcile_at = Instant::now() + interval;
        let mut prune_at = Instant::now();
        let mut check_at = prune_at + FIRST_CHECK_AFTER;
        let mut flush_at = prune_at;
        let mut unknown_payers_at = prune_at;
        let mut save_at = prune_at;
        let mut save_failing = false;
        let mut new_day = NewDay::default();
        let mut save = |stopping| {
            let saved = state.save_budget_hours(now_ms(), stopping);
            if let Err(error) = &saved {
                if !save_failing {
                    tracing::warn!(%error, "could not save the spend limit hours; the next start reads their calls again");
                }
            }
            save_failing = saved.is_err();
        };
        while let Some(pending) = state
            .0
            .budget
            .wait(reconcile_at.min(flush_at).min(prune_at))
        {
            let upkeep = Upkeep {
                prune: Instant::now() >= prune_at,
                check: Instant::now() >= check_at,
            };
            let new_day = new_day.first_seen(state, now_ms());
            if pending || upkeep.prune || new_day || Instant::now() >= reconcile_at {
                state.upkeep_run_cards(now_ms);
                state.reconcile_budget_inner(now_ms(), None, upkeep);
                reconcile_at = Instant::now() + next_reconcile_delay(state, interval, now_ms());
                if upkeep.prune {
                    prune_at = Instant::now() + PRUNE_INTERVAL;
                }
                if upkeep.check {
                    check_at = Instant::now() + CHECK_INTERVAL;
                }
                if Instant::now() >= save_at {
                    save(false);
                    save_at = Instant::now() + SAVE_INTERVAL;
                }
            }
            if Instant::now() >= flush_at {
                if let Err(error) = state.flush_budget_mirror() {
                    tracing::warn!(%error, "could not flush the budget ledger");
                }
                state.count_unknown_payers_when_due(now_ms(), &mut unknown_payers_at);
                state.sample_budget_watch(now_ms());
                flush_at = Instant::now() + MIRROR_INTERVAL;
            }
        }
        // Finish any acknowledged work on graceful stop, including work staged during a flush.
        loop {
            match state.flush_budget_mirror() {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    tracing::warn!(%error, "could not flush the budget ledger at shutdown");
                    break;
                }
            }
        }
        // After the flush, which can remove old links.
        save(true);
    }
}

/// Finds a day that began while the computer slept. The deadline for midnight is a
/// timer, which stands still meanwhile, and until the new day is read every limited
/// request is refused.
#[derive(Default)]
struct NewDay {
    seen: bool,
}

impl NewDay {
    /// Whether the totals are from an earlier day for the first time. A pass that
    /// can't read the new day is repeated in the usual rhythm.
    fn first_seen(&mut self, state: &SharedState, now: i64) -> bool {
        let earlier = state
            .budget_totals()
            .is_some_and(|totals| totals.periods.day.resets_at_ms <= now);
        !std::mem::replace(&mut self.seen, earlier) && earlier
    }
}

fn next_reconcile_delay(state: &SharedState, interval: Duration, now: i64) -> Duration {
    // At rollover the old day cannot answer limited verdicts. Do not retry a
    // failed rollover in a tight loop if the previous snapshot is still published.
    state.budget_totals().map_or(interval, |totals| {
        let left = totals.periods.day.resets_at_ms.saturating_sub(now);
        if left <= 0 {
            interval
        } else {
            interval.min(Duration::from_millis(
                u64::try_from(left).unwrap_or(u64::MAX),
            ))
        }
    })
}

impl Drop for BudgetWorker<'_> {
    fn drop(&mut self) {
        let budget = &self.state.0.budget;
        budget
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stopping = true;
        budget.ready.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        budget
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .running = false;
    }
}

#[cfg(test)]
mod tests;

/// Verify the reservation behind an already refused or pending request, even
/// while the external verdict omits that part of the counted amount.
#[cfg(test)]
fn assert_reserved(state: &SharedState, params: &serde_json::Value, at: i64, expected: u64) {
    use cortexkit_role_budget::{decode_verdict_ask, Verdict};
    let ask = decode_verdict_ask(params).unwrap();
    let reply = state.budget_verdict(ask, "example", at).unwrap();
    let (Verdict::Refuse { limit } | Verdict::Pending { limit, .. }) = reply.verdict else {
        panic!("expected a refusal or pending card");
    };
    assert_eq!(limit.held_nanos, Some(expected));
    assert!(expected <= limit.spent_nanos);
}
