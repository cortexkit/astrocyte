use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use astrocyte_core::budget_holds::{store, MatchedByRequest};
use astrocyte_core::budget_periods::{previous_month_start_ms, BudgetPeriods, BudgetTimezone};
use astrocyte_core::budget_totals::{read_billed, read_priced, BudgetTotals};
use astrocyte_core::ingest::{
    DeliveryPath, EventRecordOutcome, EventRecordRequest, IngestError, RecordDisposition,
};
use rusqlite::{Connection, Transaction};

use super::{now_ms, SharedState, StateStore, StoreFailure};

mod admission;
mod allowance;
mod cards;
mod fleet;
mod media;
mod mirror;
mod status;
pub use mirror::BudgetLedger;

const RECONCILE_INTERVAL: Duration = Duration::from_secs(30);
const MIRROR_INTERVAL: Duration = Duration::from_secs(1);
const PRUNE_INTERVAL: Duration = Duration::from_secs(60 * 60);
const EVENT_RETENTION_MS: i64 = 90 * 24 * 60 * 60 * 1_000;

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
         CREATE TEMP TRIGGER budget_dirty_link AFTER INSERT ON main.budget_event_link
         WHEN EXISTS (SELECT 1 FROM usage_event e WHERE e.event_key=NEW.event_id AND e.charge_basis='metered_api') BEGIN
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
    )
}

pub(super) fn take_writer_marker(conn: &Connection) -> bool {
    match conn
        .prepare_cached("DELETE FROM temp.budget_dirty")
        .and_then(|mut statement| statement.execute([]))
    {
        Ok(changes) => changes != 0,
        Err(error) => {
            tracing::warn!(%error, "could not clear the budget reconciliation marker");
            true
        }
    }
}

struct Published {
    ledger: BudgetLedger,
    fleet: fleet::FleetTotals,
    matched: MatchedByRequest,
    allowances: allowance::Snapshot,
    media_prices: media::Prices,
    totals: Option<Arc<BudgetTotals>>,
    zone: BudgetTimezone,
    detail: Option<String>,
    card_capabilities: Option<cards::Capabilities>,
    card_unavailable: bool,
    unresolved_unmatched_metered_calls: i64,
    last_status: Option<Arc<status::StatusBody>>,
}

impl Published {
    fn new(zone: BudgetTimezone) -> Self {
        Self {
            ledger: BudgetLedger::default(),
            fleet: fleet::FleetTotals::default(),
            matched: MatchedByRequest::default(),
            allowances: allowance::Snapshot::default(),
            media_prices: media::Prices::default(),
            totals: None,
            zone,
            detail: None,
            card_capabilities: None,
            card_unavailable: false,
            unresolved_unmatched_metered_calls: 0,
            last_status: None,
        }
    }
}

#[derive(Default)]
struct Signal {
    pending: bool,
    stopping: bool,
    running: bool,
}

pub(super) struct BudgetState {
    published: RwLock<Published>,
    card_gates: cards::Gates,
    status_watch: status::StatusWatch,
    allowance_catalog: RwLock<allowance::CatalogUnits>,
    signal: Mutex<Signal>,
    ready: Condvar,
}

impl BudgetState {
    pub(super) fn new(configured: Option<BudgetTimezone>) -> Self {
        Self {
            published: RwLock::new(Published::new(
                configured.unwrap_or_else(BudgetTimezone::system),
            )),
            card_gates: cards::Gates::default(),
            status_watch: status::StatusWatch::default(),
            allowance_catalog: RwLock::default(),
            signal: Mutex::default(),
            ready: Condvar::new(),
        }
    }

    pub(super) fn update_timezone(&self, configured: Option<BudgetTimezone>) {
        let zone = configured.unwrap_or_else(BudgetTimezone::system);
        let mut published = self
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        published.zone = zone;
        published.detail = zone.health_detail().map(str::to_owned);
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

    pub(super) fn detail(&self) -> Option<String> {
        let published = self
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !published.card_unavailable {
            return published.detail.clone();
        }
        let card = format!(
            "Spend limit cards require a serving Cingulate with {}",
            cards::REQUESTER
        );
        Some(
            published
                .detail
                .as_ref()
                .map_or_else(|| card.clone(), |detail| format!("{detail}; {card}")),
        )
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
    pub(crate) fn allowance_time_zone(&self) -> BudgetTimezone {
        self.0.budget.published.read().unwrap().zone
    }

    pub(super) fn disable_budget_cards(&self, now: i64) {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        published.ledger.abandon_ordinary_cards(now);
        published.card_unavailable = false;
    }

    /// Record a reader's event and link its hold before the reader commits progress.
    pub(crate) fn record_read_event_in_tx(
        &self,
        tx: &Transaction<'_>,
        request: &EventRecordRequest,
        at: i64,
    ) -> Result<EventRecordOutcome, IngestError> {
        let outcome = self.record_credential_event_in_tx(tx, request, at, DeliveryPath::Read)?;
        self.link_budget_event(tx, &outcome, request.budget_request_id.as_deref(), at)?;
        Ok(outcome)
    }

    /// Snapshot the owner from the in-memory hold, even if it is closed or not yet durable.
    pub(crate) fn link_budget_event(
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
        let hold = self
            .0
            .budget
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ledger
            .holds
            .by_request(request_id)
            .map(|hold| (hold.link_owner(), hold.placement_terms().cloned()));
        if let Some((owner, terms)) = hold {
            let event_key = tx
                .prepare_cached("SELECT event_key FROM usage_event WHERE event_id=?1")?
                .query_row([&outcome.event_id], |row| row.get(0))?;
            store::save_link_with_terms(tx, event_key, request_id, &owner, at, terms.as_ref())?;
        }
        Ok(())
    }

    /// Read or update the budget ledger with the matching totals snapshot. The closure must
    /// not perform I/O or call back into shared state while the budget lock is held.
    pub fn with_budget_ledger<T>(
        &self,
        operation: impl FnOnce(&mut BudgetLedger, Option<&BudgetTotals>, &MatchedByRequest) -> T,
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

    fn with_budget_reader<T>(
        &self,
        read: impl FnOnce(&Connection) -> Result<T, String>,
    ) -> Result<T, String> {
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

    pub(super) fn reload_budget(&self) -> Result<(), String> {
        let loaded = self
            .with_budget_reader(|conn| BudgetLedger::load(conn).map_err(|error| error.to_string()))
            .map_err(|error| format!("reload budget ledger: {error}"))?;
        self.with_budget_ledger(|ledger, _, _| *ledger = loaded);
        Ok(())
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

    pub(crate) fn reconcile_budget(&self) {
        self.reconcile_budget_inner(now_ms(), None, false);
    }

    #[cfg(test)]
    pub(crate) fn reconcile_budget_in_utc_for_test(&self, now: i64) {
        self.reconcile_budget_at(now, BudgetTimezone::Local("UTC".parse().unwrap()));
    }

    #[cfg(test)]
    fn reconcile_budget_at(&self, now: i64, zone: BudgetTimezone) {
        self.reconcile_budget_inner(now, Some(zone), false);
    }

    fn reconcile_budget_inner(&self, now: i64, zone_override: Option<BudgetTimezone>, prune: bool) {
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
        let result = BudgetPeriods::at(now, zone.zone())
            .ok_or_else(|| "could not resolve the current day and month".to_string())
            .and_then(|periods| {
                self.with_budget_reader(|conn| {
                    let allowances = self.read_allowances(conn, periods, zone, now, None)?;
                    let keys = allowances.fractions();
                    let billing =
                        (!keys.is_empty()).then_some(astrocyte_core::allowance::Billing {
                            zone: zone.zone(),
                            month: periods.month,
                            keys: &keys,
                        });
                    Ok((
                        match &billing {
                            Some(billing) => read_billed(conn, periods, billing)?,
                            None => read_priced(conn, periods)?,
                        },
                        store::read_billed_matched(conn, billing.as_ref())?,
                        store::read_billed_media_charges(conn, billing.as_ref())?,
                        store::count_unresolved_unmatched(conn)
                            .map_err(|error| error.to_string())?,
                        allowances,
                    ))
                })
            });
        let result = result.map(|(totals, matched, charges, unresolved, allowances)| {
            (
                totals,
                matched,
                media::Prices::from(charges),
                unresolved,
                allowances,
            )
        });
        // A live edit can arrive during the store read. Do not publish periods from the old setting.
        let desired = self
            .0
            .desired
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if configured != desired.config.spend_limits.configured_timezone() {
            return;
        }
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let result = result.and_then(|(mut totals, matched, prices, unresolved, allowances)| {
            totals.reservations =
                published
                    .ledger
                    .holds
                    .reservations(&matched, totals.periods, now)?;
            if prune {
                let cutoff = previous_month_start_ms(now, zone.zone())
                    .ok_or("could not resolve the budget retention cutoff")?;
                let requests =
                    published
                        .ledger
                        .holds
                        .prunable(&matched, totals.periods, now, cutoff)?;
                published.ledger.stage_prune(
                    requests,
                    cutoff,
                    now.saturating_sub(EVENT_RETENTION_MS),
                );
            }
            Ok((totals, matched, prices, unresolved, allowances))
        });
        match result {
            Ok((totals, matched, prices, unresolved, allowances)) => {
                published.totals = Some(Arc::new(totals));
                published.matched = matched;
                published.allowances = allowances;
                published.media_prices = prices;
                published.zone = zone;
                published.unresolved_unmatched_metered_calls = unresolved;
                published.detail = zone.health_detail().map(str::to_owned);
            }
            Err(error) => {
                published.detail = Some(format!("Spend limit reconciliation failed: {error}"))
            }
        }
    }

    pub(crate) fn start_budget_worker(&self) -> Result<BudgetWorker<'_>, String> {
        BudgetWorker::start(self, RECONCILE_INTERVAL)
    }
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
        let mut flush_at = prune_at;
        while let Some(pending) = state
            .0
            .budget
            .wait(reconcile_at.min(flush_at).min(prune_at))
        {
            let prune = Instant::now() >= prune_at;
            if pending || prune || Instant::now() >= reconcile_at {
                state.reconcile_budget_inner(now_ms(), None, prune);
                reconcile_at = Instant::now() + next_reconcile_delay(state, interval, now_ms());
                if prune {
                    prune_at = Instant::now() + PRUNE_INTERVAL;
                }
            }
            if Instant::now() >= flush_at {
                if let Err(error) = state.flush_budget_mirror() {
                    tracing::warn!(%error, "could not flush the budget ledger");
                }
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
