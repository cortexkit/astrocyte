use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use astrocyte_core::budget_holds::{store::read_matched, HoldIndex};
use astrocyte_core::budget_periods::{BudgetPeriods, BudgetTimezone};
use astrocyte_core::budget_totals::{read_priced, BudgetTotals};
use rusqlite::Connection;

use super::{now_ms, SharedState, StateStore, StoreFailure};

const RECONCILE_INTERVAL: Duration = Duration::from_secs(30);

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

#[derive(Default)]
struct Published {
    holds: HoldIndex,
    totals: Option<Arc<BudgetTotals>>,
    detail: Option<String>,
}

#[derive(Default)]
struct Signal {
    pending: bool,
    stopping: bool,
    running: bool,
}

#[derive(Default)]
pub(super) struct BudgetState {
    published: RwLock<Published>,
    signal: Mutex<Signal>,
    ready: Condvar,
}

impl BudgetState {
    pub(super) fn wake(&self) {
        let mut signal = self
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        signal.pending = true;
        self.ready.notify_one();
    }

    pub(super) fn detail(&self) -> Option<String> {
        self.published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .detail
            .clone()
    }

    fn wait(&self, deadline: Instant) -> bool {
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
        signal.pending = false;
        !signal.stopping
    }
}

impl SharedState {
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
        self.reconcile_budget_at(now_ms(), BudgetTimezone::system());
    }

    fn reconcile_budget_at(&self, now: i64, zone: BudgetTimezone) {
        let result = BudgetPeriods::at(now, zone.zone())
            .ok_or_else(|| "could not resolve the current day and month".to_string())
            .and_then(|periods| {
                let reader = match &self.0.store {
                    StateStore::Leased { budget_reader, .. } => budget_reader,
                    #[cfg(any(test, feature = "test-support"))]
                    StateStore::Direct(connection) => connection,
                };
                let reader = reader
                    .lock()
                    .map_err(|_| "budget reader mutex poisoned".to_string())?;
                self.run_read_transaction(&reader, |conn| {
                    Ok((read_priced(conn, periods)?, read_matched(conn)?))
                })
                .map_err(|failure| match failure {
                    StoreFailure::Operation(reason) | StoreFailure::Store(reason) => reason,
                })
            });
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let result = result.and_then(|(mut totals, matched)| {
            totals.reservations = published
                .holds
                .reservations(&matched, totals.periods, now)?;
            Ok(totals)
        });
        match result {
            Ok(totals) => {
                published.totals = Some(Arc::new(totals));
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
                    let mut deadline = Instant::now() + interval;
                    while owned.0.budget.wait(deadline) {
                        deadline = Instant::now() + interval;
                        owned.reconcile_budget();
                    }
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
