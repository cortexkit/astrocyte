//! Advance the execution revision for liveness changes that write no new facts.

use std::time::Duration;

use astrocyte_core::execution::{self, tick_status, StatusSnapshot};
use rusqlite::Connection;
use tokio::time::{self, Instant, MissedTickBehavior};

use crate::state::{now_ms, SharedState};

const INTERVAL: Duration = Duration::from_secs(30);

pub(crate) fn install_writer_marker(conn: &Connection) -> rusqlite::Result<()> {
    // A temp trigger follows rollback and leaves unrelated writes alone even
    // while the durable queue contains a migration backlog.
    conn.execute_batch(
        "CREATE TEMP TABLE execution_queued (touched INTEGER PRIMARY KEY CHECK(touched=1));
         CREATE TEMP TRIGGER execution_queued_call AFTER INSERT ON main.usage_event
         WHEN NEW.runner='thalamus' OR (NEW.run_ref IS NOT NULL AND NEW.run_ref<>'' AND
              (NEW.runner='broca' OR (NEW.runner IS NULL AND NEW.producer='broca')))
         BEGIN
             INSERT OR IGNORE INTO execution_queued VALUES (1);
         END;
         CREATE TEMP TRIGGER execution_queued_payer_link AFTER INSERT ON main.thalamus_payer_run_link
         BEGIN
             INSERT OR IGNORE INTO execution_queued VALUES (1);
         END;",
    )
}

pub(crate) fn take_writer_marker(conn: &Connection) -> rusqlite::Result<bool> {
    Ok(conn
        .prepare_cached("DELETE FROM temp.execution_queued")?
        .execute([])?
        != 0)
}

/// Commit one backlog batch after registration and report whether more remain.
pub(crate) fn backfill_tick(state: &SharedState) -> bool {
    if !state.quota_bus().hello_acked() {
        return false;
    }
    match backfill(state) {
        Ok(pending) => pending,
        Err(error) => {
            tracing::warn!(%error, "execution backfill batch failed");
            // Defer retry until the next full tick rather than spinning on an error.
            false
        }
    }
}

fn backfill(state: &SharedState) -> Result<bool, String> {
    let pending = state
        .with_read_op(|conn| {
            execution::has_pending(conn).map_err(|e| ("internal".into(), e.to_string()))
        })
        .map_err(|(_, message)| message)?;
    if !pending {
        return Ok(false);
    }
    state.ordered_tail_write(|tx| {
        execution::drain_batch(tx)?;
        let pending = execution::has_pending(tx).map_err(|e| e.to_string())?;
        Ok((pending, false))
    })
}

pub(crate) async fn follow(state: &SharedState) {
    let mut previous = StatusSnapshot::default();
    let mut interval = time::interval(INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        if let Err(error) = tick(state, &mut previous, now_ms(), Instant::now()) {
            tracing::warn!(%error, "runs status tick failed");
        }
    }
}

pub(crate) fn snapshot(state: &SharedState, now_ms: i64, now: Instant) -> StatusSnapshot {
    StatusSnapshot::new(
        now_ms,
        state.run_events().is_current_at(now),
        state.job_fact_currency().is_current_at(now),
    )
}

pub(crate) fn tick(
    state: &SharedState,
    previous: &mut StatusSnapshot,
    now_ms: i64,
    now: Instant,
) -> Result<(), String> {
    let next = snapshot(state, now_ms, now);
    if next != *previous {
        state.ordered_tail_write(|tx| {
            tick_status(tx, *previous, next)?;
            // A revision-only change does not require refreshing health.
            Ok(((), false))
        })?;
        *previous = next;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
