use super::{locals, refresh_group, Revision};
use rusqlite::{Connection, Transaction};
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub const DRAIN_BATCH_LIMIT: usize = 2_000;
const GROUP_LIMIT: usize = 16;
const BUDGET: Duration = Duration::from_millis(200);
const SLOW_GROUP: Duration = Duration::from_secs(1);
const WARN_INTERVAL: Duration = Duration::from_secs(60);
static LAST_SLOW_WARNING: Mutex<Option<Instant>> = Mutex::new(None);

/// Count of run atoms still waiting to be projected. Standalone job facts
/// are queued separately and may still be pending when this reaches zero.
pub fn queued_atoms(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row("SELECT count(*) FROM execution_dirty_atom", [], |row| {
        row.get(0)
    })
}

/// Whether any atom or job remains to be projected, without counting the queue.
pub fn has_pending(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM execution_dirty_atom)
             OR EXISTS(SELECT 1 FROM execution_dirty_job)",
        [],
        |row| row.get(0),
    )
}

/// Apply at most one serving batch in the caller's transaction. The 200 ms
/// budget is checked between groups so updates to a job and its members commit
/// together. The returned count includes both atoms and standalone job entries.
pub fn drain_batch(tx: &Transaction<'_>) -> Result<usize, String> {
    let started = Instant::now();
    drain_with_clock(tx, || started.elapsed())
}

fn drain_with_clock(tx: &Transaction<'_>, elapsed: impl Fn() -> Duration) -> Result<usize, String> {
    let mut revision = Revision::default();
    let mut drained = 0;
    let mut boundary = elapsed();
    while drained < DRAIN_BATCH_LIMIT && (drained == 0 || boundary < BUDGET) {
        let limit = GROUP_LIMIT.min(DRAIN_BATCH_LIMIT - drained);
        let atoms = locals(
            tx,
            "SELECT runner,atom FROM execution_dirty_atom ORDER BY runner,atom LIMIT ?1",
            [i64::try_from(limit).map_err(|error| error.to_string())?],
        )?;
        let jobs = if atoms.len() < limit {
            locals(
                tx,
                "SELECT kind,id FROM execution_dirty_job ORDER BY kind,id LIMIT ?1",
                [i64::try_from(limit - atoms.len()).map_err(|error| error.to_string())?],
            )?
        } else {
            BTreeSet::new()
        };
        let group = atoms.len() + jobs.len();
        if group == 0 {
            break;
        }
        refresh_group(tx, atoms, jobs, false, &mut revision)?;
        drained += group;
        let next_boundary = elapsed();
        let spent = next_boundary.saturating_sub(boundary);
        if spent > SLOW_GROUP {
            warn_slow_group(spent, group);
        }
        if group < limit {
            break;
        }
        boundary = next_boundary;
    }
    Ok(drained)
}

fn warn_slow_group(spent: Duration, group: usize) {
    let now = Instant::now();
    let mut last = LAST_SLOW_WARNING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if last.is_none_or(|last| now.duration_since(last) >= WARN_INTERVAL) {
        *last = Some(now);
        tracing::warn!(
            ?spent,
            entries = group,
            "execution projection group took over one second"
        );
    }
}

#[cfg(test)]
mod tests;
