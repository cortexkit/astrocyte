use rusqlite::{params, Connection, OptionalExtension, Result, Transaction};

use crate::quota_series::{SeriesKind, SeriesLogin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const NS_PER_MS: i64 = 1_000_000;
const HOUR_NS: i64 = 3_600_000_000_000;
const RETENTION_NS: i64 = 30 * 24 * HOUR_NS;
const TICK_BUDGET: Duration = Duration::from_millis(50);
const MAX_BATCHES: usize = 64;
const MAX_ROWS: i64 = 256;

/// Walks the streams of each kind in turn, at most once per tick.
#[derive(Default)]
pub struct QuotaRetention {
    position: Position,
}

#[derive(Default)]
enum Position {
    #[default]
    Start,
    First(SeriesKind),
    After(Stream),
    InStream {
        stream: Stream,
        from: i64,
    },
}

/// Result of one batch, to be applied to the walk only after commit.
pub struct Batch {
    next: Position,
    complete: bool,
}

impl QuotaRetention {
    /// The caller runs and commits each batch in its own short transaction.
    pub fn tick<E>(
        &mut self,
        now_ms: i64,
        stop: &AtomicBool,
        run_batch: impl FnMut(&Self, i64) -> std::result::Result<Batch, E>,
    ) -> std::result::Result<(), E> {
        self.tick_with_budget(now_ms, stop, TICK_BUDGET, run_batch)
    }

    fn tick_with_budget<E>(
        &mut self,
        now_ms: i64,
        stop: &AtomicBool,
        budget: Duration,
        mut run_batch: impl FnMut(&Self, i64) -> std::result::Result<Batch, E>,
    ) -> std::result::Result<(), E> {
        let started = Instant::now();
        let mut slowest = Duration::ZERO;
        for i in 0..MAX_BATCHES {
            if stop.load(Ordering::Relaxed)
                || (i > 0 && started.elapsed().saturating_add(slowest) >= budget)
            {
                break;
            }
            let started_batch = Instant::now();
            let batch = run_batch(self, now_ms)?;
            self.position = batch.next;
            if batch.complete {
                break;
            }
            slowest = slowest.max(started_batch.elapsed());
        }
        Ok(())
    }

    /// Thin at most one stream-hour (or a bounded range within a dense hour).
    pub fn batch_in_tx(&self, tx: &Transaction<'_>, now_ms: i64) -> Result<Batch> {
        // End the eligible range at the last UTC hour boundary strictly before
        // now minus 30 days. Subtract a millisecond before rounding down so an
        // hour ending exactly at the 30-day line is not included.
        let before_ms = now_ms.saturating_sub(RETENTION_NS / NS_PER_MS + 1);
        let Some(cutoff) = before_ms
            .div_euclid(HOUR_NS / NS_PER_MS)
            .checked_mul(HOUR_NS)
        else {
            return Ok(Batch {
                next: Position::Start,
                complete: true,
            });
        };

        let (kind, after) = match &self.position {
            Position::InStream { stream, from } => return thin(tx, stream.clone(), *from, cutoff),
            Position::Start => (SeriesKind::Account, None),
            Position::First(kind) => (*kind, None),
            Position::After(stream) => (stream.login.kind, Some(stream)),
        };
        let Some(stream) = next_stream(tx, kind, after)? else {
            let next_kind = SeriesKind::ALL
                .into_iter()
                .skip_while(|other| *other != kind)
                .nth(1);
            return Ok(Batch {
                next: next_kind.map_or(Position::Start, Position::First),
                complete: next_kind.is_none(),
            });
        };
        let from = tx
            .prepare_cached(
                "SELECT thinned_before FROM quota_retention_cursor
             WHERE credential=?1 AND provider=?2 AND identity=?3 AND pool_key=?4 AND person_id=?5",
            )?
            .query_row(
                params![
                    kind.credential(),
                    stream.provider,
                    stream.login.identity,
                    stream.pool,
                    stream.login.person
                ],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(i64::MIN);
        // A source reading inserted behind the cursor is intentionally left
        // unthinned: it is not worth tracking every live insert to reclaim a
        // rare extra row fetched more than 30 days before it was received.
        thin(tx, stream, from, cutoff)
    }
}

#[derive(Clone)]
struct Stream {
    provider: String,
    login: SeriesLogin,
    pool: String,
}

fn next_stream(
    conn: &Connection,
    kind: SeriesKind,
    after: Option<&Stream>,
) -> Result<Option<Stream>> {
    let (table, identity) = kind.table_and_identity();
    let read = |row: &rusqlite::Row<'_>| {
        Ok(Stream {
            provider: row.get(0)?,
            login: SeriesLogin {
                kind,
                identity: row.get(1)?,
                person: row.get(2)?,
            },
            pool: row.get(3)?,
        })
    };
    let (person, key) = (kind.person(), kind.key_columns());
    let select = format!("SELECT provider,{identity},{person},pool_key FROM {table}");
    let order = format!("ORDER BY {key},fetched_at_instant LIMIT 1");
    match after {
        // Include the largest possible instant in the seek key so the index
        // skips all readings of the previous stream, not just its first key.
        Some(stream) => {
            let after = if kind == SeriesKind::Person {
                "?1,?2,?5,?3"
            } else {
                "?1,?2,?3"
            };
            conn.prepare_cached(&format!(
                "{select} WHERE ({key},fetched_at_instant) > ({after},?4) AND ?5 IS NOT NULL {order}"
            ))?
            .query_row(
                params![
                    stream.provider,
                    stream.login.identity,
                    stream.pool,
                    i64::MAX,
                    stream.login.person
                ],
                read,
            )
            .optional()
        }
        None => conn
            .prepare_cached(&format!("{select} {order}"))?
            .query_row([], read)
            .optional(),
    }
}

fn thin(tx: &Transaction<'_>, stream: Stream, from: i64, cutoff: i64) -> Result<Batch> {
    let SeriesLogin {
        kind,
        identity,
        person,
    } = &stream.login;
    let (table, column) = kind.table_and_identity();
    let range = format!(
        "FROM {table} WHERE provider=?1 AND {column}=?2 AND {}=?6 AND pool_key=?3
                         AND fetched_at_instant>=?4 AND fetched_at_instant<?5",
        kind.person()
    );
    let at = |row: &rusqlite::Row<'_>| row.get::<_, i64>(0);
    let Some(first) = tx
        .prepare_cached(&format!(
            "SELECT fetched_at_instant {range} ORDER BY fetched_at_instant LIMIT 1"
        ))?
        .query_row(
            params![stream.provider, identity, stream.pool, from, cutoff, person],
            at,
        )
        .optional()?
    else {
        return Ok(Batch {
            next: Position::After(stream),
            complete: false,
        });
    };
    let hour_end = (first.div_euclid(HOUR_NS) + 1) * HOUR_NS;
    let last = tx
        .prepare_cached(&format!(
            "SELECT fetched_at_instant {range} ORDER BY fetched_at_instant DESC LIMIT 1"
        ))?
        .query_row(
            params![
                stream.provider,
                identity,
                stream.pool,
                first,
                hour_end,
                person
            ],
            at,
        )?;
    let from_next = if first == last {
        hour_end
    } else {
        // Bound the number of rows examined, not just the number deleted. A
        // range with many protected rows must also release the writer promptly.
        let cap = tx
            .prepare_cached(&format!(
                "SELECT fetched_at_instant {range} ORDER BY fetched_at_instant LIMIT 1 OFFSET ?7"
            ))?
            .query_row(
                params![
                    stream.provider,
                    identity,
                    stream.pool,
                    first,
                    last,
                    person,
                    MAX_ROWS - 1
                ],
                at,
            )
            .optional()?;
        let delete_before = cap.map_or(last, |at| at + 1);
        // Other computers match a key by the ID in its readings. Keep each reading
        // whose ID differs from the kept last one, so that an hour in which the
        // key was replaced doesn't look like an hour with one key.
        let one_key = if kind.credential() {
            format!(
                "same_key IS (SELECT l.same_key FROM {table} l WHERE l.provider=?1
                 AND l.{column}=?2 AND l.pool_key=?3 AND l.fetched_at_instant=?8)"
            )
        } else {
            "?8 IS NOT NULL".to_owned()
        };
        tx.prepare_cached(&format!(
            "DELETE {range} AND {one_key}
             AND NOT EXISTS (SELECT 1 FROM quota_reset_period
                             WHERE credential=?7 AND provider=?1 AND identity=?2 AND quota_reset_period.person_id=?6 AND pool_key=?3
                               AND first_fetched={table}.fetched_at_instant)"
        ))?
        .execute(params![
            stream.provider,
            identity,
            stream.pool,
            first,
            delete_before,
            person,
            kind.credential(),
            last
        ])?;
        cap.map_or(hour_end, |at| at + 1)
    };
    if from_next == hour_end {
        tx.prepare_cached(
            "INSERT INTO quota_retention_cursor(credential,provider,identity,person_id,pool_key,thinned_before)
             VALUES (?1,?2,?3,?4,?5,?6)
             ON CONFLICT(credential,provider,identity,person_id,pool_key) DO UPDATE
             SET thinned_before=excluded.thinned_before",
        )?.execute(params![kind.credential(), stream.provider, identity, person, stream.pool, hour_end])?;
    }
    Ok(Batch {
        next: Position::InStream {
            stream,
            from: from_next,
        },
        complete: false,
    })
}

#[cfg(test)]
mod tests;
