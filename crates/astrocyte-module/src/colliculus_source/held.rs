//! Media entries that this version can't read, and the acknowledgement that waits
//! for them.
//!
//! Voice and Media never serves an acknowledged entry again, and it keeps an
//! unacknowledged one as long as a Spending Tracker is installed. So the read
//! position moves past an unreadable entry, but the acknowledgement stops just
//! before the oldest one. The next start reads these entries once more. When the
//! last one was read or is too old, the acknowledgement catches up in one step.
//!
//! A row belongs to the numbering of the current feed. A feed that starts again
//! clears them all. The evidence in `set_aside_record` stays either way.

use rusqlite::{Connection, OptionalExtension, Transaction};

/// How long an entry holds the acknowledgement back.
pub(super) const HELD_FOR_MS: i64 = 30 * 24 * 60 * 60 * 1_000;

/// Feed positions are unsigned 64-bit numbers. With all 20 digits their text sorts
/// like the numbers.
fn text(seq: u64) -> String {
    format!("{seq:020}")
}

fn failed(error: rusqlite::Error) -> String {
    format!("held media entries: {error}")
}

pub(super) fn hold(tx: &Transaction<'_>, seq: u64, now: i64) -> Result<(), String> {
    tx.execute(
        "INSERT OR IGNORE INTO media_entry_held(seq,held_since_ms) VALUES (?1,?2)",
        rusqlite::params![text(seq), now],
    )
    .map(drop)
    .map_err(failed)
}

pub(super) fn release(tx: &Transaction<'_>, seq: u64) -> Result<(), String> {
    tx.execute("DELETE FROM media_entry_held WHERE seq=?1", [text(seq)])
        .map(drop)
        .map_err(failed)
}

/// Forget everything up to `seq`, and return whether there was anything.
pub(super) fn release_through(tx: &Transaction<'_>, seq: u64) -> Result<bool, String> {
    tx.execute("DELETE FROM media_entry_held WHERE seq<=?1", [text(seq)])
        .map(|rows| rows != 0)
        .map_err(failed)
}

/// The first held entry after `seq` that is not too old. The age is measured in both
/// directions, so a clock that ran ahead can't hold the acknowledgement for longer.
pub(super) fn next_after(conn: &Connection, seq: u64, now: i64) -> Result<Option<u64>, String> {
    let next: Option<String> = conn
        .query_row(
            "SELECT seq FROM media_entry_held
             WHERE seq>?1 AND abs(?2-held_since_ms)<?3 ORDER BY seq LIMIT 1",
            rusqlite::params![text(seq), now, HELD_FOR_MS],
            |row| row.get(0),
        )
        .optional()
        .map_err(failed)?;
    next.map(|seq| {
        seq.parse()
            .map_err(|error| format!("held media entry: {error}"))
    })
    .transpose()
}

/// The held entries from `first` to `last`.
pub(super) fn between(conn: &Connection, first: u64, last: u64) -> Result<Vec<u64>, String> {
    let mut statement = conn
        .prepare("SELECT seq FROM media_entry_held WHERE seq BETWEEN ?1 AND ?2 ORDER BY seq")
        .map_err(failed)?;
    let held = statement
        .query_map([text(first), text(last)], |row| row.get::<_, String>(0))
        .map_err(failed)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(failed)?;
    held.iter()
        .map(|seq| {
            seq.parse()
                .map_err(|error| format!("held media entry: {error}"))
        })
        .collect()
}

/// How far a reader that has committed everything up to `cursor` may acknowledge.
pub(super) fn acknowledge_through(conn: &Connection, cursor: u64, now: i64) -> Result<u64, String> {
    Ok(next_after(conn, 0, now)?.map_or(cursor, |oldest| cursor.min(oldest - 1)))
}
