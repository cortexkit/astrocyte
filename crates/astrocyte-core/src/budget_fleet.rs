//! Durable copies of peer totals and the computer history of the local ledger.

use rusqlite::{params, Connection, Transaction};

#[derive(Debug, PartialEq, Eq)]
pub struct SavedRecord {
    pub computer: String,
    pub record: String,
    pub received_at_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LedgerComputer {
    pub since_ms: i64,
    pub computer: String,
}

/// A record of another computer that this version couldn't read. Its totals are
/// unknown, so only its text's digest is kept, to tell it from the next one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnreadableRecord {
    pub digest: String,
    /// When this text first arrived.
    pub seen_at_ms: i64,
}

pub fn load_records(conn: &Connection) -> rusqlite::Result<Vec<SavedRecord>> {
    let mut statement =
        conn.prepare("SELECT computer, record, received_at_ms FROM fleet_spend_record")?;
    let rows = statement.query_map([], |row| {
        Ok(SavedRecord {
            computer: row.get(0)?,
            record: row.get(1)?,
            received_at_ms: row.get(2)?,
        })
    })?;
    rows.collect()
}

pub fn load_computers(conn: &Connection) -> rusqlite::Result<Vec<LedgerComputer>> {
    let mut statement =
        conn.prepare("SELECT since_ms, computer FROM ledger_computer ORDER BY since_ms")?;
    let rows = statement.query_map([], |row| {
        Ok(LedgerComputer {
            since_ms: row.get(0)?,
            computer: row.get(1)?,
        })
    })?;
    rows.collect()
}

pub fn save_record(
    tx: &Transaction<'_>,
    computer: &str,
    record: &str,
    received_at_ms: i64,
) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "INSERT INTO fleet_spend_record (computer, record, received_at_ms) VALUES (?1, ?2, ?3)
         ON CONFLICT(computer) DO UPDATE SET
         record = excluded.record, received_at_ms = excluded.received_at_ms",
    )?
    .execute(params![computer, record, received_at_ms])?;
    Ok(())
}

pub fn delete_record(tx: &Transaction<'_>, computer: &str) -> rusqlite::Result<()> {
    tx.prepare_cached("DELETE FROM fleet_spend_record WHERE computer = ?1")?
        .execute([computer])?;
    Ok(())
}

pub fn load_unreadable(conn: &Connection) -> rusqlite::Result<Vec<(String, UnreadableRecord)>> {
    let mut statement =
        conn.prepare("SELECT computer, digest, seen_at_ms FROM fleet_unreadable_record")?;
    let rows = statement.query_map([], |row| {
        Ok((
            row.get(0)?,
            UnreadableRecord {
                digest: row.get(1)?,
                seen_at_ms: row.get(2)?,
            },
        ))
    })?;
    rows.collect()
}

pub fn save_unreadable(
    tx: &Transaction<'_>,
    computer: &str,
    record: &UnreadableRecord,
) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "INSERT INTO fleet_unreadable_record (computer, digest, seen_at_ms) VALUES (?1, ?2, ?3)
         ON CONFLICT(computer) DO UPDATE SET
         digest = excluded.digest, seen_at_ms = excluded.seen_at_ms",
    )?
    .execute(params![computer, record.digest, record.seen_at_ms])?;
    Ok(())
}

pub fn delete_unreadable(tx: &Transaction<'_>, computer: &str) -> rusqlite::Result<()> {
    tx.prepare_cached("DELETE FROM fleet_unreadable_record WHERE computer = ?1")?
        .execute([computer])?;
    Ok(())
}

pub fn save_computer(tx: &Transaction<'_>, entry: &LedgerComputer) -> rusqlite::Result<()> {
    tx.prepare_cached("INSERT INTO ledger_computer (since_ms, computer) VALUES (?1, ?2)")?
        .execute(params![entry.since_ms, entry.computer])?;
    Ok(())
}
