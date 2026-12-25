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

pub fn save_computer(tx: &Transaction<'_>, entry: &LedgerComputer) -> rusqlite::Result<()> {
    tx.prepare_cached("INSERT INTO ledger_computer (since_ms, computer) VALUES (?1, ?2)")?
        .execute(params![entry.since_ms, entry.computer])?;
    Ok(())
}
