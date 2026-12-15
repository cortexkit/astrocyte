use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompareRequest {
    pub from_ms: i64,
    pub to_ms: i64,
}

#[derive(Debug, Serialize)]
pub struct CompareRow {
    pub producer: String,
    pub provider: String,
    pub sign_in_method: String,
    pub producer_basis: String,
    pub decided_basis: String,
    pub source: String,
    pub count: i64,
    pub disagrees: bool,
}

pub fn compare(conn: &Connection, range: &CompareRequest) -> rusqlite::Result<Vec<CompareRow>> {
    let mut statement = conn.prepare_cached(
        "SELECT e.producer, e.provider, s.sign_in_method, s.producer_basis,
                s.decided_basis, s.source, COUNT(*), s.producer_basis != s.decided_basis
         FROM charge_basis_decision s JOIN usage_event e ON e.event_key=s.event_key
         WHERE COALESCE(e.occurred_at_ms,e.recorded_at_ms) >= ?1
           AND COALESCE(e.occurred_at_ms,e.recorded_at_ms) < ?2
         GROUP BY e.producer, e.provider, s.sign_in_method, s.producer_basis, s.decided_basis, s.source
         ORDER BY e.producer, e.provider, s.sign_in_method, s.producer_basis, s.decided_basis, s.source",
    )?;
    let rows = statement.query_map(params![range.from_ms, range.to_ms], |row| {
        Ok(CompareRow {
            producer: row.get(0)?,
            provider: row.get(1)?,
            sign_in_method: row.get(2)?,
            producer_basis: row.get(3)?,
            decided_basis: row.get(4)?,
            source: row.get(5)?,
            count: row.get(6)?,
            disagrees: row.get(7)?,
        })
    })?;
    rows.collect()
}
