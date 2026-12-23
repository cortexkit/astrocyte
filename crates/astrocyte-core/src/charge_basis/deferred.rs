//! Calls recorded while nothing from the Model Catalog could decide their
//! charge basis, waiting for the decision to be made.

use rusqlite::{params, Connection, Transaction};

use super::{decide_call, vault_plan_key, CallFacts, ChargeBasisFacts, VaultBasis};
use crate::fact::ChargeBasis;
use crate::ingest::stored_value_error;

/// One recorded call whose charge-basis decision was postponed.
#[derive(Clone, Debug)]
pub struct DeferredCall {
    pub event_key: i64,
    pub event_id: String,
    /// The credential that paid, as the vault and the plan history key it.
    pub credential: Option<String>,
    /// Whether the catalog's rules may judge this call's sign-in method.
    pub catalog_judges: bool,
    /// The basis the event carries now. It is no longer unknown when an
    /// operator corrected the call while it waited.
    pub recorded_basis: ChargeBasis,
    provider: Option<String>,
    occurred_at_ms: Option<i64>,
    producer_basis: ChargeBasis,
    method: String,
}

impl DeferredCall {
    /// Decide the call as intake would have with these inputs.
    pub fn decide(
        &self,
        conn: &Connection,
        vault: Option<VaultBasis>,
        facts: &ChargeBasisFacts,
    ) -> rusqlite::Result<ChargeBasis> {
        let decided = decide_call(
            &CallFacts {
                provider: self.provider.as_deref(),
                credential: self.credential.as_deref(),
                occurred_at_ms: self.occurred_at_ms,
                producer_basis: self.producer_basis,
                method: &self.method,
            },
            vault,
            self.catalog_judges.then_some(facts),
            |credential, provider, at_ms| vault_plan_key(conn, credential, provider, at_ms),
        )?;
        Ok(decided.map_or(self.producer_basis, |(basis, _)| basis))
    }
}

/// Up to `limit` waiting calls recorded after `after`, in recording order.
pub fn deferred_calls(
    conn: &Connection,
    after: i64,
    limit: usize,
) -> rusqlite::Result<Vec<DeferredCall>> {
    let parse = |column: usize, field: &str, value: String| {
        ChargeBasis::parse(&value).ok_or_else(|| stored_value_error(column, field, &value))
    };
    conn.prepare_cached(
        "SELECT q.event_key,e.event_id,e.provider,COALESCE(e.resolved_credential,e.auth_selection),
                e.occurred_at_ms,e.charge_basis,d.producer_basis,d.sign_in_method,q.catalog_judges
         FROM charge_basis_deferred q
         JOIN usage_event e USING(event_key)
         JOIN charge_basis_decision d USING(event_key)
         WHERE q.event_key>?1 ORDER BY q.event_key LIMIT ?2",
    )?
    .query_map(
        params![after, i64::try_from(limit).unwrap_or(i64::MAX)],
        |row| {
            Ok(DeferredCall {
                event_key: row.get(0)?,
                event_id: row.get(1)?,
                provider: row.get(2)?,
                credential: row.get(3)?,
                occurred_at_ms: row.get(4)?,
                recorded_basis: parse(5, "usage_event.charge_basis", row.get(5)?)?,
                producer_basis: parse(6, "charge_basis_decision.producer_basis", row.get(6)?)?,
                method: row.get(7)?,
                catalog_judges: row.get(8)?,
            })
        },
    )?
    .collect()
}

/// Take a call off the queue. Run it in the transaction that corrects the
/// call, so a crash cannot separate the two.
pub fn resolve_deferred_in_tx(tx: &Transaction<'_>, event_key: i64) -> rusqlite::Result<()> {
    tx.prepare_cached("DELETE FROM charge_basis_deferred WHERE event_key=?1")?
        .execute([event_key])?;
    Ok(())
}

/// How many recorded calls still wait for a decision.
pub fn deferred_count(conn: &Connection) -> rusqlite::Result<u64> {
    let count: i64 = conn.query_row("SELECT COUNT(*) FROM charge_basis_deferred", [], |row| {
        row.get(0)
    })?;
    Ok(count.unsigned_abs())
}
