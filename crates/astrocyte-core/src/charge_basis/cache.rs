use rusqlite::{params, Connection, OptionalExtension, Transaction};

use super::{sort_and_validate, ChargeBasisFacts, MAX_CATALOG_FACTS};

impl ChargeBasisFacts {
    /// Restore the last good facts. Only a missing row means nothing has been loaded.
    pub fn load_cached(conn: &Connection) -> Result<Option<(i64, Self)>, String> {
        let row: Option<(i64, String)> = conn
            .query_row(
                "SELECT rates_version,facts_json FROM charge_basis_cache WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        let Some((rates_version, json)) = row else {
            return Ok(None);
        };
        let mut facts: Self = serde_json::from_str(&json).map_err(|error| error.to_string())?;
        let entries = facts
            .pairs
            .values()
            .chain(facts.plans.values())
            .flat_map(|group| group.values())
            .map(Vec::len)
            .sum::<usize>();
        if entries > MAX_CATALOG_FACTS {
            return Err("too many stored charge-basis facts".into());
        }
        sort_and_validate(&mut facts.pairs)
            .map_err(|()| "invalid stored charge-basis pair timeline")?;
        sort_and_validate(&mut facts.plans)
            .map_err(|()| "invalid stored charge-basis plan timeline")?;
        Ok(Some((rates_version, facts)))
    }

    /// Replace the cache with decoded facts from a successful catalog read.
    pub fn publish_cached(
        &self,
        tx: &Transaction<'_>,
        rates_version: i64,
        read_at_ms: i64,
    ) -> Result<(), String> {
        let json = serde_json::to_string(self).map_err(|error| error.to_string())?;
        tx.execute(
            "INSERT INTO charge_basis_cache(id,rates_version,read_at_ms,facts_json)
             VALUES(1,?1,?2,?3)
             ON CONFLICT(id) DO UPDATE SET rates_version=excluded.rates_version,
                 read_at_ms=excluded.read_at_ms,facts_json=excluded.facts_json",
            params![rates_version, read_at_ms, json],
        )
        .map_err(|error| error.to_string())?;
        Ok(())
    }
}
