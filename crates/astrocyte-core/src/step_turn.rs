//! Resolve a served step's turn and service level from its durable ledger call.

use rusqlite::{params, CachedStatement, Connection, OptionalExtension, Row};

use crate::broca::ModeSource;
use crate::cache_diagnostics::step_producer;
use crate::step_tier::{applied_level, served_level};

// For a call with several payer attempts, the claims must agree on the turn
// and on any run IDs they report. Read just the claims for the call at hand.
// The mode was fixed with the call, from its session file or the payer attempt
// chosen then.
macro_rules! recorded_sql {
    () => {
        "SELECT COALESCE(NULLIF(e.run_ref,''), (
            SELECT CASE WHEN min(l.run_id)=max(l.run_id) THEN NULLIF(min(l.run_id),'') END
            FROM thalamus_payer_call_identity i
            CROSS JOIN thalamus_payer_run_link l ON l.attempt_id=i.attempt_id
            WHERE i.event_id=e.event_id
            HAVING min(l.turn_id)=max(l.turn_id))),
            (SELECT mode FROM event_requested_mode WHERE event_key=e.event_key),e.producer"
    };
}

const CACHE_STEP_SQL: &str = concat!(
    recorded_sql!(),
    " FROM cache_step_sequence s CROSS JOIN usage_event e ON e.event_key=s.event_key
      WHERE s.cursor=?1"
);

// A Model Runner attempt keeps both levels on its own row.
const MODEL_RUNNER_STEP_SQL: &str = "SELECT NULLIF(e.run_ref,''),
        a.requested_service_tier,a.served_service_tier
    FROM cache_step_sequence s CROSS JOIN usage_event e ON e.event_key=s.event_key
    CROSS JOIN broca_attempt_detail a ON a.event_key=e.event_key
    WHERE s.cursor=?1";

// A file row's step_ref is producer_ref. File readers either omit lineage
// or use their session as lineage. Each branch seeks the whole natural key;
// session and time keep a reused reference from resolving to another call.
const FEED_STEP_SQL: &str = concat!(
    recorded_sql!(),
    " FROM usage_event e WHERE e.event_key=(
        SELECT max(event_key) FROM (
            SELECT event_key FROM usage_event
            WHERE producer=?1 AND producer_lineage IS NULL AND producer_ref=?2
                AND session=?3 AND occurred_at_ms=?4
            UNION ALL
            SELECT event_key FROM usage_event
            WHERE producer=?1 AND producer_lineage=?3 AND producer_ref=?2
                AND session=?3 AND occurred_at_ms=?4
        ))"
);

#[derive(Default)]
pub(crate) struct Recorded {
    pub run_id: Option<String>,
    pub service_tier_applied: Option<String>,
    pub service_tier_served: Option<String>,
}

impl Recorded {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        let mode = row.get::<_, Option<String>>(1)?;
        let (applied, served) = match ModeSource::of_harness_call(&row.get::<_, String>(2)?) {
            ModeSource::Requested => (mode.and_then(applied_level), None),
            ModeSource::Served => (None, mode.and_then(served_level)),
        };
        Ok(Self {
            run_id: row.get(0)?,
            service_tier_applied: applied,
            service_tier_served: served,
        })
    }
}

pub(crate) fn for_cursor(conn: &Connection, cursor: i64) -> rusqlite::Result<Recorded> {
    Ok(conn
        .prepare_cached(CACHE_STEP_SQL)?
        .query_row([cursor], Recorded::read)
        .optional()?
        .unwrap_or_default())
}

/// [`for_cursor`] for a step of Model Runner's recorded history.
pub(crate) fn for_model_runner(conn: &Connection, cursor: i64) -> rusqlite::Result<Recorded> {
    let level = |level: Option<String>, read: fn(String) -> Option<String>| level.and_then(read);
    Ok(conn
        .prepare_cached(MODEL_RUNNER_STEP_SQL)?
        .query_row([cursor], |row| {
            Ok(Recorded {
                run_id: row.get(0)?,
                service_tier_applied: level(row.get(1)?, applied_level),
                service_tier_served: level(row.get(2)?, served_level),
            })
        })
        .optional()?
        .unwrap_or_default())
}

/// A feed page may have many file rows or none. Prepare the durable lookup
/// only for the first file row, then reuse it for the rest of the page.
pub(crate) struct FileLookup<'conn> {
    conn: &'conn Connection,
    statement: Option<CachedStatement<'conn>>,
}

impl<'conn> FileLookup<'conn> {
    pub(crate) fn new(conn: &'conn Connection) -> Self {
        Self {
            conn,
            statement: None,
        }
    }

    pub(crate) fn read(
        &mut self,
        harness: &str,
        step_ref: &str,
        session: &str,
        at: i64,
    ) -> rusqlite::Result<Recorded> {
        let statement = match &mut self.statement {
            Some(statement) => statement,
            slot @ None => slot.insert(self.conn.prepare_cached(FEED_STEP_SQL)?),
        };
        Ok(statement
            .query_row(
                params![step_producer(harness), step_ref, session, at],
                Recorded::read,
            )
            .optional()?
            .unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_turn_lookups_use_indexed_seeks() {
        let conn = Connection::open_in_memory().unwrap();
        crate::store::initialize_connection(&conn).unwrap();
        for migration in crate::store::MIGRATIONS {
            conn.execute_batch(migration.statements).unwrap();
        }
        fn explain(conn: &Connection, sql: &str, params: impl rusqlite::Params) -> String {
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map(params, |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
                .join("\n");
            println!("{plan}");
            assert!(plan.contains("SEARCH e USING INTEGER PRIMARY KEY (rowid=?)"));
            assert!(plan.contains(
                "SEARCH i USING COVERING INDEX thalamus_payer_call_identity_event (event_id=?)"
            ));
            assert!(plan.contains("SEARCH l USING PRIMARY KEY (attempt_id=?)"));
            assert!(
                plan.contains("SEARCH event_requested_mode USING INTEGER PRIMARY KEY (rowid=?)")
            );
            plan
        }
        let history = explain(&conn, CACHE_STEP_SQL, [1]);
        assert!(history.contains("SEARCH s USING INTEGER PRIMARY KEY (rowid=?)"));
        let feed = explain(&conn, FEED_STEP_SQL, params!["pi", "step", "session", 1]);
        let natural_key_seeks = feed.lines().filter(|line| {
            (line.starts_with("SEARCH usage_event USING INDEX sqlite_autoindex_usage_event_")
                && line.ends_with("(producer=? AND producer_lineage=? AND producer_ref=?)"))
                || *line == "SEARCH usage_event USING INDEX usage_event_natural_key_lineage_absent (producer=? AND producer_ref=?)"
        });
        assert_eq!(natural_key_seeks.count(), 2, "{feed}");
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {MODEL_RUNNER_STEP_SQL}"))
            .unwrap()
            .query_map([1], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            plan,
            ["s", "e", "a"]
                .map(|table| format!("SEARCH {table} USING INTEGER PRIMARY KEY (rowid=?)"))
        );
    }
}
