//! Service levels of a served step, from the durable record of its call.

use cortexkit_usage_steps::StepRow;
use rusqlite::{params, Connection, Params};
use serde_json::{Map, Value};

/// The Model Runner's module id: the harness of its feed rows, whose
/// `step_ref` is the provider attempt's id.
pub(crate) const MODEL_RUNNER: &str = "broca";

macro_rules! attempt_sql {
    ($source:literal) => {
        concat!(
            "SELECT a.requested_service_tier,a.served_service_tier,e.provider,e.model ",
            $source,
            " AND a.attempt_id=?2 ORDER BY a.share_index"
        )
    };
}

const BY_FACT_SQL: &str = attempt_sql!(
    "FROM broca_attempt_detail a CROSS JOIN usage_event e ON e.event_key=a.event_key
     WHERE a.fact_id=?1"
);

// An attempt's id alone has no index, but its run does. A run has few enough
// attempts to check each of them.
const BY_RUN_SQL: &str = attempt_sql!(
    "FROM usage_event e CROSS JOIN broca_attempt_detail a ON a.event_key=e.event_key
     WHERE e.run_ref=?1"
);

/// The level to report as put on the request. Standard is reported by leaving
/// it out, and the row contract has no member for a level it doesn't list.
pub(crate) fn applied_level(requested: String) -> Option<String> {
    StepRow::SERVICE_TIER_APPLIED_LEVELS
        .contains(&requested.as_str())
        .then_some(requested)
}

const STANDARD: &str = "standard";

/// The level the provider stated, in the contract's word for it when there is
/// one. Providers name the standard level `default` too.
pub(crate) fn served_level(stated: String) -> Option<String> {
    match stated.as_str() {
        "" => None,
        "default" => Some(STANDARD.into()),
        _ => Some(stated),
    }
}

/// Whether the row names a level other than standard, requested or served.
pub(crate) fn is_not_standard(row: &Map<String, Value>) -> bool {
    row.contains_key("service_tier_applied")
        || row
            .get("service_tier_served")
            .is_some_and(|level| level != STANDARD)
}

/// Set the levels of a Model Runner row from the attempt recorded under
/// `fact_id`. Returns whether the row changed.
pub(crate) fn set_from_fact(
    conn: &Connection,
    row: &mut Map<String, Value>,
    fact_id: &str,
) -> rusqlite::Result<bool> {
    let attempt = row["step_ref"].as_str().unwrap_or_default().to_owned();
    set(conn, row, BY_FACT_SQL, params![fact_id, attempt])
}

/// Set the levels of a Model Runner row whose attempt may already be recorded.
pub(crate) fn set_from_run(
    conn: &Connection,
    row: &mut Map<String, Value>,
    run_id: &str,
) -> rusqlite::Result<bool> {
    let attempt = row["step_ref"].as_str().unwrap_or_default().to_owned();
    set(conn, row, BY_RUN_SQL, params![run_id, attempt])
}

fn set(
    conn: &Connection,
    row: &mut Map<String, Value>,
    sql: &str,
    key: impl Params,
) -> rusqlite::Result<bool> {
    let mut statement = conn.prepare_cached(sql)?;
    let mut shares = statement.query(key)?;
    let mut applied = None;
    let mut served: Option<Option<String>> = None;
    while let Some(share) = shares.next()? {
        applied = applied_level(share.get(0)?);
        // One attempt can be handed to another model inside the provider, and
        // each share then reports its own level. Take only the model that
        // answered, and nothing if its own shares disagree.
        let answered = ["provider", "model"]
            .iter()
            .zip([share.get::<_, Option<String>>(2)?, share.get(3)?])
            .all(|(name, value)| row.get(*name).and_then(Value::as_str) == value.as_deref());
        if answered {
            let stated = share.get::<_, Option<String>>(1)?.and_then(served_level);
            served = Some(match served {
                Some(previous) if previous != stated => None,
                _ => stated,
            });
        }
    }
    let mut changed = false;
    for (name, level) in [
        ("service_tier_applied", applied),
        ("service_tier_served", served.flatten()),
    ] {
        if row.get(name).and_then(Value::as_str) == level.as_deref() {
            continue;
        }
        changed = true;
        match level {
            Some(level) => row.insert(name.into(), Value::from(level)),
            None => row.remove(name),
        };
    }
    Ok(changed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn step_tier_attempt_lookups_use_indexed_seeks() {
        let conn = crate::test_support::conn();
        for (sql, seeks) in [
            (
                BY_FACT_SQL,
                [
                    "(fact_id=?)",
                    "SEARCH e USING INTEGER PRIMARY KEY (rowid=?)",
                ],
            ),
            (
                BY_RUN_SQL,
                [
                    "SEARCH e USING INDEX usage_event_run_time (run_ref=?)",
                    "SEARCH a USING INTEGER PRIMARY KEY (rowid=?)",
                ],
            ),
        ] {
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map(["key", "attempt"], |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
                .join("\n");
            for seek in seeks {
                assert!(plan.contains(seek), "{plan}");
            }
            assert!(!plan.contains("SCAN"), "{plan}");
        }
    }

    #[test]
    fn step_tier_levels_keep_an_unfamiliar_served_name_and_omit_standard_applied() {
        for level in StepRow::SERVICE_TIER_APPLIED_LEVELS {
            assert_eq!(applied_level((*level).into()).as_deref(), Some(*level));
        }
        for level in ["standard", "default", "", "turbo"] {
            assert_eq!(applied_level(level.into()), None, "{level}");
        }
        for (stated, served) in [
            ("priority", Some("priority")),
            ("standard", Some("standard")),
            ("default", Some("standard")),
            ("provider-special", Some("provider-special")),
            ("", None),
        ] {
            assert_eq!(served_level(stated.into()).as_deref(), served, "{stated}");
        }
    }
}
