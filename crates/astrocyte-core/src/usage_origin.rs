//! Origin of one recorded call: CortexKit's own runners and services, or an
//! unmanaged harness call. Runs and reports both classify with this module so
//! their populations cannot disagree.
//!
//! Classification reads only the recorded producer and runner. It never uses
//! folder ownership, paying account, charge basis or pricing state as a proxy:
//! those describe money, not who started the call.

use serde::{Deserialize, Serialize};

/// Producers of harness sessions started outside a CortexKit runner. These are
/// the same nine names used for Runs' ungrouped `unmanaged` owner buckets.
pub const UNMANAGED_PRODUCERS: [&str; 9] = crate::app_rules::UNMANAGED_PRODUCERS;

/// SQL string literals of `UNMANAGED_PRODUCERS` for `IN (...)` predicates over a
/// producer name column, generated from the app declaration.
pub const UNMANAGED_PRODUCERS_SQL: &str = app_unmanaged_producers_sql!();

/// Which population a call belongs to.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum Origin {
    /// Everything that is not an unmanaged call: every recorded runner label,
    /// and runner-less calls from producers outside `UNMANAGED_PRODUCERS`
    /// (including `broca`, Magic Context, Agent Tools and Service Connections
    /// pushes, and Thalamus harness calls). This is the report default.
    #[default]
    CortexKit,
    /// A producer in `UNMANAGED_PRODUCERS` with no recorded runner.
    Unmanaged,
}

impl Origin {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CortexKit => "cortexkit",
            Self::Unmanaged => "unmanaged",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "cortexkit" => Some(Self::CortexKit),
            "unmanaged" => Some(Self::Unmanaged),
            _ => None,
        }
    }

    pub fn includes(self, producer: &str, runner: Option<&str>) -> bool {
        classify(producer, runner) == self
    }
}

pub fn is_unmanaged_producer(producer: &str) -> bool {
    UNMANAGED_PRODUCERS.contains(&producer)
}

/// A call is unmanaged only when its producer is in `UNMANAGED_PRODUCERS` and
/// its runner is missing. Any recorded runner label makes it CortexKit, and a
/// `broca` call with no runner is a run call rather than an unmanaged one.
pub fn classify(producer: &str, runner: Option<&str>) -> Origin {
    if runner.is_none() && is_unmanaged_producer(producer) {
        Origin::Unmanaged
    } else {
        Origin::CortexKit
    }
}

/// SQL predicate over `usage_event` columns (`producer`, `runner`) selecting
/// exactly `origin`'s calls. Uses literal producer names and no bind parameters
/// so callers can embed it in parameterless and parameterized queries alike.
pub fn event_sql(origin: Origin) -> String {
    columns_sql(origin, "producer", "runner")
}

/// Select by origin given SQL expressions for the producer name and nullable runner name.
pub(crate) fn columns_sql(origin: Origin, producer: &str, runner: &str) -> String {
    match origin {
        Origin::Unmanaged => {
            format!("({producer} IN ({UNMANAGED_PRODUCERS_SQL}) AND {runner} IS NULL)")
        }
        Origin::CortexKit => {
            format!("({runner} IS NOT NULL OR {producer} NOT IN ({UNMANAGED_PRODUCERS_SQL}))")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unmanaged_requires_a_listed_producer_and_missing_runner() {
        assert_eq!(
            UNMANAGED_PRODUCERS,
            [
                "claude-code",
                "codex",
                "opencode",
                "opencode-v2",
                "pi",
                "gemini",
                "goose",
                "omp",
                "kimi"
            ]
        );
        let parsed_sql: Vec<&str> = UNMANAGED_PRODUCERS_SQL
            .split(',')
            .map(|part| part.trim_matches('\''))
            .collect();
        assert_eq!(parsed_sql, UNMANAGED_PRODUCERS);

        for producer in UNMANAGED_PRODUCERS {
            assert_eq!(classify(producer, None), Origin::Unmanaged, "{producer}");
            for runner in [
                "pi",
                "claude-code",
                "thalamus",
                "broca",
                "custom-runner",
                "",
            ] {
                assert_eq!(
                    classify(producer, Some(runner)),
                    Origin::CortexKit,
                    "{producer} with runner {runner:?}"
                );
            }
        }

        for producer in [
            "broca",
            "magic-context",
            "agent-tools",
            "service-connections",
            "thalamus-harness",
            "colliculus",
            "",
        ] {
            assert_eq!(classify(producer, None), Origin::CortexKit, "{producer}");
        }
        assert_eq!(
            classify("thalamus-harness", Some("thalamus")),
            Origin::CortexKit,
            "early Thalamus events stay CortexKit"
        );
    }

    #[test]
    fn origin_wire_names_and_default_match_report_vocabulary() {
        assert_eq!(Origin::default(), Origin::CortexKit);
        for origin in [Origin::CortexKit, Origin::Unmanaged] {
            assert_eq!(Origin::parse(origin.as_str()), Some(origin));
            let encoded = serde_json::to_string(&origin).unwrap();
            assert_eq!(encoded, format!("\"{}\"", origin.as_str()));
            assert_eq!(serde_json::from_str::<Origin>(&encoded).unwrap(), origin);
        }
        assert_eq!(Origin::parse("unmanaged-ish"), None);
        assert_eq!(Origin::parse(""), None);
    }

    #[test]
    fn sql_predicate_matches_the_rust_classifier_for_events() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE usage_event(producer TEXT NOT NULL, runner TEXT);")
            .unwrap();
        let mut samples = Vec::new();
        for producer in UNMANAGED_PRODUCERS
            .into_iter()
            .chain(["broca", "magic-context", "fixture"])
        {
            for runner in [None, Some("thalamus"), Some("broca"), Some("")] {
                samples.push((producer, runner));
            }
        }
        for (producer, runner) in &samples {
            conn.execute(
                "INSERT INTO usage_event(producer,runner) VALUES(?1,?2)",
                rusqlite::params![producer, runner],
            )
            .unwrap();
        }
        for origin in [Origin::CortexKit, Origin::Unmanaged] {
            let mut expected: Vec<String> = samples
                .iter()
                .filter(|(producer, runner)| origin.includes(producer, *runner))
                .map(|(producer, _)| (*producer).to_string())
                .collect();
            let mut hits: Vec<String> = conn
                .prepare(&format!(
                    "SELECT producer FROM usage_event WHERE {}",
                    event_sql(origin)
                ))
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            expected.sort();
            hits.sort();
            assert_eq!(hits, expected, "usage_event SQL for {origin:?}");
        }
    }

    #[test]
    fn unmanaged_names_and_classifier_match_ledger_sql_and_frozen_migrations() {
        use crate::store::migration_parts;
        use rusqlite::{params, Connection};

        let names = [
            "claude-code",
            "codex",
            "opencode",
            "opencode-v2",
            "pi",
            "gemini",
            "goose",
            "omp",
            "kimi",
        ];
        let conn = Connection::open_in_memory().unwrap();
        crate::store::initialize_connection(&conn).unwrap();
        let (before, v89) = migration_parts(89);
        for migration in before.iter().chain(std::iter::once(v89)) {
            conn.execute_batch(migration.statements).unwrap();
        }
        let buckets = conn
            .prepare(
                "SELECT name FROM execution_local_id WHERE kind='unmanaged' ORDER BY local_id DESC",
            )
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(buckets, names);

        let v114 = migration_parts(114).1.statements;
        let list = v114
            .split_once("p.value IN (")
            .unwrap()
            .1
            .split_once(')')
            .unwrap()
            .0;
        assert_eq!(list, UNMANAGED_PRODUCERS_SQL);
        let mut classify_sql = conn
            .prepare(&format!(
                "SELECT ?1 IN ({UNMANAGED_PRODUCERS_SQL}) AND ?2 IS NULL"
            ))
            .unwrap();
        for (producer, unmanaged) in names.into_iter().map(|name| (name, true)).chain(
            [
                "thalamus-harness",
                "broca",
                "antigravity",
                "opencode2",
                "unknown-app",
            ]
            .into_iter()
            .map(|name| (name, false)),
        ) {
            for runner in [None, Some("thalamus")] {
                let expected = unmanaged && runner.is_none();
                let sql: bool = classify_sql
                    .query_row(params![producer, runner], |row| row.get(0))
                    .unwrap();
                assert_eq!(sql, expected, "{producer} {runner:?}");
                assert_eq!(classify(producer, runner) == Origin::Unmanaged, expected);
            }
        }
    }
}
