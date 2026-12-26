//! Calls that a harness makes beside the chat.
//!
//! A title, a summary of a long chat, or a request that only keeps a cache alive
//! belongs to the chat's session and is paid like a reply. But it is not a step
//! of the chat: it sends another prompt, so between two replies it would look as
//! if the chat had lost its cache. The producer reference tells the two apart.

/// Each arm checks its producer first. Unary `+` keeps SQLite from using the
/// producer index to decide whether a row is a side call.
macro_rules! side_call_sql {
    ($event:literal) => {
        concat!(
            "(0",
            app_sql!(side_arms OpenCode, $event),
            app_sql!(side_arms Pi, $event),
            app_sql!(side_arms OhMyPi, $event),
            app_sql!(side_arms Kimi, $event),
            app_sql!(side_arms ClaudeCode, $event),
            ")"
        )
    };
}
pub(crate) use side_call_sql;

#[cfg(test)]
mod tests {
    use crate::app_rules::{App, StepPolicy};

    #[test]
    fn side_call_sql_matches_the_declared_policy_for_every_app() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        let mut glob = conn.prepare("SELECT ?1 GLOB ?2").unwrap();
        let mut matches_glob = |reference: &str, pattern: &str| {
            glob.query_row([reference, pattern], |row| row.get::<_, bool>(0))
                .unwrap()
        };
        let patterns = |app: App| match app.rules().steps {
            StepPolicy::ExcludeSideCalls(patterns) => patterns,
            StepPolicy::All
            | StepPolicy::None
            | StepPolicy::PayerMain
            | StepPolicy::WholeAttempts => &[],
        };
        let mut references = vec!["ordinary-reference".to_owned()];
        for pattern in App::ALL.iter().copied().flat_map(patterns) {
            let witness = pattern.replace('*', "example");
            assert!(matches_glob(&witness, pattern), "no witness for {pattern}");
            references.push(witness);
        }

        let mut sql = conn
            .prepare(concat!(
                "SELECT ",
                side_call_sql!("e"),
                " FROM (SELECT ?1 AS producer,?2 AS producer_ref) e"
            ))
            .unwrap();
        for &app in App::ALL {
            let rules = app.rules();
            for producer in [Some(rules.producer), rules.saved_alias]
                .into_iter()
                .flatten()
            {
                for reference in &references {
                    let expected = producer == rules.producer
                        && patterns(app)
                            .iter()
                            .any(|pattern| matches_glob(reference, pattern));
                    let found: bool = sql
                        .query_row([producer, reference], |row| row.get(0))
                        .unwrap();
                    assert_eq!(found, expected, "{producer} {reference}");
                }
            }
        }
    }

    #[test]
    fn only_the_producers_own_side_calls_match() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        let summary = crate::opencode_compaction::reference("msg_1");
        for (producer, producer_ref, beside) in [
            ("opencode", summary.as_str(), true),
            ("opencode", "msg_1", false),
            ("opencode", "msg_compaction:1", false),
            ("pi", "compaction:msg_1", false),
            ("pi", "pi:operation:1", true),
            ("pi", "pi:response:pi:operation:1", false),
            ("omp", "omp:operation:1", true),
            ("omp", "1", false),
            ("codex", "omp:operation:1", false),
            ("kimi", "kimi:operation:main:1:1", true),
            ("kimi", "main:1:1", false),
            ("claude-code", "req:advisor:1", true),
            ("claude-code", "req:compaction:1", true),
            ("claude-code", ":advisor:", true),
            ("claude-code", "req:Advisor:1", false),
            ("claude-code", "req:advisor", false),
            ("claude-code", "compaction:1", false),
            ("opencode", "compaction:", true),
            ("opencode", "before:compaction:1", false),
            ("opencode-v2", "compaction:1", false),
            ("unknown-app", "req:advisor:1", false),
        ] {
            let sql = concat!(
                "SELECT ",
                side_call_sql!("e"),
                " FROM (SELECT ?1 AS producer,?2 AS producer_ref) e"
            );
            let found: bool = conn
                .query_row(sql, [producer, producer_ref], |row| row.get(0))
                .unwrap();
            assert_eq!(found, beside, "{producer} {producer_ref}");
        }
    }
}
