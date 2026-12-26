//! Calls that a harness makes beside the chat.
//!
//! A title, a summary of a long chat, or a request that only keeps a cache alive
//! belongs to the chat's session and is paid like a reply. But it is not a step
//! of the chat: it sends another prompt, so between two replies it would look as
//! if the chat had lost its cache. The producer reference tells the two apart.

/// Whether the `usage_event` row `$event` is a call beside the chat, as an SQL
/// condition.
///
/// The first arm holds the list: a producer, and the `GLOB` pattern of such a
/// call's reference. A producer can have several lines. One that is listed also
/// needs the session statements that leave these calls out (see `session_sql` in
/// `cache_diagnostics.rs`).
///
/// The producer test comes first, so an event of another producer costs only that
/// comparison. Each `+` keeps SQLite from choosing a producer index for it.
macro_rules! side_call_sql {
    ($event:literal) => {
        $crate::side_calls::side_call_sql!(
            $event,
            "opencode" => "compaction:*",
            "pi" => "pi:operation:*",
            "omp" => "omp:operation:*",
            "kimi" => "kimi:operation:*",
            "claude-code" => "*:advisor:*",
            "claude-code" => "*:compaction:*",
        )
    };
    ($event:literal, $($producer:literal => $pattern:literal,)+) => {
        concat!(
            "(0",
            $(
                " OR +", $event, ".producer='", $producer,
                "' AND +", $event, ".producer_ref GLOB '", $pattern, "'",
            )+
            ")"
        )
    };
}
pub(crate) use side_call_sql;

#[cfg(test)]
mod tests {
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
