//! Calls that OpenCode 2 makes itself to shorten a long chat.
//!
//! When a chat gets long, OpenCode asks a model for a summary. The call belongs
//! to the chat and is paid like a reply, but it is not a step of the chat: its
//! prompt is built differently, so between two replies it would look like a chat
//! that lost its cache. The producer reference is what tells the two apart.

/// What the message id of a compaction follows in its producer reference.
const PREFIX: &str = "compaction:";

/// The work class these calls are recorded under.
pub const WORK_CLASS: &str = "compaction";

/// The producer reference of the compaction stored as message `message_id`.
pub fn reference(message_id: &str) -> String {
    format!("{PREFIX}{message_id}")
}

/// Whether the event a producer recorded under `producer_ref` is a compaction.
pub(crate) fn is_compaction(producer: &str, producer_ref: &str) -> bool {
    producer == "opencode" && producer_ref.starts_with(PREFIX)
}

/// [`is_compaction`] as an SQL condition on the `usage_event` row `$event`.
///
/// The producer test comes first, so events of other producers cost one
/// comparison. Each `+` keeps SQLite from choosing a producer index for it.
macro_rules! compaction_sql {
    ($event:literal) => {
        concat!(
            "(+",
            $event,
            ".producer='opencode' AND +",
            $event,
            ".producer_ref GLOB 'compaction:*')"
        )
    };
}
pub(crate) use compaction_sql;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sql_condition_agrees_with_the_reference() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        for (producer, producer_ref, compaction) in [
            ("opencode", reference("msg_1").as_str(), true),
            ("opencode", "msg_1", false),
            ("opencode", "msg_compaction:1", false),
            ("pi", "compaction:msg_1", false),
        ] {
            let sql = concat!(
                "SELECT ",
                compaction_sql!("e"),
                " FROM (SELECT ?1 AS producer,?2 AS producer_ref) e"
            );
            let found: bool = conn
                .query_row(sql, [producer, producer_ref], |row| row.get(0))
                .unwrap();
            assert_eq!(found, compaction, "{producer} {producer_ref}");
            assert_eq!(is_compaction(producer, producer_ref), compaction);
        }
    }
}
