//! Calls that were made inside a Claude Code response.
//!
//! While it answers one request, Anthropic can ask a second model for advice or
//! have the conversation summarised. Both are billed beside the response's own
//! counts. They are recorded as calls of their own, with the response's time and
//! session, but they are no steps of the chat: each reads a prompt of its own, so
//! between two steps it would look like a lost cache. The producer reference is
//! what tells them apart; the list in `side_calls.rs` tests for it.

/// The producer of every Claude Code call read from a transcript, also of the
/// chats that Thalamus hosts.
pub const PRODUCER: &str = "claude-code";

/// The producer reference of the response that a call was made in:
/// `<response>` of `<response>:advisor:<n>` or `<response>:compaction:<n>`. `None`
/// for a response itself and for other producers' calls.
pub fn response_of<'a>(producer: &str, producer_ref: &'a str) -> Option<&'a str> {
    if producer != PRODUCER {
        return None;
    }
    let (call, ordinal) = producer_ref.rsplit_once(':')?;
    if ordinal.is_empty() || !ordinal.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let (response, kind) = call.rsplit_once(':')?;
    (!response.is_empty() && matches!(kind, "advisor" | "compaction")).then_some(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::side_calls::side_call_sql;

    /// The Rust and the SQL form of the rule must agree on every reference that
    /// the reader writes, or a call would be paid like a part and shown as a step.
    #[test]
    fn a_call_inside_a_response_is_told_from_the_response() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        for (producer, producer_ref, response) in [
            (PRODUCER, "req_1:advisor:1", Some("req_1")),
            (PRODUCER, "msg_1:compaction:12", Some("msg_1")),
            // A gateway chooses the id, so it can hold colons itself.
            (PRODUCER, "gateway:7:advisor:2", Some("gateway:7")),
            (PRODUCER, "req_1", None),
            (PRODUCER, "gateway:7", None),
            (PRODUCER, "compaction:1", None),
            ("pi", "req_1:advisor:1", None),
        ] {
            assert_eq!(response_of(producer, producer_ref), response);
            let sql = concat!(
                "SELECT ",
                side_call_sql!("e"),
                " FROM (SELECT ?1 AS producer,?2 AS producer_ref) e"
            );
            let no_step: bool = conn
                .query_row(sql, [producer, producer_ref], |row| row.get(0))
                .unwrap();
            assert_eq!(no_step, response.is_some(), "{producer} {producer_ref}");
        }
    }
}
