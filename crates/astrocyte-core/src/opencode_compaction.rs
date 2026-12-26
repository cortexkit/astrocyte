//! Calls that OpenCode 2 makes itself to shorten a long chat.
//!
//! When a chat gets long, OpenCode asks a model for a summary. The call belongs
//! to the chat and is paid like a reply, but it is not a step of the chat: its
//! prompt is built differently, so between two replies it would look like a chat
//! that lost its cache. The producer reference is what tells the two apart (see
//! `side_calls.rs`).

/// What the message id of a compaction follows in its producer reference.
const PREFIX: &str = "compaction:";

/// The work class these calls are recorded under.
pub const WORK_CLASS: &str = "compaction";

/// The producer reference of the compaction stored as message `message_id`.
pub fn reference(message_id: &str) -> String {
    format!("{PREFIX}{message_id}")
}
