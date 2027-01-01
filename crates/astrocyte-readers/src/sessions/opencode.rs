// Copied from tokscale v4.17.0,
// crates/tokscale-core/src/sessions/opencode.rs at
// dcf8d3656bbcecf05d112c6f35f9be328e4f66b7.
// tokscale is MIT licensed, Copyright (c) 2025 Junho Yeo.
// See ../../LICENSE-tokscale for the full upstream license text.
// ASTROCYTE DIVERGENCE: only the SQLite path is retained. OpenCode archives
// legacy storage/message JSON files on this host, and Astrocyte needs a durable
// database cursor rather than tokscale's process-local JSON/SQLite merge cache.

//! OpenCode SQLite session reader.

use crate::TokenBreakdown;

pub use super::opencode_schema::{
    OpenCodeReadError, OpenCodeScanCost, OpenCodeSessionTimes, OpenCodeSessionsCreated,
};

/// A model call read from OpenCode's `message` or `session_message` table.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenCodeMessage {
    /// Where the message was when it was read.
    pub rowid: i64,
    pub id: String,
    pub session_id: String,
    pub updated_at_ms: i64,
    pub occurred_at_ms: i64,
    /// Producer completion time, separate from the event's creation time.
    /// Missing or unusable completion values remain unknown.
    pub completed_at_ms: Option<i64>,
    pub project_root: Option<String>,
    /// The call is one that OpenCode 2 made itself to shorten a long chat, not a
    /// reply. OpenCode 1 stores such a call as an ordinary reply.
    pub compaction: bool,
    /// Provider and model are absent only for a compaction that names none.
    pub provider_id: Option<String>,
    pub model_id: Option<String>,
    /// Native transcript sessions named by parts of a completed OpenCode 2
    /// Claude Agent reply. These are foreign IDs, not trusted path components.
    pub claude_agent_sessions: Vec<String>,
    pub agent: Option<String>,
    /// `data.finish` verbatim, when it is a string. Kept for cache
    /// diagnostics only; it is not part of the ledger event.
    pub finish: Option<String>,
    /// Absent for a cut reply that can only be counted from payer records.
    pub tokens: Option<TokenBreakdown>,
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    use super::super::opencode_rows::{
        Layout, PageLimits, ReadRequest, Rows, StoreReader, TimeLimit,
    };
    use super::super::opencode_v2::SessionPolicy;
    use rusqlite::Connection;
    use tempfile::TempDir;

    fn read_all(path: &Path) -> Rows {
        StoreReader::open(path, Layout::V1)
            .unwrap()
            .read(
                path,
                &ReadRequest {
                    read_rowid: 0,
                    anchors: &[],
                    rewind_sleeping_since_ms: None,
                    open: &[],
                    look: None,
                    limits: PageLimits {
                        rows: 100,
                        bytes: usize::MAX,
                        time: TimeLimit {
                            after: Duration::MAX,
                            clock: &|| Duration::ZERO,
                        },
                    },
                    check_store: true,
                },
                1_700_000_000_003,
                &AtomicBool::new(false),
                &|_| SessionPolicy::default(),
            )
            .unwrap()
            .unwrap()
            .new
    }

    fn database() -> (TempDir, std::path::PathBuf, Connection) {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE message (
                     id TEXT PRIMARY KEY,
                     session_id TEXT NOT NULL,
                     time_created INTEGER NOT NULL,
                     time_updated INTEGER NOT NULL,
                     data TEXT NOT NULL
                 );
                 CREATE TABLE session (
                     id TEXT PRIMARY KEY,
                     directory TEXT NOT NULL,
                     tokens_output INTEGER NOT NULL
                 );",
            )
            .unwrap();
        (temp, path, connection)
    }

    // The reader ingests only messages whose tokens are final, so without
    // `finish` and `time.completed` this fixture would be an in-flight turn.
    fn payload(agent: &str, root: &str, output: u64, reasoning: u64) -> String {
        serde_json::json!({
            "role": "assistant",
            "agent": agent,
            "modelID": "claude-sonnet-4",
            "providerID": "anthropic",
            "path": {"root": root},
            "time": {"created": 1_700_000_000_001_i64, "completed": 1_700_000_000_002_i64},
            "finish": "stop",
            "tokens": {
                "input": 3,
                "output": output,
                "reasoning": reasoning,
                "cache": {"read": 5, "write": 7}
            }
        })
        .to_string()
    }

    fn insert_message(connection: &Connection, data: &str) {
        connection
            .execute(
                "INSERT INTO message (id,session_id,time_created,time_updated,data)
                 VALUES ('msg-1','session-1',10,20,?1)",
                [data],
            )
            .unwrap();
    }

    #[test]
    fn opencode_reasoning_is_emitted_as_given_instead_of_subtracted_from_output() {
        let (_temp, path, connection) = database();
        insert_message(&connection, &payload("build", "/payload/root", 4, 9));
        drop(connection);

        let page = read_all(&path);
        assert_eq!(page.messages.len(), 1);
        let tokens = page.messages[0].tokens.as_ref().unwrap();
        assert_eq!(tokens.output, Some(4));
        assert_eq!(tokens.reasoning, Some(9));
    }

    #[test]
    fn zero_width_space_agent_round_trips_byte_identical() {
        let (_temp, path, connection) = database();
        let agent = "\u{200b}Alfonso - CTO";
        insert_message(&connection, &payload(agent, "/payload/root", 4, 9));
        drop(connection);

        let page = read_all(&path);
        let stored = page.messages[0].agent.as_deref().unwrap();
        assert_eq!(stored.as_bytes(), agent.as_bytes());
    }

    #[test]
    fn project_root_comes_from_message_path_root_not_session_directory() {
        let (_temp, path, connection) = database();
        connection
            .execute(
                "INSERT INTO session (id,directory,tokens_output)
                 VALUES ('session-1','/wrong/session/directory',999999)",
                [],
            )
            .unwrap();
        insert_message(
            &connection,
            &payload("build", "/producer/declared/root", 4, 9),
        );
        drop(connection);

        let page = read_all(&path);
        assert_eq!(
            page.messages[0].project_root.as_deref(),
            Some("/producer/declared/root")
        );
    }

    #[test]
    fn session_token_rollups_are_never_read() {
        let (_temp, path, connection) = database();
        connection
            .execute(
                "INSERT INTO session (id,directory,tokens_output)
                 VALUES ('session-1','/wrong/session/directory',999999)",
                [],
            )
            .unwrap();
        insert_message(&connection, &payload("build", "/payload/root", 7, 11));
        drop(connection);

        let page = read_all(&path);
        assert_eq!(page.messages[0].tokens.as_ref().unwrap().output, Some(7));
    }

    #[test]
    fn readonly_uri_observes_committed_wal_rows() {
        let (_temp, path, connection) = database();
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        insert_message(&connection, &payload("build", "/payload/root", 7, 11));

        let page = read_all(&path);
        assert_eq!(page.messages.len(), 1);
    }
}
