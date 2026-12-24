// Copied from tokscale v4.17.0,
// crates/tokscale-core/src/sessions/opencode.rs at
// dcf8d3656bbcecf05d112c6f35f9be328e4f66b7.
// tokscale is MIT licensed, Copyright (c) 2025 Junho Yeo.
// See ../../LICENSE-tokscale for the full upstream license text.
// ASTROCYTE DIVERGENCE: only the SQLite path is retained. OpenCode archives
// legacy storage/message JSON files on this host, and Astrocyte needs a durable
// database cursor rather than tokscale's process-local JSON/SQLite merge cache.

//! OpenCode SQLite session reader.

use std::path::Path;
use std::sync::atomic::AtomicBool;

use crate::TokenBreakdown;

pub use super::opencode_row_list::{read_opencode_page_with_list, OpenCodeRowList};
pub use super::opencode_schema::{
    OpenCodeCursor, OpenCodeOpenRow, OpenCodePage, OpenCodeReadError, OpenCodeScanCost,
    OpenCodeSessionTimes, OpenCodeTailPage, OpenCodeTailReader, OpenCodeTailRequest,
};

/// A usage-bearing message read from OpenCode's `message` or `session_message`
/// table.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenCodeMessage {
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
    pub agent: Option<String>,
    /// `data.finish` verbatim, when it is a string. Kept for cache
    /// diagnostics only; it is not part of the ledger event.
    pub finish: Option<String>,
    pub tokens: TokenBreakdown,
}

/// Population totals used to reconcile the SQL predicate, reader, and ledger.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenCodeTotals {
    pub records: u64,
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub reasoning: u64,
}

impl OpenCodeTotals {
    pub(crate) fn add_tokens(&mut self, tokens: &TokenBreakdown) {
        self.records = self.records.saturating_add(1);
        self.input = self.input.saturating_add(tokens.input.unwrap_or(0));
        self.output = self.output.saturating_add(tokens.output.unwrap_or(0));
        self.cache_read = self
            .cache_read
            .saturating_add(tokens.cache_read.unwrap_or(0));
        self.cache_write = self
            .cache_write
            .saturating_add(tokens.cache_write.unwrap_or(0));
        self.reasoning = self.reasoning.saturating_add(tokens.reasoning.unwrap_or(0));
    }

    pub fn add_assign_saturating(&mut self, other: &Self) {
        self.records = self.records.saturating_add(other.records);
        self.input = self.input.saturating_add(other.input);
        self.output = self.output.saturating_add(other.output);
        self.cache_read = self.cache_read.saturating_add(other.cache_read);
        self.cache_write = self.cache_write.saturating_add(other.cache_write);
        self.reasoning = self.reasoning.saturating_add(other.reasoning);
    }
}

/// Read one resumable page. The URI is opened with `mode=ro`; it deliberately
/// does not use SQLite's `immutable=1`, because a running OpenCode keeps recent
/// commits in the WAL.
///
/// Setting `stop` aborts the read, including a statement already running, and
/// returns `OpenCodeReadError::Stopped`.
pub fn read_opencode_page(
    db_path: &Path,
    since: Option<&OpenCodeCursor>,
    limit: usize,
    stop: &AtomicBool,
) -> Result<OpenCodePage, OpenCodeReadError> {
    read_opencode_page_with_identity_check(db_path, since, false, limit, stop)
}

/// If only the device changed, verify that the saved cursor's message still
/// exists in the same read transaction that uses the cursor.
pub fn read_opencode_page_with_identity_check(
    db_path: &Path,
    since: Option<&OpenCodeCursor>,
    check_remount: bool,
    limit: usize,
    stop: &AtomicBool,
) -> Result<OpenCodePage, OpenCodeReadError> {
    super::opencode_schema::read_page(db_path, since, check_remount, limit, stop)
}

/// Read the newest rows and re-read known open rows by rowid, at a cost that
/// does not grow with the size of the `message` table. Opened like
/// `read_opencode_page`, and `stop` aborts it the same way.
pub fn read_opencode_tail(
    db_path: &Path,
    request: &OpenCodeTailRequest<'_>,
    stop: &AtomicBool,
) -> Result<OpenCodeTailPage, OpenCodeReadError> {
    super::opencode_schema::read_tail(db_path, request, stop)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;
    use tempfile::TempDir;

    static NEVER_STOP: AtomicBool = AtomicBool::new(false);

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

        let page = read_opencode_page(&path, None, 100, &NEVER_STOP).unwrap();
        assert_eq!(page.messages.len(), 1);
        assert_eq!(page.messages[0].tokens.output, Some(4));
        assert_eq!(page.messages[0].tokens.reasoning, Some(9));
    }

    #[test]
    fn zero_width_space_agent_round_trips_byte_identical() {
        let (_temp, path, connection) = database();
        let agent = "\u{200b}Alfonso - CTO";
        insert_message(&connection, &payload(agent, "/payload/root", 4, 9));
        drop(connection);

        let page = read_opencode_page(&path, None, 100, &NEVER_STOP).unwrap();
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

        let page = read_opencode_page(&path, None, 100, &NEVER_STOP).unwrap();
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

        let page = read_opencode_page(&path, None, 100, &NEVER_STOP).unwrap();
        assert_eq!(page.raw.output, 7);
        assert_eq!(page.emitted.output, 7);
        assert_eq!(page.messages[0].tokens.output, Some(7));
    }

    #[test]
    fn readonly_uri_observes_committed_wal_rows() {
        let (_temp, path, connection) = database();
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        insert_message(&connection, &payload("build", "/payload/root", 7, 11));

        let page = read_opencode_page(&path, None, 100, &NEVER_STOP).unwrap();
        assert_eq!(page.messages.len(), 1);
    }

    #[test]
    fn v2_remount_restarts_a_paginated_sweep_only_if_it_used_the_rejected_cursor() {
        use crate::sessions::opencode_v2::{
            read_page_with_lineage, FullPageRequest, FullProgress, SessionPolicy, SweepLineage,
        };

        let (_temp, path, connection) = database();
        connection
            .execute_batch(
                "CREATE TABLE session_v2(id TEXT PRIMARY KEY);
                 CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                     type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                     time_updated INTEGER NOT NULL, data TEXT NOT NULL);",
            )
            .unwrap();
        for (rowid, id, updated) in [
            (1, "older-first", 10),
            (2, "older-second", 20),
            (3, "saved-floor", 30),
            (4, "newer-first", 40),
            (5, "newer-second", 50),
        ] {
            let data = serde_json::json!({
                "time": {"created": updated, "completed": updated},
                "model": {"providerID": "anthropic", "id": "claude-sonnet-4"},
                "tokens": {"output": 1},
            });
            connection
                .execute(
                    "INSERT INTO session_message(rowid,id,session_id,type,seq,time_created,time_updated,data)
                     VALUES (?1,?2,'session','assistant',?1,?3,?3,?4)",
                    rusqlite::params![rowid, id, updated, data.to_string()],
                )
                .unwrap();
        }

        let cursor = OpenCodeCursor {
            lineage: "older-first".into(),
            ordinal: 30,
        };
        // Simulate a delayed cursor commit by sending the same on-disk position
        // on every page. Only the continuation and the read time change.
        let read = |progress: Option<&FullProgress>, now| {
            read_page_with_lineage(
                &path,
                &FullPageRequest {
                    cursor: Some(&cursor),
                    open_row_floor: Some(3),
                    open_row_floor_id: Some("saved-floor"),
                    cold_start: true,
                    maintenance_through_rowid: None,
                    progress,
                    limit: 1,
                    time_limit: None,
                },
                SweepLineage {
                    check_remount: true,
                    ..SweepLineage::default()
                },
                now,
                &NEVER_STOP,
                &|_| SessionPolicy::default(),
            )
            .unwrap()
            .unwrap()
        };
        let first = read(None, 100);
        assert_eq!(first.consumed, cursor.ordinal);
        assert_eq!(first.messages[0].id, "saved-floor");
        assert!(!first.rowids_invalidated);
        let progress = first
            .continuation
            .expect("saved position starts a paginated sweep");

        // Lose the floor anchor without changing the front message. A lineage
        // change would discard the continuation even if the floor were ignored.
        assert_eq!(
            connection
                .execute("DELETE FROM session_message WHERE id='saved-floor'", [])
                .unwrap(),
            1
        );
        let restarted = read(Some(&progress), 200);
        assert_eq!(restarted.lineage, cursor.lineage);
        assert_eq!(restarted.messages[0].id, "older-first");
        assert!(restarted.rowids_invalidated);
        assert!(restarted.continuation.is_some());

        let mut replayed = restarted
            .messages
            .into_iter()
            .map(|m| m.id)
            .collect::<Vec<_>>();
        let mut progress = restarted.continuation;
        let mut swept_from = None;
        for now in 201..=208 {
            let Some(previous) = progress.as_ref() else {
                break;
            };
            let page = read(Some(previous), now);
            assert!(
                !page.rowids_invalidated,
                "replayed rowids are already fresh"
            );
            replayed.extend(page.messages.into_iter().map(|m| m.id));
            swept_from = page.swept_from_ms;
            progress = page.continuation;
        }
        assert!(
            progress.is_none(),
            "replay must finish even while the old cursor is still supplied"
        );
        assert_eq!(swept_from, Some(200));
        assert_eq!(
            replayed,
            ["older-first", "older-second", "newer-first", "newer-second"]
        );
    }

    #[test]
    fn v2_full_sweep_reads_a_call_finished_before_the_first_current_page() {
        use crate::sessions::opencode_v2::{
            read_page_continuing, FullPageRequest, FullProgress, SessionPolicy,
        };

        const LIMIT: usize = 2_000;
        let (_temp, path, connection) = database();
        connection
            .execute_batch(
                "CREATE TABLE session_v2(id TEXT PRIMARY KEY);
                 CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                     type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                     time_updated INTEGER NOT NULL, data TEXT NOT NULL);",
            )
            .unwrap();
        connection
            .execute(
                "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
                 INSERT INTO session_message
                 SELECT 'old-'||x,'session','assistant',x,5,5,'{}' FROM n
                 UNION ALL SELECT 'r','session','assistant',?1+1,60,60,?2
                 UNION ALL SELECT 'current-'||x,'session','user',?1+1+x,100,100,'{}' FROM n
                 UNION ALL SELECT 'last','session','user',2*?1+2,200,200,'{}'",
                rusqlite::params![
                    i64::try_from(LIMIT).unwrap(),
                    r#"{"time":{"created":60},"model":{"providerID":"anthropic","id":"claude-sonnet-4"},"tokens":{"output":1}}"#,
                ],
            )
            .unwrap();

        let mut cursor = OpenCodeCursor {
            lineage: "old-1".into(),
            ordinal: 10,
        };
        let read = |cursor: &OpenCodeCursor, floor, progress: Option<&FullProgress>| {
            read_page_continuing(
                &path,
                &FullPageRequest {
                    cursor: Some(cursor),
                    open_row_floor: floor,
                    open_row_floor_id: None,
                    cold_start: true,
                    maintenance_through_rowid: None,
                    progress,
                    limit: LIMIT,
                    time_limit: None,
                },
                300,
                &NEVER_STOP,
                &|_| SessionPolicy::default(),
            )
            .unwrap()
            .unwrap()
        };
        let first = read(&cursor, Some(1), None);
        assert_eq!(first.open_rows.len(), LIMIT);
        assert!(first.messages.is_empty());
        assert_eq!(first.consumed, cursor.ordinal);
        let mut progress = first.continuation;
        assert!(progress.is_some());
        assert_eq!(
            connection
                .execute(
                    "UPDATE session_message SET time_updated=70,
                     data=json_set(data,'$.time.completed',70,'$.tokens.output',13) WHERE id='r'",
                    [],
                )
                .unwrap(),
            1
        );

        let mut floor = first.open_row_floor;
        let mut finished = Vec::new();
        let mut crossed_unread_at = None;
        let mut completed_sweeps = 0;
        for _ in 0..8 {
            let page = read(&cursor, floor, progress.as_ref());
            assert!(page.set_aside.is_empty());
            finished.extend(
                page.messages
                    .iter()
                    .filter(|message| message.id == "r")
                    .map(|message| (message.completed_at_ms, message.tokens.output)),
            );
            cursor.ordinal = page.consumed;
            if completed_sweeps == 0 && finished.is_empty() && cursor.ordinal > 70 {
                crossed_unread_at.get_or_insert(cursor.ordinal);
            }
            floor = page.open_row_floor;
            progress = page.continuation;
            if progress.is_none() {
                // The follow-up sweep reads the completed row from the open-row
                // floor again. Only the ledger, not the reader, deduplicates it.
                assert_eq!(finished, [(Some(70), Some(13))]);
                finished.clear();
                completed_sweeps += 1;
                if completed_sweeps == 2 {
                    break;
                }
            }
        }
        assert_eq!(completed_sweeps, 2, "include one fresh follow-up sweep");
        assert_eq!(
            crossed_unread_at, None,
            "cursor advanced before the first read"
        );
        assert_eq!(cursor.ordinal, 200);
    }

    #[test]
    fn v2_full_sweep_reads_a_call_that_moves_again_during_paginated_catch_up() {
        use crate::sessions::opencode_v2::{
            read_page_continuing, FullPageRequest, FullProgress, SessionPolicy,
        };

        let (_temp, path, connection) = database();
        connection
            .execute_batch(
                "CREATE TABLE session_v2(id TEXT PRIMARY KEY);
                 CREATE TABLE session_message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                     type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                     time_updated INTEGER NOT NULL, data TEXT NOT NULL);",
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO session_message VALUES
                 ('r','session','assistant',1,60,60,?1),
                 ('first','session','user',2,40,40,'{}'),
                 ('last','session','user',3,200,200,'{}')",
                [r#"{"time":{"created":60},"model":{"providerID":"anthropic","id":"claude-sonnet-4"},"tokens":{"output":1}}"#],
            )
            .unwrap();

        let mut cursor = OpenCodeCursor {
            lineage: "r".into(),
            ordinal: 10,
        };
        let read = |cursor: &OpenCodeCursor, floor, progress: Option<&FullProgress>| {
            read_page_continuing(
                &path,
                &FullPageRequest {
                    cursor: Some(cursor),
                    open_row_floor: floor,
                    open_row_floor_id: None,
                    cold_start: true,
                    maintenance_through_rowid: None,
                    progress,
                    limit: 1,
                    time_limit: None,
                },
                300,
                &NEVER_STOP,
                &|_| SessionPolicy::default(),
            )
            .unwrap()
            .unwrap()
        };
        let first = read(&cursor, Some(1), None);
        assert!(first.messages.is_empty());
        assert_eq!(first.high_water, 200);
        connection
            .execute_batch(
                "UPDATE session_message SET time_updated=70 WHERE id='r';
                 INSERT INTO session_message
                 SELECT 'witness',session_id,'assistant',4,65,65,
                        json_set(data,'$.time.completed',65) FROM session_message WHERE id='r';",
            )
            .unwrap();

        let mut page = first;
        for _ in 0..3 {
            cursor.ordinal = page.consumed;
            page = read(&cursor, page.open_row_floor, page.continuation.as_ref());
            assert!(page.set_aside.is_empty());
            assert!(page.messages.iter().all(|message| message.id != "r"));
        }
        assert_eq!(page.messages.len(), 1);
        assert_eq!(page.messages[0].id, "witness");
        assert!(page.continuation.is_some());
        connection
            .execute(
                "UPDATE session_message SET time_updated=80,
                 data=json_set(data,'$.time.completed',80,'$.tokens.output',13) WHERE id='r'",
                [],
            )
            .unwrap();

        let mut finished = Vec::new();
        let mut completed_sweeps = 0;
        for _ in 0..12 {
            cursor.ordinal = page.consumed;
            page = read(&cursor, page.open_row_floor, page.continuation.as_ref());
            assert!(page.set_aside.is_empty());
            finished.extend(
                page.messages
                    .iter()
                    .filter(|message| message.id == "r")
                    .map(|message| (message.completed_at_ms, message.tokens.output)),
            );
            if finished.is_empty() {
                assert!(page.consumed <= 70, "cursor passed the unread catch-up key");
                assert!(page.consumed < page.high_water);
            }
            if page.continuation.is_none() {
                completed_sweeps += 1;
                if completed_sweeps == 2 {
                    break;
                }
            }
        }
        assert_eq!(completed_sweeps, 2);
        assert_eq!((finished, page.consumed), (vec![(Some(80), Some(13))], 200));
    }
}
