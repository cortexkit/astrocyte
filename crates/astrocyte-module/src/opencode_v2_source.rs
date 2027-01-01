//! The user's own OpenCode 2 store, and the chats of a shared one that are read by
//! themselves once they have ended. How a store is read is in
//! `refresher/opencode_follow.rs`.
//!
//! Rows that OpenCode 1's table still holds remain that reader's responsibility,
//! including migrated copies.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use astrocyte_readers::sessions::opencode::OpenCodeReadError;
use astrocyte_readers::sessions::opencode_rows::Layout;
use astrocyte_readers::sessions::opencode_v2::{
    read_ended_sessions, EndedSessionsRequest, SessionPosition,
};

use super::harness_drain::{DrainMode, HarnessSource};
use super::opencode_follow::{page_limits, Follower, Outcome, ReadOptions, StoreHome};
use super::SourceDrainError;
use crate::state::SharedState;

/// Its own position and health, but the existing `opencode` config key and ledger
/// producer govern both generations.
pub(crate) const SOURCE_KEY: &str = "opencode-v2";

pub(crate) struct OpenCodeV2Source {
    pub(super) follower: Follower,
}

pub(crate) fn registered() -> OpenCodeV2Source {
    #[cfg(any(test, feature = "test-support"))]
    let root = Ok(std::env::temp_dir().join(format!(
        "astrocyte-test-without-opencode-v2-{}/opencode.db",
        std::process::id()
    )));
    #[cfg(not(any(test, feature = "test-support")))]
    let root =
        crate::harness_paths::opencode(&cortexkit_paths::SystemEnv).map_err(|e| e.to_string());
    OpenCodeV2Source::new(root)
}

impl OpenCodeV2Source {
    fn new(root: Result<PathBuf, String>) -> Self {
        Self {
            follower: Follower::new(Layout::V2, root, StoreHome::Runtime(SOURCE_KEY)),
        }
    }

    #[cfg(test)]
    pub(crate) fn at(path: impl Into<PathBuf>) -> Self {
        Self::new(Ok(path.into()))
    }

    pub(crate) fn drain(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<Outcome, SourceDrainError> {
        self.drain_in_lane(state, now, stop, DrainMode::Full)
    }

    pub(super) fn drain_in_lane(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        mode: DrainMode,
    ) -> Result<Outcome, SourceDrainError> {
        self.follower
            .drain(state, now, stop, mode, &ReadOptions::default())
    }
}

impl HarnessSource for OpenCodeV2Source {
    fn source_key(&self) -> &'static str {
        SOURCE_KEY
    }

    fn has_unread_history(&self) -> bool {
        self.follower.reads_on()
    }

    fn drain_fast(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<(), SourceDrainError> {
        self.follower.drain_fast(state, now, stop)
    }

    fn drain_for_health(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        let outcome = self.drain(state, now, stop)?;
        outcome.log("OpenCode 2 drain");
        Ok(outcome.health_reason())
    }

    fn save_position(&self, state: &SharedState) -> Result<(), String> {
        self.follower.save_position(state)
    }
}

/// Chats of a shared store that have ended and are still to be read, each from its
/// first row to its last. In the rows of such a chat nothing changes any more.
#[derive(Debug, Default)]
pub(crate) struct EndedChats {
    sessions: Vec<String>,
    /// Where the last page ended in the first of them.
    position: Option<SessionPosition>,
}

impl EndedChats {
    pub(crate) fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }

    pub(crate) fn extend(&mut self, sessions: impl IntoIterator<Item = String>) {
        self.sessions.extend(sessions);
    }

    /// Forget the chats that `ended` no longer lists.
    pub(crate) fn retain(&mut self, ended: &HashSet<String>) {
        if self
            .sessions
            .first()
            .is_some_and(|first| !ended.contains(first))
        {
            self.position = None;
        }
        self.sessions.retain(|session| ended.contains(session));
    }

    /// Read their next page, and take the ones read to the end off the list. Also
    /// returns how many rows the page read, whatever they hold.
    pub(crate) fn read(
        &mut self,
        store: &Follower,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        options: &ReadOptions<'_>,
    ) -> Result<(Outcome, usize), SourceDrainError> {
        let path = store.database()?;
        let page = read_ended_sessions(
            path,
            &EndedSessionsRequest {
                sessions: &self.sessions,
                position: self.position.as_ref(),
                limits: page_limits(),
            },
            now,
            stop,
            &|session| store.session_policy(options, session),
        )
        .map_err(|error| match error {
            OpenCodeReadError::Stopped => SourceDrainError::Stopped,
            OpenCodeReadError::Failed(reason) => SourceDrainError::Failed(reason),
        })?;
        let outcome = store.record_ended(state, path, &page, now, stop, options)?;
        self.sessions.drain(..page.finished);
        self.position = page.position;
        Ok((outcome, page.read))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::super::opencode_follow::test_seam;
    use super::*;
    use crate::state::test_state;
    use astrocyte_readers::read_io;
    use astrocyte_readers::sessions::opencode_rows::QUIET_WINDOW;
    use rusqlite::{params, Connection};
    use serde_json::{json, Value};
    use tempfile::TempDir;

    static STOP: AtomicBool = AtomicBool::new(false);

    fn database() -> (TempDir, PathBuf, Connection) {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE session_v2(id TEXT PRIMARY KEY,directory TEXT,path TEXT);
            INSERT INTO session_v2 VALUES ('session','/work/subdir','/work');
            CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                type TEXT NOT NULL,seq INTEGER NOT NULL,time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL,data TEXT NOT NULL);
            CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                time_created INTEGER NOT NULL,time_updated INTEGER NOT NULL,data TEXT NOT NULL);",
        )
        .unwrap();
        (temp, path, conn)
    }

    fn payload(created: i64, completed: bool) -> Value {
        let mut value = json!({
            "id":"ignored-embedded-id", "type":"assistant", "agent":"\u{200b}build",
            "model":{"providerID":"anthropic","id":"claude-sonnet-4","variant":"default"},
            "time":{"created":created}, "finish":"stop",
            "tokens":{"input":3,"output":13,"reasoning":17,"cache":{"read":5,"write":7}}
        });
        if completed {
            value["time"]["completed"] = json!(created + 1);
        }
        value
    }

    fn insert(conn: &Connection, id: &str, updated: i64, data: &Value) {
        conn.execute(
            "INSERT INTO session_message VALUES (?1,'session','assistant',
            (SELECT COALESCE(MAX(seq),0)+1 FROM session_message),?2,?2,?3)",
            params![id, updated, data.to_string()],
        )
        .unwrap();
    }

    const CLAUDE_SESSION: &str = "87b2c4fa-1459-4d3e-80ec-683ad60bc0ab";

    fn claude_agent_payload(created: i64, session: &str) -> Value {
        let mut row = payload(created, true);
        row["model"] = json!({"providerID":"claude-agent","id":"opus"});
        row["content"] = json!([
            {"type":"reasoning","text":"Thinking"},
            {"type":"tool","native":{"sessionID":session,"messageID":"7855a50f-62d3-40ec-80d4-8a25ea112de4"}}
        ]);
        row
    }

    fn claude_agent_fixture() -> (TempDir, PathBuf, Connection, PathBuf) {
        let (temp, path, conn) = database();
        let env = crate::harness_paths::TestEnv::default().set("CLAUDE_CONFIG_DIR", temp.path());
        let projects = crate::harness_paths::claude_code(&env).unwrap();
        std::fs::create_dir_all(projects.join("project")).unwrap();
        (temp, path, conn, projects)
    }

    fn claude_transcript_path(projects: &std::path::Path) -> PathBuf {
        projects
            .join("project")
            .join(format!("{CLAUDE_SESSION}.jsonl"))
    }

    #[test]
    fn claude_agent_one_shared_request_counts_under_the_transcript_model() {
        let (_temp, path, conn, projects) = claude_agent_fixture();
        std::fs::write(
            claude_transcript_path(&projects),
            format!(
                r#"{{"type":"assistant","timestamp":"2026-09-01T00:00:01.000Z","requestId":"req_shared","sessionId":"{CLAUDE_SESSION}","cwd":"/work","message":{{"id":"msg_shared","model":"claude-opus-5","stop_reason":"end_turn","usage":{{"input_tokens":3,"output_tokens":13}}}}}}"#
            ) + "\n",
        )
        .unwrap();
        let now = crate::state::now_ms();
        insert(
            &conn,
            "shared",
            now,
            &claude_agent_payload(now, CLAUDE_SESSION),
        );
        let state = test_state();
        let mut opencode = OpenCodeV2Source::at(path);
        opencode.follower.claude_projects = Some(projects.clone());
        let claude = super::super::claude_code_source::ClaudeCodeSource::at(projects);
        opencode.drain(&state, now, &STOP).unwrap();
        claude.drain(&state, now, &STOP).unwrap();

        assert_eq!(
            count(&state, "usage_event"),
            1,
            "both copies reached the ledger"
        );
        let call: (String, String) = state
            .with_conn(|conn| {
                conn.query_row("SELECT producer, model FROM usage_event", [], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(call, ("claude-code".into(), "claude-opus-5".into()));
    }

    #[test]
    fn claude_agent_mixed_chat_keeps_other_steps_in_the_feed_and_cache() {
        let (_temp, path, conn, projects) = claude_agent_fixture();
        std::fs::write(claude_transcript_path(&projects), "").unwrap();
        let now = crate::state::now_ms();
        let duplicate = claude_agent_payload(now, CLAUDE_SESSION);
        let mut other = duplicate.clone();
        other["model"] = payload(now, true)["model"].clone();
        let missing = claude_agent_payload(now, "963aed22-1386-445e-bcfa-a41b844e5778");
        for (id, row) in [
            ("duplicate-a", &duplicate),
            ("other-provider", &other),
            ("duplicate-b", &duplicate),
            ("missing-transcript", &missing),
        ] {
            insert(&conn, id, now, row);
        }
        let state = test_state();
        let mut source = OpenCodeV2Source::at(path);
        source.follower.claude_projects = Some(projects);
        read_io::reset_counts();
        let outcome = source.drain(&state, now, &STOP).unwrap();
        assert_eq!(outcome.recorded, 2);
        assert!(outcome.health_reason().is_none());
        assert_eq!(
            read_io::counts().directory_reads,
            2,
            "list each folder once"
        );
        assert_eq!(
            read_io::counts().file_opens,
            2,
            "open the store and transcript once each"
        );
        assert_eq!(runtime(&state).1, 4);
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(count(&state, "set_aside_record"), 0);

        for (op, key) in [
            (crate::ops::OP_STEPS_READ, "rows"),
            (crate::ops::OP_CACHE_STEPS, "steps"),
        ] {
            let rows = crate::ops::dispatch(
                &state,
                op,
                json!({"harness":"opencode","session":"session","origin":"unmanaged"}),
            )
            .unwrap();
            let mut steps: Vec<&str> = rows[key]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["step_ref"].as_str().unwrap())
                .collect();
            steps.sort_unstable();
            assert_eq!(steps, ["missing-transcript", "other-provider"], "{op}");
        }
    }

    #[test]
    fn claude_agent_missing_or_unsafe_native_ids_do_not_probe_projects() {
        let (_temp, path, conn, projects) = claude_agent_fixture();
        std::fs::write(projects.join("x.jsonl"), "").unwrap();
        std::fs::write(claude_transcript_path(&projects), "").unwrap();
        let no_native = |now| {
            let mut row = claude_agent_payload(now, CLAUDE_SESSION);
            row["content"] = json!([{"type":"text","text":"without native metadata"}]);
            row
        };
        let now = crate::state::now_ms();
        let mut interrupted = claude_agent_payload(now - QUIET_WINDOW - 1, CLAUDE_SESSION);
        interrupted["time"]
            .as_object_mut()
            .unwrap()
            .remove("completed");
        for (id, at, row) in [
            ("no-native", now, no_native(now)),
            ("traversal", now, claude_agent_payload(now, "../x")),
            ("interrupted", now - QUIET_WINDOW - 1, interrupted),
        ] {
            insert(&conn, id, at, &row);
        }
        let state = test_state();
        let mut source = OpenCodeV2Source::at(path);
        source.follower.claude_projects = Some(projects);
        read_io::reset_counts();
        assert_eq!(source.drain(&state, now, &STOP).unwrap().recorded, 3);
        assert_eq!(count(&state, "usage_event"), 3);
        assert_eq!(read_io::counts().directory_reads, 0);
    }

    #[test]
    fn claude_agent_an_unlistable_projects_root_does_not_hold_back_opencode() {
        let (_temp, path, conn, projects) = claude_agent_fixture();
        let not_a_directory = projects.join("not-a-directory");
        std::fs::write(&not_a_directory, "").unwrap();
        let now = crate::state::now_ms();
        insert(
            &conn,
            "fallback",
            now,
            &claude_agent_payload(now, CLAUDE_SESSION),
        );
        let state = test_state();
        let mut source = OpenCodeV2Source::at(path);
        source.follower.claude_projects = Some(not_a_directory);
        let outcome = source.drain(&state, now, &STOP).unwrap();
        assert_eq!(outcome.recorded, 1);
        assert!(outcome.health_reason().is_none());
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(runtime(&state).1, 1);
    }

    #[test]
    fn claude_agent_declared_store_respects_live_claude_code_settings() {
        let (_temp, path, conn, projects) = claude_agent_fixture();
        std::fs::write(claude_transcript_path(&projects), "").unwrap();
        let now = crate::state::now_ms();
        let row = claude_agent_payload(now, CLAUDE_SESSION);
        let state = test_state();
        let original = state.desired_config();
        let mut source = declared(&path);
        source.claude_projects = Some(projects);
        let drain = || {
            source
                .drain(&state, now, &STOP, DrainMode::Full, &ReadOptions::default())
                .unwrap()
        };

        for (generation, id) in [(1, "excluded"), (2, "disabled"), (3, "enabled")] {
            let mut config = original.clone();
            match id {
                "excluded" => config.harness_ingest.exclude.push("claude-code".into()),
                "disabled" => config.harness_ingest.enabled = false,
                _ => {}
            }
            state.publish_desired(config, generation);
            insert(&conn, id, now, &row);
            read_io::reset_counts();
            let outcome = drain();
            assert!(outcome.health_reason().is_none());
            let enabled = id == "enabled";
            assert_eq!(outcome.recorded, usize::from(!enabled), "{id}");
            assert_eq!(read_io::counts().directory_reads, 2 * usize::from(enabled));
        }
        assert_eq!(count(&state, "usage_event"), 2);

        let before = snapshot(&state);
        forget_position(&state);
        let mut restarted = declared(&path);
        restarted.claude_projects = source.claude_projects.clone();
        let outcome = restarted
            .drain(&state, now, &STOP, DrainMode::Full, &ReadOptions::default())
            .unwrap();
        assert_eq!(outcome.recorded, 0);
        assert!(outcome.health_reason().is_none());
        assert_eq!(snapshot(&state), before);
        assert_eq!(count(&state, "set_aside_record"), 0);
    }

    #[test]
    fn claude_agent_skipped_page_advances_the_position_across_restart() {
        let (_temp, path, conn, projects) = claude_agent_fixture();
        std::fs::write(claude_transcript_path(&projects), "").unwrap();
        let now = crate::state::now_ms();
        insert(
            &conn,
            "skipped",
            now,
            &claude_agent_payload(now, CLAUDE_SESSION),
        );
        insert(&conn, "after", now + 1, &payload(now + 1, true));
        test_seam::set_page_limits(Some((1, i64::MAX)));
        let state = test_state();
        let mut source = OpenCodeV2Source::at(&path);
        source.follower.claude_projects = Some(projects.clone());
        let first = source.drain(&state, now + 2, &STOP).unwrap();
        assert_eq!(first.recorded, 0);
        assert!(first.health_reason().is_none());
        assert_eq!(runtime(&state).1, 1);
        assert!(source.follower.probe().unwrap().unread);
        drop(source);

        let mut restarted = OpenCodeV2Source::at(path);
        restarted.follower.claude_projects = Some(projects);
        let second = restarted.drain(&state, now + 3, &STOP).unwrap();
        test_seam::set_page_limits(None);
        assert_eq!(second.recorded, 1);
        assert_eq!(runtime(&state).1, 2);
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(count(&state, "set_aside_record"), 0);
    }

    fn count(state: &SharedState, table: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    fn recorded_root(state: &SharedState, reference: &str) -> Option<String> {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT project_root FROM usage_event WHERE producer_ref=?1",
                    [reference],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn quantity(state: &SharedState, role: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT SUM(quantity_units) FROM measurement WHERE role=?1",
                    [role],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    fn snapshot(state: &SharedState) -> Vec<Vec<rusqlite::types::Value>> {
        state
            .with_conn(|conn| {
                let mut result = Vec::new();
                for table in ["usage_event", "measurement", "step_detail"] {
                    let mut stmt = conn
                        .prepare(&format!("SELECT * FROM {table} ORDER BY 1,2"))
                        .unwrap();
                    let columns = stmt.column_count();
                    let rows = stmt
                        .query_map([], |row| {
                            (0..columns)
                                .map(|i| row.get(i))
                                .collect::<rusqlite::Result<Vec<_>>>()
                        })
                        .unwrap();
                    result.extend(rows.map(Result::unwrap));
                }
                Ok(result)
            })
            .unwrap()
    }

    fn runtime(state: &SharedState) -> (String, i64, i64) {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT lineage,consumed_ordinal,high_water_ordinal
            FROM source_runtime WHERE source_key='opencode-v2'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    /// An OpenCode 2 fork creates its session first, then copies each completed
    /// message with its old times and data under a new id. `created` is the
    /// two sessions' created times.
    fn fork_database(created: [Option<i64>; 2]) -> (TempDir, PathBuf, Connection) {
        let (temp, path, conn) = database();
        conn.execute_batch("ALTER TABLE session_v2 ADD COLUMN time_created INTEGER;")
            .unwrap();
        for (id, created) in ["original", "forked"].into_iter().zip(created) {
            conn.execute(
                "INSERT INTO session_v2 VALUES (?1,'/work/'||?1,'/unused',?2)",
                params![id, created],
            )
            .unwrap();
        }
        (temp, path, conn)
    }

    fn insert_in_session(conn: &Connection, id: &str, session: &str, created: i64) {
        conn.execute(
            "INSERT INTO session_message VALUES (?1,?2,'assistant',?3,?3,?4,?5)",
            params![
                id,
                session,
                created,
                created + 1,
                payload(created, true).to_string()
            ],
        )
        .unwrap();
    }

    #[test]
    fn a_forked_opencode_2_session_counts_each_call_once() {
        for order in [["original", "forked"], ["forked", "original"]] {
            let (_temp, path, conn) = fork_database([Some(500), Some(5_000)]);
            let state = test_state();
            let source = OpenCodeV2Source::at(&path);
            let mut skipped = 0;
            for (tick, session) in (10_000..).zip(order) {
                for created in [1_000, 2_000] {
                    insert_in_session(&conn, &format!("{session}_{created}"), session, created);
                }
                skipped += source.drain(&state, tick, &STOP).unwrap().skipped_copies;
            }
            assert_eq!(skipped, 2, "{order:?}");
            let rows =
                ["usage_event", "step_detail", "step_message"].map(|table| count(&state, table));
            assert_eq!(rows, [2, 2, 2], "{order:?}");
            assert_eq!(quantity(&state, "output"), 26, "{order:?}");
            let folder = format!("/work/{}", order[0]);
            for created in [1_000, 2_000] {
                let reference = format!("{}_{created}", order[0]);
                assert_eq!(
                    recorded_root(&state, &reference).as_deref(),
                    Some(folder.as_str())
                );
            }

            state
                .with_conn(|conn| {
                    let session = order[0];
                    for created in [1_000, 2_000] {
                        let reference = format!("{session}_{created}");
                        let id =
                            astrocyte_core::fact::event_id("opencode", None, &reference).unwrap();
                        let stored = conn
                            .query_row(
                                "SELECT session,producer_ref FROM usage_event WHERE event_id=?1",
                                [id],
                                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                            )
                            .unwrap();
                        assert_eq!(stored, (session.into(), reference), "{order:?}");
                    }
                    Ok(())
                })
                .unwrap();

            // A restart reads the store again and changes nothing.
            let before = snapshot(&state);
            forget_position(&state);
            let again = read_all(&OpenCodeV2Source::at(&path), &state, 20_000);
            assert_eq!((again.recorded, again.skipped_copies), (0, 0));
            assert_eq!(snapshot(&state), before);
        }
    }

    /// The page brings the fork's created time, so the copies are recognised
    /// although OpenCode deletes the fork before they are recorded, and the
    /// store is not opened while the ledger is locked.
    #[test]
    fn opencode_2_copies_are_skipped_when_the_fork_is_deleted_after_the_read() {
        use super::super::forked_copies::test_seam;
        for one_page in [true, false] {
            let (_temp, path, conn) = fork_database([Some(500), Some(5_000)]);
            let state = test_state();
            let source = OpenCodeV2Source::at(&path);
            let insert_both = |session: &str| {
                for created in [1_000, 2_000] {
                    insert_in_session(&conn, &format!("{session}_{created}"), session, created);
                }
            };
            insert_both("original");
            if !one_page {
                source.drain(&state, 10_000, &STOP).unwrap();
            }
            insert_both("forked");
            test_seam::take_lookups();
            test_seam::after_next_page_read(move || {
                conn.execute_batch(
                    "DELETE FROM session_message WHERE session_id='forked';
                     DELETE FROM session_v2 WHERE id='forked';",
                )
                .unwrap();
                read_io::reset_counts();
            });
            let outcome = source.drain(&state, 10_001, &STOP).unwrap();
            let rows =
                ["usage_event", "step_detail", "step_message"].map(|table| count(&state, table));
            assert_eq!(rows, [2, 2, 2], "one page: {one_page}");
            assert_eq!(quantity(&state, "output"), 26);
            assert_eq!(outcome.skipped_copies, 2);
            assert_eq!(test_seam::take_lookups(), 0);
            assert_eq!(read_io::counts().connection_opens, 0);
            if one_page {
                assert_eq!(runtime(&state), ("forked_2000".into(), 4, 4));
            }
        }
    }

    /// Neither session is younger than its call, or neither has a known created
    /// time, so nothing proves a copy.
    #[test]
    fn identical_opencode_2_calls_without_a_younger_session_are_both_counted() {
        for created in [[Some(999), Some(1_000)], [None, None]] {
            let (_temp, path, conn) = fork_database(created);
            insert_in_session(&conn, "left", "original", 1_000);
            insert_in_session(&conn, "right", "forked", 1_000);
            let state = test_state();
            let outcome = OpenCodeV2Source::at(&path)
                .drain(&state, 10_000, &STOP)
                .unwrap();
            assert_eq!((outcome.recorded, outcome.skipped_copies), (2, 0));
            assert_eq!(quantity(&state, "output"), 26);
        }
    }

    /// A session forked after the store moved to OpenCode 2 can copy a call the
    /// OpenCode 1 reader recorded. Both readers share one producer.
    #[test]
    fn an_opencode_2_fork_of_a_migrated_call_is_skipped() {
        let (_temp, path, conn) = fork_database([Some(500), Some(5_000)]);
        let mut data = payload(1_000, true);
        data["role"] = json!("assistant");
        data["modelID"] = json!("claude-sonnet-4");
        data["providerID"] = json!("anthropic");
        conn.execute(
            "INSERT INTO message VALUES ('v1-call','original',1000,1001,?1)",
            [data.to_string()],
        )
        .unwrap();
        let state = test_state();
        let v1 = super::super::opencode_source::OpenCodeSource::at(&path)
            .drain(&state, 10_000, &STOP)
            .unwrap();
        assert_eq!(v1.recorded, 1);
        insert_in_session(&conn, "copy", "forked", 1_000);
        let v2 = OpenCodeV2Source::at(&path)
            .drain(&state, 10_001, &STOP)
            .unwrap();
        assert_eq!((v2.recorded, v2.skipped_copies), (0, 1));
        assert_eq!(count(&state, "usage_event"), 1);
    }

    /// Drain until every row was read.
    fn read_all(source: &OpenCodeV2Source, state: &SharedState, now: i64) -> Outcome {
        let mut total = Outcome::default();
        for _ in 0..256 {
            let page = source.drain(state, now, &STOP).unwrap();
            total.recorded += page.recorded;
            total.skipped_recorded += page.skipped_recorded;
            total.cost.add_assign_saturating(&page.cost);
            if !source.has_unread_history() {
                return total;
            }
        }
        panic!("the store was not read to its end");
    }

    /// A store with `user_rows` user messages between two calls that ended shortly
    /// before `day_end`, read to its end a minute after it.
    pub(crate) fn read_fixture(
        state: &SharedState,
        user_rows: i64,
        day_end: i64,
    ) -> (TempDir, OpenCodeV2Source) {
        let (temp, path, conn) = database();
        let (first, last) = (day_end - 2_000, day_end - 1_000);
        insert(&conn, "read-first", first, &payload(first, true));
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO session_message
             SELECT 'read-user-'||x,'session','user',x+1,?2,?2,'{}' FROM n",
            params![user_rows, first],
        )
        .unwrap();
        insert(&conn, "read-last", last, &payload(last, true));
        let source = OpenCodeV2Source::at(path);
        assert_eq!(read_all(&source, state, day_end + 60_000).recorded, 2);
        (temp, source)
    }

    /// Make the next start read the store from its first row.
    fn forget_position(state: &SharedState) {
        state
            .ordered_write(|tx| {
                tx.execute("DELETE FROM opencode_position", [])
                    .map(|_| ((), true))
                    .map_err(|error| error.to_string())
            })
            .unwrap();
    }

    /// The same reader for a store that another module declared.
    fn declared(path: &std::path::Path) -> Follower {
        Follower::new(
            Layout::V2,
            Ok(path.to_path_buf()),
            StoreHome::Declared {
                source_key: "declared-test",
                store: "store".into(),
            },
        )
    }

    #[test]
    fn v2_folder_move_changes_only_calls_first_read_after_the_move() {
        let (_temp, path, conn) = database();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);

        insert_in_session(&conn, "unrooted", "not-yet-present", 1_000);
        insert(&conn, "before-move", 2_000, &payload(2_000, true));
        assert_eq!(source.drain(&state, 10_000, &STOP).unwrap().recorded, 2);
        assert_eq!(recorded_root(&state, "unrooted"), None);
        assert_eq!(
            recorded_root(&state, "before-move").as_deref(),
            Some("/work/subdir")
        );

        conn.execute_batch(
            "UPDATE session_v2 SET directory='c:/work/moved' WHERE id='session';
             INSERT INTO session_v2 VALUES ('not-yet-present','/found','/unused');",
        )
        .unwrap();
        insert(&conn, "after-move", 3_000, &payload(3_000, true));
        assert_eq!(source.drain(&state, 10_001, &STOP).unwrap().recorded, 1);
        assert_eq!(
            recorded_root(&state, "after-move").as_deref(),
            Some("C:/work/moved")
        );

        let before = snapshot(&state);
        forget_position(&state);
        let replay = OpenCodeV2Source::at(&path)
            .drain(&state, 10_002, &STOP)
            .unwrap();
        assert_eq!((replay.recorded, replay.skipped_recorded), (0, 3));
        assert_eq!(snapshot(&state), before);
        assert_eq!(recorded_root(&state, "unrooted"), None);
        assert_eq!(
            recorded_root(&state, "before-move").as_deref(),
            Some("/work/subdir")
        );
        assert_eq!(count(&state, "quarantine_evidence"), 0);
        assert_eq!(count(&state, "set_aside_record"), 0);
    }

    #[test]
    fn v2_records_usage_without_a_usable_session_directory() {
        for directory in [
            "NULL",
            "''",
            "'relative/path'",
            "'c:drive-relative'",
            r"'\current-drive'",
            r"'\\server'",
            "x'ff'",
        ] {
            let (_temp, path, conn) = database();
            conn.execute_batch(&format!("UPDATE session_v2 SET directory={directory}"))
                .unwrap();
            insert(&conn, "no-folder", 1_000, &payload(1_000, true));
            let state = test_state();
            let result = OpenCodeV2Source::at(path)
                .drain(&state, 10_000, &STOP)
                .unwrap();
            assert_eq!(result.recorded, 1, "{directory}");
            assert_eq!(recorded_root(&state, "no-folder"), None, "{directory}");
            assert_eq!(count(&state, "set_aside_record"), 0, "{directory}");
            assert_eq!(count(&state, "quarantine_evidence"), 0, "{directory}");
        }
    }

    #[test]
    fn completed_failed_and_missing_tokens_preserve_v2_buckets() {
        let (_temp, path, conn) = database();
        insert(&conn, "completed", 10, &payload(10, true));
        let mut failed = payload(20, true);
        failed["finish"] = json!("error");
        failed["error"] = json!({"type":"provider.transport",
            "message":"Connection lost while reading the response","status":200});
        insert(&conn, "failed", 20, &failed);
        failed.as_object_mut().unwrap().remove("tokens");
        insert(&conn, "failed-no-tokens", 30, &failed);
        let mut no_tokens = payload(40, true);
        no_tokens.as_object_mut().unwrap().remove("tokens");
        insert(&conn, "no-tokens", 40, &no_tokens);
        let mut no_finish = payload(50, true);
        no_finish["finish"] = Value::Null;
        insert(&conn, "null-finish", 50, &no_finish);
        let state = test_state();
        let result = OpenCodeV2Source::at(path)
            .drain(&state, 100, &STOP)
            .unwrap();
        assert_eq!(result.recorded, 3);
        assert_eq!(count(&state, "usage_event"), 3);
        assert_eq!(quantity(&state, "input"), 9);
        assert_eq!(quantity(&state, "output"), 39);
        assert_eq!(quantity(&state, "reasoning"), 51);
        assert_eq!(quantity(&state, "cache_read"), 15);
        assert_eq!(quantity(&state, "cache_write"), 21);
        for id in ["completed", "failed", "null-finish"] {
            assert_eq!(recorded_root(&state, id).as_deref(), Some("/work/subdir"));
        }
        assert_eq!(
            super::super::harness_drain::step_details(&state),
            vec![
                ("completed".into(), Some("stop".into()), None),
                ("failed".into(), Some("error".into()), None),
            ]
        );
        state.with_conn(|conn| {
            let row: (String, String, String, String, Option<String>) = conn.query_row(
                "SELECT session,work_class,provider,model,producer_lineage FROM usage_event LIMIT 1", [],
                |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap();
            assert_eq!(row, ("session".into(),"\u{200b}build".into(),"anthropic".into(),"claude-sonnet-4".into(),None));
            Ok(())
        }).unwrap();
    }

    #[test]
    fn v2_coverage_stops_before_the_earliest_open_usage_time() {
        let (_temp, path, conn) = database();
        insert(&conn, "recent", 180, &payload(170, false));
        insert(&conn, "older", 190, &payload(140, false));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert!(source.drain(&state, 200, &STOP).unwrap().multiplier_unread);

        let gate = |end| {
            state
                .with_conn(|conn| {
                    let mut query = conn.prepare(crate::refresher::STALE_SOURCES_SQL).unwrap();
                    let sources = query
                        .query_map([end], |row| row.get::<_, String>(0))
                        .unwrap()
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .unwrap();
                    Ok(!sources.iter().any(|key| key == SOURCE_KEY))
                })
                .unwrap()
        };
        let tail = source.drain(&state, 201, &STOP).unwrap();
        assert_eq!(tail.multiplier_covered_through_ms, Some(139));
        assert!(tail.multiplier_unread);
        assert!(gate(139));
        assert!(!gate(141));
        assert_eq!(count(&state, "usage_event"), 0);

        conn.execute(
            "UPDATE session_message SET time_updated=202,data=json_set(data,'$.time.completed',202)
             WHERE id='older'",
            [],
        )
        .unwrap();
        let tail = source.drain(&state, 202, &STOP).unwrap();
        assert_eq!(tail.multiplier_covered_through_ms, Some(169));
        assert!(gate(141));
        assert_eq!(count(&state, "usage_event WHERE occurred_at_ms=140"), 1);

        let mut unknown = payload(203, false);
        unknown["time"]["created"] = json!("not a timestamp");
        insert(&conn, "unknown", 203, &unknown);
        let tail = source.drain(&state, 203, &STOP).unwrap();
        assert_eq!(tail.multiplier_covered_through_ms, None);
        assert!(tail.multiplier_unread);
        assert!(!gate(139));
    }

    #[test]
    fn streamed_or_finish_is_not_v2_completion() {
        let (_temp, path, conn) = database();
        let mut data = payload(10, false);
        data["time"]["streamed"] = json!(11);
        insert(&conn, "streaming", 10, &data);
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 0);
        assert_eq!(count(&state, "usage_event"), 0);
        data["time"]["completed"] = json!(110);
        data["tokens"]["output"] = json!(29);
        conn.execute(
            "UPDATE session_message SET data=?1,time_updated=110 WHERE id='streaming'",
            [data.to_string()],
        )
        .unwrap();
        assert_eq!(source.drain(&state, 120, &STOP).unwrap().recorded, 1);
        assert_eq!(quantity(&state, "output"), 29);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    #[test]
    fn v2_quiet_window_crosses_between_drains() {
        let (_temp, path, conn) = database();
        let mut data = payload(10, false);
        data["finish"] = Value::Null;
        insert(&conn, "interrupted", 10, &data);
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        assert_eq!(
            source
                .drain(&state, 10 + QUIET_WINDOW - 1, &STOP)
                .unwrap()
                .recorded,
            0
        );
        assert_eq!(count(&state, "usage_event"), 0);
        assert_eq!(
            source
                .drain(&state, 10 + QUIET_WINDOW, &STOP)
                .unwrap()
                .recorded,
            1
        );
        assert_eq!(quantity(&state, "output"), 13);
        assert!(super::super::harness_drain::step_details(&state).is_empty());
    }

    #[test]
    fn v2_malformed_finish_preserves_usage() {
        let (_temp, path, conn) = database();
        let mut data = payload(10, true);
        data["finish"] = json!({"reason":"stop"});
        insert(&conn, "malformed-finish", 10, &data);
        let state = test_state();
        assert_eq!(
            OpenCodeV2Source::at(path)
                .drain(&state, 100, &STOP)
                .unwrap()
                .recorded,
            1
        );
        assert_eq!(quantity(&state, "output"), 13);
        assert!(super::super::harness_drain::step_details(&state).is_empty());
    }

    #[test]
    fn v2_copied_history_is_counted_without_pinning_full_or_tail_reads() {
        let (_temp, path, conn) = database();
        insert(&conn, "copied-open", 10, &payload(10, false));
        insert(&conn, "copied-complete", 10, &payload(10, true));
        insert(&conn, "live", 20, &payload(20, true));
        conn.execute("UPDATE session_message SET seq=seq*10", [])
            .unwrap();
        let state = test_state();
        let source = declared(&path);
        let options = ReadOptions {
            imported_through: &|session: &str| (session == "session").then_some(20),
            ..ReadOptions::default()
        };
        let read = |now| {
            source
                .drain(&state, now, &STOP, DrainMode::Full, &options)
                .unwrap()
        };
        let first = read(20);
        assert_eq!((first.skipped_imported, first.recorded), (2, 1));
        assert!(!first.multiplier_unread);
        let probe = source.probe().unwrap();
        assert_eq!((probe.read_rowid, probe.open), (3, 0));
        let next = read(21);
        assert_eq!((next.skipped_imported, next.recorded), (0, 0));
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(quantity(&state, "output"), 13);
        assert_eq!(count(&state, "set_aside_record"), 0);
    }

    #[test]
    fn v2_copy_cutoff_releases_a_previously_open_pending_row() {
        let (_temp, path, conn) = database();
        insert(&conn, "pending", 10, &payload(10, false));
        let state = test_state();
        let source = declared(&path);
        let read = |now, options: &ReadOptions<'_>| {
            source
                .drain(&state, now, &STOP, DrainMode::Full, options)
                .unwrap()
        };
        read(10, &ReadOptions::default());
        assert_eq!(source.probe().unwrap().open, 1);
        let options = ReadOptions {
            imported_through: &|_| Some(1),
            ..ReadOptions::default()
        };
        assert_eq!(read(12, &options).skipped_imported, 1);
        assert_eq!(source.probe().unwrap().open, 0);
        assert_eq!(count(&state, "usage_event"), 0);
    }

    #[test]
    fn v2_interrupted_completion_is_ignored_with_a_counted_skip() {
        let (_temp, path, conn) = database();
        insert(&conn, "interrupted", 10, &payload(10, false));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(
            source
                .drain(&state, 10 + QUIET_WINDOW, &STOP)
                .unwrap()
                .recorded,
            1
        );
        let before = snapshot(&state);
        let mut data = payload(10, true);
        data["tokens"]["output"] = json!(1000);
        conn.execute(
            "UPDATE session_message SET data=?1,time_updated=?2",
            params![data.to_string(), QUIET_WINDOW + 20],
        )
        .unwrap();
        forget_position(&state);
        let outcome = OpenCodeV2Source::at(&path)
            .drain(&state, QUIET_WINDOW + 30, &STOP)
            .unwrap();
        assert_eq!(outcome.skipped_recorded, 1);
        assert_eq!(outcome.recorded, 0);
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(snapshot(&state), before);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
        assert!(super::super::harness_drain::step_details(&state).is_empty());
    }

    fn legacy(conn: &Connection) {
        let data = json!({"role":"assistant","agent":"\u{200b}build",
            "providerID":"anthropic","modelID":"claude-sonnet-4","path":{"root":"/original/root"},
            "time":{"created":9,"completed":11},"finish":"stop",
            "tokens":{"input":3,"output":13,"reasoning":17,"cache":{"read":5,"write":7}}});
        conn.execute(
            "INSERT INTO message VALUES ('migrated','session',10,11,?1)",
            [data.to_string()],
        )
        .unwrap();
    }

    #[test]
    fn v2_migrated_copy_with_v1_owner_produces_no_event_or_quarantine() {
        let (_temp, path, conn) = database();
        legacy(&conn);
        insert(&conn, "migrated", 11, &payload(10, true));
        let state = test_state();
        let result = OpenCodeV2Source::at(&path)
            .drain(&state, 100, &STOP)
            .unwrap();
        assert_eq!(result.recorded, 0);
        assert_eq!(result.skipped_legacy, 1);
        assert_eq!(count(&state, "usage_event"), 0);
        super::super::opencode_source::OpenCodeSource::at(path)
            .drain(&state, 100, &STOP)
            .unwrap();
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    #[test]
    fn v2_migrated_copy_after_v1_deletion_keeps_ledger_bytes() {
        let (_temp, path, conn) = database();
        legacy(&conn);
        let state = test_state();
        super::super::opencode_source::OpenCodeSource::at(&path)
            .drain(&state, 100, &STOP)
            .unwrap();
        let before = snapshot(&state);
        conn.execute("DELETE FROM message", []).unwrap();
        insert(&conn, "migrated", 11, &payload(10, true));
        let outcome = OpenCodeV2Source::at(path)
            .drain(&state, 200, &STOP)
            .unwrap();
        assert_eq!(outcome.skipped_recorded, 1);
        assert_eq!(outcome.recorded, 0);
        assert_eq!(snapshot(&state), before);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    #[test]
    fn v2_marker_config_and_health_keep_the_v1_path_unchanged() {
        let (_temp, path, conn) = database();
        legacy(&conn);
        insert(&conn, "new", 10, &payload(10, true));
        conn.execute("DROP TABLE session_v2", []).unwrap();
        let source = OpenCodeV2Source::at(&path);
        let state = test_state();
        let initial_runtime_rows = count(&state, "source_runtime");
        assert!(source.drain(&state, 100, &STOP).unwrap().absent);
        assert_eq!(count(&state, "source_runtime"), initial_runtime_rows);
        assert_eq!(count(&state, "usage_event"), 0);
        super::super::opencode_source::OpenCodeSource::at(&path)
            .drain(&state, 100, &STOP)
            .unwrap();
        assert_eq!(count(&state, "usage_event"), 1);
        conn.execute("CREATE TABLE session_v2(id TEXT PRIMARY KEY)", [])
            .unwrap();
        let mut config = state.desired_config();
        config.harness_ingest.exclude = vec!["opencode".into()];
        state.publish_desired(config, 1);
        state.mark_producer_degraded(SOURCE_KEY, "old failure".into());
        super::super::run_iteration_with_harness(&state, &[], &source, &STOP);
        assert_eq!(count(&state, "usage_event"), 1);
        assert!(state.producer_degraded_reason(SOURCE_KEY).is_none());
        let mut config = state.desired_config();
        config.harness_ingest.exclude.clear();
        state.publish_desired(config, 2);
        super::super::run_iteration_with_harness(&state, &[], &source, &STOP);
        assert_eq!(count(&state, "usage_event"), 2);
        assert!(state.producer_degraded_reason(SOURCE_KEY).is_none());
        conn.execute("DROP TABLE session_message", []).unwrap();
        let restarted = OpenCodeV2Source::at(&path);
        super::super::run_iteration_with_harness(&state, &[], &restarted, &STOP);
        assert!(state.producer_degraded_reason(SOURCE_KEY).is_some());
        conn.execute("DROP TABLE session_v2", []).unwrap();
        super::super::run_iteration_with_harness(&state, &[], &restarted, &STOP);
        assert!(state.producer_degraded_reason(SOURCE_KEY).is_none());
        assert_eq!(count(&state, "source_runtime"), initial_runtime_rows + 1);
    }

    #[test]
    fn v2_set_aside_advances_full_and_tail_past_unreadable_rows() {
        let (_temp, path, conn) = database();
        insert(&conn, "good", 10, &payload(10, true));
        insert(&conn, "malformed", 20, &payload(20, true));
        conn.execute(
            "UPDATE session_message SET data='{bad' WHERE id='malformed'",
            [],
        )
        .unwrap();
        insert(&conn, "overflow", 30, &payload(30, true));
        let mut overflow = payload(30, true);
        overflow["tokens"]["input"] = json!(1_u64 << 63);
        conn.execute(
            "UPDATE session_message SET data=?1 WHERE id='overflow'",
            [overflow.to_string()],
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 1);
        assert_eq!(runtime(&state).1, 3);
        insert(&conn, "blob", 40, &payload(40, true));
        conn.execute(
            "UPDATE session_message SET data=CAST(data AS BLOB) WHERE id='blob'",
            [],
        )
        .unwrap();
        insert(&conn, "tail-good", 50, &payload(50, true));
        assert_eq!(source.drain(&state, 110, &STOP).unwrap().recorded, 1);
        assert_eq!(count(&state, "usage_event"), 2);
        super::super::harness_drain::assert_set_aside(&state, SOURCE_KEY, 3);
        assert_eq!(runtime(&state).1, 5);
        assert_eq!(source.drain(&state, 120, &STOP).unwrap().recorded, 0);
        super::super::harness_drain::assert_set_aside(&state, SOURCE_KEY, 3);
        assert_eq!(state.set_aside_watch().counted(SOURCE_KEY), (3, 2));
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    #[test]
    fn noninteger_opencode_v2_update_time_records_evidence_and_all_good_rows() {
        let (_temp, path, conn) = database();
        for (id, time) in [("before", 10), ("bad", 20), ("after", 30)] {
            insert(&conn, id, time, &payload(time, true));
        }
        conn.execute(
            "UPDATE session_message SET time_updated='unknown' WHERE id='bad'",
            [],
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 2);
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(runtime(&state).1, 3);
        super::super::harness_drain::assert_set_aside(&state, SOURCE_KEY, 1);
        let reason: String = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT reason FROM set_aside_record WHERE locator='session_message:bad'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap();
        assert!(reason.contains("update time"), "{reason}");
    }

    #[test]
    fn v2_only_calls_reach_served_cache_steps_and_sessions_once() {
        let (_temp, path, conn) = database();
        let now = crate::state::now_ms();
        insert(&conn, "completed", now, &payload(now, true));
        insert(
            &conn,
            "interrupted",
            now - QUIET_WINDOW - 1,
            &payload(now, false),
        );
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        super::super::run_iteration_with_harness(&state, &[], &source, &STOP);
        let request = json!({"harness":"opencode","session":"session","origin":"unmanaged"});
        let steps =
            crate::ops::dispatch(&state, crate::ops::OP_CACHE_STEPS, request.clone()).unwrap();
        let rows = steps["steps"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        let completed = rows
            .iter()
            .find(|row| row["step_ref"] == "completed")
            .unwrap();
        assert_eq!(completed["finish"], "stop");
        let interrupted = rows
            .iter()
            .find(|row| row["step_ref"] == "interrupted")
            .unwrap();
        assert!(interrupted["finish"].is_null());
        let sessions = crate::ops::dispatch(
            &state,
            crate::ops::OP_CACHE_SESSIONS,
            json!({"harness":"opencode","since_ms":now - 60_000,"origin":"unmanaged"}),
        )
        .unwrap();
        let sessions = sessions["sessions"].as_array().unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0]["session"], "session");
        assert_eq!(sessions[0]["steps"], 2);
        state.rebuild_recent_steps();
        assert_eq!(
            crate::ops::dispatch(&state, crate::ops::OP_CACHE_STEPS, request).unwrap(),
            steps
        );
        let before = snapshot(&state);
        assert_eq!(source.drain(&state, now + 1, &STOP).unwrap().recorded, 0);
        assert_eq!(snapshot(&state), before);
    }

    #[test]
    fn v2_failed_tail_discards_the_connection_and_recovers() {
        let (_temp, path, conn) = database();
        insert(&conn, "old", 10, &payload(10, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        source.drain(&state, 100, &STOP).unwrap();
        source.drain_fast(&state, 101, &STOP).unwrap();
        assert_eq!(source.follower.holds_connection(), cfg!(unix));
        let schema: String = conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE name='session_message'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        conn.execute("DROP TABLE session_message", []).unwrap();
        assert!(source.drain_fast(&state, 102, &STOP).is_err());
        assert!(!source.follower.holds_connection());
        assert_eq!(count(&state, "usage_event"), 1);
        conn.execute_batch(&schema).unwrap();
        insert(&conn, "new", 20, &payload(20, true));
        conn.execute("DROP TABLE session_v2", []).unwrap();
        source.drain_fast(&state, 103, &STOP).unwrap();
        assert_eq!(count(&state, "usage_event"), 1);
        assert!(!source.follower.holds_connection());
        read_io::reset_counts();
        source.drain_fast(&state, 104, &STOP).unwrap();
        assert_eq!(read_io::counts(), read_io::Counts::default());
        conn.execute("CREATE TABLE session_v2(id TEXT PRIMARY KEY)", [])
            .unwrap();
        assert_eq!(source.drain(&state, 105, &STOP).unwrap().recorded, 1);
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(runtime(&state), ("new".into(), 1, 1));
    }

    #[test]
    fn v2_contiguous_fast_page_clears_coverage_until_it_catches_up() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 1);
        insert(&conn, "second", 110, &payload(110, true));
        insert(&conn, "third", 110, &payload(110, true));
        test_seam::set_page_limits(Some((1, 0)));
        let recorded = source
            .drain_in_lane(&state, 120, &STOP, DrainMode::Fast)
            .unwrap()
            .recorded;
        test_seam::set_page_limits(None);
        assert_eq!(recorded, 1);

        let covered = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT multiplier_covered_through_ms FROM source_runtime WHERE source_key=?1",
                    [SOURCE_KEY],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(covered, None);
    }

    include!("opencode_v2_source_tests.rs");
    include!("refresher/opencode_v2_oracle_tests.rs");
    include!("opencode_v2_compaction_tests.rs");
}
