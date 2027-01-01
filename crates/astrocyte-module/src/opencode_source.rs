//! The user's own OpenCode 1 store. How it is read is in
//! `refresher/opencode_follow.rs`.

#[cfg(any(test, feature = "test-support"))]
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use astrocyte_readers::sessions::opencode_rows::Layout;

use super::harness_drain::{DrainMode, HarnessSource};
use super::opencode_follow::{Follower, Outcome, ReadOptions, StoreHome};
use super::SourceDrainError;
use crate::state::SharedState;

pub(crate) const OPENCODE_SOURCE_KEY: &str = "opencode";

pub(crate) struct OpenCodeSource {
    pub(super) follower: Follower,
}

impl OpenCodeSource {
    #[cfg_attr(
        any(test, feature = "test-support"),
        expect(
            dead_code,
            reason = "tests inject an environment instead of reading process variables"
        )
    )]
    pub(crate) fn from_environment() -> Self {
        Self::from_env(&cortexkit_paths::SystemEnv)
    }

    pub(crate) fn from_env(env: &impl cortexkit_paths::EnvSource) -> Self {
        Self::new(crate::harness_paths::opencode(env).map_err(|error| error.to_string()))
    }

    /// HOME-only fixture layout keeps existing drain/health tests independent of
    /// process variables. Production discovery uses `from_env` instead.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn from_home(home: Option<OsString>) -> Self {
        Self::new(match home {
            Some(home) if std::path::Path::new(&home).is_absolute() => {
                Ok(PathBuf::from(home).join(".local/share/opencode/opencode.db"))
            }
            Some(home) => Err(format!(
                "HOME is relative ({home:?}); refusing to resolve the OpenCode database"
            )),
            None => Err("HOME is unset; cannot resolve the OpenCode database".to_string()),
        })
    }

    fn new(root: Result<PathBuf, String>) -> Self {
        Self {
            follower: Follower::new(Layout::V1, root, StoreHome::Runtime(OPENCODE_SOURCE_KEY)),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn at(root: impl Into<PathBuf>) -> Self {
        Self::new(Ok(root.into()))
    }

    /// Read and commit one tick's worth. Setting `stop` abandons the read wherever
    /// the drain is, including inside a running SQLite statement, and returns
    /// `SourceDrainError::Stopped` having committed nothing from it.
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

impl HarnessSource for OpenCodeSource {
    fn source_key(&self) -> &'static str {
        OPENCODE_SOURCE_KEY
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
        #[cfg(all(test, target_os = "linux"))]
        super::fast_lane_measure::note_vm_steps(outcome.cost.vm_steps);
        outcome.log("OpenCode 1 drain");
        Ok(outcome.health_reason())
    }

    fn save_position(&self, state: &SharedState) -> Result<(), String> {
        self.follower.save_position(state)
    }
}

#[cfg(test)]
#[path = "refresher/opencode_v1_oracle_tests.rs"]
mod oracle_tests;

// The test tokens and parsed duration fixtures fit their signed storage types.
#[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
#[cfg(test)]
mod tests {
    use super::fixtures::*;
    use super::*;
    use crate::refresher::{
        run_iteration_with_file_sources, ExportPage, Producer, PullError, SourceClient,
        SourceCursor,
    };
    use crate::state::{test_state, SharedState};
    use astrocyte_core::ingest::EventRecordRequest;
    use rusqlite::{params, Connection};
    use std::fs;
    use std::path::Path;
    use std::sync::atomic::Ordering;
    use std::sync::{mpsc, Arc};
    use tempfile::TempDir;

    static NEVER_STOP: AtomicBool = AtomicBool::new(false);

    #[test]
    fn set_aside_opencode_bad_row_keeps_good_rows_and_cursor() {
        for kind in ["malformed", "blob", "overflow"] {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("opencode.db");
            let conn = create_database(&path);
            for (id, time) in [("before", 10), ("bad", 20), ("after", 30)] {
                insert_message(&conn, id, "session", time, time);
            }
            match kind {
                "malformed" => {
                    conn.execute("UPDATE message SET data='{bad' WHERE id='bad'", [])
                        .unwrap();
                }
                "blob" => {
                    conn.execute(
                        "UPDATE message SET data=CAST(data AS BLOB) WHERE id='bad'",
                        [],
                    )
                    .unwrap();
                }
                _ => {
                    conn.execute(
                        "UPDATE message SET data=?1 WHERE id='bad'",
                        [payload("build", "/root", 1_u64 << 63, 0, 20)],
                    )
                    .unwrap();
                }
            }
            let state = test_state();
            let source = OpenCodeSource::at(&path);
            for now in [100, 200] {
                let result = source.drain(&state, now, &NEVER_STOP);
                assert!(result.is_ok(), "{kind}, tick {now}: {result:?}");
                let rows = state
                    .with_conn(|conn| {
                        conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| {
                            row.get::<_, i64>(0)
                        })
                        .map_err(|e| e.to_string())
                    })
                    .unwrap();
                assert_eq!(rows, 2);
                assert_eq!(runtime_cursor(&state), ("after".into(), 3, 3));
                crate::refresher::harness_drain::assert_set_aside(&state, "opencode", 1);
                assert_eq!(state.set_aside_watch().counted("opencode"), (1, 2));
            }
        }
    }

    #[test]
    fn noninteger_opencode_update_time_records_evidence_and_all_good_rows() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = create_database(&path);
        for (id, time) in [("before", 10), ("bad", 20), ("after", 30)] {
            insert_message(&conn, id, "session", time, time);
        }
        conn.execute(
            "UPDATE message SET time_updated='unknown' WHERE id='bad'",
            [],
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeSource::at(&path);
        let outcome = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(outcome.recorded, 2);
        assert_eq!(ledger_count(&state, "SELECT COUNT(*) FROM usage_event"), 2);
        assert_eq!(runtime_cursor(&state).1, 3);
        crate::refresher::harness_drain::assert_set_aside(&state, "opencode", 1);
        assert_eq!(ledger_count(&state,
            "SELECT COUNT(*) FROM set_aside_record WHERE locator LIKE '%:message:bad' AND reason LIKE '%update time%'"
        ), 1);

        insert_message(&conn, "bad-tail", "session", 40, 40);
        conn.execute(
            "UPDATE message SET time_updated='unknown' WHERE id='bad-tail'",
            [],
        )
        .unwrap();
        insert_message(&conn, "good-tail", "session", 50, 50);
        let tail = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(tail.recorded, 1);
        let kept = ledger_count(&state, "SELECT COUNT(*) FROM set_aside_record");
        assert_eq!(kept, 2);
    }

    #[test]
    fn set_aside_good_opencode_rows_are_byte_identical() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = create_database(&path);
        insert_message(&conn, "before", "session", 10, 10);
        insert_message(&conn, "after", "session", 30, 30);
        let state = test_state();
        OpenCodeSource::at(&path)
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        crate::refresher::harness_drain::assert_good_snapshot(
            &state,
            "opencode",
            "11ece20b59027050753832cf2355e9d7d5e955cd40e3984d49408cdfe84fc6e8",
        );
    }

    /// `data.finish` is kept in `step_detail`, and reading it changes no
    /// ledger row. The pinned fixture above carries `finish`; the same two
    /// messages without it (still final through `time.completed`) store
    /// exactly the same ledger bytes and no `step_detail` row.
    #[test]
    fn opencode_finish_is_stored_beside_a_byte_identical_ledger() {
        const PINNED: &str = "11ece20b59027050753832cf2355e9d7d5e955cd40e3984d49408cdfe84fc6e8";
        let drain = |finish: Option<serde_json::Value>| {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("opencode.db");
            let conn = create_database(&path);
            for (id, created) in [("before", 10), ("after", 30)] {
                let mut data: serde_json::Value =
                    serde_json::from_str(&payload("build", "/producer/root", 13, 17, created))
                        .unwrap();
                match &finish {
                    Some(finish) => data["finish"] = finish.clone(),
                    None => {
                        data.as_object_mut().unwrap().remove("finish");
                    }
                }
                conn.execute(
                    "INSERT INTO message (id,session_id,time_created,time_updated,data)
                     VALUES (?1,'session',?2,?2,?3)",
                    params![id, created, data.to_string()],
                )
                .unwrap();
            }
            let state = test_state();
            OpenCodeSource::at(&path)
                .drain(&state, 100, &NEVER_STOP)
                .unwrap();
            crate::refresher::harness_drain::assert_good_snapshot(&state, "opencode", PINNED);
            crate::refresher::harness_drain::step_details(&state)
        };
        let stop = Some("stop".to_string());
        assert_eq!(
            drain(Some(serde_json::json!("stop"))),
            [
                ("after".to_string(), stop.clone(), None),
                ("before".to_string(), stop, None)
            ]
        );
        assert!(drain(None).is_empty());
        // A finish that is not a string is not kept, and the message is read.
        assert!(drain(Some(serde_json::json!({"reason": "stop"}))).is_empty());
    }

    #[test]
    fn set_aside_opencode_tail_advances_past_bad_rows() {
        for kind in ["malformed", "blob", "overflow"] {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("opencode.db");
            let conn = create_database(&path);
            insert_message(&conn, "before", "session", 10, 10);
            let source = OpenCodeSource::at(&path);
            let state = test_state();
            source.drain(&state, 100, &NEVER_STOP).unwrap();
            insert_message(&conn, "bad", "session", 20, 20);
            insert_message(&conn, "after", "session", 30, 30);
            match kind {
                "malformed" => {
                    conn.execute("UPDATE message SET data='{bad' WHERE id='bad'", [])
                        .unwrap();
                }
                "blob" => {
                    conn.execute(
                        "UPDATE message SET data=CAST(data AS BLOB) WHERE id='bad'",
                        [],
                    )
                    .unwrap();
                }
                _ => {
                    conn.execute(
                        "UPDATE message SET data=?1 WHERE id='bad'",
                        [payload("build", "/root", 1_u64 << 63, 0, 20)],
                    )
                    .unwrap();
                }
            }
            for now in [200, 300] {
                source.drain(&state, now, &NEVER_STOP).unwrap();
                assert_eq!(source.follower.probe().unwrap().read_rowid, 3);
                crate::refresher::harness_drain::assert_set_aside(&state, "opencode", 1);
            }
            OpenCodeSource::at(&path)
                .drain(&state, 400, &NEVER_STOP)
                .unwrap();
            assert_eq!(runtime_cursor(&state).1, 3);
            crate::refresher::harness_drain::assert_set_aside(&state, "opencode", 1);
        }
    }

    fn create_database(path: &Path) -> Connection {
        let connection = Connection::open(path).unwrap();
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
                     tokens_output INTEGER NOT NULL,
                     time_created INTEGER
                 );",
            )
            .unwrap();
        connection
    }

    #[test]
    fn personal_v1_skips_v2_only_store_and_detects_later_v1_layout() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE session_v2(id TEXT PRIMARY KEY,directory TEXT,path TEXT);
            CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT,type TEXT,seq INTEGER,time_created INTEGER,time_updated INTEGER,data TEXT);").unwrap();
        drop(db);
        let state = test_state();
        let source = OpenCodeSource::at(&path);
        let stop = AtomicBool::new(false);
        let skipped = source.drain(&state, 100, &stop).unwrap();
        assert!(skipped.absent);
        assert!(!state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM source_runtime WHERE source_key='opencode')",
                    [],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap());
        let db = create_database(&path);
        insert_message(&db, "v1", "session", 1, 1);
        assert_eq!(source.drain(&state, 200, &stop).unwrap().recorded, 1);
    }

    fn insert_message(
        connection: &Connection,
        id: &str,
        session: &str,
        created: i64,
        updated: i64,
    ) {
        connection
            .execute(
                "INSERT INTO message (id,session_id,time_created,time_updated,data)
                 VALUES (?1,?2,?3,?4,?5)",
                params![
                    id,
                    session,
                    created,
                    updated,
                    payload("build", "/producer/root", 13, 17, created)
                ],
            )
            .unwrap();
    }

    fn drain_one(data: &str, session_output: i64) -> (TempDir, SharedState) {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        connection
            .execute(
                "INSERT INTO session (id,directory,tokens_output)
                 VALUES ('session-1','/wrong/session/directory',?1)",
                [session_output],
            )
            .unwrap();
        // A store that OpenCode 2 has opened also keeps the chat's folder there.
        connection
            .execute_batch(
                "CREATE TABLE session_v2 (id TEXT PRIMARY KEY, directory TEXT);
                 INSERT INTO session_v2 VALUES ('session-1','/wrong/v2/directory');",
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO message (id,session_id,time_created,time_updated,data)
                 VALUES ('msg-1','session-1',10,20,?1)",
                [data],
            )
            .unwrap();
        drop(connection);
        let state = test_state();
        OpenCodeSource::at(&path)
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        (temp, state)
    }

    fn runtime_cursor(state: &SharedState) -> (String, i64, i64) {
        state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT lineage,consumed_ordinal,high_water_ordinal
                         FROM source_runtime WHERE source_key='opencode'",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap()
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

    fn insert_session(connection: &Connection, id: &str, created: Option<i64>) {
        connection
            .execute(
                "INSERT INTO session (id,directory,tokens_output,time_created) VALUES (?1,'/p',0,?2)",
                params![id, created],
            )
            .unwrap();
    }

    /// What `Session.fork` leaves behind: a session created at 5,000 holding
    /// both earlier calls of a session created at 500, with new ids.
    fn insert_original(connection: &Connection) {
        insert_message(connection, "msg-a1", "original", 1_000, 1_000);
        insert_message(connection, "msg-a2", "original", 2_000, 2_000);
    }

    fn insert_fork(connection: &Connection) {
        insert_message(connection, "msg-b1", "forked", 1_000, 5_001);
        insert_message(connection, "msg-b2", "forked", 2_000, 5_002);
    }

    fn fork_database() -> (TempDir, PathBuf, Connection) {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let db = create_database(&path);
        insert_session(&db, "original", Some(500));
        insert_session(&db, "forked", Some(5_000));
        (temp, path, db)
    }

    /// `(events, output tokens, step_detail rows, step_message rows)`.
    fn recorded(state: &SharedState) -> [i64; 4] {
        [
            "SELECT count(*) FROM usage_event",
            "SELECT COALESCE(sum(quantity_units),0) FROM measurement WHERE role='output'",
            "SELECT count(*) FROM step_detail",
            "SELECT count(*) FROM step_message",
        ]
        .map(|sql| ledger_count(state, sql))
    }

    /// Two calls with 26 output tokens stay two calls after a fork, whichever
    /// session is read first, and a skipped copy leaves no step rows either.
    #[test]
    fn a_forked_opencode_session_counts_each_call_once() {
        for order in ["one page", "original first", "copy first"] {
            let (_temp, path, db) = fork_database();
            let state = test_state();
            let source = OpenCodeSource::at(&path);
            let skipped = match order {
                "one page" => {
                    insert_original(&db);
                    insert_fork(&db);
                    source.drain(&state, 10_000, &NEVER_STOP).unwrap()
                }
                "original first" => {
                    insert_original(&db);
                    source.drain(&state, 10_000, &NEVER_STOP).unwrap();
                    insert_fork(&db);
                    source.drain(&state, 10_001, &NEVER_STOP).unwrap()
                }
                _ => {
                    insert_fork(&db);
                    source.drain(&state, 10_000, &NEVER_STOP).unwrap();
                    insert_original(&db);
                    source.drain(&state, 10_001, &NEVER_STOP).unwrap()
                }
            };
            assert_eq!(skipped.skipped_copies, 2, "{order}");
            assert_eq!(recorded(&state), [2, 26, 2, 2], "{order}");

            let (session, references) = if order == "copy first" {
                ("forked", ["msg-b1", "msg-b2"])
            } else {
                ("original", ["msg-a1", "msg-a2"])
            };
            state
                .with_conn(|conn| {
                    for reference in references {
                        let id =
                            astrocyte_core::fact::event_id("opencode", None, reference).unwrap();
                        let stored = conn
                            .query_row(
                                "SELECT session,producer_ref FROM usage_event WHERE event_id=?1",
                                [id],
                                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                            )
                            .unwrap();
                        assert_eq!(stored, (session.into(), reference.into()), "{order}");
                    }
                    Ok(())
                })
                .unwrap();

            // Reading the whole store again gives the same two calls.
            forget_position(&state);
            let again = OpenCodeSource::at(&path)
                .drain(&state, 10_002, &NEVER_STOP)
                .unwrap();
            assert_eq!(
                (
                    again.recorded,
                    again.skipped_recorded,
                    again.quarantined,
                    again.skipped_copies
                ),
                (0, 2, 0, 2),
                "{order}"
            );
            assert_eq!(recorded(&state), [2, 26, 2, 2], "{order}");
        }
    }

    /// The page brings the fork's created time, so the copies are recognised
    /// although OpenCode deletes the fork before they are recorded, and the
    /// store is not opened while the ledger is locked.
    #[test]
    fn opencode_copies_are_skipped_when_the_fork_is_deleted_after_the_read() {
        use super::super::forked_copies::test_seam;
        use astrocyte_readers::read_io;
        for one_page in [true, false] {
            let (_temp, path, db) = fork_database();
            let state = test_state();
            let source = OpenCodeSource::at(&path);
            insert_original(&db);
            if !one_page {
                source.drain(&state, 10_000, &NEVER_STOP).unwrap();
            }
            insert_fork(&db);
            test_seam::take_lookups();
            test_seam::after_next_page_read(move || {
                db.execute_batch(
                    "DELETE FROM message WHERE session_id='forked';
                     DELETE FROM session WHERE id='forked';",
                )
                .unwrap();
                read_io::reset_counts();
            });
            let outcome = source.drain(&state, 10_001, &NEVER_STOP).unwrap();
            assert_eq!(recorded(&state), [2, 26, 2, 2], "one page: {one_page}");
            assert_eq!(outcome.skipped_copies, 2);
            assert_eq!(test_seam::take_lookups(), 0);
            assert_eq!(read_io::counts().connection_opens, 0);
            if one_page {
                assert_eq!(runtime_cursor(&state), ("msg-b2".into(), 4, 4));
            }
        }
    }

    /// The copies were recorded from an earlier page, so only a lookup can say
    /// that their session is younger than the calls. One is enough for both.
    #[test]
    fn a_session_outside_the_opencode_page_is_looked_up_once() {
        use super::super::forked_copies::test_seam;
        let (_temp, path, db) = fork_database();
        let state = test_state();
        let source = OpenCodeSource::at(&path);
        insert_fork(&db);
        // The next page holds the original calls alone.
        source.drain(&state, 10_000, &NEVER_STOP).unwrap();
        insert_original(&db);
        test_seam::take_lookups();
        let outcome = source.drain(&state, 10_002, &NEVER_STOP).unwrap();
        assert_eq!(outcome.skipped_copies, 2);
        assert_eq!(test_seam::take_lookups(), 1);
    }

    #[test]
    fn a_skipped_opencode_copy_does_not_degrade_health() {
        use crate::refresher::harness_drain::HarnessSource;
        let (_temp, path, db) = fork_database();
        insert_original(&db);
        insert_fork(&db);
        let state = test_state();
        let reason = OpenCodeSource::at(&path)
            .drain_for_health(&state, 10_000, &NEVER_STOP)
            .unwrap();
        assert_eq!(reason, None);
        assert_eq!(recorded(&state), [2, 26, 2, 2]);
    }

    /// Copies recorded by an older version stay, and come back as exact
    /// redeliveries rather than as skips or quarantines.
    #[test]
    fn opencode_copies_already_recorded_stay_exact_redeliveries() {
        let (_temp, path, db) = fork_database();
        insert_original(&db);
        insert_fork(&db);
        // Without session times nothing proves a copy, as before the check.
        db.execute("UPDATE session SET time_created=NULL", [])
            .unwrap();
        let state = test_state();
        let source = OpenCodeSource::at(&path);
        source.drain(&state, 10_000, &NEVER_STOP).unwrap();
        assert_eq!(recorded(&state), [4, 52, 4, 4]);

        db.execute("UPDATE session SET time_created=5000 WHERE id='forked'", [])
            .unwrap();
        forget_position(&state);
        let again = OpenCodeSource::at(&path)
            .drain(&state, 10_001, &NEVER_STOP)
            .unwrap();
        assert_eq!(
            (
                again.skipped_recorded,
                again.quarantined,
                again.skipped_copies
            ),
            (4, 0, 0)
        );
        assert_eq!(recorded(&state), [4, 52, 4, 4]);
    }

    /// A script can start the same prompt in two sessions in the same
    /// millisecond. Neither session is younger than its call, so both are real.
    #[test]
    fn identical_opencode_calls_in_the_same_millisecond_are_both_counted() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let db = create_database(&path);
        insert_session(&db, "left", Some(999));
        insert_session(&db, "right", Some(1_000));
        insert_message(&db, "msg-l", "left", 1_000, 1_002);
        insert_message(&db, "msg-r", "right", 1_000, 1_003);
        let state = test_state();
        let outcome = OpenCodeSource::at(&path)
            .drain(&state, 10_000, &NEVER_STOP)
            .unwrap();
        assert_eq!(outcome.skipped_copies, 0);
        assert_eq!(recorded(&state), [2, 26, 2, 2]);
    }

    /// OpenCode names a paid account differently from the vendor when a
    /// subscription of the vendor is configured beside it.
    #[test]
    fn an_opencode_call_of_a_paid_account_is_recorded_under_the_vendor() {
        for (name, vendor) in [
            ("anthropic-platform", "anthropic"),
            ("google-platform", "google"),
            ("openai-platform", "openai"),
            ("other-platform", "other-platform"),
        ] {
            let data = payload("build", "/producer/root", 13, 17, 1_000).replace(
                r#""providerID":"anthropic""#,
                &format!(r#""providerID":"{name}""#),
            );
            assert!(data.contains(name));
            let (_temp, state) = drain_one(&data, 0);
            assert_eq!(recorded_providers(&state), [vendor]);
        }
    }

    fn recorded_providers(state: &SharedState) -> Vec<String> {
        state
            .with_conn(|conn| {
                conn.prepare("SELECT provider FROM usage_event ORDER BY event_key")
                    .and_then(|mut statement| {
                        statement
                            .query_map([], |row| row.get(0))?
                            .collect::<rusqlite::Result<_>>()
                    })
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    /// Leave the ledger as it was before the readers used the vendor's name.
    fn store_under_paid_account_name(state: &SharedState) {
        state
            .ordered_write(|tx| {
                tx.execute_batch(
                    "DROP TRIGGER usage_event_update_guard;
                     UPDATE usage_event SET provider=provider||'-platform';
                     DELETE FROM opencode_position;",
                )
                .map(|()| ((), true))
                .map_err(|error| error.to_string())
            })
            .unwrap();
    }

    /// Reading an old call again neither sets it aside nor rewrites it, and a
    /// copy of it in a forked session is still recognised.
    #[test]
    fn an_opencode_call_stored_under_a_paid_account_name_is_read_again_and_forked() {
        let (_temp, path, db) = fork_database();
        insert_original(&db);
        let state = test_state();
        OpenCodeSource::at(&path)
            .drain(&state, 10_000, &NEVER_STOP)
            .unwrap();
        store_under_paid_account_name(&state);
        insert_fork(&db);
        db.execute(
            "UPDATE message SET data=json_set(data,'$.providerID','anthropic-platform')",
            [],
        )
        .unwrap();
        let again = OpenCodeSource::at(&path)
            .drain(&state, 10_001, &NEVER_STOP)
            .unwrap();
        assert_eq!(
            (
                again.recorded,
                again.skipped_recorded,
                again.quarantined,
                again.skipped_copies
            ),
            (0, 2, 0, 2)
        );
        assert_eq!(recorded_providers(&state), ["anthropic-platform"; 2]);
        assert_eq!(recorded(&state), [2, 26, 2, 2]);
    }

    /// The fork's own session is proof enough once its parent is deleted. With
    /// both sessions gone nothing proves a copy, and the calls are recorded.
    #[test]
    fn an_opencode_fork_of_a_deleted_session_is_skipped_only_while_its_own_session_remains() {
        for (deleted, expected) in [("id='original'", [2, 26, 2, 2]), ("1", [4, 52, 4, 4])] {
            let (_temp, path, db) = fork_database();
            insert_original(&db);
            let state = test_state();
            let source = OpenCodeSource::at(&path);
            source.drain(&state, 10_000, &NEVER_STOP).unwrap();
            insert_fork(&db);
            db.execute("DELETE FROM message WHERE session_id='original'", [])
                .unwrap();
            db.execute(&format!("DELETE FROM session WHERE {deleted}"), [])
                .unwrap();
            source.drain(&state, 10_001, &NEVER_STOP).unwrap();
            assert_eq!(recorded(&state), expected, "deleted {deleted}");
        }
    }

    /// Any stored fact that differs, or a missing completed time, means the
    /// call is not a copy even though its session is younger.
    #[test]
    fn an_opencode_call_that_differs_from_the_original_is_not_a_copy() {
        for change in [
            "'$.tokens.cache.read',6",
            "'$.modelID','claude-opus-5'",
            "'$.providerID','other'",
            "'$.finish','length'",
            "'$.time.created',1001",
            "'$.time.completed',NULL",
        ] {
            let (_temp, path, db) = fork_database();
            insert_message(&db, "msg-a1", "original", 1_000, 1_000);
            insert_message(&db, "msg-b1", "forked", 1_000, 5_001);
            db.execute(
                &format!("UPDATE message SET data=json_set(data,{change}) WHERE id='msg-b1'"),
                [],
            )
            .unwrap();
            let state = test_state();
            let outcome = OpenCodeSource::at(&path)
                .drain(&state, 10_000, &NEVER_STOP)
                .unwrap();
            assert_eq!(
                (outcome.recorded, outcome.skipped_copies),
                (2, 0),
                "{change}"
            );
        }
    }

    #[test]
    fn reasoning_measurement_is_stored_as_given_not_subtracted() {
        let (_temp, state) = drain_one(
            &payload("build", "/producer/root", 4, 9, 1_700_000_000_001),
            999_999,
        );
        let quantities: (i64, i64) = state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT
                           MAX(CASE WHEN role='output' THEN quantity_units END),
                           MAX(CASE WHEN role='reasoning' THEN quantity_units END)
                         FROM measurement",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(quantities, (4, 9));
    }

    #[test]
    fn zero_width_space_work_class_is_stored_byte_identical() {
        let agent = "\u{200b}Alfonso - CTO";
        let (_temp, state) = drain_one(
            &payload(agent, "/producer/root", 4, 9, 1_700_000_000_001),
            999_999,
        );
        let stored: String = state
            .with_conn(|connection| {
                connection
                    .query_row("SELECT work_class FROM usage_event", [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(stored.as_bytes(), agent.as_bytes());
    }

    #[test]
    fn stored_project_root_comes_from_message_path_not_session_directory() {
        let (_temp, state) = drain_one(
            &payload("build", "/producer/declared/root", 4, 9, 1_700_000_000_001),
            999_999,
        );
        let stored: String = state
            .with_conn(|connection| {
                connection
                    .query_row("SELECT project_root FROM usage_event", [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(stored, "/producer/declared/root");
    }

    #[test]
    fn stored_output_ignores_session_token_rollup() {
        let (_temp, state) = drain_one(
            &payload("build", "/producer/root", 7, 11, 1_700_000_000_001),
            999_999,
        );
        let stored: i64 = state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT quantity_units FROM measurement WHERE role='output'",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(stored, 7);
    }

    /// Lifecycle states of one assistant message, following OpenCode's
    /// processor: created with zero tokens, then `finish` and the final tokens
    /// at finish-step, then `time.completed` at cleanup. A process that dies
    /// between the last two leaves the row in the `Finished` state forever.
    #[derive(Clone, Copy)]
    enum Lifecycle {
        InFlight,
        Finished,
        Completed,
    }

    const FINAL_TOKENS: (u64, u64, u64, u64, u64) = (2, 380, 11, 251_076, 443);

    fn lifecycle_payload(state: Lifecycle) -> String {
        let (input, output, reasoning, cache_read, cache_write) = match state {
            Lifecycle::InFlight => (0, 0, 0, 0, 0),
            Lifecycle::Finished | Lifecycle::Completed => FINAL_TOKENS,
        };
        let mut value = serde_json::json!({
            "role": "assistant",
            "agent": "build",
            "modelID": "claude-sonnet-4",
            "providerID": "anthropic",
            "path": {"root": "/producer/root"},
            "time": {"created": 1_700_000_000_000_i64},
            "tokens": {
                "input": input,
                "output": output,
                "reasoning": reasoning,
                "cache": {"read": cache_read, "write": cache_write}
            }
        });
        if matches!(state, Lifecycle::Finished | Lifecycle::Completed) {
            value["finish"] = serde_json::json!("tool-calls");
        }
        if matches!(state, Lifecycle::Completed) {
            value["time"]["completed"] = serde_json::json!(1_700_000_009_000_i64);
        }
        value.to_string()
    }

    fn write_lifecycle(connection: &Connection, id: &str, updated: i64, state: Lifecycle) {
        connection
            .execute(
                "INSERT INTO message (id,session_id,time_created,time_updated,data)
                 VALUES (?1,'session-1',10,?2,?3)
                 ON CONFLICT(id) DO UPDATE SET time_updated=?2,data=?3",
                params![id, updated, lifecycle_payload(state)],
            )
            .unwrap();
    }

    fn ledger_count(state: &SharedState, sql: &str) -> i64 {
        state
            .with_conn(|connection| {
                connection
                    .query_row(sql, [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn stored_measurements(state: &SharedState, producer_ref: &str) -> Vec<(String, i64)> {
        state
            .with_conn(|connection| {
                let mut statement = connection
                    .prepare(
                        "SELECT m.role,m.quantity_units FROM measurement m
                         JOIN usage_event e ON e.event_key=m.event_key
                         WHERE e.producer='opencode' AND e.producer_ref=?1
                         ORDER BY m.role",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([producer_ref], |row| Ok((row.get(0)?, row.get(1)?)))
                    .map_err(|error| error.to_string())?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string());
                rows
            })
            .unwrap()
    }

    fn final_measurements() -> Vec<(String, i64)> {
        let (input, output, reasoning, cache_read, cache_write) = FINAL_TOKENS;
        let mut expected = vec![
            ("cache_read".to_string(), cache_read as i64),
            ("cache_write".to_string(), cache_write as i64),
            ("input".to_string(), input as i64),
            ("output".to_string(), output as i64),
            ("reasoning".to_string(), reasoning as i64),
        ];
        expected.sort();
        expected
    }

    #[test]
    fn in_flight_message_is_not_ingested() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        write_lifecycle(&connection, "msg-streaming", 20, Lifecycle::InFlight);
        drop(connection);
        let state = test_state();

        let outcome = OpenCodeSource::at(&path)
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();

        assert_eq!(outcome.recorded, 0);
        assert_eq!(
            ledger_count(&state, "SELECT COUNT(*) FROM usage_event"),
            0,
            "a streaming message's zero tokens must not reach the ledger"
        );
    }

    /// Skipping an in-flight row is only correct if a later drain picks it up
    /// once final. This reads past the in-flight row, then completes it in place,
    /// as OpenCode's completion write does.
    #[test]
    fn in_flight_message_completed_later_is_ingested_with_final_figures_and_no_quarantine() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        write_lifecycle(&connection, "msg-streaming", 20, Lifecycle::InFlight);
        write_lifecycle(&connection, "msg-other", 30, Lifecycle::Completed);
        let state = test_state();
        let source = OpenCodeSource::at(&path);

        let first = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(runtime_cursor(&state).1, 2, "the read passed the row");

        write_lifecycle(&connection, "msg-streaming", 40, Lifecycle::Completed);
        drop(connection);
        let second = source.drain(&state, 200, &NEVER_STOP).unwrap();

        // The quarantine is asserted first: it is what an ingested zero
        // followed by the completed figure produces in a write-once ledger.
        assert_eq!(
            ledger_count(&state, "SELECT COUNT(*) FROM rejected_delivery"),
            0,
            "the completed figure must not be rejected"
        );
        assert_eq!(first.quarantined + second.quarantined, 0);
        assert_eq!(
            stored_measurements(&state, "msg-streaming"),
            final_measurements()
        );
    }

    /// A process that dies between finish-step and cleanup leaves `finish`
    /// and the final tokens but never `time.completed`. Those tokens were
    /// consumed and must be ingested.
    #[test]
    fn aborted_message_with_finish_but_no_completion_is_ingested() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        write_lifecycle(&connection, "msg-aborted", 20, Lifecycle::Finished);
        drop(connection);
        let state = test_state();

        OpenCodeSource::at(&path)
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();

        assert_eq!(
            stored_measurements(&state, "msg-aborted"),
            final_measurements()
        );
    }

    /// Ingesting at `finish` is only safe if the later cleanup write, which
    /// adds `time.completed`, changes nothing that is recorded.
    #[test]
    fn finished_and_completed_states_are_recorded_alike() {
        let recorded = |lifecycle| {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("opencode.db");
            write_lifecycle(&create_database(&path), "msg-turn", 20, lifecycle);
            let state = test_state();
            OpenCodeSource::at(&path)
                .drain(&state, 100, &NEVER_STOP)
                .unwrap();
            state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT json_array(e.event_id,e.project_root,e.session,e.occurred_at_ms,
                           e.provider,e.model,e.work_class,d.finish,json_group_array(
                             json_array(m.role,m.unit,m.source,m.quantity_units)))
                         FROM usage_event e JOIN measurement m USING(event_key)
                         LEFT JOIN step_detail d USING(event_key)",
                        [],
                        |row| row.get::<_, String>(0),
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap()
        };
        assert_eq!(
            recorded(Lifecycle::Finished),
            recorded(Lifecycle::Completed)
        );
    }

    /// A stop that arrives while a page is recorded rolls the whole page back: no
    /// call from it, and no position.
    #[test]
    fn a_stop_while_a_page_is_recorded_records_nothing_of_it() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        for index in 0..5 {
            insert_message(
                &connection,
                &format!("msg-{index}"),
                "session-1",
                10 + index,
                20,
            );
        }
        let state = test_state();
        let source = OpenCodeSource::at(&path);
        let stop = Arc::new(AtomicBool::new(false));
        let signal = Arc::clone(&stop);
        super::super::forked_copies::test_seam::after_next_page_read(move || {
            signal.store(true, Ordering::Relaxed);
        });
        let stopped = source.drain(&state, 100, &stop).unwrap_err();
        assert_eq!(stopped, SourceDrainError::Stopped);
        for table in ["usage_event", "measurement", "opencode_position"] {
            let rows = ledger_count(&state, &format!("SELECT COUNT(*) FROM {table}"));
            assert_eq!(rows, 0, "{table}");
        }
        assert_eq!(source.drain(&state, 101, &NEVER_STOP).unwrap().recorded, 5);
    }

    struct BrocaEventSource;

    impl SourceClient for BrocaEventSource {
        fn pull(&self, _since: Option<SourceCursor>, _limit: u32) -> Result<ExportPage, PullError> {
            let event: EventRecordRequest = crate::wire_map::map_fact(
                serde_json::from_value(crate::wire_map::wire_fixture()).unwrap(),
            )
            .unwrap();
            let cursor = SourceCursor {
                lineage: "broca-test:1".to_string(),
                ordinal: 7,
            };
            Ok(ExportPage {
                broca_facts: vec![crate::refresher::broca_source::sequenced_call(7, event)],
                set_aside: Vec::new(),
                high_water: cursor.ordinal,
                cursor,
                pending_known: 0,
                pending_unknown: false,
            })
        }
    }

    #[test]
    fn opencode_read_failure_does_not_prevent_broca_or_pi_rows_committing_same_tick() {
        let temp = TempDir::new().unwrap();
        let unreadable_database = temp.path().join("database-is-a-directory");
        fs::create_dir(&unreadable_database).unwrap();
        let opencode = OpenCodeSource::at(unreadable_database);

        let pi_root = temp.path().join("pi");
        let pi_session = pi_root.join("encoded");
        fs::create_dir_all(&pi_session).unwrap();
        fs::write(
            pi_session.join("session.jsonl"),
            concat!(
                r#"{"type":"session","id":"pi-session","timestamp":"2026-09-01T00:00:00.000Z","cwd":"/pi/project"}"#,
                "\n",
                r#"{"type":"message","id":"entry-1","timestamp":"2026-09-01T00:00:01.000Z","message":{"role":"assistant","provider":"anthropic","model":"claude-sonnet-4","responseId":"pi-response","usage":{"input":11,"output":7,"cacheRead":13,"cacheWrite":17,"reasoning":2,"totalTokens":50}}}"#,
                "\n"
            ),
        )
        .unwrap();
        let pi = super::super::pi_source::PiSource::at(pi_root);
        let state = test_state();
        let broca = Producer {
            source_key: "broca".to_string(),
            client: Arc::new(BrocaEventSource),
        };

        run_iteration_with_file_sources(&state, &[broca], &opencode, &pi, &AtomicBool::new(false));

        let (broca_rows, pi_rows): (i64, i64) = state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT
                           (SELECT COUNT(*) FROM usage_event WHERE producer='broca'),
                           (SELECT COUNT(*) FROM usage_event WHERE producer='pi')",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            broca_rows, 1,
            "BROCA facts, not only its cursor, must commit"
        );
        assert_eq!(pi_rows, 1, "Pi facts must commit after OpenCode fails");
        assert!(state.producer_degraded_reason("opencode").is_some());
        assert!(state.producer_degraded_reason("broca").is_none());
        assert!(state.producer_degraded_reason("pi").is_none());
    }
    /// Runs `work` on its own thread, so that work which ignores the stop
    /// fails the test's bounded wait instead of hanging the suite, and
    /// returns a guard that sets `stop` and joins the thread when the test
    /// ends, also when an assertion fails before the test sets it.
    fn spawn_stoppable(
        stop: &Arc<AtomicBool>,
        work: impl FnOnce() + Send + 'static,
    ) -> crate::test_support::Background<()> {
        let stop = Arc::clone(stop);
        crate::test_support::Background::new(
            "the OpenCode drain",
            std::thread::spawn(work),
            move || stop.store(true, Ordering::Relaxed),
        )
    }

    /// A drain inside a statement that would run for hours must return
    /// `Stopped` once the stop is set. This proves only that the drain
    /// returns. It cannot show that nothing was committed; the next test
    /// covers that.
    #[test]
    fn stop_interrupts_a_drain_blocked_inside_the_page_statement() {
        let temp = TempDir::new().unwrap();
        let path = slow_page_database(temp.path());
        let state = Arc::new(test_state());
        let stop = Arc::new(AtomicBool::new(false));
        let (done, returned) = mpsc::channel();
        let mut drain = {
            let state = Arc::clone(&state);
            let stop_flag = Arc::clone(&stop);
            let path = path.clone();
            spawn_stoppable(&stop, move || {
                let result = OpenCodeSource::at(path).drain(&state, 100, &stop_flag);
                let _ = done.send(result);
            })
        };
        wait_until_drain_reaches_the_page_statement(&path);
        assert!(
            returned.try_recv().is_err(),
            "the drain finished before the stop, so the fixture was not slow and nothing was interrupted"
        );

        drain.signal_stop();
        // The fixture's statement runs for hours, so a drain that returns
        // within this bound was interrupted; the bound itself only stops a
        // drain that ignores the stop from hanging the suite.
        let result = returned.recv_timeout(STOP_BOUND).unwrap_or_else(|_| {
            panic!("the drain did not return within {STOP_BOUND:?} of the stop")
        });
        drain.stop_and_join();

        assert_eq!(result.unwrap_err(), SourceDrainError::Stopped);
    }

    /// Nothing leaks from an interrupted page: the cursor row is unchanged,
    /// no event or rejected delivery is written, and the stop does not
    /// register as a failure in health or in `source_runtime`. This runs the
    /// refresher's own iteration because that is where a drain result becomes
    /// health. A drain that returned on the stop but committed its page would
    /// pass the test above and fail this one.
    #[test]
    fn an_interrupted_page_commits_nothing_and_does_not_degrade_health() {
        let temp = TempDir::new().unwrap();
        let path = slow_page_database(temp.path());
        let state = Arc::new(test_state());
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO source_runtime
                     (source_key,source_module,desired_generation,lineage,consumed_ordinal,
                      high_water_ordinal,last_success_ms,pending_known,pending_unknown)
                     SELECT 'opencode','opencode',generation,'msg-slow',5,5,42,0,0
                     FROM desired_config WHERE id=1",
                    [],
                )
                .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        let before = opencode_runtime_row(&state);
        let stop = Arc::new(AtomicBool::new(false));
        let (done, returned) = mpsc::channel();
        let mut iteration = {
            let state = Arc::clone(&state);
            let stop_flag = Arc::clone(&stop);
            let pi = super::super::pi_source::PiSource::at(temp.path().join("no-pi"));
            let path = path.clone();
            spawn_stoppable(&stop, move || {
                run_iteration_with_file_sources(
                    &state,
                    &[],
                    &OpenCodeSource::at(path),
                    &pi,
                    &stop_flag,
                );
                let _ = done.send(());
            })
        };
        wait_until_drain_reaches_the_page_statement(&path);
        assert!(
            returned.try_recv().is_err(),
            "the iteration finished before the stop, so nothing was interrupted"
        );
        iteration.signal_stop();
        returned.recv_timeout(STOP_BOUND).unwrap_or_else(|_| {
            panic!("the iteration did not return within {STOP_BOUND:?} of the stop")
        });
        iteration.stop_and_join();

        assert_eq!(opencode_runtime_row(&state), before);
        assert_eq!(ledger_count(&state, "SELECT COUNT(*) FROM usage_event"), 0);
        assert_eq!(
            ledger_count(&state, "SELECT COUNT(*) FROM rejected_delivery"),
            0
        );
        assert_eq!(state.producer_degraded_reason("opencode"), None);
    }
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) mod fixtures {
    use super::*;
    use rusqlite::Connection;
    use std::path::Path;
    use std::time::Duration;
    /// A finished turn as OpenCode stores it: `finish` and `time.completed`
    /// are both set, so the reader treats its tokens as final.
    pub(super) fn payload(
        agent: &str,
        root: &str,
        output: u64,
        reasoning: u64,
        occurred: i64,
    ) -> String {
        serde_json::json!({
            "role": "assistant",
            "agent": agent,
            "modelID": "claude-sonnet-4",
            "providerID": "anthropic",
            "path": {"root": root},
            "time": {"created": occurred, "completed": occurred + 1},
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

    /// Iterations of the counting loop inside the slow fixture's page
    /// statement. Run by hand with the sqlite3 shell, queries that don't read
    /// `data`, like the walk before the page statement, finished in
    /// milliseconds, and its page statement took about 8 s at 5,000,000
    /// iterations. At this count it runs for hours, so a drain that returns
    /// within seconds did so because the statement was interrupted, not
    /// because it finished.
    const SLOW_PAGE_SPIN: i64 = 5_000_000_000;

    /// Hang guard on a stop ending a drain, counted from the stop. It never
    /// decides a healthy run: interrupting costs one watcher poll (20 ms) plus
    /// one SQLite step, two orders of magnitude below this even on a slow CI
    /// runner. It is also far below the fixture's natural running time, so a
    /// drain that returns within it was interrupted rather than finished.
    pub const STOP_BOUND: Duration = Duration::from_secs(10);

    /// An OpenCode database whose page statement runs for hours and whose
    /// other queries are instant. `message` is a view over one real finished
    /// turn, with a `rowid` column because a view has no row IDs of its own. Its
    /// `data` column hides a scalar subquery that counts to
    /// `SLOW_PAGE_SPIN`. Only the page statement reads `data` (through
    /// json_extract), so only that statement pays for the count. This keeps
    /// the slow part inside the one statement a stop has to interrupt.
    pub fn slow_page_database(dir: &Path) -> PathBuf {
        let path = dir.join("opencode.db");
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch(&format!(
                "CREATE TABLE message_rows (
                     id TEXT PRIMARY KEY,
                     session_id TEXT NOT NULL,
                     time_created INTEGER NOT NULL,
                     time_updated INTEGER NOT NULL,
                     data TEXT NOT NULL
                 );
                 CREATE VIEW message AS
                 SELECT rowid AS rowid,id,session_id,time_created,time_updated,
                        CASE WHEN (
                            WITH RECURSIVE spin(i) AS (
                                SELECT 1 UNION ALL
                                SELECT i+1 FROM spin WHERE i<{SLOW_PAGE_SPIN}
                            )
                            SELECT count(*) FROM spin
                        )>0 THEN data END AS data
                 FROM message_rows;"
            ))
            .unwrap();
        connection
            .execute(
                "INSERT INTO message_rows (id,session_id,time_created,time_updated,data)
                 VALUES ('msg-slow','session-1',10,20,?1)",
                [payload("build", "/producer/root", 13, 17, 10)],
            )
            .unwrap();
        path
    }

    /// Block until a drain holds its read snapshot of `database`, the slow
    /// fixture.
    ///
    /// The drain checks its stop flag once before it opens the OpenCode
    /// database and returns `Stopped` there without running a statement, so a
    /// stop that landed that early would pass the stop tests without ever
    /// exercising the interrupt. Once the drain's read transaction has read
    /// from the file it holds SQLite's shared lock until the snapshot ends.
    /// From then on the only way out is an interrupt of a running statement:
    /// the walk over the rows finishes in milliseconds, and the page statement
    /// runs for hours. Waiting on a fixed sleep instead let a loaded runner
    /// set the stop before the drain got this far.
    ///
    /// The lock is seen from a second connection: `BEGIN EXCLUSIVE` with no
    /// busy wait fails with SQLITE_BUSY exactly while another connection holds
    /// a shared lock. When it succeeds the probe rolls back at once, and the
    /// drain's connection waits out that instant with its own busy timeout.
    pub fn wait_until_drain_reaches_the_page_statement(database: &Path) {
        let probe = Connection::open(database).unwrap();
        probe.busy_timeout(Duration::ZERO).unwrap();
        crate::test_support::wait_until("the OpenCode drain opening its read snapshot", || {
            match probe.execute_batch("BEGIN EXCLUSIVE") {
                Ok(()) => {
                    probe.execute_batch("ROLLBACK").unwrap();
                    false
                }
                Err(error)
                    if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) =>
                {
                    true
                }
                Err(error) => panic!("probing the OpenCode fixture's lock: {error}"),
            }
        });
    }

    type RuntimeRow = (
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        i64,
        i64,
    );

    pub fn opencode_runtime_row(state: &SharedState) -> RuntimeRow {
        state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT lineage,consumed_ordinal,high_water_ordinal,last_success_ms,
                                pending_known,pending_unknown
                         FROM source_runtime WHERE source_key='opencode'",
                        [],
                        |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                                row.get(5)?,
                            ))
                        },
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }
}
