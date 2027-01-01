//! One test per rule of how an OpenCode store is followed, for both generations.
//! The randomized worlds in `opencode_v1_oracle_tests.rs` and
//! `opencode_v2_oracle_tests.rs` mix the same events.

use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use astrocyte_readers::read_io;
use astrocyte_readers::sessions::opencode_rows::{Layout, QUIET_WINDOW};
use rusqlite::{params, Connection};
use serde_json::json;

use super::harness_drain::DrainMode;
use super::opencode_follow::test_seam::{self, Probe};
use super::opencode_follow::{Follower, Outcome, ReadOptions, StoreHome};
use super::opencode_position::{DAY_MS, HOUR_MS, OPEN_CAP};
use super::SourceDrainError;
use crate::state::{test_state, SharedState};

static STOP: AtomicBool = AtomicBool::new(false);
const MINUTE: i64 = 60_000;
const START: i64 = 1_000 * DAY_MS + HOUR_MS;
const BOTH: [Layout; 2] = [Layout::V1, Layout::V2];

#[test]
fn opencode_mapper_keeps_the_compaction_identity_without_step_detail() {
    use astrocyte_core::{fact::ChargeBasis, ingest::StepDetail};
    use astrocyte_readers::{sessions::opencode::OpenCodeMessage, TokenBreakdown};

    for (compaction, reference, work_class, detail) in [
        (
            false,
            "msg_1",
            "build",
            StepDetail {
                finish: Some("stop".into()),
                message_id: Some("msg_1".into()),
                ..StepDetail::default()
            },
        ),
        (
            true,
            "compaction:msg_1",
            "compaction",
            StepDetail::default(),
        ),
    ] {
        let request = super::opencode_calls::map_message(OpenCodeMessage {
            rowid: 1,
            id: "msg_1".into(),
            session_id: "chat".into(),
            updated_at_ms: 11,
            occurred_at_ms: 10,
            completed_at_ms: Some(11),
            project_root: Some("/repo".into()),
            compaction,
            provider_id: Some("anthropic".into()),
            model_id: Some("claude-sonnet-4".into()),
            claude_agent_sessions: Vec::new(),
            agent: Some("build".into()),
            finish: Some("stop".into()),
            tokens: Some(TokenBreakdown {
                input: Some(7),
                output: Some(3),
                cache_read: Some(0),
                cache_write: None,
                reasoning: Some(11),
            }),
        })
        .unwrap();
        assert_eq!(request.producer, "opencode");
        assert_eq!(request.producer_lineage, None);
        assert_eq!(request.producer_ref, reference);
        assert_eq!(request.session.as_deref(), Some("chat"));
        assert_eq!(request.project_root.as_deref(), Some("/repo"));
        assert_eq!(request.work_class.as_deref(), Some(work_class));
        assert_eq!(request.occurred_at_ms, Some(10));
        assert_eq!(request.terminal_status, None);
        assert_eq!(request.vendor_request_id, None);
        assert_eq!(request.provider.as_deref(), Some("anthropic"));
        assert_eq!(request.model.as_deref(), Some("claude-sonnet-4"));
        assert_eq!(request.charge_basis, ChargeBasis::Unknown);
        assert_eq!(request.plan_credit, None);
        assert_eq!(request.step_detail, detail);
        assert_eq!(
            request.measurements,
            [
                ("input", "usage.input", 7),
                ("output", "usage.output", 3),
                ("cache_read", "usage.cacheRead", 0),
                ("reasoning", "usage.reasoning", 11),
            ]
            .map(
                |(role, source, quantity)| astrocyte_core::ingest::MeasurementInput {
                    role: role.into(),
                    unit: "token".into(),
                    kind: "billed".into(),
                    source: source.into(),
                    quantity_units: Some(quantity),
                    quantity_exponent: Some(0),
                }
            )
        );
    }
}

struct World {
    layout: Layout,
    folder: tempfile::TempDir,
    store: Connection,
    state: SharedState,
}

impl World {
    fn new(layout: Layout) -> Self {
        let folder = tempfile::TempDir::new().unwrap();
        let store = Self::create(&folder.path().join("opencode.db"));
        Self {
            layout,
            folder,
            store,
            state: test_state(),
        }
    }

    fn create(path: &std::path::Path) -> Connection {
        let store = Connection::open(path).unwrap();
        store
            .execute_batch(
                "CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                     time_created INTEGER NOT NULL,time_updated INTEGER NOT NULL,data TEXT NOT NULL);
                 CREATE TABLE session_v2(id TEXT PRIMARY KEY);
                 CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                     type TEXT NOT NULL,seq INTEGER NOT NULL,time_created INTEGER NOT NULL,
                     time_updated INTEGER NOT NULL,data TEXT NOT NULL);",
            )
            .unwrap();
        store
    }

    fn path(&self) -> PathBuf {
        self.folder.path().join("opencode.db")
    }

    /// Move the store away as its app would, once that app has closed it. Windows
    /// also refuses the move as long as a reader has it open.
    fn take_away(&mut self, reader: &Follower) -> PathBuf {
        #[cfg(not(windows))]
        let _ = reader;
        self.store = Connection::open_in_memory().unwrap();
        #[cfg(windows)]
        reader.let_go();
        let away = self.folder.path().join("away.db");
        std::fs::rename(self.path(), &away).unwrap();
        away
    }

    fn bring_back(&mut self, away: &std::path::Path) {
        std::fs::rename(away, self.path()).unwrap();
        self.store = Connection::open(self.path()).unwrap();
    }

    fn table(&self) -> &'static str {
        match self.layout {
            Layout::V1 => "message",
            Layout::V2 => "session_message",
        }
    }

    fn key(&self) -> &'static str {
        match self.layout {
            Layout::V1 => "opencode",
            Layout::V2 => "opencode-v2",
        }
    }

    fn reader(&self) -> Follower {
        self.reader_of(self.path())
    }

    fn reader_of(&self, path: PathBuf) -> Follower {
        Follower::new(self.layout, Ok(path), StoreHome::Runtime(self.key()))
    }

    fn data(role: &str, created: i64, finished: Option<i64>) -> String {
        let mut data = json!({
            "role": role, "agent": "build", "providerID": "anthropic", "modelID": "claude-sonnet-4",
            "model": {"providerID": "anthropic", "id": "claude-sonnet-4"},
            "time": {"created": created},
            "tokens": {"input": 3, "output": 13}
        });
        if let Some(at) = finished {
            data["time"]["completed"] = json!(at);
            data["finish"] = json!("stop");
        }
        data.to_string()
    }

    fn insert(&self, id: &str, role: &str, updated: i64, data: &str) {
        match self.layout {
            Layout::V1 => self.store.execute(
                "INSERT INTO message VALUES (?1,'chat',?2,?2,?3)",
                params![id, updated, data],
            ),
            Layout::V2 => self.store.execute(
                "INSERT INTO session_message VALUES (?1,'chat',?2,1,?3,?3,?4)",
                params![id, role, updated, data],
            ),
        }
        .unwrap();
    }

    /// A call that ended at `at`.
    fn call(&self, id: &str, at: i64) {
        self.insert(
            id,
            "assistant",
            at,
            &Self::data("assistant", at - 1, Some(at)),
        );
    }

    /// A call that OpenCode 2 has stored no tokens for, so it can't be recorded after
    /// a quiet hour.
    fn running_without_tokens(&self, id: &str, at: i64) {
        self.running(id, at);
        self.sql(&format!(
            "UPDATE t SET data=json_remove(data,'$.tokens') WHERE id='{id}'"
        ));
    }

    /// A call that began at `at` and still runs.
    fn running(&self, id: &str, at: i64) {
        self.insert(id, "assistant", at, &Self::data("assistant", at, None));
    }

    fn users(&self, name: &str, rows: i64, at: i64) {
        let data = Self::data("user", at, None);
        self.store.execute_batch("BEGIN").unwrap();
        for index in 0..rows {
            self.insert(&format!("{name}-{index}"), "user", at, &data);
        }
        self.store.execute_batch("COMMIT").unwrap();
    }

    /// Write the end of a call into its row, or turn another message into a call.
    fn finish(&self, id: &str, created: i64, at: i64) {
        self.sql(&format!(
            "UPDATE t SET time_updated={at},data='{}' WHERE id='{id}'",
            Self::data("assistant", created, Some(at))
        ));
        if self.layout == Layout::V2 {
            self.sql(&format!("UPDATE t SET type='assistant' WHERE id='{id}'"));
        }
    }

    /// Run `sql` in the store, in which ` t` stands for the table of messages.
    fn sql(&self, sql: &str) {
        let sql = sql.replace(" t ", &format!(" {} ", self.table()));
        self.store.execute_batch(&sql).unwrap();
    }

    fn read_in(&self, reader: &Follower, now: i64, mode: DrainMode) -> Outcome {
        reader
            .drain(&self.state, now, &STOP, mode, &ReadOptions::default())
            .unwrap()
    }

    fn full(&self, reader: &Follower, now: i64) -> Outcome {
        self.read_in(reader, now, DrainMode::Full)
    }

    fn fast(&self, reader: &Follower, now: i64) -> Outcome {
        self.read_in(reader, now, DrainMode::Fast)
    }

    /// Read on until nothing is unread, and return how many calls were new.
    fn read_all(&self, reader: &Follower, now: i64) -> usize {
        let mut recorded = 0;
        for _ in 0..10_000 {
            recorded += self.full(reader, now).recorded;
            if !reader.reads_on() {
                return recorded;
            }
        }
        panic!("the store was not read to its end");
    }

    fn ledger<T: rusqlite::types::FromSql>(&self, sql: &str) -> T {
        self.state
            .with_conn(|conn| {
                conn.query_row(sql, [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn recorded(&self) -> Vec<String> {
        let ids: String = self.ledger(
            "SELECT ifnull(group_concat(producer_ref,','),'')
             FROM (SELECT producer_ref FROM usage_event ORDER BY producer_ref)",
        );
        ids.split(',')
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .collect()
    }

    /// A counter that moves with every commit to the ledger.
    fn commits(&self) -> i64 {
        self.ledger("PRAGMA data_version")
    }

    fn position(&self) -> i64 {
        self.ledger("SELECT read_rowid FROM opencode_position")
    }

    fn ledger_sql(&self, sql: &str) {
        self.state
            .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
            .unwrap();
    }

    fn import_sweep_mark(&self, home: &StoreHome, rowid: i64, id: &str) {
        // Use the position left by migration 112; its test covers the legacy tables.
        self.ledger_sql("DELETE FROM opencode_position");
        self.state
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO opencode_position(source_key,store_path,layout,read_rowid,anchors,
                        open,look_from,look_through,reader_version,rewind_sleeping_tools)
                     VALUES(?1,?2,'opencode-2',?3,json_array(json_array(?3,?4)),'{}',0,0,1,1)",
                    params![home.source_key(), home.store_path(), rowid, id],
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
    }

    fn upgrade_pending(&self) -> bool {
        self.ledger("SELECT rewind_sleeping_tools FROM opencode_position")
    }
}

fn probe(reader: &Follower) -> Probe {
    reader.probe().unwrap()
}

/// Set small pages for the rest of a test.
struct Pages;

impl Pages {
    fn of(rows: usize, look_back: i64) -> Self {
        test_seam::set_page_limits(Some((rows, look_back)));
        Self
    }
}

impl Drop for Pages {
    fn drop(&mut self) {
        test_seam::set_page_limits(None);
    }
}

#[test]
fn opencode_2_upgrade_recovers_quiet_tools_in_user_and_declared_stores() {
    let _pages = Pages::of(400, 2_000);
    let old_rows = 5_000;
    let quiet_at = START - 2 * HOUR_MS;
    for home in [
        StoreHome::Runtime(super::opencode_v2_source::SOURCE_KEY),
        StoreHome::Declared {
            source_key: super::opencode_thalamus_source::SOURCE_KEY,
            store: "/declared/chat".into(),
        },
    ] {
        let world = World {
            state: super::thalamus_payer_join::test_state_without_payer_source(),
            ..World::new(Layout::V2)
        };
        let reader = || Follower::new(Layout::V2, Ok(world.path()), home.clone());

        world.call("already-recorded", START - MINUTE);
        assert_eq!(world.full(&reader(), START).recorded, 1);
        world.sql("DELETE FROM t WHERE id='already-recorded'");
        world.users("old", old_rows, START - 8 * DAY_MS);
        world.running_without_tokens("quiet-tool", quiet_at);
        world.call("already-recorded", START - MINUTE);
        world.users("tail", 2_100, START);
        world.sql("CREATE INDEX session_message_time_created_idx ON t (time_created)");
        let mark = old_rows + 2_102;
        world.import_sweep_mark(&home, mark, "tail-2099");

        let mut first = Follower::new(
            Layout::V2,
            Ok(world.folder.path().join("absent.db")),
            home.clone(),
        );
        assert!(world.full(&first, START).absent);
        first.save_position(&world.state).unwrap();
        assert!(world.upgrade_pending());
        first.retarget(world.path());

        world.ledger_sql(
            "CREATE TRIGGER refuse BEFORE INSERT ON opencode_position
             BEGIN SELECT RAISE(ABORT,'refuse first upgrade page'); END;",
        );
        let failed = first.drain(
            &world.state,
            START,
            &STOP,
            DrainMode::Full,
            &ReadOptions::default(),
        );
        assert!(matches!(failed, Err(SourceDrainError::Failed(reason))
            if reason.contains("refuse first upgrade page")));
        assert_eq!(world.position(), mark);
        assert!(world.upgrade_pending());
        world.ledger_sql("DROP TRIGGER refuse");

        let page = world.full(&first, START);
        assert_eq!((page.recorded, page.skipped_recorded), (0, 1), "{home:?}");
        assert_eq!(probe(&first).open, 1, "{home:?}");
        assert_eq!(world.position(), old_rows + 400);
        assert!(!world.upgrade_pending());
        assert!(page.cost.fullscan_steps < 100, "{:?}", page.cost);

        let restarted = reader();
        assert_eq!(world.full(&restarted, START).skipped_recorded, 0);
        assert_eq!(world.position(), old_rows + 800);
        assert_eq!(world.read_all(&restarted, START), 0);
        assert_eq!(
            probe(&restarted).look,
            (mark - 2_000, mark - 2_000, Some(START))
        );
        assert_eq!(probe(&restarted).open, 1);

        let completed = START + 10 * MINUTE;
        world.finish("quiet-tool", quiet_at, completed);
        assert_eq!(world.full(&restarted, completed + HOUR_MS).recorded, 1);
        assert_eq!(world.recorded(), ["already-recorded", "quiet-tool"]);

        // A settled restart doesn't need a time index and must not replay old calls.
        world.sql("DROP INDEX session_message_time_created_idx");
        let settled = reader();
        let idle = world.full(&settled, completed + HOUR_MS + 1);
        assert_eq!((idle.recorded, idle.skipped_recorded), (0, 0));
        assert_eq!(probe(&settled).read_rowid, mark);
        assert!(idle.cost.vm_steps < 2_000, "{:?}", idle.cost);
        assert_eq!(world.recorded(), ["already-recorded", "quiet-tool"]);
    }
}

#[test]
fn opencode_2_upgrade_without_a_time_index_pages_from_zero_only_once() {
    let _pages = Pages::of(5, 2_000);
    let world = World::new(Layout::V2);
    world.running_without_tokens("quiet-tool", START - 2 * HOUR_MS);
    world.users("tail", 10, START);
    world.import_sweep_mark(&StoreHome::Runtime(world.key()), 11, "tail-9");

    let first = world.reader();
    assert_eq!(world.full(&first, START).recorded, 0);
    assert_eq!(world.position(), 5);
    assert!(!world.upgrade_pending());
    assert_eq!(probe(&first).open, 1);

    let restarted = world.reader();
    assert_eq!(world.full(&restarted, START).recorded, 0);
    assert_eq!(world.position(), 10);
    assert_eq!(world.read_all(&restarted, START), 0);
    assert_eq!(world.position(), 11);
    assert_eq!(probe(&restarted).open, 1);
}

#[test]
fn a_store_is_read_once_and_a_start_goes_on_where_it_was() {
    for layout in BOTH {
        let _pages = Pages::of(100, 50);
        let world = World::new(layout);
        world.users("old", 950, START);
        world.call("first", START);
        let reader = world.reader();
        let mut pages = 0;
        let mut steps = 0;
        while pages == 0 || reader.reads_on() {
            // A restart after any page loses nothing and repeats no page.
            let read = if pages % 2 == 0 {
                world.full(&reader, START + 1)
            } else {
                reader.save_position(&world.state).unwrap();
                let restarted = world.reader();
                let read = world.full(&restarted, START + 1);
                restarted.save_position(&world.state).unwrap();
                world.full(&reader, START + 1);
                read
            };
            steps = read.cost.vm_steps;
            pages += 1;
            assert!(pages < 50);
        }
        assert_eq!(world.recorded(), ["first"], "{layout:?}");
        assert_eq!(probe(&reader).read_rowid, 951);
        reader.save_position(&world.state).unwrap();

        // Neither a start nor a new call depends on how large the store is.
        world.call("second", START + 2);
        let restarted = world.reader();
        let read = world.full(&restarted, START + 3);
        assert_eq!((read.recorded, read.skipped_recorded), (1, 0));
        assert!(
            read.cost.vm_steps < 400,
            "{} of {steps}",
            read.cost.vm_steps
        );
        assert!(!restarted.reads_on());
    }
}

/// A rebuild can move an earlier message without moving the newest one.
/// A quick read must not consume the change notice and leave the full tick blind.
#[test]
fn a_fast_read_sees_renumbering_below_an_unchanged_top() {
    for layout in BOTH {
        let world = World::new(layout);
        // The main file's metadata must not change and force a reopen at the
        // next full tick: that would hide the lost data-version notice.
        world
            .store
            .execute_batch("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0")
            .unwrap();
        world.users("old", 3, START);
        let reader = world.reader();
        world.full(&reader, START);
        world.sql("DELETE FROM t WHERE rowid=1");
        world.sql("UPDATE t SET rowid=1 WHERE rowid=2");
        world.call("new", START + 1);
        world.sql("UPDATE t SET rowid=2 WHERE id='new'");
        world.fast(&reader, START + 2);
        world.full(&reader, START + 3);
        assert_eq!(world.recorded(), ["new"], "{layout:?}");
    }
}

#[test]
fn an_idle_store_does_not_keep_a_second_look_in_the_future() {
    for layout in BOTH {
        let world = World::new(layout);
        world.users("old", 3, START);
        let reader = world.reader();
        world.full(&reader, START);
        let back = START - 100 * DAY_MS;
        world.full(&reader, back);
        assert_eq!(probe(&reader).look.2, Some(back), "{layout:?}");
    }
}

/// What each change to the store makes the reader read again. The numbers are the
/// calls that came back.
#[test]
fn only_what_changed_its_place_is_read_again() {
    for layout in BOTH {
        for (change, again) in [
            ("UPDATE t SET time_updated=time_updated+1", 0),
            ("DELETE FROM t WHERE rowid<=4", 0),
            // Ten calls stay below the deleted ones; the last 16 rows are anchors.
            ("DELETE FROM t WHERE rowid>30", 0),
            (
                "DELETE FROM t WHERE id='c1'; UPDATE t SET rowid=rowid-1",
                39,
            ),
            // The rows change their order, too.
            (
                "UPDATE t SET rowid=1000-rowid; UPDATE t SET rowid=rowid-959",
                40,
            ),
        ] {
            let world = World::new(layout);
            for index in 1..=40 {
                world.call(&format!("c{index}"), START + index);
            }
            let reader = world.reader();
            assert_eq!(world.read_all(&reader, START + 100), 40);
            world.sql(change);
            world.call("new", START + 200);
            let mut read = world.full(&reader, START + 201);
            while reader.reads_on() {
                let more = world.full(&reader, START + 201);
                read.recorded += more.recorded;
                read.skipped_recorded += more.skipped_recorded;
            }
            assert_eq!(
                (read.recorded, read.skipped_recorded),
                (1, again),
                "{layout:?}: {change}"
            );
            // The next read starts from the new place.
            world.call("later", START + 300);
            let read = world.full(&reader, START + 301);
            assert_eq!((read.recorded, read.skipped_recorded), (1, 0), "{change}");
        }
    }
}

/// SQLite gives the rowids of deleted rows at the top to the next new ones, which
/// then lie below the position.
#[test]
fn new_calls_with_the_rowids_of_deleted_ones_are_read() {
    for layout in BOTH {
        for pages in [1, 3] {
            let _limits = Pages::of(100, 50);
            let world = World::new(layout);
            world.users("history", 120, START);
            let reader = world.reader();
            world.read_all(&reader, START + 1);
            world.users("gone", pages * 90, START + 2);
            world.read_all(&reader, START + 3);

            world.sql("DELETE FROM t WHERE id LIKE 'gone%'");
            world.call("replacement", START + 4);
            world.users("more", 250, START + 5);
            let top: i64 = world
                .store
                .query_row(
                    &format!("SELECT rowid FROM {} WHERE id='replacement'", world.table()),
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(top, 121, "its rowid was read before");
            // The fast lane sees it, too.
            let mut recorded = 0;
            for tick in 0..5 {
                recorded += world.fast(&reader, START + 6 + tick).recorded;
            }
            assert_eq!(recorded, 1, "{layout:?}, {pages} pages");
            assert_eq!(probe(&reader).read_rowid, 371);
        }
    }
}

/// A copy is the same store, and a backup is the same store up to its end, whether
/// it is put into the same file or into a new one.
#[test]
fn a_copied_store_is_not_read_again_and_a_restored_one_from_its_end() {
    for layout in BOTH {
        for in_place in [true, false] {
            let world = World::new(layout);
            for index in 1..=30 {
                world.call(&format!("c{index}"), START + index);
            }
            let reader = world.reader();
            world.read_all(&reader, START + 40);
            let backup = world.folder.path().join("backup.db");
            world.sql(&format!("VACUUM INTO '{}'", backup.display()));

            let copy = world.folder.path().join("copy.db");
            std::fs::copy(&backup, &copy).unwrap();
            let copied = world.reader_of(copy);
            reader.save_position(&world.state).unwrap();
            let read = world.full(&copied, START + 41);
            assert_eq!((read.recorded, read.skipped_recorded), (0, 0));

            // Five more calls are recorded, and then lost with the restore.
            for index in 31..=35 {
                world.call(&format!("c{index}"), START + index);
            }
            assert_eq!(world.full(&reader, START + 50).recorded, 5);
            let World {
                layout,
                folder,
                mut store,
                state,
            } = world;
            let path = folder.path().join("opencode.db");
            if in_place {
                let source = Connection::open(&backup).unwrap();
                rusqlite::backup::Backup::new(&source, &mut store)
                    .unwrap()
                    .run_to_completion(1_000, std::time::Duration::ZERO, None)
                    .unwrap();
            } else {
                drop(store);
                std::fs::rename(&backup, &path).unwrap();
                store = Connection::open(&path).unwrap();
            }
            let world = World {
                layout,
                folder,
                store,
                state,
            };
            for index in 1..=7 {
                world.call(&format!("after{index}"), START + 60 + index);
            }
            let read = world.full(&reader, START + 70);
            assert_eq!(
                (read.recorded, read.skipped_recorded),
                (7, 0),
                "{layout:?}, in place: {in_place}"
            );
            assert_eq!(world.recorded().len(), 42);
        }
    }
}

#[test]
fn a_call_that_was_open_is_recorded_after_a_restart() {
    for layout in BOTH {
        let world = World::new(layout);
        world.running("slow", START);
        world.call("other", START + 1);
        let reader = world.reader();
        assert_eq!(world.full(&reader, START + 2).recorded, 1);
        drop(reader);
        world.finish("slow", START, START + 3);
        world.users("later", 10, START + 4);
        let restarted = world.reader();
        assert_eq!(world.full(&restarted, START + 5).recorded, 1);
        assert_eq!(world.recorded(), ["other", "slow"], "{layout:?}");
        assert_eq!(probe(&restarted).open, 0);
    }
}

/// A tool can outlive the one scheduled reread of its row. Once the reader
/// restarts, only the saved message ID can lead it back to the final counts.
#[test]
fn quiet_tools_survive_restart_even_after_the_second_look() {
    let world = World::new(Layout::V2);
    let reader = world.reader();
    world.users("initial", 1, START - MINUTE);
    world.read_all(&reader, START - MINUTE);
    let cases = [
        ("first", 5 * HOUR_MS + 24 * MINUTE),
        ("second", 10 * HOUR_MS + 19 * MINUTE),
        ("third", 12 * HOUR_MS + 45 * MINUTE),
    ];
    world.running_without_tokens("last", START);
    for (id, _) in cases {
        world.running_without_tokens(id, START);
    }
    world.users("later", 2_500, START + MINUTE);
    assert_eq!(world.read_all(&reader, START + 2 * MINUTE), 0);
    let finish = |id, at| {
        world.finish(id, START, at);
        world.sql(&format!(
            "UPDATE t SET data=json_set(data,'$.finish','tool-calls') WHERE id='{id}'"
        ));
    };
    for (id, age) in cases {
        let at = START + age;
        world.full(&reader, at - MINUTE);
        finish(id, at);
        assert_eq!(world.fast(&reader, at + 1).recorded, 0);
        assert_eq!(world.full(&reader, at + 30_000).recorded, 1);
    }
    assert_eq!(days_at_rest(&world, &reader, 1..=2), 0);
    assert_eq!(probe(&reader).look.0, world.position());
    reader.save_position(&world.state).unwrap();
    drop(reader);
    let restarted = world.reader();
    let end = START + 3 * DAY_MS;
    world.read_all(&restarted, end - MINUTE);
    assert_eq!(probe(&restarted).open, 1);
    finish("last", end);
    world.fast(&restarted, end + 1);
    assert_eq!(world.full(&restarted, end + HOUR_MS).recorded, 1);
    assert_eq!(world.recorded(), ["first", "last", "second", "third"]);
    assert_eq!(probe(&restarted).open, 0);
}

/// A chat that was restored from a backup brings its open call back.
#[test]
fn an_open_call_is_still_waited_for_when_its_row_was_gone_for_a_while() {
    for layout in BOTH {
        let world = World::new(layout);
        world.call("first", START);
        world.running("slow", START);
        world.call("top", START);
        let reader = world.reader();
        world.full(&reader, START + 1);
        world.sql("CREATE TABLE kept AS SELECT * FROM t WHERE id='slow'");
        world.sql("DELETE FROM t WHERE id='slow'");
        let gone = world.full(&reader, START + 2);
        assert!(!gone.multiplier_unread, "a deleted call holds up nothing");
        world.sql("INSERT INTO t SELECT * FROM kept");
        world.sql("UPDATE t SET rowid=2 WHERE id='slow'");
        world.finish("slow", START, START + 3);
        assert_eq!(world.full(&reader, START + 4).recorded, 1, "{layout:?}");
    }
}

/// How often an open call is looked up, by its age.
#[test]
fn an_open_call_is_looked_up_less_often_the_older_it_gets() {
    for layout in BOTH {
        let world = World::new(layout);
        world.running_without_tokens("slow", START);
        let reader = world.reader();
        world.full(&reader, START);
        // Whether the call is looked up after a commit.
        let looks = |now: i64, mode| {
            world.users(&format!("tick{now}{}", mode == DrainMode::Full), 1, now);
            assert!(world.read_in(&reader, now, mode).read);
            probe(&reader).not_looked_up == 0
        };
        let both = |now| (looks(now, DrainMode::Fast), looks(now, DrainMode::Full));
        assert_eq!(both(START + 10 * MINUTE), (true, true), "{layout:?}");
        // Once, the end of its quiet hour is a reason of its own to look.
        world.full(&reader, START + 2 * HOUR_MS - 1);
        assert_eq!(both(START + 2 * HOUR_MS), (false, true));
        world.full(&reader, START + 2 * DAY_MS);
        assert_eq!(both(START + 2 * DAY_MS + MINUTE), (false, false));
        assert_eq!(both(START + 2 * DAY_MS + 2 * HOUR_MS), (false, true));
        assert_eq!(probe(&reader).open, 1);
        world.finish("slow", START, START + 6 * DAY_MS);
        assert_eq!(world.read_all(&reader, START + 6 * DAY_MS + 1), 1);

        world.running_without_tokens("given-up", START + 7 * DAY_MS);
        world.read_all(&reader, START + 7 * DAY_MS);
        assert_eq!(probe(&reader).open, 1);
        world.users("last", 1, START + 14 * DAY_MS);
        world.read_all(&reader, START + 14 * DAY_MS);
        assert_eq!(probe(&reader).open, 0, "{layout:?}");
    }
}

/// OpenCode writes the tokens of a step only when it ends, and a tool of it can run
/// for hours. The multiplier doesn't wait for such a call.
#[test]
fn a_call_that_ends_after_hours_of_silence_is_recorded() {
    for layout in BOTH {
        let world = World::new(layout);
        world.running_without_tokens("tool", START);
        let reader = world.reader();
        let running = world.full(&reader, START + MINUTE);
        assert_eq!(
            (
                running.multiplier_unread,
                running.multiplier_covered_through_ms
            ),
            (true, Some(START - 1))
        );
        // Nobody writes to the store, so only the time shows that it is quiet.
        let now = START + QUIET_WINDOW;
        let quiet = world.fast(&reader, now);
        assert_eq!(
            (quiet.multiplier_unread, quiet.multiplier_covered_through_ms),
            (false, Some(now)),
            "{layout:?}"
        );
        world.finish("tool", START, START + 5 * HOUR_MS);
        assert_eq!(world.full(&reader, START + 5 * HOUR_MS + 1).recorded, 1);
    }
}

/// The fast lane reads the commit that ends an old call, but leaves the call to the
/// full tick. That one has no new commit to notice.
#[test]
fn an_old_calls_end_is_not_lost_between_the_lanes() {
    for layout in BOTH {
        for (age, wait) in [(5 * HOUR_MS, 0), (30 * HOUR_MS, HOUR_MS)] {
            let world = World::new(layout);
            world.running_without_tokens("tool", START);
            let reader = world.reader();
            let now = START + age;
            world.full(&reader, now);
            world.finish("tool", START, now + 1);
            assert_eq!(world.fast(&reader, now + 2).recorded, 0);
            assert_eq!(
                world.full(&reader, now + 3).recorded,
                usize::from(wait == 0)
            );
            let later = world.full(&reader, now + wait + 4).recorded;
            assert_eq!(later, usize::from(wait > 0), "{layout:?}, {age}");
            assert_eq!(world.recorded(), ["tool"]);
        }
    }
}

/// Only OpenCode 2 stores tokens before a call ends. After a quiet hour nobody will
/// write more of them, and no commit says so.
#[test]
fn a_quiet_call_with_tokens_is_recorded_in_the_fast_lane() {
    let world = World::new(Layout::V2);
    world.running("dead", START);
    let reader = world.reader();
    world.full(&reader, START);
    assert_eq!(world.fast(&reader, START + QUIET_WINDOW - 1).recorded, 0);
    assert_eq!(world.fast(&reader, START + QUIET_WINDOW).recorded, 1);
    assert_eq!(probe(&reader).open, 0);
}

/// Reads of a store at rest: one a day on full ticks, and two in the fast lane
/// between them. Returns what the second looks found.
fn days_at_rest(world: &World, reader: &Follower, days: std::ops::RangeInclusive<i64>) -> usize {
    let mut recorded = 0;
    for day in days {
        recorded += world.read_all(reader, START + day * DAY_MS);
        recorded += world.fast(reader, START + day * DAY_MS + HOUR_MS).recorded;
    }
    recorded
}

/// A row that becomes a call after it was read leaves no trace that new rows or open
/// calls show.
#[test]
fn the_second_look_finds_what_the_first_read_missed_and_says_so() {
    for layout in BOTH {
        for restart in [false, true] {
            let _pages = Pages::of(7, 10);
            test_seam::take_faults();
            let world = World::new(layout);
            world.call("before", START);
            world.running_without_tokens("running", START);
            let mut reader = world.reader();
            world.read_all(&reader, START);
            assert_eq!(days_at_rest(&world, &reader, 1..=2), 0);

            let at = START + 2 * DAY_MS + 2 * HOUR_MS;
            world.users("later", 30, at);
            world.call("ordinary", at);
            world.running_without_tokens("known", at);
            world.read_all(&reader, at);
            world.finish("later-3", at, at + 1);
            world.finish("later-20", at, at + 2);
            world.finish("known", at, at + 3);
            assert_eq!(world.read_all(&reader, at + 4), 1, "only the known one");
            assert!(test_seam::take_faults().is_empty());
            if restart {
                reader.save_position(&world.state).unwrap();
                reader = world.reader();
            }
            // The look of the third day covers what was read before the second.
            assert_eq!(days_at_rest(&world, &reader, 3..=3), 0);
            assert_eq!(days_at_rest(&world, &reader, 4..=4), 2, "{layout:?}");
            // Neither a recorded call nor one that was open is a fault.
            assert_eq!(test_seam::take_faults(), [(2, "later-3".to_owned())]);

            // Nothing is looked at a third time.
            world.finish("later-7", at, at + 5);
            assert_eq!(days_at_rest(&world, &reader, 5..=8), 0);
            assert!(test_seam::take_faults().is_empty());
        }
    }
}

/// Every row that is read gets its second look one to two days later, however the
/// reads and the days fall together.
#[test]
fn every_row_gets_one_second_look_within_two_days() {
    for layout in BOTH {
        let _pages = Pages::of(5, 0);
        let world = World::new(layout);
        world.users("first", 3, START);
        let reader = world.reader();
        world.read_all(&reader, START);
        let mut looked_through = 3;
        let mut read_at = std::collections::BTreeMap::new();
        for hour in 1..200 {
            let now = START + hour * HOUR_MS;
            world.users(&format!("h{hour}"), hour % 4, now);
            world.read_all(&reader, now);
            let probe = probe(&reader);
            for rowid in 4..=probe.read_rowid {
                read_at.entry(rowid).or_insert(now);
            }
            let (from, through, at) = probe.look;
            if at == Some(now) {
                for rowid in looked_through + 1..=from {
                    let age = now - read_at[&rowid];
                    assert!((DAY_MS..=2 * DAY_MS).contains(&age), "{rowid}: {age}");
                }
                assert!(from >= looked_through, "no row twice");
                looked_through = from;
                assert_eq!(through, probe.read_rowid);
            }
        }
        assert!(looked_through > 200, "{layout:?}: {looked_through}");
    }
}

/// The rows that OpenCode wrote while a long first read ran can have changed since.
#[test]
fn the_newest_rows_of_a_first_read_get_a_second_look() {
    for layout in BOTH {
        let _pages = Pages::of(100, 20);
        let world = World::new(layout);
        world.users("old", 50, START);
        let reader = world.reader();
        world.read_all(&reader, START);
        assert_eq!(probe(&reader).look, (30, 30, Some(START)));
        world.finish("old-10", START, START + 1);
        world.finish("old-45", START, START + 1);
        assert_eq!(days_at_rest(&world, &reader, 1..=5), 1, "{layout:?}");
        assert_eq!(world.recorded(), ["old-45"]);
    }
}

#[test]
fn a_clock_that_was_set_back_delays_the_look_and_an_open_call_by_a_day_at_most() {
    for layout in BOTH {
        let _pages = Pages::of(100, 0);
        let world = World::new(layout);
        world.call("first", START);
        let reader = world.reader();
        world.read_all(&reader, START);
        world.users("later", 3, START);
        world.running("ahead", START);
        world.read_all(&reader, START);
        world.finish("later-1", START, START);

        let back = START - 100 * DAY_MS;
        assert_eq!(world.read_all(&reader, back), 0);
        let mut recorded = 0;
        for hour in 1..=49 {
            recorded += world.read_all(&reader, back + hour * HOUR_MS);
            recorded += world.fast(&reader, back + hour * HOUR_MS + MINUTE).recorded;
            if hour == 25 {
                // The clock says a day later that the call has been quiet.
                let ahead = usize::from(layout == Layout::V2);
                assert_eq!(recorded, ahead, "{layout:?}");
                assert_eq!(probe(&reader).flights, 0);
            }
        }
        let calls = if layout == Layout::V1 { 1 } else { 2 };
        assert_eq!(recorded, calls, "{layout:?}");
    }
}

/// What the source's row promises to the multiplier.
#[test]
fn coverage_ends_before_a_running_call_and_at_nothing_while_rows_are_unread() {
    for layout in BOTH {
        let _pages = Pages::of(3, 0);
        let world = World::new(layout);
        world.call("first", START);
        let reader = world.reader();
        let promised = || -> Option<i64> {
            world.ledger(&format!(
                "SELECT CASE WHEN pending_unknown THEN multiplier_covered_through_ms
                        ELSE last_success_ms END
                 FROM source_runtime WHERE source_key='{}'",
                world.key()
            ))
        };
        world.full(&reader, START + 10);
        assert_eq!(promised(), Some(START + 10), "{layout:?}");

        // Both lanes hold the promise back at once when a running call began before.
        world.running("late", START + 5);
        world.fast(&reader, START + 20);
        assert_eq!(promised(), Some(START + 4));
        world.running("early", START + 2);
        world.full(&reader, START + 30);
        assert_eq!(promised(), Some(START + 1));
        world.finish("early", START + 2, START + 31);
        world.full(&reader, START + 40);
        assert_eq!(promised(), Some(START + 4));
        world.finish("late", START + 5, START + 41);

        // More rows than a page: one of them can carry any old time.
        world.users("many", 7, START + 42);
        world.fast(&reader, START + 50);
        assert_eq!(promised(), None);
        world.read_all(&reader, START + 60);
        assert_eq!(promised(), Some(START + 60));

        // A start knows from the position that a call was running.
        world.running("open", START + 70);
        world.full(&reader, START + 80);
        reader.save_position(&world.state).unwrap();
        world.full(&world.reader(), START + 90);
        assert_eq!(promised(), Some(START + 69));
    }
}

/// A call without a start time could have begun at any time.
#[test]
fn a_running_call_without_a_start_time_leaves_no_coverage() {
    for layout in BOTH {
        let world = World::new(layout);
        world.running("undated", START);
        world.sql("UPDATE t SET data=json_remove(data,'$.time.created')");
        let read = world.full(&world.reader(), START + 1);
        assert_eq!(read.multiplier_covered_through_ms, None, "{layout:?}");
        assert!(read.multiplier_unread);
    }
}

/// The oldest open calls go when there are too many. One that still ran has no
/// coverage and no lookup until the second look has found it again.
#[test]
fn a_running_call_beyond_the_limit_is_found_by_the_second_look() {
    for layout in BOTH {
        for restart in [false, true] {
            test_seam::take_faults();
            let _pages = Pages::of(OPEN_CAP * 2, 0);
            let world = World::new(layout);
            world.users("old", 5, START);
            let mut reader = world.reader();
            world.read_all(&reader, START);
            world.store.execute_batch("BEGIN").unwrap();
            for index in 0..=i64::try_from(OPEN_CAP).unwrap() {
                world.running(&format!("r{index:05}"), START + index);
            }
            world.store.execute_batch("COMMIT").unwrap();
            world.sql("UPDATE t SET data=json_remove(data,'$.tokens') WHERE id LIKE 'r%'");
            let read = world.full(&reader, START + 10 * MINUTE);
            assert_eq!(probe(&reader).open, OPEN_CAP);
            assert_eq!(read.multiplier_covered_through_ms, None);
            world.finish("r00000", START, START + 11 * MINUTE);
            world.sql("DELETE FROM t WHERE id>'r00000' AND id<'r04000'");
            if restart {
                reader.save_position(&world.state).unwrap();
                reader = world.reader();
            }
            let read = world.full(&reader, START + 12 * MINUTE);
            assert_eq!(
                (read.recorded, read.multiplier_covered_through_ms),
                (0, None)
            );
            assert_eq!(days_at_rest(&world, &reader, 1..=3), 1, "{layout:?}");
            assert_eq!(test_seam::take_faults(), [(1, "r00000".to_owned())]);
            let read = world.full(&reader, START + 4 * DAY_MS);
            assert!(
                read.multiplier_covered_through_ms.is_some(),
                "{layout:?} {restart}"
            );
        }
    }
}

/// When nothing was recorded, the position is saved after 2,000 rows or ten minutes,
/// and before the program stops.
#[test]
fn the_position_is_saved_with_the_calls_and_seldom_without_them() {
    for layout in BOTH {
        let world = World::new(layout);
        world.call("first", START);
        let reader = world.reader();
        world.full(&reader, START);
        assert_eq!(world.position(), 1);

        world.users("few", 100, START + 1);
        world.fast(&reader, START + 2);
        assert_eq!((world.position(), probe(&reader).read_rowid), (1, 101));
        world.fast(&reader, START + 10 * MINUTE);
        assert_eq!(world.position(), 101, "{layout:?}");

        world.users("many", 2_000, START + 11 * MINUTE);
        world.fast(&reader, START + 11 * MINUTE);
        assert_eq!(world.position(), 2_101);

        world.users("last", 5, START + 12 * MINUTE);
        world.fast(&reader, START + 12 * MINUTE);
        assert_eq!(world.position(), 2_101);
        reader.save_position(&world.state).unwrap();
        assert_eq!(world.position(), 2_106);
    }
}

/// A connection sees through SQLite's data version that nobody wrote.
#[test]
fn a_store_that_nobody_wrote_to_is_not_read_and_nothing_is_committed() {
    for layout in BOTH {
        let world = World::new(layout);
        world.call("first", START);
        world.running("running", START);
        let reader = world.reader();
        world.full(&reader, START);
        reader.save_position(&world.state).unwrap();
        let commits = world.commits();
        read_io::reset_counts();
        for tick in 1..20 {
            let idle = world.fast(&reader, START + tick * 2_000);
            assert_eq!(idle.recorded, 0);
            if cfg!(unix) {
                assert!(!idle.read, "{layout:?}");
                assert_eq!(idle.cost.vm_steps, 0);
            }
        }
        if cfg!(unix) {
            assert_eq!(read_io::counts().connection_opens, 0);
        }
        // Rows without a call are read, and still commit nothing.
        world.users("chat", 3, START + 50_000);
        assert!(world.fast(&reader, START + 60_000).read);
        assert_eq!(world.commits(), commits, "{layout:?}");
    }
}

/// A higher version in the program reads the store once more. What was open stays
/// known, so an open call of a deleted row range isn't lost with it.
#[test]
fn a_position_of_an_older_reader_version_starts_over() {
    for layout in BOTH {
        let world = World::new(layout);
        world.call("first", START);
        world.running("open", START);
        let reader = world.reader();
        world.full(&reader, START);
        reader.save_position(&world.state).unwrap();
        world
            .state
            .ordered_write(|tx| {
                tx.execute(
                    "UPDATE opencode_position SET reader_version=reader_version-1",
                    [],
                )
                .map(|_| ((), true))
                .map_err(|error| error.to_string())
            })
            .unwrap();
        let restarted = world.reader();
        let read = world.full(&restarted, START + 1);
        assert_eq!((read.recorded, read.skipped_recorded), (0, 1), "{layout:?}");
        assert_eq!(probe(&restarted).open, 1);
        let version: i64 = world.ledger("SELECT reader_version FROM opencode_position");
        assert_eq!(version, 1);
    }
}

/// A disk that was away for a while, or a store that the user deleted.
#[test]
fn a_store_that_comes_back_is_read_on_and_a_new_one_from_its_start() {
    for layout in BOTH {
        let mut world = World::new(layout);
        world.call("first", START);
        let reader = world.reader();
        world.full(&reader, START);
        let away = world.take_away(&reader);
        assert!(world.full(&reader, START + 1).absent);
        assert!(!reader.reads_on());
        assert!(world.fast(&reader, START + 2).absent);

        let other = World::create(&world.path());
        let read = world.full(&reader, START + 3);
        assert_eq!((read.recorded, read.absent), (0, false), "{layout:?}");
        drop(other);
        #[cfg(windows)]
        reader.let_go();
        std::fs::remove_file(world.path()).unwrap();
        world.bring_back(&away);
        let read = world.full(&reader, START + 4);
        assert_eq!((read.recorded, read.skipped_recorded), (0, 1));
    }
}

/// A source that is switched off, or whose store is away, loses its health row. The
/// position isn't part of that row, so the store is read on when it comes back.
#[test]
fn a_source_without_its_health_row_still_knows_what_it_read() {
    for layout in BOTH {
        for store_away in [false, true] {
            let mut world = World::new(layout);
            for index in 1..=20 {
                world.call(&format!("c{index}"), START + index);
            }
            world.running("open", START + 21);
            let reader = world.reader();
            assert_eq!(world.full(&reader, START + 30).recorded, 20);
            super::harness_drain::remove_runtime_row(&world.state, world.key()).unwrap();
            if store_away {
                let away = world.take_away(&reader);
                assert!(world.full(&world.reader(), START + 40).absent);
                world.bring_back(&away);
            }
            world.finish("open", START + 21, START + 41);
            let read = world.full(&world.reader(), START + 50);
            assert_eq!(
                (read.recorded, read.skipped_recorded),
                (1, 0),
                "{layout:?}, store away: {store_away}"
            );
        }
    }
}

/// A page reads for half a second at most, so that OpenCode's write-ahead log can
/// be reset between pages.
#[test]
fn a_page_ends_by_time_and_the_next_one_goes_on() {
    for layout in BOTH {
        let world = World::new(layout);
        world.users("chat", 40, START);
        test_seam::set_read_time(std::time::Duration::from_millis(100));
        let reader = world.reader();
        world.full(&reader, START);
        test_seam::set_read_time(std::time::Duration::ZERO);
        assert_eq!(probe(&reader).read_rowid, 5, "{layout:?}");
        assert!(reader.reads_on());
        world.read_all(&reader, START);
        assert_eq!(probe(&reader).read_rowid, 40);
    }
}

/// The whole look rereads every row, also one that the second look has passed, and
/// starts over with the rows when the store is another one.
#[test]
fn a_whole_look_reads_every_row_that_was_there_when_it_was_wanted() {
    for layout in BOTH {
        for replaced in [false, true] {
            let _pages = Pages::of(10, 0);
            test_seam::take_faults();
            let world = World::new(layout);
            world.users("old", 35, START);
            let reader = world.reader();
            world.read_all(&reader, START);
            world.finish("old-2", START, START + 1);
            reader.want_whole_look();
            assert!(!reader.is_at_rest());
            world.full(&reader, START + 2);
            if replaced {
                world.sql("UPDATE t SET id='new-'||id");
                world.finish("new-old-30", START, START + 3);
            }
            let mut pages = 0;
            while !reader.is_at_rest() {
                assert!(reader.reads_on());
                world.full(&reader, START + 4);
                pages += 1;
                assert!(pages < 20);
            }
            let expected: &[&str] = if replaced {
                &["new-old-2", "new-old-30", "old-2"]
            } else {
                &["old-2"]
            };
            assert_eq!(world.recorded(), expected, "{layout:?}");
            assert!(
                test_seam::take_faults().is_empty(),
                "it warns about nothing"
            );
        }
    }
}

/// What a read found is adopted only with the ledger's commit.
#[test]
fn a_failed_commit_leaves_the_calls_to_the_next_read() {
    for layout in BOTH {
        let world = World::new(layout);
        world.call("first", START);
        let reader = world.reader();
        let trigger = |sql: &str| {
            world
                .state
                .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
                .unwrap();
        };
        trigger(
            "CREATE TRIGGER refuse BEFORE INSERT ON usage_event
             BEGIN SELECT RAISE(ABORT,'refused'); END;",
        );
        let options = ReadOptions::default();
        let failed = reader.drain(&world.state, START, &STOP, DrainMode::Full, &options);
        assert!(
            matches!(failed, Err(SourceDrainError::Failed(_))),
            "{layout:?}"
        );
        trigger("DROP TRIGGER refuse");
        assert_eq!(world.full(&reader, START + 1).recorded, 1);
    }
}
