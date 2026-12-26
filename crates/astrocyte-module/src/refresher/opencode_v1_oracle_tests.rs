//! Compares two OpenCode 1 readers over one random store. One follows it from its
//! saved position, a few rows at a time. The other forgets its position before every
//! drain and reads every row, so it says what a store holds. Whenever the follower
//! has read everything, both must have recorded the same calls and evidence.
//!
//! The follower may miss only what was deleted before it could read it.
//!
//! A failure names the seed. `ASTROCYTE_V1_ORACLE_SEEDS=first..end` replaces
//! the default range.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

use super::super::opencode_follow::test_seam;
use super::*;
use crate::state::test_state;
use rusqlite::{params, Connection};

const DEFAULT_SEEDS: std::ops::Range<u64> = 0..40;
const T0: i64 = 1_800_000_000_000;
const MINUTE: i64 = 60_000;
static STOP: AtomicBool = AtomicBool::new(false);

const TABLE: &str = "(id TEXT PRIMARY KEY, session_id TEXT NOT NULL, time_created INTEGER NOT NULL,
    time_updated INTEGER NOT NULL, data TEXT NOT NULL)";

struct Rng(u64);

impl Rng {
    /// SplitMix64.
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }
    fn below(&mut self, bound: i64) -> i64 {
        i64::try_from(self.next() % u64::try_from(bound).unwrap()).unwrap()
    }
    fn one_in(&mut self, bound: i64) -> bool {
        self.below(bound) == 0
    }
}

struct Reader {
    state: SharedState,
    source: OpenCodeSource,
}

/// The calls and the evidence that a reader recorded.
#[derive(Debug, Default, PartialEq, Eq)]
struct Ledger {
    /// Each call with its token counts. Which copy of a forked call is recorded
    /// depends on which was read first, so all copies go by the original's ID.
    calls: BTreeSet<(String, String, i64, i64)>,
    evidence: BTreeSet<String>,
}

struct World {
    seed: u64,
    rng: Rng,
    now: i64,
    ids: u32,
    path: PathBuf,
    store: Connection,
    following: Reader,
    scanning: Reader,
    history: Vec<String>,
    /// Rows deleted before the follower had read them.
    missed: BTreeSet<String>,
    /// Calls that ended after more than a week.
    given_up: BTreeSet<String>,
    /// Calls that ran for more than a day, which are only looked up every hour, and
    /// until when they can be missing.
    late: BTreeMap<String, i64>,
    /// The calls that ended while the follower watched.
    finished: BTreeSet<String>,
    /// Calls whose tokens were rewritten after they had ended, or that ended twice.
    /// The two readers can have read different ones.
    rewritten: BTreeSet<String>,
    /// The program ends after every drain, always without saving its position.
    restarts_always: bool,
    /// An older copy of the store.
    backup: Option<PathBuf>,
    /// Draws the events of `change_file`, so that they don't change the rest.
    file_rng: Rng,
    _temp: tempfile::TempDir,
}

impl World {
    fn new(seed: u64) -> Self {
        let mut rng = Rng(seed);
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("opencode.db");
        let store = Connection::open(&path).unwrap();
        store
            .execute_batch(&format!(
                "PRAGMA synchronous=OFF;
                 CREATE TABLE message {TABLE};
                 CREATE TABLE session (id TEXT PRIMARY KEY, time_created INTEGER);"
            ))
            .unwrap();
        // This draw once chose how often the store was read.
        let _ = rng.one_in(2);
        let reader = || Reader {
            state: test_state(),
            source: OpenCodeSource::at(&path),
        };
        let mut world = Self {
            seed,
            rng,
            now: T0 - 40 * 24 * 60 * MINUTE,
            ids: 0,
            following: reader(),
            scanning: reader(),
            path,
            store,
            history: Vec::new(),
            missed: BTreeSet::new(),
            given_up: BTreeSet::new(),
            late: BTreeMap::new(),
            finished: BTreeSet::new(),
            rewritten: BTreeSet::new(),
            restarts_always: seed % 5 == 4,
            backup: None,
            file_rng: Rng(!seed),
            _temp: temp,
        };
        for _ in 0..8 + world.rng.below(12) {
            world.session(world.now);
            world.now += world.rng.below(60) * MINUTE;
        }
        world.now = T0;
        world
    }

    fn note(&mut self, text: impl Into<String>) {
        self.history
            .push(format!("{}: {}", self.now - T0, text.into()));
    }

    fn id(&mut self, prefix: &str) -> String {
        self.ids += 1;
        // The order of ids differs from the order of writes.
        format!("{prefix}{:03}-{}", self.rng.below(1_000), self.ids)
    }

    fn insert(&mut self, session: &str, created: i64, updated: i64) {
        let (kind, data) = match self.rng.below(20) {
            0..=9 => ("done", self.payload(created, true)),
            10..=12 => ("open", self.payload(created, false)),
            13 => ("bad", "{\"role\":\"assistant\"".to_string()),
            _ => ("user", "{\"role\":\"user\"}".to_string()),
        };
        let id = self.id(kind);
        self.insert_row(&id, session, created, updated, &data);
        if self.rng.one_in(40) {
            let id = self.id("badtime");
            self.insert_row(&id, session, created, "soon", &data);
        }
    }

    fn insert_row(
        &self,
        id: &str,
        session: &str,
        created: i64,
        updated: impl rusqlite::ToSql,
        data: &str,
    ) {
        self.store
            .execute(
                "INSERT INTO message VALUES (?1,?2,?3,?4,?5)",
                params![id, session, created, updated, data],
            )
            .unwrap();
    }

    fn payload(&mut self, created: i64, done: bool) -> String {
        let mut value = serde_json::json!({
            "role":"assistant","agent":"build","modelID":"claude-sonnet-4",
            "providerID":"anthropic","path":{"root":"/work"},
            "time":{"created":created},
            "tokens":{"input":0,"output":0},
        });
        if done {
            value["time"]["completed"] = serde_json::json!(created + 1);
            value["finish"] = serde_json::json!("stop");
            value["tokens"]["input"] = serde_json::json!(1 + self.rng.below(1_000));
        }
        value.to_string()
    }

    /// A session of up to twelve messages, many with equal update times.
    fn session(&mut self, created: i64) {
        let session = self.id("session");
        self.store
            .execute(
                "INSERT INTO session VALUES (?1,?2)",
                params![session, created],
            )
            .unwrap();
        let mut at = created;
        for _ in 0..1 + self.rng.below(12) {
            self.insert(&session, at, at);
            at += self.rng.below(3) * self.rng.below(5_000);
        }
        self.now = self.now.max(at);
    }

    /// The time a writer stores: taken before it waited for the write lock.
    fn write_time(&mut self) -> i64 {
        self.now - self.rng.below(2) * self.rng.below(5_000)
    }

    fn pick(&mut self, condition: &str) -> Option<(String, String)> {
        let rows: Vec<(String, String)> = self
            .store
            .prepare(&format!(
                "SELECT id,session_id FROM message
                 WHERE id NOT LIKE 'badtime%' AND {condition} ORDER BY rowid"
            ))
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        (!rows.is_empty()).then(|| {
            let index = self.rng.below(i64::try_from(rows.len()).unwrap());
            rows[usize::try_from(index).unwrap()].clone()
        })
    }

    fn delete_session(&mut self, session: &str) {
        self.note(format!("delete {session}"));
        self.miss_unread(&format!("session_id='{session}'"));
        self.store
            .execute(
                "DELETE FROM message WHERE session_id=?1 AND id NOT LIKE 'badtime%'",
                [session],
            )
            .unwrap();
    }

    fn mutate(&mut self) {
        let at = self.write_time();
        match self.rng.below(16) {
            0..=3 => {
                let Some((_, session)) = self.pick("1") else {
                    return;
                };
                self.note(format!("append to {session}"));
                for _ in 0..1 + self.rng.below(6) {
                    self.insert(&session, at, at);
                }
            }
            4..=6 => {
                let Some((id, _)) = self.pick("id LIKE 'open%'") else {
                    return;
                };
                self.note(format!("finish {id}"));
                self.missed.remove(&id);
                if !self.finished.insert(id.clone()) {
                    // A restored backup had let it run again.
                    self.rewritten.insert(id.clone());
                }
                let began: i64 = self
                    .store
                    .query_row(
                        "SELECT time_updated FROM message WHERE id=?1",
                        [&id],
                        |row| row.get(0),
                    )
                    .unwrap();
                let hour = 60 * MINUTE;
                if self.now - began >= 6 * 24 * hour {
                    // Nobody waits for a call for longer than a week. If it ends
                    // after all, only a second look can find it.
                    self.given_up.insert(id.clone());
                } else if self.now - began >= 23 * hour {
                    self.late.insert(id.clone(), self.now + hour);
                }
                let data = self.payload(at, true);
                self.store
                    .execute(
                        "UPDATE message SET data=?2,time_updated=?3 WHERE id=?1",
                        params![id, data, at],
                    )
                    .unwrap();
            }
            7 | 8 => {
                let Some((id, _)) = self.pick("id LIKE 'done%'") else {
                    return;
                };
                let rewritten = self.rng.one_in(3);
                self.note(format!("touch {id}, tokens rewritten: {rewritten}"));
                if rewritten {
                    self.rewritten.insert(original(&id));
                }
                self.store
                    .execute(
                        "UPDATE message SET time_updated=?2,data=CASE WHEN ?3
                         THEN json_set(data,'$.tokens.input',7777) ELSE data END WHERE id=?1",
                        params![id, at, rewritten],
                    )
                    .unwrap();
            }
            9 => {
                if let Some((id, _)) = self.pick("1") {
                    self.note(format!("delete {id}"));
                    self.miss_unread(&format!("id='{id}'"));
                    self.store
                        .execute("DELETE FROM message WHERE id=?1", [id])
                        .unwrap();
                }
            }
            10 => {
                let end = ["1", "time_created=(SELECT MIN(time_created) FROM message)"]
                    [usize::try_from(self.rng.below(2)).unwrap()];
                if let Some((_, session)) = self.pick(end) {
                    self.delete_session(&session);
                }
            }
            11 => {
                // The next append reuses the deleted rowids.
                if let Some((_, session)) = self.pick("rowid>(SELECT MAX(rowid)-3 FROM message)") {
                    self.delete_session(&session);
                }
                self.session(at);
            }
            12 => {
                let old = self.now - self.rng.below(60 * 24 * 60) * MINUTE;
                self.note(format!("import a session of {}", old - T0));
                self.session(old);
            }
            13 => self.fork(at),
            14 => {
                self.note("rebuild the table, which renumbers its rows");
                self.store
                    .execute_batch(&format!(
                        "BEGIN; CREATE TABLE rebuilt {TABLE};
                         INSERT INTO rebuilt SELECT * FROM message ORDER BY id;
                         DROP TABLE message; ALTER TABLE rebuilt RENAME TO message; COMMIT;"
                    ))
                    .unwrap();
            }
            _ => {
                self.note("vacuum");
                self.store.execute_batch("VACUUM").unwrap();
            }
        }
    }

    fn fork(&mut self, at: i64) {
        let Some((_, original)) = self.pick("id LIKE 'done%'") else {
            return;
        };
        let session = self.id("session");
        self.note(format!("fork {original} to {session}"));
        self.store
            .execute("INSERT INTO session VALUES (?1,?2)", params![session, at])
            .unwrap();
        self.store
            .execute(
                "INSERT INTO message SELECT id||'-in-'||?2,?2,time_created,?3,data FROM message
                 WHERE session_id=?1 AND id LIKE 'done%'",
                params![original, session, at],
            )
            .unwrap();
    }

    /// Note the rows that `condition` names and that the follower has not recorded.
    fn miss_unread(&mut self, condition: &str) {
        let recorded = ledger(&self.following.state);
        let ids: Vec<String> = self
            .store
            .prepare(&format!("SELECT id FROM message WHERE {condition}"))
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        for id in ids {
            let original = original(&id);
            if !recorded.calls.iter().any(|(call, ..)| *call == original) {
                self.missed.insert(original);
            }
            if !recorded.evidence.contains(&id) {
                self.missed.insert(id);
            }
        }
    }

    /// Put another file in the store's place: a copy of it, or an older copy of it,
    /// into the same file or as a new one. Or give its rows the opposite order.
    fn change_file(&mut self) {
        // The follower's open connection can still read a file that is replaced here.
        self.scan();
        let folder = self.path.parent().unwrap().to_path_buf();
        let copy_to = |store: &Connection, name: &str| {
            let copy = folder.join(name);
            let _ = std::fs::remove_file(&copy);
            store
                .execute("VACUUM INTO ?1", [copy.to_str().unwrap()])
                .unwrap();
            copy
        };
        match self.file_rng.below(5) {
            0 => {
                self.note("back the store up");
                self.backup = Some(copy_to(&self.store, "backup.db"));
            }
            1 => {
                self.note("copy the store to a new file");
                let copy = copy_to(&self.store, "copy.db");
                self.replace_file(&copy);
            }
            kind @ (2 | 3) => {
                let Some(backup) = self.backup.clone() else {
                    return;
                };
                self.note(format!(
                    "restore the backup, into a new file: {}",
                    kind == 3
                ));
                // What came after the backup is deleted, and a call that has ended
                // since runs again.
                let gone_before = self.missed.clone();
                self.miss_unread("1");
                let copy = folder.join("restored.db");
                std::fs::copy(&backup, &copy).unwrap();
                if kind == 3 {
                    self.replace_file(&copy);
                } else {
                    let source = Connection::open(&copy).unwrap();
                    rusqlite::backup::Backup::new(&source, &mut self.store)
                        .unwrap()
                        .run_to_completion(100, std::time::Duration::ZERO, None)
                        .unwrap();
                }
                // A row that comes back below the position and wasn't there when the
                // rows around it were read is not read either: nothing shows it.
                let missed = std::mem::take(&mut self.missed);
                self.missed = missed
                    .into_iter()
                    .filter(|id| gone_before.contains(id) || !self.is_final(id))
                    .collect();
            }
            _ => {
                self.note("turn the order of the rows around");
                self.store
                    .execute_batch(&format!(
                        "BEGIN; CREATE TABLE turned {TABLE};
                         INSERT INTO turned SELECT * FROM message ORDER BY rowid DESC;
                         DROP TABLE message; ALTER TABLE turned RENAME TO message; COMMIT;"
                    ))
                    .unwrap();
            }
        }
    }

    /// Whether the store has the row, and in the state in which it is recorded.
    fn is_final(&self, id: &str) -> bool {
        self.store
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM message WHERE id=?1
                   AND CASE WHEN json_valid(data) THEN json_extract(data,'$.finish') IS NOT NULL
                       ELSE 1 END)",
                [id],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn replace_file(&mut self, file: &std::path::Path) {
        // Windows doesn't replace an open file.
        self.store = Connection::open_in_memory().unwrap();
        std::fs::rename(file, &self.path).unwrap();
        self.store = Connection::open(&self.path).unwrap();
        self.store.execute_batch("PRAGMA synchronous=OFF").unwrap();
    }

    fn restart(&mut self, saves: bool) {
        self.note(format!("restart, position saved: {saves}"));
        if saves {
            let reader = &self.following;
            reader.source.follower.save_position(&reader.state).unwrap();
        }
        self.following.source = OpenCodeSource::at(&self.path);
    }

    /// Read every row again with the other reader.
    fn scan(&mut self) {
        self.scanning
            .state
            .with_conn(|conn| {
                conn.execute("DELETE FROM opencode_position", [])
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        self.scanning.source = OpenCodeSource::at(&self.path);
        let read = self
            .scanning
            .source
            .drain(&self.scanning.state, self.now, &STOP);
        if let Err(error) = read {
            self.fail(&error.to_string());
        }
        assert!(!self.scanning.source.has_unread_history());
    }

    /// One full drain of the follower. Returns whether it goes on reading.
    fn drain(&mut self, limit: usize) -> bool {
        // The other reader comes first. A row that is gone when the follower reads
        // is gone for both.
        self.scan();
        self.note(format!("drain {limit}"));
        test_seam::set_page_limits(Some((limit, 8)));
        let reader = &self.following;
        let read = reader.source.drain(&reader.state, self.now, &STOP);
        test_seam::set_page_limits(None);
        if let Err(error) = read {
            self.fail(&error.to_string());
        }
        let goes_on = self.following.source.has_unread_history();
        self.compare(!goes_on);
        for (calls, first) in test_seam::take_faults() {
            // A copied call with other tokens isn't a copy any more. And a row that was
            // deleted unread can come back below the position.
            if self.given_up.contains(&first)
                || self.rewritten.contains(&original(&first))
                || self.missed.contains(&original(&first))
            {
                continue;
            }
            self.fail(&format!(
                "only the second look found {calls} calls, first {first}"
            ));
        }
        goes_on
    }

    fn compare(&self, settled: bool) {
        let [mut following, mut scanning] =
            [&self.following, &self.scanning].map(|reader| ledger(&reader.state));
        for ledger in [&mut following, &mut scanning] {
            for id in &self.rewritten {
                let of_call: Vec<_> = ledger
                    .calls
                    .iter()
                    .filter(|(call, ..)| call == id)
                    .cloned()
                    .collect();
                for (call, role, at, tokens) in of_call {
                    ledger
                        .calls
                        .remove(&(call.clone(), role.clone(), at, tokens));
                    ledger.calls.insert((call, role, 0, 0));
                }
            }
        }
        if let Some(call) = following.calls.difference(&scanning.calls).next() {
            let known: Vec<_> = scanning
                .calls
                .iter()
                .filter(|(id, ..)| *id == call.0)
                .collect();
            self.fail(&format!("the store never had {call:?}, but {known:?}"));
        }
        if let Some(record) = following.evidence.difference(&scanning.evidence).next() {
            self.fail(&format!("the store never had {record}"));
        }
        if !settled {
            return;
        }
        let missing = scanning
            .calls
            .difference(&following.calls)
            .map(|(call, ..)| call)
            .chain(scanning.evidence.difference(&following.evidence))
            .find(|id| {
                !self.missed.contains(*id)
                    && !self.given_up.contains(*id)
                    && self.late.get(*id).is_none_or(|until| *until < self.now)
            });
        if let Some(id) = missing {
            let probe = self.following.source.follower.probe();
            self.fail(&format!("{id} was not read; {probe:?}"));
        }
    }

    fn fail(&self, reason: &str) -> ! {
        panic!("seed {}: {reason}\n{}", self.seed, self.history.join("\n"));
    }

    fn run(mut self) {
        for _ in 0..30 {
            self.now += match self.rng.below(12) {
                0 => 90 * MINUTE,
                1 | 2 => 2 * MINUTE,
                _ => self.rng.below(5_000),
            };
            if self.file_rng.one_in(8) {
                // Days pass, so the second look falls among the other events.
                self.now += 13 * 60 * MINUTE;
            }
            for _ in 0..self.rng.below(3) {
                self.mutate();
            }
            if self.file_rng.one_in(4) {
                self.change_file();
            }
            if self.rng.one_in(3) {
                self.note("fast lane");
                self.scan();
                let reader = &self.following;
                reader
                    .source
                    .drain_fast(&reader.state, self.now, &STOP)
                    .unwrap();
                self.compare(false);
            }
            let limit = 3 + usize::try_from(self.rng.below(12)).unwrap();
            for _ in 0..self.file_rng.below(6) {
                if !self.drain(limit) {
                    break;
                }
            }
            if self.restarts_always {
                self.restart(false);
            } else if self.rng.one_in(12) {
                let saves = self.file_rng.one_in(2);
                self.restart(saves);
            }
        }
        for _ in 0..3 {
            self.now += 25 * 60 * MINUTE;
            let mut pages = 0;
            while self.drain(12) {
                pages += 1;
                if pages > 1_000 {
                    self.fail("the store was never read to its end");
                }
            }
        }
    }
}

/// The ID of the call that `id` is a copy of, or `id` itself.
fn original(id: &str) -> String {
    id.split("-in-").next().unwrap_or(id).to_owned()
}

fn ledger(state: &SharedState) -> Ledger {
    state
        .with_conn(|conn| {
            let read = || -> rusqlite::Result<Ledger> {
                Ok(Ledger {
                    calls: conn
                        .prepare_cached(
                            "SELECT e.producer_ref,m.role,e.occurred_at_ms,m.quantity_units
                             FROM usage_event e JOIN measurement m USING(event_key)",
                        )?
                        .query_map([], |row| {
                            let id: String = row.get(0)?;
                            Ok((original(&id), row.get(1)?, row.get(2)?, row.get(3)?))
                        })?
                        .collect::<rusqlite::Result<_>>()?,
                    evidence: conn
                        .prepare_cached("SELECT locator FROM set_aside_record")?
                        .query_map([], |row| {
                            let locator: String = row.get(0)?;
                            Ok(locator.rsplit(':').next().unwrap().to_owned())
                        })?
                        .collect::<rusqlite::Result<_>>()?,
                })
            };
            read().map_err(|error| error.to_string())
        })
        .unwrap()
}

#[test]
fn v1_oracle_the_follower_records_what_the_store_holds() {
    let seeds = std::env::var("ASTROCYTE_V1_ORACLE_SEEDS")
        .ok()
        .and_then(|range| {
            let (first, end) = range.split_once("..")?;
            Some(first.parse().ok()?..end.parse().ok()?)
        })
        .unwrap_or(DEFAULT_SEEDS);
    let count = seeds.end - seeds.start;
    let next = std::sync::atomic::AtomicU64::new(seeds.start);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| loop {
                let seed = next.fetch_add(1, Ordering::Relaxed);
                if seed >= seeds.end {
                    break;
                }
                World::new(seed).run();
            });
        }
    });
    eprintln!("OpenCode 1 oracle: {count} seeds passed");
}
