//! Compares two OpenCode 1 readers over one random store after every drain. One
//! pages through its list of rows, the other searches the table for every
//! page. Both must record the same calls and stand at the same cursor.
//!
//! A failure names the seed. `ASTROCYTE_V1_ORACLE_SEEDS=first..end` replaces
//! the default range.

use super::*;
use crate::refresher::harness_drain::HarnessSource;
use crate::state::test_state;
use rusqlite::Connection;

const DEFAULT_SEEDS: std::ops::Range<u64> = 0..8;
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
    scans_every_page: bool,
}

/// What a reader recorded, and where its durable cursor stands.
type Ledger = (
    Vec<(String, String, i64, i64)>,
    Vec<String>,
    Option<(Option<String>, Option<i64>)>,
);

struct World {
    seed: u64,
    rng: Rng,
    now: i64,
    ids: u32,
    path: PathBuf,
    store: Connection,
    interval_ms: i64,
    listing: Reader,
    scanning: Reader,
    history: Vec<String>,
    list_pages: usize,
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
        let interval_ms = if rng.one_in(2) { 0 } else { 60 * MINUTE };
        let reader = |scans_every_page| Reader {
            state: test_state(),
            source: Self::source(&path, interval_ms, scans_every_page),
            scans_every_page,
        };
        let (listing, scanning) = (reader(false), reader(true));
        let mut world = Self {
            seed,
            rng,
            now: T0 - 40 * 24 * 60 * MINUTE,
            ids: 0,
            path,
            store,
            interval_ms,
            listing,
            scanning,
            history: Vec::new(),
            list_pages: 0,
            _temp: temp,
        };
        for _ in 0..8 + world.rng.below(12) {
            world.session(world.now);
            world.now += world.rng.below(60) * MINUTE;
        }
        world.now = T0;
        world.stamp_store();
        world
    }

    fn source(path: &Path, interval_ms: i64, scans_every_page: bool) -> OpenCodeSource {
        OpenCodeSource {
            scans_every_page,
            ..OpenCodeSource::with_cadence(
                OpenCodeRoot::Path(path.to_path_buf()),
                OpenCodeCadence {
                    full_pass_interval_ms: interval_ms,
                    seed_rows: 5,
                    ..PRODUCTION_CADENCE
                },
            )
        }
    }

    /// Give the store's file the test clock's time, as a real write would. A
    /// restart decides from it whether the store must be read.
    fn stamp_store(&self) {
        let now = std::time::Duration::from_millis(u64::try_from(self.now).unwrap());
        std::fs::File::options()
            .write(true)
            .open(&self.path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(std::time::UNIX_EPOCH + now))
            .unwrap();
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

    fn restart(&mut self) {
        self.note("restart");
        for reader in [&mut self.listing, &mut self.scanning] {
            reader.source = Self::source(&self.path, self.interval_ms, reader.scans_every_page);
        }
    }

    /// One full drain of each reader. Sometimes the durable cursor then stays
    /// where it was, as it does while a call waits for its billing record.
    fn drain(&mut self, limit: usize) -> bool {
        let held = self.rng.one_in(8);
        self.note(format!("drain {limit}, cursor held: {held}"));
        let mut backlog = false;
        for listing in [true, false] {
            let reader = if listing {
                &self.listing
            } else {
                &self.scanning
            };
            let before = ledger(&reader.state).2;
            let outcome = reader
                .source
                .drain_with_limit(&reader.state, self.now, limit, &STOP)
                .unwrap_or_else(|error| self.fail(&error.to_string()));
            backlog = outcome.consumed_ordinal < outcome.high_water_ordinal;
            if listing
                && outcome.pass == Some(OpenCodePass::Full)
                && outcome.cost.fullscan_steps == 0
            {
                self.list_pages += 1;
            }
            if held {
                let (lineage, ordinal) = before.unwrap_or_default();
                reader
                    .state
                    .with_conn(|conn| {
                        conn.execute(
                            "UPDATE source_runtime SET lineage=?1,consumed_ordinal=?2,
                             high_water_ordinal=?2 WHERE source_key='opencode'",
                            params![lineage, ordinal],
                        )
                        .map_err(|error| error.to_string())
                    })
                    .unwrap();
            }
        }
        self.compare(false);
        backlog || held
    }

    fn compare(&self, settled: bool) {
        let [listing, scanning] = [&self.listing, &self.scanning].map(|reader| {
            let (calls, mut evidence, cursor) = ledger(&reader.state);
            if !settled {
                // Only ordinary pages collect rows without a usable time.
                evidence.retain(|locator| !locator.contains("badtime"));
            }
            (calls, evidence, cursor)
        });
        if listing != scanning {
            self.fail(&format!("list: {listing:?}\nscan: {scanning:?}"));
        }
        if self.listing.source.has_unread_history() != self.scanning.source.has_unread_history() {
            self.fail("only one reader knows of unread history");
        }
    }

    fn fail(&self, reason: &str) -> ! {
        panic!("seed {}: {reason}\n{}", self.seed, self.history.join("\n"));
    }

    fn run(mut self) -> usize {
        for _ in 0..30 {
            self.now += match self.rng.below(12) {
                0 => 90 * MINUTE,
                1 | 2 => 2 * MINUTE,
                _ => self.rng.below(5_000),
            };
            let changes = self.rng.below(3);
            for _ in 0..changes {
                self.mutate();
            }
            if changes > 0 {
                self.stamp_store();
            }
            if self.rng.one_in(3) {
                self.note("fast lane");
                for reader in [&self.listing, &self.scanning] {
                    reader
                        .source
                        .drain_fast(&reader.state, self.now, &STOP)
                        .unwrap();
                }
            }
            let limit = 3 + usize::try_from(self.rng.below(12)).unwrap();
            self.drain(limit);
            if self.rng.one_in(12) {
                self.restart();
            }
        }
        self.now += 90 * MINUTE;
        for _ in 0..1_000 {
            if !self.drain(12) {
                self.compare(true);
                assert!(self.listing.source.cache.lock().unwrap().row_list.is_none());
                return self.list_pages;
            }
        }
        self.fail("the pass never finished");
    }
}

fn ledger(state: &SharedState) -> Ledger {
    fn rows<T>(
        conn: &Connection,
        sql: &str,
        map: fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<T>, String> {
        conn.prepare(sql)
            .and_then(|mut statement| statement.query_map([], map)?.collect())
            .map_err(|error| error.to_string())
    }
    state
        .with_conn(|conn| {
            Ok((
                rows(
                    conn,
                    "SELECT e.producer_ref,m.role,e.occurred_at_ms,m.quantity_units
                     FROM usage_event e JOIN measurement m USING(event_key) ORDER BY 1,2",
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )?,
                rows(
                    conn,
                    "SELECT locator FROM set_aside_record ORDER BY 1",
                    |row| row.get(0),
                )?,
                rows(
                    conn,
                    "SELECT lineage,consumed_ordinal FROM source_runtime WHERE source_key='opencode'",
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?
                .pop(),
            ))
        })
        .unwrap()
}

#[test]
fn v1_oracle_list_and_table_scans_record_the_same_calls() {
    let seeds = std::env::var("ASTROCYTE_V1_ORACLE_SEEDS")
        .ok()
        .and_then(|range| {
            let (first, end) = range.split_once("..")?;
            Some(first.parse().ok()?..end.parse().ok()?)
        })
        .unwrap_or(DEFAULT_SEEDS);
    let count = usize::try_from(seeds.end - seeds.start).unwrap();
    let list_pages: usize = seeds.map(|seed| World::new(seed).run()).sum();
    eprintln!("OpenCode 1 oracle: {count} seeds passed, {list_pages} pages came from a list");
    assert!(list_pages > count, "too few pages came from a list");
}
