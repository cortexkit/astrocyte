// Included into the tests of `opencode_v2_source.rs`.
//
// A seeded model checker for the OpenCode 2 reader. Each seed builds a small
// synthetic store and runs a random interleaving of what OpenCode and the
// module do to it: appended user rows and open assistant rows, in-place
// completions of open rows, user rows rewritten into finished assistant calls,
// restarts, deletions of the session that holds the newest anchor, oldest-session
// deletions, and rare compactions that renumber rowids. Some seeds also delete the
// newest session and check appends below the old top, including a replacement
// session that disappears again, a second shrink while the first is still being
// read again, and gaps between the rows that are read again and the newest ones.
// They also reuse the top rowid while an open call lies further down. Some
// histories delete the first session while an open call finishes, or leave the old
// boundary empty after shrinking and regrowing the top.
// Other events include payer records arriving for finished calls (the record of
// which login paid for a call, which a declared store's call waits for before it is
// billed), and drains of the fast lane. Some seeds replace one in-flight assistant
// call with the next just before each full drain. The page limit is shrunk, so a
// store of a few thousand rows needs as many pages as a large real one.
//
// A second generator puts other files in the store's place: a backup into the same
// file or into a new one, a copy, or the same rows in the opposite order. In one
// seed in four the program ends after every full drain, without saving its position
// in half of them.
//
// Two seeds in five also draw how long each row takes to read, so that pages end by
// time and continue between ticks as the refresher lets them.
//
// In two seeds in seven, some of the calls are OpenCode's own compactions. Most
// start as `running`, and they end as `completed` or `failed`, with or without
// tokens. One without tokens must never be recorded, and neither must any while
// it runs. In the declared lane none may be recorded at all, nor hold anything
// up, because the payer records carry them. They too have their own generator.
//
// The checker asserts:
// (a) whenever a full drain has read everything, every finished call is recorded,
//     never twice, and nothing is recorded that the store never held. A user row
//     that is rewritten into a call after it was read is only found by the second
//     look, within two days. One that is rewritten after its second look, or among
//     the rows of the first read that get none, is never looked at again: here the
//     expectation differs from that of a reader that repeats the whole store;
// (b) the multiplier's source gate never treats a source as drained through a time
//     while a call started before that time is missing from the ledger, except for
//     the rewritten rows of (a);
// (c) whenever a full drain has read everything, the gate passes through the start
//     of the earliest call that still runs, or of that drain;
// (d) each drain's SQLite work stays within a bound that doesn't depend on the
//     store's size;
// (e) the second look finds only rewritten rows. Anything else would be a fault of
//     the first read;
// (f) at the end of the history, every finished call is recorded, except those that
//     (a) names.
//
// A failure names the seed. `ASTROCYTE_V2_ORACLE_SEEDS=first..end` replaces
// the default seed range. The default is kept small because the suite runs on
// every push. Run a few thousand seeds before changing the OpenCode 2 reader or the
// multiplier gate, and add any failing seed as a named regression test, as seeds 9,
// 159 and 2877 are.
// Windows CI runs fewer seeds: each seed's SQLite file work there is several
// times slower, and 24 seeds per lane pushed its job past its time limit. The
// oracle exercises no platform-specific code, so Linux and macOS CI keep the
// full default.
const DEFAULT_SEEDS: std::ops::Range<u64> = if cfg!(windows) { 0..4 } else { 0..24 };

mod oracle {
    use super::*;
    use crate::refresher::harness_drain::HarnessSource;
    use crate::refresher::opencode_follow::test_seam::Probe;
    use crate::refresher::opencode_thalamus_source::OpenCodeThalamusSource;
    use rusqlite::OptionalExtension;
    use std::collections::{HashMap, HashSet};
    use std::path::Path;
    use std::time::Duration;

    /// The `type` of OpenCode's own calls for a summary of the chat.
    const COMPACTION: &str = "compaction";
    const PAGE: usize = 64;
    /// How many rows of the first read get a second look.
    const LOOK_BACK: i64 = 64;
    const HISTORY: i64 = 1_500;
    const TICKS: usize = 150;
    const STREAM_PROOF_TICKS: usize = 24;
    const HOUR: i64 = 60 * 60 * 1_000;
    const DAY: i64 = 24 * HOUR;
    const T0: i64 = 1_000 * HOUR;
    const MIN_TICK: i64 = 2 * 60_000;
    /// The most time between two ticks: hours in which the computer slept.
    const LONGEST_TICK: i64 = 8 * HOUR;
    /// Drains between two ticks while more is unread.
    const DRAINS_BETWEEN_TICKS: u64 = 48;
    /// How long each row takes to read. The slowest pages hold twenty rows.
    const READING_STEPS: [Duration; 3] = [
        Duration::ZERO,
        Duration::from_millis(10),
        Duration::from_millis(25),
    ];
    const STEPS_PER_ROW: u64 = 400;

    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }

        fn chance(&mut self, percent: u64) -> bool {
            self.below(100) < percent
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum Lane {
        User,
        Declared,
    }

    enum Reader {
        User(Box<OpenCodeV2Source>),
        Declared(OpenCodeThalamusSource),
    }

    struct Call {
        created_at: i64,
        completed_at: i64,
        /// A user row became this call after it was read: when that happened.
        rewritten_at: Option<i64>,
        /// The call was quiet for an hour before it finished, without tokens.
        /// The gate had stopped waiting for it.
        slept: bool,
    }

    struct OpenCall {
        id: String,
        created_at: i64,
        /// OpenCode has stored no tokens for it yet.
        without_tokens: bool,
        compaction: bool,
    }

    impl OpenCall {
        fn sleeps(&self, now: i64) -> bool {
            self.without_tokens && !self.runs(now)
        }

        fn runs(&self, now: i64) -> bool {
            now - self.created_at < QUIET_WINDOW
        }
    }

    struct World {
        lane: Lane,
        seed: u64,
        rng: Rng,
        _temp: TempDir,
        home: PathBuf,
        writer: Connection,
        state: SharedState,
        reader: Reader,
        now: i64,
        /// Whether this seed lands a finished call between the fast reads and
        /// the full drain of every tick.
        late_rows: bool,
        /// Whether a new call starts before every full drain while
        /// the call from the preceding tick finishes.
        streaming: bool,
        /// Draws how long a row takes to read, in seeds where it takes any time.
        costs: Option<Rng>,
        /// Draws which calls are compactions and how they end, in seeds with any.
        compactions: Option<Rng>,
        /// The compactions that must not be recorded: they still run, ended
        /// without tokens or are in a declared store.
        unrecorded: HashSet<String>,
        /// Whether each finished call's payer record arrives at once.
        prompt_payers: bool,
        /// Whether the program ends after every full drain, and saves its position.
        restarts: Option<bool>,
        /// Draws which files take the store's place, and when.
        files: Rng,
        backup: Option<PathBuf>,
        /// Every row that ever held a call.
        ever_called: HashSet<String>,
        /// Those that were user rows before.
        ever_rewritten: HashSet<String>,
        /// Rows that nothing looks at again, so a call in them may stay unread.
        unwatched: HashSet<String>,
        /// Compactions that ended without tokens. A backup can bring one back as it
        /// was while it ran.
        ended_empty: HashSet<String>,
        step: usize,
        next_id: i64,
        drains: i64,
        calls: HashMap<String, Call>,
        open: Vec<OpenCall>,
        stream_open: Option<OpenCall>,
        stats: Stats,
    }

    #[derive(Default, Debug)]
    pub(super) struct Stats {
        pub drains: i64,
        pub max_steps: u64,
        /// Full drains after which everything was read, so that (a) and (c) held.
        pub checks_at_rest: usize,
        /// Those with the streaming call still open.
        pub stream_checks: usize,
        pub continued_drains: usize,
        pub restarts: usize,
        pub anchor_session_deletions: usize,
        pub oldest_session_deletions: usize,
        pub tracked_completions_at_changed_front: usize,
        pub regrowths_with_missing_boundary: usize,
        pub reused_top_rowids: usize,
        pub second_shrinks: usize,
        pub restores_in_place: usize,
        pub restores_to_a_new_file: usize,
        pub copies: usize,
        pub turned_around: usize,
        /// Calls that finished after they had been quiet for an hour.
        pub slept: usize,
        /// Rewritten rows that the second look found, and that nothing looks at.
        pub found_by_look: usize,
        pub unwatched: usize,
        /// Compactions that ran for a while, and those that ended with tokens.
        pub ran_compactions: usize,
        pub billed_compactions: usize,
    }

    fn payload(created: i64, completed: Option<i64>) -> String {
        let mut value = json!({"type":"assistant", "agent":"build", "finish":"stop",
            "model":{"providerID":"openai", "id":"m"}, "tokens":{"input":10, "output":1},
            "time":{"created":created}});
        if let Some(completed) = completed {
            value["time"]["completed"] = json!(completed);
        }
        value.to_string()
    }

    /// The data of a compaction that ended with `status`, or still runs.
    fn compaction_payload(created: i64, status: &str, tokens: bool) -> String {
        let mut value = json!({"status":status, "reason":"auto", "summary":"",
            "time":{"created":created}});
        match status {
            "completed" => value["model"] = json!({"providerID":"openai", "id":"m"}),
            "failed" => value["error"] = json!({"type":"compaction.failed", "message":"example"}),
            _ => {}
        }
        if tokens {
            value["tokens"] = json!({"input":10, "output":1});
        }
        value.to_string()
    }

    impl World {
        fn new(lane: Lane, seed: u64) -> Self {
            let temp = TempDir::new().unwrap();
            let home = std::fs::canonicalize(temp.path()).unwrap();
            let roots = home.join("cortexkit/thalamus-harness/opencode-sessions");
            let folder = roots.join("session");
            std::fs::create_dir_all(&folder).unwrap();
            std::fs::write(
                roots.join("roots.json"),
                json!({"version": 1, "roots": [{"path": folder, "session_ref": "session",
                    "owner_principal": "owner", "state": "active", "done_at_ms": null}]})
                .to_string(),
            )
            .unwrap();
            let writer = Connection::open(folder.join("opencode.db")).unwrap();
            // The reader still opens the real database file. The temporary
            // writer does not need a disk journal or power-loss durability.
            writer
                .pragma_update(None, "journal_mode", "MEMORY")
                .unwrap();
            writer.pragma_update(None, "synchronous", "OFF").unwrap();
            writer
                .execute_batch(
                    "CREATE TABLE session_v2(id TEXT PRIMARY KEY,directory TEXT,path TEXT);
                      INSERT INTO session_v2 VALUES ('session','/work','/unused');
                     CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                         type TEXT NOT NULL,seq INTEGER NOT NULL,time_created INTEGER NOT NULL,
                         time_updated INTEGER NOT NULL,data TEXT NOT NULL);",
                )
                .unwrap();
            let state = crate::refresher::thalamus_payer_join::test_state_without_payer_source();
            if lane == Lane::Declared {
                state
                    .ordered_write(|tx| {
                        tx.execute(
                            "INSERT INTO thalamus_payer_session VALUES ('opencode','session','owner',0)",
                            [],
                        )
                        .map_err(|e| e.to_string())?;
                        Ok(((), true))
                    })
                    .unwrap();
            }
            let reader = Self::open_reader(lane, &home);
            let mut world = Self {
                lane,
                seed,
                rng: Rng(seed.wrapping_mul(0x2545_f491_4f6c_dd1d) ^ lane as u64),
                _temp: temp,
                home,
                writer,
                state,
                reader,
                now: T0,
                late_rows: false,
                streaming: false,
                costs: None,
                compactions: None,
                unrecorded: HashSet::new(),
                prompt_payers: false,
                restarts: None,
                files: Rng(seed ^ 0xf11e5),
                backup: None,
                ever_called: HashSet::new(),
                ever_rewritten: HashSet::new(),
                unwatched: HashSet::new(),
                ended_empty: HashSet::new(),
                step: 0,
                next_id: 0,
                drains: 0,
                calls: HashMap::new(),
                open: Vec::new(),
                stream_open: None,
                stats: Stats::default(),
            };
            world.seed_history();
            // Choose the forced interleavings without a generator draw, so
            // existing named seeds retain their original writes and drains.
            world.late_rows = seed % 3 == 2;
            world.streaming = seed % 6 == 1;
            if matches!(seed % 5, 0 | 3) {
                world.costs = Some(Rng(!seed));
                world.prompt_payers = lane == Lane::Declared && seed.is_multiple_of(2);
            }
            // No seed named below has compactions, so each keeps its history.
            if matches!(seed % 7, 3 | 4) {
                world.compactions = Some(Rng(seed ^ 0xc0_4bac));
            }
            world.restarts = matches!(seed % 8, 2 | 6).then_some(seed % 8 == 6);
            world
        }

        fn open_reader(lane: Lane, home: &Path) -> Reader {
            match lane {
                Lane::User => Reader::User(Box::new(OpenCodeV2Source::at(
                    home.join("cortexkit/thalamus-harness/opencode-sessions/session/opencode.db"),
                ))),
                Lane::Declared => {
                    Reader::Declared(OpenCodeThalamusSource::from_data_home(home.to_path_buf()))
                }
            }
        }

        fn source_key(&self) -> &'static str {
            match self.lane {
                Lane::User => SOURCE_KEY,
                Lane::Declared => crate::refresher::opencode_thalamus_source::SOURCE_KEY,
            }
        }

        fn fail(&self, what: &str) -> ! {
            panic!(
                "OpenCode 2 oracle, {:?} lane, seed {}, step {}, drain {}: {what}",
                self.lane, self.seed, self.step, self.drains
            );
        }

        fn trace(&self, what: impl FnOnce() -> String) {
            if std::env::var_os("ASTROCYTE_V2_ORACLE_TRACE").is_some() {
                eprintln!(
                    "[seed {} step {} drain {} now {}] {}",
                    self.seed,
                    self.step,
                    self.drains,
                    self.now,
                    what()
                );
            }
        }

        fn insert(&mut self, kind: &str, updated: i64, data: &str) -> String {
            // Separate user-only sessions can be erased without dropping an
            // assistant call before the ledger has seen it.
            let session = if kind == "user" {
                format!("user-only-{}", (self.next_id + 1) / 8)
            } else {
                "session".into()
            };
            self.insert_in_session(&session, kind, updated, data)
        }

        fn insert_in_session(
            &mut self,
            session: &str,
            kind: &str,
            updated: i64,
            data: &str,
        ) -> String {
            self.next_id += 1;
            let id = format!("{}-{}", &kind[..1], self.next_id);
            self.writer
                .execute(
                    "INSERT INTO session_message VALUES (?1,?2,?3,?4,?5,?5,?6)",
                    params![id, session, kind, self.next_id, updated, data],
                )
                .unwrap();
            let rowid = self.writer.last_insert_rowid();
            if kind != "user" {
                self.ever_called.insert(id.clone());
            }
            self.trace(|| format!("insert {id} at rowid {rowid}: {data}"));
            id
        }

        /// Many pages of settled history for the first read.
        fn seed_history(&mut self) {
            self.writer.execute_batch("BEGIN").unwrap();
            for index in 0..HISTORY {
                let at = T0 - 2 * HOUR - (HISTORY - index) * 1_000;
                if self.rng.chance(10) {
                    let id = self.insert("assistant", at, &payload(at - 500, Some(at)));
                    self.calls.insert(
                        id,
                        Call {
                            created_at: at - 500,
                            completed_at: at,
                            rewritten_at: None,
                            slept: false,
                        },
                    );
                } else {
                    self.insert("user", at, "{}");
                }
            }
            self.writer.execute_batch("COMMIT").unwrap();
            let limit = HISTORY / i64::try_from(PAGE).unwrap() + 1;
            for _ in 0..limit {
                self.full();
            }
            if !self.at_rest() {
                self.fail(&format!("the first read did not finish in {limit} drains"));
            }
        }

        fn probe(&self) -> Option<Probe> {
            match &self.reader {
                Reader::User(source) => source.follower.probe(),
                Reader::Declared(source) => source.single_v2_probe(),
            }
        }

        /// Whether the reader has read everything that it knows of.
        fn at_rest(&self) -> bool {
            let reads_on = match &self.reader {
                Reader::User(source) => source.has_unread_history(),
                Reader::Declared(source) => source.has_unread_history(),
            };
            !reads_on && self.probe().is_some_and(|probe| !probe.unread)
        }

        fn store_count(&self, sql: &str, values: impl rusqlite::Params) -> i64 {
            self.writer
                .query_row(sql, values, |row| row.get(0))
                .unwrap()
        }

        fn ledger(&self) -> HashSet<String> {
            let refs = self
                .state
                .with_conn(|conn| {
                    let mut statement = conn
                        .prepare_cached(
                            "SELECT producer_ref,COUNT(*),session,project_root
                             FROM usage_event GROUP BY producer_ref",
                        )
                        .unwrap();
                    let rows = statement
                        .query_map([], |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, i64>(1)?,
                                row.get::<_, String>(2)?,
                                row.get::<_, Option<String>>(3)?,
                            ))
                        })
                        .unwrap()
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .unwrap();
                    Ok(rows)
                })
                .unwrap();
            if let Some((id, ..)) = refs.iter().find(|(_, count, ..)| *count > 1) {
                self.fail(&format!("(a) {id} is recorded twice"));
            }
            refs.into_iter()
                .map(|(reference, _, session, root)| {
                    let id = reference.strip_prefix("compaction:").unwrap_or(&reference);
                    if self.unrecorded.contains(id) {
                        self.fail(&format!("the compaction {id} must not be recorded"));
                    }
                    if !self.ever_called.contains(id) {
                        self.fail(&format!("(a) the store never held a call {id}"));
                    }
                    if (id != reference) != id.starts_with("c-") {
                        self.fail(&format!("{id} is recorded as {reference}"));
                    }
                    let expected = if session == "session" || session.starts_with("reused-top-") {
                        "/work"
                    } else {
                        "/top"
                    };
                    if root.as_deref() != Some(expected) {
                        self.fail(&format!("{id} in {session} has folder {root:?}, not {expected}"));
                    }
                    id.to_owned()
                })
                .collect()
        }

        /// The multiplier gate's own query: is the source drained through `end`?
        fn gate_passes(&self, end: i64) -> bool {
            let stale = self
                .state
                .with_conn(|conn| {
                    let mut statement = conn
                        .prepare_cached(crate::refresher::STALE_SOURCES_SQL)
                        .unwrap();
                    let rows = statement
                        .query_map([end], |row| row.get::<_, String>(0))
                        .unwrap()
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .unwrap();
                    Ok(rows)
                })
                .unwrap();
            !stale.iter().any(|key| key == self.source_key())
        }

        fn check_gate(&self, ledger: &HashSet<String>) {
            let finished = self
                .calls
                .iter()
                .filter(|(id, call)| {
                    call.rewritten_at.is_none() && !call.slept && !self.unwatched.contains(*id)
                })
                .map(|(id, call)| (id, call.created_at));
            let open = self
                .open_calls()
                .filter(|call| !call.sleeps(self.now) && !self.unwatched.contains(&call.id))
                .map(|call| (&call.id, call.created_at));
            for (id, created) in finished.chain(open) {
                if !ledger.contains(id) && self.gate_passes(created + 1) {
                    let runtime: (Option<i64>, i64, Option<i64>) = self
                        .state
                        .with_conn(|conn| {
                            conn.query_row(
                                "SELECT last_success_ms,pending_unknown,multiplier_covered_through_ms
                                 FROM source_runtime WHERE source_key=?1",
                                [self.source_key()],
                                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                            )
                            .map_err(|e| e.to_string())
                        })
                        .unwrap();
                    let row: (i64, i64) = self
                        .writer
                        .query_row(
                            "SELECT rowid,time_updated FROM session_message WHERE id=?1",
                            [id],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .unwrap();
                    self.fail(&format!(
                        "(b) the source is drained through {} but {id}, started at {created}, is not \
                         recorded; runtime (last success, pending, covered) {runtime:?}, row \
                         (rowid, updated) {row:?}, max rowid {}, probe {:?}",
                        created + 1,
                        self.store_count("SELECT MAX(rowid) FROM session_message", []),
                        self.probe(),
                    ));
                }
            }
        }

        /// (a), after a full drain that has read everything.
        fn check_records(&mut self, ledger: &HashSet<String>) {
            let waiting = self.probe().is_some_and(|probe| probe.waiting > 0);
            for (id, call) in &self.calls {
                // A declared store holds a call that has no payer record yet for a
                // bounded wait.
                let held = waiting
                    && self.now - call.completed_at
                        < crate::refresher::thalamus_payer_join::PAYER_WAIT_MS;
                let looked_at_later = call
                    .rewritten_at
                    .is_some_and(|at| self.now - at <= 2 * DAY + 2 * LONGEST_TICK);
                // One that ran for more than a day is only looked up every hour.
                let looked_up_later = call.completed_at - call.created_at >= DAY - HOUR
                    && self.now - call.completed_at <= HOUR + LONGEST_TICK;
                if ledger.contains(id)
                    || held
                    || looked_at_later
                    || looked_up_later
                    || self.unwatched.contains(id)
                {
                    continue;
                }
                let row: (i64, String, i64) = self
                    .writer
                    .query_row(
                        "SELECT rowid,type,time_updated FROM session_message WHERE id=?1",
                        [id],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .unwrap();
                self.fail(&format!(
                    "(a) {id} finished at {} and everything was read without recording it; row \
                     (rowid, type, updated) {row:?}, probe {:?}",
                    call.completed_at,
                    self.probe(),
                ));
            }
            let found = self
                .calls
                .iter()
                .filter(|(id, call)| call.rewritten_at.is_some() && ledger.contains(*id));
            self.stats.found_by_look += found.count();
            self.calls.retain(|id, _| !ledger.contains(id));
        }

        /// (c), after a full drain that has read everything.
        fn check_publish(&mut self) {
            if self.probe().is_some_and(|probe| probe.waiting > 0) {
                return;
            }
            let end = self
                .open_calls()
                .filter(|call| call.runs(self.now))
                .map(|call| call.created_at - 1)
                .chain([self.now])
                .min()
                .unwrap();
            if !self.gate_passes(end) {
                self.fail(&format!(
                    "(c) everything is read and no earlier call runs, but the gate does not \
                     pass through {end}; probe {:?}",
                    self.probe()
                ));
            }
            self.stats.stream_checks += usize::from(self.stream_open.is_some());
        }

        /// The calls in flight that the reader waits for.
        fn open_calls(&self) -> impl Iterator<Item = &OpenCall> {
            self.open
                .iter()
                .chain(&self.stream_open)
                .filter(|call| !call.compaction || self.lane == Lane::User)
        }

        /// Whether the next call is a compaction.
        fn draws_compaction(&mut self) -> bool {
            self.compactions.as_mut().is_some_and(|rng| rng.chance(40))
        }

        /// How a compaction ends: the data to store, and whether the reader has
        /// to record it.
        fn ended_compaction(&mut self, created_at: i64) -> (String, bool) {
            let rng = self
                .compactions
                .as_mut()
                .expect("this seed has compactions");
            let status = if rng.chance(60) {
                "completed"
            } else {
                "failed"
            };
            let tokens = rng.chance(70);
            let recorded = tokens && self.lane == Lane::User;
            self.stats.billed_compactions += usize::from(tokens);
            (compaction_payload(created_at, status, tokens), recorded)
        }

        /// Append a call that has already finished.
        fn insert_finished(&mut self, created_at: i64) {
            if self.draws_compaction() {
                let (data, recorded) = self.ended_compaction(created_at);
                let id = self.insert(COMPACTION, self.now, &data);
                if recorded {
                    self.finish(id, created_at, false);
                } else {
                    self.unrecorded.insert(id);
                }
            } else {
                let id = self.insert("assistant", self.now, &payload(created_at, Some(self.now)));
                self.finish(id, created_at, false);
            }
        }

        fn finish(&mut self, id: String, created_at: i64, rewritten: bool) {
            if self.prompt_payers {
                self.record_payer(&id);
            }
            let mut call = Call {
                created_at,
                completed_at: self.now,
                rewritten_at: None,
                slept: false,
            };
            if rewritten {
                self.ever_called.insert(id.clone());
                self.ever_rewritten.insert(id.clone());
                let rowid =
                    self.store_count("SELECT rowid FROM session_message WHERE id=?1", [&id]);
                let (read_rowid, look_from) = self.known_rows();
                // The row was read, so new rows don't show the change.
                call.rewritten_at = (rowid <= read_rowid).then_some(self.now);
                // It has had its second look, or gets none.
                if rowid <= look_from {
                    self.stats.unwatched += usize::from(self.unwatched.insert(id.clone()));
                }
            }
            self.calls.insert(id, call);
        }

        /// How far the reader has read, or has saved that it did if it starts again.
        /// Then the last row that gets no second look any more: during a first read
        /// that is every one it has read, except those in its last rows.
        fn known_rows(&self) -> (i64, i64) {
            let (read_rowid, look_from, looked_at) = match self.probe() {
                Some(probe) => (probe.read_rowid, probe.look.0, probe.look.2),
                None => self
                    .state
                    .with_conn(|conn| {
                        conn.query_row(
                            "SELECT read_rowid,look_from,looked_at_ms FROM opencode_position
                             WHERE source_key=?1",
                            [self.source_key()],
                            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                        )
                        .optional()
                        .map_err(|e| e.to_string())
                    })
                    .unwrap()
                    .unwrap_or((0, 0, None::<i64>)),
            };
            let look_from = if looked_at.is_some() {
                look_from
            } else {
                read_rowid
            };
            (read_rowid, look_from)
        }

        fn complete(&mut self, call: OpenCall) {
            if call.compaction {
                self.end_compaction(call);
                return;
            }
            let changed = self
                .writer
                .execute(
                    "UPDATE session_message SET time_updated=?1,
                     data=json_set(data,'$.time.completed',?1,
                                   '$.tokens',json('{\"input\":10,\"output\":1}')) WHERE id=?2",
                    params![self.now, call.id],
                )
                .unwrap();
            assert_eq!(changed, 1);
            self.trace(|| format!("complete {} in place", call.id));
            let slept = call.sleeps(self.now);
            self.finish(call.id.clone(), call.created_at, false);
            self.calls.get_mut(&call.id).unwrap().slept = slept;
            self.stats.slept += usize::from(slept);
        }

        fn end_compaction(&mut self, call: OpenCall) {
            let (data, recorded) = self.ended_compaction(call.created_at);
            let changed = self
                .writer
                .execute(
                    "UPDATE session_message SET time_updated=?1,data=?2 WHERE id=?3",
                    params![self.now, data, call.id],
                )
                .unwrap();
            assert_eq!(changed, 1);
            self.trace(|| format!("end {} in place: {data}", call.id));
            self.stats.ran_compactions += 1;
            if !data.contains("tokens") {
                self.ended_empty.insert(call.id.clone());
            }
            if recorded {
                self.unrecorded.remove(&call.id);
                let slept = call.sleeps(self.now);
                self.finish(call.id.clone(), call.created_at, false);
                self.calls.get_mut(&call.id).unwrap().slept = slept;
                self.stats.slept += usize::from(slept);
            }
        }

        fn record_payer(&self, step: &str) {
            self.trace(|| format!("payer record for {step}"));
            let session_id: String = self
                .writer
                .query_row(
                    "SELECT session_id FROM session_message WHERE id=?1",
                    [step],
                    |row| row.get(0),
                )
                .unwrap();
            self.state
                .ordered_write(|tx| {
                    tx.execute(
                        "INSERT OR IGNORE INTO thalamus_payer_session VALUES ('opencode',?1,'owner',0)",
                        [&session_id],
                    )
                    .map_err(|e| e.to_string())?;
                    tx.execute(
                        "INSERT INTO thalamus_payer_record
                         (attempt_id,seq,incarnation,harness,session,request_kind,
                          step_ref,recorded_at_ms,provider,model,charge_basis,
                          auth_selection,account_ref)
                         SELECT ?1,1,'first','opencode',?3,'main',?1,?2,
                                'openai','m','subscription_included','vault-login','acct'
                         WHERE NOT EXISTS (SELECT 1 FROM thalamus_payer_record
                                           WHERE attempt_id=?1)",
                        params![step, self.now, session_id],
                    )
                    .map_err(|e| e.to_string())?;
                    Ok(((), true))
                })
                .unwrap();
        }

        fn mutate(&mut self) {
            let now = self.now;
            let operation = self.rng.below(100);
            match operation {
                0..=29 => {
                    let rows = if self.rng.chance(15) {
                        PAGE as u64 * 2 + self.rng.below(PAGE as u64 * 4)
                    } else {
                        1 + self.rng.below(6)
                    };
                    // The reader sees this burst only after the last append.
                    self.writer.execute_batch("BEGIN").unwrap();
                    for _ in 0..rows {
                        self.insert("user", now, "{}");
                    }
                    self.writer.execute_batch("COMMIT").unwrap();
                }
                30..=49 if self.draws_compaction() => {
                    let id =
                        self.insert(COMPACTION, now, &compaction_payload(now, "running", false));
                    self.unrecorded.insert(id.clone());
                    self.open.push(OpenCall {
                        id,
                        created_at: now,
                        without_tokens: true,
                        compaction: true,
                    });
                }
                30..=49 => {
                    // In costly seeds, calls store their tokens only when they
                    // finish, and many take longer than the quiet hour.
                    let without_tokens = self.costs.is_some();
                    let mut data = payload(now, None);
                    if without_tokens {
                        data =
                            data.replace(r#""tokens":{"input":10,"output":1}"#, r#""tokens":null"#);
                        assert!(data.contains(r#""tokens":null"#));
                    }
                    let id = self.insert("assistant", now, &data);
                    self.open.push(OpenCall {
                        id,
                        created_at: now,
                        without_tokens,
                        compaction: false,
                    });
                }
                50..=61 => self.insert_finished(now),
                62..=83 => {
                    if !self.open.is_empty() {
                        let index =
                            usize::try_from(self.rng.below(self.open.len() as u64)).unwrap();
                        let call = self.open.swap_remove(index);
                        self.complete(call);
                    }
                }
                84..=88 => {
                    // Rewrite a user row into a finished call. The module
                    // keeps no state for user rows, so only the second look
                    // can see this.
                    let row: Option<(i64, String)> = self
                        .writer
                        .query_row(
                            "SELECT rowid,id FROM session_message WHERE type='user'
                             AND rowid>(SELECT MIN(rowid) FROM session_message)
                             ORDER BY rowid LIMIT 1 OFFSET ?1",
                            [
                                i64::try_from(self.rng.below(u64::try_from(HISTORY).unwrap()))
                                    .unwrap(),
                            ],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .optional()
                        .unwrap();
                    if let Some((rowid, id)) = row {
                        self.writer
                            .execute(
                                "UPDATE session_message SET session_id='session',type='assistant',
                                     time_updated=?1,data=?2
                                 WHERE rowid=?3",
                                params![now, payload(now - 1_000, Some(now)), rowid],
                            )
                            .unwrap();
                        self.trace(|| format!("rewrite user row {id} at {rowid}"));
                        self.finish(id, now - 1_000, true);
                    }
                }
                89..=91 => {
                    if operation == 91 {
                        self.copy_to_new_file();
                    }
                    self.restart(false);
                }
                92 => {
                    if self.rng.chance(20) {
                        self.compact();
                    } else {
                        self.delete_anchored_session();
                    }
                }
                93..=96 => {
                    if self.lane == Lane::Declared {
                        let target: Option<String> = self
                            .writer
                            .query_row(
                                "SELECT id FROM session_message WHERE type='assistant'
                                 ORDER BY rowid DESC LIMIT 1 OFFSET ?1",
                                [i64::try_from(self.rng.below(8)).unwrap()],
                                |row| row.get(0),
                            )
                            .optional()
                            .unwrap();
                        if let Some(step) = target {
                            self.record_payer(&step);
                        }
                    }
                }
                97 => self.delete_oldest_session(),
                98 => self.reuse_top_rowids(),
                _ => {
                    if self.lane == Lane::User {
                        self.fast();
                    }
                }
            }
            self.check_gate(&self.ledger());
        }

        /// End the program, with or without the time to save its position.
        fn restart(&mut self, saves: bool) {
            self.trace(|| format!("restart, position saved: {saves}"));
            if saves {
                match &self.reader {
                    Reader::User(source) => source.save_position(&self.state).unwrap(),
                    Reader::Declared(source) => source.save_position(&self.state).unwrap(),
                }
            }
            self.reader = Self::open_reader(self.lane, &self.home);
            self.stats.restarts += 1;
        }

        fn database(&self) -> PathBuf {
            self.home
                .join("cortexkit/thalamus-harness/opencode-sessions/session/opencode.db")
        }

        fn copy_to(&self, name: &str) -> PathBuf {
            let copy = self.home.join(name);
            let _ = std::fs::remove_file(&copy);
            self.writer
                .execute("VACUUM INTO ?1", [copy.to_str().unwrap()])
                .unwrap();
            copy
        }

        fn replace_file(&mut self, file: &Path) {
            // Windows doesn't replace an open file.
            self.writer = Connection::open_in_memory().unwrap();
            std::fs::rename(file, self.database()).unwrap();
            self.writer = Connection::open(self.database()).unwrap();
            self.writer
                .execute_batch("PRAGMA journal_mode=MEMORY; PRAGMA synchronous=OFF")
                .unwrap();
        }

        fn copy_to_new_file(&mut self) {
            self.trace(|| "copy the store to a new file".into());
            let copy = self.copy_to("copy.db");
            self.replace_file(&copy);
            self.stats.copies += 1;
        }

        /// Put another file in the store's place.
        fn change_file(&mut self) {
            match self.files.below(6) {
                0 | 1 => {
                    self.trace(|| "back the store up".into());
                    self.backup = Some(self.copy_to("backup.db"));
                }
                kind @ 2..=4 => {
                    let Some(backup) = self.backup.clone() else {
                        return;
                    };
                    let in_place = kind == 2;
                    self.trace(|| format!("restore the backup, in place: {in_place}"));
                    let copy = self.home.join("restored.db");
                    std::fs::copy(&backup, &copy).unwrap();
                    if in_place {
                        let source = Connection::open(&copy).unwrap();
                        rusqlite::backup::Backup::new(&source, &mut self.writer)
                            .unwrap()
                            .run_to_completion(100, Duration::ZERO, None)
                            .unwrap();
                        self.stats.restores_in_place += 1;
                    } else {
                        self.replace_file(&copy);
                        self.stats.restores_to_a_new_file += 1;
                    }
                    self.expect_from_store();
                    if !in_place {
                        // The open connection of the fast lane still reads the file
                        // that was there before. A full drain opens the new one.
                        self.full();
                    }
                }
                _ => {
                    self.trace(|| "turn the order of the rows around".into());
                    self.writer
                        .execute_batch(
                            "BEGIN;
                             CREATE TEMP TABLE kept AS SELECT * FROM session_message ORDER BY rowid DESC;
                             DELETE FROM session_message;
                             INSERT INTO session_message SELECT * FROM kept ORDER BY rowid;
                             DROP TABLE kept;
                             COMMIT;",
                        )
                        .unwrap();
                    self.stats.turned_around += 1;
                }
            }
        }

        /// After a restore the store holds what it held when it was backed up: calls
        /// that came later are gone, and one that has ended since runs again.
        fn expect_from_store(&mut self) {
            let ledger = self.ledger();
            let rows: Vec<(String, String, String)> = self
                .writer
                .prepare(
                    "SELECT id,type,data FROM session_message WHERE type<>'user' ORDER BY rowid",
                )
                .unwrap()
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            let mut calls = std::mem::take(&mut self.calls);
            self.open.clear();
            self.stream_open = None;
            for (id, kind, data) in rows {
                let data: Value = serde_json::from_str(&data).unwrap();
                let created_at = data["time"]["created"].as_i64().unwrap();
                let compaction = kind == COMPACTION;
                let runs = if compaction {
                    data["status"] == "running"
                } else {
                    data["time"]["completed"].is_null()
                };
                if runs {
                    if self.ended_empty.contains(&id) {
                        // Its end was read and left nothing to wait for.
                        self.unwatched.insert(id.clone());
                    }
                    if compaction && !ledger.contains(&id) {
                        self.unrecorded.insert(id.clone());
                    }
                    self.open.push(OpenCall {
                        id,
                        created_at,
                        without_tokens: data["tokens"].is_null(),
                        compaction,
                    });
                } else if let Some(call) = calls.remove(&id) {
                    self.calls.insert(id, call);
                } else if !ledger.contains(&id) && !self.unrecorded.contains(&id) {
                    self.fail(&format!("{id} is neither recorded nor expected"));
                }
            }
        }

        fn delete_oldest_session(&mut self) {
            let oldest = self
                .writer
                .query_row(
                    "SELECT session_id FROM session_message ORDER BY rowid LIMIT 1",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .unwrap();
            if self.delete_user_session(&oldest) {
                self.stats.oldest_session_deletions += 1;
            }
        }

        fn reuse_top_rowids(&mut self) {
            let (top, session) = self
                .writer
                .query_row(
                    "SELECT rowid,session_id FROM session_message ORDER BY rowid DESC LIMIT 1",
                    [],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
                )
                .unwrap();
            if !self.delete_user_session(&session) {
                return;
            }
            let now = self.now;
            let new_session = format!("reused-top-{}", self.next_id + 1);
            self.writer
                .execute(
                    "INSERT INTO session_v2 VALUES (?1,'/work','/unused')",
                    [&new_session],
                )
                .unwrap();
            let id =
                self.insert_in_session(&new_session, "assistant", now, &payload(now, Some(now)));
            assert!(self.writer.last_insert_rowid() <= top);
            if self.lane == Lane::Declared {
                self.record_payer(&id);
            }
            self.finish(id, now, false);
            self.stats.reused_top_rowids += 1;
        }

        /// Read on until everything is read, as the refresher does between ticks.
        fn read_all(&mut self) -> Probe {
            for _ in 0..64 {
                match self.lane {
                    Lane::User => self.fast(),
                    // A declared store's fast lane only processes payer joins.
                    Lane::Declared => self.full(),
                }
                if self.at_rest() {
                    return self.probe().unwrap();
                }
            }
            self.fail("the store was not read to its end");
        }

        fn append_call(&mut self, session: &str) -> String {
            let id = self.insert_in_session(
                session,
                "assistant",
                self.now,
                &payload(self.now, Some(self.now)),
            );
            if self.lane == Lane::Declared {
                self.record_payer(&id);
            }
            self.finish(id.clone(), self.now, false);
            id
        }

        fn expect_recorded(&self, id: &str, what: &str) {
            if !self.ledger().contains(id) {
                self.fail(&format!(
                    "{what}: {id} is not recorded; probe {:?}",
                    self.probe()
                ));
            }
        }

        fn check_reads_after_session_deletions(mut self) -> Stats {
            self.now += 1;
            let regrowth_calls = 3 + usize::from(self.seed.is_multiple_of(3));
            let top = "user-only-top";
            self.fill_session(top, regrowth_calls + 2);
            let old_top = self.writer.last_insert_rowid();
            assert_eq!(self.read_all().read_rowid, old_top);
            assert!(self.delete_user_session(top));
            assert_eq!(self.read_all().read_rowid, HISTORY);
            for _ in 0..regrowth_calls {
                self.now += 1;
                let session = format!("regrowth-{}", self.next_id + 1);
                self.fill_session(&session, 0);
                let id = self.append_call(&session);
                assert!(self.writer.last_insert_rowid() < old_top);
                self.read_all();
                self.expect_recorded(&id, "a short regrowth of the top");
            }

            self.check_transient_regrowth(top);

            // Delete the newest rows, then fill the old top again. The open call
            // stays two pages below it.
            let live = "rewind-with-open";
            self.fill_session(live, 3 * PAGE - 2);
            let open =
                self.insert_in_session(live, "assistant", self.now, &payload(self.now, None));
            self.open.push(OpenCall {
                id: open.clone(),
                created_at: self.now,
                without_tokens: false,
                compaction: false,
            });
            for offset in 3 * PAGE..=4 * PAGE {
                let session = if offset > 4 * PAGE - 16 { top } else { live };
                self.insert_in_session(session, "user", self.now, "{}");
            }
            let old_top = self.writer.last_insert_rowid();
            let before = self.read_all();
            assert_eq!((before.read_rowid, before.open), (old_top, 1));
            assert!(self.delete_user_session(top));
            for _ in 1..16 {
                self.insert_in_session(top, "user", self.now, "{}");
            }
            let reused = self.append_call("session");
            assert_eq!(self.writer.last_insert_rowid(), old_top);
            assert_eq!(self.read_all().open, 1);
            self.expect_recorded(&reused, "a call with the old top's rowid");
            self.now += 1;
            let burst = if self.seed % 16 == 8 { PAGE } else { 0 };
            let appended = self.append_session("append-after-rewind", burst);
            if self.lane == Lane::Declared {
                self.record_payer(&open);
            }
            let call = self.open.pop().unwrap();
            self.complete(call);
            self.read_all();
            self.expect_recorded(&open, "an open call below a deleted top");
            self.expect_recorded(&appended, "a call after the reused rowids");
            self.delete_session("append-after-rewind");
            self.delete_session(live);
            self.read_all();
            self.check_second_shrink(self.seed % 32 < 16);
            self.check_gap_after_burst();
            self.stats
        }

        /// A session with a few user rows, a finished call, and `burst` more rows.
        fn append_session(&mut self, session: &str, burst: usize) -> String {
            let leading_rows = 1 + usize::try_from(self.rng.below(8)).unwrap();
            self.fill_session(session, leading_rows);
            let id = self.append_call(session);
            for _ in 0..burst {
                self.insert_in_session(session, "user", self.now, "{}");
            }
            id
        }

        /// The top is deleted again while the rows below it are still being read
        /// again.
        fn check_second_shrink(&mut self, poll_before_append: bool) {
            let base = self.read_all().read_rowid;
            let page = i64::try_from(PAGE).unwrap();
            self.fill_session("before-first-shrink", 4 * PAGE);
            assert_eq!(self.read_all().read_rowid, base + 4 * page);
            self.delete_session("before-first-shrink");
            self.fill_session("before-second-shrink", 3 * PAGE);
            // One page only.
            self.full();
            assert!(!self.at_rest());

            self.delete_session("before-second-shrink");
            let jitter = usize::try_from(self.rng.below(16)).unwrap();
            self.fill_session("after-second-shrink", 2 * PAGE + 16 + jitter);
            if poll_before_append {
                self.full();
            }
            self.now += 1;
            let id = self.append_session("transient-after-second-shrink", 0);
            self.read_all();
            self.delete_session("transient-after-second-shrink");
            self.expect_recorded(&id, "a call after a second shrink");
            self.stats.second_shrinks += 1;
        }

        /// More rows than a page arrive while others are still read again.
        fn check_gap_after_burst(&mut self) {
            let base = self.store_count("SELECT MAX(rowid) FROM session_message", []);
            assert_eq!(self.read_all().read_rowid, base);
            self.fill_session("before-gap", 4 * PAGE);
            self.read_all();
            self.delete_session("before-gap");
            self.fill_session("before-append-burst", 3 * PAGE);
            self.full();
            self.full();
            let jitter = usize::try_from(self.rng.below(16)).unwrap();
            self.fill_session("append-burst", PAGE + 1 + jitter);
            self.full();
            self.now += 1;
            let id = self.append_session("transient-after-append-burst", 0);
            self.read_all();
            self.delete_session("transient-after-append-burst");
            self.read_all();
            self.expect_recorded(&id, "a call after a burst");
        }

        fn fill_session(&mut self, session: &str, count: usize) {
            self.writer.execute_batch("BEGIN").unwrap();
            self.writer
                .execute(
                    "INSERT INTO session_v2 VALUES (?1,'/top','/unused')",
                    [session],
                )
                .unwrap();
            for _ in 0..count {
                self.insert_in_session(session, "user", self.now, "{}");
            }
            self.writer.execute_batch("COMMIT").unwrap();
        }

        fn check_transient_regrowth(&mut self, top: &str) {
            self.now += 1;
            let boundary = self.writer.last_insert_rowid();
            let replacement = "transient-regrowth";
            // Replace more rows than there are recent anchors, but fit one page.
            let rows = 18 + usize::try_from(self.rng.below(32)).unwrap();
            self.fill_session(top, rows);
            let old_top = self.writer.last_insert_rowid();
            assert_eq!(self.read_all().read_rowid, old_top);
            assert!(self.delete_user_session(top));
            self.fill_session(replacement, 1);
            let id = self.append_call(replacement);
            assert_eq!(self.writer.last_insert_rowid(), boundary + 2);
            assert!(self.writer.last_insert_rowid() < old_top);
            self.read_all();
            self.delete_session(replacement);
            self.expect_recorded(&id, "a short regrowth that was deleted again");
        }

        fn check_tracked_completion_at_changed_front(&mut self) {
            let first: String = self
                .writer
                .query_row(
                    "SELECT session_id FROM session_message ORDER BY rowid LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            if !first.starts_with("user-only-") {
                // This history starts with calls in the main session, not
                // with a disposable session that can be pruned.
                return;
            }
            self.now += 1;
            let session = "tracked-front-call";
            let users = 1 + usize::try_from(self.rng.below(8)).unwrap();
            self.fill_session(session, users);
            let created_at = self.now;
            let id =
                self.insert_in_session(session, "assistant", self.now, &payload(created_at, None));
            self.open.push(OpenCall {
                id: id.clone(),
                created_at,
                without_tokens: false,
                compaction: false,
            });
            assert_eq!(self.read_all().open, 1);

            assert!(self.delete_user_session(&first));
            self.now += 1;
            if self.lane == Lane::Declared {
                self.record_payer(&id);
            }
            let call = self.open.pop().unwrap();
            self.complete(call);
            self.read_all();
            self.delete_session(session);
            if !self.ledger().contains(&id) {
                self.fail(&format!("first-session deletion lost tracked call {id}"));
            }
            self.stats.tracked_completions_at_changed_front += 1;
        }

        fn check_regrowth_with_missing_boundary(&mut self) {
            self.now += 1;
            let suffix = 2 + usize::try_from(self.rng.below(12)).unwrap();
            let top = "user-only-regrown-top";
            self.fill_session(top, suffix);
            let old_top = self.writer.last_insert_rowid();
            assert_eq!(self.read_all().read_rowid, old_top);
            assert!(self.delete_user_session(top));
            assert_eq!(
                self.store_count("SELECT MAX(rowid) FROM session_message", []),
                HISTORY
            );

            let call_session = "missing-boundary-call";
            self.fill_session(call_session, 0);
            self.now += 1;
            let id = self.insert_in_session(
                call_session,
                "assistant",
                self.now,
                &payload(self.now, Some(self.now)),
            );
            assert_eq!(self.writer.last_insert_rowid(), HISTORY + 1);
            let stays = "regrown-kept";
            self.fill_session(stays, suffix - 2);
            let gap = "user-only-boundary-gap";
            self.fill_session(gap, 1);
            assert_eq!(self.writer.last_insert_rowid(), old_top);
            self.insert_in_session(stays, "user", self.now, "{}");
            assert!(self.delete_user_session(gap));

            if self.lane == Lane::Declared {
                self.record_payer(&id);
            }
            self.finish(id.clone(), self.now, false);
            self.read_all();
            self.delete_session(call_session);
            if !self.ledger().contains(&id) {
                self.fail(&format!("missing boundary after regrowth lost call {id}"));
            }
            self.stats.regrowths_with_missing_boundary += 1;
        }

        fn delete_user_session(&self, session: &str) -> bool {
            if !session.starts_with("user-only-") {
                return false;
            }
            self.trace(|| format!("delete user-only session {session}"));
            self.delete_session(session);
            true
        }

        fn delete_session(&self, session: &str) {
            self.writer
                .execute("DELETE FROM session_message WHERE session_id=?1", [session])
                .unwrap();
            self.writer
                .execute("DELETE FROM session_v2 WHERE id=?1", [session])
                .unwrap();
        }

        /// Delete the session whose row is the newest anchor that was saved.
        fn delete_anchored_session(&mut self) {
            let anchor: Option<i64> = self
                .state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT json_extract(anchors,'$[#-1][0]') FROM opencode_position
                         WHERE source_key=?1",
                        [self.source_key()],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(|e| e.to_string())
                })
                .unwrap();
            let session: Option<String> = self
                .writer
                .query_row(
                    "SELECT session_id FROM session_message WHERE rowid=?1 AND session_id<>'session'",
                    [anchor],
                    |row| row.get(0),
                )
                .optional()
                .unwrap();
            if session.is_some_and(|session| self.delete_user_session(&session)) {
                self.stats.anchor_session_deletions += 1;
            }
        }

        /// Delete some user rows and renumber every row in order, keeping
        /// the first row, as an offline compaction might.
        fn compact(&mut self) {
            let salt = self.rng.below(5);
            self.trace(|| format!("compact with salt {salt}"));
            self.writer
                .execute_batch(&format!(
                    "BEGIN;
                     DELETE FROM session_message WHERE type='user'
                        AND rowid>(SELECT MIN(rowid) FROM session_message)
                        AND (rowid*7+{salt}) % 5 = 0;
                     CREATE TEMP TABLE kept AS SELECT * FROM session_message ORDER BY rowid;
                     DELETE FROM session_message;
                     INSERT INTO session_message SELECT * FROM kept ORDER BY rowid;
                     DROP TABLE kept;
                     COMMIT;"
                ))
                .unwrap();
        }

        fn fast(&mut self) {
            let Reader::User(source) = &self.reader else {
                return;
            };
            let outcome = source
                .drain_in_lane(&self.state, self.now, &STOP, DrainMode::Fast)
                .unwrap_or_else(|error| self.fail(&format!("fast drain failed: {error:?}")));
            self.trace(|| format!("fast: recorded {}, {:?}", outcome.recorded, self.probe()));
            self.check_steps(outcome.cost.vm_steps);
            self.check_gate(&self.ledger());
        }

        /// (d): a page, the lookups of the open calls, and the anchors.
        fn check_steps(&mut self, steps: u64) {
            let open = self.probe().map_or(0, |probe| probe.open);
            let bound =
                STEPS_PER_ROW * u64::try_from(PAGE + open + self.open.len()).unwrap() + 5_000;
            if steps > bound {
                self.fail(&format!(
                    "(d) a drain took {steps} SQLite steps, more than {bound}"
                ));
            }
            self.stats.max_steps = self.stats.max_steps.max(steps);
        }

        /// Draw how long the rows of the next drain take to read.
        fn draw_cost(&mut self) {
            if let Some(costs) = &mut self.costs {
                let step = usize::try_from(costs.below(READING_STEPS.len() as u64)).unwrap();
                test_seam::set_read_time(READING_STEPS[step]);
            }
        }

        /// The refresher reads on between its ticks, as often as the rests after
        /// each page allow.
        fn between_ticks(&mut self) {
            let Some(costs) = &mut self.costs else {
                return;
            };
            for _ in 0..costs.below(DRAINS_BETWEEN_TICKS) {
                if self.at_rest() {
                    return;
                }
                self.now += 1_000;
                // The fast lane runs every other second in between.
                if self.lane == Lane::User && self.now % 2_000 == 0 {
                    self.fast();
                }
                self.full();
                self.stats.continued_drains += 1;
            }
        }

        /// (f): once every wait has run out and every row has had its second look.
        fn check_all_recorded(&mut self) {
            for _ in 0..4 {
                self.now += DAY + crate::refresher::thalamus_payer_join::PAYER_WAIT_MS;
                for _ in 0..4 * self.store_count("SELECT MAX(rowid) FROM session_message", []) {
                    self.full();
                    if self.at_rest() {
                        break;
                    }
                }
            }
            if !self.at_rest() {
                self.fail("the store was not read to its end");
            }
            let missing = self.calls.keys().find(|id| !self.unwatched.contains(*id));
            if let Some(id) = missing {
                self.fail(&format!(
                    "(f) {id} was never recorded; probe {:?}",
                    self.probe()
                ));
            }
        }

        /// One drain of a full tick, and what must hold after it.
        fn full(&mut self) {
            self.draw_cost();
            match &self.reader {
                Reader::User(source) => {
                    source
                        .drain(&self.state, self.now, &STOP)
                        .unwrap_or_else(|error| self.fail(&format!("drain failed: {error:?}")));
                }
                Reader::Declared(source) => {
                    let problem = source
                        .drain_for_health(&self.state, self.now, &STOP)
                        .unwrap_or_else(|error| self.fail(&format!("drain failed: {error:?}")));
                    if let Some(problem) = problem {
                        self.fail(&format!("declared drain reported {problem}"));
                    }
                }
            }
            self.drains += 1;
            self.stats.drains += 1;
            let probe = self.probe().expect("a drained folder has a reader");
            self.trace(|| format!("full: {probe:?}"));
            self.check_steps(probe.vm_steps);
            for (calls, first) in test_seam::take_faults() {
                // A look that a restore cut short reports later what it had found.
                let expected =
                    self.ever_rewritten.contains(&first) || self.unwatched.contains(&first);
                if !expected {
                    self.fail(&format!(
                        "(e) only the second look found {calls} calls, first {first}"
                    ));
                }
            }
            let ledger = self.ledger();
            self.check_gate(&ledger);
            if self.at_rest() {
                self.check_records(&ledger);
                self.check_publish();
                self.stats.checks_at_rest += 1;
            }
        }

        fn run(mut self) -> Stats {
            // Start some histories with a transient call before normal
            // appends, removals and ticks begin to interleave.
            match self.seed % 16 {
                10 => self.check_tracked_completion_at_changed_front(),
                11 => self.check_regrowth_with_missing_boundary(),
                _ => {}
            }
            let crosses_interval = self.seed.is_multiple_of(6);
            if self.streaming {
                self.now += HOUR;
            }
            for step in 0..TICKS {
                self.step = step;
                self.now += MIN_TICK + i64::try_from(self.rng.below(5)).unwrap() * 60_000;
                let crossing = crosses_interval && step < 2;
                if step >= STREAM_PROOF_TICKS && self.files.chance(8) {
                    // Hours pass, so the second look falls among the other events.
                    self.now += 7 * HOUR;
                }
                if (!self.streaming || step >= STREAM_PROOF_TICKS) && !crossing {
                    for _ in 0..self.rng.below(4) {
                        self.mutate();
                    }
                }
                if step >= STREAM_PROOF_TICKS && self.files.chance(8) {
                    self.change_file();
                    self.check_gate(&self.ledger());
                }
                if self.lane == Lane::User {
                    for _ in 0..self.rng.below(3) {
                        self.fast();
                    }
                }
                if self.late_rows {
                    // The scheduler reads the fast lane and the full drain at
                    // different times; a call can finish in between.
                    self.insert_finished(self.now - 1_000);
                }
                if self.streaming || crossing {
                    if let Some(previous) = self.stream_open.take() {
                        if self.lane == Lane::Declared {
                            // A missing payer record would hold the gate for
                            // a different reason than the open call.
                            self.record_payer(&previous.id);
                        }
                        self.complete(previous);
                    }
                    if self.streaming || step == 0 {
                        // The first read covers a day ending at T0. A
                        // crossing call appears after that read but began in-day.
                        let created_at = if crossing { T0 - 180_000 } else { self.now };
                        let id = self.insert("assistant", self.now, &payload(created_at, None));
                        self.stream_open = Some(OpenCall {
                            id,
                            created_at,
                            without_tokens: false,
                            compaction: false,
                        });
                    }
                }
                self.full();
                self.between_ticks();
                if let Some(saves) = self.restarts {
                    self.restart(saves);
                }
                if crossing && step == 0 && self.gate_passes(T0) {
                    self.fail("(b) the day opened with its cross-interval call still unread");
                }
                if self.streaming && step + 1 == STREAM_PROOF_TICKS && self.stats.stream_checks == 0
                {
                    self.fail("(e) no day became covered during the uninterrupted stream");
                }
            }
            self.check_all_recorded();
            self.stats
        }
    }

    pub(super) fn run_seed(lane: Lane, seed: u64) -> Stats {
        test_seam::set_page_limits(Some((PAGE, LOOK_BACK)));
        let mut stats = World::new(lane, seed).run();
        test_seam::set_read_time(Duration::ZERO);
        if seed.is_multiple_of(8) {
            // A store of its own, so that the random histories (including named
            // failing seeds) don't depend on these forced events.
            let mut world = World::new(lane, seed);
            world.costs = None;
            test_seam::set_read_time(Duration::ZERO);
            stats.second_shrinks += world.check_reads_after_session_deletions().second_shrinks;
        }
        test_seam::set_page_limits(None);
        test_seam::set_read_time(Duration::ZERO);
        stats
    }

    pub(super) fn run_seeds(lane: Lane, default: std::ops::Range<u64>) {
        let seeds = std::env::var("ASTROCYTE_V2_ORACLE_SEEDS")
            .ok()
            .and_then(|range| {
                let (first, end) = range.split_once("..")?;
                Some(first.parse().ok()?..end.parse().ok()?)
            })
            .unwrap_or(default);
        let count = seeds.end - seeds.start;
        let mut total = Stats::default();
        // Every seed has its own store, and its clock and limits belong to its
        // thread, so several run at once.
        let left = std::sync::Mutex::new(seeds);
        let finished = std::sync::Mutex::new(Vec::new());
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| loop {
                    let Some(seed) = left.lock().unwrap().next() else {
                        break;
                    };
                    let stats = run_seed(lane, seed);
                    finished.lock().unwrap().push(stats);
                });
            }
        });
        for stats in finished.into_inner().unwrap() {
            total.drains += stats.drains;
            total.max_steps = total.max_steps.max(stats.max_steps);
            total.checks_at_rest += stats.checks_at_rest;
            total.stream_checks += stats.stream_checks;
            total.continued_drains += stats.continued_drains;
            total.restarts += stats.restarts;
            total.anchor_session_deletions += stats.anchor_session_deletions;
            total.oldest_session_deletions += stats.oldest_session_deletions;
            total.tracked_completions_at_changed_front +=
                stats.tracked_completions_at_changed_front;
            total.regrowths_with_missing_boundary += stats.regrowths_with_missing_boundary;
            total.reused_top_rowids += stats.reused_top_rowids;
            total.second_shrinks += stats.second_shrinks;
            total.restores_in_place += stats.restores_in_place;
            total.restores_to_a_new_file += stats.restores_to_a_new_file;
            total.copies += stats.copies;
            total.turned_around += stats.turned_around;
            total.slept += stats.slept;
            total.found_by_look += stats.found_by_look;
            total.unwatched += stats.unwatched;
            total.ran_compactions += stats.ran_compactions;
            total.billed_compactions += stats.billed_compactions;
        }
        eprintln!("OpenCode 2 oracle, {lane:?} lane: {count} seeds passed, {total:?}");
        // Without these events the test would prove nothing about them.
        if count >= 24 {
            for (event, times) in [
                ("continued", total.continued_drains),
                ("slept", total.slept),
                ("ran compactions", total.ran_compactions),
                ("billed compactions", total.billed_compactions),
                ("in place", total.restores_in_place),
                ("new file", total.restores_to_a_new_file),
                ("copies", total.copies),
                ("turned around", total.turned_around),
                ("found by the look", total.found_by_look),
                ("reused rowids", total.reused_top_rowids),
                ("deleted front", total.oldest_session_deletions),
            ] {
                assert!(times > 0, "{event}: {total:?}");
            }
        }
    }
}

#[test]
fn v2_oracle_user_store_random_interleavings() {
    oracle::run_seeds(oracle::Lane::User, DEFAULT_SEEDS);
}

#[test]
fn v2_oracle_declared_store_random_interleavings() {
    oracle::run_seeds(oracle::Lane::Declared, DEFAULT_SEEDS);
}

#[test]
fn v2_oracle_seed_534_recovers_partial_top_reuse() {
    oracle::run_seed(oracle::Lane::User, 534);
}

#[test]
fn v2_oracle_seed_792_reads_again_after_a_shrink() {
    oracle::run_seed(oracle::Lane::User, 792);
}

#[test]
fn v2_oracle_seed_1_declared_covers_days_during_streaming() {
    let stats = oracle::run_seed(oracle::Lane::Declared, 1);
    assert!(stats.stream_checks > 0);
}

// Appends larger than a page stall the gate again after it had passed.
#[test]
fn v2_oracle_seed_61_tracks_a_new_wait_after_publication() {
    oracle::run_seed(oracle::Lane::User, 61);
}

#[test]
fn v2_oracle_seed_531_tracks_a_new_wait_after_publication() {
    oracle::run_seed(oracle::Lane::User, 531);
}

#[test]
fn v2_oracle_seed_806_tracks_a_new_wait_after_publication() {
    oracle::run_seed(oracle::Lane::User, 806);
}

#[test]
fn v2_oracle_seed_889_tracks_a_new_declared_wait_after_publication() {
    oracle::run_seed(oracle::Lane::Declared, 889);
}

#[test]
fn v2_oracle_seed_1234_tracks_a_new_wait_after_publication() {
    oracle::run_seed(oracle::Lane::User, 1234);
}

/// Found by the oracle in an earlier reader: after a burst of appends larger than a
/// page, the multiplier gate passed with a finished call unread.
#[test]
fn v2_oracle_seed_9_tail_burst_keeps_the_source_pending() {
    oracle::run_seed(oracle::Lane::User, 9);
}

/// Found by the oracle in an earlier reader: a commit cleared the pending flag
/// although rows that arrived meanwhile were unread, one of them a finished call.
#[test]
fn v2_oracle_seed_2877_keeps_newer_rows_pending() {
    oracle::run_seed(oracle::Lane::User, 2877);
}

/// Found by the oracle in an earlier reader: once a call was in flight, the gate
/// stayed closed long after everything had been read.
#[test]
fn v2_oracle_seed_159_passes_the_gate_once_everything_is_read() {
    oracle::run_seed(oracle::Lane::User, 159);
}
