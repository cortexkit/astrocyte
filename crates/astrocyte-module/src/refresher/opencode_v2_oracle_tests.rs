// Included into the tests of `opencode_v2_source.rs`.
//
// A seeded model checker for the OpenCode 2 reader. Each seed builds a small
// synthetic store and runs a random interleaving of what OpenCode and the
// module do to it: appended user rows and open assistant rows, in-place
// completions of open rows (anywhere, including inside a running sweep),
// user rows rewritten into finished assistant calls, restarts, deletions of
// sessions holding a sweep anchor, oldest-session deletions, and rare
// compactions that renumber rowids. Some seeds also delete the newest session
// and check appends below the old top, including a replacement session that
// disappears before a sweep. During a replay they can shrink the top again,
// with or without a tail poll before the next append, or leave a gap between
// the replay target and the newest page before appending a transient call.
// They also reuse the top rowid while a tracked call remains above the first
// rewind page. Some histories delete the first session while a tracked call
// finishes, or leave the old boundary empty after shrinking and regrowing the
// top. In both cases the call's session disappears after the next poll.
// Other events include
// payer records arriving for finished calls (the record of which login paid
// for a call, which a declared store's call waits for before it is billed),
// and drains of the fast lane and the maintenance lane. Some seeds replace one in-flight assistant call
// with the next just before each maintenance drain. The rowid window, the
// per-drain instruction budget and the page limit are shrunk, so a store of a
// few thousand rows needs as many windows as a large real one.
//
// Two seeds in five also draw what each full pass costs to read, from nothing
// to hours of the interval that follows it. Costly passes end their pages by
// time, continue between ticks as the refresher lets them, and are followed by
// long intervals in which the same edits, deletions and restarts go on. A
// second generator draws the costs, so the other seeds keep their histories.
//
// In two seeds in seven, some of the calls are OpenCode's own compactions. Most
// start as `running`, and they end as `completed` or `failed`, with or without
// tokens. One without tokens must never be recorded, and neither must any while
// it runs. In the declared lane none may be recorded at all, nor hold anything
// up, because the payer records carry them. They too have their own generator.
//
// After every step the checker asserts:
// (a) every finished call is recorded within a bounded number of maintenance
//     drains, and never twice;
// (b) the multiplier's source gate never treats a source as drained through
//     a time while a call started before that time is missing from the
//     ledger, except where the documented between-sweep policy applies: an
//     in-place change the module could not have tracked is guaranteed seen
//     only by a sweep that starts after it;
// (c) a sweep that starts from a verified mark finishes within the drains that
//     two walks over the store's keys need, plus those for its new or changed
//     rows, unless time ends its pages;
// (d) each drain's SQLite work stays within the configured budget.
// (e) after a sweep has covered a day, later-starting in-flight calls do not
//     keep that day blocked past a bounded number of maintenance drains;
// (f) no interval between sweeps outlasts the UTC day the last one started in,
//     and it is at most an hour while the reader says that it owes a sweep;
// (g) between sweeps, a tail that has read through the newest row and owes no
//     sweep has recorded every finished call, except the untracked changes of
//     (b). So a longer interval delays no call that the tail can see;
// (h) at the end of the history, every finished call is recorded.
//
// A failure names the seed. `ASTROCYTE_V2_ORACLE_SEEDS=first..end` replaces
// the default seed range. The default is kept small because the suite runs on
// every push: 150 seeds per lane added about nine minutes to the module suite.
// Run a few thousand seeds before changing the OpenCode 2 reader or the
// multiplier gate (3,150 per lane passed when this test was written), and add
// any failing seed as a named regression test, as seeds 9, 159 and 2877 are.
// Windows CI runs fewer seeds: each seed's SQLite file work there is several
// times slower, and 24 seeds per lane pushed its job past its time limit. The
// oracle exercises no platform-specific code, so Linux and macOS CI keep the
// full default.
const DEFAULT_SEEDS: std::ops::Range<u64> = if cfg!(windows) { 0..4 } else { 0..24 };

mod oracle {
    use super::*;
    use crate::refresher::full_pass_schedule::test_clock;
    use crate::refresher::harness_drain::HarnessSource;
    use crate::refresher::opencode_thalamus_source::OpenCodeThalamusSource;
    use rusqlite::OptionalExtension;
    use std::collections::{HashMap, HashSet};
    use std::path::Path;

    /// The `type` of OpenCode's own calls for a summary of the chat.
    const COMPACTION: &str = "compaction";
    const WINDOW: i64 = 32;
    const VM_BUDGET: u64 = 8_000;
    const PAGE: usize = 64;
    const SEED_ROWS: i64 = 64;
    const HISTORY: i64 = 1_500;
    const TICKS: usize = 150;
    const STREAM_PROOF_TICKS: usize = 24;
    const T0: i64 = 1_000 * FULL_INTERVAL;
    const MIN_TICK: i64 = 2 * 60_000;
    /// Drains for a sweep over history at or below the mark, with nothing new.
    const HISTORY_SWEEP_DRAINS: i64 = 10;
    /// SQLite steps to list one key. A sweep that starts cold also looks for
    /// sleeping calls, which takes a third more than otherwise.
    const KEY_STEPS_PER_ROW: i64 = 14;
    /// A drain may finish the window it started past the budget, then read
    /// one page of rows.
    const DRAIN_OVERSHOOT: u64 = 25_000;
    const DAY: i64 = 24 * FULL_INTERVAL;
    /// Drains between two ticks while a pass goes on.
    const DRAINS_BETWEEN_TICKS: u64 = 48;
    /// How far the clock advances, and at every how many looks at it. A page
    /// looks before each window. Every step but the first ends the page, after
    /// one window or after a few, and a sweep's steps add up to an interval of
    /// about an hour, several hours or more than a day.
    const READING_STEPS: [(Duration, u32); 4] = [
        (Duration::ZERO, 1),
        (Duration::from_millis(600), 1),
        (Duration::from_millis(1_500), 10),
        (Duration::from_secs(60), 10),
    ];
    /// One tail page plus point lookups for open rows.
    const TAIL_STEPS_PER_ROW: u64 = 400;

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
        since_drain: i64,
        /// Set while the call is covered by the between-sweep policy: the
        /// time of the in-place change the module could not track.
        exempt_since: Option<i64>,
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
            self.without_tokens && now - self.created_at >= QUIET_WINDOW
        }
    }

    struct Sweep {
        started_at: i64,
        start_drain: i64,
        mark: Option<i64>,
        lower: i64,
        calls_above_floor: i64,
        /// Whether time may have ended its pages, so that each reads one window.
        costly: bool,
        /// A compaction renumbered the rows while it ran.
        compacted: bool,
        /// The store's first message when this sweep started.
        front: String,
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
        /// When the last restart dropped the reader's in-memory state.
        restarted_at: i64,
        /// When the last restart or compaction happened.
        disturbed_at: i64,
        /// Whether this seed lands a finished call between the fast reads and
        /// the maintenance drain of every tick.
        late_rows: bool,
        /// Whether a new call starts before every maintenance drain while
        /// the call from the preceding tick finishes.
        streaming: bool,
        /// Draws what each sweep costs, in seeds whose sweeps cost anything.
        costs: Option<Rng>,
        /// Draws which calls are compactions and how they end, in seeds with any.
        compactions: Option<Rng>,
        /// The compactions that must not be recorded: they still run, ended
        /// without tokens or are in a declared store.
        unrecorded: HashSet<String>,
        /// Whether each finished call's payer record arrives at once. (g) can
        /// say nothing about a declared store while a call waits for one.
        prompt_payers: bool,
        /// The start of the last completed sweep and the mark it stored.
        last_sweep: Option<(i64, i64)>,
        /// That sweep may have started over: rows were renumbered, or the first
        /// session was deleted, which a sweep survives only with its anchors.
        last_sweep_disturbed: bool,
        /// The drain since which that sweep's start has been covered, and the
        /// last rowid read by then.
        covered_since: Option<(i64, i64)>,
        step: usize,
        next_id: i64,
        drains: i64,
        calls: HashMap<String, Call>,
        open: Vec<OpenCall>,
        stream_open: Option<OpenCall>,
        /// Open rows whose rowid changed in a compaction, until a sweep that
        /// started afterwards completes.
        moved_open: HashMap<String, i64>,
        sweep: Option<Sweep>,
        stats: Stats,
    }

    #[derive(Default, Debug)]
    pub(super) struct Stats {
        pub sweeps: usize,
        pub completed_sweeps: usize,
        pub marked_sweeps: usize,
        pub max_marked_sweep_drains: i64,
        /// The most drains a marked sweep took beyond what its new and
        /// changed rows explain.
        pub max_history_part: i64,
        pub max_maintenance_steps: u64,
        pub max_tail_steps: u64,
        pub max_record_delay: i64,
        /// Drains at which (e) found a sweep's start covered.
        pub covered_checks: u64,
        /// The most drains (e) waited for the gate to pass once covered.
        pub max_publish_delay: i64,
        pub late_row_seeds: usize,
        pub device_restarts: usize,
        pub anchor_session_deletions: usize,
        pub oldest_session_deletions: usize,
        pub front_prunes_during_sweep: usize,
        pub tracked_completions_at_changed_front: usize,
        pub regrowths_with_missing_boundary: usize,
        pub reused_top_rowids: usize,
        pub newest_session_deletions: usize,
        pub short_regrowth_calls: usize,
        pub open_above_rewind_page: usize,
        pub transient_replay_appends: usize,
        pub replay_append_bursts: usize,
        pub replay_gaps_after_target: usize,
        pub second_shrinks_seen_before_append: usize,
        pub second_shrinks_with_same_poll_append: usize,
        /// Successful checks of (e) with the streaming call still open.
        pub stream_publish_checks: u64,
        /// Drains without a sweep more than an hour after the last one.
        pub drains_in_long_intervals: usize,
        /// The longest time from the end of a sweep to a drain without one.
        pub longest_interval_ms: i64,
        /// Drains that ran between ticks to continue a sweep.
        pub continued_drains: usize,
        /// Calls that finished after they had been quiet for an hour.
        pub slept: usize,
        /// Successful checks of (g).
        pub tail_checks: usize,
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
            writer.pragma_update(None, "journal_mode", "MEMORY").unwrap();
            writer.pragma_update(None, "synchronous", "OFF").unwrap();
            writer
                .execute_batch(
                    "CREATE TABLE session_v2(id TEXT PRIMARY KEY,directory TEXT,path TEXT);
                     INSERT INTO session_v2 VALUES ('session','/work','/work');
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
                restarted_at: T0,
                disturbed_at: T0,
                late_rows: false,
                streaming: false,
                costs: None,
                compactions: None,
                unrecorded: HashSet::new(),
                prompt_payers: false,
                last_sweep: None,
                last_sweep_disturbed: false,
                covered_since: None,
                step: 0,
                next_id: 0,
                drains: 0,
                calls: HashMap::new(),
                open: Vec::new(),
                stream_open: None,
                moved_open: HashMap::new(),
                sweep: None,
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
            world.stats.late_row_seeds = usize::from(world.late_rows);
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
                eprintln!("[seed {} step {} drain {} now {}] {}", self.seed, self.step,
                    self.drains, self.now, what());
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

        fn insert_in_session(&mut self, session: &str, kind: &str, updated: i64, data: &str) -> String {
            self.next_id += 1;
            let id = format!("{}-{}", &kind[..1], self.next_id);
            self.writer
                .execute(
                    "INSERT INTO session_message VALUES (?1,?2,?3,?4,?5,?5,?6)",
                    params![id, session, kind, self.next_id, updated, data],
                )
                .unwrap();
            let rowid = self.writer.last_insert_rowid();
            self.trace(|| format!("insert {id} at rowid {rowid}: {data}"));
            id
        }

        /// Many windows of settled history for the initial unmarked sweep.
        fn seed_history(&mut self) {
            self.writer.execute_batch("BEGIN").unwrap();
            for index in 0..HISTORY {
                let at = T0 - 2 * FULL_INTERVAL - (HISTORY - index) * 1_000;
                if self.rng.chance(10) {
                    let id = self.insert("assistant", at, &payload(at - 500, Some(at)));
                    self.calls.insert(
                        id,
                        Call {
                            created_at: at - 500,
                            completed_at: at,
                            since_drain: 0,
                            exempt_since: None,
                            slept: false,
                        },
                    );
                } else {
                    self.insert("user", at, "{}");
                }
            }
            self.writer.execute_batch("COMMIT").unwrap();
            // Metadata takes a few budgeted drains. Also allow a drain for
            // each below-cursor window and each payload page.
            let page = i64::try_from(PAGE).unwrap();
            let limit = 2 * HISTORY_SWEEP_DRAINS
                + (HISTORY + WINDOW - 1) / WINDOW
                + (HISTORY + page - 1) / page;
            for _ in 0..limit {
                self.maintenance();
                if self.sweep.is_none() && self.stats.sweeps > 0 {
                    break;
                }
            }
            if self.stats.sweeps == 0 || self.sweep.is_some() {
                self.fail(&format!(
                    "the first unmarked sweep did not finish in {limit} drains"
                ));
            }
        }

        fn probe(&self) -> Option<SweepProbe> {
            match &self.reader {
                Reader::User(source) => Some(source.sweep_probe()),
                Reader::Declared(source) => source.single_v2_probe(),
            }
        }

        fn cursor(&self) -> (i64, Option<i64>) {
            let sql = match self.lane {
                Lane::User => "SELECT consumed_ordinal,open_row_floor FROM source_runtime WHERE source_key=?1",
                Lane::Declared => "SELECT consumed_ordinal,open_row_floor FROM declared_store_cursor WHERE source_key=?1",
            };
            self.state
                .with_conn(|conn| {
                    Ok(conn
                        .query_row(sql, [self.source_key()], |row| {
                            Ok((row.get::<_, Option<i64>>(0)?, row.get(1)?))
                        })
                        .unwrap_or((None, None)))
                })
                .map(|(lower, floor)| (lower.unwrap_or(0), floor))
                .unwrap()
        }

        fn stored_mark(&self) -> Option<i64> {
            let sql = match self.lane {
                Lane::User => "SELECT sweep_mark_rowid FROM source_runtime WHERE source_key=?1",
                Lane::Declared => {
                    "SELECT sweep_mark_rowid FROM declared_store_cursor WHERE source_key=?1"
                }
            };
            self.state
                .with_conn(|conn| {
                    Ok(conn
                        .query_row(sql, [self.source_key()], |row| row.get(0))
                        .unwrap_or(None))
                })
                .unwrap()
        }

        fn front(&self) -> String {
            self.writer
                .query_row("SELECT id FROM session_message ORDER BY rowid LIMIT 1", [], |row| row.get(0))
                .unwrap()
        }

        fn store_count(&self, sql: &str, values: impl rusqlite::Params) -> i64 {
            self.writer.query_row(sql, values, |row| row.get(0)).unwrap()
        }

        fn ledger(&self) -> HashSet<String> {
            let refs = self
                .state
                .with_conn(|conn| {
                    let mut statement = conn
                        .prepare_cached("SELECT producer_ref,COUNT(*) FROM usage_event GROUP BY producer_ref")
                        .unwrap();
                    let rows = statement
                        .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)))
                        .unwrap()
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .unwrap();
                    Ok(rows)
                })
                .unwrap();
            if let Some((id, _)) = refs.iter().find(|(_, count)| *count > 1) {
                self.fail(&format!("(a) {id} is recorded twice"));
            }
            refs.into_iter()
                .map(|(reference, _)| {
                    let id = reference.strip_prefix("compaction:").unwrap_or(&reference);
                    if self.unrecorded.contains(id) {
                        self.fail(&format!("the compaction {id} must not be recorded"));
                    }
                    if (id != reference) != id.starts_with("c-") {
                        self.fail(&format!("{id} is recorded as {reference}"));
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
                .filter(|(_, call)| call.exempt_since.is_none() && !call.slept)
                .map(|(id, call)| (id, call.created_at));
            let open = self
                .open_calls()
                .filter(|call| !self.moved_open.contains_key(&call.id) && !call.sleeps(self.now))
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
                         (rowid, updated) {row:?}, max rowid {}, probe {:?}, sweep {:?}",
                        created + 1,
                        self.store_count("SELECT MAX(rowid) FROM session_message", []),
                        self.probe(),
                        self.sweep.as_ref().map(|sweep| (sweep.started_at, sweep.mark)),
                    ));
                }
            }
        }

        /// (a): a sweep that started after a call finished has read it. Sweeps
        /// start at least daily and each is bounded, so this bounds the wait.
        fn check_records(&mut self, sweep_started_at: i64) {
            let ledger = self.ledger();
            // A declared store holds a call that has no payer record yet for
            // a bounded wait, which a restart begins again. Such a call was
            // read; a later sweep checks it again.
            let waiting = self.probe().is_some_and(|probe| probe.waiting > 0);
            let held = |call: &Call| {
                waiting
                    && self.now
                        < call.completed_at.max(self.restarted_at)
                            + crate::refresher::thalamus_payer_join::PAYER_WAIT_MS
                            + FULL_INTERVAL
            };
            for (id, call) in &self.calls {
                // A compaction during the sweep may have moved the row
                // behind it; only a sweep that starts later must find it.
                let moved_during = call.exempt_since.is_some_and(|at| at > sweep_started_at);
                if ledger.contains(id)
                    || call.completed_at > sweep_started_at
                    || moved_during
                    || held(call)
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
                    "(a) {id} finished at {} and a sweep that started at {sweep_started_at} \
                     completed without recording it; row (rowid, type, updated) {row:?}, \
                     cursor (lower, floor) {:?}, max rowid {}, probe {:?}",
                    call.completed_at,
                    self.cursor(),
                    self.store_count("SELECT MAX(rowid) FROM session_message", []),
                    self.probe(),
                ));
            }
            self.calls.retain(|id, call| {
                let keep = !ledger.contains(id);
                if !keep {
                    let delay = self.drains - call.since_drain;
                    self.stats.max_record_delay = self.stats.max_record_delay.max(delay);
                }
                keep
            });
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
            let rng = self.compactions.as_mut().expect("this seed has compactions");
            let status = if rng.chance(60) { "completed" } else { "failed" };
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

        fn finish(&mut self, id: String, created_at: i64, exempt: bool) {
            if self.prompt_payers {
                self.record_payer(&id);
            }
            let exempt_since = (exempt || self.moved_open.contains_key(&id)).then_some(self.now);
            self.calls.insert(
                id,
                Call {
                    created_at,
                    completed_at: self.now,
                    since_drain: self.drains,
                    exempt_since,
                    slept: false,
                },
            );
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
            let session_id: String = self.writer.query_row(
                "SELECT session_id FROM session_message WHERE id=?1", [step], |row| row.get(0),
            ).unwrap();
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
                    let id = self.insert(COMPACTION, now, &compaction_payload(now, "running", false));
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
                        data = data.replace(r#""tokens":{"input":10,"output":1}"#, r#""tokens":null"#);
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
                        let index = usize::try_from(self.rng.below(self.open.len() as u64)).unwrap();
                        let call = self.open.swap_remove(index);
                        self.complete(call);
                    }
                }
                84..=88 => {
                    // Rewrite a user row into a finished call. The module
                    // keeps no state for user rows, so only a later sweep
                    // can see this.
                    let row: Option<(i64, String)> = self
                        .writer
                        .query_row(
                            "SELECT rowid,id FROM session_message WHERE type='user'
                             AND rowid>(SELECT MIN(rowid) FROM session_message)
                             ORDER BY rowid LIMIT 1 OFFSET ?1",
                            [i64::try_from(self.rng.below(u64::try_from(HISTORY).unwrap())).unwrap()],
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
                        self.restart_with_changed_device();
                    } else {
                        self.trace(|| "restart".into());
                    }
                    self.restarted_at = now;
                    self.disturbed_at = now;
                    self.reader = Self::open_reader(self.lane, &self.home);
                    self.sweep = None;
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

        fn restart_with_changed_device(&mut self) {
            self.trace(|| "restart with changed device".into());
            let table = match self.lane {
                Lane::User => "source_runtime",
                Lane::Declared => "declared_store_cursor",
            };
            // Both lanes have one cursor. Change only the first device digit.
            let changed = self
                .state
                .with_conn(|conn| {
                    conn.execute(
                        &format!(
                            "UPDATE {table} SET file_identity=
                         (CASE substr(file_identity,1,1) WHEN '0' THEN '1' ELSE '0' END)
                         || substr(file_identity,2)
                         WHERE source_key=?1 AND file_identity IS NOT NULL"
                        ),
                        [self.source_key()],
                    )
                    .map_err(|e| e.to_string())
                })
                .unwrap();
            self.stats.device_restarts += changed;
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
                self.stats.front_prunes_during_sweep += usize::from(self.sweep.is_some());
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
            self.writer.execute(
                "INSERT INTO session_v2 VALUES (?1,'/work','/work')", [&new_session],
            ).unwrap();
            let id = self.insert_in_session(&new_session, "assistant", now, &payload(now, Some(now)));
            assert!(self.writer.last_insert_rowid() <= top);
            if self.lane == Lane::Declared {
                self.record_payer(&id);
            }
            self.finish(id, now, false);
            self.stats.reused_top_rowids += 1;
        }

        fn tail_only(&mut self) -> SweepProbe {
            let before = self.probe().unwrap();
            match self.lane {
                Lane::User => self.fast(),
                // Declared folders tail from their full ticks between sweeps;
                // their fast lane only processes payer joins.
                Lane::Declared => self.maintenance(),
            }
            let after = self.probe().unwrap();
            if after.in_sweep || after.last_full != before.last_full {
                self.fail("expected a tail poll without a sweep");
            }
            after
        }

        fn check_tail_after_session_deletions(mut self) -> (usize, bool, bool) {
            self.now += 1;
            let regrowth_calls = 3 + usize::from(self.seed.is_multiple_of(3));
            let top = "user-only-top";
            self.writer
                .execute("INSERT INTO session_v2 VALUES (?1,'/top','/top')", [top])
                .unwrap();
            for _ in 0..regrowth_calls + 2 {
                self.insert_in_session(top, "user", self.now, "{}");
            }
            let old_top = self.writer.last_insert_rowid();
            assert_eq!(self.tail_only().tail.map(|(_, end)| end), Some(old_top));
            assert!(self.delete_user_session(top));
            assert_eq!(self.tail_only().tail.map(|(_, end)| end), Some(HISTORY));
            for _ in 0..regrowth_calls {
                self.now += 1;
                let session = format!("regrowth-{}", self.next_id + 1);
                self.writer
                    .execute(
                        "INSERT INTO session_v2 VALUES (?1,'/new','/new')",
                        [&session],
                    )
                    .unwrap();
                let id = self.insert_in_session(
                    &session,
                    "assistant",
                    self.now,
                    &payload(self.now, Some(self.now)),
                );
                assert!(self.writer.last_insert_rowid() < old_top);
                if self.lane == Lane::Declared {
                    self.record_payer(&id);
                }
                self.finish(id.clone(), self.now, false);
                self.tail_only();
                if !self.ledger().contains(&id) {
                    self.fail(&format!("short top regrowth did not record {id}"));
                }
            }

            self.check_transient_regrowth(top);

            // Delete the page-ending rows and the recent top identities, then
            // fill the old top again. The open call stays beyond two pages.
            let live = "rewind-with-open";
            self.writer
                .execute(
                    "INSERT INTO session_v2 VALUES (?1,'/live','/live'),(?2,'/top','/top')",
                    [live, top],
                )
                .unwrap();
            let mut open = None;
            self.writer.execute_batch("BEGIN").unwrap();
            for offset in 1..=4 * PAGE {
                if offset == 3 * PAGE - 1 {
                    let id = self.insert_in_session(
                        live,
                        "assistant",
                        self.now,
                        &payload(self.now, None),
                    );
                    let rowid = self.writer.last_insert_rowid();
                    self.open.push(OpenCall {
                        id: id.clone(),
                        created_at: self.now,
                        without_tokens: false,
                        compaction: false,
                    });
                    open = Some((id, rowid));
                } else {
                    let session = if offset % PAGE == 0 || offset > 4 * PAGE - 16 {
                        top
                    } else {
                        live
                    };
                    self.insert_in_session(session, "user", self.now, "{}");
                }
            }
            self.writer.execute_batch("COMMIT").unwrap();
            let (id, open_rowid) = open.unwrap();
            let old_top = self.writer.last_insert_rowid();
            for _ in 0..4 {
                self.tail_only();
            }
            let before = self.probe().unwrap();
            assert_eq!(before.tail.map(|(_, end)| end), Some(old_top));
            assert_eq!(before.open, 1);
            assert!(self.delete_user_session(top));
            for _ in 1..16 {
                self.insert_in_session(top, "user", self.now, "{}");
            }
            let reused = self.insert("assistant", self.now, &payload(self.now, Some(self.now)));
            assert_eq!(self.writer.last_insert_rowid(), old_top);
            if self.lane == Lane::Declared {
                self.record_payer(&reused);
            }
            self.finish(reused.clone(), self.now, false);
            let rewind = self.tail_only();
            assert!(rewind.tail.is_some_and(|(_, end)| end < open_rowid));
            assert_eq!(rewind.open, 1);
            self.now += 1;
            let burst = self.seed % 16 == 8;
            let append_session = "append-during-replay";
            let appended = self.append_during_replay(append_session, burst);
            if self.lane == Lane::Declared {
                self.record_payer(&id);
            }
            let call = self.open.pop().unwrap();
            self.complete(call);
            let after = self.tail_only();
            assert!(after.tail.is_some_and(|(_, end)| end < open_rowid));
            let ledger = self.ledger();
            if !ledger.contains(&id) {
                self.fail(&format!("rewind dropped tracked call {id} above its page"));
            }
            if burst {
                assert!(!ledger.contains(&appended), "read past one append page");
            } else {
                self.delete_session(append_session);
                if !ledger.contains(&appended) {
                    self.fail(&format!(
                        "replay lost appended call {appended} before deletion"
                    ));
                }
            }
            self.delete_session(live);
            for _ in 0..4 {
                self.tail_only();
            }
            let ledger = self.ledger();
            if !ledger.contains(&reused) {
                self.fail(&format!(
                    "rewind did not record {reused} at the reused top rowid"
                ));
            }
            if !ledger.contains(&appended) {
                self.fail(&format!(
                    "tail did not record {appended} after catching up to the append burst"
                ));
            }
            let poll_before_append = self.seed % 32 < 16;
            self.check_second_shrink(poll_before_append);
            self.check_replay_join_after_burst();
            (regrowth_calls + 1, burst, poll_before_append)
        }

        fn append_during_replay(&mut self, session: &str, burst: bool) -> String {
            let leading_rows = 1 + self.rng.below(8);
            self.writer.execute_batch("BEGIN").unwrap();
            self.writer
                .execute(
                    "INSERT INTO session_v2 VALUES (?1,'/new','/new')",
                    [session],
                )
                .unwrap();
            for _ in 0..leading_rows {
                self.insert_in_session(session, "user", self.now, "{}");
            }
            let id = self.insert_in_session(
                session,
                "assistant",
                self.now,
                &payload(self.now, Some(self.now)),
            );
            if burst {
                // Keep the call below the newest page until the forward
                // scan reaches it.
                for _ in 0..PAGE {
                    self.insert_in_session(session, "user", self.now, "{}");
                }
            }
            self.writer.execute_batch("COMMIT").unwrap();
            if self.lane == Lane::Declared {
                self.record_payer(&id);
            }
            self.finish(id.clone(), self.now, false);
            id
        }

        fn check_second_shrink(&mut self, poll_before_append: bool) {
            let (_, base) = self.probe().unwrap().tail.unwrap();
            let oldest = "before-first-shrink";
            let middle = "before-second-shrink";
            let newest = "after-second-shrink";
            let jitter = usize::try_from(self.rng.below(16)).unwrap();
            self.fill_replay_suffix(oldest, 4 * PAGE);
            for _ in 0..4 {
                self.tail_only();
            }
            let page = i64::try_from(PAGE).unwrap();
            assert_eq!(self.probe().unwrap().tail.unwrap().1, base + 4 * page);
            self.delete_session(oldest);
            self.fill_replay_suffix(middle, 3 * PAGE);
            assert_eq!(self.tail_only().tail.unwrap().1, base + page);

            // Replace the page boundary as well as removing the old top.
            // Leave enough rows that the forward scan cannot reach the append
            // on its first poll, regardless of when it observes the shrink.
            self.delete_session(middle);
            self.fill_replay_suffix(newest, 2 * PAGE + 16 + jitter);
            if poll_before_append {
                assert_eq!(self.tail_only().tail.unwrap().1, base + page);
            }
            self.now += 1;
            let session = "transient-after-second-shrink";
            let id = self.append_during_replay(session, false);
            let expected_pages = if poll_before_append { 2 } else { 1 };
            assert_eq!(
                self.tail_only().tail.unwrap().1,
                base + expected_pages * page
            );
            self.delete_session(session);
            if !self.ledger().contains(&id) {
                self.fail(&format!("second shrink lost transient call {id}"));
            }
        }

        fn check_replay_join_after_burst(&mut self) {
            let base = self.store_count("SELECT MAX(rowid) FROM session_message", []);
            for _ in 0..3 {
                self.tail_only();
            }
            assert_eq!(self.probe().unwrap().tail.unwrap().1, base);

            let old = "before-replay-gap";
            self.fill_replay_suffix(old, 4 * PAGE);
            for _ in 0..4 {
                self.tail_only();
            }
            let page = i64::try_from(PAGE).unwrap();
            assert_eq!(self.probe().unwrap().tail.unwrap().1, base + 4 * page);
            self.delete_session(old);
            self.fill_replay_suffix("before-append-burst", 3 * PAGE);
            assert_eq!(self.tail_only().tail.unwrap().1, base + page);
            assert_eq!(self.tail_only().tail.unwrap().1, base + 2 * page);

            // Put at least one row between the target and the newest page.
            let jitter = usize::try_from(self.rng.below(16)).unwrap();
            self.fill_replay_suffix("append-burst", PAGE + 1 + jitter);
            assert_eq!(self.tail_only().tail.unwrap().1, base + 3 * page);

            self.now += 1;
            let session = "transient-after-append-burst";
            let id = self.append_during_replay(session, false);
            self.tail_only();
            self.delete_session(session);
            self.tail_only();
            if !self.ledger().contains(&id) {
                self.fail(&format!("replay gap lost transient call {id}"));
            }
        }

        fn fill_replay_suffix(&mut self, session: &str, count: usize) {
            self.writer.execute_batch("BEGIN").unwrap();
            self.writer
                .execute(
                    "INSERT INTO session_v2 VALUES (?1,'/top','/top')",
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
            self.writer
                .execute(
                    "INSERT INTO session_v2 VALUES (?1,'/top','/top'),(?2,'/new','/new')",
                    [top, replacement],
                )
                .unwrap();
            // Replace more than the recent-row list holds, but fit one page.
            for _ in 0..18 + self.rng.below(32) {
                self.insert_in_session(top, "user", self.now, "{}");
            }
            let old_top = self.writer.last_insert_rowid();
            assert_eq!(self.tail_only().tail.map(|(_, end)| end), Some(old_top));
            assert!(self.delete_user_session(top));
            self.insert_in_session(replacement, "user", self.now, "{}");
            let id = self.insert_in_session(
                replacement,
                "assistant",
                self.now,
                &payload(self.now, Some(self.now)),
            );
            assert_eq!(self.writer.last_insert_rowid(), boundary + 2);
            assert!(self.writer.last_insert_rowid() < old_top);
            if self.lane == Lane::Declared {
                self.record_payer(&id);
            }
            self.finish(id.clone(), self.now, false);
            self.tail_only();
            self.tail_only();
            self.delete_session(replacement);
            if !self.ledger().contains(&id) {
                self.fail(&format!("tail lost {id} when short regrowth was deleted before a sweep"));
            }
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
            self.fill_replay_suffix(session, users);
            let created_at = self.now;
            let id = self.insert_in_session(
                session,
                "assistant",
                self.now,
                &payload(created_at, None),
            );
            self.open.push(OpenCall {
                id: id.clone(),
                created_at,
                without_tokens: false,
                compaction: false,
            });
            assert_eq!(self.tail_only().open, 1);

            assert!(self.delete_user_session(&first));
            self.now += 1;
            if self.lane == Lane::Declared {
                self.record_payer(&id);
            }
            let call = self.open.pop().unwrap();
            self.complete(call);
            // The declared lane attempts the tail on a full tick, so it can
            // fall back to a sweep on that same drain.
            match self.lane {
                Lane::User => self.fast(),
                Lane::Declared => self.maintenance(),
            }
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
            self.fill_replay_suffix(top, suffix);
            let old_top = self.writer.last_insert_rowid();
            assert_eq!(self.tail_only().tail.map(|(_, end)| end), Some(old_top));
            assert!(self.delete_user_session(top));
            assert_eq!(
                self.store_count("SELECT MAX(rowid) FROM session_message", []),
                HISTORY
            );

            let call_session = "missing-boundary-call";
            self.fill_replay_suffix(call_session, 0);
            self.now += 1;
            let id = self.insert_in_session(
                call_session,
                "assistant",
                self.now,
                &payload(self.now, Some(self.now)),
            );
            assert_eq!(self.writer.last_insert_rowid(), HISTORY + 1);
            let stays = "regrown-kept";
            self.fill_replay_suffix(stays, suffix - 2);
            let gap = "user-only-boundary-gap";
            self.fill_replay_suffix(gap, 1);
            assert_eq!(self.writer.last_insert_rowid(), old_top);
            self.insert_in_session(stays, "user", self.now, "{}");
            assert!(self.delete_user_session(gap));

            if self.lane == Lane::Declared {
                self.record_payer(&id);
            }
            self.finish(id.clone(), self.now, false);
            self.tail_only();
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

        fn delete_anchored_session(&mut self) {
            let (_, floor) = self.cursor();
            for anchor in self.stored_mark().into_iter().chain(floor) {
                let session: Option<String> = self
                    .writer
                    .query_row(
                        "SELECT session_id FROM session_message WHERE rowid=?1 AND session_id<>'session'",
                        [anchor],
                        |row| row.get(0),
                    )
                    .optional()
                    .unwrap();
                if let Some(session) = session.filter(|session| self.delete_user_session(session)) {
                    self.trace(|| format!("delete session {session} holding anchor {anchor}"));
                    self.stats.anchor_session_deletions += 1;
                    break;
                }
            }
        }

        /// Delete some user rows and renumber every row in order, keeping
        /// the first row, as an offline compaction might.
        fn compact(&mut self) {
            let salt = self.rng.below(5);
            self.trace(|| format!("compact with salt {salt}"));
            self.disturbed_at = self.now;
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
            for call in self.calls.values_mut() {
                // The latest untracked change is the one a later sweep must
                // start after, even for a call already exempt.
                call.exempt_since = Some(self.now);
            }
            for call in self.open.iter().chain(&self.stream_open) {
                self.moved_open.insert(call.id.clone(), self.now);
            }
            // Renumbered rowids invalidate the mark the running sweep began
            // with, so its drains are bounded as for an unmarked sweep.
            if let Some(sweep) = &mut self.sweep {
                sweep.mark = None;
                sweep.compacted = true;
            }
        }

        fn fast(&mut self) {
            let Reader::User(source) = &self.reader else {
                return;
            };
            let looked_up = source.sweep_probe().open as u64;
            let outcome = source
                .drain_in_lane(&self.state, self.now, &STOP, DrainMode::Fast)
                .unwrap_or_else(|error| self.fail(&format!("fast drain failed: {error:?}")));
            let bound = TAIL_STEPS_PER_ROW * (2 * PAGE as u64 + looked_up) + 5_000;
            self.stats.max_tail_steps = self.stats.max_tail_steps.max(outcome.cost.vm_steps);
            self.trace(|| format!("fast: recorded {}, {:?}", outcome.recorded, source.sweep_probe()));
            if outcome.cost.vm_steps > bound {
                self.fail(&format!("(d) a fast drain took {} SQLite steps", outcome.cost.vm_steps));
            }
            self.check_gate(&self.ledger());
        }

        /// Draw the cost of the sweep that the next drain may start. The proof
        /// that a day becomes covered under streaming writes allows few ticks,
        /// so sweeps cost nothing until then.
        fn draw_cost(&mut self) {
            if self.sweep.is_some() || (self.streaming && self.step < STREAM_PROOF_TICKS) {
                return;
            }
            if let Some(costs) = &mut self.costs {
                let step = usize::try_from(costs.below(READING_STEPS.len() as u64)).unwrap();
                let (step, every) = READING_STEPS[step];
                test_clock::set_step_every(step, every);
            }
        }

        /// The refresher continues an unfinished sweep between its ticks, as
        /// often as the rests after each page allow.
        fn between_ticks(&mut self) {
            let Some(costs) = &mut self.costs else {
                return;
            };
            for _ in 0..costs.below(DRAINS_BETWEEN_TICKS) {
                let reads_on = match &self.reader {
                    Reader::User(source) => source.has_unread_history(),
                    Reader::Declared(source) => source.has_unread_history(),
                };
                if !reads_on {
                    return;
                }
                self.now += 1_000;
                // The fast lane runs every other second in between.
                if self.lane == Lane::User && self.now % 2_000 == 0 {
                    self.fast();
                }
                self.maintenance();
                self.stats.continued_drains += 1;
            }
        }

        /// (f) and (g), after a drain.
        fn check_interval(
            &mut self,
            before: Option<SweepProbe>,
            after: SweepProbe,
            ledger: &HashSet<String>,
        ) {
            let Some(before) = before else { return };
            if before.in_sweep || after.in_sweep || before.last_full != after.last_full {
                return;
            }
            // This drain was a tail read.
            let Some(ended) = after.last_full else {
                return;
            };
            let waited = self.now - ended;
            self.stats.longest_interval_ms = self.stats.longest_interval_ms.max(waited);
            self.stats.drains_in_long_intervals += usize::from(waited >= FULL_INTERVAL);
            if before.owed && waited >= FULL_INTERVAL {
                self.fail("(f) an owed sweep did not start within the hour");
            }
            if let (Some((started, _)), Some(read_from)) = (self.last_sweep, after.read_from) {
                // A sweep that starts over proves what it reads from then on.
                if read_from != started && !self.last_sweep_disturbed {
                    self.fail(&format!(
                        "(f) the sweep that started at {started} claims to have read from {read_from}"
                    ));
                }
                if read_from.div_euclid(DAY) != self.now.div_euclid(DAY) {
                    self.fail(&format!(
                        "(f) no sweep has started today; the last one read from {read_from}"
                    ));
                }
            }
            let max = self.store_count("SELECT COALESCE(MAX(rowid),0) FROM session_message", []);
            if after.owed || after.waiting > 0 || after.tail.is_none_or(|(_, end)| end < max) {
                return;
            }
            if let Some((id, call)) = self
                .calls
                .iter()
                .find(|(id, call)| call.exempt_since.is_none() && !ledger.contains(*id))
            {
                self.fail(&format!(
                    "(g) {id} finished at {} and the tail has not recorded it, but no sweep \
                     is owed; probe {after:?}",
                    call.completed_at
                ));
            }
            self.stats.tail_checks += 1;
        }

        /// (h): once every wait has run out, the next sweep leaves no call
        /// behind, whatever the history did.
        fn check_all_recorded(&mut self) {
            self.now += DAY + crate::refresher::thalamus_payer_join::PAYER_WAIT_MS;
            let sweeps = self.stats.completed_sweeps;
            // A running sweep ends first; the one that counts starts after it.
            for _ in 0..4 * self.store_count("SELECT MAX(rowid) FROM session_message", []) {
                self.maintenance();
                if self.stats.completed_sweeps >= sweeps + 2 {
                    break;
                }
                if self.sweep.is_none() {
                    self.now += DAY;
                }
            }
            // A restart begins the wait for a payer record again.
            self.now += crate::refresher::thalamus_payer_join::PAYER_WAIT_MS;
            self.maintenance();
            let ledger = self.ledger();
            if let Some(id) = self.calls.keys().find(|id| !ledger.contains(*id)) {
                self.fail(&format!("(h) {id} was never recorded; probe {:?}", self.probe()));
            }
        }

        fn maintenance(&mut self) {
            self.draw_cost();
            let before = self.probe();
            let (lower, floor) = self.cursor();
            let stored_mark = self.stored_mark();
            let calls_above_floor = self.store_count(
                "SELECT COUNT(*) FROM session_message
                 WHERE type IN ('assistant','compaction') AND rowid>=?1",
                [floor.unwrap_or(0)],
            );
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
            let after = self.probe().expect("a drained folder has a reader");
            self.trace(|| format!("maintenance: {after:?}"));
            let steps = after.vm_steps;
            self.stats.max_maintenance_steps = self.stats.max_maintenance_steps.max(steps);
            let tail = before.is_some_and(|b| !b.in_sweep && b.last_full == after.last_full)
                && !after.in_sweep;
            let limit = if tail {
                TAIL_STEPS_PER_ROW * (2 * PAGE as u64 + before.map_or(0, |b| b.open as u64)) + 5_000
            } else {
                VM_BUDGET + DRAIN_OVERSHOOT
            };
            if steps > limit {
                self.fail(&format!("(d) a maintenance drain took {steps} SQLite steps"));
            }
            let started = before.is_none_or(|b| !b.in_sweep)
                && (after.in_sweep || before.is_none_or(|b| b.last_full != after.last_full));
            if started {
                self.stats.sweeps += 1;
                self.sweep = Some(Sweep {
                    started_at: self.now,
                    start_drain: self.drains,
                    // A sweep still running after its first drain shows the
                    // mark the reader validated; a one-drain sweep needs none.
                    mark: if after.in_sweep {
                        after.verified
                    } else {
                        stored_mark
                    },
                    lower,
                    calls_above_floor,
                    costly: test_clock::step() > Duration::ZERO,
                    compacted: false,
                    front: self.front(),
                });
            }
            if !after.in_sweep {
                if let Some(sweep) = self.sweep.take() {
                    self.sweep_completed(&sweep);
                }
            }
            let ledger = self.ledger();
            self.check_gate(&ledger);
            self.check_interval(before, after, &ledger);
            self.check_publish(&ledger);
        }

        /// (e): once a completed sweep covers the day-end and every call
        /// before it is recorded, later opens don't keep the gate blocked.
        /// The bound allows the tail to read the rows above the sweep's mark, or
        /// above its own place if that is lower, a page per drain, provided no untracked change has happened since.
        fn check_publish(&mut self, ledger: &HashSet<String>) {
            let Some((started, mark)) = self.last_sweep else {
                return;
            };
            // A streaming call may start on the same tick as the sweep.
            // Check a day ending just before it, not at its creation time.
            let end = if self.streaming { started - 1 } else { started };
            let probe = self.probe();
            let covered = self.disturbed_at < started
                && self.moved_open.is_empty()
                && probe.is_some_and(|probe| probe.waiting == 0)
                && self
                    .open_calls()
                    .all(|call| ledger.contains(&call.id) || call.created_at > end)
                && self.calls.iter().all(|(id, call)| {
                    ledger.contains(id) || call.exempt_since.is_some() || call.created_at >= end
                });
            if !covered {
                self.covered_since = None;
                return;
            }
            if probe.is_some_and(|probe| probe.in_sweep) {
                // A running sweep may withhold the cutoff until it completes.
                return;
            }
            let read = probe.and_then(|probe| probe.tail).map_or(mark, |(_, end)| end.min(mark));
            let (since, read) = *self.covered_since.get_or_insert((self.drains, read));
            self.stats.covered_checks += 1;
            if self.gate_passes(end) {
                self.stats.max_publish_delay = self.stats.max_publish_delay.max(self.drains - since);
                // A later burst starts a new wait, not a continuation of
                // the one that ended when the day first became eligible.
                self.covered_since = None;
                if self
                    .stream_open
                    .as_ref()
                    .is_some_and(|call| !ledger.contains(&call.id))
                {
                    self.stats.stream_publish_checks += 1;
                }
                return;
            }
            let max: i64 = self.store_count("SELECT COALESCE(MAX(rowid),0) FROM session_message", []);
            let page = i64::try_from(PAGE).unwrap();
            let allowed = 3 + (max - read).max(0) / page + 1;
            if self.drains - since > allowed {
                self.fail(&format!(
                    "(e) sweep {started} covered day-end {end} and every earlier call is \
                     recorded, but after {} drains the gate still does not pass through it \
                     (mark {mark}, max rowid {max}, probe {probe:?})",
                    self.drains - since
                ));
            }
        }

        fn sweep_completed(&mut self, sweep: &Sweep) {
            self.last_sweep_disturbed = sweep.compacted || sweep.front != self.front();
            self.last_sweep = Some((sweep.started_at, self.stored_mark().unwrap_or(0)));
            self.covered_since = None;
            self.stats.completed_sweeps += 1;
            self.check_records(sweep.started_at);
            for call in self.calls.values_mut() {
                if call.exempt_since.is_some_and(|at| at <= sweep.started_at) {
                    call.exempt_since = None;
                }
            }
            self.moved_open.retain(|_, at| *at > sweep.started_at);
            let drains = self.drains - sweep.start_drain + 1;
            let max: i64 = self.store_count("SELECT COALESCE(MAX(rowid),0) FROM session_message", []);
            let page = i64::try_from(PAGE).unwrap();
            let ceil = |rows: i64, per: i64| (rows.max(0) + per - 1) / per;
            // Allow one drain per window in each pass, even when the reader
            // has to drop its mark after a store change.
            let unmarked_bound = HISTORY_SWEEP_DRAINS + 3 * ceil(max, WINDOW) + 3 * ceil(max, page);
            if drains > unmarked_bound {
                self.fail(&format!("a sweep took {drains} drains over {max} rowids"));
            }
            let Some(mark) = sweep.mark.filter(|_| !sweep.costly) else {
                return;
            };
            let changed = self.store_count(
                "SELECT COUNT(*) FROM session_message WHERE time_updated>=?1",
                [sweep.lower],
            );
            // A sweep walks the keys of the whole store once, and once more if
            // rows changed meanwhile. In a store that has grown to several times
            // its first size, these walks take more than the usual few drains.
            let walk = ceil(max * KEY_STEPS_PER_ROW, i64::try_from(VM_BUDGET).unwrap());
            let history = HISTORY_SWEEP_DRAINS.max(2 * walk + 2);
            let bound = history
                + 3 * ceil(max - mark, WINDOW)
                + 2 * ceil(changed, page)
                + ceil(sweep.calls_above_floor, page);
            self.stats.marked_sweeps += 1;
            self.stats.max_marked_sweep_drains = self.stats.max_marked_sweep_drains.max(drains);
            self.stats.max_history_part = self
                .stats
                .max_history_part
                .max(drains - (bound - history));
            if drains > bound {
                self.fail(&format!(
                    "(c) a sweep from mark {mark} took {drains} drains, over its bound {bound} \
                     (max rowid {max}, {changed} changed rows, {} calls above the floor)",
                    sweep.calls_above_floor
                ));
            }
        }

        fn run(mut self) -> Stats {
            // Start some histories with a transient call before normal
            // appends, removals and maintenance ticks begin to interleave.
            match self.seed % 16 {
                10 => self.check_tracked_completion_at_changed_front(),
                11 => self.check_regrowth_with_missing_boundary(),
                _ => {}
            }
            let crosses_interval = self.seed.is_multiple_of(6);
            if self.streaming {
                // Start a sweep from the saved mark under streaming writes,
                // before random restarts or older calls can hold the day.
                self.now += FULL_INTERVAL;
            }
            for step in 0..TICKS {
                self.step = step;
                self.now += MIN_TICK + i64::try_from(self.rng.below(5)).unwrap() * 60_000;
                let crossing = crosses_interval && step < 2;
                if (!self.streaming || step >= STREAM_PROOF_TICKS) && !crossing {
                    for _ in 0..self.rng.below(4) {
                        self.mutate();
                    }
                }
                if self.lane == Lane::User {
                    for _ in 0..self.rng.below(3) {
                        self.fast();
                    }
                }
                if self.late_rows {
                    // The scheduler reads the fast lane and drains maintenance
                    // on different ticks; a call can finish in between.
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
                        // The initial sweep covers a day ending at T0. A
                        // crossing call appears after that sweep but began in-day.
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
                self.maintenance();
                self.between_ticks();
                if crossing && step == 0 && self.gate_passes(T0) {
                    self.fail("(b) the day opened with its cross-interval call still unread");
                }
                if self.streaming
                    && step + 1 == STREAM_PROOF_TICKS
                    && self.stats.stream_publish_checks == 0
                {
                    self.fail("(e) no day became covered during the uninterrupted stream");
                }
            }
            self.check_all_recorded();
            self.stats
        }
    }

    pub(super) fn run_seed(lane: Lane, seed: u64) -> Stats {
        opencode_v2::set_sweep_limits_for_tests(Some((WINDOW, VM_BUDGET)));
        set_page_limits_for_tests(Some((PAGE, SEED_ROWS)));
        let mut stats = World::new(lane, seed).run();
        test_clock::set_step(Duration::ZERO);
        if seed.is_multiple_of(8) {
            // Keep the random histories (including named failing seeds)
            // independent of the forced tail interleaving.
            let (short_regrowth_calls, replay_burst, poll_before_second_shrink_append) =
                World::new(lane, seed).check_tail_after_session_deletions();
            stats.short_regrowth_calls = short_regrowth_calls;
            stats.newest_session_deletions = 3;
            stats.reused_top_rowids += 1;
            stats.open_above_rewind_page = 1;
            stats.transient_replay_appends = usize::from(!replay_burst);
            stats.replay_append_bursts = usize::from(replay_burst);
            stats.replay_gaps_after_target = 1;
            stats.second_shrinks_seen_before_append = usize::from(poll_before_second_shrink_append);
            stats.second_shrinks_with_same_poll_append =
                usize::from(!poll_before_second_shrink_append);
        }
        opencode_v2::set_sweep_limits_for_tests(None);
        set_page_limits_for_tests(None);
        test_clock::set_step(Duration::ZERO);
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
            total.sweeps += stats.sweeps;
            total.completed_sweeps += stats.completed_sweeps;
            total.marked_sweeps += stats.marked_sweeps;
            total.max_marked_sweep_drains =
                total.max_marked_sweep_drains.max(stats.max_marked_sweep_drains);
            total.max_history_part = total.max_history_part.max(stats.max_history_part);
            total.max_maintenance_steps =
                total.max_maintenance_steps.max(stats.max_maintenance_steps);
            total.max_tail_steps = total.max_tail_steps.max(stats.max_tail_steps);
            total.max_record_delay = total.max_record_delay.max(stats.max_record_delay);
            total.covered_checks += stats.covered_checks;
            total.max_publish_delay = total.max_publish_delay.max(stats.max_publish_delay);
            total.late_row_seeds += stats.late_row_seeds;
            total.device_restarts += stats.device_restarts;
            total.anchor_session_deletions += stats.anchor_session_deletions;
            total.oldest_session_deletions += stats.oldest_session_deletions;
            total.front_prunes_during_sweep += stats.front_prunes_during_sweep;
            total.tracked_completions_at_changed_front += stats.tracked_completions_at_changed_front;
            total.regrowths_with_missing_boundary += stats.regrowths_with_missing_boundary;
            total.reused_top_rowids += stats.reused_top_rowids;
            total.newest_session_deletions += stats.newest_session_deletions;
            total.short_regrowth_calls += stats.short_regrowth_calls;
            total.open_above_rewind_page += stats.open_above_rewind_page;
            total.transient_replay_appends += stats.transient_replay_appends;
            total.replay_append_bursts += stats.replay_append_bursts;
            total.replay_gaps_after_target += stats.replay_gaps_after_target;
            total.second_shrinks_seen_before_append += stats.second_shrinks_seen_before_append;
            total.second_shrinks_with_same_poll_append +=
                stats.second_shrinks_with_same_poll_append;
            total.stream_publish_checks += stats.stream_publish_checks;
            total.drains_in_long_intervals += stats.drains_in_long_intervals;
            total.longest_interval_ms = total.longest_interval_ms.max(stats.longest_interval_ms);
            total.continued_drains += stats.continued_drains;
            total.slept += stats.slept;
            total.tail_checks += stats.tail_checks;
            total.ran_compactions += stats.ran_compactions;
            total.billed_compactions += stats.billed_compactions;
        }
        eprintln!("OpenCode 2 oracle, {lane:?} lane: {count} seeds passed, {total:?}");
        // Without long intervals this test would prove nothing about them.
        assert!(count < 5 || total.drains_in_long_intervals > 0, "{total:?}");
        assert!(count < 5 || total.continued_drains > 0, "{total:?}");
        assert!(count < 5 || total.slept > 0, "{total:?}");
        assert!(count < 7 || total.ran_compactions > 0, "{total:?}");
        assert!(count < 7 || total.billed_compactions > 0, "{total:?}");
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
fn v2_oracle_seed_792_keeps_an_unverified_shrink_pending() {
    oracle::run_seed(oracle::Lane::User, 792);
}

#[test]
fn v2_oracle_seed_1_declared_covers_days_during_streaming() {
    let stats = oracle::run_seed(oracle::Lane::Declared, 1);
    assert!(stats.stream_publish_checks > 0);
}

// Appends larger than a tail page can stall the gate again after publication.
// The liveness bound starts with each new wait, not the first publication.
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

/// Found by the oracle: a burst of appends larger than a tail page left the
/// tail short of the newest rowid while the last sweep's pending flag was
/// clear, so the multiplier gate passed with a finished call unread.
#[test]
fn v2_oracle_seed_9_tail_burst_keeps_the_source_pending() {
    oracle::run_seed(oracle::Lane::User, 9);
}

/// Found by the oracle: a sweep completed on a drain that had not read rows
/// appended while it ran, one holding a finished call, yet its own commit
/// cleared the pending flag, so the multiplier gate passed with that call
/// unread.
#[test]
fn v2_oracle_seed_2877_sweep_commit_keeps_newer_rows_pending() {
    oracle::run_seed(oracle::Lane::User, 2877);
}

/// Found by the oracle: a sweep that met a call in flight, or a row that
/// changed while it ran, never let the tail publish its start as the cutoff,
/// even after the tail had read those rows and every newer one, so the gate
/// stayed closed until a sweep that met neither.
#[test]
fn v2_oracle_seed_159_tail_publishes_after_changed_rows_are_read() {
    oracle::run_seed(oracle::Lane::User, 159);
}
