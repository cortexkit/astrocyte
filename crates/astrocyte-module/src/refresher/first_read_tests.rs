//! The work between ticks: unread history and pricing that hit its limit.

use super::*;
use crate::state::test_state;
use astrocyte_readers::sessions::opencode_v2::set_sweep_limits_for_tests;
use harness_drain::HarnessSource;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use std::sync::Mutex;

const SECOND: u64 = 1_000;

/// The loop's clock. Only a pause and a fake drain move it.
#[derive(Clone, Default)]
struct Clock(Arc<AtomicU64>);

impl Clock {
    fn ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
    fn advance(&self, ms: u64) {
        self.0.fetch_add(ms, Ordering::SeqCst);
    }
    fn elapsed(&self) -> Duration {
        Duration::from_millis(self.ms())
    }
    fn pause(&self, rest: Duration) {
        self.advance(u64::try_from(rest.as_millis()).unwrap());
    }
}

/// Every full drain as `(source, start, end)`, shared by the test's sources.
type Drains = Arc<Mutex<Vec<(&'static str, u64, u64)>>>;

/// A source with `pages` left, each of which takes `cost_ms`.
struct Paged {
    key: &'static str,
    pages: AtomicUsize,
    cost_ms: u64,
    clock: Clock,
    drains: Drains,
    fast: Mutex<Vec<u64>>,
    /// Drains from this one on fail. The source still knows of its history.
    fails_from: usize,
    stops_in: Option<usize>,
    calls: AtomicUsize,
    flushes: AtomicUsize,
}

impl Paged {
    fn new(key: &'static str, pages: usize, cost_ms: u64, clock: &Clock, drains: &Drains) -> Self {
        Self {
            key,
            pages: AtomicUsize::new(pages),
            cost_ms,
            clock: clock.clone(),
            drains: Arc::clone(drains),
            fast: Mutex::default(),
            fails_from: usize::MAX,
            stops_in: None,
            calls: AtomicUsize::new(0),
            flushes: AtomicUsize::new(0),
        }
    }
}

impl HarnessSource for Paged {
    fn flush_history(&self, _: &SharedState) -> Result<(), String> {
        self.flushes.fetch_add(1, Ordering::SeqCst);
        Err("a source that can't save doesn't keep the next one from it".into())
    }

    fn source_key(&self) -> &'static str {
        self.key
    }

    fn has_unread_history(&self) -> bool {
        self.pages.load(Ordering::SeqCst) > 0
    }

    fn drain_for_health(
        &self,
        state: &SharedState,
        at: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let started = self.clock.ms();
        self.clock.advance(self.cost_ms);
        self.drains
            .lock()
            .unwrap()
            .push((self.key, started, self.clock.ms()));
        harness_drain::ensure_runtime_row(state, self.key)?;
        if self.stops_in == Some(call) {
            stop.store(true, Ordering::Relaxed);
            return Err(SourceDrainError::Stopped);
        }
        if call >= self.fails_from {
            return Err("the store is locked".to_string().into());
        }
        harness_drain::record_requests(state, self.key, &[], at, &|| false)?;
        let left = self.pages.load(Ordering::SeqCst);
        self.pages.store(left.saturating_sub(1), Ordering::SeqCst);
        Ok(None)
    }

    fn drain_fast(&self, _: &SharedState, _: i64, _: &AtomicBool) -> Result<(), SourceDrainError> {
        self.fast.lock().unwrap().push(self.clock.ms());
        Ok(())
    }
}

fn drains_of(drains: &Drains, key: &str) -> Vec<(u64, u64)> {
    drains
        .lock()
        .unwrap()
        .iter()
        .filter(|(source, _, _)| *source == key)
        .map(|(_, start, end)| (*start, *end))
        .collect()
}

/// Run the loop with a 30-second poll until `done`, asked at every pause.
fn run(
    state: &Arc<SharedState>,
    producers: Vec<Producer>,
    sources: FileSources,
    clock: &Clock,
    done: impl Fn() -> bool,
) {
    let stop = Arc::new(AtomicBool::new(false));
    run_loop_full_with_clock(
        Arc::clone(state),
        producers,
        sources,
        None,
        None,
        MultiplierStage::new(None),
        30,
        Arc::clone(&stop),
        || clock.elapsed(),
        |rest| {
            clock.pause(rest);
            assert!(clock.ms() < 600 * SECOND, "the loop never finished");
            if done() {
                stop.store(true, Ordering::Relaxed);
            }
        },
    );
}

fn harnesses(sources: &[&Arc<Paged>]) -> FileSources {
    FileSources {
        harnesses: sources
            .iter()
            .map(|source| Arc::clone(source) as Arc<dyn HarnessSource>)
            .collect(),
        ..FileSources::default()
    }
}

#[test]
fn unread_history_is_read_between_ticks_and_each_piece_is_followed_by_an_equal_rest() {
    let (state, clock, drains) = (Arc::new(test_state()), Clock::default(), Drains::default());
    let source = Arc::new(Paged::new("gemini", 6, 1_700, &clock, &drains));
    run(&state, vec![], harnesses(&[&source]), &clock, || {
        clock.ms() > 40 * SECOND
    });

    let read = drains_of(&drains, "gemini");
    let second_tick = 1_700 + 30 * SECOND;
    assert_eq!(
        read.iter()
            .filter(|(start, _)| *start < second_tick)
            .count(),
        6,
        "every page is read before the second tick: {read:?}"
    );
    assert_eq!(read.len(), 7, "once read, only the tick drains: {read:?}");
    for pair in read[1..6].windows(2) {
        assert!(pair[1].0 - pair[0].1 >= 1_700, "no rest: {read:?}");
    }
    assert_eq!(state.producer_degraded_reason("gemini"), None);
}

#[test]
fn sources_with_unread_history_take_turns() {
    let (state, clock, drains) = (Arc::new(test_state()), Clock::default(), Drains::default());
    let large = Arc::new(Paged::new("gemini", 6, 500, &clock, &drains));
    let small = Arc::new(Paged::new("goose", 3, 500, &clock, &drains));
    run(&state, vec![], harnesses(&[&large, &small]), &clock, || {
        !large.has_unread_history() && !small.has_unread_history()
    });
    let order: Vec<_> = drains.lock().unwrap().iter().map(|read| read.0).collect();
    assert_eq!(
        order,
        [
            "gemini", "goose", // the tick
            "gemini", "goose", "gemini", "goose", "gemini", "gemini", "gemini"
        ]
    );
}

#[test]
fn an_excluded_source_is_not_read_between_ticks() {
    let (state, clock, drains) = (Arc::new(test_state()), Clock::default(), Drains::default());
    let source = Arc::new(Paged::new("gemini", 100, 500, &clock, &drains));
    let excluded_at = Mutex::new(None);
    run(&state, vec![], harnesses(&[&source]), &clock, || {
        let mut excluded_at = excluded_at.lock().unwrap();
        if excluded_at.is_none() && clock.ms() > 5 * SECOND {
            crate::managed_settings::apply(
                &state,
                serde_json::json!({"harness_ingest": {"enabled": true, "exclude": ["gemini"]}}),
            )
            .unwrap();
            *excluded_at = Some(clock.ms());
        }
        clock.ms() > 40 * SECOND
    });
    let excluded_at = excluded_at.lock().unwrap().unwrap();
    let read = drains_of(&drains, "gemini");
    assert!(read.len() > 2, "it is read until it is excluded: {read:?}");
    assert!(read.iter().all(|(start, _)| *start < excluded_at));
    assert!(source.has_unread_history());
}

#[test]
fn a_stop_during_a_piece_ends_the_loop_and_leaves_health_alone() {
    let (state, clock, drains) = (Arc::new(test_state()), Clock::default(), Drains::default());
    let source = Arc::new(Paged {
        stops_in: Some(1),
        ..Paged::new("gemini", 100, 500, &clock, &drains)
    });
    let other = Arc::new(Paged::new("goose", 100, 500, &clock, &drains));
    run(
        &state,
        vec![],
        harnesses(&[&source, &other]),
        &clock,
        || false,
    );
    let order: Vec<_> = drains.lock().unwrap().iter().map(|read| read.0).collect();
    assert_eq!(order, ["gemini", "goose", "gemini"]);
    assert!(clock.ms() < 30 * SECOND, "the stop came in a piece");
    assert_eq!(state.producer_degraded_reason("gemini"), None);
    for source in [&source, &other] {
        let saved = source.flushes.load(Ordering::SeqCst);
        assert_eq!(saved, 1, "{} saves its place at the end", source.key);
    }
}

#[test]
fn a_failing_source_waits_for_the_next_tick_and_holds_up_no_other_source() {
    for fails_from in [0, 1] {
        let (state, clock, drains) = (Arc::new(test_state()), Clock::default(), Drains::default());
        let failing = Arc::new(Paged {
            fails_from,
            ..Paged::new("gemini", 100, 100, &clock, &drains)
        });
        let healthy = Arc::new(Paged::new("goose", 5, 100, &clock, &drains));
        run(
            &state,
            vec![],
            harnesses(&[&failing, &healthy]),
            &clock,
            || clock.ms() > 45 * SECOND,
        );
        let failed = drains_of(&drains, "gemini");
        // The tick at zero and the one after 30 seconds, plus the one piece
        // that was first to fail.
        assert_eq!(failed.len(), 2 + fails_from, "{failed:?}");
        assert!(failed.last().unwrap().0 >= 30 * SECOND, "{failed:?}");
        assert!(!healthy.has_unread_history());
        assert!(state.producer_degraded_reason("gemini").is_some());
        assert_eq!(state.producer_degraded_reason("goose"), None);
    }
}

#[test]
fn the_fast_lane_runs_at_least_every_five_seconds_while_history_is_read() {
    let (state, clock, drains) = (Arc::new(test_state()), Clock::default(), Drains::default());
    let source = Arc::new(Paged::new("gemini", 100, 2 * SECOND, &clock, &drains));
    run(&state, vec![], harnesses(&[&source]), &clock, || {
        clock.ms() >= 29 * SECOND
    });
    let fast = source.fast.lock().unwrap().clone();
    assert!(drains_of(&drains, "gemini").len() > 5);
    assert!(*fast.last().unwrap() > 24 * SECOND, "{fast:?}");
    for pair in fast.windows(2) {
        assert!(pair[1] - pair[0] <= 5 * SECOND, "{fast:?}");
    }
}

/// While a report holds the store, a step with nothing unread still returns:
/// it takes no lock on the store and runs no query.
#[test]
fn nothing_unread_costs_no_store_access() {
    let state = Arc::new(test_state());
    let (clock, drains) = (Clock::default(), Drains::default());
    let source = Arc::new(Paged::new("gemini", 0, 500, &clock, &drains));
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        state
            .with_conn(|_| {
                scope.spawn(|| {
                    first_read::FirstRead::default().step(
                        &state,
                        &[Producer {
                            source_key: "broca".into(),
                            client: Arc::new(UnavailableSource),
                        }],
                        &harnesses(&[&source]),
                        &mut PricingWalk::new(PricingBudget::PER_TICK),
                        false,
                        &AtomicBool::new(false),
                        &|| Duration::ZERO,
                    );
                    done.send(()).unwrap();
                });
                assert_eq!(
                    finished.recv_timeout(Duration::from_secs(20)),
                    Ok(()),
                    "the step waited for the store"
                );
                Ok(())
            })
            .unwrap();
    });
    assert!(drains.lock().unwrap().is_empty());
}

/// Serves `pages` pages and says whether more are waiting.
struct PagedProducer {
    pages: AtomicUsize,
    limits: Mutex<Vec<u32>>,
}

impl SourceClient for PagedProducer {
    fn pull(&self, _: Option<SourceCursor>, limit: u32) -> Result<ExportPage, PullError> {
        self.limits.lock().unwrap().push(limit);
        let left = self.pages.load(Ordering::SeqCst).saturating_sub(1);
        self.pages.store(left, Ordering::SeqCst);
        Ok(ExportPage {
            broca_facts: Vec::new(),
            set_aside: Vec::new(),
            cursor: SourceCursor {
                lineage: "instance:1".into(),
                ordinal: 100 - i64::try_from(left).unwrap(),
            },
            high_water: 100,
            pending_known: 0,
            pending_unknown: left > 0,
        })
    }

    fn pull_fast(&self, _: Option<SourceCursor>, _: u32) -> Result<ExportPage, PullError> {
        Err(PullError::Unavailable("full pages only".into()))
    }

    fn has_unread_history(&self) -> bool {
        self.pages.load(Ordering::SeqCst) > 0
    }
}

#[test]
fn a_producer_with_unread_facts_is_drained_between_ticks_in_smaller_pages() {
    let (state, clock) = (Arc::new(test_state()), Clock::default());
    let producer = Arc::new(PagedProducer {
        pages: AtomicUsize::new(4),
        limits: Mutex::default(),
    });
    run(
        &state,
        vec![Producer {
            source_key: "broca".into(),
            client: producer.clone(),
        }],
        FileSources::default(),
        &clock,
        || clock.ms() > 25 * SECOND,
    );
    assert_eq!(
        *producer.limits.lock().unwrap(),
        [broca_source::PAGE_LIMIT, 2_000, 2_000, 2_000]
    );
}

/// Serves one ordered backlog to both lanes, at 1 ms a fact.
struct Backlog {
    facts: AtomicU64,
    read: AtomicU64,
    /// Whether the last pull ended below the newest fact.
    behind: AtomicBool,
    clock: Clock,
    /// Every pull as `(lane, limit, start, facts)`.
    pulls: Mutex<Vec<(&'static str, u32, u64, u64)>>,
}

impl Backlog {
    fn serve(&self, lane: &'static str, limit: u32) -> Result<ExportPage, PullError> {
        let start = self.clock.ms();
        let all = self.facts.load(Ordering::SeqCst);
        let read = self.read.load(Ordering::SeqCst);
        let taken = (all - read).min(u64::from(limit));
        self.read.store(read + taken, Ordering::SeqCst);
        self.behind.store(read + taken < all, Ordering::SeqCst);
        self.clock.advance(taken);
        self.pulls.lock().unwrap().push((lane, limit, start, taken));
        let at = |ordinal| i64::try_from(ordinal).unwrap();
        Ok(ExportPage {
            broca_facts: Vec::new(),
            set_aside: Vec::new(),
            cursor: SourceCursor {
                lineage: "instance:1".into(),
                ordinal: at(read + taken),
            },
            high_water: at(all),
            pending_known: 0,
            pending_unknown: read + taken < all,
        })
    }
}

impl SourceClient for Backlog {
    fn pull(&self, _: Option<SourceCursor>, limit: u32) -> Result<ExportPage, PullError> {
        self.serve("full", limit)
    }

    fn pull_fast(&self, _: Option<SourceCursor>, limit: u32) -> Result<ExportPage, PullError> {
        self.serve("fast", limit)
    }

    fn has_unread_history(&self) -> bool {
        self.behind.load(Ordering::SeqCst)
    }
}

#[test]
fn the_fast_lane_leaves_a_producers_backlog_to_the_catch_up() {
    let (state, clock, drains) = (Arc::new(test_state()), Clock::default(), Drains::default());
    let producer = Arc::new(Backlog {
        facts: AtomicU64::new(18_000),
        read: AtomicU64::new(0),
        behind: AtomicBool::new(false),
        clock: clock.clone(),
        pulls: Mutex::default(),
    });
    let other = Arc::new(Paged::new("gemini", 4, 500, &clock, &drains));
    let added_at = Mutex::new(None);
    run(
        &state,
        vec![Producer {
            source_key: "broca".into(),
            client: producer.clone(),
        }],
        harnesses(&[&other]),
        &clock,
        || {
            let mut added_at = added_at.lock().unwrap();
            if added_at.is_none() && producer.read.load(Ordering::SeqCst) == 18_000 {
                // The backlog is read. Three new facts arrive.
                producer.facts.fetch_add(3, Ordering::SeqCst);
                *added_at = Some(clock.ms());
            }
            clock.ms() > 38 * SECOND
        },
    );
    let added_at = added_at.lock().unwrap().expect("the backlog was read");
    let pulls = producer.pulls.lock().unwrap().clone();
    let backlog = pulls
        .iter()
        .filter(|(_, _, start, facts)| *start < added_at && *facts > 0);
    assert_eq!(
        backlog
            .map(|(lane, limit, ..)| (*lane, *limit))
            .collect::<Vec<_>>(),
        [
            ("full", broca_source::PAGE_LIMIT),
            ("full", 2_000),
            ("full", 2_000),
            ("full", 2_000),
            ("full", 2_000)
        ],
        "{pulls:?}"
    );
    assert!(
        !other.has_unread_history(),
        "the other source had its turns"
    );
    let (lane, limit, _, facts) = pulls
        .iter()
        .find(|pull| pull.2 >= added_at && pull.3 > 0)
        .expect("the new facts were read");
    assert_eq!((*lane, *limit, *facts), ("fast", 2_000, 3), "{pulls:?}");
    assert_eq!(producer.read.load(Ordering::SeqCst), 18_003);
}

const ROWS: i64 = 9_000;
const FIRST_MS: i64 = 1_790_000_000_000;

/// Assistant calls one second apart, numbered from `from`. Each layout uses
/// its own ids, since both generations share one ledger producer.
fn fill(path: &std::path::Path, layout: i64, from: i64, rows: i64) {
    let store = rusqlite::Connection::open(path).unwrap();
    let (tables, insert) = if layout == 1 {
        (
            "CREATE TABLE IF NOT EXISTS message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS session (id TEXT PRIMARY KEY, time_created INTEGER);",
            "INSERT INTO message SELECT 'one-'||x,'session',?3+x*1000,?3+x*1000,
               json_object('role','assistant','agent','build','modelID','claude-sonnet-4',
                 'providerID','anthropic','path',json_object('root','/work'),
                 'time',json_object('created',?3+x*1000,'completed',?3+x*1000),'finish','stop',
                 'tokens',json_object('input',3,'output',x+1)) FROM n",
        )
    } else {
        (
            "CREATE TABLE IF NOT EXISTS session_v2 (id TEXT PRIMARY KEY, directory TEXT, path TEXT);
             CREATE TABLE IF NOT EXISTS session_message (id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL, type TEXT NOT NULL, seq INTEGER NOT NULL,
                time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);",
            "INSERT INTO session_message SELECT 'two-'||x,'session','assistant',x,
               ?3+x*1000,?3+x*1000,
               json_object('type','assistant','agent','build',
                 'model',json_object('providerID','anthropic','id','claude-sonnet-4'),
                 'time',json_object('created',?3+x*1000,'completed',?3+x*1000),'finish','stop',
                 'tokens',json_object('input',3,'output',x+1)) FROM n",
        )
    };
    store.execute_batch(tables).unwrap();
    store
        .execute(
            &format!(
                "WITH RECURSIVE n(x) AS (SELECT ?1 UNION ALL SELECT x+1 FROM n WHERE x+1<?1+?2)
                 {insert}"
            ),
            params![from, rows, FIRST_MS],
        )
        .unwrap();
}

fn number(state: &SharedState, sql: &str) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row(sql, [], |row| row.get(0))
                .map_err(|error| error.to_string())
        })
        .unwrap()
}

/// A queue larger than one tick may take is priced before the next tick.
#[test]
fn pricing_that_ended_at_its_limit_goes_on_between_ticks() {
    const EVENTS: i64 = 5_500;
    let (state, clock) = (Arc::new(test_state()), Clock::default());
    state
        .ordered_write(|tx| {
            for index in 0..EVENTS {
                pricing::tests::insert_account_event(
                    tx,
                    &format!("ev-{index:04}"),
                    FIRST_MS,
                    "metered_api",
                    "claude",
                )?;
            }
            Ok(((), true))
        })
        .unwrap();
    let queued = || number(&state, "SELECT COUNT(*) FROM pricing_pending");
    run(&state, vec![], FileSources::default(), &clock, || {
        queued() == 0
    });
    assert_eq!(state.interval_waits_for_test(), 1, "within the first wait");
    assert_eq!(
        number(
            &state,
            "SELECT COUNT(DISTINCT event_key) FROM priced_charge"
        ),
        EVENTS
    );
}

/// Both OpenCode readers are stopped in the middle of their first read. After
/// the restart they read on between ticks, and every call is recorded once.
#[test]
fn a_restart_in_the_middle_of_a_first_read_finishes_the_history_once() {
    let temp = tempfile::tempdir().unwrap();
    let state = Arc::new(test_state());
    let (one, two) = (temp.path().join("one.db"), temp.path().join("two.db"));
    fill(&one, 1, 0, ROWS);
    fill(&two, 2, 0, ROWS);
    let events = || number(&state, "SELECT COUNT(*) FROM usage_event");
    let start = |done: &dyn Fn() -> bool| {
        let clock = Clock::default();
        let v1 = Arc::new(opencode_source::OpenCodeSource::at(&one));
        let v2 = Arc::new(opencode_v2_source::OpenCodeV2Source::at(&two));
        run(
            &state,
            vec![],
            FileSources {
                opencode: Some(v1.clone()),
                harnesses: vec![v2.clone()],
                ..FileSources::default()
            },
            &clock,
            done,
        );
        (clock.ms(), v1.has_unread_history(), v2.has_unread_history())
    };

    let (_, v1_unread, v2_unread) = start(&|| events() >= ROWS);
    assert!(events() < 2 * ROWS, "the first run stops half-way");
    assert!(v1_unread && v2_unread, "{v1_unread} {v2_unread}");

    let (ended, v1_unread, v2_unread) = start(&|| events() == 2 * ROWS);
    assert!(ended < 30 * SECOND, "finished within one wait: {ended} ms");
    assert!(!v1_unread && !v2_unread, "{v1_unread} {v2_unread}");
    assert_eq!(events(), 2 * ROWS);
    let (first, last) = (3 * 2 * ROWS, ROWS * (ROWS + 1));
    assert_eq!(
        number(
            &state,
            "SELECT SUM(quantity_units) FROM measurement WHERE role IN ('input','output')"
        ),
        first + last,
        "each call's tokens are counted once"
    );
}

fn drain_v2(
    source: &opencode_v2_source::OpenCodeV2Source,
    state: &SharedState,
    at: i64,
) -> opencode_v2_source::Outcome {
    source.drain(state, at, &AtomicBool::new(false)).unwrap()
}

/// OpenCode 2 is drained between ticks until a sweep ends, whether it reads
/// history for the first time or again, and while the tail is behind.
#[test]
fn an_unfinished_sweep_and_a_tail_that_is_behind_read_on_between_ticks() {
    const HOUR: i64 = 60 * 60 * 1_000;
    let temp = tempfile::tempdir().unwrap();
    let state = test_state();
    let path = temp.path().join("opencode.db");
    fill(&path, 2, 0, ROWS);
    let source = opencode_v2_source::OpenCodeV2Source::at(&path);
    assert!(!source.has_unread_history(), "nothing is known yet");
    let mut now = FIRST_MS + ROWS * 1_000;
    let finish = |source: &opencode_v2_source::OpenCodeV2Source, now: i64| {
        let mut pages = 0;
        while !source.full_pass_reached_high_water() {
            assert!(source.has_unread_history(), "after {pages} pages");
            assert!(drain_v2(source, &state, now).full);
            pages += 1;
            assert!(pages < 100, "the sweep never finished");
        }
        assert!(!source.has_unread_history());
        pages
    };
    drain_v2(&source, &state, now);
    assert!(finish(&source, now) > 1, "a first sweep");
    drain_v2(&source, &state, now);

    // The next hourly sweep needs several pages for the same rows.
    now += HOUR;
    set_sweep_limits_for_tests(Some((500, 1_000)));
    source.require_full_pass();
    drain_v2(&source, &state, now);
    let pages = finish(&source, now);
    set_sweep_limits_for_tests(None);
    assert!(pages > 3, "the sweep took only {pages} more pages");

    // After a restart the tail starts empty. Rows added meanwhile lie beyond
    // the mark, until the fast lane has read them.
    fill(&path, 2, ROWS, 3_000);
    let restarted = opencode_v2_source::OpenCodeV2Source::at(&path);
    opencode_v2_source::set_page_limits_for_tests(Some((1_000, 2_000)));
    now += HOUR;
    drain_v2(&restarted, &state, now);
    assert!(restarted.sweep_probe().in_sweep);
    let stop = AtomicBool::new(false);
    for _ in 0..4 {
        restarted.drain_fast(&state, now, &stop).unwrap();
    }
    finish(&restarted, now);

    // A tail that stops at its limit knows of rows it has not read.
    fill(&path, 2, ROWS + 3_000, 3_000);
    assert!(!drain_v2(&restarted, &state, now).full);
    assert!(
        restarted.has_unread_history(),
        "a tail behind the newest row"
    );
    while restarted.has_unread_history() {
        assert!(!drain_v2(&restarted, &state, now).full);
    }
    assert_eq!(
        number(&state, "SELECT COUNT(*) FROM usage_event"),
        ROWS + 6_000
    );

    // Another store at the same path starts over.
    let replacement = temp.path().join("replacement.db");
    fill(&replacement, 2, 20_000, ROWS);
    std::fs::rename(&replacement, &path).unwrap();
    drain_v2(&restarted, &state, now);
    assert!(finish(&restarted, now) > 1, "a sweep after a reset");
    opencode_v2_source::set_page_limits_for_tests(None);
}

/// A first sweep stores its cursor and floor while it is still reading. The
/// floor then already sits at the newest row, so without a mark the stored
/// position can't be taken for a finished sweep.
#[test]
fn a_restarted_first_sweep_still_counts_as_unread() {
    let temp = tempfile::tempdir().unwrap();
    let state = test_state();
    let path = temp.path().join("opencode.db");
    fill(&path, 2, 0, ROWS);
    let now = FIRST_MS + ROWS * 1_000;
    let source = opencode_v2_source::OpenCodeV2Source::at(&path);
    drain_v2(&source, &state, now);
    drain_v2(&source, &state, now);
    let stored = |column: &str| {
        number(
            &state,
            &format!("SELECT {column} FROM source_runtime WHERE source_key='opencode-v2'"),
        )
    };
    assert_eq!(stored("open_row_floor"), ROWS);
    assert_eq!(stored("sweep_mark_rowid IS NULL"), 1);

    let restarted = opencode_v2_source::OpenCodeV2Source::at(&path);
    drain_v2(&restarted, &state, now);
    assert!(restarted.has_unread_history());
}

/// OpenCode 1's hourly pass re-reads what the tail has recorded. That is
/// routine however large it is, and it keeps the larger page.
#[test]
fn opencode_1_reads_small_pages_only_while_history_is_unread() {
    const HOUR: i64 = 60 * 60 * 1_000;
    let temp = tempfile::tempdir().unwrap();
    let state = test_state();
    let path = temp.path().join("opencode.db");
    fill(&path, 1, 0, 5_000);
    let source = opencode_source::OpenCodeSource::at(&path);
    let stop = AtomicBool::new(false);
    let drain = |at| source.drain(&state, at, &stop).unwrap();
    let mut now = FIRST_MS;

    assert_eq!(drain(now).emitted.records, 2_000);
    assert!(source.has_unread_history());
    while source.has_unread_history() {
        drain(now);
    }
    assert!(source.full_pass_reached_high_water());
    assert_eq!(number(&state, "SELECT COUNT(*) FROM usage_event"), 5_000);
    drain(now);

    // The tail reads the first large page of new rows. While it is behind the
    // newest row, more unread rows are known.
    fill(&path, 1, 5_000, 12_000);
    drain(now);
    assert_eq!(
        number(&state, "SELECT COUNT(*) FROM usage_event"),
        5_000 + i64::from(harness_drain::PAGE_LIMIT)
    );
    assert!(source.has_unread_history(), "the tail stopped at its limit");
    while source.has_unread_history() {
        drain(now);
    }
    assert_eq!(number(&state, "SELECT COUNT(*) FROM usage_event"), 17_000);

    now += HOUR;
    let routine = drain(now);
    assert_eq!(
        routine.emitted.records,
        u64::from(harness_drain::PAGE_LIMIT)
    );
    assert!(routine.consumed_ordinal < routine.high_water_ordinal);
    assert!(!source.has_unread_history(), "a routine pass");

    // The store disappears in the middle of a first read.
    let restarted = opencode_source::OpenCodeSource::at(&path);
    restarted.drain(&state, now, &stop).unwrap();
    assert!(restarted.has_unread_history());
    std::fs::rename(&path, temp.path().join("moved.db")).unwrap();
    assert!(restarted.drain(&state, now, &stop).unwrap().root_absent);
    assert!(!restarted.has_unread_history());
}
