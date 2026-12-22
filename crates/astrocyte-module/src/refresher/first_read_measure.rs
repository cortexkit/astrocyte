//! Measures how long the refresher loop needs to read large new OpenCode
//! stores, and how much of its work is the reader's own. OpenCode does not
//! record how the person signed in, so whether its calls are billed is unknown,
//! and they leave the pricing queue without a price. Run on request:
//! `cargo test --release --workspace first_read_measure -- --ignored --nocapture`.

use super::*;
use rusqlite::Connection;
use std::cell::Cell;

const ROWS: i64 = 300_000;
/// Three calls a minute: 300,000 calls span about ten weeks.
const STEP_MS: i64 = 20_000;

/// `padding` bytes stand in for the parts of a message the reader ignores.
fn opencode_1(path: &std::path::Path, first_ms: i64, rows: i64, padding: i64) {
    let store = Connection::open(path).unwrap();
    store
        .execute_batch(
            "CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                 time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);
             CREATE TABLE session (id TEXT PRIMARY KEY, directory TEXT NOT NULL,
                 tokens_output INTEGER NOT NULL, time_created INTEGER);",
        )
        .unwrap();
    store
        .execute(
            "WITH RECURSIVE n(x) AS (SELECT 0 UNION ALL SELECT x+1 FROM n WHERE x+1<?1)
             INSERT INTO message SELECT 'one-'||x,'session-'||(x/200),?2+x*?3,?2+x*?3+1,
               json_object('role','assistant','agent','build','modelID','claude-sonnet-4',
                 'providerID','anthropic','path',json_object('root','/work'),
                 'time',json_object('created',?2+x*?3,'completed',?2+x*?3+1),'finish','stop',
                 'tokens',json_object('input',3,'output',13+x%7,'reasoning',17,
                   'cache',json_object('read',5,'write',7)),
                 'padding',hex(zeroblob(?4/2))) FROM n",
            params![rows, first_ms, STEP_MS, padding],
        )
        .unwrap();
}

fn opencode_2(path: &std::path::Path, first_ms: i64) {
    let store = Connection::open(path).unwrap();
    store
        .execute_batch(
            "CREATE TABLE session_v2 (id TEXT PRIMARY KEY, directory TEXT, path TEXT);
             CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                 type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                 time_updated INTEGER NOT NULL, data TEXT NOT NULL);",
        )
        .unwrap();
    store
        .execute(
            "WITH RECURSIVE n(x) AS (SELECT 0 UNION ALL SELECT x+1 FROM n WHERE x+1<?1)
             INSERT INTO session_message SELECT 'two-'||x,'session-'||(x/200),'assistant',x,
               ?2+x*?3,?2+x*?3+1,
               json_object('type','assistant','agent','build',
                 'model',json_object('providerID','anthropic','id','claude-sonnet-4'),
                 'time',json_object('created',?2+x*?3,'completed',?2+x*?3+1),'finish','stop',
                 'tokens',json_object('input',3,'output',13+x%7,'reasoning',17,
                   'cache',json_object('read',5,'write',7))) FROM n",
            params![ROWS, first_ms, STEP_MS],
        )
        .unwrap();
}

#[test]
#[ignore = "measures the first read of two 300,000-row stores; run in release mode"]
fn first_read_measurement() {
    let temp = tempfile::tempdir().unwrap();
    let state = Arc::new(crate::state::leased_test_state(&temp));
    let first_ms = current_time_ms() - (ROWS + 1_000) * STEP_MS;
    let (one, two) = (temp.path().join("one.db"), temp.path().join("two.db"));
    opencode_1(&one, first_ms, ROWS, 0);
    opencode_2(&two, first_ms);
    let last_ms = first_ms + (ROWS - 1) * STEP_MS + 1;

    // Work is charged its real time. A pause only moves the clock.
    let started = std::time::Instant::now();
    let paused = Cell::new(Duration::ZERO);
    let elapsed = || started.elapsed() + paused.get();
    let stop = Arc::new(AtomicBool::new(false));
    let read_at = Cell::new(None);
    run_loop_full_with_clock(
        Arc::clone(&state),
        Vec::new(),
        FileSources {
            opencode: Some(Arc::new(opencode_source::OpenCodeSource::at(&one))),
            harnesses: vec![Arc::new(opencode_v2_source::OpenCodeV2Source::at(&two))],
            ..FileSources::default()
        },
        None,
        None,
        MultiplierStage::new(None),
        30,
        Arc::clone(&stop),
        elapsed,
        |rest| {
            paused.set(paused.get() + rest);
            let (read, queued) = state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT (SELECT COUNT(*) FROM source_runtime
                                 WHERE (source_key='opencode' AND consumed_ordinal>=?1)
                                    OR (source_key='opencode-v2' AND sweep_mark_rowid>=?2))=2,
                                EXISTS(SELECT 1 FROM pricing_pending)",
                        params![last_ms, ROWS],
                        |row| Ok((row.get::<_, bool>(0)?, row.get::<_, bool>(1)?)),
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap();
            if read && read_at.get().is_none() {
                read_at.set(Some((state.interval_waits_for_test(), elapsed())));
            }
            if read && !queued {
                stop.store(true, Ordering::Relaxed);
            }
            assert!(
                paused.get() < Duration::from_secs(48 * 60 * 60),
                "the first read did not finish"
            );
        },
    );
    let (read_ticks, read_time) = read_at.get().unwrap();
    println!(
        "{} rows: read after {read_ticks} ticks and {read_time:.1?}; pricing queue empty after {} ticks and {:.1?} ({:.1?} of work)",
        2 * ROWS,
        state.interval_waits_for_test(),
        elapsed(),
        started.elapsed(),
    );
    let (recorded, distinct): (i64, i64) = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT COUNT(*),COUNT(DISTINCT producer_ref) FROM usage_event",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!((recorded, distinct), (2 * ROWS, 2 * ROWS));
}

/// Times every drain of an OpenCode 1 store, apart from the loop's other work.
struct Timed {
    source: opencode_source::OpenCodeSource,
    full: std::sync::Mutex<Reads>,
    fast: std::sync::Mutex<Duration>,
}

#[derive(Default)]
struct Reads {
    pages: u32,
    time: Duration,
    slowest: Duration,
    /// The part of `time` spent reading the store. The rest writes the ledger.
    reading: Duration,
    slowest_read: Duration,
    vm_steps: u64,
}

impl harness_drain::HarnessSource for Timed {
    fn source_key(&self) -> &'static str {
        self.source.source_key()
    }

    fn has_unread_history(&self) -> bool {
        self.source.has_unread_history()
    }

    fn drain_for_health(
        &self,
        state: &SharedState,
        at: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        let started = std::time::Instant::now();
        let outcome = self.source.drain(state, at, stop)?;
        let time = started.elapsed();
        let mut full = self.full.lock().unwrap();
        full.pages += 1;
        full.time += time;
        full.slowest = full.slowest.max(time);
        full.reading += outcome.read_time;
        full.slowest_read = full.slowest_read.max(outcome.read_time);
        full.vm_steps += outcome.cost.vm_steps;
        Ok(None)
    }

    fn drain_fast(
        &self,
        state: &SharedState,
        at: i64,
        stop: &AtomicBool,
    ) -> Result<(), SourceDrainError> {
        let started = std::time::Instant::now();
        let result = self.source.drain_fast(state, at, stop);
        *self.fast.lock().unwrap() += started.elapsed();
        result
    }
}

fn measure_opencode_1(rows: i64) {
    let temp = tempfile::tempdir().unwrap();
    let state = Arc::new(crate::state::leased_test_state(&temp));
    let first_ms = current_time_ms() - (rows + 1_000) * STEP_MS;
    let path = temp.path().join("one.db");
    opencode_1(&path, first_ms, rows, 1_000);
    let source = Arc::new(Timed {
        source: opencode_source::OpenCodeSource::at(&path),
        full: std::sync::Mutex::default(),
        fast: std::sync::Mutex::default(),
    });
    let started = std::time::Instant::now();
    let paused = Cell::new(Duration::ZERO);
    let elapsed = || started.elapsed() + paused.get();
    let stop = Arc::new(AtomicBool::new(false));
    run_loop_full_with_clock(
        Arc::clone(&state),
        Vec::new(),
        FileSources {
            harnesses: vec![source.clone()],
            ..FileSources::default()
        },
        None,
        None,
        MultiplierStage::new(None),
        30,
        Arc::clone(&stop),
        elapsed,
        |rest| {
            paused.set(paused.get() + rest);
            if source.source.full_pass_reached_high_water() {
                stop.store(true, Ordering::Relaxed);
            }
            assert!(paused.get() < Duration::from_secs(48 * 60 * 60));
        },
    );
    let full = source.full.lock().unwrap();
    println!(
        "{rows} rows: read after {} ticks and {:.1?}, {:.1?} of it work: \
         {:.1?} in {} full drains (slowest {:.2?}), \
         of which {:.1?} reads the store (slowest {:.2?}, {} million SQLite steps); \
         {:.1?} in the fast lane",
        state.interval_waits_for_test(),
        elapsed(),
        started.elapsed(),
        full.time,
        full.pages,
        full.slowest,
        full.reading,
        full.slowest_read,
        full.vm_steps / 1_000_000,
        source.fast.lock().unwrap(),
    );
    let recorded: i64 = state
        .with_conn(|conn| {
            conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| row.get(0))
                .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(recorded, rows);
}

#[test]
#[ignore = "measures the first read of a 300,000-row OpenCode 1 store; run in release mode"]
fn opencode_1_measurement_of_300000_rows() {
    measure_opencode_1(300_000);
}

#[test]
#[ignore = "measures the first read of a 900,000-row OpenCode 1 store; run in release mode"]
fn opencode_1_measurement_of_900000_rows() {
    measure_opencode_1(900_000);
}
