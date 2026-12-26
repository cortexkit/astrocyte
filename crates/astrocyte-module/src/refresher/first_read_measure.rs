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

fn opencode_1(path: &std::path::Path, first_ms: i64) {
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
                   'cache',json_object('read',5,'write',7))) FROM n",
            params![ROWS, first_ms, STEP_MS],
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
    opencode_1(&one, first_ms);
    opencode_2(&two, first_ms);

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
                        "SELECT (SELECT COUNT(*) FROM opencode_position WHERE read_rowid>=?1)=2,
                                EXISTS(SELECT 1 FROM pricing_pending)",
                        params![ROWS],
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

/// A store in which every tenth row is a call. The others are user messages, and
/// each row has a kilobyte of data that the reader ignores.
fn chat_store(path: &std::path::Path, table: u8, first_ms: i64, rows: i64) {
    let store = Connection::open(path).unwrap();
    let (schema, columns) = match table {
        1 => (
            "CREATE TABLE message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                 time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);
             CREATE TABLE session (id TEXT PRIMARY KEY, time_created INTEGER);",
            "INSERT INTO message SELECT id,chat,at,at+1,data",
        ),
        _ => (
            "CREATE TABLE session_v2 (id TEXT PRIMARY KEY, time_created INTEGER);
             CREATE TABLE session_message (id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
                 type TEXT NOT NULL, seq INTEGER NOT NULL, time_created INTEGER NOT NULL,
                 time_updated INTEGER NOT NULL, data TEXT NOT NULL);
             CREATE UNIQUE INDEX session_message_session_seq_idx
                 ON session_message (session_id,seq);",
            "INSERT INTO session_message SELECT id,chat,role,x,at,at+1,data",
        ),
    };
    store.execute_batch(schema).unwrap();
    store
        .execute(
            &format!(
                "WITH RECURSIVE n(x) AS (SELECT 0 UNION ALL SELECT x+1 FROM n WHERE x+1<?1),
                 r AS (SELECT x,'msg-'||x AS id,'chat-'||(x/200) AS chat,?2+x*?3 AS at,
                         iif(x%10=0,'assistant','user') AS role FROM n),
                 d AS (SELECT *,json_object('role',role,'agent','build',
                         'modelID','claude-sonnet-4','providerID','anthropic',
                         'model',json_object('providerID','anthropic','id','claude-sonnet-4'),
                         'path',json_object('root','/work'),'finish','stop',
                         'time',json_object('created',at,'completed',at+1),
                         'tokens',json_object('input',3,'output',13+x%7),
                         'padding',hex(zeroblob(500))) AS data FROM r)
                 {columns} FROM d"
            ),
            params![rows, first_ms, STEP_MS],
        )
        .unwrap();
}

fn write_message(path: &std::path::Path, table: u8, at: i64) {
    let sql = match table {
        1 => "INSERT INTO message VALUES ('new','new-chat',?1,?1,'{\"role\":\"user\"}')",
        _ => "INSERT INTO session_message VALUES ('new','new-chat','user',1,?1,?1,'{}')",
    };
    Connection::open(path).unwrap().execute(sql, [at]).unwrap();
}

type Sources = (
    opencode_source::OpenCodeSource,
    opencode_v2_source::OpenCodeV2Source,
);

/// What this process has read from files so far. The ledger of the measurement is in
/// memory, so only the OpenCode store counts.
fn bytes_read() -> u64 {
    let io = std::fs::read_to_string("/proc/self/io").expect("this measurement needs Linux");
    let read = io.lines().find_map(|line| line.strip_prefix("rchar: "));
    read.unwrap().parse().unwrap()
}

/// Prints what it costs to read a store for the first time, to start again, to start
/// after OpenCode has written one message, and to run for a day in which nobody writes to it: 2,880 full ticks, with three polls of
/// the fast lane between two of them.
fn measure_opencode(table: u8, rows: i64) {
    use harness_drain::HarnessSource;

    const TICK: i64 = 30_000;
    let temp = tempfile::tempdir().unwrap();
    let state = crate::state::test_state();
    let first_ms = 1_800_000_000_000;
    let path = temp.path().join("opencode.db");
    chat_store(&path, table, first_ms, rows);
    let stop = AtomicBool::new(false);
    let v1 = || opencode_source::OpenCodeSource::at(&path);
    let v2 = || opencode_v2_source::OpenCodeV2Source::at(&path);
    let mut sources = (v1(), v2());
    let mut now = first_ms + rows * STEP_MS;
    let full = |sources: &Sources, now| {
        let cost = match table {
            1 => sources.0.drain(&state, now, &stop).unwrap().cost,
            _ => sources.1.drain(&state, now, &stop).unwrap().cost,
        };
        cost.vm_steps
    };
    let unread = |sources: &Sources| match table {
        1 => sources.0.has_unread_history(),
        _ => sources.1.has_unread_history(),
    };
    for phase in ["first read", "start", "start after a message", "idle day"] {
        let before = bytes_read();
        let started = std::time::Instant::now();
        let (mut steps, mut drains) = (0, 0);
        if phase == "idle day" {
            for _ in 0..24 * 60 * 2 {
                for _ in 0..3 {
                    match table {
                        1 => sources.0.drain_fast(&state, now, &stop).unwrap(),
                        _ => sources.1.drain_fast(&state, now, &stop).unwrap(),
                    }
                }
                now += TICK;
                steps += full(&sources, now);
                drains += 1;
            }
        } else {
            loop {
                steps += full(&sources, now);
                drains += 1;
                if !unread(&sources) {
                    break;
                }
            }
        }
        println!(
            "OpenCode {table}, {rows} rows, {phase}: {:.1} MB read, {:.2} million SQLite steps, \
             {drains} drains, {:.1?}",
            (bytes_read() - before) as f64 / 1e6,
            steps as f64 / 1e6,
            started.elapsed(),
        );
        if phase != "idle day" {
            now += TICK;
            if phase == "start" {
                write_message(&path, table, now);
            }
            sources.0.save_position(&state).unwrap();
            sources.1.save_position(&state).unwrap();
            if phase != "start after a message" {
                sources = (v1(), v2());
            }
        }
    }
    let recorded: i64 = state
        .with_conn(|conn| {
            conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| row.get(0))
                .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(recorded, rows / 10);
}

#[test]
#[ignore = "measures bytes and SQLite steps on stores of up to a million rows; run in release mode"]
fn opencode_reading_measurement() {
    for rows in [10_000, 1_000_000] {
        for table in [1, 2] {
            measure_opencode(table, rows);
        }
    }
}
