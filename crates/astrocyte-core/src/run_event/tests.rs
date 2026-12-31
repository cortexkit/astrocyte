use rusqlite::Connection;

use super::*;
use crate::{store::VmCounter, test_support};

const BROCA_BODY: &[u8] = br#"{"at_ms":123,"error_class":"Provider.MixedCase","run_id":"run-1","seq":12,"session_ref":"ref-1","terminal":"new-outcome"}"#;
const BROCA_END: RunEvent<'_> = RunEvent {
    event_key: "broca-event",
    runner: Runner::Broca {
        run_id: "run-1",
        session: Some("plain session"),
    },
    kind: Kind::Ended,
    session_ref: "ref-1",
    epoch: Some("9be37cf572105020dcdd67a19dfe65d2"),
    seq: Some(12),
    at_ms: 123,
    terminal: Some("new-outcome"),
    error_class: Some("Provider.MixedCase"),
    body: BROCA_BODY,
};

fn commit_event(
    conn: &Connection,
    event: &RunEvent<'_>,
    locator: &str,
    observed_at_ms: i64,
) -> rusqlite::Result<RecordOutcome> {
    let tx = conn.unchecked_transaction()?;
    let outcome = record_run_event(&tx, event, locator, observed_at_ms)?;
    tx.commit()?;
    Ok(outcome)
}

#[test]
fn run_event_preserves_broca_fact_and_sets_aside_only_conflicting_content() {
    let conn = test_support::conn();
    assert_eq!(
        commit_event(&conn, &BROCA_END, "stream:20", 300).unwrap(),
        RecordOutcome::Inserted
    );
    let writes = conn.total_changes();
    assert_eq!(
        commit_event(&conn, &BROCA_END, "stream:21", 310).unwrap(),
        RecordOutcome::Replayed
    );
    assert_eq!(conn.total_changes(), writes);

    // Whitespace alone changes the fetched bytes, even though the decoded fields match.
    let changed_body = [BROCA_BODY, b" "].concat();
    let changed = RunEvent {
        body: &changed_body,
        ..BROCA_END
    };
    for seen_ms in [320, 330] {
        assert_eq!(
            commit_event(&conn, &changed, "stream:22", seen_ms).unwrap(),
            RecordOutcome::SetAside
        );
    }
    let changed_header = RunEvent {
        epoch: Some("other-epoch"),
        ..BROCA_END
    };
    assert_eq!(
        commit_event(&conn, &changed_header, "stream:23", 340).unwrap(),
        RecordOutcome::SetAside
    );

    assert_eq!(conn.total_changes(), writes + 2);
    let stored_body: Vec<u8> = conn
        .query_row(
            "SELECT body FROM run_event WHERE event_key = 'broca-event' AND runner = 'broca'
                AND kind = 'ended' AND run_id = 'run-1' AND turn_id IS NULL
                AND session_ref = 'ref-1' AND session = 'plain session' AND harness IS NULL
                AND epoch = '9be37cf572105020dcdd67a19dfe65d2' AND seq = 12 AND at_ms = 123
                AND terminal = 'new-outcome' AND error_class = 'Provider.MixedCase'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(stored_body, BROCA_BODY);
    let evidence = conn
        .prepare(
            "SELECT locator, reason, first_seen_ms, last_seen_ms
             FROM set_aside_record WHERE source_key = 'run_event' ORDER BY locator",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<(String, String, i64, i64)>>>()
        .unwrap();
    assert_eq!(
        evidence,
        [
            (
                "stream:22".into(),
                "event_key_content_mismatch".into(),
                320,
                320
            ),
            (
                "stream:23".into(),
                "event_key_content_mismatch".into(),
                340,
                340
            ),
        ]
    );
}

#[test]
fn run_event_stores_thalamus_ends_with_or_without_an_explicit_end_time() {
    let conn = test_support::conn();
    for (event_key, ended_at_ms, terminal, error_class, body, expected_at_ms) in [
        (
            "with-end-time",
            Some(99),
            Some("Unclassified outcome"),
            Some("UnknownClass"),
            br#"{"at_ms":100,"ended_at_ms":99,"harness":"opencode2","outcome":"Unclassified outcome","error_class":"UnknownClass"}"#.as_slice(),
            99,
        ),
        (
            "without-end-time",
            None,
            None,
            None,
            br#"{"at_ms":100,"harness":"opencode2"}"#.as_slice(),
            100,
        ),
    ] {
        let event = RunEvent {
            event_key,
            runner: Runner::Thalamus {
                turn_id: "turn-1",
                harness: "opencode2",
                ended_at_ms,
            },
            kind: Kind::Ended,
            session_ref: "thalamus-ref",
            epoch: Some("1"),
            seq: Some(4097),
            at_ms: 100,
            terminal,
            error_class,
            body,
        };
        assert_eq!(
            commit_event(&conn, &event, event_key, 200).unwrap(),
            RecordOutcome::Inserted
        );
        let stored: (i64, Option<String>, Option<String>, Vec<u8>) = conn
            .query_row(
                "SELECT at_ms, terminal, error_class, body FROM run_event
                 WHERE event_key = ?1 AND runner = 'thalamus' AND kind = 'ended'
                     AND run_id IS NULL AND session IS NULL AND turn_id = 'turn-1'
                     AND session_ref = 'thalamus-ref' AND harness = 'opencode2'
                     AND epoch = '1' AND seq = 4097",
                [event_key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(
            stored,
            (expected_at_ms, terminal.map(str::to_owned), error_class.map(str::to_owned), body.to_vec())
        );
    }
}

#[test]
fn run_event_requires_a_body_and_cannot_be_rewritten() {
    let conn = test_support::conn();
    assert!(commit_event(
        &conn,
        &RunEvent {
            body: b"",
            ..BROCA_END
        },
        "stream:20",
        300
    )
    .is_err());
    let count = |table| {
        conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap()
    };
    assert_eq!(count("run_event"), 0);
    assert_eq!(count("set_aside_record"), 0);

    commit_event(&conn, &BROCA_END, "stream:20", 300).unwrap();
    conn.execute_batch("PRAGMA recursive_triggers = OFF;")
        .unwrap();
    for (sql, expected) in [
        ("UPDATE run_event SET body = X'00'", "run_event is append-only"),
        ("DELETE FROM run_event", "run_event is append-only"),
        (
            "INSERT OR REPLACE INTO run_event (event_key, runner, kind, run_id, session_ref, at_ms, body)
             VALUES ('broca-event', 'broca', 'started', 'other-run', 'other-ref', 1, X'00')",
            "run_event key already exists",
        ),
    ] {
        let error = conn.execute(sql, []).unwrap_err().to_string();
        assert!(error.contains(expected), "{error}");
    }
    assert_eq!(count("run_event"), 1);
    assert_eq!(
        commit_event(&conn, &BROCA_END, "stream:21", 310).unwrap(),
        RecordOutcome::Replayed
    );
}

#[test]
fn run_event_commit_cost_does_not_grow_with_unrelated_history() {
    let measure = |history_rows| {
        let conn = test_support::conn();
        assert_eq!(
            conn.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < ?1)
             INSERT INTO run_event (event_key, runner, kind, run_id, session_ref, at_ms, body)
             SELECT 'unrelated-event-' || i, 'broca', 'started', 'unrelated-run-' || i,
                 'unrelated-session', 123, X'7B7D' FROM n",
                [history_rows],
            )
            .unwrap(),
            usize::try_from(history_rows).unwrap()
        );

        let counter = VmCounter::start(&conn);
        assert_eq!(
            commit_event(&conn, &BROCA_END, "stream:20", 300).unwrap(),
            RecordOutcome::Inserted
        );
        counter.steps()
    };
    let small = measure(128_i64);
    let large = measure(1_280_i64);
    println!("run_event insert commit: {small} steps (128 rows), {large} steps (1280 rows)");
    assert!(small > 0);
    assert!(small.abs_diff(large) <= 50, "{small} vs {large} VM steps");
}

fn chat_event(conn: &Connection, turn: &str, chat: &str, kind: Kind, at_ms: i64) {
    let event_key = format!("{turn}-{kind:?}");
    let event = RunEvent {
        event_key: &event_key,
        runner: Runner::Thalamus {
            turn_id: turn,
            harness: "pi",
            ended_at_ms: None,
        },
        kind,
        session_ref: chat,
        epoch: None,
        seq: None,
        at_ms,
        terminal: None,
        error_class: None,
        body: b"{}",
    };
    assert_eq!(
        commit_event(conn, &event, &event_key, at_ms).unwrap(),
        RecordOutcome::Inserted
    );
}

fn turn_ended(conn: &Connection, turn: &str) -> bool {
    conn.query_row(
        "SELECT e.ended FROM execution_local_id k JOIN execution e ON e.execution_id=k.local_id
         WHERE (k.kind,k.name)=('thalamus',?1)",
        [turn],
        |r| r.get(0),
    )
    .unwrap()
}

#[test]
fn run_event_completion_ends_all_earlier_open_turns_in_either_arrival_order() {
    for order in [[Kind::Ended, Kind::Started], [Kind::Started, Kind::Ended]] {
        let conn = test_support::conn();
        for (turn, at) in [("before", 5), ("boundary", 10), ("tie-boundary", 10)] {
            chat_event(&conn, turn, "chat", Kind::Started, at);
        }
        chat_event(&conn, "boundary", "chat", Kind::Ended, 11);
        chat_event(&conn, "middle", "chat", Kind::Started, 15);
        chat_event(&conn, "tie-new", "chat", Kind::Started, 20);
        chat_event(&conn, "elsewhere", "other", Kind::Started, 15);

        for kind in order {
            let at = if kind == Kind::Started { 20 } else { 21 };
            chat_event(&conn, "complete", "chat", kind, at);
            if kind == order[0] {
                assert!(!turn_ended(&conn, "tie-boundary"));
                assert!(!turn_ended(&conn, "middle"));
            }
        }
        chat_event(&conn, "late", "chat", Kind::Started, 16);
        for turn in ["before", "boundary", "tie-boundary", "middle", "late"] {
            assert!(turn_ended(&conn, turn), "{turn} is still open");
        }
        assert!(!turn_ended(&conn, "tie-new"));
        assert!(!turn_ended(&conn, "elsewhere"));
    }
}

#[test]
fn run_event_completion_cost_does_not_grow_with_finished_chat_history() {
    let measure = |history| {
        let conn = test_support::conn();
        conn.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < ?1)
             INSERT INTO run_event (event_key,runner,kind,turn_id,session_ref,at_ms,body)
             SELECT kind || i,'thalamus',kind,'finished-' || i,'chat',i,X'7B7D'
             FROM n CROSS JOIN (SELECT 'started' AS kind UNION ALL SELECT 'ended')",
            [history],
        )
        .unwrap();
        for (turn, offset) in [("open-1", 1), ("open-2", 2), ("next", 3)] {
            chat_event(&conn, turn, "chat", Kind::Started, history + offset);
        }
        let counter = VmCounter::start(&conn);
        chat_event(&conn, "next", "chat", Kind::Ended, history + 4);
        let steps = counter.steps();
        assert!(turn_ended(&conn, "open-1"));
        assert!(turn_ended(&conn, "open-2"));
        steps
    };
    let small = measure(50_i64);
    let large = measure(5_000_i64);
    println!(
        "Thalamus chat completion: {small} steps (50 finished), {large} steps (5000 finished)"
    );
    assert!(small > 0);
    assert!(small.abs_diff(large) <= 50, "{small} vs {large} VM steps");
}

#[test]
#[ignore = "requires a disposable VACUUM INTO copy in ASTROCYTE_RUN_EVENT_BENCH_STORE"]
fn run_event_live_store_commit_cost() {
    use std::time::{Instant, SystemTime, UNIX_EPOCH};

    use crate::store::{initialize_connection, migrate_store, storage_descriptor_at_store};

    let path = std::env::var("ASTROCYTE_RUN_EVENT_BENCH_STORE").unwrap();
    assert!(std::path::Path::new(&path).is_file());
    let store = cortexkit_store::open_sqlite(&storage_descriptor_at_store(&path)).unwrap();
    migrate_store(&store).unwrap();
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    store.with_conn(|conn| {
        initialize_connection(conn).unwrap();
        let journal_mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        let synchronous: i64 = conn.pragma_query_value(None, "synchronous", |row| row.get(0))?;
        assert_eq!(journal_mode, "wal");
        assert!(synchronous >= 2, "benchmark must include FULL durability");
        let mut elapsed = Vec::new();
        for sample in 0..100 {
            let key = format!("bench-{nonce}-{sample}");
            let event = RunEvent { event_key: &key, ..BROCA_END };
            let started = Instant::now();
            let result = commit_event(conn, &event, &key, 300)?;
            elapsed.push(started.elapsed());
            assert_eq!(result, RecordOutcome::Inserted);
        }
        let cold = elapsed[0];
        elapsed.sort_unstable();
        let ms = |time: std::time::Duration| time.as_secs_f64() * 1_000.0;
        println!("100 run_event insert commits, fsync included (ms): first={:.3} median={:.3} p95={:.3} max={:.3}",
            ms(cold), ms(elapsed[49]), ms(elapsed[94]), ms(elapsed[99]));
        Ok(())
    }).unwrap();
}
