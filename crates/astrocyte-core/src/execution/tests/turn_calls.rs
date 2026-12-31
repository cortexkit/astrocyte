use super::*;
use crate::store::initialize_connection;
use rusqlite::{backup::Backup, StatementStatus};
use std::path::Path;

fn append_calls(tx: &Transaction<'_>, from: i64, to: i64) {
    let rows = "WITH RECURSIVE seq(n) AS (SELECT ?1 UNION ALL SELECT n+1 FROM seq WHERE n<?2)";
    for insert in [
        "INSERT INTO thalamus_payer_record
            (attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,
             provider,model,auth_selection)
         SELECT 'attempt-'||n,n,'fixture','pi','host','main',n,'provider','model','auth' FROM seq",
        "INSERT INTO thalamus_payer_call_identity
         SELECT 'attempt-'||n,'call-'||n FROM seq",
        "INSERT INTO thalamus_payer_run_link
         SELECT 'attempt-'||n,'turn','run' FROM seq",
        "INSERT INTO usage_event
            (event_id,producer,producer_ref,runner,occurred_at_ms,recorded_at_ms,charge_basis)
         SELECT 'call-'||n,'pi','call-'||n,'thalamus',n,n,'metered_api' FROM seq",
    ] {
        tx.execute(&format!("{rows} {insert}"), params![from, to])
            .unwrap();
    }
}

#[test]
fn execution_turn_calls_one_call_renewal_vm_steps_do_not_grow() {
    let measure = |history| {
        let conn = test_support::conn();
        write(&conn, |tx| {
            append_calls(tx, 1, history);
            assert_eq!(drain_batch(tx).unwrap(), 1);
        });
        write(&conn, |tx| append_calls(tx, history + 1, history + 1));
        let counter = VmCounter::start(&conn);
        write(&conn, |tx| assert_eq!(drain_batch(tx).unwrap(), 1));
        let steps = counter.steps();
        let actual: (i64, i64) = conn
            .query_row(
                "SELECT first_call_ms,last_call_ms FROM execution",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(actual, (1, history + 1));
        steps
    };
    let small = measure(50);
    let large = measure(5_000);
    println!("Thalamus one-call renewal: {small} steps (50 calls), {large} steps (5000 calls)");
    assert!(small > 0);
    assert!(small.abs_diff(large) <= 50, "{small} vs {large} VM steps");
}

fn turn_event(tx: &Transaction<'_>, turn: &str, chat: &str, kind: Kind, at_ms: i64) {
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
    record_run_event(tx, &event, &event_key, at_ms).unwrap();
}

#[test]
fn execution_turn_calls_lifecycle_renewal_reads_no_calls() {
    use crate::execution::evidence::THALAMUS_EVENTS;
    use crate::execution::turn_calls::{ALL_CALLS, CLAIMED_ELSEWHERE, ONE_CALL};

    let conn = test_support::conn();
    write(&conn, |tx| {
        append_calls(tx, 1, 200);
        assert_eq!(drain_batch(tx).unwrap(), 1);
    });
    for query in [ALL_CALLS, CLAIMED_ELSEWHERE, ONE_CALL, THALAMUS_EVENTS] {
        conn.prepare_cached(query)
            .unwrap()
            .reset_status(StatementStatus::Run);
    }
    write(&conn, |tx| turn_event(tx, "turn", "chat", Kind::Ended, 201));
    for (query, expected) in [
        (ALL_CALLS, 0),
        (CLAIMED_ELSEWHERE, 0),
        (ONE_CALL, 0),
        (THALAMUS_EVENTS, 1),
    ] {
        assert_eq!(
            conn.prepare_cached(query)
                .unwrap()
                .get_status(StatementStatus::Run),
            expected
        );
    }
    assert_eq!(
        text(
            &conn,
            "SELECT json_array(first_call_ms,last_call_ms,ended_at_ms) FROM execution"
        ),
        ["[1,200,201]"]
    );
}

fn payer(tx: &Transaction<'_>, attempt: &str, harness: &str, session: &str) {
    tx.execute(
        "INSERT INTO thalamus_payer_record
            (attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,
             provider,model,auth_selection)
         VALUES (?1,1,'fixture',?2,?3,'main',1,'provider','model','auth')",
        params![attempt, harness, session],
    )
    .unwrap();
}

fn identity(tx: &Transaction<'_>, attempt: &str, event: &str) {
    tx.execute(
        "INSERT INTO thalamus_payer_call_identity VALUES (?1,?2)",
        params![attempt, event],
    )
    .unwrap();
}

fn link(tx: &Transaction<'_>, attempt: &str, turn: &str, run: Option<&str>) {
    tx.execute(
        "INSERT INTO thalamus_payer_run_link(attempt_id,turn_id,run_id) VALUES (?1,?2,?3)",
        params![attempt, turn, run],
    )
    .unwrap();
}

fn ledger_call(tx: &Transaction<'_>, event: &str, producer: &str, at: Option<i64>, recorded: i64) {
    tx.execute(
        "INSERT INTO usage_event
            (event_id,producer,producer_ref,runner,occurred_at_ms,recorded_at_ms,charge_basis)
         SELECT ?1,?2,?1,'thalamus',?3,?4,'metered_api'
         WHERE NOT EXISTS (SELECT 1 FROM usage_event WHERE event_id=?1)",
        params![event, producer, at, recorded],
    )
    .unwrap();
}

fn reopen(path: &Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    initialize_connection(&conn).unwrap();
    conn
}

#[test]
fn execution_turn_calls_older_writer_leaves_new_call_and_late_link_for_restart() {
    let directory = test_support::TempStoreDirectory::new();
    let path = directory.path().join("live.db");
    let mut conn = reopen(&path);
    Backup::new(&test_support::conn(), &mut conn)
        .unwrap()
        .step(-1)
        .unwrap();
    write(&conn, |tx| {
        append_calls(tx, 1, 1);
        ledger_call(tx, "old-unlinked", "opencode", Some(0), 1);
        assert_eq!(drain_batch(tx).unwrap(), 1);
    });
    assert_eq!(text(&conn, "SELECT session FROM execution_atom"), ["host"]);
    drop(conn);

    let conn = reopen(&path);
    write(&conn, |tx| {
        // The old writer touches only the original tables, including the dirty queue.
        append_calls(tx, 2, 2);
        payer(tx, "late", "opencode", "old-host");
        identity(tx, "late", "old-unlinked");
        link(tx, "late", "turn", None);
        assert_eq!(queued_atoms(tx).unwrap(), 1);
        assert_eq!(
            tx.execute("DELETE FROM execution_dirty_atom", []).unwrap(),
            1
        );
    });
    drop(conn);

    let conn = reopen(&path);
    assert!(!has_pending(&conn).unwrap());
    write(&conn, |tx| turn_event(tx, "turn", "chat", Kind::Started, 3));
    assert_eq!(
        text(
            &conn,
            "SELECT json_array(first_call_ms,last_call_ms) FROM execution"
        ),
        ["[0,2]"]
    );
    assert_eq!(
        text(&conn, "SELECT session FROM execution_atom"),
        ["old-host"]
    );
    assert_eq!(
        text(
            &conn,
            "SELECT CAST(count(*) AS TEXT) FROM execution_new_call"
        ),
        ["0"]
    );
}

#[test]
fn execution_turn_calls_same_time_claims_and_conflicts_preserve_the_first_payer() {
    let conn = test_support::conn();
    let owner = || {
        text(
            &conn,
            "SELECT json_array(session,payer_harness,run_id) FROM main.execution_atom",
        )
    };
    write(&conn, |tx| {
        ledger_call(tx, "event-z", "pi", Some(10), 90);
        ledger_call(tx, "event-a", "opencode", None, 10);
        for (attempt, harness, event) in [("z", "pi", "event-z"), ("b", "opencode", "event-a")] {
            payer(tx, attempt, harness, attempt);
            identity(tx, attempt, event);
            link(tx, attempt, "turn", Some("run"));
        }
        assert_eq!(drain_batch(tx).unwrap(), 1);
    });
    assert_eq!(owner(), [r#"["z","pi","run"]"#]);

    write(&conn, |tx| {
        payer(tx, "a", "claude-code", "earlier-claim");
        identity(tx, "a", "event-z");
        link(tx, "a", "turn", Some("different-run"));
        assert_eq!(drain_batch(tx).unwrap(), 1);
    });
    assert_eq!(owner(), [r#"["earlier-claim","claude-code",null]"#]);

    write(&conn, |tx| {
        payer(tx, "conflict", "pi", "other-host");
        identity(tx, "conflict", "event-z");
        link(tx, "conflict", "other-turn", None);
        assert_eq!(drain_batch(tx).unwrap(), 2);
    });
    assert_eq!(owner(), [r#"["b","opencode","run"]"#]);
    assert_eq!(
        text(
            &conn,
            "SELECT value FROM execution_runner JOIN summary_value ON value_id=harness"
        ),
        ["opencode"]
    );
}

/// The random comparison below rests on this: a rebuild must not believe a summary.
#[test]
fn execution_turn_calls_rebuild_counts_from_the_ledger_despite_a_wrong_summary() {
    let conn = test_support::conn();
    write(&conn, |tx| {
        append_calls(tx, 1, 3);
        assert_eq!(drain_batch(tx).unwrap(), 1);
    });
    let summary = || text(&conn, "SELECT summary FROM execution_turn_calls");
    let times = || {
        text(
            &conn,
            "SELECT json_array(first_call_ms,last_call_ms) FROM execution",
        )
    };
    let right = summary();
    assert_eq!(times(), ["[1,3]"]);
    write(&conn, |tx| {
        tx.execute(
            "UPDATE execution_turn_calls SET summary=json_set(summary,'$.last',99)",
            [],
        )
        .unwrap();
        rebuild(tx).unwrap();
    });
    assert_eq!(times(), ["[1,3]"]);
    assert_eq!(summary(), right);
}

struct Random(u64);

impl Random {
    fn below(&mut self, bound: i64) -> i64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        i64::try_from(self.0 % u64::try_from(bound).unwrap()).unwrap()
    }

    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[usize::try_from(self.below(i64::try_from(items.len()).unwrap())).unwrap()]
    }
}

fn publish(tx: &Transaction<'_>, fact: Value, at: i64) {
    commit_page(
        tx,
        Publisher::Prefrontal,
        None,
        &Page {
            facts: vec![fact],
            next: None,
            through: json!(at),
        },
        at,
    )
    .unwrap();
}

fn change_owner(tx: &Transaction<'_>, rng: &mut Random, at: i64, harness: &str, host: &str) {
    let previous: Option<String> = tx
        .query_row(
            "SELECT fact_id FROM attribution_fact WHERE subject_harness=?1 AND subject_session=?2
             ORDER BY recorded_at_ms DESC LIMIT 1",
            params![harness, host],
            |r| r.get(0),
        )
        .optional()
        .unwrap();
    let job = rng.pick(&[None, Some("job-1"), Some("job-2")]);
    publish(
        tx,
        json!({
            "fact_id":format!("owner-{at}"),
            "subject":{"kind":"session","runner":"thalamus-harness","harness":harness,
                       "session":host},
            "recorded_at_ms":at,"effective_from_ms":1,"supersedes":previous,
            "workload":"mason","job":job.map(|id| json!({"kind":"worker","id":id})),
        }),
        at,
    );
}

fn correct_job(tx: &Transaction<'_>, rng: &mut Random, at: i64) {
    let job = rng.pick(&["job-1", "job-2"]);
    let previous: Option<String> = tx
        .query_row(
            "SELECT fact_id FROM job_fact WHERE job_kind='worker' AND job_id=?1
             ORDER BY recorded_at_ms DESC LIMIT 1",
            [job],
            |r| r.get(0),
        )
        .optional()
        .unwrap();
    let mut fact = job_fact(&format!("correct-{at}"), job, previous.as_deref());
    fact["recorded_at_ms"] = json!(at);
    fact["title"] = json!(format!("Title {at}"));
    publish(tx, fact, at);
}

fn correct_cost(tx: &Transaction<'_>, rng: &mut Random, event: String, at: i64) {
    use crate::ingest::{
        record_adjustment_in_tx, AdjustmentReason, AdjustmentRecordRequest, AdjustmentWriteContext,
    };

    let dated = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM usage_event WHERE event_id=?1 AND occurred_at_ms IS NOT NULL)",
        [&event],
        |r| r.get::<_, bool>(0),
    ).unwrap();
    if dated {
        tx.execute(
            "UPDATE usage_event SET currency='USD',pricing_generation=1
             WHERE event_id=?1 AND currency IS NULL",
            [&event],
        )
        .unwrap();
        record_adjustment_in_tx(
            tx,
            &AdjustmentRecordRequest {
                event_id: event,
                currency: "USD".into(),
                amount_nanos: rng.below(9) - 10,
                reason: AdjustmentReason::VendorRestatement,
                occurred_at_ms: at,
                note: None,
            },
            &AdjustmentWriteContext::correction_ingest(format!("cost-{at}")),
            at,
        )
        .unwrap();
    }
}

fn random_write(tx: &Transaction<'_>, rng: &mut Random, serial: i64) {
    let event = format!("event-{}", rng.below(65));
    let attempt = format!("attempt-{serial}");
    let harness = rng.pick(&["pi", "claude-code", "opencode"]);
    let turn = format!("turn-{}", rng.below(8));
    let host = rng.pick(&["host-1", "host-2"]);
    let run = rng.pick(&[None, Some("run-1"), Some("run-2")]);
    match rng.below(9) {
        0 | 1 => {
            let at = (rng.below(3) != 0).then(|| rng.below(30));
            ledger_call(tx, &event, harness, at, rng.below(40));
        }
        2 => {
            payer(tx, &attempt, harness, host);
            identity(tx, &attempt, &event);
            link(tx, &attempt, &turn, run);
        }
        3 => {
            payer(tx, &attempt, harness, host);
            link(tx, &attempt, &turn, run);
        }
        4 => {
            tx.execute(
                "INSERT INTO thalamus_payer_call_identity
                 SELECT attempt_id,?1 FROM thalamus_payer_run_link l
                 WHERE NOT EXISTS (SELECT 1 FROM usage_event WHERE event_id=?1)
                   AND NOT EXISTS (SELECT 1 FROM thalamus_payer_call_identity i
                       WHERE (i.attempt_id,i.event_id)=(l.attempt_id,?1))
                 ORDER BY attempt_id LIMIT 1 OFFSET ?2",
                params![event, rng.below(20)],
            )
            .unwrap();
        }
        5 => {
            let slot = rng.below(6);
            let kind = rng.pick(&[Kind::Started, Kind::Ended]);
            let time = 20 + slot * 3 + i64::from(kind == Kind::Ended);
            turn_event(tx, &format!("turn-{slot}"), "chat", kind, time);
        }
        6 => change_owner(tx, rng, serial, harness, host),
        7 => correct_job(tx, rng, serial),
        _ => correct_cost(tx, rng, event, serial),
    }
}

fn table_rows(conn: &Connection, table: &str) -> Vec<Vec<rusqlite::types::Value>> {
    let columns = conn
        .prepare(&format!("SELECT * FROM {table}"))
        .unwrap()
        .column_count();
    let order = (1..=columns)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(",");
    conn.prepare(&format!("SELECT * FROM {table} ORDER BY {order}"))
        .unwrap()
        .query_map([], |row| (0..columns).map(|i| row.get(i)).collect())
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn execution_turn_calls_random_renewals_match_rebuild() {
    let started = std::time::Instant::now();
    let open = |path: &Path| {
        let conn = reopen(path);
        // This fixture checks transactions and clean reopen, not crash durability.
        conn.pragma_update(None, "synchronous", "OFF").unwrap();
        conn
    };
    for seed in [0x7813_1103, 0x190a_444c] {
        let directory = test_support::TempStoreDirectory::new();
        let path = directory.path().join("live.db");
        let mut live = open(&path);
        let mut reference = test_support::conn();
        Backup::new(&reference, &mut live)
            .unwrap()
            .step(-1)
            .unwrap();
        let tables = text(
            &live,
            "SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB 'execution*' ORDER BY name",
        );
        let mut rng = Random(seed);
        for round in 0..120 {
            if round % 17 == 0 {
                drop(live);
                live = open(&path);
            }
            let undo = rng.below(5) == 0;
            let old = undo.then(|| {
                tables
                    .iter()
                    .map(|t| table_rows(&live, t))
                    .collect::<Vec<_>>()
            });
            let tx = live.unchecked_transaction().unwrap();
            for entry in 0..=rng.below(4) {
                random_write(&tx, &mut rng, 100 + round * 5 + entry);
            }
            if let Some(old) = old {
                drain_batch(&tx).unwrap();
                tx.rollback().unwrap();
                for (table, rows) in tables.iter().zip(old) {
                    assert_eq!(
                        table_rows(&live, table),
                        rows,
                        "rollback, {table}, {seed:x}/{round}"
                    );
                }
            } else {
                tx.commit().unwrap();
            }

            // Copy before the queued renewal so rebuild must also register the
            // keys and fixed sort times of turns that have never been listed.
            Backup::new(&live, &mut reference)
                .unwrap()
                .step(-1)
                .unwrap();
            write(&reference, |tx| rebuild(tx).unwrap());
            write(&live, |tx| drain_batch(tx).unwrap());
            assert!(!has_pending(&live).unwrap());
            for table in &tables {
                assert_eq!(
                    table_rows(&live, table),
                    table_rows(&reference, table),
                    "{table}, seed {seed:x}, round {round}"
                );
            }
        }
        assert_ne!(
            text(&live, "SELECT CAST(count(*) AS TEXT) FROM adjustment"),
            ["0"]
        );
    }
    println!(
        "Random renewal and rebuild comparison (240 rounds): {:?}",
        started.elapsed()
    );
}
