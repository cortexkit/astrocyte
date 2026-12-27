//! What the live step feed adds to the commits of the ledger, and what becomes
//! of its rows when an append, a commit or a notice fails.

use super::*;
use crate::state::{leased_test_state, now_ms, test_state};
use crate::test_support::{state_with_counted_log, wait_until, wal_commit_frames};
use astrocyte_core::rewrite_evidence::Evidence;

fn record(state: &SharedState, step_ref: &str) -> Result<(), String> {
    record_steps_for_test(state, "pi", &[TestStep::now("s", step_ref)], false)
}

fn live_step(step_ref: &str, at: i64) -> RunnerStep {
    RunnerStep {
        runner: "broca".into(),
        evidence: Evidence::default(),
        harness: "pi".into(),
        session: "s".into(),
        run_id: "run".into(),
        step: astrocyte_core::cache_diagnostics::StepRow {
            cursor: 0,
            step_ref: step_ref.into(),
            occurred_at_ms: at,
            input: Some(100),
            cache_read: Some(50),
            cache_write: None,
            output: Some(10),
            reasoning: None,
            provider: Some("anthropic".into()),
            model: Some("model".into()),
            finish: None,
            context_limit: None,
            request_body_len: None,
            several_turns: false,
        },
        cache_write_5m: None,
        cache_write_1h: None,
        estimated: Vec::new(),
        cache_chain: None,
        message_id: None,
    }
}

fn count(state: &SharedState, sql: &str) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row(sql, [], |row| row.get(0))
                .map_err(|error| error.to_string())
        })
        .unwrap()
}

fn execute(state: &SharedState, sql: &str) {
    state
        .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
        .unwrap();
}

/// The step references a read from `after` serves.
fn served(state: &SharedState, after: Option<&str>) -> Result<Vec<String>, String> {
    read(state, json!({ "after": after }))
        .map(|page| {
            page.rows
                .iter()
                .map(|row| row["step_ref"].as_str().unwrap().to_owned())
                .collect()
        })
        .map_err(|refusal| refusal.code)
}

/// A subscriber to one session, with the queue its notices arrive in.
fn follow(state: &SharedState, session: &str) -> mpsc::Receiver<i64> {
    let (queue, notices) = mpsc::channel(SUBSCRIBER_QUEUE);
    state
        .step_feed()
        .lock()
        .subscribers
        .push(Arc::new(Subscriber {
            queue,
            lagged: Notify::new(),
            filter: Some(FeedFilter {
                harness: "pi".into(),
                session: session.into(),
            }),
        }));
    notices
}

#[test]
fn a_failed_live_step_commit_leaves_the_writer_ready_for_the_next_call() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};

    let state = test_state();
    let mut notices = follow(&state, "s");
    // Fail every attempt to finish the write by committing it, but permit a
    // full rollback. SQLite reports COMMIT as Unknown in this hooks API.
    state
        .test_writer()
        .authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Savepoint {
                operation: TransactionOperation::Release,
                ..
            }
            | AuthAction::Transaction {
                operation: TransactionOperation::Unknown,
            } => Authorization::Deny,
            _ => Authorization::Allow,
        }))
        .unwrap();
    let error = state
        .publish_runner_step(&live_step("failed", now_ms()))
        .unwrap_err();
    assert!(error.contains("not authorized"), "{error}");
    state
        .test_writer()
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .unwrap();
    assert!(
        state.test_writer().is_autocommit(),
        "failed publication left an open transaction"
    );
    assert!(notices.try_recv().is_err());
    assert_eq!(state.crash_cause(), None);
    record(&state, "kept").unwrap();
    assert_eq!(
        feed::through(&state.test_writer()).unwrap(),
        notices.try_recv().unwrap()
    );
    assert_eq!(served(&state, None).unwrap(), ["kept"]);
}

#[test]
fn a_failed_full_rollback_stops_the_writer_instead_of_reusing_it() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
    for live in [true, false] {
        let state = test_state();
        let mut notices = follow(&state, "s");
        state
            .test_writer()
            .authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Transaction {
                    operation: TransactionOperation::Unknown | TransactionOperation::Rollback,
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))
            .unwrap();
        let error = if live {
            state
                .publish_runner_step(&live_step("failed", now_ms()))
                .unwrap_err()
        } else {
            record(&state, "failed").unwrap_err()
        };
        assert!(error.contains("not authorized"), "{error}");
        assert!(!state.test_writer().is_autocommit());
        assert!(notices.try_recv().is_err());
        assert!(state.crash_cause().unwrap().contains("transaction open"));
        state
            .test_writer()
            .authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
            .unwrap();
        execute(&state, "ROLLBACK");
        assert_eq!(count(&state, "SELECT COUNT(*) FROM step_feed"), 0);
    }
}

#[test]
fn a_failed_nested_feed_rollback_cannot_commit_partial_rows() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
    let state = test_state();
    let mut notices = follow(&state, "s");
    execute(
        &state,
        "CREATE TEMP TRIGGER fail_feed BEFORE UPDATE ON main.step_feed_state
        BEGIN SELECT RAISE(ABORT, 'injected feed failure'); END;",
    );
    state
        .test_writer()
        .authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Savepoint {
                operation: TransactionOperation::Rollback,
                ..
            } => Authorization::Deny,
            _ => Authorization::Allow,
        }))
        .unwrap();
    let result = record(&state, "step");
    state
        .test_writer()
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
        .unwrap();
    assert!(state.test_writer().is_autocommit());
    assert_eq!(state.crash_cause(), None);
    assert!(
        result.is_err(),
        "committed despite an unconfirmed savepoint rollback"
    );
    assert_eq!(count(&state, "SELECT COUNT(*) FROM usage_event"), 0);
    assert_eq!(count(&state, "SELECT COUNT(*) FROM step_feed"), 0);
    assert!(notices.try_recv().is_err());
    execute(&state, "DROP TRIGGER fail_feed");
    record(&state, "step").unwrap();
    assert_eq!(served(&state, None).unwrap(), ["step"]);
}

#[test]
fn a_recorded_call_and_a_live_step_cost_one_commit_each() {
    let directory = tempfile::tempdir().unwrap();
    let (state, log) = state_with_counted_log(&directory);
    record(&state, "warm-up").unwrap();
    let commits = |write: &dyn Fn()| {
        let before = wal_commit_frames(&log);
        write();
        wal_commit_frames(&log) - before
    };

    assert_eq!(commits(&|| record(&state, "one").unwrap()), 1);
    assert_eq!(served(&state, Some("c1")).unwrap(), ["one"]);
    assert_eq!(state.step_feed().through(), Some(2));

    let step = live_step("live", now_ms());
    let announce = || {
        state.publish_runner_step(&step).unwrap();
    };
    assert_eq!(commits(&announce), 1);
    assert_eq!(state.step_feed().through(), Some(3));
}

/// A write that gives the feed no row commits once for itself, whether it moves
/// the feed's position or not. One that changes nothing leaves the feed's state
/// alone too. The log can't show that, because SQLite skips a page whose bytes stay
/// the same, so the test also compares how many rows the connection has changed.
#[test]
fn a_write_without_a_served_step_costs_no_commit_for_the_feed() {
    let directory = tempfile::tempdir().unwrap();
    let (state, log) = state_with_counted_log(&directory);
    record(&state, "warm-up").unwrap();
    let position = || count(&state, "SELECT cache_high_water FROM step_feed_state");

    let before = (wal_commit_frames(&log), position());
    let old = TestStep {
        occurred_at_ms: now_ms() - 2 * feed::FEED_WINDOW_MS,
        ..TestStep::now("history", "old")
    };
    record_steps_for_test(&state, "pi", &[old], false).unwrap();
    assert_eq!(
        (wal_commit_frames(&log), position()),
        (before.0 + 1, before.1 + 1)
    );
    assert_eq!(state.step_feed().through(), Some(1));

    let before = wal_commit_frames(&log);
    state
        .ordered_write(|tx| {
            tx.execute("UPDATE source_runtime SET last_success_ms=1", [])
                .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    assert_eq!(wal_commit_frames(&log), before + 1);

    let changes = || state.with_conn(|conn| Ok(conn.total_changes())).unwrap();
    let before = (wal_commit_frames(&log), changes());
    state.ordered_write(|_| Ok(((), true))).unwrap();
    assert_eq!((wal_commit_frames(&log), changes()), before);
}

/// The feed never costs the ledger a call. The next commit appends what the feed
/// missed, even if it records no step itself and changes nothing that is served,
/// and subscribers are told then. A row written before the failure goes, too: the
/// feed's position doesn't know it.
#[test]
fn a_failed_feed_append_keeps_the_call_and_the_next_commit_makes_up_for_it() {
    for failing in ["INSERT ON main.step_feed", "UPDATE ON main.step_feed_state"] {
        for changed in [true, false] {
            let state = test_state();
            let mut notices = follow(&state, "s");
            execute(
                &state,
                &format!(
                    "CREATE TEMP TRIGGER fail_feed BEFORE {failing}
                     BEGIN SELECT RAISE(ABORT, 'injected feed failure'); END;"
                ),
            );
            record(&state, "missed").unwrap();
            assert_eq!(count(&state, "SELECT COUNT(*) FROM usage_event"), 1);
            assert_eq!(count(&state, "SELECT COUNT(*) FROM step_feed"), 0);
            // A commit that can't append either leaves it to the one after it.
            state.ordered_write(|_| Ok(((), changed))).unwrap();
            assert!(state.step_feed().owes_append());
            assert!(notices.try_recv().is_err());

            execute(&state, "DROP TRIGGER fail_feed");
            state.ordered_write(|_| Ok(((), changed))).unwrap();
            assert_eq!(served(&state, None).unwrap(), ["missed"], "{changed}");
            assert_eq!(notices.try_recv(), Ok(1), "{changed}");
            assert!(!state.step_feed().owes_append());
            state.ordered_write(|_| Ok(((), changed))).unwrap();
            assert!(notices.try_recv().is_err(), "told once");
        }
    }
}

/// SQLite can refuse a transaction at its very end. Nobody may have been told of
/// its steps by then, and the hub must not believe that anything was written.
#[test]
fn nobody_is_told_of_steps_whose_commit_fails() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    let mut notices = follow(&state, "s");
    // A deferred foreign key is checked by COMMIT.
    execute(
        &state,
        "CREATE TEMP TABLE parent (id INTEGER PRIMARY KEY);
         CREATE TEMP TABLE orphan (id REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TEMP TRIGGER fail_commit AFTER INSERT ON main.usage_event
         BEGIN INSERT INTO orphan VALUES (1); END;",
    );
    let told = state.step_feed().through();
    let error = record(&state, "lost").unwrap_err();
    assert!(error.contains("FOREIGN KEY"), "{error}");
    assert!(notices.try_recv().is_err());
    assert_eq!(state.step_feed().through(), told);
    assert_eq!(count(&state, "SELECT COUNT(*) FROM usage_event"), 0);
    assert_eq!(served(&state, None).unwrap(), [""; 0]);

    execute(&state, "DROP TRIGGER fail_commit");
    record(&state, "kept").unwrap();
    let reader = Connection::open(directory.path().join("ledger.db")).unwrap();
    let committed = feed::through(&reader).unwrap();
    assert_eq!(notices.try_recv(), Ok(committed));
    assert_eq!(served(&state, None).unwrap(), ["kept"]);
}

/// The search for steps that an older version left out runs once per process. It
/// counts as done only when the transaction with its rows has committed.
#[test]
fn a_rolled_back_search_for_unserved_steps_is_made_again() {
    let state = test_state();
    let hub = FeedHub::default();
    let searched = |commit: bool| {
        state
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
                let written = hub.append(&tx, true).map_err(|e| e.to_string())?;
                if commit {
                    tx.commit().map_err(|e| e.to_string())?;
                    hub.publish(conn, written).map_err(|e| e.to_string())?;
                }
                Ok(written.caught_up)
            })
            .unwrap()
    };
    assert!(searched(false));
    assert!(searched(true));
    assert!(!searched(true));
}

/// The memory's lock is held while a step is recorded: the call commits, but no
/// subscriber may hear of it before the memory can answer with it.
#[test]
fn a_subscriber_is_told_only_after_the_memory_knows_the_step() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    state.rebuild_recent_steps();
    let told = state.step_feed().through();
    let writer = state.with_recent_steps_for_test(|_| {
        let writer = std::thread::spawn({
            let state = state.clone();
            move || record(&state, "one").unwrap()
        });
        wait_until("the call to commit", || {
            state
                .with_read_op(|conn| {
                    conn.query_row("SELECT COUNT(*) FROM step_feed", [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .map_err(|error| ("internal".into(), error.to_string()))
                })
                .unwrap()
                == 1
        });
        assert_eq!(state.step_feed().through(), told);
        writer
    });
    writer.join().unwrap();
    assert_eq!(state.step_feed().through(), Some(1));
    state.with_recent_steps_for_test(|memory| assert_eq!(memory.kept("pi", "s"), Some(1)));
}

/// A commit whose rows were never told is told with the next one.
#[test]
fn rows_of_an_untold_commit_are_told_with_the_next_one() {
    let state = test_state();
    record(&state, "one").unwrap();
    let mut notices = follow(&state, "untold");
    // A write that reports no change to served state isn't followed by a notice.
    state
        .ordered_write(|tx| {
            tx.execute(
                "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                 SELECT harness,'untold',source,'untold',committed_at_ms,
                     json_set(row_json,'$.step_ref','untold','$.session','untold')
                 FROM step_feed",
                [],
            )
            .map_err(|error| error.to_string())?;
            Ok(((), false))
        })
        .unwrap();
    assert!(notices.try_recv().is_err());
    record(&state, "two").unwrap();
    assert_eq!(notices.try_recv(), Ok(3));
}

/// A computer's clock can start far ahead and then be set right. The feed must not
/// wait for the wrong time to come before it deletes anything.
#[test]
fn a_clock_that_was_ahead_does_not_stop_the_pruning() {
    let state = test_state();
    let start = now_ms();
    let write_at = |after: i64| {
        state.step_feed().set_now_for_test(start + after);
        state.ordered_write(|_| Ok(((), true))).unwrap();
    };
    write_at(10 * feed::FEED_WINDOW_MS);
    state.step_feed().set_now_for_test(start);
    record(&state, "one").unwrap();
    assert_eq!(count(&state, "SELECT COUNT(*) FROM step_feed"), 1);
    write_at(feed::FEED_WINDOW_MS + 61_000);
    assert_eq!(count(&state, "SELECT COUNT(*) FROM step_feed"), 0);
}

/// Expired rows are deleted once a minute, whole batches one after the other. In
/// between a read already leaves them out, and refuses a cursor before them.
#[test]
fn expired_rows_are_deleted_once_a_minute_but_never_served() {
    let state = test_state();
    let start = now_ms();
    let at = |after: i64| state.step_feed().set_now_for_test(start + after);
    at(0);
    record(&state, "seed").unwrap();
    // 2,300 rows that have expired and five that expire in ten seconds, all in
    // front of the live rows recorded below.
    state
        .ordered_write(|tx| {
            tx.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2305)
                 INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                 SELECT harness,'old-'||i,source,session,CASE WHEN i<=2300 THEN ?1 ELSE ?2 END,
                     json_set(row_json,'$.step_ref','old-'||i) FROM step_feed,n",
                [
                    start - feed::FEED_WINDOW_MS - 1,
                    start - feed::FEED_WINDOW_MS + 10_000,
                ],
            )
            .and_then(|_| tx.execute("DELETE FROM step_feed WHERE step_ref='seed'", []))
            .map_err(|error| error.to_string())?;
            Ok(((), false))
        })
        .unwrap();
    let old = || {
        count(
            &state,
            "SELECT COUNT(*) FROM step_feed WHERE step_ref LIKE 'old-%'",
        )
    };

    // The seed's own commit was the first and pruned, so the next is due in a minute.
    at(1_000);
    record(&state, "a").unwrap();
    assert_eq!(old(), 2_305, "a step within the minute deletes nothing");
    let expiring = (2_301..=2_305).map(|index| format!("old-{index}"));
    let live = expiring.chain(["a".to_owned()]).collect::<Vec<_>>();
    assert_eq!(served(&state, None).unwrap(), live);
    assert_eq!(served(&state, Some("c0")).unwrap_err(), "cursor_expired");

    for (after, left) in [(60_000, 1_305), (60_001, 305), (60_002, 0)] {
        at(after);
        record(&state, &format!("at-{after}")).unwrap();
        assert_eq!(old(), left, "a full batch goes on with the next step");
    }

    // The same between two prunings of a feed without a backlog, by live steps.
    let window = feed::FEED_WINDOW_MS;
    at(window + 30_000);
    state
        .publish_runner_step(&live_step("late", start + window + 30_000))
        .unwrap();
    let kept = |state: &SharedState| count(state, "SELECT COUNT(*) FROM step_feed");
    let before = kept(&state);
    at(window + 60_003);
    assert_eq!(served(&state, None).unwrap(), ["late"]);
    state
        .publish_runner_step(&live_step("later", start + window + 60_003))
        .unwrap();
    assert_eq!(kept(&state), before + 1);
    assert_eq!(served(&state, None).unwrap(), ["late", "later"]);
    at(window + 90_000);
    state
        .publish_runner_step(&live_step("last", start + window + 90_000))
        .unwrap();
    assert_eq!(kept(&state), 3, "a minute later the expired rows are gone");
}
