use super::*;
use crate::state::{leased_test_state, test_state, transaction_commits_for_test};
use astrocyte_core::execution::{revision, DRAIN_BATCH_LIMIT};
use astrocyte_core::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
use serde_json::json;

fn seed_backlog(state: &SharedState, count: usize) {
    state
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction().unwrap();
            tx.execute(
                "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<?1)
             INSERT INTO run_event(event_key,runner,kind,run_id,session_ref,at_ms,body)
             SELECT printf('pending-%06d',n),'broca','started',printf('pending-%06d',n),
                    'fixture-session',n,X'01' FROM seq",
                [i64::try_from(count).unwrap()],
            )
            .unwrap();
            // The migration puts existing evidence in the durable queue before
            // the connection has a marker for newly ingested atoms.
            tx.execute(
                "INSERT INTO execution_dirty_atom SELECT 'broca',run_id FROM run_event",
                [],
            )
            .unwrap();
            tx.commit().unwrap();
            Ok(())
        })
        .unwrap();
}

fn queue_len(state: &SharedState) -> usize {
    state
        .with_read_op(|conn| Ok(usize::try_from(execution::queued_atoms(conn).unwrap()).unwrap()))
        .unwrap()
}

fn record_call(state: &SharedState, reference: &str, time: i64) {
    let request: EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca", "producer_ref":reference, "session":"fixture-session",
        "run_ref":"fixture-run", "occurred_at_ms":time, "provider":"fixture-provider",
        "model":"fixture-model", "charge_basis":"metered_api", "measurements":[],
    }))
    .unwrap();
    state
        .ordered_write(|tx| {
            record_event_in_tx(tx, &request, time, DeliveryPath::Read).unwrap();
            Ok(((), true))
        })
        .unwrap();
}

#[test]
fn execution_backfill_startup_serves_with_fifty_thousand_atoms_still_queued() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    seed_backlog(&state, 50_000);
    drop(state);

    let state = leased_test_state(&directory);
    crate::hydrate_startup(&state);
    record_call(&state, "pre-hello", 9);
    assert!(!backfill_tick(&state));
    // The served read works without requiring any projection work, and the
    // first post-registration read can see exactly what remains to catch up.
    state.identify_budget_computer(Some("00000000000000000000000000000001".parse().unwrap()));
    state.acknowledge_module_hello();
    let response = crate::ops::dispatch_with_clock(
        &state,
        crate::ops::OP_RUNS_LIST,
        json!({"v":2,"from_ms":0,"to_ms":20}),
        || 20,
    )
    .unwrap();
    assert_eq!(response["totals"]["executions"], 0);
    assert_eq!(queue_len(&state), 50_001);
    assert_eq!(
        state
            .with_read_op(|conn| Ok(revision(conn).unwrap()))
            .unwrap(),
        0
    );
}

#[test]
fn execution_backfill_ingest_drains_no_more_than_one_batch() {
    let state = test_state();
    let start = DRAIN_BATCH_LIMIT + 50;
    seed_backlog(&state, start);
    state.acknowledge_module_hello();
    // An unrelated write cannot turn into a backfill transaction.
    state
        .ordered_write(|tx| {
            tx.execute("CREATE TEMP TABLE unrelated_write (id INTEGER)", [])
                .unwrap();
            tx.execute("INSERT INTO unrelated_write VALUES (1)", [])
                .unwrap();
            Ok(((), false))
        })
        .unwrap();
    assert_eq!(queue_len(&state), start);
    let before = transaction_commits_for_test();
    record_call(&state, "after-hello", 12);
    assert_eq!(transaction_commits_for_test(), before + 1);
    let remaining = queue_len(&state);
    assert!((start + 1 - DRAIN_BATCH_LIMIT..=start).contains(&remaining));
    state
        .with_read_op(|conn| {
            let live_call: i64 = conn
                .query_row(
                    "SELECT e.last_activity_ms FROM execution e
             JOIN execution_local_id k ON k.local_id=e.execution_id
             WHERE k.kind='broca' AND k.name='fixture-run'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(live_call, 12);
            assert_eq!(revision(conn).unwrap(), 1);
            Ok(())
        })
        .unwrap();
}

fn snapshot(state: &SharedState) -> Vec<Vec<Vec<rusqlite::types::Value>>> {
    state
        .with_read_op(|conn| {
            Ok([
                "execution",
                "execution_key",
                "execution_atom",
                "execution_runner",
                "execution_task",
                "execution_dependency",
            ]
            .into_iter()
            .map(|table| {
                let mut statement = conn
                    .prepare(&format!("SELECT * FROM {table} ORDER BY 1,2"))
                    .unwrap();
                let width = statement.column_count();
                statement
                    .query_map([], |r| (0..width).map(|i| r.get(i)).collect())
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap()
            })
            .collect())
        })
        .unwrap()
}

#[test]
fn execution_backfill_background_commits_bounded_batches_and_matches_rebuild() {
    let state = test_state();
    let count = 2 * DRAIN_BATCH_LIMIT + 41;
    seed_backlog(&state, count);
    state.acknowledge_module_hello();

    let mut remaining = count;
    let before = transaction_commits_for_test();
    while remaining != 0 {
        let more = backfill_tick(&state);
        let next = queue_len(&state);
        assert!(next < remaining && remaining - next <= DRAIN_BATCH_LIMIT);
        assert_eq!(more, next != 0);
        remaining = next;
    }
    let commits = transaction_commits_for_test();
    assert!(commits >= before + 3);
    assert!(!backfill_tick(&state));
    assert_eq!(transaction_commits_for_test(), commits);

    let projected = snapshot(&state);
    assert_eq!(projected[0].len(), count);
    state
        .ordered_write(|tx| {
            execution::rebuild(tx)?;
            Ok(((), false))
        })
        .unwrap();
    assert_eq!(snapshot(&state), projected);
}
