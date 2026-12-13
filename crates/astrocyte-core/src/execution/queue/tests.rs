use super::*;
use crate::{store::VmCounter, test_support};
use std::cell::Cell;

fn seed(conn: &Connection, count: usize) {
    conn.execute(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<?1)
         INSERT INTO run_event(event_key,runner,kind,run_id,session_ref,at_ms,body)
         SELECT printf('pending-%06d',n),'broca','started',printf('pending-%06d',n),
                'fixture-session',n,X'01' FROM seq",
        [i64::try_from(count).unwrap()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO execution_dirty_atom SELECT 'broca',run_id FROM run_event",
        [],
    )
    .unwrap();
}

#[test]
fn execution_backfill_stops_at_time_budget_after_completing_a_group() {
    let conn = test_support::conn();
    seed(&conn, 3 * GROUP_LIMIT);
    let tx = conn.unchecked_transaction().unwrap();
    let moments = Cell::new(0);
    let drained = drain_with_clock(&tx, || {
        let count = moments.get();
        moments.set(count + 1);
        if count == 0 {
            Duration::ZERO
        } else {
            BUDGET
        }
    })
    .unwrap();
    assert_eq!(drained, GROUP_LIMIT);
    tx.commit().unwrap();
    assert_eq!(
        queued_atoms(&conn).unwrap(),
        i64::try_from(2 * GROUP_LIMIT).unwrap()
    );
    assert_eq!(
        conn.query_row("SELECT count(*) FROM execution", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        i64::try_from(GROUP_LIMIT).unwrap()
    );
}

#[test]
fn execution_backfill_batch_sqlite_steps_at_the_entry_cap() {
    let conn = test_support::conn();
    seed(&conn, DRAIN_BATCH_LIMIT + 50);
    let counter = VmCounter::start(&conn);
    let tx = conn.unchecked_transaction().unwrap();
    // Measure the full batch even when counting each SQLite instruction
    // would otherwise consume the wall-clock budget on this machine.
    let drained = drain_with_clock(&tx, || Duration::ZERO).unwrap();
    tx.commit().unwrap();
    let steps = counter.steps();
    println!("Execution backfill: {steps} SQLite VM steps for {drained} atoms in one transaction");
    assert_eq!(drained, DRAIN_BATCH_LIMIT);
    assert!(steps > 0);
    assert_eq!(queued_atoms(&conn).unwrap(), 50);
    assert_eq!(crate::execution::revision(&conn).unwrap(), 1);
}
