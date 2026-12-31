#[test]
fn migration_130_leaves_runs_ready_and_does_not_visit_the_ledger() {
    let measure = |history| {
        let (_directory, store) = migration_store();
        let (before, step) = migration_parts(130);
        assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 129);
        store.with_conn(|conn| {
            conn.execute(
                "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<?1)
                 INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,charge_basis)
                 SELECT 'call-'||n,'pi','call-'||n,n,n,'metered_api' FROM seq",
                [history],
            )?;
            conn.execute_batch(
                "INSERT INTO valuation_hour(kind,hour_number,revision) VALUES(0,7,9);
                 INSERT INTO valuation_run_hour VALUES(0,7,9,0,0,1);
                 DELETE FROM valuation_run_dirty_hour;",
            )?;
            let tx = conn.unchecked_transaction()?;
            let counter = VmCounter::start(conn);
            tx.execute_batch(step.statements)?;
            tx.commit()?;
            let steps = counter.steps();
            let read = |sql| conn.query_row(sql, [], |row| row.get::<_, i64>(0));
            assert_eq!(read("SELECT count(*) FROM valuation_run_paid_cell")?, 0);
            assert_eq!(read("SELECT count(*) FROM valuation_run_dirty_hour")?, 0);
            assert_eq!(read("SELECT count(*) FROM valuation_run_hour WHERE revision=9 AND valued=1 AND paid_built=0")?, 1);
            assert_eq!(read("SELECT count(*) FROM usage_event")?, history);
            Ok(steps)
        }).unwrap()
    };
    let small = measure(50_i64);
    let large = measure(5_000_i64);
    println!("Migration 130: {small} VM steps with 50 calls, {large} with 5000 calls");
    assert!(small > 0);
    assert!(small.abs_diff(large) <= 50, "{small} vs {large} VM steps");
}
