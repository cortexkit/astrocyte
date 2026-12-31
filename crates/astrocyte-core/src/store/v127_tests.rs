#[test]
fn migration_127_does_not_visit_ledger_rows_or_backfill_turns() {
    let measure = |history| {
        let (_directory, store) = migration_store();
        let (before, step) = migration_parts(127);
        assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 126);
        store.with_conn(|conn| {
            conn.execute(
                "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<?1)
                 INSERT INTO usage_event
                    (event_id,producer,producer_ref,runner,occurred_at_ms,recorded_at_ms,charge_basis)
                 SELECT 'call-'||n,'pi','call-'||n,'thalamus',n,n,'metered_api' FROM seq",
                [history],
            )?;
            let tx = conn.unchecked_transaction()?;
            tx.execute_batch(
                "INSERT INTO thalamus_payer_record
                    (attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,
                     provider,model,auth_selection)
                 VALUES ('attempt',1,'fixture','pi','host','main',1,'provider','model','auth');
                 INSERT INTO thalamus_payer_call_identity VALUES ('attempt','call-1');
                 INSERT INTO thalamus_payer_run_link VALUES ('attempt','turn','run');",
            )?;
            tx.commit()?;
            let tx = conn.unchecked_transaction()?;
            let counter = VmCounter::start(conn);
            tx.execute_batch(step.statements)?;
            tx.commit()?;
            let steps = counter.steps();
            for table in ["execution_turn_calls", "execution_new_call"] {
                assert_eq!(conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get::<_, i64>(0))?, 0);
            }
            let tx = conn.unchecked_transaction()?;
            assert_eq!(crate::execution::drain_batch(&tx).unwrap(), 1);
            tx.commit()?;
            assert_eq!(conn.query_row("SELECT first_call_ms FROM execution", [], |r| r.get::<_, i64>(0))?, 1);
            Ok(steps)
        }).unwrap()
    };
    let small = measure(50_i64);
    let large = measure(5_000_i64);
    println!("Migration 127: {small} steps (50 calls), {large} steps (5000 calls)");
    assert!(small > 0);
    assert!(small.abs_diff(large) <= 50, "{small} vs {large} VM steps");
}
