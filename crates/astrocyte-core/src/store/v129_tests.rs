#[test]
fn migration_129_queues_spans_without_visiting_the_ledger() {
    let measure = |history| {
        let (_directory, store) = migration_store();
        let (before, step) = migration_parts(129);
        assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 128);
        store
            .with_conn(|conn| {
                conn.execute(
                    "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<?1)
                     INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,charge_basis)
                     SELECT 'call-'||n,'pi','call-'||n,n,n,'metered_api' FROM seq",
                    [history],
                )?;
                conn.execute_batch(
                    "INSERT INTO attribution_span VALUES(1,0,23,0,86400000,1),
                         (2,24,47,86400000,172800000,0);
                     INSERT INTO attribution_span_cell VALUES(1,0,0,0,0,'[]','api',NULL,NULL,'{}','100','{}');",
                )?;
                let tx = conn.unchecked_transaction()?;
                let counter = VmCounter::start(conn);
                tx.execute_batch(step.statements)?;
                tx.commit()?;
                let steps = counter.steps();
                let read = |sql| conn.query_row(sql, [], |row| row.get::<_, i64>(0));
                assert_eq!(read("SELECT count(*) FROM valuation_span_cell")?, 0);
                assert_eq!(read("SELECT count(*) FROM attribution_span WHERE built=0")?, 2);
                assert_eq!(read("SELECT count(*) FROM attribution_span_cell WHERE list_numerator='100'")?, 1);
                assert_eq!(read("SELECT count(*) FROM usage_event")?, history);
                Ok(steps)
            })
            .unwrap()
    };
    let small = measure(50_i64);
    let large = measure(5_000_i64);
    println!("Migration 129: {small} VM steps with 50 calls, {large} with 5000 calls");
    assert!(small > 0);
    assert!(small.abs_diff(large) <= 50, "{small} vs {large} VM steps");
}
