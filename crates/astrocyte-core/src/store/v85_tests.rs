#[test]
fn schema_v85_measurement_estimates_migrate_without_touching_history() {
    fn rehearse(history: i64) -> u64 {
        let (_directory, store) = migration_store();
        let (before, migration) = migration_parts(85);
        assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 84);
        store.with_conn(|conn| {
            conn.execute_batch("PRAGMA foreign_keys=ON")?;
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<?1)
                 INSERT INTO usage_event(event_key,event_id,producer,producer_ref,recorded_at_ms,charge_basis)
                 SELECT i, 'event-'||i, 'broca', 'ref-'||i, 1, 'metered_api' FROM n",
                [history],
            )?;
            tx.execute(
                "INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                 SELECT event_key,'input','token','billed','usage.input_tokens',event_key,0 FROM usage_event",
                [],
            )?;
            tx.commit()?;

            let changes = conn.total_changes();
            let counter = VmCounter::start(conn);
            let tx = conn.unchecked_transaction()?;
            tx.execute_batch(migration.statements)?;
            tx.commit()?;
            let steps = counter.steps();
            assert!(steps > 0);
            assert_eq!(conn.total_changes(), changes, "a migration must not write historical rows");
            assert_eq!(
                conn.query_row("SELECT count(*) FROM measurement_estimate", [], |row| row.get::<_, i64>(0))?,
                0,
            );
            assert_eq!(
                conn.query_row("SELECT count(*) FROM measurement", [], |row| row.get::<_, i64>(0))?,
                history,
            );

            assert!(conn.execute("INSERT INTO measurement_estimate VALUES (1,'output','token')", []).is_err());
            assert_eq!(conn.execute("INSERT INTO measurement_estimate VALUES (1,'input','token')", [])?, 1);
            for (sql, trigger) in [
                ("UPDATE measurement_estimate SET role=role", "measurement_estimate_no_update"),
                ("DELETE FROM measurement_estimate", "measurement_estimate_no_delete"),
            ] {
                assert!(conn.execute(sql, []).unwrap_err().to_string().contains(trigger));
            }
            Ok(steps)
        }).unwrap()
    }

    let small = rehearse(1);
    let large = rehearse(100_000);
    assert_eq!(
        large, small,
        "migration VM steps grew with measurement history"
    );
}
