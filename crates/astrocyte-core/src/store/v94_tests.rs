#[test]
fn schema_v94_repairs_only_wholly_shadowed_vault_restamps() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(94);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 93);
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO vault_plan_history (
            credential_id,provider,account_id,source,effective_from_ms,observed_at_ms
         ) VALUES
            ('repair','anthropic','literal_%','vault',10,10),
            ('repair','anthropic','literal_%:org','vault',50,50),
            ('no-hand','anthropic','absent','vault',10,10),
            ('no-hand','anthropic','absent:org','vault',50,50),
            ('starts-late','anthropic','later','vault',10,10),
            ('starts-late','anthropic','later:org','vault',50,50),
            ('repointed','anthropic','literal_%','vault',10,10),
            ('repointed','anthropic','literal_Z:org','vault',50,50),
            ('wrong-order','anthropic','reverse:org','vault',10,10),
            ('wrong-order','anthropic','reverse','vault',50,50),
            ('future','anthropic','future','vault',10,10),
            ('future','anthropic','future:org','vault',50,50),
            ('chained','anthropic','chain','vault',10,10),
            ('chained','anthropic','chain:org','vault',50,50),
            ('gap','anthropic','gap','vault',10,10),
            ('gap','anthropic','gap:org','vault',50,50);
         INSERT INTO account_subscription VALUES
            ('literal_%','anthropic','manual',20000,'USD',2,'month',10,NULL,NULL),
            ('later','anthropic','manual',20000,'USD',2,'month',11,NULL,NULL),
            ('reverse','anthropic','manual',20000,'USD',2,'month',10,NULL,NULL),
            ('future','anthropic','manual',20000,'USD',2,'month',32503680000000,NULL,NULL),
            ('chain','anthropic','smaller',10000,'USD',2,'month',10,30,NULL),
            ('chain','anthropic','manual',20000,'USD',2,'month',30,NULL,NULL),
            ('gap','anthropic','smaller',10000,'USD',2,'month',10,20,NULL),
            ('gap','anthropic','manual',20000,'USD',2,'month',30,NULL,NULL);
         INSERT INTO credential_subscription VALUES
            ('repair','anthropic','anthropic/max_20x',20000,'USD',2,'month',10,NULL,'vault','literal_%:org'),
            ('no-hand','anthropic','anthropic/max_20x',20000,'USD',2,'month',10,NULL,'vault','absent:org'),
            ('starts-late','anthropic','anthropic/max_20x',20000,'USD',2,'month',10,NULL,'vault','later:org'),
            ('repointed','anthropic','anthropic/max_20x',20000,'USD',2,'month',10,NULL,'vault','literal_Z:org'),
            ('wrong-order','anthropic','anthropic/max_20x',20000,'USD',2,'month',10,NULL,'vault','reverse:org'),
            ('future','anthropic','anthropic/max_20x',20000,'USD',2,'month',32503680000000,NULL,'vault','future:org'),
            ('chained','anthropic','anthropic/max_20x',20000,'USD',2,'month',10,NULL,'vault','chain:org'),
            ('gap','anthropic','anthropic/max_20x',20000,'USD',2,'month',10,NULL,'vault','gap:org');",
    )).unwrap();
    let hand = store
        .with_conn(|conn| Ok(table_rows(conn, "account_subscription")))
        .unwrap();
    let through_v94 = &MIGRATIONS[..=before.len()];
    let outcome = store.migrate("astrocyte", through_v94).unwrap();
    assert_eq!((outcome.recorded, outcome.applied), (94, 1));
    assert_eq!(store.migrate("astrocyte", through_v94).unwrap().applied, 0);
    store.with_conn(|conn| {
        let rows: Vec<(String, Option<i64>)> = conn.prepare(
            "SELECT credential_ref,effective_to_ms FROM credential_subscription ORDER BY credential_ref",
        )?.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
        assert_eq!(rows, [
            ("chained".into(), Some(11)),
            ("future".into(), None),
            ("gap".into(), None),
            ("no-hand".into(), None),
            ("repair".into(), Some(11)),
            ("repointed".into(), None),
            ("starts-late".into(), None),
            ("wrong-order".into(), None),
        ]);
        assert_eq!(table_rows(conn, "account_subscription"), hand);
        assert_eq!(conn.query_row("SELECT count(person_id) FROM vault_plan_history", [], |row| row.get::<_, i64>(0))?, 0);
        Ok(())
    }).unwrap();
}
