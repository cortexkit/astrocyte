#[test]
fn charge_basis_decision_rename_keeps_rows_triggers_and_pre_switch_basis() {
    let (_directory, store) = migration_store();
    let (before_99, _) = migration_parts(99);
    store.migrate("astrocyte", before_99).unwrap();
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,recorded_at_ms)
          VALUES ('old-a','producer','ref-a','metered_api',1), ('old-b','producer','ref-b','unknown',2);
         INSERT INTO charge_basis_shadow
          SELECT event_key, 'oauth', charge_basis, 'subscription_included', 'plan:openai/plus'
          FROM usage_event WHERE event_id='old-a';
         INSERT INTO charge_basis_shadow
          SELECT event_key, 'apikey', charge_basis, 'metered_api', 'setting'
          FROM usage_event WHERE event_id='old-b';"
    )).unwrap();

    assert_eq!(
        migrate_store(&store).unwrap().migrated.recorded,
        MIGRATIONS.last().unwrap().version
    );
    assert_eq!(migrate_store(&store).unwrap().migrated.applied, 0);
    store.with_conn(|conn| {
        conn.pragma_update(None, "recursive_triggers", false)?;
        for statement in [
            "UPDATE charge_basis_decision SET source='pair'",
            "DELETE FROM charge_basis_decision",
            "INSERT OR REPLACE INTO charge_basis_decision SELECT * FROM charge_basis_decision",
        ] {
            let error = conn.execute_batch(statement).unwrap_err();
            assert!(error.to_string().contains("charge_basis_decision is immutable"), "{error}");
        }
        let rows = conn.prepare(
            "SELECT e.event_id,e.charge_basis,d.sign_in_method,d.producer_basis,d.decided_basis,d.source
             FROM charge_basis_decision d JOIN usage_event e USING(event_key) ORDER BY e.event_id"
        )?.query_map([], |r| Ok([
            r.get::<_, String>(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?,
        ]))?.collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(rows, [
            ["old-a", "metered_api", "oauth", "metered_api", "subscription_included", "plan:openai/plus"],
            ["old-b", "unknown", "apikey", "unknown", "metered_api", "setting"],
        ]);
        let triggers = conn.prepare(
            "SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name='charge_basis_decision' ORDER BY name"
        )?.query_map([], |r| r.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(triggers, [
            "charge_basis_decision_no_delete", "charge_basis_decision_no_replace", "charge_basis_decision_no_update",
        ]);
        assert_eq!(conn.query_row("SELECT count(*) FROM sqlite_schema WHERE name='charge_basis_shadow'", [], |r| r.get::<_, i64>(0))?, 0);
        Ok(())
    }).unwrap();
}
