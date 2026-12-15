#[test]
fn charge_basis_migration_preserves_existing_calls_and_enforces_immutable_evidence() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(98);
    store.migrate("astrocyte", before).unwrap();
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO usage_event(event_id,producer,producer_ref,provider,auth_selection,charge_basis,recorded_at_ms)
         VALUES ('call','producer','ref','openai','oauth:openai:login','metered_api',1)"
    )).unwrap();

    let through_98 = &MIGRATIONS[..=before.len()];
    assert_eq!(store.migrate("astrocyte", through_98).unwrap().recorded, 98);
    assert_eq!(store.migrate("astrocyte", through_98).unwrap().applied, 0);
    store.with_conn(|conn| {
        let before: (String, i64) = conn.query_row(
            "SELECT charge_basis, (SELECT count(*) FROM charge_basis_shadow) FROM usage_event WHERE event_id='call'",
            [], |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(before, ("metered_api".into(), 0));
        conn.pragma_update(None, "recursive_triggers", false)?;
        conn.execute_batch(
            "INSERT INTO charge_basis_shadow SELECT event_key,'oauth',charge_basis,'unknown','none' FROM usage_event WHERE event_id='call'"
        )?;
        for statement in [
            "UPDATE charge_basis_shadow SET source='pair'",
            "DELETE FROM charge_basis_shadow",
            "INSERT OR REPLACE INTO charge_basis_shadow SELECT event_key,sign_in_method,producer_basis,'metered_api','setting' FROM charge_basis_shadow",
        ] {
            let error = conn.execute_batch(statement).unwrap_err();
            assert!(error.to_string().contains("charge_basis_shadow is immutable"), "{error}");
        }
        let after: (String, String, String) = conn.query_row(
            "SELECT producer_basis, decided_basis, source FROM charge_basis_shadow",
            [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        assert_eq!(after, ("metered_api".into(), "unknown".into(), "none".into()));
        Ok(())
    }).unwrap();
}
