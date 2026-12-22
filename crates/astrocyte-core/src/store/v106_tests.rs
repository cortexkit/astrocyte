
#[test]
fn catalog_trust_migration_106_keeps_decisions_and_admits_only_the_deferred_sources() {
    let (_directory, store) = migration_store();
    let (through_105, _) = migration_parts(106);
    store.migrate("astrocyte", through_105).unwrap();
    let before = store
        .with_conn(|conn| {
            for (id, source) in [
                ("a", "setting"),
                ("b", "vault:override"),
                ("c", "catalog:plan:openai/plus"),
            ] {
                conn.execute(
                    "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,recorded_at_ms)
                     VALUES (?1,'fixture',?1,'metered_api',1)",
                    [id],
                )?;
                conn.execute(
                    "INSERT INTO charge_basis_decision
                     SELECT event_key,'oauth','unknown','metered_api',?2 FROM usage_event WHERE event_id=?1",
                    [id, source],
                )?;
            }
            charge_basis_decision_bytes(conn)
        })
        .unwrap();
    assert_eq!(before.len(), 3);
    let migrated = store.migrate("astrocyte", MIGRATIONS).unwrap();
    assert!(migrated.applied >= 1);
    store
        .with_conn(|conn| {
            assert_eq!(charge_basis_decision_bytes(conn)?, before);
            assert_eq!(
                crate::catalog_trust::load(conn)?,
                crate::catalog_trust::HeldTrust::default()
            );
            assert_eq!(crate::charge_basis::deferred_count(conn)?, 0);
            assert!(!conn.prepare("PRAGMA foreign_key_check")?.exists([])?);
            for (id, source, accepted) in [
                ("d", "catalog_withdrawn", true),
                ("e", "catalog_trust_unreadable", true),
                ("f", "catalog_trust_changed", true),
                ("g", "catalog_gone", false),
            ] {
                conn.execute(
                    "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,recorded_at_ms)
                     VALUES (?1,'fixture',?1,'unknown',1)",
                    [id],
                )?;
                let written = conn.execute(
                    "INSERT INTO charge_basis_decision
                     SELECT event_key,'oauth','metered_api','unknown',?2 FROM usage_event WHERE event_id=?1",
                    [id, source],
                );
                assert_eq!(written.is_ok(), accepted, "{source}: {written:?}");
            }
            for statement in [
                "UPDATE charge_basis_decision SET source='pair'",
                "DELETE FROM charge_basis_decision",
                "INSERT OR REPLACE INTO charge_basis_decision SELECT * FROM charge_basis_decision",
            ] {
                let error = conn.execute_batch(statement).unwrap_err();
                assert!(error.to_string().contains("charge_basis_decision is immutable"), "{error}");
            }
            Ok(())
        })
        .unwrap();
}
