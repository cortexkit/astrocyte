#[test]
fn vault_charge_basis_cache_migration_103_adds_only_the_cache_table() {
    let (_directory, store) = migration_store();
    let (before_103, _) = migration_parts(103);
    store.migrate("astrocyte", before_103).unwrap();
    let read_catalog_copy = |conn: &Connection| {
        conn.query_row(
            "SELECT rates_version,read_at_ms,facts_json FROM charge_basis_cache WHERE id=1",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )
    };
    let (before_rows, before_catalog, before_schema) = store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,recorded_at_ms)
                  VALUES ('a','fixture','a','subscription_included',1);
                 INSERT INTO charge_basis_decision
                  SELECT event_key,'apikey','unknown','subscription_included','vault:override'
                  FROM usage_event WHERE event_id='a';
                 INSERT INTO charge_basis_cache(id,rates_version,read_at_ms,facts_json)
                  VALUES (1,7,5,'{\"pairs\":{},\"plans\":{}}');",
            )?;
            Ok((
                charge_basis_decision_bytes(conn)?,
                read_catalog_copy(conn)?,
                charge_basis_schema(conn)?,
            ))
        })
        .unwrap();
    assert_eq!(before_rows.len(), 1);
    assert!(!before_schema
        .iter()
        .any(|(name, _)| name == "vault_charge_basis_cache"));

    let (through_103, _) = migration_parts(104);
    let migrated = store.migrate("astrocyte", through_103).unwrap();
    assert_eq!((migrated.recorded, migrated.applied), (103, 1));
    store
        .with_conn(|conn| {
            assert_eq!(charge_basis_decision_bytes(conn)?, before_rows);
            assert_eq!(read_catalog_copy(conn)?, before_catalog);
            let after = charge_basis_schema(conn)?;
            let added: Vec<_> = after
                .iter()
                .filter(|entry| !before_schema.contains(entry))
                .map(|(name, _)| name.as_str())
                .collect();
            assert_eq!(added, ["vault_charge_basis_cache"]);
            assert!(before_schema.iter().all(|entry| after.contains(entry)));
            let saved: i64 =
                conn.query_row("SELECT count(*) FROM vault_charge_basis_cache", [], |row| {
                    row.get(0)
                })?;
            assert_eq!(saved, 0);
            assert_eq!(
                conn.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))?,
                "ok"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn allowance_migration_104_adds_nullable_columns_and_preserves_existing_rows() {
    let (through_104, _) = migration_parts(105);
    let (_directory, empty) = migration_store();
    assert_eq!(
        empty.migrate("astrocyte", through_104).unwrap().recorded,
        104
    );
    let (_directory, store) = migration_store();
    let (through_103, _) = migration_parts(104);
    store.migrate("astrocyte", through_103).unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO vault_charge_basis_cache VALUES ('example','metered_api','override');
            INSERT INTO budget_hold(request_id,hold_id,placed_at_ms,last_granted_at_ms)
            VALUES ('request','hold',1,1);
            INSERT INTO budget_increment(request_id,hold_request_id,estimated_nanos,granted_at_ms)
            VALUES ('request','request',7,1);",
            )?;
            Ok(())
        })
        .unwrap();
    let migrated = store.migrate("astrocyte", through_104).unwrap();
    assert_eq!((migrated.recorded, migrated.applied), (104, 1));
    store
        .with_conn(|conn| {
            let vault: (String, String, String, Option<String>) =
                conn.query_row("SELECT * FROM vault_charge_basis_cache", [], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?;
            assert_eq!(
                vault,
                (
                    "example".into(),
                    "metered_api".into(),
                    "override".into(),
                    None
                )
            );
            let grant = conn.query_row(
                "SELECT estimated_nanos,allowance_grant FROM budget_increment",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<String>>(1)?)),
            )?;
            assert_eq!(grant, (7, None));
            let epoch: Option<i64> =
                conn.query_row("SELECT allowance_epoch FROM budget_hold", [], |row| {
                    row.get(0)
                })?;
            assert_eq!(epoch, None);
            Ok(())
        })
        .unwrap();
}

#[test]
fn vault_charge_basis_cache_accepts_only_known_answers_and_allows_replacement() {
    let conn = crate::test_support::conn();
    let insert =
        "INSERT INTO vault_charge_basis_cache(credential_id,charge_basis,charge_basis_source)
                  VALUES (?1,?2,?3)";
    for (id, basis, source) in [
        ("a", "metered_api", Some("override")),
        ("b", "subscription_included", Some("plan")),
        ("c", "subscription_included", Some("method")),
        ("d", "metered_api", None),
    ] {
        assert_eq!(
            conn.execute(insert, rusqlite::params![id, basis, source])
                .unwrap(),
            1
        );
    }
    for (id, basis, source) in [
        ("e", "unknown", Some("override")),
        ("f", "metered_api", Some("catalog")),
    ] {
        let error = conn
            .execute(insert, rusqlite::params![id, basis, source])
            .unwrap_err();
        assert!(
            error.to_string().contains("CHECK constraint failed"),
            "{error}"
        );
    }
    // Unlike the ledger tables, the copy is replaced as a whole.
    assert_eq!(
        conn.execute("DELETE FROM vault_charge_basis_cache", [])
            .unwrap(),
        4
    );
}
