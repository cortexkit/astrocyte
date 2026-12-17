fn charge_basis_schema(conn: &Connection) -> rusqlite::Result<Vec<(String, Option<String>)>> {
    conn.prepare("SELECT name,sql FROM sqlite_master ORDER BY type,name")?
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect()
}

fn charge_basis_decision_bytes(conn: &Connection) -> rusqlite::Result<Vec<(i64, [Vec<u8>; 4])>> {
    conn.prepare(
        "SELECT event_key,CAST(sign_in_method AS BLOB),CAST(producer_basis AS BLOB),
                CAST(decided_basis AS BLOB),CAST(source AS BLOB)
           FROM charge_basis_decision ORDER BY event_key",
    )?
    .query_map([], |row| {
        Ok((
            row.get(0)?,
            [row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?],
        ))
    })?
    .collect()
}

#[test]
fn charge_basis_migration_102_preserves_each_old_source_and_only_widens_the_check() {
    let (_directory, store) = migration_store();
    let (before_102, _) = migration_parts(102);
    store.migrate("astrocyte", before_102).unwrap();
    let (before_rows, before_schema) = store
        .with_conn(|conn| {
            for (id, method, producer, decided, source) in [
                ("a", "apikey", "metered_api", "subscription_included", "setting"),
                ("b", "oauth", "unknown", "metered_api", "pair"),
                ("c", "apikey", "subscription_included", "unknown", "none"),
                ("d", "oauth", "metered_api", "metered_api", "producer"),
                ("e", "oauth", "unknown", "subscription_included", "plan:openai/Plus"),
            ] {
                conn.execute(
                    "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,recorded_at_ms)
                     VALUES (?1,'fixture',?1,?2,1)",
                    rusqlite::params![id, decided],
                )?;
                conn.execute(
                    "INSERT INTO charge_basis_decision
                     SELECT event_key,?2,?3,?4,?5 FROM usage_event WHERE event_id=?1",
                    rusqlite::params![id, method, producer, decided, source],
                )?;
            }
            Ok((charge_basis_decision_bytes(conn)?, charge_basis_schema(conn)?))
        })
        .unwrap();
    assert_eq!(before_rows.len(), 5);
    // Stop at 102 so later migrations' tables don't enter the schema comparison.
    let (through_102, _) = migration_parts(103);
    let migrated = store.migrate("astrocyte", through_102).unwrap();
    assert_eq!((migrated.recorded, migrated.applied), (102, 1));
    store.with_conn(|conn| {
        assert_eq!(charge_basis_decision_bytes(conn)?, before_rows);
        let expected_schema: Vec<_> = before_schema.into_iter().map(|(name, sql)| {
            let sql = if name == "charge_basis_decision" {
                sql.map(|sql| sql.replace(
                    "CHECK(source IN ('setting','pair','none','producer') OR source LIKE 'plan:%/_%')",
                    "CHECK(source IN ('setting','pair','none','producer','vault:override','vault:plan','vault:method','vault:unknown','catalog:pair') OR source LIKE 'plan:%/_%' OR source LIKE 'catalog:plan:%/_%')",
                ))
            } else {
                sql
            };
            (name, sql)
        }).collect();
        assert_eq!(charge_basis_schema(conn)?, expected_schema);
        assert!(!conn.prepare("PRAGMA foreign_key_check")?.exists([])?);
        assert_eq!(conn.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))?, "ok");
        Ok(())
    }).unwrap();
}

#[test]
fn charge_basis_migration_102_accepts_only_known_sources_and_preserves_immutability() {
    let conn = crate::test_support::conn();
    conn.pragma_update(None, "recursive_triggers", false)
        .unwrap();
    let insert = "INSERT INTO charge_basis_decision
                  SELECT event_key,'apikey','unknown','metered_api',?1 FROM usage_event WHERE event_id=?2";
    for (id, source) in [
        ("a", "vault:override"),
        ("b", "vault:plan"),
        ("c", "vault:method"),
        ("d", "vault:unknown"),
        ("e", "catalog:pair"),
        ("f", "catalog:plan:openai/plus"),
        ("g", "bad"),
    ] {
        conn.execute(
            "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,recorded_at_ms)
             VALUES (?1,'fixture',?1,'metered_api',1)",
            [id],
        )
        .unwrap();
        if source != "bad" {
            assert_eq!(conn.execute(insert, [source, id]).unwrap(), 1);
        }
    }
    for source in [
        "vault:override:extra",
        "catalog:method",
        "catalog:plan:openai/",
    ] {
        let error = conn.execute(insert, [source, "g"]).unwrap_err();
        assert!(
            error.to_string().contains("CHECK constraint failed"),
            "{error}"
        );
    }
    let before = charge_basis_decision_bytes(&conn).unwrap();
    for statement in [
        "UPDATE charge_basis_decision SET source='pair'",
        "DELETE FROM charge_basis_decision",
        "INSERT OR REPLACE INTO charge_basis_decision SELECT * FROM charge_basis_decision",
    ] {
        let error = conn.execute_batch(statement).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("charge_basis_decision is immutable"),
            "{error}"
        );
    }
    assert_eq!(charge_basis_decision_bytes(&conn).unwrap(), before);
}
