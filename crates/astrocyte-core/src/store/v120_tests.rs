#[test]
fn runs_credit_migration_117_adds_only_an_empty_sparse_table() {
    let (_directory, store) = migration_store();
    let (before, migration) = migration_parts(120);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 119);
    let schema = |conn: &Connection| -> Vec<(String, String, i64, String)> {
        conn.prepare("SELECT type,name,rootpage,coalesce(sql,'') FROM sqlite_schema ORDER BY name")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let (previous_schema, previous_rows) = store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO runs_extra(id) VALUES (9);
                 INSERT INTO runs_extra_money VALUES (9,'EUR',0,230);",
            )?;
            let mut rows = all_rows(conn);
            rows.retain(|(table, _)| table != "cortexkit_schema_version");
            Ok((schema(conn), rows))
        })
        .unwrap();
    let outcome = store
        .migrate("astrocyte", &MIGRATIONS[..=before.len()])
        .unwrap();
    assert_eq!((outcome.applied, outcome.recorded), (1, migration.version));
    let older_binary = store.migrate("astrocyte", before).unwrap();
    assert!(older_binary.store_ahead());
    assert_eq!(
        (older_binary.applied, older_binary.recorded),
        (0, migration.version)
    );
    store
        .with_conn(|conn| {
            let mut after = schema(conn);
            let added = after.remove(
                after
                    .iter()
                    .position(|row| row.1 == "runs_extra_credit")
                    .unwrap(),
            );
            assert_eq!(added.0, "table");
            assert!(added.3.contains("STRICT, WITHOUT ROWID"));
            assert_eq!(after, previous_schema);
            let mut rows = all_rows(conn);
            let credit = rows.remove(
                rows.iter()
                    .position(|(table, _)| table == "runs_extra_credit")
                    .unwrap(),
            );
            assert!(credit.1.is_empty());
            rows.retain(|(table, _)| table != "cortexkit_schema_version");
            assert_eq!(rows, previous_rows);
            Ok(())
        })
        .unwrap();
}

#[test]
fn runs_credit_migration_117_checks_counts_and_cascades_detail_deletion() {
    let conn = crate::test_support::conn();
    conn.execute("INSERT INTO runs_extra(id) VALUES (9)", [])
        .unwrap();
    for sql in [
        "INSERT INTO runs_extra_credit VALUES (8,1,1,1,0,0,0,0)",
        "INSERT INTO runs_extra_credit VALUES (9,0,0,0,0,0,0,0)",
        "INSERT INTO runs_extra_credit VALUES (9,1,2,1,0,0,0,0)",
        "INSERT INTO runs_extra_credit VALUES (9,1,1,-1,0,0,0,0)",
        "INSERT INTO runs_extra_credit VALUES (9,1,1,1,'bad',0,0,0)",
    ] {
        assert!(conn.execute(sql, []).is_err(), "{sql}");
    }
    let insert = "INSERT INTO runs_extra_credit VALUES (9,2,1,1,2,-1,1,-5)";
    conn.execute(insert, []).unwrap();
    assert!(
        conn.execute(insert, []).is_err(),
        "one row per detail group"
    );
    conn.execute("DELETE FROM runs_extra WHERE id=9", [])
        .unwrap();
    assert!(table_rows(&conn, "runs_extra_credit").is_empty());
}
