mod session_refs {
    use super::*;
    use crate::attribution::{commit_page, Page, Publisher};
    use serde_json::json;

    fn v58_store() -> (TempStoreDirectory, SqliteStore) {
        let (directory, store) = migration_store();
        let before = MIGRATIONS.partition_point(|m| m.version < 59);
        store.migrate("astrocyte", &MIGRATIONS[..before]).unwrap();
        (directory, store)
    }

    fn fact(id: &str, subject: serde_json::Value) -> serde_json::Value {
        json!({"fact_id":id,"subject":subject,"alfonso":"owner","parent":null,"workload":"mason","task":null,"project_id":null,"effective_from_ms":0,"recorded_at_ms":1,"supersedes":null})
    }

    /// Facts stored before the table existed get exactly the rows ingest writes
    /// for the same facts today, and the migration changes nothing else.
    #[test]
    fn session_ref_backfill_matches_ingest_and_changes_no_other_row() {
        let ingested = Connection::open_in_memory().unwrap();
        initialize_connection(&ingested).unwrap();
        for migration in MIGRATIONS {
            ingested.execute_batch(migration.statements).unwrap();
        }
        let page = Page {
            facts: vec![
                fact(
                    "a",
                    json!({"kind":"session","runner":"thalamus","harness":"opencode","session":"one"}),
                ),
                fact(
                    "b",
                    json!({"kind":"session","runner":"thalamus-harness","harness":"opencode2","session":"one"}),
                ),
                fact(
                    "c",
                    json!({"kind":"session","runner":"pi","harness":"pi","session":"two"}),
                ),
                fact("d", json!({"kind":"run","harness":"broca","run_id":"run"})),
                fact("e", json!({"kind":"flow","flow_id":"flow"})),
            ],
            next: None,
            through: json!(1),
        };
        let tx = ingested.unchecked_transaction().unwrap();
        commit_page(&tx, Publisher::Prefrontal, None, &page, 10).unwrap();
        tx.commit().unwrap();
        let expected = table_rows(&ingested, "attribution_session_ref");
        assert_eq!(expected.len(), 3, "one row per session fact");

        let (_directory, store) = v58_store();
        let facts = table_rows(&ingested, "attribution_fact");
        let before = store
            .with_conn(|conn| {
                for row in &facts {
                    conn.execute(
                        "INSERT INTO attribution_fact VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22)",
                        rusqlite::params_from_iter(row.iter()),
                    )?;
                }
                Ok(all_rows(conn))
            })
            .unwrap();
        let (previous, migration) = migration_parts(59);
        let through_59 = &MIGRATIONS[..=previous.len()];
        store
            .with_conn(|conn| {
                migrate_session_refs(conn, migration, crate::attribution::backfill_session_refs)
                    .unwrap();
                assert_eq!(table_rows(conn, "attribution_session_ref"), expected);
                let others: Vec<_> = all_rows(conn)
                    .into_iter()
                    .filter(|(table, _)| {
                        !matches!(
                            table.as_str(),
                            "attribution_session_ref" | "cortexkit_schema_version"
                        )
                    })
                    .collect();
                let before: Vec<_> = before
                    .iter()
                    .filter(|(table, _)| table != "cortexkit_schema_version")
                    .cloned()
                    .collect();
                assert_eq!(others, before);
                Ok(())
            })
            .unwrap();
        let recorded = store.migrate("astrocyte", through_59).unwrap();
        assert_eq!((recorded.applied, recorded.recorded), (0, 59));
    }

    #[test]
    fn session_refs_are_append_only_even_with_replace_and_default_trigger_settings() {
        let conn = Connection::open_in_memory().unwrap();
        initialize_connection(&conn).unwrap();
        for migration in MIGRATIONS {
            conn.execute_batch(migration.statements).unwrap();
        }
        conn.pragma_update(None, "recursive_triggers", false)
            .unwrap();
        conn.execute_batch("INSERT INTO attribution_session_ref VALUES('thalamus','ref','fact');")
            .unwrap();
        let table = "attribution_session_ref";
        let before = table_rows(&conn, table);
        for (sql, trigger) in [
            (format!("UPDATE {table} SET fact_id='other'"), "no_update"),
            (format!("DELETE FROM {table}"), "no_delete"),
            (
                format!("INSERT OR REPLACE INTO {table} SELECT * FROM {table}"),
                "insert_once",
            ),
            (
                format!("REPLACE INTO {table} SELECT * FROM {table}"),
                "insert_once",
            ),
        ] {
            let error = conn.execute_batch(&sql).unwrap_err().to_string();
            assert!(error.contains(&format!("{table}_{trigger}")), "{error}");
            assert_eq!(table_rows(&conn, table), before);
        }
    }
}
