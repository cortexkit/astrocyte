use super::*;

#[test]
fn store_compatibility_startup_writes_after_a_harmless_step() {
    use astrocyte_core::store::STORE_CHAIN;
    use cortexkit_store::{HarmlessStep, MarkedChain, Migration};

    let root = tempfile::tempdir().unwrap();
    let path = cortexkit_store::sqlite_store_path(root.path().to_str().unwrap(), DEFAULT_MODULE_ID);
    drop(open_state_at_store(&path).unwrap());

    let next = MIGRATIONS.last().unwrap().version + 1;
    let mut migrations = MIGRATIONS.to_vec();
    migrations.push(Migration {
        version: next,
        statements: "CREATE TABLE future_notes (note TEXT NOT NULL); INSERT INTO future_notes VALUES ('kept');",
    });
    let harmless = [HarmlessStep {
        version: next,
        because: "the old program ignores this table and usage events need no note",
    }];
    let newer = MarkedChain::new(&migrations, &harmless);
    let descriptor = storage_descriptor_at_store(&path);
    let store = open_sqlite(&descriptor).unwrap();
    let upgraded = store.migrate_marked(DEFAULT_MODULE_ID, newer).unwrap();
    assert_eq!(upgraded.migrated.applied, 1);
    assert_eq!(upgraded.migrated.recorded, next);
    assert_eq!(upgraded.needed, Some(STORE_CHAIN.needed()));
    drop(store);

    let current =
        open_state_at_store(&path).expect("the current startup accepts the harmless step");
    let event = astrocyte_module::ops::dispatch(
        &current,
        "spend.event.ingest",
        json!({
            "producer": "opencode", "producer_lineage": "lineage", "producer_ref": "after-upgrade",
            "provider": "anthropic", "model": "model", "occurred_at_ms": 1,
            "measurements": [{"role": "input", "unit": "token", "kind": "billed",
                "source": "usage", "quantity_units": 100, "quantity_exponent": 0}]
        }),
    )
    .unwrap();
    drop(current);

    let store = open_sqlite(&descriptor).unwrap();
    let before_migrate = store
        .with_conn(|conn| Ok(newer.check(conn, DEFAULT_MODULE_ID)))
        .unwrap()
        .unwrap();
    assert_eq!(before_migrate.migrated.recorded, next);
    assert_eq!(before_migrate.needed, upgraded.needed);
    let reopened = store.migrate_marked(DEFAULT_MODULE_ID, newer).unwrap();
    assert!(reopened.can_serve());
    assert_eq!(reopened.migrated.applied, 0);
    let rows = store
        .with_conn(|conn| {
            let producer_ref: String = conn.query_row(
                "SELECT producer_ref FROM usage_event WHERE event_id = ?1",
                [event["event_id"].as_str().unwrap()],
                |row| row.get(0),
            )?;
            let note: String =
                conn.query_row("SELECT note FROM future_notes", [], |row| row.get(0))?;
            Ok((producer_ref, note))
        })
        .unwrap();
    assert_eq!(rows, ("after-upgrade".to_owned(), "kept".to_owned()));
}

#[test]
fn store_compatibility_startup_refuses_mandatory_or_unmarked_next_step_by_name() {
    use cortexkit_store::{MarkedChain, Migration};

    let expected_highest = MIGRATIONS.last().unwrap().version;
    let ahead_version = expected_highest + 1;
    let next = [Migration {
        version: ahead_version,
        statements: "SELECT 1;",
    }];
    for marked in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let path =
            cortexkit_store::sqlite_store_path(root.path().to_str().unwrap(), DEFAULT_MODULE_ID);
        drop(open_state_at_store(&path).expect("a store at the chain head opens"));
        let store = open_sqlite(&storage_descriptor_at_store(&path)).unwrap();
        if marked {
            let upgraded = store
                .migrate_marked(DEFAULT_MODULE_ID, MarkedChain::new(&next, &[]))
                .unwrap();
            assert_eq!(upgraded.needed, Some(ahead_version));
        } else {
            store
                .with_conn(|conn| conn.execute_batch("DROP TABLE cortexkit_schema_needed"))
                .unwrap();
            store.migrate(DEFAULT_MODULE_ID, &next).unwrap();
        }
        drop(store);

        let error = match open_state_at_store(&path) {
            Ok(_) => panic!("a mandatory or unmarked newer step must stop startup"),
            Err(ModuleError::Message(message)) => message,
        };
        assert!(
            error.contains(&format!("version {ahead_version}")),
            "{error}"
        );
        assert!(
            error.contains(&format!("highest migration {expected_highest}")),
            "{error}"
        );
    }
}
