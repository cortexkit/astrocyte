type AttributionHourRow = (
    i64,
    i64,
    i64,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    Option<i64>,
);

/// Builds a clean summary hour directly from `usage_event` so a migration test
/// can choose exactly which hours are clean, dirty or unbuilt.
fn v114_clean_summary(conn: &Connection, kind: i64, hour_number: i64) -> rusqlite::Result<()> {
    let (filter, params_vec): (String, Vec<rusqlite::types::Value>) = if kind == 1 {
        ("occurred_at_ms IS NULL".to_owned(), Vec::new())
    } else {
        (
            "occurred_at_ms>=?1 AND occurred_at_ms<?2".to_owned(),
            vec![
                rusqlite::types::Value::Integer(hour_number * 3_600_000),
                rusqlite::types::Value::Integer((hour_number + 1) * 3_600_000),
            ],
        )
    };
    let mut keys = conn
        .prepare(&format!(
            "SELECT DISTINCT producer,runner FROM usage_event WHERE {filter}"
        ))?
        .query_map(rusqlite::params_from_iter(params_vec.clone()), |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (producer, runner) in &mut keys {
        conn.execute(
            "INSERT OR IGNORE INTO summary_value(value) VALUES('metered_api')",
            [],
        )?;
        conn.execute(
            "INSERT OR IGNORE INTO summary_value(value) VALUES(?1)",
            [producer.as_str()],
        )?;
        if let Some(runner) = runner.as_deref() {
            conn.execute(
                "INSERT OR IGNORE INTO summary_value(value) VALUES(?1)",
                [runner],
            )?;
        }
        let producer_id: i64 = conn.query_row(
            "SELECT value_id FROM summary_value WHERE value=?1",
            [producer.as_str()],
            |row| row.get(0),
        )?;
        let runner_id: i64 = match runner.as_deref() {
            Some(name) => conn.query_row(
                "SELECT value_id FROM summary_value WHERE value=?1",
                [name],
                |row| row.get(0),
            )?,
            None => 0,
        };
        conn.execute(
            "INSERT INTO summary_cell(kind,hour_number,producer,provider,model,account,
                auth_selection,charge_basis,work_class,project,currency,payload,
                paying_credential,runner,harness)
             VALUES(?1,?2,?3,0,0,0,0,
                (SELECT value_id FROM summary_value WHERE value='metered_api'),
                0,0,0,'{}',0,?4,0)",
            rusqlite::params![kind, hour_number, producer_id, runner_id],
        )?;
    }
    let events: i64 = conn.query_row(
        &format!("SELECT count(*) FROM usage_event WHERE {filter}"),
        rusqlite::params_from_iter(params_vec),
        |row| row.get(0),
    )?;
    conn.execute(
        "UPDATE summary_hour SET built_revision=revision,format_version=6,events_total=?3
         WHERE kind=?1 AND hour_number=?2",
        rusqlite::params![kind, hour_number, events],
    )?;
    conn.execute(
        "DELETE FROM summary_dirty_hour WHERE kind=?1 AND hour_number=?2",
        rusqlite::params![kind, hour_number],
    )?;
    conn.execute(
        "INSERT OR IGNORE INTO summary_atom_hour(kind,hour_number,revision)
         VALUES(?1,?2,4)",
        rusqlite::params![kind, hour_number],
    )?;
    conn.execute(
        "UPDATE attribution_hour SET summary_revision=(SELECT revision FROM summary_hour WHERE kind=?1 AND hour_number=?2),
            summary_attribution_revision=revision,valuation_revision=(SELECT revision FROM valuation_hour WHERE kind=?1 AND hour_number=?2),
            valuation_attribution_revision=revision
         WHERE kind=?1 AND hour_number=?2",
        rusqlite::params![kind, hour_number],
    )?;
    Ok(())
}

fn v114_seed_store(undated_outside: bool) -> (TempStoreDirectory, SqliteStore) {
    let (directory, store) = migration_store();
    let (before, _) = migration_parts(114);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 113);
    store
        .with_conn(|conn| {
            let hour_ms = 3_600_000_i64;
            let calls: &[(i64, &str, Option<&str>)] = &[
                // Hour 10: clean, both standalone and hosted Pi calls.
                (10 * hour_ms + 1, "pi", None),
                (10 * hour_ms + 2, "pi", Some("thalamus")),
                (10 * hour_ms + 3, "broca", None),
                (10 * hour_ms + 4, "magic-context", None),
                // Hour 11: clean, CortexKit only (runner labels, broca, service pushes, Thalamus).
                (11 * hour_ms + 1, "pi", Some("thalamus")),
                (11 * hour_ms + 2, "broca", None),
                (11 * hour_ms + 3, "magic-context", None),
                (11 * hour_ms + 4, "agent-tools", None),
                (11 * hour_ms + 5, "service-connections", None),
                (11 * hour_ms + 6, "thalamus-harness", Some("thalamus")),
                (11 * hour_ms + 7, "claude-code", Some("thalamus")),
                (11 * hour_ms + 8, "colliculus", Some("colliculus")),
                // Hour 12: dirty CortexKit only.
                (12 * hour_ms + 1, "opencode", Some("thalamus")),
                // Hour 13: stale format, CortexKit only.
                (13 * hour_ms + 1, "codex", Some("thalamus")),
                // Hour 14: built_revision behind revision, CortexKit only.
                (14 * hour_ms + 1, "gemini", Some("thalamus")),
            ];
            for (at, producer, runner) in calls {
                conn.execute(
                    "INSERT INTO usage_event(event_id,producer,producer_ref,runner,charge_basis,occurred_at_ms,recorded_at_ms)
                     VALUES(?1,?2,?1,?3,'metered_api',?4,?4)",
                    rusqlite::params![format!("call-{at}"), producer, runner, at],
                )?;
            }
            conn.execute(
                "INSERT INTO usage_event(event_id,producer,producer_ref,runner,charge_basis,occurred_at_ms,recorded_at_ms)
                 VALUES('undated-inside','pi','undated-inside','thalamus','metered_api',NULL,1)",
                [],
            )?;
            if undated_outside {
                conn.execute(
                    "INSERT INTO usage_event(event_id,producer,producer_ref,runner,charge_basis,occurred_at_ms,recorded_at_ms)
                     VALUES('undated-outside','codex','undated-outside',NULL,'metered_api',NULL,1)",
                    [],
                )?;
            }
            for hour in [10, 11, 12, 13, 14] {
                v114_clean_summary(conn, 0, hour)?;
            }
            v114_clean_summary(conn, 1, 0)?;
            conn.execute("INSERT INTO summary_dirty_hour VALUES(0,12)", [])?;
            conn.execute(
                "UPDATE summary_hour SET format_version=5 WHERE kind=0 AND hour_number=13",
                [],
            )?;
            conn.execute(
                "UPDATE summary_hour SET built_revision=built_revision-1 WHERE kind=0 AND hour_number=14",
                [],
            )?;
            // Hour 10 has both standalone and hosted Pi calls. The standalone
            // call's measurement must survive the change to attribution.
            conn.execute(
                "INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                 SELECT event_key,'input','token','billed','fixture',7,0 FROM usage_event WHERE event_id='call-36000001'",
                [],
            )?;
            // Start from known Runs queue and watermark state after seeding.
            conn.execute("DELETE FROM valuation_run_dirty_hour", [])?;
            conn.execute("DELETE FROM valuation_run_day_dirty", [])?;
            conn.execute("UPDATE runs_figure_state SET watermark=1000 WHERE id=1", [])?;
            Ok(())
        })
        .unwrap();
    (directory, store)
}

#[test]
fn migration_114_advances_only_qualifying_attribution_revisions_and_queues_runs() {
    for undated_outside in [true, false] {
        let (_directory, store) = v114_seed_store(undated_outside);
        let (attribution, tables) = store
            .with_conn(|conn| {
                let attribution: Vec<AttributionHourRow> = conn
                    .prepare("SELECT kind,hour_number,revision,summary_revision,summary_attribution_revision,valuation_revision,valuation_attribution_revision FROM attribution_hour ORDER BY kind,hour_number")?
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let tables: Vec<_> = [
                    "summary_hour",
                    "valuation_hour",
                    "summary_atom_hour",
                    "summary_cell",
                    "usage_event",
                    "measurement",
                    "priced_charge",
                    "adjustment",
                    "attribution_cell",
                    "attribution_valuation_cell",
                    "valuation_run_day_dirty",
                ]
                .into_iter()
                .map(|table| (table, table_rows(conn, table)))
                .collect();
                Ok((attribution, tables))
            })
            .unwrap();
        let (bumped_hours, attribution_before, tables_before) = {
            let mut expected: Vec<(i64, i64)> = attribution
                .iter()
                .map(|row| (row.0, row.1))
                .filter(|(kind, hour)| match (*kind, *hour) {
                    (0, 10 | 12 | 13 | 14) => true,
                    (1, 0) => undated_outside,
                    _ => false,
                })
                .collect();
            expected.sort_unstable();
            (expected, attribution, tables)
        };

        // Stop at the migration under test, even when later ones also
        // invalidate hours or add columns to the tables compared below.
        let through_split = &MIGRATIONS[..=migration_parts(114).0.len()];
        let outcome = store.migrate("astrocyte", through_split).unwrap();
        assert_eq!((outcome.applied, outcome.recorded), (1, 114));

        store
            .with_conn(|conn| {
                let attribution_after: Vec<AttributionHourRow> = conn
                    .prepare("SELECT kind,hour_number,revision,summary_revision,summary_attribution_revision,valuation_revision,valuation_attribution_revision FROM attribution_hour ORDER BY kind,hour_number")?
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert_eq!(attribution_after.len(), attribution_before.len());
                for (before, after) in attribution_before.iter().zip(&attribution_after) {
                    assert_eq!((before.0, before.1), (after.0, after.1));
                    let bumped = bumped_hours.contains(&(before.0, before.1));
                    assert_eq!(
                        after.2,
                        before.2 + i64::from(bumped),
                        "attribution revision for hour {:?}",
                        (before.0, before.1)
                    );
                    assert_eq!(
                        (before.3, before.4, before.5, before.6),
                        (after.3, after.4, after.5, after.6),
                        "stored attribution revision pointers for hour {:?} must not move",
                        (before.0, before.1)
                    );
                }
                for (table, rows) in &tables_before {
                    assert_eq!(
                        &table_rows(conn, table),
                        rows,
                        "{table} rows changed under migration 114"
                    );
                }
                let runs_queued: Vec<(i64, i64)> = {
                    let mut queued: Vec<(i64, i64)> = conn
                        .prepare("SELECT kind,hour_number FROM valuation_run_dirty_hour")?
                        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    queued.sort_unstable();
                    queued
                };
                assert_eq!(runs_queued, bumped_hours, "only bumped hours queue Runs");
                let watermark: i64 = conn.query_row(
                    "SELECT watermark FROM runs_figure_state WHERE id=1",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(
                    watermark,
                    1000 + i64::try_from(bumped_hours.len()).unwrap(),
                    "watermark advances once per bumped attribution hour"
                );
                let fk_violations: i64 = conn.query_row(
                    "SELECT count(*) FROM pragma_foreign_key_check",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(fk_violations, 0);
                Ok(())
            })
            .unwrap();

        // Recorded migration state prevents a second run from bumping again.
        let again = store.migrate("astrocyte", through_split).unwrap();
        assert_eq!((again.applied, again.recorded), (0, 114));
    }
}

#[test]
fn migration_114_sql_names_the_shared_unmanaged_producer_list() {
    let (_, migration) = migration_parts(114);
    assert_eq!(migration.version, 114);
    assert!(migration
        .statements
        .contains(crate::usage_origin::UNMANAGED_PRODUCERS_SQL));
    assert!(!migration.statements.contains("UPDATE usage_event"));
    assert!(!migration.statements.contains("UPDATE summary_hour"));
    assert!(!migration.statements.contains("UPDATE valuation_hour"));
}
