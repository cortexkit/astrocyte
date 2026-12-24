
#[test]
fn people_migration_107_keeps_every_quota_row_and_seeds_absent_sign_ins() {
    let (_directory, store) = migration_store();
    let (through_106, _) = migration_parts(107);
    store.migrate("astrocyte", through_106).unwrap();
    let read = |conn: &Connection, sql: &str| -> rusqlite::Result<Vec<String>> {
        conn.prepare(sql)?.query_map([], |row| row.get(0))?.collect()
    };
    const PERIODS: &str = "SELECT credential||'|'||provider||'|'||identity||'|'||pool_key||'|'||reset_ms||'|'||first_fetched
        FROM quota_reset_period ORDER BY 1";
    const CURSORS: &str = "SELECT credential||'|'||provider||'|'||identity||'|'||pool_key||'|'||thinned_before
        FROM quota_retention_cursor ORDER BY 1";
    let before = store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,resets_at) VALUES
                   ('codex','workspace','primary',5,10,'2020-01-01T00:00:00Z'),
                   ('codex','workspace','primary',6,11,'2020-01-01T00:00:00Z'),
                   ('codex','workspace','primary',7,1,'2020-01-08T00:00:00Z');
                 INSERT INTO credential_window_sample(provider,credential_ref,pool_key,fetched_at_instant,used_percent,resets_at) VALUES
                   ('codex','workspace','primary',5,10,'2020-01-01T00:00:00Z');
                 INSERT INTO quota_retention_cursor VALUES(0,'codex','workspace','primary',3),(1,'codex','workspace','primary',4);
                 INSERT INTO vault_plan_history(credential_id,account_id,source,effective_from_ms,observed_at_ms) VALUES
                   ('sign-in-a','workspace','detected',1,1),('sign-in-a','workspace','detected',2,2),
                   ('sign-in-b','workspace','detected',1,1);",
            )?;
            Ok((
                read(conn, PERIODS)?,
                read(conn, CURSORS)?,
                table_rows(conn, "window_sample"),
            ))
        })
        .unwrap();
    assert_eq!((before.0.len(), before.1.len()), (3, 2));
    let migrated = store.migrate("astrocyte", MIGRATIONS).unwrap();
    assert!(migrated.applied >= 1);
    store
        .with_conn(|conn| {
            assert_eq!(read(conn, PERIODS)?, before.0);
            assert_eq!(read(conn, CURSORS)?, before.1);
            assert_eq!(table_rows(conn, "window_sample"), before.2);
            assert_eq!(
                read(conn, "SELECT credential_id||'|'||since_ms FROM vault_credential_absent ORDER BY 1")?,
                ["sign-in-a|0", "sign-in-b|0"]
            );
            // A person's reading at the account's own instants opens periods
            // for that person and leaves the account's untouched.
            conn.execute_batch(
                "INSERT INTO person_window_sample(provider,account_ref,person_id,pool_key,fetched_at_instant,used_percent,resets_at) VALUES
                   ('codex','workspace','ann','primary',4,10,'2020-01-01T00:00:00Z'),
                   ('codex','workspace','ann','primary',3,10,'2020-01-01T00:00:00Z'),
                   ('codex','workspace','bob','primary',4,10,'2020-01-01T00:00:00Z');",
            )?;
            assert_eq!(
                read(conn, "SELECT person_id||'|'||first_fetched FROM quota_reset_period
                    WHERE credential=0 AND reset_ms=1577836800000 ORDER BY 1")?,
                ["ann|3", "bob|4", "|5"]
            );
            for refused in [
                "INSERT INTO person_window_sample(provider,account_ref,person_id,pool_key,fetched_at_instant,used_percent) VALUES('codex','workspace','','primary',9,1)",
                "INSERT INTO person_window_sample(provider,account_ref,person_id,pool_key,fetched_at_instant,used_percent) VALUES('codex','','ann','primary',9,1)",
                "INSERT INTO person_window_sample(provider,account_ref,person_id,pool_key,fetched_at_instant,used_percent,model_scope) VALUES('codex','workspace','ann','primary',9,1,'some')",
                "UPDATE person_window_sample SET used_percent=1",
                "DELETE FROM person_window_sample WHERE fetched_at_instant=3",
                "DELETE FROM quota_reset_period",
                "UPDATE quota_reset_period SET person_id='carol' WHERE person_id='ann'",
                "INSERT OR REPLACE INTO quota_reset_period SELECT * FROM quota_reset_period LIMIT 1",
                "INSERT INTO quota_reset_period(credential,provider,identity,person_id,pool_key,reset_ms,first_fetched) VALUES(1,'codex','sign-in','ann','primary',1,1)",
            ] {
                assert!(conn.execute(refused, []).is_err(), "accepted: {refused}");
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[ignore = "production-size migration benchmark; creates millions of rows"]
fn schema_v107_production_size_migration_timing() {
    let (_directory, store) = migration_store();
    let (through_106, _) = migration_parts(107);
    store.migrate("astrocyte", through_106).unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "PRAGMA synchronous=OFF;
                 WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<1299999)
                 INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,resets_at,window_minutes)
                 SELECT 'codex','account-'||(i%6),'primary',i*60000000000,i%100,
                        strftime('%Y-%m-%dT%H:%M:%SZ',1700000000+(i*5/13)*700,'unixepoch'),300 FROM n;
                 WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<6000000)
                 INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,recorded_at_ms)
                 SELECT 'event-'||i,'fixture','ref-'||i,'unknown',i FROM n;",
            )?;
            let count = |table: &str| -> rusqlite::Result<i64> {
                conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| row.get(0))
            };
            eprintln!(
                "{} readings, {} periods, {} calls",
                count("window_sample")?,
                count("quota_reset_period")?,
                count("usage_event")?
            );
            Ok(())
        })
        .unwrap();
    let started = std::time::Instant::now();
    store.migrate("astrocyte", MIGRATIONS).unwrap();
    eprintln!("migration 107: {:?}", started.elapsed());
}
