
#[test]
fn budget_saved_hours_migration_110_starts_empty_and_follows_links_and_stamps() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(110);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 109);
    const EVIDENCE: [&str; 5] =
        ["usage_event", "budget_event_link", "budget_event_stamp", "summary_hour", "attribution_hour"];
    let evidence = store
        .with_conn(|conn| {
            // The hours are -1, 0, 2 and the undated calls.
            conn.execute_batch(
                "INSERT INTO usage_event(event_key,event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,charge_basis) VALUES
                   (1,'one','fixture','one',-1,1,'metered_api'),
                   (2,'two','fixture','two',1,1,'metered_api'),
                   (3,'three','fixture','three',7200000,1,'metered_api'),
                   (4,'undated','fixture','undated',NULL,1,'metered_api');
                 INSERT INTO budget_event_link(event_id,request_id,linked_at_ms) VALUES(2,'request',1);
                 INSERT INTO budget_event_stamp(event_id,agent_id) VALUES(3,'agent');
                 INSERT INTO summary_run_cell(kind,hour_number,run_key,provider,model,first_ms,last_ms,steps,priced,covered,unpriced,pending,reasons)
                   VALUES(0,0,'run','null','null',1,1,1,'{}',0,0,0,'{}');",
            )?;
            Ok(EVIDENCE.map(|table| table_rows(conn, table)))
        })
        .unwrap();

    let through_v110 = &MIGRATIONS[..=before.len()];
    let outcome = store.migrate("astrocyte", through_v110).unwrap();
    assert_eq!((outcome.applied, outcome.recorded), (1, 110));
    store
        .with_conn(|conn| {
            assert_eq!(EVIDENCE.map(|table| table_rows(conn, table)), evidence);
            for table in [
                "budget_hour_saved",
                "budget_hour_saved_for",
                "media_entry_held",
                "fleet_unreadable_record",
            ] {
                assert!(table_rows(conn, table).is_empty(), "{table}");
            }
            let old_runs: i64 = conn.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE tbl_name='summary_run_cell'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(old_runs, 0, "the unused table and its indexes are dropped");
            let hours = [(0, -1), (0, 0), (0, 2), (1, 0)];
            for (change, dropped) in [
                ("INSERT INTO budget_event_link(event_id,request_id,linked_at_ms) VALUES(1,'request',1)", (0, -1)),
                ("DELETE FROM budget_event_link WHERE event_id=2", (0, 0)),
                ("INSERT INTO budget_event_stamp(event_id,agent_id) VALUES(4,'agent')", (1, 0)),
            ] {
                for (kind, number) in hours {
                    conn.execute(
                        "INSERT OR REPLACE INTO budget_hour_saved VALUES(?1,?2,1,0,0,'{}')",
                        [kind, number],
                    )?;
                }
                conn.execute_batch(change)?;
                let left: Vec<(i64, i64)> = conn
                    .prepare("SELECT kind,hour_number FROM budget_hour_saved ORDER BY 1,2")?
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect::<rusqlite::Result<_>>()?;
                let expected: Vec<_> = hours.into_iter().filter(|hour| *hour != dropped).collect();
                assert_eq!(left, expected, "{change}");
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn migration_110_values_the_waiting_hours_again_with_what_depends_on_them() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(110);
    store.migrate("astrocyte", before).unwrap();
    store
        .with_conn(|conn| {
            // Hour 0 and the undated calls wait for a rate. Hour 1 has ordinary
            // values, but its Runs cells were built while a rate was missing.
            // Hour 2 is complete.
            conn.execute_batch(
                "INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,charge_basis) VALUES
                   ('zero','fixture','zero',1,1,'metered_api'),
                   ('one','fixture','one',3600000,1,'metered_api'),
                   ('two','fixture','two',7200000,1,'metered_api'),
                   ('undated','fixture','undated',NULL,1,'metered_api');
                 UPDATE valuation_hour SET revision=5,
                   state=CASE WHEN kind=1 OR hour_number=0 THEN 'not_yet_valued' ELSE 'built' END;
                 INSERT INTO valuation_run_hour(kind,hour_number,revision,attribution_revision,atom_revision,valued)
                   VALUES(0,0,5,0,1,0),(0,1,5,0,1,0),(0,2,5,0,1,1),(1,0,5,0,1,0);
                 UPDATE attribution_hour SET valuation_revision=5,valuation_attribution_revision=revision;
                 DELETE FROM valuation_run_dirty_hour;",
            )
        })
        .unwrap();

    store.migrate("astrocyte", &MIGRATIONS[..=before.len()]).unwrap();
    store
        .with_conn(|conn| {
            let rows = |sql: &str| -> rusqlite::Result<Vec<String>> {
                conn.prepare(sql)?.query_map([], |row| row.get(0))?.collect()
            };
            assert_eq!(
                rows("SELECT printf('%d:%d:%s:%d',kind,hour_number,state,revision) FROM valuation_hour ORDER BY kind,hour_number")?,
                ["0:0:dirty:6", "0:1:built:5", "0:2:built:5", "1:0:not_yet_valued:5"]
            );
            assert_eq!(
                rows("SELECT printf('%d:%d',kind,hour_number) FROM attribution_hour WHERE valuation_revision IS NULL")?,
                ["0:0"],
                "the attributed values of the hour wait too"
            );
            assert_eq!(
                rows("SELECT printf('%d:%d',kind,hour_number) FROM valuation_run_dirty_hour ORDER BY 1")?,
                ["0:0", "0:1"],
                "the Runs cells of the hour wait too"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn migration_110_drops_the_unread_copy_of_a_runs_calls_and_keeps_its_revision() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(110);
    store.migrate("astrocyte", before).unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO usage_event(event_id,producer,producer_ref,run_ref,occurred_at_ms,recorded_at_ms,charge_basis) VALUES
                   ('call','broca','call','run',1,1,'metered_api');
                 INSERT INTO execution_local_id(local_id,kind,name) VALUES(900,'broca','run');
                 INSERT INTO runs_extra(id) VALUES(1),(2);
                 INSERT INTO runs_extra_money(extra,currency,hi,lo) VALUES(1,'EUR',0,5),(2,'EUR',0,5);
                 INSERT INTO summary_atom_cell(kind,hour_number,atom_id,provider,model,calls,unpriced,pending,covered,other_money,extra)
                   VALUES(0,0,900,0,0,1,0,0,0,1,1);
                 INSERT INTO valuation_run_cell(kind,hour_number,owner_id,provider,model,attribution,calls,unpriced,pending,covered,other_money,extra,
                     valued,list_hi,list_lo,base_tokens,unvalued_measurements,unvalued_tokens,no_rate,refused,non_usd,missing_model,valuation_error,
                     pending_hours,has_extra_weight)
                   VALUES(0,0,900,0,0,0,1,0,0,0,1,2,1,0,0,0,0,0,0,0,0,0,0,0,0);
                 DELETE FROM valuation_run_dirty_hour;",
            )
        })
        .unwrap();

    store.migrate("astrocyte", &MIGRATIONS[..=before.len()]).unwrap();
    store
        .with_conn(|conn| {
            let rows = |sql: &str| -> rusqlite::Result<Vec<String>> {
                conn.prepare(sql)?.query_map([], |row| row.get(0))?.collect()
            };
            assert_eq!(
                rows("SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB 'summary_atom*'")?,
                ["summary_atom_hour"]
            );
            assert_eq!(
                rows("SELECT name FROM pragma_table_info('summary_atom_hour') ORDER BY cid")?,
                ["kind", "hour_number", "revision"]
            );
            // Only the details of the dropped copy go.
            for sql in ["SELECT CAST(id AS TEXT) FROM runs_extra", "SELECT CAST(extra AS TEXT) FROM runs_extra_money"] {
                assert_eq!(rows(sql)?, ["2"], "{sql}");
            }

            const REVISION: &str = "SELECT CAST(revision AS TEXT) FROM summary_atom_hour";
            const QUEUE: &str = "SELECT printf('%d:%d',kind,hour_number) FROM valuation_run_dirty_hour";
            assert_eq!(rows(REVISION)?, ["1"]);
            assert!(rows(QUEUE)?.is_empty());
            conn.execute_batch(
                "INSERT INTO usage_event(event_id,producer,producer_ref,run_ref,occurred_at_ms,recorded_at_ms,charge_basis) VALUES
                   ('later','broca','later','run',2,2,'metered_api');",
            )?;
            assert_eq!(rows(REVISION)?, ["2"], "a new call moves the revision");
            assert_eq!(rows(QUEUE)?, ["0:0"], "and queues the hour's Runs cells");
            Ok(())
        })
        .unwrap();
}

/// Who paid for a call inside a Claude Code response is known only after the
/// response's payer was linked to its turn.
#[test]
fn migration_110_accepts_an_identity_after_the_link_until_its_event_is_recorded() {
    let conn = crate::test_support::conn();
    conn.execute_batch(
        "INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,provider,model,auth_selection)
           VALUES('attempt',1,'fixture','claude-code','native','main',10,'provider','model','selected');
         BEGIN;
         INSERT INTO thalamus_payer_call_identity VALUES('attempt','response');
         INSERT INTO thalamus_payer_run_link VALUES('attempt','turn',NULL);
         COMMIT;
         INSERT INTO usage_event(event_id,producer,producer_ref,runner,occurred_at_ms,recorded_at_ms,charge_basis)
           VALUES('late','claude-code','late','thalamus',1,1,'unknown');
         DELETE FROM execution_dirty_atom;
         DELETE FROM valuation_run_dirty_hour;",
    )
    .unwrap();
    let count = |sql: &str| conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap();
    const TURNS: &str = "SELECT count(*) FROM execution_call_atom WHERE atom='thalamus:turn'";
    const QUEUED: &str = "SELECT (SELECT count(*) FROM execution_dirty_atom WHERE runner='thalamus' AND atom='turn')
        +10*(SELECT count(*) FROM valuation_run_dirty_hour WHERE kind=0 AND hour_number=2)";

    // Its run would change with nothing queued to show it.
    let refused = conn
        .execute("INSERT INTO thalamus_payer_call_identity VALUES('attempt','late')", [])
        .unwrap_err();
    assert!(refused.to_string().contains("append-only"), "{refused}");
    assert_eq!((count(TURNS), count(QUEUED)), (0, 0));

    conn.execute("INSERT INTO thalamus_payer_call_identity VALUES('attempt','part')", [])
        .unwrap();
    assert_eq!((count(TURNS), count(QUEUED)), (0, 0));
    conn.execute(
        "INSERT INTO usage_event(event_id,producer,producer_ref,runner,occurred_at_ms,recorded_at_ms,charge_basis)
         VALUES('part','claude-code','part','thalamus',7200000,1,'unknown')",
        [],
    )
    .unwrap();
    assert_eq!((count(TURNS), count(QUEUED)), (1, 11));
}

#[test]
fn migration_110_leaves_multiplier_observations_without_outside_hours() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(110);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 109);
    let old = store
        .with_conn(|conn| {
            for day in ["2026-12-26", "2026-12-30"] {
                insert_multiplier_row(conn, "codex", day, Some(None))?;
            }
            Ok(table_rows(conn, "multiplier_observation"))
        })
        .unwrap();
    assert_eq!(old.len(), 2);

    store.migrate("astrocyte", &MIGRATIONS[..=before.len()]).unwrap();
    store
        .with_conn(|conn| {
            let mut expected = old.clone();
            for row in &mut expected {
                row.push(rusqlite::types::Value::Null);
            }
            assert_eq!(table_rows(conn, "multiplier_observation"), expected);
            let null: bool = conn.query_row(
                "SELECT max(outside_hours) IS NULL FROM multiplier_observation",
                [],
                |row| row.get(0),
            )?;
            assert!(null, "nobody looked for outside calls in these rows");
            Ok(())
        })
        .unwrap();
}

/// The stored answer "no price" for a sign-in's name is as new as the catalog, so
/// nobody would ask again until a price changes.
#[test]
fn migration_110_asks_again_for_the_prices_of_sign_in_names() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(110);
    store.migrate("astrocyte", before).unwrap();
    store
        .with_conn(|conn| {
            for (name, vendor) in crate::sign_in_names::SIGN_INS {
                for provider in [name, vendor] {
                    conn.execute(
                        "INSERT OR IGNORE INTO rate_model(provider,model,catalog_version)
                         VALUES(?1,'m',7)",
                        [provider],
                    )?;
                }
            }
            Ok(())
        })
        .unwrap();
    store.migrate("astrocyte", &MIGRATIONS[..=before.len()]).unwrap();
    store
        .with_conn(|conn| {
            let waiting: std::collections::BTreeSet<String> = conn
                .prepare("SELECT provider FROM rate_model WHERE catalog_version IS NULL")?
                .query_map([], |row| row.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let names = crate::sign_in_names::SIGN_INS.map(|(name, _)| name.to_owned());
            assert_eq!(waiting, names.into());
            Ok(())
        })
        .unwrap();
}

#[test]
fn migration_110_leaves_step_details_as_they_were() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(110);
    store.migrate("astrocyte", before).unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO usage_event(event_key,event_id,producer,producer_ref,recorded_at_ms,charge_basis)
                   VALUES(1,'one','pi','one',1,'unknown'),(2,'two','claude-code','two',1,'unknown'),
                         (3,'three','claude-code','three',1,'unknown');
                 INSERT INTO step_detail(event_key,finish,context_limit) VALUES(1,'stop',200000);",
            )
        })
        .unwrap();
    store.migrate("astrocyte", &MIGRATIONS[..=before.len()]).unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO step_detail(event_key,finish,message_entries) VALUES(2,'end_turn',2)",
                [],
            )?;
            let single = conn.execute(
                "INSERT INTO step_detail(event_key,finish,message_entries) VALUES(3,'end_turn',1)",
                [],
            );
            assert!(single.is_err(), "one turn is not worth a row");
            let rows: Vec<(i64, String, Option<i64>, Option<i64>)> = conn
                .prepare("SELECT event_key,finish,context_limit,message_entries FROM step_detail ORDER BY 1")?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))?
                .collect::<rusqlite::Result<_>>()?;
            assert_eq!(
                rows,
                [
                    (1, "stop".to_owned(), Some(200_000), None),
                    (2, "end_turn".to_owned(), None, Some(2))
                ]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn migration_110_keeps_earlier_holds_with_nothing_lapsed() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(110);
    store.migrate("astrocyte", before).unwrap();
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO budget_hold(request_id,hold_id,placed_at_ms,last_granted_at_ms)
                   VALUES('run','hold',1,1);
                 INSERT INTO budget_increment(request_id,hold_request_id,estimated_nanos,granted_at_ms)
                   VALUES('run','run',7,1);",
            )
        })
        .unwrap();
    store.migrate("astrocyte", &MIGRATIONS[..=before.len()]).unwrap();
    store
        .with_conn(|conn| {
            let lapsed: i64 =
                conn.query_row("SELECT lapsed_nanos FROM budget_hold", [], |row| row.get(0))?;
            assert_eq!(lapsed, 0);
            Ok(())
        })
        .unwrap();
    // The current hold reader requires the later placement identity columns.
    store.migrate("astrocyte", MIGRATIONS).unwrap();
    store
        .with_conn(|conn| {
            let holds = crate::budget_holds::store::load_holds(conn)?;
            let reserved = holds.by_request("run").unwrap().reservation(Default::default());
            assert_eq!(reserved, Ok(7));
            Ok(())
        })
        .unwrap();
}
#[test]
fn migration_110_media_caller_keeps_rows_and_only_dirties_named_device_hours() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(110);
    store.migrate("astrocyte", before).unwrap();
    const DEVICE: &str =
        r#"{"class":"phone", "name":"Test phone", "pairing_id":"p", "fingerprint":"f"}"#;
    let revisions = |conn: &rusqlite::Connection| -> rusqlite::Result<Vec<i64>> {
        conn.prepare("SELECT revision FROM attribution_hour ORDER BY kind,hour_number")?
            .query_map([], |r| r.get(0))?
            .collect()
    };
    let (ledger, old_revisions) = store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO usage_event(event_key,event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms)
                 VALUES (1,'one','colliculus','one','unknown',-1,1),
                        (2,'two','colliculus','two','unknown',-2,1),
                        (3,'three','colliculus','three','unknown',1,1),
                        (4,'four','fixture','four','unknown',7200000,1),
                        (5,'five','colliculus','five','unknown',NULL,1);
                 INSERT INTO media_caller(event_key,agent_id) VALUES(3,'owner');",
            )?;
            conn.execute("INSERT INTO media_caller(event_key,device) VALUES(1,?1),(2,?1),(5,?1)", [DEVICE])?;
            Ok((table_rows(conn, "usage_event"), revisions(conn)?))
        })
        .unwrap();
    store
        .migrate("astrocyte", &MIGRATIONS[..=before.len()])
        .unwrap();
    store
        .with_conn(|conn| {
            assert_eq!(table_rows(conn, "usage_event"), ledger);
            assert_eq!(
                revisions(conn)?,
                [
                    old_revisions[0] + 1,
                    old_revisions[1],
                    old_revisions[2],
                    old_revisions[3] + 1
                ]
            );
            let old = conn
                .prepare(
                    "SELECT event_key,agent_id,device,purpose FROM media_caller ORDER BY event_key",
                )?
                .query_map([], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, Option<String>>(2)?,
                        r.get::<_, Option<String>>(3)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(
                old,
                [
                    (1, None, Some(DEVICE.into()), None),
                    (2, None, Some(DEVICE.into()), None),
                    (3, Some("owner".into()), None, None),
                    (5, None, Some(DEVICE.into()), None)
                ]
            );
            assert_eq!(
                conn.query_row(
                    "SELECT event_key FROM media_replay_watermark WHERE id=1",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                5
            );
            for bad in ["event_key) VALUES(4)", "event_key,device) VALUES(4,'[]')"] {
                assert!(
                    conn.execute(&format!("INSERT INTO media_caller({bad}"), [])
                        .is_err(),
                    "{bad}"
                );
            }
            conn.execute(
                "INSERT INTO media_caller(event_key,purpose) VALUES(4,'future')",
                [],
            )?;
            assert_eq!(
                revisions(conn)?,
                [
                    old_revisions[0] + 1,
                    old_revisions[1],
                    old_revisions[2] + 1,
                    old_revisions[3] + 1
                ]
            );
            conn.execute_batch("PRAGMA recursive_triggers=OFF;")?;
            for sql in [
                "INSERT OR REPLACE INTO media_caller(event_key,purpose) VALUES(4,'changed')",
                "UPDATE media_caller SET purpose='changed'",
                "DELETE FROM media_caller",
            ] {
                refuse_without_effect(conn, "media_caller", sql, "media_caller is append-only");
            }
            Ok(())
        })
        .unwrap();
}
