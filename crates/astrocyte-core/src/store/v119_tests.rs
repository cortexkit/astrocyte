fn v119_seed_payer_row(conn: &Connection, attempt_id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO thalamus_payer_record(
             attempt_id,seq,incarnation,harness,session,request_kind,step_ref,recorded_at_ms,
             provider,model,charge_basis,auth_selection,account_ref,outcome,usage_json)
         VALUES (?1,1,'first','claude-code','session-119','main',?1,1000,
                 'anthropic','claude-test','subscription_included','oauth:anthropic:work',
                 'acct-119','complete','{\"input\":3}')",
        [attempt_id],
    )?;
    Ok(())
}

#[test]
fn plan_credit_migration_116_is_sequential_and_creates_immutable_checked_table() {
    let (_, migration) = migration_parts(119);
    assert_eq!(migration.version, 119);
    let latest = MIGRATIONS.last().unwrap().version;
    let manifest: serde_json::Value =
        serde_json::from_str(include_str!("../../../../release-manifest.json")).unwrap();
    assert_eq!(manifest["stores"]["store.db"], serde_json::json!(latest));

    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(119);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 118);
    store
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM sqlite_schema WHERE name='plan_credit'",
                    [],
                    |row| row.get::<_, i64>(0),
                )?,
                0
            );
            Ok(())
        })
        .unwrap();

    let outcome = store
        .migrate("astrocyte", &MIGRATIONS[..=before.len()])
        .unwrap();
    assert_eq!((outcome.applied, outcome.recorded), (1, 119));

    store
        .with_conn(|conn| {
            conn.pragma_update(None, "foreign_keys", true)?;
            // (name, type, notnull + 100*pk).
            let columns: Vec<(String, String, i64)> = conn
                .prepare("PRAGMA table_info(plan_credit)")?
                .query_map([], |row| {
                    Ok((
                        row.get(1)?,
                        row.get(2)?,
                        row.get::<_, i64>(3)? + row.get::<_, i64>(5)? * 100,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(columns.len(), 3, "{columns:?}");
            assert_eq!(columns[0].0, "event_key");
            assert_eq!(columns[0].1, "INTEGER");
            assert!(columns[0].2 >= 100, "event_key must be PRIMARY KEY: {columns:?}");
            assert_eq!(columns[1], ("paid_credits".into(), "INTEGER".into(), 1));
            assert_eq!(columns[2], ("provider_paid_credits".into(), "INTEGER".into(), 0));

            for id in ["v119-e1", "v119-e2"] {
                conn.execute(
                    "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,recorded_at_ms)
                     VALUES(?1,'fixture',?1,'metered_api',1)",
                    [id],
                )?;
            }
            let key1: i64 = conn.query_row(
                "SELECT event_key FROM usage_event WHERE event_id='v119-e1'",
                [],
                |row| row.get::<_, i64>(0),
            )?;
            let key2: i64 = conn.query_row(
                "SELECT event_key FROM usage_event WHERE event_id='v119-e2'",
                [],
                |row| row.get::<_, i64>(0),
            )?;

            let insert = |key: i64, paid: Option<i64>, provider: Option<i64>| {
                conn.execute(
                    "INSERT INTO plan_credit(event_key,paid_credits,provider_paid_credits)
                     VALUES(?1,?2,?3)",
                    params![key, paid, provider],
                )
            };
            // Every non-empty combination of valid markers is accepted, once per event.
            for (index, (paid, provider)) in [
                (Some(1), None),
                (Some(1), Some(1)),
                (Some(0), Some(1)),
                (Some(1), Some(0)),
                (Some(0), Some(0)),
            ]
            .into_iter()
            .enumerate()
            {
                let extra_key = if index == 0 {
                    key1
                } else {
                    let id = format!("v119-extra-{index}");
                    conn.execute(
                        "INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,recorded_at_ms)
                         VALUES(?1,'fixture',?1,'metered_api',1)",
                        [id.as_str()],
                    )?;
                    conn.query_row(
                        "SELECT event_key FROM usage_event WHERE event_id=?1",
                        [id.as_str()],
                        |row| row.get::<_, i64>(0),
                    )?
                };
                assert_eq!(insert(extra_key, paid, provider)?, 1);
            }

            // Both flags absent is the only empty combination and has no row.
            let error = insert(key2, Some(0), None).unwrap_err().to_string();
            assert!(error.contains("CHECK"), "both flags absent: {error}");
            assert!(insert(key2, None, None).is_err(), "paid_credits is NOT NULL");
            assert!(insert(key2, Some(2), None).is_err());
            assert!(insert(key2, Some(-1), Some(1)).is_err());
            assert!(insert(key2, Some(1), Some(2)).is_err());
            assert!(insert(key2, Some(0), Some(-1)).is_err());
            // Foreign key to usage_event.
            assert!(
                insert(999_999, Some(1), None).is_err(),
                "FK must reject orphan event_key"
            );

            // Insert-once by primary key and by triggers.
            assert!(
                insert(key1, Some(1), None).is_err(),
                "plain duplicate INSERT fails"
            );
            for sql in [
                format!(
                    "UPDATE plan_credit SET paid_credits=1, provider_paid_credits=0 WHERE event_key={key1}"
                ),
                format!("DELETE FROM plan_credit WHERE event_key={key1}"),
            ] {
                let error = conn.execute(&sql, []).unwrap_err().to_string();
                assert!(error.contains("plan_credit is immutable"), "{sql}: {error}");
            }

            // INSERT OR REPLACE is refused by trigger even with recursive triggers off.
            conn.pragma_update(None, "recursive_triggers", false)?;
            for replace_sql in [
                format!(
                    "INSERT OR REPLACE INTO plan_credit(event_key,paid_credits,provider_paid_credits) VALUES({key1},1,1)"
                ),
                format!(
                    "REPLACE INTO plan_credit(event_key,paid_credits,provider_paid_credits) VALUES({key1},1,1)"
                ),
                "INSERT OR REPLACE INTO plan_credit SELECT event_key,paid_credits,provider_paid_credits FROM plan_credit"
                    .to_string(),
            ] {
                let error = conn.execute(&replace_sql, []).unwrap_err().to_string();
                assert!(
                    error.contains("plan_credit is immutable"),
                    "{replace_sql}: {error}"
                );
            }
            conn.pragma_update(None, "recursive_triggers", true)?;

            // Nothing above changed the original row.
            let kept: (i64, Option<i64>) = conn.query_row(
                "SELECT paid_credits,provider_paid_credits FROM plan_credit WHERE event_key=?1",
                [key1],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            assert_eq!(kept, (1, None));
            assert_eq!(
                conn.query_row("SELECT count(*) FROM plan_credit", [], |r| r.get::<_, i64>(0))?,
                5
            );
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM pragma_foreign_key_check",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                0
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn plan_credit_migration_116_payer_columns_allow_only_spec_values_and_no_backfill() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(119);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 118);
    store
        .with_conn(|conn| {
            v119_seed_payer_row(conn, "payer-before-1")?;
            v119_seed_payer_row(conn, "payer-before-2")?;
            Ok(())
        })
        .unwrap();

    let original_columns =
        "attempt_id,seq,incarnation,harness,session,request_kind,step_ref,recorded_at_ms,\
                            provider,model,charge_basis,auth_selection,account_ref,outcome,\
                            provider_request_id,provider_response_id,usage_json,admission_id";
    let select_original =
        format!("SELECT {original_columns} FROM thalamus_payer_record ORDER BY attempt_id");
    let before_rows: Vec<Vec<rusqlite::types::Value>> = store
        .with_conn(|conn| {
            conn.prepare(&select_original)?
                .query_map([], |row| {
                    (0..18)
                        .map(|i| row.get::<_, rusqlite::types::Value>(i))
                        .collect()
                })?
                .collect::<rusqlite::Result<Vec<Vec<_>>>>()
        })
        .unwrap();

    assert_eq!(
        store
            .migrate("astrocyte", &MIGRATIONS[..=before.len()])
            .unwrap()
            .applied,
        1
    );
    store
        .with_conn(|conn| {
            conn.pragma_update(None, "foreign_keys", true)?;
            let after_original: Vec<Vec<rusqlite::types::Value>> = conn
                .prepare(&select_original)?
                .query_map([], |row| {
                    (0..18).map(|i| row.get::<_, rusqlite::types::Value>(i)).collect()
                })?
                .collect::<rusqlite::Result<Vec<Vec<_>>>>()?;
            assert_eq!(after_original, before_rows, "prior payer columns unchanged");

            let new_columns: Vec<(Option<i64>, Option<i64>)> = conn
                .prepare(
                    "SELECT paid_credits,provider_paid_credits FROM thalamus_payer_record ORDER BY attempt_id",
                )?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(
                new_columns,
                [(None, None), (None, None)],
                "no historical backfill"
            );
            let stated_sign_ins: i64 = conn.query_row(
                "SELECT count(*) FROM thalamus_payer_record
                 WHERE sign_in_provider IS NOT NULL OR sign_in_method IS NOT NULL",
                [], |row| row.get(0),
            )?;
            assert_eq!(stated_sign_ins, 0, "no historical sign-in backfill");

            let info: Vec<(String, String, i64)> = conn
                .prepare("PRAGMA table_info(thalamus_payer_record)")?
                .query_map([], |row| Ok((row.get(1)?, row.get(2)?, row.get(3)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let paid_info = info.iter().find(|c| c.0 == "paid_credits").unwrap();
            let provider_info = info
                .iter()
                .find(|c| c.0 == "provider_paid_credits")
                .unwrap();
            assert_eq!(*paid_info, ("paid_credits".into(), "INTEGER".into(), 0));
            assert_eq!(
                *provider_info,
                ("provider_paid_credits".into(), "INTEGER".into(), 0)
            );
            for name in ["sign_in_provider", "sign_in_method"] {
                let column = info.iter().find(|c| c.0 == name).unwrap();
                assert_eq!(*column, (name.into(), "TEXT".into(), 0));
            }

            let insert = |attempt: &str, paid: Option<i64>, provider: Option<i64>| {
                conn.execute(
                    "INSERT INTO thalamus_payer_record(
                         attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,
                         provider,model,auth_selection,paid_credits,provider_paid_credits)
                     VALUES(?1,1,'first','claude-code','s','main',1000,'anthropic','m',
                            'oauth:anthropic',?2,?3)",
                    params![attempt, paid, provider],
                )
            };
            for (index, (paid, provider)) in [
                (None, None),
                (Some(1), None),
                (None, Some(0)),
                (None, Some(1)),
                (Some(1), Some(1)),
                (Some(1), Some(0)),
            ]
            .into_iter()
            .enumerate()
            {
                insert(&format!("payer-valid-{index}"), paid, provider).unwrap_or_else(|error| {
                    panic!("valid payer flags ({paid:?}, {provider:?}) refused: {error}")
                });
            }
            assert!(
                insert("payer-bad-paid-0", Some(0), None).is_err(),
                "0 not allowed in payer paid_credits"
            );
            assert!(insert("payer-bad-paid-2", Some(2), None).is_err());
            assert!(insert("payer-bad-paid-neg", Some(-1), Some(1)).is_err());
            assert!(insert("payer-bad-provider-2", Some(1), Some(2)).is_err());
            assert!(insert("payer-bad-provider-neg", None, Some(-1)).is_err());

            // Existing append-only protections on the payer mirror still hold.
            let error = conn
                .execute(
                    "UPDATE thalamus_payer_record SET paid_credits=1 WHERE attempt_id='payer-before-1'",
                    [],
                )
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("thalamus_payer_record is append-only"),
                "{error}"
            );
            assert!(conn
                .execute(
                    "DELETE FROM thalamus_payer_record WHERE attempt_id='payer-before-1'",
                    []
                )
                .is_err());
            assert!(conn
                .execute(
                    "INSERT OR REPLACE INTO thalamus_payer_record SELECT * FROM thalamus_payer_record",
                    []
                )
                .is_err());
            Ok(())
        })
        .unwrap();
}

#[test]
fn plan_credit_migration_116_upgrade_keeps_115_counts_prices_and_stays_sparse() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(119);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 118);

    let catalog = crate::test_support::TimelineCatalog::client(&[(
        "openai/gpt-119",
        serde_json::json!({
            "rate.input": [crate::test_support::priced_era(0, None, 2_000_000_000)]
        }),
    )]);
    let price = |store: &SqliteStore, event_id: &str, at: i64| {
        let plan = store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let plan = crate::pricing::read_reprice_in_tx(&tx, event_id).unwrap();
                tx.commit()?;
                Ok(plan)
            })
            .unwrap();
        let resolved = crate::pricing::resolve_reprice(&plan, &catalog).unwrap();
        store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                crate::pricing::commit_reprice_in_tx(
                    &tx,
                    &plan,
                    &resolved,
                    at,
                    crate::pricing::PricingOrigin::PricingPass,
                )
                .unwrap();
                tx.commit()
            })
            .unwrap();
    };

    // Three unmarked events at 118: an included subscription call, a producer
    // that reported no basis (`unknown`), and a priced metered call, two of them
    // linked to budget stamps and one linked to a budget request.
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for (reference, basis, credential) in [
                ("sub-118", "subscription_included", "chatgpt:openai:work"),
                ("nobasis-118", "unknown", "apikey:openai:key-1"),
                ("metered-118", "metered_api", "apikey:openai:key-2"),
            ] {
                let mut event: crate::ingest::EventRecordRequest =
                    serde_json::from_value(serde_json::json!({
                        "producer": "fixture", "producer_ref": reference,
                        "provider": "openai", "model": "gpt-119",
                        "auth_selection": credential, "charge_basis": basis,
                        "occurred_at_ms": 10_000,
                        "measurements": [{
                            "role": "input", "unit": "token", "kind": "billed", "source": "test",
                            "quantity_units": 1_000_000, "quantity_exponent": 0
                        }]
                    }))
                    .unwrap();
                event.budget_request_id = Some(format!("req-{reference}"));
                event.owner = Some(crate::ingest::EventOwner {
                    agent_id: Some("agent-118".into()),
                    project_id: None,
                });
                crate::ingest::record_event_in_tx(
                    &tx,
                    &event,
                    11_000,
                    crate::ingest::DeliveryPath::Read,
                )
                .unwrap();
            }
            tx.commit()
        })
        .unwrap();
    store
        .with_conn(|conn| v119_seed_payer_row(conn, "payer-at-118"))
        .unwrap();

    for reference in ["sub-118", "nobasis-118", "metered-118"] {
        let event_id: String = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT event_id FROM usage_event WHERE producer_ref=?1",
                    [reference],
                    |row| row.get(0),
                )
            })
            .unwrap();
        price(&store, &event_id, 12_000);
    }
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO budget_event_link(event_id,request_id,agent_id,linked_at_ms)
                 SELECT event_key,'req-sub-118','agent-118',12000 FROM usage_event WHERE producer_ref='sub-118'",
                [],
            )?;
            Ok(())
        })
        .unwrap();

    let tracked = [
        "usage_event",
        "measurement",
        "priced_charge",
        "charge_basis_decision",
        "budget_event_stamp",
        "budget_event_link",
        "rejected_delivery",
    ];
    let snapshot = |store: &SqliteStore| {
        store
            .with_conn(|conn| {
                tracked
                    .iter()
                    .map(|table| Ok((*table, table_rows(conn, table))))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    let before_upgrade = snapshot(&store);
    store
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM priced_charge WHERE outcome='priced' AND charge_nanos>0 AND currency='USD'",
                    [],
                    |r| r.get::<_, i64>(0)
                )?,
                1,
                "the metered event has a real money charge before upgrade"
            );
            assert_eq!(
                conn.query_row("SELECT count(*) FROM budget_event_link", [], |r| {
                    r.get::<_, i64>(0)
                })?,
                1
            );
            Ok(())
        })
        .unwrap();

    let outcome = store
        .migrate("astrocyte", &MIGRATIONS[..=before.len()])
        .unwrap();
    assert_eq!((outcome.applied, outcome.recorded), (1, 119));
    assert_eq!(
        snapshot(&store),
        before_upgrade,
        "upgrade changed ledger rows"
    );
    store
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT count(*) FROM plan_credit", [], |r| r.get::<_, i64>(0))?,
                0,
                "plan_credit stays empty until a marked event arrives"
            );
            assert_eq!(
                conn.query_row(
                    "SELECT paid_credits,provider_paid_credits FROM thalamus_payer_record WHERE attempt_id='payer-at-118'",
                    [],
                    |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<i64>>(1)?)),
                )?,
                (None, None)
            );
            Ok(())
        })
        .unwrap();

    // After upgrade an unmarked event still adds nothing to `plan_credit`; a
    // marked event adds exactly its own row, leaving earlier events untouched.
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let mut marked: crate::ingest::EventRecordRequest =
                serde_json::from_value(serde_json::json!({
                    "producer": "fixture", "producer_ref": "marked-after-119",
                    "provider": "openai", "auth_selection": "chatgpt:openai:work",
                    "charge_basis": "subscription_included", "occurred_at_ms": 20_000,
                    "measurements": [{
                        "role": "input", "unit": "token", "kind": "billed", "source": "test",
                        "quantity_units": 10, "quantity_exponent": 0
                    }]
                }))
                .unwrap();
            marked.plan_credit = crate::plan_credit::PlanCredit::new(true, None);
            let marked_outcome = crate::ingest::record_event_in_tx(
                &tx,
                &marked,
                21_000,
                crate::ingest::DeliveryPath::Read,
            )
            .unwrap();
            assert_eq!(
                marked_outcome.event_id,
                crate::fact::event_id("fixture", None, "marked-after-119").unwrap()
            );

            let mut unmarked = marked.clone();
            unmarked.producer_ref = "unmarked-after-119".into();
            unmarked.plan_credit = None;
            crate::ingest::record_event_in_tx(
                &tx,
                &unmarked,
                22_000,
                crate::ingest::DeliveryPath::Read,
            )
            .unwrap();
            tx.commit()
        })
        .unwrap();
    store
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT count(*) FROM plan_credit", [], |r| r
                    .get::<_, i64>(0))?,
                1
            );
            assert_eq!(
                conn.query_row(
                    "SELECT paid_credits,provider_paid_credits FROM plan_credit",
                    [],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?)),
                )?,
                (1, None)
            );
            assert_eq!(
                conn.query_row("SELECT count(*) FROM usage_event", [], |r| r
                    .get::<_, i64>(0))?,
                5
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn plan_credit_historical_fixture_calls_replay_after_migration() {
    // Sequential prefixes from 110 and 118 (both predate 119's plan_credit table).
    for seed_below in [110_u32, 118] {
        let conn = Connection::open_in_memory().unwrap();
        initialize_connection(&conn).unwrap();
        for migration in MIGRATIONS.iter().filter(|m| m.version < seed_below) {
            conn.execute_batch(migration.statements).unwrap();
        }
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='plan_credit'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );

        let req: crate::ingest::EventRecordRequest = serde_json::from_value(serde_json::json!({
            "producer": "fixture", "producer_ref": format!("historical-{seed_below}"),
            "provider": "openai", "model": "gpt-historical", "charge_basis": "subscription_included",
            "occurred_at_ms": 1000,
            "measurements": [{
                "role": "input", "unit": "token", "kind": "billed", "source": "test",
                "quantity_units": 5, "quantity_exponent": 0
            }]
        }))
        .unwrap();
        {
            let tx = conn.unchecked_transaction().unwrap();
            crate::ingest::record_event_in_tx(&tx, &req, 2000, crate::ingest::DeliveryPath::Read)
                .unwrap();
            tx.commit().unwrap();
        }
        // The ledger is migrated before a new process can replay an old call.
        for migration in MIGRATIONS.iter().filter(|m| m.version >= seed_below) {
            conn.execute_batch(migration.statements).unwrap();
        }
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='plan_credit'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
        let tx = conn.unchecked_transaction().unwrap();
        let changes_before = tx.total_changes();
        let after_upgrade =
            crate::ingest::record_event_in_tx(&tx, &req, 2002, crate::ingest::DeliveryPath::Read)
                .unwrap();
        assert_eq!(tx.total_changes(), changes_before, "replay wrote a row");
        tx.commit().unwrap();
        assert_eq!(
            after_upgrade.disposition,
            crate::ingest::RecordDisposition::ExactRedelivery,
            "exact replay after upgrading the schema seeded below {seed_below}"
        );
        assert_eq!(
            conn.query_row("SELECT count(*) FROM plan_credit", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
}
