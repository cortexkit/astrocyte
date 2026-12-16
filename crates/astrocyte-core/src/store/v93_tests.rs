fn v92_vault_account_plan(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "INSERT INTO vault_plan_history(credential_id,provider,account_id,plan_tier,plan_key,
                                        source,effective_from_ms,observed_at_ms)
         VALUES ('login','anthropic','account','max_20x','anthropic/max_20x','operator',20,21);
         INSERT INTO account_subscription VALUES
             ('account','anthropic','anthropic/max_20x',20000,'USD',2,'month',10,40,'vault'),
             ('account','anthropic','anthropic/max_20x',24000,'EUR',2,'year',40,NULL,'vault'),
             ('hand','anthropic','custom',17,'USD',0,'month',15,NULL,NULL);
         INSERT INTO usage_event(event_key,event_id,producer,producer_ref,provider,account_ref,
                                 auth_selection,occurred_at_ms,charge_basis,recorded_at_ms)
             VALUES (1,'one','claude-code','one','anthropic','account','login',20,'subscription_included',20);
         INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
             VALUES (1,'input','token','billed','usage.input_tokens',1,0);")
}

#[test]
fn schema_v93_preserves_vault_plan_intervals_and_is_idempotent() {
    let (_directory, store) = migration_store();
    let (through_93, _) = migration_parts(94);
    let (before, _) = migration_parts(93);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 92);
    store
        .with_conn(|conn| {
            use crate::subscription::{
                commit_reprice_in_tx, read_reprice, resolve_reprice_without_catalog,
            };
            crate::store::add_requested_mode_schema(conn)?;
            v92_vault_account_plan(conn)?;
            let plan = read_reprice(conn, "one").unwrap();
            let resolved = resolve_reprice_without_catalog(&plan).unwrap();
            let tx = conn.unchecked_transaction()?;
            commit_reprice_in_tx(
                &tx,
                &plan,
                &resolved,
                22,
                crate::pricing::PricingOrigin::PricingPass,
            )
            .unwrap();
            tx.commit()
        })
        .unwrap();
    let rows = |table: &str, filter: &str| {
        store
            .with_conn(|conn| {
                let mut stmt =
                    conn.prepare(&format!("SELECT * FROM {table} {filter} ORDER BY 1,2,3"))?;
                let n = stmt.column_count();
                let rows = stmt.query_map([], |row| {
                    (0..n)
                        .map(|i| row.get::<_, rusqlite::types::Value>(i))
                        .collect()
                })?;
                rows.collect::<rusqlite::Result<Vec<Vec<_>>>>()
            })
            .unwrap()
    };
    let usage = rows("usage_event", "");
    let measurements = rows("measurement", "");
    let charges = rows("priced_charge", "");
    assert_eq!(charges.len(), 1);
    let hand = rows("account_subscription", "WHERE operator IS NULL");
    let mut expected = rows("account_subscription", "WHERE operator='vault'");
    expected.sort_by_key(|row| match row[7] {
        rusqlite::types::Value::Integer(start) => start,
        _ => unreachable!(),
    });
    for row in &mut expected {
        let account = std::mem::replace(&mut row[0], rusqlite::types::Value::Text("login".into()));
        row.push(account);
    }
    assert_eq!(store.migrate("astrocyte", through_93).unwrap().applied, 1);
    assert_eq!(store.migrate("astrocyte", through_93).unwrap().applied, 0);
    assert_eq!(rows("account_subscription", ""), hand);
    assert_eq!(rows("credential_subscription", ""), expected);
    assert_eq!(rows("usage_event", ""), usage);
    assert_eq!(rows("measurement", ""), measurements);
    assert_eq!(rows("priced_charge", ""), charges);
}

#[test]
fn schema_v93_refuses_missing_and_ambiguous_vault_owners_without_moving_rows() {
    for sql in [
        "INSERT INTO account_subscription VALUES ('unmapped','anthropic','anthropic/max_20x',20000,'USD',2,'month',10,NULL,'vault')",
        "INSERT INTO vault_plan_history(credential_id,provider,account_id,plan_tier,plan_key,
                                        source,effective_from_ms,observed_at_ms)
         VALUES ('other','anthropic','account','max_20x','anthropic/max_20x','operator',20,21)",
    ] {
        let (_directory, store) = migration_store();
        let (before, _) = migration_parts(93);
        store.migrate("astrocyte", before).unwrap();
        store.with_conn(|conn| {
            v92_vault_account_plan(conn)?;
            conn.execute_batch(sql)
        }).unwrap();
        let snapshot = store.with_conn(|conn| Ok(all_rows(conn))).unwrap();
        let error = store.migrate("astrocyte", MIGRATIONS).unwrap_err();
        assert!(error.to_string().contains("unique_vault_subscription_owner"), "{error}");
        assert_eq!(store.with_conn(|conn| Ok(all_rows(conn))).unwrap(), snapshot);
    }
}
