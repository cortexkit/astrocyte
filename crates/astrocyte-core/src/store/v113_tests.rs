#[test]
fn migration_113_preserves_attempt_ids_and_allows_missing_ones() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(113);
    store.migrate("astrocyte", before).unwrap();
    let insert = "INSERT INTO broca_attempt_detail
        (event_key,fact_id,share_index,attempt_id,step_id,attempt,outcome,content_received,
         response_bytes,recorded_at_ms,requested_service_tier)
        VALUES (?1,?2,0,?3,1,1,'complete',1,12,123,'standard')";
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO usage_event(event_key,event_id,producer,producer_ref,recorded_at_ms,charge_basis)
                 VALUES (1,'one','broca','model_attempt:old:0',123,'unknown'),
                        (2,'two','broca','model_attempt:new:0',124,'unknown');",
            )?;
            conn.execute(insert, (1, "old", "known"))?;
            assert!(conn.execute(insert, (2, "new", None::<&str>)).is_err());
            Ok(())
        })
        .unwrap();
    let through = &MIGRATIONS[..=before.len()];
    assert_eq!(store.migrate("astrocyte", through).unwrap().applied, 1);
    store
        .with_conn(|conn| {
            conn.execute(insert, (2, "new", None::<&str>))?;
            let rows = conn
                .prepare("SELECT attempt_id FROM broca_attempt_detail ORDER BY event_key")?
                .query_map([], |row| row.get::<_, Option<String>>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(rows, [Some("known".into()), None]);
            for sql in [
                "UPDATE broca_attempt_detail SET attempt_id='invented' WHERE event_key=2",
                "DELETE FROM broca_attempt_detail WHERE event_key=2",
                "INSERT OR REPLACE INTO broca_attempt_detail SELECT * FROM broca_attempt_detail WHERE event_key=2",
            ] {
                let error = conn.execute(sql, []).unwrap_err();
                assert!(error.to_string().contains("broca_attempt_detail_"), "{error}");
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(store.migrate("astrocyte", through).unwrap().applied, 0);
}
