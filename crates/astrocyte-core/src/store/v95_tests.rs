#[test]
fn schema_v95_queues_only_thalamus_atoms_and_backfills_the_host_pair() {
    use crate::execution::{self, read, StatusSnapshot};
    use serde_json::json;

    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(95);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 94);
    store.with_conn(|conn| {
        // Seed the ledger and the atom rows a v94 drain would already have written.
        let tx = conn.unchecked_transaction()?;
        tx.execute_batch("INSERT INTO usage_event
                (event_id,producer,producer_ref,runner,occurred_at_ms,charge_basis,recorded_at_ms)
            VALUES ('fixture-call','pi','fixture-call','thalamus',20,'metered_api',20);
            INSERT INTO thalamus_payer_record
                (attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,provider,model,auth_selection)
            VALUES ('fixture-attempt',1,'fixture','Pi Native','fixture-native-session','main',20,
                'fixture-provider','fixture-model','fixture-auth');
            INSERT INTO thalamus_payer_call_identity VALUES ('fixture-attempt','fixture-call');
            INSERT INTO thalamus_payer_run_link VALUES ('fixture-attempt','fixture-turn','fixture-host-run');
            INSERT INTO run_event (event_key,runner,kind,turn_id,session_ref,harness,at_ms,body)
            VALUES ('fixture-start','thalamus','started','fixture-turn','fixture-bound-ref','pi',10,x'01');
            INSERT INTO execution_local_id (kind,name) VALUES
                ('thalamus','fixture-turn'), ('broca','fixture-broca'), ('thalamus','fixture-retired');
            INSERT INTO execution_atom (atom_id,execution_id,session_ref,session,run_id)
            SELECT local_id,local_id,'fixture-bound-ref','fixture-native-session','fixture-host-run'
                FROM execution_local_id WHERE (kind,name)=('thalamus','fixture-turn');
            INSERT INTO execution_atom (atom_id,execution_id,run_id)
            SELECT local_id,local_id,name FROM execution_local_id WHERE (kind,name)=('broca','fixture-broca');
            DELETE FROM execution_dirty_atom;")?;
        tx.commit()
    }).unwrap();

    let through_v95 = &MIGRATIONS[..=before.len()];
    assert_eq!(store.migrate("astrocyte", through_v95).unwrap().applied, 1);
    store.with_conn(|conn| {
        let dirty = conn.prepare("SELECT runner,atom FROM execution_dirty_atom ORDER BY runner,atom")?
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert_eq!(dirty, [("thalamus".to_owned(), "fixture-turn".to_owned())]);

        // The projection looks here for a missing end; migration 110 adds both.
        conn.execute_batch(
            "CREATE TABLE run_end_learned (run_id TEXT PRIMARY KEY, at_ms INTEGER, terminal TEXT);
             CREATE INDEX run_event_thalamus_chat ON run_event(session_ref,at_ms)
                 WHERE runner='thalamus' AND kind='started';",
        )?;
        let tx = conn.unchecked_transaction()?;
        assert_eq!(execution::drain_batch(&tx).unwrap(), 1);
        tx.commit()?;
        assert!(!execution::has_pending(conn)?);

        crate::store::add_requested_mode_schema(conn)?;
        let request = serde_json::from_value(json!({"v":2,"key":{
            "computer":"fixture-computer","kind":"run","id":{"runner":"thalamus","turn_id":"fixture-turn"},
        }})).unwrap();
        let reply = read::detail(conn, &request, Some("fixture-computer"), StatusSnapshot::default(), 30, chrono_tz::UTC).unwrap();
        let reply = serde_json::to_value(reply).unwrap();
        assert_eq!(reply["row"]["transcript"], json!({
            "runner":"thalamus","session_ref":"fixture-bound-ref","run_id":"fixture-host-run",
            "host_session":"fixture-native-session","host_harness":"Pi Native",
        }));
        Ok(())
    }).unwrap();
}
