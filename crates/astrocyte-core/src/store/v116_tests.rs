#[test]
fn migration_116_preserves_legacy_facts_without_inventing_budget_proof() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(116);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 115);
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO usage_event(event_key,event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,charge_basis)
                    VALUES(1,'call','fixture','call',1,1,'metered_api');
                 INSERT INTO budget_event_link(event_id,request_id,linked_at_ms) VALUES(1,'placement',2);
                 INSERT INTO budget_hold(request_id,hold_id,agent_id,placed_at_ms,last_granted_at_ms)
                    VALUES('placement','hold','agent',2,3);
                 INSERT INTO budget_increment(request_id,hold_request_id,credential_id,estimated_nanos,granted_at_ms)
                    VALUES('placement','placement','sign-in',7,2);
                 INSERT INTO run_end_learned(run_id,at_ms,terminal) VALUES('broca-run',4,'stop');
                 INSERT INTO run_event(event_key,runner,kind,turn_id,session_ref,at_ms,body)
                    VALUES('tail','thalamus','ended','turn','chat',4,x'0102');",
            )
        })
        .unwrap();
    let (through, _) = migration_parts(117);
    let outcome = store.migrate("astrocyte", through).unwrap();
    assert_eq!((outcome.applied, outcome.recorded), (1, 116));
    store
        .with_conn(|conn| {
            let holds = crate::budget_holds::store::load_holds(conn)?;
            let hold = holds.by_request("placement").unwrap();
            assert_eq!(hold.incarnation(), 0);
            assert_eq!(hold.hold_id(), "hold");
            assert_eq!(hold.owner().agent_id.as_deref(), Some("agent"));
            assert_eq!(hold.owner().credential_id.as_deref(), Some("sign-in"));
            assert_eq!(hold.placed_at_ms(), 2);
            assert_eq!(hold.reservation(Default::default()), Ok(7));
            let link: (i64, String, Option<i64>) = conn.query_row(
                "SELECT event_id,request_id,incarnation FROM budget_event_link",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            assert_eq!(link, (1, "placement".into(), None));
            let proof: (bool, bool) = conn.query_row(
                "SELECT clean,warm_checked FROM budget_clean_close,run_end_learned
                 WHERE id=1 AND run_id='broca-run' AND at_ms=4 AND terminal='stop'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            assert_eq!(proof, (false, false));
            let old_body: Vec<u8> = conn.query_row(
                "SELECT body FROM run_event WHERE turn_id='turn' AND run_id IS NULL AND budget_run_id IS NULL",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(old_body, [1, 2]);
            assert!(conn.execute("UPDATE run_event SET budget_run_id='changed'", []).is_err());
            assert!(table_rows(conn, "thalamus_budget_run_late_id").is_empty());
            for (table, index, col) in [
                ("run_event", "run_event_budget_run", "budget_run_id"),
                ("thalamus_payer_run_link", "thalamus_payer_run_link_run", "run_id"),
                ("thalamus_budget_run_late_id", "thalamus_budget_run_late_id_run", "run_id"),
            ] {
                let count: i64 = conn.query_row(
                    &format!("SELECT count(*) FROM {table} INDEXED BY {index} WHERE {col}=?1"),
                    ["unseen"],
                    |row| row.get(0),
                )?;
                assert_eq!(count, 0);
            }
            Ok(())
        })
        .unwrap();
    let again = store.migrate("astrocyte", through).unwrap();
    assert_eq!(again.applied, 0);
}
