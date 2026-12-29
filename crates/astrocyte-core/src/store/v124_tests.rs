#[test]
fn plan_match_migration_124_looks_once_more_for_plans_of_uncovered_calls() {
    use crate::subscription::{coverage_backfill_due, coverage_backfill_page};

    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(124);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 123);
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO account_subscription VALUES
                    ('account','openai','plan',20000,'USD',2,'month',5,NULL,NULL);
                 INSERT INTO usage_event(event_id,producer,producer_ref,provider,account_ref,
                    charge_basis,occurred_at_ms,recorded_at_ms)
                 VALUES ('pi-call','pi','pi-call','openai-codex','account',
                    'subscription_included',150,200);
                 INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                 SELECT event_key,'input','token','billed','producer',1,0 FROM usage_event;
                 UPDATE usage_event SET pricing_generation=1;
                 INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
                    unpriced_reason,charge_basis,basis_covered,origin,recorded_at_ms)
                 SELECT event_key,'input','token',1,'unpriced','no_subscription_in_force',
                    'subscription_included',0,'pricing_pass',200 FROM usage_event;
                 UPDATE pricing_selection_state SET backfill_drained_generation=plan_generation;",
            )?;
            assert_eq!(coverage_backfill_due(conn).unwrap(), None);
            Ok(())
        })
        .unwrap();
    let outcome = store
        .migrate("astrocyte", &MIGRATIONS[..=before.len()])
        .unwrap();
    assert_eq!((outcome.applied, outcome.recorded), (1, 124));
    store
        .with_conn(|conn| {
            assert!(coverage_backfill_due(conn).unwrap().is_some());
            let page = coverage_backfill_page(conn, None, 10).unwrap();
            let events: Vec<_> = page.events.into_iter().map(|(_, event)| event).collect();
            assert_eq!(events, ["pi-call"]);
            Ok(())
        })
        .unwrap();
}
