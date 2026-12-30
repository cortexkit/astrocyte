#[test]
fn fast_reports_migration_126_empties_only_the_old_derived_rows() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(126);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 125);
    store.with_conn(|conn| {
        conn.execute_batch(
            "INSERT INTO summary_hour(kind,hour_number,revision) VALUES(0,0,1);
             UPDATE attribution_hour SET paid_revision=1,paid_attribution_revision=revision,valuation_revision=1;
             INSERT INTO attribution_span VALUES(1,0,23,1);
             WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<40000)
             INSERT INTO attribution_span_cell
             SELECT 1,0,0,0,0,json_array(n),'plan',NULL,NULL,json_object('payload',printf('%01100d',n)),'0','{}' FROM seq;
             WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<2500)
             INSERT INTO summary_value SELECT n,CAST(n AS TEXT) FROM seq;
             INSERT INTO paid_call_cell SELECT 0,value_id,0,0,0,'1' FROM summary_value WHERE value_id>0;
             INSERT INTO paid_key_usage SELECT 0,value_id,'usd','1' FROM summary_value WHERE value_id>0;",
        )?;
        Ok(())
    }).unwrap();
    let started = std::time::Instant::now();
    let outcome = store
        .migrate("astrocyte", &MIGRATIONS[..=before.len()])
        .unwrap();
    eprintln!(
        "schema 126 on 40,000 span cells and 5,000 paid rows: {:?}",
        started.elapsed()
    );
    assert_eq!((outcome.applied, outcome.recorded), (1, 126));
    store.with_conn(|conn| {
        for table in ["attribution_span", "attribution_span_cell", "paid_call_cell", "paid_key_usage"] {
            assert_eq!(conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get::<_, i64>(0))?, 0, "{table}");
        }
        assert_eq!(conn.query_row("SELECT count(*) FROM summary_value", [], |r| r.get::<_, i64>(0))?, 2501);
        assert_eq!(conn.query_row("SELECT count(*) FROM attribution_hour WHERE hour_number=0 AND
            paid_revision IS NULL AND paid_attribution_revision IS NULL AND paid_parts IS NULL AND valuation_revision=1",
            [], |r| r.get::<_, i64>(0))?, 1);
        Ok(())
    }).unwrap();
}
