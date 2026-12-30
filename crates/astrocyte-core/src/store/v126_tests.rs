#[test]
fn fast_reports_migration_126_carries_intervals_cells_and_paid_marks() {
    let (_directory, store) = migration_store();
    let (before, _) = migration_parts(126);
    assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 125);
    store.with_conn(|conn| {
        conn.execute_batch(
            "PRAGMA foreign_keys=ON;
             WITH RECURSIVE seq(n) AS (VALUES(-1) UNION ALL SELECT n+1 FROM seq WHERE n<5899)
             INSERT INTO summary_hour(kind,hour_number,revision) SELECT 0,n,7 FROM seq;
             UPDATE attribution_hour SET paid_revision=7,paid_attribution_revision=revision,valuation_revision=7
                 WHERE hour_number<5899;
             INSERT INTO summary_hour(kind,hour_number,revision) VALUES(0,5900,8);
             UPDATE attribution_hour SET paid_attribution_revision=3 WHERE hour_number=5900;
             WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<660)
             INSERT INTO attribution_span SELECT n,(n-1)*24,n*24-1,n<660 FROM seq;
             WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<37000)
             INSERT INTO attribution_span_cell
             SELECT n%660+1,0,0,0,0,json_array(n),'plan',NULL,NULL,json_object('payload',printf('%01100d',n)),'0','{}' FROM seq;
             INSERT INTO paid_call_cell SELECT hour_number,0,0,0,0,'13' FROM attribution_hour WHERE paid_revision=7;
             INSERT INTO paid_key_usage SELECT hour_number,0,'request','11' FROM attribution_hour WHERE paid_revision=7;",
        )?;
        Ok(())
    }).unwrap();
    let started = std::time::Instant::now();
    let outcome = store
        .migrate("astrocyte", &MIGRATIONS[..=before.len()])
        .unwrap();
    eprintln!(
        "schema 126 on 5,900 paid hours, 660 spans and 37,000 span cells: {:?}",
        started.elapsed()
    );
    assert_eq!((outcome.applied, outcome.recorded), (1, 126));
    store.with_conn(|conn| {
        let count = |sql: &str| conn.query_row(sql, [], |r| r.get::<_, i64>(0));
        for (table, expected, valid) in [
            ("attribution_span", 660, "first_hour=(span_id-1)*24 AND last_hour=span_id*24-1
                AND from_ms=first_hour*3600000 AND to_ms=(last_hour+1)*3600000 AND built=(span_id<660)"),
            ("attribution_span_cell", 37_000, "span_id=json_extract(plan_key,'$[0]')%660+1
                AND recorded=json_object('payload',printf('%01100d',json_extract(plan_key,'$[0]')))"),
            ("paid_call_cell", 5_900, "from_ms BETWEEN -3600000 AND 5898*3600000
                AND from_ms%3600000=0 AND to_ms=from_ms+3600000 AND nanos='13'"),
            ("paid_key_usage", 5_900, "from_ms BETWEEN -3600000 AND 5898*3600000
                AND from_ms%3600000=0 AND to_ms=from_ms+3600000 AND quantity='11' AND unit='request'"),
        ] {
            assert_eq!(count(&format!("SELECT count(*) FROM {table}"))?, expected, "{table}");
            assert_eq!(count(&format!("SELECT count(*) FROM {table} WHERE {valid}"))?, expected, "{table}");
        }
        assert_eq!(count("SELECT count(*) FROM attribution_hour WHERE hour_number<5899 AND
            paid_revision=7 AND paid_attribution_revision=revision AND paid_parts IS NULL AND valuation_revision=7")?, 5900);
        assert_eq!(count("SELECT count(*) FROM attribution_hour WHERE hour_number=5900 AND
            paid_revision IS NULL AND paid_attribution_revision=3 AND paid_parts IS NULL")?, 1);
        assert_eq!(count("SELECT count(*) FROM pragma_foreign_key_check")?, 0);
        Ok(())
    }).unwrap();
}
