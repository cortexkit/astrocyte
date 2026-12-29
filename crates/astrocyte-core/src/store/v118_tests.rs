#[test]
fn migration_118_reads_owner_facts_again_only_where_a_task_name_was_refused() {
    for (source, reason, kept) in [
        ("attribution/prefrontal-core", "invalid_task", 0),
        ("attribution/prefrontal-core", "malformed_subject", 1),
        ("attribution/basal", "invalid_task", 1),
    ] {
        let (_directory, store) = migration_store();
        let (before, _) = migration_parts(118);
        store.migrate("astrocyte", before).unwrap();
        store
            .with_conn(|conn| {
                conn.execute("INSERT INTO job_fact_replay(id) VALUES(1)", [])?;
                conn.execute(
                    "INSERT INTO set_aside_record VALUES(?1,'fact',?2,1,1)",
                    [source, reason],
                )
            })
            .unwrap();
        migrate_store(&store).unwrap();
        let marker: i64 = store
            .with_conn(|conn| {
                conn.query_row("SELECT count(*) FROM job_fact_replay", [], |r| r.get(0))
            })
            .unwrap();
        assert_eq!(marker, kept, "{source} {reason}");
    }
}
