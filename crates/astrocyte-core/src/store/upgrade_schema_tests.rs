#[test]
fn migration_125_schema_matches_clean_store_from_113_118_and_124() {
    fn schema(store: &SqliteStore) -> Vec<(String, String, String, Option<String>)> {
        store
            .with_conn(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name",
                )?;
                let rows = stmt.query_map([], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?;
                rows.collect()
            })
            .unwrap()
    }

    let (_directory, fresh) = migration_store();
    assert_eq!(
        fresh.migrate("astrocyte", MIGRATIONS).unwrap().recorded,
        125
    );
    let expected = schema(&fresh);
    for version in [113, 118, 124] {
        let (_directory, upgrade) = migration_store();
        let (before, _) = migration_parts(version + 1);
        assert_eq!(
            upgrade.migrate("astrocyte", before).unwrap().recorded,
            version
        );
        let result = upgrade.migrate("astrocyte", MIGRATIONS).unwrap();
        assert_eq!(result.recorded, 125);
        assert_eq!(schema(&upgrade), expected, "upgrade from {version}");
    }
}
