#[test]
fn migration_125_schema_matches_clean_store_from_113_118_and_124() {
    assert_upgrades_match_clean(125, [113, 118, 124]);
}

#[test]
fn migration_126_schema_matches_clean_store_from_124_and_125() {
    assert_upgrades_match_clean(126, [124, 125]);
}

#[test]
fn migration_127_schema_matches_clean_store_from_124_and_126() {
    assert_upgrades_match_clean(127, [124, 126]);
}

#[test]
fn migration_129_schema_matches_clean_store_from_127() {
    assert_upgrades_match_clean(129, [127, 128]);
}

#[test]
fn migration_130_schema_matches_clean_store() {
    assert_upgrades_match_clean(130, [128, 129]);
}

fn assert_upgrades_match_clean(target: u32, versions: impl IntoIterator<Item = u32>) {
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

    let (prior, _) = migration_parts(target);
    let chain = &MIGRATIONS[..=prior.len()];
    let (_directory, fresh) = migration_store();
    assert_eq!(fresh.migrate("astrocyte", chain).unwrap().recorded, target);
    let expected = schema(&fresh);
    for version in versions {
        let (_directory, upgrade) = migration_store();
        let (before, _) = migration_parts(version + 1);
        assert_eq!(
            upgrade.migrate("astrocyte", before).unwrap().recorded,
            version
        );
        let result = upgrade.migrate("astrocyte", chain).unwrap();
        assert_eq!(result.recorded, target);
        assert_eq!(schema(&upgrade), expected, "upgrade from {version}");
    }
}
