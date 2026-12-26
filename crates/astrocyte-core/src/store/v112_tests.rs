/// Where step 112 resumes reading each store that step 111 left.
#[test]
fn migration_112_opencode_2_upgrade_keeps_the_place_in_each_store() {
    // The mark, the oldest open row, and the position that follows from them.
    let stores = [
        ("mark and floor", Some(90), Some(40), Some(39)),
        ("a floor above the mark", Some(90), Some(95), Some(90)),
        ("mark only", Some(90), None, Some(90)),
        ("floor only", None, Some(40), None),
        ("neither", None, None, None::<i64>),
    ];
    for (name, mark, floor, position) in stores {
        let (_directory, store) = migration_store();
        let (before, _) = migration_parts(112);
        assert_eq!(store.migrate("astrocyte", before).unwrap().recorded, 111);
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO source_runtime(source_key,source_module,desired_generation,lineage,
                       consumed_ordinal,high_water_ordinal,last_success_ms,pending_known,pending_unknown,
                       open_row_floor,open_row_floor_id,multiplier_covered_through_ms,sweep_mark_rowid,
                       sweep_mark_id,file_identity)
                     VALUES('opencode-v2','opencode-v2',0,'front',700,800,900,0,1,?1,'floor',600,?2,
                       iif(?2 IS NULL,NULL,'mark'),'1:2'),
                      ('opencode','opencode',0,'front',700,700,900,0,0,NULL,NULL,NULL,NULL,NULL,'1:2')",
                    rusqlite::params![floor, mark],
                )?;
                conn.execute(
                    "INSERT INTO declared_store_cursor(source_key,store_path,layout,lineage,
                       consumed_ordinal,high_water_ordinal,open_row_floor,open_row_floor_id,
                       sweep_mark_rowid,sweep_mark_id)
                     VALUES('opencode-thalamus','/heads/one','opencode-2','front',700,800,?1,'floor',?2,
                        iif(?2 IS NULL,NULL,'mark')),
                       ('opencode-thalamus','/heads/one','opencode-1','front',700,800,NULL,NULL,NULL,NULL)",
                    rusqlite::params![floor, mark],
                )
            })
            .unwrap();
        let outcome = store
            .migrate("astrocyte", &MIGRATIONS[..=before.len()])
            .unwrap();
        assert_eq!((outcome.applied, outcome.recorded), (1, 112));
        store
            .with_conn(|conn| {
                let rows: Vec<String> = conn
                    .prepare(
                        "SELECT json_array(source_key,store_path,layout,read_rowid,json(anchors),
                           json(open),look_from,look_through,looked_at_ms,reader_version,
                           rewind_sleeping_tools)
                         FROM opencode_position ORDER BY source_key",
                    )?
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                let expected: Vec<String> = position
                    .into_iter()
                    .flat_map(|rowid| {
                        [("opencode-thalamus", "/heads/one"), ("opencode-v2", "")].map(|(key, path)| {
                            format!(
                                r#"["{key}","{path}","opencode-2",{rowid},[[90,"mark"]],{{}},0,0,null,1,1]"#
                            )
                        })
                    })
                    .collect();
                assert_eq!(rows, expected, "{name}");
                assert_eq!(
                    conn.query_row(
                        "INSERT INTO opencode_position(source_key,store_path,layout,read_rowid,
                             anchors,open,look_from,look_through,reader_version)
                         VALUES('fresh','','opencode-2',0,'[]','{}',0,0,1)
                         RETURNING rewind_sleeping_tools",
                        [],
                        |row| row.get::<_, i64>(0),
                    )?,
                    0,
                );
                // What the sources' rows say stays until the next read.
                let runtime: Vec<String> = conn
                    .prepare(
                        "SELECT json_array(source_key,lineage,consumed_ordinal,high_water_ordinal,
                           last_success_ms,pending_unknown,multiplier_covered_through_ms)
                         FROM source_runtime WHERE source_key GLOB 'opencode*' ORDER BY source_key",
                    )?
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                assert_eq!(
                    runtime,
                    [
                        r#"["opencode","front",700,700,900,0,null]"#,
                        r#"["opencode-v2","front",700,800,900,1,600]"#
                    ]
                );
                let columns: Vec<String> = conn
                    .prepare("SELECT name FROM pragma_table_info('source_runtime') ORDER BY cid")?
                    .query_map([], |row| row.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                assert_eq!(
                    columns,
                    [
                        "source_key",
                        "source_module",
                        "desired_generation",
                        "lineage",
                        "consumed_ordinal",
                        "high_water_ordinal",
                        "last_success_ms",
                        "pending_known",
                        "pending_unknown",
                        "multiplier_covered_through_ms"
                    ]
                );
                let gone: i64 = conn.query_row(
                    "SELECT count(*) FROM sqlite_schema
                     WHERE name IN ('declared_store_cursor','opencode_store_picture')",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(gone, 0);
                Ok(())
            })
            .unwrap();
    }
}
