#[test]
fn post_cut_observation_writers_keep_one_chain_per_pool() {
    let mut conn = conn();
    let mut pre_cut = eligible_plan_observation(&conn);
    pre_cut.window_pool_key = "primary".into();
    let tx = conn.transaction().unwrap();
    insert_observation_in_tx(&tx, &pre_cut).unwrap();
    let pre_cut_original = tx.last_insert_rowid();
    pre_cut.window_pool_key = "secondary".into();
    let pre_cut_head = insert_superseding_observation_in_tx(&tx, &pre_cut).unwrap();
    assert_eq!(pre_cut_head.supersedes, pre_cut_original);

    let plan = pre_cut.plan.as_deref().unwrap();
    let head = |key: ObservationHeadKey<'_>| {
        observation_plan_head(&tx, &pre_cut.quota_provider, &pre_cut.observation_day, key).unwrap()
    };
    let pool_head = |window_pool_key| {
        head(ObservationHeadKey::PostCut {
            plan,
            window_pool_key,
        })
    };
    let mut primary = pre_cut.clone();
    primary.window_pool_key = "primary".into();
    primary.pool_scope = Some(PoolScope::All);
    let mut secondary = pre_cut.clone();
    secondary.pool_scope = Some(PoolScope::Subset);
    secondary.pool_models = Some(vec!["provider/model".into()]);
    secondary.pool_models_at_ms = Some(secondary.interval_end_ms);
    secondary.pool_member_models = Some(vec!["provider/model-low".into()]);

    assert_eq!(pool_head("secondary"), None);
    assert!(matches!(
        insert_superseding_observation_in_tx(&tx, &secondary),
        Err(MultiplierError::NothingToSupersede { .. })
    ));
    insert_observation_in_tx(&tx, &primary).unwrap();
    let primary_original = tx.last_insert_rowid();
    insert_observation_in_tx(&tx, &secondary).unwrap();
    let secondary_original = tx.last_insert_rowid();
    assert!(matches!(
        insert_observation_in_tx(&tx, &secondary),
        Err(MultiplierError::AlreadyRecorded { .. })
    ));
    assert_eq!(pool_head("primary"), Some(primary_original));
    assert_eq!(pool_head("secondary"), Some(secondary_original));

    let corrected_secondary = insert_superseding_observation_in_tx(&tx, &secondary).unwrap();
    let corrected_primary = insert_superseding_observation_in_tx(&tx, &primary).unwrap();
    assert_eq!(corrected_secondary.supersedes, secondary_original);
    assert_eq!(corrected_primary.supersedes, primary_original);
    assert_eq!(pool_head("primary"), Some(corrected_primary.observation_id));
    assert_eq!(
        pool_head("secondary"),
        Some(corrected_secondary.observation_id)
    );
    assert_eq!(
        head(ObservationHeadKey::PreCut { plan: Some(plan) }),
        Some(pre_cut_head.observation_id)
    );

    let rows: Vec<(i64, String, Option<String>, Option<i64>)> = tx
        .prepare(
            "SELECT observation_id, window_pool_key, pool_scope, supersedes
                  FROM multiplier_observation ORDER BY observation_id",
        )
        .unwrap()
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            (pre_cut_original, "primary".into(), None, None),
            (
                pre_cut_head.observation_id,
                "secondary".into(),
                None,
                Some(pre_cut_original)
            ),
            (primary_original, "primary".into(), Some("all".into()), None),
            (
                secondary_original,
                "secondary".into(),
                Some("subset".into()),
                None
            ),
            (
                corrected_secondary.observation_id,
                "secondary".into(),
                Some("subset".into()),
                Some(secondary_original)
            ),
            (
                corrected_primary.observation_id,
                "primary".into(),
                Some("all".into()),
                Some(primary_original)
            ),
        ]
    );
    let stored = tx
        .query_row(
            "SELECT pool_models, pool_models_at_ms, pool_member_models FROM multiplier_observation
         WHERE observation_id=?1",
            [corrected_secondary.observation_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(
        stored,
        (
            r#"["provider/model"]"#.into(),
            secondary.interval_end_ms,
            r#"["provider/model-low"]"#.into()
        )
    );
    tx.commit().unwrap();
}

#[test]
fn an_observation_can_store_the_unix_epoch_as_its_recording_instant() {
    let mut conn = conn();
    let mut observation = sample_observation(&conn);
    observation.snapshot_at_ms = 0;
    let tx = conn.transaction().unwrap();
    let stored = insert_observation_in_tx(&tx, &observation)
        .and_then(|()| {
            tx.query_row(
                "SELECT snapshot_at_ms FROM multiplier_observation",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(MultiplierError::from)
        })
        .map_err(|error| error.code());
    assert_eq!(stored, Ok(0));
}

fn insert_refusal_reason(conn: &mut Connection, observation: &Observation) -> Option<String> {
    let tx = conn.transaction().unwrap();
    match insert_observation_in_tx(&tx, observation) {
        Err(MultiplierError::InvalidObservation(reason)) => Some(reason),
        _ => None,
    }
}

#[test]
fn an_observation_with_a_finite_quality_share_above_one_is_refused() {
    let mut conn = conn();
    let mut observation = sample_observation(&conn);
    observation.clean_hours_share = 1.25;
    assert_eq!(
        insert_refusal_reason(&mut conn, &observation).as_deref(),
        Some("quality shares must be finite fractions in [0,1]"),
    );
}

#[test]
fn an_eligible_observation_cannot_list_an_unconfigured_account() {
    let mut conn = conn();
    let mut observation = eligible_plan_observation(&conn);
    observation.unconfigured_accounts.push("acct".into());
    assert_eq!(
        insert_refusal_reason(&mut conn, &observation).as_deref(),
        Some("an eligible row cannot carry a completeness refusal"),
    );
}

#[test]
fn an_eligible_observation_cannot_list_a_source_backlog() {
    let mut conn = conn();
    let mut observation = eligible_plan_observation(&conn);
    observation.source_backlog.push("broca".into());
    assert_eq!(
        insert_refusal_reason(&mut conn, &observation).as_deref(),
        Some("an eligible row cannot carry a completeness refusal"),
    );
}
