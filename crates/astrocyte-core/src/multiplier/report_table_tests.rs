const REPORT_TABLE_DAY: i64 = 86_400_000;

const REPORT_TABLE_LATEST_KEYS: [&str; 11] = [
    "quota_provider",
    "plan",
    "window_pool_key",
    "pool_scope",
    "pool_models",
    "window_minutes",
    "fee_paid_nanos",
    "fee_multiplier",
    "multiplier",
    "low_resolution",
    "eligibility_reasons",
];

const REPORT_TABLE_SERIES_KEYS: [&str; 6] = [
    "quota_provider",
    "plan",
    "window_pool_key",
    "pool_scope",
    "observation_day",
    "fee_multiplier",
];

fn report_table_extra_key(id: &str) -> String {
    format!("extra:{}:{id}", id.len())
}

fn report_table_observation(
    provider: &str,
    plan: Option<&str>,
    pool_key: &str,
    scope: Option<PoolScope>,
    end_ms: i64,
) -> Observation {
    let start_ms = end_ms - 7 * REPORT_TABLE_DAY;
    Observation {
        plan: plan.map(str::to_owned),
        routing_eligible: true,
        eligibility_reasons: Vec::new(),
        clean_hours_share: 0.9,
        saturated_share: 0.05,
        gap_share: 0.05,
        unpriced_share: 0.0,
        unconfigured_accounts: Vec::new(),
        source_backlog: Vec::new(),
        unattributed_event_share: 0.0,
        zero_measurement_events: 0,
        missing_quantity_events: 0,
        outside_hours: scope.map(|_| 0),
        quota_provider: provider.to_owned(),
        observation_day: utc_day(end_ms).unwrap(),
        snapshot_at_ms: end_ms,
        interval_start_ms: start_ms,
        interval_end_ms: end_ms,
        token_interval_start_ms: Some(start_ms),
        token_interval_end_ms: Some(end_ms),
        window_pool_key: pool_key.to_owned(),
        window_minutes: 10_080,
        pool_scope: scope,
        pool_models: None,
        pool_models_at_ms: None,
        pool_member_models: None,
        catalog_provider: scope.map(|_| "openai".to_owned()),
        tokens: RoleTokens {
            input: 250_000,
            output: 40_000,
            ..RoleTokens::default()
        },
        api_nanos: 12_500_000_000,
        fee_api_nanos: scope.map(|_| 14_000_000_000),
        api_nanos_by_model: Vec::new(),
        unpriced_tokens: Vec::new(),
        tokens_outside_quota_coverage: 0,
        base_rate_tier_untested_tokens: 0,
        subscription_nanos: 6_000_000_000,
        fee_paid_nanos: 6_666_666_667,
        delta_percent: 12.5,
        accounts_included: vec![json!({
            "account_ref": "synthetic-account",
            "plan_calibration": {"summary": {"width": 0.2, "days": 14}}
        })],
        accounts_excluded: Vec::new(),
        excluded_pairs: json!({}),
        low_resolution: false,
        scope_rules: Vec::new(),
        plan_prices: Vec::new(),
        catalog_resolved_at_ms: end_ms,
        api_twins: BTreeMap::new(),
        reasoning_billed_as_output: Vec::new(),
        error_deflating: "synthetic".into(),
        error_inflating: "synthetic".into(),
        multiplier: Some(4.25),
        fee_multiplier: Some(5.5),
    }
}

fn report_table_scoped(
    provider: &str,
    plan: &str,
    pool_key: &str,
    scope: PoolScope,
    end_ms: i64,
) -> Observation {
    report_table_observation(provider, Some(plan), pool_key, Some(scope), end_ms)
}

fn report_table_record_day(
    conn: &mut Connection,
    provider: &str,
    end_ms: i64,
    rows: Vec<Observation>,
) {
    let day_text = utc_day(end_ms).unwrap();
    let start_ms = end_ms - 7 * REPORT_TABLE_DAY;
    let day = provider_day::ProviderDay {
        provider,
        day: &day_text,
        interval_start_ms: start_ms,
        interval_end_ms: end_ms,
    };
    let tx = conn.transaction().unwrap();
    assert!(day.record(&tx, end_ms, &rows).unwrap());
    tx.commit().unwrap();
}

fn report_table_fixture() -> (Connection, i64) {
    let mut conn = conn();
    let end = 40 * REPORT_TABLE_DAY;
    let d0 = end - 3 * REPORT_TABLE_DAY;
    let d1 = end - 2 * REPORT_TABLE_DAY;
    let d2 = end - REPORT_TABLE_DAY;

    // Earlier scoped day: seeds last_eligible and history for pools not in latest.
    let mut d1_primary = report_table_scoped("alpha", "alpha/plan", "primary", PoolScope::All, d1);
    d1_primary.multiplier = Some(3.5);
    d1_primary.fee_multiplier = Some(4.25);
    let mut d1_secondary =
        report_table_scoped("alpha", "alpha/plan", "secondary", PoolScope::Subset, d1);
    d1_secondary.pool_models = Some(vec!["alpha/m1".into(), "alpha/m2".into()]);
    d1_secondary.pool_models_at_ms = Some(d1);
    d1_secondary.pool_member_models = Some(vec!["alpha/m1-mini".into()]);
    d1_secondary.multiplier = Some(2.0);
    d1_secondary.fee_multiplier = Some(2.5);
    let mut d1_tertiary =
        report_table_scoped("alpha", "alpha/other", "tertiary", PoolScope::All, d1);
    d1_tertiary.multiplier = Some(1.75);
    d1_tertiary.fee_multiplier = Some(1.9);
    report_table_record_day(
        &mut conn,
        "alpha",
        d1,
        vec![d1_primary, d1_secondary, d1_tertiary],
    );

    // Newest day for alpha: primary is superseded, secondary is an unmeasured
    // placeholder with null ratios, and tertiary is absent from latest.
    let mut d2_primary = report_table_scoped("alpha", "alpha/plan", "primary", PoolScope::All, d2);
    d2_primary.multiplier = Some(99.5);
    d2_primary.fee_multiplier = Some(99.5);
    let mut d2_secondary =
        report_table_scoped("alpha", "alpha/plan", "secondary", PoolScope::Subset, d2);
    d2_secondary.routing_eligible = false;
    d2_secondary.eligibility_reasons = vec!["pool_list_missing".into()];
    d2_secondary.pool_models_at_ms = Some(d2);
    d2_secondary.multiplier = None;
    d2_secondary.fee_multiplier = None;
    d2_secondary.low_resolution = true;
    report_table_record_day(
        &mut conn,
        "alpha",
        d2,
        vec![d2_primary.clone(), d2_secondary],
    );

    let mut correction = d2_primary;
    correction.snapshot_at_ms += 1_000;
    correction.multiplier = Some(4.5);
    correction.fee_multiplier = Some(5.25);
    correction.fee_paid_nanos = 12_345_678_901;
    {
        let tx = conn.transaction().unwrap();
        insert_superseding_observation_in_tx(&tx, &correction).unwrap();
        tx.commit().unwrap();
    }

    // Legacy rows: keep pools without scoped history, drop keys whose pool has
    // scoped rows (even under another key spelling), and keep null-plan and opaque keys.
    let legacy_specs = [
        (
            Some("alpha/legacy"),
            report_table_extra_key("only-legacy"),
            d1,
            Some(7.25),
        ),
        (Some("alpha/plan"), "primary".to_owned(), d1, Some(8.0)),
        (
            Some("alpha/plan"),
            report_table_extra_key("primary"),
            d0,
            Some(8.5),
        ),
        (None, "primary".to_owned(), d1, Some(1.5)),
        (
            Some("alpha/legacy"),
            "legacy-opaque-key".to_owned(),
            d2,
            Some(6.0),
        ),
    ];
    {
        let tx = conn.transaction().unwrap();
        for (plan, key, day_end, multiplier) in legacy_specs {
            let mut row = report_table_observation("alpha", plan, &key, None, day_end);
            row.multiplier = multiplier;
            row.fee_multiplier = None;
            insert_observation_in_tx(&tx, &row).unwrap();
        }
        tx.commit().unwrap();
    }

    // Another provider: newest day reconciled with one pool, retiring another.
    let r1 = end - 3 * REPORT_TABLE_DAY;
    let r3 = end;
    let r1_primary = report_table_scoped("retire", "retire/plan", "primary", PoolScope::All, r1);
    let r1_secondary =
        report_table_scoped("retire", "retire/plan", "secondary", PoolScope::All, r1);
    report_table_record_day(&mut conn, "retire", r1, vec![r1_primary, r1_secondary]);

    let r3_primary = report_table_scoped("retire", "retire/plan", "primary", PoolScope::All, r3);
    let r3_secondary =
        report_table_scoped("retire", "retire/plan", "secondary", PoolScope::All, r3);
    report_table_record_day(&mut conn, "retire", r3, vec![r3_primary, r3_secondary]);

    let day_text = utc_day(r3).unwrap();
    let day = provider_day::ProviderDay {
        provider: "retire",
        day: &day_text,
        interval_start_ms: r3 - 7 * REPORT_TABLE_DAY,
        interval_end_ms: r3,
    };
    let tx = conn.transaction().unwrap();
    let version = day.version(&tx).unwrap();
    let mut kept_primary =
        report_table_scoped("retire", "retire/plan", "primary", PoolScope::All, r3);
    kept_primary.fee_multiplier = Some(8.125);
    assert!(day
        .reconcile(&tx, r3, &[kept_primary], &version)
        .unwrap()
        .is_some());
    tx.commit().unwrap();

    let retired_rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM multiplier_observation
             WHERE EXISTS (SELECT 1 FROM json_each(eligibility_reasons) WHERE value='pool_retired')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(retired_rows, 1, "fixture must store a real retirement row");

    (conn, end)
}

fn report_table_project_full(full: &Value) -> Value {
    let project = |rows: &Value, keys: &[&str]| -> Vec<Value> {
        rows.as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let object = row.as_object().unwrap();
                let mut projected = serde_json::Map::new();
                for key in keys {
                    assert!(object.contains_key(*key), "full row lacks {key}");
                    projected.insert((*key).to_owned(), object[*key].clone());
                }
                Value::Object(projected)
            })
            .collect()
    };
    json!({
        "latest": project(&full["latest"], &REPORT_TABLE_LATEST_KEYS),
        "series": project(&full["series"], &REPORT_TABLE_SERIES_KEYS),
    })
}

fn report_table_assert_shape_and_types(table: &Value) {
    let top: BTreeSet<&str> = table
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(top, BTreeSet::from(["latest", "series"]));
    let latest_keys: BTreeSet<&str> = REPORT_TABLE_LATEST_KEYS.into_iter().collect();
    let series_keys: BTreeSet<&str> = REPORT_TABLE_SERIES_KEYS.into_iter().collect();
    for row in table["latest"].as_array().unwrap() {
        let object = row.as_object().unwrap();
        assert_eq!(
            object.keys().map(String::as_str).collect::<BTreeSet<_>>(),
            latest_keys
        );
        assert!(row["low_resolution"].is_boolean());
        assert!(row["fee_paid_nanos"].as_i64().is_some());
        assert!(row["multiplier"].is_null() || row["multiplier"].is_number());
        assert!(row["fee_multiplier"].is_null() || row["fee_multiplier"].is_number());
        assert!(row["pool_models"].is_null() || row["pool_models"].is_array());
        assert!(row["eligibility_reasons"].is_array());
        assert!(row["window_minutes"].as_i64().is_some());
    }
    for row in table["series"].as_array().unwrap() {
        let object = row.as_object().unwrap();
        assert_eq!(
            object.keys().map(String::as_str).collect::<BTreeSet<_>>(),
            series_keys
        );
        assert!(row["fee_multiplier"].is_null() || row["fee_multiplier"].is_number());
        assert!(row["observation_day"].is_string());
        assert!(row["quota_provider"].is_string());
        assert!(row["window_pool_key"].is_string());
    }
}

#[test]
fn report_table_matches_full_projection_across_tricky_cases() {
    let (conn, end) = report_table_fixture();
    let ranges = [
        (0, 100 * REPORT_TABLE_DAY),
        (end - REPORT_TABLE_DAY, end - REPORT_TABLE_DAY + 1),
        (end - REPORT_TABLE_DAY - 1, end - REPORT_TABLE_DAY),
        (end, end + 1),
        (500 * REPORT_TABLE_DAY, 600 * REPORT_TABLE_DAY),
    ];
    for (from_ms, to_ms) in ranges {
        let request = MultiplierReportRequest { from_ms, to_ms };
        let full = multiplier_report(&conn, &request).unwrap();
        let table = multiplier_report_table(&conn, &request).unwrap();
        report_table_assert_shape_and_types(&table);
        assert_eq!(
            table,
            report_table_project_full(&full),
            "table must equal full projected to the table keys for [{from_ms}, {to_ms})"
        );
    }

    let request = MultiplierReportRequest {
        from_ms: 0,
        to_ms: 100 * REPORT_TABLE_DAY,
    };
    let full = multiplier_report(&conn, &request).unwrap();
    let table = multiplier_report_table(&conn, &request).unwrap();

    // latest: two alpha heads on the newest day plus one retire head, in full's order.
    assert_eq!(table["latest"].as_array().unwrap().len(), 3);
    let latest_ids: Vec<_> = table["latest"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["quota_provider"].as_str().unwrap(),
                row["plan"].as_str().unwrap(),
                row["window_pool_key"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        latest_ids,
        [
            ("alpha", "alpha/plan", "primary"),
            ("alpha", "alpha/plan", "secondary"),
            ("retire", "retire/plan", "primary"),
        ]
    );
    assert!(full["latest"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row.get("last_eligible").is_some_and(|v| !v.is_null())));
    let alpha_secondary = &table["latest"][1];
    assert!(alpha_secondary["multiplier"].is_null());
    assert!(alpha_secondary["fee_multiplier"].is_null());
    assert!(alpha_secondary["pool_models"].is_null());
    assert_eq!(alpha_secondary["low_resolution"], json!(true));
    assert_eq!(
        alpha_secondary["eligibility_reasons"],
        json!(["pool_list_missing"])
    );
    assert_eq!(
        table["latest"][0]["fee_paid_nanos"],
        json!(12_345_678_901_i64)
    );
    assert_eq!(table["latest"][0]["multiplier"], json!(4.5));

    // Series: latest rows (without pool-specific extra fields) also appear in series.
    let series = table["series"].as_array().unwrap();

    // Daily points with no current match are kept; superseded and retired rows are not.
    assert!(series.iter().any(|row| row["plan"] == "alpha/other"
        && row["window_pool_key"] == "tertiary"
        && row["pool_scope"] == "all"));
    assert!(series
        .iter()
        .any(|row| row["quota_provider"] == "retire" && row["window_pool_key"] == "secondary"));
    assert!(!series
        .iter()
        .any(|row| row["window_pool_key"] == "secondary"
            && row["quota_provider"] == "retire"
            && row["observation_day"] == utc_day(end).unwrap()));
    let at_end = multiplier_report_table(
        &conn,
        &MultiplierReportRequest {
            from_ms: end,
            to_ms: end + 1,
        },
    )
    .unwrap();
    assert_eq!(at_end["series"].as_array().unwrap().len(), 1);
    assert_eq!(at_end["series"][0]["window_pool_key"], "primary");
    assert!(!series
        .iter()
        .any(|row| row["fee_multiplier"] == json!(99.5)));

    // Legacy filtering matches pool identity, keeps null-plan and opaque keys.
    assert!(series.iter().any(|row| row["plan"] == "alpha/legacy"
        && row["pool_scope"].is_null()
        && row["window_pool_key"] == report_table_extra_key("only-legacy")
        && row["fee_multiplier"].is_null()));
    assert!(series.iter().any(|row| row["plan"].is_null()
        && row["pool_scope"].is_null()
        && row["window_pool_key"] == "primary"));
    assert!(series
        .iter()
        .any(|row| row["plan"] == "alpha/legacy" && row["window_pool_key"] == "legacy-opaque-key"));
    assert!(!series.iter().any(|row| row["pool_scope"].is_null()
        && row["plan"] == "alpha/plan"
        && (row["window_pool_key"] == "primary"
            || row["window_pool_key"] == report_table_extra_key("primary"))));

    for (from_ms, to_ms) in [(-1, 10), (10, 10), (20, 10)] {
        let request = MultiplierReportRequest { from_ms, to_ms };
        let full_error = multiplier_report(&conn, &request).unwrap_err();
        let table_error = multiplier_report_table(&conn, &request).unwrap_err();
        assert_eq!(table_error.code(), "invalid_range");
        assert_eq!(table_error.code(), full_error.code());
        assert_eq!(table_error.message(), full_error.message());
    }
}

fn report_table_history_conn(days: i64, pools: i64) -> Connection {
    let mut conn = conn();
    for day_index in 0..days {
        let end = (day_index + 1) * REPORT_TABLE_DAY;
        let mut rows = Vec::new();
        for pool_index in 0..pools {
            let key = if pool_index == 0 {
                "primary".to_owned()
            } else {
                report_table_extra_key(&format!("pool-{pool_index}"))
            };
            let mut row = report_table_scoped("p", "p/plan", &key, PoolScope::All, end);
            let ratio = f64::from(i32::try_from(pool_index).unwrap());
            row.multiplier = Some(1.0 + ratio);
            rows.push(row);
        }
        report_table_record_day(&mut conn, "p", end, rows);
    }
    // One legacy-only row makes `keep_legacy_only_keys` run its set-level query.
    let legacy =
        report_table_observation("p", Some("p/legacy"), "secondary", None, REPORT_TABLE_DAY);
    let tx = conn.transaction().unwrap();
    insert_observation_in_tx(&tx, &legacy).unwrap();
    tx.commit().unwrap();
    conn
}

#[test]
fn report_table_sql_reads_no_evidence_and_runs_no_per_row_queries() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::sync::{Arc, Mutex};

    let measure = |days: i64, pools: i64| {
        let mut conn = report_table_history_conn(days, pools);
        conn.set_prepared_statement_cache_capacity(0);
        let selects = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let reads = Arc::new(Mutex::new(BTreeSet::new()));
        let seen_selects = Arc::clone(&selects);
        let seen_reads = Arc::clone(&reads);
        conn.authorizer(Some(move |context: AuthContext<'_>| {
            match context.action {
                AuthAction::Select => {
                    seen_selects.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                AuthAction::Read {
                    table_name: "multiplier_observation",
                    column_name,
                } => {
                    seen_reads.lock().unwrap().insert(column_name.to_owned());
                }
                _ => {}
            }
            Authorization::Allow
        }))
        .unwrap();
        let request = MultiplierReportRequest {
            from_ms: 0,
            to_ms: 10_000 * REPORT_TABLE_DAY,
        };
        let table = multiplier_report_table(&conn, &request).unwrap();
        let count = selects.load(std::sync::atomic::Ordering::SeqCst);
        let columns = reads.lock().unwrap().clone();
        conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
            .unwrap();
        (table, count, columns)
    };

    let (small, small_selects, small_columns) = measure(2, 2);
    let (large, large_selects, large_columns) = measure(40, 15);
    assert_eq!(small["latest"].as_array().unwrap().len(), 2);
    assert_eq!(large["latest"].as_array().unwrap().len(), 15);
    assert_eq!(small["series"].as_array().unwrap().len(), 5);
    assert_eq!(large["series"].as_array().unwrap().len(), 601);
    assert!(large["series"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row.get("pool_id").is_none() && row.get("last_eligible").is_none()));
    assert!(large["series"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["window_pool_key"] == "secondary" && row["pool_scope"].is_null()));

    assert_eq!(
        small_selects, large_selects,
        "statement count must not grow with row count"
    );
    // Two prepared statements plus one set-level `SELECT DISTINCT` from
    // `keep_legacy_only_keys`. SQLite's authorizer reports one SQLITE_SELECT per
    // SELECT in a statement: `latest` (CTE + outer + two NOT EXISTS subqueries)
    // gives 4, `series` (outer + two NOT EXISTS subqueries) gives 3, and the
    // legacy query gives 1 -> 8. A per-row query such as `attach_last_eligible`
    // would add one per `latest` head.
    assert_eq!(
        large_selects, 8,
        "unexpected SELECT authorizations {large_selects}"
    );
    assert_eq!(small_columns, large_columns);

    // Columns referenced by the shared SQL (projection, joins, filters, order).
    let allowed: BTreeSet<&str> = [
        "quota_provider",
        "observation_day",
        "interval_end_ms",
        "plan",
        "window_pool_key",
        "pool_scope",
        "pool_models",
        "window_minutes",
        "fee_paid_nanos",
        "fee_multiplier",
        "multiplier",
        "low_resolution",
        "eligibility_reasons",
        "observation_id",
        "supersedes",
    ]
    .into_iter()
    .collect();
    for column in &large_columns {
        assert!(
            allowed.contains(column.as_str()),
            "table SQL reads unexpected column {column} (attach_last_eligible or o.* leaked in)"
        );
    }
}

#[test]
fn report_table_never_decodes_unpriced_tokens_or_account_evidence() {
    let (mut conn, end) = report_table_fixture();
    let tx = conn.transaction().unwrap();
    let original_id: i64 = tx
        .query_row(
            "SELECT o.observation_id FROM multiplier_observation o
             WHERE o.quota_provider='alpha' AND o.plan='alpha/plan' AND o.window_pool_key='primary'
               AND o.observation_day=?1
               AND NOT EXISTS (SELECT 1 FROM multiplier_observation c WHERE c.supersedes=o.observation_id)",
            [utc_day(end - REPORT_TABLE_DAY).unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    tx.execute(
        r#"INSERT INTO multiplier_observation (
            quota_provider, observation_day, snapshot_at_ms, interval_start_ms, interval_end_ms,
            token_interval_start_ms, token_interval_end_ms, window_pool_key, window_minutes,
            input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, reasoning_tokens,
            api_nanos, api_nanos_by_model, unpriced_tokens, tokens_outside_quota_coverage,
            base_rate_tier_untested_tokens, subscription_nanos, fee_paid_nanos, delta_percent,
            accounts_included_count, accounts_included, accounts_excluded, excluded_pairs,
            low_resolution, scope_rules, plan_prices, catalog_resolved_at_ms, api_twins,
            reasoning_billed_as_output, error_deflating, error_inflating, multiplier,
            fee_multiplier, supersedes, plan, routing_eligible, eligibility_reasons,
            clean_hours_share, saturated_share, gap_share, unpriced_share, unconfigured_accounts, source_backlog,
            unattributed_event_share, zero_measurement_events, missing_quantity_events,
            pool_scope, pool_models, pool_models_at_ms, pool_member_models, catalog_provider, fee_api_nanos, outside_hours
        )
        SELECT quota_provider, observation_day, snapshot_at_ms + 1, interval_start_ms, interval_end_ms,
            token_interval_start_ms, token_interval_end_ms, window_pool_key, window_minutes,
            input_tokens, cache_read_tokens, cache_write_tokens, output_tokens, reasoning_tokens,
            api_nanos, api_nanos_by_model,
            '[{"reason":"missing_quantity","model":"m","role":"input","tokens":1,"measurements":-1}]',
            tokens_outside_quota_coverage, base_rate_tier_untested_tokens, subscription_nanos, fee_paid_nanos,
            delta_percent, accounts_included_count, accounts_included, accounts_excluded, excluded_pairs,
            low_resolution, scope_rules, plan_prices, catalog_resolved_at_ms, api_twins,
            reasoning_billed_as_output, error_deflating, error_inflating, multiplier,
            fee_multiplier, observation_id, plan, routing_eligible, eligibility_reasons,
            clean_hours_share, saturated_share, gap_share, unpriced_share, unconfigured_accounts, source_backlog,
            unattributed_event_share, zero_measurement_events, missing_quantity_events,
            pool_scope, pool_models, pool_models_at_ms, pool_member_models, catalog_provider, fee_api_nanos, outside_hours
        FROM multiplier_observation WHERE observation_id=?1"#,
        [original_id],
    )
    .unwrap();
    tx.commit().unwrap();

    let request = MultiplierReportRequest {
        from_ms: 0,
        to_ms: 100 * REPORT_TABLE_DAY,
    };
    // The full diagnostic decodes `unpriced_tokens` and refuses the negative count.
    assert!(multiplier_report(&conn, &request).is_err());
    // The table never selects or decodes it, and serves the exact projection fields.
    let table = multiplier_report_table(&conn, &request).unwrap();
    report_table_assert_shape_and_types(&table);
    assert_eq!(table["latest"].as_array().unwrap().len(), 3);
    assert!(!table["series"].as_array().unwrap().is_empty());
}
