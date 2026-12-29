use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

use astrocyte_core::multiplier::{
    insert_observation_in_tx, insert_superseding_observation_in_tx, provider_day::ProviderDay,
    utc_day, ModelLine, Observation, PlanPriceUsed, PoolScope, RoleTokens, UnpricedTokens,
};
use sha2::{Digest, Sha256};
use subc_protocol::ErrorBody;

use super::*;
use crate::state::{leased_test_state, test_state, SharedState};

const TABLE_DAY: i64 = 86_400_000;
const TABLE_BASE_END: i64 = 20_000 * TABLE_DAY;

const LATEST_TABLE_KEYS: [&str; 11] = [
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

const SERIES_TABLE_KEYS: [&str; 6] = [
    "quota_provider",
    "plan",
    "window_pool_key",
    "pool_scope",
    "observation_day",
    "fee_multiplier",
];

fn extra_key(id: &str) -> String {
    format!("extra:{}:{id}", id.len())
}

fn table_model_line(model: &str) -> ModelLine {
    let mut line = ModelLine::default();
    line.producer = "synthetic-harness".into();
    line.provider = "synthetic-catalog".into();
    line.model = Some(model.into());
    line.events = 12;
    line.measured_tokens = RoleTokens {
        input: 180_000,
        output: 30_000,
        ..RoleTokens::default()
    };
    line.api_nanos = 8_400_000_000;
    line
}

fn table_observation(
    quota_provider: &str,
    plan: Option<&str>,
    window_pool_key: &str,
    scope: Option<PoolScope>,
    end_ms: i64,
) -> Observation {
    let start_ms = end_ms - 7 * TABLE_DAY;
    Observation {
        plan: plan.map(str::to_owned),
        routing_eligible: true,
        eligibility_reasons: Vec::new(),
        clean_hours_share: 0.92,
        saturated_share: 0.03,
        gap_share: 0.05,
        unpriced_share: 0.01,
        unconfigured_accounts: Vec::new(),
        source_backlog: Vec::new(),
        unattributed_event_share: 0.01,
        zero_measurement_events: 1,
        missing_quantity_events: 2,
        outside_hours: scope.map(|_| 3),
        quota_provider: quota_provider.to_owned(),
        observation_day: utc_day(end_ms).unwrap(),
        snapshot_at_ms: end_ms,
        interval_start_ms: start_ms,
        interval_end_ms: end_ms,
        token_interval_start_ms: Some(start_ms),
        token_interval_end_ms: Some(end_ms),
        window_pool_key: window_pool_key.to_owned(),
        window_minutes: 10_080,
        pool_scope: scope,
        pool_models: None,
        pool_models_at_ms: None,
        pool_member_models: None,
        catalog_provider: scope.map(|_| "synthetic-catalog".to_owned()),
        tokens: RoleTokens {
            input: 400_000,
            cache_read: 900_000,
            output: 60_000,
            ..RoleTokens::default()
        },
        api_nanos: 21_000_000_000,
        fee_api_nanos: scope.map(|_| 24_500_000_000),
        api_nanos_by_model: vec![table_model_line("synthetic-catalog/model-a")],
        unpriced_tokens: vec![UnpricedTokens {
            reason: "rate_missing".into(),
            model: "synthetic-catalog/unlisted".into(),
            role: "input".into(),
            tokens: 900,
            measurements: 4,
        }],
        tokens_outside_quota_coverage: 1_500,
        base_rate_tier_untested_tokens: 600,
        subscription_nanos: 6_666_666_667,
        fee_paid_nanos: 5_432_109_876,
        delta_percent: 14.25,
        accounts_included: vec![
            json!({
                "account_ref": "synthetic-acct-1",
                "share": 0.6,
                "plan_calibration": {"summary": {"width": 0.14, "days": 18, "rmse": 0.08}}
            }),
            json!({
                "account_ref": "synthetic-acct-2",
                "share": 0.4,
                "plan_calibration": {"summary": {"width": 0.21, "days": 15, "rmse": 0.11}}
            }),
        ],
        accounts_excluded: vec![
            json!({"account_ref": "synthetic-excluded", "reason": "merged_workspace"}),
        ],
        excluded_pairs: json!({"metered_api": 5}),
        low_resolution: false,
        scope_rules: vec![
            json!({"provider": "synthetic-catalog", "charge_basis": "subscription_included"}),
        ],
        plan_prices: vec![PlanPriceUsed {
            account_ref: "synthetic-acct-1".into(),
            credential_ref: None,
            plan: plan.unwrap_or("legacy").to_owned(),
            source: Some("fusiform".into()),
            monthly_nanos: Some(200_000_000_000),
            review_by_ms: Some(end_ms + 30 * TABLE_DAY),
            plan_price_overdue: false,
            source_ref: Some("https://example.invalid/prices".into()),
            unpriceable_reason: None,
            refusal_text: None,
        }],
        catalog_resolved_at_ms: end_ms,
        api_twins: BTreeMap::from([(
            "synthetic/model".to_owned(),
            "synthetic/model-fast".to_owned(),
        )]),
        reasoning_billed_as_output: Vec::new(),
        error_deflating: "synthetic deflating note".into(),
        error_inflating: "synthetic inflating note".into(),
        multiplier: Some(3.75),
        fee_multiplier: Some(4.5),
    }
}

fn scoped_row(
    quota_provider: &str,
    plan: &str,
    pool_key: &str,
    scope: PoolScope,
    end_ms: i64,
) -> Observation {
    table_observation(quota_provider, Some(plan), pool_key, Some(scope), end_ms)
}

fn record_scoped_day(
    state: &SharedState,
    quota_provider: &str,
    end_ms: i64,
    mut rows: Vec<Observation>,
) {
    state
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
            for row in &mut rows {
                row.quota_provider = quota_provider.to_owned();
                row.interval_end_ms = end_ms;
                row.interval_start_ms = end_ms - 7 * TABLE_DAY;
                row.token_interval_start_ms = Some(end_ms - 7 * TABLE_DAY);
                row.token_interval_end_ms = Some(end_ms);
                row.observation_day = utc_day(end_ms).unwrap();
                row.snapshot_at_ms = end_ms;
                row.catalog_resolved_at_ms = end_ms;
            }
            let day_text = utc_day(end_ms).unwrap();
            let day = ProviderDay {
                provider: quota_provider,
                day: &day_text,
                interval_start_ms: end_ms - 7 * TABLE_DAY,
                interval_end_ms: end_ms,
            };
            assert!(day.record(&tx, end_ms, &rows).unwrap());
            tx.commit().map_err(|e| e.to_string())?;
            Ok(())
        })
        .unwrap();
}

fn insert_raw_rows(state: &SharedState, rows: &[Observation]) {
    state
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
            for row in rows {
                insert_observation_in_tx(&tx, row).unwrap();
            }
            tx.commit().map_err(|e| e.to_string())?;
            Ok(())
        })
        .unwrap();
}

fn supersede_row(state: &SharedState, row: &Observation) {
    state
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
            insert_superseding_observation_in_tx(&tx, row).unwrap();
            tx.commit().map_err(|e| e.to_string())?;
            Ok(())
        })
        .unwrap();
}

/// Rich store for parity checks and the table/full/narrow-range vectors:
/// subset lists, missing lists, null ratios, low resolution, supersession,
/// retirement, legacy-only and legacy-suppressed keys, null plans, opaque keys
/// and daily points with no current head.
fn seed_rich_store(state: &SharedState) {
    let now = TABLE_BASE_END;
    let prev = now - 2 * TABLE_DAY;
    let yesterday = now - TABLE_DAY;
    let fable_key = extra_key("Fable");
    let preview_key = extra_key("Preview");
    let retired_key = extra_key("retired-pool");

    let mut p_prev = scoped_row(
        "claude",
        "anthropic/max_20x",
        "primary",
        PoolScope::All,
        prev,
    );
    p_prev.multiplier = Some(3.1);
    p_prev.fee_multiplier = Some(4.1);
    let mut f_prev = scoped_row(
        "claude",
        "anthropic/max_20x",
        &fable_key,
        PoolScope::Subset,
        prev,
    );
    f_prev.pool_models = Some(vec!["synthetic-catalog/claude-fable".into()]);
    f_prev.pool_models_at_ms = Some(prev);
    f_prev.pool_member_models = Some(vec!["synthetic-catalog/claude-fable-low".into()]);
    f_prev.multiplier = Some(2.2);
    f_prev.fee_multiplier = Some(2.9);
    let mut r_prev = scoped_row(
        "claude",
        "anthropic/max_20x",
        &retired_key,
        PoolScope::Subset,
        prev,
    );
    r_prev.pool_models = Some(vec!["synthetic-catalog/claude-retired".into()]);
    r_prev.pool_models_at_ms = Some(prev);
    r_prev.multiplier = Some(5.5);
    r_prev.fee_multiplier = Some(6.1);
    record_scoped_day(
        state,
        "claude",
        prev,
        vec![p_prev.clone(), f_prev.clone(), r_prev],
    );

    let mut p_y = scoped_row(
        "claude",
        "anthropic/max_20x",
        "primary",
        PoolScope::All,
        yesterday,
    );
    p_y.multiplier = Some(8.8);
    let mut f_y = scoped_row(
        "claude",
        "anthropic/max_20x",
        &fable_key,
        PoolScope::Subset,
        yesterday,
    );
    f_y.pool_models = Some(vec!["synthetic-catalog/claude-fable".into()]);
    f_y.pool_models_at_ms = Some(yesterday);
    f_y.multiplier = Some(2.4);
    f_y.fee_multiplier = Some(3.1);
    record_scoped_day(state, "claude", yesterday, vec![p_y.clone(), f_y]);

    let mut p_y_fix = p_y;
    p_y_fix.snapshot_at_ms += 5_000;
    p_y_fix.multiplier = Some(3.3);
    p_y_fix.fee_multiplier = Some(4.3);
    supersede_row(state, &p_y_fix);

    // Legacy rows on the two earlier days. One original row is allowed per plan
    // and day (with null plans sharing one slot), whatever the pool scope.
    let mut legacy_only = table_observation(
        "claude",
        Some("anthropic/legacy-plan"),
        &extra_key("Legacy-only"),
        None,
        yesterday,
    );
    legacy_only.multiplier = Some(6.75);
    legacy_only.fee_multiplier = Some(7.5);
    let mut legacy_suppressed = table_observation(
        "claude",
        Some("anthropic/max_20x"),
        "primary",
        None,
        yesterday,
    );
    legacy_suppressed.multiplier = Some(1.25);
    let mut legacy_null_plan = table_observation("claude", None, "secondary", None, yesterday);
    legacy_null_plan.multiplier = None;
    legacy_null_plan.fee_multiplier = Some(1.125);
    let mut legacy_spelling = table_observation(
        "claude",
        Some("anthropic/max_20x"),
        &extra_key("primary"),
        None,
        prev,
    );
    legacy_spelling.multiplier = Some(2.0);
    let mut legacy_opaque = table_observation(
        "claude",
        Some("anthropic/opaque"),
        "opaque-window-key",
        None,
        prev,
    );
    legacy_opaque.fee_multiplier = None;
    insert_raw_rows(
        state,
        &[
            legacy_only,
            legacy_suppressed,
            legacy_null_plan,
            legacy_spelling,
            legacy_opaque,
        ],
    );

    // Newest day: record five pools, then reconcile with four so one retires.
    let mut p_now = scoped_row(
        "claude",
        "anthropic/max_20x",
        "primary",
        PoolScope::All,
        now,
    );
    p_now.fee_paid_nanos = 20_000_000_000;
    let mut f_now = scoped_row(
        "claude",
        "anthropic/max_20x",
        &fable_key,
        PoolScope::Subset,
        now,
    );
    f_now.pool_models = Some(vec![
        "synthetic-catalog/claude-fable".to_owned(),
        "synthetic-catalog/claude-fable-1m".to_owned(),
    ]);
    f_now.pool_models_at_ms = Some(now);
    f_now.pool_member_models = Some(vec!["synthetic-catalog/claude-fable-legacy".into()]);
    f_now.low_resolution = true;
    f_now.multiplier = Some(2.875);
    f_now.fee_multiplier = Some(3.625);
    let mut preview_now = scoped_row(
        "claude",
        "anthropic/max_20x",
        &preview_key,
        PoolScope::Subset,
        now,
    );
    preview_now.pool_models_at_ms = Some(now);
    preview_now.routing_eligible = false;
    preview_now.eligibility_reasons = vec!["pool_list_missing".into()];
    preview_now.multiplier = None;
    preview_now.fee_multiplier = None;
    let mut secondary_now = scoped_row(
        "claude",
        "anthropic/max_20x",
        "secondary",
        PoolScope::All,
        now,
    );
    secondary_now.routing_eligible = false;
    secondary_now.eligibility_reasons = vec!["insufficient_clean_hours".into(), "gap_share".into()];
    secondary_now.multiplier = None;
    secondary_now.fee_multiplier = Some(1.875);
    secondary_now.window_minutes = 300;
    let mut retire_now = scoped_row(
        "claude",
        "anthropic/max_20x",
        &retired_key,
        PoolScope::Subset,
        now,
    );
    retire_now.pool_models = Some(vec!["synthetic-catalog/claude-retired".into()]);
    retire_now.pool_models_at_ms = Some(now);
    record_scoped_day(
        state,
        "claude",
        now,
        vec![
            p_now.clone(),
            f_now.clone(),
            preview_now.clone(),
            secondary_now.clone(),
            retire_now,
        ],
    );
    state
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction().map_err(|e| e.to_string())?;
            let day_text = utc_day(now).unwrap();
            let day = ProviderDay {
                provider: "claude",
                day: &day_text,
                interval_start_ms: now - 7 * TABLE_DAY,
                interval_end_ms: now,
            };
            let version = day.version(&tx).unwrap();
            p_now.multiplier = Some(3.875);
            assert!(day
                .reconcile(
                    &tx,
                    now + 60_000,
                    &[p_now, f_now, preview_now, secondary_now],
                    &version,
                )
                .unwrap()
                .is_some());
            tx.commit().map_err(|e| e.to_string())?;
            Ok(())
        })
        .unwrap();

    // Two more providers on newest day for varied pool names and plans.
    let mut codex = scoped_row("codex", "openai/pro_20x", "primary", PoolScope::All, now);
    codex.catalog_provider = None;
    codex.outside_hours = None;
    codex.fee_api_nanos = None;
    codex.window_minutes = 43_200;
    codex.multiplier = Some(4.125);
    codex.fee_multiplier = Some(5.5);
    record_scoped_day(state, "codex", now, vec![codex]);

    let mut gemini = scoped_row(
        "antigravity",
        "google/ultra",
        &extra_key("Gemini Pro"),
        PoolScope::Subset,
        now,
    );
    gemini.pool_models = Some(vec!["google/gemini-pro".into()]);
    gemini.pool_models_at_ms = Some(now);
    gemini.multiplier = Some(6.0);
    gemini.fee_multiplier = Some(7.25);
    record_scoped_day(state, "antigravity", now, vec![gemini]);
}

/// Scale store with exactly 9 `latest` heads and 244 `series` points, carrying
/// rich account evidence in every row so full is far larger than the table.
fn seed_scale_store(state: &SharedState) -> (i64, i64) {
    let end = 30_000 * TABLE_DAY;
    let fable_key = extra_key("Fable");
    let opus_key = extra_key("Opus");
    let spark_key = extra_key("codex-spark");
    let mini_key = extra_key("codex-mini");
    let pro_key = extra_key("Gemini Pro");
    let flash_key = extra_key("Gemini Flash");
    let claude_pools = [
        ("primary".to_owned(), PoolScope::All),
        (fable_key.clone(), PoolScope::Subset),
        (opus_key.clone(), PoolScope::Subset),
        ("secondary".to_owned(), PoolScope::All),
    ];
    let codex_pools = [
        ("primary".to_owned(), PoolScope::All),
        (spark_key, PoolScope::Subset),
        (mini_key, PoolScope::Subset),
    ];
    let google_pools = [(pro_key, PoolScope::Subset), (flash_key, PoolScope::Subset)];

    let pools_for = |provider: &str| -> Vec<(String, PoolScope)> {
        match provider {
            "claude" => claude_pools.to_vec(),
            "codex" => codex_pools.to_vec(),
            "antigravity" => google_pools.to_vec(),
            _ => unreachable!(),
        }
    };

    // 25 days with 9 pools plus one day with 10 (an extra pool absent from latest).
    for day_offset in 1..=26_i64 {
        let day_end = end - day_offset * TABLE_DAY;
        for provider in ["claude", "codex", "antigravity"] {
            let plan = match provider {
                "claude" => "anthropic/max_20x",
                "codex" => "openai/pro_20x",
                _ => "google/ultra",
            };
            let mut rows: Vec<Observation> = pools_for(provider)
                .into_iter()
                .enumerate()
                .map(|(index, (key, scope))| {
                    make_scale_row(provider, plan, &key, scope, day_end, index)
                })
                .collect();
            if provider == "claude" && day_offset == 1 {
                let mut archived = scoped_row(
                    "claude",
                    "anthropic/max_20x",
                    &extra_key("Archived"),
                    PoolScope::All,
                    day_end,
                );
                archived.multiplier = Some(2.5);
                rows.push(archived);
            }
            record_scoped_day(state, provider, day_end, rows);
        }
    }

    for provider in ["claude", "codex", "antigravity"] {
        let plan = match provider {
            "claude" => "anthropic/max_20x",
            "codex" => "openai/pro_20x",
            _ => "google/ultra",
        };
        let rows: Vec<Observation> = pools_for(provider)
            .into_iter()
            .enumerate()
            .map(|(index, (key, scope))| make_scale_row(provider, plan, &key, scope, end, index))
            .collect();
        record_scoped_day(state, provider, end, rows);
    }

    // Supersede one historical point: still one head for that pool and day.
    let mut superseded = make_scale_row(
        "codex",
        "openai/pro_20x",
        "primary",
        PoolScope::All,
        end - 5 * TABLE_DAY,
        0,
    );
    superseded.snapshot_at_ms += 120_000;
    superseded.fee_multiplier = Some(4.0625);
    superseded.multiplier = Some(3.3125);
    supersede_row(state, &superseded);

    (end - 30 * TABLE_DAY, end + 1)
}

fn make_scale_row(
    provider: &str,
    plan: &str,
    key: &str,
    scope: PoolScope,
    end_ms: i64,
    index: usize,
) -> Observation {
    let mut row = scoped_row(provider, plan, key, scope, end_ms);
    row.window_minutes = if provider == "codex" { 43_200 } else { 10_080 };
    let step = f64::from(u32::try_from(index).unwrap());
    let slot = end_ms / TABLE_DAY % 7;
    let wobble = f64::from(u32::try_from(slot).unwrap()) * 0.05;
    row.multiplier = Some(2.0 + step * 0.5 + wobble);
    row.fee_multiplier = Some(3.125 + step * 0.25 + wobble);
    row.fee_paid_nanos = 15_000_000_000 + i64::try_from(index).unwrap() * 1_000_000_000;
    row.low_resolution = index == 2 && slot == 0;
    if scope == PoolScope::Subset {
        row.pool_models = Some(vec![format!("synthetic-catalog/{provider}-model-{index}")]);
        row.pool_models_at_ms = Some(end_ms);
    }
    if slot == 3 && index == 1 {
        row.routing_eligible = false;
        row.eligibility_reasons = vec!["insufficient_points".into()];
        row.multiplier = None;
    }
    row
}

fn project_full_to_table(full: &Value) -> Value {
    let project = |rows: &Value, keys: &[&str]| -> Vec<Value> {
        rows.as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let mut object = serde_json::Map::with_capacity(keys.len());
                for key in keys {
                    assert!(row.get(*key).is_some(), "full row lacks {key}");
                    object.insert((*key).to_owned(), row[*key].clone());
                }
                Value::Object(object)
            })
            .collect()
    };
    json!({
        "latest": project(&full["latest"], &LATEST_TABLE_KEYS),
        "series": project(&full["series"], &SERIES_TABLE_KEYS),
    })
}

fn assert_table_keys(table: &Value) {
    let latest_keys: BTreeSet<&str> = LATEST_TABLE_KEYS.into_iter().collect();
    let series_keys: BTreeSet<&str> = SERIES_TABLE_KEYS.into_iter().collect();
    let top: BTreeSet<&str> = table
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(top, BTreeSet::from(["latest", "series"]));
    for row in table["latest"].as_array().unwrap() {
        assert_eq!(
            row.as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>(),
            latest_keys
        );
        assert!(row["low_resolution"].is_boolean());
        assert!(row["fee_paid_nanos"].is_i64());
        assert!(row["multiplier"].is_null() || row["multiplier"].is_number());
        assert!(row["fee_multiplier"].is_null() || row["fee_multiplier"].is_number());
        assert!(row["pool_models"].is_null() || row["pool_models"].is_array());
        assert!(row["eligibility_reasons"].is_array());
    }
    for row in table["series"].as_array().unwrap() {
        assert_eq!(
            row.as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>(),
            series_keys
        );
        assert!(row["fee_multiplier"].is_null() || row["fee_multiplier"].is_number());
        assert!(row["observation_day"].is_string());
        assert!(row["quota_provider"].is_string());
        assert!(row["window_pool_key"].is_string());
    }
}

fn served(state: &SharedState, params: Value) -> Result<Value, (String, String)> {
    dispatch(state, OP_MULTIPLIER_REPORT, params)
}

fn table_request(from_ms: i64, to_ms: i64) -> Value {
    json!({"from_ms": from_ms, "to_ms": to_ms, "view": "table"})
}

#[test]
fn plans_table_view_decoder_and_schema_parity() {
    let artifact = operation_schemas();
    let schema = &artifact["operations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|operation| operation["name"] == OP_MULTIPLIER_REPORT)
        .unwrap()["params"];
    assert_eq!(schema["type"], json!("object"));
    assert_eq!(schema["additionalProperties"], json!(false));
    assert_eq!(schema["required"], json!(["from_ms", "to_ms"]));
    assert_eq!(schema["properties"]["view"], json!({"enum": ["table"]}));
    assert_eq!(
        schema["properties"].as_object().unwrap().len(),
        3,
        "only from_ms, to_ms and view may be advertised"
    );

    let valid = [
        json!({"from_ms": 0, "to_ms": 10}),
        json!({"from_ms": 0, "to_ms": 10, "view": "table"}),
        json!({"from_ms": i64::MIN, "to_ms": i64::MAX, "view": "table"}),
    ];
    for params in valid {
        decode::multiplier_report(params.clone())
            .unwrap_or_else(|error| panic!("decoder refused valid {params}: {error:?}"));
        super::tests::schema_accepts(schema, &params)
            .unwrap_or_else(|error| panic!("schema refused valid {params}: {error}"));
    }

    let malformed = [
        json!({"from_ms": 0, "to_ms": 10, "view": null}),
        json!({"from_ms": 0, "to_ms": 10, "view": "full"}),
        json!({"from_ms": 0, "to_ms": 10, "view": "compact"}),
        json!({"from_ms": 0, "to_ms": 10, "view": "TABLE"}),
        json!({"from_ms": 0, "to_ms": 10, "view": ""}),
        json!({"from_ms": 0, "to_ms": 10, "view": 0}),
        json!({"from_ms": 0, "to_ms": 10, "view": true}),
        json!({"from_ms": 0, "to_ms": 10, "view": []}),
        json!({"from_ms": 0, "to_ms": 10, "view": {}}),
        json!({"from_ms": 0, "to_ms": 10, "view": ["table"]}),
        json!({"from_ms": 0, "to_ms": 10, "view": "table", "limit": 10}),
        json!({"from_ms": 0, "to_ms": 10, "unknown": 1}),
        json!({"from_ms": 0, "view": "table"}),
        json!({"to_ms": 10, "view": "table"}),
        json!({"from_ms": "0", "to_ms": 10, "view": "table"}),
        json!({"from_ms": 0.5, "to_ms": 10, "view": "table"}),
        Value::Null,
    ];
    let state = test_state();
    for params in malformed {
        let decode_error = match decode::multiplier_report(params.clone()) {
            Ok(_) => panic!("decoder accepted malformed {params}"),
            Err(error) => error,
        };
        assert_eq!(decode_error.0, "malformed", "{params}");
        assert!(
            super::tests::schema_accepts(schema, &params).is_err(),
            "schema accepted malformed {params}"
        );
        let refusal = match dispatch(&state, OP_MULTIPLIER_REPORT, params.clone()) {
            Ok(value) => panic!("dispatch accepted malformed {params}: {value}"),
            Err(error) => error,
        };
        assert_eq!(
            refusal, decode_error,
            "dispatch refusal differs for {params}"
        );
        assert_eq!(refusal.0, "malformed");
    }

    for range in [(10, 10), (20, 10), (-1, 10)] {
        let full = dispatch(
            &state,
            OP_MULTIPLIER_REPORT,
            json!({"from_ms": range.0, "to_ms": range.1}),
        )
        .unwrap_err();
        let table = dispatch(
            &state,
            OP_MULTIPLIER_REPORT,
            table_request(range.0, range.1),
        )
        .unwrap_err();
        assert_eq!(full.0, "invalid_range");
        assert_eq!(table, full);
    }

    // Core request struct stays two-field; module-only view is not on it.
    type CoreRequest = astrocyte_core::multiplier::MultiplierReportRequest;
    assert!(serde_json::from_value::<CoreRequest>(json!({"from_ms": 0, "to_ms": 10})).is_ok());
    assert!(serde_json::from_value::<CoreRequest>(
        json!({"from_ms": 0, "to_ms": 10, "view": "table"})
    )
    .is_err());
}

#[test]
fn plans_table_live_dispatch_matches_full_projection() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    seed_rich_store(&state);

    let now = TABLE_BASE_END;
    let prev = now - 2 * TABLE_DAY;
    let yesterday = now - TABLE_DAY;
    let ranges = [
        (0, now + 10 * TABLE_DAY),
        (yesterday, yesterday + 1),
        (yesterday - 1, yesterday),
        (now, now + 1),
        (prev, yesterday),
        (now + 50 * TABLE_DAY, now + 60 * TABLE_DAY),
    ];
    let mut baseline_latest = None;
    for (from_ms, to_ms) in ranges {
        let full = served(&state, json!({"from_ms": from_ms, "to_ms": to_ms})).unwrap();
        let table = served(&state, table_request(from_ms, to_ms)).unwrap();
        assert_table_keys(&table);
        assert_eq!(
            table,
            project_full_to_table(&full),
            "range [{from_ms}, {to_ms})"
        );
        if let Some(expected_latest) = &baseline_latest {
            assert_eq!(&table["latest"], expected_latest);
        } else {
            baseline_latest = Some(table["latest"].clone());
        }
    }

    let table = served(&state, table_request(0, now + 10 * TABLE_DAY)).unwrap();
    let full = served(&state, json!({"from_ms": 0, "to_ms": now + 10 * TABLE_DAY})).unwrap();
    let latest = table["latest"].as_array().unwrap();
    let series = table["series"].as_array().unwrap();
    let retired_key = extra_key("retired-pool");
    let fable_key = extra_key("Fable");
    let preview_key = extra_key("Preview");

    // Four reconciled claude heads, one codex head and one antigravity head.
    assert_eq!(latest.len(), 6, "latest heads: {latest:#?}");
    assert!(latest
        .iter()
        .all(|row| row["window_pool_key"] != retired_key));
    assert!(full["latest"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row.get("last_eligible").is_some_and(|v| !v.is_null())));

    let fable = latest
        .iter()
        .find(|row| row["window_pool_key"] == fable_key)
        .unwrap();
    assert_eq!(fable["pool_scope"], "subset");
    assert_eq!(fable["low_resolution"], true);
    assert_eq!(fable["pool_models"].as_array().unwrap().len(), 2);

    let preview = latest
        .iter()
        .find(|row| row["window_pool_key"] == preview_key)
        .unwrap();
    assert!(preview["multiplier"].is_null());
    assert!(preview["fee_multiplier"].is_null());
    assert!(preview["pool_models"].is_null());
    assert_eq!(preview["eligibility_reasons"], json!(["pool_list_missing"]));

    let secondary = latest
        .iter()
        .find(|row| row["window_pool_key"] == "secondary")
        .unwrap();
    assert!(secondary["multiplier"].is_null());
    assert_eq!(secondary["fee_multiplier"], json!(1.875));
    assert_eq!(secondary["window_minutes"], 300);
    assert_eq!(
        secondary["eligibility_reasons"],
        json!(["insufficient_clean_hours", "gap_share"])
    );

    // Retired pool's retirement row and reconciled-away original are absent,
    // but its earlier daily point (no current head) is kept.
    assert!(series
        .iter()
        .any(|row| row["window_pool_key"] == retired_key
            && row["observation_day"] == utc_day(prev).unwrap()));
    assert!(!series
        .iter()
        .any(|row| row["window_pool_key"] == retired_key
            && row["observation_day"] == utc_day(now).unwrap()));

    // Replaced yesterday head serves its correction's fee_multiplier, not 8.8's.
    assert!(series.iter().any(|row| row["window_pool_key"] == "primary"
        && row["observation_day"] == utc_day(yesterday).unwrap()
        && row["fee_multiplier"] == json!(4.3)));
    assert!(!full["series"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["multiplier"] == json!(8.8)));

    // Legacy keys: only-legacy, null-plan and opaque kept; scoped pool keys dropped.
    assert!(series.iter().any(|row| row["pool_scope"].is_null()
        && row["window_pool_key"] == extra_key("Legacy-only")
        && row["plan"] == "anthropic/legacy-plan"
        && row["fee_multiplier"] == json!(7.5)));
    assert!(series.iter().any(|row| row["pool_scope"].is_null()
        && row["plan"].is_null()
        && row["window_pool_key"] == "secondary"));
    assert!(series
        .iter()
        .any(|row| row["pool_scope"].is_null() && row["window_pool_key"] == "opaque-window-key"));
    assert!(!series.iter().any(|row| row["pool_scope"].is_null()
        && row["plan"] == "anthropic/max_20x"
        && (row["window_pool_key"] == "primary"
            || row["window_pool_key"] == extra_key("primary"))));

    let table_bytes = serde_json::to_vec(&table).unwrap().len();
    let full_bytes = serde_json::to_vec(&full).unwrap().len();
    assert!(
        table_bytes < full_bytes / 2,
        "table {table_bytes} vs full {full_bytes}"
    );
}

fn exchange_json(params: Value, result: &Value) -> Value {
    json!({
        "request": {"method": OP_MULTIPLIER_REPORT, "params": params},
        "reply": {"result": result},
    })
}

fn wire_success(state: &SharedState, params: Value) -> Value {
    let outcome = crate::route_reply::from_dispatch(OP_MULTIPLIER_REPORT, served(state, params));
    match outcome {
        subc_client_rs::HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
        other => panic!("expected success response, got {other:?}"),
    }
}

fn wire_refusal(state: &SharedState, params: Value) -> Value {
    let outcome = crate::route_reply::from_dispatch(OP_MULTIPLIER_REPORT, served(state, params));
    match outcome {
        subc_client_rs::HandlerOutcome::Error { code, message } => {
            serde_json::to_value(ErrorBody::new(code, message)).unwrap()
        }
        other => panic!("expected error response, got {other:?}"),
    }
}

fn json_bytes(value: &Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(value).unwrap();
    bytes.push(b'\n');
    bytes
}

#[test]
fn plans_table_vectors_pin_real_dispatch_and_checksums() {
    const DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/test-vectors/plans-table-v1");
    let export_to = std::env::var_os("ASTROCYTE_EXPORT_PLANS_TABLE_VECTORS").map(|value| {
        let path = PathBuf::from(value);
        assert_ne!(
            path.to_string_lossy(),
            "1",
            "set ASTROCYTE_EXPORT_PLANS_TABLE_VECTORS to a writable output directory"
        );
        std::fs::create_dir_all(&path).unwrap();
        path
    });

    let rich_dir = tempfile::tempdir().unwrap();
    let rich_state = leased_test_state(&rich_dir);
    seed_rich_store(&rich_state);

    let scale_dir = tempfile::tempdir().unwrap();
    let scale_state = leased_test_state(&scale_dir);
    let (scale_from, scale_to) = seed_scale_store(&scale_state);

    let wide_params =
        json!({"from_ms": 0, "to_ms": TABLE_BASE_END + 10 * TABLE_DAY, "view": "table"});
    let wide_table = served(&rich_state, wide_params.clone()).unwrap();
    assert_table_keys(&wide_table);

    let full_params = json!({"from_ms": 0, "to_ms": TABLE_BASE_END + 10 * TABLE_DAY});
    let full_reply = served(&rich_state, full_params.clone()).unwrap();
    assert_eq!(wide_table, project_full_to_table(&full_reply));
    // Omitted view is the untouched full diagnostic, evidence and all.
    assert!(full_reply["latest"].as_array().unwrap().iter().any(|row| {
        row.get("last_eligible").is_some()
            && row.get("accounts_included").is_some()
            && row.get("pool_id").is_some()
    }));
    assert_eq!(
        wire_success(&rich_state, full_params.clone()),
        json!({"result": full_reply})
    );
    assert_eq!(
        wire_success(&rich_state, wide_params.clone()),
        json!({"result": wide_table})
    );

    let narrow_params = table_request(TABLE_BASE_END - TABLE_DAY, TABLE_BASE_END - TABLE_DAY + 1);
    let narrow_table = served(&rich_state, narrow_params.clone()).unwrap();
    assert_eq!(narrow_table["latest"], wide_table["latest"]);
    assert_eq!(
        narrow_table,
        project_full_to_table(&served(
            &rich_state,
            json!({"from_ms": TABLE_BASE_END - TABLE_DAY, "to_ms": TABLE_BASE_END - TABLE_DAY + 1}),
        ).unwrap())
    );
    assert!(
        narrow_table["series"].as_array().unwrap().len()
            < wide_table["series"].as_array().unwrap().len()
    );

    let scale_params = table_request(scale_from, scale_to);
    let scale_table = served(&scale_state, scale_params.clone()).unwrap();
    assert_table_keys(&scale_table);
    assert_eq!(scale_table["latest"].as_array().unwrap().len(), 9);
    assert_eq!(scale_table["series"].as_array().unwrap().len(), 244);
    assert_eq!(
        scale_table,
        project_full_to_table(
            &served(
                &scale_state,
                json!({"from_ms": scale_from, "to_ms": scale_to})
            )
            .unwrap()
        )
    );
    assert!(scale_table["latest"]
        .as_array()
        .unwrap()
        .iter()
        .all(|row| row["window_pool_key"] != extra_key("Archived")));
    assert!(scale_table["series"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["window_pool_key"] == extra_key("Archived")));

    let scale_reply_wire =
        match crate::route_reply::from_dispatch(OP_MULTIPLIER_REPORT, Ok(scale_table.clone())) {
            subc_client_rs::HandlerOutcome::Response(bytes) => bytes,
            other => panic!("expected response, got {other:?}"),
        };
    assert!(
        scale_reply_wire.len() < 60_000,
        "244 points and 9 latest must stay under 60 KB on the wire; got {} bytes",
        scale_reply_wire.len()
    );
    let scale_full_bytes = serde_json::to_vec(
        &served(
            &scale_state,
            json!({"from_ms": scale_from, "to_ms": scale_to}),
        )
        .unwrap(),
    )
    .unwrap()
    .len();
    assert!(
        scale_full_bytes > 4 * scale_reply_wire.len(),
        "fixture must make full diagnostic much larger than the table ({scale_full_bytes} vs {})",
        scale_reply_wire.len()
    );

    let refusal_params = [
        (
            json!({"from_ms": 0, "to_ms": 10, "view": null}),
            "malformed",
        ),
        (
            json!({"from_ms": 0, "to_ms": 10, "view": "full"}),
            "malformed",
        ),
        (
            json!({"from_ms": 0, "to_ms": 10, "view": "diagnostic"}),
            "malformed",
        ),
        (json!({"from_ms": 0, "to_ms": 10, "view": 7}), "malformed"),
        (
            json!({"from_ms": 0, "to_ms": 10, "view": "table", "limit": 100}),
            "malformed",
        ),
        (json!({"from_ms": 0, "view": "table"}), "malformed"),
        (
            json!({"from_ms": 10, "to_ms": 10, "view": "table"}),
            "invalid_range",
        ),
        (
            json!({"from_ms": 20, "to_ms": 10, "view": "table"}),
            "invalid_range",
        ),
        (
            json!({"from_ms": -1, "to_ms": 10, "view": "table"}),
            "invalid_range",
        ),
    ];
    let mut refusal_cases = Vec::new();
    for (params, expected_code) in refusal_params {
        let error = wire_refusal(&rich_state, params.clone());
        assert_eq!(error["code"], expected_code, "{params}");
        refusal_cases.push(json!({
            "request": {"method": OP_MULTIPLIER_REPORT, "params": params},
            "error": error,
        }));
    }

    let mut vectors = BTreeMap::from([
        (
            "table.json".to_owned(),
            json_bytes(&exchange_json(wide_params, &wide_table)),
        ),
        (
            "table-narrow-range.json".to_owned(),
            json_bytes(&exchange_json(narrow_params, &narrow_table)),
        ),
        (
            "full-omitted-view.json".to_owned(),
            json_bytes(&exchange_json(full_params, &full_reply)),
        ),
        (
            "plans-table-244.json".to_owned(),
            json_bytes(&exchange_json(scale_params, &scale_table)),
        ),
        (
            "refusals.json".to_owned(),
            json_bytes(&json!({"cases": refusal_cases})),
        ),
    ]);

    let readme_bytes = std::fs::read(format!("{DIR}/README.md")).unwrap();
    let mut hashes = String::new();
    for (name, bytes) in &vectors {
        use std::fmt::Write;
        writeln!(hashes, "{:x}  {name}", Sha256::digest(bytes)).unwrap();
    }
    use std::fmt::Write;
    writeln!(hashes, "{:x}  README.md", Sha256::digest(&readme_bytes)).unwrap();
    vectors.insert("SHA256SUMS".to_owned(), hashes.into_bytes());

    if let Some(dir) = export_to {
        for (name, bytes) in &vectors {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
    } else {
        for (name, bytes) in &vectors {
            assert_eq!(
                std::fs::read(format!("{DIR}/{name}")).unwrap(),
                *bytes,
                "{name}: pinned bytes differ from live dispatch or checksums"
            );
        }
    }
}
