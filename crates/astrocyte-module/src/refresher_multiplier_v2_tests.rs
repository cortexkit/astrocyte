fn bounded_page(cursor: i64, events: Vec<EventRecordRequest>, pending: bool) -> ExportPage {
    ExportPage {
        cursor: SourceCursor {
            lineage: "fake-opencode:1".into(),
            ordinal: cursor,
        },
        high_water: SourceCursor {
            lineage: "fake-opencode:1".into(),
            ordinal: 2,
        },
        events,
        broca_facts: Vec::new(),
        set_aside: Vec::new(),
        pending_known: 0,
        pending_unknown: pending,
    }
}

struct TwoPageSource {
    late: EventRecordRequest,
}
impl SourceClient for TwoPageSource {
    fn pull(&self, since: Option<SourceCursor>, limit: u32) -> Result<ExportPage, PullError> {
        assert_eq!(limit, 1);
        match since {
            None => Ok(bounded_page(1, Vec::new(), true)),
            Some(cursor) if cursor.ordinal == 1 => {
                Ok(bounded_page(2, vec![self.late.clone()], false))
            }
            _ => Err(PullError::InvalidResponse("unexpected cursor".into())),
        }
    }
}

#[test]
fn v2_bounded_drain_waits_for_older_pending_usage() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    seed_usage(&state);
    let mut wire = crate::wire_map::wire_fixture();
    wire["fact_id"] = json!("late-opencode");
    wire["provider"] = json!("openai");
    wire["model"] = json!("m");
    wire["occurred_at_ms"] = json!(DAY_START - DAY_MS);
    wire["usage"] = json!({"input_tokens": 1000});
    let mut late = crate::wire_map::map_fact(serde_json::from_value(wire).unwrap()).unwrap();
    late.producer = "opencode".into();
    late.producer_lineage = Some("fake-opencode:1".into());
    late.account_ref = Some("acct".into());
    late.charge_basis = astrocyte_core::fact::ChargeBasis::SubscriptionIncluded;
    let source = TwoPageSource { late };
    let mut stage = MultiplierStage::new(Some(fusiform));
    assert_eq!(
        drain_once(&state, &source, "opencode", 1, NOW)
            .unwrap()
            .events_recorded,
        0
    );
    let runtime = || {
        state.with_conn(|conn| conn.query_row("SELECT last_success_ms,pending_unknown FROM source_runtime WHERE source_key='opencode'", [], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))).map_err(|error| error.to_string())).unwrap()
    };
    assert_eq!(runtime(), (NOW, 1));
    stage.tick(&state, false, NOW);
    assert!(!observation_days(&state).contains(&DAY.to_string()));
    assert_eq!(
        drain_once(&state, &source, "opencode", 1, NOW + 60_000)
            .unwrap()
            .events_recorded,
        1
    );
    assert_eq!(runtime(), (NOW + 60_000, 0));
    stage.tick(&state, false, NOW + 60_000);
    assert_eq!(
        current_day_observations(&state),
        [("codex".into(), DAY.into(), 20_000_000)]
    );
}

#[test]
fn v2_maintenance_sweep_does_not_make_provider_day_ineligible() {
    use crate::refresher::opencode_v2_source::tests::consumed_sweep_fixture;

    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    seed_usage_with(&state, false);
    state
        .ordered_write(|tx| {
            for index in 0..40 {
                let id = format!("plan-call-{index}");
                let at =
                    DAY_START - (index % 7 + 1) * DAY_MS + ((index / 7) % 4 * 6 + 3) * 3_600_000;
                tx.execute(
                    "INSERT INTO usage_event
                         (event_id,producer,producer_lineage,producer_ref,occurred_at_ms,
                          recorded_at_ms,provider,model,charge_basis,account_ref)
                     VALUES (?1,'opencode','lineage',?1,?2,?2,'openai','m',
                             'subscription_included','acct')",
                    params![id, at],
                )
                .map_err(|error| error.to_string())?;
                tx.execute(
                    "INSERT INTO measurement
                         (event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                     VALUES ((SELECT event_key FROM usage_event WHERE event_id=?1),
                             'input','token','billed','usage.input',1000,0)",
                    [id],
                )
                .map_err(|error| error.to_string())?;
            }
            Ok(((), true))
        })
        .unwrap();
    let (_store, source) = consumed_sweep_fixture(&state, 500_000, DAY_START);

    let deadline = DAY_START + MULTIPLIER_SOURCE_WAIT_MS;
    let stop = AtomicBool::new(false);
    let mut stage = MultiplierStage::new(Some(fusiform));
    // Finish the seed's overlap check before testing a maintenance-only pass.
    source.require_full_pass();
    for _ in 0..10 {
        assert_eq!(
            source
                .drain(&state, DAY_START + 60_000, &stop)
                .unwrap()
                .recorded,
            0
        );
        if source.full_pass_reached_high_water() {
            break;
        }
    }
    assert!(source.full_pass_reached_high_water());
    let page = source.drain(&state, deadline, &stop).unwrap();
    assert_eq!(page.recorded, 0);
    assert!(!source.full_pass_reached_high_water());
    assert_eq!(page.multiplier_covered_through_ms, Some(deadline));
    stage.tick(&state, false, deadline);
    let report = crate::ops::dispatch(
        &state,
        crate::ops::OP_MULTIPLIER_REPORT,
        json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
    )
    .unwrap();
    assert_eq!(report["series"].as_array().unwrap().len(), 1);
    let row = &report["series"][0];
    assert_eq!(row["api_nanos"], 400_000_000);
    assert!(row["eligibility_reasons"]
        .as_array()
        .unwrap()
        .iter()
        .all(|reason| reason == "source_backlog"));
    assert_eq!(
        (
            &row["routing_eligible"],
            &row["source_backlog"],
            &row["eligibility_reasons"],
        ),
        (&json!(true), &json!([]), &json!([])),
        "an unfinished maintenance sweep must not block an otherwise eligible day"
    );
}

#[test]
fn v2_served_plan_rows_keep_independent_eligible_heads_on_recompute() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    add_vault_plan(&state, "fixture:acct2", Some("acct2"), "pro_100");
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    seed_usage_with(&state, false);
    state.ordered_write(|tx| {
        tx.execute("INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider) SELECT provider,'acct2',pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider FROM window_sample", []).map_err(|error| error.to_string())?;
        for (prefix, account) in [("a", "acct"), ("b", "acct2")] {
          for index in 0..40 {
            let id = format!("{prefix}-{index}");
            tx.execute("INSERT INTO usage_event(event_id,producer,producer_lineage,producer_ref,occurred_at_ms,recorded_at_ms,provider,model,charge_basis,account_ref) VALUES (?1,'opencode','lineage',?1,?2,?2,'openai','m','subscription_included',?3)", params![id, DAY_START - (index % 7 + 1) * DAY_MS + ((index / 7) % 4 * 6 + 3) * 3_600_000, account]).map_err(|error| error.to_string())?;
            tx.execute("INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent) VALUES ((SELECT event_key FROM usage_event WHERE event_id=?1),'input','token','billed','usage.input',1000,0)", [id]).map_err(|error| error.to_string())?;
          }
        }
        Ok(((), true))
    }).unwrap();
    let first = recompute(&state, &fusiform, DAY, Some("codex"), NOW).unwrap();
    let second = recompute(&state, &fusiform, DAY, Some("codex"), NOW + 1).unwrap();
    assert_eq!(first["recomputed"].as_array().unwrap().len(), 2);
    for row in second["recomputed"].as_array().unwrap() {
        let old = first["recomputed"]
            .as_array()
            .unwrap()
            .iter()
            .find(|old| old["plan"] == row["plan"])
            .unwrap();
        assert_eq!(row["supersedes"], old["observation_id"]);
    }
    let report = crate::ops::dispatch(
        &state,
        crate::ops::OP_MULTIPLIER_REPORT,
        json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
    )
    .unwrap();
    assert_eq!(report["series"].as_array().unwrap().len(), 2);
    assert_eq!(report["latest"].as_array().unwrap().len(), 2);
    for row in report["series"].as_array().unwrap() {
        assert_eq!(row["api_nanos"], 400_000_000);
        assert_eq!(row["accounts_included_count"], 1);
        assert_eq!(row["routing_eligible"], true);
        assert!(row["eligibility_reasons"].as_array().unwrap().is_empty());
    }
}

#[test]
fn v2_credential_daily_stage_records_and_serves_the_plan_once() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    add_vault_plan(&state, "apikey:one", None, "pro_20x");
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    state.ordered_write(|tx| {
        tx.execute("DELETE FROM source_runtime", []).map_err(|error| error.to_string())?;
        tx.execute("UPDATE cortexkit_schema_version SET applied_at_unix=0 WHERE namespace='astrocyte' AND version=68", []).map_err(|error| error.to_string())?;
        tx.execute("WITH RECURSIVE minutes(n) AS (VALUES (0) UNION ALL SELECT n+5 FROM minutes WHERE n<10080)
                    INSERT INTO credential_window_sample(provider,credential_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider)
                    SELECT 'credential-pool','apikey:one','primary',(?1 + n*60000)*1000000,n/240.0,10080,'2024-10-10T00:00:00Z','all','openai' FROM minutes", [DAY_START - 7 * DAY_MS]).map_err(|error| error.to_string())?;
        tx.execute("INSERT INTO usage_event (event_id,producer,producer_lineage,producer_ref,occurred_at_ms,recorded_at_ms,provider,model,charge_basis,resolved_credential)
                    VALUES ('e1','opencode','lineage','e1',?1,?1,'openai','m','subscription_included','apikey:one')", [DAY_START - 2 * DAY_MS]).map_err(|error| error.to_string())?;
        tx.execute("INSERT INTO measurement (event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                    VALUES ((SELECT event_key FROM usage_event WHERE event_id='e1'),'input','token','billed','usage.input',1000,0)", []).map_err(|error| error.to_string())?;
        Ok(((), true))
    }).unwrap();
    MultiplierStage::new(Some(fusiform.clone())).tick(&state, false, NOW);
    assert_eq!(current_day_observations(&state).len(), 1);
    MultiplierStage::new(Some(fusiform)).tick(&state, false, NOW + 60_000);
    assert_eq!(current_day_observations(&state).len(), 1);
    let report = crate::ops::dispatch(
        &state,
        crate::ops::OP_MULTIPLIER_REPORT,
        json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
    )
    .unwrap();
    assert_eq!(report["series"].as_array().unwrap().len(), 1);
    let row = &report["series"][0];
    assert_eq!(row["plan"], "openai/pro_20x");
    assert_eq!(row["input_tokens"], 1000);
    assert!(row["api_nanos"].as_i64().unwrap() > 0);
    assert_eq!(row["accounts_included"][0]["credential_ref"], "apikey:one");
    assert!(row["accounts_included"][0].get("account_ref").is_none());
}
