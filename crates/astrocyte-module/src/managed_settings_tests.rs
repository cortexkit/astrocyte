use super::*;
use subc_client_rs::config::{
    ApplyKind, ConfigAvailability, ConfigLayer, ConfigLayerSnapshot, Layer, RecordedValue,
};

fn handler() -> AstrocyteHandler {
    AstrocyteHandler {
        module_id: DEFAULT_MODULE_ID.into(),
        state: Arc::new(state::test_state()),
        routes: RouteBinds::default(),
        connection_end: Arc::new(Mutex::new(None)),
        subscriptions_stopping: tokio::sync::watch::Sender::new(false),
        shutdown: None,
        confirmation_required: false,
    }
}

fn view(effective: Value) -> ConfigView {
    serde_json::from_value(json!({
        "generation": 41,
        "effective": effective,
        "sources": {},
        "layers": [],
        "status": "active"
    }))
    .unwrap()
}

fn stored_settings(handler: &AstrocyteHandler) -> (i64, i64, String) {
    handler
        .state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT generation,poll_interval_secs,harness_ingest FROM desired_config WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn managed_config_apply_commits_and_updates_live_exclusion() {
    let handler = handler();
    assert!(handler
        .state
        .desired_config()
        .harness_ingest
        .ingests("codex"));
    let desired = view(json!({"harness_ingest": {"enabled": true, "exclude": ["codex"]}}));
    handler.config_apply(desired.clone()).await.unwrap();

    let (generation, poll_secs, ingest) = stored_settings(&handler);
    assert_eq!(generation, 1);
    assert_eq!(poll_secs, 30);
    assert_eq!(
        serde_json::from_str::<Value>(&ingest).unwrap(),
        desired.effective["harness_ingest"]
    );
    let live = handler.state.desired_config();
    assert!(!live.harness_ingest.ingests("codex"));
    assert!(live.harness_ingest.ingests("pi"));

    handler.config_apply(desired).await.unwrap();
    assert_eq!(
        stored_settings(&handler).0,
        1,
        "same content must not advance the generation"
    );
    handler
        .config_apply(view(
            json!({"harness_ingest": {"enabled": true, "exclude": []}}),
        ))
        .await
        .unwrap();
    assert_eq!(stored_settings(&handler).0, 2);
    assert!(handler
        .state
        .desired_config()
        .harness_ingest
        .ingests("codex"));
}

#[tokio::test(flavor = "multi_thread")]
async fn managed_config_apply_nacks_bad_views_without_replacing_the_generation() {
    let handler = handler();
    let good = view(json!({"harness_ingest": {"enabled": true, "exclude": ["codex"]}}));
    handler.config_apply(good.clone()).await.unwrap();
    let accepted = stored_settings(&handler);
    for (invalid, expected) in [
        (
            json!({"unknown": true, "harness_ingest": {"enabled": true, "exclude": []}}),
            "unknown member",
        ),
        (
            json!({"harness_ingest": {"enabled": true, "exclude": ["not-a-source"]}}),
            "unknown producer",
        ),
        (
            json!({"poll_interval_secs": 5, "harness_ingest": {"enabled": true, "exclude": []}}),
            "poll_interval_secs",
        ),
        (
            json!({"harness_ingest": {"enabled": false, "exclude": ["codex"]}}),
            "exclude is not empty",
        ),
    ] {
        let reasons = handler.config_apply(view(invalid)).await.unwrap_err();
        assert!(
            reasons.iter().any(|reason| reason.contains(expected)),
            "{reasons:?}"
        );
        assert_eq!(stored_settings(&handler), accepted);
        assert!(!handler
            .state
            .desired_config()
            .harness_ingest
            .ingests("codex"));
        let health = handler.health().await;
        assert_eq!(health.status, HealthStatus::Degraded);
        assert!(health.detail.unwrap().contains(expected));
    }

    handler.config_apply(good).await.unwrap();
    assert_eq!(stored_settings(&handler), accepted);
    assert!(!handler
        .health()
        .await
        .detail
        .unwrap_or_default()
        .contains("exclude is not empty"));
}

#[tokio::test(flavor = "multi_thread")]
async fn managed_config_initial_nack_stays_degraded_after_active_view_recovery() {
    let handler = handler();
    let active = view(json!({"harness_ingest": {"enabled": true, "exclude": ["codex"]}}));
    let refused = view(json!({"poll_interval_secs": 5}));
    let reasons = handler.config_apply(refused).await.unwrap_err();
    handler.config_apply(active.clone()).await.unwrap();
    handler
        .on_config_state(ConfigState::Failed {
            view: ConfigAvailability::LastView(active),
            reasons,
        })
        .await;

    assert_eq!(stored_settings(&handler).0, 1);
    assert!(!handler
        .state
        .desired_config()
        .harness_ingest
        .ingests("codex"));
    let health = handler.health().await;
    assert_eq!(health.status, HealthStatus::Degraded);
    assert!(health.detail.unwrap().contains("poll_interval_secs"));
}

#[tokio::test]
async fn managed_config_review_uses_snapshots_and_the_approved_base_without_applying() {
    let handler = handler();
    let request = |bytes: &[u8], base: Option<ConfigView>| {
        ConfigReviewRequest::new(
            base.as_ref().map_or(0, |view| view.generation),
            vec![ConfigLayerSnapshot::file(
                DEFAULT_MODULE_ID,
                ConfigLayer::User,
                "never-read-this-file.jsonc",
                Some(bytes.to_vec()),
            )],
            base,
        )
    };
    let mut previous = view(json!({"harness_ingest": {"enabled": true, "exclude": []}}));
    previous
        .sources
        .insert("/harness_ingest/exclude".into(), Layer::Default);
    let reply = handler
        .config_review(request(
            br#"{"harness_ingest":{/* from the immutable snapshot */"exclude":["codex"]}}"#,
            Some(previous.clone()),
        ))
        .await;
    assert!(reply.refusals.is_empty(), "{:?}", reply.refusals);
    assert_eq!(reply.fields.len(), 1);
    let mut expected = subc_client_rs::config::FieldChange::new(
        DEFAULT_MODULE_ID,
        "/harness_ingest/exclude",
        RecordedValue::new(json!([])),
        RecordedValue::new(json!(["codex"])),
        ApplyKind::Live,
    );
    expected.new_source = Layer::User;
    assert_eq!(reply.fields[0], expected);
    assert!(handler
        .state
        .desired_config()
        .harness_ingest
        .ingests("codex"));

    let refused = handler
        .config_review(request(
            br#"{"harness_ingest":{"enabled":false,"exclude":["codex"]}}"#,
            Some(previous),
        ))
        .await;
    assert!(refused.fields.is_empty());
    assert_eq!(refused.refusals.len(), 1);
    assert_eq!(
        refused.refusals[0].paths,
        ["/harness_ingest/enabled", "/harness_ingest/exclude"]
    );
    assert!(refused.refusals[0].reasons[0].contains("exclude is not empty"));
    assert_eq!(
        handler
            .state
            .with_conn(|conn| conn
                .query_row(
                    "SELECT generation FROM desired_config WHERE id=1",
                    [],
                    |row| row.get::<_, i64>(0)
                )
                .map_err(|error| error.to_string()))
            .unwrap(),
        0
    );
}

#[test]
fn managed_config_startup_uses_defaults_or_the_stored_generation_without_delivery() {
    let directory = tempfile::tempdir().unwrap();
    let state = state::leased_test_state(&directory);
    astrocyte_module::hydrate_startup(&state);
    assert!(state.desired_config().harness_ingest.ingests("codex"));
    assert_eq!(state.desired_config().poll_interval_secs, 30);
    let stored_cadence = |state: &SharedState| {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT generation, poll_interval_secs FROM desired_config WHERE id=1",
                    [],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    };
    assert_eq!(stored_cadence(&state).0, 0);
    managed_settings::apply(
        &state,
        json!({"harness_ingest": {"enabled": true, "exclude": ["codex"]}}),
    )
    .unwrap();
    state
        .with_conn(|conn| {
            conn.execute(
                "UPDATE desired_config SET poll_interval_secs=45 WHERE id=1",
                [],
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    drop(state);

    let state = state::leased_test_state(&directory);
    astrocyte_module::hydrate_startup(&state);
    assert!(!state.desired_config().harness_ingest.ingests("codex"));
    assert_eq!(state.desired_config().poll_interval_secs, 30);
    assert_eq!(stored_cadence(&state), (1, 45));
}
