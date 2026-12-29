use super::*;
use subc_client_rs::config::{
    ApplyKind, ConfigAvailability, ConfigLayer, ConfigLayerSnapshot, Layer, RecordedValue,
};
use subc_client_rs::HealthStatus;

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

#[test]
fn charge_basis_stored_config_ignores_retired_key_without_losing_other_settings() {
    use sha2::{Digest, Sha256};

    let directory = tempfile::tempdir().unwrap();
    let state = state::leased_test_state(&directory);
    let active = json!({
        "harness_ingest": {"enabled":true, "exclude":["codex"]},
        "spend_limits": {"overall":{"day_usd":5}, "when_unreachable":"stop"}
    });
    managed_settings::apply(&state, active.clone()).unwrap();
    let expected = state.desired_config();
    let mut retired = serde_json::to_value(&expected).unwrap();
    retired["charge_basis"] = json!({"anthropic": {"oauth": "subscription_included"}});
    let stored_bytes = serde_json::to_vec(&retired).unwrap();
    let stored_hash = format!("{:x}", Sha256::digest(&stored_bytes));
    let mut proposed = active;
    proposed["charge_basis"] = retired["charge_basis"].clone();
    assert!(managed_settings::apply(&state, proposed).is_err());
    drop(state);
    rusqlite::Connection::open(directory.path().join("ledger.db"))
        .unwrap()
        .execute(
            "UPDATE desired_config SET canonical_bytes=?1,content_hash=?2 WHERE id=1",
            rusqlite::params![stored_bytes, stored_hash],
        )
        .unwrap();

    let state = state::leased_test_state(&directory);
    astrocyte_module::hydrate_startup(&state);
    assert_eq!(state.desired_config(), expected);
    crate::ops::dispatch(&state, crate::ops::OP_EVENT_INGEST, json!({
        "producer":"pushed-fixture", "producer_ref":"fresh", "provider":"anthropic",
        "auth_selection":"oauth:anthropic:fixture", "occurred_at_ms":1000, "charge_basis":"metered_api"
    })).unwrap();
    assert_eq!(
        state::charge_basis_decisions(&state),
        json!([{
            "producer":"pushed-fixture", "provider":"anthropic", "sign_in_method":"oauth",
            "producer_basis":"metered_api", "decided_basis":"metered_api",
            "source":"producer"
        }])
    );
}

#[test]
fn managed_config_spend_limits_reload_for_the_next_snapshot_and_survive_restart() {
    use astrocyte_module::config::{AtLimit, LimitAmount, SpendLimits};

    let assert_effective = |limits: &SpendLimits, expected, at_limit| {
        let nanos = |amount: &Option<LimitAmount>| amount.as_ref().map(LimitAmount::nanos);
        assert_eq!(
            [
                nanos(&limits.overall.day),
                nanos(&limits.overall.month),
                nanos(&limits.alfonso_default.day),
                nanos(&limits.alfonso_default.month),
                nanos(&limits.alfonso["agent"].day),
                nanos(&limits.project["project"].day),
                nanos(&limits.sign_in["credential"].month),
            ],
            expected
        );
        assert!(limits.alfonso["agent"].month.is_none());
        assert_eq!(limits.at_limit, at_limit);
    };
    let directory = tempfile::tempdir().unwrap();
    let state = state::leased_test_state(&directory);
    let before = state.desired_config();
    assert_eq!(before.spend_limits, SpendLimits::default());
    let limits = json!({
        "overall": {"day_usd": 0.07, "month_usd": 19.99},
        "alfonso_default": {"day_usd": 0.1_f64 + 0.2, "month_usd": 1_000_000},
        "alfonso": {"agent": {"day_usd": 0}},
        "project": {"project": {"day_usd": 0.001}},
        "sign_in": {"credential": {"month_usd": 19.99}},
        "at_limit": "card"
    });
    let expected = [
        70_000_000,
        19_990_000_000,
        300_000_000,
        1_000_000_000_000_000,
        0,
        0,
        19_990_000_000,
    ]
    .map(Some);
    managed_settings::apply(&state, json!({"spend_limits": limits})).unwrap();
    let applied = state.desired_config();
    assert_effective(&applied.spend_limits, expected, AtLimit::Card);
    let canonical_bytes = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT canonical_bytes FROM desired_config WHERE id=1",
                [],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let canonical: Value = serde_json::from_slice(&canonical_bytes).unwrap();
    assert_eq!(canonical["spend_limits"], limits);
    drop(state);

    let state = state::leased_test_state(&directory);
    astrocyte_module::hydrate_startup(&state);
    assert_effective(
        &state.desired_config().spend_limits,
        expected,
        AtLimit::Card,
    );

    managed_settings::apply(
        &state,
        json!({"spend_limits": {
            "overall": {"day_usd": 1_000_000, "month_usd": 0},
            "alfonso_default": {"day_usd": 0.001, "month_usd": 0.1_f64 + 0.2},
            "alfonso": {"agent": {"day_usd": 19.99}},
            "project": {"project": {"day_usd": 0.07}},
            "sign_in": {"credential": {"month_usd": 0}}
        }}),
    )
    .unwrap();
    assert_effective(
        &state.desired_config().spend_limits,
        [
            1_000_000_000_000_000,
            0,
            0,
            300_000_000,
            19_990_000_000,
            70_000_000,
            0,
        ]
        .map(Some),
        AtLimit::Refuse,
    );
    managed_settings::apply(&state, json!({})).unwrap();
    assert_eq!(state.desired_config(), before);
}

#[tokio::test]
async fn managed_config_spend_limits_review_reports_a_live_user_change() {
    let handler = handler();
    let base = view(json!({"harness_ingest": {"enabled": true, "exclude": []}}));
    let reply = handler
        .config_review(ConfigReviewRequest::new(
            base.generation,
            vec![ConfigLayerSnapshot::file(
                DEFAULT_MODULE_ID,
                ConfigLayer::User,
                "never-read-this-file.jsonc",
                Some(br#"{"spend_limits":{"project":{"project":{"day_usd":0.001}}}}"#.to_vec()),
            )],
            Some(base),
        ))
        .await;
    assert!(reply.refusals.is_empty(), "{:?}", reply.refusals);
    let [field] = reply.fields.as_slice() else {
        panic!("expected one spend limits change: {:?}", reply.fields);
    };
    let default = json!({"overall": {}, "alfonso_default": {}, "alfonso": {}, "project": {}, "sign_in": {},
        "at_limit": "refuse", "when_unreachable": "keep_going"});
    let mut candidate = default.clone();
    candidate["project"] = json!({"project": {"day_usd": 0.001}});
    let mut expected = subc_client_rs::config::FieldChange::new(
        DEFAULT_MODULE_ID,
        "/spend_limits",
        RecordedValue::new(default),
        RecordedValue::new(candidate),
        ApplyKind::Live,
    );
    expected.new_source = Layer::User;
    assert_eq!(*field, expected);
    assert!(handler
        .state
        .desired_config()
        .spend_limits
        .project
        .is_empty());
}

/// A review in the shape of the daemon's own sample `fleet-layer.review.request`:
/// the document for all computers first, without a path, then this computer's.
fn review_with_fleet_layer(fleet: &Value, user: &Value) -> ConfigReviewRequest {
    use base64::Engine as _;
    use sha2::{Digest as _, Sha256};
    let layer = |name: &str, document: &Value| {
        let bytes = serde_json::to_vec(document).unwrap();
        json!({"module_id": DEFAULT_MODULE_ID, "layer": name,
            "bytes": base64::engine::general_purpose::STANDARD.encode(&bytes),
            "digest": format!("sha256:{:x}", Sha256::digest(&bytes))})
    };
    let mut own = layer("user", user);
    own["path"] = json!("never-read-this-file.jsonc");
    let base = json!({"generation": 2, "status": "active",
        "effective": {"harness_ingest": {"enabled": true, "exclude": []}, "spend_limits": {
            "overall": {"day_usd": 10}, "alfonso_default": {}, "alfonso": {}, "project": {},
            "sign_in": {}, "at_limit": "refuse", "when_unreachable": "keep_going"}},
        "sources": {"": "default", "/spend_limits/overall/day_usd": "fleet"},
        "layers": [layer("fleet", fleet)]});
    serde_json::from_value(
        json!({"op": "config.review", "base_generation": 2, "base": base,
        "layers": [layer("fleet", fleet), own]}),
    )
    .unwrap()
}

/// Once a limit for all computers exists, every review carries it. Changing
/// another setting of this computer, or giving it a limit of its own, must
/// still be possible.
#[tokio::test]
async fn managed_config_review_accepts_own_settings_beside_a_limit_for_all_computers() {
    let handler = handler();
    let shared = json!({"spend_limits": {"overall": {"day_usd": 10}}});
    for (own, day_usd) in [
        (json!({"spend_limits": {"at_limit": "card"}}), json!(10)),
        (
            json!({"spend_limits": {"overall": {"day_usd": 4}}}),
            json!(4),
        ),
    ] {
        let reply = handler
            .config_review(review_with_fleet_layer(&shared, &own))
            .await;
        assert!(reply.refusals.is_empty(), "{own}: {:?}", reply.refusals);
        let [field] = reply.fields.as_slice() else {
            panic!("{own}: expected one change: {:?}", reply.fields);
        };
        assert_eq!(field.path, "/spend_limits");
        assert_eq!(field.old_source, Layer::Fleet, "{own}");
        assert_eq!(field.new_source, Layer::User, "{own}");
        let new = serde_json::to_value(&field.new).unwrap();
        assert_eq!(new["value"]["overall"]["day_usd"], day_usd, "{own}: {new}");
    }

    let reply = handler
        .config_review(review_with_fleet_layer(&shared, &json!({})))
        .await;
    assert!(reply.refusals.is_empty(), "{:?}", reply.refusals);
    assert!(
        reply.fields.is_empty(),
        "nothing changed: {:?}",
        reply.fields
    );

    // Which local apps are read is each computer's own choice.
    let reply = handler
        .config_review(review_with_fleet_layer(
            &json!({"harness_ingest": {"enabled": false}}),
            &json!({}),
        ))
        .await;
    assert_eq!(reply.refusals.len(), 1);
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
async fn budget_limits_known_requires_a_complete_view_on_each_connection() {
    let handler = handler();
    let check = |expected: &str| {
        let reply = ops::budget_verdict_for_module(
            &handler.state,
            &json!({"kind":"search","request_id":"probe","est_cost_nanos":1}),
            "plexus",
            ops::VerdictFormat {
                limits_known: true,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(reply, json!({"decision":"allow","limits":expected}));
    };
    check("set");
    let active = view(json!({}));
    for complete in [
        ConfigState::Unstamped(active.clone()),
        ConfigState::Pending(active.clone()),
        ConfigState::Active(active.clone()),
    ] {
        handler.config_apply(active.clone()).await.unwrap();
        check("set");
        handler.on_config_state(complete).await;
        check("none");
        let ack = serde_json::from_slice(&crate::tests::hello_ack().body).unwrap();
        handler.on_hello_ack(&ack).await;
        check("set");
    }
    handler.config_apply(active.clone()).await.unwrap();
    handler
        .on_config_state(ConfigState::Active(active.clone()))
        .await;
    check("none");
    let reasons = handler
        .config_apply(view(json!({"invalid":true})))
        .await
        .unwrap_err();
    check("set");
    handler.config_apply(active.clone()).await.unwrap();
    // Another request can run between the fallback and the final failure.
    handler
        .on_config_state(ConfigState::Active(active.clone()))
        .await;
    check("set");
    handler
        .on_config_state(ConfigState::Failed {
            view: ConfigAvailability::LastView(active.clone()),
            reasons,
        })
        .await;
    check("set");
    handler.config_apply(active.clone()).await.unwrap();
    handler
        .on_config_state(ConfigState::Active(active.clone()))
        .await;
    check("none");
    handler
        .on_config_error(subc_client_rs::config::ConfigError::Protocol(
            "no view".into(),
        ))
        .await;
    check("set");
    let last = ConfigAvailability::LastView(active.clone());
    for unavailable in [
        ConfigState::ConfigGated {
            view: last.clone(),
            refusal: subc_protocol::ErrorBody::new("config_gated", "gated"),
        },
        ConfigState::AnchorPending {
            view: last.clone(),
            refusal: subc_protocol::ErrorBody::new("anchor_pending", "pending"),
        },
        ConfigState::NotDeliveryTarget {
            view: last,
            refusal: subc_protocol::ErrorBody::new("not_delivery_target", "replaced"),
        },
    ] {
        handler.config_apply(active.clone()).await.unwrap();
        handler
            .on_config_state(ConfigState::Active(active.clone()))
            .await;
        check("none");
        handler.on_config_state(unavailable).await;
        check("set");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn budget_limits_known_reports_all_scopes_for_the_kind_not_just_this_request() {
    let handler = handler();
    for (limits, ordinary, media) in [
        (json!({}), "none", "none"),
        (
            json!({"time_zone":"Europe/Madrid","at_limit":"card","when_unreachable":"stop"}),
            "none",
            "none",
        ),
        (
            json!({"sign_in":{"empty":{}},"project":{"other":{}},"alfonso":{"unlimited":{}}}),
            "none",
            "none",
        ),
        (json!({"sign_in":{"other":{"day_usd":0}}}), "set", "set"),
        (json!({"alfonso_default":{"month_usd":1}}), "set", "set"),
        (json!({"alfonso":{"other":{"day_usd":2}}}), "set", "set"),
        (json!({"project":{"other":{"month_usd":3}}}), "set", "set"),
        (json!({"overall":{"day_usd":4}}), "set", "set"),
        (
            json!({"media":[{"id":"ask","kind":"video","scope":{"overall":true},"mode":"ask"}]}),
            "none",
            "set",
        ),
        (
            json!({"media":[{"id":"zero","kind":"all","scope":{"project":"other"},"mode":{"period":"month","limit":0}}]}),
            "none",
            "set",
        ),
    ] {
        let next = view(json!({"spend_limits":limits}));
        handler.config_apply(next.clone()).await.unwrap();
        handler.on_config_state(ConfigState::Active(next)).await;
        astrocyte_module::hydrate_startup(&handler.state);
        for kind in ["model", "search", "connector", "embedding", "media"] {
            let expected = if kind == "media" { media } else { ordinary };
            let reply = ops::budget_verdict_for_module(
                &handler.state,
                &json!({"kind":kind,"request_id":format!("probe-{kind}"),"est_cost_nanos":0}),
                "fixture",
                ops::VerdictFormat {
                    limits_known: true,
                    ..Default::default()
                },
            )
            .unwrap();
            assert_eq!(reply["decision"], "allow", "{kind}: {limits}: {reply}");
            assert_eq!(reply["limits"], expected, "{kind}: {limits}: {reply}");
        }
    }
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
    let answer = handler.health_answer().await;
    assert_eq!(answer.report(), &health);
    assert_eq!(
        answer.causes().unwrap().first().code,
        "settings_not_applied"
    );
    let wire = serde_json::to_value(answer).unwrap();
    assert_eq!(wire["op"], "health.check");
    assert_eq!(wire["causes"][0]["code"], "settings_not_applied");
    assert!(wire["summary"].is_string());
    assert_eq!(wire["metrics"]["degradedReason"], wire["detail"]);
    assert!(!wire["causes"].to_string().contains("poll_interval_secs"));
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
            br#"{"harness_ingest":{"enabled":false,"exclude":["not-a-source"]}}"#,
            Some(previous),
        ))
        .await;
    assert!(refused.fields.is_empty());
    assert_eq!(refused.refusals.len(), 1);
    assert_eq!(refused.refusals[0].paths, ["/harness_ingest/exclude"]);
    assert!(refused.refusals[0].reasons[0].contains("unknown producer"));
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
