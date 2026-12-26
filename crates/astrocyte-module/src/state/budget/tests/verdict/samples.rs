use super::*;

const DAY_ONE: i64 = 1_767_268_800_000;

fn wire_sample(name: &str, body: &Value) {
    let file = format!("{name}.json");
    let bytes = format!("{}\n", serde_json::to_string_pretty(body).unwrap());
    if let Some(output) = std::env::var_os("ASTROCYTE_WRITE_BUDGET_OWNER_VECTORS") {
        let output = std::path::PathBuf::from(output);
        std::fs::create_dir_all(&output).unwrap();
        std::fs::write(output.join(file), bytes).unwrap();
        return;
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors");
    let path = root.join("budget-owner-v1.5").join(&file);
    assert_eq!(
        std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display())),
        bytes.as_bytes(),
        "{name}"
    );
    // The operation and stream frames did not change in v1.5.
    assert_eq!(
        std::fs::read(root.join("budget-owner-v1.4").join(&file)).unwrap(),
        bytes.as_bytes(),
        "{name} (budget-owner-v1.4)"
    );
    // The v1 and v1.3 pins predate the explicit empty `media` member on
    // status replies (replacement set: budget-owner-v1.4). Those folders stay
    // byte-identical, so only that member is ignored below.
    for legacy in ["budget-owner-v1", "budget-owner-v1.3"] {
        let pinned = std::fs::read(root.join(legacy).join(&file)).unwrap();
        if pinned == bytes.as_bytes() {
            continue;
        }
        if body.get("result").and_then(|result| result.get("media")) == Some(&json!([])) {
            let expected: Value = serde_json::from_slice(&pinned).unwrap();
            let mut stripped = body.clone();
            stripped["result"].as_object_mut().unwrap().remove("media");
            assert_eq!(&stripped, &expected, "{name} ({legacy})");
        } else {
            assert_eq!(pinned, bytes.as_bytes(), "{name} ({legacy})");
        }
    }
}

fn sample_request(name: &str, method: &str, params: &Value) {
    wire_sample(
        &format!("{name}.request"),
        &json!({"method":method,"params":params}),
    );
}

fn sample_reply(name: &str, value: &Value) {
    let mut legacy = value.clone();
    crate::state::budget::legacy_verdict(&mut legacy);
    wire_sample(&format!("{name}.reply"), &json!({"result":legacy}));
}

fn sample_hold(name: &str, reply: &Value, id: &str) {
    hold(reply);
    let mut synthetic = reply.clone();
    synthetic["hold_id"] = json!(id);
    sample_reply(name, &synthetic);
}

#[tokio::test]
async fn budget_owner_v1_samples_round_trip_through_dispatch() {
    let state = test_state();
    let invoke = |name, method, params: Value, now| {
        sample_request(name, method, &params);
        dispatch_with_clock(&state, method, params, || now).unwrap()
    };

    let mut run = request("example-run", 7);
    run["agent_id"] = json!("example-alfonso");
    run["project_id"] = json!("example-project");
    run["credential_id"] = json!("example-sign-in");
    let allow = invoke("allow-no-hold", OP_VERDICT, run.clone(), DAY_ONE);
    assert_eq!(allow, json!({"decision":"allow"}));
    sample_reply("allow-no-hold", &allow);

    let settings = |day_usd, mode| {
        json!({
            "overall":{"day_usd":day_usd,"month_usd":30}, "at_limit":mode,
            "alfonso_default":{"day_usd":20}, "alfonso":{"example-alfonso":{"month_usd":25}}
        })
    };
    limits(&state, settings(10, "refuse"));
    let zero = invoke(
        "zero-estimate",
        OP_VERDICT,
        request("example-zero-run", 0),
        DAY_ONE,
    );
    sample_hold("zero-estimate", &zero, "example-zero-hold");
    state.reconcile_budget_at(DAY_ONE, zone("UTC"));
    let placed = invoke("retry-no-hold", OP_VERDICT, run.clone(), DAY_ONE);
    let hold_id = hold(&placed);
    sample_hold("retry-no-hold", &placed, "example-hold");
    let repeated = invoke("repeat-allow", OP_VERDICT, run, DAY_ONE + 1_000);
    assert_eq!(repeated, placed);
    sample_hold("repeat-allow", &repeated, "example-hold");

    let first_status = invoke(
        "status-day-one",
        "spend.limits.status",
        json!({}),
        DAY_ONE + 1_000,
    );
    assert_eq!(
        first_status["overall"]["day"]["held_nanos"],
        7_000_000_000_u64
    );
    assert_eq!(first_status["overall"]["day"]["reached"], false);

    let send_to_hold = |name, method, mut params: Value, now| {
        sample_request(name, method, &params);
        assert_eq!(params["hold_id"], "example-hold");
        params["hold_id"] = json!(hold_id);
        dispatch_with_clock(&state, method, params, || now).unwrap()
    };
    let step = extension("example-step-two", 2, "example-hold");
    let extended = send_to_hold("extend", OP_VERDICT, step.clone(), DAY_ONE + 2_000);
    assert_eq!(hold(&extended), hold_id);
    sample_hold("extend", &extended, "example-hold");
    let repeated = send_to_hold("repeat-extension", OP_VERDICT, step, DAY_ONE + 3_000);
    assert_eq!(repeated, extended);
    sample_hold("repeat-extension", &repeated, "example-hold");

    let over = request("example-refused", 2);
    let refused = invoke("refuse", OP_VERDICT, over.clone(), DAY_ONE + 4_000);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["spent_nanos"], 9_000_000_000_u64);
    sample_reply("refuse", &refused);

    limits(&state, settings(11, "card"));
    state.0.budget.published.write().unwrap().card_capabilities =
        Some(cards::Capabilities::default());
    let mut challenge = request("example-challenge", 3);
    challenge["agent_id"] = json!("example-alfonso");
    challenge["project_id"] = json!("example-project");
    let pending = invoke("pending", OP_VERDICT, challenge.clone(), DAY_ONE + 5_000);
    let pending_retry = invoke("repeat-pending", OP_VERDICT, challenge, DAY_ONE + 6_000);
    assert_eq!(pending["decision"], "pending");
    assert_eq!(pending, pending_retry);
    let card_id = pending["card_id"].as_str().unwrap();
    let mut synthetic_pending = pending.clone();
    synthetic_pending["card_id"] = json!("example-card");
    sample_reply("pending", &synthetic_pending);
    sample_reply("repeat-pending", &synthetic_pending);

    assert!(state.flush_budget_mirror().unwrap());
    let mut crossed = invoke(
        "status-crossed",
        "spend.limits.status",
        json!({}),
        DAY_ONE + 7_000,
    );
    assert_eq!(crossed["overall"]["day"]["reached"], true);
    assert!(
        crossed["status_revision"].as_u64().unwrap()
            > first_status["status_revision"].as_u64().unwrap()
    );
    let mut first_status = first_status;
    first_status["status_revision"] = json!(DAY_ONE + 1_000);
    sample_reply("status-day-one", &before_fleet_status(first_status));
    crossed["status_revision"] = json!(DAY_ONE + 7_000);
    sample_reply("status-crossed", &before_fleet_status(crossed));

    let mut events = invoke(
        "events",
        "spend.limits.events",
        json!({"after":"c0","limit":10}),
        DAY_ONE + 7_000,
    );
    assert_eq!(events["rows"].as_array().unwrap().len(), 2);
    assert_eq!(events["rows"][1]["card_id"], card_id);
    events["rows"][1]["card_id"] = json!("example-card");
    sample_reply("events", &events);
    watch_sample(&state, &events["through"]).await;

    let release_at = DAY_ONE + 8_000;
    let released = send_to_hold(
        "release",
        OP_BUDGET_RELEASE,
        json!({"hold_id":"example-hold"}),
        release_at,
    );
    assert_eq!(released["released"], true);
    sample_reply("release", &released);
    let now = release_at + 2 * 60_000;
    let retried = invoke("retry-refuse", OP_VERDICT, over, now);
    assert_ne!(hold(&retried), hold_id);
    sample_hold("retry-refuse", &retried, "example-fresh-hold");

    let mut push = invoke(
        "pushed-report",
        OP_EVENT_INGEST,
        json!({
            "producer":"example-spender", "producer_ref":"example-call", "charge_basis":"metered_api",
            "occurred_at_ms":now, "provider":"example-provider", "model":"example-model",
            "budget_request_id":"example-refused", "owner":{"agent_id":"example-alfonso","project_id":"example-project"},
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"example-meter",
                "quantity_units":12,"quantity_exponent":0}]
        }),
        now,
    );
    assert_eq!(push["disposition"], "recorded");
    let event_id = push["event_id"].as_str().unwrap();
    let link: (String, String, String) = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT l.request_id, s.agent_id, s.project_id FROM usage_event e
                 JOIN budget_event_link l ON l.event_id=e.event_key
                 JOIN budget_event_stamp s ON s.event_id=e.event_key WHERE e.event_id=?1",
                [event_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(
        link,
        (
            "example-refused".into(),
            "example-alfonso".into(),
            "example-project".into()
        )
    );
    push["event_id"] = json!("example-event");
    sample_reply("pushed-report", &push);
}

fn before_fleet_status(mut status: Value) -> Value {
    // Keep the published budget-owner-v1 bytes unchanged while checking that
    // consumers of its original members still see the same local-only values.
    // The full current reply is pinned separately in budget-fleet-v1.2.
    let root = status.as_object_mut().unwrap();
    for member in ["computers", "synced_at_ms", "when_unreachable"] {
        root.remove(member);
    }
    let trim_row = |row: &mut Value| {
        for period in ["day", "month"] {
            row[period].as_object_mut().unwrap().remove("by_computer");
        }
    };
    trim_row(root.get_mut("overall").unwrap());
    for scope in ["alfonso", "project", "sign_in"] {
        for row in root
            .get_mut(scope)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .values_mut()
        {
            trim_row(row);
        }
    }
    status
}

async fn watch_sample(state: &SharedState, through: &Value) {
    use crate::step_feed::NoticeSink;
    use tokio::sync::watch;

    #[derive(Default)]
    struct FirstFrame(std::sync::Mutex<Option<Value>>);

    #[subc_client_rs::async_trait]
    impl NoticeSink for FirstFrame {
        async fn emit(&self, bytes: Vec<u8>) -> Result<(), String> {
            *self.0.lock().unwrap() = Some(serde_json::from_slice(&bytes).unwrap());
            Err("the fixture only needs the first frame".into())
        }

        async fn ended(&self) {
            std::future::pending().await
        }
    }

    let sink = FirstFrame::default();
    let (_stopping, stop) = watch::channel(false);
    let params = json!({});
    sample_request("subscribe", "spend.limits.subscribe", &params);
    let outcome = tokio::time::timeout(
        HANG_GUARD,
        crate::spend_limits_feed::subscribe(state, params, &sink, stop),
    )
    .await
    .unwrap();
    assert!(matches!(outcome, subc_client_rs::HandlerOutcome::Streamed));
    let mut frame = sink.0.into_inner().unwrap().unwrap();
    assert_eq!(frame["events_cursor"], *through);
    assert!(frame["status_revision"].is_u64());
    frame["status_revision"] = json!(DAY_ONE + 7_000);
    wire_sample("subscribe.notice", &frame);
}
