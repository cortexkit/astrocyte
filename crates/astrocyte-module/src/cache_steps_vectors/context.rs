use crate::ops::{dispatch, OP_STEPS_CONTEXT, OP_STEPS_READ};
use crate::state::test_state;
use crate::step_feed::{record_steps_with_runner_for_test, TestStep};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const NOW: i64 = 4_000_000_000_000;

#[test]
fn context_wire_walk_keeps_the_opening_position_and_replaces_the_live_step() {
    let state = test_state();
    state.step_feed().set_now_for_test(NOW);
    let record = |id, time, cached, runner| {
        let step = TestStep {
            occurred_at_ms: time,
            cache_read: cached,
            ..TestStep::now("chat", id)
        };
        record_steps_with_runner_for_test(&state, "pi", &[step], false, runner).unwrap();
    };
    let hosted = Some("thalamus");
    record("first", NOW - 200_000_000, 10, hosted);
    record("outside", NOW - 300, 400, None);
    record("second", NOW - 200, 80, hosted);
    let names = cortexkit_bus_naming::AccountNames::derive("box_feed").unwrap();
    let (subject, body) =
        crate::runner_steps::test_event(&names, "full", "thalamus-harness", |body| {
            body["session"] = json!("chat");
            body["harness_step_ref"] = json!("third");
            body["started_at_ms"] = json!(NOW - 100);
            body["finished_at_ms"] = json!(NOW);
        });
    crate::runner_steps::admit(&state, &subject, &body);

    let mut cases = Vec::new();
    let mut ask = |method, params: Value| {
        let result = dispatch(&state, method, params.clone()).unwrap();
        cases.push(json!({"request":{"method":method,"params":params},"reply":{"result":result}}));
        result
    };
    let params = json!({"harness":"pi","session":"chat","limit":2});
    let opening = ask(OP_STEPS_CONTEXT, params.clone());
    assert_eq!(opening["earlier_steps"], true);
    assert_eq!(opening["undated_steps"], 0);
    assert_eq!(opening["origin"], "cortexkit");
    assert_eq!(opening["steps"].as_array().unwrap().len(), 2);
    let recorded = &opening["steps"][0];
    assert_eq!(recorded["step_ref"], "second");
    assert!(recorded["cursor"].is_i64());
    let live = &opening["steps"][1];
    assert_eq!(live["step_ref"], "third");
    assert_eq!(live["prompt"], 180);
    assert!(live.get("cursor").is_none());
    assert!(live.get("model").is_none());
    assert!(opening["next"].is_string());

    // A new step arrives after the opening page. Fetching older steps
    // must not advance the live position past that step.
    record("fourth", NOW - 10, 100, hosted);
    let before = json!({"harness":"pi", "session":"chat", "before":opening["next"], "limit":500});
    let older = ask(OP_STEPS_CONTEXT, before.clone());
    assert_eq!(older["steps"].as_array().unwrap().len(), 1);
    assert_eq!(older["steps"][0]["step_ref"], "first");
    assert_eq!(older["earlier_steps"], false);
    assert!(older.get("next").is_none());
    assert_ne!(opening["through"], older["through"]);
    // The correction replaces the live anchor. The next older-page read
    // needs a new position, but the live feed can still supply both changes.
    record("third", NOW - 90, 90, hosted);
    assert_eq!(
        dispatch(&state, OP_STEPS_CONTEXT, before).unwrap_err().0,
        "cursor_expired"
    );
    let delta = ask(
        OP_STEPS_READ,
        json!({"harness":"pi", "session":"chat", "after":opening["through"]}),
    );
    let changes = delta["rows"].as_array().unwrap();
    assert!(changes.iter().any(|row| row["step_ref"] == "fourth"));
    let correction = changes
        .iter()
        .find(|row| row["step_ref"] == "third")
        .unwrap();
    assert_eq!(correction["prompt"], 100);
    let refreshed = ask(OP_STEPS_CONTEXT, json!({"harness":"pi","session":"chat"}));
    assert_eq!(refreshed["through"], delta["through"]);
    assert_eq!(refreshed["earlier_steps"], false);
    assert_eq!(refreshed["steps"].as_array().unwrap().len(), 4);
    assert_eq!(refreshed["steps"][2]["step_ref"], "third");
    assert!(refreshed["steps"][2]["cursor"].is_i64());
    assert_eq!(refreshed["steps"][2]["prompt"], 100);
    let outside = ask(
        OP_STEPS_CONTEXT,
        json!({"harness":"pi","session":"chat","origin":"unmanaged"}),
    );
    assert_eq!(outside["steps"].as_array().unwrap().len(), 1);
    assert_eq!(outside["steps"][0]["step_ref"], "outside");
    let quiet = ask(OP_STEPS_CONTEXT, json!({"harness":"pi","session":"quiet"}));
    assert_eq!(quiet["through"], delta["through"]);
    assert_eq!(quiet["steps"], json!([]));

    // Two attempts with no prompt of their own must not clear the last
    // known context size or count the earlier estimate as another attempt.
    for (vector, id, ago) in [
        ("stopped_crash_input_estimated", "stopped", 30),
        ("minimal", "failed-1", 20),
        ("minimal", "failed-2", 10),
    ] {
        let (subject, body) = crate::runner_steps::test_event(&names, vector, "broca", |body| {
            body["harness_step_ref"] = json!(id);
            body["step_id"] = json!(id);
            body["attempt_id"] = json!(id);
            body["session"] = json!("stops");
            body["started_at_ms"] = json!(NOW - ago);
            body["finished_at_ms"] = json!(NOW - ago + 1);
        });
        crate::runner_steps::admit(&state, &subject, &body);
    }
    let stops = ask(
        OP_STEPS_CONTEXT,
        json!({"harness":"pi","session":"stops","limit":2}),
    );
    let rows = stops["steps"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row["prompt"] == 0));
    assert_eq!(stops["earlier_steps"], true);
    assert_eq!(
        stops["latest_prompt"],
        json!({"step_ref":"stopped","occurred_at_ms":NOW-30,"prompt":64,"estimated":["input"]})
    );

    let text = serde_json::to_string_pretty(&cases).unwrap() + "\n";
    let sums = format!("{:x}  cases.json\n", Sha256::digest(text.as_bytes()));
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/usage-steps-context-v1");
    if std::env::var_os("ASTROCYTE_REGENERATE_STEP_CONTEXT").is_some() {
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("cases.json"), &text).unwrap();
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("cases.json")).unwrap(),
        text
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        sums
    );
}

#[test]
fn context_wire_requires_a_pair_and_never_uses_null_defaults() {
    let state = test_state();
    let mut samples = vec![
        Value::Null,
        json!([]),
        json!(["pi", "chat"]),
        json!({"harness":"pi"}),
        json!({"session":"chat"}),
    ];
    for (name, value) in [
        ("limit", Value::Null),
        ("before", Value::Null),
        ("origin", Value::Null),
        ("origin", json!("all")),
        ("after", json!("c0")),
    ] {
        samples.push(json!({"harness":"pi","session":"chat",(name):value}));
    }
    for params in samples {
        assert_eq!(
            dispatch(&state, OP_STEPS_CONTEXT, params.clone())
                .unwrap_err()
                .0,
            "malformed",
            "{params}"
        );
    }
}
