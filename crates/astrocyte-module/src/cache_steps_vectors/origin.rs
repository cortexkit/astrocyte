//! The three step reads over the same mixed Pi chat. Unlike the older
//! standalone vectors, these requests go to dispatch without any changes.

use crate::ops::{dispatch, OP_CACHE_SESSIONS, OP_CACHE_STEPS, OP_STEPS_READ, OP_STEPS_SUMMARY};
use crate::state::test_state;
use crate::step_feed::{record_steps_with_runner_for_test, TestStep};
use serde_json::json;

#[test]
fn startup_snapshot_dispatch_and_live_handoff() {
    let state = test_state();
    const NOW: i64 = 4_000_000_000_000;
    state.step_feed().set_now_for_test(NOW);
    let record = |id, time, cached, runner| {
        let step = TestStep {
            occurred_at_ms: time,
            cache_read: cached,
            ..TestStep::now("current", id)
        };
        record_steps_with_runner_for_test(&state, "pi", &[step], false, runner).unwrap();
    };
    record("outside", NOW - 4, 400, None);
    record("first", NOW - 3, 0, Some("thalamus"));
    record("second", NOW - 2, 80, Some("thalamus"));
    let mut cases = Vec::new();
    let mut ask = |method, params: serde_json::Value| {
        let result = dispatch(&state, method, params.clone()).unwrap();
        cases.push(json!({"request":{"method":method,"params":params},"reply":{"result":result}}));
        result
    };
    let snapshot = ask(OP_STEPS_SUMMARY, json!({"sessions":["current","quiet"]}));
    assert_eq!(snapshot["newest_ms"], NOW - 2);
    let chats = &snapshot["sessions"];
    assert_eq!(chats[0]["steps"].as_array().unwrap().len(), 2);
    assert_eq!(chats[0]["steps"][0]["step_ref"], "first");
    assert_eq!(chats[0]["steps"][1]["step_ref"], "second");
    assert_eq!(chats[1], json!({"session":"quiet","steps":[]}));
    record("third", NOW - 1, 120, Some("thalamus"));
    let delta = ask(OP_STEPS_READ, json!({"after":snapshot["through"]}));
    assert_eq!(delta["rows"].as_array().unwrap().len(), 1);
    assert_eq!(delta["rows"][0]["step_ref"], "third");
    let narrow = ask(OP_STEPS_SUMMARY, json!({"sessions":["current"],"limit":1}));
    assert_eq!(narrow["through"], delta["through"]);
    assert_eq!(narrow["sessions"][0]["steps"][0]["step_ref"], "third");
    let empty = ask(OP_STEPS_SUMMARY, json!({"sessions":[]}));
    assert_eq!(empty["through"], delta["through"]);
    for (params, code) in [
        (json!({}), "malformed"),
        (json!({"sessions":[],"origin":"unmanaged"}), "malformed"),
        (json!({"sessions":["s","s"]}), "invalid_request"),
        (json!({"sessions":[""]}), "invalid_request"),
        (json!({"sessions":["s"],"limit":0}), "invalid_request"),
        (json!({"sessions":["s"],"limit":1001}), "range_too_large"),
        (
            json!({"sessions":(0..201).map(|i|i.to_string()).collect::<Vec<_>>(),"limit":1}),
            "range_too_large",
        ),
        (
            json!({"sessions":(0..11).map(|i|i.to_string()).collect::<Vec<_>>(),"limit":1000}),
            "range_too_large",
        ),
    ] {
        assert_eq!(
            dispatch(&state, OP_STEPS_SUMMARY, params).unwrap_err().0,
            code
        );
    }
    let text = serde_json::to_string_pretty(&cases).unwrap() + "\n";
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/usage-steps-summary-v1/cases.json");
    if std::env::var_os("ASTROCYTE_REGENERATE_STEP_SUMMARY").is_some() {
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, &text).unwrap();
    }
    assert_eq!(std::fs::read_to_string(file).unwrap(), text);
}

#[test]
fn startup_snapshot_preserves_estimated_input() {
    let state = test_state();
    const NOW: i64 = 4_000_000_000_000;
    state.step_feed().set_now_for_test(NOW);
    let names = cortexkit_bus_naming::AccountNames::derive("box_feed").unwrap();
    let (subject, body) =
        crate::runner_steps::test_event(&names, "stopped_crash_input_estimated", "broca", |body| {
            body["harness_step_ref"] = json!("stopped");
            body["step_id"] = json!("stopped");
            body["attempt_id"] = json!("stopped");
            body["session"] = json!("example");
            body["started_at_ms"] = json!(NOW - 10);
            body["finished_at_ms"] = json!(NOW);
        });
    crate::runner_steps::admit(&state, &subject, &body);
    let params = json!({"sessions":["example"]});
    let result = dispatch(&state, OP_STEPS_SUMMARY, params.clone()).unwrap();
    let step = &result["sessions"][0]["steps"][0];
    assert_eq!(step["step_ref"], "stopped");
    assert_eq!(step["estimated"], json!(["input"]));
    let feed = dispatch(&state, OP_STEPS_READ, json!({})).unwrap();
    assert_eq!(step["prompt"], feed["rows"][0]["prompt"]);
    assert_eq!(result["through"], feed["through"]);
    let sample =
        json!({"request":{"method":OP_STEPS_SUMMARY,"params":params},"reply":{"result":result}});
    let text = serde_json::to_string_pretty(&sample).unwrap() + "\n";
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/usage-steps-summary-v1/estimated-input.json");
    if std::env::var_os("ASTROCYTE_REGENERATE_STEP_SUMMARY").is_some() {
        std::fs::write(&file, &text).unwrap();
    }
    assert_eq!(std::fs::read_to_string(file).unwrap(), text);
}

#[test]
fn step_origin_samples_are_the_served_replies() {
    // Keep both steps within the sessions window and the feed's day.
    const AT: i64 = 4_000_000_000_000;
    let state = test_state();
    state.step_feed().set_now_for_test(AT + 2);
    for (runner, id, at, cached) in [
        (None, "outside", AT, 200),
        (Some("thalamus"), "inside", AT + 1, 0),
    ] {
        let step = TestStep {
            occurred_at_ms: at,
            cache_read: cached,
            ..TestStep::now("mixed", id)
        };
        record_steps_with_runner_for_test(&state, "pi", &[step], false, runner).unwrap();
    }
    let chat = json!({"harness":"pi","session":"mixed"});
    let mut cases = Vec::new();
    for (method, base, key) in [
        (
            OP_CACHE_SESSIONS,
            json!({"harness":"pi","since_ms":AT}),
            "sessions",
        ),
        (OP_CACHE_STEPS, chat.clone(), "steps"),
        (OP_STEPS_READ, chat, "rows"),
    ] {
        let default = dispatch(&state, method, base.clone()).unwrap();
        for origin in [None, Some("cortexkit"), Some("unmanaged")] {
            let mut params = base.clone();
            if let Some(value) = origin {
                params["origin"] = json!(value);
            }
            let result = dispatch(&state, method, params.clone()).unwrap();
            let outside = origin == Some("unmanaged");
            assert_eq!(result == default, !outside);
            let rows = result[key].as_array().unwrap();
            assert_eq!(rows.len(), 1);
            if method == OP_CACHE_SESSIONS {
                assert_eq!(rows[0]["steps"], 1);
                assert_eq!(
                    rows[0]["last_activity_ms"],
                    if outside { AT } else { AT + 1 }
                );
            } else {
                assert_eq!(
                    rows[0]["step_ref"],
                    if outside { "outside" } else { "inside" }
                );
                assert_eq!(
                    rows[0]["verdict"],
                    if outside { "cold_start" } else { "unknown" }
                );
            }
            cases.push(
                json!({"request":{"method":method,"params":params},"reply":{"result":result}}),
            );
        }
    }
    let text = serde_json::to_string_pretty(&cases).unwrap() + "\n";
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors/usage-step-origin-v1/cases.json");
    if std::env::var_os("ASTROCYTE_REGENERATE_STEP_ORIGIN").is_some() {
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, &text).unwrap();
    }
    assert_eq!(std::fs::read_to_string(file).unwrap(), text);
}
