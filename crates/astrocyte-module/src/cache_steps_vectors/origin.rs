//! The three step reads over the same mixed Pi chat. Unlike the older
//! standalone vectors, these requests go to dispatch without any changes.

use crate::ops::{dispatch, OP_CACHE_SESSIONS, OP_CACHE_STEPS, OP_STEPS_READ};
use crate::state::test_state;
use crate::step_feed::{record_steps_with_runner_for_test, TestStep};
use serde_json::json;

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
