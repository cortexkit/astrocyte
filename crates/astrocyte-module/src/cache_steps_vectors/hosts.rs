use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use crate::ops::{dispatch, OP_STEPS_HOSTS};
use crate::state::test_state;
use crate::step_feed::{record_steps_with_runner_for_test, TestStep};

#[test]
fn step_hosts_wire_exchange() {
    let state = test_state();
    const NOW: i64 = 4_000_000_000_000;
    state.step_feed().set_now_for_test(NOW);
    for (harness, id, at, runner) in [
        (
            "opencode",
            "previous",
            NOW - 2 * astrocyte_core::step_feed::FEED_WINDOW_MS,
            Some("thalamus"),
        ),
        ("pi", "current", NOW - 1, Some("thalamus")),
        ("codex", "outside", NOW, None),
    ] {
        let step = TestStep {
            occurred_at_ms: at,
            cache_read: 0,
            ..TestStep::now("synthetic-chat", id)
        };
        record_steps_with_runner_for_test(&state, harness, &[step], false, runner).unwrap();
    }

    let mut cases = Vec::new();
    for (params, live, history) in [
        (
            json!({"session":"synthetic-chat"}),
            &["pi"][..],
            &["opencode", "pi"][..],
        ),
        (
            json!({"session":"synthetic-chat","origin":"unmanaged"}),
            &["codex"][..],
            &["codex"][..],
        ),
        (
            json!({"session":"quiet","origin":"unmanaged"}),
            &[][..],
            &[][..],
        ),
    ] {
        let result = dispatch(&state, OP_STEPS_HOSTS, params.clone()).unwrap();
        assert_eq!(
            result,
            json!({"through":"c2","live":live,"history":history})
        );
        cases.push(exchange(params, json!({"result":result})));
    }
    for (params, expected) in [
        (json!({}), "malformed"),
        (json!({"session":""}), "invalid_request"),
        (json!({"session":17}), "malformed"),
        (
            json!({"session":"synthetic-chat","origin":null}),
            "malformed",
        ),
        (
            json!({"session":"synthetic-chat","origin":"all"}),
            "malformed",
        ),
        (
            json!({"session":"synthetic-chat","harness":"pi"}),
            "malformed",
        ),
    ] {
        let (code, message) = dispatch(&state, OP_STEPS_HOSTS, params.clone()).unwrap_err();
        assert_eq!(code, expected);
        cases.push(exchange(
            params,
            json!({"error":{"code":code,"message":message}}),
        ));
    }

    let text = serde_json::to_string_pretty(&cases).unwrap() + "\n";
    if let Some(output) = std::env::var_os("ASTROCYTE_REGENERATE_STEP_HOSTS") {
        std::fs::write(output, &text).unwrap();
        return;
    }
    let dir =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/usage-steps-hosts-v1");
    assert_eq!(
        std::fs::read_to_string(dir.join("cases.json")).unwrap(),
        text
    );
    let sha256 = format!("{:x}  cases.json\n", Sha256::digest(text.as_bytes()));
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        sha256
    );
}

fn exchange(params: Value, reply: Value) -> Value {
    json!({"request":{"method":OP_STEPS_HOSTS,"params":params},"reply":reply})
}

#[test]
fn step_hosts_report_served_runner_identities_and_canonical_opencode() {
    let state = test_state();
    const NOW: i64 = 4_000_000_000_000;
    state.step_feed().set_now_for_test(NOW);
    let names = cortexkit_bus_naming::AccountNames::derive("box_feed").unwrap();
    for (runner, external_host) in [
        ("broca", None),
        ("thalamus", None),
        ("thalamus-harness", None),
        ("thalamus", Some("opencode2")),
    ] {
        let (subject, body) = crate::runner_steps::test_event(&names, "minimal", runner, |body| {
            body["session"] = json!("synthetic-chat");
            body["started_at_ms"] = json!(NOW - 10);
            body["finished_at_ms"] = json!(NOW);
            if let Some(host) = external_host {
                body["harness"] = json!(host);
                body["harness_step_ref"] = json!("host-ref");
            }
        });
        crate::runner_steps::admit(&state, &subject, &body);
    }
    let result = dispatch(&state, OP_STEPS_HOSTS, json!({"session":"synthetic-chat"})).unwrap();
    assert_eq!(
        result,
        json!({
            "through":"c4", "live":["broca","opencode","thalamus","thalamus-harness"], "history":[]
        })
    );
}

#[test]
fn step_hosts_keep_the_cursor_and_both_lists_on_the_read_snapshot() {
    use astrocyte_core::step_feed::{self as feed, hosts};

    let dir = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&dir);
    const NOW: i64 = 4_000_000_000_000;
    state.step_feed().set_now_for_test(NOW);
    let record = |harness, id| {
        let step = TestStep {
            occurred_at_ms: NOW,
            ..TestStep::now("chat", id)
        };
        record_steps_with_runner_for_test(&state, harness, &[step], false, Some("thalamus"))
            .unwrap();
    };
    record("pi", "first");
    let request = hosts::Request {
        session: "chat".into(),
        origin: Default::default(),
    };
    let pinned = state
        .with_read_op(|conn| {
            assert_eq!(feed::through(conn).unwrap(), 1);
            record("codex", "second");
            Ok(hosts::read(conn, NOW, &request).unwrap())
        })
        .unwrap();
    assert_eq!(pinned.through, "c1");
    assert_eq!(pinned.live, ["pi"]);
    assert_eq!(pinned.history, ["pi"]);
    assert_eq!(
        dispatch(&state, OP_STEPS_HOSTS, json!({"session":"chat"})).unwrap(),
        json!({
            "through":"c2", "live":["codex","pi"], "history":["codex","pi"]
        })
    );
}
