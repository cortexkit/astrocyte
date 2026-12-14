use super::v2::{broca_key, fixture, read_at};
use crate::{
    ops,
    refresher::{broca_source, drain_once},
    test_support::record_run_event_for_test,
};
use astrocyte_core::{
    execution,
    run_event::{Kind, RunEvent, Runner},
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

const DIRECTORY: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/broca-run-references-v1.1"
);
const MANIFEST_SHA256: &str = "f026140f458ae97078add3c55a961ba3da30fa0191a612cc93798bded2ea9612";
const CASES: [&str; 7] = [
    "head-tool",
    "retry",
    "summary-first",
    "summary-next",
    "no-reply",
    "idle-steer",
    "long-session",
];

#[derive(Deserialize)]
struct LifecycleBody {
    v: u32,
    at_ms: i64,
    run_id: String,
    session_ref: String,
    seq: u64,
    terminal: Option<String>,
    error_class: Option<String>,
}

fn directory() -> PathBuf {
    Path::new(DIRECTORY).to_path_buf()
}

fn sample(case: &str, suffix: &str) -> Vec<u8> {
    std::fs::read(directory().join(format!("{case}.{suffix}"))).unwrap()
}

fn verify_sha256sums() {
    let directory = directory();
    let manifest = std::fs::read(directory.join("SHA256SUMS")).unwrap();
    assert_eq!(format!("{:x}", Sha256::digest(&manifest)), MANIFEST_SHA256);

    let mut expected_names = BTreeSet::from(["SHA256SUMS".to_owned()]);
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(directory.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
        assert!(expected_names.insert(name.to_owned()), "duplicate {name}");
    }
    let actual_names: BTreeSet<_> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            entry
                .unwrap()
                .file_name()
                .into_string()
                .expect("sample names are UTF-8")
        })
        .collect();
    assert_eq!(actual_names, expected_names);
}

fn record_lifecycle(
    case: &str,
    kind: Kind,
    bytes: &[u8],
    header_session: Option<&str>,
    state: &crate::state::SharedState,
) {
    let body: LifecycleBody = serde_json::from_slice(bytes).unwrap();
    assert_eq!(body.v, 1);
    let suffix = match kind {
        Kind::Started => "run.started.v1",
        Kind::Ended => "run.ended.v1",
    };
    let event_key = format!("{}:{case}:{suffix}", body.run_id);
    let event = RunEvent {
        event_key: &event_key,
        runner: Runner::Broca {
            run_id: &body.run_id,
            session: header_session,
        },
        kind,
        session_ref: &body.session_ref,
        epoch: Some("recorded-sample"),
        seq: Some(body.seq),
        at_ms: body.at_ms,
        terminal: body.terminal.as_deref(),
        error_class: body.error_class.as_deref(),
        body: bytes,
    };
    record_run_event_for_test(state, &event);
}

fn required_text<'a>(value: &'a Value, field: &str) -> &'a str {
    value[field]
        .as_str()
        .unwrap_or_else(|| panic!("{field} must be a string: {value}"))
}

fn optional_text<'a>(value: &'a Value, field: &str) -> Option<&'a str> {
    value.get(field).map(|field_value| {
        field_value
            .as_str()
            .unwrap_or_else(|| panic!("{field} must be a string when present: {value}"))
    })
}

fn assert_optional_text(object: &Value, field: &str, expected: Option<&str>) {
    match expected {
        Some(expected) => assert_eq!(
            object.get(field).and_then(Value::as_str),
            Some(expected),
            "{field} in {object}"
        ),
        None => assert!(
            object.get(field).is_none(),
            "{field} must be absent, not null, in {object}"
        ),
    }
}

fn message_with_mid<'a>(messages: &'a [Value], mid: &str) -> &'a Value {
    messages
        .iter()
        .find(|message| message["mid"] == mid)
        .unwrap_or_else(|| panic!("read has no message {mid}"))
}

fn first_attempt_session(case: &str) -> String {
    let bytes = sample(case, "model_attempt.jsonl");
    let first_line = std::str::from_utf8(&bytes).unwrap().lines().next().unwrap();
    let attempt: Value = serde_json::from_str(first_line).unwrap();
    required_text(&attempt["session"], "session").to_owned()
}

fn replay_case(case: &str, header_session: Option<&str>) {
    use broca_source::tests::{add_segment, create_store, source};

    let started_bytes = sample(case, "run.started.v1.json");
    let ended_bytes = sample(case, "run.ended.v1.json");
    let attempt_bytes = sample(case, "model_attempt.jsonl");
    let read_bytes = sample(case, "session.read.reply.json");
    let started: Value = serde_json::from_slice(&started_bytes).unwrap();
    let ended: Value = serde_json::from_slice(&ended_bytes).unwrap();
    let read_reply: Value = serde_json::from_slice(&read_bytes).unwrap();
    let attempts: Vec<Value> = std::str::from_utf8(&attempt_bytes)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let run_id = required_text(&started, "run_id");
    assert!(
        attempts
            .iter()
            .all(|attempt| required_text(attempt, "run_id") == run_id),
        "every attempt must belong to {run_id}"
    );

    let mut expected_items = BTreeMap::new();
    for attempt in &attempts {
        let fact_id = required_text(attempt, "fact_id");
        let share_count = attempt.get("usage_by_model").map_or(1, |shares| {
            shares
                .as_array()
                .expect("usage_by_model must be an array")
                .len()
        });
        let reply_mid = optional_text(attempt, "reply_mid");
        for share_index in 0..share_count {
            expected_items.insert(format!("model_attempt:{fact_id}:{share_index}"), reply_mid);
        }
    }

    let state = fixture();
    record_lifecycle(case, Kind::Started, &started_bytes, header_session, &state);
    record_lifecycle(case, Kind::Ended, &ended_bytes, header_session, &state);

    let temporary = tempfile::tempdir().unwrap();
    let path = temporary.path().join("run-index.db");
    create_store(&path, "recorded-run-references", 1);
    for (index, line) in std::str::from_utf8(&attempt_bytes)
        .unwrap()
        .lines()
        .enumerate()
    {
        let fact_id = required_text(&attempts[index], "fact_id");
        add_segment(&path, i64::try_from(index + 1).unwrap(), fact_id, line);
    }
    let now = ended["at_ms"].as_i64().unwrap() + 1;
    let drained = drain_once(
        &state,
        &source(&path),
        broca_source::BROCA_SOURCE_KEY,
        broca_source::PAGE_LIMIT,
        now,
    )
    .unwrap();
    assert_eq!(drained.events_recorded, expected_items.len(), "{case}");
    assert_eq!(drained.quarantined_redeliveries, 0, "{case}");
    state
        .ordered_write(|tx| Ok(((), execution::drain_batch(tx)? != 0)))
        .unwrap();

    let key = broca_key(run_id);
    let reply = read_at(&state, ops::OP_RUNS_DETAIL, json!({"v":2,"key":key}), now);
    assert_eq!(reply["result"]["row"]["key"], key, "{case}: {reply}");
    let result = &reply["result"];
    let transcript = &result["row"]["transcript"];
    let messages = read_reply["result"]["messages"].as_array().unwrap();

    let body_session = optional_text(&started, "session");
    match body_session.or(header_session) {
        Some(session) => assert_eq!(
            transcript["chat"],
            json!({"harness":"broca","session":session}),
            "{case}"
        ),
        None => assert!(
            transcript.get("chat").is_none(),
            "{case}: chat must be absent, not null: {transcript}"
        ),
    }

    for field in ["system_mid", "start_mid"] {
        let expected = optional_text(&started, field);
        assert_optional_text(transcript, field, expected);
        if let Some(mid) = expected {
            let message = message_with_mid(messages, mid);
            if field == "system_mid" {
                assert_eq!(message["role"], "system", "{case}: {message}");
            } else {
                assert_ne!(message["role"], "system", "{case}: {message}");
            }
        }
    }

    let first_reply = messages
        .iter()
        .find(|message| message["role"] == "assistant" && message["run"]["run_id"] == run_id)
        .map(|message| required_text(message, "mid"));
    assert_optional_text(transcript, "first_reply_mid", first_reply);
    if case == "no-reply" {
        assert!(
            first_reply.is_none(),
            "the no-reply recording gained a reply"
        );
    }

    let items = result["items"].as_array().unwrap();
    assert_eq!(items.len(), expected_items.len(), "{case}: {result}");
    for item in items {
        let step_ref = required_text(item, "step_ref");
        let expected = expected_items
            .remove(step_ref)
            .unwrap_or_else(|| panic!("{case}: unexpected item {step_ref}"));
        assert_optional_text(item, "reply_mid", expected);
        if let Some(mid) = expected {
            assert_eq!(
                message_with_mid(messages, mid)["role"],
                "assistant",
                "{case}: reply {mid}"
            );
        }
    }
    assert!(
        expected_items.is_empty(),
        "{case}: missing {expected_items:?}"
    );

    if case == "retry" {
        assert_eq!(items.len(), 2);
        let served_mids: BTreeSet<_> = items
            .iter()
            .filter_map(|item| item.get("reply_mid").and_then(Value::as_str))
            .collect();
        assert_eq!(served_mids.len(), 1, "retry must serve one shared mid");
    }
}

#[test]
fn broca_run_reference_samples_match_checksums_and_replay_through_live_readers() {
    verify_sha256sums();
    for case in CASES {
        replay_case(case, None);
    }

    // The long name is absent from the lifecycle body, so only its event header
    // can supply the chat key. Take that name from the recorded attempt fact.
    let long_header = first_attempt_session("long-session");
    replay_case("long-session", Some(&long_header));
}
