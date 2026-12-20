use super::v2::{fixture, key, read_at};
use crate::{ops, test_support::record_run_event_for_test};
use astrocyte_core::{
    execution,
    run_event::{Kind, RunEvent, Runner},
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, path::Path};

const DIRECTORY: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/thalamus-run-references-v1"
);
const MANIFEST_SHA256: &str = "2fbaa0533e82c7f315bb332831bbd6a3a207e10e62e0ffefb917f26c75c43c42";
const CASES: [&str; 4] = [
    "claude-code-turn-ended.json",
    "opencode2-turn-ended-no-reply.json",
    "opencode2-turn-ended.json",
    "pi-turn-ended.json",
];

#[derive(Deserialize)]
struct Scope {
    epoch: u64,
}

#[derive(Deserialize)]
struct TurnBody {
    session_ref: String,
    scope: Scope,
    harness: String,
    seq: u64,
    at_ms: i64,
    turn_id: String,
    outcome: Option<String>,
    ended_at_ms: Option<i64>,
    error_class: Option<String>,
}

fn verify_sha256sums() {
    let directory = Path::new(DIRECTORY);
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

fn required_text<'a>(value: &'a Value, field: &str) -> &'a str {
    value[field]
        .as_str()
        .unwrap_or_else(|| panic!("{field} must be a string: {value}"))
}

fn record_turn(bytes: &[u8]) -> (crate::state::SharedState, TurnBody) {
    let body: TurnBody = serde_json::from_slice(bytes).unwrap();
    let event_key = format!("{}:turn_ended:{}", body.session_ref, body.seq);
    let epoch = body.scope.epoch.to_string();
    let state = fixture();
    let event = RunEvent {
        event_key: &event_key,
        runner: Runner::Thalamus {
            turn_id: &body.turn_id,
            harness: &body.harness,
            ended_at_ms: body.ended_at_ms,
        },
        kind: Kind::Ended,
        session_ref: &body.session_ref,
        epoch: Some(&epoch),
        seq: Some(body.seq),
        at_ms: body.at_ms,
        terminal: body.outcome.as_deref(),
        error_class: body.error_class.as_deref(),
        body: bytes,
    };
    record_run_event_for_test(&state, &event);
    state
        .ordered_write(|tx| Ok(((), execution::drain_batch(tx)? != 0)))
        .unwrap();
    (state, body)
}

fn replay_case(name: &str) {
    let bytes = std::fs::read(Path::new(DIRECTORY).join(name)).unwrap();
    let expected: Value = serde_json::from_slice(&bytes).unwrap();
    let (state, body) = record_turn(&bytes);
    let turn_key = key("run", json!({"runner":"thalamus","turn_id":body.turn_id}));
    let now = body.ended_at_ms.unwrap_or(body.at_ms) + 1;
    let reply = read_at(
        &state,
        ops::OP_RUNS_DETAIL,
        json!({"v":2,"key":turn_key}),
        now,
    );
    assert_eq!(reply["result"]["row"]["key"], turn_key, "{name}: {reply}");
    let transcript = &reply["result"]["row"]["transcript"];

    assert_eq!(
        transcript["chat"],
        json!({
            "harness":required_text(&expected, "harness"),
            "session":required_text(&expected, "session"),
        }),
        "{name}: chat"
    );
    assert_eq!(
        transcript.get("start_mid").and_then(Value::as_str),
        Some(required_text(&expected, "start_message")),
        "{name}: start_mid"
    );
    match expected.get("first_reply") {
        Some(first_reply) => assert_eq!(
            transcript.get("first_reply_mid").and_then(Value::as_str),
            Some(
                first_reply
                    .as_str()
                    .expect("first_reply must be a string when present")
            ),
            "{name}: first_reply_mid"
        ),
        None => assert!(
            transcript.get("first_reply_mid").is_none(),
            "{name}: first_reply_mid must be absent, not null: {transcript}"
        ),
    }
    if name == "opencode2-turn-ended-no-reply.json" {
        assert!(
            expected.get("first_reply").is_none(),
            "the no-reply recording gained a first_reply"
        );
    }
}

#[test]
fn thalamus_run_reference_samples_match_checksums_and_replay_through_live_reader() {
    verify_sha256sums();
    for case in CASES {
        replay_case(case);
    }
}

/// Antigravity turn-end events name the bound session (`alfonso:bg_…`), which
/// is the chat an app opens, beside the host's own id on the payer row. The
/// body below has the shape of a live Thalamus 0.x Antigravity turn end, with
/// synthetic ids.
#[test]
fn an_antigravity_turn_end_names_its_chat() {
    let bytes = serde_json::to_vec(&json!({
        "session_ref": "00000000000000000000000000000a91",
        "scope": {"owner": "reserved:prefrontal", "ref": "00000000000000000000000000000b02", "epoch": 2},
        "harness": "antigravity",
        "seq": 28672,
        "at_ms": 1_797_623_463_214_i64,
        "turn_id": "00000000000000000000000000000c03",
        "quality": "strong",
        "source": "protocol_event",
        "outcome": "completed",
        "ended_at_ms": 1_797_623_463_214_i64,
        "session": "alfonso:bg_0000000000000001",
        "start_message": "step-0",
        "first_reply": "step-1"
    }))
    .unwrap();
    let (state, body) = record_turn(&bytes);
    let turn_key = key("run", json!({"runner":"thalamus","turn_id":body.turn_id}));
    let reply = read_at(
        &state,
        ops::OP_RUNS_DETAIL,
        json!({"v":2,"key":turn_key}),
        body.at_ms + 1,
    );
    let transcript = &reply["result"]["row"]["transcript"];
    assert_eq!(
        transcript["chat"],
        json!({"harness":"antigravity","session":"alfonso:bg_0000000000000001"}),
        "{reply}"
    );
    assert_eq!(transcript["start_mid"], "step-0", "{reply}");
    assert_eq!(transcript["first_reply_mid"], "step-1", "{reply}");
}
