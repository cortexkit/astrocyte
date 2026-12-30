//! The exchanges that AI Model Routing builds its side against.

use std::fmt::Write as _;
use std::path::PathBuf;

use sha2::{Digest, Sha256};
use subc_client_rs::HandlerOutcome;
use subc_protocol::ErrorBody;

use super::*;

const SET: &str = "budget-run-placement-v1";
const EXPORT: &str = "ASTROCYTE_WRITE_BUDGET_RUN_PLACEMENT_VECTORS";

fn exchange(state: &SharedState, module: &str, params: &Value, now: i64) -> Value {
    let outcome = serve(state, params, module, || now);
    let body = match crate::route_reply::from_dispatch(OP_VERDICT, outcome) {
        HandlerOutcome::Response(body) => {
            cortexkit_role_budget::decode_verdict_reply_with_approval(&body).unwrap();
            body
        }
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => serde_json::to_vec(&ErrorBody::new(code, message).with_detail(detail)).unwrap(),
        outcome => panic!("expected a served verdict, got {outcome:?}"),
    };
    json!({
        "spender_principal": module,
        "request": {"method": OP_VERDICT, "params": params},
        "reply": serde_json::from_slice::<Value>(&body).unwrap(),
    })
}

/// Replace the ids that differ in every run of the test.
fn named(mut sample: Value) -> Value {
    for (member, example) in [("card_id", "example-card"), ("hold_id", "example-hold")] {
        for path in ["/reply/result", "/request/params"] {
            if let Some(id) = sample
                .pointer_mut(path)
                .and_then(|object| object.get_mut(member))
            {
                *id = json!(example);
            }
        }
    }
    sample
}

fn question() -> Value {
    json!({
        "request_id":"example-admission", "kind":"model", "est_cost_nanos":80_000_000,
        "agent_id":"example-agent", "project_id":"example-project",
        "credential_id":"apikey:example", "decision_id":"example-decision",
        "strict_placement":true, "run":{"runner":"broca", "run_id":"example-run"}
    })
}

fn at_a_used_up_limit() -> SharedState {
    let state = test_state();
    ready(&state, 5);
    reserve(&state, "other-work", 5 * ONE_DOLLAR);
    state
}

async fn answered_samples() -> Vec<(&'static str, Value)> {
    let state = at_a_used_up_limit();
    let ask = question();
    let pending = exchange(&state, "striatum", &ask, AT);
    let id = pending_id(&pending["reply"]["result"]).to_owned();
    let peer = Fake::default();
    flush_and_file(&state, &peer, AT + 1).await;
    let repeat = exchange(&state, "striatum", &ask, AT + 2);
    assert_eq!(pending_id(&repeat["reply"]["result"]), id);
    assert!(repeat["reply"]["result"]["approval"]["elicitation_id"].is_string());
    peer.answer(&id, "answered", Some(ALLOW_RUN), true);
    tick(&state, &peer, AT + 3).await;

    let mut another = ask.clone();
    another["run"]["run_id"] = json!("another-run");
    let mismatch = exchange(&state, "striatum", &another, AT + 4);
    assert_eq!(
        mismatch["reply"]["result"]["decision"],
        "placement_mismatch"
    );

    let allow = exchange(&state, "striatum", &ask, AT + 4);
    let hold = allow["reply"]["result"]["hold_id"].clone();
    let second = json!({
        "request_id":"example-run:step-2", "kind":"model", "est_cost_nanos":120_000_000,
        "agent_id":"example-agent", "project_id":"example-project",
        "credential_id":"apikey:example", "hold_id":hold, "run_id":"example-run"
    });
    let step = exchange(&state, "broca", &second, AT + 5);
    assert_eq!(step["reply"]["result"]["hold_id"], hold);
    assert_eq!(card_count(&state), 1);
    vec![
        ("placement-pending.json", pending),
        ("placement-pending-filed.json", repeat),
        ("placement-another-run.json", mismatch),
        ("placement-allowed.json", allow),
        ("second-step-allowed.json", step),
    ]
}

fn unpriced_sample() -> (&'static str, Value) {
    let state = at_a_used_up_limit();
    let ask = without(&question(), "est_cost_nanos");
    let pending = exchange(&state, "striatum", &ask, AT);
    pending_id(&pending["reply"]["result"]);
    ("placement-unpriced-pending.json", pending)
}

fn malformed_samples() -> impl Iterator<Item = (&'static str, Value)> {
    let state = at_a_used_up_limit();
    let ask = question();
    [
        ("malformed-another-module.json", "broca", ask.clone()),
        (
            "malformed-beside-run-id.json",
            "striatum",
            with(&ask, "run_id", json!("example-run")),
        ),
        (
            "malformed-beside-hold-id.json",
            "striatum",
            with(&ask, "hold_id", json!("example-hold")),
        ),
        (
            "malformed-beside-est-covers.json",
            "striatum",
            with(&ask, "est_covers", json!("run")),
        ),
        (
            "malformed-without-credential.json",
            "striatum",
            without(&ask, "credential_id"),
        ),
        (
            "malformed-kind.json",
            "striatum",
            with(&ask, "kind", json!("embedding")),
        ),
        (
            "malformed-without-runner.json",
            "striatum",
            with(&ask, "run", json!({"run_id":"example-run"})),
        ),
    ]
    .into_iter()
    .map(move |(name, module, params)| {
        let sample = exchange(&state, module, &params, AT);
        assert_eq!(sample["reply"]["code"], "malformed", "{name}");
        assert_eq!(sample["reply"]["detail"], json!({"field":"run"}), "{name}");
        assert_eq!(card_count(&state), 0);
        (name, sample)
    })
}

#[tokio::test]
async fn placement_run_v1_served_vectors() {
    let mut samples: Vec<_> = answered_samples().await;
    samples.push(unpriced_sample());
    samples.extend(malformed_samples());
    samples.sort_unstable_by_key(|(name, _)| *name);

    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors")
        .join(SET);
    let export = std::env::var_os(EXPORT).map(PathBuf::from);
    if let Some(output) = &export {
        std::fs::create_dir_all(output).unwrap();
    }
    let check_or_export = |name: &str, bytes: &[u8]| {
        if let Some(output) = &export {
            std::fs::write(output.join(name), bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(dir.join(name)).unwrap(), bytes, "{name}");
        }
    };
    let readme = std::fs::read(dir.join("README.md")).unwrap();
    let mut hashes = format!("{:x}  README.md\n", Sha256::digest(readme));
    for (name, sample) in samples {
        let mut bytes = serde_json::to_vec_pretty(&named(sample)).unwrap();
        bytes.push(b'\n');
        writeln!(hashes, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        check_or_export(name, &bytes);
    }
    check_or_export("SHA256SUMS", hashes.as_bytes());
}
