use std::{collections::BTreeMap, fmt::Write as _, path::PathBuf};

use cortexkit_role_budget::decode_verdict_reply_with_approval;
use sha2::{Digest, Sha256};

use super::*;
use crate::ops::budget_verdict_for_module_with_clock;

const NOW: i64 = FIRST_OF_MONTH;
const SPENDER: &str = "example-spender";

fn exchange(state: &SharedState, params: &Value, now: i64) -> Value {
    let outcome = budget_verdict_for_module_with_clock(state, params, SPENDER, || now);
    let subc_client_rs::HandlerOutcome::Response(body) =
        crate::route_reply::from_dispatch(OP_VERDICT, outcome)
    else {
        panic!("expected a served verdict result");
    };
    decode_verdict_reply_with_approval(&body).unwrap();
    json!({
        "spender_principal": SPENDER,
        "request": {"method": OP_VERDICT, "params": params},
        "reply": serde_json::from_slice::<Value>(&body).unwrap(),
    })
}

fn with_example_card(mut sample: Value, id: &str) -> Value {
    sample["reply"]["result"]["card_id"] = json!(id);
    sample
}

#[tokio::test]
async fn budget_approval_v1_served_vectors() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();

    let mut limit = request("example-limit", 2, None);
    limit["agent_id"] = json!("example-agent");
    limit["credential_id"] = json!("example-sign-in");
    let pending = exchange(&state, &limit, NOW);
    let result = &pending["reply"]["result"];
    let limit_card = pending_id(result);
    assert!(result.get("approval").is_none());
    flush_and_file(&state, &peer, NOW).await;
    let pending_filed = exchange(&state, &limit, NOW + 2_000);
    assert_eq!(pending_id(&pending_filed["reply"]["result"]), limit_card);
    assert_eq!(
        pending_filed["reply"]["result"]["approval"],
        json!({"elicitation_id":"el_1"})
    );

    let media = json!({
        "request_id":"example-video", "kind":"media", "agent_id":"example-agent",
        "est_cost_nanos":ONE_DOLLAR,
        "media":{
            "kind":"video", "use":"alfonso", "provider":"example-provider",
            "model":"example-model", "output":"one short video"
        }
    });
    let ask = exchange(&state, &media, NOW + 2_000);
    let result = &ask["reply"]["result"];
    let media_card = result["card_id"].as_str().unwrap();
    assert_eq!(result["decision"], "ask");
    assert!(result.get("approval").is_none());
    assert_ne!(media_card, limit_card);
    flush_and_file(&state, &peer, NOW + 2_000).await;
    let ask_filed = exchange(&state, &media, NOW + 4_000);
    let mut expected = ask;
    expected["reply"]["result"]["approval"] = json!({"elicitation_id":"el_2"});
    assert_eq!(
        ask_filed, expected,
        "a filed media ask names the Approvals card"
    );

    let media_card = ask_filed["reply"]["result"]["card_id"].as_str().unwrap();
    peer.answer(media_card, "answered", Some(DENY), true);
    tick(&state, &peer, NOW + 4_000).await;
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    let declined = exchange(&state, &media, NOW + 6_000);
    expected["reply"]["result"]["decision"] = json!("declined");
    assert_eq!(
        declined, expected,
        "a declined media verdict keeps the filed id"
    );

    check_or_export(BTreeMap::from([
        (
            "limit-pending-before-filing.json",
            with_example_card(pending, "example-limit-card"),
        ),
        (
            "limit-pending-filed.json",
            with_example_card(pending_filed, "example-limit-card"),
        ),
        (
            "media-ask-filed.json",
            with_example_card(ask_filed, "example-media-card"),
        ),
        (
            "media-declined-filed.json",
            with_example_card(declined, "example-media-card"),
        ),
    ]));
}

fn check_or_export(samples: BTreeMap<&str, Value>) {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-vectors/budget-approval-v1");
    let export = std::env::var_os("ASTROCYTE_WRITE_BUDGET_APPROVAL_VECTORS").map(PathBuf::from);
    if let Some(output) = &export {
        std::fs::create_dir_all(output).unwrap();
    }
    let check_or_export = |name, bytes: &[u8]| {
        if let Some(output) = &export {
            std::fs::write(output.join(name), bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(dir.join(name)).unwrap(), bytes, "{name}");
        }
    };
    let mut hashes = String::new();
    for name in ["README.md", "SOURCE.md"] {
        let contents = std::fs::read(dir.join(name)).unwrap();
        writeln!(hashes, "{:x}  {name}", Sha256::digest(contents)).unwrap();
    }
    for (name, mut sample) in samples {
        if let Some(result) = sample.pointer_mut("/reply/result") {
            crate::state::budget::legacy_verdict(result);
        }
        let mut bytes = serde_json::to_vec_pretty(&sample).unwrap();
        bytes.push(b'\n');
        writeln!(hashes, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        check_or_export(name, &bytes);
    }
    check_or_export("SHA256SUMS", hashes.as_bytes());
}
