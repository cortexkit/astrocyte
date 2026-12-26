use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use super::*;

fn request_frame(method: &str, params: Value) -> Value {
    json!({"method": method, "params": params})
}

fn verdict_reply(verdict: Value) -> Value {
    let subc_client_rs::HandlerOutcome::Response(body) =
        crate::route_reply::from_dispatch(OP_VERDICT, Ok(verdict))
    else {
        panic!("expected a served verdict result");
    };
    serde_json::from_slice(&body).unwrap()
}

async fn withdrawal_exchange(
    state: &SharedState,
    peer: &Fake,
    request: &str,
    spender: &str,
) -> Value {
    json!({
        "spender_principal": spender,
        "request": request_frame("budget.withdraw", json!({"request_id":request})),
        "reply": withdraw(state, peer, request, spender).await,
    })
}

#[tokio::test]
async fn budget_card_wait_v1_served_vectors() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let mut params = search("example-search");
    params["agent_id"] = json!("example-agent");
    params["credential_id"] = json!("example-sign-in");
    let pending = ask(&state, &params, NOW);
    // The published card is one from before cards saved a balance.
    remove_saved_balance(&state, pending_id(&pending));
    tick(&state, &peer, NOW).await;
    assert!(state.flush_budget_mirror().unwrap());

    let mut filing = peer.0.lock().unwrap().filings[0].clone();
    assert_eq!(filing["requester_ref"], pending_id(&pending));
    for field in ["args_digest", "requester_ref", "dedup_key"] {
        filing[field] = json!("example-card-first");
    }
    let mut pending = pending;
    pending["card_id"] = json!("example-card-first");
    let search_card = json!({
        "spender_principal": OWNER,
        "request": request_frame(OP_VERDICT, params.clone()),
        "reply": verdict_reply(pending),
        "filing": request_frame("consent.request", filing),
    });
    let by_other = withdrawal_exchange(&state, &peer, "example-search", OTHER).await;
    let unknown = withdrawal_exchange(&state, &peer, "example-unknown", OWNER).await;
    let pending_withdraw = withdrawal_exchange(&state, &peer, "example-search", OWNER).await;

    let mut fresh = ask(&state, &params, NOW + 12_000);
    let fresh_id = pending_id(&fresh).to_owned();
    fresh["card_id"] = json!("example-card-second");
    let fresh_check = json!({
        "request": request_frame(OP_VERDICT, params.clone()),
        "reply": verdict_reply(fresh),
    });
    file(&state, &peer).await;
    peer.answer(&fresh_id, "answered", Some(ALLOW), true);
    let mut approved = withdrawal_exchange(&state, &peer, "example-search", OWNER).await;
    let mut allow = ask(&state, &params, NOW + 14_000);
    assert_eq!(allow["decision"], "allow");
    allow["hold_id"] = json!("example-hold");
    approved["next_verdict"] = json!({
        "request": request_frame(OP_VERDICT, params),
        "reply": verdict_reply(allow),
    });

    let samples = BTreeMap::from([
        ("fresh-check.json", fresh_check),
        ("search-card.json", search_card),
        ("withdraw-approved.json", approved),
        ("withdraw-other-spender.json", by_other),
        ("withdraw-pending.json", pending_withdraw),
        ("withdraw-unknown.json", unknown),
    ]);
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/budget-card-wait-v1");
    let export = std::env::var_os("ASTROCYTE_WRITE_BUDGET_CARD_WAIT_VECTORS").map(PathBuf::from);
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
    for (name, sample) in samples {
        let mut bytes = serde_json::to_vec_pretty(&sample).unwrap();
        bytes.push(b'\n');
        writeln!(hashes, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        check_or_export(name, &bytes);
    }
    check_or_export("SHA256SUMS", hashes.as_bytes());
}
