use std::collections::BTreeMap;
use std::fmt::Write as _;

use subc_client_rs::HandlerOutcome;
use subc_protocol::ErrorBody;

use super::*;
use crate::ops::budget_verdict_for_module_with_clock;

const SET: &str = "budget-unpriced-v1";
const SPENDER: &str = "example-spender";

fn exchange(state: &SharedState, params: &Value, now: i64) -> Value {
    let outcome = budget_verdict_for_module_with_clock(state, params, SPENDER, || now);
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
        "spender_principal": SPENDER,
        "request": {"method": OP_VERDICT, "params": params},
        "reply": serde_json::from_slice::<Value>(&body).unwrap(),
    })
}

fn named(mut sample: Value, member: &str, id: &str) -> Value {
    assert!(sample["reply"]["result"][member].is_string(), "{sample}");
    sample["reply"]["result"][member] = json!(id);
    sample
}

fn malformed_samples(state: &SharedState) -> Vec<(&'static str, Value)> {
    let mut added = unpriced("example-lookup");
    added["est_cost_nanos"] = json!(1_200_000);
    let member = |name: &str, value: Value| {
        let mut params = unpriced("example-invalid");
        params[name] = value;
        params
    };
    let mut media = member(
        "media",
        json!({"kind":"speech", "use":"stack", "provider":"example-provider",
            "model":"example-model", "output":"one greeting"}),
    );
    media["kind"] = json!("media");
    [
        ("malformed-added-estimate.json", added, "est_cost_nanos"),
        (
            "malformed-null-estimate.json",
            member("est_cost_nanos", Value::Null),
            "est_cost_nanos",
        ),
        (
            "malformed-max-cost.json",
            member("max_cost_nanos", json!(1_200_000)),
            "max_cost_nanos",
        ),
        (
            "malformed-hold-id.json",
            member("hold_id", json!("example-hold")),
            "hold_id",
        ),
        ("malformed-media.json", media, "media"),
    ]
    .into_iter()
    .map(|(name, params, field)| {
        let sample = exchange(state, &params, NOW + 2);
        assert_eq!(sample["reply"]["code"], "malformed", "{name}");
        assert_eq!(sample["reply"]["detail"], json!({"field":field}), "{name}");
        (name, sample)
    })
    .collect()
}

#[test]
fn budget_unpriced_v1_served_vectors() {
    let state = five_dollar_limit("refuse", 0);
    let lookup = unpriced("example-lookup");
    let allow = exchange(&state, &lookup, NOW);
    let repeat = exchange(&state, &lookup, NOW + 1);
    assert_eq!(repeat, allow);
    let malformed = malformed_samples(&state);

    assert!(state.flush_budget_mirror().unwrap());
    state.reset_budget_watch_clock_for_test();
    let status = json!({
        "request": {"method": OP_LIMITS_STATUS, "params": {}},
        "reply": {"result": status(&state, AFTER_EXPIRY)},
    });
    assert_eq!(status["reply"]["result"]["unknown_cost_requests"], 1);

    let reached = five_dollar_limit("refuse", 5 * DOLLAR);
    let refuse = exchange(&reached, &lookup, NOW);
    assert_eq!(refuse["reply"]["result"]["decision"], "refuse");

    let asking = five_dollar_limit("card", 5 * DOLLAR);
    let pending = exchange(&asking, &lookup, NOW);
    let card_id = pending["reply"]["result"]["card_id"].as_str().unwrap();
    let mut card = asking.with_budget_ledger(|ledger, _, _| ledger.cards()[card_id].clone());
    card.card_id = "example-card".into();
    card.explain_no_answer = true;
    let filing = json!({"method":"consent.request", "params":cards::filing(&card).unwrap()});

    let mut samples = BTreeMap::from([
        (
            "allow-with-hold.json",
            named(allow, "hold_id", "example-hold"),
        ),
        (
            "allow-repeat.json",
            named(repeat, "hold_id", "example-hold"),
        ),
        ("refuse-at-limit.json", refuse),
        (
            "pending-at-limit.json",
            named(pending, "card_id", "example-card"),
        ),
        ("card-filing.json", filing),
        ("status-unknown-cost.json", status),
    ]);
    samples.extend(malformed);
    check_or_export(samples);
}

fn check_or_export(samples: BTreeMap<&str, Value>) {
    let dir = sample_dir(SET);
    let export = std::env::var_os("ASTROCYTE_WRITE_BUDGET_UNPRICED_VECTORS").map(PathBuf::from);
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
        let mut bytes = serde_json::to_vec_pretty(&sample).unwrap();
        bytes.push(b'\n');
        writeln!(hashes, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        check_or_export(name, &bytes);
    }
    check_or_export("SHA256SUMS", hashes.as_bytes());
}
