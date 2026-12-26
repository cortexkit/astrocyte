use std::fmt::Write as _;

use subc_client_rs::HandlerOutcome;
use subc_protocol::ErrorBody;

use super::*;
use crate::ops::{budget_verdict_for_module_with_clock, OpResult};
use crate::route_reply;

const SET: &str = "budget-card-never-v1";
const SPENDER: &str = "magic-context";
const REQUEST: &str = "example-embedding";
const MALFORMED_REPLY: &[u8] =
    br#"{"code":"malformed","message":"Malformed budget request","detail":{"field":"card"}}"#;

fn limited_state(at_limit: &str) -> SharedState {
    let state = test_state();
    limits(
        &state,
        json!({"project":{(PROJECT):{"day_usd":0.01}},"at_limit":at_limit}),
    );
    state.reconcile_budget_at(NOW, zone("UTC"));
    state.publish_card_capabilities(Some(cards::tests::capabilities_with_presence(true)));
    state
}

fn embedding(id: &str, nanos: u64) -> Value {
    json!({
        "request_id": id, "kind":"embedding", "est_cost_nanos":nanos,
        "project_id":PROJECT, "credential_id":"apikey:voyage", "card":"never"
    })
}

fn exchange(method: &str, params: &Value, outcome: OpResult) -> Value {
    let body = match route_reply::from_dispatch(method, outcome) {
        HandlerOutcome::Response(body) => body,
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => {
            let body =
                serde_json::to_vec(&ErrorBody::new(code, message).with_detail(detail)).unwrap();
            assert_eq!(body, MALFORMED_REPLY);
            body
        }
        _ => panic!("expected a served reply to {method}"),
    };
    json!({
        "request":{"method":method,"params":params},
        "reply":serde_json::from_slice::<Value>(&body).unwrap(),
    })
}

fn verdict_exchange(params: &Value, outcome: OpResult) -> Value {
    let mut sample = exchange(OP_VERDICT, params, outcome);
    sample["spender_principal"] = json!(SPENDER);
    sample
}

fn dispatch_exchange(state: &SharedState, method: &str, params: Value, now: i64) -> Value {
    exchange(
        method,
        &params,
        dispatch_with_clock(state, method, params.clone(), || now),
    )
}

fn assert_linked_charge(state: &SharedState, event_id: &str, hold_id: &str) -> i64 {
    let linked: (String, String, String, Option<String>, i64) = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT l.request_id,h.hold_id,l.project_id,l.agent_id,c.charge_nanos
                 FROM usage_event e JOIN budget_event_link l ON e.event_key=l.event_id
                 JOIN budget_hold h ON h.request_id=l.request_id
                 JOIN priced_charge c ON c.event_key=e.event_key
                 WHERE e.event_id=?1 AND c.outcome='priced'",
                [event_id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(
        linked,
        (REQUEST.into(), hold_id.into(), PROJECT.into(), None, 720)
    );
    linked.4
}

fn embedding_samples() -> [(&'static str, Value); 3] {
    let state = limited_state("card");
    let params = embedding(REQUEST, 1_500);
    let mut allow = verdict_exchange(
        &params,
        budget_verdict_for_module_with_clock(&state, &params, SPENDER, || NOW),
    );
    let hold_id = hold(&allow["reply"]["result"]).to_owned();

    let mut release = dispatch_exchange(
        &state,
        OP_BUDGET_RELEASE,
        json!({"hold_id":hold_id}),
        NOW + 1,
    );
    assert_eq!(release["reply"]["result"], json!({"released":true}));
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_request(REQUEST).unwrap().is_released());
    });

    let mut ingest = dispatch_exchange(
        &state,
        OP_EVENT_INGEST,
        json!({
            "producer":"magic-context", "producer_ref":"example-usage", "budget_request_id":REQUEST,
            "charge_basis":"metered_api", "occurred_at_ms":NOW + 2, "provider":"voyage", "model":"voyage-4",
            "account_ref":"apikey:voyage", "owner":{"project_id":PROJECT},
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"provider","quantity_units":12,"quantity_exponent":0}]
        }),
        NOW + 2,
    );
    assert_eq!(ingest["reply"]["result"]["disposition"], "recorded");
    let event_id = ingest["reply"]["result"]["event_id"].as_str().unwrap();
    state
        .install_catalog(Some(
            CatalogClient::connect(Arc::new(VoyageCatalog)).unwrap(),
        ))
        .unwrap();
    assert_eq!(
        crate::refresher::price_unpriced_events(&state, NOW + 3, &AtomicBool::new(false)).unwrap(),
        1
    );
    assert!(state.flush_budget_mirror().unwrap());
    let charge_nanos = assert_linked_charge(&state, event_id, &hold_id);

    allow["reply"]["result"]["hold_id"] = json!("example-hold");
    release["request"]["params"]["hold_id"] = json!("example-hold");
    ingest["reply"]["result"]["event_id"] = json!("example-event");
    ingest["ledger_link"] =
        json!({"request_id":REQUEST,"hold_id":"example-hold","charge_nanos":charge_nanos});
    [
        ("allow-with-hold.json", allow),
        ("release-hold.json", release),
        ("ingest-linked-spend.json", ingest),
    ]
}

fn at_limit_samples() -> [(&'static str, Value); 3] {
    let card_mode = limited_state("card");
    let refuse_mode = limited_state("refuse");
    let params = embedding("example-embedding-at-limit", 15_000_000);
    let refused = verdict_exchange(
        &params,
        budget_verdict_for_module_with_clock(&card_mode, &params, SPENDER, || NOW),
    );
    assert_eq!(refused["reply"]["result"]["decision"], "refuse");
    let ordinary = verdict_exchange(
        &params,
        budget_verdict_for_module_with_clock(&refuse_mode, &params, SPENDER, || NOW),
    );
    assert_eq!(ordinary["reply"], refused["reply"]);

    let mut waiting = params;
    waiting.as_object_mut().unwrap().remove("card");
    let mut pending = verdict_exchange(
        &waiting,
        budget_verdict_for_module_with_clock(&card_mode, &waiting, SPENDER, || NOW + 1),
    );
    let result = &mut pending["reply"]["result"];
    assert_eq!(result["decision"], "pending");
    assert!(result["card_id"].is_string());
    assert_eq!(result["limit"], refused["reply"]["result"]["limit"]);
    result["card_id"] = json!("example-card");
    [
        ("refuse-no-card.json", refused),
        ("refuse-at-limit.json", ordinary),
        ("pending-without-policy.json", pending),
    ]
}

fn malformed_samples() -> [(&'static str, Value); 2] {
    let state = limited_state("card");
    let mut unknown = embedding("example-invalid-embedding", 15_000_000);
    unknown["card"] = json!("later");
    let mut media = embedding("example-invalid-media", 15_000_000);
    media["kind"] = json!("media");
    [
        ("malformed-unknown-card.json", unknown),
        ("malformed-media-card.json", media),
    ]
    .map(|(name, params)| {
        let reply = verdict_exchange(
            &params,
            budget_verdict_for_module_with_clock(&state, &params, SPENDER, || {
                panic!("a malformed request must not reach admission")
            }),
        );
        assert_no_acknowledgement(&state, params["request_id"].as_str().unwrap());
        (name, reply)
    })
}

#[test]
fn budget_card_never_v1_served_vectors() {
    let dir = sample_dir(SET);
    let export = std::env::var_os("ASTROCYTE_WRITE_BUDGET_CARD_NEVER_VECTORS").map(PathBuf::from);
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
    for name in [
        "README.md",
        "SOURCE.md",
        "role-budget-verdict-request-card-never.json",
        "role-budget-verdict-refuse-card-never.json",
    ] {
        let bytes = std::fs::read(dir.join(name)).unwrap();
        writeln!(hashes, "{:x}  {name}", Sha256::digest(bytes)).unwrap();
    }
    for (name, mut sample) in BTreeMap::from_iter(
        at_limit_samples()
            .into_iter()
            .chain(embedding_samples())
            .chain(malformed_samples()),
    ) {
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
