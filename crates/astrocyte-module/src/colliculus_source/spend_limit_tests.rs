use super::*;
use crate::ops::{dispatch_with_clock, OP_BUDGET_RELEASE, OP_LIMITS_STATUS, OP_VERDICT};

const START: i64 = 1_000;
const MINUTE: i64 = 60_000;

macro_rules! vector {
    ($name:literal) => {
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/test-vectors/colliculus-spend-limit-v1/astro/",
            $name
        ))
    };
}

fn status(state: &SharedState, now: i64) -> Value {
    dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || now).unwrap()
}

fn replay(name: &str, requests: &str) -> (SharedState, String, bool) {
    let state = test_state();
    let mut config = state.desired_config();
    config.spend_limits = serde_json::from_value(json!({"overall":{"day_usd":1}})).unwrap();
    state.publish_desired(config, 1);
    state.reconcile_budget_in_utc_for_test(START);

    let mut placement = String::new();
    let mut hold = String::new();
    let mut reserved = 0;
    let mut released = false;
    for (index, line) in requests.lines().enumerate() {
        let frame: Value = serde_json::from_str(line).unwrap();
        let method = frame["method"].as_str().unwrap();
        let mut params = frame["params"].clone();
        if index == 0 {
            assert_eq!(method, OP_VERDICT, "{name}");
            assert!(params.get("hold_id").is_none(), "{name}");
            placement = params["request_id"].as_str().unwrap().into();
        } else {
            let fixture = if name == "unsent-job" { "unsent" } else { name };
            assert_eq!(params["hold_id"], format!("example-{fixture}-hold"));
            params["hold_id"] = json!(hold);
        }
        // A live extension is sent one minute after placement. Releases are
        // sent just after the extension (or after placement for an unsent job).
        let now = match (method, index) {
            (OP_VERDICT, 0) => START,
            (OP_VERDICT, 1) => START + MINUTE,
            (OP_BUDGET_RELEASE, 1 | 2) => START + MINUTE + 1,
            _ => panic!("{name}: unexpected request at line {}: {line}", index + 1),
        };
        let reply = dispatch_with_clock(&state, method, params.clone(), || now)
            .unwrap_or_else(|error| panic!("{name}, line {}: {error:?}", index + 1));
        if method == OP_VERDICT {
            assert_eq!(reply["decision"], "allow", "{name}, line {}", index + 1);
            let id = reply["hold_id"].as_str().unwrap();
            if index == 0 {
                hold = id.into();
            } else {
                assert_eq!(params["request_id"], format!("{placement}:minute-1"));
                assert_eq!(id, hold, "{name}: extension must reuse the placement hold");
            }
            assert_eq!(reply["hold_expires_at_ms"], now + 30 * MINUTE, "{name}");
            reserved += params["est_cost_nanos"].as_u64().unwrap();
        } else {
            assert_eq!(reply, json!({"released":true}), "{name}");
            released = true;
        }
        assert_eq!(
            status(&state, now)["overall"]["day"]["held_nanos"],
            reserved,
            "{name}, line {}",
            index + 1
        );
        if released {
            assert_eq!(
                status(&state, now + 2 * MINUTE - 1)["overall"]["day"]["held_nanos"],
                reserved,
                "{name}"
            );
            assert_eq!(
                status(&state, now + 2 * MINUTE)["overall"]["day"]["held_nanos"],
                0,
                "{name}"
            );
        }
    }
    assert!(!placement.is_empty(), "{name}: no placement request");
    (state, placement, released)
}

fn drain_usage(
    state: &SharedState,
    name: &str,
    placement: &str,
    record: &Value,
    credential: Option<&str>,
) {
    assert_eq!(record["budget_request_id"], placement, "{name}");
    let peer = Peer::start(fixed_page(vec![json!({"seq":1,"record":record})]));
    let source = peer.source();
    source
        .drain_for_health(state, START + MINUTE + 1, &AtomicBool::new(false))
        .unwrap();
    assert_eq!(count(state, "usage_event"), 1, "{name}");
    assert_eq!(count(state, "set_aside_record"), 0, "{name}");
    assert_eq!(count(state, "budget_event_link"), 1, "{name}");
    assert_eq!(peer.calls("usage.ack").len(), 1, "{name}");
    let link: (
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
    ) = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT e.producer_ref, l.request_id, l.agent_id, l.project_id, l.credential_id
                 FROM usage_event e JOIN budget_event_link l ON l.event_id=e.event_key",
                [],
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
    assert_eq!(link.0, record["record_id"].as_str().unwrap(), "{name}");
    assert_eq!(link.1, placement, "{name}");
    assert_eq!(link.2, None, "{name}: the hold named no Alfonso");
    assert_eq!(link.3, None, "{name}: the hold named no project");
    assert_eq!(link.4.as_deref(), credential, "{name}");
}

fn assert_priced_scopes(state: &SharedState, expected: u64, caller_agent: Option<&str>) {
    let now = START + 3 * MINUTE + 1;
    state
        .install_catalog(Some(
            CatalogClient::connect(Arc::new(VoiceCallCatalog)).unwrap(),
        ))
        .unwrap();
    let pass = crate::refresher::run_pricing_pass(state, now, &AtomicBool::new(false)).unwrap();
    assert_eq!(pass.priced, 1);
    state.reconcile_budget_in_utc_for_test(now);
    let result = status(state, now);
    assert_eq!(result["overall"]["day"]["priced_nanos"], expected);
    assert_eq!(result["overall"]["day"]["held_nanos"], 0);
    assert_eq!(result["overall"]["day"]["estimated_nanos"], 0);
    let sign_ins = result["sign_in"].as_object().unwrap();
    assert_eq!(sign_ins.len(), 1);
    assert_eq!(
        sign_ins["invented-credential"]["day"]["priced_nanos"],
        expected
    );
    let alfonsos = result["alfonso"].as_object().unwrap();
    if let Some(agent) = caller_agent {
        assert_eq!(alfonsos.len(), 1);
        assert_eq!(alfonsos[agent]["day"]["priced_nanos"], expected);
    } else {
        assert!(alfonsos.is_empty(), "{alfonsos:?}");
    }
    assert!(result["project"].as_object().unwrap().is_empty());
}

#[test]
fn colliculus_spend_limit_job_samples_link_usage_to_the_placement() {
    let (state, placement, released) = replay("job", vector!("job.requests.jsonl"));
    assert!(!released);
    let record = serde_json::from_str(vector!("job.usage.json")).unwrap();
    drain_usage(&state, "job.usage.json", &placement, &record, None);
    assert_eq!(
        status(&state, START)["overall"]["day"]["held_nanos"],
        100_000
    );
}

#[test]
fn colliculus_spend_limit_unsent_job_sample_releases_without_usage() {
    let (state, _, released) = replay("unsent-job", vector!("unsent-job.requests.jsonl"));
    assert!(released);
    assert_eq!(count(&state, "usage_event"), 0);
    assert_eq!(count(&state, "budget_event_link"), 0);
}

#[test]
fn colliculus_spend_limit_stream_samples_extend_link_and_count_without_an_alfonso() {
    let (state, placement, released) = replay("stream", vector!("stream.requests.jsonl"));
    assert!(released);
    let record = serde_json::from_str(vector!("stream.usage.json")).unwrap();
    drain_usage(
        &state,
        "stream.usage.json",
        &placement,
        &record,
        Some("invented-credential"),
    );
    assert_priced_scopes(&state, 10_000_000, None);
}

#[test]
fn colliculus_spend_limit_call_samples_extend_and_link_with_or_without_an_alfonso() {
    let requests = vector!("call.requests.jsonl");
    let record: Value = serde_json::from_str(vector!("call.usage.json")).unwrap();
    let (state, placement, released) = replay("call", requests);
    assert!(released);
    drain_usage(
        &state,
        "call.usage.json",
        &placement,
        &record,
        Some("invented-credential"),
    );
    // The call's usage record names a caller agent even though the hold did not.
    assert_priced_scopes(&state, 150_000_000, Some("invented-agent"));

    let (state, placement, _) = replay("call", requests);
    let mut anonymous = record;
    anonymous.as_object_mut().unwrap().remove("caller");
    drain_usage(
        &state,
        "call without caller",
        &placement,
        &anonymous,
        Some("invented-credential"),
    );
    assert_priced_scopes(&state, 150_000_000, None);
}
