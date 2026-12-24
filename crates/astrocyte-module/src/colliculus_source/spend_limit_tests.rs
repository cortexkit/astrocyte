use super::*;
use crate::ops::{
    budget_verdict_for_module_with_clock, dispatch_with_clock, OP_BUDGET_RELEASE, OP_LIMITS_STATUS,
    OP_VERDICT,
};

const START: i64 = 1_000;
const MINUTE: i64 = 60_000;
const USAGE_AT: i64 = START + MINUTE + 1;

macro_rules! vector {
    ($name:literal) => {
        include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/test-vectors/colliculus-spend-limit-v1/astro/",
            $name
        ))
    };
}

#[test]
fn colliculus_spend_limit_vectors_match_upstream_checksums() {
    use sha2::{Digest, Sha256};

    let directory =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-vectors/colliculus-spend-limit-v1");
    let manifest = std::fs::read(directory.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "46c1ed76545bb216f0e070fe5a7b5c6c5a1114eae668b57cd91ec9379bbdcaf2"
    );
    let listed: Vec<_> = std::str::from_utf8(&manifest)
        .unwrap()
        .lines()
        .map(|line| line.split_once("  ").unwrap())
        .filter(|(_, path)| path.starts_with("astro/"))
        .map(|(expected, path)| {
            let bytes = std::fs::read(directory.join(path)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(&bytes)), expected, "{path}");
            path
        })
        .collect();
    assert_eq!(
        listed,
        [
            "astro/README.md",
            "astro/call.requests.jsonl",
            "astro/call.usage.json",
            "astro/job.requests.jsonl",
            "astro/job.usage.json",
            "astro/stream.requests.jsonl",
            "astro/stream.usage.json",
            "astro/unsent-job.requests.jsonl",
        ]
    );
}

fn status(state: &SharedState, now: i64) -> Value {
    dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || now).unwrap()
}

fn verdict(state: &SharedState, params: &Value, now: i64) -> crate::ops::OpResult {
    // The reserved route passes the module ID verified by the daemon to this dispatch.
    budget_verdict_for_module_with_clock(state, params, SOURCE_KEY, || now)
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
            (OP_BUDGET_RELEASE, 1 | 2) => USAGE_AT,
            _ => panic!("{name}: unexpected request at line {}: {line}", index + 1),
        };
        let reply = if method == OP_VERDICT {
            verdict(&state, &params, now)
        } else {
            dispatch_with_clock(&state, method, params.clone(), || now)
        }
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

fn drain_usage(state: &SharedState, record: &Value, seq: u64) {
    let peer = Peer::start(fixed_page(vec![json!({"seq":seq,"record":record})]));
    peer.source()
        .drain_for_health(state, USAGE_AT, &AtomicBool::new(false))
        .unwrap();
    assert_eq!(count(state, "usage_event"), 1);
    assert_eq!(count(state, "set_aside_record"), 0);
    assert_eq!(count(state, "rejected_delivery"), 0);
    assert_eq!(count(state, "redelivery_log"), 0);
    let acks = peer.calls("usage.ack");
    assert_eq!(acks.len(), 1);
    assert_eq!(acks[0]["params"]["through_seq"], seq);
}

fn assert_stamp(state: &SharedState, record: &Value) {
    let stamp = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT s.budget_request_id, s.agent_id, s.project_id FROM budget_event_stamp s
                 JOIN usage_event e ON e.event_key=s.event_id WHERE e.producer_ref=?1",
                [record["record_id"].as_str().unwrap()],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                    ))
                },
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(count(state, "budget_event_stamp"), 1);
    assert_eq!(stamp.0, record["budget_request_id"].as_str().unwrap());
    assert_eq!((stamp.1, stamp.2), (None, None));
}

fn assert_link(state: &SharedState, placement: &str, record: &Value, credential: Option<&str>) {
    let name = record["record_id"].as_str().unwrap();
    assert_eq!(record["budget_request_id"], placement, "{name}");
    assert_eq!(count(state, "budget_event_link"), 1, "{name}");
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
    assert_eq!(link.0, name);
    assert_eq!(link.1, placement, "{name}");
    assert_eq!(link.2, None, "{name}: the hold named no Fonso");
    assert_eq!(link.3, None, "{name}: the hold named no project");
    assert_eq!(link.4.as_deref(), credential, "{name}");
}

struct SpendLimitCatalog;

impl CatalogConnection for SpendLimitCatalog {
    fn catalog_status(
        &self,
        _: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
        Ok(serde_json::from_value(json!({
            "source":"spend-limit-fixture", "catalog_version":1,
            "history_begins_at_ms":0, "model_count":2, "era_count":2, "recent_polls":[]
        }))
        .unwrap())
    }

    fn catalog_get(
        &self,
        request: fusiform_protocol::CatalogGetRequest,
    ) -> Result<fusiform_protocol::CatalogGetResponse, CatalogCallError> {
        // Price both models above their holds so status can show the full reservation cleared.
        let per_second = |units: i64| {
            json!({"state":"priced", "units":units, "exponent":9, "currency":"USD",
                "per":1, "increment":{"kind":"none"}, "minimum_quantity":{"kind":"none"},
                "unit_provenance":{"kind":"stated"}})
        };
        Ok(serde_json::from_value(json!({
            "source":"spend-limit-fixture", "resolved_at_ms":request.at_ms, "catalog_version":1,
            "models":{
                "fixture/fixture-model":{"rate.input_audio.per_second":per_second(1_000_000)},
                "openai/gpt-live-transcribe":{"rate.input_audio.per_second":per_second(12_000_000)}
            },
            "withheld":[], "uncertain":[], "overridden":[]
        }))
        .unwrap())
    }
}

fn price_usage(state: &SharedState) {
    state
        .install_catalog(Some(
            CatalogClient::connect(Arc::new(SpendLimitCatalog)).unwrap(),
        ))
        .unwrap();
    let pass =
        crate::refresher::run_pricing_pass(state, USAGE_AT, &AtomicBool::new(false)).unwrap();
    assert_eq!(pass.priced, 1);
    state.reconcile_budget_in_utc_for_test(USAGE_AT);
}

fn assert_priced_scopes(
    result: &Value,
    expected: u64,
    credential: Option<&str>,
    caller_agent: Option<&str>,
) {
    assert_eq!(result["overall"]["day"]["priced_nanos"], expected);
    assert_eq!(result["overall"]["day"]["held_nanos"], 0);
    assert_eq!(result["overall"]["day"]["estimated_nanos"], 0);
    let sign_ins = result["sign_in"].as_object().unwrap();
    if let Some(credential) = credential {
        assert_eq!(sign_ins.len(), 1);
        assert_eq!(sign_ins[credential]["day"]["priced_nanos"], expected);
    } else {
        assert!(sign_ins.is_empty(), "{sign_ins:?}");
    }
    let alfonsos = result["alfonso"].as_object().unwrap();
    if let Some(agent) = caller_agent {
        assert_eq!(alfonsos.len(), 1);
        assert_eq!(alfonsos[agent]["day"]["priced_nanos"], expected);
    } else {
        assert!(alfonsos.is_empty(), "{alfonsos:?}");
    }
    assert!(result["project"].as_object().unwrap().is_empty());
}

fn assert_priced_hold(
    state: &SharedState,
    placement: &str,
    record: &Value,
    reserved: u64,
    priced: u64,
    credential: Option<&str>,
    caller_agent: Option<&str>,
) {
    // The sign-in that the record names paid, whether or not the check named it.
    let sign_in = record["credential_ref"].as_str();
    drain_usage(state, record, 1);
    assert_link(state, placement, record, credential);
    assert_stamp(state, record);

    let before = status(state, USAGE_AT);
    assert_eq!(before["overall"]["day"]["held_nanos"], reserved);
    assert_eq!(before["overall"]["day"]["priced_nanos"], 0);
    price_usage(state);
    let priced_status = status(state, USAGE_AT);
    assert_priced_scopes(&priced_status, priced, sign_in, caller_agent);

    drain_usage(state, record, 2);
    assert_link(state, placement, record, credential);
    assert_stamp(state, record);
    assert_eq!(count(state, "measurement"), 1);
    assert_eq!(count(state, "priced_charge"), 1);
    assert_eq!(count(state, "pricing_pending"), 0);
    state.reconcile_budget_in_utc_for_test(USAGE_AT);
    assert_priced_scopes(&status(state, USAGE_AT), priced, sign_in, caller_agent);
}

#[test]
fn colliculus_spend_limit_job_samples_link_usage_to_the_placement() {
    let (state, placement, released) = replay("job", vector!("job.requests.jsonl"));
    assert!(!released);
    let record = serde_json::from_str(vector!("job.usage.json")).unwrap();
    assert_priced_hold(&state, &placement, &record, 100_000, 1_000_000, None, None);
}

#[test]
fn colliculus_spend_limit_unsent_job_sample_releases_without_usage() {
    let (state, _, released) = replay("unsent-job", vector!("unsent-job.requests.jsonl"));
    assert!(released);
    assert_eq!(count(&state, "usage_event"), 0);
    assert_eq!(count(&state, "budget_event_stamp"), 0);
    assert_eq!(count(&state, "budget_event_link"), 0);
    assert_priced_scopes(&status(&state, USAGE_AT + 2 * MINUTE), 0, None, None);
}

#[test]
fn colliculus_spend_limit_stream_samples_extend_link_and_count_without_an_alfonso() {
    let (state, placement, released) = replay("stream", vector!("stream.requests.jsonl"));
    assert!(released);
    let record = serde_json::from_str(vector!("stream.usage.json")).unwrap();
    assert_priced_hold(
        &state,
        &placement,
        &record,
        12_000_000,
        15_000_000,
        Some("invented-credential"),
        None,
    );
}

#[test]
fn colliculus_spend_limit_call_samples_extend_and_link_with_or_without_an_alfonso() {
    let requests = vector!("call.requests.jsonl");
    let record: Value = serde_json::from_str(vector!("call.usage.json")).unwrap();
    let (state, placement, released) = replay("call", requests);
    assert!(released);
    // The call's usage record names a caller agent even though the hold did not.
    assert_priced_hold(
        &state,
        &placement,
        &record,
        12_000_000,
        225_000_000,
        Some("invented-credential"),
        Some("invented-agent"),
    );

    let (state, placement, _) = replay("call", requests);
    let mut anonymous = record;
    anonymous.as_object_mut().unwrap().remove("caller");
    assert_priced_hold(
        &state,
        &placement,
        &anonymous,
        12_000_000,
        225_000_000,
        Some("invented-credential"),
        None,
    );
}

#[test]
fn colliculus_spend_limit_unmatched_usage_is_stamped_without_a_link() {
    let state = test_state();
    let frame: Value = serde_json::from_str(vector!("job.requests.jsonl").trim()).unwrap();
    let record: Value = serde_json::from_str(vector!("job.usage.json")).unwrap();
    assert_eq!(frame["params"]["request_id"], record["budget_request_id"]);
    assert_eq!(
        verdict(&state, &frame["params"], START).unwrap(),
        json!({"decision":"allow"})
    );

    drain_usage(&state, &record, 1);
    assert_eq!(count(&state, "budget_hold"), 0);
    assert_eq!(count(&state, "budget_event_link"), 0);
    assert_stamp(&state, &record);
    price_usage(&state);
    let sign_in = record["credential_ref"].as_str();
    assert_priced_scopes(&status(&state, USAGE_AT), 1_000_000, sign_in, None);
}

#[test]
fn colliculus_spend_limit_usage_without_budget_id_keeps_caller_and_pricing() {
    let state = test_state();
    let mut record: Value = serde_json::from_str(vector!("call.usage.json")).unwrap();
    record.as_object_mut().unwrap().remove("budget_request_id");

    drain_usage(&state, &record, 1);
    assert_eq!(count(&state, "budget_event_stamp"), 0);
    assert_eq!(count(&state, "budget_event_link"), 0);
    price_usage(&state);
    assert_priced_scopes(
        &status(&state, USAGE_AT),
        225_000_000,
        Some("invented-credential"),
        Some("invented-agent"),
    );
}
