use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{atomic::AtomicBool, Arc};

use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use fusiform_protocol::{CatalogGetRequest, CatalogGetResponse, StatusRequest, StatusResponse};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

use super::super::harness_drain::HarnessSource;
use super::super::opencode_thalamus_source::OpenCodeThalamusSource;
use super::super::pi_thalamus_source::PiThalamusSource;
use super::super::price_unpriced_events;
use super::ThalamusPayerSource;
use crate::state::{test_state, SharedState};
use crate::test_support::thalamus_payer::{insert_recorded_row, open_store};

const AT: i64 = 1_796_261_881_000;
const OWNER: &str = "payer-refusal-replay";
const REQUESTED: &str = "claude-opus-5-5";
const FALLBACK: &str = "claude-opus-4-8";
const BASIS: &str = "subscription_included";
const LEGACY: &str = "payer-refusal-fallback-2.18-v1";
const RELEASED: &str = "payer-refusal-fallback-2.18.0-v1";
const NEXT: &str = "payer-refusal-fallback-2.18-v2";

fn vectors(set: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/vectors")
        .join(set)
}

#[test]
fn vector_bytes_are_pinned() {
    for (set, manifest_hash) in [
        (
            LEGACY,
            "2c598005ff7160d3f4aff501eacc13764e20020acb09061154c0399f95b626d2",
        ),
        (
            RELEASED,
            "093a8992d884b8173a691c7b53c139d579618c0c4c4e5723b1ce81496a7f100c",
        ),
        (
            NEXT,
            "680badfca95b73c8d108ecb6a0763724396571aa131443b66e105b03d1df85d9",
        ),
    ] {
        let dir = vectors(set);
        let sums = fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(sums.as_bytes())),
            manifest_hash,
            "{set}/SHA256SUMS"
        );
        for line in sums.lines() {
            let (expected, path) = line.split_once("  ").unwrap();
            let bytes = fs::read(dir.join(path)).unwrap();
            assert_eq!(
                format!("{:x}", Sha256::digest(bytes)),
                expected,
                "{set}/{path}"
            );
        }
    }
}

fn text<'a>(row: &'a Value, key: &str) -> &'a str {
    row[key].as_str().unwrap_or_else(|| panic!("missing {key}"))
}

fn declare(path: &Path, root: Value) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, json!({"version":1,"roots":[root]}).to_string()).unwrap();
}

pub(super) fn write_opencode(home: &Path, capture: &Value, session: &str) {
    let roots = home.join("cortexkit/thalamus-harness/opencode-sessions");
    let folder = roots.join(session);
    fs::create_dir_all(&folder).unwrap();
    let db = Connection::open(folder.join("opencode.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE session_v2(id TEXT PRIMARY KEY,directory TEXT,path TEXT);
         CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
             type TEXT NOT NULL,seq INTEGER NOT NULL,time_created INTEGER NOT NULL,
             time_updated INTEGER NOT NULL,data TEXT NOT NULL);",
    )
    .unwrap();
    db.execute(
        "INSERT INTO session_v2 VALUES (?1,'/repo','/repo')",
        [session],
    )
    .unwrap();
    for row in capture["session_message"].as_array().unwrap() {
        db.execute(
            "INSERT INTO session_message VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![
                text(row, "id"),
                text(row, "session_id"),
                text(row, "type"),
                row["seq"].as_i64().unwrap(),
                row["time_created"].as_i64().unwrap(),
                row["time_updated"].as_i64().unwrap(),
                row["data"].to_string(),
            ],
        )
        .unwrap();
    }
    assert!(capture["session_part"].as_array().unwrap().is_empty());
    declare(
        &roots.join("roots.json"),
        json!({"path":folder,"session_ref":session,"owner_principal":OWNER,"state":"active"}),
    );
}

pub(super) fn write_pi(home: &Path, capture: &Value, session: &str) {
    let harness = home.join("cortexkit/thalamus-harness");
    let folder = harness.join("pi-sessions").join(session);
    fs::create_dir_all(&folder).unwrap();
    let lines = capture["journal"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| format!("{entry}\n"))
        .collect::<String>();
    fs::write(folder.join("session.jsonl"), lines).unwrap();
    declare(
        &harness.join("pi/roots.json"),
        json!({"path":folder,"session":session,"owner_session":session,
            "owner_principal":OWNER,"state":"active"}),
    );
}

#[derive(Debug, PartialEq, Eq)]
struct RecordedCall {
    reference: String,
    provider: Option<String>,
    model: Option<String>,
    payer_kind: Option<String>,
    charge_basis: String,
    measurements: Vec<(String, String, i64, i64)>,
    charges: Vec<(String, Option<i64>)>,
}

fn recorded_calls(state: &SharedState) -> Vec<RecordedCall> {
    state
        .with_conn(|conn| {
            let mut events = conn.prepare(
                "SELECT e.event_key,e.producer_ref,e.provider,e.model,p.request_kind,e.charge_basis
                 FROM usage_event e LEFT JOIN thalamus_payer_record p ON p.attempt_id = (
                     SELECT r.attempt_id FROM thalamus_payer_record r
                     WHERE COALESCE(r.step_ref,r.attempt_id)=e.producer_ref ORDER BY r.seq LIMIT 1
                 )
                 ORDER BY p.seq,e.event_key",
            ).unwrap();
            let mut measurements = conn.prepare(
                "SELECT role,unit,quantity_units,quantity_exponent FROM measurement
                 WHERE event_key=?1 ORDER BY role,unit",
            ).unwrap();
            let mut charges = conn.prepare(
                "SELECT outcome,charge_nanos FROM priced_charge WHERE event_key=?1 ORDER BY role,unit",
            ).unwrap();
            Ok(events
                .query_map([], |row| {
                    let event_key: i64 = row.get(0)?;
                    Ok(RecordedCall {
                        reference: row.get(1)?,
                        provider: row.get(2)?,
                        model: row.get(3)?,
                        payer_kind: row.get(4)?,
                        charge_basis: row.get(5)?,
                        measurements: measurements
                            .query_map([event_key], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
                            .collect::<rusqlite::Result<_>>()?,
                        charges: charges
                            .query_map([event_key], |r| Ok((r.get(0)?, r.get(1)?)))?
                            .collect::<rusqlite::Result<_>>()?,
                    })
                }).unwrap()
                .collect::<rusqlite::Result<_>>().unwrap())
        })
        .unwrap()
}

struct ExpectedCall {
    model: &'static str,
    kind: &'static str,
    // input, output, cache read, cache write; None means no usage was reported.
    counts: Option<[i64; 4]>,
}

fn load(host: &str, case: &str) -> Value {
    load_from(LEGACY, host, case)
}

fn load_from(set: &str, host: &str, case: &str) -> Value {
    let path = vectors(set).join(format!("{host}/{case}.json"));
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn use_live_provider(host: &str, capture: &mut Value) {
    // The recording rig calls its Claude provider `claude`; live THALAMUS hosts
    // write `anthropic`. Change only the working transcript's provider id so
    // the replay exercises the same-provider join used by live hosts.
    match host {
        "oc2" => {
            for entry in capture["session_message"].as_array_mut().unwrap() {
                if entry["type"] == "assistant" {
                    assert_eq!(entry["data"]["model"]["providerID"], "claude");
                    entry["data"]["model"]["providerID"] = json!("anthropic");
                }
            }
        }
        "pi" => {
            for entry in capture["journal"].as_array_mut().unwrap() {
                if entry["message"]["role"] == "assistant" {
                    assert_eq!(entry["message"]["provider"], "claude");
                    entry["message"]["provider"] = json!("anthropic");
                }
            }
        }
        _ => unreachable!(),
    }
}

fn replay(host: &str, case: &str) {
    for set in [LEGACY, RELEASED, NEXT] {
        let mut capture = load_from(set, host, case);
        if set == LEGACY {
            use_live_provider(host, &mut capture);
        }
        replay_capture(set, host, case, &capture);
    }
}

fn replay_capture(set: &str, host: &str, case: &str, capture: &Value) {
    let calls = drain_capture(host, &format!("{set}/{case}"), capture);
    assert_calls(
        set,
        host,
        case,
        capture["payer_record"].as_array().unwrap(),
        calls,
    );
}

fn drain_capture(host: &str, case: &str, capture: &Value) -> Vec<RecordedCall> {
    drain_capture_with_catalog(host, case, capture, None)
}

fn drain_capture_with_catalog(
    host: &str,
    case: &str,
    capture: &Value,
    catalog: Option<CatalogClient>,
) -> Vec<RecordedCall> {
    let sample = format!("{host}/{case}");
    let rows = capture["payer_record"].as_array().unwrap();
    let session = text(&rows[0], "session");
    let harness = text(&rows[0], "harness");
    let temp = TempDir::new().unwrap();
    let home = fs::canonicalize(temp.path()).unwrap();
    let store = open_store(&home);
    store
        .execute(
            "INSERT INTO payer_session VALUES (?1,?2,?3,0)",
            params![harness, session, OWNER],
        )
        .unwrap();
    for (index, row) in rows.iter().enumerate() {
        // The helper assigns seq starting at 1 in an empty store.
        assert_eq!(row["seq"], json!(index + 1), "{sample}");
        insert_recorded_row(&store, row);
    }
    drop(store);

    let source: Box<dyn HarnessSource> = match host {
        "oc2" => {
            write_opencode(&home, capture, session);
            Box::new(OpenCodeThalamusSource::from_data_home(home.clone()))
        }
        "pi" => {
            write_pi(&home, capture, session);
            Box::new(PiThalamusSource::from_data_home(home.clone()))
        }
        _ => unreachable!(),
    };
    let state = test_state();
    if let Some(catalog) = catalog {
        state.install_catalog(Some(catalog)).unwrap();
    }
    let payer = ThalamusPayerSource::from_data_home(home);
    let stop = AtomicBool::new(false);
    let drain = |at| {
        assert_eq!(
            payer.drain_for_health(&state, at, &stop).unwrap(),
            None,
            "{sample}: payer drain"
        );
        assert_eq!(
            source.drain_for_health(&state, at, &stop).unwrap(),
            None,
            "{sample}: host drain"
        );
        price_unpriced_events(&state, at, &stop).unwrap();
    };
    drain(AT);
    let calls = recorded_calls(&state);
    drain(AT + 1);
    assert_eq!(
        recorded_calls(&state),
        calls,
        "{sample}: a repeat drain must not record more calls or charges"
    );
    calls
}

fn assert_calls(set: &str, host: &str, case: &str, rows: &[Value], calls: Vec<RecordedCall>) {
    const REFUSED: ExpectedCall = ExpectedCall {
        model: REQUESTED,
        kind: "resend_first_attempt",
        counts: Some([11, 17, 5, 222]),
    };
    const RETRY: ExpectedCall = ExpectedCall {
        model: FALLBACK,
        kind: "main",
        counts: Some([9, 29, 277, 0]),
    };
    const ROUND: ExpectedCall = ExpectedCall {
        model: FALLBACK,
        kind: "main",
        counts: Some([11, 29, 5, 222]),
    };

    let expected: &[_] = match case {
        "credited-retry" => &[REFUSED, RETRY, ROUND],
        "credited-retry-interleaved" => &[RETRY, REFUSED, ROUND],
        "refused-no-retry" => &[
            ExpectedCall {
                model: REQUESTED,
                kind: "main",
                counts: Some([11, 17, 5, 222]),
            },
            ExpectedCall {
                model: FALLBACK,
                kind: "failed_before_row",
                counts: None,
            },
        ],
        "plain-steps" => &[ExpectedCall {
            model: REQUESTED,
            kind: "main",
            counts: Some([11, 29, 5, 222]),
        }],
        _ => unreachable!(),
    };
    let sample = format!("{set}/{host}/{case}");
    for call in &calls {
        println!("{sample}: {call:?}");
    }
    assert_eq!(rows.len(), expected.len(), "{sample}: captured sends");
    assert_eq!(calls.len(), expected.len(), "{sample}: one call per send");
    for ((call, expected), row) in calls.iter().zip(expected).zip(rows) {
        let label = format!("{sample}/{}", text(row, "provider_request_id"));
        let reference = row["step_ref"]
            .as_str()
            .unwrap_or_else(|| text(row, "attempt_id"));
        assert_eq!(call.reference, reference, "{label}: event identity");
        assert_eq!(
            call.payer_kind.as_deref(),
            Some(expected.kind),
            "{label}: payer kind"
        );
        assert_eq!(call.charge_basis, BASIS, "{label}: charge basis");
        assert_eq!(
            call.provider.as_deref(),
            Some("anthropic"),
            "{label}: provider"
        );
        let mut measurements =
            expected
                .counts
                .map_or_else(Vec::new, |[input, output, read, write]| {
                    [
                        ("cache_read", read),
                        ("cache_write", write),
                        ("input", input),
                        ("output", output),
                    ]
                    .map(|(role, count)| (role.to_owned(), "token".to_owned(), count, 0))
                    .to_vec()
                });
        if host == "oc2" && expected.kind == "main" {
            measurements.push(("reasoning".to_owned(), "token".to_owned(), 0, 0));
        }
        assert_eq!(call.measurements, measurements, "{label}: role counts");
        if expected.counts.is_none() {
            assert!(
                call.charges.is_empty(),
                "{label}: unknown usage has no charge, even at zero"
            );
        }
    }
    let actual_models: Vec<_> = calls.iter().map(|call| call.model.as_deref()).collect();
    let serving_models: Vec<_> = expected.iter().map(|call| Some(call.model)).collect();
    assert_eq!(actual_models, serving_models, "{sample}: each call must be recorded under its serving model for pricing (payer sequence order)");
}

#[test]
fn opencode_credited_retry() {
    replay("oc2", "credited-retry");
}

#[test]
fn opencode_credited_retry_interleaved() {
    let case = "credited-retry-interleaved";
    // The queue capture contains only payer rows. Its step references point to
    // the transcript from the ordinary credited-retry capture.
    let mut capture = load_from(NEXT, "oc2", "credited-retry");
    capture["payer_record"] = load_from(NEXT, "oc2", case)["payer_record"].take();
    replay_capture(NEXT, "oc2", case, &capture);
}

#[test]
fn opencode_refused_no_retry() {
    replay("oc2", "refused-no-retry");
}

#[test]
fn opencode_plain_steps() {
    replay("oc2", "plain-steps");
}

#[test]
fn pi_credited_retry() {
    replay("pi", "credited-retry");
}

#[test]
fn pi_refused_no_retry() {
    replay("pi", "refused-no-retry");
}

#[test]
fn pi_plain_steps() {
    replay("pi", "plain-steps");
}

#[test]
fn raw_credited_retry_keeps_host_model_when_provider_ids_differ() {
    for host in ["oc2", "pi"] {
        let capture = load(host, "credited-retry");
        let calls = drain_capture(host, "raw-credited-retry", &capture);
        let actual: Vec<_> = calls
            .iter()
            .map(|call| (call.provider.as_deref(), call.model.as_deref()))
            .collect();
        assert_eq!(
            actual,
            [
                (Some("anthropic"), Some(REQUESTED)),
                (Some("claude"), Some(REQUESTED)),
                (Some("claude"), Some(REQUESTED))
            ],
            "{host}: only literal provider matches can take the payer model"
        );
    }
}

#[test]
fn opencode_antigravity_keeps_the_transcript_catalog_model() {
    let mut capture = load("oc2", "plain-steps");
    let model = "antigravity-gemini-4-hydrogen";
    let assistant = capture["session_message"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["type"] == "assistant")
        .unwrap();
    assistant["data"]["model"]["providerID"] = json!("google");
    assistant["data"]["model"]["id"] = json!(model);
    capture["payer_record"][0]["provider"] = json!("antigravity");
    capture["payer_record"][0]["model"] = json!("gemini-4-hydrogen-high");
    let calls = drain_capture("oc2", "antigravity", &capture);
    let [call] = calls.as_slice() else {
        panic!("expected one call, got {calls:?}")
    };
    assert_eq!(call.provider.as_deref(), Some("google"));
    assert_eq!(call.model.as_deref(), Some(model));
    assert_eq!(call.charge_basis, BASIS);
}

#[test]
fn disagreeing_serving_models_keep_the_transcript_model_and_payer_basis() {
    let mut capture = load("oc2", "plain-steps");
    use_live_provider("oc2", &mut capture);
    let rows = capture["payer_record"].as_array_mut().unwrap();
    rows[0]["model"] = json!(FALLBACK);
    let mut disagreeing = rows[0].clone();
    disagreeing["seq"] = json!(2);
    disagreeing["attempt_id"] = json!("260a6f34-6715-4588-9d8b-14de288b623c");
    disagreeing["model"] = json!("claude-sonnet-5-5");
    rows.push(disagreeing);
    let calls = drain_capture("oc2", "disagreeing-models", &capture);
    let [call] = calls.as_slice() else {
        panic!("expected one call, got {calls:?}")
    };
    assert_eq!(call.model.as_deref(), Some(REQUESTED));
    assert_eq!(call.charge_basis, BASIS);
}

#[test]
fn empty_payer_model_keeps_the_transcript_model() {
    let mut capture = load("oc2", "plain-steps");
    use_live_provider("oc2", &mut capture);
    capture["payer_record"][0]["model"] = json!("");
    let calls = drain_capture("oc2", "empty-payer-model", &capture);
    let [call] = calls.as_slice() else {
        panic!("expected one call, got {calls:?}")
    };
    assert_eq!(call.model.as_deref(), Some(REQUESTED));
    assert_eq!(call.charge_basis, BASIS);
}

struct ReplayCatalog;

impl CatalogConnection for ReplayCatalog {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        Ok(
            serde_json::from_value(json!({"source":"fixture","catalog_version":1,
            "model_count":2,"era_count":1,"recent_polls":[]}))
            .unwrap(),
        )
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        if request.at_ms == Some(0) {
            return Err(CatalogCallError {
                code: "no_coverage".into(),
                message: "fusiform's history begins at 1".into(),
            });
        }
        let rates = |units: i64| {
            let rate = json!({"state":"priced","units":units,"exponent":9,
                "currency":"USD","unit_provenance":{"kind":"stated"}});
            json!({"rate.input":rate,"rate.output":rate,"rate.cache_read":rate,
                "rate.cache_write":rate,"rate.reasoning":rate})
        };
        Ok(
            serde_json::from_value(json!({"source":"fixture","resolved_at_ms":request.at_ms,
            "catalog_version":1,"models":{
                format!("anthropic/{REQUESTED}"):rates(1_000_000_000),
                format!("anthropic/{FALLBACK}"):rates(2_000_000_000)
            },"withheld":[],"uncertain":[],"overridden":[]}))
            .unwrap(),
        )
    }
}

#[test]
fn metered_credited_retry_uses_the_serving_models_rates() {
    for host in ["oc2", "pi"] {
        let mut capture = load(host, "credited-retry");
        use_live_provider(host, &mut capture);
        // The published capture is subscription-included. Use a metered copy
        // to expose the selected model through distinct synthetic list rates.
        for row in capture["payer_record"].as_array_mut().unwrap() {
            row["charge_basis"] = json!("metered_api");
        }
        let catalog = CatalogClient::connect(Arc::new(ReplayCatalog)).unwrap();
        let calls =
            drain_capture_with_catalog(host, "metered-credited-retry", &capture, Some(catalog));
        let totals: Vec<i64> = calls
            .iter()
            .map(|call| {
                assert_eq!(call.charge_basis, "metered_api");
                assert_eq!(call.charges.len(), call.measurements.len());
                call.charges
                    .iter()
                    .map(|(outcome, amount)| {
                        assert_eq!(outcome, "priced", "{host}: {call:?}");
                        amount.unwrap()
                    })
                    .sum()
            })
            .collect();
        assert_eq!(
            totals,
            [255_000, 630_000, 534_000],
            "{host}: each send's total at its own rate"
        );
    }
}
