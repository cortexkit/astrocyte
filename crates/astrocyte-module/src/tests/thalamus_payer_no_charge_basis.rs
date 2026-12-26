//! Replays THALAMUS payer rows written without a `charge_basis`
//! (`tests/vectors/thalamus-payer-no-charge-basis-v1`). Thalamus now names the
//! paying sign-in only by `auth_selection`, so the Spending Tracker must decide
//! each call's charge basis itself, from the vault's answer for that credential
//! or the Model Catalog's facts. The rows go through the real payer reader and
//! the real Claude Code and OpenCode transcript readers, which join the `main`
//! rows to their transcript entries, and are then priced.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{atomic::AtomicBool, Arc};

use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use astrocyte_core::charge_basis::{VaultBasis, VaultBasisSource};
use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::multiplier::PlanPriceSource;
use cortexkit_bus_naming::AccountNames;
use fusiform_protocol::{
    CatalogGetRequest, CatalogGetResponse, PlanPricesRequest, PlanPricesResponse, StatusRequest,
    StatusResponse,
};
use rusqlite::params;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

use super::super::claude_thalamus_source::ClaudeThalamusSource;
use super::super::harness_drain::HarnessSource;
use super::super::opencode_thalamus_source::OpenCodeThalamusSource;
use super::super::price_unpriced_events;
use super::payer_refusal_fallback_218::write_opencode;
use super::ThalamusPayerSource;
use crate::state::{test_state, SharedState};
use crate::test_support::thalamus_payer::{insert_recorded_row, open_store};

const SET: &str = "thalamus-payer-no-charge-basis-v1";
const MANIFEST_SHA256: &str = "4c3156cbf355d9b46bdfb419fb80b523f32f0ddedffd10324b1a99cd5c551ffa";
/// The pinned rows in payer-store order: a refused request is stored before
/// its retry, as Thalamus writes them.
const ROWS: [&str; 6] = [
    "claude-code-main.json",
    "claude-code-refused.json",
    "claude-code-refusal-retry.json",
    "claude-code-fork.json",
    "claude-code-keep-warm.json",
    "plugin-reported-main.json",
];
/// `write_opencode` declares its OpenCode root with this owner; every other
/// session here uses it too.
const OWNER: &str = "payer-refusal-replay";
const GATEWAY: &str = "apikey:anthropic-gw-acme";
/// Ten seconds after the newest pinned row was recorded.
const AT: i64 = 1_797_513_160_000;

fn vectors() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/vectors")
        .join(SET)
}

fn load(file: &str) -> Value {
    serde_json::from_slice(&fs::read(vectors().join(file)).unwrap()).unwrap()
}

fn text<'a>(row: &'a Value, key: &str) -> &'a str {
    row[key].as_str().unwrap_or_else(|| panic!("missing {key}"))
}

#[test]
fn no_charge_basis_vector_bytes_are_pinned() {
    let sums = fs::read_to_string(vectors().join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(sums.as_bytes())),
        MANIFEST_SHA256
    );
    let mut listed = Vec::new();
    for line in sums.lines() {
        let (expected, file) = line.split_once("  ").unwrap();
        let bytes = fs::read(vectors().join(file)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{file}");
        listed.push(file);
    }
    listed.sort_unstable();
    let mut rows = ROWS.to_vec();
    rows.sort_unstable();
    assert_eq!(listed, rows, "every pinned row is replayed");
    for file in ROWS {
        let row = load(file);
        let plugin = file == "plugin-reported-main.json";
        // Only the sign-in plugin's row still carries a basis, as it sent it.
        assert_eq!(
            row["charge_basis"],
            if plugin {
                json!("subscription_included")
            } else {
                Value::Null
            },
            "{file}"
        );
    }
}

/// The vault's answers for the paying credentials, as the vault reader
/// publishes them: the company gateway key is metered by its sign-in method,
/// and both Anthropic logins are covered by their plan.
fn install_vault_answers(state: &SharedState) {
    let answer = |basis, source| VaultBasis {
        basis,
        source: Some(source),
    };
    state.replace_vault_charge_bases(
        [
            (
                GATEWAY.into(),
                answer(ChargeBasis::MeteredApi, VaultBasisSource::Method),
            ),
            (
                "oauth:anthropic:one".into(),
                answer(ChargeBasis::SubscriptionIncluded, VaultBasisSource::Plan),
            ),
            (
                "oauth:anthropic:two".into(),
                answer(ChargeBasis::SubscriptionIncluded, VaultBasisSource::Plan),
            ),
        ]
        .into(),
    );
}

struct CatalogFacts(PlanPricesResponse);

impl PlanPriceSource for CatalogFacts {
    fn plan_prices(&self, _: PlanPricesRequest) -> Result<PlanPricesResponse, CatalogCallError> {
        Ok(self.0.clone())
    }
}

/// Loads Model Catalog charge-basis facts the way the catalog refresher does:
/// the synthetic plan rules, plus (provider, sign-in method) rules for
/// Anthropic's API keys and logins that hold from the start of time.
fn install_catalog_facts(state: &SharedState) {
    let mut reply: Value = serde_json::from_str(include_str!(
        "../../../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
    ))
    .unwrap();
    let pair = |method: &str, basis: &str| {
        json!({"auth_method":method, "basis":basis, "established_at_ms":1,
            "provider_id":"anthropic",
            "source":{"quote":"Synthetic replay rule.", "ref":"https://example.invalid/replay"}})
    };
    reply["charge_basis"] = json!([
        pair("apikey", "metered_api"),
        pair("oauth", "subscription_included")
    ]);
    state
        .refresh_charge_basis(&CatalogFacts(serde_json::from_value(reply).unwrap()), 1)
        .unwrap();
    assert!(state.charge_basis_cache().snapshot().is_some());
}

/// List rates for every model in the set: one nano-dollar per token per
/// billion units, so a metered call's charge is its token count times 1,000.
struct ReplayCatalog;

impl CatalogConnection for ReplayCatalog {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        Ok(
            serde_json::from_value(json!({"source":"fixture","catalog_version":1,
            "model_count":3,"era_count":1,"recent_polls":[]}))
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
        let rate = json!({"state":"priced","units":1_000_000_000_i64,"exponent":9,
            "currency":"USD","unit_provenance":{"kind":"stated"}});
        let rates = json!({"rate.input":rate,"rate.output":rate,"rate.cache_read":rate,
            "rate.cache_write":rate,"rate.reasoning":rate});
        Ok(
            serde_json::from_value(json!({"source":"fixture","resolved_at_ms":request.at_ms,
            "catalog_version":1,"models":{
                "anthropic/claude-haiku-5-5":rates,
                "anthropic/claude-fable-5-2":rates,
                "anthropic/claude-opus-5-5":rates
            },"withheld":[],"uncertain":[],"overridden":[]}))
            .unwrap(),
        )
    }
}

fn claude_config(home: &Path, session: &str) -> PathBuf {
    home.join("cortexkit/thalamus-harness/claude-code/sessions")
        .join(session)
        .join("config")
}

fn write_claude_transcript(home: &Path, session: &str, lines: &str) {
    let folder = claude_config(home, session).join("projects/encoded-cwd");
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join(format!("{session}.jsonl")), lines).unwrap();
}

/// The Claude Code transcripts the `main` rows join to, declared as active
/// Thalamus sessions.
fn write_claude_sessions(home: &Path, rows: &[Value]) {
    // The gateway dropped the request id, so Claude Code's entry is keyed by
    // its message id, which is the payer row's step reference.
    let main = &rows[0];
    let main_session = text(main, "session");
    let finished =
        chrono::DateTime::from_timestamp_millis(main["recorded_at_ms"].as_i64().unwrap() - 100)
            .unwrap()
            .to_rfc3339();
    let entry = json!({"type":"assistant","timestamp":finished,"sessionId":main_session,
        "cwd":"/work","message":{"id":text(main, "step_ref"),"model":text(main, "model"),
        "stop_reason":"end_turn","usage":{"input_tokens":21,"output_tokens":8,
        "cache_read_input_tokens":300,"cache_creation_input_tokens":0}}});
    write_claude_transcript(home, main_session, &format!("{entry}\n"));

    // The refused request and its retry are the recorded Claude Code session
    // that the earlier refusal sample captured with the same request ids.
    // Only its session id differs from this capture's.
    let refusal_session = text(&rows[1], "session");
    assert_eq!(text(&rows[2], "session"), refusal_session);
    let recorded = Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "tests/vectors/thalamus-payer-refusal-claude-code-v1/claude-session/config/projects/\
         -tmp-cc-payer-refusal-e78zXM-rig-project-cc-payer-refusal-sample/\
         2429aff9-395a-49bb-b765-65abf134e042.jsonl",
    );
    let transcript = fs::read_to_string(recorded)
        .unwrap()
        .replace("2429aff9-395a-49bb-b765-65abf134e042", refusal_session);
    for request in ["req_sample_refused", "req_sample_retry"] {
        assert!(transcript.contains(&format!("\"requestId\":\"{request}\"")));
    }
    write_claude_transcript(home, refusal_session, &transcript);

    let roots: Vec<Value> = [main_session, refusal_session]
        .into_iter()
        .map(|session| {
            json!({"session":session,"session_ref":"runner/head",
                "path":claude_config(home, session),"owner_principal":OWNER,
                "state":"active","done_at_ms":null})
        })
        .collect();
    fs::write(
        home.join("cortexkit/thalamus-harness/claude-code/roots.json"),
        json!({"version":1,"roots":roots}).to_string(),
    )
    .unwrap();
}

/// The OpenCode turn the plugin-reported row joins to.
fn write_opencode_session(home: &Path, row: &Value) {
    let session = text(row, "session");
    let step = text(row, "step_ref");
    let at = AT - 5_000;
    let message = |id: &str, kind: &str, seq: i64, created: i64, data: Value| {
        json!({"id":id,"session_id":session,"type":kind,"seq":seq,
            "time_created":created,"time_updated":created + 1,"data":data})
    };
    let capture = json!({
        "session_message": [
            message("msg_0", "user", 1, at, json!({"text":"Replay a plugin step.","time":{"created":at}})),
            message(step, "assistant", 2, at + 10, json!({
                "agent":"build","content":[{"type":"text","text":"Replayed answer."}],
                "finish":"stop","rawFinish":"end_turn",
                "model":{"id":text(row, "model"),"providerID":text(row, "provider"),"variant":"default"},
                "time":{"created":at + 10,"firstToken":at + 20,"streamed":at + 30,"completed":at + 40},
                "tokens":{"cache":{"read":5,"write":222},"input":11,"output":29,"reasoning":0}
            })),
            message("msg_2", "idle", 3, at + 50, json!({"outcome":"succeeded","time":{"created":at + 50}})),
        ],
        "session_part": []
    });
    write_opencode(home, &capture, session);
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Call {
    producer: String,
    reference: String,
    model: String,
    charge_basis: String,
    auth_selection: Option<String>,
    /// (sign-in method, producer's basis, decided basis, decision source)
    decision: Option<(String, String, String, String)>,
    measurements: Vec<(String, String, i64)>,
    charges: Vec<(String, Option<i64>)>,
}

fn recorded_calls(state: &SharedState) -> Vec<Call> {
    state
        .with_conn(|conn| {
            let mut events = conn
                .prepare(
                    "SELECT e.event_key,e.producer,e.producer_ref,e.model,e.charge_basis,
                        e.auth_selection,d.sign_in_method,d.producer_basis,d.decided_basis,d.source
                 FROM usage_event e LEFT JOIN charge_basis_decision d USING(event_key)
                 ORDER BY e.producer_ref",
                )
                .unwrap();
            let mut measurements = conn
                .prepare(
                    "SELECT role,unit,quantity_units FROM measurement
                 WHERE event_key=?1 ORDER BY role,unit",
                )
                .unwrap();
            let mut charges = conn
                .prepare(
                    "SELECT outcome,charge_nanos FROM priced_charge WHERE event_key=?1
                 ORDER BY role,unit",
                )
                .unwrap();
            Ok(events
                .query_map([], |row| {
                    let event_key: i64 = row.get(0)?;
                    let method: Option<String> = row.get(6)?;
                    Ok(Call {
                        producer: row.get(1)?,
                        reference: row.get(2)?,
                        model: row.get(3)?,
                        charge_basis: row.get(4)?,
                        auth_selection: row.get(5)?,
                        decision: match method {
                            Some(method) => Some((method, row.get(7)?, row.get(8)?, row.get(9)?)),
                            None => None,
                        },
                        measurements: measurements
                            .query_map([event_key], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
                            .collect::<rusqlite::Result<_>>()?,
                        charges: charges
                            .query_map([event_key], |r| Ok((r.get(0)?, r.get(1)?)))?
                            .collect::<rusqlite::Result<_>>()?,
                    })
                })
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap())
        })
        .unwrap()
}

fn count(state: &SharedState, table: &str) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

/// Writes the pinned rows to a fresh payer store beside the transcripts they
/// join to, then drains the payer reader, the Claude Code and OpenCode
/// readers and the pricer twice. Returns the calls recorded.
fn replay(with_catalog_facts: bool, mark_plugin_row: bool) -> Vec<Call> {
    let temp = TempDir::new().unwrap();
    let home = fs::canonicalize(temp.path()).unwrap();
    let rows: Vec<Value> = ROWS.into_iter().map(load).collect();
    let store = open_store(&home);
    let sessions: BTreeSet<(&str, &str)> = rows
        .iter()
        .map(|row| (text(row, "harness"), text(row, "session")))
        .collect();
    for (harness, session) in sessions {
        store
            .execute(
                "INSERT INTO payer_session VALUES (?1,?2,?3,0)",
                params![harness, session, OWNER],
            )
            .unwrap();
    }
    for row in &rows {
        insert_recorded_row(&store, row);
    }
    if mark_plugin_row {
        store
            .execute_batch(
                "ALTER TABLE payer_record ADD COLUMN paid_credits INTEGER;
                 UPDATE payer_record SET paid_credits=1 WHERE auth_selection='cred-1';",
            )
            .unwrap();
    }
    drop(store);
    write_claude_sessions(&home, &rows);
    write_opencode_session(&home, &rows[5]);

    let state = test_state();
    install_vault_answers(&state);
    // Both logins' recorded Anthropic plans, so plan-covered calls price as
    // covered at zero instead of staying unpriced.
    for account in ["acct-1", "acct-2"] {
        crate::ops::dispatch(
            &state,
            crate::ops::OP_SUBSCRIPTION_SET,
            json!({
                "account_ref":account, "provider":"anthropic", "plan_name":"plan",
                "recurring_cost_minor":100, "currency":"USD", "amount_exponent":2,
                "period":"month", "effective_from":1
            }),
        )
        .unwrap();
    }
    if with_catalog_facts {
        install_catalog_facts(&state);
    } else {
        assert!(state.charge_basis_cache().snapshot().is_none());
    }
    state
        .install_catalog(Some(
            CatalogClient::connect(Arc::new(ReplayCatalog)).unwrap(),
        ))
        .unwrap();
    let sources: [Box<dyn HarnessSource>; 3] = [
        Box::new(ThalamusPayerSource::from_data_home(home.clone())),
        Box::new(ClaudeThalamusSource::from_data_home(home.clone())),
        Box::new(OpenCodeThalamusSource::from_data_home(home)),
    ];
    let stop = AtomicBool::new(false);
    let drain = |at| {
        for source in &sources {
            assert_eq!(
                source.drain_for_health(&state, at, &stop).unwrap(),
                None,
                "{}",
                source.source_key()
            );
        }
        price_unpriced_events(&state, at, &stop).unwrap();
    };
    drain(AT);
    let calls = recorded_calls(&state);
    drain(AT + 1);
    assert_eq!(
        recorded_calls(&state),
        calls,
        "a repeat drain must not record more calls or charges"
    );
    for table in [
        "set_aside_record",
        "rejected_delivery",
        "thalamus_payer_coverage",
        "plan_credit",
    ] {
        assert_eq!(count(&state, table), 0, "{table}");
    }
    assert_eq!(count(&state, "thalamus_payer_record"), 6);
    state
        .with_conn(|conn| {
            let flag: Option<i64> = conn
                .query_row(
                    "SELECT paid_credits FROM thalamus_payer_record WHERE auth_selection='cred-1'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(flag, mark_plugin_row.then_some(1));
            Ok(())
        })
        .unwrap();
    calls
}

fn tokens(counts: &[(&str, &str, i64)]) -> Vec<(String, String, i64)> {
    counts
        .iter()
        .map(|(role, unit, quantity)| ((*role).to_owned(), (*unit).to_owned(), *quantity))
        .collect()
}

/// A call covered by its plan: one zero charge per measurement.
fn assert_covered(call: &Call) {
    assert_eq!(call.charges.len(), call.measurements.len(), "{call:?}");
    for (outcome, nanos) in &call.charges {
        assert_eq!((outcome.as_str(), *nanos), ("covered", Some(0)), "{call:?}");
    }
}

/// What the Tracker records for every row except the plugin's.
fn assert_vault_decided_calls(calls: &[Call]) {
    let rows: Vec<Value> = ROWS.into_iter().map(load).collect();
    let by_reference = |reference: &str| {
        let matching: Vec<_> = calls
            .iter()
            .filter(|call| call.reference == reference)
            .collect();
        assert_eq!(matching.len(), 1, "{reference}: billed once: {calls:#?}");
        matching[0].clone()
    };
    let decided = |method: &str, basis: &str, source: &str| {
        Some((
            method.to_owned(),
            "unknown".to_owned(),
            basis.to_owned(),
            source.to_owned(),
        ))
    };

    // 1. Claude Code `main` through the company gateway: metered, decided
    // from the vault's answer for the gateway credential.
    let main = by_reference(text(&rows[0], "step_ref"));
    assert_eq!(main.producer, "claude-code");
    assert_eq!(main.model, "claude-haiku-5-5");
    assert_eq!(main.auth_selection.as_deref(), Some(GATEWAY));
    assert_eq!(main.charge_basis, "metered_api");
    assert_eq!(
        main.decision,
        decided("apikey", "metered_api", "vault:method")
    );
    assert_eq!(
        main.measurements,
        tokens(&[
            ("cache_read", "token", 300),
            ("cache_write", "token", 0),
            ("input", "token", 21),
            ("output", "token", 8),
        ])
    );
    let total: i64 = main
        .charges
        .iter()
        .map(|(outcome, nanos)| {
            assert_eq!(outcome, "priced", "{main:?}");
            nanos.unwrap()
        })
        .sum();
    assert_eq!(total, (300 + 21 + 8) * 1_000, "metered at list price");

    // 2. The refused request and its retry: each billed once from its
    // transcript entry, as the earlier refusal sample is, and covered by
    // the login's plan.
    let refused_writes = [
        ("cache_write", "token_cache_1h", 0),
        ("cache_write", "token_cache_5m", 0),
    ];
    let retry_writes = [("cache_write", "token", 12)];
    for (row, cache_read, writes) in [
        (&rows[1], 12, &refused_writes[..]),
        (&rows[2], 0, &retry_writes[..]),
    ] {
        let call = by_reference(text(row, "step_ref"));
        assert_eq!(call.producer, "claude-code");
        assert_eq!(call.model, "claude-fable-5-2");
        assert_eq!(call.auth_selection.as_deref(), Some("oauth:anthropic:two"));
        assert_eq!(call.charge_basis, "subscription_included", "{call:?}");
        assert_eq!(
            call.decision,
            decided("oauth", "subscription_included", "vault:plan")
        );
        let mut expected = vec![("cache_read", "token", cache_read)];
        expected.extend_from_slice(writes);
        expected.extend([("input", "token", 17), ("output", "token", 6)]);
        assert_eq!(call.measurements, tokens(&expected), "{call:?}");
        assert_covered(&call);
    }

    // 3. The fork answer and the keep-warm, which carry their own usage.
    // The fork reports usage per model, so its one call is the first model's.
    let fork = by_reference(&format!("{}#1", text(&rows[3], "attempt_id")));
    let warm = by_reference(text(&rows[4], "attempt_id"));
    for call in [&fork, &warm] {
        assert_eq!(call.producer, "thalamus-harness");
        assert_eq!(call.auth_selection.as_deref(), Some("oauth:anthropic:one"));
        assert_eq!(call.charge_basis, "subscription_included", "{call:?}");
        assert_eq!(
            call.decision,
            decided("oauth", "subscription_included", "vault:plan")
        );
        assert_covered(call);
    }
    assert_eq!(
        fork.measurements,
        tokens(&[
            ("cache_read", "token", 900),
            ("cache_write", "token_cache_1h", 20),
            ("cache_write", "token_cache_5m", 10),
            ("input", "token", 12),
            ("output", "token", 7),
        ])
    );
    assert_eq!(
        warm.measurements,
        tokens(&[
            ("cache_read", "token", 100_000),
            ("cache_write", "token", 0),
            ("input", "token", 3),
            ("output", "token", 0),
        ])
    );
    assert_eq!(calls.len(), 6, "one call per pinned row: {calls:#?}");
}

/// The plugin-reported OpenCode call. Its `auth_selection` is the plugin's
/// own value (`cred-1`), not a vault credential id, so whether or not catalog
/// facts are loaded, the basis the plugin sent stands and is priced as covered.
fn assert_plugin_basis_stands(calls: &[Call]) {
    let row = load("plugin-reported-main.json");
    let matching: Vec<_> = calls
        .iter()
        .filter(|call| call.reference == text(&row, "step_ref"))
        .collect();
    assert_eq!(matching.len(), 1, "billed once: {calls:#?}");
    let call = matching[0];
    assert_eq!(call.producer, "opencode");
    assert_eq!(call.model, "claude-opus-5-5");
    assert_eq!(call.auth_selection.as_deref(), Some("cred-1"));
    assert_eq!(call.charge_basis, "subscription_included", "{call:?}");
    assert_eq!(
        call.decision,
        Some((
            "cred-1".to_owned(),
            "subscription_included".to_owned(),
            "subscription_included".to_owned(),
            "producer".to_owned()
        ))
    );
    assert_eq!(
        call.measurements,
        tokens(&[
            ("cache_read", "token", 5),
            ("cache_write", "token", 222),
            ("input", "token", 11),
            ("output", "token", 29),
            ("reasoning", "token", 0),
        ])
    );
    assert_covered(call);
}

#[test]
fn no_charge_basis_rows_are_decided_without_catalog_facts() {
    let calls = replay(false, false);
    assert_vault_decided_calls(&calls);
    assert_plugin_basis_stands(&calls);
}

#[test]
fn no_charge_basis_rows_are_decided_with_catalog_facts() {
    let calls = replay(true, false);
    // The vault's answers still decide every vault credential's calls.
    assert_vault_decided_calls(&calls);
    assert_plugin_basis_stands(&calls);
}

#[test]
fn thalamus_payer_credit_does_not_change_the_plugin_selection_or_plan_coverage() {
    let marked = replay(true, true);
    assert_plugin_basis_stands(&marked);
    assert_eq!(marked, replay(true, false));
}

/// A keep-warm that read the cache still extends the cache's life, so a
/// later miss is explained by the changed system prompt, not by expiry.
#[test]
fn no_charge_basis_keep_warm_still_touches_the_cache() {
    const BEFORE: i64 = 4_000_000_000_000;
    const MINUTE_MS: i64 = 60_000;
    const BUST: i64 = BEFORE + 10 + 68 * MINUTE_MS;
    let mut warm = load("claude-code-keep-warm.json");
    let session = text(&warm, "session").to_owned();
    // Move the send between the two steps; nothing else about the row changes.
    warm["recorded_at_ms"] = json!(BEFORE + 10 + 55 * MINUTE_MS);
    let step = |state: &SharedState, reference: &str, at: i64, read: u64, system: &str| {
        let names = AccountNames::derive("box_feed").unwrap();
        let (subject, body) =
            crate::runner_steps::test_event(&names, "minimal", "thalamus-harness", |body| {
                body["harness"] = json!("claude-code");
                body["harness_step_ref"] = json!(reference);
                body["session"] = json!(session);
                body["started_at_ms"] = json!(at);
                body["finished_at_ms"] = json!(at + 10);
                body["input_tokens"] = json!(10);
                body["cached_input_tokens"] = json!(read);
                body["provider"] = json!("anthropic");
                body["model"] = json!("claude-opus-5-5");
                body["account_ref"] = json!("a".repeat(64));
                body["tools_digest"] = json!("tools-v1");
                body["system_digest"] = json!(system);
                body["view_version"] = json!(1);
                body["signed_floor"] = json!("floor-1");
                body["warm_up"] = json!(false);
                body["cache"] = json!({"ttl_ms": 60 * MINUTE_MS});
            });
        crate::runner_steps::admit(state, &subject, &body);
    };
    for (include_warm, cause) in [(false, "cache_expired"), (true, "tools_or_system_changed")] {
        let state = test_state();
        install_vault_answers(&state);
        step(&state, "before", BEFORE, 100_000, "system-v1");
        if include_warm {
            let home = TempDir::new().unwrap();
            let store = open_store(home.path());
            insert_recorded_row(&store, &warm);
            ThalamusPayerSource::from_data_home(home.path().to_path_buf())
                .drain_for_health(&state, BUST, &AtomicBool::new(false))
                .unwrap();
            let bases = state
                .with_conn(|conn| {
                    conn.query_row("SELECT charge_basis,COUNT(*) FROM usage_event", [], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                    })
                    .map_err(|error| error.to_string())
                })
                .unwrap();
            assert_eq!(bases, ("subscription_included".to_owned(), 1));
        }
        step(&state, "bust", BUST, 10, "system-v2");
        let served =
            crate::step_feed::read(&state, json!({"harness":"claude-code", "session":session}))
                .unwrap_or_else(|_| panic!("feed read refused"))
                .rows;
        assert_eq!(served.len(), 2, "{served:?}");
        assert_eq!(served[1]["step_ref"], "bust");
        assert_eq!(served[1]["verdict"], "bust");
        assert_eq!(served[1]["cause"], cause, "include_warm={include_warm}");
    }
}
