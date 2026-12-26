use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{atomic::AtomicBool, Arc};
use std::time::Duration;

use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use astrocyte_core::rate_era::{fetched, publish};
use astrocyte_core::report::{valuation::ValuationMaintenance, SummaryMaintenance};
use fusiform_protocol::{
    CatalogGetRequest, CatalogGetResponse, HistoryRequest, HistoryResponse, StatusRequest,
    StatusResponse,
};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use super::super::{
    harness_drain::HarnessSource, opencode_thalamus_source::OpenCodeThalamusSource,
    pi_thalamus_source::PiThalamusSource, thalamus_payer_join::PAYER_WAIT_MS,
};
use super::payer_refusal_fallback_218::{write_opencode, write_pi};
use super::ThalamusPayerSource;
use crate::ops::{dispatch, OP_BASIS_CORRECT, OP_CHARGE_EXPLAIN, OP_REPORT};
use crate::state::{test_state, SharedState};

#[path = "session_modes.rs"]
mod session_modes;

const AT: i64 = 1_797_381_850_000;
const MODEL: &str = "gpt-6.2-sol";
const FAST: &str = "opencode2-fast.json";
const ULTRAFAST: &str = "pi-ultrafast.json";
const STANDARD: &str = "opencode2-standard.json";
static STOP: AtomicBool = AtomicBool::new(false);

fn vectors() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/thalamus-speed-payer-v1")
}

#[test]
fn thalamus_speed_vectors_match_upstream_checksums() {
    let sums = fs::read_to_string(vectors().join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        "1105332bafdf9cd867011b12fc86834216b39ca22e9aea592dd4d65fd42482e5"
    );
    for line in sums.lines() {
        let (expected, path) = line.split_once("  ").unwrap();
        let bytes = fs::read(vectors().join(path)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{path}");
    }
}

fn native_transcript(home: &Path, name: &str) {
    transcript_naming(home, name, None);
}

/// The transcript of a sample, with another provider name if one is given.
fn transcript_naming(home: &Path, name: &str, provider: Option<&str>) {
    let mut entry: Value =
        serde_json::from_slice(&fs::read(vectors().join(name)).unwrap()).unwrap();
    if let Some(provider) = provider {
        let named = if name == ULTRAFAST {
            "/entry/message/provider"
        } else {
            "/data/model/providerID"
        };
        *entry.pointer_mut(named).unwrap() = provider.into();
    }
    if name == ULTRAFAST {
        let session = entry["session"].as_str().unwrap();
        let journal = json!({"journal":[
            {"type":"session","id":session,"timestamp":entry["entry"]["timestamp"],"cwd":"/repo"},
            entry["entry"]
        ]});
        write_pi(home, &journal, session);
    } else {
        let session = entry["session_id"].as_str().unwrap().to_owned();
        entry["time_created"] = entry["data"]["time"]["created"].clone();
        entry["time_updated"] = entry["data"]["time"]["completed"].clone();
        write_opencode(
            home,
            &json!({"session_part":[], "session_message":[entry]}),
            &session,
        );
    }
}

fn host(home: &Path, name: &str) -> Box<dyn HarnessSource> {
    if name == ULTRAFAST {
        Box::new(PiThalamusSource::from_data_home(home.to_owned()))
    } else {
        Box::new(OpenCodeThalamusSource::from_data_home(home.to_owned()))
    }
}

fn payer(home: &Path) -> ThalamusPayerSource {
    let payer = ThalamusPayerSource::from_data_home(home.to_owned());
    fs::create_dir_all(payer.path.parent().unwrap()).unwrap();
    fs::copy(vectors().join("payer.db"), &payer.path).unwrap();
    payer
}

fn drain(state: &SharedState, source: &dyn HarnessSource, at: i64) {
    assert_eq!(source.drain_for_health(state, at, &STOP).unwrap(), None);
}

fn query<T>(
    state: &SharedState,
    sql: &str,
    map: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Vec<T> {
    state
        .with_conn(|conn| {
            conn.prepare(sql)
                .and_then(|mut stmt| stmt.query_map([], map)?.collect())
                .map_err(|error| error.to_string())
        })
        .unwrap()
}

fn snapshot(state: &SharedState) -> Vec<Vec<Vec<rusqlite::types::Value>>> {
    [
        "SELECT * FROM usage_event ORDER BY event_key",
        "SELECT * FROM measurement ORDER BY event_key,role,unit",
        "SELECT * FROM priced_charge ORDER BY charge_key",
        "SELECT * FROM step_detail ORDER BY event_key",
        "SELECT * FROM event_requested_mode ORDER BY event_key",
        "SELECT * FROM rejected_delivery",
        "SELECT * FROM set_aside_record",
    ]
    .into_iter()
    .map(|sql| {
        query(state, sql, |row| {
            (0..row.as_ref().column_count())
                .map(|i| row.get(i))
                .collect()
        })
    })
    .collect()
}

fn event_id(state: &SharedState) -> String {
    let [id]: [String; 1] = query(state, "SELECT event_id FROM usage_event", |row| row.get(0))
        .try_into()
        .unwrap();
    id
}

fn reread(state: &SharedState, home: &Path, name: &str, at: i64) {
    // Drop the saved OpenCode cursor so a fresh reader delivers the call again.
    state
        .ordered_write(|tx| {
            tx.execute("DELETE FROM declared_store_cursor", [])
                .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    drain(state, host(home, name).as_ref(), at);
}

struct Rates {
    model: (&'static str, &'static str),
    fast: bool,
}

impl Rates {
    fn facts(&self) -> Map<String, Value> {
        let mut facts = Map::new();
        for (role, dollars) in [
            ("input", 1),
            ("output", 2),
            ("cache_read", 3),
            ("cache_write", 4),
            ("reasoning", 5),
        ] {
            for (suffix, factor) in [("", 1), (".mode.fast", 4), (".mode.ultrafast", 8)] {
                if suffix == ".mode.fast" && !self.fast {
                    continue;
                }
                facts.insert(
                    format!("rate.{role}{suffix}"),
                    json!({
                        "state":"priced","units":dollars * factor * 1_000_000_000_i64,"exponent":9,
                        "currency":"USD","unit_provenance":{"kind":"stated"}
                    }),
                );
            }
        }
        facts
    }
}

impl CatalogConnection for Rates {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        Ok(
            serde_json::from_value(json!({"source":"fake","catalog_version":1,
            "model_count":1,"era_count":1,"recent_polls":[],"history_begins_at_ms":0}))
            .unwrap(),
        )
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let model = format!("{}/{}", self.model.0, self.model.1);
        Ok(
            serde_json::from_value(json!({"source":"fake","resolved_at_ms":request.at_ms,
            "catalog_version":1,"models":{model:self.facts()},"withheld":[],"uncertain":[]}))
            .unwrap(),
        )
    }

    fn catalog_history(
        &self,
        request: HistoryRequest,
        _: Duration,
    ) -> Result<HistoryResponse, CatalogCallError> {
        assert_eq!(request.provider_id, "openai");
        assert_eq!(request.model_id, MODEL);
        let eras: Map<String, Value> = self
            .facts()
            .into_iter()
            .map(|(key, value)| {
                (
                    key,
                    json!([{"from_ms":0,"until_ms":null,"state":"value","value":value}]),
                )
            })
            .collect();
        Ok(serde_json::from_value(
            json!({"source":"fake","provider_id":"openai","model_id":MODEL,
            "fact_prefix":"rate.","eras":[],"served_by_key":eras}),
        )
        .unwrap())
    }
}

fn list_value(state: &SharedState, catalog: &CatalogClient) -> Value {
    let history = catalog.history("openai", MODEL).unwrap();
    state
        .with_conn(|conn| {
            publish(conn, &fetched(history, "openai", MODEL, None).unwrap(), 1).unwrap();
            let mut summaries = SummaryMaintenance::default();
            assert!(summaries
                .read_chunk(conn, crate::test_support::AFTER_EVERY_HOUR_MS)
                .unwrap());
            let tx = conn.unchecked_transaction().unwrap();
            summaries
                .publish(&tx, crate::test_support::AFTER_EVERY_HOUR_MS)
                .unwrap();
            ValuationMaintenance::prepare(&tx).unwrap();
            tx.commit().unwrap();
            let mut valuation = ValuationMaintenance::default();
            assert!(valuation.read_chunk(conn, i64::MAX).unwrap());
            let tx = conn.unchecked_transaction().unwrap();
            assert!(valuation.publish(&tx).unwrap());
            tx.commit().unwrap();
            Ok(())
        })
        .unwrap();
    let hour = AT.div_euclid(3_600_000) * 3_600_000;
    dispatch(
        state,
        OP_REPORT,
        json!({"grain":"range","grouping":[],"timezone":"UTC",
        "from_ms":hour,"to_ms":hour + 3_600_000}),
    )
    .unwrap()["totals"][0]["list_value"]
        .clone()
}

fn replace_fast_tier(payer: &ThalamusPayerSource, tier: &str) {
    let db = rusqlite::Connection::open(&payer.path).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE payer_record SET usage_json=?1 WHERE attempt_id='attempt-resp_speed_sample_oc2_1'",
            [json!({"service_tier_applied":tier}).to_string()],
        ).unwrap(),
        1
    );
}

fn assert_replay(
    name: &str,
    mode: Option<&str>,
    rate_mode: Option<&str>,
    fast_rate: bool,
    nanos: i64,
    tier_override: Option<&str>,
) {
    let temp = tempfile::tempdir().unwrap();
    let home = fs::canonicalize(temp.path()).unwrap();
    let state = test_state();
    let payer = payer(&home);
    if let Some(tier) = tier_override {
        replace_fast_tier(&payer, tier);
    }
    // The Pi journal calls its provider `kit-codex`. The catalog knows only the
    // payer's `openai` provider and model.
    let catalog = CatalogClient::connect(Arc::new(Rates {
        model: ("openai", MODEL),
        fast: fast_rate,
    }))
    .unwrap();
    state.install_catalog(Some(catalog.clone())).unwrap();
    native_transcript(&home, name);
    drain(&state, &payer, AT);
    drain(&state, host(&home, name).as_ref(), AT);

    let id = event_id(&state);
    let explain = dispatch(&state, OP_CHARGE_EXPLAIN, json!({"event_id":id})).unwrap();
    assert_eq!(explain["event"]["provider"], "openai");
    assert_eq!(explain["event"]["model"], MODEL);
    assert_eq!(explain["event"]["charge_basis"], "subscription_included");
    assert_eq!(
        explain["event"]["auth_selection"],
        "chatgpt:openai:speed-sample"
    );
    assert_eq!(explain["event"]["account_ref"], "speed-sample-account");
    assert_eq!(
        explain.get("mode_source"),
        mode.map(|_| json!("requested")).as_ref()
    );
    assert_eq!(
        query(&state, "SELECT mode FROM event_requested_mode", |row| {
            row.get::<_, String>(0)
        }),
        mode.into_iter().collect::<Vec<_>>()
    );
    assert_eq!(
        query(
            &state,
            "SELECT role, quantity_units FROM measurement WHERE quantity_units>0 ORDER BY role",
            |row| { Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)) }
        ),
        [
            ("cache_read".into(), 512),
            ("input".into(), 1536),
            ("output".into(), 96)
        ]
    );
    assert_eq!(
        query(&state, "SELECT count(*) FROM measurement_estimate", |row| {
            row.get::<_, i64>(0)
        }),
        [0]
    );

    let list = list_value(&state, &catalog);
    let priced = nanos > 0;

    // The subscription-included call is valued at list rates. Correcting its
    // basis to metered in the test also lets us check the exact rate keys.
    dispatch(
        &state,
        OP_BASIS_CORRECT,
        json!({"event_id":id,
        "corrected_basis":"metered_api","reason":"check the catalog rate keys"}),
    )
    .unwrap();
    let charges = query(
        &state,
        "SELECT c.role,c.outcome,c.charge_nanos,c.unpriced_reason,
        json_extract(c.catalog_entry,'$.fact_key') FROM priced_charge c
        JOIN measurement m USING(event_key,role,unit) WHERE m.quantity_units>0 ORDER BY c.role",
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
            ))
        },
    );
    assert_eq!(charges.len(), 3);
    for (role, outcome, charge, reason, key) in charges {
        let suffix = rate_mode.map_or_else(String::new, |mode| format!(".mode.{mode}"));
        assert_eq!(
            key.as_deref(),
            Some(format!("rate.{role}{suffix}").as_str())
        );
        if priced {
            assert_eq!(outcome, "priced");
            let base_nanos = match role.as_str() {
                "cache_read" | "input" => 1_536_000,
                "output" => 192_000,
                _ => panic!("unexpected role: {role}"),
            };
            let factor = match rate_mode {
                None => 1,
                Some("fast") => 4,
                Some("ultrafast") => 8,
                _ => unreachable!(),
            };
            assert_eq!(charge, Some(base_nanos * factor));
        } else {
            assert_eq!(outcome, "unpriced");
            assert_eq!(charge, None);
            assert_eq!(reason.as_deref(), Some("no_rate"));
        }
    }
    assert_eq!(list["nanos"], nanos, "{name}: {list}");
    assert_eq!(list["unvalued"]["tokens"], if priced { 0 } else { 2144 });
    if !priced {
        assert_eq!(list["unvalued"]["by_reason"]["no_rate"], 3);
    }
    assert_eq!(explain.get("mode"), mode.map(|mode| json!(mode)).as_ref());

    let before = snapshot(&state);
    reread(&state, &home, name, AT + 1);
    assert_eq!(
        snapshot(&state),
        before,
        "identical {name} redelivery changed the ledger"
    );
}

/// OpenCode and Pi name a paid key `openai-platform`, in the chat and in the payer
/// row. The catalog has prices only for `openai`, so without the vendor's name such
/// a call would cost nothing and pass every spending limit.
#[test]
fn a_call_with_a_paid_key_is_recorded_under_the_vendors_name() {
    for (name, mode) in [
        (FAST, Some("fast")),
        (ULTRAFAST, Some("ultrafast")),
        (FAST, None),
        (ULTRAFAST, None),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let home = fs::canonicalize(temp.path()).unwrap();
        let state = test_state();
        let payer = payer(&home);
        let db = rusqlite::Connection::open(&payer.path).unwrap();
        db.execute("UPDATE payer_record SET provider='openai-platform'", [])
            .unwrap();
        if mode.is_none() {
            db.execute("UPDATE payer_record SET usage_json=NULL", [])
                .unwrap();
        }
        drop(db);
        transcript_naming(&home, name, Some("openai-platform"));
        drain(&state, &payer, AT);
        drain(&state, host(&home, name).as_ref(), AT);
        assert_eq!(
            query(
                &state,
                "SELECT provider,model,auth_selection FROM usage_event",
                |row| Ok([row.get(0)?, row.get(1)?, row.get::<_, String>(2)?])
            ),
            [["openai", MODEL, "chatgpt:openai:speed-sample"]],
            "{name}, {mode:?}"
        );
        assert_eq!(
            query(&state, "SELECT mode FROM event_requested_mode", |row| {
                row.get::<_, String>(0)
            }),
            mode.into_iter().collect::<Vec<_>>()
        );
        let before = snapshot(&state);
        reread(&state, &home, name, AT + 1);
        assert_eq!(snapshot(&state), before, "{name}, {mode:?}: read again");
    }
}

#[test]
fn thalamus_speed_opencode_fast_uses_requested_rate() {
    assert_replay(FAST, Some("fast"), Some("fast"), true, 13_056_000, None);
}

#[test]
fn thalamus_speed_pi_ultrafast_uses_requested_rate_in_the_payer_namespace() {
    assert_replay(
        ULTRAFAST,
        Some("ultrafast"),
        Some("ultrafast"),
        true,
        26_112_000,
        None,
    );
}

#[test]
fn thalamus_speed_opencode_standard_uses_base_rate() {
    assert_replay(STANDARD, None, None, true, 3_264_000, None);
}

#[test]
fn thalamus_speed_fast_with_no_fast_rate_never_uses_base_rate() {
    assert_replay(FAST, Some("fast"), Some("fast"), false, 0, None);
}

#[test]
fn thalamus_speed_requested_discount_flex_uses_standard() {
    assert_replay(FAST, Some("flex"), None, true, 3_264_000, Some("flex"));
}

#[test]
fn thalamus_speed_unknown_mode_keeps_payer_and_does_not_use_base_rate() {
    let max_tier = "x".repeat(64);
    assert_replay(
        FAST,
        Some(&max_tier),
        Some(&max_tier),
        true,
        0,
        Some(&max_tier),
    );
}

#[test]
fn thalamus_speed_rejects_long_and_nonprintable_tier_names() {
    for tier in ["x".repeat(65).as_str(), "fast\n", "fást"] {
        let temp = tempfile::tempdir().unwrap();
        let home = fs::canonicalize(temp.path()).unwrap();
        let state = test_state();
        let payer = payer(&home);
        replace_fast_tier(&payer, tier);
        drain(&state, &payer, AT);
        assert_eq!(
            query(&state, "SELECT reason FROM set_aside_record", |row| row
                .get::<_, String>(
                0
            )),
            ["main row must not carry usage_json"],
            "tier {tier:?}"
        );
    }
}

#[test]
fn thalamus_speed_late_payer_never_changes_a_recorded_call() {
    let temp = tempfile::tempdir().unwrap();
    let home = fs::canonicalize(temp.path()).unwrap();
    let state = test_state();
    native_transcript(&home, FAST);
    let at = AT + PAYER_WAIT_MS;
    // A read of the payer store before it had this row.
    state.note_payer_read(at);
    drain(&state, host(&home, FAST).as_ref(), at);
    let id = event_id(&state);
    let before = snapshot(&state);
    drain(&state, &payer(&home), at + 1);
    reread(&state, &home, FAST, at + 2);
    assert_eq!(snapshot(&state), before);
    let explain = dispatch(&state, OP_CHARGE_EXPLAIN, json!({"event_id":id})).unwrap();
    assert!(explain.get("mode_source").is_none());
    assert_eq!(
        query(&state, "SELECT count(*) FROM event_requested_mode", |row| {
            row.get::<_, i64>(0)
        }),
        [0]
    );
}
