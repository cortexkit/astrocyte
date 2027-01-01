use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{atomic::AtomicBool, Arc};

use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use astrocyte_core::report::{ledger_coverage, LedgerCoverageRequest};
use astrocyte_readers::sessions::claudecode::CLAUDE_CODE_QUIET_WINDOW_MS;
use cortexkit_bus_naming::AccountNames;
use fusiform_protocol::{CatalogGetRequest, CatalogGetResponse, StatusRequest, StatusResponse};
use rusqlite::Connection;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::super::{
    claude_thalamus_source::ClaudeThalamusSource,
    harness_drain::HarnessSource,
    opencode_thalamus_source::OpenCodeThalamusSource,
    pi_thalamus_source::PiThalamusSource,
    price_unpriced_events,
    thalamus_payer_join::{COUNTS_WAIT_MS, PAYER_WAIT_MS},
};
use super::payer_refusal_fallback_218::{write_opencode, write_pi};
use super::schema_tests::{assert_status, insert_schema_two_row, place_hold, upgrade};
use super::ThalamusPayerSource;
use crate::state::{test_state, SharedState};
use crate::test_support::thalamus_payer::open_store;

const AT: i64 = 10_000;
const ADMISSION: &str = "placement-for-hold";
const HOLD_NANOS: i64 = 3_000;
static STOP: AtomicBool = AtomicBool::new(false);

fn vectors() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/thalamus-stopped-steps-v1")
}

fn sample(name: &str) -> Value {
    serde_json::from_slice(&fs::read(vectors().join(name)).unwrap()).unwrap()
}

fn text<'a>(row: &'a Value, key: &str) -> &'a str {
    row[key].as_str().unwrap_or_else(|| panic!("missing {key}"))
}

#[test]
fn thalamus_stopped_samples_match_upstream_checksums() {
    let sums = fs::read_to_string(vectors().join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        "5e539d8cc4667916c2a0be807fa0f144e96f6d21f834c971001d17c1b8448fbc"
    );
    for line in sums.lines() {
        let (expected, path) = line.split_once("  ").unwrap();
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(fs::read(vectors().join(path)).unwrap())
            ),
            expected,
            "{path}"
        );
    }
}

struct Replay {
    _temp: tempfile::TempDir,
    home: PathBuf,
    db: Connection,
    payer: ThalamusPayerSource,
    state: SharedState,
}

impl Replay {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let home = fs::canonicalize(temp.path()).unwrap();
        let db = open_store(&home);
        upgrade(&db, "2");
        let payer = ThalamusPayerSource::from_data_home(home.clone());
        let state = test_state();
        state
            .install_catalog(Some(CatalogClient::connect(Arc::new(Rates)).unwrap()))
            .unwrap();
        Self {
            _temp: temp,
            home,
            db,
            payer,
            state,
        }
    }

    fn declare_payer(&self, harness: &str, session: &str) {
        self.db
            .execute(
                "INSERT INTO payer_session VALUES (?1,?2,'payer-refusal-replay',0)",
                (harness, session),
            )
            .unwrap();
    }

    fn payer(&self, row: &Value) {
        insert_schema_two_row(&self.db, row);
    }

    fn claude_roots_dir(&self) -> PathBuf {
        self.home.join("cortexkit/thalamus-harness/claude-code")
    }

    fn claude_transcript(&self, session: &str) -> PathBuf {
        self.claude_roots_dir()
            .join("sessions")
            .join(session)
            .join("config/projects/encoded-cwd")
            .join(format!("{session}.jsonl"))
    }

    fn claude_done(&self) {
        let roots = self.claude_roots_dir().join("roots.json");
        let mut declaration: Value = serde_json::from_slice(&fs::read(&roots).unwrap()).unwrap();
        declaration["roots"][0]["state"] = json!("done");
        declaration["roots"][0]["done_at_ms"] = json!(AT);
        fs::write(roots, declaration.to_string()).unwrap();
    }

    fn cut_opencode(&self, row: &Value) -> OpenCodeThalamusSource {
        let session = text(row, "session");
        write_opencode(
            &self.home,
            &json!({"session_part":[], "session_message":[{
                "id":row["step_ref"],"session_id":session,"type":"assistant","seq":1,
                "time_created":1000,"time_updated":1050,
                "data":{"time":{"created":1000,"firstToken":1010,"streamed":1040,"completed":1050},
                    "agent":"build","model":{"id":row["model"],"providerID":row["provider"],"variant":"xhigh"},
                    "content":[{"type":"text","text":"partial reply"}],"finish":"error",
                    "error":{"type":"provider.transport","message":"Connection lost while reading the response","status":200}}
            }]}),
            session,
        );
        OpenCodeThalamusSource::from_data_home(self.home.clone())
    }

    fn finish_opencode(&self) {
        let roots = self
            .home
            .join("cortexkit/thalamus-harness/opencode-sessions/roots.json");
        let mut declaration: Value = serde_json::from_slice(&fs::read(&roots).unwrap()).unwrap();
        declaration["roots"][0]["state"] = json!("done");
        declaration["roots"][0]["done_at_ms"] = json!(AT);
        fs::write(roots, declaration.to_string()).unwrap();
    }

    fn opencode_ack(&self) -> Vec<String> {
        self.column("SELECT CAST(watermark_ms AS TEXT) FROM read_watermark WHERE source_key='opencode-thalamus'")
    }

    fn host(&self, row: &Value, counts: Value, finish: Option<&str>) -> Box<dyn HarnessSource> {
        let session = text(row, "session");
        let step = text(row, "step_ref");
        let provider = text(row, "provider");
        let model = text(row, "model");
        match text(row, "harness") {
            "opencode" => {
                write_opencode(
                    &self.home,
                    &json!({"session_part":[], "session_message":[{
                        "id":step,"session_id":session,"type":"assistant","seq":1,"time_created":1000,"time_updated":1050,
                        "data":{"type":"assistant","model":{"providerID":provider,"id":model},
                            "finish":finish,"time":{"created":1000,"completed":1050},"tokens":counts}
                    }]}),
                    session,
                );
                Box::new(OpenCodeThalamusSource::from_data_home(self.home.clone()))
            }
            "pi" => {
                write_pi(
                    &self.home,
                    &json!({"journal":[
                        {"type":"session","id":session,"timestamp":"1970-01-01T00:00:00Z","cwd":"/repo"},
                        {"type":"message","id":"00000004","timestamp":"1970-01-01T00:00:01Z",
                         "message":{"role":"assistant","provider":provider,"model":model,
                            "responseId":step.strip_prefix("pi:response:").unwrap(),"stopReason":finish,"usage":counts}}
                    ]}),
                    session,
                );
                Box::new(PiThalamusSource::from_data_home(self.home.clone()))
            }
            "claude-code" => {
                let roots = self.claude_roots_dir();
                let transcript = self.claude_transcript(session);
                let project = transcript.parent().unwrap();
                let folder = project.parent().unwrap().parent().unwrap();
                fs::create_dir_all(project).unwrap();
                let record = json!({"type":"assistant","sessionId":session,"cwd":"/repo",
                    "requestId":row["provider_request_id"],"timestamp":"1970-01-01T00:00:01Z",
                    "message":{"id":row["provider_response_id"],"model":model,
                        "usage":counts,"stop_reason":finish}});
                fs::write(&transcript, format!("{record}\n")).unwrap();
                fs::write(roots.join("roots.json"), json!({"version":1,"roots":[{
                    "session":session,"session_ref":session,"path":folder,"owner_principal":"payer-refusal-replay","state":"active"
                }]}).to_string()).unwrap();
                Box::new(ClaudeThalamusSource::from_data_home(self.home.clone()))
            }
            harness => panic!("unknown harness {harness}"),
        }
    }

    fn drain(&self, source: &dyn HarnessSource, at: i64) {
        assert_eq!(
            source.drain_for_health(&self.state, at, &STOP).unwrap(),
            None
        );
    }

    fn price(&self, at: i64) -> usize {
        price_unpriced_events(&self.state, at, &STOP).unwrap()
    }

    fn column(&self, query: &str) -> Vec<String> {
        self.state
            .with_conn(|conn| {
                Ok(conn
                    .prepare(query)
                    .unwrap()
                    .query_map([], |r| r.get(0))
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap())
            })
            .unwrap()
    }
}

struct Rates;

impl CatalogConnection for Rates {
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
        let rate = |units| {
            json!({"state":"priced","units":units,"exponent":9,
                "currency":"USD","unit_provenance":{"kind":"stated"}})
        };
        let rates = json!({"rate.input":rate(1_000_000_000_i64),"rate.output":rate(2_000_000_000_i64),
            "rate.cache_read":rate(3_000_000_000_i64),"rate.cache_write":rate(4_000_000_000_i64),
            "rate.cache_write.ttl.5m":rate(5_000_000_000_i64),"rate.cache_write.ttl.1h":rate(6_000_000_000_i64),
            "rate.reasoning":rate(7_000_000_000_i64)});
        Ok(
            serde_json::from_value(json!({"source":"fixture","resolved_at_ms":request.at_ms,
            "catalog_version":1,"models":{"anthropic/claude-haiku-5-5":rates,
                "anthropic/claude-opus-5-5":rates,"openai/example-model":rates,"probe/probe":rates},
                "withheld":[],"uncertain":[],"overridden":[]}))
            .unwrap(),
        )
    }
}

fn assert_usage(replay: &Replay, expected: &[&str]) {
    assert_eq!(
        replay.column(
            "SELECT m.role || '/' || m.unit || '=' || m.quantity_units ||
            CASE WHEN x.event_key IS NULL THEN '' ELSE '*' END
         FROM measurement m LEFT JOIN measurement_estimate x USING(event_key,role,unit)
         ORDER BY m.role,m.unit"
        ),
        expected
    );
}

fn assert_charge(replay: &Replay, priced: Option<i64>, dimensions: usize) {
    let rows = replay
        .column("SELECT outcome || ':' || COALESCE(charge_nanos,'unknown') FROM priced_charge");
    if let Some(priced) = priced {
        assert_eq!(rows.len(), dimensions, "{rows:?}");
        assert!(
            rows.iter().all(|row| row.starts_with("priced:")),
            "{rows:?}"
        );
        let sum: i64 = rows
            .iter()
            .map(|row| row.strip_prefix("priced:").unwrap().parse::<i64>().unwrap())
            .sum();
        assert_eq!(sum, priced);
    } else {
        assert!(
            rows.is_empty(),
            "unknown payer basis must not produce charges: {rows:?}"
        );
    }
}

fn immutable_snapshot(replay: &Replay) -> String {
    // Include every column of the call, measurement, stamp and charge rows,
    // not the independently maintained hold link.
    let mut sha = Sha256::new();
    replay
        .state
        .with_conn(|conn| {
            for query in [
                "SELECT * FROM usage_event ORDER BY event_key",
                "SELECT * FROM measurement ORDER BY event_key,role,unit",
                "SELECT * FROM budget_event_stamp ORDER BY event_id",
                "SELECT * FROM priced_charge ORDER BY charge_key",
            ] {
                let mut stmt = conn.prepare(query).unwrap();
                let n = stmt.column_count();
                let mut rows = stmt.query([]).unwrap();
                while let Some(row) = rows.next().unwrap() {
                    for index in 0..n {
                        sha.update(format!("{:?};", row.get_ref(index).unwrap()));
                    }
                    sha.update(b"\n");
                }
            }
            Ok(())
        })
        .unwrap();
    format!("{:x}", sha.finalize())
}

#[test]
fn thalamus_stopped_completed_opencode_and_pi_write_hold_links() {
    // Keep the original digests to check that linking a completed call to a
    // budget hold leaves the recorded calls and charges unchanged. OpenCode 2
    // also has a case with its session directory recorded on the call.
    for (name, expected_root, snapshot) in [
        (
            "pi.json",
            Some("/repo"),
            "3880562496734254c7f90e3b729381d23ba4029c175d98d49f71c8ef4841b574",
        ),
        (
            "opencode2.json",
            None,
            "40d641f23d845189b2628e074044a2cb9101113fc51e38ad5d93af50f2035a5b",
        ),
        (
            "opencode2.json",
            Some("/repo"),
            "468756e3e8e28692df6da8db2cf5766a931f97338f2d9d14464fae8c852b4aea",
        ),
    ] {
        let replay = Replay::new();
        let mut row = sample(name)["payer_row"].clone();
        row["usage_json"] = Value::Null;
        row["charge_basis"] = json!("metered_api");
        row["admission_id"] = json!(ADMISSION);
        row["outcome"] = json!("success");
        replay.declare_payer(text(&row, "harness"), text(&row, "session"));
        let host = replay.host(&row, json!({"input":3}), Some("stop"));
        if expected_root.is_none() {
            let db = replay
                .home
                .join("cortexkit/thalamus-harness/opencode-sessions")
                .join(text(&row, "session"))
                .join("opencode.db");
            Connection::open(db)
                .unwrap()
                .execute("UPDATE session_v2 SET directory=NULL", [])
                .unwrap();
        }
        place_hold(&replay.state);
        replay.payer(&row);
        replay.drain(&replay.payer, AT);
        replay.drain(host.as_ref(), AT);
        assert_eq!(replay.price(AT), 1);
        assert_usage(&replay, &["input/token=3"]);
        assert_charge(&replay, Some(3_000), 1);
        assert_eq!(
            replay.column("SELECT project_root FROM usage_event WHERE project_root IS NOT NULL"),
            expected_root.into_iter().collect::<Vec<_>>(),
        );
        assert_eq!(
            immutable_snapshot(&replay),
            snapshot,
            "{name}: completed rows changed"
        );
        assert_eq!(
            replay.column("SELECT request_id FROM budget_event_link"),
            [ADMISSION],
            "{name}"
        );
    }
}

const CLAUDE_COUNTS: &[&str] = &[
    "cache_read/token=19",
    "cache_write/token_cache_1h=5",
    "cache_write/token_cache_5m=2",
    "input/token=13",
    "output/token=9*",
    "reasoning/token=4*",
];
const OPENCODE_COUNTS: &[&str] = &["input/token=7*", "output/token=3*"];

fn cut_opencode_payer() -> Value {
    let mut row = sample("opencode2.json")["payer_row"].clone();
    row["provider"] = json!("anthropic");
    row["model"] = json!("claude-opus-5-5");
    row["charge_basis"] = json!("metered_api");
    row["auth_selection"] = json!("hold-credential");
    row["account_ref"] = json!("payer-account");
    row["admission_id"] = json!(ADMISSION);
    row
}

#[test]
fn thalamus_cut_opencode_without_tokens_charges_the_key_and_links_the_hold() {
    use crate::ops::{budget_verdict_for_module_with_clock, dispatch_with_clock, OP_LIMITS_STATUS};

    let replay = Replay::new();
    let row = cut_opencode_payer();
    replay.declare_payer("opencode", text(&row, "session"));
    let host = replay.cut_opencode(&row);
    place_hold(&replay.state);
    let mut config = replay.state.desired_config();
    config.spend_limits =
        serde_json::from_value(json!({"sign_in":{"hold-credential":{"day_usd":1}}})).unwrap();
    replay.state.publish_desired(config, 2);
    replay.payer(&row);
    replay.drain(&replay.payer, AT);
    replay.drain(&host, AT);
    assert_eq!(
        replay.column("SELECT producer || ':' || producer_ref FROM usage_event"),
        [format!("opencode:{}", text(&row, "step_ref"))]
    );
    assert_usage(&replay, OPENCODE_COUNTS);
    assert_eq!(
        replay.column(
            "SELECT charge_basis || ':' || auth_selection || ':' || account_ref FROM usage_event"
        ),
        ["metered_api:hold-credential:payer-account"]
    );
    assert_eq!(
        replay.column("SELECT request_id FROM budget_event_link"),
        [ADMISSION]
    );
    assert_eq!(replay.price(AT), 1);
    assert_charge(&replay, Some(13_000), 2);
    replay.state.reconcile_budget_in_utc_for_test(AT + 1);
    let status =
        dispatch_with_clock(&replay.state, OP_LIMITS_STATUS, json!({}), || AT + 1).unwrap();
    assert_eq!(
        status["sign_in"]["hold-credential"]["day"]["priced_nanos"],
        13_000
    );
    let next = budget_verdict_for_module_with_clock(
        &replay.state,
        &json!({"request_id":"next", "kind":"model", "est_cost_nanos":999_987_001,
            "credential_id":"hold-credential", "card":"never"}),
        "thalamus-harness",
        || AT + 2,
    )
    .unwrap();
    assert_eq!(next["decision"], "refuse");
    assert_eq!(next["limit"]["scope"], "sign_in");
    assert_eq!(next["limit"]["spent_nanos"], 13_000);
}

const REPORTED_CUT_USAGE: &str = r#"{"cache_write_1h_tokens":5971,"cache_write_5m_tokens":0,
    "usage":{"cache_write_tokens":5971,"cached_input_tokens":557973,"input_tokens":2}}"#;

#[test]
fn thalamus_cut_opencode_without_estimates_uses_reported_counts_and_cache_lifetime() {
    let replay = Replay::new();
    let mut row = cut_opencode_payer();
    row["usage_json"] = json!(REPORTED_CUT_USAGE);
    // The presence of counts, not a particular payer outcome, decides the join.
    row["outcome"] = json!("success");
    replay.declare_payer("opencode", text(&row, "session"));
    let host = replay.cut_opencode(&row);
    replay.payer(&row);
    replay.drain(&replay.payer, AT);
    replay.drain(&host, AT);
    assert_eq!(
        replay.column("SELECT producer_ref FROM usage_event"),
        [text(&row, "step_ref")]
    );
    assert_usage(
        &replay,
        &[
            "cache_read/token=557973",
            "cache_write/token_cache_1h=5971",
            "cache_write/token_cache_5m=0",
            "input/token=2",
        ],
    );
    assert_eq!(replay.price(AT), 1);
    assert_charge(&replay, Some(557_973 * 3_000 + 5_971 * 6_000 + 2_000), 4);
}

#[test]
fn thalamus_opencode_completed_reply_keeps_transcript_counts_with_reported_payer_usage() {
    let replay = Replay::new();
    let mut row = cut_opencode_payer();
    row["usage_json"] = json!(REPORTED_CUT_USAGE);
    row["outcome"] = json!("completed");
    replay.declare_payer("opencode", text(&row, "session"));
    let host = replay.host(
        &row,
        json!({"input":17,"output":3,"cache":{"write":5971}}),
        Some("stop"),
    );
    replay.payer(&row);
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    assert_usage(
        &replay,
        &[
            "cache_write/token_cache_1h=5971",
            "cache_write/token_cache_5m=0",
            "input/token=17",
            "output/token=3",
        ],
    );
    assert_eq!(
        replay.column("SELECT auth_selection FROM usage_event"),
        ["hold-credential"]
    );
}

/// The app stored the count that the reply began with, or zeros.
#[test]
fn thalamus_unfinished_request_takes_the_reported_counts_over_the_apps() {
    for outcome in ["cut", "failed"] {
        for counts in [
            json!({"input":2,"output":1,"cache":{"read":557_973,"write":5971}}),
            json!({"input":0,"output":0,"cache":{"read":0,"write":0}}),
        ] {
            let replay = Replay::new();
            let mut row = cut_opencode_payer();
            row["usage_json"] = json!(
                r#"{"cache_write_1h_tokens":5971,
                "cache_write_5m_tokens":0,"usage":{"cache_write_tokens":5971,
                "cached_input_tokens":557973,"input_tokens":2,"output_tokens":40}}"#
            );
            row["outcome"] = json!(outcome);
            replay.declare_payer("opencode", text(&row, "session"));
            let host = replay.host(&row, counts, Some("error"));
            replay.payer(&row);
            replay.drain(&replay.payer, AT);
            replay.drain(host.as_ref(), AT);
            assert_usage(
                &replay,
                &[
                    "cache_read/token=557973",
                    "cache_write/token_cache_1h=5971",
                    "cache_write/token_cache_5m=0",
                    "input/token=2",
                    "output/token=40",
                ],
            );
        }
    }
}

#[test]
fn thalamus_cut_opencode_without_tokens_is_order_independent_and_survives_restart() {
    let mut snapshots = Vec::new();
    for payer_first in [true, false] {
        let replay = Replay::new();
        let row = cut_opencode_payer();
        replay.declare_payer("opencode", text(&row, "session"));
        let mut host = replay.cut_opencode(&row);
        if payer_first {
            replay.payer(&row);
            replay.drain(&replay.payer, AT);
        } else {
            replay.drain(&replay.payer, AT);
            replay.drain(&host, AT);
            assert!(replay
                .column("SELECT producer_ref FROM usage_event")
                .is_empty());
            drop(host);
            host = OpenCodeThalamusSource::from_data_home(replay.home.clone());
            replay.drain(&host, AT + 1);
            assert!(replay
                .column("SELECT producer_ref FROM usage_event")
                .is_empty());
            replay.payer(&row);
        }
        replay.drain(&replay.payer, AT + 2);
        replay.drain(&host, AT + 2);
        assert_eq!(
            replay.column("SELECT producer_ref FROM usage_event"),
            [text(&row, "step_ref")]
        );
        assert_usage(&replay, OPENCODE_COUNTS);
        assert_eq!(replay.price(AT + 2), 1);
        let snapshot = immutable_snapshot(&replay);
        drop(host);
        let host = OpenCodeThalamusSource::from_data_home(replay.home.clone());
        replay.drain(&host, AT + 3);
        assert_eq!(replay.price(AT + 3), 0);
        assert_eq!(immutable_snapshot(&replay), snapshot);
        snapshots.push(snapshot);
    }
    assert_eq!(snapshots[0], snapshots[1]);
}

#[test]
fn thalamus_cut_opencode_without_tokens_is_counted_from_a_row_half_an_hour_late() {
    let replay = Replay::new();
    let row = cut_opencode_payer();
    replay.declare_payer("opencode", text(&row, "session"));
    let host = replay.cut_opencode(&row);
    let late = AT + COUNTS_WAIT_MS / 2;
    for at in [AT, late] {
        replay.drain(&replay.payer, at);
        replay.drain(&host, at);
        assert_usage(&replay, &[]);
    }
    replay.payer(&row);
    replay.drain(&replay.payer, late + 1);
    replay.drain(&host, late + 1);
    assert_usage(&replay, OPENCODE_COUNTS);
}

/// The store is declared, but the payer store has never heard of the session.
#[test]
fn thalamus_cut_opencode_in_a_session_without_payer_is_dismissed_unseen() {
    let replay = Replay::new();
    let host = replay.cut_opencode(&cut_opencode_payer());
    replay.finish_opencode();
    let end = 1050 + COUNTS_WAIT_MS;
    for (at, waits) in [(end - 1, true), (end, false)] {
        replay.drain(&replay.payer, at);
        replay.drain(&host, at);
        assert_eq!(replay.opencode_ack().is_empty(), waits, "{at}");
        assert!(replay
            .column("SELECT producer_ref FROM usage_event")
            .is_empty());
    }
    // The ledger holds no payer records, and the dismissed call must not make it
    // report a payer coverage.
    let request = LedgerCoverageRequest {};
    let coverage = replay
        .state
        .with_conn(|conn| Ok(ledger_coverage(conn, &request, end).unwrap()))
        .unwrap();
    assert!(coverage.thalamus_payer.is_none(), "{coverage:?}");
}

#[test]
fn thalamus_cut_opencode_dismissal_releases_ack_without_a_call_and_counts_late_payers() {
    use crate::ops::{dispatch_with_clock, OP_LEDGER_COVERAGE};

    #[derive(Debug, PartialEq, Eq)]
    enum End {
        Empty,
        Null,
        Conflict,
        Timeout,
        Excluded,
    }
    let start = 110_000;
    for end in [
        End::Empty,
        End::Null,
        End::Conflict,
        End::Timeout,
        End::Excluded,
    ] {
        let replay = Replay::new();
        let row = cut_opencode_payer();
        replay.declare_payer("opencode", text(&row, "session"));
        let host = replay.cut_opencode(&row);
        replay.finish_opencode();
        let dismissed = || {
            replay.column(
            "SELECT identity FROM thalamus_payer_coverage WHERE kind='dismissed_without_counts'",
        )
        };
        replay.drain(&replay.payer, start);
        replay.drain(&host, start);
        assert!(
            replay.opencode_ack().is_empty(),
            "{end:?} was acknowledged while still waiting"
        );
        assert!(dismissed().is_empty(), "{end:?} was dismissed prematurely");
        assert_eq!(
            replay.state.payer_waiting().get("opencode-thalamus"),
            Some(&1)
        );

        let mut at = start + 1;
        match end {
            End::Empty | End::Null => {
                let mut no_counts = row.clone();
                no_counts["usage_json"] = if end == End::Empty {
                    json!(r#"{"usage":{}}"#)
                } else {
                    Value::Null
                };
                replay.payer(&no_counts);
            }
            End::Conflict => {
                for (id, usage) in [
                    ("conflict-a", r#"{"usage":{"input_tokens":1}}"#),
                    ("conflict-b", r#"{"usage":{"input_tokens":2}}"#),
                ] {
                    let mut conflicting = row.clone();
                    conflicting["attempt_id"] = json!(id);
                    conflicting["usage_json"] = json!(usage);
                    replay.payer(&conflicting);
                }
            }
            End::Timeout => {
                at = 1050 + COUNTS_WAIT_MS;
                replay.drain(&replay.payer, at - 1);
                replay.drain(&host, at - 1);
                assert!(replay.opencode_ack().is_empty());
                assert!(dismissed().is_empty());
            }
            End::Excluded => {
                // An already mirrored row still cannot authorize a tokenless call
                // when the payer source is excluded before the join.
                replay.payer(&row);
                replay.drain(&replay.payer, at);
                let mut config = replay.state.desired_config();
                config.harness_ingest.exclude.push("thalamus-payer".into());
                replay.state.publish_desired(config, 1);
            }
        }
        if end != End::Excluded {
            replay.drain(&replay.payer, at);
        }
        replay.drain(&host, at);
        assert_eq!(
            replay.opencode_ack(),
            [(at - 60_000).to_string()],
            "{end:?}"
        );
        assert_eq!(dismissed().len(), 1, "{end:?}");
        assert!(
            replay
                .column("SELECT producer_ref FROM usage_event")
                .is_empty(),
            "{end:?}"
        );
        assert_usage(&replay, &[]);
        assert_eq!(replay.price(at), 0);
        assert_eq!(
            replay.column("SELECT locator FROM set_aside_record ORDER BY locator"),
            if end == End::Conflict {
                vec!["payer.db:attempt:conflict-a", "payer.db:attempt:conflict-b"]
            } else {
                vec![]
            }
        );
        let coverage =
            dispatch_with_clock(&replay.state, OP_LEDGER_COVERAGE, json!({}), || at).unwrap();
        assert_eq!(
            coverage["thalamus_payer"],
            json!({
                "transcript_calls_without_payer":0,"late_payer_rows":0,"unmatched_main_rows":0,
                "set_aside_payer_rows":if end == End::Conflict { 2 } else { 0 },"owner_disagreements":0,
                "cache_split_mismatches":0,"waiting_calls_by_reader":{"opencode-thalamus":0}
            }),
            "{end:?}"
        );

        if end == End::Timeout {
            replay.payer(&row);
            replay.drain(&replay.payer, at + 1);
            assert_eq!(
                replay.column("SELECT identity FROM thalamus_payer_coverage WHERE kind='late'"),
                [text(&row, "attempt_id")]
            );
            drop(host);
            // Forget the read position to force the restart to see the dismissed row again.
            replay
                .state
                .ordered_write(|tx| {
                    tx.execute("DELETE FROM opencode_position", [])
                        .map_err(|error| error.to_string())?;
                    Ok(((), true))
                })
                .unwrap();
            replay.drain(
                &OpenCodeThalamusSource::from_data_home(replay.home.clone()),
                at + 2,
            );
            assert!(replay
                .column("SELECT producer_ref FROM usage_event")
                .is_empty());
            assert_eq!(dismissed().len(), 1);
        }
    }
}

#[test]
fn thalamus_cut_opencode_old_reply_is_decided_at_the_first_qualifying_read() {
    let at = AT + COUNTS_WAIT_MS;
    for (with_counts, payer_first) in [(false, false), (false, true), (true, true)] {
        let replay = Replay::new();
        let row = cut_opencode_payer();
        replay.declare_payer("opencode", text(&row, "session"));
        let host = replay.cut_opencode(&row);
        replay.finish_opencode();
        if with_counts {
            replay.payer(&row);
        }
        if !payer_first {
            replay.drain(&host, at);
            assert!(replay.opencode_ack().is_empty(), "no payer read yet");
        }
        replay.drain(&replay.payer, at);
        replay.drain(&host, at);
        assert_eq!(replay.opencode_ack(), [(at - 60_000).to_string()]);
        assert_eq!(
            replay.state.payer_waiting().get("opencode-thalamus"),
            Some(&0)
        );
        assert_usage(&replay, if with_counts { OPENCODE_COUNTS } else { &[] });
    }
}

#[test]
fn thalamus_cut_opencode_second_look_keeps_dismissed_messages_dismissed() {
    let replay = Replay::new();
    let row = cut_opencode_payer();
    let session = text(&row, "session");
    replay.declare_payer("opencode", session);
    let host = replay.cut_opencode(&row);
    let database = replay
        .home
        .join("cortexkit/thalamus-harness/opencode-sessions")
        .join(session)
        .join("opencode.db");
    Connection::open(database)
        .unwrap()
        .execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i+1 FROM n WHERE i<64)
         INSERT INTO session_message
         SELECT 'old-cut-'||i,session_id,type,i,time_created,time_updated,data
         FROM n CROSS JOIN session_message WHERE seq=1;",
        )
        .unwrap();
    let at = AT + COUNTS_WAIT_MS;
    replay.drain(&replay.payer, at);
    replay.drain(&host, at);
    let facts = || {
        replay.column(
            "SELECT kind || ':' || identity FROM thalamus_payer_coverage ORDER BY kind,identity",
        )
    };
    assert_eq!(facts().len(), 64);
    assert!(replay
        .column("SELECT producer_ref FROM usage_event")
        .is_empty());

    // Ending the folder forces a whole-store look, not just another tail read.
    // Even the message whose payer is now known must stay dismissed.
    replay.payer(&row);
    replay.drain(&replay.payer, at + 1);
    let before = facts();
    replay.finish_opencode();
    replay.drain(&host, at + 2);
    assert_eq!(replay.opencode_ack(), [(at + 2 - 60_000).to_string()]);
    assert_eq!(facts(), before);
    assert!(replay
        .column("SELECT producer_ref FROM usage_event")
        .is_empty());
    assert!(replay
        .column("SELECT locator FROM set_aside_record")
        .is_empty());
    assert!(replay
        .column("SELECT event_id FROM thalamus_payer_first_seen")
        .is_empty());
}

#[test]
fn thalamus_cut_opencode_malformed_main_counts_are_set_aside() {
    let replay = Replay::new();
    let row = cut_opencode_payer();
    replay.declare_payer("opencode", text(&row, "session"));
    let host = replay.cut_opencode(&row);
    let malformed = [
        (
            "empty-estimates",
            r#"{"usage":{"input_tokens":1},"estimated":[]}"#,
        ),
        (
            "missing-estimated-counter",
            r#"{"usage":{"input_tokens":1},"estimated":["output_tokens"]}"#,
        ),
        (
            "mixed-models",
            r#"{"usage":{"input_tokens":1},"usage_by_model":[]}"#,
        ),
        (
            "reasoning-without-inclusion",
            r#"{"usage":{"reasoning_tokens":1}}"#,
        ),
        ("unknown-counter", r#"{"usage":{"future_tokens":1}}"#),
    ];
    for (attempt, usage) in malformed {
        let mut bad = row.clone();
        bad["attempt_id"] = json!(attempt);
        bad["usage_json"] = json!(usage);
        bad["auth_selection"] = json!("not-the-payer");
        replay.payer(&bad);
    }
    replay.payer(&row);
    replay.drain(&replay.payer, AT);
    replay.drain(&host, AT);
    assert_eq!(
        replay.column(
            "SELECT identity FROM thalamus_payer_coverage WHERE kind='set_aside' ORDER BY identity"
        ),
        malformed.map(|(attempt, _)| attempt)
    );
    assert_usage(&replay, OPENCODE_COUNTS);
    assert_eq!(
        replay.column("SELECT auth_selection FROM usage_event"),
        ["hold-credential"]
    );
}
const PI_COUNTS: &[&str] = &["input/token=11", "output/token=3*"];

fn assert_sample(name: &str, host_counts: Value, expected: &[&str], nanos: i64) {
    for metered in [false, true] {
        let replay = Replay::new();
        let mut row = sample(name)["payer_row"].clone();
        if metered {
            // Samples do not assert a charge basis. Keep that case verbatim
            // and also give a copy a metered payer to check the arithmetic.
            row["charge_basis"] = json!("metered_api");
        }
        replay.declare_payer(text(&row, "harness"), text(&row, "session"));
        replay.payer(&row);
        let host = replay.host(&row, host_counts.clone(), None);
        replay.drain(&replay.payer, AT);
        replay.drain(host.as_ref(), AT);
        assert_eq!(
            replay.column("SELECT producer_ref FROM usage_event"),
            [text(&row, "step_ref")],
            "{name}"
        );
        assert_eq!(
            replay.column("SELECT usage_json FROM thalamus_payer_record"),
            [text(&row, "usage_json")]
        );
        assert_usage(&replay, expected);
        replay.price(AT);
        assert_charge(&replay, metered.then_some(nanos), expected.len());
        assert!(
            replay
                .column("SELECT reason FROM set_aside_record")
                .is_empty(),
            "{name}"
        );
    }
}

#[test]
fn thalamus_stopped_claude_code_sample_uses_payer_counts() {
    assert_sample(
        "claude-code.json",
        json!({"input_tokens":13,"output_tokens":0}),
        CLAUDE_COUNTS,
        156_000,
    );
}

fn append_claude(path: &Path, record: &Value) {
    let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
    writeln!(file, "{record}").unwrap();
}

fn first_claude_line(path: &Path) -> Value {
    serde_json::from_str(fs::read_to_string(path).unwrap().lines().next().unwrap()).unwrap()
}

#[test]
fn thalamus_stopped_claude_counts_on_the_next_growing_pass_and_blocks_its_key() {
    use crate::ops::{budget_verdict_for_module_with_clock, dispatch_with_clock, OP_LIMITS_STATUS};

    let replay = Replay::new();
    let mut row = sample("claude-code.json")["payer_row"].clone();
    row["charge_basis"] = json!("metered_api");
    row["auth_selection"] = json!("paid-claude-key");
    let session = text(&row, "session");
    let reference = text(&row, "step_ref");
    replay.declare_payer("claude-code", session);
    let host = replay.host(&row, json!({"input_tokens":8,"output_tokens":7}), None);
    let mut config = replay.state.desired_config();
    config.spend_limits =
        serde_json::from_value(json!({"sign_in":{"paid-claude-key":{"day_usd":1}}})).unwrap();
    replay.state.publish_desired(config, 2);
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    assert!(replay
        .column("SELECT producer_ref FROM usage_event")
        .is_empty());

    let path = replay.claude_transcript(session);
    let first = first_claude_line(&path);
    let mut later = first.clone();
    later["requestId"] = json!("req_later");
    later["message"]["id"] = json!("msg_later");
    append_claude(&path, &later);
    replay.payer(&row);
    replay.drain(&replay.payer, AT + 1);
    replay.drain(host.as_ref(), AT + 1);
    assert_eq!(
        replay.column("SELECT producer_ref FROM usage_event"),
        [reference]
    );
    assert_usage(&replay, CLAUDE_COUNTS);
    assert_eq!(replay.price(AT + 1), 1);
    assert_charge(&replay, Some(156_000), CLAUDE_COUNTS.len());
    replay.state.reconcile_budget_in_utc_for_test(AT + 1);
    let status =
        dispatch_with_clock(&replay.state, OP_LIMITS_STATUS, json!({}), || AT + 1).unwrap();
    assert_eq!(
        status["sign_in"]["paid-claude-key"]["day"]["priced_nanos"],
        156_000
    );
    let next = budget_verdict_for_module_with_clock(
        &replay.state,
        &json!({"request_id":"next", "kind":"model", "est_cost_nanos":999_844_001,
            "credential_id":"paid-claude-key", "card":"never"}),
        "thalamus-harness",
        || AT + 2,
    )
    .unwrap();
    assert_eq!(next["decision"], "refuse");
    assert_eq!(next["limit"]["spent_nanos"], 156_000);

    let snapshot = immutable_snapshot(&replay);
    let mut late = first;
    late["message"]["stop_reason"] = json!("end_turn");
    // Less than the earlier line said, then more than the payer's count.
    for (at, output) in [(AT + 2, 1), (AT + 4, 1_000)] {
        late["message"]["usage"]["output_tokens"] = json!(output);
        append_claude(&path, &late);
        replay.drain(host.as_ref(), at);
        replay.drain(host.as_ref(), at + 1);
        assert_eq!(immutable_snapshot(&replay), snapshot, "{output}");
        for evidence in [
            "SELECT reason FROM set_aside_record",
            "SELECT event_id FROM quarantine_evidence",
        ] {
            assert!(replay.column(evidence).is_empty(), "{output} {evidence}");
        }
    }
}

#[test]
fn thalamus_stopped_claude_reply_written_after_its_payer_row_counts_at_once() {
    let replay = Replay::new();
    let mut row = sample("claude-code.json")["payer_row"].clone();
    let session = text(&row, "session").to_owned();
    replay.declare_payer("claude-code", &session);
    let host = replay.host(
        &row,
        json!({"input_tokens":3,"output_tokens":4}),
        Some("end_turn"),
    );
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT + PAYER_WAIT_MS);

    for (key, value) in [
        ("attempt_id", "stopped-attempt"),
        ("step_ref", "req_stopped"),
        ("provider_request_id", "req_stopped"),
        ("provider_response_id", "msg_stopped"),
    ] {
        row[key] = json!(value);
    }
    replay.payer(&row);
    let at = AT + PAYER_WAIT_MS;
    replay.drain(&replay.payer, at + 1);
    replay.drain(host.as_ref(), at + 1);
    let path = replay.claude_transcript(&session);
    let mut stopped = first_claude_line(&path);
    stopped["requestId"] = json!("req_stopped");
    stopped["message"]["id"] = json!("msg_stopped");
    stopped["message"]["stop_reason"] = Value::Null;
    append_claude(&path, &stopped);
    replay.drain(host.as_ref(), at + 2);
    assert_eq!(
        replay.column("SELECT producer_ref FROM usage_event WHERE producer_ref='req_stopped'"),
        ["req_stopped"]
    );
}

#[test]
fn thalamus_claude_incomplete_replies_without_an_agreed_counted_stop_wait_for_quiet() {
    for case in [
        "missing",
        "no counts",
        "completed",
        "completed with estimates",
        "conflict",
        "chat unknown to the payer store",
    ] {
        let replay = Replay::new();
        let mut row = sample("claude-code.json")["payer_row"].clone();
        let unknown_chat = case == "chat unknown to the payer store";
        if !unknown_chat {
            replay.declare_payer("claude-code", text(&row, "session"));
        }
        let host = replay.host(&row, json!({"input_tokens":3,"output_tokens":1}), None);
        match case {
            "missing" => {}
            "no counts" => {
                row["usage_json"] = json!(r#"{"usage":{}}"#);
                replay.payer(&row);
            }
            "completed" => {
                row["usage_json"] = json!(r#"{"usage":{"input_tokens":100,"output_tokens":100}}"#);
                row["outcome"] = json!("success");
                replay.payer(&row);
            }
            "completed with estimates" => {
                row["outcome"] = json!("success");
                replay.payer(&row);
            }
            "conflict" => {
                replay.payer(&row);
                row["attempt_id"] = json!("contradicting-attempt");
                row["auth_selection"] = json!("different-key");
                replay.payer(&row);
            }
            _ if unknown_chat => replay.payer(&row),
            _ => unreachable!(),
        }
        replay.drain(&replay.payer, AT);
        replay.drain(host.as_ref(), AT);
        let path = replay.claude_transcript(text(&row, "session"));
        let mut later = first_claude_line(&path);
        later["message"]["usage"]["output_tokens"] = json!(4);
        append_claude(&path, &later);
        replay.drain(host.as_ref(), AT + 1);
        let quiet_at = AT + 1 + CLAUDE_CODE_QUIET_WINDOW_MS;
        replay.drain(host.as_ref(), quiet_at - 1);
        assert!(
            replay
                .column("SELECT producer_ref FROM usage_event")
                .is_empty(),
            "{case}"
        );
        replay.drain(host.as_ref(), quiet_at);
        if case == "missing" {
            // Once the parser emits, the join still gives a missing payer row its own wait.
            replay.drain(&replay.payer, quiet_at + PAYER_WAIT_MS);
            replay.drain(host.as_ref(), quiet_at + PAYER_WAIT_MS);
        }
        assert_eq!(
            replay.column("SELECT producer_ref FROM usage_event"),
            [text(&row, "step_ref")],
            "{case}"
        );
        if case == "completed with estimates" {
            // The existing estimates rule still applies when the call settles
            // normally; estimates alone do not prove that the reply was cut.
            assert_usage(&replay, CLAUDE_COUNTS);
        } else {
            assert_usage(&replay, &["input/token=3", "output/token=4"]);
        }
        assert!(replay.column("SELECT identity FROM thalamus_payer_coverage WHERE kind='claude_response_settled_early'").is_empty());
    }
}

#[test]
fn thalamus_failed_claude_payer_only_fast_pass_settles_without_opening_the_file() {
    let replay = Replay::new();
    let mut row = sample("claude-code.json")["payer_row"].clone();
    row["outcome"] = json!("failed");
    let session = text(&row, "session");
    replay.declare_payer("claude-code", session);
    let host = replay.host(&row, json!({"input_tokens":8,"output_tokens":7}), None);
    replay.claude_done();
    // A session that belongs to another chat: the payer row names the session of
    // the file, the ledger the chat.
    let roots = replay.claude_roots_dir().join("roots.json");
    let mut declaration: Value = serde_json::from_slice(&fs::read(&roots).unwrap()).unwrap();
    declaration["roots"][0]["owner_session"] = json!("owning-chat");
    fs::write(roots, declaration.to_string()).unwrap();
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    let ack = crate::harness_paths::claude_sessions(replay.home.clone())
        .unwrap()
        .ack;
    let acknowledged = || {
        serde_json::from_slice::<Value>(&fs::read(&ack).unwrap()).unwrap()["read_through"].clone()
    };
    assert_eq!(acknowledged(), json!([]));
    assert!(replay
        .column("SELECT producer_ref FROM usage_event")
        .is_empty());

    let path = replay.claude_transcript(session);
    let detached = replay.home.join("detached.jsonl");
    fs::rename(&path, &detached).unwrap();
    replay.payer(&row);
    replay
        .payer
        .drain_fast(&replay.state, AT + 1, &STOP)
        .unwrap();
    let ledger = |sql: &str| {
        let run = |tx: &rusqlite::Transaction<'_>| {
            tx.execute_batch(sql).unwrap();
            Ok(((), true))
        };
        replay.state.ordered_write(run).unwrap();
    };
    // A write that fails leaves the reply to the next pass.
    ledger(
        "CREATE TRIGGER refuse BEFORE INSERT ON usage_event
            BEGIN SELECT RAISE(ABORT,'refused by the test'); END;",
    );
    assert!(host.drain_fast(&replay.state, AT + 1, &STOP).is_err());
    ledger("DROP TRIGGER refuse;");
    host.drain_fast(&replay.state, AT + 1, &STOP).unwrap();
    assert_eq!(
        replay
            .column("SELECT producer_ref || ' ' || session || ' ' || work_class FROM usage_event"),
        [format!(
            "{} owning-chat payer-refusal-replay",
            text(&row, "step_ref")
        )]
    );
    assert_usage(&replay, CLAUDE_COUNTS);
    assert_eq!(
        acknowledged(),
        json!([]),
        "the fast pass does not publish deletion acknowledgements"
    );
    fs::rename(&detached, path).unwrap();
    replay.drain(host.as_ref(), AT + 2);
    assert_eq!(acknowledged()[0]["session"], session);
}

#[test]
fn thalamus_stopped_claude_response_and_its_part_keep_their_own_completion_after_restart() {
    let ledger = tempfile::tempdir().unwrap();
    let mut replay = Replay::new();
    replay.state = crate::state::leased_test_state(&ledger);
    let row = sample("claude-code.json")["payer_row"].clone();
    let session = text(&row, "session");
    let reference = text(&row, "step_ref");
    let part = format!("{reference}:advisor:1");
    replay.declare_payer("claude-code", session);
    let host = replay.host(&row, json!({"input_tokens":8,"output_tokens":7,
        "iterations":[{"type":"advisor_message","model":"claude-haiku-5-5","input_tokens":8,"output_tokens":2}]}), None);
    let path = replay.claude_transcript(session);
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    assert!(replay
        .column("SELECT producer_ref FROM usage_event")
        .is_empty());

    // Both the parser and the payer reader start from an empty process cache.
    let restart = |replay: &mut Replay| {
        drop(std::mem::replace(&mut replay.state, test_state()));
        replay.state = crate::state::leased_test_state(&ledger);
        replay.payer = ThalamusPayerSource::from_data_home(replay.home.clone());
        ClaudeThalamusSource::from_data_home(replay.home.clone())
    };
    drop(host);
    let host = restart(&mut replay);
    replay.payer(&row);
    replay.drain(&replay.payer, AT + 1);
    replay.drain(&host, AT + 1);
    assert_eq!(
        replay.column("SELECT producer_ref FROM usage_event"),
        [reference]
    );
    assert_usage(&replay, CLAUDE_COUNTS);

    let mut later = first_claude_line(&path);
    later["message"]["usage"]["output_tokens"] = json!(1);
    later["message"]["usage"]["iterations"][0]["output_tokens"] = json!(6);
    append_claude(&path, &later);
    replay.claude_done();
    drop(host);
    let host = restart(&mut replay);
    replay.drain(&replay.payer, AT + 2);
    replay.drain(&host, AT + 2);
    let ack = crate::harness_paths::claude_sessions(replay.home.clone())
        .unwrap()
        .ack;
    let acknowledged = || {
        serde_json::from_slice::<Value>(&fs::read(&ack).unwrap()).unwrap()["read_through"].clone()
    };
    assert_eq!(acknowledged(), json!([]));
    assert_eq!(
        replay.column("SELECT producer_ref FROM usage_event"),
        [reference]
    );
    replay.drain(&host, AT + 2 + CLAUDE_CODE_QUIET_WINDOW_MS);
    assert_eq!(
        replay.column("SELECT producer_ref FROM usage_event ORDER BY producer_ref"),
        [reference, part.as_str()]
    );
    assert_eq!(replay.column("SELECT CAST(m.quantity_units AS TEXT) FROM measurement m JOIN usage_event e USING(event_key) WHERE e.producer_ref LIKE '%:advisor:1' AND m.role='output'"), ["6"]);
    assert_eq!(replay.column("SELECT identity FROM thalamus_payer_coverage WHERE kind='claude_response_settled_early'").len(), 1);
    assert_eq!(acknowledged()[0]["session"], session);
    assert!(replay
        .column("SELECT reason FROM set_aside_record")
        .is_empty());
}

#[test]
fn thalamus_stopped_payer_does_not_settle_a_personal_claude_reply() {
    use crate::refresher::claude_code_source::ClaudeCodeSource;

    let replay = Replay::new();
    let row = sample("claude-code.json")["payer_row"].clone();
    let session = text(&row, "session");
    let _host = replay.host(&row, json!({"input_tokens":8,"output_tokens":7}), None);
    let project = replay.home.join(".claude/projects/personal");
    fs::create_dir_all(&project).unwrap();
    fs::copy(
        replay.claude_transcript(session),
        project.join("personal.jsonl"),
    )
    .unwrap();
    let personal = ClaudeCodeSource::from_home(Some(replay.home.clone().into_os_string()));
    replay.declare_payer("claude-code", session);
    replay.payer(&row);
    replay.drain(&replay.payer, AT);
    replay.drain(&personal, AT);
    assert!(replay
        .column("SELECT producer_ref FROM usage_event")
        .is_empty());
    replay.drain(&personal, AT + CLAUDE_CODE_QUIET_WINDOW_MS);
    assert_eq!(
        replay.column("SELECT producer_ref FROM usage_event"),
        [text(&row, "step_ref")]
    );
    assert_usage(&replay, &["input/token=8", "output/token=7"]);
}

#[test]
fn thalamus_claude_early_settlement_marker_is_not_served_coverage() {
    use astrocyte_core::report::{CLAUDE_RESPONSE_SETTLED_EARLY, DISMISSED_WITHOUT_COUNTS};

    let replay = Replay::new();
    replay
        .state
        .ordered_write(|tx| {
            for kind in [CLAUDE_RESPONSE_SETTLED_EARLY, DISMISSED_WITHOUT_COUNTS] {
                tx.execute(
                    "INSERT INTO thalamus_payer_coverage VALUES (?1,'event')",
                    [kind],
                )
                .unwrap();
            }
            Ok(((), true))
        })
        .unwrap();
    replay
        .state
        .with_conn(|conn| {
            let report = ledger_coverage(conn, &LedgerCoverageRequest {}, AT).unwrap();
            assert!(report.thalamus_payer.is_none());
            Ok(())
        })
        .unwrap();
}

#[test]
fn thalamus_stopped_opencode2_sample_uses_payer_counts() {
    assert_sample(
        "opencode2.json",
        json!({"input":0,"output":0}),
        OPENCODE_COUNTS,
        13_000,
    );
}

#[test]
fn thalamus_payer_credit_applies_to_a_stopped_call_with_a_local_provider_alias() {
    let ledger = tempfile::tempdir().unwrap();
    let mut replay = Replay::new();
    replay.state = crate::state::leased_test_state(&ledger);
    let mut row = sample("opencode2.json")["payer_row"].clone();
    row["provider"] = json!("anthropic-platform");
    row["model"] = json!("vendor-model");
    row["auth_selection"] = json!("oauth:anthropic:personal");
    row["charge_basis"] = json!("subscription_included");
    replay.declare_payer(text(&row, "harness"), text(&row, "session"));
    replay.payer(&row);
    replay
        .db
        .execute_batch(
            "ALTER TABLE payer_record ADD COLUMN paid_credits INTEGER;
         UPDATE payer_record SET paid_credits=1;
         UPDATE payer_session SET owner_principal=NULL;",
        )
        .unwrap();

    let mut transcript = row;
    transcript["provider"] = json!("local-provider");
    transcript["model"] = json!("local-model");
    let _host = replay.host(&transcript, json!({"input":0,"output":0}), None);
    replay.drain(&replay.payer, AT);
    assert!(replay
        .column("SELECT producer_ref FROM usage_event")
        .is_empty());

    replay
        .db
        .execute_batch(
            "UPDATE payer_record SET paid_credits=NULL;
         UPDATE payer_meta SET value='restored' WHERE key='incarnation';",
        )
        .unwrap();
    drop(replay.state);
    replay.state = crate::state::leased_test_state(&ledger);
    replay.payer = ThalamusPayerSource::from_data_home(replay.home.clone());
    replay.drain(&replay.payer, AT + 1);
    replay.drain(
        &OpenCodeThalamusSource::from_data_home(replay.home.clone()),
        AT + 1,
    );
    assert_usage(&replay, OPENCODE_COUNTS);
    assert_eq!(
        replay.column(
            "SELECT e.charge_basis || ':' || e.provider || ':' || e.model || ':' || c.paid_credits
             FROM usage_event e JOIN plan_credit c USING(event_key)
             WHERE c.provider_paid_credits IS NULL"
        ),
        ["metered_api:anthropic:local-model:1"]
    );
    assert_eq!(
        replay.column("SELECT producer_basis FROM charge_basis_decision"),
        ["subscription_included"]
    );
}

#[test]
fn thalamus_payer_credit_joins_an_older_sign_in_before_or_after_its_transcript() {
    for (transcript_first, statement) in [(false, true), (true, true), (false, false)] {
        const SIGN_IN_COLUMNS: &str = "ALTER TABLE payer_record ADD COLUMN sign_in_provider TEXT;
                                       ALTER TABLE payer_record ADD COLUMN sign_in_method TEXT;";
        const STATE_SIGN_IN: &str = "UPDATE payer_record
            SET sign_in_provider='anthropic-platform',sign_in_method='oauth';";
        let replay = Replay::new();
        let mut row = sample("opencode2.json")["payer_row"].clone();
        row["provider"] = json!("anthropic");
        row["auth_selection"] = json!("older-login");
        row["charge_basis"] = json!("subscription_included");
        replay.declare_payer("opencode", text(&row, "session"));
        let host = replay.host(&row, json!({"input":0,"output":0}), Some("error"));
        if transcript_first {
            replay.drain(&replay.payer, 1_000);
            replay.drain(host.as_ref(), AT);
            assert!(replay
                .column("SELECT producer_ref FROM usage_event")
                .is_empty());
        }
        replay.payer(&row);
        replay
            .db
            .execute_batch(
                "ALTER TABLE payer_record ADD COLUMN paid_credits INTEGER;
                                 UPDATE payer_record SET paid_credits=1;",
            )
            .unwrap();
        if statement {
            replay.db.execute_batch(SIGN_IN_COLUMNS).unwrap();
            replay.db.execute_batch(STATE_SIGN_IN).unwrap();
        }
        replay.drain(&replay.payer, AT + 1);
        replay.drain(host.as_ref(), AT + 1);
        assert_usage(&replay, OPENCODE_COUNTS);
        let original = || {
            replay.column(
            "SELECT e.charge_basis || ':' || e.auth_selection || ':' || COALESCE(c.paid_credits,0)
             FROM usage_event e LEFT JOIN plan_credit c USING(event_key)"
        )
        };
        let expected = [if statement {
            "metered_api:older-login:1"
        } else {
            "subscription_included:older-login:0"
        }];
        assert_eq!(original(), expected, "transcript_first={transcript_first}");

        if statement {
            replay
                .db
                .execute_batch("UPDATE payer_record SET sign_in_provider=NULL,sign_in_method=NULL;")
                .unwrap();
        } else {
            replay.db.execute_batch(SIGN_IN_COLUMNS).unwrap();
            replay.db.execute_batch(STATE_SIGN_IN).unwrap();
        }
        replay
            .db
            .execute_batch("UPDATE payer_meta SET value='replayed' WHERE key='incarnation';")
            .unwrap();
        replay.drain(&replay.payer, AT + 2);
        replay.drain(host.as_ref(), AT + 2);
        assert_eq!(original(), expected);
        assert!(replay
            .column("SELECT incoming_payload FROM rejected_delivery")
            .is_empty());
        assert_eq!(
            replay.column("SELECT COALESCE(sign_in_method,'absent') FROM thalamus_payer_record"),
            [if statement { "oauth" } else { "absent" }]
        );
    }
}

/// The store comes from the THALAMUS writer itself, with synthetic attempts:
/// both sign-in facts, only the provider, neither, both beside a credential
/// name that says nothing, and a fork that has no transcript.
#[test]
fn thalamus_payer_credit_replays_the_writers_own_sign_in_facts() {
    let replay = Replay::new();
    replay
        .state
        .install_catalog(Some(CatalogClient::connect(Arc::new(Rates)).unwrap()))
        .unwrap();
    crate::charge_basis_cache::read_credit_timeline(
        &replay.state,
        1,
        json!([{
            "provider_id":"openai", "auth_method":"chatgpt", "basis":"list_price",
            "established_at_ms":1, "source":{"ref":"fixture","quote":"Synthetic rule."}
        }]),
    )
    .unwrap();
    let payer_path = replay
        .home
        .join("cortexkit/thalamus-harness/payer/payer.db");
    drop(replay.db);
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/vectors/payer-sign-in-v1/payer.db");
    fs::copy(fixture, &payer_path).unwrap();
    let replay = Replay {
        db: Connection::open(payer_path).unwrap(),
        ..replay
    };
    let session = "synthetic-head";
    let answers = ["both", "provider-only", "neither", "older-name"];
    let messages: Vec<_> = (1..).zip(answers).map(|(seq, answer)| json!({
        "id":format!("entry-{answer}"),"session_id":session,"type":"assistant",
        "seq":seq,"time_created":1000,"time_updated":1050,
        "data":{"type":"assistant","model":{"providerID":"openai","id":"example-model"},
             "finish":"stop","time":{"created":1000,"completed":1050},"tokens":{"input":13,"output":2}}
    })).collect();
    write_opencode(
        &replay.home,
        &json!({"session_part":[], "session_message":messages}),
        session,
    );
    replay.drain(&replay.payer, AT);
    let host = OpenCodeThalamusSource::from_data_home(replay.home.clone());
    replay.drain(&host, AT);
    assert_eq!(
        replay.column("SELECT attempt_id FROM thalamus_payer_record ORDER BY seq"),
        ["both", "provider-only", "neither", "older-name", "fork"]
    );
    assert!(replay
        .column("SELECT identity FROM thalamus_payer_coverage WHERE kind='set_aside'")
        .is_empty());

    // Thirteen input tokens at 1,000 nanos and two output tokens at 2,000.
    replay.price(AT);
    assert_eq!(
        replay.column(
            "SELECT producer_ref || '=' || SUM(charge_nanos)
             FROM usage_event JOIN plan_credit USING(event_key) JOIN priced_charge USING(event_key)
             GROUP BY event_key ORDER BY producer_ref"
        ),
        [
            "entry-both=17000",
            "entry-neither=17000",
            "entry-older-name=17000",
            "entry-provider-only=17000",
            "fork=17000"
        ]
    );
}

#[test]
fn thalamus_payer_credit_survives_upgrade_and_replay_without_doubling_the_bill() {
    use crate::ops::{
        budget_verdict_for_module_with_clock, dispatch_with_clock, OP_LIMITS_STATUS, OP_REPORT,
    };
    use astrocyte_core::store::{storage_descriptor_at_store, MIGRATIONS};

    let ledger = tempfile::tempdir().unwrap();
    let path = ledger.path().join("ledger.db");
    let previous =
        cortexkit_store::open_sqlite(&storage_descriptor_at_store(path.to_str().unwrap())).unwrap();
    let end = MIGRATIONS.partition_point(|m| m.version <= 109);
    assert_eq!(
        previous
            .migrate("astrocyte", &MIGRATIONS[..end])
            .unwrap()
            .recorded,
        109
    );
    drop(previous);

    let mut replay = Replay::new();
    replay.state = crate::state::leased_test_state(&ledger);
    replay
        .state
        .install_catalog(Some(CatalogClient::connect(Arc::new(Rates)).unwrap()))
        .unwrap();
    crate::charge_basis_cache::read_credit_timeline(
        &replay.state,
        1,
        json!([{
            "provider_id":"anthropic", "auth_method":"oauth", "basis":"list_price",
            "established_at_ms":1, "source":{"ref":"fixture","quote":"Synthetic rule."}
        }]),
    )
    .unwrap();
    let mut row = sample("opencode2.json")["payer_row"].clone();
    row["provider"] = json!("anthropic");
    row["model"] = json!("claude-haiku-5-5");
    row["auth_selection"] = json!("oauth:anthropic:fixture");
    row["charge_basis"] = json!("subscription_included");
    row["admission_id"] = json!(ADMISSION);
    replay.declare_payer("opencode", text(&row, "session"));
    replay.payer(&row);
    replay
        .db
        .execute_batch(
            "ALTER TABLE payer_record ADD COLUMN paid_credits INTEGER;
        UPDATE payer_record SET paid_credits=1;",
        )
        .unwrap();
    let host = replay.host(&row, json!({"input":0,"output":0}), Some("error"));
    place_hold(&replay.state);
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    assert_eq!(replay.price(AT), 1);

    // Seven input tokens at 1,000 nanos and three output tokens at 2,000.
    // Only routing identifies the payer, so the entire amount is an estimate.
    let expected = json!({"calls":1,"estimated_calls":1,"unpriced_calls":0,
                          "nanos":13_000,"estimated_nanos":13_000});
    for restart in [false, true] {
        if restart {
            drop(replay.state);
            replay.state = crate::state::leased_test_state(&ledger);
            crate::hydrate_startup(&replay.state);
            let mut config = replay.state.desired_config();
            config.spend_limits = serde_json::from_value(json!({"overall":{"day_usd":1}})).unwrap();
            replay.state.publish_desired(config, 1);
            replay
                .db
                .execute(
                    "UPDATE payer_meta SET value='replayed' WHERE key='incarnation'",
                    [],
                )
                .unwrap();
            replay.payer = ThalamusPayerSource::from_data_home(replay.home.clone());
            replay.drain(&replay.payer, AT + 1);
            replay.drain(
                &OpenCodeThalamusSource::from_data_home(replay.home.clone()),
                AT + 1,
            );
        }
        let state = &replay.state;
        state.reconcile_budget_in_utc_for_test(AT + 2);
        assert_charge(&replay, Some(13_000), 2);
        assert_status(state, AT + 2, 13_000, 0);
        let status = dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || AT + 2).unwrap();
        assert_eq!(status["overall"]["day"]["paid_extras"], expected);
        let report = dispatch_with_clock(
            state,
            OP_REPORT,
            json!({
                "from_ms":0,"to_ms":86_400_000,"timezone":"UTC","grain":"range","grouping":["model"]
            }),
            || AT + 2,
        )
        .unwrap();
        assert_eq!(report["rows"].as_array().unwrap().len(), 1);
        assert_eq!(report["rows"][0]["paid_extras"], expected);
        assert_eq!(report["rows"][0]["total_nanos"], 13_000);
        let next = budget_verdict_for_module_with_clock(
            state,
            &json!({
                "request_id":"next", "kind":"model", "est_cost_nanos":999_987_001,
                "credential_id":"oauth:anthropic:fixture", "card":"never"
            }),
            "thalamus-harness",
            || AT + 3,
        )
        .unwrap();
        assert_eq!(next["decision"], "refuse");
        assert_eq!(next["limit"]["spent_nanos"], 13_000);
        assert!(replay
            .column("SELECT reason FROM set_aside_record")
            .is_empty());
    }
}

#[test]
fn thalamus_stopped_opencode2_sample_with_tier_keeps_both_mode_and_estimated_counts() {
    let replay = Replay::new();
    // Derive a Fast stopped row from the pinned OpenCode 2 sample by adding
    // the tier to its existing token estimates.
    let mut row = sample("opencode2.json")["payer_row"].clone();
    let mut usage: Value = serde_json::from_str(text(&row, "usage_json")).unwrap();
    usage["service_tier_applied"] = json!("fast");
    row["usage_json"] = json!(usage.to_string());
    replay.declare_payer(text(&row, "harness"), text(&row, "session"));
    replay.payer(&row);
    let host = replay.host(&row, json!({"input":0,"output":0}), None);
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    assert_usage(&replay, OPENCODE_COUNTS);
    assert_eq!(
        replay.column("SELECT mode FROM event_requested_mode"),
        ["fast"]
    );
    assert!(replay
        .column("SELECT reason FROM set_aside_record")
        .is_empty());
}

#[test]
fn thalamus_speed_completed_row_keeps_both_mode_and_cache_split() {
    let replay = Replay::new();
    let mut row = sample("opencode2.json")["payer_row"].clone();
    row["outcome"] = json!("completed");
    row["usage_json"] = json!(json!({"service_tier_applied":"ultrafast",
        "cache_write_5m_tokens":4,"cache_write_1h_tokens":6})
    .to_string());
    replay.declare_payer(text(&row, "harness"), text(&row, "session"));
    replay.payer(&row);
    let host = replay.host(&row, json!({"input":9,"cache":{"write":10}}), Some("stop"));
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    assert_usage(
        &replay,
        &[
            "cache_write/token_cache_1h=6",
            "cache_write/token_cache_5m=4",
            "input/token=9",
        ],
    );
    assert_eq!(
        replay.column("SELECT mode FROM event_requested_mode"),
        ["ultrafast"]
    );
    assert!(replay
        .column("SELECT reason FROM set_aside_record")
        .is_empty());
}

fn cache_steps_params(row: &Value) -> Value {
    json!({"harness": row["harness"], "session": row["session"]})
}

fn served_cache_steps(replay: &Replay, params: Value) -> Value {
    crate::ops::dispatch(&replay.state, crate::ops::OP_CACHE_STEPS, params).unwrap()
}

#[test]
fn cache_steps_estimated_from_thalamus_on_both_paths() {
    use astrocyte_core::cache_diagnostics::CacheStepsRequest;

    let replay = Replay::new();
    let row = sample("claude-code.json")["payer_row"].clone();
    replay.declare_payer(text(&row, "harness"), text(&row, "session"));
    replay.payer(&row);
    let host = replay.host(&row, json!({"input_tokens":13,"output_tokens":0}), None);
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    replay.drain(host.as_ref(), AT + PAYER_WAIT_MS);
    assert_usage(&replay, CLAUDE_COUNTS);

    let params = cache_steps_params(&row);
    let query = serde_json::from_value::<CacheStepsRequest>(params.clone())
        .unwrap()
        .validate()
        .unwrap();
    assert!(replay.state.recent_steps_answer(&query).is_none());
    let from_store = served_cache_steps(&replay, params.clone());
    let steps = from_store["steps"].as_array().unwrap();
    assert_eq!(steps.len(), 1);
    let step = &steps[0];
    assert_eq!(step["step_ref"], row["step_ref"]);
    assert_eq!(step["input"], 13);
    assert_eq!(step["output"], 13);
    assert_eq!(step["reasoning"], 4);
    assert_eq!(step["estimated"], json!(["output", "reasoning"]));

    replay.state.set_recent_steps_now_for_test(AT);
    replay.state.rebuild_recent_steps();
    assert!(replay.state.recent_steps_answer(&query).is_some());
    assert_eq!(served_cache_steps(&replay, params), from_store);
}

#[test]
fn cache_steps_estimated_vectors_match_dispatch() {
    let directory =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/usage-cache-steps-estimated-v1");
    let print = std::env::var_os("ASTROCYTE_PRINT_CACHE_ESTIMATE_VECTORS").is_some();
    let mut sums = String::new();
    for (file, stopped) in [
        ("reply-estimated.json", true),
        ("reply-reported.json", false),
    ] {
        let replay = Replay::new();
        let mut row = sample("opencode2.json")["payer_row"].clone();
        let (counts, finish) = if stopped {
            (json!({"input":0,"output":0}), None)
        } else {
            row["usage_json"] = Value::Null;
            row["outcome"] = json!("success");
            row["charge_basis"] = json!("metered_api");
            (json!({"input":3,"output":2}), Some("stop"))
        };
        replay.declare_payer(text(&row, "harness"), text(&row, "session"));
        replay.payer(&row);
        let host = replay.host(&row, counts, finish);
        replay.drain(&replay.payer, AT);
        replay.drain(host.as_ref(), AT);

        let result = served_cache_steps(&replay, cache_steps_params(&row));
        assert_eq!(result["steps"].as_array().unwrap().len(), 1);
        assert_eq!(result["steps"][0]["step_ref"], row["step_ref"]);
        let bytes = serde_json::to_string(&json!({"result": result})).unwrap();
        use std::fmt::Write as _;
        writeln!(sums, "{:x}  {file}", Sha256::digest(&bytes)).unwrap();
        if print {
            println!("{file}: {bytes}");
        } else {
            assert_eq!(
                fs::read(directory.join(file)).unwrap(),
                bytes.as_bytes(),
                "{file}"
            );
        }
    }
    if print {
        print!("{sums}");
    } else {
        assert_eq!(
            fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}

#[test]
fn thalamus_stopped_payer_call_keeps_estimates_and_links_to_execution() {
    let replay = Replay::new();
    replay.state.acknowledge_module_hello();
    let mut row = sample("opencode2.json")["payer_row"].clone();
    row["charge_basis"] = json!("metered_api");
    replay.declare_payer(text(&row, "harness"), text(&row, "session"));
    replay
        .db
        .execute_batch(
            "ALTER TABLE payer_record ADD COLUMN turn_id TEXT;
             ALTER TABLE payer_record ADD COLUMN run_id TEXT;",
        )
        .unwrap();
    replay.payer(&row);
    let turn = "turn_stopped";
    let run = "run_stopped";
    assert_eq!(
        replay
            .db
            .execute(
                "UPDATE payer_record SET turn_id=?2,run_id=?3 WHERE attempt_id=?1",
                (text(&row, "attempt_id"), turn, run),
            )
            .unwrap(),
        1
    );

    let host = replay.host(&row, json!({"input":0,"output":0}), None);
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    assert_eq!(replay.price(AT), 1);
    assert_usage(&replay, OPENCODE_COUNTS);
    assert_charge(&replay, Some(13_000), OPENCODE_COUNTS.len());
    assert_eq!(
        replay.column(
            "SELECT e.producer_ref || ':' || l.turn_id || ':' || l.run_id
             FROM thalamus_payer_call_run l JOIN usage_event e USING(event_key)"
        ),
        [format!("{}:{turn}:{run}", text(&row, "step_ref"))]
    );
    assert_eq!(
        replay.column(
            "SELECT k.name FROM execution e JOIN execution_local_id k ON k.local_id=e.execution_id
                       WHERE k.kind='thalamus'"
        ),
        [turn]
    );
}

#[test]
fn thalamus_stopped_pi_sample_uses_payer_counts() {
    assert_sample("pi.json", json!({"input":11,"output":0}), PI_COUNTS, 17_000);
}

#[test]
fn thalamus_stopped_claude_reconciliation_sample_matches_request_and_message() {
    let captured = sample("claude-reconciliation.json");
    for (case, expected, nanos) in [
        (
            "report_first",
            &[
                "cache_write/token_cache_1h=7",
                "cache_write/token_cache_5m=0",
                "input/token=13",
                "output/token=2*",
            ][..],
            59_000,
        ),
        (
            "entry_first",
            &[
                "cache_write/token_cache_1h=7",
                "cache_write/token_cache_5m=0",
                "input/token=13",
                "output/token=2*",
            ][..],
            59_000,
        ),
        (
            "unmatched",
            &[
                "cache_write/token_cache_1h=7",
                "cache_write/token_cache_5m=0",
                "input/token=13",
            ][..],
            55_000,
        ),
    ] {
        for metered in [false, true] {
            let mut row = captured[case]["payer_row"].clone();
            // The queue fixture does not include the payer row's recorded_at_ms.
            row["recorded_at_ms"] = json!(AT);
            if metered {
                row["charge_basis"] = json!("metered_api");
                // The queue fixture's literal "unknown" model does not name a
                // provider in a Claude Code transcript. Use a catalog model.
                row["model"] = json!("claude-haiku-5-5");
            }
            let replay = Replay::new();
            replay.declare_payer("claude-code", text(&row, "session"));
            let host = row["step_ref"]
                .as_str()
                .map(|_| replay.host(&row, json!({"input_tokens":3,"output_tokens":0}), None));
            if case == "entry_first" {
                replay.drain(&replay.payer, AT);
                replay.drain(host.as_deref().unwrap(), AT);
                assert!(replay
                    .column("SELECT producer_ref FROM usage_event")
                    .is_empty());
            }
            replay.payer(&row);
            replay.drain(&replay.payer, AT + 1);
            if let Some(host) = host {
                replay.drain(host.as_ref(), AT + 1);
            }
            let reference = row["step_ref"]
                .as_str()
                .unwrap_or_else(|| text(&row, "attempt_id"));
            assert_eq!(
                replay.column("SELECT producer_ref FROM usage_event"),
                [reference],
                "{case}"
            );
            assert_usage(&replay, expected);
            replay.price(AT + 1 + PAYER_WAIT_MS);
            assert_charge(&replay, metered.then_some(nanos), expected.len());
        }
    }
}

#[test]
fn thalamus_stopped_before_reply_sample_has_no_bill() {
    let replay = Replay::new();
    let sample = sample("before-reply.json");
    let event = &sample["step_finished"];
    assert!(sample.get("payer_row").is_none());
    let host = replay.host(
        &json!({"harness":"opencode", "session":event["session"], "step_ref":event["step_id"],
        "provider":event["provider"], "model":event["model"]}),
        json!({}),
        Some("error"),
    );
    replay.declare_payer("opencode", text(event, "session"));
    let at = AT + PAYER_WAIT_MS;
    replay.drain(&replay.payer, at);
    replay.drain(host.as_ref(), at);
    assert_eq!(replay.price(at), 0);
    assert_usage(&replay, &[]);
    assert_charge(&replay, None, 0);
}

#[test]
fn thalamus_stopped_samples_keep_step_finished_marks_on_the_feed() {
    let subject = AccountNames::derive("box_feed")
        .unwrap()
        .live_subject("thalamus-harness", "step.finished", 1)
        .unwrap();
    for (name, expected) in [
        ("claude-code.json", Some(json!(["output", "reasoning"]))),
        ("opencode2.json", Some(json!(["input", "output"]))),
        ("pi.json", Some(json!(["output"]))),
        ("before-reply.json", None),
    ] {
        let mut body = sample(name)["step_finished"].clone();
        // Feed retention uses wall time. Keep the captured elapsed duration.
        let now = crate::state::now_ms();
        let duration =
            body["finished_at_ms"].as_i64().unwrap() - body["started_at_ms"].as_i64().unwrap();
        body["started_at_ms"] = json!(now - duration);
        body["finished_at_ms"] = json!(now);
        let state = test_state();
        crate::runner_steps::admit(&state, &subject, &serde_json::to_vec(&body).unwrap());
        let feed = crate::ops::dispatch(&state, crate::ops::OP_STEPS_READ, json!({})).unwrap();
        let [row] = feed["rows"].as_array().unwrap().as_slice() else {
            panic!("{name}: {feed}")
        };
        assert_eq!(row["source"], "runner", "{name}");
        assert_eq!(row["step_ref"], body["harness_step_ref"], "{name}");
        assert_eq!(row.get("estimated"), expected.as_ref(), "{name}");
        for (field, counter) in [
            ("input", "input_tokens"),
            ("output", "output_tokens"),
            ("reasoning", "reasoning_tokens"),
            ("cache_read", "cached_input_tokens"),
            ("cache_write", "cache_write_tokens"),
            ("cache_write_5m", "cache_write_5m_tokens"),
            ("cache_write_1h", "cache_write_1h_tokens"),
        ] {
            assert_eq!(row.get(field), body.get(counter), "{name}: {field}");
        }
    }
}

#[test]
fn thalamus_stopped_join_is_order_independent_until_recorded() {
    let mut snapshots = Vec::new();
    for payer_first in [true, false] {
        let replay = Replay::new();
        let mut row = sample("opencode2.json")["payer_row"].clone();
        row["charge_basis"] = json!("metered_api");
        replay.declare_payer("opencode", text(&row, "session"));
        let host = replay.host(&row, json!({"input":0,"output":0}), Some("error"));
        if payer_first {
            replay.payer(&row);
            replay.drain(&replay.payer, AT);
        } else {
            replay.drain(&replay.payer, AT);
            replay.drain(host.as_ref(), AT);
            assert!(replay
                .column("SELECT producer_ref FROM usage_event")
                .is_empty());
            replay.payer(&row);
        }
        replay.drain(&replay.payer, AT + 1);
        replay.drain(host.as_ref(), AT + 1);
        assert_eq!(replay.price(AT + 1), 1);
        assert_usage(&replay, OPENCODE_COUNTS);
        assert_charge(&replay, Some(13_000), 2);
        assert_eq!(
            replay.column("SELECT producer_ref FROM usage_event"),
            [text(&row, "step_ref")]
        );
        snapshots.push(immutable_snapshot(&replay));
        replay.drain(host.as_ref(), AT + 2);
        assert_eq!(replay.price(AT + 2), 0);
        assert_eq!(immutable_snapshot(&replay), *snapshots.last().unwrap());
    }
    assert_eq!(snapshots[0], snapshots[1]);
}

#[test]
fn thalamus_stopped_payer_after_timeout_is_mirrored_and_counted_not_repriced() {
    let replay = Replay::new();
    let mut row = sample("opencode2.json")["payer_row"].clone();
    row["charge_basis"] = json!("metered_api");
    replay.declare_payer("opencode", text(&row, "session"));
    let host = replay.host(&row, json!({"input":1}), Some("error"));
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    assert!(replay
        .column("SELECT producer_ref FROM usage_event")
        .is_empty());
    let at = AT + PAYER_WAIT_MS;
    replay.drain(&replay.payer, at);
    replay.drain(host.as_ref(), at);
    assert_usage(&replay, &["input/token=1"]);
    replay.price(at);
    assert_charge(&replay, None, 1);
    let initial = immutable_snapshot(&replay);

    replay.payer(&row);
    replay.drain(&replay.payer, at + 1);
    replay.drain(host.as_ref(), at + 1);
    assert_eq!(replay.price(at + 1), 0);
    assert_eq!(immutable_snapshot(&replay), initial);
    assert_usage(&replay, &["input/token=1"]);
    assert_eq!(
        replay.column("SELECT usage_json FROM thalamus_payer_record"),
        [text(&row, "usage_json")]
    );
    assert_eq!(
        replay.column("SELECT identity FROM thalamus_payer_coverage WHERE kind='late'"),
        [text(&row, "attempt_id")]
    );
}

#[test]
fn thalamus_stopped_bad_estimates_are_set_aside_without_blocking_a_valid_row() {
    let replay = Replay::new();
    let row = sample("opencode2.json")["payer_row"].clone();
    replay.declare_payer("opencode", text(&row, "session"));
    for (attempt, name) in [
        ("unknown-counter", "future_tokens"),
        ("absent-counter", "reasoning_tokens"),
    ] {
        let mut bad = row.clone();
        bad["attempt_id"] = json!(attempt);
        bad["auth_selection"] = json!("must-not-conflict-with-valid-payer");
        bad["usage_json"] =
            json!(json!({"usage":{"input_tokens":1},"estimated":[name]}).to_string());
        replay.payer(&bad);
    }
    replay.payer(&row);
    let host = replay.host(&row, json!({"input":0}), Some("error"));
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    assert_usage(&replay, OPENCODE_COUNTS);
    assert_eq!(
        replay.column("SELECT reason FROM set_aside_record ORDER BY reason"),
        [
            "estimated reasoning_tokens has no counter",
            "unknown estimated counter future_tokens"
        ]
    );
    assert_eq!(
        replay.column("SELECT through_seq || '' FROM thalamus_payer_cursor"),
        ["3"]
    );
}

#[test]
fn thalamus_stopped_pi_restart_replay_accepts_matching_evidence_not_a_conflicting_copy() {
    let replay = Replay::new();
    let row = sample("pi.json")["payer_row"].clone();
    replay.declare_payer("pi", text(&row, "session"));
    replay.payer(&row);
    let host = replay.host(&row, json!({"input":11,"output":0}), Some("aborted"));
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    assert_usage(&replay, PI_COUNTS);
    let at = AT + 1;
    replay.drain(&PiThalamusSource::from_data_home(replay.home.clone()), at);
    assert!(replay
        .column("SELECT reason FROM set_aside_record")
        .is_empty());

    let mut other = row.clone();
    other["session"] = json!("00000000-0000-4000-8000-000000000004");
    let copy = replay.host(&other, json!({"input":19,"output":0}), Some("aborted"));
    let problem = copy
        .drain_for_health(&replay.state, at + 1, &STOP)
        .unwrap()
        .unwrap();
    assert!(
        problem.contains("Pi token measurements disagree with a recorded call"),
        "{problem}"
    );
    assert_eq!(
        replay.column("SELECT reason FROM set_aside_record"),
        ["Pi token measurements disagree with recorded call pi:response:msg_probe"]
    );
    assert_eq!(
        replay.column("SELECT producer_ref FROM usage_event"),
        [text(&row, "step_ref")]
    );
    assert_usage(&replay, PI_COUNTS);
}

#[test]
fn thalamus_payer_credit_ignores_a_late_conflict_and_a_pi_transcript_copy() {
    let replay = Replay::new();
    let mut row = sample("pi.json")["payer_row"].clone();
    row["provider"] = json!("anthropic");
    row["auth_selection"] = json!("oauth:anthropic:personal");
    row["charge_basis"] = json!("subscription_included");
    replay.declare_payer("pi", text(&row, "session"));
    replay.payer(&row);
    replay
        .db
        .execute_batch(
            "ALTER TABLE payer_record ADD COLUMN paid_credits INTEGER;
         ALTER TABLE payer_record ADD COLUMN provider_paid_credits INTEGER;
         UPDATE payer_record SET paid_credits=1;",
        )
        .unwrap();
    let host = replay.host(&row, json!({"input":11,"output":0}), Some("aborted"));
    replay.drain(&replay.payer, AT);
    replay.drain(host.as_ref(), AT);
    assert_usage(&replay, PI_COUNTS);
    crate::charge_basis_cache::read_credit_timeline(&replay.state, 1, json!([])).unwrap();
    assert_eq!(replay.price(AT), 1);
    assert_eq!(
        replay.column(
            "SELECT unpriced_reason FROM priced_charge WHERE charge_nanos IS NULL
             AND json_extract(catalog_entry,'$.reason')='missing_credit_billing'",
        ),
        ["no_rate", "no_rate"]
    );
    let snapshot = immutable_snapshot(&replay);

    let mut late = row.clone();
    late["attempt_id"] = json!("late-answer");
    replay.payer(&late);
    replay
        .db
        .execute(
            "UPDATE payer_record SET provider_paid_credits=0 WHERE attempt_id='late-answer'",
            [],
        )
        .unwrap();
    replay.drain(&replay.payer, AT + 1);
    // The restarted reader needs the payer's estimates again: the transcript
    // has zero output tokens, but the recorded stopped call has three.
    let restarted = PiThalamusSource::from_data_home(replay.home.clone());
    replay.drain(&restarted, AT + 1);
    let mut other = row.clone();
    other["session"] = json!("00000000-0000-4000-8000-000000000004");
    replay.declare_payer("pi", text(&other, "session"));
    let copy = replay.host(&other, json!({"input":11,"output":3}), Some("aborted"));
    replay.drain(&replay.payer, AT + 2);
    replay.drain(copy.as_ref(), AT + 2);
    assert_eq!(replay.price(AT + 2), 0);
    assert_eq!(immutable_snapshot(&replay), snapshot);
    assert_eq!(
        replay.column("SELECT identity FROM thalamus_payer_coverage WHERE kind='late'"),
        ["late-answer"]
    );
    assert_eq!(
        replay.column("SELECT locator FROM set_aside_record ORDER BY locator"),
        ["payer.db:attempt:late-answer", "payer.db:attempt:pi-cut"]
    );

    row["attempt_id"] = json!("late-counter");
    let mut usage: Value = serde_json::from_str(text(&row, "usage_json")).unwrap();
    usage["usage"]["output_tokens"] = json!(8);
    row["usage_json"] = json!(usage.to_string());
    replay.payer(&row);
    replay.drain(&replay.payer, AT + 3);
    let counter_conflict = replay.host(&row, json!({"input":11,"output":0}), Some("aborted"));
    let issue = counter_conflict
        .drain_for_health(&replay.state, AT + 3, &STOP)
        .unwrap()
        .unwrap();
    assert!(
        issue.contains("Pi token measurements disagree with a recorded call"),
        "{issue}"
    );
    assert_eq!(immutable_snapshot(&replay), snapshot);
    assert_eq!(replay.column(
        "SELECT e.charge_basis || ':' || c.paid_credits FROM usage_event e JOIN plan_credit c USING(event_key)
         WHERE c.provider_paid_credits IS NULL"), ["metered_api:1"]);
    assert!(replay
        .column("SELECT incoming_payload FROM rejected_delivery")
        .is_empty());
}

#[test]
fn thalamus_stopped_unreleased_hold_waits_for_price_or_idle() {
    for settle in [true, false] {
        let replay = Replay::new();
        let mut row = sample("opencode2.json")["payer_row"].clone();
        row["charge_basis"] = json!("metered_api");
        row["admission_id"] = json!(ADMISSION);
        replay.declare_payer("opencode", text(&row, "session"));
        replay.payer(&row);
        let host = replay.host(&row, json!({"input":0,"output":0}), Some("error"));
        place_hold(&replay.state);
        replay.drain(&replay.payer, AT);
        replay.drain(host.as_ref(), AT);
        assert_usage(&replay, OPENCODE_COUNTS);
        assert_eq!(
            replay.column("SELECT request_id FROM budget_event_link"),
            [ADMISSION]
        );
        assert_status(&replay.state, AT, 0, HOLD_NANOS);
        if settle {
            assert_eq!(replay.price(AT), 1);
            replay.state.reconcile_budget_in_utc_for_test(AT);
            assert_charge(&replay, Some(13_000), 2);
            assert_status(&replay.state, AT, 13_000, 0);
        } else {
            let idle = AT + 30 * 60 * 1_000;
            assert_status(&replay.state, idle - 1, 0, HOLD_NANOS);
            assert_status(&replay.state, idle, 0, 0);
        }
    }
}
