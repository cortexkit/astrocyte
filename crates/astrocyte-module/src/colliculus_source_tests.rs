use super::*;
use crate::refresher::harness_drain::HarnessSource;
use crate::state::test_state;
use crate::test_support::Background;
use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use std::sync::{Arc, Mutex};
use subc_protocol::FrameType;
use subc_protocol::{Flags, Frame, Priority};

#[path = "colliculus_source/feed_identity_tests.rs"]
mod feed_identity;
#[path = "colliculus_source/spend_limit_tests.rs"]
mod spend_limit;

type Reply = Arc<dyn Fn(&Value) -> (FrameType, Value) + Send + Sync>;
type ByteReply = Arc<dyn Fn(&Value) -> (FrameType, Vec<u8>) + Send + Sync>;

struct Peer {
    path: PathBuf,
    requests: Arc<Mutex<Vec<Value>>>,
    thread: Option<Background<()>>,
}

impl Peer {
    fn start(reply: Reply) -> Self {
        Self::start_bytes(Arc::new(move |value| {
            let (kind, mut value) = reply(value);
            // Error frames require a message even when a fixture cares only
            // about the structural code.
            if kind == FrameType::Error && value.get("message").is_none() {
                value["message"] = json!("fixture refusal");
            }
            (kind, serde_json::to_vec(&value).unwrap())
        }))
    }

    fn start_bytes(reply: ByteReply) -> Self {
        let (listener, path, mut connection) =
            crate::test_support::fake_daemon("media-feed", 41, 42);
        connection.daemon_ver = "0.39.0".into();
        subc_transport::connection_file::write_atomic(&path, &connection).unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let capture = requests.clone();
        let (release, mut released) = tokio::sync::oneshot::channel();
        let thread = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                loop {
                    tokio::select! {
                        _ = &mut released => break,
                        accepted = listener.accept() => {
                            let (mut stream, _) = accepted.unwrap();
                            let (reply, capture, connection) = (reply.clone(), capture.clone(), connection.clone());
                            tokio::spawn(async move {
                                use subc_transport::{read_frame, write_frame};
                                use tokio::io::AsyncWriteExt;
                                if subc_transport::auth::authenticate_server(&mut stream, &connection.key, &connection.daemon_id, &connection.daemon_ver, BUDGET).await.is_err() { return; }
                                while let Ok(Some(request)) = read_frame(&mut stream).await {
                                    if request.header.ty != FrameType::Request { continue; }
                                    let value: Value = serde_json::from_slice(&request.body).unwrap();
                                    if value["op"] == "server.describe" {
                                        let response = Frame::build(FrameType::Error, request.header.flags, 0, 0, request.header.corr,
                                            serde_json::to_vec(&json!({"code":"unknown_op","message":"fixture has no description"})).unwrap()).unwrap();
                                        if write_frame(&mut stream, &response).await.is_err() { return; }
                                        continue;
                                    }
                                    capture.lock().unwrap().push(value.clone());
                                    let (kind, body) = reply(&value);
                                    let response = Frame::build(kind, Flags::new(false, Priority::Passive, false), request.header.channel, request.header.epoch, request.header.corr, body).unwrap();
                                    if write_frame(&mut stream, &response).await.is_err() || stream.flush().await.is_err() { return; }
                                }
                            });
                        }
                    }
                }
            });
        });
        Self {
            path,
            requests,
            thread: Some(Background::new("media fake daemon", thread, move || {
                let _ = release.send(());
            })),
        }
    }
    fn source(&self) -> ColliculusSource {
        let mut source = ColliculusSource::new();
        source.fixture_connection = Some(self.path.clone());
        source
    }
    fn calls(&self, method: &str) -> Vec<Value> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|value| value["method"] == method)
            .cloned()
            .collect()
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        drop(self.thread.take());
        let _ = std::fs::remove_file(&self.path);
    }
}

fn opened() -> (FrameType, Value) {
    (
        FrameType::Response,
        json!({"op":"route.open","route_channel":7,"route_epoch":1}),
    )
}
fn result(value: Value) -> (FrameType, Value) {
    (FrameType::Response, json!({"result":value}))
}

#[test]
fn event_wakes_media_reads_once_per_burst_and_retries_failed_read() {
    let fails = Arc::new(AtomicBool::new(true));
    let failure = fails.clone();
    let peer = Peer::start(Arc::new(move |request| {
        if request["op"] == "route.open" {
            return opened();
        }
        assert_eq!(request["method"], "usage.read");
        if failure.load(Ordering::Relaxed) {
            (FrameType::Error, json!({"code":"warming"}))
        } else {
            result(page(vec![]))
        }
    }));
    let state = test_state();
    let source = peer.source();
    let media = crate::event_wakes::Source::Media;
    state.event_wakes().attached(&[media], true);
    let mut first = state.event_wakes().wake(media);
    let mut second = state.event_wakes().wake(media);
    super::super::drain_media_if_due(&state, &source, &AtomicBool::new(false), false);
    assert_eq!(peer.calls("usage.read").len(), 1);
    assert_eq!(first.try_recv(), Ok(false));
    assert_eq!(second.try_recv(), Ok(false));
    fails.store(false, Ordering::Relaxed);
    let mut retry = state.event_wakes().wake(media);
    super::super::drain_media_if_due(&state, &source, &AtomicBool::new(false), false);
    assert_eq!(retry.try_recv(), Ok(true));
    super::super::drain_media_if_due(&state, &source, &AtomicBool::new(false), true);
    assert_eq!(
        peer.calls("usage.read").len(),
        2,
        "attached idle full tick must not re-read"
    );
    let cursor: String = state
        .with_conn(|conn| {
            conn.query_row("SELECT through_seq FROM media_feed_cursor", [], |row| {
                row.get(0)
            })
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(
        cursor, "0",
        "empty authoritative read committed its cursor before bus acknowledgement"
    );
}
fn page(entries: Vec<Value>) -> Value {
    if let Some(last) = entries.last() {
        json!({"last_seq":last["seq"],"entries":entries})
    } else {
        json!({"entries":[]})
    }
}
fn vendor_entry(seq: u64) -> Value {
    json!({"seq":seq,"record":{"record_id":format!("r-{seq}"),"principal":"person-a","job_id":"job-1","provider":"example","model":"speech","charge_basis":"vendor","auth_method":"api_key","started_at_ms":1,"finished_at_ms":2,"status":"done","selectors":{},"measurements":[{"role":"input_audio","unit":"second","quantity":"90","measure":"billed","source":"vendor_reply"}]}})
}
fn local_entry(seq: u64) -> Value {
    let mut local = vendor_entry(seq);
    local["record"]["charge_basis"] = json!("local");
    local["record"]
        .as_object_mut()
        .unwrap()
        .remove("auth_method");
    local["record"]["measurements"] = json!([]);
    local
}
fn tick(state: &SharedState, source: &ColliculusSource) {
    let _hold = crate::refresher::hold_pricing_pass_for_test(state);
    crate::refresher::run_iteration_with_harness(state, &[], source, &AtomicBool::new(false));
}
fn count(state: &SharedState, table: &str) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .map_err(|error| error.to_string())
        })
        .unwrap()
}
fn cursor(state: &SharedState) -> Option<String> {
    state
        .with_conn(|conn| {
            conn.query_row("SELECT through_seq FROM media_feed_cursor", [], |row| {
                row.get(0)
            })
            .optional()
            .map_err(|error| error.to_string())
        })
        .unwrap()
}
fn coverage(state: &SharedState) -> astrocyte_core::report::LedgerCoverage {
    state
        .with_conn(|conn| {
            astrocyte_core::report::ledger_coverage(
                conn,
                &astrocyte_core::report::LedgerCoverageRequest {},
                100,
            )
            .map_err(|error| format!("{error:?}"))
        })
        .unwrap()
}
fn fixed_page(entries: Vec<Value>) -> Reply {
    Arc::new(move |value| {
        if value["op"] == "route.open" {
            return opened();
        }
        if value["method"] == "usage.ack" {
            return result(json!({"acked_through_seq":value["params"]["through_seq"]}));
        }
        // A full tick also asks the attribution publishers for facts through
        // the same attested connection; this peer plays only Colliculus, so it
        // refuses those reads as a module without the operation would.
        if value["method"] == "attribution.read" || value["method"] == "placement.read" {
            return (
                FrameType::Error,
                json!({"code":"unknown_operation","message":"not served here"}),
            );
        }
        assert_eq!(value["method"], "usage.read");
        assert_eq!(value["params"]["limit"], 1_000);
        let after = value["params"]["after_seq"].as_u64().unwrap();
        result(page(
            entries
                .iter()
                .filter(|entry| entry["seq"].as_u64().unwrap() > after)
                .cloned()
                .collect(),
        ))
    })
}

fn voice_call_v1_reply() -> Vec<u8> {
    use sha2::{Digest, Sha256};

    let directory =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/colliculus-voice-call-v1");
    let manifest = std::fs::read(directory.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "b60aeceee0bdfd6d15815c0efa6580b101bcbe57482c738494857f128d71a9ab"
    );
    let mut listed = Vec::new();
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (expected, file) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(directory.join(file)).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&bytes)),
            expected,
            "{file} differs from the upstream sample"
        );
        listed.push(file);
    }
    assert_eq!(
        listed,
        [
            "README.md",
            "usage_read.request.json",
            "usage_read.response.json"
        ]
    );
    std::fs::read(directory.join("usage_read.response.json")).unwrap()
}

struct VoiceCallCatalog;

impl CatalogConnection for VoiceCallCatalog {
    fn catalog_status(
        &self,
        _: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
        Ok(serde_json::from_value(json!({
            "source":"voice-call-fixture", "catalog_version":1,
            "model_count":5, "era_count":5, "recent_polls":[]
        }))
        .unwrap())
    }

    fn catalog_get(
        &self,
        request: fusiform_protocol::CatalogGetRequest,
    ) -> Result<fusiform_protocol::CatalogGetResponse, CatalogCallError> {
        if request.at_ms == Some(0) {
            return Err(CatalogCallError {
                code: "no_coverage".into(),
                message: "fusiform's history begins at 1".into(),
            });
        }
        // Distinct role rates and a separate per-second model rate expose any
        // accidental reuse of one model's rates for both records in a call.
        let rate = |units: i64| {
            json!({"state":"priced", "units":units, "exponent":9,
                "currency":"USD", "unit_provenance":{"kind":"stated"}})
        };
        let mut per_second = rate(8_000_000);
        per_second["per"] = json!(1);
        per_second["increment"] = json!({"kind":"none"});
        per_second["minimum_quantity"] = json!({"kind":"none"});
        let realtime = json!({
            "rate.input":rate(1_000_000),
            "rate.input_audio":rate(2_000_000),
            "rate.cache_read":rate(3_000_000),
            "rate.cached_input_audio":rate(4_000_000),
            "rate.output":rate(5_000_000),
            "rate.output_audio":rate(6_000_000)
        });
        Ok(serde_json::from_value(json!({
            "source":"voice-call-fixture", "resolved_at_ms":request.at_ms,
            "catalog_version":1,
            "models":{
                "openai/gpt-realtime-2.1":realtime,
                "openai/gpt-live-transcribe":{"rate.input_audio.per_second":per_second},
                "openai/openai/gpt-realtime-2.1":realtime,
                "openai/openai/gpt-live-transcribe":{"rate.input_audio.per_second":per_second},
                "example/live-example":{"rate.input":rate(1_000_000)}
            },
            "withheld":[], "uncertain":[], "overridden":[]
        }))
        .unwrap())
    }
}

#[test]
fn media_route_absence_classifier_uses_only_daemon_codes() {
    for code in [error_codes::UNKNOWN_MODULE, error_codes::MODULE_REMOVED] {
        assert_eq!(refusal(code, &Value::Null), FeedError::Absent);
    }
}
#[test]
fn media_route_transient_classifier_preserves_structured_codes() {
    for code in [
        error_codes::MODULE_WARMING,
        error_codes::MODULE_RELOADING,
        error_codes::UNKNOWN_CHANNEL,
        error_codes::STALE_ROUTE_EPOCH,
    ] {
        assert_eq!(
            refusal(code, &Value::Null),
            FeedError::Transient(code.into())
        );
    }
}
#[test]
fn media_route_other_refusals_are_failures_not_absence() {
    for code in [
        "feed_not_admitted",
        error_codes::TARGET_UNAVAILABLE,
        "arbitrary_error",
    ] {
        assert!(
            matches!(refusal(code, &Value::Null), FeedError::Failed(reason) if reason.contains(code))
        );
    }
}

#[test]
fn media_drain_yields_with_advancing_backlog_and_resumes_from_committed_cursor() {
    let state = test_state();
    let peer = Peer::start(Arc::new(move |value| {
        if value["op"] == "route.open" {
            return opened();
        }
        if value["method"] == "usage.ack" {
            return result(json!({"acked_through_seq":value["params"]["through_seq"]}));
        }
        assert_eq!(value["method"], "usage.read");
        let after = value["params"]["after_seq"].as_u64().unwrap();
        result(page(if after < 20 {
            vec![vendor_entry(after + 1)]
        } else {
            vec![]
        }))
    }));
    let source = peer.source();
    tick(&state, &source);
    assert_eq!(peer.calls("usage.read").len(), 8);
    assert_eq!(peer.calls("usage.ack").len(), 8);
    assert_eq!(cursor(&state).as_deref(), Some("8"));
    assert_eq!(count(&state, "usage_event"), 8);
    tick(&state, &source);
    assert_eq!(peer.calls("usage.read")[8]["params"]["after_seq"], 8);
    assert_eq!(cursor(&state).as_deref(), Some("16"));
    assert_eq!(count(&state, "usage_event"), 16);
}

#[test]
fn attached_media_consumer_continues_after_page_limit_without_new_notice() {
    use crate::event_wakes::Source;
    use crate::refresher::source_drain::drain_media_if_due;

    let state = test_state();
    let peer = Peer::start(Arc::new(move |value| {
        if value["op"] == "route.open" {
            return opened();
        }
        if value["method"] == "usage.ack" {
            return result(json!({"acked_through_seq":value["params"]["through_seq"]}));
        }
        let after = value["params"]["after_seq"].as_u64().unwrap();
        result(page(if after < 9 {
            vec![vendor_entry(after + 1)]
        } else {
            vec![]
        }))
    }));
    let source = peer.source();
    let stop = AtomicBool::new(false);
    state.event_wakes().attached(&[Source::Media], true);
    let mut wake = state.event_wakes().wake(Source::Media);
    drain_media_if_due(&state, &source, &stop, false);
    assert!(wake.try_recv().unwrap());
    assert_eq!(cursor(&state).as_deref(), Some("8"));

    drain_media_if_due(&state, &source, &stop, false);
    assert_eq!(cursor(&state).as_deref(), Some("9"));
    assert_eq!(peer.calls("usage.read")[8]["params"]["after_seq"], 8);
    assert_eq!(count(&state, "usage_event"), 9);
    let reads = peer.calls("usage.read").len();
    drain_media_if_due(&state, &source, &stop, false);
    assert_eq!(peer.calls("usage.read").len(), reads);
}

#[test]
fn media_fresh_source_reads_before_acknowledging_any_saved_cursor() {
    let state = test_state();
    let peer = Peer::start(fixed_page(vec![vendor_entry(1)]));
    tick(&state, &peer.source());
    assert_eq!(cursor(&state).as_deref(), Some("1"));

    let read_seen = AtomicBool::new(false);
    let restarted = Peer::start(Arc::new(move |value| {
        if value["op"] == "route.open" {
            return opened();
        }
        match value["method"].as_str().unwrap() {
            "usage.read" => {
                read_seen.store(true, Ordering::Relaxed);
                let after = value["params"]["after_seq"].as_u64().unwrap();
                result(page(if after == 1 {
                    vec![vendor_entry(2)]
                } else {
                    vec![]
                }))
            }
            "usage.ack" => {
                let seq = value["params"]["through_seq"].as_u64().unwrap();
                assert!(read_seen.load(Ordering::Relaxed) && seq == 2);
                result(json!({"acked_through_seq":seq}))
            }
            other => panic!("unexpected method {other}"),
        }
    }));
    tick(&state, &restarted.source());
    assert_eq!(restarted.calls("usage.read")[0]["params"]["after_seq"], 1);
    assert_eq!(restarted.calls("usage.ack").len(), 1);
    assert_eq!(cursor(&state).as_deref(), Some("2"));
    assert_eq!(count(&state, "usage_event"), 2);
}

#[test]
fn media_feed_pages_commit_before_ack_and_retry_failed_ack() {
    let state = Arc::new(test_state());
    let observer = state.clone();
    let fail = AtomicBool::new(true);
    let served = Mutex::new(0_u32);
    let peer = Peer::start(Arc::new(move |value| {
        if value["op"] == "route.open" {
            assert_eq!(
                value["target"],
                json!({"kind":"management_surface","module_id":"colliculus"})
            );
            return opened();
        }
        match value["method"].as_str().unwrap() {
            "usage.read" => {
                let mut served = served.lock().unwrap();
                let response = match *served {
                    0 => {
                        assert_eq!(value["params"]["after_seq"], 0);
                        page(vec![vendor_entry(1)])
                    }
                    1 => {
                        assert_eq!(value["params"]["after_seq"], 1);
                        page(vec![vendor_entry(1), vendor_entry(2)])
                    }
                    _ => {
                        assert_eq!(value["params"]["after_seq"], 2);
                        page(vec![])
                    }
                };
                *served += 1;
                result(response)
            }
            "usage.ack" => {
                let through = value["params"]["through_seq"].as_u64().unwrap();
                assert_eq!(
                    cursor(&observer).as_deref(),
                    Some(through.to_string().as_str())
                );
                assert_eq!(
                    count(&observer, "usage_event"),
                    i64::try_from(through).unwrap()
                );
                if fail.swap(false, Ordering::Relaxed) {
                    return (FrameType::Error, json!({"code":"temporary_vendor_error"}));
                }
                result(json!({"acked_through_seq":through}))
            }
            other => panic!("unexpected method {other}"),
        }
    }));
    let source = peer.source();
    tick(&state, &source);
    assert_eq!(cursor(&state).as_deref(), Some("1"));
    assert!(state.producer_degraded_reason(SOURCE_KEY).is_some());
    tick(&state, &source);
    assert_eq!(cursor(&state).as_deref(), Some("2"));
    assert_eq!(count(&state, "usage_event"), 2);
    assert_eq!(count(&state, "usage_event WHERE runner='colliculus'"), 2);
    assert_eq!(count(&state, "rejected_delivery"), 0);
    assert_eq!(state.producer_degraded_reason(SOURCE_KEY), None);
    assert_eq!(peer.calls("usage.ack").len(), 3);
}

#[test]
fn charge_basis_media_sign_in_uses_the_wire_method_not_credential_id() {
    use astrocyte_core::multiplier::PlanPriceSource;
    use fusiform_protocol::{PlanPricesRequest, PlanPricesResponse};

    struct Catalog;
    impl PlanPriceSource for Catalog {
        fn plan_prices(
            &self,
            _: PlanPricesRequest,
        ) -> Result<PlanPricesResponse, CatalogCallError> {
            Ok(serde_json::from_value(json!({
                "resolved_at_ms": 1, "prices": [], "tier_vocabulary":"vendor", "unit_policy":"list",
                "quota_pools":[], "service_tier_models":[], "plan_charge_basis":[],
                "charge_basis": [
                    {"provider_id":"example", "auth_method":"apikey", "basis":"subscription_included",
                     "established_at_ms":0, "source":{"ref":"https://example.invalid/key","quote":"Covered"}},
                    {"provider_id":"example", "auth_method":"oauth", "basis":"metered_api",
                     "established_at_ms":0, "source":{"ref":"https://example.invalid/oauth","quote":"Metered"}}
                ]
            })).unwrap())
        }
    }
    let state = test_state();
    state.refresh_charge_basis(&Catalog, 1).unwrap();
    let mut oauth = vendor_entry(2);
    oauth["record"]["auth_method"] = json!("oauth");
    oauth["record"]["credential_ref"] = json!("apikey:example:misleading-prefix");
    let peer = Peer::start(fixed_page(vec![vendor_entry(1), oauth, local_entry(3)]));
    tick(&state, &peer.source());
    assert_eq!(
        crate::state::charge_basis_decisions(&state),
        json!([
            {"producer":"colliculus", "provider":"example", "sign_in_method":"apikey",
             "producer_basis":"metered_api", "decided_basis":"subscription_included", "source":"catalog:pair"},
            {"producer":"colliculus", "provider":"example", "sign_in_method":"oauth",
             "producer_basis":"subscription_included", "decided_basis":"metered_api", "source":"catalog:pair"}
        ])
    );
}

#[test]
fn media_ill_typed_record_is_set_aside_with_siblings_and_ack() {
    let state = test_state();
    let mut bad = vendor_entry(2);
    bad["record"]["measurements"][0]["quantity"] = json!(90);
    let peer = Peer::start(fixed_page(vec![vendor_entry(1), bad, vendor_entry(3)]));
    tick(&state, &peer.source());
    assert_eq!(count(&state, "usage_event"), 2);
    assert_eq!(
        count(&state, "set_aside_record WHERE locator='usage.read/seq/2'"),
        1
    );
    assert_eq!(cursor(&state).as_deref(), Some("3"));
    assert_eq!(peer.calls("usage.ack")[0]["params"]["through_seq"], 3);
}

/// A GPT-Live call's record carries camera seconds as `caller_reported`, a
/// source added in media contract 0.2.2. The reader must decode and record
/// it: setting it aside would move the cursor past the call and lose it.
#[test]
fn media_gpt_live_caller_reported_record_is_recorded_not_set_aside() {
    let state = test_state();
    let gpt_live = json!({"seq":1,"record":{"record_id":"gpt-live","principal":"person-a","call_id":"call-1","provider":"openai","model":"gpt-live-1.2","charge_basis":"vendor","auth_method":"api_key","started_at_ms":1,"finished_at_ms":2,"status":"ended","selectors":{},"measurements":[
        {"role":"input_audio","unit":"second","quantity":"60","measure":"billed","source":"vendor_reply"},
        {"role":"input_video","unit":"second","quantity":"30","measure":"billed","source":"caller_reported"},
        {"role":"standby","unit":"second","quantity":"30","measure":"billed","source":"vendor_reply"}]}});
    let peer = Peer::start(fixed_page(vec![gpt_live, vendor_entry(2)]));
    tick(&state, &peer.source());
    assert_eq!(count(&state, "set_aside_record"), 0);
    assert_eq!(count(&state, "usage_event"), 2);
    assert_eq!(
        count(
            &state,
            "measurement m JOIN usage_event e USING(event_key)
             WHERE e.producer_ref='gpt-live'"
        ),
        3
    );
    assert_eq!(
        count(
            &state,
            "measurement m JOIN usage_event e USING(event_key)
             WHERE e.producer_ref='gpt-live' AND m.role='input_video'
               AND m.kind='billed' AND m.source='caller_reported'
               AND m.quantity_units=30 AND m.quantity_exponent=0"
        ),
        1
    );
    assert_eq!(cursor(&state).as_deref(), Some("2"));
    assert_eq!(peer.calls("usage.ack")[0]["params"]["through_seq"], 2);
    assert_eq!(state.producer_degraded_reason(SOURCE_KEY), None);
}

#[test]
fn media_failed_commit_acks_nothing_and_retries_the_page() {
    let state = test_state();
    state.with_conn(|conn| {
        conn.execute_batch("CREATE TABLE fail_at_commit(id INTEGER PRIMARY KEY, event_key INTEGER REFERENCES usage_event(event_key) DEFERRABLE INITIALLY DEFERRED); CREATE TRIGGER reject_media_commit AFTER INSERT ON media_feed_cursor BEGIN INSERT INTO fail_at_commit VALUES(1,-1); END;").map_err(|error| error.to_string())
    }).unwrap();
    let peer = Peer::start(fixed_page(vec![
        vendor_entry(1),
        local_entry(2),
        json!({"seq":3,"raw":{"bytes_b64":"/w==","reason":"undecodable"}}),
    ]));
    let source = peer.source();
    tick(&state, &source);
    assert!(peer.calls("usage.ack").is_empty());
    assert_eq!(cursor(&state), None);
    assert_eq!(count(&state, "usage_event"), 0);
    assert_eq!(count(&state, "measurement"), 0);
    assert_eq!(count(&state, "set_aside_record"), 0);
    assert!(coverage(&state).skipped_local_by_source.is_empty());
    assert!(state
        .producer_degraded_reason(SOURCE_KEY)
        .unwrap()
        .contains("FOREIGN KEY"));
    state
        .with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER reject_media_commit; DROP TABLE fail_at_commit;")
                .map_err(|error| error.to_string())
        })
        .unwrap();
    tick(&state, &source);
    assert_eq!(cursor(&state).as_deref(), Some("3"));
    assert_eq!(count(&state, "usage_event"), 1);
    assert_eq!(count(&state, "set_aside_record"), 1);
    assert_eq!(
        coverage(&state).skipped_local_by_source.get(SOURCE_KEY),
        Some(&1)
    );
    assert_eq!(peer.calls("usage.ack").len(), 1);
}

#[test]
fn media_link_failure_rolls_back_both_calls_and_leaves_page_for_retry() {
    let state = test_state();
    let mut config = state.desired_config();
    config.spend_limits = serde_json::from_value(json!({"overall":{"day_usd":10}})).unwrap();
    state.publish_desired(config, 1);
    state.reconcile_budget_in_utc_for_test(1_000);
    let held = crate::ops::budget_verdict_for_module_with_clock(
        &state,
        &json!({"request_id":"media-hold", "kind":"media", "est_cost_nanos":1_000_000}),
        SOURCE_KEY,
        || 1_000,
    )
    .unwrap();
    assert!(held["hold_id"].is_string(), "{held}");

    let stop = AtomicBool::new(false);
    let first = Peer::start(fixed_page(vec![local_entry(1)]));
    first
        .source()
        .drain_for_health(&state, 1_001, &stop)
        .unwrap();
    assert_eq!(cursor(&state).as_deref(), Some("1"));

    let mut unlinked = vendor_entry(2);
    unlinked["record"]["budget_request_id"] = json!("unknown-request");
    let mut linked = vendor_entry(3);
    linked["record"]["budget_request_id"] = json!("media-hold");
    let peer = Peer::start(fixed_page(vec![unlinked, linked]));
    let reader = peer.source();
    state
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER reject_media_link BEFORE INSERT ON budget_event_link BEGIN
             SELECT CASE WHEN NOT EXISTS (
                 SELECT 1 FROM usage_event e JOIN budget_event_stamp s ON s.event_id=e.event_key
                 JOIN charge_basis_decision d USING(event_key)
                 WHERE e.producer_ref='r-2' AND s.budget_request_id='unknown-request'
             ) THEN RAISE(ABORT, 'first call was not recorded before the link') END;
             SELECT RAISE(ABORT, 'injected media link failure');
         END;",
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let error = reader.drain_for_health(&state, 1_002, &stop).unwrap_err();
    assert!(
        format!("{error:?}").contains("link media budget event: injected media link failure"),
        "{error:?}"
    );

    let page_rows = || {
        [
            "usage_event",
            "budget_event_stamp",
            "charge_basis_decision",
            "budget_event_link",
        ]
        .map(|table| count(&state, table))
    };
    assert_eq!(page_rows(), [0, 0, 0, 0]);
    assert_eq!(cursor(&state).as_deref(), Some("1"));
    assert!(peer.calls("usage.ack").is_empty());

    state
        .with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER reject_media_link")
                .map_err(|error| error.to_string())
        })
        .unwrap();
    reader.drain_for_health(&state, 1_003, &stop).unwrap();
    assert_eq!(page_rows(), [2, 2, 2, 1]);
    assert_eq!(
        count(&state, "budget_event_link l JOIN usage_event e ON e.event_key=l.event_id WHERE e.producer_ref='r-3' AND l.request_id='media-hold'"),
        1
    );
    assert_eq!(cursor(&state).as_deref(), Some("3"));
    let acks = peer.calls("usage.ack");
    assert_eq!(acks.len(), 1);
    assert_eq!(acks[0]["params"]["through_seq"], 3);
    let reads = peer.calls("usage.read");
    assert_eq!(reads[0]["params"]["after_seq"], 1);
    assert_eq!(reads[1]["params"]["after_seq"], 1);
}

#[test]
fn media_local_work_is_skipped_and_counted_once_under_redelivery() {
    let state = test_state();
    let local = local_entry(1);
    let reads = Mutex::new(0_u32);
    let peer = Peer::start(Arc::new(move |value| {
        if value["op"] == "route.open" {
            return opened();
        }
        if value["method"] == "usage.ack" {
            return result(json!({"acked_through_seq":1}));
        }
        let mut reads = reads.lock().unwrap();
        let entries = if *reads == 0 || *reads == 2 {
            vec![local.clone()]
        } else {
            vec![]
        };
        *reads += 1;
        result(page(entries))
    }));
    let source = peer.source();
    tick(&state, &source);
    tick(&state, &source);
    assert_eq!(count(&state, "usage_event"), 0);
    assert_eq!(count(&state, "measurement"), 0);
    assert_eq!(
        coverage(&state).skipped_local_by_source.get(SOURCE_KEY),
        Some(&1)
    );
    assert!(coverage(&state).set_aside_by_source[SOURCE_KEY].records == 0);
    assert_eq!(peer.calls("usage.ack").len(), 2);
    assert_eq!(state.producer_degraded_reason(SOURCE_KEY), None);
}

#[test]
fn media_raw_feed_vectors_are_set_aside_and_acknowledged() {
    let state = test_state();
    let vectors: Value =
        serde_json::from_str(cortexkit_role_media::vectors::file("usage-feed.json").unwrap())
            .unwrap();
    let entries = vectors["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["valid"] == true)
        .map(|case| case["entry"].clone())
        .collect();
    let peer = Peer::start(fixed_page(entries));
    tick(&state, &peer.source());
    assert_eq!(cursor(&state).as_deref(), Some("3"));
    assert_eq!(count(&state, "usage_event"), 1);
    assert_eq!(coverage(&state).set_aside_by_source[SOURCE_KEY].records, 2);
    let reasons = state
        .with_conn(|conn| {
            let mut statement = conn
                .prepare("SELECT reason FROM set_aside_record ORDER BY locator")
                .map_err(|error| error.to_string())?;
            let rows = statement
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|error| error.to_string())?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|error| error.to_string())
        })
        .unwrap();
    for reason in &reasons {
        assert!(reason.contains("raw media entry: type=object"), "{reason}");
        assert!(reason.contains("bytes_b64"), "{reason}");
        assert!(reason.contains("reason"), "{reason}");
        assert!(reason.contains("serialized_bytes="), "{reason}");
        assert!(reason.contains("sha256="), "{reason}");
    }
    assert!(!reasons[0].contains("undecodable"));
    assert!(!reasons[0].contains("/w=="));
    assert!(!reasons[1].contains("oversize"));
    assert!(!reasons[1].contains("262145"));
    assert!(
        !reasons[1].contains("ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb")
    );
    assert_eq!(peer.calls("usage.ack")[0]["params"]["through_seq"], 3);
    assert_eq!(state.producer_degraded_reason(SOURCE_KEY), None);
}

#[test]
fn safeguard_raw_media_reason_is_structural_and_bounded() {
    use sha2::{Digest, Sha256};

    const MARKER: &str = "RAW_MEDIA_VALUE_MUST_NOT_BE_STORED";
    let raw = json!({"bytes_b64":"/w==","reason":MARKER});
    let serialized = serde_json::to_vec(&raw).unwrap();
    let digest = format!("{:x}", Sha256::digest(&serialized));
    let peer = Peer::start(fixed_page(vec![json!({"seq":1,"raw":raw})]));
    let state = test_state();

    tick(&state, &peer.source());

    let reason: String = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT reason FROM set_aside_record WHERE locator='usage.read/seq/1'",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert!(reason.contains("type=object"), "{reason}");
    assert!(
        reason.contains(&format!("serialized_bytes={}", serialized.len())),
        "{reason}"
    );
    assert!(reason.contains(&digest), "{reason}");
    assert!(reason.contains("bytes_b64"), "{reason}");
    assert!(!reason.contains(MARKER), "{reason}");
}

#[test]
fn safeguard_raw_media_reason_bounds_key_names() {
    const MARKER: &str = "RAW_MEDIA_VALUE_MUST_NOT_BE_STORED";
    let mut raw = serde_json::Map::new();
    let long_key = format!("a{}", "k".repeat(80));
    raw.insert(long_key, json!(MARKER));
    raw.insert("b-visible".into(), json!(MARKER));
    for index in 0..18 {
        raw.insert(format!("key-{index:02}"), json!(MARKER));
    }

    let reason = raw_entry_reason(&Value::Object(raw)).unwrap();

    assert!(reason.contains("b-visible"), "{reason}");
    assert!(reason.contains(&"k".repeat(63)), "{reason}");
    assert!(!reason.contains(&"k".repeat(64)), "{reason}");
    assert!(!reason.contains("key-16"), "{reason}");
    assert!(!reason.contains(MARKER), "{reason}");
    assert!(reason.len() <= 2_000, "{reason}");
}

#[test]
fn media_invalid_middle_record_is_set_aside_without_stalling_the_page() {
    for invalid in [
        json!({"quantity":"9223372036854775808"}),
        json!({"quantity":"0.0000000001"}),
        json!({"stream_id":"also-a-stream"}),
    ] {
        let state = Arc::new(test_state());
        let observer = state.clone();
        let mut middle = vendor_entry(2);
        if let Some(quantity) = invalid.get("quantity") {
            middle["record"]["measurements"][0]["quantity"] = quantity.clone();
        } else {
            middle["record"]["stream_id"] = invalid["stream_id"].clone();
        }
        let reply = fixed_page(vec![vendor_entry(1), middle, vendor_entry(3)]);
        let peer = Peer::start(Arc::new(move |value| {
            if value["method"] == "usage.ack" {
                assert_eq!(cursor(&observer).as_deref(), Some("3"));
                assert_eq!(count(&observer, "usage_event"), 2);
                assert_eq!(count(&observer, "set_aside_record"), 1);
            }
            reply(value)
        }));
        tick(&state, &peer.source());
        assert_eq!(cursor(&state).as_deref(), Some("3"), "{invalid}");
        let (records, evidence) = state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare("SELECT producer_ref FROM usage_event ORDER BY producer_ref")
                    .map_err(|error| error.to_string())?;
                let records = statement
                    .query_map([], |row| row.get::<_, String>(0))
                    .map_err(|error| error.to_string())?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string())?;
                let evidence = conn
                    .query_row("SELECT locator,reason FROM set_aside_record", [], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })
                    .map_err(|error| error.to_string())?;
                Ok((records, evidence))
            })
            .unwrap();
        assert_eq!(records, ["r-1", "r-3"]);
        assert_eq!(count(&state, "measurement"), 2);
        assert_eq!(evidence.0, "usage.read/seq/2");
        assert!(evidence.1.contains("invalid_usage_record"), "{evidence:?}");
        if invalid.get("quantity").is_some() {
            assert!(evidence.1.contains("quantity"), "{evidence:?}");
        }
        assert_eq!(peer.calls("usage.ack").len(), 1);
        assert_eq!(peer.calls("usage.ack")[0]["params"]["through_seq"], 3);
        assert_eq!(state.set_aside_watch().counted(SOURCE_KEY), (1, 2));
        assert_eq!(state.producer_degraded_reason(SOURCE_KEY), None);
    }
}

#[test]
fn media_usage_vectors_drain_with_invalid_and_unrepresentable_evidence() {
    let state = test_state();
    let vectors: Value =
        serde_json::from_str(cortexkit_role_media::vectors::file("usage.json").unwrap()).unwrap();
    let entries = vectors["records"]
        .as_array()
        .unwrap()
        .iter()
        .chain(
            vectors["refused_records"]
                .as_array()
                .unwrap()
                .iter()
                .map(|case| &case["record"]),
        )
        .enumerate()
        .map(|(index, record)| json!({"seq":index+1,"record":record}))
        .collect();
    let peer = Peer::start(fixed_page(entries));
    tick(&state, &peer.source());
    assert_eq!(cursor(&state).as_deref(), Some("18"));
    assert_eq!(count(&state, "usage_event"), 8);
    assert_eq!(count(&state, "measurement"), 5);
    state.with_conn(|conn| {
        let marked: i64 = conn.query_row(
            "SELECT COUNT(*) FROM usage_event WHERE producer_ref IN ('r-incomplete-failed','r-incomplete-cancelled')
             AND json_extract(media_facts,'$.incomplete')=1",
            [], |row| row.get(0),
        ).map_err(|error| error.to_string())?;
        assert_eq!(marked, 2);
        Ok(())
    }).unwrap();
    assert_eq!(
        coverage(&state).skipped_local_by_source.get(SOURCE_KEY),
        Some(&1)
    );
    assert_eq!(coverage(&state).set_aside_by_source[SOURCE_KEY].records, 9);
    let evidence = state
        .with_conn(|conn| {
            let mut statement = conn
                .prepare(
                    "SELECT locator,reason FROM set_aside_record ORDER BY length(locator),locator",
                )
                .map_err(|error| error.to_string())?;
            let rows = statement
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(|error| error.to_string())?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|error| error.to_string())
        })
        .unwrap();
    // Every refused vector is caught by the contract's own record check, so
    // none reaches astrocyte's representability guard.
    assert_eq!(evidence.len(), 9);
    for (entry, seq) in evidence.iter().zip(10..=18) {
        assert_eq!(entry.0, format!("usage.read/seq/{seq}"));
        assert!(entry.1.contains("invalid_usage_record"), "{entry:?}");
        let field = if seq <= 15 { "quantity" } else { "incomplete" };
        assert!(entry.1.contains(field), "{entry:?}");
    }
    let quantities = state.with_conn(|conn| {
        let mut statement = conn.prepare("SELECT producer_ref,quantity_units,quantity_exponent FROM usage_event JOIN measurement USING(event_key) WHERE producer_ref IN ('r-coefficient-edge','r-fraction-edge','r-whole-edge') ORDER BY producer_ref").map_err(|error| error.to_string())?;
        let rows = statement.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i32>(2)?))).map_err(|error| error.to_string())?;
        rows.collect::<Result<Vec<_>, _>>().map_err(|error| error.to_string())
    }).unwrap();
    assert_eq!(
        quantities,
        [
            ("r-coefficient-edge".into(), i64::MAX, -9),
            ("r-fraction-edge".into(), 123_456_789, -9),
            ("r-whole-edge".into(), i64::MAX, 0),
        ]
    );
    assert_eq!(peer.calls("usage.ack")[0]["params"]["through_seq"], 18);
    assert_eq!(state.producer_degraded_reason(SOURCE_KEY), None);
}

#[test]
fn media_caller_is_read_and_stored_with_the_call() {
    let mut entry = vendor_entry(1);
    entry["record"]["principal"] = json!("reserved:callosum");
    let caller = json!({"agent_id":"stated-owner","device":{
        "class":"phone","fingerprint":"device-fingerprint-1","pairing_id":"pairing-1","name":"Relayed phone"
    }});
    entry["record"]["caller"] = caller.clone();
    let decoded = serde_json::from_value::<ReadEntry>(entry.clone())
        .unwrap()
        .decode()
        .unwrap();
    assert_eq!(
        json!(decoded.record.unwrap())["caller"],
        caller,
        "the wire decoder must retain caller evidence"
    );
    let peer = Peer::start(fixed_page(vec![entry]));
    let state = test_state();
    tick(&state, &peer.source());

    assert_eq!(
        count(&state, "usage_event"),
        1,
        "caller arrived as a ledger call"
    );
    assert_eq!(count(&state, "set_aside_record"), 0);
    state.with_conn(|conn| {
        let call = conn.query_row(
            "SELECT work_class,agent_id,device FROM usage_event JOIN media_caller USING(event_key)",
            [],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?)),
        ).unwrap();
        assert_eq!(call.0, "reserved:callosum");
        assert_eq!(call.1, "stated-owner");
        assert_eq!(serde_json::from_str::<Value>(&call.2).unwrap(), caller["device"]);
        Ok(())
    }).unwrap();
}

#[test]
fn media_caller_role_vectors_preserve_legacy_and_local_behavior() {
    let vectors: Value =
        serde_json::from_str(cortexkit_role_media::vectors::file("attribution.json").unwrap())
            .unwrap();
    let entries = vectors["records"]
        .as_array()
        .unwrap()
        .iter()
        .zip(1_u64..)
        .map(|(record, seq)| json!({"seq":seq,"record":record}))
        .collect();
    let peer = Peer::start(fixed_page(entries));
    let state = test_state();
    tick(&state, &peer.source());

    assert_eq!(cursor(&state).as_deref(), Some("3"));
    assert_eq!(count(&state, "set_aside_record"), 0);
    assert_eq!(count(&state, "rejected_delivery"), 0);
    assert_eq!(count(&state, "measurement"), 1);
    assert_eq!(count(&state, "media_caller"), 1);
    state
        .with_conn(|conn| {
            let skipped: i64 = conn
                .query_row("SELECT skipped_local FROM media_feed_cursor", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(skipped, 1);
            let calls = conn
                .prepare(
                    "SELECT producer_ref,work_class,charge_basis,agent_id,device
             FROM usage_event LEFT JOIN media_caller USING(event_key) ORDER BY producer_ref",
                )
                .unwrap()
                .query_map([], |row| {
                    let device: Option<String> = row.get(4)?;
                    Ok(json!([
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        device.map(|text| serde_json::from_str::<Value>(&text).unwrap()),
                    ]))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(
                calls,
                [
                    json!(["r-caller-absent", "person-a", "unknown", null, null]),
                    json!([
                        "r-relayed-call",
                        "person-a",
                        "unknown",
                        "agent-relayed",
                        vectors["records"][0]["caller"]["device"]
                    ]),
                ]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn media_caller_over_contract_bound_is_set_aside() {
    let mut entry = vendor_entry(1);
    entry["record"]["caller"] = json!({"agent_id":"é".repeat(257),"device":null});
    let peer = Peer::start(fixed_page(vec![entry]));
    let state = test_state();
    tick(&state, &peer.source());

    assert_eq!(cursor(&state).as_deref(), Some("1"));
    assert_eq!(count(&state, "usage_event"), 0);
    assert_eq!(count(&state, "media_caller"), 0);
    assert_eq!(count(&state, "set_aside_record"), 1);
    state
        .with_conn(|conn| {
            let reason: String = conn
                .query_row("SELECT reason FROM set_aside_record", [], |row| row.get(0))
                .unwrap();
            assert!(reason.contains("caller.agent_id"), "{reason}");
            Ok(())
        })
        .unwrap();
}

#[test]
fn media_voice_call_v1_pinned_reply_prices_each_record_at_its_model_rates() {
    let bytes = voice_call_v1_reply();
    let peer = Peer::start_bytes(Arc::new(move |value| {
        let (kind, reply) = if value["op"] == "route.open" {
            opened()
        } else if value["method"] == "usage.ack" {
            assert_eq!(value["params"]["through_seq"], 2);
            result(json!({"acked_through_seq":2}))
        } else {
            assert_eq!(value["method"], "usage.read");
            assert_eq!(value["params"]["limit"], 1_000);
            if value["params"]["after_seq"] == 0 {
                // Serve the pinned body verbatim so decoding sees the producer's
                // bytes, not a reply reconstructed from Astrocyte's own types.
                return (FrameType::Response, bytes.clone());
            }
            assert_eq!(value["params"]["after_seq"], 2);
            result(page(vec![]))
        };
        (kind, serde_json::to_vec(&reply).unwrap())
    }));
    let state = test_state();
    tick(&state, &peer.source());
    assert_eq!(cursor(&state).as_deref(), Some("2"));
    assert_eq!(count(&state, "usage_event"), 2);
    assert_eq!(count(&state, "set_aside_record"), 0);
    assert_eq!(count(&state, "rejected_delivery"), 0);
    assert_eq!(state.producer_degraded_reason(SOURCE_KEY), None);
    assert_eq!(peer.calls("usage.ack").len(), 1);
    state.with_conn(|conn| {
        let calls = conn.prepare("SELECT producer_ref,provider,model,run_ref,charge_basis FROM usage_event ORDER BY model").unwrap()
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?, row.get::<_, String>(3)?, row.get::<_, String>(4)?)))
            .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
        assert_eq!(calls, [
            ("call:5b862f5e26ceb512ad86ec71468187693e4ab86ae5d2d3a509cba679fe292d81".into(), "openai".into(), "gpt-live-transcribe".into(), "invented-call".into(), "metered_api".into()),
            ("call:60c0f4816f92552125ad59d1f3443a69036c4cb928336dcf9936c7dd120eefd6".into(), "openai".into(), "gpt-realtime-2.1".into(), "invented-call".into(), "metered_api".into()),
        ]);
        let measurements = conn.prepare("SELECT e.model,m.role,m.unit,m.kind,m.source,m.quantity_units,m.quantity_exponent FROM usage_event e JOIN measurement m USING(event_key) ORDER BY e.model,m.role").unwrap()
            .query_map([], |row| Ok(json!([
                row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
                row.get::<_, String>(3)?, row.get::<_, String>(4)?, row.get::<_, i64>(5)?, row.get::<_, i32>(6)?
            ]))).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
        assert_eq!(json!(measurements), json!([
            ["gpt-live-transcribe", "input_audio", "second", "billed", "vendor_reply", 3125, -3],
            ["gpt-realtime-2.1", "cache_read", "token", "billed", "vendor_reply", 2, 0],
            ["gpt-realtime-2.1", "cached_input_audio", "token", "billed", "vendor_reply", 1, 0],
            ["gpt-realtime-2.1", "input", "token", "billed", "vendor_reply", 0, 0],
            ["gpt-realtime-2.1", "input_audio", "token", "billed", "vendor_reply", 3, 0],
            ["gpt-realtime-2.1", "output", "token", "billed", "vendor_reply", 0, 0],
            ["gpt-realtime-2.1", "output_audio", "token", "billed", "vendor_reply", 5, 0]
        ]));
        Ok(())
    }).unwrap();

    state
        .install_catalog(Some(
            CatalogClient::connect(Arc::new(VoiceCallCatalog)).unwrap(),
        ))
        .unwrap();
    let pass = crate::refresher::run_pricing_pass(&state, 2_000, &AtomicBool::new(false)).unwrap();
    assert_eq!(pass.priced, 2);
    assert_eq!(count(&state, "priced_charge"), 7);
    state.with_conn(|conn| {
        let charges = conn.prepare("SELECT e.model,m.role,m.unit,c.outcome,c.unpriced_reason,c.charge_nanos,c.currency,c.rate_units,c.rate_exponent FROM usage_event e JOIN measurement m USING(event_key) JOIN priced_charge c ON c.event_key=m.event_key AND c.role=m.role AND c.unit=m.unit WHERE NOT EXISTS (SELECT 1 FROM priced_charge child WHERE child.supersedes=c.charge_key) ORDER BY e.model,m.role").unwrap()
            .query_map([], |row| Ok(json!([
                row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?,
                row.get::<_, String>(3)?, row.get::<_, Option<String>>(4)?, row.get::<_, Option<i64>>(5)?,
                row.get::<_, Option<String>>(6)?, row.get::<_, Option<i64>>(7)?, row.get::<_, Option<i32>>(8)?
            ]))).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
        assert_eq!(json!(charges), json!([
            ["gpt-live-transcribe", "input_audio", "second", "priced", null, 25_000_000, "USD", 8_000_000, 9],
            ["gpt-realtime-2.1", "cache_read", "token", "priced", null, 6, "USD", 3_000_000, 9],
            ["gpt-realtime-2.1", "cached_input_audio", "token", "priced", null, 4, "USD", 4_000_000, 9],
            ["gpt-realtime-2.1", "input", "token", "priced", null, 0, "USD", 1_000_000, 9],
            ["gpt-realtime-2.1", "input_audio", "token", "priced", null, 6, "USD", 2_000_000, 9],
            ["gpt-realtime-2.1", "output", "token", "priced", null, 0, "USD", 5_000_000, 9],
            ["gpt-realtime-2.1", "output_audio", "token", "priced", null, 30, "USD", 6_000_000, 9]
        ]));
        Ok(())
    }).unwrap();
}

/// The `usage.read` reply bodies in a sample folder that Voice and Media's real
/// handler produced, each from its own fresh store. `manifest_digest` pins the
/// folder's SHA256SUMS, which must list exactly README.md and `files`. Returns
/// `(file name, body bytes)`.
fn pinned_call_replies(
    folder: &str,
    manifest_digest: &str,
    files: &[&'static str],
) -> Vec<(&'static str, Vec<u8>)> {
    use sha2::{Digest, Sha256};

    let directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors")
        .join(folder);
    let manifest = std::fs::read(directory.join("SHA256SUMS")).unwrap();
    assert_eq!(format!("{:x}", Sha256::digest(&manifest)), manifest_digest);
    let mut listed = Vec::new();
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (expected, file) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(directory.join(file)).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(&bytes)),
            expected,
            "{file} differs from the upstream sample"
        );
        listed.push(file.to_owned());
    }
    assert_eq!(listed[0], "README.md");
    assert_eq!(listed[1..], *files);
    files
        .iter()
        .map(|file| (*file, std::fs::read(directory.join(file)).unwrap()))
        .collect()
}

fn gpt_live_v1_replies() -> Vec<(&'static str, Vec<u8>)> {
    pinned_call_replies(
        "colliculus-gpt-live-v1",
        "f248413e8a09b511891d1167e939e3e806b6b9ad184695f57afd8a5b816ae963",
        &[
            "call_with_camera.json",
            "call_with_standby.json",
            "call_without_camera.json",
        ],
    )
}

/// A peer that serves `body` verbatim as the first `usage.read` reply, so the
/// reader decodes the producer's bytes rather than a page rebuilt from
/// Astrocyte's own types, and an empty page after it.
fn single_page_peer(body: Vec<u8>) -> Peer {
    Peer::start_bytes(Arc::new(move |value| {
        let (kind, reply) = if value["op"] == "route.open" {
            opened()
        } else if value["method"] == "usage.ack" {
            assert_eq!(value["params"]["through_seq"], 1);
            result(json!({"acked_through_seq":1}))
        } else if value["method"] == "usage.read" && value["params"]["after_seq"] == 0 {
            return (FrameType::Response, body.clone());
        } else if value["method"] == "usage.read" {
            result(page(vec![]))
        } else {
            // The full tick also asks attribution publishers for facts on the
            // same connection; this peer plays only Colliculus.
            (
                FrameType::Error,
                json!({"code":"unknown_operation","message":"not served here"}),
            )
        };
        (kind, serde_json::to_vec(&reply).unwrap())
    }))
}

/// `[role, kind, source, quantity_units, quantity_exponent]` of every stored
/// measurement, by role.
fn stored_measurements(state: &SharedState) -> Value {
    state
        .with_conn(|conn| {
            let rows = conn
                .prepare(
                    "SELECT role,kind,source,quantity_units,quantity_exponent
                     FROM measurement ORDER BY role",
                )
                .unwrap()
                .query_map([], |row| {
                    Ok(json!([
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, i32>(4)?
                    ]))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            Ok(json!(rows))
        })
        .unwrap()
}

#[test]
fn media_gpt_live_v1_served_pages_record_without_set_aside() {
    let expected = [
        json!([
            ["input_audio", "billed", "vendor_reply", 2, 0],
            ["input_video", "billed", "caller_reported", 125, -2]
        ]),
        json!([
            ["input_audio", "billed", "vendor_reply", 175, -2],
            ["input_video", "billed", "caller_reported", 15, -1],
            ["standby", "billed", "vendor_reply", 125, -2]
        ]),
        json!([["input_audio", "billed", "vendor_reply", 1, 0]]),
    ];
    for ((file, body), measurements) in gpt_live_v1_replies().into_iter().zip(expected) {
        let peer = single_page_peer(body);
        let state = test_state();
        tick(&state, &peer.source());
        assert_eq!(count(&state, "usage_event"), 1, "{file}");
        assert_eq!(count(&state, "set_aside_record"), 0, "{file}");
        assert_eq!(count(&state, "rejected_delivery"), 0, "{file}");
        assert_eq!(cursor(&state).as_deref(), Some("1"), "{file}");
        assert_eq!(peer.calls("usage.ack").len(), 1, "{file}");
        assert_eq!(state.producer_degraded_reason(SOURCE_KEY), None, "{file}");
        assert_eq!(stored_measurements(&state), measurements, "{file}");
        let incomplete = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT json_extract(media_facts,'$.incomplete') FROM usage_event",
                    [],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            incomplete,
            (file == "call_without_camera.json").then_some(1),
            "{file}"
        );
    }
}

/// Serves the given facts for one model at every instant.
struct CallModelCatalog {
    model: &'static str,
    facts: Value,
}

/// Model Catalog's price of `units` nanodollars a minute.
fn per_minute(units: i64) -> Value {
    json!({"state":"priced", "units":units, "exponent":9, "per":60,
        "currency":"USD", "unit_provenance":{"kind":"stated"},
        "increment":{"kind":"none"}, "minimum_quantity":{"kind":"none"}})
}

impl CallModelCatalog {
    /// $0.05 a minute of audio, $0.02 a minute of camera on top of the audio,
    /// and $0.02 a minute of standby.
    fn gpt_live() -> Self {
        Self {
            model: "openai/gpt-live-1.2",
            facts: json!({
                "rate.input_audio.per_second":per_minute(50_000_000),
                "rate.input_video.per_second":per_minute(20_000_000),
                "rate.standby.per_second":per_minute(20_000_000)
            }),
        }
    }

    /// $0.09 a minute of audio and $0.015 a minute of camera on top of it. Text
    /// is billed in tokens, and reasoning at the output rate.
    fn gemini_live_duplex() -> Self {
        let per_million = |units: i64| {
            json!({"state":"priced", "units":units, "exponent":9, "currency":"USD",
                "unit_provenance":{"kind":"stated"}})
        };
        Self {
            model: "google/gemini-live-duplex-1",
            facts: json!({
                "rate.input_audio.per_second":per_minute(90_000_000),
                "rate.input_video.per_second":per_minute(15_000_000),
                "rate.input":per_million(1_500_000_000),
                "rate.cache_read":per_million(75_000_000),
                "rate.output":per_million(7_500_000_000),
                "rate.reasoning":{"state":"billed_as", "key":"rate.output"}
            }),
        }
    }
}

impl CatalogConnection for CallModelCatalog {
    fn catalog_status(
        &self,
        _: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
        // The sampled calls start at 0 ms (the producer's test clock), so the
        // catalog's history must cover 0 ms for them to price at all.
        Ok(serde_json::from_value(json!({
            "source":"call-model-fixture", "catalog_version":1,
            "model_count":1, "era_count":1, "recent_polls":[],
            "history_begins_at_ms":0
        }))
        .unwrap())
    }

    fn catalog_get(
        &self,
        request: fusiform_protocol::CatalogGetRequest,
    ) -> Result<fusiform_protocol::CatalogGetResponse, CatalogCallError> {
        Ok(serde_json::from_value(json!({
            "source":"call-model-fixture", "resolved_at_ms":request.at_ms,
            "catalog_version":1,
            "models":{self.model:self.facts},
            "withheld":[], "uncertain":[], "overridden":[]
        }))
        .unwrap())
    }
}

#[test]
fn media_gpt_live_v1_served_pages_price_each_role_from_its_own_key() {
    let expected = [
        json!([
            ["input_audio", 1_666_667, "rate.input_audio.per_second"],
            ["input_video", 416_667, "rate.input_video.per_second"]
        ]),
        json!([
            ["input_audio", 1_458_333, "rate.input_audio.per_second"],
            ["input_video", 500_000, "rate.input_video.per_second"],
            ["standby", 416_667, "rate.standby.per_second"]
        ]),
        json!([["input_audio", 833_333, "rate.input_audio.per_second"]]),
    ];
    for ((file, body), charges) in gpt_live_v1_replies().into_iter().zip(expected) {
        // The samples come from Voice and Media's test harness, which names
        // its fake routing peer `fixture`; live GPT-Live records say
        // `openai`. Only that field is rewritten so the catalog lookup sees
        // the live provider; everything else is served as recorded.
        let mut reply: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            reply["result"]["entries"][0]["record"]["provider"], "fixture",
            "{file}"
        );
        reply["result"]["entries"][0]["record"]["provider"] = json!("openai");
        let body = serde_json::to_vec(&reply).unwrap();
        assert_eq!(
            recorded_charges(body, CallModelCatalog::gpt_live()),
            charges,
            "{file}"
        );
    }
}

/// Records the one call in `body`, prices it and returns `[role, charge in
/// nanodollars, catalog key]` of every charge, by role.
fn recorded_charges(body: Vec<u8>, catalog: CallModelCatalog) -> Value {
    let peer = single_page_peer(body);
    let state = test_state();
    tick(&state, &peer.source());
    assert_eq!(count(&state, "usage_event"), 1);
    assert_eq!(count(&state, "set_aside_record"), 0);
    state
        .install_catalog(Some(CatalogClient::connect(Arc::new(catalog)).unwrap()))
        .unwrap();
    let pass = crate::refresher::run_pricing_pass(&state, 5_000, &AtomicBool::new(false)).unwrap();
    assert_eq!(pass.priced, 1);
    state
        .with_conn(|conn| {
            let rows = conn
                .prepare(
                    "SELECT role,charge_nanos,json_extract(catalog_entry,'$.fact_key')
                     FROM priced_charge ORDER BY role",
                )
                .unwrap()
                .query_map([], |row| {
                    Ok(json!([
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<i64>>(1)?,
                        row.get::<_, Option<String>>(2)?
                    ]))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            Ok(json!(rows))
        })
        .unwrap()
}

/// A call on Gemini Live Duplex reports seconds and tokens at once: 88 seconds
/// of audio, 69 of them also with the camera, and the text beside them.
#[test]
fn media_gemini_live_duplex_v1_served_page_prices_seconds_and_tokens() {
    let replies = pinned_call_replies(
        "colliculus-gemini-live-duplex-v1",
        "25dd184063e64e674707e97918d46d2a19f00f8bb27dcc118889054a57be154c",
        &["call_with_camera.json"],
    );
    let [(_, body)] = &replies[..] else {
        panic!("one sample")
    };
    assert_eq!(
        recorded_charges(body.clone(), CallModelCatalog::gemini_live_duplex()),
        json!([
            ["cache_read", 37_500, "rate.cache_read"],
            ["input", 1_050_000, "rate.input"],
            ["input_audio", 132_000_000, "rate.input_audio.per_second"],
            ["input_video", 17_250_000, "rate.input_video.per_second"],
            ["output", 60_000, "rate.output"],
            ["reasoning", 885_000, "rate.output"]
        ])
    );
}

#[test]
fn media_incomplete_is_immutable_and_prices_only_reported_counts() {
    use serde_json::value::RawValue;
    use std::collections::BTreeMap;

    // Pin the bytes bundled in cortexkit-role-media 0.3.0 to its published
    // SHA256SUMS. Its usage record is the same as in 0.2.1.
    let vector = |name, digest| {
        let text = cortexkit_role_media::vectors::file(name).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(text)), digest, "{name}");
        serde_json::from_str::<BTreeMap<&str, &RawValue>>(text).unwrap()
    };
    let incomplete = vector(
        "gemini-live.json",
        "b04f1fcebfabbbe7fb0055cd54d217962e2de6af681b0743c774559152791d68",
    )["usage_record"];
    let complete = vector(
        "call-usage.json",
        "0a8a354497b99709268fe5b5c1716235d8e479a08fd9978b87c0f55cf43321fd",
    )["records"];
    let complete: Vec<&RawValue> = serde_json::from_str(complete.get()).unwrap();
    let mut changed: Value = serde_json::from_str(incomplete.get()).unwrap();
    changed.as_object_mut().unwrap().remove("incomplete");
    let mut control = changed.clone();
    control["record_id"] = json!("control-complete");

    // The conflict drops only the marker. The control also gets its own ID so
    // the same counts can reach pricing with and without the marker.
    let changed = changed.to_string();
    let control = control.to_string();
    let records = [
        incomplete.get(),
        incomplete.get(),
        &changed,
        &control,
        complete[0].get(),
        complete[1].get(),
    ];
    let entries = records
        .into_iter()
        .enumerate()
        .map(|(index, record)| format!(r#"{{"seq":{},"record":{record}}}"#, index + 1))
        .collect::<Vec<_>>()
        .join(",");
    let body = format!(r#"{{"result":{{"last_seq":6,"entries":[{entries}]}}}}"#).into_bytes();
    let peer = Peer::start_bytes(Arc::new(move |value| {
        let (kind, reply) = if value["op"] == "route.open" {
            opened()
        } else if value["method"] == "usage.ack" {
            assert_eq!(value["params"]["through_seq"], 6);
            result(json!({"acked_through_seq":6}))
        } else {
            assert_eq!(value["method"], "usage.read");
            if value["params"]["after_seq"] == 0 {
                return (FrameType::Response, body.clone());
            }
            assert_eq!(value["params"]["after_seq"], 6);
            result(page(vec![]))
        };
        (kind, serde_json::to_vec(&reply).unwrap())
    }));
    let state = test_state();
    tick(&state, &peer.source());
    assert_eq!(cursor(&state).as_deref(), Some("6"));
    assert_eq!(count(&state, "usage_event"), 4);
    assert_eq!(count(&state, "measurement"), 5);
    assert_eq!(count(&state, "set_aside_record"), 0);
    assert_eq!(
        count(&state, "rejected_delivery"),
        1,
        "only the changed replay conflicts"
    );

    state
        .install_catalog(Some(
            CatalogClient::connect(Arc::new(VoiceCallCatalog)).unwrap(),
        ))
        .unwrap();
    let events = state
        .with_conn(|conn| {
            let mut stmt = conn
                .prepare("SELECT event_id, producer_ref FROM usage_event ORDER BY producer_ref")
                .unwrap();
            let events = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            Ok(events)
        })
        .unwrap();
    for (id, reference) in &events {
        let amounts: &[i64] = match reference.as_str() {
            "alice/call-two-models/openai/openai/gpt-live-transcribe" => &[25_000_000],
            "alice/call-two-models/openai/openai/gpt-realtime-2.1" => &[240, 1_440],
            "control-complete" | "record-example" => &[6],
            _ => panic!("unexpected record {reference}"),
        };
        // The published samples omit auth_method. Price the unmodified counts
        // once an operator establishes their basis, rather than editing the feed.
        crate::ops::dispatch(
            &state,
            crate::ops::OP_BASIS_CORRECT,
            json!({
                "event_id":id,"corrected_basis":"metered_api","reason":"fixture uses metered API"
            }),
        )
        .unwrap();
        let reply = crate::ops::dispatch(
            &state,
            crate::ops::OP_CHARGE_EXPLAIN,
            json!({"event_id":id}),
        )
        .unwrap();
        let measurements = reply["measurements"].as_array().unwrap();
        assert_eq!(measurements.len(), amounts.len(), "{reference}");
        for (measurement, &amount) in measurements.iter().zip(amounts) {
            assert!(measurement.get("estimated").is_none(), "{reference}");
            assert_eq!(measurement["measurement"]["kind"], "billed");
            assert_eq!(measurement["charges"][0]["outcome"], "priced");
            assert_eq!(
                measurement["charges"][0]["charge_nanos"], amount,
                "{reference}"
            );
        }
        if reference == "record-example" {
            assert_eq!(reply["event"]["incomplete"], json!(true));
        } else {
            assert!(reply["event"].get("incomplete").is_none(), "{reference}");
        }
    }
}

#[test]
fn media_source_absent_leaves_health_and_runtime_untouched() {
    for code in [error_codes::UNKNOWN_MODULE, error_codes::MODULE_REMOVED] {
        let state = test_state();
        harness_drain::remove_runtime_row(&state, "broca").unwrap();
        let before = state
            .public_projection()
            .health(crate::refresher::current_time_ms());
        let peer = Peer::start(Arc::new(move |_| (FrameType::Error, json!({"code":code}))));
        tick(&state, &peer.source());
        assert_eq!(count(&state, "source_runtime"), 0);
        assert_eq!(count(&state, "media_feed_cursor"), 0);
        assert_eq!(state.producer_degraded_reason(SOURCE_KEY), None);
        assert_eq!(
            state
                .public_projection()
                .health(crate::refresher::current_time_ms())
                .status,
            before.status
        );
        assert!(peer.calls("usage.read").is_empty());
    }
}

/// After colliculus is found absent, the next ticks don't ask the daemon
/// again until the wait has passed, so a machine without colliculus doesn't
/// add a refusal to the daemon's counters every tick.
#[test]
fn media_source_absent_waits_before_asking_again() {
    let state = test_state();
    let peer = Peer::start(Arc::new(move |_| {
        (
            FrameType::Error,
            json!({"code": error_codes::UNKNOWN_MODULE}),
        )
    }));
    let source = peer.source();
    // Only route opens count: a dropped consumer's closing frame can reach the
    // fake daemon after the tick has returned.
    let opens = || {
        peer.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|value| value["op"] == "route.open")
            .count()
    };
    tick(&state, &source);
    let asked = opens();
    assert!(asked > 0);
    tick(&state, &source);
    tick(&state, &source);
    assert_eq!(opens(), asked);
    let colliculus_rows: i64 = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT count(*) FROM source_runtime WHERE source_key=?1",
                [SOURCE_KEY],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(colliculus_rows, 0);
    assert_eq!(state.producer_degraded_reason(SOURCE_KEY), None);
}

#[test]
fn media_absent_wait_doubles_to_ten_minutes_and_resets_when_present() {
    let mut backoff = AbsentBackoff::default();
    assert!(backoff.may_try(0));
    let mut now = 0;
    for wait in [60_000, 120_000, 240_000, 480_000, 600_000, 600_000] {
        backoff.absent(now);
        assert!(!backoff.may_try(now + wait - 1));
        assert!(backoff.may_try(now + wait));
        now += wait;
    }
    backoff.present();
    assert!(backoff.may_try(now));
    backoff.absent(now);
    assert!(!backoff.may_try(now + 59_999));
    assert!(backoff.may_try(now + 60_000));
}

#[test]
fn a_clock_set_back_does_not_put_off_the_next_try_of_an_absent_program() {
    let mut backoff = AbsentBackoff::default();
    backoff.absent(5_000_000);
    assert!(!backoff.may_try(5_000_001));
    assert!(backoff.may_try(1_000_000));
}

#[test]
fn media_feed_not_admitted_degrades_immediately() {
    let state = test_state();
    let peer = Peer::start(Arc::new(move |value| {
        if value["op"] == "route.open" {
            opened()
        } else {
            (FrameType::Error, json!({"code":"feed_not_admitted"}))
        }
    }));
    tick(&state, &peer.source());
    assert!(state
        .producer_degraded_reason(SOURCE_KEY)
        .unwrap()
        .contains("feed_not_admitted"));
    assert!(coverage(&state)
        .set_aside_by_source
        .contains_key(SOURCE_KEY));
    assert_eq!(cursor(&state), None);
    assert!(peer.calls("usage.ack").is_empty());
}

#[test]
fn media_transient_preserves_cursor_and_existing_health_until_recovery() {
    let state = test_state();
    state
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO media_feed_cursor(source_key,through_seq,skipped_local) VALUES('colliculus','9',0)",
                [],
            )
            .map(|_| ())
            .map_err(|error| error.to_string())
        })
        .unwrap();
    state.mark_producer_degraded(SOURCE_KEY, "prior failure".into());
    let warming = Arc::new(AtomicBool::new(true));
    let server_warming = warming.clone();
    let peer = Peer::start(Arc::new(move |value| {
        if server_warming.load(Ordering::Relaxed) {
            return (
                FrameType::Error,
                json!({"code":error_codes::MODULE_WARMING}),
            );
        }
        if value["op"] == "route.open" {
            return opened();
        }
        if value["method"] == "usage.ack" {
            return result(json!({"acked_through_seq":9}));
        }
        result(page(vec![]))
    }));
    let source = peer.source();
    tick(&state, &source);
    tick(&state, &source);
    assert_eq!(
        state.producer_degraded_reason(SOURCE_KEY).as_deref(),
        Some("prior failure")
    );
    assert_eq!(cursor(&state).as_deref(), Some("9"));
    assert!(peer.calls("usage.ack").is_empty());
    assert!(source.transient_logged.load(Ordering::Relaxed));
    warming.store(false, Ordering::Relaxed);
    tick(&state, &source);
    assert!(!source.transient_logged.load(Ordering::Relaxed));
    assert_eq!(state.producer_degraded_reason(SOURCE_KEY), None);
    assert_eq!(peer.calls("usage.read").len(), 1);
    assert!(peer.calls("usage.ack").is_empty());
}

#[test]
fn media_other_refusals_keep_cursor_and_mark_the_drain_failed() {
    let state = test_state();
    state
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO media_feed_cursor(source_key,through_seq,skipped_local) VALUES('colliculus','7',0)",
                [],
            )
            .map(|_| ())
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let peer = Peer::start(Arc::new(move |_| {
        (
            FrameType::Error,
            json!({"code":error_codes::TARGET_UNAVAILABLE}),
        )
    }));
    tick(&state, &peer.source());
    assert_eq!(cursor(&state).as_deref(), Some("7"));
    assert!(state
        .producer_degraded_reason(SOURCE_KEY)
        .unwrap()
        .contains(error_codes::TARGET_UNAVAILABLE));
    assert!(peer.calls("usage.ack").is_empty());
}

#[test]
fn media_exclusion_key_is_known_and_default_on() {
    use crate::config::HarnessIngest;
    assert!(crate::config::INGEST_SOURCES.contains(&SOURCE_KEY));
    assert!(HarnessIngest::all_on().ingests(SOURCE_KEY));
    let excluded = HarnessIngest {
        enabled: true,
        exclude: vec![SOURCE_KEY.into()],
    };
    assert!(!excluded.ingests(SOURCE_KEY));
    let state = test_state();
    let peer = Peer::start(fixed_page(vec![vendor_entry(1)]));
    assert!(!crate::refresher::ingesting(&state, &excluded, SOURCE_KEY));
    assert!(peer.requests.lock().unwrap().is_empty());
    assert_eq!(count(&state, "usage_event"), 0);
    assert_eq!(peer.source().source_key(), SOURCE_KEY);
}

/// Runs the named test again in a child process with this module's ID and, if given, a
/// launch nonce. Returns whether this is already the child. The nonce cache is
/// process-wide, and other tests run beside this one in the same environment.
fn is_launched_child(test: &str, nonce: Option<&str>) -> bool {
    const CHILD: &str = "ASTROCYTE_MEDIA_NONCE_TEST";
    if std::env::var(CHILD).as_deref() == Ok("child") {
        return true;
    }
    subc_os::launch_nonce().unwrap();
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .arg("--exact")
        .arg(format!("refresher::colliculus_source::tests::{test}"))
        .arg("--nocapture")
        .env(CHILD, "child")
        .env(SUBC_MODULE_ID_ENV, "astrocyte")
        .env_remove("SUBC_LAUNCH_NONCE")
        .env_remove("SUBC_LAUNCH_NONCE_FD")
        .env_remove("SUBC_REGISTRATION_FD")
        .env_remove("SUBC_REGISTRATION_PIPE")
        .envs(nonce.map(|nonce| ("SUBC_LAUNCH_NONCE", nonce)));
    let output = crate::test_support::output_within(&mut command, "media consumer");
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "the child ran no test"
    );
    false
}

/// A program started by hand can inherit the module's ID from its shell. That alone
/// doesn't make it a module that the daemon launched.
#[test]
fn media_attestation_requires_launch_identity_without_connection_file_fallback() {
    if !is_launched_child(
        "media_attestation_requires_launch_identity_without_connection_file_fallback",
        None,
    ) {
        return;
    }
    let state = test_state();
    let peer = Peer::start(fixed_page(vec![vendor_entry(1)]));
    state.install_quota_bus_access(peer.path.clone(), "astrocyte".into());
    let source = ColliculusSource::new();
    tick(&state, &source);
    state.acknowledge_module_hello();
    tick(&state, &source);
    assert!(
        peer.requests.lock().unwrap().is_empty(),
        "a readable connection file must not permit an unattested media route"
    );
    assert_eq!(count(&state, "usage_event"), 0);
    assert_eq!(cursor(&state), None);
}

#[test]
fn media_attestation_refusal_never_includes_the_launch_nonce() {
    let error = refusal(
        "bad_consumer_identity",
        &json!({"code":"bad_consumer_identity","message":"fixture-sensitive-nonce"}),
    );
    assert_eq!(
        error,
        FeedError::Failed("colliculus identity refused".into())
    );
}

#[test]
fn media_sdk_uses_attested_launch_identity() {
    if !is_launched_child(
        "media_sdk_uses_attested_launch_identity",
        Some("fixture-handoff"),
    ) {
        return;
    }
    subc_os::launch_nonce().unwrap();
    let peer = Peer::start(fixed_page(vec![vendor_entry(1)]));
    let state = test_state();
    state.install_quota_bus_access(peer.path.clone(), "astrocyte".into());
    let source = ColliculusSource::new();
    tick(&state, &source);
    assert!(
        peer.requests.lock().unwrap().is_empty(),
        "route opened before HELLO_ACK"
    );
    state.acknowledge_module_hello();
    tick(&state, &source);
    assert_eq!(count(&state, "usage_event"), 1);
    assert_eq!(cursor(&state).as_deref(), Some("1"));
    let requests = peer.requests.lock().unwrap();
    let opens: Vec<_> = requests
        .iter()
        .filter(|value| value["op"] == "route.open" && value["target"]["module_id"] == "colliculus")
        .collect();
    assert_eq!(opens.len(), 1);
    assert_eq!(
        opens[0]["target"],
        json!({"kind":"management_surface","module_id":"colliculus"})
    );
    assert_eq!(opens[0]["consumer_identity"]["module_id"], "astrocyte");
    assert!(opens[0]["consumer_identity"]["launch_nonce"] == "fixture-handoff");
    assert_eq!(
        requests
            .iter()
            .filter(|value| value["method"] == "usage.ack")
            .count(),
        1
    );
}

#[test]
fn media_sdk_warming_deadline_keeps_typed_refusal_deferred() {
    let peer = Peer::start(Arc::new(|_| {
        (
            FrameType::Error,
            json!({"code":error_codes::MODULE_WARMING,"message":"still starting"}),
        )
    }));
    let state = test_state();
    let prior_runtime_rows = count(&state, "source_runtime");
    let source = peer.source();
    let outcome = harness_drain::HarnessSource::drain_for_health(
        &source,
        &state,
        100,
        &AtomicBool::new(false),
    );
    assert!(matches!(outcome, Err(SourceDrainError::Deferred)));
    assert_eq!(count(&state, "source_runtime"), prior_runtime_rows);
    assert_eq!(count(&state, "media_feed_cursor"), 0);
    assert!(state.producer_degraded_reason(SOURCE_KEY).is_none());
    assert!(
        peer.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|value| value["op"] == "route.open")
            .count()
            > 1
    );
    assert!(peer.calls("usage.read").is_empty());
    assert!(peer.calls("usage.ack").is_empty());
}

#[test]
fn media_sdk_error_retains_only_safe_structural_codes() {
    for code in ["bad_consumer_identity", "fixture-sensitive-nonce"] {
        let body = serde_json::from_value(json!({"code":code,"message":"fixture-sensitive-nonce","detail":{"launch_nonce":"fixture-sensitive-nonce"}})).unwrap();
        let error = sdk_error(CallError::Module(body));
        assert!(
            matches!(error, FeedError::Failed(ref reason) if !reason.contains("fixture-sensitive-nonce"))
        );
    }
}

#[test]
fn media_unsigned_feed_sequences_survive_the_signed_store_boundary() {
    let state = test_state();
    let peer = Peer::start(fixed_page(vec![vendor_entry(u64::MAX)]));
    tick(&state, &peer.source());
    assert_eq!(cursor(&state).as_deref(), Some("18446744073709551615"));
    assert_eq!(
        peer.calls("usage.ack")[0]["params"]["through_seq"],
        json!(u64::MAX)
    );
    assert_eq!(
        peer.calls("usage.read")[1]["params"]["after_seq"],
        json!(u64::MAX)
    );
    assert_eq!(count(&state, "usage_event"), 1);
}

#[test]
fn media_malformed_feed_page_keeps_cursor_and_acks_nothing() {
    for malformed in [
        json!({"entries":[vendor_entry(1)],"last_seq":2}),
        json!({"entries":[vendor_entry(1)]}),
        json!({"entries":[],"last_seq":1}),
        page(vec![vendor_entry(0)]),
        page(vec![vendor_entry(1), vendor_entry(1)]),
        page(vec![vendor_entry(2), vendor_entry(1)]),
        page((1..=1_001).map(vendor_entry).collect()),
    ] {
        let state = test_state();
        let peer = Peer::start(Arc::new(move |value| {
            if value["op"] == "route.open" {
                return opened();
            }
            result(malformed.clone())
        }));
        tick(&state, &peer.source());
        let reason = state.producer_degraded_reason(SOURCE_KEY).unwrap();
        assert!(
            reason.contains("invalid media page") || reason.contains("exceeds requested limit"),
            "{reason}"
        );
        assert_eq!(cursor(&state), None);
        assert_eq!(count(&state, "usage_event"), 0);
        assert_eq!(count(&state, "set_aside_record"), 0);
        assert!(peer.calls("usage.ack").is_empty());
    }
}

/// Colliculus's own `usage.read` replies from its caller build (tag
/// `astrocyte-voice-call-v2`): a voice call, a phone voice message and a phone
/// dictation, each carrying `caller`. Every record must be read as a call
/// with its stated agent and device stored, and nothing set aside.
#[test]
fn colliculus_caller_samples_record_every_call_with_its_caller() {
    let files = [
        include_str!("../test-vectors/colliculus-caller-v1/voice-call.json"),
        include_str!("../test-vectors/colliculus-caller-v1/voice-message.json"),
        include_str!("../test-vectors/colliculus-caller-v1/dictation.json"),
    ];
    let mut entries = Vec::new();
    for file in files {
        let reply: Value = serde_json::from_str(file).unwrap();
        let result = reply.get("answer").unwrap_or(&reply)["result"].clone();
        for entry in result["entries"].as_array().unwrap() {
            let mut entry = entry.clone();
            // The three replies number their entries independently; give them
            // one sequence so they read as a single feed.
            entry["seq"] = json!(u64::try_from(entries.len()).unwrap() + 1);
            entries.push(entry);
        }
    }
    let calls = i64::try_from(entries.len()).unwrap();
    let peer = Peer::start(fixed_page(entries));
    let state = test_state();
    tick(&state, &peer.source());

    assert_eq!(count(&state, "set_aside_record"), 0);
    assert_eq!(count(&state, "usage_event"), calls);
    assert_eq!(count(&state, "media_caller"), calls);
    state
        .with_conn(|conn| {
            let missing: i64 = conn
                .query_row(
                    "SELECT count(*) FROM media_caller WHERE agent_id IS NULL OR device IS NULL",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())?;
            assert_eq!(missing, 0, "every sample states both agent and device");
            Ok(())
        })
        .unwrap();
}

#[test]
fn media_budget_usage_links_only_the_explicit_request_id() {
    let record: Value =
        serde_json::from_str(include_str!("../test-vectors/media-v1/budget-usage.json")).unwrap();
    let mut unmatched = record.clone();
    unmatched["record_id"] = json!("usage-without-budget-request");
    unmatched
        .as_object_mut()
        .unwrap()
        .remove("budget_request_id");

    let state = test_state();
    let mut config = state.desired_config();
    config.spend_limits = serde_json::from_value(json!({"overall":{"day_usd":10}})).unwrap();
    state.publish_desired(config, 1);
    state.reconcile_budget();
    for request_id in [&record["budget_request_id"], &record["call_id"]] {
        let reply = crate::ops::budget_verdict_for_module(
            &state,
            &json!({"request_id":request_id,"kind":"media","est_cost_nanos":1_000_000_000,
                "agent_id":"example-agent","project_id":"example-project"}),
            SOURCE_KEY,
            crate::ops::VerdictFormat::default(),
        )
        .unwrap();
        assert!(reply["hold_id"].is_string(), "{reply}");
    }

    let peer = Peer::start(fixed_page(vec![
        json!({"seq":1,"record":record}),
        json!({"seq":2,"record":unmatched}),
    ]));
    tick(&state, &peer.source());

    assert_eq!(count(&state, "usage_event"), 2);
    assert_eq!(count(&state, "set_aside_record"), 0);
    assert_eq!(count(&state, "budget_event_link"), 1);
    let linked: (String, String, String, String) = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT e.producer_ref, l.request_id, l.agent_id, l.project_id
                 FROM budget_event_link l JOIN usage_event e ON e.event_key=l.event_id",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(
        linked,
        (
            "usage-budgeted-call".into(),
            "example-media:92d115b5-1bc7-4af6-bfd7-9f2d578025ac".into(),
            "example-agent".into(),
            "example-project".into(),
        )
    );
}

#[test]
fn media_realtime_spend_limit_sample_keeps_terminal_details() {
    use cortexkit_role_media::realtime::{check_watch_event, CallEndedAnswer, WatchEvent};

    let sample: Value = serde_json::from_str(include_str!(
        "../test-vectors/media-v1/realtime-spend-limit.json"
    ))
    .unwrap();
    let event: WatchEvent = serde_json::from_value(sample["ended_event"].clone()).unwrap();
    let answer: CallEndedAnswer = serde_json::from_value(sample["ended_answer"].clone()).unwrap();
    check_watch_event(&event).unwrap();
    assert_eq!(serde_json::to_value(event).unwrap(), sample["ended_event"]);
    assert_eq!(
        serde_json::to_value(answer).unwrap(),
        sample["ended_answer"]
    );
}
