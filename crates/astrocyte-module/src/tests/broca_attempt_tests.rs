use super::*;
use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use fusiform_protocol::{CatalogGetRequest, CatalogGetResponse, StatusRequest, StatusResponse};
use serde_json::json;
use sha2::{Digest, Sha256};

mod own_server;
mod repaired;
mod reread;
mod service_levels;
mod sign_in;
mod stopped_step;
mod unread;

const RETRIED: &str = "retried-refused-and-unanswered.jsonl";
const HANDOFF: &str = "handed-on-inside-one-request.jsonl";
const LEGACY: &str = "no-attempt-before-the-usage-so-unmarked.jsonl";
const POOLED: &str = "pooled-key-fast-tier-cache-split.jsonl";
const BEFORE_SERVED_TIER_CHANGE: &str = "before/export-attempt.json";
const AFTER_SERVED_TIER_CHANGE: &str = "after/export-attempt.json";

fn vector_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/broca-attempt-facts-1119")
}

fn load_vectors(name: &str, path: &Path) {
    create_store(path, "attempt-vectors", 1);
    for (index, line) in std::fs::read_to_string(vector_dir().join(name))
        .unwrap()
        .lines()
        .enumerate()
    {
        let payload: Value = serde_json::from_str(line).unwrap();
        add_segment(
            path,
            i64::try_from(index + 1).unwrap(),
            payload["fact_id"].as_str().unwrap(),
            line,
        );
    }
}

fn sample_rows(name: &str) -> Vec<Value> {
    std::fs::read_to_string(vector_dir().join(name))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn append_values(path: &Path, rows: &[Value]) {
    for (i, row) in rows.iter().enumerate() {
        add_segment(
            path,
            i64::try_from(i + 1).unwrap(),
            row["fact_id"].as_str().unwrap(),
            &row.to_string(),
        );
    }
}

fn read_rows<T>(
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

fn drain(state: &SharedState, path: &Path) -> crate::refresher::DrainOutcome {
    drain_once(state, &source(path), BROCA_SOURCE_KEY, PAGE_LIMIT, 3000).unwrap()
}

struct RateCatalog {
    fast: bool,
    ultrafast: bool,
    tiered: bool,
}

impl RateCatalog {
    fn facts(&self) -> serde_json::Map<String, Value> {
        let mut facts = serde_json::Map::new();
        let dollar = 1_000_000_000;
        let rate = |units: i64| {
            json!({"state":"priced", "units":units,
            "exponent":9, "currency":"USD", "unit_provenance":{"kind":"stated"}})
        };
        for (role, selectors, multiplier) in [
            ("input", "", 1),
            ("output", "", 1),
            ("cache_read", "", 1),
            ("cache_write", "", 1),
            ("cache_write", ".ttl.5m", 2),
            ("cache_write", ".ttl.1h", 3),
        ] {
            let units = multiplier * dollar;
            facts.insert(format!("rate.{role}{selectors}"), rate(units));
            for mode in ["flex", "spot"] {
                facts.insert(
                    format!("rate.{role}.mode.{mode}{selectors}"),
                    rate(units / 2),
                );
            }
            if self.fast {
                facts.insert(format!("rate.{role}.mode.fast{selectors}"), rate(4 * units));
            }
            if self.ultrafast {
                facts.insert(
                    format!("rate.{role}.mode.ultrafast{selectors}"),
                    rate(8 * units),
                );
            }
        }
        if self.tiered {
            facts.insert("rate.input.above_context.100".into(), rate(2 * dollar));
        }
        facts
    }
}

impl CatalogConnection for RateCatalog {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        Ok(
            serde_json::from_value(json!({"source":"fake", "catalog_version":1,
            "model_count":1, "era_count":1, "recent_polls":[], "history_begins_at_ms":0}))
            .unwrap(),
        )
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let at = request.at_ms.unwrap();
        let key = format!(
            "{}/{}",
            request.provider_id.unwrap(),
            request.model_id.unwrap()
        );
        let facts = self.facts();
        Ok(serde_json::from_value(
            json!({"source":"fake", "resolved_at_ms":at, "catalog_version":1,
            "models":{key:facts}, "withheld":[], "uncertain":[]}),
        )
        .unwrap())
    }
}

fn price(state: &SharedState, fast: bool, tiered: bool) {
    let catalog = CatalogClient::connect(Arc::new(RateCatalog {
        fast,
        ultrafast: false,
        tiered,
    }))
    .unwrap();
    state.install_catalog(Some(catalog)).unwrap();
    crate::refresher::price_unpriced_events(state, 4000, &AtomicBool::new(false)).unwrap();
}

#[test]
fn broca_admission_id_and_run_hold_selection() {
    use crate::ops::{budget_verdict_for_module_with_clock, dispatch_with_clock, OP_LIMITS_STATUS};

    const ESTIMATE: i64 = 10_000;
    let attempt: Value = serde_json::from_str(include_str!(
        "../../test-vectors/broca-fact-owners-v1/agent-attempt.json"
    ))
    .unwrap();
    let segment: Value = serde_json::from_str(&stored_segment("segment")).unwrap();
    let mut system_one = crate::wire_map::system_one_fixture();
    system_one["occurred_at_ms"] = json!(1_000);

    for (sample, admission, link) in [
        (&attempt, None, Some("run-1")),
        (&attempt, Some("unknown"), None),
        (&segment, None, Some("run-1")),
        (&segment, Some("unknown"), None),
        (&system_one, None, None),
        (
            &system_one,
            Some("system-admission"),
            Some("system-admission"),
        ),
    ] {
        let mut fact = sample.clone();
        fact["run_id"] = json!("run-1");
        if let Some(admission) = admission {
            fact["admission_id"] = json!(admission);
        }
        let label = (sample["kind"].as_str().unwrap_or("segment"), admission);
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "admission", 1);
        append_values(&path, &[fact]);

        let state = test_state();
        let mut config = state.desired_config();
        config.spend_limits = serde_json::from_value(json!({"overall":{"day_usd":1}})).unwrap();
        state.publish_desired(config, 1);
        state.reconcile_budget_in_utc_for_test(1_000);
        let place = |request| {
            let reply = budget_verdict_for_module_with_clock(
                &state,
                &json!({"request_id":request,"kind":"model","est_cost_nanos":ESTIMATE}),
                BROCA_SOURCE_KEY,
                || 1_000,
            )
            .unwrap();
            assert!(reply["hold_id"].is_string(), "{label:?}: {reply}");
        };
        place("run-1");
        let explicit_hold = admission == Some("system-admission");
        if explicit_hold {
            place("system-admission");
        }

        assert_eq!(drain(&state, &path).events_recorded, 1, "{label:?}");
        let recorded = read_rows(
            &state,
            "SELECT e.run_ref, s.budget_request_id, l.request_id, l.media_kind, l.workspace_id
             FROM usage_event e LEFT JOIN budget_event_stamp s ON s.event_id=e.event_key
             LEFT JOIN budget_event_link l ON l.event_id=e.event_key",
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        );
        assert_eq!(
            recorded,
            [(
                "run-1".to_owned(),
                admission.map(str::to_owned),
                link.map(str::to_owned),
                None::<String>,
                None::<String>
            )],
            "{label:?}"
        );

        price(&state, false, false);
        state.reconcile_budget_in_utc_for_test(4_000);
        let status = dispatch_with_clock(&state, OP_LIMITS_STATUS, json!({}), || 4_000).unwrap();
        let day = &status["overall"]["day"];
        assert!(
            day["priced_nanos"].as_i64().unwrap() >= ESTIMATE,
            "{label:?}: {day}"
        );
        let held = if explicit_hold || link.is_none() {
            ESTIMATE
        } else {
            0
        };
        assert_eq!(day["held_nanos"], held, "{label:?}: {day}");
    }
}

fn coverage(state: &SharedState) -> Value {
    crate::ops::dispatch(state, crate::ops::OP_LEDGER_COVERAGE, json!({})).unwrap()
}

fn check_segments(state: &SharedState, at_ms: i64) -> usize {
    crate::refresher::check_broca_segments_tick(state, at_ms, &AtomicBool::new(false)).unwrap()
}

fn chatgpt_attempt(name: &str) -> String {
    let dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/broca-chatgpt-served-tier-1202");
    let body = std::fs::read_to_string(dir.join(name)).unwrap();
    let checksums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    let hash = format!("{:x}", Sha256::digest(body.as_bytes()));
    assert!(checksums
        .lines()
        .any(|line| line == format!("{hash}  {name}")));
    body
}

fn charge_explanation(state: &SharedState) -> Value {
    let ids = read_rows(state, "SELECT event_id FROM usage_event", |row| {
        row.get::<_, String>(0)
    });
    assert_eq!(ids.len(), 1);
    crate::ops::dispatch(
        state,
        crate::ops::OP_CHARGE_EXPLAIN,
        json!({"event_id":ids[0]}),
    )
    .unwrap()
}

fn recorded_mode(state: &SharedState) -> Option<String> {
    let modes = read_rows(state, "SELECT mode FROM broca_attempt_detail", |row| {
        row.get(0)
    });
    let [mode]: [_; 1] = modes.try_into().unwrap();
    mode
}

fn chatgpt_list_value(state: &SharedState, rates: &RateCatalog, at: i64) -> Value {
    use astrocyte_core::rate_era::{fetched, publish};
    use astrocyte_core::report::{valuation::ValuationMaintenance, SummaryMaintenance};

    let served_by_key: serde_json::Map<String, Value> = rates
        .facts()
        .into_iter()
        .map(|(key, value)| {
            let era = json!([{"from_ms":0,"until_ms":null,"state":"value","value":value}]);
            (key, era)
        })
        .collect();
    let history = serde_json::from_value(json!({
        "source":"fake", "provider_id":"openai", "model_id":"test-fast-only",
        "fact_prefix":"rate.", "eras":[], "served_by_key":served_by_key,
    }))
    .unwrap();
    state
        .with_conn(|conn| {
            publish(
                conn,
                &fetched(history, "openai", "test-fast-only", None).unwrap(),
                1,
            )
            .unwrap();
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
    let hour = at.div_euclid(3_600_000) * 3_600_000;
    let report = crate::ops::dispatch(
        state,
        crate::ops::OP_REPORT,
        json!({"grain":"range", "grouping":[], "timezone":"UTC",
               "from_ms":hour, "to_ms":hour + 3_600_000}),
    )
    .unwrap();
    report["totals"][0]["list_value"].clone()
}

fn drain_exact_chatgpt_attempt(name: &str, state: &SharedState, path: &Path) -> i64 {
    let body = chatgpt_attempt(name);
    let attempt: Value = serde_json::from_str(&body).unwrap();
    create_store(path, "chatgpt-attempt", 1);
    add_segment(path, 1, attempt["fact_id"].as_str().unwrap(), &body);
    drain(state, path);
    assert!(set_aside_rows(state).is_empty());
    assert_eq!(count(state, "broca_attempt_detail"), 1);
    attempt["sent_at_ms"].as_i64().unwrap()
}

#[test]
fn broca_attempt_unreported_speed_uses_requested_ultrafast_list_value_or_no_rate() {
    for (ultrafast, nanos, missing_tokens) in [(true, 24_000, 0), (false, 0, 3)] {
        let directory = TempDir::new().unwrap();
        let state = test_state();
        let at = drain_exact_chatgpt_attempt(
            AFTER_SERVED_TIER_CHANGE,
            &state,
            &directory.path().join("run-index.db"),
        );
        assert_eq!(recorded_mode(&state).as_deref(), Some("ultrafast"));
        let list = chatgpt_list_value(
            &state,
            &RateCatalog {
                fast: true,
                ultrafast,
                tiered: false,
            },
            at,
        );
        assert_eq!(list["nanos"], nanos);
        assert_eq!(list["unvalued"]["tokens"], missing_tokens);
        if !ultrafast {
            assert_eq!(list["unvalued"]["by_reason"]["no_rate"], 2);
        }
        assert_eq!(charge_explanation(&state)["mode_source"], "requested");
    }
}

#[test]
fn broca_attempt_reported_default_keeps_standard_list_value() {
    let directory = TempDir::new().unwrap();
    let state = test_state();
    let at = drain_exact_chatgpt_attempt(
        BEFORE_SERVED_TIER_CHANGE,
        &state,
        &directory.path().join("run-index.db"),
    );
    assert_eq!(recorded_mode(&state), None);
    let list = chatgpt_list_value(
        &state,
        &RateCatalog {
            fast: true,
            ultrafast: true,
            tiered: false,
        },
        at,
    );
    assert_eq!(list["nanos"], 3_000);
    assert_eq!(list["unvalued"]["tokens"], 0);
    let explain = charge_explanation(&state);
    assert!(explain.get("mode_source").is_none());
    assert!(explain.get("mode").is_none());
}

fn metered_chatgpt_attempt() -> Value {
    let mut attempt: Value =
        serde_json::from_str(&chatgpt_attempt(AFTER_SERVED_TIER_CHANGE)).unwrap();
    attempt["charge_basis"] = json!("metered_api");
    attempt
}

fn recorded_charge_nanos(state: &SharedState) -> Vec<i64> {
    read_rows(
        state,
        "SELECT charge_nanos FROM priced_charge ORDER BY role",
        |row| row.get(0),
    )
}

fn drain_chatgpt_mode_attempt(state: &SharedState, requested: &str, served: Option<&str>) -> i64 {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "pricing-mode-attempt", 1);
    let mut attempt = metered_chatgpt_attempt();
    attempt["requested_service_tier"] = json!(requested);
    if let Some(tier) = served {
        attempt["usage_by_model"][0]["served_service_tier"] = json!(tier);
    }
    let at = attempt["sent_at_ms"].as_i64().unwrap();
    append_values(&path, &[attempt]);
    assert_eq!(drain(state, &path).events_recorded, 1);
    at
}

fn assert_chatgpt_mode_charge(
    state: &SharedState,
    rate_suffix: &str,
    input: Option<i64>,
    output: Option<i64>,
) {
    let rows = read_rows(
        state,
        "SELECT role,json_extract(catalog_entry,'$.fact_key'),charge_nanos,unpriced_reason
         FROM priced_charge ORDER BY role",
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<String>>(3)?,
            ))
        },
    );
    assert_eq!(
        rows,
        [
            (
                "input".into(),
                format!("rate.input{rate_suffix}"),
                input,
                input.is_none().then(|| "no_rate".into())
            ),
            (
                "output".into(),
                format!("rate.output{rate_suffix}"),
                output,
                output.is_none().then(|| "no_rate".into())
            ),
        ]
    );
}

fn assert_requested_discount_charges_at_standard(mode: &str) {
    let state = test_state();
    drain_chatgpt_mode_attempt(&state, mode, None);
    price(&state, false, false);
    assert_chatgpt_mode_charge(&state, "", Some(2_000), Some(1_000));
    let explain = charge_explanation(&state);
    assert_eq!(explain["mode_source"], "requested");
    assert_eq!(explain["mode"], mode);
}

#[test]
fn broca_attempt_requested_discount_flex_charges_at_standard() {
    assert_requested_discount_charges_at_standard("flex");
}

#[test]
fn broca_attempt_requested_discount_spot_charges_at_standard() {
    assert_requested_discount_charges_at_standard("spot");
}

#[test]
fn broca_attempt_requested_discount_flex_list_value_uses_standard() {
    let state = test_state();
    let at = drain_chatgpt_mode_attempt(&state, "flex", None);
    let list = chatgpt_list_value(
        &state,
        &RateCatalog {
            fast: false,
            ultrafast: false,
            tiered: false,
        },
        at,
    );
    assert_eq!(list["nanos"], 3_000);
    assert_eq!(list["unvalued"]["tokens"], 0);
}

#[test]
fn broca_attempt_served_flex_charges_at_flex_even_when_requested_flex() {
    let state = test_state();
    drain_chatgpt_mode_attempt(&state, "flex", Some("flex"));
    price(&state, false, false);
    assert_chatgpt_mode_charge(&state, ".mode.flex", Some(1_000), Some(500));
    let explain = charge_explanation(&state);
    assert_eq!(explain["mode_source"], "served");
    assert_eq!(explain["mode"], "flex");
}

#[test]
fn broca_attempt_unreported_priority_stays_unpriced_without_a_priority_rate() {
    let state = test_state();
    drain_chatgpt_mode_attempt(&state, "priority", None);
    price(&state, false, false);
    assert_chatgpt_mode_charge(&state, ".mode.priority", None, None);
    let explain = charge_explanation(&state);
    assert_eq!(explain["mode_source"], "requested");
    assert_eq!(explain["mode"], "priority");
}

#[test]
fn broca_attempt_served_speed_and_tier_win_over_requested_ultrafast() {
    for (served_speed, served_tier) in [(None, "fast"), (Some("fast"), "default")] {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "served-fast-attempt", 1);
        let mut attempt = metered_chatgpt_attempt();
        attempt["usage_by_model"][0]["served_service_tier"] = json!(served_tier);
        if let Some(speed) = served_speed {
            attempt["served_speed"] = json!(speed);
        }
        append_values(&path, &[attempt]);
        let state = test_state();
        drain(&state, &path);
        price(&state, true, false);

        assert_eq!(recorded_mode(&state).as_deref(), Some("fast"));
        assert_eq!(recorded_charge_nanos(&state), [8_000, 4_000]);
        assert_eq!(charge_explanation(&state)["mode_source"], "served");
    }
}

#[test]
fn broca_attempt_legacy_unreported_speed_replays_without_repricing() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "legacy-unreported-speed", 1);
    let mut attempt = metered_chatgpt_attempt();
    attempt["requested_service_tier"] = json!("fast");
    let mut historical =
        crate::wire_map::map_attempt(serde_json::from_value(attempt.clone()).unwrap()).unwrap();
    // Older readers recorded no mode when the served speed was unreported.
    historical.calls[0].mode = None;
    let state = test_state();
    state
        .ordered_write(|tx| {
            astrocyte_core::broca::record_attempt_in_tx(tx, &historical, 100)
                .map_err(|error| format!("{error:?}"))?;
            Ok(((), true))
        })
        .unwrap();
    price(&state, true, false);
    assert_eq!(recorded_charge_nanos(&state), [2_000, 1_000]);

    append_values(&path, std::slice::from_ref(&attempt));
    assert_eq!(drain(&state, &path).quarantined_redeliveries, 0);
    assert_eq!(count(&state, "rejected_delivery"), 0);
    assert!(charge_explanation(&state).get("mode_source").is_none());

    // The historical exception does not forgive changes to producer facts.
    let store = Connection::open(&path).unwrap();
    let mut changed_request = attempt.clone();
    changed_request["requested_service_tier"] = json!("ultrafast");
    let mut changed_served = attempt.clone();
    changed_served["usage_by_model"][0]["served_service_tier"] = json!("default");
    attempt["usage_by_model"][0]["usage"]["input_tokens"] = json!(3);
    for changed in [changed_request, changed_served, attempt] {
        store
            .execute(
                "UPDATE export_facts SET segment_json=?1",
                [changed.to_string()],
            )
            .unwrap();
        store
            .execute("UPDATE export_meta SET source_epoch=source_epoch+1", [])
            .unwrap();
        assert_eq!(drain(&state, &path).quarantined_redeliveries, 1);
    }
    assert_eq!(count(&state, "rejected_delivery"), 3);
    price(&state, true, false);
    assert_eq!(recorded_mode(&state), None);
    assert_eq!(recorded_charge_nanos(&state), [2_000, 1_000]);
}

#[test]
fn broca_attempt_never_sent_records_unknown_usage_at_recorded_time() {
    let mut attempt = sample_rows(RETRIED)
        .into_iter()
        .find(|row| row["outcome"] == "connect_failed")
        .unwrap();
    assert_eq!(attempt["content_received"], false);
    assert!(attempt.get("usage_by_model").is_none());
    let recorded_at = attempt["recorded_at_ms"].as_i64().unwrap();
    assert!(attempt
        .as_object_mut()
        .unwrap()
        .remove("sent_at_ms")
        .is_some());

    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "never-sent", 1);
    append_values(&path, &[attempt]);
    let state = test_state();
    drain(&state, &path);
    let set_aside = set_aside_rows(&state);
    assert!(set_aside.is_empty(), "set aside: {set_aside:?}");
    assert_eq!(count(&state, "usage_event"), 1);
    assert_eq!(count(&state, "measurement"), 0);
    assert_eq!(
        read_rows(&state, "SELECT occurred_at_ms FROM usage_event", |row| row
            .get::<_, i64>(
            0
        )),
        [recorded_at]
    );
    price(&state, false, false);
    assert_eq!(count(&state, "priced_charge"), 0);
    assert_eq!(
        read_rows(
            &state,
            "SELECT COALESCE(SUM(charge_nanos), 0) FROM priced_charge",
            |row| row.get::<_, i64>(0)
        ),
        [0]
    );
}

#[test]
fn broca_attempt_vectors_match_sha256sums() {
    let directory = vector_dir();
    let checksums = std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap();
    let names: Vec<_> = checksums
        .lines()
        .map(|line| {
            let (expected, name) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(directory.join(name)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
            name
        })
        .collect();
    assert_eq!(names, [HANDOFF, LEGACY, POOLED, RETRIED, "README.md"]);
}

mod midrun {
    use super::*;
    use astrocyte_core::subscription::{
        set_subscription_in_tx, SetSubscriptionRequest, SubscriptionPeriod,
    };

    #[derive(serde::Deserialize)]
    struct ExportRow {
        export_seq: i64,
        fact_id: String,
        run_id: String,
        segment_json: String,
    }

    fn sample() -> Vec<ExportRow> {
        let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/vectors/broca-attempt-facts-midrun-v1");
        let checksums = std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap();
        assert_eq!(
            format!("{:x}", Sha256::digest(checksums.as_bytes())),
            "013fe2cb84614de0eadf64c3e7f0cc7be907c903b56d8d761a54edf1fc2f316f"
        );
        let entries: Vec<_> = checksums
            .lines()
            .map(|line| {
                let (digest, name) = line.split_once("  ").unwrap();
                let bytes = std::fs::read(directory.join(name)).unwrap();
                assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
                (name, bytes)
            })
            .collect();
        let [("README.md", _), ("export-facts.jsonl", facts)] = entries.as_slice() else {
            panic!("expected a README and an export in the checksum manifest");
        };
        let rows: Vec<ExportRow> = std::str::from_utf8(facts)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            rows.iter().map(|row| row.export_seq).collect::<Vec<_>>(),
            [1, 2, 3, 4, 5, 6, 7, 8, 9, 16]
        );
        rows
    }

    fn append_export(path: &Path, rows: &[ExportRow]) {
        let mut connection = Connection::open(path).unwrap();
        let tx = connection.transaction().unwrap();
        for row in rows {
            // Only the wrapper is decoded. The inner JSON is the original SQLite TEXT.
            tx.execute(
                "INSERT INTO export_facts (export_seq,fact_id,run_id,segment_json)
                 VALUES (?1,?2,?3,?4)",
                rusqlite::params![row.export_seq, row.fact_id, row.run_id, row.segment_json],
            )
            .unwrap();
        }
        tx.execute(
            "UPDATE export_meta SET high_water=?1",
            [rows.last().unwrap().export_seq],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    fn declare_plans(state: &SharedState) {
        // The capture uses subscription billing. Price against active plans for both
        // accounts and both serving providers without changing the producer bytes.
        state
            .ordered_write(|tx| {
                for (provider, account_ref) in [
                    ("stub", "acct-1"),
                    ("stub", "synthetic-account-two"),
                    ("anthropic", "synthetic-account-two"),
                ] {
                    set_subscription_in_tx(
                        tx,
                        &SetSubscriptionRequest {
                            account_ref: account_ref.into(),
                            provider: provider.into(),
                            plan_name: "replay-plan".into(),
                            recurring_cost_minor: 2_000,
                            currency: "USD".into(),
                            amount_exponent: 2,
                            period: SubscriptionPeriod::Month,
                            effective_from: 0,
                        },
                        None,
                    )
                    .map_err(|error| error.message())?;
                }
                Ok(((), true))
            })
            .unwrap();
    }

    fn ledger_rows(state: &SharedState, sql: &str) -> Vec<String> {
        read_rows(state, sql, |row| row.get(0))
    }

    fn assert_attempts(state: &SharedState, rows: &[ExportRow], phase: &str, ended: bool) {
        let actual = ledger_rows(
            state,
            "SELECT json_array(e.producer_ref,e.producer,e.provider,e.model,e.charge_basis,e.run_ref,
                              a.step_id,a.attempt,a.outcome,a.http_status,
                              (SELECT count(*) FROM measurement m WHERE m.event_key=e.event_key),
                              (SELECT count(*) FROM measurement m WHERE m.event_key=e.event_key
                               AND m.unit='token' AND m.quantity_exponent=0
                               AND (m.role,m.quantity_units) IN (('input',100),('output',20))),
                              (SELECT count(*) FROM priced_charge c WHERE c.event_key=e.event_key),
                              (SELECT count(*) FROM priced_charge c WHERE c.event_key=e.event_key
                               AND c.outcome='covered' AND c.charge_nanos=0 AND c.currency='USD'
                               AND c.supersedes IS NULL))
             FROM usage_event e LEFT JOIN broca_attempt_detail a USING (event_key)
             ORDER BY e.producer_ref",
        );
        let mut expected = Vec::new();
        for (index, step, attempt, outcome, status, provider, model, priced_roles) in [
            (0, 1, 0, "http_error", 503, "stub", "m", 0),
            (1, 1, 1, "complete", 200, "stub", "m", 2),
            (2, 2, 0, "sealed_in_flight", 200, "stub", "m", 0),
            (3, 2, 1, "complete", 200, "stub", "m", 2),
            (
                4,
                2,
                1,
                "complete",
                200,
                "anthropic",
                "synthetic-fallback-model",
                2,
            ),
            (
                5,
                3,
                0,
                "complete",
                200,
                "anthropic",
                "synthetic-fallback-model",
                2,
            ),
            (
                9,
                4,
                0,
                "cancelled",
                200,
                "anthropic",
                "synthetic-fallback-model",
                0,
            ),
        ] {
            if !ended && index == 9 {
                continue;
            }
            expected.push(
                json!([
                    format!("model_attempt:{}:0", rows[index].fact_id),
                    "broca",
                    provider,
                    model,
                    "subscription_included",
                    "r1",
                    step,
                    attempt,
                    outcome,
                    status,
                    priced_roles,
                    priced_roles,
                    priced_roles,
                    priced_roles
                ])
                .to_string(),
            );
        }
        expected.sort_unstable();
        assert_eq!(
            actual, expected,
            "{phase}: attempt events and per-call pricing"
        );

        let evidence = ledger_rows(
            state,
            "SELECT fact_id FROM broca_segment_evidence WHERE run_id='r1' ORDER BY fact_id",
        );
        let mut expected_evidence = Vec::new();
        if ended {
            expected_evidence.extend(rows[6..9].iter().map(|row| row.fact_id.clone()));
            expected_evidence.sort_unstable();
        }
        assert_eq!(
            evidence, expected_evidence,
            "{phase}: marked segment evidence"
        );
        let aside = set_aside_rows(state);
        assert!(
            aside.is_empty(),
            "{phase}: set-aside rows (including billing guard): {aside:?}"
        );
    }

    struct Ledger {
        events: Vec<String>,
        measurements: Vec<String>,
        charge_heads: Vec<String>,
    }

    fn ledger(state: &SharedState) -> Ledger {
        // Compare by stable event identity across stores. Local write timestamps
        // and surrogate keys may differ without changing the ledger.
        Ledger {
            events: ledger_rows(
                state,
                "SELECT json_array(event_id,producer,producer_lineage,producer_ref,prior_event_ref,
                                   harness,project_root,session,run_ref,flow_ref,runner,work_class,
                                   occurred_at_ms,emitted_at_ms,terminal_status,attempt_ordinal,
                                   vendor_request_id,provider,model,account_ref,resolved_credential,
                                   auth_selection,charge_basis,charge_basis_mapping_version,
                                   charge_basis_overrides,pricing_generation,currency,media_facts)
                 FROM usage_event ORDER BY event_id",
            ),
            measurements: ledger_rows(
                state,
                "SELECT json_array(e.event_id,m.role,m.unit,m.kind,m.source,
                                   m.quantity_units,m.quantity_exponent)
                 FROM measurement m JOIN usage_event e USING (event_key)
                 ORDER BY e.event_id,m.role,m.unit",
            ),
            charge_heads: ledger_rows(
                state,
                "SELECT json_array(e.event_id,c.role,c.unit,c.pricing_generation,c.outcome,
                                   c.charge_basis,c.basis_covered,c.currency,c.charge_nanos,
                                   c.unpriced_reason,c.rate_units,c.rate_exponent,c.floor_state,
                                   c.floor_units,c.catalog_source,c.resolved_at_ms,c.catalog_entry,c.origin)
                 FROM priced_charge c JOIN usage_event e USING (event_key)
                 WHERE NOT EXISTS (SELECT 1 FROM priced_charge child WHERE child.supersedes=c.charge_key)
                 ORDER BY e.event_id,c.role,c.unit",
            ),
        }
    }

    fn replay(rows: &[ExportRow], mid_run: bool) -> Ledger {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "midrun-attempt-vectors", 1);
        let state = test_state();
        declare_plans(&state);
        let reader = source(&path);
        let drain = |ordinal, phase| {
            let result = drain_once(&state, &reader, BROCA_SOURCE_KEY, PAGE_LIMIT, 3000).unwrap();
            assert_eq!(
                result.consumed_ordinal,
                Some(ordinal),
                "{phase}: export cursor"
            );
            assert_eq!(result.quarantined_redeliveries, 0, "{phase}: redeliveries");
            crate::refresher::price_unpriced_events(&state, 4000, &AtomicBool::new(false)).unwrap();
        };

        let phase = if mid_run {
            append_export(&path, &rows[..6]);
            drain(6, "mid-run first drain");
            assert_attempts(&state, rows, "mid-run first drain", false);
            append_export(&path, &rows[6..]);
            "mid-run final drain"
        } else {
            append_export(&path, rows);
            "run-end drain"
        };
        drain(16, phase);
        assert_attempts(&state, rows, phase, true);
        ledger(&state)
    }

    #[test]
    fn broca_midrun_attempt_replay_matches_run_end_billing() {
        let rows = sample();
        let midrun = replay(&rows, true);
        let run_end = replay(&rows, false);
        assert_eq!(midrun.events, run_end.events, "usage events");
        assert_eq!(midrun.measurements, run_end.measurements, "measurements");
        assert_eq!(midrun.charge_heads, run_end.charge_heads, "charge heads");
    }
}

/// A total whose calls never arrived leaves spending out. Nobody reads the
/// comparison's tables, so the log has to say it, and only once.
#[test]
fn a_total_that_differs_from_its_calls_is_logged_once() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "attempt-vectors", 1);
    for (seq, row) in (1..).zip(sample_rows(HANDOFF)) {
        if row["kind"] != "model_attempt" {
            let fact_id = row["fact_id"].as_str().unwrap().to_owned();
            add_segment(&path, seq, &fact_id, &row.to_string());
        }
    }
    let state = test_state();
    drain(&state, &path);
    let (_listener, problems) = crate::test_support::listen_to_problems();
    for _ in 0..2 {
        check_segments(&state, 3_603_001);
        let problems = problems.lock().unwrap();
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(problems[0].contains("total differs from the sum of its calls"));
    }
}

#[test]
fn broca_attempt_vectors_bill_attempts_without_double_billing() {
    // These are separate captures. Two deliberately reuse the same run and segment id.
    for (name, calls, totals) in [
        (RETRIED, 5, (60, 6, None, None)),
        (HANDOFF, 2, (6, 31_411, Some(40_136), Some(4))),
        (LEGACY, 1, (10, 2, None, None)),
        (POOLED, 2, (21, 700, Some(80_000), Some(6_000))),
    ] {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        load_vectors(name, &path);
        let state = test_state();
        drain(&state, &path);

        assert_eq!(count(&state, "usage_event"), calls, "{name}");
        assert!(set_aside_rows(&state).is_empty(), "{name}");
        // Each whole attempt is a step of the chat's history. The two calls of
        // a handed-on attempt and the sum of an older run are none.
        let history = crate::ops::dispatch(
            &state,
            crate::ops::OP_CACHE_STEPS,
            json!({"harness":"broca","session":"session"}),
        )
        .unwrap();
        let steps = history["steps"].as_array().unwrap().len();
        let whole_attempts = if [HANDOFF, LEGACY].contains(&name) {
            0
        } else {
            calls
        };
        assert_eq!(i64::try_from(steps).unwrap(), whole_attempts, "{name}");
        assert_eq!(count(&state, "step_feed"), 0, "{name}");
        let actual = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT SUM(CASE WHEN role='input' THEN quantity_units END),
                            SUM(CASE WHEN role='output' THEN quantity_units END),
                            SUM(CASE WHEN role='cache_read' THEN quantity_units END),
                            SUM(CASE WHEN role='cache_write' THEN quantity_units END)
                       FROM measurement",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(totals, actual, "{name}");
        assert_eq!(
            check_segments(&state, 3_603_001),
            if name == LEGACY {
                0
            } else if name == POOLED {
                1
            } else {
                2
            }
        );
        assert_eq!(
            coverage(&state)["broca_segment_usage_mismatches"],
            0,
            "{name}"
        );
        price(&state, false, false);
        match name {
            RETRIED => {
                let unknowns = read_rows(&state,
                    "SELECT a.attempt_id,a.outcome,a.content_received,
                            (SELECT count(*) FROM measurement m WHERE m.event_key=a.event_key),
                            (SELECT count(*) FROM priced_charge p WHERE p.event_key=a.event_key)
                     FROM broca_attempt_detail a WHERE a.segment_fact_id IS NULL ORDER BY a.step_id",
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, bool>(2)?, r.get::<_, i64>(3)?, r.get::<_, i64>(4)?)));
                assert_eq!(
                    unknowns,
                    [
                        ("att_20".into(), "chunk_error".into(), true, 0, 0),
                        ("att_90".into(), "connect_failed".into(), false, 0, 0)
                    ]
                );
                assert_eq!(
                    read_rows(&state, "SELECT SUM(charge_nanos) FROM priced_charge", |r| r
                        .get::<_, i64>(0)),
                    [66_000]
                );
            }
            HANDOFF => {
                assert_eq!(read_rows(&state,
                    "SELECT a.share_index,a.attempt_id,e.model,e.occurred_at_ms FROM broca_attempt_detail a
                     JOIN usage_event e USING(event_key) ORDER BY a.share_index",
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, i64>(3)?))),
                    [(0,"att_15".into(),"claude-opus-5-5".into(),1015), (1,"att_15".into(),"claude-sonnet-5".into(),1015)]);
            }
            LEGACY => {
                assert_eq!(count(&state, "broca_segment_evidence"), 0);
                assert_eq!(count(&state, "broca_attempt_detail"), 0);
                assert_eq!(
                    read_rows(&state, "SELECT SUM(charge_nanos) FROM priced_charge", |r| r
                        .get::<_, i64>(0)),
                    [12_000]
                );
            }
            _ => {}
        }
    }
}

/// Model Runner's saved-admission replay (`tests/vectors/broca-spending-replay-v1`,
/// from Model Runner's own billing projection, two independent sessions). A
/// turn paused before an account was chosen writes two empty `unknown`
/// segments (configuration, then the account freeze), one metered segment and
/// one `model_attempt` on the selected key. All three segments are marked
/// `usage_in_attempts`, so the attempt is the only call and the only charge.
#[test]
fn broca_saved_admission_segments_add_no_calls_or_charges() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/broca-spending-replay-v1");
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    for line in sums.lines() {
        let (hash, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(dir.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash, "{name}");
    }
    // One input and one output token at the fake catalog's $1 per million
    // tokens, eight times that for Ultrafast.
    for (name, ultrafast, nanos) in [
        ("projection-standard.jsonl", false, 2_000),
        ("projection-ultrafast.jsonl", true, 16_000),
    ] {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "saved-admission", 1);
        let lines = std::fs::read_to_string(dir.join(name)).unwrap();
        for (index, line) in lines.lines().enumerate() {
            let payload: Value = serde_json::from_str(line).unwrap();
            add_segment(
                &path,
                i64::try_from(index + 1).unwrap(),
                payload["fact_id"].as_str().unwrap(),
                line,
            );
        }
        let state = test_state();
        drain(&state, &path);

        assert!(set_aside_rows(&state).is_empty(), "{name}");
        assert_eq!(count(&state, "usage_event"), 1, "{name}");
        assert_eq!(
            read_rows(
                &state,
                "SELECT role,quantity_units FROM measurement ORDER BY role",
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
            ),
            [("input".to_string(), 1), ("output".to_string(), 1)],
            "{name}"
        );
        check_segments(&state, 1_797_470_000_000);
        assert_eq!(
            coverage(&state)["broca_segment_usage_mismatches"],
            0,
            "{name}"
        );

        let catalog = CatalogClient::connect(Arc::new(RateCatalog {
            fast: false,
            ultrafast,
            tiered: false,
        }))
        .unwrap();
        state.install_catalog(Some(catalog)).unwrap();
        crate::refresher::price_unpriced_events(&state, 4000, &AtomicBool::new(false)).unwrap();
        assert_eq!(
            read_rows(
                &state,
                "SELECT COUNT(DISTINCT event_key),SUM(charge_nanos) FROM priced_charge",
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?))
            ),
            [(1, nanos)],
            "{name}"
        );
    }
}

/// Model Runner's usage facts written without `charge_basis`,
/// `charge_basis_mapping_version` or `charge_basis_overrides`
/// (`tests/vectors/broca-usage-facts-no-basis-v1.1`: the exact `segment_json`
/// bytes Model Runner's own writers store, synthetic identities only). The
/// Tracker decides each call's charge basis itself: the vault's answer for the
/// paying credential first, else the Model Catalog's (provider, sign-in
/// method) fact. Each file is replayed through the store drain and the
/// pricing pass; the billed segment and its attempt are replayed in both
/// reading orders.
#[test]
fn broca_usage_facts_without_charge_basis_are_decided_by_the_tracker() {
    use astrocyte_core::{
        charge_basis::{VaultBasis, VaultBasisSource},
        fact::ChargeBasis,
    };
    const BILLED_SEGMENT: &str = "billed.segment.json";
    const BILLED_ATTEMPT: &str = "billed.model_attempt.json";
    const UNMEASURED: &str = "unmeasured.model_attempt.json";
    const PRESELECTION: &str = "preselection.segment.json";
    const WARM: &str = "warm.segment.json";
    const SYSTEM_ONE: &str = "system_one.paid.json";

    let dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/broca-usage-facts-no-basis-v1.1");
    let sums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(sums.as_bytes())),
        "4be4808750101ca4c410d2000624de5ce13a9b3c4ec1d9e88a879600a35d4150"
    );
    let names: Vec<_> = sums
        .lines()
        .map(|line| {
            let (hash, name) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(dir.join(name)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash, "{name}");
            name
        })
        .collect();
    assert_eq!(
        names,
        [
            BILLED_ATTEMPT,
            BILLED_SEGMENT,
            "manifest.json",
            PRESELECTION,
            SYSTEM_ONE,
            UNMEASURED,
            WARM
        ]
    );

    // The catalog knows one sign-in method fact: a Typesafe API key is
    // metered. No plan fact applies to any of these calls.
    let mut catalog: Value = serde_json::from_str(include_str!(
        "../../../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
    ))
    .unwrap();
    catalog["charge_basis"] = json!([{
        "auth_method":"apikey", "basis":"metered_api", "provider_id":"typesafe",
        "established_at_ms":1_700_000_000_000_i64,
        "source":{"quote":"Synthetic: each token is billed.", "ref":"https://example.invalid/metered"}
    }]);
    catalog["plan_charge_basis"] = json!([]);
    let catalog: fusiform_protocol::PlanPricesResponse = serde_json::from_value(catalog).unwrap();

    let replay = |files: &[&str]| {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "usage-facts-no-basis", 1);
        for (index, name) in files.iter().enumerate() {
            let body = std::fs::read_to_string(dir.join(name)).unwrap();
            let fact: Value = serde_json::from_str(&body).unwrap();
            for member in [
                "charge_basis",
                "charge_basis_mapping_version",
                "charge_basis_overrides",
            ] {
                assert!(fact.get(member).is_none(), "{name} carries {member}");
            }
            add_segment(
                &path,
                i64::try_from(index + 1).unwrap(),
                fact["fact_id"].as_str().unwrap(),
                &body,
            );
        }
        let state = test_state();
        // The vault's answer for the credential that paid Model Runner's calls.
        state.replace_vault_charge_bases(
            [(
                "vault-credential-synthetic-1".into(),
                VaultBasis {
                    basis: ChargeBasis::MeteredApi,
                    source: Some(VaultBasisSource::Method),
                },
            )]
            .into(),
        );
        state
            .refresh_charge_basis(&ChargeBasisCatalog(catalog.clone()), 1)
            .unwrap();
        drain(&state, &path);
        assert!(set_aside_rows(&state).is_empty(), "{files:?}");
        assert_eq!(count(&state, "rejected_delivery"), 0, "{files:?}");
        price(&state, false, false);
        state
    };
    // Each call with its decided basis, the decision's source, and its
    // measurement and charge counts and total.
    type Call = (String, String, Option<String>, i64, i64, Option<i64>);
    let calls = |state: &SharedState| -> Vec<Call> {
        read_rows(
            state,
            "SELECT e.producer_ref,e.charge_basis,d.source,
                    (SELECT count(*) FROM measurement m WHERE m.event_key=e.event_key),
                    (SELECT count(*) FROM priced_charge p WHERE p.event_key=e.event_key),
                    (SELECT SUM(p.charge_nanos) FROM priced_charge p WHERE p.event_key=e.event_key)
               FROM usage_event e LEFT JOIN charge_basis_decision d USING(event_key)
              ORDER BY e.event_key",
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
    };
    let fact_id = |name: &str| -> String {
        let fact: Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join(name)).unwrap()).unwrap();
        fact["fact_id"].as_str().unwrap().to_owned()
    };
    let vault_call = |producer_ref: String, measured: i64, nanos: Option<i64>| -> Call {
        (
            producer_ref,
            "metered_api".into(),
            Some("vault:method".into()),
            measured,
            measured,
            nanos,
        )
    };

    // The billed set: the attempt is the one call and the one set of charges,
    // whichever of the two facts is read first. The segment is kept as
    // evidence for the attempt's usage and never priced. At the fake
    // catalog's $1 per million tokens, 1,200 input and 340 output tokens
    // cost 1,540,000 nanodollars.
    let segment = fact_id(BILLED_SEGMENT);
    let attempt = fact_id(BILLED_ATTEMPT);
    for order in [
        [BILLED_SEGMENT, BILLED_ATTEMPT],
        [BILLED_ATTEMPT, BILLED_SEGMENT],
    ] {
        let state = replay(&order);
        assert_eq!(
            calls(&state),
            [vault_call(
                format!("model_attempt:{attempt}:0"),
                2,
                Some(1_540_000)
            )],
            "{order:?}"
        );
        assert_eq!(
            read_rows(
                &state,
                "SELECT fact_id,share_index,segment_fact_id FROM broca_attempt_detail",
                |r| Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, Option<String>>(2)?
                ))
            ),
            [(attempt.clone(), 0, Some(segment.clone()))],
            "{order:?}"
        );
        assert_eq!(
            read_rows(
                &state,
                "SELECT e.fact_id,e.run_id,m.role,m.unit,m.quantity_units
                   FROM broca_segment_evidence e JOIN broca_segment_measurement m USING(segment_key)
                  ORDER BY m.role",
                |r| Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, Option<i64>>(4)?
                ))
            ),
            ["input", "output"].map(|role| (
                segment.clone(),
                "billed".to_string(),
                role.to_string(),
                "token".to_string(),
                Some(if role == "input" { 1200 } else { 340 })
            )),
            "{order:?}"
        );
        // The drain records at 3,000 ms, so the segment is checked an hour later.
        assert_eq!(check_segments(&state, 3_603_001), 1, "{order:?}");
        assert_eq!(
            coverage(&state)["broca_segment_usage_mismatches"],
            0,
            "{order:?}"
        );
    }

    // A request that got no answer has unknown usage: a call with no
    // measurements, which is never priced at zero.
    let state = replay(&[UNMEASURED]);
    assert_eq!(
        calls(&state),
        [vault_call(
            format!("model_attempt:{}:0", fact_id(UNMEASURED)),
            0,
            None
        )]
    );
    assert_eq!(count(&state, "priced_charge"), 0);

    // A cache warm is one call priced from its own usage: 4 input, 900 cache
    // read and 1 output token.
    let state = replay(&[WARM]);
    assert_eq!(calls(&state), [vault_call(fact_id(WARM), 3, Some(905_000))]);

    // A paid System One item names its key only by `auth_selection`, so its
    // basis comes from the catalog's Typesafe API key fact: 100 input and 3
    // output tokens.
    let state = replay(&[SYSTEM_ONE]);
    assert_eq!(
        calls(&state),
        [(
            fact_id(SYSTEM_ONE),
            "metered_api".into(),
            Some("catalog:pair".into()),
            2,
            2,
            Some(103_000)
        )]
    );
    assert_eq!(
        read_rows(
            &state,
            "SELECT e.auth_selection,e.resolved_credential,d.sign_in_method
               FROM usage_event e JOIN charge_basis_decision d USING(event_key)",
            |r| Ok((
                r.get::<_, Option<String>>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, String>(2)?
            ))
        ),
        [(
            Some("apikey:typesafe:synthetic".to_string()),
            None,
            "apikey".to_string()
        )]
    );

    // The span before an account was chosen reached no provider. It is marked
    // `usage_in_attempts` with no attempt sharing it, like the preselection
    // segments in `tests/vectors/broca-spending-replay-v1`, so it is kept as
    // evidence with no usage and adds no call and no charge.
    let state = replay(&[PRESELECTION]);
    let recorded = calls(&state);
    assert!(recorded.is_empty(), "{recorded:?}");
    assert_eq!(count(&state, "priced_charge"), 0);
    assert_eq!(
        read_rows(
            &state,
            "SELECT fact_id,run_id,
                    (SELECT count(*) FROM broca_segment_measurement m
                      WHERE m.segment_key=e.segment_key)
               FROM broca_segment_evidence e",
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?
            ))
        ),
        [(fact_id(PRESELECTION), "preselected".to_string(), 0)]
    );
}

/// Broca's fast run on a route that serves fast as its own model
/// (`tests/vectors/broca-speed-twin-1123`, from broca's attempt serializer).
/// The attempt names the base row with `served_speed: fast` and no served
/// tier, and prices only at that row's fast rates. The sample's charge basis
/// is `unknown` because broca's test resolver maps no Kimi key; it is set to
/// `metered_api` here so the pricing pass runs.
#[test]
fn broca_speed_twin_attempt_prices_the_base_row_at_its_fast_rate() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/broca-speed-twin-1123");
    let bytes = std::fs::read(dir.join("speed-twin-served-fast.jsonl")).unwrap();
    let checksums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    let hash = format!("{:x}", Sha256::digest(&bytes));
    assert!(checksums
        .lines()
        .any(|line| line == format!("{hash}  speed-twin-served-fast.jsonl")));
    for fast_rates in [false, true] {
        let mut rows: Vec<Value> = std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for row in &mut rows {
            row["charge_basis"] = json!("metered_api");
        }
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "speed-twin", 1);
        append_values(&path, &rows);
        let state = test_state();
        drain(&state, &path);
        price(&state, fast_rates, false);
        let priced = read_rows(
            &state,
            "SELECT e.provider,e.model,a.mode,a.served_service_tier,p.role,p.unpriced_reason,
                    p.charge_nanos,json_extract(p.catalog_entry,'$.fact_key')
             FROM priced_charge p JOIN usage_event e USING(event_key)
             JOIN broca_attempt_detail a USING(event_key) ORDER BY p.role",
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, Option<i64>>(6)?,
                    r.get::<_, Option<String>>(7)?,
                ))
            },
        );
        // $4 per million fast: 30 input tokens cost 120,000 nanodollars and
        // 120 output tokens 480,000. With no fast rate the call stays unpriced.
        let charge = |role: &str, nanos: i64| {
            (
                "kimi-code-plan-global".to_string(),
                "k3.1-pro".to_string(),
                "fast".to_string(),
                None,
                role.to_string(),
                (!fast_rates).then(|| "no_rate".to_string()),
                fast_rates.then_some(nanos),
                Some(format!("rate.{role}.mode.fast")),
            )
        };
        assert_eq!(
            priced,
            [charge("input", 120_000), charge("output", 480_000)],
            "fast rates served: {fast_rates}"
        );
        // The run total is covered by its attempt, so it is not priced again.
        assert_eq!(count(&state, "priced_charge"), 2);
    }
}

#[test]
fn charge_basis_model_runner_attempts_each_record_one_decision() {
    use astrocyte_core::{
        charge_basis::{VaultBasis, VaultBasisSource},
        fact::ChargeBasis,
    };

    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    load_vectors(POOLED, &path);
    let state = test_state();
    state.replace_vault_charge_bases(
        [(
            "apikey:anthropic-pool-key-2".into(),
            VaultBasis {
                basis: ChargeBasis::SubscriptionIncluded,
                source: Some(VaultBasisSource::Method),
            },
        )]
        .into(),
    );
    drain(&state, &path);
    drain(&state, &path);
    let decided = json!({
        "producer":"broca", "provider":"anthropic", "sign_in_method":"apikey",
        "producer_basis":"metered_api", "decided_basis":"subscription_included",
        "source":"vault:method"
    });
    assert_eq!(
        crate::state::charge_basis_decisions(&state),
        json!([decided, decided])
    );
    assert_eq!(
        read_rows(
            &state,
            "SELECT charge_basis FROM usage_event ORDER BY event_key",
            |row| row.get::<_, String>(0)
        ),
        ["subscription_included", "subscription_included"]
    );
}

struct ChargeBasisCatalog(fusiform_protocol::PlanPricesResponse);

impl astrocyte_core::multiplier::PlanPriceSource for ChargeBasisCatalog {
    fn plan_prices(
        &self,
        _: fusiform_protocol::PlanPricesRequest,
    ) -> Result<fusiform_protocol::PlanPricesResponse, CatalogCallError> {
        Ok(self.0.clone())
    }
}

#[test]
fn charge_basis_model_runner_attempt_without_producer_basis_prices_as_covered() {
    use astrocyte_core::{
        charge_basis::{VaultBasis, VaultBasisSource},
        fact::ChargeBasis,
    };

    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "no-producer-basis", 1);
    let mut rows = sample_rows(POOLED);
    for row in rows.iter_mut().filter(|row| row["kind"] == "model_attempt") {
        assert!(row
            .as_object_mut()
            .unwrap()
            .remove("charge_basis")
            .is_some());
    }
    append_values(&path, &rows);
    let state = test_state();
    state.replace_vault_charge_bases(
        [(
            "apikey:anthropic-pool-key-2".into(),
            VaultBasis {
                basis: ChargeBasis::SubscriptionIncluded,
                source: Some(VaultBasisSource::Override),
            },
        )]
        .into(),
    );
    crate::ops::dispatch(
        &state,
        crate::ops::OP_SUBSCRIPTION_SET,
        json!({
            "account_ref":"acct2", "provider":"anthropic", "plan_name":"plan",
            "recurring_cost_minor":100, "currency":"USD", "amount_exponent":2,
            "period":"month", "effective_from":1
        }),
    )
    .unwrap();
    assert_eq!(drain(&state, &path).events_recorded, 2);
    price(&state, false, false);

    assert_eq!(
        read_rows(
            &state,
            "SELECT d.producer_basis,e.charge_basis,d.source FROM usage_event e
         JOIN charge_basis_decision d USING(event_key) ORDER BY e.event_key",
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?
            ))
        ),
        vec![
            (
                "unknown".into(),
                "subscription_included".into(),
                "vault:override".into()
            );
            2
        ]
    );
    assert!(count(&state, "measurement") > 0);
    assert_eq!(
        count(
            &state,
            "priced_charge WHERE outcome='covered' AND charge_nanos=0"
        ),
        count(&state, "measurement")
    );
}

#[test]
fn charge_basis_model_runner_uses_producer_only_until_catalog_facts_are_loaded() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "no-catalog", 1);
    let mut fact = sample_rows(LEGACY).pop().unwrap();
    append_values(&path, &[fact.clone()]);
    let state = crate::state::leased_test_state(&directory);
    assert!(state.charge_basis_cache().snapshot().is_none());
    assert_eq!(drain(&state, &path).events_recorded, 1);
    price(&state, false, false);

    let mut reply: fusiform_protocol::PlanPricesResponse = serde_json::from_str(include_str!(
        "../../../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
    ))
    .unwrap();
    reply.charge_basis.clear();
    reply.plan_charge_basis.clear();
    state
        .refresh_charge_basis(&ChargeBasisCatalog(reply), 1)
        .unwrap();
    drop(state);
    let state = crate::state::leased_test_state(&directory);
    fact["fact_id"] = json!("second-call");
    add_segment(&path, 2, "second-call", &fact.to_string());
    assert_eq!(drain(&state, &path).events_recorded, 1);
    price(&state, false, false);

    let rows = read_rows(
        &state,
        "SELECT e.charge_basis,d.producer_basis,d.decided_basis,d.source,
                (SELECT SUM(charge_nanos) FROM priced_charge p WHERE p.event_key=e.event_key)
         FROM usage_event e JOIN charge_basis_decision d USING(event_key) ORDER BY e.event_key",
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<i64>>(4)?,
            ))
        },
    );
    assert_eq!(
        rows,
        [
            (
                "metered_api".into(),
                "metered_api".into(),
                "metered_api".into(),
                "producer".into(),
                Some(12_000)
            ),
            (
                "unknown".into(),
                "metered_api".into(),
                "unknown".into(),
                "none".into(),
                None
            ),
        ]
    );
}

#[test]
fn charge_basis_model_runner_plan_prices_unknown_as_covered_and_replays_producer_basis() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "plan-basis", 1);
    let state = test_state();
    let mut reply: Value = serde_json::from_str(include_str!(
        "../../../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
    ))
    .unwrap();
    let at = reply["resolved_at_ms"].as_i64().unwrap();
    let mut fact = sample_rows(LEGACY).pop().unwrap();
    fact["occurred_at_ms"] = json!(at);
    fact["auth_selection"] = json!("oauth:anthropic:plan-login");
    fact["charge_basis"] = json!("unknown");
    append_values(&path, &[fact.clone()]);
    state.ordered_write(|tx| {
        tx.execute_batch(
            "INSERT INTO vault_plan_history(credential_id,provider,plan_tier,plan_key,source,effective_from_ms,observed_at_ms)
               VALUES ('oauth:anthropic:plan-login','anthropic','pro','anthropic/pro','detected',1,1);
             INSERT INTO credential_subscription(credential_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,operator)
               VALUES ('oauth:anthropic:plan-login','anthropic','pro',2000,'USD',2,'month',1,NULL);",
        ).map_err(|error| error.to_string())?;
        Ok(((), true))
    }).unwrap();
    let refresh = |reply, version| {
        let catalog = ChargeBasisCatalog(serde_json::from_value(reply).unwrap());
        state.refresh_charge_basis(&catalog, version).unwrap();
    };
    refresh(reply.clone(), 1);
    assert_eq!(drain(&state, &path).events_recorded, 1);
    price(&state, false, false);

    let charges = || {
        read_rows(
            &state,
            "SELECT outcome,charge_nanos FROM priced_charge ORDER BY charge_key",
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?)),
        )
    };
    let before = charges();
    assert_eq!(
        before,
        [("covered".into(), Some(0)), ("covered".into(), Some(0))]
    );
    let decisions = || crate::state::charge_basis_decisions(&state);
    let original_decision = json!([{
        "producer":"broca", "provider":"anthropic", "sign_in_method":"oauth",
        "producer_basis":"unknown", "decided_basis":"subscription_included",
        "source":"catalog:plan:anthropic/pro"
    }]);
    assert_eq!(decisions(), original_decision);

    reply["plan_charge_basis"][0]["basis"] = json!("metered_api");
    refresh(reply, 2);
    let snapshot = state.charge_basis_cache().snapshot().unwrap();
    assert_eq!(
        snapshot.1.plan_at("anthropic", "pro", at),
        Some(astrocyte_core::fact::ChargeBasis::MeteredApi)
    );
    let store = Connection::open(&path).unwrap();
    let replay = || {
        store
            .execute("UPDATE export_meta SET source_epoch=source_epoch+1", [])
            .unwrap();
        drain(&state, &path)
    };
    assert_eq!(replay().quarantined_redeliveries, 0);
    assert_eq!(count(&state, "rejected_delivery"), 0);

    // The new producer value matches the stored pricing basis, not what it originally sent.
    fact["charge_basis"] = json!("subscription_included");
    store
        .execute(
            "UPDATE export_facts SET segment_json=?1 WHERE export_seq=1",
            [fact.to_string()],
        )
        .unwrap();
    assert_eq!(replay().quarantined_redeliveries, 1);
    assert_eq!(count(&state, "rejected_delivery"), 1);
    assert_eq!(count(&state, "usage_event"), 1);
    assert_eq!(decisions(), original_decision);
    assert_eq!(charges(), before);
}

#[test]
fn charge_basis_model_runner_go_uses_the_resolved_vault_credential_without_catalog() {
    use astrocyte_core::{
        charge_basis::{VaultBasis, VaultBasisSource},
        fact::ChargeBasis,
    };

    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "go-basis", 1);
    let mut fact = sample_rows(LEGACY).pop().unwrap();
    fact["provider"] = json!("opencode-go");
    fact["auth_selection"] = json!("gateway:fixture:route");
    fact["resolved_credential_id"] = json!("apikey:opencode-go:login");
    append_values(&path, &[fact]);
    let state = test_state();
    state.replace_vault_charge_bases(
        [
            (
                "gateway:fixture:route".into(),
                VaultBasis {
                    basis: ChargeBasis::MeteredApi,
                    source: Some(VaultBasisSource::Method),
                },
            ),
            (
                "apikey:opencode-go:login".into(),
                VaultBasis {
                    basis: ChargeBasis::SubscriptionIncluded,
                    source: Some(VaultBasisSource::Override),
                },
            ),
        ]
        .into(),
    );
    assert!(state.charge_basis_cache().snapshot().is_none());
    assert_eq!(drain(&state, &path).events_recorded, 1);
    let rows = read_rows(&state, "SELECT charge_basis FROM usage_event", |r| {
        r.get::<_, String>(0)
    });
    assert_eq!(rows, ["subscription_included"]);
    assert_eq!(
        crate::state::charge_basis_decisions(&state),
        json!([{
            "producer":"broca", "provider":"opencode-go", "sign_in_method":"apikey",
            "producer_basis":"metered_api", "decided_basis":"subscription_included",
            "source":"vault:override"
        }])
    );
}

#[test]
fn charge_basis_model_runner_keeps_producer_basis_without_sign_in_method() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "no-sign-in", 1);
    let mut fact = sample_rows(LEGACY).pop().unwrap();
    fact.as_object_mut().unwrap().remove("auth_selection");
    append_values(&path, &[fact]);
    let state = test_state();
    assert_eq!(drain(&state, &path).events_recorded, 1);
    price(&state, false, false);
    assert_eq!(
        read_rows(
            &state,
            "SELECT charge_basis,outcome,charge_nanos FROM priced_charge ORDER BY role",
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?
            ))
        ),
        [
            ("metered_api".into(), "priced".into(), 10_000),
            ("metered_api".into(), "priced".into(), 2_000)
        ]
    );
}

#[test]
fn broca_attempt_fast_mode_uses_only_fast_rates_and_retains_payer_and_split() {
    for fast_rates in [false, true] {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        load_vectors(POOLED, &path);
        let state = test_state();
        drain(&state, &path);
        price(&state, fast_rates, false);

        let paying = read_rows(&state,
            "SELECT DISTINCT e.auth_selection,e.resolved_credential,e.account_ref,a.served_account_ref,
                    a.requested_service_tier FROM usage_event e JOIN broca_attempt_detail a USING(event_key)",
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?, r.get::<_, String>(3)?, r.get::<_, String>(4)?)));
        assert_eq!(
            paying,
            [(
                "apikey:anthropic".into(),
                "apikey:anthropic-pool-key-2".into(),
                "acct2".into(),
                "acct2".into(),
                "fast".into()
            )]
        );
        assert_eq!(read_rows(&state,
            "SELECT a.step_id,m.unit,m.quantity_units FROM broca_attempt_detail a
             JOIN measurement m USING(event_key) WHERE m.role='cache_write' ORDER BY a.step_id,m.unit",
             |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?))),
            [(1,"token_cache_1h".into(),2000), (1,"token_cache_5m".into(),1000),
             (2,"token_cache_1h".into(),2000), (2,"token_cache_5m".into(),1000)]);

        let priced = read_rows(
            &state,
            "SELECT a.mode,a.served_service_tier,p.unpriced_reason,p.charge_nanos,
                    json_extract(p.catalog_entry,'$.fact_key'),p.resolved_at_ms
             FROM priced_charge p JOIN broca_attempt_detail a USING(event_key)
             WHERE p.role='input' ORDER BY a.step_id",
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            },
        );
        assert_eq!(
            priced,
            [
                if fast_rates {
                    (
                        "fast".into(),
                        "priority".into(),
                        None,
                        Some(48_000),
                        Some("rate.input.mode.fast".into()),
                        1020,
                    )
                } else {
                    (
                        "fast".into(),
                        "priority".into(),
                        Some("no_rate".into()),
                        None,
                        Some("rate.input.mode.fast".into()),
                        1020,
                    )
                },
                (
                    "standard".into(),
                    "standard".into(),
                    None,
                    Some(9_000),
                    Some("rate.input".into()),
                    1040
                ),
            ]
        );
        assert_eq!(
            count(&state, "priced_charge WHERE outcome='priced'"),
            if fast_rates { 10 } else { 5 }
        );
    }
}

#[test]
fn broca_attempt_same_model_shares_price_on_individual_prompt_sizes() {
    // Two shares of one attempt have 160 tokens together, but each is below the
    // threshold of 100. The third share is above it and pays the tier's rate.
    let mut rows = sample_rows(POOLED);
    rows[0]["usage"] = json!({"input_tokens":261});
    let share = |input| {
        json!({"provider":"anthropic", "model":"claude",
        "usage":{"input_tokens":input}, "segment_fact_id":rows[0]["fact_id"]})
    };
    let (under, over) = (json!([share(70), share(90)]), json!([share(101)]));
    rows[1]["usage_by_model"] = under;
    rows[1]["outcome"] = json!("a_new_outcome");
    rows[2]["usage_by_model"] = over;
    for row in &mut rows[1..] {
        row.as_object_mut().unwrap().remove("served_speed");
        row["requested_service_tier"] = json!("standard");
    }

    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "tiered-requests", 1);
    append_values(&path, &rows);
    let state = test_state();
    drain(&state, &path);
    price(&state, false, true);

    assert!(set_aside_rows(&state).is_empty());
    assert_eq!(coverage(&state)["broca_segment_usage_mismatches"], 0);
    assert_eq!(read_rows(&state,
        "SELECT a.attempt_id,a.outcome,a.share_index,e.model,m.quantity_units,p.charge_nanos,p.unpriced_reason
         FROM broca_attempt_detail a JOIN usage_event e USING(event_key) JOIN measurement m USING(event_key)
         JOIN priced_charge p ON (p.event_key,p.role,p.unit)=(m.event_key,m.role,m.unit)
         ORDER BY a.step_id,a.share_index",
        |r| Ok((r.get::<_, String>(0)?,r.get::<_, String>(1)?,r.get::<_, i64>(2)?,r.get::<_, String>(3)?,r.get::<_, i64>(4)?,r.get::<_, Option<i64>>(5)?,r.get::<_, Option<String>>(6)?))),
        [("att_20".into(),"a_new_outcome".into(),0,"claude".into(),70,Some(70_000),None),
         ("att_20".into(),"a_new_outcome".into(),1,"claude".into(),90,Some(90_000),None),
         ("att_40".into(),"complete".into(),0,"claude".into(),101,Some(202_000),None)]);
}

#[test]
fn broca_attempt_redelivery_is_exact_or_quarantined_as_a_whole() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    load_vectors(HANDOFF, &path);
    let state = test_state();
    drain(&state, &path);
    price(&state, false, false);
    let tables = [
        "usage_event",
        "measurement",
        "priced_charge",
        "broca_segment_evidence",
        "broca_segment_measurement",
        "broca_attempt_detail",
        "redelivery_log",
    ];
    let before = tables.map(|table| count(&state, table));
    assert_eq!(before[0], 2);
    let store = Connection::open(&path).unwrap();
    let replay = || {
        store
            .execute("UPDATE export_meta SET source_epoch=source_epoch+1", [])
            .unwrap();
        drain(&state, &path)
    };
    assert_eq!(replay().quarantined_redeliveries, 0);
    assert_eq!(count(&state, "rejected_delivery"), 0);
    assert_eq!(tables.map(|table| count(&state, table)), before);

    let original = sample_rows(HANDOFF).pop().unwrap();
    let write = |value: &Value| {
        store
            .execute(
                "UPDATE export_facts SET segment_json=?1 WHERE export_seq=3",
                [value.to_string()],
            )
            .unwrap();
    };
    // Re-encoding changes byte order and formatting but not any stored value.
    write(&original);
    assert_eq!(replay().quarantined_redeliveries, 0);

    let mut detail_change = original.clone();
    detail_change["outcome"] = json!("changed_on_replay");
    let mut measurement_change = original.clone();
    measurement_change["usage_by_model"][1]["usage"]["input_tokens"] = json!(3);
    let mut call_change = original.clone();
    call_change["resolved_credential_id"] = json!("newly-claimed-payer");
    let mut additional_share = original.clone();
    let extra = additional_share["usage_by_model"][0].clone();
    additional_share["usage_by_model"]
        .as_array_mut()
        .unwrap()
        .push(extra);
    let mut fewer_shares = original;
    fewer_shares["usage_by_model"].as_array_mut().unwrap().pop();
    for changed in [
        detail_change,
        measurement_change,
        call_change,
        additional_share,
        fewer_shares,
    ] {
        write(&changed);
        assert_eq!(replay().quarantined_redeliveries, 1);
    }
    assert_eq!(tables.map(|table| count(&state, table)), before);
    assert_eq!(read_rows(&state,
        "SELECT json_extract(r.incoming_payload,'$.outcome'),a.outcome,a.share_index FROM rejected_delivery r
         JOIN broca_attempt_detail a ON a.event_key=r.stored_event_key ORDER BY r.rowid",
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?))),
         ["changed_on_replay", "complete", "complete", "complete", "complete"].map(|o| (o.into(), "complete".into(), 0)));
}

#[test]
fn broca_attempt_coverage_checks_only_mature_segments_and_records_each_mismatch_once() {
    let mut rows = sample_rows(RETRIED);
    rows[0]["usage"]["reasoning_tokens"] = json!(0);
    rows[0]["usage"]["input_tokens"] = json!(39);
    rows[1]["usage"]["input_tokens"] = json!(21);
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "mismatched-usage", 1);
    append_values(&path, &rows);
    let state = test_state();
    drain(&state, &path);
    assert_eq!(check_segments(&state, 3_603_000), 0);
    assert_eq!(count(&state, "broca_segment_mismatch"), 0);
    assert_eq!(coverage(&state)["broca_segment_usage_mismatches"], 0);
    assert_eq!(check_segments(&state, 3_603_001), 2);
    assert_eq!(check_segments(&state, 3_603_002), 0);
    assert_eq!(coverage(&state)["broca_segment_usage_mismatches"], 2);
    assert_eq!(
        read_rows(
            &state,
            "SELECT m.role,m.unit,m.segment_quantity,m.attempts_quantity,m.checked_at_ms
           FROM broca_segment_mismatch m JOIN broca_segment_evidence e USING(fact_id)
          ORDER BY e.segment_key,m.role",
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, i64>(4)?
            ))
        ),
        [
            (
                "input".into(),
                "token".into(),
                Some(39),
                Some(40),
                3_603_001
            ),
            ("reasoning".into(), "token".into(), Some(0), None, 3_603_001),
            (
                "input".into(),
                "token".into(),
                Some(21),
                Some(20),
                3_603_001
            )
        ]
    );
    assert_append_only(&state, "broca_segment_mismatch", "fact_id", 3);
}

#[test]
fn broca_attempt_coverage_records_overflow_and_checks_the_next_segment() {
    let mut rows = sample_rows(RETRIED);
    let first_segment = rows[0]["fact_id"].clone();
    let second_segment = rows[1]["fact_id"].clone();
    let mut changed = 0;
    for row in &mut rows {
        if let Some(shares) = row["usage_by_model"].as_array_mut() {
            for share in shares {
                if share["segment_fact_id"] == first_segment {
                    share["usage"]["input_tokens"] = json!(5_000_000_000_000_000_000_i64);
                    changed += 1;
                }
            }
        }
    }
    assert_eq!(changed, 2);
    rows[1]["usage"]["input_tokens"] = json!(21);
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "over-range-usage", 1);
    append_values(&path, &rows);
    let state = test_state();
    drain(&state, &path);
    assert_eq!(check_segments(&state, 3_603_001), 2);
    assert_eq!(check_segments(&state, 3_603_002), 0);
    assert_eq!(coverage(&state)["broca_segment_usage_mismatches"], 2);
    assert_eq!(
        read_rows(
            &state,
            "SELECT m.fact_id,m.role,m.segment_quantity,m.attempts_quantity,m.over_range
             FROM broca_segment_mismatch m JOIN broca_segment_evidence e USING(fact_id)
             ORDER BY e.segment_key,m.role",
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, bool>(4)?
            ))
        ),
        [
            (
                first_segment.as_str().unwrap().into(),
                "input".into(),
                40,
                None,
                true
            ),
            (
                second_segment.as_str().unwrap().into(),
                "input".into(),
                21,
                Some(20),
                false
            )
        ]
    );
}

#[test]
fn broca_attempt_and_segment_evidence_are_append_only_even_with_replace() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    load_vectors(HANDOFF, &path);
    let state = test_state();
    drain(&state, &path);
    for (table, identity, rows) in [
        ("broca_attempt_detail", "fact_id", 2),
        ("broca_segment_evidence", "fact_id", 2),
        ("broca_segment_measurement", "segment_key", 8),
    ] {
        assert_append_only(&state, table, identity, rows);
    }
}

fn assert_append_only(state: &SharedState, table: &str, identity: &str, rows: i64) {
    for (sql, trigger) in [
        (
            format!("UPDATE {table} SET {identity}={identity}"),
            "no_update",
        ),
        (format!("DELETE FROM {table}"), "no_delete"),
        (
            format!("INSERT OR REPLACE INTO {table} SELECT * FROM {table}"),
            "insert_once",
        ),
    ] {
        let result = state.ordered_write(|tx| {
            tx.execute(&sql, [])
                .map_err(|e| e.to_string())
                .map(|_| ((), true))
        });
        assert_eq!(result.unwrap_err(), format!("{table}_{trigger}"));
    }
    assert_eq!(count(state, table), rows);
}

#[test]
fn broca_attempt_runs_keep_warm_segments_beside_attempt_steps() {
    let mut rows = sample_rows(RETRIED);
    let mut warm = rows[0].clone();
    warm["fact_id"] = json!("warm-segment");
    warm["warm"] = json!(true);
    warm["usage"] = json!({"input_tokens":7});
    warm["occurred_at_ms"] = json!(200);
    warm.as_object_mut().unwrap().remove("usage_in_attempts");
    rows.insert(0, warm);
    let paid_run = |rows: &[Value]| {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "warm-run", 1);
        append_values(&path, rows);
        let state = test_state();
        drain(&state, &path);
        price(&state, false, false);
        assert!(set_aside_rows(&state).is_empty());
        const COMPUTER: &str = "00000000000000000000000000000001";
        state.identify_budget_computer(Some(COMPUTER.parse().unwrap()));
        state
            .ordered_write(|tx| {
                astrocyte_core::execution::drain_batch(tx)?;
                Ok(((), false))
            })
            .unwrap();
        crate::ops::dispatch(
            &state,
            crate::ops::OP_RUNS_DETAIL,
            json!({"v":2,"key":{"computer":COMPUTER,"kind":"run","id":{"runner":"broca","run_id":"run"}}}),
        )
        .unwrap()
    };
    let detail = paid_run(&rows);
    let items = detail["items"].as_array().unwrap();
    assert_eq!(items.len(), 6);
    assert_eq!(items[0]["segment_ref"], "warm-segment");
    assert!(items[0].get("step_ref").is_none());
    for item in &items[1..] {
        assert!(item["step_ref"]
            .as_str()
            .unwrap()
            .starts_with("model_attempt:"));
        assert!(item.get("segment_ref").is_none());
    }

    rows.truncate(3);
    for segment in &mut rows {
        segment.as_object_mut().unwrap().remove("usage_in_attempts");
    }
    let legacy = paid_run(&rows);
    for item in legacy["items"].as_array().unwrap() {
        assert!(item.get("step_ref").is_none());
    }
    for whole in [&detail["row"]["whole"], &legacy["row"]["whole"]] {
        assert_eq!(whole["tokens"]["input"], 67);
        assert_eq!(whole["tokens"]["output"], 6);
        assert_eq!(whole["cost"], json!([{"currency":"USD","nanos":73000}]));
    }
}

#[test]
fn broca_attempt_double_billing_guard_preserves_share_positions_and_redelivery() {
    let mut rows = sample_rows(HANDOFF);
    rows[0].as_object_mut().unwrap().remove("usage_in_attempts");
    for row in &mut rows {
        row["charge_basis"] = json!("metered_api");
    }
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "guard-share", 1);
    append_values(&path, &rows);
    let state = test_state();
    drain(&state, &path);
    price(&state, false, false);
    assert_eq!(count(&state, "usage_event"), 2);
    assert_eq!(read_rows(&state,
        "SELECT a.share_index,e.model FROM broca_attempt_detail a JOIN usage_event e USING(event_key)",
        |r| Ok((r.get::<_, i64>(0)?,r.get::<_, String>(1)?))), [(1,"claude-sonnet-5".into())]);
    assert_eq!(
        read_rows(&state, "SELECT SUM(charge_nanos) FROM priced_charge", |r| r
            .get::<_, i64>(0)),
        [71_557_000]
    );
    let assert_skipped_once = || {
        let rows = set_aside_rows(&state);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].0.ends_with(":export_seq:3:share:0"), "{rows:?}");
        assert!(rows[0].1.starts_with("segment_already_billed:"), "{rows:?}");
        assert_eq!(
            coverage(&state)["set_aside_by_source"]["broca"]["records"],
            1
        );
    };
    assert_skipped_once();

    let store = Connection::open(&path).unwrap();
    let replay = || {
        store
            .execute("UPDATE export_meta SET source_epoch=source_epoch+1", [])
            .unwrap();
        drain(&state, &path)
    };
    let tables = [
        "usage_event",
        "measurement",
        "priced_charge",
        "broca_attempt_detail",
        "broca_segment_evidence",
        "set_aside_record",
        "redelivery_log",
    ];
    let before = tables.map(|table| count(&state, table));
    assert_eq!(replay().quarantined_redeliveries, 0);
    assert_eq!(tables.map(|table| count(&state, table)), before);
    assert_eq!(count(&state, "rejected_delivery"), 0);

    rows[2]["usage_by_model"][0]["usage"]["input_tokens"] = json!(987);
    store
        .execute(
            "UPDATE export_facts SET segment_json=?1 WHERE export_seq=3",
            [rows[2].to_string()],
        )
        .unwrap();
    assert_eq!(replay().quarantined_redeliveries, 0);
    assert_eq!(tables.map(|table| count(&state, table)), before);
    assert_eq!(count(&state, "rejected_delivery"), 0);

    rows[2]["outcome"] = json!("changed_after_partial_recording");
    store
        .execute(
            "UPDATE export_facts SET segment_json=?1 WHERE export_seq=3",
            [rows[2].to_string()],
        )
        .unwrap();
    assert_eq!(replay().quarantined_redeliveries, 1);
    assert_eq!(tables.map(|table| count(&state, table)), before);
    assert_eq!(read_rows(&state,
        "SELECT a.share_index,a.outcome FROM rejected_delivery r JOIN broca_attempt_detail a ON a.event_key=r.stored_event_key",
        |r| Ok((r.get::<_, i64>(0)?,r.get::<_, String>(1)?))), [(1,"complete".into())]);
    assert_skipped_once();
}

#[test]
fn broca_attempt_double_billing_guard_sets_aside_later_legacy_segment() {
    let mut rows = sample_rows(RETRIED);
    let mut legacy = rows.remove(0);
    rows.remove(0);
    let mut attempt = rows.remove(1);
    attempt["usage_by_model"][0]["usage"] = legacy["usage"].clone();
    legacy.as_object_mut().unwrap().remove("usage_in_attempts");
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "guard-segment", 1);
    // Both facts are available in one page. The earlier attempt wins.
    append_values(&path, &[attempt, legacy]);
    let state = test_state();
    assert_eq!(drain(&state, &path).consumed_ordinal, Some(2));
    price(&state, false, false);
    assert_eq!(count(&state, "usage_event"), 1);
    assert_eq!(count(&state, "broca_attempt_detail"), 1);
    assert_eq!(
        read_rows(&state, "SELECT SUM(charge_nanos) FROM priced_charge", |r| r
            .get::<_, i64>(0)),
        [43_000]
    );
    let aside = set_aside_rows(&state);
    assert_eq!(aside.len(), 1);
    assert!(aside[0].0.ends_with(":export_seq:2"), "{aside:?}");
    assert!(
        aside[0].1.starts_with("segment_already_billed:"),
        "{aside:?}"
    );
    assert_eq!(
        coverage(&state)["set_aside_by_source"]["broca"]["records"],
        1
    );
}

fn credit_segment(id: &str) -> Value {
    json!({
        "fact_id": id, "run_id": "credit-run",
        "session": {"harness": "runner", "session": "example"},
        "provider": "openai", "model": "gpt-example",
        "resolved_credential_id": "chatgpt:openai:personal",
        "charge_basis": "subscription_included",
        "usage": {"input_tokens": 9}, "occurred_at_ms": 1_000,
    })
}

fn credit_attempt(id: &str) -> Value {
    json!({
        "kind": "model_attempt", "fact_id": id, "run_id": "credit-run",
        "session": {"harness": "runner", "session": "example"},
        "step_id": 1, "attempt": 1, "outcome": "complete",
        "provider": "openai", "model": "gpt-example",
        "usage_by_model": [{
            "provider": "openai", "model": "gpt-example",
            "segment_fact_id": "segment", "usage": {"input_tokens": 9},
        }],
        "reasoning_included_in_output": true, "content_received": true, "response_bytes": 64,
        "auth_selection": "apikey:openai:routed",
        "resolved_credential_id": "chatgpt:openai:personal",
        "charge_basis": "subscription_included", "sent_at_ms": 1_000, "recorded_at_ms": 1_100,
    })
}

#[test]
fn broca_plan_credit_rejects_bad_rows_and_keeps_draining() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "credit-invalid", 1);
    let mut rows = Vec::new();
    for (field, value) in [
        ("paid_credits", json!(null)),
        ("paid_credits", json!(false)),
        ("paid_credits", json!(1)),
        ("provider_paid_credits", json!(null)),
        ("provider_paid_credits", json!("false")),
    ] {
        let mut segment = credit_segment(&format!("bad-segment-{}", rows.len()));
        let mut attempt = credit_attempt(&format!("bad-attempt-{}", rows.len()));
        segment[field] = value.clone();
        attempt[field] = value;
        rows.extend([segment, attempt]);
    }
    for (field, value) in [
        ("paid_credits", json!(true)),
        ("provider_paid_credits", Value::Null),
    ] {
        let mut attempt = credit_attempt(&format!("bad-share-{}", rows.len()));
        attempt["usage_by_model"][0][field] = value;
        rows.push(attempt);
    }
    let bad = i64::try_from(rows.len()).unwrap();
    let mut good = credit_attempt("valid-answer");
    good["provider_paid_credits"] = json!(false);
    rows.push(good);
    append_values(&path, &rows);

    let state = test_state();
    assert_eq!(drain(&state, &path).consumed_ordinal, Some(bad + 1));
    assert_eq!(set_aside_rows(&state).len(), usize::try_from(bad).unwrap());
    assert_eq!(
        state.set_aside_watch().counted(BROCA_SOURCE_KEY),
        (u64::try_from(bad).unwrap(), 1)
    );
    assert_eq!(
        read_rows(
            &state,
            "SELECT e.producer_ref,e.charge_basis,p.paid_credits,p.provider_paid_credits
             FROM usage_event e JOIN plan_credit p USING(event_key)",
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?
            )),
        ),
        [(
            "model_attempt:valid-answer:0".into(),
            "subscription_included".into(),
            0,
            0
        )],
    );
    assert_eq!(count(&state, "usage_event"), 1);
}

#[test]
fn broca_plan_credit_bills_only_eligible_shares_and_keeps_hold_ownership() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "credit-shares", 1);
    let mut mixed = credit_attempt("mixed");
    mixed["provider"] = json!("google");
    mixed["paid_credits"] = json!(true);
    mixed["provider_paid_credits"] = json!(false);
    mixed["usage_by_model"].as_array_mut().unwrap().push(json!({
        "provider": "anthropic", "model": "claude-example", "segment_fact_id": "other-segment",
        "usage": {"input_tokens": 5},
    }));
    // The reader qualifies each share before handing it to the ledger.
    let decoded =
        crate::wire_map::map_attempt(serde_json::from_value(mixed.clone()).unwrap()).unwrap();
    assert_eq!(decoded.calls.len(), 2);
    assert_eq!(
        decoded.calls[0].event.plan_credit,
        astrocyte_core::plan_credit::PlanCredit::new(true, Some(false))
    );
    assert_eq!(decoded.calls[1].event.plan_credit, None);
    assert_eq!(decoded.calls[0].event.runner.as_deref(), Some("broca"));

    let mut refresh = credit_segment("refresh");
    refresh["warm"] = json!(true);
    refresh["admission_id"] = json!("refresh-admission");
    refresh["paid_credits"] = json!(true);
    let mut fork = credit_segment("side-answer");
    fork["run_id"] = json!("fork-run");
    fork["provider"] = json!("anthropic");
    fork["model"] = json!("claude-example");
    fork["resolved_credential_id"] = json!("oauth:anthropic:personal");
    fork["provider_paid_credits"] = json!(true);
    append_values(&path, &[mixed, refresh, fork]);

    let state = test_state();
    let mut config = state.desired_config();
    config.spend_limits = serde_json::from_value(json!({"overall":{"day_usd":1}})).unwrap();
    state.publish_desired(config, 1);
    state.reconcile_budget_in_utc_for_test(1_000);
    for (request, credential) in [
        ("credit-run", "run-owner"),
        ("refresh-admission", "refresh-owner"),
    ] {
        let reply = crate::ops::budget_verdict_for_module_with_clock(
            &state,
            &json!({"request_id":request, "kind":"model", "est_cost_nanos":100_000,
                    "credential_id":credential}),
            "broca",
            || 1_000,
        )
        .unwrap();
        assert!(reply["hold_id"].is_string(), "{reply:?}");
    }
    assert_eq!(drain(&state, &path).events_recorded, 4);
    assert!(set_aside_rows(&state).is_empty());
    assert_eq!(
        read_rows(
            &state,
            "SELECT e.producer_ref,e.runner FROM usage_event e JOIN plan_credit USING(event_key)
             ORDER BY e.producer_ref",
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?)),
        ),
        [
            ("model_attempt:mixed:0".into(), Some("broca".into())),
            ("refresh".into(), Some("broca".into())),
            ("side-answer".into(), Some("broca".into())),
        ]
    );
    let ledger = read_rows(&state,
        "SELECT json_array(e.producer_ref,e.provider,e.charge_basis,m.quantity_units,
                           p.paid_credits,p.provider_paid_credits,l.request_id,l.credential_id)
         FROM usage_event e JOIN measurement m USING(event_key) LEFT JOIN plan_credit p USING(event_key)
         LEFT JOIN budget_event_link l ON l.event_id=e.event_key ORDER BY e.producer_ref",
        |r| r.get::<_, String>(0),
    ).into_iter().map(|row| serde_json::from_str::<Value>(&row).unwrap()).collect::<Vec<_>>();
    assert_eq!(
        ledger,
        [
            json!([
                "model_attempt:mixed:0",
                "openai",
                "subscription_included",
                9,
                1,
                0,
                "credit-run",
                "run-owner"
            ]),
            json!([
                "model_attempt:mixed:1",
                "anthropic",
                "subscription_included",
                5,
                null,
                null,
                "credit-run",
                "run-owner"
            ]),
            json!([
                "refresh",
                "openai",
                "metered_api",
                9,
                1,
                null,
                "refresh-admission",
                "refresh-owner"
            ]),
            json!([
                "side-answer",
                "anthropic",
                "metered_api",
                9,
                0,
                1,
                null,
                null
            ]),
        ]
    );
    crate::charge_basis_cache::read_credit_timeline(&state, 1, json!([])).unwrap();
    price(&state, false, false);
    assert_eq!(count(&state, "plan_credit"), 3);
    assert_eq!(read_rows(&state,
        "SELECT e.producer_ref,c.unpriced_reason,c.charge_nanos FROM priced_charge c
         JOIN usage_event e USING(event_key) WHERE e.producer_ref IN ('refresh','side-answer') ORDER BY 1",
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Option<i64>>(2)?)),
    ), [("refresh".into(), "no_rate".into(), None), ("side-answer".into(), "no_rate".into(), None)]);
}

#[test]
fn broca_plan_credit_does_not_change_api_keys_or_system_one() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "credit-api", 1);
    let mut control = credit_attempt("control-key");
    // The resolved key wins over a subscription-looking selection.
    control["auth_selection"] = json!("chatgpt:openai:personal");
    control["resolved_credential_id"] = json!("apikey:openai:paid");
    control["charge_basis"] = json!("metered_api");
    let mut marked = control.clone();
    marked["fact_id"] = json!("marked-key");
    marked["paid_credits"] = json!(true);
    let mut system_one = crate::wire_map::system_one_fixture();
    system_one["paid_credits"] = Value::Null;
    system_one["provider_paid_credits"] = json!({"unknown": true});
    append_values(&path, &[control, marked, system_one]);
    let state = test_state();
    assert_eq!(drain(&state, &path).events_recorded, 3);
    assert!(set_aside_rows(&state).is_empty());
    assert_eq!(count(&state, "plan_credit"), 0);
    price(&state, false, false);
    assert_eq!(read_rows(&state,
        "SELECT e.charge_basis,c.outcome,c.charge_nanos FROM usage_event e JOIN priced_charge c USING(event_key)
         WHERE e.producer_ref LIKE 'model_attempt:%' ORDER BY e.producer_ref",
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?)),
    ), [("metered_api".into(), "priced".into(), 9_000), ("metered_api".into(), "priced".into(), 9_000)]);
}

#[test]
fn broca_plan_credit_ignores_all_marks_on_segment_summaries() {
    let rows = [json!(true), json!(false), Value::Null, json!([1])]
        .into_iter()
        .enumerate()
        .map(|(i, value)| {
            let mut segment = credit_segment(&format!("summary-{i}"));
            segment["usage_in_attempts"] = json!(true);
            segment["paid_credits"] = value.clone();
            segment["provider_paid_credits"] = value;
            segment
        })
        .collect::<Vec<_>>();
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "credit-summary", 1);
    append_values(&path, &rows);
    let state = test_state();
    assert_eq!(drain(&state, &path).consumed_ordinal, Some(4));
    assert_eq!(count(&state, "broca_segment_evidence"), 4);
    assert_eq!(count(&state, "broca_segment_measurement"), 4);
    assert_eq!(count(&state, "usage_event"), 0);
    assert_eq!(count(&state, "plan_credit"), 0);
    assert!(set_aside_rows(&state).is_empty());
    assert_eq!(state.set_aside_watch().counted(BROCA_SOURCE_KEY), (0, 0));
}

#[test]
fn broca_plan_credit_keeps_decoder_specific_duplicate_member_handling() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "credit-duplicate", 1);
    let mut attempt = credit_attempt("duplicate-attempt");
    attempt["paid_credits"] = json!(true);
    let mut segment = credit_segment("duplicate-segment");
    segment["paid_credits"] = json!(true);
    let old = credit_attempt("unknown-members");
    for (seq, row, prefix) in [
        (1, attempt, r#""paid_credits":false,"#),
        (2, segment, r#""paid_credits":false,"#),
        (3, old, r#""future_shape":[],"future_shape":null,"#),
    ] {
        let body = row.to_string();
        let body = format!("{{{prefix}{}", body.strip_prefix('{').unwrap());
        add_segment(&path, seq, row["fact_id"].as_str().unwrap(), &body);
    }
    let state = test_state();
    assert_eq!(drain(&state, &path).consumed_ordinal, Some(3));
    let aside = set_aside_rows(&state);
    assert_eq!(aside.len(), 1);
    assert!(
        aside[0].1.contains("duplicate field `paid_credits`"),
        "{aside:?}"
    );
    assert_eq!(state.set_aside_watch().counted(BROCA_SOURCE_KEY), (1, 2));
    assert_eq!(read_rows(&state,
        "SELECT e.producer_ref,p.paid_credits FROM usage_event e LEFT JOIN plan_credit p USING(event_key) ORDER BY 1",
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i64>>(1)?)),
    ), [("duplicate-segment".into(), Some(1)), ("model_attempt:unknown-members:0".into(), None)]);
}
