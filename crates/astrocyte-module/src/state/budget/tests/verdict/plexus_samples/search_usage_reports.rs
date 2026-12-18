//! Replays Service Connections' search usage reports
//! (`test-vectors/plexus-search-usage-reports-v1`). Plexus no longer sends a
//! `charge_basis` on these frames, so the Spending Tracker decides each call's
//! basis itself: from the vault's answer for the `auth_selection` credential,
//! else from the Model Catalog's (provider, sign-in method) rule, else
//! `unknown`. Every frame goes through the real `spend.event.ingest`
//! operation, the real pricing pass and the spending-limits status.

use super::*;
use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use astrocyte_core::charge_basis::{VaultBasis, VaultBasisSource};
use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::multiplier::PlanPriceSource;
use fusiform_protocol::{
    CatalogGetRequest, CatalogGetResponse, PlanPricesRequest, PlanPricesResponse, StatusRequest,
    StatusResponse,
};
use std::collections::BTreeSet;
use std::sync::{atomic::AtomicBool, Arc};

const SET: &str = "plexus-search-usage-reports-v1";
const MANIFEST_SHA256: &str = "ebb9ac3497f4e7ab216b25defddcaa868f3a4bdbdb913654613d1221e2053854";
/// The catalog stand-in's list rate for one billed search request.
const REQUEST_NANOS: i64 = 5_000_000;
const FRAMES: [&str; 8] = [
    "brave-search.request.json",
    "deepseek-search.request.json",
    "exa-contents.request.json",
    "exa-find-similar.request.json",
    "exa-search.request.json",
    "kimi-search.request.json",
    "ollama-search.request.json",
    "tavily-search.request.json",
];

#[test]
fn plexus_search_usage_report_samples_match_the_published_checksums() {
    let dir = sample_dir(SET);
    let manifest = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest.as_bytes())),
        MANIFEST_SHA256
    );
    let mut listed = BTreeSet::new();
    for line in manifest.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(dir.join(name)).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
        listed.insert(name.to_owned());
    }
    let mut expected: BTreeSet<String> = FRAMES.iter().map(|name| (*name).to_owned()).collect();
    expected.insert("README.md".into());
    assert_eq!(
        listed, expected,
        "the manifest lists every frame replayed here"
    );
    let present: BTreeSet<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    expected.extend(["SHA256SUMS".into(), "SOURCE.md".into()]);
    assert_eq!(present, expected, "no unlisted file in the sample folder");
}

/// The vault's answers as a real Mac's vault published them when these
/// samples were recorded. Exa, Brave and Tavily keys have no vault answer.
fn install_vault_answers(state: &SharedState) {
    let answer = |basis, source| VaultBasis {
        basis,
        source: Some(source),
    };
    state.replace_vault_charge_bases(
        [
            (
                "apikey:deepseek".into(),
                answer(ChargeBasis::MeteredApi, VaultBasisSource::Method),
            ),
            (
                "apikey:kimi-for-coding".into(),
                answer(ChargeBasis::SubscriptionIncluded, VaultBasisSource::Method),
            ),
            (
                "apikey:ollama-cloud".into(),
                answer(
                    ChargeBasis::SubscriptionIncluded,
                    VaultBasisSource::Override,
                ),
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

/// Loads the Model Catalog's charge-basis facts the way the catalog
/// refresher does. API keys for Exa, Brave and DeepSeek are metered; Tavily,
/// Kimi for Coding and Ollama Cloud have no (provider, sign-in method) rule.
fn install_catalog_facts(state: &SharedState) {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json",
    );
    let mut reply: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let pair = |provider: &str| {
        json!({"auth_method":"apikey", "basis":"metered_api", "established_at_ms":1,
            "provider_id":provider,
            "source":{"quote":"Synthetic replay rule.", "ref":"https://example.invalid/replay"}})
    };
    reply["charge_basis"] = json!([pair("exa"), pair("brave"), pair("deepseek")]);
    state
        .refresh_charge_basis(&CatalogFacts(serde_json::from_value(reply).unwrap()), 1)
        .unwrap();
    assert!(state.charge_basis_cache().snapshot().is_some());
}

/// Prices one billed `request` at `REQUEST_NANOS` for whatever provider and
/// model the pricer asks about, and nothing for observed results.
struct SearchCatalog;

impl CatalogConnection for SearchCatalog {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        Ok(serde_json::from_value(json!({
            "source":"fixture", "catalog_version":1, "model_count":1, "era_count":1,
            "recent_polls":[], "history_begins_at_ms":0
        }))
        .unwrap())
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let mut models = json!({});
        if let (Some(provider), Some(model)) = (&request.provider_id, &request.model_id) {
            models[format!("{provider}/{model}")] = json!({"rate.request.per_request": {
                "state":"priced", "units":REQUEST_NANOS, "exponent":9, "currency":"USD",
                "per":1, "increment":{"kind":"none"}, "minimum_quantity":{"kind":"none"},
                "unit_provenance":{"kind":"stated"}
            }});
        }
        Ok(serde_json::from_value(json!({
            "source":"fixture", "resolved_at_ms":request.at_ms.unwrap(), "catalog_version":1,
            "models":models, "withheld":[], "uncertain":[]
        }))
        .unwrap())
    }
}

/// (role, unit, outcome, charge_nanos, unpriced_reason) of one charge row.
type Charge = (String, String, String, Option<i64>, Option<String>);

/// What the Tracker recorded for one frame.
#[derive(Debug, PartialEq, Eq)]
struct Recorded {
    frame: &'static str,
    provider: String,
    auth_selection: String,
    /// The basis on the stored call row.
    charge_basis: String,
    /// (sign-in method, producer's basis, decided basis, decision source)
    decision: (String, String, String, String),
    charges: Vec<Charge>,
    /// Priced spend the limits status counts for the day, overall and for
    /// the paying sign-in.
    counted_overall_nanos: u64,
    counted_sign_in_nanos: u64,
}

/// Prices every queued call against `SearchCatalog`.
fn run_pricing(state: &SharedState, now: i64) {
    let catalog = CatalogClient::connect(Arc::new(SearchCatalog)).unwrap();
    state.install_catalog(Some(catalog)).unwrap();
    crate::refresher::price_unpriced_events(state, now, &AtomicBool::new(false)).unwrap();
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

/// Row counts of every table a recorded call or its pricing writes to.
fn ledger_counts(state: &SharedState) -> Vec<(&'static str, i64)> {
    [
        "usage_event",
        "measurement",
        "charge_basis_decision",
        "priced_charge",
        "budget_event_stamp",
        "rejected_delivery",
    ]
    .into_iter()
    .map(|table| (table, count(state, table)))
    .collect()
}

fn stored_call(state: &SharedState, event_id: &str) -> (String, (String, String, String, String)) {
    state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT e.charge_basis,d.sign_in_method,d.producer_basis,d.decided_basis,d.source
                 FROM usage_event e JOIN charge_basis_decision d USING(event_key)
                 WHERE e.event_id=?1",
                [event_id],
                |row| {
                    Ok((
                        row.get(0)?,
                        (row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?),
                    ))
                },
            )
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

fn stored_charges(state: &SharedState, event_id: &str) -> Vec<Charge> {
    state
        .with_conn(|conn| {
            let mut statement = conn
                .prepare(
                    "SELECT c.role,c.unit,c.outcome,c.charge_nanos,c.unpriced_reason
                     FROM usage_event e JOIN priced_charge c USING(event_key)
                     WHERE e.event_id=?1 ORDER BY c.role,c.unit",
                )
                .unwrap();
            let rows = statement
                .query_map([event_id], |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<Charge>>>()
                .unwrap();
            Ok(rows)
        })
        .unwrap()
}

fn priced_nanos(row: &Value) -> u64 {
    row["day"]["priced_nanos"]
        .as_u64()
        .unwrap_or_else(|| panic!("no day total in {row}"))
}

/// Ingests one frame into a fresh Tracker with the mirrored charge-basis
/// facts, prices it, reads the limits status, then redelivers the frame
/// exactly and checks that nothing new is recorded.
fn replay(frame: &'static str) -> Recorded {
    let report = read_sample(SET, frame);
    assert_eq!(report["method"], OP_EVENT_INGEST, "{frame}");
    let params = &report["params"];
    assert!(
        params.get("charge_basis").is_none(),
        "{frame}: no basis sent"
    );
    let provider = params["provider"].as_str().unwrap().to_owned();
    let auth = params["auth_selection"].as_str().unwrap().to_owned();
    let now = params["occurred_at_ms"].as_i64().unwrap();

    let state = test_state();
    install_vault_answers(&state);
    install_catalog_facts(&state);
    limits(
        &state,
        json!({"overall":{"day_usd":1}, "sign_in":{(auth.as_str()):{"day_usd":1}}}),
    );
    let reply = send(&state, frame, &report, now);
    assert_eq!(reply["disposition"], "recorded", "{frame}");
    let event_id = reply["event_id"].as_str().unwrap().to_owned();
    assert_eq!(count(&state, "usage_event"), 1, "{frame}: recorded once");

    run_pricing(&state, now + 1);
    state.reconcile_budget_at(now + 1, zone("UTC"));
    let status = dispatch_with_clock(&state, OP_LIMITS_STATUS, json!({}), || now + 1).unwrap();
    let (charge_basis, decision) = stored_call(&state, &event_id);
    let recorded = Recorded {
        frame,
        provider,
        charge_basis,
        decision,
        charges: stored_charges(&state, &event_id),
        counted_overall_nanos: priced_nanos(&status["overall"]),
        counted_sign_in_nanos: priced_nanos(&status["sign_in"][auth.as_str()]),
        auth_selection: auth,
    };

    let before = ledger_counts(&state);
    let again = send(&state, frame, &report, now + 2);
    assert_eq!(again["disposition"], "exact_redelivery", "{frame}");
    assert_eq!(again["event_id"], event_id.as_str(), "{frame}");
    run_pricing(&state, now + 3);
    assert_eq!(
        ledger_counts(&state),
        before,
        "{frame}: redelivery adds nothing"
    );
    assert_eq!(
        count(&state, "redelivery_log"),
        1,
        "{frame}: redelivery is logged"
    );
    assert_eq!(
        stored_charges(&state, &event_id),
        recorded.charges,
        "{frame}"
    );
    recorded
}

/// What the Tracker should record for a frame: `basis` decided by `source`,
/// and the given charge rows. Only priced charges count, and only toward the
/// overall limit.
fn expected(
    frame: &'static str,
    provider: &str,
    basis: &str,
    source: &str,
    charges: Vec<Charge>,
) -> Recorded {
    let counted = charges
        .iter()
        .filter_map(|(_, _, outcome, nanos, _)| (outcome == "priced").then_some(*nanos))
        .map(|nanos| u64::try_from(nanos.unwrap()).unwrap())
        .sum();
    Recorded {
        frame,
        provider: provider.to_owned(),
        auth_selection: format!("apikey:{provider}"),
        charge_basis: basis.to_owned(),
        decision: (
            "apikey".to_owned(),
            "unknown".to_owned(),
            basis.to_owned(),
            source.to_owned(),
        ),
        charges,
        counted_overall_nanos: counted,
        // Limit totals take a call's sign-in from its resolved credential or
        // from a budget hold the call was linked to, never from
        // `auth_selection` alone. These frames carry no budget request id and
        // name only `auth_selection`, so no sign-in limit counts them.
        counted_sign_in_nanos: 0,
    }
}

fn request_charge(outcome: &str, nanos: Option<i64>, reason: Option<&str>) -> Vec<Charge> {
    vec![(
        "request".to_owned(),
        "request".to_owned(),
        outcome.to_owned(),
        nanos,
        reason.map(str::to_owned),
    )]
}

#[test]
fn plexus_search_usage_reports_are_decided_by_the_vault_or_catalog_pair() {
    let metered = || request_charge("priced", Some(REQUEST_NANOS), None);
    let no_plan = || request_charge("unpriced", None, Some("no_subscription_in_force"));
    let want = [
        expected(
            "brave-search.request.json",
            "brave",
            "metered_api",
            "catalog:pair",
            metered(),
        ),
        expected(
            "deepseek-search.request.json",
            "deepseek",
            "metered_api",
            "vault:method",
            metered(),
        ),
        expected(
            "exa-contents.request.json",
            "exa",
            "metered_api",
            "catalog:pair",
            metered(),
        ),
        expected(
            "exa-find-similar.request.json",
            "exa",
            "metered_api",
            "catalog:pair",
            metered(),
        ),
        expected(
            "exa-search.request.json",
            "exa",
            "metered_api",
            "catalog:pair",
            metered(),
        ),
        expected(
            "kimi-search.request.json",
            "kimi-for-coding",
            "subscription_included",
            "vault:method",
            no_plan(),
        ),
        expected(
            "ollama-search.request.json",
            "ollama-cloud",
            "subscription_included",
            "vault:override",
            no_plan(),
        ),
        // A loaded catalog with no rule for Tavily's API key decides unknown,
        // which the pricer leaves without a charge row.
        expected(
            "tavily-search.request.json",
            "tavily",
            "unknown",
            "none",
            Vec::new(),
        ),
    ];
    let got: Vec<Recorded> = FRAMES.into_iter().map(replay).collect();
    assert_eq!(got, want);
}
