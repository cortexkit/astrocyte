use super::*;
use crate::ops::OP_LIMITS_STATUS;
use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use fusiform_protocol::{CatalogGetRequest, CatalogGetResponse, StatusRequest, StatusResponse};
use std::sync::{atomic::AtomicBool, Arc};

const AFT_SET: &str = "aft-spend-report-samples-v1";
const PROJECT: &str = "project_sample";
const AGENT: &str = "agent_sample";

#[test]
fn aft_spend_report_samples_match_the_published_checksums() {
    assert_checksums(
        AFT_SET,
        "78851c22da5447ce18e022044624ff24f134ee901e212658432576865e50f51b",
    );
}

struct AftCatalog;

impl CatalogConnection for AftCatalog {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        Ok(serde_json::from_value(json!({
            "source":"fixture", "catalog_version":1, "model_count":2, "era_count":2,
            "recent_polls":[], "history_begins_at_ms":0
        }))
        .unwrap())
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let rate = |units| {
            json!({
                "state":"priced", "units":units, "exponent":9, "currency":"USD",
                "unit_provenance":{"kind":"stated"}
            })
        };
        let mut models = json!({});
        // Token rates are quoted per million tokens: $0.02 for the OpenAI
        // embedding model and $0.05 for the Voyage rerank model.
        if request.provider_id.as_deref() == Some("openai")
            && request.model_id.as_deref() == Some("text-embedding-3-small")
        {
            models["openai/text-embedding-3-small"] = json!({"rate.input":rate(20_000_000)});
        }
        if request.provider_id.as_deref() == Some("voyage")
            && request.model_id.as_deref() == Some("rerank-2.5")
        {
            models["voyage/rerank-2.5"] = json!({"rate.input":rate(50_000_000)});
        }
        Ok(serde_json::from_value(json!({
            "source":"fixture", "resolved_at_ms":request.at_ms.unwrap(), "catalog_version":1,
            "models":models, "withheld":[], "uncertain":[]
        }))
        .unwrap())
    }
}

#[test]
fn aft_spend_report_openai_embedding_query_prices_to_the_agent_and_project() {
    assert_replay(
        "openai-embedding-query.request.json",
        Some(12),
        Some(AGENT),
        Ok(240),
    );
}

#[test]
fn aft_spend_report_voyage_rerank_query_prices_to_the_agent_and_project() {
    assert_replay(
        "voyage-rerank-query.request.json",
        Some(24),
        Some(AGENT),
        Ok(1_200),
    );
}

#[test]
fn aft_spend_report_openai_embedding_background_fill_prices_to_the_project_only() {
    assert_replay(
        "openai-embedding-background-fill.request.json",
        Some(36),
        None,
        Ok(720),
    );
}

#[test]
fn aft_spend_report_embedding_no_usage_preserves_unknown_quantity() {
    assert_replay(
        "embedding-no-usage.request.json",
        None,
        Some(AGENT),
        Err("missing_quantity"),
    );
}

#[test]
fn aft_spend_report_embedding_outcome_unknown_preserves_unknown_quantity() {
    assert_replay(
        "embedding-outcome-unknown.request.json",
        None,
        Some(AGENT),
        Err("missing_quantity"),
    );
}

#[test]
fn aft_spend_report_other_endpoint_embedding_records_without_a_rate() {
    assert_replay(
        "other-endpoint-embedding.request.json",
        Some(7),
        Some(AGENT),
        Err("no_catalog_coverage"),
    );
}

fn assert_replay(
    name: &str,
    quantity: Option<i64>,
    agent: Option<&str>,
    pricing: Result<i64, &str>,
) {
    let sample = read_sample(AFT_SET, name);
    assert_eq!(sample["method"], OP_EVENT_INGEST, "{name}");
    let params = &sample["params"];
    let now = params["occurred_at_ms"].as_i64().unwrap() + 1;
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":0.02}}));
    let recorded = dispatch(&state, OP_EVENT_INGEST, params.clone()).unwrap();
    assert_eq!(recorded["disposition"], "recorded", "{name}");
    let event_id = recorded["event_id"].as_str().unwrap();
    let retry = dispatch(&state, OP_EVENT_INGEST, params.clone()).unwrap();
    assert_eq!(retry["disposition"], "exact_redelivery", "{name}");
    assert_eq!(retry["event_id"], event_id, "{name}");

    let catalog = CatalogClient::connect(Arc::new(AftCatalog)).unwrap();
    state.install_catalog(Some(catalog)).unwrap();
    assert_eq!(
        crate::refresher::price_unpriced_events(&state, now, &AtomicBool::new(false)).unwrap(),
        1
    );

    let (project, stored_agent, units, exponent, outcome, nanos, reason) = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT s.project_id,s.agent_id,m.quantity_units,m.quantity_exponent,
                        c.outcome,c.charge_nanos,c.unpriced_reason
                 FROM usage_event e JOIN budget_event_stamp s ON s.event_id=e.event_key
                 JOIN measurement m ON m.event_key=e.event_key
                 JOIN priced_charge c ON c.event_key=m.event_key AND c.role=m.role AND c.unit=m.unit
                 WHERE e.event_id=?1 AND m.role='input' AND m.unit='token' AND m.kind='billed'",
                [event_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<i64>>(2)?,
                        row.get::<_, Option<i64>>(3)?,
                        row.get::<_, String>(4)?,
                        row.get::<_, Option<i64>>(5)?,
                        row.get::<_, Option<String>>(6)?,
                    ))
                },
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(
        (project.as_str(), stored_agent.as_deref()),
        (PROJECT, agent),
        "{name}"
    );
    assert_eq!((units, exponent), (quantity, quantity.map(|_| 0)), "{name}");

    match pricing {
        Ok(expected) => {
            assert_eq!(
                (outcome.as_str(), nanos, reason),
                ("priced", Some(expected), None),
                "{name}"
            );
            state.reconcile_budget_at(now, zone("UTC"));
            let status = dispatch_with_clock(&state, OP_LIMITS_STATUS, json!({}), || now).unwrap();
            assert_eq!(
                status["project"][PROJECT]["day"]["priced_nanos"], expected,
                "{name}"
            );
            if let Some(agent) = agent {
                assert_eq!(
                    status["alfonso"][agent]["day"]["priced_nanos"], expected,
                    "{name}"
                );
            } else {
                assert_eq!(status["alfonso"], json!({}), "{name}");
            }
        }
        Err(expected) => assert_eq!(
            (outcome.as_str(), nanos, reason.as_deref()),
            ("unpriced", None, Some(expected)),
            "{name}"
        ),
    }
}
