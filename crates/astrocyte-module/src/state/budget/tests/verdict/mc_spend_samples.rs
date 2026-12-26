use super::*;
use crate::ops::OP_LIMITS_STATUS;
use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use fusiform_protocol::{CatalogGetRequest, CatalogGetResponse, StatusRequest, StatusResponse};
use std::sync::{atomic::AtomicBool, Arc};

mod card_never_vectors;

const MC_SET: &str = "mc-spend-report-samples-v1";
const PROJECT: &str = "pj-spend-sample";
const AGENT: &str = "ag-spend-sample";

#[test]
fn mc_spend_report_samples_match_the_published_checksums() {
    assert_checksums(
        MC_SET,
        "c73a0fc30438d1d4ab05831f6079b86d36c7cd97bcec667d310a3dd005c7fbeb",
    );
}

struct VoyageCatalog;

impl CatalogConnection for VoyageCatalog {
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
        if request.provider_id.as_deref() == Some("voyage") {
            // Token rates are quoted per million tokens.
            match request.model_id.as_deref() {
                Some("voyage-4") => {
                    models["voyage/voyage-4"] = json!({"rate.input":rate(60_000_000)})
                }
                Some("rerank-2.5") => {
                    models["voyage/rerank-2.5"] = json!({"rate.input":rate(50_000_000)})
                }
                _ => {}
            }
        }
        Ok(serde_json::from_value(json!({
            "source":"fixture", "resolved_at_ms":request.at_ms.unwrap(), "catalog_version":1,
            "models":models, "withheld":[], "uncertain":[]
        }))
        .unwrap())
    }
}

#[test]
fn mc_spend_report_voyage_embedding_upkeep_prices_to_the_project_only() {
    assert_replay(
        "voyage-embedding-upkeep.request.json",
        Some(12),
        None,
        Ok(720),
    );
}

#[test]
fn mc_spend_report_voyage_rerank_search_prices_to_the_agent_and_project() {
    assert_replay(
        "voyage-rerank-search.request.json",
        Some(23),
        Some(AGENT),
        Ok(1_150),
    );
}

#[test]
fn mc_spend_report_voyage_embedding_no_usage_preserves_unknown_quantity() {
    assert_replay(
        "voyage-embedding-no-usage.request.json",
        None,
        None,
        Err("missing_quantity"),
    );
}

#[test]
fn mc_spend_report_other_endpoint_embedding_records_without_a_rate() {
    assert_replay(
        "other-endpoint-embedding.request.json",
        Some(12),
        None,
        Err("no_catalog_coverage"),
    );
}

fn assert_replay(
    name: &str,
    quantity: Option<i64>,
    agent: Option<&str>,
    pricing: Result<i64, &str>,
) {
    let sample = read_sample(MC_SET, name);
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

    let catalog = CatalogClient::connect(Arc::new(VoyageCatalog)).unwrap();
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
