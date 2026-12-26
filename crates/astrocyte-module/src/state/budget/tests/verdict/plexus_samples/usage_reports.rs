use super::*;
use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use fusiform_protocol::{CatalogGetRequest, CatalogGetResponse, StatusRequest, StatusResponse};
use std::sync::{atomic::AtomicBool, Arc};

const USAGE_SET: &str = "plexus-usage-reports-v1";
const REQUEST_NANOS: i64 = 5_000_000;
const PER_RESULT_NANOS: i64 = 1_000_000;

#[test]
fn plexus_usage_report_samples_match_the_published_checksums() {
    assert_checksums(
        USAGE_SET,
        "cab197d91d4b211ffd92bec1a0a3b24e591270703410f46723f0d9baaeab811a",
    );
}

struct SearchCatalog {
    per_result: bool,
}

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
        let rate = |units| {
            json!({
                "state":"priced", "units":units, "exponent":9, "currency":"USD",
                "per":1, "increment":{"kind":"none"}, "minimum_quantity":{"kind":"none"},
                "unit_provenance":{"kind":"stated"}
            })
        };
        // The connector uses exa_rest/search, which has no rate in this catalog.
        let mut models = json!({});
        if request.provider_id.as_deref() == Some("exa")
            && request.model_id.as_deref() == Some("search")
        {
            let mut rates = json!({"rate.request.per_request": rate(REQUEST_NANOS)});
            if self.per_result {
                rates["rate.output.per_result"] = rate(PER_RESULT_NANOS);
            }
            models["exa/search"] = rates;
        }
        Ok(serde_json::from_value(json!({
            "source":"fixture", "resolved_at_ms":request.at_ms.unwrap(), "catalog_version":1,
            "models":models, "withheld":[], "uncertain":[]
        }))
        .unwrap())
    }
}

pub(super) fn run_pricing(state: &SharedState, now: i64, per_result: bool) -> usize {
    let catalog = CatalogClient::connect(Arc::new(SearchCatalog { per_result })).unwrap();
    state.install_catalog(Some(catalog)).unwrap();
    crate::refresher::price_unpriced_events(state, now, &AtomicBool::new(false)).unwrap()
}

fn capture(name: &str) -> (Value, i64) {
    let report = read_sample(USAGE_SET, name);
    assert_eq!(report["method"], OP_EVENT_INGEST, "{name}");
    let occurred = report["params"]["occurred_at_ms"].as_i64().unwrap();
    (report, occurred)
}

#[test]
fn plexus_usage_report_unheld_samples_preserve_attribution_without_a_link() {
    let state = test_state();
    let mut connector = None;
    for (name, agent, project) in [
        ("search-no-owner-1.request.json", "example-head", None),
        ("search-no-owner-2.request.json", "example-head", None),
        (
            "connector-invoke.request.json",
            "example-alfonso",
            Some("example-project"),
        ),
    ] {
        let (report, occurred) = capture(name);
        let reply = send(&state, name, &report, occurred);
        assert_eq!(reply["disposition"], "recorded", "{name}");
        let event_id = reply["event_id"].as_str().unwrap();
        let (request, linked, stored_agent, stored_project) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT s.budget_request_id, l.request_id, s.agent_id, s.project_id
                     FROM usage_event e JOIN budget_event_stamp s ON s.event_id=e.event_key
                     LEFT JOIN budget_event_link l ON l.event_id=e.event_key WHERE e.event_id=?1",
                    [event_id],
                    |row| {
                        Ok((
                            row.get::<_, Option<String>>(0)?,
                            row.get::<_, Option<String>>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, Option<String>>(3)?,
                        ))
                    },
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!((request, linked), (None, None), "{name}");
        assert_eq!(
            (stored_agent.as_str(), stored_project.as_deref()),
            (agent, project),
            "{name}"
        );
        if name == "connector-invoke.request.json" {
            connector = Some((event_id.to_owned(), occurred));
        }
    }

    let (event_id, occurred) = connector.unwrap();
    assert_eq!(run_pricing(&state, occurred + 1, false), 3);
    assert_eq!(
        stored_measurement(&state, &event_id, "request"),
        (
            "request".into(),
            "billed".into(),
            1,
            Some("unpriced".into()),
            None,
            Some("no_catalog_coverage".into())
        )
    );
}

type StoredMeasurement = (
    String,
    String,
    i64,
    Option<String>,
    Option<i64>,
    Option<String>,
);

fn stored_measurement(state: &SharedState, event_id: &str, role: &str) -> StoredMeasurement {
    state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT m.unit,m.kind,m.quantity_units,c.outcome,c.charge_nanos,c.unpriced_reason
                 FROM usage_event e JOIN measurement m ON m.event_key=e.event_key
                 LEFT JOIN priced_charge c ON c.event_key=e.event_key AND c.role=m.role AND c.unit=m.unit
                 WHERE e.event_id=?1 AND m.role=?2",
                [event_id, role],
                |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

#[test]
fn plexus_usage_report_held_samples_settle_at_the_catalog_rates() {
    // Both samples name exa/search, so each needs its own catalog and ledger.
    for (name, per_result, result_kind, result_nanos, total_nanos) in [
        (
            "search-held.request.json",
            false,
            "observed",
            None,
            5_000_000,
        ),
        (
            "search-held-per-result.request.json",
            true,
            "billed",
            Some(2_000_000),
            7_000_000,
        ),
    ] {
        let state = test_state();
        let (report, occurred) = capture(name);
        let params = &report["params"];
        let request_id = params["budget_request_id"].as_str().unwrap();
        let agent = params["owner"]["agent_id"].as_str().unwrap();
        let project = params["owner"]["project_id"].as_str().unwrap();
        limits(&state, json!({"overall":{"day_usd":0.02}}));
        state.reconcile_budget_at(occurred - 1, zone("UTC"));
        let allowed = verdict(
            &state,
            json!({
                "request_id":request_id, "kind":"search", "est_cost_nanos":ESTIMATE,
                "agent_id":agent, "project_id":project,
            }),
            occurred - 1,
        );
        let hold_id = hold(&allowed);
        assert!(state.flush_budget_mirror().unwrap());

        let reply = send(&state, name, &report, occurred);
        assert_eq!(reply["disposition"], "recorded", "{name}");
        let event_id = reply["event_id"].as_str().unwrap();
        let retry = send(&state, name, &report, occurred + 1);
        assert_eq!(retry["disposition"], "exact_redelivery", "{name}");
        assert_eq!(retry["event_id"], event_id, "{name}");
        assert_report_link(&state, event_id, (request_id, hold_id, agent, project));

        let released = dispatch_with_clock(
            &state,
            OP_BUDGET_RELEASE,
            json!({"hold_id":hold_id}),
            || occurred + 2,
        )
        .unwrap();
        assert_eq!(released, json!({"released":true}), "{name}");
        let closed_at = state.with_budget_ledger(|ledger, _, _| {
            let hold = ledger.holds.by_request(request_id).unwrap();
            assert!(hold.is_released(), "{name}");
            hold.deadline_ms()
        });
        assert_day_totals(&state, closed_at, 0, ESTIMATE);

        assert_eq!(run_pricing(&state, closed_at, per_result), 1, "{name}");
        assert_eq!(
            stored_measurement(&state, event_id, "request"),
            (
                "request".into(),
                "billed".into(),
                1,
                Some("priced".into()),
                Some(5_000_000),
                None
            ),
            "{name}"
        );
        assert_eq!(
            stored_measurement(&state, event_id, "output"),
            (
                "result".into(),
                result_kind.into(),
                2,
                result_nanos.map(|_| "priced".into()),
                result_nanos,
                None
            ),
            "{name}"
        );
        assert_day_totals(&state, closed_at, total_nanos, 0);
    }
}

fn assert_report_link(state: &SharedState, event_id: &str, expected: (&str, &str, &str, &str)) {
    let linked: (String, String, String, String) = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT l.request_id, h.hold_id, l.agent_id, l.project_id
                 FROM usage_event e JOIN budget_event_link l ON l.event_id=e.event_key
                 JOIN budget_hold h ON h.request_id=l.request_id WHERE e.event_id=?1",
                [event_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(
        (
            linked.0.as_str(),
            linked.1.as_str(),
            linked.2.as_str(),
            linked.3.as_str()
        ),
        expected
    );
}

fn assert_day_totals(state: &SharedState, now: i64, priced: u64, estimated: u64) {
    state.reconcile_budget_at(now, zone("UTC"));
    let status = dispatch_with_clock(state, OP_LIMITS_STATUS, json!({}), || now).unwrap();
    let day = &status["overall"]["day"];
    assert_eq!(day["priced_nanos"], priced);
    assert_eq!(day["held_nanos"], 0);
    assert_eq!(day["estimated_nanos"], estimated);
}
