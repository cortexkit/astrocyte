use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use fusiform_protocol::{CatalogGetRequest, CatalogGetResponse, StatusRequest, StatusResponse};

use super::*;

/// Input at $8 per million tokens, and at $16 above a prompt of 272,000.
struct TieredCatalog;

impl CatalogConnection for TieredCatalog {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        Ok(serde_json::from_value(json!({
            "source":"fake", "catalog_version":1, "model_count":1, "era_count":1,
            "recent_polls":[], "history_begins_at_ms":0
        }))
        .unwrap())
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let rate = |units: i64| {
            json!({"state":"priced", "units":units, "exponent":9, "currency":"USD",
                "unit_provenance":{"kind":"stated"}})
        };
        let facts = json!({
            "rate.input": rate(8_000_000_000),
            "rate.input.above_context.272000": rate(16_000_000_000),
        });
        let key = format!(
            "{}/{}",
            request.provider_id.unwrap(),
            request.model_id.unwrap()
        );
        Ok(serde_json::from_value(json!({
            "source":"fake", "resolved_at_ms":request.at_ms.unwrap(), "catalog_version":1,
            "models":{key:facts}, "withheld":[], "uncertain":[]
        }))
        .unwrap())
    }
}

/// A call with a long prompt that was refused before the ledger could choose a
/// price above the threshold. Repricing it brings its cost into the month, and
/// repricing it again changes nothing.
#[test]
fn budget_month_follows_a_reprice_of_an_old_refused_long_prompt() {
    let state = test_state();
    let id = dispatch(
        &state,
        OP_EVENT_INGEST,
        json!({
            "producer":"thalamus-harness", "producer_ref":"long-prompt", "provider":"openai",
            "model":"gpt-6.3-astra", "occurred_at_ms":NOW, "charge_basis":"metered_api",
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture",
                "quantity_units":300_000,"quantity_exponent":0}]
        }),
    )
    .unwrap()["event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    state
        .ordered_write(|tx| {
            tx.execute(
                "UPDATE usage_event SET pricing_generation=1 WHERE event_id=?1",
                [&id],
            )
            .and_then(|_| {
                tx.execute(
                    "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
                         charge_basis,basis_covered,unpriced_reason,catalog_source,resolved_at_ms,
                         origin,recorded_at_ms)
                     SELECT event_key,'input','token',1,'unpriced','metered_api',0,'rate_tiered',
                         'fake',?2,'pricing_pass',?2 FROM usage_event WHERE event_id=?1",
                    params![id, NOW],
                )
            })
            .map(|_| ((), true))
            .map_err(|error| error.to_string())
        })
        .unwrap();
    state
        .install_catalog(Some(
            CatalogClient::connect(Arc::new(TieredCatalog)).unwrap(),
        ))
        .unwrap();
    // The month's priced spend, and the paid calls without a known price.
    let shown = || {
        reconcile_and_compare(&state);
        let status =
            crate::ops::dispatch_with_clock(&state, "spend.limits.status", json!({}), || NOW)
                .unwrap();
        (
            status["overall"]["month"]["priced_nanos"].as_i64().unwrap(),
            status["unresolved_unmatched_metered_calls"]
                .as_i64()
                .unwrap(),
        )
    };
    let charges = || {
        state
            .with_conn(|conn| {
                conn.query_row("SELECT count(*) FROM priced_charge", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap()
    };
    assert_eq!((shown(), charges()), ((0, 1), 1));

    let reply = dispatch(&state, OP_EVENT_REPRICE, json!({"event_id":id})).unwrap();
    assert_eq!(reply["measurements_repriced"], 1);
    // 300,000 tokens at $16 per million.
    assert_eq!((shown(), charges()), ((4_800_000_000, 0), 2));

    let (code, _) = dispatch(&state, OP_EVENT_REPRICE, json!({"event_id":id})).unwrap_err();
    assert_eq!(code, "already_priced");
    assert_eq!((shown(), charges()), ((4_800_000_000, 0), 2));
}
