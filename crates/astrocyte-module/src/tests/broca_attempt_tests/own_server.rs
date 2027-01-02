use super::*;

const OWN_KEY: &str = "apikey:own-7k2v9m";

/// The Model Catalog's row for a model on a person's own server: ordinary prices,
/// as the person entered them. Cached input without a price of its own costs as much
/// as input, and thinking is billed as output.
struct OwnCatalog {
    input: i64,
    output: i64,
}

impl CatalogConnection for OwnCatalog {
    fn catalog_status(&self, request: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        RateCatalog {
            fast: false,
            ultrafast: false,
            tiered: false,
        }
        .catalog_status(request)
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        assert_eq!(request.provider_id.as_deref(), Some("own-7k2v9m"));
        let rate = |units: i64| {
            json!({"state":"priced", "units":units, "exponent":9, "currency":"USD",
                "unit_provenance":{"kind":"stated"}})
        };
        Ok(serde_json::from_value(json!({
            "source":"own", "resolved_at_ms":request.at_ms.unwrap(), "catalog_version":1,
            "models":{"own-7k2v9m/model-fixture":{
                "rate.input":rate(self.input), "rate.output":rate(self.output),
                "rate.cache_read":rate(self.input),
                "rate.reasoning":{"state":"billed_as", "key":"rate.output"},
                "billing.costs_nothing":self.input == 0
            }},
            "withheld":[], "uncertain":[]
        }))
        .unwrap())
    }
}

/// A step on a person's own model server costs what the person entered, or nothing,
/// with and without a key, and counts toward a limit that names the server.
#[test]
fn broca_steps_on_an_own_model_server_cost_the_entered_price() {
    use crate::ops::{dispatch_with_clock, OP_LIMITS_STATUS};

    let vectors =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/broca-own-models-turn-v1");
    let mut steps = ["attempt-with-key.json", "attempt-without-key.json"].map(|name| {
        serde_json::from_slice::<Value>(&std::fs::read(vectors.join(name)).unwrap()).unwrap()
    });
    // Such servers also report cached and thinking tokens.
    for step in &mut steps {
        let usage = &mut step["usage_by_model"][0]["usage"];
        usage["cached_input_tokens"] = json!(4);
        usage["reasoning_tokens"] = json!(1);
    }
    let at = steps[1]["sent_at_ms"].as_i64().unwrap() + 1_000;
    // Each step has 12 input, 4 cached and 3 output tokens, one of them thinking.
    for (input, output, nanos) in [(0, 0, 0), (2_000_000_000, 5_000_000_000, 47_000)] {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "own", 1);
        append_values(&path, &steps);
        let state = test_state();
        let mut config = state.desired_config();
        config.spend_limits =
            serde_json::from_value(json!({"sign_in":{OWN_KEY:{"day_usd":1}}})).unwrap();
        state.publish_desired(config, 1);
        assert_eq!(drain(&state, &path).events_recorded, 2);
        assert!(set_aside_rows(&state).is_empty());

        let catalog = CatalogClient::connect(Arc::new(OwnCatalog { input, output })).unwrap();
        state.install_catalog(Some(catalog)).unwrap();
        crate::refresher::price_unpriced_events(&state, at, &AtomicBool::new(false)).unwrap();
        let bills = read_rows(
            &state,
            "SELECT e.provider,e.resolved_credential,e.charge_basis,
                    count(c.charge_nanos),sum(c.charge_nanos),max(c.unpriced_reason)
               FROM usage_event e JOIN priced_charge c USING(event_key)
              GROUP BY event_key ORDER BY e.occurred_at_ms",
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    (row.get::<_, i64>(3)?, row.get::<_, i64>(4)?),
                    row.get::<_, Option<String>>(5)?,
                ))
            },
        );
        let bill = (
            "own-7k2v9m".to_owned(),
            OWN_KEY.to_owned(),
            "metered_api".to_owned(),
            (4, nanos),
            None,
        );
        assert_eq!(bills, [bill.clone(), bill]);

        state.reconcile_budget_in_utc_for_test(at);
        let limits = dispatch_with_clock(&state, OP_LIMITS_STATUS, json!({}), || at).unwrap();
        assert_eq!(
            limits["sign_in"][OWN_KEY]["day"]["priced_nanos"],
            2 * nanos,
            "{limits}"
        );
    }
}
