//! Spending limits and operator reprices use only the prices at the call's time.

use std::sync::atomic::{AtomicBool, Ordering};

use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use fusiform_protocol::{
    CatalogGetRequest, CatalogGetResponse, HistoryRequest, HistoryResponse, StatusRequest,
    StatusResponse,
};
use serde_json::Value;

use super::*;
use crate::refresher::{price_unpriced_events, MultiplierStage};

const HOUR: i64 = 3_600_000;

/// Learns `anthropic/claude` once `known` is set. Its record gives the model a price
/// of $5 per million tokens from `first_ms` on.
struct LearningCatalog {
    first_ms: i64,
    known: AtomicBool,
}

impl LearningCatalog {
    fn install(state: &SharedState, first_ms: i64) -> Arc<Self> {
        let catalog = Arc::new(Self {
            first_ms,
            known: AtomicBool::new(false),
        });
        let client = CatalogClient::connect(catalog.clone()).unwrap();
        state.install_catalog(Some(client)).unwrap();
        catalog
    }

    fn rate() -> Value {
        json!({"state":"priced","units":PRICE,"exponent":9,"currency":"USD",
            "unit_provenance":{"kind":"stated"}})
    }

    fn check_known(&self) -> Result<(), CatalogCallError> {
        if self.known.load(Ordering::SeqCst) {
            return Ok(());
        }
        Err(CatalogCallError {
            code: "no_coverage".into(),
            message: "unknown model".into(),
        })
    }
}

impl CatalogConnection for LearningCatalog {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        let version = 1 + i64::from(self.known.load(Ordering::SeqCst));
        Ok(serde_json::from_value(json!({
            "source":"fake","catalog_version":version,"model_count":0,"era_count":0,
            "recent_polls":[],"history_begins_at_ms":1,"rates_version":version,
        }))
        .unwrap())
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        self.check_known()?;
        let models = match request.at_ms {
            Some(at) if at < self.first_ms => json!({}),
            _ => json!({"anthropic/claude": {"rate.input": Self::rate()}}),
        };
        Ok(serde_json::from_value(json!({
            "source":"fake","resolved_at_ms":request.at_ms.unwrap_or(self.first_ms),
            "catalog_version":2,"models":models,"withheld":[],"uncertain":[],"overridden":[],
        }))
        .unwrap())
    }

    fn catalog_history(
        &self,
        request: HistoryRequest,
        _: Duration,
    ) -> Result<HistoryResponse, CatalogCallError> {
        self.check_known()?;
        Ok(serde_json::from_value(json!({
            "source":"fake","provider_id":request.provider_id,"model_id":request.model_id,
            "fact_prefix":"rate.","eras":[],"served_by_key":{"rate.input":[
                {"from_ms":1,"until_ms":self.first_ms,"state":"absent"},
                {"from_ms":self.first_ms,"until_ms":null,"state":"value","value":Self::rate()},
            ]},
        }))
        .unwrap())
    }
}

fn price_queue(state: &SharedState) -> usize {
    price_unpriced_events(state, NOW, &AtomicBool::new(false)).unwrap()
}

fn read_timelines(state: &SharedState) {
    let mut stage = MultiplierStage::new(None);
    stage.tick(state, false, NOW);
    for _ in 0..10 {
        if !stage.rates_behind() {
            return;
        }
        stage.fill_rates(state);
    }
    panic!("the rate timelines did not settle");
}

/// Outcome, reason and nanodollars of the current charge.
fn current_charge(state: &SharedState, id: &str) -> (String, Option<String>, Option<i64>) {
    let reply = dispatch(state, "spend.charge.explain", json!({"event_id":id})).unwrap();
    let charges = reply["measurements"][0]["charges"].as_array().unwrap();
    let charge = charges
        .iter()
        .find(|charge| charge["current"] == true)
        .unwrap();
    (
        charge["outcome"].as_str().unwrap().into(),
        charge["unpriced_reason"].as_str().map(str::to_owned),
        charge["charge_nanos"].as_i64(),
    )
}

#[test]
fn limits_count_only_calls_at_or_after_their_dated_price() {
    let state = test_state();
    let first_ms = NOW - HOUR;
    let catalog = LearningCatalog::install(&state, first_ms);
    let earlier = [
        first_ms - 60_000,
        first_ms - 24 * HOUR,
        first_ms - 72 * HOUR,
    ]
    .map(|at| ingest(&state, &at.to_string(), at, "metered_api"));
    let exact = ingest(&state, "at-start", first_ms, "metered_api");
    assert_eq!(price_queue(&state), 4);
    read_timelines(&state);
    let unpriced = |status: &Value| status["unresolved_unmatched_metered_calls"].clone();
    let status = || {
        crate::ops::dispatch_with_clock(&state, "spend.limits.status", json!({}), || NOW).unwrap()
    };
    let refused = ("unpriced".into(), Some("no_catalog_coverage".into()), None);
    for id in earlier.iter().chain([&exact]) {
        assert_eq!(current_charge(&state, id), refused);
    }
    assert_eq!(
        reconcile_and_compare(&state).scopes[&Scope::Overall].day_nanos,
        0
    );
    assert_eq!(unpriced(&status()), 3);

    // The catalog gets the model. Nothing is recorded or repriced by hand.
    catalog.known.store(true, Ordering::SeqCst);
    read_timelines(&state);
    assert_eq!(price_queue(&state), 1);
    for id in &earlier {
        assert_eq!(current_charge(&state, id), refused);
    }
    assert_eq!(
        current_charge(&state, &exact),
        ("priced".into(), None, Some(PRICE))
    );
    assert_eq!(
        reconcile_and_compare(&state).scopes[&Scope::Overall].day_nanos,
        i128::from(PRICE)
    );
    assert_eq!(unpriced(&status()), 2);
    assert_eq!(price_queue(&state), 0);
}

#[test]
fn an_operators_reprice_leaves_calls_before_the_dated_price_unpriced() {
    let state = test_state();
    let first_ms = NOW - HOUR;
    let catalog = LearningCatalog::install(&state, first_ms);
    let calls = [
        first_ms - 72 * HOUR,
        first_ms - 24 * HOUR,
        first_ms - 60_000,
        first_ms,
    ]
    .map(|at| ingest(&state, &at.to_string(), at, "metered_api"));
    price_queue(&state);
    catalog.known.store(true, Ordering::SeqCst);
    read_timelines(&state);
    for id in &calls {
        dispatch(&state, OP_EVENT_REPRICE, json!({"event_id":id})).unwrap();
    }
    let [day_three, day_one, minute_one, exact] = calls.map(|id| current_charge(&state, &id));
    let refused = ("unpriced".into(), Some("no_catalog_coverage".into()), None);
    assert_eq!(
        [day_three, day_one, minute_one],
        [refused.clone(), refused.clone(), refused]
    );
    assert_eq!(exact, ("priced".into(), None, Some(PRICE)));
}

/// The first pass over the rate timelines after the update looks at the calls that
/// are already there. The timeline itself doesn't change then.
#[test]
fn a_rate_pass_retries_old_refusals_for_a_due_timeline_once() {
    let state = test_state();
    let now = now_ms();
    let catalog = LearningCatalog::install(&state, now - 28 * 24 * HOUR);
    let id = ingest(
        &state,
        "before-the-update",
        now - 21 * 24 * HOUR,
        "metered_api",
    );
    price_queue(&state);
    catalog.known.store(true, Ordering::SeqCst);
    read_timelines(&state);
    let queue = |sql: &str| {
        state
            .with_conn(|conn| conn.execute(sql, []).map_err(|error| error.to_string()))
            .unwrap()
    };
    let forget = "DELETE FROM pricing_pending";
    assert_eq!(queue(forget), 1);
    read_timelines(&state);
    assert_eq!(queue(forget), 0);
    queue("UPDATE rate_model SET refused_calls_due=1");
    read_timelines(&state);
    assert_eq!(price_queue(&state), 1);
    let priced = ("priced".into(), None, Some(PRICE));
    assert_eq!(current_charge(&state, &id), priced);
}
