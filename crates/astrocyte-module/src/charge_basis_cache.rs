use std::sync::{Arc, RwLock};

use astrocyte_core::{charge_basis::ChargeBasisFacts, multiplier::PlanPriceSource};
use fusiform_protocol::PlanPricesRequest;
use rusqlite::Connection;

use crate::state::{now_ms, SharedState};

#[derive(Default)]
pub(crate) struct ChargeBasisCache(RwLock<Option<(i64, Arc<ChargeBasisFacts>)>>);

impl ChargeBasisCache {
    pub(crate) fn snapshot(&self) -> Option<(i64, Arc<ChargeBasisFacts>)> {
        self.0
            .read()
            .expect("charge-basis cache lock poisoned")
            .clone()
    }

    pub(crate) fn load(&self, conn: &Connection) -> Result<(), String> {
        if let Some((version, facts)) = ChargeBasisFacts::load_cached(conn)? {
            self.replace(version, facts);
        }
        Ok(())
    }

    /// Forget the facts. The stored copy is dropped separately.
    pub(crate) fn clear(&self) {
        *self.0.write().expect("charge-basis cache lock poisoned") = None;
    }

    fn replace(&self, rates_version: i64, facts: ChargeBasisFacts) {
        *self.0.write().expect("charge-basis cache lock poisoned") =
            Some((rates_version, Arc::new(facts)));
    }
}

impl SharedState {
    /// Only the catalog refresher updates the cache. Intake can continue using
    /// the last good snapshot while the refresher waits for the peer.
    pub(crate) fn refresh_charge_basis(
        &self,
        source: &dyn PlanPriceSource,
        rates_version: i64,
    ) -> Result<(), String> {
        let cache = self.charge_basis_cache();
        if cache
            .snapshot()
            .is_some_and(|(version, _)| version == rates_version)
        {
            return Ok(());
        }
        let response = source
            .plan_prices(PlanPricesRequest {
                provider_id: None,
                at_ms: None,
            })
            .map_err(|error| format!("plan.prices: {}: {}", error.code, error.message))?;
        let read_at_ms = now_ms();
        let facts = ChargeBasisFacts::from_catalog(response)?;
        self.ordered_write(|tx| {
            facts.publish_cached(tx, rates_version, read_at_ms)?;
            Ok(((), false))
        })?;
        cache.replace(rates_version, facts);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::Mutex};

    use astrocyte_core::{catalog_client::CatalogCallError, fact::ChargeBasis};
    use fusiform_protocol::PlanPricesResponse;
    use rusqlite::OptionalExtension;
    use serde_json::json;

    use super::*;
    use crate::{ops, state::leased_test_state};

    struct Peer(Mutex<VecDeque<Result<PlanPricesResponse, CatalogCallError>>>);

    impl PlanPriceSource for Peer {
        fn plan_prices(
            &self,
            request: PlanPricesRequest,
        ) -> Result<PlanPricesResponse, CatalogCallError> {
            assert!(request.at_ms.is_none());
            assert!(request.provider_id.is_none());
            self.0
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected catalog read")
        }
    }

    fn catalog_reply() -> PlanPricesResponse {
        serde_json::from_str(include_str!(
            "../../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
        ))
        .unwrap()
    }

    fn stored_copy(state: &SharedState) -> Option<(i64, i64, String)> {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT rates_version,read_at_ms,facts_json FROM charge_basis_cache WHERE id=1",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    #[test]
    fn charge_basis_cache_refreshes_by_rates_version_and_retains_last_good_reply() {
        let current = catalog_reply();
        let at_ms = current.resolved_at_ms;
        let no_plan_facts = PlanPricesResponse {
            plan_charge_basis: vec![],
            ..current.clone()
        };
        let unavailable = CatalogCallError {
            code: "unavailable".into(),
            message: "fixture offline".into(),
        };
        let peer = Peer(Mutex::new(VecDeque::from([
            Err(unavailable.clone()),
            Ok(current),
            Err(unavailable),
            Ok(no_plan_facts),
        ])));
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        assert!(state.refresh_charge_basis(&peer, 1).is_err());
        assert!(state.charge_basis_cache().snapshot().is_none());
        assert!(stored_copy(&state).is_none());

        state.refresh_charge_basis(&peer, 1).unwrap();
        let stored = stored_copy(&state).unwrap();
        assert_eq!(stored.0, 1);
        assert!(stored.1 > 0);
        state.refresh_charge_basis(&peer, 1).unwrap();
        assert!(state.refresh_charge_basis(&peer, 2).is_err());
        assert_eq!(stored_copy(&state), Some(stored.clone()));
        let (version, facts) = state.charge_basis_cache().snapshot().unwrap();
        assert_eq!(version, 1);
        assert_eq!(
            facts.plan_at("openai", "plus", at_ms - 1),
            Some(ChargeBasis::MeteredApi)
        );
        assert_eq!(
            facts.plan_at("openai", "plus", at_ms),
            Some(ChargeBasis::SubscriptionIncluded)
        );
        assert_eq!(
            facts.pair_at("synthetic-billing", "oauth", at_ms - 1),
            Some(ChargeBasis::MeteredApi)
        );
        assert_eq!(
            facts.pair_at("synthetic-billing", "oauth", at_ms),
            Some(ChargeBasis::SubscriptionIncluded)
        );

        state.refresh_charge_basis(&peer, 2).unwrap();
        assert!(peer.0.lock().unwrap().is_empty());
        let replacement = stored_copy(&state).unwrap();
        assert_eq!(replacement.0, 2);
        assert_ne!(replacement.2, stored.2);
        let (version, facts) = state.charge_basis_cache().snapshot().unwrap();
        assert_eq!(version, 2);
        assert_eq!(
            facts.pair_at("synthetic-billing", "oauth", at_ms),
            Some(ChargeBasis::SubscriptionIncluded)
        );
        assert_eq!(facts.plan_at("openai", "plus", at_ms), None);
    }

    fn push_and_read_basis(
        state: &SharedState,
        producer_ref: &str,
        at_ms: i64,
    ) -> (String, String, String) {
        let recorded = ops::dispatch(
            state,
            ops::OP_EVENT_INGEST,
            json!({
                "producer":"restart-fixture", "producer_ref":producer_ref,
                "provider":"synthetic-billing", "model":"fixture",
                "auth_selection":"oauth:synthetic-billing:fixture", "occurred_at_ms":at_ms,
                "charge_basis":"metered_api", "measurements":[
                    {"role":"input", "unit":"token", "kind":"raw", "source":"usage",
                     "quantity_units":1, "quantity_exponent":0}
                ]
            }),
        )
        .unwrap();
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT d.producer_basis,e.charge_basis,d.source
                     FROM usage_event e JOIN charge_basis_decision d USING(event_key)
                     WHERE e.event_id=?1",
                    [recorded["event_id"].as_str().unwrap()],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    #[test]
    fn charge_basis_cache_restart_uses_persisted_facts_on_first_push() {
        let directory = tempfile::tempdir().unwrap();
        let reply = catalog_reply();
        let at_ms = reply.resolved_at_ms;
        let state = leased_test_state(&directory);
        let peer = Peer(Mutex::new(VecDeque::from([Ok(reply)])));
        state.refresh_charge_basis(&peer, 1).unwrap();
        drop(state);

        let state = leased_test_state(&directory);
        assert_eq!(
            push_and_read_basis(&state, "first-call", at_ms),
            (
                "metered_api".into(),
                "subscription_included".into(),
                "catalog:pair".into()
            )
        );
        let (_, facts) = state.charge_basis_cache().snapshot().unwrap();
        assert_eq!(
            facts.plan_at("openai", "plus", at_ms),
            Some(ChargeBasis::SubscriptionIncluded)
        );
    }

    #[test]
    fn charge_basis_cache_restart_ignores_undecodable_facts_and_refresh_repairs_them() {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        let undecodable = r#"{"legacy":true}"#;
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO charge_basis_cache(id,rates_version,read_at_ms,facts_json)
                     VALUES(1,1,0,?1)",
                    [undecodable],
                )
                .map_err(|error| error.to_string())?;
                Ok(((), false))
            })
            .unwrap();
        drop(state);

        let state = leased_test_state(&directory);
        let reply = catalog_reply();
        let at_ms = reply.resolved_at_ms;
        assert_eq!(
            push_and_read_basis(&state, "first-call", at_ms),
            (
                "metered_api".into(),
                "metered_api".into(),
                "producer".into()
            )
        );
        assert_eq!(stored_copy(&state), Some((1, 0, undecodable.into())));

        let peer = Peer(Mutex::new(VecDeque::from([Ok(reply)])));
        state.refresh_charge_basis(&peer, 1).unwrap();
        let (version, _, json) = stored_copy(&state).unwrap();
        assert_eq!(version, 1);
        assert_ne!(json, undecodable);
        drop(state);

        let state = leased_test_state(&directory);
        assert_eq!(
            push_and_read_basis(&state, "second-call", at_ms),
            (
                "metered_api".into(),
                "subscription_included".into(),
                "catalog:pair".into()
            )
        );
    }
}
