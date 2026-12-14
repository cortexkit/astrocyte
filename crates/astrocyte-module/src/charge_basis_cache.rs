use std::sync::{Arc, RwLock};

use astrocyte_core::{charge_basis::ChargeBasisFacts, multiplier::PlanPriceSource};
use fusiform_protocol::PlanPricesRequest;

#[derive(Default)]
pub(crate) struct ChargeBasisCache(RwLock<Option<(i64, Arc<ChargeBasisFacts>)>>);

impl ChargeBasisCache {
    pub(crate) fn snapshot(&self) -> Option<(i64, Arc<ChargeBasisFacts>)> {
        self.0
            .read()
            .expect("charge-basis cache lock poisoned")
            .clone()
    }

    /// Only the catalog refresher updates the cache. Intake can continue using
    /// the last good snapshot while the refresher waits for the peer.
    pub(crate) fn refresh(
        &self,
        source: &dyn PlanPriceSource,
        rates_version: i64,
    ) -> Result<(), String> {
        if self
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
        let facts = ChargeBasisFacts::from_catalog(response)?;
        *self.0.write().expect("charge-basis cache lock poisoned") =
            Some((rates_version, Arc::new(facts)));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::Mutex};

    use astrocyte_core::{catalog_client::CatalogCallError, fact::ChargeBasis};
    use fusiform_protocol::PlanPricesResponse;

    use super::*;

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

    #[test]
    fn charge_basis_cache_refreshes_by_rates_version_and_retains_last_good_reply() {
        let current: PlanPricesResponse = serde_json::from_str(include_str!(
            "../../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
        ))
        .unwrap();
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
        let cache = ChargeBasisCache::default();
        assert!(cache.refresh(&peer, 1).is_err());
        assert!(cache.snapshot().is_none());

        cache.refresh(&peer, 1).unwrap();
        cache.refresh(&peer, 1).unwrap();
        assert!(cache.refresh(&peer, 2).is_err());
        let (version, facts) = cache.snapshot().unwrap();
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

        cache.refresh(&peer, 2).unwrap();
        assert!(peer.0.lock().unwrap().is_empty());
        let (version, facts) = cache.snapshot().unwrap();
        assert_eq!(version, 2);
        assert_eq!(
            facts.pair_at("synthetic-billing", "oauth", at_ms),
            Some(ChargeBasis::SubscriptionIncluded)
        );
        assert_eq!(facts.plan_at("openai", "plus", at_ms), None);
    }
}
