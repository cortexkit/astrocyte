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
        if cache.snapshot().is_some_and(|(version, facts)| {
            version == rates_version && facts.has_credit_billing_timeline()
        }) {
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

/// A successful plan read with no credit rules is different from a catalog
/// that hasn't answered yet. Exercise the normal cache and restart path.
#[cfg(test)]
pub(crate) fn read_credit_timeline(
    state: &SharedState,
    rates_version: i64,
    rules: serde_json::Value,
) -> Result<(), String> {
    use astrocyte_core::catalog_client::CatalogCallError;
    use fusiform_protocol::PlanPricesResponse;

    struct Timeline(PlanPricesResponse);
    impl PlanPriceSource for Timeline {
        fn plan_prices(
            &self,
            _: PlanPricesRequest,
        ) -> Result<PlanPricesResponse, CatalogCallError> {
            Ok(self.0.clone())
        }
    }

    let mut reply: serde_json::Value = serde_json::from_str(include_str!(
        "../../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
    ))
    .unwrap();
    reply["credit_billing"] = rules;
    let reply = serde_json::from_value(reply).unwrap();
    state.refresh_charge_basis(&Timeline(reply), rates_version)
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::Mutex};

    use astrocyte_core::{
        catalog_client::{CatalogCallError, CatalogConnection},
        fact::ChargeBasis,
    };
    use fusiform_protocol::{
        catalog_trust::catalog_trust_path, CatalogGetRequest, CatalogGetResponse,
        CreditBillingWire, PlanPricesResponse, StatusRequest, StatusResponse,
    };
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

    impl CatalogConnection for Peer {
        fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
            panic!("unexpected status read")
        }

        fn catalog_get(
            &self,
            _: CatalogGetRequest,
        ) -> Result<CatalogGetResponse, CatalogCallError> {
            panic!("unexpected prices read")
        }
    }

    fn catalog_reply() -> PlanPricesResponse {
        serde_json::from_str(include_str!(
            "../../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
        ))
        .unwrap()
    }

    fn reply_with_credit() -> PlanPricesResponse {
        let mut reply = catalog_reply();
        reply.credit_billing = serde_json::from_value(json!([{
            "provider_id": "synthetic-billing", "auth_method": "oauth", "basis": "list_price",
            "billed_as": {"rate.cache_write": "rate.input"}, "above_context": "base",
            "unstated": ["above_context"], "established_at_ms": reply.resolved_at_ms + 1,
            "source": {"ref": "fixture", "quote": "List rates apply"},
        }]))
        .unwrap();
        reply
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
        let current = reply_with_credit();
        let at_ms = current.resolved_at_ms;
        let credit = current.credit_billing[0].clone();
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
        assert_eq!(
            facts.credit_at("synthetic-billing", "oauth", at_ms + 1),
            Some(&credit)
        );
    }

    #[test]
    fn charge_basis_cache_rejects_bad_credit_replies_without_replacing_last_good_facts() {
        let current = reply_with_credit();
        let credit = current.credit_billing[0].clone();
        let start = credit.established_at_ms;
        let mut overlapping = catalog_reply();
        overlapping.credit_billing = vec![
            credit.clone(),
            CreditBillingWire {
                established_at_ms: start + 1,
                ..credit.clone()
            },
        ];
        let mut malformed = catalog_reply();
        malformed.credit_billing = vec![CreditBillingWire {
            until_ms: Some(start - 1),
            ..credit.clone()
        }];
        let peer = Peer(Mutex::new(VecDeque::from([
            Ok(current),
            Ok(overlapping),
            Ok(malformed),
        ])));
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        state.refresh_charge_basis(&peer, 1).unwrap();
        let stored = stored_copy(&state);
        for _ in 0..2 {
            assert_eq!(
                state.refresh_charge_basis(&peer, 2).unwrap_err(),
                "invalid credit billing timeline"
            );
            assert_eq!(stored_copy(&state), stored);
            let (version, facts) = state.charge_basis_cache().snapshot().unwrap();
            assert_eq!(version, 1);
            assert_eq!(
                facts.credit_at("synthetic-billing", "oauth", start),
                Some(&credit)
            );
        }
        assert!(peer.0.lock().unwrap().is_empty());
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
        let reply = reply_with_credit();
        let at_ms = reply.resolved_at_ms;
        let credit = reply.credit_billing[0].clone();
        let start = credit.established_at_ms;
        let state = leased_test_state(&directory);
        let peer = Peer(Mutex::new(VecDeque::from([Ok(reply)])));
        state.refresh_charge_basis(&peer, 1).unwrap();
        let (_, facts) = state.charge_basis_cache().snapshot().unwrap();
        assert_eq!(
            facts.credit_at("synthetic-billing", "oauth", start - 1),
            None
        );
        assert_eq!(
            facts.credit_at("synthetic-billing", "oauth", start),
            Some(&credit)
        );
        drop(state);

        let state = leased_test_state(&directory);
        state.refresh_charge_basis(&peer, 1).unwrap();
        let (_, facts) = state.charge_basis_cache().snapshot().unwrap();
        assert_eq!(
            facts.credit_at("synthetic-billing", "oauth", start - 1),
            None
        );
        assert_eq!(
            facts.credit_at("synthetic-billing", "oauth", start),
            Some(&credit)
        );
        assert_eq!(
            push_and_read_basis(&state, "first-call", start),
            (
                "metered_api".into(),
                "subscription_included".into(),
                "catalog:pair".into()
            )
        );
        assert_eq!(
            facts.plan_at("openai", "plus", at_ms),
            Some(ChargeBasis::SubscriptionIncluded)
        );
    }

    #[test]
    fn charge_basis_cache_legacy_snapshot_retries_same_version_after_failure() {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        let reply = catalog_reply();
        let at_ms = reply.resolved_at_ms;
        let mut legacy =
            serde_json::to_value(ChargeBasisFacts::from_catalog(reply.clone()).unwrap()).unwrap();
        legacy.as_object_mut().unwrap().remove("credit_billing");
        let legacy = legacy.to_string();
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO charge_basis_cache(id,rates_version,read_at_ms,facts_json)
                     VALUES(1,1,0,?1)",
                    [&legacy],
                )
                .map_err(|error| error.to_string())?;
                Ok(((), false))
            })
            .unwrap();
        drop(state);

        let state = leased_test_state(&directory);
        let (_, facts) = state.charge_basis_cache().snapshot().unwrap();
        assert!(!facts.has_credit_billing_timeline());
        assert_eq!(
            push_and_read_basis(&state, "legacy-call", at_ms),
            (
                "metered_api".into(),
                "subscription_included".into(),
                "catalog:pair".into()
            )
        );
        let peer = Peer(Mutex::new(VecDeque::from([
            Err(CatalogCallError {
                code: "unavailable".into(),
                message: "fixture offline".into(),
            }),
            Ok(reply),
        ])));
        assert!(state.refresh_charge_basis(&peer, 1).is_err());
        assert_eq!(stored_copy(&state), Some((1, 0, legacy)));
        let (version, facts) = state.charge_basis_cache().snapshot().unwrap();
        assert_eq!(version, 1);
        assert!(!facts.has_credit_billing_timeline());
        assert_eq!(
            facts.pair_at("synthetic-billing", "oauth", at_ms),
            Some(ChargeBasis::SubscriptionIncluded)
        );

        state.refresh_charge_basis(&peer, 1).unwrap();
        assert!(peer.0.lock().unwrap().is_empty());
        let (version, _, json) = stored_copy(&state).unwrap();
        assert_eq!(version, 1);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&json).unwrap()["credit_billing"],
            json!([])
        );
        state.refresh_charge_basis(&peer, 1).unwrap();
        drop(state);

        let state = leased_test_state(&directory);
        state.refresh_charge_basis(&peer, 1).unwrap();
        let (_, facts) = state.charge_basis_cache().snapshot().unwrap();
        assert!(facts.has_credit_billing_timeline());
        assert_eq!(facts.credit_at("synthetic-billing", "oauth", at_ms), None);
    }

    #[test]
    fn charge_basis_cache_trust_change_drops_credit_from_memory_and_disk() {
        let directory = tempfile::tempdir().unwrap();
        let data_dir = directory.path();
        let state = leased_test_state(&directory);
        let path = catalog_trust_path(data_dir);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let reply = reply_with_credit();
        let credit = reply.credit_billing[0].clone();
        let start = credit.established_at_ms;
        let peer = Arc::new(Peer(Mutex::new(VecDeque::from([Ok(reply)]))));
        let set_trust = |id: &str, since_ms: i64| {
            std::fs::write(
                &path,
                json!({
                    "format": "cortexkit-catalog-trust/v1", "state": "verified",
                    "id": id, "since_ms": since_ms, "key_list_seq": 1, "reason": "fixture",
                })
                .to_string(),
            )
            .unwrap();
            state
                .configure_catalog_trust(data_dir, peer.clone())
                .unwrap();
        };
        set_trust("00000000000000000000000000000001", 0);
        state.refresh_charge_basis(peer.as_ref(), 1).unwrap();
        let (_, facts) = state.charge_basis_cache().snapshot().unwrap();
        assert_eq!(
            facts.credit_at("synthetic-billing", "oauth", start),
            Some(&credit)
        );
        assert!(stored_copy(&state).is_some());

        set_trust("00000000000000000000000000000002", 1);
        assert!(state.charge_basis_cache().snapshot().is_none());
        assert!(stored_copy(&state).is_none());
        drop(state);

        let state = leased_test_state(&directory);
        assert!(state.charge_basis_cache().snapshot().is_none());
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
