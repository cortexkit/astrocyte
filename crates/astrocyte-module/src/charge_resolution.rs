//! Resolves what a recorded call costs, for the pricing pass, the operator's
//! operations and decisions that waited for the Model Catalog.
//!
//! A call that purchased plan credit or extra usage pays for also needs the
//! catalog's credit billing timeline. A timeline that has not been read says
//! nothing about the call, so the call waits. A timeline that was read and holds
//! no rule for the call is an answer, and the call is stored as unpriced.

use std::sync::Arc;

use astrocyte_core::{
    catalog_client::{CatalogCallError, CatalogClient, CatalogClientError},
    charge_basis::ChargeBasisFacts,
    pricing::PricingError,
    subscription::{self, ResolvedSubscriptionReprice, SubscriptionError, SubscriptionRepricePlan},
};

use crate::state::SharedState;

impl SharedState {
    /// Resolve a plan read earlier. This may call the catalog, so the caller
    /// must hold no store or budget lock.
    pub(crate) fn resolve_charges(
        &self,
        plan: &SubscriptionRepricePlan,
        catalog: Option<&CatalogClient>,
    ) -> Result<ResolvedSubscriptionReprice, SubscriptionError> {
        self.resolve_charge_plan(plan, catalog, false)
    }

    pub(crate) fn resolve_charges_for_pass(
        &self,
        plan: &SubscriptionRepricePlan,
        catalog: Option<&CatalogClient>,
    ) -> Result<ResolvedSubscriptionReprice, SubscriptionError> {
        self.resolve_charge_plan(plan, catalog, true)
    }

    fn resolve_charge_plan(
        &self,
        plan: &SubscriptionRepricePlan,
        catalog: Option<&CatalogClient>,
        pricing_pass: bool,
    ) -> Result<ResolvedSubscriptionReprice, SubscriptionError> {
        let Some(catalog) = catalog else {
            return if pricing_pass {
                subscription::resolve_pricing_pass(plan, None, None)
            } else {
                subscription::resolve_reprice_without_catalog(plan)
            };
        };
        if !plan.needs_credit_billing() {
            return if pricing_pass {
                subscription::resolve_pricing_pass(plan, Some(catalog), None)
            } else {
                subscription::resolve_reprice(plan, catalog)
            };
        }
        let facts = self.credit_billing_facts()?;
        let resolved = if pricing_pass {
            subscription::resolve_pricing_pass(plan, Some(catalog), Some(&facts))
        } else {
            subscription::resolve_reprice_with_credit_billing(plan, catalog, &facts)
        }?;
        // The rule and the rates must come from one period of trust in the
        // catalog. A change of trust drops the facts, and only the rates' reply
        // is checked against the new period.
        if !Arc::ptr_eq(&facts, &self.credit_billing_facts()?) {
            return Err(credit_billing_not_ready());
        }
        Ok(resolved)
    }

    /// [`Self::resolve_charges`] for a request that did not come from the
    /// refresher, whose passes check the catalog's trust when they start.
    pub(crate) fn resolve_charges_for_operator(
        &self,
        plan: &SubscriptionRepricePlan,
    ) -> Result<ResolvedSubscriptionReprice, SubscriptionError> {
        let catalog = self.catalog_client();
        if catalog.is_some() && plan.needs_credit_billing() {
            // The trust check can invalidate the saved credit billing timeline.
            self.check_catalog_trust();
        }
        self.resolve_charges(plan, catalog.as_ref())
    }

    fn credit_billing_facts(&self) -> Result<Arc<ChargeBasisFacts>, SubscriptionError> {
        self.charge_basis_cache()
            .snapshot()
            .map(|(_, facts)| facts)
            .filter(|facts| facts.has_credit_billing_timeline())
            .filter(|_| self.catalog_trust().waiting().is_none())
            .ok_or_else(credit_billing_not_ready)
    }
}

/// The same kind of failure as a catalog that cannot be reached: nothing is
/// written, a queued call stays queued, and trying again later can succeed.
fn credit_billing_not_ready() -> SubscriptionError {
    let error = CatalogCallError {
        code: fusiform_protocol::CODE_UNAVAILABLE.into(),
        message: "the Model Catalog's credit billing rules have not been read yet; try again later"
            .into(),
    };
    SubscriptionError::Pricing(PricingError::Catalog(CatalogClientError::Call(error)))
}
