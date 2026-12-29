//! The rate of each measurement of a call that purchased plan credit or extra
//! usage pays for.
//!
//! The Model Catalog's credit billing rule says which of the model's ordinary
//! list rates applies. `fusiform_protocol` applies the rule to one class of
//! tokens; this module supplies what the rule needs from the recorded call. The
//! amount is then computed exactly as for an API call.

use fusiform_protocol::{CreditBillingWire, CreditUsage, RateValue};
use serde_json::json;

use super::{
    prompt_size, readable_thresholds, served_rate_key, states_own_rate, unconditional_rate,
    ChargeDecision, MeasurementPlan, PricingError, PromptSize, RateChoice, RepricePlan,
};
use crate::catalog_client::{
    billed_as_target, parse_rate_key, stated_mode_condition, BillingRateKey, CatalogSnapshot,
    RateKey,
};

/// Picks the rates of one call by the credit billing rule in force for it.
pub(super) struct CreditSelection<'a> {
    snapshot: &'a CatalogSnapshot,
    rule: &'a CreditBillingWire,
    /// The keys that say at which prompt sizes the model's token rates change.
    row_keys: Vec<&'a str>,
    /// The smallest and the largest prompt the call can have had, in tokens.
    /// They are equal when every part of the prompt was counted.
    prompt_range: [u64; 2],
}

/// The rate of one measurement, and whether its amount relies on something the
/// vendor does not state.
pub(super) struct CreditRate {
    pub(super) choice: RateChoice,
    pub(super) is_estimate: bool,
}

impl<'a> CreditSelection<'a> {
    /// `None` when the price depends on a prompt size that is not known, so the
    /// call has to be refused as an API call would be.
    pub(super) fn new(
        plan: &RepricePlan,
        snapshot: &'a CatalogSnapshot,
        rule: &'a CreditBillingWire,
    ) -> Result<Option<Self>, PricingError> {
        let keys = snapshot
            .facts
            .keys()
            .chain(snapshot.withheld_facts.keys())
            .chain(snapshot.uncertain_facts.keys());
        let thresholds = readable_thresholds(snapshot, keys.clone())?;
        let prompt = prompt_size(plan.all_measurements.iter().map(|measurement| {
            (
                measurement.role.as_str(),
                measurement.unit.as_str(),
                measurement.quantity_units,
                measurement.quantity_exponent,
            )
        }))
        .and_then(PromptSize::rounded_up);
        // A rule that keeps the base price at every size needs no size to find it.
        let base_at_every_size = rule.above_context.as_deref() == Some(CreditBillingWire::BASE);
        if !base_at_every_size {
            let may_cross = !thresholds.is_empty()
                && prompt.is_none_or(|prompt| thresholds.iter().any(|at| prompt > *at));
            let size_of_one_request = prompt.is_some()
                && plan.one_request
                && plan
                    .all_measurements
                    .iter()
                    .all(|measurement| measurement.price_selectors.is_empty());
            if may_cross && !size_of_one_request {
                return Ok(None);
            }
        }
        Ok(Some(Self {
            snapshot,
            rule,
            // An unknown condition activates no threshold, as in ordinary pricing.
            row_keys: keys
                .filter(|key| {
                    parse_rate_key(key).is_ok_and(|key| key.has_only_known_token_selectors())
                })
                .map(String::as_str)
                .collect(),
            prompt_range: prompt.map_or([0, u64::MAX], |prompt| [prompt; 2]),
        }))
    }

    pub(super) fn rate_for(
        &self,
        measurement: &MeasurementPlan,
        mode: Option<&str>,
        window: Option<&str>,
    ) -> CreditRate {
        let role = measurement.role.as_str();
        let own = self.rate(measurement, self.select(measurement, role, mode), window);
        // The model's own billing rule comes before the credit rule.
        let billed_as = match role {
            "reasoning" => Some("output"),
            "cache_write" => Some("input"),
            _ => None,
        }
        .filter(|_| measurement.unit == "token" && self.snapshot.has_base_billing_rule(role));
        if let Some(target) = billed_as {
            if !states_own_rate(self.snapshot, role, own.choice.key.as_deref()) {
                let selected = self.select(measurement, target, mode);
                return self.rate(measurement, selected, window);
            }
        }
        match own
            .choice
            .base_key
            .as_deref()
            .and_then(|key| self.tier_target(key))
        {
            Some(_) if self.rule.billed_as.contains_key("rate.input") => {
                self.rate(measurement, self.select(measurement, "input", mode), window)
            }
            Some(target) => self.rate(measurement, Some((target, own.is_estimate)), window),
            None => own,
        }
    }

    /// Adds the rule that chose the rate to the charge's catalog evidence. A
    /// charge without such evidence stays without it.
    pub(super) fn record_rule(&self, decision: &mut ChargeDecision, is_estimate: bool) {
        if let Some(entry) = decision.catalog_entry_mut() {
            entry["credit_billing"] = json!({
                "provider_id": self.rule.provider_id,
                "auth_method": self.rule.auth_method,
                "established_at_ms": self.rule.established_at_ms,
                "price_is_estimated": is_estimate,
            });
        }
    }

    /// The conditions of the rate that prices the measurement as `role`, by the
    /// protocol's own selector. `None` when the rule names a key that cannot
    /// price this measurement, or when the unknown prompt size decides the rate.
    fn select(
        &self,
        measurement: &MeasurementPlan,
        role: &str,
        mode: Option<&str>,
    ) -> Option<(RateKey, bool)> {
        let measured = unconditional_rate(measurement, role)?;
        let level = stated_mode_condition(mode);
        let [low, high] = self.prompt_range.map(|prompt_tokens| {
            self.rule.rate_key(
                CreditUsage {
                    class: &measured.key,
                    lifetime: measured.ttl,
                    level,
                    prompt_tokens,
                },
                self.row_keys.iter().copied(),
            )
        });
        if low.key != high.key {
            return None;
        }
        let rate = parse_rate_key(&low.key).ok()?;
        let describes_measurement =
            rate.unit == measured.unit && rate.selectors.get("mode").map(String::as_str) == level;
        describes_measurement.then_some((rate, low.is_estimate || high.is_estimate))
    }

    /// The key that the catalog serves for the selected conditions together
    /// with the media producer's selectors and the price window.
    fn rate(
        &self,
        measurement: &MeasurementPlan,
        selected: Option<(RateKey, bool)>,
        window: Option<&str>,
    ) -> CreditRate {
        let Some((rate, is_estimate)) = selected else {
            return CreditRate {
                choice: RateChoice {
                    key: None,
                    base_key: None,
                },
                is_estimate: false,
            };
        };
        let mut base = format!("rate.{}", rate.role);
        if let Some(unit) = rate.unit {
            base.push_str(&format!(".per_{unit}"));
        }
        let mut selectors = rate.selectors;
        selectors.extend(measurement.price_selectors.clone());
        let served =
            |selectors| served_rate_key(self.snapshot, rate.role, rate.unit, &base, selectors);
        let base_key = served(selectors.clone());
        let key = match window.filter(|_| rate.unit.is_none()) {
            Some(window) => {
                selectors.insert("window".into(), window.into());
                served(selectors)
            }
            None => base_key.clone(),
        };
        CreditRate {
            choice: RateChoice { key, base_key },
            is_estimate,
        }
    }

    /// The input rate that a cache write's own rate above a threshold is billed
    /// as, when the model's row says so.
    fn tier_target(&self, key: &str) -> Option<RateKey> {
        if self.snapshot.withheld_facts.contains_key(key)
            || self.snapshot.uncertain_facts.contains_key(key)
        {
            return None;
        }
        let entry = self.snapshot.facts.get(key)?;
        let Ok(RateValue::BilledAs { key: target }) = serde_json::from_value(entry.clone()) else {
            return None;
        };
        match billed_as_target(key, &target)? {
            BillingRateKey::InputAboveContext(_) => parse_rate_key(&target).ok(),
            BillingRateKey::Input | BillingRateKey::Output => None,
        }
    }
}
