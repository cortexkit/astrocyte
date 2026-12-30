//! Per-event API list valuation, shared by multiplier observations and reports.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::catalog_client::{
    cache_write_ttl, requested_rate_mode, stated_mode_condition, token_rate_key, BillingRateKey,
    RATE_ROLES,
};
use crate::money::MoneyError;
use crate::multiplier::{
    ContextTiers, ModelRates, ModelResolution, MultiplierError, RateState, RoleTokens,
};
use crate::pricing::{
    effective_output, is_exact_ratio, prompt_size, ActiveWindow, EffectiveOutput, PromptSize,
    WindowAt, WindowRates,
};

/// Whether an event is exactly one model call. The ledger and the list value
/// both place only such an event in a context tier.
///
/// `one_request` answers for the producers that have both kinds of events, as
/// [`EVENT_ONE_REQUEST_SQL`] does.
pub(crate) fn is_one_request(producer: &str, one_request: bool) -> bool {
    one_request || PER_REQUEST_PRODUCERS.contains(&producer)
}

/// Whether `usage_event e` is one request although other events of its producer
/// are not, given `LEFT JOIN broca_attempt_detail b`: a BROCA attempt, or one
/// request of a Goose chat. The request's reference starts with its session,
/// and the reference of a chat's total is the session alone.
pub(crate) const EVENT_ONE_REQUEST_SQL: &str = "CASE WHEN e.producer='goose'
    THEN IFNULL(instr(e.producer_ref,e.session||':')=1,0) ELSE b.event_key IS NOT NULL END";

/// Producers whose usage event is exactly one model call, so a tiered rate
/// (`.above_context.<size>`) can be decided from the event's own prompt.
/// `docs/harness-readers.md` says for each source what one event is. The others
/// may bundle many calls into one event: a Goose event can be the total of a
/// whole chat, and a BROCA run without attempt facts reaches prompts of 10.7M
/// tokens, ten times any context limit. [`EVENT_ONE_REQUEST_SQL`] finds the
/// single requests among them. The list value of the rest uses the base rate,
/// and their tokens are counted as flagged.
pub(crate) const PER_REQUEST_PRODUCERS: [&str; 7] = [
    "claude-code",
    "codex",
    "gemini",
    "omp",
    "opencode",
    "pi",
    "thalamus-harness",
];

/// `(role, unit, source, quantity units, quantity exponent)` of one measurement.
pub type MeasuredRole = (String, String, String, Option<i64>, Option<i32>);

#[derive(Debug, Clone, PartialEq)]
pub struct EventTokens {
    pub producer: String,
    pub provider: String,
    /// When the call happened. Early xAI calls count reasoning differently.
    pub occurred_at_ms: Option<i64>,
    pub model: Option<String>,
    /// The effective catalog mode, including `standard` for requested-only
    /// discounts. `None` means no mode was recorded.
    pub mode: Option<String>,
    /// See [`EVENT_ONE_REQUEST_SQL`].
    pub one_request: bool,
    pub roles: Vec<MeasuredRole>,
}

/// Exact value and diagnostics for one event, before any row-level rounding.
#[derive(Debug, Default)]
pub struct EventValuation {
    pub numerator: i128,
    pub measured_tokens: RoleTokens,
    pub tokens: RoleTokens,
    pub inclusive_output_adjustment: i64,
    pub tiered_tokens: i64,
    pub base_rate_tier_untested_tokens: i64,
    pub mode_unrecorded_tokens: i64,
    pub unpriced: Vec<UnpricedQuantity>,
}

/// A legacy diagnostic; report adapters normalize its reason separately.
#[derive(Debug)]
pub struct UnpricedQuantity {
    pub reason: String,
    pub role: String,
    pub quantity: i64,
    /// Original measurement positions, retained even when diagnostics group roles.
    pub measurements: Vec<usize>,
}

/// The closed report vocabulary; multiplier diagnostics keep their original reasons.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnvaluedReason {
    NoRate,
    Refused,
    NonUsd,
    MissingModel,
    ValuationError,
}

impl UnvaluedReason {
    fn from_diagnostic(reason: &str) -> Self {
        // Missing or unusable rates (including unit_not_priced and
        // rate_not_resolved) become no_rate only in the list-value adapter.
        // Withheld/uncertain rates and refused history segments are refused;
        // currency, a call without a model or a provider to look up, and
        // arithmetic errors stay distinct.
        match reason {
            "refused" | "rate_withheld" | "rate_uncertain" => Self::Refused,
            "non_usd" => Self::NonUsd,
            "missing_model" | "missing_catalog_identity" => Self::MissingModel,
            "valuation_error" => Self::ValuationError,
            _ => Self::NoRate,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unvalued {
    pub measurements: u64,
    pub tokens: i64,
    pub by_reason: BTreeMap<UnvaluedReason, u64>,
}

impl Unvalued {
    pub(crate) fn count(
        &mut self,
        unit: &str,
        quantity: i64,
        reason: UnvaluedReason,
    ) -> Result<(), MoneyError> {
        if quantity <= 0 {
            return Ok(());
        }
        self.measurements = self
            .measurements
            .checked_add(1)
            .ok_or(MoneyError::OutOfRange)?;
        let count = self.by_reason.entry(reason).or_default();
        *count = count.checked_add(1).ok_or(MoneyError::OutOfRange)?;
        // Only token* units contribute to unvalued.tokens. Other units
        // still count as measurements, never as tokens.
        if unit.starts_with("token") {
            self.tokens = self
                .tokens
                .checked_add(quantity)
                .ok_or(MoneyError::OutOfRange)?;
        }
        Ok(())
    }
}

/// List-value projection, still in exact nano-USD-per-million numerator units.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ListValue {
    pub numerator: i128,
    pub unvalued: Unvalued,
    pub base_rate_tier_untested_tokens: i64,
}

/// Adapt a shared valuation to report counters after rates have been fetched.
/// A failed event contributes no partial value and counts all positive measurements.
pub fn list_value_event(
    resolution: Option<&ModelResolution>,
    event: &EventTokens,
) -> Result<ListValue, MoneyError> {
    list_value_event_with_tiers(resolution, event, None)
}

pub(crate) fn list_value_event_with_tiers(
    resolution: Option<&ModelResolution>,
    event: &EventTokens,
    context_tiers: Option<&ContextTiers>,
) -> Result<ListValue, MoneyError> {
    let valuation = value_event_with_tiers(resolution, event, context_tiers);
    let mut reasons = vec![None; event.roles.len()];
    let mut result = ListValue::default();
    match valuation {
        Ok(value) => {
            result.numerator = value.numerator;
            result.base_rate_tier_untested_tokens = value.base_rate_tier_untested_tokens;
            for diagnostic in value.unpriced {
                let reason = UnvaluedReason::from_diagnostic(&diagnostic.reason);
                for index in diagnostic.measurements {
                    reasons[index] = Some(reason);
                }
            }
        }
        Err(_) => reasons.fill(Some(UnvaluedReason::ValuationError)),
    }
    for ((_, unit, _, quantity, _), reason) in event.roles.iter().zip(reasons) {
        if let (Some(quantity), Some(reason)) = (quantity, reason) {
            result.unvalued.count(unit, *quantity, reason)?;
        }
    }
    Ok(result)
}

type TokenQuantities<'a> = BTreeMap<(&'a str, Option<&'static str>), i64>;

pub(crate) fn event_quantities<'a>(
    event: &'a EventTokens,
    measured: &mut RoleTokens,
    inclusive_output_adjustment: &mut i64,
    count_unpriced: &mut impl FnMut(&str, &str, i64, &[usize]) -> Result<(), MultiplierError>,
) -> Result<TokenQuantities<'a>, MultiplierError> {
    // Quantities retain role and lifetime so split writes cannot overwrite
    // one another. A quantity that is not a whole token count
    // cannot be valued and is counted by reason.
    let mut quantities = TokenQuantities::new();
    let mut output_source = None;
    for (index, (role, unit, source, units, exponent)) in event.roles.iter().enumerate() {
        // Missing quantities exclude the hour even for an unsupported unit;
        // absence is unknown usage, not evidence of a zero-sized measurement.
        if units.is_none() || exponent.is_none() {
            count_unpriced("missing_quantity", role, units.unwrap_or(0), &[index])?;
            continue;
        }
        let ttl = (role == "cache_write")
            .then(|| cache_write_ttl(unit))
            .flatten();
        if unit != "token" && ttl.is_none() {
            count_unpriced(
                "unit_not_priced",
                &format!("{role}/{unit}"),
                units.unwrap_or(0),
                &[index],
            )?;
            continue;
        }
        match (units, exponent) {
            (Some(units), Some(0)) => {
                measured.add(role, *units)?;
                if role == "output" {
                    output_source = Some(source.as_str());
                }
                if RATE_ROLES.contains(&role.as_str()) {
                    quantities.insert((role.as_str(), ttl), *units);
                } else {
                    count_unpriced("unrecognized_role", role, *units, &[index])?;
                }
            }
            (None, _) => count_unpriced("missing_quantity", role, 0, &[index])?,
            (Some(units), Some(_)) => {
                count_unpriced("fractional_quantity", role, *units, &[index])?
            }
            (Some(units), None) => count_unpriced("missing_quantity", role, *units, &[index])?,
        }
    }
    // Some BROCA output counts include reasoning tokens. Remove that overlap
    // once, using the ledger's rule, for both valuation and token counts on
    // either side of quota coverage.
    if let (Some(output), Some(source)) =
        (quantities.get(&("output", None)).copied(), output_source)
    {
        let reasoning = quantities.get(&("reasoning", None)).copied();
        match effective_output(
            &event.producer,
            Some(&event.provider),
            event.occurred_at_ms,
            source,
            output,
            reasoning,
        ) {
            EffectiveOutput::AsStored => {}
            EffectiveOutput::ReasoningRemoved(effective) => {
                quantities.insert(("output", None), effective);
                let removed = output
                    .checked_sub(effective)
                    .ok_or(MoneyError::OutOfRange)?;
                *inclusive_output_adjustment = inclusive_output_adjustment
                    .checked_add(removed)
                    .ok_or(MoneyError::OutOfRange)?;
            }
            EffectiveOutput::ReasoningExceedsOutput => {
                // Output below its own reasoning cannot be made disjoint.
                count_unpriced(
                    "inclusive_output_below_reasoning",
                    "output",
                    output,
                    &quantity_measurements(event, "output", None),
                )?;
                count_unpriced(
                    "inclusive_output_below_reasoning",
                    "reasoning",
                    reasoning.unwrap_or(0),
                    &quantity_measurements(event, "reasoning", None),
                )?;
                quantities.remove(&("output", None));
                quantities.remove(&("reasoning", None));
            }
        }
    }
    Ok(quantities)
}

fn quantity_measurements(event: &EventTokens, role: &str, ttl: Option<&str>) -> Vec<usize> {
    event
        .roles
        .iter()
        .enumerate()
        .filter_map(|(index, (measured_role, unit, _, units, exponent))| {
            let measured_ttl = (measured_role == "cache_write")
                .then(|| cache_write_ttl(unit))
                .flatten();
            (measured_role == role
                && units.is_some()
                && *exponent == Some(0)
                && (unit == "token" || measured_ttl.is_some())
                && measured_ttl == ttl)
                .then_some(index)
        })
        .collect()
}

/// The rate that prices one measurement of a call.
pub(crate) struct SelectedRate<'a> {
    /// The role of the rate: another one than measured when a billing rule
    /// names it.
    pub(crate) role: &'a str,
    /// The conditions in the rate's key; none for the base rate.
    pub(crate) selectors: BTreeMap<String, String>,
    /// The rate, `None` when the catalog serves none, or the reason why no other
    /// rate stands in for it.
    state: Result<Option<&'a RateState>, &'static str>,
}

/// Picks the rate of each measurement by the call's prompt, mode and cache
/// lifetime. The list value and the ledger both use it, so that they price a
/// call above a context threshold by the same rates.
pub(crate) struct RateSelection<'a> {
    rates: &'a ModelRates,
    context_tiers: Option<&'a ContextTiers>,
    /// `None` when the event sums up several requests, whose sizes are unknown.
    prompt: Option<PromptSize>,
    stated_mode: Option<&'a str>,
    reasoning_rule: bool,
    cache_write_rule: bool,
}

impl<'a> RateSelection<'a> {
    pub(crate) fn new(
        rates: &'a ModelRates,
        prompt: Option<PromptSize>,
        stated_mode: Option<&'a str>,
    ) -> Self {
        Self {
            rates,
            context_tiers: None,
            prompt,
            stated_mode,
            reasoning_rule: matches!(
                rates.base.get("reasoning"),
                Some(RateState::BilledAs {
                    key: BillingRateKey::Output
                })
            ),
            cache_write_rule: matches!(
                rates.base.get("cache_write"),
                Some(RateState::BilledAs {
                    key: BillingRateKey::Input
                })
            ),
        }
    }

    /// The rate for a measurement of `role`, after the catalog's billing rules.
    pub(crate) fn select(&self, role: &'a str, ttl: Option<&str>) -> SelectedRate<'a> {
        let selected = self.of_role(role, ttl);
        if role == "reasoning" && self.reasoning_rule {
            match selected.state {
                // A specific reasoning verdict takes precedence over the base rule.
                Ok(Some(state)) if !matches!(state, RateState::BilledAs { .. }) => selected,
                _ => self.of_role("output", ttl),
            }
        } else if role == "cache_write" && ttl.is_none() {
            match selected.state {
                // A tier rule names its precise input key. A different input
                // tier might otherwise be selected for the same prompt.
                Ok(Some(RateState::BilledAs {
                    key: BillingRateKey::InputAboveContext(threshold),
                })) => SelectedRate {
                    role: "input",
                    selectors: BTreeMap::from([("above_context".into(), threshold.to_string())]),
                    state: Ok(self
                        .rates
                        .tiers
                        .get(threshold)
                        .and_then(|rates| rates.get("input"))),
                },
                Ok(Some(RateState::BilledAs {
                    key: BillingRateKey::Input,
                })) => self.of_role("input", ttl),
                Ok(None) | Err(_) if self.cache_write_rule => self.of_role("input", ttl),
                _ => selected,
            }
        } else {
            selected
        }
    }

    /// The rate of a call inside a price window: the key of the rate outside it
    /// with the window's name added. As in ledger pricing, no other rate stands
    /// in for a missing window rate, and one that isn't the base rate times the
    /// window's multiplier is not used.
    ///
    /// `crossed` says whether the prompt exceeds any threshold of the model.
    /// Below all of them, a served window rate of the measured role wins over
    /// the catalog's rule that bills the role as another.
    fn select_in_window(
        &self,
        role: &'a str,
        ttl: Option<&str>,
        crossed: bool,
        windows: &'a WindowRates,
        window: &ActiveWindow,
    ) -> Result<&'a RateState, &'static str> {
        let windowed = |outside: &SelectedRate<'_>| {
            let mut selectors = outside.selectors.clone();
            selectors.insert("window".into(), window.name.clone());
            windows.rates.get(&token_rate_key(outside.role, &selectors))
        };
        let outside = if crossed {
            self.select(role, ttl)
        } else {
            let own = self.of_role(role, ttl);
            let billed_as = match role {
                "reasoning" if self.reasoning_rule => Some("output"),
                "cache_write" if self.cache_write_rule && ttl.is_none() => Some("input"),
                _ => None,
            };
            let own_is_served = windowed(&own).is_some_and(
                |state| !matches!(state, RateState::Unpriced { reason } if reason == "no_rate"),
            );
            match billed_as {
                Some(target) if !own_is_served => self.of_role(target, ttl),
                _ => own,
            }
        };
        let state = windowed(&outside).ok_or("no_rate")?;
        if let RateState::Priced { units_per_million } = state {
            let exact = matches!(outside.state, Ok(Some(RateState::Priced { units_per_million: base }))
                if is_exact_ratio((*base, 0), (*units_per_million, 0), window.multiplier));
            if !exact {
                return Err("rate_uncertain");
            }
        }
        Ok(state)
    }

    /// The rate of `role` itself. It uses its own largest exceeded threshold.
    fn of_role(&self, role: &'a str, ttl: Option<&str>) -> SelectedRate<'a> {
        let rates = self.rates;
        let tier = self.prompt.and_then(|prompt| match self.context_tiers {
            Some(tiers) => tiers.for_role(role, prompt, self.stated_mode),
            None => rates.context_tier_for_role(role, prompt, self.stated_mode),
        });
        let mut selectors = BTreeMap::new();
        if let Some(ttl) = ttl {
            selectors.insert("ttl".into(), ttl.into());
        }
        if let Some(mode) = self.stated_mode {
            selectors.insert("mode".into(), mode.into());
        }
        if let Some(threshold) = tier {
            selectors.insert("above_context".into(), threshold.to_string());
        }
        let exact = rates.conditional.get(&token_rate_key(role, &selectors));
        let state = match (ttl, self.stated_mode, tier) {
            // A lifetime is a measurement dimension, never a hint to use the
            // vendor's default write price or a less-specific condition set.
            (Some(_), _, _) => Ok(exact),
            // Without a complete mode/tier rate, neither condition's
            // price alone describes the recorded request.
            (None, Some(_), Some(_)) => exact.map(Some).ok_or("mode_rate_above_tier"),
            // A stated mode is priced at its own rate or not at all.
            (None, Some(mode), None) => Ok(rates.modes.get(mode).and_then(|rates| rates.get(role))),
            // A role without a crossed tier uses its base rate. Conditional
            // tiers alone do not supply an unconditional tier price.
            (None, None, _) => Ok(tier
                .and_then(|threshold| rates.tiers.get(&threshold))
                .and_then(|tier_rates| tier_rates.get(role))
                .or_else(|| {
                    selectors.clear();
                    rates.base.get(role)
                })),
        };
        SelectedRate {
            role,
            selectors,
            state,
        }
    }
}

/// Value one event without mutating a multiplier line or rounding its numerator.
pub fn value_event(
    resolution: Option<&ModelResolution>,
    event: &EventTokens,
) -> Result<EventValuation, MultiplierError> {
    value_event_with_tiers(resolution, event, None)
}

fn value_event_with_tiers(
    resolution: Option<&ModelResolution>,
    event: &EventTokens,
    context_tiers: Option<&ContextTiers>,
) -> Result<EventValuation, MultiplierError> {
    let mut value = EventValuation::default();
    let mut count_unpriced = |reason: &str, role: &str, quantity: i64, measurements: &[usize]| {
        value.unpriced.push(UnpricedQuantity {
            reason: reason.into(),
            role: role.into(),
            quantity,
            measurements: measurements.to_vec(),
        });
        Ok::<_, MultiplierError>(())
    };
    let quantities = event_quantities(
        event,
        &mut value.measured_tokens,
        &mut value.inclusive_output_adjustment,
        &mut count_unpriced,
    )?;
    for ((role, _), quantity) in &quantities {
        value.tokens.add(role, *quantity)?;
    }
    let mut count_quantity = |reason: &str, role: &str, ttl: Option<&str>, quantity: i64| {
        count_unpriced(
            reason,
            role,
            quantity,
            &quantity_measurements(event, role, ttl),
        )
    };
    let event_total = quantities.values().try_fold(0_i64, |sum, quantity| {
        sum.checked_add(*quantity).ok_or(MoneyError::OutOfRange)
    })?;

    if event.model.is_none() {
        for ((role, ttl), quantity) in &quantities {
            count_quantity("missing_model", role, *ttl, *quantity)?;
        }
        return Ok(value);
    }
    let model_rates = match resolution {
        Some(ModelResolution::Rates(model_rates)) => model_rates,
        Some(ModelResolution::Unpriceable { reason }) => {
            for ((role, ttl), quantity) in &quantities {
                count_quantity(reason, role, *ttl, *quantity)?;
            }
            return Ok(value);
        }
        None => {
            for ((role, ttl), quantity) in &quantities {
                count_quantity("rate_not_resolved", role, *ttl, *quantity)?;
            }
            return Ok(value);
        }
    };

    // The time of the call decides whether a window's rates price it. When that
    // can't be decided, ledger pricing refuses the call's tokens, and no rate
    // values them here either.
    let windows = model_rates.windows.as_deref();
    let placed = windows
        .zip(event.occurred_at_ms)
        .map(|(windows, at_ms)| windows.place(at_ms));
    let undecided = match &placed {
        Some(Err(reason)) => Some(reason.as_str()),
        Some(Ok(WindowAt::Undecidable)) => Some("rate_uncertain"),
        _ => None,
    };
    if let Some(reason) = undecided {
        for ((role, ttl), quantity) in &quantities {
            count_quantity(reason, role, *ttl, *quantity)?;
        }
        return Ok(value);
    }

    // Tier: decided from this event's own prompt, and only where one event is
    // one call. Each role uses its own largest exceeded threshold.
    // The prompt is read from the event's measurements as stored, including
    // lifetime-split cache writes, using the ledger's prompt-size function.
    let per_request = is_one_request(&event.producer, event.one_request);
    let prompt =
        prompt_size(event.roles.iter().map(|(role, unit, _, units, exponent)| {
            (role.as_str(), unit.as_str(), *units, *exponent)
        }));
    if per_request && !model_rates.tiers.is_empty() && prompt.is_none() {
        // A prompt measurement with no usable quantity leaves the prompt's
        // size unknown, so neither the base nor a tier rate can be chosen.
        // Ledger pricing refuses the same request as `rate_tiered`.
        for ((role, ttl), quantity) in &quantities {
            count_quantity("rate_tiered", role, *ttl, *quantity)?;
        }
        return Ok(value);
    }
    let event_tier = if per_request {
        prompt.and_then(|prompt| {
            model_rates
                .tiers
                .iter()
                .rev()
                .find(|(threshold, _)| prompt.exceeds(**threshold))
        })
    } else {
        if !model_rates.tiers.is_empty() {
            value.base_rate_tier_untested_tokens = value
                .base_rate_tier_untested_tokens
                .checked_add(event_total)
                .ok_or(MoneyError::OutOfRange)?;
        }
        None
    };
    if event_tier.is_some() {
        // Count the whole event when its prompt crosses any model threshold.
        value.tiered_tokens = value
            .tiered_tokens
            .checked_add(event_total)
            .ok_or(MoneyError::OutOfRange)?;
    }
    // A non-standard effective mode uses only that mode's rates. Count calls
    // with no recorded mode separately when a mode-specific rate exists.
    let requested_mode = model_rates.requested_mode.as_deref();
    let mode = event
        .mode
        .as_deref()
        .or(requested_mode.map(requested_rate_mode));
    let stated_mode = stated_mode_condition(mode);
    if mode.is_none() && !model_rates.modes.is_empty() {
        value.mode_unrecorded_tokens = value
            .mode_unrecorded_tokens
            .checked_add(event_total)
            .ok_or(MoneyError::OutOfRange)?;
    }
    let mut selection =
        RateSelection::new(model_rates, prompt.filter(|_| per_request), stated_mode);
    selection.context_tiers = context_tiers;
    for ((role, ttl), quantity) in quantities {
        if quantity == 0 {
            continue;
        }
        let state = match (windows, &placed) {
            (Some(windows), Some(Ok(WindowAt::Inside(window)))) => selection
                .select_in_window(role, ttl, event_tier.is_some(), windows, window)
                .map(Some),
            _ => selection.select(role, ttl).state,
        };
        match state {
            Ok(Some(RateState::Priced { units_per_million })) => {
                let product = i128::from(*units_per_million)
                    .checked_mul(i128::from(quantity))
                    .ok_or(MoneyError::OutOfRange)?;
                value.numerator = value
                    .numerator
                    .checked_add(product)
                    .ok_or(MoneyError::OutOfRange)?;
            }
            Ok(Some(RateState::Unpriced { reason })) => {
                count_quantity(reason, role, ttl, quantity)?
            }
            Err(reason) => count_quantity(reason, role, ttl, quantity)?,
            Ok(Some(RateState::BilledAs { .. }) | None) => {
                count_quantity("no_rate", role, ttl, quantity)?
            }
        }
    }
    Ok(value)
}
