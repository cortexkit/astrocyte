//! Per-measurement pricing and resolve-then-commit repricing.
//!
//! Pricing never performs network I/O while a SQLite transaction or store mutex
//! is held. The public read, resolve, and commit phases are separate so serving
//! code can release the store before calling fusiform and can reject a stale
//! resolution under the event's pricing generation.

use crate::store::{execute_cached, query_row_cached};
use std::collections::BTreeMap;

use fusiform_protocol::money::{Increment, MinimumQuantity};
use fusiform_protocol::{
    Amount, CreditBillingWire, Floor, RateValue, UnpricedReason as ProtocolUnpricedReason,
    NANO_EXPONENT,
};
use rusqlite::{named_params, params, types::Type, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::canon::CanonError;
use crate::catalog_client::{
    cache_write_ttl, parse_rate_key, requested_rate_mode, stated_mode_condition, tier_thresholds,
    token_rate_key, CatalogClient, CatalogClientError, CatalogLookup, CatalogSnapshot, RATE_ROLES,
    RATE_UNITS,
};
use crate::charge_basis::ChargeBasisFacts;
use crate::fact::ChargeBasis;
use crate::ingest::INCLUSIVE_OUTPUT_SOURCE;
use crate::money::{round_nano_num, MoneyError, NUMERATOR_SCALE};
use crate::multiplier::{decode_rates, ModelResolution, UnreadableRate};
use crate::plan_credit::{self, PlanCredit};
use crate::valuation::{is_one_request, RateSelection, EVENT_ONE_REQUEST_SQL};

mod credit;
mod time_window;

use credit::{CreditRate, CreditSelection};

pub use time_window::{
    enqueue_rescheduled_in_tx, enqueue_time_band_seed_in_tx, ScheduledEra, WindowRates,
};
pub(crate) use time_window::{is_exact_ratio, price_terms, ActiveWindow, WindowAt};

/// Token rates quote nanodollars per million (10^6) tokens. This
/// exponent is distinct from NUMERATOR_SCALE, the millionths-of-a-nanodollar
/// scale `money` uses to round stored amounts.
const RATE_UNIT_EXPONENT: i32 = 6;
const TOKEN_RATE_PER: u64 = 1_000_000;

const INVALID_QUANTITY_RULE: &str =
    "token rates must omit per; unit rates require a positive per and positive quantity rules";
const BILLING_PLANE_RATE: &str = "billing-plane rate is unsupported on an ordinary catalog read";

// Select the pricing mode from broca_attempt_detail (b) and event_requested_mode (r).
// An unconfirmed discount cannot be counted on: price it at standard rates.
// Keep 'standard' distinct from NULL so valuation knows a mode was recorded.
pub(crate) const EVENT_PRICING_MODE_SQL: &str = "CASE
    WHEN COALESCE(b.mode,r.mode) IN ('flex','spot')
         AND (b.mode IS NULL OR (b.served_speed IS NULL AND b.served_service_tier IS NULL))
    THEN 'standard'
    ELSE COALESCE(b.mode,r.mode)
END";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnpricedReason {
    UndatedEvent,
    ChargeBasisUnknown,
    NoSubscriptionInForce,
    MissingCatalogIdentity,
    CatalogPreHistory,
    NoRate,
    /// Fusiform had no row for the model at the time of the call: it refused the
    /// dated read as not covered, or its reply held nothing for the model. Also
    /// mapped verbatim from a served rate that states this reason.
    NoCatalogCoverage,
    /// No catalog was configured, so nothing examined the model. Distinct
    /// from `NoCatalogCoverage`: that one says a catalog looked and found
    /// nothing, this one says nobody looked. The remedies belong to
    /// different people and the two must never share a string.
    CatalogUnconfigured,
    CatalogUnknownChargeBasis,
    MissingQuantity,
    RateTiered,
    RateTimeBanded,
    RateWithheld,
    RateUncertain,
    /// The provider states the rate as zero and none of its own token rates for
    /// the model is above zero, so the zero may mean "free" or "not known".
    /// Beside a token rate above zero it is a price; see [`price_stated_zero`].
    StatedZeroRequiresPolicy,
    ArithmeticOutOfRange,
    /// The catalog served a rate the serving provider did not publish,
    /// borrowed from the model's originator and marked `inherited_from`.
    /// Reference data for routing; never a charge on this provider.
    RateInherited,
}

/// Providers whose billing depends on an input no catalog row carries. Each
/// entry names the MISSING AXIS rather than the outcome, so it states what
/// would have to arrive for the entry to be deleted; a reason phrased as an
/// outcome ("goes unpriced") never does, and the next reader cannot tell
/// whether the gap is still real.
///
/// The claim is about the CATALOG PAYLOAD, never about a producer's behaviour.
/// The first version of this guard stored "fusiform does not serve the
/// time-band selector" — a sentence about another module frozen in my source,
/// which goes stale silently the day they serve it and which I am not
/// positioned to re-check. What is checkable here is what the payload carries,
/// so the gap is decided from the reply to the call's own dated read: a reply
/// whose `time_windows` hold a definition of the provider's windows in force
/// at the call's instant states the band, and the call is priced by it (see
/// `time_window`). Only a call that no served definition covers is refused,
/// which needs the catalog reply before the gap is decided. The entry is
/// obsolete once the catalog serves a definition covering every instant from
/// its effective date on; until then a reply without one (a producer older
/// than fusiform-protocol 0.107, say) still leaves the band unknown.
///
/// The reason travels WITH the provider rather than being assumed from the
/// list's existence: a second entry whose gap is a different axis must not be
/// filed under this one's reason, which would put one refusal's name on
/// another's cause.
///
/// A gap is the missing axis of the provider's per-million-token rates, so it
/// covers only measurements priced at those rates: unit `token` and the
/// cache-write lifetime units (see [`billed_per_million_tokens`]). DeepSeek's
/// peak/off-peak bands select among its token rates; a rate stated per
/// request, second or character has no band axis to be missing. The catalog
/// serves `deepseek/search`, for example, as the single key
/// `rate.request.per_request`. Those measurements are looked up like any
/// other provider's, even on an event whose token measurements are refused.
const CATALOG_COVERAGE_GAPS: &[(&str, UnpricedReason, &str, i64)] = &[(
    "deepseek",
    UnpricedReason::RateTimeBanded,
    "no `time_windows` definition in the catalog reply in force at the call's \
     instant, so a served per-million-token rate cannot be attributed to the \
     UTC band that selects it",
    // DeepSeek's peak/off-peak rates take effect at 2026-08-16 16:00 UTC:
    // https://api-docs.deepseek.com/news/news260813
    1_786_896_000_000,
)];

/// The refusal of a call's token rates when no window definition covers it.
fn coverage_gap(provider: &str, at_ms: i64) -> Option<UnpricedReason> {
    CATALOG_COVERAGE_GAPS
        .iter()
        .find(|(gap_provider, _, _, effective_from_ms)| {
            *gap_provider == provider && at_ms >= *effective_from_ms
        })
        .map(|(_, reason, _missing_axis, _)| *reason)
}

/// True for the units the catalog prices per million tokens: plain `token`
/// and the cache-write lifetime units such as `token_cache_5m`. These are the
/// only measurements a coverage gap covers; every other unit has a key of its
/// own (`rate.<role>.per_<unit>`).
fn billed_per_million_tokens(unit: &str) -> bool {
    unit == "token" || cache_write_ttl(unit).is_some()
}

impl UnpricedReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UndatedEvent => "undated_event",
            Self::ChargeBasisUnknown => "charge_basis_unknown",
            Self::NoSubscriptionInForce => "no_subscription_in_force",
            Self::MissingCatalogIdentity => "missing_catalog_identity",
            Self::CatalogPreHistory => "catalog_pre_history",
            Self::NoRate => "no_rate",
            Self::NoCatalogCoverage => "no_catalog_coverage",
            Self::CatalogUnconfigured => "catalog_unconfigured",
            Self::CatalogUnknownChargeBasis => "catalog_unknown_charge_basis",
            Self::MissingQuantity => "missing_quantity",
            Self::RateTiered => "rate_tiered",
            Self::RateTimeBanded => "rate_time_banded",
            Self::RateWithheld => "rate_withheld",
            Self::RateUncertain => "rate_uncertain",
            Self::StatedZeroRequiresPolicy => "stated_zero_requires_policy",
            Self::ArithmeticOutOfRange => "arithmetic_out_of_range",
            Self::RateInherited => "rate_inherited",
        }
    }
}

/// How many output tokens an event's `output` measurement stands for once
/// reasoning is taken out of it. See [`effective_output`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EffectiveOutput {
    /// The stored output quantity is already disjoint from reasoning (or the
    /// event has no reasoning to take out); use it as stored.
    AsStored,
    /// The stored output includes the event's reasoning; this many tokens
    /// (`output - reasoning`) are output proper.
    ReasoningRemoved(i64),
    /// The stored output includes reasoning but is smaller than it, so the
    /// event's stored output and reasoning contradict each other and no
    /// output quantity can be derived.
    ReasoningExceedsOutput,
}

/// The provider whose output BROCA first reported WITHOUT reasoning.
pub(crate) const OUTPUT_EXCLUSIVE_BEFORE_FIX_PROVIDER: &str = "xai";

/// When BROCA's first xAI fact whose output includes reasoning occurred
/// (2026-08-13T16:17:56.050Z). The last one before it is 16 hours older.
///
/// BROCA stamped the corrected facts with `usage_policy_version`, but stopped
/// in October 2026, and the stamp isn't stored on the event. The time tells
/// the two kinds apart for every fact. Measured on a ledger that holds BROCA's
/// facts from before and after that time (December 2026): reasoning exceeds
/// output in 274 of the 389 earlier xAI calls with [`INCLUSIVE_OUTPUT_SOURCE`],
/// and in none of the 886 later ones.
pub(crate) const XAI_OUTPUT_INCLUDES_REASONING_FROM_MS: i64 = 1_786_637_876_050;

/// Whether the output that BROCA reported for a call includes its reasoning.
/// A call without a time is one of BROCA's first, from before the change.
pub fn broca_output_includes_reasoning(
    provider: Option<&str>,
    occurred_at_ms: Option<i64>,
) -> bool {
    provider != Some(OUTPUT_EXCLUSIVE_BEFORE_FIX_PROVIDER)
        || occurred_at_ms.is_some_and(|at| at >= XAI_OUTPUT_INCLUDES_REASONING_FROM_MS)
}

/// The output quantity ledger pricing charges and the multiplier values for
/// one event. Both must call this so neither counts a token the other does
/// not.
///
/// BROCA's `output_tokens` includes its reasoning tokens. Facts stored after
/// the wire mapping was fixed carry output with reasoning already subtracted
/// (source `usage.output_tokens-reasoning_tokens`); facts stored before it
/// carry the inclusive count under [`INCLUSIVE_OUTPUT_SOURCE`], and stored
/// measurements are never rewritten. Priced as stored, such a fact's
/// reasoning would be charged twice: inside output and again as reasoning.
///
/// The rule applies exactly when ALL of these hold:
/// - `producer` is `broca`;
/// - [`broca_output_includes_reasoning`] holds, so not for early xAI calls;
/// - the output measurement's source is exactly [`INCLUSIVE_OUTPUT_SOURCE`];
/// - the event has a reasoning measurement with a whole token quantity
///   (`reasoning_tokens` is `Some`).
///
/// Callers pass only whole token quantities (unit `token`, exponent 0) for
/// both `output_tokens` and `reasoning_tokens`. When the rule applies, the
/// effective output is `output - reasoning`; when that is negative the result
/// is [`EffectiveOutput::ReasoningExceedsOutput`]. Otherwise the stored
/// output is used as it is.
///
/// What ledger pricing records: the output measurement row keeps the
/// inclusive quantity `o`. The output charge row's `charge_nanos` is
/// `(o - r) x rate.output`, and nothing else on the row states the
/// quantity; `o`, `r` and the output's source are on the event's own
/// measurements, so a reader recomputes the effective quantity exactly with
/// this rule. When reasoning exceeds inclusive output, the output charge row
/// is unpriced with reason `missing_quantity`, the same reason a fact mapped
/// today gets for the same contradiction (its output is stored with no
/// quantity under a `:conflicted` source). Its `catalog_entry` stays NULL
/// because that column holds only what a catalog served; the contradiction
/// is read from the same two measurements. Reasoning is still priced.
pub(crate) fn effective_output(
    producer: &str,
    provider: Option<&str>,
    occurred_at_ms: Option<i64>,
    output_source: &str,
    output_tokens: i64,
    reasoning_tokens: Option<i64>,
) -> EffectiveOutput {
    let Some(reasoning_tokens) = reasoning_tokens else {
        return EffectiveOutput::AsStored;
    };
    if producer != "broca"
        || !broca_output_includes_reasoning(provider, occurred_at_ms)
        || output_source != INCLUSIVE_OUTPUT_SOURCE
    {
        return EffectiveOutput::AsStored;
    }
    match output_tokens.checked_sub(reasoning_tokens) {
        Some(effective) if effective >= 0 => EffectiveOutput::ReasoningRemoved(effective),
        _ => EffectiveOutput::ReasoningExceedsOutput,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PricingRefusal {
    Malformed,
    NotFound,
    NoMeasurementsToPrice,
    AlreadyPriced,
    BasisUnchanged,
    PricingSuperseded,
    CatalogCurrencyMismatch,
}

impl PricingRefusal {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Malformed => "malformed",
            Self::NotFound => "not_found",
            Self::NoMeasurementsToPrice => "no_measurements_to_price",
            Self::AlreadyPriced => "already_priced",
            Self::BasisUnchanged => "basis_unchanged",
            Self::PricingSuperseded => "pricing_superseded",
            Self::CatalogCurrencyMismatch => "catalog_currency_mismatch",
        }
    }
}

#[derive(Debug)]
pub enum PricingError {
    Store(rusqlite::Error),
    Canon(CanonError),
    Catalog(CatalogClientError),
    Refused(PricingRefusal),
}

impl From<rusqlite::Error> for PricingError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(error)
    }
}

impl From<CanonError> for PricingError {
    fn from(error: CanonError) -> Self {
        Self::Canon(error)
    }
}

impl From<CatalogClientError> for PricingError {
    fn from(error: CatalogClientError) -> Self {
        Self::Catalog(error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepriceRequest {
    pub event_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RepriceOutcome {
    pub event_id: String,
    pub pricing_generation: u64,
    pub measurements_repriced: usize,
    pub measurements_preserved: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CurrentHead {
    charge_key: i64,
    outcome: HeadOutcome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HeadOutcome {
    Priced,
    Covered,
    Unpriced,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MeasurementPlan {
    role: String,
    unit: String,
    source: String,
    // Media records do not carry price selectors yet. Keeping them internal
    // lets selection stay exact without adding an unstated input contract.
    price_selectors: BTreeMap<String, String>,
    quantity_units: Option<i64>,
    quantity_exponent: Option<i32>,
    current_head: Option<CurrentHead>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepricePlan {
    basis_correction: bool,
    event_id: String,
    event_key: i64,
    producer: String,
    provider: Option<String>,
    model: Option<String>,
    account_ref: Option<String>,
    /// The credential that paid for the call: `resolved_credential` when the
    /// producer recorded it, otherwise `auth_selection`. A call with no
    /// account is matched to a credential-keyed plan by this value.
    paying_credential: Option<String>,
    occurred_at_ms: Option<i64>,
    charge_basis: ChargeBasis,
    plan_credit: Option<PlanCredit>,
    currency: Option<String>,
    pricing_generation: u64,
    /// Whether the event is exactly one request to the provider, so that its
    /// prompt decides which context tier applies.
    one_request: bool,
    /// The effective catalog mode, or `None` when no mode was recorded.
    /// A media fact's `speed_mode` takes precedence over the call mode.
    mode: Option<String>,
    /// Whether the cached timeline had a price for the call when it was read.
    had_dated_price: bool,
    targets: Vec<MeasurementPlan>,
    all_measurements: Vec<MeasurementPlan>,
    measurements_preserved: usize,
}

impl RepricePlan {
    /// Reuses the event identity captured while pricing data was loaded.
    pub(crate) fn subscription_coverage_identity(&self) -> CoverageIdentity<'_> {
        CoverageIdentity {
            provider: self.provider.as_deref(),
            account_ref: self.account_ref.as_deref(),
            paying_credential: self.paying_credential.as_deref(),
            instant_ms: self.occurred_at_ms,
            charge_basis: self.charge_basis,
        }
    }

    /// Whether a dated credit billing rule decides the price. Without the Model
    /// Catalog's credit timeline such a call can only be refused.
    pub(crate) fn needs_credit_billing(&self) -> bool {
        self.is_paid_with_credit()
            && self.occurred_at_ms.is_some()
            && self
                .targets
                .iter()
                .any(|measurement| measurement.quantity_units.is_some())
            && self.credit_sign_in().is_some()
    }

    fn is_paid_with_credit(&self) -> bool {
        self.charge_basis == ChargeBasis::MeteredApi
            && self.plan_credit.is_some_and(|credit| credit.is_paid())
    }

    /// Credit evidence was accepted at intake; the provider fixes its method.
    fn credit_sign_in(&self) -> Option<(&str, &'static str)> {
        self.plan_credit?;
        plan_credit::credit_sign_in(self.provider.as_deref())
    }
}

/// The event facts subscription coverage is decided from.
pub(crate) struct CoverageIdentity<'a> {
    pub(crate) provider: Option<&'a str>,
    pub(crate) account_ref: Option<&'a str>,
    pub(crate) paying_credential: Option<&'a str>,
    pub(crate) instant_ms: Option<i64>,
    pub(crate) charge_basis: ChargeBasis,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ChargeDecision {
    Priced {
        charge_nanos: i64,
        priced_quantity: (i128, i32),
        amount: Amount,
        floor: Floor,
        catalog_source: String,
        resolved_at_ms: i64,
        catalog_entry: Value,
    },
    Covered {
        currency: String,
    },
    Unpriced {
        reason: UnpricedReason,
        catalog_source: Option<String>,
        resolved_at_ms: Option<i64>,
        catalog_entry: Option<Value>,
    },
}

impl ChargeDecision {
    /// What the catalog sent for the rate, if the charge keeps any of it.
    fn catalog_entry_mut(&mut self) -> Option<&mut Value> {
        match self {
            Self::Priced { catalog_entry, .. }
            | Self::Unpriced {
                catalog_entry: Some(catalog_entry),
                ..
            } => Some(catalog_entry),
            Self::Covered { .. }
            | Self::Unpriced {
                catalog_entry: None,
                ..
            } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ResolvedMeasurement {
    role: String,
    unit: String,
    supersedes: Option<i64>,
    decision: ChargeDecision,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedReprice {
    event_id: String,
    pricing_generation: u64,
    charge_basis: ChargeBasis,
    measurements: Vec<ResolvedMeasurement>,
    /// The price window definitions the pricing read served, as periods of
    /// force; empty when no catalog read was made.
    scheduled_eras: Vec<ScheduledEra>,
}

impl ResolvedReprice {
    fn for_plan(plan: &RepricePlan, measurements: Vec<ResolvedMeasurement>) -> Self {
        Self {
            event_id: plan.event_id.clone(),
            pricing_generation: plan.pricing_generation,
            charge_basis: plan.charge_basis,
            measurements,
            scheduled_eras: Vec::new(),
        }
    }

    /// The periods of force of every price window definition the event's
    /// catalog read served. The pricing pass uses them to put back in the
    /// queue older calls refused before a definition covered them; see
    /// [`enqueue_rescheduled_in_tx`].
    pub fn scheduled_eras(&self) -> &[ScheduledEra] {
        &self.scheduled_eras
    }
}

pub fn read_reprice_in_tx(
    tx: &Transaction<'_>,
    event_id: &str,
) -> Result<RepricePlan, PricingError> {
    read_plan_in_tx(tx, event_id, None)
}

pub(crate) fn read_basis_correction_in_tx(
    tx: &Transaction<'_>,
    request: &crate::ingest::BasisCorrectRequest,
) -> Result<RepricePlan, PricingError> {
    if request.reason.trim().is_empty() {
        return Err(PricingError::Refused(PricingRefusal::Malformed));
    }
    read_plan_in_tx(tx, &request.event_id, Some(request.corrected_basis))
}

fn read_plan_in_tx(
    tx: &Transaction<'_>,
    event_id: &str,
    corrected_basis: Option<ChargeBasis>,
) -> Result<RepricePlan, PricingError> {
    if event_id.is_empty() {
        return Err(PricingError::Refused(PricingRefusal::Malformed));
    }
    let event_sql = |credit_fields, credit_join| {
        format!(
            "SELECT e.provider,e.model,e.account_ref,e.occurred_at_ms,e.charge_basis,e.currency,
                    e.pricing_generation,e.producer,e.event_key,e.media_facts,
                    COALESCE(e.resolved_credential,e.auth_selection),{EVENT_PRICING_MODE_SQL},
                    {EVENT_ONE_REQUEST_SQL},{credit_fields}
             FROM usage_event e LEFT JOIN broca_attempt_detail b USING(event_key)
             LEFT JOIN event_requested_mode r USING(event_key)
             {credit_join}
             WHERE e.event_id=?1"
        )
    };
    let read_event = |sql: &str| {
        query_row_cached(tx, sql, [event_id], |row| {
            let basis = row.get::<_, String>(4)?;
            let generation = row.get::<_, i64>(6)?;
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<i64>>(3)?,
                ChargeBasis::parse(&basis).ok_or_else(|| {
                    stored_integrity_error(
                        4,
                        Type::Text,
                        format!("unknown usage_event.charge_basis '{basis}'"),
                    )
                })?,
                row.get::<_, Option<String>>(5)?,
                u64::try_from(generation).map_err(|_| {
                    stored_integrity_error(
                        6,
                        Type::Integer,
                        format!("negative usage_event.pricing_generation {generation}"),
                    )
                })?,
                row.get::<_, String>(7)?,
                row.get::<_, i64>(8)?,
                crate::media::read_facts(row, 9)?,
                row.get::<_, Option<String>>(10)?,
                row.get::<_, Option<String>>(11)?,
                row.get::<_, bool>(12)?,
                PlanCredit::read_joined(row, 13)?,
            ))
        })
    };
    let event = read_event(&event_sql(
        "c.paid_credits,c.provider_paid_credits",
        "LEFT JOIN plan_credit c USING(event_key)",
    ));
    // Migration tests also price calls on a ledger that predates credit evidence.
    #[cfg(test)]
    let event = match event {
        Err(rusqlite::Error::SqliteFailure(_, Some(ref message)))
            if message == "no such table: plan_credit"
                && tx.query_row(
                    "SELECT MAX(version) FROM cortexkit_schema_version WHERE namespace='astrocyte'",
                    [],
                    |row| row.get::<_, Option<i64>>(0),
                ).is_ok_and(|version| version.is_some_and(|version| version < 119)) =>
        {
            read_event(&event_sql("NULL,NULL", ""))
        }
        other => other,
    };
    let event = event
        .optional()?
        .ok_or(PricingError::Refused(PricingRefusal::NotFound))?;

    if corrected_basis == Some(event.4) {
        // A correction that changes nothing is refused rather than recorded.
        // Every entry in a supersession chain is something a reader has to walk
        // and account for, so a chain link that restates its predecessor's
        // basis costs every future reader and tells them nothing.
        return Err(PricingError::Refused(PricingRefusal::BasisUnchanged));
    }

    let mut selectors = event
        .9
        .as_ref()
        .map(|facts| facts.selectors.clone())
        .unwrap_or_default();
    let mode = selectors.remove("speed_mode").or(event.11);
    // Both names describe one price condition. Equal statements need only one
    // selector; differing statements remain available to refuse contradictory rates.
    if mode
        .as_ref()
        .is_some_and(|mode| selectors.get("mode") == Some(mode))
    {
        selectors.remove("mode");
    }
    let mut statement = tx.prepare_cached(
        "SELECT m.role,m.unit,m.quantity_units,m.quantity_exponent,
                pc.charge_key,pc.outcome,m.source
         FROM measurement m
         LEFT JOIN priced_charge pc
           ON pc.event_key=m.event_key AND pc.role=m.role AND pc.unit=m.unit
          AND NOT EXISTS (
              SELECT 1 FROM priced_charge child WHERE child.supersedes=pc.charge_key
          )
          WHERE m.event_key=?1 AND m.kind <> 'observed'
         ORDER BY m.role,m.unit",
    )?;
    let all_measurements = statement
        .query_map([event.8], |row| {
            let charge_key = row.get::<_, Option<i64>>(4)?;
            let outcome = row.get::<_, Option<String>>(5)?;
            let current_head = match (charge_key, outcome) {
                (None, None) => None,
                (Some(charge_key), Some(outcome)) => Some(CurrentHead {
                    charge_key,
                    outcome: parse_head_outcome(&outcome)?,
                }),
                _ => {
                    return Err(stored_integrity_error(
                        5,
                        Type::Text,
                        "priced_charge head has only one of charge_key and outcome".into(),
                    ))
                }
            };
            Ok(MeasurementPlan {
                role: row.get(0)?,
                price_selectors: selectors.clone(),
                unit: row.get(1)?,
                source: row.get(6)?,
                quantity_units: row.get(2)?,
                quantity_exponent: row.get(3)?,
                current_head,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if all_measurements.is_empty() {
        return Err(PricingError::Refused(PricingRefusal::NoMeasurementsToPrice));
    }
    let targets = all_measurements
        .iter()
        .filter(|measurement| {
            corrected_basis.is_some()
                || measurement
                    .current_head
                    .as_ref()
                    .is_none_or(|head| head.outcome == HeadOutcome::Unpriced)
        })
        .cloned()
        .collect::<Vec<_>>();
    if targets.is_empty() {
        return Err(PricingError::Refused(PricingRefusal::AlreadyPriced));
    }
    let measurements_preserved = all_measurements.len() - targets.len();
    let charge_basis = corrected_basis.unwrap_or(event.4);
    let plan_credit = event.13;
    let had_dated_price = match (
        crate::rate_era::catalog_identity(event.0.as_deref(), event.1.as_deref()),
        event.3,
    ) {
        (Some((provider, model)), Some(at_ms))
            if charge_basis == ChargeBasis::MeteredApi
                && !plan_credit.is_some_and(|credit| credit.is_paid()) =>
        {
            crate::rate_era::has_dated_price(tx, provider, model, at_ms)?
        }
        _ => false,
    };
    Ok(RepricePlan {
        basis_correction: corrected_basis.is_some(),
        event_id: event_id.to_string(),
        event_key: event.8,
        one_request: is_one_request(&event.7, event.12),
        producer: event.7,
        provider: event.0,
        model: event.1,
        account_ref: event.2,
        paying_credential: event.10,
        occurred_at_ms: event.3,
        charge_basis,
        plan_credit,
        currency: event.5,
        pricing_generation: event.6,
        mode,
        had_dated_price,
        targets,
        all_measurements,
        measurements_preserved,
    })
}

/// Resolves catalog rates only after the plan-reading transaction has been released.
pub fn resolve_reprice(
    plan: &RepricePlan,
    catalog: &CatalogClient,
) -> Result<ResolvedReprice, PricingError> {
    resolve_reprice_with_catalog(plan, Some(catalog), None)
}

/// Like [`resolve_reprice`], and prices a call paid with plan credit by the
/// credit billing rule that `facts` hold for its time. The other entry points
/// know no such rule and refuse the call.
pub fn resolve_reprice_with_credit_billing(
    plan: &RepricePlan,
    catalog: &CatalogClient,
    facts: &ChargeBasisFacts,
) -> Result<ResolvedReprice, PricingError> {
    resolve_reprice_with_catalog(plan, Some(catalog), Some(facts))
}

/// Resolves a stable plan when no fusiform connection is configured. Local
/// outcomes still win, while catalog-dependent measurements become explicitly
/// unpriced rather than being silently skipped.
pub fn resolve_reprice_without_catalog(
    plan: &RepricePlan,
) -> Result<ResolvedReprice, PricingError> {
    resolve_reprice_with_catalog(plan, None, None)
}

fn resolve_reprice_with_catalog(
    plan: &RepricePlan,
    catalog: Option<&CatalogClient>,
    facts: Option<&ChargeBasisFacts>,
) -> Result<ResolvedReprice, PricingError> {
    // Undated events are refused before any coverage gap compares dates.
    let Some(occurred_at_ms) = plan.occurred_at_ms else {
        return Ok(unpriced_all(
            plan,
            UnpricedReason::UndatedEvent,
            None,
            None,
            None,
        ));
    };
    match plan.charge_basis {
        ChargeBasis::Unknown => {
            return Ok(unpriced_all(
                plan,
                UnpricedReason::ChargeBasisUnknown,
                None,
                None,
                None,
            ));
        }
        ChargeBasis::SubscriptionIncluded => {
            return Ok(unpriced_all(
                plan,
                UnpricedReason::NoSubscriptionInForce,
                None,
                None,
                None,
            ));
        }
        ChargeBasis::MeteredApi => {}
    }
    if plan
        .targets
        .iter()
        .all(|measurement| measurement.quantity_units.is_none())
    {
        return Ok(unpriced_all(
            plan,
            UnpricedReason::MissingQuantity,
            None,
            None,
            None,
        ));
    }
    let credit_rule = match plan.plan_credit.filter(PlanCredit::is_paid) {
        None => None,
        Some(credit) => {
            let rule = facts
                .zip(plan.credit_sign_in())
                .and_then(|(facts, (provider, method))| {
                    facts.credit_at(provider, method, occurred_at_ms)
                });
            if rule.is_none() {
                return Ok(refuse_missing_credit_billing(plan, credit));
            }
            rule
        }
    };
    let Some((provider, model)) =
        crate::rate_era::catalog_identity(plan.provider.as_deref(), plan.model.as_deref())
    else {
        return Ok(unpriced_all(
            plan,
            UnpricedReason::MissingCatalogIdentity,
            None,
            None,
            None,
        ));
    };
    let Some(catalog) = catalog else {
        // With no catalog there is no reply that could state the band, so a
        // gap's token measurements keep its refusal.
        let unconfigured = |rest: &RepricePlan| {
            Ok(unpriced_all(
                rest,
                UnpricedReason::CatalogUnconfigured,
                None,
                None,
                None,
            ))
        };
        return match coverage_gap(provider, occurred_at_ms) {
            Some(reason) => refuse_banded_tokens(plan, reason, unconfigured),
            None => unconfigured(plan),
        };
    };
    let (read, named) = dated_read(catalog, provider, model, occurred_at_ms)?;
    let named_plan;
    let (plan, model, evidence) = match named {
        Some((base, mode)) => {
            // The name is only a request, so a mode the record states wins.
            let requested = plan.mode.is_none().then_some(mode);
            named_plan = RepricePlan {
                mode: requested
                    .map(|mode| requested_rate_mode(mode).into())
                    .or_else(|| plan.mode.clone()),
                ..plan.clone()
            };
            let evidence = json!({"base_model": base, "requested_mode": requested});
            (&named_plan, base, Some(evidence))
        }
        None => (plan, model, None),
    };
    let lookup = |rest: &RepricePlan, window: &WindowAt| match &read {
        CatalogLookup::PreHistory { .. } => Ok(unpriced_all(
            rest,
            UnpricedReason::CatalogPreHistory,
            None,
            None,
            None,
        )),
        CatalogLookup::NoCoverage => Ok(without_row(rest)),
        CatalogLookup::Resolved(snapshot) => {
            resolve_catalog_snapshot(rest, snapshot, window, credit_rule)
        }
    };
    // Without a row no rate waits for a price window, so that comes first.
    let mut resolved = if read.has_no_row() {
        without_row(plan)
    } else {
        match time_window::place_call(read.time_windows(), provider, model, occurred_at_ms) {
            Err(reason) => {
                refuse_banded_tokens(plan, reason, |rest| lookup(rest, &WindowAt::Unscheduled))?
            }
            Ok(window) => lookup(plan, &window)?,
        }
    };
    if let Some(evidence) = evidence {
        for measurement in &mut resolved.measurements {
            if let Some(catalog_entry) = measurement.decision.catalog_entry_mut() {
                catalog_entry["mode_name"] = evidence.clone();
            }
        }
    }
    resolved.scheduled_eras = time_window::scheduled_eras(read.time_windows());
    Ok(resolved)
}

/// The catalog looked and has no row for the model. Nothing was served, so no
/// source, instant or entry is recorded, as for pre-history.
fn without_row(plan: &RepricePlan) -> ResolvedReprice {
    unpriced_all(plan, UnpricedReason::NoCatalogCoverage, None, None, None)
}

/// The base and the mode of a `<base>-<mode>` name.
type ModeName<'a> = (&'a str, &'a str);

/// What the catalog had for a recorded name at one instant. For a mode's name
/// without a row of its own, that is the base's row, with the base and the mode.
fn dated_read<'a>(
    catalog: &CatalogClient,
    provider: &str,
    model: &'a str,
    at_ms: i64,
) -> Result<(CatalogLookup, Option<ModeName<'a>>), PricingError> {
    let read = catalog.get_for_pricing(provider, model, at_ms)?;
    if read.has_no_row() {
        if let Some((base_read, base, mode)) = catalog.mode_base_at(provider, model, at_ms)? {
            return Ok((base_read, Some((base, mode))));
        }
    }
    Ok((read, None))
}

fn refuse_missing_credit_billing(plan: &RepricePlan, credit: PlanCredit) -> ResolvedReprice {
    // The local refusal carries the evidence that ruled out ordinary API rates.
    let mut entry = credit.flags_payload();
    entry["reason"] = json!("missing_credit_billing");
    ResolvedReprice::for_plan(
        plan,
        plan.targets
            .iter()
            .map(|measurement| {
                let (reason, catalog_entry) = if measurement.quantity_units.is_none() {
                    (UnpricedReason::MissingQuantity, None)
                } else {
                    (UnpricedReason::NoRate, Some(entry.clone()))
                };
                ResolvedMeasurement {
                    role: measurement.role.clone(),
                    unit: measurement.unit.clone(),
                    supersedes: head_id(measurement),
                    decision: ChargeDecision::Unpriced {
                        reason,
                        catalog_source: None,
                        resolved_at_ms: None,
                        catalog_entry,
                    },
                }
            })
            .collect(),
    )
}

/// Refuse a coverage gap's token measurements with its `reason`, and resolve
/// the event's other measurements with `rest` as a plan of their own.
///
/// The refused rows carry no catalog entry, source or instant: the reply served
/// nothing that prices them, and the reason enum carries what the row needs.
/// The missing credit billing rule is a separate refusal; it explicitly keeps
/// the marks that prevented ordinary API pricing.
///
/// The gap covers only token-priced measurements. An event with none is
/// resolved whole by `rest`; an event with only token measurements is refused
/// whole.
fn refuse_banded_tokens(
    plan: &RepricePlan,
    reason: UnpricedReason,
    rest: impl FnOnce(&RepricePlan) -> Result<ResolvedReprice, PricingError>,
) -> Result<ResolvedReprice, PricingError> {
    let banded = |measurement: &MeasurementPlan| billed_per_million_tokens(&measurement.unit);
    if plan.targets.iter().all(banded) {
        return Ok(unpriced_all(plan, reason, None, None, None));
    }
    if !plan.targets.iter().any(banded) {
        return rest(plan);
    }
    // A mixed event: resolve the other measurements as a plan of their own.
    // It keeps `all_measurements`, so a context tier still sees the whole
    // prompt, and it is checked for quantities as a whole plan would be.
    let mut unbanded = plan.clone();
    unbanded.targets.retain(|measurement| !banded(measurement));
    let looked_up = if unbanded
        .targets
        .iter()
        .all(|measurement| measurement.quantity_units.is_none())
    {
        unpriced_all(&unbanded, UnpricedReason::MissingQuantity, None, None, None)
    } else {
        rest(&unbanded)?
    };
    let mut looked_up = looked_up.measurements.into_iter();
    // Reassemble in the plan's order, which the commit checks.
    let measurements = plan
        .targets
        .iter()
        .map(|measurement| {
            if banded(measurement) {
                Some(ResolvedMeasurement {
                    role: measurement.role.clone(),
                    unit: measurement.unit.clone(),
                    supersedes: head_id(measurement),
                    decision: ChargeDecision::Unpriced {
                        reason,
                        catalog_source: None,
                        resolved_at_ms: None,
                        catalog_entry: None,
                    },
                })
            } else {
                looked_up.next()
            }
        })
        .collect::<Option<Vec<_>>>()
        .ok_or(PricingError::Refused(PricingRefusal::Malformed))?;
    Ok(ResolvedReprice::for_plan(plan, measurements))
}

/// Subscription coverage resolves its effective plan in a separate read phase,
/// then uses the same generation-checked commit path as ordinary repricing.
pub fn resolve_subscription_coverage(
    plan: &RepricePlan,
    currency: &str,
) -> Result<ResolvedReprice, PricingError> {
    if plan.charge_basis != ChargeBasis::SubscriptionIncluded
        || currency.len() != 3
        || !currency.bytes().all(|byte| byte.is_ascii_uppercase())
    {
        return Err(PricingError::Refused(PricingRefusal::Malformed));
    }
    Ok(ResolvedReprice::for_plan(
        plan,
        plan.targets
            .iter()
            .map(|measurement| ResolvedMeasurement {
                role: measurement.role.clone(),
                unit: measurement.unit.clone(),
                supersedes: head_id(measurement),
                decision: ChargeDecision::Covered {
                    currency: currency.to_string(),
                },
            })
            .collect(),
    ))
}

/// The live write paths; historical attribution is deliberately not constructible.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PricingOrigin {
    PricingPass,
    OperatorReprice,
    BasisCorrection,
}

impl PricingOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PricingPass => "pricing_pass",
            Self::OperatorReprice => "operator_reprice",
            Self::BasisCorrection => "basis_correction",
        }
    }
}

/// Re-checks the plan's generation and appends every new head in one transaction.
pub fn commit_reprice_in_tx(
    tx: &Transaction<'_>,
    plan: &RepricePlan,
    resolved: &ResolvedReprice,
    recorded_at_ms: i64,
    origin: PricingOrigin,
) -> Result<RepriceOutcome, PricingError> {
    if recorded_at_ms < 0
        || resolved.measurements.len() != plan.targets.len()
        // Resolutions belong to one event and generation, even when another
        // plan happens to have the same number of measurements.
        || resolved.event_id != plan.event_id
        || resolved.pricing_generation != plan.pricing_generation
        || resolved.charge_basis != plan.charge_basis
        || !resolved.measurements.iter().zip(&plan.targets).all(|(resolved, target)| {
            resolved.role == target.role && resolved.unit == target.unit && resolved.supersedes == head_id(target)
        })
        // A plan read as a basis correction must be committed as one, and an
        // ordinary plan must not be. The two produce rows that differ only in
        // `origin`, so a mismatch here would file one authority's act under the
        // other's name — silently, and with no way to tell afterwards.
        || plan.basis_correction != (origin == PricingOrigin::BasisCorrection)
    {
        return Err(PricingError::Refused(PricingRefusal::Malformed));
    }
    let current_generation = tx
        .query_row(
            "SELECT pricing_generation FROM usage_event WHERE event_id=?1",
            [&plan.event_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .ok_or(PricingError::Refused(PricingRefusal::NotFound))?;
    if u64::try_from(current_generation).ok() != Some(plan.pricing_generation) {
        return Err(PricingError::Refused(PricingRefusal::PricingSuperseded));
    }

    let currency = resolved_currency(plan.currency.as_deref(), &resolved.measurements)?;
    let next_generation = plan
        .pricing_generation
        .checked_add(1)
        .and_then(|generation| i64::try_from(generation).ok())
        .ok_or(PricingError::Refused(PricingRefusal::Malformed))?;
    let updated = write_event_pricing_state(
        tx,
        &plan.event_id,
        currency.as_deref(),
        Some((current_generation, next_generation, plan.charge_basis)),
    )?;
    if updated != 1 {
        return Err(PricingError::Refused(PricingRefusal::PricingSuperseded));
    }

    for measurement in &resolved.measurements {
        insert_charge(
            tx,
            plan,
            measurement,
            next_generation,
            recorded_at_ms,
            origin,
        )?;
    }
    // Charge rows and queue removal share `tx`. An event leaves the queue only
    // once every billed measurement has a current head (a row nothing supersedes),
    // which need not be true after pricing just the targets of this plan.
    dequeue_if_fully_headed(tx, &plan.event_id)?;
    requeue_if_dated_price_arrived(tx, plan, resolved)?;
    Ok(RepriceOutcome {
        event_id: plan.event_id.clone(),
        pricing_generation: u64::try_from(next_generation).unwrap(),
        measurements_repriced: resolved.measurements.len(),
        measurements_preserved: plan.measurements_preserved,
    })
}

/// A price for the call's time may arrive after the plan was read but before its
/// refusal could be found by publication. Don't retry a refusal repeatedly when
/// the same price was already cached before the read.
fn requeue_if_dated_price_arrived(
    tx: &Transaction<'_>,
    plan: &RepricePlan,
    resolved: &ResolvedReprice,
) -> rusqlite::Result<()> {
    // The list-rate cache alone cannot establish that a plan-credit price is ready.
    if plan.is_paid_with_credit() {
        return Ok(());
    }
    let refused = resolved.measurements.iter().any(|measurement| {
        matches!(
            measurement.decision,
            ChargeDecision::Unpriced {
                reason: UnpricedReason::NoCatalogCoverage,
                catalog_entry: None,
                ..
            }
        )
    });
    let (true, false, ChargeBasis::MeteredApi, Some(provider), Some(model), Some(at_ms)) = (
        refused,
        plan.had_dated_price,
        plan.charge_basis,
        plan.provider.as_deref(),
        plan.model.as_deref(),
        plan.occurred_at_ms,
    ) else {
        return Ok(());
    };
    if crate::rate_era::has_dated_price(tx, provider, model, at_ms)? {
        execute_cached(
            tx,
            "INSERT OR IGNORE INTO pricing_pending(event_key) VALUES(?1)",
            [plan.event_key],
        )?;
    }
    Ok(())
}

#[derive(Default)]
struct ChargeColumns<'a> {
    outcome: &'static str,
    basis_covered: bool,
    currency: Option<&'a str>,
    charge_nanos: Option<i64>,
    rate_units: Option<i64>,
    rate_exponent: Option<i64>,
    floor_state: Option<&'static str>,
    floor_units: Option<i64>,
    catalog_source: Option<&'a str>,
    resolved_at_ms: Option<i64>,
    catalog_entry: Option<String>,
    unpriced_reason: Option<&'static str>,
}

impl<'a> ChargeColumns<'a> {
    fn from_decision(decision: &'a ChargeDecision) -> rusqlite::Result<Self> {
        let encode = |value: &Value| {
            serde_json::to_string(value)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
        };
        Ok(match decision {
            ChargeDecision::Priced {
                charge_nanos,
                amount,
                floor,
                catalog_source,
                resolved_at_ms,
                catalog_entry,
                ..
            } => {
                let (floor_state, floor_units) = match floor {
                    Floor::Unknown => ("unknown", None),
                    Floor::None => ("none", None),
                    Floor::Minimum { units } => ("minimum", Some(*units)),
                };
                Self {
                    outcome: "priced",
                    currency: Some(amount.currency.as_str()),
                    charge_nanos: Some(*charge_nanos),
                    rate_units: Some(amount.units),
                    rate_exponent: Some(i64::from(amount.exponent)),
                    floor_state: Some(floor_state),
                    floor_units,
                    catalog_source: Some(catalog_source),
                    resolved_at_ms: Some(*resolved_at_ms),
                    catalog_entry: Some(encode(catalog_entry)?),
                    ..Self::default()
                }
            }
            ChargeDecision::Covered { currency } => Self {
                outcome: "covered",
                basis_covered: true,
                currency: Some(currency),
                charge_nanos: Some(0),
                ..Self::default()
            },
            ChargeDecision::Unpriced {
                reason,
                catalog_source,
                resolved_at_ms,
                catalog_entry,
            } => Self {
                outcome: "unpriced",
                unpriced_reason: Some(reason.as_str()),
                catalog_source: catalog_source.as_deref(),
                resolved_at_ms: *resolved_at_ms,
                catalog_entry: catalog_entry.as_ref().map(encode).transpose()?,
                ..Self::default()
            },
        })
    }
}

fn insert_charge(
    tx: &Transaction<'_>,
    plan: &RepricePlan,
    measurement: &ResolvedMeasurement,
    generation: i64,
    recorded_at_ms: i64,
    origin: PricingOrigin,
) -> rusqlite::Result<i64> {
    let columns = ChargeColumns::from_decision(&measurement.decision)?;
    query_row_cached(
        tx,
        "INSERT INTO priced_charge (
            event_key,role,unit,pricing_generation,outcome,charge_basis,
            basis_covered,currency,charge_nanos,rate_units,rate_exponent,
            floor_state,floor_units,catalog_source,resolved_at_ms,catalog_entry,
            unpriced_reason,supersedes,origin,recorded_at_ms
        ) VALUES (
            :event_key,:role,:unit,:generation,:outcome,:basis,
            :covered,:currency,:nanos,:rate_units,:rate_exponent,
            :floor_state,:floor_units,:catalog_source,:resolved_at,:catalog_entry,
            :reason,:supersedes,:origin,:recorded_at
        ) RETURNING charge_key",
        named_params! {
            ":event_key": plan.event_key,
            ":role": measurement.role, ":unit": measurement.unit, ":generation": generation,
            ":outcome": columns.outcome, ":basis": plan.charge_basis.as_str(),
            ":covered": columns.basis_covered, ":currency": columns.currency, ":nanos": columns.charge_nanos,
            ":rate_units": columns.rate_units, ":rate_exponent": columns.rate_exponent,
            ":floor_state": columns.floor_state, ":floor_units": columns.floor_units,
            ":catalog_source": columns.catalog_source, ":resolved_at": columns.resolved_at_ms,
            ":catalog_entry": columns.catalog_entry, ":reason": columns.unpriced_reason,
            ":supersedes": measurement.supersedes, ":origin": origin.as_str(), ":recorded_at": recorded_at_ms,
        },
        |row| row.get(0),
    )
}

/// True when the current `measurement` row is billed and has no charge row
/// that nothing supersedes. This predicate has no parameters and works in both
/// event and ledger-range queries, whose bounds have different parameter positions.
macro_rules! billed_measurement_has_no_head {
    () => {
        "measurement.kind <> 'observed' AND NOT EXISTS (
          SELECT 1 FROM priced_charge
          WHERE priced_charge.event_key=measurement.event_key
            AND priced_charge.role = measurement.role
            AND priced_charge.unit = measurement.unit
            AND NOT EXISTS (
                SELECT 1 FROM priced_charge AS child
                WHERE child.supersedes = priced_charge.charge_key
            )
      )"
    };
}

/// True when event `?1` needs automatic pricing for a headless billed measurement.
const EVENT_HAS_HEADLESS_BILLED_MEASUREMENT: &str = concat!(
    "EXISTS (SELECT 1 FROM measurement WHERE measurement.event_key = (
       SELECT event_key FROM usage_event WHERE event_id=?1 AND charge_basis <> 'unknown'
     ) AND ",
    billed_measurement_has_no_head!(),
    ")"
);

/// Put `event_id` in the pricing queue if it needs pricing.
///
/// Must run in the transaction that wrote the event's measurements: a queue row
/// written in a later transaction is lost if the process dies in between, and
/// the event is then never priced. Enqueuing an event that is already queued or
/// has no headless billed measurement changes nothing. Returns the number of rows
/// inserted (0 or 1).
pub fn enqueue_if_unpriced_in_tx(conn: &Connection, event_id: &str) -> rusqlite::Result<usize> {
    execute_cached(
        conn,
        &format!(
            "INSERT OR IGNORE INTO pricing_pending (event_key)
             SELECT event_key FROM usage_event WHERE event_id=?1 AND {EVENT_HAS_HEADLESS_BILLED_MEASUREMENT}"
        ),
        [event_id],
    )
}

/// Remove a queued event only when no billed measurement still needs a head.
/// Observed readings and calls with unknown basis never need automatic heads.
/// Call inside the pricing write transaction to recheck the current measurements.
pub fn dequeue_if_fully_headed(conn: &Connection, event_id: &str) -> rusqlite::Result<usize> {
    execute_cached(
        conn,
        &format!(
            "DELETE FROM pricing_pending
             WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) AND NOT {EVENT_HAS_HEADLESS_BILLED_MEASUREMENT}"
        ),
        [event_id],
    )
}

/// One call waiting in the pricing queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingEvent {
    /// The call's place in the queue. Keys grow in the order calls were
    /// recorded.
    pub event_key: i64,
    pub event_id: String,
}

/// A stretch of the pricing queue to read, and the direction to read it in.
/// The bound itself is not part of the stretch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingRun {
    /// Calls with a higher key, the oldest of them first.
    After(i64),
    /// Calls with a lower key, the newest of them first.
    Before(i64),
}

// Each text walks the queue's primary key from the bound and stops at the
// limit. CROSS JOIN keeps the queue as the outer table, so `usage_event` is
// read only by key and only for the rows returned.
const PENDING_AFTER_SQL: &str = "SELECT pending.event_key,event.event_id
     FROM pricing_pending pending
     CROSS JOIN usage_event event ON event.event_key=pending.event_key
     WHERE pending.event_key > ?1
     ORDER BY pending.event_key
     LIMIT ?2";
const PENDING_BEFORE_SQL: &str = "SELECT pending.event_key,event.event_id
     FROM pricing_pending pending
     CROSS JOIN usage_event event ON event.event_key=pending.event_key
     WHERE pending.event_key < ?1
     ORDER BY pending.event_key DESC
     LIMIT ?2";

/// Up to `limit` queued calls of `run`, in its order, plus the number of
/// SQLite virtual-machine steps the lookup took.
///
/// The queue is read by event key, never by event id. An id is a hash, so
/// ordering by it would sort the whole queue for every group of calls, and
/// neighbours in that order lie on unrelated pages of the store. Calls recorded
/// together have neighbouring keys and lie together.
///
/// The step count lets a caller show that finding work costs what is taken,
/// not how much is queued or what the ledger holds: it is SQLite's own counter
/// for this statement, so it is deterministic where a timing would not be.
pub fn pending_events(
    conn: &Connection,
    run: PendingRun,
    limit: usize,
) -> rusqlite::Result<(Vec<PendingEvent>, i64)> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let (sql, bound) = match run {
        PendingRun::After(key) => (PENDING_AFTER_SQL, key),
        PendingRun::Before(key) => (PENDING_BEFORE_SQL, key),
    };
    let mut statement = conn.prepare_cached(sql)?;
    // A cached statement keeps counting where its last use stopped.
    statement.reset_status(rusqlite::StatementStatus::VmStep);
    let events = statement
        .query_map(params![bound, limit], |row| {
            Ok(PendingEvent {
                event_key: row.get(0)?,
                event_id: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let steps = i64::from(statement.get_status(rusqlite::StatementStatus::VmStep));
    Ok((events, steps))
}

/// The key of the event `chunk` events after `after`, or `None` when fewer than
/// `chunk` events remain. Keys start at 1, so a walk starts after 0. The
/// reconciliation walks the ledger in these key ranges so it never holds the
/// store for a whole-ledger scan at once. A chunk of zero events has no last
/// event, so the type rules it out rather than this answering for it.
///
/// The walk follows `event_key`, not `event_id`: rows, measurements and charges
/// of neighbouring keys lie together in the file, while ids are hashes. By id,
/// each event cost several random page reads, 200 GB for 6.6 million events.
pub fn reconcile_chunk_end(
    conn: &Connection,
    after: i64,
    chunk: std::num::NonZeroUsize,
) -> rusqlite::Result<Option<i64>> {
    let offset = i64::try_from(chunk.get() - 1).unwrap_or(i64::MAX);
    conn.query_row(
        "SELECT event_key FROM usage_event
         WHERE event_key > ?1
         ORDER BY event_key
         LIMIT 1 OFFSET ?2",
        params![after, offset],
        |row| row.get(0),
    )
    .optional()
}

/// Last completed whole-ledger queue check, retained across module restarts.
pub fn last_queue_reconcile_completed_ms(conn: &Connection) -> rusqlite::Result<Option<i64>> {
    conn.query_row(
        "SELECT last_queue_reconcile_completed_ms FROM pricing_selection_state WHERE id=1",
        [],
        |row| row.get(0),
    )
}

/// Record completion in the final chunk's transaction so a rolled-back chunk
/// cannot postpone the next check after a restart.
pub fn mark_queue_reconcile_completed_in_tx(
    conn: &Connection,
    completed_ms: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE pricing_selection_state SET last_queue_reconcile_completed_ms=?1 WHERE id=1",
        [completed_ms],
    )?;
    Ok(())
}

/// Enqueue every event in the key range `(after, through]` that needs pricing
/// and is not already queued; without `through` the range has no end. Returns
/// how many were enqueued.
///
/// This is the old whole-ledger selection, kept as a check on the queue
/// rather than as the way work is found. Every event it enqueues is one that
/// some write path recorded without enqueuing, so a non-zero answer is a
/// defect to report, not routine work.
pub fn reconcile_pending_range_in_tx(
    conn: &Connection,
    after: i64,
    through: Option<i64>,
) -> rusqlite::Result<usize> {
    let headless = billed_measurement_has_no_head!();
    conn.execute(
        &format!(
            "INSERT OR IGNORE INTO pricing_pending (event_key)
             SELECT DISTINCT measurement.event_key
             FROM usage_event event JOIN measurement USING(event_key)
              WHERE event.event_key > ?1 AND event.event_key <= ?2
                AND event.charge_basis <> 'unknown'
                AND {headless}"
        ),
        params![after, through.unwrap_or(i64::MAX)],
    )
}

/// The error for a rate fact that astrocyte cannot read, as a call that uses
/// only that rate gets it. The call stays queued and is priced once the catalog
/// can be read.
fn unreadable_rate_error(
    snapshot: &CatalogSnapshot,
    unreadable: UnreadableRate,
) -> CatalogClientError {
    let entry = |key: &str| {
        snapshot
            .facts
            .get(key)
            .or_else(|| snapshot.withheld_facts.get(key))
            .cloned()
            .unwrap_or_default()
    };
    match unreadable {
        UnreadableRate::Key(fact_key) => CatalogClientError::UnrecognizedRateFact {
            entry: entry(&fact_key),
            fact_key,
        },
        UnreadableRate::Value(fact_key) => {
            let entry = entry(&fact_key);
            let reason = match serde_json::from_value::<RateValue>(entry.clone()) {
                Err(error) => error.to_string(),
                Ok(RateValue::Priced { .. }) => INVALID_QUANTITY_RULE.into(),
                Ok(_) => BILLING_PLANE_RATE.into(),
            };
            CatalogClientError::InvalidRate { reason, entry }
        }
    }
}

/// Every prompt threshold among `keys`. A key that cannot be read fails the
/// lookup, because it could decide the call's rate.
fn readable_thresholds<'a>(
    snapshot: &CatalogSnapshot,
    mut keys: impl Iterator<Item = &'a String> + Clone,
) -> Result<std::collections::BTreeSet<u64>, CatalogClientError> {
    tier_thresholds(keys.clone()).map_err(|_| {
        let key = keys.find(|key| tier_thresholds([*key]).is_err());
        let unreadable = UnreadableRate::Key(key.cloned().unwrap_or_default());
        unreadable_rate_error(snapshot, unreadable)
    })
}

fn resolve_catalog_snapshot(
    plan: &RepricePlan,
    snapshot: &CatalogSnapshot,
    window: &WindowAt,
    credit_rule: Option<&CreditBillingWire>,
) -> Result<ResolvedReprice, PricingError> {
    // A call above a context threshold is priced at the tier's rates when it is
    // one request. An event above one is refused as `rate_tiered` when it can
    // sum up several requests, because none of them need be above it, and any
    // event is refused when its prompt is unknown.
    //
    // Tier refusals leave `catalog_entry` NULL. That column holds
    // only what the catalog sent, as on a priced row; an object built here
    // (the model key with the tier thresholds) would read as the catalog's
    // payload when it is this module's summary of it. The row keeps `rate_tiered`, `catalog_source` and
    // `resolved_at_ms`, and the catalog serves its history, so asking it for
    // the event's provider and model at `resolved_at_ms` returns the exact
    // `.above_context.<threshold>` facts that decided the refusal.
    //
    // An unreadable threshold must neither select the base rate nor refuse the
    // call for good: a later version may read it. CatalogClient checks the keys
    // of served facts, but not those of withheld ones.
    let thresholds = readable_thresholds(
        snapshot,
        snapshot.facts.keys().chain(snapshot.withheld_facts.keys()),
    )?;
    let refuse_tiered = || {
        unpriced_all(
            plan,
            UnpricedReason::RateTiered,
            Some(snapshot.source.clone()),
            Some(snapshot.resolved_at_ms),
            None,
        )
    };
    let credit = match credit_rule {
        None => None,
        Some(rule) => match CreditSelection::new(plan, snapshot, rule)? {
            Some(selection) => Some(selection),
            None => return Ok(refuse_tiered()),
        },
    };
    // The call's prompt and the model's rates, when the prompt crosses a threshold.
    let mut crossed = None;
    if credit.is_none() && !thresholds.is_empty() {
        // The threshold is tested against the whole prompt, measured from
        // every measurement of the event, not only the ones being priced
        // now. An unknown prompt cannot be placed below a threshold.
        let prompt = prompt_size(plan.all_measurements.iter().map(|measurement| {
            (
                measurement.role.as_str(),
                measurement.unit.as_str(),
                measurement.quantity_units,
                measurement.quantity_exponent,
            )
        }));
        let crosses = |prompt: &PromptSize| {
            thresholds
                .iter()
                .any(|threshold| prompt.exceeds(*threshold))
        };
        if let Some(prompt) = prompt.filter(crosses) {
            // The sum of several requests says nothing about the size of one,
            // and media selectors are no part of the tier selection.
            let decidable = plan.one_request
                && plan
                    .all_measurements
                    .iter()
                    .all(|measurement| measurement.price_selectors.is_empty());
            if decidable {
                match decode_rates(snapshot) {
                    Ok(ModelResolution::Rates(rates)) => crossed = Some((prompt, rates)),
                    Ok(ModelResolution::Unpriceable { .. }) => {}
                    // A refusal is final until an operator reprices the call,
                    // and this fault ends when the catalog can be read again.
                    Err(unreadable) => {
                        return Err(unreadable_rate_error(snapshot, unreadable).into())
                    }
                }
            }
        }
        // A sum below every threshold leaves no request above one, so the base
        // rates price it.
        if crossed.is_none() && prompt.as_ref().is_none_or(crosses) {
            return Ok(refuse_tiered());
        }
    }

    // Keep the measurement's role while recording the rate key actually used.
    let reasoning_rule = snapshot.has_base_billing_rule("reasoning");
    let cache_write_rule = snapshot.has_base_billing_rule("cache_write");
    let mut measurements = Vec::with_capacity(plan.targets.len());
    for measurement in &plan.targets {
        let mode = plan.mode.as_deref();
        // Only token rates have windows; a rate per request, second or other
        // unit prices the same at every hour.
        let token_rate = billed_per_million_tokens(&measurement.unit);
        let active = match window {
            WindowAt::Inside(active) if token_rate => Some(active),
            _ => None,
        };
        let window_name = active.map(|active| active.name.as_str());
        let selection = crossed
            .as_ref()
            .map(|(prompt, rates)| {
                RateSelection::new(rates, Some(*prompt), stated_mode_condition(mode))
            })
            .filter(|_| is_token_measurement(&measurement.role, &measurement.unit));
        let rate_role = match measurement.role.as_str() {
            "reasoning"
                if reasoning_rule
                    && measurement.unit == "token"
                    && !has_selected_variant(snapshot, measurement, mode, window_name) =>
            {
                "output"
            }
            // A lifetime-tagged write needs a price for that exact lifetime.
            "cache_write"
                if cache_write_rule
                    && measurement.unit == "token"
                    && !has_selected_variant(snapshot, measurement, mode, window_name) =>
            {
                "input"
            }
            role => role,
        };
        let credit = credit.as_ref().map(|credit| {
            let CreditRate {
                choice,
                is_estimate,
            } = credit.rate_for(measurement, mode, window_name);
            (credit, choice, is_estimate)
        });
        let (choice, credit) = match (credit, &selection) {
            (Some((credit, choice, is_estimate)), _) => (choice, Some((credit, is_estimate))),
            (None, Some(selection)) => (
                RateChoice::tiered(snapshot, selection, measurement, window_name),
                None,
            ),
            (None, None) => (
                RateChoice::recorded(snapshot, measurement, rate_role, mode, window_name),
                None,
            ),
        };
        let mut decision = match priced_quantity(plan, measurement) {
            None => ChargeDecision::Unpriced {
                reason: UnpricedReason::MissingQuantity,
                catalog_source: Some(snapshot.source.clone()),
                resolved_at_ms: Some(snapshot.resolved_at_ms),
                catalog_entry: None,
            },
            // The served definitions do not say whether the base or a window
            // rate applies, so neither is picked.
            Some(_) if token_rate && *window == WindowAt::Undecidable => ChargeDecision::Unpriced {
                reason: UnpricedReason::RateUncertain,
                catalog_source: Some(snapshot.source.clone()),
                resolved_at_ms: Some(snapshot.resolved_at_ms),
                catalog_entry: None,
            },
            Some((quantity_units, quantity_exponent)) => {
                match resolve_measurement(
                    snapshot,
                    measurement,
                    &choice,
                    mode,
                    active,
                    quantity_units,
                    quantity_exponent,
                )? {
                    ChargeDecision::Unpriced {
                        reason: UnpricedReason::StatedZeroRequiresPolicy,
                        catalog_entry: Some(entry),
                        ..
                    } => price_stated_zero(
                        snapshot,
                        &choice,
                        active,
                        (quantity_units, quantity_exponent),
                        entry,
                    ),
                    decision => decision,
                }
            }
        };
        if let Some((credit, is_estimate)) = credit {
            credit.record_rule(&mut decision, is_estimate);
        }
        measurements.push(ResolvedMeasurement {
            role: measurement.role.clone(),
            unit: measurement.unit.clone(),
            supersedes: head_id(measurement),
            decision,
        });
    }
    resolved_currency(plan.currency.as_deref(), &measurements)?;
    Ok(ResolvedReprice::for_plan(plan, measurements))
}

fn has_selected_variant(
    snapshot: &CatalogSnapshot,
    measurement: &MeasurementPlan,
    mode: Option<&str>,
    window: Option<&str>,
) -> bool {
    let role = &measurement.role;
    let key = measurement_rate_key(snapshot, measurement, role, mode, window);
    states_own_rate(snapshot, role, key.as_deref())
}

/// Whether the catalog says something about the conditional rate `key` of
/// `role`, so that the rule which bills the role as another does not apply.
fn states_own_rate(snapshot: &CatalogSnapshot, role: &str, key: Option<&str>) -> bool {
    let Some(key) = key else {
        // An ambiguous selection is a refusal, not an absent price.
        return true;
    };
    rate_fact_key(role, "token") != Some(key)
        && (snapshot.withheld_facts.contains_key(key)
            || snapshot.uncertain_facts.contains_key(key)
            || snapshot.facts.get(key).is_some_and(|entry| {
                !matches!(
                    serde_json::from_value::<RateValue>(entry.clone()),
                    Ok(RateValue::Unpriced {
                        reason: ProtocolUnpricedReason::MissingRate,
                        ..
                    })
                )
            }))
}

pub(crate) fn measurement_list_numerator(
    snapshot: &CatalogSnapshot,
    role: &str,
    unit: &str,
    (units, exponent): (i64, i32),
    facts: Option<&crate::media::MediaFacts>,
    recorded_mode: Option<&str>,
    windows: Option<(&WindowRates, i64)>,
) -> Result<i128, crate::valuation::UnvaluedReason> {
    use crate::valuation::UnvaluedReason;
    if unit == "token" && exponent != 0 {
        return Err(UnvaluedReason::NoRate);
    }
    let mut selectors = facts
        .map(|facts| facts.selectors.clone())
        .unwrap_or_default();
    let mode = selectors.remove("speed_mode");
    let mode = mode.as_deref().or(recorded_mode);
    if mode.is_some_and(|mode| {
        selectors
            .get("mode")
            .is_some_and(|selector| selector == mode)
    }) {
        selectors.remove("mode");
    }
    let measurement = MeasurementPlan {
        role: role.into(),
        unit: unit.into(),
        source: String::new(),
        price_selectors: selectors,
        quantity_units: Some(units),
        quantity_exponent: Some(exponent),
        current_head: None,
    };
    // Only token rates have windows, as in ledger pricing.
    let window = match windows
        .filter(|_| billed_per_million_tokens(unit))
        .map(|(windows, at_ms)| windows.place(at_ms))
    {
        Some(Ok(WindowAt::Inside(window))) => Some(window),
        Some(Ok(WindowAt::Undecidable)) => return Err(UnvaluedReason::Refused),
        Some(Err(_)) => return Err(UnvaluedReason::NoRate),
        Some(Ok(WindowAt::Base | WindowAt::Unscheduled)) | None => None,
    };
    let window_name = window.as_ref().map(|window| window.name.as_str());
    // As in ledger pricing, a plain cache-write token with no price of its own
    // for these selectors is billed at the input rate the catalog's base rule
    // names, and a reasoning token likewise at the output rate. The target
    // rate is still selected with the record's exact selectors, and a served
    // verdict for the measured role and selectors wins over the rule.
    let billed_as = match role {
        "cache_write" => Some("input"),
        "reasoning" => Some("output"),
        _ => None,
    };
    let rate_role = match billed_as {
        Some(target)
            if unit == "token"
                && snapshot.has_base_billing_rule(role)
                && !has_selected_variant(snapshot, &measurement, mode, window_name) =>
        {
            target
        }
        _ => role,
    };
    match resolve_measurement(
        snapshot,
        &measurement,
        &RateChoice::recorded(snapshot, &measurement, rate_role, mode, window_name),
        mode,
        window.as_ref(),
        units,
        exponent,
    ) {
        Ok(ChargeDecision::Priced {
            amount,
            charge_nanos,
            priced_quantity,
            ..
        }) if amount.currency.as_str() == "USD" => {
            if unit == "token" {
                // A whole token count stays whole even after a quantum or
                // minimum. Keep sub-nano token value until the report rounds.
                debug_assert_eq!(priced_quantity.1, 0);
                i128::from(amount.units)
                    .checked_mul(priced_quantity.0)
                    .ok_or(UnvaluedReason::ValuationError)
            } else {
                Ok(i128::from(charge_nanos) * NUMERATOR_SCALE)
            }
        }
        Ok(ChargeDecision::Priced { .. }) => Err(UnvaluedReason::NonUsd),
        Ok(ChargeDecision::Unpriced {
            reason: UnpricedReason::RateWithheld | UnpricedReason::RateUncertain,
            ..
        }) => Err(UnvaluedReason::Refused),
        Ok(ChargeDecision::Unpriced {
            reason: UnpricedReason::ArithmeticOutOfRange,
            ..
        })
        | Err(_) => Err(UnvaluedReason::ValuationError),
        Ok(_) => Err(UnvaluedReason::NoRate),
    }
}

/// Decide a measurement whose rate the provider itself states as zero.
///
/// Public price lists write 0 both for "free" and for "we don't know". When the
/// same reply holds a token rate of the provider's own above zero, the provider
/// did price this model, so its zero is a price and the charge is 0. When every
/// rate is zero, borrowed or absent, the measurement stays unpriced.
///
/// Only ledger pricing applies this rule. List valuation
/// ([`measurement_list_numerator`]) keeps such a measurement unvalued, because
/// its cached hours were computed that way.
///
/// A zero names no currency, so the row takes the currency of that other rate,
/// which is also the currency of the event's rows priced from the same reply.
fn price_stated_zero(
    snapshot: &CatalogSnapshot,
    choice: &RateChoice,
    window: Option<&ActiveWindow>,
    (quantity_units, quantity_exponent): (i64, i32),
    mut entry: Value,
) -> ChargeDecision {
    let unpriced = |reason, entry| ChargeDecision::Unpriced {
        reason,
        catalog_source: Some(snapshot.source.clone()),
        resolved_at_ms: Some(snapshot.resolved_at_ms),
        catalog_entry: Some(entry),
    };
    let Some(own_rate) = own_token_rate_above_zero(snapshot) else {
        return unpriced(UnpricedReason::StatedZeroRequiresPolicy, entry);
    };
    if let Some(window) = window {
        let base = choice.window_base(snapshot);
        let base_is_zero = base.is_some_and(|base| {
            matches!(
                serde_json::from_value::<RateValue>(base.clone()),
                Ok(RateValue::StatedZero {
                    inherited_from: None
                })
            )
        });
        if !base_is_zero {
            // A window rate is the base rate times a multiplier, so a zero
            // beside any other base contradicts the reply's own definition.
            entry["base"] = json!({"fact_key": choice.base_key, "value": base});
            entry["multiplier"] = json!(window.multiplier);
            return unpriced(UnpricedReason::RateUncertain, entry);
        }
    }
    ChargeDecision::Priced {
        charge_nanos: 0,
        priced_quantity: (i128::from(quantity_units), quantity_exponent),
        amount: Amount {
            units: 0,
            exponent: NANO_EXPONENT,
            ..own_rate
        },
        // The catalog says nothing about a minimum charge beside a stated zero.
        floor: Floor::Unknown,
        catalog_source: snapshot.source.clone(),
        resolved_at_ms: snapshot.resolved_at_ms,
        catalog_entry: entry,
    }
}

/// A token rate above zero that the provider itself published for the model,
/// under any condition. A rate the catalog withholds or marks uncertain is not
/// established, so it shows nothing.
fn own_token_rate_above_zero(snapshot: &CatalogSnapshot) -> Option<Amount> {
    snapshot
        .facts
        .iter()
        .filter(|(key, _)| {
            parse_rate_key(key).is_ok_and(|key| key.unit.is_none())
                && !snapshot.withheld_facts.contains_key(*key)
                && !snapshot.uncertain_facts.contains_key(*key)
        })
        .find_map(
            |(_, entry)| match serde_json::from_value::<RateValue>(entry.clone()).ok()? {
                RateValue::Priced {
                    amount,
                    inherited_from: None,
                    ..
                } if amount.units > 0 => Some(amount),
                _ => None,
            },
        )
}

/// The rate key that prices one measurement.
struct RateChoice {
    /// `None` when no key can describe the measurement, or two keys do.
    key: Option<String>,
    /// The key that would price it outside any price window.
    base_key: Option<String>,
}

impl RateChoice {
    /// By the conditions the record states, for a prompt below every threshold.
    fn recorded(
        snapshot: &CatalogSnapshot,
        measurement: &MeasurementPlan,
        role: &str,
        mode: Option<&str>,
        window: Option<&str>,
    ) -> Self {
        let key = |window| measurement_rate_key(snapshot, measurement, role, mode, window);
        Self {
            key: key(window),
            base_key: key(None),
        }
    }

    /// For a prompt above a threshold, by the same selection as the list value.
    /// A call that is also inside a price window needs a rate that names both.
    fn tiered<'a>(
        snapshot: &CatalogSnapshot,
        selection: &RateSelection<'a>,
        measurement: &'a MeasurementPlan,
        window: Option<&str>,
    ) -> Self {
        let ttl = cache_write_ttl(&measurement.unit);
        let selected = selection.select(&measurement.role, ttl);
        let base = token_rate_key(selected.role, &BTreeMap::new());
        let key = |selectors| served_rate_key(snapshot, selected.role, None, &base, selectors);
        let mut in_window = selected.selectors.clone();
        if let Some(window) = window {
            in_window.insert("window".into(), window.into());
        }
        Self {
            key: key(in_window),
            base_key: key(selected.selectors),
        }
    }

    /// The rate outside any price window as served, or `None` when it is not
    /// served, withheld or uncertain.
    fn window_base<'s>(&self, snapshot: &'s CatalogSnapshot) -> Option<&'s Value> {
        self.base_key
            .as_deref()
            .filter(|key| {
                !snapshot.withheld_facts.contains_key(*key)
                    && !snapshot.uncertain_facts.contains_key(*key)
            })
            .and_then(|key| snapshot.facts.get(key))
    }
}

/// True when the catalog prices the measurement per million tokens. Only a cache
/// write is recorded in units that name a lifetime.
fn is_token_measurement(role: &str, unit: &str) -> bool {
    unit == "token" || (role == "cache_write" && cache_write_ttl(unit).is_some())
}

fn resolve_measurement(
    snapshot: &CatalogSnapshot,
    measurement: &MeasurementPlan,
    choice: &RateChoice,
    recorded_mode: Option<&str>,
    window: Option<&ActiveWindow>,
    quantity_units: i64,
    quantity_exponent: i32,
) -> Result<ChargeDecision, PricingError> {
    // Overwriting a stated selector with its contradictory alias could choose
    // a rate that does not describe the work that was recorded.
    let mode_conflict = recorded_mode
        .zip(measurement.price_selectors.get("mode"))
        .filter(|(speed_mode, mode)| *speed_mode != mode.as_str());
    if let Some((speed_mode, mode)) = mode_conflict {
        return Ok(ChargeDecision::Unpriced {
            reason: UnpricedReason::NoRate,
            catalog_source: Some(snapshot.source.clone()),
            resolved_at_ms: Some(snapshot.resolved_at_ms),
            catalog_entry: Some(json!({
                "state": "selector_conflict",
                "selectors": {"mode": mode, "speed_mode": speed_mode},
            })),
        });
    }
    // A request recorded in a non-standard mode prices only at that mode's
    // rate; a model that serves none leaves it unpriced (`no_rate`) rather
    // than pricing it at the standard rate. A request recorded as standard,
    // or with no recorded mode, prices at the unconditional rate. A call
    // inside a price window likewise prices only at the window's rate.
    let Some(fact_key) = choice.key.as_deref() else {
        return Ok(ChargeDecision::Unpriced {
            reason: UnpricedReason::NoRate,
            catalog_source: Some(snapshot.source.clone()),
            resolved_at_ms: Some(snapshot.resolved_at_ms),
            catalog_entry: None,
        });
    };
    if let Some(withheld) = snapshot.withheld_facts.get(fact_key) {
        return Ok(ChargeDecision::Unpriced {
            reason: UnpricedReason::RateWithheld,
            catalog_source: Some(snapshot.source.clone()),
            resolved_at_ms: Some(snapshot.resolved_at_ms),
            catalog_entry: Some(json!({"fact_key": fact_key, "withheld": withheld})),
        });
    }
    let value = snapshot.facts.get(fact_key);
    if let Some(uncertain) = snapshot.uncertain_facts.get(fact_key) {
        let mut entry = json!({"fact_key": fact_key, "uncertain": uncertain});
        if let Some(value) = value {
            entry["value"] = value.clone();
        }
        return Ok(ChargeDecision::Unpriced {
            reason: UnpricedReason::RateUncertain,
            catalog_source: Some(snapshot.source.clone()),
            resolved_at_ms: Some(snapshot.resolved_at_ms),
            catalog_entry: Some(entry),
        });
    }
    let Some(entry) = value else {
        return Ok(ChargeDecision::Unpriced {
            reason: UnpricedReason::NoRate,
            catalog_source: Some(snapshot.source.clone()),
            resolved_at_ms: Some(snapshot.resolved_at_ms),
            catalog_entry: Some(json!({"fact_key": fact_key, "state": "absent"})),
        });
    };
    let mut provenance = json!({
        "fact_key": fact_key,
        "value": entry,
        "overridden": null,
    });
    // Ordinary token entries retain their serialized shape; sourced overrides
    // are recorded separately under fact_override.
    if let Some(override_entry) = snapshot.fact_overrides.get(fact_key) {
        provenance["fact_override"] = override_entry.clone();
    }
    let rate = serde_json::from_value::<RateValue>(entry.clone()).map_err(|error| {
        CatalogClientError::InvalidRate {
            reason: error.to_string(),
            entry: entry.clone(),
        }
    })?;
    if let RateValue::Priced {
        per,
        increment,
        minimum_quantity,
        ..
    } = &rate
    {
        // The measured role, because a cache write keeps its lifetime unit even
        // when it is billed at the input rate.
        let is_token = is_token_measurement(&measurement.role, &measurement.unit);
        if (is_token && per.is_some())
            || (!is_token && !per.is_some_and(|per| per > 0))
            || matches!(increment, Increment::Quantum { quantity: 0 })
            || matches!(minimum_quantity, MinimumQuantity::Minimum { quantity: 0 })
        {
            return Err(CatalogClientError::InvalidRate {
                reason: INVALID_QUANTITY_RULE.into(),
                entry: entry.clone(),
            }
            .into());
        }
    }
    if let (Some(window), RateValue::Priced { amount, .. }) = (window, &rate) {
        if let Some(base) = window_base_mismatch(snapshot, choice, window, amount) {
            // The window rate is not exactly the base rate times the
            // window's multiplier, so the reply contradicts itself and
            // neither price is taken.
            provenance["base"] = base;
            provenance["multiplier"] = json!(window.multiplier);
            return Ok(ChargeDecision::Unpriced {
                reason: UnpricedReason::RateUncertain,
                catalog_source: Some(snapshot.source.clone()),
                resolved_at_ms: Some(snapshot.resolved_at_ms),
                catalog_entry: Some(provenance),
            });
        }
    }
    match rate {
        // Supported billing rules are resolved before selecting the rate.
        // No other billed-as entry can be interpreted as a charge.
        RateValue::BilledAs { .. } => Err(CatalogClientError::InvalidRate {
            reason: BILLING_PLANE_RATE.into(),
            entry: entry.clone(),
        }
        .into()),
        // A borrowed rate is not this provider's price. fusiform serves it on
        // rows where the serving provider publishes nothing, taken from the
        // provider that published the model weights, and marks it. Usable as a
        // routing signal; as a charge it would record money the serving
        // provider never asked for. The origin travels in the detail and the
        // served bytes (with the marker) are already in catalog_entry.
        RateValue::Priced {
            inherited_from: Some(origin),
            ..
        }
        | RateValue::StatedZero {
            inherited_from: Some(origin),
        } => {
            // A borrowed zero is no more this provider's statement than a
            // borrowed price. Preserve its origin alongside the common fields.
            provenance["inherited_from"] = json!(origin);
            Ok(ChargeDecision::Unpriced {
                reason: UnpricedReason::RateInherited,
                catalog_source: Some(snapshot.source.clone()),
                resolved_at_ms: Some(snapshot.resolved_at_ms),
                catalog_entry: Some(provenance),
            })
        }
        RateValue::Priced {
            amount,
            floor,
            inherited_from: None,
            per,
            increment,
            minimum_quantity,
        } => {
            let Some((amount, floor)) = nano_scaled(amount, floor) else {
                // The ledger records every rate at nano-USD scale. A rate
                // finer than one nano per unit cannot be held there exactly,
                // so the measurement stays unpriced rather than rounded.
                return Ok(ChargeDecision::Unpriced {
                    reason: UnpricedReason::ArithmeticOutOfRange,
                    catalog_source: Some(snapshot.source.clone()),
                    resolved_at_ms: Some(snapshot.resolved_at_ms),
                    catalog_entry: Some(provenance),
                });
            };
            let has_quantity_rule = matches!(increment, Increment::Quantum { .. })
                || matches!(minimum_quantity, MinimumQuantity::Minimum { .. });
            let price = if per.is_some() || has_quantity_rule {
                if let Some(per) = per {
                    provenance["per"] = json!(per);
                }
                provenance["increment"] = json!(increment);
                provenance["minimum_quantity"] = json!(minimum_quantity);
                provenance["raw_quantity"] =
                    json!({"units":quantity_units,"exponent":quantity_exponent});
                adjust_quantity(
                    quantity_units,
                    quantity_exponent,
                    &increment,
                    &minimum_quantity,
                )
                .and_then(|(units, exponent)| {
                    provenance["priced_quantity"] = json!({"units":units,"exponent":exponent});
                    price_unit_exact(&amount, units, exponent, per.unwrap_or(TOKEN_RATE_PER))
                        .map(|price| (price, (i128::from(units), exponent)))
                })
            } else {
                price_exact(&amount, quantity_units, quantity_exponent)
                    .map(|price| (price, (i128::from(quantity_units), quantity_exponent)))
            };
            match price {
                Ok((charge_nanos, priced_quantity)) => Ok(ChargeDecision::Priced {
                    charge_nanos,
                    priced_quantity,
                    amount,
                    floor,
                    catalog_source: snapshot.source.clone(),
                    resolved_at_ms: snapshot.resolved_at_ms,
                    catalog_entry: provenance,
                }),
                Err(MoneyError::OutOfRange) => Ok(ChargeDecision::Unpriced {
                    reason: UnpricedReason::ArithmeticOutOfRange,
                    catalog_source: Some(snapshot.source.clone()),
                    resolved_at_ms: Some(snapshot.resolved_at_ms),
                    catalog_entry: Some(provenance),
                }),
            }
        }
        RateValue::StatedZero {
            inherited_from: None,
        } => Ok(ChargeDecision::Unpriced {
            reason: UnpricedReason::StatedZeroRequiresPolicy,
            catalog_source: Some(snapshot.source.clone()),
            resolved_at_ms: Some(snapshot.resolved_at_ms),
            catalog_entry: Some(provenance),
        }),
        // The catalog already says unpriced, so an `inherited_from` marker
        // changes nothing: the reason is mapped from the catalog's own reason
        // either way, and the marker survives in the served bytes kept in
        // catalog_entry.
        RateValue::Unpriced {
            reason,
            inherited_from: _,
        } => Ok(ChargeDecision::Unpriced {
            reason: match reason {
                ProtocolUnpricedReason::MissingRate => UnpricedReason::NoRate,
                ProtocolUnpricedReason::NoCatalogCoverage | ProtocolUnpricedReason::NoApiCard => {
                    UnpricedReason::NoCatalogCoverage
                }
                ProtocolUnpricedReason::UnknownChargeBasis => {
                    UnpricedReason::CatalogUnknownChargeBasis
                }
                ProtocolUnpricedReason::NotEstablished => {
                    return Err(CatalogClientError::InvalidRate {
                        reason: BILLING_PLANE_RATE.into(),
                        entry: entry.clone(),
                    }
                    .into());
                }
            },
            catalog_source: Some(snapshot.source.clone()),
            resolved_at_ms: Some(snapshot.resolved_at_ms),
            catalog_entry: Some(provenance),
        }),
    }
}

/// The quantity a target measurement is charged at: its stored quantity,
/// except that an inclusive BROCA output is charged at
/// [`effective_output`]. `None` means there is no quantity to charge: the
/// measurement has none, or its stored output and reasoning contradict each
/// other.
fn priced_quantity(plan: &RepricePlan, measurement: &MeasurementPlan) -> Option<(i64, i32)> {
    let (units, exponent) = measurement
        .quantity_units
        .zip(measurement.quantity_exponent)?;
    if measurement.role != "output" || measurement.unit != "token" || exponent != 0 {
        return Some((units, exponent));
    }
    // The reasoning is read from every measurement of the event, not only the
    // ones being priced now: an already priced reasoning head still holds the
    // tokens that the inclusive output repeats.
    let reasoning = plan
        .all_measurements
        .iter()
        .find(|other| other.role == "reasoning" && other.unit == "token")
        .and_then(
            |other| match (other.quantity_units, other.quantity_exponent) {
                (Some(units), Some(0)) => Some(units),
                _ => None,
            },
        );
    match effective_output(
        &plan.producer,
        plan.provider.as_deref(),
        plan.occurred_at_ms,
        &measurement.source,
        units,
        reasoning,
    ) {
        EffectiveOutput::AsStored => Some((units, exponent)),
        EffectiveOutput::ReasoningRemoved(effective) => Some((effective, 0)),
        EffectiveOutput::ReasoningExceedsOutput => None,
    }
}

/// A rate restated at nano-USD scale. A catalog rate is `units × 10^-exponent`
/// in its currency at whatever exponent its source states (a vendor page may
/// say $30 per million, exponent 0), while the ledger stores every rate and
/// charge at exponent 9. The value is unchanged; only its scale moves, and a
/// measured minimum moves with it because it is stated at the rate's scale.
/// `None` when the rate is finer than one nano or does not fit.
fn nano_scaled(amount: Amount, floor: Floor) -> Option<(Amount, Floor)> {
    let rescale = |units: i64| {
        if amount.exponent <= NANO_EXPONENT {
            units.checked_mul(10_i64.checked_pow(u32::from(NANO_EXPONENT - amount.exponent))?)
        } else {
            let divisor = 10_i64.checked_pow(u32::from(amount.exponent - NANO_EXPONENT))?;
            (units % divisor == 0).then(|| units / divisor)
        }
    };
    let floor = match floor {
        Floor::Minimum { units } => Floor::Minimum {
            units: rescale(units)?,
        },
        other => other,
    };
    Some((
        Amount {
            units: rescale(amount.units)?,
            exponent: NANO_EXPONENT,
            ..amount
        },
        floor,
    ))
}

fn price_exact(
    amount: &Amount,
    quantity_units: i64,
    quantity_exponent: i32,
) -> Result<i64, MoneyError> {
    let product = i128::from(amount.units)
        .checked_mul(i128::from(quantity_units))
        .ok_or(MoneyError::OutOfRange)?;
    let divisor_exponent = u32::try_from(RATE_UNIT_EXPONENT - quantity_exponent)
        .map_err(|_| MoneyError::OutOfRange)?;
    let divisor = 10_i128
        .checked_pow(divisor_exponent)
        .ok_or(MoneyError::OutOfRange)?;
    round_rational_nanos(product, divisor)
}

/// Converts an exact nonnegative rational to `round_nano_num`'s fixed scale
/// without an earlier rounding. The sub-micro remainder is mapped to the same
/// side of the half boundary, so the one representation rounding still occurs
/// in `round_nano_num`.
fn round_rational_nanos(numerator: i128, divisor: i128) -> Result<i64, MoneyError> {
    if numerator < 0 || divisor <= 0 {
        return Err(MoneyError::OutOfRange);
    }
    let whole = numerator / divisor;
    let remainder = numerator % divisor;
    let mut scaled_remainder = remainder
        .checked_mul(NUMERATOR_SCALE)
        .ok_or(MoneyError::OutOfRange)?
        / divisor;
    if scaled_remainder == NUMERATOR_SCALE / 2
        && remainder.checked_mul(2).ok_or(MoneyError::OutOfRange)? > divisor
    {
        scaled_remainder += 1;
    }
    let normalized = whole
        .checked_mul(NUMERATOR_SCALE)
        .and_then(|value| value.checked_add(scaled_remainder))
        .ok_or(MoneyError::OutOfRange)?;
    round_nano_num(normalized)
}

/// The rate of a role in the measurement's unit before any condition but the
/// cache lifetime, which the unit states.
struct UnconditionalRate<'a> {
    key: String,
    /// `None` for a rate per million tokens.
    unit: Option<&'a str>,
    ttl: Option<&'static str>,
}

/// `None` when no rate key can describe the measurement as `role`.
fn unconditional_rate<'a>(
    measurement: &'a MeasurementPlan,
    role: &str,
) -> Option<UnconditionalRate<'a>> {
    let ttl = (role == "cache_write")
        .then(|| cache_write_ttl(&measurement.unit))
        .flatten();
    let token = measurement.unit == "token" || ttl.is_some();
    let key = if token {
        // The prompt size and cache-write unit, not the producer's media
        // labels, determine the context and lifetime conditions.
        if measurement.price_selectors.contains_key("above_context")
            || measurement.price_selectors.contains_key("ttl")
        {
            return None;
        }
        rate_fact_key(role, "token")?.to_string()
    } else {
        if !RATE_UNITS.contains(&measurement.unit.as_str())
            || (!RATE_ROLES.contains(&role) && role != "request")
            || ((role == "request") != (measurement.unit == "request"))
        {
            return None;
        }
        format!("rate.{role}.per_{}", measurement.unit)
    };
    let unit = (!token).then_some(measurement.unit.as_str());
    Some(UnconditionalRate { key, unit, ttl })
}

fn measurement_rate_key(
    snapshot: &CatalogSnapshot,
    measurement: &MeasurementPlan,
    role: &str,
    recorded_mode: Option<&str>,
    window: Option<&str>,
) -> Option<String> {
    let UnconditionalRate { key, unit, ttl } = unconditional_rate(measurement, role)?;
    let mut selectors = measurement.price_selectors.clone();
    if let Some(ttl) = ttl {
        selectors.insert("ttl".into(), ttl.into());
    }
    // As for token keys, a record stating a standard mode (`STANDARD_MODES`:
    // "standard" or "default") prices at the base rate; only another mode,
    // such as "fast", selects a conditional price.
    if let Some(mode) = stated_mode_condition(recorded_mode) {
        selectors.insert("mode".into(), mode.into());
    }
    // A call inside a price window prices from the token rate's
    // `.window.<name>` key. The catalog serves it after any context and mode
    // selector (`rate.input.above_context.<n>.mode.fast.window.peak`), and
    // the absent key below is spelled the same way because the selectors are
    // kept in name order.
    if let Some(window) = window.filter(|_| unit.is_none()) {
        selectors.insert("window".into(), window.into());
    }
    served_rate_key(snapshot, role, unit, &key, selectors)
}

/// The catalog's key for exactly these conditions. When it serves none, the
/// key it would have, starting with `base`; when it serves two, `None`.
fn served_rate_key(
    snapshot: &CatalogSnapshot,
    role: &str,
    unit: Option<&str>,
    base: &str,
    selectors: BTreeMap<String, String>,
) -> Option<String> {
    if selectors.is_empty() {
        return Some(base.to_owned());
    }
    // Selector ordering is not a pricing dimension. Match the complete set,
    // including catalog refusals, and never fall back to a less specific price.
    let keys: std::collections::BTreeSet<_> = snapshot
        .facts
        .keys()
        .chain(snapshot.withheld_facts.keys())
        .chain(snapshot.uncertain_facts.keys())
        .collect();
    let mut matches = keys.into_iter().filter(|key| {
        parse_rate_key(key).is_ok_and(|parsed| {
            parsed.role == role && parsed.unit == unit && parsed.selectors == selectors
        })
    });
    let first = matches.next();
    if matches.next().is_some() {
        return None;
    }
    Some(first.cloned().unwrap_or_else(|| {
        let mut absent = base.to_owned();
        for (selector, value) in selectors {
            absent.push_str(&format!(".{selector}.{value}"));
        }
        absent
    }))
}

/// `None` when the served window rate `amount` is exactly the base rate times
/// the window's multiplier, compared as exact rationals. Otherwise the base
/// rate it was checked against, as served (`value` is null when the reply
/// served no readable base rate for the key), for the refused row's
/// catalog_entry.
fn window_base_mismatch(
    snapshot: &CatalogSnapshot,
    choice: &RateChoice,
    window: &ActiveWindow,
    amount: &Amount,
) -> Option<Value> {
    let base_entry = choice.window_base(snapshot);
    let exact = base_entry
        .and_then(|entry| serde_json::from_value::<RateValue>(entry.clone()).ok())
        .is_some_and(|base| {
            matches!(base, RateValue::Priced { amount: ref base_amount, .. }
                if time_window::is_exact_multiple(base_amount, amount, window.multiplier))
        });
    (!exact).then(|| json!({"fact_key": choice.base_key, "value": base_entry}))
}

/// Keeps decimal quantities exact until money reaches its single rounding site.
fn quantity_ratio(units: u64, exponent: i32) -> Result<(i128, i128), MoneyError> {
    let scale = 10_i128
        .checked_pow(exponent.unsigned_abs())
        .ok_or(MoneyError::OutOfRange)?;
    if exponent >= 0 {
        Ok((
            i128::from(units)
                .checked_mul(scale)
                .ok_or(MoneyError::OutOfRange)?,
            1,
        ))
    } else {
        Ok((i128::from(units), scale))
    }
}

fn adjust_quantity(
    units: i64,
    exponent: i32,
    increment: &Increment,
    minimum: &MinimumQuantity,
) -> Result<(u64, i32), MoneyError> {
    let units = u64::try_from(units).map_err(|_| MoneyError::OutOfRange)?;
    let (mut numerator, mut denominator) = quantity_ratio(units, exponent)?;
    let mut priced = (units, exponent);
    // A stated minimum is a floor on charged usage, so apply it after quantum
    // rounding, even when that minimum is not itself a quantum multiple.
    if let Increment::Quantum { quantity } = increment {
        let quantum = i128::from(*quantity);
        let divisor = denominator
            .checked_mul(quantum)
            .filter(|value| *value > 0)
            .ok_or(MoneyError::OutOfRange)?;
        let quanta = (numerator / divisor)
            .checked_add(i128::from(numerator % divisor != 0))
            .ok_or(MoneyError::OutOfRange)?;
        numerator = quanta.checked_mul(quantum).ok_or(MoneyError::OutOfRange)?;
        denominator = 1;
        priced = (
            u64::try_from(numerator).map_err(|_| MoneyError::OutOfRange)?,
            0,
        );
    }
    if let MinimumQuantity::Minimum { quantity } = minimum {
        let floor = i128::from(*quantity)
            .checked_mul(denominator)
            .ok_or(MoneyError::OutOfRange)?;
        if numerator < floor {
            priced = (*quantity, 0);
        }
    }
    Ok(priced)
}

fn price_unit_exact(
    amount: &Amount,
    units: u64,
    exponent: i32,
    per: u64,
) -> Result<i64, MoneyError> {
    let (quantity, scale) = quantity_ratio(units, exponent)?;
    let numerator = quantity
        .checked_mul(i128::from(amount.units))
        .ok_or(MoneyError::OutOfRange)?;
    let denominator = scale
        .checked_mul(i128::from(per))
        .ok_or(MoneyError::OutOfRange)?;
    crate::money::round_nano_ratio(numerator, denominator)
}

fn rate_fact_key(role: &str, unit: &str) -> Option<&'static str> {
    if unit != "token" {
        return None;
    }
    match role {
        "input" => Some("rate.input"),
        "output" => Some("rate.output"),
        "cache_read" => Some("rate.cache_read"),
        "cache_write" => Some("rate.cache_write"),
        "reasoning" => Some("rate.reasoning"),
        "input_audio" => Some("rate.input_audio"),
        "output_audio" => Some("rate.output_audio"),
        "cached_input_audio" => Some("rate.cached_input_audio"),
        "input_image" => Some("rate.input_image"),
        "cached_input_image" => Some("rate.cached_input_image"),
        "input_video" => Some("rate.input_video"),
        "cached_input_video" => Some("rate.cached_input_video"),
        "output_image" => Some("rate.output_image"),
        "output_video" => Some("rate.output_video"),
        // `standby` is priced only as `rate.standby.per_second`, so it has no
        // per-million-token key here.
        _ => None,
    }
}

/// Roles whose tokens are part of the prompt a request sends.
const PROMPT_ROLES: [&str; 3] = ["input", "cache_read", "cache_write"];

/// Whether a prompt role's unit counts toward the prompt: plain `token`, or
/// any cache-write lifetime unit such as `token_cache_1h`. A producer records
/// a split cache write in lifetime units and a plain `token` write only when
/// there is no split, so the two never repeat each other. A cache write is
/// sent as prompt whatever its lifetime, so every lifetime unit counts;
/// leaving one out would put a long prompt under a context tier's threshold.
fn is_prompt_unit(unit: &str) -> bool {
    unit == "token" || cache_write_ttl(unit).is_some()
}

/// Power of ten a stored token quantity may carry, at the finest.
const PROMPT_SCALE_EXPONENT: u32 = 9;

/// The size of one request's prompt, held exactly: stored quantities may
/// carry a negative decimal exponent, so the sum is kept in units of
/// 10^-9 tokens rather than rounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PromptSize {
    scaled_tokens: i128,
}

impl PromptSize {
    /// Whether the prompt is larger than an `.above_context.<threshold>` tier's
    /// threshold, which is when the tier's rates apply.
    pub(crate) fn exceeds(self, threshold: u64) -> bool {
        self.scaled_tokens > i128::from(threshold) * 10_i128.pow(PROMPT_SCALE_EXPONENT)
    }

    /// The prompt in whole tokens, rounded up. It exceeds a whole threshold
    /// exactly when the prompt itself does.
    fn rounded_up(self) -> Option<u64> {
        let scale = 10_i128.pow(PROMPT_SCALE_EXPONENT);
        u64::try_from(self.scaled_tokens.checked_add(scale - 1)? / scale).ok()
    }
}

/// The prompt of one request: the sum of its `input`, `cache_read` and
/// `cache_write` token measurements (see [`is_prompt_unit`]). A long-context
/// tier's threshold applies to the whole prompt, not to uncached input alone,
/// so a request whose input is small but whose cache read is large still
/// crosses it. Ledger pricing and the multiplier both decide tiers with this,
/// so neither prices a request at a rate the other would not.
///
/// Each item is `(role, unit, quantity units, quantity exponent)`. A prompt
/// measurement the event does not carry counts as zero. One it carries with
/// no quantity, a negative quantity, or an exponent outside `-9..=0` makes
/// the prompt unknown (`None`): its size cannot be summed, and a caller that
/// must decide a tier refuses rather than assume the base rate.
pub(crate) fn prompt_size<'a>(
    measurements: impl IntoIterator<Item = (&'a str, &'a str, Option<i64>, Option<i32>)>,
) -> Option<PromptSize> {
    let mut scaled_tokens: i128 = 0;
    for (role, unit, units, exponent) in measurements {
        if !PROMPT_ROLES.contains(&role) || !is_prompt_unit(unit) {
            continue;
        }
        let (units, exponent) = units.zip(exponent)?;
        if units < 0 {
            return None;
        }
        let scale = PROMPT_SCALE_EXPONENT.checked_add_signed(exponent)?;
        if scale > PROMPT_SCALE_EXPONENT {
            return None;
        }
        let scaled = i128::from(units).checked_mul(10_i128.pow(scale))?;
        scaled_tokens = scaled_tokens.checked_add(scaled)?;
    }
    Some(PromptSize { scaled_tokens })
}

fn unpriced_all(
    plan: &RepricePlan,
    reason: UnpricedReason,
    catalog_source: Option<String>,
    resolved_at_ms: Option<i64>,
    catalog_entry: Option<Value>,
) -> ResolvedReprice {
    ResolvedReprice::for_plan(
        plan,
        plan.targets
            .iter()
            .map(|measurement| ResolvedMeasurement {
                role: measurement.role.clone(),
                unit: measurement.unit.clone(),
                supersedes: head_id(measurement),
                decision: ChargeDecision::Unpriced {
                    reason,
                    catalog_source: catalog_source.clone(),
                    resolved_at_ms,
                    catalog_entry: catalog_entry.clone(),
                },
            })
            .collect(),
    )
}

fn head_id(measurement: &MeasurementPlan) -> Option<i64> {
    measurement
        .current_head
        .as_ref()
        .map(|head| head.charge_key)
}

fn write_event_pricing_state(
    tx: &Transaction<'_>,
    event_id: &str,
    currency: Option<&str>,
    advance: Option<(i64, i64, ChargeBasis)>,
) -> rusqlite::Result<usize> {
    let (current, next, basis) = advance.map_or((None, None, None), |(current, next, basis)| {
        (Some(current), Some(next), Some(basis.as_str()))
    });
    execute_cached(
        tx,
        "UPDATE usage_event SET currency=COALESCE(currency,?1),
             pricing_generation=COALESCE(?2,pricing_generation), charge_basis=COALESCE(?5,charge_basis)
         WHERE event_id=?3 AND (?4 IS NULL OR pricing_generation=?4)",
        params![currency, next, event_id, current, basis],
    )
}

/// A producer correction needs the call's original currency, even when the
/// carried call has not yet been priced. Keep the pricing generation unchanged.
pub fn establish_carried_currency_in_tx(
    tx: &Transaction<'_>,
    event_id: &str,
    currency: &str,
) -> rusqlite::Result<()> {
    write_event_pricing_state(tx, event_id, Some(currency), None)?;
    Ok(())
}

fn resolved_currency(
    current: Option<&str>,
    measurements: &[ResolvedMeasurement],
) -> Result<Option<String>, PricingError> {
    let mut resolved = current.map(str::to_string);
    for measurement in measurements {
        let candidate = match &measurement.decision {
            ChargeDecision::Priced { amount, .. } => Some(amount.currency.as_str()),
            ChargeDecision::Covered { currency } => Some(currency.as_str()),
            ChargeDecision::Unpriced { .. } => None,
        };
        if let Some(candidate) = candidate {
            match resolved.as_deref() {
                Some(existing) if existing != candidate => {
                    return Err(PricingError::Refused(
                        PricingRefusal::CatalogCurrencyMismatch,
                    ));
                }
                None => resolved = Some(candidate.to_string()),
                _ => {}
            }
        }
    }
    Ok(resolved)
}

pub(crate) fn resolve_carried_currency(
    plan: &RepricePlan,
    resolved: Result<ResolvedReprice, PricingError>,
) -> Result<ResolvedReprice, PricingError> {
    if plan.pricing_generation != 0 || plan.currency.is_none() {
        return resolved;
    }
    // The correction fixed this call's currency before its first price. Do not
    // repeat a failed queue write or use the catalog's different currency.
    let resolved = resolved.and_then(|resolved| {
        resolved_currency(plan.currency.as_deref(), &resolved.measurements)?;
        Ok(resolved)
    });
    if matches!(
        resolved,
        Err(PricingError::Refused(
            PricingRefusal::CatalogCurrencyMismatch
        ))
    ) {
        return Ok(unpriced_all(
            plan,
            UnpricedReason::NoRate,
            None,
            None,
            Some(json!({
                "reason": PricingRefusal::CatalogCurrencyMismatch.as_str(),
                "recorded_currency": plan.currency,
            })),
        ));
    }
    resolved
}

fn parse_head_outcome(value: &str) -> rusqlite::Result<HeadOutcome> {
    match value {
        "priced" => Ok(HeadOutcome::Priced),
        "covered" => Ok(HeadOutcome::Covered),
        "unpriced" => Ok(HeadOutcome::Unpriced),
        _ => Err(stored_integrity_error(
            5,
            Type::Text,
            format!("unknown priced_charge.outcome '{value}'"),
        )),
    }
}

fn stored_integrity_error(column: usize, kind: Type, detail: String) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        column,
        kind,
        Box::new(std::io::Error::new(std::io::ErrorKind::InvalidData, detail)),
    )
}

#[cfg(test)]
mod tests {
    include!("pricing_unit_billing_tests.rs");
    include!("pricing/catalog_regression_tests.rs");
    include!("media_pricing_tests.rs");
    include!("pricing_reasoning_billed_as_tests.rs");
    include!("pricing_cache_write_billed_as_tests.rs");
    include!("pricing/time_window_tests.rs");
    include!("pricing/mode_name_tests.rs");
    include!("pricing/stated_zero_tests.rs");
    include!("pricing/context_tier_tests.rs");
    include!("pricing/credit_tests.rs");

    #[test]
    fn corrupt_head_outcome_names_the_stored_value() {
        let error = parse_head_outcome("broken").unwrap_err();
        assert!(matches!(
            error,
            rusqlite::Error::FromSqlConversionFailure(5, Type::Text, _)
        ));
        assert!(error
            .to_string()
            .contains("unknown priced_charge.outcome 'broken'"));
        assert_eq!(parse_head_outcome("priced").unwrap(), HeadOutcome::Priced);
    }

    #[test]
    fn a_resolution_for_another_plan_writes_no_charges_or_generation() {
        let mut conn = conn();
        let first = record(
            &mut conn,
            "first-plan",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let second = record(
            &mut conn,
            "second-plan",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(2_000_000))],
        );
        let first_plan = read_reprice(&conn, &first).unwrap();
        let second_plan = read_reprice(&conn, &second).unwrap();
        let resolved = resolve_reprice(
            &second_plan,
            &client(FakeCatalog::new(BTreeMap::from([(
                "rate.input".into(),
                rate(3_000_000_000),
            )]))),
        )
        .unwrap();
        let tx = conn.transaction().unwrap();
        let result = commit_reprice_in_tx(
            &tx,
            &first_plan,
            &resolved,
            1_000,
            PricingOrigin::OperatorReprice,
        );
        let rows: i64 = tx
            .query_row("SELECT COUNT(*) FROM priced_charge", [], |row| row.get(0))
            .unwrap();
        let generation: i64 = tx
            .query_row(
                "SELECT pricing_generation FROM usage_event WHERE event_id=?1",
                [&first],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            (rows, generation),
            (0, 0),
            "a foreign resolution must not write money or advance the plan"
        );
        assert!(matches!(
            result,
            Err(PricingError::Refused(PricingRefusal::Malformed))
        ));
        tx.commit().unwrap();
        assert_eq!(
            pending_events(&conn, PendingRun::After(0), 10)
                .unwrap()
                .0
                .len(),
            2
        );
    }

    /// Both selections seek in the queue's key and stop at the limit. A sort, or
    /// a scan of the queue or of the ledger, would make every group cost what
    /// is queued or recorded.
    #[test]
    fn selecting_pending_events_seeks_in_the_queue_and_never_sorts() {
        let conn = conn();
        for (sql, bound) in [
            (PENDING_AFTER_SQL, "event_key>?"),
            (PENDING_BEFORE_SQL, "event_key<?"),
        ] {
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap()
                .query_map([1, 100], |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(
                plan,
                [
                    format!("SEARCH pending USING PRIMARY KEY ({bound})"),
                    "SEARCH event USING INTEGER PRIMARY KEY (rowid=?)".to_string(),
                ]
            );
        }
    }

    #[test]
    fn charge_rows_preserve_write_path_origin() {
        let origins = [PricingOrigin::PricingPass, PricingOrigin::OperatorReprice].map(|origin| {
            let mut conn = conn();
            let event_id = record(
                &mut conn,
                "same-event",
                ChargeBasis::MeteredApi,
                Some(700),
                vec![measurement("input", Some(1_000_000))],
            );
            let fake =
                FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(3_000_000_000))]));
            reprice_event(&mut conn, &event_id, &client(fake), 1_000, origin).unwrap();
            conn.query_row(
                "SELECT origin FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |r| r.get::<_, String>(0),
            )
            .unwrap()
        });
        assert_eq!(origins, ["pricing_pass", "operator_reprice"]);
    }

    fn correction_request(
        event_id: &str,
        basis: ChargeBasis,
    ) -> crate::ingest::BasisCorrectRequest {
        crate::ingest::BasisCorrectRequest {
            event_id: event_id.into(),
            corrected_basis: basis,
            reason: "classification evidence".into(),
        }
    }

    fn correct(conn: &mut Connection, event_id: &str, basis: ChargeBasis, catalog: &CatalogClient) {
        let plan =
            crate::subscription::read_basis_correction(conn, &correction_request(event_id, basis))
                .unwrap();
        assert!(conn.is_autocommit());
        let resolved = crate::subscription::resolve_reprice(&plan, catalog).unwrap();
        let tx = conn.transaction().unwrap();
        crate::ingest::correct_basis_in_tx(&tx, &plan, &resolved, 1100).unwrap();
        tx.commit().unwrap();
    }

    fn charge_rows(conn: &Connection) -> Vec<Vec<rusqlite::types::Value>> {
        let mut stmt = conn
            .prepare("SELECT * FROM priced_charge ORDER BY charge_key")
            .unwrap();
        let columns = stmt.column_count();
        stmt.query_map([], |row| (0..columns).map(|i| row.get(i)).collect())
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    fn correction_head(
        conn: &Connection,
        event_id: &str,
    ) -> (String, String, i64, Option<i64>, Option<String>, String) {
        conn.query_row("SELECT charge_basis,outcome,basis_covered,charge_nanos,unpriced_reason,origin FROM priced_charge p WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) AND NOT EXISTS (SELECT 1 FROM priced_charge c WHERE c.supersedes=p.charge_key)", [event_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).unwrap()
    }

    #[test]
    fn basis_correction_metered_prices_and_preserves_catalog_reason() {
        for (facts, expected_money, expected_reason) in [
            (
                BTreeMap::from([("rate.input".into(), rate(3_000_000_000))]),
                Some(3_000_000_000),
                None,
            ),
            (BTreeMap::new(), None, Some("no_catalog_coverage")),
        ] {
            let mut conn = conn();
            let id = record(
                &mut conn,
                "correct",
                ChargeBasis::Unknown,
                Some(700),
                vec![measurement("input", Some(1_000_000))],
            );
            let fake = FakeCatalog::new(facts);
            let catalog = client(fake.clone());
            let before = fake.calls.load(Ordering::SeqCst);
            correct(&mut conn, &id, ChargeBasis::MeteredApi, &catalog);
            assert!(fake.calls.load(Ordering::SeqCst) > before);
            assert_eq!(
                correction_head(&conn, &id),
                (
                    "metered_api".into(),
                    if expected_money.is_some() {
                        "priced"
                    } else {
                        "unpriced"
                    }
                    .into(),
                    0,
                    expected_money,
                    expected_reason.map(str::to_owned),
                    "basis_correction".into()
                )
            );
        }
    }

    #[test]
    fn basis_correction_subscription_is_covered_without_catalog() {
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        crate::subscription::set_subscription_in_tx(
            &tx,
            &crate::subscription::SetSubscriptionRequest {
                account_ref: "account".into(),
                provider: "provider".into(),
                plan_name: "plan".into(),
                recurring_cost_minor: 100,
                currency: "USD".into(),
                amount_exponent: 2,
                period: crate::subscription::SubscriptionPeriod::Month,
                effective_from: 1,
            },
            None,
        )
        .unwrap();
        tx.commit().unwrap();
        let id = record(
            &mut conn,
            "correct",
            ChargeBasis::Unknown,
            Some(700),
            vec![measurement("input", Some(1))],
        );
        let fake = FakeCatalog::new(BTreeMap::new());
        let catalog = client(fake.clone());
        let before = fake.calls.load(Ordering::SeqCst);
        correct(&mut conn, &id, ChargeBasis::SubscriptionIncluded, &catalog);
        assert_eq!(fake.calls.load(Ordering::SeqCst), before);
        assert_eq!(
            correction_head(&conn, &id),
            (
                "subscription_included".into(),
                "covered".into(),
                1,
                Some(0),
                None,
                "basis_correction".into()
            )
        );
    }

    #[test]
    fn basis_correction_unknown_is_unpriced_without_catalog() {
        let mut conn = conn();
        let id = record(
            &mut conn,
            "correct",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1))],
        );
        let fake = FakeCatalog::new(BTreeMap::new());
        let catalog = client(fake.clone());
        let before = fake.calls.load(Ordering::SeqCst);
        correct(&mut conn, &id, ChargeBasis::Unknown, &catalog);
        assert_eq!(fake.calls.load(Ordering::SeqCst), before);
        assert_eq!(
            correction_head(&conn, &id),
            (
                "unknown".into(),
                "unpriced".into(),
                0,
                None,
                Some("charge_basis_unknown".into()),
                "basis_correction".into()
            )
        );
    }

    #[test]
    fn basis_correction_supersedes_every_head_preserving_every_prior_column() {
        let mut conn = conn();
        let id = record(
            &mut conn,
            "correct",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                measurement("input", Some(1_000_000)),
                measurement("output", Some(2_000_000)),
            ],
        );
        let catalog = client(FakeCatalog::new(BTreeMap::from([
            ("rate.input".into(), rate(3_000_000_000)),
            ("rate.output".into(), rate(4_000_000_000)),
        ])));
        reprice_event(&mut conn, &id, &catalog, 1000, PricingOrigin::PricingPass).unwrap();
        let before = charge_rows(&conn);
        assert_eq!(before.len(), 2);
        correct(&mut conn, &id, ChargeBasis::Unknown, &catalog);
        let after = charge_rows(&conn);
        assert_eq!(after.len(), 4);
        for prior in before {
            assert!(
                after.contains(&prior),
                "every column of a prior charge must remain unchanged"
            );
            let (basis, origin): (String, String) = conn
                .query_row(
                    "SELECT charge_basis,origin FROM priced_charge WHERE supersedes=?1",
                    [&prior[0]],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(
                (basis, origin),
                ("unknown".into(), "basis_correction".into())
            );
        }
        let projection: (String, i64) = conn
            .query_row(
                "SELECT charge_basis,pricing_generation FROM usage_event WHERE event_id=?1",
                [&id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(projection, ("unknown".into(), 2));
    }

    #[test]
    fn basis_correction_undated_remains_undated() {
        for basis in [ChargeBasis::Unknown, ChargeBasis::SubscriptionIncluded] {
            let mut conn = conn();
            let id = record(
                &mut conn,
                "correct",
                ChargeBasis::MeteredApi,
                None,
                vec![measurement("input", Some(1))],
            );
            correct(
                &mut conn,
                &id,
                basis,
                &client(FakeCatalog::new(BTreeMap::new())),
            );
            let head = correction_head(&conn, &id);
            assert_eq!(head.0, basis.as_str());
            assert_eq!(head.4.as_deref(), Some("undated_event"));
        }
    }

    #[test]
    fn basis_correction_same_basis_refuses_without_writes() {
        let mut conn = conn();
        let id = record(
            &mut conn,
            "correct",
            ChargeBasis::Unknown,
            Some(700),
            vec![measurement("input", Some(1))],
        );
        let error = crate::subscription::read_basis_correction(
            &conn,
            &correction_request(&id, ChargeBasis::Unknown),
        )
        .unwrap_err();
        assert_eq!(error.code(), "basis_unchanged");
        assert!(charge_rows(&conn).is_empty());
    }

    #[test]
    fn basis_correction_rolls_back_projection_when_append_fails() {
        let mut conn = conn();
        let id = record(
            &mut conn,
            "correct",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                measurement("input", Some(1)),
                measurement("output", Some(1)),
            ],
        );
        conn.execute_batch("CREATE TRIGGER kill_correction BEFORE INSERT ON priced_charge WHEN NEW.role='output' BEGIN SELECT RAISE(ABORT,'kill_between_projection_and_append'); END;").unwrap();
        let plan = crate::subscription::read_basis_correction(
            &conn,
            &correction_request(&id, ChargeBasis::Unknown),
        )
        .unwrap();
        let resolved = crate::subscription::resolve_reprice_without_catalog(&plan).unwrap();
        {
            let tx = conn.transaction().unwrap();
            let error =
                crate::ingest::correct_basis_in_tx(&tx, &plan, &resolved, 1100).unwrap_err();
            assert!(error
                .message()
                .contains("kill_between_projection_and_append"));
        }
        assert!(charge_rows(&conn).is_empty());
        let projection: (String, i64) = conn
            .query_row(
                "SELECT charge_basis,pricing_generation FROM usage_event WHERE event_id=?1",
                [&id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(projection, ("metered_api".into(), 0));
    }

    #[test]
    fn basis_correction_stale_resolution_refuses_without_writes() {
        let mut conn = conn();
        let id = record(
            &mut conn,
            "correct",
            ChargeBasis::Unknown,
            Some(700),
            vec![measurement("input", Some(1))],
        );
        let plan = crate::subscription::read_basis_correction(
            &conn,
            &correction_request(&id, ChargeBasis::MeteredApi),
        )
        .unwrap();
        let catalog = client(FakeCatalog::new(BTreeMap::new()));
        let resolved = crate::subscription::resolve_reprice(&plan, &catalog).unwrap();
        reprice_event(&mut conn, &id, &catalog, 1000, PricingOrigin::PricingPass).unwrap();
        let before = charge_rows(&conn);
        {
            let tx = conn.transaction().unwrap();
            let error =
                crate::ingest::correct_basis_in_tx(&tx, &plan, &resolved, 1100).unwrap_err();
            assert_eq!(error.code(), "pricing_superseded");
        }
        assert_eq!(charge_rows(&conn), before);
    }

    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use fusiform_protocol::{
        CatalogGetRequest, CatalogGetResponse, UncertainFactWire, WithheldFactWire,
    };
    use rusqlite::Connection;

    use super::*;
    use crate::catalog_client::{CatalogCallError, CatalogConnection};
    use crate::ingest::{record_event, EventRecordRequest, MeasurementInput};
    use crate::store::{initialize_connection, MIGRATIONS};
    use crate::test_support::{conn, measurement};

    /// An event's pricing state as its current charge heads describe it; the
    /// tests read it through `event_pricing_outcome` to check what repricing left.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum EventPricingOutcome {
        Priced {
            measurement_count: usize,
            charge_nanos: i64,
        },
        Unpriced {
            reason: HeadSummaryReason,
            measurement_count: usize,
            unpriced_measurements: usize,
            partial_charge_nanos: i64,
        },
    }

    /// Why `event_pricing_outcome` calls an event unpriced. This is the test
    /// helper's own summary of the heads, not a charge-row reason: no charge
    /// row is ever written with `NoMeasurements`, because an event with no
    /// measurement has nothing to write a row for.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum HeadSummaryReason {
        NoMeasurements,
        NoRate,
    }

    /// Reads a pricing plan through `read_reprice_in_tx` in its own read
    /// transaction. A measurement with no charge head is the initial unpriced
    /// state; recording and pricing are deliberately separate acts.
    fn read_reprice(conn: &Connection, event_id: &str) -> Result<RepricePlan, PricingError> {
        let tx = conn.unchecked_transaction()?;
        let plan = read_reprice_in_tx(&tx, event_id)?;
        tx.commit()?;
        Ok(plan)
    }

    /// Reprices one event through this module's read, resolve and commit steps,
    /// the same steps the subscription layer composes for the served reprice
    /// operation, without that layer's coverage re-check.
    fn reprice_event(
        conn: &mut Connection,
        event_id: &str,
        catalog: &CatalogClient,
        recorded_at_ms: i64,
        origin: PricingOrigin,
    ) -> Result<RepriceOutcome, PricingError> {
        let plan = read_reprice(conn, event_id)?;
        let resolved = resolve_reprice(&plan, catalog)?;
        let tx = conn.transaction()?;
        let outcome = commit_reprice_in_tx(&tx, &plan, &resolved, recorded_at_ms, origin)?;
        tx.commit()?;
        Ok(outcome)
    }

    fn record_credit_fixture(
        conn: &mut Connection,
        name: &str,
        at_ms: Option<i64>,
        model: Option<&str>,
        credit: Option<PlanCredit>,
        measurements: Vec<MeasurementInput>,
    ) -> String {
        let mut event: EventRecordRequest = serde_json::from_value(json!({
            "producer": "broca", "producer_ref": name,
            "provider": "anthropic", "model": model, "account_ref": "account",
            "auth_selection": "oauth:anthropic:personal",
            "charge_basis": "metered_api", "occurred_at_ms": at_ms,
            "measurements": measurements,
        }))
        .unwrap();
        event.plan_credit = credit;
        let tx = conn.transaction().unwrap();
        let recorded = crate::ingest::record_event_in_tx(
            &tx,
            &event,
            1_000,
            crate::ingest::DeliveryPath::Read,
        )
        .unwrap();
        tx.commit().unwrap();
        recorded.event_id
    }

    #[test]
    fn plan_credit_pricing_refusal_order_and_exact_entries() {
        let mut conn = conn();
        for (name, credit, entry) in [
            (
                "routing",
                PlanCredit::new(true, None),
                json!({"reason":"missing_credit_billing","paid_credits":true}),
            ),
            (
                "provider",
                PlanCredit::new(false, Some(true)),
                json!({"reason":"missing_credit_billing","provider_paid_credits":true}),
            ),
            (
                "both",
                PlanCredit::new(true, Some(true)),
                json!({"reason":"missing_credit_billing","paid_credits":true,"provider_paid_credits":true}),
            ),
        ] {
            // Neither absent catalog identity nor an unconfigured catalog can
            // turn this into an ordinary metered call.
            for model in [None, Some("claude")] {
                let id = record_credit_fixture(
                    &mut conn,
                    &format!("{name}-{model:?}"),
                    Some(700),
                    model,
                    credit,
                    vec![measurement("input", Some(10)), measurement("output", None)],
                );
                let plan = read_reprice(&conn, &id).unwrap();
                assert_eq!(plan.plan_credit, credit);
                let resolved = resolve_reprice_without_catalog(&plan).unwrap();
                let tx = conn.transaction().unwrap();
                commit_reprice_in_tx(&tx, &plan, &resolved, 1_000, PricingOrigin::PricingPass)
                    .unwrap();
                let rows = tx
                    .prepare(
                        "SELECT role,outcome,unpriced_reason,catalog_entry,
                                charge_nanos IS NULL AND catalog_source IS NULL AND resolved_at_ms IS NULL
                         FROM priced_charge JOIN usage_event USING(event_key)
                         WHERE event_id=?1 ORDER BY role",
                    )
                    .unwrap()
                    .query_map([&id], |r| {
                        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?,
                            r.get::<_, Option<String>>(3)?, r.get::<_, bool>(4)?))
                    })
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap();
                assert_eq!(
                    rows,
                    [
                        (
                            "input".into(),
                            "unpriced".into(),
                            "no_rate".into(),
                            Some(entry.to_string()),
                            true
                        ),
                        (
                            "output".into(),
                            "unpriced".into(),
                            "missing_quantity".into(),
                            None,
                            true
                        ),
                    ]
                );
                tx.commit().unwrap();
            }
        }

        for (at_ms, basis, reason) in [
            (
                None,
                Some(ChargeBasis::Unknown),
                UnpricedReason::UndatedEvent,
            ),
            (
                Some(700),
                Some(ChargeBasis::Unknown),
                UnpricedReason::ChargeBasisUnknown,
            ),
            (
                Some(700),
                Some(ChargeBasis::SubscriptionIncluded),
                UnpricedReason::NoSubscriptionInForce,
            ),
            (Some(700), None, UnpricedReason::MissingQuantity),
        ] {
            let id = record_credit_fixture(
                &mut conn,
                reason.as_str(),
                at_ms,
                None,
                PlanCredit::new(true, None),
                vec![measurement("input", None)],
            );
            let tx = conn.transaction().unwrap();
            let plan = read_plan_in_tx(&tx, &id, basis).unwrap();
            let resolved = resolve_reprice_without_catalog(&plan).unwrap();
            assert_eq!(
                resolved.measurements[0].decision,
                ChargeDecision::Unpriced {
                    reason,
                    catalog_source: None,
                    resolved_at_ms: None,
                    catalog_entry: None,
                }
            );
        }
    }

    #[test]
    fn plan_credit_pricing_skips_cached_dated_price_lookup_even_when_it_would_error() {
        let mut conn = conn();
        let record = |conn: &mut Connection, name, credit| {
            record_credit_fixture(
                conn,
                name,
                Some(700),
                Some("claude"),
                credit,
                vec![measurement("input", Some(10))],
            )
        };
        let paid = record(&mut conn, "paid", PlanCredit::new(true, None));
        let ordinary = record(&mut conn, "ordinary", None);
        crate::rate_era::publish(
            &conn,
            &crate::rate_era::FetchedModel {
                provider: "anthropic".into(),
                model: "claude".into(),
                reference: None,
                segments: serde_json::from_value(json!({"rate.input": [
                    {"from_ms":500,"until_ms":900,"state":"absent"},
                    crate::test_support::priced_era(900, None, 3_000)
                ]}))
                .unwrap(),
            },
            1,
        )
        .unwrap();
        assert!(!read_reprice(&conn, &ordinary).unwrap().had_dated_price);
        assert!(!read_reprice(&conn, &paid).unwrap().had_dated_price);
        // A missing rate table makes a lookup fail, not merely find no dated price.
        conn.execute("ALTER TABLE rate_era RENAME TO inaccessible_rate_era", [])
            .unwrap();
        assert!(matches!(
            read_reprice(&conn, &ordinary),
            Err(PricingError::Store(_))
        ));
        assert!(!read_reprice(&conn, &paid).unwrap().had_dated_price);
    }

    #[test]
    fn plan_credit_refusal_without_a_row_is_not_queued_again_by_a_cached_list_price() {
        let mut conn = conn();
        let ids =
            [("paid", PlanCredit::new(true, None)), ("ordinary", None)].map(|(name, credit)| {
                record_credit_fixture(
                    &mut conn,
                    name,
                    Some(700),
                    Some("claude"),
                    credit,
                    vec![measurement("input", Some(10))],
                )
            });
        let plans = ids.map(|id| read_reprice(&conn, &id).unwrap());
        // The rate cache learns a price for the time of both calls while the
        // catalog still has no row for their model.
        crate::rate_era::publish(
            &conn,
            &crate::rate_era::FetchedModel {
                provider: "anthropic".into(),
                model: "claude".into(),
                reference: None,
                segments: serde_json::from_value(json!({"rate.input": [
                    crate::test_support::priced_era(500, None, 3_000)
                ]}))
                .unwrap(),
            },
            1,
        )
        .unwrap();
        conn.execute("DELETE FROM pricing_pending", []).unwrap();
        let queued = plans.map(|plan| {
            let tx = conn.unchecked_transaction().unwrap();
            requeue_if_dated_price_arrived(&tx, &plan, &without_row(&plan)).unwrap();
            tx.query_row(
                "SELECT count(*) FROM pricing_pending WHERE event_key=?1",
                [plan.event_key],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
        });
        assert_eq!(
            queued,
            [0, 1],
            "only the list price of an API call is ready"
        );
    }

    #[test]
    fn plan_credit_pricing_errors_if_current_schema_loses_evidence_table() {
        let mut conn = conn();
        let id = record_credit_fixture(
            &mut conn,
            "paid",
            Some(700),
            Some("claude"),
            PlanCredit::new(true, None),
            vec![measurement("input", Some(10))],
        );
        conn.execute_batch(
            "CREATE TABLE cortexkit_schema_version(namespace TEXT, version INTEGER);
             INSERT INTO cortexkit_schema_version VALUES ('astrocyte',119);
             ALTER TABLE plan_credit RENAME TO inaccessible_plan_credit;",
        )
        .unwrap();
        assert!(matches!(
            read_reprice(&conn, &id),
            Err(PricingError::Store(rusqlite::Error::SqliteFailure(_, Some(message))))
                if message == "no such table: plan_credit"
        ));
    }

    /// Derives event state from measurement current heads. Row charges are summed
    /// after their independent representation rounding and are never re-rounded.
    fn event_pricing_outcome(
        conn: &Connection,
        event_id: &str,
    ) -> Result<EventPricingOutcome, PricingError> {
        let event_exists = conn
            .query_row(
                "SELECT 1 FROM usage_event WHERE event_id=?1",
                [event_id],
                |_| Ok(()),
            )
            .optional()?
            .is_some();
        if !event_exists {
            return Err(PricingError::Refused(PricingRefusal::NotFound));
        }
        let mut statement = conn.prepare(
            "SELECT pc.outcome,pc.charge_nanos
             FROM measurement m
             LEFT JOIN priced_charge pc
               ON pc.event_key=m.event_key AND pc.role=m.role AND pc.unit=m.unit
              AND NOT EXISTS (
                  SELECT 1 FROM priced_charge child WHERE child.supersedes=pc.charge_key
              )
             WHERE m.event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
        )?;
        let rows = statement
            .query_map([event_id], |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if rows.is_empty() {
            return Ok(EventPricingOutcome::Unpriced {
                reason: HeadSummaryReason::NoMeasurements,
                measurement_count: 0,
                unpriced_measurements: 0,
                partial_charge_nanos: 0,
            });
        }
        let mut total = 0_i128;
        let mut unpriced = 0;
        for (outcome, charge_nanos) in &rows {
            match outcome.as_deref() {
                Some("priced") => {
                    total = total
                        .checked_add(i128::from(
                            charge_nanos.ok_or(rusqlite::Error::InvalidQuery)?,
                        ))
                        .ok_or(PricingError::Refused(PricingRefusal::Malformed))?;
                }
                Some("covered") => {}
                Some("unpriced") | None => unpriced += 1,
                Some(_) => return Err(PricingError::Store(rusqlite::Error::InvalidQuery)),
            }
        }
        let total =
            i64::try_from(total).map_err(|_| PricingError::Refused(PricingRefusal::Malformed))?;
        if unpriced == 0 {
            Ok(EventPricingOutcome::Priced {
                measurement_count: rows.len(),
                charge_nanos: total,
            })
        } else {
            Ok(EventPricingOutcome::Unpriced {
                reason: HeadSummaryReason::NoRate,
                measurement_count: rows.len(),
                unpriced_measurements: unpriced,
                partial_charge_nanos: total,
            })
        }
    }

    struct FakeCatalog {
        response: Mutex<CatalogGetResponse>,
        calls: AtomicUsize,
        history_begins_at_ms: AtomicI64,
        requests: Mutex<Vec<CatalogGetRequest>>,
        /// Reads before this instant find no row for the model.
        first_row_ms: AtomicI64,
        /// Whether those reads are refused, as for a model that the catalog never
        /// saw. Otherwise the reply is empty.
        refuses_without_row: AtomicBool,
    }

    impl FakeCatalog {
        fn new(facts: BTreeMap<String, Value>) -> Arc<Self> {
            Arc::new(Self {
                response: Mutex::new(CatalogGetResponse {
                    trust_id: None,
                    overrides: Vec::new(),
                    source: "models.dev".into(),
                    resolved_at_ms: 1_000,
                    catalog_version: 7,
                    models: BTreeMap::from([("provider/model".into(), facts)]),
                    withheld: vec![],
                    uncertain: vec![],
                    next_page_token: None,
                    curated: vec![],
                    quality_scores: None,
                    canonical_links: vec![],
                    wire_corrections: vec![],
                    fact_overrides: vec![],
                    retired: vec![],
                    aliased: vec![],
                    plane: None,
                    billing_rules: vec![],
                    login_methods: vec![],
                    speed_twins: vec![],
                    time_windows: vec![],
                }),
                calls: AtomicUsize::new(0),
                history_begins_at_ms: AtomicI64::new(500),
                requests: Mutex::new(Vec::new()),
                first_row_ms: AtomicI64::new(i64::MIN),
                refuses_without_row: AtomicBool::new(false),
            })
        }

        fn set_facts(&self, facts: BTreeMap<String, Value>) {
            self.response.lock().unwrap().models =
                BTreeMap::from([("provider/model".into(), facts)]);
        }

        fn set_source(&self, source: &str) {
            self.response.lock().unwrap().source = source.into();
        }
    }

    impl CatalogConnection for FakeCatalog {
        fn catalog_status(
            &self,
            _: fusiform_protocol::StatusRequest,
        ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
            Ok(
                serde_json::from_value(json!({"source": "fake", "catalog_version": 0,
                "model_count": 0, "era_count": 0, "recent_polls": [],
                "history_begins_at_ms": self.history_begins_at_ms.load(Ordering::SeqCst)}))
                .unwrap(),
            )
        }

        fn catalog_get(
            &self,
            request: CatalogGetRequest,
        ) -> Result<CatalogGetResponse, CatalogCallError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.requests.lock().unwrap().push(request.clone());
            let mut response = self.response.lock().unwrap().clone();
            response.resolved_at_ms = request.at_ms.unwrap_or(response.resolved_at_ms);
            if response.resolved_at_ms < self.first_row_ms.load(Ordering::SeqCst) {
                if self.refuses_without_row.load(Ordering::SeqCst) {
                    return Err(CatalogCallError {
                        code: "no_coverage".into(),
                        message: "unknown model".into(),
                    });
                }
                response.models.clear();
                response.withheld.clear();
                response.time_windows.clear();
            }
            Ok(response)
        }
    }

    /// A chunk of `n` ends at the `n`th event after the cursor, so a chunk of
    /// one ends at the very next event; a chunk longer than what remains has
    /// no end and is the walk's last. Chunks follow the order of recording,
    /// whatever the ids are.
    #[test]
    fn a_reconcile_chunk_ends_at_its_nth_event_and_none_past_the_end() {
        let conn = conn();
        let keys = ["ev-c", "ev-a", "ev-b"].map(|event_id| {
            conn.execute(
                "INSERT INTO usage_event (event_id,producer,producer_ref,recorded_at_ms,charge_basis)
                 VALUES (?1,'broca',?1,1,'unknown')",
                [event_id],
            )
            .unwrap();
            conn.last_insert_rowid()
        });
        let chunk = |events: usize| std::num::NonZeroUsize::new(events).unwrap();
        let end =
            |after: i64, events: usize| reconcile_chunk_end(&conn, after, chunk(events)).unwrap();
        assert_eq!(end(0, 1), Some(keys[0]));
        assert_eq!(end(keys[0], 1), Some(keys[1]));
        assert_eq!(end(0, 3), Some(keys[2]));
        assert_eq!(end(0, 4), None);
        assert_eq!(end(keys[1], 2), None);
    }

    /// A range holds the events recorded after `after` up to `through`, and
    /// SQLite reaches them without the index of the hashed ids.
    #[test]
    fn a_reconcile_range_follows_the_order_of_recording() {
        let mut conn = conn();
        for name in ["one", "two", "three"] {
            let measurements = vec![measurement("input", Some(1))];
            record(
                &mut conn,
                name,
                ChargeBasis::MeteredApi,
                Some(700),
                measurements,
            );
        }
        let mut keys = conn
            .prepare("SELECT event_key FROM usage_event ORDER BY event_key")
            .unwrap();
        let keys = keys
            .query_map([], |row| row.get::<_, i64>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        let queued = |after: i64, through: Option<i64>| {
            conn.execute("DELETE FROM pricing_pending", []).unwrap();
            let added = reconcile_pending_range_in_tx(&conn, after, through).unwrap();
            let mut queued = conn
                .prepare("SELECT event_key FROM pricing_pending ORDER BY event_key")
                .unwrap();
            let queued = queued
                .query_map([], |row| row.get::<_, i64>(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(added, queued.len());
            queued
        };
        assert_eq!(queued(0, None), keys);
        assert_eq!(queued(keys[0], Some(keys[1])), [keys[1]]);
        assert_eq!(queued(keys[1], None), [keys[2]]);
        assert!(queued(keys[2], None).is_empty());
    }

    #[test]
    fn input_audio_catalog_rate_preserves_token_charges_and_prices_audio() {
        let mut token_charges = Vec::new();
        for with_audio in [false, true] {
            let mut conn = conn();
            let mut facts = BTreeMap::from([
                ("rate.input".into(), rate(3_000_000_000)),
                ("rate.output".into(), rate(15_000_000_000)),
            ]);
            if with_audio {
                facts.insert("rate.input_audio".into(), rate(6_000_000_000));
            }
            let catalog = client(FakeCatalog::new(facts));
            let event_id = record(
                &mut conn,
                "tokens",
                ChargeBasis::MeteredApi,
                Some(700),
                vec![
                    measurement("input", Some(1_000_000)),
                    measurement("output", Some(1_000_000)),
                ],
            );
            reprice_event(
                &mut conn,
                &event_id,
                &catalog,
                1_000,
                PricingOrigin::PricingPass,
            )
            .unwrap();
            let rows = conn
                .prepare("SELECT role,outcome,charge_nanos FROM priced_charge ORDER BY role")
                .unwrap()
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(
                rows,
                vec![
                    ("input".into(), "priced".into(), 3_000_000_000),
                    ("output".into(), "priced".into(), 15_000_000_000),
                ]
            );
            token_charges.push(rows);

            if with_audio {
                let audio_id = record(
                    &mut conn,
                    "audio",
                    ChargeBasis::MeteredApi,
                    Some(700),
                    vec![measurement("input_audio", Some(1_000_000))],
                );
                let plan = read_reprice(&conn, &audio_id).unwrap();
                let resolved = resolve_reprice(&plan, &catalog).unwrap();
                let tx = conn.transaction().unwrap();
                commit_reprice_in_tx(&tx, &plan, &resolved, 1_000, PricingOrigin::PricingPass)
                    .unwrap();
                tx.commit().unwrap();
                let stored: (String, i64, String) = conn
                    .query_row(
                        "SELECT outcome,charge_nanos,json_extract(catalog_entry,'$.fact_key')
                     FROM priced_charge WHERE role='input_audio'",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .unwrap();
                assert_eq!(
                    stored,
                    ("priced".into(), 6_000_000_000, "rate.input_audio".into())
                );
            }
        }
        assert_eq!(token_charges[0], token_charges[1]);
    }

    #[test]
    fn served_reasoning_price_is_not_replaced_by_the_output_price() {
        for (mode, key, nanos) in [
            (None, "rate.reasoning", 9_000_000),
            (Some("fast"), "rate.reasoning.mode.fast", 12_000_000),
        ] {
            let mut conn = conn();
            let event_id = record(
                &mut conn,
                "thinking",
                ChargeBasis::MeteredApi,
                Some(700),
                vec![measurement("reasoning", Some(1_000))],
            );
            // A separately priced reasoning role is not billed as output.
            let fake = FakeCatalog::new(BTreeMap::from([
                ("rate.output".into(), rate(3_000_000_000)),
                ("rate.output.mode.fast".into(), rate(6_000_000_000)),
                ("rate.reasoning".into(), rate(9_000_000_000)),
                ("rate.reasoning.mode.fast".into(), rate(12_000_000_000)),
            ]));
            let mut plan = read_reprice(&conn, &event_id).unwrap();
            plan.mode = mode.map(str::to_owned);
            let resolved = resolve_reprice(&plan, &client(fake)).unwrap();
            let tx = conn.transaction().unwrap();
            commit_reprice_in_tx(&tx, &plan, &resolved, 1_000, PricingOrigin::PricingPass).unwrap();
            tx.commit().unwrap();
            let stored: (String, i64, String) = conn.query_row(
                "SELECT outcome,charge_nanos,json_extract(catalog_entry,'$.fact_key') FROM priced_charge",
                [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap();
            assert_eq!(stored, ("priced".into(), nanos, key.into()));
        }
    }

    #[test]
    fn reasoning_without_a_served_rate_stays_no_rate() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "thinking",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("reasoning", Some(1_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([(
            "rate.output".into(),
            rate(3_000_000_000),
        )]));
        let plan = read_reprice(&conn, &event_id).unwrap();
        let resolved = resolve_reprice(&plan, &client(fake)).unwrap();
        let tx = conn.transaction().unwrap();
        commit_reprice_in_tx(&tx, &plan, &resolved, 1_000, PricingOrigin::PricingPass).unwrap();
        tx.commit().unwrap();
        let stored: (String, Option<i64>, String, String) = conn.query_row(
            "SELECT outcome,charge_nanos,unpriced_reason,json_extract(catalog_entry,'$.fact_key') FROM priced_charge",
            [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))).unwrap();
        assert_eq!(
            stored,
            (
                "unpriced".into(),
                None,
                "no_rate".into(),
                "rate.reasoning".into()
            )
        );
    }

    #[test]
    fn reasoning_billed_as_output_above_context_is_refused_like_output() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "thinking",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                measurement("input", Some(201)),
                measurement("output", Some(50)),
                measurement("reasoning", Some(100)),
            ],
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.output".into(), rate(3_000_000_000)),
            ("rate.output.above_context.200".into(), rate(6_000_000_000)),
            (
                "rate.reasoning".into(),
                json!({"state":"billed_as","key":"rate.output"}),
            ),
        ]));
        let plan = read_reprice(&conn, &event_id).unwrap();
        let resolved = resolve_reprice(&plan, &client(fake)).unwrap();
        let tx = conn.transaction().unwrap();
        commit_reprice_in_tx(&tx, &plan, &resolved, 1_000, PricingOrigin::PricingPass).unwrap();
        tx.commit().unwrap();
        let rows: Vec<(String, String, Option<i64>, String)> = conn
            .prepare(
                "SELECT role,outcome,charge_nanos,unpriced_reason FROM priced_charge ORDER BY role",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            rows,
            ["input", "output", "reasoning"].map(|role| (
                role.into(),
                "unpriced".into(),
                None,
                "rate_tiered".into()
            ))
        );
    }

    fn record(
        conn: &mut Connection,
        producer_ref: &str,
        basis: ChargeBasis,
        occurred_at_ms: Option<i64>,
        measurements: Vec<MeasurementInput>,
    ) -> String {
        record_for_provider(
            conn,
            producer_ref,
            "provider",
            basis,
            occurred_at_ms,
            measurements,
        )
    }

    fn record_for_provider(
        conn: &mut Connection,
        producer_ref: &str,
        provider: &str,
        basis: ChargeBasis,
        occurred_at_ms: Option<i64>,
        measurements: Vec<MeasurementInput>,
    ) -> String {
        record_for_model(
            conn,
            producer_ref,
            (provider, "model"),
            basis,
            occurred_at_ms,
            measurements,
        )
    }

    fn record_for_model(
        conn: &mut Connection,
        producer_ref: &str,
        (provider, model): (&str, &str),
        basis: ChargeBasis,
        occurred_at_ms: Option<i64>,
        measurements: Vec<MeasurementInput>,
    ) -> String {
        record_event(
            conn,
            &EventRecordRequest {
                producer: "producer".into(),
                producer_lineage: Some("lineage".into()),
                producer_ref: producer_ref.into(),
                prior_event_ref: None,
                harness: None,
                project_root: None,
                session: None,
                run_ref: None,
                flow_ref: None,
                runner: None,
                work_class: None,
                occurred_at_ms,
                emitted_at_ms: None,
                terminal_status: Some("failed".into()),
                attempt_ordinal: None,
                vendor_request_id: None,
                provider: Some(provider.into()),
                model: Some(model.into()),
                account_ref: Some("account".into()),
                auth_selection: None,
                resolved_credential: None,
                plan_credit: None,
                raw_plan_credit: None,
                budget_request_id: None,
                owner: None,
                charge_basis_mapping_version: None,
                charge_basis_overrides: None,
                charge_basis: basis,
                measurements,
                step_detail: Default::default(),
            },
            900,
        )
        .unwrap()
        .event_id
    }

    fn rate(units: i64) -> Value {
        json!({
            "state": "priced",
            "units": units,
            "exponent": 9,
            "currency": "USD",
            "unit_provenance": {"kind": "stated"}
        })
    }

    fn client(fake: Arc<FakeCatalog>) -> CatalogClient {
        CatalogClient::new(fake, 500)
    }

    fn count(conn: &Connection, event_id: &str) -> i64 {
        conn.query_row(
            "SELECT COUNT(*) FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
            [event_id],
            |row| row.get(0),
        )
        .unwrap()
    }

    #[test]
    fn no_measurements_to_price_refuses_without_stored_rows() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "empty",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![],
        );
        let fake = FakeCatalog::new(BTreeMap::new());
        assert!(matches!(
            reprice_event(
                &mut conn,
                &event_id,
                &client(fake),
                1_000,
                PricingOrigin::PricingPass
            ),
            Err(PricingError::Refused(PricingRefusal::NoMeasurementsToPrice))
        ));
        assert_eq!(count(&conn, &event_id), 0);
        assert_eq!(
            event_pricing_outcome(&conn, &event_id).unwrap(),
            EventPricingOutcome::Unpriced {
                reason: HeadSummaryReason::NoMeasurements,
                measurement_count: 0,
                unpriced_measurements: 0,
                partial_charge_nanos: 0,
            }
        );
    }

    fn assert_local_unpriced_without_catalog(
        name: &str,
        basis: ChargeBasis,
        occurred_at_ms: Option<i64>,
        reason: UnpricedReason,
    ) {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            name,
            basis,
            occurred_at_ms,
            vec![measurement("input", Some(1))],
        );
        let fake = FakeCatalog::new(BTreeMap::new());
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake.clone()),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(fake.calls.load(Ordering::SeqCst), 0);
        let stored: String = conn
            .query_row(
                "SELECT unpriced_reason FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stored, reason.as_str());
    }

    #[test]
    fn undated_event_is_unpriced_without_catalog_io() {
        assert_local_unpriced_without_catalog(
            "undated",
            ChargeBasis::MeteredApi,
            None,
            UnpricedReason::UndatedEvent,
        );
    }

    #[test]
    fn undated_deepseek_event_is_unpriced_before_coverage_gap_check() {
        let mut conn = conn();
        let event_id = record_for_provider(
            &mut conn,
            "undated-deepseek",
            "deepseek",
            ChargeBasis::MeteredApi,
            None,
            vec![measurement("input", Some(1))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(3_000))]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake.clone()),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(fake.calls.load(Ordering::SeqCst), 0);
        let reason: String = conn
            .query_row(
                "SELECT unpriced_reason FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(reason, "undated_event");
    }

    #[test]
    fn unknown_charge_basis_is_unpriced_without_catalog_io() {
        assert_local_unpriced_without_catalog(
            "unknown",
            ChargeBasis::Unknown,
            Some(700),
            UnpricedReason::ChargeBasisUnknown,
        );
    }

    #[test]
    fn subscription_without_plan_is_unpriced_without_catalog_io() {
        assert_local_unpriced_without_catalog(
            "subscription",
            ChargeBasis::SubscriptionIncluded,
            Some(700),
            UnpricedReason::NoSubscriptionInForce,
        );
    }

    #[test]
    fn deepseek_before_time_banded_pricing_reaches_flat_catalog_rate() {
        let mut conn = conn();
        let before_band = CATALOG_COVERAGE_GAPS[0].3 - 1;
        let event_id = record_for_provider(
            &mut conn,
            "flat-rate",
            "deepseek",
            ChargeBasis::MeteredApi,
            Some(before_band),
            vec![measurement("input", Some(1_000_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::new());
        fake.response.lock().unwrap().models = BTreeMap::from([(
            "deepseek/model".into(),
            BTreeMap::from([("rate.input".into(), rate(3_000))]),
        )]);
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake.clone()),
            before_band,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
        let stored: (String, Option<i64>, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT outcome,charge_nanos,catalog_entry,unpriced_reason FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(stored.0, "priced", "{stored:?}");
        assert_eq!(stored.1, Some(3_000));
        assert!(stored.2.is_some(), "the catalog supplied this rate");
    }

    #[test]
    fn deepseek_time_banded_rate_is_unpriced_without_guessing_a_selector() {
        let mut conn = conn();
        let event_id = record_for_provider(
            &mut conn,
            "time-banded",
            "deepseek",
            ChargeBasis::MeteredApi,
            Some(CATALOG_COVERAGE_GAPS[0].3),
            vec![measurement("input", Some(1))],
        );
        let fake = reply_for(
            ("deepseek", "model"),
            BTreeMap::from([("rate.input".into(), rate(3_000))]),
        );
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake.clone()),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        // The gap is decided from the reply to the call's own read, which
        // serves no window definition here.
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
        let stored: (String, Option<i64>, Option<String>) = conn
            .query_row(
                "SELECT unpriced_reason,resolved_at_ms,catalog_entry FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        // catalog_entry must be NULL, not a synthesised object: nothing the
        // catalog served prices the call, and that column is
        // where a catalog's own bytes go. Asserting the effect rather than the
        // verdict is what makes this a fence — the previous version of this
        // test checked only the reason, which is why 80 production rows carry
        // a local sentence in a producer's column.
        assert_eq!(stored, ("rate_time_banded".into(), None, None));
    }

    /// The catalog's `deepseek/search` key: 75 × 10⁻² USD per 1,000 requests.
    fn deepseek_search_rate() -> Value {
        let mut value = rate(75);
        value["exponent"] = json!(2);
        value["per"] = json!(1000);
        value["increment"] = json!({"kind":"unknown"});
        value["minimum_quantity"] = json!({"kind":"unknown"});
        value
    }

    fn search_request(quantity: i64) -> MeasurementInput {
        MeasurementInput {
            unit: "request".into(),
            ..measurement("request", Some(quantity))
        }
    }

    /// Every stored row of the event, by role:
    /// (role, unit, outcome, charge_nanos, unpriced_reason, resolved_at_ms,
    /// catalog_entry fact key).
    #[allow(clippy::type_complexity)]
    fn banded_rows(
        conn: &Connection,
        event_id: &str,
    ) -> Vec<(
        String,
        String,
        String,
        Option<i64>,
        Option<String>,
        Option<i64>,
        Option<String>,
    )> {
        conn.prepare(
            "SELECT role,unit,outcome,charge_nanos,unpriced_reason,resolved_at_ms,
                    json_extract(catalog_entry,'$.fact_key')
             FROM priced_charge
             WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)
             ORDER BY role,unit",
        )
        .unwrap()
        .query_map([event_id], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    }

    /// A per-request rate has no band axis, so a DeepSeek web search after
    /// the band date prices from its own catalog key.
    #[test]
    fn deepseek_search_request_after_band_date_prices_at_its_flat_request_rate() {
        let mut conn = conn();
        let banded = CATALOG_COVERAGE_GAPS[0].3;
        let event_id = record_for_model(
            &mut conn,
            "web-search",
            ("deepseek", "search"),
            ChargeBasis::MeteredApi,
            Some(banded),
            vec![search_request(1)],
        );
        let fake = FakeCatalog::new(BTreeMap::new());
        fake.response.lock().unwrap().models = BTreeMap::from([(
            "deepseek/search".into(),
            BTreeMap::from([("rate.request.per_request".into(), deepseek_search_rate())]),
        )]);
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake.clone()),
            banded,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            banded_rows(&conn, &event_id),
            vec![(
                "request".into(),
                "request".into(),
                "priced".into(),
                Some(750_000),
                None,
                Some(banded),
                Some("rate.request.per_request".into()),
            )]
        );
    }

    /// Token measurements, including a cache-write lifetime unit, keep the
    /// event-wide refusal when the reply serves no window definition: one
    /// lookup, and no catalog columns on the refused rows.
    #[test]
    fn deepseek_token_measurements_after_band_date_stay_time_banded() {
        let mut conn = conn();
        let event_id = record_for_provider(
            &mut conn,
            "chat",
            "deepseek",
            ChargeBasis::MeteredApi,
            Some(CATALOG_COVERAGE_GAPS[0].3),
            vec![
                measurement("input", Some(1_000)),
                measurement("output", Some(500)),
                MeasurementInput {
                    unit: "token_cache_5m".into(),
                    ..measurement("cache_write", Some(200))
                },
            ],
        );
        let fake = FakeCatalog::new(BTreeMap::new());
        fake.response.lock().unwrap().models = BTreeMap::from([(
            "deepseek/model".into(),
            BTreeMap::from([
                ("rate.input".into(), rate(3_000)),
                ("rate.output".into(), rate(3_000)),
                ("rate.cache_write.ttl.5m".into(), rate(3_000)),
            ]),
        )]);
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake.clone()),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
        let banded = |role: &str, unit: &str| {
            (
                role.into(),
                unit.into(),
                "unpriced".into(),
                None,
                Some("rate_time_banded".into()),
                None,
                None,
            )
        };
        assert_eq!(
            banded_rows(&conn, &event_id),
            vec![
                banded("cache_write", "token_cache_5m"),
                banded("input", "token"),
                banded("output", "token"),
            ]
        );
    }

    /// A mixed event refuses its token measurements and prices the request
    /// from the catalog, in one pricing pass that heads every measurement.
    #[test]
    fn deepseek_mixed_event_after_band_date_refuses_tokens_and_prices_the_request() {
        let mut conn = conn();
        let banded = CATALOG_COVERAGE_GAPS[0].3;
        let event_id = record_for_model(
            &mut conn,
            "chat-with-search",
            ("deepseek", "search"),
            ChargeBasis::MeteredApi,
            Some(banded),
            vec![
                measurement("input", Some(1_000)),
                search_request(1),
                MeasurementInput {
                    unit: "token_cache_5m".into(),
                    ..measurement("cache_write", Some(200))
                },
            ],
        );
        let fake = FakeCatalog::new(BTreeMap::new());
        fake.response.lock().unwrap().models = BTreeMap::from([(
            "deepseek/search".into(),
            BTreeMap::from([
                ("rate.input".into(), rate(3_000)),
                ("rate.cache_write.ttl.5m".into(), rate(3_000)),
                ("rate.request.per_request".into(), deepseek_search_rate()),
            ]),
        )]);
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake.clone()),
            banded,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(fake.calls.load(Ordering::SeqCst), 1);
        let refused = |role: &str, unit: &str| {
            (
                role.into(),
                unit.into(),
                "unpriced".into(),
                None,
                Some("rate_time_banded".into()),
                None,
                None,
            )
        };
        assert_eq!(
            banded_rows(&conn, &event_id),
            vec![
                refused("cache_write", "token_cache_5m"),
                refused("input", "token"),
                (
                    "request".into(),
                    "request".into(),
                    "priced".into(),
                    Some(750_000),
                    None,
                    Some(banded),
                    Some("rate.request.per_request".into()),
                ),
            ]
        );
        // Every measurement now has a head, so the event leaves the queue.
        let queued: i64 = conn
            .query_row("SELECT COUNT(*) FROM pricing_pending", [], |row| row.get(0))
            .unwrap();
        assert_eq!(queued, 0);
    }

    /// The coverage-gap list is the ONLY source of this refusal. Emptying it
    /// must let a gapped provider reach the catalog, which is the mutation
    /// that proves the list is load-bearing rather than decorative: with a
    /// hardcoded provider name there was nothing to empty, so no test could
    /// distinguish "the guard fired" from "the guard exists".
    ///
    /// The provider is the fixture's own `provider`, the single key the fake
    /// catalog files its row under. Any other name returns `no_rate` from a
    /// missing MODEL rather than a missing RATE, so the test would pass for a
    /// reason unrelated to the gap list.
    #[test]
    fn a_provider_absent_from_the_coverage_gap_list_reaches_the_catalog() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "not-gapped",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(3_000_000_000))]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake.clone()),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(
            fake.calls.load(Ordering::SeqCst),
            1,
            "a provider with no coverage gap must be looked up"
        );
        let (outcome, entry): (String, Option<String>) = conn
            .query_row(
                "SELECT outcome,catalog_entry FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(outcome, "priced");
        assert!(
            entry.is_some(),
            "a priced row records the bytes the catalog served"
        );
    }

    #[test]
    fn covered_head_sets_currency_in_the_generation_checked_transaction() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "covered",
            ChargeBasis::SubscriptionIncluded,
            Some(700),
            vec![measurement("input", Some(1))],
        );
        let plan = read_reprice(&conn, &event_id).unwrap();
        let resolved = resolve_subscription_coverage(&plan, "JPY").unwrap();
        let tx = conn.transaction().unwrap();
        commit_reprice_in_tx(&tx, &plan, &resolved, 1_000, PricingOrigin::PricingPass).unwrap();
        tx.commit().unwrap();
        let event: (String, i64, String, i64) = conn
            .query_row(
                "SELECT e.currency,e.pricing_generation,p.outcome,p.charge_nanos
                 FROM usage_event e JOIN priced_charge p ON p.event_key=e.event_key
                 WHERE e.event_id=?1",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(event, ("JPY".into(), 1, "covered".into(), 0));
    }

    fn assert_catalog_refusal_without_rows(name: &str, key: &str, entry: Value) {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            name,
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([(key.into(), entry)]));
        assert!(matches!(
            reprice_event(
                &mut conn,
                &event_id,
                &client(fake),
                1_000,
                PricingOrigin::PricingPass
            ),
            Err(PricingError::Catalog(_))
        ));
        assert_eq!(count(&conn, &event_id), 0);
        let generation: i64 = conn
            .query_row(
                "SELECT pricing_generation FROM usage_event WHERE event_id=?1",
                [&event_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(generation, 0);
    }

    /// A rate states its own exponent; the ledger restates it at nano-USD
    /// scale, exactly. $30/M stated as 3000 hundredths, as 30 dollars or as
    /// nanos prices and records the same rate. A finer exponent is accepted
    /// when it is a whole nano, and a rate finer than one nano stays unpriced
    /// rather than rounded.
    #[test]
    fn any_stated_rate_exponent_prices_exactly() {
        let priced = |nanos: i64, rate: i64| (Some(nanos), Some(rate), Some(9_i64), None::<String>);
        for (units, exponent, tokens, expected) in [
            (
                3_000_i64,
                2_u8,
                1_000_000_i64,
                priced(30_000_000_000, 30_000_000_000),
            ),
            (30, 0, 1_000_000, priced(30_000_000_000, 30_000_000_000)),
            (
                30_000_000_000,
                9,
                1_000_000,
                priced(30_000_000_000, 30_000_000_000),
            ),
            (50, 10, 1_000_000, priced(5, 5)),
            (
                5,
                10,
                1_000_000,
                (None, None, None, Some("arithmetic_out_of_range".into())),
            ),
        ] {
            let mut conn = conn();
            let id = record(
                &mut conn,
                "exponent",
                ChargeBasis::MeteredApi,
                Some(700),
                vec![measurement("input", Some(tokens))],
            );
            let catalog = client(FakeCatalog::new(BTreeMap::from([(
                "rate.input".into(),
                json!({"state":"priced","units":units,"exponent":exponent,"currency":"USD",
                    "unit_provenance":{"kind":"stated"}}),
            )])));
            reprice_event(&mut conn, &id, &catalog, 1_000, PricingOrigin::PricingPass).unwrap();
            let stored: (Option<i64>, Option<i64>, Option<i64>, Option<String>) = conn
                .query_row(
                    "SELECT charge_nanos, rate_units, rate_exponent, unpriced_reason FROM priced_charge",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .unwrap();
            assert_eq!(stored, expected, "{units}e-{exponent} x {tokens}");
        }
    }

    #[test]
    fn unknown_floor_variant_refuses() {
        assert_catalog_refusal_without_rows(
            "future-floor",
            "rate.input",
            json!({
                "state": "priced",
                "units": 3_000,
                "exponent": 9,
                "currency": "USD",
                "unit_provenance": {"kind": "stated"},
                "floor": {"kind": "future_floor"}
            }),
        );
    }

    #[test]
    fn priced_charge_records_floor_unknown_when_the_rate_carries_the_serde_default() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "floor-default",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(3_000_000_000))]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let stored: (String, Option<i64>) = conn
            .query_row(
                "SELECT floor_state,floor_units FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored, ("unknown".into(), None));
    }

    #[test]
    fn floor_minimum_round_trips_with_its_units() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "floor-minimum",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let mut rate_with_floor = rate(3_000_000_000);
        rate_with_floor["floor"] = json!({"kind": "minimum", "units": 64});
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate_with_floor)]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let stored: (String, i64) = conn
            .query_row(
                "SELECT floor_state,floor_units FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored, ("minimum".into(), 64));
    }

    #[test]
    fn unknown_catalog_rate_state_refuses_without_any_stored_state() {
        assert_catalog_refusal_without_rows(
            "future-state",
            "rate.input",
            json!({"state":"future_variant","metadata":{"kept":true}}),
        );
    }

    #[test]
    fn billing_plane_values_refuse_ordinary_pricing_without_any_stored_state() {
        for entry in [
            json!({"state": "billed_as", "key": "rate.output"}),
            json!({"state": "unpriced", "reason": "not_established"}),
        ] {
            assert_catalog_refusal_without_rows("plane-only", "rate.input", entry);
        }
    }

    #[test]
    fn unknown_catalog_unpriced_reason_refuses_without_any_stored_state() {
        assert_catalog_refusal_without_rows(
            "future-reason",
            "rate.input",
            json!({"state":"unpriced","reason":"future_reason"}),
        );
    }

    #[test]
    fn unrecognized_rate_sibling_refuses_without_any_stored_state() {
        assert_catalog_refusal_without_rows(
            "future-sibling",
            "rate.input.future_selector",
            rate(3_000),
        );
    }

    #[test]
    fn unknown_catalog_role_refuses_without_any_stored_state() {
        assert_catalog_refusal_without_rows("hologram", "rate.input_hologram", rate(6_000_000_000));
    }

    /// Base `rate.input` at 3 USD/M with `rate.input.mode.fast` at 6 USD/M and
    /// an unknown-selector sibling at 9 USD/M; charge nanos of each outcome.
    fn conditional_rate_charges(mode: Option<&str>) -> Vec<ChargeDecision> {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "conditional",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.input".into(), rate(3_000_000_000)),
            ("rate.input.mode.fast".into(), rate(6_000_000_000)),
            ("rate.input.region.eu".into(), rate(9_000_000_000)),
        ]));
        let tx = conn.transaction().unwrap();
        let mut plan = read_reprice_in_tx(&tx, &event_id).unwrap();
        drop(tx);
        assert_eq!(plan.mode, None, "the store records no request mode");
        plan.mode = mode.map(str::to_string);
        resolve_reprice(&plan, &client(fake))
            .unwrap()
            .measurements
            .into_iter()
            .map(|measurement| measurement.decision)
            .collect()
    }

    fn charge_nanos(decisions: &[ChargeDecision]) -> Vec<Option<i64>> {
        decisions
            .iter()
            .map(|decision| match decision {
                ChargeDecision::Priced { charge_nanos, .. } => Some(*charge_nanos),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn cache_write_ttl_prices_each_measurement_at_its_own_lifetime() {
        let mut conn = conn();
        let measurements = [
            "token",
            "token_cache_5m",
            "token_cache_1h",
            "token_cache_30m",
            "token_cache_12h",
            "token_cache_24h",
        ]
        .map(|unit| MeasurementInput {
            unit: unit.into(),
            ..measurement("cache_write", Some(1_000))
        });
        let event_id = record(
            &mut conn,
            "lifetimes",
            ChargeBasis::MeteredApi,
            Some(700),
            measurements.into(),
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.cache_write".into(), rate(3_000_000_000)),
            ("rate.cache_write.ttl.5m".into(), rate(4_000_000_000)),
            ("rate.cache_write.ttl.1h".into(), rate(6_000_000_000)),
            ("rate.cache_write.ttl.30m".into(), rate(5_000_000_000)),
            ("rate.cache_write.ttl.12h".into(), rate(7_000_000_000)),
            ("rate.cache_write.ttl.24h".into(), rate(8_000_000_000)),
        ]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let rows: Vec<(String, Option<i64>, Option<String>)> = conn.prepare(
            "SELECT unit, charge_nanos, unpriced_reason FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) ORDER BY unit"
        ).unwrap().query_map([&event_id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).unwrap().collect::<rusqlite::Result<_>>().unwrap();
        assert_eq!(
            rows,
            vec![
                ("token".into(), Some(3_000_000), None),
                ("token_cache_12h".into(), Some(7_000_000), None),
                ("token_cache_1h".into(), Some(6_000_000), None),
                ("token_cache_24h".into(), Some(8_000_000), None),
                ("token_cache_30m".into(), Some(5_000_000), None),
                ("token_cache_5m".into(), Some(4_000_000), None),
            ]
        );
    }

    #[test]
    fn cache_write_ttl_missing_lifetime_never_falls_back() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "missing-lifetime",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![MeasurementInput {
                unit: "token_cache_1h".into(),
                ..measurement("cache_write", Some(1_000))
            }],
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.cache_write".into(), rate(3_000_000_000)),
            ("rate.cache_write.ttl.5m".into(), rate(4_000_000_000)),
        ]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let rows = tier_rows(&conn, &event_id);
        assert_eq!(rows[0].0.as_deref(), Some("no_rate"));
        assert_eq!(rows[0].4, None);
        let entry: Value = serde_json::from_str(rows[0].1.as_deref().unwrap()).unwrap();
        assert_eq!(entry["fact_key"], "rate.cache_write.ttl.1h");
        assert_eq!(entry["state"], "absent");
    }

    #[test]
    fn cache_write_ttl_matches_the_complete_mode_condition_set() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "mode-lifetime",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![MeasurementInput {
                unit: "token_cache_1h".into(),
                ..measurement("cache_write", Some(1_000))
            }],
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.cache_write".into(), rate(3_000_000_000)),
            ("rate.cache_write.mode.fast".into(), rate(4_000_000_000)),
            ("rate.cache_write.ttl.1h".into(), rate(5_000_000_000)),
            (
                "rate.cache_write.ttl.1h.mode.fast".into(),
                rate(6_000_000_000),
            ),
            (
                "rate.cache_write.region.eu.ttl.1h".into(),
                rate(9_000_000_000),
            ),
            (
                "rate.cache_write.region.eu.above_context.100.ttl.1h".into(),
                rate(9_000_000_000),
            ),
        ]));
        let tx = conn.transaction().unwrap();
        let mut plan = read_reprice_in_tx(&tx, &event_id).unwrap();
        drop(tx);
        for (mode, expected) in [
            (None, Some(5_000_000)),
            (Some("fast"), Some(6_000_000)),
            (Some("priority"), None),
        ] {
            plan.mode = mode.map(str::to_owned);
            let resolved = resolve_reprice(&plan, &client(fake.clone())).unwrap();
            let decisions: Vec<_> = resolved
                .measurements
                .into_iter()
                .map(|measurement| measurement.decision)
                .collect();
            assert_eq!(charge_nanos(&decisions), vec![expected]);
            if expected.is_none() {
                assert!(matches!(
                    decisions[0],
                    ChargeDecision::Unpriced {
                        reason: UnpricedReason::NoRate,
                        ..
                    }
                ));
            }
        }
    }

    /// The producer here can sum up several requests in one event, so nothing
    /// says whether one of them was above the threshold.
    #[test]
    fn cache_write_ttl_tiered_snapshot_still_refuses_the_whole_event() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "tiered-lifetime",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                measurement("input", Some(300_000)),
                MeasurementInput {
                    unit: "token_cache_12h".into(),
                    ..measurement("cache_write", Some(1_000))
                },
            ],
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.input".into(), rate(3_000_000_000)),
            (
                "rate.cache_write.above_context.272000.ttl.12h".into(),
                rate(6_000_000_000),
            ),
        ]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let rows = tier_rows(&conn, &event_id);
        assert_eq!(rows.len(), 2);
        for row in rows {
            assert_eq!(row.0.as_deref(), Some("rate_tiered"));
            assert_eq!(row.4, None);
        }
    }

    /// A request recorded fast prices at `rate.input.mode.fast`; one recorded
    /// standard, and one with no recorded mode, price at `rate.input`. The
    /// unknown-selector sibling never applies.
    #[test]
    fn recorded_mode_selects_the_mode_rate_and_otherwise_the_base_prices() {
        assert_eq!(
            charge_nanos(&conditional_rate_charges(None)),
            vec![Some(3_000_000)]
        );
        assert_eq!(
            charge_nanos(&conditional_rate_charges(Some("standard"))),
            vec![Some(3_000_000)]
        );
        assert_eq!(
            charge_nanos(&conditional_rate_charges(Some("fast"))),
            vec![Some(6_000_000)]
        );
        let ChargeDecision::Priced { catalog_entry, .. } =
            &conditional_rate_charges(Some("fast"))[0]
        else {
            panic!("fast request unpriced");
        };
        assert_eq!(catalog_entry["fact_key"], "rate.input.mode.fast");
    }

    /// A request recorded in a mode the model has no rate for is unpriced,
    /// never priced at the standard rate.
    #[test]
    fn recorded_mode_without_its_rate_is_unpriced_not_priced_at_base() {
        let decisions = conditional_rate_charges(Some("priority"));
        assert!(matches!(
            &decisions[..],
            [ChargeDecision::Unpriced {
                reason: UnpricedReason::NoRate,
                ..
            }]
        ));
    }

    /// A stored event on a model serving base, mode and unknown-selector
    /// rates is priced end to end at the base rate.
    #[test]
    fn stored_event_beside_conditional_rates_prices_at_base() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "beside-conditional",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.input".into(), rate(3_000_000_000)),
            ("rate.cache_read.mode.fast".into(), rate(6_000_000_000)),
            ("rate.input.region.eu".into(), rate(9_000_000_000)),
        ]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let charged: Option<i64> = conn
            .query_row(
                "SELECT charge_nanos FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(charged, Some(3_000_000));
    }

    /// The producer here can sum up several requests in one event.
    #[test]
    fn threshold_crossing_sum_of_requests_is_unpriced_instead_of_guessing_their_sizes() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "tiered",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                measurement("input", Some(250_000)),
                measurement("output", Some(10_000)),
            ],
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.input".into(), rate(3_000_000_000)),
            (
                "rate.input.above_context.200000".into(),
                rate(6_000_000_000),
            ),
            ("rate.output".into(), rate(15_000_000_000)),
            (
                "rate.output.above_context.200000".into(),
                rate(30_000_000_000),
            ),
        ]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let reasons = conn
            .prepare("SELECT unpriced_reason FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) ORDER BY role")
            .unwrap()
            .query_map([&event_id], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<String>>>()
            .unwrap();
        assert_eq!(reasons, vec!["rate_tiered", "rate_tiered"]);
    }

    /// `(unpriced_reason, catalog_entry, catalog_source, resolved_at_ms,
    /// charge_nanos)` of every charge row of an event, by role.
    type TierRow = (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<i64>,
    );

    fn tier_rows(conn: &Connection, event_id: &str) -> Vec<TierRow> {
        conn.prepare(
            "SELECT unpriced_reason, catalog_entry, catalog_source, resolved_at_ms, charge_nanos
             FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) ORDER BY role",
        )
        .unwrap()
        .query_map([event_id], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
    }

    /// Records a metered event of a producer that can sum up several requests in
    /// one event and prices it against a catalog serving
    /// `rate.input` and `rate.cache_read` with a tier above 272,000 tokens.
    fn price_against_272k_tier(
        conn: &mut Connection,
        name: &str,
        measurements: Vec<MeasurementInput>,
    ) -> String {
        let event_id = record(conn, name, ChargeBasis::MeteredApi, Some(700), measurements);
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.input".into(), rate(1_000_000_000)),
            (
                "rate.input.above_context.272000".into(),
                rate(2_000_000_000),
            ),
            ("rate.cache_read".into(), rate(100_000_000)),
            (
                "rate.cache_read.above_context.272000".into(),
                rate(200_000_000),
            ),
        ]));
        reprice_event(
            conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        event_id
    }

    /// A tier refusal leaves `catalog_entry` NULL: the column holds what the
    /// catalog sent, and the source and instant it was asked at are what let
    /// a reader ask it again.
    #[test]
    fn crossing_tier_refusal_stores_no_catalog_entry_and_keeps_source_and_instant() {
        let mut conn = conn();
        let event_id = price_against_272k_tier(
            &mut conn,
            "tier-entry",
            vec![measurement("input", Some(300_000))],
        );
        assert_eq!(
            tier_rows(&conn, &event_id),
            vec![(
                Some("rate_tiered".to_string()),
                None,
                Some("models.dev".to_string()),
                Some(700),
                None,
            )]
        );
    }

    /// The threshold applies to the whole prompt: a cache read large enough
    /// to carry the summed prompt past it refuses the event even though its
    /// uncached input alone is far below.
    #[test]
    fn cached_prompt_over_the_threshold_is_refused_though_input_alone_is_under() {
        let mut conn = conn();
        let event_id = price_against_272k_tier(
            &mut conn,
            "tier-cached-over",
            vec![
                measurement("input", Some(10_000)),
                measurement("cache_read", Some(300_000)),
            ],
        );
        let reasons: Vec<_> = tier_rows(&conn, &event_id)
            .into_iter()
            .map(|(reason, ..)| reason)
            .collect();
        assert_eq!(
            reasons,
            vec![Some("rate_tiered".into()), Some("rate_tiered".into())]
        );
    }

    /// A prompt below the threshold, cache read included, prices every role
    /// at its base rate.
    #[test]
    fn cached_prompt_under_the_threshold_prices_at_base() {
        let mut conn = conn();
        let event_id = price_against_272k_tier(
            &mut conn,
            "tier-cached-under",
            vec![
                measurement("input", Some(10_000)),
                measurement("cache_read", Some(100_000)),
            ],
        );
        let charges: Vec<_> = tier_rows(&conn, &event_id)
            .into_iter()
            .map(|(reason, _, _, _, charge)| (reason, charge))
            .collect();
        // cache_read: 100,000 x $0.10/M; input: 10,000 x $1/M.
        assert_eq!(
            charges,
            vec![(None, Some(10_000_000)), (None, Some(10_000_000))]
        );
    }

    fn price_against_tier_without_same_role_base(
        conn: &mut Connection,
        cache_write_tokens: i64,
    ) -> String {
        let event_id = record(
            conn,
            "tier-without-same-role-base",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                measurement("input", Some(10_000)),
                measurement("output", Some(2_000)),
                measurement("cache_write", Some(cache_write_tokens)),
            ],
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.input".into(), rate(1_000_000_000)),
            ("rate.output".into(), rate(4_000_000_000)),
            (
                "rate.cache_write.above_context.256000".into(),
                rate(9_000_000_000),
            ),
        ]));
        reprice_event(
            conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        event_id
    }

    #[test]
    fn tier_rate_without_same_role_base_below_threshold_leaves_that_role_unpriced() {
        let mut conn = conn();
        let event_id = price_against_tier_without_same_role_base(&mut conn, 10_000);
        let charges: Vec<_> = tier_rows(&conn, &event_id)
            .into_iter()
            .map(|(reason, _, _, _, charge)| (reason, charge))
            .collect();
        // The 20,000-token prompt is below the tier. Only the unconditional
        // input ($1/M) and output ($4/M) rates can produce money.
        assert_eq!(
            charges,
            vec![
                (Some("no_rate".into()), None),
                (None, Some(10_000_000)),
                (None, Some(8_000_000)),
            ],
            "a tier rate without a base rate of the same role must not supply money below its threshold (rows: cache_write, input, output)"
        );
    }

    #[test]
    fn tier_rate_without_same_role_base_above_threshold_refuses_every_measurement() {
        let mut conn = conn();
        let event_id = price_against_tier_without_same_role_base(&mut conn, 250_000);
        let charges: Vec<_> = tier_rows(&conn, &event_id)
            .into_iter()
            .map(|(reason, _, _, _, charge)| (reason, charge))
            .collect();
        // Cache writes bring the whole prompt to 260,000 tokens. The event can
        // sum up several requests, so the tier refuses even the roles that
        // have unconditional rates.
        assert_eq!(
            charges,
            vec![(Some("rate_tiered".into()), None); 3],
            "a tier rate without a base rate of the same role must refuse every measurement above its threshold (rows: cache_write, input, output)"
        );
    }

    /// A cache read stored without a quantity makes the prompt's size
    /// unknown, so the request cannot be placed below the threshold.
    #[test]
    fn unknown_cache_read_quantity_makes_the_prompt_unknown_and_refuses() {
        let mut conn = conn();
        let event_id = price_against_272k_tier(
            &mut conn,
            "tier-cached-unknown",
            vec![
                measurement("input", Some(10_000)),
                measurement("cache_read", None),
            ],
        );
        let reasons: Vec<_> = tier_rows(&conn, &event_id)
            .into_iter()
            .map(|(reason, ..)| reason)
            .collect();
        assert_eq!(
            reasons,
            vec![Some("rate_tiered".into()), Some("rate_tiered".into())]
        );
    }

    #[test]
    fn prompt_size_sums_prompt_roles_in_every_prompt_unit() {
        let prompt = prompt_size([
            ("input", "token", Some(100), Some(0)),
            ("cache_read", "token", Some(200), Some(0)),
            ("cache_write", "token_cache_5m", Some(300), Some(0)),
            ("cache_write", "token_cache_1h", Some(400), Some(0)),
            // Not prompt: never counted, even without a quantity.
            ("output", "token", Some(1_000_000), Some(0)),
            ("reasoning", "token", None, None),
        ])
        .unwrap();
        assert!(prompt.exceeds(999));
        assert!(!prompt.exceeds(1_000));
        let fractional = prompt_size([("input", "token", Some(10_005), Some(-1))]).unwrap();
        assert!(fractional.exceeds(1_000));
        assert!(!fractional.exceeds(1_001));
        assert_eq!(
            prompt_size([("cache_write", "token_cache_1h", None, None)]),
            None
        );
        assert_eq!(prompt_size([("input", "token", Some(-1), Some(0))]), None);
        assert_eq!(prompt_size([("input", "token", Some(1), Some(1))]), None);
        assert_eq!(prompt_size([("input", "token", Some(1), Some(-10))]), None);
    }

    /// A tier key whose threshold cannot be parsed is refused at DECODE, as an
    /// unrecognised rate fact, before tier_thresholds ever runs -- so the
    /// pricing path never sees a partial threshold set. tier_thresholds now
    /// errors on the same input as a second layer; this test pins the first,
    /// because a refactor that decoded such keys leniently would otherwise
    /// reach a function that used to drop them silently.
    #[test]
    fn unreadable_tier_threshold_is_refused_at_decode_not_priced_at_base_rate() {
        assert_catalog_refusal_without_rows(
            "tiered-unreadable",
            "rate.input.above_context.200k",
            rate(6_000_000_000),
        );
        let facts = BTreeMap::from([(
            "rate.input.above_context.200k".to_string(),
            serde_json::json!({}),
        )]);
        let error = astrocyte_core_tier_thresholds(&facts).unwrap_err();
        assert!(error.contains("200k"), "{error}");
    }

    fn astrocyte_core_tier_thresholds(
        facts: &BTreeMap<String, serde_json::Value>,
    ) -> Result<std::collections::BTreeSet<u64>, String> {
        crate::catalog_client::tier_thresholds(facts.keys())
    }

    #[test]
    fn priced_charge_records_non_default_catalog_source() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "catalog-source",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(3_000_000_000))]));
        fake.set_source("private.catalog");
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();

        let source: String = conn
            .query_row(
                "SELECT catalog_source FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(source, "private.catalog");
    }

    fn queued(conn: &Connection) -> Vec<String> {
        conn.prepare("SELECT event_id FROM pricing_pending JOIN usage_event USING(event_key) ORDER BY event_id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<String>>>()
            .unwrap()
    }

    /// An event leaves the pricing queue when its LAST headless measurement
    /// gets a head, in that commit, and not before.
    ///
    /// Recording writes every measurement of an event at once, so a commit
    /// that heads some measurements and leaves others headless needs a
    /// measurement to appear between reading the plan and committing it; the
    /// test inserts one there directly. That commit must leave the event
    /// queued, since one of its measurements still needs pricing. The next
    /// commit heads that one and takes the event out. A stored unpriced head
    /// also takes a known-basis event out of the queue.
    #[test]
    fn pricing_the_last_headless_measurement_dequeues_and_a_partially_headed_event_stays() {
        let mut conn = conn();
        let partial = record(
            &mut conn,
            "partial",
            ChargeBasis::MeteredApi,
            Some(777),
            vec![measurement("input", Some(1_000_000))],
        );
        let declined = record(
            &mut conn,
            "catalog-unconfigured",
            ChargeBasis::MeteredApi,
            Some(777),
            vec![measurement("input", Some(1_000_000))],
        );
        let mut expected = vec![partial.clone(), declined.clone()];
        expected.sort();
        assert_eq!(queued(&conn), expected);

        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.input".into(), rate(3_000_000_000)),
            ("rate.output".into(), rate(3_000_000_000)),
        ]));
        let catalog = client(fake);
        let plan = read_reprice(&conn, &partial).unwrap();
        let resolved = resolve_reprice(&plan, &catalog).unwrap();
        conn.execute(
            "INSERT INTO measurement (event_key,role,unit,kind,source,quantity_units,quantity_exponent)
             VALUES ((SELECT event_key FROM usage_event WHERE event_id=?1),'output','token','billed','usage.output',1000000,0)",
            [&partial],
        )
        .unwrap();
        let tx = conn.transaction().unwrap();
        commit_reprice_in_tx(&tx, &plan, &resolved, 1_000, PricingOrigin::PricingPass).unwrap();
        tx.commit().unwrap();
        assert!(
            queued(&conn).contains(&partial),
            "an event with a measurement still headless must stay queued"
        );

        reprice_event(
            &mut conn,
            &partial,
            &catalog,
            1_001,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert!(
            !queued(&conn).contains(&partial),
            "heading the last headless measurement dequeues the event"
        );

        let plan = read_reprice(&conn, &declined).unwrap();
        let resolved = resolve_reprice_without_catalog(&plan).unwrap();
        let tx = conn.transaction().unwrap();
        commit_reprice_in_tx(&tx, &plan, &resolved, 1_000, PricingOrigin::PricingPass).unwrap();
        tx.commit().unwrap();
        assert!(queued(&conn).is_empty(), "an unpriced head is a head");
    }

    #[test]
    fn first_priced_head_sets_currency_and_terminal_status_never_filters_usage() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "priced-failed",
            ChargeBasis::MeteredApi,
            Some(777),
            vec![measurement("input", Some(1_000_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(3_000_000_000))]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake.clone()),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let stored: (String, i64, i64, i64) = conn
            .query_row(
                "SELECT e.currency,e.pricing_generation,p.charge_nanos,p.resolved_at_ms
                 FROM usage_event e JOIN priced_charge p ON p.event_key=e.event_key
                 WHERE e.event_id=?1",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(stored, ("USD".into(), 1, 3_000_000_000, 777));
        assert_eq!(fake.requests.lock().unwrap()[0].at_ms, Some(777));
    }

    #[test]
    fn mixed_currency_catalog_refuses_without_any_stored_state() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "mixed-currency",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                measurement("input", Some(1)),
                measurement("output", Some(1)),
            ],
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.input".into(), rate(3_000)),
            (
                "rate.output".into(),
                json!({"state":"priced","units":15_000,"exponent":9,"currency":"EUR","unit_provenance":{"kind":"stated"}}),
            ),
        ]));
        assert!(matches!(
            reprice_event(
                &mut conn,
                &event_id,
                &client(fake),
                1_000,
                PricingOrigin::PricingPass
            ),
            Err(PricingError::Refused(
                PricingRefusal::CatalogCurrencyMismatch
            ))
        ));
        assert_eq!(count(&conn, &event_id), 0);
        let event: (Option<String>, i64) = conn
            .query_row(
                "SELECT currency,pricing_generation FROM usage_event WHERE event_id=?1",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(event, (None, 0));
    }

    #[test]
    fn mixed_reprice_preserves_priced_head_and_supersedes_only_unpriced_head() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "mixed",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                measurement("input", Some(1_000_000)),
                measurement("output", Some(1_000_000)),
            ],
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.input".into(), rate(3_000_000_000)),
            (
                "rate.output".into(),
                json!({"state":"unpriced","reason":"missing_rate"}),
            ),
        ]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake.clone()),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        fake.set_facts(BTreeMap::from([
            ("rate.input".into(), rate(9_000_000_000)),
            ("rate.output".into(), rate(15_000_000_000)),
        ]));
        let outcome = reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            2_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(outcome.measurements_repriced, 1);
        assert_eq!(outcome.measurements_preserved, 1);
        let rows = conn
            .prepare(
                "SELECT role,COUNT(*),MIN(charge_nanos),MAX(charge_nanos)
                 FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) GROUP BY role ORDER BY role",
            )
            .unwrap()
            .query_map([&event_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, Option<i64>>(3)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            rows[0],
            ("input".into(), 1, Some(3_000_000_000), Some(3_000_000_000))
        );
        assert_eq!(rows[1].0, "output");
        assert_eq!(rows[1].1, 2);
        assert!(matches!(
            read_reprice(&conn, &event_id),
            Err(PricingError::Refused(PricingRefusal::AlreadyPriced))
        ));
    }

    #[test]
    fn contention_between_resolve_and_commit_aborts_as_pricing_superseded() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "astrocyte-pricing-contention-{}-{nonce}.sqlite",
            std::process::id()
        ));
        let mut losing_conn = Connection::open(&path).unwrap();
        initialize_connection(&losing_conn).unwrap();
        for migration in MIGRATIONS {
            losing_conn.execute_batch(migration.statements).unwrap();
        }
        let event_id = record(
            &mut losing_conn,
            "contended",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(3_000_000_000))]));
        let losing_catalog = client(fake.clone());
        let losing_plan = read_reprice(&losing_conn, &event_id).unwrap();
        let losing_resolution = resolve_reprice(&losing_plan, &losing_catalog).unwrap();

        let winning_path = path.clone();
        let winning_event_id = event_id.clone();
        // The winning reprice reports back over a channel so the wait for it
        // is bounded: a reprice that blocked (on a lock this test's own
        // connection still held, say) fails here by name instead of hanging
        // the suite. The bound is a hang guard, far above a healthy run.
        let (won, winner_finished) = std::sync::mpsc::channel();
        let winner = std::thread::spawn(move || {
            let mut winning_conn = Connection::open(winning_path).unwrap();
            initialize_connection(&winning_conn).unwrap();
            let winning_catalog = CatalogClient::new(fake, 500);
            let _ = won.send(reprice_event(
                &mut winning_conn,
                &winning_event_id,
                &winning_catalog,
                1_000,
                PricingOrigin::PricingPass,
            ));
        });
        match winner_finished.recv_timeout(std::time::Duration::from_secs(60)) {
            Ok(result) => {
                result.unwrap();
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                panic!("the winning reprice did not finish within 60 s")
            }
            // The sender dropped without sending: the winner panicked, and the
            // join below re-raises its panic with its own message.
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {}
        }
        if let Err(panic) = winner.join() {
            std::panic::resume_unwind(panic);
        }

        let rows_before = count(&losing_conn, &event_id);
        let tx = losing_conn.transaction().unwrap();
        assert!(matches!(
            commit_reprice_in_tx(
                &tx,
                &losing_plan,
                &losing_resolution,
                2_000,
                PricingOrigin::PricingPass
            ),
            Err(PricingError::Refused(PricingRefusal::PricingSuperseded))
        ));
        tx.rollback().unwrap();
        assert_eq!(count(&losing_conn, &event_id), rows_before);
        assert_eq!(rows_before, 1);
        drop(losing_conn);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn pre_history_event_records_catalog_pre_history_without_a_rate_lookup() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "pre-history",
            ChargeBasis::MeteredApi,
            Some(400),
            vec![measurement("input", Some(1))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(3_000))]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake.clone()),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(fake.calls.load(Ordering::SeqCst), 0);
        let stored: (String, Option<String>, Option<i64>) = conn
            .query_row(
                "SELECT unpriced_reason,catalog_source,resolved_at_ms
                 FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(stored, ("catalog_pre_history".into(), None, None));
    }

    /// fusiform 0.19 serves a rate on rows where the serving provider publishes
    /// none, borrowed from the model's originator and marked `inherited_from`.
    /// Its own reading: not this provider's price. Input is the producer's
    /// served fixture bytes for the marked row (fusiform b959a08,
    /// crates/fusiform-module/fixtures/served-payloads.json, "inherited rate"),
    /// so the decode is proved against real bytes rather than a hand-written
    /// shape. Read back from the store: no charge, the reason, and the origin
    /// preserved in the served entry.
    #[test]
    fn inherited_rate_is_unpriced_not_charged() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "inherited",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let served: Value = serde_json::from_str(
            r#"{"currency":"USD","exponent":9,"inherited_from":{"basis":"open_weights","family":"glm","provider_id":"zai"},"state":"priced","unit_provenance":{"kind":"assumed_by_policy","policy":"models-dev-usd-v1"},"units":75000000}"#,
        )
        .unwrap();
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), served)]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let (outcome, reason, charge, entry): (String, Option<String>, Option<i64>, String) = conn
            .query_row(
                "SELECT outcome,unpriced_reason,charge_nanos,catalog_entry
                 FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        assert_eq!(outcome, "unpriced");
        assert_eq!(reason.as_deref(), Some("rate_inherited"));
        assert_eq!(
            charge, None,
            "a borrowed rate must never reach charge_nanos"
        );
        let entry: Value = serde_json::from_str(&entry).unwrap();
        assert_eq!(entry["inherited_from"]["provider_id"], "zai");
        assert_eq!(
            entry["value"]["inherited_from"]["basis"], "open_weights",
            "the served bytes, marker included, survive in catalog_entry"
        );
    }

    /// The control beside the marked row: the same rate without the marker is
    /// the serving provider's own price and prices exactly as before.
    #[test]
    fn published_rate_without_origin_still_prices() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "published",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(75_000_000))]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let (outcome, charge): (String, Option<i64>) = conn
            .query_row(
                "SELECT outcome,charge_nanos FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        // 1,000,000 tokens at 75,000,000 nanos per million = 75,000,000 nanos ($0.075).
        assert_eq!((outcome.as_str(), charge), ("priced", Some(75_000_000)));
    }

    #[test]
    fn stated_zero_remains_distinct_as_policy_unpriced() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "stated-zero",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([(
            "rate.input".into(),
            json!({"state":"stated_zero"}),
        )]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let stored: (String, Option<i64>) = conn
            .query_row(
                "SELECT unpriced_reason,charge_nanos FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored, ("stated_zero_requires_policy".into(), None));
    }

    /// Reads one event's charge row back as (outcome, reason, charge, entry).
    fn stored_charge(
        conn: &Connection,
        event_id: &str,
    ) -> (String, Option<String>, Option<i64>, Value) {
        let (outcome, reason, charge, entry): (String, Option<String>, Option<i64>, String) = conn
            .query_row(
                "SELECT outcome,unpriced_reason,charge_nanos,catalog_entry
                 FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [event_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .unwrap();
        (
            outcome,
            reason,
            charge,
            serde_json::from_str(&entry).unwrap(),
        )
    }

    /// A zero borrowed from the originator's row is that row saying the model
    /// is free, not this provider stating zero. It is refused with the same
    /// reason as a borrowed price, never recorded as this provider's own zero,
    /// and the origin travels in the stored entry.
    #[test]
    fn borrowed_stated_zero_is_unpriced_as_inherited() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "borrowed-zero",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([(
            "rate.input".into(),
            json!({
                "state": "stated_zero",
                "inherited_from": {"basis": "open_weights", "family": "glm", "provider_id": "zai"}
            }),
        )]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let (outcome, reason, charge, entry) = stored_charge(&conn, &event_id);
        assert_eq!(
            (outcome.as_str(), reason.as_deref(), charge),
            ("unpriced", Some("rate_inherited"), None)
        );
        assert_eq!(entry["inherited_from"]["provider_id"], "zai");
        assert_eq!(entry["value"]["inherited_from"]["basis"], "open_weights");
    }

    /// The provider's own stated zero (no `inherited_from`) is unpriced as
    /// `stated_zero_requires_policy` when none of its own token rates is above
    /// zero, and its stored entry carries no origin.
    #[test]
    fn own_stated_zero_still_requires_policy() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "own-zero",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([(
            "rate.input".into(),
            json!({"state": "stated_zero"}),
        )]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let (outcome, reason, charge, entry) = stored_charge(&conn, &event_id);
        assert_eq!(
            (outcome.as_str(), reason.as_deref(), charge),
            ("unpriced", Some("stated_zero_requires_policy"), None)
        );
        assert_eq!(entry.get("inherited_from"), None);
    }

    /// fusiform can serve a model under an alias id (listed in the response's
    /// `aliased`) using the facts of the model the alias points at. Every rate
    /// on such an entry is that other model's list price, marked
    /// `inherited_from` with basis `alias`. That is not the route's cost, so
    /// it is refused as inherited like any borrowed price.
    #[test]
    fn aliased_model_rate_is_unpriced_as_inherited() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "aliased",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let mut served = rate(75_000_000);
        served["inherited_from"] = json!({
            "basis": "alias",
            "family": "gemini",
            "provider_id": "google",
            "model_id": "gemini-3.8-flash"
        });
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), served)]));
        fake.response.lock().unwrap().aliased = vec![fusiform_protocol::AliasedModelWire {
            model: "provider/model".into(),
            target_provider_id: "google".into(),
            target_model_id: "gemini-3.8-flash".into(),
            source_ref: "plugin/models.ts@abc123".into(),
        }];
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let (outcome, reason, charge, entry) = stored_charge(&conn, &event_id);
        assert_eq!(
            (outcome.as_str(), reason.as_deref(), charge),
            ("unpriced", Some("rate_inherited"), None)
        );
        assert_eq!(entry["inherited_from"]["basis"], "alias");
        assert_eq!(entry["inherited_from"]["model_id"], "gemini-3.8-flash");
    }

    #[test]
    fn arithmetic_overflow_records_unpriced_instead_of_wrapping_or_refusing_act() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "overflow",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(i64::MAX))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(i64::MAX))]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let stored: (String, Option<i64>) = conn
            .query_row(
                "SELECT unpriced_reason,charge_nanos FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                [&event_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(stored, ("arithmetic_out_of_range".into(), None));
    }

    #[test]
    fn withheld_context_tier_does_not_price_crossing_input_at_base() {
        let mut conn = conn();
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(1_000_000_000))]));
        fake.response.lock().unwrap().withheld = vec![WithheldFactWire {
            model: "provider/model".into(),
            fact_key: "rate.input.above_context.200000".into(),
            corrections: vec![],
        }];
        let catalog = client(fake);
        for (name, tokens, expected) in [
            (
                "withheld-tier-over",
                250_000,
                (Some("rate_tiered".into()), None),
            ),
            ("withheld-tier-under", 100_000, (None, Some(100_000_000))),
        ] {
            let event_id = record(
                &mut conn,
                name,
                ChargeBasis::MeteredApi,
                Some(700),
                vec![measurement("input", Some(tokens))],
            );
            reprice_event(
                &mut conn,
                &event_id,
                &catalog,
                1_000,
                PricingOrigin::PricingPass,
            )
            .unwrap();
            let charges: Vec<_> = tier_rows(&conn, &event_id)
                .into_iter()
                .map(|(reason, _, _, _, charge)| (reason, charge))
                .collect();
            assert_eq!(charges, vec![expected], "{name}");
        }
    }

    #[test]
    fn withheld_and_uncertain_rates_are_named_unpriced_outcomes() {
        for (name, expected, uncertain) in [
            ("withheld", "rate_withheld", false),
            ("uncertain", "rate_uncertain", true),
        ] {
            let mut conn = conn();
            let event_id = record(
                &mut conn,
                name,
                ChargeBasis::MeteredApi,
                Some(700),
                vec![measurement("input", Some(1))],
            );
            let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(3_000))]));
            if uncertain {
                fake.response.lock().unwrap().uncertain = vec![UncertainFactWire {
                    provider_id: "provider".into(),
                    model_id: "model".into(),
                    fact_key: "rate.input".into(),
                    superseded_after_ms: 600,
                    superseded_by_ms: 800,
                }];
            } else {
                fake.response.lock().unwrap().models = BTreeMap::new();
                fake.response.lock().unwrap().withheld = vec![WithheldFactWire {
                    model: "provider/model".into(),
                    fact_key: "rate.input".into(),
                    corrections: vec![],
                }];
            }
            reprice_event(
                &mut conn,
                &event_id,
                &client(fake),
                1_000,
                PricingOrigin::PricingPass,
            )
            .unwrap();
            let stored: (String, String) = conn
                .query_row(
                    "SELECT unpriced_reason,catalog_entry FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                    [&event_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert_eq!(stored.0, expected);
            assert!(stored
                .1
                .contains(if uncertain { "uncertain" } else { "withheld" }));
        }
    }

    #[test]
    fn already_priced_refuses_without_appending_or_changing_generation() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "already-priced",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let fake = FakeCatalog::new(BTreeMap::from([("rate.input".into(), rate(3_000_000_000))]));
        let catalog = client(fake);
        reprice_event(
            &mut conn,
            &event_id,
            &catalog,
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert!(matches!(
            reprice_event(
                &mut conn,
                &event_id,
                &catalog,
                2_000,
                PricingOrigin::PricingPass
            ),
            Err(PricingError::Refused(PricingRefusal::AlreadyPriced))
        ));
        assert_eq!(count(&conn, &event_id), 1);
        let generation: i64 = conn
            .query_row(
                "SELECT pricing_generation FROM usage_event WHERE event_id=?1",
                [&event_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(generation, 1);
    }

    #[test]
    fn representation_rounding_is_per_row_and_event_sum_is_not_rerounded() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "rounding",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                measurement("input", Some(1)),
                measurement("output", Some(1)),
            ],
        );
        let fake = FakeCatalog::new(BTreeMap::from([
            ("rate.input".into(), rate(500_000)),
            ("rate.output".into(), rate(500_000)),
        ]));
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let charges = conn
            .prepare("SELECT charge_nanos FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) ORDER BY role")
            .unwrap()
            .query_map([&event_id], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<i64>>>()
            .unwrap();
        assert_eq!(charges, vec![0, 0]);
        assert_eq!(
            event_pricing_outcome(&conn, &event_id).unwrap(),
            EventPricingOutcome::Priced {
                measurement_count: 2,
                charge_nanos: 0,
            }
        );
    }

    #[test]
    fn pricing_batch2_mutation_cache_write_seconds_use_unit_rate() {
        let mut conn = conn();
        let event = record(
            &mut conn,
            "cache-write-seconds",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![unit_billing_measurement("cache_write", "second", 90)],
        );
        let catalog = client(FakeCatalog::new(BTreeMap::from([(
            "rate.cache_write.per_second".into(),
            unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"})),
        )])));
        let plan = read_reprice(&conn, &event).unwrap();
        let charge = resolve_reprice(&plan, &catalog).ok().and_then(|resolved| {
            match &resolved.measurements[0].decision {
                ChargeDecision::Priced { charge_nanos, .. } => Some(*charge_nanos),
                _ => None,
            }
        });
        assert_eq!(charge, Some(6_750_000));
    }

    #[test]
    fn pricing_batch2_mutation_zero_minimum_is_invalid() {
        let mut conn = conn();
        let event = record(
            &mut conn,
            "zero-minimum",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let catalog = client(FakeCatalog::new(BTreeMap::from([(
            "rate.input".into(),
            unit_billing_rate(
                None,
                json!({"kind":"none"}),
                json!({"kind":"minimum","quantity":0}),
            ),
        )])));
        let plan = read_reprice(&conn, &event).unwrap();
        let actual = match resolve_reprice(&plan, &catalog) {
            Err(PricingError::Catalog(CatalogClientError::InvalidRate { reason, .. })) => {
                (Some(reason), None)
            }
            Ok(resolved) => match &resolved.measurements[0].decision {
                ChargeDecision::Priced { charge_nanos, .. } => (None, Some(*charge_nanos)),
                _ => (None, None),
            },
            Err(_) => (None, None),
        };
        assert_eq!(
            actual,
            (Some("token rates must omit per; unit rates require a positive per and positive quantity rules".into()), None),
        );
    }

    #[test]
    fn pricing_batch2_mutation_request_unit_requires_request_role() {
        let mut conn = conn();
        let event = record(
            &mut conn,
            "invalid-request-role",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                unit_billing_measurement("output", "request", 2),
                measurement("input", Some(1_000_000)),
            ],
        );
        let catalog = client(FakeCatalog::new(BTreeMap::from([(
            "rate.input".into(),
            rate(3_000_000),
        )])));
        reprice_event(
            &mut conn,
            &event,
            &catalog,
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let actual: (Option<i64>, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT charge_nanos,unpriced_reason,catalog_entry FROM priced_charge WHERE role='output'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(actual, (None, Some("no_rate".into()), None));
    }

    #[test]
    fn pricing_batch2_mutation_prompt_ignores_non_token_input() {
        let mut conn = conn();
        let event = price_against_272k_tier(
            &mut conn,
            "tier-ignores-input-seconds",
            vec![
                measurement("input", Some(10_000)),
                unit_billing_measurement("input", "second", 300_000),
            ],
        );
        let mut charges: Vec<_> = tier_rows(&conn, &event)
            .into_iter()
            .map(|(reason, _, _, _, charge)| (reason, charge))
            .collect();
        charges.sort();
        assert_eq!(
            charges,
            [(None, Some(10_000_000)), (Some("no_rate".into()), None)]
        );
    }

    #[test]
    fn pricing_batch2_mutation_zero_prompt_uses_base_rate() {
        let mut conn = conn();
        let event = price_against_272k_tier(
            &mut conn,
            "tier-known-zero-prompt",
            vec![measurement("input", Some(0))],
        );
        let actual: Vec<_> = tier_rows(&conn, &event)
            .into_iter()
            .map(|(reason, _, _, _, charge)| (reason, charge))
            .collect();
        assert_eq!(actual, [(None, Some(0))]);
    }

    #[test]
    fn pricing_batch2_mutation_token_selector_cannot_claim_cache_lifetime() {
        let mut conn = conn();
        let wire = json!({
            "record_id":"token-with-lifetime-label", "principal":"person-a", "job_id":"job-1",
            "provider":"provider", "model":"model", "charge_basis":"vendor", "auth_method":"api_key",
            "started_at_ms":700, "finished_at_ms":800, "status":"done",
            "selectors":{"ttl":"1h"},
            "measurements":[{"role":"cache_write","unit":"token","quantity":"2",
                "measure":"billed","source":"vendor_reply"}]
        });
        let (request, facts) = crate::media::map_record(&serde_json::from_value(wire).unwrap())
            .unwrap()
            .unwrap();
        let tx = conn.transaction().unwrap();
        let event = crate::ingest::record_media_event_in_tx(&tx, &request, &facts, 900)
            .unwrap()
            .event_id;
        tx.commit().unwrap();
        let catalog = client(FakeCatalog::new(BTreeMap::from([(
            "rate.cache_write.ttl.1h".into(),
            rate(3_000_000),
        )])));
        reprice_event(
            &mut conn,
            &event,
            &catalog,
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let actual: (Option<i64>, Option<String>) = conn
            .query_row(
                "SELECT charge_nanos,unpriced_reason FROM priced_charge",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(actual, (None, Some("no_rate".into())));
    }

    #[test]
    fn pricing_batch2_mutation_unsupported_output_unit_has_no_catalog_entry() {
        let mut conn = conn();
        let event = record(
            &mut conn,
            "unsupported-output-unit",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                unit_billing_measurement("output", "credit", 2),
                measurement("input", Some(1_000_000)),
            ],
        );
        let catalog = client(FakeCatalog::new(BTreeMap::from([(
            "rate.input".into(),
            rate(3_000_000),
        )])));
        reprice_event(
            &mut conn,
            &event,
            &catalog,
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let actual: (Option<i64>, Option<String>, Option<String>) = conn
            .query_row(
                "SELECT charge_nanos,unpriced_reason,catalog_entry FROM priced_charge WHERE role='output' AND unit='credit'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(actual, (None, Some("no_rate".into()), None));
    }

    #[test]
    fn pricing_mutation_fractional_token_uses_quantity_scale() {
        let mut conn = conn();
        let mut input = measurement("input", Some(25));
        input.quantity_exponent = Some(-1);
        let event_id = record(
            &mut conn,
            "fractional-quantity-scale",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![input],
        );
        let catalog = client(FakeCatalog::new(BTreeMap::from([(
            "rate.input".into(),
            rate(1_000_000),
        )])));
        reprice_event(
            &mut conn,
            &event_id,
            &catalog,
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(
            event_pricing_outcome(&conn, &event_id).unwrap(),
            EventPricingOutcome::Priced {
                measurement_count: 1,
                charge_nanos: 2,
            }
        );
    }

    #[test]
    fn pricing_mutation_negative_token_rate_is_unpriced() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "negative-token-rate",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let catalog = client(FakeCatalog::new(BTreeMap::from([(
            "rate.input".into(),
            rate(-1),
        )])));
        let plan = read_reprice(&conn, &event_id).unwrap();
        let resolved = resolve_reprice(&plan, &catalog).unwrap();
        let actual = match &resolved.measurements[0].decision {
            ChargeDecision::Unpriced { reason, .. } => (Some(reason), None),
            ChargeDecision::Priced { charge_nanos, .. } => (None, Some(*charge_nanos)),
            ChargeDecision::Covered { .. } => (None, None),
        };
        assert_eq!(actual, (Some(&UnpricedReason::ArithmeticOutOfRange), None));
    }

    #[test]
    fn pricing_mutation_zero_token_quantity_has_zero_charge() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "zero-token-quantity",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(0))],
        );
        let catalog = client(FakeCatalog::new(BTreeMap::from([(
            "rate.input".into(),
            rate(1_000_000),
        )])));
        reprice_event(
            &mut conn,
            &event_id,
            &catalog,
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(
            event_pricing_outcome(&conn, &event_id).unwrap(),
            EventPricingOutcome::Priced {
                measurement_count: 1,
                charge_nanos: 0,
            }
        );
    }

    #[test]
    fn pricing_mutation_rounds_just_above_half_a_nano_up() {
        let mut conn = conn();
        let mut input = measurement("input", Some(1));
        input.quantity_exponent = Some(-1);
        let event_id = record(
            &mut conn,
            "just-above-half-a-nano",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![input],
        );
        let catalog = client(FakeCatalog::new(BTreeMap::from([(
            "rate.input".into(),
            rate(5_000_002),
        )])));
        reprice_event(
            &mut conn,
            &event_id,
            &catalog,
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert_eq!(
            event_pricing_outcome(&conn, &event_id).unwrap(),
            EventPricingOutcome::Priced {
                measurement_count: 1,
                charge_nanos: 1,
            }
        );
    }

    #[test]
    fn pricing_mutation_fine_rate_and_floor_rescale_exactly() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "fine-rate-and-floor",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000_000))],
        );
        let mut value = rate(500);
        value["exponent"] = json!(11);
        value["floor"] = json!({"kind": "minimum", "units": 700});
        let catalog = client(FakeCatalog::new(BTreeMap::from([(
            "rate.input".into(),
            value,
        )])));
        reprice_event(
            &mut conn,
            &event_id,
            &catalog,
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        let actual: (Option<i64>, Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT charge_nanos,rate_units,floor_units FROM priced_charge",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(actual, (Some(5), Some(5), Some(7)));
    }

    /// $0.28 per million output tokens: 42 tokens cost 11,760 nanos, the
    /// output charge an inclusive 42 would get if its reasoning were not
    /// taken out.
    const OUTPUT_RATE: i64 = 280_000_000;
    /// A different reasoning rate, so a sum that swapped the two roles' token
    /// counts could not match by accident.
    const REASONING_RATE: i64 = 300_000_000;

    /// Records a BROCA event with one output measurement under
    /// `output_source` and one reasoning measurement, priced against a fake
    /// catalog that serves both rates for `provider`.
    fn price_broca_output(
        producer_ref: &str,
        provider: &str,
        output_source: &str,
        output: i64,
        reasoning: i64,
    ) -> (Connection, String) {
        price_broca_measurements(
            producer_ref,
            provider,
            vec![
                MeasurementInput {
                    source: output_source.into(),
                    ..measurement("output", Some(output))
                },
                MeasurementInput {
                    source: "usage.reasoning_tokens".into(),
                    ..measurement("reasoning", Some(reasoning))
                },
            ],
            BTreeMap::from([
                ("rate.output".into(), rate(OUTPUT_RATE)),
                ("rate.reasoning".into(), rate(REASONING_RATE)),
            ]),
        )
    }

    fn price_broca_measurements(
        producer_ref: &str,
        provider: &str,
        measurements: Vec<MeasurementInput>,
        facts: BTreeMap<String, Value>,
    ) -> (Connection, String) {
        price_broca_measurements_at(700, producer_ref, provider, measurements, facts)
    }

    fn price_broca_measurements_at(
        occurred_at_ms: i64,
        producer_ref: &str,
        provider: &str,
        measurements: Vec<MeasurementInput>,
        facts: BTreeMap<String, Value>,
    ) -> (Connection, String) {
        let mut conn = conn();
        let event_id = record_event(
            &mut conn,
            &EventRecordRequest {
                producer: "broca".into(),
                producer_lineage: Some("lineage".into()),
                producer_ref: producer_ref.into(),
                prior_event_ref: None,
                harness: None,
                project_root: None,
                session: None,
                run_ref: None,
                flow_ref: None,
                runner: None,
                work_class: None,
                occurred_at_ms: Some(occurred_at_ms),
                emitted_at_ms: None,
                terminal_status: Some("failed".into()),
                attempt_ordinal: None,
                vendor_request_id: None,
                provider: Some(provider.into()),
                model: Some("model".into()),
                account_ref: Some("account".into()),
                auth_selection: None,
                resolved_credential: None,
                budget_request_id: None,
                owner: None,
                charge_basis_mapping_version: None,
                charge_basis_overrides: None,
                charge_basis: ChargeBasis::MeteredApi,
                plan_credit: None,
                raw_plan_credit: None,
                measurements,
                step_detail: Default::default(),
            },
            900,
        )
        .unwrap()
        .event_id;
        let fake = FakeCatalog::new(BTreeMap::new());
        fake.response.lock().unwrap().models =
            BTreeMap::from([(format!("{provider}/model"), facts)]);
        reprice_event(
            &mut conn,
            &event_id,
            &client(fake),
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        (conn, event_id)
    }

    /// `(role, outcome, charge_nanos, unpriced_reason, catalog_entry)` for
    /// each current charge row of the event, by role.
    #[allow(clippy::type_complexity)]
    fn charge_heads(
        conn: &Connection,
        event_id: &str,
    ) -> Vec<(String, String, Option<i64>, Option<String>, Option<String>)> {
        conn.prepare(
            "SELECT role,outcome,charge_nanos,unpriced_reason,catalog_entry
             FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) ORDER BY role",
        )
        .unwrap()
        .query_map([event_id], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
    }

    fn stored_output(conn: &Connection, event_id: &str) -> (String, i64) {
        conn.query_row(
            "SELECT source,quantity_units FROM measurement WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) AND role='output'",
            [event_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
    }

    #[test]
    fn pricing_mutation_broca_fractional_output_keeps_its_quantity() {
        let (conn, event_id) = price_broca_measurements(
            "inclusive-fractional-output",
            "deepseek",
            vec![
                MeasurementInput {
                    source: INCLUSIVE_OUTPUT_SOURCE.into(),
                    quantity_exponent: Some(-1),
                    ..measurement("output", Some(42))
                },
                measurement("reasoning", Some(2)),
            ],
            BTreeMap::from([
                ("rate.output".into(), rate(OUTPUT_RATE)),
                ("rate.reasoning".into(), rate(REASONING_RATE)),
            ]),
        );
        let heads = charge_heads(&conn, &event_id);
        assert_eq!((heads[0].0.as_str(), heads[0].2), ("output", Some(1_176)));
    }

    #[test]
    fn pricing_mutation_broca_unit_output_keeps_its_quantity() {
        let (conn, event_id) = price_broca_measurements(
            "inclusive-unit-output",
            "deepseek",
            vec![
                MeasurementInput {
                    source: INCLUSIVE_OUTPUT_SOURCE.into(),
                    ..unit_billing_measurement("output", "second", 42)
                },
                measurement("reasoning", Some(2)),
            ],
            BTreeMap::from([
                (
                    "rate.output.per_second".into(),
                    unit_billing_rate(Some(60), json!({"kind":"none"}), json!({"kind":"none"})),
                ),
                ("rate.reasoning".into(), rate(REASONING_RATE)),
            ]),
        );
        let heads = charge_heads(&conn, &event_id);
        assert_eq!(
            (heads[0].0.as_str(), heads[0].2),
            ("output", Some(3_150_000))
        );
    }

    /// An old BROCA fact stores output with reasoning inside it. Pricing it as
    /// stored charged the 40 reasoning tokens twice; the output row must
    /// charge only the 2 tokens that are output proper, while the stored
    /// measurement keeps its inclusive 42.
    #[test]
    fn inclusive_broca_output_is_priced_without_its_reasoning() {
        let (conn, event_id) =
            price_broca_output("inclusive", "deepseek", "usage.output_tokens", 42, 40);
        let heads = charge_heads(&conn, &event_id);
        assert_eq!(
            heads
                .iter()
                .map(|(role, outcome, nanos, _, _)| (role.as_str(), outcome.as_str(), *nanos))
                .collect::<Vec<_>>(),
            [
                ("output", "priced", Some(2 * OUTPUT_RATE / 1_000_000)),
                ("reasoning", "priced", Some(40 * REASONING_RATE / 1_000_000)),
            ]
        );
        assert_eq!(
            event_pricing_outcome(&conn, &event_id).unwrap(),
            EventPricingOutcome::Priced {
                measurement_count: 2,
                charge_nanos: (2 * OUTPUT_RATE + 40 * REASONING_RATE) / 1_000_000,
            }
        );
        assert_eq!(
            stored_output(&conn, &event_id),
            ("usage.output_tokens".to_string(), 42),
            "the stored measurement is not rewritten"
        );
    }

    /// A fact stored after the wire mapping was fixed already holds output
    /// without reasoning, and is priced exactly as stored.
    #[test]
    fn disjoint_broca_output_is_priced_as_stored() {
        let (conn, event_id) = price_broca_output(
            "disjoint",
            "deepseek",
            "usage.output_tokens-reasoning_tokens",
            2,
            40,
        );
        assert_eq!(
            event_pricing_outcome(&conn, &event_id).unwrap(),
            EventPricingOutcome::Priced {
                measurement_count: 2,
                charge_nanos: (2 * OUTPUT_RATE + 40 * REASONING_RATE) / 1_000_000,
            }
        );
    }

    /// Inclusive output smaller than its own reasoning contradicts BROCA's
    /// subset rule. The output is refused with `missing_quantity`, as a fact
    /// mapped today with the same contradiction is, and no synthesised detail
    /// goes into `catalog_entry`; reasoning is still charged.
    #[test]
    fn inclusive_broca_output_below_its_reasoning_is_unpriced() {
        let (conn, event_id) =
            price_broca_output("contradicted", "deepseek", "usage.output_tokens", 30, 40);
        assert_eq!(
            charge_heads(&conn, &event_id),
            [
                (
                    "output".to_string(),
                    "unpriced".to_string(),
                    None,
                    Some("missing_quantity".to_string()),
                    None,
                ),
                (
                    "reasoning".to_string(),
                    "priced".to_string(),
                    Some(40 * REASONING_RATE / 1_000_000),
                    None,
                    heads_entry(&conn, &event_id, "reasoning"),
                ),
            ]
        );
    }

    fn heads_entry(conn: &Connection, event_id: &str, role: &str) -> Option<String> {
        conn.query_row(
            "SELECT catalog_entry FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) AND role=?2",
            [event_id, role],
            |row| row.get(0),
        )
        .unwrap()
    }

    /// The output of an early xAI call already excludes reasoning, and that of a
    /// later one includes it under the same source. The charge and the SQL
    /// that reports read agree on which is which.
    #[test]
    fn an_xai_output_loses_its_reasoning_only_after_broca_changed_its_count() {
        for (occurred_at_ms, output) in [
            (XAI_OUTPUT_INCLUDES_REASONING_FROM_MS - 1, 42),
            (XAI_OUTPUT_INCLUDES_REASONING_FROM_MS, 2),
        ] {
            let (conn, event_id) = price_broca_measurements_at(
                occurred_at_ms,
                "xai",
                "xai",
                vec![
                    MeasurementInput {
                        source: INCLUSIVE_OUTPUT_SOURCE.into(),
                        ..measurement("output", Some(42))
                    },
                    measurement("reasoning", Some(40)),
                ],
                BTreeMap::from([
                    ("rate.output".into(), rate(OUTPUT_RATE)),
                    ("rate.reasoning".into(), rate(REASONING_RATE)),
                ]),
            );
            assert_eq!(
                event_pricing_outcome(&conn, &event_id).unwrap(),
                EventPricingOutcome::Priced {
                    measurement_count: 2,
                    charge_nanos: (output * OUTPUT_RATE + 40 * REASONING_RATE) / 1_000_000,
                },
                "{occurred_at_ms}"
            );
            let reported: i64 = conn
                .query_row(
                    &format!(
                        "SELECT {} FROM measurement m WHERE m.role='output'",
                        crate::report::reported_quantity_sql()
                    ),
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(reported, output, "{occurred_at_ms}");
        }
    }

    /// A historical read the catalog refuses as outside its coverage is an
    /// answer, not a failure: the event's measurements are recorded unpriced
    /// with `no_catalog_coverage`, each gets a head, and the event leaves the
    /// queue so a later reprice can price it once the catalog covers it.
    struct RefusingCatalog {
        code: String,
        calls: AtomicUsize,
    }

    impl RefusingCatalog {
        fn refusing(code: &str) -> Arc<Self> {
            Arc::new(Self {
                code: code.into(),
                calls: AtomicUsize::new(0),
            })
        }
    }

    impl CatalogConnection for RefusingCatalog {
        fn catalog_status(
            &self,
            _: fusiform_protocol::StatusRequest,
        ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
            Ok(
                serde_json::from_value(json!({"source": "fake", "catalog_version": 0,
                "model_count": 0, "era_count": 0, "recent_polls": []}))
                .unwrap(),
            )
        }

        fn catalog_get(
            &self,
            _: CatalogGetRequest,
        ) -> Result<CatalogGetResponse, CatalogCallError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(CatalogCallError {
                code: self.code.clone(),
                message: "refused for the test".into(),
            })
        }
    }

    #[test]
    #[allow(clippy::type_complexity)]
    fn historical_outside_coverage_records_unpriced_and_dequeues() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "uncovered",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![
                measurement("input", Some(1_000)),
                measurement("output", Some(2_000)),
            ],
        );
        assert_eq!(queued(&conn), vec![event_id.clone()]);
        let fake = RefusingCatalog::refusing("no_coverage");
        let catalog = CatalogClient::new(fake.clone(), 500);
        reprice_event(
            &mut conn,
            &event_id,
            &catalog,
            1_000,
            PricingOrigin::PricingPass,
        )
        .unwrap();
        assert!(
            fake.calls.load(Ordering::SeqCst) > 0,
            "the catalog was consulted"
        );
        let rows: Vec<(String, String, Option<String>, Option<i64>, Option<String>, Option<i64>, Option<String>)> = conn
            .prepare(
                "SELECT role,outcome,unpriced_reason,charge_nanos,catalog_source,resolved_at_ms,catalog_entry
                 FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1) ORDER BY role",
            )
            .unwrap()
            .query_map([&event_id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            rows,
            vec![
                (
                    "input".into(),
                    "unpriced".into(),
                    Some("no_catalog_coverage".into()),
                    None,
                    None,
                    None,
                    None
                ),
                (
                    "output".into(),
                    "unpriced".into(),
                    Some("no_catalog_coverage".into()),
                    None,
                    None,
                    None,
                    None
                ),
            ]
        );
        assert!(queued(&conn).is_empty(), "an unpriced head is a head");
        let generation: i64 = conn
            .query_row(
                "SELECT pricing_generation FROM usage_event WHERE event_id=?1",
                [&event_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(generation, 1);
    }

    /// Any other refusal kind stays an error and leaves the event queued, so
    /// a transient catalog outage is retried instead of recorded as uncovered.
    #[test]
    fn retryable_refusal_leaves_event_queued() {
        let mut conn = conn();
        let event_id = record(
            &mut conn,
            "retryable",
            ChargeBasis::MeteredApi,
            Some(700),
            vec![measurement("input", Some(1_000))],
        );
        let fake = RefusingCatalog::refusing("unavailable");
        let catalog = CatalogClient::new(fake.clone(), 500);
        assert!(matches!(
            reprice_event(
                &mut conn,
                &event_id,
                &catalog,
                1_000,
                PricingOrigin::PricingPass
            ),
            Err(PricingError::Catalog(_))
        ));
        assert!(
            fake.calls.load(Ordering::SeqCst) > 0,
            "the catalog was consulted"
        );
        assert_eq!(count(&conn, &event_id), 0);
        assert_eq!(queued(&conn), vec![event_id.clone()]);
        let generation: i64 = conn
            .query_row(
                "SELECT pricing_generation FROM usage_event WHERE event_id=?1",
                [&event_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(generation, 0);
    }
}
