//! Dated charge-basis facts for intake and the cached credit billing timeline.

use std::collections::BTreeMap;
use std::convert::Infallible;

use fusiform_protocol::{ChargeAuthMethod, CreditBillingWire, PlanPricesResponse};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};

use crate::fact::ChargeBasis;
use crate::ingest::EventRecordRequest;
use crate::plan_credit::PlanCredit;

mod cache;
mod deferred;
mod unknown_keys;
pub(crate) use cache::retire_vault_answers_in_tx;
pub use cache::{load_vault_answers, replace_vault_answers};
pub use deferred::{deferred_calls, deferred_count, resolve_deferred_in_tx, DeferredCall};
pub use unknown_keys::{count_unknown_calls, unknown_key_uses, KeyUse};

#[cfg(test)]
mod tests;

const MAX_CATALOG_FACTS: usize = 8_192;

#[derive(Clone, Copy, Deserialize, Serialize)]
struct Entry {
    from_ms: i64,
    until_ms: Option<i64>,
    basis: ChargeBasis,
}

type Timelines = BTreeMap<String, BTreeMap<String, Vec<Entry>>>;

#[derive(Default, Deserialize, Serialize)]
pub struct ChargeBasisFacts {
    pairs: Timelines,
    plans: Timelines,
    // Older caches have no timeline. An empty list is a completed catalog read.
    #[serde(default)]
    credit_billing: Option<Vec<CreditBillingWire>>,
}

impl ChargeBasisFacts {
    /// Decode one complete current answer. Refuse an invalid or oversized
    /// snapshot rather than publishing a partial set of facts.
    pub fn from_catalog(response: PlanPricesResponse) -> Result<Self, &'static str> {
        if response
            .charge_basis
            .len()
            .saturating_add(response.plan_charge_basis.len())
            .saturating_add(response.credit_billing.len())
            > MAX_CATALOG_FACTS
        {
            return Err("too many charge-basis facts");
        }
        let mut pairs = Timelines::new();
        for row in response.charge_basis {
            if !VAULT_SIGN_IN_METHODS.contains(&row.auth_method.0.as_str()) {
                continue;
            }
            pairs
                .entry(row.provider_id)
                .or_default()
                .entry(row.auth_method.0)
                .or_default()
                .push(Entry {
                    from_ms: row.established_at_ms,
                    until_ms: row.until_ms,
                    basis: ChargeBasis::parse(&row.basis.0).unwrap_or(ChargeBasis::Unknown),
                });
        }
        sort_and_validate(&mut pairs).map_err(|()| "invalid charge-basis pair timeline")?;
        let mut plans = Timelines::new();
        for row in response.plan_charge_basis {
            plans
                .entry(row.provider_id)
                .or_default()
                .entry(row.tier)
                .or_default()
                .push(Entry {
                    from_ms: row.established_at_ms,
                    until_ms: row.until_ms,
                    basis: ChargeBasis::parse(&row.basis.0).unwrap_or(ChargeBasis::Unknown),
                });
        }
        sort_and_validate(&mut plans).map_err(|()| "invalid charge-basis plan timeline")?;
        let mut credit_billing = response.credit_billing;
        sort_and_validate_credit_billing(&mut credit_billing)
            .map_err(|()| "invalid credit billing timeline")?;
        Ok(Self {
            pairs,
            plans,
            credit_billing: Some(credit_billing),
        })
    }

    pub fn pair_at(&self, provider: &str, method: &str, at_ms: i64) -> Option<ChargeBasis> {
        at(&self.pairs, provider, method, at_ms)
    }

    pub fn plan_at(&self, provider: &str, tier: &str, at_ms: i64) -> Option<ChargeBasis> {
        at(&self.plans, provider, tier, at_ms)
    }

    /// Whether this snapshot includes a catalog read of the credit timeline, even if empty.
    pub fn has_credit_billing_timeline(&self) -> bool {
        self.credit_billing.is_some()
    }

    /// The understood credit billing rule for the exact provider and sign-in at the call time.
    pub fn credit_at(
        &self,
        provider: &str,
        method: &str,
        at_ms: i64,
    ) -> Option<&CreditBillingWire> {
        CreditBillingWire::in_force(self.credit_billing.as_deref()?, provider, method, at_ms)
    }
}

fn sort_and_validate_credit_billing(entries: &mut [CreditBillingWire]) -> Result<(), ()> {
    entries.sort_unstable_by(|a, b| {
        (&a.provider_id, &a.auth_method.0, a.established_at_ms).cmp(&(
            &b.provider_id,
            &b.auth_method.0,
            b.established_at_ms,
        ))
    });
    if entries.iter().any(|entry| {
        entry
            .until_ms
            .is_some_and(|until| until <= entry.established_at_ms)
    }) || entries.windows(2).any(|window| {
        let previous = &window[0];
        let next = &window[1];
        previous.provider_id == next.provider_id
            && previous.auth_method == next.auth_method
            && previous
                .until_ms
                .is_none_or(|until| until > next.established_at_ms)
    }) {
        return Err(());
    }
    Ok(())
}

fn sort_and_validate(timelines: &mut Timelines) -> Result<(), ()> {
    for timeline in timelines.values_mut().flat_map(BTreeMap::values_mut) {
        timeline.sort_unstable_by_key(|entry| entry.from_ms);
        if timeline
            .iter()
            .any(|e| e.until_ms.is_some_and(|until| until <= e.from_ms))
            || timeline
                .windows(2)
                .any(|w| w[0].until_ms.is_none_or(|until| until > w[1].from_ms))
        {
            return Err(());
        }
    }
    Ok(())
}

fn at(timelines: &Timelines, provider: &str, key: &str, at_ms: i64) -> Option<ChargeBasis> {
    let timeline = timelines.get(provider)?.get(key)?;
    let index = timeline.partition_point(|entry| entry.from_ms <= at_ms);
    let entry = timeline.get(index.checked_sub(1)?)?;
    entry
        .until_ms
        .is_none_or(|until| at_ms < until)
        .then_some(entry.basis)
}

#[derive(Debug, PartialEq, Eq)]
pub enum DecisionSource<'a> {
    Plan { provider: &'a str, tier: &'a str },
    Pair,
    None,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Decision<'a> {
    pub basis: ChargeBasis,
    pub source: DecisionSource<'a>,
}

/// Apply the catalog's dated plan and sign-in method rules in order.
pub fn decide<'a>(
    plan: Option<(&'a str, &'a str)>,
    pair: (&str, &str),
    at_ms: Option<i64>,
    facts: Option<&ChargeBasisFacts>,
) -> Decision<'a> {
    if let (Some(at_ms), Some(facts)) = (at_ms, facts) {
        if let Some((provider, tier)) = plan {
            if let Some(basis) = facts.plan_at(provider, tier, at_ms) {
                return Decision {
                    basis,
                    source: DecisionSource::Plan { provider, tier },
                };
            }
        }
        if let Some(basis) = facts.pair_at(pair.0, pair.1, at_ms) {
            return Decision {
                basis,
                source: DecisionSource::Pair,
            };
        }
    }
    Decision {
        basis: ChargeBasis::Unknown,
        source: DecisionSource::None,
    }
}

/// The paying login's vault plan key in force when the call occurred: the
/// newest recorded row for the credential that has started by then, as the
/// vault plan reconciler reads it. A hand-recorded plan is not consulted. It can
/// take precedence for plan fees, but its name is the operator's own text, not
/// a Model Catalog tier, so it cannot select a catalog fact.
pub fn vault_plan_key(
    conn: &Connection,
    credential: &str,
    provider: &str,
    at_ms: i64,
) -> rusqlite::Result<Option<String>> {
    let row: Option<(Option<String>, Option<String>)> = conn
        .prepare_cached(
            "SELECT provider,plan_key FROM vault_plan_history INDEXED BY vault_plan_credential_latest
              WHERE credential_id=?1 AND effective_from_ms<=?2 ORDER BY history_id DESC LIMIT 1",
        )?
        .query_row(params![credential, at_ms], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    Ok(row.and_then(|(plan_provider, key)| {
        key.filter(|_| plan_provider.as_deref() == Some(provider))
    }))
}

pub fn paying_credential(event: &EventRecordRequest) -> Option<&str> {
    event
        .resolved_credential
        .as_deref()
        .or(event.auth_selection.as_deref())
}

/// The sign-in methods that begin a vault credential id
/// (`<method>:<provider>[:<label>]`). The Model Catalog's (provider, sign-in
/// method) rules name the same methods. A sign-in plugin's own selection, such
/// as `cred-1` or Pi's `["local",…]` array, names none of them, so the catalog
/// cannot judge a call paid that way.
pub const VAULT_SIGN_IN_METHODS: [&str; 5] = [
    ChargeAuthMethod::APIKEY,
    ChargeAuthMethod::CHATGPT,
    ChargeAuthMethod::OAUTH,
    ChargeAuthMethod::ANTIGRAVITY,
    ChargeAuthMethod::GATEWAY,
];

/// The sign-in method of a credential id in the vault's form, or `None` for
/// any other value.
pub fn vault_sign_in_method(credential: &str) -> Option<&str> {
    let mut parts = credential.split(':');
    let method = parts.next()?;
    let provider = parts.next()?;
    (VAULT_SIGN_IN_METHODS.contains(&method) && !provider.is_empty()).then_some(method)
}

/// The text before a credential's first `:`, which a decision records as its
/// sign-in method whatever form the credential has.
pub fn credential_sign_in_method(credential: &str) -> Option<&str> {
    credential
        .split(':')
        .next()
        .filter(|method| !method.is_empty())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VaultBasisSource {
    Override,
    Plan,
    Method,
}

impl VaultBasisSource {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "override" => Some(Self::Override),
            "plan" => Some(Self::Plan),
            "method" => Some(Self::Method),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Override => "override",
            Self::Plan => "plan",
            Self::Method => "method",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VaultBasis {
    pub basis: ChargeBasis,
    pub source: Option<VaultBasisSource>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VaultAnswer {
    pub decision: VaultBasis,
    pub allowance: Option<VaultAllowance>,
    /// The decision comes from an earlier trust period of the Model Catalog and
    /// must not decide a call. The allowance is the person's own setting and
    /// stays in force.
    pub retired: bool,
}

impl VaultAnswer {
    /// The Model Catalog's trust period changed. Every answer except the
    /// person's own override was derived from the catalog, including one whose
    /// source the vault did not name.
    pub fn retire(&mut self) {
        self.retired |= self.decision.source != Some(VaultBasisSource::Override);
    }

    /// The basis this answer may decide a call with.
    pub fn usable(&self) -> Option<VaultBasis> {
        (!self.retired).then_some(self.decision)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct VaultAllowance {
    pub setting: crate::allowance::Setting,
    pub provider: Option<String>,
    pub first_seen_month: String,
}

/// Why nothing derived from the Model Catalog may decide a new call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeferralCause {
    /// The catalog's trust was withdrawn.
    Withdrawn,
    /// Its trust could not be checked, which is not evidence of a withdrawal.
    Unreadable,
    /// It is trusted, but what was read or derived in the earlier trust period
    /// has not been replaced yet.
    TrustChanged,
}

impl DeferralCause {
    /// The recorded decision source. It marks the decision as deferred.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Withdrawn => "catalog_withdrawn",
            Self::Unreadable => "catalog_trust_unreadable",
            Self::TrustChanged => "catalog_trust_changed",
        }
    }
}

/// A decision to postpone, with what the later decision needs and the event
/// row does not say.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Deferral {
    pub cause: DeferralCause,
    /// Whether the catalog's rules may judge this call's sign-in method.
    pub catalog_judges: bool,
}

/// Local inputs for deciding a new call. Vault answers and catalog facts are cached.
pub struct DecisionInputs<'a> {
    pub method: &'a str,
    pub vault: Option<VaultBasis>,
    pub facts: Option<&'a ChargeBasisFacts>,
    /// Set when the decision may have to wait. The person's own vault override
    /// still decides the call, and so does a known basis from `facts`, which
    /// must then be absent unless the catalog may be used. Anything else is
    /// deferred.
    pub deferral: Option<Deferral>,
}

pub(crate) struct EventDecision<'a> {
    pub(crate) basis: ChargeBasis,
    method: &'a str,
    source: String,
    deferral: Option<Deferral>,
}

/// The facts of one call that its charge basis is decided from.
struct CallFacts<'a> {
    provider: Option<&'a str>,
    credential: Option<&'a str>,
    occurred_at_ms: Option<i64>,
    producer_basis: ChargeBasis,
    method: &'a str,
}

pub(crate) fn decide_event<'a>(
    tx: &Transaction<'_>,
    event: &EventRecordRequest,
    inputs: DecisionInputs<'a>,
) -> rusqlite::Result<Option<EventDecision<'a>>> {
    if inputs.method.is_empty() {
        return Ok(None);
    }
    let call = CallFacts {
        provider: event.provider.as_deref(),
        credential: paying_credential(event),
        occurred_at_ms: event.occurred_at_ms,
        producer_basis: event.charge_basis,
        method: inputs.method,
    };
    decide_or_defer(&call, inputs, |credential, provider, at_ms| {
        vault_plan_key(tx, credential, provider, at_ms)
    })
}

/// The basis intake would record at `at_ms` for another call through a key
/// whose calls so far have an unknown basis, or `None` while it would postpone
/// the decision. The producer is taken to report an unknown basis again.
///
/// `plan_key` is what [`vault_plan_key`] last said. Taking it as a value lets
/// the caller decide without reading the store.
pub fn decide_next_call(
    key: &KeyUse,
    plan_key: Option<&str>,
    at_ms: i64,
    inputs: DecisionInputs<'_>,
) -> Option<ChargeBasis> {
    let call = CallFacts {
        provider: key.provider.as_deref(),
        credential: Some(&key.credential),
        occurred_at_ms: Some(at_ms),
        producer_basis: ChargeBasis::Unknown,
        method: inputs.method,
    };
    let Ok(decision) = decide_or_defer(&call, inputs, |_, _, _| {
        Ok::<_, Infallible>(plan_key.map(str::to_owned))
    });
    match decision {
        Some(decision) if decision.deferral.is_some() => None,
        Some(decision) => Some(decision.basis),
        None => Some(call.producer_basis),
    }
}

/// Decide a call, or postpone the decision when `inputs` say that it must wait
/// for the Model Catalog.
fn decide_or_defer<'a, E>(
    call: &CallFacts<'_>,
    inputs: DecisionInputs<'a>,
    plan_key: impl FnOnce(&str, &str, i64) -> Result<Option<String>, E>,
) -> Result<Option<EventDecision<'a>>, E> {
    let DecisionInputs {
        method,
        vault,
        facts,
        deferral,
    } = inputs;
    let decided = match deferral {
        None => decide_call(call, vault, facts, plan_key)?,
        // The vault derives its other answers from the catalog.
        Some(_) if vault.is_some_and(|vault| vault.source == Some(VaultBasisSource::Override)) => {
            decide_call(call, vault, None, plan_key)?
        }
        Some(deferral) => {
            let known = match facts {
                Some(_) => decide_call(call, None, facts, plan_key)?
                    .filter(|(basis, _)| *basis != ChargeBasis::Unknown),
                None => None,
            };
            known.or_else(|| Some((ChargeBasis::Unknown, deferral.cause.as_str().into())))
        }
    };
    Ok(decided.map(|(basis, source)| EventDecision {
        basis,
        method,
        deferral: deferral.filter(|deferral| source == deferral.cause.as_str()),
        source,
    }))
}

/// Decide one call from the vault's answer, then the catalog's rules. `None`
/// means that nothing judges it and the producer's basis stands. `plan_key`
/// finds the plan of a credential and provider at a time, as
/// [`vault_plan_key`] does.
fn decide_call<E>(
    call: &CallFacts<'_>,
    vault: Option<VaultBasis>,
    facts: Option<&ChargeBasisFacts>,
    plan_key: impl FnOnce(&str, &str, i64) -> Result<Option<String>, E>,
) -> Result<Option<(ChargeBasis, String)>, E> {
    if let Some(vault) = vault {
        let source = match vault.source {
            Some(VaultBasisSource::Override) => "vault:override",
            Some(VaultBasisSource::Plan) => "vault:plan",
            Some(VaultBasisSource::Method) => "vault:method",
            None => "vault:unknown",
        };
        return Ok(Some((vault.basis, source.into())));
    }
    let Some(provider) = call.provider.filter(|id| !id.is_empty()) else {
        return Ok(None);
    };
    // A cold cache says nothing about a login's basis. A loaded catalog with
    // no matching fact, on the other hand, can lead to an unknown decision.
    if facts.is_none() {
        return Ok(Some((call.producer_basis, "producer".into())));
    }
    let plan_key = match (call.occurred_at_ms, call.credential) {
        // Use the time the call occurred, with no fallback for an undated event.
        (Some(at), Some(credential)) => plan_key(credential, provider, at)?,
        _ => None,
    };
    let plan = plan_key.as_deref().and_then(|key| {
        // The key is provider-qualified (`anthropic/max_20x`). Never borrow a
        // different provider's fact.
        key.split_once('/')
            .filter(|(plan_provider, tier)| *plan_provider == provider && !tier.is_empty())
    });
    let decision = decide(plan, (provider, call.method), call.occurred_at_ms, facts);
    let source = match decision.source {
        DecisionSource::Plan { provider, tier } => format!("catalog:plan:{provider}/{tier}"),
        DecisionSource::Pair => "catalog:pair".into(),
        DecisionSource::None => "none".into(),
    };
    Ok(Some((decision.basis, source)))
}

/// Decide an eligible call carrying credit evidence, before and independently
/// of any optional [`DecisionInputs`]. For such a call a vault answer (including
/// a person's override) or a producer subscription hint is not explicit proof,
/// and withdrawn or unreadable catalog trust never defers the decision: the
/// provider's explicit answer decides when present, else routing's mark. The
/// returned decision has source `producer` and no deferral, so recording it
/// leaves no `charge_basis_deferred` row. `producer_basis` is still stored by the
/// caller from `event.charge_basis` verbatim.
pub(crate) fn plan_credit_decision<'a>(
    event: &'a EventRecordRequest,
    credit: PlanCredit,
) -> Option<EventDecision<'a>> {
    let (_, method) = crate::plan_credit::credit_sign_in(event.provider.as_deref())?;
    Some(EventDecision {
        basis: if credit.is_paid() {
            ChargeBasis::MeteredApi
        } else {
            ChargeBasis::SubscriptionIncluded
        },
        method,
        source: "producer".into(),
        deferral: None,
    })
}

pub(crate) fn record_decision_in_tx(
    tx: &Transaction<'_>,
    event_id: &str,
    producer_basis: ChargeBasis,
    decision: &EventDecision<'_>,
) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "INSERT INTO charge_basis_decision(event_key, sign_in_method, producer_basis, decided_basis, source)
         VALUES ((SELECT event_key FROM usage_event WHERE event_id=?1), ?2, ?3, ?4, ?5)",
    )?.execute(params![event_id, decision.method, producer_basis.as_str(), decision.basis.as_str(), decision.source])?;
    if let Some(deferral) = decision.deferral {
        tx.prepare_cached(
            "INSERT INTO charge_basis_deferred(event_key,catalog_judges)
             VALUES ((SELECT event_key FROM usage_event WHERE event_id=?1),?2)",
        )?
        .execute(params![event_id, deferral.catalog_judges])?;
    }
    Ok(())
}
