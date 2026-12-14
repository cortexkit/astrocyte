//! Dated charge-basis facts for intake, independent of the pricing catalog.

use std::collections::BTreeMap;

use fusiform_protocol::{ChargeAuthMethod, PlanPricesResponse};
use rusqlite::{params, Transaction};

use crate::fact::ChargeBasis;
use crate::ingest::{EventRecordOutcome, EventRecordRequest, RecordDisposition};
use crate::subscription::{self, SubscriptionError};

mod comparison;
pub use comparison::{compare, CompareRequest, CompareRow};

#[cfg(test)]
mod tests;

const MAX_CATALOG_FACTS: usize = 8_192;

#[derive(Clone, Copy)]
struct Entry {
    from_ms: i64,
    until_ms: Option<i64>,
    basis: ChargeBasis,
}

type Timelines = BTreeMap<String, BTreeMap<String, Vec<Entry>>>;

#[derive(Default)]
pub struct ChargeBasisFacts {
    pairs: Timelines,
    plans: Timelines,
}

impl ChargeBasisFacts {
    /// Decode one complete current answer. Refuse an invalid or oversized
    /// snapshot rather than publishing a partial set of facts.
    pub fn from_catalog(response: PlanPricesResponse) -> Result<Self, &'static str> {
        if response
            .charge_basis
            .len()
            .saturating_add(response.prices.len())
            > MAX_CATALOG_FACTS
        {
            return Err("too many charge-basis facts");
        }
        let mut pairs = Timelines::new();
        for row in response.charge_basis {
            if !matches!(
                row.auth_method.0.as_str(),
                ChargeAuthMethod::APIKEY
                    | ChargeAuthMethod::CHATGPT
                    | ChargeAuthMethod::OAUTH
                    | ChargeAuthMethod::ANTIGRAVITY
                    | ChargeAuthMethod::GATEWAY
            ) {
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
        for timeline in pairs.values_mut().flat_map(BTreeMap::values_mut) {
            timeline.sort_unstable_by_key(|entry| entry.from_ms);
            if timeline
                .iter()
                .any(|e| e.until_ms.is_some_and(|until| until <= e.from_ms))
                || timeline
                    .windows(2)
                    .any(|w| w[0].until_ms.is_none_or(|until| until > w[1].from_ms))
            {
                return Err("invalid charge-basis pair timeline");
            }
        }
        let mut plans = Timelines::new();
        for row in response.prices {
            if let Some(basis) = row.charge_basis {
                // plan.prices serves only the plan basis at the reply's read
                // instant, not its effective time. Do not infer a basis for a
                // call before that instant from a price boundary or timestamp.
                let old = plans.entry(row.provider_id).or_default().insert(
                    row.tier,
                    vec![Entry {
                        from_ms: response.resolved_at_ms,
                        until_ms: None,
                        basis: ChargeBasis::parse(&basis.0).unwrap_or(ChargeBasis::Unknown),
                    }],
                );
                if old.is_some() {
                    return Err("duplicate charge-basis plan row");
                }
            }
        }
        Ok(Self { pairs, plans })
    }

    pub fn pair_at(&self, provider: &str, method: &str, at_ms: i64) -> Option<ChargeBasis> {
        at(&self.pairs, provider, method, at_ms)
    }

    pub fn plan_at(&self, provider: &str, tier: &str, at_ms: i64) -> Option<ChargeBasis> {
        at(&self.plans, provider, tier, at_ms)
    }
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
    Setting,
    Plan { provider: &'a str, tier: &'a str },
    Pair,
    None,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Decision<'a> {
    pub basis: ChargeBasis,
    pub source: DecisionSource<'a>,
}

/// Decide from the caller's settings, paying plan and dated catalog facts.
/// An explicit setting of unknown is a decision, not a missing value.
pub fn decide<'a>(
    setting: Option<ChargeBasis>,
    plan: Option<(&'a str, &'a str)>,
    pair: (&str, &str),
    at_ms: Option<i64>,
    facts: Option<&ChargeBasisFacts>,
) -> Decision<'a> {
    if let Some(basis) = setting {
        return Decision {
            basis,
            source: DecisionSource::Setting,
        };
    }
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

fn paying_credential(event: &EventRecordRequest) -> Option<&str> {
    event
        .resolved_credential
        .as_deref()
        .or(event.auth_selection.as_deref())
}

pub fn credential_sign_in_method(event: &EventRecordRequest) -> Option<&str> {
    paying_credential(event)?
        .split(':')
        .next()
        .filter(|method| !method.is_empty())
}

/// Append the shadow decision only when the ingest path inserted a new event.
/// The immutable row never supplies a pricing or settlement input.
pub fn record_shadow_in_tx(
    tx: &Transaction<'_>,
    outcome: &EventRecordOutcome,
    event: &EventRecordRequest,
    method: &str,
    setting: Option<ChargeBasis>,
    facts: Option<&ChargeBasisFacts>,
) -> rusqlite::Result<()> {
    let Some(provider) = event.provider.as_deref().filter(|id| !id.is_empty()) else {
        return Ok(());
    };
    if outcome.disposition != RecordDisposition::Recorded || method.is_empty() {
        return Ok(());
    }
    let plan = if let (None, Some(_), Some(at)) = (setting, facts, event.occurred_at_ms) {
        // Coverage uses the time the call occurred, with no fallback for an
        // undated event. Use its account and paying-credential lookup too.
        subscription::covering_plan(
            tx,
            provider,
            event.account_ref.as_deref(),
            paying_credential(event),
            at,
        )
        .map_err(|error| match error {
            SubscriptionError::Store(error) => error,
            other => rusqlite::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(
                other.message(),
            ))),
        })?
        .map(|(_, plan)| plan)
    } else {
        None
    };
    let plan = plan.as_ref().and_then(|plan| {
        // The vault ledger stores a provider-qualified plan key, not the
        // vendor's raw tier string. Never borrow a different provider's fact.
        plan.plan_name
            .split_once('/')
            .filter(|(provider, tier)| *provider == plan.provider && !tier.is_empty())
    });
    let decision = decide(
        setting,
        plan,
        (provider, method),
        event.occurred_at_ms,
        facts,
    );
    let source = match decision.source {
        DecisionSource::Setting => "setting".into(),
        DecisionSource::Plan { provider, tier } => format!("plan:{provider}/{tier}"),
        DecisionSource::Pair => "pair".into(),
        DecisionSource::None => "none".into(),
    };
    tx.prepare_cached(
        "INSERT INTO charge_basis_shadow(event_key, sign_in_method, producer_basis, decided_basis, source)
         VALUES ((SELECT event_key FROM usage_event WHERE event_id=?1), ?2, ?3, ?4, ?5)",
    )?.execute(params![outcome.event_id, method, event.charge_basis.as_str(), decision.basis.as_str(), source])?;
    Ok(())
}
