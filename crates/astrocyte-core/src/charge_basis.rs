//! Dated charge-basis facts for intake, independent of the pricing catalog.

use std::collections::BTreeMap;

use fusiform_protocol::{ChargeAuthMethod, PlanPricesResponse};

use crate::fact::ChargeBasis;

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
