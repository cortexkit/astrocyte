use super::*;

pub(super) struct LimitCrossing {
    pub(super) limit: SpendLimit,
    pub(super) unrepresentable: bool,
}

/// Crossings in configured order, including ones whose projected amount cannot
/// be shown on a card. Only the first crossing supplies the displayed balance.
#[derive(Default)]
pub(super) struct Crossings {
    pub(super) limits: Vec<LimitCrossing>,
    pub(super) balance: Option<CardBalance>,
    pub(super) first_projection: Option<run::FirstProjection>,
    pub(super) first_counted: u64,
    pub(super) run_limits: Vec<RunLimitProjection>,
}

pub(super) struct RunLimitProjection {
    pub(super) key: LimitKey,
    pub(super) limit: SpendLimit,
    pub(super) after: Option<i128>,
    pub(super) target_reserved: i128,
}

#[derive(Debug)]
pub(super) enum FrozenFit<'a> {
    DoesNotFit,
    Fits,
    OtherLimit {
        first: &'a SpendLimit,
        fileable: bool,
    },
}

impl Crossings {
    pub(super) fn unfileable(&self) -> bool {
        self.limits.iter().any(|entry| entry.unrepresentable)
    }

    /// Classify a claim or reuse after the caller has verified scope, deadline,
    /// and accounting proof. `adjusted_after` is the named limit's projection
    /// including estimates that ordinary accounting has already removed.
    /// No state is changed: an unfitting permission is retired by its caller,
    /// while one blocked only by another limit can be kept unused.
    pub(super) fn frozen_fit(
        &self,
        card: &BudgetCard,
        periods: BudgetPeriods,
        adjusted_after: i128,
        run_projected: u64,
    ) -> FrozenFit<'_> {
        let Some(after) = wire_amount(adjusted_after) else {
            return FrozenFit::DoesNotFit;
        };
        let named = |entry: &LimitCrossing| limit_key(&entry.limit, periods) == card.limit;
        if self
            .limits
            .iter()
            .any(|entry| named(entry) && entry.unrepresentable)
            || !card.frozen_run_covers(after, run_projected)
        {
            return FrozenFit::DoesNotFit;
        }
        let mut other = self.limits.iter().filter(|entry| !named(entry));
        match other.next() {
            Some(first) => FrozenFit::OtherLimit {
                first: &first.limit,
                fileable: !first.unrepresentable && !other.any(|entry| entry.unrepresentable),
            },
            None => FrozenFit::Fits,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_card_frozen_fit_distinguishes_named_and_other_overflow_in_both_orders() {
        use crate::state::{budget::cards::tests::full_capabilities, test_state};

        const NOW: i64 = 1_767_225_600_000;
        const USD: u64 = 1_000_000_000;
        for named_first in [true, false] {
            for reusable in [true, false] {
                let state = test_state();
                let (sign_in, overall) = if named_first { (5, 30) } else { (30, 5) };
                let settings: SpendLimits = serde_json::from_value(json!({
                    "sign_in": {"key": {"month_usd": sign_in}},
                    "overall": {"day_usd": overall}, "at_limit": "card"
                }))
                .unwrap();
                state.0.desired.write().unwrap().config.spend_limits = settings.clone();
                state.reconcile_budget_at(
                    NOW,
                    super::super::super::BudgetTimezone::Local("UTC".parse().unwrap()),
                );
                state.identify_budget_computer_from_hello_at(
                    Some("00000000000000000000000000000001"),
                    NOW,
                );
                state.publish_card_capabilities(Some(full_capabilities()));
                let quote = if reusable { 6 * USD } else { 11 * USD };
                let ask = cortexkit_role_budget::decode_verdict_ask(&json!({
                    "kind":"model", "request_id":"question", "run_id":"run",
                    "credential_id":"key", "est_cost_nanos":quote
                }))
                .unwrap();
                let reply = state.budget_verdict(ask.clone(), "broca", NOW).unwrap();
                let Verdict::Pending { card_id, .. } = reply.verdict else {
                    panic!("expected a card")
                };
                let mut published = state.0.budget.published.write().unwrap();
                let card = published.ledger.cards()[&card_id].clone();
                let question = card.filing_request.as_ref().unwrap().run.as_ref().unwrap();
                assert_eq!(question.reusable, reusable);
                assert_eq!(question.projected_nanos, quote);
                let request = Ask::try_from(ask).unwrap();
                let owner = HoldOwner {
                    credential_id: Some("key".into()),
                    ..HoldOwner::default()
                };
                let limits = configured_limits(&settings, &owner, ["key"].into_iter().collect());
                let projections = |published: &Published| {
                    let totals = published.totals.as_ref().unwrap();
                    published
                        .crossings(totals, &limits, None, &BTreeSet::new(), &request, NOW)
                        .unwrap()
                };
                let periods = published.totals.as_ref().unwrap().periods;
                assert!(matches!(
                    projections(&published).frozen_fit(&card, periods, i128::from(quote), quote),
                    FrozenFit::Fits
                ));
                for named_overflows in [true, false] {
                    let sign_in_overflows = named_first == named_overflows;
                    let totals = std::sync::Arc::make_mut(published.totals.as_mut().unwrap());
                    totals
                        .scopes
                        .entry(Scope::SignIn("key".into()))
                        .or_default()
                        .month_nanos = if sign_in_overflows {
                        i128::from(MAX_NANOS)
                    } else {
                        0
                    };
                    totals.scopes.get_mut(&Scope::Overall).unwrap().day_nanos = if sign_in_overflows
                    {
                        0
                    } else {
                        i128::from(MAX_NANOS)
                    };
                    let crossing = projections(&published);
                    assert!(crossing.unfileable());
                    let adjusted = i128::from(quote)
                        + if named_overflows {
                            i128::from(MAX_NANOS)
                        } else {
                            0
                        };
                    if named_overflows {
                        assert!(matches!(
                            crossing.frozen_fit(&card, periods, i128::from(quote), quote),
                            FrozenFit::DoesNotFit
                        ));
                    }
                    match crossing.frozen_fit(&card, periods, adjusted, quote) {
                        FrozenFit::DoesNotFit if named_overflows => {}
                        FrozenFit::OtherLimit {
                            first,
                            fileable: false,
                        } if !named_overflows => {
                            assert_eq!(
                                first.scope,
                                if named_first {
                                    WireScope::Overall
                                } else {
                                    WireScope::SignIn
                                }
                            );
                            assert_eq!(first.spent_nanos, MAX_NANOS);
                        }
                        other => panic!("wrong permission classification: {other:?}"),
                    }
                    assert_eq!(published.ledger.cards()[&card_id], card);
                }
            }
        }
    }
}
