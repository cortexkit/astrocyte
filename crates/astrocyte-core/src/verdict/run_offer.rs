//! Money on a run approval. This never grants a step by itself: matching the
//! run, sign-in, person, limit and period is a separate admission check.

use serde::{Deserialize, Serialize};

const DOLLAR: u64 = 1_000_000_000;

/// A frozen offer, in nanodollars. A later request must not move its starting
/// point. `counted` includes both charges and outstanding reservations, with
/// priced calls replacing their estimates as on every ordinary limit check.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunOffer {
    limit: u64,
    counted: u64,
    run_counted: u64,
    extra: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Offer {
    /// Name the excess, but authorize only the request that needs it.
    Once {
        extra: u64,
    },
    Run(RunOffer),
}

/// Called only for a priced step that crosses exactly one limit. `projected`
/// is the admission projection after replacing this hold, not an estimate
/// added to a total that may already include part of the same request.
/// `step_quote` is the maximum, or the estimate if no maximum was supplied.
/// Unused free allowance reduces `projected`, not this quote.
pub fn offer(limit: u64, counted: u64, run_counted: u64, projected: u64, step_quote: u64) -> Offer {
    let needed = projected.saturating_sub(counted.max(limit));
    let ten_steps = step_quote.saturating_mul(10);
    let extra = [1, 2, 5, 10, 20, 50]
        .into_iter()
        .map(|amount| amount * DOLLAR)
        .find(|&amount| amount >= ten_steps)
        .unwrap_or(50 * DOLLAR)
        .min(limit);
    if extra == 0 || step_quote == 0 || needed > extra || projected <= limit {
        return Offer::Once { extra: needed };
    }
    Offer::Run(RunOffer {
        limit,
        counted,
        run_counted,
        extra,
    })
}

impl RunOffer {
    pub fn extra(&self) -> u64 {
        self.extra
    }

    pub fn covers(&self, projected: u64, run_projected: u64) -> bool {
        covers(
            self.limit,
            self.counted,
            self.run_counted,
            self.extra,
            projected,
            run_projected,
        )
    }
}

/// Check the frozen ceiling for either choice, without creating any authority.
/// Releases by other runs cannot turn initial overage into another allowance,
/// and later spending by another run cannot move the starting total up.
pub fn covers(
    limit: u64,
    counted: u64,
    run_counted: u64,
    extra: u64,
    projected: u64,
    run_projected: u64,
) -> bool {
    let above_start = projected.saturating_sub(counted.max(limit));
    let above_limit = projected.saturating_sub(limit);
    let added_by_run = run_projected.saturating_sub(run_counted);
    above_start <= extra && above_limit.min(added_by_run) <= extra
}

#[cfg(test)]
mod tests {
    use super::*;

    const CENT: u64 = DOLLAR / 100;

    fn run(offer: Offer) -> RunOffer {
        let Offer::Run(terms) = offer else {
            panic!("expected a run offer")
        };
        terms
    }

    #[test]
    fn run_offer_rounds_up_then_caps_at_the_named_limit() {
        for (cents, limit, extra) in [(8, 5, 1), (60, 100, 10), (400, 5, 5), (600, 100, 50)] {
            let b = limit * DOLLAR;
            assert_eq!(
                run(offer(b, b, 0, b + cents * CENT, cents * CENT)).extra(),
                extra * DOLLAR
            );
        }
        let large = 100 * DOLLAR;
        for (cents, dollars, next) in [
            (10, 1, 2),
            (20, 2, 5),
            (50, 5, 10),
            (100, 10, 20),
            (200, 20, 50),
        ] {
            for (step, expected) in [(cents * CENT, dollars), (cents * CENT + 1, next)] {
                assert_eq!(
                    run(offer(large, large, 0, large + step, step)).extra(),
                    expected * DOLLAR
                );
            }
        }
        assert_eq!(
            run(offer(7 * CENT, 6 * CENT, 0, 8 * CENT, 2 * CENT)).extra(),
            7 * CENT
        );
    }

    #[test]
    fn run_offer_uses_the_projected_excess_not_the_whole_estimate() {
        let limit = 5 * DOLLAR;
        let approval = run(offer(limit, 280 * CENT, 80 * CENT, 680 * CENT, 4 * DOLLAR));
        assert_eq!(approval.extra(), limit);
        assert!(approval.covers(680 * CENT, 480 * CENT));
        assert!(approval.covers(2 * limit, 8 * DOLLAR));
        assert!(!approval.covers(2 * limit + 1, 8 * DOLLAR + 1));
        // The large step settled below estimate. Its old reservation isn't
        // counted again, and the same approved amount still applies.
        assert!(approval.covers(6 * DOLLAR, 4 * DOLLAR));
        assert_eq!(
            offer(limit, 3 * DOLLAR, 0, 2 * limit + 1, 7 * DOLLAR + 1),
            Offer::Once { extra: limit + 1 }
        );
        assert_eq!(offer(0, 0, 0, 1, 1), Offer::Once { extra: 1 });
        assert_eq!(
            offer(limit, limit, 0, u64::MAX, u64::MAX),
            Offer::Once {
                extra: u64::MAX - limit
            }
        );
    }

    #[test]
    fn run_offer_does_not_move_with_someone_elses_spending_or_release() {
        let approval = run(offer(5 * DOLLAR, 7 * DOLLAR, DOLLAR, 708 * CENT, 8 * CENT));
        let saved = serde_json::to_string(&approval).unwrap();
        let restored: RunOffer = serde_json::from_str(&saved).unwrap();
        assert_eq!(approval, restored);
        assert!(restored.covers(8 * DOLLAR, 2 * DOLLAR));
        assert!(!restored.covers(8 * DOLLAR + 1, 2 * DOLLAR));
        assert!(!restored.covers(7 * DOLLAR, 2 * DOLLAR + 1));
        assert!(restored.covers(6 * DOLLAR, 3 * DOLLAR));
        assert!(!restored.covers(6 * DOLLAR + 1, 3 * DOLLAR + 1));
    }

    #[test]
    fn once_offer_checks_its_frozen_extra_without_a_run_offer() {
        let Offer::Once { extra } = offer(5, 7, 1, 13, 1) else {
            panic!("expected a once offer");
        };
        assert_eq!(extra, 6);
        assert!(covers(5, 7, 1, extra, 13, 7));
        assert!(!covers(5, 7, 1, extra, 14, 7));
        assert!(!covers(5, 7, 1, extra, 12, 8));
        assert!(covers(5, 7, 1, extra, 11, 8));
    }
}
