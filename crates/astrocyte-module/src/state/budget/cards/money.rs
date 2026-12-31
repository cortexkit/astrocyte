use super::BudgetCard;
use cortexkit_role_budget::MAX_NANOS;

const CENT: i128 = 10_000_000;
const DOLLAR: i128 = 1_000_000_000;

#[derive(Clone, Copy)]
pub(super) enum Direction {
    Up,
    Down,
    Exact,
}

#[derive(Clone, Copy)]
pub(super) struct CardMoney {
    rounds: bool,
    rounds_run_total: bool,
}

impl CardMoney {
    pub(super) fn for_card(card: &BudgetCard) -> Self {
        let request = card.filing_request.as_ref();
        Self {
            rounds: request.is_some_and(|r| r.round_money),
            rounds_run_total: request.is_some_and(|r| r.round_run_total),
        }
    }

    /// For the total that a run may go up from, its extra and the sum of both. Rounded
    /// up, because the run may then spend a little less than the card says, never more.
    pub(super) fn run_total(self) -> Direction {
        if self.rounds_run_total {
            Direction::Up
        } else {
            Direction::Exact
        }
    }

    pub(super) fn nanos(self, nanos: i64, direction: Direction) -> i128 {
        let nanos = i128::from(nanos);
        if !self.rounds || nanos <= 0 || matches!(direction, Direction::Exact) {
            return nanos;
        }
        let unit = if nanos >= CENT {
            CENT
        } else {
            // Keep the first two significant digits, down to a single nanodollar.
            10_i128.pow(nanos.ilog10().saturating_sub(1))
        };
        let rounded = match direction {
            Direction::Up => (nanos + unit - 1) / unit * unit,
            Direction::Down => nanos / unit * unit,
            Direction::Exact => nanos,
        };
        // Keep both forms exact if rounding would exceed the translation amount bound.
        if rounded > i128::from(MAX_NANOS) {
            nanos
        } else {
            rounded
        }
    }

    pub(super) fn usd(self, nanos: i64, direction: Direction) -> String {
        let nanos = self.nanos(nanos, direction);
        let (dollars, remainder) = (nanos / DOLLAR, nanos % DOLLAR);
        let fraction = format!("{remainder:09}");
        let digits = fraction.trim_end_matches('0').len().max(2);
        format!("${dollars}.{}", &fraction[..digits])
    }
}
