use std::collections::BTreeMap;

use super::super::{add_count, checked_add, ReportError, SpendRow, SpendTotal};
use super::{Amount, Figure, Metric};

const USD: &str = "USD";

pub(super) fn main_currency(totals: &[SpendTotal]) -> Result<&str, ReportError> {
    let mut by_currency = BTreeMap::new();
    for total in totals {
        if let Some(currency) = total.currency.as_deref() {
            let sum = by_currency.entry(currency).or_default();
            *sum = checked_add(*sum, total.total_nanos)?;
        }
    }
    if by_currency.contains_key(USD) {
        return Ok(USD);
    }
    // max_by_key takes the last entry on ties; the map orders entries by currency.
    Ok(by_currency
        .into_iter()
        .max_by_key(|&(_, nanos)| nanos)
        .map_or(USD, |(currency, _)| currency))
}

#[derive(Clone, Copy, Default)]
enum Valuation {
    #[default]
    Absent,
    Pending,
    Computed {
        nanos: i64,
        bound: bool,
    },
}

impl Valuation {
    fn new(nanos: i64, pending: bool, bound: bool) -> Self {
        if pending && nanos == 0 {
            Self::Pending
        } else {
            Self::Computed {
                nanos,
                bound: pending || bound,
            }
        }
    }

    fn merge(&mut self, other: Self) -> Result<(), ReportError> {
        use Valuation::{Absent, Computed, Pending};
        *self = match (*self, other) {
            (Absent, value) | (value, Absent) => value,
            (Pending, Pending) => Pending,
            (Pending, Computed { nanos, .. }) | (Computed { nanos, .. }, Pending) => {
                Computed { nanos, bound: true }
            }
            (
                Computed { nanos, bound },
                Computed {
                    nanos: rhs,
                    bound: rhs_bound,
                },
            ) => Computed {
                nanos: checked_add(nanos, rhs)?,
                bound: bound || rhs_bound,
            },
        };
        Ok(())
    }

    fn figure(self) -> Figure {
        if let Self::Computed { nanos, bound } = self {
            Figure::new(Amount::Money(nanos), bound)
        } else {
            Figure::default()
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct Amounts {
    deduced: Valuation,
    list: Valuation,
    paid: i64,
    unpriced: u64,
    tokens: u64,
    tokens_bound: bool,
    calls: u64,
}

impl Amounts {
    pub(super) fn from_row(row: &SpendRow, main_currency: &str) -> Result<Self, ReportError> {
        let tokens = &row.usage.tokens.counts;
        let mut token_total = 0;
        for count in [
            tokens.input,
            tokens.cache_read,
            tokens.cache_write,
            tokens.output.or(tokens.reasoning),
        ]
        .into_iter()
        .flatten()
        {
            add_count(&mut token_total, count)?;
        }

        let deduced = row
            .valuation
            .deduced
            .as_ref()
            .map_or(Valuation::Absent, |value| {
                Valuation::new(value.nanos, value.pending_days > 0, false)
            });
        let list = &row.valuation.list_value;
        // An unvalued base report has no currency; a stated USD zero is computed.
        let list = if list.currency.is_empty() {
            Valuation::Absent
        } else {
            Valuation::new(
                list.nanos,
                list.not_yet_valued_hours > 0,
                list.unvalued.measurements > 0 || list.base_rate_tier_untested_tokens > 0,
            )
        };

        Ok(Self {
            deduced,
            list,
            paid: if row.currency.as_deref() == Some(main_currency) {
                row.total_nanos
            } else {
                0
            },
            unpriced: row.events_unpriced,
            tokens: token_total,
            tokens_bound: row
                .usage
                .unknown_quantities
                .values()
                .any(|&count| count > 0),
            calls: row.events_total,
        })
    }

    pub(super) fn merge(&mut self, rhs: Self) -> Result<(), ReportError> {
        for metric in [Metric::Saved, Metric::Paid, Metric::Tokens, Metric::Calls] {
            self.merge_for(metric, rhs)?;
        }
        Ok(())
    }

    // Each metric's Other has its own membership. Sum only the raw fields it uses.
    pub(super) fn merge_for(&mut self, metric: Metric, rhs: Self) -> Result<(), ReportError> {
        match metric {
            Metric::Deduced => self.deduced.merge(rhs.deduced)?,
            Metric::List => self.list.merge(rhs.list)?,
            Metric::Saved => {
                self.deduced.merge(rhs.deduced)?;
                self.list.merge(rhs.list)?;
            }
            Metric::Paid => {
                self.paid = checked_add(self.paid, rhs.paid)?;
                add_count(&mut self.unpriced, rhs.unpriced)?;
            }
            Metric::Tokens => {
                add_count(&mut self.tokens, rhs.tokens)?;
                self.tokens_bound |= rhs.tokens_bound;
            }
            Metric::Calls => add_count(&mut self.calls, rhs.calls)?,
        }
        Ok(())
    }

    pub(super) fn figure(self, metric: Metric) -> Result<Figure, ReportError> {
        Ok(match metric {
            Metric::Deduced => self.deduced.figure(),
            Metric::List => self.list.figure(),
            Metric::Paid => Figure::new(Amount::Money(self.paid), self.unpriced > 0),
            Metric::Tokens => Figure::new(Amount::Count(self.tokens), self.tokens_bound),
            Metric::Calls => Figure::new(Amount::Count(self.calls), false),
            Metric::Saved => match (self.list, self.deduced) {
                (
                    Valuation::Computed { nanos: list, bound },
                    Valuation::Computed {
                        nanos: deduced,
                        bound: false,
                    },
                ) => {
                    let nanos = list.checked_sub(deduced).ok_or(ReportError::Arithmetic)?;
                    Figure::new(Amount::Money(nanos), bound)
                }
                _ => Figure {
                    amount: None,
                    bound: self.list.figure().bound,
                },
            },
        })
    }

    pub(super) fn has_calls(self) -> bool {
        self.calls > 0
    }
}
