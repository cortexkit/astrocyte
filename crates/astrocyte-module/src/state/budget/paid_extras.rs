use std::collections::BTreeMap;
use std::sync::Arc;

use astrocyte_core::budget_hours::PaidExtrasByScope;
use astrocyte_core::budget_periods::BudgetPeriods;
use astrocyte_core::budget_totals::Scope;
use astrocyte_core::paid_extras::{PaidExtras, PaidExtrasSum};
use cortexkit_role_budget::Period;

use super::admission::wire_amount;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum LocalExtra {
    #[default]
    Absent,
    Reported(PaidExtras),
    /// Omit both the local and the merged subtotal for this scope and period.
    OutOfRange,
}

impl LocalExtra {
    pub(super) fn reported(self) -> Option<PaidExtras> {
        match self {
            Self::Reported(extras) => Some(extras),
            _ => None,
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct LocalPaidExtras {
    periods: Option<BudgetPeriods>,
    scopes: Arc<BTreeMap<Scope, [LocalExtra; 2]>>,
}

impl LocalPaidExtras {
    pub(super) fn get(&self, scope: &Scope, period: &Period, periods: BudgetPeriods) -> LocalExtra {
        let Some(previous) = self.periods else {
            return LocalExtra::Absent;
        };
        let index = match period {
            Period::Day if previous.day.start_ms == periods.day.start_ms => 0,
            Period::Month if previous.month.start_ms == periods.month.start_ms => 1,
            _ => return LocalExtra::Absent,
        };
        self.scopes
            .get(scope)
            .map_or(LocalExtra::Absent, |row| row[index])
    }

    pub(super) fn replace(&mut self, periods: BudgetPeriods, totals: PaidExtrasByScope) {
        let scopes = totals
            .into_iter()
            .map(|(scope, totals)| {
                let finish = |period, amount: PaidExtrasSum| {
                    if wire_amount(amount.nanos).is_some() {
                        match amount.finish() {
                            Ok(Some(extras)) => return LocalExtra::Reported(extras),
                            Ok(None) => return LocalExtra::Absent,
                            Err(_) => {}
                        }
                    }
                    if self.get(&scope, &period, periods) != LocalExtra::OutOfRange {
                        tracing::warn!(
                            ?scope,
                            ?period,
                            "paid extras exceed the spend limit display range"
                        );
                    }
                    LocalExtra::OutOfRange
                };
                let day = finish(Period::Day, totals.day);
                let month = finish(Period::Month, totals.month);
                (scope, [day, month])
            })
            .collect();
        self.periods = Some(periods);
        self.scopes = Arc::new(scopes);
    }
}
