use serde::ser::SerializeMap;

use super::{status_reply, BudgetDetails, CommonStatus, PeriodAmounts, StatusRow};
use crate::spend_limits_feed::StatusView;
use crate::state::budget::allowance::Summary;

use super::{BTreeMap, BudgetPeriods, Serialize, SharedState, Value};

#[derive(Serialize)]
struct Budgets<'a> {
    #[serde(flatten)]
    common: &'a CommonStatus,
    #[serde(flatten)]
    budgets: &'a BudgetDetails,
    alfonso: ScopeRows<'a>,
    project: ScopeRows<'a>,
    sign_in: ScopeRows<'a>,
}

#[derive(Serialize)]
struct SignIns<'a> {
    #[serde(flatten)]
    common: &'a CommonStatus,
    sign_in: ScopeRows<'a>,
}

struct ScopeRows<'a> {
    rows: &'a BTreeMap<String, StatusRow>,
    include_day: bool,
}

impl Serialize for ScopeRows<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct ScopeRow<'a> {
            #[serde(skip_serializing_if = "Option::is_none")]
            day: Option<&'a PeriodAmounts>,
            month: &'a PeriodAmounts,
            #[serde(skip_serializing_if = "Option::is_none")]
            allowance: Option<&'a Summary>,
        }

        let mut map = serializer.serialize_map(Some(self.rows.len()))?;
        for (id, row) in self.rows {
            map.serialize_entry(
                id,
                &ScopeRow {
                    day: self.include_day.then_some(&row.day.amounts),
                    month: &row.month.amounts,
                    allowance: row.allowance.as_ref(),
                },
            )?;
        }
        map.end()
    }
}

impl SharedState {
    pub(crate) fn read_budget_screen(&self, now: i64, view: StatusView) -> Result<Value, String> {
        let include_day = match view {
            StatusView::Period => return self.read_budget_period(now),
            StatusView::Budgets => true,
            StatusView::SignIns => false,
        };
        let (revision, body) = self.refresh_budget_status(now)?;
        let rows = |rows| ScopeRows { rows, include_day };
        if include_day {
            status_reply(
                revision,
                Budgets {
                    common: &body.common,
                    budgets: &body.budgets,
                    alfonso: rows(&body.alfonso),
                    project: rows(&body.project),
                    sign_in: rows(&body.sign_in),
                },
            )
        } else {
            status_reply(
                revision,
                SignIns {
                    common: &body.common,
                    sign_in: rows(&body.sign_in),
                },
            )
        }
    }

    fn read_budget_period(&self, now: i64) -> Result<Value, String> {
        let zone = self
            .0
            .budget
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .zone
            .zone();
        let periods =
            BudgetPeriods::at(now, zone).ok_or("could not resolve spend limit periods")?;
        Ok(serde_json::json!({
            "time_zone": zone.name(),
            "overall": {"month": {"resets_at_ms": periods.month.resets_at_ms}},
        }))
    }
}
