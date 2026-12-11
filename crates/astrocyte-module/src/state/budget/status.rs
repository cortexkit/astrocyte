use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use astrocyte_core::budget_holds::{ReservationAmounts, ReservedSpend};
use astrocyte_core::budget_totals::{PricedSpend, Scope};
use cortexkit_role_budget::{Period, Scope as WireScope, SpendLimit, MAX_NANOS};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::watch;

use super::{admission::wire_amount, now_ms, BudgetLedger, BudgetPeriods, Published, SharedState};
use crate::config::{AtLimit, PeriodLimits, SpendLimits};

#[derive(Clone, Copy)]
pub(crate) struct BudgetNotice {
    pub status_revision: u64,
    pub events_cursor: i64,
}

pub(super) struct StatusWatch(watch::Sender<BudgetNotice>);

impl Default for StatusWatch {
    fn default() -> Self {
        Self(watch::Sender::new(BudgetNotice {
            status_revision: revision_clock(now_ms()),
            events_cursor: 0,
        }))
    }
}

fn revision_clock(now: i64) -> u64 {
    u64::try_from(now).unwrap_or_default()
}

#[derive(PartialEq, Eq, Serialize)]
pub(super) struct StatusBody {
    time_zone: &'static str,
    at_limit: AtLimit,
    overall: StatusRow,
    alfonso_default: EffectiveLimits,
    alfonso: BTreeMap<String, StatusRow>,
    project: BTreeMap<String, StatusRow>,
    sign_in: BTreeMap<String, StatusRow>,
    unresolved_unmatched_metered_calls: i64,
    mirror_lag_ms: i64,
}

#[derive(Default, Clone, Copy, PartialEq, Eq, Serialize)]
struct EffectiveLimits {
    #[serde(skip_serializing_if = "Option::is_none")]
    day_nanos: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    month_nanos: Option<u64>,
}

impl From<&PeriodLimits> for EffectiveLimits {
    fn from(limits: &PeriodLimits) -> Self {
        Self {
            day_nanos: limits
                .day
                .as_ref()
                .map(|limit| u64::try_from(limit.nanos()).unwrap_or(0)),
            month_nanos: limits
                .month
                .as_ref()
                .map(|limit| u64::try_from(limit.nanos()).unwrap_or(0)),
        }
    }
}

#[derive(PartialEq, Eq, Serialize)]
struct StatusRow {
    day: PeriodStatus,
    month: PeriodStatus,
}

#[derive(PartialEq, Eq, Serialize)]
struct PeriodStatus {
    priced_nanos: u64,
    held_nanos: u64,
    estimated_nanos: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_nanos: Option<u64>,
    resets_at_ms: i64,
    reached: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    source: Option<LimitSource>,
}

#[derive(PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum LimitSource {
    Override,
    Default,
    None,
}

impl SharedState {
    pub(crate) fn read_budget_status(&self, now: i64) -> Result<Value, String> {
        let (status_revision, body) = self.refresh_budget_status(now)?;
        #[derive(Serialize)]
        struct Reply<'a> {
            status_revision: u64,
            #[serde(flatten)]
            status: &'a StatusBody,
        }
        serde_json::to_value(Reply {
            status_revision,
            status: &body,
        })
        .map_err(|error| error.to_string())
    }

    pub(crate) fn open_budget_watch(&self) -> Result<watch::Receiver<BudgetNotice>, String> {
        let notices = self.0.budget.status_watch.0.subscribe();
        self.refresh_budget_status(now_ms())?;
        Ok(notices)
    }

    pub(super) fn sample_budget_watch(&self, now: i64) {
        if self.0.budget.status_watch.0.receiver_count() != 0 {
            if let Err(error) = self.refresh_budget_status(now) {
                tracing::warn!(%error, "could not sample spend limit status");
            }
        }
    }

    fn refresh_budget_status(&self, now: i64) -> Result<(u64, Arc<StatusBody>), String> {
        // Use the same lock order as verdicts. The status uses the last reconciled
        // prices, but a grant or expiry can change reservations between reconciliations.
        let desired = self
            .0
            .desired
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let budget = &self.0.budget;
        let mut published = budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let status = published.status(&desired.config.spend_limits, now)?;
        let sender = &budget.status_watch.0;
        let previous = *sender.borrow();
        let events_cursor = published.ledger.newest_committed_cursor();
        if published.last_status.as_deref() != Some(&status)
            || previous.events_cursor != events_cursor
        {
            let status_revision =
                revision_clock(now).max(previous.status_revision.saturating_add(1));
            let status = Arc::new(status);
            published.last_status = Some(Arc::clone(&status));
            sender.send_replace(BudgetNotice {
                status_revision,
                events_cursor,
            });
            return Ok((status_revision, status));
        }
        Ok((
            previous.status_revision,
            published.last_status.as_ref().unwrap().clone(),
        ))
    }
}

impl Published {
    fn status(&self, settings: &SpendLimits, now: i64) -> Result<StatusBody, String> {
        let periods = self
            .totals
            .as_ref()
            .map(|totals| totals.periods)
            .or_else(|| BudgetPeriods::at(now, self.zone.zone()))
            .ok_or("could not resolve spend limit periods")?;
        let reservations = self
            .ledger
            .holds
            .reservations(&self.matched, periods, now)?;
        let empty = BTreeMap::new();
        let priced = self.totals.as_ref().map_or(&empty, |totals| &totals.scopes);
        let month_scopes = priced
            .iter()
            .filter(|(_, amounts)| amounts.month_nanos != 0)
            .map(|(scope, _)| scope.clone());
        let mut scopes: BTreeSet<_> = month_scopes.chain(reservations.keys().cloned()).collect();
        for (configured, scope) in [
            (&settings.alfonso, Scope::Alfonso as fn(String) -> Scope),
            (&settings.project, Scope::Project),
            (&settings.sign_in, Scope::SignIn),
        ] {
            scopes.extend(
                configured
                    .iter()
                    .filter(|(_, limits)| limits.day.is_some() || limits.month.is_some())
                    .map(|(id, _)| scope(id.clone())),
            );
        }

        let row = |key: &Scope, caps: Option<&PeriodLimits>, default| {
            let caps = caps.map(EffectiveLimits::from).unwrap_or_default();
            RowSpend {
                ledger: &self.ledger,
                periods,
                priced: priced.get(key).copied().unwrap_or_default(),
                reserved: reservations.get(key).copied().unwrap_or_default(),
            }
            .row(key, caps, default)
        };
        let alfonso_default = EffectiveLimits::from(&settings.alfonso_default);
        let mut status = StatusBody {
            time_zone: self.zone.zone().name(),
            at_limit: settings.at_limit,
            overall: row(&Scope::Overall, Some(&settings.overall), None),
            alfonso_default,
            alfonso: BTreeMap::new(),
            project: BTreeMap::new(),
            sign_in: BTreeMap::new(),
            unresolved_unmatched_metered_calls: self.unresolved_unmatched_metered_calls,
            mirror_lag_ms: self.ledger.mirror_lag_ms(now),
        };
        for key in scopes {
            match &key {
                Scope::Overall => {}
                Scope::Alfonso(id) => {
                    status.alfonso.insert(
                        id.clone(),
                        row(&key, settings.alfonso.get(id), Some(alfonso_default)),
                    );
                }
                Scope::Project(id) => {
                    status
                        .project
                        .insert(id.clone(), row(&key, settings.project.get(id), None));
                }
                Scope::SignIn(id) => {
                    status
                        .sign_in
                        .insert(id.clone(), row(&key, settings.sign_in.get(id), None));
                }
            }
        }
        Ok(status)
    }
}

struct RowSpend<'a> {
    ledger: &'a BudgetLedger,
    periods: BudgetPeriods,
    priced: PricedSpend,
    reserved: ReservedSpend,
}

impl RowSpend<'_> {
    fn row(
        &self,
        key: &Scope,
        caps: EffectiveLimits,
        default: Option<EffectiveLimits>,
    ) -> StatusRow {
        let (scope, id) = match key {
            Scope::Overall => (WireScope::Overall, None),
            Scope::Alfonso(id) => (WireScope::Alfonso, Some(id)),
            Scope::Project(id) => (WireScope::Project, Some(id)),
            Scope::SignIn(id) => (WireScope::SignIn, Some(id)),
        };
        let period_status =
            |(kind, resets_at_ms), priced: i128, reserved: ReservationAmounts, cap, fallback| {
                let source = default.map(|_| match (cap, fallback) {
                    (Some(_), _) => LimitSource::Override,
                    (None, Some(_)) => LimitSource::Default,
                    (None, None) => LimitSource::None,
                });
                let limit_nanos = cap.or(fallback);
                let reached = limit_nanos.is_some_and(|cap| {
                    let counted = priced
                        .checked_add(reserved.held_nanos)
                        .and_then(|amount| amount.checked_add(reserved.estimated_nanos))
                        .and_then(wire_amount)
                        .unwrap_or(MAX_NANOS);
                    let mut limit = SpendLimit::new(
                        scope.clone(),
                        kind,
                        cap,
                        counted,
                        u64::try_from(resets_at_ms).unwrap_or(0),
                    );
                    if let Some(id) = id {
                        limit = limit.with_id(id);
                    }
                    self.ledger.limit_reached(&limit, self.periods)
                });
                PeriodStatus {
                    priced_nanos: wire_amount(priced).unwrap_or(MAX_NANOS),
                    held_nanos: wire_amount(reserved.held_nanos).unwrap_or(MAX_NANOS),
                    estimated_nanos: wire_amount(reserved.estimated_nanos).unwrap_or(MAX_NANOS),
                    limit_nanos,
                    resets_at_ms,
                    reached,
                    source,
                }
            };
        StatusRow {
            day: period_status(
                (Period::Day, self.periods.day.resets_at_ms),
                self.priced.day_nanos,
                self.reserved.day,
                caps.day_nanos,
                default.and_then(|limits| limits.day_nanos),
            ),
            month: period_status(
                (Period::Month, self.periods.month.resets_at_ms),
                self.priced.month_nanos,
                self.reserved.month,
                caps.month_nanos,
                default.and_then(|limits| limits.month_nanos),
            ),
        }
    }
}
