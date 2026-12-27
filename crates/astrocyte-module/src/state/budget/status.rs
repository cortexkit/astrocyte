use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;

use astrocyte_core::budget_totals::Scope;
use astrocyte_core::paid_extras::{PaidExtras, PaidExtrasSum};
use cortexkit_role_budget::{Period, Scope as WireScope, SpendLimit, MAX_NANOS};
use serde::Serialize;
use serde_json::Value;
use subc_protocol::MachineId;
use tokio::sync::watch;

use super::fleet::{configured_scopes, ComputerStatus, FleetTotals, LocalSpend, Spend, WideSpend};
use super::paid_extras::{LocalExtra, LocalPaidExtras};
use super::unknown_payer::{MonthPayers, UnknownPayer};
use super::{admission::wire_amount, now_ms, BudgetLedger, BudgetPeriods, Published, SharedState};
use crate::config::{AtLimit, PeriodLimits, SpendLimits, WhenUnreachable};

mod screen;

#[derive(Clone, Copy)]
pub(crate) struct BudgetNotice {
    pub status_revision: u64,
    pub events_cursor: i64,
}

pub(super) struct StatusWatch(watch::Sender<BudgetNotice>);

pub(super) type PaidExtrasOverflows = BTreeSet<(Scope, &'static str, i64)>;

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
    #[serde(flatten)]
    common: CommonStatus,
    #[serde(flatten)]
    budgets: BudgetDetails,
    alfonso: BTreeMap<String, StatusRow>,
    project: BTreeMap<String, StatusRow>,
    sign_in: BTreeMap<String, StatusRow>,
}

#[derive(PartialEq, Eq, Serialize)]
struct CommonStatus {
    time_zone: &'static str,
    synced_at_ms: Option<i64>,
    computers: Vec<ComputerStatus>,
    overall: StatusRow,
    unresolved_unmatched_metered_calls: i64,
    /// Left out at zero, so replies without such requests are unchanged.
    #[serde(skip_serializing_if = "Option::is_none")]
    unknown_cost_requests: Option<NonZeroUsize>,
    /// Left out when empty, which also covers the time before anything can be
    /// said about a key's payer.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    unknown_payer: Vec<UnknownPayer>,
    mirror_lag_ms: i64,
}

#[derive(PartialEq, Eq, Serialize)]
struct BudgetDetails {
    at_limit: AtLimit,
    when_unreachable: WhenUnreachable,
    alfonso_default: EffectiveLimits,
    // Always present, even with no rules, so the phone can tell a Tracker
    // with no media rules apart from one without media support.
    media: Vec<Value>,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    allowance: Option<super::allowance::Summary>,
}

#[derive(PartialEq, Eq, Serialize)]
struct PeriodStatus {
    #[serde(flatten)]
    amounts: PeriodAmounts,
    by_computer: BTreeMap<MachineId, ComputerSpend>,
}

#[derive(PartialEq, Eq, Serialize)]
struct PeriodAmounts {
    #[serde(flatten)]
    totals: Spend,
    #[serde(skip_serializing_if = "Option::is_none")]
    paid_extras: Option<PaidExtras>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_nanos: Option<u64>,
    resets_at_ms: i64,
    reached: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    source: Option<LimitSource>,
}

#[derive(PartialEq, Eq, Serialize)]
struct ComputerSpend {
    #[serde(flatten)]
    spend: Spend,
    #[serde(skip_serializing_if = "Option::is_none")]
    paid_extras: Option<PaidExtras>,
}

#[derive(PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum LimitSource {
    Override,
    Default,
    None,
}

impl SharedState {
    pub(crate) fn read_media_check(
        &self,
        agent: String,
        project: Option<String>,
        now: i64,
    ) -> Result<Value, String> {
        use super::media;
        use astrocyte_core::budget_holds::HoldOwner;
        use serde_json::json;

        let workspace = self.media_workspace(project.as_deref(), now)?;
        let owner = HoldOwner {
            agent_id: Some(agent.clone()),
            project_id: project.clone(),
            credential_id: None,
        };
        let desired = self
            .0
            .desired
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let published = self
            .0
            .budget
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let settings = &desired.config.spend_limits;
        let periods = BudgetPeriods::at(now, published.zone.zone())
            .ok_or("could not resolve spend limit periods")?;
        let mut decisions = serde_json::Map::new();
        for kind in media::KINDS.map(media::kind_name) {
            let rules = media::matching(&settings.media, &owner, workspace.as_deref(), kind);
            let deciding = rules.first();
            let limits = rules
                .iter()
                .filter(|rule| matches!(rule.mode, crate::config::MediaRuleMode::Limit(_)))
                .map(|rule| {
                    let row = published.media_row(rule, periods, now)?;
                    let mut value = json!(row);
                    value["remaining_nanos"] = json!(row.remaining());
                    Ok(value)
                })
                .collect::<Result<Vec<_>, String>>()?;
            let mut decision = json!({"limits": limits, "mode": "ask"});
            if let Some(rule) = deciding {
                decision["rule_id"] = json!(rule.id);
                if matches!(rule.mode, crate::config::MediaRuleMode::Limit(_)) {
                    decision["mode"] = json!("limit");
                }
            } else {
                decision["default"] = json!(true);
            }
            decisions.insert(kind.into(), decision);
        }

        let reservations = published
            .ledger
            .holds
            .reservations(&published.matched, periods, now)?;
        let local = LocalSpend {
            totals: published.totals.as_deref(),
            reservations: &reservations,
            periods,
        };
        let mut rows = RowSpend {
            local: &local,
            paid_extras: None,
            ledger: &published.ledger,
            fleet: &published.fleet,
            now,
        };
        let alfonso = rows.row(
            &Scope::Alfonso(agent.clone()),
            settings
                .alfonso
                .get(&agent)
                .map(EffectiveLimits::from)
                .unwrap_or_default(),
            Some(EffectiveLimits::from(&settings.alfonso_default)),
        );
        let overall = rows.row(
            &Scope::Overall,
            EffectiveLimits::from(&settings.overall),
            None,
        );
        let mut ordinary = Vec::new();
        let mut add = |scope: &str, id: Option<&str>, row: StatusRow| {
            for (period, row) in [("day", row.day), ("month", row.month)] {
                if let Some(cap) = row.amounts.limit_nanos {
                    // A past refusal keeps `reached` true even after the
                    // reservation that caused it has ended. Only current
                    // amounts reduce the balance available for another job.
                    let remaining = cap.saturating_sub(
                        wire_amount(row.amounts.totals.counted()).unwrap_or(MAX_NANOS),
                    );
                    let mut value = json!(row);
                    value["period"] = json!(period);
                    value["scope"] = json!(scope);
                    if let Some(id) = id {
                        value["id"] = json!(id);
                    }
                    value["remaining_nanos"] = json!(remaining);
                    ordinary.push(value);
                }
            }
        };
        add("alfonso", Some(&agent), alfonso);
        if let Some(project) = &project {
            let caps = settings
                .project
                .get(project)
                .map(EffectiveLimits::from)
                .unwrap_or_default();
            add(
                "project",
                Some(project),
                rows.row(&Scope::Project(project.clone()), caps, None),
            );
        }
        add("overall", None, overall);
        let mut reply = json!({"media": decisions, "ordinary_limits": ordinary});
        if let Some(workspace) = workspace {
            reply["workspace_id"] = json!(workspace);
        }
        Ok(reply)
    }

    pub(crate) fn read_budget_status(&self, now: i64) -> Result<Value, String> {
        let (status_revision, body) = self.refresh_budget_status(now)?;
        status_reply(status_revision, body.as_ref())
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

    #[cfg(test)]
    pub(in crate::state::budget) fn reset_budget_watch_clock_for_test(&self) {
        self.0.budget.status_watch.0.send_replace(BudgetNotice {
            status_revision: 0,
            events_cursor: 0,
        });
    }

    fn refresh_budget_status(&self, now: i64) -> Result<(u64, Arc<StatusBody>), String> {
        let unknown_payers = self.unknown_payers(now);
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
        let status = published.status(&desired.config.spend_limits, unknown_payers, now)?;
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

fn status_reply(status_revision: u64, status: impl Serialize) -> Result<Value, String> {
    #[derive(Serialize)]
    struct Reply<T> {
        status_revision: u64,
        #[serde(flatten)]
        status: T,
    }
    serde_json::to_value(Reply {
        status_revision,
        status,
    })
    .map_err(|error| error.to_string())
}

impl Published {
    fn status(
        &mut self,
        settings: &SpendLimits,
        unknown_payers: Option<MonthPayers>,
        now: i64,
    ) -> Result<StatusBody, String> {
        let time_zone = self.zone.zone().name();
        let periods = BudgetPeriods::at(now, self.zone.zone())
            .ok_or("could not resolve spend limit periods")?;
        let reservations = self
            .ledger
            .holds
            .reservations(&self.matched, periods, now)?;
        let local = LocalSpend {
            totals: self.totals.as_deref(),
            reservations: &reservations,
            periods,
        };
        let mut scopes: BTreeSet<_> = local
            .scopes()
            .filter(|scope| {
                reservations.contains_key(*scope) || local.month(scope) != WideSpend::default()
            })
            .chain(self.fleet.scopes(periods))
            .cloned()
            .collect();
        configured_scopes(settings, &mut scopes);

        let mut overflows = PaidExtrasOverflows::new();
        let mut row = |key: &Scope, caps: Option<&PeriodLimits>, default| {
            let caps = caps.map(EffectiveLimits::from).unwrap_or_default();
            RowSpend {
                ledger: &self.ledger,
                local: &local,
                paid_extras: Some(StatusPaidExtras {
                    local: &self.paid_extras,
                    overflows: &mut overflows,
                }),
                fleet: &self.fleet,
                now,
            }
            .row(key, caps, default)
        };
        let alfonso_default = EffectiveLimits::from(&settings.alfonso_default);
        let mut status = StatusBody {
            common: CommonStatus {
                time_zone,
                synced_at_ms: self.fleet.synced_at_ms(),
                computers: self
                    .fleet
                    .computers(settings, time_zone, periods, now)
                    .collect(),
                overall: row(&Scope::Overall, Some(&settings.overall), None),
                unresolved_unmatched_metered_calls: self.unresolved_unmatched_metered_calls,
                unknown_cost_requests: NonZeroUsize::new(self.ledger.holds.unknown_cost_requests(
                    &self.matched,
                    periods.month,
                    now,
                )),
                // A count from before a new month or another time zone says nothing
                // about the month shown here.
                unknown_payer: unknown_payers
                    .filter(|counted| counted.month == periods.month)
                    .map(|counted| counted.payers)
                    .unwrap_or_default(),
                mirror_lag_ms: self.ledger.mirror_lag_ms(now),
            },
            budgets: BudgetDetails {
                at_limit: settings.at_limit,
                when_unreachable: settings.when_unreachable,
                alfonso_default,
                media: settings
                    .media
                    .iter()
                    .map(|rule| {
                        self.media_row(rule, periods, now)
                            .map(|row| row.as_status())
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            },
            alfonso: BTreeMap::new(),
            project: BTreeMap::new(),
            sign_in: BTreeMap::new(),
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
                    let mut row = row(&key, settings.sign_in.get(id), None);
                    if self
                        .totals
                        .as_ref()
                        .is_some_and(|totals| totals.periods.month == periods.month)
                    {
                        row.allowance = self.allowances.summary(id);
                    }
                    status.sign_in.insert(id.clone(), row);
                }
            }
        }
        for (scope, period, _) in overflows.difference(&self.merged_paid_extras_overflows) {
            tracing::warn!(
                ?scope,
                period,
                "Fleet paid extras exceed the spend limit display range"
            );
        }
        self.merged_paid_extras_overflows = overflows;
        Ok(status)
    }
}

struct RowSpend<'a> {
    ledger: &'a BudgetLedger,
    local: &'a LocalSpend<'a>,
    paid_extras: Option<StatusPaidExtras<'a>>,
    fleet: &'a FleetTotals,
    now: i64,
}

struct StatusPaidExtras<'a> {
    local: &'a LocalPaidExtras,
    overflows: &'a mut PaidExtrasOverflows,
}

impl RowSpend<'_> {
    fn row(
        &mut self,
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
        let periods = self.local.periods;
        let mut period_status = |(kind, resets_at_ms), local: WideSpend, cap, fallback| {
            let mut totals = local.as_status();
            let local_extra = self
                .paid_extras
                .as_ref()
                .map(|extras| extras.local.get(key, &kind, periods));
            let paid_extras = local_extra.and_then(LocalExtra::reported);
            let merge = local_extra.is_some_and(|extra| extra != LocalExtra::OutOfRange);
            let mut merged =
                merge.then(|| paid_extras.map_or_else(PaidExtrasSum::default, Into::into));
            let mut by_computer = BTreeMap::new();
            if let Some(own) = self.fleet.own() {
                by_computer.insert(
                    own.clone(),
                    ComputerSpend {
                        spend: totals,
                        paid_extras,
                    },
                );
            }
            for (computer, spend, peer_extra) in
                self.fleet.contributions(key, &kind, periods, self.now)
            {
                totals = totals.add(spend);
                let paid_extras = peer_extra.filter(|_| self.paid_extras.is_some());
                if let Some(extras) = paid_extras {
                    merged = merged
                        .and_then(|mut sum| sum.checked_add(extras.into()).ok().map(|()| sum));
                }
                by_computer.insert(computer.clone(), ComputerSpend { spend, paid_extras });
            }
            let paid_extras = match merged
                .filter(|sum| wire_amount(sum.nanos).is_some())
                .and_then(|sum| sum.finish().ok())
            {
                Some(reported) => reported,
                None if merge => {
                    if let Some(extras) = &mut self.paid_extras {
                        let (period, start) = match kind {
                            Period::Day => ("day", periods.day.start_ms),
                            Period::Month => ("month", periods.month.start_ms),
                            _ => unreachable!("status renders only day and month"),
                        };
                        extras.overflows.insert((key.clone(), period, start));
                    }
                    None
                }
                None => None,
            };
            let source = default.map(|_| match (cap, fallback) {
                (Some(_), _) => LimitSource::Override,
                (None, Some(_)) => LimitSource::Default,
                (None, None) => LimitSource::None,
            });
            let limit_nanos = cap.or(fallback);
            let reached = limit_nanos.is_some_and(|cap| {
                let counted = wire_amount(totals.counted()).unwrap_or(MAX_NANOS);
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
                self.ledger.limit_reached(&limit, periods)
            });
            PeriodStatus {
                amounts: PeriodAmounts {
                    totals,
                    paid_extras,
                    limit_nanos,
                    resets_at_ms,
                    reached,
                    source,
                },
                by_computer,
            }
        };
        StatusRow {
            allowance: None,
            day: period_status(
                (Period::Day, periods.day.resets_at_ms),
                self.local.day(key),
                caps.day_nanos,
                default.and_then(|limits| limits.day_nanos),
            ),
            month: period_status(
                (Period::Month, periods.month.resets_at_ms),
                self.local.month(key),
                caps.month_nanos,
                default.and_then(|limits| limits.month_nanos),
            ),
        }
    }
}
