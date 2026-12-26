use std::collections::BTreeMap;

use astrocyte_core::budget_holds::{
    store::{BudgetCard, CardContext, MediaCharge},
    HoldOwner, MediaDetails, RequestTerms,
};
use cortexkit_role_budget::{Covers, MediaPeriod, MediaRule as WireRule, MediaScope, MAX_NANOS};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use subc_protocol::MachineId;

use super::fleet::{MediaSpend, Spend as FleetSpend, WideSpend};
use super::{
    admission::{wire_amount, Ask},
    BudgetPeriods, Published, SharedState,
};
use crate::config::{MediaAllowance, MediaRule, MediaRuleKind, MediaRuleMode, MediaRuleScope};

pub(super) fn is_alfonso_card(card: &BudgetCard) -> bool {
    card.media_context
        .as_ref()
        .and_then(|context| context.terms.alfonso_kind())
        .is_some()
}

/// An amount of a saved crossed limit. `None` when the saved row is damaged: a
/// missing amount isn't zero, and an approval must not show one it doesn't know.
pub(super) fn saved_limit_amount(limit: &Value, member: &str) -> Option<i64> {
    limit[member].as_i64().filter(|nanos| *nanos >= 0)
}

pub(super) fn saved_card_media(
    card: &BudgetCard,
) -> Result<Option<(&CardContext, &MediaDetails)>, &'static str> {
    let valid_amount = |amount| u64::try_from(amount).is_ok_and(|amount| amount <= MAX_NANOS);
    if !valid_amount(card.estimated_nanos)
        || !valid_amount(card.counted_nanos)
        || card
            .held_nanos
            .is_some_and(|held| u64::try_from(card.counted_nanos).is_ok_and(|spent| held > spent))
    {
        return Err("Saved budget card has an invalid amount.");
    }
    let damaged = |limits: &[Value], members: [&str; 2]| {
        limits.iter().any(|limit| {
            members
                .iter()
                .any(|member| saved_limit_amount(limit, member).is_none())
        })
    };
    if damaged(&card.further_limits, ["limit_nanos", "spent_nanos"]) {
        return Err("Saved budget card has a limit without its amounts.");
    }
    let Some(context) = &card.media_context else {
        return Ok(None);
    };
    let terms = &context.terms;
    let valid_cost = match terms.est_cost_nanos {
        Some(estimate) => {
            estimate <= MAX_NANOS
                && terms
                    .max_cost_nanos
                    .is_none_or(|max| (estimate..=MAX_NANOS).contains(&max))
        }
        None => terms.media.is_none() && terms.max_cost_nanos.is_none(),
    };
    if !valid_cost
        || terms.est_covers.is_some()
            && (!terms.covers_run()
                || terms.is_unpriced()
                || terms.media.is_some()
                || card.hold_id.is_some())
    {
        return Err("Saved budget card has an invalid request cost.");
    }
    if [&context.crossed_media, &context.crossed_ordinary]
        .into_iter()
        .any(|limits| damaged(limits, ["limit_nanos", "remaining_nanos"]))
    {
        return Err("Saved budget card has a limit without its amounts.");
    }
    // Ordinary cards may save request costs too, but only Fonso media cards save rule or crossing details.
    let has_approval_context = context.rule.is_some()
        || context.rule_id.is_some()
        || !context.crossed_media.is_empty()
        || !context.crossed_ordinary.is_empty();
    match &terms.media {
        Some(media) if media.usage == "alfonso" && has_approval_context => {
            Ok(Some((context, media)))
        }
        Some(media) if media.usage == "alfonso" => Err("Saved Fonso media card has no limit."),
        _ if has_approval_context => Err("Saved Fonso media card has no Fonso media details."),
        _ => Ok(None),
    }
}

pub(super) fn request_terms(request: &Ask) -> Option<RequestTerms> {
    let keep = request.media.is_some()
        || request.max_cost_nanos.is_some()
        || request.estimate.is_none()
        || request.est_covers.is_some();
    keep.then(|| RequestTerms {
        media: request.media.as_ref().map(|media| MediaDetails {
            kind: media.kind.as_str().to_owned(),
            usage: media.media_use.as_str().to_owned(),
            provider: media.provider.clone(),
            model: media.model.clone(),
            output: media.output.clone(),
        }),
        est_cost_nanos: request.estimate,
        max_cost_nanos: request.max_cost_nanos,
        workspace_id: None,
        est_covers: request
            .est_covers
            .as_ref()
            .map(|value| value.as_str().to_owned()),
    })
}

pub(super) fn changed_coverage(
    stored: Option<&RequestTerms>,
    retry: Option<&RequestTerms>,
) -> bool {
    let stored = stored.and_then(|terms| terms.est_covers.as_deref());
    let retry = retry.and_then(|terms| terms.est_covers.as_deref());
    stored != retry
}

/// A pre-media grant has no recorded media or maximum. Only media-aware retries
/// pin the estimate; other senders retain the ordinary hold retry semantics.
/// So an ordinary spender that has since lost the price gets its hold back, but
/// a request first asked without a price can't gain one.
pub(super) fn differing_terms(
    stored: Option<&RequestTerms>,
    retry: Option<&RequestTerms>,
    stored_estimate: Option<u64>,
    retry_estimate: Option<u64>,
) -> Option<&'static str> {
    if stored.is_none() && (retry.is_none() || retry_estimate.is_none()) {
        return None;
    }
    if stored.is_some_and(RequestTerms::is_unpriced) && retry_estimate.is_some() {
        return Some("est_cost_nanos");
    }
    if stored.and_then(|terms| terms.media.as_ref()) != retry.and_then(|terms| terms.media.as_ref())
    {
        return Some("media");
    }
    if stored.map_or(stored_estimate, |terms| terms.est_cost_nanos) != retry_estimate {
        return Some("est_cost_nanos");
    }
    if stored.and_then(|terms| terms.max_cost_nanos) != retry.and_then(|terms| terms.max_cost_nanos)
    {
        return Some("max_cost_nanos");
    }
    None
}

impl SharedState {
    pub(super) fn media_workspace(
        &self,
        project: Option<&str>,
        now: i64,
    ) -> Result<Option<String>, String> {
        match project {
            None => Ok(None),
            Some(project) => self.with_budget_reader(|conn| {
                astrocyte_core::attribution::Resolver::default().workspace(
                    conn,
                    Some(project),
                    Some(now),
                )
            }),
        }
    }
}

pub(super) const KINDS: [MediaRuleKind; 5] = [
    MediaRuleKind::Image,
    MediaRuleKind::Video,
    MediaRuleKind::Speech,
    MediaRuleKind::Transcription,
    MediaRuleKind::Music,
];

pub(super) fn kind_name(kind: MediaRuleKind) -> &'static str {
    match kind {
        MediaRuleKind::All => "media",
        MediaRuleKind::Image => "image",
        MediaRuleKind::Video => "video",
        MediaRuleKind::Speech => "speech",
        MediaRuleKind::Transcription => "transcription",
        MediaRuleKind::Music => "music",
    }
}

fn scope_wire(scope: &MediaRuleScope) -> (MediaScope, Option<&str>) {
    match scope {
        MediaRuleScope::Alfonso(id) => (MediaScope::Alfonso, Some(id)),
        MediaRuleScope::Project(id) => (MediaScope::Project, Some(id)),
        MediaRuleScope::Workspace(id) => (MediaScope::Workspace, Some(id)),
        MediaRuleScope::Overall(_) => (MediaScope::Overall, None),
    }
}

fn applies(scope: &MediaRuleScope, owner: &HoldOwner, workspace: Option<&str>) -> bool {
    match scope {
        MediaRuleScope::Alfonso(id) => owner.agent_id.as_ref() == Some(id),
        MediaRuleScope::Project(id) => owner.project_id.as_ref() == Some(id),
        MediaRuleScope::Workspace(id) => workspace == Some(id.as_str()),
        MediaRuleScope::Overall(_) => true,
    }
}

pub(super) fn matching<'a>(
    rules: &'a [MediaRule],
    owner: &HoldOwner,
    workspace: Option<&str>,
    kind: &str,
) -> Vec<&'a MediaRule> {
    let mut matched: Vec<_> = rules
        .iter()
        .filter(|rule| {
            (rule.kind == MediaRuleKind::All || kind_name(rule.kind) == kind)
                && applies(&rule.scope, owner, workspace)
        })
        .collect();
    matched.sort_by_key(|rule| {
        let scope = match rule.scope {
            MediaRuleScope::Alfonso(_) => 0,
            MediaRuleScope::Project(_) => 1,
            MediaRuleScope::Workspace(_) => 2,
            MediaRuleScope::Overall(_) => 3,
        };
        (scope, rule.kind == MediaRuleKind::All)
    });
    matched
}

/// Cumulative priced spend by scope, kind and event date. An amount or start-date
/// edit can reuse this snapshot rather than waiting for reconciliation.
#[derive(Default)]
pub(super) struct Prices(BTreeMap<(MediaRuleScope, &'static str), Vec<(i64, i128)>>);

impl From<Vec<MediaCharge>> for Prices {
    fn from(mut charges: Vec<MediaCharge>) -> Self {
        let mut prices = Self::default();
        charges.sort_unstable_by_key(|charge| charge.at_ms);
        for charge in charges {
            let Some(kind) = KINDS
                .into_iter()
                .map(kind_name)
                .find(|kind| *kind == charge.kind)
            else {
                continue;
            };
            let scopes = [
                Some(MediaRuleScope::Overall(true)),
                charge.agent_id.map(MediaRuleScope::Alfonso),
                charge.project_id.map(MediaRuleScope::Project),
                charge.workspace_id.map(MediaRuleScope::Workspace),
            ];
            for scope in scopes.into_iter().flatten() {
                let points = prices.0.entry((scope, kind)).or_default();
                let prior = points.last().map_or(0, |(_, sum)| *sum);
                points.push((charge.at_ms, prior.saturating_add(charge.nanos)));
            }
        }
        prices
    }
}

impl Prices {
    fn sum(&self, rule: &MediaRule, period: &Window) -> i128 {
        KINDS
            .into_iter()
            .filter(|kind| rule.kind == MediaRuleKind::All || rule.kind == *kind)
            .filter_map(|kind| self.0.get(&(rule.scope.clone(), kind_name(kind))))
            .map(|points| {
                let before = |bound| {
                    points
                        .partition_point(|(at, _)| *at < bound)
                        .checked_sub(1)
                        .map_or(0, |index| points[index].1)
                };
                let through = period
                    .end
                    .map_or_else(|| points.last().map_or(0, |point| point.1), before);
                through.saturating_sub(before(period.start))
            })
            .fold(0, i128::saturating_add)
    }
}

struct Window {
    period: MediaPeriod,
    start: i64,
    end: Option<i64>,
}

impl Window {
    fn new(allowance: &MediaAllowance, periods: BudgetPeriods) -> Self {
        match allowance {
            MediaAllowance::Day { .. } => Self {
                period: MediaPeriod::Day,
                start: periods.day.start_ms,
                end: Some(periods.day.resets_at_ms),
            },
            MediaAllowance::Month { .. } => Self {
                period: MediaPeriod::Month,
                start: periods.month.start_ms,
                end: Some(periods.month.resets_at_ms),
            },
            MediaAllowance::Once { since_ms, .. } => Self::once(*since_ms),
        }
    }

    fn once(since_ms: i64) -> Self {
        Self {
            period: MediaPeriod::Once,
            start: since_ms,
            end: None,
        }
    }

    fn contains(&self, at: i64) -> bool {
        at >= self.start && self.end.is_none_or(|end| at < end)
    }

    fn rule_digest(&self, rule: &MediaRule) -> String {
        // Encode scope, kind and period in a fixed order, using the same names as the wire.
        // A one-off start is part of the rule; the amount and calendar start are not.
        let since_ms = self.end.is_none().then_some(self.start);
        let bytes = serde_json::to_vec(&(&rule.scope, rule.kind, &self.period, since_ms))
            .expect("media rule identity serializes to JSON");
        format!("{:x}", Sha256::digest(bytes))
    }
}

pub(super) fn matches_once(rule: &MediaRule, row: &MediaSpend) -> bool {
    let MediaRuleMode::Limit(MediaAllowance::Once { since_ms, .. }) = &rule.mode else {
        return false;
    };
    row.rule_id == rule.id
        && row.window_start_ms == *since_ms
        && row.rule_digest == Window::once(*since_ms).rule_digest(rule)
}

pub(super) fn ask_rule(rule: Option<&MediaRule>) -> WireRule {
    let Some(rule) = rule else {
        return WireRule::new_ask(MediaScope::Overall, Covers::Media).with_default();
    };
    let (scope, id) = scope_wire(&rule.scope);
    let mut wire = WireRule::new_ask(scope, Covers::from(kind_name(rule.kind).to_owned()));
    wire.id = id.map(str::to_owned);
    wire
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub(super) struct RuleStatus<'a> {
    pub rule_id: &'a str,
    #[serde(flatten)]
    pub rule: WireRule,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    spend: Option<Spend>,
    // One-off allowances count spend from a saved start. Status surfaces that
    // start so an editor can confirm a new start was applied; a new charge
    // also moves the revision, so the revision alone does not prove it.
    // Day and month rows reset on schedule and ask rows carry no spend,
    // so they omit this member. Verdict rules and card scopes never carry it.
    #[serde(skip_serializing_if = "Option::is_none")]
    since_ms: Option<i64>,
    #[serde(skip)]
    by_computer: Option<BTreeMap<MachineId, FleetSpend>>,
}

#[derive(Clone, PartialEq, Eq, Serialize)]
struct Spend {
    priced_nanos: u64,
    held_nanos: u64,
    estimated_nanos: u64,
    reached: bool,
}

impl RuleStatus<'_> {
    pub(super) fn as_status(&self) -> Value {
        let mut row = serde_json::json!(self);
        if let Some(by_computer) = &self.by_computer {
            row["by_computer"] = serde_json::json!(by_computer);
        }
        row
    }

    pub(super) fn remaining(&self) -> u64 {
        self.rule
            .limit_nanos
            .unwrap_or_default()
            .saturating_sub(self.rule.spent_nanos.unwrap_or_default())
    }

    pub(super) fn crosses(&self, reservation: i128) -> bool {
        reservation > i128::from(self.remaining())
            || self
                .rule
                .spent_nanos
                .zip(self.rule.limit_nanos)
                .is_some_and(|(spent, limit)| spent > limit)
    }
}

impl Published {
    pub(super) fn local_media_record(
        &self,
        rules: &[MediaRule],
        periods: BudgetPeriods,
        now: i64,
    ) -> Result<Vec<MediaSpend>, String> {
        rules
            .iter()
            .filter_map(|rule| {
                let MediaRuleMode::Limit(allowance) = &rule.mode else {
                    return None;
                };
                let window = Window::new(allowance, periods);
                Some(
                    self.local_media_spend(rule, &window, now)
                        .and_then(|spend| {
                            let spend = spend.to_wire()?;
                            Ok(MediaSpend {
                                rule_id: rule.id.clone(),
                                rule_digest: window.rule_digest(rule),
                                window_start_ms: window.start,
                                priced_nanos: spend.priced_nanos,
                                held_nanos: spend.held_nanos,
                                estimated_nanos: spend.estimated_nanos,
                            })
                        }),
                )
            })
            .collect()
    }

    fn local_media_spend(
        &self,
        rule: &MediaRule,
        window: &Window,
        now: i64,
    ) -> Result<WideSpend, String> {
        let (mut held, mut estimated) = (0_i128, 0_i128);
        for hold in self.ledger.holds.media_holds() {
            let Some(terms) = hold.placement_terms() else {
                continue;
            };
            if (rule.kind != MediaRuleKind::All
                && terms.alfonso_kind() != Some(kind_name(rule.kind)))
                || !applies(&rule.scope, hold.owner(), terms.workspace_id.as_deref())
            {
                continue;
            }
            let matched = self
                .matched
                .get(hold.request_id())
                .copied()
                .unwrap_or_default();
            if hold.is_open(now) {
                if window.end.is_some() || window.contains(hold.placed_at_ms()) {
                    held = held.saturating_add(hold.reservation(matched)?);
                }
            } else if matched
                .earliest_unresolved_ms
                .is_some_and(|at| window.contains(at))
            {
                estimated = estimated.saturating_add(hold.reservation(matched)?);
            }
        }
        Ok(WideSpend {
            priced_nanos: self.media_prices.sum(rule, window),
            held_nanos: held,
            estimated_nanos: estimated,
        })
    }

    pub(super) fn media_row<'a>(
        &self,
        rule: &'a MediaRule,
        periods: BudgetPeriods,
        now: i64,
    ) -> Result<RuleStatus<'a>, String> {
        let MediaRuleMode::Limit(allowance) = &rule.mode else {
            return Ok(RuleStatus {
                rule_id: &rule.id,
                rule: ask_rule(Some(rule)),
                spend: None,
                since_ms: None,
                by_computer: None,
            });
        };
        let window = Window::new(allowance, periods);
        let local = self.local_media_spend(rule, &window, now)?;
        let mut by_computer = BTreeMap::new();
        if let Some(own) = self.fleet.own() {
            by_computer.insert(own.clone(), local.as_status());
        }
        let digest = window.rule_digest(rule);
        let (mut priced, mut held, mut estimated) =
            (local.priced_nanos, local.held_nanos, local.estimated_nanos);
        for (computer, spend) in
            self.fleet
                .media_contributions(&rule.id, &digest, window.start, now)
        {
            priced = priced.saturating_add(i128::from(spend.priced_nanos));
            held = held.saturating_add(i128::from(spend.held_nanos));
            estimated = estimated.saturating_add(i128::from(spend.estimated_nanos));
            by_computer.insert(computer.clone(), spend);
        }
        let counted = priced.saturating_add(held).saturating_add(estimated);
        let limit_nanos = u64::try_from(allowance.amount().nanos()).unwrap_or_default();
        let cap = |nanos| wire_amount(nanos).unwrap_or(MAX_NANOS);
        let (scope, id) = scope_wire(&rule.scope);
        let mut wire = WireRule::new_limit(
            scope,
            Covers::from(kind_name(rule.kind).to_owned()),
            window.period,
            limit_nanos,
            cap(counted),
        );
        wire.id = id.map(str::to_owned);
        wire.resets_at_ms = window
            .end
            .map(|time| u64::try_from(time).unwrap_or_default());
        let since_ms = match allowance {
            MediaAllowance::Once { since_ms, .. } => Some(*since_ms),
            _ => None,
        };
        Ok(RuleStatus {
            rule_id: &rule.id,
            rule: wire,
            spend: Some(Spend {
                priced_nanos: cap(priced),
                held_nanos: cap(held),
                estimated_nanos: cap(estimated),
                reached: counted >= i128::from(limit_nanos),
            }),
            since_ms,
            by_computer: Some(by_computer),
        })
    }
}
