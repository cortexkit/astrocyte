//! Granted spend estimates, keyed by their placement request and increment ids.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

use crate::allowance::{LinkedCall, LinkedUsage};
use crate::budget_periods::{BudgetPeriods, PeriodBounds};
use crate::budget_totals::Scope;

mod placement;
pub mod store;
pub use placement::{
    valid_run_id, PlacementId, PlacementKind, PlacementTerms, PredecessorSummary, RunBinding,
    RunIdentity, RunSpender, SavedField, ROUTING_MODULE,
};

/// How long a hold stays open after its last grant if nothing else ends it.
pub const IDLE_MS: i64 = 30 * 60 * 1_000;
const RELEASE_GRACE_MS: i64 = 2 * 60 * 1_000;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HoldOwner {
    pub agent_id: Option<String>,
    pub project_id: Option<String>,
    pub credential_id: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Increment {
    pub request_id: String,
    pub estimated_nanos: i64,
    pub credential_id: Option<String>,
    pub granted_at_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct AllowanceGrant {
    pub unit: String,
    pub month_start_ms: i64,
    pub free_quantity: i128,
    /// Units already reserved by this run's placement, not a second reservation.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub reused_quantity: i128,
    pub original_estimate: u64,
}

fn is_zero(quantity: &i128) -> bool {
    *quantity == 0
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
struct HeldAllowanceGrant {
    grant: AllowanceGrant,
    epoch: i64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct MediaDetails {
    pub kind: String,
    #[serde(rename = "use")]
    pub usage: String,
    pub provider: String,
    pub model: String,
    pub output: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub struct RequestTerms {
    pub media: Option<MediaDetails>,
    /// Display only, saved on a media card and never copied to a grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_facts: Option<Box<serde_json::Value>>,
    /// `None` when the spender couldn't know the price. Its increment reserves
    /// zero, so this is the only record that the cost is unknown, not free.
    pub est_cost_nanos: Option<u64>,
    pub max_cost_nanos: Option<u64>,
    pub workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub est_covers: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stack_media: bool,
    #[serde(default, skip_serializing_if = "SavedField::is_absent")]
    pub placement: SavedField<PlacementTerms>,
    /// The run that AI Model Routing named for the hold it asked to place. A repeat
    /// is compared with it, also when no limit applied and so nothing bound the hold.
    #[serde(default, skip_serializing_if = "SavedField::is_absent")]
    pub placed_for: SavedField<RunIdentity>,
    #[serde(default, skip_serializing_if = "SavedField::is_absent")]
    pub run_binding: SavedField<RunBinding>,
    /// A price through this instant cannot be for the new step. Saved only
    /// on the grant, never on a pending question or the original placement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_after_ms: Option<i64>,
    /// Matched cost above all preceding estimates when this step was granted.
    /// Cumulative, not an amount to charge or a second reservation.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub prior_overrun_nanos: i128,
}

impl RequestTerms {
    pub fn alfonso_kind(&self) -> Option<&str> {
        self.media
            .as_ref()
            .and_then(|media| (media.usage == "alfonso").then_some(media.kind.as_str()))
    }

    pub fn is_unpriced(&self) -> bool {
        self.est_cost_nanos.is_none()
    }

    pub fn covers_run(&self) -> bool {
        self.est_covers.as_deref() == Some("run")
    }

    pub fn is_media(&self) -> bool {
        self.stack_media || self.media.is_some()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Hold {
    request_id: String,
    hold_id: String,
    incarnation: i64,
    predecessor_summary: PredecessorSummary,
    owner: HoldOwner,
    latest_credential_id: Option<String>,
    placed_at_ms: i64,
    last_granted_at_ms: i64,
    released_at_ms: Option<i64>,
    increments: BTreeMap<String, Increment>,
    request_terms: BTreeMap<String, RequestTerms>,
    allowance_grants: BTreeMap<String, HeldAllowanceGrant>,
    allowance_epoch: Option<i64>,
    /// Estimates of grants that ended unused and were asked for again. Nothing is
    /// reserved for them. But the call of such a grant can still be reported, and its
    /// price must not use up what the later grants reserve.
    lapsed_nanos: i64,
}

/// What an expired hold had granted to one request, taken out by
/// [`HoldIndex::take_lapsed`].
#[derive(Debug)]
pub struct Lapsed {
    request_id: String,
    /// The hold as it was.
    hold: Hold,
}

impl Hold {
    pub fn hold_id(&self) -> &str {
        &self.hold_id
    }

    pub fn request_id(&self) -> &str {
        &self.request_id
    }

    pub fn owner(&self) -> &HoldOwner {
        &self.owner
    }

    pub fn terms(&self, request_id: &str) -> Option<&RequestTerms> {
        self.request_terms.get(request_id)
    }

    pub fn placement_terms(&self) -> Option<&RequestTerms> {
        self.terms(self.request_id())
    }

    pub fn covers_run(&self) -> bool {
        self.placement_terms().is_some_and(RequestTerms::covers_run)
    }

    fn has_unpriced_request(&self) -> bool {
        self.request_terms.values().any(RequestTerms::is_unpriced)
    }

    /// `None` for an unknown request, or one asked for without an estimate.
    pub fn original_estimate(&self, request_id: &str) -> Option<u64> {
        if self
            .terms(request_id)
            .is_some_and(RequestTerms::is_unpriced)
        {
            return None;
        }
        if let Some(grant) = self.allowance_grants.get(request_id) {
            return Some(grant.grant.original_estimate);
        }
        self.increments
            .get(request_id)
            .and_then(|grant| grant.estimated_nanos.try_into().ok())
    }

    pub fn placed_at_ms(&self) -> i64 {
        self.placed_at_ms
    }

    pub fn has_attribution_evidence(&self) -> bool {
        !self.attribution_summary().is_empty()
    }

    pub fn link_owner(&self) -> HoldOwner {
        HoldOwner {
            credential_id: self.latest_credential_id.clone(),
            ..self.owner.clone()
        }
    }

    pub fn sign_ins(&self) -> BTreeSet<&str> {
        self.increments
            .values()
            .filter_map(|increment| increment.credential_id.as_deref())
            .collect()
    }

    pub fn increment_credential(&self, request_id: &str) -> Option<&str> {
        self.increments.get(request_id)?.credential_id.as_deref()
    }

    pub fn deadline_ms(&self) -> i64 {
        let idle = self.last_granted_at_ms.saturating_add(IDLE_MS);
        self.released_at_ms.map_or(idle, |release| {
            idle.min(release.saturating_add(RELEASE_GRACE_MS))
        })
    }

    pub fn is_open(&self, now: i64) -> bool {
        now < self.deadline_ms()
    }

    pub fn is_released(&self) -> bool {
        self.released_at_ms.is_some()
    }

    pub fn released_at_ms(&self) -> Option<i64> {
        self.released_at_ms
    }

    pub fn reservation(&self, matched: MatchedSpend) -> Result<i128, String> {
        self.reservation_after(matched, 0)
    }

    /// Capture the ordering once under the same lock as the limit check.
    /// A known bill precedes this grant even if their clocks tie or went
    /// backwards. A stream can have one final bill dated at the start.
    pub fn protect_step(&self, terms: &mut RequestTerms, matched: MatchedSpend, now: i64) {
        let known = matched.newest_priced_ms;
        let stream = terms.is_media() || self.placement_terms().is_some_and(RequestTerms::is_media);
        terms.step_after_ms = if stream {
            known
        } else {
            known.max(now.checked_sub(1))
        };
        if !self.covers_run() && matched.priced_nanos > 0 {
            let mut excess = matched.priced_nanos - i128::from(self.lapsed_nanos);
            for prior in self.increments.values() {
                if excess <= 0 {
                    break;
                }
                excess -= i128::from(prior.estimated_nanos);
            }
            terms.prior_overrun_nanos = excess.max(0);
        }
    }

    fn awaiting_step(&self, step: &Increment, matched: MatchedSpend) -> bool {
        self.terms(&step.request_id)
            .is_some_and(|terms| matched.precedes(terms))
    }

    /// Settle earlier estimates before adding a new one. A run-wide quote
    /// covers its steps; it is not itself a step.
    pub fn reservation_after(
        &self,
        matched: MatchedSpend,
        increment_nanos: i128,
    ) -> Result<i128, String> {
        self.reservation_with(matched, increment_nanos, |_| false)
    }

    fn reservation_with(
        &self,
        matched: MatchedSpend,
        increment_nanos: i128,
        protects: impl Fn(&Increment) -> bool,
    ) -> Result<i128, String> {
        let settled_before = self.settled_before_ms(matched);
        if self.covers_run() {
            let placement = i128::from(self.increments[&self.request_id].estimated_nanos);
            let open_steps = self
                .increments
                .values()
                .filter(|step| {
                    step.request_id != self.request_id
                        && (step.granted_at_ms >= settled_before
                            || self.awaiting_step(step, matched)
                            || protects(step))
                })
                .try_fold(increment_nanos, |open, step| {
                    checked_add(open, i128::from(step.estimated_nanos))
                })?;
            return Ok(matched.reservation_for(placement)?.max(open_steps));
        }
        let mut all = i128::from(self.lapsed_nanos);
        let mut open = 0;
        let mut later_steps = 0;
        let mut overrun = 0;
        for increment in self.increments.values() {
            let estimate = i128::from(increment.estimated_nanos);
            all = checked_add(all, estimate)?;
            let terms = self.terms(&increment.request_id);
            let later = terms.is_some_and(|terms| matched.precedes(terms)) || protects(increment);
            if let Some(terms) = terms {
                overrun = overrun.max(terms.prior_overrun_nanos);
            }
            if later {
                later_steps = checked_add(later_steps, estimate)?;
            }
            if later || increment.granted_at_ms >= settled_before {
                open = checked_add(open, estimate)?;
            }
        }
        // Partial charges can reduce a batch or a stream. They cannot pay
        // for steps that were granted after the call, even on a late bill.
        // Take the largest prior overrun once: a $4 bill against a $1 quote
        // must not use up the next $1, even as that step is priced in parts.
        let funded = checked_add(all, overrun)?;
        let remaining = matched.reservation_for(funded)?.min(open).max(later_steps);
        checked_add(remaining, increment_nanos)
    }

    /// Grants from before this time have their price. The calls of a run follow each
    /// other, so one that happened after a grant means that the earlier grants were
    /// used. A call whose price is still missing keeps its grant and all later ones.
    fn settled_before_ms(&self, matched: MatchedSpend) -> i64 {
        let Some(priced) = matched.newest_priced_ms else {
            return i64::MIN;
        };
        let waiting = matched.earliest_unresolved_ms.map_or(i64::MAX, |call| {
            self.increments
                .values()
                .filter(|increment| !self.covers_run() || increment.request_id != self.request_id)
                .map(|increment| increment.granted_at_ms)
                .filter(|granted| *granted <= call)
                .max()
                .unwrap_or(i64::MIN)
        });
        waiting.min(priced.saturating_add(1))
    }

    /// Free units granted to one key, less what the hold's calls have used of them.
    /// Those units are already in the key's usage, so holding them too would
    /// count them twice. `calls` must be in time order.
    fn free_units_held(
        &self,
        id: &str,
        unit: &str,
        month_start_ms: i64,
        calls: &[LinkedCall],
    ) -> i128 {
        // Reopening a hold drops its earlier free units, so only the grants made
        // since then count.
        let epoch = self.allowance_epoch.unwrap_or_default();
        let mut grants: Vec<(i64, i128)> = self
            .allowance_grants
            .iter()
            .filter_map(|(request, held)| {
                let grant = &held.grant;
                let increment = &self.increments[request];
                (held.epoch == epoch
                    && grant.unit == unit
                    && grant.month_start_ms == month_start_ms
                    && increment.credential_id.as_deref() == Some(id))
                .then_some((increment.granted_at_ms, grant.free_quantity))
            })
            .collect();
        grants.sort_unstable();
        // A call can only use units that were granted before it. Taking all calls
        // from all grants would let an earlier step's calls use up the units
        // reserved for a later one.
        let mut grants = grants.into_iter().peekable();
        let mut held = 0_i128;
        for call in calls {
            while let Some((_, free)) = grants.next_if(|(at_ms, _)| *at_ms <= call.at_ms) {
                held = held.saturating_add(free);
            }
            held = held.saturating_sub(call.quantity).max(0);
        }
        grants.fold(held, |held, (_, free)| held.saturating_add(free))
    }

    /// Placement credit not yet used by calls or claimed by unresolved steps.
    pub fn run_allowance_headroom(
        &self,
        id: &str,
        unit: &str,
        month_start_ms: i64,
        linked: &LinkedUsage,
        matched: MatchedSpend,
        now: i64,
    ) -> i128 {
        if !self.covers_run() || !self.is_open(now) || self.is_released() {
            return 0;
        }
        let epoch = self.allowance_epoch.unwrap_or_default();
        let eligible = |request: &str, held: &HeldAllowanceGrant| {
            held.epoch == epoch
                && held.grant.unit == unit
                && held.grant.month_start_ms == month_start_ms
                && self.increments[request].credential_id.as_deref() == Some(id)
        };
        let Some(placement) = self
            .allowance_grants
            .get(&self.request_id)
            .filter(|held| eligible(&self.request_id, held))
        else {
            return 0;
        };
        let settled_before = self.settled_before_ms(matched);
        let mut shares: Vec<_> = self
            .allowance_grants
            .iter()
            .filter_map(|(request, held)| {
                let at = self.increments[request].granted_at_ms;
                ((at >= settled_before || self.awaiting_step(&self.increments[request], matched))
                    && held.grant.reused_quantity > 0
                    && eligible(request, held))
                .then_some((at, held.grant.reused_quantity))
            })
            .collect();
        shares.sort_unstable();
        let mut shares = shares.into_iter().peekable();
        let mut claimed = 0_i128;
        let mut remaining = placement.grant.free_quantity;
        for call in linked.get(&self.request_id).into_iter().flatten() {
            if call.at_ms < self.placed_at_ms {
                continue;
            }
            while let Some((_, share)) = shares.next_if(|(at_ms, _)| *at_ms <= call.at_ms) {
                claimed = claimed.saturating_add(share);
            }
            // A measured call can use an existing share, but not one from a
            // later step. Subtract the part already used only once.
            let used = remaining.min(call.quantity.max(0));
            claimed = claimed.saturating_sub(used).max(0);
            remaining -= used;
        }
        let claimed = shares.fold(claimed, |total, (_, share)| total.saturating_add(share));
        remaining.saturating_sub(claimed).max(0)
    }

    pub fn counted(
        &self,
        matched: MatchedSpend,
        periods: BudgetPeriods,
        now: i64,
    ) -> Result<ReservedSpend, String> {
        let open = self.is_open(now);
        // A closed hold counts only in periods containing its earliest unresolved call.
        let active = |period: PeriodBounds| {
            matched
                .earliest_unresolved_ms
                .is_some_and(|at| (period.start_ms..period.resets_at_ms).contains(&at))
        };
        // Closed and settled holds are kept for weeks, so most are such ones. Skip
        // them before adding up their grants, because every limit check visits
        // every hold.
        if !open && !active(periods.day) && !active(periods.month) {
            return Ok(ReservedSpend::default());
        }
        let amount = self.reservation(matched)?;
        let in_period = |period: PeriodBounds| {
            if open {
                ReservationAmounts {
                    held_nanos: amount,
                    estimated_nanos: 0,
                }
            } else {
                ReservationAmounts {
                    held_nanos: 0,
                    estimated_nanos: if active(period) { amount } else { 0 },
                }
            }
        };
        Ok(ReservedSpend {
            day: in_period(periods.day),
            month: in_period(periods.month),
        })
    }

    fn scopes(&self) -> impl Iterator<Item = Scope> + '_ {
        std::iter::once(Scope::Overall)
            .chain(self.owner.agent_id.clone().map(Scope::Alfonso))
            .chain(self.owner.project_id.clone().map(Scope::Project))
            .chain(
                self.sign_ins()
                    .into_iter()
                    .map(|id| Scope::SignIn(id.to_owned())),
            )
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HoldIndex {
    holds: BTreeMap<String, Hold>,
    by_hold_id: BTreeMap<String, String>,
    by_increment: BTreeMap<String, String>,
    highest_incarnation: i64,
}

impl HoldIndex {
    pub fn set_allowance_grant(&mut self, request_id: &str, grant: AllowanceGrant) {
        if let Some(hold) = self
            .by_increment
            .get(request_id)
            .and_then(|id| self.holds.get_mut(id))
        {
            hold.allowance_grants.insert(
                request_id.to_owned(),
                HeldAllowanceGrant {
                    grant,
                    epoch: hold.allowance_epoch.unwrap_or_default(),
                },
            );
        }
    }

    /// Free units still reserved for one key by open holds. `linked` is the usage
    /// by linked calls on the same key, in the same unit and month.
    pub fn allowance_held(
        &self,
        id: &str,
        unit: &str,
        month_start_ms: i64,
        linked: &LinkedUsage,
        now: i64,
    ) -> i128 {
        self.holds
            .values()
            .filter(|hold| hold.is_open(now) && !hold.is_released())
            .map(|hold| {
                let calls = linked.get(&hold.request_id).map_or(&[][..], Vec::as_slice);
                hold.free_units_held(id, unit, month_start_ms, calls)
            })
            .fold(0_i128, i128::saturating_add)
    }

    pub fn is_empty(&self) -> bool {
        self.holds.is_empty()
    }

    pub fn by_request(&self, request_id: &str) -> Option<&Hold> {
        self.holds.get(request_id)
    }

    pub fn by_hold_id(&self, hold_id: &str) -> Option<&Hold> {
        self.by_request(self.by_hold_id.get(hold_id)?)
    }

    pub fn by_increment(&self, request_id: &str) -> Option<&Hold> {
        self.by_request(self.by_increment.get(request_id)?)
    }

    pub fn run_placements(&self) -> impl Iterator<Item = &Hold> {
        self.holds.values().filter(|hold| hold.covers_run())
    }

    pub fn placements(&self) -> impl Iterator<Item = &Hold> {
        self.holds.values()
    }

    pub fn highest_incarnation(&self) -> i64 {
        self.highest_incarnation
    }

    pub fn observe_incarnation(&mut self, incarnation: i64) {
        self.highest_incarnation = self.highest_incarnation.max(incarnation);
    }

    /// Record that a bill was linked to a newer placement than the saved hold.
    pub fn note_lost_successor(&mut self, request_id: &str, linked_incarnation: i64) -> bool {
        let Some(hold) = self.holds.get_mut(request_id) else {
            return false;
        };
        if linked_incarnation <= hold.incarnation
            || hold.predecessor_summary == PredecessorSummary::LostSuccessor
        {
            return false;
        }
        hold.predecessor_summary = PredecessorSummary::LostSuccessor;
        true
    }

    /// Forget a placement that its spender gave back unspent, so that the same
    /// request can be judged and placed again. The saved hold goes when the next
    /// one is saved under this request.
    pub fn forget_released(&mut self, request_id: &str) {
        if self
            .by_request(request_id)
            .is_some_and(|hold| hold.is_released() && !hold.has_attribution_evidence())
        {
            self.remove(request_id);
        }
    }

    /// Set aside an expired grant, or a placement that must be checked afresh
    /// despite its reservation window. Settle it after the verdict.
    pub fn take_lapsed(
        &mut self,
        request_id: &str,
        now: i64,
        force_placement: bool,
    ) -> Option<Lapsed> {
        let hold = self.by_increment(request_id)?;
        if hold.is_open(now) && !(force_placement && hold.request_id == request_id) {
            return None;
        }
        let lapsed = Lapsed {
            request_id: request_id.to_owned(),
            hold: hold.clone(),
        };
        if lapsed.hold.request_id == request_id {
            self.remove(request_id);
        } else {
            self.by_increment.remove(request_id);
            let hold = self
                .holds
                .get_mut(&lapsed.hold.request_id)
                .expect("indexed hold exists");
            if let Some(grant) = hold.increments.remove(request_id) {
                hold.lapsed_nanos = hold.lapsed_nanos.saturating_add(grant.estimated_nanos);
            }
            hold.request_terms.remove(request_id);
            hold.allowance_grants.remove(request_id);
        }
        Some(lapsed)
    }

    /// Return the placement request whose expired amount changed. If there was
    /// no new grant, restore the original hold so a late bill can still get its
    /// agent and project. Nothing needs saving in that case.
    pub fn settle_lapsed(&mut self, lapsed: Lapsed) -> Option<String> {
        let Lapsed { request_id, hold } = lapsed;
        if let Some(placement) = self.by_increment.get(&request_id) {
            if hold.request_id == request_id {
                let granted = self.holds.get_mut(placement).expect("indexed hold exists");
                if granted.request_id == hold.request_id && granted.incarnation != hold.incarnation
                {
                    granted.predecessor_summary = match hold.attribution_summary() {
                        PredecessorSummary::LostSuccessor => PredecessorSummary::Shared,
                        summary => summary,
                    };
                }
                granted.lapsed_nanos = hold
                    .increments
                    .values()
                    .map(|grant| grant.estimated_nanos)
                    .fold(hold.lapsed_nanos, i64::saturating_add);
                return Some(placement.clone());
            }
            // The grant itself is already queued. If an increment moved to a
            // different hold, take_lapsed changed the balance of its old hold.
            return Some(hold.request_id);
        }
        let placement = hold.request_id.clone();
        self.by_hold_id
            .insert(hold.hold_id.clone(), placement.clone());
        for id in hold.increments.keys() {
            self.by_increment.insert(id.clone(), placement.clone());
        }
        self.holds.insert(placement, hold);
        None
    }

    pub fn place(
        &mut self,
        hold_id: String,
        mut owner: HoldOwner,
        increment: Increment,
    ) -> Result<&Hold, String> {
        let request_id = increment.request_id.clone();
        if self.by_increment.contains_key(&request_id) {
            return Ok(&self.holds[&self.by_increment[&request_id]]);
        }
        if self.by_hold_id.contains_key(&hold_id) || increment.estimated_nanos < 0 {
            return Err("invalid hold placement".into());
        }
        let incarnation = self
            .highest_incarnation
            .checked_add(1)
            .ok_or("budget placement incarnation out of range")?;
        self.highest_incarnation = incarnation;
        owner.credential_id.clone_from(&increment.credential_id);
        let at = increment.granted_at_ms;
        self.by_hold_id.insert(hold_id.clone(), request_id.clone());
        self.by_increment
            .insert(request_id.clone(), request_id.clone());
        Ok(self
            .holds
            .entry(request_id.clone())
            .or_insert_with(|| Hold {
                latest_credential_id: increment.credential_id.clone(),
                increments: BTreeMap::from([(request_id.clone(), increment)]),
                request_terms: BTreeMap::new(),
                allowance_grants: BTreeMap::new(),
                allowance_epoch: None,
                lapsed_nanos: 0,
                incarnation,
                predecessor_summary: PredecessorSummary::None,
                request_id,
                hold_id,
                owner,
                placed_at_ms: at,
                last_granted_at_ms: at,
                released_at_ms: None,
            }))
    }

    pub fn extend(&mut self, hold_id: &str, increment: Increment) -> Result<&Hold, String> {
        if let Some(request_id) = self.by_increment.get(&increment.request_id) {
            return Ok(&self.holds[request_id]);
        }
        if increment.estimated_nanos < 0 {
            return Err("negative hold extension estimate".into());
        }
        let request_id = self.by_hold_id.get(hold_id).ok_or("unknown hold id")?;
        let hold = self.holds.get_mut(request_id).expect("indexed hold exists");
        if !hold.allowance_grants.is_empty()
            && (hold.is_released() || !hold.is_open(increment.granted_at_ms))
        {
            // Reopening retains the cash grants, but another request may have
            // reserved those free units after the previous placement ended.
            let epoch = hold
                .allowance_epoch
                .unwrap_or_default()
                .checked_add(1)
                .ok_or("allowance hold epoch out of range")?;
            hold.allowance_epoch = Some(epoch);
        }
        hold.last_granted_at_ms = increment.granted_at_ms;
        hold.released_at_ms = None;
        if increment.credential_id.is_some() {
            hold.latest_credential_id
                .clone_from(&increment.credential_id);
        }
        self.by_increment
            .insert(increment.request_id.clone(), request_id.clone());
        hold.increments
            .insert(increment.request_id.clone(), increment);
        Ok(hold)
    }

    /// Let another sign-in pay for a placement that nothing was spent on yet. Its
    /// estimate and its free units are those of the new sign-in from then on.
    pub fn name_sign_in(
        &mut self,
        request_id: &str,
        credential_id: &str,
        estimated_nanos: i64,
        grant: Option<AllowanceGrant>,
    ) {
        let hold = self
            .holds
            .get_mut(request_id)
            .expect("the hold was just looked up");
        let increment = hold
            .increments
            .get_mut(request_id)
            .expect("a hold has its placement");
        increment.credential_id = Some(credential_id.to_owned());
        increment.estimated_nanos = estimated_nanos;
        hold.owner
            .credential_id
            .clone_from(&increment.credential_id);
        hold.latest_credential_id
            .clone_from(&increment.credential_id);
        hold.allowance_grants.remove(request_id);
        if let Some(grant) = grant {
            self.set_allowance_grant(request_id, grant);
        }
    }

    pub fn release(&mut self, hold_id: &str, now: i64) -> Option<&Hold> {
        let hold = self.holds.get_mut(self.by_hold_id.get(hold_id)?)?;
        if hold.is_open(now) && hold.released_at_ms.is_none() {
            hold.released_at_ms = Some(now);
        }
        Some(hold)
    }

    /// Release a hold under which nothing was sent. No bill is on its way, so the time
    /// that a released hold keeps counting for one is over already. It is saved like
    /// that, because earlier versions must stop counting the hold, too.
    pub fn release_unused(&mut self, hold_id: &str, now: i64) -> Option<&Hold> {
        let hold = self.holds.get_mut(self.by_hold_id.get(hold_id)?)?;
        if hold.is_open(now) {
            hold.released_at_ms = Some(now.saturating_sub(RELEASE_GRACE_MS));
        }
        Some(hold)
    }

    pub fn set_terms(&mut self, request_id: &str, terms: RequestTerms) {
        let placement = &self.by_increment[request_id];
        self.holds
            .get_mut(placement)
            .expect("indexed hold exists")
            .request_terms
            .insert(request_id.to_owned(), terms);
    }

    pub fn media_holds(&self) -> impl Iterator<Item = &Hold> {
        self.holds.values().filter(|hold| {
            hold.placement_terms()
                .and_then(RequestTerms::alfonso_kind)
                .is_some()
        })
    }

    /// Holds with an unknown-cost placement or step, counted once per hold.
    /// A released hold counts only if usage was reported for it, because its
    /// spender said it didn't spend.
    pub fn unknown_cost_requests(
        &self,
        matched: &dyn ReservationMatches,
        month: PeriodBounds,
        now: i64,
    ) -> usize {
        self.holds
            .values()
            .filter(|hold| {
                hold.has_unpriced_request()
                    && !hold.is_open(now)
                    && (month.start_ms..month.resets_at_ms).contains(&hold.deadline_ms())
            })
            .filter(|hold| match matched.get(&hold.request_id) {
                Some(spend) => spend.earliest_unresolved_ms.is_some(),
                None => !hold.is_released(),
            })
            .count()
    }

    pub fn remove(&mut self, request_id: &str) -> Option<Hold> {
        let hold = self.holds.remove(request_id)?;
        self.by_hold_id.remove(&hold.hold_id);
        for id in hold.increments.keys() {
            self.by_increment.remove(id);
        }
        Some(hold)
    }

    pub fn prunable(
        &self,
        matched: &dyn ReservationMatches,
        periods: BudgetPeriods,
        now: i64,
        previous_month_start_ms: i64,
    ) -> Result<Vec<String>, String> {
        let mut prunable = Vec::new();
        for (request_id, hold) in &self.holds {
            if hold.is_open(now) || hold.last_granted_at_ms >= previous_month_start_ms {
                continue;
            }
            let spend = matched.get(request_id).copied().unwrap_or_default();
            // An unresolved Fonso media call can still count toward a one-off rule.
            if hold
                .placement_terms()
                .and_then(RequestTerms::alfonso_kind)
                .is_some()
                && spend.earliest_unresolved_ms.is_some()
                && hold.reservation(spend)? > 0
            {
                continue;
            }
            if hold.counted(spend, periods, now)? == ReservedSpend::default() {
                prunable.push(request_id.clone());
            }
        }
        Ok(prunable)
    }

    pub fn reservations(
        &self,
        matched: &dyn ReservationMatches,
        periods: BudgetPeriods,
        now: i64,
    ) -> Result<BTreeMap<Scope, ReservedSpend>, String> {
        let mut totals: BTreeMap<Scope, ReservedSpend> = BTreeMap::new();
        for (request_id, hold) in &self.holds {
            let spend = matched.get(request_id).copied().unwrap_or_default();
            let counted = hold.counted(spend, periods, now)?;
            if counted == ReservedSpend::default() {
                continue;
            }
            for scope in hold.scopes() {
                let total = totals.entry(scope).or_default();
                total.day.add(counted.day)?;
                total.month.add(counted.month)?;
            }
        }
        Ok(totals)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MatchedSpend {
    pub priced_nanos: i128,
    /// When the newest priced step happened. Batch items use the grant by
    /// amount only: their prices count above, but they do not finish a step.
    pub newest_priced_ms: Option<i64>,
    pub earliest_unresolved_ms: Option<i64>,
}

impl MatchedSpend {
    fn precedes(self, terms: &RequestTerms) -> bool {
        terms
            .step_after_ms
            .is_some_and(|after| self.newest_priced_ms.is_none_or(|at| at <= after))
    }

    pub fn reservation_for(self, granted_nanos: i128) -> Result<i128, String> {
        granted_nanos
            .checked_sub(self.priced_nanos)
            .map(|amount| amount.max(0))
            .ok_or_else(overflow)
    }
}

pub type MatchedByRequest = BTreeMap<String, MatchedSpend>;

/// Reservation inputs only. A link can exist without an amount in this view.
pub trait ReservationMatches {
    fn get(&self, request_id: &str) -> Option<&MatchedSpend>;
}

impl ReservationMatches for MatchedByRequest {
    fn get(&self, request_id: &str) -> Option<&MatchedSpend> {
        BTreeMap::get(self, request_id)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReservationAmounts {
    pub held_nanos: i128,
    pub estimated_nanos: i128,
}

impl ReservationAmounts {
    fn add(&mut self, other: Self) -> Result<(), String> {
        self.held_nanos = checked_add(self.held_nanos, other.held_nanos)?;
        self.estimated_nanos = checked_add(self.estimated_nanos, other.estimated_nanos)?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReservedSpend {
    pub day: ReservationAmounts,
    pub month: ReservationAmounts,
}

fn checked_add(left: i128, right: i128) -> Result<i128, String> {
    left.checked_add(right).ok_or_else(overflow)
}

fn overflow() -> String {
    "hold reservation exceeds the signed 128-bit range".into()
}

#[cfg(test)]
mod tests;
