//! Fee allocation over the included computers in a fleet report.
//!
//! Supply one `FleetFeePart` per included box: its reported records and aliases,
//! and its unfiltered `DayWeights`. Record and weight keys are local to that box.
//! Construct `FleetFees` over the report's fee span, then pass every contribution
//! to a coalesced row as `(box id, &Weights)` to `row`. The resulting `RowShare`
//! and pending days feed the normal row rounding; `totals` uses the normal
//! unspread and plan-filter rules. Private allocation keys never leave this module.

use super::fees::{
    day_span, Allocation, DayMember, DayWeights, FeeDays, FeeTotals, RowShare, Weights, DAY_MS,
};
use super::{PlanBook, PlanMember, PlanRecord};
use crate::report::ReportError;
use crate::subscription::{match_plan, vault_fee_is_shadowed, MatchPlan, PlanLedger, PlanMatch};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;

#[derive(Clone, Debug)]
pub struct FleetPlanRecord {
    pub record: PlanRecord,
    pub aliases: Vec<String>,
    /// The person the vault states for the sign-in that owns a vault plan.
    pub person: Option<String>,
}

impl PlanBook {
    /// Unfiltered records, including shadowed vault records and hand-entered
    /// plans of every date. A share producer can narrow vault records to its fee days.
    pub fn fleet_records(&self) -> impl Iterator<Item = FleetPlanRecord> + '_ {
        self.records.iter().map(|record| FleetPlanRecord {
            aliases: self.hand_aliases(record).to_vec(),
            person: self.owner_person(record).map(str::to_owned),
            record: record.clone(),
        })
    }
}

pub struct FleetFeePart<'a> {
    pub computer: &'a str,
    pub records: &'a [FleetPlanRecord],
    pub day_weights: &'a DayWeights,
}

/// Per computer, who takes the calls matched to each of its records.
type Rekeys = BTreeMap<String, BTreeMap<PlanMember, Takers>>;

/// The plans that can take a record's calls. A sign-in and person have one
/// subscription, and every call they made on a day shares that day's fee, on
/// whichever computer. Which computer's record won decides only how large the fee
/// is. A record whose own plan doesn't cover a day therefore hands its calls of that
/// day to the plan of the same sign-in and person that does.
struct Takers {
    own: PlanMember,
    /// The own plan, then those with equal terms, then the others, each by their
    /// start: of several plans on one day, the one in force when it begins comes first.
    by_preference: Vec<Taker>,
}

struct Taker {
    from_ms: i64,
    until_ms: Option<i64>,
    key: PlanMember,
}

impl Takers {
    fn on(&self, day_start_ms: i64) -> &PlanMember {
        let day_end_ms = day_start_ms.saturating_add(DAY_MS);
        self.by_preference
            .iter()
            .find(|plan| {
                plan.from_ms < day_end_ms
                    && plan
                        .until_ms
                        .is_none_or(|until| day_start_ms < until && plan.from_ms < until)
            })
            .map_or(&self.own, |plan| &plan.key)
    }
}

pub struct FleetFees {
    allocation: Allocation,
    rekeys: Option<Rekeys>,
    original_keys: BTreeMap<PlanMember, PlanMember>,
    conflicts: BTreeSet<PlanMember>,
    usd_fee_members: BTreeSet<PlanMember>,
}

impl FleetFees {
    pub fn new(
        parts: &[FleetFeePart<'_>],
        (start, end): (i64, i64),
        now_ms: i64,
    ) -> Result<Self, ReportError> {
        let mut reported: Vec<_> = parts
            .iter()
            .flat_map(|part| {
                part.records.iter().map(|plan| Reported {
                    computer: part.computer,
                    plan,
                    member: plan.record.member(),
                    seat: None,
                })
            })
            .collect();
        if parts.len() > 1 {
            assign_seats(&mut reported);
        }
        let hands = Hands::new(&reported);

        if let [part] = parts {
            // Local fee shadowing removes the fee, but never changes local matching.
            let records = reported
                .iter()
                .filter(|entry| !hands.shadowed(entry.plan))
                .map(|entry| (&entry.plan.record, entry.member.clone()));
            let fees = FeeDays::from_records(records, start, end)?;
            return Ok(Self {
                allocation: fees.allocate(part.day_weights, now_ms)?,
                rekeys: None,
                original_keys: BTreeMap::new(),
                conflicts: BTreeSet::new(),
                usd_fee_members: nonzero_members(&fees).cloned().collect(),
            });
        }

        let mut resolution = Resolution::new(&reported, &hands, day_span(start, end)?);
        resolution.vault_takeovers();
        let conflicts = resolution.conflict_days((start, end))?;
        let mut fees = FeeDays::from_records(
            resolution
                .plans
                .iter()
                .map(|plan| (&plan.record, plan.key.clone())),
            start,
            end,
        )?;
        fees.days
            .retain(|day| !conflicts.suppressed.contains(&day.key));
        fees.non_usd
            .retain(|key| !conflicts.non_usd_entirely_suppressed.contains(key));

        let original_keys: BTreeMap<_, _> = resolution
            .plans
            .iter()
            .map(|plan| (plan.key.clone(), reported[plan.origin].member.clone()))
            .collect();
        let usd_fee_members = nonzero_members(&fees)
            .map(|key| original_keys[key].clone())
            .collect();
        let (rekeys, allocation_keys) = resolution.allocation_keys();
        for day in &mut fees.days {
            day.key.member = allocation_keys[&day.key.member].clone();
        }
        let excluded_weights: BTreeSet<_> = conflicts
            .excluded_weights
            .into_iter()
            .map(|key| DayMember {
                day_start_ms: key.day_start_ms,
                member: allocation_keys[&key.member].clone(),
            })
            .collect();
        let mut day_weights = DayWeights::default();
        for part in parts {
            day_weights
                .not_current
                .extend(part.day_weights.not_current.iter().cloned());
            add_weights(
                &mut day_weights.weights,
                part.day_weights.weights.0.iter(),
                rekeys.get(part.computer),
            )?;
        }
        day_weights
            .weights
            .0
            .retain(|key, _| !excluded_weights.contains(key));
        Ok(Self {
            allocation: fees.allocate(&day_weights, now_ms)?,
            rekeys: Some(rekeys),
            original_keys,
            conflicts: conflicts.canonicals,
            usd_fee_members,
        })
    }

    pub fn row<'a>(
        &self,
        contributions: impl IntoIterator<Item = (&'a str, &'a Weights)>,
    ) -> Result<(RowShare, BTreeSet<i64>), ReportError> {
        let mut weights = Weights::default();
        for (box_id, contribution) in contributions {
            if let Some(rekeys) = &self.rekeys {
                add_weights(&mut weights, contribution.0.iter(), rekeys.get(box_id))?;
            } else {
                for (key, &weight) in &contribution.0 {
                    weights.checked_add(key.clone(), weight)?;
                }
            }
        }
        self.allocation.row(&weights)
    }

    pub fn totals(
        &self,
        include_unspread: bool,
        matches: impl Fn(&PlanMember) -> bool,
    ) -> Result<FeeTotals, ReportError> {
        let mut totals = self.allocation.totals(include_unspread, |key| {
            matches(self.original_keys.get(key).unwrap_or(key))
        })?;
        totals.deduced_conflict_plans = self
            .conflicts
            .iter()
            .filter(|key| matches(&self.original_keys[*key]))
            .count();
        Ok(totals)
    }

    /// A USD total can carry plan fees even if no selected call recorded USD.
    pub fn has_usd_fees(&self, matches: impl Fn(&PlanMember) -> bool) -> bool {
        self.usd_fee_members.iter().any(matches)
    }
}

fn nonzero_members(fees: &FeeDays) -> impl Iterator<Item = &PlanMember> {
    fees.days
        .iter()
        .filter(|day| day.fee != Default::default())
        .map(|day| &day.key.member)
}

fn add_weights<'a>(
    target: &mut Weights,
    source: impl Iterator<Item = (&'a DayMember, &'a i128)>,
    rekeys: Option<&BTreeMap<PlanMember, Takers>>,
) -> Result<(), ReportError> {
    for (key, &weight) in source {
        let mut key = key.clone();
        if let Some(takers) = rekeys.and_then(|keys| keys.get(&key.member)) {
            key.member = takers.on(key.day_start_ms).clone();
        } else if let Some(record) = &mut key.member.record {
            // A record outside the reported fee days cannot receive any fee,
            // but its presence can still make a row pending.
            record.identity.clear();
        }
        target.checked_add(key, weight)?;
    }
    Ok(())
}

struct Reported<'a> {
    computer: &'a str,
    plan: &'a FleetPlanRecord,
    member: PlanMember,
    /// Whose plan this is, in an account for which the computers together
    /// report plans of several people. Each of them pays a fee.
    seat: Option<&'a str>,
}

/// Decides which person each vault plan belongs to. Only the records of all
/// computers together show whether an account has several people, so one that
/// states a person changes nothing on its own.
fn assign_seats(reported: &mut [Reported<'_>]) {
    let mut accounts = BTreeMap::<(String, Option<String>), Vec<usize>>::new();
    for (i, entry) in reported.iter().enumerate() {
        if entry.plan.record.is_vault() {
            accounts
                .entry((entry.member.plan.clone(), entry.member.plan_account.clone()))
                .or_default()
                .push(i);
        }
    }
    for mut account in accounts.into_values() {
        account.sort_by_key(|&i| reported[i].order());
        let named: Vec<_> = account
            .iter()
            .filter_map(|&i| Some((reported[i].plan, reported[i].plan.person.as_deref()?)))
            .collect();
        let people: BTreeSet<_> = named.iter().map(|(_, person)| *person).collect();
        if people.len() < 2 {
            continue;
        }
        for i in account {
            let plan = reported[i].plan;
            // An older version states no person. The same sign-in's record of
            // another computer can. Failing that, the record is a copy of the
            // plan that started first, as for a call that names only the
            // account.
            reported[i].seat = plan
                .person
                .as_deref()
                .or_else(|| {
                    named
                        .iter()
                        .find(|(other, _)| {
                            other.record.id.identity == plan.record.id.identity
                                && overlap(&other.record, &plan.record, (i64::MIN, i64::MAX))
                                    .is_some()
                        })
                        .map(|(_, person)| *person)
                })
                .or(Some(named[0].1));
        }
    }
}

type Terms<'a> = (i64, u32, &'a str, &'a str, bool);
type SignIn<'a> = (&'a str, Option<&'a str>);

fn terms(record: &PlanRecord) -> Terms<'_> {
    (
        record.minor,
        record.exponent,
        &record.currency,
        &record.period,
        record.is_vault(),
    )
}

impl Reported<'_> {
    fn sign_in(&self) -> SignIn<'_> {
        (&self.member.plan, self.member.plan_account.as_deref())
    }

    fn order(&self) -> (i64, Terms<'_>, &str) {
        (
            self.plan.record.start(),
            terms(&self.plan.record),
            self.computer,
        )
    }
}

type HandIndex<'a> = BTreeMap<(&'a str, &'a str), Vec<IndexedHand<'a>>>;

#[derive(Clone, Copy)]
struct IndexedHand<'a> {
    index: usize,
    record: &'a PlanRecord,
}

impl MatchPlan for IndexedHand<'_> {
    fn operator(&self) -> Option<&str> {
        self.record.operator()
    }
    fn start(&self) -> i64 {
        self.record.start()
    }
    fn end(&self) -> Option<i64> {
        self.record.end()
    }
}

struct Hands<'a>(HandIndex<'a>);

impl<'a> Hands<'a> {
    fn new(reported: &'a [Reported<'_>]) -> Self {
        let mut index = HandIndex::new();
        for (i, entry) in reported.iter().enumerate() {
            let record = &entry.plan.record;
            if record.id.ledger == PlanLedger::Account && record.operator().is_none() {
                index
                    .entry((record.id.provider.as_str(), record.id.identity.as_str()))
                    .or_default()
                    .push(IndexedHand { index: i, record });
            }
        }
        Self(index)
    }

    fn active<'b>(
        &'b self,
        vault: &'b PlanRecord,
        account: &'b str,
    ) -> impl Iterator<Item = IndexedHand<'a>> + 'b {
        let at = vault.start();
        self.0
            .get(&(vault.id.provider.as_str(), account))
            .into_iter()
            .flatten()
            .copied()
            .filter(move |hand| hand.start() <= at && hand.end().is_none_or(|end| at < end))
    }

    fn shadowed(&self, plan: &FleetPlanRecord) -> bool {
        let vault = &plan.record;
        vault.id.ledger == PlanLedger::Credential
            && vault_fee_is_shadowed(
                vault,
                vault.opening_account.as_deref(),
                &plan.aliases,
                |account| {
                    self.active(vault, account)
                        .max_by_key(|hand| end_order(hand.end()))
                },
            )
    }

    fn receiver(&self, plan: &FleetPlanRecord, reported: &[Reported<'_>]) -> Option<usize> {
        let vault = &plan.record;
        // `shadowed` decides whether this vault plan's fee is dropped because a
        // hand plan covers it. Which hand plan then takes the vault plan's calls
        // is decided here by `match_plan`, the rule one computer already uses.
        let result = match_plan::<_, Infallible, &str, _, _, &str>(
            vault.opening_account.as_deref(),
            Some(&vault.id.identity),
            |ledger, account, filter| {
                Ok(if ledger == PlanLedger::Account {
                    self.active(vault, account)
                        .filter(|hand| filter.accepts(hand))
                        .min_by_key(|hand| (Reverse(hand.start()), reported[hand.index].order()))
                } else {
                    None
                })
            },
            |_, _| Ok(&plan.aliases),
            |_| Ok(std::iter::empty()),
            |_, _| Ok(None),
        );
        match result {
            Ok(PlanMatch::Found(_, hand)) => Some(hand.index),
            _ => None,
        }
    }
}

fn end_order(end: Option<i64>) -> (bool, Option<i64>) {
    (end.is_none(), end)
}

fn overlap(a: &PlanRecord, b: &PlanRecord, (start, end): (i64, i64)) -> Option<(i64, i64)> {
    let start = start.max(a.start()).max(b.start());
    let end = end.min(a.end().unwrap_or(end)).min(b.end().unwrap_or(end));
    (start < end).then_some((start, end))
}

struct Components(Vec<usize>);

impl Components {
    fn new(len: usize) -> Self {
        Self((0..len).collect())
    }

    fn root(&mut self, mut node: usize) -> usize {
        while self.0[node] != node {
            self.0[node] = self.0[self.0[node]];
            node = self.0[node];
        }
        node
    }

    fn join(&mut self, a: usize, b: usize) {
        let (a, b) = (self.root(a), self.root(b));
        self.0[a.max(b)] = a.min(b);
    }
}

/// The reported records, in their order, with every vault plan ended where a
/// computer first saw other terms for the same sign-in and person. A computer
/// that was off during a short change keeps one unbroken record, which would
/// otherwise join the plans before and after the change into one. Records that
/// start at the same moment are left to `vault_takeovers`.
fn cut_at_changes(reported: &[Reported<'_>], shadowed: &BTreeSet<usize>) -> Vec<PlanRecord> {
    let mut groups = BTreeMap::<(SignIn<'_>, Option<&str>), Vec<usize>>::new();
    for (i, entry) in reported.iter().enumerate() {
        if entry.plan.record.is_vault() && !shadowed.contains(&i) {
            groups
                .entry((entry.sign_in(), entry.seat))
                .or_default()
                .push(i);
        }
    }
    let mut records: Vec<PlanRecord> = reported
        .iter()
        .map(|entry| entry.plan.record.clone())
        .collect();
    for mut group in groups.into_values() {
        group.sort_by_key(|&i| reported[i].order());
        for (position, &i) in group.iter().enumerate() {
            let record = &reported[i].plan.record;
            let change = group[position + 1..]
                .iter()
                .map(|&j| &reported[j].plan.record)
                .take_while(|later| record.end().is_none_or(|end| later.start() < end))
                .find(|later| later.start() > record.start() && terms(later) != terms(record));
            if let Some(later) = change {
                records[i].until_ms = Some(later.start());
            }
        }
    }
    records
}

struct ResolvedPlan {
    origin: usize,
    record: PlanRecord,
    key: PlanMember,
}

struct Resolution<'a> {
    reported: &'a [Reported<'a>],
    plans: Vec<ResolvedPlan>,
    reported_to_plan: Vec<usize>,
    shadowed: BTreeSet<usize>,
    span: Option<(i64, i64)>,
}

impl<'a> Resolution<'a> {
    fn new(reported: &'a [Reported<'a>], hands: &Hands<'_>, span: Option<(i64, i64)>) -> Self {
        let mut result = Self {
            reported,
            span,
            plans: Vec::new(),
            reported_to_plan: vec![0; reported.len()],
            shadowed: BTreeSet::new(),
        };
        let mut redirects = Vec::new();
        type Copies<'a> = (SignIn<'a>, Option<&'a str>, Terms<'a>);
        let mut groups = BTreeMap::<Copies<'_>, Vec<usize>>::new();
        for (i, entry) in reported.iter().enumerate() {
            if hands.shadowed(entry.plan) {
                result.shadowed.insert(i);
                redirects.push((i, hands.receiver(entry.plan, reported)));
                continue;
            }
            groups
                .entry((entry.sign_in(), entry.seat, terms(&entry.plan.record)))
                .or_default()
                .push(i);
        }
        let records = cut_at_changes(reported, &result.shadowed);
        for group in groups.into_values() {
            result.coalesce(group, &records);
        }
        for (vault, hand) in redirects {
            result.reported_to_plan[vault] =
                hand.map_or(usize::MAX, |hand| result.reported_to_plan[hand]);
        }
        result
    }

    /// Joins the computers' copies of one plan. `records` are the reported records
    /// as `cut_at_changes` left them.
    fn coalesce(&mut self, mut group: Vec<usize>, records: &[PlanRecord]) {
        let reported = self.reported;
        group.sort_by_key(|&i| reported[i].order());
        let mut copies = Components::new(group.len());
        if let Some(span) = self.span {
            // Fees use whole UTC days, so equal terms that overlap on a
            // charged day are copies even when the request starts or ends mid-day.
            for (i, &left) in group.iter().enumerate() {
                let a = &records[left];
                let from = span.0.max(a.start());
                let end = span.1.min(a.end().unwrap_or(span.1));
                if from >= end {
                    continue;
                }
                for (j, &right) in group.iter().enumerate().skip(i + 1) {
                    let b = &records[right];
                    if b.start() >= end {
                        break;
                    }
                    if reported[left].computer != reported[right].computer
                        && overlap(a, b, span).is_some()
                    {
                        copies.join(i, j);
                    }
                }
            }
        }
        for (i, &origin) in group.iter().enumerate() {
            let member = &reported[origin].member;
            let record = &records[origin];
            let canonical = copies.root(i);
            if canonical == i {
                let index = self.plans.len();
                let mut key = member.clone();
                if let Some(record_id) = &mut key.record {
                    record_id.identity = index.to_string();
                }
                self.reported_to_plan[origin] = index;
                self.plans.push(ResolvedPlan {
                    origin,
                    record: record.clone(),
                    key,
                });
            } else {
                let index = self.reported_to_plan[group[canonical]];
                self.reported_to_plan[origin] = index;
                let final_record = &mut self.plans[index].record;
                if end_order(record.end()) > end_order(final_record.end()) {
                    final_record.until_ms = record.until_ms;
                }
            }
        }
    }

    /// The vault plans of each sign-in and person.
    fn vault_plans(&self) -> BTreeMap<(SignIn<'a>, Option<&'a str>), Vec<usize>> {
        let reported = self.reported;
        let mut groups = BTreeMap::<_, Vec<usize>>::new();
        for (i, plan) in self.plans.iter().enumerate() {
            if plan.record.is_vault() {
                let origin = &reported[plan.origin];
                groups
                    .entry((origin.sign_in(), origin.seat))
                    .or_default()
                    .push(i);
            }
        }
        groups
    }

    fn vault_takeovers(&mut self) {
        let reported = self.reported;
        for mut group in self.vault_plans().into_values() {
            let plans = &mut self.plans;
            group.sort_by_key(|&i| reported[plans[i].origin].order());
            let mut winners: Vec<usize> = Vec::new();
            for i in group {
                let start = plans[i].record.start();
                if winners.last().is_some_and(|&j| {
                    let a = &reported[plans[i].origin];
                    let b = &reported[plans[j].origin];
                    plans[j].record.start() == start
                        && terms(&plans[j].record) != terms(&plans[i].record)
                        && (a.computer != b.computer || a.member != b.member)
                }) {
                    plans[i].record.until_ms = Some(start);
                } else {
                    winners.push(i);
                }
            }
            for (position, &i) in winners.iter().enumerate() {
                let plan = &plans[i].record;
                let takeover = winners[position + 1..]
                    .iter()
                    .map(|&j| &plans[j].record)
                    .take_while(|later| plan.end().is_none_or(|end| later.start() < end))
                    .find(|later| later.start() > plan.start() && terms(later) != terms(plan));
                if let Some(later) = takeover {
                    plans[i].record.until_ms = Some(later.start());
                }
            }
        }
    }

    fn allocation_keys(&self) -> (Rekeys, BTreeMap<PlanMember, PlanMember>) {
        let mut locals = BTreeMap::<_, Vec<usize>>::new();
        let mut groups = Components::new(self.plans.len());
        for (record, (entry, &plan)) in self.reported.iter().zip(&self.reported_to_plan).enumerate()
        {
            if plan == usize::MAX {
                continue;
            }
            let records = locals.entry((entry.computer, &entry.member)).or_default();
            if let Some(&first) = records.first() {
                // The share supplies just one weight when local opening-account
                // remapping gave multiple records the same key. Keep their shared
                // denominator and let Allocation add the fee coefficients.
                groups.join(self.reported_to_plan[first], plan);
            }
            records.push(record);
        }
        let keys: Vec<PlanMember> = (0..self.plans.len())
            .map(|plan| self.plans[groups.root(plan)].key.clone())
            .collect();
        let vault_plans = self.vault_plans();
        let mut rekeys = Rekeys::new();
        for ((computer, local), records) in locals {
            let own = self.reported_to_plan[records[0]];
            let mut by_preference: Vec<usize> = records
                .iter()
                .map(|&record| self.reported_to_plan[record])
                .collect();
            for record in records {
                let entry = &self.reported[record];
                // The hand plan that covers a vault plan takes its calls.
                if !entry.plan.record.is_vault() || self.shadowed.contains(&record) {
                    continue;
                }
                let own_terms = terms(&entry.plan.record);
                let mut plans = vault_plans[&(entry.sign_in(), entry.seat)].clone();
                plans.sort_by_key(|&plan| {
                    let record = &self.plans[plan].record;
                    let terms = terms(record);
                    (terms != own_terms, record.start(), terms)
                });
                by_preference.extend(plans);
            }
            let takers = Takers {
                own: keys[own].clone(),
                by_preference: by_preference
                    .into_iter()
                    .map(|plan| Taker {
                        from_ms: self.plans[plan].record.start(),
                        until_ms: self.plans[plan].record.end(),
                        key: keys[plan].clone(),
                    })
                    .collect(),
            };
            rekeys
                .entry(computer.to_owned())
                .or_default()
                .insert(local.clone(), takers);
        }
        let key_map = self
            .plans
            .iter()
            .map(|plan| plan.key.clone())
            .zip(keys)
            .collect();
        (rekeys, key_map)
    }
}

#[derive(Default)]
struct ConflictDays {
    suppressed: BTreeSet<DayMember>,
    excluded_weights: BTreeSet<DayMember>,
    canonicals: BTreeSet<PlanMember>,
    non_usd_entirely_suppressed: BTreeSet<PlanMember>,
}

type Neighbours = BTreeMap<usize, BTreeSet<usize>>;

impl Resolution<'_> {
    fn conflict_links(&self, span: (i64, i64)) -> Result<BTreeMap<i64, Neighbours>, ReportError> {
        let mut groups = BTreeMap::<SignIn<'_>, Vec<usize>>::new();
        for (i, entry) in self.reported.iter().enumerate() {
            if !self.shadowed.contains(&i) {
                groups.entry(entry.sign_in()).or_default().push(i);
            }
        }
        let mut links = BTreeMap::<i64, Neighbours>::new();
        for mut group in groups.into_values() {
            group.sort_by_key(|&i| self.reported[i].order());
            for (position, &i) in group.iter().enumerate() {
                let a = &self.reported[i];
                let a_record = &a.plan.record;
                for &j in &group[position + 1..] {
                    let b = &self.reported[j];
                    let b_record = &b.plan.record;
                    if b_record.start() >= a_record.end().unwrap_or(span.1).min(span.1) {
                        break;
                    }
                    if a.computer == b.computer
                        || terms(a_record) == terms(b_record)
                        || (a_record.is_vault() && b_record.is_vault())
                    {
                        continue;
                    }
                    let (left, right) = (self.reported_to_plan[i], self.reported_to_plan[j]);
                    // Coalescing cannot create a witness overlap, and a vault
                    // takeover may have removed some or all of a reported overlap.
                    let witness = overlap(a_record, b_record, span).and_then(|reported| {
                        overlap(
                            &self.plans[left].record,
                            &self.plans[right].record,
                            reported,
                        )
                    });
                    let Some((from, end)) = witness else {
                        continue;
                    };
                    let mut day = from.div_euclid(DAY_MS) * DAY_MS;
                    while day < end {
                        let neighbours = links.entry(day).or_default();
                        neighbours.entry(left).or_default().insert(right);
                        neighbours.entry(right).or_default().insert(left);
                        day = day.checked_add(DAY_MS).ok_or(ReportError::Arithmetic)?;
                    }
                }
            }
        }
        Ok(links)
    }

    fn conflict_days(&self, bounds: (i64, i64)) -> Result<ConflictDays, ReportError> {
        let mut result = ConflictDays::default();
        let Some(span) = self.span else {
            return Ok(result);
        };
        let mut lost_non_usd_days = BTreeMap::<usize, i64>::new();
        for (day, links) in self.conflict_links(span)? {
            let mut seen = BTreeSet::new();
            for &vertex in links.keys() {
                if !seen.insert(vertex) {
                    continue;
                }
                let mut component = vec![vertex];
                let mut cursor = 0;
                while let Some(&next) = component.get(cursor) {
                    component.extend(links[&next].iter().copied().filter(|&p| seen.insert(p)));
                    cursor += 1;
                }
                component.sort_by_key(|&i| self.reported[self.plans[i].origin].order());
                if active_in_day(&self.plans[component[0]].record, day, bounds) {
                    result
                        .canonicals
                        .insert(self.plans[component[0]].key.clone());
                }
                for (rank, i) in component.into_iter().enumerate() {
                    let plan = &self.plans[i];
                    let key = DayMember {
                        day_start_ms: day,
                        member: plan.key.clone(),
                    };
                    result.excluded_weights.insert(key.clone());
                    if rank != 0 {
                        result.suppressed.insert(key);
                        if plan.record.currency != "USD" && active_in_day(&plan.record, day, bounds)
                        {
                            *lost_non_usd_days.entry(i).or_default() += 1;
                        }
                    }
                }
            }
        }
        for (i, lost) in lost_non_usd_days {
            let plan = &self.plans[i];
            let from = bounds.0.max(plan.record.start());
            let end = bounds.1.min(plan.record.end().unwrap_or(bounds.1));
            let active_days = (end - 1).div_euclid(DAY_MS) - from.div_euclid(DAY_MS) + 1;
            if active_days == lost {
                result.non_usd_entirely_suppressed.insert(plan.key.clone());
            }
        }
        Ok(result)
    }
}

fn active_in_day(record: &PlanRecord, day: i64, (start, end): (i64, i64)) -> bool {
    day.max(start).max(record.start()) < (day + DAY_MS).min(end).min(record.end().unwrap_or(end))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::valuation::{fees::Fraction, PlanRecordId};
    use crate::test_support::conn;

    const HALF: i64 = DAY_MS / 2;

    fn record(
        vault: bool,
        from: i64,
        until: Option<i64>,
        minor: i64,
        currency: &str,
    ) -> FleetPlanRecord {
        FleetPlanRecord {
            record: PlanRecord::from_share(
                PlanRecordId {
                    ledger: if vault {
                        PlanLedger::Credential
                    } else {
                        PlanLedger::Account
                    },
                    provider: "provider".into(),
                    identity: if vault { "credential" } else { "account" }.into(),
                    effective_from_ms: from,
                },
                until,
                (minor, 9, currency.into(), "month".into()),
                vault,
                vault.then(|| "account".into()),
            ),
            aliases: Vec::new(),
            person: None,
        }
    }

    fn weights(entries: &[(&FleetPlanRecord, i64, i128)]) -> DayWeights {
        let mut day = DayWeights::default();
        for &(plan, at, weight) in entries {
            day.weights
                .checked_add(
                    DayMember {
                        day_start_ms: at,
                        member: plan.record.member(),
                    },
                    weight,
                )
                .unwrap();
        }
        day
    }

    fn part<'a>(
        computer: &'a str,
        records: &'a [FleetPlanRecord],
        day_weights: &'a DayWeights,
    ) -> FleetFeePart<'a> {
        FleetFeePart {
            computer,
            records,
            day_weights,
        }
    }

    fn fee(fleet: &FleetFees, box_id: &str, day: &DayWeights) -> Fraction {
        fleet.row([(box_id, &day.weights)]).unwrap().0.fee
    }

    fn totals(fleet: &FleetFees) -> FeeTotals {
        fleet.totals(true, |_| true).unwrap()
    }

    #[test]
    fn fleet_fees_one_box_is_exactly_the_local_allocator() {
        let conn = conn();
        conn.execute_batch(&format!(
            "INSERT INTO account_subscription(account_ref, provider, plan_name, recurring_cost_minor,
                currency, amount_exponent, period, effective_from_ms, effective_to_ms) VALUES
                ('account','provider','before',31,'USD',9,'month',0,{HALF}),
                ('account','provider','after',62,'USD',9,'month',{HALF},NULL),
                ('euro','provider','euro',62,'EUR',9,'month',0,NULL);"
        )).unwrap();
        let book = PlanBook::load(&conn).unwrap();
        let records = book.fleet_records().collect::<Vec<_>>();
        let before = records.iter().find(|r| r.record.minor == 31).unwrap();
        let after = records.iter().find(|r| r.record.start() == HALF).unwrap();
        let day = weights(&[(before, 0, 3), (after, 0, 2)]);
        let row = weights(&[(before, 0, 1), (after, 0, 1)]);
        let local = FeeDays::from_book(&book, 0, DAY_MS)
            .unwrap()
            .allocate(&day, DAY_MS)
            .unwrap();
        let fleet = FleetFees::new(&[part("box", &records, &day)], (0, DAY_MS), DAY_MS).unwrap();
        let (local_share, local_pending) = local.row(&row.weights).unwrap();
        let (fleet_share, fleet_pending) = fleet.row([("box", &row.weights)]).unwrap();
        assert_eq!(local_share.fee, Fraction::new(2, 3).unwrap());
        assert_eq!(fleet_share, local_share);
        assert_eq!(fleet_pending, local_pending);
        assert_eq!(
            fleet_share
                .deduced("USD", 2, fleet_pending.len())
                .unwrap()
                .unwrap()
                .nanos,
            3
        );
        assert_eq!(totals(&fleet), local.totals(true, |_| true).unwrap());
        assert_eq!(totals(&fleet).deduced_non_usd_plans, 1);
    }

    #[test]
    fn fleet_fees_rekeys_both_boxes_and_rounds_only_after_coalescing() {
        let a = record(true, 0, None, 11, "USD");
        let b = record(true, HALF, None, 11, "USD");
        let a_weights = weights(&[(&a, 0, 1), (&a, DAY_MS, 1)]);
        let b_weights = weights(&[(&b, 0, 3), (&b, DAY_MS, 3)]);
        let (a, b) = ([a], [b]);
        let fleet = FleetFees::new(
            &[part("a", &a, &a_weights), part("b", &b, &b_weights)],
            (0, 2 * DAY_MS),
            2 * DAY_MS,
        )
        .unwrap();
        assert_eq!(fee(&fleet, "a", &a_weights), Fraction::new(11, 62).unwrap());
        assert_eq!(fee(&fleet, "b", &b_weights), Fraction::new(33, 62).unwrap());
        let (share, pending) = fleet
            .row([("a", &a_weights.weights), ("b", &b_weights.weights)])
            .unwrap();
        assert_eq!(share.fee, Fraction::new(22, 31).unwrap());
        assert_eq!(
            share
                .deduced("USD", 0, pending.len())
                .unwrap()
                .unwrap()
                .nanos,
            1
        );
        assert_eq!(totals(&fleet).deduced_unspread_nanos, Some(0));
    }

    #[test]
    fn fleet_fees_coalesces_copies_across_a_chain_and_uses_whole_days() {
        let a = record(true, 0, Some(DAY_MS), 31, "USD");
        let b = record(true, HALF, Some(2 * DAY_MS), 31, "USD");
        let c = record(true, DAY_MS + HALF, None, 31, "USD");
        let a_weights = weights(&[(&a, 0, 1)]);
        let b_weights = weights(&[(&b, 0, 1), (&b, DAY_MS, 1)]);
        let c_weights = weights(&[(&c, DAY_MS, 1), (&c, 2 * DAY_MS, 1)]);
        let (a, b, c) = ([a], [b], [c]);
        let parts = [
            part("c", &c, &c_weights),
            part("b", &b, &b_weights),
            part("a", &a, &a_weights),
        ];
        let fleet = FleetFees::new(&parts, (0, 3 * DAY_MS), 3 * DAY_MS).unwrap();
        assert_eq!(fee(&fleet, "a", &a_weights), Fraction::new(1, 2).unwrap());
        assert_eq!(fee(&fleet, "b", &b_weights), Fraction::new(1, 1).unwrap());
        assert_eq!(fee(&fleet, "c", &c_weights), Fraction::new(3, 2).unwrap());

        let partial = FleetFees::new(&parts, (0, HALF / 2), 3 * DAY_MS).unwrap();
        assert_eq!(fee(&partial, "a", &a_weights), Fraction::new(1, 2).unwrap());
    }

    #[test]
    fn fleet_fees_vault_changes_clip_coalesced_plans_and_never_fill_a_gap() {
        let early = record(true, 0, Some(HALF), 62, "USD");
        let same = record(true, 0, Some(DAY_MS), 62, "USD");
        let late = record(true, HALF, Some(DAY_MS), 124, "USD");
        let later_day = record(true, 2 * DAY_MS, None, 186, "USD");
        let a_weights = weights(&[(&early, 0, 1), (&late, 0, 3)]);
        let b_weights = weights(&[(&same, 0, 1), (&later_day, 2 * DAY_MS, 1)]);
        let (a, b) = ([early, late], [same, later_day]);
        let parts = [part("a", &a, &a_weights), part("b", &b, &b_weights)];
        let fleet = FleetFees::new(&parts, (0, 3 * DAY_MS), 3 * DAY_MS).unwrap();
        assert_eq!(fee(&fleet, "a", &a_weights), Fraction::new(5, 2).unwrap());
        assert_eq!(fee(&fleet, "b", &b_weights), Fraction::new(13, 2).unwrap());
        assert_eq!(
            totals(&fleet),
            FeeTotals {
                deduced_unspread_nanos: Some(0),
                deduced_non_usd_plans: 0,
                deduced_conflict_plans: 0
            }
        );
        let gap = FleetFees::new(&parts, (DAY_MS, 2 * DAY_MS), 3 * DAY_MS).unwrap();
        assert_eq!(totals(&gap).deduced_unspread_nanos, Some(0));
    }

    /// B was off while the plan cost more, so its record runs through the change
    /// that A saw. The plan before the change and the one after it stay two.
    #[test]
    fn fleet_fees_a_return_to_an_earlier_price_keeps_its_fee() {
        let back = record(true, 2 * DAY_MS, None, 31, "USD");
        let last_day = weights(&[(&back, 2 * DAY_MS, 1)]);
        let a = [
            record(true, 0, Some(DAY_MS), 31, "USD"),
            record(true, DAY_MS, Some(2 * DAY_MS), 62, "USD"),
            back,
        ];
        let b = [record(true, 0, None, 31, "USD")];
        let none = DayWeights::default();
        for (day_weights, unspread) in [(&none, 4), (&last_day, 3)] {
            let fleet = FleetFees::new(
                &[part("a", &a, day_weights), part("b", &b, &none)],
                (0, 3 * DAY_MS),
                3 * DAY_MS,
            )
            .unwrap();
            assert_eq!(
                totals(&fleet),
                FeeTotals {
                    deduced_unspread_nanos: Some(unspread),
                    deduced_non_usd_plans: 0,
                    deduced_conflict_plans: 0
                }
            );
            assert_eq!(
                fee(&fleet, "a", day_weights),
                Fraction::new(4 - i128::from(unspread), 1).unwrap()
            );
        }
    }

    /// Two computers see one change of price some hours apart. The change counts
    /// from the moment the first of them saw it.
    #[test]
    fn fleet_fees_one_change_seen_at_two_times_is_one_change() {
        let none = DayWeights::default();
        // Half a day at the old price, then a day and a half at the new one.
        for (old, new, expected) in [(62, 124, 1 + 2 + 4), (124, 62, 2 + 1 + 2)] {
            let seen_at = |at| {
                [
                    record(true, 0, Some(at), old, "USD"),
                    record(true, at, None, new, "USD"),
                ]
            };
            let (early, late) = (seen_at(HALF), seen_at(HALF + HALF / 2));
            for (a, b) in [(&early, &late), (&late, &early)] {
                let fleet = FleetFees::new(
                    &[part("a", a, &none), part("b", b, &none)],
                    (0, 2 * DAY_MS),
                    2 * DAY_MS,
                )
                .unwrap();
                assert_eq!(
                    totals(&fleet),
                    FeeTotals {
                        deduced_unspread_nanos: Some(expected),
                        deduced_non_usd_plans: 0,
                        deduced_conflict_plans: 0
                    }
                );
            }
        }
    }

    /// Which of two prices counts decides the size of the fee. The calls of both
    /// computers used the one subscription, so all of them share it.
    #[test]
    fn fleet_fees_equal_start_shares_the_winners_fee_by_the_calls_of_both() {
        let a = record(true, 0, None, 62, "USD");
        let b = record(true, 0, None, 31, "USD");
        assert_eq!(a.record.member(), b.record.member());
        let a_weights = weights(&[(&a, 0, 9)]);
        let b_weights = weights(&[(&b, 0, 1)]);
        let (a, b) = ([a], [b]);
        let fleet = FleetFees::new(
            &[part("a", &a, &a_weights), part("b", &b, &b_weights)],
            (0, DAY_MS),
            DAY_MS,
        )
        .unwrap();
        assert_eq!(fee(&fleet, "a", &a_weights), Fraction::new(9, 10).unwrap());
        assert_eq!(fee(&fleet, "b", &b_weights), Fraction::new(1, 10).unwrap());
        assert_eq!(totals(&fleet).deduced_unspread_nanos, Some(0));
        assert_eq!(totals(&fleet).deduced_conflict_plans, 0);
    }

    /// The fees of computer A, which saw every price, and of B, which was off and
    /// kept its first record, with the rest that no call takes. The computers' order
    /// must not matter, neither as parts nor by name.
    fn fees_of_a_and_b(
        a: (&[FleetPlanRecord], &DayWeights),
        b: (&[FleetPlanRecord], &DayWeights),
        days: i64,
    ) -> (Fraction, Fraction, Option<i64>) {
        let mut results = Vec::new();
        for (a_name, b_name) in [("1", "2"), ("2", "1")] {
            for swapped in [false, true] {
                let mut parts = [part(a_name, a.0, a.1), part(b_name, b.0, b.1)];
                if swapped {
                    parts.reverse();
                }
                let fleet = FleetFees::new(&parts, (0, days * DAY_MS), days * DAY_MS).unwrap();
                results.push((
                    fee(&fleet, a_name, a.1),
                    fee(&fleet, b_name, b.1),
                    totals(&fleet).deduced_unspread_nanos,
                ));
            }
        }
        let first = results[0].clone();
        assert!(results.iter().all(|result| *result == first), "{results:?}");
        first
    }

    /// B was off while the plan cost more. Its calls share the fee of every day, also
    /// after the return to its own price and on the day of the higher one.
    #[test]
    fn fleet_fees_the_computer_that_was_off_shares_every_days_fee() {
        let whole = |numerator| Fraction::new(numerator, 1).unwrap();
        let a = [
            record(true, 0, Some(DAY_MS), 31, "USD"),
            record(true, DAY_MS, Some(2 * DAY_MS), 62, "USD"),
            record(true, 2 * DAY_MS, None, 31, "USD"),
        ];
        let b = [record(true, 0, None, 31, "USD")];
        let a_weights = weights(&[(&a[0], 0, 3), (&a[1], DAY_MS, 3), (&a[2], 2 * DAY_MS, 3)]);
        let b_weights = weights(&[(&b[0], 0, 1), (&b[0], DAY_MS, 1), (&b[0], 2 * DAY_MS, 1)]);
        let none = DayWeights::default();
        assert_eq!(
            fees_of_a_and_b((&a, &none), (&b, &b_weights), 3),
            (whole(0), whole(4), Some(0))
        );
        assert_eq!(
            fees_of_a_and_b((&a, &a_weights), (&b, &b_weights), 3),
            (whole(3), whole(1), Some(0))
        );
    }

    /// Both changes at noon. B's calls of the second day take the half day at their
    /// own price, although the higher price was in force when the day began.
    #[test]
    fn fleet_fees_equal_terms_take_the_calls_of_a_day_with_two_prices() {
        let whole = |numerator| Fraction::new(numerator, 1).unwrap();
        let a = [
            record(true, 0, Some(HALF), 31, "USD"),
            record(true, HALF, Some(DAY_MS + HALF), 62, "USD"),
            record(true, DAY_MS + HALF, None, 31, "USD"),
        ];
        let b = [record(true, 0, None, 31, "USD")];
        let a_weights = weights(&[
            (&a[0], 0, 1),
            (&a[1], 0, 1),
            (&a[1], DAY_MS, 1),
            (&a[2], DAY_MS, 1),
            (&a[2], 2 * DAY_MS, 1),
        ]);
        let b_weights = weights(&[(&b[0], 0, 1), (&b[0], DAY_MS, 1), (&b[0], 2 * DAY_MS, 1)]);
        let none = DayWeights::default();
        // The two half days at the higher price have no calls.
        assert_eq!(
            fees_of_a_and_b((&a, &none), (&b, &b_weights), 3),
            (whole(0), whole(2), Some(2))
        );
        assert_eq!(
            fees_of_a_and_b((&a, &a_weights), (&b, &b_weights), 3),
            (whole(3), whole(1), Some(0))
        );
    }

    /// Neither price of the second day is B's own. The one in force when the day
    /// began takes its calls.
    #[test]
    fn fleet_fees_of_two_other_prices_the_first_of_the_day_takes_the_calls() {
        let whole = |numerator| Fraction::new(numerator, 1).unwrap();
        for (first, second, taken, left) in [(62, 124, 1, 2), (124, 62, 2, 1)] {
            let a = [
                record(true, 0, Some(DAY_MS), 31, "USD"),
                record(true, DAY_MS, Some(DAY_MS + HALF), first, "USD"),
                record(true, DAY_MS + HALF, None, second, "USD"),
            ];
            let b = [record(true, 0, None, 31, "USD")];
            let none = DayWeights::default();
            let b_weights = weights(&[(&b[0], 0, 1), (&b[0], DAY_MS, 1)]);
            assert_eq!(
                fees_of_a_and_b((&a, &none), (&b, &b_weights), 2),
                (whole(0), whole(1 + taken), Some(left))
            );
        }
    }

    #[test]
    fn fleet_fees_takeover_removes_conflict_witness_outside_final_intervals() {
        let early = record(true, 0, None, 62, "USD");
        let late = record(true, HALF, None, 124, "USD");
        let hand = record(false, HALF + HALF / 2, None, 124, "USD");
        let a_weights = weights(&[(&early, 0, 1)]);
        let b_weights = weights(&[(&late, 0, 1), (&hand, 0, 1)]);
        let (a, b) = ([early], [late, hand]);
        let fleet = FleetFees::new(
            &[part("a", &a, &a_weights), part("b", &b, &b_weights)],
            (HALF + HALF / 2, DAY_MS),
            DAY_MS,
        )
        .unwrap();
        assert_eq!(fee(&fleet, "b", &b_weights), Fraction::new(3, 1).unwrap());
        assert_eq!(totals(&fleet).deduced_conflict_plans, 0);
        assert_eq!(totals(&fleet).deduced_unspread_nanos, Some(0));
    }

    #[test]
    fn fleet_fees_conflict_chain_keeps_one_unspread_fee_and_unioned_pending_days() {
        let x = record(false, 0, Some(HALF), 62, "USD");
        let y = record(false, HALF, Some(DAY_MS), 124, "USD");
        let z = record(false, HALF / 2, Some(HALF + HALF / 2), 186, "USD");
        let a_weights = weights(&[(&x, 0, 1), (&y, 0, 2)]);
        let mut b_weights = weights(&[(&z, 0, 0)]);
        let (a, b) = ([x, y], [z]);
        let current = FleetFees::new(
            &[part("a", &a, &a_weights), part("b", &b, &b_weights)],
            (0, DAY_MS),
            DAY_MS,
        )
        .unwrap();
        assert_eq!(fee(&current, "a", &a_weights), Fraction::default());
        assert_eq!(
            totals(&current),
            FeeTotals {
                deduced_unspread_nanos: Some(1),
                deduced_non_usd_plans: 0,
                deduced_conflict_plans: 1
            }
        );
        assert_eq!(
            current
                .totals(false, |key| key.record.as_ref().unwrap().identity
                    == "account")
                .unwrap()
                .deduced_conflict_plans,
            1
        );
        assert_eq!(
            current
                .totals(true, |key| key.plan_account.as_deref() == Some("other"))
                .unwrap()
                .deduced_conflict_plans,
            0
        );
        b_weights.not_current.insert(super::super::fees::PoolDay {
            day_start_ms: 0,
            pool: "provider".into(),
        });
        let pending = FleetFees::new(
            &[part("a", &a, &a_weights), part("b", &b, &b_weights)],
            (0, DAY_MS),
            DAY_MS,
        )
        .unwrap();
        let (row, days) = pending
            .row([("a", &a_weights.weights), ("b", &b_weights.weights)])
            .unwrap();
        assert_eq!(
            row.deduced("USD", 0, days.len())
                .unwrap()
                .unwrap()
                .pending_days,
            1
        );
        assert_eq!(
            totals(&pending),
            FeeTotals {
                deduced_unspread_nanos: Some(0),
                deduced_non_usd_plans: 0,
                deduced_conflict_plans: 1
            }
        );
    }

    #[test]
    fn fleet_fees_currency_diagnostics_follow_the_conflict_canonical_and_bounds() {
        let usd = [record(false, 0, Some(DAY_MS), 62, "USD")];
        let weights = DayWeights::default();
        for (start, minor, until, expected_unspread, expected_non_usd) in [
            (0, 124, Some(DAY_MS), 2, 0),
            (0, 31, Some(DAY_MS), 0, 1),
            (-HALF, 124, Some(DAY_MS), 0, 1),
            (0, 124, None, 2, 1),
        ] {
            let eur = [record(false, start, until, minor, "EUR")];
            let parts = [part("a", &usd, &weights), part("b", &eur, &weights)];
            let fleet = FleetFees::new(&parts, (0, 2 * DAY_MS), 2 * DAY_MS).unwrap();
            assert_eq!(
                totals(&fleet),
                FeeTotals {
                    deduced_unspread_nanos: Some(expected_unspread),
                    deduced_non_usd_plans: expected_non_usd,
                    deduced_conflict_plans: 1
                }
            );
            if until.is_none() {
                let bounded = FleetFees::new(&parts, (0, DAY_MS), 2 * DAY_MS).unwrap();
                assert_eq!(totals(&bounded).deduced_non_usd_plans, 0);
            }
        }
    }

    #[test]
    fn fleet_fees_hands_shadow_across_boxes_but_opening_account_gets_the_weight() {
        let mut vault = record(true, HALF / 2, Some(DAY_MS), 310, "USD");
        vault.aliases.push("alias".into());
        let opening = record(false, 0, Some(HALF), 124, "USD");
        let mut alias = record(false, 0, None, 186, "USD");
        alias.record.id.identity = "alias".into();
        let a_weights = weights(&[(&vault, 0, 1)]);
        let b_weights = weights(&[(&opening, 0, 3), (&alias, 0, 1)]);
        let (a, b, c) = ([vault], [opening.clone(), alias], [opening]);
        let zero = DayWeights::default();
        let fleet = FleetFees::new(
            &[
                part("b", &b, &b_weights),
                part("a", &a, &a_weights),
                part("0", &c, &zero),
            ],
            (0, DAY_MS),
            DAY_MS,
        )
        .unwrap();
        assert_eq!(fee(&fleet, "a", &a_weights), Fraction::new(1, 2).unwrap());
        assert_eq!(fee(&fleet, "b", &b_weights), Fraction::new(15, 2).unwrap());
        assert_eq!(totals(&fleet).deduced_unspread_nanos, Some(0));
    }

    #[test]
    fn fleet_fees_preserves_shared_local_keys_when_other_box_has_no_copy() {
        let vault = record(true, 0, Some(DAY_MS), 124, "USD");
        let hand = record(false, 0, Some(HALF), 124, "USD");
        assert_eq!(vault.record.member(), hand.record.member());
        let a_weights = weights(&[(&vault, 0, 3)]);
        let row_weights = weights(&[(&hand, 0, 2)]);
        let a = [vault, hand];
        let b_weights = DayWeights::default();
        let local = FleetFees::new(&[part("a", &a, &a_weights)], (0, DAY_MS), DAY_MS).unwrap();
        let fleet = FleetFees::new(
            &[part("a", &a, &a_weights), part("b", &[], &b_weights)],
            (0, DAY_MS),
            DAY_MS,
        )
        .unwrap();
        assert_eq!(fee(&local, "a", &row_weights), Fraction::new(4, 1).unwrap());
        assert_eq!(
            fee(&fleet, "a", &row_weights),
            fee(&local, "a", &row_weights)
        );
    }

    /// A vault plan of one person's sign-in. The account is shared, so the
    /// sign-in and the person tell the plans apart.
    fn seat(sign_in: &str, person: Option<&str>, from: i64, minor: i64) -> FleetPlanRecord {
        let mut plan = record(true, from, None, minor, "USD");
        plan.record.id.identity = sign_in.into();
        plan.person = person.map(str::to_owned);
        plan
    }

    /// The whole fee of one day over these computers, spread or not.
    fn day_fee(parts: &[(&str, Vec<FleetPlanRecord>)]) -> i64 {
        let none = DayWeights::default();
        let parts: Vec<_> = parts
            .iter()
            .map(|(computer, records)| part(computer, records, &none))
            .collect();
        let fleet = FleetFees::new(&parts, (DAY_MS, 2 * DAY_MS), 2 * DAY_MS).unwrap();
        assert_eq!(totals(&fleet).deduced_conflict_plans, 0);
        totals(&fleet).deduced_unspread_nanos.unwrap()
    }

    #[test]
    fn fleet_fees_two_people_in_one_account_pay_twice_at_one_price() {
        let (ann, bob) = (Some("ann"), Some("bob"));
        let both = || vec![seat("a", ann, 0, 31), seat("b", bob, 1, 31)];
        assert_eq!(day_fee(&[("one", both())]), 2);
        assert_eq!(day_fee(&[("one", both()), ("two", both())]), 2);
        // Each computer knows one of them, under sign-ins of its own.
        assert_eq!(
            day_fee(&[
                ("one", vec![seat("a", ann, 0, 31)]),
                ("two", vec![seat("a", bob, 1, 31)]),
            ]),
            2
        );
        // An older version states no person. Its record is the same sign-in's
        // plan, or else a copy of the one that started first.
        for sign_in in ["b", "unknown"] {
            assert_eq!(
                day_fee(&[("one", both()), ("old", vec![seat(sign_in, None, 0, 31)])]),
                2,
                "{sign_in}"
            );
        }
    }

    /// Ann's plan at the losing price hands its calls to her other plan, not to
    /// Bob's, which costs the same.
    #[test]
    fn fleet_fees_calls_never_move_to_another_persons_plan() {
        let one = [seat("a", Some("ann"), 0, 62), seat("b", Some("bob"), 1, 31)];
        let two = [seat("a", Some("ann"), 0, 31)];
        let ann = weights(&[(&one[0], DAY_MS, 1)]);
        let bob = weights(&[(&one[1], DAY_MS, 3)]);
        let both = weights(&[(&one[0], DAY_MS, 1), (&one[1], DAY_MS, 3)]);
        let none = DayWeights::default();
        let fleet = FleetFees::new(
            &[part("one", &one, &both), part("two", &two, &none)],
            (DAY_MS, 2 * DAY_MS),
            2 * DAY_MS,
        )
        .unwrap();
        assert_eq!(fee(&fleet, "one", &ann), Fraction::new(1, 1).unwrap());
        assert_eq!(fee(&fleet, "one", &bob), Fraction::new(1, 1).unwrap());
        assert_eq!(totals(&fleet).deduced_unspread_nanos, Some(0));
    }

    #[test]
    fn fleet_fees_different_prices_of_two_people_are_no_plan_change() {
        let both = || {
            vec![
                seat("a", Some("ann"), 0, 31),
                seat("b", Some("bob"), DAY_MS / 2, 310),
            ]
        };
        assert_eq!(day_fee(&[("one", both()), ("two", both())]), 11);
        // The old computer knows only the second person's plan, by its sign-in.
        let old = seat("b", None, DAY_MS / 2, 310);
        assert_eq!(day_fee(&[("one", both()), ("old", vec![old])]), 11);
    }

    #[test]
    fn fleet_fees_one_named_person_pays_once() {
        let named = seat("a", Some("ann"), 0, 31);
        for other in [None, Some("ann")] {
            assert_eq!(
                day_fee(&[
                    ("one", vec![named.clone()]),
                    ("two", vec![seat("other", other, 1, 31)]),
                ]),
                1,
                "{other:?}"
            );
        }
    }
}
