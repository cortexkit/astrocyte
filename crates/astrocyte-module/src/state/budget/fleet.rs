use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use astrocyte_core::allowance::Days;
use astrocyte_core::budget_fleet::{LedgerComputer, UnreadableRecord};
use astrocyte_core::budget_holds::ReservedSpend;
use astrocyte_core::budget_totals::{BudgetTotals, Scope};
use astrocyte_core::paid_extras::PaidExtras;
use cortexkit_role_budget::{Period, MAX_NANOS};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subc_protocol::MachineId;

use super::{admission::wire_amount, BudgetPeriods, BudgetTimezone, SharedState};
use crate::config::{ComparedLimits, SpendLimits};

mod persist;
pub(super) use persist::StoredFleet;
mod record;
mod sync;
pub(super) use record::MediaSpend;
use record::{EncodeError, Record, Replacement};

const STALE_AFTER_MS: i64 = 5 * 60_000;
const SYNC_WINDOW_MS: i64 = 60_000;
// Records carry allowance_usage now that every computer decodes it (the
// decoder shipped one release before the publisher). A Tracker older than that
// refuses the whole record, so its computer stops counting this one's spend.
const PUBLISH_ALLOWANCE_USAGE: bool = true;

/// A record dated in the future came from a computer whose clock is ahead of
/// this one, so it is not stale.
fn is_stale(written_at_ms: i64, now: i64) -> bool {
    now.saturating_sub(written_at_ms) > STALE_AFTER_MS
}

#[derive(Default)]
pub(super) struct FleetTotals {
    own: Option<MachineId>,
    remotes: BTreeMap<MachineId, Arc<Received>>,
    loaded: BTreeMap<MachineId, Arc<Received>>,
    /// Computers whose last record couldn't be read. An entry stays after it stopped
    /// counting, because the hub delivers the same record again after a restart.
    unreadable: BTreeMap<MachineId, UnreadableRecord>,
    history: Vec<LedgerComputer>,
    replaces: Vec<Replacement>,
    replacement_cutoffs: BTreeMap<MachineId, i64>,
    pub(super) known_computers: BTreeSet<String>,
    published: Option<Publication>,
    read_at_ms: Option<i64>,
    oversize: bool,
    reported_missing_id: bool,
    reported_left_out: bool,
}

struct Received {
    record: Record,
    text: String,
    received_at_ms: i64,
}

pub(crate) struct RetainedAllowanceUsage {
    received: Arc<Received>,
    days: Vec<Option<Days>>,
}

impl RetainedAllowanceUsage {
    pub(crate) fn computer(&self) -> &str {
        self.received.record.computer.as_str()
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = (&str, &Days)> {
        self.received
            .record
            .allowance_usage
            .keys()
            .zip(&self.days)
            .filter_map(|(key, days)| Some((key.as_str(), days.as_ref()?)))
    }
}

struct Publication {
    written_at_ms: i64,
    published_at_ms: i64,
    name: Option<String>,
}

#[derive(PartialEq, Eq, Serialize)]
pub(super) struct ComputerStatus {
    computer: MachineId,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    this: bool,
    /// Absent if the computer's only record can't be read.
    #[serde(skip_serializing_if = "Option::is_none")]
    time_zone: Option<String>,
    written_at_ms: Option<i64>,
    stale: bool,
    limits_match: bool,
    /// Absent for this computer, and for one whose Spending Tracker is too old
    /// to publish its settings.
    #[serde(skip_serializing_if = "Option::is_none")]
    differs: Option<Vec<Difference>>,
}

/// One setting that another computer has differently. The values are the
/// setting's names, so a reader must expect one that it doesn't know.
#[derive(PartialEq, Eq, Serialize)]
#[serde(tag = "what", rename_all = "snake_case")]
enum Difference {
    Limits,
    AtLimit { here: String, there: String },
    WhenUnreachable { here: String, there: String },
    TimeZone { here: String, there: String },
}

/// Whether the day and the month in `zone_name` start and end when `periods` do.
/// The names aren't compared: Madrid and Paris share their midnight, and some
/// zones have two names.
fn same_calendar(zone_name: &str, periods: BudgetPeriods, now: i64) -> bool {
    BudgetTimezone::from_iana(zone_name)
        .and_then(|zone| BudgetPeriods::at(now, zone.zone()))
        .is_some_and(|theirs| theirs == periods)
}

/// What differs between this computer's settings and those in `record`, or
/// `None` when the record doesn't carry them.
fn differences(
    ours: &ComparedLimits,
    time_zone: &str,
    same_calendar: bool,
    record: &Record,
) -> Option<Vec<Difference>> {
    let theirs = record.settings.as_ref()?;
    // A choice counts only where both computers have a limit that it applies to.
    let choice = |here: &Option<String>, there: &Option<String>| {
        here.clone()
            .zip(there.clone())
            .filter(|(here, there)| here != there)
    };
    let mut found = Vec::new();
    if ours.amounts != theirs.amounts {
        found.push(Difference::Limits);
    }
    if let Some((here, there)) = choice(&ours.at_limit, &theirs.at_limit) {
        found.push(Difference::AtLimit { here, there });
    }
    if let Some((here, there)) = choice(&ours.when_unreachable, &theirs.when_unreachable) {
        found.push(Difference::WhenUnreachable { here, there });
    }
    if !same_calendar {
        found.push(Difference::TimeZone {
            here: time_zone.into(),
            there: record.time_zone.clone(),
        });
    }
    Some(found)
}

impl FleetTotals {
    pub(super) fn own(&self) -> Option<&MachineId> {
        self.own.as_ref()
    }

    fn identify(&mut self, own: Option<MachineId>, now: i64, settings: &SpendLimits) -> bool {
        if own.is_none() && !self.reported_missing_id {
            self.reported_missing_id = true;
            // A limit for all computers then counts this one alone.
            tracing::warn!(
                "Daemon did not provide a machine ID; spend limits use local totals only"
            );
        }
        if self.own == own {
            return false;
        }
        self.own = own;
        self.published = None;
        self.read_at_ms = None;
        self.oversize = false;
        self.known_computers.clear();
        if let Some(own) = &self.own {
            self.remotes.remove(own);
            self.unreadable.remove(own);
            self.remotes
                .extend(
                    std::mem::take(&mut self.loaded)
                        .into_iter()
                        .filter(|(id, received)| {
                            id != own && persist::is_listed(&received.record, now, settings)
                        }),
                );
            if self
                .history
                .last()
                .is_none_or(|entry| entry.computer != own.as_str())
            {
                let since_ms = self
                    .history
                    .last()
                    .map_or(now, |entry| now.max(entry.since_ms.saturating_add(1)));
                self.history.push(LedgerComputer {
                    since_ms,
                    computer: own.to_string(),
                });
            }
            let mut seen = BTreeSet::from([own.clone()]);
            self.replaces = self
                .history
                .windows(2)
                .rev()
                .filter_map(|pair| {
                    let computer = MachineId::parse(&pair[0].computer).ok()?;
                    seen.insert(computer.clone()).then_some(Replacement {
                        computer,
                        until_ms: pair[1].since_ms,
                    })
                })
                .take(record::MAX_REPLACEMENTS)
                .collect();
        }
        self.refresh_replacements();
        true
    }

    // The returned flag says whether allowance reconciliation might change.
    fn accept(&mut self, received: Received) -> Option<bool> {
        let own = self.own.as_ref()?;
        let Received {
            record,
            received_at_ms,
            ..
        } = &received;
        if own == &record.computer {
            return None;
        }
        let prior = self.remotes.get(&record.computer);
        if prior.is_some_and(|prior| {
            (record.written_at_ms, *received_at_ms)
                < (prior.record.written_at_ms, prior.received_at_ms)
        }) {
            return None;
        }
        // A replay of the retained record, including one restored from disk,
        // must not log the same bad display member again.
        if prior.is_none_or(|prior| prior.text != received.text) && record.has_invalid_paid_extras()
        {
            tracing::warn!(
                computer = %record.computer,
                written_at_ms = record.written_at_ms,
                "Ignored invalid paid extras in fleet spend totals"
            );
        }
        let replacements_changed = prior.map_or(!record.replaces.is_empty(), |prior| {
            prior.record.replaces != record.replaces
        });
        let was_unreadable = self.unreadable.remove(&record.computer).is_some();
        let usage_may_change = was_unreadable
            || replacements_changed
            || !record.allowance_usage.is_empty()
            || prior.is_some_and(|prior| !prior.record.allowance_usage.is_empty());
        self.remotes
            .insert(record.computer.clone(), Arc::new(received));
        if replacements_changed {
            self.refresh_replacements();
        }
        Some(usage_may_change)
    }

    /// Remember that the last record of another computer couldn't be read. The same
    /// record read again keeps the time when it was first seen, and so does one that
    /// is read again under a clock that was set back. Returns whether the computer's
    /// last record was readable, or there was none.
    fn note_unreadable(&mut self, computer: &MachineId, bytes: &[u8], now: i64) -> bool {
        if self.own.as_ref().is_none_or(|own| own == computer) {
            return false;
        }
        let digest = format!("{:x}", Sha256::digest(bytes));
        let seen_at_ms = self
            .unreadable
            .get(computer)
            .filter(|known| known.digest == digest)
            .map_or(now, |known| known.seen_at_ms.min(now));
        let record = UnreadableRecord { digest, seen_at_ms };
        self.unreadable.insert(computer.clone(), record).is_none()
    }

    /// The computers whose totals are unknown, because their last record can't be read
    /// and could still count. A computer that a person has removed isn't announced to
    /// us, so such a record stops counting after a month.
    fn unreadable(&self, now: i64) -> impl Iterator<Item = (&MachineId, i64)> {
        self.unreadable
            .iter()
            .map(|(computer, record)| (computer, record.seen_at_ms))
            .filter(move |(computer, seen_at_ms)| {
                persist::within_month(*seen_at_ms, now)
                    && self.own.as_ref().is_some_and(|own| own != *computer)
                    && self
                        .replacement_cutoffs
                        .get(*computer)
                        .is_none_or(|cutoff| seen_at_ms > cutoff)
            })
    }

    fn refresh_replacements(&mut self) {
        let mut cutoffs = BTreeMap::<MachineId, i64>::new();
        let mut add = |replacement: &Replacement| {
            let cutoff = cutoffs.entry(replacement.computer.clone()).or_default();
            *cutoff = (*cutoff).max(replacement.until_ms);
        };
        self.replaces.iter().for_each(&mut add);
        // A replaced record can itself name an earlier home of its ledger.
        for (computer, received) in &self.remotes {
            received
                .record
                .replaces
                .iter()
                .filter(|entry| &entry.computer != computer)
                .for_each(&mut add);
        }
        self.replacement_cutoffs = cutoffs;
    }

    fn counted_remotes(&self) -> impl Iterator<Item = (&MachineId, &Record)> {
        self.remotes.iter().filter_map(|(computer, received)| {
            let record = &received.record;
            let current = self
                .replacement_cutoffs
                .get(computer)
                .is_none_or(|cutoff| record.written_at_ms > *cutoff);
            (self.own.is_some() && current).then_some((computer, record))
        })
    }

    pub(super) fn synced_at_ms(&self) -> Option<i64> {
        Some(
            self.published
                .as_ref()?
                .published_at_ms
                .min(self.read_at_ms?),
        )
    }

    /// Whether this computer knows what the others spent, and they know its own.
    pub(super) fn synced(&self, now: i64) -> bool {
        self.exchanged(now) && self.unreadable(now).next().is_none()
    }

    /// Whether the records were exchanged just now, readable or not.
    fn exchanged(&self, now: i64) -> bool {
        let fresh = |at| (now.saturating_sub(SYNC_WINDOW_MS)..=now).contains(&at);
        !self.oversize
            && self
                .published
                .as_ref()
                .is_some_and(|publication| fresh(publication.published_at_ms))
            && self.read_at_ms.is_some_and(fresh)
    }

    /// This computer and the others. A computer that a person has removed isn't
    /// announced to us, and its last record stays on the message bus. So another
    /// computer is listed only for a month after its last record.
    pub(super) fn computers<'a>(
        &'a self,
        settings: &'a SpendLimits,
        time_zone: &'static str,
        periods: BudgetPeriods,
        now: i64,
    ) -> impl Iterator<Item = ComputerStatus> + 'a {
        let fingerprint = settings.fingerprint();
        let compared = settings.compared();
        let stale = move |written_at_ms| is_stale(written_at_ms, now);
        let unreadable: BTreeMap<_, _> = self.unreadable(now).collect();
        let listed: Vec<_> = self
            .counted_remotes()
            .filter(|(_, record)| persist::is_listed(record, now, settings))
            .collect();
        let unknown: Vec<_> = unreadable
            .iter()
            .filter(|(computer, _)| listed.iter().all(|(known, _)| known != *computer))
            .map(|(&computer, &seen_at_ms)| ComputerStatus {
                computer: computer.clone(),
                name: self
                    .remotes
                    .get(computer)
                    .and_then(|received| received.record.name.clone()),
                this: false,
                time_zone: None,
                written_at_ms: Some(seen_at_ms),
                stale: true,
                // Nothing is known to differ, and there is no value for "unknown".
                limits_match: true,
                differs: None,
            })
            .collect();
        self.own
            .iter()
            .map(move |computer| {
                let written_at_ms = self.published.as_ref().map(|record| record.written_at_ms);
                ComputerStatus {
                    computer: computer.clone(),
                    name: self
                        .published
                        .as_ref()
                        .and_then(|record| record.name.clone()),
                    this: true,
                    time_zone: Some(time_zone.into()),
                    written_at_ms,
                    stale: written_at_ms.is_some_and(stale),
                    limits_match: true,
                    differs: None,
                }
            })
            .chain(listed.into_iter().map(move |(computer, record)| {
                let same_calendar = same_calendar(&record.time_zone, periods, now);
                ComputerStatus {
                    computer: record.computer.clone(),
                    name: record.name.clone(),
                    this: false,
                    time_zone: Some(record.time_zone.clone()),
                    written_at_ms: Some(record.written_at_ms),
                    stale: stale(record.written_at_ms) || unreadable.contains_key(computer),
                    limits_match: record.limits_fingerprint == fingerprint && same_calendar,
                    differs: differences(&compared, time_zone, same_calendar, record),
                }
            }))
            .chain(unknown)
    }

    pub(super) fn scopes(&self, periods: BudgetPeriods) -> impl Iterator<Item = &Scope> {
        self.counted_remotes().flat_map(move |(_, record)| {
            record.scopes.iter().filter_map(move |(scope, spend)| {
                ((spend.day.is_some() && record.day_start_ms == periods.day.start_ms)
                    || (spend.month.is_some() && record.month_start_ms == periods.month.start_ms))
                    .then_some(scope)
            })
        })
    }

    /// Each other computer's spend and display subtotal in the current period. They count when its
    /// period started at the same moment as ours, whatever its zone is called.
    pub(super) fn contributions<'a>(
        &'a self,
        key: &'a Scope,
        period: &'a Period,
        periods: BudgetPeriods,
        now: i64,
    ) -> impl Iterator<Item = (&'a MachineId, Spend, Option<PaidExtras>)> {
        self.counted_remotes()
            .filter_map(move |(computer, record)| {
                let scope = record.scopes.get(key);
                let (spend, paid_extras) = match period {
                    Period::Day if record.day_start_ms == periods.day.start_ms => (
                        scope.and_then(|scope| scope.day),
                        scope.and_then(|scope| scope.day_paid_extras),
                    ),
                    Period::Month if record.month_start_ms == periods.month.start_ms => (
                        scope.and_then(|scope| scope.month),
                        scope.and_then(|scope| scope.month_paid_extras),
                    ),
                    _ => return None,
                };
                Some((
                    computer,
                    record.still_held(spend.unwrap_or_default(), now),
                    paid_extras,
                ))
            })
    }

    pub(super) fn counted(
        &self,
        key: &Scope,
        period: Period,
        periods: BudgetPeriods,
        now: i64,
    ) -> i128 {
        self.counted_parts(key, period, periods, now).counted()
    }

    pub(super) fn counted_parts(
        &self,
        key: &Scope,
        period: Period,
        periods: BudgetPeriods,
        now: i64,
    ) -> WideSpend {
        self.contributions(key, &period, periods, now).fold(
            WideSpend::default(),
            |total, (_, spend, _)| WideSpend {
                priced_nanos: total.priced_nanos + i128::from(spend.priced_nanos),
                held_nanos: total.held_nanos + i128::from(spend.held_nanos),
                estimated_nanos: total.estimated_nanos + i128::from(spend.estimated_nanos),
            },
        )
    }

    pub(super) fn media_contributions<'a>(
        &'a self,
        rule_id: &'a str,
        rule_digest: &'a str,
        window_start_ms: i64,
        now: i64,
    ) -> impl Iterator<Item = (&'a MachineId, Spend)> {
        self.counted_remotes()
            .filter_map(move |(computer, record)| {
                record
                    .media
                    .iter()
                    .find(|row| {
                        row.rule_id == rule_id
                            && row.rule_digest == rule_digest
                            && row.window_start_ms == window_start_ms
                    })
                    .map(|row| (computer, record.still_held(row.amounts(), now)))
            })
    }

    /// Usage for one allowance as every computer last reported it for this month,
    /// and the computers whose current usage is unknown.
    ///
    /// Reported usage counts whatever its record's age, as reported spend does.
    /// Dropping it when a computer goes to sleep would make other computers'
    /// later calls look free and reopen a limit that was already reached. A stale
    /// computer may have used more since, so it is also listed as missing. A record
    /// of a month long over names a computer only if it is still paired.
    pub(super) fn allowance_usage(
        &self,
        id: &str,
        unit: &str,
        periods: BudgetPeriods,
        now: i64,
        mut local: Days,
    ) -> (Days, Vec<String>) {
        let mut missing = self.known_computers.clone();
        if let Some(own) = &self.own {
            missing.remove(own.as_str());
        }
        for computer in self.replacement_cutoffs.keys() {
            missing.remove(computer.as_str());
        }
        for (id_of_peer, record) in self.counted_remotes() {
            let usage = record.usage_in_month(id, unit, periods);
            if usage.is_some() && !is_stale(record.written_at_ms, now) {
                missing.remove(id_of_peer.as_str());
            } else if persist::month_can_count(record, now) {
                missing.insert(id_of_peer.as_str().to_owned());
            }
            for (day, quantity) in usage.into_iter().flatten() {
                let total = local.entry(day).or_default();
                *total = total.saturating_add(quantity);
            }
        }
        missing.extend(
            self.unreadable(now)
                .map(|(computer, _)| computer.to_string()),
        );
        (local, missing.into_iter().collect())
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Spend {
    pub(super) priced_nanos: u64,
    pub(super) held_nanos: u64,
    pub(super) estimated_nanos: u64,
}

impl Spend {
    pub(super) fn counted(self) -> i128 {
        i128::from(self.priced_nanos)
            + i128::from(self.held_nanos)
            + i128::from(self.estimated_nanos)
    }

    pub(super) fn add(self, remote: Self) -> Self {
        let add = |local: u64, remote| local.saturating_add(remote).min(MAX_NANOS);
        Self {
            priced_nanos: add(self.priced_nanos, remote.priced_nanos),
            held_nanos: add(self.held_nanos, remote.held_nanos),
            estimated_nanos: add(self.estimated_nanos, remote.estimated_nanos),
        }
    }
}

#[derive(Default, PartialEq, Eq)]
pub(super) struct WideSpend {
    pub(super) priced_nanos: i128,
    pub(super) held_nanos: i128,
    pub(super) estimated_nanos: i128,
}

impl WideSpend {
    pub(super) fn counted(&self) -> i128 {
        self.priced_nanos + self.held_nanos + self.estimated_nanos
    }

    pub(super) fn as_status(&self) -> Spend {
        Spend {
            priced_nanos: wire_amount(self.priced_nanos).unwrap_or(MAX_NANOS),
            held_nanos: wire_amount(self.held_nanos).unwrap_or(MAX_NANOS),
            estimated_nanos: wire_amount(self.estimated_nanos).unwrap_or(MAX_NANOS),
        }
    }

    pub(super) fn to_wire(&self) -> Result<Spend, String> {
        let wire = |nanos| {
            wire_amount(nanos)
                .ok_or_else(|| "local fleet spend is outside the budget wire range".to_string())
        };
        Ok(Spend {
            priced_nanos: wire(self.priced_nanos)?,
            held_nanos: wire(self.held_nanos)?,
            estimated_nanos: wire(self.estimated_nanos)?,
        })
    }

    fn as_record_spend(&self) -> Result<Option<Spend>, EncodeError> {
        let spend = self.to_wire().map_err(EncodeError::Invalid)?;
        Ok((spend != Spend::default()).then_some(spend))
    }
}

pub(super) struct LocalSpend<'a> {
    pub(super) totals: Option<&'a BudgetTotals>,
    pub(super) reservations: &'a BTreeMap<Scope, ReservedSpend>,
    pub(super) periods: BudgetPeriods,
}

impl LocalSpend<'_> {
    pub(super) fn day(&self, scope: &Scope) -> WideSpend {
        let priced_nanos = self
            .totals
            .filter(|totals| totals.periods.day.start_ms == self.periods.day.start_ms)
            .and_then(|totals| totals.scopes.get(scope))
            .map_or(0, |price| price.day_nanos);
        let reserved = self
            .reservations
            .get(scope)
            .copied()
            .unwrap_or_default()
            .day;
        WideSpend {
            priced_nanos,
            held_nanos: reserved.held_nanos,
            estimated_nanos: reserved.estimated_nanos,
        }
    }

    pub(super) fn month(&self, scope: &Scope) -> WideSpend {
        let priced_nanos = self
            .totals
            .filter(|totals| totals.periods.month.start_ms == self.periods.month.start_ms)
            .and_then(|totals| totals.scopes.get(scope))
            .map_or(0, |price| price.month_nanos);
        let reserved = self
            .reservations
            .get(scope)
            .copied()
            .unwrap_or_default()
            .month;
        WideSpend {
            priced_nanos,
            held_nanos: reserved.held_nanos,
            estimated_nanos: reserved.estimated_nanos,
        }
    }

    pub(super) fn scopes(&self) -> impl Iterator<Item = &Scope> {
        self.totals
            .into_iter()
            .flat_map(|totals| totals.scopes.keys())
            .chain(self.reservations.keys())
    }
}

pub(super) fn configured_scopes(settings: &SpendLimits, scopes: &mut BTreeSet<Scope>) {
    for (configured, scope) in [
        (&settings.alfonso, Scope::Alfonso as fn(String) -> Scope),
        (&settings.project, Scope::Project),
        (&settings.sign_in, Scope::SignIn),
    ] {
        scopes.extend(
            configured
                .iter()
                .filter(|(_, limits)| !limits.is_empty())
                .map(|(id, _)| scope(id.clone())),
        );
    }
}

fn read_record<'a>(key: &MachineId, bytes: &'a [u8]) -> Result<(Record, &'a str), String> {
    let text = std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
    let record = Record::decode(bytes)?;
    if key != &record.computer {
        return Err("fleet totals computer does not match the bucket key".into());
    }
    Ok((record, text))
}

impl SharedState {
    fn fleet_computer(&self) -> Option<MachineId> {
        self.0
            .budget
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .fleet
            .own()
            .cloned()
    }

    fn reset_fleet_hub(&self) {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        published.fleet.published = None;
        published.fleet.read_at_ms = None;
    }

    pub(crate) fn fleet_sync_degraded(&self, settings: &SpendLimits, now: i64) -> bool {
        settings.when_unreachable == crate::config::WhenUnreachable::Stop
            && !self
                .0
                .budget
                .published
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .fleet
                .synced(now)
    }

    /// Whether only an unreadable record of another computer is in the way of the sync.
    pub(crate) fn fleet_record_unreadable(&self, now: i64) -> bool {
        let published = self
            .0
            .budget
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        published.fleet.exchanged(now) && !published.fleet.synced(now)
    }

    /// Use the canonical machine ID from the supervisor, never a caller's route facts.
    pub fn identify_budget_computer(&self, computer: Option<MachineId>) {
        self.identify_budget_computer_at(computer, crate::state::now_ms());
    }

    pub fn identify_budget_computer_from_hello(&self, computer: Option<&str>) {
        self.identify_budget_computer_from_hello_at(computer, crate::state::now_ms());
    }

    pub(super) fn identify_budget_computer_from_hello_at(&self, computer: Option<&str>, now: i64) {
        self.identify_budget_computer_at(computer.and_then(|id| id.parse().ok()), now);
    }

    pub(super) fn identify_budget_computer_at(&self, computer: Option<MachineId>, now: i64) {
        let changed = {
            let desired = self
                .0
                .desired
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut published = self
                .0
                .budget
                .published
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if published.ledger.is_closed() {
                return;
            }
            let retired = computer.as_ref().is_some_and(|id| {
                let moved = published
                    .fleet
                    .history
                    .last()
                    .is_some_and(|entry| entry.computer != id.as_str());
                published
                    .ledger
                    .retire_copied_cards(id.as_str(), moved, now)
            });
            let identified = published
                .fleet
                .identify(computer, now, &desired.config.spend_limits);
            retired || identified
        };
        if changed {
            self.0.budget.wake();
        }
    }

    /// This month's managed allowance usage as last synced by each computer
    /// outside `answered`, for report and Runs reads. Live limits also count
    /// older unsplit records elsewhere to keep enforcing the last known totals.
    pub(crate) fn synced_allowance_usage(
        &self,
        answered: &BTreeSet<String>,
        keys: &[(&str, &str)],
        periods: BudgetPeriods,
    ) -> Vec<BTreeMap<String, Days>> {
        self.0
            .budget
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .fleet
            .counted_remotes()
            .filter(|(computer, record)| {
                record.managed_usage && !answered.contains(computer.as_str())
            })
            .map(|(_, record)| {
                keys.iter()
                    .filter_map(|&(id, unit)| {
                        let days = record.usage_in_month(id, unit, periods)?;
                        Some((id.to_owned(), days))
                    })
                    .collect()
            })
            .collect()
    }

    /// Keep the eligible records from a single instant. Borrow their keys so
    /// planning can check the credential-byte limit before copying any text.
    pub(crate) fn retained_allowance_usage(
        &self,
        periods: BudgetPeriods,
    ) -> Vec<RetainedAllowanceUsage> {
        let records: Vec<_> = {
            let published = self
                .0
                .budget
                .published
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            published
                .fleet
                .counted_remotes()
                .filter(|(_, record)| {
                    record.managed_usage && record.month_start_ms == periods.month.start_ms
                })
                .map(|(id, _)| Arc::clone(&published.fleet.remotes[id]))
                .collect()
        };
        records
            .into_iter()
            .filter_map(|received| {
                let days: Vec<_> = received
                    .record
                    .allowance_usage
                    .values()
                    .map(|row| row.decode_days().filter(|days| !days.is_empty()))
                    .collect();
                days.iter()
                    .any(Option::is_some)
                    .then_some(RetainedAllowanceUsage { received, days })
            })
            .collect()
    }

    pub(crate) fn attested_computer(&self) -> Option<String> {
        self.0
            .budget
            .published
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .fleet
            .own()
            .map(ToString::to_string)
    }

    #[cfg(test)]
    pub(super) fn fleet_totals_record(
        &self,
        now: i64,
        name: Option<String>,
    ) -> Result<Option<Vec<u8>>, String> {
        match self.prepare_fleet_totals(now, name)? {
            Some(record) => self.encode_fleet_totals(&record),
            None => Ok(None),
        }
    }

    /// No record is available until the computer ID and a reconciliation for
    /// the current period are available.
    fn prepare_fleet_totals(
        &self,
        now: i64,
        name: Option<String>,
    ) -> Result<Option<Record>, String> {
        self.prepare_fleet_totals_with_allowances(now, name, PUBLISH_ALLOWANCE_USAGE)
    }

    #[cfg(test)]
    pub(super) fn fleet_totals_record_with_allowances(&self, now: i64) -> Vec<u8> {
        let record = self
            .prepare_fleet_totals_with_allowances(now, None, true)
            .unwrap()
            .unwrap();
        record.encode().unwrap()
    }

    fn prepare_fleet_totals_with_allowances(
        &self,
        now: i64,
        name: Option<String>,
        publish_allowances: bool,
    ) -> Result<Option<Record>, String> {
        let (settings, totals, reservations, zone, computer, replaces, media, usage, paid_extras) = {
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
            let Some(computer) = published.fleet.own().cloned() else {
                return Ok(None);
            };
            let Some(totals) = published.current_totals(now).cloned() else {
                return Ok(None);
            };
            let reservations =
                published
                    .ledger
                    .holds
                    .reservations(&published.matched, totals.periods, now)?;
            let media = published.local_media_record(
                &desired.config.spend_limits.media,
                totals.periods,
                now,
            )?;
            (
                desired.config.spend_limits.clone(),
                totals,
                reservations,
                published.zone,
                computer,
                published.fleet.replaces.clone(),
                media,
                if publish_allowances {
                    published
                        .allowances
                        .keys
                        .iter()
                        .take(record::MAX_ALLOWANCE_KEYS)
                        .map(|(id, key)| {
                            (
                                id.clone(),
                                record::AllowanceUsage::from_days(
                                    &key.setting.unit,
                                    &key.local_days,
                                ),
                            )
                        })
                        .collect()
                } else {
                    BTreeMap::new()
                },
                published.paid_extras.clone(),
            )
        };
        let local = LocalSpend {
            totals: Some(&totals),
            reservations: &reservations,
            periods: totals.periods,
        };
        let build = || {
            let mut record = Record::build(computer, name, now, zone, &settings, &local, media)?;
            record.allowance_usage = usage;
            record.managed_usage = !record.allowance_usage.is_empty();
            record.replaces = replaces;
            let left_out = record.add_unlimited_scopes(&local)?;
            record.add_paid_extras(&paid_extras, local.periods)?;
            Ok((record, left_out))
        };
        let (record, left_out) = build().map_err(|error| match error {
            EncodeError::Invalid(reason) => reason,
            EncodeError::Oversize => unreachable!("size is checked when encoding"),
        })?;
        if left_out > 0 {
            self.report_left_out_scopes(left_out);
        }
        Ok(Some(record))
    }

    fn report_left_out_scopes(&self, left_out: usize) {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !std::mem::replace(&mut published.fleet.reported_left_out, true) {
            tracing::warn!(
                left_out,
                "Spend totals for other computers leave out the smallest scopes without a limit"
            );
        }
    }

    fn encode_fleet_totals(&self, record: &Record) -> Result<Option<Vec<u8>>, String> {
        match record.encode() {
            Ok(bytes) => Ok(Some(bytes)),
            Err(EncodeError::Oversize) => {
                let mut published = self
                    .0
                    .budget
                    .published
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if published.fleet.own() == Some(&record.computer) && !published.fleet.oversize {
                    published.fleet.oversize = true;
                    tracing::warn!("Spend totals exceed the 64 KiB fleet record limit; this computer is unsynced");
                }
                Ok(None)
            }
            Err(EncodeError::Invalid(reason)) => Err(reason),
        }
    }

    /// Accept a record from an authenticated bucket key. Return false for the
    /// local computer or a record older than the one already retained. After an error
    /// the totals of that computer count as unknown.
    pub fn receive_fleet_totals(
        &self,
        key: &MachineId,
        bytes: &[u8],
        now: i64,
    ) -> Result<bool, String> {
        let (record, text) = match read_record(key, bytes) {
            Ok(read) => read,
            Err(error) => {
                self.update_fleet_unreadable(now, |fleet| fleet.note_unreadable(key, bytes, now));
                return Err(error);
            }
        };
        let accepted = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .fleet
            .accept(Received {
                record,
                text: text.into(),
                received_at_ms: now,
            });
        if let Some(usage_may_change) = accepted {
            if usage_may_change {
                self.0.budget.wake();
            }
            self.sample_budget_watch(now);
        }
        Ok(accepted.is_some())
    }

    /// The key of another computer was deleted from the bucket, so no unreadable record
    /// of it is left. Totals that were read before go on counting.
    pub(super) fn note_fleet_key_deleted(&self, key: &MachineId, now: i64) {
        self.update_fleet_unreadable(now, |fleet| fleet.unreadable.remove(key).is_some());
    }

    fn update_fleet_unreadable(&self, now: i64, change: impl FnOnce(&mut FleetTotals) -> bool) {
        let changed = change(
            &mut self
                .0
                .budget
                .published
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .fleet,
        );
        if changed {
            // The computers whose allowance usage is missing can have changed, too.
            self.0.budget.wake();
            self.sample_budget_watch(now);
        }
    }

    /// Acknowledge a successful write of this computer's record to the bucket.
    pub(super) fn note_fleet_totals_published(
        &self,
        written_at_ms: i64,
        published_at_ms: i64,
        name: Option<String>,
    ) {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let fleet = &mut published.fleet;
        if fleet.own.is_some() {
            fleet.published = Some(Publication {
                written_at_ms,
                published_at_ms,
                name,
            });
            fleet.oversize = false;
        }
        drop(published);
        self.sample_budget_watch(published_at_ms);
    }

    /// Acknowledge a successful read of the bucket, including an empty bucket.
    pub(super) fn note_fleet_totals_read(&self, read_at_ms: i64) {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if published.fleet.own.is_some() {
            published.fleet.read_at_ms = Some(read_at_ms);
        }
        drop(published);
        self.sample_budget_watch(read_at_ms);
    }
}
