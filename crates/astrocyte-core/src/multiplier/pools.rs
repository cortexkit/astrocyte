//! Read-time quota coverage and the per-plan longest-window choice.

use std::collections::{BTreeMap, BTreeSet};

use fusiform_protocol::QuotaPoolWire;

use crate::{
    capacity::WindowModelScope,
    quota_series::{SeriesKind, SeriesLogin},
    sign_in_names::catalog_provider,
    subscription::PlanLedger,
};

use super::{clean, fleet::MultiplierHoursRequest, PoolScope, HOUR_MS};

mod calls;
mod capture;
mod history;
mod inheritance;
mod rows;
#[cfg(test)]
pub(super) use rows::empty_row;

pub use calls::{
    capture_pool_calls, capture_pool_day, resolve_pool_models, PoolCall, PoolCallSelection,
    PoolDayCapture, PoolModelIdentities,
};
pub use capture::capture_pool_readings;
pub(in crate::multiplier) use history::VaultPlanTimeline;
pub use rows::{compute_fleet_pool_observations, compute_pool_observations};

/// One person of an account that several people share.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Seat {
    pub account: String,
    pub person: String,
}

/// Account and credential counters use separate identity namespaces.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PoolLogin {
    pub ledger: PlanLedger,
    pub id: String,
    /// The person whose counter this is, when the account's readings are
    /// stored by person. All of a person's sign-ins are this one login, and
    /// `id` is the smallest of them. The person tells two logins apart, because
    /// a sign-in can pass from one person to another.
    pub seat: Option<Seat>,
}

impl PoolLogin {
    /// The stored series of this login's readings.
    fn series(&self) -> SeriesLogin {
        let (kind, identity, person) = match (&self.seat, self.ledger) {
            (Some(seat), _) => (SeriesKind::Person, &seat.account, seat.person.clone()),
            (None, PlanLedger::Account) => (SeriesKind::Account, &self.id, String::new()),
            (None, PlanLedger::Credential) => (SeriesKind::Credential, &self.id, String::new()),
        };
        SeriesLogin {
            kind,
            identity: identity.clone(),
            person,
        }
    }
}

pub(super) fn call_logins<'a>(
    aliases: &'a crate::vault_plan::VaultAliases,
    account: Option<&'a str>,
    payer: Option<&'a str>,
) -> impl Iterator<Item = (PlanLedger, &'a str)> {
    call_logins_with_fallback(aliases, account, payer, None)
}

fn call_logins_with_fallback<'a>(
    aliases: &'a crate::vault_plan::VaultAliases,
    account: Option<&'a str>,
    payer: Option<&'a str>,
    remote_alias: Option<&'a str>,
) -> impl Iterator<Item = (PlanLedger, &'a str)> {
    [
        payer
            .filter(|id| !id.is_empty())
            .map(|id| (PlanLedger::Credential, id)),
        account
            .and_then(|id| aliases.unique_login(id).or(remote_alias))
            .map(|id| (PlanLedger::Credential, id)),
        crate::subscription::plan_lookup_key(account, payer),
    ]
    .into_iter()
    .flatten()
}

#[derive(Debug, Clone, PartialEq)]
pub struct PoolReading {
    pub fetched_at_instant_ns: i64,
    pub used_percent: f64,
    pub resets_at: Option<String>,
    pub window_minutes: Option<i64>,
    /// Effective catalog provider for this computation, not the quota provider.
    pub api_provider: Option<String>,
    /// Effective for this computation, including any pre-cut inheritance.
    pub model_scope: Option<WindowModelScope>,
}

impl PoolReading {
    pub fn fetched_at_ms(&self) -> i64 {
        self.fetched_at_instant_ns.div_euclid(super::NANOS_PER_MS)
    }
}

#[derive(Debug)]
struct Stream {
    login: PoolLogin,
    pool_id: String,
    window_pool_key: String,
    readings: Vec<PoolReading>,
    scope_conflicts: BTreeSet<i64>,
    reading_conflicts: BTreeSet<i64>,
}

impl Stream {
    /// The account, for readings of an account as a whole.
    fn account(&self) -> Option<&str> {
        (self.login.ledger == PlanLedger::Account && self.login.seat.is_none())
            .then_some(self.login.id.as_str())
    }
}

/// When an account's readings changed between the whole account and its people:
/// the first instant of each stretch, and whether it is by person.
type Stretches = Vec<(i64, bool)>;

fn stretches(streams: &[Stream]) -> BTreeMap<String, Stretches> {
    let split: BTreeSet<_> = streams
        .iter()
        .filter_map(|stream| Some(&stream.login.seat.as_ref()?.account))
        .collect();
    split
        .into_iter()
        .map(|account| {
            let mut readings: Vec<_> = streams
                .iter()
                .filter_map(|stream| match &stream.login.seat {
                    Some(seat) => (seat.account == *account).then_some((stream, true)),
                    None => (stream.account() == Some(account)).then_some((stream, false)),
                })
                .flat_map(|(stream, by_person)| {
                    stream
                        .readings
                        .iter()
                        .map(move |reading| (reading.fetched_at_instant_ns, by_person))
                })
                .collect();
            readings.sort_unstable();
            readings.dedup_by_key(|(_, by_person)| *by_person);
            (account.clone(), readings)
        })
        .collect()
}

/// Owned inputs from the provider day's read transaction. No catalog facts
/// are needed until after the transaction has closed.
#[derive(Debug)]
pub struct PoolReadingCapture {
    pub quota_provider: String,
    pub interval_start_ms: i64,
    pub interval_end_ms: i64,
    streams: Vec<Stream>,
    history: history::VaultPlanTimeline,
    logins: BTreeMap<PoolLogin, PoolLogin>,
    aliases: crate::vault_plan::VaultAliases,
    /// Only of accounts with readings by person.
    stretches: BTreeMap<String, Stretches>,
}

impl PoolReadingCapture {
    /// The vault plan at the instant of a reading or call. The timeline covers
    /// the captured interval and any readings used to anchor its counters.
    pub fn plan_at(&self, ledger: PlanLedger, login: &str, at_ms: i64) -> Option<&str> {
        self.history.plan_at(ledger, login, at_ms)
    }

    /// The interval clips its first and last hour implicitly. Only interior
    /// plan changes need explicit cuts to map a remote slice to one plan.
    pub fn multiplier_hours_request(&self, snapshot_at_ms: i64) -> MultiplierHoursRequest {
        MultiplierHoursRequest {
            provider: self.quota_provider.clone(),
            interval_start_ms: self.interval_start_ms,
            interval_end_ms: self.interval_end_ms,
            snapshot_at_ms,
            cuts_ms: self
                .history
                .boundaries(self.interval_start_ms, self.interval_end_ms)
                .filter(|at| at.rem_euclid(HOUR_MS) != 0)
                .collect(),
        }
    }

    fn stream_login<'a>(&'a self, raw: &'a PoolLogin) -> &'a PoolLogin {
        self.logins.get(raw).unwrap_or(raw)
    }

    /// Whether the account's counters are its people's at this instant. The
    /// time before the first reading belongs to the first stretch.
    fn by_person_at(&self, account: &str, at_ms: i64) -> bool {
        let at_ns = super::clamp_nanos(super::millis_to_nanos(at_ms));
        self.stretches.get(account).is_some_and(|stretches| {
            let next = stretches.partition_point(|(from, _)| *from <= at_ns);
            stretches
                .get(next.saturating_sub(1))
                .is_some_and(|(_, by_person)| *by_person)
        })
    }

    /// Whether the account was read in the other form between two readings of
    /// this stream. They are then in different stretches, whose counters are
    /// never compared.
    fn interrupted(&self, stream: &Stream, from: &PoolReading, to: &PoolReading) -> bool {
        let (account, by_person) = match (&stream.login.seat, stream.account()) {
            (Some(seat), _) => (seat.account.as_str(), true),
            (None, Some(account)) => (account, false),
            (None, None) => return false,
        };
        self.stretches.get(account).is_some_and(|stretches| {
            let next = stretches.partition_point(|(at, _)| *at <= from.fetched_at_instant_ns);
            stretches[next..]
                .iter()
                .take_while(|(at, _)| *at < to.fetched_at_instant_ns)
                .any(|(_, other)| *other != by_person)
        })
    }

    fn display_login<'a>(&'a self, plan: &str, login: &'a PoolLogin) -> (PlanLedger, &'a str) {
        if let Some(seat) = &login.seat {
            return (PlanLedger::Account, &seat.account);
        }
        if login.ledger == PlanLedger::Credential {
            if let Some(account) = plan
                .split_once('/')
                .and_then(|(provider, _)| self.aliases.current(provider, &login.id))
            {
                return (PlanLedger::Account, account);
            }
        }
        (login.ledger, &login.id)
    }
}

/// Why an account is left out: its readings are of the account as a whole while
/// the vault states several people for it, so the counter is a mix of theirs.
pub(super) const MERGED_WORKSPACE: &str = "merged_workspace";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolDiagnostic {
    ScopeUnstated,
    ScopeChanged,
    WindowChanged,
    PoolListMissing,
    WindowTie,
    ReadingConflict,
    MergedWorkspace,
}

impl PoolDiagnostic {
    pub fn code(self) -> &'static str {
        match self {
            Self::ScopeUnstated => "scope_unstated",
            Self::ScopeChanged => "scope_changed",
            Self::WindowChanged => "window_changed",
            Self::PoolListMissing => "pool_list_missing",
            Self::WindowTie => "window_tie",
            Self::ReadingConflict => "pool_reading_conflict",
            Self::MergedWorkspace => MERGED_WORKSPACE,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PoolCoverage<'a> {
    All,
    Subset(&'a [String]),
}

impl PoolCoverage<'_> {
    /// Check a model ID against the pool's coverage without substituting a
    /// different model for pricing.
    pub fn covers_model(&self, catalog_id: Option<&str>) -> bool {
        match self {
            Self::All => true,
            Self::Subset(models) => {
                catalog_id.is_some_and(|id| models.iter().any(|model| model == id))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PoolReadingRun<'a> {
    pub login: &'a PoolLogin,
    /// Consecutive readings assigned to this plan, including any pre-interval
    /// readings needed to establish the counter's high-water mark. Do not
    /// form pairs across separate runs of the same login.
    pub readings: &'a [PoolReading],
}

#[derive(Debug, Clone, PartialEq)]
pub struct PlannedPool<'a> {
    pub quota_provider: &'a str,
    pub plan: &'a str,
    pub pool_id: &'a str,
    pub window_pool_key: &'a str,
    pub pool_scope: PoolScope,
    pub catalog_provider: Option<&'a str>,
    pub pool_models: Option<&'a [String]>,
    pub pool_models_at_ms: Option<i64>,
    pub window_minutes: i64,
    pub diagnostic: Option<PoolDiagnostic>,
    pub reading_runs: Vec<PoolReadingRun<'a>>,
    /// Accounts left out as [`PoolDiagnostic::MergedWorkspace`].
    pub merged: BTreeSet<&'a str>,
}

impl<'a> PlannedPool<'a> {
    /// The catalog's name for the provider whose quota this is. Readings that
    /// state no provider leave it to the plan, whose key begins with it.
    pub(super) fn provider(&self) -> &'a str {
        let stated = self.catalog_provider.unwrap_or_else(|| {
            self.plan
                .split_once('/')
                .map_or(self.plan, |(provider, _)| provider)
        });
        catalog_provider(stated)
    }

    /// Only a measured window or a tie has known coverage and one duration.
    pub fn coverage(&self) -> Option<PoolCoverage<'a>> {
        if !matches!(self.diagnostic, None | Some(PoolDiagnostic::WindowTie)) {
            return None;
        }
        match self.pool_scope {
            PoolScope::All => Some(PoolCoverage::All),
            PoolScope::Subset => self.pool_models.map(PoolCoverage::Subset),
            PoolScope::Unknown => None,
        }
    }
}

#[derive(Default)]
struct PoolShape<'a> {
    runs: Vec<PoolReadingRun<'a>>,
    scopes: [bool; 3],
    scope_conflict: bool,
    reading_conflict: bool,
    minutes: BTreeSet<Option<i64>>,
    api_providers: BTreeSet<Option<&'a str>>,
    newest_duration: Option<(i64, i64)>,
    newest_key: Option<(i64, &'a str)>,
    merged: BTreeSet<&'a str>,
}

impl<'a> PoolShape<'a> {
    fn observe(&mut self, reading: &'a PoolReading, stream: &'a Stream) {
        let instant = reading.fetched_at_instant_ns;
        self.scope_conflict |= stream.scope_conflicts.contains(&instant);
        self.scopes[match reading.model_scope {
            None => 0,
            Some(WindowModelScope::All) => 1,
            Some(WindowModelScope::Subset) => 2,
        }] = true;
        let minutes = reading.window_minutes.filter(|minutes| *minutes > 0);
        self.minutes.insert(minutes);
        self.api_providers
            .insert(reading.api_provider.as_deref().filter(|id| !id.is_empty()));
        if let Some(minutes) = minutes {
            self.newest_duration = self.newest_duration.max(Some((instant, minutes)));
        }
        self.newest_key = self
            .newest_key
            .max(Some((instant, &stream.window_pool_key)));
    }

    fn classify(
        self,
        capture: &'a PoolReadingCapture,
        plan: &'a str,
        pool_id: &'a str,
        lists: &BTreeMap<(&str, &str), &'a [String]>,
    ) -> Option<PlannedPool<'a>> {
        use PoolDiagnostic::{
            PoolListMissing, ReadingConflict, ScopeChanged, ScopeUnstated, WindowChanged,
        };

        let (_, window_minutes) = self.newest_duration?;
        let (_, window_pool_key) = self.newest_key?;
        let (pool_scope, mut diagnostic) = match self.scopes {
            _ if self.reading_conflict => (PoolScope::Unknown, Some(ReadingConflict)),
            _ if self.scope_conflict => (PoolScope::Unknown, Some(ScopeChanged)),
            [true, _, _] => (PoolScope::Unknown, Some(ScopeUnstated)),
            [false, true, true] => (PoolScope::Unknown, Some(ScopeChanged)),
            [false, false, true] => (PoolScope::Subset, None),
            _ => (PoolScope::All, None),
        };
        let subset = pool_scope == PoolScope::Subset;
        // The whole pool must agree on one catalog provider before a list
        // can define its coverage. A missing value cannot certify that match.
        let catalog_provider = if self.api_providers.len() == 1 {
            self.api_providers.first().copied().flatten()
        } else {
            None
        };
        let pool_models = catalog_provider
            .filter(|_| subset)
            .and_then(|provider| lists.get(&(provider, pool_id)).copied());
        if diagnostic.is_none() {
            if self.minutes.len() > 1 {
                diagnostic = Some(WindowChanged);
            } else if subset && pool_models.is_none() {
                diagnostic = Some(PoolListMissing);
            }
        }
        Some(PlannedPool {
            quota_provider: &capture.quota_provider,
            plan,
            pool_id,
            window_pool_key,
            pool_scope,
            catalog_provider,
            pool_models,
            pool_models_at_ms: subset.then_some(capture.interval_end_ms),
            window_minutes,
            diagnostic,
            reading_runs: self.runs,
            merged: self.merged,
        })
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum CoverageKey<'a> {
    All,
    Subset(BTreeSet<&'a str>),
}

fn closing_reading(readings: &[PoolReading], end: usize) -> Option<usize> {
    readings.get(end)?;
    let opener = readings.get(end.checked_sub(1)?)?;
    let Some(minutes) = opener.window_minutes.filter(|minutes| *minutes > 0) else {
        return Some(end);
    };
    let tolerance = clean::reset_tolerance_ms(minutes);
    let mut horizon = clean::ResetHorizon::default();
    let mut last_accepted = opener;
    let mut accept = |r: &PoolReading| horizon.accept(r.resets_at.as_deref(), tolerance).is_some();
    for reading in &readings[..end] {
        if accept(reading) {
            last_accepted = reading;
        }
    }
    // An unchanged counter in the same reset period can certify a long gap.
    // After rejecting a stale closer, only look within the ordinary gap.
    if accept(&readings[end]) {
        return Some(end);
    }
    let deadline = last_accepted
        .fetched_at_instant_ns
        .saturating_add(clean::MAX_GAP_MS * super::NANOS_PER_MS);
    readings[end + 1..]
        .iter()
        .take_while(|r| r.fetched_at_instant_ns <= deadline)
        .position(accept)
        .map(|offset| end + 1 + offset)
}

/// Select pool rows using the quota lists returned for `interval_end_ms`.
/// Coverage equality uses sets, but the recorded subset list retains the
/// catalog's original values. No network or database access happens here.
pub fn plan_pools<'a>(
    capture: &'a PoolReadingCapture,
    quota_pools: &'a [QuotaPoolWire],
) -> Vec<PlannedPool<'a>> {
    let lists = quota_pools
        .iter()
        .filter(|pool| !pool.models.is_empty())
        .map(|pool| {
            (
                (pool.provider_id.as_str(), pool.pool_id.as_str()),
                pool.models.as_slice(),
            )
        })
        .collect();
    let mut shapes = PoolShapes::new();
    // Shapes of accounts whose readings mix several people. They never change
    // another account's row, and have one only if no other account does.
    let mut merged_shapes = PoolShapes::new();
    for stream in &capture.streams {
        let login = capture.stream_login(&stream.login);
        let account = stream.account();
        let plan_at = |reading: &PoolReading| {
            capture
                .history
                .series_plan_at(login, account, reading.fetched_at_ms())
        };
        for readings in stream.readings.chunk_by(|a, b| {
            plan_at(a).is_some_and(|plan| {
                plan_at(b) == Some(plan)
                    && capture.history.unchanged(
                        login,
                        account,
                        (a.fetched_at_ms(), b.fetched_at_ms()),
                        plan,
                    )
                    && !capture.interrupted(stream, a, b)
            })
        }) {
            let Some((plan, merged)) = plan_at(&readings[0]) else {
                continue;
            };
            let from = readings.partition_point(|r| r.fetched_at_ms() < capture.interval_start_ms);
            let to = readings.partition_point(|r| r.fetched_at_ms() < capture.interval_end_ms);
            // A pair needs an opener before the end and a closer at or after
            // the start. A reset exactly at the start still enters the counter.
            let pair_start = from.saturating_sub(1);
            let closer = closing_reading(readings, to);
            let pair_end = closer.map_or(to, |index| index + 1);
            if pair_end.saturating_sub(pair_start) < 2 {
                continue;
            }
            let shapes = if merged {
                &mut merged_shapes
            } else {
                &mut shapes
            };
            let shape = shapes.entry((plan, &stream.pool_id)).or_default();
            if merged {
                shape.merged.extend(account);
            }
            shape.reading_conflict |= stream
                .reading_conflicts
                .range(
                    readings[0].fetched_at_instant_ns
                        ..=readings[pair_end - 1].fetched_at_instant_ns,
                )
                .next()
                .is_some();
            for reading in readings[pair_start..to]
                .iter()
                .chain(closer.map(|index| &readings[index]))
            {
                shape.observe(reading, stream);
            }
            shape.runs.push(PoolReadingRun {
                login,
                readings: &readings[..pair_end],
            });
        }
    }
    let mut pools = select_longest(capture, shapes, &lists);
    let measured = pools.len();
    for mut left_out in select_longest(capture, merged_shapes, &lists) {
        let mut others = false;
        for pool in &mut pools[..measured] {
            if pool.plan == left_out.plan {
                pool.merged.append(&mut left_out.merged.clone());
                others = true;
            }
        }
        if !others {
            left_out.reading_runs.clear();
            left_out.diagnostic = Some(PoolDiagnostic::MergedWorkspace);
            pools.push(left_out);
        }
    }
    pools.sort_unstable_by_key(|pool| (pool.plan, pool.pool_id));
    pools
}

type PoolShapes<'a> = BTreeMap<(&'a str, &'a str), PoolShape<'a>>;

fn select_longest<'a>(
    capture: &'a PoolReadingCapture,
    shapes: PoolShapes<'a>,
    lists: &BTreeMap<(&str, &str), &'a [String]>,
) -> Vec<PlannedPool<'a>> {
    let mut pools = Vec::new();
    let mut longest = BTreeMap::<(&str, CoverageKey<'a>), Vec<PlannedPool<'a>>>::new();
    for ((plan, id), shape) in shapes {
        let Some(pool) = shape.classify(capture, plan, id, lists) else {
            continue;
        };
        let key = match pool.coverage() {
            Some(PoolCoverage::All) => CoverageKey::All,
            Some(PoolCoverage::Subset(models)) => {
                CoverageKey::Subset(models.iter().map(String::as_str).collect())
            }
            None => {
                pools.push(pool);
                continue;
            }
        };
        let best = longest.entry((plan, key)).or_default();
        if let Some(previous) = best.first() {
            match pool.window_minutes.cmp(&previous.window_minutes) {
                std::cmp::Ordering::Less => continue,
                std::cmp::Ordering::Equal => (),
                std::cmp::Ordering::Greater => best.clear(),
            }
        }
        best.push(pool);
    }
    for mut best in longest.into_values() {
        if best.len() > 1 {
            for pool in &mut best {
                pool.diagnostic = Some(PoolDiagnostic::WindowTie);
            }
        }
        pools.extend(best);
    }
    pools
}

#[cfg(test)]
mod tests;
