use std::collections::{BTreeMap, BTreeSet};

use astrocyte_core::budget_holds::ReservedSpend;
use astrocyte_core::budget_totals::{BudgetTotals, Scope};
use cortexkit_role_budget::{Period, MAX_NANOS};
use serde::{Deserialize, Serialize};
use subc_protocol::MachineId;

use super::{admission::wire_amount, BudgetPeriods, SharedState};
use crate::config::SpendLimits;

mod record;
use record::{EncodeError, Record};

const STALE_AFTER_MS: i64 = 5 * 60_000;
const SYNC_WINDOW_MS: i64 = 60_000;

#[derive(Default)]
pub(super) struct FleetTotals {
    own: Option<MachineId>,
    remotes: BTreeMap<MachineId, Received>,
    published: Option<Publication>,
    read_at_ms: Option<i64>,
    oversize: bool,
    reported_missing_id: bool,
}

struct Received {
    record: Record,
    received_at_ms: i64,
}

struct Publication {
    written_at_ms: i64,
    published_at_ms: i64,
}

#[derive(PartialEq, Eq, Serialize)]
pub(super) struct ComputerStatus {
    computer: MachineId,
    this: bool,
    written_at_ms: Option<i64>,
    stale: bool,
    limits_match: bool,
    in_period: bool,
}

impl FleetTotals {
    pub(super) fn own(&self) -> Option<&MachineId> {
        self.own.as_ref()
    }

    fn identify(&mut self, own: Option<MachineId>) {
        if own.is_none() && !self.reported_missing_id {
            self.reported_missing_id = true;
            tracing::info!(
                "Daemon did not provide a machine ID; spend limits use local totals only"
            );
        }
        if self.own != own {
            *self = Self {
                own,
                reported_missing_id: self.reported_missing_id,
                ..Self::default()
            };
        }
    }

    fn accept(&mut self, record: Record, received_at_ms: i64) -> bool {
        let Some(own) = &self.own else { return false };
        if own == &record.computer {
            return false;
        }
        if self.remotes.get(&record.computer).is_some_and(|prior| {
            (record.written_at_ms, received_at_ms)
                < (prior.record.written_at_ms, prior.received_at_ms)
        }) {
            return false;
        }
        self.remotes.insert(
            record.computer.clone(),
            Received {
                record,
                received_at_ms,
            },
        );
        true
    }

    pub(super) fn synced_at_ms(&self) -> Option<i64> {
        Some(
            self.published
                .as_ref()?
                .published_at_ms
                .min(self.read_at_ms?),
        )
    }

    pub(super) fn synced(&self, now: i64) -> bool {
        let fresh = |at| (now.saturating_sub(SYNC_WINDOW_MS)..=now).contains(&at);
        !self.oversize
            && self
                .published
                .as_ref()
                .is_some_and(|publication| fresh(publication.published_at_ms))
            && self.read_at_ms.is_some_and(fresh)
    }

    pub(super) fn computers(
        &self,
        periods: BudgetPeriods,
        settings: &SpendLimits,
        now: i64,
    ) -> impl Iterator<Item = ComputerStatus> + '_ {
        let fingerprint = settings.fingerprint();
        let stale = move |written_at_ms| now.saturating_sub(written_at_ms) > STALE_AFTER_MS;
        self.own
            .iter()
            .map(move |computer| {
                let written_at_ms = self.published.as_ref().map(|record| record.written_at_ms);
                ComputerStatus {
                    computer: computer.clone(),
                    this: true,
                    written_at_ms,
                    stale: written_at_ms.is_some_and(stale),
                    limits_match: true,
                    in_period: true,
                }
            })
            .chain(self.remotes.values().map(move |received| {
                let record = &received.record;
                ComputerStatus {
                    computer: record.computer.clone(),
                    this: false,
                    written_at_ms: Some(record.written_at_ms),
                    stale: stale(record.written_at_ms),
                    limits_match: record.limits_fingerprint == fingerprint,
                    in_period: record.day_start_ms == periods.day.start_ms
                        && record.month_start_ms == periods.month.start_ms,
                }
            }))
    }

    pub(super) fn scopes(&self, periods: BudgetPeriods) -> impl Iterator<Item = &Scope> {
        self.remotes.values().flat_map(move |received| {
            let record = &received.record;
            record.scopes.iter().filter_map(move |(scope, spend)| {
                ((spend.day.is_some() && record.day_start_ms == periods.day.start_ms)
                    || (spend.month.is_some() && record.month_start_ms == periods.month.start_ms))
                    .then_some(scope)
            })
        })
    }

    pub(super) fn contributions<'a>(
        &'a self,
        key: &'a Scope,
        period: &'a Period,
        periods: BudgetPeriods,
    ) -> impl Iterator<Item = (&'a MachineId, Spend)> {
        self.remotes.iter().filter_map(move |(computer, received)| {
            let record = &received.record;
            let scope = record.scopes.get(key)?;
            let spend = match period {
                Period::Day if record.day_start_ms == periods.day.start_ms => scope.day,
                Period::Month if record.month_start_ms == periods.month.start_ms => scope.month,
                _ => None,
            }?;
            Some((computer, spend))
        })
    }

    pub(super) fn counted(&self, key: &Scope, period: Period, periods: BudgetPeriods) -> i128 {
        self.contributions(key, &period, periods)
            .map(|(_, spend)| spend.counted())
            .sum()
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
    priced_nanos: i128,
    held_nanos: i128,
    estimated_nanos: i128,
}

impl WideSpend {
    pub(super) fn as_status(&self) -> Spend {
        Spend {
            priced_nanos: wire_amount(self.priced_nanos).unwrap_or(MAX_NANOS),
            held_nanos: wire_amount(self.held_nanos).unwrap_or(MAX_NANOS),
            estimated_nanos: wire_amount(self.estimated_nanos).unwrap_or(MAX_NANOS),
        }
    }

    fn as_record_spend(&self) -> Result<Option<Spend>, EncodeError> {
        let wire = |nanos| {
            wire_amount(nanos).ok_or_else(|| {
                EncodeError::Invalid("local fleet spend is outside the budget wire range".into())
            })
        };
        let spend = Spend {
            priced_nanos: wire(self.priced_nanos)?,
            held_nanos: wire(self.held_nanos)?,
            estimated_nanos: wire(self.estimated_nanos)?,
        };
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

impl SharedState {
    /// Use the canonical machine ID from the supervisor, never a caller's route facts.
    pub fn identify_budget_computer(&self, computer: Option<MachineId>) {
        self.0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .fleet
            .identify(computer);
    }

    /// Build this computer's fleet record. No record is available until the
    /// computer ID and a reconciliation for the current period are available.
    pub fn fleet_totals_record(&self, now: i64) -> Result<Option<Vec<u8>>, String> {
        let (settings, totals, reservations, zone, computer) = {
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
            let Some(totals) = published.totals.clone().filter(|totals| {
                (totals.periods.day.start_ms..totals.periods.day.resets_at_ms).contains(&now)
            }) else {
                return Ok(None);
            };
            let reservations =
                published
                    .ledger
                    .holds
                    .reservations(&published.matched, totals.periods, now)?;
            (
                desired.config.spend_limits.clone(),
                totals,
                reservations,
                published.zone,
                computer,
            )
        };
        let local = LocalSpend {
            totals: Some(&totals),
            reservations: &reservations,
            periods: totals.periods,
        };
        match Record::build(computer.clone(), now, zone, &settings, &totals, &local) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(EncodeError::Oversize) => {
                let mut published = self
                    .0
                    .budget
                    .published
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if published.fleet.own() == Some(&computer) && !published.fleet.oversize {
                    published.fleet.oversize = true;
                    tracing::warn!("Spend totals exceed the 64 KiB fleet record limit; this computer is unsynced");
                }
                Ok(None)
            }
            Err(EncodeError::Invalid(reason)) => Err(reason),
        }
    }

    /// Accept a record from an authenticated bucket key. Return false for the
    /// local computer or a record older than the one already retained.
    pub fn receive_fleet_totals(
        &self,
        key: &MachineId,
        bytes: &[u8],
        now: i64,
    ) -> Result<bool, String> {
        let record = Record::decode(bytes)?;
        if key != &record.computer {
            return Err("fleet totals computer does not match the bucket key".into());
        }
        let accepted = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .fleet
            .accept(record, now);
        if accepted {
            self.sample_budget_watch(now);
        }
        Ok(accepted)
    }

    /// Acknowledge a successful write of this computer's record to the bucket.
    pub fn note_fleet_totals_published(&self, written_at_ms: i64, published_at_ms: i64) {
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
            });
            fleet.oversize = false;
        }
    }

    /// Acknowledge a successful read of the bucket, including an empty bucket.
    pub fn note_fleet_totals_read(&self, read_at_ms: i64) {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if published.fleet.own.is_some() {
            published.fleet.read_at_ms = Some(read_at_ms);
        }
    }
}
