//! The API keys in the spend limit status whose payer nobody knows. Their calls
//! cost nothing in the ledger and never count toward a limit, so a person has to
//! say how such a key is paid.
//!
//! A background pass counts the calls. Each status reply only checks, in memory,
//! that the vault still holds the key and intake would still not know its payer.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::{MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use astrocyte_core::budget_periods::PeriodBounds;
use astrocyte_core::charge_basis::{count_unknown_calls, unknown_key_uses, vault_plan_key, KeyUse};
use rusqlite::Connection;
use serde::Serialize;

use super::{BudgetPeriods, SharedState};

/// The shortest time between two counts.
const COUNT_INTERVAL: Duration = Duration::from_secs(5 * 60);
const MAX_LISTED: usize = 20;

/// The calls of one month through the keys whose payer was unknown when they
/// were counted.
pub(super) struct Counts {
    month: PeriodBounds,
    keys: Vec<CountedKey>,
}

struct CountedKey {
    key: KeyUse,
    /// The plan that the vault's history names for the key. Intake reads it
    /// from the store, which a status reply must not do.
    plan_key: Option<String>,
    calls: i64,
}

pub(super) struct MonthPayers {
    pub(super) month: PeriodBounds,
    pub(super) payers: Vec<UnknownPayer>,
}

#[derive(PartialEq, Eq, Serialize)]
pub(super) struct UnknownPayer {
    credential_id: String,
    calls_this_month: i64,
}

impl SharedState {
    /// The listed keys with their calls in the counted month, or `None` before
    /// a count and while nothing can be said about who pays.
    pub(super) fn unknown_payers(&self, now: i64) -> Option<MonthPayers> {
        let counts = self.unknown_payer_counts();
        let counts = counts.as_ref()?;
        // A key can be counted once for each provider its calls named.
        let mut calls = BTreeMap::<&str, i64>::new();
        for counted in &counts.keys {
            if self.held_key_has_unknown_payer(&counted.key, counted.plan_key.as_deref(), now) {
                *calls.entry(&counted.key.credential).or_default() += counted.calls;
            }
        }
        // Check this last. If the catalog's facts are dropped while the keys are
        // being checked, the ones checked after that look unknown.
        if !self.can_tell_unknown_payers() {
            return None;
        }
        let mut payers: Vec<_> = calls
            .into_iter()
            .map(|(credential, calls)| UnknownPayer {
                credential_id: credential.to_owned(),
                calls_this_month: calls,
            })
            .collect();
        // The sort is stable, so keys with equal counts stay in id order.
        payers.sort_by_key(|payer| Reverse(payer.calls_this_month));
        payers.truncate(MAX_LISTED);
        Some(MonthPayers {
            month: counts.month,
            payers,
        })
    }

    /// Count again if the last count is old enough. While nothing can be said
    /// about who pays, nothing is read and the count stays due.
    pub(super) fn count_unknown_payers_when_due(&self, now: i64, due: &mut Instant) {
        if Instant::now() < *due || !self.can_tell_unknown_payers() {
            return;
        }
        if let Err(error) = self.count_unknown_payers(now) {
            tracing::warn!(%error, "could not count the calls of API keys with an unknown payer");
        }
        *due = Instant::now() + COUNT_INTERVAL;
    }

    fn count_unknown_payers(&self, now: i64) -> Result<(), String> {
        let zone = self.allowance_time_zone().zone();
        let month = BudgetPeriods::at(now, zone)
            .ok_or("could not resolve the current month")?
            .month;
        let keys = self.with_budget_reader(|conn| {
            self.read_unknown_payers(conn, month, now)
                .map_err(|error| error.to_string())
        })?;
        *self.unknown_payer_counts() = Some(Counts { month, keys });
        Ok(())
    }

    /// Reading the calls of a month costs table rows, so it runs only when one
    /// of the month's keys is in the vault and has an unknown payer now.
    fn read_unknown_payers(
        &self,
        conn: &Connection,
        month: PeriodBounds,
        now: i64,
    ) -> rusqlite::Result<Vec<CountedKey>> {
        let mut open = Vec::new();
        let mut plan_keys = Vec::new();
        for key in unknown_key_uses(conn, month)? {
            let plan_key = read_plan_key(conn, &key, now)?;
            if self.held_key_has_unknown_payer(&key, plan_key.as_deref(), now) {
                open.push(key);
                plan_keys.push(plan_key);
            }
        }
        let calls = count_unknown_calls(conn, month, &open)?;
        Ok(open
            .into_iter()
            .zip(plan_keys)
            .zip(calls)
            .map(|((key, plan_key), calls)| CountedKey {
                key,
                plan_key,
                calls,
            })
            .collect())
    }

    /// Read again which plans the counted keys have, after a vault listing. A
    /// catalog fact about a newly named plan then removes the key from the next
    /// status reply, without waiting for the next count.
    pub(crate) fn refresh_unknown_payer_plans(&self, now: i64) -> Result<(), String> {
        let keys: Vec<_> = match self.unknown_payer_counts().as_ref() {
            Some(counts) => counts.keys.iter().map(|key| key.key.clone()).collect(),
            None => return Ok(()),
        };
        if keys.is_empty() {
            return Ok(());
        }
        let plan_keys = self
            .with_read_op(|conn| {
                keys.iter()
                    .map(|key| read_plan_key(conn, key, now))
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|error| ("internal".into(), error.to_string()))
            })
            .map_err(|(_, error)| error)?;
        if let Some(counts) = self.unknown_payer_counts().as_mut() {
            // A count can have replaced the keys meanwhile, with their plans.
            for (key, plan_key) in keys.iter().zip(plan_keys) {
                for counted in counts.keys.iter_mut().filter(|counted| counted.key == *key) {
                    counted.plan_key.clone_from(&plan_key);
                }
            }
        }
        Ok(())
    }

    fn unknown_payer_counts(&self) -> MutexGuard<'_, Option<Counts>> {
        self.0
            .budget
            .unknown_payers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

fn read_plan_key(conn: &Connection, key: &KeyUse, now: i64) -> rusqlite::Result<Option<String>> {
    match &key.provider {
        Some(provider) => vault_plan_key(conn, &key.credential, provider, now),
        None => Ok(None),
    }
}
