use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included};

use rusqlite::Connection;

use crate::subscription::PlanLedger;
use crate::vault_plan::{self, VaultPlan};

use super::{PoolLogin, Seat};

#[derive(Debug)]
pub(in crate::multiplier) struct VaultPlanTimeline {
    states: BTreeMap<i64, LoginPlans>,
}

impl VaultPlanTimeline {
    pub(in crate::multiplier) fn capture(
        tx: &Connection,
        bounds: (i64, i64),
    ) -> rusqlite::Result<Self> {
        Self::capture_people(tx, bounds, &BTreeSet::new())
    }

    /// `split` are the accounts with readings by person, whose people's plans
    /// and sign-ins are captured, too.
    pub(super) fn capture_people(
        tx: &Connection,
        (start, end): (i64, i64),
        split: &BTreeSet<String>,
    ) -> rusqlite::Result<Self> {
        let presence = vault_plan::Presence::load(tx)?;
        // Vault's snapshot uses an exclusive bound. The plan starting at a
        // reading or call's instant is already effective for that input.
        let boundaries = vault_plan::boundaries_between(tx, start, end.saturating_add(1))?;
        // A sign-in that comes or goes can change how many people share its
        // account.
        let boundaries: BTreeSet<_> = boundaries
            .into_iter()
            .chain(presence.changes_between(start, end.saturating_add(1)))
            .collect();
        let mut states = BTreeMap::new();
        for at in std::iter::once(start).chain(boundaries) {
            let history = vault_plan::at(tx, at.saturating_add(1))?;
            let shared = vault_plan::shared_accounts(&history, |credential| {
                presence.stated_at(credential, at)
            });
            let plans = LoginPlans::from_history(history, &shared, split);
            if states
                .last_key_value()
                .is_none_or(|(_, previous)| *previous != plans)
            {
                states.insert(at, plans);
            }
        }
        Ok(Self { states })
    }

    pub(in crate::multiplier) fn plan_at(
        &self,
        ledger: PlanLedger,
        login: &str,
        at_ms: i64,
    ) -> Option<&str> {
        self.states
            .range(..=at_ms)
            .next_back()?
            .1
            .get(ledger, login)
    }

    fn state_at(&self, at_ms: i64) -> Option<&LoginPlans> {
        Some(self.states.range(..=at_ms).next_back()?.1)
    }

    pub(super) fn login_plan_at(&self, login: &PoolLogin, at_ms: i64) -> Option<&str> {
        self.state_at(at_ms)?.login(login)
    }

    /// The plan a reading of this series falls under, and whether the reading
    /// is of an account as a whole although the vault states several people
    /// for it. `account` is set for a series of a whole account.
    pub(super) fn series_plan_at(
        &self,
        login: &PoolLogin,
        account: Option<&str>,
        at_ms: i64,
    ) -> Option<(&str, bool)> {
        self.state_at(at_ms)?.series(login, account)
    }

    /// The person who was signed in with this credential.
    pub(super) fn seat_at(&self, credential: &str, at_ms: i64) -> Option<&Seat> {
        self.state_at(at_ms)?.sign_ins.get(credential)
    }

    pub(super) fn boundaries(&self, from: i64, to: i64) -> impl Iterator<Item = i64> + '_ {
        self.states
            .range((Excluded(from), Excluded(to)))
            .map(|(&at, _)| at)
    }

    pub(super) fn unchanged(
        &self,
        login: &PoolLogin,
        account: Option<&str>,
        (from, to): (i64, i64),
        plan: (&str, bool),
    ) -> bool {
        self.states
            .range((Excluded(from), Included(to)))
            .all(|(_, state)| state.series(login, account) == Some(plan))
    }

    /// Look up donor metadata only in periods when the donor held this plan.
    pub(super) fn plan_periods<'a>(
        &'a self,
        login: &'a PoolLogin,
        plan: &'a str,
    ) -> impl Iterator<Item = (i64, Option<i64>)> + 'a {
        let mut states = self.states.iter().peekable();
        std::iter::from_fn(move || {
            while let Some((&start, state)) = states.next() {
                if state.login(login) == Some(plan) {
                    return Some((start, states.peek().map(|(&end, _)| end)));
                }
            }
            None
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
struct LoginPlans {
    accounts: BTreeMap<String, String>,
    credentials: BTreeMap<String, String>,
    /// The plan of each account for which the vault states several people.
    /// It says in which rows a series of the whole account is missing, and
    /// never whose calls they are.
    merged: BTreeMap<String, String>,
    /// Plans and sign-ins of the people of accounts with readings by person.
    seats: BTreeMap<Seat, String>,
    sign_ins: BTreeMap<String, Seat>,
}

impl LoginPlans {
    fn from_history(
        mut history: Vec<VaultPlan>,
        shared: &BTreeSet<String>,
        split: &BTreeSet<String>,
    ) -> Self {
        let mut credentials: BTreeMap<_, _> = history
            .iter()
            .filter(|row| row.account_id.is_none())
            .filter_map(|row| Some((row.credential_id.clone(), row.plan_key.clone()?)))
            .collect();
        // Real vault facts replace a seeded plan even when the vault puts the
        // account under a different provider. Keep ambiguous accounts out.
        let stated: BTreeSet<_> = history
            .iter()
            .filter(|row| {
                row.source != "config" && (row.provider.is_some() || row.plan_key.is_some())
            })
            .filter_map(|row| row.account_id.clone())
            .collect();
        history.retain(|row| {
            row.account_id.as_ref().is_some_and(|id| {
                (row.source != "config" || !stated.contains(id))
                    && (row.provider.is_some() || row.plan_key.is_some())
            })
        });
        let mut providers = BTreeMap::<&str, BTreeSet<&str>>::new();
        for row in &history {
            if let (Some(id), Some(provider)) = (&row.account_id, &row.provider) {
                providers.entry(id).or_default().insert(provider);
            }
        }
        let one_provider = |id: &str| providers.get(id).is_none_or(|keys| keys.len() <= 1);
        let (winners, differences) = vault_plan::account_winners(&history, shared);
        let ambiguous: BTreeSet<_> = differences
            .iter()
            .filter(|row| row.ambiguous)
            .map(|row| row.account_id.as_str())
            .collect();
        let mut accounts = BTreeMap::new();
        let mut merged = BTreeMap::<String, (i64, &str, &str)>::new();
        for row in &winners {
            let (Some(id), Some(plan)) = (&row.account_id, &row.plan_key) else {
                continue;
            };
            if !one_provider(id) {
                continue;
            }
            if shared.contains(id) {
                // All sign-ins of one person are on that person's plan.
                let own = history.iter().filter(|other| {
                    other.account_id == row.account_id && other.person() == row.person()
                });
                credentials.extend(own.map(|own| (own.credential_id.clone(), plan.clone())));
                let latest = (
                    row.effective_from_ms,
                    row.credential_id.as_str(),
                    plan.as_str(),
                );
                merged
                    .entry(id.clone())
                    .and_modify(|found| *found = latest.max(*found))
                    .or_insert(latest);
            } else if !ambiguous.contains(id.as_str()) {
                credentials.insert(row.credential_id.clone(), plan.clone());
                accounts.insert(id.clone(), plan.clone());
            }
        }
        let seat = |row: &VaultPlan| {
            Some(Seat {
                account: row.account_id.clone().filter(|id| split.contains(id))?,
                person: row.person()?.to_owned(),
            })
        };
        // Each person has a plan here even while the vault states only one of
        // them: the readings already show that the account is shared.
        let (people, _) = if split.is_empty() {
            Default::default()
        } else {
            vault_plan::account_winners(&history, split)
        };
        Self {
            accounts,
            credentials,
            merged: merged
                .into_iter()
                .map(|(id, (_, _, plan))| (id, plan.to_owned()))
                .collect(),
            seats: people
                .iter()
                .filter_map(|row| Some((seat(row)?, row.plan_key.clone()?)))
                .filter(|(seat, _)| one_provider(&seat.account))
                .collect(),
            sign_ins: history
                .iter()
                .filter_map(|row| Some((row.credential_id.clone(), seat(row)?)))
                .collect(),
        }
    }

    fn login(&self, login: &PoolLogin) -> Option<&str> {
        match &login.seat {
            Some(seat) => self.seats.get(seat).map(String::as_str),
            None => self.get(login.ledger, &login.id),
        }
    }

    fn series(&self, login: &PoolLogin, account: Option<&str>) -> Option<(&str, bool)> {
        self.login(login).map(|plan| (plan, false)).or_else(|| {
            let plan = self.merged.get(account?)?;
            Some((plan.as_str(), true))
        })
    }

    fn get(&self, ledger: PlanLedger, login: &str) -> Option<&str> {
        match ledger {
            PlanLedger::Account => &self.accounts,
            PlanLedger::Credential => &self.credentials,
        }
        .get(login)
        .map(String::as_str)
    }
}

#[cfg(test)]
#[path = "history_tests.rs"]
mod tests;
