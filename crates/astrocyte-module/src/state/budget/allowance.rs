use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use astrocyte_core::{
    allowance::{
        day_fractions, format_quantity, read_usage, DayFractions, Days, KeyUsage, LinkedUsage,
        RecentPrice, Setting,
    },
    budget_holds::AllowanceGrant,
    catalog_client::CatalogClientError,
    fact::ChargeBasis,
};
use chrono::DateTime;
use serde::Serialize;

use super::{fleet::FleetTotals, BudgetPeriods, BudgetTimezone, Published, SharedState};

/// The units that each provider bills in, as the Model Catalog last said.
#[derive(Default)]
pub(super) struct CatalogUnits {
    pub(super) providers: BTreeMap<String, ProviderUnits>,
    /// Providers whose last read failed. It is logged once until one succeeds.
    failing: BTreeSet<String>,
}

pub(super) struct ProviderUnits {
    /// The rates version of the answer, or `None` when it must be read again. Until
    /// then it still counts: a catalog that doesn't answer hasn't changed its mind.
    pub(super) version: Option<i64>,
    pub(super) units: BTreeSet<String>,
}

impl CatalogUnits {
    fn note_failure(&mut self, provider: &str, error: &CatalogClientError) {
        if self.failing.insert(provider.to_owned()) {
            tracing::warn!(target: "pricing", provider, ?error,
                "could not read which units a provider bills; the last answer stays in use");
        }
    }
}

#[derive(Default)]
pub(super) struct Snapshot {
    pub(super) keys: BTreeMap<String, Key>,
}

pub(super) struct Key {
    pub(super) setting: Setting,
    pub(super) local_days: Days,
    days: Days,
    linked: LinkedUsage,
    missing: Vec<String>,
    amount: i128,
    price: RecentPrice,
    unbilled: bool,
}

impl Key {
    fn used(&self) -> i128 {
        self.days
            .values()
            .copied()
            .fold(0_i128, i128::saturating_add)
    }

    fn left(&self) -> i128 {
        self.amount.saturating_sub(self.used()).max(0)
    }
}

#[derive(PartialEq, Eq, Serialize)]
pub(super) struct Summary {
    #[serde(flatten)]
    setting: Setting,
    used: String,
    left: String,
}

impl Snapshot {
    pub(super) fn fractions(&self) -> BTreeMap<String, DayFractions> {
        self.keys
            .iter()
            .filter(|(_, key)| !key.unbilled)
            .map(|(id, key)| (id.clone(), day_fractions(key.amount, &key.days)))
            .collect()
    }

    /// What this computer used of each of these keys in the snapshot's month,
    /// with the unit it was counted in.
    fn local_usage(&self, ids: &BTreeSet<&str>) -> BTreeMap<String, (String, KeyUsage)> {
        self.keys
            .iter()
            .filter(|(id, _)| ids.contains(id.as_str()))
            .map(|(id, key)| {
                let usage = KeyUsage {
                    days: key.local_days.clone(),
                    ..KeyUsage::default()
                };
                (id.clone(), (key.setting.unit.clone(), usage))
            })
            .collect()
    }

    pub(super) fn summary(&self, id: &str) -> Option<Summary> {
        let key = self.keys.get(id)?;
        Some(Summary {
            setting: key.setting.clone(),
            used: format_quantity(key.used()),
            left: format_quantity(key.left()),
        })
    }
}

#[derive(Serialize)]
pub(crate) struct Reply {
    month: String,
    time_zone: &'static str,
    keys: Vec<ReplyKey>,
}

#[derive(Serialize)]
struct ReplyKey {
    credential: String,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    allowance: Option<Setting>,
    #[serde(skip_serializing_if = "Option::is_none")]
    used: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    left: Option<String>,
    computers_missing: Vec<String>,
}

impl SharedState {
    pub(crate) fn read_allowance_left(&self, ids: Vec<String>, now: i64) -> Result<Reply, String> {
        let selected = ids.iter().map(String::as_str).collect::<BTreeSet<_>>();
        let (zone, kept_month, mut kept) = {
            let published = self.0.budget.published.read().unwrap();
            let month = published.totals.as_ref().map(|totals| totals.periods.month);
            (
                published.zone,
                month,
                published.allowances.local_usage(&selected),
            )
        };
        let current = DateTime::from_timestamp_millis(now).ok_or("invalid allowance read time")?;
        let periods = BudgetPeriods::at(now, zone.zone()).ok_or("invalid allowance month")?;
        let snapshot = self.read_allowances(periods, zone, now, Some(&selected), |units| {
            // A spender waits only a few hundred milliseconds for this answer.
            // The budget pass, which runs after every recorded paid call, keeps
            // this computer's usage in memory. A read from the ledger would
            // also have to wait for a pass that is using the same connection.
            let covered = |(id, unit): (&String, &&str)| {
                kept.get(id).is_some_and(|(kept_unit, _)| kept_unit == unit)
            };
            if kept_month == Some(periods.month) && units.iter().all(covered) {
                kept.retain(|id, _| units.contains_key(id));
                return Ok(kept
                    .into_iter()
                    .map(|(id, (_, usage))| (id, usage))
                    .collect());
            }
            self.with_budget_reader(|conn| read_usage(conn, periods, zone.zone(), now, units))
        })?;
        let keys = ids
            .into_iter()
            .map(|credential| {
                let key = snapshot.keys.get(&credential);
                let active = key.filter(|key| !key.unbilled);
                ReplyKey {
                    status: match key {
                        Some(key) if key.unbilled => "unit_not_billed",
                        Some(_) => "active",
                        None => "none",
                    },
                    allowance: key.map(|key| key.setting.clone()),
                    used: active.map(|key| format_quantity(key.used())),
                    left: active.map(|key| format_quantity(key.left())),
                    computers_missing: key.map(|key| key.missing.clone()).unwrap_or_default(),
                    credential,
                }
            })
            .collect();
        Ok(Reply {
            month: current
                .with_timezone(&zone.zone())
                .format("%Y-%m")
                .to_string(),
            time_zone: zone.zone().name(),
            keys,
        })
    }

    /// `read` returns the usage of each allowance key it is given, with the
    /// key's unit. It is called even when no key has an allowance.
    pub(super) fn read_allowances(
        &self,
        periods: BudgetPeriods,
        zone: BudgetTimezone,
        now: i64,
        ids: Option<&BTreeSet<&str>>,
        read: impl FnOnce(&BTreeMap<String, &str>) -> Result<BTreeMap<String, KeyUsage>, String>,
    ) -> Result<Snapshot, String> {
        let month = DateTime::from_timestamp_millis(periods.month.start_ms)
            .ok_or("invalid allowance month")?
            .with_timezone(&zone.zone())
            .format("%Y-%m")
            .to_string();
        let settings: BTreeMap<_, _> = self
            .0
            .vault
            .read()
            .unwrap()
            .answers
            .iter()
            .filter(|(id, answer)| {
                answer.decision.basis == ChargeBasis::MeteredApi
                    && ids.is_none_or(|ids| ids.contains(id.as_str()))
            })
            .filter_map(|(id, answer)| {
                let entry = answer.allowance.as_ref()?;
                (entry.first_seen_month <= month).then(|| (id.clone(), entry.clone()))
            })
            .collect();
        let units = settings
            .iter()
            .map(|(id, entry)| (id.clone(), entry.setting.unit.as_str()))
            .collect();
        let mut usage = read(&units)?;
        let catalog = self.0.budget.allowance_catalog.read().unwrap();
        let unbilled = |provider: Option<&str>, setting: &Setting| {
            setting.unit != "usd"
                && provider
                    .and_then(|id| catalog.providers.get(id))
                    .is_some_and(|known| !known.units.contains(&setting.unit))
        };
        let published = self.0.budget.published.read().unwrap();
        Ok(assemble(
            settings,
            &mut usage,
            &published.fleet,
            periods,
            now,
            unbilled,
        ))
    }

    /// Read again which units each provider bills, with the next refresh.
    pub(crate) fn reread_allowance_catalog(&self) {
        let mut catalog = self.0.budget.allowance_catalog.write().unwrap();
        for known in catalog.providers.values_mut() {
            known.version = None;
        }
    }

    pub(crate) fn refresh_allowance_catalog(&self) {
        let providers: BTreeSet<_> = self
            .0
            .vault
            .read()
            .unwrap()
            .answers
            .values()
            .filter_map(|answer| answer.allowance.as_ref())
            .filter(|entry| entry.setting.unit != "usd")
            .filter_map(|entry| entry.provider.clone())
            .collect();
        let Some(client) = self.catalog_client().filter(|_| !providers.is_empty()) else {
            return;
        };
        let client = client.with_budget(Duration::from_secs(2));
        let catalog = &self.0.budget.allowance_catalog;
        let version = match client.rates_version() {
            Ok(version) => version,
            Err(error) => {
                let mut catalog = catalog.write().unwrap();
                for id in &providers {
                    let known = catalog.providers.get(id);
                    if known.is_none_or(|known| known.version.is_none()) {
                        catalog.note_failure(id, &error);
                    }
                }
                return;
            }
        };
        for id in providers {
            let current = catalog
                .read()
                .unwrap()
                .providers
                .get(&id)
                .is_some_and(|known| known.version == Some(version));
            if current {
                continue;
            }
            let read = client.provider_priced_units(&id);
            let mut catalog = catalog.write().unwrap();
            match read {
                Ok(units) => {
                    catalog.failing.remove(&id);
                    let version = Some(version);
                    catalog
                        .providers
                        .insert(id, ProviderUnits { version, units });
                    self.0.budget.wake();
                }
                Err(error) => catalog.note_failure(&id, &error),
            }
        }
    }
}

fn assemble(
    settings: BTreeMap<String, astrocyte_core::charge_basis::VaultAllowance>,
    usage: &mut BTreeMap<String, KeyUsage>,
    fleet: &FleetTotals,
    periods: BudgetPeriods,
    now: i64,
    unbilled: impl Fn(Option<&str>, &Setting) -> bool,
) -> Snapshot {
    let keys = settings
        .into_iter()
        .filter_map(|(id, entry)| {
            let amount = entry.setting.quantity()?;
            let unbilled = unbilled(entry.provider.as_deref(), &entry.setting);
            let local = usage.remove(&id).unwrap_or_default();
            let (days, missing) =
                fleet.allowance_usage(&id, &entry.setting.unit, periods, now, local.days.clone());
            Some((
                id,
                Key {
                    setting: entry.setting,
                    local_days: local.days,
                    days,
                    linked: local.linked,
                    missing,
                    amount,
                    price: local.recent_price,
                    unbilled,
                },
            ))
        })
        .collect();
    Snapshot { keys }
}

impl Published {
    pub(super) fn allowance_estimate(
        &self,
        credential: Option<&str>,
        estimated: u64,
        hold_id: Option<&str>,
        now: i64,
    ) -> (u64, Option<AllowanceGrant>) {
        let Some((id, key, periods)) = credential.and_then(|id| {
            let key = self.allowances.keys.get(id).filter(|key| !key.unbilled)?;
            let periods = self.totals.as_ref()?.periods;
            (BudgetPeriods::at(now, self.zone.zone())? == periods).then_some((id, key, periods))
        }) else {
            return (estimated, None);
        };
        let unit = &key.setting.unit;
        let month_start_ms = periods.month.start_ms;
        let held = self
            .ledger
            .holds
            .allowance_held(id, unit, month_start_ms, &key.linked, now);
        let overlap = hold_id
            .and_then(|id| self.ledger.holds.by_hold_id(id))
            .map_or(0, |hold| {
                let matched = self
                    .matched
                    .get(hold.request_id())
                    .copied()
                    .unwrap_or_default();
                hold.run_allowance_headroom(id, unit, month_start_ms, &key.linked, matched, now)
            });
        let available = key.left().saturating_sub(held).max(0);
        let (billed, free_quantity) = key
            .price
            .reserve(available.saturating_add(overlap), estimated);
        let reused_quantity = free_quantity.min(overlap);
        let grant = (free_quantity > 0).then(|| AllowanceGrant {
            unit: unit.clone(),
            month_start_ms,
            free_quantity: free_quantity - reused_quantity,
            reused_quantity,
            original_estimate: estimated,
        });
        (billed, grant)
    }
}
