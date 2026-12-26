use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{types::Value, Connection};

use crate::catalog_client::CatalogClient;
use crate::rate_era::catalog_identity;
use crate::sign_in_names::{catalog_model, catalog_provider};
use crate::valuation::EventTokens;

use super::super::{
    fleet::{MultiplierHoursReply, MultiplierSlice},
    names_nobody, plan_or_nameless_calls_sql, resolve_rate_inputs, scan_events, MultiplierError,
    ResolvedRates, HOUR_MS,
};
use super::{
    call_logins, call_logins_with_fallback, capture_pool_readings, PlannedPool, PoolCoverage,
    PoolLogin, PoolReadingCapture,
};

#[derive(Debug)]
pub struct PoolDayCapture {
    pub readings: PoolReadingCapture,
    calls: Vec<PoolCall>,
    nameless: BTreeSet<NamelessCalls>,
}

/// One or more calls in one hour that name neither an account nor a sign-in.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct NamelessCalls {
    hour_ms: i64,
    /// The catalog's names, not the app's. An app's name that has no translation
    /// yet only means that these calls spoil no hour.
    provider: String,
    model: Option<String>,
}

impl NamelessCalls {
    fn new(at_ms: i64, provider: &str, model: Option<&str>) -> Self {
        let (provider, model) = match model.and_then(|model| catalog_model(provider, model)) {
            Some((provider, model)) => (provider, Some(model)),
            None => (
                catalog_provider(provider).to_owned(),
                model.map(str::to_owned),
            ),
        };
        Self {
            hour_ms: at_ms.div_euclid(HOUR_MS) * HOUR_MS,
            provider,
            model,
        }
    }
}

/// The hours in which a nameless call may have used this pool's quota.
pub(super) fn nameless_hours(
    pool: &PlannedPool<'_>,
    coverage: &PoolCoverage<'_>,
    identities: &PoolModelIdentities,
    nameless: &BTreeSet<NamelessCalls>,
) -> BTreeSet<i64> {
    let provider = pool.provider();
    nameless
        .iter()
        .filter(|calls| {
            // They aren't members of the pool, so the row doesn't name their models.
            calls.provider == provider
                && identities.covers_call(
                    coverage,
                    &calls.provider,
                    calls.model.as_deref(),
                    &mut BTreeSet::new(),
                )
        })
        .map(|calls| calls.hour_ms)
        .collect()
}

#[derive(Debug, PartialEq)]
pub struct PoolCall {
    pub id: i64,
    pub occurred_at_ms: i64,
    /// The account or paying credential used for both plan lookup and gates.
    pub login: PoolLogin,
    pub plan: String,
    pub tokens: EventTokens,
}

/// A pool's calls before its clean-hour exclusions. Calls
/// for other plans or logins, or outside this pool's coverage, are absent.
#[derive(Debug)]
pub struct PoolCallSelection<'a> {
    pub calls: Vec<&'a PoolCall>,
    pub pool_member_models: Option<Vec<String>>,
}

#[derive(Debug, Default)]
pub struct PoolModelIdentities {
    models: BTreeMap<String, BTreeMap<String, PoolModelIdentity>>,
}

#[derive(Debug)]
struct PoolModelIdentity {
    catalog_id: String,
    via_fallback: bool,
}

impl PoolModelIdentities {
    pub(in crate::multiplier) fn record(
        &mut self,
        provider: &str,
        model: &str,
        catalog_provider: &str,
        catalog_model: &str,
        via_fallback: bool,
    ) {
        self.models.entry(provider.into()).or_default().insert(
            model.into(),
            PoolModelIdentity {
                catalog_id: format!("{catalog_provider}/{catalog_model}"),
                via_fallback,
            },
        );
    }

    /// A sign-in's name stands for the vendor's model, so its calls are in the
    /// same pools.
    pub(in crate::multiplier) fn record_sign_in(
        &mut self,
        (provider, model): (&str, &str),
        target: (&str, &str),
    ) {
        let found = self.models.get(target.0).and_then(|of| of.get(target.1));
        if let Some(catalog_id) = found.map(|identity| identity.catalog_id.clone()) {
            self.models.entry(provider.into()).or_default().insert(
                model.into(),
                PoolModelIdentity {
                    catalog_id,
                    via_fallback: true,
                },
            );
        }
    }

    pub(super) fn covers_call(
        &self,
        coverage: &PoolCoverage<'_>,
        provider: &str,
        model: Option<&str>,
        fallback_models: &mut BTreeSet<String>,
    ) -> bool {
        let PoolCoverage::Subset(models) = coverage else {
            return true;
        };
        let Some(model) = model else { return false };
        // The served list identifies exact members even when there is no
        // catalog card or a price reference for the model.
        if !provider.is_empty()
            && models
                .iter()
                .any(|id| id.split_once('/') == Some((provider, model)))
        {
            return true;
        }
        let Some(identity) = self
            .models
            .get(provider)
            .and_then(|models| models.get(model))
        else {
            return false;
        };
        if !coverage.covers_model(Some(&identity.catalog_id)) {
            return false;
        }
        if identity.via_fallback {
            fallback_models.insert(format!("{provider}/{model}"));
        }
        true
    }
}

pub(super) struct MappedSlice<'a> {
    pub login: &'a PoolLogin,
    pub plan: &'a str,
    pub slice: &'a MultiplierSlice,
}

pub(super) fn map_remote_slices<'a>(
    readings: &'a PoolReadingCapture,
    replies: &'a [MultiplierHoursReply],
) -> Vec<MappedSlice<'a>> {
    if replies.is_empty() {
        return Vec::new();
    }
    let logins = stream_logins(readings);
    replies
        .iter()
        .filter(|reply| !reply.is_pending(readings.interval_end_ms))
        .flat_map(|reply| &reply.slices)
        .filter_map(|slice| {
            let (login, plan) = find_call_login(
                readings,
                &logins,
                slice.start_ms,
                (slice.account.as_deref(), slice.payer.as_deref()),
                call_logins_with_fallback(
                    &readings.aliases,
                    slice.account.as_deref(),
                    slice.payer.as_deref(),
                    slice.alias_login.as_deref(),
                ),
            )?;
            Some(MappedSlice { login, plan, slice })
        })
        .collect()
}

/// Resolve a call's own catalog identity separately from the rates that price
/// it. Callers using cached rate eras can keep those rates for valuation.
pub fn resolve_pool_models(
    catalog: &CatalogClient,
    models: &BTreeSet<(String, String)>,
    at_ms: i64,
) -> Result<(PoolModelIdentities, ResolvedRates), MultiplierError> {
    let mut identities = PoolModelIdentities::default();
    let rates = resolve_rate_inputs(catalog, models, at_ms, Some(&mut identities))?;
    Ok((identities, rates))
}

/// Read quota counters, their vault plan timeline, and usage from one store
/// snapshot. No transaction is needed once the caller has this capture.
pub fn capture_pool_day(
    tx: &Connection,
    quota_provider: &str,
    interval_start_ms: i64,
    interval_end_ms: i64,
) -> Result<PoolDayCapture, MultiplierError> {
    require_read_transaction(tx)?;
    let readings = capture_pool_readings(tx, quota_provider, interval_start_ms, interval_end_ms)?;
    capture_calls_in_snapshot(tx, readings)
}

/// Add usage to quota readings captured in the same read transaction.
pub fn capture_pool_calls(
    tx: &Connection,
    readings: PoolReadingCapture,
) -> Result<PoolDayCapture, MultiplierError> {
    require_read_transaction(tx)?;
    capture_calls_in_snapshot(tx, readings)
}

fn require_read_transaction(tx: &Connection) -> Result<(), MultiplierError> {
    if tx.is_autocommit() {
        return Err(MultiplierError::InvalidObservation(
            "capturing a provider day requires a read transaction".into(),
        ));
    }
    Ok(())
}

fn capture_calls_in_snapshot(
    tx: &Connection,
    readings: PoolReadingCapture,
) -> Result<PoolDayCapture, MultiplierError> {
    let logins = stream_logins(&readings);
    if logins.is_empty() {
        return Ok(PoolDayCapture::without_calls(readings));
    }
    let mut calls = Vec::new();
    let mut nameless = BTreeSet::new();
    scan_events(
        tx,
        &plan_or_nameless_calls_sql(),
        &[
            Value::Integer(readings.interval_start_ms),
            Value::Integer(readings.interval_end_ms),
        ],
        |event, paying_credential| {
            if names_nobody(event.account_ref.as_deref(), paying_credential.as_deref()) {
                nameless.insert(NamelessCalls::new(
                    event.occurred_at_ms,
                    &event.tokens.provider,
                    event.tokens.model.as_deref(),
                ));
                return Ok(());
            }
            let candidates = call_logins(
                &readings.aliases,
                event.account_ref.as_deref(),
                paying_credential.as_deref(),
            );
            let payer = (event.account_ref.as_deref(), paying_credential.as_deref());
            if let Some((login, plan)) =
                find_call_login(&readings, &logins, event.occurred_at_ms, payer, candidates)
            {
                calls.push(PoolCall {
                    id: event.id,
                    occurred_at_ms: event.occurred_at_ms,
                    login: login.clone(),
                    plan: plan.into(),
                    tokens: event.tokens,
                });
            }
            Ok(())
        },
    )?;
    Ok(PoolDayCapture {
        readings,
        calls,
        nameless,
    })
}

fn stream_logins(readings: &PoolReadingCapture) -> BTreeSet<&PoolLogin> {
    readings
        .streams
        .iter()
        .map(|stream| readings.stream_login(&stream.login))
        .collect()
}

/// The login whose counter a call used, and its plan then. While an account's
/// readings are by person, a call counts only for the person who paid it: a
/// call that names just the account can be anybody's.
fn find_call_login<'a, 'b>(
    readings: &'a PoolReadingCapture,
    logins: &BTreeSet<&'a PoolLogin>,
    at_ms: i64,
    (account, payer): (Option<&str>, Option<&str>),
    mut candidates: impl Iterator<Item = (crate::subscription::PlanLedger, &'b str)>,
) -> Option<(&'a PoolLogin, &'a str)> {
    let seat = payer.and_then(|payer| readings.history.seat_at(payer, at_ms));
    let shared = seat.map(|seat| seat.account.as_str()).or(account);
    if shared.is_some_and(|account| readings.by_person_at(account, at_ms)) {
        let seat = seat?;
        let login = *logins
            .iter()
            .find(|login| login.seat.as_ref() == Some(seat))?;
        return Some((login, readings.history.login_plan_at(login, at_ms)?));
    }
    candidates.find_map(|(ledger, id)| {
        let login = *logins.get(&PoolLogin {
            ledger,
            id: id.into(),
            seat: None,
        })?;
        Some((login, readings.plan_at(ledger, id, at_ms)?))
    })
}

impl PoolDayCapture {
    /// Diagnostic-only pools do not select usage calls or need model rates.
    pub fn without_calls(readings: PoolReadingCapture) -> Self {
        Self {
            readings,
            calls: Vec::new(),
            nameless: BTreeSet::new(),
        }
    }

    /// The nameless calls of this computer and of the others. A pending reply
    /// contributes nothing, as with its other calls.
    pub(super) fn nameless_calls(
        &self,
        replies: &[MultiplierHoursReply],
    ) -> BTreeSet<NamelessCalls> {
        let remote = replies
            .iter()
            .filter(|reply| !reply.is_pending(self.readings.interval_end_ms))
            .flat_map(|reply| &reply.slices)
            .filter(|slice| names_nobody(slice.account.as_deref(), slice.payer.as_deref()))
            .map(|slice| {
                NamelessCalls::new(slice.start_ms, &slice.provider, slice.model.as_deref())
            });
        self.nameless.iter().cloned().chain(remote).collect()
    }

    /// Models from calls whose plan and login have at least one pool where
    /// coverage can be measured. Catalog lookups use each call's own provider.
    pub fn models_for_pools(&self, pools: &[PlannedPool<'_>]) -> BTreeSet<(String, String)> {
        self.models_for(pools.iter().filter(|pool| pool.coverage().is_some()))
    }

    /// Only subset pools need to resolve a model's catalog identity. That includes
    /// the models of nameless calls of these pools' providers, also on the other
    /// computers that sent `replies`.
    pub fn models_for_subsets(
        &self,
        pools: &[PlannedPool<'_>],
        replies: &[MultiplierHoursReply],
    ) -> BTreeSet<(String, String)> {
        let subsets: Vec<&PlannedPool<'_>> = pools
            .iter()
            .filter(|pool| matches!(pool.coverage(), Some(PoolCoverage::Subset(_))))
            .collect();
        let mut models = self.models_for(subsets.iter().copied());
        let providers: BTreeSet<&str> = subsets.iter().map(|pool| pool.provider()).collect();
        if !providers.is_empty() {
            models.extend(
                self.nameless_calls(replies)
                    .into_iter()
                    .filter(|calls| providers.contains(calls.provider.as_str()))
                    .filter_map(|calls| {
                        let (provider, model) =
                            catalog_identity(Some(&calls.provider), calls.model.as_deref())?;
                        Some((provider.to_owned(), model.to_owned()))
                    }),
            );
        }
        models
    }

    fn models_for<'a>(
        &self,
        pools: impl Iterator<Item = &'a PlannedPool<'a>>,
    ) -> BTreeSet<(String, String)> {
        let members: BTreeSet<_> = pools
            .flat_map(|pool| pool.reading_runs.iter().map(|run| (pool.plan, run.login)))
            .collect();
        self.calls
            .iter()
            .filter(|call| members.contains(&(call.plan.as_str(), &call.login)))
            .filter_map(|call| {
                catalog_identity(Some(&call.tokens.provider), call.tokens.model.as_deref())
            })
            .map(|(provider, model)| (provider.to_owned(), model.to_owned()))
            .collect()
    }

    pub fn select_calls<'a>(
        &'a self,
        pool: &PlannedPool<'_>,
        identities: &PoolModelIdentities,
    ) -> Option<PoolCallSelection<'a>> {
        let members: BTreeSet<_> = pool.reading_runs.iter().map(|run| run.login).collect();
        self.select_calls_for_logins(pool, identities, |login| members.contains(login))
    }

    pub(super) fn select_calls_for_logins<'a>(
        &'a self,
        pool: &PlannedPool<'_>,
        identities: &PoolModelIdentities,
        in_denominator: impl Fn(&PoolLogin) -> bool,
    ) -> Option<PoolCallSelection<'a>> {
        let coverage = pool.coverage()?;
        let mut calls = Vec::new();
        let mut fallback_models = BTreeSet::new();
        for call in &self.calls {
            if call.plan != pool.plan || !in_denominator(&call.login) {
                continue;
            }
            if identities.covers_call(
                &coverage,
                &call.tokens.provider,
                call.tokens.model.as_deref(),
                &mut fallback_models,
            ) {
                calls.push(call);
            }
        }
        Some(PoolCallSelection {
            calls,
            pool_member_models: pool
                .pool_models
                .map(|_| fallback_models.into_iter().collect()),
        })
    }
}
