//! Daily multiplier observations and rate timeline retries are separate from loop scheduling.

use super::*;
use astrocyte_core::catalog_client::CatalogCallError;
use astrocyte_core::multiplier::{
    fleet::MultiplierHoursRequest,
    pools,
    provider_day::{self, ProviderDay},
};
use fusiform_protocol::{PlanPricesRequest, PlanPricesResponse};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

#[path = "fleet_multiplier.rs"]
mod fleet_multiplier;
use fleet_multiplier::{Batch, FetchMode, Memo, Peer};

pub(super) const DAY_MS: i64 = 86_400_000;
/// Each observation covers the seven UTC days that end at the day boundary.
pub(super) const MULTIPLIER_INTERVAL_MS: i64 = 7 * DAY_MS;
// Originals wait from the later of interval end and process start, so a restart
// can drain without letting a broken source block backfill forever. Recompute
// waits from interval end alone.
const MULTIPLIER_SOURCE_WAIT_MS: i64 = 2 * 3_600_000;

/// Records a complete set of pool observations per quota provider per UTC day,
/// over the trailing seven days. Missing provider days are retried for the seven
/// most recent completed UTC days, oldest first.
///
/// A computation failure writes nothing. A refusal of the dated plan-price
/// request backs off for all days; other failures are retried on later ticks.
/// The provider-day row makes retries idempotent, even across restarts or for
/// a day with no pools.
pub(crate) struct MultiplierStage {
    pub(super) plan_prices: Option<Arc<dyn PlanPriceSource>>,
    process_started_at_ms: i64,
    /// Provider/day pairs in the look-back with no outstanding automatic work.
    recorded: BTreeSet<(String, String)>,
    /// Provider, day (`None` for configuration-only failures), and reason.
    /// Keep every reason so interleaved retries of missed days do not repeat logs.
    failure_logged: BTreeSet<(String, Option<String>, String)>,
    dated_plan_backoff: Option<DatedPlanBackoff>,
    /// Provider/day pairs waiting on another computer's inputs, with when to
    /// try again (tick ms) and the current wait (ms).
    fleet_retry: BTreeMap<(String, String), (i64, i64)>,
    fleet_memo: Memo,
    /// What a full tick's pass left unread. Passes then continue between ticks
    /// until every call is looked at and every model is read.
    pub(super) rates_pending: Option<RatesPending>,
    /// Models whose last timeline read failed, and when to try them again.
    pub(super) rate_backoff: RateBackoff,
    /// The catalog copies' epoch the retry waits above belong to.
    trust_epoch: u64,
    /// The reported retry reason is that catalog data may not be used now.
    waits_for_trust: bool,
}

#[derive(Clone, Copy)]
pub(super) struct RatesPending {
    /// The rates version whose model timelines are being read.
    version: i64,
    /// The last page of recorded calls was full, so models named only by later
    /// calls are not known yet.
    more_calls: bool,
}

struct DatedPlanBackoff {
    reason: String,
    delay: Duration,
    retry_at: Instant,
}

impl DatedPlanBackoff {
    const FIRST: Duration = Duration::from_secs(60);
    const MAX: Duration = Duration::from_secs(10 * 60);

    /// A `bad_request` refusal from Fusiform applies to every day because the
    /// dated request is well-formed. Classify it by code, not by message text.
    fn observe(
        backoff: &mut Option<Self>,
        state: &SharedState,
        now: Instant,
        error: Option<&CatalogCallError>,
    ) -> bool {
        let Some(error) = error.filter(|error| error.code == "bad_request") else {
            if backoff.take().is_some() {
                state.note_multiplier_plan_refusal(None);
            }
            return false;
        };
        let reason = format!("plan.prices: {}: {}", error.code, error.message);
        let delay = match backoff {
            Some(old) if old.reason == reason => (old.delay * 2).min(Self::MAX),
            _ => {
                tracing::warn!(target: "multiplier", %reason, "dated plan prices refused; retrying with backoff");
                state.note_multiplier_plan_refusal(Some(reason.clone()));
                Self::FIRST
            }
        };
        *backoff = Some(Self {
            reason,
            delay,
            retry_at: now + delay,
        });
        true
    }
}

/// Failed timeline reads wait before they are tried again. The price catalog
/// (fusiform) keeps building a timeline after this side stops waiting, so
/// retrying a model it cannot serve in time on every pass loads the catalog
/// and holds the refresher for a full read deadline each try. The wait starts
/// at a minute and doubles up to half an hour; a successful read clears it, and
/// a new rates version (`CatalogClient::rates_version`) clears every wait,
/// since the change may be the cure.
#[derive(Default)]
pub(crate) struct RateBackoff {
    waits: std::collections::BTreeMap<(String, String), (std::time::Instant, Duration)>,
    catalog_version: Option<i64>,
}

impl RateBackoff {
    const FIRST: Duration = Duration::from_secs(60);
    const MAX: Duration = Duration::from_secs(30 * 60);

    fn waiting(&self, model: &(String, String), now: std::time::Instant) -> bool {
        self.waits.get(model).is_some_and(|(until, _)| *until > now)
    }

    /// Returns whether this is the model's first failure since it last read
    /// cleanly, so the warning is logged once rather than on every retry.
    fn failed(&mut self, model: (String, String), now: std::time::Instant) -> bool {
        let wait = self
            .waits
            .get(&model)
            .map_or(Self::FIRST, |(_, wait)| (*wait * 2).min(Self::MAX));
        self.waits.insert(model, (now + wait, wait)).is_none()
    }

    fn succeeded(&mut self, model: &(String, String)) {
        self.waits.remove(model);
    }

    fn catalog_seen(&mut self, version: i64) {
        if self.catalog_version.replace(version) != Some(version) {
            self.waits.clear();
        }
    }
}

/// Why a day was not recorded, and whether only a configuration change can
/// cure it (in which case retrying is still correct, but logging it every day
/// would repeat a known fact).
struct DayFailure {
    reason: String,
    needs_config: bool,
}

impl MultiplierStage {
    /// For fixtures that do not exercise a recent process start.
    #[cfg(test)]
    pub(crate) fn new(plan_prices: Option<Arc<dyn PlanPriceSource>>) -> Self {
        Self::starting_at(plan_prices, i64::MIN)
    }

    pub(super) fn starting_at(
        plan_prices: Option<Arc<dyn PlanPriceSource>>,
        process_started_at_ms: i64,
    ) -> Self {
        Self {
            plan_prices,
            process_started_at_ms,
            recorded: BTreeSet::new(),
            failure_logged: BTreeSet::new(),
            dated_plan_backoff: None,
            fleet_retry: BTreeMap::new(),
            fleet_memo: Memo::default(),
            rates_pending: None,
            rate_backoff: RateBackoff::default(),
            trust_epoch: 0,
            waits_for_trust: false,
        }
    }

    /// Forget waits for reads that failed before the copies were dropped.
    pub(super) fn follow_trust_epoch(&mut self, epoch: u64) {
        if std::mem::replace(&mut self.trust_epoch, epoch) != epoch {
            self.rate_backoff.waits.clear();
        }
    }

    /// Whether days must wait for the catalog's trust, reported as the retry
    /// reason. A refused plan-price read is reported again once the wait ends.
    fn wait_for_trust(&mut self, state: &SharedState) -> bool {
        let waiting = state.check_catalog_trust();
        if let Some(waiting) = waiting {
            state.note_multiplier_plan_refusal(Some(waiting.reason().into()));
        } else if self.waits_for_trust {
            state.note_multiplier_plan_refusal(
                self.dated_plan_backoff
                    .as_ref()
                    .map(|backoff| backoff.reason.clone()),
            );
        }
        self.waits_for_trust = waiting.is_some();
        self.waits_for_trust
    }

    /// Every attempt at a day reads its quota readings and asks for plan prices
    /// and the other computers, so a day that waits only on another computer
    /// (discovery failing, a peer asleep or unreachable) is tried again after a
    /// minute, doubling up to ten minutes, instead of on every tick. Recording the
    /// day or an operator reopening it clears the wait.
    const FLEET_RETRY_FIRST_MS: i64 = 60_000;
    const FLEET_RETRY_MAX_MS: i64 = 10 * 60_000;

    fn fleet_wait_pending(&self, key: &(String, String), now_ms: i64) -> bool {
        self.fleet_retry
            .get(key)
            .is_some_and(|(retry_at_ms, _)| *retry_at_ms > now_ms)
    }

    fn fleet_retry_later(&mut self, key: (String, String), now_ms: i64) {
        let wait_ms = self
            .fleet_retry
            .get(&key)
            .map_or(Self::FLEET_RETRY_FIRST_MS, |(_, wait_ms)| {
                wait_ms.saturating_mul(2).min(Self::FLEET_RETRY_MAX_MS)
            });
        self.fleet_retry
            .insert(key, (now_ms.saturating_add(wait_ms), wait_ms));
    }

    /// True while model timelines for the current catalog are still unread, or
    /// recorded calls may still name unknown models.
    pub(crate) fn rates_behind(&self) -> bool {
        self.rates_pending.is_some()
    }

    /// One between-tick pass: the next page of recorded calls, if the last one
    /// was full, and then the unread timelines. Any failure leaves the rest to
    /// the next full tick. After a failed catalog read, that tick has to read
    /// the catalog version again. The failure has to be noted for that: while
    /// catalog events arrive, a full tick reads only after a failed read, a
    /// notice or the ten-minute backstop.
    pub(crate) fn fill_rates(&mut self, state: &SharedState) {
        let Some(RatesPending {
            version,
            mut more_calls,
        }) = self.rates_pending.take()
        else {
            return;
        };
        if more_calls {
            // As on a full tick, nothing goes on while the catalog may not be
            // used. The first full tick after that continues at the same call.
            if state.catalog_trust().waiting().is_some() {
                return;
            }
            more_calls = match state.ordered_write(|tx| {
                let more = astrocyte_core::rate_era::discover(tx, DISCOVERY_PAGE)
                    .map_err(|error| error.message())?;
                Ok((more, RATES_CHANGE_SERVED_STATE))
            }) {
                Ok(more) => more,
                Err(error) => {
                    tracing::warn!(target: "valuation", %error, "model discovery deferred");
                    return;
                }
            };
        }
        self.rates_pending = match rate_era_fill(state, version, &mut self.rate_backoff) {
            Ok(unread) => (unread || more_calls).then_some(RatesPending {
                version,
                more_calls,
            }),
            Err(error) => {
                tracing::warn!(target: "valuation", %error, "rate timeline refresh deferred");
                state
                    .event_wakes()
                    .read_failed(crate::event_wakes::Source::Catalog);
                None
            }
        };
    }

    #[cfg(test)]
    pub(crate) fn tick(&mut self, state: &SharedState, catalog_pending: bool, now_ms: i64) {
        self.tick_until_stopped(state, catalog_pending, now_ms, &AtomicBool::new(false));
    }

    /// `catalog_pending`: fusiform is configured but its history boundary is
    /// not yet discovered, so rates cannot be read yet. The day waits for it
    /// rather than failing.
    #[cfg(test)]
    pub(crate) fn tick_until_stopped(
        &mut self,
        state: &SharedState,
        catalog_pending: bool,
        now_ms: i64,
        stop: &AtomicBool,
    ) {
        if stop.load(Ordering::Relaxed) {
            return;
        }
        self.rates_pending = match rate_era_tick(state, &mut self.rate_backoff) {
            Ok(pending) => pending,
            Err(error) => {
                tracing::warn!(target: "valuation", %error, "rate timeline refresh deferred");
                None
            }
        };
        self.tick_days(state, catalog_pending, now_ms, stop);
    }

    pub(super) fn tick_days(
        &mut self,
        state: &SharedState,
        catalog_pending: bool,
        now_ms: i64,
        stop: &AtomicBool,
    ) {
        self.tick_days_at(state, catalog_pending, now_ms, stop, &Instant::now);
    }

    /// `now` is read when it is needed, not once per tick: the rate refresh
    /// and earlier days can take long enough that a dated-plan back-off timed
    /// from the start of the tick would end early.
    fn tick_days_at(
        &mut self,
        state: &SharedState,
        catalog_pending: bool,
        now_ms: i64,
        stop: &AtomicBool,
        now: &dyn Fn() -> Instant,
    ) {
        self.fleet_memo.expire(now());
        // Days already published stay as they are; no day is computed and no
        // timeline read while the catalog may not be used.
        if self.wait_for_trust(state) {
            return;
        }
        self.follow_trust_epoch(state.catalog_trust().epoch());
        // A newly ingested model needs a timeline even when the catalog has
        // not moved. Only status RPCs are wake/backstop-driven; local model
        // discovery and unread timelines still advance on every full tick.
        if let Some(version) = self.rate_backoff.catalog_version {
            self.rates_pending = match rate_era_refresh(state, version, &mut self.rate_backoff) {
                Ok(pending) => pending,
                Err(error) => {
                    tracing::warn!(target: "valuation", %error, "rate timeline refresh deferred");
                    None
                }
            };
        }
        if self
            .dated_plan_backoff
            .as_ref()
            .is_some_and(|wait| wait.retry_at > now())
        {
            return;
        }
        let interval_end_ms = now_ms - now_ms.rem_euclid(DAY_MS);
        // The seven days the look-back covers, oldest first, each with the
        // end of its interval. A clock so far out that one of them has no
        // calendar day records nothing this tick rather than a made-up day.
        let days = match (0..7_i64)
            .rev()
            .map(|days_back| {
                let end_ms = days_back
                    .checked_mul(DAY_MS)
                    .and_then(|back_ms| interval_end_ms.checked_sub(back_ms))
                    .ok_or_else(|| format!("{days_back} days before {interval_end_ms} ms"))?;
                let day = multiplier::utc_day(end_ms).map_err(|error| error.message())?;
                Ok((end_ms, day))
            })
            .collect::<Result<Vec<(i64, String)>, String>>()
        {
            Ok(days) => days,
            Err(error) => {
                tracing::warn!(
                    target: "multiplier",
                    now_ms,
                    %error,
                    "daily multiplier skipped: the clock is outside the representable UTC calendar"
                );
                return;
            }
        };
        let Some((_, oldest_day)) = days.first() else {
            return;
        };
        let reopened = std::mem::take(&mut *state.multiplier_reopened_days().lock().unwrap());
        self.recorded.retain(|(_, day)| day >= oldest_day);
        self.fleet_retry.retain(|(_, day), _| day >= oldest_day);
        for key in reopened {
            self.recorded.remove(&key);
            self.fleet_retry.remove(&key);
        }
        self.failure_logged
            .retain(|(_, day, _)| day.as_ref().is_none_or(|day| day >= oldest_day));
        // Gather what all measurable provider-days need before opening a peer
        // route, so every computer spends just one deadline window on the whole
        // tick.
        let mut queued = Vec::new();
        let mut peer = None;
        'days: for (end_ms, day) in days {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            let start_ms = end_ms - MULTIPLIER_INTERVAL_MS;
            let providers = match state.with_read_op(|conn| {
                provider_day::providers(conn, &day, start_ms, end_ms).map_err(multiplier_refusal)
            }) {
                Ok(providers) => providers,
                Err((_, error)) => {
                    tracing::warn!(target: "multiplier", %day, %error, "provider day discovery failed");
                    continue;
                }
            };
            for quota_provider in providers {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                let recorded_key = (quota_provider.clone(), day.clone());
                if self.recorded.contains(&recorded_key)
                    || self.fleet_wait_pending(&recorded_key, now_ms)
                {
                    continue;
                }
                let provider_day = ProviderDay {
                    provider: &quota_provider,
                    day: &day,
                    interval_start_ms: start_ms,
                    interval_end_ms: end_ms,
                };
                let mode = match state.with_read_op(|conn| {
                    if !provider_day.recorded(conn).map_err(multiplier_refusal)? {
                        Ok(Some(DayMode::Original {
                            process_started_at_ms: self.process_started_at_ms,
                        }))
                    } else if provider_day
                        .needs_source_repair(conn)
                        .map_err(multiplier_refusal)?
                    {
                        Ok(Some(DayMode::SourceRepair))
                    } else {
                        Ok(None)
                    }
                }) {
                    Ok(Some(mode)) => mode,
                    Ok(None) => {
                        self.fleet_retry.remove(&recorded_key);
                        self.recorded.insert(recorded_key);
                        continue;
                    }
                    Err((code, message)) => {
                        self.log_failure(
                            &quota_provider,
                            &day,
                            DayError::from((code, message)).into(),
                        );
                        continue;
                    }
                };
                let mut blocked = false;
                let plan_prices = |request| {
                    read_plan_prices(self.plan_prices.as_deref(), request, |error| {
                        blocked = DatedPlanBackoff::observe(
                            &mut self.dated_plan_backoff,
                            state,
                            now(),
                            error,
                        );
                    })
                };
                let has_peer = peer.get_or_insert_with(|| Peer::new(state)).is_some();
                let prepared = if has_peer {
                    prepare_fleet_day(state, plan_prices, provider_day, now_ms, mode)
                } else {
                    prepare_multiplier_day(state, plan_prices, provider_day, now_ms, mode)
                        .map(PreparedDay::Local)
                };
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                if blocked {
                    break 'days;
                }
                let inputs = match prepared {
                    Ok(PreparedDay::Local(inputs)) => inputs,
                    Ok(PreparedDay::Fleet { request, served }) => {
                        queued.push((recorded_key, end_ms, mode, request, served));
                        continue;
                    }
                    Err(error) => {
                        self.handle_day_error(provider_day, now_ms, mode, catalog_pending, error);
                        continue;
                    }
                };
                self.finish_day(
                    state,
                    (provider_day, mode, inputs),
                    now_ms,
                    &Batch::Local,
                    catalog_pending,
                    stop,
                );
            }
        }
        let Some(peer) = peer.flatten().filter(|_| !queued.is_empty()) else {
            return;
        };
        let requests = queued
            .iter()
            .map(|(_, _, _, request, _)| request.clone())
            .collect();
        let batch = match peer.fetch(state, requests, stop, FetchMode::Tick(&mut self.fleet_memo)) {
            Ok(batch) => batch,
            Err(error) => {
                tracing::warn!(target: "multiplier", code = %error.code, reason = %error.message, "fleet multiplier inputs could not be read");
                return;
            }
        };
        // One day at a time, so only one week of calls is in memory.
        for ((provider, day), end_ms, mode, request, served) in queued {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            let day = ProviderDay {
                provider: &provider,
                day: &day,
                interval_start_ms: end_ms - MULTIPLIER_INTERVAL_MS,
                interval_end_ms: end_ms,
            };
            // Read this computer's calls only when the other computers' days
            // are there or no longer waited for.
            let inputs = batch
                .inputs(Some(&request), mode)
                .and_then(|_| capture_fleet_day(state, day, now_ms, mode, Some(&request), served));
            let inputs = match inputs {
                Ok(inputs) => inputs,
                Err(error) => {
                    self.handle_day_error(day, now_ms, mode, catalog_pending, error);
                    continue;
                }
            };
            self.finish_day(
                state,
                (day, mode, inputs),
                now_ms,
                &batch,
                catalog_pending,
                stop,
            );
        }
    }

    fn finish_day(
        &mut self,
        state: &SharedState,
        (day, mode, inputs): (ProviderDay<'_>, DayMode, DayInputs),
        now_ms: i64,
        batch: &Batch,
        catalog_pending: bool,
        stop: &AtomicBool,
    ) {
        let calculation = match calculate_multiplier_day(state, inputs, now_ms, mode, batch) {
            Ok(calculation) => calculation,
            Err(error) => {
                self.handle_day_error(day, now_ms, mode, catalog_pending, error);
                return;
            }
        };
        match record_multiplier_day(state, day, now_ms, mode, calculation, stop) {
            Ok(DailyOutcome::Stopped | DailyOutcome::Deferred) => {}
            Ok(DailyOutcome::Recorded(observations)) => {
                if observations.iter().all(|row| row.source_backlog.is_empty()) {
                    let key = (day.provider.to_string(), day.day.to_string());
                    self.fleet_retry.remove(&key);
                    self.recorded.insert(key);
                }
                for observation in observations {
                    tracing::info!(
                        target: "multiplier",
                        quota_provider = day.provider,
                        day = day.day,
                        pool_key = observation.window_pool_key,
                        multiplier = ?observation.multiplier,
                        fee_multiplier = ?observation.fee_multiplier,
                        delta_percent = observation.delta_percent,
                        api_nanos = observation.api_nanos,
                        subscription_nanos = observation.subscription_nanos,
                        "multiplier observation recorded"
                    );
                }
            }
            Err(failure) => {
                self.log_failure(day.provider, day.day, failure);
            }
        }
    }

    fn handle_day_error(
        &mut self,
        day: ProviderDay<'_>,
        snapshot_at_ms: i64,
        mode: DayMode,
        catalog_pending: bool,
        error: DayError,
    ) {
        if error.code == "fleet_days_collecting" {
            return;
        }
        // The source list names other computers as `computer:<id>`; only
        // those waits are spaced out, local sources are retried every tick.
        let key = (day.provider.to_string(), day.day.to_string());
        if error.code == "source_reads_pending" && error.message.contains("computer:") {
            self.fleet_retry_later(key, snapshot_at_ms);
        }
        let waiting = match error.code.as_str() {
            "catalog_unavailable" => catalog_pending,
            "source_reads_pending" => matches!(mode, DayMode::SourceRepair),
            "vault_plans_pending" => snapshot_at_ms < mode.catch_up_deadline(day.interval_end_ms),
            _ => false,
        };
        if !waiting {
            self.log_failure(day.provider, day.day, error.into());
        }
    }

    /// Logs a failed day unless the same failure was already logged: the same
    /// day and reason, or (for a failure only the configuration can cure) the
    /// same reason on any day.
    /// Returns whether it logged.
    fn log_failure(&mut self, quota_provider: &str, day: &str, failure: DayFailure) -> bool {
        let key = (
            quota_provider.to_string(),
            (!failure.needs_config).then(|| day.to_string()),
            failure.reason,
        );
        if self.failure_logged.contains(&key) {
            return false;
        }
        tracing::warn!(
            target: "multiplier",
            quota_provider,
            %day,
            reason = %key.2,
            needs_config = failure.needs_config,
            "multiplier observation not recorded; retried on every later tick"
        );
        self.failure_logged.insert(key);
        true
    }
}

fn multiplier_refusal(error: multiplier::MultiplierError) -> (String, String) {
    (error.code().into(), error.message())
}

/// Why a day could not be computed, and whether retries need a configuration change.
#[derive(Debug)]
struct DayError {
    code: String,
    message: String,
    needs_config: bool,
}

impl From<(String, String)> for DayError {
    fn from((code, message): (String, String)) -> Self {
        Self {
            code,
            message,
            needs_config: false,
        }
    }
}

impl From<DayError> for DayFailure {
    fn from(error: DayError) -> Self {
        Self {
            reason: format!("{}: {}", error.code, error.message),
            needs_config: error.needs_config,
        }
    }
}

/// The sources that have not drained through `?1`, an interval end. A source
/// with unknown pending work counts as drained only through its coverage cutoff.
pub(crate) const STALE_SOURCES_SQL: &str = "SELECT source_key FROM source_runtime
         WHERE last_success_ms IS NULL OR last_success_ms < ?1 OR pending_known > 0
            OR (pending_unknown != 0 AND COALESCE(multiplier_covered_through_ms >= ?1, 0) = 0)
         ORDER BY source_key";

/// Tokens can arrive through any ingest source. A recent start can leave even
/// old intervals incomplete until sources have had a chance to drain.
fn multiplier_stale_sources(
    conn: &rusqlite::Connection,
    day: ProviderDay<'_>,
    snapshot_at_ms: i64,
    mode: DayMode,
) -> Result<Vec<String>, (String, String)> {
    let internal = |error: rusqlite::Error| ("internal".into(), error.to_string());
    let mut statement = conn.prepare_cached(STALE_SOURCES_SQL).map_err(internal)?;
    let mut sources = statement
        .query_map([day.interval_end_ms], |row| row.get::<_, String>(0))
        .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
        .map_err(internal)?;
    if matches!(mode, DayMode::SourceRepair) {
        sources.extend(
            day.missing_backlog_sources(conn)
                .map_err(multiplier_refusal)?
                .into_iter()
                // Only local ingest sources are tracked in the runtime table.
                .filter(|source| !source.starts_with("computer:")),
        );
        sources.sort_unstable();
    }
    wait_for_sources(&sources, snapshot_at_ms, mode, day.interval_end_ms)?;
    Ok(sources)
}

fn wait_for_sources(
    sources: &[String],
    snapshot_at_ms: i64,
    mode: DayMode,
    interval_end_ms: i64,
) -> Result<(), (String, String)> {
    if !sources.is_empty()
        && (matches!(mode, DayMode::SourceRepair)
            || snapshot_at_ms < mode.catch_up_deadline(interval_end_ms))
    {
        return Err((
            "source_reads_pending".into(),
            format!(
                "waiting for sources to drain through the interval end: {}",
                sources.join(", ")
            ),
        ));
    }
    Ok(())
}

fn disclose_stale_sources(
    observation: &mut multiplier::Observation,
    sources: &[String],
    add_reason: bool,
) {
    if !sources.is_empty() {
        observation.source_backlog = sources.to_vec();
        observation.routing_eligible = false;
        if add_reason {
            observation
                .eligibility_reasons
                .push("source_backlog".into());
        }
        observation.error_deflating.push_str(&format!(
            " stale_sources: {}; source read is stale or backlog remains, so late usage may be missing.",
            sources.join(", ")
        ));
    }
}

/// How many recorded calls one pass looks at for models not known yet, which
/// bounds how long it holds the writer. A first import records far more, so
/// discovery continues between full ticks while the pages are full.
const DISCOVERY_PAGE: i64 = 2000;
/// How long one pass keeps starting new model reads. Every catalog change makes
/// every model's timeline stale, a few hundred reads, so passes continue between
/// full ticks until none is left, as the summary backlog does.
const RATE_FETCH_PASS_BUDGET: Duration = Duration::from_millis(1500);
/// The deadline for one model's read, which is up to three fusiform calls
/// (current identity, its served history, and either the row that applies to
/// API keys or the history of a `<base>-<mode>` name's base). Each model gets
/// its own: when models shared the pass deadline, the first model's calls left
/// the next too little time, and its read timed out on this side, not
/// fusiform's.
const RATE_FETCH_MODEL_BUDGET: Duration = Duration::from_secs(5);

/// Nothing that is kept in memory after a commit is read from the rate tables:
/// not the step feed or the recent steps, not the sources' and quota's freshness,
/// not the read watermark. Reports read the tables themselves, and the Runs feed
/// follows every commit.
const RATES_CHANGE_SERVED_STATE: bool = false;

/// Refresh served timelines before multiplier work. The writer is held only for
/// discovery and publication. Timelines are keyed on fusiform's rates version,
/// so a catalog move that changes no price queues nothing. Returns what is left
/// for the passes between full ticks: recorded calls not looked at yet, or
/// unread models that may be tried now.
#[cfg(test)]
pub(super) fn rate_era_tick(
    state: &SharedState,
    backoff: &mut RateBackoff,
) -> Result<Option<RatesPending>, String> {
    catalog_rates_tick(state, backoff, None)
}

pub(super) fn catalog_rates_tick(
    state: &SharedState,
    backoff: &mut RateBackoff,
    plan_prices: Option<&dyn PlanPriceSource>,
) -> Result<Option<RatesPending>, String> {
    let Some(catalog) = state.catalog_client() else {
        return Ok(None);
    };
    let version = catalog
        .with_budget(RATE_FETCH_MODEL_BUDGET)
        .rates_version()
        .map_err(|error| format!("{error:?}"))?;
    backoff.catalog_seen(version);
    let result = rate_era_refresh(state, version, backoff);
    if let Some(source) = plan_prices {
        if let Err(error) = state.refresh_charge_basis(source, version) {
            tracing::warn!(target: "charge_basis", %error, "charge-basis facts refresh deferred");
        }
    }
    result
}

fn rate_era_refresh(
    state: &SharedState,
    version: i64,
    backoff: &mut RateBackoff,
) -> Result<Option<RatesPending>, String> {
    use astrocyte_core::rate_era;
    let more_calls = state.ordered_write(|tx| {
        let more = rate_era::discover(tx, DISCOVERY_PAGE).map_err(|error| error.message())?;
        rate_era::prepare(tx, version).map_err(|error| error.message())?;
        Ok((more, RATES_CHANGE_SERVED_STATE))
    })?;
    let unread = rate_era_fill(state, version, backoff)?;
    Ok((unread || more_calls).then_some(RatesPending {
        version,
        more_calls,
    }))
}

/// Reads unread model timelines for `version` until the pass budget is spent,
/// skipping models still waiting after a failure. Returns whether a model that
/// may be tried now is still unread; models only waiting out a failure leave
/// to the full tick after their wait.
fn rate_era_fill(
    state: &SharedState,
    version: i64,
    backoff: &mut RateBackoff,
) -> Result<bool, String> {
    let unread = fetch_rate_timelines(state, version, backoff)?;
    if state.catalog_trust().waiting().is_none() {
        state.ordered_write(|tx| {
            astrocyte_core::rate_era::retry_refused_calls_if_due(tx)
                .map_err(|error| error.message())?;
            Ok(((), RATES_CHANGE_SERVED_STATE))
        })?;
    }
    Ok(unread)
}

fn fetch_rate_timelines(
    state: &SharedState,
    version: i64,
    backoff: &mut RateBackoff,
) -> Result<bool, String> {
    use astrocyte_core::rate_era;
    let started = std::time::Instant::now();
    let Some(catalog) = state.catalog_client() else {
        return Ok(false);
    };
    let pending = state
        .with_read_op(|conn| {
            rate_era::pending(conn, 256).map_err(|error| (error.code().into(), error.message()))
        })
        .map_err(|(_, message)| message)?;
    let at_limit = pending.len() == 256;
    let mut attempted = false;
    let mut found_reference = false;
    for key in pending {
        if backoff.waiting(&key, std::time::Instant::now()) {
            continue;
        }
        if started.elapsed() >= RATE_FETCH_PASS_BUDGET {
            return Ok(true);
        }
        // A read can reveal a withdrawal. The models stay unread; asking for
        // each one would only record a failure against it.
        if state.catalog_trust().waiting().is_some() {
            return Ok(false);
        }
        attempted = true;
        let (provider, model) = key;
        let call = catalog.with_budget(RATE_FETCH_MODEL_BUDGET);
        let fetched = match rate_era::fetch(&call, &provider, &model) {
            Ok(fetched) => fetched,
            Err(error) => {
                // A catalog that doesn't answer at all fails every model the same
                // way. End the pass then, instead of logging a warning and
                // starting a wait for each of up to 256 models.
                if let Err(unreachable) =
                    catalog.with_budget(RATE_FETCH_MODEL_BUDGET).rates_version()
                {
                    return Err(format!("{unreachable:?}"));
                }
                if backoff.failed((provider.clone(), model.clone()), std::time::Instant::now()) {
                    tracing::warn!(target: "valuation", %provider, %model, error = %error.message(), "served timeline fetch deferred; retrying with backoff");
                }
                state.ordered_write(|tx| {
                    rate_era::record_failure(tx, &provider, &model, &error)
                        .map_err(|error| error.message())?;
                    Ok(((), RATES_CHANGE_SERVED_STATE))
                })?;
                continue;
            }
        };
        state.ordered_write(|tx| {
            rate_era::publish(tx, &fetched, version).map_err(|error| error.message())?;
            Ok(((), RATES_CHANGE_SERVED_STATE))
        })?;
        found_reference |= fetched.reference.is_some();
        backoff.succeeded(&(provider, model));
    }
    // Publishing can discover a reference target that wasn't in this page.
    Ok(found_reference || (at_limit && attempted))
}

enum DailyOutcome {
    Stopped,
    Deferred,
    Recorded(Vec<multiplier::Observation>),
}

fn record_multiplier_day(
    state: &SharedState,
    day: ProviderDay<'_>,
    snapshot_at_ms: i64,
    mode: DayMode,
    (version, observations): DayCalculation,
    stop: &AtomicBool,
) -> Result<DailyOutcome, DayFailure> {
    // A plan-price or catalog read may finish after shutdown starts. Leave the
    // complete day for the next refresher instead of committing part of it.
    if stop.load(Ordering::Relaxed) {
        return Ok(DailyOutcome::Stopped);
    }
    let written = state.ordered_write(|tx| {
        let format_error =
            |error: multiplier::MultiplierError| format!("{}: {}", error.code(), error.message());
        let written = if matches!(mode, DayMode::SourceRepair) {
            // An operator recompute or a new backlog may have arrived during
            // the served-price reads. Neither is a reason to publish this repair.
            if !day.needs_source_repair(tx).map_err(format_error)? {
                return Ok((false, false));
            }
            match multiplier_stale_sources(tx, day, snapshot_at_ms, mode) {
                Ok(_) => {}
                Err((code, _)) if code == "source_reads_pending" => return Ok((false, false)),
                Err((code, message)) => return Err(format!("{code}: {message}")),
            }
            day.reconcile(tx, snapshot_at_ms, &observations, &version)
                .map_err(format_error)?
                .is_some_and(|rows| !rows.is_empty())
        } else {
            day.record(tx, snapshot_at_ms, &observations)
                .map_err(format_error)?
        };
        if stop.load(Ordering::Relaxed) {
            return Err("multiplier stopped".into());
        }
        Ok((written, written))
    });
    if written.is_err() && stop.load(Ordering::Relaxed) {
        return Ok(DailyOutcome::Stopped);
    }
    if written.map_err(|reason| DayFailure {
        reason,
        needs_config: false,
    })? {
        crate::bus_publications::publish_multiplier(state);
        Ok(DailyOutcome::Recorded(observations))
    } else {
        Ok(DailyOutcome::Deferred)
    }
}

#[derive(Clone, Copy)]
enum DayMode {
    Original { process_started_at_ms: i64 },
    SourceRepair,
    Recompute,
}

impl DayMode {
    fn catch_up_deadline(self, interval_end_ms: i64) -> i64 {
        let wait_from_ms = match self {
            Self::Original {
                process_started_at_ms,
            } => interval_end_ms.max(process_started_at_ms),
            Self::SourceRepair | Self::Recompute => interval_end_ms,
        };
        wait_from_ms.saturating_add(MULTIPLIER_SOURCE_WAIT_MS)
    }
}

fn read_plan_prices(
    source: Option<&dyn PlanPriceSource>,
    request: PlanPricesRequest,
    observe: impl FnOnce(Option<&CatalogCallError>),
) -> Result<PlanPricesResponse, DayError> {
    let source = source.ok_or_else(|| DayError {
        code: "plan_prices_unavailable".into(),
        message: "plan prices are needed and fusiform is not configured".into(),
        needs_config: true,
    })?;
    let reply = source.plan_prices(request);
    observe(reply.as_ref().err());
    reply.map_err(|error| {
        DayError::from(multiplier_refusal(multiplier::MultiplierError::PlanPrices(
            format!("plan.prices: {}: {}", error.code, error.message),
        )))
    })
}

type DayCalculation = (
    provider_day::ProviderDayVersion,
    Vec<multiplier::Observation>,
);

#[cfg(test)]
thread_local! {
    static DAY_CAPTURE_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn compute_multiplier_day(
    state: &SharedState,
    plan_prices: Option<&dyn PlanPriceSource>,
    day: ProviderDay<'_>,
    snapshot_at_ms: i64,
    mode: DayMode,
) -> Result<DayCalculation, DayError> {
    let inputs = prepare_multiplier_day(
        state,
        |request| read_plan_prices(plan_prices, request, |_| {}),
        day,
        snapshot_at_ms,
        mode,
    )?;
    calculate_multiplier_day(state, inputs, snapshot_at_ms, mode, &Batch::Local)
}

struct DayInputs {
    version: provider_day::ProviderDayVersion,
    local: Option<(pools::PoolDayCapture, PlanPricesResponse, Vec<String>)>,
    request: Option<MultiplierHoursRequest>,
}

impl DayInputs {
    /// `inputs` are the captured day and the sources that are behind, or `None`
    /// for a day without quota readings.
    fn new(
        version: provider_day::ProviderDayVersion,
        inputs: Option<(pools::PoolDayCapture, Vec<String>)>,
        served: Option<PlanPricesResponse>,
        snapshot_at_ms: i64,
    ) -> Self {
        let Some(((capture, stale_sources), served)) = inputs.zip(served) else {
            return Self {
                version,
                local: None,
                request: None,
            };
        };
        let request = fleet_request(&capture.readings, &served, snapshot_at_ms);
        Self {
            version,
            local: Some((capture, served, stale_sources)),
            request,
        }
    }
}

/// What to ask other computers for a provider day, or `None` when no pool can
/// use their calls. If even a repair no longer has a measurable pool, obsolete
/// heads are replaced from local facts rather than asking peers for unused
/// figures.
fn fleet_request(
    readings: &pools::PoolReadingCapture,
    served: &PlanPricesResponse,
    snapshot_at_ms: i64,
) -> Option<MultiplierHoursRequest> {
    pools::plan_pools(readings, &served.quota_pools)
        .iter()
        .any(fleet_multiplier::measurable)
        .then(|| readings.multiplier_hours_request(snapshot_at_ms))
}

fn plan_prices_request(day: ProviderDay<'_>) -> PlanPricesRequest {
    PlanPricesRequest {
        provider_id: None,
        at_ms: Some(day.interval_end_ms),
    }
}

/// Whether a snapshot of a provider day holds the calls of its interval. They
/// are a week of all providers' calls, and by far the largest part.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Calls {
    Read,
    LeaveOut,
}

/// One snapshot of a provider day.
struct DayCapture {
    version: provider_day::ProviderDayVersion,
    /// The day and the sources that are behind, or `None` when there is nothing
    /// to measure.
    inputs: Option<(pools::PoolDayCapture, Vec<String>)>,
    /// Some pool could use the calls, and they were left out.
    calls_left_out: bool,
}

fn capture_multiplier_day(
    state: &SharedState,
    day: ProviderDay<'_>,
    snapshot_at_ms: i64,
    mode: DayMode,
    calls: Calls,
) -> Result<DayCapture, DayError> {
    state
        .with_read_op(|conn| {
            let nothing = |version| DayCapture {
                version,
                inputs: None,
                calls_left_out: false,
            };
            let readiness = multiplier_stale_sources(conn, day, snapshot_at_ms, mode);
            let readiness = if matches!(mode, DayMode::SourceRepair) {
                Ok(readiness?)
            } else {
                readiness
            };
            if !day.has_readings(conn).map_err(multiplier_refusal)? {
                return Ok(nothing(day.version(conn).map_err(multiplier_refusal)?));
            }
            // The first vault list can arrive after stored samples. Until it
            // does, leave the day open and skip reading its full inputs.
            if !conn
                .query_row(
                    "SELECT EXISTS (SELECT 1 FROM vault_plan_history)",
                    [],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(|error| ("internal".into(), error.to_string()))?
            {
                return Err((
                    "vault_plans_pending".into(),
                    "waiting for the first vault plan history".into(),
                ));
            }
            let version = day.version(conn).map_err(multiplier_refusal)?;
            // Quota readings alone tell us if any pool could use the calls.
            // A pending source must not trigger the interval's usage scan.
            let readings = pools::capture_pool_readings(
                conn,
                day.provider,
                day.interval_start_ms,
                day.interval_end_ms,
            )
            .map_err(multiplier_refusal)?;
            let potential_pools = pools::plan_pools(&readings, &[]);
            if potential_pools.is_empty() {
                return Ok(nothing(version));
            }
            let might_measure = potential_pools.iter().any(|pool| {
                matches!(
                    pool.diagnostic,
                    None | Some(
                        pools::PoolDiagnostic::WindowTie | pools::PoolDiagnostic::PoolListMissing
                    )
                )
            });
            let stale_sources = if might_measure {
                readiness?
            } else {
                Vec::new()
            };
            let capture = if might_measure && calls == Calls::Read {
                #[cfg(test)]
                DAY_CAPTURE_COUNT.with(|count| count.set(count.get() + 1));
                pools::capture_pool_calls(conn, readings).map_err(multiplier_refusal)?
            } else {
                pools::PoolDayCapture::without_calls(readings)
            };
            Ok(DayCapture {
                version,
                inputs: Some((capture, stale_sources)),
                calls_left_out: might_measure && calls == Calls::LeaveOut,
            })
        })
        .map_err(DayError::from)
}

/// Capture the whole provider day, then use served plan prices and pool lists
/// to tell which days can actually use a remote contribution.
fn prepare_multiplier_day(
    state: &SharedState,
    plan_prices: impl FnOnce(PlanPricesRequest) -> Result<PlanPricesResponse, DayError>,
    day: ProviderDay<'_>,
    snapshot_at_ms: i64,
    mode: DayMode,
) -> Result<DayInputs, DayError> {
    let DayCapture {
        version, inputs, ..
    } = capture_multiplier_day(state, day, snapshot_at_ms, mode, Calls::Read)?;
    let served = inputs
        .is_some()
        .then(|| plan_prices(plan_prices_request(day)))
        .transpose()?;
    Ok(DayInputs::new(version, inputs, served, snapshot_at_ms))
}

// One value at a time, on the stack of the stage's loop. A box would save nothing.
#[allow(clippy::large_enum_variant)]
enum PreparedDay {
    /// All that the day needs is here.
    Local(DayInputs),
    /// The day needs other computers. Its own calls aren't read yet.
    Fleet {
        request: MultiplierHoursRequest,
        served: PlanPricesResponse,
    },
}

/// The first step on a computer with a fleet: find out from the readings alone
/// what the day needs of the other computers. Collecting that can take many
/// ticks, and the day's own calls are of no use before.
fn prepare_fleet_day(
    state: &SharedState,
    plan_prices: impl FnOnce(PlanPricesRequest) -> Result<PlanPricesResponse, DayError>,
    day: ProviderDay<'_>,
    snapshot_at_ms: i64,
    mode: DayMode,
) -> Result<PreparedDay, DayError> {
    let DayCapture {
        version,
        inputs,
        calls_left_out,
    } = capture_multiplier_day(state, day, snapshot_at_ms, mode, Calls::LeaveOut)?;
    let Some(inputs) = inputs else {
        let nothing = DayInputs::new(version, None, None, snapshot_at_ms);
        return Ok(PreparedDay::Local(nothing));
    };
    let served = plan_prices(plan_prices_request(day))?;
    if let Some(request) = fleet_request(&inputs.0.readings, &served, snapshot_at_ms) {
        return Ok(PreparedDay::Fleet { request, served });
    }
    let inputs = if calls_left_out {
        capture_fleet_day(state, day, snapshot_at_ms, mode, None, served)?
    } else {
        DayInputs::new(version, Some(inputs), Some(served), snapshot_at_ms)
    };
    Ok(PreparedDay::Local(inputs))
}

/// The second step, once everything that `collected` asks for is here, or at
/// once for a day that needs no other computer. Readings, calls and history come
/// from one snapshot. If that snapshot needs other parts of the other computers'
/// days than were collected, the day goes on collecting.
fn capture_fleet_day(
    state: &SharedState,
    day: ProviderDay<'_>,
    snapshot_at_ms: i64,
    mode: DayMode,
    collected: Option<&MultiplierHoursRequest>,
    served: PlanPricesResponse,
) -> Result<DayInputs, DayError> {
    let DayCapture {
        version, inputs, ..
    } = capture_multiplier_day(state, day, snapshot_at_ms, mode, Calls::Read)?;
    let inputs = DayInputs::new(version, inputs, Some(served), snapshot_at_ms);
    if inputs.request.as_ref().is_some_and(|request| {
        collected.is_none_or(|collected| collected.cuts_ms != request.cuts_ms)
    }) {
        return Err(fleet_multiplier::collecting_days());
    }
    Ok(inputs)
}

fn calculate_multiplier_day(
    state: &SharedState,
    inputs: DayInputs,
    snapshot_at_ms: i64,
    mode: DayMode,
    batch: &Batch,
) -> Result<DayCalculation, DayError> {
    let DayInputs {
        version,
        local,
        request,
    } = inputs;
    let Some((capture, served, stale_sources)) = local else {
        return Ok((version, Vec::new()));
    };
    let (remote, missing) = batch.inputs(request.as_ref(), mode)?;
    let planned = pools::plan_pools(&capture.readings, &served.quota_pools);
    let models = capture.models_for_pools(&planned);
    let mut subset_models = capture.models_for_subsets(&planned, remote);
    if planned.iter().any(|pool| {
        fleet_multiplier::measurable(pool)
            && matches!(pool.coverage(), Some(pools::PoolCoverage::Subset(_)))
    }) {
        subset_models.extend(remote.iter().flat_map(|reply| reply.models()));
    }
    let (identities, rates) = if models.is_empty() && subset_models.is_empty() {
        (
            pools::PoolModelIdentities::default(),
            multiplier::ResolvedRates {
                resolved_at_ms: snapshot_at_ms,
                ..multiplier::ResolvedRates::default()
            },
        )
    } else {
        let catalog = state.catalog_client().ok_or_else(|| DayError {
            code: "catalog_unavailable".into(),
            message: "no fusiform catalog is connected, so no API rate can be read".into(),
            needs_config: true,
        })?;
        let resolve = |models| {
            pools::resolve_pool_models(&catalog, models, snapshot_at_ms)
                .map_err(multiplier_refusal)
                .map_err(DayError::from)
        };
        if !matches!(mode, DayMode::Recompute) {
            let rates = state
                .with_read_op(|conn| {
                    astrocyte_core::rate_era::resolved_rates(conn, &models, snapshot_at_ms)
                        .map_err(multiplier_refusal)
                })
                .map_err(DayError::from)?;
            (resolve(&subset_models)?.0, rates)
        } else if subset_models.is_empty() {
            (
                pools::PoolModelIdentities::default(),
                multiplier::resolve_rates(&catalog, &models, snapshot_at_ms)
                    .map_err(multiplier_refusal)
                    .map_err(DayError::from)?,
            )
        } else {
            subset_models.extend(models);
            resolve(&subset_models)?
        }
    };
    let mut observations = fleet_multiplier::assemble(
        &capture,
        &planned,
        &rates,
        &identities,
        &served,
        snapshot_at_ms,
        remote,
    )
    .map_err(multiplier_refusal)
    .map_err(DayError::from)?;
    let combined_sources = (!missing.is_empty()).then(|| {
        let mut sources = stale_sources.clone();
        sources.extend_from_slice(missing);
        sources.sort_unstable();
        sources.dedup();
        sources
    });
    for (row, pool) in observations.iter_mut().zip(&planned) {
        if pool.coverage().is_some() {
            let sources = if fleet_multiplier::measurable(pool) {
                combined_sources.as_deref().unwrap_or(&stale_sources)
            } else {
                &stale_sources
            };
            disclose_stale_sources(row, sources, pool.diagnostic.is_none());
        }
    }
    Ok((version, observations))
}

/// Recompute the same seven-day interval as the daily stage. Peer and catalog
/// reads finish before the write transaction; a refusal leaves all requested
/// days unchanged. Only chains with a stored pool scope are reconciled.
pub(crate) fn recompute_multiplier_day(
    state: &SharedState,
    plan_prices: Option<&dyn PlanPriceSource>,
    request: &multiplier::MultiplierRecomputeRequest,
    now_ms: i64,
) -> Result<serde_json::Value, (String, String)> {
    let day = &request.observation_day;
    let interval_end_ms = multiplier::utc_day_start_ms(day).ok_or_else(|| {
        (
            "malformed".to_string(),
            format!("observation_day {day:?} is not a YYYY-MM-DD date"),
        )
    })?;
    provider_day::check_complete(interval_end_ms, now_ms).map_err(multiplier_refusal)?;
    let mut batch = None;
    let mut attempt = || {
        recompute_completed_day(
            state,
            plan_prices,
            request,
            now_ms,
            interval_end_ms,
            &mut batch,
        )
    };
    let reply = match attempt() {
        Err((code, _)) if code == "provider_day_changed" => attempt(),
        result => result,
    }?;
    crate::bus_publications::publish_multiplier(state);
    Ok(reply)
}

fn recompute_completed_day(
    state: &SharedState,
    plan_prices: Option<&dyn PlanPriceSource>,
    request: &multiplier::MultiplierRecomputeRequest,
    now_ms: i64,
    interval_end_ms: i64,
    batch: &mut Option<Batch>,
) -> Result<serde_json::Value, (String, String)> {
    let day = &request.observation_day;
    let interval_start_ms = interval_end_ms - MULTIPLIER_INTERVAL_MS;
    let quota_providers = state.with_read_op(|conn| {
        if let Some(provider) = &request.quota_provider {
            if !provider_day::known(conn, provider).map_err(multiplier_refusal)? {
                return Err((
                    "unknown_quota_provider".into(),
                    format!("no readings or multiplier history for '{provider}'"),
                ));
            }
            Ok(vec![provider.clone()])
        } else {
            provider_day::providers(conn, day, interval_start_ms, interval_end_ms)
                .map_err(multiplier_refusal)
        }
    })?;
    if quota_providers.is_empty() {
        return Err((
            "unknown_quota_provider".into(),
            "no quota provider has readings or a recorded day in range".into(),
        ));
    }
    let mut prepared = Vec::new();
    for provider in &quota_providers {
        let day = ProviderDay {
            provider,
            day,
            interval_start_ms,
            interval_end_ms,
        };
        let inputs = prepare_multiplier_day(
            state,
            |request| read_plan_prices(plan_prices, request, |_| {}),
            day,
            now_ms,
            DayMode::Recompute,
        )
        .map_err(|error| (error.code, error.message))?;
        prepared.push((day, inputs));
    }
    let batch = match batch {
        Some(batch) => batch,
        None => batch.insert(match Peer::new(state) {
            Some(peer) => {
                let requests = prepared
                    .iter()
                    .filter_map(|(_, inputs)| inputs.request.clone())
                    .collect();
                peer.fetch(
                    state,
                    requests,
                    &AtomicBool::new(false),
                    FetchMode::Recompute,
                )
                .map_err(|error| (error.code, error.message))?
            }
            None => Batch::Local,
        }),
    };
    let mut calculations = Vec::new();
    let mut reopened = Vec::new();
    for (day, inputs) in prepared {
        let (version, rows) =
            calculate_multiplier_day(state, inputs, now_ms, DayMode::Recompute, batch)
                .map_err(|error| (error.code, error.message))?;
        if rows.iter().any(|row| {
            row.source_backlog
                .iter()
                .any(|source| source.starts_with("computer:"))
        }) {
            reopened.push((day.provider.into(), day.day.into()));
        }
        calculations.push((day, version, rows));
    }
    let reply = state.ordered_op_write(|tx| {
        let mut recomputed = Vec::new();
        for (day, version, rows) in &calculations {
            let appended = day
                .reconcile(tx, now_ms, rows, version)
                .map_err(multiplier_refusal)?
                .ok_or_else(|| {
                    (
                        "provider_day_changed".into(),
                        format!(
                            "{} {} changed while recompute was reading its inputs",
                            day.provider, day.day
                        ),
                    )
                })?;
            recomputed.extend(appended);
        }
        Ok((serde_json::json!({ "recomputed": recomputed }), true))
    })?;
    if !reopened.is_empty() {
        state
            .multiplier_reopened_days()
            .lock()
            .unwrap()
            .extend(reopened);
    }
    Ok(reply)
}

#[cfg(test)]
mod multiplier_stage_tests {
    include!("antigravity_pool_tests.rs");
    include!("stop_multiplier_tests.rs");
    include!("provider_day_tests.rs");
    include!("../refresher_bus_publications_tests.rs");
    include!("../refresher_multiplier_v2_tests.rs");
    include!("../refresher_rate_era_tests.rs");
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicUsize;

    use astrocyte_core::catalog_client::CatalogCallError;
    use astrocyte_core::store::MIGRATIONS;
    use fusiform_protocol::{
        CatalogGetRequest, CatalogGetResponse, PlanAmount, PlanPriceWire, PlanPricesRequest,
        PlanPricesResponse, QuotaPoolWire,
    };
    use serde_json::json;

    use super::*;

    mod fleet_multiplier_tests {
        use super::*;
        use crate::fleet::tests::{computer, roster, Daemon, Reply};
        use serde_json::Value;
        use std::sync::Mutex;

        include!("fleet_multiplier_day_tests.rs");

        const LOCAL: &str = "dddddddddddddddddddddddddddddddd";
        const REMOTE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        const DEADLINE: i64 = DAY_START + MULTIPLIER_SOURCE_WAIT_MS;

        #[derive(Clone, Copy)]
        enum RemoteState {
            Offline,
            /// Connected Devices has just started and doesn't know its modules.
            Unlisted,
            Pending,
            Clean,
            Transient,
            Disabled,
        }

        fn attest(state: &SharedState) {
            state.identify_budget_computer(Some(LOCAL.parse().unwrap()));
        }

        fn direct_state() -> SharedState {
            // In-memory migrations omit the store framework's metadata. The
            // pool reader needs the migration timestamp for fixture samples.
            let state = state::test_state();
            state.ordered_write(|tx| {
                tx.execute_batch("CREATE TABLE cortexkit_schema_version(namespace TEXT, version INTEGER, applied_at_unix INTEGER);
                                  INSERT INTO cortexkit_schema_version VALUES ('astrocyte',68,0)").unwrap();
                Ok(((), false))
            }).unwrap();
            state
        }

        fn add_stable_usage(state: &SharedState) {
            state.ordered_write(|tx| {
                for day in 1..=7 {
                    let id = format!("event-{day}");
                    tx.execute("INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,provider,model,charge_basis,account_ref,runner)
                                VALUES (?1,'opencode',?1,?2,?2,'openai','m','subscription_included','acct','thalamus')", params![id, DAY_START - day * DAY_MS]).unwrap();
                    tx.execute("INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                                SELECT event_key,'input','token','billed','usage.input',1000,0 FROM usage_event WHERE event_id=?1", [id]).unwrap();
                }
                Ok(((), true))
            }).unwrap();
        }

        fn install_peer(
            state: &SharedState,
            initial: RemoteState,
            remote: Option<SharedState>,
        ) -> (Daemon, Arc<Mutex<RemoteState>>) {
            let status = Arc::new(Mutex::new(initial));
            let daemon = Daemon::start({
                let status = status.clone();
                move |target, request| {
                    let status = *status.lock().unwrap();
                    let remote = remote.clone();
                    async move {
                        if target == "callosum" {
                            if request["op"] == "route.open" {
                                return Reply::Invalid;
                            }
                            return match status {
                                RemoteState::Transient => Reply::Refusal("fed_busy", "try later"),
                                RemoteState::Disabled => {
                                    Reply::Refusal("not_permitted", "no fleet")
                                }
                                RemoteState::Unlisted => {
                                    let mut peer =
                                        computer(REMOTE, "peer", Value::Null, true, true);
                                    peer["modules"] = json!([]);
                                    roster(vec![peer])
                                }
                                _ => {
                                    roster(vec![computer(REMOTE, "peer", Value::Null, true, true)])
                                }
                            };
                        }
                        assert_eq!(target, "fed:peer:astrocyte");
                        if matches!(status, RemoteState::Offline) {
                            return Reply::Refusal("fed_peer_away", "not reachable");
                        }
                        if matches!(status, RemoteState::Unlisted) {
                            return Reply::Refusal("fed_not_exposed", "no such module");
                        }
                        if request["op"] == "route.open" {
                            return Reply::Invalid;
                        }
                        let params = &request["params"];
                        assert_eq!(request["method"], "spend.share.read");
                        assert_eq!(params["v"], 1);
                        assert_eq!(params["part"], "multiplier_hours");
                        assert!(params.get("rates").is_none());
                        let end = params["interval_end_ms"].as_i64().unwrap();
                        if matches!(status, RemoteState::Pending) {
                            return Reply::Result(json!({"caught_up_at_ms":end - 1,"slices":[]}));
                        }
                        match remote {
                            Some(state) => {
                                crate::ops::dispatch_share_read(&state, params.clone()).into()
                            }
                            None => Reply::Result(json!({"caught_up_at_ms":end,"slices":[]})),
                        }
                    }
                }
            });
            daemon.install(state);
            (daemon, status)
        }

        fn head(state: &SharedState) -> Value {
            day_heads(state)
                .into_iter()
                .find(|row| row["window_pool_key"] == "primary")
                .unwrap()
        }

        fn assert_backlog(row: &Value, entry: &str) {
            assert_eq!(row["source_backlog"], json!([entry]));
            assert_eq!(row["routing_eligible"], false);
            assert!(row["eligibility_reasons"]
                .as_array()
                .unwrap()
                .contains(&json!("source_backlog")));
        }

        #[test]
        fn fleet_multiplier_recompute_reopens_the_running_refresher_skip_set() {
            let fusiform = FakeFusiform::new(false);
            let remote = direct_state();
            remote
                .ordered_write(|tx| {
                    tx.execute("DELETE FROM source_runtime", []).unwrap();
                    Ok(((), true))
                })
                .unwrap();
            add_stable_usage(&remote);
            install_catalog(&remote, &fusiform);
            rate_era_tick(&remote, &mut RateBackoff::default()).unwrap();

            let state = direct_state();
            attest(&state);
            seed_usage_with(&state, false);
            add_stable_usage(&state);
            install_catalog(&state, &fusiform);
            let (_daemon, status) = install_peer(&state, RemoteState::Offline, Some(remote));
            let mut stage =
                MultiplierStage::starting_at(Some(fusiform.clone()), DAY_START - DAY_MS);
            stage.tick(&state, false, DEADLINE - 1);
            assert!(day_heads(&state).is_empty());
            // The offline computer's day waits a minute before its next try.
            let retry = DEADLINE - 1 + MultiplierStage::FLEET_RETRY_FIRST_MS;
            stage.tick(&state, false, retry);
            let local = head(&state);
            assert_backlog(&local, &format!("computer:{REMOTE}"));
            assert_eq!(local["api_nanos"], 70_000_000);

            *status.lock().unwrap() = RemoteState::Clean;
            let recompute_at = finish_overlapping_days(&mut stage, &state, retry + 1);
            let repaired = head(&state);
            assert_eq!(
                repaired["supersedes"], local["observation_id"],
                "{:?}",
                stage.failure_logged
            );
            assert_eq!(repaired["source_backlog"], json!([]));
            assert_eq!(repaired["api_nanos"], 140_000_000);
            assert_eq!(repaired["subscription_nanos"], local["subscription_nanos"]);
            assert_eq!(repaired["routing_eligible"], true, "{repaired}");
            assert!(stage.recorded.contains(&("codex".into(), DAY.into())));

            *status.lock().unwrap() = RemoteState::Offline;
            recompute(&state, &fusiform, DAY, Some("codex"), recompute_at).unwrap();
            let reopened = head(&state);
            assert_backlog(&reopened, &format!("computer:{REMOTE}"));
            assert_eq!(reopened["api_nanos"], local["api_nanos"]);

            *status.lock().unwrap() = RemoteState::Clean;
            finish_overlapping_days(&mut stage, &state, recompute_at + 1);
            let repaired_again = head(&state);
            assert_eq!(repaired_again["supersedes"], reopened["observation_id"]);
            assert_eq!(repaired_again["api_nanos"], repaired["api_nanos"]);
            assert_eq!(repaired_again["source_backlog"], json!([]));
            assert_eq!(repaired_again["routing_eligible"], true);
        }

        #[test]
        fn fleet_multiplier_late_start_waits_and_restart_repairs_the_persisted_backlog() {
            let directory = tempfile::tempdir().unwrap();
            let state = state::leased_test_state(&directory);
            attest(&state);
            seed_usage(&state);
            let fusiform = FakeFusiform::new(false);
            install_catalog(&state, &fusiform);
            let (daemon, status) = install_peer(&state, RemoteState::Offline, None);
            let late_start = DEADLINE + 1;
            let late_deadline = late_start + MULTIPLIER_SOURCE_WAIT_MS;
            let mut stage = MultiplierStage::starting_at(Some(fusiform.clone()), late_start);
            stage.tick(&state, false, late_deadline - 1);
            assert!(day_heads(&state).is_empty());
            let retry = late_deadline - 1 + MultiplierStage::FLEET_RETRY_FIRST_MS;
            stage.tick(&state, false, retry);
            let local = head(&state);
            assert_backlog(&local, &format!("computer:{REMOTE}"));
            assert_eq!(local["api_nanos"], 10_000_000);

            drop(state);
            let restarted = state::leased_test_state(&directory);
            attest(&restarted);
            install_catalog(&restarted, &fusiform);
            daemon.install(&restarted);
            *status.lock().unwrap() = RemoteState::Clean;
            // A restart starts with no waits, so the repair runs at once.
            finish_overlapping_days(
                &mut MultiplierStage::starting_at(Some(fusiform), retry + 1),
                &restarted,
                retry + 1,
            );
            let repaired = head(&restarted);
            assert_eq!(repaired["supersedes"], local["observation_id"]);
            assert_eq!(repaired["source_backlog"], json!([]));
            assert_eq!(repaired["api_nanos"], local["api_nanos"]);
        }

        #[test]
        fn fleet_multiplier_waits_for_a_computer_whose_modules_are_not_known_yet() {
            let state = direct_state();
            attest(&state);
            seed_usage(&state);
            let fusiform = FakeFusiform::new(false);
            install_catalog(&state, &fusiform);
            let (_daemon, _status) = install_peer(&state, RemoteState::Unlisted, None);
            let mut stage = MultiplierStage::new(Some(fusiform));
            stage.tick(&state, false, DEADLINE - 1);
            assert!(day_heads(&state).is_empty());
            let retry = DEADLINE - 1 + MultiplierStage::FLEET_RETRY_FIRST_MS;
            stage.tick(&state, false, retry);
            assert_backlog(&head(&state), &format!("computer:{REMOTE}"));
        }

        #[test]
        fn fleet_multiplier_repeated_transient_discovery_does_not_append_repairs() {
            let state = direct_state();
            attest(&state);
            seed_usage(&state);
            let fusiform = FakeFusiform::new(false);
            install_catalog(&state, &fusiform);
            let (daemon, status) = install_peer(&state, RemoteState::Transient, None);
            let mut stage = MultiplierStage::new(Some(fusiform.clone()));
            let first = MultiplierStage::FLEET_RETRY_FIRST_MS;
            stage.tick(&state, false, DEADLINE - 1);
            assert!(day_heads(&state).is_empty());
            // Inside the minute's wait the day is not read again.
            stage.tick(&state, false, DEADLINE);
            assert!(day_heads(&state).is_empty());
            let retry = DEADLINE - 1 + first;
            stage.tick(&state, false, retry);
            let local = head(&state);
            assert_backlog(&local, "computer:discovery");
            let all = all_rows(&state);
            // The first repair runs on the next tick. It fails, so its wait
            // doubles and the tick after it asks nothing.
            stage.tick(&state, false, retry + 1);
            assert_eq!(all_rows(&state), all);
            let asked = daemon.requests().len();
            stage.tick(&state, false, retry + 2);
            assert_eq!(all_rows(&state), all);
            assert_eq!(
                daemon.requests().len(),
                asked,
                "a failed transient waits before it is retried"
            );
            *status.lock().unwrap() = RemoteState::Clean;
            finish_overlapping_days(&mut stage, &state, retry + 1 + 2 * first);
            let repaired = head(&state);
            assert_eq!(repaired["supersedes"], local["observation_id"]);
            assert_eq!(repaired["source_backlog"], json!([]));
        }

        #[test]
        fn fleet_multiplier_unattested_and_no_fleet_both_measure_locally() {
            for attested in [false, true] {
                let state = direct_state();
                if attested {
                    attest(&state);
                }
                seed_usage(&state);
                let fusiform = FakeFusiform::new(false);
                install_catalog(&state, &fusiform);
                let (daemon, _) = install_peer(&state, RemoteState::Disabled, None);
                let mut stage = MultiplierStage::new(Some(fusiform.clone()));
                stage.tick(&state, false, NOW);
                let local = head(&state);
                assert_eq!(local["source_backlog"], json!([]));
                assert_eq!(local["api_nanos"], 10_000_000);
                assert_eq!(daemon.requests().len(), usize::from(attested));
                recompute(&state, &fusiform, DAY, None, NOW + 1).unwrap();
                let recomputed = head(&state);
                assert_eq!(recomputed["supersedes"], local["observation_id"]);
                assert_eq!(recomputed["source_backlog"], json!([]));
                assert_eq!(recomputed["api_nanos"], local["api_nanos"]);
                assert_eq!(daemon.requests().len(), 2 * usize::from(attested));
            }
        }

        #[test]
        fn fleet_multiplier_pending_computer_blocks_recompute_until_the_deadline() {
            let state = direct_state();
            attest(&state);
            seed_usage(&state);
            let fusiform = FakeFusiform::new(false);
            install_catalog(&state, &fusiform);
            let (_daemon, _) = install_peer(&state, RemoteState::Pending, None);
            let error = recompute(&state, &fusiform, DAY, Some("codex"), DEADLINE - 1).unwrap_err();
            assert_eq!(error.0, "source_reads_pending");
            assert!(error.1.contains(&format!("computer:{REMOTE}")));
            assert!(all_rows(&state).is_empty());
            assert!(recorded_provider_days(&state).is_empty());
            recompute(&state, &fusiform, DAY, Some("codex"), DEADLINE).unwrap();
            let local = head(&state);
            assert_backlog(&local, &format!("computer:{REMOTE}"));
            assert_eq!(local["api_nanos"], 10_000_000);
        }

        #[test]
        fn fleet_multiplier_only_measurable_heads_use_remote_inputs() {
            let state = direct_state();
            attest(&state);
            seed_usage(&state);
            add_pool(&state, "extra:7:unknown", None, Some(10080));
            let fusiform = FakeFusiform::new(false);
            install_catalog(&state, &fusiform);
            let (daemon, _) = install_peer(&state, RemoteState::Offline, None);
            let mut stage = MultiplierStage::new(Some(fusiform.clone()));
            stage.tick(&state, false, DEADLINE);
            let heads = day_heads(&state);
            assert_eq!(heads.len(), 2);
            let measured = head(&state);
            assert_backlog(&measured, &format!("computer:{REMOTE}"));
            let diagnostic = heads
                .iter()
                .find(|row| row["pool_id"] == "unknown")
                .unwrap();
            assert_eq!(diagnostic["source_backlog"], json!([]));
            assert_eq!(diagnostic["eligibility_reasons"], json!(["scope_unstated"]));
            assert_eq!(
                daemon.requests().len(),
                1,
                "one discovery for the mixed day"
            );

            // An equal-duration all-model pool ties with the previously
            // measurable one. A repair can now replace both from local facts.
            add_pool(&state, "extra:3:tie", Some("all"), Some(10080));
            let marker = daemon.requests().len();
            stage.tick(&state, false, DEADLINE + 1);
            assert_eq!(daemon.requests().len(), marker);
            let repaired = head(&state);
            assert_eq!(repaired["supersedes"], measured["observation_id"]);
            assert_eq!(repaired["source_backlog"], json!([]));
            assert_eq!(repaired["eligibility_reasons"], json!(["window_tie"]));

            // A cold diagnostic-only drain must never even discover peers.
            let cold = direct_state();
            attest(&cold);
            seed_usage(&cold);
            add_pool(&cold, "extra:3:tie", Some("all"), Some(10080));
            install_catalog(&cold, &fusiform);
            daemon.install(&cold);
            MultiplierStage::new(Some(fusiform)).tick(&cold, false, DEADLINE);
            assert_eq!(daemon.requests().len(), marker);
            assert_eq!(head(&cold)["eligibility_reasons"], json!(["window_tie"]));
        }

        #[test]
        fn fleet_multiplier_recompute_retry_pins_providers_and_cuts() {
            #[derive(Clone, Copy, PartialEq, Eq)]
            enum Change {
                MarkerOnly,
                NewCut,
                NewProvider,
            }
            fn change_plan(tx: &Transaction<'_>, at_ms: i64, tier: &str) {
                assert!(astrocyte_core::vault_plan::append_in_tx(
                    tx,
                    &astrocyte_core::vault_plan::VaultPlan {
                        credential_id: "fixture:acct".into(),
                        provider: Some("openai".into()),
                        account_id: Some("acct".into()),
                        person_id: None,
                        plan_tier: Some(tier.into()),
                        plan_key: Some(format!("openai/{tier}")),
                        source: "detected".into(),
                        effective_from_ms: at_ms,
                        observed_at_ms: at_ms,
                    }
                )
                .unwrap());
            }
            let first_cut = DAY_START - 2 * DAY_MS + 123;
            for change in [Change::MarkerOnly, Change::NewCut, Change::NewProvider] {
                let state = direct_state();
                attest(&state);
                seed_usage(&state);
                let fusiform = FakeFusiform::new(false);
                install_catalog(&state, &fusiform);
                state
                    .ordered_write(|tx| {
                        change_plan(tx, first_cut, "pro_100");
                        Ok(((), true))
                    })
                    .unwrap();
                let daemon = Daemon::start({
                    let state = state.clone();
                    let first = Arc::new(AtomicBool::new(true));
                    move |target, request| {
                        let state = state.clone();
                        let first = first.clone();
                        async move {
                            if request["op"] == "route.open" {
                                return Reply::Invalid;
                            }
                            if target == "callosum" {
                                return roster(vec![computer(
                                    REMOTE,
                                    "peer",
                                    Value::Null,
                                    true,
                                    true,
                                )]);
                            }
                            if first.swap(false, Ordering::SeqCst) {
                                // This takes the in-memory store's one connection;
                                // a fleet wait holding a reader would deadlock it.
                                state.ordered_write(|tx| {
                                    let day = ProviderDay { provider: "codex", day: DAY, interval_start_ms: DAY_START - MULTIPLIER_INTERVAL_MS, interval_end_ms: DAY_START };
                                    assert!(day.record(tx, NOW, &[]).unwrap());
                                    match change {
                                        Change::MarkerOnly => {}
                                        Change::NewCut => change_plan(tx, first_cut + DAY_MS, "pro_20x"),
                                        Change::NewProvider => {
                                            tx.execute("INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider)
                                                        SELECT 'second',account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider FROM window_sample", []).unwrap();
                                        }
                                    }
                                    Ok(((), true))
                                }).unwrap();
                            }
                            Reply::Result(json!({"caught_up_at_ms":DAY_START,"slices":[]}))
                        }
                    }
                });
                daemon.install(&state);
                let result = recompute(&state, &fusiform, DAY, None, NOW);
                if change == Change::MarkerOnly {
                    assert!(!result.unwrap()["recomputed"].as_array().unwrap().is_empty());
                    assert!(!all_rows(&state).is_empty());
                } else {
                    assert_eq!(result.unwrap_err().0, "provider_day_changed");
                    assert!(all_rows(&state).is_empty());
                }
                assert_eq!(
                    recorded_provider_days(&state),
                    [("codex".into(), DAY.into(), NOW)]
                );
                let requests = daemon.requests();
                assert_eq!(
                    requests.len(),
                    8,
                    "one discovery and seven day parts with no second fetch on retry"
                );
                assert_eq!(
                    requests[6].1["params"],
                    json!({
                        "v":1, "part":"multiplier_hours", "provider":"codex",
                        "interval_start_ms":DAY_START - 2 * DAY_MS,
                        "interval_end_ms":DAY_START - DAY_MS, "snapshot_at_ms":NOW, "cuts_ms":[first_cut]
                    })
                );
            }
        }

        #[test]
        fn fleet_multiplier_timeout_covers_the_tick_and_does_not_hold_other_peers() {
            const OTHER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
            let state = direct_state();
            attest(&state);
            seed_usage(&state);
            let fusiform = FakeFusiform::new(false);
            install_catalog(&state, &fusiform);
            let (entered, mut waiting) = tokio::sync::mpsc::unbounded_channel();
            let slow_entered = Arc::new(tokio::sync::Notify::new());
            let slow_first = Arc::new(AtomicBool::new(true));
            let fast_first = Arc::new(AtomicBool::new(true));
            let daemon = Daemon::start(move |target, request| {
                let slow_entered = slow_entered.clone();
                let entered = entered.clone();
                let slow_first = slow_first.clone();
                let fast_first = fast_first.clone();
                async move {
                    if request["op"] == "route.open" {
                        entered.send(target.clone()).unwrap();
                        return Reply::Invalid;
                    }
                    if target == "callosum" {
                        return roster(vec![
                            computer(REMOTE, "slow", Value::Null, true, true),
                            computer(OTHER, "fast", Value::Null, true, true),
                        ]);
                    }
                    if target == "fed:slow:astrocyte" {
                        if slow_first.swap(false, Ordering::SeqCst) {
                            slow_entered.notify_one();
                            return std::future::pending().await;
                        }
                        return Reply::Refusal("fed_peer_away", "not reachable");
                    }
                    assert_eq!(target, "fed:fast:astrocyte");
                    if fast_first.swap(false, Ordering::SeqCst) {
                        tokio::time::timeout(
                            crate::test_support::HANG_GUARD,
                            slow_entered.notified(),
                        )
                        .await
                        .unwrap();
                        tokio::time::sleep(Duration::from_millis(3_100)).await;
                    }
                    Reply::Result(json!({"caught_up_at_ms":DAY_START,"slices":[]}))
                }
            });
            daemon.install(&state);
            let mut stage = MultiplierStage::new(Some(fusiform));
            stage.tick(&state, false, DEADLINE);
            let requests = daemon.requests();
            assert_eq!(
                requests
                    .iter()
                    .filter(|(target, _)| target == "fed:slow:astrocyte")
                    .count(),
                1
            );
            assert_eq!(
                requests
                    .iter()
                    .filter(|(target, _)| target == "fed:fast:astrocyte")
                    .count(),
                1
            );
            let opens: Vec<_> = std::iter::from_fn(|| waiting.try_recv().ok()).collect();
            assert_eq!(
                opens
                    .iter()
                    .filter(|target| *target == "fed:slow:astrocyte")
                    .count(),
                1
            );
            assert_eq!(
                opens
                    .iter()
                    .filter(|target| *target == "fed:fast:astrocyte")
                    .count(),
                1
            );
            assert!(day_heads(&state).is_empty());
            // The fast computer finished its first day despite taking more
            // than the three seconds allowed for an Analytics fetch. The next
            // tick asks for its next day.
            stage.tick(&state, false, DEADLINE + 1);
            let fast_starts: Vec<_> = daemon
                .requests()
                .into_iter()
                .filter(|(target, _)| target == "fed:fast:astrocyte")
                .map(|(_, request)| request["params"]["interval_start_ms"].as_i64().unwrap())
                .collect();
            assert_eq!(
                fast_starts,
                [DAY_START - 13 * DAY_MS, DAY_START - 12 * DAY_MS,]
            );
        }

        #[test]
        fn fleet_multiplier_stop_cancels_the_batch_before_any_day_is_written() {
            let state = direct_state();
            attest(&state);
            seed_usage(&state);
            let fusiform = FakeFusiform::new(false);
            install_catalog(&state, &fusiform);
            let stop = Arc::new(AtomicBool::new(false));
            let daemon = Daemon::start({
                let stop = stop.clone();
                move |target, request| {
                    let stop = stop.clone();
                    async move {
                        if request["op"] == "route.open" {
                            return Reply::Invalid;
                        }
                        if target == "callosum" {
                            return roster(vec![computer(REMOTE, "peer", Value::Null, true, true)]);
                        }
                        stop.store(true, Ordering::Relaxed);
                        std::future::pending().await
                    }
                }
            });
            daemon.install(&state);
            let mut stage = MultiplierStage::new(Some(fusiform));
            stage.tick_until_stopped(&state, false, DEADLINE, &stop);
            assert!(stop.load(Ordering::Relaxed));
            assert_eq!(daemon.requests().len(), 2);
            assert!(all_rows(&state).is_empty());
            assert!(recorded_provider_days(&state).is_empty());
        }
    }

    /// 2024-10-04T00:00Z plus an hour: the first tick of that UTC day.
    const DAY_START: i64 = 20_000 * DAY_MS;
    const NOW: i64 = DAY_START + 3_600_000;

    /// Serves one $10-per-million rate for every model, the Pro 20x plan
    /// price, and fusiform's history-boundary refusal. Plan-price calls are
    /// counted and can be made to fail. The rate can be changed, a rate key
    /// this decoder does not know can be added beside it, and every model can
    /// be refused as outside the catalog's coverage.
    struct FakeFusiform {
        catalog_calls: AtomicUsize,
        plan_calls: AtomicUsize,
        plan_instants: std::sync::Mutex<Vec<Option<i64>>>,
        quota_pools: std::sync::Mutex<Vec<QuotaPoolWire>>,
        future_plan_price: AtomicBool,
        dated_plan_refusal: std::sync::Mutex<Option<&'static str>>,
        plan_prices_fail: std::sync::atomic::AtomicBool,
        input_rate_units: std::sync::atomic::AtomicI64,
        unrecognized_key: std::sync::atomic::AtomicBool,
        unit_billing: std::sync::atomic::AtomicBool,
        reasoning_billing: AtomicBool,
        cache_write_ttl: std::sync::atomic::AtomicBool,
        uncovered: std::sync::atomic::AtomicBool,
        dated_snapshot_uncovered: AtomicBool,
        history_fingerprint: std::sync::atomic::AtomicI64,
        history_version: std::sync::atomic::AtomicI64,
        history_calls: AtomicUsize,
        /// Served as `rates_version`; 0 is what an older fusiform reports.
        rates_version: std::sync::atomic::AtomicI64,
        /// Catalog moves that change no price, such as a grade write.
        other_catalog_moves: std::sync::atomic::AtomicI64,
    }

    impl FakeFusiform {
        fn new(plan_prices_fail: bool) -> Arc<Self> {
            Arc::new(Self {
                catalog_calls: AtomicUsize::new(0),
                plan_calls: AtomicUsize::new(0),
                plan_instants: std::sync::Mutex::default(),
                quota_pools: std::sync::Mutex::default(),
                future_plan_price: AtomicBool::new(false),
                dated_plan_refusal: std::sync::Mutex::default(),
                plan_prices_fail: std::sync::atomic::AtomicBool::new(plan_prices_fail),
                input_rate_units: std::sync::atomic::AtomicI64::new(10_000_000_000),
                unrecognized_key: std::sync::atomic::AtomicBool::new(false),
                unit_billing: std::sync::atomic::AtomicBool::new(false),
                reasoning_billing: AtomicBool::new(false),
                cache_write_ttl: std::sync::atomic::AtomicBool::new(false),
                uncovered: std::sync::atomic::AtomicBool::new(false),
                dated_snapshot_uncovered: AtomicBool::new(false),
                history_fingerprint: std::sync::atomic::AtomicI64::new(320_000_000_000),
                history_version: std::sync::atomic::AtomicI64::new(1),
                history_calls: AtomicUsize::new(0),
                rates_version: std::sync::atomic::AtomicI64::new(0),
                other_catalog_moves: std::sync::atomic::AtomicI64::new(0),
            })
        }
    }

    impl CatalogConnection for FakeFusiform {
        fn catalog_history(
            &self,
            request: fusiform_protocol::HistoryRequest,
            _: Duration,
        ) -> Result<fusiform_protocol::HistoryResponse, CatalogCallError> {
            assert_eq!(request.served, Some(true));
            assert_eq!(request.fact_prefix.as_deref(), Some("rate."));
            self.history_calls.fetch_add(1, Ordering::SeqCst);
            let response = self.catalog_get(CatalogGetRequest {
                paged: false,
                page_token: None,
                source: None,
                at_ms: Some(1),
                fact_prefixes: Some(vec!["rate.".into()]),
                include_retired: true,
                provider_id: Some(request.provider_id.clone()),
                model_id: Some(request.model_id.clone()),
                auth_method: None,
            })?;
            let facts = response.models.values().next().unwrap();
            let served: BTreeMap<_, _> = facts
                .iter()
                .map(|(key, value)| {
                    (
                        key.clone(),
                        json!([{
                            "from_ms":1,"until_ms":null,"state":"value","value":value
                        }]),
                    )
                })
                .collect();
            Ok(serde_json::from_value(json!({"source":"fake", "provider_id":request.provider_id, "model_id":request.model_id,
                "fact_prefix":"rate.","served_by_key":served,"eras":[]})).unwrap())
        }

        fn catalog_status(
            &self,
            _: fusiform_protocol::StatusRequest,
        ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
            let fingerprint = self.input_rate_units.load(Ordering::SeqCst) * 32
                + i64::from(self.unrecognized_key.load(Ordering::SeqCst))
                + 2 * i64::from(self.unit_billing.load(Ordering::SeqCst))
                + 4 * i64::from(self.cache_write_ttl.load(Ordering::SeqCst))
                + 8 * i64::from(self.uncovered.load(Ordering::SeqCst));
            if self.history_fingerprint.swap(fingerprint, Ordering::SeqCst) != fingerprint {
                self.history_version.fetch_add(1, Ordering::SeqCst);
            }
            Ok(
                serde_json::from_value(serde_json::json!({"source": "fake",
                "catalog_version": self.history_version.load(Ordering::SeqCst) + self.other_catalog_moves.load(Ordering::SeqCst),
                "rates_version": self.rates_version.load(Ordering::SeqCst),
                "model_count": 0, "era_count": 0, "recent_polls": []}))
                .unwrap(),
            )
        }

        fn catalog_get(
            &self,
            request: CatalogGetRequest,
        ) -> Result<CatalogGetResponse, CatalogCallError> {
            self.catalog_calls.fetch_add(1, Ordering::SeqCst);
            if request.at_ms == Some(0) {
                return Err(CatalogCallError {
                    code: "no_coverage".into(),
                    message: "fusiform's history begins at 1".into(),
                });
            }
            // The served history fixture reads its rate at 1, independently
            // of the dated snapshots the multiplier queries for the day.
            if self.uncovered.load(Ordering::SeqCst)
                || (self.dated_snapshot_uncovered.load(Ordering::SeqCst)
                    && request.at_ms.is_some_and(|at_ms| at_ms > 1))
            {
                return Err(CatalogCallError {
                    code: "no_coverage".into(),
                    message: "the catalog has no row for this model".into(),
                });
            }
            let key = format!(
                "{}/{}",
                request.provider_id.unwrap(),
                request.model_id.unwrap()
            );
            let rate = json!({"state":"priced","units":self.input_rate_units.load(Ordering::SeqCst),"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}});
            let mut facts = BTreeMap::from([("rate.input".to_string(), rate.clone())]);
            facts.insert("rate.output".into(), json!({"state":"priced","units":20_000_000_000_i64,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}}));
            if self.reasoning_billing.load(Ordering::SeqCst) {
                facts.insert(
                    "rate.reasoning".into(),
                    json!({"state":"billed_as","key":"rate.output"}),
                );
            }
            if self.unrecognized_key.load(Ordering::SeqCst) {
                facts.insert("rate.input.above_context.272k".to_string(), rate);
            }
            if self.unit_billing.load(Ordering::SeqCst) {
                let unit_rate = json!({"state":"priced","units":4_500_000,"exponent":9,"currency":"USD",
                    "unit_provenance":{"kind":"stated"},"per":60,
                    "increment":{"kind":"unknown"},"minimum_quantity":{"kind":"unknown"}});
                facts.insert("rate.input_audio.per_second".into(), unit_rate.clone());
                facts.insert("rate.input.per_character".into(), unit_rate.clone());
                facts.insert(
                    "rate.output.per_image.size.large.quality.high".into(),
                    unit_rate,
                );
                for role in ["output_audio", "cached_input_audio"] {
                    facts.insert(
                        format!("rate.{role}"),
                        json!({"state":"priced","units":1,"exponent":9,
                        "currency":"USD","unit_provenance":{"kind":"stated"}}),
                    );
                }
            }
            if self.cache_write_ttl.load(Ordering::SeqCst) {
                for (key, units) in [
                    ("rate.cache_write", 10_000_000_000_i64),
                    ("rate.cache_write.ttl.5m", 12_500_000_000),
                    ("rate.cache_write.ttl.1h", 20_000_000_000),
                    (
                        "rate.cache_write.above_context.272000.ttl.12h",
                        40_000_000_000,
                    ),
                ] {
                    facts.insert(key.into(), json!({"state":"priced","units":units,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}}));
                }
            }
            Ok(CatalogGetResponse {
                trust_id: None,
                overrides: Vec::new(),
                source: "models.dev".into(),
                resolved_at_ms: request.at_ms.unwrap_or(1),
                catalog_version: 1,
                models: BTreeMap::from([(key, facts)]),
                withheld: vec![],
                uncertain: vec![],
                next_page_token: None,
                curated: vec![],
                quality_scores: None,
                canonical_links: vec![],
                wire_corrections: vec![],
                fact_overrides: vec![],
                retired: vec![],
                aliased: vec![],
                plane: None,
                billing_rules: vec![],
                login_methods: vec![],
                speed_twins: vec![],
                time_windows: vec![],
            })
        }
    }

    impl PlanPriceSource for FakeFusiform {
        fn plan_prices(
            &self,
            request: PlanPricesRequest,
        ) -> Result<PlanPricesResponse, CatalogCallError> {
            self.plan_calls.fetch_add(1, Ordering::SeqCst);
            self.plan_instants.lock().unwrap().push(request.at_ms);
            if let Some(message) = *self.dated_plan_refusal.lock().unwrap() {
                assert!(request.at_ms.is_some());
                return Err(CatalogCallError {
                    code: "bad_request".into(),
                    message: message.into(),
                });
            }
            if self.plan_prices_fail.load(Ordering::SeqCst) {
                return Err(CatalogCallError {
                    code: "unavailable".into(),
                    message: "fusiform is restarting".into(),
                });
            }
            let price = |tier: &str, minor_units, boundary_at_ms| PlanPriceWire {
                provider_id: "openai".into(),
                provider_name: None,
                tier: tier.into(),
                name: None,
                price: Some(PlanAmount {
                    minor_units,
                    exponent: 2,
                    currency: "USD".into(),
                    period: "month".into(),
                }),
                quota_value: None,
                service_tiers: None,
                concurrency: None,
                charge_basis: None,
                refusal_reason: None,
                boundary_at_ms,
                established_by: "fusiform".into(),
                established_at_ms: 0,
                review_by_ms: i64::MAX,
                source_ref: "https://example.invalid".into(),
            };
            let mut prices = vec![price("pro_20x", 20_000, 0), price("pro_100", 10_000, 0)];
            if self.future_plan_price.load(Ordering::SeqCst) {
                prices.push(price("pro_20x", 99_000, DAY_START + 1));
            }
            Ok(PlanPricesResponse {
                trust_id: None,
                prices,
                resolved_at_ms: NOW,
                tier_vocabulary: "vendor".into(),
                unit_policy: "list".into(),
                quota_pools: self.quota_pools.lock().unwrap().clone(),
                service_tier_models: Vec::new(),
                charge_basis: Vec::new(),
                plan_charge_basis: Vec::new(),
                credit_billing: Vec::new(),
            })
        }
    }

    const DESIRED: &str = r#"{
        "harness_ingest": {"enabled": true, "exclude": []}
    }"#;

    fn publish_desired(state: &SharedState) {
        publish_document(state, DESIRED);
    }

    fn publish_document(state: &SharedState, document: &str) {
        crate::managed_settings::apply(state, serde_json::from_str(document).unwrap()).unwrap();
    }

    #[test]
    fn ingest_exclusions_do_not_define_the_day() {
        for ingest in [
            r#"{"enabled": true, "exclude": ["opencode"]}"#,
            r#"{"enabled": false, "exclude": []}"#,
        ] {
            let directory = tempfile::tempdir().unwrap();
            let state = Arc::new(state::leased_test_state(&directory));
            let document = DESIRED.replace(
                r#""harness_ingest": {"enabled": true, "exclude": []}"#,
                &format!(r#""harness_ingest": {ingest}"#),
            );
            publish_document(&state, &document);
            let fusiform = FakeFusiform::new(false);
            install_catalog(&state, &fusiform);
            seed_usage(&state);
            let mut stage = MultiplierStage::new(Some(fusiform.clone()));
            stage.tick(&state, false, NOW);
            assert_eq!(
                current_day_observations(&state),
                [("codex".into(), DAY.into(), 10_000_000)]
            );
            assert!(stage.failure_logged.is_empty());
        }
    }

    fn add_vault_plan(state: &SharedState, id: &str, account: Option<&str>, tier: &str) {
        state
            .ordered_write(|tx| {
                astrocyte_core::vault_plan::append_in_tx(
                    tx,
                    &astrocyte_core::vault_plan::VaultPlan {
                        credential_id: id.into(),
                        provider: Some("openai".into()),
                        account_id: account.map(str::to_owned),
                        person_id: None,
                        plan_tier: Some(tier.into()),
                        plan_key: Some(format!("openai/{tier}")),
                        source: "detected".into(),
                        effective_from_ms: 0,
                        observed_at_ms: 0,
                    },
                )
                .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
    }

    fn install_catalog(state: &SharedState, fusiform: &Arc<FakeFusiform>) {
        let connection: Arc<dyn CatalogConnection> = fusiform.clone();
        state
            .install_catalog(Some(CatalogClient::connect(connection).unwrap()))
            .unwrap();
    }

    /// Dense, unsaturated quota history and 1,000 tokens from a CortexKit OpenCode chat inside
    /// the seven days before `DAY_START`, with no active reader runtime rows.
    fn seed_usage(state: &SharedState) {
        seed_usage_with(state, true);
    }

    fn seed_usage_with(state: &SharedState, with_event: bool) {
        seed_usage_with_window(state, with_event, Some(10080));
    }

    fn seed_usage_with_window(state: &SharedState, with_event: bool, minutes: Option<i64>) {
        seed_usage_with_scope(state, with_event, minutes, Some("all"));
    }

    fn seed_usage_with_scope(
        state: &SharedState,
        with_event: bool,
        minutes: Option<i64>,
        scope: Option<&str>,
    ) {
        state
            .ordered_write(|tx| {
                astrocyte_core::vault_plan::append_in_tx(tx,&astrocyte_core::vault_plan::VaultPlan {
                    credential_id:"fixture:acct".into(),provider:Some("openai".into()),account_id:Some("acct".into()),
                    person_id: None,
                    plan_tier:Some("pro_20x".into()),plan_key:Some("openai/pro_20x".into()),source:"config".into(),
                    effective_from_ms:0,observed_at_ms:0,
                }).map_err(|error|error.to_string())?;
                // The leased fixture seeds BROCA for drain tests; this fixture
                // has no active store reader unless a test adds one explicitly.
                tx.execute("DELETE FROM source_runtime", [])
                    .map_err(|error| error.to_string())?;
                 tx.execute("UPDATE cortexkit_schema_version SET applied_at_unix=0 WHERE namespace='astrocyte' AND version=68", [])
                     .map_err(|error| error.to_string())?;
                 for minute in (0..=7 * 24 * 60).step_by(5) {
                    let at_ms = DAY_START - 7 * DAY_MS + minute * 60_000;
                    let used = minute as f64 / 240.0;
                    tx.execute(
                        "INSERT INTO window_sample (provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider)
                          VALUES ('codex','acct','primary',?1,?2,?3,'2024-10-10T00:00:00Z',?4,'openai')",
                         params![at_ms * 1_000_000, used, minutes, scope],
                    )
                    .map_err(|error| error.to_string())?;
                }
                 if with_event {
                 tx.execute(
                     "INSERT INTO usage_event (event_id,producer,producer_lineage,producer_ref,occurred_at_ms,recorded_at_ms,provider,model,charge_basis,account_ref,runner)
                      VALUES ('e1','opencode','lineage','e1',?1,?1,'openai','m','subscription_included','acct','thalamus')",
                    [DAY_START - 2 * DAY_MS],
                )
                .map_err(|error| error.to_string())?;
                tx.execute(
                     "INSERT INTO measurement (event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                      VALUES ((SELECT event_key FROM usage_event WHERE event_id='e1'),'input','token','billed','usage.input',1000,0)",
                     [],
                 )
                 .map_err(|error| error.to_string())?;
                 }
                Ok(((), true))
            })
            .unwrap();
    }

    fn current_day_observations(state: &SharedState) -> Vec<(String, String, i64)> {
        state
            .with_read_op(|conn| {
                let mut statement = conn
                    .prepare("SELECT quota_provider, observation_day, api_nanos FROM multiplier_observation WHERE observation_day=?1 ORDER BY observation_id")
                    .unwrap();
                let rows = statement
                    .query_map([DAY], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap();
                Ok(rows)
            })
            .unwrap()
    }

    /// A catalog move that changes no price, such as a grade write, must not
    /// re-read every rate timeline; a rates-version move must. An older
    /// fusiform serves no rates version (0), and then any catalog move
    /// re-reads, as before rates_version existed.
    #[test]
    fn rate_timelines_are_reread_only_when_the_rates_version_moves() {
        for served in [true, false] {
            let directory = tempfile::tempdir().unwrap();
            let state = Arc::new(state::leased_test_state(&directory));
            publish_desired(&state);
            seed_usage(&state);
            let fusiform = FakeFusiform::new(false);
            if served {
                fusiform.rates_version.store(5, Ordering::SeqCst);
            }
            install_catalog(&state, &fusiform);
            let mut stage = MultiplierStage::new(Some(fusiform.clone()));
            stage.tick(&state, false, NOW);
            let first = fusiform.history_calls.load(Ordering::SeqCst);
            assert!(first > 0, "the first tick reads the timelines");
            stage.tick(&state, false, NOW);
            assert_eq!(fusiform.history_calls.load(Ordering::SeqCst), first);

            fusiform.other_catalog_moves.fetch_add(1, Ordering::SeqCst);
            stage.tick(&state, false, NOW);
            let after_grade = fusiform.history_calls.load(Ordering::SeqCst);
            if served {
                assert_eq!(after_grade, first, "a grade write re-read the timelines");
                fusiform.rates_version.store(6, Ordering::SeqCst);
                stage.tick(&state, false, NOW);
                assert!(fusiform.history_calls.load(Ordering::SeqCst) > first);
            } else {
                assert!(
                    after_grade > first,
                    "an older fusiform keys on the catalog version"
                );
            }
        }
    }

    #[test]
    fn multiplier_values_reasoning_only_with_the_served_billing_rule() {
        for declared in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let state = Arc::new(state::leased_test_state(&directory));
            publish_desired(&state);
            seed_usage(&state);
            state.ordered_write(|tx| {
                tx.execute("INSERT INTO measurement (event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                    VALUES ((SELECT event_key FROM usage_event WHERE event_id='e1'),'reasoning','token','billed','usage.reasoning',500,0)", [])
                    .map_err(|error| error.to_string())?;
                Ok(((), true))
            }).unwrap();
            let fusiform = FakeFusiform::new(false);
            fusiform.reasoning_billing.store(declared, Ordering::SeqCst);
            install_catalog(&state, &fusiform);
            MultiplierStage::new(Some(fusiform)).tick(&state, false, NOW);
            assert_eq!(
                current_day_observations(&state),
                [(
                    "codex".into(),
                    DAY.into(),
                    if declared { 20_000_000 } else { 0 }
                )]
            );
            let recorded: String = state.with_conn(|conn| conn.query_row(
                "SELECT reasoning_billed_as_output FROM multiplier_observation WHERE observation_day=?1", [DAY], |row| row.get(0))
                .map_err(|error| error.to_string())).unwrap();
            assert_eq!(recorded, "[]");
        }
    }

    #[test]
    fn cache_write_ttl_multiplier_day_is_recorded_and_values_split_writes() {
        for missing_lifetime in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let state = Arc::new(state::leased_test_state(&directory));
            publish_desired(&state);
            seed_usage(&state);
            state
                .ordered_write(|tx| {
                    let measurements = [
                        ("token", 100),
                        ("token_cache_5m", 200),
                        ("token_cache_1h", 300),
                    ]
                    .into_iter()
                    .chain(missing_lifetime.then_some(("token_cache_12h", 400)));
                    for (unit, quantity) in measurements {
                        tx.execute(
                            "INSERT INTO measurement (event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                             VALUES ((SELECT event_key FROM usage_event WHERE event_id='e1'),'cache_write',?1,'billed','usage.cache_write',?2,0)",
                            params![unit, quantity],
                        )
                        .map_err(|error| error.to_string())?;
                    }
                    Ok(((), true))
                })
                .unwrap();
            let fusiform = FakeFusiform::new(false);
            fusiform.cache_write_ttl.store(true, Ordering::SeqCst);
            install_catalog(&state, &fusiform);
            MultiplierStage::new(Some(fusiform)).tick(&state, false, NOW);
            assert_eq!(
                current_day_observations(&state),
                [(
                    "codex".into(),
                    DAY.into(),
                    if missing_lifetime { 0 } else { 19_500_000 }
                )]
            );
            let unpriced: String = state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT unpriced_tokens FROM multiplier_observation WHERE observation_day=?1",
                        [DAY],
                        |row| row.get(0),
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap();
            let unpriced: serde_json::Value = serde_json::from_str(&unpriced).unwrap();
            if missing_lifetime {
                // Missing rates exclude their hour from value and quota points,
                // but do not fail the day or claim the lifetime's price is zero.
                assert_eq!(unpriced[0]["reason"], "no_rate");
                assert_eq!(unpriced[0]["tokens"], 400);
            } else {
                assert_eq!(unpriced, json!([]));
            }
        }
    }

    #[test]
    fn unit_billing_multiplier_day_ignores_non_token_catalog_rates() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        seed_usage(&state);
        let fusiform = FakeFusiform::new(false);
        fusiform.unit_billing.store(true, Ordering::SeqCst);
        install_catalog(&state, &fusiform);
        MultiplierStage::new(Some(fusiform)).tick(&state, false, NOW);
        assert_eq!(
            current_day_observations(&state),
            [("codex".into(), DAY.into(), 10_000_000)]
        );
    }

    fn observation_days(state: &SharedState) -> Vec<String> {
        state
            .with_read_op(|conn| {
                let mut statement = conn
                    .prepare("SELECT observation_day FROM multiplier_observation ORDER BY observation_id")
                    .unwrap();
                Ok(statement
                    .query_map([], |row| row.get(0))
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap())
            })
            .unwrap()
    }

    fn source_success(state: &SharedState, source: &str, last_success_ms: Option<i64>) {
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT OR REPLACE INTO source_runtime
                     (source_key,source_module,desired_generation,last_success_ms,pending_known,pending_unknown)
                      VALUES (?1,?1,(SELECT generation FROM desired_config WHERE id = 1),?2,0,?3)",
                    params![source, last_success_ms, i64::from(last_success_ms.is_none())],
                )
                .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
    }

    #[test]
    fn a_day_that_failed_until_midnight_is_recorded_on_a_later_tick() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(true);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick(&state, false, NOW);
        assert!(observation_days(&state).is_empty());
        fusiform.plan_prices_fail.store(false, Ordering::SeqCst);
        stage.tick(&state, false, NOW + DAY_MS);
        assert!(observation_days(&state).contains(&DAY.to_string()));
        let before = all_rows(&state);
        MultiplierStage::new(Some(fusiform.clone())).tick(&state, false, NOW + DAY_MS + 60_000);
        assert_eq!(
            all_rows(&state),
            before,
            "restarts must not add another original"
        );
    }

    #[test]
    fn a_day_eight_days_back_is_never_attempted_automatically() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(true);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick(&state, false, NOW);
        fusiform.plan_prices_fail.store(false, Ordering::SeqCst);
        fusiform.plan_calls.store(0, Ordering::SeqCst);
        stage.tick(&state, false, NOW + 8 * DAY_MS);
        assert_eq!(
            recorded_provider_days(&state)
                .into_iter()
                .map(|(_, day, _)| day)
                .collect::<Vec<_>>(),
            (2..=8)
                .map(|offset| multiplier::utc_day(DAY_START + offset * DAY_MS).unwrap())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            observation_days(&state).len(),
            6,
            "the last day has no in-interval readings"
        );
        assert_eq!(fusiform.plan_calls.load(Ordering::SeqCst), 6);
    }

    #[test]
    fn two_missed_days_are_recorded_oldest_first() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick(&state, false, NOW);
        let before = observation_days(&state).len();
        fusiform.plan_prices_fail.store(true, Ordering::SeqCst);
        stage.tick(&state, false, NOW + DAY_MS);
        stage.tick(&state, false, NOW + 2 * DAY_MS);
        fusiform.plan_prices_fail.store(false, Ordering::SeqCst);
        stage.tick(&state, false, NOW + 2 * DAY_MS + 60_000);
        assert_eq!(
            &observation_days(&state)[before..],
            ["2024-10-05", "2024-10-06"]
        );
    }

    #[test]
    fn stale_multiplier_day_is_superseded_once_when_late_usage_drains() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        source_success(&state, "opencode", None);
        let timed_out = DAY_START + MULTIPLIER_SOURCE_WAIT_MS;
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick(&state, false, timed_out);
        let original = all_rows(&state);
        let report = || {
            crate::ops::dispatch(
                &state,
                crate::ops::OP_MULTIPLIER_REPORT,
                json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
            )
            .unwrap()
        };
        let stale = &report()["series"][0];
        assert_eq!(stale["source_backlog"], json!(["opencode"]));
        assert_eq!(stale["api_nanos"], 10_000_000);
        stage.tick(&state, false, timed_out + 1);
        assert_eq!(
            all_rows(&state),
            original,
            "do not recompute while a source is still behind"
        );
        state
            .ordered_write(|tx| {
                tx.execute("DELETE FROM source_runtime WHERE source_key='opencode'", [])
                    .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        stage.tick(&state, false, timed_out + 2);
        assert_eq!(
            all_rows(&state),
            original,
            "a source disappearing does not prove it drained"
        );

        record_late_usage(&state, timed_out + 3);
        source_success(&state, "opencode", Some(timed_out + 3));
        let mut restarted = MultiplierStage::new(Some(fusiform.clone()));
        restarted.tick(&state, false, timed_out + 3);
        let repaired = &report()["series"][0];
        assert_eq!(repaired["api_nanos"], 20_000_000);
        assert_eq!(repaired["source_backlog"], json!([]));
        assert_eq!(repaired["supersedes"], stale["observation_id"]);
        let history = all_rows(&state);
        assert_eq!(&history[..original.len()], original);
        assert!(history.len() > original.len());
        restarted.tick(&state, false, timed_out + 4);
        MultiplierStage::new(Some(fusiform)).tick(&state, false, timed_out + 5);
        assert_eq!(
            all_rows(&state),
            history,
            "the repair is not repeated, even after restart"
        );
    }

    #[test]
    fn pending_sources_skip_multiplier_usage_capture_on_each_tick() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        source_success(&state, "opencode-thalamus", None);

        DAY_CAPTURE_COUNT.with(|count| count.set(0));
        let mut stage = MultiplierStage::starting_at(Some(fusiform), NOW);
        for tick in 0..4 {
            stage.tick(&state, false, NOW + tick);
        }
        assert!(current_day_observations(&state).is_empty());
        assert_eq!(DAY_CAPTURE_COUNT.with(std::cell::Cell::get), 0);

        source_success(&state, "opencode-thalamus", Some(NOW + 4));
        stage.tick(&state, false, NOW + 4);
        assert!(DAY_CAPTURE_COUNT.with(std::cell::Cell::get) > 0);
        assert_eq!(
            current_day_observations(&state),
            [("codex".into(), DAY.into(), 10_000_000)]
        );
    }

    #[test]
    fn a_diagnostic_only_multiplier_day_is_identical_with_a_pending_source() {
        let run = |last_success| {
            let directory = tempfile::tempdir().unwrap();
            let state = Arc::new(state::leased_test_state(&directory));
            publish_desired(&state);
            let fusiform = FakeFusiform::new(false);
            install_catalog(&state, &fusiform);
            seed_usage_with_scope(&state, true, Some(10080), None);
            source_success(&state, "opencode-thalamus", last_success);
            DAY_CAPTURE_COUNT.with(|count| count.set(0));
            MultiplierStage::starting_at(Some(fusiform), NOW).tick(&state, false, NOW);
            assert_eq!(DAY_CAPTURE_COUNT.with(std::cell::Cell::get), 0);
            let report = crate::ops::dispatch(
                &state,
                crate::ops::OP_MULTIPLIER_REPORT,
                json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
            )
            .unwrap();
            assert_eq!(report["series"][0]["pool_scope"], "unknown");
            assert_eq!(report["series"][0]["source_backlog"], json!([]));
            all_rows(&state)
        };
        assert_eq!(run(None), run(Some(NOW)));
    }

    #[test]
    fn the_day_waits_for_active_sources_and_includes_their_late_usage() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        source_success(&state, "opencode", Some(DAY_START + 1));
        source_success(&state, "opencode-v2", Some(DAY_START - 1));
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick(&state, false, NOW);
        assert!(!observation_days(&state).contains(&DAY.to_string()));
        record_late_usage(&state, NOW);
        source_success(&state, "opencode-v2", Some(NOW + 60_000));
        stage.tick(&state, false, NOW + 60_000);
        let day_rows: Vec<_> = current_day_observations(&state)
            .into_iter()
            .filter(|row| row.1 == DAY)
            .collect();
        assert_eq!(day_rows, [("codex".into(), DAY.into(), 20_000_000)]);
        stage.tick(&state, false, NOW + 120_000);
        assert_eq!(
            observation_days(&state)
                .iter()
                .filter(|day| *day == DAY)
                .count(),
            1
        );
    }

    fn record_late_usage(state: &SharedState, recorded_at_ms: i64) {
        state.ordered_write(|tx| {
            tx.execute(
                "INSERT INTO usage_event (event_id,producer,producer_lineage,producer_ref,occurred_at_ms,recorded_at_ms,provider,model,charge_basis,account_ref,runner)
                  VALUES ('late','opencode','lineage','late',?1,?2,'openai','m','subscription_included','acct','thalamus')",
                params![DAY_START - DAY_MS, recorded_at_ms],
            ).map_err(|error| error.to_string())?;
            tx.execute(
                "INSERT INTO measurement (event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                 VALUES ((SELECT event_key FROM usage_event WHERE event_id='late'),'input','token','billed','usage.input',1000,0)", [],
            ).map_err(|error| error.to_string())?;
            Ok(((), true))
        }).unwrap();
    }

    #[test]
    fn backfill_waits_for_the_first_source_drain_but_has_a_startup_deadline() {
        let started_at_ms = DAY_START + 2 * DAY_MS;
        let before_deadline = started_at_ms + 7_200_000 - 1;
        for drained in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let state = Arc::new(state::leased_test_state(&directory));
            publish_desired(&state);
            let fusiform = FakeFusiform::new(false);
            install_catalog(&state, &fusiform);
            seed_usage(&state);
            source_success(&state, "opencode", None);
            let mut stage = MultiplierStage::starting_at(Some(fusiform), started_at_ms);
            stage.tick(&state, false, started_at_ms + 1);
            assert!(current_day_observations(&state).is_empty());
            assert!(!recorded_provider_days(&state)
                .iter()
                .any(|(_, day, _)| day == DAY));

            let record_at = if drained {
                let drained_at = started_at_ms + 2;
                source_success(&state, "opencode", Some(drained_at));
                drained_at
            } else {
                stage.tick(&state, false, before_deadline);
                assert!(current_day_observations(&state).is_empty());
                before_deadline + 1
            };
            stage.tick(&state, false, record_at);
            assert_eq!(
                current_day_observations(&state),
                [("codex".into(), DAY.into(), 10_000_000)],
                "after sources drain or the deadline elapses"
            );
            let report = crate::ops::dispatch(
                &state,
                crate::ops::OP_MULTIPLIER_REPORT,
                json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
            )
            .unwrap();
            let row = &report["series"][0];
            assert!(row["subscription_nanos"].as_i64().unwrap() > 0);
            if drained {
                assert_eq!(row["source_backlog"], json!([]));
            } else {
                assert_eq!(row["source_backlog"], json!(["opencode"]));
                assert_eq!(row["routing_eligible"], false);
                assert!(row["eligibility_reasons"]
                    .as_array()
                    .unwrap()
                    .contains(&json!("source_backlog")));
            }
        }
    }

    #[test]
    fn recompute_creates_a_missing_day_without_supersedes_and_refuses_unknown_provider() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        let outcome = recompute(&state, &fusiform, DAY, Some("codex"), NOW).unwrap();
        assert!(outcome["recomputed"][0]["supersedes"].is_null());
        assert_eq!(
            current_day_observations(&state),
            [("codex".into(), DAY.into(), 10_000_000)]
        );
        let before = all_rows(&state);
        assert_eq!(
            recompute(&state, &fusiform, DAY, Some("unknown"), NOW)
                .unwrap_err()
                .0,
            "unknown_quota_provider"
        );
        assert_eq!(all_rows(&state), before);
        let again = recompute(&state, &fusiform, DAY, Some("codex"), NOW + 1).unwrap();
        assert_eq!(
            again["recomputed"][0]["supersedes"],
            outcome["recomputed"][0]["observation_id"]
        );
    }

    #[test]
    fn recompute_rechecks_even_an_existing_days_sources() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        source_success(&state, "opencode", None);
        assert_eq!(
            recompute(&state, &fusiform, DAY, Some("codex"), NOW)
                .unwrap_err()
                .0,
            "source_reads_pending"
        );
        assert!(all_rows(&state).is_empty());
        let created =
            recompute(&state, &fusiform, DAY, Some("codex"), DAY_START + 7_200_000).unwrap();
        assert!(created["recomputed"][0]["supersedes"].is_null());
        let text: String = state
            .with_read_op(|conn| {
                conn.query_row(
                    "SELECT error_deflating FROM multiplier_observation",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| ("internal".into(), error.to_string()))
            })
            .unwrap();
        assert!(text.contains("stale_sources: opencode"), "{text}");
        assert_eq!(
            recompute(&state, &fusiform, DAY, Some("codex"), NOW)
                .unwrap_err()
                .0,
            "source_reads_pending"
        );
        let corrected =
            recompute(&state, &fusiform, DAY, Some("codex"), DAY_START + 7_200_001).unwrap();
        assert_eq!(
            corrected["recomputed"][0]["supersedes"],
            created["recomputed"][0]["observation_id"]
        );
        assert_eq!(all_rows(&state).len(), 2);
    }

    #[test]
    fn a_pre_multiplier_generation_does_not_gate_the_provider_day() {
        use astrocyte_core::store::storage_descriptor_at_store;
        use cortexkit_store::open_sqlite;
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("ledger.db");
        {
            let store =
                open_sqlite(&storage_descriptor_at_store(&database.to_string_lossy())).unwrap();
            let before_multiplier = MIGRATIONS
                .iter()
                .position(|migration| migration.version == 15)
                .unwrap();
            store
                .migrate("astrocyte", &MIGRATIONS[..before_multiplier])
                .unwrap();
            store.with_conn(|conn| {
                conn.execute(
                    "UPDATE desired_config SET generation=3, poll_interval_secs=45,
                     content_hash='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
                     WHERE id=1",
                    [],
                )?;
                conn.execute("UPDATE source_runtime SET desired_generation=(SELECT generation FROM desired_config WHERE id=1)", [])?;
                Ok(())
            }).unwrap();
        }
        let state = Arc::new(state::leased_test_state(&directory));
        assert_eq!(state.desired_generation(), 3);
        assert_eq!(state.desired_config().poll_interval_secs, 45);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);

        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick(&state, false, NOW);
        assert_eq!(
            current_day_observations(&state),
            [("codex".into(), DAY.into(), 10_000_000)]
        );
        assert_eq!(fusiform.plan_calls.load(Ordering::SeqCst), 7);

        publish_desired(&state);
        assert_eq!(state.desired_generation(), 4);
        stage.tick(&state, false, NOW);
        stage.tick(&state, false, NOW + 60_000);
        MultiplierStage::new(Some(fusiform.clone())).tick(&state, false, NOW + 120_000);
        // 1,000 tokens at $10 per million.
        assert_eq!(
            current_day_observations(&state),
            [("codex".to_string(), "2024-10-04".to_string(), 10_000_000)]
        );
        assert_eq!(fusiform.plan_calls.load(Ordering::SeqCst), 7);
    }

    #[test]
    fn stored_generation_hydrates_without_reading_removed_members() {
        let directory = tempfile::tempdir().unwrap();
        let old = json!({
            "poll_interval_secs": 45,
            "harness_ingest": { "enabled": true, "exclude": ["omp"] },
            "reasoning_billed_as_output": ["openai"],
            "subscription_multiplier": {
                "api_twins": {"openai-codex":"openai"},
                "plan_price_overrides": {},
                "quota_providers": {"codex": {"accounts":{"old":{"plan":"openai/pro_20x","price_override":null}}}}
            }
        });
        let bytes = serde_json::to_vec(&old).unwrap();
        let column = old["subscription_multiplier"].to_string();
        {
            let state = state::leased_test_state(&directory);
            state.ordered_write(|tx| {
                tx.execute("UPDATE desired_config SET generation=3,poll_interval_secs=45,harness_ingest=?1,canonical_bytes=?2,subscription_multiplier=?3 WHERE id=1",
                    params![old["harness_ingest"].to_string(), bytes, column]).map_err(|error| error.to_string())?;
                tx.execute("UPDATE source_runtime SET desired_generation=3", []).map_err(|error| error.to_string())?;
                Ok(((), true))
            }).unwrap();
        }
        let state = Arc::new(state::leased_test_state(&directory));
        assert_eq!(state.desired_generation(), 3);
        assert_eq!(state.desired_config().poll_interval_secs, 45);
        assert_eq!(
            state.desired_config().harness_ingest,
            config::HarnessIngest {
                enabled: true,
                exclude: vec!["omp".into()],
            }
        );
        state.with_conn(|conn| {
            let stored: (Vec<u8>, String) = conn.query_row("SELECT canonical_bytes,subscription_multiplier FROM desired_config WHERE id=1", [], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
            assert_eq!(stored, (bytes, column));
            assert!(astrocyte_core::vault_plan::at(conn, 1).unwrap().is_empty());
            Ok(())
        }).unwrap();
        publish_desired(&state);
        assert_eq!(state.desired_generation(), 4);
        state.with_conn(|conn| {
            let stored: (Vec<u8>, Option<String>) = conn.query_row("SELECT canonical_bytes,subscription_multiplier FROM desired_config WHERE id=1", [], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
            assert_eq!(stored, (config::default_desired().canonical_bytes, None));
            Ok(())
        }).unwrap();
    }

    /// A day whose inputs cannot be read writes nothing and is retried on
    /// every later tick: the first tick after 00:00Z fails, a later one
    /// succeeds, and exactly one observation exists for the day.
    #[test]
    fn a_failed_day_is_retried_until_it_is_recorded_once() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(true);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick(&state, false, NOW);
        stage.tick(&state, false, NOW + 60_000);
        assert!(current_day_observations(&state).is_empty());
        assert_eq!(
            fusiform.plan_calls.load(Ordering::SeqCst),
            14,
            "every tick retries each missing day"
        );
        fusiform.plan_prices_fail.store(false, Ordering::SeqCst);
        stage.tick(&state, false, NOW + 120_000);
        stage.tick(&state, false, NOW + 180_000);
        assert_eq!(
            current_day_observations(&state),
            [("codex".to_string(), "2024-10-04".to_string(), 10_000_000)]
        );
        assert_eq!(
            fusiform.plan_calls.load(Ordering::SeqCst),
            21,
            "recorded days are not recomputed"
        );
    }

    #[test]
    fn catalog_trust_withdrawn_publishes_no_new_day_until_it_returns() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        let trust_file = fusiform_protocol::catalog_trust_path(directory.path());
        std::fs::create_dir_all(trust_file.parent().unwrap()).unwrap();
        std::fs::write(
            &trust_file,
            include_bytes!("../../test-vectors/fusiform-catalog-trust-v1/withdrawn-file.json"),
        )
        .unwrap();
        state
            .configure_catalog_trust(directory.path(), fusiform.clone())
            .unwrap();
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick_days(&state, false, NOW, &AtomicBool::new(false));
        assert!(current_day_observations(&state).is_empty());
        assert_eq!(fusiform.plan_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            state
                .public_projection()
                .health(NOW)
                .multiplier_plan_refusal
                .as_deref(),
            Some("catalog_withdrawn")
        );
        std::fs::write(
            &trust_file,
            include_bytes!("../../test-vectors/fusiform-catalog-trust-v1/upgraded-file.json"),
        )
        .unwrap();
        state.catalog_trust().expire_check_for_test();
        stage.tick(&state, false, NOW);
        assert_eq!(
            current_day_observations(&state),
            [("codex".to_string(), "2024-10-04".to_string(), 10_000_000)]
        );
        assert_eq!(
            state
                .public_projection()
                .health(NOW)
                .multiplier_plan_refusal,
            None
        );
    }

    #[test]
    fn dated_plan_price_bad_request_backs_off_across_provider_days() {
        use tracing::span::{Attributes, Id, Record};
        use tracing::{Event, Level, Metadata, Subscriber};

        struct Warnings(Arc<AtomicUsize>);
        impl Subscriber for Warnings {
            fn enabled(&self, metadata: &Metadata<'_>) -> bool {
                metadata.target() == "multiplier" && *metadata.level() == Level::WARN
            }
            fn event(&self, event: &Event<'_>) {
                if self.enabled(event.metadata()) {
                    self.0.fetch_add(1, Ordering::SeqCst);
                }
            }
            fn new_span(&self, _: &Attributes<'_>) -> Id {
                Id::from_u64(1)
            }
            fn record(&self, _: &Id, _: &Record<'_>) {}
            fn record_follows_from(&self, _: &Id, _: &Id) {}
            fn enter(&self, _: &Id) {}
            fn exit(&self, _: &Id) {}
        }

        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        *fusiform.dated_plan_refusal.lock().unwrap() =
            Some("dated plan.prices requires store mode");
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        let warnings = Arc::new(AtomicUsize::new(0));
        let _subscriber = crate::test_support::listen_to_logs(Warnings(warnings.clone()));
        let health_status = state.public_projection().health(NOW).status;
        stage.tick(&state, false, NOW);
        let stop = AtomicBool::new(false);
        let early = stage.dated_plan_backoff.as_ref().unwrap().retry_at - Duration::from_secs(1);
        stage.tick_days_at(&state, false, NOW, &stop, &|| early);
        assert_eq!(fusiform.plan_calls.load(Ordering::SeqCst), 1);
        assert_eq!(warnings.load(Ordering::SeqCst), 1);
        let health = state.public_projection().health(NOW);
        assert_eq!(health.status, health_status);
        assert_eq!(
            health.multiplier_plan_refusal.as_deref(),
            Some("plan.prices: bad_request: dated plan.prices requires store mode")
        );
        assert!(current_day_observations(&state).is_empty());

        for seconds in [120, 240, 480, 600, 600] {
            let retry_at = stage.dated_plan_backoff.as_ref().unwrap().retry_at;
            stage.tick_days_at(&state, false, NOW, &stop, &|| retry_at);
            assert_eq!(
                stage.dated_plan_backoff.as_ref().unwrap().delay,
                Duration::from_secs(seconds)
            );
        }
        assert_eq!(fusiform.plan_calls.load(Ordering::SeqCst), 6);
        assert_eq!(warnings.load(Ordering::SeqCst), 1);

        *fusiform.dated_plan_refusal.lock().unwrap() =
            Some("server cannot serve this dated request");
        let retry_at = stage.dated_plan_backoff.as_ref().unwrap().retry_at;
        stage.tick_days_at(&state, false, NOW, &stop, &|| retry_at);
        assert_eq!(warnings.load(Ordering::SeqCst), 2);
        let wait = stage.dated_plan_backoff.as_ref().unwrap();
        assert_eq!(wait.delay, DatedPlanBackoff::FIRST);
        assert_eq!(
            state
                .public_projection()
                .health(NOW)
                .multiplier_plan_refusal
                .as_deref(),
            Some("plan.prices: bad_request: server cannot serve this dated request")
        );

        *fusiform.dated_plan_refusal.lock().unwrap() = None;
        let retry_at = wait.retry_at;
        stage.tick_days_at(&state, false, NOW, &stop, &|| retry_at);
        assert!(stage.dated_plan_backoff.is_none());
        assert_eq!(warnings.load(Ordering::SeqCst), 2);
        assert!(state
            .public_projection()
            .health(NOW)
            .multiplier_plan_refusal
            .is_none());
        assert_eq!(
            current_day_observations(&state),
            [("codex".into(), DAY.into(), 10_000_000)]
        );
    }

    #[test]
    fn dated_plan_backoff_is_timed_from_the_refusal_not_the_tick_start() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        *fusiform.dated_plan_refusal.lock().unwrap() =
            Some("dated plan.prices requires store mode");
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        let stop = AtomicBool::new(false);
        // The tick starts at `origin`; the refused plan call finishes 30
        // seconds later, standing in for a slow rate refresh or earlier days.
        let origin = Instant::now();
        let refused_at = origin + Duration::from_secs(30);
        let clock = || match fusiform.plan_calls.load(Ordering::SeqCst) {
            0 => origin,
            _ => refused_at,
        };
        stage.tick_days_at(&state, false, NOW, &stop, &clock);
        assert_eq!(fusiform.plan_calls.load(Ordering::SeqCst), 1);
        let wait = stage.dated_plan_backoff.as_ref().unwrap();
        assert_eq!(wait.delay, DatedPlanBackoff::FIRST);
        assert_eq!(wait.retry_at, refused_at + DatedPlanBackoff::FIRST);

        // One second short of the full delay after the refusal, no retry.
        let early = refused_at + DatedPlanBackoff::FIRST - Duration::from_secs(1);
        stage.tick_days_at(&state, false, NOW, &stop, &|| early);
        assert_eq!(fusiform.plan_calls.load(Ordering::SeqCst), 1);
    }

    /// A failure is logged once per day and reason, and a failure only the
    /// configuration can cure once per reason whatever the day.
    #[test]
    fn a_failed_day_is_logged_once_per_day_and_reason() {
        let mut stage = MultiplierStage::new(None);
        let failure = |reason: &str, needs_config| DayFailure {
            reason: reason.into(),
            needs_config,
        };
        assert!(stage.log_failure("codex", "d1", failure("unavailable", false)));
        assert!(!stage.log_failure("codex", "d1", failure("unavailable", false)));
        assert!(stage.log_failure("codex", "d1", failure("refused", false)));
        assert!(stage.log_failure("codex", "d2", failure("refused", false)));
        assert!(!stage.log_failure("codex", "d1", failure("unavailable", false)));
        assert!(!stage.log_failure("codex", "d1", failure("refused", false)));
        assert!(stage.log_failure("codex", "d2", failure("no catalog", true)));
        assert!(
            !stage.log_failure("codex", "d3", failure("no catalog", true)),
            "a configuration-only failure is logged once per reason, not per day"
        );
        assert!(stage.log_failure("codex", "d3", failure("no plan prices", true)));
    }

    /// While fusiform's history boundary is still being discovered the day
    /// waits for it instead of failing, and is recorded once it is known.
    #[test]
    fn a_pending_catalog_defers_the_day_instead_of_failing_it() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        seed_usage(&state);
        let fusiform = FakeFusiform::new(false);
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick(&state, true, NOW);
        assert!(current_day_observations(&state).is_empty());
        install_catalog(&state, &fusiform);
        stage.tick(&state, false, NOW + 60_000);
        assert_eq!(current_day_observations(&state).len(), 1);
    }

    const DAY: &str = "2024-10-04";

    /// A catalog serving a rate key this decoder does not know cannot be
    /// read, so the day fails as an outage does: no row, the reason logged
    /// once for the day, and the row written on a later tick once the
    /// catalog reads cleanly.
    #[test]
    fn an_unreadable_catalog_writes_no_row_until_it_reads_cleanly() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        fusiform.unrecognized_key.store(true, Ordering::SeqCst);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick(&state, false, NOW);
        assert!(
            current_day_observations(&state).is_empty(),
            "an unreadable day writes nothing"
        );
        let (_, logged_day, reason) = stage
            .failure_logged
            .iter()
            .find(|(provider, day, _)| provider == "codex" && day.as_deref() == Some(DAY))
            .unwrap()
            .clone();
        assert_eq!(logged_day.as_deref(), Some(DAY));
        assert!(
            reason.starts_with("rate_fact_unrecognized: ")
                && reason.contains("rate.input.above_context.272k"),
            "{reason}"
        );
        stage.tick(&state, false, NOW + 60_000);
        assert!(
            current_day_observations(&state).is_empty(),
            "a retry of the same catalog fails again"
        );
        assert!(
            !stage.log_failure(
                "codex",
                DAY,
                DayFailure {
                    reason: reason.clone(),
                    needs_config: false,
                }
            ),
            "the same day and reason is already logged"
        );
        fusiform.unrecognized_key.store(false, Ordering::SeqCst);
        // The failed model's timeline read waits before its next try; this
        // stands in for that wait passing.
        stage.rate_backoff.waits.clear();
        stage.tick(&state, false, NOW + 120_000);
        assert_eq!(
            current_day_observations(&state),
            [("codex".to_string(), DAY.to_string(), 10_000_000)]
        );
    }

    /// A model the catalog has no row for is something the catalog says, not
    /// a failure to read it: the row is written, its tokens counted unpriced.
    #[test]
    fn no_catalog_coverage_still_writes_the_row_with_unpriced_tokens() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        fusiform.uncovered.store(true, Ordering::SeqCst);
        seed_usage(&state);
        MultiplierStage::new(Some(fusiform.clone())).tick(&state, false, NOW);
        assert_eq!(
            current_day_observations(&state),
            [("codex".to_string(), DAY.to_string(), 0)]
        );
        let unpriced: serde_json::Value = state
            .with_read_op(|conn| {
                conn.query_row(
                    "SELECT unpriced_tokens FROM multiplier_observation WHERE observation_day=?1",
                    [DAY],
                    |row| row.get::<_, String>(0),
                )
                .map(|text| serde_json::from_str(&text).unwrap())
                .map_err(|error| ("internal".into(), error.to_string()))
            })
            .unwrap();
        assert_eq!(
            unpriced,
            json!([{"reason":"no_catalog_coverage","model":"opencode/openai/m","role":"input","tokens":1000,"measurements":1}])
        );
        let report = crate::ops::dispatch(
            &state,
            crate::ops::OP_MULTIPLIER_REPORT,
            json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
        )
        .unwrap();
        let head = &report["latest"][0];
        assert!(head["subscription_nanos"].as_i64().unwrap() > 0);
        assert!(
            head["delta_percent"].as_f64().unwrap() < 42.0,
            "the unknown-price hour is excluded, not the other clean hours"
        );
        assert!(head["fee_paid_nanos"].as_i64().unwrap() > 0);
        assert_eq!(head["multiplier"], serde_json::Value::Null);
        assert_eq!(head["fee_multiplier"], serde_json::Value::Null);
        assert_eq!(head["unpriced_tokens"], unpriced);

        let originals = all_rows(&state);
        MultiplierStage::new(Some(fusiform.clone())).tick(&state, false, NOW + 60_000);
        assert_eq!(
            all_rows(&state),
            originals,
            "an unmeasurable day is complete"
        );
        let outcome = recompute(&state, &fusiform, DAY, None, NOW + 120_000).unwrap();
        assert_eq!(
            outcome["recomputed"][0]["multiplier"],
            serde_json::Value::Null
        );
        assert_eq!(
            outcome["recomputed"][0]["fee_multiplier"],
            serde_json::Value::Null
        );
        let corrected = crate::ops::dispatch(
            &state,
            crate::ops::OP_MULTIPLIER_REPORT,
            json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
        )
        .unwrap();
        assert_eq!(corrected["series"].as_array().unwrap().len(), 1);
        assert_eq!(corrected["series"][0]["api_nanos"], 0);
        assert_eq!(
            corrected["series"][0]["multiplier"],
            serde_json::Value::Null
        );
        assert_eq!(
            corrected["series"][0]["fee_multiplier"],
            serde_json::Value::Null
        );
        assert_eq!(corrected["series"][0]["unpriced_tokens"], unpriced);
        let pace = crate::ops::dispatch(
            &state,
            crate::ops::OP_MULTIPLIER_PACE,
            json!({"quota_provider":"codex", "from_ms":DAY_START - DAY_MS, "to_ms":DAY_START}),
        )
        .unwrap_err();
        assert_eq!(
            pace.0, "no_multiplier_observation",
            "pace never uses an ineligible calibration"
        );
    }

    fn recompute(
        state: &SharedState,
        fusiform: &Arc<FakeFusiform>,
        day: &str,
        quota_provider: Option<&str>,
        now_ms: i64,
    ) -> Result<serde_json::Value, (String, String)> {
        recompute_multiplier_day(
            state,
            Some(fusiform.as_ref()),
            &multiplier::MultiplierRecomputeRequest {
                observation_day: day.into(),
                quota_provider: quota_provider.map(str::to_string),
            },
            now_ms,
        )
    }

    /// Every multiplier row, all columns, to prove a refusal changed nothing.
    fn all_rows(state: &SharedState) -> Vec<Vec<rusqlite::types::Value>> {
        state
            .with_read_op(|conn| {
                let mut statement = conn
                    .prepare("SELECT * FROM multiplier_observation ORDER BY observation_id")
                    .unwrap();
                let count = statement.column_count();
                let rows = statement
                    .query_map([], |row| {
                        (0..count)
                            .map(|index| row.get::<_, rusqlite::types::Value>(index))
                            .collect()
                    })
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap();
                Ok(rows)
            })
            .unwrap()
    }

    #[test]
    fn provider_day_uses_valid_closer_after_stale_midnight_sample() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        add_vault_plan(&state, "fixture:acct", Some("acct"), "pro_20x");
        seed_final_hour(&state, true);

        MultiplierStage::new(Some(fusiform)).tick(&state, false, NOW);
        let heads = day_heads(&state);
        assert_eq!(heads.len(), 1);
        assert_eq!(heads[0]["input_tokens"], 1000, "{heads:?}");
        assert_eq!(heads[0]["api_nanos"], 10_000_000);
        assert_eq!(heads[0]["delta_percent"], json!(12.0));
    }

    fn seed_final_hour(state: &SharedState, stale_midnight: bool) {
        state.ordered_write(|tx| {
            tx.execute("DELETE FROM source_runtime", []).unwrap();
            for minute in (0..=60).step_by(5) {
                let stale = minute == 60 && stale_midnight;
                let reset = if stale { "2024-10-05T00:00:00Z" } else { "2024-10-10T00:00:00Z" };
                tx.execute(
                    "INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider)
                     VALUES ('codex','acct','primary',?1,?2,10080,?3,'all','openai')",
                    params![(DAY_START - 3_600_000 + minute * 60_000) * 1_000_000, minute / 5, reset],
                ).unwrap();
            }
            if stale_midnight {
                tx.execute(
                    "INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider)
                     VALUES ('codex','acct','primary',?1,13,10080,'2024-10-10T00:00:00Z','all','openai')",
                    [(DAY_START + 5 * 60_000) * 1_000_000],
                ).unwrap();
            }
            tx.execute(
                "INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,provider,model,charge_basis,account_ref,runner)
                 VALUES ('final-hour','opencode','final-hour',?1,?1,'openai','m','subscription_included','acct','thalamus')",
                [DAY_START - 60_000],
            ).unwrap();
            tx.execute(
                "INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                 SELECT event_key,'input','token','billed','usage.input',1000,0 FROM usage_event WHERE event_id='final-hour'",
                [],
            ).unwrap();
            Ok(((), true))
        }).unwrap();
    }

    #[test]
    fn provider_day_counts_named_and_extra_pool_once_for_same_id() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        add_pool(&state, "extra:7:primary", Some("all"), Some(10080));

        MultiplierStage::new(Some(fusiform)).tick(&state, false, NOW);
        let heads = day_heads(&state);
        assert_eq!(heads.len(), 1);
        assert_eq!(heads[0]["pool_id"], "primary");
        assert_eq!(heads[0]["input_tokens"], 1000);
        assert_eq!(heads[0]["api_nanos"], 10_000_000);
    }

    #[test]
    fn provider_day_discloses_conflicting_alias_readings_without_losing_other_pools() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        add_pool(&state, "secondary", Some("all"), Some(10080));
        state.ordered_write(|tx| {
            tx.execute("INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider)
                        SELECT provider,account_ref,'extra:7:primary',fetched_at_instant,used_percent+1,window_minutes,resets_at,model_scope,api_provider
                        FROM window_sample WHERE pool_key='primary' AND fetched_at_instant=?1",
                       [DAY_START * 1_000_000]).unwrap();
            Ok(((), true))
        }).unwrap();

        MultiplierStage::new(Some(fusiform)).tick(&state, false, NOW);
        let heads = day_heads(&state);
        assert_eq!(heads.len(), 2);
        let conflict = heads.iter().find(|r| r["pool_id"] == "primary").unwrap();
        assert_eq!(
            conflict["eligibility_reasons"],
            json!(["pool_reading_conflict"])
        );
        assert_eq!(conflict["routing_eligible"], false);
        assert!(conflict["multiplier"].is_null());
        assert!(conflict["fee_multiplier"].is_null());
        let measured = heads.iter().find(|r| r["pool_id"] == "secondary").unwrap();
        assert_eq!(measured["input_tokens"], 1000);
        assert_eq!(measured["api_nanos"], 10_000_000);
    }

    #[test]
    fn provider_day_records_valid_pool_alongside_zero_minute_pool() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        add_pool(&state, "extra:4:Faux", Some("subset"), Some(0));

        MultiplierStage::new(Some(fusiform)).tick(&state, false, NOW);
        let heads = day_heads(&state);
        assert_eq!(heads.len(), 1);
        assert_eq!(heads[0]["pool_id"], "primary");
        assert_eq!(heads[0]["api_nanos"], 10_000_000);
    }

    #[test]
    fn provider_day_waits_for_delayed_first_vault_plan() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_final_hour(&state, false);

        let mut stage = MultiplierStage::starting_at(Some(fusiform.clone()), NOW);
        stage.tick(&state, false, NOW);
        assert!(
            recorded_provider_days(&state).is_empty(),
            "no empty marker before vault catch-up"
        );
        assert!(stage.failure_logged.is_empty());

        let deadline = NOW + MULTIPLIER_SOURCE_WAIT_MS;
        stage.tick(&state, false, deadline);
        assert!(
            recorded_provider_days(&state).is_empty(),
            "deadline must not mark the day complete"
        );
        assert_eq!(stage.failure_logged.len(), 1);
        stage.tick(&state, false, deadline + 1);
        assert_eq!(stage.failure_logged.len(), 1);
        assert_eq!(fusiform.plan_calls.load(Ordering::SeqCst), 0);

        assert_eq!(
            recompute(&state, &fusiform, DAY, Some("codex"), deadline + 1)
                .unwrap_err()
                .0,
            "vault_plans_pending"
        );
        assert!(recorded_provider_days(&state).is_empty());
        MultiplierStage::starting_at(Some(fusiform), deadline + 1).tick(
            &state,
            false,
            deadline + 1,
        );
        assert!(recorded_provider_days(&state).is_empty());
        add_vault_plan(&state, "fixture:acct", Some("acct"), "pro_20x");
        stage.tick(&state, false, deadline + 2);
        let heads = day_heads(&state);
        assert_eq!(heads.len(), 1);
        assert_eq!(heads[0]["input_tokens"], 1000);
        assert_eq!(heads[0]["api_nanos"], 10_000_000);
    }

    #[test]
    fn recompute_rejects_future_day_and_preserves_latest() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick(&state, false, NOW);
        let previous = recorded_provider_days(&state);
        let tomorrow = multiplier::utc_day(DAY_START + DAY_MS).unwrap();
        let result = recompute(&state, &fusiform, &tomorrow, Some("codex"), NOW);
        let latest = crate::ops::dispatch(
            &state,
            crate::ops::OP_MULTIPLIER_REPORT,
            json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + DAY_MS + 1}),
        )
        .unwrap();
        assert_eq!(latest["latest"][0]["observation_day"], DAY);
        assert_eq!(result.unwrap_err().0, "invalid_range");
        assert_eq!(recorded_provider_days(&state), previous);
        stage.tick(&state, false, DAY_START + DAY_MS);
        assert!(recorded_provider_days(&state).contains(&(
            "codex".into(),
            tomorrow,
            DAY_START + DAY_MS
        )));
    }

    #[test]
    fn recompute_preserves_newer_pool_heads_for_provider_and_all_provider_requests() {
        struct BeforePlanPrices<'a> {
            inner: &'a FakeFusiform,
            before: std::sync::Mutex<Option<Box<dyn FnOnce() + Send + 'a>>>,
        }
        impl PlanPriceSource for BeforePlanPrices<'_> {
            fn plan_prices(
                &self,
                request: PlanPricesRequest,
            ) -> Result<PlanPricesResponse, CatalogCallError> {
                let before = self.before.lock().unwrap().take();
                if let Some(before) = before {
                    before();
                }
                self.inner.plan_prices(request)
            }
        }

        let mut results = Vec::new();
        for only_provider in [true, false] {
            let directory = tempfile::tempdir().unwrap();
            let state = state::leased_test_state(&directory);
            let fusiform = FakeFusiform::new(false);
            install_catalog(&state, &fusiform);
            seed_usage(&state);
            let newer_provider = if only_provider { "codex" } else { "alpha" };
            let newer_pool = if only_provider {
                "extra:5:Fable"
            } else {
                "primary"
            };
            let scope = if only_provider { "subset" } else { "all" };
            fusiform.quota_pools.lock().unwrap().push(
                serde_json::from_value(json!({
                    "provider_id":"openai", "pool_id":"Fable", "models":["openai/m"],
                    "source_ref":"https://example.invalid/pools", "quote":"test coverage",
                    "established_at_ms":0, "review_by_ms":i64::MAX
                }))
                .unwrap(),
            );
            let append = |first: bool| {
                state.ordered_write(|tx| {
                    tx.execute("INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider)
                                SELECT ?1,account_ref,?2,fetched_at_instant,used_percent,window_minutes,resets_at,?3,api_provider
                                FROM window_sample WHERE provider='codex' AND pool_key='primary' AND (fetched_at_instant=?4)=?5",
                               params![newer_provider, newer_pool, scope, DAY_START * 1_000_000, first]).unwrap();
                    Ok(((), true))
                }).unwrap();
            };
            append(true);
            let delayed = BeforePlanPrices {
                inner: &fusiform,
                before: std::sync::Mutex::new(Some(Box::new(|| {
                    append(false);
                    recompute(&state, &fusiform, DAY, Some(newer_provider), NOW + 1).unwrap();
                }))),
            };
            let result = recompute_multiplier_day(
                &state,
                Some(&delayed),
                &multiplier::MultiplierRecomputeRequest {
                    observation_day: DAY.into(),
                    quota_provider: only_provider.then(|| "codex".into()),
                },
                NOW,
            )
            .unwrap();
            let measured = day_heads(&state).into_iter().find(|row| {
                row["quota_provider"] == newer_provider && row["window_pool_key"] == newer_pool
            });
            results.push((
                only_provider,
                measured.map(|row| row["api_nanos"].clone()),
                result["recomputed"].as_array().unwrap().len(),
            ));
        }
        assert_eq!(
            results,
            [
                (true, Some(json!(10_000_000)), 2),
                (false, Some(json!(10_000_000)), 2)
            ]
        );
    }

    /// A recompute appends a row superseding the day's head, priced with the
    /// catalog as it is now. The report then serves that row in the day's
    /// slot, and the daily stage does not add another row for the day.
    #[test]
    fn a_recompute_supersedes_the_day_and_the_report_serves_it() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        MultiplierStage::new(Some(fusiform.clone())).tick(&state, false, NOW);
        let original_id = all_rows(&state).last().unwrap()[0].clone();

        fusiform
            .input_rate_units
            .store(20_000_000_000, Ordering::SeqCst);
        let later = NOW + 3 * DAY_MS;
        let outcome = recompute(&state, &fusiform, DAY, None, later).unwrap();
        assert_eq!(outcome["recomputed"].as_array().unwrap().len(), 1);
        assert_eq!(
            current_day_observations(&state),
            [
                ("codex".to_string(), DAY.to_string(), 10_000_000),
                ("codex".to_string(), DAY.to_string(), 20_000_000),
            ]
        );
        let rusqlite::types::Value::Integer(original_id) = original_id else {
            panic!("observation_id is an integer");
        };
        assert_eq!(outcome["recomputed"][0]["supersedes"], original_id);

        let report = crate::ops::dispatch(
            &state,
            crate::ops::OP_MULTIPLIER_REPORT,
            json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
        )
        .unwrap();
        assert_eq!(report["latest"].as_array().unwrap().len(), 1);
        assert_eq!(report["latest"][0]["api_nanos"], 20_000_000);
        assert_eq!(report["latest"][0]["supersedes"], original_id);
        assert_eq!(report["latest"][0]["interval_end_ms"], DAY_START);
        assert_eq!(report["latest"][0]["snapshot_at_ms"], later);
        let series = report["series"].as_array().unwrap();
        assert_eq!(series.len(), 1, "one row per provider and day: {series:?}");
        assert_eq!(series[0]["api_nanos"], 20_000_000);

        // The daily stage sees the day as recorded, corrected or not.
        let mut stage = MultiplierStage::new(Some(fusiform.clone()));
        stage.tick(&state, false, NOW + 60_000);
        assert_eq!(current_day_observations(&state).len(), 2);

        // A second recompute supersedes the correction, not the original.
        fusiform
            .input_rate_units
            .store(30_000_000_000, Ordering::SeqCst);
        let again = recompute(&state, &fusiform, DAY, Some("codex"), later + 1).unwrap();
        assert_eq!(
            again["recomputed"][0]["supersedes"],
            outcome["recomputed"][0]["observation_id"]
        );
    }

    #[test]
    fn served_recompute_accepts_a_provider_known_only_by_an_empty_day() {
        let directory = tempfile::tempdir().unwrap();
        let state = state::leased_test_state(&directory);
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO multiplier_provider_day VALUES ('empty',?1,?2)",
                    params![DAY, NOW],
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        let before = all_rows(&state);
        let request = |provider| json!({"observation_day": DAY, "quota_provider": provider});
        let dispatch =
            |params| crate::ops::dispatch(&state, crate::ops::OP_MULTIPLIER_RECOMPUTE, params);
        assert_eq!(
            dispatch(request("missing")).unwrap_err().0,
            "unknown_quota_provider"
        );
        assert_eq!(
            dispatch(request("empty")).unwrap(),
            json!({"recomputed": []})
        );
        assert_eq!(
            dispatch(json!({"observation_day": DAY})).unwrap(),
            json!({"recomputed": []})
        );
        assert_eq!(all_rows(&state), before);
    }

    /// Each refusal writes nothing: a malformed day, an unknown provider,
    /// and a computation that fails because the catalog still cannot be read.
    #[test]
    fn a_refused_recompute_leaves_the_store_unchanged() {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_usage(&state);
        MultiplierStage::new(Some(fusiform.clone())).tick(&state, false, NOW);
        let before = all_rows(&state);
        assert_eq!(before.len(), 7);

        let code = |result: Result<serde_json::Value, (String, String)>| result.unwrap_err().0;
        assert_eq!(
            code(recompute(&state, &fusiform, "2024-10-4", None, NOW)),
            "malformed"
        );
        assert_eq!(
            code(recompute(&state, &fusiform, DAY, Some("claude"), NOW)),
            "unknown_quota_provider"
        );
        fusiform.unrecognized_key.store(true, Ordering::SeqCst);
        assert_eq!(
            code(recompute(&state, &fusiform, DAY, None, NOW)),
            "rate_fact_unrecognized"
        );
        assert_eq!(all_rows(&state), before);

        // Dispatch preserves unknown-provider refusal and rejects an operator
        // identity supplied by the caller.
        for (params, expected) in [
            (
                json!({"observation_day": "2024-10-05", "quota_provider": "unknown"}),
                "unknown_quota_provider",
            ),
            (
                json!({"observation_day": DAY, "operator": "someone"}),
                "malformed",
            ),
        ] {
            let (code, message) =
                crate::ops::dispatch(&state, crate::ops::OP_MULTIPLIER_RECOMPUTE, params.clone())
                    .unwrap_err();
            assert_eq!(code, expected, "{params}: {message}");
        }
        assert_eq!(all_rows(&state), before);
    }
}
