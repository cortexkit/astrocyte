//! Time-of-day price windows: whether a call falls in a provider's named
//! window (DeepSeek's and Ollama Cloud's `peak`), so that its token
//! measurements price from `rate.<role>.window.<name>` instead of the base
//! rate.
//!
//! Fusiform serves each provider's dated window definitions in the
//! `time_windows` list of a `catalog.get` reply, beside the window rates. A
//! call is in a window when a definition of the call's provider was in force
//! at the call's instant (`established_at_ms <= t < until_ms`, or with no end),
//! the definition lists no models or lists the call's catalog model id
//! exactly, one of its weekly spans holds the instant's UTC weekday and minute
//! (start inclusive, end exclusive), and none of its exceptions holds the
//! instant (`from_ms <= t < until_ms`).

use std::collections::{BTreeMap, BTreeSet};

use fusiform_protocol::{Amount, RatioWire, TimeWindowSpanWire, TimeWindowWire};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};

use super::UnpricedReason;
use crate::catalog_client::CatalogSnapshot;
use crate::multiplier::RateState;

const DAY_MS: i64 = 86_400_000;
const MINUTE_MS: i64 = 60_000;

/// The window a call falls in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ActiveWindow {
    /// The `<name>` of the `rate.<role>.window.<name>` key that prices the call.
    pub(crate) name: String,
    /// The exact ratio of the window rate to the base rate.
    pub(crate) multiplier: RatioWire,
}

/// Where one call stands against the windows a catalog reply served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WindowAt {
    /// No served definition for the call's provider was in force at the call's
    /// instant, so the reply says nothing about a window for it.
    Unscheduled,
    /// A definition was in force, and the call is outside every window: the
    /// base rate prices it.
    Base,
    /// The call is inside this window.
    Inside(ActiveWindow),
    /// The call cannot be placed: definitions in force put it in two different
    /// windows at once, or state spans in a timezone other than UTC, which this
    /// reader does not evaluate. Neither the base nor a window rate is known to
    /// apply.
    Undecidable,
}

/// One served definition's period of force for a provider: the instants
/// `[established_at_ms, until_ms)`, with no end when `until_ms` is `None`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScheduledEra {
    pub provider: String,
    pub established_at_ms: i64,
    pub until_ms: Option<i64>,
}

/// What the list value needs to price a call by its time of day: the dated
/// window definitions of the model's provider and the model's window rates.
///
/// A multiplier row keeps them with its rates, because its pace report values
/// calls from those rates alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowRates {
    /// The catalog identity whose rates these are. It is not the recorded one
    /// for an alias or a plan's model.
    pub provider: String,
    pub model: String,
    pub definitions: Vec<TimeWindowWire>,
    /// Keyed by the rate key with its selectors in name order.
    pub rates: BTreeMap<String, RateState>,
}

impl WindowRates {
    /// `None` for a provider whose rates are the same at every hour.
    pub(crate) fn of(
        snapshot: &CatalogSnapshot,
        rates: BTreeMap<String, RateState>,
    ) -> Option<Box<Self>> {
        let (provider, model) = snapshot.model_key.split_once('/')?;
        let definitions: Vec<_> = snapshot
            .time_windows
            .iter()
            .filter(|window| window.provider == provider)
            .cloned()
            .collect();
        let needs_schedule = super::CATALOG_COVERAGE_GAPS
            .iter()
            .any(|(gap, _, _, _)| *gap == provider);
        (needs_schedule || !definitions.is_empty()).then(|| {
            Box::new(Self {
                provider: provider.into(),
                model: model.into(),
                definitions,
                rates,
            })
        })
    }

    pub(crate) fn place(&self, at_ms: i64) -> Result<WindowAt, UnpricedReason> {
        place_call(&self.definitions, &self.provider, &self.model, at_ms)
    }
}

/// The definition without its evidence and review date. Those decide no price,
/// so a cached copy must not count as changed when only they change.
pub(crate) fn price_terms(mut window: TimeWindowWire) -> TimeWindowWire {
    window.source_ref.clear();
    window.quote.clear();
    window.review_by_ms = 0;
    for exception in &mut window.exceptions {
        exception.note.clear();
    }
    window
}

/// Where a call stands against the windows, or the reason why its token rates
/// cannot be chosen: the provider's rates depend on the hour and no definition
/// was in force. Ledger pricing and the list value both decide here.
pub(super) fn place_call(
    windows: &[TimeWindowWire],
    provider: &str,
    model: &str,
    at_ms: i64,
) -> Result<WindowAt, UnpricedReason> {
    match super::coverage_gap(provider, at_ms) {
        Some(reason) if !provider_scheduled(windows, provider, at_ms) => Err(reason),
        _ => Ok(window_at(windows, provider, model, at_ms)),
    }
}

/// Whether a model's first price may count for an earlier call. The call's own
/// time decides its price window. If the reply with the first price has window
/// rates and no definition for the model was in force at the call, the base price
/// alone could be wrong, so the call gets none.
pub(super) fn places_first_price(
    windows: &[TimeWindowWire],
    provider: &str,
    model: &str,
    has_window_rates: bool,
    call_ms: i64,
) -> bool {
    let defined = || {
        windows.iter().any(|window| {
            window.provider == provider
                && era_covers(window, call_ms)
                && window
                    .models
                    .as_ref()
                    .is_none_or(|models| models.iter().any(|listed| listed == model))
        })
    };
    place_call(windows, provider, model, call_ms).is_ok() && (!has_window_rates || defined())
}

/// The instants at which a provider's definitions start or stop being in force,
/// or at which its token rates start to need one.
pub(super) fn era_boundaries<'a>(
    windows: &'a [TimeWindowWire],
    provider: &'a str,
) -> impl Iterator<Item = i64> + 'a {
    let definitions = windows
        .iter()
        .filter(move |window| window.provider == provider)
        .flat_map(|window| [Some(window.established_at_ms), window.until_ms])
        .flatten();
    let gaps = super::CATALOG_COVERAGE_GAPS
        .iter()
        .filter(move |(gap, _, _, _)| *gap == provider)
        .map(|(_, _, _, from_ms)| *from_ms);
    definitions.chain(gaps)
}

fn era_covers(window: &TimeWindowWire, at_ms: i64) -> bool {
    window.established_at_ms <= at_ms && window.until_ms.is_none_or(|until| at_ms < until)
}

/// Whether any served definition of `provider`'s windows, for any model, was
/// in force at `at_ms`.
fn provider_scheduled(windows: &[TimeWindowWire], provider: &str, at_ms: i64) -> bool {
    windows
        .iter()
        .any(|window| window.provider == provider && era_covers(window, at_ms))
}

/// Whether the instant's UTC weekday (ISO: Monday is 1) and minute of the day
/// fall inside the span.
fn span_contains(span: &TimeWindowSpanWire, at_ms: i64) -> bool {
    let day = at_ms.div_euclid(DAY_MS);
    // Day zero, 1970-01-01, was a Thursday: ISO weekday 4.
    let weekday = (day + 3).rem_euclid(7) + 1;
    let minute = at_ms.rem_euclid(DAY_MS) / MINUTE_MS;
    span.weekdays.iter().any(|day| i64::from(*day) == weekday)
        && i64::from(span.start_minute) <= minute
        && minute < i64::from(span.end_minute)
}

/// Place a call of `provider`'s `model` at `at_ms` against the served window
/// definitions.
fn window_at(windows: &[TimeWindowWire], provider: &str, model: &str, at_ms: i64) -> WindowAt {
    let mut scheduled = false;
    let mut active: Option<ActiveWindow> = None;
    for window in windows
        .iter()
        .filter(|window| window.provider == provider && era_covers(window, at_ms))
    {
        scheduled = true;
        if window
            .models
            .as_ref()
            .is_some_and(|models| !models.iter().any(|listed| listed == model))
        {
            continue;
        }
        if window.timezone != "UTC" {
            return WindowAt::Undecidable;
        }
        let in_span = window.spans.iter().any(|span| span_contains(span, at_ms));
        let excepted = window
            .exceptions
            .iter()
            .any(|exception| exception.from_ms <= at_ms && at_ms < exception.until_ms);
        if !in_span || excepted {
            continue;
        }
        let candidate = ActiveWindow {
            name: window.window.clone(),
            multiplier: window.multiplier,
        };
        match &active {
            Some(existing) if *existing != candidate => return WindowAt::Undecidable,
            _ => active = Some(candidate),
        }
    }
    match (scheduled, active) {
        (_, Some(window)) => WindowAt::Inside(window),
        (true, None) => WindowAt::Base,
        (false, None) => WindowAt::Unscheduled,
    }
}

/// Every served definition's period of force, one entry per definition.
pub(super) fn scheduled_eras(windows: &[TimeWindowWire]) -> Vec<ScheduledEra> {
    windows
        .iter()
        .map(|window| ScheduledEra {
            provider: window.provider.clone(),
            established_at_ms: window.established_at_ms,
            until_ms: window.until_ms,
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Whether `window` is exactly `base` times `multiplier` in the same currency.
pub(super) fn is_exact_multiple(base: &Amount, window: &Amount, multiplier: RatioWire) -> bool {
    base.currency == window.currency
        && is_exact_ratio(
            (base.units, base.exponent),
            (window.units, window.exponent),
            multiplier,
        )
}

/// Compares `(units, exponent)` pairs as exact rationals:
/// `window.units / 10^window.exponent` must equal
/// `base.units / 10^base.exponent * numerator / denominator`. A zero
/// denominator or a product too large to compare is not a match.
pub(crate) fn is_exact_ratio(base: (i64, u8), window: (i64, u8), multiplier: RatioWire) -> bool {
    if multiplier.denominator == 0 {
        return false;
    }
    let scale = |exponent: u8| 10_i128.checked_pow(u32::from(exponent));
    // Cross-multiplied: window.units * 10^base.exponent * denominator
    //                == base.units * numerator * 10^window.exponent.
    let left = scale(base.1).and_then(|scale| {
        i128::from(window.0)
            .checked_mul(scale)?
            .checked_mul(i128::from(multiplier.denominator))
    });
    let right = scale(window.1).and_then(|scale| {
        i128::from(base.0)
            .checked_mul(i128::from(multiplier.numerator))?
            .checked_mul(scale)
    });
    matches!((left, right), (Some(left), Some(right)) if left == right)
}

/// Put back in the pricing queue up to `limit` of `provider`'s events that one
/// of `eras` now covers but whose current charge head on some measurement is
/// still unpriced `rate_time_banded`: they were refused before fusiform served
/// the provider's window schedule for their instant. Returns how many were
/// queued.
///
/// Repricing appends heads that supersede the refused ones; nothing is
/// rewritten. It cannot loop: a call whose instant a served definition covers
/// is never refused `rate_time_banded` again (see `CATALOG_COVERAGE_GAPS`), so
/// once repriced it no longer matches. Events already queued, undated events
/// and events of unknown charge basis are left alone.
///
/// Plan-covered events are left alone too. Excluding them lets the
/// provider-first partial index `usage_event_statement_match` (whose filter is
/// `charge_basis <> 'subscription_included'`) drive the scan: without it the
/// query reads every call in the store under the writer lock (about 5 s on a
/// 6-million-call store, against 0.1 s with the index). A plan-covered call
/// carries no money, and no such call held a time-band refusal when the
/// windows were first served.
pub fn enqueue_rescheduled_in_tx(
    conn: &Connection,
    provider: &str,
    eras: &[ScheduledEra],
    limit: usize,
) -> rusqlite::Result<usize> {
    let ranges = serde_json::Value::Array(
        eras.iter()
            .filter(|era| era.provider == provider)
            .map(|era| serde_json::json!([era.established_at_ms, era.until_ms]))
            .collect(),
    )
    .to_string();
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    conn.execute(
        "INSERT OR IGNORE INTO pricing_pending (event_key)
         SELECT event.event_key FROM usage_event event
         WHERE event.provider = ?1
           AND event.charge_basis <> 'unknown'
           AND event.charge_basis <> 'subscription_included'
           AND event.occurred_at_ms IS NOT NULL
           AND EXISTS (
               SELECT 1 FROM json_each(?2) era
               WHERE event.occurred_at_ms >= json_extract(era.value, '$[0]')
                 AND (json_extract(era.value, '$[1]') IS NULL
                      OR event.occurred_at_ms < json_extract(era.value, '$[1]'))
           )
           AND NOT EXISTS (
               SELECT 1 FROM pricing_pending queued WHERE queued.event_key = event.event_key
           )
           AND EXISTS (
               SELECT 1 FROM priced_charge charge
               WHERE charge.event_key = event.event_key
                 AND charge.outcome = 'unpriced'
                 AND charge.unpriced_reason = 'rate_time_banded'
                 AND NOT EXISTS (
                     SELECT 1 FROM priced_charge child WHERE child.supersedes = charge.charge_key
                 )
           )
         LIMIT ?3",
        params![provider, ranges, limit],
    )
}

/// Put back in the pricing queue, for each provider whose calls can be refused
/// `rate_time_banded`, its newest still-refused event with a token measurement,
/// or its newest still-refused event if none has a token measurement. Returns
/// how many were queued.
///
/// This starts the catch-up that [`enqueue_rescheduled_in_tx`] carries on.
/// That catch-up runs only after a pricing read of the provider serves its
/// window definitions, and only a queued event of the provider causes such a
/// read. Without this seed, refused calls wait for the provider's next new
/// call, which never comes on a computer that no longer uses the provider.
/// Queueing one refused event makes the next pass read the catalog at its
/// instant. Token calls come first because the catalog serves windows on
/// pages with window-rate keys, not on pages for flat rates such as search.
/// Among the preferred calls, the newest is most likely to fall inside the
/// latest definition's period of force. The catch-up then queues the other
/// refused calls the served definitions cover.
///
/// The candidate providers come from `CATALOG_COVERAGE_GAPS`, not from the
/// stored refusals: that list is the only place that refuses a call
/// `rate_time_banded`, and no index finds the providers holding such
/// refusals without reading every charge. A future second producer of the
/// refusal must add its provider to that list too.
///
/// Each pick reads only the provider's own calls, through the provider-first
/// partial index `usage_event_statement_match`, which needs the
/// `charge_basis <> 'subscription_included'` condition to apply (see
/// [`enqueue_rescheduled_in_tx`]). An event already queued is left as it is:
/// the queue prices it anyway.
pub fn enqueue_time_band_seed_in_tx(conn: &Connection) -> rusqlite::Result<usize> {
    let mut statement = conn.prepare_cached(TIME_BAND_SEED_SQL)?;
    let token_units = time_band_seed_token_units();
    let mut queued = 0;
    for (provider, _, _, effective_from_ms) in super::CATALOG_COVERAGE_GAPS
        .iter()
        .filter(|(_, reason, _, _)| matches!(reason, super::UnpricedReason::RateTimeBanded))
    {
        queued += statement.execute(params![provider, effective_from_ms, token_units])?;
    }
    Ok(queued)
}

pub(super) fn time_band_seed_token_units() -> String {
    let units: Vec<_> = std::iter::once("token")
        .chain(crate::catalog_client::CACHE_WRITE_TTLS.map(|(unit, _)| unit))
        .collect();
    serde_json::json!(units).to_string()
}

/// The pick of [`enqueue_time_band_seed_in_tx`] for one provider (`?1`), from
/// the instant its gap takes effect (`?2`). `?3` lists the per-million-token units.
///
/// `INDEXED BY` holds the plan on the provider index. The time indexes
/// (`usage_event_summary_time` on `occurred_at_ms, event_key`, say) match the
/// `ORDER BY` and would spare the sort, so the planner may prefer one of them.
/// That plan walks every call in the store from the newest down until it meets
/// a refused call of the provider: nearly all of them on a computer where the
/// provider was last used long ago. Pinned to the provider index, the pick
/// reads only the provider's calls, and if the index is ever dropped or
/// renamed the statement fails rather than silently reading every call.
pub(super) const TIME_BAND_SEED_SQL: &str = "INSERT OR IGNORE INTO pricing_pending (event_key)
     SELECT event.event_key FROM usage_event event INDEXED BY usage_event_statement_match
     WHERE event.provider = ?1
       AND event.charge_basis <> 'unknown'
       AND event.charge_basis <> 'subscription_included'
       AND event.occurred_at_ms >= ?2
       AND EXISTS (
           SELECT 1 FROM priced_charge charge
           WHERE charge.event_key = event.event_key
             AND charge.outcome = 'unpriced'
             AND charge.unpriced_reason = 'rate_time_banded'
             AND NOT EXISTS (
                 SELECT 1 FROM priced_charge child WHERE child.supersedes = charge.charge_key
             )
       )
     ORDER BY EXISTS (
         SELECT 1 FROM measurement
         WHERE measurement.event_key = event.event_key
           AND measurement.unit IN (SELECT value FROM json_each(?3))
     ) DESC, event.occurred_at_ms DESC, event.event_key DESC
     LIMIT 1";
