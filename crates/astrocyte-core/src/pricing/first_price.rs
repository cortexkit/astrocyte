//! The first price of a new model: which earlier calls it counts for.
//!
//! A new model is often used before the Model Catalog knows it. A dated read
//! then has no row for the call's time, so the call would cost nothing for good,
//! also in a spend limit. The first price that the catalog gives the model
//! therefore counts for the calls shortly before it.
//!
//! The ledger, the list value and the multiplier all decide with
//! [`FirstPrice::instant_for`]. It reads the model's rate history, in which every
//! rate is `absent` from the start of the catalog's record until the catalog
//! served something for it.

use std::collections::BTreeMap;

use fusiform_protocol::{HistorySegment, HistoryState, RateValue, TimeWindowWire};
use serde_json::Value;

use super::time_window;
use crate::catalog_client::{parse_rate_key, CatalogSnapshot, RATE_FACT_PREFIX};

/// How long before its first price a model's calls get that price.
///
/// A missing price is mostly some hours late. A longer reach would charge calls
/// that were free: some vendors give a new model away for its first week or two,
/// and the catalog can't mark that.
pub(crate) const REACH_MS: i64 = 3 * 86_400_000;

/// Matches a current charge that was refused because the catalog had no row for
/// the call's model. `charge` is a row of `priced_charge`.
///
/// A served rate can state this reason too. It is then kept with the charge.
pub(crate) const REFUSED_WITHOUT_A_ROW_SQL: &str = "charge.outcome='unpriced'
    AND charge.unpriced_reason='no_catalog_coverage' AND charge.catalog_entry IS NULL
    AND NOT EXISTS (SELECT 1 FROM priced_charge child WHERE child.supersedes=charge.charge_key)";

/// The same refusal as version 0.1.0 wrote it when the catalog's reply was empty:
/// a missing rate for each measurement. A row that only lacks that rate gave the
/// same charge, so take such a call only if [`FirstPrice::instant_for`] gives it a
/// price, because then the catalog had no row.
pub(crate) const REFUSED_AS_ABSENT_SQL: &str = "charge.outcome='unpriced'
    AND charge.unpriced_reason='no_rate'
    AND json_extract(charge.catalog_entry,'$.state')='absent'
    AND NOT EXISTS (SELECT 1 FROM priced_charge child WHERE child.supersedes=charge.charge_key)";

/// A model's first price and the calls before it that it can count for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FirstPrice {
    /// The start of the first segment that states a price.
    pub(crate) at_ms: i64,
    /// The calls it can count for: from the first instant, up to but not
    /// including the second.
    pub(crate) from_ms: i64,
    pub(crate) until_ms: i64,
    /// The catalog's names for the model that has the price.
    provider: String,
    model: String,
    windows: Vec<TimeWindowWire>,
    has_window_rates: bool,
}

impl FirstPrice {
    /// `None` without a price, and for a model whose first segment that isn't
    /// `absent` stands at the very start of the record: that instant says when
    /// the record begins, not when the model came.
    ///
    /// A price borrowed from another provider is no price of this model. A row
    /// that said `unpriced` or was refused before the first price was a
    /// statement about the model, so only calls before that row count.
    pub(crate) fn of(
        (provider, model): (&str, &str),
        segments: &BTreeMap<String, Vec<HistorySegment>>,
        windows: &[TimeWindowWire],
    ) -> Option<Self> {
        let at_ms = first_priced_ms(segments)?;
        let record_begins_ms = first_start(segments, |_| true)?;
        let until_ms = first_start(segments, |segment| segment.state != HistoryState::Absent)?;
        let from_ms = at_ms.saturating_sub(REACH_MS).max(record_begins_ms);
        let has_window_rates = rates(segments).any(|(key, segment)| {
            segment.state != HistoryState::Absent
                && segment.from_ms <= at_ms
                && segment.until_ms.is_none_or(|until| at_ms < until)
                && names_window(key)
        });
        (from_ms < until_ms).then(|| Self {
            at_ms,
            from_ms,
            until_ms,
            provider: provider.into(),
            model: model.into(),
            windows: windows.to_vec(),
            has_window_rates,
        })
    }

    /// The instant whose prices count for a call at `call_ms`, or `None` when
    /// the call keeps the prices of its own time.
    pub(crate) fn instant_for(&self, call_ms: i64) -> Option<i64> {
        (self.from_ms <= call_ms
            && call_ms < self.until_ms
            && time_window::places_first_price(
                &self.windows,
                &self.provider,
                &self.model,
                self.has_window_rates,
                call_ms,
            ))
        .then_some(self.at_ms)
    }

    /// The instants at which the answer of [`Self::instant_for`] can change.
    pub(crate) fn boundaries(&self) -> impl Iterator<Item = i64> + '_ {
        time_window::era_boundaries(&self.windows, &self.provider)
            .filter(|at| self.from_ms < *at && *at < self.until_ms)
            .chain([self.from_ms, self.until_ms])
    }
}

fn rates(
    segments: &BTreeMap<String, Vec<HistorySegment>>,
) -> impl Iterator<Item = (&String, &HistorySegment)> {
    segments
        .iter()
        .filter(|(key, _)| key.starts_with(RATE_FACT_PREFIX))
        .flat_map(|(key, segments)| segments.iter().map(move |segment| (key, segment)))
}

fn first_start(
    segments: &BTreeMap<String, Vec<HistorySegment>>,
    wanted: fn(&HistorySegment) -> bool,
) -> Option<i64> {
    rates(segments)
        .filter(|(_, segment)| wanted(segment))
        .map(|(_, segment)| segment.from_ms)
        .min()
}

/// When the model's first own price starts, also at the very start of the record.
pub(crate) fn first_priced_ms(segments: &BTreeMap<String, Vec<HistorySegment>>) -> Option<i64> {
    first_start(segments, states_a_price)
}

fn states_a_price(segment: &HistorySegment) -> bool {
    segment.state == HistoryState::Value && segment.value.as_ref().is_some_and(is_own_price)
}

/// Whether a served rate is a price that this provider states itself.
pub(crate) fn is_own_price(rate: &Value) -> bool {
    matches!(
        serde_json::from_value(rate.clone()),
        Ok(RateValue::Priced {
            inherited_from: None,
            ..
        })
    )
}

fn names_window(key: &str) -> bool {
    parse_rate_key(key).is_ok_and(|key| key.selectors.contains_key("window"))
}

/// The same check of the call's price window against the reply that a charge is
/// computed from, which can be newer than the cached history.
pub(super) fn reply_places_call(
    snapshot: &CatalogSnapshot,
    provider: &str,
    model: &str,
    call_ms: i64,
) -> bool {
    let has_window_rates = snapshot
        .facts
        .keys()
        .chain(snapshot.withheld_facts.keys())
        .chain(snapshot.uncertain_facts.keys())
        .any(|key| names_window(key));
    time_window::places_first_price(
        &snapshot.time_windows,
        provider,
        model,
        has_window_rates,
        call_ms,
    )
}
