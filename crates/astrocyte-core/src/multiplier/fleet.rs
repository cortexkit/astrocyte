//! Local inputs for the `multiplier_hours` share part. The request names the
//! asker's quota provider, half-open UTC interval and rate snapshot instant.
//! Optional cuts split hours at the asker's token or plan boundaries.
//! The reply's caught-up time is an exclusive call horizon. Slices name raw
//! account, payer and model fields, not pool membership. Each has exact usage
//! and fee figures split by producer to preserve the served model lines.
//! Calls that name neither an account nor a payer get a dirty slice with neither
//! and without figures: they spoil the hour for every login of their provider. An
//! asker from before finds no login for such a slice and ignores it.
//! The request is closed. The reply isn't: it can come from a computer with a
//! newer Spending Tracker, and members that it adds are ignored.

use std::borrow::Cow;

use super::measurement::{ExactUsage, Exposure};
use super::*;
use crate::rate_era::catalog_identity;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultiplierHoursRequest {
    pub provider: String,
    pub interval_start_ms: i64,
    pub interval_end_ms: i64,
    pub snapshot_at_ms: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cuts_ms: Vec<i64>,
}

impl MultiplierHoursRequest {
    pub fn validate(&self) -> Result<(), MultiplierError> {
        if self.interval_start_ms >= self.interval_end_ms
            || self.cuts_ms.iter().any(|&cut| {
                cut <= self.interval_start_ms
                    || cut >= self.interval_end_ms
                    || cut.rem_euclid(HOUR_MS) == 0
            })
        {
            return Err(MultiplierError::Refused {
                code: "malformed",
                message: "multiplier hours need an increasing interval and cuts inside the interval and a UTC hour".into(),
            });
        }
        Ok(())
    }

    fn ordered_cuts(&self) -> Cow<'_, [i64]> {
        if self.cuts_ms.windows(2).any(|pair| pair[0] > pair[1]) {
            let mut cuts = self.cuts_ms.clone();
            cuts.sort_unstable();
            Cow::Owned(cuts)
        } else {
            Cow::Borrowed(&self.cuts_ms)
        }
    }

    fn slice_at(&self, cuts: &[i64], at_ms: i64) -> (i64, i64) {
        let next_cut = cuts.partition_point(|&cut| cut <= at_ms);
        let into_hour = at_ms.rem_euclid(HOUR_MS);
        let (hour_start, hour_end) = (
            at_ms.saturating_sub(into_hour),
            at_ms.saturating_add(HOUR_MS - into_hour),
        );
        let start = next_cut
            .checked_sub(1)
            .map_or(hour_start, |index| cuts[index].max(hour_start));
        let end = cuts
            .get(next_cut)
            .map_or(hour_end, |&cut| cut.min(hour_end));
        (
            start.max(self.interval_start_ms),
            end.min(self.interval_end_ms),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiplierHoursReply {
    pub caught_up_at_ms: i64,
    pub slices: Vec<MultiplierSlice>,
    /// Whether the slices include the calls that name nobody. A Tracker that
    /// doesn't look for them yet leaves this out.
    #[serde(default)]
    pub nameless_included: bool,
}

impl MultiplierHoursReply {
    /// A short horizon cannot establish zero usage for missing slices, even
    /// when this reply reports some calls after that horizon.
    pub fn is_pending(&self, interval_end_ms: i64) -> bool {
        self.caught_up_at_ms < interval_end_ms
            || self
                .slices
                .iter()
                .any(|slice| slice.state == SliceState::Pending)
    }

    /// Validate boundaries against the request that fetched the reply, before
    /// treating it as a contribution (including when reusing it for a retry).
    pub fn validate_for(&self, request: &MultiplierHoursRequest) -> Result<(), MultiplierError> {
        request.validate()?;
        let cuts = request.ordered_cuts();
        let mut keys = BTreeSet::new();
        for slice in &self.slices {
            if slice.start_ms < request.interval_start_ms
                || slice.end_ms > request.interval_end_ms
                || slice.start_ms >= slice.end_ms
                || request.slice_at(&cuts, slice.start_ms) != (slice.start_ms, slice.end_ms)
                || !keys.insert((
                    &slice.account,
                    &slice.payer,
                    &slice.provider,
                    &slice.model,
                    slice.start_ms,
                ))
            {
                return Err(MultiplierError::InvalidObservation(
                    "multiplier hours reply contains a duplicate slice or one outside the requested boundaries".into(),
                ));
            }
        }
        Ok(())
    }

    /// Raw models of the calls that name somebody, including those absent from
    /// the asker's local calls.
    pub fn models(&self) -> impl Iterator<Item = (String, String)> + '_ {
        self.slices
            .iter()
            .filter(|slice| !names_nobody(slice.account.as_deref(), slice.payer.as_deref()))
            .filter_map(|slice| catalog_identity(Some(&slice.provider), slice.model.as_deref()))
            .map(|(provider, model)| (provider.to_owned(), model.to_owned()))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SliceState {
    Clean,
    Dirty,
    Pending,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiplierSlice {
    pub account: Option<String>,
    pub payer: Option<String>,
    pub provider: String,
    pub model: Option<String>,
    pub start_ms: i64,
    pub end_ms: i64,
    pub alias_login: Option<String>,
    pub state: SliceState,
    pub zero_measurement_events: u64,
    pub missing_quantity_events: u64,
    pub usage: SliceUsage,
    pub fee: SliceUsage,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SliceUsage {
    pub tokens: RoleTokens,
    pub by_producer: BTreeMap<String, SliceModelFigures>,
    pub unpriced: Vec<UnpricedTokens>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SliceModelFigures {
    #[serde(with = "decimal")]
    pub numerator: i128,
    pub events: u64,
    pub measured_tokens: RoleTokens,
    pub inclusive_output_adjustment: i64,
    pub tiered_tokens: i64,
    pub base_rate_tier_untested_tokens: i64,
    pub mode_unrecorded_tokens: i64,
}

mod decimal {
    use serde::{de::Error, Deserialize, Deserializer, Serializer};

    pub(super) fn serialize<S: Serializer>(value: &i128, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<i128, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}

type SliceKey = (
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    i64,
    i64,
);

struct SliceCapture {
    state: SliceState,
    zero_measurement_events: u64,
    missing_quantity_events: u64,
    usage: ExactUsage,
    fee: ExactUsage,
}

impl Default for SliceCapture {
    fn default() -> Self {
        Self {
            state: SliceState::Clean,
            zero_measurement_events: 0,
            missing_quantity_events: 0,
            usage: ExactUsage::default(),
            fee: ExactUsage::default(),
        }
    }
}

/// Capture and value local calls in one read snapshot. Quota readings and
/// served pool lists do not restrict this scan: the quota provider need not
/// match the API provider, and only the asker knows which logins it measures.
/// The caller supplies `caught_up_at_ms` from the same read snapshot.
pub fn read_multiplier_hours(
    tx: &Connection,
    request: &MultiplierHoursRequest,
    caught_up_at_ms: i64,
) -> Result<MultiplierHoursReply, MultiplierError> {
    request.validate()?;
    if tx.is_autocommit() {
        return Err(MultiplierError::InvalidObservation(
            "capturing multiplier hours requires a read transaction".into(),
        ));
    }
    let aliases = crate::vault_plan::VaultAliases::load(tx)?;
    let cuts = request.ordered_cuts();
    let mut rates = BTreeMap::new();
    let mut slices = BTreeMap::<SliceKey, SliceCapture>::new();
    scan_events(
        tx,
        &plan_or_nameless_calls_sql(),
        &[
            SqlValue::Integer(request.interval_start_ms),
            SqlValue::Integer(request.interval_end_ms),
        ],
        |event, payer| {
            let tokens = &event.tokens;
            let at = event.occurred_at_ms;
            let (start, end) = request.slice_at(&cuts, at);
            let nameless = names_nobody(event.account_ref.as_deref(), payer.as_deref());
            let key = (
                event.account_ref.filter(|_| !nameless),
                payer.filter(|_| !nameless),
                tokens.provider.clone(),
                tokens.model.clone(),
                start,
                end,
            );
            let slice = slices.entry(key).or_default();
            if nameless {
                // The asker needs to know only that such a call happened. Its
                // price doesn't matter, so the reply never waits for a rate.
                slice.state = SliceState::Dirty;
                return Ok(());
            }
            let (resolution, pending) = if let Some((provider, model)) =
                catalog_identity(Some(&tokens.provider), tokens.model.as_deref())
            {
                let key = (provider.to_owned(), model.to_owned());
                let timeline = match rates.entry(key) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let eras = cached_eras(tx, entry.key(), request.snapshot_at_ms)?;
                        entry.insert(eras)
                    }
                };
                let resolution = timeline
                    .as_ref()
                    .and_then(|eras| {
                        eras.iter().rev().find(|era| {
                            era.from_ms <= at && era.until_ms.is_none_or(|until| at < until)
                        })
                    })
                    .map(|era| &era.resolution);
                (resolution, timeline.is_none())
            } else {
                (None, false)
            };
            let value = crate::valuation::value_event(resolution, tokens)?;
            let exposure = Exposure::classify(tokens, &value);
            let state = if pending {
                SliceState::Pending
            } else if exposure.dirty {
                SliceState::Dirty
            } else {
                SliceState::Clean
            };
            slice.state = slice.state.max(state);
            slice.zero_measurement_events += u64::from(exposure.zero_measurements);
            slice.missing_quantity_events += u64::from(exposure.missing_quantity);
            slice.usage.record(tokens, &value)?;
            if exposure.has_fee_figures() {
                slice.fee.record(tokens, &value)?;
            }
            Ok(())
        },
    )?;
    Ok(MultiplierHoursReply {
        nameless_included: true,
        caught_up_at_ms,
        slices: slices
            .into_iter()
            .map(
                |((account, payer, provider, model, start_ms, end_ms), slice)| MultiplierSlice {
                    alias_login: account
                        .as_deref()
                        .and_then(|id| aliases.unique_login(id))
                        .map(str::to_owned),
                    account,
                    payer,
                    provider,
                    model,
                    start_ms,
                    end_ms,
                    state: slice.state,
                    zero_measurement_events: slice.zero_measurement_events,
                    missing_quantity_events: slice.missing_quantity_events,
                    usage: slice.usage.into_slice(),
                    fee: slice.fee.into_slice(),
                },
            )
            .collect(),
    })
}

fn cached_eras(
    tx: &Connection,
    key: &(String, String),
    snapshot_at_ms: i64,
) -> Result<Option<Vec<crate::rate_era::ResolvedEra>>, MultiplierError> {
    match crate::rate_era::resolved_rates(tx, &BTreeSet::from([key.clone()]), snapshot_at_ms) {
        Ok(mut rates) => Ok(rates.eras.remove(key)),
        // The dated rate reader distinguishes a model not loaded yet from
        // a loaded timeline with no coverage, which is an unpriced call.
        Err(MultiplierError::Catalog(message))
            if message.starts_with("rate cache: \"not_yet_valued: ") =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}
