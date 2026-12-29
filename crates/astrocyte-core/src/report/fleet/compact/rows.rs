//! Numeric columns in row order, plus references to the original serde fields
//! that do not benefit from a numeric encoding.

use super::super::{Figures, ShareRow, Tokens, Weight};
use super::dictionary::{group_name, Exceptional, ExceptionalReader, ExceptionalWriter, Members};
use super::{invalid, Budget, Dictionaries, Names, Reader, References, ReportError, Writer};
use crate::fleet_runs::{ExactListValue, ListCurrency};
use crate::runs::Tokens as Counts;
use crate::valuation::Unvalued;

const DAY: i128 = 86_400_000;
const NAME: usize = 0;
const START: usize = 1;
const END: usize = 2;
const TOKENS: usize = 3;
const EVENTS: usize = 10;
const AMOUNTS: usize = 18;
const EXCEPTIONAL: usize = 23;
const RESIDUAL: usize = 24;
const WEIGHTS: usize = 25;
const MEMBER: usize = 26;
const WEIGHT_DAY: usize = 27;
const WEIGHT_VALUE: usize = 28;

#[derive(Default)]
pub(super) struct Previous {
    name: i128,
    bucket: i128,
}

pub(super) fn pack(
    row: &ShareRow,
    prev: &mut Previous,
    out: &mut Writer,
    dict: &Dictionaries<'_>,
    exceptional: &mut ExceptionalWriter,
    budget: &mut References,
) -> Result<(), ReportError> {
    let ShareRow {
        bucket_start_ms,
        bucket_end_ms,
        currency,
        figures,
        measurements_total,
        unpriced_events_by_reason,
        unpriced_measurements_by_reason,
        fetched,
        weights,
        grouping,
    } = row;
    let Figures {
        list_value,
        tokens,
        units,
        unknown_quantities,
        total_nanos,
        metered_nanos,
        allowance_credit_nanos,
        events_total,
        events_priced,
        events_unpriced,
        cost_sample_n,
        zero_measurement_events,
    } = figures;
    let ExactListValue {
        currency: ListCurrency::Usd,
        numerator,
        unvalued,
        not_yet_valued_hours,
        base_rate_tier_untested_tokens,
    } = list_value;
    let Unvalued {
        measurements,
        tokens: unvalued_tokens,
        by_reason,
    } = unvalued;
    let Tokens {
        counts,
        cache_write_5m,
        cache_write_1h,
    } = tokens;
    let Counts {
        input,
        output,
        reasoning,
        cache_read,
        cache_write,
    } = counts;

    let name = dict.name(group_name(grouping)?, budget)?;
    out.signed(NAME, name - prev.name)?;
    prev.name = name;
    let start = i128::from(*bucket_start_ms);
    out.exact(START, start - prev.bucket)?;
    prev.bucket = start;
    out.exact(END, i128::from(*bucket_end_ms) - start)?;

    for (i, n) in [
        input,
        output,
        reasoning,
        cache_read,
        cache_write,
        cache_write_5m,
        cache_write_1h,
    ]
    .into_iter()
    .enumerate()
    {
        out.unsigned(TOKENS + i, n.map_or(0, |n| u128::from(n) + 1))?;
    }
    // Predict the related counters for compression without changing any count.
    for (i, n) in [
        *events_total,
        events_priced ^ events_total,
        events_unpriced ^ events_total.wrapping_sub(*events_priced),
        cost_sample_n ^ events_priced,
        *zero_measurement_events,
        *measurements_total,
        *measurements,
    ]
    .into_iter()
    .enumerate()
    {
        out.unsigned(EVENTS + i, u128::from(n))?;
    }
    out.unsigned(EVENTS + 7, *not_yet_valued_hours as u128)?;
    for (i, n) in [
        *total_nanos,
        metered_nanos ^ total_nanos,
        *allowance_credit_nanos,
        *unvalued_tokens,
        *base_rate_tier_untested_tokens,
    ]
    .into_iter()
    .enumerate()
    {
        out.exact(AMOUNTS + i, i128::from(n))?;
    }

    let fields = (
        currency,
        by_reason,
        unknown_quantities,
        units,
        unpriced_events_by_reason,
        unpriced_measurements_by_reason,
        fetched,
        grouping.keys().collect::<Vec<_>>(),
    );
    out.unsigned(EXCEPTIONAL, exceptional.index(&fields, budget)? as u128)?;
    out.unsigned(WEIGHTS, weights.len() as u128)?;
    let mut residual = *numerator;
    for Weight {
        key,
        day_start_ms,
        numerator,
    } in weights
    {
        let day = i128::from(*day_start_ms);
        if day.rem_euclid(DAY) != 0 {
            return Err(invalid("compact Overview weight day is not UTC midnight"));
        }
        out.unsigned(MEMBER, dict.member(key, budget)? as u128)?;
        out.signed(WEIGHT_DAY, (day - start).div_euclid(DAY))?;
        out.exact(WEIGHT_VALUE, *numerator)?;
        residual = residual
            .checked_sub(*numerator)
            .ok_or(ReportError::Arithmetic)?;
    }
    out.exact(RESIDUAL, residual)
}

pub(super) fn unpack(
    prev: &mut Previous,
    input: &mut Reader<'_>,
    names: &Names,
    members: &Members,
    exceptional: &ExceptionalReader,
    budget: &mut References,
    weights_limit: &mut Budget,
) -> Result<ShareRow, ReportError> {
    prev.name = prev
        .name
        .checked_add(input.signed(NAME)?)
        .ok_or(ReportError::Arithmetic)?;
    let start = prev
        .bucket
        .checked_add(input.exact(START)?)
        .ok_or(ReportError::Arithmetic)?;
    let end = start
        .checked_add(input.exact(END)?)
        .ok_or(ReportError::Arithmetic)?;
    let bucket_start_ms = i64::try_from(start).map_err(|_| ReportError::Arithmetic)?;
    let bucket_end_ms = i64::try_from(end).map_err(|_| ReportError::Arithmetic)?;
    prev.bucket = start;

    let mut optional = [None; 7];
    for (i, token) in optional.iter_mut().enumerate() {
        let raw: u128 = input.unsigned(TOKENS + i)?;
        *token = raw
            .checked_sub(1)
            .map(u64::try_from)
            .transpose()
            .map_err(|_| ReportError::Arithmetic)?;
    }
    let [input_tokens, output, reasoning, cache_read, cache_write, cache_write_5m, cache_write_1h] =
        optional;
    let mut counts = [0_u64; 7];
    for (i, n) in counts.iter_mut().enumerate() {
        *n = input.unsigned(EVENTS + i)?;
    }
    let [events_total, priced_xor, unpriced_xor, sample_xor, zero_measurement_events, measurements_total, measurements] =
        counts;
    let events_priced = priced_xor ^ events_total;
    let events_unpriced = unpriced_xor ^ events_total.wrapping_sub(events_priced);
    let cost_sample_n = sample_xor ^ events_priced;
    let not_yet_valued_hours = input.unsigned(EVENTS + 7)?;
    let mut amounts = [0_i64; 5];
    for (i, n) in amounts.iter_mut().enumerate() {
        *n = input.exact(AMOUNTS + i)?;
    }
    let [total_nanos, metered_xor, allowance_credit_nanos, unvalued_tokens, base_rate_tier_untested_tokens] =
        amounts;

    let Exceptional(
        currency,
        by_reason,
        unknown_quantities,
        units,
        unpriced_events_by_reason,
        unpriced_measurements_by_reason,
        fetched,
        mut keys,
    ) = exceptional.copy(input.unsigned(EXCEPTIONAL)?, budget)?;
    let mut grouping = std::collections::BTreeMap::new();
    match keys.len() {
        0 if prev.name == 0 => (),
        1 => {
            grouping.insert(keys.remove(0), names.copy(prev.name, budget)?);
        }
        _ => return Err(invalid("invalid compact Overview grouping")),
    }

    let count = input.unsigned(WEIGHTS)?;
    weights_limit.spend(count)?;
    let mut weights = Vec::new();
    // The encoder takes the floor of (day - start)/DAY. The matching
    // midnight anchor is the ceiling of start/DAY, even before the epoch.
    let anchor = (start + DAY - 1).div_euclid(DAY) * DAY;
    for _ in 0..count {
        let index = input.unsigned(MEMBER)?;
        let day = input
            .signed(WEIGHT_DAY)?
            .checked_mul(DAY)
            .and_then(|offset| anchor.checked_add(offset))
            .ok_or(ReportError::Arithmetic)?;
        let day = i64::try_from(day).map_err(|_| ReportError::Arithmetic)?;
        weights.push(members.weight(index, day, input.exact(WEIGHT_VALUE)?, budget)?);
    }
    // Undo checked subtraction in reverse order so each intermediate value
    // is exactly one the encoder could represent, including at the extremes.
    let mut numerator: i128 = input.exact(RESIDUAL)?;
    for weight in weights.iter().rev() {
        numerator = numerator
            .checked_add(weight.numerator)
            .ok_or(ReportError::Arithmetic)?;
    }
    Ok(ShareRow {
        bucket_start_ms,
        bucket_end_ms,
        currency,
        figures: Figures {
            list_value: ExactListValue {
                currency: ListCurrency::Usd,
                numerator,
                unvalued: Unvalued {
                    measurements,
                    tokens: unvalued_tokens,
                    by_reason,
                },
                not_yet_valued_hours,
                base_rate_tier_untested_tokens,
            },
            tokens: Tokens {
                counts: Counts {
                    input: input_tokens,
                    output,
                    reasoning,
                    cache_read,
                    cache_write,
                },
                cache_write_5m,
                cache_write_1h,
            },
            units,
            unknown_quantities,
            total_nanos,
            metered_nanos: metered_xor ^ total_nanos,
            allowance_credit_nanos,
            events_total,
            events_priced,
            events_unpriced,
            cost_sample_n,
            zero_measurement_events,
        },
        measurements_total,
        unpriced_events_by_reason,
        unpriced_measurements_by_reason,
        fetched,
        weights,
        grouping,
    })
}
