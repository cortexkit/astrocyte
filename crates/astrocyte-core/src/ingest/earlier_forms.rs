//! Calls that an earlier version recorded with other measurements than the same
//! call has now.
//!
//! A start reads every harness file again. When a reader learns to read a count
//! that it left out before, the calls already recorded come back in a new form.
//! Such a call is still the same call. Each rule here accepts exactly one older
//! form for one producer, in one direction: the recorded form is the older one.
//! The recorded rows stay as they are.

use super::MeasurementInput;

/// What a Codex usage block's ordinary input is calculated from when the block
/// has no cache write, after the block's name and a dot.
pub const CODEX_INPUT: &str = "input_tokens-cached_input_tokens";
/// The same beside a cache write, which is a part of `input_tokens` too.
pub const CODEX_INPUT_BESIDE_WRITE: &str =
    "input_tokens-cached_input_tokens-cache_write_input_tokens";

/// The sources of a cache write that a harness divides by how long it lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheWriteParts {
    /// The whole write, which is stored alone if it isn't divided.
    pub total: &'static str,
    /// The part that lives for an hour, as reported.
    pub one_hour: &'static str,
    /// The rest. The harness doesn't report it, so it is a difference.
    pub five_minutes: &'static str,
}

pub const PI_CACHE_WRITE: CacheWriteParts = CacheWriteParts {
    total: "usage.cacheWrite",
    one_hour: "usage.cacheWrite1h",
    five_minutes: "usage.cacheWrite-cacheWrite1h",
};
pub const OMP_CACHE_WRITE: CacheWriteParts = CacheWriteParts {
    total: "usage.cacheWrite",
    one_hour: "usage.cttl.ephemeral1h",
    five_minutes: "usage.cacheWrite-cttl.ephemeral1h",
};

/// Whether `incoming` is the call recorded as `stored` in its present form. Both
/// are sorted by role and unit.
pub(super) fn restated(
    producer: &str,
    stored: &[MeasurementInput],
    incoming: &[&MeasurementInput],
) -> bool {
    match producer {
        "codex" => {
            stored.len() == incoming.len()
                && stored.iter().zip(incoming).all(|(stored, incoming)| {
                    stored == *incoming || codex_input_beside_write(stored, incoming)
                })
        }
        "pi" => divided_cache_write(&PI_CACHE_WRITE, stored, incoming),
        "omp" => divided_cache_write(&OMP_CACHE_WRITE, stored, incoming),
        _ => false,
    }
}

/// Codex's reader did not know that a cache write is a part of the input, so it
/// stored the ordinary input beside one without a quantity.
fn codex_input_beside_write(stored: &MeasurementInput, incoming: &MeasurementInput) -> bool {
    stored.role == "input"
        && incoming.role == "input"
        && stored.unit == incoming.unit
        && stored.kind == incoming.kind
        && stored.quantity_units.is_none()
        && ["last_token_usage", "usage"].iter().any(|block| {
            let now = format!("{block}.{CODEX_INPUT_BESIDE_WRITE}");
            let conflicted = incoming.source == format!("{now}:conflicted");
            let known = incoming.source == now && incoming.quantity_units.is_some();
            // Cached input above the whole input was a conflict before, too.
            (stored.source == format!("{block}.{CODEX_INPUT}:underivable") && (known || conflicted))
                || (stored.source == format!("{block}.{CODEX_INPUT}:conflicted") && conflicted)
        })
}

/// The readers of Pi and Oh My Pi stored a cache write as one plain total before
/// they read how much of it lives for an hour.
fn divided_cache_write(
    sources: &CacheWriteParts,
    stored: &[MeasurementInput],
    incoming: &[&MeasurementInput],
) -> bool {
    let is_write = |measurement: &MeasurementInput| measurement.role == "cache_write";
    let mut totals = stored.iter().filter(|stored| is_write(stored));
    let (Some(total), None) = (totals.next(), totals.next()) else {
        return false;
    };
    if total.unit != "token" || total.source != sources.total || total.quantity_exponent != Some(0)
    {
        return false;
    }
    let mut sum = Some(0_i64);
    let mut has_one_hour = false;
    for part in incoming.iter().filter(|incoming| is_write(incoming)) {
        let source = match part.unit.as_str() {
            "token_cache_1h" => sources.one_hour,
            "token_cache_5m" => sources.five_minutes,
            _ => return false,
        };
        if part.source != source || part.kind != total.kind || part.quantity_exponent != Some(0) {
            return false;
        }
        has_one_hour |= part.unit == "token_cache_1h";
        sum = sum
            .zip(part.quantity_units)
            .and_then(|(sum, units)| sum.checked_add(units));
    }
    has_one_hour
        && sum.is_some()
        && sum == total.quantity_units
        && stored.iter().filter(|stored| !is_write(stored)).eq(incoming
            .iter()
            .copied()
            .filter(|incoming| !is_write(incoming)))
}
