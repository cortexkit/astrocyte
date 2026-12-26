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
