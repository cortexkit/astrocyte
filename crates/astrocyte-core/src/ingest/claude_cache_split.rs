//! Claude Code calls whose cache writes were stored by the first part's split.
//!
//! A Claude Code response can consist of several turns of its model. Its total
//! of cache writes covers them all, but `usage.cache_creation`, which splits the
//! writes by lifetime, covers only the first turn. The reader used to store that
//! split, so writes of the later turns were missing, or, if the first turn wrote
//! nothing, the total without a lifetime. It now adds up the splits in
//! `usage.iterations`. A start reads every file again, so both forms must count
//! as the same call.

use super::MeasurementInput;

/// The units and sources the reader stored cache writes under before.
const BEFORE: [(&str, &str); 3] = [
    (
        FIVE_MINUTES,
        "usage.cache_creation.ephemeral_5m_input_tokens",
    ),
    (ONE_HOUR, "usage.cache_creation.ephemeral_1h_input_tokens"),
    (UNSPLIT, "usage.cache_creation_input_tokens"),
];
/// Those of a split that was added up from the response's parts.
const FROM_PARTS: [(&str, &str); 2] = [
    (
        FIVE_MINUTES,
        "usage.iterations.cache_creation.ephemeral_5m_input_tokens",
    ),
    (
        ONE_HOUR,
        "usage.iterations.cache_creation.ephemeral_1h_input_tokens",
    ),
];
const FIVE_MINUTES: &str = "token_cache_5m";
const ONE_HOUR: &str = "token_cache_1h";
const UNSPLIT: &str = "token";

/// The cache writes among `measurements` as whole tokens by unit, if there are
/// some and all of them have one of the units and sources in `known`.
fn cache_writes<'a>(
    measurements: &'a [MeasurementInput],
    known: &[(&str, &str)],
) -> Option<Vec<(&'a str, i64)>> {
    let writes = measurements
        .iter()
        .filter(|measurement| measurement.role == "cache_write")
        .map(|write| {
            let form = (write.unit.as_str(), write.source.as_str());
            (known.contains(&form) && write.kind == "billed" && write.quantity_exponent == Some(0))
                .then_some((write.unit.as_str(), write.quantity_units?))
        })
        .collect::<Option<Vec<_>>>()?;
    (!writes.is_empty()).then_some(writes)
}

/// Whether the `incoming` cache writes are the `stored` ones of the same call,
/// split by the response's parts instead of its first one. The caller compares
/// everything else about the call.
///
/// Only this direction is accepted, and only if no part shrank: the first turn's
/// writes are among the sum. Writes stored without a lifetime are the total, so
/// the parts must add up to them.
pub(super) fn restates_first_turns_split(
    stored: &[MeasurementInput],
    incoming: &[MeasurementInput],
) -> bool {
    let (Some(stored), Some(incoming)) = (
        cache_writes(stored, &BEFORE),
        cache_writes(incoming, &FROM_PARTS),
    ) else {
        return false;
    };
    let now = |unit: &str| {
        let part = incoming.iter().find(|(name, _)| *name == unit);
        part.map_or(0, |(_, tokens)| *tokens)
    };
    if let [(UNSPLIT, total)] = stored[..] {
        return now(FIVE_MINUTES).checked_add(now(ONE_HOUR)) == Some(total);
    }
    stored
        .iter()
        .all(|(unit, tokens)| *unit != UNSPLIT && *tokens <= now(unit))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write((unit, source): (&str, &str), tokens: i64) -> MeasurementInput {
        MeasurementInput {
            role: "cache_write".into(),
            unit: unit.into(),
            kind: "billed".into(),
            source: source.into(),
            quantity_units: Some(tokens),
            quantity_exponent: Some(0),
        }
    }

    #[test]
    fn only_a_grown_split_from_the_parts_restates_the_first_turns_split() {
        let [five, hour, unsplit] = BEFORE;
        let [new_five, new_hour] = FROM_PARTS;
        let incoming = [write(new_five, 1_181), write(new_hour, 11_142)];
        for (stored, same) in [
            (vec![write(five, 0), write(hour, 11_142)], true),
            (vec![write(hour, 11_142)], true),
            (vec![write(unsplit, 12_323)], true),
            (vec![write(unsplit, 11_142)], false),
            (vec![write(five, 0), write(hour, 11_143)], false),
            (vec![write(five, 0), write(unsplit, 11_142)], false),
            (vec![write((FIVE_MINUTES, "elsewhere"), 0)], false),
            (vec![write((UNSPLIT, five.1), 12_323)], false),
            // A new form is never compared by this rule, only by equality.
            (vec![write(new_five, 0), write(new_hour, 11_142)], false),
            (vec![], false),
        ] {
            assert_eq!(
                restates_first_turns_split(&stored, &incoming),
                same,
                "{stored:?}"
            );
            assert!(!restates_first_turns_split(&incoming, &stored));
        }
        let mut unknown = write(hour, 1);
        unknown.quantity_units = None;
        unknown.quantity_exponent = None;
        assert!(!restates_first_turns_split(&[unknown], &incoming));
    }
}
