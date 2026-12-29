use std::collections::BTreeSet;

use astrocyte_core::report::allowances::{
    shared::{CreditConflicts, Error},
    Billing,
};
use serde::{de::DeserializeOwned, Serialize};

use super::{
    billing, closed_object, credit_history_too_large, json, malformed, map_report_error, value,
    Map, Refusal, ShareError, ShareResult, Value, MONTH_PATTERN,
};

fn month_schema() -> Value {
    json!({"type":"string","pattern":MONTH_PATTERN})
}

pub(super) fn calendar_schema() -> Value {
    let month = month_schema();
    let bounded = closed_object(&["first", "last"], json!({"first":month, "last":month}));
    let unbounded = closed_object(&["last"], json!({"last":month}));
    closed_object(
        &["origin", "time_zone", "spans"],
        json!({
            "origin":{"enum":["cortexkit"]},
            "time_zone":{"type":"string","minLength":1},
            "spans":{"type":"array","oneOf":[
                {"minItems":1,"maxItems":16,"items":bounded},
                {"minItems":1,"maxItems":1,"items":unbounded}
            ]}
        }),
    )
}

pub(super) fn evidence_schema() -> Value {
    let month = month_schema();
    closed_object(
        &["origin", "time_zone", "first", "last", "credentials"],
        json!({
            "origin":{"enum":["cortexkit"]},
            "time_zone":{"type":"string","minLength":1},
            "first":month, "last":month,
            "credentials":{"type":"array","minItems":1,"maxItems":64,"uniqueItems":true,
                "items":{"type":"string","minLength":1}}
        }),
    )
}

pub(super) fn conflicts_schema() -> Value {
    closed_object(
        &["time_zone", "pairs"],
        json!({
            "time_zone":{"type":"string","minLength":1},
            "pairs":{"type":"array","minItems":1,"maxItems":astrocyte_core::report::allowances::shared::MAX_PAIRS,
                "uniqueItems":true,"items":{"type":"array","minItems":2,"maxItems":2,
                    "prefixItems":[{"type":"string","minLength":1},month_schema()]}}
        }),
    )
}

pub(super) fn malformed_history(error: Error) -> Refusal {
    match error {
        Error::Invalid(message) => malformed(message),
        Error::TooLarge => malformed("shared allowance request exceeds its size limit"),
        Error::Report(error) => map_report_error(error),
    }
}

pub(super) fn history_read_error(error: Error) -> Refusal {
    match error {
        Error::TooLarge => credit_history_too_large(),
        other => malformed_history(other),
    }
}

pub(super) struct FigureCredit {
    pub(super) billing: Billing,
    pub(super) conflicts: Option<CreditConflicts>,
}

impl FigureCredit {
    pub(super) fn take(members: &mut Map<String, Value>) -> Result<Self, Refusal> {
        Self::decode(
            members.remove("allowance"),
            members.remove("credit_conflicts"),
        )
    }

    pub(super) fn decode(
        allowance: Option<Value>,
        conflicts: Option<Value>,
    ) -> Result<Self, Refusal> {
        let has_allowance = allowance.is_some();
        let billing = billing(allowance)?;
        let conflicts = conflicts
            .map(|wire| CreditConflicts::decode(wire, has_allowance.then_some(&billing)))
            .transpose()
            .map_err(malformed_history)?;
        Ok(Self { billing, conflicts })
    }
}

pub(super) fn refuse_unmanaged_credit(
    allowance: &Option<Value>,
    conflicts: &Option<Value>,
) -> Result<(), Refusal> {
    if allowance.is_some() {
        return Err(malformed("allowance is not allowed with unmanaged origin"));
    }
    if conflicts.is_some() {
        return Err(malformed(
            "credit_conflicts is not allowed with unmanaged origin",
        ));
    }
    Ok(())
}

pub(super) fn cortexkit_origin(
    members: &mut Map<String, Value>,
    part: &str,
) -> Result<(), Refusal> {
    if members.remove("origin").as_ref().and_then(Value::as_str) != Some("cortexkit") {
        return Err(malformed(format!("{part} origin must be cortexkit")));
    }
    Ok(())
}

pub(super) fn wire_value(part: impl Serialize, routed: bool) -> ShareResult {
    if routed {
        if let Some(oversize) =
            crate::route_reply::preflight_read_reply(&part).map_err(super::encoding_refusal)?
        {
            return Err(ShareError::Oversize(oversize));
        }
    }
    Ok(value(part)?)
}

#[derive(Debug, Serialize)]
pub struct FigureReply<T> {
    pub figures: T,
    pub credit_hits: Vec<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_hits: Option<Vec<Vec<usize>>>,
}

/// Decode the peer-only envelope before using the existing figure type. Runs list
/// supplies a row counter; other readers must not receive `row_hits`.
pub fn decode_figure_reply<T: DeserializeOwned>(
    reply: Value,
    conflicts: Option<&CreditConflicts>,
    row_count: Option<fn(&T) -> usize>,
) -> serde_json::Result<FigureReply<T>> {
    use serde::de::Error as _;

    let Some(conflicts) = conflicts else {
        return Ok(FigureReply {
            figures: serde_json::from_value(reply)?,
            credit_hits: Vec::new(),
            row_hits: None,
        });
    };
    let invalid = || serde_json::Error::custom("invalid credit figure envelope");
    let Value::Object(mut members) = reply else {
        return Err(invalid());
    };
    let figures = members
        .remove("figures")
        .filter(Value::is_object)
        .ok_or_else(invalid)?;
    let credit_hits = hits(
        members.remove("credit_hits").ok_or_else(invalid)?,
        conflicts,
    )?;
    let row_hits = if row_count.is_some() {
        let Some(Value::Array(rows)) = members.remove("row_hits") else {
            return Err(invalid());
        };
        Some(
            rows.into_iter()
                .map(|row| hits(row, conflicts))
                .collect::<Result<Vec<_>, _>>()?,
        )
    } else {
        None
    };
    if !members.is_empty() {
        return Err(invalid());
    }
    let figures = serde_json::from_value(figures)?;
    if let (Some(row_count), Some(rows)) = (row_count, &row_hits) {
        if rows.len() != row_count(&figures) {
            return Err(serde_json::Error::custom(
                "credit figure row count does not match",
            ));
        }
    }
    Ok(FigureReply {
        figures,
        credit_hits,
        row_hits,
    })
}

fn hits(value: Value, conflicts: &CreditConflicts) -> serde_json::Result<Vec<usize>> {
    use serde::de::Error as _;

    let indices: Vec<usize> = serde_json::from_value(value)?;
    let mut seen = BTreeSet::new();
    if indices
        .iter()
        .any(|&index| index >= conflicts.pairs().len() || !seen.insert(index))
    {
        return Err(serde_json::Error::custom("invalid credit figure hit index"));
    }
    Ok(indices)
}
