//! What the Runs reads in `execution::read` and the fleet reads share: token
//! and quantity types, refusals, range, limit and cursor checks, and the detail
//! items of selected calls.
use std::collections::{btree_map::Entry, BTreeMap};

use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::{
    paid_extras::{PaidExtra, PaidExtraError},
    plan_credit::PlanCredit,
    report::{ReportError, DERIVED_UNKNOWN_CHARGE, DERIVED_UNPRICED_SQL},
};

const HOUR_MS: i64 = 3_600_000;
const MAX_RANGE: i64 = 31 * 24 * HOUR_MS;

#[derive(Debug)]
pub enum Error {
    Refusal(&'static str),
    Store(ReportError),
}
impl From<ReportError> for Error {
    fn from(value: ReportError) -> Self {
        Self::Store(value)
    }
}
impl From<rusqlite::Error> for Error {
    fn from(value: rusqlite::Error) -> Self {
        Self::Store(value.into())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tokens {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<u64>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Quantity {
    pub units: i64,
    pub exponent: i32,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Measurement {
    pub role: String,
    pub unit: String,
    pub quantity: Option<Quantity>,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount_nanos: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}
#[derive(Clone, Debug, Serialize)]
pub struct DetailItem {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub step_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segment_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_mid: Option<String>,
    pub occurred_at_ms: Option<i64>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub measurements: Vec<Measurement>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub paid_extra: Option<PaidExtra>,
}

/// Selects the calls whose event keys the JSON array `?1` lists, one row per
/// measurement with its current charge.
fn detail_sql() -> String {
    format!("WITH selected AS MATERIALIZED (
            SELECT * FROM usage_event WHERE event_key IN (SELECT value FROM json_each(?1)))
        SELECT e.event_key,e.occurred_at_ms,e.producer_ref,e.provider,e.model,
        CASE WHEN e.producer='broca' THEN NOT EXISTS(SELECT 1 FROM broca_attempt_detail a WHERE a.event_key=e.event_key) ELSE 0 END,
        m.role,m.unit,m.quantity_units,m.quantity_exponent,m.kind,
        h.outcome,h.charge_nanos,h.currency,h.unpriced_reason,
        {DERIVED_UNPRICED_SQL}, credit.paid_credits,credit.provider_paid_credits,
        CASE WHEN h.outcome='priced' AND COALESCE(credit.provider_paid_credits,credit.paid_credits)=1
             THEN h.catalog_entry END
        FROM selected e LEFT JOIN measurement m ON m.event_key=e.event_key
        LEFT JOIN priced_charge h ON h.event_key=m.event_key AND h.role=m.role AND h.unit=m.unit
            AND NOT EXISTS(SELECT 1 FROM priced_charge child WHERE child.supersedes=h.charge_key)
        LEFT JOIN plan_credit credit ON credit.event_key=e.event_key AND e.charge_basis='metered_api'
        ORDER BY e.event_key,m.role,m.unit")
}

/// The calls with these event keys, oldest first.
pub(crate) fn detail_items(
    conn: &Connection,
    keys: &[i64],
) -> Result<Vec<DetailItem>, ReportError> {
    let keys = serde_json::to_string(keys)
        .map_err(|_| ReportError::Integrity("cannot encode detail item keys"))?;
    let mut statement = conn.prepare_cached(
        "SELECT m.event_key,m.message_id FROM json_each(?1) k
         CROSS JOIN step_message m ON m.event_key=k.value",
    )?;
    let mut replies = statement
        .query_map([&keys], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<BTreeMap<i64, _>, _>>()?;
    let mut items: BTreeMap<(Option<i64>, i64), DetailItem> = BTreeMap::new();
    let mut statement = conn.prepare(&detail_sql())?;
    let mut rows = statement.query([&keys])?;
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        let occurred_at_ms: Option<i64> = row.get(1)?;
        let item = match items.entry((occurred_at_ms, id)) {
            Entry::Occupied(item) => item.into_mut(),
            Entry::Vacant(vacant) => {
                let reference: Option<String> = Some(row.get(2)?);
                let segment: bool = row.get(5)?;
                let (step_ref, segment_ref) = if segment {
                    (None, reference)
                } else {
                    (reference, None)
                };
                vacant.insert(DetailItem {
                    step_ref,
                    segment_ref,
                    reply_mid: replies.remove(&id),
                    occurred_at_ms,
                    provider: row.get(3)?,
                    model: row.get(4)?,
                    measurements: Vec::new(),
                    paid_extra: PaidExtra::for_paid_mark(
                        PlanCredit::read_joined(row, 16).map_err(|_| PaidExtraError::Mark)?,
                    ),
                })
            }
        };
        if let Some(role) = row.get::<_, Option<String>>(6)? {
            let observed = row.get::<_, String>(10)? == "observed";
            let derived: bool = row.get(15)?;
            let outcome: Option<String> = row.get(11)?;
            if let Some(extra) = &mut item.paid_extra {
                if outcome.as_deref() == Some("priced") {
                    extra.observe_priced_head(row.get_ref(18)?)?;
                }
            }
            let state: String = if observed {
                "unpriced".into()
            } else if derived {
                DERIVED_UNKNOWN_CHARGE.outcome.into()
            } else {
                outcome.unwrap_or_else(|| "pending".into())
            };
            let priced = state == "priced";
            let quantity = match (row.get(8)?, row.get(9)?) {
                (Some(units), Some(exponent)) => Some(Quantity { units, exponent }),
                _ => None,
            };
            item.measurements.push(Measurement {
                role,
                unit: row.get(7)?,
                quantity,
                amount_nanos: if priced { row.get(12)? } else { None },
                currency: if priced { row.get(13)? } else { None },
                reason: if observed {
                    Some("observed_only".into())
                } else if derived {
                    Some(DERIVED_UNKNOWN_CHARGE.unpriced_reason.into())
                } else if state == "unpriced" {
                    row.get(14)?
                } else {
                    None
                },
                state,
            });
        }
    }
    Ok(items.into_values().collect())
}

pub(crate) fn decode<T: serde::de::DeserializeOwned>(value: &str) -> Result<T, Error> {
    let bytes = hex::decode(value).map_err(|_| Error::Refusal("invalid_request"))?;
    serde_json::from_slice(&bytes).map_err(|_| Error::Refusal("invalid_request"))
}
pub(crate) fn limit(requested: Option<u32>, default: u32, max: u32) -> Result<usize, Error> {
    let value = requested.unwrap_or(default);
    if value == 0 || value > max {
        return Err(Error::Refusal("invalid_request"));
    }
    usize::try_from(value).map_err(|_| Error::Refusal("invalid_request"))
}

pub(crate) fn check_list_range(from_ms: i64, to_ms: i64) -> Result<(), Error> {
    if from_ms >= to_ms {
        return Err(Error::Refusal("invalid_range"));
    }
    if i128::from(to_ms) - i128::from(from_ms) > i128::from(MAX_RANGE) {
        return Err(Error::Refusal("range_too_large"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
