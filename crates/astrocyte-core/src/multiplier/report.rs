//! Shared report row-selection SQL and the Plans table projection of
//! `spend.multiplier.report`.

use rusqlite::{params_from_iter, types::ValueRef, Connection};
use serde_json::{json, Value};

use super::{
    keep_legacy_only_keys, MultiplierError, MultiplierReportRequest, JSON_COLUMNS, UNREPLACED,
    UNRETIRED,
};

/// Columns of each `latest` row served to `view: "table"`.
const LATEST_TABLE_COLUMNS: [&str; 11] = [
    "quota_provider",
    "plan",
    "window_pool_key",
    "pool_scope",
    "pool_models",
    "window_minutes",
    "fee_paid_nanos",
    "fee_multiplier",
    "multiplier",
    "low_resolution",
    "eligibility_reasons",
];

/// Columns of each `series` row served to `view: "table"`.
const SERIES_TABLE_COLUMNS: [&str; 6] = [
    "quota_provider",
    "plan",
    "window_pool_key",
    "pool_scope",
    "observation_day",
    "fee_multiplier",
];

pub(super) fn validate_range(from_ms: i64, to_ms: i64) -> Result<(), MultiplierError> {
    if from_ms < 0 || from_ms >= to_ms {
        return Err(MultiplierError::Refused {
            code: "invalid_range",
            message: format!(
                "from_ms {from_ms} must be non-negative and earlier than to_ms {to_ms}"
            ),
        });
    }
    Ok(())
}

/// Newest recorded day's unretired, unsuperseded pool heads, shared by the full
/// report (`o.*`) and the table projection (only its columns).
pub(super) fn latest_sql(columns: &str) -> String {
    format!(
        "WITH newest AS (
             SELECT quota_provider, MAX(observation_day) AS day
             FROM multiplier_provider_day GROUP BY quota_provider)
         SELECT {columns} FROM newest n JOIN multiplier_observation o
           ON o.quota_provider=n.quota_provider AND o.observation_day=n.day
         WHERE o.pool_scope IS NOT NULL AND {UNREPLACED} AND {UNRETIRED}
         ORDER BY o.quota_provider, o.plan, o.window_pool_key"
    )
}

/// Unretired, unsuperseded rows ending in `[from_ms, to_ms)`, shared by the full
/// report (`o.*`) and the table projection (only its columns).
pub(super) fn series_sql(columns: &str) -> String {
    format!(
        "SELECT {columns} FROM multiplier_observation o
         WHERE o.interval_end_ms >= ?1 AND o.interval_end_ms < ?2
           AND {UNREPLACED} AND {UNRETIRED}
         ORDER BY o.interval_end_ms, o.quota_provider, o.plan, o.window_pool_key"
    )
}

/// Converts one selected SQL value the way the full report serves it. Returns
/// `None` only for the two columns the full report omits when null.
pub(super) fn column_value(
    name: &str,
    value: ValueRef<'_>,
) -> Result<Option<Value>, MultiplierError> {
    let value = match value {
        ValueRef::Null if name == "fee_api_nanos" || name == "outside_hours" => return Ok(None),
        ValueRef::Null => Value::Null,
        ValueRef::Integer(value) if name == "low_resolution" || name == "routing_eligible" => {
            json!(value != 0)
        }
        ValueRef::Integer(value) => json!(value),
        ValueRef::Real(value) => json!(value),
        ValueRef::Text(text) => {
            let text = String::from_utf8_lossy(text);
            if JSON_COLUMNS.contains(&name) {
                serde_json::from_str(&text)
                    .map_err(|error| MultiplierError::Encode(error.to_string()))?
            } else {
                json!(text.as_ref())
            }
        }
        ValueRef::Blob(_) => {
            return Err(MultiplierError::Encode(format!(
                "column {name} holds a blob"
            )))
        }
    };
    Ok(Some(value))
}

fn select_list(columns: &[&str]) -> String {
    columns
        .iter()
        .map(|column| format!("o.{column}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn narrow_rows(
    conn: &Connection,
    sql: &str,
    bounds: &[i64],
    columns: &[&str],
) -> Result<Vec<Value>, MultiplierError> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = statement.query(params_from_iter(bounds.iter()))?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let mut object = serde_json::Map::with_capacity(columns.len());
        for (index, name) in columns.iter().enumerate() {
            if let Some(value) = column_value(name, row.get_ref(index)?)? {
                object.insert((*name).to_owned(), value);
            }
        }
        out.push(Value::Object(object));
    }
    Ok(out)
}

/// `spend.multiplier.report` with `view: "table"`: the same heads, range,
/// order and legacy-key filtering as [`super::multiplier_report`], projected
/// to the fields the Plans table shows. Selects only those columns at SQL so
/// account evidence is never decoded, and skips `last_eligible` and `pool_id`.
pub fn multiplier_report_table(
    conn: &Connection,
    request: &MultiplierReportRequest,
) -> Result<Value, MultiplierError> {
    validate_range(request.from_ms, request.to_ms)?;
    let latest = narrow_rows(
        conn,
        &latest_sql(&select_list(&LATEST_TABLE_COLUMNS)),
        &[],
        &LATEST_TABLE_COLUMNS,
    )?;
    // Series points are not filtered to pools in `latest`: a pool that is not
    // measured on its provider's newest day still keeps its daily points.
    let mut series = narrow_rows(
        conn,
        &series_sql(&select_list(&SERIES_TABLE_COLUMNS)),
        &[request.from_ms, request.to_ms],
        &SERIES_TABLE_COLUMNS,
    )?;
    // `keep_legacy_only_keys` matches pool identity, which is `pool_id` derived
    // from `window_pool_key`. Derive it for the filter, then leave it out.
    for row in &mut series {
        let object = row.as_object_mut().expect("observation row is an object");
        let pool_id = object["window_pool_key"]
            .as_str()
            .and_then(crate::capacity::pool_identity);
        object.insert("pool_id".into(), json!(pool_id));
    }
    keep_legacy_only_keys(conn, &mut series)?;
    for row in &mut series {
        row.as_object_mut()
            .expect("observation row is an object")
            .remove("pool_id");
    }
    Ok(json!({"latest": latest, "series": series}))
}
