use std::collections::BTreeMap;

use rusqlite::{params, Connection};

use super::{local_day, Days};
use crate::budget_periods::BudgetPeriods;
use crate::usage_origin::{event_sql, Origin};

// Reuse the budget date indexes, then look up only the allowance keys' measurements
// and current USD heads. An unpriced measurement still consumes units.
// The hold link is one primary-key lookup per call.
pub(super) fn usage_sql() -> String {
    usage_rows_sql(Dates::All, true)
}

#[derive(Clone, Copy)]
pub(crate) enum Dates {
    All,
    Dated,
    Undated,
}

fn usage_rows_sql(dates: Dates, specific_keys: bool) -> String {
    let managed = event_sql(Origin::CortexKit);
    let dated = format!("SELECT event_key,occurred_at_ms FROM usage_event INDEXED BY usage_event_budget_occurred
        WHERE charge_basis='metered_api' AND occurred_at_ms>=?1 AND occurred_at_ms<?2 AND {managed}");
    let undated = format!("SELECT event_key,recorded_at_ms FROM usage_event INDEXED BY usage_event_budget_undated_recorded
        WHERE charge_basis='metered_api' AND occurred_at_ms IS NULL AND recorded_at_ms>=?1 AND recorded_at_ms<?2 AND {managed}");
    let metered = match dates {
        Dates::All => format!("{dated} UNION ALL {undated}"),
        Dates::Dated => dated,
        Dates::Undated => undated,
    };
    let payer = "COALESCE(e.resolved_credential,e.auth_selection)";
    let (keys, calls, unit) = if specific_keys {
        (
            "keys AS MATERIALIZED (SELECT key,value FROM json_each(?3)),",
            format!("keys.value AS unit,keys.key AS credential FROM metered m
                CROSS JOIN usage_event e ON e.event_key=m.event_key CROSS JOIN keys ON keys.key={payer}"),
            " AND (calls.unit='usd' OR m.unit=calls.unit)",
        )
    } else {
        (
            "",
            format!(
                "{payer} AS credential
    FROM metered m CROSS JOIN usage_event e ON e.event_key=m.event_key
    WHERE {payer} IS NOT NULL"
            ),
            "",
        )
    };
    format!("WITH {keys} metered(event_key,budget_date) AS ({metered}), calls AS (
    SELECT m.event_key,m.budget_date,{calls}
)
SELECT calls.credential,calls.budget_date,m.quantity_units,m.quantity_exponent,c.charge_nanos,l.request_id,m.unit
FROM calls CROSS JOIN measurement m ON m.event_key=calls.event_key
LEFT JOIN priced_charge c ON c.event_key=m.event_key AND c.role=m.role AND c.unit=m.unit
    AND c.charge_basis='metered_api' AND c.currency='USD' AND c.outcome='priced'
    AND NOT EXISTS (SELECT 1 FROM priced_charge next WHERE next.supersedes=c.charge_key)
LEFT JOIN budget_event_link l ON l.event_id=calls.event_key
WHERE m.kind<>'observed'{unit}")
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RecentPrice {
    pub nanos: i128,
    pub quantity: i128,
}

impl RecentPrice {
    pub(crate) fn add(&mut self, other: Self) -> Result<(), String> {
        add(&mut self.nanos, other.nanos)?;
        add(&mut self.quantity, other.quantity)
    }

    /// Round the credit down and the held units up so estimates cannot claim
    /// more credit than the remaining quantity buys.
    pub fn reserve(self, left: i128, estimate: u64) -> (u64, i128) {
        if self.nanos <= 0 || self.quantity <= 0 || left <= 0 {
            return (estimate, 0);
        }
        let Some(free) = left
            .checked_mul(self.nanos)
            .map(|total| total / self.quantity)
        else {
            return (estimate, 0);
        };
        let covered = free.min(i128::from(estimate));
        let Some(product) = covered.checked_mul(self.quantity) else {
            return (estimate, 0);
        };
        let units = product / self.nanos + i128::from(product % self.nanos != 0);
        (estimate - u64::try_from(covered).unwrap_or_default(), units)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct KeyUsage {
    pub days: Days,
    pub recent_price: RecentPrice,
    pub linked: LinkedUsage,
}

/// The part of this month's usage by calls linked to a hold, keyed by the
/// hold's placement request. Each request's calls are in time order.
pub type LinkedUsage = BTreeMap<String, Vec<LinkedCall>>;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct LinkedCall {
    pub at_ms: i64,
    pub quantity: i128,
}

/// The recent price covers the 30 days up to now.
pub(crate) fn recent_window_start_ms(now: i64) -> i64 {
    now.saturating_sub(30 * 86_400_000)
}

pub fn read_usage(
    conn: &Connection,
    periods: BudgetPeriods,
    zone: chrono_tz::Tz,
    now: i64,
    units: &BTreeMap<String, &str>,
) -> Result<BTreeMap<String, KeyUsage>, String> {
    if units.is_empty() {
        return Ok(BTreeMap::new());
    }
    let since = recent_window_start_ms(now);
    let month = periods.month.start_ms..periods.month.resets_at_ms;
    let json = serde_json::to_string(units).map_err(|error| error.to_string())?;
    let mut statement = sql(conn.prepare_cached(&usage_sql()))?;
    let mut rows = sql(statement.query(params![since.min(month.start), month.end, json]))?;
    let mut keys = BTreeMap::<String, KeyUsage>::new();
    while let Some(row) = sql(rows.next())? {
        let id: String = sql(row.get(0))?;
        let at: i64 = sql(row.get(1))?;
        let nanos = sql(row.get::<_, Option<i64>>(4))?.map(i128::from);
        let quantity = quantity(row, units[id.as_str()], nanos)?;
        if quantity == 0 {
            continue;
        }
        let usage = keys.entry(id).or_default();
        if month.contains(&at) {
            let day = local_day(at, zone).ok_or("invalid local allowance day")?;
            add(usage.days.entry(day).or_default(), quantity)?;
            if let Some(request) = sql(row.get::<_, Option<String>>(5))? {
                usage.linked.entry(request).or_default().push(LinkedCall {
                    at_ms: at,
                    quantity,
                });
            }
        }
        if (since..=now).contains(&at) {
            if let Some(nanos) = nanos {
                usage.recent_price.add(RecentPrice { nanos, quantity })?;
            }
        }
    }
    keys.retain(|_, usage| {
        usage.linked.values_mut().for_each(|calls| calls.sort());
        *usage != KeyUsage::default()
    });
    Ok(keys)
}

pub(crate) fn read_dates(
    conn: &Connection,
    from: i64,
    to: i64,
    zone: chrono_tz::Tz,
    units: &BTreeMap<&str, &str>,
) -> Result<DatedUsage, String> {
    let mut keys = BTreeMap::new();
    read_dates_into(conn, (from, to), zone, units, Dates::All, &mut keys)?;
    Ok(keys)
}

pub(crate) type DatedUsage = BTreeMap<String, BTreeMap<chrono::NaiveDate, i128>>;

pub(crate) fn read_dates_into(
    conn: &Connection,
    (from, to): (i64, i64),
    zone: chrono_tz::Tz,
    units: &BTreeMap<&str, &str>,
    dates: Dates,
    keys: &mut DatedUsage,
) -> Result<(), String> {
    let json = serde_json::to_string(units).map_err(|error| error.to_string())?;
    let mut statement = sql(conn.prepare_cached(&usage_rows_sql(dates, true)))?;
    let mut rows = sql(statement.query(params![from, to, json]))?;
    while let Some(row) = sql(rows.next())? {
        let id: String = sql(row.get(0))?;
        let nanos = sql(row.get::<_, Option<i64>>(4))?.map(i128::from);
        let quantity = quantity(row, units[id.as_str()], nanos)?;
        if quantity != 0 {
            let date = crate::calendar::local_date(sql(row.get(1))?, zone)
                .ok_or("invalid local allowance day")?;
            add(
                keys.entry(id).or_default().entry(date).or_default(),
                quantity,
            )?;
        }
    }
    Ok(())
}

pub(crate) fn hour_units(
    conn: &Connection,
    (from, to): (i64, i64),
) -> Result<BTreeMap<(String, String), i128>, String> {
    let mut statement = sql(conn.prepare_cached(&usage_rows_sql(Dates::Dated, false)))?;
    let mut rows = sql(statement.query(params![from, to]))?;
    let mut usage = BTreeMap::new();
    while let Some(row) = sql(rows.next())? {
        let payer: String = sql(row.get(0))?;
        let nanos = sql(row.get::<_, Option<i64>>(4))?.map(i128::from);
        let unit: String = sql(row.get(6))?;
        let usd = quantity(row, "usd", nanos)?;
        if usd != 0 {
            add(usage.entry((payer.clone(), "usd".into())).or_default(), usd)?;
        }
        if unit != "usd" {
            let measured = quantity(row, &unit, nanos)?;
            if measured != 0 {
                add(usage.entry((payer, unit)).or_default(), measured)?;
            }
        }
    }
    Ok(usage)
}

fn quantity(row: &rusqlite::Row<'_>, unit: &str, nanos: Option<i128>) -> Result<i128, String> {
    let measured = sql(row.get::<_, Option<i64>>(2))?.zip(sql(row.get(3))?);
    measured_quantity(unit, measured, nanos)
}

/// The allowance a measurement uses: its price for a dollar allowance, otherwise
/// its reported units and decimal exponent.
pub(crate) fn measured_quantity(
    unit: &str,
    measured: Option<(i64, i32)>,
    nanos: Option<i128>,
) -> Result<i128, String> {
    if unit == "usd" {
        return Ok(nanos.unwrap_or_default().max(0));
    }
    let Some((units, exponent)) = measured else {
        return Ok(0);
    };
    // Failing on an inexact or overflowing quantity avoids granting extra credit.
    u32::try_from(exponent + 9)
        .ok()
        .and_then(|power| 10_i128.checked_pow(power))
        .and_then(|scale| i128::from(units).checked_mul(scale))
        .ok_or_else(|| "measurement quantity outside the allowance scale".into())
}

pub(crate) fn add(value: &mut i128, increment: i128) -> Result<(), String> {
    *value = value
        .checked_add(increment)
        .ok_or("allowance usage overflow")?;
    Ok(())
}

fn sql<T>(result: rusqlite::Result<T>) -> Result<T, String> {
    result.map_err(|error| error.to_string())
}
