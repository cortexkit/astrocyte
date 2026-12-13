//! Typed storage shared by the Runs hour cells and their daily reductions.
use super::{
    atoms::Figures,
    valuation::{execution::cells::Cell, PlanMember, PlanRecordId},
};
use crate::{
    report::ReportError,
    store::{read_sql_integer, sql_integer},
    subscription::PlanLedger,
    valuation::{Unvalued, UnvaluedReason},
};
use rusqlite::{params, types::Value, Connection, Row, Statement};

pub(crate) const RECORDED: &str = "c.calls,c.unpriced,c.pending,c.covered,c.usd_nanos,c.other_money,
    c.token_input,c.token_output,c.token_reasoning,c.token_cache_read,c.token_cache_write,c.token_cache_5m,c.token_cache_1h,c.extra";
pub(crate) const VALUED: &str =
    "c.valued,c.list_hi,c.list_lo,c.base_tokens,c.unvalued_measurements,c.unvalued_tokens,
    c.no_rate,c.refused,c.non_usd,c.missing_model,c.valuation_error,c.pending_hours";

const TOKENS: [(&str, &str); 7] = [
    ("input", "token"),
    ("output", "token"),
    ("reasoning", "token"),
    ("cache_read", "token"),
    ("cache_write", "token"),
    ("cache_write", "token_cache_5m"),
    ("cache_write", "token_cache_1h"),
];
const REASONS: [UnvaluedReason; 5] = [
    UnvaluedReason::NoRate,
    UnvaluedReason::Refused,
    UnvaluedReason::NonUsd,
    UnvaluedReason::MissingModel,
    UnvaluedReason::ValuationError,
];

fn split(n: i128) -> (i64, i64) {
    let bytes = n.to_be_bytes();
    let (hi, lo) = bytes.split_at(8);
    (
        i64::from_be_bytes(hi.try_into().expect("eight bytes")),
        i64::from_be_bytes(lo.try_into().expect("eight bytes")),
    )
}

fn join(hi: i64, lo: i64) -> i128 {
    (i128::from(hi) << 64) | i128::from(u64::from_ne_bytes(lo.to_ne_bytes()))
}

pub(super) fn insert<'a>(
    conn: &'a Connection,
    table: &str,
    keys: usize,
    valued: bool,
) -> rusqlite::Result<rusqlite::CachedStatement<'a>> {
    let count = keys + 14 + if valued { 13 } else { 0 };
    let marks = vec!["?"; count].join(",");
    conn.prepare_cached(&format!("INSERT INTO {table} VALUES({marks})"))
}

pub(crate) fn read_money(row: &Row<'_>, at: usize) -> rusqlite::Result<(String, i128)> {
    Ok((row.get(at)?, join(row.get(at + 1)?, row.get(at + 2)?)))
}

pub(crate) fn read_weight(row: &Row<'_>, at: usize) -> rusqlite::Result<(PlanMember, i128)> {
    Ok((
        PlanMember {
            plan: row.get(at)?,
            plan_account: row.get(at + 1)?,
            record: Some(PlanRecordId {
                ledger: if row.get(at + 2)? {
                    PlanLedger::Credential
                } else {
                    PlanLedger::Account
                },
                provider: row.get(at + 3)?,
                identity: row.get(at + 4)?,
                effective_from_ms: row.get(at + 5)?,
            }),
        },
        join(row.get(at + 6)?, row.get(at + 7)?),
    ))
}

pub(super) fn read_recorded(
    conn: &Connection,
    row: &Row<'_>,
    at: usize,
) -> Result<Figures, ReportError> {
    let mut figures = Figures {
        calls: read_sql_integer(row, at)?,
        unpriced_measurements: read_sql_integer(row, at + 1)?,
        pending_measurements: read_sql_integer(row, at + 2)?,
        covered_by_plan_calls: read_sql_integer(row, at + 3)?,
        ..Figures::default()
    };
    if let Some(usd) = row.get::<_, Option<i64>>(at + 4)? {
        figures.cost.insert("USD".into(), i128::from(usd));
    }
    for (offset, (role, unit)) in TOKENS.into_iter().enumerate() {
        if let Some(amount) = row.get::<_, Option<i64>>(at + 6 + offset)? {
            figures
                .quantities
                .observe(role, unit, Some((i128::from(amount), 0)), 0)?;
        }
    }
    if let Some(id) = row.get::<_, Option<i64>>(at + 13)? {
        if row.get::<_, bool>(at + 5)? {
            let mut stmt =
                conn.prepare_cached("SELECT currency,hi,lo FROM runs_extra_money WHERE extra=?1")?;
            for entry in stmt.query_map([id], |row| read_money(row, 0))? {
                let (currency, cost) = entry?;
                figures.cost.insert(currency, cost);
            }
        }
        let mut stmt = conn.prepare_cached(
            "SELECT role,unit,hi,lo,exponent,unknown FROM runs_extra_quantity WHERE extra=?1",
        )?;
        let mut rows = stmt.query([id])?;
        while let Some(row) = rows.next()? {
            let quantity = if let Some(exponent) = row.get::<_, Option<i32>>(4)? {
                Some((join(row.get(2)?, row.get(3)?), exponent))
            } else {
                None
            };
            figures.quantities.observe(
                &row.get::<_, String>(0)?,
                &row.get::<_, String>(1)?,
                quantity,
                read_sql_integer(row, 5)?,
            )?;
        }
    }
    Ok(figures)
}

pub(crate) fn read_cell(
    conn: &Connection,
    row: &Row<'_>,
    at: usize,
) -> Result<(Cell, u32), ReportError> {
    let mut weights = Vec::new();
    if let Some(id) = row.get::<_, Option<i64>>(at + 13)? {
        let mut stmt = conn.prepare_cached(
            "SELECT plan,account,credential,provider,identity,effective,hi,lo FROM runs_extra_weight WHERE extra=?1",
        )?;
        weights = stmt
            .query_map([id], |row| read_weight(row, 0))?
            .collect::<rusqlite::Result<_>>()?;
    }
    let recorded = read_recorded(conn, row, at)?;
    let value = at + 14;
    let mut unvalued = Unvalued {
        measurements: read_sql_integer(row, value + 4)?,
        tokens: row.get(value + 5)?,
        ..Unvalued::default()
    };
    for (offset, reason) in REASONS.into_iter().enumerate() {
        let count = read_sql_integer(row, value + 6 + offset)?;
        if count != 0 {
            unvalued.by_reason.insert(reason, count);
        }
    }
    let pending = row.get::<_, u32>(value + 11)?;
    Ok((
        Cell {
            recorded,
            numerator: join(row.get(value + 1)?, row.get(value + 2)?),
            unvalued,
            base_tokens: row.get(value + 3)?,
            valued_calls: read_sql_integer(row, value)?,
            pending: pending != 0,
            weights,
        },
        pending,
    ))
}

fn extra_id(conn: &Connection, id: &mut Option<i64>) -> rusqlite::Result<i64> {
    if let Some(id) = *id {
        return Ok(id);
    }
    let new = conn
        .prepare_cached("INSERT INTO runs_extra DEFAULT VALUES RETURNING id")?
        .query_row([], |row| row.get(0))?;
    *id = Some(new);
    Ok(new)
}

fn recorded_values(
    conn: &Connection,
    figures: &Figures,
    extra: &mut Option<i64>,
) -> Result<Vec<Value>, ReportError> {
    let mut usd = None;
    let mut other_money = false;
    for (currency, &amount) in &figures.cost {
        if currency == "USD" {
            if let Ok(amount) = i64::try_from(amount) {
                usd = Some(amount);
                continue;
            }
        }
        let id = extra_id(conn, extra)?;
        let (hi, lo) = split(amount);
        conn.prepare_cached("INSERT INTO runs_extra_money VALUES(?1,?2,?3,?4)")?
            .execute(params![id, currency, hi, lo])?;
        other_money = true;
    }
    let mut tokens = [None; TOKENS.len()];
    for (role, unit, quantity, unknown) in figures.quantities.observations() {
        if let Some(index) = TOKENS.iter().position(|&pair| pair == (role, unit)) {
            if let Some((units, 0)) = quantity {
                if let Ok(units) = i64::try_from(units) {
                    if unknown == 0 {
                        tokens[index] = Some(units);
                        continue;
                    }
                }
            }
        }
        let id = extra_id(conn, extra)?;
        let (hi, lo, exponent) = quantity.map_or((None, None, None), |(units, exponent)| {
            let (hi, lo) = split(units);
            (Some(hi), Some(lo), Some(exponent))
        });
        conn.prepare_cached("INSERT INTO runs_extra_quantity VALUES(?1,?2,?3,?4,?5,?6,?7)")?
            .execute(params![
                id,
                role,
                unit,
                hi,
                lo,
                exponent,
                sql_integer(unknown)?
            ])?;
    }
    let mut values = vec![
        sql_integer(figures.calls)?.into(),
        sql_integer(figures.unpriced_measurements)?.into(),
        sql_integer(figures.pending_measurements)?.into(),
        sql_integer(figures.covered_by_plan_calls)?.into(),
        usd.into(),
        other_money.into(),
    ];
    values.extend(tokens.map(Value::from));
    values.push((*extra).into());
    Ok(values)
}

pub(super) fn write_recorded(
    conn: &Connection,
    stmt: &mut Statement<'_>,
    keys: Vec<Value>,
    figures: &Figures,
) -> Result<(), ReportError> {
    let values = recorded_values(conn, figures, &mut None)?;
    stmt.execute(rusqlite::params_from_iter(keys.into_iter().chain(values)))?;
    Ok(())
}

pub(super) fn write_cell(
    conn: &Connection,
    stmt: &mut Statement<'_>,
    keys: Vec<Value>,
    cell: &Cell,
    pending_hours: u32,
) -> Result<(), ReportError> {
    let mut extra = None;
    for (member, weight) in &cell.weights {
        let record = member
            .record
            .as_ref()
            .ok_or(ReportError::Integrity("Runs weight has no plan record"))?;
        let id = extra_id(conn, &mut extra)?;
        let (hi, lo) = split(*weight);
        conn.prepare_cached("INSERT INTO runs_extra_weight VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)")?
            .execute(params![
                id,
                member.plan,
                member.plan_account,
                record.ledger == PlanLedger::Credential,
                record.provider,
                record.identity,
                record.effective_from_ms,
                hi,
                lo
            ])?;
    }
    let mut values = recorded_values(conn, &cell.recorded, &mut extra)?;
    let (hi, lo) = split(cell.numerator);
    values.extend([
        sql_integer(cell.valued_calls)?.into(),
        hi.into(),
        lo.into(),
        cell.base_tokens.into(),
        sql_integer(cell.unvalued.measurements)?.into(),
        cell.unvalued.tokens.into(),
    ]);
    for reason in REASONS {
        values.push(
            sql_integer(
                cell.unvalued
                    .by_reason
                    .get(&reason)
                    .copied()
                    .unwrap_or_default(),
            )?
            .into(),
        );
    }
    values.push(i64::from(pending_hours).into());
    values.push((!cell.weights.is_empty()).into());
    stmt.execute(rusqlite::params_from_iter(keys.into_iter().chain(values)))?;
    Ok(())
}
