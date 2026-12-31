//! Typed storage shared by the Runs hour cells and their daily reductions.
use super::{
    atoms::Figures,
    intern_summary_value,
    row_diff::{Row as TableRow, Table},
    valuation::{execution::cells::Cell, PlanMember},
};
use crate::{
    paid_extras::PaidExtrasSum,
    report::ReportError,
    store::{read_sql_integer, sql_integer},
    valuation::{Unvalued, UnvaluedReason},
};
use rusqlite::{types::Value, Connection, Row, ToSql};
use std::collections::HashMap;

pub(crate) const PAYER: &str = "coalesce(e.resolved_credential,e.auth_selection)";
pub(crate) const PAID_NANOS: &str = "(SELECT SUM(c.charge_nanos) FROM priced_charge c
    WHERE c.event_key=e.event_key AND c.outcome='priced' AND NOT EXISTS (
        SELECT 1 FROM priced_charge next WHERE next.supersedes=c.charge_key))";

pub(crate) fn paid_scope() -> String {
    let managed = crate::usage_origin::columns_sql(
        crate::usage_origin::Origin::CortexKit,
        "e.producer",
        "e.runner",
    );
    format!("e.charge_basis='metered_api' AND e.currency='USD' AND {managed}")
}

pub(crate) fn paid_nanos(row: &Row<'_>, column: usize) -> Result<i128, ReportError> {
    super::parse_exact(row.get(column)?)
}

#[cfg(test)]
pub(crate) fn paid_schema(conn: &Connection) -> Result<bool, ReportError> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='valuation_run_paid_cell')",
        [],
        |row| row.get(0),
    )?)
}

pub(crate) const RECORDED: &str = "c.calls,c.unpriced,c.pending,c.covered,c.usd_nanos,c.other_money,
    c.token_input,c.token_output,c.token_reasoning,c.token_cache_read,c.token_cache_write,c.token_cache_5m,c.token_cache_1h,c.extra";
pub(crate) const VALUED: &str =
    "c.valued,c.list_hi,c.list_lo,c.base_tokens,c.unvalued_measurements,c.unvalued_tokens,
    c.no_rate,c.refused,c.non_usd,c.missing_model,c.valuation_error,c.pending_hours,
    c.zero_weight_members,c.weight_member,c.weight_hi,c.weight_lo";

/// Every column after the key of a Runs cell or rollup.
pub(super) const CELL_COLUMNS: &[&str] = &[
    "calls",
    "unpriced",
    "pending",
    "covered",
    "usd_nanos",
    "other_money",
    "token_input",
    "token_output",
    "token_reasoning",
    "token_cache_read",
    "token_cache_write",
    "token_cache_5m",
    "token_cache_1h",
    "extra",
    "valued",
    "list_hi",
    "list_lo",
    "base_tokens",
    "unvalued_measurements",
    "unvalued_tokens",
    "no_rate",
    "refused",
    "non_usd",
    "missing_model",
    "valuation_error",
    "pending_hours",
    "has_extra_weight",
    "zero_weight_members",
    "weight_member",
    "weight_hi",
    "weight_lo",
];

const OWNED_DETAILS: &str = "extra IN (SELECT value FROM json_each(?1))";
pub(super) const DETAIL_TABLES: [Table; 4] = [
    Table {
        name: "runs_extra_money",
        keys: &["extra", "currency"],
        values: &["hi", "lo"],
        owned: OWNED_DETAILS,
    },
    Table {
        name: "runs_extra_quantity",
        keys: &["extra", "role", "unit"],
        values: &["hi", "lo", "exponent", "unknown"],
        owned: OWNED_DETAILS,
    },
    Table {
        name: "runs_extra_weight",
        keys: &["extra", "member"],
        values: &["hi", "lo"],
        owned: OWNED_DETAILS,
    },
    Table {
        name: "runs_extra_credit",
        keys: &["extra"],
        values: &[
            "calls",
            "estimated_calls",
            "unpriced_calls",
            "nanos_hi",
            "nanos_lo",
            "estimated_nanos_hi",
            "estimated_nanos_lo",
        ],
        owned: OWNED_DETAILS,
    },
];

pub(crate) const WEIGHT_COLUMNS: &str = "v.value,w.hi,w.lo";
pub(crate) const WEIGHT_VALUES: &str = "CROSS JOIN summary_value v ON v.value_id=w.member";
const CREDIT_COLUMNS: &str = "x.calls,x.estimated_calls,x.unpriced_calls,
    x.nanos_hi,x.nanos_lo,x.estimated_nanos_hi,x.estimated_nanos_lo";

fn aggregate_credit_sql() -> String {
    format!(
        "SELECT {CREDIT_COLUMNS} FROM json_each(?1) i
         CROSS JOIN runs_extra_credit x ON x.extra=i.value"
    )
}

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

pub(crate) fn read_money(row: &Row<'_>, at: usize) -> rusqlite::Result<(String, i128)> {
    Ok((row.get(at)?, join(row.get(at + 1)?, row.get(at + 2)?)))
}

fn read_credit(row: &Row<'_>) -> rusqlite::Result<PaidExtrasSum> {
    Ok(PaidExtrasSum {
        calls: read_sql_integer(row, 0)?,
        estimated_calls: read_sql_integer(row, 1)?,
        unpriced_calls: read_sql_integer(row, 2)?,
        nanos: join(row.get(3)?, row.get(4)?),
        estimated_nanos: join(row.get(5)?, row.get(6)?),
    })
}

pub(crate) fn aggregate_credit(
    conn: &Connection,
    ids: &str,
    figures: &mut Figures,
) -> Result<(), ReportError> {
    let mut stmt = conn.prepare_cached(&aggregate_credit_sql())?;
    let mut rows = stmt.query([format!("[{ids}]")])?;
    while let Some(row) = rows.next()? {
        figures.add_paid_extras(read_credit(row)?)?;
    }
    Ok(())
}

pub(crate) fn read_weight(row: &Row<'_>) -> Result<(PlanMember, i128), ReportError> {
    let member = decode_members(&row.get::<_, String>(0)?)?;
    Ok((member, join(row.get(1)?, row.get(2)?)))
}

pub(crate) fn read_weight_member(conn: &Connection, id: i64) -> Result<PlanMember, ReportError> {
    decode_members(&weight_value(conn, id)?)
}

pub(crate) fn read_zero_weights(
    conn: &Connection,
    id: i64,
) -> Result<Vec<(PlanMember, i128)>, ReportError> {
    let members: Vec<PlanMember> = decode_members(&weight_value(conn, id)?)?;
    Ok(members.into_iter().map(|member| (member, 0)).collect())
}

fn weight_value(conn: &Connection, id: i64) -> rusqlite::Result<String> {
    conn.prepare_cached("SELECT value FROM summary_value WHERE value_id=?1")?
        .query_row([id], |row| row.get(0))
}

fn decode_members<T: serde::de::DeserializeOwned>(json: &str) -> Result<T, ReportError> {
    serde_json::from_str(json).map_err(|_| ReportError::Integrity("invalid Runs fee members"))
}

fn read_recorded(conn: &Connection, row: &Row<'_>, at: usize) -> Result<Figures, ReportError> {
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
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT {CREDIT_COLUMNS} FROM runs_extra_credit x WHERE x.extra=?1"
        ))?;
        let mut rows = stmt.query([id])?;
        if let Some(row) = rows.next()? {
            figures.add_paid_extras(read_credit(row)?)?;
        }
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
    managed: bool,
) -> Result<(Cell, u32), ReportError> {
    let value = at + 14;
    let mut weights = Vec::new();
    // Older cells may store weights for unmanaged owners. Their recorded
    // charges and coverage still count, but they never participate in a pool.
    if managed {
        if let Some(id) = row.get::<_, Option<i64>>(value + 12)? {
            weights = read_zero_weights(conn, id)?;
        }
        if let Some(id) = row.get::<_, Option<i64>>(value + 13)? {
            weights.push((
                read_weight_member(conn, id)?,
                join(row.get(value + 14)?, row.get(value + 15)?),
            ));
        }
        if let Some(id) = row.get::<_, Option<i64>>(at + 13)? {
            let mut stmt = conn.prepare_cached(&format!(
                "SELECT {WEIGHT_COLUMNS} FROM runs_extra_weight w {WEIGHT_VALUES} WHERE w.extra=?1"
            ))?;
            let mut rows = stmt.query([id])?;
            while let Some(row) = rows.next()? {
                weights.push(read_weight(row)?);
            }
        }
    }
    let recorded = read_recorded(conn, row, at)?;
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

/// Collects the Runs cells of one publication, then writes what changed.
///
/// A cell's figures may reach into the sparse detail tables, so a cell is
/// unchanged only if its details are too. A cell that still has details keeps
/// its detail group, whose rows are then compared like any others.
pub(super) struct Publication<'a> {
    conn: &'a Connection,
    table: &'static Table,
    owned: &'a [&'a dyn ToSql],
    /// Detail groups of the stored cells, by cell key, until a new cell claims one.
    groups: HashMap<Vec<i64>, i64>,
    kept_groups: Vec<i64>,
    rows: Vec<TableRow>,
    money: Vec<TableRow>,
    quantities: Vec<TableRow>,
    weights: Vec<TableRow>,
    credit: Vec<TableRow>,
}

impl<'a> Publication<'a> {
    pub(super) fn open(
        conn: &'a Connection,
        table: &'static Table,
        owned: &'a [&'a dyn ToSql],
    ) -> Result<Self, ReportError> {
        // The plus sign keeps SQLite off the index over every hour's details.
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT {},extra FROM {} WHERE {} AND +extra IS NOT NULL",
            table.keys.join(","),
            table.name,
            table.owned
        ))?;
        let width = table.keys.len();
        let groups = stmt
            .query_map(owned, |row| {
                let key = (0..width)
                    .map(|column| row.get(column))
                    .collect::<Result<_, _>>()?;
                Ok((key, row.get(width)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(Self {
            conn,
            table,
            owned,
            groups,
            kept_groups: Vec::new(),
            rows: Vec::new(),
            money: Vec::new(),
            quantities: Vec::new(),
            weights: Vec::new(),
            credit: Vec::new(),
        })
    }

    pub(super) fn finish(self) -> Result<(), ReportError> {
        let kept = serde_json::to_string(&self.kept_groups)
            .map_err(|_| ReportError::Integrity("cannot encode Runs detail groups"))?;
        for (table, rows) in
            DETAIL_TABLES
                .iter()
                .zip([self.money, self.quantities, self.weights, self.credit])
        {
            if !rows.is_empty() || !self.kept_groups.is_empty() {
                table.publish(self.conn, &[&kept], rows)?;
            }
        }
        self.table.publish(self.conn, self.owned, self.rows)?;
        // A trigger deletes the group of a deleted cell. A cell that lost its
        // details but stays was only updated, so its group is still there.
        for group in self.groups.into_values() {
            self.conn
                .prepare_cached("DELETE FROM runs_extra WHERE id=?1")?
                .execute([group])?;
        }
        Ok(())
    }

    fn group(&mut self, keys: &[i64], id: &mut Option<i64>) -> rusqlite::Result<i64> {
        if let Some(id) = *id {
            return Ok(id);
        }
        let group = if let Some(group) = self.groups.remove(keys) {
            self.kept_groups.push(group);
            group
        } else {
            self.conn
                .prepare_cached("INSERT INTO runs_extra DEFAULT VALUES RETURNING id")?
                .query_row([], |row| row.get(0))?
        };
        *id = Some(group);
        Ok(group)
    }

    fn recorded_values(
        &mut self,
        keys: &[i64],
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
            let id = self.group(keys, extra)?;
            let (hi, lo) = split(amount);
            self.money.push(vec![
                id.into(),
                currency.clone().into(),
                hi.into(),
                lo.into(),
            ]);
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
            let id = self.group(keys, extra)?;
            let (hi, lo, exponent) = quantity.map_or((None, None, None), |(units, exponent)| {
                let (hi, lo) = split(units);
                (Some(hi), Some(lo), Some(exponent))
            });
            self.quantities.push(vec![
                id.into(),
                role.to_owned().into(),
                unit.to_owned().into(),
                hi.into(),
                lo.into(),
                exponent.into(),
                sql_integer(unknown)?.into(),
            ]);
        }
        if let Some(credit) = figures
            .paid_extras
            .as_deref()
            .filter(|credit| credit.calls != 0)
        {
            let id = self.group(keys, extra)?;
            let (nanos_hi, nanos_lo) = split(credit.nanos);
            let (estimated_hi, estimated_lo) = split(credit.estimated_nanos);
            self.credit.push(vec![
                id.into(),
                sql_integer(credit.calls)?.into(),
                sql_integer(credit.estimated_calls)?.into(),
                sql_integer(credit.unpriced_calls)?.into(),
                nanos_hi.into(),
                nanos_lo.into(),
                estimated_hi.into(),
                estimated_lo.into(),
            ]);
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

    pub(super) fn push_cell(
        &mut self,
        keys: &[i64],
        cell: &Cell,
        pending_hours: u32,
    ) -> Result<(), ReportError> {
        if cell
            .weights
            .iter()
            .any(|(member, _)| member.record.is_none())
        {
            return Err(ReportError::Integrity("Runs weight has no plan record"));
        }
        let (inline, overflow) = match cell.weights.as_slice() {
            [(member, weight)] => {
                let (hi, lo) = split(*weight);
                (
                    Some((intern_weight_value(self.conn, member)?, hi, lo)),
                    &[][..],
                )
            }
            weights => (None, weights),
        };
        let mut extra = None;
        let mut zero_members = Vec::new();
        for (member, weight) in overflow {
            if *weight == 0 {
                zero_members.push(member);
                continue;
            }
            let id = self.group(keys, &mut extra)?;
            let (hi, lo) = split(*weight);
            let member = intern_weight_value(self.conn, member)?;
            self.weights
                .push(vec![id.into(), member.into(), hi.into(), lo.into()]);
        }
        let has_extra_weight = extra.is_some();
        let mut values = self.recorded_values(keys, &cell.recorded, &mut extra)?;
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
        values.push(has_extra_weight.into());
        // A member with a zero numerator can still make the allocation pending.
        // The usual single member fits inline; keep zero overflow members as a set.
        let zero_members = (!zero_members.is_empty())
            .then(|| intern_weight_value(self.conn, &zero_members))
            .transpose()?;
        values.push(zero_members.into());
        let (member, hi, lo) = inline.map_or((None, None, None), |(member, hi, lo)| {
            (Some(member), Some(hi), Some(lo))
        });
        values.extend([member.into(), hi.into(), lo.into()]);
        let keys = keys.iter().copied().map(Value::from);
        self.rows.push(keys.chain(values).collect());
        Ok(())
    }
}

fn intern_weight_value(
    conn: &Connection,
    value: &impl serde::Serialize,
) -> Result<i64, ReportError> {
    let json = serde_json::to_string(value)
        .map_err(|_| ReportError::Integrity("cannot encode Runs fee members"))?;
    Ok(intern_summary_value(conn, &json)?)
}

#[cfg(test)]
mod tests;
