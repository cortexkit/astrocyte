//! Daily rollups follow the execution or the ungrouped call's attribution.
//! An hourly rebuild or moving a run to another execution queues only the
//! affected days and owners for a daily rebuild.
use super::{cells::Cell, *};

const BATCH: i64 = 512;
const UPSERT: &str =
    "ON CONFLICT(day,owner_kind,owner_id,attribution) DO UPDATE SET revision=revision+1";

pub(in crate::report::hourly::valuation) fn queue_hour(
    tx: &Transaction<'_>,
    hour: Hour,
) -> Result<(), ReportError> {
    if hour.kind != 0 {
        return Ok(());
    }
    #[cfg(test)]
    if !schema_present(tx)? {
        return Ok(());
    }
    for select in [
        "SELECT c.day,a.kind,a.id,'null' FROM valuation_run_cell_day c
            CROSS JOIN execution_atom a ON (a.runner,a.atom)=(c.owner_kind,c.owner_id)
            WHERE c.hour_number=?1 GROUP BY c.day,a.kind,a.id",
        "SELECT day,owner_kind,owner_id,attribution FROM valuation_run_cell_day
            WHERE hour_number=?1 AND owner_kind IN ('earlier','unmanaged') GROUP BY day,owner_kind,owner_id,attribution",
        "SELECT day,'sum-execution','','null' FROM valuation_run_cell_day
            WHERE hour_number=?1 AND owner_kind IN ('broca','thalamus') GROUP BY day",
        "SELECT day,'sum-'||owner_kind,owner_id,'null' FROM valuation_run_cell_day
            WHERE hour_number=?1 AND owner_kind IN ('earlier','unmanaged') GROUP BY day,owner_kind,owner_id",
    ] {
        tx.prepare_cached(&format!("INSERT INTO valuation_run_day_dirty(day,owner_kind,owner_id,attribution) {select} {UPSERT}"))?
            .execute([hour.number])?;
    }
    Ok(())
}

#[cfg(test)]
fn schema_present(conn: &Connection) -> Result<bool, ReportError> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='valuation_run_day')",
        [],
        |row| row.get(0),
    )?)
}

#[derive(Default, Deserialize, Serialize)]
pub(crate) struct Daily {
    pub figures: Cell,
    pub pending_hours: u32,
}

#[derive(Default)]
struct Aggregate {
    daily: Daily,
    weights: BTreeMap<PlanMember, i128>,
}

impl Aggregate {
    fn observe(&mut self, hour: i64, current: bool, value: &Cell) -> Result<(), ReportError> {
        let total = &mut self.daily.figures;
        total.recorded.merge(&value.recorded)?;
        if current {
            sum(&mut total.numerator, value.numerator)?;
            merge_unvalued(&mut total.unvalued, &value.unvalued)?;
            total.base_tokens = checked_add(total.base_tokens, value.base_tokens)?;
            add_count(&mut total.valued_calls, value.valued_calls)?;
        }
        if !current || value.pending {
            self.daily.pending_hours |= 1 << hour.rem_euclid(24);
        }
        for (member, weight) in &value.weights {
            let weight = if current {
                weight
                    .parse()
                    .map_err(|_| ReportError::Integrity("invalid Runs weight"))?
            } else {
                0
            };
            sum(self.weights.entry(member.clone()).or_default(), weight)?;
        }
        Ok(())
    }

    fn payload(mut self) -> Option<Daily> {
        if self.daily.figures.recorded.calls == 0 {
            return None;
        }
        self.daily.figures.weights = self
            .weights
            .into_iter()
            .map(|(member, weight)| (member, weight.to_string()))
            .collect();
        Some(self.daily)
    }
}

struct Key {
    day: i64,
    kind: String,
    id: String,
    attribution: String,
    revision: i64,
}

struct Built {
    daily: Option<Daily>,
    hours: BTreeMap<i64, Aggregate>,
}

pub(in crate::report::hourly::valuation) struct Pending(Vec<(Key, Built)>);

impl Pending {
    pub(in crate::report::hourly::valuation) fn read(
        conn: &Connection,
    ) -> Result<Option<Self>, ReportError> {
        #[cfg(test)]
        if !schema_present(conn)? {
            return Ok(None);
        }
        let mut stmt = conn.prepare_cached(
            "SELECT day,owner_kind,owner_id,attribution,revision
            FROM valuation_run_day_dirty ORDER BY day,owner_kind,owner_id,attribution LIMIT ?1",
        )?;
        let keys = stmt.query_map([BATCH], |row| {
            Ok(Key {
                day: row.get(0)?,
                kind: row.get(1)?,
                id: row.get(2)?,
                attribution: row.get(3)?,
                revision: row.get(4)?,
            })
        })?;
        let mut results = Vec::new();
        for key in keys {
            let key = key?;
            let result = read_key(conn, &key)?;
            results.push((key, result));
        }
        Ok((!results.is_empty()).then_some(Self(results)))
    }

    pub(in crate::report::hourly::valuation) fn publish(
        self,
        tx: &Transaction<'_>,
    ) -> Result<bool, ReportError> {
        let mut changed = false;
        let mut dequeue = tx.prepare_cached(
            "DELETE FROM valuation_run_day_dirty
            WHERE (day,owner_kind,owner_id,attribution,revision)=(?1,?2,?3,?4,?5)",
        )?;
        let mut write = tx.prepare_cached("INSERT OR REPLACE INTO valuation_run_day VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)")?;
        let mut clear = tx.prepare_cached("DELETE FROM valuation_run_day WHERE (owner_kind,owner_id,attribution,day)=(?1,?2,?3,?4)")?;
        for (key, built) in self.0 {
            if dequeue.execute(params![
                key.day,
                key.kind,
                key.id,
                key.attribution,
                key.revision
            ])? == 0
            {
                continue;
            }
            if let Some(payload) = built.daily {
                let cell = &payload.figures;
                let usd = cell
                    .recorded
                    .cost
                    .get("USD")
                    .and_then(|amount| i64::try_from(*amount).ok());
                let other_money = cell.recorded.cost.len() != usize::from(usd.is_some());
                let weights = (!cell.weights.is_empty())
                    .then(|| encode(&cell.weights))
                    .transpose()?;
                write.execute(params![
                    key.kind,
                    key.id,
                    key.attribution,
                    key.day,
                    encode(&payload)?,
                    sql_integer(cell.recorded.calls)?,
                    sql_integer(cell.recorded.unpriced_measurements)?,
                    sql_integer(cell.recorded.pending_measurements)?,
                    sql_integer(cell.recorded.covered_by_plan_calls)?,
                    sql_integer(cell.valued_calls)?,
                    usd.filter(|_| !other_money),
                    other_money,
                    weights
                ])?;
            } else {
                clear.execute(params![key.kind, key.id, key.attribution, key.day])?;
            }
            if key.kind.starts_with("sum-") {
                let first = key.day.checked_mul(24).ok_or(ReportError::Arithmetic)?;
                let last = first.checked_add(23).ok_or(ReportError::Arithmetic)?;
                tx.prepare_cached(
                    "DELETE FROM valuation_run_hour_global WHERE hour_number BETWEEN ?1 AND ?2
                    AND (owner_kind,owner_id)=(?3,?4)",
                )?
                .execute(params![first, last, key.kind, key.id])?;
                let mut insert =
                    tx.prepare_cached("INSERT INTO valuation_run_hour_global VALUES(?1,?2,?3,?4)")?;
                for (hour, aggregate) in built.hours {
                    if let Some(mut rollup) = aggregate.payload() {
                        rollup.figures.pending = rollup.pending_hours != 0;
                        insert.execute(params![
                            hour,
                            key.kind,
                            key.id,
                            encode(&rollup.figures)?
                        ])?;
                    }
                }
            }
            changed = true;
        }
        Ok(changed)
    }
}

fn read_key(conn: &Connection, key: &Key) -> Result<Built, ReportError> {
    let first = key.day.checked_mul(24).ok_or(ReportError::Arithmetic)?;
    let last = first.checked_add(23).ok_or(ReportError::Arithmetic)?;
    let mut args = vec![first.into(), last.into()];
    let roles = "c.owner_kind IN ('earlier','unmanaged')";
    let (source, filter) = match key.kind.as_str() {
        "sum-execution" => (
            "valuation_run_cell c",
            " AND c.owner_kind IN ('broca','thalamus')".into(),
        ),
        "sum-earlier" | "sum-unmanaged" => {
            args.extend([
                rusqlite::types::Value::Text(key.kind[4..].into()),
                rusqlite::types::Value::Text(key.id.clone()),
            ]);
            (
                "valuation_run_cell c",
                format!(" AND {roles} AND (c.owner_kind,c.owner_id)=(?3,?4)"),
            )
        }
        "earlier" | "unmanaged" => {
            args.extend([
                rusqlite::types::Value::Text(key.kind.clone()),
                rusqlite::types::Value::Text(key.id.clone()),
                rusqlite::types::Value::Text(key.attribution.clone()),
            ]);
            (
                "valuation_run_cell c INDEXED BY valuation_run_cell_attribution",
                format!(" AND {roles} AND (c.owner_kind,c.owner_id,c.attribution)=(?3,?4,?5)"),
            )
        }
        _ => {
            args.extend([
                rusqlite::types::Value::Text(key.kind.clone()),
                rusqlite::types::Value::Text(key.id.clone()),
            ]);
            ("execution_atom ea INDEXED BY execution_atom_owner CROSS JOIN valuation_run_cell c INDEXED BY valuation_run_cell_owner
              ON (c.owner_kind,c.owner_id)=(ea.runner,ea.atom)", " AND (ea.kind,ea.id)=(?3,?4)".into())
        }
    };
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT c.hour_number,c.payload,r.valued
         FROM {source} JOIN valuation_hour v ON (v.kind,v.hour_number)=(c.kind,c.hour_number)
         JOIN valuation_run_hour r ON (r.kind,r.hour_number)=(v.kind,v.hour_number)
         LEFT JOIN summary_atom_hour h ON (h.kind,h.hour_number)=(v.kind,v.hour_number)
         LEFT JOIN attribution_hour a ON (a.kind,a.hour_number)=(v.kind,v.hour_number)
         WHERE c.kind=0 AND c.hour_number BETWEEN ?1 AND ?2{filter}
         AND {RUN_REVISIONS_CURRENT} AND {}",
        atoms::CURRENT
    ))?;
    let mut rows = stmt.query(rusqlite::params_from_iter(args))?;
    let mut aggregate = Aggregate::default();
    let mut hours: BTreeMap<i64, Aggregate> = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let value: Cell = serde_json::from_str(&row.get::<_, String>(1)?)
            .map_err(|_| ReportError::Integrity("invalid hourly Runs cell"))?;
        let hour = row.get(0)?;
        aggregate.observe(hour, row.get(2)?, &value)?;
        if key.kind.starts_with("sum-") {
            hours.entry(hour).or_default().observe(hour, true, &value)?;
        }
    }
    Ok(Built {
        daily: aggregate.payload(),
        hours,
    })
}
