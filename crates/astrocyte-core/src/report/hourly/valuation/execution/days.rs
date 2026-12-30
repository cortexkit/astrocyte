//! Daily rollups follow the execution or the ungrouped call's attribution.
//! An hourly rebuild or moving a run to another execution queues only the
//! affected days and owners for a daily rebuild.
use super::{cells::Cell, *};
use crate::report::hourly::{
    row_diff::Table,
    runs_storage::{self, Publication},
};

pub(in crate::report::hourly) const DAYS: Table = Table {
    name: "valuation_run_day",
    keys: &["owner_id", "attribution", "day"],
    values: runs_storage::CELL_COLUMNS,
    owned: "owner_id=?1 AND attribution=?2 AND day=?3",
};
pub(in crate::report::hourly) const GLOBAL_HOURS: Table = Table {
    name: "valuation_run_hour_global",
    keys: &["hour_number", "owner_id"],
    values: runs_storage::CELL_COLUMNS,
    owned: "hour_number BETWEEN ?1 AND ?2 AND owner_id=?3",
};

const BATCH: i64 = 512;
const UPSERT: &str = "ON CONFLICT(day,owner_id,attribution) DO UPDATE SET revision=revision+1";
const HOURS_DRAINED: &str = "NOT EXISTS (SELECT 1 FROM valuation_run_dirty_hour h
    WHERE h.kind=0 AND h.hour_number BETWEEN d.day*24 AND d.day*24+23)";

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
        "SELECT DISTINCT c.day,a.execution_id,0 FROM valuation_run_cell_day c
            CROSS JOIN execution_atom a ON a.atom_id=c.owner_id
            WHERE c.hour_number=?1",
        "SELECT DISTINCT day,owner_id,attribution FROM valuation_run_cell_day
            WHERE hour_number=?1 AND owner_id<0",
        "SELECT DISTINCT day,0,0 FROM valuation_run_cell_day WHERE hour_number=?1 AND owner_id>0",
        "SELECT DISTINCT c.day,k.local_id,0 FROM valuation_run_cell_day c
            CROSS JOIN execution_local_id b ON b.local_id=c.owner_id
            CROSS JOIN execution_local_id k ON (k.kind,k.name)=('sum-'||b.kind,b.name)
            WHERE c.hour_number=?1 AND c.owner_id<0",
    ] {
        tx.prepare_cached(&format!(
            "INSERT INTO valuation_run_day_dirty(day,owner_id,attribution) {select} {UPSERT}"
        ))?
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

#[derive(Default)]
struct Daily {
    figures: Cell,
    pending_hours: u32,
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
            let weight = if current { *weight } else { 0 };
            sum(self.weights.entry(member.clone()).or_default(), weight)?;
        }
        Ok(())
    }

    fn finish(mut self) -> Option<Daily> {
        if self.daily.figures.recorded.calls == 0 {
            return None;
        }
        self.daily.figures.weights = self.weights.into_iter().collect();
        Some(self.daily)
    }
}

struct Key {
    day: i64,
    owner: i64,
    kind: String,
    id: String,
    attribution: i64,
    revision: i64,
}

struct Built {
    daily: Option<Daily>,
    hours: BTreeMap<i64, Aggregate>,
}

pub(in crate::report::hourly::valuation) struct Pending(Vec<(Key, Built)>);

pub(super) struct Due(Vec<Key>);

impl Due {
    pub(super) fn select(conn: &Connection, open_day: i64) -> Result<Option<Self>, ReportError> {
        #[cfg(test)]
        if !schema_present(conn)? {
            return Ok(None);
        }
        // A closed day still waits while one of its hours is queued, for
        // example after a late call.
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT d.day,d.owner_id,k.kind,k.name,d.attribution,d.revision
            FROM valuation_run_day_dirty d CROSS JOIN execution_local_id k ON k.local_id=d.owner_id
            WHERE d.day<?1 AND {HOURS_DRAINED}
            ORDER BY d.day,d.owner_id,d.attribution LIMIT ?2"
        ))?;
        let keys = stmt.query_map(params![open_day, BATCH], |row| {
            Ok(Key {
                day: row.get(0)?,
                owner: row.get(1)?,
                kind: row.get(2)?,
                id: row.get(3)?,
                attribution: row.get(4)?,
                revision: row.get(5)?,
            })
        })?;
        let keys = keys.collect::<Result<Vec<_>, _>>()?;
        Ok((!keys.is_empty()).then_some(Self(keys)))
    }

    pub(super) fn read(&mut self, conn: &Connection) -> Result<Pending, ReportError> {
        let mut results = Vec::with_capacity(self.0.len());
        for key in self.0.drain(..) {
            let result = read_key(conn, &key)?;
            results.push((key, result));
        }
        Ok(Pending(results))
    }
}

impl Pending {
    pub(in crate::report::hourly::valuation) fn publish(
        self,
        tx: &Transaction<'_>,
    ) -> Result<bool, ReportError> {
        let mut changed = false;
        // A late call can requeue an hour after the read snapshot closes.
        let mut dequeue = tx.prepare_cached(&format!(
            "DELETE FROM valuation_run_day_dirty AS d
            WHERE (day,owner_id,attribution,revision)=(?1,?2,?3,?4) AND {HOURS_DRAINED}"
        ))?;
        for (key, built) in self.0 {
            if dequeue.execute(params![key.day, key.owner, key.attribution, key.revision])? == 0 {
                continue;
            }
            let owned = params![key.owner, key.attribution, key.day];
            let mut days = Publication::open(tx, &DAYS, owned)?;
            if let Some(daily) = built.daily {
                let keys = [key.owner, key.attribution, key.day];
                days.push_cell(&keys, &daily.figures, daily.pending_hours)?;
            }
            days.finish()?;
            if key.kind.starts_with("sum-") {
                let first = key.day.checked_mul(24).ok_or(ReportError::Arithmetic)?;
                let last = first.checked_add(23).ok_or(ReportError::Arithmetic)?;
                let owned = params![first, last, key.owner];
                let mut hours = Publication::open(tx, &GLOBAL_HOURS, owned)?;
                for (hour, aggregate) in built.hours {
                    if let Some(rollup) = aggregate.finish() {
                        hours.push_cell(
                            &[hour, key.owner],
                            &rollup.figures,
                            rollup.pending_hours,
                        )?;
                    }
                }
                hours.finish()?;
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
    let (source, filter) = match key.kind.as_str() {
        "sum-execution" => ("valuation_run_cell c", " AND c.owner_id>0"),
        "sum-earlier" | "sum-unmanaged" => {
            args.extend([
                rusqlite::types::Value::Text(key.kind[4..].into()),
                rusqlite::types::Value::Text(key.id.clone()),
            ]);
            (
                "valuation_run_cell c",
                " AND c.owner_id<0 AND c.owner_id=(SELECT local_id FROM execution_local_id WHERE (kind,name)=(?3,?4))",
            )
        }
        "earlier" | "unmanaged" => {
            args.extend([key.owner.into(), key.attribution.into()]);
            (
                "valuation_run_cell c INDEXED BY valuation_run_cell_attribution",
                " AND c.owner_id<0 AND (c.owner_id,c.attribution)=(?3,?4)",
            )
        }
        _ => {
            args.push(key.owner.into());
            ("execution_atom ea INDEXED BY execution_atom_owner CROSS JOIN valuation_run_cell c INDEXED BY valuation_run_cell_owner
              ON c.owner_id=ea.atom_id", " AND c.owner_id>0 AND ea.execution_id=?3")
        }
    };
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT c.hour_number,r.valued,{},{}
         FROM {source} JOIN valuation_hour v ON (v.kind,v.hour_number)=(c.kind,c.hour_number)
         JOIN valuation_run_hour r ON (r.kind,r.hour_number)=(v.kind,v.hour_number)
         LEFT JOIN summary_atom_hour h ON (h.kind,h.hour_number)=(v.kind,v.hour_number)
         LEFT JOIN attribution_hour a ON (a.kind,a.hour_number)=(v.kind,v.hour_number)
         WHERE c.kind=0 AND c.hour_number BETWEEN ?1 AND ?2{filter}
         AND {RUN_REVISIONS_CURRENT}",
        runs_storage::RECORDED,
        runs_storage::VALUED
    ))?;
    let mut rows = stmt.query(rusqlite::params_from_iter(args))?;
    let mut aggregate = Aggregate::default();
    let mut hours: BTreeMap<i64, Aggregate> = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let (value, _) = runs_storage::read_cell(conn, row, 2, !key.kind.ends_with("unmanaged"))?;
        let hour = row.get(0)?;
        aggregate.observe(hour, row.get(1)?, &value)?;
        if key.kind.starts_with("sum-") {
            hours.entry(hour).or_default().observe(hour, true, &value)?;
        }
    }
    Ok(Built {
        daily: aggregate.finish(),
        hours,
    })
}
