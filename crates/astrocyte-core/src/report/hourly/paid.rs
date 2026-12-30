//! Hourly inputs checked against ledger revisions. The report rounds credits later.
use super::attribution::{self, AttributionKey};
use super::valuation::surface::credits::{load_base_calls, paying_calls};
use super::*;
use crate::allowance::{self, DatedUsage, Dates};
use crate::report::allowances::{one_local_day, Projection};

const CURRENT: &str = "FROM attribution_hour a JOIN summary_hour s USING(kind,hour_number)
    WHERE a.kind=0 AND a.hour_number>=?1 AND a.hour_number<?2
      AND a.paid_revision=s.revision AND a.paid_attribution_revision=a.revision";

// Some migration fixtures run the same report before and after the historical
// step they exercise. Served reports always open a migrated store.
#[cfg(test)]
fn available(conn: &Connection) -> Result<bool, ReportError> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='paid_call_cell')",
        [],
        |r| r.get(0),
    )?)
}

fn whole_hours((from, to): (i64, i64)) -> (i64, i64) {
    (
        from.div_euclid(HOUR_MS) + i64::from(from.rem_euclid(HOUR_MS) != 0),
        to.div_euclid(HOUR_MS),
    )
}

pub(in crate::report) fn read_usage(
    conn: &Connection,
    range: (i64, i64),
    zone: chrono_tz::Tz,
    units: &BTreeMap<&str, &str>,
) -> Result<DatedUsage, ReportError> {
    let (from, to) = range;
    let (first, after) = whole_hours(range);
    #[cfg(test)]
    if !available(conn)? {
        return allowance::read_dates(conn, from, to, zone, units).map_err(ReportError::Allowance);
    }
    if first >= after {
        return allowance::read_dates(conn, from, to, zone, units).map_err(ReportError::Allowance);
    }
    let keys = encode(units)?;
    let mut stmt = conn.prepare_cached(&format!(
        "WITH keys AS MATERIALIZED (
            SELECT d.value_id,d.value,k.value AS unit FROM json_each(?3) k
            CROSS JOIN summary_value d ON d.value=k.key
         ), current AS (SELECT a.hour_number {CURRENT})
         SELECT h.hour_number,d.value,p.quantity FROM current h
         LEFT JOIN paid_key_usage p ON p.hour_number=h.hour_number
            AND (p.payer,p.unit) IN (SELECT value_id,unit FROM keys)
         LEFT JOIN summary_value d ON d.value_id=p.payer ORDER BY h.hour_number"
    ))?;
    let mut rows = stmt.query(params![first, after, keys])?;
    let mut output = BTreeMap::new();
    let mut cursor = from;
    let mut cached = None;
    let mut missing = Vec::new();
    while let Some(row) = rows.next()? {
        let hour: i64 = row.get(0)?;
        if cached.is_none_or(|(last, _)| hour != last) {
            let start = hour * HOUR_MS;
            let end = start + HOUR_MS;
            let date = if one_local_day(zone, start, end)? {
                if cursor < start {
                    missing.push((cursor, start));
                }
                cursor = end;
                Some(crate::calendar::local_date(start, zone).ok_or(ReportError::Calendar)?)
            } else {
                None
            };
            cached = Some((hour, date));
        }
        if let (Some((_, Some(date))), Some(payer)) = (cached, row.get::<_, Option<String>>(1)?) {
            let quantity = parse_exact(row.get(2)?)?;
            allowance::add(
                output
                    .entry(payer)
                    .or_insert_with(BTreeMap::new)
                    .entry(date)
                    .or_default(),
                quantity,
            )
            .map_err(ReportError::Allowance)?;
        }
    }
    if cursor == from {
        return allowance::read_dates(conn, from, to, zone, units).map_err(ReportError::Allowance);
    }
    if cursor < to {
        missing.push((cursor, to));
    }
    for gap in missing {
        allowance::read_dates_into(conn, gap, zone, units, Dates::Dated, &mut output)
            .map_err(ReportError::Allowance)?;
    }
    allowance::read_dates_into(conn, range, zone, units, Dates::Undated, &mut output)
        .map_err(ReportError::Allowance)?;
    Ok(output)
}

pub(super) struct StoredCall {
    pub(super) payer: String,
    pub(super) attribution: i64,
    pub(super) provider: i64,
    pub(super) model: i64,
    pub(super) nanos: i128,
}

pub(super) fn read_calls(
    conn: &Connection,
    range: (i64, i64),
    projection: Projection<'_>,
) -> Result<BTreeMap<i64, Vec<StoredCall>>, ReportError> {
    let (first, after) = whole_hours(range);
    let mut result = BTreeMap::<_, Vec<_>>::new();
    if first >= after {
        return Ok(result);
    }
    let keys = projection.interval_keys(range.0, range.1)?;
    if keys.is_empty() {
        return Ok(result);
    }
    #[cfg(test)]
    if !available(conn)? {
        return Ok(result);
    }
    let mut stmt = conn.prepare_cached(&format!(
        "WITH keys AS MATERIALIZED (
            SELECT d.value_id,d.value FROM json_each(?3) k CROSS JOIN summary_value d ON d.value=k.value
         ), current AS (SELECT a.hour_number {CURRENT})
         SELECT h.hour_number,d.value,p.attribution,p.provider,p.model,p.nanos FROM current h
         LEFT JOIN paid_call_cell p ON p.hour_number=h.hour_number AND p.payer IN (SELECT value_id FROM keys)
         LEFT JOIN summary_value d ON d.value_id=p.payer"
    ))?;
    let mut rows = stmt.query(params![first, after, encode(&keys)?])?;
    while let Some(row) = rows.next()? {
        let calls = result.entry(row.get(0)?).or_default();
        if let Some(payer) = row.get(1)? {
            calls.push(StoredCall {
                payer,
                attribution: row.get(2)?,
                provider: row.get(3)?,
                model: row.get(4)?,
                nanos: parse_exact(row.get(5)?)?,
            });
        }
    }
    Ok(result)
}

#[derive(Default)]
pub(super) struct Maintenance {
    after: Option<i64>,
    build: Option<Build>,
}

type Calls = BTreeMap<(String, AttributionKey), i128>;

struct Build {
    hour: i64,
    revision: i64,
    attribution_revision: i64,
    calls: Calls,
    usage: BTreeMap<(String, String), i128>,
}

impl Maintenance {
    pub(super) fn read(&mut self, conn: &Connection, now: i64) -> Result<bool, ReportError> {
        let ceiling = now.div_euclid(HOUR_MS);
        // Start with the partial index. Starting with summary_hour probes the
        // empty index once for every finished hour when there is no work.
        let next = conn
            .prepare_cached(
                "SELECT a.hour_number,s.revision,a.revision
                 FROM attribution_hour a INDEXED BY attribution_paid_stale
                 CROSS JOIN summary_hour s USING(kind,hour_number)
                 WHERE a.kind=0 AND a.hour_number<?1
                   AND (a.paid_revision IS NULL OR a.paid_attribution_revision IS NOT a.revision)
                 ORDER BY a.hour_number DESC LIMIT 1",
            )?
            .query_row([self.after.unwrap_or(ceiling).min(ceiling)], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .optional()?;
        let Some((number, revision, attribution_revision)) = next else {
            self.after = None;
            return Ok(false);
        };
        self.after = Some(number);
        let (start, last) = interval(Hour { kind: 0, number })?;
        let range = (start, last.checked_add(1).ok_or(ReportError::Calendar)?);
        let ledger = load_base_calls(conn, range, None)?;
        let stamps = attribution::credit_stamps(conn, &ledger)?;
        let mut resolver = crate::attribution::Resolver::default();
        let mut calls = BTreeMap::new();
        for (event, payer) in paying_calls(&ledger) {
            let (tuple, _) = attribution::resolve(&mut resolver, conn, &ledger, event, &stamps)?;
            let key = AttributionKey::new(&valuation_key(&ledger, event), &tuple);
            sum(
                calls.entry((payer.to_owned(), key)).or_default(),
                event.priced_nanos,
            )?;
        }
        let usage = allowance::hour_units(conn, range).map_err(ReportError::Allowance)?;
        self.build = Some(Build {
            hour: number,
            revision,
            attribution_revision,
            calls,
            usage,
        });
        Ok(true)
    }

    pub(super) fn publish(&mut self, tx: &Transaction<'_>) -> Result<bool, ReportError> {
        let Some(build) = self.build.take() else {
            return Ok(false);
        };
        let hour = Hour {
            kind: 0,
            number: build.hour,
        };
        if revision(tx, hour)? != build.revision
            || attribution::own_revision(tx, hour)? != build.attribution_revision
        {
            return Ok(false);
        }
        build.publish(tx)?;
        Ok(true)
    }
}

impl Build {
    fn publish(self, tx: &Transaction<'_>) -> Result<(), ReportError> {
        let mut ids = HashMap::new();
        tx.execute(
            "DELETE FROM paid_call_cell WHERE hour_number=?1",
            [self.hour],
        )?;
        tx.execute(
            "DELETE FROM paid_key_usage WHERE hour_number=?1",
            [self.hour],
        )?;
        let mut call =
            tx.prepare_cached("INSERT INTO paid_call_cell VALUES (?1,?2,?3,?4,?5,?6)")?;
        let mut unit = tx.prepare_cached("INSERT INTO paid_key_usage VALUES (?1,?2,?3,?4)")?;
        for ((payer, key), nanos) in self.calls {
            let payer = value_id(tx, &mut ids, &Some(payer))?;
            let [_, attribution, provider, model] = key.ids(tx, &mut ids)?;
            call.execute(params![
                self.hour,
                payer,
                attribution,
                provider,
                model,
                nanos.to_string()
            ])?;
        }
        for ((payer, name), quantity) in self.usage {
            let payer = value_id(tx, &mut ids, &Some(payer))?;
            unit.execute(params![self.hour, payer, name, quantity.to_string()])?;
        }
        tx.execute(
            "UPDATE attribution_hour SET paid_revision=?2,paid_attribution_revision=?3 WHERE kind=0 AND hour_number=?1",
            params![self.hour, self.revision, self.attribution_revision],
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_price_replaces_paid_money_without_losing_measured_usage() {
        let mut conn = crate::test_support::conn();
        conn.execute_batch("INSERT INTO usage_event(event_key,event_id,producer,producer_ref,provider,model,runner,
                 occurred_at_ms,recorded_at_ms,charge_basis,resolved_credential)
             VALUES(1,'call','opencode','call','provider','a','thalamus',1,1,'metered_api','payer');
             INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
             VALUES(1,'request','request','billed','fixture',2,0);").unwrap();
        let build = |conn: &mut Connection| {
            let mut work = Maintenance::default();
            let reader = conn.transaction().unwrap();
            assert!(work.read(&reader, HOUR_MS).unwrap());
            reader.commit().unwrap();
            let tx = conn.transaction().unwrap();
            assert!(work.publish(&tx).unwrap());
            tx.commit().unwrap();
        };
        let usage = |conn: &Connection, unit: &str| {
            read_usage(
                conn,
                (0, HOUR_MS),
                Tz::UTC,
                &BTreeMap::from([("payer", unit)]),
            )
            .unwrap()
            .values()
            .flat_map(|days| days.values())
            .copied()
            .sum::<i128>()
        };
        let assert_usage = |conn: &Connection, usd: i128| {
            assert_eq!(usage(conn, "request"), 2_000_000_000);
            assert_eq!(usage(conn, "usd"), usd);
        };
        assert_usage(&conn, 0);
        build(&mut conn);
        assert_usage(&conn, 0);
        assert_eq!(
            conn.query_row("SELECT count(*) FROM paid_call_cell", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            0
        );

        let writer = conn.transaction().unwrap();
        writer.execute_batch("UPDATE usage_event SET currency='USD',pricing_generation=1 WHERE event_key=1;
             INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,
                 charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
             VALUES(1,'request','request',1,'priced','metered_api',0,'USD',30000000,1,9,'unknown','fusiform',1,'{}','pricing_pass',1);").unwrap();
        writer.commit().unwrap();
        assert_usage(&conn, 30_000_000);
        build(&mut conn);
        assert_usage(&conn, 30_000_000);
        assert_eq!(
            conn.query_row("SELECT nanos FROM paid_call_cell", [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            "30000000"
        );
    }
}
