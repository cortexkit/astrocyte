//! Priced allowance inputs for Runs, before any key's monthly credit is applied.
use super::{cells, *};
use crate::report::hourly::runs_storage::{paid_scope, PAID_NANOS, PAYER};

pub(super) type Calls = BTreeMap<i64, (String, i64)>;
type Cursor = (i64, i64);
type Page = (Calls, Option<Cursor>);

pub(super) fn read_calls(
    conn: &Connection,
    source: &str,
    page: &str,
    bindings: impl rusqlite::Params,
) -> Result<Option<Page>, ReportError> {
    let scope = paid_scope();
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT e.event_key,e.occurred_at_ms,{PAYER},{PAID_NANOS}
         FROM {source} AND {scope} AND {PAYER} IS NOT NULL {page}",
    ))?;
    let mut rows = stmt.query(bindings)?;
    let mut calls = Calls::new();
    let mut last = None;
    let mut read = 0;
    loop {
        let row = match rows.next() {
            Ok(Some(row)) => row,
            Ok(None) => break,
            // If SQLite's integer SUM overflows for a call, keep the hour on
            // the raw allowance path so a read still reports the error.
            Err(rusqlite::Error::SqliteFailure(_, Some(message)))
                if message == "integer overflow" =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let key = row.get(0)?;
        last = Some((row.get(1)?, key));
        read += 1;
        if let Some(nanos) = row.get::<_, Option<i64>>(3)?.filter(|nanos| *nanos != 0) {
            calls.insert(key, (row.get(2)?, nanos));
        }
    }
    Ok(Some((calls, last.filter(|_| read == CHUNK))))
}

type Key = (cells::Owner, Option<attribution::Attribution>, String);

#[derive(Default)]
pub(super) struct Sums(BTreeMap<Key, i128>);

impl Sums {
    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn record(
        &mut self,
        owner: cells::Owner,
        tuple: Option<attribution::Attribution>,
        payer: String,
        nanos: i64,
    ) -> Result<(), ReportError> {
        // Keep a zero net sum: nonzero calls still witness a disagreement
        // between computers about the key's allowance.
        sum(
            self.0.entry((owner, tuple, payer)).or_default(),
            nanos.into(),
        )
    }

    pub(super) fn publish(self, tx: &Transaction<'_>, hour: i64) -> Result<(), ReportError> {
        const PAID: Table = Table {
            name: "valuation_run_paid_cell",
            keys: &["hour_number", "owner_id", "attribution", "payer"],
            values: &["nanos"],
            owned: "hour_number=?1",
        };
        let mut ids = HashMap::new();
        let mut rows = Vec::with_capacity(self.0.len());
        for ((key, tuple, payer), nanos) in self.0 {
            let (owner, attribution) = cells::owner_ids(tx, &mut ids, &key, tuple.as_ref())?;
            let payer = value_id(tx, &mut ids, &Some(payer))?;
            rows.push(vec![
                hour.into(),
                owner.into(),
                attribution.into(),
                payer.into(),
                nanos.to_string().into(),
            ]);
        }
        PAID.publish(tx, params![hour], rows)?;
        tx.prepare_cached(
            "UPDATE valuation_run_hour SET paid_built=1 WHERE kind=0 AND hour_number=?1",
        )?
        .execute([hour])?;
        Ok(())
    }

    fn backfill(&mut self, conn: &Connection, calls: Calls) -> Result<(), ReportError> {
        if calls.is_empty() {
            return Ok(());
        }
        // These are ledger keys from the paid scan, not request text.
        let keys = |keys: Vec<i64>| {
            keys.iter()
                .map(i64::to_string)
                .collect::<Vec<_>>()
                .join(",")
        };
        let owners = cells::owners(
            conn,
            &format!(
                "SELECT event_key FROM usage_event WHERE event_key IN ({})",
                keys(calls.keys().copied().collect())
            ),
        )?;
        let mut ungrouped = BTreeMap::new();
        for (event, (payer, nanos)) in calls {
            let Some(row) = owners.get(&event) else {
                continue;
            };
            let (owner, needs_tuple) = cells::owner(row.clone())?;
            if needs_tuple {
                ungrouped.insert(event, (owner, payer, nanos));
            } else {
                self.record(owner, None, payer, nanos)?;
            }
        }
        if !ungrouped.is_empty() {
            let filter = format!(
                "event_key IN ({})",
                keys(ungrouped.keys().copied().collect())
            );
            let ledger = load_scoped_ledger_bound(conn, &[], Some(&filter), &[], false, None)?;
            let stamps = attribution::credit_stamps(conn, &ledger)?;
            let mut resolver = crate::attribution::Resolver::for_runs_calls();
            for event in &ledger.events {
                let tuple = attribution::resolve(&mut resolver, conn, &ledger, event, &stamps)?.0;
                let (owner, payer, nanos) = ungrouped
                    .remove(&event.key)
                    .ok_or(ReportError::Integrity("not a paid Runs call"))?;
                self.record(owner, Some(tuple), payer, nanos)?;
            }
        }
        Ok(())
    }
}

const HOURS: &str = "FROM valuation_run_hour r JOIN valuation_hour v USING(kind,hour_number)
    LEFT JOIN summary_atom_hour h USING(kind,hour_number)
    LEFT JOIN attribution_hour a USING(kind,hour_number)
    WHERE r.kind=0 AND r.paid_built=0";

#[derive(Default)]
pub(super) struct Backfill {
    before: Option<i64>,
    done: bool,
    build: Option<Build>,
}

struct Build {
    hour: i64,
    revisions: [i64; 3],
    after: Option<Cursor>,
    sums: Sums,
}

impl Build {
    fn current(&self, conn: &Connection) -> Result<bool, ReportError> {
        Ok(conn
            .prepare_cached(&format!(
                "SELECT 1 {HOURS} AND r.hour_number=?1
            AND (r.revision,r.attribution_revision,r.atom_revision)=(?2,?3,?4)
            AND {RUN_REVISIONS_CURRENT}"
            ))?
            .exists(params![
                self.hour,
                self.revisions[0],
                self.revisions[1],
                self.revisions[2]
            ])?)
    }
}

impl Backfill {
    pub(super) fn has_pending(&self) -> bool {
        self.build.is_some()
    }

    pub(super) fn select(
        &mut self,
        conn: &Connection,
        open_hour: i64,
    ) -> Result<bool, ReportError> {
        if self.done {
            return Ok(false);
        }
        #[cfg(test)]
        if !crate::report::hourly::runs_storage::paid_schema(conn)? {
            self.done = true;
            return Ok(false);
        }
        self.build = conn
            .prepare_cached(&format!(
                "SELECT r.hour_number,r.revision,r.attribution_revision,r.atom_revision {HOURS}
             AND r.hour_number<?1 AND {RUN_REVISIONS_CURRENT} ORDER BY r.hour_number DESC LIMIT 1",
            ))?
            .query_row([self.before.unwrap_or(open_hour).min(open_hour)], |row| {
                Ok(Build {
                    hour: row.get(0)?,
                    revisions: [row.get(1)?, row.get(2)?, row.get(3)?],
                    after: None,
                    sums: Sums::default(),
                })
            })
            .optional()?;
        self.before = self.build.as_ref().map(|build| build.hour);
        self.done = self.build.is_none();
        Ok(!self.done)
    }

    pub(super) fn read(&mut self, conn: &Connection) -> Result<bool, ReportError> {
        let Some(mut build) = self.build.take() else {
            return Ok(false);
        };
        if !build.current(conn)? {
            return Ok(false);
        }
        let (start, last) = interval(Hour {
            kind: 0,
            number: build.hour,
        })?;
        let (at, key) = build.after.unwrap_or((start, i64::MIN));
        let Some((calls, after)) = read_calls(
            conn,
            "usage_event e INDEXED BY usage_event_budget_occurred
             WHERE e.occurred_at_ms>=?1 AND e.occurred_at_ms<=?2
             AND (e.occurred_at_ms,e.event_key)>(?1,?3)",
            "ORDER BY e.occurred_at_ms,e.event_key LIMIT ?4",
            params![
                at,
                last,
                key,
                i64::try_from(CHUNK).map_err(|_| ReportError::Arithmetic)?
            ],
        )?
        else {
            return Ok(false);
        };
        build.sums.backfill(conn, calls)?;
        if build.sums.len() > MAX_PUBLICATION_ROWS {
            return Ok(false);
        }
        build.after = after;
        self.build = Some(build);
        Ok(after.is_none())
    }

    pub(super) fn publish(&mut self, tx: &Transaction<'_>) -> Result<bool, ReportError> {
        let Some(build) = self.build.take() else {
            return Ok(false);
        };
        if build.after.is_some() || !build.current(tx)? {
            return Ok(false);
        }
        build.sums.publish(tx, build.hour)?;
        Ok(true)
    }
}
