use super::{cells::Builder, days, *};

#[derive(Clone, Copy, PartialEq, Eq)]
struct Revisions {
    value: i64,
    attribution: i64,
    atom: i64,
}

fn revisions(conn: &Connection, hour: Hour) -> Result<Option<Revisions>, ReportError> {
    Ok(conn
        .prepare_cached(
            "SELECT v.revision,coalesce(a.revision,0),coalesce(h.revision,0)
         FROM valuation_run_dirty_hour d JOIN valuation_hour v USING(kind,hour_number)
         LEFT JOIN attribution_hour a USING(kind,hour_number)
         LEFT JOIN summary_atom_hour h USING(kind,hour_number)
         WHERE (d.kind,d.hour_number)=(?1,?2)",
        )?
        .query_row(params![hour.kind, hour.number], |row| {
            Ok(Revisions {
                value: row.get(0)?,
                attribution: row.get(1)?,
                atom: row.get(2)?,
            })
        })
        .optional()?)
}

struct Build {
    hour: Hour,
    revisions: Revisions,
    generations: Generations,
    after: Option<i64>,
    cells: Builder,
    fetched: bool,
    ready: bool,
}

impl Build {
    fn current(&self, conn: &Connection) -> Result<bool, ReportError> {
        Ok(revisions(conn, self.hour)? == Some(self.revisions)
            && generations(conn)? == self.generations
            && cache_generation(conn)? == self.generations.rate)
    }
}

/// Builds Runs figures from the ledger even when ordinary report cells are stale.
#[derive(Default)]
pub(in crate::report::hourly::valuation) struct Maintenance {
    pending: Option<Build>,
    after: Option<Hour>,
    days: Option<days::Pending>,
    paid: paid::Backfill,
}

impl Maintenance {
    pub(in crate::report::hourly::valuation) fn has_pending(&self) -> bool {
        self.pending.is_some() || self.days.is_some() || self.paid.has_pending()
    }

    #[cfg(test)]
    pub(in crate::report::hourly::valuation) fn has_ready_days(&self) -> bool {
        self.days.is_some()
    }

    pub(in crate::report::hourly::valuation) fn read_chunk(
        &mut self,
        conn: &Connection,
        now_ms: i64,
        run: impl FnOnce(&mut ReadChunk<'_>) -> Result<bool, ReportError>,
    ) -> Result<bool, ReportError> {
        if self.days.is_some() {
            return Ok(true);
        }
        if self.paid.has_pending() {
            return run(&mut || self.paid.read(conn));
        }
        if self.pending.is_none() {
            #[cfg(test)]
            if !conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='valuation_run_dirty_hour')",
                [],
                |row| row.get::<_, bool>(0),
            )? {
                return Ok(false);
            }
            // Undated calls have no closing boundary. Dated hours become
            // eligible at the start of the following UTC hour.
            let open_hour = now_ms.div_euclid(HOUR_MS);
            let next = |after: Option<Hour>| {
                conn.prepare_cached(
                    "SELECT kind,hour_number FROM valuation_run_dirty_hour
                     WHERE (?1 IS NULL OR (kind,hour_number)>(?1,?2))
                       AND (kind<>0 OR hour_number<?3)
                     ORDER BY kind,hour_number LIMIT 1",
                )?
                .query_row(
                    params![after.map(|h| h.kind), after.map(|h| h.number), open_hour],
                    |row| {
                        Ok(Hour {
                            kind: row.get(0)?,
                            number: row.get(1)?,
                        })
                    },
                )
                .optional()
            };
            let picked = match next(self.after)? {
                Some(hour) => Some(hour),
                None => {
                    // A faulty hour stays queued. Give eligible days a turn before
                    // wrapping to that hour again; its own day remains ineligible.
                    if let Some(mut days) = days::Due::select(conn, now_ms.div_euclid(DAY_MS))? {
                        return run(&mut || {
                            self.days = Some(days.read(conn)?);
                            Ok(true)
                        });
                    }
                    if self.paid.select(conn, open_hour)? {
                        return run(&mut || self.paid.read(conn));
                    }
                    if self.after.is_some() {
                        next(None)?
                    } else {
                        None
                    }
                }
            };
            let Some(hour) = picked else {
                return Ok(false);
            };
            self.after = Some(hour);
            let Some(revisions) = revisions(conn, hour)? else {
                return Ok(false);
            };
            let paid = hour.kind == 0;
            #[cfg(test)]
            let paid = paid && crate::report::hourly::runs_storage::paid_schema(conn)?;
            self.pending = Some(Build {
                hour,
                revisions,
                generations: generations(conn)?,
                after: None,
                cells: Builder::new(paid),
                fetched: true,
                ready: false,
            });
        }
        run(&mut || self.reduce_chunk(conn))
    }

    fn reduce_chunk(&mut self, conn: &Connection) -> Result<bool, ReportError> {
        let mut build = self
            .pending
            .take()
            .ok_or(ReportError::Integrity("Runs build absent"))?;
        if !build.current(conn)? {
            return Ok(false);
        }
        let last = conn.query_row(&page_end_sql(build.hour, build.after), [], |row| row.get(0))?;
        let count = if let Some(last) = last {
            let (count, fetched) = reduce_both(
                conn,
                &chunk_filter(build.hour, build.after, last),
                &PlanBook::load(conn)?,
                &mut Cells::new(),
                Reduction {
                    runs: Some(&mut build.cells),
                    paid_extras: CreditRead::Publish,
                    ..Default::default()
                },
            )?;
            build.fetched &= fetched;
            count
        } else {
            0
        };
        if build.cells.len() > MAX_PUBLICATION_ROWS {
            return Ok(false);
        }
        build.after = last;
        build.ready = count < CHUNK;
        let ready = build.ready;
        self.pending = Some(build);
        Ok(ready)
    }

    pub(in crate::report::hourly::valuation) fn publish(
        &mut self,
        tx: &Transaction<'_>,
    ) -> Result<bool, ReportError> {
        if let Some(days) = self.days.take() {
            return days.publish(tx);
        }
        if self.paid.has_pending() {
            return self.paid.publish(tx);
        }
        let Some(build) = self.pending.take() else {
            return Ok(false);
        };
        if !build.ready || !build.current(tx)? {
            return Ok(false);
        }
        build.cells.publish(
            tx,
            build.hour,
            build.revisions.value,
            build.revisions.attribution,
            build.revisions.atom,
            build.fetched,
        )?;
        tx.execute(
            "DELETE FROM valuation_run_dirty_hour WHERE (kind,hour_number)=(?1,?2)",
            params![build.hour.kind, build.hour.number],
        )?;
        Ok(true)
    }
}
