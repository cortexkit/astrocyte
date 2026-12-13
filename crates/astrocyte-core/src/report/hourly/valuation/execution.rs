//! Exact call valuation for execution ownership, which is not an Explore grouping.
use super::{
    fees::{Allocation, DayMember, DayWeights, FeeDays, DAY_MS},
    surface, *,
};
use crate::report::hourly::atoms;

pub(crate) mod cells;
pub(crate) mod days;

pub(crate) struct Call {
    pub key: i64,
    pub at: Option<i64>,
    pub model: (Option<String>, Option<String>),
    pub recorded: atoms::Figures,
    pub value: Option<ListValue>,
    pub plan: PlanMember,
    pub attribution: Option<attribution::Attribution>,
}

#[derive(Clone, Copy)]
struct HourState {
    summary_clean: bool,
    value_current: bool,
}

pub(crate) struct Valuer<'a> {
    conn: &'a Connection,
    book: PlanBook,
    states: BTreeMap<i64, HourState>,
    weights: BTreeMap<i64, DayWeights>,
    resolver: crate::attribution::Resolver,
    cache_current: bool,
    now_ms: i64,
}

impl<'a> Valuer<'a> {
    pub(crate) fn new(conn: &'a Connection, now_ms: i64) -> Result<Self, ReportError> {
        Ok(Self {
            conn,
            book: PlanBook::load(conn)?,
            states: BTreeMap::new(),
            weights: BTreeMap::new(),
            resolver: crate::attribution::Resolver::for_runs_calls(),
            cache_current: surface::valuation_cache_current(conn)?,
            now_ms,
        })
    }

    pub(crate) fn load_hours(&mut self, from: i64, to: i64) -> Result<(), ReportError> {
        let query = format!(
            "{} AND s.hour_number BETWEEN ?1 AND ?2",
            surface::HOUR_STATES
        );
        let mut stmt = self.conn.prepare_cached(&query)?;
        let mut rows = stmt.query(params![
            from.div_euclid(HOUR_MS),
            (to - 1).div_euclid(HOUR_MS)
        ])?;
        while let Some(row) = rows.next()? {
            let summary_clean = eligible(row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?);
            self.states.insert(
                row.get(0)?,
                HourState {
                    summary_clean,
                    value_current: self.cache_current
                        && summary_clean
                        && row.get::<_, Option<bool>>(5)?.unwrap_or(false),
                },
            );
        }
        Ok(())
    }

    /// Full cached hours are usable only against the same ledger, valuation,
    /// and attribution revisions that the builder read.
    pub(crate) fn ready_hours(&mut self, from: i64, to: i64) -> Result<BTreeSet<i64>, ReportError> {
        self.load_hours(from, to)?;
        let mut stmt = self.conn.prepare_cached(&format!("SELECT r.hour_number FROM valuation_run_hour r
            JOIN valuation_hour v USING(kind,hour_number)
            JOIN summary_hour h USING(kind,hour_number)
            LEFT JOIN attribution_hour a USING(kind,hour_number)
            WHERE r.kind=0 AND r.hour_number BETWEEN ?1 AND ?2
            AND r.revision=v.revision AND r.attribution_revision=coalesce(a.revision,0)
            AND h.built_revision=h.revision AND h.format_version={FORMAT}
            AND NOT EXISTS(SELECT 1 FROM summary_dirty_hour d WHERE (d.kind,d.hour_number)=(r.kind,r.hour_number))"))?;
        let first_full = from.div_euclid(HOUR_MS) + i64::from(from.rem_euclid(HOUR_MS) != 0);
        let hours = stmt
            .query_map(params![first_full, to.div_euclid(HOUR_MS) - 1], |row| {
                row.get(0)
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(hours)
    }

    pub(crate) fn values_current(&self, hour: i64) -> bool {
        self.states
            .get(&hour)
            .is_some_and(|state| state.value_current)
    }

    pub(crate) fn ready_days(
        &self,
        from: i64,
        to: i64,
        hours: &BTreeSet<i64>,
    ) -> Result<BTreeSet<i64>, ReportError> {
        if !self.cache_current || hours.is_empty() {
            return Ok(BTreeSet::new());
        }
        let first = from.div_euclid(DAY_MS) + i64::from(from.rem_euclid(DAY_MS) != 0);
        let end = to.div_euclid(DAY_MS);
        let mut stmt = self.conn.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM valuation_run_day_dirty WHERE day=?1)
            OR EXISTS(SELECT 1 FROM rate_dirty_hour WHERE hour_number BETWEEN ?2 AND ?3)",
        )?;
        let mut result = BTreeSet::new();
        for day in first..end {
            let begin = day.checked_mul(24).ok_or(ReportError::Arithmetic)?;
            let last = begin.checked_add(23).ok_or(ReportError::Arithmetic)?;
            let eligible = self
                .states
                .range(begin..=last)
                .all(|(hour, _)| hours.contains(hour));
            if eligible
                && !stmt.query_row(params![day, begin, last], |row| row.get::<_, bool>(0))?
            {
                result.insert(day);
            }
        }
        Ok(result)
    }

    /// `filter` is internal SQL built from store IDs and validated integer bounds.
    /// Resolve attribution only for calls not owned by an execution.
    pub(crate) fn calls(
        &mut self,
        filter: &str,
        needs_attribution: impl Fn(i64) -> bool,
        mut observe: impl FnMut(Call) -> Result<(), ReportError>,
    ) -> Result<(), ReportError> {
        let stamps = attribution::stamps(self.conn, filter)?;
        let mut visit = |ledger: &Ledger,
                         event: &LedgerEvent,
                         plan,
                         mut value: Option<ListValue>| {
            if event
                .occurred_at_ms
                .and_then(|at| self.states.get(&at.div_euclid(HOUR_MS)))
                .is_some_and(|s| s.summary_clean && !s.value_current)
            {
                value = None;
            }
            let mut recorded = atoms::Figures::default();
            recorded.observe(ledger, event)?;
            let attribution = if needs_attribution(event.key) {
                Some(attribution::resolve(&mut self.resolver, self.conn, ledger, event, &stamps)?.0)
            } else {
                None
            };
            observe(Call {
                key: event.key,
                at: event.occurred_at_ms,
                model: atoms::event_model(ledger, event),
                recorded,
                value,
                plan,
                attribution,
            })
        };
        reduce_both(
            self.conn,
            filter,
            &self.book,
            &mut Cells::new(),
            None,
            Some(&mut visit),
            None,
        )?;
        Ok(())
    }

    pub(crate) fn allocation(&mut self, from: i64, to: i64) -> Result<Allocation, ReportError> {
        let fees = FeeDays::from_book(&self.book, from, to)?;
        let starts = fees
            .days
            .iter()
            .filter_map(|fee| fee.key.member.record.as_ref().map(|r| r.effective_from_ms))
            .collect::<BTreeSet<_>>();
        let mut day_weights = DayWeights::default();
        for day in fees
            .days
            .iter()
            .map(|fee| fee.key.day_start_ms)
            .collect::<BTreeSet<_>>()
        {
            if !self.weights.contains_key(&day) {
                let weights = self.day_weights(day, &starts)?;
                self.weights.insert(day, weights);
            }
            let weights = &self.weights[&day];
            day_weights.weights.0.extend(weights.weights.0.clone());
            day_weights.not_current.extend(weights.not_current.clone());
        }
        fees.allocate(&day_weights, self.now_ms)
    }

    fn day_weights(
        &mut self,
        day: i64,
        record_starts: &BTreeSet<i64>,
    ) -> Result<DayWeights, ReportError> {
        let mut result = DayWeights::default();
        let end = day.checked_add(DAY_MS).ok_or(ReportError::Arithmetic)?;
        if end > self.now_ms {
            return Ok(result);
        }
        self.load_hours(day, end)?;
        let mut dictionary = Values::new(self.conn);
        let first = day.div_euclid(HOUR_MS);
        let end = end.div_euclid(HOUR_MS);
        // Read a contiguous covered range once. Calls outside a declared plan
        // cannot contribute to its denominator.
        let mut valued = self.conn.prepare_cached(
            "SELECT hour_number,plan,plan_account,plan_record,list_numerator
             FROM valuation_cell INDEXED BY valuation_fee_weights
             WHERE kind=0 AND hour_number>=?1 AND hour_number<?2 AND plan_record IS NOT NULL",
        )?;
        let mut rows = valued.query(params![first, end])?;
        let mut records = BTreeMap::<String, PlanRecordId>::new();
        while let Some(row) = rows.next()? {
            if !self.values_current(row.get(0)?) {
                continue;
            }
            let raw: String = row.get(3)?;
            let record = if let Some(record) = records.get(&raw) {
                record.clone()
            } else {
                let record: PlanRecordId = serde_json::from_str(&raw)
                    .map_err(|_| ReportError::Integrity("invalid valuation plan record"))?;
                records.insert(raw, record.clone());
                record
            };
            result.weights.checked_add(
                DayMember {
                    day_start_ms: day,
                    member: PlanMember {
                        plan: row.get(1)?,
                        plan_account: row.get(2)?,
                        record: Some(record),
                    },
                },
                parse_exact(row.get(4)?)?,
            )?;
        }
        for (&number, state) in self.states.range(first..end) {
            let hour = Hour { kind: 0, number };
            if state.value_current {
                continue;
            }
            let cells = if state.summary_clean {
                surface::pending_cells(stored_recorded(self.conn, hour, &mut dictionary)?.0)
            } else {
                surface::live(self.conn, &hour.filter(), &self.book)?.0
            };
            for ((key, member), _) in cells {
                if member.plan == "pending" {
                    for member in surface::summary_members(&self.book, &key, hour, record_starts)? {
                        surface::add_pending(&mut result, day, &member);
                    }
                } else {
                    surface::add_pending(&mut result, day, &member);
                }
            }
        }
        Ok(result)
    }
}
