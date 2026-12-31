//! Exact call valuation for execution ownership, which is not an Explore grouping.
use super::{
    fees::{Allocation, DayMember, DayWeights, FeeDays, DAY_MS},
    surface::{
        self,
        attribution_report::{read_hours, spans, HourStatus},
    },
    *,
};
use crate::report::hourly::atoms;

pub(crate) mod cells;
pub(crate) mod days;
pub(super) mod maintenance;
mod paid;

pub(crate) struct Call {
    pub key: i64,
    pub at: Option<i64>,
    pub model: (Option<String>, Option<String>),
    pub recorded: atoms::Figures,
    // Attribution can exclude a call after the ledger has read its evidence.
    pub(crate) credit_fault: Option<PaidExtraError>,
    pub value: Option<ListValue>,
    pub plan: PlanMember,
    pub attribution: Option<attribution::Attribution>,
}

#[derive(Clone, Copy)]
struct HourState {
    summary_clean: bool,
    value_current: bool,
}

const RUN_REVISIONS_CURRENT: &str = "r.revision=v.revision
    AND r.attribution_revision=coalesce(a.revision,0) AND r.atom_revision=coalesce(h.revision,0)
    AND (v.kind<>0 OR NOT EXISTS(SELECT 1 FROM rate_dirty_hour d WHERE d.hour_number=v.hour_number))
    AND NOT EXISTS(SELECT 1 FROM valuation_run_dirty_hour q
                    WHERE (q.kind,q.hour_number)=(v.kind,v.hour_number))";

// The primary key is in the fee index too. Its first part is the summary key,
// which identifies outside calls in cells built before they lost fee weights.
// Selecting the separate summary_key column would read the full table instead.
pub(crate) const DAY_WEIGHT_ROWS: &str = "SELECT hour_number,plan_record,list_numerator,cell_key
    FROM valuation_cell
    WHERE kind=0 AND hour_number>=?1 AND hour_number<?2
      AND plan_record IS NOT NULL AND list_numerator<>'0'";

pub(crate) struct Valuer<'a> {
    conn: &'a Connection,
    book: PlanBook,
    explore_hours: BTreeMap<i64, HourState>,
    run_hours: BTreeMap<i64, Option<bool>>,
    paid_hours: BTreeSet<i64>,
    weights: BTreeMap<i64, DayWeights>,
    resolver: crate::attribution::Resolver,
    cache: surface::CacheState,
    pub(crate) now_ms: i64,
}

impl<'a> Valuer<'a> {
    pub(crate) fn new(conn: &'a Connection, now_ms: i64) -> Result<Self, ReportError> {
        Ok(Self {
            conn,
            book: PlanBook::load(conn)?,
            explore_hours: BTreeMap::new(),
            run_hours: BTreeMap::new(),
            paid_hours: BTreeSet::new(),
            weights: BTreeMap::new(),
            resolver: crate::attribution::Resolver::for_runs_calls(),
            cache: surface::valuation_cache_state(conn)?,
            now_ms,
        })
    }

    // The exact fallback and plan-fee denominators retain Explore's treatment
    // of pending rate history. These marks do not gate cached Runs cells.
    fn load_explore_hours(&mut self, from: i64, to: i64) -> Result<Vec<HourStatus>, ReportError> {
        let hours = read_hours(
            self.conn,
            &self.cache,
            Some([from.div_euclid(HOUR_MS), (to - 1).div_euclid(HOUR_MS)]),
        )?;
        for hour in &hours {
            self.explore_hours.insert(
                hour.hour.number,
                HourState {
                    summary_clean: hour.clean,
                    value_current: hour.value_current(),
                },
            );
        }
        Ok(hours)
    }

    /// Full cached hours are usable only against the same ledger, valuation,
    /// and attribution revisions that the builder read.
    pub(crate) fn ready_hours(&mut self, from: i64, to: i64) -> Result<BTreeSet<i64>, ReportError> {
        self.load_explore_hours(from, to)?;
        let paid = "r.paid_built";
        #[cfg(test)]
        let paid = if crate::report::hourly::runs_storage::paid_schema(self.conn)? {
            paid
        } else {
            "0"
        };
        let mut stmt = self.conn.prepare_cached(&format!(
            "SELECT v.hour_number,
            CASE WHEN {RUN_REVISIONS_CURRENT} THEN r.valued END, {paid}
            FROM valuation_hour v
            LEFT JOIN valuation_run_hour r USING(kind,hour_number)
            LEFT JOIN summary_atom_hour h USING(kind,hour_number)
            LEFT JOIN attribution_hour a USING(kind,hour_number)
            WHERE v.kind=0 AND v.hour_number BETWEEN ?1 AND ?2"
        ))?;
        let first_full = from.div_euclid(HOUR_MS) + i64::from(from.rem_euclid(HOUR_MS) != 0);
        let last_full = to.div_euclid(HOUR_MS) - 1;
        let mut rows = stmt.query(params![first_full, last_full])?;
        let mut hours = BTreeSet::new();
        while let Some(row) = rows.next()? {
            let hour = row.get(0)?;
            let valued: Option<bool> = row.get(1)?;
            self.run_hours.insert(hour, valued);
            if valued.is_some() {
                hours.insert(hour);
                if row.get::<_, Option<bool>>(2)?.unwrap_or(false) {
                    self.paid_hours.insert(hour);
                }
            }
        }
        Ok(hours)
    }

    pub(crate) fn paid_hours(&self) -> &BTreeSet<i64> {
        &self.paid_hours
    }

    pub(crate) fn values_current(&self, hour: i64) -> bool {
        self.cache.current
            && self
                .run_hours
                .get(&hour)
                .copied()
                .flatten()
                .unwrap_or(false)
    }

    pub(crate) fn ready_days(
        &self,
        from: i64,
        to: i64,
        hours: &BTreeSet<i64>,
    ) -> Result<BTreeSet<i64>, ReportError> {
        if !self.cache.current || hours.is_empty() {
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
                .run_hours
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
        paid_extras: bool,
        needs_attribution: impl Fn(i64) -> bool,
        mut observe: impl FnMut(Call) -> Result<(), ReportError>,
    ) -> Result<(), ReportError> {
        let stamps = attribution::stamps(self.conn, filter)?;
        let mut visit = |call: LoadedCall<'_>, plan, mut value: Option<ListValue>| {
            let LoadedCall { ledger, event, .. } = call;
            if event
                .occurred_at_ms
                .and_then(|at| self.explore_hours.get(&at.div_euclid(HOUR_MS)))
                .is_some_and(|s| s.summary_clean && !s.value_current)
            {
                value = None;
            }
            let mut recorded = atoms::Figures::default();
            call.record(&mut recorded)?;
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
                credit_fault: call
                    .credit
                    .and_then(|credit| credit.as_ref().err())
                    .copied(),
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
            Reduction {
                visit: Some(&mut visit),
                paid_extras: if paid_extras {
                    CreditRead::Selected
                } else {
                    CreditRead::None
                },
                ..Default::default()
            },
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
        let hours = self.load_explore_hours(day, end)?;
        if let Some(weights) = spans::day_weights(self.conn, (day, end), &hours)? {
            return Ok(weights);
        }
        let mut dictionary = Values::new(self.conn);
        let first = day.div_euclid(HOUR_MS);
        let end = end.div_euclid(HOUR_MS);
        // Read a contiguous covered range once. Calls outside a declared plan
        // cannot contribute to its denominator.
        let mut valued = self.conn.prepare_cached(DAY_WEIGHT_ROWS)?;
        let mut rows = valued.query(params![first, end])?;
        let mut records = BTreeMap::<String, PlanRecordId>::new();
        while let Some(row) = rows.next()? {
            if !self
                .explore_hours
                .get(&row.get(0)?)
                .is_some_and(|state| state.value_current)
            {
                continue;
            }
            let (key, _): (Key, serde::de::IgnoredAny) = serde_json::from_str(
                row.get_ref(3)?
                    .as_str()
                    .map_err(|_| ReportError::Integrity("invalid valuation cell key"))?,
            )
            .map_err(|_| ReportError::Integrity("invalid valuation cell key"))?;
            if key_origin(&key) == Origin::Unmanaged {
                continue;
            }
            let raw: String = row.get(1)?;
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
                    member: record.into_member(),
                },
                parse_exact(row.get(2)?)?,
            )?;
        }
        for (&number, state) in self.explore_hours.range(first..end) {
            let hour = Hour { kind: 0, number };
            if state.value_current {
                continue;
            }
            let cells = if state.summary_clean {
                surface::pending_cells(stored_recorded(self.conn, hour, &mut dictionary)?.0)?
            } else {
                surface::live(self.conn, &hour.filter(), &self.book, false)?.0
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
