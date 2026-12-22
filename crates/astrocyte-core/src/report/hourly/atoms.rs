//! Recorded execution figures. Cells belong to runner atoms, not their current owners.
use super::{row_diff::Table, *};
use crate::execution::{local_id, Identity};
use rusqlite::types::Value;

const MEMBER_ATOMS: &str = "SELECT k.kind,k.name FROM execution_local_id owner
    CROSS JOIN execution_atom a ON a.execution_id=owner.local_id
    CROSS JOIN execution_local_id k ON k.local_id=a.atom_id WHERE (owner.kind,owner.name)=(?1,?2)";

const MODEL: [Grouping; 2] = [Grouping::Provider, Grouping::Model];
type Model = (Option<String>, Option<String>);
pub(super) type Cells = BTreeMap<(String, Model), Figures>;

/// Recorded figures before valuation and fee allocation. A missing currency
/// entry means there is no recorded contribution in that currency.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Figures {
    pub calls: u64,
    pub cost: BTreeMap<String, i128>,
    pub covered_by_plan_calls: u64,
    pub unpriced_measurements: u64,
    pub pending_measurements: u64,
    pub(super) quantities: Quantities,
}

impl Figures {
    pub fn tokens(&self) -> Result<ReportTokens, ReportError> {
        Ok(self.quantities.render()?.tokens)
    }

    pub fn merge(&mut self, other: &Self) -> Result<(), ReportError> {
        add_count(&mut self.calls, other.calls)?;
        add_count(&mut self.covered_by_plan_calls, other.covered_by_plan_calls)?;
        add_count(&mut self.unpriced_measurements, other.unpriced_measurements)?;
        add_count(&mut self.pending_measurements, other.pending_measurements)?;
        self.quantities.merge(&other.quantities)?;
        for (currency, nanos) in &other.cost {
            sum(self.cost.entry(currency.clone()).or_default(), *nanos)?;
        }
        Ok(())
    }

    pub(super) fn observe(
        &mut self,
        ledger: &Ledger,
        event: &LedgerEvent,
    ) -> Result<(), ReportError> {
        add_count(&mut self.calls, 1)?;
        if event.charge_basis == ChargeBasis::SubscriptionIncluded
            && event.is_fully_priced()
            && event.covered_measurements > 0
        {
            add_count(&mut self.covered_by_plan_calls, 1)?;
        }
        for (_, count) in &event.declined {
            add_count(&mut self.unpriced_measurements, *count)?;
        }
        add_count(
            &mut self.pending_measurements,
            u64::from(
                event
                    .measurements
                    .checked_sub(event.examined)
                    .ok_or(ReportError::Arithmetic)?,
            ),
        )?;
        for (role, unit, quantity, unknown) in event.quantities.observations() {
            if unit == "token" || unit.starts_with("token_cache_") {
                self.quantities.observe(role, unit, quantity, unknown)?;
            }
        }
        if let Some(currency) = event.currency {
            if event.priced_measurements > 0 || event.adjustment_nanos != 0 {
                sum(
                    self.cost
                        .entry(ledger.values.name(currency).into())
                        .or_default(),
                    i128::from(event.report_total()?),
                )?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FigureSet {
    pub total: Figures,
    pub models: BTreeMap<Model, Figures>,
}

impl FigureSet {
    fn merge(&mut self, model: Model, figures: &Figures) -> Result<(), ReportError> {
        self.total.merge(figures)?;
        self.models.entry(model).or_default().merge(figures)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecordedFigures {
    pub whole: FigureSet,
    pub range: Option<FigureSet>,
}

pub(super) fn event_model(ledger: &Ledger, event: &LedgerEvent) -> Model {
    let [provider, model] = MODEL.map(|dimension| {
        ledger
            .values
            .optional_name(event.dimensions[dimension as usize])
    });
    (provider, model)
}

// Binding a JSON array keeps the ledger reducer's event and child seeks
// bounded by the selected event keys without SQLite's parameter-count limit.
fn selected_ledger(conn: &Connection, keys: impl Serialize) -> Result<Ledger, ReportError> {
    load_scoped_ledger_bound(
        conn,
        &MODEL,
        Some("event_key IN (SELECT value FROM json_each(?1))"),
        &[Value::Text(encode(&keys)?)],
        true,
    )
}

fn observe(conn: &Connection, filter: &str, cells: &mut Cells) -> Result<(), ReportError> {
    let mut statement = conn.prepare(&format!("SELECT event_key,atom FROM execution_call_atom
        WHERE event_key IN (SELECT event_key FROM usage_event INDEXED BY usage_event_summary_time WHERE {filter})"))?;
    let mut atoms = BTreeMap::new();
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        if let Some(atom) = row.get::<_, Option<String>>(1)? {
            atoms.insert(row.get::<_, i64>(0)?, atom);
        }
    }
    if !atoms.is_empty() {
        let ledger = selected_ledger(conn, atoms.keys().copied().collect::<Vec<_>>())?;
        for event in &ledger.events {
            let atom = atoms
                .remove(&event.key)
                .ok_or(ReportError::Integrity("summary call atom absent"))?;
            cells
                .entry((atom, event_model(&ledger, event)))
                .or_default()
                .observe(&ledger, event)?;
        }
    }
    Ok(())
}

pub(super) const CELLS: Table = Table {
    name: "summary_atom_cell",
    keys: &["kind", "hour_number", "atom_id", "provider", "model"],
    values: runs_storage::RECORDED_COLUMNS,
    owned: "kind=?1 AND hour_number=?2",
};

fn replace(tx: &Transaction<'_>, hour: Hour, cells: &Cells) -> Result<(), ReportError> {
    let owned = params![hour.kind, hour.number];
    let mut publication = runs_storage::Publication::open(tx, &CELLS, owned)?;
    let mut dictionary = HashMap::new();
    for ((atom, (provider, model)), figures) in cells {
        let (runner, name) = atom
            .split_once(':')
            .ok_or(ReportError::Integrity("invalid summary atom"))?;
        let keys = [
            hour.kind,
            hour.number,
            local_id(tx, runner, name)?,
            value_id(tx, &mut dictionary, provider)?,
            value_id(tx, &mut dictionary, model)?,
        ];
        publication.push_recorded(&keys, figures)?;
    }
    publication.finish()
}

struct Build {
    hour: Hour,
    revision: i64,
    after: Option<i64>,
    cells: Cells,
}

/// Reduces one ledger page per snapshot and publishes at most one hour per writer transaction.
#[derive(Default)]
pub struct AtomMaintenance {
    pending: Option<Build>,
    after: Option<Hour>,
}

impl AtomMaintenance {
    pub fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    pub fn read_chunk(&mut self, conn: &Connection) -> Result<bool, ReportError> {
        self.read_chunk_deferring_current_hour(conn, None)
    }

    /// Between full ticks, finish in-progress work and pick up closed or
    /// undated hours, but don't start another build of the hour still taking calls.
    pub fn read_chunk_deferring_current_hour(
        &mut self,
        conn: &Connection,
        defer_current_at_ms: Option<i64>,
    ) -> Result<bool, ReportError> {
        let defer_hour = defer_current_at_ms.map(|now| now.div_euclid(HOUR_MS));
        let mut build = if let Some(build) = self.pending.take() {
            build
        } else {
            let next = |after: Option<Hour>| {
                conn.query_row(
                    "SELECT d.kind,d.hour_number,h.revision FROM summary_atom_dirty_hour d
                     CROSS JOIN summary_atom_hour h USING(kind,hour_number)
                     WHERE (?1 IS NULL OR (d.kind,d.hour_number)>(?1,?2))
                       AND (?3 IS NULL OR (d.kind,d.hour_number)<>(0,?3))
                     ORDER BY d.kind,d.hour_number LIMIT 1",
                    params![after.map(|h| h.kind), after.map(|h| h.number), defer_hour],
                    |row| {
                        Ok((
                            Hour {
                                kind: row.get(0)?,
                                number: row.get(1)?,
                            },
                            row.get(2)?,
                        ))
                    },
                )
                .optional()
            };
            let picked = match next(self.after)? {
                None if self.after.is_some() => next(None)?,
                picked => picked,
            };
            let Some((hour, revision)) = picked else {
                return Ok(false);
            };
            self.after = Some(hour);
            Build {
                hour,
                revision,
                after: None,
                cells: Cells::new(),
            }
        };
        let last = conn.query_row(&page_end_sql(build.hour, build.after), [], |row| row.get(0))?;
        if let Some(last) = last {
            observe(
                conn,
                &chunk_filter(build.hour, build.after, last),
                &mut build.cells,
            )?;
            if build.cells.len() > MAX_PUBLICATION_ROWS {
                // Readers reduce oversized hours from ledger calls. The cursor
                // lets maintenance try later hours before returning to this one.
                return Ok(false);
            }
        }
        build.after = last;
        self.pending = Some(build);
        Ok(last.is_none())
    }

    pub fn publish(&mut self, tx: &Transaction<'_>) -> Result<bool, ReportError> {
        let Some(build) = self.pending.take().filter(|build| build.after.is_none()) else {
            return Ok(false);
        };
        let key = params![build.hour.kind, build.hour.number, build.revision];
        if tx.execute(
            "UPDATE summary_atom_hour SET built_revision=revision
             WHERE (kind,hour_number,revision)=(?1,?2,?3) AND built_revision IS NOT revision",
            key,
        )? == 0
        {
            return Ok(false);
        }
        replace(tx, build.hour, &build.cells)?;
        tx.execute(
            "DELETE FROM summary_atom_dirty_hour WHERE (kind,hour_number)=(?1,?2)",
            params![build.hour.kind, build.hour.number],
        )?;
        Ok(true)
    }
}

fn bounds(number: i64) -> (i128, i128) {
    let start = i128::from(number) * i128::from(HOUR_MS);
    (start, start + i128::from(HOUR_MS))
}

fn in_full_hour(range: (i64, i64), hour: Hour) -> bool {
    let (start, end) = bounds(hour.number);
    hour.kind == 0 && start >= i128::from(range.0) && end <= i128::from(range.1)
}

fn partial_hours((from, to): (i64, i64)) -> Result<Vec<(i64, i64)>, ReportError> {
    let mut partials = Vec::new();
    for number in BTreeSet::from([from.div_euclid(HOUR_MS), (to - 1).div_euclid(HOUR_MS)]) {
        if !in_full_hour((from, to), Hour { kind: 0, number }) {
            let (start, end) = bounds(number);
            partials.push((
                i64::try_from(start.max(i128::from(from))).map_err(|_| ReportError::Calendar)?,
                i64::try_from(end.min(i128::from(to))).map_err(|_| ReportError::Calendar)?,
            ));
        }
    }
    Ok(partials)
}

pub(super) const CURRENT: &str = "h.built_revision IS h.revision
    AND NOT EXISTS (SELECT 1 FROM summary_atom_dirty_hour d
                    WHERE (d.kind,d.hour_number)=(h.kind,h.hour_number))";

fn add_cached(
    conn: &Connection,
    atom: &str,
    range: Option<(i64, i64)>,
    figures: &mut RecordedFigures,
) -> Result<(), ReportError> {
    let (runner, name) = atom
        .split_once(':')
        .ok_or(ReportError::Integrity("invalid summary atom"))?;
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT c.kind,c.hour_number,p.value,m.value,{}
         FROM execution_local_id k
           CROSS JOIN summary_atom_cell c INDEXED BY summary_atom_cell_atom ON c.atom_id=k.local_id
           CROSS JOIN summary_atom_hour h ON (h.kind,h.hour_number)=(c.kind,c.hour_number)
           CROSS JOIN summary_value p ON p.value_id=c.provider
           CROSS JOIN summary_value m ON m.value_id=c.model
          WHERE (k.kind,k.name)=(?1,?2) AND {CURRENT}",
        runs_storage::RECORDED
    ))?;
    let mut rows = stmt.query(params![runner, name])?;
    while let Some(row) = rows.next()? {
        let hour = Hour {
            kind: row.get(0)?,
            number: row.get(1)?,
        };
        let model = (row.get(2)?, row.get(3)?);
        let cell = runs_storage::read_recorded(conn, row, 4)?;
        if let Some(target) = figures
            .range
            .as_mut()
            .filter(|_| range.is_some_and(|r| in_full_hour(r, hour)))
        {
            target.merge(model.clone(), &cell)?;
        }
        figures.whole.merge(model, &cell)?;
    }
    Ok(())
}

// Select by the owning runner's handle index before checking hour currentness.
// The shared atom view then rejects conflicting claims and lets several
// matching payer records reduce to the same event key.
fn live_keys(
    conn: &Connection,
    runner: &str,
    handle: &str,
    atom: &str,
    clean_partial: Option<(i64, i64)>,
) -> Result<BTreeSet<i64>, ReportError> {
    let candidates = atom_candidates(runner);
    let current_hour = format!(
        "EXISTS (SELECT 1 FROM summary_atom_hour h
        WHERE (h.kind,h.hour_number)=(e.occurred_at_ms IS NULL,
              coalesce(e.occurred_at_ms/3600000-(e.occurred_at_ms%3600000<0),0)) AND {CURRENT})"
    );
    let mut values = vec![Value::Text(handle.into()), Value::Text(atom.into())];
    let filter = match clean_partial {
        Some((from, to)) => {
            values.extend([Value::Integer(from), Value::Integer(to)]);
            format!("e.occurred_at_ms>=?3 AND e.occurred_at_ms<?4 AND {current_hour}")
        }
        None => format!("NOT {current_hour}"),
    };
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT event_key FROM execution_call_atom
        WHERE event_key IN (SELECT e.event_key {candidates} AND {filter}) AND atom=?2"
    ))?;
    let mapped = stmt.query_map(rusqlite::params_from_iter(values), |row| row.get(0))?;
    Ok(mapped.collect::<rusqlite::Result<_>>()?)
}

fn atom_candidates(runner: &str) -> &'static str {
    if runner == "broca" {
        "FROM usage_event e INDEXED BY usage_event_run_time WHERE e.run_ref=?1"
    } else {
        "FROM thalamus_payer_run_link l INDEXED BY thalamus_payer_run_link_turn
         CROSS JOIN thalamus_payer_call_identity i ON i.attempt_id=l.attempt_id
         CROSS JOIN usage_event e ON e.event_id=i.event_id AND e.runner='thalamus'
         WHERE l.turn_id=?1"
    }
}

pub(crate) fn call_times(
    conn: &Connection,
    identity: &Identity,
) -> Result<BTreeMap<i64, Option<i64>>, ReportError> {
    let (kind, id) = identity.storage_parts();
    let mut stmt = conn.prepare_cached(MEMBER_ATOMS)?;
    let mut members = stmt.query(params![kind, id])?;
    let mut result = BTreeMap::new();
    while let Some(member) = members.next()? {
        let runner = required_text_column(member, 0)?;
        let handle = required_text_column(member, 1)?;
        let candidates = atom_candidates(runner);
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT event_key,occurred_at_ms FROM execution_call_atom
            WHERE event_key IN (SELECT e.event_key {candidates}) AND atom=?2"
        ))?;
        let mut rows = stmt.query(params![handle, format!("{runner}:{handle}")])?;
        while let Some(row) = rows.next()? {
            result.insert(row.get(0)?, row.get(1)?);
        }
    }
    Ok(result)
}

/// Sum the execution's currently owned atoms against the caller's read snapshot.
/// `range` is half-open and dated only; `whole` includes undated calls and calls
/// after the execution ended. A retired or memberless execution owns no cells.
pub fn figures(
    conn: &Connection,
    identity: &Identity,
    range: Option<(i64, i64)>,
) -> Result<RecordedFigures, ReportError> {
    if range.is_some_and(|(from, to)| from >= to) {
        return Err(ReportError::Refused(ReportRefusal::InvalidRange));
    }
    let partials = range.map(partial_hours).transpose()?.unwrap_or_default();
    let mut result = RecordedFigures {
        range: range.map(|_| FigureSet::default()),
        ..Default::default()
    };
    let has_unclean: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM summary_atom_dirty_hour)
         OR EXISTS(SELECT 1 FROM summary_atom_hour WHERE built_revision IS NOT revision)",
        [],
        |row| row.get(0),
    )?;
    let (kind, id) = identity.storage_parts();
    let mut stmt = conn.prepare_cached(MEMBER_ATOMS)?;
    let mut members = stmt.query(params![kind, id])?;
    while let Some(member) = members.next()? {
        let runner = required_text_column(member, 0)?;
        let handle = required_text_column(member, 1)?;
        let atom = format!("{runner}:{handle}");
        add_cached(conn, &atom, range, &mut result)?;
        if has_unclean {
            let keys = live_keys(conn, runner, handle, &atom, None)?;
            if !keys.is_empty() {
                let ledger = selected_ledger(conn, keys)?;
                for event in &ledger.events {
                    let model = event_model(&ledger, event);
                    let mut cell = Figures::default();
                    cell.observe(&ledger, event)?;
                    if let Some(target) = result.range.as_mut().filter(|_| {
                        range
                            .zip(event.occurred_at_ms)
                            .is_some_and(|((from, to), at)| (from..to).contains(&at))
                    }) {
                        target.merge(model.clone(), &cell)?;
                    }
                    result.whole.merge(model, &cell)?;
                }
            }
        }
        if let Some(target) = &mut result.range {
            for &partial in &partials {
                let keys = live_keys(conn, runner, handle, &atom, Some(partial))?;
                if !keys.is_empty() {
                    let ledger = selected_ledger(conn, keys)?;
                    for event in &ledger.events {
                        let mut cell = Figures::default();
                        cell.observe(&ledger, event)?;
                        target.merge(event_model(&ledger, event), &cell)?;
                    }
                }
            }
        }
    }
    Ok(result)
}
