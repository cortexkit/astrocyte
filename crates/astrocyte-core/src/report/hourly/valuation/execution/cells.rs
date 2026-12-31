//! Runs reads value calls with the same reducer as Explore, but retain the
//! atom or the ungrouped call's attribution instead of Explore's dimensions.
use super::*;
use crate::{
    execution::local_id,
    report::hourly::{row_diff::Table, runs_storage},
};

pub(in crate::report::hourly) const CELLS: Table = Table {
    name: "valuation_run_cell",
    keys: &[
        "kind",
        "hour_number",
        "owner_id",
        "provider",
        "model",
        "attribution",
    ],
    values: runs_storage::CELL_COLUMNS,
    owned: "kind=?1 AND hour_number=?2",
};

pub(crate) enum Ungrouped {
    Earlier(&'static str),
    Unmanaged(String),
}

impl Ungrouped {
    pub(crate) fn classify(runner: Option<&str>, producer: String) -> Self {
        if crate::usage_origin::classify(&producer, runner)
            == crate::usage_origin::Origin::Unmanaged
        {
            Self::Unmanaged(producer)
        } else if runner == Some("thalamus") {
            Self::Earlier("recorded_before_run_data")
        } else {
            Self::Earlier("not_a_run")
        }
    }
}

#[derive(Default)]
pub(crate) struct Cell {
    pub recorded: atoms::Figures,
    pub numerator: i128,
    pub unvalued: Unvalued,
    pub base_tokens: i64,
    pub valued_calls: u64,
    pub pending: bool,
    pub weights: Vec<(PlanMember, i128)>,
}

pub(super) type Owner = (String, String);
type Model = (Option<String>, Option<String>);
pub(super) type OwnerRow = (Option<String>, Option<String>, String);
type CellKey = (Owner, Model, Option<attribution::Attribution>);

pub(super) fn owners(
    conn: &Connection,
    events: &str,
) -> Result<BTreeMap<i64, OwnerRow>, ReportError> {
    let mut stmt = conn.prepare(&format!(
        "SELECT c.event_key,c.atom,e.runner,e.producer
        FROM execution_call_atom c JOIN usage_event e USING(event_key)
        WHERE c.event_key IN ({events})"
    ))?;
    let rows = stmt.query_map([], |row| {
        Ok((row.get(0)?, (row.get(1)?, row.get(2)?, row.get(3)?)))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn owner((atom, runner, producer): OwnerRow) -> Result<(Owner, bool), ReportError> {
    if let Some(atom) = atom {
        let (runner, id) = atom
            .split_once(':')
            .ok_or(ReportError::Integrity("invalid valuation atom"))?;
        Ok(((runner.into(), id.into()), false))
    } else {
        let owner = match Ungrouped::classify(runner.as_deref(), producer) {
            Ungrouped::Earlier(reason) => ("earlier".into(), reason.into()),
            Ungrouped::Unmanaged(producer) => ("unmanaged".into(), producer),
        };
        Ok((owner, true))
    }
}

pub(super) fn owner_ids(
    tx: &Transaction<'_>,
    ids: &mut HashMap<Option<String>, i64>,
    (kind, id): &Owner,
    tuple: Option<&attribution::Attribution>,
) -> Result<(i64, i64), ReportError> {
    if let Some(tuple) = tuple {
        let owner = tx
            .prepare_cached(
                "SELECT local_id FROM execution_local_id WHERE (kind,name)=(?1,?2) AND local_id<0",
            )?
            .query_row(params![kind, id], |row| row.get(0))?;
        Ok((owner, value_id(tx, ids, &Some(encode(tuple)?))?))
    } else {
        Ok((local_id(tx, kind, id)?, 0))
    }
}

#[derive(Default)]
pub(in crate::report::hourly::valuation) struct Builder {
    cells: BTreeMap<CellKey, (Cell, BTreeMap<PlanMember, i128>)>,
    owners: BTreeMap<i64, OwnerRow>,
    resolver: crate::attribution::Resolver,
    paid: Option<paid::Sums>,
    paid_calls: paid::Calls,
}

impl Builder {
    pub(in crate::report::hourly::valuation) fn new(paid: bool) -> Self {
        Self {
            resolver: crate::attribution::Resolver::for_runs_calls(),
            paid: paid.then(paid::Sums::default),
            ..Self::default()
        }
    }

    pub(in crate::report::hourly::valuation) fn begin_chunk(
        &mut self,
        conn: &Connection,
        filter: &str,
    ) -> Result<(), ReportError> {
        self.owners = owners(
            conn,
            &format!(
            "SELECT event_key FROM usage_event INDEXED BY usage_event_summary_time WHERE {filter}"
        ),
        )?;
        if self.paid.is_some() {
            // Apply the paid conditions outside the chunk's ORDER BY.
            match paid::read_calls(
                conn,
                &format!("usage_event e WHERE e.event_key IN (
                    SELECT event_key FROM usage_event INDEXED BY usage_event_summary_time WHERE {filter})"),
                "",
                [],
            )? {
                Some((calls, _)) => self.paid_calls = calls,
                None => self.paid = None,
            }
        }
        Ok(())
    }

    pub(in crate::report::hourly::valuation) fn observe(
        &mut self,
        conn: &Connection,
        call: LoadedCall<'_>,
        stamps: &attribution::ScopeStamps,
        member: &PlanMember,
        value: Option<&ListValue>,
    ) -> Result<(), ReportError> {
        let LoadedCall { ledger, event, .. } = call;
        let (owner, ungrouped) = owner(self.owners.remove(&event.key).ok_or(
            ReportError::Integrity("valuation call has no classification"),
        )?)?;
        let tuple = if ungrouped {
            Some(attribution::resolve(&mut self.resolver, conn, ledger, event, stamps)?.0)
        } else {
            None
        };
        if let Some((sums, (payer, nanos))) =
            self.paid.as_mut().zip(self.paid_calls.remove(&event.key))
        {
            sums.record(owner.clone(), tuple.clone(), payer, nanos)?;
            if sums.len() > MAX_PUBLICATION_ROWS {
                self.paid = None;
                self.paid_calls.clear();
            }
        }
        let (cell, weights) = self
            .cells
            .entry((owner, atoms::event_model(ledger, event), tuple))
            .or_default();
        call.record(&mut cell.recorded)?;
        if let Some(value) = value {
            sum(&mut cell.numerator, value.numerator)?;
            cell.base_tokens = checked_add(cell.base_tokens, value.base_rate_tier_untested_tokens)?;
            merge_unvalued(&mut cell.unvalued, &value.unvalued)?;
            if value.unvalued.measurements == 0 {
                add_count(&mut cell.valued_calls, 1)?;
            }
        } else {
            cell.pending = true;
        }
        if member.record.is_some() && event.occurred_at_ms.is_some() {
            sum(
                weights.entry(member.clone()).or_default(),
                value.map_or(0, |value| value.numerator),
            )?;
        }
        Ok(())
    }

    pub(in crate::report::hourly::valuation) fn len(&self) -> usize {
        self.cells.len()
    }

    pub(in crate::report::hourly::valuation) fn publish(
        self,
        tx: &Transaction<'_>,
        hour: Hour,
        revision: i64,
        attribution_revision: i64,
        atom_revision: i64,
        valued: bool,
    ) -> Result<(), ReportError> {
        super::days::queue_hour(tx, hour)?;
        let owned = params![hour.kind, hour.number];
        let mut publication = runs_storage::Publication::open(tx, &CELLS, owned)?;
        let mut dictionary = HashMap::new();
        for ((key, (provider, model), tuple), (mut cell, weights)) in self.cells {
            cell.weights = weights.into_iter().collect();
            let (owner, attribution) = owner_ids(tx, &mut dictionary, &key, tuple.as_ref())?;
            let keys = [
                hour.kind,
                hour.number,
                owner,
                value_id(tx, &mut dictionary, &provider)?,
                value_id(tx, &mut dictionary, &model)?,
                attribution,
            ];
            publication.push_cell(&keys, &cell, u32::from(cell.pending))?;
        }
        publication.finish()?;
        tx.execute(
            "INSERT OR REPLACE INTO valuation_run_hour(kind,hour_number,revision,attribution_revision,atom_revision,valued)
             VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                hour.kind,
                hour.number,
                revision,
                attribution_revision,
                atom_revision,
                valued
            ],
        )?;
        if let Some(paid) = self.paid {
            paid.publish(tx, hour.number)?;
        }
        super::days::queue_hour(tx, hour)?;
        Ok(())
    }
}
