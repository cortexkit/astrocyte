//! Runs reads value calls with the same reducer as Explore, but retain the
//! atom or the ungrouped call's attribution instead of Explore's dimensions.
use super::*;

const UNMANAGED: &[&str] = &[
    "claude-code",
    "codex",
    "opencode",
    "opencode-v2",
    "pi",
    "gemini",
    "goose",
    "omp",
    "kimi",
];

pub(crate) enum Ungrouped {
    Earlier(&'static str),
    Unmanaged(String),
}

impl Ungrouped {
    pub(crate) fn classify(runner: Option<&str>, producer: String) -> Self {
        if runner.is_none() && UNMANAGED.contains(&producer.as_str()) {
            Self::Unmanaged(producer)
        } else if runner == Some("thalamus") {
            Self::Earlier("recorded_before_run_data")
        } else {
            Self::Earlier("not_a_run")
        }
    }
}

#[derive(Default, Deserialize, Serialize)]
pub(crate) struct Cell {
    pub recorded: atoms::Figures,
    #[serde(with = "crate::report::hourly::exact")]
    pub numerator: i128,
    pub unvalued: Unvalued,
    pub base_tokens: i64,
    pub valued_calls: u64,
    pub pending: bool,
    pub weights: Vec<(PlanMember, String)>,
}

type Owner = (String, String);
type Model = (Option<String>, Option<String>);
type OwnerRow = (Option<String>, Option<String>, String);
type CellKey = (Owner, Model, Option<attribution::Attribution>);

#[derive(Default)]
pub(in crate::report::hourly::valuation) struct Builder {
    cells: BTreeMap<CellKey, (Cell, BTreeMap<PlanMember, i128>)>,
    owners: BTreeMap<i64, OwnerRow>,
    resolver: crate::attribution::Resolver,
}

impl Builder {
    pub(in crate::report::hourly::valuation) fn new() -> Self {
        Self {
            resolver: crate::attribution::Resolver::for_runs_calls(),
            ..Self::default()
        }
    }

    pub(in crate::report::hourly::valuation) fn begin_chunk(
        &mut self,
        conn: &Connection,
        filter: &str,
    ) -> Result<(), ReportError> {
        let mut stmt = conn.prepare(&format!("SELECT c.event_key,c.atom,e.runner,e.producer
            FROM execution_call_atom c JOIN usage_event e USING(event_key)
            WHERE c.event_key IN (SELECT event_key FROM usage_event INDEXED BY usage_event_summary_time WHERE {filter})"))?;
        self.owners = stmt
            .query_map([], |row| {
                Ok((row.get(0)?, (row.get(1)?, row.get(2)?, row.get(3)?)))
            })?
            .collect::<rusqlite::Result<_>>()?;
        Ok(())
    }

    pub(in crate::report::hourly::valuation) fn observe(
        &mut self,
        conn: &Connection,
        ledger: &Ledger,
        event: &LedgerEvent,
        stamps: &attribution::ScopeStamps,
        member: &PlanMember,
        value: Option<&ListValue>,
    ) -> Result<(), ReportError> {
        let (atom, runner, producer) =
            self.owners
                .remove(&event.key)
                .ok_or(ReportError::Integrity(
                    "valuation call has no classification",
                ))?;
        let (owner, tuple) = if let Some(atom) = atom {
            let (runner, id) = atom
                .split_once(':')
                .ok_or(ReportError::Integrity("invalid valuation atom"))?;
            ((runner.to_owned(), id.to_owned()), None)
        } else {
            let owner = match Ungrouped::classify(runner.as_deref(), producer) {
                Ungrouped::Earlier(reason) => ("earlier".into(), reason.into()),
                Ungrouped::Unmanaged(producer) => ("unmanaged".into(), producer),
            };
            let tuple = attribution::resolve(&mut self.resolver, conn, ledger, event, stamps)?.0;
            (owner, Some(tuple))
        };
        let (cell, weights) = self
            .cells
            .entry((owner, atoms::event_model(ledger, event), tuple))
            .or_default();
        cell.recorded.observe(ledger, event)?;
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
        tx.execute(
            "DELETE FROM valuation_run_cell WHERE kind=?1 AND hour_number=?2",
            params![hour.kind, hour.number],
        )?;
        let mut insert = tx.prepare_cached("INSERT INTO valuation_run_cell VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)")?;
        for (((kind, id), (provider, model), tuple), (mut cell, weights)) in self.cells {
            cell.weights = weights
                .into_iter()
                .map(|(key, value)| (key, value.to_string()))
                .collect();
            let usd = cell
                .recorded
                .cost
                .get("USD")
                .and_then(|amount| i64::try_from(*amount).ok());
            let other_money = cell.recorded.cost.len() != usize::from(usd.is_some());
            let weights = (!cell.weights.is_empty())
                .then(|| encode(&cell.weights))
                .transpose()?;
            insert.execute(params![
                hour.kind,
                hour.number,
                kind,
                id,
                encode(&provider)?,
                encode(&model)?,
                encode(&tuple)?,
                encode(&cell)?,
                sql_integer(cell.recorded.calls)?,
                sql_integer(cell.recorded.unpriced_measurements)?,
                sql_integer(cell.recorded.pending_measurements)?,
                sql_integer(cell.recorded.covered_by_plan_calls)?,
                sql_integer(cell.valued_calls)?,
                usd.filter(|_| !other_money),
                other_money,
                weights,
            ])?;
        }
        tx.execute(
            "INSERT OR REPLACE INTO valuation_run_hour VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                hour.kind,
                hour.number,
                revision,
                attribution_revision,
                atom_revision,
                valued
            ],
        )?;
        super::days::queue_hour(tx, hour)?;
        Ok(())
    }
}
