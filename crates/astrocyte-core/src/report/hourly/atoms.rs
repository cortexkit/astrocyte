//! What was recorded for the calls of one run or turn (a runner's atom), and
//! which calls an execution's atoms have.
use super::*;
use crate::{execution::Identity, paid_extras::PaidExtrasSum};

const MEMBER_ATOMS: &str = "SELECT k.kind,k.name FROM execution_local_id owner
    CROSS JOIN execution_atom a ON a.execution_id=owner.local_id
    CROSS JOIN execution_local_id k ON k.local_id=a.atom_id WHERE (owner.kind,owner.name)=(?1,?2)";

const MODEL: [Grouping; 2] = [Grouping::Provider, Grouping::Model];
type Model = (Option<String>, Option<String>);

/// Recorded figures before valuation and fee allocation. A missing currency
/// entry means there is no recorded contribution in that currency.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Figures {
    pub calls: u64,
    pub cost: BTreeMap<String, i128>,
    pub covered_by_plan_calls: u64,
    pub unpriced_measurements: u64,
    pub pending_measurements: u64,
    pub paid_extras: Option<Box<PaidExtrasSum>>,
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
        if let Some(extras) = other.paid_extras.as_deref() {
            self.add_paid_extras(*extras)?;
        }
        for (currency, nanos) in &other.cost {
            sum(self.cost.entry(currency.clone()).or_default(), *nanos)?;
        }
        Ok(())
    }

    pub(crate) fn add_paid_extras(&mut self, extras: PaidExtrasSum) -> Result<(), ReportError> {
        self.paid_extras
            .get_or_insert_with(Default::default)
            .checked_add(extras)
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

pub(super) fn event_model(ledger: &Ledger, event: &LedgerEvent) -> Model {
    let [provider, model] = MODEL.map(|dimension| {
        ledger
            .values
            .optional_name(event.dimensions[dimension as usize])
    });
    (provider, model)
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

pub(crate) type CallTimes = BTreeMap<i64, Option<i64>>;

pub(crate) fn call_times(conn: &Connection, identity: &Identity) -> Result<CallTimes, ReportError> {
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
