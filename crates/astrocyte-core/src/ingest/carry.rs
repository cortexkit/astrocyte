//! Rebuild intake from a stopped ledger without copying its charges or SQLite row keys.

use rusqlite::{params, Transaction};

use super::{
    load_measurements, record_event_with_intake_in_tx, stored_value_error, DeliveryPath,
    EventOwner, EventRecordOutcome, EventRecordRequest, IngestError, StepDetail,
};
use crate::{fact::ChargeBasis, media::MediaEvidence};

pub struct RecordedCall {
    pub event_id: String,
    pub request: EventRecordRequest,
    pub recorded_at_ms: i64,
    pub currency: Option<String>,
    media: Option<MediaEvidence>,
    facts: RecordedFacts,
}

pub(super) struct RecordedFacts {
    pub(super) basis: ChargeBasis,
    pub(super) effective_mode: Option<String>,
    pub(super) producer_settled_at: Option<i64>,
    pub(super) media_job_incomplete: bool,
    decision: Option<RecordedDecision>,
}

struct RecordedDecision {
    method: String,
    producer_basis: ChargeBasis,
    decided_basis: ChargeBasis,
    source: String,
    catalog_judges: Option<bool>,
}

impl RecordedFacts {
    pub(super) fn record_decision(
        &self,
        tx: &Transaction<'_>,
        event_id: &str,
    ) -> rusqlite::Result<()> {
        if let Some(decision) = &self.decision {
            tx.prepare_cached(
                "INSERT INTO charge_basis_decision(event_key,sign_in_method,producer_basis,decided_basis,source)
                 SELECT event_key,?2,?3,?4,?5 FROM usage_event WHERE event_id=?1",
            )?.execute(params![event_id, decision.method, decision.producer_basis.as_str(),
                decision.decided_basis.as_str(), decision.source])?;
            if let Some(judges) = decision.catalog_judges {
                tx.prepare_cached(
                    "INSERT INTO charge_basis_deferred(event_key,catalog_judges)
                     SELECT event_key,?2 FROM usage_event WHERE event_id=?1",
                )?
                .execute(params![event_id, judges])?;
            }
        }
        Ok(())
    }
}

fn basis(column: usize, value: &str) -> rusqlite::Result<ChargeBasis> {
    ChargeBasis::parse(value).ok_or_else(|| stored_value_error(column, "charge basis", value))
}

impl RecordedCall {
    pub fn read(source: &Transaction<'_>, key: i64) -> Result<Self, IngestError> {
        let mut call = source.prepare_cached(
            "SELECT e.event_id,e.producer,e.producer_lineage,e.producer_ref,e.prior_event_ref,
                    e.harness,e.project_root,e.session,e.run_ref,e.flow_ref,e.runner,e.work_class,
                    e.occurred_at_ms,e.emitted_at_ms,e.recorded_at_ms,e.terminal_status,
                    e.attempt_ordinal,e.vendor_request_id,e.provider,e.model,e.account_ref,
                    e.auth_selection,e.resolved_credential,e.charge_basis,e.charge_basis_mapping_version,
                    e.charge_basis_overrides,e.currency,e.media_facts,b.budget_request_id,b.agent_id,
                    b.project_id,d.finish,d.context_limit,d.message_entries,m.message_id,r.mode,
                    c.sign_in_method,c.producer_basis,c.decided_basis,c.source,q.catalog_judges,
                    t.occurred_at_ms,p.paid_credits,p.provider_paid_credits
             FROM usage_event e
             LEFT JOIN budget_event_stamp b ON b.event_id=e.event_key
             LEFT JOIN step_detail d USING(event_key)
             LEFT JOIN step_message m USING(event_key)
             LEFT JOIN event_requested_mode r USING(event_key)
             LEFT JOIN charge_basis_decision c USING(event_key)
             LEFT JOIN charge_basis_deferred q USING(event_key)
             LEFT JOIN chargeability_transition t ON t.event_key=e.event_key AND t.resolved_by='later_record'
             LEFT JOIN plan_credit p ON p.event_key=e.event_key
             WHERE e.event_key=?1",
        )?.query_row([key], |row| {
            let recorded_basis = basis(23, &row.get::<_, String>(23)?)?;
            let method: Option<String> = row.get(36)?;
            let decision = method.map(|method| {
                Ok::<_, rusqlite::Error>(RecordedDecision {
                    method,
                    producer_basis: basis(37, &row.get::<_, String>(37)?)?,
                    decided_basis: basis(38, &row.get::<_, String>(38)?)?,
                    source: row.get(39)?,
                    catalog_judges: row.get(40)?,
                })
            }).transpose()?;
            let agent_id: Option<String> = row.get(29)?;
            let project_id: Option<String> = row.get(30)?;
            Ok(Self {
                event_id: row.get(0)?,
                recorded_at_ms: row.get(14)?,
                currency: row.get(26)?,
                media: crate::media::read_facts(row, 27)?.map(|facts| MediaEvidence { facts, caller: None }),
                request: EventRecordRequest {
                    producer: row.get(1)?,
                    producer_lineage: row.get(2)?,
                    producer_ref: row.get(3)?,
                    prior_event_ref: row.get(4)?,
                    harness: row.get(5)?,
                    project_root: row.get(6)?,
                    session: row.get(7)?,
                    run_ref: row.get(8)?,
                    flow_ref: row.get(9)?,
                    runner: row.get(10)?,
                    work_class: row.get(11)?,
                    occurred_at_ms: row.get(12)?,
                    emitted_at_ms: row.get(13)?,
                    terminal_status: row.get(15)?,
                    attempt_ordinal: row.get(16)?,
                    vendor_request_id: row.get(17)?,
                    provider: row.get(18)?,
                    model: row.get(19)?,
                    account_ref: row.get(20)?,
                    auth_selection: row.get(21)?,
                    resolved_credential: row.get(22)?,
                    charge_basis: decision.as_ref().map_or(recorded_basis, |d| d.producer_basis),
                    charge_basis_mapping_version: row.get(24)?,
                    charge_basis_overrides: row.get(25)?,
                    plan_credit: crate::plan_credit::PlanCredit::read_joined(row, 42)?,
                    raw_plan_credit: None,
                    measurements: Vec::new(),
                    budget_request_id: row.get(28)?,
                    owner: (agent_id.is_some() || project_id.is_some()).then_some(EventOwner { agent_id, project_id }),
                    step_detail: StepDetail {
                        finish: row.get(31)?,
                        context_limit: row.get(32)?,
                        message_entries: row.get(33)?,
                        message_id: row.get(34)?,
                        ..StepDetail::default()
                    },
                },
                facts: RecordedFacts {
                    basis: recorded_basis,
                    effective_mode: row.get(35)?,
                    producer_settled_at: row.get(41)?,
                    media_job_incomplete: false,
                    decision,
                },
            })
        })?;
        if let Some(media) = &mut call.media {
            media.caller = crate::media::read_caller(source, key)?;
            call.facts.media_job_incomplete = source
                .prepare_cached("SELECT 1 FROM media_job_incomplete WHERE event_key=?1")?
                .exists([key])?;
        }
        call.request.measurements = load_measurements(source, &call.event_id)?;
        call.request.step_detail.estimated_measurements = source
            .prepare_cached(
                "SELECT role,unit FROM measurement_estimate WHERE event_key=?1 ORDER BY role,unit",
            )?
            .query_map([key], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        Ok(call)
    }

    pub fn record(&self, tx: &Transaction<'_>) -> Result<EventRecordOutcome, IngestError> {
        record_event_with_intake_in_tx(
            tx,
            &self.request,
            self.recorded_at_ms,
            DeliveryPath::Read,
            self.media.as_ref(),
            None,
            Some(&self.facts),
        )
    }
}
