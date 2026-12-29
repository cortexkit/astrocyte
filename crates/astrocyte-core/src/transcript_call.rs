//! Facts a transcript mapper can supply before any recording or enrichment.

use crate::app_rules::TranscriptApp;
use crate::fact::ChargeBasis;
use crate::ingest::{EventRecordRequest, MeasurementInput, StepDetail};

pub struct TranscriptCall {
    pub app: TranscriptApp,
    pub producer_ref: String,
    pub session: Option<String>,
    pub project_root: Option<String>,
    pub occurred_at_ms: Option<i64>,
    pub terminal_status: Option<String>,
    pub vendor_request_id: Option<String>,
    pub work_class: Option<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub measurements: Vec<MeasurementInput>,
    pub step_detail: StepDetail,
}

impl From<TranscriptCall> for EventRecordRequest {
    fn from(call: TranscriptCall) -> Self {
        Self {
            producer: call.app.producer().to_owned(),
            producer_lineage: call.app.producer_lineage(call.session.as_deref()),
            producer_ref: call.producer_ref,
            prior_event_ref: None,
            harness: None,
            project_root: call.project_root,
            session: call.session,
            run_ref: None,
            flow_ref: None,
            runner: None,
            work_class: call.work_class,
            occurred_at_ms: call.occurred_at_ms,
            emitted_at_ms: None,
            terminal_status: call.terminal_status,
            attempt_ordinal: None,
            vendor_request_id: call.vendor_request_id,
            provider: call.provider,
            model: call.model,
            account_ref: None,
            auth_selection: None,
            resolved_credential: None,
            plan_credit: None,
            raw_plan_credit: None,
            budget_request_id: None,
            owner: None,
            charge_basis_mapping_version: None,
            charge_basis_overrides: None,
            // A provider or model name does not identify who paid for the call.
            charge_basis: ChargeBasis::Unknown,
            measurements: call.measurements,
            step_detail: call.step_detail,
        }
    }
}
