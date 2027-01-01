//! The typed decode step of each served operation. A handler reads its params
//! only through the function named after its operation, so the test that
//! compares a published schema with its decoder calls exactly what the handler
//! runs. Operations whose request type lives with their feed (spend limits,
//! steps, speed and the Runs watch) have this step in that module.
//!
//! A decode step refuses what the request's shape forbids. Checks that need
//! more than the request itself, or that the schema doesn't state, belong to
//! the handler.

use astrocyte_core::{
    cache_diagnostics::{CacheSessionsRequest, CacheStepsRequest},
    execution::read::{DetailRequest, ListRequest, RowsRequest},
    ingest::{
        AdjustmentRecordRequest, BasisCorrectRequest, EventRecordRequest, EventSettleRequest,
    },
    multiplier::{MultiplierPaceRequest, MultiplierRecomputeRequest},
    pricing::RepriceRequest,
    quota_history::QuotaHistoryRequest,
    reconcile::ReconcileRequest,
    report::{
        ChargeExplainRequest, LedgerCoverageRequest, ReportRequest, SubscriptionReportRequest,
        WorkClassReportRequest,
    },
    statement_import::StatementImportRequest,
    subscription::{CloseSubscriptionRequest, SetSubscriptionRequest},
    usage_origin::Origin,
};
use cortexkit_role_budget::{
    decode_verdict_ask, ReleaseRequest, VerdictAsk, WithdrawRequest, MALFORMED,
};
use cortexkit_role_llm_runner::watermark::WatermarkRequest;
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::Value;

use super::computers_member::{self, ComputersRead};

/// A refusal's code and message.
pub(crate) type Refusal = (String, String);

/// Decodes params whose refusal is `malformed`, which is every operation's but
/// the ones a contract gives another code.
pub(crate) fn typed<T: DeserializeOwned>(params: Value, label: &str) -> Result<T, Refusal> {
    typed_as(params, "malformed", label)
}

fn typed_as<T: DeserializeOwned>(params: Value, code: &str, label: &str) -> Result<T, Refusal> {
    serde_json::from_value(params)
        .map_err(|error| (code.into(), format!("{label} params: {error}")))
}

pub(super) fn verdict(params: &Value) -> Result<VerdictAsk, Refusal> {
    // The role decoder accepts the pair, but only routing can opt into strict
    // placement, and only a runner can name the run of its own step. Beside
    // routing's own `run`, the decoder already refuses `run_id` and names `run`.
    if params.get("strict_placement").is_some()
        && params.get("run_id").is_some()
        && params.get("run").is_none()
    {
        return Err((MALFORMED.into(), "strict_placement".into()));
    }
    decode_verdict_ask(params).map_err(|error| (error.code.to_owned(), error.field))
}

pub(super) fn budget_release(params: Value) -> Result<ReleaseRequest, Refusal> {
    let request: ReleaseRequest =
        budget_handle(params, "hold_id", &["ended_run_id", "nothing_sent"])?;
    request
        .validate()
        .map_err(|error| (error.code.to_owned(), error.field))?;
    Ok(request)
}

pub(super) fn budget_withdraw(params: Value) -> Result<WithdrawRequest, Refusal> {
    let request: WithdrawRequest = budget_handle(params, "request_id", &[])?;
    request
        .validate()
        .map_err(|error| (error.code.to_owned(), error.field))?;
    Ok(request)
}

/// Decodes a budget request with a required handle and an optional string. A
/// budget refusal's message is the name of the member at fault.
fn budget_handle<T: DeserializeOwned>(
    params: Value,
    member: &str,
    optional: &[&str],
) -> Result<T, Refusal> {
    let malformed = |field: &str| (MALFORMED.into(), field.to_owned());
    let members = params.as_object().ok_or_else(|| malformed("params"))?;
    if let Some(field) = members
        .keys()
        .find(|field| *field != member && !optional.contains(&field.as_str()))
    {
        return Err(malformed(field));
    }
    for field in optional {
        // The one flag here is left out when it doesn't hold, never sent as false.
        let well_formed = |value: &Value| match *field {
            "nothing_sent" => *value == Value::Bool(true),
            _ => value.is_string(),
        };
        if members.get(*field).is_some_and(|value| !well_formed(value)) {
            return Err(malformed(field));
        }
    }
    serde_json::from_value(params).map_err(|_| malformed(member))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MediaCheckRequest {
    pub(super) agent_id: String,
    pub(super) project_id: Option<String>,
}

pub(super) fn media_check(params: Value) -> Result<MediaCheckRequest, Refusal> {
    typed(params, "media check")
}

pub(super) fn report(mut params: Value) -> Result<(ComputersRead<ReportRequest>, bool), Refusal> {
    let shared = super::credit_history::take(&mut params, "malformed")?;
    let has_worker_folders = params.get("worker_folders").is_some();
    let read = computers_member::decode::<ReportRequest>(params, "malformed", "report params")
        .map_err(|error| legacy_report_refusal(error, has_worker_folders))?;
    if shared {
        super::credit_history::validate(read.computers, "malformed")?;
    }
    Ok((read, shared))
}

pub(super) fn legacy_report_refusal(mut refusal: Refusal, has_worker_folders: bool) -> Refusal {
    // Serde adds new fields to its expected-field list. Keep the published
    // refusal bytes for old requests as well as their successful replies.
    if !has_worker_folders && refusal.1.contains(": unknown field `") {
        const NEW_FIELD: &str = ", `worker_folders`";
        if refusal.1.ends_with(NEW_FIELD) {
            refusal.1.truncate(refusal.1.len() - NEW_FIELD.len());
        }
    }
    refusal
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FirstRecordedRequest {
    #[serde(default)]
    pub(super) origin: Origin,
}

pub(super) fn first_recorded(
    params: Value,
) -> Result<ComputersRead<FirstRecordedRequest>, Refusal> {
    if !params.is_object() {
        return Err((
            "malformed".into(),
            "first recorded params: expected an object".into(),
        ));
    }
    computers_member::decode(params, "malformed", "first recorded params")
}

pub(super) fn event_ingest(params: Value) -> Result<EventRecordRequest, Refusal> {
    typed(params, "event")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CorrectionIngestRequest {
    pub(super) correction_id: String,
    #[serde(flatten)]
    pub(super) adjustment: AdjustmentRecordRequest,
}

pub(super) fn correction_ingest(params: Value) -> Result<CorrectionIngestRequest, Refusal> {
    typed(params, "correction")
}

pub(super) fn chargeability_settle(params: Value) -> Result<EventSettleRequest, Refusal> {
    typed(params, "settlement")
}

pub(super) fn statement_import(params: Value) -> Result<StatementImportRequest, Refusal> {
    typed(params, "statement")
}

pub(super) fn subscription_set(params: Value) -> Result<SetSubscriptionRequest, Refusal> {
    typed(params, "subscription")
}

pub(super) fn subscription_close(params: Value) -> Result<CloseSubscriptionRequest, Refusal> {
    typed(params, "subscription close")
}

pub(super) fn subscription_report(params: Value) -> Result<SubscriptionReportRequest, Refusal> {
    typed(params, "subscription report")
}

pub(super) fn workclass_report(params: Value) -> Result<WorkClassReportRequest, Refusal> {
    typed(params, "workclass report")
}

pub(super) fn ledger_coverage(params: Value) -> Result<LedgerCoverageRequest, Refusal> {
    typed(params, "coverage")
}

pub(super) fn charge_explain(params: Value) -> Result<ChargeExplainRequest, Refusal> {
    typed(params, "charge")
}

pub(super) fn reconcile(params: Value) -> Result<ReconcileRequest, Refusal> {
    typed(params, "reconcile")
}

pub(super) fn event_reprice(params: Value) -> Result<RepriceRequest, Refusal> {
    typed(params, "reprice")
}

pub(super) fn basis_correct(params: Value) -> Result<BasisCorrectRequest, Refusal> {
    typed(params, "basis correction")
}

/// `spend.multiplier.report` params: `from_ms` and `to_ms` plus an optional
/// `view`. Omitting `view` serves the full diagnostic; when present `view` must
/// be `"table"`. An explicit `null` is refused rather than read as omitted.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MultiplierReportParams {
    pub from_ms: i64,
    pub to_ms: i64,
    #[serde(default, deserialize_with = "deserialize_multiplier_report_view")]
    pub view: MultiplierReportView,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum MultiplierReportView {
    #[default]
    Full,
    Table,
}

fn deserialize_multiplier_report_view<'de, D>(
    deserializer: D,
) -> Result<MultiplierReportView, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match String::deserialize(deserializer)?.as_str() {
        "table" => Ok(MultiplierReportView::Table),
        other => Err(serde::de::Error::custom(format!(
            "unknown multiplier report view {other:?}; only \"table\" is served"
        ))),
    }
}

pub(super) fn multiplier_report(params: Value) -> Result<MultiplierReportParams, Refusal> {
    typed(params, "multiplier report")
}

pub(super) fn multiplier_pace(params: Value) -> Result<MultiplierPaceRequest, Refusal> {
    typed(params, "multiplier pace")
}

pub(super) fn multiplier_recompute(params: Value) -> Result<MultiplierRecomputeRequest, Refusal> {
    typed(params, "multiplier recompute")
}

pub(super) fn cache_sessions(params: Value) -> Result<CacheSessionsRequest, Refusal> {
    typed(params, "cache sessions")
}

pub(super) fn cache_steps(mut params: Value) -> Result<(CacheStepsRequest, bool), Refusal> {
    let view = params
        .as_object_mut()
        .and_then(|object| object.remove("view"));
    let bars = match view {
        None => false,
        Some(view) if view.as_str() == Some("bars") => true,
        Some(_) => {
            return Err((
                "malformed".into(),
                "cache steps params: view must be bars".into(),
            ))
        }
    };
    Ok((typed(params, "cache steps")?, bars))
}

pub(super) fn quota_history(params: Value) -> Result<ComputersRead<QuotaHistoryRequest>, Refusal> {
    computers_member::decode(params, "malformed", "quota history params")
}

/// Runs list, detail and watch requests must select version 2. Another version,
/// or none, is refused before the rest of the request is read, because its
/// members have a different meaning there.
pub(crate) fn require_runs_v2(params: &Value, method_params: &str) -> Result<(), Refusal> {
    if params.get("v").and_then(Value::as_u64) == Some(2) {
        Ok(())
    } else {
        Err((
            "invalid_request".into(),
            format!("{method_params}: only v: 2 is served"),
        ))
    }
}

pub(super) fn runs_list(params: Value) -> Result<(ComputersRead<ListRequest>, bool), Refusal> {
    fleet_runs(params, "runs list v2 params")
}

pub(super) fn runs_rows(params: Value) -> Result<RowsRequest, Refusal> {
    typed_as(params, "invalid_request", "runs rows")
}

pub(super) fn runs_detail(params: Value) -> Result<(ComputersRead<DetailRequest>, bool), Refusal> {
    fleet_runs(params, "runs detail v2 params")
}

fn fleet_runs<T: DeserializeOwned>(
    mut params: Value,
    label: &str,
) -> Result<(ComputersRead<T>, bool), Refusal> {
    const CODE: &str = "invalid_request";
    require_runs_v2(&params, label)?;
    let shared = super::credit_history::take(&mut params, CODE)?;
    let read = computers_member::decode(params, CODE, label)?;
    if shared {
        super::credit_history::validate(read.computers, CODE)?;
    }
    Ok((read, shared))
}

pub(super) fn watermark(params: Value) -> Result<WatermarkRequest, Refusal> {
    typed_as(params, "invalid_params", "watermark")
}

pub(super) fn restore_here(params: Value) -> Result<(), Refusal> {
    if params.as_object().is_some_and(|object| object.is_empty()) {
        Ok(())
    } else {
        Err((
            "malformed".into(),
            "restore.here expects an empty object".into(),
        ))
    }
}
