//! The wire format and local readers for a computer peer's spending share.

use super::{
    closed_object, first_recorded, map_report_error, map_runs_error, operation_params_schema,
    OpResult,
};
use crate::{
    packed_share, route_reply,
    state::{now_ms, SharedState},
};
use astrocyte_core::{
    execution::read::{self, DetailRequest, ListRequest},
    fleet_runs::{self, Position},
    multiplier::fleet::{read_multiplier_hours, MultiplierHoursRequest},
    quota_history::{quota_part, QuotaHistoryRequest},
    report::{
        allowances::{
            shared::{CalendarRequest, EvidenceRequest},
            AllowancePart, Billing, UsageRequest,
        },
        fleet, ReportRequest,
    },
    usage_origin::Origin,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Map, Value};
use subc_client_rs::HandlerOutcome;

mod credit;

use credit::{
    cortexkit_origin, history_read_error, malformed_history, refuse_unmanaged_credit, wire_value,
    FigureCredit,
};
pub use credit::{decode_figure_reply, FigureReply};

pub(crate) const VERSION: u64 = 1;
pub(super) const MONTH_PATTERN: &str = "^(?!0000)[0-9]{4}-(0[1-9]|1[0-2])(?![\\s\\S])";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SharePart {
    Report,
    Quota,
    RunsList,
    RunsDetail,
    MultiplierHours,
    AllowanceUsage,
    FirstRecorded,
    AllowanceCalendar,
    AllowanceEvidence,
}

impl SharePart {
    const ALL: [Self; 9] = [
        Self::Report,
        Self::Quota,
        Self::RunsList,
        Self::RunsDetail,
        Self::MultiplierHours,
        Self::AllowanceUsage,
        Self::FirstRecorded,
        Self::AllowanceCalendar,
        Self::AllowanceEvidence,
    ];

    pub(crate) const fn tag(self) -> &'static str {
        match self {
            Self::Report => "report",
            Self::Quota => "quota",
            Self::RunsList => "runs_list",
            Self::RunsDetail => "runs_detail",
            Self::MultiplierHours => "multiplier_hours",
            Self::AllowanceUsage => "allowance_usage",
            Self::FirstRecorded => "first_recorded",
            Self::AllowanceCalendar => "allowance_calendar",
            Self::AllowanceEvidence => "allowance_evidence",
        }
    }
}

enum Request {
    Report(ReportRequest, i64, FigureCredit, bool),
    Quota(QuotaHistoryRequest),
    RunsList {
        request: ListRequest,
        now_ms: i64,
        position: Option<Position>,
        first_revision: Option<i64>,
        figures_only: bool,
        credit: FigureCredit,
    },
    RunsDetail(DetailRequest, i64, FigureCredit),
    MultiplierHours(MultiplierHoursRequest),
    AllowanceUsage(UsageRequest),
    FirstRecorded(FirstRecordedRequest),
    AllowanceCalendar(CalendarRequest),
    AllowanceEvidence(EvidenceRequest),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FirstRecordedRequest {
    origin: Origin,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct FirstRecordedPart {
    pub(crate) origin: Origin,
    // Null means there is no dated call; a missing field is not an answer.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub(crate) first_recorded_ms: Option<i64>,
}

type Refusal = (String, String);
type ShareResult = Result<Value, ShareError>;

enum ShareError {
    Refusal(Refusal),
    Oversize(route_reply::OversizeRead),
}

impl From<Refusal> for ShareError {
    fn from(refusal: Refusal) -> Self {
        Self::Refusal(refusal)
    }
}

/// A history plan or calendar exceeded its bounds, independently of reply bytes.
pub fn credit_history_too_large() -> Refusal {
    (
        "credit_history_too_large".into(),
        "The monthly credit history is too large to combine.".into(),
    )
}

fn malformed(message: impl std::fmt::Display) -> Refusal {
    ("malformed".into(), format!("share read params: {message}"))
}

fn unsupported(message: impl std::fmt::Display) -> Refusal {
    (
        "malformed".into(),
        format!("share_part_unsupported: {message}"),
    )
}

fn decode_members<T: DeserializeOwned>(members: Map<String, Value>) -> Result<T, Refusal> {
    serde_json::from_value(Value::Object(members)).map_err(malformed)
}

fn decode_member<T: DeserializeOwned>(
    members: &mut Map<String, Value>,
    name: &str,
) -> Result<Option<T>, Refusal> {
    members
        .remove(name)
        .map(|value| {
            serde_json::from_value(value).map_err(|error| malformed(format!("{name}: {error}")))
        })
        .transpose()
}

/// The free part of each key's days, as the asking computer worked it out.
fn billing(part: Option<Value>) -> Result<Billing, Refusal> {
    let Some(part) = part else {
        return Ok(Billing::default());
    };
    let part: AllowancePart =
        serde_json::from_value(part).map_err(|error| malformed(format!("allowance: {error}")))?;
    Billing::from_part(part).map_err(malformed)
}

fn valuation_clock(members: &mut Map<String, Value>) -> Result<i64, Refusal> {
    decode_member(members, "now_ms")?.ok_or_else(|| malformed("missing now_ms"))
}

fn decode(params: Value) -> Result<Request, Refusal> {
    let Value::Object(mut members) = params else {
        return Err(malformed("expected an object"));
    };
    match members.remove("v") {
        Some(v) if v.as_u64() == Some(VERSION) => (),
        Some(v) if v.is_i64() || v.is_u64() => {
            return Err(unsupported(format!("unknown version {v}")))
        }
        _ => return Err(malformed("v must be an integer")),
    }
    let tag: String =
        decode_member(&mut members, "part")?.ok_or_else(|| malformed("missing part"))?;
    let part = SharePart::ALL
        .into_iter()
        .find(|part| part.tag() == tag)
        .ok_or_else(|| unsupported("unknown part"))?;
    if members.contains_key("credit_history") {
        return Err(malformed("credit_history is not a share member"));
    }

    // Refuse an older share before interpreting any of its population-dependent
    // fields. Not with `unsupported`: the asker is the older one here, and it
    // would tell the person that this computer needs an update.
    match part {
        SharePart::Report
            if members
                .get("where")
                .and_then(|filters| filters.get("origin"))
                .is_none() =>
        {
            return Err(malformed("report requires where.origin"));
        }
        SharePart::AllowanceUsage if !members.contains_key("origin") => {
            return Err(malformed("allowance_usage requires origin"));
        }
        _ => {}
    }

    // The local decoders already close every object and keep null entries in
    // filters for unknown dimension values. Only top-level members are stricter
    // here: optional members on the share wire must be omitted, not null.
    if let Some((name, _)) = members.iter().find(|(name, value)| {
        value.is_null() && !(part == SharePart::Report && name.as_str() == "allowance")
    }) {
        return Err(malformed(format!("{name} must not be null")));
    }
    match part {
        SharePart::Report => {
            let now = valuation_clock(&mut members)?;
            let allowance = members.remove("allowance");
            let conflicts = members.remove("credit_conflicts");
            let has_worker_folders = members.contains_key("worker_folders");
            let packed = match members.remove("pack") {
                None => false,
                Some(pack) if has_worker_folders && pack == packed_share::ZSTD => true,
                Some(_) => return Err(malformed("pack must be zstd and requires worker_folders")),
            };
            let request: ReportRequest = decode_members(members)
                .map_err(|error| super::decode::legacy_report_refusal(error, has_worker_folders))?;
            let origin = request.origin().map_err(map_report_error)?;
            if origin == Origin::Unmanaged {
                refuse_unmanaged_credit(&allowance, &conflicts)?;
            }
            if allowance == Some(Value::Null) {
                return Err(malformed("allowance must not be null"));
            }
            Ok(Request::Report(
                request,
                now,
                FigureCredit::decode(allowance, conflicts)?,
                packed,
            ))
        }
        SharePart::Quota => Ok(Request::Quota(decode_members(members)?)),
        SharePart::RunsList => {
            let now_ms = valuation_clock(&mut members)?;
            let credit = FigureCredit::take(&mut members)?;
            let position = decode_member(&mut members, "position")?;
            let first_revision = decode_member(&mut members, "first_revision")?;
            let figures_only = match decode_member(&mut members, "figures_only")? {
                None => false,
                Some(true) => true,
                Some(false) => return Err(malformed("omit figures_only or set it to true")),
            };
            if members.contains_key("after") {
                return Err(malformed("runs_list uses position, not after"));
            }
            members.insert("v".into(), json!(2));
            Ok(Request::RunsList {
                request: decode_members(members)?,
                now_ms,
                position,
                first_revision,
                figures_only,
                credit,
            })
        }
        SharePart::RunsDetail => {
            let now = valuation_clock(&mut members)?;
            let credit = FigureCredit::take(&mut members)?;
            members.insert("v".into(), json!(2));
            let request: DetailRequest = decode_members(members)?;
            if request.from_ms.is_some() != request.to_ms.is_some() {
                return Err(map_runs_error(astrocyte_core::runs::Error::Refusal(
                    "invalid_range",
                )));
            }
            if request
                .limit
                .is_some_and(|limit| !(1..=200).contains(&limit))
            {
                return Err(map_runs_error(astrocyte_core::runs::Error::Refusal(
                    "invalid_request",
                )));
            }
            Ok(Request::RunsDetail(request, now, credit))
        }
        SharePart::MultiplierHours => {
            let request: MultiplierHoursRequest = decode_members(members)?;
            if request
                .interval_end_ms
                .saturating_sub(request.interval_start_ms)
                > 25 * 3_600_000
            {
                return Err(malformed("multiplier hours cover at most one day"));
            }
            Ok(Request::MultiplierHours(request))
        }
        SharePart::AllowanceUsage => {
            cortexkit_origin(&mut members, part.tag())?;
            let request: UsageRequest = decode_members(members)?;
            request.validate().map_err(malformed)?;
            Ok(Request::AllowanceUsage(request))
        }
        SharePart::AllowanceCalendar => {
            cortexkit_origin(&mut members, part.tag())?;
            let request =
                CalendarRequest::decode(Value::Object(members)).map_err(malformed_history)?;
            Ok(Request::AllowanceCalendar(request))
        }
        SharePart::AllowanceEvidence => {
            cortexkit_origin(&mut members, part.tag())?;
            let request = EvidenceRequest::decode(
                Value::Object(members),
                subc_protocol::MAX_DELIVERED_FRAME_LEN,
            )
            .map_err(malformed_history)?;
            Ok(Request::AllowanceEvidence(request))
        }
        SharePart::FirstRecorded => Ok(Request::FirstRecorded(decode_members(members)?)),
    }
}

/// Encode the flat members of one outbound part. The caller supplies only the
/// part's members, not the share version or tag.
pub fn encode(part: SharePart, members: Value) -> OpResult {
    let Value::Object(mut members) = members else {
        return Err(malformed("expected an object"));
    };
    if members.contains_key("v") || members.contains_key("part") {
        return Err(malformed("the encoder supplies v and part"));
    }
    members.insert("v".into(), json!(VERSION));
    members.insert("part".into(), json!(part.tag()));
    let params = Value::Object(members);
    decode(params.clone())?;
    Ok(params)
}

/// In-process share for a locally owned run. There is no frame to send.
pub fn dispatch_share_read(state: &SharedState, params: Value) -> OpResult {
    match read_share(state, params, false) {
        Ok(result) => Ok(result),
        Err(ShareError::Refusal(refusal)) => Err(refusal),
        Err(ShareError::Oversize(_)) => unreachable!("in-process shares have no frame limit"),
    }
}

/// Route admission calls this handler only for a computer peer.
pub fn dispatch_routed(state: &SharedState, params: Value) -> HandlerOutcome {
    let result = match read_share(state, params, true) {
        Ok(result) => Ok(result),
        Err(ShareError::Refusal(refusal)) => Err(refusal),
        // The new share envelopes have no top-level rows array.
        Err(ShareError::Oversize(oversize)) => return oversize.into_outcome(None),
    };
    route_reply::from_dispatch(super::OP_SHARE_READ, result)
}

fn read_share(state: &SharedState, params: Value, routed: bool) -> ShareResult {
    match decode(params)? {
        Request::Report(request, now, credit, packed) => {
            let part = if let Some(conflicts) = credit.conflicts {
                let (figures, credit_hits) = state.with_read_op(|conn| {
                    fleet::read_billed_part_with_hits(
                        conn,
                        &request,
                        now,
                        &credit.billing,
                        &conflicts,
                    )
                    .map_err(map_report_error)
                })?;
                wire_value(
                    FigureReply {
                        figures,
                        credit_hits,
                        row_hits: None,
                    },
                    routed && !packed,
                )?
            } else {
                value(state.with_read_op(|conn| {
                    fleet::read_billed_part(conn, &request, now, &credit.billing)
                        .map_err(map_report_error)
                })?)?
            };
            if packed {
                let part = packed_share::pack(&part).map_err(encoding_refusal)?;
                if routed {
                    if let Some(oversize) =
                        route_reply::preflight_read_reply(&part).map_err(encoding_refusal)?
                    {
                        return Err(ShareError::Oversize(oversize));
                    }
                }
                return Ok(part);
            }
            Ok(part)
        }
        Request::FirstRecorded(request) => Ok(value(FirstRecordedPart {
            origin: request.origin,
            first_recorded_ms: first_recorded::local(state, request.origin)?,
        })?),
        Request::AllowanceUsage(request) => {
            let part =
                state.with_read_op(|conn| request.read_part(conn).map_err(map_report_error))?;
            Ok(value(part)?)
        }
        Request::AllowanceCalendar(request) => {
            let part =
                state.with_read_op(|conn| request.read_part(conn).map_err(history_read_error))?;
            wire_value(part, routed)
        }
        Request::AllowanceEvidence(request) => {
            let evidence =
                state.with_read_op(|conn| request.read(conn).map_err(history_read_error))?;
            wire_value(evidence.part(), routed)
        }
        Request::Quota(request) => {
            let part = state.with_read_op(|conn| {
                quota_part(conn, &request).map_err(|error| (error.code().into(), error.message()))
            })?;
            Ok(value(part)?)
        }
        Request::RunsList {
            request,
            now_ms: now,
            position,
            first_revision,
            figures_only,
            credit,
        } => {
            let status = crate::run_status::snapshot(state, now_ms(), tokio::time::Instant::now());
            let computer = local_computer(state)?;
            let limit = usize::try_from(request.limit.unwrap_or(50)).map_err(|_| {
                map_runs_error(astrocyte_core::runs::Error::Refusal("invalid_request"))
            })?;
            let read = fleet_runs::Read {
                computer: &computer,
                position: position.as_ref(),
                first_revision,
                figures_only,
                limit,
            };
            if let Some(conflicts) = credit.conflicts {
                let (figures, credit_hits, row_hits) = state.with_read_op(|conn| {
                    read::runs_part_with_hits(
                        conn,
                        &request,
                        Some(&computer),
                        status,
                        now,
                        read,
                        &credit.billing,
                        &conflicts,
                    )
                    .map_err(map_runs_error)
                })?;
                return wire_value(
                    FigureReply {
                        figures,
                        credit_hits,
                        row_hits: Some(row_hits),
                    },
                    routed,
                );
            }
            let part = state.with_read_op(|conn| {
                read::runs_part(
                    conn,
                    &request,
                    Some(&computer),
                    status,
                    now,
                    read,
                    &credit.billing,
                )
                .map_err(map_runs_error)
            })?;
            Ok(value(part)?)
        }
        Request::RunsDetail(request, now, credit) => {
            let reply = runs_detail_figures(
                state,
                &request,
                now,
                &credit.billing,
                credit.conflicts.as_ref(),
            )?;
            if credit.conflicts.is_some() {
                wire_value(reply, routed)
            } else {
                Ok(value(reply.figures)?)
            }
        }
        Request::MultiplierHours(request) => {
            let part = state.with_read_op(|conn| {
                let caught_up_at_ms = caught_up_at(conn)?;
                read_multiplier_hours(conn, &request, caught_up_at_ms)
                    .map_err(|error| (error.code().into(), error.message()))
            })?;
            Ok(value(part)?)
        }
    }
}

/// A fleet reader can call this for a local run without encoding its daily
/// credit fractions or disputed key-months for transport.
pub(crate) fn runs_detail_figures(
    state: &SharedState,
    request: &DetailRequest,
    now: i64,
    billing: &Billing,
    conflicts: Option<&astrocyte_core::report::allowances::shared::CreditConflicts>,
) -> Result<FigureReply<read::DetailReply<fleet_runs::FleetRow>>, Refusal> {
    let computer = local_computer(state)?;
    if request.key.computer != computer {
        return Err(map_runs_error(astrocyte_core::runs::Error::Refusal(
            "not_found",
        )));
    }
    let status = crate::run_status::snapshot(state, now_ms(), tokio::time::Instant::now());
    let (figures, credit_hits) = state.with_read_op(|conn| {
        match conflicts {
            Some(conflicts) => read::shared_detail_with_hits(
                conn,
                request,
                Some(&computer),
                status,
                now,
                billing,
                conflicts,
            ),
            None => read::shared_detail(conn, request, Some(&computer), status, now, billing)
                .map(|figures| (figures, Vec::new())),
        }
        .map_err(map_runs_error)
    })?;
    Ok(FigureReply {
        figures,
        credit_hits,
        row_hits: None,
    })
}

fn local_computer(state: &SharedState) -> Result<String, Refusal> {
    state
        .attested_computer()
        .ok_or_else(|| ("internal".into(), "daemon machine ID unavailable".into()))
}

fn value(part: impl Serialize) -> OpResult {
    serde_json::to_value(part).map_err(encoding_refusal)
}

fn encoding_refusal(error: serde_json::Error) -> Refusal {
    (
        "internal".into(),
        format!("cannot encode spending share: {error}"),
    )
}

fn caught_up_at(conn: &rusqlite::Connection) -> Result<i64, Refusal> {
    // Compute the latest interval end that would not count any source as stale.
    // If even one source has known backlog or has never succeeded, absence of
    // a slice cannot prove zero calls. A source with unknown backlog can only
    // prove coverage through its explicit cutoff and its last successful read.
    conn.query_row(
        "SELECT COALESCE(MIN(CASE
            WHEN last_success_ms IS NULL OR pending_known > 0 THEN ?1
            WHEN pending_unknown != 0 THEN MIN(last_success_ms, COALESCE(multiplier_covered_through_ms, ?1))
            ELSE last_success_ms END), ?2)
         FROM source_runtime",
        [i64::MIN, now_ms()],
        |row| row.get(0),
    ).map_err(|error| ("internal".into(), error.to_string()))
}

pub(super) fn params_schema() -> Value {
    let integer = json!({"type":"integer", "minimum": i64::MIN, "maximum": i64::MAX});
    let string = json!({"type":"string"});
    let allowance = closed_object(
        &["time_zone", "fractions"],
        json!({
            "time_zone":string,
            "fractions":{"type":"object","additionalProperties":{"type":"object","additionalProperties":{
                "type":"array","minItems":2,"maxItems":2,"items":string
            }}}
        }),
    );
    let report = origin_and_allowance_schema(operation_params_schema(super::OP_REPORT), &allowance);
    let mut report = part_schema(&report, SharePart::Report, &integer);
    report["properties"]["pack"] = json!({"enum":[packed_share::ZSTD]});
    report["allOf"]
        .as_array_mut()
        .expect("report has conditional fields")
        .push(json!({"not":{"required":["pack"],"not":{"required":["worker_folders"]}}}));
    let quota = operation_params_schema(super::OP_QUOTA_HISTORY);
    let mut runs = operation_params_schema(super::OP_RUNS_LIST);
    runs.as_object_mut().unwrap().remove("allOf");
    let mut detail = operation_params_schema(super::OP_RUNS_DETAIL);
    for form in detail["oneOf"].as_array_mut().unwrap() {
        form["properties"]["allowance"] = allowance.clone();
    }
    let mut list = part_schema(&runs, SharePart::RunsList, &integer);
    list["properties"].as_object_mut().unwrap().remove("after");
    list["properties"]["position"] = closed_object(
        &["sort_start_ms", "kind", "id", "computer"],
        json!({"sort_start_ms":integer,"kind":string,"id":string,"computer":string}),
    );
    list["properties"]["first_revision"] = integer.clone();
    list["properties"]["allowance"] = allowance;
    list["properties"]["figures_only"] = json!({"enum":[true]});

    json!({"type":"object", "oneOf":[
        report,
        part_schema(&quota, SharePart::Quota, &integer),
        list,
        part_schema(&detail["oneOf"][0], SharePart::RunsDetail, &integer),
        part_schema(&detail["oneOf"][1], SharePart::RunsDetail, &integer),
        part_schema(&detail["oneOf"][2], SharePart::RunsDetail, &integer),
        part_schema(&detail["oneOf"][3], SharePart::RunsDetail, &integer),
        part_schema(&closed_object(&["provider","interval_start_ms","interval_end_ms","snapshot_at_ms"], json!({
            "provider": string,
            "interval_start_ms": integer,
            "interval_end_ms": integer,
            "snapshot_at_ms": integer,
            "cuts_ms": {"type":"array","items": integer}
        })), SharePart::MultiplierHours, &integer),
        part_schema(&closed_object(&["keys","time_zone","from_ms","to_ms","origin"], json!({
            "time_zone":string, "from_ms":integer, "to_ms":integer,
            "origin":{"enum":["cortexkit"]},
            "keys":{"type":"array","minItems":1,"maxItems":64,"items":closed_object(&["credential","unit"], json!({"credential":string,"unit":string}))}
        })), SharePart::AllowanceUsage, &integer),
        part_schema(&closed_object(&["origin"], json!({
            "origin": first_recorded::origin_schema()
        })), SharePart::FirstRecorded, &integer),
        part_schema(&credit::calendar_schema(), SharePart::AllowanceCalendar, &integer),
        part_schema(&credit::evidence_schema(), SharePart::AllowanceEvidence, &integer),
    ]})
}

fn origin_and_allowance_schema(mut shape: Value, allowance: &Value) -> Value {
    shape["properties"]["allowance"] = allowance.clone();
    shape["required"]
        .as_array_mut()
        .unwrap()
        .push(json!("where"));
    shape["properties"]["where"]["required"] = json!(["origin"]);
    shape["not"] = json!({
        "required":["where","allowance"],
        "properties":{"where":{"required":["origin"],
            "properties":{"origin":{"enum":[["unmanaged"]]}}}}
    });
    shape["allOf"] = json!([{"not":{
        "required":["where","credit_conflicts"],
        "properties":{"where":{"required":["origin"],
            "properties":{"origin":{"enum":[["unmanaged"]]}}}}
    }}]);
    shape
}

fn part_schema(public: &Value, part: SharePart, integer: &Value) -> Value {
    let mut shape = public.clone();
    let required = shape["required"].as_array_mut().unwrap();
    required.retain(|name| name != "v" && name != "credit_history");
    required.extend([json!("v"), json!("part")]);
    if matches!(
        part,
        SharePart::Report | SharePart::RunsList | SharePart::RunsDetail
    ) {
        required.push(json!("now_ms"));
        shape["properties"]["now_ms"] = integer.clone();
        shape["properties"]["credit_conflicts"] = credit::conflicts_schema();
    }
    let properties = shape["properties"].as_object_mut().unwrap();
    properties.remove("computers");
    properties.remove("credit_history");
    properties.insert("v".into(), json!({"enum":[VERSION]}));
    properties.insert("part".into(), json!({"enum":[part.tag()]}));
    for property in properties.values_mut() {
        if let Some(types) = property["type"].as_array() {
            property["type"] = types.iter().find(|ty| *ty != "null").unwrap().clone();
        }
    }
    shape
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ops, route_reply, state::test_state};
    use astrocyte_core::{
        execution, rate_era,
        run_event::{record_run_event, Kind, RunEvent, Runner},
    };
    use serde::Deserialize;
    use sha2::{Digest, Sha256};

    mod origin;
    mod packing;
    mod shared_credit;

    const COMPUTER: &str = "00000000000000000000000000000001";
    const OTHER: &str = "00000000000000000000000000000002";
    const HOUR: i64 = 3_600_000;
    const RUN: &str = "fixture-run";
    const DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/test-vectors/share-read-v1");
    const CASES: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/share-read-v1/cases.json"
    ));
    const SCHEMA: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/share-read-v1/schema.json"
    ));
    const SUMS: &str = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/share-read-v1/SHA256SUMS"
    ));

    fn key(computer: &str) -> Value {
        json!({"computer":computer,"kind":"run","id":{"runner":"broca","run_id":RUN}})
    }

    fn fixture() -> SharedState {
        let state = test_state();
        state.identify_budget_computer(Some(COMPUTER.parse().unwrap()));
        assert!(state.catalog_client().is_none());
        state
    }

    #[derive(Deserialize)]
    struct Case {
        name: String,
        valid: bool,
        #[serde(default)]
        unsupported: bool,
        params: Value,
    }

    fn published_schema() -> Value {
        ops::operation_schemas()["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|operation| operation["name"] == ops::OP_SHARE_READ)
            .unwrap()["params"]
            .clone()
    }

    fn without_patterns(value: &mut Value) {
        match value {
            Value::Object(members) => {
                members.remove("pattern");
                members.values_mut().for_each(without_patterns);
            }
            Value::Array(items) => items.iter_mut().for_each(without_patterns),
            _ => {}
        }
    }

    fn original_share_schema() -> Value {
        // Compare the published vectors to the original five-part schema.
        // Separate tests cover origin, allowances, worker folders, packing, new parts
        // and the summary view of usage.runs.detail.
        // The pattern on run keys only states what their decoder always refused.
        let mut schema = published_schema();
        without_patterns(&mut schema);
        let parts = schema["oneOf"].as_array_mut().unwrap();
        parts.retain(|part| {
            let tag = &part["properties"]["part"]["enum"][0];
            tag != "allowance_usage"
                && tag != "allowance_calendar"
                && tag != "allowance_evidence"
                && tag != "first_recorded"
                && part["properties"].get("view").is_none()
        });
        for part in parts {
            let properties = part["properties"].as_object_mut().unwrap();
            properties.remove("allowance");
            properties.remove("credit_conflicts");
            properties.remove("worker_folders");
            properties.remove("pack");
            if part["properties"]["part"]["enum"][0] == "report" {
                part.as_object_mut().unwrap().remove("not");
                part.as_object_mut().unwrap().remove("allOf");
                part["required"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|name| name != "where");
                let filters = part["properties"]["where"].as_object_mut().unwrap();
                filters.remove("required");
                filters.remove("properties");
            }
        }
        schema
    }

    #[test]
    fn share_schema_artifact_and_vector_checksums_match() {
        assert_eq!(
            serde_json::from_str::<Value>(SCHEMA).unwrap(),
            original_share_schema()
        );
        let sums = [("cases.json", CASES), ("schema.json", SCHEMA)]
            .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)));
        assert_eq!(SUMS, sums.concat());
    }

    #[test]
    fn vectors_use_the_client_encoder_server_decoder_and_published_schema() {
        let cases: Vec<Case> = serde_json::from_str(CASES).unwrap();
        let schema = published_schema();
        let state = fixture();
        for case in cases {
            let legacy_report = matches!(case.name.as_str(), "report" | "report-null-bound");
            let valid = case.valid && !legacy_report;
            assert_eq!(
                ops::tests::schema_accepts(&schema, &case.params).is_ok(),
                valid,
                "{}",
                case.name
            );
            assert_eq!(decode(case.params.clone()).is_ok(), valid, "{}", case.name);
            if case.params["v"] == VERSION {
                if let Some(part) = SharePart::ALL
                    .into_iter()
                    .find(|part| case.params["part"] == part.tag())
                {
                    let mut members = case.params.as_object().unwrap().clone();
                    members.remove("part");
                    members.remove("v");
                    let encoded = encode(part, Value::Object(members));
                    if valid {
                        assert_eq!(encoded.unwrap(), case.params, "{}", case.name);
                    } else {
                        assert_eq!(encoded.unwrap_err().0, "malformed", "{}", case.name);
                    }
                }
            }
            if valid {
                let mut unrelated = case.params;
                unrelated["computers"] = json!("this");
                assert!(
                    ops::tests::schema_accepts(&schema, &unrelated).is_err(),
                    "{}",
                    case.name
                );
                assert_eq!(
                    dispatch_share_read(&state, unrelated).unwrap_err().0,
                    "malformed",
                    "{}",
                    case.name
                );
            } else {
                let (code, message) = dispatch_share_read(&state, case.params).unwrap_err();
                assert_eq!(code, "malformed", "{}", case.name);
                if legacy_report {
                    assert_eq!(message, "share read params: report requires where.origin");
                } else {
                    assert_eq!(
                        message.starts_with("share_part_unsupported"),
                        case.unsupported,
                        "{}",
                        case.name
                    );
                }
            }
        }
    }

    #[test]
    fn spend_report_date_is_optional_on_an_explicit_origin_share_read_request() {
        let request = json!({"v":1,"part":"report","now_ms":400,"grouping":["model"],
            "grain":"day","timezone":"UTC","where":{"model":[null,"sample"],"origin":["cortexkit"]}});
        let state = fixture();
        let old = dispatch_share_read(&state, request.clone()).unwrap();
        assert!(old.get("first_recorded_ms").is_none());
        let part: fleet::ReportPart = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(serde_json::to_value(part).unwrap(), old);
        state.with_conn(|conn| {
            conn.execute("INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms)
                VALUES ('early','fixture','early','unknown',-1,300)", []).unwrap();
            Ok(())
        }).unwrap();
        let new = dispatch_share_read(&state, request).unwrap();
        assert_eq!(new["first_recorded_ms"], -1);
        let part: fleet::ReportPart = serde_json::from_value(new.clone()).unwrap();
        assert_eq!(serde_json::to_value(part).unwrap(), new);
    }

    #[test]
    fn allowance_share_schema_and_handler_enforce_bounds() {
        let schema = published_schema();
        let state = fixture();
        let valid = json!({"v":1,"part":"allowance_usage","keys":[{"credential":"fixture","unit":"usd"}],
            "time_zone":"UTC","from_ms":0,"to_ms":31*24*HOUR,"origin":"cortexkit"});
        assert!(ops::tests::schema_accepts(&schema, &valid).is_ok());
        assert_eq!(
            dispatch_share_read(&state, valid.clone()).unwrap(),
            json!({"fixture":[]})
        );
        for (member, value) in [
            ("time_zone", json!("not/a/zone")),
            ("to_ms", json!(31 * 24 * HOUR + 1)),
            ("to_ms", json!(455 * 24 * HOUR)),
            ("keys", json!([])),
            (
                "keys",
                json!(vec![json!({"credential":"fixture","unit":"usd"}); 65]),
            ),
            (
                "keys",
                json!([{"credential":"fixture","unit":"request"},{"credential":"fixture","unit":"usd"}]),
            ),
        ] {
            let mut invalid = valid.clone();
            invalid[member] = value;
            assert_eq!(
                dispatch_share_read(&state, invalid).unwrap_err().0,
                "malformed"
            );
        }
        for (mut request, known) in [
            (
                json!({"v":1,"part":"report","now_ms":1,"grouping":[],"grain":"day","timezone":"UTC","where":{"origin":["cortexkit"]}}),
                true,
            ),
            (
                json!({"v":1,"part":"runs_list","now_ms":1,"from_ms":0,"to_ms":1}),
                true,
            ),
            (
                json!({"v":1,"part":"runs_detail","now_ms":1,"key":key(COMPUTER)}),
                false,
            ),
            (
                json!({"v":1,"part":"runs_detail","now_ms":1,"key":key(COMPUTER),"from_ms":0,"to_ms":1}),
                false,
            ),
        ] {
            request["allowance"] =
                json!({"time_zone":"UTC","fractions":{"fixture":{"1970-01-01":["1","2"]}}});
            assert!(ops::tests::schema_accepts(&schema, &request).is_ok());
            let answer = dispatch_share_read(&state, request.clone());
            assert_eq!(
                answer.err().map(|(code, _)| code),
                (!known).then(|| "not_found".into())
            );
            request["allowance"]["fractions"]["fixture"]["1970-01-01"] = json!(["2", "1"]);
            assert_eq!(
                dispatch_share_read(&state, request).unwrap_err().0,
                "malformed"
            );
        }
    }

    #[test]
    #[ignore = "regenerates the share request schema artifact"]
    fn write_share_schema_artifact() {
        std::fs::write(
            format!("{DIR}/schema.json"),
            format!(
                "{}\n",
                serde_json::to_string_pretty(&original_share_schema()).unwrap()
            ),
        )
        .unwrap();
    }

    #[test]
    fn ordinary_dispatch_cannot_serve_a_share_even_with_valid_params() {
        let state = fixture();
        for params in [
            json!({"v":1,"part":"quota","from_ms":0,"to_ms":300,"grain":"hour"}),
            Value::Null,
        ] {
            assert_eq!(
                ops::dispatch(&state, ops::OP_SHARE_READ, params)
                    .unwrap_err()
                    .0,
                "not_permitted"
            );
        }
        assert!(!ops::FLOW_OPERATION_NAMES.contains(&ops::OP_SHARE_READ));
    }

    fn seed_call_and_run(state: &SharedState) {
        state.ordered_write(|tx| {
            let history = serde_json::from_value(json!({
                "source":"fixture", "provider_id":"anthropic", "model_id":"sample-model", "fact_prefix":"rate.",
                "eras":[], "served_by_key":{"rate.input":[{"from_ms":0,"until_ms":null,"state":"value",
                    "value":{"state":"priced","units":575000,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}}}]}
            })).unwrap();
            let fetched = rate_era::fetched(history, "anthropic", "sample-model", None).unwrap();
            rate_era::publish(tx, &fetched, 1).unwrap();
            record_run_event(tx, &RunEvent {
                event_key: "fixture-start", runner: Runner::Broca {run_id:RUN, session:Some("fixture-session")},
                kind: Kind::Started, session_ref: "fixture-session", epoch: None, seq: None,
                at_ms: 20, terminal: None, error_class: None, body: b"fixture-start",
            }, "fixture-start", 400).unwrap();
            let request = serde_json::from_value(json!({
                "producer":"broca","producer_ref":"fixture-call","provider":"anthropic","model":"sample-model",
                "account_ref":"fixture-account","session":"fixture-session","run_ref":RUN,"occurred_at_ms":70,
                "charge_basis":"subscription_included","measurements":[{"role":"input","unit":"token","kind":"billed",
                "source":"fixture","quantity_units":1,"quantity_exponent":0}]
            })).unwrap();
            astrocyte_core::ingest::record_event_in_tx(tx, &request, 400, astrocyte_core::ingest::DeliveryPath::Read).unwrap();
            execution::drain_batch(tx)?;
            Ok(((), true))
        }).unwrap();
    }

    #[test]
    fn local_report_and_runs_parts_keep_exact_values_and_detail_agrees_with_list() {
        let state = fixture();
        seed_call_and_run(&state);
        let report = dispatch_share_read(
            &state,
            json!({"v":1,"part":"report","now_ms":400,
            "grouping":["model"],"grain":"day","timezone":"UTC","where":{"origin":["cortexkit"]}}),
        )
        .unwrap();
        assert_eq!(report["rows"][0]["model"], "sample-model");
        assert_eq!(report["rows"][0]["list_value"]["numerator"], "575000");

        let request = json!({"v":1,"part":"runs_list","now_ms":400,"from_ms":0,"to_ms":300});
        let list = dispatch_share_read(&state, request.clone()).unwrap();
        assert_eq!(list["rows"][0]["key"], key(COMPUTER));
        assert_eq!(
            list["rows"][0]["range"]["list_value"]["numerator"],
            "575000"
        );
        let output: fleet_runs::RunsPart = serde_json::from_value(list.clone()).unwrap();
        let row = value(output.rows.into_iter().next().unwrap().render().unwrap()).unwrap();
        let detail = dispatch_share_read(
            &state,
            json!({"v":1,"part":"runs_detail","now_ms":400,
            "from_ms":0,"to_ms":300,"key":key(COMPUTER)}),
        )
        .unwrap();
        for period in ["range", "whole"] {
            assert_eq!(
                detail["row"][period]["list_value"],
                row[period]["list_value"]
            );
            assert_eq!(detail["row"][period]["list_value"]["nanos"], 1);
            assert!(detail["row"][period].get("deduced").is_none());
            assert!(detail["row"][period].get("fee_share").is_none());
            assert!(detail["row"]["models"][0][period].get("deduced").is_none());
            assert!(detail["row"]["models"][0][period]
                .get("fee_share")
                .is_none());
        }
        assert_eq!(detail["items"].as_array().unwrap().len(), 1);
        assert!(detail.get("revision").is_none());
        let refusal = dispatch_share_read(
            &state,
            json!({"v":1,"part":"runs_detail","now_ms":400,
            "key":key(OTHER)}),
        )
        .unwrap_err();
        assert_eq!(refusal.0, "not_found");

        let mut exhausted = request;
        exhausted["figures_only"] = json!(true);
        exhausted["first_revision"] = list["revision"].clone();
        let figures = dispatch_share_read(&state, exhausted).unwrap();
        assert_eq!(figures["rows"], json!([]));
        assert_eq!(figures["totals"], list["totals"]);
        assert!(figures.get("next").is_none());
    }

    #[test]
    fn local_quota_and_multiplier_read_without_clients_even_with_subset_windows() {
        let state = fixture();
        seed_call_and_run(&state);
        state.with_conn(|conn| {
            conn.execute_batch("UPDATE source_runtime SET last_success_ms=4000000,pending_known=0,pending_unknown=0;
                INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,model_scope,api_provider,resets_at)
                VALUES ('claude','fixture-account','Fable',100000000,12,10080,'subset','anthropic','1970-02-01T00:00:00Z'),
                       ('codex','other','primary',4000000000000,1,300,'all','openai','1970-02-01T00:00:00Z');
                INSERT INTO source_runtime(source_key,source_module,desired_generation,last_success_ms,pending_known,pending_unknown,multiplier_covered_through_ms)
                VALUES ('fixture','broca',0,4000000,0,1,3600000);")
                .map_err(|error| error.to_string())
        }).unwrap();
        let quota = dispatch_share_read(
            &state,
            json!({"v":1,"part":"quota","from_ms":0,"to_ms":300,"grain":"hour"}),
        )
        .unwrap();
        assert_eq!(quota["data_through_ms"], 4_000_000);
        assert_eq!(quota["windows"].as_array().unwrap().len(), 1);
        assert_eq!(quota["windows"][0]["last_accepted_ms"], 100);

        let request = json!({"v":1,"part":"multiplier_hours","provider":"claude","interval_start_ms":0,
            "interval_end_ms":HOUR,"snapshot_at_ms":HOUR+100,"cuts_ms":[50,100]});
        let hours = dispatch_share_read(&state, request.clone()).unwrap();
        assert_eq!(hours["caught_up_at_ms"], HOUR);
        assert_eq!(hours["slices"].as_array().unwrap().len(), 1);
        let slice = &hours["slices"][0];
        assert_eq!(slice["state"], "clean");
        assert_eq!(slice["account"], "fixture-account");
        assert_eq!(slice["start_ms"], 50);
        assert_eq!(slice["end_ms"], 100);
        assert_eq!(
            slice["usage"]["by_producer"]["broca"]["numerator"],
            "575000"
        );
        assert_eq!(slice["fee"]["by_producer"]["broca"]["numerator"], "575000");

        state
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE source_runtime SET lineage='fixture',consumed_ordinal=10,high_water_ordinal=11,
                        pending_known=1,pending_unknown=0 WHERE source_key='fixture'",
                    [],
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        let hours = dispatch_share_read(&state, request).unwrap();
        assert_eq!(hours["caught_up_at_ms"], i64::MIN);
    }

    #[test]
    fn fleet_multiplier_hours_refuses_more_than_25_hours() {
        let state = fixture();
        let request = json!({"v":1,"part":"multiplier_hours","provider":"claude","interval_start_ms":0,
            "interval_end_ms":26 * HOUR,"snapshot_at_ms":26 * HOUR});
        assert_eq!(
            dispatch_share_read(&state, request.clone()).unwrap_err(),
            malformed("multiplier hours cover at most one day")
        );
        let mut allowed = request;
        allowed["interval_end_ms"] = json!(25 * HOUR);
        assert_eq!(
            dispatch_share_read(&state, allowed).unwrap()["slices"],
            json!([])
        );
    }

    #[test]
    fn routed_share_reply_over_one_frame_is_refused_not_truncated() {
        use subc_client_rs::HandlerOutcome;
        let method = ops::OP_SHARE_READ;
        let result = json!({"rows":[{"model":"x".repeat(subc_protocol::MAX_DELIVERED_FRAME_LEN)}]});
        let outcome = route_reply::finish(method, route_reply::from_dispatch(method, Ok(result)));
        let HandlerOutcome::ErrorWithDetail { code, detail, .. } = outcome else {
            panic!("a share reply exceeding the delivered frame must be refused");
        };
        assert_eq!(code, "reply_too_large");
        assert_eq!(detail["rows"], 1);
    }
}
