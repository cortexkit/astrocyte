//! The versioned ManagementSurface served by `ck-astrocyte`.
//!
//! The operation list is deliberately kept beside dispatch and the manifest
//! consumes the same list. This makes an accidental operation addition visible
//! as a source change instead of allowing two independently maintained counts.

use astrocyte_core::report::ReportError;
#[cfg(test)]
#[path = "../tests/support/analytics_vectors.rs"]
mod analytics_vectors;
pub(crate) mod computers_member;
mod credit_history;
pub(crate) mod decode;
mod first_recorded;
mod overview;
#[doc(hidden)]
pub mod share_read;
pub use share_read::dispatch_share_read;

use computers_member::Computers;
use cortexkit_role_budget::{Limits, ReleaseReply, Verdict, WithdrawReply, MAX_NANOS};
use cortexkit_role_llm_runner::watermark::{WatermarkReply, NOT_A_READ_SOURCE, WATERMARK_GET};
use serde_json::{json, Value};
use subc_protocol::Principal;

use crate::refresher::opencode_thalamus_source;
use crate::state::{now_ms, CallDelivery, SharedState};

pub const OP_VERDICT: &str = "budget.verdict";
pub const OP_BUDGET_RELEASE: &str = "budget.release";
pub const OP_BUDGET_WITHDRAW: &str = "budget.withdraw";
pub const OP_LIMITS_STATUS: &str = "spend.limits.status";
pub const OP_ALLOWANCE_LEFT: &str = "allowance.left";
pub const OP_LIMITS_MEDIA_CHECK: &str = "spend.limits.media_check";
pub const OP_LIMITS_EVENTS: &str = "spend.limits.events";
pub const OP_LIMITS_SUBSCRIBE: &str = "spend.limits.subscribe";
const _: () = assert!(same_str(OP_VERDICT, cortexkit_role_budget::VERDICT));
const _: () = assert!(same_str(OP_BUDGET_RELEASE, cortexkit_role_budget::RELEASE));
const _: () = assert!(same_str(
    OP_BUDGET_WITHDRAW,
    cortexkit_role_budget::WITHDRAW
));

pub fn is_budget_operation(name: &str) -> bool {
    matches!(name, OP_VERDICT | OP_BUDGET_RELEASE | OP_BUDGET_WITHDRAW)
}

pub fn is_spend_limits_read(name: &str) -> bool {
    matches!(
        name,
        OP_LIMITS_STATUS
            | OP_ALLOWANCE_LEFT
            | OP_LIMITS_MEDIA_CHECK
            | OP_LIMITS_EVENTS
            | OP_LIMITS_SUBSCRIBE
    )
}

pub const OP_REPORT: &str = "spend.report";
pub const OP_FIRST_RECORDED: &str = "spend.first_recorded";
pub const OP_OVERVIEW: &str = "spend.overview";
pub const OP_SHARE_READ: &str = "spend.share.read";
pub const OP_EVENT_INGEST: &str = "spend.event.ingest";
pub const OP_CORRECTION_INGEST: &str = "spend.correction.ingest";
pub const OP_CHARGEABILITY_SETTLE: &str = "spend.chargeability.settle";
pub const OP_STATEMENT_IMPORT: &str = "spend.statement.import";
pub const OP_SUBSCRIPTION_SET: &str = "spend.subscription.set";
pub const OP_SUBSCRIPTION_CLOSE: &str = "spend.subscription.close";
pub const OP_SUBSCRIPTION_REPORT: &str = "spend.subscription.report";
pub const OP_WORKCLASS_REPORT: &str = "spend.workclass.report";
pub const OP_LEDGER_COVERAGE: &str = "spend.ledger.coverage";
pub const OP_CHARGE_EXPLAIN: &str = "spend.charge.explain";
pub const OP_RECONCILE: &str = "spend.reconcile";
pub const OP_EVENT_REPRICE: &str = "spend.event.reprice";
pub const OP_BASIS_CORRECT: &str = "spend.basis.correct";
pub const OP_MULTIPLIER_REPORT: &str = "spend.multiplier.report";
pub const OP_MULTIPLIER_PACE: &str = "spend.multiplier.pace";
pub const OP_MULTIPLIER_RECOMPUTE: &str = "spend.multiplier.recompute";
pub const OP_CACHE_SESSIONS: &str = "usage.cache.sessions";
pub const OP_CACHE_STEPS: &str = "usage.cache.steps";
pub const OP_RUNS_LIST: &str = "usage.runs.list";
pub const OP_RUNS_ROWS: &str = "usage.runs.rows";
pub const OP_RUNS_DETAIL: &str = "usage.runs.detail";
pub const OP_RUNS_SUBSCRIBE: &str = "usage.runs.subscribe";
/// Recorded insula quota readings per account and window, bucketed by UTC
/// hour or day, with the resets seen between readings.
pub const OP_QUOTA_HISTORY: &str = "spend.quota.history";
/// The live step feed (`step_feed`). The subscription is a watch, served as a
/// stream of notices by the serving handler, not through `dispatch`. Both
/// are served only to the principals `step_feed::may_read_feed` admits; the
/// serving handler checks that before either reaches its code.
pub const OP_STEPS_SUBSCRIBE: &str = "usage.steps.subscribe";
pub const OP_STEPS_READ: &str = "usage.steps.read";
pub const OP_STEPS_SUMMARY: &str = "usage.steps.summary";
pub const OP_STEPS_HOSTS: &str = "usage.steps.hosts";
pub const OP_STEPS_CONTEXT: &str = "usage.steps.context";
/// How fast all agents produce tokens (`speed`), served to the same principals
/// as the step feed.
pub const OP_SPEED_READ: &str = "usage.speed.read";
pub const OP_RESTORE_HERE: &str = "restore.here";
/// `log-read-watermark/v1`: how far astrocyte has durably read the calling
/// module's own logs (see `watermark_get`). The serving handler answers it for
/// the principal the daemon attested at route bind. The name is the capability
/// crate's `WATERMARK_GET`. It is written out as a literal because the doc
/// checks in `scripts/check_doc_references.py` read served names from string
/// literals in this file; the assertion below stops the build if the two differ.
pub const OP_WATERMARK_GET: &str = "watermark.get";
const _: () = assert!(same_str(OP_WATERMARK_GET, WATERMARK_GET));

/// The serving gate, manifest and management client's confirmation timeout
/// share the operations that change the money ledger.
pub const LEDGER_WRITE_OPERATIONS: [&str; 9] = [
    OP_EVENT_INGEST,
    OP_CORRECTION_INGEST,
    OP_CHARGEABILITY_SETTLE,
    OP_STATEMENT_IMPORT,
    OP_SUBSCRIPTION_SET,
    OP_SUBSCRIPTION_CLOSE,
    OP_EVENT_REPRICE,
    OP_BASIS_CORRECT,
    OP_MULTIPLIER_RECOMPUTE,
];

/// The ledger writes the person can undo in the app with another write:
/// a hand-entered plan is set or closed again, and a day's multiplier is
/// recomputed again. The manifest declares only these in
/// `confirm_operations`, so the trusted desktop app may run them without a
/// prompt. The other writes append to the money record for good and always
/// prompt.
pub const ROUTINE_LEDGER_WRITE_OPERATIONS: [&str; 3] = [
    OP_SUBSCRIPTION_SET,
    OP_SUBSCRIPTION_CLOSE,
    OP_MULTIPLIER_RECOMPUTE,
];

/// Byte equality of two strings, usable in a constant assertion.
const fn same_str(left: &str, right: &str) -> bool {
    let (left, right) = (left.as_bytes(), right.as_bytes());
    if left.len() != right.len() {
        return false;
    }
    let mut index = 0;
    while index < left.len() {
        if left[index] != right[index] {
            return false;
        }
        index += 1;
    }
    true
}

/// The closed public surface consumed by dispatch, the manifest, and the schema
/// artifact. Exact name-set parity prevents a same-sized but incorrect surface.
pub const PUBLIC_OPERATION_NAMES: [&str; 43] = [
    OP_VERDICT,
    OP_BUDGET_RELEASE,
    OP_BUDGET_WITHDRAW,
    OP_LIMITS_STATUS,
    OP_ALLOWANCE_LEFT,
    OP_LIMITS_MEDIA_CHECK,
    OP_LIMITS_EVENTS,
    OP_LIMITS_SUBSCRIBE,
    OP_REPORT,
    OP_FIRST_RECORDED,
    OP_OVERVIEW,
    OP_SHARE_READ,
    OP_EVENT_INGEST,
    OP_CORRECTION_INGEST,
    OP_CHARGEABILITY_SETTLE,
    OP_STATEMENT_IMPORT,
    OP_SUBSCRIPTION_SET,
    OP_SUBSCRIPTION_CLOSE,
    OP_SUBSCRIPTION_REPORT,
    OP_WORKCLASS_REPORT,
    OP_LEDGER_COVERAGE,
    OP_CHARGE_EXPLAIN,
    OP_RECONCILE,
    OP_EVENT_REPRICE,
    OP_BASIS_CORRECT,
    OP_MULTIPLIER_REPORT,
    OP_MULTIPLIER_PACE,
    OP_MULTIPLIER_RECOMPUTE,
    OP_CACHE_SESSIONS,
    OP_CACHE_STEPS,
    OP_RUNS_LIST,
    OP_RUNS_ROWS,
    OP_RUNS_DETAIL,
    OP_RUNS_SUBSCRIBE,
    OP_QUOTA_HISTORY,
    OP_STEPS_SUBSCRIBE,
    OP_STEPS_READ,
    OP_STEPS_SUMMARY,
    OP_STEPS_HOSTS,
    OP_STEPS_CONTEXT,
    OP_SPEED_READ,
    OP_WATERMARK_GET,
    OP_RESTORE_HERE,
];

/// Reads admitted on a flow's route, shared by the manifest and serving checks.
/// The live step feed, output speed and log watermark remain unavailable to flows, and the
/// run reads still require a principal allowed by `step_feed::may_read_feed`.
pub const FLOW_OPERATION_NAMES: [&str; 16] = [
    OP_LIMITS_STATUS,
    OP_ALLOWANCE_LEFT,
    OP_LIMITS_MEDIA_CHECK,
    OP_REPORT,
    OP_SUBSCRIPTION_REPORT,
    OP_WORKCLASS_REPORT,
    OP_LEDGER_COVERAGE,
    OP_CHARGE_EXPLAIN,
    OP_RECONCILE,
    OP_MULTIPLIER_REPORT,
    OP_MULTIPLIER_PACE,
    OP_CACHE_SESSIONS,
    OP_CACHE_STEPS,
    OP_RUNS_LIST,
    OP_RUNS_ROWS,
    OP_RUNS_DETAIL,
];

/// Versioned, committed operation-schema artifact embedded in the serving
/// crate. Consumers can compare this value without parsing human documentation.
///
/// Version 2 replaced the generic `{"type": "object"}` params schema that
/// version 1 published for every operation except `spend.correction.ingest`
/// with one per operation describing the fields its request type decodes.
/// Runtime acceptance did not change between the two versions.
pub const OPERATION_SCHEMA_VERSION: u32 = 2;

pub fn operation_schemas() -> Value {
    json!({
        "schema_version": OPERATION_SCHEMA_VERSION,
        "operations": PUBLIC_OPERATION_NAMES.iter().map(|name| json!({
            "name": name,
            "params": operation_params_schema(name),
        })).collect::<Vec<_>>()
    })
}

/// The params schema for one served operation.
///
/// Each schema states what the operation's serde request type decodes, no more
/// and no less: a field is `required` exactly when the type has no default for
/// it, an `Option` field also accepts `null`, integer bounds are the Rust
/// integer's range, and every request type denies unknown fields, so every
/// object is closed. Checks a handler makes after decoding (an empty reason,
/// a reversed time range, an unknown grouping name) are not repeated here,
/// because a request that fails them is refused by the operation, not by the
/// decoder. The correction schema keeps its published length bound on
/// `correction_id` and lower bound on `occurred_at_ms`. The detail host
/// schema specifies a nonempty session as part of decoding. The test
/// `every_operation_schema_agrees_with_its_decoder` keeps schema and decoder
/// from drifting apart.
fn operation_params_schema(name: &str) -> Value {
    let string = json!({"type": "string"});
    let request_id = json!({"type": "string", "minLength": 1, "maxLength": 128, "pattern": "^[!-~]+(?![\\s\\S])"});
    let run_id =
        json!({"type": "string", "minLength": 1, "maxLength": 512, "pattern": RUN_ID_PATTERN});
    let optional_string = json!({"type": ["string", "null"]});
    let i64_value = json!({"type": "integer", "minimum": i64::MIN, "maximum": i64::MAX});
    let optional_i64 =
        json!({"type": ["integer", "null"], "minimum": i64::MIN, "maximum": i64::MAX});
    let u32_value = json!({"type": "integer", "minimum": 0, "maximum": u32::MAX});
    let optional_u32 = json!({"type": ["integer", "null"], "minimum": 0, "maximum": u32::MAX});
    let charge_basis = json!({"enum": ["metered_api", "subscription_included", "unknown"]});
    let step_origin = json!({"enum": ["cortexkit", "unmanaged"]});
    match name {
        OP_SHARE_READ => share_read::params_schema(),
        OP_FIRST_RECORDED => closed_object(
            &[],
            json!({"computers": computers_member::schema(), "origin": first_recorded::origin_schema()}),
        ),
        OP_OVERVIEW => overview::params_schema(),
        OP_CORRECTION_INGEST => correction_ingest_schema(),
        OP_VERDICT => closed_object(
            &["request_id", "kind"],
            json!({
                "request_id": request_id,
                "kind": {"enum": ["model", "media", "search", "connector", "embedding"]},
                "est_cost_nanos": {"type": "integer", "minimum": 0, "maximum": MAX_NANOS},
                "max_cost_nanos": {"type": "integer", "minimum": 0, "maximum": MAX_NANOS},
                "agent_id": string,
                "project_id": string,
                "credential_id": string,
                "decision_id": string,
                "hold_id": string,
                "media": closed_object(&["kind", "use", "provider", "model", "output"], json!({
                    "kind": {"enum": ["image", "video", "speech", "transcription", "music"]},
                    "use": {"enum": ["alfonso", "stack"]},
                    "provider": {"type": "string", "minLength": 1, "maxLength": 256},
                    "model": {"type": "string", "minLength": 1, "maxLength": 256},
                    "output": {"type": "string", "minLength": 1, "maxLength": 200},
                })),
                "card": {"enum": ["never"]},
                "est_covers": {"enum": ["run"]},
                "strict_placement": {"enum": [true]},
                "run_id": run_id,
            }),
        ),
        OP_BUDGET_RELEASE => closed_object(
            &["hold_id"],
            json!({"hold_id": string, "ended_run_id": run_id, "nothing_sent": {"enum": [true]}}),
        ),
        OP_BUDGET_WITHDRAW => closed_object(&["request_id"], json!({"request_id": request_id})),
        OP_REPORT => credit_history::schema(closed_object(
            &["grouping", "grain", "timezone"],
            json!({
                "grouping": {"type": "array", "items": string},
                "grain": string,
                "timezone": string,
                "computers": computers_member::schema(),
                "from_ms": optional_i64,
                "to_ms": optional_i64,
                "where": {
                    "type":"object",
                    "properties":{"origin":{"type":"array","minItems":1,"maxItems":1,
                        "items":{"enum":["cortexkit","unmanaged"]}}},
                    "additionalProperties":{"type":"array","items":{"type":["string","null"]}}
                },
            }),
        )),
        OP_EVENT_INGEST => closed_object(
            &["producer", "producer_ref"],
            json!({
                "producer": string,
                "producer_lineage": optional_string,
                "producer_ref": string,
                "prior_event_ref": optional_string,
                "harness": optional_string,
                "project_root": optional_string,
                "session": optional_string,
                "run_ref": optional_string,
                "work_class": optional_string,
                "occurred_at_ms": optional_i64,
                "emitted_at_ms": optional_i64,
                "terminal_status": optional_string,
                "attempt_ordinal":
                    {"type": ["integer", "null"], "minimum": 0, "maximum": u32::MAX},
                "vendor_request_id": optional_string,
                "provider": optional_string,
                "model": optional_string,
                "account_ref": optional_string,
                "auth_selection": optional_string,
                "charge_basis": charge_basis,
                "budget_request_id": optional_string,
                "owner": {
                    "oneOf": [
                        closed_object(&[], json!({
                            "agent_id": optional_string,
                            "project_id": optional_string,
                        })),
                        {"type": "null"},
                    ],
                },
                "measurements": {
                    "type": "array",
                    "items": closed_object(
                        &["role", "unit", "kind", "source"],
                        json!({
                            "role": string,
                            "unit": string,
                            "kind": string,
                            "source": string,
                            "quantity_units": optional_i64,
                            "quantity_exponent": {
                                "type": ["integer", "null"],
                                "minimum": i32::MIN,
                                "maximum": i32::MAX,
                            },
                        }),
                    ),
                },
            }),
        ),
        OP_CHARGEABILITY_SETTLE => closed_object(
            &["event_id", "to_state", "reason"],
            json!({
                "event_id": string,
                "to_state": {"enum": ["billed", "written_off", "unbillable"]},
                "reason": string,
            }),
        ),
        OP_STATEMENT_IMPORT => closed_object(
            &[
                "path",
                "provider",
                "account_ref",
                "period_start",
                "period_end",
                "amount_exponent",
                "currency",
            ],
            json!({
                "path": string,
                "provider": string,
                "account_ref": string,
                "period_start": i64_value,
                "period_end": i64_value,
                "amount_exponent": u32_value,
                "currency": string,
            }),
        ),
        OP_SUBSCRIPTION_SET => closed_object(
            &[
                "account_ref",
                "provider",
                "plan_name",
                "recurring_cost_minor",
                "currency",
                "amount_exponent",
                "period",
                "effective_from",
            ],
            json!({
                "account_ref": string,
                "provider": string,
                "plan_name": string,
                "recurring_cost_minor": i64_value,
                "currency": string,
                "amount_exponent": u32_value,
                "period": {"enum": ["month", "year"]},
                "effective_from": i64_value,
            }),
        ),
        OP_SUBSCRIPTION_CLOSE => closed_object(
            &["account_ref", "provider", "effective_to"],
            json!({
                "account_ref": string,
                "provider": string,
                "effective_to": i64_value,
            }),
        ),
        OP_SUBSCRIPTION_REPORT | OP_WORKCLASS_REPORT | OP_LEDGER_COVERAGE => {
            closed_object(&[], json!({}))
        }
        OP_CHARGE_EXPLAIN | OP_EVENT_REPRICE => {
            closed_object(&["event_id"], json!({"event_id": string}))
        }
        OP_RECONCILE => closed_object(&["statement_id"], json!({"statement_id": string})),
        OP_BASIS_CORRECT => closed_object(
            &["event_id", "corrected_basis", "reason"],
            json!({
                "event_id": string,
                "corrected_basis": charge_basis,
                "reason": string,
            }),
        ),
        OP_MULTIPLIER_REPORT => closed_object(
            &["from_ms", "to_ms"],
            json!({"from_ms": i64_value, "to_ms": i64_value, "view": {"enum": ["table"]}}),
        ),
        OP_MULTIPLIER_PACE => closed_object(
            &["quota_provider", "from_ms", "to_ms"],
            json!({
                "quota_provider": string,
                "plan": optional_string,
                "pool": optional_string,
                "from_ms": i64_value,
                "to_ms": i64_value,
            }),
        ),
        OP_MULTIPLIER_RECOMPUTE => closed_object(
            &["observation_day"],
            json!({
                "observation_day": string,
                "quota_provider": optional_string,
            }),
        ),
        OP_CACHE_SESSIONS => closed_object(
            &[],
            json!({
                "origin": step_origin,
                "since_ms": optional_i64,
                "harness": optional_string,
                "limit": optional_u32,
            }),
        ),
        OP_CACHE_STEPS => closed_object(
            &["harness", "session"],
            json!({
                "origin": step_origin,
                "harness": string,
                "session": string,
                "limit": optional_u32,
                "after_cursor": optional_i64,
                "before_cursor": optional_i64,
                "view": {"enum": ["bars"]},
            }),
        ),
        OP_STEPS_SUBSCRIBE => closed_object(
            &[],
            json!({"harness": optional_string, "session": optional_string}),
        ),
        OP_STEPS_READ => {
            let version = json!({"enum":[1,2]});
            let full = json!({
                "origin": step_origin, "after": optional_string, "limit": optional_u32,
                "harness": optional_string, "session": optional_string,
            });
            let mut all = full.clone();
            all["view"] = json!({"enum":["changes"]});
            all["until"] = optional_string.clone();
            all["version"] = version.clone();
            let mut schema = closed_object(&[], all);
            schema["oneOf"] = json!([
                closed_object(&[], full),
                closed_object(
                    &["view", "after"],
                    json!({
                        "view":{"enum":["changes"]}, "after":string,
                        "limit":optional_u32,"until":optional_string,"version":version
                    })
                )
            ]);
            schema
        }
        OP_STEPS_SUMMARY => closed_object(
            &["sessions"],
            json!({
                "sessions": {"type":"array","items":string,"maxItems":astrocyte_core::step_feed::startup::MAX_SESSIONS},
                "limit": optional_u32,
                "version": {"enum":[1,2]},
            }),
        ),
        OP_STEPS_HOSTS => closed_object(
            &["session"],
            json!({"session":{"type":"string","minLength":1},"origin":step_origin}),
        ),
        OP_STEPS_CONTEXT => closed_object(
            &["harness", "session"],
            json!({
                "harness":{"type":"string","minLength":1},
                "session":{"type":"string","minLength":1},
                "origin":step_origin,
                "limit":{"type":"integer","minimum":1,"maximum":500},
                "before":{"type":"string","minLength":1}
            }),
        ),
        OP_LIMITS_EVENTS => {
            let forward = json!({"after": optional_string, "limit": optional_u32});
            let newest = json!({"enum":[true]});
            let mut schema = closed_object(
                &[],
                json!({"after":optional_string, "newest":newest, "limit":optional_u32}),
            );
            schema["oneOf"] = json!([
                closed_object(&[], forward),
                closed_object(&["newest"], json!({"newest":newest, "limit":optional_u32}))
            ]);
            schema
        }
        OP_LIMITS_MEDIA_CHECK => closed_object(
            &["agent_id"],
            json!({"agent_id": string, "project_id": optional_string}),
        ),
        OP_RUNS_LIST => credit_history::schema(closed_object(
            &["v", "from_ms", "to_ms"],
            json!({"v":{"enum":[2]},"from_ms":i64_value,"to_ms":i64_value,"limit":optional_u32,
                "after":optional_string,"computers":computers_member::schema(),
                "include_unmanaged":{"type":"boolean"},"where":runs_filters_schema(&string, &optional_string)}),
        )),
        OP_RUNS_ROWS => closed_object(
            &["v", "keys", "from_ms", "to_ms"],
            json!({"v":{"enum":[2]},"keys":{"type":"array","maxItems":200,"items":execution_key_schema()},
                "from_ms":i64_value,"to_ms":i64_value,"where":runs_filters_schema(&string, &optional_string),
                "include_unmanaged":{"type":"boolean"}}),
        ),
        OP_RUNS_DETAIL => runs_detail_params_schema(i64_value, optional_string),
        OP_RUNS_SUBSCRIBE => closed_object(&["v"], json!({"v":{"enum":[2]}})),
        OP_QUOTA_HISTORY => closed_object(
            &["from_ms", "to_ms", "grain"],
            json!({
                "from_ms": i64_value,
                "to_ms": i64_value,
                "grain": {"enum": ["hour", "day"]},
                "computers": computers_member::schema(),
                "quota_providers": {"type": ["array", "null"], "items": string},
            }),
        ),
        OP_LIMITS_STATUS => closed_object(
            &[],
            json!({"view":{"enum":["budgets", "sign_ins", "period"]}}),
        ),
        OP_WATERMARK_GET | OP_LIMITS_SUBSCRIBE | OP_SPEED_READ | OP_RESTORE_HERE => {
            closed_object(&[], json!({}))
        }
        OP_ALLOWANCE_LEFT => closed_object(
            &["credentials"],
            json!({
                "credentials": {"type":"array", "minItems":1, "maxItems":64,
                    "items":{"type":"string", "minLength":1}}
            }),
        ),
        other => unreachable!("operation {other} is served without a params schema"),
    }
}

/// An object schema that refuses unknown members, as `deny_unknown_fields`
/// does on every request type served here.
fn closed_object(required: &[&str], properties: Value) -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": required,
        "properties": properties,
    })
}

fn runs_filters_schema(string: &Value, optional_string: &Value) -> Value {
    closed_object(
        &[],
        json!({
            "workspace":{"type":"array","items":optional_string},
            "project_id":{"type":"array","items":optional_string},
            "alfonso":{"type":"array","items":optional_string},
            "status":{"type":"array","items":{"enum":["running","unknown","succeeded","stopped","failed","completed_unclassified"]}},
            "work":{"type":"array","items":closed_object(&["workload"],json!({"workload":string,"task":string}))},
            "runner":{"type":"array","items":closed_object(&["runner"],json!({"runner":{"enum":["broca","thalamus"]},"harness":string}))}
        }),
    )
}

/// Run IDs can contain spaces but never Unicode control characters.
const RUN_ID_PATTERN: &str = r"^[^\u0000-\u001f\u007f-\u009f]+(?![\s\S])";

/// Matches text with a character that isn't white space. The class lists what
/// Unicode calls white space, because `\s` in a JSON Schema pattern is a
/// slightly different set from the one the key decoder trims.
const NOT_BLANK: &str =
    "[^\\t-\\r \\u0085\\u00a0\\u1680\\u2000-\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000]";

fn execution_key_schema() -> Value {
    let text = json!({"type":"string","minLength":1,"pattern":NOT_BLANK});
    let key = |kind, id| {
        closed_object(
            &["computer", "kind", "id"],
            json!({"computer":text,"kind":{"enum":[kind]},"id":id}),
        )
    };
    let run = |runner, field| {
        closed_object(
            &["runner", field],
            json!({"runner":{"enum":[runner]},(field):text}),
        )
    };
    json!({"oneOf":[
        key("job", closed_object(&["job_kind","id"], json!({"job_kind":{"enum":["worker","seat","sidekick"]},"id":text}))),
        key("run", json!({"oneOf":[run("broca", "run_id"), run("thalamus", "turn_id")]}))
    ]})
}

/// Each detail view can omit the range or supply both ends.
fn runs_detail_params_schema(i64_value: Value, optional_string: Value) -> Value {
    let common = json!({"v":{"enum":[2]},"key":execution_key_schema(),"computers":computers_member::schema()});
    let mut page = common.clone();
    page["limit"] = json!({"type":["integer","null"],"minimum":1,"maximum":200});
    page["after"] = optional_string;
    let mut summary = common;
    summary["view"] = json!({"enum":["summary"]});
    let ranged = |mut properties: Value| {
        properties["from_ms"] = i64_value.clone();
        properties["to_ms"] = i64_value.clone();
        properties
    };
    let mut all = ranged(page.clone());
    all["view"] = summary["view"].clone();
    let mut schema = credit_history::schema(closed_object(&["v", "key"], all));
    schema["oneOf"] = json!([
        closed_object(&["v", "key"], page.clone()),
        closed_object(&["v", "key", "from_ms", "to_ms"], ranged(page)),
        closed_object(&["v", "key", "view"], summary.clone()),
        closed_object(&["v", "key", "view", "from_ms", "to_ms"], ranged(summary))
    ]);
    for form in schema["oneOf"].as_array_mut().unwrap() {
        form["properties"]["credit_history"] = json!({"enum":["shared"]});
    }
    schema
}

fn correction_ingest_schema() -> Value {
    json!({
        "type": "object", "additionalProperties": false,
        "required": ["correction_id", "event_id", "currency", "amount_nanos", "reason", "occurred_at_ms"],
        "properties": {
            "correction_id": {"type": "string", "minLength": 1, "maxLength": 128,
                "description": "Caller-chosen retry key, at most 128 UTF-8 bytes. Identical content replays the first result; conflicting content is refused as correction_id_reused."},
            "event_id": {"type": "string", "minLength": 1},
            "currency": {"type": "string", "minLength": 1},
            "amount_nanos": {"type": "integer"},
            "reason": {"enum": ["write_off", "vendor_restatement", "our_repricing", "refund", "goodwill"]},
            "occurred_at_ms": {"type": "integer", "minimum": 0},
            "note": {"type": ["string", "null"]}
        }
    })
}

pub type OpResult = Result<Value, (String, String)>;

pub(crate) fn map_runs_error(error: astrocyte_core::runs::Error) -> (String, String) {
    match error {
        astrocyte_core::runs::Error::Refusal(code) => {
            (code.into(), format!("runs request refused: {code}"))
        }
        astrocyte_core::runs::Error::Store(error) => map_report_error(error),
    }
}

fn op_runs_list(state: &SharedState, params: Value, clock: impl FnOnce() -> i64) -> OpResult {
    let (read, shared) = decode::runs_list(params)?;
    let now = clock();
    if read.computers == Computers::Fleet {
        return crate::fleet::list_runs(state, read, now, shared);
    }
    let status = crate::run_status::snapshot(state, now, tokio::time::Instant::now());
    let computer = state.attested_computer();
    let zone = state.allowance_time_zone().zone();
    read_value(state, |conn| {
        astrocyte_core::execution::read::list_cached(
            conn,
            &read.request,
            computer.as_deref(),
            status,
            now,
            zone,
            state.runs_totals(),
        )
        .map(|reply| json!(reply))
        .map_err(map_runs_error)
    })
}

fn op_runs_rows(state: &SharedState, params: Value, now: i64) -> OpResult {
    let request = decode::runs_rows(params)?;
    let status = crate::run_status::snapshot(state, now, tokio::time::Instant::now());
    let computer = state.attested_computer();
    let zone = state.allowance_time_zone().zone();
    read_value(state, |conn| {
        astrocyte_core::execution::read::rows(
            conn,
            &request,
            computer.as_deref(),
            status,
            now,
            zone,
            state.runs_totals(),
        )
        .map(|reply| json!(reply))
        .map_err(map_runs_error)
    })
}

fn op_runs_detail(state: &SharedState, params: Value, clock: impl FnOnce() -> i64) -> OpResult {
    let (read, shared) = decode::runs_detail(params)?;
    let now = clock();
    if read.computers == Computers::Fleet {
        return crate::fleet::run_detail(state, read, now, shared);
    }
    let status = crate::run_status::snapshot(state, now, tokio::time::Instant::now());
    let computer = state.attested_computer();
    let zone = state.allowance_time_zone().zone();
    read_value(state, |conn| {
        astrocyte_core::execution::read::detail(
            conn,
            &read.request,
            computer.as_deref(),
            status,
            now,
            zone,
        )
        .map(|reply| json!(reply))
        .map_err(map_runs_error)
    })
}

pub fn dispatch(state: &SharedState, method: &str, params: Value) -> OpResult {
    dispatch_with_clock(state, method, params, || state.dispatch_now_ms())
}

pub(crate) fn dispatch_with_clock(
    state: &SharedState,
    method: &str,
    params: Value,
    clock: impl FnOnce() -> i64,
) -> OpResult {
    match method {
        OP_VERDICT => op_verdict(state, &params, "unknown", VerdictFormat::default(), clock),
        OP_BUDGET_RELEASE => op_budget_release(state, params, "unknown", clock),
        OP_BUDGET_WITHDRAW => {
            decode::budget_withdraw(params)?;
            Err((
                cortexkit_role_budget::NOT_PERMITTED.into(),
                "Budget operations require a reserved module principal".into(),
            ))
        }
        OP_LIMITS_STATUS => crate::spend_limits_feed::status(state, params, clock),
        OP_ALLOWANCE_LEFT => crate::spend_limits_feed::allowance_left(state, params, clock),
        OP_LIMITS_MEDIA_CHECK => op_media_check(state, params, clock),
        OP_LIMITS_EVENTS => crate::spend_limits_feed::events(state, params),
        OP_LIMITS_SUBSCRIBE => crate::spend_limits_feed::dispatch_subscribe(params),
        OP_REPORT => op_report(state, params, clock),
        OP_FIRST_RECORDED => first_recorded::dispatch(state, params),
        OP_OVERVIEW => overview::dispatch(state, params, clock),
        OP_SHARE_READ => Err((
            "not_permitted".into(),
            "Share reads require a computer peer".into(),
        )),
        OP_EVENT_INGEST => op_event_ingest(state, params),
        OP_CORRECTION_INGEST => op_correction_ingest(state, params),
        OP_CHARGEABILITY_SETTLE => op_chargeability_settle(state, params),
        OP_STATEMENT_IMPORT => op_statement_import(state, params),
        OP_SUBSCRIPTION_SET => op_subscription_set(state, params),
        OP_SUBSCRIPTION_CLOSE => op_subscription_close(state, params),
        OP_SUBSCRIPTION_REPORT => op_subscription_report(state, params),
        OP_WORKCLASS_REPORT => op_workclass_report(state, params),
        OP_LEDGER_COVERAGE => op_ledger_coverage(state, params, clock),
        OP_CHARGE_EXPLAIN => op_charge_explain(state, params),
        OP_RECONCILE => op_reconcile(state, params),
        OP_EVENT_REPRICE => op_event_reprice(state, params),
        OP_BASIS_CORRECT => op_basis_correct(state, params),
        OP_MULTIPLIER_REPORT => op_multiplier_report(state, params),
        OP_MULTIPLIER_PACE => op_multiplier_pace(state, params),
        OP_MULTIPLIER_RECOMPUTE => op_multiplier_recompute(state, params),
        OP_CACHE_SESSIONS => op_cache_sessions(state, params),
        OP_CACHE_STEPS => op_cache_steps(state, params),
        OP_RUNS_LIST => op_runs_list(state, params, clock),
        OP_RUNS_ROWS => op_runs_rows(state, params, clock()),
        OP_RUNS_DETAIL => op_runs_detail(state, params, clock),
        OP_QUOTA_HISTORY => op_quota_history(state, params),
        OP_STEPS_SUBSCRIBE => op_steps_subscribe(params),
        OP_RUNS_SUBSCRIBE => op_runs_subscribe(params),
        OP_STEPS_READ => crate::step_feed::read_view(state, params)
            .map_err(|refusal| (refusal.code, refusal.message)),
        OP_STEPS_SUMMARY => crate::step_feed::summary(state, params),
        OP_STEPS_HOSTS => crate::step_feed::hosts::read(state, params),
        OP_STEPS_CONTEXT => crate::step_feed::context(state, params),
        OP_SPEED_READ => crate::speed::read(state, params),
        OP_RESTORE_HERE => {
            decode::restore_here(params)?;
            Ok(crate::restore_check::here(state))
        }
        // Dispatch knows no route principal, so the request is decoded and
        // then refused as if from a caller astrocyte does not read. The
        // serving handler answers it with the route's bind principal.
        OP_WATERMARK_GET => watermark_get(state, None, params),
        other => Err(("unknown_method".into(), format!("unknown method '{other}'"))),
    }
}

fn op_event_reprice(state: &SharedState, params: Value) -> OpResult {
    let request = decode::event_reprice(params)?;
    let plan = state
        .with_conn(|conn| {
            Ok(astrocyte_core::subscription::read_reprice(
                conn,
                &request.event_id,
            ))
        })
        .map_err(|error| ("internal".into(), error))?
        .map_err(map_subscription_error)?;
    let resolved = state
        .resolve_charges_for_operator(&plan)
        .map_err(map_subscription_error)?;
    let recorded_at_ms = now_ms();
    state.ordered_op_write(|tx| {
        let outcome = astrocyte_core::subscription::commit_reprice_in_tx(
            tx,
            &plan,
            &resolved,
            recorded_at_ms,
            astrocyte_core::pricing::PricingOrigin::OperatorReprice,
        )
        .map_err(map_subscription_error)?;
        Ok((json!(outcome), true))
    })
}

fn op_basis_correct(state: &SharedState, params: Value) -> OpResult {
    let request = decode::basis_correct(params)?;
    let plan = state
        .with_conn(|conn| {
            Ok(astrocyte_core::subscription::read_basis_correction(
                conn, &request,
            ))
        })
        .map_err(|error| ("internal".into(), error))?
        .map_err(map_subscription_error)?;
    let resolved = state
        .resolve_charges_for_operator(&plan)
        .map_err(map_subscription_error)?;
    state.ordered_op_write(|tx| {
        let outcome = astrocyte_core::ingest::correct_basis_in_tx(tx, &plan, &resolved, now_ms())
            .map_err(map_subscription_error)?;
        Ok((json!(outcome), true))
    })
}

fn op_event_ingest(state: &SharedState, params: Value) -> OpResult {
    let request = decode::event_ingest(params)?;
    state.ordered_op_write(|tx| {
        let recorded_at = now_ms();
        let outcome = state
            .record_call_in_tx(tx, &request, recorded_at, CallDelivery::Push)
            .map_err(|error| map_ingest_error(error.into()))?;
        Ok((json!(outcome), true))
    })
}

fn op_correction_ingest(state: &SharedState, params: Value) -> OpResult {
    let request = decode::correction_ingest(params)?;
    state.ordered_op_write(|tx| {
        let context = astrocyte_core::ingest::AdjustmentWriteContext::correction_ingest(
            request.correction_id.clone(),
        );
        let outcome = astrocyte_core::ingest::record_adjustment_in_tx(
            tx,
            &request.adjustment,
            &context,
            now_ms(),
        )
        .map_err(map_ingest_error)?;
        Ok((json!(outcome), true))
    })
}

fn op_chargeability_settle(state: &SharedState, params: Value) -> OpResult {
    let request = decode::chargeability_settle(params)?;
    state.ordered_op_write(|tx| {
        let outcome = astrocyte_core::ingest::settle_event_in_tx(tx, &request, now_ms())
            .map_err(map_ingest_error)?;
        Ok((json!(outcome), true))
    })
}

fn op_statement_import(state: &SharedState, params: Value) -> OpResult {
    let request = decode::statement_import(params)?;
    // Read and parse the file before taking the writer lock: every call the
    // ledger records waits for that lock, and a large file takes seconds.
    let bytes = read_statement_file(state, &request.path)?;
    let prepared =
        astrocyte_core::statement_import::PreparedStatementImport::prepare(request, &bytes)
            .map_err(map_statement_error)?;
    drop(bytes);
    state.ordered_op_write(|tx| {
        let outcome = astrocyte_core::statement_import::import_prepared_statement_in_tx(
            tx,
            &prepared,
            None,
            now_ms(),
        )
        .map_err(map_statement_error)?;
        Ok((json!(outcome), outcome.changed()))
    })
}

const MAX_STATEMENT_BYTES: u64 = 64 * 1024 * 1024;

fn read_statement_file(state: &SharedState, path: &str) -> Result<Vec<u8>, (String, String)> {
    let source_error = |error: std::io::Error| {
        (
            "statement_source".into(),
            format!("read statement: {error}"),
        )
    };
    let outside = || {
        (
            "statement_outside_import_folder".into(),
            "statement source resolves outside the statements import folder".into(),
        )
    };
    let folder = state.with_read_op(|conn| {
        let store = conn.path().filter(|path| !path.is_empty()).ok_or_else(|| {
            (
                "statement_source".into(),
                "statement store has no filesystem path".into(),
            )
        })?;
        let data = std::path::Path::new(store).parent().ok_or_else(|| {
            (
                "statement_source".into(),
                "statement store has no data directory".into(),
            )
        })?;
        Ok(data.join("statements"))
    })?;
    // Both paths must be fully resolved before they are compared: a link in
    // either the requested file or a directory component can otherwise escape.
    let folder = std::fs::canonicalize(folder).map_err(source_error)?;
    let requested = std::path::Path::new(path);
    let candidate = if requested.is_absolute() {
        requested.to_path_buf()
    } else {
        folder.join(requested)
    };
    let resolved = std::fs::canonicalize(candidate).map_err(source_error)?;
    if !resolved.starts_with(&folder) {
        return Err(outside());
    }
    let validate = |metadata: &std::fs::Metadata| {
        if !metadata.is_file() {
            Err((
                "invalid_request".into(),
                "statement source must be a regular file".into(),
            ))
        } else if metadata.len() > MAX_STATEMENT_BYTES {
            Err((
                "invalid_request".into(),
                "statement source exceeds the 64 MiB limit".into(),
            ))
        } else {
            Ok(())
        }
    };
    // Refuse special files before opening them: opening a FIFO can itself wait
    // forever. Recheck the opened handle and bound the read in case it grows.
    validate(&std::fs::metadata(&resolved).map_err(source_error)?)?;
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // Nonblocking open prevents a last-minute FIFO replacement from
        // parking a serving task. O_NOFOLLOW prevents a last-minute link
        // replacement from changing which file the containment check approved.
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // Opening a reparse point itself, rather than following it, lets the
        // opened-handle check below catch a final-component replacement.
        options.custom_flags(0x0020_0000); // FILE_FLAG_OPEN_REPARSE_POINT
    }
    let file = options.open(&resolved).map_err(source_error)?;
    let opened_metadata = file.metadata().map_err(source_error)?;
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        if opened_metadata.file_attributes() & 0x0000_0400 != 0 {
            // FILE_ATTRIBUTE_REPARSE_POINT: the approved file was replaced
            // before it could be opened, so its target was never checked.
            return Err(outside());
        }
    }
    validate(&opened_metadata)?;
    read_statement_bytes(file)
}

fn read_statement_bytes(reader: impl std::io::Read) -> Result<Vec<u8>, (String, String)> {
    use std::io::Read;

    let mut bytes = Vec::new();
    reader
        .take(MAX_STATEMENT_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| {
            (
                "statement_source".into(),
                format!("read statement: {error}"),
            )
        })?;
    if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > MAX_STATEMENT_BYTES {
        return Err((
            "invalid_request".into(),
            "statement source exceeds the 64 MiB limit".into(),
        ));
    }
    Ok(bytes)
}

fn op_subscription_set(state: &SharedState, params: Value) -> OpResult {
    let request = decode::subscription_set(params)?;
    state.ordered_op_write(|tx| {
        let outcome = astrocyte_core::subscription::set_subscription_in_tx(tx, &request, None)
            .map_err(map_subscription_error)?;
        let reply = astrocyte_core::subscription::SetSubscription::new(outcome, now_ms());
        Ok((json!(reply), true))
    })
}

fn op_subscription_close(state: &SharedState, params: Value) -> OpResult {
    let request = decode::subscription_close(params)?;
    state.ordered_op_write(|tx| {
        let outcome = astrocyte_core::subscription::close_subscription_in_tx(tx, &request)
            .map_err(map_subscription_error)?;
        Ok((json!(outcome), true))
    })
}

/// What this route's caller can read. None of these declarations grants permission.
#[derive(Clone, Copy, Debug, Default)]
pub struct VerdictFormat {
    pub open_spend_limit: bool,
    pub limits_known: bool,
    pub spending_unsettled: bool,
}

/// Dispatch a verdict using the module identity the daemon supplied when it bound the route.
pub fn budget_verdict_for_module(
    state: &SharedState,
    params: &Value,
    module_id: &str,
    format: VerdictFormat,
) -> OpResult {
    op_verdict(state, params, module_id, format, now_ms)
}

#[cfg(test)]
pub(crate) fn budget_verdict_for_module_with_clock(
    state: &SharedState,
    params: &Value,
    module_id: &str,
    clock: impl FnOnce() -> i64,
) -> OpResult {
    op_verdict(state, params, module_id, VerdictFormat::default(), clock)
}

pub(crate) fn op_verdict(
    state: &SharedState,
    params: &Value,
    spender_module: &str,
    format: VerdictFormat,
    clock: impl FnOnce() -> i64,
) -> OpResult {
    let outcome = decode::verdict(params)
        .and_then(|ask| {
            state.budget_verdict_with_clock(ask, spender_module, format.spending_unsettled, clock)
        })
        .and_then(|(mut verdict, limited)| {
            // Older runners drop the entire limit on an unknown field. Filter
            // the reply, never the saved decision: a retry can use another route.
            if !format.open_spend_limit {
                if let Verdict::Refuse { limit } | Verdict::Pending { limit, .. } =
                    &mut verdict.verdict
                {
                    limit.held_nanos = None;
                }
            }
            let include = format.limits_known && matches!(verdict.verdict, Verdict::Allow { .. });
            let mut answer = serde_json::to_value(verdict)
                .map_err(|error| ("internal".into(), error.to_string()))?;
            if include {
                answer["limits"] = json!(if limited { Limits::Set } else { Limits::None });
            }
            Ok(answer)
        });
    // A caller can see the absence of a verdict, but not why it failed.
    if let Err((code, detail)) = &outcome {
        tracing::warn!(
            caller = spender_module,
            code = code.as_str(),
            detail = detail.as_str(),
            "budget.verdict call refused"
        );
    }
    outcome
}

pub fn budget_release_for_module(
    state: &SharedState,
    params: Value,
    spender_module: &str,
) -> OpResult {
    op_budget_release(state, params, spender_module, crate::state::now_ms)
}

fn op_budget_release(
    state: &SharedState,
    params: Value,
    spender_module: &str,
    clock: impl FnOnce() -> i64,
) -> OpResult {
    let request = decode::budget_release(params)?;
    Ok(json!(ReleaseReply::new(state.budget_release_for_module(
        request,
        spender_module,
        clock()
    )?)))
}

pub async fn budget_withdraw_for_module(
    state: &SharedState,
    params: Value,
    module_id: &str,
) -> OpResult {
    dispatch_budget_withdraw(params, |id| async move {
        state.budget_withdraw(&id, module_id).await
    })
    .await
}

pub(crate) async fn dispatch_budget_withdraw<F>(
    params: Value,
    withdraw: impl FnOnce(String) -> F,
) -> OpResult
where
    F: std::future::Future<Output = Result<bool, String>>,
{
    let request = decode::budget_withdraw(params)?;
    let withdrawn = withdraw(request.request_id)
        .await
        .map_err(|message| ("internal".into(), message))?;
    Ok(json!(WithdrawReply::new(withdrawn)))
}

fn op_media_check(state: &SharedState, params: Value, clock: impl FnOnce() -> i64) -> OpResult {
    let request = decode::media_check(params)?;
    state
        .read_media_check(request.agent_id, request.project_id, clock())
        .map_err(|error| ("internal".into(), error))
}

fn op_report(state: &SharedState, params: Value, clock: impl FnOnce() -> i64) -> OpResult {
    let (read, shared) = decode::report(params)?;
    if read.computers == Computers::Fleet {
        return crate::fleet::read_report(state, read, clock(), shared);
    }
    state.public_projection().report(&read.request, clock())
}

fn op_quota_history(state: &SharedState, params: Value) -> OpResult {
    let read = decode::quota_history(params)?;
    if read.computers == Computers::Fleet {
        return crate::fleet::read_quota(state, read);
    }
    crate::quota_history::read(state, &read.request)
}

fn op_subscription_report(state: &SharedState, params: Value) -> OpResult {
    let request = decode::subscription_report(params)?;
    read_value(state, |conn| {
        astrocyte_core::report::subscription_report(conn, &request)
            .map(|value| {
                let mut report = json!(value);
                if let (Some(report), Some(vault)) =
                    (report.as_object_mut(), state.vault_report().as_object())
                {
                    report.extend(vault.clone());
                }
                report
            })
            .map_err(map_report_error)
    })
}

fn op_workclass_report(state: &SharedState, params: Value) -> OpResult {
    let request = decode::workclass_report(params)?;
    read_value(state, |conn| {
        astrocyte_core::report::work_class_report(conn, &request)
            .map(|value| json!(value))
            .map_err(map_report_error)
    })
}

fn op_ledger_coverage(state: &SharedState, params: Value, clock: impl FnOnce() -> i64) -> OpResult {
    let request = decode::ledger_coverage(params)?;
    read_value(state, |conn| {
        let deferred = astrocyte_core::charge_basis::deferred_count(conn)
            .map_err(|error| map_report_error(error.into()))?;
        astrocyte_core::report::ledger_coverage(conn, &request, clock())
            .map(|mut value| {
                let waiting = state.payer_waiting();
                if !waiting.is_empty() {
                    value
                        .thalamus_payer
                        .get_or_insert_with(Default::default)
                        .waiting_calls_by_reader = waiting;
                }
                let mut reply = json!(value);
                // Present only while something waits, so apps can say why.
                let trust = state.catalog_trust().report();
                if trust.is_some() || deferred != 0 {
                    reply["catalog_trust"] = json!({"deferred_basis_calls": deferred});
                    if let Some(waiting) = trust {
                        reply["catalog_trust"]["waiting"] = waiting;
                    }
                }
                reply
            })
            .map_err(map_report_error)
    })
}

fn op_charge_explain(state: &SharedState, params: Value) -> OpResult {
    let request = decode::charge_explain(params)?;
    read_value(state, |conn| {
        astrocyte_core::report::explain_charge(conn, &request)
            .map(|value| json!(value))
            .map_err(map_report_error)
    })
}

fn op_reconcile(state: &SharedState, params: Value) -> OpResult {
    let request = decode::reconcile(params)?;
    read_value(state, |conn| {
        astrocyte_core::reconcile::run_reconciliation(conn, &request)
            .map(|value| json!(value))
            .map_err(|error| (error.code().into(), error.message()))
    })
}

/// Current pool heads from each quota provider's newest recorded day, and
/// historical heads in the requested range. `view: "table"` projects each row
/// to the Plans table fields; omitting `view` serves the full diagnostic.
fn op_multiplier_report(state: &SharedState, params: Value) -> OpResult {
    let request = decode::multiplier_report(params)?;
    read_value(state, |conn| {
        let range = astrocyte_core::multiplier::MultiplierReportRequest {
            from_ms: request.from_ms,
            to_ms: request.to_ms,
        };
        let report = match request.view {
            decode::MultiplierReportView::Full => {
                astrocyte_core::multiplier::multiplier_report(conn, &range)
            }
            decode::MultiplierReportView::Table => {
                astrocyte_core::multiplier::multiplier_report_table(conn, &range)
            }
        };
        report.map_err(|error| (error.code().into(), error.message()))
    })
}

fn op_multiplier_pace(state: &SharedState, params: Value) -> OpResult {
    let request = decode::multiplier_pace(params)?;
    read_value(state, |conn| {
        astrocyte_core::multiplier::multiplier_pace(conn, &request)
            .map_err(|error| (error.code().into(), error.message()))
    })
}

/// Reconciles the observation set for each selected quota provider and day.
///
/// The daily stage's plan-price source lives on the refresher thread, so this
/// operation opens its own Fusiform client using the module identity that the
/// daemon verified at launch.
/// Construction reads no socket. Recompute fetches dated `plan.prices` only
/// when there are candidate pools. The client is dropped here, inside the
/// blocking section the transport runs dispatch in.
fn op_multiplier_recompute(state: &SharedState, params: Value) -> OpResult {
    let request = decode::multiplier_recompute(params)?;
    let plan_prices = match state.catalog_access() {
        Some(access) => {
            let client = crate::fusiform_client::FusiformClient::new(access)
                .map_err(|error| ("plan_prices_unavailable".to_string(), error))?;
            Some(crate::catalog_trust::TrustedCatalog::new(
                state,
                std::sync::Arc::new(client),
            ))
        }
        None => None,
    };
    crate::refresher::recompute_multiplier_day(
        state,
        plan_prices
            .as_ref()
            .map(|client| client as &dyn astrocyte_core::multiplier::PlanPriceSource),
        &request,
        now_ms(),
    )
}

/// Harness sessions with recent steps, with their cache health. Read from
/// the store on the reader connection.
fn op_cache_sessions(state: &SharedState, params: Value) -> OpResult {
    let request = decode::cache_sessions(params)?;
    read_value(state, |conn| {
        astrocyte_core::cache_diagnostics::cache_sessions(conn, request, now_ms())
            .map(|reply| json!(reply))
            .map_err(|error| map_cache_error("cache sessions", error))
    })
}

/// One session's newest steps, or the newest before one of them, with their
/// derived cache verdicts. Answered from the recent-steps memory when it holds
/// the whole window, otherwise from the store on the reader connection; both
/// build the reply the same way.
fn op_cache_steps(state: &SharedState, params: Value) -> OpResult {
    use astrocyte_core::cache_diagnostics as cache;

    let (request, bars) = decode::cache_steps(params)?;
    let query = request
        .validate()
        .map_err(|refusal| (refusal.code().into(), refusal.message()))?;
    read_value(state, |conn| {
        if bars {
            let now = crate::state::now_ms();
            let reply = match state.recent_steps_answer(&query) {
                Some(reply) => {
                    cache::bars_reply(conn, reply, now).map_err(cache::CacheError::Store)
                }
                None => cache::bars_from_store(conn, &query, now),
            }
            .map_err(|error| map_cache_error("cache steps", error))?;
            return Ok(json!(reply));
        }
        let reply = match state.recent_steps_answer(&query) {
            Some(mut reply) => {
                cache::hydrate_steps(
                    conn,
                    &query.producer,
                    &mut reply.steps,
                    crate::state::now_ms(),
                )
                .map_err(|error| ("internal".into(), format!("cache steps: {error}")))?;
                reply
            }
            None => cache::steps_from_store(conn, &query)
                .map_err(|error| map_cache_error("cache steps", error))?,
        };
        Ok(json!(reply))
    })
}

/// `usage.steps.subscribe` is a stream, which the serving handler opens
/// before dispatch (see `step_feed::subscribe`). Reached here, it is a unary
/// call, and is refused once its params decode.
fn op_steps_subscribe(params: Value) -> OpResult {
    crate::step_feed::decode_subscribe(params)?;
    Err((
        "invalid_request".into(),
        format!("{OP_STEPS_SUBSCRIBE} is a subscription and is served only as a stream"),
    ))
}

// The serving handler owns the held request; unary dispatch can only validate
// parameters and explain that a stream is required, as for the step watch.
fn op_runs_subscribe(params: Value) -> OpResult {
    crate::runs_feed::Request::decode(params)?;
    Err((
        "invalid_request".into(),
        format!("{OP_RUNS_SUBSCRIBE} is a subscription and is served only as a stream"),
    ))
}

fn map_cache_error(
    read: &str,
    error: astrocyte_core::cache_diagnostics::CacheError,
) -> (String, String) {
    match error {
        astrocyte_core::cache_diagnostics::CacheError::Refused(refusal) => {
            (refusal.code().into(), refusal.message())
        }
        astrocyte_core::cache_diagnostics::CacheError::Store(error) => {
            ("internal".into(), format!("{read}: {error}"))
        }
    }
}

/// A module whose own logs astrocyte reads, and the reader source that holds
/// its read watermark.
pub(crate) struct ReadSource {
    /// The module id the daemon attests at route bind (`Principal::Reserved`).
    module_id: &'static str,
    /// The source's key in `harness_ingest.exclude` and `read_watermark`.
    source_key: &'static str,
}

/// Who `watermark.get` answers, and with which source. A caller only ever
/// learns its own source's progress: the request names no source, so no
/// module can ask about another's logs. A module gets a row here once one of
/// astrocyte's readers keeps a watermark for its logs.
const READ_SOURCES: [ReadSource; 1] = [ReadSource {
    module_id: "thalamus-harness",
    source_key: opencode_thalamus_source::SOURCE_KEY,
}];

/// `watermark.get` for the route's bind principal: the lower of the two
/// watermarks its session reader and payer reader store, each written only
/// when a read of its whole store has committed. It is `null` until both
/// have one, and again after the clock was set back, until both have finished
/// a read since then. Excluding the payer reader serves the session watermark alone. A
/// caller with no row in `READ_SOURCES` (a local app, any other module, no
/// principal) and a source excluded in `harness_ingest` are both refused
/// `not_a_read_source`. A member in the request is refused `invalid_params`,
/// as the capability contract fixes.
pub fn watermark_get(
    state: &SharedState,
    principal: Option<&Principal>,
    params: Value,
) -> OpResult {
    decode::watermark(params)?;
    let desired = state.desired_config();
    let source = watermark_source(&desired, principal)?;
    read_value(state, |connection| {
        watermark_on_connection(connection, &desired, source, state.dispatch_now_ms())
    })
}

pub(crate) fn watermark_source(
    desired: &crate::config::AstrocyteConfig,
    principal: Option<&Principal>,
) -> Result<&'static ReadSource, (String, String)> {
    let source = match principal {
        Some(Principal::Reserved { module_id }) => READ_SOURCES
            .iter()
            .find(|source| source.module_id == module_id),
        _ => None,
    }
    .ok_or_else(|| {
        (
            NOT_A_READ_SOURCE.into(),
            "astrocyte reads no logs written by this caller".into(),
        )
    })?;
    if !desired.harness_ingest.ingests(source.source_key) {
        return Err((
            NOT_A_READ_SOURCE.into(),
            format!(
                "{} is excluded in harness_ingest, so astrocyte does not read it",
                source.source_key
            ),
        ));
    }
    Ok(source)
}

/// The caller chooses the connection: served reads use their snapshot, while
/// post-commit publication uses the writer without waiting for an open report.
pub(crate) fn watermark_on_connection(
    connection: &rusqlite::Connection,
    desired: &crate::config::AstrocyteConfig,
    source: &ReadSource,
    now_ms: i64,
) -> OpResult {
    use crate::refresher::{read_marks, thalamus_payer_source};

    let mark = |source_key| {
        read_marks::current(connection, source_key, now_ms)
            .map_err(|error| -> (String, String) { ("internal".into(), error) })
    };
    let sessions = mark(source.source_key)?;
    let stored = if !desired
        .harness_ingest
        .ingests(thalamus_payer_source::SOURCE_KEY)
    {
        sessions
    } else {
        let payer = mark(thalamus_payer_source::SOURCE_KEY)?;
        sessions
            .zip(payer)
            .map(|(sessions, payer)| sessions.min(payer))
    };
    let watermark_ms = stored
        .map(|ms| {
            u64::try_from(ms).map_err(|_| {
                (
                    "internal".into(),
                    format!("stored {} watermark {ms} is negative", source.source_key),
                )
            })
        })
        .transpose()?;
    serde_json::to_value(WatermarkReply::new(watermark_ms))
        .map_err(|error| ("internal".into(), format!("watermark reply: {error}")))
}

/// Run a served read-only operation on the store's reader connection, in one
/// read transaction (see `SharedState::with_read_op`), so the report neither
/// waits for nor holds up the writer. Only for operations that never write.
fn read_value<T>(
    state: &SharedState,
    operation: impl FnOnce(&rusqlite::Connection) -> Result<T, (String, String)>,
) -> Result<T, (String, String)> {
    state.with_read_op(operation)
}

fn map_ingest_error(error: astrocyte_core::ingest::IngestError) -> (String, String) {
    match error {
        astrocyte_core::ingest::IngestError::Refused(reason) => (
            reason.as_str().into(),
            format!("ingest refused: {}", reason.as_str()),
        ),
        astrocyte_core::ingest::IngestError::Store(error) => ("internal".into(), error.to_string()),
        astrocyte_core::ingest::IngestError::Canon(error) => {
            ("internal".into(), format!("{error:?}"))
        }
    }
}

fn map_statement_error(error: astrocyte_core::statement::StatementError) -> (String, String) {
    (error.code().into(), error.message())
}

fn map_subscription_error(
    error: astrocyte_core::subscription::SubscriptionError,
) -> (String, String) {
    (error.code().into(), error.message())
}

pub(crate) fn map_report_error(error: ReportError) -> (String, String) {
    match error {
        ReportError::Refused(refusal) => (refusal.code().into(), refusal.message()),
        other => ("internal".into(), format!("report: {other:?}")),
    }
}

#[cfg(test)]
#[path = "ops_budget_stamp_tests.rs"]
mod ops_budget_stamp_tests;

#[cfg(test)]
mod multiplier_table_tests;

#[cfg(test)]
mod tests {
    mod runs_summary;
    use std::sync::{Arc, Mutex};

    use fusiform_protocol::{CatalogGetRequest, CatalogGetResponse};
    use serde_json::json;

    use super::*;
    use crate::state::test_state;

    fn cache_test_event(step: &str, session: &str, at: i64, tokens: i64, characters: i64) -> Value {
        json!({"producer":"pi", "producer_ref":step, "session":session,
        "occurred_at_ms":at, "charge_basis":"metered_api", "measurements":[
            {"role":"input", "unit":"token", "kind":"billed", "source":"test", "quantity_units":tokens, "quantity_exponent":0},
            {"role":"input", "unit":"character", "kind":"billed", "source":"test", "quantity_units":characters, "quantity_exponent":0}
        ]})
    }

    #[test]
    fn outside_steps_require_an_explicit_origin_even_with_the_chat_selected() {
        let state = test_state();
        dispatch(
            &state,
            OP_EVENT_INGEST,
            cache_test_event("step", "outside", now_ms(), 42, 0),
        )
        .unwrap();
        let chat = json!({"harness":"pi","session":"outside"});
        for (op, mut params, rows) in [
            (OP_CACHE_SESSIONS, json!({"harness":"pi"}), "sessions"),
            (OP_CACHE_STEPS, chat.clone(), "steps"),
            (OP_STEPS_READ, chat, "rows"),
            (OP_STEPS_READ, json!({}), "rows"),
        ] {
            let schema = operation_params_schema(op);
            assert_eq!(
                dispatch(&state, op, params.clone()).unwrap()[rows],
                json!([])
            );
            params["origin"] = json!("cortexkit");
            assert_eq!(
                dispatch(&state, op, params.clone()).unwrap()[rows],
                json!([])
            );
            params["origin"] = json!("unmanaged");
            let reply = dispatch(&state, op, params.clone()).unwrap();
            assert_eq!(reply[rows].as_array().unwrap().len(), 1, "{op}: {reply}");
            for invalid in [json!(null), json!("all"), json!(["unmanaged"])] {
                params["origin"] = invalid;
                assert!(schema_accepts(&schema, &params).is_err(), "{op}: {params}");
                assert_eq!(
                    dispatch(&state, op, params.clone()).unwrap_err().0,
                    "malformed",
                    "{op}: {params}"
                );
            }
        }
    }

    #[test]
    fn regression_cache_diagnostics_counts_token_units_only() {
        let state = test_state();
        dispatch(
            &state,
            OP_EVENT_INGEST,
            cache_test_event("mixed", "mixed", now_ms(), 12, 50),
        )
        .unwrap();
        let cache = dispatch(
            &state,
            OP_CACHE_STEPS,
            json!({"harness":"pi","session":"mixed","origin":"unmanaged"}),
        )
        .unwrap();
        let feed = dispatch(&state, OP_STEPS_READ, json!({"origin":"unmanaged"})).unwrap();
        assert_eq!(cache["steps"][0]["input"], 12);
        assert_eq!(feed["rows"][0]["input"], 12);
    }

    #[test]
    fn regression_cache_diagnostics_character_read_does_not_make_session_cache_positive() {
        let state = test_state();
        let at = now_ms();
        let mut event = cache_test_event("characters", "mixed", at, 0, 123);
        for measurement in event["measurements"].as_array_mut().unwrap() {
            measurement["role"] = json!("cache_read");
        }
        dispatch(&state, OP_EVENT_INGEST, event).unwrap();
        let reply = dispatch(
            &state,
            OP_CACHE_STEPS,
            json!({"harness":"pi","session":"mixed","origin":"unmanaged"}),
        )
        .unwrap();
        assert_eq!(reply["steps"][0]["cache_read"], 0);
        assert_eq!(reply["steps"][0]["verdict"], "unknown");
    }

    #[test]
    fn regression_cache_diagnostics_mixed_unit_overflow_does_not_stall_feed() {
        let state = test_state();
        let at = now_ms();
        for (step, session, tokens, characters) in [
            ("before", "good", 12, 0),
            ("large", "other", i64::MAX, 1),
            ("after", "good", 13, 0),
        ] {
            dispatch(
                &state,
                OP_EVENT_INGEST,
                cache_test_event(step, session, at, tokens, characters),
            )
            .unwrap();
        }
        let feed = dispatch(&state, OP_STEPS_READ, json!({"origin":"unmanaged"})).unwrap();
        let rows = feed["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 3, "{feed}");
        assert_eq!(rows[1]["input"], i64::MAX);
        assert_eq!(rows[2]["step_ref"], "after");
    }

    #[test]
    fn regression_cache_diagnostics_unrepresentable_token_total_is_omitted() {
        let state = test_state();
        let at = now_ms();
        let mut event = cache_test_event("overflow", "mixed", at, i64::MAX, 50);
        let measurements = event["measurements"].as_array_mut().unwrap();
        for (unit, quantity) in [("token_cache_5m", i64::MAX), ("token_cache_1h", 2)] {
            measurements.push(
                json!({"role":"input", "unit":unit, "kind":"billed", "source":"test",
                "quantity_units":quantity, "quantity_exponent":0}),
            );
        }
        dispatch(&state, OP_EVENT_INGEST, event).unwrap();
        dispatch(
            &state,
            OP_EVENT_INGEST,
            cache_test_event("next", "other", at, 7, 0),
        )
        .unwrap();
        let feed = dispatch(&state, OP_STEPS_READ, json!({"origin":"unmanaged"})).unwrap();
        assert!(feed["rows"][0].get("input").is_none());
        assert_eq!(feed["rows"][0]["step_ref"], "overflow");
        assert_eq!(feed["rows"][1]["input"], 7);
        let cache = dispatch(
            &state,
            OP_CACHE_STEPS,
            json!({"harness":"pi","session":"mixed","origin":"unmanaged"}),
        )
        .unwrap();
        assert!(cache["steps"][0].get("input").is_none());
    }

    #[test]
    fn watermark_requires_both_committed_passes_and_serves_the_lower_value() {
        let state = test_state();
        let principal = Principal::Reserved {
            module_id: "thalamus-harness".into(),
        };
        let watermark =
            || watermark_get(&state, Some(&principal), json!({})).unwrap()["watermark_ms"].clone();
        assert!(watermark().is_null());
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO read_watermark VALUES ('opencode-thalamus',200000,260000)",
                    [],
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        assert!(
            watermark().is_null(),
            "the payer source has no committed complete pass"
        );
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO read_watermark VALUES ('thalamus-payer',100000,160000)",
                    [],
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        assert_eq!(watermark(), json!(100000));
        assert!(state.ordered_write::<()>(|tx| {
            tx.execute("UPDATE read_watermark SET watermark_ms=300000 WHERE source_key='thalamus-payer'",[]).unwrap();
            Err("payer mirror did not commit".into())
        }).is_err());
        assert_eq!(watermark(), json!(100000));
        state.ordered_write(|tx| {
            tx.execute("UPDATE read_watermark SET watermark_ms=300000 WHERE source_key='thalamus-payer'",[]).unwrap();
            Ok(((),true))
        }).unwrap();
        assert_eq!(watermark(), json!(200000));
    }

    /// The clock was set back after both sources had finished a pass. Times
    /// before the stored marks can now belong to logs that nobody has read, so
    /// neither mark may release anything until its source finishes a new pass.
    #[test]
    fn watermark_is_null_while_a_mark_lies_ahead_of_the_clock() {
        const NOW: i64 = 200_000;
        let state = test_state();
        state.set_dispatch_now_for_test(NOW);
        let principal = Principal::Reserved {
            module_id: "thalamus-harness".into(),
        };
        let store = |key: &str, read_at: i64| {
            state
                .ordered_write(|tx| {
                    crate::refresher::read_marks::store_in_tx(tx, key, read_at - 60_000, read_at)?;
                    Ok(((), true))
                })
                .unwrap();
            let served = watermark_get(&state, Some(&principal), json!({})).unwrap();
            assert_eq!(
                state
                    .bus_publications()
                    .staged_watermark_for_test()
                    .as_ref(),
                Some(&served)
            );
            served["watermark_ms"].clone()
        };
        store("opencode-thalamus", 500_000);
        assert_eq!(store("thalamus-payer", 500_000), Value::Null);
        assert_eq!(
            store("opencode-thalamus", NOW),
            Value::Null,
            "the payer rows have not been read since the clock was set back"
        );
        assert_eq!(store("thalamus-payer", NOW - 1), json!(NOW - 60_001));
        assert_eq!(store("opencode-thalamus", NOW + 1), Value::Null);
    }

    #[test]
    fn payer_coverage_counts_exceptions_once_and_reports_live_waits() {
        let state = test_state();
        state
            .ordered_write(|tx| {
                for (kind, identity) in [
                    ("without_payer", "event-a"),
                    ("late", "attempt-a"),
                    ("unmatched_main", "attempt-b"),
                    ("set_aside", "attempt-c"),
                    ("set_aside", "attempt-d"),
                    ("set_aside", "attempt-d"),
                ] {
                    crate::refresher::thalamus_payer_source::count_coverage(tx, kind, identity)?;
                }
                Ok(((), true))
            })
            .unwrap();
        state.set_payer_waiting("pi", 3);
        state.set_payer_waiting("opencode-thalamus", 2);
        let coverage = dispatch(&state, OP_LEDGER_COVERAGE, json!({})).unwrap();
        assert_eq!(
            coverage["thalamus_payer"],
            json!({"transcript_calls_without_payer":1,"late_payer_rows":1,"unmatched_main_rows":1,"set_aside_payer_rows":2,"owner_disagreements":0,"cache_split_mismatches":0,"waiting_calls_by_reader":{"pi":3,"opencode-thalamus":2}})
        );
        state.set_payer_waiting("pi", 0);
        let coverage = dispatch(&state, OP_LEDGER_COVERAGE, json!({})).unwrap();
        assert_eq!(
            coverage["thalamus_payer"]["waiting_calls_by_reader"]["pi"],
            0
        );
    }

    #[test]
    fn correction_ingest_requires_key_and_replays_without_moving_money() {
        let state = test_state();
        let event = dispatch(
            &state,
            OP_EVENT_INGEST,
            json!({
                "producer":"producer", "producer_ref":"correction", "charge_basis":"metered_api",
                "occurred_at_ms":1000, "measurements":[]
            }),
        )
        .unwrap()["event_id"]
            .as_str()
            .unwrap()
            .to_owned();
        state
            .ordered_op_write(|tx| {
                tx.execute(
                    "UPDATE usage_event SET currency='USD' WHERE event_id=?1",
                    [&event],
                )
                .map_err(|error| ("internal".into(), error.to_string()))?;
                Ok((Value::Null, true))
            })
            .unwrap();
        let mut params = json!({"event_id":event, "currency":"USD", "amount_nanos":-25,
            "reason":"refund", "occurred_at_ms":1000});
        assert_eq!(
            dispatch(&state, OP_CORRECTION_INGEST, params.clone())
                .unwrap_err()
                .0,
            "malformed"
        );
        for key in [json!(null), json!(1), json!(""), json!("é".repeat(65))] {
            params["correction_id"] = key;
            assert_eq!(
                dispatch(&state, OP_CORRECTION_INGEST, params.clone())
                    .unwrap_err()
                    .0,
                "malformed"
            );
        }
        params["correction_id"] = json!("caller-key");
        params["operator"] = json!("forged");
        assert_eq!(
            dispatch(&state, OP_CORRECTION_INGEST, params.clone())
                .unwrap_err()
                .0,
            "malformed"
        );
        params.as_object_mut().unwrap().remove("operator");
        let first = dispatch(&state, OP_CORRECTION_INGEST, params.clone()).unwrap();
        assert_eq!(
            dispatch(&state, OP_CORRECTION_INGEST, params.clone()).unwrap(),
            first
        );
        params["amount_nanos"] = json!(-50);
        assert_eq!(
            dispatch(&state, OP_CORRECTION_INGEST, params)
                .unwrap_err()
                .0,
            "correction_id_reused"
        );
        let money = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT count(*),sum(amount_nanos) FROM adjustment",
                    [],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(money, (1, -25));
        let schema = operation_schemas();
        let correction = schema["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["name"] == OP_CORRECTION_INGEST)
            .unwrap();
        assert!(correction["params"]["required"]
            .as_array()
            .unwrap()
            .contains(&json!("correction_id")));
    }

    #[test]
    fn basis_correction_op_refusals_write_no_charges() {
        let state = test_state();
        let event_id = dispatch(&state, OP_EVENT_INGEST, json!({
            "producer":"producer", "producer_lineage":"lineage", "producer_ref":"basis-refusal",
            "charge_basis":"unknown", "occurred_at_ms":10,
            "measurements":[{"role":"input","unit":"token","kind":"raw","source":"usage","quantity_units":1,"quantity_exponent":0}]
        })).unwrap()["event_id"].as_str().unwrap().to_owned();
        for (request, code) in [
            (
                json!({"event_id":"missing","corrected_basis":"metered_api","reason":"evidence"}),
                "not_found",
            ),
            (
                json!({"event_id":event_id,"corrected_basis":"metered_api","reason":""}),
                "malformed",
            ),
            (
                json!({"event_id":event_id,"corrected_basis":"metered_api","reason":"evidence","operator":"forged"}),
                "malformed",
            ),
        ] {
            assert_eq!(
                dispatch(&state, OP_BASIS_CORRECT, request.clone())
                    .unwrap_err()
                    .0,
                code
            );
            let count: i64 = state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT COUNT(*) FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                        [request["event_id"].as_str().unwrap()],
                        |r| r.get(0),
                    )
                    .map_err(|e| e.to_string())
                })
                .unwrap();
            assert_eq!(count, 0);
        }
    }

    #[test]
    fn subscription_set_reply_carries_the_one_way_notice_only_when_backdated() {
        let state = test_state();
        let plan = |provider: &str, effective_from: i64| json!({"account_ref":"acct","provider":provider,"plan_name":"plan","recurring_cost_minor":100,"currency":"USD","amount_exponent":2,"period":"month","effective_from":effective_from});
        let keys = |reply: &Value| {
            reply
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect::<Vec<_>>()
        };
        // The plan fields stay at the top level, as before the two additions.
        let expected_keys = [
            "account_ref",
            "amount_exponent",
            "backdated",
            "coverage_notice",
            "currency",
            "effective_from",
            "effective_to",
            "operator",
            "period",
            "plan_name",
            "provider",
            "recurring_cost_minor",
        ];

        let backdated = dispatch(&state, OP_SUBSCRIPTION_SET, plan("past", 1)).unwrap();
        assert_eq!(keys(&backdated), expected_keys);
        assert_eq!(backdated["backdated"], true);
        assert_eq!(
            backdated["coverage_notice"],
            astrocyte_core::subscription::SET_COVERAGE_NOTICE
        );
        assert_eq!(backdated["effective_from"], 1);
        assert_eq!(backdated["provider"], "past");

        // 2100-01-01T00:00:00Z: after any clock this test runs under.
        let future = dispatch(
            &state,
            OP_SUBSCRIPTION_SET,
            plan("future", 4_102_444_800_000),
        )
        .unwrap();
        assert_eq!(keys(&future), expected_keys);
        assert_eq!(future["backdated"], false);
        assert_eq!(future["coverage_notice"], Value::Null);
    }

    #[test]
    fn basis_correction_op_reaches_all_three_arms() {
        let state = test_state();
        dispatch(&state, OP_SUBSCRIPTION_SET, json!({"account_ref":"acct","provider":"provider","plan_name":"plan","recurring_cost_minor":100,"currency":"USD","amount_exponent":2,"period":"month","effective_from":1})).unwrap();
        let event_id = dispatch(&state, OP_EVENT_INGEST, json!({
            "producer":"producer", "producer_lineage":"lineage", "producer_ref":"basis-success",
            "provider":"provider", "model":"model", "account_ref":"acct",
            "charge_basis":"unknown", "occurred_at_ms":10,
            "measurements":[{"role":"input","unit":"token","kind":"raw","source":"usage","quantity_units":1,"quantity_exponent":0}]
        })).unwrap()["event_id"].as_str().unwrap().to_owned();
        for (basis, outcome, reason) in [
            ("subscription_included", "covered", None),
            ("metered_api", "unpriced", Some("catalog_unconfigured")),
            ("unknown", "unpriced", Some("charge_basis_unknown")),
        ] {
            dispatch(
                &state,
                OP_BASIS_CORRECT,
                json!({"event_id":event_id,"corrected_basis":basis,"reason":"evidence"}),
            )
            .unwrap();
            let actual: (String,String,Option<String>) = state.with_conn(|conn| conn.query_row("SELECT e.charge_basis,p.outcome,p.unpriced_reason FROM usage_event e JOIN priced_charge p USING(event_key) WHERE e.event_id=?1 AND NOT EXISTS (SELECT 1 FROM priced_charge c WHERE c.supersedes=p.charge_key)", [&event_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).map_err(|e|e.to_string())).unwrap();
            assert_eq!(
                actual,
                (basis.into(), outcome.into(), reason.map(str::to_owned))
            );
        }
    }

    struct CoverageCatalog {
        requests: Mutex<Vec<CatalogGetRequest>>,
    }

    impl CoverageCatalog {
        fn new() -> Self {
            Self {
                requests: Mutex::new(Vec::new()),
            }
        }
    }

    impl astrocyte_core::catalog_client::CatalogConnection for CoverageCatalog {
        fn catalog_status(
            &self,
            _: fusiform_protocol::StatusRequest,
        ) -> Result<
            fusiform_protocol::StatusResponse,
            astrocyte_core::catalog_client::CatalogCallError,
        > {
            Ok(
                serde_json::from_value(serde_json::json!({"source": "fake", "catalog_version": 0,
                "model_count": 0, "era_count": 0, "recent_polls": []}))
                .unwrap(),
            )
        }

        fn catalog_get(
            &self,
            request: CatalogGetRequest,
        ) -> Result<CatalogGetResponse, astrocyte_core::catalog_client::CatalogCallError> {
            self.requests.lock().unwrap().push(request.clone());
            if request.at_ms == Some(0) {
                return Err(astrocyte_core::catalog_client::CatalogCallError {
                    code: "no_coverage".into(),
                    message: "fusiform's history begins at 1".into(),
                });
            }
            Err(astrocyte_core::catalog_client::CatalogCallError {
                code: "unexpected_catalog_call".into(),
                message: "covered subscription must not consult fusiform".into(),
            })
        }
    }

    #[test]
    fn operation_surface_is_set_equal_to_the_versioned_artifact() {
        let artifact_value = operation_schemas();
        let artifact = artifact_value["operations"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["name"].as_str().unwrap())
            .collect::<std::collections::BTreeSet<_>>();
        let expected = [
            "allowance.left",
            "budget.release",
            "budget.verdict",
            "budget.withdraw",
            "spend.basis.correct",
            "spend.charge.explain",
            "spend.chargeability.settle",
            "spend.correction.ingest",
            "spend.event.ingest",
            "spend.event.reprice",
            "spend.first_recorded",
            "spend.ledger.coverage",
            "spend.limits.events",
            "spend.limits.media_check",
            "spend.limits.status",
            "spend.limits.subscribe",
            "spend.multiplier.pace",
            "spend.multiplier.recompute",
            "spend.multiplier.report",
            "spend.overview",
            "spend.reconcile",
            "spend.report",
            "spend.share.read",
            "spend.statement.import",
            "spend.subscription.close",
            "spend.subscription.report",
            "spend.subscription.set",
            "spend.workclass.report",
            "usage.cache.sessions",
            "usage.cache.steps",
            "usage.runs.list",
            "usage.runs.rows",
            "usage.runs.detail",
            "usage.runs.subscribe",
            "spend.quota.history",
            "usage.speed.read",
            "usage.steps.read",
            "usage.steps.summary",
            "usage.steps.hosts",
            "usage.steps.context",
            "usage.steps.subscribe",
            "watermark.get",
            "restore.here",
        ]
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(artifact, expected);
        // Set equality is the assertion, not the size: a count alone
        // passes on a wrong set of the right size, so an operation renamed or
        // swapped fails here even though the total is unchanged.
        assert_eq!(expected.len(), PUBLIC_OPERATION_NAMES.len());
    }

    /// Every name must reach ITS OWN handler, which is a different claim from
    /// reaching some handler. Binding a name to the wrong function leaves all
    /// the other fences intact and green: the surface has the same size, the
    /// artifact set still matches, the manifest still publishes the operation
    /// as a write, and a refusal still comes back, just from the wrong code.
    ///
    /// The probe is an unknown field, which every request type on this surface
    /// denies. A handler must answer it with the refusal of its own decode
    /// step. No two of those refusals are the same, so a name bound to another
    /// operation's handler gives the wrong one.
    #[test]
    fn every_operation_name_reaches_its_own_handler() {
        let state = test_state();
        let hold_only = json!({"hold_id":"example"});
        // A verdict naming a hold still needs a request id; a release doesn't.
        assert_eq!(
            dispatch(&state, OP_VERDICT, hold_only.clone()),
            Err(("malformed".into(), "request_id".into()))
        );
        assert_eq!(
            dispatch(&state, OP_BUDGET_RELEASE, hold_only),
            Ok(json!({"released": false}))
        );
        let probe = json!({"astrocyte_probe": true});
        // A share is decoded only on the route of another computer.
        assert_eq!(
            dispatch(&state, OP_SHARE_READ, probe.clone()),
            Err((
                "not_permitted".into(),
                "Share reads require a computer peer".into()
            ))
        );
        let mut refusals = std::collections::BTreeMap::new();
        for name in PUBLIC_OPERATION_NAMES {
            // A budget refusal names only the member at fault, so these three
            // are told apart above instead.
            if name == OP_SHARE_READ || is_budget_operation(name) {
                continue;
            }
            let refusal = decode_step(name, probe.clone())
                .expect_err("an unknown field is refused by every request type on this surface");
            assert_eq!(
                dispatch(&state, name, probe.clone()),
                Err(refusal.clone()),
                "{name}"
            );
            if let Some(other) = refusals.insert(refusal, name) {
                panic!("{name} and {other} refuse in the same words, so a swap between them would pass unnoticed");
            }
        }
        let rows = state
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(rows, 0, "malformed dispatches must not store events");
    }

    /// Runs the decode step of the operation's handler and keeps its refusal.
    fn decode_step(name: &str, params: Value) -> Result<(), decode::Refusal> {
        use crate::{runs_feed, speed, spend_limits_feed, step_feed};
        match name {
            OP_VERDICT => decode::verdict(&params).map(drop),
            OP_BUDGET_RELEASE => decode::budget_release(params).map(drop),
            OP_BUDGET_WITHDRAW => decode::budget_withdraw(params).map(drop),
            OP_LIMITS_STATUS => spend_limits_feed::decode_status(params).map(drop),
            OP_ALLOWANCE_LEFT => spend_limits_feed::decode_allowance_left(params).map(drop),
            OP_LIMITS_MEDIA_CHECK => decode::media_check(params).map(drop),
            OP_LIMITS_EVENTS => spend_limits_feed::decode_events(params).map(drop),
            OP_LIMITS_SUBSCRIBE => spend_limits_feed::decode_subscribe(params).map(drop),
            OP_REPORT => decode::report(params).map(drop),
            OP_FIRST_RECORDED => decode::first_recorded(params).map(drop),
            OP_OVERVIEW => overview::decode(params).map(drop),
            OP_EVENT_INGEST => decode::event_ingest(params).map(drop),
            OP_CORRECTION_INGEST => decode::correction_ingest(params).map(drop),
            OP_CHARGEABILITY_SETTLE => decode::chargeability_settle(params).map(drop),
            OP_STATEMENT_IMPORT => decode::statement_import(params).map(drop),
            OP_SUBSCRIPTION_SET => decode::subscription_set(params).map(drop),
            OP_SUBSCRIPTION_CLOSE => decode::subscription_close(params).map(drop),
            OP_SUBSCRIPTION_REPORT => decode::subscription_report(params).map(drop),
            OP_WORKCLASS_REPORT => decode::workclass_report(params).map(drop),
            OP_LEDGER_COVERAGE => decode::ledger_coverage(params).map(drop),
            OP_CHARGE_EXPLAIN => decode::charge_explain(params).map(drop),
            OP_RECONCILE => decode::reconcile(params).map(drop),
            OP_EVENT_REPRICE => decode::event_reprice(params).map(drop),
            OP_BASIS_CORRECT => decode::basis_correct(params).map(drop),
            OP_MULTIPLIER_REPORT => decode::multiplier_report(params).map(drop),
            OP_MULTIPLIER_PACE => decode::multiplier_pace(params).map(drop),
            OP_MULTIPLIER_RECOMPUTE => decode::multiplier_recompute(params).map(drop),
            OP_CACHE_SESSIONS => decode::cache_sessions(params).map(drop),
            OP_CACHE_STEPS => decode::cache_steps(params).map(drop),
            OP_RUNS_LIST => decode::runs_list(params).map(drop),
            OP_RUNS_ROWS => decode::runs_rows(params).map(drop),
            OP_RUNS_DETAIL => decode::runs_detail(params).map(drop),
            OP_RUNS_SUBSCRIBE => runs_feed::Request::decode(params).map(drop),
            OP_QUOTA_HISTORY => decode::quota_history(params).map(drop),
            OP_STEPS_SUBSCRIBE => step_feed::decode_subscribe(params).map(drop),
            OP_STEPS_READ => step_feed::decode_read(params).map(drop),
            OP_STEPS_SUMMARY => step_feed::decode_summary(params).map(drop),
            OP_STEPS_HOSTS => step_feed::hosts::decode(params).map(drop),
            OP_STEPS_CONTEXT => step_feed::decode_context(params).map(drop),
            OP_SPEED_READ => speed::decode_read(params).map(drop),
            OP_RESTORE_HERE => decode::restore_here(params),
            OP_WATERMARK_GET => decode::watermark(params).map(drop),
            other => panic!("{other} has no decode step"),
        }
    }

    /// Valid params for one operation, plus one params value both the decoder
    /// and the published schema must refuse.
    struct SchemaSamples {
        name: &'static str,
        /// The first sample names exactly the schema's required members; the
        /// samples together name every member the schema lists.
        valid: Vec<Value>,
        refused: Value,
    }

    fn schema_samples() -> Vec<SchemaSamples> {
        let sample = |name, valid, refused| SchemaSamples {
            name,
            valid,
            refused,
        };
        let mut fleet_overview = overview::params();
        fleet_overview["computers"] = json!("fleet");
        fleet_overview["compare_grain"] = json!("hour");
        let mut shared_credit_overview = fleet_overview.clone();
        shared_credit_overview["credit_history"] = json!("shared");
        fleet_overview["where"] = json!({"origin":["unmanaged"],"model":[null,"sample"]});
        vec![
            sample(
                OP_VERDICT,
                vec![
                    json!({"request_id":"minimal", "kind":"model"}),
                    json!({"request_id":"strict", "kind":"model", "strict_placement":true}),
                    json!({"request_id":"runner", "kind":"model", "credential_id":"sign-in",
                        "est_cost_nanos":1, "run_id":"opaque run id"}),
                    json!({"request_id":"whole-task", "kind":"model", "est_cost_nanos":3000000, "est_covers":"run"}),
                    json!({"request_id":"zero", "kind":"model", "est_cost_nanos":0}),
                    json!({"request_id":"no-card", "kind":"embedding", "est_cost_nanos":1, "card":"never"}),
                    json!({"request_id":"x".repeat(128), "kind":"connector", "est_cost_nanos":MAX_NANOS,
                        "agent_id":"agent", "project_id":"project", "credential_id":"sign-in", "decision_id":"route", "hold_id":"hold"}),
                    json!({"request_id":"example-stack", "kind":"media", "est_cost_nanos":0,
                        "max_cost_nanos":1, "media":{"kind":"speech", "use":"stack",
                            "provider":"example-provider", "model":"example-model", "output":"one greeting"}}),
                ],
                json!({"request_id":"newline\n", "kind":"model", "est_cost_nanos":0}),
            ),
            sample(
                OP_BUDGET_RELEASE,
                vec![
                    json!({"hold_id":"hold"}),
                    json!({"hold_id":"hold", "ended_run_id":"opaque run id"}),
                    json!({"hold_id":"hold", "nothing_sent":true}),
                ],
                json!({"hold_id":"hold", "nothing_sent":false}),
            ),
            sample(
                OP_BUDGET_WITHDRAW,
                vec![json!({"request_id":"example-search"})],
                json!({"request_id":"has spaces"}),
            ),
            sample(
                OP_LIMITS_STATUS,
                vec![
                    json!({}),
                    json!({"view":"budgets"}),
                    json!({"view":"sign_ins"}),
                    json!({"view":"period"}),
                ],
                json!({"view":null}),
            ),
            sample(OP_SPEED_READ, vec![json!({})], json!({"window_ms":1})),
            sample(OP_RESTORE_HERE, vec![json!({})], json!({"replace":true})),
            sample(
                OP_STEPS_SUMMARY,
                vec![
                    json!({"sessions":[]}),
                    json!({"sessions":["chat"],"limit":50}),
                    json!({"sessions":["chat"],"version":1}),
                    json!({"sessions":["chat"],"version":2}),
                ],
                json!({"sessions":"chat"}),
            ),
            sample(
                OP_STEPS_CONTEXT,
                vec![
                    json!({"harness":"pi","session":"chat"}),
                    json!({"harness":"pi","session":"chat","origin":"unmanaged","limit":500}),
                    json!({"harness":"pi","session":"chat","before":r#"s1:{"harness":"pi","session":"chat","origin":"cortexkit","history":1}"#}),
                ],
                json!({"session":"chat"}),
            ),
            sample(
                OP_STEPS_HOSTS,
                vec![
                    json!({"session":"chat"}),
                    json!({"session":"chat","origin":"unmanaged"}),
                ],
                json!({"session":""}),
            ),
            sample(
                OP_ALLOWANCE_LEFT,
                vec![json!({"credentials":["example-key"]})],
                json!({"credentials":[42]}),
            ),
            sample(
                OP_LIMITS_MEDIA_CHECK,
                vec![
                    json!({"agent_id":"example-agent"}),
                    json!({"agent_id":"example-agent","project_id":"example-project"}),
                ],
                json!({"project_id":"example-project"}),
            ),
            sample(OP_LIMITS_SUBSCRIBE, vec![json!({})], json!({"unknown":1})),
            sample(
                OP_LIMITS_EVENTS,
                vec![
                    json!({}),
                    json!({"after":"c0","limit":200}),
                    json!({"after":null,"limit":null}),
                    json!({"newest":true}),
                    json!({"newest":true,"limit":null}),
                ],
                json!({"newest":true,"after":null}),
            ),
            sample(
                OP_REPORT,
                vec![
                    json!({"grouping": [], "grain": "day", "timezone": "UTC"}),
                    json!({"grouping": ["provider", "model"], "grain": "day", "timezone": "UTC", "computers": "this"}),
                    json!({"grouping": ["producer", "model"], "grain": "hour", "timezone": "UTC", "from_ms": 0, "to_ms": 1, "where": {"work_class": [null, "review"]}}),
                    json!({"grouping": [], "grain": "day", "timezone": "UTC", "from_ms": null, "to_ms": null}),
                    json!({"grouping": [], "grain": "day", "timezone": "UTC", "computers": "fleet", "credit_history": "shared"}),
                ],
                json!({"grouping": "provider", "grain": "day", "timezone": "UTC"}),
            ),
            sample(
                OP_FIRST_RECORDED,
                vec![
                    json!({}),
                    json!({"computers": "fleet", "origin": "unmanaged"}),
                ],
                json!({"origin": null}),
            ),
            sample(
                OP_OVERVIEW,
                vec![overview::params(), fleet_overview, shared_credit_overview],
                json!({"timezone": "UTC", "current": null}),
            ),
            sample(
                OP_EVENT_INGEST,
                vec![
                    json!({"producer": "p", "producer_ref": "schema-minimal"}),
                    json!({
                        "producer": "p", "producer_lineage": "l", "producer_ref": "schema-full",
                        "prior_event_ref": "prior", "harness": "h", "project_root": "/work",
                        "session": "s", "run_ref": "run", "work_class": "w",
                        "occurred_at_ms": 10, "emitted_at_ms": 11, "terminal_status": "ok",
                        "attempt_ordinal": 4_294_967_295_u32, "vendor_request_id": "v",
                        "provider": "openai", "model": "gpt", "account_ref": "a",
                        "auth_selection": "key", "charge_basis": "subscription_included",
                        "budget_request_id": "req-a", "owner": {"agent_id": "agent-a", "project_id": "project-a"},
                        "measurements": [
                            {"role": "input", "unit": "token", "kind": "raw", "source": "usage",
                             "quantity_units": 1, "quantity_exponent": -2_147_483_648_i32},
                            {"role": "output", "unit": "token", "kind": "raw", "source": "usage",
                             "quantity_units": null, "quantity_exponent": null},
                            {"role": "output", "unit": "token", "kind": "raw", "source": "usage"}
                        ]
                    }),
                    json!({
                        "producer": "p", "producer_lineage": null, "producer_ref": "schema-nulls",
                        "prior_event_ref": null, "harness": null, "project_root": null,
                        "session": null, "run_ref": null, "work_class": null,
                        "occurred_at_ms": null, "emitted_at_ms": null, "terminal_status": null,
                        "attempt_ordinal": null, "vendor_request_id": null, "provider": null,
                        "model": null, "account_ref": null, "auth_selection": null,
                        "budget_request_id": null, "owner": null,
                        "charge_basis": "unknown", "measurements": []
                    }),
                ],
                json!({"producer": "p", "producer_ref": "schema-bad", "charge_basis": "metered_api", "occurred_at_ms": "10"}),
            ),
            sample(
                OP_CORRECTION_INGEST,
                vec![
                    json!({"correction_id": "k", "event_id": "e", "currency": "USD", "amount_nanos": -25, "reason": "refund", "occurred_at_ms": 1000}),
                    json!({"correction_id": "k", "event_id": "e", "currency": "USD", "amount_nanos": 25, "reason": "goodwill", "occurred_at_ms": 0, "note": "n"}),
                    json!({"correction_id": "k", "event_id": "e", "currency": "USD", "amount_nanos": 25, "reason": "write_off", "occurred_at_ms": 0, "note": null}),
                ],
                json!({"correction_id": "k", "event_id": "e", "currency": "USD", "amount_nanos": "25", "reason": "refund", "occurred_at_ms": 1000}),
            ),
            sample(
                OP_CHARGEABILITY_SETTLE,
                vec![
                    json!({"event_id": "e", "to_state": "billed", "reason": "r"}),
                    json!({"event_id": "e", "to_state": "written_off", "reason": "r"}),
                    json!({"event_id": "e", "to_state": "unbillable", "reason": "r"}),
                ],
                json!({"event_id": "e", "to_state": 1, "reason": "r"}),
            ),
            sample(
                OP_STATEMENT_IMPORT,
                vec![json!({
                    "path": "astrocyte-schema-probe-does-not-exist.csv", "provider": "openai",
                    "account_ref": "a", "period_start": 0, "period_end": 100,
                    "amount_exponent": 2, "currency": "USD"
                })],
                json!({
                    "path": "astrocyte-schema-probe-does-not-exist.csv", "provider": "openai",
                    "account_ref": "a", "period_start": 0, "period_end": 100,
                    "amount_exponent": "2", "currency": "USD"
                }),
            ),
            sample(
                OP_SUBSCRIPTION_SET,
                vec![
                    json!({"account_ref": "acct", "provider": "provider", "plan_name": "plan", "recurring_cost_minor": 100, "currency": "USD", "amount_exponent": 2, "period": "month", "effective_from": 1}),
                    json!({"account_ref": "acct2", "provider": "provider", "plan_name": "plan", "recurring_cost_minor": 1200, "currency": "USD", "amount_exponent": 2, "period": "year", "effective_from": 1}),
                ],
                json!({"account_ref": "acct", "provider": "provider", "plan_name": "plan", "recurring_cost_minor": "100", "currency": "USD", "amount_exponent": 2, "period": "month", "effective_from": 1}),
            ),
            sample(
                OP_SUBSCRIPTION_CLOSE,
                vec![json!({"account_ref": "acct", "provider": "provider", "effective_to": 10})],
                json!({"account_ref": "acct", "provider": "provider", "effective_to": "10"}),
            ),
            // The three report requests have no members, so there is no member
            // to give a wrong type; the refused sample is an unknown member.
            sample(
                OP_SUBSCRIPTION_REPORT,
                vec![json!({})],
                json!({"astrocyte_probe": 1}),
            ),
            sample(
                OP_WORKCLASS_REPORT,
                vec![json!({})],
                json!({"astrocyte_probe": 1}),
            ),
            sample(
                OP_LEDGER_COVERAGE,
                vec![json!({})],
                json!({"astrocyte_probe": 1}),
            ),
            sample(
                OP_CHARGE_EXPLAIN,
                vec![json!({"event_id": "no-such-event"})],
                json!({"event_id": 1}),
            ),
            sample(
                OP_RECONCILE,
                vec![json!({"statement_id": "no-such-statement"})],
                json!({"statement_id": 1}),
            ),
            sample(
                OP_EVENT_REPRICE,
                vec![json!({"event_id": "no-such-event"})],
                json!({"event_id": true}),
            ),
            sample(
                OP_BASIS_CORRECT,
                vec![
                    json!({"event_id": "no-such-event", "corrected_basis": "unknown", "reason": "evidence"}),
                    json!({"event_id": "no-such-event", "corrected_basis": "metered_api", "reason": "evidence"}),
                    json!({"event_id": "no-such-event", "corrected_basis": "subscription_included", "reason": "evidence"}),
                ],
                json!({"event_id": "no-such-event", "corrected_basis": 2, "reason": "evidence"}),
            ),
            sample(
                OP_MULTIPLIER_REPORT,
                vec![
                    json!({"from_ms": 0, "to_ms": 10}),
                    json!({"from_ms": i64::MIN, "to_ms": i64::MAX}),
                    json!({"from_ms": 0, "to_ms": 10, "view": "table"}),
                ],
                json!({"from_ms": "0", "to_ms": 10}),
            ),
            sample(
                OP_MULTIPLIER_PACE,
                vec![
                    json!({"quota_provider": "claude", "from_ms": 1, "to_ms": 2}),
                    json!({"quota_provider": "claude", "plan": "anthropic/max_20x", "pool": "primary", "from_ms": 1, "to_ms": 2}),
                    json!({"quota_provider": "claude", "plan": null, "pool": null, "from_ms": 1, "to_ms": 2}),
                ],
                json!({"quota_provider": "claude", "from_ms": 1.5, "to_ms": 2}),
            ),
            sample(
                OP_MULTIPLIER_RECOMPUTE,
                vec![
                    json!({"observation_day": "2024-10-05"}),
                    json!({"observation_day": "2024-10-05", "quota_provider": "unknown"}),
                    json!({"observation_day": "2024-10-05", "quota_provider": null}),
                ],
                json!({"observation_day": 20_241_005}),
            ),
            sample(
                OP_CACHE_SESSIONS,
                vec![
                    json!({}),
                    json!({"origin": "unmanaged"}),
                    json!({"since_ms": null, "harness": "codex", "limit": 5}),
                    json!({"since_ms": null, "harness": null, "limit": null}),
                ],
                json!({"limit": -1}),
            ),
            sample(
                OP_CACHE_STEPS,
                vec![
                    json!({"harness": "opencode", "session": "s"}),
                    json!({"harness": "pi", "session": "s", "origin": "cortexkit"}),
                    json!({"harness": "pi", "session": "s", "limit": 3, "after_cursor": 7}),
                    json!({"harness": "pi", "session": "s", "limit": null, "after_cursor": null}),
                    json!({"harness": "broca", "session": "s", "before_cursor": 7}),
                    json!({"harness":"pi","session":"s","view":"bars","origin":"unmanaged","before_cursor":7}),
                ],
                json!({"harness": "pi", "session": 1}),
            ),
            sample(
                OP_STEPS_SUBSCRIBE,
                vec![
                    json!({}),
                    json!({"harness": "pi", "session": "s"}),
                    json!({"harness": null, "session": null}),
                    json!({"harness": "pi"}),
                ],
                json!({"after": "c0"}),
            ),
            sample(
                OP_RUNS_SUBSCRIBE,
                vec![json!({"v":2})],
                json!({"v":2,"after":"old"}),
            ),
            sample(
                OP_STEPS_READ,
                vec![
                    json!({}),
                    json!({"origin": "unmanaged"}),
                    json!({"after": "c0", "limit": 5}),
                    json!({"view":"changes", "after":"c0"}),
                    json!({"view":"changes", "after":"c0", "version":1}),
                    json!({"view":"changes", "after":"c0", "version":2}),
                    json!({"view":"changes", "after":"c1", "until":"c5", "limit":1}),
                    json!({"after": null, "limit": null}),
                    json!({"harness": "pi", "session": "s", "limit": 2}),
                    json!({"harness": null, "session": null}),
                    json!({"session": "s"}),
                ],
                json!({"limit": -1}),
            ),
            sample(
                OP_RUNS_LIST,
                vec![
                    json!({"v":2,"from_ms":0,"to_ms":1}),
                    json!({"v":2,"from_ms":0,"to_ms":1,"limit":50,"after":null}),
                    json!({"v":2,"from_ms":0,"to_ms":1,"where":{"status":["stopped"]},"include_unmanaged":true,"computers":"this"}),
                    json!({"v":2,"from_ms":0,"to_ms":1,"computers":"fleet","credit_history":"shared"}),
                ],
                json!({"v":2,"from_ms":"bad","to_ms":1}),
            ),
            sample(
                OP_QUOTA_HISTORY,
                vec![
                    json!({"from_ms":0,"to_ms":1,"grain":"hour"}),
                    json!({"from_ms":0,"to_ms":1,"grain":"day","quota_providers":["claude"],"computers":"this"}),
                    json!({"from_ms":0,"to_ms":1,"grain":"day","quota_providers":null}),
                ],
                json!({"from_ms":0,"to_ms":1,"grain":"week"}),
            ),
            sample(
                OP_RUNS_ROWS,
                vec![
                    json!({"v":2,"keys":[],"from_ms":0,"to_ms":1}),
                    json!({"v":2,"keys":[{"computer":"fixture","kind":"job","id":{"job_kind":"seat","id":"attempt"}},{"computer":"fixture","kind":"run","id":{"runner":"thalamus","turn_id":"turn"}}],"from_ms":0,"to_ms":1,"where":{"status":["running"]},"include_unmanaged":true}),
                ],
                json!({"v":2,"keys":[{"computer":"fixture","kind":"run","id":{"runner":"thalamus","run_id":"wrong"}}],"from_ms":0,"to_ms":1}),
            ),
            sample(
                OP_RUNS_DETAIL,
                vec![
                    json!({"v":2,"key":{"computer":"fixture","kind":"run","id":{"runner":"thalamus","turn_id":"turn"}}}),
                    json!({"v":2,"key":{"computer":"fixture","kind":"job","id":{"job_kind":"seat","id":"attempt"}},"limit":200,"after":null}),
                    json!({"v":2,"key":{"computer":"fixture","kind":"run","id":{"runner":"broca","run_id":"run"}},"from_ms":0,"to_ms":1,"computers":"this"}),
                    json!({"v":2,"key":{"computer":"fixture","kind":"run","id":{"runner":"broca","run_id":"run"}},"view":"summary"}),
                    json!({"v":2,"key":{"computer":"fixture","kind":"run","id":{"runner":"broca","run_id":"run"}},"computers":"fleet","credit_history":"shared"}),
                ],
                json!({"v":2,"key":{"computer":"fixture","kind":"run","id":{"runner":"broca","turn_id":"wrong"}}}),
            ),
            // Watermark has no request members, so an unknown member is the
            // refusal sample, matching the capability's vectors.
            sample(
                OP_WATERMARK_GET,
                vec![json!({})],
                json!({"module": "another-module"}),
            ),
        ]
    }

    /// Checks `value` against a schema. It covers only the schema words and
    /// patterns the operations use, and an unknown word or pattern is an error,
    /// so a schema can never pass here because this checker ignored part of it.
    pub(super) fn schema_accepts(schema: &Value, value: &Value) -> Result<(), String> {
        let schema = schema.as_object().expect("a schema is an object");
        for keyword in schema.keys() {
            assert!(
                [
                    "type",
                    "enum",
                    "minimum",
                    "maximum",
                    "minLength",
                    "maxLength",
                    "pattern",
                    "properties",
                    "required",
                    "additionalProperties",
                    "items",
                    "prefixItems",
                    "minItems",
                    "maxItems",
                    "uniqueItems",
                    "description",
                    "allOf",
                    "oneOf",
                    "not",
                ]
                .contains(&keyword.as_str()),
                "the schema checker does not understand {keyword:?}"
            );
        }
        if schema
            .get("not")
            .is_some_and(|s| schema_accepts(s, value).is_ok())
        {
            return Err("matched a forbidden shape".into());
        }
        if let Some(choices) = schema.get("oneOf") {
            if choices
                .as_array()
                .unwrap()
                .iter()
                .filter(|s| schema_accepts(s, value).is_ok())
                .count()
                != 1
            {
                return Err("expected one matching alternative".into());
            }
        }
        if let Some(shapes) = schema.get("allOf") {
            for shape in shapes.as_array().unwrap() {
                schema_accepts(shape, value)?;
            }
        }
        if let Some(types) = schema.get("type") {
            let types: Vec<&str> = match types {
                Value::String(single) => vec![single.as_str()],
                Value::Array(many) => many.iter().map(|t| t.as_str().unwrap()).collect(),
                other => panic!("type {other} is neither a name nor a list"),
            };
            let matches = |kind: &str| match kind {
                "string" => value.is_string(),
                "integer" => value.is_i64() || value.is_u64(),
                "number" => value.is_number(),
                "boolean" => value.is_boolean(),
                "null" => value.is_null(),
                "object" => value.is_object(),
                "array" => value.is_array(),
                other => panic!("unknown type name {other}"),
            };
            if !types.iter().any(|kind| matches(kind)) {
                return Err(format!("{value} is not of type {types:?}"));
            }
        }
        if let Some(allowed) = schema.get("enum") {
            if !allowed.as_array().unwrap().contains(value) {
                return Err(format!("{value} is not one of {allowed}"));
            }
        }
        if let Some(items) = value.as_array() {
            let length = u64::try_from(items.len()).unwrap();
            if let Some(minimum) = schema.get("minItems").and_then(Value::as_u64) {
                if length < minimum {
                    return Err(format!("array has fewer than {minimum} items"));
                }
            }
            if let Some(maximum) = schema.get("maxItems").and_then(Value::as_u64) {
                if length > maximum {
                    return Err(format!("array exceeds {maximum} items"));
                }
            }
        }
        let as_integer = |number: &Value| -> Option<i128> {
            number
                .as_i64()
                .map(i128::from)
                .or_else(|| number.as_u64().map(i128::from))
        };
        if let Some(number) = as_integer(value) {
            if let Some(minimum) = schema.get("minimum") {
                if number < as_integer(minimum).unwrap() {
                    return Err(format!("{value} is below {minimum}"));
                }
            }
            if let Some(maximum) = schema.get("maximum") {
                if number > as_integer(maximum).unwrap() {
                    return Err(format!("{value} is above {maximum}"));
                }
            }
        }
        if let Some(text) = value.as_str() {
            if let Some(pattern) = schema.get("pattern") {
                match pattern.as_str() {
                    Some("^[!-~]+(?![\\s\\S])") => {
                        if text.is_empty()
                            || !text.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
                        {
                            return Err(format!("{value} is not printable ASCII"));
                        }
                    }
                    Some(NOT_BLANK) => {
                        if text.chars().all(char::is_whitespace) {
                            return Err(format!("{value} is blank"));
                        }
                    }
                    Some(RUN_ID_PATTERN) => {
                        if text.chars().any(char::is_control) {
                            return Err(format!("{value} contains a control character"));
                        }
                    }
                    Some(share_read::MONTH_PATTERN) => {
                        if text
                            .parse::<astrocyte_core::report::allowances::shared::Month>()
                            .is_err()
                        {
                            return Err(format!("{value} is not a canonical calendar month"));
                        }
                    }
                    _ => panic!("the schema checker does not understand the pattern {pattern}"),
                }
            }
            let length = u64::try_from(text.chars().count()).unwrap();
            if let Some(minimum) = schema.get("minLength").and_then(Value::as_u64) {
                if length < minimum {
                    return Err(format!("{value} is shorter than {minimum}"));
                }
            }
            if let Some(maximum) = schema.get("maxLength").and_then(Value::as_u64) {
                if length > maximum {
                    return Err(format!("{value} is longer than {maximum}"));
                }
            }
        }
        if let Some(members) = value.as_object() {
            let properties = schema.get("properties").and_then(Value::as_object);
            for required in schema
                .get("required")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let required = required.as_str().unwrap();
                if !members.contains_key(required) {
                    return Err(format!("{value} lacks required member {required}"));
                }
            }
            for (member, member_value) in members {
                match properties.and_then(|properties| properties.get(member)) {
                    Some(member_schema) => schema_accepts(member_schema, member_value)
                        .map_err(|error| format!("{member}: {error}"))?,
                    None => match schema.get("additionalProperties") {
                        Some(Value::Bool(false)) => {
                            return Err(format!("{member} is not a listed member"))
                        }
                        None | Some(Value::Bool(true)) => {}
                        Some(additional @ Value::Object(_)) => {
                            schema_accepts(additional, member_value)
                                .map_err(|error| format!("{member}: {error}"))?
                        }
                        Some(other) => panic!("additionalProperties {other} is not supported"),
                    },
                }
            }
        }
        if let Some(elements) = value.as_array() {
            if schema.get("uniqueItems") == Some(&Value::Bool(true)) {
                let mut seen = std::collections::BTreeSet::new();
                if elements
                    .iter()
                    .any(|element| !seen.insert(element.to_string()))
                {
                    return Err("array items are not distinct".into());
                }
            }
            let prefix = schema
                .get("prefixItems")
                .map(|items| items.as_array().unwrap());
            for (index, element) in elements.iter().enumerate() {
                if let Some(items) = prefix
                    .and_then(|items| items.get(index))
                    .or_else(|| schema.get("items"))
                {
                    schema_accepts(items, element)
                        .map_err(|error| format!("[{index}]: {error}"))?;
                }
            }
        }
        Ok(())
    }

    #[test]
    fn report_filter_schema_requires_lists_of_strings_or_null() {
        let schema = operation_params_schema(OP_REPORT);
        for filter in [
            json!({"model":"alpha"}),
            json!({"model":[1]}),
            json!({"model":[{}]}),
        ] {
            let request = json!({"grouping":[],"grain":"day","timezone":"UTC","where":filter});
            assert!(schema_accepts(&schema, &request).is_err(), "{request}");
            assert!(decode_step(OP_REPORT, request).is_err());
        }
    }

    #[test]
    fn runs_requests_without_version_two_are_refused_naming_it() {
        let state = test_state();
        for (name, params) in [
            (OP_RUNS_LIST, json!({"from_ms":0,"to_ms":300})),
            (
                OP_RUNS_DETAIL,
                json!({"key":{"kind":"session","harness":"pi","session":"fixture"}}),
            ),
            (OP_RUNS_SUBSCRIBE, json!({})),
        ] {
            let schema = operation_params_schema(name);
            for version in [None, Some(json!(1)), Some(json!(3)), Some(json!("2"))] {
                for computers in [None, Some("fleet")] {
                    let mut params = params.clone();
                    if let Some(version) = &version {
                        params["v"] = version.clone();
                    }
                    if let Some(computers) = computers {
                        params["computers"] = json!(computers);
                    }
                    assert!(schema_accepts(&schema, &params).is_err(), "{name} {params}");
                    let (code, message) = dispatch(&state, name, params.clone()).unwrap_err();
                    assert_eq!(code, "invalid_request", "{name} {params}");
                    assert!(message.contains("v: 2"), "{name} {params}: {message}");
                }
            }
        }
    }

    #[test]
    fn run_key_schema_and_decoder_agree_on_blank_text() {
        let job = json!({"computer":"box","kind":"job","id":{"job_kind":"seat","id":"attempt"}});
        let broca = json!({"computer":"box","kind":"run","id":{"runner":"broca","run_id":"run"}});
        let turn =
            json!({"computer":"box","kind":"run","id":{"runner":"thalamus","turn_id":"turn"}});
        let members = [
            (&job, "/computer"),
            (&job, "/id/id"),
            (&broca, "/computer"),
            (&broca, "/id/run_id"),
            (&turn, "/id/turn_id"),
        ];
        // The next-line character is blank and the byte-order mark is not,
        // which is where `\s` in a JSON Schema pattern says otherwise.
        for (text, accepted) in [
            ("", false),
            (" ", false),
            ("\t\r\n", false),
            ("\u{85}\u{a0}\u{3000}", false),
            ("run", true),
            (" run ", true),
            ("\u{feff}", true),
        ] {
            for (key, member) in members {
                let mut key = key.clone();
                *key.pointer_mut(member).unwrap() = json!(text);
                for (name, params) in [
                    (OP_RUNS_DETAIL, json!({"v":2,"key":key})),
                    (
                        OP_RUNS_ROWS,
                        json!({"v":2,"keys":[key],"from_ms":0,"to_ms":1}),
                    ),
                ] {
                    let schema = operation_params_schema(name);
                    assert_eq!(
                        schema_accepts(&schema, &params).is_ok(),
                        accepted,
                        "{name} schema {params}"
                    );
                    assert_eq!(
                        decode_step(name, params.clone()).is_ok(),
                        accepted,
                        "{name} decoder {params}"
                    );
                }
            }
        }
    }

    #[test]
    fn allowance_left_schema_and_decoder_agree_on_credential_count() {
        let schema = operation_params_schema(OP_ALLOWANCE_LEFT);
        for (len, accepted) in [(0, false), (1, true), (64, true), (65, false)] {
            let params = json!({"credentials": vec!["example-key"; len]});
            assert_eq!(schema_accepts(&schema, &params).is_ok(), accepted);
            assert_eq!(decode_step(OP_ALLOWANCE_LEFT, params).is_ok(), accepted);
        }
    }

    #[test]
    fn step_changes_require_an_after_and_never_tolerate_a_session_or_origin() {
        let schema = operation_params_schema(OP_STEPS_READ);
        let state = test_state();
        for value in [
            json!({"view":"changes"}),
            json!({"view":"changes", "after":null}),
            json!({"view":"changes", "after":"c0", "session":null}),
            json!({"view":"changes", "after":"c0", "harness":"pi", "session":"s"}),
            json!({"view":"changes", "after":"c0", "origin":"unmanaged"}),
            json!({"view":"changes", "after":"c0", "origin":"cortexkit"}),
            json!({"view":"other", "after":"c0"}),
            json!({"view":null, "after":"c0"}),
            json!({"after":"c0", "until":"c2"}),
        ] {
            assert!(schema_accepts(&schema, &value).is_err(), "{value}");
            assert!(
                decode_step(OP_STEPS_READ, value.clone()).is_err(),
                "{value}"
            );
            assert_eq!(
                dispatch(&state, OP_STEPS_READ, value.clone())
                    .unwrap_err()
                    .0,
                "malformed",
                "{value}"
            );
        }
    }

    /// The published params schema of every operation and the request type
    /// its handler decodes agree: on valid samples, on a wrong-typed member,
    /// on which members are required, and on which members exist at all. A
    /// schema that is looser or tighter than its decoder fails one of these.
    #[test]
    fn every_operation_schema_agrees_with_its_decoder() {
        let artifact = operation_schemas();
        let schemas = artifact["operations"].as_array().unwrap();
        let samples = schema_samples();
        let sampled: std::collections::BTreeSet<_> = samples.iter().map(|s| s.name).collect();
        // Share decoder samples use the separate entry point for computer peers.
        let served: std::collections::BTreeSet<_> = PUBLIC_OPERATION_NAMES
            .into_iter()
            .filter(|name| *name != OP_SHARE_READ)
            .collect();
        assert_eq!(sampled, served, "every served operation needs samples");
        assert_eq!(samples.len(), served.len(), "one sample set per operation");

        for SchemaSamples {
            name,
            valid,
            refused,
        } in &samples
        {
            let schema = &schemas
                .iter()
                .find(|operation| operation["name"] == *name)
                .unwrap_or_else(|| panic!("{name} has no published schema"))["params"];
            // Every request type denies unknown fields, so every published
            // params object is closed.
            assert_eq!(schema["type"], "object", "{name}");
            assert_eq!(schema["additionalProperties"], false, "{name}");

            for params in valid {
                if let Err((_, message)) = decode_step(name, params.clone()) {
                    panic!("{name}: the decoder refused a valid sample {params}: {message}");
                }
                if let Err(error) = schema_accepts(schema, params) {
                    panic!("{name}: the schema refused a valid sample {params}: {error}");
                }
            }

            assert!(
                decode_step(name, refused.clone()).is_err(),
                "{name}: the decoder accepted the malformed sample {refused}"
            );
            assert!(
                schema_accepts(schema, refused).is_err(),
                "{name}: the schema accepted the malformed sample {refused}"
            );

            // Required members: the first sample names exactly the schema's
            // required set, and dropping any one of them is refused by both.
            let required: std::collections::BTreeSet<&str> = schema["required"]
                .as_array()
                .unwrap()
                .iter()
                .map(|member| member.as_str().unwrap())
                .collect();
            let minimal = valid[0].as_object().unwrap();
            let minimal_members: std::collections::BTreeSet<&str> =
                minimal.keys().map(String::as_str).collect();
            assert_eq!(
                minimal_members, required,
                "{name}: first sample is not minimal"
            );
            for member in &required {
                let mut without = minimal.clone();
                without.remove(*member);
                let without = Value::Object(without);
                assert!(
                    decode_step(name, without.clone()).is_err(),
                    "{name}: the decoder accepted params without required {member}"
                );
                assert!(
                    schema_accepts(schema, &without).is_err(),
                    "{name}: the schema accepted params without required {member}"
                );
            }

            // Listed members: the valid samples name every member the schema
            // lists, so a member the schema invents is sent to the decoder,
            // which refuses unknown members.
            let listed: std::collections::BTreeSet<&str> = schema["properties"]
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            let named: std::collections::BTreeSet<&str> = valid
                .iter()
                .flat_map(|params| params.as_object().unwrap().keys())
                .map(String::as_str)
                .collect();
            assert_eq!(
                named, listed,
                "{name}: samples and schema name different members"
            );
        }
    }

    #[test]
    fn budget_run_id_schemas_and_decoders_agree_on_boundaries() {
        for (method, member, base) in [
            (
                OP_VERDICT,
                "run_id",
                json!({"request_id":"r", "kind":"model", "credential_id":"a"}),
            ),
            (OP_BUDGET_RELEASE, "ended_run_id", json!({"hold_id":"hold"})),
        ] {
            let schema = operation_params_schema(method);
            for (id, valid) in [
                (json!(" run id "), true),
                (json!("é".repeat(512)), true),
                (json!("é".repeat(513)), false),
                (json!(""), false),
                (json!("run\n"), false),
                (json!("run\u{0085}"), false),
                (Value::Null, false),
            ] {
                let mut params = base.clone();
                params[member] = id;
                assert_eq!(schema_accepts(&schema, &params).is_ok(), valid, "{params}");
                let decoded = decode_step(method, params);
                if valid {
                    decoded.unwrap();
                } else {
                    assert_eq!(decoded, Err(("malformed".into(), member.into())));
                }
            }
        }
    }

    #[test]
    fn spend_limits_reads_schema_and_decoders_refuse_bad_shapes() {
        let cases = [
            (OP_LIMITS_STATUS, json!({"view":"full"})),
            (OP_LIMITS_STATUS, json!({"view":false})),
            (OP_LIMITS_STATUS, json!({"view":"period","extra":1})),
            (OP_LIMITS_STATUS, json!(["period"])),
            (OP_LIMITS_SUBSCRIBE, json!({"view":"budgets"})),
            (OP_LIMITS_EVENTS, json!({"newest":false})),
            (OP_LIMITS_EVENTS, json!({"newest":null})),
            (OP_LIMITS_EVENTS, json!({"newest":"true"})),
            (OP_LIMITS_EVENTS, json!({"newest":true,"after":"c0"})),
            (OP_LIMITS_EVENTS, json!({"newest":true,"after":null})),
            (OP_LIMITS_EVENTS, json!({"newest":true,"extra":1})),
            (OP_LIMITS_EVENTS, json!([null, null, true])),
            (OP_LIMITS_EVENTS, json!({"after":0})),
            (OP_LIMITS_EVENTS, json!({"limit":-1})),
            (OP_LIMITS_EVENTS, json!({"limit":4_294_967_296_u64})),
        ];
        for (name, params) in cases {
            assert!(
                schema_accepts(&operation_params_schema(name), &params).is_err(),
                "{name}: {params}"
            );
            assert!(
                decode_step(name, params.clone()).is_err(),
                "{name}: {params}"
            );
        }
    }

    #[test]
    fn charge_basis_vault_prices_pushed_events_without_producer_basis_and_preserves_redelivery() {
        use astrocyte_core::{
            charge_basis::{VaultBasis, VaultBasisSource},
            fact::ChargeBasis,
        };

        let state = test_state();
        dispatch(
            &state,
            OP_SUBSCRIPTION_SET,
            json!({
                "account_ref":"fixture", "provider":"anthropic", "plan_name":"plan",
                "recurring_cost_minor":100, "currency":"USD", "amount_exponent":2,
                "period":"month", "effective_from":1
            }),
        )
        .unwrap();
        let set_vault_basis = |basis| {
            state.replace_vault_charge_bases(
                [(
                    "apikey:anthropic:fixture".into(),
                    VaultBasis {
                        basis,
                        source: Some(VaultBasisSource::Override),
                    },
                )]
                .into(),
            )
        };
        set_vault_basis(ChargeBasis::SubscriptionIncluded);
        let event = json!({
            "producer":"pushed-fixture", "producer_ref":"call-1", "provider":"anthropic",
            "model":"claude", "account_ref":"fixture",
            "auth_selection":"apikey:anthropic:fixture", "occurred_at_ms":1000,
            "measurements":[
                {"role":"input", "unit":"token", "kind":"raw", "source":"usage", "quantity_units":2_000_000, "quantity_exponent":0}
            ]
        });
        let recorded = dispatch(&state, OP_EVENT_INGEST, event.clone()).unwrap();
        assert!(state.charge_basis_cache().snapshot().is_none());
        let priced = dispatch(
            &state,
            OP_EVENT_REPRICE,
            json!({"event_id":recorded["event_id"]}),
        )
        .unwrap();
        assert_eq!(priced["measurements_repriced"], 1);
        let charge: (String, String, i64, String) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT charge_basis, outcome, charge_nanos, currency FROM priced_charge",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            charge,
            (
                "subscription_included".into(),
                "covered".into(),
                0,
                "USD".into()
            )
        );

        let mut second_event = event.clone();
        second_event["producer_ref"] = json!("call-2");
        dispatch(&state, OP_EVENT_INGEST, second_event).unwrap();
        set_vault_basis(ChargeBasis::MeteredApi);
        let redelivery = dispatch(&state, OP_EVENT_INGEST, event).unwrap();
        assert_eq!(redelivery["event_id"], recorded["event_id"]);
        assert_eq!(redelivery["disposition"], "exact_redelivery");
        let decided = json!({
            "producer":"pushed-fixture", "provider":"anthropic", "sign_in_method":"apikey",
            "producer_basis":"unknown", "decided_basis":"subscription_included",
            "source":"vault:override"
        });
        assert_eq!(
            crate::state::charge_basis_decisions(&state),
            json!([decided, decided])
        );
    }

    fn row_count(state: &SharedState, table: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    #[test]
    fn identical_retry_without_a_provider_is_an_exact_redelivery() {
        use astrocyte_core::{
            charge_basis::{VaultBasis, VaultBasisSource},
            fact::ChargeBasis,
        };
        let state = test_state();
        state.replace_vault_charge_bases(
            [(
                "apikey:tavily:fixture".into(),
                VaultBasis {
                    basis: ChargeBasis::MeteredApi,
                    source: Some(VaultBasisSource::Method),
                },
            )]
            .into(),
        );
        let event = json!({
            "producer":"fixture", "producer_ref":"call-1",
            "auth_selection":"apikey:tavily:fixture", "occurred_at_ms":1000,
            "measurements":[{"role":"request", "unit":"request", "kind":"billed", "source":"usage",
                "quantity_units":1, "quantity_exponent":0}]
        });
        dispatch(&state, OP_EVENT_INGEST, event.clone()).unwrap();
        let retry = dispatch(&state, OP_EVENT_INGEST, event.clone()).unwrap();
        assert_eq!(retry["disposition"], "exact_redelivery");
        assert_eq!(row_count(&state, "rejected_delivery"), 0);

        // The producer sent no basis, so naming the one Vault decided is a change.
        let mut changed = event;
        changed["charge_basis"] = json!("metered_api");
        let changed = dispatch(&state, OP_EVENT_INGEST, changed).unwrap();
        assert_eq!(changed["disposition"], "quarantined_redelivery");
        assert_eq!(row_count(&state, "usage_event"), 1);
    }

    #[test]
    fn identical_retry_after_a_basis_correction_is_an_exact_redelivery() {
        for priced_before in [false, true] {
            let state = test_state();
            let event = json!({
                "producer":"fixture", "producer_ref":"call-1", "provider":"anthropic", "model":"claude",
                "occurred_at_ms":1000,
                "measurements":[{"role":"input", "unit":"token", "kind":"billed", "source":"usage",
                    "quantity_units":1, "quantity_exponent":0}]
            });
            let first = dispatch(&state, OP_EVENT_INGEST, event.clone()).unwrap();
            if priced_before {
                dispatch(
                    &state,
                    OP_EVENT_REPRICE,
                    json!({"event_id":first["event_id"]}),
                )
                .unwrap();
            }
            dispatch(
                &state,
                OP_BASIS_CORRECT,
                json!({"event_id":first["event_id"], "corrected_basis":"subscription_included", "reason":"plan"}),
            )
            .unwrap();
            let charges = row_count(&state, "priced_charge");
            let retry = dispatch(&state, OP_EVENT_INGEST, event.clone()).unwrap();
            assert_eq!(retry["disposition"], "exact_redelivery");
            assert_eq!(row_count(&state, "rejected_delivery"), 0);
            assert_eq!(row_count(&state, "priced_charge"), charges);
            let basis: String = state
                .with_conn(|conn| {
                    conn.query_row("SELECT charge_basis FROM usage_event", [], |row| row.get(0))
                        .map_err(|error| error.to_string())
                })
                .unwrap();
            assert_eq!(basis, "subscription_included");

            let mut more_tokens = event.clone();
            more_tokens["measurements"][0]["quantity_units"] = json!(2);
            let mut contradictions = vec![more_tokens];
            if priced_before {
                // The first charge kept the original basis, so another one is a change.
                for basis in ["subscription_included", "metered_api"] {
                    let mut other_basis = event.clone();
                    other_basis["charge_basis"] = json!(basis);
                    contradictions.push(other_basis);
                }
            }
            for changed in contradictions {
                let changed = dispatch(&state, OP_EVENT_INGEST, changed).unwrap();
                assert_eq!(changed["disposition"], "quarantined_redelivery");
            }
        }
    }

    #[test]
    fn op_event_reprice_routes_subscription_included_through_coverage() {
        let state = test_state();
        dispatch(
            &state,
            OP_SUBSCRIPTION_SET,
            json!({
                "account_ref":"acct",
                "provider":"provider",
                "plan_name":"plan",
                "recurring_cost_minor":100,
                "currency":"USD",
                "amount_exponent":2,
                "period":"month",
                "effective_from":1
            }),
        )
        .unwrap();
        let event = json!({
            "producer":"producer",
            "producer_lineage":"lineage",
            "producer_ref":"event-1",
            "provider":"provider",
            "account_ref":"acct",
            "occurred_at_ms":10,
            "charge_basis":"subscription_included",
            "measurements":[{
                "role":"input","unit":"token","kind":"raw","source":"usage",
                "quantity_units":1,"quantity_exponent":0
            }]
        });
        let event_id = dispatch(&state, OP_EVENT_INGEST, event).unwrap()["event_id"]
            .as_str()
            .unwrap()
            .to_string();
        let connection = Arc::new(CoverageCatalog::new());
        let catalog =
            astrocyte_core::catalog_client::CatalogClient::connect(connection.clone()).unwrap();
        state.install_catalog(Some(catalog)).unwrap();
        // Boundary discovery is one startup call. Repricing must add no second
        // call because the subscription coverage arm wins before catalog lookup.
        let result = dispatch(&state, OP_EVENT_REPRICE, json!({"event_id":event_id})).unwrap();
        assert_eq!(result["measurements_repriced"], 1);
        assert_eq!(connection.requests.lock().unwrap().len(), 1);
        let covered: String = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT outcome FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                    [&event_id],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(covered, "covered");
    }

    /// An unknown grouping is the caller's mistake, not a store failure: it
    /// must reach the wire under its own refusal code, the way the other
    /// served reports already report theirs.
    #[test]
    fn spend_report_refusal_keeps_its_code() {
        let state = test_state();
        let (code, message) = dispatch(
            &state,
            OP_REPORT,
            json!({"grain":"month","timezone":"UTC","grouping":["nonsense"]}),
        )
        .unwrap_err();
        assert_eq!(code, "invalid_grouping", "message: {message}");
        assert!(message.contains("nonsense"), "{message}");
    }

    /// A coverage report holds one reader snapshot while ingest commits on the
    /// writer. The open report must not stall the ingest commit. Once the test
    /// releases the paused report thread, it must still see its original snapshot.
    #[test]
    fn open_coverage_report_does_not_stall_an_ingest_commit() {
        use std::sync::mpsc;
        use std::time::Duration;

        let directory = tempfile::TempDir::new().unwrap();
        let state = crate::state::leased_test_state(&directory);
        let count = |conn: &rusqlite::Connection| -> i64 {
            conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| row.get(0))
                .unwrap()
        };

        let (held_tx, held_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (seen_tx, seen_rx) = mpsc::channel();
        state.pause_next_read_for_test(move |conn| {
            let before = count(conn);
            held_tx.send(()).unwrap();
            // Bounded so a failing test cannot leave this thread parked.
            let _ = release_rx.recv_timeout(Duration::from_secs(30));
            seen_tx.send((before, count(conn))).unwrap();
        });
        let report_state = state.clone();
        let report =
            std::thread::spawn(move || dispatch(&report_state, OP_LEDGER_COVERAGE, json!({})));
        held_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the coverage report never started its read");

        let (done_tx, done_rx) = mpsc::channel();
        let writer_state = state.clone();
        let writer = std::thread::spawn(move || {
            let outcome = dispatch(
                &writer_state,
                OP_EVENT_INGEST,
                json!({
                    "producer":"producer", "producer_lineage":"lineage", "producer_ref":"during-report",
                    "charge_basis":"unknown", "occurred_at_ms":10,
                    "measurements":[{"role":"input","unit":"token","kind":"raw","source":"usage","quantity_units":1,"quantity_exponent":0}]
                }),
            );
            let _ = done_tx.send(outcome);
        });
        // Longer than the 5 s busy timeout, so a SQLite lock conflict surfaces
        // as an ingest error rather than as this timeout.
        let committed = done_rx.recv_timeout(Duration::from_secs(10));
        // Release the report and join both threads before asserting, so a
        // failed assertion leaves nothing running. The joins are bounded so a
        // thread that never finishes fails by name instead of hanging.
        let _ = release_tx.send(());
        let report = crate::test_support::join_within(report, "the coverage report thread");
        crate::test_support::join_within(writer, "the ingest thread");
        committed
            .expect("the ingest commit waited behind the open coverage report")
            .expect("the ingest must commit while the report is open");

        let (before, after) = seen_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(
            (before, after),
            (0, 0),
            "the report's snapshot must not move"
        );
        report.expect("the coverage report completes");
        let now = state.with_read_op(|conn| Ok(count(conn))).unwrap();
        assert_eq!(now, 1);
    }

    /// The range is the caller's to get right: an empty or inverted one is
    /// refused under its own code, and a well-formed one over an empty series
    /// answers with empty lists rather than an error.
    #[test]
    fn multiplier_report_refuses_a_malformed_range() {
        let state = test_state();
        for params in [
            json!({"from_ms": 10, "to_ms": 10}),
            json!({"from_ms": 20, "to_ms": 10}),
            json!({"from_ms": -5, "to_ms": 10}),
        ] {
            let (code, message) =
                dispatch(&state, OP_MULTIPLIER_REPORT, params.clone()).unwrap_err();
            assert_eq!(code, "invalid_range", "{params}: {message}");
        }
        let (code, _) = dispatch(&state, OP_MULTIPLIER_REPORT, json!({"from_ms": 0})).unwrap_err();
        assert_eq!(code, "malformed", "to_ms is required");
        let report = dispatch(
            &state,
            OP_MULTIPLIER_REPORT,
            json!({"from_ms": 0, "to_ms": 10}),
        )
        .unwrap();
        assert_eq!(report, json!({"latest": [], "series": []}));
    }

    #[test]
    fn multiplier_pace_is_served_from_recorded_rates_on_the_reader() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = crate::state::leased_test_state(&directory);
        // No multiplier configuration or catalog is configured: the operation
        // reads only the recorded head, vault history, and usage on the reader.
        let outside = json!({"producer": "opencode", "producer_lineage": "lineage", "producer_ref": "call",
            "provider": "anthropic", "model": "model", "charge_basis": "subscription_included", "occurred_at_ms": 86399999, "account_ref": "acct",
            "work_class": "head", "measurements": [{"role": "input", "unit": "token", "kind": "billed", "source": "usage", "quantity_units": 100, "quantity_exponent": 0}]});
        dispatch(&state, OP_EVENT_INGEST, outside.clone()).unwrap();
        let mut hosted: astrocyte_core::ingest::EventRecordRequest =
            serde_json::from_value(outside).unwrap();
        hosted.producer_ref = "hosted-call".into();
        hosted.runner = Some("thalamus".into());
        state.ordered_write(|tx| {
            astrocyte_core::ingest::record_event_in_tx(tx, &hosted, 86_400_000, astrocyte_core::ingest::DeliveryPath::Read).unwrap();
            astrocyte_core::vault_plan::append_in_tx(tx,&astrocyte_core::vault_plan::VaultPlan {
                credential_id:"vault:acct".into(),provider:Some("anthropic".into()),account_id:Some("acct".into()),
                person_id: None,
                plan_tier:Some("max_20x".into()),plan_key:Some("anthropic/max_20x".into()),source:"detected".into(),
                effective_from_ms:0,observed_at_ms:0,
            }).map_err(|error|error.to_string())?;
            let rates = json!([{"producer":"opencode","provider":"anthropic","model":"model",
                "rates":{"state":"rates","base":{"input":{"state":"priced","units_per_million":10000000000_i64}},"tiers":{}}}]);
            tx.execute("INSERT INTO multiplier_observation(quota_provider,observation_day,snapshot_at_ms,interval_start_ms,interval_end_ms,
                window_pool_key,window_minutes,input_tokens,cache_read_tokens,cache_write_tokens,output_tokens,reasoning_tokens,
                api_nanos,api_nanos_by_model,unpriced_tokens,tokens_outside_quota_coverage,base_rate_tier_untested_tokens,
                subscription_nanos,fee_paid_nanos,delta_percent,accounts_included_count,accounts_included,accounts_excluded,
                excluded_pairs,low_resolution,scope_rules,plan_prices,catalog_resolved_at_ms,api_twins,reasoning_billed_as_output,
                error_deflating,error_inflating,plan,pool_scope,routing_eligible)
                VALUES ('claude','1970-01-02',86400000,0,86400000,'primary',300,1000,0,0,0,0,10000000,?1,'[]',0,0,0,0,2,0,'[]','[]','[]',0,'[]','[]',86400000,'{}','[]','','','anthropic/max_20x','all',1)", [rates.to_string()]).map_err(|error|error.to_string())?;
            Ok(((), true))
        }).unwrap();
        let response = dispatch(
            &state,
            OP_MULTIPLIER_PACE,
            json!({"quota_provider": "claude", "pool": "primary", "from_ms": 86399999, "to_ms": 86400000}),
        )
        .unwrap();
        assert_eq!(
            response,
            json!({"quota_provider": "claude", "plan": "anthropic/max_20x", "pool_id": "primary", "from_ms": 82800000, "to_ms": 86400000,
            "basis": "pro_rata_list_value", "routing_eligible": true, "per_point_nanos": 5000000,
            "observation_day": "1970-01-02", "observation_id": 1, "undated_events": 0,
            "hours": [{"hour_start_ms": 82800000, "producers": {"opencode": {"events": 1, "list_nanos": 1000000, "estimated_points": 0.2, "unpriced_tokens": 0,
                "by_work_class": {"head": {"events": 1, "list_nanos": 1000000, "estimated_points": 0.2}}}}}]})
        );
        state
            .with_read_op(|conn| {
                assert!(conn.is_readonly("main").unwrap());
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM multiplier_observation", [], |row| row
                        .get::<_, i64>(0))
                        .unwrap(),
                    1
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn malformed_operation_is_a_refusal_without_a_write() {
        let state = test_state();
        let before = state
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap();
        let result = dispatch(&state, OP_EVENT_INGEST, json!({"unexpected":true}));
        assert!(result.is_err());
        let after = state
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(before, after);
    }
}
#[cfg(test)]
mod import_boundary_tests {
    use super::*;
    use crate::state::{leased_test_state, test_state};
    use std::path::{Path, PathBuf};
    #[cfg(unix)]
    use std::sync::Arc;

    const STATEMENT_CSV: &str = "line_id,occurred_at,description,quantity,unit,amount_minor,currency,correlation_ref\nline-1,50,charge,1,request,2,USD,\n";

    fn import_fixture() -> (tempfile::TempDir, SharedState, PathBuf) {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_test_state(&directory);
        let folder = directory.path().join("statements");
        std::fs::create_dir(&folder).unwrap();
        (directory, state, folder)
    }

    fn write_statement(path: &Path) {
        std::fs::write(path, STATEMENT_CSV).unwrap();
    }

    fn assert_outside_import_folder(state: &SharedState, path: &Path) {
        let error = dispatch(state, OP_STATEMENT_IMPORT, import_params(path)).unwrap_err();
        assert_eq!(error.0, "statement_outside_import_folder", "{error:?}");
        assert_eq!(statement_rows(state), 0);
    }

    fn import_params(path: &std::path::Path) -> Value {
        json!({"path": path, "provider": "openai", "account_ref": "a",
            "period_start": 0, "period_end": 100, "amount_exponent": 2, "currency": "USD"})
    }

    fn statement_rows(state: &SharedState) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM statement_import", [], |row| {
                    row.get(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    #[test]
    fn safeguard_statement_import_reads_relative_name_inside_folder() {
        let (_directory, state, folder) = import_fixture();
        write_statement(&folder.join("statement.csv"));
        let result = dispatch(
            &state,
            OP_STATEMENT_IMPORT,
            import_params(Path::new("statement.csv")),
        )
        .unwrap();
        assert_eq!(result["lines_created"], 1);
        assert_eq!(statement_rows(&state), 1);
    }

    #[test]
    fn safeguard_statement_import_refuses_parent_escape() {
        let (directory, state, folder) = import_fixture();
        write_statement(&directory.path().join("outside.csv"));
        assert_outside_import_folder(&state, Path::new("../outside.csv"));
        assert!(folder.join("../outside.csv").exists());
    }

    #[test]
    fn safeguard_statement_import_refuses_absolute_path_outside() {
        let (directory, state, _folder) = import_fixture();
        let outside = directory.path().join("outside.csv");
        write_statement(&outside);
        assert_outside_import_folder(&state, &outside);
    }

    #[cfg(unix)]
    #[test]
    fn safeguard_statement_import_refuses_file_symlink_outside() {
        let (directory, state, folder) = import_fixture();
        let outside = directory.path().join("outside.csv");
        write_statement(&outside);
        let link = folder.join("statement.csv");
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        assert_outside_import_folder(&state, &link);
    }

    #[cfg(unix)]
    #[test]
    fn safeguard_statement_import_refuses_folder_symlink_outside() {
        let (directory, state, folder) = import_fixture();
        write_statement(&directory.path().join("outside.csv"));
        let link = folder.join("nested");
        std::os::unix::fs::symlink(directory.path(), &link).unwrap();
        assert_outside_import_folder(&state, &link.join("outside.csv"));
    }

    #[test]
    fn statement_import_does_not_create_a_missing_import_folder() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_test_state(&directory);
        let folder = directory.path().join("statements");
        let error = dispatch(
            &state,
            OP_STATEMENT_IMPORT,
            import_params(&folder.join("missing.csv")),
        )
        .unwrap_err();
        assert_eq!(error.0, "statement_source");
        assert!(!folder.exists());
        assert_eq!(statement_rows(&state), 0);
    }

    #[test]
    fn statement_import_refuses_a_directory_without_importing() {
        let (_directory, state, folder) = import_fixture();
        let source = folder.join("source");
        std::fs::create_dir(&source).unwrap();
        assert_eq!(
            dispatch(&state, OP_STATEMENT_IMPORT, import_params(&source))
                .unwrap_err()
                .0,
            "invalid_request"
        );
        assert_eq!(statement_rows(&state), 0);
    }

    #[cfg(unix)]
    #[test]
    fn statement_import_refuses_a_device_outside_the_import_folder() {
        let (_directory, state, _folder) = import_fixture();
        assert_outside_import_folder(&state, Path::new("/dev/null"));
    }

    #[test]
    fn statement_read_stops_at_the_limit_even_if_the_file_grows() {
        use std::io::Read;

        // Supply more bytes than the earlier metadata could have reported.
        // One extra byte distinguishes an exact-limit file from an oversized one.
        let mut reader = std::io::repeat(0).take(MAX_STATEMENT_BYTES + 1024);
        let error = read_statement_bytes(&mut reader).unwrap_err();
        assert_eq!(error.0, "invalid_request");
        assert_eq!(
            reader.limit(),
            1023,
            "the reader must stop after the overflow probe byte"
        );
    }

    #[cfg(unix)]
    #[test]
    fn statement_import_refuses_fifo_without_waiting_for_a_writer() {
        let (_directory, state, folder) = import_fixture();
        let fifo = folder.join("statement.fifo");
        assert!(std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success());
        let state = Arc::new(state);
        let importing = Arc::clone(&state);
        let params = import_params(&fifo);
        let (tx, rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            tx.send(dispatch(&importing, OP_STATEMENT_IMPORT, params))
                .unwrap();
        });
        let result = rx.recv_timeout(std::time::Duration::from_secs(2));
        if result.is_err() {
            // Release a blocked reader before failing so the test never leaves
            // a thread parked on the FIFO.
            drop(std::fs::OpenOptions::new().write(true).open(&fifo).unwrap());
        }
        thread.join().unwrap();
        assert_eq!(statement_rows(&state), 0);
        assert_eq!(
            result
                .expect("FIFO import must return without a writer")
                .unwrap_err()
                .0,
            "invalid_request"
        );
    }

    /// A statement is parsed while another operation holds the writer lock: the
    /// file with a bad header is refused before that writer finishes. A valid
    /// import that waits for the lock commits after it.
    #[test]
    fn statement_import_is_parsed_without_the_writer_lock() {
        use std::sync::mpsc;
        use std::time::Duration;

        let (_directory, state, folder) = import_fixture();
        let malformed = folder.join("malformed.csv");
        std::fs::write(&malformed, STATEMENT_CSV.replace("amount_minor", "amount")).unwrap();
        let valid = folder.join("statement.csv");
        write_statement(&valid);

        let (held_tx, held_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let writing = state.clone();
        let writer = std::thread::spawn(move || {
            writing.ordered_write(|tx| {
                held_tx.send(()).unwrap();
                // Bounded so a failing test cannot leave this thread parked.
                let _ = release_rx.recv_timeout(Duration::from_secs(30));
                tx.execute(
                    "INSERT INTO usage_event (event_id,producer,producer_lineage,producer_ref,
                         occurred_at_ms,recorded_at_ms,provider,account_ref,charge_basis,
                         pricing_generation,currency)
                     VALUES ('call','producer','lineage','ref',1,1,'vendor','acct',
                         'metered_api',0,NULL)",
                    [],
                )
                .map_err(|error| error.to_string())?;
                let imports = tx
                    .query_row("SELECT count(*) FROM statement_import", [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .map_err(|error| error.to_string())?;
                Ok((imports, false))
            })
        });
        held_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the writer never took the lock");

        let import = |path: PathBuf| {
            let state = state.clone();
            let (done_tx, done_rx) = mpsc::channel();
            let thread = std::thread::spawn(move || {
                let _ = done_tx.send(dispatch(&state, OP_STATEMENT_IMPORT, import_params(&path)));
            });
            (thread, done_rx)
        };
        let (refusing, refused_rx) = import(malformed);
        let refused = refused_rx.recv_timeout(Duration::from_secs(10));
        let (importing, imported_rx) = import(valid);
        // Release the writer and join every thread before asserting, so a
        // failed assertion leaves nothing running.
        let _ = release_tx.send(());
        let imports_seen_by_writer = crate::test_support::join_within(writer, "the writer thread");
        crate::test_support::join_within(refusing, "the refused import");
        crate::test_support::join_within(importing, "the valid import");

        let refusal = refused
            .expect("a malformed statement waited for the writer lock")
            .unwrap_err();
        assert_eq!(refusal.0, "malformed", "{refusal:?}");
        assert!(refusal.1.contains("amount_minor"), "{refusal:?}");
        assert_eq!(imports_seen_by_writer.unwrap(), 0);
        let imported = imported_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the valid import finished")
            .unwrap();
        assert_eq!(imported["lines_created"], 1);
        // Only the valid statement left a receipt and lines.
        let rows: (i64, i64, i64) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT (SELECT count(*) FROM statement_import),
                            (SELECT count(*) FROM statement_line),
                            (SELECT count(*) FROM usage_event)",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(rows, (1, 1, 1));
    }

    #[test]
    fn statement_import_refuses_files_over_64_mib_without_importing() {
        let (_directory, state, folder) = import_fixture();
        let path = folder.join("large.csv");
        std::fs::File::create(&path)
            .unwrap()
            .set_len(64 * 1024 * 1024 + 1)
            .unwrap();
        let error = dispatch(&state, OP_STATEMENT_IMPORT, import_params(&path)).unwrap_err();
        assert_eq!(statement_rows(&state), 0);
        assert_eq!(error.0, "invalid_request");
        assert!(error.1.contains("64 MiB"), "{error:?}");
    }

    #[test]
    fn missing_reprice_event_preserves_not_found_and_writes_nothing() {
        let state = test_state();
        let error = dispatch(&state, OP_EVENT_REPRICE, json!({"event_id": "missing"})).unwrap_err();
        let rows: i64 = state
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM priced_charge", [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(rows, 0);
        assert_eq!(error.0, "not_found");
    }
}
