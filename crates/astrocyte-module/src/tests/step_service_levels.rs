//! Service levels on step rows, read from the calls the real readers record.

use std::fmt::Write as _;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use cortexkit_bus_naming::AccountNames;
use cortexkit_usage_steps::StepRow;
use rusqlite::Connection;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::HandlerOutcome;

use super::super::{
    broca_source::{tests as model_runner, BROCA_SOURCE_KEY},
    drain_once,
    harness_drain::HarnessSource,
    pi_thalamus_source::PiThalamusSource,
};
use super::payer_refusal_fallback_218::write_pi;
use super::ThalamusPayerSource;
use crate::state::{now_ms, test_state, SharedState};
use crate::step_feed::{record_steps_for_test, TestStep};
use crate::test_support::thalamus_payer::{insert_recorded_row, open_store};

#[path = "step_service_levels/bars.rs"]
mod bars;

// Far enough ahead that the feed's 24-hour window never drops the samples.
const AT: i64 = 4_000_000_000_000;
const RUN: &str = "run-sid-SyntheticLevels";
const SESSION: &str = "ses_synthetic_levels";
const PI_SESSION: &str = "ses_synthetic_pi_levels";
const APPLIED: &str = "service_tier_applied";
const SERVED: &str = "service_tier_served";
const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/usage-steps-service-tier-v1"
);

type Share<'a> = (&'a str, &'a str, Option<&'a str>);

fn announce(state: &SharedState, attempt: &str, provider: &str, model: &str, at: i64) {
    let names = AccountNames::derive("box_feed").unwrap();
    let (subject, body) = crate::runner_steps::test_event(&names, "minimal", "broca", |body| {
        body["attempt_id"] = json!(attempt);
        body["run_id"] = json!(RUN);
        body["session"] = json!(SESSION);
        body["provider"] = json!(provider);
        body["model"] = json!(model);
        body["started_at_ms"] = json!(at);
        body["finished_at_ms"] = json!(at + 1);
    });
    crate::runner_steps::admit(state, &subject, &body);
}

fn attempt_fact(attempt: &str, requested: &str, speed: Option<&str>, shares: &[Share]) -> Value {
    let (provider, model, _) = shares[0];
    let usage: Vec<_> = shares
        .iter()
        .enumerate()
        .map(|(index, (provider, model, served))| {
            let mut share = json!({
                "provider":provider, "model":model, "usage":{"input_tokens":10,"output_tokens":2},
                "segment_fact_id":format!("segment-{attempt}-{index}")
            });
            if let Some(served) = served {
                share["served_service_tier"] = json!(served);
            }
            share
        })
        .collect();
    let mut fact = json!({
        "kind":"model_attempt", "fact_id":format!("fact-{attempt}"), "run_id":RUN,
        "session":{"project_root":"/synthetic","harness":"runner","session":SESSION},
        "step_id":1, "attempt":1, "attempt_id":attempt, "outcome":"complete", "http_status":200,
        "provider":provider, "model":model, "usage_by_model":usage,
        "reasoning_included_in_output":true, "requested_service_tier":requested,
        "content_received":true, "response_bytes":64, "auth_selection":"apikey:synthetic",
        "charge_basis":"metered_api", "charge_basis_mapping_version":1,
        "charge_basis_overrides":"none", "sent_at_ms":AT, "recorded_at_ms":AT + 1
    });
    if let Some(speed) = speed {
        fact["served_speed"] = json!(speed);
    }
    fact
}

fn record_attempts(state: &SharedState, path: &Path, facts: &[Value]) {
    for fact in facts {
        let seq = Connection::open(path)
            .unwrap()
            .query_row("SELECT COUNT(*)+1 FROM export_facts", [], |row| row.get(0))
            .unwrap();
        model_runner::add_segment(
            path,
            seq,
            fact["fact_id"].as_str().unwrap(),
            &fact.to_string(),
        );
    }
    let source = model_runner::source(path);
    drain_once(state, &source, BROCA_SOURCE_KEY, 100, now_ms()).unwrap();
}

fn feed(state: &SharedState, params: Value) -> Value {
    let HandlerOutcome::Response(reply) = crate::step_feed::read_outcome(state, params) else {
        panic!("feed read refused");
    };
    let page = serde_json::from_slice::<Value>(&reply).unwrap()["result"].clone();
    for row in page["rows"].as_array().unwrap() {
        StepRow::check_closed(row).unwrap();
    }
    page
}

fn cache(state: &SharedState) -> Value {
    crate::ops::dispatch(
        state,
        crate::ops::OP_CACHE_STEPS,
        json!({"harness":"pi", "session":PI_SESSION}),
    )
    .unwrap()
}

/// The applied and served levels of one row, each `None` when left out.
fn levels<'a>(page: &'a Value, list: &str, step: &str) -> [Option<&'a str>; 2] {
    let rows = page[list].as_array().unwrap();
    let row = rows
        .iter()
        .find(|row| row["step_ref"] == step)
        .unwrap_or_else(|| panic!("{step} is not in {list}: {page}"));
    [APPLIED, SERVED].map(|name| row.get(name).map(|level| level.as_str().unwrap()))
}

fn model_runner_attempts() -> Vec<Value> {
    let claude = ("anthropic", "claude");
    vec![
        // The first try asked for fast; the retry that answered didn't.
        attempt_fact(
            "att_retry_1",
            "fast",
            Some("fast"),
            &[(claude.0, claude.1, Some("priority"))],
        ),
        attempt_fact(
            "att_retry_2",
            "standard",
            None,
            &[(claude.0, claude.1, Some("standard"))],
        ),
        // One provider refused, and another provider's model answered.
        attempt_fact(
            "att_refused",
            "fast",
            Some("fast"),
            &[(claude.0, claude.1, Some("priority"))],
        ),
        attempt_fact(
            "att_fallback",
            "priority",
            None,
            &[("example-gateway", "claude-fallback", Some("default"))],
        ),
        // The provider handed one request to a second model.
        attempt_fact(
            "att_handed_on",
            "fast",
            Some("fast"),
            &[
                (claude.0, claude.1, Some("priority")),
                (claude.0, "claude-second", Some("standard")),
            ],
        ),
        attempt_fact(
            "att_other_served",
            "fast",
            None,
            &[(claude.0, claude.1, Some("provider-special"))],
        ),
        // Only the speed was reported, which isn't a served level.
        attempt_fact(
            "att_flex",
            "flex",
            Some("fast"),
            &[(claude.0, claude.1, None)],
        ),
    ]
}

const ANNOUNCED: [(&str, &str, &str); 6] = [
    ("att_retry_2", "anthropic", "claude"),
    ("att_fallback", "example-gateway", "claude-fallback"),
    ("att_handed_on", "anthropic", "claude-second"),
    ("att_other_served", "anthropic", "claude"),
    ("att_flex", "anthropic", "claude"),
    ("att_unrecorded", "anthropic", "claude"),
];

type Levels = (&'static str, [Option<&'static str>; 2]);

/// The attempt that asked for standard and was served at it.
const STANDARD: Levels = ("att_retry_2", [None, Some("standard")]);

/// The attempts with a level other than standard.
const UNUSUAL: [Levels; 4] = [
    ("att_fallback", [Some("priority"), Some("standard")]),
    ("att_handed_on", [Some("fast"), Some("standard")]),
    ("att_other_served", [Some("fast"), Some("provider-special")]),
    ("att_flex", [Some("flex"), None]),
];

fn assert_model_runner_levels(page: &Value, expected: &[Levels]) {
    for (step, expected) in expected {
        assert_eq!(levels(page, "rows", step), *expected, "{step}");
    }
}

fn announce_all(state: &SharedState) {
    for (index, (attempt, provider, model)) in (0_i64..).zip(ANNOUNCED) {
        announce(state, attempt, provider, model, AT + index);
    }
}

fn pi_entry(id: &str, at: i64) -> Value {
    let timestamp = chrono::DateTime::from_timestamp_millis(at)
        .unwrap()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    json!({"type":"message", "id":id, "parentId":null, "timestamp":timestamp, "message":{
        "role":"assistant", "api":"openai-codex-responses", "provider":"kit-codex",
        "model":"example-model", "responseId":id, "stopReason":"stop", "timestamp":at,
        "content":[], "usage":{"input":100,"output":10,"cacheRead":0,"cacheWrite":0,"totalTokens":110}
    }})
}

fn payer_row(
    attempt: &str,
    kind: &str,
    step: Option<&str>,
    usage: Option<Value>,
    at: i64,
) -> Value {
    json!({
        "attempt_id":attempt, "harness":"pi", "session":PI_SESSION, "request_kind":kind,
        "step_ref":step.map(|id| format!("pi:response:{id}")), "recorded_at_ms":at,
        "provider":"openai", "model":"example-model", "charge_basis":"subscription_included",
        "auth_selection":"synthetic-login", "account_ref":"synthetic-account",
        "outcome":"completed", "usage_json":usage.map(|usage| usage.to_string())
    })
}

/// Pi steps on a Thalamus host, with the payer records their levels come from.
fn record_pi_steps(state: &SharedState, home: &Path) {
    let store = open_store(home);
    store
        .execute(
            "INSERT INTO payer_session VALUES ('pi',?1,'synthetic-owner',?2)",
            rusqlite::params![PI_SESSION, AT],
        )
        .unwrap();
    let level = |name: &str| Some(json!({"service_tier_applied":name}));
    for row in [
        // The first request of this step asked for fast and was sent again on flex.
        payer_row(
            "first",
            "resend_first_attempt",
            None,
            Some(json!({"usage":{"input_tokens":100,"output_tokens":1},
                "reasoning_included_in_output":true, "service_tier_applied":"fast"})),
            AT,
        ),
        payer_row("resent", "main", Some("flex"), level("flex"), AT + 1),
        payer_row("standard", "main", Some("standard"), None, AT + 2),
        payer_row("unlisted", "main", Some("unlisted"), level("turbo"), AT + 3),
    ] {
        insert_recorded_row(&store, &row);
    }
    let journal = json!({"journal":[
        {"type":"session","id":PI_SESSION,"timestamp":"2096-10-02T07:06:40.000Z","cwd":"/repo"},
        pi_entry("flex", AT + 1),
        pi_entry("standard", AT + 2),
        pi_entry("unlisted", AT + 3),
    ]});
    write_pi(home, &journal, PI_SESSION);
    let stop = AtomicBool::new(false);
    let payer = ThalamusPayerSource::from_data_home(home.to_owned());
    let host = PiThalamusSource::from_data_home(home.to_owned());
    for source in [&payer as &dyn HarnessSource, &host] {
        assert_eq!(source.drain_for_health(state, AT + 4, &stop).unwrap(), None);
    }
    // An old step from a local transcript has no payer record at all.
    record_steps_for_test(
        state,
        "pi",
        &[TestStep {
            occurred_at_ms: AT + 4,
            ..TestStep::now(PI_SESSION, "pi:response:old")
        }],
        false,
    )
    .unwrap();
}

#[test]
fn step_service_tier_v1_served_vectors() {
    let state = test_state();
    let temp = tempfile::tempdir().unwrap();
    let home = std::fs::canonicalize(temp.path()).unwrap();
    let export = home.join("run-index.db");
    model_runner::create_store(&export, "synthetic-levels", 1);

    announce_all(&state);
    let announced = feed(&state, json!({}));
    for (attempt, _, _) in ANNOUNCED {
        assert_eq!(levels(&announced, "rows", attempt), [None, None]);
    }

    // The records arrive after their rows, so the rows with a level other than
    // standard are sent again.
    record_attempts(&state, &export, &model_runner_attempts());
    let recorded = feed(&state, json!({"after":announced["through"]}));
    assert_eq!(recorded["rows"].as_array().unwrap().len(), 4);
    assert_model_runner_levels(&recorded, &UNUSUAL);
    let newest = astrocyte_core::step_feed::decode_cursor(recorded["through"].as_str().unwrap());
    assert_eq!(state.step_feed().through(), newest, "subscribers were told");
    // Neither the step whose attempt was never recorded nor the one that was
    // standard throughout is sent again.
    let all = feed(&state, json!({}));
    for attempt in ["att_unrecorded", "att_retry_2"] {
        assert_eq!(levels(&all, "rows", attempt), [None, None], "{attempt}");
    }

    // Another read of the store sends nothing again. A repeated announcement
    // finds the recorded attempts, so it adds only the level left out above.
    record_attempts(&state, &export, &[]);
    announce_all(&state);
    let repeated = feed(&state, json!({"after":recorded["through"]}));
    assert_eq!(repeated["rows"].as_array().unwrap().len(), 1);
    assert_model_runner_levels(&repeated, &[STANDARD]);

    record_pi_steps(&state, &home);
    let files = feed(&state, json!({"harness":"pi", "session":PI_SESSION}));
    let history = cache(&state);
    for (step, applied) in [
        ("pi:response:flex", Some("flex")),
        ("pi:response:standard", None),
        ("pi:response:unlisted", None),
        ("pi:response:old", None),
    ] {
        assert_eq!(levels(&files, "rows", step), [applied, None], "{step}");
        assert_eq!(levels(&history, "steps", step), [applied, None], "{step}");
    }

    check_or_write([
        ("01-announced-feed.json", announced),
        ("02-recorded-feed.json", recorded),
        ("03-file-feed.json", files),
        ("04-file-cache.json", history),
    ]);
}

#[test]
fn step_service_tier_is_on_the_first_row_when_the_attempt_was_recorded_first() {
    let state = test_state();
    let home = tempfile::tempdir().unwrap();
    let export = home.path().join("run-index.db");
    model_runner::create_store(&export, "synthetic-levels", 1);
    record_attempts(&state, &export, &model_runner_attempts());
    announce_all(&state);
    let page = feed(&state, json!({}));
    assert_eq!(page["rows"].as_array().unwrap().len(), ANNOUNCED.len());
    assert_model_runner_levels(&page, &[STANDARD]);
    assert_model_runner_levels(&page, &UNUSUAL);
}

#[test]
fn step_service_tier_is_left_out_when_the_answering_model_reports_two_levels() {
    let state = test_state();
    let home = tempfile::tempdir().unwrap();
    let export = home.path().join("run-index.db");
    model_runner::create_store(&export, "synthetic-levels", 1);
    announce(&state, "att_mixed", "anthropic", "claude", AT);
    let share = |level| ("anthropic", "claude", Some(level));
    record_attempts(
        &state,
        &export,
        &[attempt_fact(
            "att_mixed",
            "fast",
            None,
            &[share("priority"), share("standard"), share("priority")],
        )],
    );
    assert_eq!(
        levels(&feed(&state, json!({})), "rows", "att_mixed"),
        [Some("fast"), None]
    );
}

#[test]
fn step_service_tier_of_an_older_file_row_is_read_from_the_ledger() {
    let state = test_state();
    let temp = tempfile::tempdir().unwrap();
    let home = std::fs::canonicalize(temp.path()).unwrap();
    record_pi_steps(&state, &home);
    // Rows stored before the feed carried levels are immutable, so the read
    // must add the level the ledger already has.
    state
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                 SELECT harness,step_ref,source,session,committed_at_ms,
                        json_remove(row_json,'$.service_tier_applied')
                 FROM step_feed WHERE step_ref='pi:response:flex'
                 ORDER BY feed_cursor DESC LIMIT 1",
                [],
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let page = feed(&state, json!({}));
    assert_eq!(
        levels(&page, "rows", "pi:response:flex"),
        [Some("flex"), None]
    );
}

/// The output speed splits a model by the level its record names, whether the
/// record comes from the Model Runner's store or from a harness file.
#[test]
fn step_service_tier_splits_the_output_speed_of_a_model() {
    let state = test_state();
    let temp = tempfile::tempdir().unwrap();
    let home = std::fs::canonicalize(temp.path()).unwrap();
    let export = home.join("run-index.db");
    model_runner::create_store(&export, "synthetic-levels", 1);
    state.speed().set_now_for_test(AT - 1_000);
    let _attached = state.speed().attach();
    state.speed().set_now_for_test(AT + 10);
    let rows = || {
        let reply = crate::ops::dispatch(&state, crate::ops::OP_SPEED_READ, json!({})).unwrap();
        let mut rows = reply["windows"][0]["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let text = |name: &str| {
                    row.get(name)
                        .map(|value| value.as_str().unwrap().to_owned())
                };
                (
                    text("model").unwrap(),
                    text("service_tier"),
                    row["steps"].as_u64().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        rows.sort();
        rows
    };
    let expected = |rows: &[(&str, Option<&str>, u64)]| {
        let mut rows: Vec<_> = rows
            .iter()
            .map(|(model, level, steps)| (model.to_string(), level.map(str::to_owned), *steps))
            .collect();
        rows.sort();
        rows
    };
    announce_all(&state);
    let announced = [
        ("claude", None, 4),
        ("claude-fallback", None, 1),
        ("claude-second", None, 1),
    ];
    assert_eq!(rows(), expected(&announced));

    record_attempts(&state, &export, &model_runner_attempts());
    let split = [
        ("claude", None, 2),
        ("claude", Some("flex"), 1),
        ("claude", Some("provider-special"), 1),
        ("claude-fallback", None, 1),
        ("claude-second", None, 1),
    ];
    assert_eq!(rows(), expected(&split));

    record_pi_steps(&state, &home);
    let mut with_files = split.to_vec();
    with_files.extend([
        // The two standard steps name different providers.
        ("example-model", None, 1),
        ("example-model", None, 1),
        ("example-model", Some("flex"), 1),
        ("model", None, 1),
    ]);
    assert_eq!(rows(), expected(&with_files));
}

fn check_or_write(frames: [(&str, Value); 4]) {
    let export =
        std::env::var_os("ASTROCYTE_WRITE_STEP_SERVICE_TIER_VECTORS").map(std::path::PathBuf::from);
    if let Some(output) = &export {
        std::fs::create_dir_all(output).unwrap();
    }
    let check_or_write = |name: &str, bytes: &[u8]| {
        if let Some(output) = &export {
            std::fs::write(output.join(name), bytes).unwrap();
        } else {
            let stored = std::fs::read(Path::new(DIR).join(name)).unwrap();
            assert_eq!(stored, bytes, "{name}");
        }
    };
    let readme = std::fs::read(Path::new(DIR).join("README.md")).unwrap();
    let mut sums = format!("{:x}  README.md\n", Sha256::digest(readme));
    for (name, result) in frames {
        let mut bytes = serde_json::to_vec_pretty(&json!({"result":result})).unwrap();
        bytes.push(b'\n');
        writeln!(sums, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        check_or_write(name, &bytes);
    }
    check_or_write("SHA256SUMS", sums.as_bytes());
}
