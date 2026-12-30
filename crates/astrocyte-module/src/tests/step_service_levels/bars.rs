use super::{attempt_fact, feed, model_runner, record_attempts, AT, RUN, SESSION};
use crate::ops::{dispatch, OP_CACHE_STEPS, OP_STEPS_READ, OP_STEPS_SUMMARY};
use crate::state::{test_state, SharedState};
use astrocyte_core::cache_diagnostics::CacheStepsRequest;
use astrocyte_core::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
use cortexkit_bus_naming::AccountNames;
use rusqlite::params;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fmt::Write as _;
use std::path::Path;

const TURN_A: &str = "run_synthetic_bar_a";
const TURN_B: &str = "run_synthetic_bar_b";
const FIELDS: [&str; 5] = [
    "turn",
    "service_tier_applied",
    "service_tier_served",
    "cause",
    "view_version",
];

fn announce(state: &SharedState, runner: &str, step: &str, run: &str, at: i64) {
    let names = AccountNames::derive("box_feed").unwrap();
    let (subject, body) = crate::runner_steps::test_event(&names, "minimal", runner, |body| {
        if runner == "broca" {
            body["provider"] = json!("anthropic");
            body["model"] = json!("claude");
        } else {
            body["harness_step_ref"] = json!(step);
            body["view_version"] = json!(7);
            body["account_ref"] = json!("a".repeat(64));
        }
        body["attempt_id"] = json!(step);
        body["run_id"] = json!(run);
        body["session"] = json!(SESSION);
        body["started_at_ms"] = json!(at);
        body["finished_at_ms"] = json!(at + 1);
        body["input_tokens"] = json!(10);
    });
    let before = state.step_feed().runner_counts().appended;
    crate::runner_steps::admit(state, &subject, &body);
    assert_eq!(state.step_feed().runner_counts().appended, before + 1);
}

fn record_files(state: &SharedState) {
    state
        .ordered_write(|tx| {
            for (i, step, run, cache_read) in [
                (0, "plain", None, 1000),
                (1, "first", Some(TURN_A), 1000),
                (2, "replacement", Some(TURN_A), 0),
                (3, "different", Some(TURN_B), 1000),
            ] {
                let mut request: EventRecordRequest = serde_json::from_value(json!({
                "producer":"pi", "producer_ref":step, "session":SESSION, "run_ref":run,
                "occurred_at_ms":AT + i, "provider":"anthropic", "model":"model",
                "measurements":[
                    {"role":"input","unit":"token","kind":"billed","source":"usage.input",
                        "quantity_units":1000, "quantity_exponent":0},
                    {"role":"cache_read","unit":"token","kind":"billed","source":"usage.cache_read",
                        "quantity_units":cache_read, "quantity_exponent":0},
                ]
            })).unwrap();
                request.runner = Some("thalamus".into());
                if step == "replacement" {
                    request.step_detail.requested_mode = Some("fast".into());
                    request.step_detail.estimated_measurements =
                        vec![("cache_read".into(), "token".into())];
                }
                record_event_in_tx(tx, &request, AT + 10, DeliveryPath::Read).unwrap();
            }
            Ok(((), true))
        })
        .unwrap();
}

fn row<'a>(rows: &'a Value, step: &str) -> &'a Value {
    rows.as_array()
        .unwrap()
        .iter()
        .find(|row| row["step_ref"] == step)
        .unwrap_or_else(|| panic!("{step} is not in {rows}"))
}

fn served(state: &SharedState, method: &str, params: &Value) -> Value {
    dispatch(state, method, params.clone()).unwrap()
}

fn without_v2(page: &Value, path: &str) -> Value {
    let mut page = page.clone();
    for row in page.pointer_mut(path).unwrap().as_array_mut().unwrap() {
        let row = row.as_object_mut().unwrap();
        for name in FIELDS {
            row.remove(name);
        }
    }
    page
}

fn assert_projection(bar: &Value, full: &Value) {
    let nonstandard = FIELDS[1..3]
        .iter()
        .any(|name| full.get(name).is_some_and(|v| v != "standard"));
    let version = (full["cause"] == "view_changed")
        .then(|| full.get("view_version"))
        .flatten();
    assert_eq!(bar.get("view_version"), version, "{bar}");
    for name in FIELDS[1..].iter().filter(|&&name| name != "view_version") {
        let value = if *name == "cause" || nonstandard {
            full.get(name)
        } else {
            None
        };
        assert_eq!(bar.get(name), value, "{name}: {bar}");
    }
    for name in [
        "step_ref",
        "occurred_at_ms",
        "prompt",
        "verdict",
        "cache_read",
        "estimated",
    ] {
        assert_eq!(bar.get(name), full.get(name), "{name}: {bar}");
    }
    if let Some(run) = full.get("run_id") {
        let turn = bar["turn"].as_str().unwrap();
        assert_eq!(turn.len(), 8);
        assert!(!bar.to_string().contains(run.as_str().unwrap()));
    } else {
        assert!(bar.get("turn").is_none());
    }
    for name in [
        "run_id",
        "tools_digest",
        "system_digest",
        "account_ref",
        "finish",
        "warm_up",
    ] {
        assert!(bar.get(name).is_none(), "{name}: {bar}");
    }
}

fn fixture() -> SharedState {
    let state = test_state();
    state.step_feed().set_now_for_test(AT + 50);
    announce(&state, "thalamus-harness", "replacement", TURN_B, AT + 2);
    announce(&state, "thalamus-harness", "runner-only", TURN_B, AT + 5);
    assert_eq!(
        row(&feed(&state, json!({}))["rows"], "replacement")["source"],
        "runner"
    );
    record_files(&state);

    let temp = tempfile::tempdir().unwrap();
    let export = temp.path().join("run-index.db");
    model_runner::create_store(&export, "synthetic-bar-levels", 1);
    let anthropic = [("anthropic", "claude", Some("standard"))];
    record_attempts(
        &state,
        &export,
        &[
            attempt_fact("fast-standard", "fast", None, &anthropic),
            attempt_fact("standard", "standard", None, &anthropic),
        ],
    );
    announce(&state, "broca", "fast-standard", RUN, AT + 6);
    announce(&state, "broca", "standard", RUN, AT + 7);

    // Keep rewrite classification out of the fixture: the read should use
    // the latest committed cause, not infer one from these synthetic counts.
    state
        .with_conn(|conn| {
            for (step, cause) in [
                ("replacement", "unexplained"),
                ("replacement", "view_changed"),
                ("runner-only", "cache_expired"),
            ] {
                conn.execute(
                    "INSERT INTO step_cause(harness,step_ref,cause) VALUES ('pi',?1,?2)",
                    params![step, cause],
                )
                .map_err(|error| error.to_string())?;
            }
            Ok(())
        })
        .unwrap();
    state
}

#[test]
fn step_bars_v2_match_full_rows_and_served_vectors() {
    let state = fixture();
    let summary_v1 = json!({"sessions":[SESSION]});
    let summary_params = json!({"sessions":[SESSION],"version":2});
    let changes_v1 = json!({"view":"changes","after":"c0"});
    let changes_params = json!({"view":"changes","after":"c0","version":2});
    let summary = served(&state, OP_STEPS_SUMMARY, &summary_params);
    let changes = served(&state, OP_STEPS_READ, &changes_params);
    for (method, v1, v2, path) in [
        (OP_STEPS_SUMMARY, summary_v1, &summary, "/sessions/0/steps"),
        (OP_STEPS_READ, changes_v1, &changes, "/rows"),
    ] {
        let omitted = served(&state, method, &v1);
        let mut explicit = v1;
        explicit["version"] = json!(1);
        assert_eq!(
            serde_json::to_vec(&omitted).unwrap(),
            serde_json::to_vec(&served(&state, method, &explicit)).unwrap()
        );
        assert_eq!(omitted, without_v2(v2, path));
    }

    let full = feed(&state, json!({}));
    let summary_rows = &summary["sessions"][0]["steps"];
    for (step, source, turn) in [
        ("plain", "file", None),
        ("first", "file", Some("YR7yPoTZ")),
        ("replacement", "file", Some("YR7yPoTZ")),
        ("different", "file", Some("uj_K41Wg")),
        ("runner-only", "runner", Some("uj_K41Wg")),
        ("fast-standard", "runner", None),
        ("standard", "runner", None),
    ] {
        let full = row(&full["rows"], step);
        let bar = row(summary_rows, step);
        let changed = row(&changes["rows"], step);
        assert_eq!(bar["source"], source);
        assert_projection(bar, full);
        assert_projection(changed, full);
        assert_eq!(bar["turn"], changed["turn"]);
        if let Some(turn) = turn {
            assert_eq!(bar["turn"], turn);
        }
    }
    let fast = row(summary_rows, "fast-standard");
    assert_eq!(fast["service_tier_applied"], "fast");
    assert_eq!(fast["service_tier_served"], "standard");
    assert_eq!(
        row(&full["rows"], "standard")["service_tier_served"],
        "standard"
    );
    assert!(FIELDS
        .iter()
        .all(|name| row(summary_rows, "plain").get(name).is_none()));
    assert_eq!(row(summary_rows, "replacement")["view_version"], 7);
    assert_eq!(row(&full["rows"], "runner-only")["view_version"], 7);
    assert!(row(summary_rows, "runner-only")
        .get("view_version")
        .is_none());

    model_runner_history_matches(&state, summary_rows);
    let [history, older] = history_pages(&state, summary_rows);
    save_vectors([
        ("summary.json", frame(OP_STEPS_SUMMARY, summary_params, summary), "The startup chart, with a file replacement, two turns, a fast request served at standard, and a bar with no new fields."),
        ("changes.json", frame(OP_STEPS_READ, changes_params, changes), "The same bars from the change feed. The runner-only bar has a cause other than `view_changed`, so it does not carry its view version."),
        ("history.json", history, "The newest two history bars, oldest first. Use the first bar's history cursor to read back."),
        ("history-older.json", older, "The preceding two bars, using `before_cursor` from the newer page."),
        ("refusals.json", refusals(&state), "Out-of-range versions, unknown views, a nonnumeric version and a version on a full read."),
    ]);
}

fn model_runner_history_matches(state: &SharedState, summary: &Value) {
    let full_params = json!({"harness":"broca","session":SESSION});
    let full = served(state, OP_CACHE_STEPS, &full_params);
    let mut bar_params = full_params;
    bar_params["view"] = json!("bars");
    let history = served(state, OP_CACHE_STEPS, &bar_params);
    for step in ["fast-standard", "standard"] {
        let bar = row(&history["steps"], step);
        assert_projection(bar, row(&full["steps"], step));
        for field in ["turn", "service_tier_applied", "service_tier_served"] {
            assert_eq!(bar.get(field), row(summary, step).get(field));
        }
    }
}

fn history_pages(state: &SharedState, summary: &Value) -> [Value; 2] {
    let full_params = json!({"harness":"pi","session":SESSION});
    let mut bar_params = full_params.clone();
    bar_params["view"] = json!("bars");
    let query = serde_json::from_value::<CacheStepsRequest>(full_params.clone())
        .unwrap()
        .validate()
        .unwrap();
    assert!(
        state.recent_steps_answer(&query).is_none(),
        "initial request uses the store"
    );
    let whole = served(state, OP_CACHE_STEPS, &bar_params);
    let full = served(state, OP_CACHE_STEPS, &full_params);
    assert_eq!(whole["steps"].as_array().unwrap().len(), 4);
    for (bar, full) in whole["steps"]
        .as_array()
        .unwrap()
        .iter()
        .zip(full["steps"].as_array().unwrap())
    {
        assert_projection(bar, full);
        let feed_bar = row(summary, bar["step_ref"].as_str().unwrap());
        for name in ["cache_read", "prompt", "estimated"].iter().chain(&FIELDS) {
            assert_eq!(bar.get(name), feed_bar.get(name), "{name}: {bar}");
        }
        assert_eq!(bar["harness"], "pi");
        assert_eq!(bar["cursor"], full["cursor"]);
        assert!(bar.get("source").is_none());
        assert!(bar.get("order").is_none());
    }
    state.rebuild_recent_steps();
    assert!(
        state.recent_steps_answer(&query).is_some(),
        "repeat request uses memory"
    );
    assert_eq!(served(state, OP_CACHE_STEPS, &bar_params), whole);
    assert_eq!(served(state, OP_CACHE_STEPS, &full_params), full);

    let mut after = bar_params.clone();
    after["after_cursor"] = whole["steps"][1]["cursor"].clone();
    let tail = served(state, OP_CACHE_STEPS, &after);
    assert_eq!(
        tail["steps"],
        json!(&whole["steps"].as_array().unwrap()[2..])
    );

    bar_params["limit"] = json!(2);
    let newer = served(state, OP_CACHE_STEPS, &bar_params);
    assert_eq!(newer["earlier_steps"], true);
    let mut older_params = bar_params.clone();
    older_params["before_cursor"] = newer["steps"][0]["cursor"].clone();
    let older = served(state, OP_CACHE_STEPS, &older_params);
    assert_eq!(older["earlier_steps"], false);
    assert_eq!(
        older["steps"]
            .as_array()
            .unwrap()
            .iter()
            .chain(newer["steps"].as_array().unwrap())
            .collect::<Vec<_>>(),
        whole["steps"]
            .as_array()
            .unwrap()
            .iter()
            .collect::<Vec<_>>()
    );
    [
        frame(OP_CACHE_STEPS, bar_params, newer),
        frame(OP_CACHE_STEPS, older_params, older),
    ]
}

fn frame(method: &str, params: Value, result: Value) -> Value {
    json!({"request":{"method":method,"params":params},"reply":{"result":result}})
}

fn refusals(state: &SharedState) -> Value {
    let mut cases = Vec::new();
    for (method, params, expected) in [
        (
            OP_STEPS_SUMMARY,
            json!({"sessions":[],"version":0}),
            "invalid_request",
        ),
        (
            OP_STEPS_SUMMARY,
            json!({"sessions":[],"version":3}),
            "invalid_request",
        ),
        (
            OP_STEPS_READ,
            json!({"view":"changes","after":"c0","version":0}),
            "invalid_request",
        ),
        (
            OP_STEPS_READ,
            json!({"view":"changes","after":"c0","version":3}),
            "invalid_request",
        ),
        (
            OP_STEPS_READ,
            json!({"view":"changes","after":"c0","version":"2"}),
            "malformed",
        ),
        (
            OP_STEPS_READ,
            json!({"view":"other","after":"c0"}),
            "malformed",
        ),
        (OP_STEPS_READ, json!({"version":2}), "invalid_request"),
        (
            OP_CACHE_STEPS,
            json!({"harness":"pi","session":SESSION,"view":"other"}),
            "malformed",
        ),
    ] {
        let (code, message) = dispatch(state, method, params.clone()).unwrap_err();
        assert_eq!(code, expected, "{method}: {params}");
        cases.push(json!({"request":{"method":method,"params":params},"reply":{"error":{"code":code,"message":message}}}));
    }
    json!(cases)
}

fn save_vectors(frames: [(&str, Value, &str); 5]) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/usage-steps-summary-v2");
    let regenerate = std::env::var_os("ASTROCYTE_REGENERATE_STEP_BARS_V2").is_some();
    if regenerate {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let save = |name, bytes: &[u8]| {
        let path = dir.join(name);
        if regenerate {
            std::fs::write(path, bytes).unwrap();
        } else {
            assert_eq!(std::fs::read(path).unwrap(), bytes, "{name}");
        }
    };
    let mut sums = String::new();
    let mut readme = String::from(
        "# Small step bars v2\n\n\
         Requests and replies from the Spending Tracker. All identifiers, times and counts are invented.\n\n\
         The Tracker lists the capability `usage-steps-summary/v2` when it serves all three:\n\
         `usage.steps.summary` and `usage.steps.read` (`view: \"changes\"`) with `version: 2`,\n\
         and `usage.cache.steps` with `view: \"bars\"`.\n\n\
         Regenerate this unpublished set with `ASTROCYTE_REGENERATE_STEP_BARS_V2=1 cargo test\n\
         --workspace --locked step_bars_v2_match_full_rows_and_served_vectors`.\n\n\
         | File | What it shows | SHA-256 |\n| --- | --- | --- |\n",
    );
    for (name, value, description) in frames {
        let mut bytes = serde_json::to_vec_pretty(&value).unwrap();
        bytes.push(b'\n');
        let hash = format!("{:x}", Sha256::digest(&bytes));
        writeln!(sums, "{hash}  {name}").unwrap();
        writeln!(readme, "| `{name}` | {description} | `{hash}` |").unwrap();
        save(name, &bytes);
    }
    save("README.md", readme.as_bytes());
    save("SHA256SUMS", sums.as_bytes());
}
