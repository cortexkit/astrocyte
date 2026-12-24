//! Chats read back page by page, and the chats on Model Runner: the published
//! samples of `usage-cache-steps-history-v1`, and how the recorded attempts
//! relate to the live feed's rows of the same chat.
//!
//! The attempts go through Model Runner's export store and the source that
//! reads it, and the live rows through the step events. All names, times and
//! counts are invented.

use std::fmt::Write as _;
use std::path::Path;

use cortexkit_bus_naming::AccountNames;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::HandlerOutcome;

use super::store::{self, OMP};
use super::{at, harness_step, served, OP};
use crate::refresher::broca_source::{tests as model_runner, BROCA_SOURCE_KEY};
use crate::refresher::drain_once;
use crate::state::{now_ms, test_state, SharedState};

const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/usage-cache-steps-history-v1"
);
const CHAT: &str = "ses_ck_runner_chat";
const OMP_CHAT: &str = "ses_ck_omp_chat";
/// Far ahead, so no step leaves the feed's day while a test runs.
const AT: i64 = 4_000_000_000_000;

/// One provider attempt, as Model Runner both announces and exports it.
struct Tried {
    id: &'static str,
    at: i64,
    outcome: &'static str,
    content_received: bool,
    model: &'static str,
    level: &'static str,
    /// The level the provider says it answered at, in its own words.
    served_level: Option<&'static str>,
    /// The reported counts under their wire names, or null.
    usage: Value,
    estimated: Value,
}

fn tried(id: &'static str, second: i64, usage: Value) -> Tried {
    Tried {
        id,
        at: AT + second * 1_000,
        outcome: "complete",
        content_received: true,
        model: "example-large",
        level: "standard",
        served_level: None,
        usage,
        estimated: json!([]),
    }
}

impl Tried {
    /// The exported fact. With `models` over one, the provider handed the
    /// attempt on, and each model has a share with the same counts.
    fn fact(&self, models: usize) -> Value {
        let mut fact = json!({
            "kind": "model_attempt", "fact_id": format!("fact-{}", self.id), "run_id": "run-example",
            "session": {"project_root": "/example", "harness": "runner", "session": CHAT},
            "step_id": 1, "attempt": 0, "attempt_id": self.id, "outcome": self.outcome,
            "provider": "anthropic", "model": self.model,
            "reasoning_included_in_output": true, "requested_service_tier": self.level,
            "content_received": self.content_received, "response_bytes": 64,
            "auth_selection": "apikey:example", "charge_basis": "metered_api",
            "sent_at_ms": self.at, "recorded_at_ms": self.at + 500, "estimated": self.estimated,
        });
        if !self.usage.is_null() {
            fact["usage_by_model"] = (0..models)
                .map(|index| {
                    json!({
                        "provider": "anthropic", "model": self.model, "usage": self.usage,
                        "served_service_tier": self.served_level,
                        "segment_fact_id": format!("segment-{}-{index}", self.id),
                    })
                })
                .collect();
        }
        fact
    }

    /// Publish the step's event, which becomes its live row.
    fn announce(&self, state: &SharedState) {
        let names = AccountNames::derive("box_feed").unwrap();
        let (subject, body) = crate::runner_steps::test_event(&names, "minimal", "broca", |body| {
            body["attempt_id"] = json!(self.id);
            body["run_id"] = json!("run-example");
            body["session"] = json!(CHAT);
            body["provider"] = json!("anthropic");
            body["model"] = json!(self.model);
            body["started_at_ms"] = json!(self.at);
            body["finished_at_ms"] = json!(self.at + 500);
            body["finish_reason"] = json!("end_turn");
            // Only a stopped step's event can have estimated counts.
            body["terminal_status"] = json!(match self.outcome {
                "complete" => "completed",
                "cancelled" => "cancelled",
                _ => "failed",
            });
            body["context_limit"] = json!(200_000);
            for (name, count) in self.usage.as_object().into_iter().flatten() {
                body[name] = count.clone();
            }
            if self.usage.get("reasoning_tokens").is_some() {
                body["reasoning_included_in_output"] = json!(true);
            }
            if self.estimated != json!([]) {
                body["estimated"] = self.estimated.clone();
            }
        });
        crate::runner_steps::admit(state, &subject, &body);
    }
}

/// The sum of a whole run, as Model Runner exported its calls before it
/// exported each attempt.
fn run_sum() -> Value {
    json!({
        "run_id": "run-old", "fact_id": "fact-run-sum", "segment_ordinal": 0,
        "session": {"project_root": "/example", "harness": "runner", "session": CHAT},
        "provider": "anthropic", "model": "example-large", "auth_selection": "apikey:example",
        "charge_basis": "metered_api", "retries_used": 0, "occurred_at_ms": AT - 60_000,
        "terminal_reason": "completed",
        "usage": {"input_tokens": 400_000, "cached_input_tokens": 900_000, "output_tokens": 2_000},
    })
}

/// Record exported facts through the source that reads Model Runner's store.
fn record(state: &SharedState, facts: &[Value]) {
    let directory = tempfile::TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    model_runner::create_store(&path, "history", 1);
    for (seq, fact) in (1..).zip(facts) {
        let fact_id = fact["fact_id"].as_str().unwrap();
        model_runner::add_segment(&path, seq, fact_id, &fact.to_string());
    }
    let source = model_runner::source(&path);
    let drained = drain_once(state, &source, BROCA_SOURCE_KEY, 100, now_ms()).unwrap();
    assert_eq!(
        drained.consumed_ordinal,
        Some(i64::try_from(facts.len()).unwrap())
    );
}

fn feed(state: &SharedState) -> Vec<u8> {
    match crate::step_feed::read_outcome(state, json!({})) {
        HandlerOutcome::Response(reply) => reply,
        _ => panic!("the feed read was refused"),
    }
}

fn feed_rows(feed: &[u8]) -> Vec<Value> {
    let page = serde_json::from_slice::<Value>(feed).unwrap();
    page["result"]["rows"].as_array().unwrap().clone()
}

fn history(state: &SharedState) -> Vec<Value> {
    let params = json!({"harness": "broca", "session": CHAT});
    let reply = crate::ops::dispatch(state, OP, params).unwrap();
    reply["steps"].as_array().unwrap().clone()
}

/// A chat with every kind of verdict and ending.
fn live_chat() -> Vec<Tried> {
    let usage = |input: u64, read: u64, write: u64| {
        json!({
            "input_tokens": input, "cached_input_tokens": read, "cache_write_tokens": write,
            "output_tokens": 300, "reasoning_tokens": 120,
        })
    };
    vec![
        tried("att-1", 1, usage(2_000, 0, 40_000)),
        tried("att-2", 2, usage(500, 40_000, 1_500)),
        Tried {
            outcome: "connect_failed",
            content_received: false,
            ..tried("att-3", 3, Value::Null)
        },
        Tried {
            outcome: "chunk_error",
            estimated: json!(["input_tokens", "output_tokens"]),
            ..tried("att-4", 4, usage(3_000, 36_000, 0))
        },
        tried("att-5", 5, usage(1_000, 20_000, 0)),
        Tried {
            outcome: "cancelled",
            model: "example-small",
            ..tried("att-6", 6, usage(9_000, 0, 0))
        },
        tried(
            "att-7",
            7,
            json!({"input_tokens": 4_000, "output_tokens": 9}),
        ),
        tried("att-8", 8, usage(10, 8_900, 0)),
    ]
}

/// The recorded steps of a chat that is wholly in the live feed are its live
/// rows. Only the finish reason and the context window are the live row's own.
#[test]
fn recorded_model_runner_steps_agree_with_their_live_rows() {
    let state = test_state();
    let mut chat = live_chat();
    chat[1].level = "fast";
    chat[1].served_level = Some("priority");
    chat[4].served_level = Some("default");
    for step in &chat {
        step.announce(&state);
    }
    record(&state, &chat.iter().map(|s| s.fact(1)).collect::<Vec<_>>());
    let (live, steps) = (feed_rows(&feed(&state)), history(&state));
    assert_eq!(steps.len(), chat.len());
    assert_eq!(live.len(), chat.len());
    let mut verdicts = std::collections::BTreeSet::new();
    for (step, tried) in steps.iter().zip(&chat) {
        assert_eq!(step["step_ref"], tried.id);
        let row = live.iter().find(|row| row["step_ref"] == tried.id);
        let row = row.unwrap_or_else(|| panic!("{} has no live row", tried.id));
        assert_eq!(row["source"], "runner");
        let names = step.as_object().unwrap().keys();
        for name in names.chain(row.as_object().unwrap().keys()) {
            // What the live row alone has, and the place in each read.
            let own = [
                "cursor",
                "finish",
                "context_limit",
                "harness",
                "session",
                "source",
            ];
            // A live row isn't sent again to say that a reply was standard.
            let standard = name == "service_tier_served" && step[name] == "standard";
            if standard {
                assert!(row.get(name).is_none(), "{}", tried.id);
            } else if !own.contains(&name.as_str()) {
                assert_eq!(step.get(name), row.get(name), "{name} of {}", tried.id);
            }
        }
        assert!(step.get("context_limit").is_none());
        verdicts.insert(step["verdict"].as_str().unwrap().to_owned());
    }
    assert!(verdicts.len() >= 5, "{verdicts:?}");
    assert_eq!(steps[1]["service_tier_applied"], "fast");
    assert_eq!(steps[1]["service_tier_served"], "priority");
    assert_eq!(steps[4]["service_tier_served"], "standard");
    assert_eq!(steps[1]["run_id"], "run-example");
    assert_eq!(steps[3]["estimated"], json!(["input", "output"]));
    assert_eq!(steps[5]["cause"], "account_or_model_changed");
    let finishes = steps.iter().map(|step| step["finish"].as_str().unwrap());
    assert_eq!(
        finishes.collect::<Vec<_>>(),
        [
            "completed",
            "completed",
            "failed",
            "cut",
            "completed",
            "cancelled",
            "completed",
            "completed"
        ]
    );
}

/// Recording a chat's attempts changes nothing in the live feed, whichever
/// comes first, and never brings the chat into the steps kept in memory or the
/// session list.
#[test]
fn recorded_model_runner_attempts_leave_the_feed_and_the_memory_alone() {
    let chat = live_chat();
    let mut facts = vec![run_sum()];
    facts.extend(chat.iter().map(|step| step.fact(1)));
    let table = |state: &SharedState| {
        state
            .with_conn(|conn| {
                conn.prepare(
                    "SELECT json_array(feed_cursor,harness,step_ref,source,session,
                         committed_at_ms,row_json) FROM step_feed ORDER BY feed_cursor",
                )
                .and_then(|mut rows| rows.query_map([], |row| row.get(0))?.collect())
                .map_err(|error| error.to_string())
            })
            .unwrap()
    };
    let state = test_state();
    state.rebuild_recent_steps();
    // Another harness's chat under the same session id.
    crate::step_feed::record_steps_for_test(
        &state,
        "pi",
        &[crate::step_feed::TestStep {
            occurred_at_ms: AT,
            ..crate::step_feed::TestStep::now(CHAT, "pi-1")
        }],
        false,
    )
    .unwrap();
    for step in &chat {
        step.announce(&state);
    }
    let before: (Vec<u8>, Vec<String>) = (feed(&state), table(&state));
    record(&state, &facts);
    assert_eq!((feed(&state), table(&state)), before);
    assert_eq!(history(&state).len(), chat.len());

    let in_memory = |state: &SharedState| {
        state.with_recent_steps_for_test(|memory| {
            (memory.kept("broca", CHAT), memory.kept("pi", CHAT))
        })
    };
    assert_eq!(in_memory(&state), (None, Some(1)));
    state.rebuild_recent_steps();
    assert_eq!(in_memory(&state), (None, Some(1)));
    let sessions = crate::ops::OP_CACHE_SESSIONS;
    let listed = crate::ops::dispatch(&state, sessions, json!({"since_ms": AT - 100_000})).unwrap();
    let listed = listed["sessions"].as_array().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0]["harness"], "pi");
    let refused = crate::ops::dispatch(&state, sessions, json!({"harness": "broca"}));
    assert_eq!(refused.unwrap_err().0, "unknown_harness");

    // The records can also come first. The live rows are still the runner's.
    let recorded_first = test_state();
    record(&recorded_first, &facts);
    assert!(feed_rows(&feed(&recorded_first)).is_empty());
    for step in &chat {
        step.announce(&recorded_first);
    }
    let rows = |state: &SharedState| {
        let mut rows = feed_rows(&feed(state));
        rows.retain(|row| row["harness"] == "broca");
        for row in &mut rows {
            row.as_object_mut().unwrap().remove("cursor");
        }
        rows
    };
    assert_eq!(rows(&recorded_first), rows(&state));
}

/// The published chat on Model Runner. The run sum before the first attempt
/// and the attempt that two models answered are recorded, and are no steps.
fn publish_runner_chat(state: &SharedState) {
    let split = tried(
        "att-split",
        4,
        json!({"input_tokens": 90, "cached_input_tokens": 70_000, "output_tokens": 5}),
    );
    let steps = [
        tried(
            "att-1",
            1,
            json!({
                "input_tokens": 2_000, "cached_input_tokens": 0, "cache_write_tokens": 40_000,
                "output_tokens": 300, "reasoning_tokens": 120,
            }),
        ),
        Tried {
            level: "fast",
            served_level: Some("priority"),
            ..tried(
                "att-2",
                2,
                json!({
                    "input_tokens": 500, "cached_input_tokens": 40_000,
                    "cache_write_tokens": 1_500, "output_tokens": 80,
                }),
            )
        },
        Tried {
            outcome: "connect_failed",
            content_received: false,
            ..tried("att-3", 3, Value::Null)
        },
        Tried {
            outcome: "chunk_error",
            estimated: json!(["output_tokens"]),
            ..tried(
                "att-4",
                5,
                json!({"input_tokens": 300, "cached_input_tokens": 41_500, "output_tokens": 40}),
            )
        },
        Tried {
            outcome: "cancelled",
            ..tried(
                "att-5",
                6,
                json!({"input_tokens": 400, "cached_input_tokens": 41_000, "output_tokens": 12}),
            )
        },
        Tried {
            model: "example-small",
            ..tried(
                "att-6",
                7,
                json!({"input_tokens": 42_000, "cached_input_tokens": 0, "output_tokens": 210}),
            )
        },
    ];
    let mut facts = vec![run_sum()];
    facts.extend(steps.iter().map(|step| step.fact(1)));
    facts.insert(4, split.fact(2));
    record(state, &facts);
    // The live feed still has the newest two, with facts only an event tells.
    steps[4].announce(state);
    steps[5].announce(state);
}

/// The published chat of Oh My Pi. The first two dated steps share a time, and
/// one step has none.
fn publish_omp_chat(state: &SharedState) {
    let step = |step_ref: &'static str, at: Option<i64>, read: u64| store::Step {
        at,
        input: Some(300),
        cache_read: Some(read),
        output: Some(120),
        provider: Some("openai-codex"),
        model: Some("gpt-5.6-luna"),
        terminal_status: Some("stop"),
        ..harness_step(OMP, OMP_CHAT, step_ref)
    };
    store::record(
        &[
            step("omp-1", at(1), 9_000),
            step("omp-2", at(1), 9_300),
            step("omp-undated", None, 9_400),
            step("omp-3", at(2), 4_800),
        ],
        state,
    );
}

/// The samples are the served bytes. Set `ASTROCYTE_REGENERATE_CACHE_HISTORY`
/// to write them.
#[test]
fn cache_history_samples_are_the_served_bytes() {
    let state = test_state();
    publish_runner_chat(&state);
    publish_omp_chat(&state);

    let mut frames: Vec<(&str, Value, Vec<u8>, &str)> = Vec::new();
    let mut add = |file, params: Value, shows| {
        let body = served(&state, params.clone());
        let frame = serde_json::from_slice::<Value>(&body).unwrap();
        frames.push((file, params, body, shows));
        frame
    };
    // The page before the first step of `page`.
    let before = |page: &Value, params: &Value| {
        assert_eq!(page["result"]["earlier_steps"], true, "{page}");
        let mut params = params.clone();
        params["before_cursor"] = page["result"]["steps"][0]["cursor"].clone();
        params
    };
    let refs = |page: &Value| {
        let steps = page["result"]["steps"].as_array().unwrap().iter();
        steps
            .map(|step| step["step_ref"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };

    let runner = json!({"harness": "broca", "session": CHAT, "limit": 2});
    let newest = add(
        "reply-model-runner-1-newest.json",
        runner.clone(),
        "The newest two attempts, a cancelled one and one on another model that lost the cache. \
         `earlier_steps` is true. Both are also in the live feed, so they carry its evidence, \
         and the lost cache has a `cause`.",
    );
    let middle_params = before(&newest, &runner);
    let middle = add(
        "reply-model-runner-2-middle.json",
        middle_params.clone(),
        "The two attempts before them: one that failed without counts, and one that was cut, \
         with an estimated output.",
    );
    let oldest = add(
        "reply-model-runner-3-oldest.json",
        before(&middle, &runner),
        "The start of the chat: `earlier_steps` is false, and the first step is a `cold_start`, \
         the verdict of a chat's first step. The second one asked for the fast level, and its reply says `priority`, \
         the provider's own word for it.",
    );
    assert_eq!(refs(&newest), ["att-5", "att-6"]);
    assert_eq!(refs(&middle), ["att-3", "att-4"]);
    assert_eq!(refs(&oldest), ["att-1", "att-2"]);
    assert_eq!(oldest["result"]["earlier_steps"], false);
    assert_eq!(oldest["result"]["steps"][0]["verdict"], "cold_start");
    assert_eq!(oldest["result"]["steps"][1]["service_tier_applied"], "fast");
    assert_eq!(
        oldest["result"]["steps"][1]["service_tier_served"],
        "priority"
    );
    assert_eq!(middle["result"]["steps"][0]["finish"], "failed");
    assert_eq!(middle["result"]["steps"][1]["finish"], "cut");
    assert_eq!(middle["result"]["steps"][1]["retention"], 1.0);
    assert_eq!(middle["result"]["steps"][1]["estimated"], json!(["output"]));
    assert_eq!(newest["result"]["steps"][0]["finish"], "cancelled");
    assert_eq!(
        newest["result"]["steps"][1]["cause"],
        "account_or_model_changed"
    );

    let omp = json!({"harness": OMP, "session": OMP_CHAT, "limit": 2});
    let newest = add(
        "reply-omp-1-newest.json",
        omp.clone(),
        "The newest two steps of a chat of Oh My Pi, which has three steps with a time and one \
         without. Every page counts the step without a time and none places it.",
    );
    let oldest = add(
        "reply-omp-2-oldest.json",
        before(&newest, &omp),
        "The step before them. It has the same time as the step it comes before.",
    );
    assert_eq!(refs(&newest), ["omp-2", "omp-3"]);
    assert_eq!(refs(&oldest), ["omp-1"]);
    assert_eq!(oldest["result"]["earlier_steps"], false);
    assert_eq!(oldest["result"]["undated_steps"], 1);

    let undated = newest["result"]["steps"][0]["cursor"].as_i64().unwrap() + 1;
    let of_runner = middle["result"]["steps"][0]["cursor"].clone();
    let with = |cursor: Value| {
        let mut params = omp.clone();
        params["before_cursor"] = cursor;
        params
    };
    let mut both = with(newest["result"]["steps"][0]["cursor"].clone());
    both["after_cursor"] = both["before_cursor"].clone();
    for (file, params, shows) in [
        (
            "rejected/reply-unknown-cursor.json",
            with(json!(9_999)),
            "`before_cursor` names no step.",
        ),
        (
            "rejected/reply-cursor-of-another-chat.json",
            with(of_runner),
            "`before_cursor` is a step of the chat on Model Runner.",
        ),
        (
            "rejected/reply-cursor-of-an-undated-step.json",
            with(json!(undated)),
            "`before_cursor` is the step without a time, which has no place to go back from.",
        ),
        (
            "rejected/reply-both-cursors.json",
            both,
            "`before_cursor` together with `after_cursor`.",
        ),
    ] {
        assert_eq!(add(file, params, shows)["error"]["code"], "invalid_request");
    }
    frames.push((
        "request-before-cursor.json",
        middle_params.clone(),
        serde_json::to_vec(&json!({"method": OP, "params": middle_params})).unwrap(),
        "The whole request frame of the middle page.",
    ));

    let regenerate = std::env::var_os("ASTROCYTE_REGENERATE_CACHE_HISTORY").is_some();
    if regenerate {
        std::fs::create_dir_all(Path::new(DIR).join("rejected")).unwrap();
    }
    let save = |file: &str, bytes: &[u8]| {
        let path = Path::new(DIR).join(file);
        if regenerate {
            std::fs::write(path, bytes).unwrap();
        } else {
            assert_eq!(
                String::from_utf8(std::fs::read(path).unwrap()).unwrap(),
                String::from_utf8(bytes.to_vec()).unwrap(),
                "{file}"
            );
        }
    };
    let (mut sums, mut table) = (String::new(), String::new());
    for (file, params, bytes, shows) in &frames {
        let hash = format!("{:x}", Sha256::digest(bytes));
        writeln!(sums, "{hash}  {file}").unwrap();
        writeln!(table, "| `{file}` | `{params}` | {shows} | `{hash}` |").unwrap();
        save(file, bytes);
    }
    save("SHA256SUMS", sums.as_bytes());
    save("README.md", readme(&table).as_bytes());
}

fn readme(table: &str) -> String {
    format!(
        "# Cache history v1\n\n\
         How an app reads a chat back to its start with `usage.cache.steps`: the exact bytes\n\
         of the operation's handler for a chat on Model Runner (`harness` is `broca`) in three\n\
         pages and a chat of Oh My Pi in two. All names, times and counts are invented.\n\n\
         The app asks for the newest steps, and then for the steps before the `cursor` of the\n\
         first one it has, while `earlier_steps` is true. A step's values are those of one read\n\
         of the whole chat, on every page.\n\n\
         The chat on Model Runner also has the sum of a whole run from before its attempts were\n\
         recorded one by one, and one attempt that two models answered. Neither is a step: they\n\
         are in no file, and no step is compared with them. A step's `step_ref` is the attempt's\n\
         id, as in the live feed. `finish` is how the attempt ended: `completed`, `cancelled`,\n\
         `cut` when some content had arrived, or `failed`. There is no `context_limit`.\n\n\
         | File | Request parameters | Shows | SHA-256 |\n| --- | --- | --- | --- |\n{table}\n\
         Regenerate with `ASTROCYTE_REGENERATE_CACHE_HISTORY=1 cargo test --workspace --locked\n\
         --lib cache_history_samples`. Without the switch the test compares every file, this one\n\
         included. Once a Git tag names the set, its bytes stay as they are, and a change gets a\n\
         new folder.\n"
    )
}
