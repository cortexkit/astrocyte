//! Antigravity's recorded requests served as the steps of its chats: from the
//! payer store the third-party harnesses write, through the source's drain and
//! the operations' own handlers.

use std::sync::atomic::AtomicBool;

use astrocyte_core::cache_diagnostics::{self as cache, StepRow};
use astrocyte_core::rewrite_evidence::Evidence;
use astrocyte_core::step_feed::{RunnerAppend, RunnerStep};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use subc_client_rs::{async_trait, HandlerOutcome};
use tempfile::TempDir;
use tokio::sync::{mpsc, watch};

use super::ThalamusPayerSource;
use crate::ops::{dispatch, OP_CACHE_SESSIONS, OP_CACHE_STEPS};
use crate::refresher::harness_drain::HarnessSource;
use crate::state::{leased_test_state, now_ms, test_state, SharedState};
use crate::step_feed::{read_outcome, record_steps_for_test, subscribe, NoticeSink, TestStep};
use crate::test_support::{thalamus_payer, HANG_GUARD};

pub(super) const HARNESS: &str = "antigravity";
pub(super) const SESSION: &str = "ag-chat-example";
/// Far ahead, so no step leaves the feed's day while a test runs.
pub(super) const AT: i64 = 4_000_000_000_000;

/// One request as the payer store records it.
pub(super) struct Request<'a> {
    pub harness: &'a str,
    pub kind: &'a str,
    pub attempt: &'a str,
    pub at: i64,
    pub model: &'a str,
    pub outcome: &'a str,
    /// The run whose turn sent the request.
    pub run: Option<&'a str>,
    /// The counts the provider reported, as `usage_json` holds them.
    pub usage: Value,
}

/// A completed main request with `input` uncached and `cached` cached tokens.
pub(super) fn main_request(attempt: &str, at: i64, input: u64, cached: u64) -> Request<'_> {
    Request {
        harness: HARNESS,
        kind: "main",
        attempt,
        at,
        model: "example-pro",
        outcome: "completed",
        run: None,
        usage: json!({
            "input_tokens": input, "cached_input_tokens": cached,
            "output_tokens": 300, "reasoning_tokens": 120,
        }),
    }
}

/// A title request: a small prompt of its own in the chat's session.
pub(super) fn title_request(attempt: &str, at: i64) -> Request<'_> {
    Request {
        kind: "title",
        model: "example-flash",
        usage: json!({"input_tokens": 210, "cached_input_tokens": 0, "output_tokens": 6}),
        ..main_request(attempt, at, 0, 0)
    }
}

/// The payer store of a computer with one Antigravity chat, and the state that
/// reads it.
pub(super) struct Chat {
    home: TempDir,
    store: Connection,
    source: ThalamusPayerSource,
    pub state: SharedState,
}

impl Chat {
    pub fn new() -> Self {
        Self::reading_into(test_state())
    }

    fn reading_into(state: SharedState) -> Self {
        let home = TempDir::new().unwrap();
        let store = thalamus_payer::open_store(home.path());
        store
            .execute(
                "INSERT INTO payer_session VALUES (?1,?2,'example-owner',?3)",
                params![HARNESS, SESSION, AT],
            )
            .unwrap();
        let source = ThalamusPayerSource::from_data_home(home.path().to_path_buf());
        state.rebuild_recent_steps();
        Self {
            home,
            store,
            source,
            state,
        }
    }

    /// The columns a newer writer adds for the turn that sent a request.
    pub fn add_turn_columns(&self) {
        self.store
            .execute_batch(
                "ALTER TABLE payer_record ADD COLUMN turn_id TEXT;
                 ALTER TABLE payer_record ADD COLUMN run_id TEXT;",
            )
            .unwrap();
    }

    pub fn write(&self, request: &Request<'_>) {
        let mut usage = json!({"usage": request.usage});
        if request.usage.get("reasoning_tokens").is_some() {
            usage["reasoning_included_in_output"] = json!(false);
        }
        thalamus_payer::insert_recorded_row(
            &self.store,
            &json!({
                "attempt_id": request.attempt, "harness": request.harness, "session": SESSION,
                "request_kind": request.kind, "recorded_at_ms": request.at, "provider": "google",
                "model": request.model, "charge_basis": "subscription_included",
                "auth_selection": "example-login", "outcome": request.outcome,
                "usage_json": usage.to_string(),
            }),
        );
        if let Some(run) = request.run {
            self.link(request.attempt, run);
        }
    }

    pub fn link(&self, attempt: &str, run: &str) {
        self.store
            .execute(
                "UPDATE payer_record SET turn_id=?2,run_id=?3 WHERE attempt_id=?1",
                params![attempt, format!("turn-of-{run}"), run],
            )
            .unwrap();
    }

    pub fn drain(&self) {
        self.source
            .drain_for_health(&self.state, AT, &AtomicBool::new(false))
            .unwrap();
    }

    pub fn record(&self, requests: &[Request<'_>]) {
        for request in requests {
            self.write(request);
        }
        self.drain();
    }

    /// `usage.cache.steps`, checked to be the same from the recent-steps
    /// memory, which must hold the chat, and from the store.
    pub fn steps(&self) -> Value {
        let params = json!({"harness": HARNESS, "session": SESSION});
        let query = serde_json::from_value::<cache::CacheStepsRequest>(params.clone())
            .unwrap()
            .validate()
            .unwrap();
        assert!(self.state.recent_steps_answer(&query).is_some());
        let served = dispatch(&self.state, OP_CACHE_STEPS, params).unwrap();
        let stored = self
            .state
            .with_read_op(|conn| {
                cache::steps_from_store(conn, &query)
                    .map_err(|error| ("internal".into(), format!("{error:?}")))
            })
            .unwrap();
        assert_eq!(served, serde_json::to_value(stored).unwrap());
        served
    }

    pub fn sessions(&self, mut params: Value) -> Value {
        params["since_ms"] = json!(AT - 1_000);
        dispatch(&self.state, OP_CACHE_SESSIONS, params).unwrap()
    }

    pub fn feed(&self, params: Value) -> Value {
        let HandlerOutcome::Response(reply) = read_outcome(&self.state, params) else {
            panic!("the feed read was refused");
        };
        serde_json::from_slice::<Value>(&reply).unwrap()["result"].clone()
    }

    fn announce(&self, step: &RunnerStep) -> RunnerAppend {
        self.state.publish_runner_step(step).unwrap()
    }

    fn ledger(&self) -> (i64, i64) {
        self.state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT (SELECT COUNT(*) FROM usage_event),(SELECT COUNT(*) FROM measurement)",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }
}

/// `field` of every row under `list`, in order.
fn column(reply: &Value, list: &str, field: &str) -> Vec<Value> {
    reply[list]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row[field].clone())
        .collect()
}

fn row<'a>(reply: &'a Value, list: &str, step_ref: &str) -> &'a Value {
    let mut rows = reply[list].as_array().unwrap().iter();
    rows.find(|row| row["step_ref"] == step_ref)
        .unwrap_or_else(|| panic!("no {step_ref} in {reply}"))
}

struct Sink(mpsc::UnboundedSender<Vec<u8>>);

#[async_trait]
impl NoticeSink for Sink {
    async fn emit(&self, notice: Vec<u8>) -> Result<(), String> {
        self.0.send(notice).map_err(|error| error.to_string())
    }

    async fn ended(&self) {
        std::future::pending::<()>().await;
    }
}

/// The bytes of the first notice a subscription with `params` gets for what
/// `change` does.
pub(super) async fn notice(state: &SharedState, params: Value, change: impl FnOnce()) -> Vec<u8> {
    let (sent, mut notices) = mpsc::unbounded_channel();
    let sink = Sink(sent);
    let (stop, stopping) = watch::channel(false);
    let stream = subscribe(state, params, &sink, stopping);
    tokio::pin!(stream);
    let notice = tokio::select! {
        biased;
        outcome = &mut stream => panic!("the subscription ended first: {outcome:?}"),
        notice = async {
            change();
            tokio::time::timeout(HANG_GUARD, notices.recv()).await
        } => notice.expect("no notice").unwrap(),
    };
    stop.send(true).unwrap();
    let ended = tokio::time::timeout(HANG_GUARD, stream).await.unwrap();
    assert!(matches!(ended, HandlerOutcome::Streamed));
    notice
}

/// The three main requests are the chat's steps in every read. The third one
/// reads less from the cache than the second left there. The titles between
/// them appear nowhere and change no verdict: against a title's prompt of 210
/// tokens, neither the lost cache nor the dropped prompt would show.
#[tokio::test]
async fn antigravity_main_requests_are_steps_in_every_read_and_titles_are_not() {
    let chat = Chat::new();
    let filter = json!({"harness": HARNESS, "session": SESSION});
    let notice = notice(&chat.state, filter.clone(), || {
        chat.record(&[
            main_request("ag-1", AT, 30_000, 0),
            title_request("ag-title-1", AT + 1),
            main_request("ag-2", AT + 2, 2_000, 30_000),
            title_request("ag-title-2", AT + 3),
            main_request("ag-3", AT + 4, 6_000, 8_000),
            title_request("ag-title-3", AT + 5),
        ]);
    })
    .await;

    let steps = chat.steps();
    assert_eq!(steps["harness"], HARNESS);
    assert_eq!(
        column(&steps, "steps", "step_ref"),
        ["ag-1", "ag-2", "ag-3"]
    );
    assert_eq!(
        column(&steps, "steps", "verdict"),
        ["cold_start", "stable", "bust"]
    );
    assert_eq!(
        column(&steps, "steps", "prompt_dropped"),
        [false, false, true]
    );
    assert_eq!(steps["steps"][2]["retention"], 0.25);
    assert_eq!(steps["steps"][2]["cause"], "unexplained");
    assert_eq!(steps["steps"][1]["input"], 2_000);
    assert_eq!(steps["steps"][1]["cache_read"], 30_000);
    assert_eq!(
        steps["steps"][1]["output"], 420,
        "reasoning is part of output"
    );
    assert_eq!(steps["steps"][1]["reasoning"], 120);
    assert_eq!(steps["steps"][1]["finish"], "completed");
    assert!(
        steps["steps"][1].get("cache_write").is_none(),
        "an unreported cache write is no zero"
    );

    for params in [json!({}), json!({"harness": HARNESS})] {
        let sessions = chat.sessions(params);
        assert_eq!(sessions["sessions"].as_array().unwrap().len(), 1);
        let session = &sessions["sessions"][0];
        assert_eq!(session["harness"], HARNESS);
        assert_eq!(session["session"], SESSION);
        assert_eq!(session["steps"], 3);
        assert_eq!(session["busts"], 1);
        assert_eq!(session["last_activity_ms"], AT + 4);
        assert_eq!(session["hit_ratio"], 0.5, "38,000 of 76,000 tokens");
    }

    for params in [json!({}), filter] {
        let feed = chat.feed(params);
        assert_eq!(column(&feed, "rows", "step_ref"), ["ag-1", "ag-2", "ag-3"]);
        for fed in feed["rows"].as_array().unwrap() {
            assert_eq!(fed["harness"], HARNESS);
            assert_eq!(fed["session"], SESSION);
            assert_eq!(fed["source"], "file");
            // The feed row is the history's step with the feed's own cursor.
            let mut step = row(&steps, "steps", fed["step_ref"].as_str().unwrap()).clone();
            for (field, value) in step.as_object_mut().unwrap() {
                if field != "cursor" {
                    assert_eq!(&fed[field], value, "{field}");
                }
            }
        }
        assert_eq!(
            notice,
            json!({"through": feed["through"]}).to_string().into_bytes()
        );
    }
}

/// A failed request reports no counts. It is a step of unknown cache health
/// without made-up zeros, and the step after it is compared with the last one
/// that did report its cache.
#[test]
fn an_antigravity_request_without_counts_is_a_step_of_unknown_health() {
    let chat = Chat::new();
    chat.record(&[
        main_request("ag-1", AT, 2_000, 40_000),
        Request {
            outcome: "failed",
            usage: json!({}),
            ..main_request("ag-failed", AT + 1, 0, 0)
        },
        main_request("ag-2", AT + 2, 500, 21_000),
    ]);
    let steps = chat.steps();
    let failed = row(&steps, "steps", "ag-failed");
    assert_eq!(failed["verdict"], "unknown");
    assert_eq!(failed["finish"], "failed");
    assert_eq!(failed["prompt"], 0);
    assert_eq!(failed["prompt_dropped"], false);
    for count in ["input", "cache_read", "cache_write", "output", "reasoning"] {
        assert!(failed.get(count).is_none(), "{count}: {failed}");
    }
    let next = row(&steps, "steps", "ag-2");
    assert_eq!(next["retention"], 0.5);
    assert_eq!(next["prompt_dropped"], true);
    assert_eq!(chat.sessions(json!({}))["sessions"][0]["steps"], 3);
    let feed = chat.feed(json!({}));
    assert_eq!(row(&feed, "rows", "ag-failed")["prompt_dropped"], false);
}

/// Another model has no cache of the chat yet, and the lost cache says so.
#[test]
fn a_model_change_explains_an_antigravity_cache_loss() {
    let chat = Chat::new();
    chat.record(&[
        main_request("ag-1", AT, 2_000, 40_000),
        title_request("ag-title", AT + 1),
        Request {
            model: "example-ultra",
            ..main_request("ag-2", AT + 2, 42_500, 0)
        },
    ]);
    let steps = chat.steps();
    let feed = chat.feed(json!({}));
    for lost in [row(&steps, "steps", "ag-2"), row(&feed, "rows", "ag-2")] {
        assert_eq!(lost["model"], "example-ultra");
        assert_eq!(lost["verdict"], "full_bust");
        assert_eq!(lost["cause"], "account_or_model_changed");
    }
}

/// `thalamus-harness` records requests of other harnesses that no transcript
/// holds. They are no steps, and a session of another harness with the same id
/// keeps its own steps and verdicts.
#[test]
fn other_harnesses_calls_and_sessions_of_the_same_id_stay_apart() {
    let chat = Chat::new();
    let others = [
        ("pi", "keep_warm"),
        ("opencode", "title"),
        ("claude-code", "prime"),
    ];
    let mut requests = Vec::new();
    for (index, attempt) in ["ag-1", "ag-2"].into_iter().enumerate() {
        let at = AT + 10 * i64::try_from(index).unwrap();
        requests.push(main_request(attempt, at, 1_000, 50_000));
        for (offset, (harness, kind)) in (1..).zip(others) {
            requests.push(Request {
                harness,
                kind,
                ..main_request(
                    ["w1", "w2", "w3", "w4", "w5", "w6"]
                        [index * 3 + usize::try_from(offset).unwrap() - 1],
                    at + offset,
                    10,
                    0,
                )
            });
        }
    }
    chat.record(&requests);
    assert_eq!(chat.ledger().0, 8, "every request is recorded");
    let before = chat.steps();
    assert_eq!(column(&before, "steps", "step_ref"), ["ag-1", "ag-2"]);
    assert_eq!(
        column(&before, "steps", "verdict"),
        ["cold_start", "stable"]
    );

    record_steps_for_test(
        &chat.state,
        "pi",
        &[
            TestStep {
                occurred_at_ms: AT + 5,
                ..TestStep::now(SESSION, "pi-1")
            },
            TestStep {
                occurred_at_ms: AT + 6,
                cache_read: 0,
                ..TestStep::now(SESSION, "pi-2")
            },
        ],
        false,
    )
    .unwrap();
    assert_eq!(chat.steps(), before);
    let pi = dispatch(
        &chat.state,
        OP_CACHE_STEPS,
        json!({"harness": "pi", "session": SESSION}),
    )
    .unwrap();
    assert_eq!(column(&pi, "steps", "step_ref"), ["pi-1", "pi-2"]);
    assert_eq!(column(&pi, "steps", "verdict"), ["cold_start", "full_bust"]);

    let sessions = chat.sessions(json!({}));
    assert_eq!(column(&sessions, "sessions", "harness"), [HARNESS, "pi"]);
    assert_eq!(column(&sessions, "sessions", "steps"), [2, 2]);
    let feed = chat.feed(json!({}));
    assert_eq!(
        column(&feed, "rows", "step_ref"),
        ["ag-1", "ag-2", "pi-1", "pi-2"]
    );
    let own = chat.feed(json!({"harness": HARNESS, "session": SESSION}));
    assert_eq!(column(&own, "rows", "step_ref"), ["ag-1", "ag-2"]);
    let producer = chat.feed(json!({"harness": "thalamus-harness", "session": SESSION}));
    assert_eq!(producer["rows"], json!([]));
}

/// The live event a runner will publish for a request, as the feed gets it.
fn live(attempt: &str, at: i64, input: Option<u64>, cached: Option<u64>) -> RunnerStep {
    RunnerStep {
        runner: "thalamus-harness".into(),
        evidence: Evidence {
            started_at_ms: Some(u64::try_from(at - 100).unwrap()),
            finished_at_ms: Some(u64::try_from(at).unwrap()),
            ..Evidence::default()
        },
        harness: HARNESS.into(),
        session: SESSION.into(),
        run_id: "run-live".into(),
        step: StepRow {
            cursor: 0,
            step_ref: attempt.into(),
            occurred_at_ms: at,
            input,
            cache_read: cached,
            cache_write: None,
            output: None,
            reasoning: None,
            provider: Some("google".into()),
            model: Some("example-pro".into()),
            finish: None,
            context_limit: None,
            request_body_len: None,
            several_turns: false,
        },
        cache_write_5m: None,
        cache_write_1h: None,
        estimated: Vec::new(),
        cache_chain: None,
        message_id: None,
    }
}

/// A request announced on the bus and recorded later is one step: the recorded
/// row replaces the live one, with the counts the live one did not have yet. A
/// live step is judged against the recorded steps before it.
#[test]
fn a_recorded_antigravity_request_replaces_its_live_row() {
    let chat = Chat::new();
    chat.add_turn_columns();
    chat.record(&[
        main_request("ag-1", AT, 2_000, 40_000),
        title_request("ag-title", AT + 1),
    ]);
    let announced = live("ag-2", AT + 10, Some(1_000), Some(10_500));
    assert_eq!(chat.announce(&announced), RunnerAppend::Appended);
    let cut = live("ag-cut", AT + 20, None, None);
    assert_eq!(chat.announce(&cut), RunnerAppend::Appended);
    let feed = chat.feed(json!({}));
    let row_before = row(&feed, "rows", "ag-2").clone();
    assert_eq!(row_before["source"], "runner");
    assert_eq!(row_before["verdict"], "bust");
    assert_eq!(row_before["retention"], 0.25);
    assert_eq!(row(&feed, "rows", "ag-cut")["verdict"], "unknown");
    assert!(row(&feed, "rows", "ag-cut").get("input").is_none());

    chat.record(&[
        Request {
            run: Some("run-recorded"),
            ..main_request("ag-2", AT + 10, 1_000, 10_500)
        },
        Request {
            outcome: "cut",
            usage: json!({"input_tokens": 900, "cached_input_tokens": 11_000}),
            ..main_request("ag-cut", AT + 20, 0, 0)
        },
    ]);
    let feed = chat.feed(json!({}));
    assert_eq!(
        column(&feed, "rows", "step_ref"),
        ["ag-1", "ag-2", "ag-cut"]
    );
    assert_eq!(column(&feed, "rows", "source"), ["file", "file", "file"]);
    let recorded = row(&feed, "rows", "ag-2");
    assert_ne!(recorded["cursor"], row_before["cursor"]);
    assert_eq!(recorded["run_id"], "run-recorded");
    assert_eq!(recorded["output"], 420);
    assert_eq!(recorded["started_at_ms"], AT - 90, "the event's facts stay");
    let cut = row(&feed, "rows", "ag-cut");
    assert_eq!(cut["finish"], "cut");
    assert_eq!(cut["input"], 900);
    assert_eq!(cut["verdict"], "stable");
    assert_eq!(row(&chat.steps(), "steps", "ag-cut")["verdict"], "stable");
}

/// The event the harness publishes at the end of a request names its payer
/// record by attempt id. So the live row has the identity that the recorded one
/// gets, and it is one step, not two.
#[test]
fn a_published_antigravity_step_and_its_record_are_one_step() {
    let chat = Chat::new();
    let names = cortexkit_bus_naming::AccountNames::derive("box_feed").unwrap();
    let (subject, body) =
        crate::runner_steps::test_event(&names, "minimal", "thalamus-harness", |body| {
            body["harness"] = json!(HARNESS);
            body["harness_step_ref"] = json!("ag-1");
            body["session"] = json!(SESSION);
            body["started_at_ms"] = json!(AT - 5_000);
            body["finished_at_ms"] = json!(AT);
        });
    crate::runner_steps::admit(&chat.state, &subject, &body);
    let feed = chat.feed(json!({}));
    assert_eq!(column(&feed, "rows", "step_ref"), ["ag-1"]);
    assert_eq!(column(&feed, "rows", "harness"), [HARNESS]);
    assert_eq!(column(&feed, "rows", "source"), ["runner"]);

    chat.record(&[main_request("ag-1", AT, 2_000, 40_000)]);
    let feed = chat.feed(json!({}));
    assert_eq!(column(&feed, "rows", "step_ref"), ["ag-1"]);
    assert_eq!(column(&feed, "rows", "source"), ["file"]);
    assert_eq!(column(&feed, "rows", "started_at_ms"), [AT - 5_000]);
}

/// The recorded row can also be first. A later event for it adds what only the
/// runner knows, never other counts: here the estimates for a cut request whose
/// record has none. The ledger and the history stay as recorded.
#[test]
fn a_live_antigravity_event_after_the_record_only_adds_to_it() {
    let chat = Chat::new();
    chat.record(&[
        main_request("ag-1", AT, 2_000, 40_000),
        Request {
            outcome: "cut",
            usage: json!({}),
            ..main_request("ag-cut", AT + 10, 0, 0)
        },
    ]);
    let (ledger, steps) = (chat.ledger(), chat.steps());
    let mut announced = live("ag-1", AT, Some(7), Some(7));
    assert_eq!(chat.announce(&announced), RunnerAppend::Appended);
    assert_eq!(chat.announce(&announced), RunnerAppend::Superseded);
    announced = live("ag-cut", AT + 10, Some(43_000), None);
    announced.estimated = vec!["input".into()];
    assert_eq!(chat.announce(&announced), RunnerAppend::Appended);

    let feed = chat.feed(json!({}));
    assert_eq!(column(&feed, "rows", "source"), ["file", "file"]);
    let first = row(&feed, "rows", "ag-1");
    assert_eq!(first["input"], 2_000);
    assert_eq!(first["cache_read"], 40_000);
    assert_eq!(first["finished_at_ms"], AT);
    let cut = row(&feed, "rows", "ag-cut");
    assert_eq!(cut["input"], 43_000);
    assert_eq!(cut["estimated"], json!(["input"]));
    assert_eq!(cut["verdict"], "unknown");
    assert_eq!(chat.ledger(), ledger);
    let history = chat.steps();
    assert_eq!(
        column(&history, "steps", "input"),
        column(&steps, "steps", "input")
    );
}

/// A payer record is written once, when its request ends. If a replaced payer
/// store ever replays an attempt with other counts, the recorded call and its
/// step stay as they are.
#[test]
fn a_replayed_payer_record_with_other_counts_changes_no_step() {
    let chat = Chat::new();
    let cut = Request {
        outcome: "cut",
        usage: json!({}),
        ..main_request("ag-cut", AT, 0, 0)
    };
    chat.record(&[cut]);
    let (ledger, steps, feed) = (chat.ledger(), chat.steps(), chat.feed(json!({})));
    chat.store
        .execute_batch(
            "UPDATE payer_meta SET value='second' WHERE key='incarnation';
             DELETE FROM payer_record;",
        )
        .unwrap();
    chat.record(&[main_request("ag-cut", AT, 2_000, 40_000)]);
    assert_eq!(chat.ledger(), ledger);
    assert_eq!(chat.steps(), steps);
    assert_eq!(chat.feed(json!({})), feed);
}

/// A turn link that arrives after its call was recorded reaches the history,
/// revises the feed row and tells the chat's subscribers.
#[tokio::test]
async fn a_late_turn_link_reaches_an_antigravity_step() {
    let chat = Chat::new();
    chat.record(&[
        main_request("ag-1", AT, 2_000, 40_000),
        title_request("ag-title", AT + 1),
    ]);
    let before = chat.feed(json!({}));
    assert!(row(&before, "rows", "ag-1").get("run_id").is_none());
    let filter = json!({"harness": HARNESS, "session": SESSION});
    let notice = notice(&chat.state, filter, || {
        chat.add_turn_columns();
        chat.link("ag-1", "run-late");
        chat.link("ag-title", "run-late");
        chat.drain();
    })
    .await;
    assert_eq!(row(&chat.steps(), "steps", "ag-1")["run_id"], "run-late");
    let revised = chat.feed(json!({"after": before["through"]}));
    assert_eq!(column(&revised, "rows", "step_ref"), ["ag-1"]);
    assert_eq!(revised["rows"][0]["run_id"], "run-late");
    assert_eq!(
        notice,
        json!({"through": revised["through"]})
            .to_string()
            .into_bytes()
    );
}

/// A step recorded out of order takes its place in time, and the step after it
/// is judged again in both reads.
#[test]
fn a_late_antigravity_request_revises_the_verdict_after_it() {
    let chat = Chat::new();
    chat.record(&[
        main_request("ag-1", AT, 2_000, 40_000),
        main_request("ag-3", AT + 20, 1_000, 42_000),
    ]);
    assert_eq!(row(&chat.steps(), "steps", "ag-3")["verdict"], "stable");
    chat.record(&[main_request("ag-2", AT + 10, 30_000, 42_000)]);
    assert_eq!(
        column(&chat.steps(), "steps", "step_ref"),
        ["ag-1", "ag-2", "ag-3"]
    );
    assert_eq!(row(&chat.steps(), "steps", "ag-3")["verdict"], "bust");
    let feed = chat.feed(json!({}));
    assert_eq!(row(&feed, "rows", "ag-3")["verdict"], "bust");
}

/// Calls an older version recorded were never offered to the feed. After the
/// restart into this one, the first commit after registration appends those of the last day, once.
/// The history also serves the older ones.
#[test]
fn antigravity_calls_recorded_before_they_were_served_reach_the_feed_once() {
    let ledger = TempDir::new().unwrap();
    let mut chat = Chat::reading_into(leased_test_state(&ledger));
    let now = now_ms();
    let day = astrocyte_core::step_feed::FEED_WINDOW_MS;
    chat.record(&[
        main_request("ag-old", now - 2 * day, 2_000, 40_000),
        main_request("ag-1", now - 5_000, 1_000, 42_000),
        title_request("ag-title", now - 4_000),
        main_request("ag-2", now - 3_000, 1_000, 10_750),
        Request {
            harness: "pi",
            kind: "keep_warm",
            ..main_request("pi-warm", now - 2_000, 10, 42_000)
        },
    ]);
    // The older version left the ledger as it is and the feed without rows.
    chat.state
        .with_conn(|conn| {
            conn.execute("DELETE FROM step_feed", [])
                .map_err(|error| error.to_string())
        })
        .unwrap();
    let restart = |chat: &mut Chat, kept: usize| {
        // One process holds the ledger at a time, so close it before reopening.
        chat.state = test_state();
        chat.state = leased_test_state(&ledger);
        chat.source = ThalamusPayerSource::from_data_home(chat.home.path().to_path_buf());
        chat.state.rebuild_recent_steps();
        // Before registration no commit looks for them, so that registering
        // never waits for a long history.
        chat.drain();
        assert_eq!(chat.feed(json!({}))["rows"].as_array().unwrap().len(), kept);
        chat.state.acknowledge_module_hello();
        chat.drain();
    };
    restart(&mut chat, 0);
    assert_eq!(
        column(&chat.steps(), "steps", "step_ref"),
        ["ag-old", "ag-1", "ag-2"]
    );
    let feed = chat.feed(json!({}));
    assert_eq!(column(&feed, "rows", "step_ref"), ["ag-1", "ag-2"]);
    assert_eq!(column(&feed, "rows", "verdict"), ["stable", "bust"]);
    assert_eq!(
        feed["rows"][0]["retention"], 1.0,
        "judged against the older step too"
    );

    restart(&mut chat, 2);
    assert_eq!(chat.feed(json!({})), feed, "nothing is appended again");
}
