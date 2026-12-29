//! Kimi Code's sessions through the Kimi source, beside those of Kimi CLI.

use super::*;
use crate::harness_paths::TestEnv;
use crate::ops::{dispatch, OP_CACHE_SESSIONS, OP_CACHE_STEPS};
use crate::refresher::harness_drain::{ensure_runtime_row, record_requests};
use crate::state::test_state;
use astrocyte_core::cache_diagnostics as cache;
use astrocyte_readers::sessions::jsonl_resume::PrefixCheck;
use serde_json::{json, Value};
use std::fs;
use subc_client_rs::HandlerOutcome;
use tempfile::TempDir;

static NEVER_STOP: AtomicBool = AtomicBool::new(false);
/// When the calls of the fixtures start.
const AT: i64 = 1_790_000_000_000;
/// Long after them.
const LATER: i64 = AT + 24 * 60 * 60 * 1_000;

/// A home folder with sessions of both programs.
struct Home(TempDir);

impl Home {
    fn new() -> Self {
        Self(TempDir::new().unwrap())
    }

    fn file(&self, relative: &str, contents: &str) -> PathBuf {
        // Joined part by part, to get the separators that a listing gives.
        let mut path = self.0.path().to_path_buf();
        path.extend(Path::new(relative).components());
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        path
    }

    /// The file of an agent, with its session's `state.json` naming `/work/p`.
    fn agent(&self, session: &str, agent: &str, lines: &[String]) -> PathBuf {
        self.state_file(session, r#"{"id":"x","cwd":"/work/p"}"#);
        self.file(
            &format!(".kimi-code/sessions/wd_p/{session}/agents/{agent}/wire.jsonl"),
            &(r#"{"type":"metadata","protocol_version":"1.5","created_at":1}"#.to_string()
                + "\n"
                + &lines.concat()),
        )
    }

    fn state_file(&self, session: &str, contents: &str) -> PathBuf {
        self.file(
            &format!(".kimi-code/sessions/wd_p/{session}/state.json"),
            contents,
        )
    }

    /// A source with an empty memory, as after a start.
    fn source(&self) -> KimiSource {
        KimiSource::from_env(
            &TestEnv::default()
                .set("HOME", self.0.path().as_os_str())
                .set("USERPROFILE", self.0.path().as_os_str()),
        )
    }
}

/// Input, cache read, cache write and output.
fn usage(time: i64, scope: &str, model: &str, counts: [u64; 4]) -> String {
    let [input, read, write, output] = counts;
    json!({"type": "usage.record", "agentId": "main", "model": model, "usageScope": scope,
        "time": time, "usage": {"inputOther": input, "inputCacheRead": read,
            "inputCacheCreation": write, "output": output}})
    .to_string()
        + "\n"
}

fn step(time: i64, counts: [u64; 4]) -> String {
    usage(time, "turn", "kimi-code/k3.1-pro", counts)
}

fn drain(source: &KimiSource, state: &SharedState, at: i64) -> KimiDrainOutcome {
    source.drain(state, at, &NEVER_STOP).unwrap()
}

fn rows(state: &SharedState, sql: &str) -> Vec<Vec<Value>> {
    state
        .with_conn(|conn| {
            let mut statement = conn.prepare(sql).map_err(|error| error.to_string())?;
            let columns = statement.column_count();
            let rows = statement
                .query_map([], |row| {
                    (0..columns)
                        .map(|column| {
                            Ok(match row.get::<_, rusqlite::types::Value>(column)? {
                                rusqlite::types::Value::Integer(value) => json!(value),
                                rusqlite::types::Value::Text(value) => json!(value),
                                _ => Value::Null,
                            })
                        })
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .map_err(|error| error.to_string())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|error| error.to_string());
            rows
        })
        .unwrap()
}

const EVENTS: &str = "SELECT session,producer_ref,provider,model,project_root,charge_basis
     FROM usage_event ORDER BY session,occurred_at_ms,producer_ref";
const MEASUREMENTS: &str = "SELECT producer_ref,role,quantity_units,kind
     FROM measurement JOIN usage_event USING(event_key) ORDER BY session,producer_ref,role";

/// What a start changes in the ledger: nothing, and the source is healthy.
fn assert_a_start_changes_nothing(home: &Home, state: &SharedState, at: i64) {
    let before = (rows(state, EVENTS), rows(state, MEASUREMENTS));
    let health = home.source().drain_for_health(state, at, &NEVER_STOP);
    assert_eq!(health.unwrap(), None);
    assert_eq!((rows(state, EVENTS), rows(state, MEASUREMENTS)), before);
    assert_eq!(
        rows(state, "SELECT count(*) FROM rejected_delivery"),
        [[json!(0)]]
    );
}

const CLI_WIRE: &str = ".kimi/sessions/c63e/cli-session/wire.jsonl";

#[test]
fn read_history_once_kimi_code_still_reads_calls_waiting_for_a_project() {
    let home = Home::new();
    let state = test_state();
    home.agent("project-pending", "main", &[step(AT, [10, 0, 0, 2])]);
    let project = home.state_file("project-pending", "");
    fs::remove_file(project).unwrap();
    let source = home.source();
    assert_eq!(drain(&source, &state, AT + 1).rows_recorded, 0);
    source.flush_history(&state).unwrap();
    assert_eq!(
        rows(&state, "SELECT count(*) FROM harness_file"),
        [[json!(0)]]
    );

    home.state_file("project-pending", r#"{"id":"x","cwd":"/work/p"}"#);
    let restarted = home.source();
    assert_eq!(drain(&restarted, &state, AT + 2).rows_recorded, 1);
    assert_eq!(
        rows(&state, "SELECT project_root FROM usage_event"),
        [[json!("/work/p")]]
    );
}

fn cli_call() -> String {
    r#"{"timestamp": 1771258960.6, "message": {"type": "StatusUpdate", "payload": {"token_usage": {"input_other": 5, "output": 6, "input_cache_read": 7, "input_cache_creation": 0}, "message_id": "chatcmpl-a"}}}"#
        .to_string()
        + "\n"
}

/// The calls of Kimi CLI are in the ledger from before; Kimi Code's join them.
#[test]
fn kimi_code_is_read_beside_kimi_cli_under_one_source() {
    let home = Home::new();
    let state = test_state();
    let cli = home.file(CLI_WIRE, &cli_call());
    ensure_runtime_row(&state, KIMI_SOURCE_KEY).unwrap();
    // As the version before Kimi Code recorded them.
    let recorded =
        astrocyte_readers::sessions::kimi::parse_kimi_wire_resumable(&cli, None, PrefixCheck::Full)
            .calls
            .into_iter()
            .map(map_call)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
    record_requests(&state, KIMI_SOURCE_KEY, &recorded, 1, &|| false).unwrap();

    home.agent("ses-1", "main", &[step(AT, [10, 30, 40, 20])]);
    home.agent(
        "ses-1",
        "agent-2",
        &[usage(AT + 1, "turn", "my-claude-5", [1, 2, 3, 4])],
    );
    let outcome = drain(&home.source(), &state, LATER);
    assert_eq!((outcome.rows_recorded, outcome.exact_redeliveries), (2, 1));
    assert_eq!(
        rows(&state, EVENTS),
        [
            [
                json!("cli-session"),
                json!("chatcmpl-a"),
                Value::Null,
                Value::Null,
                Value::Null,
                json!("unknown")
            ],
            [
                json!("ses-1"),
                json!(format!("main:{AT}:1")),
                json!("kimi-code-plan-global"),
                json!("k3.1-pro"),
                json!("/work/p"),
                json!("unknown")
            ],
            [
                json!("ses-1"),
                json!(format!("agent-2:{}:1", AT + 1)),
                json!("anthropic"),
                json!("my-claude-5"),
                json!("/work/p"),
                json!("unknown")
            ],
        ]
    );
    let main = rows(&state, MEASUREMENTS)
        .into_iter()
        .filter(|row| row[0] == json!(format!("main:{AT}:1")))
        .map(|row| (row[1].clone(), row[2].clone(), row[3].clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        main,
        [
            ("cache_read", 30),
            ("cache_write", 40),
            ("input", 10),
            ("output", 20)
        ]
        .map(|(role, quantity)| (json!(role), json!(quantity), json!("billed")))
    );
    assert_a_start_changes_nothing(&home, &state, LATER + 1);
}

#[test]
fn a_missing_folder_of_one_program_is_no_fault() {
    let home = Home::new();
    let state = test_state();
    assert!(drain(&home.source(), &state, LATER).root_absent);
    assert!(rows(
        &state,
        "SELECT source_key FROM source_runtime WHERE source_key='kimi'"
    )
    .is_empty());

    home.agent("ses-1", "main", &[step(AT, [1, 2, 3, 4])]);
    let outcome = drain(&home.source(), &state, LATER);
    assert_eq!((outcome.root_absent, outcome.rows_recorded), (false, 1));
    assert_a_start_changes_nothing(&home, &state, LATER + 1);
}

/// Kimi CLI's calls are still recorded, and health names the folder.
#[cfg(unix)]
#[test]
fn a_kimi_code_folder_that_cannot_be_listed_costs_only_its_own_sessions() {
    let home = Home::new();
    let state = test_state();
    home.file(CLI_WIRE, &cli_call());
    home.file(".kimi-code/sessions", "a file, not a folder");
    let health = home.source().drain_for_health(&state, LATER, &NEVER_STOP);
    let reason = health.unwrap().expect("the folder is not read");
    assert!(reason.contains("list session folder"), "{reason}");
    assert_eq!(rows(&state, EVENTS).len(), 1);
}

#[test]
fn a_relative_kimi_path_does_not_stop_the_other_program() {
    for bad in ["KIMI_CODE_HOME", "KIMI_SHARE_DIR"] {
        let home = Home::new();
        let state = test_state();
        home.file(CLI_WIRE, &cli_call());
        home.agent("ses-1", "main", &[step(AT, [1, 2, 3, 4])]);
        let source = KimiSource::from_env(
            &TestEnv::default()
                .set("HOME", home.0.path().as_os_str())
                .set("USERPROFILE", home.0.path().as_os_str())
                .set(bad, "relative"),
        );
        let problem = source
            .drain_for_health(&state, LATER, &NEVER_STOP)
            .unwrap_err();
        assert!(problem.to_string().contains(bad), "{problem}");
        assert_eq!(rows(&state, EVENTS).len(), 1, "{bad}");
        let recovered = drain(&home.source(), &state, LATER + 1);
        assert_eq!(recovered.rows_recorded, 1);
        assert_eq!(rows(&state, EVENTS).len(), 2);
    }
}

#[test]
fn a_relative_kimi_code_home_is_refused_by_name() {
    let home = Home::new();
    let state = test_state();
    let relative = KimiSource::from_env(
        &TestEnv::default()
            .set("HOME", home.0.path().as_os_str())
            .set("USERPROFILE", home.0.path().as_os_str())
            .set("KIMI_CODE_HOME", "relative"),
    );
    let error = relative.drain(&state, LATER, &NEVER_STOP).unwrap_err();
    assert!(error.to_string().contains("KIMI_CODE_HOME"), "{error}");
}

/// A fork can leave out lines, so a copy can have another position among the lines
/// of its time, and with it another reference.
#[test]
fn a_forked_kimi_code_session_counts_each_call_once() {
    let calls = [
        step(AT, [1, 2, 3, 4]),
        step(AT, [5, 6, 7, 8]),
        usage(AT + 1, "session", "kimi-code/k3.1-pro", [9, 0, 0, 1]),
    ];
    let forked = [
        calls[1].clone(),
        calls[2].clone(),
        "{\"type\":\"forked\",\"time\":1790000000009}\n".to_string(),
        step(AT + 10, [11, 12, 13, 14]),
    ];
    let sessions: [(&str, &[String]); 2] = [("original", &calls), ("fork", &forked)];
    for order in [[0, 1], [1, 0]] {
        let home = Home::new();
        let state = test_state();
        let source = home.source();
        let mut skipped = 0;
        for (index, at) in order.into_iter().zip(LATER..) {
            let (session, lines) = sessions[index];
            home.agent(session, "main", lines);
            skipped += drain(&source, &state, at).copies_skipped;
        }
        assert_eq!(skipped, 2, "{order:?}");
        assert_eq!(
            rows(
                &state,
                "SELECT count(*),sum(quantity_units) FROM usage_event JOIN measurement
                 USING(event_key) WHERE role='output'"
            ),
            [[json!(4), json!(4 + 8 + 1 + 14)]],
            "{order:?}"
        );
        assert_a_start_changes_nothing(&home, &state, LATER + 9);
    }

    // Without the original, the copy is the only record.
    let home = Home::new();
    let state = test_state();
    home.agent("fork", "main", &forked);
    assert_eq!(drain(&home.source(), &state, LATER).rows_recorded, 3);
}

#[test]
fn kimi_code_calls_with_different_counts_are_both_counted() {
    let home = Home::new();
    let state = test_state();
    home.agent("ses-1", "main", &[step(AT, [1, 2, 3, 4])]);
    home.agent("ses-2", "main", &[step(AT, [1, 2, 3, 5])]);
    let outcome = drain(&home.source(), &state, LATER);
    assert_eq!((outcome.rows_recorded, outcome.copies_skipped), (2, 0));
}

#[test]
fn kimi_code_checks_every_counter_against_an_earlier_copy() {
    let counts = [1, 2, 3, 4];
    for (index, role) in ["input", "cache_read", "cache_write", "output"]
        .into_iter()
        .enumerate()
    {
        let home = Home::new();
        let state = test_state();
        let mut changed = counts;
        changed[index] += 1;
        home.agent("ses-1", "main", &[step(AT, counts)]);
        let source = home.source();
        assert_eq!(drain(&source, &state, LATER).rows_recorded, 1);
        home.agent("ses-2", "main", &[step(AT, counts)]);
        home.agent("ses-3", "main", &[step(AT, changed)]);
        let outcome = drain(&source, &state, LATER + 1);
        assert_eq!(
            (outcome.rows_recorded, outcome.copies_skipped),
            (1, 1),
            "{role}"
        );
        let reference = format!("main:{AT}:1");
        let expected = ["ses-1", "ses-3"]
            .into_iter()
            .zip([counts[index], changed[index]])
            .map(|(session, quantity)| {
                [
                    json!(session),
                    json!(&reference),
                    json!(quantity),
                    json!(
                        astrocyte_core::fact::event_id("kimi", Some(session), &reference).unwrap()
                    ),
                ]
            })
            .collect::<Vec<_>>();
        assert_eq!(
            rows(
                &state,
                &format!(
                    "SELECT session,producer_ref,quantity_units,event_id FROM usage_event
             JOIN measurement USING(event_key) WHERE role='{role}' ORDER BY session"
                )
            ),
            expected,
            "{role}"
        );
    }
}

#[test]
fn kimi_code_mapper_leaves_message_id_and_plan_credit_absent() {
    let request = map_code_call(
        "main:1790000000000:1".into(),
        KimiCodeCall {
            session_id: "ses-1".into(),
            occurred_at_ms: AT,
            provider: Some("kimi-code-plan-global".into()),
            model: Some("k3.1-pro".into()),
            project_root: Some("/work/p".into()),
            usage: astrocyte_readers::sessions::kimi_code::KimiCodeUsage {
                input: 10,
                cache_read: Some(30),
                cache_write: 40,
                output: 20,
                estimated: true,
            },
        },
    )
    .unwrap();
    assert_eq!(request.producer, "kimi");
    assert_eq!(request.producer_lineage.as_deref(), Some("ses-1"));
    assert_eq!(request.producer_ref, "main:1790000000000:1");
    assert_eq!(request.session.as_deref(), Some("ses-1"));
    assert_eq!(request.project_root.as_deref(), Some("/work/p"));
    assert_eq!(request.provider.as_deref(), Some("kimi-code-plan-global"));
    assert_eq!(request.model.as_deref(), Some("k3.1-pro"));
    assert_eq!(request.charge_basis, ChargeBasis::Unknown);
    assert_eq!(request.plan_credit, None);
    assert_eq!(
        request.step_detail,
        astrocyte_core::ingest::StepDetail {
            estimated_measurements: ["input", "cache_write", "output", "cache_read"]
                .map(|role| (role.into(), "token".into()))
                .into(),
            ..Default::default()
        }
    );
    assert_eq!(
        request.measurements,
        [
            ("input", "usage.inputOther", 10),
            ("cache_write", "usage.inputCacheCreation", 40),
            ("output", "usage.output", 20),
            ("cache_read", "usage.inputCacheRead", 30),
        ]
        .map(
            |(role, source, quantity)| astrocyte_core::ingest::MeasurementInput {
                role: role.into(),
                unit: "token".into(),
                kind: "billed".into(),
                source: source.into(),
                quantity_units: Some(quantity),
                quantity_exponent: Some(0),
            }
        )
    );
}

/// A project that appears or changes after a call was recorded.
#[test]
fn the_recorded_project_of_a_kimi_code_call_stands() {
    let home = Home::new();
    let state = test_state();
    let path = home.agent("ses-1", "main", &[step(AT, [1, 2, 3, 4])]);
    let state_file = home.state_file("ses-1", "{");
    fs::remove_file(&state_file).unwrap();

    let source = home.source();
    for at in [AT + 1, AT + PAYER_WAIT_MS - 1] {
        assert_eq!(drain(&source, &state, at).rows_recorded, 0, "{at}");
    }
    assert_eq!(drain(&source, &state, AT + PAYER_WAIT_MS).rows_recorded, 1);
    home.state_file("ses-1", r#"{"cwd":"/work/late"}"#);
    assert_a_start_changes_nothing(&home, &state, LATER);

    let mut lines = fs::read_to_string(&path).unwrap();
    lines.push_str(&step(AT + 1, [1, 2, 3, 4]));
    fs::write(&path, lines).unwrap();
    assert_eq!(drain(&home.source(), &state, LATER + 1).rows_recorded, 1);
    home.state_file("ses-1", r#"{"cwd":"/work/moved"}"#);
    assert_a_start_changes_nothing(&home, &state, LATER + 2);
    assert_eq!(
        rows(
            &state,
            "SELECT project_root FROM usage_event ORDER BY occurred_at_ms"
        ),
        [[Value::Null], [json!("/work/late")]]
    );
}

#[test]
fn estimated_counts_are_billed_and_marked() {
    let home = Home::new();
    let state = test_state();
    let marked = |source: &str, time: i64| {
        step(time, [1, 2, 3, 4]).replace(
            "\"inputOther\"",
            &format!("\"source\":\"{source}\",\"inputOther\""),
        )
    };
    home.agent(
        "ses-1",
        "main",
        &[
            marked("remote", AT),
            marked("partial", AT + 1),
            marked("estimated", AT + 2),
        ],
    );
    assert_eq!(drain(&home.source(), &state, LATER).rows_recorded, 3);
    assert_eq!(
        rows(
            &state,
            "SELECT occurred_at_ms,sum(m.kind='billed'),count(x.role)
             FROM usage_event JOIN measurement m USING(event_key)
             LEFT JOIN measurement_estimate x USING(event_key,role,unit)
             GROUP BY 1 ORDER BY 1"
        ),
        [[AT, 4, 0], [AT + 1, 4, 4], [AT + 2, 4, 4]].map(|row| row.map(|value| json!(value)))
    );
    assert_a_start_changes_nothing(&home, &state, LATER + 1);
}

/// A failed request without a token is no call. A line without a time is one that
/// can't be recorded, and doesn't hold up the lines after it.
#[test]
fn an_undated_line_is_set_aside_and_an_empty_one_skipped() {
    let home = Home::new();
    let state = test_state();
    let undated = step(AT, [1, 2, 3, 4]).replace(&format!("\"time\":{AT},"), "");
    assert!(!undated.contains(&AT.to_string()), "{undated}");
    let path = home.agent(
        "ses-1",
        "main",
        &[step(AT, [0; 4]), undated, step(AT, [1, 2, 3, 4])],
    );
    let outcome = drain(&home.source(), &state, LATER);
    assert_eq!((outcome.rows_recorded, outcome.calls_set_aside), (1, 1));
    assert_eq!(outcome.counts.code.empty_usage_records, 1);
    let text = fs::read_to_string(&path).unwrap();
    let place: usize = text.split_inclusive('\n').take(2).map(str::len).sum();
    assert_eq!(
        rows(&state, "SELECT source_key,locator FROM set_aside_record"),
        [[json!("kimi"), json!(format!("{path:?}:byte {place}"))]]
    );
}

/// Between two steps a call with another prompt would look like a lost cache.
#[test]
fn a_kimi_code_call_outside_a_turn_is_no_step_of_the_chat() {
    // Far ahead, so no step leaves the feed's day while the test runs.
    const AT: i64 = 4_000_000_000_000;
    let home = Home::new();
    let state = test_state();
    state.rebuild_recent_steps();
    let source = home.source();
    let lines = [
        step(AT, [10_000, 40_000, 0, 50]),
        usage(
            AT + 1_000,
            "session",
            "kimi-code/k3.1-pro",
            [55_000, 0, 0, 900],
        ),
        step(AT + 2_000, [1_000, 45_000, 0, 50]),
    ];
    for (written, at) in (1..=lines.len()).zip([AT + 1, AT + 1_001, AT + 2_001]) {
        home.agent("chat", "main", &lines[..written]);
        assert_eq!(drain(&source, &state, at).rows_recorded, 1);
    }
    assert_eq!(
        rows(
            &state,
            "SELECT producer_ref FROM usage_event ORDER BY occurred_at_ms"
        )[1],
        [json!(format!("kimi:operation:main:{}:1", AT + 1_000))]
    );

    let request = json!({"harness":"kimi","session":"chat","origin":"unmanaged"});
    let query = serde_json::from_value::<cache::CacheStepsRequest>(request.clone())
        .unwrap()
        .validate()
        .unwrap();
    let stored = state
        .with_read_op(|conn| {
            cache::steps_from_store(conn, &query)
                .map_err(|error| ("internal".into(), format!("{error:?}")))
        })
        .unwrap();
    assert!(state.recent_steps_answer(&query).is_none());
    let served = dispatch(&state, OP_CACHE_STEPS, request.clone()).unwrap();
    assert_eq!(served, serde_json::to_value(stored).unwrap());
    let HandlerOutcome::Response(feed) = crate::step_feed::read_outcome(&state, request) else {
        panic!("the feed read was refused");
    };
    let feed = serde_json::from_slice::<Value>(&feed).unwrap();
    for rows in [&served["steps"], &feed["result"]["rows"]] {
        let seen = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|row| (row["step_ref"].clone(), row["verdict"].clone()))
            .collect::<Vec<_>>();
        assert_eq!(
            seen,
            [
                (json!(format!("main:{AT}:1")), json!("cold_start")),
                (json!(format!("main:{}:1", AT + 2_000)), json!("warning")),
            ]
        );
        // Of the first step's 40,000 cached and 10,000 new tokens.
        assert_eq!(rows[1]["retention"], 0.9);
    }
    let sessions = dispatch(
        &state,
        OP_CACHE_SESSIONS,
        json!({"since_ms": AT - 1_000, "harness": "kimi", "origin": "unmanaged"}),
    )
    .unwrap();
    assert_eq!(sessions["sessions"][0]["steps"], 2);
    assert_eq!(sessions["sessions"][0]["busts"], 0);
}
