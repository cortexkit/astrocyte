//! The mode of a call in a person's own Codex and Claude Code session files,
//! from the file to the charge.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use astrocyte_core::catalog_client::CatalogClient;
use serde_json::{json, Value};

use super::super::super::{
    claude_code_source::ClaudeCodeSource, claude_thalamus_source::ClaudeThalamusSource,
    codex_source::CodexSource,
};
use super::{drain, query, snapshot, Rates, ThalamusPayerSource, AT};
use crate::ops::{dispatch, OP_BASIS_CORRECT, OP_CACHE_STEPS, OP_CHARGE_EXPLAIN};
use crate::state::{now_ms, test_state, SharedState};
use crate::test_support::thalamus_payer::{insert_recorded_row, open_store};

const CODEX: (&str, &str) = ("openai", "gpt-6.2-sol");
const CLAUDE: (&str, &str) = ("anthropic", "claude-opus-5");
const SESSION: &str = "01234567-89ab-4cde-8123-456789abcdef";
/// What one call of these files costs at the standard rates of `Rates`.
const CODEX_NANOS: i64 = 270_000;
const CLAUDE_NANOS: i64 = 260_000;
/// `Rates` asks four times the standard price for `fast`.
const FAST_FACTOR: i64 = 4;

fn stamp(at: i64) -> String {
    chrono::DateTime::from_timestamp_millis(at)
        .unwrap()
        .to_rfc3339()
}

fn write(path: PathBuf, text: &str) -> PathBuf {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, text).unwrap();
    path
}

/// Record the calls of `source` and price them as metered. The files don't say
/// who paid, so a call has no charge until somebody states its basis.
fn state_with_rates(model: (&'static str, &'static str), fast: bool) -> SharedState {
    let state = test_state();
    let catalog = CatalogClient::connect(Arc::new(Rates { model, fast })).unwrap();
    state.install_catalog(Some(catalog)).unwrap();
    state
}

fn bill(state: &SharedState) {
    for id in query(
        state,
        "SELECT event_id FROM usage_event WHERE charge_basis='unknown' ORDER BY event_key",
        |row| row.get::<_, String>(0),
    ) {
        dispatch(
            state,
            OP_BASIS_CORRECT,
            json!({"event_id":id, "corrected_basis":"metered_api", "reason":"an API key paid"}),
        )
        .unwrap();
    }
}

/// `(producer_ref, recorded mode, total charge)` of every call. The charge is
/// `None` if any of the call's measurements has no price.
fn calls(state: &SharedState) -> Vec<(String, Option<String>, Option<i64>)> {
    query(
        state,
        "SELECT e.producer_ref,r.mode,
            (SELECT CASE WHEN count(*)=count(charge_nanos) THEN sum(charge_nanos) END
             FROM priced_charge c WHERE c.event_key=e.event_key)
         FROM usage_event e LEFT JOIN event_requested_mode r USING(event_key)
         ORDER BY e.event_key",
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )
}

fn reasons(state: &SharedState) -> Vec<String> {
    query(
        state,
        "SELECT DISTINCT unpriced_reason FROM priced_charge WHERE unpriced_reason IS NOT NULL",
        |row| row.get(0),
    )
}

/// The mode and its source in the explanation of one call.
fn explained(state: &SharedState, producer_ref: &str) -> [Option<Value>; 2] {
    let ids = query(
        state,
        &format!("SELECT event_id FROM usage_event WHERE producer_ref='{producer_ref}'"),
        |row| row.get::<_, String>(0),
    );
    let explain = dispatch(state, OP_CHARGE_EXPLAIN, json!({"event_id":ids[0]})).unwrap();
    ["mode", "mode_source"].map(|name| explain.get(name).cloned())
}

fn levels(row: &Value) -> [Option<&str>; 2] {
    ["service_tier_applied", "service_tier_served"]
        .map(|name| row.get(name).map(|level| level.as_str().unwrap()))
}

/// A session started outside CortexKit: both reads hide it by default and
/// agree on the applied and served levels when the caller selects it.
fn step_levels(state: &SharedState, harness: &str) -> Vec<[Option<String>; 2]> {
    let mut session = json!({"harness":harness, "session":SESSION});
    let hidden = dispatch(state, OP_CACHE_STEPS, session.clone()).unwrap();
    assert_eq!(hidden["steps"], json!([]));
    assert!(crate::step_feed::read(state, session.clone())
        .unwrap_or_else(|_| panic!("feed read refused"))
        .rows
        .is_empty());
    session["origin"] = json!("unmanaged");
    let history = dispatch(state, OP_CACHE_STEPS, session.clone()).unwrap();
    let feed = crate::step_feed::read(state, session)
        .unwrap_or_else(|_| panic!("feed read refused"))
        .rows;
    let steps = history["steps"].as_array().unwrap();
    assert_eq!(steps.len(), feed.len());
    for (step, row) in steps.iter().zip(&feed) {
        assert_eq!(levels(step), levels(row));
        cortexkit_usage_steps::StepRow::check_closed(row).unwrap();
    }
    steps
        .iter()
        .map(|step| levels(step).map(|level| level.map(str::to_owned)))
        .collect()
}

mod codex {
    use super::*;

    fn line(at: i64, kind: &str, payload: Value) -> String {
        format!(
            "{}\n",
            json!({"timestamp":stamp(at), "type":kind, "payload":payload})
        )
    }

    fn head(at: i64) -> String {
        line(
            at,
            "session_meta",
            json!({"id":SESSION, "session_id":SESSION, "cwd":"/work", "model_provider":"openai"}),
        )
    }

    fn setting(at: i64, tier: Value) -> String {
        let mut settings = json!({"model":CODEX.1, "model_provider_id":"openai"});
        if !tier.is_null() {
            settings["service_tier"] = tier;
        }
        line(
            at,
            "event_msg",
            json!({"type":"thread_settings_applied", "thread_id":SESSION, "thread_settings":settings}),
        )
    }

    /// A turn with one response, the `n`-th of the thread.
    fn turn(at: i64, name: &str, n: u64) -> String {
        let usage = |n: u64| {
            json!({"input_tokens":100 * n, "cached_input_tokens":40 * n, "output_tokens":30 * n,
                "reasoning_output_tokens":10 * n, "total_tokens":130 * n})
        };
        line(
            at,
            "event_msg",
            json!({"type":"task_started", "turn_id":name}),
        ) + &line(
            at,
            "turn_context",
            json!({"turn_id":name, "cwd":"/work", "model":CODEX.1}),
        ) + &line(
            at,
            "event_msg",
            json!({"type":"token_count",
                    "info":{"total_token_usage":usage(n), "last_token_usage":usage(1)}}),
        )
    }

    fn rollout(at: i64) -> String {
        [
            head(at),
            setting(at, json!("priority")),
            turn(at, "a", 1),
            turn(at, "b", 2),
            setting(at, json!("default")),
            turn(at, "c", 3),
            setting(at, json!("fast")),
            turn(at, "d", 4),
            setting(at, Value::Null),
            turn(at, "e", 5),
            setting(at, json!("flex")),
            turn(at, "f", 6),
        ]
        .concat()
    }

    fn expected(fast: Option<i64>) -> Vec<(String, Option<String>, Option<i64>)> {
        [
            ("a:1", Some("fast"), fast),
            ("b:1", Some("fast"), fast),
            ("c:1", None, Some(CODEX_NANOS)),
            ("d:1", Some("fast"), fast),
            ("e:1", None, Some(CODEX_NANOS)),
            // Codex only asked for the discount, so it isn't counted on.
            ("f:1", Some("flex"), Some(CODEX_NANOS)),
        ]
        .map(|(name, mode, nanos)| (name.into(), mode.map(str::to_owned), nanos))
        .into()
    }

    #[test]
    fn codex_calls_are_charged_at_the_speed_their_thread_was_set_to() {
        let home = tempfile::tempdir().unwrap();
        write(home.path().join("sessions/rollout.jsonl"), &rollout(AT));
        for (fast_rate, fast_nanos) in [(true, Some(FAST_FACTOR * CODEX_NANOS)), (false, None)] {
            let state = state_with_rates(CODEX, fast_rate);
            drain(&state, &CodexSource::at(home.path()), AT);
            bill(&state);
            assert_eq!(calls(&state), expected(fast_nanos));
            let no_rate = if fast_rate { vec![] } else { vec!["no_rate"] };
            assert_eq!(reasons(&state), no_rate);
            for (call, mode) in [("a:1", "fast"), ("f:1", "flex")] {
                let explained = explained(&state, call);
                assert_eq!(explained, [Some(json!(mode)), Some(json!("requested"))]);
            }
            assert_eq!(explained(&state, "c:1"), [None, None]);
        }
    }

    #[test]
    fn a_codex_file_that_grows_line_by_line_gives_the_same_calls() {
        let home = tempfile::tempdir().unwrap();
        let path = write(home.path().join("sessions/rollout.jsonl"), "");
        let state = state_with_rates(CODEX, true);
        let source = CodexSource::at(home.path());
        for (index, line) in rollout(AT).split_inclusive('\n').enumerate() {
            let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
            file.write_all(line.as_bytes()).unwrap();
            drain(&state, &source, AT + i64::try_from(index).unwrap());
        }
        bill(&state);
        assert_eq!(calls(&state), expected(Some(FAST_FACTOR * CODEX_NANOS)));
        // A new process reads the file from its start.
        let before = snapshot(&state);
        drain(&state, &CodexSource::at(home.path()), AT + 100);
        assert_eq!(snapshot(&state), before);
    }

    #[test]
    fn codex_calls_recorded_without_a_mode_keep_their_price() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("sessions/rollout.jsonl");
        // What an earlier version read, which didn't know the settings records.
        let known: String = rollout(AT)
            .split_inclusive('\n')
            .filter(|line| !line.contains("thread_settings"))
            .collect();
        write(path.clone(), &known);
        let state = state_with_rates(CODEX, true);
        drain(&state, &CodexSource::at(home.path()), AT);
        bill(&state);
        assert!(calls(&state)
            .iter()
            .all(|(_, mode, nanos)| mode.is_none() && *nanos == Some(CODEX_NANOS)));
        let before = snapshot(&state);
        write(path, &rollout(AT));
        drain(&state, &CodexSource::at(home.path()), AT + 1);
        assert_eq!(snapshot(&state), before);
    }

    #[test]
    fn codex_steps_show_the_level_that_was_asked_for() {
        let home = tempfile::tempdir().unwrap();
        let at = now_ms() - 60_000;
        write(home.path().join("sessions/rollout.jsonl"), &rollout(at));
        let state = test_state();
        drain(&state, &CodexSource::at(home.path()), at);
        let applied = [
            Some("fast"),
            Some("fast"),
            None,
            Some("fast"),
            None,
            Some("flex"),
        ];
        assert_eq!(
            step_levels(&state, "codex"),
            applied.map(|level| [level.map(str::to_owned), None])
        );
    }
}

mod claude_code {
    use super::*;

    /// One record of call `request`; its usage has the member `speed` unless
    /// that is `None`.
    fn record(at: i64, request: &str, stop: Option<&str>, speed: Option<Value>) -> String {
        let mut usage =
            json!({"input_tokens":100, "output_tokens":20, "cache_read_input_tokens":40});
        if let Some(speed) = speed {
            usage["speed"] = speed;
        }
        format!(
            "{}\n",
            json!({"type":"assistant", "timestamp":stamp(at), "requestId":request,
                "sessionId":SESSION, "cwd":"/work", "message":{"id":format!("msg_{request}"),
                "model":CLAUDE.1, "stop_reason":stop, "usage":usage}})
        )
    }

    /// `fast` in the middle one of three records of the first call.
    fn transcript(at: i64) -> String {
        let done = Some("end_turn");
        [
            record(at, "fast", None, None),
            record(at, "fast", None, Some(json!("fast"))),
            record(at, "fast", done, Some(Value::Null)),
            record(at, "standard", done, Some(json!("standard"))),
            record(at, "null", done, Some(Value::Null)),
            record(at, "absent", done, None),
        ]
        .concat()
    }

    #[test]
    fn claude_code_calls_are_charged_at_the_speed_they_were_served() {
        let root = tempfile::tempdir().unwrap();
        write(root.path().join("project/session.jsonl"), &transcript(AT));
        for (fast_rate, fast_nanos) in [(true, Some(FAST_FACTOR * CLAUDE_NANOS)), (false, None)] {
            let state = state_with_rates(CLAUDE, fast_rate);
            drain(&state, &ClaudeCodeSource::at(root.path()), AT);
            bill(&state);
            let standard = |name: &str| (name.into(), None, Some(CLAUDE_NANOS));
            assert_eq!(
                calls(&state),
                [
                    ("fast".into(), Some("fast".into()), fast_nanos),
                    standard("standard"),
                    standard("null"),
                    standard("absent"),
                ]
            );
            let no_rate = if fast_rate { vec![] } else { vec!["no_rate"] };
            assert_eq!(reasons(&state), no_rate);
            assert_eq!(
                explained(&state, "fast"),
                [Some(json!("fast")), Some(json!("served"))]
            );
            assert_eq!(explained(&state, "standard"), [None, None]);
        }
    }

    #[test]
    fn a_standard_speed_records_exactly_what_no_speed_does() {
        let ledgers = [None, Some(Value::Null), Some(json!("standard"))].map(|speed| {
            let root = tempfile::tempdir().unwrap();
            let text = record(AT, "call", None, speed.clone())
                + &record(AT, "call", Some("end_turn"), speed);
            write(root.path().join("project/session.jsonl"), &text);
            let state = state_with_rates(CLAUDE, true);
            drain(&state, &ClaudeCodeSource::at(root.path()), AT);
            bill(&state);
            let [usage, measurements, charges, ..] = &snapshot(&state)[..] else {
                panic!("the snapshot starts with the calls and their charges");
            };
            assert_eq!([usage.len(), measurements.len(), charges.len()], [1, 3, 3]);
            assert_eq!(calls(&state), [("call".into(), None, Some(CLAUDE_NANOS))]);
            (usage.clone(), measurements.clone())
        });
        assert_eq!(ledgers[1], ledgers[0]);
        assert_eq!(ledgers[2], ledgers[0]);
    }

    #[test]
    fn claude_code_calls_recorded_without_a_mode_keep_their_price() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("project/session.jsonl");
        // An earlier version read the same file without knowing the member.
        write(
            path.clone(),
            &transcript(AT).replace("\"speed\"", "\"other\""),
        );
        let state = state_with_rates(CLAUDE, true);
        drain(&state, &ClaudeCodeSource::at(root.path()), AT);
        bill(&state);
        assert!(calls(&state)
            .iter()
            .all(|(_, mode, nanos)| mode.is_none() && *nanos == Some(CLAUDE_NANOS)));
        let before = snapshot(&state);
        write(path, &transcript(AT));
        drain(&state, &ClaudeCodeSource::at(root.path()), AT + 1);
        assert_eq!(snapshot(&state), before);
    }

    #[test]
    fn claude_code_steps_show_the_level_that_was_served() {
        let root = tempfile::tempdir().unwrap();
        let at = now_ms() - 60_000;
        write(root.path().join("project/session.jsonl"), &transcript(at));
        let state = test_state();
        drain(&state, &ClaudeCodeSource::at(root.path()), at);
        assert_eq!(
            step_levels(&state, "claude-code"),
            [
                [None, Some("fast".into())],
                [None, None],
                [None, None],
                [None, None]
            ]
        );
    }

    /// Thalamus's payer row names a requested tier, the transcript what was
    /// served. The two describe one call.
    fn hosted(home: &Path, requested: Option<&str>, served: Option<&str>) -> SharedState {
        let folder = home.join("cortexkit/thalamus-harness/claude-code");
        let config = folder.join("sessions").join(SESSION).join("config");
        let speed = served.map(|speed| json!(speed));
        write(
            config.join("projects/work/session.jsonl"),
            &record(AT, "call", Some("end_turn"), speed),
        );
        let roots = json!({"version":1, "roots":[{"session":SESSION, "session_ref":"runner/head",
            "path":config, "owner_principal":"owner", "state":"active", "done_at_ms":null}]});
        write(folder.join("roots.json"), &roots.to_string());
        let store = open_store(home);
        store
            .execute(
                "INSERT INTO payer_session VALUES ('claude-code',?1,'owner',?2)",
                (SESSION, AT),
            )
            .unwrap();
        let usage = requested.map(|tier| json!({"service_tier_applied":tier}).to_string());
        insert_recorded_row(
            &store,
            &json!({"attempt_id":"attempt", "harness":"claude-code", "session":SESSION,
                "request_kind":"main", "step_ref":"call", "recorded_at_ms":AT,
                "provider":CLAUDE.0, "model":CLAUDE.1, "charge_basis":"metered_api",
                "auth_selection":"payer-login", "usage_json":usage}),
        );
        let state = state_with_rates(CLAUDE, true);
        drain(
            &state,
            &ThalamusPayerSource::from_data_home(home.into()),
            AT,
        );
        drain(
            &state,
            &ClaudeThalamusSource::from_data_home(home.into()),
            AT,
        );
        state
    }

    #[test]
    fn a_hosted_calls_served_speed_decides_over_its_payers_tier() {
        for (requested, served, mode) in [
            (None, Some("fast"), Some("fast")),
            (Some("fast"), None, Some("fast")),
            (Some("fast"), Some("fast"), Some("fast")),
            (Some("fast"), Some("standard"), None),
            (None, Some("standard"), None),
        ] {
            let home = tempfile::tempdir().unwrap();
            let home = fs::canonicalize(home.path()).unwrap();
            let state = hosted(&home, requested, served);
            assert_eq!(
                query(
                    &state,
                    "SELECT producer_ref,auth_selection,charge_basis,mode FROM usage_event
                     LEFT JOIN event_requested_mode USING(event_key)",
                    |row| Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                    ))
                ),
                [(
                    "call".into(),
                    "payer-login".into(),
                    "metered_api".into(),
                    mode.map(str::to_owned)
                )],
                "payer {requested:?}, transcript {served:?}"
            );
            // Neither record is set aside, and reading them again adds nothing.
            let before = snapshot(&state);
            assert!(before[5].is_empty() && before[6].is_empty());
            drain(&state, &ClaudeThalamusSource::from_data_home(home), AT + 1);
            assert_eq!(snapshot(&state), before);
        }
    }
}
