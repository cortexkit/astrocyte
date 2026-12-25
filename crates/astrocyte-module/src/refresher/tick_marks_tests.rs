//! What a full tick commits for sources in which it finds nothing new, and what
//! it leaves in their runtime rows when others fail or have work.

use super::harness_drain::{
    ensure_runtime_row, record_requests_and_progress, Coverage, DrainMode, HarnessSource,
};
use super::tests::NEVER_STOP;
use super::*;
use crate::state::test_state;
use crate::test_support::{state_with_counted_log, thalamus_payer, wal_commit_frames};
use rusqlite::Connection;

const PI_CALL: &str = concat!(
    r#"{"type":"session","id":"s","timestamp":"2026-09-01T00:00:00.000Z","cwd":"/work"}"#,
    "\n",
    r#"{"type":"message","id":"entry-1","timestamp":"2026-09-01T00:00:01.000Z","message":{"role":"assistant","provider":"anthropic","model":"claude-sonnet-4","usage":{"input":11,"output":7,"cacheRead":13,"cacheWrite":17,"totalTokens":48}}}"#,
    "\n"
);

/// Real readers over stores that are empty at first.
struct Sources {
    directory: tempfile::TempDir,
    opencode: opencode_source::OpenCodeSource,
    pi: pi_source::PiSource,
    claude_code: claude_code_source::ClaudeCodeSource,
    codex: codex_source::CodexSource,
    harnesses: Vec<Box<dyn HarnessSource>>,
}

const KEYS: [&str; 10] = [
    "broca",
    "claude-code",
    "codex",
    "gemini",
    "kimi",
    "omp",
    "opencode",
    "opencode-v2",
    "pi",
    "thalamus-payer",
];

impl Sources {
    fn empty() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let store = |name: &str| {
            let path = directory.path().join(name);
            std::fs::create_dir_all(&path).unwrap();
            path
        };
        store("codex/sessions");
        let database = |name: &str, tables: &str| {
            let path = directory.path().join(name);
            let database = Connection::open(&path).unwrap();
            database.execute_batch(tables).unwrap();
            path
        };
        let opencode = database(
            "opencode.db",
            "CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                 time_created INTEGER NOT NULL,time_updated INTEGER NOT NULL,data TEXT NOT NULL);
             CREATE TABLE session(id TEXT PRIMARY KEY,directory TEXT NOT NULL,
                 tokens_output INTEGER NOT NULL,time_created INTEGER);",
        );
        let opencode_v2 = database(
            "opencode-v2.db",
            "CREATE TABLE session_v2(id TEXT PRIMARY KEY,directory TEXT,path TEXT);
             CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                 type TEXT NOT NULL,seq INTEGER NOT NULL,time_created INTEGER NOT NULL,
                 time_updated INTEGER NOT NULL,data TEXT NOT NULL);
             CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                 time_created INTEGER NOT NULL,time_updated INTEGER NOT NULL,data TEXT NOT NULL);",
        );
        drop(thalamus_payer::open_store(directory.path()));
        let payers =
            thalamus_payer_source::ThalamusPayerSource::from_data_home(directory.path().into());
        Self {
            opencode: opencode_source::OpenCodeSource::at(opencode),
            pi: pi_source::PiSource::at(store("pi")),
            claude_code: claude_code_source::ClaudeCodeSource::at(store("claude")),
            codex: codex_source::CodexSource::at(store("codex")),
            harnesses: vec![
                Box::new(gemini_source::GeminiSource::at(store("gemini"))),
                Box::new(kimi_source::KimiSource::at(store("kimi"))),
                Box::new(omp_source::OmpSource::at(store("omp"))),
                Box::new(opencode_v2_source::OpenCodeV2Source::at(opencode_v2)),
                Box::new(payers),
            ],
            directory,
        }
    }

    /// One full tick. Returns the keys of the sources that failed.
    fn tick(&self, state: &SharedState) -> Vec<String> {
        tick(
            state,
            Some(self),
            &self
                .harnesses
                .iter()
                .map(|source| source.as_ref())
                .collect::<Vec<_>>(),
        )
    }
}

fn tick(
    state: &SharedState,
    sources: Option<&Sources>,
    harnesses: &[&dyn HarnessSource],
) -> Vec<String> {
    run_iteration_all(
        state,
        &[Producer {
            source_key: "broca".into(),
            client: Arc::new(QuietBroca),
        }],
        sources.map(|sources| &sources.opencode),
        sources.map(|sources| &sources.pi),
        sources.map(|sources| &sources.claude_code),
        sources.map(|sources| &sources.codex),
        harnesses,
        None,
        false,
        &mut PricingWalk::new(PricingBudget::WHOLE_QUEUE),
        &NEVER_STOP,
    )
}

/// A Model Runner that has recorded nothing since the last read.
struct QuietBroca;

impl SourceClient for QuietBroca {
    fn pull(&self, _since: Option<SourceCursor>, _limit: u32) -> Result<ExportPage, PullError> {
        let position = SourceCursor {
            lineage: "instance:1".into(),
            ordinal: 7,
        };
        Ok(ExportPage {
            broca_facts: Vec::new(),
            set_aside: Vec::new(),
            cursor: position.clone(),
            high_water: position,
            events: Vec::new(),
            pending_known: 0,
            pending_unknown: false,
        })
    }
}

/// `(last_success_ms, pending_unknown)` of a source.
fn runtime(state: &SharedState, key: &str) -> (Option<i64>, bool) {
    state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT last_success_ms,pending_unknown FROM source_runtime WHERE source_key=?1",
                [key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

/// Set every source's last success back, so that a new one is visible.
fn age_marks(state: &SharedState) {
    state
        .ordered_write(|tx| {
            tx.execute("UPDATE source_runtime SET last_success_ms=1", [])
                .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
}

#[test]
fn a_tick_of_idle_sources_commits_once_and_marks_each_of_them() {
    let directory = tempfile::tempdir().unwrap();
    let (state, log) = state_with_counted_log(&directory);
    let sources = Sources::empty();
    // The first tick creates the runtime rows and settles the other stages.
    assert_eq!(sources.tick(&state), [""; 0]);
    age_marks(&state);

    let before = wal_commit_frames(&log);
    let started = current_time_ms();
    assert_eq!(sources.tick(&state), [""; 0]);
    // The payer source marks itself at once, and the others share a commit.
    assert_eq!(wal_commit_frames(&log) - before, 2);
    for key in KEYS {
        let (last_success, pending) = runtime(&state, key);
        assert!(last_success.is_some_and(|at| at >= started), "{key}");
        assert!(!pending, "{key}");
    }
    let health = state.public_projection().health(current_time_ms());
    assert_eq!(health.status, "ok", "{:?}", health.degraded_reason);
}

#[test]
fn a_tick_marks_a_busy_and_an_idle_source_but_not_a_failing_one() {
    let directory = tempfile::tempdir().unwrap();
    let (state, log) = state_with_counted_log(&directory);
    let sources = Sources::empty();
    sources.tick(&state);
    age_marks(&state);
    let store = |name: &str| sources.directory.path().join(name);
    std::fs::create_dir(store("pi/project")).unwrap();
    std::fs::write(store("pi/project/session.jsonl"), PI_CALL).unwrap();
    std::fs::remove_dir(store("kimi")).unwrap();
    std::fs::write(store("kimi"), "not a directory").unwrap();

    let started = current_time_ms();
    let before = wal_commit_frames(&log);
    assert_eq!(sources.tick(&state), ["kimi"]);
    // The payer source, Pi's call with its mark, Kimi's failure, and the idle
    // sources together.
    assert_eq!(wal_commit_frames(&log) - before, 4);
    let calls: i64 = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM usage_event WHERE producer='pi'",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(calls, 1);
    assert_eq!(runtime(&state, "kimi"), (Some(1), true));
    assert!(state.producer_degraded_reason("kimi").is_some());
    for key in KEYS.into_iter().filter(|key| *key != "kimi") {
        let (last_success, pending) = runtime(&state, key);
        assert!(last_success.is_some_and(|at| at >= started), "{key}");
        assert!(!pending, "{key}");
    }
}

/// Notes when the payer source was last read, as the transcripts read after it
/// in the same tick see it.
struct PayerReadSeen(std::sync::Mutex<Option<i64>>);

impl HarnessSource for PayerReadSeen {
    fn source_key(&self) -> &'static str {
        "omp"
    }

    fn drain_for_health(
        &self,
        state: &SharedState,
        _at: i64,
        _stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        *self.0.lock().unwrap() = Some(state.with_conn(|conn| {
            conn.query_row(
                "SELECT updated_at_ms FROM read_watermark WHERE source_key='thalamus-payer'",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })?);
        Ok(None)
    }
}

/// A hosted Pi call in an undeclared session is recorded once the payer store was
/// read after the call began. If that read showed only at the end of its tick,
/// such a call would wait for the next one.
#[test]
fn transcripts_see_the_payer_read_of_their_own_tick() {
    let state = test_state();
    let directory = tempfile::tempdir().unwrap();
    drop(thalamus_payer::open_store(directory.path()));
    let payers =
        thalamus_payer_source::ThalamusPayerSource::from_data_home(directory.path().into());
    let seen = PayerReadSeen(std::sync::Mutex::new(None));
    for _ in 0..2 {
        let started = current_time_ms();
        tick(&state, None, &[&payers, &seen]);
        assert!(seen.0.lock().unwrap().is_some_and(|at| at >= started));
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
}

/// How [`TwoBatches`] goes on after a first batch without calls.
#[derive(Clone, Copy)]
enum Second {
    Fails,
    HasProblem,
    Stops,
    /// Writes something, and says that more is left to read.
    WritesAndGoesOn,
}

/// A source whose first batch only marks success.
struct TwoBatches(Second);

impl HarnessSource for TwoBatches {
    fn source_key(&self) -> &'static str {
        "omp"
    }

    fn drain_for_health(
        &self,
        state: &SharedState,
        at: i64,
        _stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        ensure_runtime_row(state, "omp")?;
        let batch = |evidence: &[SetAsideRecord], coverage| {
            record_requests_and_progress(
                state,
                "omp",
                &[],
                evidence,
                None,
                at,
                &|| false,
                DrainMode::Full,
                coverage,
            )
        };
        batch(&[], Coverage::Complete)?;
        match self.0 {
            Second::Fails => Err(SourceDrainError::Failed("second batch unreadable".into())),
            Second::HasProblem => Ok(Some("usage not ingested".into())),
            Second::Stops => Err(SourceDrainError::Stopped),
            Second::WritesAndGoesOn => {
                let unreadable = SetAsideRecord {
                    locator: "session.jsonl:1".into(),
                    reason: "not JSON".into(),
                    spending_missing: false,
                };
                batch(&[unreadable], Coverage::MoreToRead)?;
                Ok(None)
            }
        }
    }
}

/// The mark of the first batch waits for the end of the tick. It must not then
/// declare the source current over what came after it.
#[test]
fn a_waiting_mark_does_not_hide_what_came_after_it() {
    for (second, pending) in [
        (Second::Fails, true),
        (Second::HasProblem, true),
        (Second::Stops, false),
        (Second::WritesAndGoesOn, true),
    ] {
        let state = test_state();
        let started = current_time_ms();
        tick(&state, None, &[&TwoBatches(second)]);
        let (last_success, unknown) = runtime(&state, "omp");
        assert!(last_success.is_some_and(|at| at >= started));
        assert_eq!(unknown, pending);
    }
}

/// A first read of a long history goes on between ticks. Nothing would write a mark
/// kept there, and the next tick would throw it away.
#[test]
fn a_full_drain_between_ticks_marks_its_source_at_once() {
    let state = test_state();
    let source = TwoBatches(Second::Stops);
    tick(&state, None, &[&source]);
    age_marks(&state);
    let started = current_time_ms();
    let outcome = source.drain_for_health(&state, started, &NEVER_STOP);
    assert!(matches!(outcome, Err(SourceDrainError::Stopped)));
    assert!(runtime(&state, "omp").0.is_some_and(|at| at >= started));
}

/// If the shared transaction can't write one source's mark, the others still get
/// theirs, and that source counts as failed.
#[test]
fn a_mark_that_can_not_be_written_costs_no_other_source_its_own() {
    let state = test_state();
    let sources = Sources::empty();
    sources.tick(&state);
    age_marks(&state);
    state
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TEMP TRIGGER refuse_mark BEFORE UPDATE OF last_success_ms
                 ON main.source_runtime WHEN NEW.source_key='codex'
                 BEGIN SELECT RAISE(ABORT, 'mark refused'); END;",
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let started = current_time_ms();
    assert_eq!(sources.tick(&state), ["codex"]);
    assert_eq!(runtime(&state, "codex"), (Some(1), true));
    let reason = state.producer_degraded_reason("codex").unwrap();
    assert!(reason.contains("mark refused"), "{reason}");
    for key in KEYS.into_iter().filter(|key| *key != "codex") {
        assert!(
            runtime(&state, key).0.is_some_and(|at| at >= started),
            "{key}"
        );
    }
}
