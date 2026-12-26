//! Oh My Pi's on-disk session producer and ledger ingest mapping.
//!
//! Reads every `.jsonl` below `~/.omp/agent/sessions/` and the session folders of
//! profiles and of `$XDG_DATA_HOME/omp`, at any depth: top-level sessions and
//! their subagent and advisor files, each a complete session with its own header.
//! Each assistant message with usage is one response, and each `model_usage` entry
//! one call beside the chat; the reader is `astrocyte_readers::sessions::omp`. No folder is taken from
//! `PI_CODING_AGENT_DIR`: Pi reads that same variable, so honouring it here could
//! point both sources at one tree.

use super::forked_copies::CopyRule;
use super::harness_drain::DrainMode;
#[cfg(test)]
use crate::refresher::harness_drain::files_below;
#[cfg(test)]
use std::collections::BTreeMap;
#[cfg(any(test, feature = "test-support"))]
use std::ffi::OsString;
#[cfg(any(test, feature = "test-support"))]
use std::path::Path;
#[cfg(any(test, feature = "test-support"))]
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use std::sync::Mutex;

use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::ingest::{EventRecordRequest, OMP_CACHE_WRITE};
use astrocyte_readers::sessions::omp::{
    try_parse_omp_file_resumable, OmpCall, OmpOutput, OmpParseCounts, OmpResumePoint,
};

use crate::harness_paths::{OmpFolders, OtherFolders};
use crate::refresher::harness_drain::read_batches::ReadPass;
use crate::refresher::harness_drain::{
    cache_write_measurements, derived_measurement, drain_jsonl, health_reason, unlisted_reason,
    verbatim_measurement, DrainHealth, HarnessSource, JsonlDrainOutcome, JsonlRead, LastingProblem,
    ResumeCache, SourceRoot as OmpRoot,
};
use crate::refresher::SourceDrainError;
use crate::state::SharedState;

pub(crate) const OMP_SOURCE_KEY: &str = "omp";
/// Raise this when the reader learns to take something from files that it has
/// already read to their end: each of them is then read once more. Without that,
/// what is new in this version is missing from every old chat.
const READER_VERSION: i64 = 1;

pub(crate) type OmpDrainOutcome = JsonlDrainOutcome<OmpParseCounts>;

/// A process-local incremental view over Oh My Pi's session files.
pub(crate) struct OmpSource {
    root: OmpRoot,
    /// Where sessions can be besides the root; `None` in fixtures of one folder.
    folders: Option<OmpFolders>,
    unlisted: LastingProblem,
    cache: Mutex<ResumeCache<OmpResumePoint>>,
    pub(crate) pass: ReadPass<OmpDrainOutcome>,
}

impl OmpSource {
    #[cfg_attr(
        any(test, feature = "test-support"),
        expect(
            dead_code,
            reason = "tests inject an environment instead of reading process variables"
        )
    )]
    pub(crate) fn from_environment() -> Self {
        Self::from_env(&cortexkit_paths::SystemEnv)
    }

    pub(crate) fn from_env(env: &impl cortexkit_paths::EnvSource) -> Self {
        let (root, folders) = match crate::harness_paths::omp_folders(env) {
            Ok(folders) => (OmpRoot::Path(folders.usual.clone()), Some(folders)),
            Err(error) => (OmpRoot::Unresolved(error.to_string()), None),
        };
        if let Some(reason) = folders.as_ref().and_then(|found| found.no_data.as_ref()) {
            tracing::warn!(
                target: "drain",
                source = OMP_SOURCE_KEY,
                %reason,
                "sessions in Oh My Pi's data folder are not read"
            );
        }
        Self {
            root,
            folders,
            unlisted: LastingProblem::default(),
            cache: Mutex::new(ResumeCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// HOME-only fixture layout keeps existing drain/health tests independent of
    /// process variables. Production discovery uses `from_env` instead.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn from_home(home: Option<OsString>) -> Self {
        let root = match home {
            Some(home) if Path::new(&home).is_absolute() => OmpRoot::Path(
                PathBuf::from(home)
                    .join(".omp")
                    .join("agent")
                    .join("sessions"),
            ),
            Some(home) => OmpRoot::Unresolved(format!(
                "HOME is relative ({home:?}); refusing to resolve the Oh My Pi sessions root"
            )),
            None => OmpRoot::Unresolved(
                "HOME is unset; cannot resolve the Oh My Pi sessions root".to_string(),
            ),
        };
        Self {
            root,
            folders: None,
            unlisted: LastingProblem::default(),
            cache: Mutex::new(ResumeCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// A source over `sessions_root` (the directory holding session groups).
    #[cfg(test)]
    pub(crate) fn at(sessions_root: impl Into<PathBuf>) -> Self {
        Self {
            root: OmpRoot::Path(sessions_root.into()),
            folders: None,
            unlisted: LastingProblem::default(),
            cache: Mutex::new(ResumeCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// Read and commit the session files; a stop or a failed write rolls back
    /// only the batch it hits.
    pub(crate) fn drain(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<OmpDrainOutcome, SourceDrainError> {
        self.drain_in_lane(state, recorded_at_ms, stop, DrainMode::Full)
    }

    fn drain_in_lane(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
        mode: DrainMode,
    ) -> Result<OmpDrainOutcome, SourceDrainError> {
        // Listed again on every full drain, since a profile can be new.
        let others = match &self.folders {
            Some(folders) if mode.is_full() => folders.sessions(),
            _ => OtherFolders::default(),
        };
        let outcome = drain_jsonl(
            state,
            OMP_SOURCE_KEY,
            READER_VERSION,
            "Oh My Pi",
            &self.root,
            others,
            &self.cache,
            &self.pass,
            recorded_at_ms,
            stop,
            &|path| {
                path.extension()
                    .is_some_and(|extension| extension == "jsonl")
            },
            |path, previous, check, part| {
                let parse = try_parse_omp_file_resumable(path, previous, check, stop, part)?;
                Ok(JsonlRead {
                    resumed: parse.resumed,
                    hashed_bytes: parse.hashed_bytes,
                    counts: parse.counts,
                    calls: parse.calls,
                    dropped: parse.dropped,
                    resume: parse.resume,
                    unsettled: false,
                    more: parse.more,
                })
            },
            |call| call.entry_id.as_str(),
            map_call,
            |total, counts| {
                total.add(counts);
                counts.skipped_lines
            },
            astrocyte_readers::sessions::omp::OmpResumePoint::offset,
            Some(CopyRule::ResponseId),
            mode,
        )?;
        if mode.is_full() {
            self.unlisted.note(
                OMP_SOURCE_KEY,
                unlisted_reason(&outcome.unlisted),
                "some of Oh My Pi's session folders can't be listed",
            );
        }
        Ok(outcome)
    }
}

impl HarnessSource for OmpSource {
    fn has_unread_history(&self) -> bool {
        self.pass.has_unread_history()
    }

    fn drain_fast(
        &self,
        state: &SharedState,
        at: i64,
        stop: &AtomicBool,
    ) -> Result<(), SourceDrainError> {
        self.drain_in_lane(state, at, stop, DrainMode::Fast)
            .map(|_| ())
    }

    fn source_key(&self) -> &'static str {
        OMP_SOURCE_KEY
    }

    fn flush_history(&self, state: &SharedState) -> Result<(), String> {
        self.cache
            .lock()
            .map_err(|_| "omp cache lock poisoned".to_owned())?
            .history
            .flush(state, OMP_SOURCE_KEY)
    }

    fn drain_for_health(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        self.drain_health_report(state, recorded_at_ms, stop)
            .map(DrainHealth::into_reason)
    }

    fn drain_health_report(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<DrainHealth, SourceDrainError> {
        let outcome = self.drain(state, recorded_at_ms, stop)?;
        Ok(DrainHealth {
            // The drain itself logged these, once.
            reported: unlisted_reason(&outcome.unlisted),
            unreported: outcome.read_errors.into_iter().next().or_else(|| {
                health_reason(
                    "Oh My Pi",
                    outcome.quarantined_redeliveries,
                    outcome.counts.usage_not_ingested() + outcome.calls_set_aside,
                )
            }),
        })
    }
}

fn map_call(call: OmpCall) -> Result<EventRecordRequest, String> {
    if let Some(reason) = call.set_aside_reason {
        return Err(reason);
    }
    let usage = call.usage;
    let mut measurements = Vec::with_capacity(5);
    measurements.extend(derived_measurement("input", "usage.input", usage.input)?);
    measurements.extend(verbatim_measurement(
        "cache_read",
        "usage.cacheRead",
        usage.cache_read,
    )?);
    measurements.extend(cache_write_measurements(
        &OMP_CACHE_WRITE,
        usage.cache_write,
        usage.cache_write_1h,
    )?);
    measurements.extend(match usage.output {
        OmpOutput::Visible(visible) => {
            derived_measurement("output", "usage.output-reasoningTokens", visible)?
        }
        // No reasoning count: the gross output, under a source that says so,
        // and no reasoning role beside it.
        OmpOutput::Gross(output) => verbatim_measurement("output", "usage.output", output)?,
    });
    measurements.extend(verbatim_measurement(
        "reasoning",
        "usage.reasoningTokens",
        usage.reasoning,
    )?);

    Ok(EventRecordRequest {
        producer: OMP_SOURCE_KEY.to_string(),
        // The session header's id; the entry id is unique within it
        // (measured: 14 distinct entry ids over 14 usage records). A fork copies
        // entries under a new session id; `CopyRule::ResponseId` skips those.
        producer_lineage: Some(call.session_id.clone()),
        // The prefix keeps a call beside the chat out of the chat's steps, by the
        // list in `astrocyte-core/src/side_calls.rs`.
        producer_ref: if call.beside_chat {
            format!("omp:operation:{}", call.entry_id)
        } else {
            call.entry_id
        },
        prior_event_ref: None,
        harness: None,
        project_root: call.project_root,
        session: Some(call.session_id),
        run_ref: None,
        flow_ref: None,
        runner: None,
        work_class: None,
        occurred_at_ms: call.occurred_at_ms,
        emitted_at_ms: None,
        // Oh My Pi's `stopReason` verbatim (`stop`, `toolUse`, `aborted`).
        terminal_status: call.stop_reason,
        attempt_ordinal: None,
        vendor_request_id: call.response_id,
        provider: call.provider,
        model: call.model,
        account_ref: None,
        auth_selection: None,
        resolved_credential: None,
        plan_credit: None,
        budget_request_id: None,
        owner: None,
        charge_basis_mapping_version: None,
        charge_basis_overrides: None,
        // No record states how Oh My Pi authenticated. The provider id
        // (`openai-codex`) names an API route, not who paid.
        charge_basis: ChargeBasis::Unknown,
        measurements,
        step_detail: Default::default(),
    })
}

// Test fixtures use fixed prefix windows, small line counts and nonnegative ledger totals.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::refresher::run_iteration_with_harness;
    use crate::state::test_state;
    use astrocyte_readers::sessions::jsonl_resume::{PrefixCheck, PREFIX_WINDOW_BYTES};
    use std::fs;
    use tempfile::TempDir;

    static NEVER_STOP: AtomicBool = AtomicBool::new(false);
    const FILE: &str = "-work-p/2026-07-16T06-07-24-160Z_019f6989.jsonl";
    const SESSION: &str = "019f6989-7600-7000-a3a3-0194dcbc61cc";

    fn assistant(id: &str, usage: &str) -> String {
        format!(
            r#"{{"type":"message","id":"{id}","parentId":"p","timestamp":"2026-07-16T06:10:29.569Z","message":{{"role":"assistant","content":[],"provider":"openai-codex","model":"gpt-5.6-luna","usage":{usage},"stopReason":"toolUse","responseId":"resp_{id}"}}}}"#
        ) + "\n"
    }

    fn session() -> String {
        [
            format!(
                r#"{{"type":"session","version":3,"id":"{SESSION}","timestamp":"2026-07-16T06:07:24.160Z","cwd":"/work/p"}}"#
            ) + "\n",
            r#"{"type":"thinking_level_change","id":"t1","thinkingLevel":"high"}"#.to_string() + "\n",
            assistant(
                "a1",
                r#"{"input":858,"output":68,"cacheRead":28416,"cacheWrite":0,"totalTokens":29342,"reasoningTokens":30}"#,
            ),
            assistant(
                "a2",
                r#"{"input":1791,"output":26,"cacheRead":28416,"cacheWrite":0,"totalTokens":30233}"#,
            ),
        ]
        .concat()
    }

    fn write_file(root: &Path, relative: &str, contents: &str) -> PathBuf {
        let path = root.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        path
    }

    fn append(path: &Path, text: &str) {
        use std::io::Write;
        let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(text.as_bytes()).unwrap();
    }

    fn drain(source: &OmpSource, state: &SharedState, at: i64) -> OmpDrainOutcome {
        source.drain(state, at, &NEVER_STOP).unwrap()
    }

    fn count(state: &SharedState, sql: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(sql, [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    /// `role -> (quantity, source)` of one event.
    fn measurements(
        state: &SharedState,
        producer_ref: &str,
    ) -> BTreeMap<String, (Option<i64>, String)> {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT measurement.role,measurement.quantity_units,measurement.source
                         FROM measurement JOIN usage_event USING(event_key)
                         WHERE usage_event.producer='omp' AND usage_event.producer_ref=?1",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([producer_ref], |row| {
                        Ok((row.get(0)?, (row.get(1)?, row.get(2)?)))
                    })
                    .map_err(|error| error.to_string())?
                    .collect::<Result<BTreeMap<_, _>, _>>()
                    .map_err(|error| error.to_string());
                rows
            })
            .unwrap()
    }

    const FORK: &str = "019f6989-7600-7000-a3a3-00000000f04c";
    const FORK_FILE: &str = "-work-p/2026-07-16T07-00-00-000Z_fork.jsonl";

    /// Events, their total output, and the diagnostic rows beside them.
    fn recorded(state: &SharedState) -> [i64; 3] {
        [
            "SELECT count(*) FROM usage_event",
            "SELECT COALESCE(sum(quantity_units),0) FROM measurement WHERE role='output'",
            "SELECT (SELECT count(*) FROM step_detail)+(SELECT count(*) FROM step_message)",
        ]
        .map(|sql| count(state, sql))
    }

    /// A fork writes the same entries to a new file under a new session id.
    /// Each response counts once, whichever file is read first, with or without
    /// a provider response id.
    #[test]
    fn a_forked_omp_session_counts_each_response_once() {
        let without_ids = |text: String| {
            text.replace(r#","responseId":"resp_a1""#, "")
                .replace(r#","responseId":"resp_a2""#, "")
        };
        for with_ids in [true, false] {
            for fork_first in [true, false] {
                let temp = TempDir::new().unwrap();
                let original = if with_ids {
                    session()
                } else {
                    without_ids(session())
                };
                let fork = original.replace(SESSION, FORK);
                let files = [(FILE, &original), (FORK_FILE, &fork)];
                let order = if fork_first { [1, 0] } else { [0, 1] };
                let state = test_state();
                let source = OmpSource::at(temp.path());
                let mut skipped = 0;
                for (at, index) in (1..).zip(order) {
                    let (path, contents) = files[index];
                    write_file(temp.path(), path, contents);
                    skipped += drain(&source, &state, at).copies_skipped;
                }
                assert_eq!(skipped, 2, "ids {with_ids}, fork first {fork_first}");
                assert_eq!(recorded(&state), [2, 64, 0]);
                let session_id = if fork_first { FORK } else { SESSION };
                state
                    .with_conn(|conn| {
                        for (reference, output) in [("a1", 38), ("a2", 26)] {
                            let id =
                                astrocyte_core::fact::event_id("omp", Some(session_id), reference)
                                    .unwrap();
                            let kept = conn
                                .query_row(
                                    "SELECT session,producer_ref,quantity_units FROM usage_event
                             JOIN measurement USING(event_key) WHERE event_id=?1 AND role='output'",
                                    [id],
                                    |r| {
                                        Ok((
                                            r.get::<_, String>(0)?,
                                            r.get::<_, String>(1)?,
                                            r.get::<_, i64>(2)?,
                                        ))
                                    },
                                )
                                .unwrap();
                            assert_eq!(kept, (session_id.into(), reference.into(), output));
                        }
                        Ok(())
                    })
                    .unwrap();

                let again = drain(&OmpSource::at(temp.path()), &state, 3);
                // Ingesting only copies had no ledger write to save the fork's read position.
                assert_eq!(
                    (
                        again.rows_recorded,
                        again.exact_redeliveries,
                        again.quarantined_redeliveries,
                        again.copies_skipped
                    ),
                    (0, 0, 0, 2)
                );
                assert_eq!(recorded(&state), [2, 64, 0]);
            }
        }
    }

    const WRITING: &str = r#"{"input":10,"output":2,"cacheRead":3,"cacheWrite":1000,"totalTokens":1015,"cttl":{"ephemeral1h":750}}"#;

    /// The first header line and one call with `usage`.
    fn one_call(usage: &str) -> String {
        let text = session();
        let header = text.lines().next().unwrap();
        format!("{header}\n{}", assistant("a1", usage))
    }

    fn requests(path: &Path) -> Vec<EventRecordRequest> {
        astrocyte_readers::sessions::omp::parse_omp_file_resumable(path, None, PrefixCheck::Full)
            .calls
            .into_iter()
            .map(|call| map_call(call).unwrap())
            .collect()
    }

    #[test]
    fn omp_mapper_keeps_the_response_id_and_disjoint_measurements() {
        let temp = TempDir::new().unwrap();
        let path = write_file(temp.path(), FILE, &session());
        let request = &requests(&path)[0];
        assert_eq!(request.producer, "omp");
        assert_eq!(request.producer_lineage.as_deref(), Some(SESSION));
        assert_eq!(request.producer_ref, "a1");
        assert_eq!(request.session.as_deref(), Some(SESSION));
        assert_eq!(request.project_root.as_deref(), Some("/work/p"));
        assert_eq!(request.vendor_request_id.as_deref(), Some("resp_a1"));
        assert_eq!(request.terminal_status.as_deref(), Some("toolUse"));
        assert_eq!(request.charge_basis, ChargeBasis::Unknown);
        assert_eq!(request.plan_credit, None);
        assert_eq!(request.step_detail, Default::default());
        assert_eq!(
            request.measurements,
            [
                ("input", "usage.input", 858),
                ("cache_read", "usage.cacheRead", 28_416),
                ("cache_write", "usage.cacheWrite", 0),
                ("output", "usage.output-reasoningTokens", 38),
                ("reasoning", "usage.reasoningTokens", 30),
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

    #[test]
    fn omp_uses_the_known_response_id_even_if_entry_and_counts_change() {
        let temp = TempDir::new().unwrap();
        let state = test_state();
        let source = OmpSource::at(temp.path());
        let original =
            one_call(r#"{"input":10,"output":2,"cacheRead":3,"cacheWrite":0,"totalTokens":15}"#);
        write_file(temp.path(), FILE, &original);
        assert_eq!(drain(&source, &state, 1).rows_recorded, 1);
        let fork = original
            .replace(SESSION, FORK)
            .replace(r#""id":"a1""#, r#""id":"b1""#)
            .replace(r#""output":2"#, r#""output":4"#)
            .replace(r#""totalTokens":15"#, r#""totalTokens":17"#);
        write_file(temp.path(), FORK_FILE, &fork);
        let result = drain(&source, &state, 2);
        assert_eq!((result.rows_recorded, result.copies_skipped), (0, 1));
        assert_eq!(recorded(&state), [1, 2, 0]);
    }

    /// The part and the rest have different prices. A part that says nothing, or
    /// can't be right, leaves the total as it is.
    #[test]
    fn omp_cache_writes_are_divided_by_how_long_they_live() {
        let part = |unit: &str, quantity: i64, source: &str| {
            (unit.to_string(), quantity, format!("usage.{source}"))
        };
        let whole = vec![part("token", 1000, "cacheWrite")];
        for (cttl, expected) in [
            (
                r#"{"ephemeral1h":750}"#,
                vec![
                    part("token_cache_1h", 750, "cttl.ephemeral1h"),
                    part("token_cache_5m", 250, "cacheWrite-cttl.ephemeral1h"),
                ],
            ),
            (
                r#"{"ephemeral1h":1000}"#,
                vec![part("token_cache_1h", 1000, "cttl.ephemeral1h")],
            ),
            (r#"{"ephemeral1h":0}"#, whole.clone()),
            (r#"{"ephemeral1h":1001}"#, whole.clone()),
            (r#"{"ephemeral1h":"750"}"#, whole.clone()),
            (r#"{}"#, whole.clone()),
            ("7", whole),
        ] {
            let temp = TempDir::new().unwrap();
            let usage = WRITING.replace(r#"{"ephemeral1h":750}"#, cttl);
            write_file(temp.path(), FILE, &one_call(&usage));
            let state = test_state();
            drain(&OmpSource::at(temp.path()), &state, 1);
            let writes = crate::refresher::harness_drain::cache_writes(&state);
            assert_eq!(writes, expected, "{cttl}");
        }
    }

    #[test]
    fn omp_calls_recorded_with_an_undivided_cache_write_stay_the_same_calls() {
        use crate::refresher::harness_drain::{
            assert_recorded_calls_stay, with_undivided_cache_write,
        };
        let temp = TempDir::new().unwrap();
        let path = write_file(temp.path(), FILE, &one_call(WRITING));
        let earlier: Vec<_> = requests(&path)
            .into_iter()
            .map(with_undivided_cache_write)
            .collect();
        assert_recorded_calls_stay(&OmpSource::at(temp.path()), &earlier);
    }

    /// A call that Oh My Pi made beside the chat, such as one for a title.
    fn beside_chat(id: &str, usage: &str) -> String {
        format!(
            r#"{{"type":"model_usage","id":"{id}","parentId":"a1","timestamp":"2026-07-16T06:10:30.569Z","provider":"anthropic","model":"title-model","usage":{usage}}}"#
        ) + "\n"
    }

    /// Such a call is paid and belongs to the session, but it is no step of the
    /// chat: neither the cache page nor the live feed shows it.
    #[test]
    fn a_call_beside_the_omp_chat_is_an_event_but_no_step() {
        let temp = TempDir::new().unwrap();
        // The live feed takes only steps of the last day.
        let now = chrono::Utc::now().to_rfc3339();
        let text = (one_call(WRITING) + &beside_chat("t1", WRITING))
            .replace("2026-07-16T06:10:29.569Z", &now)
            .replace("2026-07-16T06:10:30.569Z", &now);
        write_file(temp.path(), FILE, &text);
        let state = test_state();
        let at = crate::state::now_ms();
        assert_eq!(
            drain(&OmpSource::at(temp.path()), &state, at).rows_recorded,
            2
        );
        let call = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT json_array(producer_lineage,session,provider,model,project_root,
                         vendor_request_id,(SELECT SUM(quantity_units) FROM measurement m
                             WHERE m.event_key=e.event_key))
                     FROM usage_event e WHERE producer_ref='omp:operation:t1'",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        let expected = serde_json::json!([
            SESSION,
            SESSION,
            "anthropic",
            "title-model",
            "/work/p",
            null,
            1015
        ]);
        assert_eq!(call, expected.to_string());

        let chat = serde_json::json!({"harness":"omp","session":SESSION,"origin":"unmanaged"});
        let page = crate::ops::dispatch(&state, crate::ops::OP_CACHE_STEPS, chat.clone()).unwrap();
        let shown: Vec<_> = page["steps"].as_array().unwrap().iter().collect();
        assert_eq!(shown.len(), 1, "{page}");
        assert_eq!(shown[0]["step_ref"], "a1");
        let feed = crate::step_feed::read(&state, chat)
            .unwrap_or_else(|_| panic!("feed read refused"))
            .rows;
        assert_eq!(feed.len(), 1);
        assert_eq!(feed[0]["step_ref"], "a1");
    }

    /// A fork copies these entries as well.
    #[test]
    fn an_omp_fork_counts_each_call_beside_the_chat_once() {
        let temp = TempDir::new().unwrap();
        let text = session() + &beside_chat("t1", WRITING);
        write_file(temp.path(), FILE, &text);
        write_file(temp.path(), FORK_FILE, &text.replace(SESSION, FORK));
        let state = test_state();
        for (at, recorded, copies) in [(1, 3, 3), (2, 0, 0)] {
            let outcome = drain(&OmpSource::at(temp.path()), &state, at);
            assert_eq!(
                (
                    outcome.rows_recorded,
                    outcome.exact_redeliveries,
                    outcome.quarantined_redeliveries,
                    outcome.copies_skipped
                ),
                (recorded, 0, 0, copies)
            );
        }
    }

    /// Calls beside the chat were not read by earlier versions. They are added,
    /// and the replies recorded then stay as they are.
    #[test]
    fn calls_beside_an_omp_chat_are_added_to_a_recorded_one() {
        let temp = TempDir::new().unwrap();
        let path = write_file(temp.path(), FILE, &session());
        let state = test_state();
        let first = drain(&OmpSource::at(temp.path()), &state, 1);
        assert_eq!(first.rows_recorded, 2);
        append(&path, &beside_chat("t1", WRITING));
        let source = OmpSource::at(temp.path());
        assert_eq!(
            source.drain_for_health(&state, 2, &NEVER_STOP).unwrap(),
            None
        );
        assert_eq!(recorded(&state)[0], 3);
        assert_eq!(count(&state, "SELECT COUNT(*) FROM rejected_delivery"), 0);
    }

    #[test]
    fn an_unreadable_call_beside_the_omp_chat_is_set_aside() {
        let temp = TempDir::new().unwrap();
        let text = session() + &beside_chat("broken", r#"{"input":-1,"output":3}"#);
        write_file(temp.path(), FILE, &text);
        let state = test_state();
        let outcome = drain(&OmpSource::at(temp.path()), &state, 1);
        assert_eq!((outcome.rows_recorded, outcome.calls_set_aside), (2, 1));
        crate::refresher::harness_drain::assert_set_aside(&state, "omp", 1);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM set_aside_record WHERE locator LIKE '%:broken'"
            ),
            1
        );
    }

    /// Without a response id a copy is recognised by its token counts, and the
    /// recorded call can still have the cache write as one total.
    #[test]
    fn an_omp_copy_of_a_call_with_an_undivided_cache_write_is_skipped() {
        use crate::refresher::harness_drain::{
            assert_recorded_calls_stay, with_undivided_cache_write,
        };
        let temp = TempDir::new().unwrap();
        let text = one_call(WRITING).replace(r#","responseId":"resp_a1""#, "");
        let path = write_file(temp.path(), FILE, &text);
        let earlier: Vec<_> = requests(&path)
            .into_iter()
            .map(with_undivided_cache_write)
            .collect();
        write_file(temp.path(), FORK_FILE, &text.replace(SESSION, FORK));
        assert_recorded_calls_stay(&OmpSource::at(temp.path()), &earlier);
    }

    /// Two sessions can hold real calls with one timestamp and equal counts.
    /// Different response ids, or different entry ids when there is no response
    /// id, keep them apart.
    #[test]
    fn omp_calls_at_the_same_time_with_different_ids_are_both_counted() {
        let other = session()
            .replace(SESSION, FORK)
            .replace(r#""id":"a1""#, r#""id":"b1""#)
            .replace(r#""id":"a2""#, r#""id":"b2""#);
        for other in [
            other.replace("resp_a", "resp_b"),
            other
                .replace(r#","responseId":"resp_a1""#, "")
                .replace(r#","responseId":"resp_a2""#, ""),
        ] {
            let temp = TempDir::new().unwrap();
            write_file(temp.path(), FILE, &session());
            write_file(temp.path(), FORK_FILE, &other);
            let state = test_state();
            let outcome = drain(&OmpSource::at(temp.path()), &state, 1);
            assert_eq!((outcome.rows_recorded, outcome.copies_skipped), (4, 0));
        }
    }

    /// Copies recorded before copies were skipped come back unchanged, and a
    /// skipped copy leaves health alone.
    #[test]
    fn omp_copies_already_recorded_stay_exact_redeliveries() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), FILE, &session());
        let fork = write_file(temp.path(), FORK_FILE, &session().replace(SESSION, FORK));
        let healthy = test_state();
        let source = OmpSource::at(temp.path());
        assert_eq!(
            source.drain_for_health(&healthy, 1, &NEVER_STOP).unwrap(),
            None
        );
        assert_eq!(recorded(&healthy), [2, 64, 0]);

        let state = test_state();
        crate::refresher::harness_drain::ensure_runtime_row(&state, OMP_SOURCE_KEY).unwrap();
        for path in [temp.path().join(FILE), fork] {
            let requests = astrocyte_readers::sessions::omp::parse_omp_file_resumable(
                &path,
                None,
                PrefixCheck::Full,
            )
            .calls
            .into_iter()
            .map(map_call)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
            // Records without the copy check, as older versions did.
            crate::refresher::harness_drain::record_requests(
                &state,
                OMP_SOURCE_KEY,
                &requests,
                1,
                &|| false,
            )
            .unwrap();
        }
        assert_eq!(recorded(&state), [4, 128, 0]);
        let again = drain(&OmpSource::at(temp.path()), &state, 2);
        assert_eq!(
            (
                again.exact_redeliveries,
                again.quarantined_redeliveries,
                again.copies_skipped
            ),
            (4, 0, 0)
        );
        assert_eq!(recorded(&state), [4, 128, 0]);
    }

    /// One event per assistant message: visible output and reasoning
    /// apart when reasoning is reported, gross output (named as such) when
    /// it is not, and the header's session and cwd on every event.
    #[test]
    fn dropped_usage_degrades_omp_health_without_stopping_ingest() {
        let temp = TempDir::new().unwrap();
        let path = write_file(temp.path(), FILE, &session());
        append(
            &path,
            &assistant("bad", r#"{"input":-1,"output":3,"totalTokens":3}"#),
        );
        let state = test_state();
        run_iteration_with_harness(&state, &[], &OmpSource::at(temp.path()), &NEVER_STOP);
        assert_eq!(measurements(&state, "a1")["input"].0, Some(858));
        assert!(measurements(&state, "bad").is_empty());
        assert!(
            state.producer_degraded_reason("omp").is_some(),
            "Oh My Pi dropped usage without degrading"
        );
    }

    #[test]
    fn unread_omp_records_degrade_health_although_the_drain_succeeds() {
        let temp = TempDir::new().unwrap();
        let path = write_file(temp.path(), FILE, &session());
        for index in 0..10 {
            // One more than the ledger can store.
            let usage = r#"{"input":9223372036854775808,"output":3}"#;
            append(&path, &assistant(&format!("bad{index}"), usage));
        }
        let state = test_state();
        // The second start reads the same records again. They are not new, and
        // by then the drain itself has nothing to report any more.
        for _ in 0..2 {
            let source = OmpSource::at(temp.path());
            run_iteration_with_harness(&state, &[], &source, &NEVER_STOP);
            run_iteration_with_harness(&state, &[], &source, &NEVER_STOP);
        }
        assert_eq!(recorded(&state)[0], 2);
        crate::refresher::harness_drain::assert_set_aside(&state, "omp", 10);
        assert_eq!(state.producer_degraded_reason("omp"), None);
        let reason = |at| state.public_projection().health(at).degraded_reason;
        assert!(reason(crate::state::now_ms())
            .unwrap()
            .contains("Oh My Pi: 10 of 12 new records in the last hour could not be read"));
    }

    #[test]
    fn each_assistant_message_is_one_event_in_disjoint_roles() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), FILE, &session());
        let state = test_state();
        let outcome = drain(&OmpSource::at(temp.path()), &state, 0);
        assert_eq!(outcome.rows_recorded, 2);
        let quantity = |(quantity, _): &(Option<i64>, String)| *quantity;
        let first = measurements(&state, "a1");
        assert_eq!(
            first
                .iter()
                .map(|(role, m)| (role.as_str(), quantity(m)))
                .collect::<Vec<_>>(),
            [
                ("cache_read", Some(28416)),
                ("cache_write", Some(0)),
                ("input", Some(858)),
                ("output", Some(38)),
                ("reasoning", Some(30)),
            ]
        );
        let second = measurements(&state, "a2");
        assert_eq!(second["output"], (Some(26), "usage.output".to_string()));
        assert!(!second.contains_key("reasoning"));
        let (lineage, project, status, vendor): (String, String, String, String) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT producer_lineage,project_root,terminal_status,vendor_request_id
                     FROM usage_event WHERE producer='omp' AND producer_ref='a1'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            (
                lineage.as_str(),
                project.as_str(),
                status.as_str(),
                vendor.as_str()
            ),
            (SESSION, "/work/p", "toolUse", "resp_a1")
        );
    }

    /// Profiles and, on macOS and Linux, the XDG data folder hold sessions of
    /// their own. A session that lies in two folders counts once, whether it was
    /// copied or a link leads to it twice.
    #[test]
    fn omp_profiles_and_the_xdg_folder_are_read_and_a_shared_session_counts_once() {
        let temp = TempDir::new().unwrap();
        let (home, data) = (temp.path().join("home"), temp.path().join("data"));
        let env = crate::harness_paths::TestEnv::default()
            .set("HOME", home.as_os_str())
            .set("USERPROFILE", home.as_os_str())
            .set("XDG_DATA_HOME", data.as_os_str());
        let other = |mark: &str| {
            session()
                .replace(
                    SESSION,
                    &format!("019f6989-7600-7000-a3a3-00000000000{mark}"),
                )
                .replace("a1", &format!("{mark}1"))
                .replace("a2", &format!("{mark}2"))
        };
        write_file(
            &home,
            &format!(".omp/profiles/work/agent/sessions/{FILE}"),
            &other("b"),
        );
        write_file(&home, ".omp/profiles/.DS_Store", "");
        let state = test_state();
        let source = OmpSource::from_env(&env);
        // The usual folder doesn't exist yet.
        let first = drain(&source, &state, 1);
        assert_eq!((first.root_absent, first.rows_recorded), (false, 2));

        write_file(&home, &format!(".omp/agent/sessions/{FILE}"), &session());
        write_file(
            &home,
            &format!(".omp/profiles/copy/agent/sessions/{FILE}"),
            &session(),
        );
        write_file(&data, &format!("omp/sessions/{FILE}"), &other("c"));
        write_file(
            &data,
            &format!("omp/profiles/work/sessions/{FILE}"),
            &other("d"),
        );
        #[cfg(unix)]
        std::os::unix::fs::symlink(home.join(".omp"), home.join(".omp/profiles/linked")).unwrap();
        let xdg = cfg!(any(target_os = "macos", target_os = "linux"));
        let (files, calls) = if xdg { (4, 6) } else { (2, 2) };
        let source = OmpSource::from_env(&env);
        let second = drain(&source, &state, 2);
        assert_eq!((second.files_read, second.rows_recorded), (files, calls));
        assert_eq!(second.quarantined_redeliveries, 0);
        assert_eq!(recorded(&state)[0], 2 + i64::try_from(calls).unwrap());
    }

    /// Oh My Pi itself uses its usual folder then, unless it was started where the
    /// relative one exists.
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn a_relative_xdg_data_home_leaves_out_only_oh_my_pi_s_data_folder() {
        let temp = TempDir::new().unwrap();
        let env = crate::harness_paths::TestEnv::default()
            .set("HOME", temp.path().as_os_str())
            .set("XDG_DATA_HOME", "data");
        write_file(
            temp.path(),
            &format!(".omp/agent/sessions/{FILE}"),
            &session(),
        );
        let state = test_state();
        let source = OmpSource::from_env(&env);
        assert_eq!(drain(&source, &state, 1).rows_recorded, 2);
        let reason = source.folders.unwrap().no_data.unwrap();
        assert!(reason.contains("XDG_DATA_HOME"), "{reason}");
    }

    /// What else can be listed is read, in the same profile and in the others.
    #[cfg(unix)]
    #[test]
    fn an_omp_folder_that_cannot_be_listed_costs_only_its_own_sessions() {
        use std::os::unix::fs::PermissionsExt;
        let close = |folder: &Path, closed: bool| {
            let mode = if closed { 0 } else { 0o700 };
            fs::set_permissions(folder, fs::Permissions::from_mode(mode)).unwrap();
            assert_eq!(fs::read_dir(folder).is_err(), closed, "permission fixture");
        };
        let temp = TempDir::new().unwrap();
        let home = temp.path();
        let env = crate::harness_paths::TestEnv::default().set("HOME", home.as_os_str());
        let other = |mark: &str| {
            session()
                .replace(
                    SESSION,
                    &format!("019f6989-7600-7000-a3a3-00000000000{mark}"),
                )
                .replace("a1", &format!("{mark}1"))
                .replace("a2", &format!("{mark}2"))
        };
        let profiles = home.join(".omp/profiles");
        let work = profiles.join("work/agent/sessions");
        write_file(home, &format!(".omp/agent/sessions/{FILE}"), &session());
        write_file(&work, "one/s.jsonl", &other("b"));
        let state = test_state();
        let source = OmpSource::from_env(&env);
        assert_eq!(drain(&source, &state, 1).rows_recorded, 4);

        // First a folder inside a profile, then the folder of all profiles.
        write_file(&work, "two/s.jsonl", &other("c"));
        for (at, closed, rows) in [(2, work.join("one"), 2), (3, profiles, 0)] {
            close(&closed, true);
            let outcome = source.drain(&state, at, &NEVER_STOP);
            close(&closed, false);
            let outcome = outcome.unwrap();
            assert_eq!(outcome.rows_recorded, rows);
            let [reason] = outcome.unlisted.as_slice() else {
                panic!("{:?}", outcome.unlisted);
            };
            assert!(reason.contains(&closed.display().to_string()), "{reason}");
            assert_eq!(source.unlisted.logged().as_ref(), Some(reason));
        }

        let reopened = drain(&source, &state, 4);
        assert!(reopened.unlisted.is_empty(), "{:?}", reopened.unlisted);
        assert_eq!((reopened.files_read, reopened.files_resumed), (3, 3));
        assert_eq!(
            (reopened.rows_recorded, reopened.exact_redeliveries),
            (0, 0)
        );
    }

    /// Restart skips settled history. The running reader resumes the append
    /// from its offset and counts the corrupt line per file.
    #[test]
    fn re_reads_write_no_rows_appends_resume_and_corrupt_lines_count() {
        let temp = TempDir::new().unwrap();
        let path = write_file(temp.path(), FILE, &session());
        let state = test_state();
        let source = OmpSource::at(temp.path());
        drain(&source, &state, 0);
        let again = drain(&OmpSource::at(temp.path()), &state, 1);
        assert_eq!((again.rows_recorded, again.exact_redeliveries), (0, 0));
        assert_eq!(count(&state, "SELECT COUNT(*) FROM redelivery_log"), 0);

        append(
            &path,
            &("not json\n".to_string() + &assistant("a3", r#"{"input":1,"output":1}"#)),
        );
        let grown = drain(&source, &state, 3);
        assert_eq!((grown.files_resumed, grown.counts.lines), (1, 2));
        assert_eq!(grown.rows_recorded, 1);
        assert_eq!(grown.skipped_lines_by_file, BTreeMap::from([(path, 1)]));
    }

    /// Per-tick cost scales with new bytes, not with the file.
    #[test]
    fn steady_state_tick_cost_is_bounded_by_the_window_and_the_appended_bytes() {
        let temp = TempDir::new().unwrap();
        let filler =
            r#"{"type":"custom","id":"f","data":{"k":"filler filler"}}"#.to_string() + "\n";
        let lines = (8 * PREFIX_WINDOW_BYTES as usize) / filler.len() + 1;
        let contents = session() + &filler.repeat(lines);
        let path = write_file(temp.path(), FILE, &contents);
        let state = test_state();
        let source = OmpSource::at(temp.path());
        drain(&source, &state, 0);
        let appended = assistant("a3", r#"{"input":1,"output":1}"#);
        append(&path, &appended);
        let grown = drain(&source, &state, 1);
        assert_eq!((grown.files_resumed, grown.rows_recorded), (1, 1));
        let bound = 2 * PREFIX_WINDOW_BYTES + appended.len() as u64;
        assert!(
            grown.hashed_bytes <= bound,
            "{} > {bound}",
            grown.hashed_bytes
        );
        let quiet = drain(&source, &state, 2);
        assert!(quiet.hashed_bytes <= 2 * PREFIX_WINDOW_BYTES);
    }

    #[test]
    fn absent_root_is_no_lane_but_an_unreadable_root_is_cold() {
        let temp = TempDir::new().unwrap();
        let state = test_state();
        let absent = OmpSource::from_home(Some(temp.path().as_os_str().to_owned()));
        assert!(drain(&absent, &state, 0).root_absent);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM source_runtime WHERE source_key='omp'"
            ),
            0
        );
        write_file(
            temp.path(),
            ".omp/agent/sessions",
            "a file, not a directory",
        );
        let error = absent
            .drain(&state, 1, &NEVER_STOP)
            .unwrap_err()
            .to_string();
        assert!(error.contains("read Oh My Pi sessions root"), "{error}");
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM source_runtime
                 WHERE source_key='omp' AND last_success_ms IS NULL AND pending_unknown=1"
            ),
            1
        );
        let relative = OmpSource::from_home(Some(OsString::from("relative")));
        assert!(relative.drain(&state, 2, &NEVER_STOP).is_err());
    }

    #[test]
    fn refresher_iteration_drains_omp_and_clears_its_health() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), FILE, &session());
        let state = test_state();
        run_iteration_with_harness(&state, &[], &OmpSource::at(temp.path()), &NEVER_STOP);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='omp'"
            ),
            2
        );
        assert!(state.producer_degraded_reason("omp").is_none());
    }

    /// Per-class totals of a raw `serde_json` scan sharing no code with the
    /// reader, plus the convention checks the reader's roles rely on.
    #[derive(Debug, Default, PartialEq, Eq)]
    struct RawTotals {
        calls: u64,
        input: u64,
        cache_read: u64,
        cache_write: u64,
        /// Gross `output`, reasoning included.
        output: u64,
        reasoning: u64,
        unparseable_lines: u64,
    }

    #[derive(Debug, Default)]
    struct Convention {
        total_identity_holds: u64,
        non_zero_cache_read: u64,
        non_zero_cache_write: u64,
        with_reasoning: u64,
        reasoning_exceeds_output: u64,
    }

    fn raw_totals(files: &[PathBuf]) -> (RawTotals, Convention) {
        let mut totals = RawTotals::default();
        let mut convention = Convention::default();
        for path in files {
            let text = fs::read_to_string(path).unwrap();
            let Some(end) = text.rfind('\n') else {
                continue;
            };
            for line in text[..end].lines().filter(|line| !line.trim().is_empty()) {
                let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
                    totals.unparseable_lines += 1;
                    continue;
                };
                let usage = match value["type"].as_str() {
                    Some("model_usage") => &value["usage"],
                    Some("message") if value["message"]["role"] == "assistant" => {
                        &value["message"]["usage"]
                    }
                    _ => continue,
                };
                if !usage.is_object() {
                    continue;
                }
                let field = |name: &str| usage[name].as_u64();
                let [input, output, read, write] =
                    ["input", "output", "cacheRead", "cacheWrite"].map(|name| field(name).unwrap());
                totals.calls += 1;
                totals.input += input;
                totals.output += output;
                totals.cache_read += read;
                totals.cache_write += write;
                if field("totalTokens") == Some(input + output + read + write) {
                    convention.total_identity_holds += 1;
                }
                convention.non_zero_cache_read += u64::from(read > 0);
                convention.non_zero_cache_write += u64::from(write > 0);
                if let Some(reasoning) = field("reasoningTokens") {
                    convention.with_reasoning += 1;
                    convention.reasoning_exceeds_output += u64::from(reasoning > output);
                    totals.reasoning += reasoning;
                }
            }
        }
        (totals, convention)
    }

    /// Run with `--ignored`. Reads the live corpus (never writes it) into a
    /// scratch store and reconciles the raw scan, the reader's calls and the
    /// ledger's rows.
    #[test]
    #[ignore = "reads the mutable ~/.omp/agent/sessions corpus"]
    fn live_omp_corpus_reconciles_raw_reader_and_ledger() {
        let root = PathBuf::from(std::env::var_os("HOME").unwrap()).join(".omp/agent/sessions");
        let files = files_below(&root, &|path| {
            path.extension()
                .is_some_and(|extension| extension == "jsonl")
        })
        .unwrap();
        let (raw, convention) = raw_totals(&files);

        let mut reader = RawTotals::default();
        let mut counts = OmpParseCounts::default();
        for path in &files {
            let parse = astrocyte_readers::sessions::omp::parse_omp_file_resumable(
                path,
                None,
                PrefixCheck::Full,
            );
            counts.add(&parse.counts);
            for call in parse.calls {
                let usage = call.usage;
                reader.calls += 1;
                reader.input += usage.input.quantity().unwrap();
                reader.cache_read += usage.cache_read.unwrap();
                reader.cache_write += usage.cache_write.unwrap();
                reader.reasoning += usage.reasoning.unwrap_or(0);
                reader.output += match usage.output {
                    OmpOutput::Visible(visible) => {
                        visible.quantity().unwrap() + usage.reasoning.unwrap()
                    }
                    OmpOutput::Gross(output) => output.unwrap(),
                };
            }
        }
        reader.unparseable_lines = counts.skipped_lines;

        let state = test_state();
        let outcome = drain(&OmpSource::at(&root), &state, 4_000_000_000_000);
        let ledger_role = |role: &str| -> u64 {
            state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT COALESCE(SUM(measurement.quantity_units),0)
                         FROM measurement JOIN usage_event USING(event_key)
                         WHERE usage_event.producer='omp' AND measurement.role=?1",
                        [role],
                        |row| row.get::<_, i64>(0),
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap() as u64
        };
        let ledger = RawTotals {
            calls: count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='omp'",
            ) as u64,
            input: ledger_role("input"),
            cache_read: ledger_role("cache_read"),
            cache_write: ledger_role("cache_write"),
            // Stored output is visible output where reasoning was reported;
            // adding the stored reasoning back gives the gross counter.
            output: ledger_role("output") + ledger_role("reasoning"),
            reasoning: ledger_role("reasoning"),
            unparseable_lines: outcome.counts.skipped_lines,
        };
        eprintln!("files: {}", files.len());
        eprintln!("raw: {raw:?}");
        eprintln!("convention: {convention:?}");
        eprintln!("reader: {reader:?} counts {counts:?}");
        eprintln!("ledger: {ledger:?}");

        // Never a vacuous pass.
        assert!(raw.calls > 0 && raw.input > 0 && raw.cache_read > 0 && raw.output > 0);
        assert!(raw.reasoning > 0);
        // The convention the reader relies on; if any fails, re-establish it.
        assert_eq!(convention.total_identity_holds, raw.calls);
        assert!(convention.non_zero_cache_read > 0);
        assert_eq!(convention.reasoning_exceeds_output, 0);
        assert_eq!(
            convention.non_zero_cache_write, 0,
            "cache-write convention unmeasured"
        );

        assert_eq!(counts.usage_not_ingested(), 0);
        assert_eq!(counts.gross_outputs, raw.calls - convention.with_reasoning);
        assert_eq!(reader, raw);
        assert_eq!(ledger, raw);
        assert_eq!(outcome.quarantined_redeliveries, 0);
    }
}
