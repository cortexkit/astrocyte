//! The on-disk session producer and ledger ingest mapping of Kimi CLI and of its
//! successor, Kimi Code. Both are one source with one producer, `kimi`.
//!
//! Reads every `wire.jsonl` below two folders:
//! - Kimi CLI's `~/.kimi/sessions/`, one file per session at
//!   `<GROUP>/<SESSION_UUID>/wire.jsonl`. Each `StatusUpdate` is one response; the
//!   reader is `astrocyte_readers::sessions::kimi`.
//! - Kimi Code's `~/.kimi-code/sessions/`, one file per agent at
//!   `<PROJECT>/<SESSION>/agents/<AGENT>/wire.jsonl`. Each `usage.record` is one
//!   model request; the reader is `astrocyte_readers::sessions::kimi_code`.
//!
//! The folders above a file say which layout it has.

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
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;

use std::sync::Mutex;

use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::ingest::EventRecordRequest;
use astrocyte_readers::sessions::kimi::{
    try_parse_kimi_wire_resumable, KimiCall, KimiParseCounts, KimiResumePoint,
};
use astrocyte_readers::sessions::kimi_code::{
    is_kimi_code_wire, try_parse_kimi_code_wire_resumable, KimiCodeCall, KimiCodeParseCounts,
    KimiCodeRecord, KimiCodeResumePoint,
};

use super::thalamus_payer_join::PAYER_WAIT_MS;
use crate::harness_paths::OtherFolders;
use crate::refresher::harness_drain::read_batches::ReadPass;
use crate::refresher::harness_drain::{
    derived_measurement, drain_jsonl, health_reason, measurement, unlisted_reason,
    verbatim_measurement, DrainHealth, HarnessSource, JsonlDrainOutcome, JsonlRead, LastingProblem,
    ResumeCache, SourceRoot as KimiRoot,
};
use crate::refresher::SourceDrainError;
use crate::state::SharedState;

pub(crate) const KIMI_SOURCE_KEY: &str = "kimi";
/// Raise this when the reader learns to take something from files that it has
/// already read to their end: each of them is then read once more. Without that,
/// what is new in this version is missing from every old chat.
const READER_VERSION: i64 = 1;

pub(crate) type KimiDrainOutcome = JsonlDrainOutcome<KimiCounts>;

/// The parse counts of the two layouts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct KimiCounts {
    pub(crate) cli: KimiParseCounts,
    pub(crate) code: KimiCodeParseCounts,
}

impl KimiCounts {
    fn add(&mut self, other: &Self) {
        self.cli.add(&other.cli);
        self.code.add(&other.code);
    }

    fn skipped_lines(&self) -> u64 {
        self.cli.skipped_lines + self.code.skipped_lines
    }
}

/// Where the last read of a file of either layout stopped.
#[derive(Debug)]
enum KimiPoint {
    Cli(KimiResumePoint),
    Code(KimiCodeResumePoint),
}

impl KimiPoint {
    fn offset(&self) -> u64 {
        match self {
            Self::Cli(point) => point.offset(),
            Self::Code(point) => point.offset(),
        }
    }
}

/// What one line of a file of either layout reports.
enum KimiLine {
    Cli(KimiCall),
    Code(KimiCodeRecord),
}

impl KimiLine {
    fn reference(&self) -> &str {
        match self {
            Self::Cli(call) => &call.message_id,
            Self::Code(record) => &record.reference,
        }
    }
}

/// A process-local incremental view over the `wire.jsonl` files of Kimi CLI and
/// Kimi Code.
pub(crate) struct KimiSource {
    /// The first resolvable folder, normally Kimi CLI's.
    root: KimiRoot,
    /// The other folder or its path error. Neither program depends on the other.
    other: Option<KimiRoot>,
    unlisted: LastingProblem,
    cache: Mutex<ResumeCache<KimiPoint>>,
    pub(crate) pass: ReadPass<KimiDrainOutcome>,
}

impl KimiSource {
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
        let paths = (
            crate::harness_paths::kimi(env),
            crate::harness_paths::kimi_code(env),
        );
        let (root, other) = match paths {
            (Ok(cli), Ok(code)) => (KimiRoot::Path(cli), Some(KimiRoot::Path(code))),
            (Ok(path), Err(error)) | (Err(error), Ok(path)) => (
                KimiRoot::Path(path),
                Some(KimiRoot::Unresolved(error.to_string())),
            ),
            (Err(cli), Err(code)) => (KimiRoot::Unresolved(format!("{cli}; {code}")), None),
        };
        Self {
            root,
            other,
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
            Some(home) if Path::new(&home).is_absolute() => {
                KimiRoot::Path(PathBuf::from(home).join(".kimi").join("sessions"))
            }
            Some(home) => KimiRoot::Unresolved(format!(
                "HOME is relative ({home:?}); refusing to resolve the Kimi sessions root"
            )),
            None => KimiRoot::Unresolved(
                "HOME is unset; cannot resolve the Kimi sessions root".to_string(),
            ),
        };
        Self {
            root,
            other: None,
            unlisted: LastingProblem::default(),
            cache: Mutex::new(ResumeCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// A source over `sessions_root` (the directory holding session groups, or the
    /// project folders of Kimi Code).
    #[cfg(test)]
    pub(crate) fn at(sessions_root: impl Into<PathBuf>) -> Self {
        Self {
            root: KimiRoot::Path(sessions_root.into()),
            other: None,
            unlisted: LastingProblem::default(),
            cache: Mutex::new(ResumeCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// Read and commit the wire logs; a stop or a failed write rolls back only
    /// the batch it hits.
    pub(crate) fn drain(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<KimiDrainOutcome, SourceDrainError> {
        self.drain_in_lane(state, recorded_at_ms, stop, DrainMode::Full)
    }

    fn drain_in_lane(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
        mode: DrainMode,
    ) -> Result<KimiDrainOutcome, SourceDrainError> {
        let mut others = OtherFolders::default();
        if let Some(KimiRoot::Path(path)) = &self.other {
            others.folders.push(path.clone());
        }
        let wait_for_project = recorded_at_ms
            .saturating_sub(PAYER_WAIT_MS)
            .saturating_add(1)..=recorded_at_ms;
        let outcome = drain_jsonl(
            state,
            KIMI_SOURCE_KEY,
            READER_VERSION,
            "Kimi",
            &self.root,
            others,
            &self.cache,
            &self.pass,
            recorded_at_ms,
            stop,
            &|path| path.file_name().is_some_and(|name| name == "wire.jsonl"),
            |path, previous, check, part| {
                if is_kimi_code_wire(path) {
                    let previous = match previous {
                        Some(KimiPoint::Code(point)) => Some(point),
                        _ => None,
                    };
                    let parse = try_parse_kimi_code_wire_resumable(
                        path,
                        previous,
                        check,
                        stop,
                        part,
                        &wait_for_project,
                    )?;
                    return Ok(JsonlRead {
                        resumed: parse.resumed,
                        hashed_bytes: parse.hashed_bytes,
                        counts: KimiCounts {
                            code: parse.counts,
                            ..KimiCounts::default()
                        },
                        calls: parse.records.into_iter().map(KimiLine::Code).collect(),
                        dropped: Vec::new(),
                        unsettled: parse.resume.awaits_project(),
                        resume: Some(KimiPoint::Code(parse.resume)),
                        more: parse.more,
                    });
                }
                let previous = match previous {
                    Some(KimiPoint::Cli(point)) => Some(point),
                    _ => None,
                };
                let parse = try_parse_kimi_wire_resumable(path, previous, check, stop, part)?;
                Ok(JsonlRead {
                    resumed: parse.resumed,
                    hashed_bytes: parse.hashed_bytes,
                    counts: KimiCounts {
                        cli: parse.counts,
                        ..KimiCounts::default()
                    },
                    calls: parse.calls.into_iter().map(KimiLine::Cli).collect(),
                    dropped: parse.dropped,
                    resume: parse.resume.map(KimiPoint::Cli),
                    unsettled: false,
                    more: parse.more,
                })
            },
            KimiLine::reference,
            map_line,
            |total, counts| {
                total.add(counts);
                counts.skipped_lines()
            },
            KimiPoint::offset,
            Some(CopyRule::MessageId),
            mode,
        )?;
        let empty = outcome.counts.code.empty_usage_records;
        if empty > 0 {
            tracing::info!(
                target: "drain",
                source = KIMI_SOURCE_KEY,
                empty,
                "skipped Kimi Code requests that failed without using a token"
            );
        }
        if mode.is_full() {
            if let Some(KimiRoot::Unresolved(reason)) = &self.other {
                // Surface the bad setting even if the working folder is absent.
                mode.ensure_runtime(state, KIMI_SOURCE_KEY)?;
                return Err(reason.clone().into());
            }
            self.unlisted.note(
                KIMI_SOURCE_KEY,
                unlisted_reason(&outcome.unlisted),
                "some of Kimi Code's session folders can't be listed",
            );
        }
        Ok(outcome)
    }
}

impl HarnessSource for KimiSource {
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
        KIMI_SOURCE_KEY
    }

    fn flush_history(&self, state: &SharedState) -> Result<(), String> {
        self.cache
            .lock()
            .map_err(|_| "kimi cache lock poisoned".to_owned())?
            .history
            .flush(state, KIMI_SOURCE_KEY)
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
                    "Kimi",
                    outcome.quarantined_redeliveries,
                    outcome.counts.cli.usage_not_ingested() + outcome.calls_set_aside,
                )
            }),
        })
    }
}

fn map_line(line: KimiLine) -> Result<EventRecordRequest, String> {
    match line {
        KimiLine::Cli(call) => map_call(call),
        KimiLine::Code(record) => map_code_call(record.reference, record.call?),
    }
}

/// A Kimi Code call. Its reference is unique only within the session, which is
/// therefore its lineage.
fn map_code_call(reference: String, call: KimiCodeCall) -> Result<EventRecordRequest, String> {
    let usage = call.usage;
    let mut measurements = vec![
        measurement("input", "usage.inputOther", Some(usage.input))?,
        measurement(
            "cache_write",
            "usage.inputCacheCreation",
            Some(usage.cache_write),
        )?,
        // No reasoning count is reported; any reasoning is inside the output.
        measurement("output", "usage.output", Some(usage.output))?,
    ];
    measurements.extend(verbatim_measurement(
        "cache_read",
        "usage.inputCacheRead",
        usage.cache_read,
    )?);
    let estimated_measurements = measurements
        .iter()
        .filter(|_| usage.estimated)
        .map(|measurement| (measurement.role.clone(), measurement.unit.clone()))
        .collect();
    Ok(EventRecordRequest {
        producer: KIMI_SOURCE_KEY.to_string(),
        producer_lineage: Some(call.session_id.clone()),
        producer_ref: reference,
        prior_event_ref: None,
        harness: None,
        project_root: call.project_root,
        session: Some(call.session_id),
        run_ref: None,
        flow_ref: None,
        runner: None,
        work_class: None,
        occurred_at_ms: Some(call.occurred_at_ms),
        emitted_at_ms: None,
        terminal_status: None,
        attempt_ordinal: None,
        vendor_request_id: None,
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
        // The line names a login at most, not whether a plan or a key paid.
        charge_basis: ChargeBasis::Unknown,
        measurements,
        step_detail: astrocyte_core::ingest::StepDetail {
            // The line has no message id. `CopyRule::MessageId` therefore compares
            // the counts of these calls.
            message_id: None,
            estimated_measurements,
            ..Default::default()
        },
    })
}

fn map_call(call: KimiCall) -> Result<EventRecordRequest, String> {
    let usage = call.usage;
    let mut measurements = Vec::with_capacity(4);
    measurements.extend(derived_measurement(
        "input",
        "token_usage.input_other",
        usage.input,
    )?);
    measurements.extend(verbatim_measurement(
        "cache_read",
        "token_usage.input_cache_read",
        usage.cache_read,
    )?);
    measurements.extend(verbatim_measurement(
        "cache_write",
        "token_usage.input_cache_creation",
        usage.cache_write,
    )?);
    // Output as reported: Kimi reports no reasoning count, so any thinking
    // is inside it and no reasoning role is stored.
    measurements.extend(verbatim_measurement(
        "output",
        "token_usage.output",
        usage.output,
    )?);

    Ok(EventRecordRequest {
        producer: KIMI_SOURCE_KEY.to_string(),
        // The session directory's id. `message_id` is an OpenAI-style
        // completion id, unique per response on its own; the lineage keeps
        // a copy of a session under another group directory on the same
        // identity only if it is the same session. A fork copies the lines into
        // a new session directory; `CopyRule::MessageId` skips those.
        producer_lineage: Some(call.session_id.clone()),
        producer_ref: call.message_id.clone(),
        prior_event_ref: None,
        harness: None,
        // A wire record carries no working directory.
        project_root: None,
        session: Some(call.session_id),
        run_ref: None,
        flow_ref: None,
        runner: None,
        work_class: None,
        occurred_at_ms: call.occurred_at_ms,
        emitted_at_ms: None,
        terminal_status: None,
        attempt_ordinal: None,
        vendor_request_id: None,
        // A wire record names neither. The configured default model in
        // `~/.kimi/config.toml` is a current setting, not a statement about
        // a past response, so it is not read.
        provider: None,
        model: None,
        account_ref: None,
        auth_selection: None,
        resolved_credential: None,
        plan_credit: None,
        budget_request_id: None,
        owner: None,
        charge_basis_mapping_version: None,
        charge_basis_overrides: None,
        // No wire record says how Kimi CLI authenticated.
        charge_basis: ChargeBasis::Unknown,
        measurements,
        step_detail: astrocyte_core::ingest::StepDetail {
            message_id: Some(call.message_id),
            ..Default::default()
        },
    })
}

#[cfg(test)]
#[path = "kimi_code_source_tests.rs"]
mod kimi_code_tests;

// Test fixtures use fixed prefix windows, small line counts and nonnegative ledger totals.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::refresher::run_iteration_with_harness;
    use crate::state::test_state;
    use astrocyte_readers::sessions::jsonl_resume::{PrefixCheck, PREFIX_WINDOW_BYTES};
    use std::collections::BTreeSet;
    use std::fs;
    use tempfile::TempDir;

    static NEVER_STOP: AtomicBool = AtomicBool::new(false);
    const WIRE: &str = "c63e/5777b661-8d37-4b53-a3f5-8635024bb016/wire.jsonl";
    const SESSION: &str = "5777b661-8d37-4b53-a3f5-8635024bb016";

    fn status(id: &str, counters: [u64; 4]) -> String {
        let [other, output, read, creation] = counters;
        format!(
            r#"{{"timestamp": 1771258960.612596, "message": {{"type": "StatusUpdate", "payload": {{"context_usage": 0.02, "token_usage": {{"input_other": {other}, "output": {output}, "input_cache_read": {read}, "input_cache_creation": {creation}}}, "message_id": "{id}"}}}}}}"#
        ) + "\n"
    }

    fn wire() -> String {
        [
            r#"{"type": "metadata", "protocol_version": "1.3"}"#.to_string() + "\n",
            status("chatcmpl-a", [1862, 12591, 4864, 0]),
            status("chatcmpl-b", [2455, 408, 16896, 0]),
        ]
        .concat()
    }

    fn write_file(root: &Path, relative: &str, contents: &str) -> PathBuf {
        // Match the path assembled by directory traversal, including its separators.
        let mut path = root.to_path_buf();
        path.extend(Path::new(relative).components());
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        path
    }

    fn append(path: &Path, text: &str) {
        use std::io::Write;
        let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(text.as_bytes()).unwrap();
    }

    fn drain(source: &KimiSource, state: &SharedState, at: i64) -> KimiDrainOutcome {
        source.drain(state, at, &NEVER_STOP).unwrap()
    }

    #[test]
    fn dropped_usage_degrades_kimi_health_without_stopping_ingest() {
        let temp = TempDir::new().unwrap();
        let good = status("good", [7, 3, 0, 0]);
        let bad = status("bad", [7, 3, 0, 0]).replace("\"input_other\": 7", "\"input_other\": -1");
        write_file(temp.path(), WIRE, &(good + &bad));
        let state = test_state();
        run_iteration_with_harness(&state, &[], &KimiSource::at(temp.path()), &NEVER_STOP);
        state.with_conn(|conn| {
            let (reference, input): (String, i64) = conn.query_row(
                "SELECT producer_ref,quantity_units FROM usage_event JOIN measurement USING(event_key) WHERE role='input'", [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            ).unwrap();
            assert_eq!((reference.as_str(), input), ("good", 7));
            Ok(())
        }).unwrap();
        assert!(
            state.producer_degraded_reason("kimi").is_some(),
            "Kimi dropped usage without degrading"
        );
    }

    #[test]
    fn usage_that_kimi_reports_in_a_new_form_is_evidence_whichever_read_finds_it() {
        let temp = TempDir::new().unwrap();
        let history = status("a", [1, 2, 0, 0]);
        let path = write_file(temp.path(), WIRE, &history);
        let changed = status("a", [3, 2, 0, 0]);
        let unnamed = status("b", [4, 2, 0, 0]).replace(r#""message_id": "b""#, r#""id": "b""#);
        assert!(!unnamed.contains("message_id"));
        crate::refresher::harness_drain::assert_dropped_usage_is_kept(
            &|| Box::new(KimiSource::at(temp.path())),
            &path,
            &(changed.clone() + &unnamed),
            &[
                r#"message:"a":changed copy"#.into(),
                format!("byte:{}", history.len() + changed.len()),
            ],
        );
    }

    #[test]
    fn regression_kimi_out_of_range_counter_is_set_aside_and_resume_advances() {
        let temp = TempDir::new().unwrap();
        let path = write_file(
            temp.path(),
            WIRE,
            &[
                status("before", [1, 2, 0, 0]),
                status("oversized", [1, i64::MAX.unsigned_abs() + 1, 0, 0]),
                status("after", [3, 4, 0, 0]),
            ]
            .concat(),
        );
        let state = test_state();
        let source = KimiSource::at(temp.path());
        assert_eq!(drain(&source, &state, 1).rows_recorded, 2);
        let (locator, reason): (String, String) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT locator,reason FROM set_aside_record WHERE source_key='kimi'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(locator, format!("{path:?}:oversized"));
        assert!(
            reason.contains("token_usage.output exceeds stored integer range"),
            "{reason}"
        );
        append(&path, &status("resumed", [5, 6, 0, 0]));
        let resumed = drain(&source, &state, 2);
        assert_eq!(
            (
                resumed.files_resumed,
                resumed.calls_emitted,
                resumed.rows_recorded
            ),
            (1, 1, 1)
        );
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='kimi'"
            ),
            3
        );

        append(&path, &status("oversized-fast", [1, u64::MAX, 0, 0]));
        append(&path, &status("fast", [7, 8, 0, 0]));
        let fast = source
            .drain_in_lane(&state, 3, &NEVER_STOP, DrainMode::Fast)
            .unwrap();
        assert_eq!(fast.files_resumed, 1);
        assert_eq!(fast.rows_recorded, 1);
        assert_eq!(fast.calls_set_aside, 1);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM set_aside_record WHERE source_key='kimi'"
            ),
            2
        );
    }

    fn count(state: &SharedState, sql: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(sql, [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    /// `role -> quantity` of one event.
    fn quantities(state: &SharedState, producer_ref: &str) -> BTreeMap<String, Option<i64>> {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT measurement.role,measurement.quantity_units
                         FROM measurement JOIN usage_event USING(event_key)
                         WHERE usage_event.producer='kimi' AND usage_event.producer_ref=?1",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([producer_ref], |row| Ok((row.get(0)?, row.get(1)?)))
                    .map_err(|error| error.to_string())?
                    .collect::<Result<BTreeMap<_, _>, _>>()
                    .map_err(|error| error.to_string());
                rows
            })
            .unwrap()
    }

    const FORK_WIRE: &str = "c63e/00000000-8d37-4b53-a3f5-8635024bf04c/wire.jsonl";

    /// Events, their total output, and the message ids kept beside them.
    fn recorded(state: &SharedState) -> [i64; 3] {
        [
            "SELECT count(*) FROM usage_event",
            "SELECT COALESCE(sum(quantity_units),0) FROM measurement WHERE role='output'",
            "SELECT count(*) FROM step_message",
        ]
        .map(|sql| count(state, sql))
    }

    /// A fork copies `wire.jsonl` lines into a new session directory. Each
    /// response counts once, whichever directory is read first.
    #[test]
    fn a_forked_kimi_session_counts_each_response_once() {
        for order in [[WIRE, FORK_WIRE], [FORK_WIRE, WIRE]] {
            let temp = TempDir::new().unwrap();
            let state = test_state();
            let source = KimiSource::at(temp.path());
            let mut skipped = 0;
            for (at, path) in (1..).zip(order) {
                write_file(temp.path(), path, &wire());
                skipped += drain(&source, &state, at).copies_skipped;
            }
            assert_eq!(skipped, 2, "{order:?}");
            assert_eq!(recorded(&state), [2, 12_999, 2]);

            let restarted = KimiSource::at(temp.path());
            assert_eq!(
                restarted.drain_for_health(&state, 3, &NEVER_STOP).unwrap(),
                None
            );
            let again = drain(&KimiSource::at(temp.path()), &state, 4);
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
            assert_eq!(recorded(&state), [2, 12_999, 2]);
        }
    }

    #[test]
    fn kimi_calls_with_different_message_ids_are_both_counted() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), WIRE, &status("chatcmpl-a", [7, 3, 0, 0]));
        write_file(temp.path(), FORK_WIRE, &status("chatcmpl-b", [7, 3, 0, 0]));
        let state = test_state();
        let outcome = drain(&KimiSource::at(temp.path()), &state, 1);
        assert_eq!((outcome.rows_recorded, outcome.copies_skipped), (2, 0));
    }

    #[test]
    fn kimi_compares_a_known_message_reference_even_when_counts_differ() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), WIRE, &status("chatcmpl-a", [7, 3, 0, 0]));
        let state = test_state();
        let source = KimiSource::at(temp.path());
        assert_eq!(drain(&source, &state, 1).rows_recorded, 1);
        write_file(temp.path(), FORK_WIRE, &status("chatcmpl-a", [7, 6, 0, 0]));
        let outcome = drain(&source, &state, 2);
        assert_eq!((outcome.rows_recorded, outcome.copies_skipped), (0, 1));
        assert_eq!(recorded(&state), [1, 3, 1]);
    }

    /// Copies recorded before copies were skipped come back unchanged.
    #[test]
    fn kimi_copies_already_recorded_stay_exact_redeliveries() {
        let temp = TempDir::new().unwrap();
        let state = test_state();
        crate::refresher::harness_drain::ensure_runtime_row(&state, KIMI_SOURCE_KEY).unwrap();
        for relative in [WIRE, FORK_WIRE] {
            let path = write_file(temp.path(), relative, &wire());
            let requests = astrocyte_readers::sessions::kimi::parse_kimi_wire_resumable(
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
                KIMI_SOURCE_KEY,
                &requests,
                1,
                &|| false,
            )
            .unwrap();
        }
        assert_eq!(recorded(&state), [4, 25_998, 4]);
        let again = drain(&KimiSource::at(temp.path()), &state, 2);
        assert_eq!(
            (
                again.exact_redeliveries,
                again.quarantined_redeliveries,
                again.copies_skipped
            ),
            (4, 0, 0)
        );
        assert_eq!(recorded(&state), [4, 25_998, 4]);
    }

    /// One event per `StatusUpdate`, in the disjoint roles Kimi reports,
    /// with the session directory as lineage and no invented model.
    #[test]
    fn each_status_update_is_one_event_in_disjoint_roles() {
        let temp = TempDir::new().unwrap();
        let path = write_file(temp.path(), WIRE, &wire());
        let request = map_call(
            astrocyte_readers::sessions::kimi::parse_kimi_wire_resumable(
                &path,
                None,
                PrefixCheck::Full,
            )
            .calls
            .remove(0),
        )
        .unwrap();
        assert_eq!(request.producer, "kimi");
        assert_eq!(request.producer_lineage.as_deref(), Some(SESSION));
        assert_eq!(request.producer_ref, "chatcmpl-a");
        assert_eq!(request.session.as_deref(), Some(SESSION));
        assert_eq!(request.project_root, None);
        assert_eq!(request.provider, None);
        assert_eq!(request.model, None);
        assert_eq!(request.charge_basis, ChargeBasis::Unknown);
        assert_eq!(request.plan_credit, None);
        assert_eq!(
            request.step_detail,
            astrocyte_core::ingest::StepDetail {
                message_id: Some("chatcmpl-a".into()),
                ..Default::default()
            }
        );
        assert_eq!(
            request.measurements,
            [
                ("input", "input_other", 1_862),
                ("cache_read", "input_cache_read", 4_864),
                ("cache_write", "input_cache_creation", 0),
                ("output", "output", 12_591),
            ]
            .map(
                |(role, source, quantity)| astrocyte_core::ingest::MeasurementInput {
                    role: role.into(),
                    unit: "token".into(),
                    kind: "billed".into(),
                    source: format!("token_usage.{source}"),
                    quantity_units: Some(quantity),
                    quantity_exponent: Some(0),
                }
            )
        );
        let state = test_state();
        let outcome = drain(&KimiSource::at(temp.path()), &state, 0);
        assert_eq!((outcome.files_read, outcome.rows_recorded), (1, 2));
        assert_eq!(
            quantities(&state, "chatcmpl-a"),
            BTreeMap::from([
                ("cache_read".to_string(), Some(4864)),
                ("cache_write".to_string(), Some(0)),
                ("input".to_string(), Some(1862)),
                ("output".to_string(), Some(12591)),
            ])
        );
        let (lineage, model, charge_basis): (String, Option<String>, String) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT producer_lineage,model,charge_basis FROM usage_event
                     WHERE producer='kimi' AND producer_ref='chatcmpl-b'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            (lineage.as_str(), model, charge_basis.as_str()),
            (SESSION, None, "unknown")
        );
    }

    /// Restart skips the settled history. Running readers resume appends from
    /// their offset and do not write redelivery rows.
    #[test]
    fn re_reads_write_no_rows_and_appends_resume() {
        let temp = TempDir::new().unwrap();
        let path = write_file(temp.path(), WIRE, &wire());
        let state = test_state();
        let source = KimiSource::at(temp.path());
        drain(&source, &state, 0);
        let again = drain(&KimiSource::at(temp.path()), &state, 1);
        assert_eq!((again.rows_recorded, again.exact_redeliveries), (0, 0));
        assert_eq!(count(&state, "SELECT COUNT(*) FROM redelivery_log"), 0);

        append(&path, &status("chatcmpl-c", [1, 2, 3, 0]));
        let grown = drain(&source, &state, 3);
        assert_eq!((grown.files_resumed, grown.counts.cli.lines), (1, 1));
        assert_eq!(grown.rows_recorded, 1);
        assert_eq!(count(&state, "SELECT COUNT(*) FROM usage_event"), 3);
    }

    /// A corrupt complete line is counted per file and reading continues.
    #[test]
    fn a_corrupt_line_is_counted_per_file() {
        let temp = TempDir::new().unwrap();
        let path = write_file(
            temp.path(),
            WIRE,
            &(wire() + "not json\n" + &status("chatcmpl-c", [1, 2, 3, 0])),
        );
        let state = test_state();
        let outcome = drain(&KimiSource::at(temp.path()), &state, 0);
        assert_eq!(outcome.skipped_lines_by_file, BTreeMap::from([(path, 1)]));
        assert_eq!(outcome.rows_recorded, 3);
        crate::step_feed::assert_message_ids_for_test(
            &state,
            "kimi",
            &[
                ("chatcmpl-a", "chatcmpl-a"),
                ("chatcmpl-b", "chatcmpl-b"),
                ("chatcmpl-c", "chatcmpl-c"),
            ],
        );
    }

    /// Per-tick cost scales with new bytes, not with the file.
    #[test]
    fn steady_state_tick_cost_is_bounded_by_the_window_and_the_appended_bytes() {
        let temp = TempDir::new().unwrap();
        let filler = r#"{"timestamp": 1771258836.1, "message": {"type": "ContentPart", "payload": {"type": "text", "text": "x"}}}"#.to_string() + "\n";
        let lines = (8 * PREFIX_WINDOW_BYTES as usize) / filler.len() + 1;
        let contents = wire() + &filler.repeat(lines);
        let path = write_file(temp.path(), WIRE, &contents);
        let state = test_state();
        let source = KimiSource::at(temp.path());
        drain(&source, &state, 0);

        let appended = status("chatcmpl-c", [1, 2, 3, 0]);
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
        let absent = KimiSource::from_home(Some(temp.path().as_os_str().to_owned()));
        assert!(drain(&absent, &state, 0).root_absent);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM source_runtime WHERE source_key='kimi'"
            ),
            0
        );

        write_file(temp.path(), ".kimi/sessions", "a file, not a directory");
        let error = absent
            .drain(&state, 1, &NEVER_STOP)
            .unwrap_err()
            .to_string();
        assert!(error.contains("read Kimi sessions root"), "{error}");
        let cold: (i64, Option<i64>, i64) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*),MAX(last_success_ms),MAX(pending_unknown)
                     FROM source_runtime WHERE source_key='kimi'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(cold, (1, None, 1));

        let relative = KimiSource::from_home(Some(OsString::from("relative")));
        assert!(relative.drain(&state, 2, &NEVER_STOP).is_err());
    }

    #[test]
    fn refresher_iteration_drains_kimi_and_clears_its_health() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), WIRE, &wire());
        let state = test_state();
        run_iteration_with_harness(&state, &[], &KimiSource::at(temp.path()), &NEVER_STOP);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='kimi'"
            ),
            2
        );
        assert!(state.producer_degraded_reason("kimi").is_none());
    }

    /// Per-class totals of a raw `serde_json` scan sharing no code with the
    /// reader: one response per distinct `message_id`.
    #[derive(Debug, Default, PartialEq, Eq)]
    struct RawTotals {
        calls: u64,
        input_other: u64,
        cache_read: u64,
        cache_creation: u64,
        output: u64,
        unparseable_lines: u64,
    }

    fn raw_totals(files: &[PathBuf]) -> RawTotals {
        let mut totals = RawTotals::default();
        let mut seen = BTreeSet::new();
        for path in files {
            let text = fs::read_to_string(path).unwrap();
            for line in text.lines().filter(|line| !line.trim().is_empty()) {
                let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
                    totals.unparseable_lines += 1;
                    continue;
                };
                let payload = &value["message"]["payload"];
                if value["message"]["type"] != "StatusUpdate"
                    || !payload["token_usage"].is_object()
                    || !seen.insert(payload["message_id"].to_string())
                {
                    continue;
                }
                let field = |name: &str| payload["token_usage"][name].as_u64().unwrap();
                totals.calls += 1;
                totals.input_other += field("input_other");
                totals.cache_read += field("input_cache_read");
                totals.cache_creation += field("input_cache_creation");
                totals.output += field("output");
            }
        }
        totals
    }

    /// Run with `--ignored`. Reads the live corpus (never writes it) into a
    /// scratch store and reconciles the raw scan, the reader's calls and the
    /// ledger's rows.
    #[test]
    #[ignore = "reads the mutable ~/.kimi/sessions corpus"]
    fn live_kimi_corpus_reconciles_raw_reader_and_ledger() {
        let root = PathBuf::from(std::env::var_os("HOME").unwrap()).join(".kimi/sessions");
        let files = files_below(&root, &|path| {
            path.file_name().is_some_and(|name| name == "wire.jsonl")
        })
        .unwrap();
        let raw = raw_totals(&files);

        let mut reader = RawTotals::default();
        let mut counts = KimiParseCounts::default();
        for path in &files {
            let parse = astrocyte_readers::sessions::kimi::parse_kimi_wire_resumable(
                path,
                None,
                PrefixCheck::Full,
            );
            counts.add(&parse.counts);
            for call in parse.calls {
                reader.calls += 1;
                reader.input_other += call.usage.input.quantity().unwrap();
                reader.cache_read += call.usage.cache_read.unwrap();
                reader.cache_creation += call.usage.cache_write.unwrap();
                reader.output += call.usage.output.unwrap();
            }
        }
        reader.unparseable_lines = counts.skipped_lines;

        let state = test_state();
        let outcome = drain(&KimiSource::at(&root), &state, 4_000_000_000_000);
        let ledger_role = |role: &str| -> u64 {
            state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT COALESCE(SUM(measurement.quantity_units),0)
                         FROM measurement JOIN usage_event USING(event_key)
                         WHERE usage_event.producer='kimi' AND measurement.role=?1",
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
                "SELECT COUNT(*) FROM usage_event WHERE producer='kimi'",
            ) as u64,
            input_other: ledger_role("input"),
            cache_read: ledger_role("cache_read"),
            cache_creation: ledger_role("cache_write"),
            output: ledger_role("output"),
            unparseable_lines: outcome.counts.cli.skipped_lines,
        };
        eprintln!("files: {}", files.len());
        eprintln!("raw: {raw:?}");
        eprintln!("reader: {reader:?} counts {counts:?}");
        eprintln!("ledger: {ledger:?}");

        // Never a vacuous pass.
        assert!(raw.calls > 0 && raw.input_other > 0 && raw.cache_read > 0 && raw.output > 0);
        assert_eq!(counts.usage_not_ingested(), 0);
        assert_eq!(reader, raw);
        assert_eq!(ledger, raw);
        assert_eq!(outcome.quarantined_redeliveries, 0);
    }
}
