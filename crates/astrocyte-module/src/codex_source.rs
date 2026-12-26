//! Codex CLI's on-disk session producer and ledger ingest mapping.
//!
//! Reads `~/.codex/sessions/**/rollout-*.jsonl` and, when present,
//! `~/.codex/archived_sessions/`, where Codex moves older rollouts unchanged.
//! A moved file is read again under its new path; every call's identity and
//! content come from the file alone, so the second read is an exact
//! redelivery, not a new event.

use std::collections::{BTreeMap, HashMap};
#[cfg(any(test, feature = "test-support"))]
use std::ffi::OsString;
#[cfg(test)]
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::ingest::{
    EventRecordRequest, MeasurementInput, StepDetail, CODEX_INPUT, CODEX_INPUT_BESIDE_WRITE,
};
use astrocyte_readers::sessions::codex::{
    independent_thread, is_codex_archive, parse_codex_file_with_stop, CodexCall, CodexDerived,
    CodexParseCounts, CodexResumePoint,
};
use astrocyte_readers::sessions::jsonl_resume::{PartLimit, PrefixCheck};

use crate::refresher::harness_drain::read_batches::{
    read_in_batches, retain_paths, with_cache, BatchReader, FilePart, ReadPass, RecentFirst,
    StagedFiles,
};
use crate::refresher::harness_drain::{DrainMode, ResumeCache};
use crate::refresher::SourceDrainError;
use crate::state::SharedState;

pub(crate) const CODEX_SOURCE_KEY: &str = "codex";
/// Raise this when the reader learns to take something from files that it has
/// already read to their end: each of them is then read once more. Without that,
/// what is new in this version is missing from every old chat.
const READER_VERSION: i64 = 1;

/// The session directories below the Codex home, in read order.
const SESSION_DIRECTORIES: [&str; 2] = ["sessions", "archived_sessions"];

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct CodexDrainOutcome {
    /// Neither session directory exists: no Codex lane.
    pub root_absent: bool,
    /// Rollout files found, per session directory.
    pub files_by_directory: BTreeMap<&'static str, usize>,
    pub files_read: usize,
    /// Files read from their previous byte offset; a subset of `files_read`.
    pub files_resumed: usize,
    /// Reader counts summed over every file this drain read.
    pub counts: CodexParseCounts,
    /// Complete lines that could not be read, per file, for every file that
    /// had any this drain. Distinct from an unterminated tail, which is
    /// never consumed and never counted.
    pub skipped_lines_by_file: BTreeMap<PathBuf, u64>,
    /// Calls the reader handed over this drain.
    pub calls_emitted: usize,
    pub rows_recorded: usize,
    pub exact_redeliveries: usize,
    pub quarantined_redeliveries: usize,
    /// Bytes fed to SHA-256 while reading rollouts: the deterministic
    /// steady-state cost counter, O(window + appended) per file.
    pub hashed_bytes: u64,
    pub decompressed_bytes: u64,
    archive_retries: Vec<String>,
    /// One reason per live rollout that could not be read. The other rollouts
    /// were still recorded, and the next drain tries these again.
    pub read_errors: Vec<String>,
}

#[derive(Debug, Clone)]
struct FailedArchive {
    stat: crate::refresher::harness_drain::FileStat,
    handled: bool,
}

#[derive(Debug, Default)]
struct CodexCache {
    /// Where each file's next read may resume, with the parse state its
    /// consumed bytes produced. Snapshots share turn counters; staged reads
    /// journal changed counters and restore them if the ledger write fails.
    /// Offsets and scheduling metadata publish only after that write commits.
    files: ResumeCache<Arc<CodexResumePoint>>,
    failed_archives: HashMap<PathBuf, FailedArchive>,
    recent_first: RecentFirst,
}

#[derive(Debug, Clone)]
enum CodexHome {
    Path(PathBuf),
    Unresolved(String),
}

/// A process-local incremental view over Codex's rollout files.
pub(crate) struct CodexSource {
    home: CodexHome,
    cache: Mutex<CodexCache>,
    pub(crate) pass: ReadPass<CodexDrainOutcome>,
}

impl CodexSource {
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
        let root = match crate::harness_paths::codex(env) {
            Ok(path) => CodexHome::Path(path),
            Err(error) => CodexHome::Unresolved(error.to_string()),
        };
        Self {
            home: root,
            cache: Mutex::new(CodexCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// HOME-only fixture layout keeps existing drain/health tests independent of
    /// process variables. Production discovery uses `from_env` instead.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn from_home(home: Option<OsString>) -> Self {
        let home = match home {
            Some(home) if Path::new(&home).is_absolute() => {
                CodexHome::Path(PathBuf::from(home).join(".codex"))
            }
            Some(home) => CodexHome::Unresolved(format!(
                "HOME is relative ({home:?}); refusing to resolve the Codex home"
            )),
            None => {
                CodexHome::Unresolved("HOME is unset; cannot resolve the Codex home".to_string())
            }
        };
        Self {
            home,
            cache: Mutex::new(CodexCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// A source over `codex_home` (the directory holding `sessions/`).
    #[cfg(test)]
    pub(crate) fn at(codex_home: impl Into<PathBuf>) -> Self {
        Self {
            home: CodexHome::Path(codex_home.into()),
            cache: Mutex::new(CodexCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// Read every rollout from where the last drain stopped and commit the
    /// calls read. A rollout that cannot be read keeps its old resume point and
    /// does not hold back the others. Setting `stop` abandons the drain between
    /// files or between events and returns `SourceDrainError::Stopped`; only
    /// the batch it hits is rolled back.
    pub(crate) fn drain(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<CodexDrainOutcome, SourceDrainError> {
        self.drain_in_lane(state, recorded_at_ms, stop, DrainMode::Full)
    }

    fn drain_in_lane(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
        mode: DrainMode,
    ) -> Result<CodexDrainOutcome, SourceDrainError> {
        if mode.is_full() {
            self.pass.begin_drain();
        }
        let home = match &self.home {
            CodexHome::Path(home) => home,
            CodexHome::Unresolved(reason) => {
                mode.ensure_runtime(state, CODEX_SOURCE_KEY)?;
                return Err(reason.clone().into());
            }
        };

        let mut present = Vec::new();
        for directory in SESSION_DIRECTORIES {
            let root = home.join(directory);
            if !mode.is_full() {
                present.push((directory, root));
                continue;
            }
            match astrocyte_readers::read_io::metadata(&root) {
                Ok(_) => present.push((directory, root)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    mode.ensure_runtime(state, CODEX_SOURCE_KEY)?;
                    return Err(
                        format!("inspect Codex session root {}: {error}", root.display()).into(),
                    );
                }
            }
        }
        if present.is_empty() {
            let paths = SESSION_DIRECTORIES
                .iter()
                .map(|directory| home.join(directory).display().to_string())
                .collect::<Vec<_>>()
                .join(",");
            crate::refresher::harness_drain::record_source_discovery(
                state,
                CODEX_SOURCE_KEY,
                &paths,
                false,
            );
            mode.remove_runtime(state, CODEX_SOURCE_KEY)?;
            *self
                .cache
                .lock()
                .map_err(|_| "Codex cache lock poisoned".to_owned())? = CodexCache::default();
            self.pass.reset();
            return Ok(CodexDrainOutcome {
                root_absent: true,
                ..CodexDrainOutcome::default()
            });
        }
        if mode.is_full() {
            let paths = present
                .iter()
                .map(|(_, root)| root.display().to_string())
                .collect::<Vec<_>>()
                .join(",");
            crate::refresher::harness_drain::record_source_discovery(
                state,
                CODEX_SOURCE_KEY,
                &paths,
                true,
            );
            mode.ensure_runtime(state, CODEX_SOURCE_KEY)?;
        }
        let mut files_by_directory = BTreeMap::new();
        let mut outcome = with_cache(&self.cache, "Codex", |cache| {
            let mut files = mode
                .files(&cache.files.windows, recorded_at_ms, || {
                    let mut files = Vec::new();
                    for (directory, root) in &present {
                        let found = jsonl_files(root).map_err(|error| {
                            std::io::Error::new(
                                error.kind(),
                                format!("read Codex session root {}: {error}", root.display()),
                            )
                        })?;
                        files_by_directory.insert(*directory, found.len());
                        files.extend(found);
                    }
                    Ok(files)
                })
                .map_err(|error| error.to_string())?;
            if mode.is_full() {
                cache.files.history.retain_unread(
                    state,
                    CODEX_SOURCE_KEY,
                    READER_VERSION,
                    recorded_at_ms,
                    &mut files,
                    &[],
                    stop,
                )?;
                let live = home.join(SESSION_DIRECTORIES[0]);
                files = cache.recent_first.order(
                    state,
                    CODEX_SOURCE_KEY,
                    files,
                    // An archived or compressed rollout has ended, and is only
                    // read earlier together with its live twin.
                    |path| {
                        (path.starts_with(&live) && !is_codex_archive(path))
                            .then(|| independent_thread(path))
                            .flatten()
                    },
                    thread_in_name,
                )?;
            }
            let mut reader = CodexFiles {
                state,
                cache,
                recorded_at_ms,
                stop,
                mode,
            };
            read_in_batches(&mut reader, self.pass.lane(mode), &files, stop)
        })?;
        outcome.files_by_directory = files_by_directory;
        Ok(outcome)
    }
}

struct CodexFiles<'a> {
    state: &'a SharedState,
    cache: &'a mut CodexCache,
    recorded_at_ms: i64,
    stop: &'a AtomicBool,
    mode: DrainMode,
}

#[derive(Default)]
struct CodexBatch {
    files: StagedFiles<Arc<CodexResumePoint>>,
    failed_archives: Vec<(PathBuf, FailedArchive)>,
    requests: Vec<EventRecordRequest>,
    set_aside: Vec<crate::refresher::SetAsideRecord>,
    /// Turn counters changed by this batch's files, until its write commits.
    transactions: Vec<astrocyte_readers::sessions::claudecode::ReadTransaction>,
}

impl BatchReader for CodexFiles<'_> {
    type Batch = CodexBatch;
    type Outcome = CodexDrainOutcome;
    type Written = ();

    fn never_read(&self, path: &Path) -> bool {
        self.cache.files.windows.get(path).is_none()
            && !self.cache.failed_archives.contains_key(path)
    }

    fn read_file(
        &mut self,
        path: &Path,
        part: PartLimit,
        batch: &mut CodexBatch,
        outcome: &mut CodexDrainOutcome,
    ) -> Result<FilePart, SourceDrainError> {
        let (mode, now) = (self.mode, self.recorded_at_ms);
        let archive = is_codex_archive(path);
        if archive && !mode.is_full() {
            return Ok(FilePart::Finished);
        }
        let stat = match crate::refresher::harness_drain::FileStat::read_in_lane(path, mode) {
            Ok(stat) => stat,
            Err(error) if archive => {
                batch.files.checkpoints.insert(path.to_path_buf(), None);
                outcome
                    .archive_retries
                    .push(format!("inspect Codex archive {}: {error}", path.display()));
                batch.files.paths.push(path.to_path_buf());
                return Ok(FilePart::Finished);
            }
            Err(error) => {
                batch.files.checkpoints.insert(path.to_path_buf(), None);
                outcome
                    .read_errors
                    .push(format!("stat Codex session {}: {error}", path.display()));
                return Ok(FilePart::Finished);
            }
        };
        let window = self.cache.files.windows.get(path);
        if !mode.is_full() && self.cache.files.skipped_by_fast_lane(path, &stat, now) {
            return Ok(FilePart::Finished);
        }
        let previous = self.cache.files.resume.get(path);
        let previous_failure = self
            .cache
            .failed_archives
            .get(path)
            .filter(|failure| stat.same_file_and_size(&failure.stat));
        if previous_failure.is_some_and(|failure| failure.handled) {
            return Ok(FilePart::Finished);
        }
        let deferred = window.is_some_and(|window| {
            (archive && window.defer_archive(&stat))
                || (previous.is_some() && window.defer(path, &stat, now))
        });
        if deferred {
            return Ok(FilePart::Finished);
        }
        let previous_offset = previous.map(|point| point.offset());
        let (parse, transaction) = parse_codex_file_with_stop(
            path,
            previous.map(|point| CodexResumePoint::clone(point)),
            PrefixCheck::Window,
            self.stop,
            part,
        );
        if let Some(reason) = parse.io_error {
            transaction.rollback();
            batch.files.checkpoints.insert(path.to_path_buf(), None);
            if self.stop.load(Ordering::Relaxed) {
                return Err(SourceDrainError::Stopped);
            }
            if archive {
                // A truncated frame may still be growing. Retry after the
                // first failure; if the same file still fails at the same
                // size, keep evidence and stop retrying until it changes.
                let handled = previous_failure.is_some();
                if handled {
                    batch.set_aside.push(crate::refresher::SetAsideRecord {
                        locator: format!("{path:?}:archive"),
                        reason,
                        spending_missing: true,
                    });
                } else {
                    outcome
                        .archive_retries
                        .push(format!("read Codex archive {}: {reason}", path.display()));
                }
                batch.files.paths.push(path.to_path_buf());
                batch
                    .failed_archives
                    .push((path.to_path_buf(), FailedArchive { stat, handled }));
                return Ok(FilePart::Finished);
            }
            // The old resume point stands.
            outcome.read_errors.push(format!(
                "read Codex session file {}: {reason}",
                path.display()
            ));
            return Ok(FilePart::Finished);
        }
        batch.transactions.push(transaction);
        batch.files.paths.push(path.to_path_buf());
        let next = &mut batch.files.next;
        let offset = parse.resume.as_ref().map(CodexResumePoint::offset);
        let unresolved = parse.set_aside.iter().any(|entry| entry.spending_missing);
        let open = parse
            .resume
            .as_ref()
            .is_some_and(CodexResumePoint::awaits_usage);
        next.windows.insert(
            path.to_path_buf(),
            crate::refresher::harness_drain::WindowSchedule::after_read(
                window,
                stat.clone(),
                now,
                parse.resumed && offset == previous_offset,
                archive || offset == Some(stat.len),
            ),
        );
        batch
            .set_aside
            .extend(
                parse
                    .set_aside
                    .into_iter()
                    .map(|entry| crate::refresher::SetAsideRecord {
                        locator: format!("{path:?}:line:{}", entry.line),
                        reason: entry.reason,
                        spending_missing: entry.spending_missing,
                    }),
            );
        if parse.more {
            next.unfinished.insert(path.to_path_buf());
        } else {
            outcome.files_read += 1;
            outcome.files_resumed += usize::from(parse.resumed);
        }
        outcome.hashed_bytes += parse.hashed_bytes;
        outcome.decompressed_bytes += parse.decompressed_bytes;
        outcome.counts.add(&parse.counts);
        if parse.counts.skipped_lines > 0 {
            *outcome
                .skipped_lines_by_file
                .entry(path.to_path_buf())
                .or_default() += parse.counts.skipped_lines;
        }
        outcome.calls_emitted += parse.calls.len();
        if let Some(point) = parse.resume {
            next.resume.insert(path.to_path_buf(), Arc::new(point));
        }
        for call in parse.calls {
            let locator = format!("{path:?}:line:{}", call.source_line);
            match call
                .set_aside_reason
                .clone()
                .map_or_else(|| map_call(call), Err)
            {
                Ok(request) => batch.requests.push(request),
                Err(reason) => batch.set_aside.push(crate::refresher::SetAsideRecord {
                    locator,
                    reason,
                    spending_missing: true,
                }),
            }
        }
        batch.files.note_checkpoint(
            &self.cache.files,
            path,
            parse.resumed,
            unresolved,
            !parse.more && !open,
        );
        Ok(FilePart::of(parse.more))
    }

    fn records(batch: &CodexBatch) -> usize {
        batch.requests.len() + batch.set_aside.len()
    }

    fn write(
        &mut self,
        batch: &mut CodexBatch,
        outcome: &mut CodexDrainOutcome,
        more_to_read: bool,
    ) -> Result<(), SourceDrainError> {
        record_requests(
            self.state,
            &batch.requests,
            &batch.set_aside,
            self.recorded_at_ms,
            outcome,
            &|| self.stop.load(Ordering::Relaxed),
            self.mode,
            more_to_read,
            super::harness_drain::file_history::SaveFiles {
                history: &mut self.cache.files.history,
                changes: &batch.files.checkpoints,
                now: self.recorded_at_ms,
            },
        )
    }

    fn adopt(&mut self, batch: CodexBatch, (): ()) {
        for transaction in batch.transactions.into_iter().rev() {
            transaction.commit();
        }
        for path in &batch.files.paths {
            self.cache.failed_archives.remove(path);
        }
        self.cache.failed_archives.extend(batch.failed_archives);
        self.cache.files.adopt(batch.files, self.mode);
    }

    fn roll_back(&mut self, batch: CodexBatch) {
        for transaction in batch.transactions.into_iter().rev() {
            transaction.rollback();
        }
    }

    fn complete(&mut self, files: &[PathBuf]) {
        if self.mode.is_full() {
            self.cache.recent_first.finish();
            let files = files.iter().collect();
            self.cache.files.retain_files(&files);
            retain_paths(&mut self.cache.failed_archives, &files);
        }
    }
}

impl crate::refresher::harness_drain::HarnessSource for CodexSource {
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
        CODEX_SOURCE_KEY
    }

    fn flush_history(&self, state: &SharedState) -> Result<(), String> {
        self.cache
            .lock()
            .map_err(|_| "codex cache lock poisoned".to_owned())?
            .files
            .history
            .flush(state, CODEX_SOURCE_KEY)
    }

    fn drain_for_health(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        let outcome = self.drain(state, recorded_at_ms, stop)?;
        let mut problems: Vec<_> =
            crate::refresher::harness_drain::read_error_reason(&outcome.read_errors)
                .into_iter()
                .chain(outcome.archive_retries)
                .collect();
        problems.extend(crate::refresher::harness_drain::health_reason(
            "Codex",
            outcome.quarantined_redeliveries,
            outcome.counts.usage_not_ingested(),
        ));
        Ok((!problems.is_empty()).then(|| problems.join("; ")))
    }
}

/// The thread id at the end of `rollout-<time>-<thread id>.jsonl`, also of an
/// archived one.
fn thread_in_name(path: &Path) -> Option<String> {
    let name = path.file_name()?.to_str()?;
    let stem = name
        .strip_suffix(".zst")
        .unwrap_or(name)
        .strip_suffix(".jsonl")?;
    let id = stem.get(stem.len().checked_sub(36)?..)?;
    Some(id.to_owned())
}

/// Sorted JSONL files, without following symlinks.
fn jsonl_files(root: &Path) -> std::io::Result<Vec<PathBuf>> {
    crate::refresher::harness_drain::files_below(root, &|path| {
        path.extension()
            .is_some_and(|extension| extension == "jsonl")
            || is_codex_archive(path)
    })
}

fn derived_measurement(
    role: &str,
    source: &str,
    derived: CodexDerived,
) -> Result<Option<MeasurementInput>, String> {
    use astrocyte_readers::sessions::roles::DerivedRole;
    let derived = match derived {
        CodexDerived::Absent => DerivedRole::Absent,
        CodexDerived::Measured(quantity) => DerivedRole::Measured(quantity),
        CodexDerived::Conflicted => DerivedRole::Conflicted,
        CodexDerived::Underivable => DerivedRole::Underivable,
    };
    crate::refresher::harness_drain::derived_measurement(role, source, derived)
        .map_err(|error| format!("Codex {error}"))
}

fn measurement(
    role: &str,
    source: &str,
    quantity: Option<u64>,
) -> Result<MeasurementInput, String> {
    crate::refresher::harness_drain::measurement(role, source, quantity)
        .map_err(|error| format!("Codex {error}"))
}

fn map_call(call: CodexCall) -> Result<EventRecordRequest, String> {
    let usage = call.usage;
    let mut measurements = Vec::with_capacity(5);
    // Without a cache write, or where the input can't be known, the source stays
    // the one that such calls have always been recorded with.
    let subtracted = match usage.input {
        CodexDerived::Measured(_) | CodexDerived::Conflicted
            if usage.cache_write.is_some_and(|write| write > 0) =>
        {
            CODEX_INPUT_BESIDE_WRITE
        }
        _ => CODEX_INPUT,
    };
    measurements.extend(derived_measurement(
        "input",
        &format!("last_token_usage.{subtracted}"),
        usage.input,
    )?);
    for (role, source, quantity) in [
        (
            "cache_read",
            "last_token_usage.cached_input_tokens",
            usage.cache_read,
        ),
        (
            "cache_write",
            "last_token_usage.cache_write_input_tokens",
            usage.cache_write,
        ),
    ] {
        if let Some(quantity) = quantity {
            measurements.push(measurement(role, source, Some(quantity))?);
        }
    }
    measurements.extend(derived_measurement(
        "output",
        "last_token_usage.output_tokens-reasoning_output_tokens",
        usage.output,
    )?);
    if let Some(reasoning) = usage.reasoning {
        measurements.push(measurement(
            "reasoning",
            "last_token_usage.reasoning_output_tokens",
            Some(reasoning),
        )?);
    }

    if call.supplementary {
        for measurement in &mut measurements {
            measurement.source = measurement.source.replace("last_token_usage", "usage");
        }
    }
    Ok(EventRecordRequest {
        producer: CODEX_SOURCE_KEY.to_string(),
        // The conversation id. Measured stable across a resume (Codex appends
        // to the same rollout) and shared by a subagent fork, which carries
        // its parent's `session_id`, so a replayed response that escaped the
        // reader's replay check lands on the parent's identity.
        producer_lineage: Some(call.session_id.clone()),
        producer_ref: call.producer_ref,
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
        // A `token_count` is written only for a completed response; Codex
        // records no per-response status.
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
        // No rollout record says how Codex authenticated (ChatGPT sign-in or
        // API key); `rate_limits.plan_type` names a plan tier on some
        // records and is not read as a statement of who paid.
        charge_basis: ChargeBasis::Unknown,
        measurements,
        // The context window is kept beside the event for cache diagnostics;
        // it is not part of the event, so decoding it changes no ledger row.
        // A window too large for SQLite's integer is not kept.
        step_detail: StepDetail {
            finish: None,
            context_limit: call
                .context_limit
                .and_then(|limit| i64::try_from(limit).ok()),
            message_id: None,
            requested_mode: call.requested_mode,
            ..Default::default()
        },
    })
}

/// Commit good records, evidence and progress together; a stop rolls back all three.
#[allow(clippy::too_many_arguments)]
fn record_requests(
    state: &SharedState,
    requests: &[EventRecordRequest],
    set_aside: &[crate::refresher::SetAsideRecord],
    recorded_at_ms: i64,
    outcome: &mut CodexDrainOutcome,
    stop_requested: &dyn Fn() -> bool,
    mode: DrainMode,
    more_to_read: bool,
    files: super::harness_drain::file_history::SaveFiles<'_>,
) -> Result<(), SourceDrainError> {
    if !files.has_work() && !mode.has_work(requests.len(), set_aside.len()) {
        return Ok(());
    }
    use crate::refresher::harness_drain::{
        progress_mark, record_events_in_tx, record_set_aside_in_tx, Coverage, RecordTally,
    };
    let mut stopped = false;
    let committed = mode.write_files(state, CODEX_SOURCE_KEY, Some(files), |tx| {
        if requests.is_empty() && stop_requested() {
            stopped = true;
            return Err("Codex ingest stopped".into());
        }
        let newly_seen = record_set_aside_in_tx(tx, CODEX_SOURCE_KEY, set_aside, recorded_at_ms)?;
        let dispositions = record_events_in_tx(
            state,
            tx,
            "Codex",
            requests,
            // A fork's copies keep the parent's conversation id and references,
            // so they already share one identity.
            None,
            recorded_at_ms,
            stop_requested,
            &mut stopped,
        )?;
        let mark = mode.is_full().then(|| {
            let unreadable =
                !(outcome.archive_retries.is_empty() && outcome.read_errors.is_empty());
            let coverage = Coverage::of(more_to_read, unreadable);
            progress_mark(CODEX_SOURCE_KEY, "Codex", recorded_at_ms, coverage)
        });
        Ok(((dispositions, newly_seen), mark))
    });
    let (dispositions, newly_seen) = match committed {
        Ok(committed) => committed,
        Err(_) if stopped => return Err(SourceDrainError::Stopped),
        Err(reason) => return Err(SourceDrainError::Failed(reason)),
    };
    let tally = RecordTally::from_dispositions(dispositions);
    crate::refresher::harness_drain::note_committed(
        state,
        CODEX_SOURCE_KEY,
        recorded_at_ms,
        &newly_seen,
        tally.recorded,
    );
    outcome.rows_recorded += tally.recorded;
    outcome.exact_redeliveries += tally.exact_redeliveries;
    outcome.quarantined_redeliveries += tally.quarantined_redeliveries;
    Ok(())
}

// Test fixtures use fixed prefix windows, small line counts and nonnegative ledger totals.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::refresher::run_iteration_with_codex;
    use crate::state::test_state;
    use astrocyte_readers::sessions::codex::CODEX_PREFIX_WINDOW_BYTES;
    use astrocyte_readers::sessions::codex::{parse_codex_file_resumable, CodexPrefixCheck};
    use std::collections::BTreeSet;
    use tempfile::TempDir;

    static NEVER_STOP: AtomicBool = AtomicBool::new(false);

    fn raw_zstd(text: &str) -> Vec<u8> {
        // A standards-compliant frame of raw blocks keeps fixtures independent
        // of a platform C compressor or an installed zstd executable.
        let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, 0, 0];
        let chunks: Vec<_> = text.as_bytes().chunks(1024).collect();
        for (index, chunk) in chunks.iter().enumerate() {
            let header =
                (u32::try_from(chunk.len()).unwrap() << 3) | u32::from(index + 1 == chunks.len());
            frame.extend_from_slice(&header.to_le_bytes()[..3]);
            frame.extend_from_slice(chunk);
        }
        frame
    }

    fn write_archive(root: &Path, name: &str, text: &str) -> PathBuf {
        let path = root.join("sessions").join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, raw_zstd(text)).unwrap();
        path
    }

    #[test]
    fn damaged_archive_does_not_hold_back_healthy_codex_rollouts() {
        let temp = TempDir::new().unwrap();
        let broken = write_archive(temp.path(), "a-broken.jsonl.zst", &parent_rollout());
        let mut bytes = fs::read(&broken).unwrap();
        bytes.pop().unwrap();
        fs::write(&broken, bytes).unwrap();
        write_archive(
            temp.path(),
            "b-archive.jsonl.zst",
            &parent_rollout()
                .replace(THREAD, "archive-thread")
                .replace(TURN, "archive-turn"),
        );
        write_file(
            temp.path(),
            "archived_sessions/c-plain.jsonl",
            &parent_rollout()
                .replace(THREAD, "plain-thread")
                .replace(TURN, "plain-turn"),
        );
        let state = test_state();
        let source = CodexSource::at(temp.path());
        run_iteration_with_codex(&state, &[], &source, &NEVER_STOP);
        assert_eq!(
            event_refs(&state),
            BTreeSet::from([
                "archive-turn:1".into(),
                "archive-turn:2".into(),
                "plain-turn:1".into(),
                "plain-turn:2".into()
            ]),
            "a damaged archive must not abort the pass or commit its partial calls"
        );
        assert!(state
            .producer_degraded_reason("codex")
            .unwrap()
            .contains("a-broken.jsonl.zst"));
        assert_eq!(
            count(
                &state,
                "SELECT count(*) FROM set_aside_record WHERE source_key='codex'"
            ),
            0
        );
        run_iteration_with_codex(&state, &[], &source, &NEVER_STOP);
        crate::refresher::harness_drain::assert_set_aside(&state, "codex", 1);
        assert!(state.producer_degraded_reason("codex").is_none());
        fs::write(&broken, raw_zstd(&parent_rollout())).unwrap();
        run_iteration_with_codex(&state, &[], &source, &NEVER_STOP);
        assert_eq!(event_refs(&state).len(), 6);
        assert!(state.producer_degraded_reason("codex").is_none());
    }

    #[test]
    fn archive_discovery_preserves_plain_twin_identity_and_measurements() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), "sessions/a.jsonl", &parent_rollout());
        let state = test_state();
        let source = CodexSource::at(temp.path());
        assert_eq!(drain(&source, &state, 100).rows_recorded, 2);
        let expected = quantities(&state, &format!("{TURN}:1"));
        write_archive(temp.path(), "a.jsonl.zst", &parent_rollout());
        let outcome = drain(&source, &state, 101);
        assert_eq!(outcome.files_by_directory["sessions"], 2);
        assert_eq!(
            outcome.decompressed_bytes,
            u64::try_from(parent_rollout().len()).unwrap()
        );
        assert_eq!(outcome.exact_redeliveries, 2);
        assert_eq!(outcome.rows_recorded, 0);
        assert_eq!(outcome.quarantined_redeliveries, 0);
        assert_eq!(event_refs(&state).len(), 2);
        assert_eq!(quantities(&state, &format!("{TURN}:1")), expected);
    }

    #[test]
    fn archive_steady_tick_skips_decode_until_it_changes() {
        let temp = TempDir::new().unwrap();
        let path = write_archive(temp.path(), "a.jsonl.zst", &parent_rollout());
        let state = test_state();
        let source = CodexSource::at(temp.path());
        let start = 1;
        assert!(drain(&source, &state, start).decompressed_bytes > 0);
        for now in [start + 1, start + 301_000, start + 3_601_000] {
            let outcome = drain(&source, &state, now);
            assert_eq!(outcome.decompressed_bytes, 0, "tick {now}");
            assert_eq!(outcome.files_read, 0);
            assert_eq!(
                count(
                    &state,
                    "SELECT last_success_ms FROM source_runtime WHERE source_key='codex'"
                ),
                now
            );
        }
        append(&path, "broken");
        assert_eq!(
            drain(&source, &state, start + 3_601_001)
                .archive_retries
                .len(),
            1
        );
        fs::write(&path, raw_zstd(&parent_rollout())).unwrap();
        assert!(drain(&source, &state, start + 3_601_002).decompressed_bytes > 0);
        let replacement = write_archive(temp.path(), "replacement.tmp", &parent_rollout());
        fs::remove_file(&path).unwrap();
        fs::rename(replacement, &path).unwrap();
        assert!(drain(&source, &state, start + 3_601_003).decompressed_bytes > 0);
        assert_eq!(
            drain(&source, &state, start + 3_601_004).decompressed_bytes,
            0
        );
        assert_eq!(
            drain(&source, &state, start + 3_601_003 + 86_400_000).decompressed_bytes,
            0
        );
        crate::refresher::harness_drain::HarnessSource::flush_history(&source, &state).unwrap();
        astrocyte_readers::read_io::reset_counts();
        let restarted = CodexSource::at(temp.path());
        assert_eq!(
            drain(&restarted, &state, start + 3_601_004 + 86_400_000).decompressed_bytes,
            0
        );
        assert_eq!(astrocyte_readers::read_io::counts().file_opens, 0);
        assert_eq!(event_refs(&state).len(), 2);
    }

    #[test]
    fn archive_corruption_holds_success_once_then_sets_aside_unchanged_damage() {
        let temp = TempDir::new().unwrap();
        fs::create_dir_all(temp.path().join("sessions")).unwrap();
        let source = CodexSource::at(temp.path());
        let state = test_state();
        drain(&source, &state, 100);
        let good = raw_zstd(&parent_rollout());
        let mut checksum = good.clone();
        checksum[4] |= 4;
        checksum.extend_from_slice(&[0; 4]);
        let mut trailing = good.clone();
        trailing.extend_from_slice(b"garbage");
        let mut previous_success = 100;
        for bytes in [
            &good[..good.len() - 1],
            checksum.as_slice(),
            trailing.as_slice(),
        ] {
            let path = temp.path().join("sessions/a.jsonl.zst");
            fs::write(&path, bytes).unwrap();
            // A first failure may be an archive still being written; a second
            // failure on the same file at the same size leaves coverage evidence
            // instead of holding Codex health back indefinitely. Neither pass
            // may record usage from a partially decoded archive.
            assert_eq!(
                drain(&source, &state, previous_success + 1)
                    .archive_retries
                    .len(),
                1
            );
            assert!(event_refs(&state).is_empty());
            assert_eq!(
                count(
                    &state,
                    "SELECT last_success_ms FROM source_runtime WHERE source_key='codex'"
                ),
                previous_success
            );
            assert!(source.cache.lock().unwrap().files.windows.is_empty());
            assert!(drain(&source, &state, previous_success + 2)
                .archive_retries
                .is_empty());
            assert!(event_refs(&state).is_empty());
            crate::refresher::harness_drain::assert_set_aside(&state, "codex", 1);
            previous_success += 2;
            assert_eq!(
                count(
                    &state,
                    "SELECT last_success_ms FROM source_runtime WHERE source_key='codex'"
                ),
                previous_success
            );
        }
        write_archive(temp.path(), "a.jsonl.zst", &parent_rollout());
        assert_eq!(drain(&source, &state, 300).rows_recorded, 2);
    }

    #[test]
    fn archive_conflicting_full_identities_reach_quarantine() {
        let temp = TempDir::new().unwrap();
        write_archive(temp.path(), "a.jsonl.zst", &parent_rollout());
        let state = test_state();
        let source = CodexSource::at(temp.path());
        drain(&source, &state, 100);
        let before = quantities(&state, &format!("{TURN}:1"));
        write_archive(
            temp.path(),
            "b.jsonl.zst",
            &parent_rollout().replace("\"cached_input_tokens\":60", "\"cached_input_tokens\":59"),
        );
        let outcome = drain(&source, &state, 200);
        assert_eq!(outcome.quarantined_redeliveries, 1);
        assert_eq!(count(&state, "SELECT COUNT(*) FROM rejected_delivery"), 1);
        assert_eq!(outcome.rows_recorded, 0);
        assert_eq!(quantities(&state, &format!("{TURN}:1")), before);
        assert_eq!(event_refs(&state).len(), 2);
    }

    #[test]
    fn active_archive_without_usage_commits_visible_coverage_not_zero_usage() {
        let temp = TempDir::new().unwrap();
        write_archive(
            temp.path(),
            "active.jsonl.zst",
            "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\"}}\n",
        );
        let state = test_state();
        let outcome = drain(&CodexSource::at(temp.path()), &state, 100);
        assert_eq!(outcome.rows_recorded, 0);
        assert!(event_refs(&state).is_empty());
        crate::refresher::harness_drain::assert_set_aside(&state, "codex", 1);
        assert_eq!(
            count(
                &state,
                "SELECT last_success_ms FROM source_runtime WHERE source_key='codex'"
            ),
            100
        );
    }

    /// Codex compresses many old sessions at once, and some never made a call.
    /// Lines that can't be read count in an archive as in a live file.
    #[test]
    fn archived_sessions_without_usage_do_not_count_as_unread() {
        let temp = TempDir::new().unwrap();
        for index in 0..12 {
            write_archive(
                temp.path(),
                &format!("idle-{index}.jsonl.zst"),
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\"}}\n",
            );
        }
        let state = test_state();
        let source = CodexSource::at(temp.path());
        drain(&source, &state, 100);
        crate::refresher::harness_drain::assert_set_aside(&state, "codex", 12);
        assert_eq!(state.set_aside_watch().degraded_reason(100), None);

        write_archive(temp.path(), "broken.jsonl.zst", &"not json\n".repeat(12));
        drain(&source, &state, 200);
        assert!(state
            .set_aside_watch()
            .degraded_reason(200)
            .unwrap()
            .starts_with("Codex: 12 of 12 new records"));
    }

    fn request_usage(id: &str, counters: [u64; 5]) -> String {
        format!("{{\"type\":\"token_usage_record\",\"ordinal\":9,\"payload\":{{\"thread_id\":\"{THREAD}\",\"turn_id\":\"{TURN}\",\"response_id\":\"{id}\",\"usage\":{}}}}}\n", block(counters))
    }

    #[test]
    fn compaction_settlement_uses_supplementary_keys_without_shifting_native_positions() {
        let temp = TempDir::new().unwrap();
        let first = [100, 60, 0, 30, 12];
        let path = write_file(
            temp.path(),
            "sessions/a.jsonl",
            &(session_meta(THREAD, None)
                + &turn(1, TURN)
                + &token_count(3, first, first)
                + &request_usage("compact", [400, 300, 0, 20, 5])),
        );
        let source = CodexSource::at(temp.path());
        let state = test_state();
        drain(&source, &state, 100);
        assert_eq!(event_refs(&state), BTreeSet::from([format!("{TURN}:1")]));
        append(&path, "{\"type\":\"compacted\",\"payload\":{}}\n");
        append(
            &path,
            &token_count(10, [150, 70, 0, 35, 12], [50, 10, 0, 5, 0]),
        );
        drain(&source, &state, 200);
        let supplemental = format!("{THREAD}:request:response:compact");
        assert_eq!(
            event_refs(&state),
            BTreeSet::from([
                format!("{TURN}:1"),
                format!("{TURN}:2"),
                supplemental.clone()
            ])
        );
        assert_eq!(quantities(&state, &supplemental)["input"], Some(100));
        assert_eq!(quantities(&state, &supplemental)["output"], Some(15));
        assert_eq!(quantities(&state, &format!("{TURN}:2"))["input"], Some(40));
        forget_file_history(&state);
        let full = drain(&CodexSource::at(temp.path()), &state, 300);
        assert_eq!(full.exact_redeliveries, 3);
        assert_eq!(full.quarantined_redeliveries, 0);
    }

    /// Earlier versions stored the input beside a cache write without a quantity.
    /// A start reads the same calls again, and they are still the same calls.
    #[test]
    fn codex_calls_recorded_without_their_input_stay_the_same_calls() {
        let temp = TempDir::new().unwrap();
        let known = [100, 40, 60, 30, 12];
        let path = write_file(
            temp.path(),
            "sessions/a.jsonl",
            &(session_meta(THREAD, None)
                + &turn(1, TURN)
                + &token_count(3, known, known)
                // More cached and written than there is input, and more cached.
                + &token_count(4, [200, 100, 110, 60, 24], [100, 60, 50, 30, 12])
                + &token_count(5, [300, 201, 111, 90, 36], [100, 101, 1, 30, 12])
                + &request_usage("compact", [400, 300, 20, 20, 5])
                + "{\"type\":\"compacted\",\"payload\":{}}\n"
                + &token_count(10, [350, 211, 111, 95, 36], [50, 10, 0, 5, 0])),
        );
        let present: Vec<_> = parse_codex_file_resumable(&path, None, CodexPrefixCheck::Full)
            .calls
            .into_iter()
            .map(|call| map_call(call).unwrap())
            .collect();
        for request in &present {
            assert_eq!(request.producer, "codex");
            assert_eq!(request.producer_lineage.as_deref(), Some(THREAD));
            assert_eq!(request.session.as_deref(), Some(THREAD));
            assert_eq!(request.project_root.as_deref(), Some("/work/project"));
            assert_eq!(request.provider.as_deref(), Some("openai"));
            assert_eq!(request.model.as_deref(), Some("gpt-5.6-sol"));
            assert_eq!(request.plan_credit, None);
            assert_eq!(request.charge_basis, ChargeBasis::Unknown);
            assert_eq!(request.step_detail, StepDetail::default());
        }
        assert_eq!(present[0].producer_ref, format!("{TURN}:1"));
        assert_eq!(
            present[0].measurements,
            [
                (
                    "input",
                    "input_tokens-cached_input_tokens-cache_write_input_tokens",
                    0
                ),
                ("cache_read", "cached_input_tokens", 40),
                ("cache_write", "cache_write_input_tokens", 60),
                ("output", "output_tokens-reasoning_output_tokens", 18),
                ("reasoning", "reasoning_output_tokens", 12),
            ]
            .map(
                |(role, source, quantity)| astrocyte_core::ingest::MeasurementInput {
                    role: role.into(),
                    unit: "token".into(),
                    kind: "billed".into(),
                    source: format!("last_token_usage.{source}"),
                    quantity_units: Some(quantity),
                    quantity_exponent: Some(0),
                }
            )
        );
        let input = |request: &EventRecordRequest| {
            let input = request.measurements.iter().find(|m| m.role == "input");
            let input = input.unwrap();
            (input.source.clone(), input.quantity_units)
        };
        let beside = |block: &str, end: &str| format!("{block}.{CODEX_INPUT_BESIDE_WRITE}{end}");
        let mut inputs: Vec<_> = present.iter().map(input).collect();
        inputs.sort();
        assert_eq!(
            inputs,
            [
                (format!("last_token_usage.{CODEX_INPUT}"), Some(40)),
                (beside("last_token_usage", ""), Some(0)),
                (beside("last_token_usage", ":conflicted"), None),
                (beside("last_token_usage", ":conflicted"), None),
                (beside("usage", ""), Some(80)),
            ]
        );

        let earlier: Vec<_> = present
            .into_iter()
            .map(|mut request| {
                let read = request.measurements.iter().find(|m| m.role == "cache_read");
                let too_much_cached = read.unwrap().quantity_units == Some(101);
                let input = request.measurements.iter_mut().find(|m| m.role == "input");
                let input = input.unwrap();
                if let Some((block, _)) = input.source.split_once(&beside("", "")) {
                    let end = if too_much_cached {
                        "conflicted"
                    } else {
                        "underivable"
                    };
                    input.source = format!("{block}.{CODEX_INPUT}:{end}");
                    input.quantity_units = None;
                    input.quantity_exponent = None;
                }
                request
            })
            .collect();
        crate::refresher::harness_drain::assert_recorded_calls_stay(
            &CodexSource::at(temp.path()),
            &earlier,
        );
    }

    #[test]
    fn confirmed_requests_are_not_added_to_native_usage_in_either_order() {
        for request_first in [true, false] {
            let temp = TempDir::new().unwrap();
            let usage = [100, 60, 0, 30, 12];
            let request = request_usage("confirmed", usage);
            let native = token_count(3, usage, usage);
            let pair = if request_first {
                request + &native
            } else {
                native + &request
            };
            write_file(
                temp.path(),
                "sessions/a.jsonl",
                &(session_meta(THREAD, None)
                    + &turn(1, TURN)
                    + &pair
                    + "{\"type\":\"event_msg\",\"payload\":{\"type\":\"task_complete\"}}\n"),
            );
            let state = test_state();
            drain(&CodexSource::at(temp.path()), &state, 100);
            assert_eq!(event_refs(&state), BTreeSet::from([format!("{TURN}:1")]));
            assert_eq!(
                quantities(&state, &format!("{TURN}:1"))["cache_read"],
                Some(60)
            );
        }
    }

    #[test]
    fn distinct_requests_are_recorded_when_other_counters_differ() {
        assert_distinct_requests("same", [100, 20, 0, 30, 4]);
    }

    #[test]
    fn distinct_requests_are_recorded_when_response_ids_differ() {
        assert_distinct_requests("different", [100, 60, 0, 30, 12]);
    }

    fn assert_distinct_requests(request_id: &str, usage: [u64; 5]) {
        for request_first in [true, false] {
            let temp = TempDir::new().unwrap();
            let native_usage = [100, 60, 0, 30, 12];
            let native = token_count(3, native_usage, native_usage).replacen(
                "\"type\":\"token_count\",",
                "\"type\":\"token_count\",\"response_id\":\"same\",",
                1,
            );
            let request = request_usage(request_id, usage);
            let pair = if request_first {
                request + &native
            } else {
                native + &request
            };
            write_file(
                temp.path(),
                "sessions/a.jsonl",
                &(session_meta(THREAD, None)
                    + &turn(1, TURN)
                    + &pair
                    + "{\"type\":\"event_msg\",\"payload\":{\"type\":\"task_complete\"}}\n"),
            );
            let state = test_state();
            drain(&CodexSource::at(temp.path()), &state, 100);
            let supplemental = format!("{THREAD}:request:response:{request_id}");
            assert_eq!(
                event_refs(&state),
                BTreeSet::from([format!("{TURN}:1"), supplemental.clone()]),
                "request first: {request_first}"
            );
            let quantities = quantities(&state, &supplemental);
            assert_eq!(
                quantities["cache_read"],
                Some(i64::try_from(usage[1]).unwrap())
            );
            assert_eq!(
                quantities["reasoning"],
                Some(i64::try_from(usage[4]).unwrap())
            );
        }
    }

    #[test]
    fn compaction_eof_waits_for_confirmation_and_replays_identically() {
        let temp = TempDir::new().unwrap();
        let contents = session_meta(THREAD, None)
            + &turn(1, TURN)
            + &request_usage("compact", [400, 300, 0, 20, 5])
            + "{\"type\":\"compacted\",\"payload\":{}}\n";
        let path = write_file(temp.path(), "sessions/a.jsonl", &contents);
        let state = test_state();
        let source = CodexSource::at(temp.path());
        assert_eq!(drain(&source, &state, 100).rows_recorded, 0);
        write_archive(temp.path(), "a.jsonl.zst", &contents);
        let outcome = drain(&source, &state, 200);
        assert_eq!(outcome.rows_recorded, 0);
        assert_eq!(outcome.exact_redeliveries, 0);
        assert_eq!(outcome.quarantined_redeliveries, 0);
        let native = token_count(10, [400, 300, 0, 20, 5], [400, 300, 0, 20, 5]);
        append(&path, &native);
        assert_eq!(drain(&source, &state, 300).rows_recorded, 1);
        write_archive(temp.path(), "a.jsonl.zst", &(contents + &native));
        forget_file_history(&state);
        let replay = drain(&CodexSource::at(temp.path()), &state, 400);
        assert_eq!(replay.exact_redeliveries, 2);
        assert_eq!(replay.quarantined_redeliveries, 0);
        assert_eq!(event_refs(&state), BTreeSet::from([format!("{TURN}:1")]));
    }

    #[test]
    fn read_history_once_codex_saves_an_idle_file_only_when_due() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), "sessions/a.jsonl", &session_meta(THREAD, None));
        let state = test_state();
        let source = CodexSource::at(temp.path());
        let marks = || count(&state, "SELECT COUNT(*) FROM harness_file");
        assert_eq!(drain(&source, &state, 100).rows_recorded, 0);
        assert_eq!(marks(), 0);
        drain(&source, &state, 600_099);
        assert_eq!(marks(), 0);
        drain(&source, &state, 600_100);
        assert_eq!(marks(), 1);
    }

    #[test]
    fn pending_request_waits_across_empty_drains_and_terminal_settlement_is_not_double_counted() {
        let temp = TempDir::new().unwrap();
        let usage = [100, 60, 0, 30, 12];
        let path = write_file(
            temp.path(),
            "sessions/a.jsonl",
            &(session_meta(THREAD, None) + &turn(1, TURN) + &request_usage("terminal", usage)),
        );
        let source = CodexSource::at(temp.path());
        let state = test_state();
        for now in [100, 200] {
            assert_eq!(drain(&source, &state, now).rows_recorded, 0);
            assert!(event_refs(&state).is_empty());
            assert_eq!(
                count(
                    &state,
                    "SELECT last_success_ms FROM source_runtime WHERE source_key='codex'"
                ),
                now
            );
        }
        // A complete last line is not enough: the usage is still pending.
        crate::refresher::harness_drain::HarnessSource::flush_history(&source, &state).unwrap();
        assert_eq!(count(&state, "SELECT COUNT(*) FROM harness_file"), 0);
        append(&path, "{\"type\":\"event_msg\",\"payload\":{\"type\":\"turn_aborted\",\"turn_id\":\"other\"}}\n");
        assert_eq!(drain(&source, &state, 250).rows_recorded, 0);
        append(
            &path,
            "{\"type\":\"event_msg\",\"payload\":{\"type\":\"turn_aborted\"}}\n",
        );
        assert_eq!(drain(&source, &state, 300).rows_recorded, 1);
        append(&path, &token_count(10, usage, usage));
        assert_eq!(drain(&source, &state, 400).rows_recorded, 0);
        append(
            &path,
            &token_count(11, [150, 70, 0, 35, 12], [50, 10, 0, 5, 0]),
        );
        assert_eq!(drain(&source, &state, 500).rows_recorded, 1);
        assert_eq!(event_refs(&state).len(), 2);
        assert!(event_refs(&state).contains(&format!("{THREAD}:request:response:terminal")));
    }

    #[test]
    fn terminal_matches_request_turn_without_a_turn_context() {
        let temp = TempDir::new().unwrap();
        let contents = session_meta(THREAD, None) + &request_usage("terminal", [100, 60, 0, 30, 12])
            + &format!("{{\"type\":\"event_msg\",\"payload\":{{\"type\":\"task_complete\",\"turn_id\":\"{TURN}\"}}}}\n");
        write_file(temp.path(), "sessions/a.jsonl", &contents);
        let state = test_state();
        assert_eq!(
            drain(&CodexSource::at(temp.path()), &state, 100).rows_recorded,
            1
        );
        assert_eq!(
            quantities(&state, &format!("{THREAD}:request:response:terminal"))["input"],
            Some(40)
        );
    }

    #[test]
    fn set_aside_codex_overflow_keeps_good_calls_and_resume() {
        let temp = TempDir::new().unwrap();
        let path = write_file(temp.path(), "sessions/a.jsonl", &parent_rollout());
        let state = test_state();
        let source = CodexSource::at(temp.path());
        drain(&source, &state, 100);
        append(
            &path,
            &token_count(6, [1_u64 << 63, 70, 0, 40, 12], [1_u64 << 63, 0, 0, 5, 0]),
        );
        append(
            &path,
            &token_count(7, [(1_u64 << 63) + 50, 70, 0, 45, 12], [50, 0, 0, 5, 0]),
        );
        let committed_offset = source.cache.lock().unwrap().files.resume[&path].offset();
        state.with_conn(|conn| conn.execute_batch("CREATE TRIGGER refuse_evidence BEFORE INSERT ON set_aside_record BEGIN SELECT RAISE(ABORT,'test failure'); END;").map_err(|e| e.to_string())).unwrap();
        assert!(source.drain(&state, 200, &NEVER_STOP).is_err());
        assert_eq!(event_refs(&state).len(), 2);
        assert_eq!(
            source.cache.lock().unwrap().files.resume[&path].offset(),
            committed_offset
        );
        state
            .with_conn(|conn| {
                conn.execute_batch("DROP TRIGGER refuse_evidence")
                    .map_err(|e| e.to_string())
            })
            .unwrap();
        for now in [200, 300] {
            let result = source.drain(&state, now, &NEVER_STOP);
            assert!(
                result.is_ok(),
                "tick {now}: {result:?}; cache={:?}",
                source.cache.lock().unwrap()
            );
            assert_eq!(
                event_refs(&state),
                BTreeSet::from([
                    format!("{TURN}:1"),
                    format!("{TURN}:2"),
                    format!("{TURN}:4")
                ])
            );
            assert_eq!(
                source.cache.lock().unwrap().files.resume[&path].offset(),
                fs::metadata(&path).unwrap().len()
            );
            crate::refresher::harness_drain::assert_set_aside(&state, "codex", 1);
        }
    }

    #[test]
    fn set_aside_codex_undecidable_fork_does_not_duplicate_parent() {
        let temp = TempDir::new().unwrap();
        let usage = token_count(1, [100, 60, 0, 30, 12], [100, 60, 0, 30, 12]);
        write_file(
            temp.path(),
            "sessions/parent.jsonl",
            &(session_meta(THREAD, None) + &usage),
        );
        write_file(
            temp.path(),
            "sessions/child.jsonl",
            &(session_meta("child", Some(THREAD))
                + &usage
                + &turn(2, FORK_TURN)
                + &token_count(4, [150, 70, 0, 35, 12], [50, 10, 0, 5, 0])),
        );
        let source = CodexSource::at(temp.path());
        let state = test_state();
        for now in [100, 200] {
            drain(&source, &state, now);
            assert_eq!(
                event_refs(&state),
                BTreeSet::from([format!("{THREAD}:ordinal:1"), format!("{FORK_TURN}:1")])
            );
            crate::refresher::harness_drain::assert_set_aside(&state, "codex", 1);
        }
    }

    #[test]
    fn set_aside_good_codex_rows_are_byte_identical() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), "sessions/a.jsonl", &parent_rollout());
        let state = test_state();
        drain(&CodexSource::at(temp.path()), &state, 100);
        crate::refresher::harness_drain::assert_good_snapshot(
            &state,
            "codex",
            "7944ff0d36e02effa93219baa184dd7d762c97a21b748efed8a2db10141d31cc",
        );
    }

    /// `info.model_context_window` is kept in `step_detail`, and reading it
    /// changes no ledger row: the rollout with it stores exactly the bytes
    /// pinned by `set_aside_good_codex_rows_are_byte_identical` for the same
    /// rollout without it, which has no `step_detail` row.
    #[test]
    fn codex_context_window_is_stored_beside_a_byte_identical_ledger() {
        const PINNED: &str = "7944ff0d36e02effa93219baa184dd7d762c97a21b748efed8a2db10141d31cc";
        let drain = |rollout: String| {
            let temp = TempDir::new().unwrap();
            write_file(temp.path(), "sessions/a.jsonl", &rollout);
            let state = test_state();
            drain(&CodexSource::at(temp.path()), &state, 100);
            crate::refresher::harness_drain::assert_good_snapshot(&state, "codex", PINNED);
            crate::refresher::harness_drain::step_details(&state)
                .into_iter()
                .map(|(_, finish, limit)| (finish, limit))
                .collect::<Vec<_>>()
        };
        let with_window = |window: &str| {
            parent_rollout().replace(
                r#""last_token_usage":"#,
                &format!(r#""model_context_window":{window},"last_token_usage":"#),
            )
        };
        assert_eq!(
            drain(with_window("258400")),
            [(None, Some(258_400)), (None, Some(258_400))]
        );
        assert!(drain(parent_rollout()).is_empty());
        // A malformed window is not kept, and the usage is still read.
        assert!(drain(with_window("-1")).is_empty());
        assert!(drain(with_window(r#""wide""#)).is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_codex_file_degrades_and_retains_resume() {
        use std::os::unix::fs::PermissionsExt;
        let temp = TempDir::new().unwrap();
        let path = write_file(temp.path(), "sessions/a.jsonl", &parent_rollout());
        let state = test_state();
        let source = CodexSource::at(temp.path());
        drain(&source, &state, 100);
        let offset = source.cache.lock().unwrap().files.resume[&path].offset();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o0)).unwrap();
        assert!(
            fs::File::open(&path).is_err(),
            "permission fixture must be unreadable"
        );
        run_iteration_with_codex(&state, &[], &source, &NEVER_STOP);
        assert!(state.producer_degraded_reason("codex").is_some());
        assert_eq!(
            source.cache.lock().unwrap().files.resume[&path].offset(),
            offset
        );
        assert_eq!(event_refs(&state).len(), 2);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    }

    /// A rollout whose running total was reset to zero counters, then grew past
    /// the old total again. `whole` is false for only the records an older
    /// version accepted: it dropped the reset and the two responses after it.
    fn reset_rollout(whole: bool) -> String {
        let reset = r#"{"timestamp":"2026-07-09T21:12:37.335Z","ordinal":4,"type":"event_msg","payload":{"type":"token_count","info":{"total_token_usage":{"input_tokens":0,"cached_input_tokens":0,"cache_write_input_tokens":0,"output_tokens":0,"reasoning_output_tokens":0,"total_tokens":200},"last_token_usage":{"input_tokens":0,"cached_input_tokens":0,"cache_write_input_tokens":0,"output_tokens":0,"reasoning_output_tokens":0,"total_tokens":90}}}}"#;
        // After a reset to a 200-token window, `total_tokens` grows from 200.
        let step = |ordinal, input: u64, output: u64, last| {
            token_count(ordinal, [input, 0, 0, output, 0], last).replacen(
                &format!(r#""total_tokens":{}"#, input + output),
                &format!(r#""total_tokens":{}"#, 200 + input + output),
                1,
            )
        };
        let mut text = session_meta(THREAD, None)
            + &turn(1, TURN)
            + &token_count(3, [100, 0, 0, 10, 0], [100, 0, 0, 10, 0]);
        if whole {
            text += reset;
            text.push('\n');
        }
        text += &turn(5, "later");
        if whole {
            text += &step(7, 40, 4, [40, 0, 0, 4, 0]);
            text += &step(8, 90, 9, [50, 0, 0, 5, 0]);
        }
        text += &step(9, 150, 15, [60, 0, 0, 6, 0]);
        text += &step(10, 220, 22, [70, 0, 0, 7, 0]);
        text
    }

    /// A ledger written before resets were recognised holds the calls before
    /// the reset and those past the old total. Reading the whole file adds only
    /// the calls that were dropped, whether from the start, from an archive, or
    /// from a resume point between the reset and the old total.
    #[test]
    fn calls_dropped_after_a_codex_reset_are_added_without_touching_recorded_ones() {
        let recovered = BTreeSet::from([
            format!("{TURN}:1"),
            "later:after-reset:1".into(),
            "later:after-reset:2".into(),
            "later:1".into(),
            "later:2".into(),
        ]);
        let whole = reset_rollout(true);
        for read in ["full", "resumed", "archive"] {
            let temp = TempDir::new().unwrap();
            let state = test_state();
            write_file(temp.path(), "sessions/a.jsonl", &reset_rollout(false));
            assert_eq!(
                drain(&CodexSource::at(temp.path()), &state, 1).rows_recorded,
                3
            );
            let before = quantities(&state, "later:1");

            let source = CodexSource::at(temp.path());
            let mut outcomes = Vec::new();
            match read {
                "full" => {
                    write_file(temp.path(), "sessions/a.jsonl", &whole);
                }
                "archive" => {
                    fs::remove_file(temp.path().join("sessions/a.jsonl")).unwrap();
                    write_archive(temp.path(), "a.jsonl.zst", &whole);
                }
                _ => {
                    let split = whole.find("\"ordinal\":8,").unwrap();
                    let split = whole[..split].rfind('\n').unwrap() + 1;
                    let path = write_file(temp.path(), "sessions/a.jsonl", &whole[..split]);
                    outcomes.push(drain(&source, &state, 2));
                    append(&path, &whole[split..]);
                }
            }
            outcomes.push(drain(&source, &state, 3));
            let total =
                |count: fn(&CodexDrainOutcome) -> usize| outcomes.iter().map(count).sum::<usize>();
            assert_eq!(total(|outcome| outcome.rows_recorded), 2, "{read}");
            assert_eq!(total(|outcome| outcome.exact_redeliveries), 3, "{read}");
            assert_eq!(
                total(|outcome| outcome.quarantined_redeliveries),
                0,
                "{read}"
            );
            assert_eq!(event_refs(&state), recovered, "{read}");
            assert_eq!(quantities(&state, "later:1"), before, "{read}");
            assert_eq!(
                count(
                    &state,
                    "SELECT sum(quantity_units) FROM measurement WHERE role='input'"
                ),
                100 + 40 + 50 + 60 + 70,
                "{read}"
            );
            run_iteration_with_codex(&state, &[], &source, &NEVER_STOP);
            assert!(state.producer_degraded_reason("codex").is_none(), "{read}");
        }
    }

    #[cfg(unix)]
    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
        assert_eq!(
            fs::File::open(path).is_ok(),
            mode != 0,
            "permission fixture"
        );
    }

    #[cfg(unix)]
    fn last_success(state: &SharedState) -> (i64, bool) {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT last_success_ms,pending_unknown FROM source_runtime
                     WHERE source_key='codex'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    /// The file fails either when it is inspected or, after that, when it is
    /// read. Either way the other file is recorded, and the bad file resumes
    /// from its old position once it can be read.
    #[cfg(unix)]
    #[test]
    fn unreadable_codex_file_is_reported_and_retried_while_others_record() {
        for (fails_at, expected) in [
            ("stat", "stat Codex session"),
            ("read", "read Codex session"),
        ] {
            let temp = TempDir::new().unwrap();
            let bad = write_file(
                temp.path(),
                "sessions/a.jsonl",
                &(session_meta(THREAD, None)
                    + &turn(1, "bad")
                    + &token_count(3, [1, 0, 0, 0, 0], [1, 0, 0, 0, 0])),
            );
            let added = token_count(4, [2, 0, 0, 0, 0], [1, 0, 0, 0, 0]);
            let good_name = "sessions/b.jsonl";
            let good = session_meta(FORK, None)
                + &turn(1, "good")
                + &token_count(3, [1, 0, 0, 0, 0], [1, 0, 0, 0, 0]);
            let state = test_state();
            let source = CodexSource::at(temp.path());
            assert_eq!(drain(&source, &state, 100).rows_recorded, 1);
            let offset = source.cache.lock().unwrap().files.resume[&bad].offset();
            append(&bad, &added);
            if fails_at == "stat" {
                set_mode(&bad, 0o0);
            }
            write_file(temp.path(), good_name, &good);
            for (at, recorded) in [(200, 1), (300, 0)] {
                if fails_at == "read" {
                    set_mode(&bad, 0o600);
                    let bad = bad.clone();
                    crate::refresher::jsonl_schedule::after_next_stat(move || set_mode(&bad, 0o0));
                }
                let outcome = drain(&source, &state, at);
                assert_eq!(outcome.rows_recorded, recorded, "{fails_at} at {at}");
                assert_eq!(outcome.read_errors.len(), 1);
                assert!(outcome.read_errors[0].contains(expected), "{outcome:?}");
                assert_eq!(
                    source.cache.lock().unwrap().files.resume[&bad].offset(),
                    offset
                );
                assert_eq!(last_success(&state), (100, true));
            }
            assert_eq!(
                event_refs(&state),
                BTreeSet::from(["bad:1".into(), "good:1".into()])
            );

            run_iteration_with_codex(&state, &[], &source, &NEVER_STOP);
            let reason = state.producer_degraded_reason("codex").unwrap();
            assert!(reason.contains(&bad.display().to_string()), "{reason}");

            set_mode(&bad, 0o600);
            let retried = drain(&source, &state, 400);
            assert!(retried.read_errors.is_empty());
            assert_eq!((retried.rows_recorded, retried.exact_redeliveries), (1, 0));
            assert_eq!(
                event_refs(&state),
                BTreeSet::from(["bad:1".into(), "bad:2".into(), "good:1".into()])
            );
            assert_eq!(last_success(&state), (400, false));
            run_iteration_with_codex(&state, &[], &source, &NEVER_STOP);
            assert!(state.producer_degraded_reason("codex").is_none());
        }
    }

    const THREAD: &str = "019f48b9-8c8f-7351-8841-9387ce1e709f";
    const TURN: &str = "019f48b9-8d15-7612-a4ec-17a0ce833015";
    const FORK: &str = "019f48b9-cb62-7b40-9bb3-db9ad8062d69";
    const FORK_TURN: &str = "019f48b9-cb87-7b90-9834-5937afde433b";

    fn session_meta(id: &str, fork_parent: Option<&str>) -> String {
        let fork = fork_parent.map_or(String::new(), |parent| {
            format!(
                r#","forked_from_id":"{parent}","source":{{"subagent":{{"thread_spawn":{{"parent_thread_id":"{parent}"}}}}}}"#
            )
        });
        format!(
            r#"{{"timestamp":"2026-07-09T21:12:27.672Z","ordinal":0,"type":"session_meta","payload":{{"session_id":"{THREAD}","id":"{id}","cwd":"/work/project","model_provider":"openai"{fork}}}}}"#
        ) + "\n"
    }

    fn turn(ordinal: u64, turn: &str) -> String {
        [
            format!(
                r#"{{"timestamp":"2026-07-09T21:12:27.672Z","ordinal":{ordinal},"type":"event_msg","payload":{{"type":"task_started","turn_id":"{turn}"}}}}"#
            ),
            format!(
                r#"{{"timestamp":"2026-07-09T21:12:28.501Z","ordinal":{},"type":"turn_context","payload":{{"turn_id":"{turn}","cwd":"/work/project","model":"gpt-5.6-sol"}}}}"#,
                ordinal + 1
            ),
        ]
        .join("\n")
            + "\n"
    }

    /// `[input, cached, cache_write, output, reasoning]`.
    fn block(counters: [u64; 5]) -> String {
        let [input, cached, write, output, reasoning] = counters;
        format!(
            r#"{{"input_tokens":{input},"cached_input_tokens":{cached},"cache_write_input_tokens":{write},"output_tokens":{output},"reasoning_output_tokens":{reasoning},"total_tokens":{}}}"#,
            input + output
        )
    }

    fn token_count(ordinal: u64, total: [u64; 5], last: [u64; 5]) -> String {
        format!(
            r#"{{"timestamp":"2026-07-09T21:12:37.335Z","ordinal":{ordinal},"type":"event_msg","payload":{{"type":"token_count","info":{{"total_token_usage":{},"last_token_usage":{}}}}}}}"#,
            block(total),
            block(last)
        ) + "\n"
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

    fn drain(source: &CodexSource, state: &SharedState, at: i64) -> CodexDrainOutcome {
        source.drain(state, at, &NEVER_STOP).unwrap()
    }

    #[test]
    fn usage_that_codex_reports_in_a_new_form_is_evidence_whichever_read_finds_it() {
        let temp = TempDir::new().unwrap();
        let history = parent_rollout();
        let path = write_file(temp.path(), "sessions/a.jsonl", &history);
        let line = history.lines().count() + 1;
        let lower = [1, 0, 0, 1, 0];
        let one_figure = token_count(91, lower, lower).replace("last_token_usage", "last_usage");
        crate::refresher::harness_drain::assert_dropped_usage_is_kept(
            &|| Box::new(CodexSource::at(temp.path())),
            &path,
            &(token_count(90, lower, lower) + &one_figure),
            &[format!("line:{line}"), format!("line:{}", line + 1)],
        );
    }

    #[test]
    fn history_scaling_codex_fast_cycles_share_untouched_file_points() {
        let temp = TempDir::new().unwrap();
        let contents = |id: &str| {
            session_meta(THREAD, None)
                + &turn(1, id)
                + &token_count(3, [1, 0, 0, 0, 0], [1, 0, 0, 0, 0])
        };
        let cold = write_file(temp.path(), "sessions/cold.jsonl", &contents("cold"));
        let hot = write_file(temp.path(), "sessions/hot.jsonl", &contents("hot"));
        let state = test_state();
        let source = CodexSource::at(temp.path());
        assert_eq!(drain(&source, &state, 100).rows_recorded, 2);
        let point = Arc::clone(&source.cache.lock().unwrap().files.resume[&cold]);
        astrocyte_readers::sessions::codex::take_history_copies();
        let idle = source
            .drain_in_lane(&state, 101, &NEVER_STOP, DrainMode::Fast)
            .unwrap();
        assert_eq!(idle.calls_emitted, 0);
        assert!(Arc::ptr_eq(
            &point,
            &source.cache.lock().unwrap().files.resume[&cold]
        ));
        assert_eq!(astrocyte_readers::sessions::codex::take_history_copies(), 0);
        append(&hot, &token_count(4, [2, 0, 0, 0, 0], [1, 0, 0, 0, 0]));
        let next = source
            .drain_in_lane(&state, 102, &NEVER_STOP, DrainMode::Fast)
            .unwrap();
        assert_eq!(next.rows_recorded, 1);
        assert!(Arc::ptr_eq(
            &point,
            &source.cache.lock().unwrap().files.resume[&cold]
        ));
        assert_eq!(astrocyte_readers::sessions::codex::take_history_copies(), 1);
        assert_eq!(
            source.cache.lock().unwrap().files.resume[&hot].offset(),
            fs::metadata(&hot).unwrap().len()
        );
        assert_eq!(
            event_refs(&state),
            BTreeSet::from(["cold:1".into(), "hot:1".into(), "hot:2".into()])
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

    fn event_refs(state: &SharedState) -> BTreeSet<String> {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare("SELECT producer_ref FROM usage_event WHERE producer='codex'")
                    .map_err(|error| error.to_string())?;
                let refs = statement
                    .query_map([], |row| row.get(0))
                    .map_err(|error| error.to_string())?
                    .collect::<Result<BTreeSet<String>, _>>()
                    .map_err(|error| error.to_string());
                refs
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
                         WHERE usage_event.producer='codex' AND usage_event.producer_ref=?1",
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

    fn quantities(state: &SharedState, producer_ref: &str) -> BTreeMap<String, Option<i64>> {
        measurements(state, producer_ref)
            .into_iter()
            .map(|(role, (quantity, _))| (role, quantity))
            .collect()
    }

    fn parent_rollout() -> String {
        [
            session_meta(THREAD, None),
            turn(1, TURN),
            token_count(3, [100, 60, 0, 30, 12], [100, 60, 0, 30, 12]),
            token_count(4, [100, 60, 0, 30, 12], [100, 60, 0, 30, 12]),
            token_count(5, [150, 70, 0, 35, 12], [50, 10, 0, 5, 0]),
        ]
        .concat()
    }

    /// One event per response, stored in disjoint roles: uncached input,
    /// cache read, cache write, visible output, reasoning. A repeated total
    /// is not a second event.
    #[test]
    fn each_response_is_one_event_in_disjoint_roles() {
        let temp = TempDir::new().unwrap();
        write_file(
            temp.path(),
            "sessions/2026/07/09/rollout-a.jsonl",
            &parent_rollout(),
        );
        let state = test_state();
        let outcome = drain(&CodexSource::at(temp.path()), &state, 0);
        assert_eq!(outcome.counts.repeated_totals, 1);
        assert_eq!(outcome.rows_recorded, 2);
        assert_eq!(
            quantities(&state, &format!("{TURN}:1")),
            BTreeMap::from([
                ("cache_read".to_string(), Some(60)),
                ("cache_write".to_string(), Some(0)),
                ("input".to_string(), Some(40)),
                ("output".to_string(), Some(18)),
                ("reasoning".to_string(), Some(12)),
            ])
        );
        let (lineage, session, provider, model, project): (String, String, String, String, String) =
            state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT producer_lineage,session,provider,model,project_root
                     FROM usage_event WHERE producer='codex' AND producer_ref=?1",
                        [format!("{TURN}:2")],
                        |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                            ))
                        },
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap();
        assert_eq!(
            (lineage.as_str(), session.as_str(), provider.as_str()),
            (THREAD, THREAD, "openai")
        );
        assert_eq!(
            (model.as_str(), project.as_str()),
            ("gpt-5.6-sol", "/work/project")
        );
    }

    /// A conflicted role lands as a measurement without a quantity, so the
    /// event still counts, the contradiction is visible, and that role can
    /// never be priced.
    #[test]
    fn a_conflicted_role_is_stored_without_a_quantity() {
        let temp = TempDir::new().unwrap();
        let bad = [10, 60, 0, 30, 12];
        write_file(
            temp.path(),
            "sessions/rollout-a.jsonl",
            &[
                session_meta(THREAD, None),
                turn(1, TURN),
                token_count(3, bad, bad),
            ]
            .concat(),
        );
        let state = test_state();
        let outcome = drain(&CodexSource::at(temp.path()), &state, 0);
        assert_eq!(
            (outcome.rows_recorded, outcome.counts.input_conflicts),
            (1, 1)
        );
        let stored = measurements(&state, &format!("{TURN}:1"));
        assert_eq!(
            stored["input"],
            (
                None,
                "last_token_usage.input_tokens-cached_input_tokens:conflicted".to_string()
            )
        );
        assert_eq!(stored["output"].0, Some(18));
    }

    /// A subagent fork replays its parent's responses before its own. The
    /// ledger holds the parent's responses once and the fork's own once.
    #[test]
    fn a_fork_and_its_parent_do_not_count_the_parents_responses_twice() {
        let temp = TempDir::new().unwrap();
        write_file(
            temp.path(),
            "sessions/rollout-parent.jsonl",
            &parent_rollout(),
        );
        write_file(
            temp.path(),
            "sessions/rollout-fork.jsonl",
            &[
                session_meta(FORK, Some(THREAD)),
                turn(1, TURN),
                token_count(12, [100, 60, 0, 30, 12], [100, 60, 0, 30, 12]),
                turn(13, FORK_TURN),
                token_count(20, [180, 80, 0, 40, 13], [80, 20, 0, 10, 1]),
            ]
            .concat(),
        );
        let state = test_state();
        let outcome = drain(&CodexSource::at(temp.path()), &state, 0);
        assert_eq!(outcome.counts.fork_replays_skipped, 1);
        assert_eq!(outcome.quarantined_redeliveries, 0);
        assert_eq!(
            event_refs(&state),
            BTreeSet::from([
                format!("{TURN}:1"),
                format!("{TURN}:2"),
                format!("{FORK_TURN}:1"),
            ])
        );
    }

    /// Adding an archived copy reads only the archive. It writes no new events
    /// and no redelivery rows: a file reader is not a pushed producer.
    #[test]
    fn re_reads_and_archived_copies_write_no_rows() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), "sessions/rollout-a.jsonl", &parent_rollout());
        let state = test_state();
        let first = drain(&CodexSource::at(temp.path()), &state, 0);
        assert_eq!(first.rows_recorded, 2);

        write_file(
            temp.path(),
            "archived_sessions/rollout-a.jsonl",
            &parent_rollout(),
        );
        let again = drain(&CodexSource::at(temp.path()), &state, 1);
        assert_eq!(
            again.files_by_directory,
            BTreeMap::from([("archived_sessions", 1), ("sessions", 1)])
        );
        assert_eq!((again.rows_recorded, again.exact_redeliveries), (0, 2));
        assert_eq!(count(&state, "SELECT COUNT(*) FROM usage_event"), 2);
        assert_eq!(count(&state, "SELECT COUNT(*) FROM redelivery_log"), 0);
    }

    fn forget_file_history(state: &SharedState) {
        state
            .with_conn(|conn| {
                conn.execute("DELETE FROM harness_file WHERE source_key='codex'", [])
                    .map_err(|error| error.to_string())
            })
            .unwrap();
    }

    /// If there is no saved end mark, the reader delivers every call again
    /// with its original basis, not the operator's correction.
    #[test]
    fn transcript_reread_after_a_basis_correction_is_an_exact_redelivery() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), "sessions/rollout-a.jsonl", &parent_rollout());
        let state = test_state();
        assert_eq!(
            drain(&CodexSource::at(temp.path()), &state, 0).rows_recorded,
            2
        );
        let events: Vec<String> = state
            .with_conn(|conn| {
                conn.prepare("SELECT event_id FROM usage_event ORDER BY event_key")
                    .and_then(|mut rows| rows.query_map([], |row| row.get(0))?.collect())
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        let ops = [crate::ops::OP_EVENT_REPRICE, crate::ops::OP_BASIS_CORRECT];
        // Only the first call has a charge from before its correction.
        for (event, ops) in [(&events[0], &ops[..]), (&events[1], &ops[1..])] {
            for op in ops {
                let mut params = serde_json::json!({"event_id": event});
                if *op == crate::ops::OP_BASIS_CORRECT {
                    params["corrected_basis"] = "subscription_included".into();
                    params["reason"] = "plan".into();
                }
                crate::ops::dispatch(&state, op, params).unwrap();
            }
        }
        let charges = count(&state, "SELECT COUNT(*) FROM priced_charge");

        forget_file_history(&state);
        let again = drain(&CodexSource::at(temp.path()), &state, 1);
        assert_eq!((again.rows_recorded, again.exact_redeliveries), (0, 2));
        assert_eq!(again.quarantined_redeliveries, 0);
        assert_eq!(count(&state, "SELECT COUNT(*) FROM rejected_delivery"), 0);
        assert_eq!(count(&state, "SELECT COUNT(*) FROM priced_charge"), charges);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE charge_basis='subscription_included'"
            ),
            2
        );
        run_iteration_with_codex(&state, &[], &CodexSource::at(temp.path()), &NEVER_STOP);
        assert!(state.producer_degraded_reason("codex").is_none());
    }

    /// A corrupt complete line is counted per file and reading continues; an
    /// unterminated tail is a writer mid-append, ingested once it completes.
    #[test]
    fn a_corrupt_line_is_counted_and_a_partial_tail_waits() {
        let temp = TempDir::new().unwrap();
        let tail = token_count(9, [200, 90, 0, 50, 20], [50, 20, 0, 15, 8]);
        let (head, rest) = tail.split_at(tail.len() / 2);
        let path = write_file(
            temp.path(),
            "sessions/rollout-a.jsonl",
            &[parent_rollout(), "not json\n".to_string(), head.to_string()].concat(),
        );
        let state = test_state();
        let source = CodexSource::at(temp.path());
        let first = drain(&source, &state, 0);
        assert_eq!(
            first.skipped_lines_by_file,
            BTreeMap::from([(path.clone(), 1)])
        );
        assert_eq!(first.rows_recorded, 2);
        append(&path, rest);
        let second = drain(&source, &state, 1);
        assert_eq!((second.files_resumed, second.rows_recorded), (1, 1));
        assert!(second.skipped_lines_by_file.is_empty());
    }

    /// Per-tick cost scales with new bytes, not with the file: a grown file
    /// hashes one window plus what was appended, a quiet file one window.
    #[test]
    fn steady_state_tick_cost_is_bounded_by_the_window_and_the_appended_bytes() {
        let temp = TempDir::new().unwrap();
        let filler = r#"{"timestamp":"2026-07-09T21:12:28.000Z","ordinal":2,"type":"response_item","payload":{"type":"message","role":"user","content":[]}}"#.to_string() + "\n";
        let lines = (8 * CODEX_PREFIX_WINDOW_BYTES as usize) / filler.len() + 1;
        let contents = parent_rollout() + &filler.repeat(lines);
        let path = write_file(temp.path(), "sessions/rollout-a.jsonl", &contents);
        let state = test_state();
        let source = CodexSource::at(temp.path());
        drain(&source, &state, 0);

        let appended = token_count(90, [200, 90, 0, 50, 20], [50, 20, 0, 15, 8]);
        append(&path, &appended);
        let grown = drain(&source, &state, 1);
        assert_eq!((grown.files_resumed, grown.counts.lines), (1, 1));
        assert_eq!(grown.rows_recorded, 1);
        let bound = 2 * CODEX_PREFIX_WINDOW_BYTES + appended.len() as u64;
        assert!(
            grown.hashed_bytes <= bound,
            "{} > {bound}",
            grown.hashed_bytes
        );
        assert!(grown.hashed_bytes < contents.len() as u64 / 2);

        let quiet = drain(&source, &state, 2);
        assert_eq!((quiet.files_resumed, quiet.counts.lines), (1, 0));
        assert!(quiet.hashed_bytes <= 2 * CODEX_PREFIX_WINDOW_BYTES);
    }

    #[test]
    fn absent_root_is_no_lane_but_an_unreadable_root_is_cold() {
        let temp = TempDir::new().unwrap();
        let state = test_state();
        let absent = CodexSource::from_home(Some(temp.path().as_os_str().to_owned()));
        assert!(drain(&absent, &state, 0).root_absent);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM source_runtime WHERE source_key='codex'"
            ),
            0
        );

        write_file(temp.path(), ".codex/sessions", "a file, not a directory");
        let error = absent
            .drain(&state, 1, &NEVER_STOP)
            .unwrap_err()
            .to_string();
        assert!(error.contains("read Codex session root"), "{error}");
        let cold: (i64, Option<i64>, i64) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*),MAX(last_success_ms),MAX(pending_unknown)
                     FROM source_runtime WHERE source_key='codex'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(cold, (1, None, 1));

        let relative = CodexSource::from_home(Some(OsString::from("relative")));
        assert!(relative.drain(&state, 2, &NEVER_STOP).is_err());
    }

    #[test]
    fn refresher_iteration_drains_codex_and_clears_its_health() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), "sessions/rollout-a.jsonl", &parent_rollout());
        let state = test_state();
        run_iteration_with_codex(&state, &[], &CodexSource::at(temp.path()), &NEVER_STOP);
        assert_eq!(event_refs(&state).len(), 2);
        assert!(state.producer_degraded_reason("codex").is_none());
    }

    #[test]
    fn charge_basis_bare_codex_transcripts_do_not_write_a_decision() {
        let temp = TempDir::new().unwrap();
        write_file(temp.path(), "sessions/rollout-a.jsonl", &parent_rollout());
        let state = test_state();
        run_iteration_with_codex(&state, &[], &CodexSource::at(temp.path()), &NEVER_STOP);
        assert_eq!(event_refs(&state).len(), 2);
        let rows: i64 = state
            .with_conn(|conn| {
                conn.query_row("SELECT count(*) FROM charge_basis_decision", [], |row| {
                    row.get(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(rows, 0);
    }

    /// Per-class totals of a raw `serde_json` scan that shares no code with
    /// the reader. It de-duplicates responses by content instead of by the
    /// reader's rules: a response is keyed by its conversation and its
    /// running total, which a repeat and a fork's replay both reproduce and
    /// a new response never does. It also measures the token convention.
    #[derive(Debug, Default)]
    struct RawTotals {
        calls: u64,
        input: u64,
        cached: u64,
        cache_write: u64,
        output: u64,
        reasoning: u64,
        unparseable_lines: u64,
        usage_records: u64,
        total_identity_holds: u64,
        cached_exceeds_input: u64,
        reasoning_exceeds_output: u64,
        non_zero_cache_write: u64,
        non_zero_reasoning: u64,
    }

    fn raw_totals(files: &[PathBuf]) -> RawTotals {
        let mut totals = RawTotals::default();
        let mut seen = BTreeSet::new();
        for path in files {
            let bytes = fs::read(path).unwrap();
            let Some(end) = bytes.iter().rposition(|&byte| byte == b'\n') else {
                continue;
            };
            let mut session = None;
            for line in bytes[..end].split(|&byte| byte == b'\n') {
                if line.iter().all(u8::is_ascii_whitespace) {
                    continue;
                }
                let Ok(value) = serde_json::from_slice::<serde_json::Value>(line) else {
                    totals.unparseable_lines += 1;
                    continue;
                };
                if value["type"] == "session_meta" && session.is_none() {
                    session = value["payload"]["session_id"].as_str().map(str::to_string);
                }
                let info = &value["payload"]["info"];
                if value["payload"]["type"] != "token_count" || !info.is_object() {
                    continue;
                }
                let (total, last) = (&info["total_token_usage"], &info["last_token_usage"]);
                for block in [total, last] {
                    let field = |name: &str| block[name].as_u64().unwrap();
                    totals.usage_records += 1;
                    if field("total_tokens") == field("input_tokens") + field("output_tokens") {
                        totals.total_identity_holds += 1;
                    }
                    if field("cached_input_tokens") > field("input_tokens") {
                        totals.cached_exceeds_input += 1;
                    }
                    if field("reasoning_output_tokens") > field("output_tokens") {
                        totals.reasoning_exceeds_output += 1;
                    }
                    if field("cache_write_input_tokens") > 0 {
                        totals.non_zero_cache_write += 1;
                    }
                    if field("reasoning_output_tokens") > 0 {
                        totals.non_zero_reasoning += 1;
                    }
                }
                if !seen.insert((session.clone(), total.to_string())) {
                    continue;
                }
                let field = |name: &str| last[name].as_u64().unwrap();
                totals.calls += 1;
                totals.input += field("input_tokens");
                totals.cached += field("cached_input_tokens");
                totals.cache_write += field("cache_write_input_tokens");
                totals.output += field("output_tokens");
                totals.reasoning += field("reasoning_output_tokens");
            }
        }
        totals
    }

    /// Run with `--ignored`. Reads the live corpus (never writes it) into an
    /// in-memory scratch store and reconciles three independent views: the
    /// raw scan above, the reader's emitted calls, and the ledger's rows.
    #[test]
    #[ignore = "reads the mutable ~/.codex corpus"]
    fn live_codex_corpus_reconciles_raw_reader_and_ledger() {
        let home = std::env::var_os("CODEX_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(std::env::var_os("HOME").unwrap()).join(".codex"));
        let files: Vec<PathBuf> = SESSION_DIRECTORIES
            .iter()
            .map(|directory| home.join(directory))
            .filter(|root| root.is_dir())
            .flat_map(|root| jsonl_files(&root).unwrap())
            .collect();
        let raw = raw_totals(&files);

        let mut reader = RawTotals::default();
        let mut reader_counts = CodexParseCounts::default();
        for path in &files {
            let parse = parse_codex_file_resumable(path, None, CodexPrefixCheck::Full);
            reader_counts.add(&parse.counts);
            for call in parse.calls {
                let usage = call.usage;
                let input = usage.input.quantity().unwrap();
                let output = usage.output.quantity().unwrap();
                reader.calls += 1;
                reader.cached += usage.cache_read.unwrap();
                reader.input += input + usage.cache_read.unwrap();
                reader.cache_write += usage.cache_write.unwrap();
                reader.reasoning += usage.reasoning.unwrap();
                reader.output += output + usage.reasoning.unwrap();
            }
        }

        let state = test_state();
        let outcome = drain(&CodexSource::at(&home), &state, 4_000_000_000_000);
        let ledger_role = |role: &str| -> u64 {
            state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT COALESCE(SUM(measurement.quantity_units),0)
                         FROM measurement JOIN usage_event USING(event_key)
                         WHERE usage_event.producer='codex' AND measurement.role=?1",
                        [role],
                        |row| row.get::<_, i64>(0),
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap() as u64
        };
        let ledger_events = count(
            &state,
            "SELECT COUNT(*) FROM usage_event WHERE producer='codex'",
        ) as u64;

        eprintln!("files: {} ({:?})", files.len(), outcome.files_by_directory);
        eprintln!("raw: {raw:?}");
        eprintln!("reader counts: {reader_counts:?}");
        eprintln!("reader totals (gross): {reader:?}");
        eprintln!(
            "ledger: events {ledger_events}, input {} cache_read {} cache_write {} output {} \
             reasoning {}; quarantines {}",
            ledger_role("input"),
            ledger_role("cache_read"),
            ledger_role("cache_write"),
            ledger_role("output"),
            ledger_role("reasoning"),
            outcome.quarantined_redeliveries,
        );

        // Never a vacuous pass.
        assert!(raw.calls > 0 && raw.input > 0 && raw.cached > 0 && raw.output > 0);
        assert!(raw.reasoning > 0);
        // The nested convention the reader relies on: if any of these fail,
        // stop and re-establish the convention before trusting the reader.
        assert_eq!(raw.cached_exceeds_input, 0);
        assert_eq!(raw.reasoning_exceeds_output, 0);
        assert_eq!(
            raw.non_zero_cache_write, 0,
            "cache-write convention unmeasured"
        );

        assert_eq!(reader_counts.skipped_lines, raw.unparseable_lines);
        assert_eq!(reader_counts.usage_not_ingested(), 0);
        assert_eq!(
            (
                reader.calls,
                reader.input,
                reader.cached,
                reader.cache_write
            ),
            (raw.calls, raw.input, raw.cached, raw.cache_write)
        );
        assert_eq!(
            (reader.output, reader.reasoning),
            (raw.output, raw.reasoning)
        );

        assert_eq!(outcome.quarantined_redeliveries, 0);
        assert_eq!(ledger_events, raw.calls);
        assert_eq!(
            ledger_role("input") + ledger_role("cache_read"),
            raw.input,
            "stored uncached input plus cache read is Codex's input_tokens"
        );
        assert_eq!(ledger_role("cache_read"), raw.cached);
        assert_eq!(ledger_role("cache_write"), raw.cache_write);
        assert_eq!(ledger_role("output") + ledger_role("reasoning"), raw.output);
        assert_eq!(ledger_role("reasoning"), raw.reasoning);
    }
}
