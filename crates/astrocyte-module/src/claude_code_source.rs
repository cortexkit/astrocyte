//! Claude Code's on-disk session producer and ledger ingest mapping.
//!
//! Reads `~/.claude/projects/**/*.jsonl`, recursively: subagent transcripts
//! live one level deeper than their session, under `<session>/subagents/`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
#[cfg(any(test, feature = "test-support"))]
use std::ffi::OsString;
#[cfg(test)]
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use astrocyte_core::app_rules::{CopyPolicy, Source, TranscriptApp};
#[cfg(test)]
use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::ingest::{EventRecordRequest, IngestError};
use astrocyte_core::report::CLAUDE_RESPONSE_SETTLED_EARLY;
use astrocyte_core::transcript_call::TranscriptCall;
use astrocyte_readers::provider_identity::inferred_provider_from_model;
use astrocyte_readers::sessions::claudecode::{
    parse_claude_file_part_with_payer, ClaudeCodeCall, ClaudeFileOptions, ClaudeParseCounts,
    ClaudePayer, ClaudePrefixCheck, ClaudeResumePoint, ReadTransaction,
    CLAUDE_CODE_QUIET_WINDOW_MS,
};
use astrocyte_readers::sessions::jsonl_resume::PartLimit;
use rusqlite::params;

use crate::refresher::forked_copies::log_skipped;
use crate::refresher::harness_drain::read_batches::{
    read_in_batches, with_cache, BatchReader, FilePart, ReadPass, StagedFiles,
};
use crate::refresher::harness_drain::{keep_file_state, Coverage, DrainMode, ResumeCache};
use crate::refresher::thalamus_payer_join::{self, WaitQueue, WaitingCall};
use crate::refresher::SourceDrainError;
use crate::state::{CallDelivery, SharedState};

pub(crate) const CLAUDE_CODE_SOURCE_KEY: &str = "claude-code";
/// Raise this when the reader learns to take something from files that it has
/// already read to their end: each of them is then read once more. Without that,
/// what is new in this version is missing from every old chat.
const READER_VERSION: i64 = 1;

/// The retired `thalamus` gateway recorded Claude Code API calls from the wire.
/// Its retained events store the transcript's `requestId` as `vendor_request_id`,
/// so overlap suppression prevents metering the same call through both producers.
const THALAMUS_PRODUCER: &str = "thalamus";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ClaudeCodeDrainOutcome {
    pub root_absent: bool,
    /// Session files found, keyed by depth below the projects root: 1 for a
    /// session transcript, 3 for a subagent transcript.
    pub files_by_depth: BTreeMap<usize, usize>,
    pub files_read: usize,
    /// Files read from their previous byte offset; a subset of `files_read`.
    pub files_resumed: usize,
    /// Reader counts summed over every file this drain read.
    pub counts: ClaudeParseCounts,
    /// Complete lines that could not be read, per file, for every file that
    /// had any this drain. Distinct from an unterminated tail, which is
    /// never consumed and never counted.
    pub skipped_lines_by_file: BTreeMap<PathBuf, u64>,
    /// Calls the reader handed over this drain.
    pub calls_emitted: usize,
    /// Calls seen but not yet complete, across all files, after this drain.
    pub calls_pending: usize,
    /// Calls not recorded because a `thalamus` event already carries their
    /// request id: the gateway already recorded the same call.
    pub thalamus_skips: usize,
    /// Calls of a branched chat that are already recorded from the other chat.
    pub copies_skipped: usize,
    pub rows_recorded: usize,
    pub exact_redeliveries: usize,
    pub quarantined_redeliveries: usize,
    pub quarantined_refs: BTreeSet<String>,
    /// Bytes fed to SHA-256 while reading session files: the deterministic
    /// steady-state cost counter, O(window + appended) per file.
    pub hashed_bytes: u64,
    /// One reason per transcript that could not be read. The other transcripts
    /// were still recorded, and the next drain tries these again.
    pub read_errors: Vec<String>,
}

/// What a file that cannot be read does to the rest of its projects directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnreadableFile {
    /// Report it, keep its old resume point, and read the other files. Used for
    /// the user's own projects, where one bad file must not hold back the rest.
    ReadOthers,
    /// Fail the whole read. Used for a session folder that is erased once this
    /// module confirms it was read completely.
    FailRead,
}

/// Where each file's next read may resume, with the call state its
/// consumed bytes produced. Snapshots share retained call history; staged
/// reads journal changed keys and roll them back if the ledger write fails.
/// Offsets and scheduling metadata publish only after that write commits.
pub(crate) type ClaudeCodeCache = ResumeCache<Arc<ClaudeResumePoint>>;

#[cfg(test)]
impl ClaudeCodeCache {
    pub(crate) fn state_snapshot(&self) -> BTreeMap<PathBuf, String> {
        self.resume
            .iter()
            .map(|(path, point)| (path.clone(), point.state_snapshot()))
            .collect()
    }
}

#[derive(Debug, Clone)]
enum ClaudeCodeRoot {
    Path(PathBuf),
    Unresolved(String),
}

/// A process-local incremental view over Claude Code's session files.
pub(crate) struct ClaudeCodeSource {
    root: ClaudeCodeRoot,
    quiet_window_ms: i64,
    cache: Mutex<ClaudeCodeCache>,
    pub(crate) pass: ReadPass<ClaudeCodeDrainOutcome>,
}

impl ClaudeCodeSource {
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
        let root = match crate::harness_paths::claude_code(env) {
            Ok(path) => ClaudeCodeRoot::Path(path),
            Err(error) => ClaudeCodeRoot::Unresolved(error.to_string()),
        };
        Self {
            root,
            quiet_window_ms: CLAUDE_CODE_QUIET_WINDOW_MS,
            cache: Mutex::new(ClaudeCodeCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// HOME-only fixture layout keeps existing drain/health tests independent of
    /// process variables. Production discovery uses `from_env` instead.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn from_home(home: Option<OsString>) -> Self {
        let root = match home {
            Some(home) if Path::new(&home).is_absolute() => {
                ClaudeCodeRoot::Path(PathBuf::from(home).join(".claude/projects"))
            }
            Some(home) => ClaudeCodeRoot::Unresolved(format!(
                "HOME is relative ({home:?}); refusing to resolve the Claude Code projects root"
            )),
            None => ClaudeCodeRoot::Unresolved(
                "HOME is unset; cannot resolve the Claude Code projects root".to_string(),
            ),
        };
        Self {
            root,
            quiet_window_ms: CLAUDE_CODE_QUIET_WINDOW_MS,
            cache: Mutex::new(ClaudeCodeCache::default()),
            pass: ReadPass::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn at(root: impl Into<PathBuf>) -> Self {
        Self {
            root: ClaudeCodeRoot::Path(root.into()),
            quiet_window_ms: CLAUDE_CODE_QUIET_WINDOW_MS,
            cache: Mutex::new(ClaudeCodeCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// Read every session file from where the last drain stopped and commit
    /// the calls that completed. A file that cannot be read keeps its old resume
    /// point and does not hold back the others. Setting `stop` abandons the drain between
    /// files or between events and returns `SourceDrainError::Stopped`; only the
    /// batch it hits is rolled back.
    pub(crate) fn drain(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<ClaudeCodeDrainOutcome, SourceDrainError> {
        self.drain_in_lane(state, recorded_at_ms, stop, DrainMode::Full)
    }

    fn drain_in_lane(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
        mode: DrainMode,
    ) -> Result<ClaudeCodeDrainOutcome, SourceDrainError> {
        if mode.is_full() {
            self.pass.begin_drain();
        }
        let root = match &self.root {
            ClaudeCodeRoot::Path(root) => root,
            ClaudeCodeRoot::Unresolved(reason) => {
                mode.ensure_runtime(state, CLAUDE_CODE_SOURCE_KEY)?;
                return Err(reason.clone().into());
            }
        };

        if mode.is_full() {
            match astrocyte_readers::read_io::metadata(root) {
                Ok(_) => {
                    crate::refresher::harness_drain::record_source_discovery(
                        state,
                        CLAUDE_CODE_SOURCE_KEY,
                        root.display(),
                        true,
                    );
                    mode.ensure_runtime(state, CLAUDE_CODE_SOURCE_KEY)?;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    crate::refresher::harness_drain::record_source_discovery(
                        state,
                        CLAUDE_CODE_SOURCE_KEY,
                        root.display(),
                        false,
                    );
                    mode.remove_runtime(state, CLAUDE_CODE_SOURCE_KEY)?;
                    *self
                        .cache
                        .lock()
                        .map_err(|_| "Claude Code cache lock poisoned".to_owned())? =
                        ClaudeCodeCache::default();
                    self.pass.reset();
                    return Ok(ClaudeCodeDrainOutcome {
                        root_absent: true,
                        ..ClaudeCodeDrainOutcome::default()
                    });
                }
                Err(error) => {
                    mode.ensure_runtime(state, CLAUDE_CODE_SOURCE_KEY)?;
                    return Err(format!(
                        "inspect Claude Code projects root {}: {error}",
                        root.display()
                    )
                    .into());
                }
            }
        }
        with_cache(&self.cache, "Claude Code", |cache| {
            let mut files = if mode.is_full() {
                jsonl_files(root)
                    .map(|files| files.into_iter().map(|(path, _)| path).collect())
                    .map_err(|error| projects_root_error(root, &error))?
            } else {
                cache.windows.hot_paths(recorded_at_ms)
            };
            if mode.is_full() {
                cache.history.retain_unread(
                    state,
                    CLAUDE_CODE_SOURCE_KEY,
                    READER_VERSION,
                    recorded_at_ms,
                    &mut files,
                    &[],
                    stop,
                )?;
            }
            let mut reader = ClaudeCodeFiles {
                state,
                root,
                cache,
                files: ProjectFiles {
                    recorded_at_ms,
                    quiet_window_ms: self.quiet_window_ms,
                    work_class: None,
                    stop,
                    mode,
                    options: ClaudeFileOptions::default(),
                    unreadable: UnreadableFile::ReadOthers,
                    before_restart: None,
                    payer: None,
                    track_checkpoints: true,
                },
            };
            read_in_batches(&mut reader, self.pass.lane(mode), &files, stop)
        })
    }
}

fn projects_root_error(root: &Path, error: &std::io::Error) -> String {
    format!("read Claude Code projects root {}: {error}", root.display())
}

struct ClaudeCodeFiles<'a> {
    state: &'a SharedState,
    root: &'a Path,
    cache: &'a mut ClaudeCodeCache,
    files: ProjectFiles<'a, 'static, 'static>,
}

impl BatchReader for ClaudeCodeFiles<'_> {
    type Batch = ClaudeCodeBatch;
    type Outcome = ClaudeCodeDrainOutcome;
    type Written = ();

    fn never_read(&self, path: &Path) -> bool {
        self.cache.windows.get(path).is_none()
    }

    fn read_file(
        &mut self,
        path: &Path,
        part: PartLimit,
        batch: &mut ClaudeCodeBatch,
        outcome: &mut ClaudeCodeDrainOutcome,
    ) -> Result<FilePart, SourceDrainError> {
        let read = self.files.read(path, part, self.cache, batch, outcome)?;
        if matches!(read, FileRead::Replaced(FilePart::MoreToRead)) {
            return Ok(FilePart::MoreToRead);
        }
        let depth = path
            .strip_prefix(self.root)
            .expect("listed path below root")
            .components()
            .count()
            .saturating_sub(1);
        *outcome.files_by_depth.entry(depth).or_default() += 1;
        Ok(FilePart::Finished)
    }

    fn records(batch: &ClaudeCodeBatch) -> usize {
        batch.requests.len() + batch.set_aside.len()
    }

    fn write(
        &mut self,
        batch: &mut ClaudeCodeBatch,
        outcome: &mut ClaudeCodeDrainOutcome,
        more_to_read: bool,
    ) -> Result<(), SourceDrainError> {
        let coverage = Coverage::of(more_to_read, !outcome.read_errors.is_empty());
        let stop = self.files.stop;
        record_requests_with_coverage(
            self.state,
            CLAUDE_CODE_SOURCE_KEY,
            &batch.requests,
            &batch.set_aside,
            self.files.recorded_at_ms,
            outcome,
            &|| stop.load(Ordering::Relaxed),
            self.files.mode,
            None,
            coverage,
            Some(super::harness_drain::file_history::SaveFiles {
                history: &mut self.cache.history,
                changes: &batch.files.checkpoints,
                now: self.files.recorded_at_ms,
            }),
        )
    }

    fn adopt(&mut self, batch: ClaudeCodeBatch, (): ()) {
        for transaction in batch.transactions {
            transaction.commit();
        }
        self.cache.adopt(batch.files, self.files.mode);
    }

    fn roll_back(&mut self, batch: ClaudeCodeBatch) {
        batch.roll_back();
    }

    fn complete(&mut self, files: &[PathBuf]) {
        if self.files.mode.is_full() {
            self.cache.retain_files(&files.iter().collect());
        }
    }
}

#[must_use = "resolve staged history transactions after the ledger write"]
pub(crate) struct ClaudeCodeRead {
    pub(crate) outcome: ClaudeCodeDrainOutcome,
    pub(crate) requests: Vec<EventRecordRequest>,
    pub(crate) completed_at_ms: HashMap<String, Option<i64>>,
    pub(crate) early_stops: HashSet<usize>,
    pub(crate) set_aside: Vec<crate::refresher::SetAsideRecord>,
    pub(crate) cache: ClaudeCodeCache,
    pub(crate) transactions: Vec<ReadTransaction>,
}

/// Files read from a projects directory and not yet recorded.
#[derive(Default)]
struct ClaudeCodeBatch {
    files: StagedFiles<Arc<ClaudeResumePoint>>,
    requests: Vec<EventRecordRequest>,
    completed_at_ms: HashMap<String, Option<i64>>,
    early_stops: HashSet<usize>,
    set_aside: Vec<crate::refresher::SetAsideRecord>,
    /// Call histories changed by these files, until their write commits.
    transactions: Vec<ReadTransaction>,
}

impl ClaudeCodeBatch {
    fn roll_back(self) {
        for transaction in self.transactions.into_iter().rev() {
            transaction.rollback();
        }
    }
}

/// Read a whole Claude projects directory at once, returning proposed file
/// offsets and call state separately so failed ledger commits cannot skip calls
/// on the next drain. The returned cache holds the state of every file read or
/// kept.
#[allow(clippy::too_many_arguments)]
pub(crate) fn read_projects(
    root: &Path,
    previous: &ClaudeCodeCache,
    recorded_at_ms: i64,
    quiet_window_ms: i64,
    work_class: Option<&str>,
    stop: &AtomicBool,
    mode: DrainMode,
    options: ClaudeFileOptions,
    unreadable: UnreadableFile,
    before_restart: Option<&mut dyn FnMut(bool) -> std::io::Result<u64>>,
    payer: Option<ClaudePayer<'_>>,
) -> Result<ClaudeCodeRead, SourceDrainError> {
    let files = jsonl_files(root).map_err(|error| projects_root_error(root, &error))?;
    let mut reader = ProjectFiles {
        recorded_at_ms,
        quiet_window_ms,
        work_class,
        stop,
        mode,
        options,
        unreadable,
        before_restart,
        payer,
        track_checkpoints: false,
    };
    let mut batch = ClaudeCodeBatch::default();
    let mut outcome = ClaudeCodeDrainOutcome::default();
    for (path, depth) in files {
        *outcome.files_by_depth.entry(depth).or_default() += 1;
        let read = if stop.load(Ordering::Relaxed) {
            Err(SourceDrainError::Stopped)
        } else {
            reader.read(
                &path,
                PartLimit::WHOLE_FILE,
                previous,
                &mut batch,
                &mut outcome,
            )
        };
        match read {
            Ok(FileRead::Replaced(_)) => {}
            Ok(FileRead::Kept) => {
                let next = &mut batch.files.next;
                keep_file_state(
                    path.clone(),
                    previous.resume.get(&path).cloned(),
                    previous.windows.get(&path),
                    &mut next.resume,
                    &mut next.windows,
                );
            }
            Err(error) => {
                batch.roll_back();
                return Err(error);
            }
        }
    }
    Ok(ClaudeCodeRead {
        outcome,
        requests: batch.requests,
        completed_at_ms: batch.completed_at_ms,
        early_stops: batch.early_stops,
        set_aside: batch.set_aside,
        cache: batch.files.next,
        transactions: batch.transactions,
    })
}

/// What one visit does to a file's resume state.
enum FileRead {
    /// Not due, or not readable now: the earlier state stands.
    Kept,
    /// The batch holds the new state, after a whole file or a part of it.
    Replaced(FilePart),
}

/// How to read each file of one projects directory.
struct ProjectFiles<'a, 'r, 'p> {
    recorded_at_ms: i64,
    quiet_window_ms: i64,
    work_class: Option<&'a str>,
    stop: &'a AtomicBool,
    mode: DrainMode,
    options: ClaudeFileOptions,
    unreadable: UnreadableFile,
    before_restart: Option<&'r mut (dyn FnMut(bool) -> std::io::Result<u64> + 'r)>,
    payer: Option<ClaudePayer<'p>>,
    track_checkpoints: bool,
}

impl ProjectFiles<'_, '_, '_> {
    fn read(
        &mut self,
        path: &Path,
        part: PartLimit,
        previous: &ClaudeCodeCache,
        batch: &mut ClaudeCodeBatch,
        outcome: &mut ClaudeCodeDrainOutcome,
    ) -> Result<FileRead, SourceDrainError> {
        let (mode, now, stop) = (self.mode, self.recorded_at_ms, self.stop);
        let evidence_before = batch.set_aside.len();
        let stat = match crate::refresher::harness_drain::FileStat::read_in_lane(path, mode) {
            Ok(stat) => stat,
            Err(error) => {
                if self.track_checkpoints {
                    batch.files.checkpoints.insert(path.to_path_buf(), None);
                }
                let reason = format!("stat Claude Code session {}: {error}", path.display());
                return self.unreadable(reason, outcome);
            }
        };
        let window = previous.windows.get(path);
        if !mode.is_full() && previous.skipped_by_fast_lane(path, &stat, now) {
            return Ok(FileRead::Kept);
        }
        let point = previous.resume.get(path);
        if point.is_some() && window.is_some_and(|window| window.defer(path, &stat, now)) {
            return Ok(FileRead::Kept);
        }
        let previous_offset = point.map(|point| point.offset());
        let file_options = self.options;
        let cutoff = &mut self.options.imported_through_bytes;
        let mut observed_len = stat.len;
        let mut refresh = self.before_restart.as_mut().map(|refresh| {
            |len| {
                *cutoff = refresh(point.is_none())?;
                // The scheduling stat may describe the old journal.
                observed_len = len;
                Ok(*cutoff)
            }
        });
        let (parse, transaction) = parse_claude_file_part_with_payer(
            path,
            point.map(|point| ClaudeResumePoint::clone(point)),
            ClaudePrefixCheck::Window,
            now,
            self.quiet_window_ms,
            file_options,
            stop,
            refresh.as_mut().map(|refresh| refresh as &mut _),
            part,
            self.payer.as_mut(),
        );
        if let Some(reason) = parse.io_error {
            // Undo this file's staged call history at once, so its old resume
            // point is usable again whatever happens to the other files.
            transaction.rollback();
            if self.track_checkpoints {
                batch.files.checkpoints.insert(path.to_path_buf(), None);
            }
            if stop.load(Ordering::Relaxed) {
                return Err(SourceDrainError::Stopped);
            }
            let reason = format!("read Claude Code session file {}: {reason}", path.display());
            return self.unreadable(reason, outcome);
        }
        batch.transactions.push(transaction);
        batch.files.paths.push(path.to_path_buf());
        let next = &mut batch.files.next;
        let offset = parse.resume.as_ref().map(ClaudeResumePoint::offset);
        if self.options.final_tail && offset.is_none_or(|offset| offset < observed_len) {
            return Err(format!(
                "Claude Code done file {} was not read through its observed length",
                path.display()
            )
            .into());
        }
        if let Some(range) = parse.rejected_tail {
            batch.set_aside.push(crate::refresher::SetAsideRecord {
                locator: format!("{path:?}:bytes:{}..{}", range.start, range.end),
                reason: "Claude Code final record could not be decoded".into(),
                spending_missing: true,
            });
        }
        next.windows.insert(
            path.to_path_buf(),
            crate::refresher::harness_drain::WindowSchedule::after_read(
                window,
                stat.clone(),
                now,
                parse.resumed && offset == previous_offset,
                offset == Some(observed_len) && parse.pending_calls == 0,
            ),
        );
        batch
            .set_aside
            .extend(parse.set_aside.into_iter().map(|(line, reason)| {
                crate::refresher::SetAsideRecord {
                    locator: format!("{path:?}:line:{line}"),
                    reason,
                    spending_missing: true,
                }
            }));
        if parse.more {
            next.unfinished.insert(path.to_path_buf());
        } else {
            outcome.files_read += 1;
            outcome.files_resumed += usize::from(parse.resumed);
            outcome.calls_pending += parse.pending_calls;
        }
        outcome.hashed_bytes += parse.hashed_bytes;
        add_counts(&mut outcome.counts, &parse.counts);
        if parse.counts.unknown_parts > 0 {
            tracing::warn!(
                target: "drain",
                source = CLAUDE_CODE_SOURCE_KEY,
                file = %path.display(),
                entries = parse.counts.unknown_parts,
                "usage.iterations has entries of an unknown type; whether the response's counts include them is unknown"
            );
        }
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
            let completed = call.completed_at_ms;
            let settled = call.settled_by_payer;
            match map_call(call) {
                Ok(mut request) => {
                    request.work_class = self.work_class.map(str::to_owned);
                    if settled {
                        batch.early_stops.insert(batch.requests.len());
                    }
                    batch
                        .completed_at_ms
                        .insert(request.producer_ref.clone(), completed);
                    batch.requests.push(request);
                }
                Err(reason) => batch.set_aside.push(crate::refresher::SetAsideRecord {
                    locator,
                    reason,
                    spending_missing: true,
                }),
            }
        }
        if self.track_checkpoints {
            batch.files.note_checkpoint(
                previous,
                path,
                parse.resumed,
                batch.set_aside.len() != evidence_before,
                !parse.more,
            );
        }
        Ok(FileRead::Replaced(FilePart::of(parse.more)))
    }

    fn unreadable(
        &self,
        reason: String,
        outcome: &mut ClaudeCodeDrainOutcome,
    ) -> Result<FileRead, SourceDrainError> {
        if self.unreadable == UnreadableFile::FailRead {
            return Err(reason.into());
        }
        outcome.read_errors.push(reason);
        Ok(FileRead::Kept)
    }
}

impl crate::refresher::harness_drain::HarnessSource for ClaudeCodeSource {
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
        CLAUDE_CODE_SOURCE_KEY
    }

    fn flush_history(&self, state: &SharedState) -> Result<(), String> {
        self.cache
            .lock()
            .map_err(|_| "claude_code cache lock poisoned".to_owned())?
            .history
            .flush(state, CLAUDE_CODE_SOURCE_KEY)
    }

    fn drain_for_health(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        let outcome = self.drain(state, recorded_at_ms, stop)?;
        let refused = (outcome.quarantined_redeliveries > 0 || outcome.counts.calls_refused > 0)
            .then(|| {
                format!(
                    "{} Claude Code deliveries were quarantined and {} calls were refused",
                    outcome.quarantined_redeliveries, outcome.counts.calls_refused,
                )
            });
        let problems: Vec<_> =
            crate::refresher::harness_drain::read_error_reason(&outcome.read_errors)
                .into_iter()
                .chain(refused)
                .collect();
        Ok((!problems.is_empty()).then(|| problems.join("; ")))
    }
}

fn add_counts(total: &mut ClaudeParseCounts, add: &ClaudeParseCounts) {
    total.lines += add.lines;
    total.skipped_lines += add.skipped_lines;
    total.usage_records += add.usage_records;
    total.records_without_request_id += add.records_without_request_id;
    total.records_with_unidentified_usage += add.records_with_unidentified_usage;
    total.records_keyed_by_message_id += add.records_keyed_by_message_id;
    total.synthetic_records += add.synthetic_records;
    total.calls_refused += add.calls_refused;
    total.calls_refused_after_emission += add.calls_refused_after_emission;
    total.replayed_records += add.replayed_records;
    total.replay_only_calls += add.replay_only_calls;
    total.unknown_parts += add.unknown_parts;
    total.unreadable_parts += add.unreadable_parts;
}

/// JSONL files and directory depths, preserving project/subagent ordering.
fn jsonl_files(root: &Path) -> std::io::Result<Vec<(PathBuf, usize)>> {
    crate::refresher::harness_drain::files_with_depth(root, &|path| {
        path.extension()
            .is_some_and(|extension| extension == "jsonl")
    })
}

pub(crate) fn map_call(call: ClaudeCodeCall) -> Result<EventRecordRequest, String> {
    // Role and unit follow the vocabulary `thalamus` events already use for
    // the same traffic, so one population is not described two ways. Kind
    // and source follow the other session readers: `billed` counters, with
    // the source naming the transcript field they came from.
    let usage = &call.usage;
    let field = if call.part_of.is_some() {
        "usage.iterations"
    } else {
        "usage"
    };
    let writes = if usage.split_from_turns {
        "usage.iterations"
    } else {
        field
    };
    let message_entries = (call.turns > 1).then_some(u32::from(call.turns));
    let measurements = [
        ("input", "token", "input_tokens", usage.input),
        ("output", "token", "output_tokens", usage.output),
        (
            "cache_read",
            "token",
            "cache_read_input_tokens",
            usage.cache_read,
        ),
        (
            "cache_write",
            "token_cache_5m",
            "cache_creation.ephemeral_5m_input_tokens",
            usage.cache_write_5m,
        ),
        (
            "cache_write",
            "token_cache_1h",
            "cache_creation.ephemeral_1h_input_tokens",
            usage.cache_write_1h,
        ),
        // Only when the record had no 5m/1h split: stored without a lifetime,
        // like the other session readers' cache writes, rather than guessed.
        (
            "cache_write",
            "token",
            "cache_creation_input_tokens",
            usage.cache_write_unsplit,
        ),
        // Claude Code reports no separate reasoning count; none is invented.
    ]
    .into_iter()
    // The join supplies these measurements; a partial transcript value cannot
    // refuse a call that already has readable authoritative counts.
    .filter(|_| !call.settled_by_payer)
    .filter_map(|(role, unit, source, quantity)| {
        let field = if role == "cache_write" { writes } else { field };
        quantity.map(|quantity| (role, unit, format!("{field}.{source}"), quantity))
    })
    .map(|(role, unit, source, quantity)| {
        crate::refresher::harness_drain::measurement_with_unit(role, unit, &source, Some(quantity))
            .map_err(|error| format!("Claude Code {error}"))
    })
    .collect::<Result<Vec<_>, String>>()?;

    let provider = call
        .model
        .as_deref()
        .and_then(inferred_provider_from_model)
        .map(str::to_string);
    Ok(TranscriptCall {
        app: TranscriptApp::ClaudeCode,
        producer_ref: call.call_key,
        project_root: call.project_root,
        session: call.session_id,
        work_class: None,
        occurred_at_ms: call.occurred_at_ms,
        // Claude Code's stop_reason verbatim; absent for an interrupted call. A
        // call inside a response has none: the reason is the response's own.
        terminal_status: call.stop_reason.clone().filter(|_| call.part_of.is_none()),
        // Absent for a call keyed by its message id: a message id is not a
        // request id. Absent for a call inside a response too: the response has
        // the id, and an event is looked up by it.
        vendor_request_id: call.request_id,
        provider,
        model: call.model,
        measurements,
        step_detail: astrocyte_core::ingest::StepDetail {
            message_id: call.message_id.filter(|id| !id.is_empty()),
            served_mode: call.speed,
            // The number of turns is stored only beside the stop reason, which the
            // pages take from here or from the event alike.
            finish: call.stop_reason.filter(|_| message_entries.is_some()),
            message_entries,
            ..Default::default()
        },
    }
    .into())
}

pub(crate) struct ClaudePayerWait<'a> {
    pub(crate) queue: &'a mut WaitQueue,
    pub(crate) calls: &'a [WaitingCall],
    pub(crate) early_stops: &'a HashSet<usize>,
}

/// Record every request in one transaction, skipping calls the `thalamus`
/// gateway already recorded.
///
/// Identity is per producer, so without the skip a call the gateway captured
/// on the wire would become a second event here. The gateway's events are
/// immutable and stay; the transcript's copy is the one not recorded.
/// `payer_wait` is supplied only for THALAMUS's sessions. Its queue holds
/// completed calls still waiting for the THALAMUS payer row that says who paid.
/// In the same transaction, each queued or newly read call is recorded once
/// its payer row has arrived or its wait has run out, and the rest stay queued.
/// The caller's queue is replaced with the remaining calls only after that
/// transaction commits.
#[allow(clippy::too_many_arguments)]
pub(crate) fn record_requests_in_lane(
    state: &SharedState,
    source_key: &str,
    requests: &[EventRecordRequest],
    set_aside: &[crate::refresher::SetAsideRecord],
    recorded_at_ms: i64,
    outcome: &mut ClaudeCodeDrainOutcome,
    stop_requested: &dyn Fn() -> bool,
    mode: DrainMode,
    payer_wait: Option<ClaudePayerWait<'_>>,
) -> Result<(), SourceDrainError> {
    let coverage = Coverage::of(false, !outcome.read_errors.is_empty());
    record_requests_with_coverage(
        state,
        source_key,
        requests,
        set_aside,
        recorded_at_ms,
        outcome,
        stop_requested,
        mode,
        payer_wait,
        coverage,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn record_requests_with_coverage(
    state: &SharedState,
    source_key: &str,
    requests: &[EventRecordRequest],
    set_aside: &[crate::refresher::SetAsideRecord],
    recorded_at_ms: i64,
    outcome: &mut ClaudeCodeDrainOutcome,
    stop_requested: &dyn Fn() -> bool,
    mode: DrainMode,
    payer_wait: Option<ClaudePayerWait<'_>>,
    coverage: Coverage,
    save_files: Option<super::harness_drain::file_history::SaveFiles<'_>>,
) -> Result<(), SourceDrainError> {
    let payer_has_work = payer_wait
        .as_ref()
        .is_some_and(|wait| !wait.queue.is_empty() || !wait.calls.is_empty());
    if !save_files.as_ref().is_some_and(|files| files.has_work())
        && !payer_has_work
        && !mode.has_work(requests.len(), set_aside.len())
    {
        return Ok(());
    }
    let copy_policy = Source::from_key(source_key)
        .map_or(CopyPolicy::RecordedReference, |source| {
            source.rules().copies
        });
    let mut stopped = false;
    let committed = mode.write_files(state, source_key, save_files, |tx| {
        if requests.is_empty() && stop_requested() {
            stopped = true;
            return Err("Claude Code ingest stopped".into());
        }
        let newly_seen = crate::refresher::harness_drain::record_set_aside_in_tx(
            tx,
            source_key,
            set_aside,
            recorded_at_ms,
        )?;
        let resolution = payer_wait
            .as_ref()
            .map(|wait| {
                wait.queue.resolve_with_early_stops(
                    tx,
                    "claude-code",
                    wait.calls,
                    recorded_at_ms,
                    super::thalamus_payer_join::snapshot_wait_enabled(state),
                    super::thalamus_payer_join::PayerReads::of(state),
                    wait.early_stops,
                )
            })
            .transpose()?;
        let requests = resolution
            .as_ref()
            .map_or(requests, |(resolved, _)| resolved.ready.as_slice());
        let mut dispositions = Vec::with_capacity(requests.len());
        let mut thalamus_skips = 0usize;
        let mut copies_skipped = 0usize;
        let mut quarantined_refs = BTreeSet::new();
        for (index, request) in requests.iter().enumerate() {
            if stop_requested() {
                stopped = true;
                return Err("Claude Code ingest stopped".to_string());
            }
            let recorded_by_gateway: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM usage_event
                                   WHERE producer=?1 AND vendor_request_id=?2)",
                    params![THALAMUS_PRODUCER, request.vendor_request_id],
                    |row| row.get(0),
                )
                .map_err(|error| format!("look up thalamus overlap: {error}"))?;
            if recorded_by_gateway {
                thalamus_skips += 1;
                continue;
            }
            // THALAMUS can copy earlier history into a private session. The
            // original event and its labels stand, even when its copy has a
            // different owner. Check identity in the recording transaction.
            if copy_policy == CopyPolicy::DeclaredEventId {
                let id = astrocyte_core::fact::event_id(
                    &request.producer,
                    request.producer_lineage.as_deref(),
                    &request.producer_ref,
                )
                .map_err(|e| format!("derive Claude Code identity: {e:?}"))?;
                let recorded: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM usage_event WHERE event_id=?1)",
                        [&id],
                        |row| row.get(0),
                    )
                    .map_err(|e| e.to_string())?;
                if recorded {
                    dispositions.push(astrocyte_core::ingest::RecordDisposition::ExactRedelivery);
                    continue;
                }
            } else if copy_policy == CopyPolicy::RecordedReference
                && astrocyte_core::ingest::copies_recorded_event(tx, request)
                    .map_err(|error| format!("look for a copied Claude Code call: {error:?}"))?
            {
                // Branching a chat (`/branch`, `/fork`, `--fork-session`) writes
                // its lines again under a new session, with the same request ids.
                // Whichever chat is read first keeps the call.
                copies_skipped += 1;
                continue;
            }
            super::thalamus_payer_source::link_part_to_run(tx, request)?;
            let result = state
                .record_call_in_tx(tx, request, recorded_at_ms, CallDelivery::Transcript)
                .map_err(|error| {
                    format!("record Claude Code event: {:?}", IngestError::from(error))
                })?;
            if result.disposition
                == astrocyte_core::ingest::RecordDisposition::QuarantinedRedelivery
            {
                quarantined_refs.insert(request.producer_ref.clone());
            }
            if result.disposition == astrocyte_core::ingest::RecordDisposition::Recorded
                && resolution
                    .as_ref()
                    .is_some_and(|(_, early_ready)| early_ready.contains(&index))
            {
                super::thalamus_payer_source::count_coverage(
                    tx,
                    CLAUDE_RESPONSE_SETTLED_EARLY,
                    &result.event_id,
                )?;
            }
            dispositions.push(result.disposition);
        }
        let mark = mode.is_full().then(|| {
            crate::refresher::harness_drain::progress_mark(
                source_key,
                "Claude Code",
                recorded_at_ms,
                coverage,
            )
        });
        Ok((
            (
                dispositions,
                (thalamus_skips, copies_skipped),
                newly_seen,
                quarantined_refs,
                resolution,
            ),
            mark,
        ))
    });
    let (dispositions, skips, newly_seen, quarantined_refs, resolution) = match committed {
        Ok(committed) => committed,
        Err(_) if stopped => return Err(SourceDrainError::Stopped),
        Err(reason) => return Err(SourceDrainError::Failed(reason)),
    };
    let (thalamus_skips, copies_skipped) = skips;
    outcome.thalamus_skips += thalamus_skips;
    outcome.copies_skipped += copies_skipped;
    log_skipped(source_key, copies_skipped);
    let tally = crate::refresher::harness_drain::RecordTally::from_dispositions(dispositions);
    crate::refresher::harness_drain::note_committed(
        state,
        source_key,
        recorded_at_ms,
        &newly_seen,
        tally.recorded,
    );
    outcome.rows_recorded += tally.recorded;
    outcome.exact_redeliveries += tally.exact_redeliveries;
    if let (Some(wait), Some((resolved, _))) = (payer_wait, resolution) {
        outcome.exact_redeliveries += resolved.already_recorded;
        *wait.queue = resolved.next;
        state.set_payer_waiting(source_key, wait.queue.len());
        thalamus_payer_join::warn_overflow(source_key, resolved.overflowed);
    }
    outcome.quarantined_redeliveries += tally.quarantined_redeliveries;
    outcome.quarantined_refs.extend(quarantined_refs);
    Ok(())
}

#[cfg(test)]
#[path = "claude_code_parts_tests.rs"]
mod parts_tests;

// Test fixtures use a fixed prefix window and a small number of lines.
#[allow(clippy::cast_possible_truncation)]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::refresher::run_iteration_with_claude_code;
    use crate::state::test_state;
    use astrocyte_readers::sessions::claudecode::CLAUDE_PREFIX_WINDOW_BYTES;
    use std::collections::BTreeSet;
    use tempfile::TempDir;

    static NEVER_STOP: AtomicBool = AtomicBool::new(false);

    #[test]
    fn history_scaling_claude_fast_cycles_share_untouched_file_points() {
        let temp = TempDir::new().unwrap();
        let cold = write_file(
            temp.path(),
            "project/cold.jsonl",
            &record("cold", 1, Some("end_turn"), CWD),
        );
        let hot = write_file(
            temp.path(),
            "project/hot.jsonl",
            &record("hot", 1, Some("end_turn"), CWD),
        );
        let state = test_state();
        let source = ClaudeCodeSource::at(temp.path());
        assert_eq!(drain(&source, &state, 100).rows_recorded, 2);
        let point = Arc::clone(&source.cache.lock().unwrap().resume[&cold]);
        astrocyte_readers::sessions::claudecode::take_history_copies();
        let idle = source
            .drain_in_lane(&state, 101, &NEVER_STOP, DrainMode::Fast)
            .unwrap();
        assert_eq!(idle.calls_emitted, 0);
        assert!(Arc::ptr_eq(
            &point,
            &source.cache.lock().unwrap().resume[&cold]
        ));
        assert_eq!(
            astrocyte_readers::sessions::claudecode::take_history_copies(),
            0
        );
        append(&hot, &record("new", 2, Some("end_turn"), CWD));
        let next = source
            .drain_in_lane(&state, 102, &NEVER_STOP, DrainMode::Fast)
            .unwrap();
        assert_eq!(next.rows_recorded, 1);
        assert!(Arc::ptr_eq(
            &point,
            &source.cache.lock().unwrap().resume[&cold]
        ));
        assert_eq!(
            astrocyte_readers::sessions::claudecode::take_history_copies(),
            1
        );
        assert_eq!(
            source.cache.lock().unwrap().resume[&hot].offset(),
            fs::metadata(&hot).unwrap().len()
        );
        assert_eq!(
            event_refs(&state),
            BTreeSet::from(["cold".into(), "hot".into(), "new".into()])
        );
    }

    #[test]
    fn unread_claude_code_records_degrade_health_although_the_drain_succeeds() {
        let temp = TempDir::new().unwrap();
        let mut text = record("good", 5, Some("end_turn"), CWD);
        for index in 0..10 {
            // One more than the ledger can store.
            text += &record(&format!("bad{index}"), 1_u64 << 63, Some("end_turn"), CWD);
        }
        write_file(temp.path(), "project/session.jsonl", &text);
        let state = test_state();
        let source = ClaudeCodeSource::at(temp.path());
        run_iteration_with_claude_code(&state, &[], &source, &NEVER_STOP);
        assert_eq!(event_refs(&state), BTreeSet::from(["good".into()]));
        crate::refresher::harness_drain::assert_set_aside(&state, "claude-code", 10);
        assert_eq!(state.producer_degraded_reason("claude-code"), None);
        let reason = |at| state.public_projection().health(at).degraded_reason;
        assert!(reason(crate::state::now_ms())
            .unwrap()
            .contains("Claude Code: 10 of 11 new records in the last hour could not be read"));
    }

    #[test]
    fn set_aside_claude_overflow_keeps_good_calls_and_resume() {
        let temp = TempDir::new().unwrap();
        let path = write_file(
            temp.path(),
            "project/session.jsonl",
            &record("before", 5, Some("end_turn"), CWD),
        );
        let state = test_state();
        let source = ClaudeCodeSource::at(temp.path());
        drain(&source, &state, 100);
        append(&path, &record("bad", 1_u64 << 63, Some("end_turn"), CWD));
        append(&path, &record("after", 7, Some("end_turn"), CWD));
        let committed_offset = source.cache.lock().unwrap().resume[&path].offset();
        state.with_conn(|conn| conn.execute_batch("CREATE TRIGGER refuse_evidence BEFORE INSERT ON set_aside_record BEGIN SELECT RAISE(ABORT,'test failure'); END;").map_err(|e| e.to_string())).unwrap();
        assert!(source.drain(&state, 200, &NEVER_STOP).is_err());
        assert_eq!(event_refs(&state), BTreeSet::from(["before".into()]));
        assert_eq!(
            source.cache.lock().unwrap().resume[&path].offset(),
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
                BTreeSet::from(["before".into(), "after".into()])
            );
            assert_eq!(
                source.cache.lock().unwrap().resume[&path].offset(),
                fs::metadata(&path).unwrap().len()
            );
            crate::refresher::harness_drain::assert_set_aside(&state, "claude-code", 1);
        }
    }

    #[test]
    fn set_aside_good_claude_rows_are_byte_identical() {
        let temp = TempDir::new().unwrap();
        write_file(
            temp.path(),
            "project/session.jsonl",
            &(record("before", 5, Some("end_turn"), CWD)
                + &record("after", 7, Some("end_turn"), CWD)),
        );
        let state = test_state();
        drain(&ClaudeCodeSource::at(temp.path()), &state, 100);
        crate::refresher::harness_drain::assert_good_snapshot(
            &state,
            "claude-code",
            "b585886201701b5b0e2e3419fc7384183129d4719dbb026de0591cc8082f8665",
        );
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_claude_code_file_degrades_and_retains_resume() {
        use std::os::unix::fs::PermissionsExt;
        let temp = TempDir::new().unwrap();
        let path = write_file(
            temp.path(),
            "project/session.jsonl",
            &record("before", 5, Some("end_turn"), CWD),
        );
        let state = test_state();
        let source = ClaudeCodeSource::at(temp.path());
        drain(&source, &state, 100);
        let offset = source.cache.lock().unwrap().resume[&path].offset();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o0)).unwrap();
        assert!(
            fs::File::open(&path).is_err(),
            "permission fixture must be unreadable"
        );
        run_iteration_with_claude_code(&state, &[], &source, &NEVER_STOP);
        assert!(state.producer_degraded_reason("claude-code").is_some());
        assert_eq!(source.cache.lock().unwrap().resume[&path].offset(), offset);
        assert_eq!(event_refs(&state), BTreeSet::from(["before".into()]));
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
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
                     WHERE source_key='claude-code'",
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
    fn unreadable_claude_code_file_is_reported_and_retried_while_others_record() {
        for (fails_at, expected) in [
            ("stat", "stat Claude Code session"),
            ("read", "read Claude Code session"),
        ] {
            let temp = TempDir::new().unwrap();
            let bad = write_file(
                temp.path(),
                "project/a.jsonl",
                &record("bad-1", 5, Some("end_turn"), CWD),
            );
            let added = record("bad-2", 6, Some("end_turn"), CWD);
            let good_name = "project/b.jsonl";
            let good = record("good", 7, Some("end_turn"), CWD);
            let state = test_state();
            let source = ClaudeCodeSource::at(temp.path());
            assert_eq!(drain(&source, &state, 100).rows_recorded, 1);
            let offset = source.cache.lock().unwrap().resume[&bad].offset();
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
                assert_eq!(source.cache.lock().unwrap().resume[&bad].offset(), offset);
                assert_eq!(last_success(&state), (100, true));
            }
            assert_eq!(
                event_refs(&state),
                BTreeSet::from(["bad-1".into(), "good".into()])
            );

            run_iteration_with_claude_code(&state, &[], &source, &NEVER_STOP);
            let reason = state.producer_degraded_reason("claude-code").unwrap();
            assert!(reason.contains(&bad.display().to_string()), "{reason}");

            set_mode(&bad, 0o600);
            let retried = drain(&source, &state, 400);
            assert!(retried.read_errors.is_empty());
            assert_eq!((retried.rows_recorded, retried.exact_redeliveries), (1, 0));
            assert_eq!(
                event_refs(&state),
                BTreeSet::from(["bad-1".into(), "bad-2".into(), "good".into()])
            );
            assert_eq!(last_success(&state), (400, false));
            run_iteration_with_claude_code(&state, &[], &source, &NEVER_STOP);
            assert!(state.producer_degraded_reason("claude-code").is_none());
        }
    }

    const WINDOW: i64 = CLAUDE_CODE_QUIET_WINDOW_MS;
    const CWD: &str = "/work/a.b-c";

    /// One per-block record of call `request`. Every call carries input 3,
    /// cache read 5, and a 5m/1h cache-write split of 2/5 (flat total 7).
    fn record(request: &str, output: u64, stop: Option<&str>, cwd: &str) -> String {
        let stop = stop.map_or("null".to_string(), |stop| format!("\"{stop}\""));
        format!(
            r#"{{"type":"assistant","timestamp":"2026-09-01T00:00:01.000Z","requestId":"{request}","sessionId":"session-1","cwd":"{cwd}","message":{{"id":"msg_{request}","model":"claude-opus-5","stop_reason":{stop},"usage":{{"input_tokens":3,"output_tokens":{output},"cache_read_input_tokens":5,"cache_creation_input_tokens":7,"cache_creation":{{"ephemeral_5m_input_tokens":2,"ephemeral_1h_input_tokens":5}}}}}}}}"#
        ) + "\n"
    }

    /// Writes `contents` at `root/<relative>` and returns the path.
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

    fn drain(source: &ClaudeCodeSource, state: &SharedState, at: i64) -> ClaudeCodeDrainOutcome {
        source.drain(state, at, &NEVER_STOP).unwrap()
    }

    fn event_refs(state: &SharedState) -> BTreeSet<String> {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare("SELECT producer_ref FROM usage_event WHERE producer='claude-code'")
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

    /// `(terminal_status, project_root, vendor_request_id)` of one event.
    fn event_columns(
        state: &SharedState,
        producer_ref: &str,
    ) -> (Option<String>, Option<String>, Option<String>) {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT terminal_status,project_root,vendor_request_id FROM usage_event
                     WHERE producer='claude-code' AND producer_ref=?1",
                    [producer_ref],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn measurements(state: &SharedState, producer_ref: &str) -> BTreeMap<(String, String), i64> {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT measurement.role,measurement.unit,measurement.quantity_units
                         FROM measurement JOIN usage_event USING(event_key)
                         WHERE usage_event.producer='claude-code'
                           AND usage_event.producer_ref=?1",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([producer_ref], |row| {
                        Ok(((row.get(0)?, row.get(1)?), row.get(2)?))
                    })
                    .map_err(|error| error.to_string())?
                    .collect::<Result<BTreeMap<_, _>, _>>()
                    .map_err(|error| error.to_string());
                rows
            })
            .unwrap()
    }

    fn measured(state: &SharedState, producer_ref: &str, role: &str, unit: &str) -> Option<i64> {
        measurements(state, producer_ref)
            .get(&(role.to_string(), unit.to_string()))
            .copied()
    }

    /// Claude Code writes one record per content block, each carrying the
    /// whole response's usage. Summing them would count the call once per
    /// block; the ledger must hold one event at the per-field maximum.
    #[test]
    fn per_block_copies_of_one_call_become_one_event_at_the_per_field_max() {
        let temp = TempDir::new().unwrap();
        write_file(
            temp.path(),
            "project/session.jsonl",
            &[
                record("req_1", 5, Some("tool_use"), CWD),
                record("req_1", 12, Some("tool_use"), CWD),
                record("req_1", 12, Some("tool_use"), CWD),
            ]
            .concat(),
        );
        let state = test_state();
        let outcome = drain(&ClaudeCodeSource::at(temp.path()), &state, 0);
        assert_eq!(outcome.counts.usage_records, 3);
        assert_eq!(outcome.rows_recorded, 1);
        assert_eq!(event_refs(&state), BTreeSet::from(["req_1".to_string()]));
        assert_eq!(measured(&state, "req_1", "output", "token"), Some(12));
        assert_eq!(measured(&state, "req_1", "input", "token"), Some(3));
        assert_eq!(measured(&state, "req_1", "cache_read", "token"), Some(5));
        crate::step_feed::assert_message_ids_for_test(
            &state,
            "claude-code",
            &[("req_1", "msg_req_1")],
        );
    }

    /// Measured copies only ever grow. A later copy with a lower counter is
    /// the one shape meaning Claude Code changed how it writes usage, so the
    /// call is refused instead of stored at a maximum; other calls ingest.
    #[test]
    fn a_later_copy_with_a_lower_counter_refuses_the_call() {
        let temp = TempDir::new().unwrap();
        write_file(
            temp.path(),
            "project/session.jsonl",
            &[
                record("req_1", 12, None, CWD),
                record("req_1", 5, Some("end_turn"), CWD),
                record("req_2", 4, Some("end_turn"), CWD),
            ]
            .concat(),
        );
        let state = test_state();
        let outcome = drain(&ClaudeCodeSource::at(temp.path()), &state, 0);
        assert_eq!(outcome.counts.calls_refused, 1);
        assert_eq!(outcome.rows_recorded, 1);
        assert_eq!(event_refs(&state), BTreeSet::from(["req_2".to_string()]));
    }

    /// Subagent transcripts carry `stop_reason` only on a call's last copy,
    /// with null on the earlier ones. "Any copy has it" is the completion
    /// rule; requiring it on every copy would leave the call waiting.
    #[test]
    fn a_subagent_call_with_stop_reason_only_on_its_last_copy_is_complete() {
        let temp = TempDir::new().unwrap();
        write_file(
            temp.path(),
            "project/session-1/subagents/agent-a1.jsonl",
            &[
                record("req_1", 5, None, CWD),
                record("req_1", 5, None, CWD),
                record("req_1", 5, Some("tool_use"), CWD),
            ]
            .concat(),
        );
        let state = test_state();
        let outcome = drain(&ClaudeCodeSource::at(temp.path()), &state, 0);
        assert_eq!(outcome.files_by_depth, BTreeMap::from([(3, 1)]));
        assert_eq!(outcome.calls_pending, 0);
        assert_eq!(outcome.rows_recorded, 1);
        assert_eq!(
            event_columns(&state, "req_1").0,
            Some("tool_use".to_string())
        );
    }

    /// A call that never got a stop_reason waits while its file might still
    /// grow, then is ingested exactly once after the file has been quiet for
    /// the window, with no terminal status.
    #[test]
    fn an_interrupted_call_is_ingested_once_after_the_quiet_window_with_null_status() {
        let temp = TempDir::new().unwrap();
        write_file(
            temp.path(),
            "project/session.jsonl",
            &record("req_1", 5, None, CWD),
        );
        let state = test_state();
        let source = ClaudeCodeSource::at(temp.path());

        let first = drain(&source, &state, 1_000);
        assert_eq!((first.rows_recorded, first.calls_pending), (0, 1));
        let just_before = drain(&source, &state, 1_000 + WINDOW - 1);
        assert_eq!(
            (just_before.rows_recorded, just_before.calls_pending),
            (0, 1)
        );

        let quiet = drain(&source, &state, 1_000 + WINDOW);
        assert_eq!((quiet.rows_recorded, quiet.calls_pending), (1, 0));
        assert_eq!(event_columns(&state, "req_1").0, None);

        let later = drain(&source, &state, 1_000 + 3 * WINDOW);
        assert_eq!(later.calls_emitted, 0, "ingested once, never upgraded");
        assert_eq!((later.rows_recorded, later.exact_redeliveries), (0, 0));
    }

    /// A slow-but-live call: its second copy arrives just under one window
    /// after the first. It must still be live then, and complete normally
    /// when the copy with its stop_reason lands. Tightening the window below
    /// this gap ingests it early as interrupted, and the later completion
    /// then quarantines, which reddens this test. The gap is a literal, not
    /// derived from the constant, so changing the constant cannot move the
    /// fixture along with it.
    #[test]
    fn a_call_whose_copies_straddle_a_gap_just_under_the_window_stays_live() {
        const STRADDLING_GAP_MS: i64 = 10 * 60 * 1000 - 1;
        let temp = TempDir::new().unwrap();
        let path = write_file(
            temp.path(),
            "project/session-1/subagents/agent-a1.jsonl",
            &record("req_1", 5, None, CWD),
        );
        let state = test_state();
        let source = ClaudeCodeSource::at(temp.path());
        drain(&source, &state, 1_000);
        let straddling = drain(&source, &state, 1_000 + STRADDLING_GAP_MS);
        assert_eq!(straddling.rows_recorded, 0, "still live inside the window");

        append(&path, &record("req_1", 9, Some("end_turn"), CWD));
        let completed = drain(&source, &state, 1_000 + STRADDLING_GAP_MS);
        let settled = drain(&source, &state, 1_000 + 4 * STRADDLING_GAP_MS);
        assert_eq!(completed.rows_recorded, 1);
        assert_eq!(
            completed.quarantined_redeliveries + settled.quarantined_redeliveries,
            0
        );
        assert_eq!(
            event_columns(&state, "req_1").0,
            Some("end_turn".to_string())
        );
    }

    /// A call the `thalamus` gateway already recorded (joined on its request
    /// id) is skipped, so the same call is not counted twice; the gateway's
    /// event stays. Every recorded event carries its request id.
    #[test]
    fn a_call_already_recorded_by_thalamus_is_skipped() {
        let state = test_state();
        seed_thalamus(&state, &["req_gateway"]);
        let temp = TempDir::new().unwrap();
        write_file(
            temp.path(),
            "project/session.jsonl",
            &[
                record("req_gateway", 5, Some("end_turn"), CWD),
                record("req_local", 5, Some("end_turn"), CWD),
            ]
            .concat(),
        );
        let outcome = drain(&ClaudeCodeSource::at(temp.path()), &state, 0);
        assert_eq!(outcome.calls_emitted, 2);
        assert_eq!(outcome.thalamus_skips, 1);
        assert_eq!(outcome.rows_recorded, 1);
        assert_eq!(
            event_refs(&state),
            BTreeSet::from(["req_local".to_string()])
        );
        assert_eq!(
            event_columns(&state, "req_local").2,
            Some("req_local".to_string())
        );
    }

    #[test]
    fn local_claude_skips_a_branch_only_when_it_restates_the_call() {
        for (copied_output, skipped, quarantined) in [(5, 1, false), (6, 0, true)] {
            let temp = TempDir::new().unwrap();
            let state = test_state();
            let source = ClaudeCodeSource::at(temp.path());
            write_file(
                temp.path(),
                "project/parent.jsonl",
                &record("req_shared", 5, Some("end_turn"), CWD),
            );
            assert_eq!(drain(&source, &state, 0).rows_recorded, 1);
            let copy = record("req_shared", copied_output, Some("end_turn"), CWD)
                .replace("session-1", "session-fork");
            write_file(temp.path(), "project/fork.jsonl", &copy);
            let result = drain(&source, &state, 1);
            assert_eq!((result.rows_recorded, result.copies_skipped), (0, skipped));
            assert_eq!(result.quarantined_refs.contains("req_shared"), quarantined);
            let id = astrocyte_core::fact::event_id("claude-code", None, "req_shared").unwrap();
            let stored = state.with_conn(|conn| {
                conn.query_row(
                    "SELECT session,quantity_units FROM usage_event JOIN measurement USING(event_key)
                     WHERE event_id=?1 AND role='output'",
                    [id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
                ).map_err(|error| error.to_string())
            }).unwrap();
            assert_eq!(stored, ("session-1".into(), 5));
        }
    }

    #[test]
    fn claude_mapper_keeps_the_response_mode_and_the_parts_distinct_identity() {
        use astrocyte_core::ingest::{MeasurementInput, StepDetail};
        use astrocyte_readers::sessions::claudecode::parse_claude_file_resumable;
        use serde_json::{json, Value};

        let temp = TempDir::new().unwrap();
        let mut line: Value =
            serde_json::from_str(&record("req_advised", 5, Some("end_turn"), CWD)).unwrap();
        let usage = &mut line["message"]["usage"];
        let mut main = usage.clone();
        main["type"] = json!("message");
        usage["speed"] = json!("fast");
        usage["iterations"] = json!([main, {
            "type": "advisor_message", "model": "claude-fable-5", "input_tokens": 30, "output_tokens": 4,
        }]);
        let path = write_file(temp.path(), "project/session.jsonl", &format!("{line}\n"));
        let requests: BTreeMap<_, _> =
            parse_claude_file_resumable(&path, None, ClaudePrefixCheck::Full, 1, WINDOW)
                .calls
                .into_iter()
                .map(|call| {
                    let request = map_call(call).unwrap();
                    (request.producer_ref.clone(), request)
                })
                .collect();
        assert_eq!(requests.len(), 2);
        for request in requests.values() {
            assert_eq!(request.producer, "claude-code");
            assert_eq!(request.producer_lineage, None);
            assert_eq!(request.session.as_deref(), Some("session-1"));
            assert_eq!(request.project_root.as_deref(), Some(CWD));
            assert_eq!(request.provider.as_deref(), Some("anthropic"));
            assert_eq!(request.charge_basis, ChargeBasis::Unknown);
            assert_eq!(request.plan_credit, None);
        }
        let response = &requests["req_advised"];
        assert_eq!(response.vendor_request_id.as_deref(), Some("req_advised"));
        assert_eq!(response.terminal_status.as_deref(), Some("end_turn"));
        assert_eq!(
            response.step_detail,
            StepDetail {
                message_id: Some("msg_req_advised".into()),
                served_mode: Some("fast".into()),
                ..StepDetail::default()
            }
        );
        let part = &requests["req_advised:advisor:1"];
        assert_eq!(part.model.as_deref(), Some("claude-fable-5"));
        assert_eq!(part.vendor_request_id, None);
        assert_eq!(part.terminal_status, None);
        assert_eq!(part.step_detail, StepDetail::default());
        assert_eq!(
            part.measurements,
            [
                ("input", "input_tokens", 30),
                ("output", "output_tokens", 4)
            ]
            .map(|(role, source, quantity)| MeasurementInput {
                role: role.into(),
                unit: "token".into(),
                kind: "billed".into(),
                source: format!("usage.iterations.{source}"),
                quantity_units: Some(quantity),
                quantity_exponent: Some(0),
            })
        );
    }

    /// 5-minute and 1-hour cache writes are priced differently, so they are
    /// two measurements, never one summed cache write.
    #[test]
    fn five_minute_and_one_hour_cache_writes_are_separate_measurements() {
        let temp = TempDir::new().unwrap();
        write_file(
            temp.path(),
            "project/session.jsonl",
            &record("req_1", 5, Some("end_turn"), CWD),
        );
        let state = test_state();
        drain(&ClaudeCodeSource::at(temp.path()), &state, 0);
        let cache_writes: Vec<_> = measurements(&state, "req_1")
            .into_iter()
            .filter(|((role, _), _)| role == "cache_write")
            .collect();
        assert_eq!(
            cache_writes,
            vec![
                (("cache_write".to_string(), "token_cache_1h".to_string()), 5),
                (("cache_write".to_string(), "token_cache_5m".to_string()), 2),
            ]
        );
    }

    /// The project directory's name collapses `/`, `-` and `.` into one
    /// character, so decoding it misreads paths like `/work/a.b-c`. Each
    /// event takes its root from its own record's cwd, so a session that
    /// moved between directories keeps one root per call.
    #[test]
    fn project_root_comes_from_each_records_cwd_not_the_directory_name() {
        let temp = TempDir::new().unwrap();
        write_file(
            temp.path(),
            "-work-a-b-c/session.jsonl",
            &[
                record("req_1", 5, Some("end_turn"), "/work/a.b-c"),
                record("req_2", 5, Some("end_turn"), "/other/x-y"),
            ]
            .concat(),
        );
        let state = test_state();
        drain(&ClaudeCodeSource::at(temp.path()), &state, 0);
        assert_eq!(
            event_columns(&state, "req_1").1,
            Some("/work/a.b-c".to_string())
        );
        assert_eq!(
            event_columns(&state, "req_2").1,
            Some("/other/x-y".to_string())
        );
    }

    /// A corrupt complete line is counted per file and reading continues past
    /// it. An unterminated tail is a writer mid-append: not consumed, not
    /// counted, and ingested once its newline lands.
    #[test]
    fn a_corrupt_complete_line_is_counted_and_a_partial_tail_is_not() {
        let temp = TempDir::new().unwrap();
        let tail = record("req_3", 5, Some("end_turn"), CWD);
        let (head, rest) = tail.split_at(tail.len() / 2);
        let path = write_file(
            temp.path(),
            "project/session.jsonl",
            &[
                record("req_1", 5, Some("end_turn"), CWD),
                "{\"type\":\"assistant\",not json\n".to_string(),
                record("req_2", 5, Some("end_turn"), CWD),
                head.to_string(),
            ]
            .concat(),
        );
        let state = test_state();
        let source = ClaudeCodeSource::at(temp.path());
        let first = drain(&source, &state, 0);
        assert_eq!(
            first.skipped_lines_by_file,
            BTreeMap::from([(path.clone(), 1)])
        );
        assert_eq!(
            first.rows_recorded, 2,
            "the line after the corrupt one ingests"
        );

        append(&path, rest);
        let second = drain(&source, &state, 1);
        assert_eq!(second.files_resumed, 1);
        assert!(second.skipped_lines_by_file.is_empty());
        assert_eq!(second.rows_recorded, 1);
        assert_eq!(event_refs(&state).len(), 3);
    }

    /// Per-tick cost scales with new bytes, not with the file: a grown file
    /// hashes one window plus what was appended, and a quiet file one
    /// window. Asserted on the reader's byte and line counters, not time.
    #[test]
    fn steady_state_tick_cost_is_bounded_by_the_window_and_the_appended_bytes() {
        let temp = TempDir::new().unwrap();
        let filler = "{\"type\":\"last-prompt\",\"text\":\"padding padding padding\"}\n";
        let lines = (8 * CLAUDE_PREFIX_WINDOW_BYTES as usize) / filler.len() + 1;
        let contents = filler.repeat(lines) + &record("req_1", 5, Some("end_turn"), CWD);
        let path = write_file(temp.path(), "project/session.jsonl", &contents);
        let state = test_state();
        let source = ClaudeCodeSource::at(temp.path());
        drain(&source, &state, 0);

        let appended = record("req_2", 5, Some("end_turn"), CWD);
        append(&path, &appended);
        let grown = drain(&source, &state, 1);
        assert_eq!((grown.files_resumed, grown.counts.lines), (1, 1));
        let bound = 2 * CLAUDE_PREFIX_WINDOW_BYTES + appended.len() as u64;
        assert!(
            grown.hashed_bytes <= bound,
            "{} > {bound}",
            grown.hashed_bytes
        );
        assert!(grown.hashed_bytes < contents.len() as u64 / 2);

        let quiet = drain(&source, &state, 2);
        assert_eq!((quiet.files_resumed, quiet.counts.lines), (1, 0));
        assert!(quiet.hashed_bytes <= 2 * CLAUDE_PREFIX_WINDOW_BYTES);
    }

    #[test]
    fn refresher_iteration_drains_claude_code_and_clears_its_health() {
        let temp = TempDir::new().unwrap();
        write_file(
            temp.path(),
            "project/session.jsonl",
            &record("req_1", 5, Some("end_turn"), CWD),
        );
        let state = test_state();
        let source = ClaudeCodeSource::at(temp.path());
        run_iteration_with_claude_code(&state, &[], &source, &NEVER_STOP);
        assert_eq!(event_refs(&state).len(), 1);
        assert!(state.producer_degraded_reason("claude-code").is_none());
    }

    #[test]
    fn absent_projects_root_is_no_lane() {
        let temp = TempDir::new().unwrap();
        let state = test_state();
        let source = ClaudeCodeSource::from_home(Some(temp.path().as_os_str().to_owned()));
        assert!(drain(&source, &state, 0).root_absent);
        let relative = ClaudeCodeSource::from_home(Some(OsString::from("relative")));
        assert!(relative.drain(&state, 0, &NEVER_STOP).is_err());
    }

    /// Minimal `thalamus` events carrying `request_ids` as vendor request ids.
    fn seed_thalamus(state: &SharedState, request_ids: &[&str]) {
        state
            .ordered_write(|tx| {
                for (index, request_id) in request_ids.iter().enumerate() {
                    let request = EventRecordRequest {
                        producer: THALAMUS_PRODUCER.to_string(),
                        producer_lineage: Some("gateway-lineage".to_string()),
                        producer_ref: index.to_string(),
                        prior_event_ref: None,
                        harness: Some("claude-code".to_string()),
                        project_root: None,
                        session: None,
                        run_ref: None,
                        flow_ref: None,
                        runner: None,
                        work_class: None,
                        occurred_at_ms: None,
                        emitted_at_ms: None,
                        terminal_status: Some("completed".to_string()),
                        attempt_ordinal: None,
                        vendor_request_id: Some((*request_id).to_string()),
                        provider: Some("anthropic".to_string()),
                        model: None,
                        account_ref: None,
                        auth_selection: None,
                        resolved_credential: None,
                        plan_credit: None,
                        raw_plan_credit: None,
                        budget_request_id: None,
                        owner: None,
                        charge_basis_mapping_version: None,
                        charge_basis_overrides: None,
                        charge_basis: ChargeBasis::Unknown,
                        measurements: Vec::new(),
                        step_detail: Default::default(),
                    };
                    astrocyte_core::ingest::record_event_in_tx(
                        tx,
                        &request,
                        0,
                        astrocyte_core::ingest::DeliveryPath::Read,
                    )
                    .map_err(|error| format!("{error:?}"))?;
                }
                Ok(((), true))
            })
            .unwrap();
    }

    /// Raw records (assistant records with usage and a request id, on
    /// complete lines) and their distinct request ids, counted by a plain
    /// JSON scan that shares no code with the reader.
    fn raw_population(files: &[PathBuf]) -> (u64, BTreeSet<String>) {
        let mut records = 0;
        let mut ids = BTreeSet::new();
        for path in files {
            let bytes = fs::read(path).unwrap();
            let complete = match bytes.iter().rposition(|&byte| byte == b'\n') {
                Some(end) => &bytes[..end],
                None => continue,
            };
            for line in complete.split(|&byte| byte == b'\n') {
                let Ok(value) = serde_json::from_slice::<serde_json::Value>(line) else {
                    continue;
                };
                let request = value["requestId"].as_str();
                if value["type"] == "assistant"
                    && value["message"]["usage"].is_object()
                    && value["message"]["model"] != "<synthetic>"
                    && request.is_some_and(|id| !id.is_empty())
                {
                    records += 1;
                    ids.insert(request.unwrap().to_string());
                }
            }
        }
        (records, ids)
    }

    /// Run with `--release --ignored`. Reads the live corpus (never writes
    /// it) into an in-memory TEMPORARY store. To measure the gateway overlap,
    /// export thalamus request ids to a file first and point
    /// `ASTROCYTE_THALAMUS_REQUEST_IDS` at it (one id per line); this test
    /// never opens the production store.
    #[test]
    #[ignore = "reads the mutable ~/.claude/projects corpus"]
    fn live_claude_code_corpus_populations() {
        let root = std::env::var_os("CLAUDE_PROJECTS_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(std::env::var_os("HOME").unwrap()).join(".claude/projects")
            });
        let state = test_state();
        let thalamus_ids: Vec<String> = std::env::var_os("ASTROCYTE_THALAMUS_REQUEST_IDS")
            .map(|path| {
                fs::read_to_string(path)
                    .unwrap()
                    .lines()
                    .map(str::trim)
                    .filter(|line| !line.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        seed_thalamus(
            &state,
            &thalamus_ids.iter().map(String::as_str).collect::<Vec<_>>(),
        );

        let files: Vec<PathBuf> = jsonl_files(&root)
            .unwrap()
            .into_iter()
            .map(|(path, _)| path)
            .collect();
        let (raw_records, raw_ids) = raw_population(&files);

        let source = ClaudeCodeSource::at(&root);
        let now = 4_000_000_000_000;
        let first = drain(&source, &state, now);
        // No file grows between these drains, so the second one sees every
        // call that never got a stop_reason as interrupted.
        let second = drain(&source, &state, now + CLAUDE_CODE_QUIET_WINDOW_MS);
        let ledger_events = event_refs(&state).len();
        let emitted = first.calls_emitted + second.calls_emitted;
        let thalamus_skips = first.thalamus_skips + second.thalamus_skips;
        let quarantines = first.quarantined_redeliveries + second.quarantined_redeliveries;
        let overlap = thalamus_ids
            .iter()
            .filter(|id| raw_ids.contains(id.as_str()))
            .count();

        eprintln!("files by depth: {:?}", first.files_by_depth);
        eprintln!(
            "raw records: {raw_records}; distinct request ids: {}",
            raw_ids.len()
        );
        eprintln!(
            "reader: usage records {}, lines {}, skipped lines {:?}, synthetic {}, \
             without request id {}, refused {}, emitted calls {emitted} \
             (first drain {}, after the quiet window {}), pending {}",
            first.counts.usage_records,
            first.counts.lines,
            first.skipped_lines_by_file,
            first.counts.synthetic_records,
            first.counts.records_without_request_id,
            first.counts.calls_refused,
            first.calls_emitted,
            second.calls_emitted,
            second.calls_pending,
        );
        eprintln!(
            "ledger events: {ledger_events}; thalamus ids {}, overlapping {overlap}, \
             skipped {thalamus_skips}; quarantines {quarantines}",
            thalamus_ids.len()
        );

        assert_eq!(quarantines, 0);
        assert_eq!(first.counts.usage_records, raw_records);
        assert_eq!(first.counts.calls_refused, 0);
        assert_eq!(second.calls_pending, 0);
        assert_eq!(emitted, raw_ids.len(), "one emitted call per request id");
        assert_eq!(thalamus_skips, overlap);
        assert_eq!(ledger_events, emitted - thalamus_skips);
    }
}
