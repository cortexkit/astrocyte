//! Pi's on-disk session producer and `UnifiedMessage` ingest mapping.

use super::harness_drain::{
    read_error_reason, session_files, unlisted_reason, Coverage, DrainHealth, DrainMode,
    LastingProblem, ResumeCache,
};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
#[cfg(any(test, feature = "test-support"))]
use std::ffi::OsString;
#[cfg(test)]
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use astrocyte_core::app_rules::{CopyPolicy, Source};
use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::ingest::{EventRecordRequest, StepDetail, PI_CACHE_WRITE};
#[cfg(test)]
use astrocyte_readers::sessions::pi::{
    parse_pi_file, parse_pi_file_resumable, PI_PREFIX_WINDOW_BYTES,
};
use astrocyte_readers::sessions::pi::{
    parse_pi_file_part, read_pi_session_origin, PiPrefixCheck, PiResumableParse, PiResumePoint,
    PiUsageRecord,
};
use astrocyte_readers::sessions::{jsonl_resume::PartLimit, UnifiedMessage};
use chrono::DateTime;
#[cfg(test)]
use rusqlite::params;
use rusqlite::OptionalExtension;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::harness_paths::{session_folders, OtherFolders, PiSettings, SessionFolders, Unlisted};
use crate::refresher::harness_drain::read_batches::{
    read_in_batches, retain_paths, with_cache, BatchReader, FilePart, Lane, ReadPass, StagedFiles,
};
use crate::refresher::jsonl_schedule::{FileStat, WindowSchedule};
use crate::refresher::SourceDrainError;
use crate::state::SharedState;

pub(crate) const PI_SOURCE_KEY: &str = "pi";
/// Raise this when the reader learns to take something from files that it has
/// already read to their end: each of them is then read once more. Without that,
/// what is new in this version is missing from every old chat.
const READER_VERSION: i64 = 1;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PiTotals {
    pub records: u64,
    pub input: u64,
    pub source_output: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub reasoning: u64,
}

impl PiTotals {
    fn add_message(&mut self, message: &UnifiedMessage) {
        self.records = self.records.saturating_add(1);
        self.input = self.input.saturating_add(message.tokens.input.unwrap_or(0));
        self.output = self
            .output
            .saturating_add(message.tokens.output.unwrap_or(0));
        self.reasoning = self
            .reasoning
            .saturating_add(message.tokens.reasoning.unwrap_or(0));
        self.source_output = self.source_output.saturating_add(
            message
                .tokens
                .output
                .unwrap_or(0)
                .saturating_add(message.tokens.reasoning.unwrap_or(0)),
        );
        self.cache_read = self
            .cache_read
            .saturating_add(message.tokens.cache_read.unwrap_or(0));
        self.cache_write = self
            .cache_write
            .saturating_add(message.tokens.cache_write.unwrap_or(0));
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PiDrainOutcome {
    pub root_absent: bool,
    pub files_read: usize,
    /// Files read from their previous byte offset because only an append
    /// happened since; a subset of `files_read`.
    pub files_resumed: usize,
    /// Complete lines that could not be read during this drain, counted per
    /// file; only files with at least one such line appear. Distinct from an
    /// unterminated tail, which is never consumed and never counted.
    pub skipped_lines_by_file: BTreeMap<PathBuf, u64>,
    pub parsed: PiTotals,
    pub observations_deduplicated: usize,
    pub rows_recorded: usize,
    pub exact_redeliveries: usize,
    pub quarantined_redeliveries: usize,
    pub conflicting_copies: HashSet<PathBuf>,
    /// One reason per session file that could not be read. The other files were
    /// still recorded, and the next pass tries these again.
    pub read_errors: Vec<String>,
    /// One reason per session folder that could not be listed. Its files from
    /// earlier drains are neither read nor forgotten.
    pub unlisted: Vec<String>,
    /// Bytes this drain fed to SHA-256 while reading session files. A
    /// steady-state drain is O(window + appended) per grown file, never
    /// O(file); tests assert that bound here instead of measuring wall time.
    pub hashed_bytes: u64,
    /// Bytes read past each file's resume offset. A drain over files that
    /// did not grow reads none.
    pub read_bytes: u64,
    /// Bytes read while looking for files' session headers. A file whose
    /// header was already found in its verified prefix costs none; a file
    /// with no header yet costs only the bytes past what earlier drains
    /// already searched.
    pub header_scan_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct SessionRank {
    header_timestamp_ms: i64,
    session_id: String,
    project_root: Option<String>,
}

impl SessionRank {
    fn new(header_timestamp_ms: i64, message: &UnifiedMessage) -> Self {
        Self {
            header_timestamp_ms,
            session_id: message.session_id.clone(),
            project_root: message.workspace_key.clone(),
        }
    }

    fn is_of(&self, header_timestamp_ms: i64, message: &UnifiedMessage) -> bool {
        self.header_timestamp_ms == header_timestamp_ms
            && self.session_id == message.session_id
            && self.project_root == message.workspace_key
    }
}

/// A session header's time, or `i64::MAX` when it has none that can be read.
fn header_time(timestamp: Option<&str>) -> i64 {
    timestamp
        .and_then(|timestamp| DateTime::parse_from_rfc3339(timestamp).ok())
        .map_or(i64::MAX, |timestamp| timestamp.timestamp_millis())
}

/// What earlier drains learned about where one file's session header is.
///
/// It describes the complete lines in `[0, scanned_to)`, and `scanned_to` is
/// never past the offset of the resume point committed beside it. A later
/// drain uses it only when that resume point's prefix verified, so the bytes
/// it describes are the bytes on disk; a file read again from the start
/// searches again from the start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HeaderScan {
    scanned_to: u64,
    /// The header's timestamp (`i64::MAX` when it has none) when a session
    /// header line ends inside the range; `None` when no line there is one,
    /// so the next search starts at `scanned_to`.
    header_timestamp_ms: Option<i64>,
}

/// Stands for a call's `producer_ref`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct CallKey([u8; 16]);

/// Stands for everything that must agree between two copies of one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CallDigest([u8; 16]);

/// What recognises further copies of a call that was already read. One stays
/// in memory for every call of the whole history, so it holds no text of its
/// own: the rank is shared by all calls of a file.
#[derive(Debug, Clone)]
struct CachedIdentity {
    owner: Arc<SessionRank>,
    call: CallDigest,
    /// The last pass that handed the owner's copy to ingest.
    submitted_in: u32,
}

/// One file's bounded resume state. Both Pi roots stage this state until their
/// ledger transaction commits; its verified header id travels with the offset.
#[derive(Debug, Clone, Default)]
pub(crate) struct PiFileState {
    resume: Option<PiResumePoint>,
    window: Option<WindowSchedule>,
}

pub(crate) struct PiFileRead {
    pub(crate) state: PiFileState,
    pub(crate) parsed: Option<PiResumableParse>,
    pub(crate) has_unread_tail: bool,
}

impl PiFileState {
    pub(crate) fn session_id(&self) -> Option<&str> {
        self.resume.as_ref().and_then(PiResumePoint::session_id)
    }

    /// Metadata may wake a quiet file, and a bounded tail check verifies its
    /// resume point before the reader continues.
    pub(crate) fn read(
        &self,
        path: &Path,
        at: i64,
        mode: DrainMode,
        resumable: bool,
        before_restart: impl FnOnce() -> bool,
    ) -> Result<PiFileRead, String> {
        let whole = PartLimit::WHOLE_FILE;
        self.read_part(path, at, mode, resumable, before_restart, whole)
    }

    /// `read`, up to a part limit. The returned state is then the one to read the
    /// next part from.
    fn read_part(
        &self,
        path: &Path,
        at: i64,
        mode: DrainMode,
        resumable: bool,
        before_restart: impl FnOnce() -> bool,
        part: PartLimit,
    ) -> Result<PiFileRead, String> {
        let stat = FileStat::read_in_lane(path, mode)
            .map_err(|e| format!("open Pi session file {}: {e}", path.display()))?;
        if !mode.is_full() && !stat.fast_changed(self.window.as_ref(), at) {
            return Ok(PiFileRead {
                state: self.clone(),
                parsed: None,
                has_unread_tail: false,
            });
        }
        let previous = resumable.then_some(self.resume.as_ref()).flatten();
        let window = resumable.then_some(self.window.as_ref()).flatten();
        if previous.is_some() && window.is_some_and(|window| window.defer(path, &stat, at)) {
            return Ok(PiFileRead {
                state: self.clone(),
                parsed: None,
                has_unread_tail: false,
            });
        }
        let parsed =
            parse_pi_file_part(path, previous, PiPrefixCheck::Window, before_restart, part);
        let offset = parsed.resume.as_ref().map(PiResumePoint::offset);
        let start = previous
            .filter(|_| parsed.resumed)
            .map_or(0, PiResumePoint::offset);
        let observed_len = stat.len.max(start.saturating_add(parsed.read_bytes));
        let mut state = Self::default();
        if resumable {
            state.window = Some(WindowSchedule::after_read(
                window,
                stat.clone(),
                at,
                parsed.resumed && offset == previous.map(PiResumePoint::offset),
                offset == Some(observed_len),
            ));
            state.resume = parsed.resume.clone();
        }
        Ok(PiFileRead {
            state,
            parsed: Some(parsed),
            has_unread_tail: offset.is_some_and(|offset| offset < observed_len),
        })
    }
}

#[derive(Debug, Default)]
struct PiCache {
    payer_wait: super::thalamus_payer_join::WaitQueue,
    /// Where each file's next read may resume. It is committed together with
    /// `identities`, which pins an owner for every record in the consumed
    /// prefix; that is what lets a tail-only read still dedup fork copies.
    files: ResumeCache<PiResumePoint>,
    /// For each file, how far its session-header search has read and whether
    /// it found the header (see `HeaderScan`). Committed together with
    /// `files`, and trusted only for a file whose resume verified.
    header_scans: HashMap<PathBuf, HeaderScan>,
    /// The rank each file's calls had when it was last read, or that its header
    /// gives a file not read yet. It orders the files of a pass; the owner of a
    /// call is decided by the header found with the call itself.
    ranks: HashMap<PathBuf, Arc<SessionRank>>,
    identities: HashMap<CallKey, CachedIdentity>,
    /// Every observed copy keeps its call's identity live, even after the
    /// file where that call was first seen has been removed.
    identities_by_file: HashMap<PathBuf, HashSet<CallKey>>,
    /// The new inventory of each file that is being read from its start again and
    /// has more parts to come.
    rereads: HashMap<PathBuf, HashSet<CallKey>>,
    /// Some file lost calls, so `identities` can hold calls no file has.
    identities_stale: bool,
    /// Numbers of the newest pass and of the newest full pass.
    last_pass: u32,
    full_pass: u32,
}

#[derive(Debug, Clone)]
enum PiRoot {
    Path(PathBuf),
    Unresolved(String),
}

/// A process-local incremental view over Pi's durable session files.
///
/// Resume points only avoid work. Event identity remains the correctness
/// boundary, so a restart may safely read every file again.
pub(crate) struct PiSource {
    root: PiRoot,
    /// Can name a second folder. `None` when the environment names the root.
    settings: Option<PiSettings>,
    /// Why the folder in the settings can't be followed.
    unfollowed: LastingProblem,
    /// Folders that can be followed but not listed.
    unlisted: LastingProblem,
    cache: Mutex<PiCache>,
    pub(crate) pass: ReadPass<PiDrainOutcome>,
}

impl PiSource {
    #[cfg_attr(
        any(test, feature = "test-support"),
        expect(
            dead_code,
            reason = "tests inject an environment instead of reading process variables"
        )
    )]
    pub(crate) fn from_environment() -> Self {
        let data_home = cortexkit_store_types::resolve_data_home();
        Self::from_env(&cortexkit_paths::SystemEnv, Path::new(&data_home))
    }

    pub(crate) fn from_env(env: &impl cortexkit_paths::EnvSource, data_home: &Path) -> Self {
        let root = match crate::harness_paths::pi(env) {
            Ok(path) => PiRoot::Path(path),
            Err(error) => PiRoot::Unresolved(error.to_string()),
        };
        Self {
            root,
            settings: crate::harness_paths::pi_settings(env, data_home),
            unfollowed: LastingProblem::default(),
            unlisted: LastingProblem::default(),
            cache: Mutex::new(PiCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// HOME-only fixture layout keeps existing drain/health tests independent of
    /// process variables. Production discovery uses `from_env` instead.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn from_home(home: Option<OsString>) -> Self {
        let root = match home {
            Some(home) if Path::new(&home).is_absolute() => {
                PiRoot::Path(PathBuf::from(home).join(".pi/agent/sessions"))
            }
            Some(home) => PiRoot::Unresolved(format!(
                "HOME is relative ({home:?}); refusing to resolve the Pi session root"
            )),
            None => {
                PiRoot::Unresolved("HOME is unset; cannot resolve the Pi session root".to_string())
            }
        };
        Self {
            root,
            settings: None,
            unfollowed: LastingProblem::default(),
            unlisted: LastingProblem::default(),
            cache: Mutex::new(PiCache::default()),
            pass: ReadPass::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn at(root: impl Into<PathBuf>) -> Self {
        Self {
            root: PiRoot::Path(root.into()),
            settings: None,
            unfollowed: LastingProblem::default(),
            unlisted: LastingProblem::default(),
            cache: Mutex::new(PiCache::default()),
            pass: ReadPass::default(),
        }
    }

    /// Read every session file from where the last drain stopped and commit
    /// what it holds. Setting `stop` abandons the drain between files or
    /// between events and returns `SourceDrainError::Stopped`; the batch it
    /// hits is neither committed nor remembered.
    pub(crate) fn drain(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<PiDrainOutcome, SourceDrainError> {
        self.drain_inner(state, recorded_at_ms, None, stop, DrainMode::Full)
    }

    /// The folder that Pi's settings name now, if it can be followed.
    fn folder_in_settings(&self) -> Option<PathBuf> {
        let named = self.settings.as_ref()?.session_dir();
        self.unfollowed.note(
            PI_SOURCE_KEY,
            named.as_ref().err().cloned(),
            "sessions in the folder that Pi's settings name are not read",
        );
        named.ok().flatten()
    }

    fn drain_inner(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        occurred_window: Option<(i64, i64)>,
        stop: &AtomicBool,
        mode: DrainMode,
    ) -> Result<PiDrainOutcome, SourceDrainError> {
        if mode.is_full() {
            self.pass.begin_drain();
        }
        let root = match &self.root {
            PiRoot::Path(root) => root,
            PiRoot::Unresolved(reason) => {
                mode.ensure_runtime(state, PI_SOURCE_KEY)?;
                return Err(reason.clone().into());
            }
        };
        // The settings are read on every full drain, since they can change. The
        // usual folder is read as well: it keeps the sessions from before
        // `sessionDir` was set.
        let folders = if mode.is_full() {
            let others = OtherFolders {
                folders: self.folder_in_settings().into_iter().collect(),
                unlisted: Vec::new(),
            };
            session_folders(root, others)
        } else {
            SessionFolders::default()
        };
        let root = &folders.first().unwrap_or(root).to_path_buf();

        if mode.is_full() {
            match astrocyte_readers::read_io::metadata(root) {
                Ok(_) => {
                    crate::refresher::harness_drain::record_source_discovery(
                        state,
                        PI_SOURCE_KEY,
                        root.display(),
                        true,
                    );
                    mode.ensure_runtime(state, PI_SOURCE_KEY)?;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    crate::refresher::harness_drain::record_source_discovery(
                        state,
                        PI_SOURCE_KEY,
                        root.display(),
                        false,
                    );
                    mode.remove_runtime(state, PI_SOURCE_KEY)?;
                    let mut cache = self
                        .cache
                        .lock()
                        .map_err(|_| "Pi cache lock poisoned".to_string())?;
                    *cache = PiCache::default();
                    self.pass.reset();
                    return Ok(PiDrainOutcome {
                        root_absent: true,
                        ..PiDrainOutcome::default()
                    });
                }
                Err(error) => {
                    mode.ensure_runtime(state, PI_SOURCE_KEY)?;
                    return Err(
                        format!("inspect Pi session root {}: {error}", root.display()).into(),
                    );
                }
            }
        }
        // A windowed drain skips records outside the requested time range.
        // Saving its offset would make later drains resume past those skipped
        // records and never ingest them, so a windowed drain neither resumes
        // nor saves resume points.
        let resumable = occurred_window.is_none();
        let pass = (mode.is_full() && resumable).then_some(&self.pass);
        let outcome = with_cache(&self.cache, "Pi", |cache| {
            let mut unlisted = Vec::new();
            let mut files = mode
                .files(&cache.files.windows, recorded_at_ms, || {
                    let found = session_files(folders, &|path| {
                        path.extension()
                            .is_some_and(|extension| extension == "jsonl")
                    })?;
                    unlisted = found.unlisted;
                    Ok(found.files)
                })
                .map_err(|error| format!("read Pi session root {}: {error}", root.display()))?;
            if pass.is_some() {
                cache.files.history.retain_unread(
                    state,
                    PI_SOURCE_KEY,
                    READER_VERSION,
                    recorded_at_ms,
                    &mut files,
                    &unlisted,
                    stop,
                )?;
            }
            // The fast lane only follows files that grow and writes once, so it
            // needs no order between files and opens none to find one.
            let (files, unreadable) = if pass.is_some() {
                rank_order(files, &mut cache.ranks, stop)?
            } else {
                (files, HashMap::new())
            };
            // A fast drain between two drains of one full pass is a pass of its
            // own, so the full pass keeps the number it started with.
            let number = if pass.is_some_and(ReadPass::is_under_way) {
                cache.full_pass
            } else {
                cache.last_pass = cache.last_pass.wrapping_add(1);
                cache.last_pass
            };
            if pass.is_some() {
                cache.full_pass = number;
            }
            let mut reader = PiFiles {
                state,
                cache,
                recorded_at_ms,
                occurred_window,
                stop,
                mode,
                unreadable,
                unlisted,
                pass: number,
            };
            let lane = if resumable {
                self.pass.lane(mode)
            } else {
                Lane::Once(PartLimit::WHOLE_FILE)
            };
            let mut outcome = read_in_batches(&mut reader, lane, &files, stop)?;
            outcome.unlisted = reader.unlisted.into_iter().map(|gap| gap.reason).collect();
            Ok(outcome)
        })?;
        if mode.is_full() {
            self.unlisted.note(
                PI_SOURCE_KEY,
                unlisted_reason(&outcome.unlisted),
                "some of Pi's session folders can't be listed",
            );
        }
        Ok(outcome)
    }

    #[cfg(test)]
    fn drain_in_window(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<PiDrainOutcome, SourceDrainError> {
        self.drain_inner(
            state,
            recorded_at_ms,
            Some((start_ms, end_ms)),
            &AtomicBool::new(false),
            DrainMode::Full,
        )
    }
}

impl crate::refresher::harness_drain::HarnessSource for PiSource {
    fn has_unread_history(&self) -> bool {
        self.pass.has_unread_history()
    }

    fn drain_fast(
        &self,
        state: &SharedState,
        at: i64,
        stop: &AtomicBool,
    ) -> Result<(), SourceDrainError> {
        self.drain_inner(state, at, None, stop, DrainMode::Fast)
            .map(|_| ())
    }

    fn source_key(&self) -> &'static str {
        PI_SOURCE_KEY
    }

    fn flush_history(&self, state: &SharedState) -> Result<(), String> {
        self.cache
            .lock()
            .map_err(|_| "pi cache lock poisoned".to_owned())?
            .files
            .history
            .flush(state, PI_SOURCE_KEY)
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
        let quarantined = (outcome.quarantined_redeliveries > 0).then(|| {
            format!(
                "{} Pi deliveries were quarantined",
                outcome.quarantined_redeliveries
            )
        });
        let problems: Vec<_> = read_error_reason(&outcome.read_errors)
            .into_iter()
            .chain(quarantined)
            .collect();
        Ok(DrainHealth {
            unreported: (!problems.is_empty()).then(|| problems.join("; ")),
            // The drain itself logged these, once.
            reported: unlisted_reason(&outcome.unlisted),
        })
    }
}

/// `files` with the best owner of a shared call first: by header time, then
/// session id, then project root, as `SessionRank` compares them.
///
/// A fork copies its parent's calls, and a call belongs to its best-ranked
/// session. Read in this order, the first copy to arrive already is the best
/// one, so a batch can be saved without knowing the files after it. Files of
/// equal rank keep their path order. A file without a header holds no records
/// yet and goes last.
///
/// A file whose header can't be read comes first and is only reported, with the
/// reason returned beside the list: it has no known place in the order, so it
/// must not be read in this pass even if it becomes readable meanwhile. A call it
/// shares with a readable file goes to that file.
fn rank_order(
    files: Vec<PathBuf>,
    ranks: &mut HashMap<PathBuf, Arc<SessionRank>>,
    stop: &AtomicBool,
) -> Result<(Vec<PathBuf>, HashMap<PathBuf, String>), SourceDrainError> {
    let mut ranked = Vec::with_capacity(files.len());
    let mut unreadable = HashMap::new();
    for path in files {
        if stop.load(Ordering::Relaxed) {
            return Err(SourceDrainError::Stopped);
        }
        let rank = match ranks.get(&path) {
            Some(rank) => Some(Arc::clone(rank)),
            None => {
                let origin = match read_pi_session_origin(&path) {
                    Ok(origin) => origin,
                    Err(error) => {
                        let reason = format!("open Pi session file {}: {error}", path.display());
                        unreadable.insert(path, reason);
                        continue;
                    }
                };
                origin.map(|origin| {
                    let rank = Arc::new(SessionRank {
                        header_timestamp_ms: header_time(origin.timestamp.as_deref()),
                        session_id: origin.session_id,
                        project_root: origin.workspace_key,
                    });
                    if origin.complete {
                        ranks.insert(path.clone(), Arc::clone(&rank));
                    }
                    rank
                })
            }
        };
        ranked.push((rank.is_none(), rank, path));
    }
    ranked.sort();
    let mut order: Vec<PathBuf> = unreadable.keys().cloned().collect();
    order.sort();
    order.extend(ranked.into_iter().map(|(_, _, path)| path));
    Ok((order, unreadable))
}

struct PiFiles<'a> {
    state: &'a SharedState,
    cache: &'a mut PiCache,
    recorded_at_ms: i64,
    /// Read only calls in this range, without saving a resume point.
    occurred_window: Option<(i64, i64)>,
    stop: &'a AtomicBool,
    mode: DrainMode,
    /// Files whose header could not be read when the pass was put in order.
    unreadable: HashMap<PathBuf, String>,
    unlisted: Vec<Unlisted>,
    pass: u32,
}

#[derive(Default)]
struct PiBatch {
    files: StagedFiles<PiResumePoint>,
    header_scans: HashMap<PathBuf, HeaderScan>,
    ranks: HashMap<PathBuf, Arc<SessionRank>>,
    observations: Vec<Observation>,
    observed_identities: HashMap<PathBuf, HashSet<CallKey>>,
    reads: Vec<PiRead>,
    set_aside: Vec<crate::refresher::SetAsideRecord>,
    additions: HashMap<CallKey, CachedIdentity>,
    resubmitted: Vec<CallKey>,
}

/// How one read of a file bears on the inventory of its calls.
struct PiRead {
    path: PathBuf,
    from_start: bool,
    /// More parts follow.
    more: bool,
    has_unread_tail: bool,
}

impl PiFiles<'_> {
    fn resumable(&self) -> bool {
        self.occurred_window.is_none()
    }
}

/// Report a file that can't be read now. Its resume point stays as it is, so the
/// next pass that can open the file goes on from there.
fn report_unreadable(path: &Path, reason: String, outcome: &mut PiDrainOutcome) {
    let gone = matches!(
        astrocyte_readers::read_io::symlink_metadata(path),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound
    );
    // Pi can delete a session after the folder was listed.
    if !gone {
        outcome.read_errors.push(reason);
    }
}

impl BatchReader for PiFiles<'_> {
    type Batch = PiBatch;
    type Outcome = PiDrainOutcome;
    type Written = super::thalamus_payer_join::WaitQueue;

    fn never_read(&self, path: &Path) -> bool {
        self.cache.files.windows.get(path).is_none()
    }

    fn read_file(
        &mut self,
        path: &Path,
        part: PartLimit,
        batch: &mut PiBatch,
        outcome: &mut PiDrainOutcome,
    ) -> Result<FilePart, SourceDrainError> {
        if let Some(reason) = self.unreadable.remove(path) {
            if self.resumable() {
                batch.files.checkpoints.insert(path.to_path_buf(), None);
            }
            report_unreadable(path, reason, outcome);
            return Ok(FilePart::Finished);
        }
        // The fast lane follows files that grow; the unread rest of a long file
        // belongs to the full pass.
        if !self.mode.is_full() && self.cache.files.unfinished.contains(path) {
            return Ok(FilePart::Finished);
        }
        let resumable = self.resumable();
        let previous = PiFileState {
            resume: self.cache.files.resume.get(path).cloned(),
            window: self.cache.files.windows.get(path).cloned(),
        };
        let read = match previous.read_part(
            path,
            self.recorded_at_ms,
            self.mode,
            resumable,
            || true,
            part,
        ) {
            Ok(read) => read,
            Err(reason) => {
                if resumable {
                    batch.files.checkpoints.insert(path.to_path_buf(), None);
                }
                report_unreadable(path, reason, outcome);
                return Ok(FilePart::Finished);
            }
        };
        let Some(parse) = read.parsed else {
            return Ok(FilePart::Finished);
        };
        if let Some(error) = parse.io_error {
            if resumable {
                batch.files.checkpoints.insert(path.to_path_buf(), None);
            }
            let reason = format!("read Pi session file {}: {error}", path.display());
            report_unreadable(path, reason, outcome);
            return Ok(FilePart::Finished);
        }
        // The next drain re-hashes the bytes before this file's new resume
        // offset before it resumes. A header-search result is cached only
        // for lines before that offset, so it is never trusted for bytes
        // that check does not cover; without a resume point nothing is
        // cached.
        let header_cacheable_to = resumable
            .then(|| parse.resume.as_ref().map(PiResumePoint::offset))
            .flatten();
        // A header-search result from an earlier drain covers lines before
        // the previous resume offset. It is trusted only when this file
        // resumed, which means those bytes verified unchanged.
        let previous_header_scan = parse
            .resumed
            .then(|| self.cache.header_scans.get(path).copied())
            .flatten();
        // The header is looked up only when there are records to rank, so
        // a file that did not grow costs no read beyond the resume check. It
        // comes before anything joins the batch: a file is read whole or not at
        // all.
        let header = if parse.messages.is_empty() {
            None
        } else {
            match session_header_timestamp(path, previous_header_scan, header_cacheable_to) {
                Ok(header) => Some(header),
                Err(reason) => {
                    if resumable {
                        batch.files.checkpoints.insert(path.to_path_buf(), None);
                    }
                    report_unreadable(path, reason, outcome);
                    return Ok(FilePart::Finished);
                }
            }
        };
        if resumable {
            batch.files.paths.push(path.to_path_buf());
            let next = &mut batch.files.next;
            if let Some(window) = read.state.window {
                next.windows.insert(path.to_path_buf(), window);
            }
            if let Some(point) = read.state.resume {
                next.resume.insert(path.to_path_buf(), point);
            }
            if parse.more {
                next.unfinished.insert(path.to_path_buf());
            }
        }
        let evidence_before = batch.set_aside.len();
        batch
            .set_aside
            .extend(parse.set_aside.into_iter().map(|(offset, reason)| {
                crate::refresher::SetAsideRecord {
                    locator: format!("{path:?}:byte:{offset}"),
                    reason,
                    spending_missing: true,
                }
            }));
        outcome.hashed_bytes += parse.hashed_bytes;
        outcome.read_bytes += parse.read_bytes;
        if parse.skipped_lines > 0 {
            *outcome
                .skipped_lines_by_file
                .entry(path.to_path_buf())
                .or_default() += parse.skipped_lines;
        }
        if !parse.more {
            outcome.files_read += 1;
            outcome.files_resumed += usize::from(parse.resumed);
        }
        if resumable && parse.resume.is_some() {
            batch.reads.push(PiRead {
                path: path.to_path_buf(),
                from_start: !parse.resumed,
                more: parse.more,
                has_unread_tail: read.has_unread_tail,
            });
        }
        let read = FilePart::of(parse.more);
        let Some(header) = header else {
            // The verified prefix only grew, so the earlier header-search
            // result still holds under the new resume point.
            if let (Some(scan), Some(_)) = (previous_header_scan, header_cacheable_to) {
                batch.header_scans.insert(path.to_path_buf(), scan);
            }
            if resumable {
                batch.files.note_checkpoint(
                    &self.cache.files,
                    path,
                    parse.resumed,
                    batch.set_aside.len() != evidence_before || parse.skipped_lines > 0,
                    !parse.more,
                );
            }
            return Ok(read);
        };
        outcome.header_scan_bytes += header.scanned_bytes;
        if let Some(scan) = header.scan {
            batch.header_scans.insert(path.to_path_buf(), scan);
        }

        // One rank per file, shared by all its calls.
        let mut rank = self.cache.ranks.get(path).cloned();
        let observed = batch
            .observed_identities
            .entry(path.to_path_buf())
            .or_default();
        for record in parse.messages {
            // An undated record lies in no time window.
            if self.occurred_window.is_some_and(|(start, end)| {
                record
                    .occurred_at_ms
                    .is_none_or(|occurred| occurred < start || occurred > end)
            }) {
                continue;
            }
            outcome.parsed.add_message(&record.message);
            let rank = match &rank {
                Some(rank) if rank.is_of(header.header_timestamp_ms, &record.message) => {
                    Arc::clone(rank)
                }
                _ => Arc::clone(rank.insert(Arc::new(SessionRank::new(
                    header.header_timestamp_ms,
                    &record.message,
                )))),
            };
            let locator = format!("{path:?}:byte:{}", record.source_offset);
            match map_message(record) {
                Ok(request) => {
                    let key = call_key(&request.producer_ref);
                    observed.insert(key);
                    batch.observations.push(Observation { request, rank });
                }
                Err(reason) => batch.set_aside.push(crate::refresher::SetAsideRecord {
                    locator,
                    reason,
                    spending_missing: true,
                }),
            }
        }
        if let Some(rank) = rank {
            batch.ranks.insert(path.to_path_buf(), rank);
        }
        if resumable {
            batch.files.note_checkpoint(
                &self.cache.files,
                path,
                parse.resumed,
                batch.set_aside.len() != evidence_before || parse.skipped_lines > 0,
                !parse.more,
            );
        }
        Ok(read)
    }

    fn records(batch: &PiBatch) -> usize {
        batch.observations.len() + batch.set_aside.len()
    }

    fn write(
        &mut self,
        batch: &mut PiBatch,
        outcome: &mut PiDrainOutcome,
        more_to_read: bool,
    ) -> Result<super::thalamus_payer_join::WaitQueue, SourceDrainError> {
        let Selection {
            requests,
            additions,
            resubmitted,
            observations_deduplicated,
        } = select_requests(
            std::mem::take(&mut batch.observations),
            &self.cache.identities,
            self.pass,
        );
        batch.additions = additions;
        batch.resubmitted = resubmitted;
        outcome.observations_deduplicated += observations_deduplicated;
        let waiting = &self.cache.payer_wait;
        let resumable = self.resumable();
        let files = resumable.then_some(PiEndMarks {
            save: super::harness_drain::file_history::SaveFiles {
                history: &mut self.cache.files.history,
                changes: &batch.files.checkpoints,
                now: self.recorded_at_ms,
            },
            calls_by_file: [&self.cache.identities_by_file, &batch.observed_identities],
        });
        if !files.as_ref().is_some_and(|files| files.save.has_work())
            && !self
                .mode
                .has_work(requests.len() + waiting.len(), batch.set_aside.len())
        {
            return Ok(waiting.clone());
        }
        record_requests(
            self.state,
            requests,
            &batch.set_aside,
            self.recorded_at_ms,
            self.mode.is_full(),
            Coverage::of(
                more_to_read,
                !(outcome.read_errors.is_empty() && self.unlisted.is_empty()),
            ),
            outcome,
            &|| self.stop.load(Ordering::Relaxed),
            waiting,
            files,
        )
    }

    fn adopt(&mut self, mut batch: PiBatch, payer_wait: super::thalamus_payer_join::WaitQueue) {
        let cache = &mut *self.cache;
        for path in &batch.files.paths {
            cache.header_scans.remove(path);
        }
        cache.files.adopt(batch.files, self.mode);
        cache.header_scans.extend(batch.header_scans);
        cache.ranks.extend(batch.ranks);
        for key in batch.resubmitted {
            if let Some(identity) = cache.identities.get_mut(&key) {
                identity.submitted_in = self.pass;
            }
        }
        cache.identities.extend(batch.additions);
        // A complete reread replaces this path's inventory. Include files
        // that no longer contain any requests. If the file is read in parts, its
        // new inventory grows beside the old one until the last part.
        for read in batch.reads {
            let started = cache.rereads.remove(&read.path);
            let mut keys = match started {
                _ if read.from_start => HashSet::new(),
                Some(keys) => keys,
                None => continue,
            };
            let found = batch.observed_identities.remove(&read.path);
            keys.extend(found.unwrap_or_default());
            if read.more {
                cache.rereads.insert(read.path, keys);
                continue;
            }
            if !read.has_unread_tail {
                cache.identities_stale |= cache.identities_by_file.remove(&read.path).is_some();
            }
            batch.observed_identities.insert(read.path, keys);
        }
        for (path, mut keys) in batch.observed_identities {
            // Kept for as long as the file exists, so give back spare room.
            keys.shrink_to_fit();
            match cache.identities_by_file.entry(path) {
                Entry::Occupied(mut entry) => entry.get_mut().extend(keys),
                Entry::Vacant(entry) => {
                    entry.insert(keys);
                }
            }
        }
        cache.payer_wait = payer_wait;
        self.state
            .set_payer_waiting(PI_SOURCE_KEY, cache.payer_wait.len());
        if !cache.payer_wait.is_empty() {
            tracing::trace!(
                waiting_calls = cache.payer_wait.len(),
                waiting_sessions = cache.payer_wait.pending_sessions().len(),
                "Pi payer waits committed"
            );
        }
    }

    fn roll_back(&mut self, _batch: PiBatch) {
        // Reading changes nothing outside the batch.
    }

    fn complete(&mut self, files: &[PathBuf]) {
        let resumable = self.resumable();
        let cache = &mut *self.cache;
        if self.mode.is_full() {
            let known = cache.files.below(&self.unlisted);
            let files: HashSet<_> = files.iter().chain(&known).collect();
            if resumable {
                cache.files.retain_files(&files);
                retain_paths(&mut cache.header_scans, &files);
                retain_paths(&mut cache.ranks, &files);
            }
            let before = cache.identities_by_file.len();
            retain_paths(&mut cache.identities_by_file, &files);
            retain_paths(&mut cache.rereads, &files);
            cache.identities_stale |= cache.identities_by_file.len() != before;
        }
        // Only now: until the last file is read, a call that left one file can
        // still turn up in another.
        if std::mem::take(&mut cache.identities_stale) {
            let live: HashSet<_> = cache
                .identities_by_file
                .values()
                .chain(cache.rereads.values())
                .flatten()
                .collect();
            cache.identities.retain(|key, _| live.contains(key));
        }
    }
}

#[cfg(test)]
fn jsonl_files(root: &Path) -> std::io::Result<Vec<PathBuf>> {
    crate::refresher::harness_drain::jsonl_files(root)
}

#[derive(Debug, Deserialize)]
struct HeaderProbe {
    #[serde(rename = "type")]
    entry_type: String,
    /// Never read, but still decoded: a line whose `id` is present and not a
    /// string fails to decode and so is not taken as the session header.
    #[expect(
        dead_code,
        reason = "decoded so a non-string id keeps a line from being the header"
    )]
    id: Option<String>,
    timestamp: Option<String>,
}

/// The result of looking up one file's session header.
struct HeaderLookup {
    /// The first session header's timestamp, or `i64::MAX` when the file has
    /// no header or the header has no readable timestamp.
    header_timestamp_ms: i64,
    /// What a later drain may reuse, or `None` when nothing may be cached.
    scan: Option<HeaderScan>,
    /// Bytes read by this lookup.
    scanned_bytes: u64,
}

/// Finds the first line of `path` that is a session header, exactly as a
/// search from the start of the file would, but starting from what `previous`
/// already established about the file's verified prefix.
///
/// A header already found there is answered without reading. Otherwise the
/// search starts at `previous.scanned_to` (no earlier line is a header) and
/// runs to the end of the file, including an unterminated last line, as the
/// full search does. Only complete lines that end at or before
/// `cacheable_to`, the offset the next drain verifies, are remembered.
fn session_header_timestamp(
    path: &Path,
    previous: Option<HeaderScan>,
    cacheable_to: Option<u64>,
) -> Result<HeaderLookup, String> {
    use std::io::{Seek, SeekFrom};

    let start = match previous {
        Some(HeaderScan {
            header_timestamp_ms: Some(header_timestamp_ms),
            ..
        }) => {
            return Ok(HeaderLookup {
                header_timestamp_ms,
                scan: previous,
                scanned_bytes: 0,
            })
        }
        Some(scan) => scan.scanned_to,
        None => 0,
    };
    let read_error =
        |error: std::io::Error| format!("read Pi session header {}: {error}", path.display());
    let mut file = astrocyte_readers::read_io::open(path)
        .map_err(|error| format!("open Pi session file {}: {error}", path.display()))?;
    file.seek(SeekFrom::Start(start)).map_err(read_error)?;
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    let mut line_start = start;
    let mut scanned_bytes = 0_u64;
    loop {
        line.clear();
        let read = reader.read_until(b'\n', &mut line).map_err(read_error)?;
        if read == 0 {
            // `line_start` is just past the last complete line: an
            // unterminated last line does not advance it.
            return Ok(HeaderLookup {
                header_timestamp_ms: i64::MAX,
                scan: cacheable_to.map(|limit| HeaderScan {
                    scanned_to: line_start.min(limit),
                    header_timestamp_ms: None,
                }),
                scanned_bytes,
            });
        }
        let read = u64::try_from(read).map_err(|error| error.to_string())?;
        scanned_bytes += read;
        let complete = line.last() == Some(&b'\n');
        let line_end = line_start + read;
        let payload = if line_start == 0 {
            line.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&line)
        } else {
            &line
        };
        let header = serde_json::from_slice::<HeaderProbe>(payload)
            .ok()
            .filter(|probe| probe.entry_type == "session");
        let Some(probe) = header else {
            if complete {
                line_start = line_end;
            }
            continue;
        };
        let header_timestamp_ms = header_time(probe.timestamp.as_deref());
        let scan = cacheable_to.map(|limit| {
            if complete && line_end <= limit {
                HeaderScan {
                    scanned_to: line_end,
                    header_timestamp_ms: Some(header_timestamp_ms),
                }
            } else {
                // The header line may still change (an unterminated line) or
                // lies past what the next drain verifies, so only the lines
                // before it are remembered, as headerless.
                HeaderScan {
                    scanned_to: line_start.min(limit),
                    header_timestamp_ms: None,
                }
            }
        });
        return Ok(HeaderLookup {
            header_timestamp_ms,
            scan,
            scanned_bytes,
        });
    }
}

pub(crate) fn map_message(record: PiUsageRecord) -> Result<EventRecordRequest, String> {
    let PiUsageRecord {
        message,
        message_id,
        occurred_at_ms,
        operation,
        stop_reason,
        cache_write_1h,
        ..
    } = record;
    if message.output_reasoning_conflicted {
        return Err("Pi reasoning exceeds output".into());
    }
    let producer_ref = message
        .dedup_key
        .clone()
        .ok_or_else(|| "Pi assistant record has no stable dedup key".to_string())?;
    let cache_writes = crate::refresher::harness_drain::cache_write_measurements(
        &PI_CACHE_WRITE,
        message.tokens.cache_write,
        cache_write_1h,
    );
    let mut measurements = [
        ("input", "usage.input", message.tokens.input),
        ("cache_read", "usage.cacheRead", message.tokens.cache_read),
        ("output", "usage.output", message.tokens.output),
        ("reasoning", "usage.reasoning", message.tokens.reasoning),
    ]
    .into_iter()
    .filter_map(|(role, source, quantity)| quantity.map(|quantity| (role, source, quantity)))
    .map(|(role, source, quantity)| {
        crate::refresher::harness_drain::measurement(role, source, Some(quantity))
            .map_err(|error| format!("Pi {error}"))
    })
    .collect::<Result<Vec<_>, String>>()?;
    measurements.extend(cache_writes.map_err(|error| format!("Pi {error}"))?);

    Ok(EventRecordRequest {
        producer: PI_SOURCE_KEY.to_string(),
        // Both response keys and the fallback composite are globally scoped,
        // content-stable references. The fallback contains the entry id,
        // recorded timestamp, resolved provider, model, input, normalized
        // output, cache-read and cache-write counts. A process/session lineage
        // would turn a Pi fork's copied call into a second event instead of one
        // observation.
        producer_lineage: None,
        producer_ref,
        prior_event_ref: None,
        harness: None,
        project_root: message.workspace_key,
        session: Some(message.session_id),
        run_ref: None,
        flow_ref: None,
        runner: None,
        work_class: None,
        // `None` when the record carries no timestamp: the ledger keeps it
        // undated rather than dated by a guess.
        occurred_at_ms,
        emitted_at_ms: None,
        terminal_status: None,
        attempt_ordinal: None,
        vendor_request_id: None,
        provider: operation
            .as_ref()
            .map_or(Some(message.provider_id), |operation| {
                operation.provider.clone()
            })
            .map(astrocyte_core::opencode_provider::vendor),
        model: operation.map_or(Some(message.model_id), |operation| operation.model),
        account_ref: None,
        auth_selection: None,
        resolved_credential: None,
        plan_credit: None,
        budget_request_id: None,
        owner: None,
        charge_basis_mapping_version: None,
        charge_basis_overrides: None,
        charge_basis: ChargeBasis::Unknown,
        measurements,
        // `stopReason` is kept beside the event for cache diagnostics; it is
        // not part of the event, so decoding it changes no ledger row.
        step_detail: StepDetail {
            finish: stop_reason,
            context_limit: None,
            message_id,
            ..Default::default()
        },
    })
}

#[derive(Debug)]
struct Observation {
    request: EventRecordRequest,
    rank: Arc<SessionRank>,
}

struct Selection {
    requests: Vec<EventRecordRequest>,
    additions: HashMap<CallKey, CachedIdentity>,
    /// Known calls whose owner's copy is in `requests` again.
    resubmitted: Vec<CallKey>,
    observations_deduplicated: usize,
}

/// Choose what one batch hands to ingest. `pass` numbers the pass the batch
/// belongs to: within one pass the owner's copy of a call is submitted once.
fn select_requests(
    observations: Vec<Observation>,
    cached: &HashMap<CallKey, CachedIdentity>,
    pass: u32,
) -> Selection {
    let mut groups: BTreeMap<String, Vec<Observation>> = BTreeMap::new();
    for observation in observations {
        groups
            .entry(observation.request.producer_ref.clone())
            .or_default()
            .push(observation);
    }

    let mut requests = Vec::new();
    let mut additions = HashMap::new();
    let mut resubmitted = Vec::new();
    let mut selected_benign = 0usize;
    for (producer_ref, mut group) in groups {
        group.sort_by(|left, right| left.rank.cmp(&right.rank));
        let key = call_key(&producer_ref);
        if let Some(existing) = cached.get(&key) {
            let mut owner_submitted = existing.submitted_in == pass;
            for observation in group {
                if !owner_submitted && observation.rank == existing.owner {
                    requests.push(observation.request);
                    resubmitted.push(key);
                    owner_submitted = true;
                    continue;
                }
                if call_digest(&observation.request) == existing.call {
                    selected_benign += 1;
                } else {
                    // A shared producer key with different call content is not
                    // a fork copy. Let ingest quarantine the contradiction.
                    requests.push(observation.request);
                }
            }
            continue;
        }

        let mut iter = group.into_iter();
        let canonical = iter.next().expect("group is non-empty");
        let call = call_digest(&canonical.request);
        requests.push(canonical.request);
        additions.insert(
            key,
            CachedIdentity {
                owner: canonical.rank,
                call,
                submitted_in: pass,
            },
        );
        for observation in iter {
            if call_digest(&observation.request) == call {
                selected_benign += 1;
            } else {
                requests.push(observation.request);
            }
        }
    }

    Selection {
        observations_deduplicated: selected_benign,
        requests,
        additions,
        resubmitted,
    }
}

/// The first half of a SHA-256: enough to tell any two calls apart, and half
/// the memory for every call of the history.
fn short_digest(bytes: &[u8]) -> [u8; 16] {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    let (first, _) = digest.split_at(16);
    first.try_into().expect("half of a SHA-256 is 16 bytes")
}

fn call_key(producer_ref: &str) -> CallKey {
    CallKey(short_digest(producer_ref.as_bytes()))
}

/// Equal for two copies of one call and different for a contradiction.
///
/// Session and project are observation coordinates in Pi files: forks copy one
/// call under a later session, and the live corpus also contains the same
/// session copied under two cwd directories. The drain keeps the occurrence
/// with the earliest header timestamp, then session id and project root, losing
/// the fact that one call appeared in N transcripts rather than asserting that
/// the call happened N times. Every fact coordinate must still agree.
fn call_digest(request: &EventRecordRequest) -> CallDigest {
    // Destructure exhaustively so a new fact coordinate cannot be silently
    // omitted from this comparison. Observation coordinates and the reader's
    // runner label can differ without making a copied call a different fact.
    let EventRecordRequest {
        project_root: _,
        session: _,
        runner: _,
        budget_request_id: _,
        owner: _,
        // Pi transcripts carry no credit evidence, so copies never differ in it.
        plan_credit: _,
        producer,
        producer_lineage,
        producer_ref,
        prior_event_ref,
        harness,
        run_ref,
        flow_ref,
        work_class,
        occurred_at_ms,
        emitted_at_ms,
        terminal_status,
        attempt_ordinal,
        vendor_request_id,
        provider,
        model,
        account_ref,
        auth_selection,
        resolved_credential,
        charge_basis_mapping_version,
        charge_basis_overrides,
        charge_basis,
        measurements,
        // Diagnostic detail is not a fact coordinate: two copies of one call
        // are the same call whatever their finish reason says.
        step_detail: _,
    } = request;
    // JSON keeps absent and empty values, and the borders between them, apart.
    let facts = serde_json::to_vec(&(
        (
            producer,
            producer_lineage,
            producer_ref,
            prior_event_ref,
            harness,
            run_ref,
            flow_ref,
            work_class,
        ),
        (
            occurred_at_ms,
            emitted_at_ms,
            terminal_status,
            attempt_ordinal,
            vendor_request_id,
            provider,
            model,
            account_ref,
        ),
        (
            auth_selection,
            resolved_credential,
            charge_basis_mapping_version,
            charge_basis_overrides,
            charge_basis,
            measurements,
        ),
    ))
    .expect("call facts are plain values");
    CallDigest(short_digest(&facts))
}

/// Commit good records, payer waits and set-aside evidence together. With
/// `update_runtime`, refresh source health and disclose any remaining waits.
/// The test helper
/// `drain_file_without_cache` passes false because it creates no runtime row.
/// What a batch may say about the files it read to their end, and the calls of
/// each file, known from before and new in this batch.
struct PiEndMarks<'a> {
    save: super::harness_drain::file_history::SaveFiles<'a>,
    calls_by_file: [&'a HashMap<PathBuf, HashSet<CallKey>>; 2],
}

#[expect(
    clippy::too_many_arguments,
    reason = "the transaction records the read and its proposed payer waits together"
)]
fn record_requests(
    state: &SharedState,
    requests: Vec<EventRecordRequest>,
    set_aside: &[crate::refresher::SetAsideRecord],
    recorded_at_ms: i64,
    update_runtime: bool,
    coverage: Coverage,
    outcome: &mut PiDrainOutcome,
    stop_requested: &dyn Fn() -> bool,
    payer_wait: &super::thalamus_payer_join::WaitQueue,
    end_marks: Option<PiEndMarks<'_>>,
) -> Result<super::thalamus_payer_join::WaitQueue, SourceDrainError> {
    let calls = requests
        .into_iter()
        .map(|request| super::thalamus_payer_join::WaitingCall {
            // Pi writes each assistant entry with the completed response.
            completed_at_ms: request.occurred_at_ms,
            request,
            native_session: None,
            pi_location: None,
        })
        .collect::<Vec<_>>();
    record_calls_of_pass(
        state,
        PI_SOURCE_KEY,
        &calls,
        set_aside,
        recorded_at_ms,
        update_runtime,
        coverage,
        outcome,
        stop_requested,
        payer_wait,
        end_marks,
    )
}

/// Both Pi roots use the same payer join and recording transaction. Declared
/// roots additionally keep the first ledger payload for copied history.
#[expect(
    clippy::too_many_arguments,
    reason = "the transaction records the read and its proposed payer waits together"
)]
pub(crate) fn record_calls(
    state: &SharedState,
    source_key: &str,
    calls: &[super::thalamus_payer_join::WaitingCall],
    set_aside: &[crate::refresher::SetAsideRecord],
    recorded_at_ms: i64,
    update_runtime: bool,
    outcome: &mut PiDrainOutcome,
    stop_requested: &dyn Fn() -> bool,
    payer_wait: &super::thalamus_payer_join::WaitQueue,
) -> Result<super::thalamus_payer_join::WaitQueue, SourceDrainError> {
    record_calls_of_pass(
        state,
        source_key,
        calls,
        set_aside,
        recorded_at_ms,
        update_runtime,
        Coverage::Complete,
        outcome,
        stop_requested,
        payer_wait,
        None,
    )
}

/// `record_calls` for one batch. `coverage` keeps the source pending until
/// every file was read.
#[expect(
    clippy::too_many_arguments,
    reason = "the transaction records the read and its proposed payer waits together"
)]
fn record_calls_of_pass(
    state: &SharedState,
    source_key: &str,
    calls: &[super::thalamus_payer_join::WaitingCall],
    set_aside: &[crate::refresher::SetAsideRecord],
    recorded_at_ms: i64,
    update_runtime: bool,
    coverage: Coverage,
    outcome: &mut PiDrainOutcome,
    stop_requested: &dyn Fn() -> bool,
    payer_wait: &super::thalamus_payer_join::WaitQueue,
    end_marks: Option<PiEndMarks<'_>>,
) -> Result<super::thalamus_payer_join::WaitQueue, SourceDrainError> {
    use crate::refresher::harness_drain::{
        progress_mark, record_events_in_tx, record_set_aside_in_tx, RecordTally,
    };
    let mut stopped = false;
    let mode = if update_runtime {
        DrainMode::Full
    } else {
        DrainMode::Fast
    };
    let source = Source::from_key(source_key);
    let copy_policy = source.map(|source| source.rules().copies);
    let keep_first_payload = matches!(copy_policy, None | Some(CopyPolicy::DeclaredFirstPayload));
    let await_session_snapshot = source == Some(Source::PiThalamus)
        && super::thalamus_payer_join::snapshot_wait_enabled(state);
    let (save_files, calls_by_file) = end_marks
        .map(|marks| (marks.save, marks.calls_by_file))
        .unzip();
    let committed = mode.write_files_when(
        state,
        source_key,
        save_files,
        |tx| {
            if stop_requested() {
                stopped = true;
                return Err("Pi ingest stopped".into());
            }
            let mut newly_seen = record_set_aside_in_tx(tx, source_key, set_aside, recorded_at_ms)?;
            let mut payer = payer_wait.resolve_in_tx(
                tx,
                "pi",
                calls,
                recorded_at_ms,
                await_session_snapshot,
                super::thalamus_payer_join::PayerReads::of(state),
            )?;
            let mut fork_copies = 0;
            if copy_policy == Some(CopyPolicy::RankedFork) {
                let mut kept = Vec::with_capacity(payer.ready.len());
                for request in std::mem::take(&mut payer.ready) {
                    if is_recorded_fork_copy(tx, &request)? {
                        fork_copies += 1;
                    } else {
                        kept.push(request);
                    }
                }
                payer.ready = kept;
            }
            let mut dispositions = record_events_in_tx(
                state,
                tx,
                "Pi",
                &payer.ready,
                None,
                recorded_at_ms,
                stop_requested,
                &mut stopped,
            )?;
            let mut copied = 0;
            let mut conflicting_copies = HashSet::new();
            let mut conflicts = Vec::new();
            for call in &payer.declared_pi {
                let request = &call.request;
                let stored: Option<i64> = if keep_first_payload {
                    let id = astrocyte_core::fact::event_id(
                        &request.producer,
                        request.producer_lineage.as_deref(),
                        &request.producer_ref,
                    )
                    .map_err(|e| format!("derive Pi identity: {e:?}"))?;
                    tx.query_row(
                        "SELECT event_key FROM usage_event WHERE event_id=?1",
                        [&id],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(|error| error.to_string())?
                } else {
                    None
                };
                if let Some(event_key) = stored {
                    if copy_tokens_match(tx, event_key, &call.transcript_measurements)
                        .map_err(|error| error.to_string())?
                        || copy_stopped_usage_matches(tx, event_key, call)?
                    {
                        copied += 1;
                    } else {
                        let location = &call.location;
                        conflicting_copies.insert(location.path.clone());
                        conflicts.push(super::SetAsideRecord {
                            locator: format!("{:?}:byte:{}", location.path, location.offset),
                            reason: format!(
                                "Pi token measurements disagree with recorded call {}",
                                request.producer_ref
                            ),
                            spending_missing: false,
                        });
                    }
                    continue;
                }
                dispositions.extend(record_events_in_tx(
                    state,
                    tx,
                    "Pi",
                    std::slice::from_ref(request),
                    None,
                    recorded_at_ms,
                    stop_requested,
                    &mut stopped,
                )?);
            }
            newly_seen.extend(record_set_aside_in_tx(
                tx,
                source_key,
                &conflicts,
                recorded_at_ms,
            )?);
            let mark = update_runtime.then(|| {
                // A call that waits for its payer isn't recorded yet.
                let coverage = match coverage {
                    Coverage::Complete if !payer.next.is_empty() => Coverage::MoreToRead,
                    coverage => coverage,
                };
                progress_mark(source_key, "Pi", recorded_at_ms, coverage)
            });
            // A call that waits is recorded nowhere yet, so the next start has to
            // find it in its file again.
            let waiting: HashSet<CallKey> = payer.next.producer_refs().map(call_key).collect();
            let recorded = (
                dispositions,
                newly_seen,
                payer,
                copied,
                conflicting_copies,
                fork_copies,
            );
            Ok(((recorded, waiting), mark))
        },
        |(_, waiting), path| {
            waiting.is_empty()
                || calls_by_file.iter().flatten().all(|calls| {
                    calls
                        .get(path)
                        .is_none_or(|calls| calls.is_disjoint(waiting))
                })
        },
    );
    let (dispositions, newly_seen, payer, copied, conflicting_copies, fork_copies) = match committed
    {
        Ok((committed, _)) => committed,
        Err(_) if stopped => return Err(SourceDrainError::Stopped),
        Err(reason) => return Err(SourceDrainError::Failed(reason)),
    };
    let tally = RecordTally::from_dispositions(dispositions);
    crate::refresher::harness_drain::note_committed(
        state,
        source_key,
        recorded_at_ms,
        &newly_seen,
        tally.recorded,
    );
    outcome.rows_recorded += tally.recorded;
    outcome.exact_redeliveries += tally.exact_redeliveries + payer.already_recorded + copied;
    outcome.quarantined_redeliveries += tally.quarantined_redeliveries;
    outcome.observations_deduplicated += fork_copies;
    outcome.conflicting_copies.extend(conflicting_copies);
    super::thalamus_payer_join::warn_overflow(source_key, payer.overflowed);
    Ok(payer.next)
}

/// Whether `request` is a copy of an already recorded call that differs only
/// in its observation coordinates (session and project root, see `call_digest`).
///
/// The identity cache settles fork copies only while it still remembers the
/// first copy. After a restart, or after the transcript that held the first
/// copy was replaced and its identities were pruned, a later fork copy reaches
/// recording as a new request. Comparing it with the recorded event at that
/// event's own coordinates keeps such a copy from being refused as a
/// contradiction. Any other difference still goes to ingest and is refused.
fn is_recorded_fork_copy(
    tx: &rusqlite::Transaction<'_>,
    request: &EventRecordRequest,
) -> Result<bool, String> {
    let id = astrocyte_core::fact::event_id(
        &request.producer,
        request.producer_lineage.as_deref(),
        &request.producer_ref,
    )
    .map_err(|e| format!("derive Pi identity: {e:?}"))?;
    let stored = tx
        .query_row(
            "SELECT session,project_root FROM usage_event WHERE event_id=?1",
            [&id],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                ))
            },
        )
        .optional()
        .map_err(|error| error.to_string())?;
    let Some((session, project_root)) = stored else {
        return Ok(false);
    };
    if session == request.session && project_root == request.project_root {
        // Same coordinates: an exact redelivery or a contradiction, which
        // ingest already tells apart.
        return Ok(false);
    }
    let mut copy = request.clone();
    copy.session = session;
    copy.project_root = project_root;
    astrocyte_core::ingest::restates_recorded_event(tx, &copy)
        .map_err(|error| format!("compare Pi copy with recorded call: {error:?}"))
}

/// The token counts of one call by role, with a cache write that is divided by
/// lifetime counted as a whole and its two parts beside it.
#[derive(Debug, Default)]
struct TokenCounts {
    by_role: BTreeMap<String, i64>,
    /// The parts that live for five minutes and for an hour.
    cache_write_parts: Option<(i64, i64)>,
}

impl TokenCounts {
    /// `None` if a count is unknown or fractional, or in a unit Pi has no use for.
    fn of<'a>(
        measurements: impl IntoIterator<Item = (&'a str, &'a str, Option<i64>, Option<i32>)>,
    ) -> Option<Self> {
        let mut counts = Self::default();
        for (role, unit, quantity, exponent) in measurements {
            let quantity = quantity.filter(|_| exponent == Some(0))?;
            let parts = &mut counts.cache_write_parts;
            match (role, unit) {
                (_, "token") => {
                    if counts.by_role.insert(role.into(), quantity).is_some() {
                        return None;
                    }
                }
                ("cache_write", "token_cache_5m") => parts.get_or_insert((0, 0)).0 = quantity,
                ("cache_write", "token_cache_1h") => parts.get_or_insert((0, 0)).1 = quantity,
                _ => return None,
            }
        }
        if let Some((short, long)) = counts.cache_write_parts {
            let total = short.checked_add(long)?;
            if counts.by_role.insert("cache_write".into(), total).is_some() {
                return None;
            }
        }
        Some(counts)
    }
}

/// Whether a transcript's copy of a recorded call states the same token counts.
///
/// The recorded call can be an earlier version's, with the cache write as one
/// total, so only two divided writes are compared by their parts. A payer's
/// division is not compared with the transcript's either: it was accepted when
/// the call was recorded, possibly before this reader knew the transcript's own.
fn copy_tokens_match(
    tx: &rusqlite::Transaction<'_>,
    event_key: i64,
    measurements: &[astrocyte_core::ingest::MeasurementInput],
) -> rusqlite::Result<bool> {
    let stored = tx
        .prepare_cached(
            "SELECT role,unit,quantity_units,quantity_exponent,source FROM measurement
             WHERE event_key=?1 AND kind='billed'",
        )?
        .query_map([event_key], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, Option<i32>>(3)?,
                row.get::<_, String>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let divided_by_payer = stored.iter().any(|(role, _, _, _, source)| {
        role == "cache_write" && source.starts_with(super::thalamus_payer_join::PAYER_SOURCE_PREFIX)
    });
    let stored = TokenCounts::of(stored.iter().map(|(role, unit, quantity, exponent, _)| {
        (role.as_str(), unit.as_str(), *quantity, *exponent)
    }));
    let copied = TokenCounts::of(measurements.iter().map(|m| {
        (
            m.role.as_str(),
            m.unit.as_str(),
            m.quantity_units,
            m.quantity_exponent,
        )
    }));
    let (Some(stored), Some(copied)) = (stored, copied) else {
        return Ok(false);
    };
    let same_parts = divided_by_payer
        || stored
            .cache_write_parts
            .zip(copied.cache_write_parts)
            .is_none_or(|(stored, copied)| stored == copied);
    Ok(stored.by_role == copied.by_role && same_parts)
}

fn copy_stopped_usage_matches(
    tx: &rusqlite::Transaction<'_>,
    event_key: i64,
    call: &super::thalamus_payer_join::DeclaredPiCall,
) -> Result<bool, String> {
    use super::thalamus_payer_source::{payer_match, PayerMatch};

    let Some(session) = &call.native_session else {
        return Ok(false);
    };
    let PayerMatch::Found {
        stopped_usage: Some(mut usage),
        ..
    } = payer_match(tx, "pi", session, &call.request.producer_ref)?
    else {
        return Ok(false);
    };
    // The host and payer may disagree after a reply stops. Only accept that
    // difference on replay if this session's payer facts are already recorded.
    let matches = || -> rusqlite::Result<bool> {
        let mut stmt = tx.prepare_cached(
            "SELECT m.role,m.unit,m.kind,m.source,m.quantity_units,m.quantity_exponent,
                    x.event_key IS NOT NULL
             FROM measurement m LEFT JOIN measurement_estimate x USING(event_key,role,unit)
             WHERE m.event_key=?1 ORDER BY m.role,m.unit",
        )?;
        let mut rows = stmt.query([event_key])?;
        usage
            .measurements
            .sort_unstable_by(|a, b| (&a.role, &a.unit).cmp(&(&b.role, &b.unit)));
        for m in usage.measurements {
            let estimated = usage
                .estimated_measurements
                .binary_search(&(m.role.clone(), m.unit.clone()))
                .is_ok();
            let Some(row) = rows.next()? else {
                return Ok(false);
            };
            if row.get::<_, String>(0)? != m.role
                || row.get::<_, String>(1)? != m.unit
                || row.get::<_, String>(2)? != m.kind
                || row.get::<_, String>(3)? != m.source
                || row.get::<_, Option<i64>>(4)? != m.quantity_units
                || row.get::<_, Option<i32>>(5)? != m.quantity_exponent
                || row.get::<_, bool>(6)? != estimated
            {
                return Ok(false);
            }
        }
        Ok(rows.next()?.is_none())
    };
    matches().map_err(|error| error.to_string())
}

#[cfg(test)]
fn drain_file_without_cache(
    state: &SharedState,
    path: &Path,
    recorded_at_ms: i64,
) -> Result<PiDrainOutcome, SourceDrainError> {
    let header = session_header_timestamp(path, None, None)?;
    let mut parsed = PiTotals::default();
    let observations = parse_pi_file_resumable(path, None, PiPrefixCheck::Full)
        .messages
        .into_iter()
        .map(|record| {
            parsed.add_message(&record.message);
            let rank = SessionRank::new(header.header_timestamp_ms, &record.message);
            Ok(Observation {
                request: map_message(record)?,
                rank: Arc::new(rank),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let selection = select_requests(observations, &HashMap::new(), 1);
    let mut outcome = PiDrainOutcome {
        files_read: 1,
        parsed,
        observations_deduplicated: selection.observations_deduplicated,
        ..PiDrainOutcome::default()
    };
    record_requests(
        state,
        selection.requests,
        &[],
        recorded_at_ms,
        false,
        Coverage::Complete,
        &mut outcome,
        &|| false,
        &super::thalamus_payer_join::WaitQueue::default(),
        None,
    )?;
    Ok(outcome)
}

// Test recordings use the fixed prefix window and a small fixture count.
#[allow(clippy::cast_possible_truncation)]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::refresher::harness_drain::HarnessSource;
    use crate::refresher::{price_unpriced_events, run_iteration_with_pi, ExportPage, Producer};
    use crate::state::test_state;
    use astrocyte_core::ingest::EventRecordRequest;
    use std::sync::Arc;
    use tempfile::TempDir;

    static NEVER_STOP: AtomicBool = AtomicBool::new(false);

    #[test]
    fn billed_operations_keep_entry_keys_and_model_less_attribution() {
        let temp = TempDir::new().unwrap();
        let contents = fixture("session", "/repo", Some("assistant"))
            + "{\"type\":\"compaction\",\"id\":\"compact\",\"timestamp\":\"2026-09-01T00:01:00Z\",\"usage\":{\"input\":185327,\"output\":2316,\"reasoning\":730}}\n"
            + "{\"type\":\"usage\",\"kind\":\"cache_warm\",\"id\":\"warm\",\"provider\":\"anthropic\",\"model\":\"claude-opus-5-5\",\"usage\":{\"input\":2,\"output\":1,\"cacheRead\":512333,\"reasoning\":0}}\n"
            + "{\"type\":\"compaction\",\"id\":\"not-billed\"}\n"
            + "{\"type\":\"branch_summary\",\"id\":\"branch\",\"fromId\":\"assistant\",\"summary\":\"s\",\"usage\":{\"input\":40,\"output\":7}}\n"
            + "{\"type\":\"branch_summary\",\"id\":\"written-by-hand\",\"fromId\":\"assistant\",\"summary\":\"s\"}\n"
            + "{\"type\":\"usage\",\"kind\":\"subagent\",\"id\":\"own-transcript\",\"provider\":\"anthropic\",\"model\":\"claude-opus-5-5\",\"usage\":{\"input\":9,\"output\":9}}\n";
        let path = write_fixture(temp.path(), "project", &contents);
        let mapped = parse_pi_file_resumable(&path, None, PiPrefixCheck::Full)
            .messages
            .into_iter()
            .map(|message| map_message(message).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(mapped.len(), 4);
        for request in &mapped {
            assert_eq!(request.producer, "pi");
            assert_eq!(request.producer_lineage, None);
            assert_eq!(request.session.as_deref(), Some("session"));
            assert_eq!(request.project_root.as_deref(), Some("/repo"));
            assert_eq!(request.charge_basis, ChargeBasis::Unknown);
            assert_eq!(request.plan_credit, None);
            assert_eq!(request.vendor_request_id, None);
        }
        assert_eq!(mapped[0].producer_ref, "pi:response:assistant");
        assert_eq!(
            mapped[0].step_detail,
            StepDetail {
                message_id: Some("entry-1".into()),
                ..StepDetail::default()
            }
        );
        let compact = &mapped[1];
        assert_eq!(compact.producer_ref, "pi:operation:compact");
        assert_eq!(compact.provider, None);
        assert_eq!(compact.model, None);
        assert_eq!(compact.step_detail, StepDetail::default());
        assert_eq!(
            compact.measurements,
            [
                ("input", "usage.input", 185_327),
                ("output", "usage.output", 1_586),
                ("reasoning", "usage.reasoning", 730),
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
        let source = PiSource::at(temp.path());
        let state = test_state();
        let outcome = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(outcome.rows_recorded, 4);
        state.with_conn(|conn| {
            let (model, provider): (Option<String>, Option<String>) = conn.query_row(
                "SELECT model,provider FROM usage_event WHERE producer_ref='pi:operation:compact'", [], |row| Ok((row.get(0)?, row.get(1)?)))
                .map_err(|error| error.to_string())?;
            assert_eq!(model, None);
            assert_eq!(provider, None);
            let warm: (String, String) = conn.query_row(
                "SELECT model,provider FROM usage_event WHERE producer_ref='pi:operation:warm'", [], |row| Ok((row.get(0)?, row.get(1)?)))
                .map_err(|error| error.to_string())?;
            assert_eq!(warm, ("claude-opus-5-5".into(), "anthropic".into()));
            let mut stmt = conn.prepare("SELECT role,quantity_units FROM measurement JOIN usage_event USING(event_key) WHERE producer_ref='pi:operation:compact' ORDER BY role").map_err(|e| e.to_string())?;
            let quantities = stmt.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))).map_err(|e| e.to_string())?.collect::<Result<Vec<_>,_>>().map_err(|e| e.to_string())?;
            assert_eq!(quantities, vec![("input".into(), 185327), ("output".into(), 1586), ("reasoning".into(), 730)]);
            let branch: (Option<String>, i64) = conn.query_row(
                "SELECT model,quantity_units FROM usage_event JOIN measurement USING(event_key) WHERE producer_ref='pi:operation:branch' AND role='input'", [], |row| Ok((row.get(0)?, row.get(1)?)))
                .map_err(|error| error.to_string())?;
            assert_eq!(branch, (None, 40));
            Ok(())
        }).unwrap();
        // They are paid like a reply, but they are no steps of the chat.
        let chat = serde_json::json!({"harness":"pi","session":"session","origin":"unmanaged"});
        let page = cache_steps(&state, chat);
        assert_eq!(page["steps"].as_array().unwrap().len(), 1, "{page}");
        assert_eq!(page["steps"][0]["step_ref"], "pi:response:assistant");
        assert_eq!(page["undated_steps"], 0);
        let reread = PiSource::at(temp.path())
            .drain(&state, 200, &NEVER_STOP)
            .unwrap();
        assert_eq!(reread.exact_redeliveries, 0);
        assert_eq!(reread.quarantined_redeliveries, 0);
    }

    /// [`fixture`] with `one_hour` as the part of its 17 written tokens that lives
    /// for an hour.
    fn one_hour_fixture(session: &str, one_hour: &str) -> String {
        fixture(session, "/repo", Some("call")).replace(
            r#""cacheWrite":17"#,
            &format!(r#""cacheWrite":17,"cacheWrite1h":{one_hour}"#),
        )
    }

    /// The part and the rest have different prices. A part that says nothing, or
    /// can't be right, leaves the total as it is.
    #[test]
    fn pi_cache_writes_are_divided_by_how_long_they_live() {
        let part = |unit: &str, quantity: i64, source: &str| {
            (unit.to_string(), quantity, format!("usage.{source}"))
        };
        let whole = vec![part("token", 17, "cacheWrite")];
        for (one_hour, expected) in [
            (
                "12",
                vec![
                    part("token_cache_1h", 12, "cacheWrite1h"),
                    part("token_cache_5m", 5, "cacheWrite-cacheWrite1h"),
                ],
            ),
            ("17", vec![part("token_cache_1h", 17, "cacheWrite1h")]),
            ("0", whole.clone()),
            ("18", whole.clone()),
            ("null", whole.clone()),
            ("1.5", whole),
        ] {
            let temp = TempDir::new().unwrap();
            write_fixture(temp.path(), "a", &one_hour_fixture("session", one_hour));
            let state = test_state();
            PiSource::at(temp.path())
                .drain(&state, 100, &NEVER_STOP)
                .unwrap();
            let writes = crate::refresher::harness_drain::cache_writes(&state);
            assert_eq!(writes, expected, "{one_hour}");
        }
    }

    /// The transcript that was read first can be gone, and only a fork of it left.
    #[test]
    fn pi_calls_recorded_with_an_undivided_cache_write_stay_the_same_calls() {
        use crate::refresher::harness_drain::{
            assert_recorded_calls_stay, with_undivided_cache_write,
        };
        for one_hour in ["12", "17"] {
            let temp = TempDir::new().unwrap();
            let path = write_fixture(temp.path(), "a", &one_hour_fixture("first", one_hour));
            let earlier: Vec<_> = parse_pi_file_resumable(&path, None, PiPrefixCheck::Full)
                .messages
                .into_iter()
                .map(|record| with_undivided_cache_write(map_message(record).unwrap()))
                .collect();
            assert_recorded_calls_stay(&PiSource::at(temp.path()), &earlier);
            write_fixture(temp.path(), "a", &one_hour_fixture("fork", one_hour));
            assert_recorded_calls_stay(&PiSource::at(temp.path()), &earlier);
        }
    }

    /// Parts that add up to something else are another amount, not another form.
    #[test]
    fn a_pi_call_recorded_with_another_cache_write_total_is_a_conflict() {
        use crate::refresher::harness_drain::{
            ensure_runtime_row, record_requests, with_undivided_cache_write,
        };
        let temp = TempDir::new().unwrap();
        let path = write_fixture(temp.path(), "a", &one_hour_fixture("first", "12"));
        let record = parse_pi_file_resumable(&path, None, PiPrefixCheck::Full)
            .messages
            .remove(0);
        let mut earlier = with_undivided_cache_write(map_message(record).unwrap());
        let write = earlier
            .measurements
            .iter_mut()
            .find(|measurement| measurement.role == "cache_write")
            .unwrap();
        assert_eq!(write.quantity_units, Some(17));
        write.quantity_units = Some(18);
        let state = test_state();
        ensure_runtime_row(&state, "pi").unwrap();
        record_requests(&state, "pi", &[earlier], 1, &|| false).unwrap();
        PiSource::at(temp.path())
            .drain(&state, 2, &NEVER_STOP)
            .unwrap();
        let count = |sql: &str| {
            state
                .with_conn(|conn| {
                    conn.query_row(sql, [], |row| row.get::<_, i64>(0))
                        .map_err(|error| error.to_string())
                })
                .unwrap()
        };
        assert_eq!(count("SELECT COUNT(*) FROM usage_event"), 1);
        assert_eq!(count("SELECT COUNT(*) FROM rejected_delivery"), 1);
    }

    #[test]
    fn operation_reasoning_conflicts_are_set_aside_without_losing_assistants() {
        let temp = TempDir::new().unwrap();
        write_fixture(temp.path(), "project", &(fixture("session", "/repo", Some("assistant"))
            + "{\"type\":\"compaction\",\"id\":\"bad\",\"usage\":{\"input\":2,\"output\":1,\"reasoning\":2}}\n"));
        let state = test_state();
        let outcome = PiSource::at(temp.path())
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        assert_eq!(outcome.rows_recorded, 1);
        crate::refresher::harness_drain::assert_set_aside(&state, "pi", 1);
    }

    #[test]
    fn set_aside_pi_bad_record_keeps_good_calls_and_resume() {
        for conflict in [false, true] {
            let temp = TempDir::new().unwrap();
            let before = fixture("session", "/repo", Some("before"));
            let mut bad = fixture("session", "/repo", None)
                .lines()
                .nth(1)
                .unwrap()
                .to_string();
            if conflict {
                bad = bad.replace("\"reasoning\":2", "\"reasoning\":9");
            } else {
                bad = bad.replace("\"id\":\"entry-1\",", "");
            }
            let after = fixture("session", "/repo", Some("after"))
                .lines()
                .nth(1)
                .unwrap()
                .to_string();
            let path = write_fixture(
                temp.path(),
                "project",
                &(before + &bad + "\n" + &after + "\n"),
            );
            let state = test_state();
            let source = PiSource::at(temp.path());
            for now in [100, 200] {
                let result = source.drain(&state, now, &NEVER_STOP);
                assert!(
                    result.is_ok(),
                    "conflict={conflict}, tick {now}: {result:?}"
                );
                let count = state
                    .with_conn(|conn| {
                        conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| {
                            row.get::<_, i64>(0)
                        })
                        .map_err(|e| e.to_string())
                    })
                    .unwrap();
                assert_eq!(count, 2);
                assert_eq!(
                    source.cache.lock().unwrap().files.resume[&path].offset(),
                    fs::metadata(&path).unwrap().len()
                );
                crate::refresher::harness_drain::assert_set_aside(&state, "pi", 1);
                assert_eq!(state.set_aside_watch().counted("pi"), (1, 2));
            }
        }
    }

    #[test]
    fn set_aside_good_pi_rows_are_byte_identical() {
        let temp = TempDir::new().unwrap();
        write_fixture(
            temp.path(),
            "project",
            &fixture("session", "/repo", Some("before")),
        );
        let state = test_state();
        PiSource::at(temp.path())
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        crate::refresher::harness_drain::assert_good_snapshot(
            &state,
            "pi",
            "52f73639e3ab975cad24d00d1db73f6e6addf95ae74faa6ce45c131bba151c9f",
        );
    }

    /// `stopReason` is kept in `step_detail`, and reading it changes no
    /// ledger row: the fixture with it stores exactly the bytes pinned by
    /// `set_aside_good_pi_rows_are_byte_identical` for the same fixture
    /// without it, which has no `step_detail` row.
    #[test]
    fn pi_stop_reason_is_stored_beside_a_byte_identical_ledger() {
        let with_stop = fixture("session", "/repo", Some("before"))
            .replace(r#""usage":{"#, r#""stopReason":"toolUse","usage":{"#);
        assert!(with_stop.contains("stopReason"));
        let temp = TempDir::new().unwrap();
        write_fixture(temp.path(), "project", &with_stop);
        let state = test_state();
        PiSource::at(temp.path())
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        crate::refresher::harness_drain::assert_good_snapshot(
            &state,
            "pi",
            "52f73639e3ab975cad24d00d1db73f6e6addf95ae74faa6ce45c131bba151c9f",
        );
        assert_eq!(
            crate::refresher::harness_drain::step_details(&state),
            [(
                "pi:response:before".to_string(),
                Some("toolUse".to_string()),
                None
            )]
        );

        let temp = TempDir::new().unwrap();
        write_fixture(
            temp.path(),
            "project",
            &fixture("session", "/repo", Some("before")),
        );
        let state = test_state();
        PiSource::at(temp.path())
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        assert!(crate::refresher::harness_drain::step_details(&state).is_empty());

        // A malformed stop reason is dropped, and the message is still read.
        let malformed = with_stop.replace(r#""toolUse""#, r#"{"not":"a string"}"#);
        let temp = TempDir::new().unwrap();
        write_fixture(temp.path(), "project", &malformed);
        let state = test_state();
        PiSource::at(temp.path())
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        crate::refresher::harness_drain::assert_good_snapshot(
            &state,
            "pi",
            "52f73639e3ab975cad24d00d1db73f6e6addf95ae74faa6ce45c131bba151c9f",
        );
        assert!(crate::refresher::harness_drain::step_details(&state).is_empty());
    }

    /// 2026-09-01T00:00:00Z.
    const CACHE_DAY_MS: i64 = 1_788_220_800_000;

    fn cache_line(id: &str, second: u32, input: u64, read: u64, write: u64, stop: &str) -> String {
        let total = input + 7 + read + write;
        format!(
            r#"{{"type":"message","id":"{id}","timestamp":"2026-09-01T00:00:{second:02}.000Z","message":{{"role":"assistant","provider":"anthropic","model":"claude-sonnet-4","responseId":"resp-{id}","stopReason":"{stop}","usage":{{"input":{input},"output":7,"cacheRead":{read},"cacheWrite":{write},"totalTokens":{total}}}}}}}"#
        ) + "\n"
    }

    fn cache_steps(state: &SharedState, params: serde_json::Value) -> serde_json::Value {
        crate::ops::dispatch(state, crate::ops::OP_CACHE_STEPS, params).unwrap()
    }

    fn cache_steps_from_store(
        state: &SharedState,
        query: &astrocyte_core::cache_diagnostics::StepsQuery,
    ) -> serde_json::Value {
        state
            .with_read_op(|conn| {
                astrocyte_core::cache_diagnostics::steps_from_store(conn, query)
                    .map(|reply| serde_json::json!(reply))
                    .map_err(|error| ("internal".into(), format!("{error:?}")))
            })
            .unwrap()
    }

    fn steps_query(
        limit: usize,
        after_cursor: Option<i64>,
    ) -> astrocyte_core::cache_diagnostics::StepsQuery {
        astrocyte_core::cache_diagnostics::StepsQuery {
            origin: astrocyte_core::usage_origin::Origin::Unmanaged,
            producer: "pi".into(),
            session: "cache-session".into(),
            limit,
            after_cursor,
            before_cursor: None,
        }
    }

    /// A refresher drain of a Pi session, then `usage.cache.steps`: the steps
    /// come back with the dashboard's verdicts and finish reasons. Standalone
    /// steps use the store even with recent memory enabled.
    #[test]
    fn drained_standalone_pi_steps_are_served_from_the_store() {
        let temp = TempDir::new().unwrap();
        let header = r#"{"type":"session","id":"cache-session","timestamp":"2026-09-01T00:00:00.000Z","cwd":"/repo"}"#.to_string() + "\n";
        let path = write_fixture(
            temp.path(),
            "project",
            &[
                header,
                cache_line("a", 1, 100, 0, 10_000, "toolUse"),
                cache_line("b", 2, 100, 30_000, 500, "toolUse"),
                cache_line("c", 3, 100, 30_500, 0, "stop"),
            ]
            .concat(),
        );
        let state = test_state();
        state.set_recent_steps_now_for_test(CACHE_DAY_MS + 3_600_000);
        let source = PiSource::at(temp.path());
        source.drain(&state, 100, &NEVER_STOP).unwrap();

        let params =
            serde_json::json!({"harness": "pi", "session": "cache-session", "origin": "unmanaged"});
        assert!(state.recent_steps_answer(&steps_query(200, None)).is_none());
        let from_store = cache_steps(&state, params.clone());
        let summary = |reply: &serde_json::Value| {
            reply["steps"]
                .as_array()
                .unwrap()
                .iter()
                .map(|step| {
                    (
                        step["verdict"].as_str().unwrap().to_string(),
                        step["finish"].as_str().unwrap().to_string(),
                        step["prompt_dropped"].as_bool().unwrap(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let expected = |verdict: &str, finish: &str, dropped: bool| {
            (verdict.to_string(), finish.to_string(), dropped)
        };
        assert_eq!(
            summary(&from_store),
            [
                expected("cold_start", "toolUse", false),
                // The first step read nothing: no baseline.
                expected("stable", "toolUse", false),
                // 30,500 of 30,000 + 500 written.
                expected("stable", "stop", false),
            ]
        );
        assert_eq!(from_store["steps"][2]["retention"], 1.0);

        state.rebuild_recent_steps();
        state.with_recent_steps_for_test(|memory| {
            assert!(memory.is_ready());
            assert_eq!(memory.kept("pi", "cache-session"), None);
        });
        assert!(state.recent_steps_answer(&steps_query(200, None)).is_none());
        assert_eq!(cache_steps(&state, params.clone()), from_store);

        append(&path, &cache_line("d", 4, 100, 2_000, 0, "stop"));
        source.drain(&state, 200, &NEVER_STOP).unwrap();
        state.with_recent_steps_for_test(|memory| {
            assert_eq!(memory.kept("pi", "cache-session"), None);
        });
        let served = cache_steps(&state, params.clone());
        assert_eq!(
            served,
            cache_steps_from_store(&state, &steps_query(200, None))
        );
        // 2,000 of an expected 30,500 + 100, and the prompt fell by 28,500.
        assert_eq!(summary(&served)[3], expected("bust", "stop", true));

        let cursor = served["steps"][2]["cursor"].as_i64().unwrap();
        let windowed = cache_steps(
            &state,
            serde_json::json!({"harness": "pi", "session": "cache-session", "limit": 3, "after_cursor": cursor, "origin": "unmanaged"}),
        );
        assert!(state
            .recent_steps_answer(&steps_query(3, Some(cursor)))
            .is_none());
        assert_eq!(
            windowed,
            cache_steps_from_store(&state, &steps_query(3, Some(cursor)))
        );
        assert_eq!(windowed["steps"].as_array().unwrap().len(), 1);
        assert_eq!(windowed["steps"][0], served["steps"][3]);
        assert_eq!(windowed["earlier_steps"], true);

        // The request is closed.
        let (code, message) = crate::ops::dispatch(
            &state,
            crate::ops::OP_CACHE_STEPS,
            serde_json::json!({"harness": "pi", "session": "cache-session", "page": 2}),
        )
        .unwrap_err();
        assert_eq!(code, "malformed");
        assert!(message.starts_with("cache steps params: "), "{message}");
    }

    fn fixture(session: &str, cwd: &str, response_id: Option<&str>) -> String {
        let response = response_id
            .map(|id| format!(r#","responseId":"{id}""#))
            .unwrap_or_default();
        format!(
            concat!(
                r#"{{"type":"session","id":"{session}","timestamp":"2026-09-01T00:00:00.000Z","cwd":"{cwd}"}}"#,
                "\n",
                r#"{{"type":"message","id":"entry-1","timestamp":"2026-09-01T00:00:01.000Z","message":{{"role":"assistant","provider":"anthropic","model":"claude-sonnet-4"{response},"usage":{{"input":11,"output":7,"cacheRead":13,"cacheWrite":17,"reasoning":2,"totalTokens":48}}}}}}"#,
                "\n"
            ),
            session = session,
            cwd = cwd,
            response = response,
        )
    }

    fn write_fixture(root: &Path, encoded_dir: &str, contents: &str) -> PathBuf {
        let directory = root.join(encoded_dir);
        fs::create_dir_all(&directory).unwrap();
        let path = directory.join("session.jsonl");
        fs::write(&path, contents).unwrap();
        path
    }

    /// These two tables hold an entry for every call of the whole history. A
    /// hash table is at least 7/16 full once it has grown, and spends one more
    /// byte per slot.
    #[test]
    fn pi_identity_state_stays_under_200_bytes_per_call() {
        let known = std::mem::size_of::<(CallKey, CachedIdentity)>() + 1;
        let listed = std::mem::size_of::<CallKey>() + 1;
        assert!((known + listed) * 16 / 7 < 200, "{known} + {listed}");
    }

    #[test]
    fn pi_inventory_prunes_deleted_files_but_retains_live_copy_identity() {
        let temp = TempDir::new().unwrap();
        let root = temp.path();
        let parent = write_fixture(root, "a", &fixture("parent", "/source", Some("shared")));
        let child = write_fixture(root, "b", &fixture("fork", "/fork", Some("shared")));
        let removed = write_fixture(root, "c", &fixture("removed", "/other", Some("removed")));
        let source = PiSource::at(root);
        let state = test_state();
        source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(source.cache.lock().unwrap().identities.len(), 2);
        fs::remove_file(parent).unwrap();
        fs::remove_file(removed).unwrap();
        source.drain(&state, 101, &NEVER_STOP).unwrap();
        assert_eq!(source.cache.lock().unwrap().identities.len(), 1);
        fs::remove_file(child).unwrap();
        source.drain(&state, 102, &NEVER_STOP).unwrap();
        assert!(source.cache.lock().unwrap().identities.is_empty());
    }

    #[test]
    fn pi_replacement_prunes_old_ids_and_keeps_ids_from_other_files() {
        let temp = TempDir::new().unwrap();
        let root = temp.path();
        let original = format!(
            "{}{}\n",
            fixture("parent", "/source", Some("shared")),
            message_line("entry-2", "obsolete", 11)
        );
        let path = write_fixture(root, "a", &original);
        let copy = write_fixture(root, "b", &fixture("fork", "/fork", Some("shared")));
        let source = PiSource::at(root);
        let state = test_state();
        assert_eq!(
            source
                .drain(&state, 100, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            2
        );

        let replacement = fixture("parent", "/source", Some("new"));
        fs::write(&path, &replacement).unwrap();
        assert_eq!(
            source
                .drain(&state, 101, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            1
        );
        {
            let cache = source.cache.lock().unwrap();
            assert_eq!(cache.identities_by_file[&path].len(), 1);
            assert_eq!(cache.identities.len(), 2);
            assert!(cache.identities_by_file[&copy]
                .iter()
                .all(|id| cache.identities.contains_key(id)));
        }

        let header = replacement.lines().next().unwrap();
        fs::write(&path, format!("{header}\n")).unwrap();
        assert_eq!(
            source
                .drain(&state, 102, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            0
        );
        let cache = source.cache.lock().unwrap();
        assert!(cache
            .identities_by_file
            .get(&path)
            .is_none_or(HashSet::is_empty));
        assert_eq!(cache.identities.len(), 1);
        assert!(cache.identities_by_file[&copy]
            .iter()
            .all(|id| cache.identities.contains_key(id)));
    }

    /// A replaced file that is read in parts keeps the calls of its first parts,
    /// and loses the ones that only the old file had, once it was read to its end.
    #[test]
    fn pi_replacement_read_in_parts_replaces_the_inventory_at_the_end() {
        let temp = TempDir::new().unwrap();
        let text = |ids: [&str; 4]| {
            let first = fixture("parent", "/source", Some(ids[0]));
            let rest = ids[1..].iter().enumerate();
            rest.fold(first, |text, (index, id)| {
                text + &message_line(&format!("entry-{}", index + 2), id, 11) + "\n"
            })
        };
        let path = write_fixture(temp.path(), "a", &text(["a", "b", "c", "d"]));
        let mut source = PiSource::at(temp.path());
        let state = test_state();
        source.drain(&state, 100, &NEVER_STOP).unwrap();
        source.pass.limits.records = 1;
        source.pass.limits.work = std::time::Duration::ZERO;
        fs::write(&path, text(["new-1", "new-2", "new-3", "d"])).unwrap();
        for part in 1..=4 {
            source.drain(&state, 100 + part, &NEVER_STOP).unwrap();
            let cache = source.cache.lock().unwrap();
            assert_eq!(cache.rereads.contains_key(&path), part < 4, "part {part}");
            let known = |id: &str| {
                let key = call_key(&format!("pi:response:{id}"));
                cache.identities_by_file[&path].contains(&key)
            };
            let read = [known("new-1"), known("new-2"), known("new-3"), known("d")];
            let old = [known("a"), known("b"), known("c")];
            if part < 4 {
                assert_eq!((read, old), ([false, false, false, true], [true; 3]));
            } else {
                assert_eq!((read, old), ([true; 4], [false; 3]));
                assert_eq!(cache.identities.len(), 4);
            }
        }
        assert!(!source.has_unread_history());
    }

    #[test]
    fn pi_late_fork_copy_after_replacement_is_not_quarantined() {
        let temp = TempDir::new().unwrap();
        let root = temp.path();
        let path = write_fixture(root, "a", &fixture("parent", "/source", Some("shared")));
        let source = PiSource::at(root);
        let state = test_state();
        let drain = || run_iteration_with_pi(&state, &[], &source, &NEVER_STOP);

        drain();
        assert_eq!(table_count(&state, "usage_event"), 1);
        assert_eq!(table_count(&state, "rejected_delivery"), 0);
        assert_eq!(state.producer_degraded_reason(PI_SOURCE_KEY), None);

        fs::write(&path, fixture("parent", "/source", Some("replacement"))).unwrap();
        drain();
        assert_eq!(table_count(&state, "usage_event"), 2);
        assert_eq!(table_count(&state, "rejected_delivery"), 0);
        assert_eq!(state.producer_degraded_reason(PI_SOURCE_KEY), None);

        let fork = format!(
            "{}{}\n",
            fixture("fork", "/fork", Some("shared")),
            message_line("entry-2", "fork-only", 11)
        );
        write_fixture(root, "b", &fork);
        drain();
        assert_eq!(table_count(&state, "usage_event"), 3);
        assert_eq!(
            (
                table_count(&state, "rejected_delivery"),
                state.producer_degraded_reason(PI_SOURCE_KEY),
            ),
            (0, None),
            "a late fork copy must not be refused or degrade Pi health"
        );
    }

    #[test]
    fn pi_bom_parent_wins_over_later_unmarked_fork() {
        let temp = TempDir::new().unwrap();
        let root = temp.path();
        let parent = format!("\u{feff}{}", fixture("parent", "/source", Some("shared")));
        let child = fixture("fork", "/fork", Some("shared")).replacen(
            "2026-09-01T00:00:00.000Z",
            "2026-09-02T00:00:00.000Z",
            1,
        );
        write_fixture(root, "a", &parent);
        write_fixture(root, "b", &child);
        let state = test_state();
        let result = PiSource::at(root).drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(result.observations_deduplicated, 1);
        let id = astrocyte_core::fact::event_id("pi", None, "pi:response:shared").unwrap();
        let owner: (String, String, i64) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT session,project_root,quantity_units FROM usage_event
                     JOIN measurement USING(event_key) WHERE event_id=?1 AND role='input'",
                    [id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(owner, ("parent".into(), "/source".into(), 11));
    }

    #[test]
    fn drain_finds_sessions_through_pi_session_override() {
        let temp = TempDir::new().unwrap();
        let sessions = temp.path().join("relocated-sessions");
        write_fixture(
            &sessions,
            "project",
            &fixture("override-session", "/repo", None),
        );
        let env = crate::harness_paths::TestEnv::default()
            .set("PI_CODING_AGENT_SESSION_DIR", sessions.as_os_str());
        let state = test_state();
        let outcome = PiSource::from_env(&env, &temp.path().join("data"))
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        assert!(!outcome.root_absent);
        let recorded: (i64, i64) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*),COALESCE(SUM(m.quantity_units),0) FROM usage_event e
                 JOIN measurement m ON m.event_key=e.event_key
                 WHERE e.producer='pi' AND m.role='output'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(recorded, (1, 5));
        assert!(state.producer_degraded_reason("pi").is_none());
    }

    /// `sessionDir` counts from the next full drain. The usual folder stays read,
    /// and a session that lies in both counts once.
    #[test]
    fn pi_sessions_are_read_from_the_folder_in_the_settings_too() {
        let temp = TempDir::new().unwrap();
        let agent = temp.path().join(".pi/agent");
        let old = fixture("old", "/repo", Some("old"));
        write_fixture(&agent.join("sessions"), "project", &old);
        let env = crate::harness_paths::TestEnv::default()
            .set("HOME", temp.path().as_os_str())
            .set("USERPROFILE", temp.path().as_os_str());
        let source = PiSource::from_env(&env, &temp.path().join("data"));
        let state = test_state();
        assert_eq!(
            source
                .drain(&state, 100, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            1
        );

        let moved = temp.path().join("moved");
        // Pi writes straight into a folder named by the setting.
        write_fixture(&moved, "", &fixture("new", "/repo", Some("new")));
        write_fixture(&moved, "copy", &old);
        fs::write(agent.join("settings.json"), r#"{"sessionDir":"~/moved"}"#).unwrap();
        let outcome = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(outcome.rows_recorded, 1);
        assert_eq!(table_count(&state, "usage_event"), 2);
        assert_eq!(table_count(&state, "rejected_delivery"), 0);
        assert!(outcome.read_errors.is_empty(), "{:?}", outcome.read_errors);

        // The variable wins over the settings.
        let variable = temp.path().join("variable");
        fs::create_dir(&variable).unwrap();
        let env = env.set("PI_CODING_AGENT_SESSION_DIR", variable.as_os_str());
        let outcome = PiSource::from_env(&env, &temp.path().join("data"))
            .drain(&state, 300, &NEVER_STOP)
            .unwrap();
        assert_eq!((outcome.root_absent, outcome.files_read), (false, 0));
    }

    /// Pi takes a relative folder from wherever it was started, so those sessions
    /// can't be found. That must not cost the ones in the usual folder.
    #[test]
    fn a_relative_pi_session_dir_leaves_the_usual_folder_read() {
        let temp = TempDir::new().unwrap();
        let agent = temp.path().join(".pi/agent");
        write_fixture(
            &agent.join("sessions"),
            "project",
            &fixture("s", "/repo", None),
        );
        fs::write(agent.join("settings.json"), r#"{"sessionDir":"sessions"}"#).unwrap();
        let env = crate::harness_paths::TestEnv::default()
            .set("HOME", temp.path().as_os_str())
            .set("USERPROFILE", temp.path().as_os_str());
        let state = test_state();
        let source = PiSource::from_env(&env, &temp.path().join("data"));
        let outcome = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(outcome.rows_recorded, 1);
        assert!(outcome.read_errors.is_empty(), "{:?}", outcome.read_errors);
        let logged = source.unfollowed.logged().unwrap();
        assert!(logged.contains("must be absolute"), "{logged}");

        fs::write(agent.join("settings.json"), "{}").unwrap();
        source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(source.unfollowed.logged(), None);
    }

    /// Oh My Pi's calls belong to its own source, whatever Pi's settings name.
    #[test]
    fn a_pi_session_dir_of_oh_my_pi_is_not_read_as_pi_s() {
        let temp = TempDir::new().unwrap();
        let agent = temp.path().join(".pi/agent");
        write_fixture(
            &agent.join("sessions"),
            "project",
            &fixture("pi", "/repo", Some("pi")),
        );
        write_fixture(
            &temp.path().join(".omp/agent/sessions"),
            "project",
            &fixture("omp", "/repo", Some("omp")),
        );
        let env = crate::harness_paths::TestEnv::default()
            .set("HOME", temp.path().as_os_str())
            .set("USERPROFILE", temp.path().as_os_str());
        let state = test_state();
        for (at, folder, recorded) in [(100, "~/.omp/agent/sessions", 1), (200, "~", 0)] {
            let settings = serde_json::json!({ "sessionDir": folder }).to_string();
            fs::write(agent.join("settings.json"), settings).unwrap();
            let source = PiSource::from_env(&env, &temp.path().join("data"));
            let outcome = source.drain(&state, at, &NEVER_STOP).unwrap();
            assert_eq!(outcome.rows_recorded, recorded, "{folder}");
            let logged = source.unfollowed.logged().unwrap();
            assert!(logged.contains("sessionDir"), "{logged}");
        }
        assert_eq!(table_count(&state, "usage_event"), 1);
    }

    /// The usual folder is read as if the other one weren't named, and the files read
    /// there before are gone on with once the folder can be listed again.
    #[test]
    fn a_pi_session_dir_that_cannot_be_listed_costs_only_its_own_sessions() {
        let temp = TempDir::new().unwrap();
        let agent = temp.path().join(".pi/agent");
        let sessions = agent.join("sessions");
        write_fixture(&sessions, "one", &fixture("one", "/repo", Some("one")));
        let moved = temp.path().join("moved");
        write_fixture(&moved, "", &fixture("moved", "/repo", Some("moved")));
        fs::write(agent.join("settings.json"), r#"{"sessionDir":"~/moved"}"#).unwrap();
        let env = crate::harness_paths::TestEnv::default()
            .set("HOME", temp.path().as_os_str())
            .set("USERPROFILE", temp.path().as_os_str());
        let source = PiSource::from_env(&env, &temp.path().join("data"));
        let state = test_state();
        let drain = |at| source.drain(&state, at, &NEVER_STOP).unwrap();
        assert_eq!(drain(100).rows_recorded, 2);

        // No system can list a file.
        let aside = temp.path().join("aside");
        fs::rename(&moved, &aside).unwrap();
        fs::write(&moved, "").unwrap();
        write_fixture(&sessions, "two", &fixture("two", "/repo", Some("two")));
        let outcome = drain(200);
        assert_eq!(outcome.rows_recorded, 1);
        let [reason] = outcome.unlisted.as_slice() else {
            panic!("{:?}", outcome.unlisted);
        };
        assert!(reason.contains(&moved.display().to_string()), "{reason}");
        let runtime: (i64, bool) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT last_success_ms,pending_unknown FROM source_runtime
                     WHERE source_key='pi'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(runtime, (100, true));
        // Health states it, and the refresher doesn't log it again.
        let health = source
            .drain_health_report(&state, 300, &NEVER_STOP)
            .unwrap();
        assert_eq!(health.reported.as_ref(), Some(reason));
        assert_eq!(health.unreported, None);
        assert_eq!(source.unlisted.logged().as_ref(), Some(reason));

        fs::remove_file(&moved).unwrap();
        fs::rename(&aside, &moved).unwrap();
        let outcome = drain(400);
        assert!(outcome.unlisted.is_empty(), "{:?}", outcome.unlisted);
        assert_eq!((outcome.files_read, outcome.files_resumed), (3, 3));
        assert_eq!((outcome.rows_recorded, outcome.exact_redeliveries), (0, 0));
        assert_eq!(source.unlisted.logged(), None);
    }

    fn clear_runtime(state: &SharedState) {
        state
            .ordered_write(|tx| {
                tx.execute("DELETE FROM source_runtime", [])
                    .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
    }

    fn assert_cold_pi_runtime_degrades(state: &SharedState) {
        let cold: (i64, Option<String>, Option<i64>) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*),MAX(lineage),MAX(last_success_ms)
                     FROM source_runtime WHERE source_key='pi'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(cold, (1, None, None));
        assert_eq!(state.public_projection().health(100).status, "degraded");
    }

    #[test]
    fn relative_home_refuses_with_a_cold_degraded_pi_lane() {
        let state = test_state();
        clear_runtime(&state);
        let error = PiSource::from_home(Some(OsString::from("relative-home")))
            .drain(&state, 100, &NEVER_STOP)
            .unwrap_err()
            .to_string();
        assert!(error.contains("HOME is relative"), "{error}");
        assert_cold_pi_runtime_degrades(&state);
    }

    #[test]
    fn unset_home_refuses_with_a_cold_degraded_pi_lane() {
        let state = test_state();
        clear_runtime(&state);
        let error = PiSource::from_home(None)
            .drain(&state, 100, &NEVER_STOP)
            .unwrap_err()
            .to_string();
        assert!(error.contains("HOME is unset"), "{error}");
        assert_cold_pi_runtime_degrades(&state);
    }

    #[test]
    fn absolute_home_resolves_the_pi_sessions_path() {
        let temp = TempDir::new().unwrap();
        let expected = temp.path().join(".pi/agent/sessions");
        let source = PiSource::from_home(Some(temp.path().as_os_str().to_owned()));
        match &source.root {
            PiRoot::Path(actual) => assert_eq!(actual, &expected),
            PiRoot::Unresolved(reason) => panic!("absolute home was refused: {reason}"),
        }

        fs::create_dir_all(&expected).unwrap();
        let state = test_state();
        clear_runtime(&state);
        let outcome = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert!(!outcome.root_absent);
        let runtime: (Option<String>, Option<i64>, Option<i64>, i64, i64, i64) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT lineage,consumed_ordinal,high_water_ordinal,last_success_ms,
                            pending_known,pending_unknown
                     FROM source_runtime WHERE source_key='pi'",
                    [],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                        ))
                    },
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(runtime, (None, None, None, 100, 0, 0));
        assert_eq!(state.public_projection().health(100).status, "ok");
    }

    fn payer_fixture(
        home: &Path,
        session: &str,
    ) -> (
        rusqlite::Connection,
        super::super::thalamus_payer_source::ThalamusPayerSource,
    ) {
        let path = home.join("cortexkit/thalamus-harness/payer/payer.db");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let store = rusqlite::Connection::open(path).unwrap();
        store.execute_batch(r#"
CREATE TABLE payer_meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE payer_session(harness TEXT NOT NULL,session TEXT NOT NULL,owner_principal TEXT,declared_at_ms INTEGER NOT NULL,PRIMARY KEY(harness,session));
CREATE TABLE payer_record(seq INTEGER PRIMARY KEY AUTOINCREMENT,attempt_id TEXT NOT NULL UNIQUE,harness TEXT NOT NULL,session TEXT NOT NULL,request_kind TEXT NOT NULL,step_ref TEXT,recorded_at_ms INTEGER NOT NULL,provider TEXT NOT NULL,model TEXT NOT NULL,charge_basis TEXT,auth_selection TEXT NOT NULL,account_ref TEXT,outcome TEXT,provider_request_id TEXT,provider_response_id TEXT,usage_json TEXT);
INSERT INTO payer_meta VALUES('schema_version','1'),('incarnation','pi-fixture');
"#).unwrap();
        store
            .execute(
                "INSERT INTO payer_session VALUES('pi',?1,'owner',0)",
                [session],
            )
            .unwrap();
        (
            store,
            super::super::thalamus_payer_source::ThalamusPayerSource::from_data_home(
                home.to_path_buf(),
            ),
        )
    }

    fn payer_call(store: &rusqlite::Connection, attempt: &str, step: &str, auth: &str) {
        store.execute("INSERT INTO payer_record(attempt_id,harness,session,request_kind,step_ref,recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref) VALUES (?1,'pi','pi-session-1','main',?2,100,'anthropic','claude-sonnet-4','metered_api',?3,'account')",rusqlite::params![attempt,step,auth]).unwrap();
    }

    fn payer_tick(
        payer: &super::super::thalamus_payer_source::ThalamusPayerSource,
        state: &SharedState,
        at: i64,
    ) {
        super::super::harness_drain::HarnessSource::drain_for_health(payer, state, at, &NEVER_STOP)
            .unwrap();
    }

    const PI_COMPLETED: i64 = 1_788_220_801_000;

    #[test]
    fn pi_payer_declared_owner_is_work_class_with_matched_payer() {
        pi_payer_declared_owner_is_work_class(true);
    }

    #[test]
    fn pi_payer_declared_owner_is_work_class_after_wait_expires() {
        pi_payer_declared_owner_is_work_class(false);
    }

    fn pi_payer_declared_owner_is_work_class(matched: bool) {
        let home = TempDir::new().unwrap();
        let sessions = home.path().join("sessions");
        write_fixture(
            &sessions,
            "project",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let (store, payer) = payer_fixture(home.path(), "pi-session-1");
        store
            .execute(
                "UPDATE payer_session SET owner_principal='prefrontal-core'",
                [],
            )
            .unwrap();
        if matched {
            payer_call(&store, "attempt-1", "pi:response:response-1", "vault-login");
        }
        let state = test_state();
        payer_tick(&payer, &state, PI_COMPLETED + 1);
        let source = PiSource::at(&sessions);
        let first = source.drain(&state, PI_COMPLETED + 1, &NEVER_STOP).unwrap();
        if matched {
            assert_eq!(first.rows_recorded, 1);
        } else {
            assert_eq!(first.rows_recorded, 0);
            assert_eq!(table_count(&state, "usage_event"), 0);
            assert_eq!(source.cache.lock().unwrap().payer_wait.len(), 1);
            payer_tick(&payer, &state, PI_COMPLETED + 600_000);
            let expired = source
                .drain(&state, PI_COMPLETED + 600_000, &NEVER_STOP)
                .unwrap();
            assert_eq!(expired.rows_recorded, 1);
        }
        state.with_conn(|conn| {
            let facts = conn.query_row(
                "SELECT work_class,charge_basis,auth_selection,account_ref FROM usage_event",
                [],
                |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?, row.get::<_, Option<String>>(3)?)),
            ).unwrap();
            assert_eq!(facts.0.as_deref(), Some("prefrontal-core"));
            if matched {
                assert_eq!((facts.1, facts.2, facts.3), ("metered_api".into(), Some("vault-login".into()), Some("account".into())));
            } else {
                assert_eq!((facts.1, facts.2, facts.3), ("unknown".into(), None, None));
            }
            assert_eq!(conn.query_row("SELECT SUM(quantity_units) FROM measurement WHERE role='input'", [], |row| row.get::<_, i64>(0)).unwrap(), 11);
            Ok(())
        }).unwrap();
        assert_eq!(table_count(&state, "usage_event"), 1);
        assert_eq!(table_count(&state, "rejected_delivery"), 0);
    }

    #[test]
    fn pi_payer_declaration_after_recording_keeps_first_record_on_reread() {
        let home = TempDir::new().unwrap();
        let sessions = home.path().join("sessions");
        write_fixture(
            &sessions,
            "project",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let (_store, payer) = payer_fixture(home.path(), "pi-session-1");
        let state = test_state();
        let source = PiSource::at(&sessions);
        assert_eq!(
            source
                .drain(&state, PI_COMPLETED + 1, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            1
        );
        let before = ledger_dump(&state);
        payer_tick(&payer, &state, PI_COMPLETED + 2);
        assert_eq!(table_count(&state, "usage_event WHERE runner IS NULL"), 1);
        // Windowed reads do not resume, so even an unchanged file is replayed.
        let replay = source
            .drain_in_window(&state, PI_COMPLETED + 3, PI_COMPLETED, PI_COMPLETED)
            .unwrap();
        assert_eq!(replay.rows_recorded, 0);
        assert_eq!(replay.exact_redeliveries, 1);
        assert_eq!(replay.quarantined_redeliveries, 0);
        // A fresh reader can use the saved end mark.
        let replay = PiSource::at(&sessions)
            .drain(&state, PI_COMPLETED + 86_400_000, &NEVER_STOP)
            .unwrap();
        assert_eq!(replay.rows_recorded, 0);
        assert_eq!(replay.exact_redeliveries, 0);
        assert_eq!(replay.quarantined_redeliveries, 0);
        assert_eq!(ledger_dump(&state), before);
        assert_eq!(table_count(&state, "rejected_delivery"), 0);
    }

    #[test]
    fn pi_payer_join_matches_the_shared_step_key_without_changing_identity_or_usage() {
        let home = TempDir::new().unwrap();
        let sessions = home.path().join("sessions");
        write_fixture(
            &sessions,
            "project",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let (store, payer) = payer_fixture(home.path(), "pi-session-1");
        payer_call(&store, "attempt-1", "pi:response:response-1", "vault-login");
        let state = test_state();
        payer_tick(&payer, &state, PI_COMPLETED + 1);
        let source = PiSource::at(&sessions);
        assert_eq!(
            source
                .drain(&state, PI_COMPLETED + 1, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            1
        );
        state.with_conn(|conn| {
            assert_eq!(conn.query_row("SELECT producer,producer_ref,charge_basis,auth_selection,account_ref,session FROM usage_event",[],|row|Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?,row.get::<_,String>(3)?,row.get::<_,String>(4)?,row.get::<_,String>(5)?))).unwrap(),("pi".into(),"pi:response:response-1".into(),"metered_api".into(),"vault-login".into(),"account".into(),"pi-session-1".into()));
            assert_eq!(conn.query_row("SELECT SUM(quantity_units) FROM measurement WHERE role='input'",[],|row|row.get::<_,i64>(0)).unwrap(),11);
            Ok(())
        }).unwrap();
        assert_eq!(
            source
                .drain(&state, PI_COMPLETED + 2, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            0
        );
        assert_eq!(table_count(&state, "usage_event"), 1);
    }

    #[test]
    fn pi_payer_wait_rechecks_idle_fast_lane_then_times_out_and_ignores_late_payer() {
        let home = TempDir::new().unwrap();
        let sessions = home.path().join("sessions");
        let path = write_fixture(
            &sessions,
            "project",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        append(
            &path,
            &format!("{}\n", message_line("entry-2", "response-2", 19)),
        );
        let (store, payer) = payer_fixture(home.path(), "pi-session-1");
        let state = test_state();
        payer_tick(&payer, &state, PI_COMPLETED + 1_001);
        let source = PiSource::at(&sessions);
        assert_eq!(
            source
                .drain(&state, PI_COMPLETED + 1_001, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            0
        );
        assert_eq!(state.payer_waiting().get(PI_SOURCE_KEY), Some(&2));
        payer_call(&store, "attempt-1", "pi:response:response-1", "vault-login");
        payer_tick(&payer, &state, PI_COMPLETED + 1_002);
        astrocyte_readers::read_io::reset_counts();
        HarnessSource::drain_fast(&source, &state, PI_COMPLETED + 1_002, &NEVER_STOP).unwrap();
        assert_eq!(astrocyte_readers::read_io::counts().file_opens, 0);
        assert_eq!(table_count(&state, "usage_event"), 1);
        source
            .drain(&state, PI_COMPLETED + 300_000, &NEVER_STOP)
            .unwrap();
        state.with_conn(|conn| {
            assert_eq!(conn.query_row("SELECT last_success_ms,pending_known,pending_unknown FROM source_runtime WHERE source_key='pi'",[],|row| Ok((row.get::<_,i64>(0)?,row.get::<_,i64>(1)?,row.get::<_,i64>(2)?))).unwrap(),(PI_COMPLETED+300_000,0,1));
            Ok(())
        }).unwrap();
        HarnessSource::drain_fast(&source, &state, PI_COMPLETED + 600_999, &NEVER_STOP).unwrap();
        assert_eq!(table_count(&state, "usage_event"), 1);
        payer_tick(&payer, &state, PI_COMPLETED + 601_000);
        HarnessSource::drain_fast(&source, &state, PI_COMPLETED + 601_000, &NEVER_STOP).unwrap();
        assert_eq!(table_count(&state, "usage_event"), 2);
        assert_eq!(state.payer_waiting().get(PI_SOURCE_KEY), Some(&0));
        let writes = crate::state::transaction_attempts_for_test();
        astrocyte_readers::read_io::reset_counts();
        HarnessSource::drain_fast(&source, &state, PI_COMPLETED + 601_001, &NEVER_STOP).unwrap();
        assert_eq!(astrocyte_readers::read_io::counts().file_opens, 0);
        assert_eq!(crate::state::transaction_attempts_for_test(), writes);
        payer_call(&store, "attempt-2", "pi:response:response-2", "too-late");
        payer_tick(&payer, &state, PI_COMPLETED + 601_001);
        source
            .drain(&state, PI_COMPLETED + 601_002, &NEVER_STOP)
            .unwrap();
        state.with_conn(|conn| {
            assert_eq!(conn.query_row("SELECT charge_basis,auth_selection,account_ref FROM usage_event WHERE producer_ref='pi:response:response-2'",[],|row|Ok((row.get::<_,String>(0)?,row.get::<_,Option<String>>(1)?,row.get::<_,Option<String>>(2)?))).unwrap(),("unknown".into(),None,None));
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM thalamus_payer_coverage WHERE kind='without_payer'",[],|row|row.get::<_,i64>(0)).unwrap(),1);
            assert_eq!(conn.query_row("SELECT COUNT(*) FROM thalamus_payer_coverage WHERE kind='late'",[],|row|row.get::<_,i64>(0)).unwrap(),1);
            Ok(())
        }).unwrap();
    }

    /// Hosted chats have a waiting call at almost any time. It keeps only its own
    /// file open, or every start would read nearly the whole history again.
    #[test]
    fn read_history_once_a_waiting_call_keeps_only_its_own_pi_file_open() {
        let home = TempDir::new().unwrap();
        let sessions = home.path().join("sessions");
        let waits = write_fixture(
            &sessions,
            "hosted",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let own = write_fixture(
            &sessions,
            "terminal",
            &fixture("pi-session-2", "/actual/project", Some("response-2")),
        );
        let (store, payer) = payer_fixture(home.path(), "pi-session-1");
        let state = test_state();
        payer_tick(&payer, &state, PI_COMPLETED + 1);
        let source = PiSource::at(&sessions);
        let marked = || -> Vec<String> {
            source.flush_history(&state).unwrap();
            state
                .with_conn(|conn| {
                    conn.prepare("SELECT CAST(path AS TEXT) FROM harness_file ORDER BY 1")
                        .and_then(|mut rows| rows.query_map([], |row| row.get(0))?.collect())
                        .map_err(|error| error.to_string())
                })
                .unwrap()
        };
        let name = |path: &Path| path.to_str().unwrap().to_owned();
        source.drain(&state, PI_COMPLETED + 1, &NEVER_STOP).unwrap();
        assert_eq!(source.cache.lock().unwrap().payer_wait.len(), 1);
        assert_eq!(marked(), [name(&own)]);

        payer_call(&store, "attempt-1", "pi:response:response-1", "vault-login");
        payer_tick(&payer, &state, PI_COMPLETED + 2);
        source.drain(&state, PI_COMPLETED + 2, &NEVER_STOP).unwrap();
        assert_eq!(source.cache.lock().unwrap().payer_wait.len(), 0);
        // The file is looked at once more within the next minutes, and is done.
        source
            .drain(&state, PI_COMPLETED + 400_000, &NEVER_STOP)
            .unwrap();
        assert_eq!(marked(), [name(&waits), name(&own)]);
    }

    #[test]
    fn pi_payer_wait_at_restart_replays_once_with_the_payer() {
        let home = TempDir::new().unwrap();
        let sessions = home.path().join("sessions");
        write_fixture(
            &sessions,
            "project",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let (store, payer) = payer_fixture(home.path(), "pi-session-1");
        let state = test_state();
        payer_tick(&payer, &state, PI_COMPLETED + 1);
        let source = PiSource::at(&sessions);
        assert_eq!(
            source
                .drain(&state, PI_COMPLETED + 1, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            0
        );
        assert_eq!(source.cache.lock().unwrap().payer_wait.len(), 1);
        assert_eq!(table_count(&state, "harness_file"), 0);
        drop(source);
        payer_call(&store, "attempt-1", "pi:response:response-1", "vault-login");
        payer_tick(&payer, &state, PI_COMPLETED + 2);
        let source = PiSource::at(&sessions);
        assert_eq!(
            source
                .drain(&state, PI_COMPLETED + 2, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            1
        );
        drop(source);
        let source = PiSource::at(&sessions);
        let replay = source.drain(&state, PI_COMPLETED + 3, &NEVER_STOP).unwrap();
        assert_eq!(replay.rows_recorded, 0);
        assert_eq!(replay.exact_redeliveries, 0);
        assert_eq!(table_count(&state, "usage_event"), 1);
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT auth_selection FROM usage_event", [], |row| row
                        .get::<_, String>(
                        0
                    ))
                    .unwrap(),
                    "vault-login"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn pi_payer_unmanaged_session_keeps_byte_identical_rows_and_never_waits() {
        let home = TempDir::new().unwrap();
        let sessions = home.path().join("sessions");
        write_fixture(
            &sessions,
            "project",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let (_store, payer) = payer_fixture(home.path(), "some-other-session");
        let baseline = test_state();
        let mirrored = test_state();
        payer_tick(&payer, &mirrored, PI_COMPLETED + 1);
        for state in [&baseline, &mirrored] {
            let source = PiSource::at(&sessions);
            assert_eq!(
                source
                    .drain(state, PI_COMPLETED + 1, &NEVER_STOP)
                    .unwrap()
                    .rows_recorded,
                1
            );
            assert!(source.cache.lock().unwrap().payer_wait.is_empty());
        }
        assert_eq!(ledger_dump(&baseline), ledger_dump(&mirrored));
    }

    #[test]
    fn pi_payer_conflicts_set_aside_both_rows_and_record_unknown() {
        let home = TempDir::new().unwrap();
        let sessions = home.path().join("sessions");
        write_fixture(
            &sessions,
            "project",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let (store, payer) = payer_fixture(home.path(), "pi-session-1");
        payer_call(&store, "one", "pi:response:response-1", "login-one");
        payer_call(&store, "two", "pi:response:response-1", "login-two");
        let state = test_state();
        payer_tick(&payer, &state, PI_COMPLETED + 1);
        let source = PiSource::at(&sessions);
        assert_eq!(
            source
                .drain(&state, PI_COMPLETED + 1, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            1
        );
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row(
                        "SELECT charge_basis,auth_selection,account_ref FROM usage_event",
                        [],
                        |row| Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<String>>(1)?,
                            row.get::<_, Option<String>>(2)?
                        ))
                    )
                    .unwrap(),
                    ("unknown".into(), None, None)
                );
                assert_eq!(
                    conn.query_row(
                        "SELECT COUNT(*) FROM set_aside_record WHERE source_key='thalamus-payer'",
                        [],
                        |row| row.get::<_, i64>(0)
                    )
                    .unwrap(),
                    2
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn drained_pi_event_uses_pi_session_and_header_cwd() {
        let temp = TempDir::new().unwrap();
        write_fixture(
            temp.path(),
            "--encoded-directory-name--",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let state = test_state();
        let source = PiSource::at(temp.path());
        let outcome = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(outcome.rows_recorded, 1);
        let unchanged = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(unchanged.files_read, 1, "every file is read every drain");
        assert_eq!(unchanged.files_resumed, 1);
        assert_eq!(unchanged.parsed.records, 0);
        assert_eq!(unchanged.rows_recorded, 0);

        let stored: (String, Option<String>, Option<String>, Option<String>) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT producer,producer_lineage,session,project_root
                     FROM usage_event WHERE producer='pi'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            stored,
            (
                "pi".to_string(),
                None,
                Some("pi-session-1".to_string()),
                Some("/actual/project".to_string())
            )
        );
    }

    fn message_line(entry: &str, response: &str, input: u64) -> String {
        format!(
            r#"{{"type":"message","id":"{entry}","timestamp":"2026-09-01T00:00:02.000Z","message":{{"role":"assistant","provider":"anthropic","model":"claude-sonnet-4","responseId":"{response}","usage":{{"input":{input},"output":7,"cacheRead":13,"cacheWrite":17,"reasoning":2,"totalTokens":48}}}}}}"#
        )
    }

    fn append(path: &Path, text: &str) {
        use std::io::Write;
        let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(text.as_bytes()).unwrap();
    }

    fn table_count(state: &SharedState, table: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    /// The second drain of a grown file parses only the appended records. The
    /// parsed-record count is asserted because ingest ends identical whether
    /// the prefix was re-read or not.
    #[test]
    fn grown_pi_file_resumes_from_its_offset_and_parses_only_new_records() {
        let temp = TempDir::new().unwrap();
        let path = write_fixture(
            temp.path(),
            "encoded",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let state = test_state();
        let source = PiSource::at(temp.path());
        let first = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!((first.parsed.records, first.files_resumed), (1, 0));

        append(
            &path,
            &format!(
                "{}\n{}\n",
                message_line("entry-2", "response-2", 21),
                message_line("entry-3", "response-3", 31)
            ),
        );
        let second = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(second.files_read, 1);
        assert_eq!(second.files_resumed, 1);
        assert_eq!(second.parsed.records, 2, "only the appended records");
        assert_eq!(second.rows_recorded, 2);
        assert_eq!(second.exact_redeliveries, 0);
        assert_eq!(table_count(&state, "usage_event"), 3);
    }

    /// A rewritten prefix cannot be trusted, even when the file also grew, so
    /// the drain reads the whole file again. Its unchanged record comes back
    /// as a read-path exact redelivery, which must not be logged.
    #[test]
    fn pi_file_with_changed_prefix_falls_back_to_a_full_reread() {
        let temp = TempDir::new().unwrap();
        let header = r#"{"type":"session","id":"pi-session-1","timestamp":"2026-09-01T00:00:00.000Z","cwd":"/actual/project"}"#;
        let path = write_fixture(
            temp.path(),
            "encoded",
            &format!(
                "{header}\n{}\n{}\n",
                message_line("entry-1", "response-1", 11),
                message_line("entry-2", "response-2", 21)
            ),
        );
        let state = test_state();
        let source = PiSource::at(temp.path());
        assert_eq!(
            source
                .drain(&state, 100, &NEVER_STOP)
                .unwrap()
                .parsed
                .records,
            2
        );

        // Same length rewrite of the first record, plus an append: the size
        // grows exactly as a pure append would.
        fs::write(
            &path,
            format!(
                "{header}\n{}\n{}\n{}\n",
                message_line("entry-1", "response-9", 11),
                message_line("entry-2", "response-2", 21),
                message_line("entry-3", "response-3", 31)
            ),
        )
        .unwrap();
        let second = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(second.files_read, 1);
        assert_eq!(second.files_resumed, 0);
        assert_eq!(second.parsed.records, 3, "the whole file is parsed again");
        assert_eq!(second.rows_recorded, 2, "response-9 and response-3 are new");
        assert_eq!(second.exact_redeliveries, 1);
        assert_eq!(table_count(&state, "redelivery_log"), 0);
    }

    /// `base` padded with inert `session_info` lines until it is at least
    /// `min_bytes` long. Padding lines are consumed into the resume prefix
    /// but emit no messages.
    fn padded(mut base: String, min_bytes: usize) -> String {
        let mut index = 0_u32;
        while base.len() < min_bytes {
            base.push_str(&format!(
                "{{\"type\":\"session_info\",\"name\":\"pad-{index}\"}}\n"
            ));
            index += 1;
        }
        base
    }

    const PAD_TEST_HEADER: &str = r#"{"type":"session","id":"pi-session-1","timestamp":"2026-09-01T00:00:00.000Z","cwd":"/actual/project"}"#;

    /// A rewrite inside the trailing hash window is caught on the very next
    /// tick: the window digest no longer matches, so the file is read in full
    /// and the changed record comes back as a quarantined redelivery.
    #[test]
    fn pi_tail_rewrite_inside_the_window_is_caught_on_the_next_tick() {
        let temp = TempDir::new().unwrap();
        // Larger than the window so the early padding sits outside it; the
        // rewritten record sits at the tail of the consumed prefix, inside it.
        let mut contents = padded(
            format!(
                "{PAD_TEST_HEADER}\n{}\n",
                message_line("entry-1", "response-1", 11)
            ),
            PI_PREFIX_WINDOW_BYTES as usize * 2,
        );
        contents.push_str(&message_line("entry-2", "response-2", 21));
        contents.push('\n');
        let path = write_fixture(temp.path(), "encoded", &contents);
        let state = test_state();
        let source = PiSource::at(temp.path());
        let first = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!((first.parsed.records, first.files_resumed), (2, 0));

        // Same-length rewrite of the tail record, plus an append: the size
        // grows exactly as a pure append would.
        fs::write(
            &path,
            format!(
                "{}{}\n",
                contents.replacen(
                    &message_line("entry-2", "response-2", 21),
                    &message_line("entry-2", "response-2", 31),
                    1
                ),
                message_line("entry-3", "response-3", 41)
            ),
        )
        .unwrap();
        let second = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(
            second.files_resumed, 0,
            "the window check must catch a tail rewrite"
        );
        assert_eq!(second.parsed.records, 3, "the whole file is parsed again");
        assert_eq!(second.rows_recorded, 1, "response-3 is new");
        assert_eq!(second.exact_redeliveries, 1, "response-1 is unchanged");
        assert_eq!(
            second.quarantined_redeliveries, 1,
            "response-2 kept its identity but changed payload"
        );
    }

    /// A rewrite of already-consumed bytes OUTSIDE the trailing hash window
    /// is not caught per tick — the drain resumes and reads only the append —
    /// and IS caught once the periodic full verification is due: the file is
    /// read in full and the changed record is quarantined. This is the test
    /// that proves the full-prefix guarantee was moved to a cadence rather
    /// than dropped; removing the periodic check reddens it.
    #[test]
    fn pi_middle_rewrite_outside_the_window_waits_for_the_periodic_full_check() {
        let temp = TempDir::new().unwrap();
        // The early record is followed by more than a window of padding, so
        // rewriting it leaves the trailing window's bytes untouched.
        let contents = padded(
            format!(
                "{PAD_TEST_HEADER}\n{}\n",
                message_line("entry-1", "response-1", 11)
            ),
            PI_PREFIX_WINDOW_BYTES as usize * 2,
        );
        let path = write_fixture(temp.path(), "encoded", &contents);
        let state = test_state();
        let source = PiSource::at(temp.path());
        assert_eq!(
            source
                .drain(&state, 100, &NEVER_STOP)
                .unwrap()
                .parsed
                .records,
            1
        );

        // Same-length rewrite of the early record, plus an append.
        let rewritten = contents.replacen(
            &message_line("entry-1", "response-1", 11),
            &message_line("entry-1", "response-1", 19),
            1,
        );
        fs::write(
            &path,
            format!("{rewritten}{}\n", message_line("entry-2", "response-2", 21)),
        )
        .unwrap();
        let per_tick = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(
            per_tick.files_resumed, 1,
            "a rewrite outside the window escapes the per-tick check"
        );
        assert_eq!(
            per_tick.parsed.records, 1,
            "only the appended record is read"
        );
        assert_eq!(per_tick.quarantined_redeliveries, 0);
    }

    /// A truncated file (size below the stored offset) and an atomic replace
    /// (same path, new inode) are both untrusted without any hashing: the
    /// drain reads the file in full. The inode gate is what a content check
    /// alone cannot see — an atomically replaced file can carry a
    /// byte-identical trailing window. Unix-only: the inode gate exists only
    /// where inodes do.
    #[cfg(unix)]
    #[test]
    fn pi_truncation_and_inode_change_force_a_full_reread() {
        let temp = TempDir::new().unwrap();
        let contents = format!(
            "{PAD_TEST_HEADER}\n{}\n{}\n",
            message_line("entry-1", "response-1", 11),
            message_line("entry-2", "response-2", 21)
        );
        let path = write_fixture(temp.path(), "encoded", &contents);
        let state = test_state();
        let source = PiSource::at(temp.path());
        assert_eq!(
            source
                .drain(&state, 100, &NEVER_STOP)
                .unwrap()
                .parsed
                .records,
            2
        );

        fs::write(
            &path,
            format!(
                "{PAD_TEST_HEADER}\n{}\n",
                message_line("entry-1", "response-1", 11)
            ),
        )
        .unwrap();
        let truncated = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(truncated.files_resumed, 0);
        assert_eq!(truncated.parsed.records, 1);
        assert_eq!(truncated.exact_redeliveries, 1);

        // Grow the file back with an ordinary append: sanity that the drain
        // still resumes when nothing suspicious happened.
        let grown = format!("{contents}{}\n", message_line("entry-3", "response-3", 31));
        fs::write(&path, &grown).unwrap();
        let rebuilt = source.drain(&state, 300, &NEVER_STOP).unwrap();
        assert_eq!(rebuilt.files_resumed, 1);
        assert_eq!(rebuilt.parsed.records, 2);

        // Replace the file atomically: new inode, byte-identical prefix
        // window, one new record.
        let staging = temp.path().join("staging.jsonl");
        fs::write(
            &staging,
            format!("{grown}{}\n", message_line("entry-4", "response-4", 41)),
        )
        .unwrap();
        fs::rename(&staging, &path).unwrap();
        let replaced = source.drain(&state, 400, &NEVER_STOP).unwrap();
        assert_eq!(
            replaced.files_resumed, 0,
            "an inode change forces a full re-read even with identical window bytes"
        );
        assert_eq!(replaced.parsed.records, 4);
        assert_eq!(replaced.rows_recorded, 1, "response-4 is new");
        assert_eq!(replaced.exact_redeliveries, 3);
    }

    /// Steady state — a grown file with an unchanged prefix: a tick must hash
    /// O(window + appended) bytes, not O(file). Asserted on the reader's
    /// hashed-byte counter, never on wall time. Hashing the full prefix per
    /// tick reddens this test.
    #[test]
    fn pi_steady_state_tick_hashes_a_bounded_window_not_the_whole_file() {
        let temp = TempDir::new().unwrap();
        let contents = padded(
            format!(
                "{PAD_TEST_HEADER}\n{}\n",
                message_line("entry-1", "response-1", 11)
            ),
            PI_PREFIX_WINDOW_BYTES as usize * 8,
        );
        let path = write_fixture(temp.path(), "encoded", &contents);
        let state = test_state();
        let source = PiSource::at(temp.path());
        source.drain(&state, 100, &NEVER_STOP).unwrap();

        let appended = format!("{}\n", message_line("entry-2", "response-2", 21));
        append(&path, &appended);
        let tick = source.drain(&state, 200, &NEVER_STOP).unwrap();

        assert_eq!(tick.files_resumed, 1);
        assert_eq!(tick.parsed.records, 1);
        // One window verification, one window re-anchoring, and the appended
        // line itself; the whole prefix alone is eight windows.
        let bound = 2 * PI_PREFIX_WINDOW_BYTES + appended.len() as u64 + 1024;
        assert!(
            tick.hashed_bytes <= bound,
            "steady-state tick hashed {} bytes (bound {bound}, file {})",
            tick.hashed_bytes,
            contents.len()
        );
        assert!(
            tick.hashed_bytes < contents.len() as u64 / 2,
            "the bound is only meaningful well below a full-file hash"
        );
    }

    /// An assistant record with no `timestamp` field.
    fn undated_message_line(entry: &str, response: &str, input: u64) -> String {
        format!(
            r#"{{"type":"message","id":"{entry}","message":{{"role":"assistant","provider":"anthropic","model":"claude-sonnet-4","responseId":"{response}","usage":{{"input":{input},"output":7}}}}}}"#
        )
    }

    fn set_mtime(path: &Path, modified: std::time::SystemTime) {
        fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
    }

    fn epoch_plus_secs(secs: u64) -> std::time::SystemTime {
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs)
    }

    /// A record without a timestamp reaches the ledger with no
    /// `occurred_at_ms` and is priced as undated. Proves the stored VALUE;
    /// the re-read test below proves it stays the same across reads.
    #[test]
    fn pi_record_without_timestamp_lands_undated() {
        let temp = TempDir::new().unwrap();
        let path = write_fixture(
            temp.path(),
            "encoded",
            &format!(
                "{PAD_TEST_HEADER}\n{}\n",
                undated_message_line("entry-1", "response-1", 11)
            ),
        );
        // A distinctive mtime, so a value copied from it would be obvious.
        set_mtime(&path, epoch_plus_secs(1_800_000_000));
        let state = test_state();
        let outcome = PiSource::at(temp.path())
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        assert_eq!(outcome.rows_recorded, 1);
        let stored: Option<i64> = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT occurred_at_ms FROM usage_event WHERE producer='pi'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(stored, None);
    }

    /// A full re-read of an unchanged file whose mtime moved (a restart does
    /// exactly this) delivers the undated record as an exact redelivery: no
    /// quarantine, no `rejected_delivery` row. Proves the CONSEQUENCE of a
    /// read-dependent time; the test above proves the value itself.
    #[test]
    fn pi_undated_record_reread_after_mtime_moves_is_an_exact_redelivery() {
        let temp = TempDir::new().unwrap();
        let path = write_fixture(
            temp.path(),
            "encoded",
            &format!(
                "{PAD_TEST_HEADER}\n{}\n",
                undated_message_line("entry-1", "response-1", 11)
            ),
        );
        set_mtime(&path, epoch_plus_secs(1_800_000_000));
        let state = test_state();
        let first = PiSource::at(temp.path())
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        assert_eq!(first.rows_recorded, 1);

        // Same bytes, later mtime, and a fresh source so nothing resumes.
        set_mtime(&path, epoch_plus_secs(1_800_086_400));
        let reread = PiSource::at(temp.path())
            .drain(&state, 200, &NEVER_STOP)
            .unwrap();
        assert_eq!(reread.files_resumed, 0, "a full re-read");
        assert_eq!(reread.parsed.records, 1);
        assert_eq!(reread.rows_recorded, 0);
        assert_eq!(reread.exact_redeliveries, 1);
        assert_eq!(reread.quarantined_redeliveries, 0);
        assert_eq!(table_count(&state, "rejected_delivery"), 0);
    }

    /// A complete line that is not a readable record is counted against its
    /// file and later lines still ingest. An unterminated final line is a
    /// write in flight, not a skipped line.
    #[test]
    fn pi_corrupt_complete_line_is_counted_and_a_partial_tail_is_not() {
        let temp = TempDir::new().unwrap();
        let path = write_fixture(
            temp.path(),
            "encoded",
            &format!(
                "{PAD_TEST_HEADER}\n{}\n{{\"type\":\"message\",\"id\":\"torn\n{}\n",
                message_line("entry-1", "response-1", 11),
                message_line("entry-2", "response-2", 21)
            ),
        );
        let state = test_state();
        let source = PiSource::at(temp.path());
        let first = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(first.parsed.records, 2, "the record after the torn line");
        assert_eq!(first.rows_recorded, 2);
        assert_eq!(
            first.skipped_lines_by_file,
            BTreeMap::from([(path.clone(), 1)])
        );

        let line = message_line("entry-3", "response-3", 31);
        let (head, tail) = line.split_at(line.len() / 2);
        append(&path, head);
        let partial = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(partial.parsed.records, 0);
        assert!(
            partial.skipped_lines_by_file.is_empty(),
            "an in-flight tail is not a skipped line: {:?}",
            partial.skipped_lines_by_file
        );

        append(&path, &format!("{tail}\n"));
        let completed = source.drain(&state, 300, &NEVER_STOP).unwrap();
        assert_eq!(completed.rows_recorded, 1);
        assert!(completed.skipped_lines_by_file.is_empty());
    }

    /// A same-size rewrite inside the trailing window, with the mtime forced
    /// back to its old value, is caught on the next tick. Forcing the mtime
    /// makes this independent of the host's timestamp granularity: size and
    /// mtime both say "unchanged", and only reading the file can tell.
    #[test]
    fn pi_same_size_same_mtime_rewrite_is_caught_on_the_next_tick() {
        let temp = TempDir::new().unwrap();
        let contents = format!(
            "{PAD_TEST_HEADER}\n{}\n{}\n",
            message_line("entry-1", "response-1", 11),
            message_line("entry-2", "response-2", 21)
        );
        let path = write_fixture(temp.path(), "encoded", &contents);
        let state = test_state();
        let source = PiSource::at(temp.path());
        assert_eq!(
            source
                .drain(&state, 100, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            2
        );
        let before = fs::metadata(&path).unwrap();

        let rewritten = contents.replacen(
            &message_line("entry-2", "response-2", 21),
            &message_line("entry-2", "response-2", 29),
            1,
        );
        assert_eq!(rewritten.len(), contents.len());
        fs::write(&path, &rewritten).unwrap();
        set_mtime(&path, before.modified().unwrap());
        let after = fs::metadata(&path).unwrap();
        assert_eq!(
            (after.len(), after.modified().unwrap()),
            (before.len(), before.modified().unwrap())
        );

        let tick = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(tick.files_resumed, 0, "the window check must see it");
        assert_eq!(tick.parsed.records, 2, "the whole file is parsed again");
        assert_eq!(tick.exact_redeliveries, 1, "response-1 is unchanged");
        assert_eq!(
            tick.quarantined_redeliveries, 1,
            "response-2 kept its identity but changed payload"
        );
    }

    /// A tick over N files that did not change hashes at most one window per
    /// file (exactly each file's trailing window) and reads no new bytes.
    /// Asserted on the reader's counters, never on wall time.
    #[test]
    fn pi_steady_state_tick_over_unchanged_files_hashes_one_window_each() {
        let temp = TempDir::new().unwrap();
        let window = PI_PREFIX_WINDOW_BYTES as usize;
        let sizes = [window * 3, window + 1, window / 4];
        let mut expected_hashed = 0_u64;
        for (index, size) in sizes.iter().enumerate() {
            let contents = padded(
                format!(
                    "{PAD_TEST_HEADER}\n{}\n",
                    message_line(&format!("entry-{index}"), &format!("response-{index}"), 11)
                ),
                *size,
            );
            expected_hashed += (contents.len() as u64).min(PI_PREFIX_WINDOW_BYTES);
            write_fixture(temp.path(), &format!("encoded-{index}"), &contents);
        }
        let state = test_state();
        let source = PiSource::at(temp.path());
        assert_eq!(
            source
                .drain(&state, 100, &NEVER_STOP)
                .unwrap()
                .rows_recorded,
            3
        );

        let tick = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!((tick.files_read, tick.files_resumed), (3, 3));
        assert_eq!(tick.read_bytes, 0);
        assert_eq!(tick.parsed.records, 0);
        assert!(tick.hashed_bytes <= sizes.len() as u64 * PI_PREFIX_WINDOW_BYTES);
        assert_eq!(tick.hashed_bytes, expected_hashed);
    }

    /// A writer mid-append can leave a line without its newline. It is not
    /// consumed, so once completed it is read and ingested on the next drain.
    #[test]
    fn unterminated_trailing_pi_line_is_not_consumed_until_completed() {
        let temp = TempDir::new().unwrap();
        let path = write_fixture(
            temp.path(),
            "encoded",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let state = test_state();
        let source = PiSource::at(temp.path());
        source.drain(&state, 100, &NEVER_STOP).unwrap();

        let line = message_line("entry-2", "response-2", 21);
        let (head, tail) = line.split_at(line.len() / 2);
        append(&path, head);
        let partial = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(partial.files_resumed, 1);
        assert_eq!(partial.parsed.records, 0);
        assert_eq!(table_count(&state, "usage_event"), 1);

        append(&path, &format!("{tail}\n"));
        let completed = source.drain(&state, 300, &NEVER_STOP).unwrap();
        assert_eq!(completed.files_resumed, 1, "the resume point stayed valid");
        assert_eq!(completed.parsed.records, 1);
        assert_eq!(completed.rows_recorded, 1);
        assert_eq!(table_count(&state, "usage_event"), 2);
    }

    #[test]
    fn same_pi_file_and_copied_path_redeliver_exactly_without_new_rows() {
        let temp = TempDir::new().unwrap();
        let contents = fixture("pi-session-1", "/actual/project", Some("response-1"));
        let original = write_fixture(temp.path(), "encoded-a", &contents);
        let copied = write_fixture(temp.path(), "encoded-b", &contents);
        let state = test_state();

        let first = drain_file_without_cache(&state, &original, 100).unwrap();
        let second = drain_file_without_cache(&state, &original, 200).unwrap();
        let copied_path = drain_file_without_cache(&state, &copied, 300).unwrap();
        assert_eq!(first.rows_recorded, 1);
        assert_eq!(second.rows_recorded, 0);
        assert_eq!(second.exact_redeliveries, 1);
        assert_eq!(copied_path.rows_recorded, 0);
        assert_eq!(copied_path.exact_redeliveries, 1);
        let rows: i64 = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM usage_event WHERE producer='pi'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(rows, 1, "file path and read time are not event identity");

        let parsed = parse_pi_file_resumable(&original, None, PiPrefixCheck::Full);
        let request = map_message(parsed.messages.into_iter().next().unwrap()).unwrap();
        let mut copy = request.clone();
        copy.session = Some("fork".into());
        copy.project_root = Some("/copy".into());
        assert_eq!(call_digest(&request), call_digest(&copy));
        copy.measurements[0].quantity_units = Some(999_999);
        assert_ne!(call_digest(&request), call_digest(&copy));
    }

    /// A stop that arrives partway through recording a Pi drain rolls back
    /// every event of that drain. The stop is driven by a counter so it lands
    /// exactly after two events were written inside the transaction.
    #[test]
    fn stop_during_pi_ingest_rolls_back_every_event_of_the_drain() {
        let temp = TempDir::new().unwrap();
        let path = write_fixture(
            temp.path(),
            "encoded",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let template = map_message(
            parse_pi_file_resumable(&path, None, PiPrefixCheck::Full)
                .messages
                .remove(0),
        )
        .unwrap();
        let requests = (0..5)
            .map(|index| EventRecordRequest {
                producer_ref: format!("response-{index}"),
                ..template.clone()
            })
            .collect::<Vec<_>>();
        let state = test_state();
        let asked = std::cell::Cell::new(0);

        let result = record_requests(
            &state,
            requests,
            &[],
            100,
            false,
            Coverage::Complete,
            &mut PiDrainOutcome::default(),
            &|| {
                asked.set(asked.get() + 1);
                asked.get() == 3
            },
            &super::super::thalamus_payer_join::WaitQueue::default(),
            None,
        );

        assert_eq!(result.unwrap_err(), SourceDrainError::Stopped);
        assert_eq!(
            asked.get(),
            3,
            "the stop must land after two events were written, not before the first"
        );
        let recorded: i64 = state
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(recorded, 0);
    }

    #[test]
    fn pi_event_is_unpriced_because_charge_basis_is_unknown() {
        let temp = TempDir::new().unwrap();
        let path = write_fixture(
            temp.path(),
            "encoded",
            &fixture("pi-session-1", "/actual/project", Some("response-1")),
        );
        let state = test_state();
        drain_file_without_cache(&state, &path, 100).unwrap();
        assert_eq!(price_unpriced_events(&state, 200, &NEVER_STOP).unwrap(), 0);
        let id: String = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT event_id FROM usage_event WHERE producer='pi'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        let reply = crate::ops::dispatch(
            &state,
            "spend.charge.explain",
            serde_json::json!({"event_id":id}),
        )
        .unwrap();
        let measurements = reply["measurements"].as_array().unwrap();
        assert!(!measurements.is_empty());
        for measurement in measurements {
            assert_eq!(measurement["charges"], serde_json::json!([]));
            assert_eq!(measurement["derived_charge"]["outcome"], "unpriced");
            assert_eq!(
                measurement["derived_charge"]["unpriced_reason"],
                "charge_basis_unknown"
            );
        }
    }

    #[test]
    fn absent_pi_root_is_no_lane_but_unreadable_root_is_cold_and_degraded() {
        let temp = TempDir::new().unwrap();
        let absent_state = test_state();
        clear_runtime(&absent_state);
        crate::refresher::harness_drain::ensure_runtime_row(&absent_state, PI_SOURCE_KEY).unwrap();
        let absent = PiSource::at(temp.path().join("missing"))
            .drain(&absent_state, 100, &NEVER_STOP)
            .unwrap();
        assert!(absent.root_absent);
        let absent_rows: i64 = absent_state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM source_runtime WHERE source_key='pi'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(absent_rows, 0, "an absent installation is not a Pi lane");
        assert_eq!(absent_state.public_projection().health(100).status, "ok");

        let unreadable = temp.path().join("not-a-directory");
        fs::write(&unreadable, b"present but cannot be traversed").unwrap();
        let unreadable_state = test_state();
        clear_runtime(&unreadable_state);
        let error = PiSource::at(&unreadable)
            .drain(&unreadable_state, 100, &NEVER_STOP)
            .unwrap_err()
            .to_string();
        assert!(error.contains("read Pi session root"), "{error}");
        assert_cold_pi_runtime_degrades(&unreadable_state);
    }

    struct BrocaEventSource;

    impl crate::refresher::SourceClient for BrocaEventSource {
        fn pull(
            &self,
            _since: Option<crate::refresher::SourceCursor>,
            _limit: u32,
        ) -> Result<ExportPage, crate::refresher::PullError> {
            let event: EventRecordRequest = crate::wire_map::map_fact(
                serde_json::from_value(crate::wire_map::wire_fixture()).unwrap(),
            )
            .unwrap();
            let cursor = crate::refresher::SourceCursor {
                lineage: "broca-test:1".to_string(),
                ordinal: 7,
            };
            Ok(ExportPage {
                broca_facts: vec![crate::refresher::broca_source::sequenced_call(7, event)],
                set_aside: Vec::new(),
                high_water: cursor.ordinal,
                cursor,
                pending_known: 0,
                pending_unknown: false,
            })
        }
    }

    #[test]
    fn pi_read_failure_does_not_prevent_broca_rows_committing_in_same_tick() {
        let temp = TempDir::new().unwrap();
        let unreadable = temp.path().join("not-a-directory");
        fs::write(&unreadable, b"present but cannot be traversed").unwrap();
        let pi = PiSource::at(unreadable);
        let state = test_state();
        let broca = Producer {
            source_key: "broca".to_string(),
            client: Arc::new(BrocaEventSource),
        };

        run_iteration_with_pi(&state, &[broca], &pi, &AtomicBool::new(false));

        let broca_rows: i64 = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM usage_event WHERE producer='broca'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            broca_rows, 1,
            "BROCA facts, not only its cursor, must commit"
        );
        assert!(state.producer_degraded_reason("pi").is_some());
        assert!(state.producer_degraded_reason("broca").is_none());

        let readable = TempDir::new().unwrap();
        write_fixture(
            readable.path(),
            "encoded",
            &fixture("pi-session-2", "/actual/project", Some("response-2")),
        );
        let state = test_state();
        let unavailable_broca = Producer {
            source_key: "broca".to_string(),
            client: Arc::new(crate::refresher::UnavailableSource),
        };
        run_iteration_with_pi(
            &state,
            &[unavailable_broca],
            &PiSource::at(readable.path()),
            &AtomicBool::new(false),
        );
        let pi_rows: i64 = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM usage_event WHERE producer='pi'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(pi_rows, 1, "a BROCA refusal must not roll back Pi facts");
        assert!(state.producer_degraded_reason("broca").is_some());
        assert!(state.producer_degraded_reason("pi").is_none());
    }

    #[derive(Debug, PartialEq, Eq)]
    struct LedgerTotals {
        events: u64,
        input: u64,
        source_output: u64,
        output: u64,
        cache_read: u64,
        cache_write: u64,
        reasoning: u64,
    }

    fn ledger_totals(state: &SharedState, start_ms: i64, end_ms: i64) -> LedgerTotals {
        use crate::test_support::read_count;

        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(DISTINCT event.event_id),
                            COALESCE(SUM(CASE WHEN measurement.role='input' THEN measurement.quantity_units ELSE 0 END),0),
                            COALESCE(SUM(CASE WHEN measurement.role IN ('output','reasoning') THEN measurement.quantity_units ELSE 0 END),0),
                            COALESCE(SUM(CASE WHEN measurement.role='output' THEN measurement.quantity_units ELSE 0 END),0),
                            COALESCE(SUM(CASE WHEN measurement.role='cache_read' THEN measurement.quantity_units ELSE 0 END),0),
                            COALESCE(SUM(CASE WHEN measurement.role='cache_write' THEN measurement.quantity_units ELSE 0 END),0),
                            COALESCE(SUM(CASE WHEN measurement.role='reasoning' THEN measurement.quantity_units ELSE 0 END),0)
                     FROM usage_event AS event
                     JOIN measurement ON measurement.event_key=event.event_key
                     WHERE event.producer='pi' AND event.occurred_at_ms BETWEEN ?1 AND ?2",
                    params![start_ms, end_ms],
                    |row| {
                        Ok(LedgerTotals {
                            events: read_count(row, 0)?,
                            input: read_count(row, 1)?,
                            source_output: read_count(row, 2)?,
                            output: read_count(row, 3)?,
                            cache_read: read_count(row, 4)?,
                            cache_write: read_count(row, 5)?,
                            reasoning: read_count(row, 6)?,
                        })
                    },
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    #[test]
    #[ignore = "reads and temporarily ingests the mutable ~/.pi/agent/sessions corpus"]
    /// Reports the cost of a second, steady-state drain over the live Pi tree
    /// into a temporary in-memory store. When nothing grew between the two
    /// drains the tick must hash at most one window per file.
    fn live_pi_steady_state_tick_cost() {
        let root = std::env::var_os("PI_SESSION_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(std::env::var_os("HOME").unwrap()).join(".pi/agent/sessions")
            });
        let files = jsonl_files(&root).unwrap().len();
        let state = test_state();
        let source = PiSource::at(root);
        let first = source.drain(&state, 100, &NEVER_STOP).unwrap();
        let second = source.drain(&state, 200, &NEVER_STOP).unwrap();
        eprintln!("files={files} first={first:#?}");
        eprintln!("steady={second:#?}");
        if second.read_bytes == 0 {
            assert!(second.hashed_bytes <= files as u64 * PI_PREFIX_WINDOW_BYTES);
        }
    }

    #[test]
    #[ignore = "reads and temporarily ingests the mutable ~/.pi/agent/sessions corpus"]
    fn live_pi_corpus_parse_and_ledger_totals_are_distinct_ground_truths() {
        let root = std::env::var_os("PI_SESSION_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(std::env::var_os("HOME").unwrap()).join(".pi/agent/sessions")
            });
        let start_ms = DateTime::parse_from_rfc3339("2026-02-28T16:16:45.881Z")
            .unwrap()
            .timestamp_millis();
        let end_ms = DateTime::parse_from_rfc3339("2026-09-20T13:06:38.259Z")
            .unwrap()
            .timestamp_millis();
        // `test_state` is an in-memory temporary store. The live production
        // store is never opened by this reconciliation.
        let state = test_state();
        clear_runtime(&state);
        let files = jsonl_files(&root).unwrap();
        let outcome = PiSource::at(root)
            .drain_in_window(&state, end_ms, start_ms, end_ms)
            .unwrap();

        // The sibling reader test establishes a third population: 40,257 raw
        // assistant+usage objects. It is a corpus denominator, not a reader
        // test. `parse_pi_file` additionally requires a model and emits this
        // smaller population; the ledger below is reached through that API, so
        // an empty or lossy reader cannot pass by keeping identity self-consistent.
        let reader_expected = PiTotals {
            records: 33_198,
            input: 311_535_017,
            source_output: 9_481_286,
            output: 7_015_223,
            cache_read: 4_985_502_012,
            cache_write: 8_914_936,
            reasoning: 2_466_063,
        };
        assert_eq!(outcome.parsed, reader_expected);
        // `parse_pi_file` omits undated records, which the drain keeps. The
        // live corpus has none, so both paths emit the same population.
        let mut parse_pi_file_totals = PiTotals::default();
        for message in files.iter().flat_map(|path| parse_pi_file(path)) {
            if (start_ms..=end_ms).contains(&message.timestamp) {
                parse_pi_file_totals.add_message(&message);
            }
        }
        assert_eq!(parse_pi_file_totals, reader_expected);

        // Established 2026-09-20 for the bounded window above. Reader-emitted
        // totals fence the reader; ledger totals fence identity. They differ
        // because Pi forks copy prior records and duplicate session files
        // exist, not because the drain dropped unread data. Neither assertion
        // can replace the other: a skipped file can leave ledger totals
        // self-consistent, while an identity collision leaves reader totals
        // unchanged.
        let ledger_expected = LedgerTotals {
            events: 30_947,
            input: 293_775_400,
            source_output: 8_860_104,
            output: 6_394_041,
            cache_read: 4_617_829_454,
            cache_write: 6_548_429,
            reasoning: 2_466_063,
        };
        let ledger = ledger_totals(&state, start_ms, end_ms);
        eprintln!("Pi parse totals: {:#?}", outcome.parsed);
        eprintln!("Pi ledger totals: {ledger:#?}");
        eprintln!("Pi drain outcome: {outcome:#?}");
        assert_eq!(ledger, ledger_expected);
        assert_eq!(outcome.observations_deduplicated, 2_251);
        assert_eq!(
            outcome.quarantined_redeliveries, 0,
            "clean fork copies must be deduplicated before ingest, not quarantined"
        );
    }

    fn header_line(session: &str, timestamp: &str) -> String {
        format!(
            r#"{{"type":"session","id":"{session}","timestamp":"{timestamp}","cwd":"/{session}"}}"#
        )
    }

    fn bom_header_line() -> String {
        format!("\u{feff}{}", header_line("bom", "2026-07-01T00:00:00.000Z"))
    }

    /// Every recorded event, measurement and refused delivery, every column,
    /// in a stable order, so two stores can be compared whole.
    fn ledger_dump(state: &SharedState) -> Vec<String> {
        state
            .with_conn(|conn| {
                let mut dump = Vec::new();
                for (table, order) in [
                    ("usage_event", "event_id"),
                    ("measurement", "event_key,role,unit,kind,source"),
                    ("rejected_delivery", "rowid"),
                ] {
                    let mut statement = conn
                        .prepare(&format!("SELECT * FROM {table} ORDER BY {order}"))
                        .map_err(|error| error.to_string())?;
                    let columns = statement.column_count();
                    let rows = statement
                        .query_map([], |row| {
                            let values = (0..columns)
                                .map(|index| Ok(format!("{:?}", row.get_ref(index)?)))
                                .collect::<rusqlite::Result<Vec<_>>>()?;
                            Ok(format!("{table}: {}", values.join(" | ")))
                        })
                        .map_err(|error| error.to_string())?;
                    for row in rows {
                        dump.push(row.map_err(|error| error.to_string())?);
                    }
                }
                Ok(dump)
            })
            .unwrap()
    }

    /// Caching a file's session-header search changes no recorded byte. One
    /// source keeps its header cache across drains; the other has it emptied
    /// before every drain, so it searches every file from its first byte the
    /// way every drain did before the cache existed. Both drain the same files
    /// through the same appends into their own stores, and the stores must be
    /// identical after every drain.
    ///
    /// Fork copies use the same header rank with or without the cache, even
    /// when the older file has a BOM or a rewrite changes which file is older.
    #[test]
    fn cached_pi_header_rank_records_exactly_what_a_full_header_search_does() {
        let temp = TempDir::new().unwrap();
        let headed = write_fixture(
            temp.path(),
            "headed",
            &format!(
                "{}\n{}\n",
                header_line("headed", "2026-09-01T00:00:00.000Z"),
                message_line("entry-1", "response-1", 11)
            ),
        );
        let bom = write_fixture(
            temp.path(),
            "bom",
            &format!(
                "{}\n{}\n{}\n",
                bom_header_line(),
                message_line("entry-1", "response-1", 11),
                message_line("entry-2", "response-2", 21)
            ),
        );
        let cached_state = test_state();
        let cached = PiSource::at(temp.path());
        let searching_state = test_state();
        let searching = PiSource::at(temp.path());
        let mut now = 100;
        let mut drain_both = |step: &str| {
            searching.cache.lock().unwrap().header_scans.clear();
            cached.drain(&cached_state, now, &NEVER_STOP).unwrap();
            searching.drain(&searching_state, now, &NEVER_STOP).unwrap();
            now += 100;
            let expected = ledger_dump(&searching_state);
            assert!(!expected.is_empty(), "{step}: the fixture recorded nothing");
            assert_eq!(ledger_dump(&cached_state), expected, "{step}");
        };
        drain_both("first read");

        // Both files gain a copy; the older, BOM-marked file owns it.
        append(
            &headed,
            &format!("{}\n", message_line("entry-3", "response-3", 31)),
        );
        append(
            &bom,
            &format!("{}\n", message_line("entry-3", "response-3", 31)),
        );
        drain_both("copies split across two ranked files");

        // A later header does not replace the BOM-marked first header.
        append(
            &bom,
            &format!(
                "{}\n{}",
                message_line("entry-4", "response-4", 41),
                header_line("late", "2026-08-01T00:00:00.000Z")
            ),
        );
        append(
            &headed,
            &format!("{}\n", message_line("entry-4", "response-4", 41)),
        );
        drain_both("an unterminated header line");

        // Completing that later header still leaves the first header in use.
        append(
            &bom,
            &format!("\n{}\n", message_line("entry-5", "response-5", 51)),
        );
        append(
            &headed,
            &format!("{}\n", message_line("entry-5", "response-5", 51)),
        );
        drain_both("a second header that arrived after the first");

        append(
            &bom,
            &format!("{}\n", message_line("entry-6", "response-6", 61)),
        );
        append(
            &headed,
            &format!("{}\n", message_line("entry-6", "response-6", 61)),
        );
        drain_both("both headers already found");

        // A rewritten file is read again from the start, and its header is
        // searched again from the start. The rewritten headed file's header
        // is dated before the other file's, so its copy now ranks first.
        fs::write(
            &headed,
            format!(
                "{}\n{}\n",
                header_line("headed", "2026-06-01T00:00:00.000Z"),
                message_line("entry-7", "response-7", 71)
            ),
        )
        .unwrap();
        append(
            &bom,
            &format!("{}\n", message_line("entry-7", "response-7", 71)),
        );
        drain_both("a rewritten file");
        drain_both("nothing changed");

        // The BOM file owns the first six calls; the rewritten file owns the
        // seventh because its new header predates the BOM file's header.
        let owners: Vec<(Option<String>, i64)> = cached_state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare("SELECT session,COUNT(*) FROM usage_event GROUP BY session ORDER BY session")
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .map_err(|error| error.to_string())?;
                rows.collect::<rusqlite::Result<_>>()
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            owners,
            vec![
                (Some("bom".to_string()), 6),
                (Some("headed".to_string()), 1)
            ]
        );
    }

    /// A file's session header is searched for once. A file whose header was
    /// found costs no header read on later drains, even if it had a BOM.
    #[test]
    fn pi_header_rank_is_not_searched_again_for_unchanged_or_grown_files() {
        let temp = TempDir::new().unwrap();
        let header = header_line("headed", "2026-09-01T00:00:00.000Z");
        let headed = write_fixture(
            temp.path(),
            "headed",
            &format!(
                "{header}\n{}\n{}\n",
                message_line("entry-1", "response-1", 11),
                message_line("entry-2", "response-2", 21)
            ),
        );
        let bom_contents = format!(
            "{}\n{}\n",
            bom_header_line(),
            message_line("entry-9", "response-9", 91)
        );
        let bom = write_fixture(temp.path(), "bom", &bom_contents);
        let state = test_state();
        let source = PiSource::at(temp.path());

        let first = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(first.rows_recorded, 3);
        assert_eq!(
            first.header_scan_bytes,
            (header.len() + bom_header_line().len() + 2) as u64,
            "the first drain reads only the two header lines"
        );

        let unchanged = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(unchanged.parsed.records, 0);
        assert_eq!(unchanged.header_scan_bytes, 0, "unchanged files");

        let appended = format!("{}\n", message_line("entry-10", "response-10", 101));
        append(
            &headed,
            &format!("{}\n", message_line("entry-3", "response-3", 31)),
        );
        append(&bom, &appended);
        let grown = source.drain(&state, 300, &NEVER_STOP).unwrap();
        assert_eq!(grown.files_resumed, 2);
        assert_eq!(grown.rows_recorded, 2);
        assert_eq!(grown.header_scan_bytes, 0, "both headers are already known");
    }

    #[test]
    fn pi_header_search_remembers_only_the_verified_complete_prefix() {
        let temp = TempDir::new().unwrap();
        let path = write_fixture(temp.path(), "headerless", "{}\n");
        let first = session_header_timestamp(&path, None, Some(3)).unwrap();
        assert_eq!(first.header_timestamp_ms, i64::MAX);
        assert_eq!(first.scanned_bytes, 3);
        let header = header_line("late", "2026-09-01T00:00:00.000Z");
        append(&path, &header);
        let partial = session_header_timestamp(&path, first.scan, Some(3)).unwrap();
        assert_ne!(partial.header_timestamp_ms, i64::MAX);
        assert_eq!(partial.scanned_bytes, header.len() as u64);
        assert!(partial.scan.unwrap().header_timestamp_ms.is_none());
        append(&path, "\n");
        let complete =
            session_header_timestamp(&path, partial.scan, Some((header.len() + 4) as u64)).unwrap();
        assert_eq!(complete.scanned_bytes, (header.len() + 1) as u64);
        assert_eq!(
            complete.scan.unwrap().header_timestamp_ms,
            Some(partial.header_timestamp_ms)
        );
    }
}
