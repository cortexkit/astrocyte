//! Saves what a transcript reader reads in batches.
//!
//! A harness can hold years of transcripts. Collecting all their calls before
//! one ledger write needs memory for the whole history, locks the store for the
//! whole write, and shows nothing until the end. So a full pass over a source's
//! files is cut into batches: the files are read in the source's own order, and
//! after enough calls the batch is written. Only after that write commits does
//! the reader remember how far it read those files. A failed write therefore
//! loses one batch, and its files are read again.
//!
//! One file can hold most of a history, because a session can go on for months.
//! So a long file is read in parts too. Each part ends at a line boundary and
//! leaves the same resume point as a file that ends there.
//!
//! A pass that reaches its time limit in the middle of a file, or while some file
//! was never read, stops there, and the next drain continues it. [`ReadPass`] holds which files the
//! pass already settled, so a continued pass neither checks them again nor
//! forgets what they reported.
//!
//! The first pass after a start can take minutes, so where the order of the
//! files decides nothing, [`RecentFirst`] puts the changed ones at the front.
//!
//! Cutting a pass changes no ledger row. Every reader compares a call with the
//! rows already in the ledger, inside the transaction that writes it, and calls
//! arrive in the same order as in one large transaction. A reader that also
//! compares files with each other must read them in an order that already gives
//! the answer; the Pi reader does.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant, UNIX_EPOCH};

use astrocyte_readers::sessions::jsonl_resume::PartLimit;
use rusqlite::OptionalExtension;

use super::{DrainMode, FileStat, ResumeCache};
use crate::harness_paths::Unlisted;
use crate::refresher::SourceDrainError;
use crate::state::SharedState;

/// When a full pass writes what it collected, and when it stops for now.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BatchLimits {
    /// Write a batch once it holds this many calls and set-aside records.
    pub records: usize,
    /// Write a batch once this much of one file was read. Tool output between
    /// two calls can be long, and reading it takes time although it is not kept.
    pub bytes: u64,
    /// End the pass after this much work if some history was never read.
    pub work: Duration,
}

impl BatchLimits {
    const RECORDS: usize = 2_000;
    const BYTES: u64 = 32 * 1024 * 1024;
    /// The refresher thread also prices calls, polls quotas and answers bus
    /// events, so one piece of a long history must stay short.
    pub(crate) const WORK: Duration = Duration::from_secs(2);

    /// Everything in one batch.
    #[cfg(test)]
    pub(crate) const UNLIMITED: Self = Self {
        records: usize::MAX,
        bytes: u64::MAX,
        work: Duration::MAX,
    };

    /// How much of the next file still fits into a batch that holds `records`.
    fn part(self, records: usize) -> PartLimit {
        PartLimit {
            records: self.records.saturating_sub(records).max(1),
            bytes: self.bytes,
        }
    }
}

impl Default for BatchLimits {
    fn default() -> Self {
        Self {
            records: Self::RECORDS,
            bytes: Self::BYTES,
            // A test decides itself where a pass ends; the speed of the machine
            // that runs it must not.
            work: if cfg!(test) {
                Duration::MAX
            } else {
                Self::WORK
            },
        }
    }
}

/// A full pass over one source's files, which can take several drains.
#[derive(Debug, Default)]
pub(crate) struct ReadPass<O> {
    pub(crate) limits: BatchLimits,
    progress: Mutex<Progress<O>>,
}

#[derive(Debug, Default)]
struct Progress<O> {
    /// Files whose batch is committed, or that could not be read in this pass.
    settled: HashSet<PathBuf>,
    /// What the committed batches counted. A continued pass goes on from here,
    /// so its unreadable files and quarantined calls stay in the health reason
    /// until the pass is complete, as they would in one long pass.
    outcome: O,
    unread_history: bool,
}

/// How a drain goes through its files.
pub(crate) enum Lane<'a, O> {
    /// Every file to its end, in batches, over as many drains as it takes.
    Full(&'a ReadPass<O>),
    /// At most one part of each file, in one transaction. The rest of a longer
    /// file is left to the next full pass.
    Once(PartLimit),
}

impl<O: Default> ReadPass<O> {
    pub(crate) fn lane(&self, mode: DrainMode) -> Lane<'_, O> {
        if mode.is_full() {
            Lane::Full(self)
        } else {
            Lane::Once(self.limits.part(0))
        }
    }

    /// The last drain stopped before files that were never read. False after a
    /// failed drain: the next ordinary tick retries it, and a store that keeps
    /// refusing writes is not retried without a pause.
    pub(crate) fn has_unread_history(&self) -> bool {
        self.lock().unread_history
    }

    /// A full drain begins. Until it has paused, it leaves no unread history,
    /// also when it fails before it reads a file.
    pub(crate) fn begin_drain(&self) {
        self.lock().unread_history = false;
    }

    /// An earlier drain committed part of a pass that is not complete.
    pub(crate) fn is_under_way(&self) -> bool {
        !self.lock().settled.is_empty()
    }

    /// Forget the pass, when the source's files are gone.
    pub(crate) fn reset(&self) {
        *self.lock() = Progress::default();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Progress<O>> {
        // Losing the progress of a pass only repeats work, so the state left by
        // a panic is safe to use.
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Files changed up to this long before the source's last success count as
/// changed since. A file's own time can come from another clock than the
/// ledger's, and a read covers no line written after it.
const CHANGED_MARGIN_MS: i64 = 24 * 60 * 60 * 1000;

/// The order of a source's first pass in this process: files changed since the
/// source was last read come first, newest first. A start reads every file
/// again, so in path order today's calls would wait for years of history.
///
/// Two files can hold the same call with different content, and the first one
/// read is the one recorded. Such files belong to one lineage, and a lineage
/// moves as a whole, in its old order. A source in which copies of a call can
/// have different owners must not use this.
#[derive(Debug, Default)]
pub(crate) enum RecentFirst {
    #[default]
    Unstarted,
    Reading {
        changed_after_ms: i64,
        /// For each listed file: when it changed and its lineage, if it changed
        /// after that time and may move. Each file is looked at once.
        changed: HashMap<PathBuf, Option<(i64, String)>>,
    },
    /// The first pass is over, or the source was never read before.
    Done,
}

impl RecentFirst {
    /// Order the files of a full drain. `lineage` names the lineage of a changed
    /// file from its first lines; without an answer the file keeps its place.
    /// `lineage_in_name` names it from the path alone, for the files that didn't
    /// change but belong to one that did.
    pub(crate) fn order(
        &mut self,
        state: &SharedState,
        key: &str,
        mut files: Vec<PathBuf>,
        lineage: impl Fn(&Path) -> Option<String>,
        lineage_in_name: impl Fn(&Path) -> Option<String>,
    ) -> Result<Vec<PathBuf>, String> {
        if matches!(self, Self::Unstarted) {
            // The first batch will overwrite this time.
            *self = match last_success_ms(state, key)? {
                Some(at) => Self::Reading {
                    changed_after_ms: at.saturating_sub(CHANGED_MARGIN_MS),
                    changed: HashMap::new(),
                },
                None => Self::Done,
            };
        }
        let Self::Reading {
            changed_after_ms,
            changed,
        } = self
        else {
            return Ok(files);
        };
        for path in &files {
            if !changed.contains_key(path) {
                let found = modified_ms(path)
                    .filter(|modified| *modified >= *changed_after_ms)
                    .and_then(|modified| Some((modified, lineage(path)?)));
                changed.insert(path.clone(), found);
            }
        }
        let mut newest: HashMap<String, i64> = HashMap::new();
        for path in &files {
            if let Some((modified, lineage)) = &changed[path] {
                let at = newest.entry(lineage.clone()).or_insert(*modified);
                *at = (*at).max(*modified);
            }
        }
        if !newest.is_empty() {
            // The sort is stable: a lineage's files share one key.
            files.sort_by_cached_key(|path| {
                let lineage = match &changed[path] {
                    Some((_, lineage)) => Some(lineage.clone()),
                    None => lineage_in_name(path),
                };
                let at = lineage.and_then(|lineage| newest.get(&lineage).copied());
                (at.is_none(), std::cmp::Reverse(at))
            });
        }
        Ok(files)
    }

    /// A pass has read every file once, so later passes only check them.
    pub(crate) fn finish(&mut self) {
        *self = Self::Done;
    }
}

fn last_success_ms(state: &SharedState, key: &str) -> Result<Option<i64>, String> {
    state.with_conn(|connection| {
        connection
            .query_row(
                "SELECT last_success_ms FROM source_runtime WHERE source_key=?1",
                [key],
                |row| row.get::<_, Option<i64>>(0),
            )
            .optional()
            .map(Option::flatten)
            .map_err(|error| format!("read the last success of {key}: {error}"))
    })
}

fn modified_ms(path: &Path) -> Option<i64> {
    let modified = astrocyte_readers::read_io::metadata(path)
        .ok()?
        .modified()
        .ok()?;
    i64::try_from(modified.duration_since(UNIX_EPOCH).ok()?.as_millis()).ok()
}

/// Where one read of a file stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FilePart {
    /// At its end, or nothing was due, or it can't be read now.
    Finished,
    /// At the part limit.
    MoreToRead,
}

impl FilePart {
    pub(crate) fn of(more: bool) -> Self {
        if more {
            Self::MoreToRead
        } else {
            Self::Finished
        }
    }
}

/// How one reader reads a file, writes a batch and remembers how far it read.
pub(crate) trait BatchReader {
    /// What was read and not yet written, with the resume state of its files.
    type Batch: Default;
    /// Counters and problems of the pass.
    type Outcome: Clone + Default;
    /// What only the committed write knows and [`Self::adopt`] needs.
    type Written;

    /// Whether this process never read the file, so that it can hold history
    /// the ledger does not have yet.
    fn never_read(&self, path: &Path) -> bool;

    /// Read one file, or its next part, into the batch. An error abandons the
    /// batch and the drain. A batch holds at most one part of each file.
    fn read_file(
        &mut self,
        path: &Path,
        part: PartLimit,
        batch: &mut Self::Batch,
        outcome: &mut Self::Outcome,
    ) -> Result<FilePart, SourceDrainError>;

    /// Calls and set-aside records waiting in the batch.
    fn records(batch: &Self::Batch) -> usize;

    /// Commit the batch's calls, set-aside records and progress in one ledger
    /// transaction. `more_to_read` says that the pass goes on after this batch.
    /// Must not change what the reader remembers about its files.
    fn write(
        &mut self,
        batch: &mut Self::Batch,
        outcome: &mut Self::Outcome,
        more_to_read: bool,
    ) -> Result<Self::Written, SourceDrainError>;

    /// Remember how far the batch's files were read. Called only after
    /// [`Self::write`] committed.
    fn adopt(&mut self, batch: Self::Batch, written: Self::Written);

    /// Undo what reading the batch changed in the reader's own state.
    fn roll_back(&mut self, batch: Self::Batch);

    /// The pass read every one of `files`. Forget files that are gone.
    fn complete(&mut self, files: &[PathBuf]);
}

/// Read `files` in the given order. The outcome counts the whole pass so far,
/// including earlier drains of it.
pub(crate) fn read_in_batches<R: BatchReader>(
    reader: &mut R,
    lane: Lane<'_, R::Outcome>,
    files: &[PathBuf],
    stop: &AtomicBool,
) -> Result<R::Outcome, SourceDrainError> {
    match lane {
        Lane::Full(pass) => {
            let mut progress = std::mem::take(&mut *pass.lock());
            let result = read_pass(reader, &mut progress, pass.limits, files, stop);
            // Also after a failure: the batches before it are committed.
            *pass.lock() = progress;
            result
        }
        Lane::Once(part) => read_once(reader, part, files, stop),
    }
}

fn read_once<R: BatchReader>(
    reader: &mut R,
    part: PartLimit,
    files: &[PathBuf],
    stop: &AtomicBool,
) -> Result<R::Outcome, SourceDrainError> {
    let mut outcome = R::Outcome::default();
    let mut batch = R::Batch::default();
    for path in files {
        let read = if stop.load(Ordering::Relaxed) {
            Err(SourceDrainError::Stopped)
        } else {
            reader.read_file(path, part, &mut batch, &mut outcome)
        };
        if let Err(error) = read {
            reader.roll_back(batch);
            return Err(error);
        }
    }
    commit(reader, batch, &mut outcome, false)?;
    reader.complete(files);
    Ok(outcome)
}

fn read_pass<R: BatchReader>(
    reader: &mut R,
    progress: &mut Progress<R::Outcome>,
    limits: BatchLimits,
    files: &[PathBuf],
    stop: &AtomicBool,
) -> Result<R::Outcome, SourceDrainError> {
    let started = Instant::now();
    let open: Vec<&PathBuf> = files
        .iter()
        .filter(|path| !progress.settled.contains(*path))
        .collect();
    let mut unread = open.iter().filter(|path| reader.never_read(path)).count();
    let mut outcome = progress.outcome.clone();
    let mut batch = R::Batch::default();
    let mut batch_files = Vec::new();
    // How long the last batch took, and when the one under way began.
    let mut last_batch = Duration::ZERO;
    let mut batch_started = started;
    for (index, path) in open.iter().enumerate() {
        unread -= usize::from(reader.never_read(path));
        loop {
            if stop.load(Ordering::Relaxed) {
                reader.roll_back(batch);
                return Err(SourceDrainError::Stopped);
            }
            let part = limits.part(R::records(&batch));
            let finished = match reader.read_file(path, part, &mut batch, &mut outcome) {
                Ok(read) => read == FilePart::Finished,
                Err(error) => {
                    reader.roll_back(batch);
                    return Err(error);
                }
            };
            if finished {
                batch_files.push((*path).clone());
                if index + 1 == open.len() {
                    break;
                }
            }
            // Checking files that were read before is routine work. It runs to
            // the end of the list: stopping there each time would starve the
            // last files. A file read in part does go on where it stopped.
            // The pass also stops if a batch like the last one no longer fits.
            let is_due = |last_batch| {
                (unread > 0 || !finished)
                    && started.elapsed().saturating_add(last_batch) >= limits.work
            };
            let mut pause = is_due(last_batch);
            if pause || !finished || R::records(&batch) >= limits.records {
                commit(reader, std::mem::take(&mut batch), &mut outcome, true)?;
                progress.settled.extend(batch_files.drain(..));
                progress.outcome.clone_from(&outcome);
                last_batch = batch_started.elapsed();
                batch_started = Instant::now();
                pause = pause || is_due(last_batch);
            }
            if pause {
                progress.unread_history = true;
                return Ok(outcome);
            }
            if finished {
                break;
            }
        }
    }
    commit(reader, batch, &mut outcome, false)?;
    reader.complete(files);
    *progress = Progress::default();
    Ok(outcome)
}

/// The one place that decides the order of a write and its resume state. If the
/// resume state came first, a failed write would lose the batch's calls: the
/// next drain would continue behind them.
fn commit<R: BatchReader>(
    reader: &mut R,
    mut batch: R::Batch,
    outcome: &mut R::Outcome,
    more_to_read: bool,
) -> Result<(), SourceDrainError> {
    match reader.write(&mut batch, outcome, more_to_read) {
        Ok(written) => {
            reader.adopt(batch, written);
            Ok(())
        }
        Err(error) => {
            reader.roll_back(batch);
            Err(error)
        }
    }
}

/// Lend a source's cache to a drain and take it back afterwards, also when the
/// drain failed. A drain that panics leaves an empty cache, so every file is
/// read again rather than resumed from a half-changed state.
pub(crate) fn with_cache<T: Default, R>(
    cache: &Mutex<T>,
    label: &str,
    drain: impl FnOnce(&mut T) -> Result<R, SourceDrainError>,
) -> Result<R, SourceDrainError> {
    let lock = || {
        cache
            .lock()
            .map_err(|_| format!("{label} cache lock poisoned"))
    };
    let mut lent = std::mem::take(&mut *lock()?);
    let result = drain(&mut lent);
    *lock()? = lent;
    result
}

/// The resume state read by one batch, waiting for its write.
#[derive(Debug)]
pub(crate) struct StagedFiles<P> {
    /// Files whose state changes: `next` replaces it, or it is dropped if
    /// `next` has none, so that the file is read from the start.
    pub(crate) paths: Vec<PathBuf>,
    pub(crate) next: ResumeCache<P>,
    pub(crate) checkpoints: super::file_history::FileChanges,
}

impl<P> Default for StagedFiles<P> {
    fn default() -> Self {
        Self {
            paths: Vec::new(),
            next: ResumeCache::default(),
            checkpoints: Default::default(),
        }
    }
}

impl<P> ResumeCache<P> {
    pub(crate) fn adopt(&mut self, staged: StagedFiles<P>, mode: DrainMode) {
        for path in &staged.paths {
            self.resume.remove(path);
            self.with_set_aside.remove(path);
            self.unfinished.remove(path);
            // The fast lane keeps the prior quiet schedule if no new one was read.
            if mode.is_full() {
                self.windows.remove(path);
            }
        }
        self.resume.extend(staged.next.resume);
        self.with_set_aside.extend(staged.next.with_set_aside);
        self.windows.extend(staged.next.windows);
        self.unfinished.extend(staged.next.unfinished);
    }

    /// Whether the fast lane leaves this file alone. It follows files that grow.
    /// The unread rest of a long file can be most of a history, and belongs to
    /// the full pass.
    pub(crate) fn skipped_by_fast_lane(&self, path: &Path, stat: &FileStat, now: i64) -> bool {
        self.unfinished.contains(path) || !stat.fast_changed(self.windows.get(path), now)
    }

    /// A failed batch whose parser took its resume points out of this cache:
    /// forget those files, so the next drain reads them from the start.
    pub(crate) fn forget_consumed(&mut self, paths: &[PathBuf], mode: DrainMode) {
        for path in paths {
            self.resume.remove(path);
            self.unfinished.remove(path);
            if mode.is_full() {
                self.windows.remove(path);
            }
        }
    }

    /// Files read before that can still exist: they lie below a folder that
    /// couldn't be listed now.
    pub(crate) fn below(&self, unlisted: &[Unlisted]) -> Vec<PathBuf> {
        self.windows
            .paths()
            .filter(|path| unlisted.iter().any(|gap| path.starts_with(&gap.folder)))
            .cloned()
            .collect()
    }

    pub(crate) fn retain_files(&mut self, files: &HashSet<&PathBuf>) {
        retain_paths(&mut self.resume, files);
        self.with_set_aside.retain(|path| files.contains(path));
        self.windows.retain(|path| files.contains(path));
        self.unfinished.retain(|path| files.contains(path));
    }
}

impl<P> StagedFiles<P> {
    /// An end mark is safe only when this prefix contains no set-aside records
    /// and the parser closed its last call and consumed the observed file.
    pub(crate) fn note_checkpoint(
        &mut self,
        previous: &ResumeCache<P>,
        path: &Path,
        resumed: bool,
        found_set_aside: bool,
        complete: bool,
    ) {
        let blocked = found_set_aside || (resumed && previous.with_set_aside.contains(path));
        if blocked {
            self.next.with_set_aside.insert(path.to_path_buf());
        }
        let checkpoint = if complete && !blocked {
            self.next
                .windows
                .get(path)
                .and_then(|window| window.checkpoint(path))
        } else {
            None
        };
        self.checkpoints.insert(path.to_path_buf(), checkpoint);
    }
}

pub(crate) fn retain_paths<T>(map: &mut HashMap<PathBuf, T>, files: &HashSet<&PathBuf>) {
    map.retain(|path, _| files.contains(path));
}

#[cfg(test)]
#[path = "read_batches_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "read_batches_memory_tests.rs"]
mod memory_tests;
