//! Follows one OpenCode store: reads its rows once, forward from a saved position,
//! and records the calls in them. Both generations and the stores that another
//! module declares are read by this code.
//!
//! What is read again, and why:
//!
//! - A call that wasn't final when its row was read is looked up by message ID,
//!   for up to seven days.
//! - Every row gets a second look, one to two days after the first. It finds a row
//!   that became a call only later. A call that only this look finds shows a fault
//!   in the first read, so it is recorded and a warning says so.
//! - Rows whose place in the store changed: see `Continuity` in the reader.
//!
//! A recorded call is final. When its row comes back, nothing is written.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use astrocyte_core::app_rules::{CopyPolicy, Source};
use astrocyte_core::fact::event_id;
use astrocyte_core::ingest::{EventRecordRequest, IngestError, RecordDisposition};
use astrocyte_core::opencode_compaction;
use astrocyte_readers::file_identity::{file_identity, same_identity};
use astrocyte_readers::read_io;
use astrocyte_readers::sessions::opencode::{OpenCodeMessage, OpenCodeReadError, OpenCodeScanCost};
use astrocyte_readers::sessions::opencode_rows::{
    quiet_at, Continuity, Layout, PageLimits, ReadRequest, Rows, StoreRead, StoreReader, TimeLimit,
};
use astrocyte_readers::sessions::opencode_v2::{
    has_only_v2_layout, EndedSessionsPage, SessionPolicy,
};
use rusqlite::{params, OptionalExtension, Transaction};

use super::claude_code_source::CLAUDE_CODE_SOURCE_KEY;
use super::forked_copies::{log_skipped, OpenCodeCopies, PageStore};
use super::harness_drain::{self, DrainMode, Mark};
use super::opencode_calls::{map_message, producer_ref};
use super::opencode_position::{OpenRow, OpenRows, Position, HOUR_MS, OPEN_CAP, OPEN_DAYS_MS};
use super::thalamus_payer_join::{self, Resolution, WaitQueue, WaitingCall};
use super::{SetAsideRecord, SourceDrainError};
use crate::state::{CallDelivery, SharedState};

/// What one page reads at most. OpenCode's write-ahead log grows while the read
/// transaction is open, and pages also run between ticks, so each stays short.
pub(crate) const PAGE_ROWS: usize = 2_000;
const PAGE_BYTES: usize = 32 * 1024 * 1024;
const PAGE_TIME: Duration = Duration::from_millis(500);

/// A read that records nothing saves its position only after this many rows, this
/// long after the position was last saved, or if it is one page of several, also of
/// a second look. A crash repeats that much, and never the same page forever.
const SAVE_ROWS: i64 = 2_000;
const SAVE_MS: i64 = 10 * 60 * 1_000;

/// Whose store it is. That decides where evidence and coverage are kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StoreHome {
    /// The user's own store. The reader creates and removes the source's own
    /// `source_runtime` row.
    Runtime(&'static str),
    /// A store another module declared. The declaring source owns one
    /// `source_runtime` row for all its stores and records its own success once
    /// its whole pass has committed, so a read never touches that row.
    Declared {
        source_key: &'static str,
        store: String,
    },
}

impl StoreHome {
    pub(crate) fn joins_payer(&self) -> bool {
        self.source_key() == super::opencode_thalamus_source::SOURCE_KEY
    }

    /// Whether the reader looks for calls that a fork copied. The owner of a
    /// declared store states where copied history ends instead.
    pub(crate) fn finds_copies(&self) -> bool {
        self.runtime_key().is_some()
            && self
                .copy_policy()
                .is_none_or(|policy| policy == CopyPolicy::CreationTime)
    }

    fn copy_policy(&self) -> Option<CopyPolicy> {
        Source::from_key(self.source_key()).map(|source| source.rules().copies)
    }

    /// The key set-aside evidence is filed under.
    pub(crate) fn source_key(&self) -> &'static str {
        match self {
            Self::Runtime(key)
            | Self::Declared {
                source_key: key, ..
            } => key,
        }
    }

    /// Empty for the user's own store.
    pub(super) fn store_path(&self) -> &str {
        match self {
            Self::Runtime(_) => "",
            Self::Declared { store, .. } => store,
        }
    }

    /// The `source_runtime` row this reader creates and removes itself.
    pub(crate) fn runtime_key(&self) -> Option<&'static str> {
        match self {
            Self::Runtime(key) => Some(key),
            Self::Declared { .. } => None,
        }
    }

    /// Whether the reader may keep its read-only connection between reads.
    /// A declared store is erased by its owner soon after its session ends,
    /// so its connection is closed after every read on every OS.
    pub(crate) fn retains_connection(&self) -> bool {
        read_io::retain_harness_connections() && matches!(self, Self::Runtime(_))
    }
}

/// How one drain reads a store. The user's own store reads with the default:
/// the producer's agent name as work class, and the normal wait for calls that
/// have tokens but no completion.
#[derive(Clone, Copy)]
pub(crate) struct ReadOptions<'a> {
    /// Stamped as `work_class` on every call read, instead of the agent name.
    pub work_class: Option<&'a str>,
    /// No further write can come to the store, so an OpenCode 2 call with
    /// tokens but no completion is final now rather than after the quiet
    /// window. OpenCode 1 writes a row's real token counts together with
    /// `finish` (it keeps zeros while the call streams), so its reader, which
    /// waits for `finish` or `time.completed`, has nothing more to settle.
    pub settled: bool,
    /// A shared store's per-session overrides. Unlisted sessions have no work
    /// class and retain the normal quiet window, rather than using agent names.
    pub sessions: Option<&'a HashMap<String, SessionOptions<'a>>>,
    /// Up to which `seq` a session's rows are a copy of history that was recorded
    /// elsewhere.
    pub imported_through: &'a dyn Fn(&str) -> Option<u64>,
}

impl Default for ReadOptions<'_> {
    fn default() -> Self {
        Self {
            work_class: None,
            settled: false,
            sessions: None,
            imported_through: &|_| None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct SessionOptions<'a> {
    pub work_class: &'a str,
    pub settled: bool,
}

impl ReadOptions<'_> {
    fn session_settled(&self, session: &str) -> bool {
        self.settled
            || self
                .sessions
                .and_then(|sessions| sessions.get(session))
                .is_some_and(|options| options.settled)
    }

    fn stamp(&self, mut request: EventRecordRequest) -> EventRecordRequest {
        if let Some(sessions) = self.sessions {
            // A declared shared store belongs to Thalamus's server. The
            // session listing names owners, not which calls are managed.
            request.runner = Some("thalamus".into());
            request.work_class = request
                .session
                .as_deref()
                .and_then(|session| sessions.get(session))
                .map(|options| options.work_class.to_owned());
        } else if let Some(work_class) = self.work_class {
            // The call's identity doesn't change: it is derived from producer,
            // lineage and reference only.
            request.work_class = Some(work_class.to_owned());
            request.runner = Some("thalamus".into());
        }
        request
    }
}

/// What one drain did.
#[derive(Debug, Clone, Default)]
pub(crate) struct Outcome {
    pub recorded: usize,
    pub quarantined: usize,
    pub skipped_legacy: usize,
    pub skipped_imported: usize,
    pub skipped_recorded: usize,
    /// Calls a fork copied from another session whose copy is already recorded.
    pub skipped_copies: usize,
    /// There is no store, or it has no messages in this layout.
    pub absent: bool,
    /// The store was read. It isn't when nobody wrote to it.
    pub read: bool,
    pub cost: OpenCodeScanCost,
    /// Everything up to this time is in the ledger.
    pub multiplier_covered_through_ms: Option<i64>,
    /// Rows are unread or calls in flight, so later calls can still have earlier
    /// times than this read.
    pub multiplier_unread: bool,
}

impl Outcome {
    pub(crate) fn log(&self, what: &str) {
        tracing::debug!(target: "drain", recorded = self.recorded,
            skipped_legacy = self.skipped_legacy, skipped_recorded = self.skipped_recorded,
            skipped_imported = self.skipped_imported, skipped_copies = self.skipped_copies,
            absent = self.absent, read = self.read, vm_steps = self.cost.vm_steps,
            operation = what, "OpenCode read complete");
    }

    pub(crate) fn health_reason(&self) -> Option<String> {
        let quarantined = self.quarantined;
        (quarantined > 0).then(|| format!("{quarantined} OpenCode deliveries were quarantined"))
    }
}

/// The database file, as far as its metadata shows it. When any of it changes, the
/// connection is opened again: a file that was put in the store's place doesn't
/// change what an open connection reads.
#[derive(Debug, Clone, Copy)]
struct FileStamp {
    identity: Option<(u64, u64)>,
    len: u64,
    modified: Option<std::time::SystemTime>,
}

impl FileStamp {
    fn read(path: &Path) -> std::io::Result<Self> {
        let file = read_io::open(path)?;
        let metadata = read_io::file_metadata(&file)?;
        Ok(Self {
            identity: file_identity(&file, &metadata),
            len: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }

    fn same(&self, other: &Self) -> bool {
        same_identity(self.identity, other.identity)
            && self.len == other.len
            && self.modified == other.modified
    }
}

/// A call that still runs.
#[derive(Debug, Clone, Copy)]
struct Flight {
    started_at_ms: Option<i64>,
    /// When it stops counting as running, unless its row changes before.
    quiet_at_ms: i64,
}

/// A look over all rows that were there when it began.
#[derive(Debug, Clone, Copy)]
enum WholeLook {
    Wanted,
    Running { next: i64, through: i64 },
}

/// What the reader knows about the store after a read. It is adopted only once the
/// ledger has what the read found.
#[derive(Debug, Clone, Default)]
struct View {
    position: Position,
    /// The last read stopped before the newest row.
    unread: bool,
    newest_rowid: i64,
    /// Those of the open calls that still run.
    flights: BTreeMap<String, Flight>,
    /// The open calls that a restart found have all been looked up, so `flights` is
    /// complete.
    looked_up: bool,
    /// The lowest and highest rowid of running calls that were dropped to bound the
    /// list. Only the second look finds them again, so there is no coverage until
    /// it has.
    dropped_running: Option<(i64, i64)>,
}

impl View {
    fn loaded(position: Position) -> Self {
        Self {
            looked_up: position.open.is_empty(),
            // A full list may have left out a call that still ran.
            dropped_running: (position.open.len() >= OPEN_CAP)
                .then_some((position.look_from, position.read_rowid)),
            ..Self {
                position,
                ..Self::default()
            }
        }
    }

    /// Everything up to this time is in the ledger, if this is what a read that
    /// began at `now` found and no call waits for its payer.
    fn covered_through(&self, now: i64) -> Option<i64> {
        if self.unread || !self.looked_up || self.dropped_running.is_some() {
            return None;
        }
        self.flights.values().try_fold(now, |covered, flight| {
            Some(covered.min(flight.started_at_ms?.saturating_sub(1)))
        })
    }

    fn quiet_flights(&self, now: i64) -> impl Iterator<Item = &str> {
        self.flights
            .iter()
            .filter(move |(_, flight)| flight.quiet_at_ms <= now)
            .map(|(id, _)| id.as_str())
    }
}

#[derive(Debug, Default)]
struct Cache {
    /// `None` until the position was loaded.
    view: Option<View>,
    /// The calls that wait for their payer record.
    held: OpenRows,
    /// The rowid and time at which the position was last saved or loaded, and
    /// whether it has changed since.
    saved: (i64, i64),
    dirty: bool,
    reader: Option<StoreReader>,
    file: Option<FileStamp>,
    /// SQLite's data version when the last read began.
    version: Option<i64>,
    /// The open calls that weren't looked up in that version, because it wasn't their
    /// turn yet.
    not_looked_up: HashSet<String>,
    /// The last full tick found the store and its layout.
    present: bool,
    /// When all open calls were last looked up, however old.
    hourly_at: Option<i64>,
    whole_look: Option<WholeLook>,
    /// The last page of the second look stopped before its end.
    look_running: bool,
    /// How many calls only the running second look found, and the first of them.
    faults: (usize, String),
    #[cfg(test)]
    last: Outcome,
}

impl Cache {
    /// Forget the connection, not the position: if the store comes back, its
    /// anchors show whether it's the same one.
    fn close(&mut self) {
        self.reader = None;
        self.version = None;
    }

    fn at_rest(&self) -> bool {
        self.whole_look.is_none() && self.view.as_ref().is_some_and(|view| !view.unread)
    }
}

/// What a commit gets from a read.
#[derive(Default)]
struct Batch<'a> {
    rows: Vec<&'a Rows>,
    store: Option<PageStore<'a>>,
    cost: OpenCodeScanCost,
    /// What the read says about the store, if it says anything new.
    view: Option<View>,
}

struct Committed {
    outcome: Outcome,
    /// The messages whose calls this commit recorded or put in the payer queue.
    new_calls: HashSet<String>,
}

/// The result of one read of the store.
enum Read {
    /// Nobody wrote to the store since the last one.
    Unchanged,
    Page {
        store: Box<StoreRead>,
        /// The open calls that were looked up.
        looked_at: Vec<String>,
        hourly: bool,
    },
}

pub(crate) struct Follower {
    layout: Layout,
    root: Result<PathBuf, String>,
    home: StoreHome,
    cache: Mutex<Cache>,
    waiting: Mutex<WaitQueue>,
    #[cfg(test)]
    pub(crate) claude_projects: Option<PathBuf>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Follower {
    pub(crate) fn new(layout: Layout, root: Result<PathBuf, String>, home: StoreHome) -> Self {
        Self {
            layout,
            root,
            home,
            cache: Mutex::default(),
            waiting: Mutex::default(),
            #[cfg(test)]
            claude_projects: None,
        }
    }

    /// The store of this declaration is at another path now. Whether it's the same
    /// store is for the anchors to say.
    pub(crate) fn retarget(&mut self, database: PathBuf) {
        self.root = Ok(database);
        let mut cache = lock(&self.cache);
        cache.close();
        cache.file = None;
    }

    /// Windows doesn't let anyone move a database that is open here.
    #[cfg(all(test, windows))]
    pub(crate) fn let_go(&self) {
        lock(&self.cache).close();
    }

    /// Whether another read would go on where the last one stopped.
    pub(crate) fn reads_on(&self) -> bool {
        let cache = lock(&self.cache);
        cache.present && (!cache.at_rest() || cache.look_running)
    }

    /// Read all rows once more that are there now. A chat that has just ended can
    /// have changed any of them.
    pub(crate) fn want_whole_look(&self) {
        lock(&self.cache).whole_look = Some(WholeLook::Wanted);
    }

    /// Whether every row was read, also by the whole look that was wanted last. A
    /// store without this layout has no rows.
    pub(crate) fn is_at_rest(&self) -> bool {
        let cache = lock(&self.cache);
        !cache.present || cache.at_rest()
    }

    pub(crate) fn payer_waiting(&self) -> usize {
        lock(&self.waiting).len()
    }

    pub(crate) fn has_payer_waits(&self) -> bool {
        !lock(&self.waiting).pending_sessions().is_empty()
    }

    /// Resolve queued calls even when no producer rows changed, without
    /// reopening a declared store in the fast lane.
    pub(crate) fn drain_payer_waits(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        mode: DrainMode,
    ) -> Result<(), SourceDrainError> {
        if self.payer_waiting() == 0 {
            return Ok(());
        }
        let mut cache = lock(&self.cache);
        let options = ReadOptions::default();
        self.commit(
            &mut cache,
            state,
            Batch::default(),
            now,
            stop,
            mode,
            &options,
        )
        .map(|_| ())
    }

    /// Save how far the store was read, before the program stops.
    pub(crate) fn save_position(&self, state: &SharedState) -> Result<(), String> {
        let mut cache = lock(&self.cache);
        let Some(view) = cache.view.as_ref().filter(|_| cache.dirty) else {
            return Ok(());
        };
        state.ordered_tail_write(|tx| {
            view.position
                .save_in_tx(tx, &self.home, self.layout, &cache.held)
                .map(|()| ((), true))
        })?;
        cache.dirty = false;
        Ok(())
    }

    pub(crate) fn drain(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        mode: DrainMode,
        options: &ReadOptions<'_>,
    ) -> Result<Outcome, SourceDrainError> {
        let mut cache = lock(&self.cache);
        let result = self.drain_inner(&mut cache, state, now, stop, mode, options);
        if result.is_err() || !self.home.retains_connection() {
            cache.close();
        }
        #[cfg(test)]
        if let Ok(outcome) = &result {
            cache.last = outcome.clone();
        }
        result
    }

    /// Read new rows and young open calls of the user's own store between full ticks.
    /// While more rows are unread, their pages have their own turns between ticks; a
    /// page here would only take the other sources' time.
    pub(crate) fn drain_fast(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<(), SourceDrainError> {
        if self.reads_on() {
            return Ok(());
        }
        let options = ReadOptions::default();
        let outcome = self.drain(state, now, stop, DrainMode::Fast, &options)?;
        #[cfg(all(test, target_os = "linux"))]
        super::fast_lane_measure::note_vm_steps(outcome.cost.vm_steps);
        let _ = outcome;
        Ok(())
    }

    /// OpenCode 1's row also stands for a store that can't be read, and its log says
    /// where the store was looked for.
    fn announced_key(&self) -> Option<&'static str> {
        self.home
            .runtime_key()
            .filter(|_| self.layout == Layout::V1)
    }

    fn drain_inner(
        &self,
        cache: &mut Cache,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        mode: DrainMode,
        options: &ReadOptions<'_>,
    ) -> Result<Outcome, SourceDrainError> {
        if stop.load(Ordering::Relaxed) {
            return Err(SourceDrainError::Stopped);
        }
        let announced = self.announced_key();
        let path = match &self.root {
            Ok(path) => path,
            Err(reason) => {
                if let Some(key) = announced {
                    mode.ensure_runtime(state, key)?;
                }
                return Err(reason.clone().into());
            }
        };
        if mode.is_full() {
            let stamp = match FileStamp::read(path) {
                Ok(stamp) => stamp,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    if let Some(key) = announced {
                        harness_drain::record_source_discovery(state, key, path.display(), false);
                    }
                    return self.absent(cache, state, mode);
                }
                Err(error) => {
                    if let Some(key) = announced {
                        mode.ensure_runtime(state, key)?;
                    }
                    let path = path.display();
                    return Err(format!("inspect OpenCode database {path}: {error}").into());
                }
            };
            if let Some(key) = announced {
                harness_drain::record_source_discovery(state, key, path.display(), true);
                mode.ensure_runtime(state, key)?;
            }
            if !cache.file.is_some_and(|file| file.same(&stamp)) {
                cache.close();
            }
            cache.file = Some(stamp);
        } else if !cache.present {
            // Only a full tick looks for a store.
            return Ok(Outcome {
                absent: true,
                ..Outcome::default()
            });
        }
        if cache.view.is_none() {
            let saved = state.with_conn(|conn| Position::load(conn, &self.home, self.layout))?;
            let position = saved.unwrap_or_default();
            cache.saved = (position.read_rowid, now);
            cache.view = Some(View::loaded(position));
        }
        let read = match self.read(cache, path, now, stop, mode, options) {
            Ok(Some(read)) => read,
            Ok(None) => return self.absent(cache, state, mode),
            Err(OpenCodeReadError::Stopped) => return Err(SourceDrainError::Stopped),
            Err(OpenCodeReadError::Failed(reason)) => {
                // OpenCode 1's table is missing in a store that began with OpenCode 2.
                if announced.is_some()
                    && mode.is_full()
                    && matches!(has_only_v2_layout(path, stop), Ok(true))
                {
                    return self.absent(cache, state, mode);
                }
                return Err(SourceDrainError::Failed(reason));
            }
        };
        if let Some(key) = self.home.runtime_key() {
            mode.ensure_runtime(state, key)?;
        }
        let outcome = match read {
            Read::Unchanged => {
                let batch = Batch::default();
                self.commit(cache, state, batch, now, stop, mode, options)?
                    .outcome
            }
            Read::Page {
                store,
                looked_at,
                hourly,
            } => {
                let outcome = self.take_page(
                    cache, state, path, &store, &looked_at, now, stop, mode, options,
                )?;
                if hourly {
                    cache.hourly_at = Some(now);
                }
                outcome
            }
        };
        cache.present = true;
        // A clock that was set back, or a store that is read again, can put off a
        // look that had begun.
        let view = cache.view.as_ref().expect("the position is loaded");
        cache.look_running &= view.position.look_due(now).is_some();
        Ok(outcome)
    }

    fn absent(
        &self,
        cache: &mut Cache,
        state: &SharedState,
        mode: DrainMode,
    ) -> Result<Outcome, SourceDrainError> {
        cache.close();
        cache.present = false;
        cache.whole_look = None;
        if let Some(key) = self.home.runtime_key() {
            mode.remove_runtime(state, key)?;
        }
        Ok(Outcome {
            absent: true,
            ..Outcome::default()
        })
    }

    /// Read what is due from the store. `None` if it doesn't have the layout.
    fn read(
        &self,
        cache: &mut Cache,
        path: &Path,
        now: i64,
        stop: &AtomicBool,
        mode: DrainMode,
        options: &ReadOptions<'_>,
    ) -> Result<Option<Read>, OpenCodeReadError> {
        let view = cache.view.as_ref().expect("the position is loaded");
        let position = &view.position;
        let look = match cache.whole_look {
            Some(WholeLook::Wanted) => Some((0, position.read_rowid)),
            Some(WholeLook::Running { next, through }) => Some((next, through)),
            None if mode.is_full() => position.look_due(now),
            None => None,
        };
        let reader = match &cache.reader {
            Some(reader) => reader,
            None => cache.reader.insert(StoreReader::open(path, self.layout)?),
        };
        // Asked before the read, so a commit in between only causes one more read.
        let version = reader.data_version()?;
        let hourly = !view.looked_up
            || mode.is_full()
                && !cache
                    .hourly_at
                    .is_some_and(|at| (0..HOUR_MS).contains(&now.saturating_sub(at)));
        let mut open = position.lookups(now, mode.is_full(), hourly);
        let known_version = cache.version == Some(version);
        if known_version
            && view.looked_up
            && !view.unread
            && !position.rewind_sleeping_tools
            && look.is_none()
            // Advance clamps the schedule after a clock change, even if the
            // database has not changed since the clock was set back.
            && position.looked_at_ms.is_none_or(|at| at <= now)
            && view.quiet_flights(now).next().is_none()
            && !open.iter().any(|(id, _)| cache.not_looked_up.contains(*id))
        {
            return Ok(Some(Read::Unchanged));
        }
        let listed: HashSet<&str> = open.iter().map(|(id, _)| *id).collect();
        let quiet = view.quiet_flights(now).filter(|id| !listed.contains(id));
        open.extend(quiet.filter_map(|id| Some((id, position.open.get(id)?.first_seen_ms))));
        let store = reader.read(
            path,
            &ReadRequest {
                read_rowid: position.read_rowid,
                anchors: &position.anchors,
                rewind_sleeping_since_ms: position
                    .rewind_sleeping_tools
                    .then(|| now.saturating_sub(OPEN_DAYS_MS)),
                open: &open,
                look,
                limits: page_limits(),
                // A quick read can be the only read of this data version. A
                // rebuild can leave the newest anchor at its old row number.
                check_store: mode.is_full() || !known_version,
            },
            now,
            stop,
            &|session| self.session_policy(options, session),
        )?;
        let looked_at: Vec<String> = open.into_iter().map(|(id, _)| id.to_owned()).collect();
        if !known_version {
            cache.not_looked_up = position.open.keys().cloned().collect();
        }
        for id in &looked_at {
            cache.not_looked_up.remove(id);
        }
        cache.version = Some(version);
        Ok(store.map(|store| Read::Page {
            store: Box::new(store),
            looked_at,
            hourly,
        }))
    }

    /// Finality belongs to a session in a shared store, not to the server:
    /// another session may still be streaming while a done one is erased.
    pub(crate) fn session_policy(&self, options: &ReadOptions<'_>, session: &str) -> SessionPolicy {
        SessionPolicy {
            settled: options.session_settled(session),
            imported_through_seq: (options.imported_through)(session).filter(|_| {
                self.home
                    .copy_policy()
                    .is_none_or(|policy| policy == CopyPolicy::DeclaredCutoff)
            }),
            // thalamus-harness keeps a record of every request that such a
            // store's chats sent and who paid it, compactions included, and
            // `thalamus-payer` counts them from there.
            skip_compactions: self.home.joins_payer(),
            read_created: self.home.finds_copies(),
            read_without_tokens: self.home.joins_payer(),
        }
    }

    /// Record what a page holds, and work out where the next one starts.
    #[allow(clippy::too_many_arguments)]
    fn take_page(
        &self,
        cache: &mut Cache,
        state: &SharedState,
        path: &Path,
        store: &StoreRead,
        looked_at: &[String],
        now: i64,
        stop: &AtomicBool,
        mode: DrainMode,
        options: &ReadOptions<'_>,
    ) -> Result<Outcome, SourceDrainError> {
        let before = cache.view.as_ref().expect("the position is loaded");
        let known = before.position.open.clone();
        let through = before.position.read_rowid;
        let mut view = before.clone();
        view.unread = store.read_rowid < store.newest_rowid;
        view.newest_rowid = store.newest_rowid;
        view.looked_up = true;
        let first_ended = view.position.advance(store, now);

        // What was found settles each call that was looked up, unless its message
        // isn't there.
        let gone: HashSet<&str> = store.gone.iter().map(String::as_str).collect();
        for id in looked_at {
            view.flights.remove(id);
            if !gone.contains(id.as_str()) {
                view.position.open.remove(id);
            }
        }
        for rows in [&store.new, &store.reopened, &store.look] {
            for message in &rows.messages {
                view.position.open.remove(&message.id);
                view.flights.remove(&message.id);
            }
            for call in &rows.open {
                let id = &call.message_id;
                if let Some(row) = known.get(id) {
                    view.position.open.entry(id.clone()).or_insert(*row);
                }
                view.position.keep_open(call, now);
                view.flights.remove(id);
                if let Some(row) = view.position.open.get(id).filter(|_| call.in_flight) {
                    let flight = Flight {
                        started_at_ms: call.started_at_ms,
                        quiet_at_ms: quiet_at(call.updated_at_ms, row.first_seen_ms),
                    };
                    view.flights.insert(id.clone(), flight);
                }
            }
        }
        let dropped = {
            let flights = &view.flights;
            view.position
                .drop_old_open(now, |id| flights.contains_key(id))
        };
        view.flights
            .retain(|id, _| view.position.open.contains_key(id));
        view.dropped_running = view
            .dropped_running
            .into_iter()
            .chain(dropped)
            .reduce(|(low, high), more| (low.min(more.0), high.max(more.1)));
        if let Some((low, _)) = view
            .dropped_running
            .filter(|_| first_ended || dropped.is_some())
        {
            // The next second look has to begin before them.
            view.position.look_from = view.position.look_from.min(low.saturating_sub(1).max(0));
        }

        let mut look_ended = None;
        let mut whole_look = None;
        if let Some(whole) = cache.whole_look {
            whole_look = whole.after(store, through);
        } else if let Some(looked) = store.looked_through {
            look_ended = Some(view.position.looked(looked, now));
            view.dropped_running = view
                .dropped_running
                .filter(|(_, high)| *high > view.position.look_from);
        }

        let committed = self.commit(
            cache,
            state,
            Batch {
                rows: vec![&store.new, &store.reopened, &store.look],
                store: Some(PageStore {
                    database: path,
                    sessions_created: &store.sessions_created,
                }),
                cost: store.cost,
                view: Some(view),
            },
            now,
            stop,
            mode,
            options,
        )?;
        cache.whole_look = whole_look;
        if let Some(ended) = look_ended {
            cache.look_running = !ended;
            let kept = &cache.view.as_ref().expect("just adopted").position.open;
            let found = store
                .look
                .messages
                .iter()
                .map(|message| &message.id)
                .filter(|id| committed.new_calls.contains(*id))
                .chain(
                    store
                        .look
                        .open
                        .iter()
                        .map(|call| &call.message_id)
                        .filter(|id| kept.contains_key(*id)),
                )
                .filter(|id| !known.contains_key(*id));
            let found: Vec<&String> = found.collect();
            for id in still_unrecorded(state, &committed.new_calls, found)? {
                if cache.faults.0 == 0 {
                    cache.faults.1.clone_from(id);
                }
                cache.faults.0 += 1;
            }
            if ended {
                let (calls, first) = std::mem::take(&mut cache.faults);
                if calls > 0 {
                    warn_faults(self.home.source_key(), calls, &first);
                }
            }
        }
        Ok(Outcome {
            read: true,
            ..committed.outcome
        })
    }

    /// Record the calls of chats that have ended, which were read by themselves.
    /// `calls` are all messages of theirs that hold one: what was in flight among
    /// them is final now. The position stays where it is.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_ended(
        &self,
        state: &SharedState,
        path: &Path,
        page: &EndedSessionsPage,
        now: i64,
        stop: &AtomicBool,
        options: &ReadOptions<'_>,
    ) -> Result<Outcome, SourceDrainError> {
        let mut cache = lock(&self.cache);
        let mut view = cache.view.clone().unwrap_or_default();
        for id in &page.call_ids {
            view.position.open.remove(id);
            view.flights.remove(id);
        }
        let batch = Batch {
            rows: vec![&page.rows],
            store: Some(PageStore {
                database: path,
                sessions_created: &page.sessions_created,
            }),
            cost: page.cost,
            view: cache.view.is_some().then_some(view),
        };
        self.commit(
            &mut cache,
            state,
            batch,
            now,
            stop,
            DrainMode::Full,
            options,
        )
        .map(|committed| committed.outcome)
    }

    pub(crate) fn database(&self) -> Result<&Path, SourceDrainError> {
        self.root
            .as_deref()
            .map_err(|reason| SourceDrainError::Failed(reason.clone()))
    }

    fn claude_projects(&self) -> Option<PathBuf> {
        #[cfg(test)]
        {
            self.claude_projects.clone()
        }
        #[cfg(all(not(test), feature = "test-support"))]
        {
            None
        }
        #[cfg(not(any(test, feature = "test-support")))]
        {
            // Use the same config directory discovery as the Claude Code source.
            crate::harness_paths::claude_code(&cortexkit_paths::SystemEnv).ok()
        }
    }

    /// Record calls and evidence, and with them how far the store was read. Nothing
    /// of the read is adopted unless all of it is in the ledger.
    #[allow(clippy::too_many_arguments)]
    fn commit(
        &self,
        cache: &mut Cache,
        state: &SharedState,
        batch: Batch<'_>,
        now: i64,
        stop: &AtomicBool,
        mode: DrainMode,
        options: &ReadOptions<'_>,
    ) -> Result<Committed, SourceDrainError> {
        let mut waiting = lock(&self.waiting);
        let Some(view) = batch.view.as_ref().or(cache.view.as_ref()) else {
            return Err("an OpenCode store was committed before it was read"
                .to_string()
                .into());
        };
        let total = |count: fn(&Rows) -> usize| batch.rows.iter().map(|rows| count(rows)).sum();
        let outcome = Outcome {
            cost: batch.cost,
            skipped_legacy: total(|rows| rows.skipped_legacy),
            skipped_imported: total(|rows| rows.skipped_imported),
            ..Outcome::default()
        };
        let read_messages = || batch.rows.iter().flat_map(|rows| &rows.messages);
        let sessions: HashSet<&str> = read_messages()
            .flat_map(|message| message.claude_agent_sessions.iter().map(String::as_str))
            .filter(|session| {
                session.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
                    && session.bytes().any(|b| b.is_ascii_hexdigit())
            })
            .collect();
        // Resolve transcripts before the ledger write. The original rows
        // still settle their open calls and advance the OpenCode position.
        let transcripts = if !sessions.is_empty()
            && state
                .desired_config()
                .harness_ingest
                .ingests(CLAUDE_CODE_SOURCE_KEY)
        {
            self.claude_projects().map_or_else(HashSet::new, |root| {
                crate::harness_paths::claude_transcripts(&root, sessions, stop)
            })
        } else {
            HashSet::new()
        };
        if stop.load(Ordering::Relaxed) {
            return Err(SourceDrainError::Stopped);
        }
        let messages = || {
            read_messages().filter(|message| {
                !message
                    .claude_agent_sessions
                    .iter()
                    .any(|id| transcripts.contains(id.as_str()))
            })
        };
        let changed = cache.dirty
            || cache
                .view
                .as_ref()
                .is_none_or(|known| known.position != view.position);
        let save_due = changed && {
            let (rowid, at) = cache.saved;
            view.unread
                || view.position.read_rowid.abs_diff(rowid) >= SAVE_ROWS.unsigned_abs()
                || !(0..SAVE_MS).contains(&now.saturating_sub(at))
                || cache.view.as_ref().is_none_or(|known| {
                    let look = |position: &Position| (position.look_from, position.looked_at_ms);
                    // A restart after a committed page must continue from its new
                    // anchor, not repeat the upgrade rewind.
                    known.position.rewind_sleeping_tools != view.position.rewind_sleeping_tools
                        || look(&known.position) != look(&view.position)
                })
        };
        let key = self.home.runtime_key();
        // Between full ticks the source's row is only written when it promises too
        // much, or together with something else.
        let promises_too_much = match key {
            Some(key) if !mode.is_full() && batch.view.is_some() => {
                promised_through(state, key)? > view.covered_through(now)
            }
            _ => false,
        };
        let writes = save_due
            || promises_too_much
            || !waiting.is_empty()
            || (mode.is_full() && key.is_some())
            || messages().next().is_some()
            || batch.rows.iter().any(|rows| !rows.set_aside.is_empty());
        if !writes {
            let covered = view.covered_through(now);
            let outcome = with_coverage(outcome, view, covered);
            if let Some(view) = batch.view {
                cache.view = Some(view);
                cache.dirty = changed;
            }
            return Ok(Committed {
                outcome,
                new_calls: HashSet::new(),
            });
        }

        let mut stopped = false;
        let mut stop_requested = || {
            stopped |= stop.load(Ordering::Relaxed);
            stopped
        };
        let result = mode.write(state, self.home.source_key(), |tx| {
            let before = tx.total_changes();
            let mut outcome = outcome;
            let mut evidence: Vec<SetAsideRecord> = batch
                .rows
                .iter()
                .flat_map(|rows| &rows.set_aside)
                .map(|record| self.set_aside(&record.id, record.reason.clone()))
                .collect();
            let mut calls = Vec::new();
            for message in messages() {
                if stop_requested() {
                    return Err("OpenCode ingest stopped".to_string());
                }
                if is_recorded(tx, message)? {
                    outcome.skipped_recorded += 1;
                    continue;
                }
                match map_message(message.clone()) {
                    Ok(request) => calls.push(WaitingCall {
                        pi_location: None,
                        request: options.stamp(request),
                        completed_at_ms: message.completed_at_ms,
                        native_session: None,
                        requires_payer_usage: message.tokens.is_none(),
                    }),
                    Err(reason) => {
                        let reason = match self.layout {
                            Layout::V1 => format!("OpenCode {reason}"),
                            Layout::V2 => reason,
                        };
                        evidence.push(self.set_aside(&message.id, reason));
                    }
                }
            }
            let resolution = self.resolve_payer_in_tx(state, tx, &waiting, &calls, now)?;
            outcome.skipped_recorded += resolution.already_recorded;
            let mut new_calls = HashSet::new();
            let mut copies = OpenCodeCopies::new(&self.home, batch.store, &calls);
            for request in &resolution.ready {
                if stop_requested() {
                    return Err("OpenCode ingest stopped".to_string());
                }
                if copies.skip(tx, request)? {
                    continue;
                }
                let result = state
                    .record_call_in_tx(tx, request, now, CallDelivery::Transcript)
                    .map_err(|error| {
                        format!("record an OpenCode call: {:?}", IngestError::from(error))
                    })?;
                match result.disposition {
                    RecordDisposition::Recorded => {
                        outcome.recorded += 1;
                        // A compaction is no step, so its message is known only here.
                        let message = request.step_detail.message_id.clone().or_else(|| {
                            messages()
                                .find(|message| producer_ref(message) == request.producer_ref)
                                .map(|message| message.id.clone())
                        });
                        new_calls.extend(message);
                    }
                    RecordDisposition::ExactRedelivery => outcome.skipped_recorded += 1,
                    RecordDisposition::QuarantinedRedelivery => outcome.quarantined += 1,
                }
            }
            outcome.skipped_copies = copies.skipped;
            if stop_requested() {
                return Err("OpenCode ingest stopped".to_string());
            }
            let newly_seen =
                harness_drain::record_set_aside_in_tx(tx, self.home.source_key(), &evidence, now)?;

            let mut held = OpenRows::new();
            for id in resolution.next.message_ids() {
                let row = cache.held.get(id).copied().unwrap_or_else(|| {
                    new_calls.insert(id.to_owned());
                    let message = messages().find(|message| message.id == id);
                    OpenRow {
                        rowid: message.map_or(0, |message| message.rowid),
                        first_seen_ms: now,
                    }
                });
                held.insert(id.to_owned(), row);
            }
            let changed = changed || held != cache.held;
            let wrote = tx.total_changes() > before;
            let save = save_due || (wrote && changed);
            if save {
                view.position
                    .save_in_tx(tx, &self.home, self.layout, &held)?;
            }
            // A call held for its payer record is not in the ledger yet.
            let covered = view.covered_through(now).filter(|_| held.is_empty());
            let outcome = with_coverage(outcome, view, covered);
            let mark = match key {
                Some(key) if mode.is_full() => Some(read_mark(key, view, &outcome, now)),
                Some(key) if wrote || promises_too_much => {
                    record_coverage_in_tx(tx, key, &outcome)?;
                    None
                }
                _ => None,
            };
            Ok((
                (
                    outcome,
                    newly_seen,
                    resolution,
                    new_calls,
                    held,
                    changed && !save,
                    save,
                ),
                mark,
            ))
        });
        let (outcome, newly_seen, resolution, new_calls, held, dirty, saved) = match result {
            Ok(done) => done,
            Err(_) if stopped => return Err(SourceDrainError::Stopped),
            Err(reason) => return Err(SourceDrainError::Failed(reason)),
        };
        if saved {
            cache.saved = (view.position.read_rowid, now);
        }
        if let Some(view) = batch.view {
            cache.view = Some(view);
        }
        cache.held = held;
        cache.dirty = dirty;
        let source = self.home.source_key();
        thalamus_payer_join::warn_overflow(source, resolution.overflowed);
        *waiting = resolution.next;
        harness_drain::note_committed(state, source, now, &newly_seen, outcome.recorded);
        log_skipped(source, outcome.skipped_copies);
        Ok(Committed { outcome, new_calls })
    }

    fn set_aside(&self, message: &str, reason: String) -> SetAsideRecord {
        SetAsideRecord {
            locator: match (self.layout, &self.root) {
                (Layout::V1, Ok(path)) => format!("{path:?}:message:{message}"),
                (Layout::V1, Err(_)) => format!("message:{message}"),
                (Layout::V2, _) => format!("session_message:{message}"),
            },
            reason,
            spending_missing: true,
        }
    }

    /// Only declared THALAMUS stores use payer facts. The user's own store keeps
    /// its original requests and recording semantics, even if sessions overlap.
    fn resolve_payer_in_tx(
        &self,
        state: &SharedState,
        tx: &Transaction<'_>,
        waiting: &WaitQueue,
        calls: &[WaitingCall],
        now: i64,
    ) -> Result<Resolution, String> {
        if self.home.joins_payer() {
            let snapshot = thalamus_payer_join::snapshot_wait_enabled(state);
            let reads = thalamus_payer_join::PayerReads::of(state);
            waiting.resolve_in_tx(tx, "opencode", calls, now, snapshot, reads)
        } else {
            Ok(Resolution {
                declared_pi: Vec::new(),
                ready: calls.iter().map(|call| call.request.clone()).collect(),
                next: waiting.clone(),
                already_recorded: 0,
                overflowed: 0,
            })
        }
    }
}

impl WholeLook {
    /// What is left of the look after a read. `read_rowid` is where the store was
    /// read to before it.
    fn after(self, read: &StoreRead, read_rowid: i64) -> Option<Self> {
        let (mut next, mut through) = match self {
            Self::Wanted => (0, read_rowid),
            Self::Running { next, through } => (next, through),
        };
        match read.continuity {
            Continuity::Same => next = read.looked_through.unwrap_or(next),
            // What is read again needs no look.
            Continuity::TopDeleted => {
                through = through.min(read.start);
                next = next.min(through);
            }
            Continuity::Renumbered | Continuity::Unknown => (next, through) = (0, 0),
        }
        (next < through || read.read_rowid < read.newest_rowid)
            .then_some(Self::Running { next, through })
    }
}

fn with_coverage(mut outcome: Outcome, view: &View, covered: Option<i64>) -> Outcome {
    outcome.multiplier_covered_through_ms = covered;
    outcome.multiplier_unread = covered.is_none() || !view.flights.is_empty();
    outcome
}

/// Those of the calls that the second look found which the ledger didn't have
/// before. A restored backup can show a recorded call as still running.
fn still_unrecorded<'a>(
    state: &SharedState,
    new_calls: &HashSet<String>,
    found: Vec<&'a String>,
) -> Result<Vec<&'a String>, String> {
    if found.is_empty() {
        return Ok(found);
    }
    state.with_conn(|connection| {
        let mut statement = connection
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM usage_event WHERE event_id=?1)")
            .map_err(|error| error.to_string())?;
        let mut unrecorded = Vec::new();
        for id in found {
            let mut recorded = false;
            for reference in [id.clone(), opencode_compaction::reference(id)] {
                let event = event_id("opencode", None, &reference)
                    .map_err(|error| format!("derive OpenCode identity: {error:?}"))?;
                recorded |= statement
                    .query_row([&event], |row| row.get::<_, bool>(0))
                    .map_err(|error| error.to_string())?;
            }
            if !recorded || new_calls.contains(id) {
                unrecorded.push(id);
            }
        }
        Ok(unrecorded)
    })
}

fn is_recorded(tx: &Transaction<'_>, message: &OpenCodeMessage) -> Result<bool, String> {
    let id = event_id("opencode", None, &producer_ref(message))
        .map_err(|error| format!("derive OpenCode identity: {error:?}"))?;
    tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM usage_event WHERE event_id=?1)")
        .and_then(|mut statement| statement.query_row([&id], |row| row.get(0)))
        .map_err(|error| format!("look up an OpenCode call: {error}"))
}

/// What a full drain of the user's store writes into the source's row.
fn read_mark(key: &'static str, view: &View, outcome: &Outcome, now: i64) -> Mark {
    let position = &view.position;
    let lineage = position
        .anchors
        .last()
        .map_or("empty", |anchor| anchor.message_id.as_str())
        .to_owned();
    let read_rowid = position.read_rowid;
    let newest_rowid = view.newest_rowid.max(read_rowid);
    let pending = outcome.multiplier_unread;
    let covered = outcome.multiplier_covered_through_ms;
    Box::new(move |tx| {
        let updated = tx
            .execute(
                "UPDATE source_runtime SET lineage=?2,consumed_ordinal=?3,high_water_ordinal=?4,
                   last_success_ms=?5,pending_known=0,pending_unknown=?6,
                   multiplier_covered_through_ms=?7
                 WHERE source_key=?1",
                params![
                    key,
                    lineage,
                    read_rowid,
                    newest_rowid,
                    now,
                    pending,
                    covered
                ],
            )
            .map_err(|error| format!("record OpenCode source runtime: {error}"))?;
        if updated == 1 {
            Ok(())
        } else {
            Err("OpenCode source runtime row disappeared before cursor commit".into())
        }
    })
}

/// The time through which the source's row says that everything is recorded. A row
/// that no full drain has completed yet says nothing.
fn promised_through(state: &SharedState, key: &str) -> Result<Option<i64>, String> {
    state.with_conn(|connection| {
        connection
            .prepare_cached(
                "SELECT CASE WHEN pending_unknown!=0 THEN multiplier_covered_through_ms
                          ELSE last_success_ms END
                 FROM source_runtime WHERE source_key=?1 AND last_success_ms IS NOT NULL",
            )
            .and_then(|mut statement| statement.query_row([key], |row| row.get(0)).optional())
            .map(Option::flatten)
            .map_err(|error| format!("read OpenCode source runtime: {error}"))
    })
}

/// What a drain between full ticks writes: the coverage, but no success time. A row
/// that isn't pending promises its success time, and nothing here can add to that.
fn record_coverage_in_tx(tx: &Transaction<'_>, key: &str, outcome: &Outcome) -> Result<(), String> {
    tx.execute(
        "UPDATE source_runtime SET pending_unknown=?2,multiplier_covered_through_ms=?3
         WHERE source_key=?1 AND last_success_ms IS NOT NULL
           AND (pending_unknown!=0 OR ?2!=0)",
        params![
            key,
            outcome.multiplier_unread,
            outcome.multiplier_covered_through_ms
        ],
    )
    .map(|_| ())
    .map_err(|error| format!("record OpenCode coverage: {error}"))
}

/// The first read should have found these calls, or they became calls later. If it
/// happens without such a change, the reader has a fault that nothing else shows.
fn warn_faults(source: &str, calls: usize, first: &str) {
    #[cfg(test)]
    test_seam::FAULTS.with(|faults| faults.borrow_mut().push((calls, first.to_owned())));
    tracing::warn!(
        target: "drain",
        source,
        calls,
        first,
        "the second look at an OpenCode store found calls that the first read had missed; they are recorded now"
    );
}

/// The clock that measures reading. It never goes backwards.
#[cfg(not(test))]
pub(crate) fn read_clock() -> Duration {
    static ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    ORIGIN.get_or_init(std::time::Instant::now).elapsed()
}

/// In tests reading takes no time, unless they say how long each row takes.
#[cfg(test)]
pub(crate) fn read_clock() -> Duration {
    test_seam::CLOCK.with(|clock| {
        let (now, step) = clock.get();
        clock.set((now + step, step));
        now
    })
}

pub(crate) fn page_limits() -> PageLimits<'static> {
    PageLimits {
        rows: page_rows(),
        bytes: PAGE_BYTES,
        time: TimeLimit {
            after: PAGE_TIME,
            clock: &read_clock,
        },
    }
}

fn page_rows() -> usize {
    #[cfg(test)]
    if let Some(rows) = test_seam::PAGE_ROWS.with(std::cell::Cell::get) {
        return rows;
    }
    PAGE_ROWS
}

/// Lets a test make a small store behave like a large one, and see what a drain
/// did.
#[cfg(test)]
pub(crate) mod test_seam {
    use std::cell::{Cell, RefCell};

    use super::*;

    thread_local! {
        pub(super) static PAGE_ROWS: Cell<Option<usize>> = const { Cell::new(None) };
        pub(super) static CLOCK: Cell<(Duration, Duration)> =
            const { Cell::new((Duration::ZERO, Duration::ZERO)) };
        pub(super) static FAULTS: RefCell<Vec<(usize, String)>> = const { RefCell::new(Vec::new()) };
    }

    /// Set the rows of a page, and how many of the rows read last get a second look
    /// after a first read. `None` restores both.
    pub(crate) fn set_page_limits(limits: Option<(usize, i64)>) {
        PAGE_ROWS.with(|cell| cell.set(limits.map(|(rows, _)| rows)));
        super::super::opencode_position::set_look_back_for_tests(limits.map(|(_, back)| back));
    }

    /// Let this thread's clock advance by `step` whenever a read looks at it.
    pub(crate) fn set_read_time(step: Duration) {
        CLOCK.with(|clock| clock.set((clock.get().0, step)));
    }

    /// How many calls each second look on this thread found that the first had
    /// missed, with the first of them, since the last call.
    pub(crate) fn take_faults() -> Vec<(usize, String)> {
        FAULTS.with(RefCell::take)
    }

    #[derive(Debug, Clone, Copy)]
    pub(crate) struct Probe {
        pub read_rowid: i64,
        pub unread: bool,
        pub open: usize,
        pub flights: usize,
        pub waiting: usize,
        /// The rows that are due for their second look, and when it last ran.
        pub look: (i64, i64, Option<i64>),
        /// What the last drain cost, and how many recorded calls came back in it.
        pub vm_steps: u64,
        pub skipped_recorded: usize,
        /// The open calls that weren't looked up since the store last changed.
        pub not_looked_up: usize,
    }

    impl Follower {
        /// `None` before the first read.
        pub(crate) fn probe(&self) -> Option<Probe> {
            let waiting = self.payer_waiting();
            let cache = lock(&self.cache);
            let view = cache.view.as_ref()?;
            let position = &view.position;
            Some(Probe {
                read_rowid: position.read_rowid,
                unread: view.unread,
                open: position.open.len(),
                flights: view.flights.len(),
                waiting,
                look: (
                    position.look_from,
                    position.look_through,
                    position.looked_at_ms,
                ),
                vm_steps: cache.last.cost.vm_steps,
                skipped_recorded: cache.last.skipped_recorded,
                not_looked_up: cache.not_looked_up.len(),
            })
        }

        pub(crate) fn holds_connection(&self) -> bool {
            lock(&self.cache).reader.is_some()
        }
    }
}
