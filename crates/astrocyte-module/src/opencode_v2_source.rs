//! OpenCode 2 records each v2-only call once. A recorded call is final: later
//! changes to its source row are ignored, not compared or quarantined. Retained
//! v1 rows remain the v1 reader's responsibility, including migrated copies.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use astrocyte_core::fact::{event_id, ChargeBasis};
use astrocyte_core::ingest::{EventRecordRequest, RecordDisposition, StepDetail};
use astrocyte_core::opencode_compaction;
use astrocyte_readers::read_io;
use astrocyte_readers::sessions::opencode::{
    OpenCodeMessage, OpenCodeReadError, OpenCodeScanCost, OpenCodeTailRequest,
};
use astrocyte_readers::sessions::opencode_v2::{
    self, EndedSessionsRequest, Page, SessionPolicy, SessionPosition, SweepCoverage, SweepLineage,
    SweepMark, TailPageRequest, TailPending, TailReader, TimeLimit,
};

use super::forked_copies::{log_skipped, OpenCodeCopies, PageStore};
use super::full_pass_schedule::{read_clock, FullPassSchedule};
use super::harness_drain::{self, DrainMode, HarnessSource};
use super::opencode_source::{
    resolve_payer_in_tx, tail_mark, CursorHome, DurableIdentity, DurablePosition, FileSignature,
    PageCursor, ReadOptions,
};
use super::store_picture::{self, PassPicture, StorePicture, UnchangedFront};
use super::thalamus_payer_join::{self, WaitQueue, WaitingCall};
use super::{SetAsideRecord, SourceDrainError};
use crate::state::SharedState;

/// Separate update-time cursor and health, but the existing `opencode` config
/// key and ledger producer govern both generations.
pub(crate) const SOURCE_KEY: &str = "opencode-v2";
/// The shortest time between two full passes. `FullPassSchedule` waits longer
/// where a pass is costly.
const FULL_INTERVAL: i64 = 60 * 60 * 1_000;
/// How long one read transaction of a repeated pass, or of the chats that have
/// ended, may keep starting work. OpenCode's write-ahead log grows while it is
/// open.
const PAGE_TIME: Duration = Duration::from_millis(500);
/// How much message data one page of the chats that have ended reads.
const ENDED_CHATS_PAGE_BYTES: usize = 32 * 1024 * 1024;
const OPEN_CAP: usize = 4_096;
pub(crate) const PAGE_LIMIT: usize = 2_000;
// Without a verified mark, a new tail starts this many rowids below the top.
const TAIL_SEED_ROWS: i64 = 2_000;
// Keep recent page boundaries so a deleted top session need not force a
// replay from the last sweep if an intervening tail boundary survived.
const TAIL_ANCHOR_CAP: usize = 16;

#[cfg(test)]
thread_local! {
    static TEST_LIMITS: std::cell::Cell<Option<(usize, i64)>> = const { std::cell::Cell::new(None) };
}

/// Shrink the page limit and tail seed on this thread, so a small test store
/// behaves like a large one. `None` restores the production values.
#[cfg(test)]
pub(crate) fn set_page_limits_for_tests(limits: Option<(usize, i64)>) {
    TEST_LIMITS.with(|cell| cell.set(limits));
}

fn page_limit() -> usize {
    #[cfg(test)]
    if let Some((limit, _)) = TEST_LIMITS.with(std::cell::Cell::get) {
        return limit;
    }
    PAGE_LIMIT
}

fn tail_seed_rows() -> i64 {
    #[cfg(test)]
    if let Some((_, seed)) = TEST_LIMITS.with(std::cell::Cell::get) {
        return seed;
    }
    TAIL_SEED_ROWS
}

#[derive(Default)]
struct Cache {
    reader: Option<TailReader>,
    signature: Option<FileSignature>,
    marker_present: bool,
    schedule: FullPassSchedule,
    /// The verified sweep mark of the last full page: rowids at or below it
    /// were listed by a completed sweep. A tail read that starts at or below
    /// it leaves no unread rowids between the sweep and the tail.
    verified: Option<SweepMark<String>>,
    completed_sweep_started_at_ms: Option<i64>,
    /// The last completed sweep saw rows change after it listed them, so it
    /// left its own pending flag set. A tail keeps that flag set until the
    /// next sweep completes.
    sweep_unread: bool,
    /// The last completed sweep lost a row it had listed (`Page::lost_rows`).
    /// Unlike a row that changed in place, the tail can't look it up.
    sweep_lost_rows: bool,
    /// The start of the last completed sweep, even one that ended with calls
    /// in flight or saw rows change while it ran (see `Page::swept_from_ms`).
    /// Once a tail has looked those rows up again, it can publish this start
    /// or a lower cutoff if some rows are still open.
    last_sweep_start: Option<i64>,
    /// When a call in flight was last dropped from `open` to bound memory.
    /// Only a sweep that starts afterwards finds it again.
    evicted_at: Option<i64>,
    backlog: bool,
    full_progress: Option<opencode_v2::FullProgress>,
    front: Option<String>,
    /// A tail read saw a different first message; only a sweep can revalidate positions.
    front_unverified: bool,
    tail: Option<i64>,
    /// The last tail read stopped at its limit below the newest rowid.
    tail_behind: bool,
    tail_replay_target: Option<i64>,
    tail_start: Option<i64>,
    tail_anchors: Vec<SweepMark<String>>,
    tail_recent: Vec<SweepMark<String>>,
    /// A top deletion left a new boundary the tail could not identify. Only
    /// a sweep that starts afterwards can account for possible earlier reuse.
    unverified_shrink_at: Option<i64>,
    open: BTreeMap<String, TailPending>,
    /// Calls without tokens that have been quiet for an hour, such as a step
    /// whose tool still runs (see `Page::sleeping_rows`). They don't hold up
    /// the multiplier's coverage, and only full ticks look them up. The list
    /// needs no rowids to stay valid, so it survives `clear_tail`.
    sleeping: BTreeMap<String, TailPending>,
    /// The store's files when the running sweep began.
    sweep_picture: Option<StorePicture>,
    #[cfg(test)]
    last_vm_steps: u64,
    #[cfg(test)]
    ended_chats: EndedChatsCost,
}

impl Cache {
    fn verified_rowid(&self) -> Option<i64> {
        self.verified.as_ref().map(|anchor| anchor.rowid)
    }

    fn clear_tail(&mut self) {
        self.reader = None;
        self.tail = None;
        self.tail_behind = false;
        self.tail_replay_target = None;
        self.tail_start = None;
        self.tail_anchors.clear();
        self.tail_recent.clear();
        self.open.clear();
    }

    fn advance_tail(&mut self, start: i64, through: i64, recent: Option<Vec<SweepMark<String>>>) {
        self.tail_start = Some(self.tail_start.map_or(start, |old| old.min(start)));
        self.tail = Some(through);
        if let Some(recent) = recent {
            self.tail_recent = recent;
        }
        self.tail_anchors
            .retain(|anchor| anchor.rowid <= start && anchor.rowid < through);
        if let Some(anchor) = self.tail_recent.last() {
            if self.tail_anchors.len() == TAIL_ANCHOR_CAP {
                self.tail_anchors.remove(0);
            }
            self.tail_anchors.push(anchor.clone());
        }
    }

    /// Whether the next drain would read on. An unfinished full pass does, even
    /// if it only repeats known history: its pages are short, so a large store
    /// has hundreds, and until the last one the multiplier's day stays open.
    fn reads_on(&self) -> bool {
        self.full_progress.is_some() || self.tail_behind
    }

    /// Whether the last completed pass left something that only the next one
    /// finds or completes. Such a store is read hourly, whatever that costs.
    fn pass_owed(&self) -> bool {
        // Rowids between the mark and the tail's start were never read.
        let gap_below_tail = self
            .tail_start
            .is_some_and(|start| start > self.verified_rowid().unwrap_or(0));
        gap_below_tail
            || self.sweep_lost_rows
            || self.unverified_shrink_at.is_some()
            // The pass ended without proving what it had read.
            || self.last_sweep_start.is_none()
            || self.evicted_since(self.last_sweep_start)
    }

    fn evicted_since(&self, sweep_start: Option<i64>) -> bool {
        self.evicted_at
            .is_some_and(|evicted| sweep_start.is_none_or(|start| evicted >= start))
    }
}

#[derive(Debug, Default)]
pub(crate) struct Outcome {
    pub recorded: usize,
    pub skipped_legacy: usize,
    pub skipped_imported: usize,
    pub skipped_recorded: usize,
    /// Calls a fork copied from another session whose copy is already recorded.
    pub skipped_copies: usize,
    pub absent: bool,
    pub full: bool,
    pub cost: OpenCodeScanCost,
    pub multiplier_covered_through_ms: Option<i64>,
    pub multiplier_unread: bool,
    #[cfg(test)]
    pub below_cursor_cost: OpenCodeScanCost,
}

impl Outcome {
    /// Count what another read of the same drain recorded.
    pub(crate) fn add_read(&mut self, read: &Self) {
        self.recorded += read.recorded;
        self.skipped_legacy += read.skipped_legacy;
        self.skipped_imported += read.skipped_imported;
        self.skipped_recorded += read.skipped_recorded;
        self.skipped_copies += read.skipped_copies;
        self.cost.add_assign_saturating(&read.cost);
    }
}

/// What a tail read says about the source's multiplier state. Only a
/// completed sweep moves the durable cursor, so a tail records these instead.
#[derive(Debug, Clone, Copy)]
struct TailRuntime {
    /// Some committed row may be unread or still in flight.
    pending: bool,
    covered: TailCoverage,
}

/// How a tail read changes the multiplier coverage cutoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TailCoverage {
    /// Rows remain unread, so no earlier cutoff is proven any more.
    Clear,
    /// The tail proves nothing new; leave the stored cutoff as it is.
    Keep,
    /// Every rowid up to the newest has been read, contiguously from a
    /// completed sweep. Its start bounds the cutoff, as does each open row's
    /// start, even if the sweep's last page saw newer rows arrive.
    Publish(i64),
}

pub(crate) struct OpenCodeV2Source {
    root: Result<PathBuf, String>,
    home: CursorHome,
    cache: Mutex<Cache>,
    waiting: Mutex<WaitQueue>,
}

/// Chats of a shared store that have ended and are still to be read, each from its
/// first row to its last. Kept in memory only: a reader that has just started
/// can't know which chats ended before, so its first read is a full pass.
#[derive(Debug, Default)]
pub(crate) struct EndedChats {
    sessions: Vec<String>,
    /// Where the last page ended in the first of them.
    position: Option<SessionPosition>,
}

impl EndedChats {
    pub(crate) fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }

    pub(crate) fn extend(&mut self, sessions: impl IntoIterator<Item = String>) {
        self.sessions.extend(sessions);
    }

    /// Forget the chats that `ended` no longer lists.
    pub(crate) fn retain(&mut self, ended: &HashSet<String>) {
        if self
            .sessions
            .first()
            .is_some_and(|first| !ended.contains(first))
        {
            self.position = None;
        }
        self.sessions.retain(|session| ended.contains(session));
    }
}

/// What reading ended chats has cost since the reader started.
#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct EndedChatsCost {
    pub pages: usize,
    pub rows: usize,
    pub vm_steps: u64,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct SweepProbe {
    pub in_sweep: bool,
    pub last_full: Option<i64>,
    /// From when the last completed pass read its rows.
    pub read_from: Option<i64>,
    /// Whether the next pass may not wait longer than an hour.
    pub owed: bool,
    pub verified: Option<i64>,
    pub vm_steps: u64,
    /// Where the tail started and how far it has read, for failure messages.
    pub tail: Option<(i64, i64)>,
    pub open: usize,
    /// Calls held for a payer record.
    pub waiting: usize,
    pub ended_chats: EndedChatsCost,
}

pub(crate) fn registered() -> OpenCodeV2Source {
    #[cfg(any(test, feature = "test-support"))]
    let root = Ok(std::env::temp_dir().join(format!(
        "astrocyte-test-without-opencode-v2-{}/opencode.db",
        std::process::id()
    )));
    #[cfg(not(any(test, feature = "test-support")))]
    let root =
        crate::harness_paths::opencode(&cortexkit_paths::SystemEnv).map_err(|e| e.to_string());
    OpenCodeV2Source {
        root,
        home: CursorHome::Runtime(SOURCE_KEY),
        cache: Mutex::new(Cache::default()),
        waiting: Mutex::new(WaitQueue::default()),
    }
}

impl OpenCodeV2Source {
    #[cfg(test)]
    pub(crate) fn at(path: impl Into<PathBuf>) -> Self {
        Self {
            root: Ok(path.into()),
            home: CursorHome::Runtime(SOURCE_KEY),
            cache: Mutex::new(Cache::default()),
            waiting: Mutex::new(WaitQueue::default()),
        }
    }

    /// A reader of a store another module declared, at `database`, keeping
    /// its cursor at `home`. Its source drains it on full refresher ticks, and
    /// between them while it reads on, but never in the fast lane. It
    /// chooses between tail reads and full passes by the same rules as the
    /// user's store.
    pub(crate) fn declared(database: PathBuf, home: CursorHome) -> Self {
        Self {
            root: Ok(database),
            home,
            cache: Mutex::new(Cache::default()),
            waiting: Mutex::new(WaitQueue::default()),
        }
    }

    pub(crate) fn retarget_declared(&mut self, database: PathBuf) {
        self.root = Ok(database);
        self.cache = Mutex::new(Cache::default());
    }

    /// Make the next scheduled drain continue or start a full sweep.
    #[cfg(test)]
    pub(crate) fn require_full_pass(&self) {
        self.cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .schedule
            .require();
    }

    /// A newly settled session can now emit open rows already visited by an
    /// in-progress sweep. Start again from the durable cursor and open floor.
    /// Whoever calls this for every session must let a restarted sweep finish.
    pub(crate) fn restart_full_pass(&self) {
        let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        cache.full_progress = None;
        cache.schedule.abandon();
        cache.schedule.require();
    }

    /// Whether, since the last `restart_full_pass`, a full pass has reached
    /// the store's high water or a read found no OpenCode 2 layout at all.
    pub(crate) fn full_pass_reached_high_water(&self) -> bool {
        let cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        !cache.marker_present || (!cache.backlog && cache.schedule.is_complete())
    }

    pub(crate) fn payer_waiting(&self) -> usize {
        self.waiting.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    /// The sweep state a test needs to follow sweeps from outside.
    #[cfg(test)]
    pub(crate) fn sweep_probe(&self) -> SweepProbe {
        let cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        SweepProbe {
            in_sweep: cache.backlog,
            last_full: cache.schedule.completed_at(),
            read_from: cache.schedule.last_started_at(),
            owed: cache.pass_owed(),
            verified: cache.verified_rowid(),
            vm_steps: cache.last_vm_steps,
            tail: cache.tail_start.zip(cache.tail),
            open: cache.open.len(),
            waiting: self.payer_waiting(),
            ended_chats: cache.ended_chats,
        }
    }

    pub(crate) fn has_payer_waits(&self) -> bool {
        !self
            .waiting
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pending_sessions()
            .is_empty()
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
        commit(
            state,
            &self.home,
            None,
            None,
            None,
            None,
            None,
            false,
            now,
            stop,
            mode,
            ReadOptions::default(),
            &mut self.waiting.lock().unwrap_or_else(|p| p.into_inner()),
        )?;
        Ok(())
    }

    pub(crate) fn drain(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<Outcome, SourceDrainError> {
        self.drain_in_lane(state, now, stop, DrainMode::Full)
    }

    /// One full-tick drain of a declared store, read with `options`.
    ///
    /// A page of a full pass doesn't read new rows, and the fast lane, which
    /// does so for the user's store, never opens a declared one. So while a pass
    /// repeats known history, each of its pages follows a tail read; otherwise
    /// new calls would wait until the pass ends. Like in the fast lane, the tail
    /// leaves the cursor, floor and mark alone. The page still says what the
    /// drain has proved.
    pub(crate) fn drain_declared(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        options: ReadOptions<'_>,
        imported_through_seq: &dyn Fn(&str) -> Option<u64>,
    ) -> Result<Outcome, SourceDrainError> {
        let drain =
            |mode| self.drain_with_options(state, now, stop, mode, options, imported_through_seq);
        let repeating = {
            let cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
            cache.backlog && cache.verified.is_some()
        };
        let tail = if repeating {
            Some(drain(DrainMode::Fast)?)
        } else {
            None
        };
        let mut outcome = drain(DrainMode::Full)?;
        if let Some(tail) = tail {
            outcome.add_read(&tail);
        }
        Ok(outcome)
    }

    /// Read the next page of the chats that have ended, in whose rows nothing
    /// changes any more, and take the ones read to the end off the list. It
    /// records their calls as a page of a full pass would, and moves none of the
    /// positions that the tail and the passes keep.
    pub(crate) fn read_ended_chats(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        options: ReadOptions<'_>,
        imported_through_seq: &dyn Fn(&str) -> Option<u64>,
        ended: &mut EndedChats,
    ) -> Result<Outcome, SourceDrainError> {
        let path = self
            .root
            .as_ref()
            .map_err(|reason| SourceDrainError::Failed(reason.clone()))?;
        let read = opencode_v2::read_ended_sessions(
            path,
            &EndedSessionsRequest {
                sessions: &ended.sessions,
                position: ended.position.as_ref(),
                limit: page_limit(),
                byte_limit: ENDED_CHATS_PAGE_BYTES,
                time_limit: TimeLimit {
                    after: PAGE_TIME,
                    clock: &read_clock,
                },
            },
            now,
            stop,
            &|session| self.session_policy(options, imported_through_seq, session),
        )
        .map_err(read_error)?;
        let outcome = commit(
            state,
            &self.home,
            Some(path),
            Some(&read.page),
            None,
            None,
            None,
            false,
            now,
            stop,
            DrainMode::Fast,
            options,
            &mut self.waiting.lock().unwrap_or_else(|p| p.into_inner()),
        )?;
        ended.sessions.drain(..read.finished);
        ended.position = read.position;
        let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        // What was in flight in these chats is final now.
        for id in &read.call_ids {
            cache.open.remove(id);
            cache.sleeping.remove(id);
        }
        #[cfg(test)]
        {
            cache.ended_chats.pages += 1;
            cache.ended_chats.rows += read.rows;
            cache.ended_chats.vm_steps += outcome.cost.vm_steps;
        }
        Ok(outcome)
    }

    /// Finality belongs to a session in a shared store, not to the server:
    /// another session may still be streaming while a done one is erased.
    fn session_policy(
        &self,
        options: ReadOptions<'_>,
        imported_through_seq: &dyn Fn(&str) -> Option<u64>,
        session: &str,
    ) -> SessionPolicy {
        SessionPolicy {
            settled: options.session_settled(session),
            imported_through_seq: imported_through_seq(session),
            // thalamus-harness keeps a record of every request that such a
            // store's chats sent and who paid it, compactions included, and
            // `thalamus-payer` counts them from there.
            skip_compactions: self.home.joins_payer(),
            read_created: self.home.finds_copies(),
        }
    }

    fn drain_in_lane(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        mode: DrainMode,
    ) -> Result<Outcome, SourceDrainError> {
        self.drain_with_options(state, now, stop, mode, ReadOptions::default(), &|_| None)
    }

    fn drain_with_options(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        mode: DrainMode,
        options: ReadOptions<'_>,
        imported_through_seq: &dyn Fn(&str) -> Option<u64>,
    ) -> Result<Outcome, SourceDrainError> {
        let result = self.drain_inner(state, now, stop, mode, options, imported_through_seq);
        if result.is_err() || !self.home.retains_connection() {
            self.cache.lock().unwrap_or_else(|p| p.into_inner()).reader = None;
        }
        result
    }

    fn drain_inner(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        mode: DrainMode,
        options: ReadOptions<'_>,
        imported_through_seq: &dyn Fn(&str) -> Option<u64>,
    ) -> Result<Outcome, SourceDrainError> {
        if stop.load(Ordering::Relaxed) {
            return Err(SourceDrainError::Stopped);
        }
        let path = self
            .root
            .as_ref()
            .map_err(|reason| SourceDrainError::Failed(reason.clone()))?;
        let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        // A cached missing v2 marker is rechecked only on full ticks.
        if !mode.is_full() && !cache.marker_present {
            return self.absent(state, mode);
        }
        let signature = if mode.is_full() {
            let file = match read_io::open(path) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    *cache = Cache::default();
                    return self.absent(state, mode);
                }
                Err(error) => return Err(format!("inspect OpenCode 2: {error}").into()),
            };
            let metadata = read_io::file_metadata(&file)
                .map_err(|error| format!("inspect OpenCode 2: {error}"))?;
            FileSignature::capture(&file, &metadata)
        } else if let Some(signature) = cache.signature {
            signature
        } else {
            return self.absent(state, mode);
        };
        if mode.is_full()
            && cache.signature.is_none()
            && self.skip_unchanged_store(&mut cache, signature, state, path, now)?
        {
            return Ok(Outcome {
                multiplier_covered_through_ms: Some(now),
                ..Outcome::default()
            });
        }
        let replaced = mode.is_full()
            && cache
                .signature
                .is_some_and(|previous| signature.replaces(&previous));
        let identity_changed = replaced
            && cache
                .signature
                .is_some_and(|previous| signature.identity_changed(&previous));
        if replaced {
            cache.clear_tail();
            cache.full_progress = None;
            cache.schedule.abandon();
            cache.verified = None;
            cache.completed_sweep_started_at_ms = None;
            cache.last_sweep_start = None;
        }
        if identity_changed {
            cache.unverified_shrink_at = None;
        }
        let mut full = mode.is_full()
            && (replaced
                || cache.front_unverified
                || cache.backlog
                || cache.schedule.due(now, FULL_INTERVAL, cache.pass_owed()));
        let mut fallback_tail = None;
        let sessions = |session: &str| self.session_policy(options, imported_through_seq, session);
        let identity = if mode.is_full() {
            signature.identity_key()
        } else {
            None
        };
        let cold_start = cache.signature.is_none();
        let previous_signature = cache.signature;
        let shrank = previous_signature.is_some_and(|previous| signature.shrank(&previous));
        let full_page = |reset_floor: bool, progress: Option<&opencode_v2::FullProgress>| {
            let position = self
                .home
                .read_position(state, signature, previous_signature)?;
            let position = position.as_ref();
            let check_remount =
                position.is_some_and(|p| p.identity == DurableIdentity::DeviceChanged);
            let floor = position.and_then(|p| p.floor.as_ref());
            let mark = position.and_then(|p| p.mark.as_ref());
            opencode_v2::read_page_with_lineage(
                path,
                &opencode_v2::FullPageRequest {
                    cursor: position.map(|p| &p.cursor),
                    open_row_floor: floor.map(|floor| floor.rowid),
                    open_row_floor_id: floor.and_then(|floor| floor.message_id.as_deref()),
                    cold_start,
                    maintenance_through_rowid: mark.map(|mark| SweepMark {
                        rowid: mark.rowid,
                        message_id: mark.message_id.as_str(),
                    }),
                    progress,
                    limit: page_limit(),
                    time_limit: Some(TimeLimit {
                        after: PAGE_TIME,
                        clock: &read_clock,
                    }),
                },
                SweepLineage {
                    same_file: position.is_some_and(|p| p.identity == DurableIdentity::Same),
                    check_remount,
                    reset_floor: reset_floor && (!check_remount || shrank),
                },
                now,
                stop,
                &sessions,
            )
            .map_err(read_error)
        };
        if full && !cache.schedule.is_running() {
            cache.sweep_picture = self.picture(path, now);
        }
        let page = if full {
            let began = read_clock();
            let page = full_page(replaced, cache.full_progress.as_ref())?;
            cache.schedule.page_read(now, read_clock() - began);
            page
        } else {
            if cache.reader.is_none() {
                let Some(reader) = TailReader::open(path, stop).map_err(read_error)? else {
                    *cache = Cache::default();
                    return self.absent(state, mode);
                };
                cache.reader = Some(reader);
            }
            let pending = if mode.is_full() && !cache.sleeping.is_empty() {
                let mut pending = cache.sleeping.clone();
                pending.extend(cache.open.iter().map(|(id, row)| (id.clone(), *row)));
                Cow::Owned(pending)
            } else {
                Cow::Borrowed(&cache.open)
            };
            let page = cache
                .reader
                .as_ref()
                .expect("opened v2 tail reader")
                .read_with_sessions(
                    path,
                    &TailPageRequest {
                        // A new tail starts no higher than where a completed
                        // sweep's listing ends, so no rowid between the two
                        // goes unread. It still rereads the newest rows, which
                        // finds recent in-place changes before the next sweep.
                        scan: OpenCodeTailRequest {
                            after_rowid: cache.tail,
                            seed_rows: tail_seed_rows(),
                            seed_at_most: cache.verified_rowid(),
                            open_rowids: &[],
                            limit: page_limit(),
                        },
                        replay_target: cache.tail_replay_target,
                        previous: &cache.tail_anchors,
                        recent: &cache.tail_recent,
                        verified: cache.verified.as_ref(),
                        pending: &pending,
                    },
                    now,
                    stop,
                    mode.is_full(),
                    &sessions,
                )
                .map_err(read_error)?;
            if !self.home.retains_connection() {
                cache.reader = None;
            }
            // An empty store can acquire its first row between full ticks.
            if !mode.is_full()
                && !cache.front_unverified
                && cache.front.is_none()
                && page.as_ref().is_some_and(|page| page.start_rowid == 0)
            {
                cache.front = page.as_ref().and_then(|page| page.front_id.clone());
            }
            match page {
                Some(page) if page.front_id != cache.front || cache.front_unverified => {
                    // Calls are identified by message ID, even if a restore
                    // renumbered rows. Save them before the sweep, which may
                    // not reach every call before its session is deleted.
                    cache.front_unverified = true;
                    let mut outcome = commit(
                        state,
                        &self.home,
                        Some(path),
                        Some(&page),
                        None,
                        None,
                        Some(TailRuntime {
                            pending: true,
                            covered: TailCoverage::Clear,
                        }),
                        false,
                        now,
                        stop,
                        mode,
                        options,
                        &mut self.waiting.lock().unwrap_or_else(|p| p.into_inner()),
                    )?;
                    if !mode.is_full() {
                        outcome.multiplier_unread = true;
                        #[cfg(test)]
                        {
                            cache.last_vm_steps = outcome.cost.vm_steps;
                        }
                        return Ok(outcome);
                    }
                    fallback_tail = Some(outcome);
                    full = true;
                    if !cache.schedule.is_running() {
                        cache.sweep_picture = self.picture(path, now);
                    }
                    let began = read_clock();
                    let page = full_page(false, None)?;
                    cache.schedule.page_read(now, read_clock() - began);
                    page
                }
                page => page,
            }
        };
        let Some(page) = page else {
            *cache = Cache::default();
            return self.absent(state, mode);
        };
        if page.rowids_invalidated {
            // The new sweep is replaying in a different rowid numbering.
            // Neither the old tail position nor its tracked rows prove coverage.
            cache.clear_tail();
            cache.verified = None;
            cache.completed_sweep_started_at_ms = None;
            cache.last_sweep_start = None;
            cache.evicted_at = None;
        }
        if let Some(key) = self.home.runtime_key() {
            mode.ensure_runtime(state, key)?;
        }
        // The tail can account for appends, but cannot prove an older row
        // wasn't rewritten. It never advances a sweep's time cutoff. Its
        // reads count only if they start at or below a completed sweep's
        // listing, with no unread rowids in between.
        let swept_through = if page.continuation.is_some() {
            page.verified_mark.as_ref().map(|mark| mark.rowid)
        } else {
            Some(page.through_rowid)
        };
        let newest_read = swept_through.is_some_and(|through| {
            through >= page.max_rowid
                || (cache.front == page.front_id
                    && cache.tail_start.is_some_and(|start| start <= through)
                    && cache.tail.is_some_and(|tail| tail >= page.max_rowid))
        });
        let unverified_shrink_at = if page.tail_shrink_unverified {
            Some(now)
        } else {
            cache.unverified_shrink_at.filter(|at| {
                !(page.reached_sweep_high_water
                    && page.swept_from_ms.is_some_and(|start| start > *at))
            })
        };
        let unresolved_in_sweep = unverified_shrink_at.is_some()
            || !cache.open.is_empty()
            || !page.open_rows.is_empty()
            || !page.recheck_rows.is_empty()
            || cache.evicted_since(page.swept_from_ms.or(cache.last_sweep_start));
        let completed_sweep_started_at_ms = match page.sweep_coverage {
            SweepCoverage::Completed { started_at_ms } if !unresolved_in_sweep => {
                Some(started_at_ms)
            }
            _ => None,
        };
        let covered_through_ms = if !unresolved_in_sweep && newest_read {
            match page.sweep_coverage {
                SweepCoverage::Previous => cache.completed_sweep_started_at_ms,
                _ => completed_sweep_started_at_ms,
            }
        } else {
            None
        };
        // A tail's claims count only if it reads on from a completed sweep's
        // listing (or from the store's first row) with no rowid skipped.
        let tail_runtime = (!full).then(|| {
            let start = cache
                .tail_start
                .map_or(page.start_rowid, |old| old.min(page.start_rowid));
            let contiguous = start == 0
                || cache
                    .verified_rowid()
                    .is_some_and(|verified| start <= verified);
            let caught_up = page.through_rowid >= page.max_rowid;
            let has_open = !page.open_rows.is_empty();
            let evicted = cache.evicted_since(cache.last_sweep_start);
            let covered = if !caught_up || !contiguous || evicted {
                TailCoverage::Clear
            } else if cache.backlog {
                if has_open {
                    TailCoverage::Clear
                } else {
                    TailCoverage::Keep
                }
            } else {
                match (cache.last_sweep_start, has_open) {
                    (Some(sweep), true) => page
                        .earliest_open_started_at_ms
                        .map_or(TailCoverage::Clear, |open| {
                            TailCoverage::Publish(sweep.min(open.saturating_sub(1)))
                        }),
                    (Some(sweep), false) => TailCoverage::Publish(sweep),
                    (None, true) => TailCoverage::Clear,
                    (None, false) => TailCoverage::Keep,
                }
            };
            TailRuntime {
                pending: cache.backlog
                    || cache.sweep_unread
                    || unverified_shrink_at.is_some()
                    || !caught_up
                    || !contiguous
                    || has_open
                    || evicted,
                covered,
            }
        });
        // The next start may leave the store alone only if this sweep left
        // nothing to read or to look up again.
        let nothing_left = page.continuation.is_none()
            && page.consumed >= page.high_water
            && page.reached_sweep_high_water
            && page.verified_mark.is_some()
            && !page.lost_rows
            && !unresolved_in_sweep
            && page.sleeping_rows.is_empty()
            && cache.sleeping.is_empty();
        let complete_pass = cache
            .sweep_picture
            .as_ref()
            .filter(|_| nothing_left)
            .map(|picture| PassPicture {
                picture,
                front_row_id: page.front_id.as_deref(),
            });
        let outcome = commit(
            state,
            &self.home,
            Some(path),
            Some(&page),
            full.then_some(PageCursor {
                has_more: page.continuation.is_some(),
                lineage: &page.lineage,
                consumed_ordinal: page.consumed,
                high_water_ordinal: page.high_water,
                file_identity: identity.as_deref(),
                // In-flight rows and newer unread rows can still add usage.
                // The multiplier gate must consult coverage until a tail
                // catches up and resolves them.
                unread_beyond: !newest_read || unresolved_in_sweep,
                complete_pass,
            }),
            covered_through_ms,
            tail_runtime,
            mode.is_full(),
            now,
            stop,
            mode,
            options,
            &mut self.waiting.lock().unwrap_or_else(|p| p.into_inner()),
        )?;
        cache.marker_present = true;
        cache.signature = Some(signature);
        cache.unverified_shrink_at = unverified_shrink_at;
        if full {
            if cache.front != page.front_id && !page.front_pruned {
                cache.clear_tail();
            }
            cache.front.clone_from(&page.front_id);
            cache.front_unverified = false;
            cache.full_progress = page.continuation;
            cache.verified = page.verified_mark;
            cache.backlog = cache.full_progress.is_some();
            if !cache.backlog {
                // While a call waits for its payer record, no page stores the
                // cursor, so a restart would read the call again.
                let cursor_stored = self.payer_waiting() == 0;
                cache
                    .schedule
                    .complete(now, page.swept_from_ms, cursor_stored);
                cache.completed_sweep_started_at_ms = completed_sweep_started_at_ms;
                // The same condition the page's own pending flag records.
                cache.sweep_unread =
                    page.consumed < page.high_water || !page.reached_sweep_high_water;
                cache.sweep_lost_rows = page.lost_rows;
                cache.last_sweep_start = page.swept_from_ms;
            }
        } else {
            cache.tail_behind = page.through_rowid < page.max_rowid;
            cache.advance_tail(page.start_rowid, page.through_rowid, page.tail_recent);
            cache.tail_replay_target = page.tail_replay_target;
            // The tail checked every pending message id even if the bounded
            // range did not reach its rowid. Only rows still open come back.
            cache.open.clear();
            if mode.is_full() {
                // The same goes for the sleeping calls.
                cache.sleeping.clear();
            }
        }
        for row in page.sleeping_rows {
            cache.sleeping.insert(
                row.message_id,
                TailPending {
                    rowid: row.rowid,
                    open: false,
                },
            );
        }
        drop_oldest(&mut cache.sleeping);
        for row in page.open_rows {
            cache.open.insert(
                row.message_id,
                TailPending {
                    rowid: row.rowid,
                    open: true,
                },
            );
        }
        // Rows the sweep saw change after listing them are looked up by the
        // next tail, like rows in flight.
        for row in page.recheck_rows {
            cache.open.entry(row.message_id).or_insert(TailPending {
                rowid: row.rowid,
                open: false,
            });
        }
        // Evicted pending rows are rediscovered by the next full pass, even
        // below its durable cursor. They can never pin that cursor forever.
        if drop_oldest(&mut cache.open) {
            cache.evicted_at = Some(now);
        }
        let mut outcome = outcome;
        outcome.multiplier_unread = match tail_runtime {
            None => {
                cache.backlog
                    || !page.reached_sweep_high_water
                    || !newest_read
                    || unresolved_in_sweep
            }
            Some(tail) => tail.pending,
        };
        if let Some(tail) = fallback_tail {
            outcome.add_read(&tail);
        }
        #[cfg(test)]
        {
            cache.last_vm_steps = outcome.cost.vm_steps;
        }
        Ok(outcome)
    }

    fn picture(&self, path: &Path, now: i64) -> Option<StorePicture> {
        self.home.runtime_key()?;
        StorePicture::take(path, now)
    }

    /// Count a start's sweep as done without reading, if the files are as the
    /// last complete one found them. What a sweep leaves in memory follows from
    /// that: nothing was in flight, and the stored mark is at the newest row.
    fn skip_unchanged_store(
        &self,
        cache: &mut Cache,
        signature: FileSignature,
        state: &SharedState,
        path: &Path,
        now: i64,
    ) -> Result<bool, SourceDrainError> {
        let Some(key) = self.home.runtime_key() else {
            return Ok(false);
        };
        let Some(UnchangedFront(front)) = store_picture::unchanged_front(state, key, path, now)?
        else {
            return Ok(false);
        };
        let Some(DurablePosition {
            mark: Some(mark),
            identity: DurableIdentity::Same,
            ..
        }) = self.home.read_position(state, signature, None)?
        else {
            return Ok(false);
        };
        DrainMode::Full.write(state, key, |_| {
            let mark: harness_drain::Mark = Box::new(move |tx| {
                let updated = tx
                    .execute(
                        "UPDATE source_runtime SET last_success_ms=?2,multiplier_covered_through_ms=?2
                         WHERE source_key=?1",
                        rusqlite::params![key, now],
                    )
                    .map_err(|error| format!("record an unchanged OpenCode 2 store: {error}"))?;
                if updated == 1 {
                    Ok(())
                } else {
                    Err("OpenCode 2 source runtime row disappeared".into())
                }
            });
            Ok(((), Some(mark)))
        })?;
        cache.marker_present = true;
        cache.signature = Some(signature);
        cache.front = front;
        cache.verified = Some(mark);
        cache.completed_sweep_started_at_ms = Some(now);
        cache.last_sweep_start = Some(now);
        cache.schedule.complete(now, None, true);
        Ok(true)
    }

    fn absent(&self, state: &SharedState, mode: DrainMode) -> Result<Outcome, SourceDrainError> {
        if let Some(key) = self.home.runtime_key() {
            mode.remove_runtime(state, key)?;
        }
        Ok(Outcome {
            absent: true,
            ..Outcome::default()
        })
    }
}

impl HarnessSource for OpenCodeV2Source {
    fn source_key(&self) -> &'static str {
        SOURCE_KEY
    }
    fn has_unread_history(&self) -> bool {
        self.cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .reads_on()
    }
    fn drain_fast(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<(), SourceDrainError> {
        let outcome = self.drain_in_lane(state, now, stop, DrainMode::Fast)?;
        #[cfg(all(test, target_os = "linux"))]
        super::fast_lane_measure::note_vm_steps(outcome.cost.vm_steps);
        let _ = outcome;
        Ok(())
    }
    fn drain_for_health(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        let outcome = self.drain(state, now, stop)?;
        tracing::debug!(target: "drain", recorded = outcome.recorded,
            skipped_legacy = outcome.skipped_legacy, skipped_recorded = outcome.skipped_recorded,
            skipped_imported = outcome.skipped_imported, skipped_copies = outcome.skipped_copies,
            absent = outcome.absent, full = outcome.full, vm_steps = outcome.cost.vm_steps,
            "OpenCode 2 drain");
        Ok(None)
    }
}

/// Bound a list of calls by dropping its lowest rowids. Returns whether any
/// was dropped.
fn drop_oldest(calls: &mut BTreeMap<String, TailPending>) -> bool {
    let Some(drop) = calls.len().checked_sub(OPEN_CAP).filter(|drop| *drop > 0) else {
        return false;
    };
    let mut rows: Vec<_> = std::mem::take(calls).into_iter().collect();
    rows.select_nth_unstable_by(drop, |(left, a), (right, b)| {
        (a.rowid, left).cmp(&(b.rowid, right))
    });
    calls.extend(rows.into_iter().skip(drop));
    true
}

fn read_error(error: OpenCodeReadError) -> SourceDrainError {
    match error {
        OpenCodeReadError::Stopped => SourceDrainError::Stopped,
        OpenCodeReadError::Failed(reason) => SourceDrainError::Failed(reason),
    }
}

/// Whether a tail's multiplier state differs from what the source's runtime
/// row holds. A row no drain has completed yet is never written by a tail.
fn tail_runtime_changed(state: &SharedState, key: &str, tail: TailRuntime) -> Result<bool, String> {
    use rusqlite::OptionalExtension;
    let stored = state.with_conn(|connection| {
        connection
            .query_row(
                "SELECT pending_unknown!=0,multiplier_covered_through_ms FROM source_runtime
                 WHERE source_key=?1 AND last_success_ms IS NOT NULL",
                [key],
                |row| Ok((row.get::<_, bool>(0)?, row.get::<_, Option<i64>>(1)?)),
            )
            .optional()
            .map_err(|error| format!("read OpenCode 2 runtime: {error}"))
    })?;
    Ok(stored.is_some_and(|(pending, covered)| {
        pending != tail.pending
            || match tail.covered {
                TailCoverage::Clear => covered.is_some(),
                TailCoverage::Keep => false,
                TailCoverage::Publish(cutoff) => covered != Some(cutoff),
            }
    }))
}

/// Record a tail's multiplier state in the user store's runtime row.
fn record_tail_runtime_in_tx(
    tx: &rusqlite::Transaction<'_>,
    key: &str,
    pending: bool,
    covered: TailCoverage,
) -> rusqlite::Result<usize> {
    let pending = i64::from(pending);
    match covered {
        TailCoverage::Clear => tx.execute(
            "UPDATE source_runtime SET pending_unknown=?2,multiplier_covered_through_ms=NULL
             WHERE source_key=?1 AND last_success_ms IS NOT NULL",
            rusqlite::params![key, pending],
        ),
        TailCoverage::Keep => tx.execute(
            "UPDATE source_runtime SET pending_unknown=?2
             WHERE source_key=?1 AND last_success_ms IS NOT NULL",
            rusqlite::params![key, pending],
        ),
        TailCoverage::Publish(cutoff) => tx.execute(
            "UPDATE source_runtime SET pending_unknown=?2,multiplier_covered_through_ms=?3
             WHERE source_key=?1 AND last_success_ms IS NOT NULL",
            rusqlite::params![key, pending, cutoff],
        ),
    }
}

/// Store the page's verified sweep mark beside the cursor it committed with.
fn record_sweep_mark_in_tx(
    tx: &rusqlite::Transaction<'_>,
    home: &CursorHome,
    mark: Option<&SweepMark<String>>,
) -> rusqlite::Result<usize> {
    let (rowid, id) = (
        mark.map(|mark| mark.rowid),
        mark.map(|mark| mark.message_id.as_str()),
    );
    match home {
        CursorHome::Runtime(key) => tx.execute(
            "UPDATE source_runtime SET sweep_mark_rowid=?2,sweep_mark_id=?3 WHERE source_key=?1",
            rusqlite::params![key, rowid, id],
        ),
        CursorHome::Declared {
            source_key,
            store,
            layout,
        } => tx.execute(
            "UPDATE declared_store_cursor SET sweep_mark_rowid=?4,sweep_mark_id=?5
             WHERE source_key=?1 AND store_path=?2 AND layout=?3",
            rusqlite::params![source_key, store, layout, rowid, id],
        ),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "the page and payer queue share the drain's transactional context"
)]
fn commit(
    state: &SharedState,
    home: &CursorHome,
    database: Option<&Path>,
    page: Option<&Page>,
    cursor: Option<PageCursor<'_>>,
    covered_through_ms: Option<i64>,
    tail: Option<TailRuntime>,
    record_read: bool,
    now: i64,
    stop: &AtomicBool,
    mode: DrainMode,
    options: ReadOptions<'_>,
    waiting: &mut WaitQueue,
) -> Result<Outcome, SourceDrainError> {
    let initial = Outcome {
        full: cursor.is_some(),
        cost: page.map(|page| page.cost).unwrap_or_default(),
        #[cfg(test)]
        below_cursor_cost: page.map(|page| page.below_cursor_cost).unwrap_or_default(),
        skipped_legacy: page.map(|page| page.skipped_legacy).unwrap_or_default(),
        skipped_imported: page.map(|page| page.skipped_imported).unwrap_or_default(),
        ..Outcome::default()
    };
    // A fast tail that records nothing still writes when it changes what the
    // multiplier gate reads, so the flag also clears once a tail catches up.
    let tail_changes_runtime = match (tail, home.runtime_key()) {
        (Some(tail), Some(key)) if !mode.is_full() => tail_runtime_changed(state, key, tail)?,
        _ => false,
    };
    if !tail_changes_runtime
        && !mode.has_work(
            waiting
                .len()
                .saturating_add(page.map_or(0, |page| page.messages.len())),
            page.map_or(0, |page| page.set_aside.len()),
        )
    {
        let mut initial = initial;
        initial.multiplier_covered_through_ms = tail.and_then(|tail| match tail.covered {
            TailCoverage::Publish(cutoff) if waiting.is_empty() => Some(cutoff),
            _ => None,
        });
        return Ok(initial);
    }
    let mut stopped = false;
    let result = mode.write(state, home.source_key(), |tx| {
        let mut outcome = initial;
        let mut evidence = page
            .into_iter()
            .flat_map(|page| &page.set_aside)
            .map(|row| SetAsideRecord {
                locator: format!("session_message:{}", row.id),
                reason: row.reason.clone(),
                spending_missing: true,
            })
            .collect::<Vec<_>>();
        let mut calls = Vec::new();
        for message in page.into_iter().flat_map(|page| &page.messages) {
            if stop.load(Ordering::Relaxed) {
                stopped = true;
                return Err("OpenCode 2 ingest stopped".into());
            }
            let id = event_id("opencode", None, &producer_ref(message))
                .map_err(|e| format!("derive OpenCode identity: {e:?}"))?;
            let already_recorded: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM usage_event WHERE event_id=?1)",
                    [&id],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())?;
            if already_recorded {
                outcome.skipped_recorded += 1;
                continue;
            }
            match map_message(message.clone()) {
                Ok(request) => {
                    calls.push(WaitingCall {
                        pi_location: None,
                        request: options.stamp(request),
                        completed_at_ms: message.completed_at_ms,
                        native_session: None,
                    });
                }
                Err(reason) => evidence.push(SetAsideRecord {
                    locator: format!("session_message:{}", message.id),
                    reason,
                    spending_missing: true,
                }),
            }
        }
        let resolution = resolve_payer_in_tx(
            tx,
            home,
            waiting,
            &calls,
            now,
            super::thalamus_payer_join::snapshot_wait_enabled(state),
            super::thalamus_payer_join::PayerReads::of(state),
        )?;
        outcome.skipped_recorded += resolution.already_recorded;
        let store = database.zip(page).map(|(database, page)| PageStore {
            database,
            sessions_created: &page.sessions_created,
        });
        let mut copies = OpenCodeCopies::new(home, store, &calls);
        for request in &resolution.ready {
            if stop.load(Ordering::Relaxed) {
                stopped = true;
                return Err("OpenCode 2 ingest stopped".into());
            }
            if copies.skip(tx, request)? {
                continue;
            }
            let result = state
                .record_read_event_in_tx(tx, request, now)
                .map_err(|e| format!("record OpenCode 2: {e:?}"))?;
            if result.disposition == RecordDisposition::Recorded {
                outcome.recorded += 1;
            }
        }
        outcome.skipped_copies = copies.skipped;
        if stop.load(Ordering::Relaxed) {
            stopped = true;
            return Err("OpenCode 2 ingest stopped".into());
        }
        let newly_seen =
            harness_drain::record_set_aside_in_tx(tx, home.source_key(), &evidence, now)?;
        let mut mark: Option<harness_drain::Mark> = None;
        if let Some(page) = page.filter(|_| record_read) {
            let cursor = cursor.as_ref().filter(|_| resolution.next.is_empty());
            if cursor.is_none() {
                mark = tail_mark(home, now);
            } else {
                home.record_read_in_tx(tx, cursor, now)
                    .map_err(|e| e.to_string())?;
                home.record_open_row_floor_in_tx(
                    tx,
                    page.open_row_floor,
                    page.open_row_floor_id.as_deref(),
                    covered_through_ms,
                )
                .map_err(|e| e.to_string())?;
                record_sweep_mark_in_tx(tx, home, page.verified_mark.as_ref())
                    .map_err(|e| e.to_string())?;
                outcome.multiplier_covered_through_ms = covered_through_ms;
            }
        }
        if let Some(tail) = tail {
            // A call held for its payer record is not in the ledger yet.
            let (pending, covered) = if resolution.next.is_empty() {
                (tail.pending, tail.covered)
            } else {
                (true, TailCoverage::Clear)
            };
            if let TailCoverage::Publish(cutoff) = covered {
                outcome.multiplier_covered_through_ms = Some(cutoff);
            }
            if let Some(key) = home.runtime_key() {
                let record = move |tx: &rusqlite::Transaction<'_>| {
                    record_tail_runtime_in_tx(tx, key, pending, covered)
                        .map(|_| ())
                        .map_err(|e| e.to_string())
                };
                mark = match mark {
                    Some(read) => Some(Box::new(move |tx| {
                        read(tx)?;
                        record(tx)
                    })),
                    None => {
                        record(tx)?;
                        None
                    }
                };
            }
        }
        Ok(((outcome, newly_seen, resolution), mark))
    });
    match result {
        Ok((outcome, newly_seen, resolution)) => {
            *waiting = resolution.next;
            thalamus_payer_join::warn_overflow(home.source_key(), resolution.overflowed);
            harness_drain::note_committed(
                state,
                home.source_key(),
                now,
                &newly_seen,
                outcome.recorded,
            );
            log_skipped(home.source_key(), outcome.skipped_copies);
            Ok(outcome)
        }
        Err(_) if stopped => Err(SourceDrainError::Stopped),
        Err(reason) => Err(SourceDrainError::Failed(reason)),
    }
}

/// The reference a call is recorded under: the message id, which for a
/// compaction also says what it is.
fn producer_ref(message: &OpenCodeMessage) -> Cow<'_, str> {
    if message.compaction {
        opencode_compaction::reference(&message.id).into()
    } else {
        message.id.as_str().into()
    }
}

fn map_message(message: OpenCodeMessage) -> Result<EventRecordRequest, String> {
    let producer_ref = producer_ref(&message).into_owned();
    let measurements = [
        ("input", "usage.input", message.tokens.input),
        ("output", "usage.output", message.tokens.output),
        ("cache_read", "usage.cacheRead", message.tokens.cache_read),
        (
            "cache_write",
            "usage.cacheWrite",
            message.tokens.cache_write,
        ),
        // OpenCode output already excludes reasoning; never subtract it again.
        ("reasoning", "usage.reasoning", message.tokens.reasoning),
    ]
    .into_iter()
    .filter_map(|(role, source, quantity)| quantity.map(|q| (role, source, q)))
    .map(|(role, source, q)| harness_drain::measurement(role, source, Some(q)))
    .collect::<Result<Vec<_>, _>>()?;
    Ok(EventRecordRequest {
        producer: "opencode".into(),
        producer_lineage: None,
        producer_ref,
        prior_event_ref: None,
        harness: None,
        project_root: message.project_root,
        session: Some(message.session_id),
        run_ref: None,
        flow_ref: None,
        runner: None,
        // A compaction names no agent. OpenCode 1 runs its own under an agent
        // named `compaction`, so both appear under one name in the reports.
        work_class: if message.compaction {
            Some(opencode_compaction::WORK_CLASS.into())
        } else {
            message.agent
        },
        occurred_at_ms: Some(message.occurred_at_ms),
        emitted_at_ms: None,
        terminal_status: None,
        attempt_ordinal: None,
        vendor_request_id: None,
        provider: message
            .provider_id
            .map(astrocyte_core::opencode_provider::vendor),
        model: message.model_id,
        account_ref: None,
        auth_selection: None,
        resolved_credential: None,
        budget_request_id: None,
        owner: None,
        charge_basis_mapping_version: None,
        charge_basis_overrides: None,
        charge_basis: ChargeBasis::Unknown,
        measurements,
        // A compaction is not a step of the chat, so there is no step to describe.
        step_detail: if message.compaction {
            StepDetail::default()
        } else {
            StepDetail {
                finish: message.finish,
                context_limit: None,
                message_id: Some(message.id),
                ..Default::default()
            }
        },
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::state::test_state;
    use astrocyte_readers::sessions::opencode_v2::QUIET_WINDOW;
    use rusqlite::{params, Connection};
    use serde_json::{json, Value};
    use tempfile::TempDir;

    static STOP: AtomicBool = AtomicBool::new(false);

    fn database() -> (TempDir, PathBuf, Connection) {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE session_v2(id TEXT PRIMARY KEY,directory TEXT,path TEXT);
            INSERT INTO session_v2 VALUES ('session','/work/subdir','/work');
            CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                type TEXT NOT NULL,seq INTEGER NOT NULL,time_created INTEGER NOT NULL,
                time_updated INTEGER NOT NULL,data TEXT NOT NULL);
            CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                time_created INTEGER NOT NULL,time_updated INTEGER NOT NULL,data TEXT NOT NULL);",
        )
        .unwrap();
        (temp, path, conn)
    }

    fn payload(created: i64, completed: bool) -> Value {
        let mut value = json!({
            "id":"ignored-embedded-id", "type":"assistant", "agent":"\u{200b}build",
            "model":{"providerID":"anthropic","id":"claude-sonnet-4","variant":"default"},
            "time":{"created":created}, "finish":"stop",
            "tokens":{"input":3,"output":13,"reasoning":17,"cache":{"read":5,"write":7}}
        });
        if completed {
            value["time"]["completed"] = json!(created + 1);
        }
        value
    }

    fn insert(conn: &Connection, id: &str, updated: i64, data: &Value) {
        conn.execute(
            "INSERT INTO session_message VALUES (?1,'session','assistant',
            (SELECT COALESCE(MAX(seq),0)+1 FROM session_message),?2,?2,?3)",
            params![id, updated, data.to_string()],
        )
        .unwrap();
    }

    fn count(state: &SharedState, table: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    fn quantity(state: &SharedState, role: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT SUM(quantity_units) FROM measurement WHERE role=?1",
                    [role],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    fn snapshot(state: &SharedState) -> Vec<Vec<rusqlite::types::Value>> {
        state
            .with_conn(|conn| {
                let mut result = Vec::new();
                for table in ["usage_event", "measurement", "step_detail"] {
                    let mut stmt = conn
                        .prepare(&format!("SELECT * FROM {table} ORDER BY 1,2"))
                        .unwrap();
                    let columns = stmt.column_count();
                    let rows = stmt
                        .query_map([], |row| {
                            (0..columns)
                                .map(|i| row.get(i))
                                .collect::<rusqlite::Result<Vec<_>>>()
                        })
                        .unwrap();
                    result.extend(rows.map(Result::unwrap));
                }
                Ok(result)
            })
            .unwrap()
    }

    fn runtime(state: &SharedState) -> (String, i64, i64) {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT lineage,consumed_ordinal,high_water_ordinal
            FROM source_runtime WHERE source_key='opencode-v2'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    fn stored_floor(state: &SharedState) -> Option<i64> {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT open_row_floor FROM source_runtime WHERE source_key='opencode-v2'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap()
    }

    /// An OpenCode 2 fork creates its session first, then copies each completed
    /// message with its old times and data under a new id. `created` is the
    /// two sessions' created times.
    fn fork_database(created: [Option<i64>; 2]) -> (TempDir, PathBuf, Connection) {
        let (temp, path, conn) = database();
        conn.execute_batch("ALTER TABLE session_v2 ADD COLUMN time_created INTEGER;")
            .unwrap();
        for (id, created) in ["original", "forked"].into_iter().zip(created) {
            conn.execute(
                "INSERT INTO session_v2 VALUES (?1,'/work','/work',?2)",
                params![id, created],
            )
            .unwrap();
        }
        (temp, path, conn)
    }

    fn insert_in_session(conn: &Connection, id: &str, session: &str, created: i64) {
        conn.execute(
            "INSERT INTO session_message VALUES (?1,?2,'assistant',?3,?3,?4,?5)",
            params![
                id,
                session,
                created,
                created + 1,
                payload(created, true).to_string()
            ],
        )
        .unwrap();
    }

    #[test]
    fn a_forked_opencode_2_session_counts_each_call_once() {
        for order in [["original", "forked"], ["forked", "original"]] {
            let (_temp, path, conn) = fork_database([Some(500), Some(5_000)]);
            let state = test_state();
            let source = OpenCodeV2Source::at(&path);
            let mut skipped = 0;
            for (tick, session) in (10_000..).zip(order) {
                for created in [1_000, 2_000] {
                    insert_in_session(&conn, &format!("{session}_{created}"), session, created);
                }
                skipped += source.drain(&state, tick, &STOP).unwrap().skipped_copies;
            }
            assert_eq!(skipped, 2, "{order:?}");
            let rows =
                ["usage_event", "step_detail", "step_message"].map(|table| count(&state, table));
            assert_eq!(rows, [2, 2, 2], "{order:?}");
            assert_eq!(quantity(&state, "output"), 26, "{order:?}");

            // A restart reads the store again and changes nothing.
            let before = snapshot(&state);
            assert_eq!(
                drain_full_sweep(&OpenCodeV2Source::at(&path), &state, 20_000).recorded,
                0
            );
            assert_eq!(snapshot(&state), before);
        }
    }

    /// The page brings the fork's created time, so the copies are recognised
    /// although OpenCode deletes the fork before they are recorded, and the
    /// store is not opened while the ledger is locked.
    #[test]
    fn opencode_2_copies_are_skipped_when_the_fork_is_deleted_after_the_read() {
        use super::super::forked_copies::test_seam;
        for one_page in [true, false] {
            let (_temp, path, conn) = fork_database([Some(500), Some(5_000)]);
            let state = test_state();
            let source = OpenCodeV2Source::at(&path);
            let insert_both = |session: &str| {
                for created in [1_000, 2_000] {
                    insert_in_session(&conn, &format!("{session}_{created}"), session, created);
                }
            };
            insert_both("original");
            if !one_page {
                source.drain(&state, 10_000, &STOP).unwrap();
            }
            insert_both("forked");
            test_seam::take_lookups();
            test_seam::after_next_page_read(move || {
                conn.execute_batch(
                    "DELETE FROM session_message WHERE session_id='forked';
                     DELETE FROM session_v2 WHERE id='forked';",
                )
                .unwrap();
                read_io::reset_counts();
            });
            let outcome = source.drain(&state, 10_001, &STOP).unwrap();
            let rows =
                ["usage_event", "step_detail", "step_message"].map(|table| count(&state, table));
            assert_eq!(rows, [2, 2, 2], "one page: {one_page}");
            assert_eq!(quantity(&state, "output"), 26);
            assert_eq!(outcome.skipped_copies, 2);
            assert_eq!(test_seam::take_lookups(), 0);
            assert_eq!(read_io::counts().connection_opens, 0);
            if one_page {
                assert_eq!(runtime(&state), ("original_1000".into(), 2_001, 2_001));
            }
        }
    }

    /// Neither session is younger than its call, or neither has a known created
    /// time, so nothing proves a copy.
    #[test]
    fn identical_opencode_2_calls_without_a_younger_session_are_both_counted() {
        for created in [[Some(999), Some(1_000)], [None, None]] {
            let (_temp, path, conn) = fork_database(created);
            insert_in_session(&conn, "left", "original", 1_000);
            insert_in_session(&conn, "right", "forked", 1_000);
            let state = test_state();
            let outcome = OpenCodeV2Source::at(&path)
                .drain(&state, 10_000, &STOP)
                .unwrap();
            assert_eq!((outcome.recorded, outcome.skipped_copies), (2, 0));
            assert_eq!(quantity(&state, "output"), 26);
        }
    }

    /// A session forked after the store moved to OpenCode 2 can copy a call the
    /// OpenCode 1 reader recorded. Both readers share one producer.
    #[test]
    fn an_opencode_2_fork_of_a_migrated_call_is_skipped() {
        let (_temp, path, conn) = fork_database([Some(500), Some(5_000)]);
        let mut data = payload(1_000, true);
        data["role"] = json!("assistant");
        data["modelID"] = json!("claude-sonnet-4");
        data["providerID"] = json!("anthropic");
        conn.execute(
            "INSERT INTO message VALUES ('v1-call','original',1000,1001,?1)",
            [data.to_string()],
        )
        .unwrap();
        let state = test_state();
        let v1 = super::super::opencode_source::OpenCodeSource::at(&path)
            .drain(&state, 10_000, &STOP)
            .unwrap();
        assert_eq!(v1.rows_recorded, 1);
        insert_in_session(&conn, "copy", "forked", 1_000);
        let v2 = OpenCodeV2Source::at(&path)
            .drain(&state, 10_001, &STOP)
            .unwrap();
        assert_eq!((v2.recorded, v2.skipped_copies), (0, 1));
        assert_eq!(count(&state, "usage_event"), 1);
    }

    #[test]
    fn v2_restart_during_paginated_full_sweep_records_call_completed_behind_cursor() {
        restart_records_completion_behind_cursor(false);
    }

    #[test]
    fn v2_restart_without_persisted_floor_records_completion_behind_cursor() {
        restart_records_completion_behind_cursor(true);
    }

    #[test]
    fn v2_repro_records_completion_after_cold_compaction_below_saved_floor() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 10, &payload(10, true));
        conn.execute_batch(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<5000)
             INSERT INTO session_message
             SELECT 'user-'||x,'session','user',x+1,30,30,'{}' FROM n",
        )
        .unwrap();
        insert(&conn, "compacted-call", 60, &payload(60, false));
        insert(&conn, "latest", 200, &payload(200, true));

        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(drain_full_sweep(&source, &state, 300).recorded, 2);
        let saved = runtime(&state);
        assert_eq!((saved.1, saved.2), (200, 200));
        assert_eq!(stored_floor(&state), Some(5002));
        drop(source);

        let old_len = std::fs::metadata(&path).unwrap().len();
        conn.execute_batch(
            "DELETE FROM session_message WHERE type='user';
             UPDATE session_message SET rowid=2,time_updated=80,
                data=json_set(data,'$.time.completed',80) WHERE id='compacted-call';
             UPDATE session_message SET rowid=3 WHERE id='latest';
             VACUUM;",
        )
        .unwrap();
        assert!(std::fs::metadata(&path).unwrap().len() < old_len);
        assert_eq!(
            conn.query_row("SELECT MAX(rowid) FROM session_message", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            3
        );

        let restarted = OpenCodeV2Source::at(&path);
        drain_full_sweep(&restarted, &state, 400);
        assert_eq!(runtime(&state), saved);
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='compacted-call'"),
            1,
            "first cold sweep after compacting max rowid to 3; new floor={:?}",
            stored_floor(&state)
        );
    }

    #[test]
    fn v2_cold_start_replays_a_floor_reused_by_a_different_message() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 10, &payload(10, true));
        insert(&conn, "role-change", 60, &payload(60, false));
        conn.execute("UPDATE session_message SET type='user' WHERE rowid=2", [])
            .unwrap();
        insert(&conn, "latest", 200, &payload(200, true));
        let state = test_state();
        assert_eq!(
            drain_full_sweep(&OpenCodeV2Source::at(&path), &state, 300).recorded,
            2
        );
        assert_eq!(stored_floor(&state), Some(3));
        conn.execute_batch(
            "UPDATE session_message SET rowid=4 WHERE id='latest';
             UPDATE session_message SET rowid=3,type='assistant',time_updated=80,
               data=json_set(data,'$.time.completed',80) WHERE rowid=2;
             UPDATE session_message SET rowid=2 WHERE id='latest';",
        )
        .unwrap();

        let source = OpenCodeV2Source::at(&path);
        assert_eq!(drain_full_sweep(&source, &state, 400).recorded, 1);
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='role-change'"),
            1
        );
        assert_eq!((runtime(&state).1, stored_floor(&state)), (200, Some(3)));
    }

    #[test]
    fn v2_sweep_recovers_a_floor_row_renumbered_mid_sweep() {
        for move_floor in [false, true] {
            let (_temp, path, conn) = database();
            insert(&conn, "front", 10, &payload(10, true));
            conn.execute_batch(
                "WITH RECURSIVE n(i) AS (SELECT 3 UNION ALL SELECT i+1 FROM n WHERE i<20051)
                 INSERT INTO session_message
                     (rowid,id,session_id,type,seq,time_created,time_updated,data)
                 SELECT i,'history-'||i,'session','user',i,200,200,'{}' FROM n WHERE i<>50;",
            )
            .unwrap();
            conn.execute(
                "INSERT INTO session_message
                     (rowid,id,session_id,type,seq,time_created,time_updated,data)
                 VALUES (50,'floor-call','session','assistant',50,60,60,?1)",
                [payload(60, false).to_string()],
            )
            .unwrap();
            let state = test_state();
            let source = OpenCodeV2Source::at(&path);
            drain_full_sweep(&source, &state, 300);
            assert_eq!(stored_floor(&state), Some(50));
            assert_eq!(runtime(&state).1, 200);

            source.require_full_pass();
            opencode_v2::set_sweep_limits_for_tests(Some((256, 1_000)));
            let first = source.drain(&state, 400, &STOP).unwrap();
            opencode_v2::set_sweep_limits_for_tests(None);
            assert!(first.full && !source.full_pass_reached_high_water());
            assert_eq!(stored_floor(&state), Some(50));

            let old_len = std::fs::metadata(&path).unwrap().len();
            conn.execute(
                "UPDATE session_message SET rowid=?1,data=json_set(data,'$.time.completed',401)
                 WHERE id='floor-call'",
                [if move_floor { 2 } else { 50 }],
            )
            .unwrap();
            assert_eq!(std::fs::metadata(&path).unwrap().len(), old_len);
            drain_full_sweep(&source, &state, 402);
            source.require_full_pass();
            drain_full_sweep(&source, &state, 500);
            assert_eq!(
                count(
                    &state,
                    "usage_event WHERE producer_ref='floor-call' AND occurred_at_ms=60"
                ),
                1,
                "move floor: {move_floor}; saved floor after two sweeps: {:?}",
                stored_floor(&state)
            );
        }
    }

    #[test]
    fn v2_sweep_keeps_its_place_when_an_anchored_session_is_deleted() {
        let (_temp, path, conn) = database();
        insert(&conn, "already-recorded", 10, &payload(10, true));
        conn.execute_batch(
            "WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i+1 FROM n WHERE i<20051)
             INSERT INTO session_message
                 (rowid,id,session_id,type,seq,time_created,time_updated,data)
             SELECT i,'history-'||i,CASE WHEN i=20051 THEN 'gone' ELSE 'session' END,
                    'user',i,200,200,'{}' FROM n WHERE i NOT IN (50,100);",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_message
                 (rowid,id,session_id,type,seq,time_created,time_updated,data)
             VALUES (50,'old-open','gone','assistant',50,60,60,?1),
                    (100,'next-open','session','assistant',100,60,60,?1)",
            [payload(60, false).to_string()],
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(drain_full_sweep(&source, &state, 300).recorded, 1);
        assert_eq!(stored_floor(&state), Some(50));
        assert_eq!(source.sweep_probe().verified, Some(20_051));
        let cursor = runtime(&state);

        source.require_full_pass();
        opencode_v2::set_sweep_limits_for_tests(Some((256, 1_000)));
        let first = source.drain(&state, 400, &STOP).unwrap();
        opencode_v2::set_sweep_limits_for_tests(None);
        assert!(first.full && !source.full_pass_reached_high_water());

        conn.execute("DELETE FROM session_message WHERE session_id='gone'", [])
            .unwrap();
        conn.execute(
            "INSERT INTO session_message VALUES ('new-user','session','user',20052,200,200,'{}')",
            [],
        )
        .unwrap();
        assert_eq!(conn.last_insert_rowid(), 20_051);

        let rest = drain_full_sweep(&source, &state, 402);
        assert_eq!(rest.recorded, 0);
        assert_eq!(rest.skipped_recorded, 0, "deletion must not replay history");
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(stored_floor(&state), Some(100));
        assert_eq!(runtime(&state), cursor);
    }

    fn restart_records_completion_behind_cursor(clear_floor: bool) {
        let (_temp, path, conn) = database();
        insert(&conn, "early", 60, &payload(60, false));
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO session_message
             SELECT 'user-'||x,'session','user',x+1,100,100,'{}' FROM n
             UNION ALL SELECT 'last','session','user',?1+2,200,200,'{}'",
            [i64::try_from(2 * PAGE_LIMIT).unwrap()],
        )
        .unwrap();

        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        let first = source.drain(&state, 300, &STOP).unwrap();
        assert!(first.full);
        assert_eq!(first.recorded, 0);
        assert!(!source.full_pass_reached_high_water());
        assert_eq!(source.cache.lock().unwrap().open["early"].rowid, 1);
        assert_eq!(stored_floor(&state), Some(1));
        let saved = runtime(&state);
        assert_eq!(saved.2, 200);
        if clear_floor {
            state
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE source_runtime SET open_row_floor=NULL WHERE source_key='opencode-v2'",
                        [],
                    )
                    .map_err(|e| e.to_string())
                })
                .unwrap();
        }
        assert_eq!(
            conn.execute(
                "UPDATE session_message SET time_updated=80,
                 data=json_set(data,'$.time.completed',80) WHERE id='early'",
                [],
            )
            .unwrap(),
            1
        );
        drop(source);

        let restarted = OpenCodeV2Source::at(&path);
        let mut recorded = 0;
        for now in 400..404 {
            let outcome = restarted.drain(&state, now, &STOP).unwrap();
            assert!(outcome.full);
            recorded += outcome.recorded;
            if restarted.full_pass_reached_high_water() {
                break;
            }
        }
        assert!(restarted.full_pass_reached_high_water());
        let tail = restarted.drain(&state, 404, &STOP).unwrap();
        assert!(!tail.full);
        recorded += tail.recorded;

        assert_eq!(
            (recorded, count(&state, "usage_event")),
            (1, 1),
            "expected one record for the completed call after restart; saved cursor={saved:?}"
        );
        assert_eq!(quantity(&state, "output"), 13);
        assert!(stored_floor(&state).is_some_and(|floor| floor > 1));
    }

    fn drain_full_sweep(source: &OpenCodeV2Source, state: &SharedState, now: i64) -> Outcome {
        let mut total = Outcome::default();
        for _ in 0..256 {
            let page = source.drain(state, now, &STOP).unwrap();
            assert!(page.full);
            total.recorded += page.recorded;
            total.skipped_recorded += page.skipped_recorded;
            total.cost.add_assign_saturating(&page.cost);
            total
                .below_cursor_cost
                .add_assign_saturating(&page.below_cursor_cost);
            if source.full_pass_reached_high_water() {
                return total;
            }
        }
        panic!("full sweep did not finish");
    }

    pub(crate) fn consumed_sweep_fixture(
        state: &SharedState,
        user_rows: i64,
        day_end: i64,
    ) -> (TempDir, OpenCodeV2Source) {
        let (temp, path, conn) = database();
        let first = day_end - 2_000;
        let last = day_end - 1_000;
        insert(&conn, "consumed-first", first, &payload(first, true));
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO session_message
             SELECT 'sweep-user-'||x,'session','user',x+1,?2,?2,'{}' FROM n",
            params![user_rows, first],
        )
        .unwrap();
        insert(&conn, "consumed-last", last, &payload(last, true));
        let source = OpenCodeV2Source::at(path);
        let mut recorded = 0;
        for _ in 0..2_048 {
            recorded += source
                .drain(state, day_end + 60_000, &STOP)
                .unwrap()
                .recorded;
            if source.full_pass_reached_high_water() {
                break;
            }
        }
        assert!(source.full_pass_reached_high_water());
        assert_eq!(recorded, 2);
        (temp, source)
    }

    #[test]
    fn v2_maintenance_sweep_drains_do_not_grow_with_consumed_history() {
        for user_rows in [100_000, 200_000] {
            consumed_sweep_steps(user_rows, |_| false, 10);
        }
    }

    #[test]
    fn v2_maintenance_sweep_after_one_append_stays_bounded() {
        for user_rows in [100_000, 200_000] {
            consumed_sweep_steps(user_rows, |minute| minute == 0, 10);
        }
    }

    #[test]
    fn v2_maintenance_sweep_with_append_each_drain_stays_bounded() {
        for user_rows in [100_000, 200_000] {
            consumed_sweep_steps(user_rows, |_| true, 10);
        }
    }

    /// Drain once a minute from `start` until the sweep in progress reaches
    /// its high water. Returns the drains and how many left `pending_unknown`.
    fn finish_sweep(
        source: &OpenCodeV2Source,
        state: &SharedState,
        start: i64,
        limit: i64,
    ) -> (i64, i64) {
        let mut pending = 0;
        for drain in 0..limit {
            let tick = start + drain * 60_000;
            let page = source.drain(state, tick, &STOP).unwrap();
            assert!(page.full);
            pending += i64::from(
                state
                    .with_conn(|conn| {
                        conn.query_row(
                            "SELECT pending_unknown FROM source_runtime WHERE source_key=?1",
                            [SOURCE_KEY],
                            |row| row.get::<_, bool>(0),
                        )
                        .map_err(|error| error.to_string())
                    })
                    .unwrap(),
            );
            if source.full_pass_reached_high_water() {
                return (drain + 1, pending);
            }
        }
        panic!("the sweep did not finish within {limit} drains ({pending} pending)");
    }

    #[test]
    fn v2_maintenance_sweep_stays_batched_after_in_place_completion_during_sweep() {
        for user_rows in [100_000, 200_000] {
            let state = test_state();
            let day_end = FULL_INTERVAL;
            let (store, source) = consumed_sweep_fixture(&state, user_rows, day_end);
            let writer = Connection::open(store.path().join("opencode.db")).unwrap();
            // OpenCode writes an assistant row when a call starts and updates
            // the same row when it ends.
            let started = day_end + 120_000;
            insert(&writer, "in-flight", started, &payload(started, false));
            // Force a yield between listing the current keys and reading
            // the new call, independently of how fast metadata is listed.
            set_page_limits_for_tests(Some((1, TAIL_SEED_ROWS)));
            let sweep_start = day_end + FULL_INTERVAL + 60_000;
            let first = source.drain(&state, sweep_start, &STOP).unwrap();
            assert!(first.full && !source.full_pass_reached_high_water());

            // After the current keys are listed and before catch-up, the call
            // ends with an update time above the sweep's high water, and one
            // more row arrives.
            let finished = sweep_start + 1;
            assert_eq!(
                writer
                    .execute(
                        "UPDATE session_message SET time_updated=?1,
                         data=json_set(data,'$.time.completed',?1) WHERE id='in-flight'",
                        [finished],
                    )
                    .unwrap(),
                1
            );
            insert(&writer, "after-finish", finished, &payload(finished, true));
            let (during, _) = finish_sweep(&source, &state, sweep_start + 60_000, 10);

            let next_start = sweep_start + 2 * FULL_INTERVAL;
            let (drains, pending) = finish_sweep(&source, &state, next_start, 10);
            set_page_limits_for_tests(None);
            eprintln!(
                "{user_rows} user rows: the sweep with the completion took {} drains, \
                 the next {drains} ({pending} pending)",
                during + 1
            );
            assert_eq!(
                count(
                    &state,
                    "usage_event WHERE producer_ref IN ('in-flight','after-finish')"
                ),
                2
            );
            assert_eq!(count(&state, "usage_event"), 4);
        }
    }

    #[test]
    fn v2_first_sweep_completes_after_the_oldest_session_is_removed() {
        let run = |remove_oldest| {
            let state = test_state();
            let day_end = FULL_INTERVAL;
            let (store, _) = consumed_sweep_fixture(&state, 100_000, day_end);
            let path = store.path().join("opencode.db");
            let writer = Connection::open(&path).unwrap();
            writer
                .execute_batch(
                    "INSERT INTO session_v2 VALUES ('oldest','/old','/old');
                     UPDATE session_message SET session_id='oldest' WHERE rowid=1;",
                )
                .unwrap();
            state
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE source_runtime SET sweep_mark_rowid=NULL, sweep_mark_id=NULL,
                            open_row_floor=2, open_row_floor_id='sweep-user-1' WHERE source_key=?1",
                        [SOURCE_KEY],
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap();
            let source = OpenCodeV2Source::at(path);
            let saved = runtime(&state).1;
            let start = day_end + 120_000;
            for tick in 0..3 {
                assert!(source.drain(&state, start + tick, &STOP).unwrap().full);
                assert!(!source.full_pass_reached_high_water());
            }
            assert_eq!(runtime(&state).1, saved);
            if remove_oldest {
                writer
                    .execute_batch(
                        "DELETE FROM session_message WHERE session_id='oldest';
                         DELETE FROM session_v2 WHERE id='oldest';",
                    )
                    .unwrap();
            }
            assert!(source.drain(&state, start + 3, &STOP).unwrap().full);
            assert_eq!(
                runtime(&state).1,
                saved,
                "deletion must not rewind the cursor"
            );
            if remove_oldest {
                assert_eq!(runtime(&state).0, "sweep-user-1");
            }
            let (remaining, _) = finish_sweep(&source, &state, start + 60_000, 40);
            assert_eq!(source.sweep_probe().verified, Some(100_002));
            assert_eq!(count(&state, "usage_event"), 2);
            remaining + 4
        };
        let baseline = run(false);
        assert!(run(true) <= baseline + 1);
    }

    #[test]
    fn v2_restored_copy_with_missing_anchors_resets_the_cursor_in_place() {
        use std::io::Write;

        let (_temp, path, writer) = database();
        insert(&writer, "front", 100, &payload(100, true));
        insert(&writer, "anchor", 200, &payload(200, true));
        let state = test_state();
        drain_full_sweep(&OpenCodeV2Source::at(&path), &state, 300);
        assert_eq!(runtime(&state), ("front".into(), 200, 200));

        let (_copy, copy_path, copy_writer) = database();
        insert(&copy_writer, "restored", 50, &payload(50, true));
        drop(copy_writer);
        drop(writer);
        let identity = |path: &std::path::Path| {
            let file = std::fs::File::open(path).unwrap();
            FileSignature::capture(&file, &file.metadata().unwrap()).identity_key()
        };
        let before = identity(&path);
        assert!(before.is_some());
        // Rewrite the file contents without changing its identity.
        std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap()
            .write_all(&std::fs::read(copy_path).unwrap())
            .unwrap();
        assert_eq!(identity(&path), before);

        drain_full_sweep(&OpenCodeV2Source::at(path), &state, 400);
        assert_eq!(runtime(&state), ("restored".into(), 50, 50));
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='restored'"),
            1
        );
    }

    #[test]
    fn v2_first_sweep_after_restart_with_floor_below_max_is_bounded() {
        for user_rows in [100_000, 200_000] {
            let state = test_state();
            let day_end = FULL_INTERVAL;
            let (store, source) = consumed_sweep_fixture(&state, user_rows, day_end);
            drop(source);
            let path = store.path().join("opencode.db");
            let writer = Connection::open(&path).unwrap();
            // As in a store upgraded from before floors kept their message id:
            // the saved floor resolves but has no id.
            state
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE source_runtime SET open_row_floor_id=NULL WHERE source_key=?1",
                        [SOURCE_KEY],
                    )
                    .map_err(|e| e.to_string())
                })
                .unwrap();
            let at = day_end + 120_000;
            insert(&writer, "while-stopped", at, &payload(at, true));
            assert!(stored_floor(&state).is_some_and(|floor| floor < writer.last_insert_rowid()));

            let restarted = OpenCodeV2Source::at(&path);
            let (drains, pending) = finish_sweep(&restarted, &state, day_end + 180_000, 10);
            eprintln!(
                "{user_rows} user rows: the first sweep after a restart took {drains} drains \
                 ({pending} pending)"
            );
            assert_eq!(count(&state, "usage_event"), 3);
        }
    }

    #[test]
    #[ignore = "synthetic million-row maintenance measurement, run explicitly"]
    fn v2_maintenance_sweep_million_row_measurement() {
        consumed_sweep_steps(1_000_000, |_| false, 5);
        consumed_sweep_steps(1_000_000, |_| true, 10);
    }

    #[test]
    #[ignore = "synthetic maintenance measurement with in-place completions, run explicitly"]
    fn v2_sweep_measurement_with_in_place_completion_each_sweep() {
        for user_rows in [100_000, 200_000, 1_000_000] {
            let state = test_state();
            let day_end = FULL_INTERVAL;
            let (store, source) = consumed_sweep_fixture(&state, user_rows, day_end);
            let path = store.path().join("opencode.db");
            let writer = Connection::open(&path).unwrap();
            let mut source = source;
            let mut appended = 0;
            let mut minute = 0;
            // Three sweeps on the running source, then one on a new source
            // object over the same store and ledger, as after a restart.
            for sweep in 0..4 {
                if sweep == 3 {
                    source = OpenCodeV2Source::at(&path);
                }
                // Sweeps an hour apart, as scheduled; a new source object
                // starts with one anyway.
                source.require_full_pass();
                let start = day_end + (sweep + 1) * FULL_INTERVAL + minute * 60_000;
                let call = format!("in-flight-{sweep}");
                insert(
                    &writer,
                    &call,
                    start - 30_000,
                    &payload(start - 30_000, false),
                );
                let mut steps = Vec::new();
                let mut fast_steps = Vec::new();
                for drain in 0..40 {
                    let tick = start + drain * 60_000;
                    minute += 1;
                    let at = tick - 2;
                    insert(&writer, &format!("append-{minute}"), at, &payload(at, true));
                    appended += 1;
                    if sweep < 3 || drain > 0 {
                        let fast = source
                            .drain_in_lane(&state, tick, &STOP, DrainMode::Fast)
                            .unwrap();
                        fast_steps.push(fast.cost.vm_steps);
                    }
                    let page = source.drain(&state, tick, &STOP).unwrap();
                    assert!(page.full);
                    assert!(
                        page.cost.vm_steps < 3_200_000,
                        "bounded drain: {:?}",
                        page.cost
                    );
                    steps.push(page.cost.vm_steps);
                    if drain == 0 {
                        // The call ends after the sweep listed it.
                        writer
                            .execute(
                                "UPDATE session_message SET time_updated=?1,
                                 data=json_set(data,'$.time.completed',?1) WHERE id=?2",
                                params![tick + 1, call],
                            )
                            .unwrap();
                    }
                    if source.full_pass_reached_high_water() {
                        break;
                    }
                }
                assert!(source.full_pass_reached_high_water());
                eprintln!(
                    "{user_rows} user rows, sweep {sweep}{}: {} drains, maintenance SQLite \
                     steps {steps:?}, fast-lane SQLite steps {fast_steps:?}",
                    if sweep == 3 { " (after a restart)" } else { "" },
                    steps.len()
                );
                if user_rows <= 200_000 {
                    assert!(steps.len() <= 10, "{user_rows} user rows, sweep {sweep}");
                }
            }
            let tick = day_end + 5 * FULL_INTERVAL + minute * 60_000;
            source
                .drain_in_lane(&state, tick, &STOP, DrainMode::Fast)
                .unwrap();
            assert_eq!(count(&state, "usage_event"), 2 + appended + 4);
        }
    }

    fn consumed_sweep_steps(user_rows: i64, append: impl Fn(i64) -> bool, drain_limit: i64) {
        let state = test_state();
        let day_end = FULL_INTERVAL;
        let (store, source) = consumed_sweep_fixture(&state, user_rows, day_end);
        let writer = Connection::open(store.path().join("opencode.db")).unwrap();
        let mut steps = Vec::new();
        let mut fast_steps = Vec::new();
        let mut pending_drains = 0;
        let mut appended = 0;
        for minute in 0..drain_limit {
            let tick = day_end + FULL_INTERVAL + (minute + 1) * 60_000;
            let append_call = append(minute);
            if append_call {
                let at = tick - 2;
                insert(
                    &writer,
                    &format!("sweep-append-{minute}"),
                    at,
                    &payload(at, true),
                );
                let fast = source
                    .drain_in_lane(&state, tick, &STOP, DrainMode::Fast)
                    .unwrap();
                assert_eq!(fast.recorded, 1);
                fast_steps.push(fast.cost.vm_steps);
                appended += 1;
            }
            let page = source.drain(&state, tick, &STOP).unwrap();
            assert!(page.full);
            assert_eq!(page.recorded, 0);
            assert!(
                page.cost.vm_steps < 3_200_000,
                "bounded maintenance drain: {:?}",
                page.cost
            );
            steps.push(page.cost.vm_steps);
            let pending = state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT pending_unknown FROM source_runtime WHERE source_key=?1",
                        [SOURCE_KEY],
                        |row| row.get::<_, bool>(0),
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap();
            pending_drains += usize::from(pending);
            if source.full_pass_reached_high_water() {
                assert_eq!(
                    page.multiplier_covered_through_ms,
                    Some(day_end + FULL_INTERVAL + 60_000),
                    "the completed snapshot and the fast tail together reach the store's high water"
                );
                break;
            }
        }
        eprintln!(
            "{user_rows} user rows, {appended} appends: {} drains, {pending_drains} pending, SQLite steps {steps:?}",
            steps.len()
        );
        if !fast_steps.is_empty() {
            eprintln!("fast lane SQLite steps {fast_steps:?}");
        }
        assert!(
            source.full_pass_reached_high_water(),
            "{user_rows} user rows: maintenance sweep did not finish within {drain_limit} drains"
        );
        assert_eq!(count(&state, "usage_event"), 2 + appended);
        if appended == 0 {
            assert_eq!(pending_drains, steps.len() - 1);
        }
    }

    fn restarted_full_pass_cost(history: i64) -> Outcome {
        let (_temp, path, conn) = database();
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO session_message
             SELECT 'history-'||x,'session','assistant',x,10,10,?2 FROM n
             UNION ALL SELECT 'history-end','session','user',?1+1,100,100,'{}'",
            params![history, payload(10, true).to_string()],
        )
        .unwrap();
        let state = test_state();
        DrainMode::Full.ensure_runtime(&state, SOURCE_KEY).unwrap();
        // Represent fully ingested history and its saved floor, not an upgrade
        // that still needs the one-time replay below the timestamp cursor.
        state
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE source_runtime SET lineage='history-1',consumed_ordinal=100,
                     high_water_ordinal=100,last_success_ms=100,pending_unknown=0,open_row_floor=?1
                     WHERE source_key='opencode-v2'",
                    [history + 1],
                )
                .map_err(|e| e.to_string())
            })
            .unwrap();
        let source = OpenCodeV2Source::at(&path);
        let upgrade = drain_full_sweep(&source, &state, 200);
        assert_eq!(
            upgrade.recorded, 0,
            "an unanchored floor does not replay history"
        );
        let anchor = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT open_row_floor_id FROM source_runtime WHERE source_key=?1",
                    [SOURCE_KEY],
                    |row| row.get::<_, String>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(anchor, "history-end");
        insert(&conn, "open-before-tail", 110, &payload(110, false));
        // An open row retains the intervening completed rows, not just itself.
        for index in 0..64 {
            insert(&conn, &format!("tail-{index}"), 120, &payload(120, true));
        }
        conn.execute(
            "INSERT INTO session_message
             SELECT 'cursor','session','user',MAX(seq)+1,125,125,'{}' FROM session_message",
            [],
        )
        .unwrap();
        source.require_full_pass();
        assert_eq!(drain_full_sweep(&source, &state, 210).recorded, 64);
        assert_eq!(runtime(&state).1, 125);
        drop(source);
        insert(&conn, "new-open", 130, &payload(130, false));
        insert(&conn, "new-complete", 140, &payload(140, true));
        let restarted = OpenCodeV2Source::at(&path);
        let start = std::time::Instant::now();
        let outcome = drain_full_sweep(&restarted, &state, 220);
        println!(
            "v2 full restart history={history}: total={:?}, below cursor={:?}, wall={:?}",
            outcome.cost,
            outcome.below_cursor_cost,
            start.elapsed()
        );
        assert_eq!(outcome.recorded, 1);
        assert_eq!(outcome.skipped_recorded, 64);
        assert_eq!(count(&state, "usage_event"), 65);
        assert_eq!(quantity(&state, "output"), 65 * 13);
        assert_eq!(runtime(&state).1, 140);
        outcome
    }

    #[test]
    fn v2_restart_full_pass_bounds_incomplete_json_work() {
        let outcome = restarted_full_pass_cost(20_000);
        assert!(
            outcome.below_cursor_cost.vm_steps < 3_000,
            "rows before the floor must not be examined after restart: {:?}",
            outcome.below_cursor_cost
        );
    }

    #[test]
    fn v2_floor_scan_does_flat_work_per_full_page_of_completed_rows() {
        let (_temp, path, conn) = database();
        insert(&conn, "open", 10, &payload(10, false));
        conn.execute(
            "INSERT INTO session_message VALUES ('cursor','session','user',2,100,100,'{}')",
            [],
        )
        .unwrap();
        let state = test_state();
        OpenCodeV2Source::at(&path)
            .drain(&state, 200, &STOP)
            .unwrap();
        assert_eq!(stored_floor(&state), Some(1));
        assert_eq!(runtime(&state).1, 100);
        // Terminal rows without tokens exercise the scan without writing usage.
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO session_message
             SELECT 'terminal-'||x,'session','assistant',x+2,20,20,?2 FROM n",
            params![
                i64::try_from(3 * PAGE_LIMIT).unwrap(),
                r#"{"time":{"completed":20}}"#
            ],
        )
        .unwrap();

        let source = OpenCodeV2Source::at(&path);
        let full_page = |now| {
            let outcome = source.drain(&state, now, &STOP).unwrap();
            assert!(outcome.full);
            assert!(!source.full_pass_reached_high_water());
            assert_eq!(stored_floor(&state), Some(1));
            outcome.below_cursor_cost.vm_steps
        };
        full_page(210);
        let second_cost = full_page(220);
        let third_cost = full_page(230);
        assert!(second_cost > 0);
        assert_eq!(second_cost, third_cost, "older pages must not be rescanned");
        assert!(source.drain(&state, 240, &STOP).unwrap().full);
        assert!(source.full_pass_reached_high_water());
        assert_eq!(count(&state, "usage_event"), 0);
    }

    #[test]
    #[ignore = "synthetic before/after measurement, run explicitly"]
    fn v2_full_pass_measurement() {
        restarted_full_pass_cost(400_000);
    }

    #[test]
    fn v2_full_floor_tracks_completion_quiet_and_new_open_rows_across_restarts() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 10, &payload(10, true));
        insert(&conn, "pending", 20, &payload(20, false));
        insert(&conn, "done", 30, &payload(30, true));
        let state = test_state();
        let drain = |now| {
            OpenCodeV2Source::at(&path)
                .drain(&state, now, &STOP)
                .unwrap()
        };
        assert_eq!(drain(100).recorded, 2);
        assert_eq!(stored_floor(&state), Some(2));

        // An upgraded cursor has its timestamp but no floor; rediscover the
        // incomplete row below that timestamp before persisting a bound.
        state
            .with_conn(|conn| {
                conn.execute("UPDATE source_runtime SET open_row_floor=NULL", [])
                    .map_err(|e| e.to_string())
            })
            .unwrap();
        assert_eq!(drain(110).recorded, 0);
        assert_eq!(stored_floor(&state), Some(2));
        insert(&conn, "new-pending", 40, &payload(40, false));
        assert_eq!(drain(120).recorded, 0);
        assert_eq!(stored_floor(&state), Some(2));
        assert_eq!(runtime(&state).1, 40);

        let mut complete = payload(20, true);
        complete["tokens"]["output"] = json!(29);
        conn.execute(
            "UPDATE session_message SET data=?1,time_updated=40 WHERE id='pending'",
            [complete.to_string()],
        )
        .unwrap();
        assert_eq!(drain(130).recorded, 1);
        assert_eq!(stored_floor(&state), Some(4));
        assert_eq!(quantity(&state, "output"), 55);
        assert_eq!(drain(40 + QUIET_WINDOW - 1).recorded, 0);
        assert_eq!(drain(40 + QUIET_WINDOW).recorded, 1);
        assert_eq!(stored_floor(&state), Some(4));
        let before = snapshot(&state);
        assert_eq!(drain(50 + QUIET_WINDOW).recorded, 0);
        assert_eq!(snapshot(&state), before);
        assert_eq!(count(&state, "usage_event"), 4);
        assert_eq!(quantity(&state, "output"), 68);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    #[test]
    fn v2_deleted_floor_and_reused_rowids_keep_the_timestamp_path_unbounded() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 10, &payload(10, true));
        insert(&conn, "gone-open", 20, &payload(20, false));
        insert(&conn, "keep-open", 30, &payload(30, false));
        insert(&conn, "gone-high", 100, &payload(100, true));
        let state = test_state();
        let drain = |now| {
            OpenCodeV2Source::at(&path)
                .drain(&state, now, &STOP)
                .unwrap()
        };
        assert_eq!(drain(200).recorded, 2);
        assert_eq!(stored_floor(&state), Some(2));
        conn.execute("DELETE FROM session_message WHERE id='gone-open'", [])
            .unwrap();
        assert_eq!(drain(210).recorded, 0);
        assert_eq!(stored_floor(&state), Some(3));
        assert_eq!(runtime(&state).1, 100);

        // Erase the entire old tail and regrow beyond its old maximum before
        // reading again. The new open row reuses a rowid below the old floor.
        conn.execute("DELETE FROM session_message WHERE rowid>1", [])
            .unwrap();
        insert(&conn, "reused-open", 110, &payload(110, false));
        for index in 0..4 {
            insert(&conn, &format!("regrown-{index}"), 120, &payload(120, true));
        }
        assert_eq!(drain(220).recorded, 4);
        assert_eq!(stored_floor(&state), Some(2));
        assert_eq!(runtime(&state).1, 120);
        assert_eq!(drain(110 + QUIET_WINDOW).recorded, 1);
        assert_eq!(stored_floor(&state), Some(6));
        assert_eq!(quantity(&state, "output"), 7 * 13);
        assert_eq!(count(&state, "usage_event"), 7);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    #[test]
    fn v2_durable_floor_includes_open_rows_evicted_from_the_fast_cache() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 10, &payload(10, true));
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO session_message SELECT 'open-'||x,'session','assistant',x+1,20,20,?2 FROM n",
            params![i64::try_from(OPEN_CAP + 1).unwrap(), payload(20, false).to_string()],
        )
        .unwrap();
        insert(&conn, "last", 30, &payload(30, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 1);
        assert_eq!(stored_floor(&state), Some(2));
        // The open rows outnumber one page. The durable floor must survive
        // the sweep even after the bounded tail cache evicts its first row.
        assert_eq!(source.drain(&state, 110, &STOP).unwrap().recorded, 0);
        assert_eq!(stored_floor(&state), Some(2));
        assert_eq!(source.drain(&state, 120, &STOP).unwrap().recorded, 1);
        assert_eq!(source.cache.lock().unwrap().open.len(), OPEN_CAP);
        assert!(!source.cache.lock().unwrap().open.contains_key("open-1"));
        conn.execute(
            "UPDATE session_message SET time_updated=30,data=?1 WHERE id='open-1'",
            [payload(20, true).to_string()],
        )
        .unwrap();
        let restarted = OpenCodeV2Source::at(path);
        assert_eq!(restarted.drain(&state, 130, &STOP).unwrap().recorded, 0);
        assert_eq!(restarted.drain(&state, 140, &STOP).unwrap().recorded, 0);
        assert_eq!(restarted.drain(&state, 150, &STOP).unwrap().recorded, 1);
        assert_eq!(stored_floor(&state), Some(3));
        assert_eq!(count(&state, "usage_event"), 3);
        assert_eq!(quantity(&state, "output"), 39);
    }

    #[test]
    #[cfg(any(unix, windows))]
    fn changed_opencode_v2_file_identity_replays_below_the_cursor_and_floor() {
        for restart in [true, false] {
            let (temp, path, conn) = database();
            insert(&conn, "front", 10, &payload(10, true));
            insert(&conn, "removed", 25, &payload(25, true));
            insert(&conn, "tail", 30, &payload(30, true));
            drop(conn);
            let state = test_state();
            let mut source = OpenCodeV2Source::at(&path);
            assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 3);
            assert_eq!(stored_floor(&state), Some(3));

            let (_staged_temp, staged, conn) = database();
            insert(&conn, "front", 10, &payload(10, true));
            insert(&conn, "restored-open", 15, &payload(15, false));
            insert(&conn, "restored", 20, &payload(20, true));
            insert(&conn, "tail", 30, &payload(30, true));
            drop(conn);
            std::fs::rename(&path, temp.path().join("original.db")).unwrap();
            std::fs::rename(&staged, &path).unwrap();
            if restart {
                source = OpenCodeV2Source::at(&path);
            }

            let result = source.drain(&state, 200, &STOP).unwrap();
            assert!(result.full);
            assert_eq!(result.recorded, 1, "restart: {restart}");
            assert_eq!(result.skipped_recorded, 2);
            assert_eq!(count(&state, "usage_event"), 4);
            assert_eq!(runtime(&state).1, 30);
            assert_eq!(stored_floor(&state), Some(2));
            assert_eq!(source.cache.lock().unwrap().open["restored-open"].rowid, 2);
        }
    }

    #[test]
    #[cfg(any(unix, windows))]
    fn opencode_v2_device_change_keeps_cursor_on_restart_and_remount() {
        use crate::refresher::opencode_source::fixtures::{
            change_cursor_device, cursor_identity, cursor_test_home,
        };

        for declared in [false, true] {
            for restart in [false, true] {
                let (_temp, path, conn) = database();
                insert(&conn, "front", 10, &payload(10, true));
                insert(&conn, "open", 20, &payload(20, false));
                insert(&conn, "boundary", 30, &payload(30, true));
                let state = test_state();
                let home = cursor_test_home(declared, SOURCE_KEY, "v2");
                let open = || OpenCodeV2Source::declared(path.clone(), home.clone());
                let mut source = open();
                assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 2);
                let actual = cursor_identity(&state, &home).unwrap();
                assert!(change_cursor_device(&state, &home));
                if restart {
                    source = open();
                } else {
                    source.drain(&state, 110, &STOP).unwrap();
                    let mut cache = source.cache.lock().unwrap();
                    assert!(cache.tail.is_some());
                    assert_eq!(cache.reader.is_some(), home.retains_connection());
                    cache.signature.as_mut().unwrap().change_device_for_test();
                    cache.open.insert(
                        "old-handle".into(),
                        TailPending {
                            rowid: 999,
                            open: true,
                        },
                    );
                }

                insert(&conn, "new", 40, &payload(40, true));
                let page = source.drain(&state, 200, &STOP).unwrap();
                assert!(page.full);
                assert_eq!(page.recorded, 1);
                assert_eq!(
                    page.skipped_recorded, 1,
                    "declared: {declared}, restart: {restart}"
                );
                assert_eq!(cursor_identity(&state, &home), Some(actual));
                let cache = source.cache.lock().unwrap();
                assert!(cache.reader.is_none() && cache.tail.is_none());
                assert_eq!(cache.open.len(), 1);
                assert_eq!(cache.open["open"].rowid, 2);
                assert_eq!(cache.verified.as_ref().unwrap().message_id, "new");
                drop(cache);

                conn.execute(
                    "UPDATE session_message SET data=?1 WHERE id='open'",
                    [payload(20, true).to_string()],
                )
                .unwrap();
                insert(&conn, "after-match", 50, &payload(50, true));
                let page = open().drain(&state, 300, &STOP).unwrap();
                // The exact match rereads the inclusive boundary and catches
                // up the older completed call above the saved open-row floor.
                assert_eq!(page.skipped_recorded, 2);
                assert_eq!(page.recorded, 2);
                assert_eq!(count(&state, "usage_event"), 5);
            }
        }
    }

    #[test]
    #[cfg(any(unix, windows))]
    fn opencode_v2_device_change_requires_the_cursor_message() {
        v2_device_change_replays_with_changed_anchor("front", None);
    }

    #[test]
    #[cfg(any(unix, windows))]
    fn opencode_v2_device_change_requires_the_floor_and_mark() {
        v2_device_change_replays_with_changed_anchor("floor", Some("other-floor"));
        v2_device_change_replays_with_changed_anchor("mark", Some("other-mark"));
    }

    #[cfg(any(unix, windows))]
    fn v2_device_change_replays_with_changed_anchor(anchor: &str, replacement: Option<&str>) {
        use crate::refresher::opencode_source::fixtures::{change_cursor_device, cursor_test_home};

        for declared in [false, true] {
            let (_temp, path, conn) = database();
            insert(&conn, "front", 10, &payload(10, true));
            insert(&conn, "seen", 15, &payload(15, true));
            insert(&conn, "below-cursor", 20, &payload(20, true));
            conn.execute(
                "UPDATE session_message SET type='user' WHERE id='below-cursor'",
                [],
            )
            .unwrap();
            insert(&conn, "floor", 25, &payload(25, false));
            insert(&conn, "mark", 30, &payload(30, true));
            let state = test_state();
            let home = cursor_test_home(declared, SOURCE_KEY, "v2");
            let open = || OpenCodeV2Source::declared(path.clone(), home.clone());
            let source = open();
            assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 3);
            let cache = source.cache.lock().unwrap();
            assert_eq!(cache.open["floor"].rowid, 4);
            assert_eq!(cache.verified.as_ref().unwrap().message_id, "mark");
            drop(cache);

            assert!(change_cursor_device(&state, &home));
            if let Some(replacement) = replacement {
                conn.execute(
                    "UPDATE session_message SET id=?2 WHERE id=?1",
                    params![anchor, replacement],
                )
                .unwrap();
            } else {
                conn.execute("DELETE FROM session_message WHERE id=?1", [anchor])
                    .unwrap();
            }
            conn.execute(
                "UPDATE session_message SET type='assistant' WHERE id='below-cursor'",
                [],
            )
            .unwrap();

            let page = open().drain(&state, 200, &STOP).unwrap();
            let renamed_call = i64::from(anchor == "mark");
            assert!(page.full);
            assert_eq!(page.skipped_recorded, if anchor == "floor" { 3 } else { 2 });
            assert_eq!(
                count(&state, "usage_event WHERE producer_ref='below-cursor'"),
                1,
                "declared: {declared}, changed anchor: {anchor}"
            );
            assert_eq!(count(&state, "usage_event"), 4 + renamed_call);
        }
    }

    #[test]
    #[cfg(any(unix, windows))]
    fn opencode_v2_device_change_with_replaced_database_replays_history() {
        use crate::refresher::opencode_source::fixtures::{cursor_test_home, set_cursor_identity};

        for declared in [false, true] {
            let (temp, path, conn) = database();
            insert(&conn, "front", 10, &payload(10, true));
            insert(&conn, "boundary", 30, &payload(30, true));
            let state = test_state();
            let home = cursor_test_home(declared, SOURCE_KEY, "v2");
            let open = || OpenCodeV2Source::declared(path.clone(), home.clone());
            assert_eq!(open().drain(&state, 100, &STOP).unwrap().recorded, 2);
            drop(conn);
            let (_staged_temp, staged, conn) = database();
            insert(&conn, "other-front", 15, &payload(15, true));
            insert(&conn, "other-tail", 20, &payload(20, true));
            drop(conn);
            std::fs::rename(&path, temp.path().join("old.db")).unwrap();
            std::fs::rename(staged, &path).unwrap();
            let file = std::fs::File::open(&path).unwrap();
            let mut signature = FileSignature::capture(&file, &file.metadata().unwrap());
            signature.change_device_for_test();
            set_cursor_identity(&state, &home, &signature.identity_key().unwrap());

            let page = open().drain(&state, 200, &STOP).unwrap();
            assert!(page.full);
            assert_eq!(page.recorded, 2);
            assert_eq!(count(&state, "usage_event"), 4);
        }
    }

    #[test]
    fn opencode_v2_legacy_cursor_keeps_the_time_position_and_floor() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 10, &payload(10, true));
        insert(&conn, "old-open", 15, &payload(15, false));
        conn.execute(
            "UPDATE session_message SET type='user' WHERE id='old-open'",
            [],
        )
        .unwrap();
        insert(&conn, "tail", 30, &payload(30, true));
        let state = test_state();
        OpenCodeV2Source::at(&path)
            .drain(&state, 100, &STOP)
            .unwrap();
        assert_eq!(stored_floor(&state), Some(3));
        conn.execute(
            "UPDATE session_message SET type='assistant' WHERE id='old-open'",
            [],
        )
        .unwrap();
        insert(&conn, "below-cursor", 20, &payload(20, true));
        state
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE source_runtime SET file_identity=NULL WHERE source_key='opencode-v2'",
                    [],
                )
                .map_err(|e| e.to_string())
            })
            .unwrap();
        let source = OpenCodeV2Source::at(&path);
        let outcome = source.drain(&state, 200, &STOP).unwrap();
        assert!(outcome.full);
        // The legacy cursor still excludes rows below the floor, but the
        // completed row above that floor is new to the ledger.
        assert_eq!(outcome.recorded, 1);
        assert_eq!(outcome.skipped_recorded, 1);
        assert_eq!(count(&state, "usage_event"), 3);
        assert_eq!(runtime(&state).1, 30);
        assert!(source.cache.lock().unwrap().open.is_empty());
        assert_eq!(stored_floor(&state), Some(4));
        #[cfg(any(unix, windows))]
        assert_eq!(
            count(
                &state,
                "source_runtime WHERE source_key='opencode-v2' AND file_identity IS NOT NULL"
            ),
            1
        );
    }

    #[test]
    fn opencode_v2_shrink_rediscovers_open_rows_but_keeps_the_time_cursor() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 10, &payload(10, true));
        insert(&conn, "restored", 20, &payload(20, false));
        conn.execute(
            "UPDATE session_message SET type='user' WHERE id='restored'",
            [],
        )
        .unwrap();
        insert(&conn, "tail", 30, &payload(30, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 2);
        assert_eq!(stored_floor(&state), Some(3));
        // A shrink can renumber rowids. Force the size hint without changing
        // the file's identity, then check both the stored open-row floor (the
        // lowest rowid of an unfinished call) and the time cursor.
        conn.execute(
            "UPDATE session_message SET type='assistant' WHERE id='restored'",
            [],
        )
        .unwrap();
        insert(&conn, "below-cursor", 21, &payload(21, true));
        source
            .cache
            .lock()
            .unwrap()
            .signature
            .as_mut()
            .unwrap()
            .simulate_shrink();
        assert_eq!(
            source
                .drain(&state, 20 + QUIET_WINDOW, &STOP)
                .unwrap()
                .recorded,
            2
        );
        assert_eq!(runtime(&state).1, 30);
        assert_eq!(stored_floor(&state), Some(4));
        assert_eq!(count(&state, "usage_event"), 4);
        assert_eq!(quantity(&state, "output"), 52);
    }

    #[test]
    fn completed_failed_and_missing_tokens_preserve_v2_buckets() {
        let (_temp, path, conn) = database();
        insert(&conn, "completed", 10, &payload(10, true));
        let mut failed = payload(20, true);
        failed["finish"] = json!("error");
        insert(&conn, "failed", 20, &failed);
        failed.as_object_mut().unwrap().remove("tokens");
        insert(&conn, "failed-no-tokens", 30, &failed);
        let mut no_tokens = payload(40, true);
        no_tokens.as_object_mut().unwrap().remove("tokens");
        insert(&conn, "no-tokens", 40, &no_tokens);
        let mut no_finish = payload(50, true);
        no_finish["finish"] = Value::Null;
        insert(&conn, "null-finish", 50, &no_finish);
        let state = test_state();
        let result = OpenCodeV2Source::at(path)
            .drain(&state, 100, &STOP)
            .unwrap();
        assert_eq!(result.recorded, 3);
        assert_eq!(count(&state, "usage_event"), 3);
        assert_eq!(quantity(&state, "input"), 9);
        assert_eq!(quantity(&state, "output"), 39);
        assert_eq!(quantity(&state, "reasoning"), 51);
        assert_eq!(quantity(&state, "cache_read"), 15);
        assert_eq!(quantity(&state, "cache_write"), 21);
        state
            .with_conn(|conn| {
                let rooted: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM usage_event WHERE project_root IS NOT NULL",
                        [],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(rooted, 0);
                Ok(())
            })
            .unwrap();
        assert_eq!(
            super::super::harness_drain::step_details(&state),
            vec![
                ("completed".into(), Some("stop".into()), None),
                ("failed".into(), Some("error".into()), None),
            ]
        );
        state.with_conn(|conn| {
            let row: (String, String, String, String, Option<String>) = conn.query_row(
                "SELECT session,work_class,provider,model,producer_lineage FROM usage_event LIMIT 1", [],
                |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).unwrap();
            assert_eq!(row, ("session".into(),"\u{200b}build".into(),"anthropic".into(),"claude-sonnet-4".into(),None));
            Ok(())
        }).unwrap();
    }

    /// OpenCode can write more rows than a page in one millisecond, as when it
    /// imports a long session. The cursor must still pass that tie, or every
    /// later call stays unrecorded.
    #[test]
    fn v2_bounds_tied_full_pages_and_replays_the_tie_after_restart() {
        let (_temp, path, mut conn) = database();
        insert_page_and_later_call(&mut conn, "tied", true);
        let state = test_state();
        let first = OpenCodeV2Source::at(&path)
            .drain(&state, 100, &STOP)
            .unwrap();
        assert!(first.full);
        assert_eq!(first.recorded, PAGE_LIMIT);
        assert_eq!(runtime(&state).1, 10);
        let restarted = OpenCodeV2Source::at(&path);
        let replay = restarted.drain(&state, 101, &STOP).unwrap();
        assert!(replay.full);
        assert_eq!(replay.recorded, 0);
        let rest = restarted.drain(&state, 102, &STOP).unwrap();
        assert!(rest.full);
        assert_eq!(rest.recorded, 6);
        assert_eq!(
            count(&state, "usage_event"),
            i64::try_from(PAGE_LIMIT + 6).unwrap()
        );
        assert_eq!(runtime(&state).1, 20);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    #[test]
    fn v2_bounds_old_incomplete_full_pages_and_revisits_all_rows() {
        let (_temp, path, mut conn) = database();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        insert_page_and_later_call(&mut conn, "old", false);
        for now in [100, 101] {
            source.drain(&state, now, &STOP).unwrap();
        }
        assert_eq!(runtime(&state).1, 20);
        assert_eq!(count(&state, "usage_event"), 1);
        source.require_full_pass();
        let later = opencode_v2::QUIET_WINDOW + 100;
        let first = source.drain(&state, later, &STOP).unwrap();
        assert!(first.full);
        assert_eq!(first.recorded, PAGE_LIMIT);
        let rest = source.drain(&state, later + 1, &STOP).unwrap();
        assert!(rest.full);
        assert_eq!(rest.recorded, 5);
        assert_eq!(
            count(&state, "usage_event"),
            i64::try_from(PAGE_LIMIT + 6).unwrap()
        );
    }

    #[test]
    fn a_tie_larger_than_a_page_does_not_stall_the_cursor() {
        let (_temp, path, mut conn) = database();
        insert_page_and_later_call(&mut conn, "tied", true);
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        for now in [100, 130, 160] {
            source.drain(&state, now, &STOP).unwrap();
        }
        let later: i64 = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM usage_event WHERE producer_ref='later'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap();
        assert_eq!(later, 1, "the call after the tie must be recorded");
        assert_eq!(
            count(&state, "usage_event"),
            i64::try_from(PAGE_LIMIT + 6).unwrap()
        );
        assert_eq!(runtime(&state).1, 20);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    fn insert_page_and_later_call(conn: &mut Connection, prefix: &str, completed: bool) {
        // All rows exist before the first drain, so the fixture needs just one commit.
        let tx = conn.transaction().unwrap();
        let data = payload(10, completed);
        for index in 0..PAGE_LIMIT + 5 {
            insert(&tx, &format!("{prefix}-{index:05}"), 10, &data);
        }
        insert(&tx, "later", 20, &payload(20, true));
        tx.commit().unwrap();
    }

    #[test]
    fn v2_coverage_shows_pending_for_unread_rows_at_highest_timestamp() {
        let (_temp, path, conn) = database();
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO session_message SELECT 'tie-'||x,'session','user',x,10,10,'{}' FROM n",
            [i64::try_from(PAGE_LIMIT + 1).unwrap()],
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        let pending =
            || {
                state
                    .with_conn(|conn| {
                        conn.query_row(
                    "SELECT pending_unknown FROM source_runtime WHERE source_key='opencode-v2'",
                    [], |r| r.get::<_, bool>(0),
                ).map_err(|e| e.to_string())
                    })
                    .unwrap()
            };
        source.drain(&state, 100, &STOP).unwrap();
        assert_eq!(runtime(&state).1, 10);
        assert!(pending());
        source.drain(&state, 101, &STOP).unwrap();
        assert!(!pending());
    }

    #[test]
    fn v2_coverage_stops_before_the_earliest_open_usage_time() {
        let (_temp, path, conn) = database();
        insert(&conn, "recent", 180, &payload(170, false));
        insert(&conn, "older", 190, &payload(140, false));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert!(source.drain(&state, 200, &STOP).unwrap().multiplier_unread);

        let gate = |end| {
            state
                .with_conn(|conn| {
                    let mut query = conn.prepare(crate::refresher::STALE_SOURCES_SQL).unwrap();
                    let sources = query
                        .query_map([end], |row| row.get::<_, String>(0))
                        .unwrap()
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .unwrap();
                    Ok(!sources.iter().any(|key| key == SOURCE_KEY))
                })
                .unwrap()
        };
        let tail = source.drain(&state, 201, &STOP).unwrap();
        assert_eq!(tail.multiplier_covered_through_ms, Some(139));
        assert!(tail.multiplier_unread);
        assert!(gate(139));
        assert!(!gate(141));
        assert_eq!(count(&state, "usage_event"), 0);

        conn.execute(
            "UPDATE session_message SET time_updated=202,data=json_set(data,'$.time.completed',202)
             WHERE id='older'",
            [],
        )
        .unwrap();
        let tail = source.drain(&state, 202, &STOP).unwrap();
        assert_eq!(tail.multiplier_covered_through_ms, Some(169));
        assert!(gate(141));
        assert_eq!(count(&state, "usage_event WHERE occurred_at_ms=140"), 1);

        let mut unknown = payload(203, false);
        unknown["time"]["created"] = json!("not a timestamp");
        insert(&conn, "unknown", 203, &unknown);
        let tail = source.drain(&state, 203, &STOP).unwrap();
        assert_eq!(tail.multiplier_covered_through_ms, None);
        assert!(tail.multiplier_unread);
        assert!(!gate(139));
    }

    #[test]
    fn v2_tail_reads_a_completed_call_in_a_reused_top_rowid() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 100, &payload(100, true));
        conn.execute_batch(
            "INSERT INTO session_v2 VALUES ('gone','/gone','/gone');
             INSERT INTO session_message VALUES ('gone-user','gone','user',1,110,110,'{}'),
                                                ('gone-top','gone','user',2,110,110,'{}');",
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        drain_full_sweep(&source, &state, 200);
        let tail = source
            .drain_in_lane(&state, 201, &STOP, DrainMode::Fast)
            .unwrap();
        assert!(!tail.full);
        assert_eq!(source.sweep_probe().tail, Some((0, 3)));

        conn.execute_batch(
            "DELETE FROM session_message WHERE session_id='gone';
             DELETE FROM session_v2 WHERE id='gone';
             INSERT INTO session_v2 VALUES ('new','/new','/new');
             INSERT INTO session_message VALUES ('new-user','new','user',1,210,210,'{}');",
        )
        .unwrap();
        insert(&conn, "new-top", 210, &payload(210, true));
        conn.execute(
            "UPDATE session_message SET session_id='new' WHERE id='new-top'",
            [],
        )
        .unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT rowid FROM session_message WHERE id='new-top'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            3
        );

        for now in 220..223 {
            assert!(
                !source
                    .drain_in_lane(&state, now, &STOP, DrainMode::Fast)
                    .unwrap()
                    .full
            );
        }
        conn.execute_batch(
            "DELETE FROM session_message WHERE session_id='new';
             DELETE FROM session_v2 WHERE id='new';",
        )
        .unwrap();
        source.require_full_pass();
        drain_full_sweep(&source, &state, 230);
        assert_eq!(count(&state, "usage_event WHERE producer_ref='new-top'"), 1);
        assert_eq!(quantity(&state, "output"), 26);
    }

    fn multi_page_tail_store() -> (TempDir, PathBuf, Connection) {
        let (temp, path, conn) = database();
        conn.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4997)
             INSERT INTO session_message SELECT 'history-' || i,'session','user',i,100,100,'{}' FROM n;
             INSERT INTO session_v2 VALUES ('newest','/newest','/newest');",
        )
        .unwrap();
        insert(&conn, "open", 110, &payload(110, false));
        conn.execute_batch(
            "INSERT INTO session_message VALUES ('new-user','newest','user',1,120,120,'{}'),
                                                ('new-top','newest','user',2,120,120,'{}');",
        )
        .unwrap();
        (temp, path, conn)
    }

    #[test]
    fn v2_tail_keeps_an_open_call_across_a_multi_page_rewind() {
        for delete_newest in [false, true] {
            let (_temp, path, conn) = multi_page_tail_store();
            let state = test_state();
            let source = OpenCodeV2Source::at(&path);
            assert!(source.drain(&state, 199, &STOP).unwrap().full);
            let fast = |now| {
                let outcome = source
                    .drain_in_lane(&state, now, &STOP, DrainMode::Fast)
                    .unwrap();
                assert!(!outcome.full);
                outcome.recorded
            };
            assert_eq!(fast(200), 0);
            assert_eq!(source.sweep_probe().tail, Some((3_000, 5_000)));
            assert_eq!(source.sweep_probe().verified, None);
            assert_eq!(source.sweep_probe().open, 1);

            if delete_newest {
                conn.execute_batch(
                    "DELETE FROM session_message WHERE session_id='newest';
                     DELETE FROM session_v2 WHERE id='newest';",
                )
                .unwrap();
            }
            assert_eq!(fast(201), 0);
            assert_eq!(
                source.sweep_probe().tail,
                Some((3_000, if delete_newest { 4_998 } else { 5_000 }))
            );
            conn.execute(
                "UPDATE session_message SET data=?1,time_updated=210 WHERE id='open'",
                [payload(110, true).to_string()],
            )
            .unwrap();
            let recorded = fast(220);
            conn.execute_batch(
                "DELETE FROM session_message WHERE session_id='session';
                 DELETE FROM session_v2 WHERE id='session';",
            )
            .unwrap();
            source.require_full_pass();
            drain_full_sweep(&source, &state, 230);

            assert_eq!(
                count(&state, "usage_event WHERE producer_ref='open'"),
                1,
                "delete_newest={delete_newest}, completion poll recorded {recorded}"
            );
            assert_eq!(recorded, 1);
            assert_eq!(quantity(&state, "output"), 13);
        }
    }

    #[test]
    fn v2_tail_catches_regrowth_below_the_deleted_top_without_a_sweep() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 100, &payload(100, true));
        conn.execute_batch(
            "INSERT INTO session_v2 VALUES ('newest','/newest','/newest');
             WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<5)
             INSERT INTO session_message SELECT 'newest-' || i,'newest','user',i,100,100,'{}' FROM n;",
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        drain_full_sweep(&source, &state, 200);
        let fast = |now| {
            let outcome = source
                .drain_in_lane(&state, now, &STOP, DrainMode::Fast)
                .unwrap();
            assert!(!outcome.full);
            outcome.recorded
        };
        assert_eq!(fast(201), 0);
        assert_eq!(source.sweep_probe().tail, Some((0, 6)));
        conn.execute_batch(
            "DELETE FROM session_message WHERE session_id='newest';
             DELETE FROM session_v2 WHERE id='newest';",
        )
        .unwrap();
        assert_eq!(fast(202), 0);
        assert_eq!(source.sweep_probe().tail, Some((0, 1)));
        for poll in 1..=3 {
            let id = format!("regrowth-{poll}");
            let now = 210 + poll;
            conn.execute("INSERT INTO session_v2 VALUES (?1,'/new','/new')", [&id])
                .unwrap();
            conn.execute(
                "INSERT INTO session_message VALUES (?1,?1,'assistant',1,?2,?2,?3)",
                params![id, now, payload(now, true).to_string()],
            )
            .unwrap();
            assert_eq!(conn.last_insert_rowid(), 1 + poll);
            assert_eq!(fast(now + 2), 1);
            assert_eq!(fast(now + 3), 0);
            assert_eq!(
                count(&state, &format!("usage_event WHERE producer_ref='{id}'")),
                1
            );
        }
        assert_eq!(source.sweep_probe().verified, Some(6));
        assert_eq!(quantity(&state, "output"), 4 * 13);
    }

    #[test]
    fn v2_tail_reads_a_replacement_call_after_a_short_regrowth() {
        let (_temp, path, conn) = database();
        conn.execute_batch(
            "INSERT INTO session_message VALUES ('front','session','user',1,100,100,'{}');",
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        drain_full_sweep(&source, &state, 200);
        let fast = |now| {
            let outcome = source
                .drain_in_lane(&state, now, &STOP, DrainMode::Fast)
                .unwrap();
            assert!(!outcome.full);
            outcome.recorded
        };
        assert_eq!(fast(201), 0);
        assert_eq!(source.sweep_probe().verified, Some(1));
        assert_eq!(source.sweep_probe().tail, Some((0, 1)));

        conn.execute_batch(
            "INSERT INTO session_v2 VALUES ('newest','/newest','/newest');
             WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<50)
             INSERT INTO session_message SELECT 'newest-' || i,'newest','user',i,202,202,'{}' FROM n;",
        )
        .unwrap();
        assert_eq!(fast(203), 0);
        assert_eq!(source.sweep_probe().tail, Some((0, 51)));

        conn.execute_batch(
            "DELETE FROM session_message WHERE session_id='newest';
             DELETE FROM session_v2 WHERE id='newest';
             INSERT INTO session_v2 VALUES ('replacement','/replacement','/replacement');
             INSERT INTO session_message VALUES ('replacement-user','replacement','user',1,210,210,'{}');",
        )
        .unwrap();
        assert_eq!(conn.last_insert_rowid(), 2);
        conn.execute(
            "INSERT INTO session_message VALUES ('replacement-call','replacement','assistant',2,211,211,?1)",
            [payload(211, true).to_string()],
        )
        .unwrap();
        assert_eq!(conn.last_insert_rowid(), 3);

        let first = fast(220);
        let second = fast(221);
        conn.execute_batch(
            "DELETE FROM session_message WHERE session_id='replacement';
             DELETE FROM session_v2 WHERE id='replacement';",
        )
        .unwrap();
        source.require_full_pass();
        drain_full_sweep(&source, &state, 230);

        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='replacement-call'"),
            1
        );
        assert_eq!((first, second), (1, 0));
        assert_eq!(quantity(&state, "output"), 13);
    }

    #[test]
    fn v2_tail_reads_a_new_call_added_after_the_top_goes_down() {
        replay_with_new_call(true, true);
    }

    #[test]
    fn v2_tail_reads_a_new_call_that_stays_after_the_top_goes_down() {
        replay_with_new_call(true, false);
    }

    #[test]
    fn v2_tail_reads_a_new_call_without_a_rewind() {
        replay_with_new_call(false, false);
    }

    fn new_call_replay_fixture(
        rewind: bool,
    ) -> (TempDir, Connection, OpenCodeV2Source, SharedState, u64) {
        let (temp, path, conn) = database();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        conn.execute_batch(
            "INSERT INTO session_message VALUES ('first','session','user',1,100,100,'{}'),
                                                ('mark','session','user',2,100,100,'{}');",
        )
        .unwrap();
        drain_full_sweep(&source, &state, 200);
        assert_eq!(source.sweep_probe().verified, Some(2));
        conn.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(3) UNION ALL SELECT i+1 FROM n WHERE i<6002)
             INSERT INTO session_message SELECT 'history-' || i,'session','user',i,201,201,'{}' FROM n;
             INSERT INTO session_v2 VALUES ('newest','/newest','/newest');",
        )
        .unwrap();
        assert_eq!(
            conn.query_row("SELECT MAX(rowid) FROM session_message", [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            6002
        );
        let fast = |now| {
            let outcome = source
                .drain_in_lane(&state, now, &STOP, DrainMode::Fast)
                .unwrap();
            assert!(!outcome.full);
            outcome
        };
        let mut single_page_steps = 0;
        for poll in 1..=3 {
            let outcome = fast(201 + poll);
            assert_eq!(outcome.recorded, 0);
            single_page_steps = single_page_steps.max(outcome.cost.vm_steps);
            assert_eq!(source.sweep_probe().tail.unwrap().1, 2 + poll * 2000);
        }
        for poll in 0..16 {
            conn.execute(
                "INSERT INTO session_message VALUES (?1,'newest','user',?2,205,205,'{}'),
                                                    (?3,'newest','user',?4,205,205,'{}')",
                params![
                    format!("newest-{poll}-a"),
                    poll * 2,
                    format!("newest-{poll}-b"),
                    poll * 2 + 1
                ],
            )
            .unwrap();
            assert_eq!(fast(206 + poll).recorded, 0);
        }
        assert_eq!(source.sweep_probe().tail.unwrap().1, 6034);
        if rewind {
            conn.execute_batch(
                "DELETE FROM session_message WHERE session_id='newest';
                 DELETE FROM session_v2 WHERE id='newest';",
            )
            .unwrap();
            let first_replay = fast(222);
            assert_eq!(first_replay.recorded, 0);
            assert!(first_replay.multiplier_unread);
            assert_eq!(source.sweep_probe().tail, Some((2, 2002)));
        }
        (temp, conn, source, state, single_page_steps)
    }

    fn replay_with_new_call(rewind: bool, delete_call: bool) {
        let (_temp, conn, source, state, _) = new_call_replay_fixture(rewind);
        let fast = |now| {
            let outcome = source
                .drain_in_lane(&state, now, &STOP, DrainMode::Fast)
                .unwrap();
            assert!(!outcome.full);
            outcome
        };
        conn.execute_batch(
            "INSERT INTO session_v2 VALUES ('later','/later','/later');
             INSERT INTO session_message VALUES ('later-user','later','user',1,223,223,'{}');",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_message VALUES ('later-call','later','assistant',2,224,224,?1)",
            [payload(224, true).to_string()],
        )
        .unwrap();
        assert_eq!(conn.last_insert_rowid(), if rewind { 6004 } else { 6036 });

        let first = fast(225);
        if rewind {
            assert!(first.multiplier_unread);
            assert_eq!(source.sweep_probe().tail, Some((2, 4002)));
        }
        let second = fast(226);
        if delete_call {
            conn.execute_batch(
                "DELETE FROM session_message WHERE session_id='later';
                 DELETE FROM session_v2 WHERE id='later';",
            )
            .unwrap();
        }
        let third = fast(227);
        source.require_full_pass();
        drain_full_sweep(&source, &state, 230);

        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='later-call'"),
            1
        );
        assert_eq!(quantity(&state, "output"), 13);
        assert_eq!(first.recorded + second.recorded + third.recorded, 1);
        if delete_call || !rewind {
            assert_eq!(
                first.recorded, 1,
                "the first poll after the append missed the call"
            );
        }
    }

    #[test]
    fn v2_tail_reads_the_first_append_page_on_the_first_changed_poll() {
        append_on_changed_boundary(true);
    }

    #[test]
    fn v2_tail_reads_the_append_when_the_rewind_range_has_no_hole() {
        append_on_changed_boundary(false);
    }

    fn append_on_changed_boundary(hole: bool) {
        let (_temp, conn, source, state) = replay_tail_fixture();
        fill_replay_session(&conn, "original", 6002);
        for (now, end) in [(201, 2002), (202, 4002), (203, 6002)] {
            assert_eq!(poll_replay_tail(&source, &state, now).recorded, 0);
            assert_eq!(source.sweep_probe().tail, Some((2, end)));
        }
        // Change the boundary and its recent identities so the last matching
        // anchor is the page ending at 4,002.
        conn.execute_batch("UPDATE session_message SET id='changed-' || id WHERE rowid>=5987;")
            .unwrap();
        if hole {
            conn.execute_batch("DELETE FROM session_message WHERE rowid=4003;")
                .unwrap();
        }
        append_replay_call(&conn, 6004);
        let first = poll_replay_tail(&source, &state, 225);
        delete_replay_session(&conn, "transient");
        let second = poll_replay_tail(&source, &state, 226);
        source.require_full_pass();
        drain_full_sweep(&source, &state, 230);

        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='transient-call'"),
            1
        );
        assert_eq!((first.recorded, second.recorded), (1, 0));
        assert_eq!(quantity(&state, "output"), 13);
    }

    #[test]
    fn v2_tail_uses_the_new_top_after_a_second_shrink_during_replay() {
        append_after_second_shrink(true, true);
    }

    #[test]
    fn v2_tail_records_the_call_that_stays_after_a_second_shrink() {
        append_after_second_shrink(true, false);
    }

    #[test]
    fn v2_tail_reads_a_call_when_the_second_shrink_and_append_share_a_poll() {
        append_after_second_shrink(false, true);
    }

    fn append_after_second_shrink(poll_shrink_before_append: bool, delete_call: bool) {
        let (_temp, conn, source, state) = replay_tail_fixture();
        fill_replay_session(&conn, "original", 12002);
        for poll in 1..=6 {
            assert_eq!(poll_replay_tail(&source, &state, 200 + poll).recorded, 0);
            assert_eq!(source.sweep_probe().tail, Some((2, 2 + poll * 2000)));
        }
        delete_replay_session(&conn, "original");
        fill_replay_session(&conn, "first-shrink", 6002);
        assert_eq!(poll_replay_tail(&source, &state, 210).recorded, 0);
        assert_eq!(source.sweep_probe().tail, Some((2, 2002)));
        let target = || source.cache.lock().unwrap().tail_replay_target;
        assert_eq!(target(), Some(6002));

        // Replace the session that supplied the replay anchors; only the
        // sweep mark agrees after the second shrink.
        delete_replay_session(&conn, "first-shrink");
        fill_replay_session(&conn, "second-shrink", 5002);
        let observed_shrink = poll_shrink_before_append.then(|| {
            assert_eq!(poll_replay_tail(&source, &state, 211).recorded, 0);
            assert_eq!(source.sweep_probe().tail, Some((2, 2002)));
            target()
        });
        append_replay_call(&conn, 5004);
        let first = poll_replay_tail(&source, &state, 225);
        let after_append = (source.sweep_probe().tail, target());
        if delete_call {
            delete_replay_session(&conn, "transient");
        }
        poll_replay_tail(&source, &state, 226);
        source.require_full_pass();
        drain_full_sweep(&source, &state, 230);

        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='transient-call'"),
            1
        );
        assert_eq!(quantity(&state, "output"), 13);
        if delete_call {
            assert_eq!(first.recorded, 1);
            if poll_shrink_before_append {
                assert_eq!(observed_shrink, Some(Some(5002)));
                assert_eq!(after_append, (Some((2, 4002)), Some(5002)));
            } else {
                assert_eq!(after_append, (Some((2, 2002)), Some(5004)));
            }
        }
    }

    fn replay_tail_fixture() -> (TempDir, Connection, OpenCodeV2Source, SharedState) {
        let (temp, path, conn) = database();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        conn.execute_batch(
            "INSERT INTO session_message VALUES ('first','session','user',1,100,100,'{}'),
                                                ('mark','session','user',2,100,100,'{}');",
        )
        .unwrap();
        drain_full_sweep(&source, &state, 200);
        assert_eq!(source.sweep_probe().verified, Some(2));
        (temp, conn, source, state)
    }

    fn poll_replay_tail(source: &OpenCodeV2Source, state: &SharedState, now: i64) -> Outcome {
        let outcome = source
            .drain_in_lane(state, now, &STOP, DrainMode::Fast)
            .unwrap();
        assert!(!outcome.full);
        outcome
    }

    fn fill_replay_session(conn: &Connection, session: &str, top: i64) {
        conn.execute(
            "INSERT INTO session_v2 VALUES (?1,'/top','/top')",
            [session],
        )
        .unwrap();
        conn.execute(
            "WITH RECURSIVE n(i) AS (VALUES(3) UNION ALL SELECT i+1 FROM n WHERE i<?2)
             INSERT INTO session_message SELECT ?1 || '-' || i,?1,'user',i,201,201,'{}' FROM n",
            params![session, top],
        )
        .unwrap();
        assert_eq!(conn.last_insert_rowid(), top);
    }

    fn append_replay_call(conn: &Connection, end: i64) {
        conn.execute_batch(
            "INSERT INTO session_v2 VALUES ('transient','/transient','/transient');
             INSERT INTO session_message VALUES ('transient-user','transient','user',1,223,223,'{}');",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO session_message VALUES ('transient-call','transient','assistant',2,224,224,?1)",
            [payload(224, true).to_string()],
        )
        .unwrap();
        assert_eq!(conn.last_insert_rowid(), end);
    }

    fn delete_replay_session(conn: &Connection, session: &str) {
        conn.execute("DELETE FROM session_message WHERE session_id=?1", [session])
            .unwrap();
        conn.execute("DELETE FROM session_v2 WHERE id=?1", [session])
            .unwrap();
    }

    #[test]
    fn v2_tail_reads_append_after_rewind_fills_page() {
        let (_temp, path, conn) = database();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        conn.execute_batch(
            "INSERT INTO session_message VALUES ('first','session','user',1,100,100,'{}'),
                                                ('mark','session','user',2,100,100,'{}');",
        )
        .unwrap();
        drain_full_sweep(&source, &state, 200);
        let fill_page = |prefix| {
            conn.execute(
                "WITH RECURSIVE n(i) AS (VALUES(3) UNION ALL SELECT i+1 FROM n WHERE i<2002)
                 INSERT INTO session_message SELECT ?1 || i,'newest','user',i,201,201,'{}' FROM n",
                [prefix],
            )
            .unwrap();
            assert_eq!(conn.last_insert_rowid(), 2002);
        };
        conn.execute_batch("INSERT INTO session_v2 VALUES ('newest','/newest','/newest');")
            .unwrap();
        fill_page("original-");
        let fast = |now| {
            source
                .drain_in_lane(&state, now, &STOP, DrainMode::Fast)
                .unwrap()
        };
        assert_eq!(fast(202).recorded, 0);
        assert_eq!(source.sweep_probe().tail, Some((2, 2002)));

        conn.execute_batch("DELETE FROM session_message WHERE session_id='newest';")
            .unwrap();
        fill_page("replacement-");
        insert(&conn, "just-above-old-top", 203, &payload(203, true));
        assert_eq!(conn.last_insert_rowid(), 2003);
        let poll = fast(205);
        conn.execute_batch("DELETE FROM session_message WHERE id='just-above-old-top';")
            .unwrap();
        fast(206);
        source.require_full_pass();
        drain_full_sweep(&source, &state, 230);

        assert_eq!(poll.recorded, 1);
        assert_eq!(
            count(
                &state,
                "usage_event WHERE producer_ref='just-above-old-top'"
            ),
            1
        );
    }

    #[test]
    fn v2_tail_replay_poll_reads_at_most_two_pages() {
        let (_temp, conn, source, state, single_page_steps) = new_call_replay_fixture(true);
        insert(&conn, "below-top-page", 223, &payload(223, true));
        assert_eq!(conn.last_insert_rowid(), 6003);
        conn.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1999)
             INSERT INTO session_message SELECT 'appended-' || i,'session','user',i,223,223,'{}' FROM n;",
        )
        .unwrap();
        insert(&conn, "current-top", 224, &payload(224, true));
        assert_eq!(conn.last_insert_rowid(), 8003);

        let poll = source
            .drain_in_lane(&state, 225, &STOP, DrainMode::Fast)
            .unwrap();
        assert!(poll.multiplier_unread);
        assert_eq!(source.sweep_probe().tail, Some((2, 4002)));
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='current-top'"),
            1
        );
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='below-top-page'"),
            0
        );
        let replay_steps = poll.cost.vm_steps;
        eprintln!(
            "SQLite VM steps: one tail page {single_page_steps}, replay and top pages {replay_steps}"
        );
        assert!(replay_steps <= 2 * single_page_steps + 500);
        assert!(poll.cost.fullscan_steps <= 16);

        let last_replay = poll_replay_tail(&source, &state, 226);
        assert!(last_replay.multiplier_unread);
        assert_eq!(source.sweep_probe().tail, Some((2, 6002)));
        assert_eq!(poll_replay_tail(&source, &state, 227).recorded, 1);
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='below-top-page'"),
            1
        );
    }

    #[test]
    fn v2_tail_reads_a_call_at_the_top_after_the_replay_ends() {
        append_after_replay_reaches_target(true);
    }

    #[test]
    fn v2_tail_reads_a_call_at_the_top_after_the_replay_ends_when_it_stays() {
        append_after_replay_reaches_target(false);
    }

    fn append_after_replay_reaches_target(delete_call: bool) {
        let (_temp, conn, source, state, single_page_steps) = new_call_replay_fixture(true);
        assert_eq!(poll_replay_tail(&source, &state, 223).recorded, 0);
        assert_eq!(source.sweep_probe().tail, Some((2, 4002)));
        assert_eq!(source.cache.lock().unwrap().tail_replay_target, Some(6002));

        conn.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2001)
             INSERT INTO session_message SELECT 'appended-' || i,'session','user',i,223,223,'{}' FROM n;",
        )
        .unwrap();
        assert_eq!(conn.last_insert_rowid(), 8003);
        let reaches_target = poll_replay_tail(&source, &state, 225);
        assert_eq!(reaches_target.recorded, 0);
        assert!(reaches_target.multiplier_unread);
        assert_eq!(source.sweep_probe().tail, Some((2, 6002)));
        let gap_target = source.cache.lock().unwrap().tail_replay_target;

        append_replay_call(&conn, 8005);
        let after_append = poll_replay_tail(&source, &state, 226);
        let joined = source.sweep_probe().tail;
        let joined_target = source.cache.lock().unwrap().tail_replay_target;
        if delete_call {
            delete_replay_session(&conn, "transient");
        }
        let next_poll = poll_replay_tail(&source, &state, 227);
        source.require_full_pass();
        drain_full_sweep(&source, &state, 230);

        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='transient-call'"),
            1
        );
        assert_eq!(quantity(&state, "output"), 13);
        assert_eq!(after_append.recorded + next_poll.recorded, 1);
        if delete_call {
            assert_eq!(gap_target, Some(6002));
            assert_eq!(after_append.recorded, 1);
            assert_eq!(joined, Some((2, 8005)));
            assert_eq!(joined_target, None);
            assert!(!after_append.multiplier_unread);
            for poll in [reaches_target, after_append] {
                assert!(poll.cost.vm_steps <= 2 * single_page_steps + 500);
                assert!(poll.cost.fullscan_steps <= 16);
            }
        }
    }

    #[test]
    fn v2_tail_keeps_an_unverified_shrink_pending_until_the_next_sweep() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 100, &payload(100, true));
        conn.execute_batch(
            "INSERT INTO session_message VALUES ('older','session','user',1,100,100,'{}');
             INSERT INTO session_v2 VALUES ('newest','/newest','/newest');
             WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<32)
             INSERT INTO session_message SELECT 'newest-' || i,'newest','user',i,100,100,'{}' FROM n;",
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        drain_full_sweep(&source, &state, 200);
        let fast = |now| {
            source
                .drain_in_lane(&state, now, &STOP, DrainMode::Fast)
                .unwrap()
        };
        let coverage = || {
            state.with_conn(|conn| {
                conn.query_row(
                    "SELECT pending_unknown,multiplier_covered_through_ms FROM source_runtime WHERE source_key=?1",
                    [SOURCE_KEY],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?)),
                ).map_err(|error| error.to_string())
            }).unwrap()
        };
        assert!(!fast(201).multiplier_unread);
        assert_eq!(coverage(), (0, Some(200)));
        conn.execute_batch(
            "DELETE FROM session_message WHERE session_id='newest';
             DELETE FROM session_v2 WHERE id='newest';",
        )
        .unwrap();
        insert(&conn, "from-unseen-regrowth", 210, &payload(210, true));
        assert_eq!(conn.last_insert_rowid(), 3);
        assert!(fast(220).multiplier_unread);
        assert_eq!(source.sweep_probe().tail, Some((0, 3)));
        assert_eq!(coverage(), (1, Some(200)));
        assert_eq!(
            count(
                &state,
                "usage_event WHERE producer_ref='from-unseen-regrowth'"
            ),
            0
        );
        assert!(fast(221).multiplier_unread);

        source.require_full_pass();
        assert_eq!(drain_full_sweep(&source, &state, 230).recorded, 1);
        assert!(!fast(231).multiplier_unread);
        assert_eq!(coverage(), (0, Some(230)));
        assert_eq!(
            count(
                &state,
                "usage_event WHERE producer_ref='from-unseen-regrowth'"
            ),
            1
        );
        assert_eq!(quantity(&state, "output"), 26);
    }

    #[test]
    fn v2_tail_rewind_checks_open_ids_even_when_their_rowids_move() {
        for moved in [false, true] {
            let (_temp, path, conn) = multi_page_tail_store();
            let state = test_state();
            let source = OpenCodeV2Source::at(&path);
            assert!(source.drain(&state, 199, &STOP).unwrap().full);
            let fast = |now| {
                let outcome = source
                    .drain_in_lane(&state, now, &STOP, DrainMode::Fast)
                    .unwrap();
                assert!(!outcome.full);
                outcome.recorded
            };
            assert_eq!(fast(200), 0);
            assert_eq!(source.sweep_probe().tail, Some((3_000, 5_000)));
            assert_eq!(source.sweep_probe().verified, None);

            conn.execute_batch(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<20)
                 INSERT INTO session_message SELECT 'newest-' || i,'newest','user',i+2,201,201,'{}' FROM n;",
            )
            .unwrap();
            assert_eq!(fast(201), 0);
            assert_eq!(source.sweep_probe().tail, Some((3_000, 5_020)));

            conn.execute_batch(
                "DELETE FROM session_message WHERE session_id='newest';
                 INSERT INTO session_message(rowid,id,session_id,type,seq,time_created,time_updated,data)
                     VALUES (5020,'replacement','newest','user',1,201,201,'{}');",
            )
            .unwrap();
            if moved {
                conn.execute_batch(
                    "UPDATE session_message SET rowid=5021 WHERE id='open';
                     INSERT INTO session_message(rowid,id,session_id,type,seq,time_created,time_updated,data)
                         VALUES (4998,'not-open','newest','user',2,201,201,'{}');",
                )
                .unwrap();
            }
            assert_eq!(fast(202), 0);
            // A stable open row bounds replay. A moved one is still checked
            // even though the tail's range needs several pages to reach it.
            assert_eq!(
                source.sweep_probe().tail,
                Some(if moved { (0, 2_000) } else { (3_000, 5_020) })
            );
            assert_eq!(source.sweep_probe().open, 1);
            conn.execute(
                "UPDATE session_message SET data=?1,time_updated=210 WHERE id='open'",
                [payload(110, true).to_string()],
            )
            .unwrap();
            assert_eq!(fast(220), 1);
            assert_eq!(count(&state, "usage_event WHERE producer_ref='open'"), 1);
            assert_eq!(quantity(&state, "output"), 13);
        }
    }

    #[test]
    fn v2_tail_burst_sets_pending_without_degrading_health() {
        use crate::refresher::harness_drain::HarnessSource;
        let (_temp, path, conn) = database();
        insert(&conn, "front", 100, &payload(100, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        source.drain(&state, 200, &STOP).unwrap();
        assert!(source.full_pass_reached_high_water());
        state
            .ordered_write(|tx| {
                tx.execute(
                    "UPDATE source_runtime SET last_success_ms=200 WHERE source_key='broca'",
                    [],
                )
                .map_err(|e| e.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        let gate = || {
            state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT pending_unknown!=0,last_success_ms FROM source_runtime WHERE source_key=?1",
                        [SOURCE_KEY],
                        |row| Ok((row.get::<_, bool>(0)?, row.get::<_, i64>(1)?)),
                    )
                    .map_err(|e| e.to_string())
                })
                .unwrap()
        };
        assert_eq!(gate(), (false, 200));
        let projection = state.public_projection();

        // A burst of appends longer than two tail pages, then a finished call.
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<4500)
             INSERT INTO session_message SELECT 'burst-'||x,'session','user',x+1,150,150,'{}' FROM n",
            [],
        )
        .unwrap();
        insert(&conn, "after-burst", 150, &payload(150, true));
        source.drain_fast(&state, 210, &STOP).unwrap();
        assert_eq!(count(&state, "usage_event"), 1);
        // The tail has not reached the call, so the source is pending, but
        // health reads only the last successful drain.
        assert_eq!(gate(), (true, 200));
        let health = projection.health(210);
        assert_eq!(health.status, "ok", "{:?}", health.degraded_reason);

        source.drain_fast(&state, 220, &STOP).unwrap();
        assert_eq!(gate(), (true, 200));
        assert_eq!(projection.health(220).status, "ok");
        source.drain_fast(&state, 230, &STOP).unwrap();
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='after-burst'"),
            1
        );
        // Caught up, from the sweep's listing on: the flag clears again.
        assert_eq!(gate(), (false, 200));
        assert_eq!(projection.health(230).status, "ok");

        // A sweep over small windows takes several drains. A call that lands
        // while it runs is above its listing, so the drain that completes the
        // sweep leaves the source pending until a tail reads that call.
        opencode_v2::set_sweep_limits_for_tests(Some((256, 4_000)));
        source.require_full_pass();
        let mut tick = 240;
        source.drain(&state, tick, &STOP).unwrap();
        assert!(!source.full_pass_reached_high_water());
        insert(&conn, "during-sweep", 235, &payload(235, true));
        while !source.full_pass_reached_high_water() {
            tick += 10;
            assert!(tick < 1_000, "the sweep did not finish");
            source.drain(&state, tick, &STOP).unwrap();
        }
        opencode_v2::set_sweep_limits_for_tests(None);
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='during-sweep'"),
            0
        );
        assert_eq!(gate(), (true, tick));
        let health = projection.health(tick);
        assert_eq!(health.status, "ok", "{:?}", health.degraded_reason);
        source.drain_fast(&state, tick + 5, &STOP).unwrap();
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='during-sweep'"),
            1
        );
        // That sweep saw the call's newer update time without consuming it,
        // so the flag stays set until the next sweep; the tail has read
        // everything above the sweep's listing, so the sweep's start is the
        // published cutoff meanwhile.
        let covered = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT multiplier_covered_through_ms FROM source_runtime WHERE source_key=?1",
                    [SOURCE_KEY],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap();
        assert_eq!((gate(), covered), ((true, tick), Some(240)));
        assert_eq!(projection.health(tick + 5).status, "ok");
    }

    #[test]
    fn v2_sparse_sweep_bounds_sqlite_work_and_pins_cursor_until_read() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 100, &payload(100, true));
        let state = test_state();
        OpenCodeV2Source::at(&path)
            .drain(&state, 200, &STOP)
            .unwrap();
        let initial = runtime(&state);
        assert_eq!((initial.1, initial.2), (100, 100));
        state
            .ordered_write(|tx| {
                tx.execute_batch(
                    "UPDATE source_runtime SET open_row_floor=NULL WHERE source_key='opencode-v2';
                     UPDATE source_runtime SET last_success_ms=200 WHERE source_key='broca'",
                )
                .map_err(|e| e.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        let projection = state.public_projection();
        let health = projection.health(200);
        assert_eq!(health.status, "ok", "{:?}", health.degraded_reason);
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<100000)
             INSERT INTO session_message
             SELECT 'old-'||x,'session','user',x+1,50,50,'{}' FROM n",
            [],
        )
        .unwrap();
        insert(&conn, "older-finished", 90, &payload(90, true));
        insert(&conn, "unread", 110, &payload(110, true));
        insert(&conn, "latest", 120, &payload(120, true));

        let source = OpenCodeV2Source::at(&path);
        let mut finished = false;
        let mut recorded = 0;
        for tick in 300..400 {
            let outcome = source.drain(&state, tick, &STOP).unwrap();
            assert!(outcome.full);
            assert!(
                outcome.cost.vm_steps < 200_000,
                "one sparse page must not visit all 100,000 rows: {:?}",
                outcome.cost
            );
            recorded += outcome.recorded;
            let saved = runtime(&state);
            assert_eq!(projection.health(tick).status, "ok");
            if recorded == 0 {
                assert_eq!(saved.1, 100, "cursor passed an unread key: {saved:?}");
                assert_eq!(stored_floor(&state), None);
            }
            if tick == 300 {
                assert_eq!(recorded, 0);
                assert!(!source.full_pass_reached_high_water());
            }
            if source.full_pass_reached_high_water() {
                finished = true;
                assert_eq!((saved.1, saved.2), (120, 120));
                break;
            }
        }
        assert!(finished, "the bounded sparse sweep must finish");
        assert_eq!((recorded, count(&state, "usage_event")), (3, 4));
        assert!(stored_floor(&state).is_some());
    }

    #[test]
    fn v2_restart_during_paged_key_list_replays_a_completion_behind_payload_pages() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 100, &payload(100, true));
        let state = test_state();
        OpenCodeV2Source::at(&path)
            .drain(&state, 300, &STOP)
            .unwrap();

        // The reader saves the rowid of the oldest assistant reply still open as
        // a floor, and rereads rows from there after a restart. A row first
        // listed as a user message isn't an open reply, so it doesn't hold the
        // floor down; only the timestamp replay can recover it.
        insert(&conn, "late-finish", 110, &payload(110, false));
        conn.execute(
            "UPDATE session_message SET type='user' WHERE id='late-finish'",
            [],
        )
        .unwrap();
        insert(&conn, "page-one", 150, &payload(150, true));
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<10000)
             INSERT INTO session_message
             SELECT 'user-'||x,'session','user',x+3,200+x,200+x,'{}' FROM n",
            [],
        )
        .unwrap();
        insert(&conn, "page-two", 2_500, &payload(2_500, true));

        let source = OpenCodeV2Source::at(&path);
        let first_payload_at = (11_000..11_016)
            .find(|&now| source.drain(&state, now, &STOP).unwrap().recorded == 1)
            .expect("the first payload page must record its marker");
        assert!(first_payload_at > 11_000, "the key list must span windows");
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='page-one'"),
            1
        );
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='page-two'"),
            0
        );

        // The first payload page has already passed this row's completion time.
        assert_eq!(
            conn.execute(
                "UPDATE session_message SET type='assistant',time_updated=120,
                 data=json_set(data,'$.time.completed',120) WHERE id='late-finish'",
                [],
            )
            .unwrap(),
            1
        );
        assert_eq!(
            source
                .drain(&state, first_payload_at + 1, &STOP)
                .unwrap()
                .recorded,
            1
        );
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='page-two'"),
            1
        );
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='late-finish'"),
            0
        );
        assert!(!source.full_pass_reached_high_water());
        assert!(stored_floor(&state).is_some_and(|floor| floor > 2));
        let saved = runtime(&state);
        drop(source);

        let restarted = OpenCodeV2Source::at(&path);
        let replay = drain_full_sweep(&restarted, &state, 12_000);
        assert_eq!(
            replay.recorded, 1,
            "durable cursor before restart: {saved:?}"
        );
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='late-finish'"),
            1
        );
        assert_eq!(count(&state, "usage_event"), 4);
        assert_eq!((saved.1, saved.2), (100, 10_200));
    }

    #[test]
    fn v2_repro_records_user_to_assistant_change_after_catchup_window() {
        records_completion_after_catchup_window("user");
    }

    #[test]
    fn v2_repro_records_incomplete_assistant_change_after_catchup_window() {
        records_completion_after_catchup_window("assistant");
    }

    fn records_completion_after_catchup_window(initial_type: &str) {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 100, &payload(100, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 300, &STOP).unwrap().recorded, 1);

        insert(&conn, "late-finish", 110, &payload(110, false));
        conn.execute(
            "UPDATE session_message SET type=?1 WHERE id='late-finish'",
            [initial_type],
        )
        .unwrap();
        conn.execute_batch(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<10000)
             INSERT INTO session_message
             SELECT 'user-'||x,'session','user',x+2,200+x,200+x,'{}' FROM n",
        )
        .unwrap();
        insert(&conn, "last-current", 10_200, &payload(10_200, true));

        let late_events = || count(&state, "usage_event WHERE producer_ref='late-finish'");
        source.require_full_pass();
        // The last current key also starts the first catch-up window. Rowid 2
        // is in that window and outside the tail seed.
        assert!((0..16).any(|_| source.drain(&state, 11_000, &STOP).unwrap().recorded == 1));
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='last-current'"),
            1
        );
        assert_eq!(late_events(), 0);
        assert!(!source.full_pass_reached_high_water());
        assert_eq!(
            conn.execute(
                "UPDATE session_message SET type='assistant',time_updated=120,
                 data=json_set(data,'$.time.completed',120) WHERE rowid=2 AND id='late-finish'",
                [],
            )
            .unwrap(),
            1
        );

        drain_full_sweep(&source, &state, 11_001);
        let after_catchup = (late_events(), runtime(&state).1, stored_floor(&state));
        assert!(!source.drain(&state, 11_002, &STOP).unwrap().full);
        let after_tail = late_events();
        drain_full_sweep(&source, &state, 11_001 + FULL_INTERVAL);
        let observed = format!("catch-up (events, cursor, floor)={after_catchup:?}; tail events={after_tail}; next sweep events={}", late_events());
        eprintln!("{initial_type}: {observed}");
        assert_eq!(late_events(), 1, "{observed}");
    }

    #[test]
    fn v2_full_scan_bounds_vm_steps_across_pages_at_one_timestamp() {
        const LIMIT: usize = 64;
        let measure = |pages: usize| {
            let (_temp, path, conn) = database();
            conn.execute(
                "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
                 INSERT INTO session_message SELECT 'tie-'||x,'session','assistant',x,10,10,?2 FROM n",
                params![i64::try_from(LIMIT * pages).unwrap(), payload(10, true).to_string()],
            )
            .unwrap();
            let mut costs = Vec::new();
            let mut progress = None;
            loop {
                let page = opencode_v2::read_page_continuing(
                    &path,
                    &opencode_v2::FullPageRequest {
                        cursor: None,
                        open_row_floor: None,
                        open_row_floor_id: None,
                        cold_start: true,
                        maintenance_through_rowid: None,
                        progress: progress.as_ref(),
                        limit: LIMIT,
                        time_limit: None,
                    },
                    100,
                    &STOP,
                    &|_| opencode_v2::SessionPolicy::default(),
                )
                .unwrap()
                .unwrap();
                assert_eq!(page.messages.len(), LIMIT);
                costs.push(page.cost.vm_steps);
                progress = page.continuation;
                if progress.is_none() {
                    break;
                }
                assert!(costs.len() <= pages, "sweep did not finish");
            }
            assert_eq!(costs.len(), pages);
            costs
        };
        let short = measure(4);
        let long = measure(32);
        let regular_pages = short[1];
        assert!(regular_pages > 100, "must exercise payload reads");
        for costs in [&short, &long] {
            assert!(
                costs[1..costs.len() - 1]
                    .iter()
                    .all(|cost| *cost == regular_pages),
                "resumed pages depend on total history"
            );
        }
        let total = |steps: &[u64]| steps.iter().sum::<u64>();
        println!("V2 SQLite VM steps, interior pages {regular_pages}; total: {} (4 pages), {} (32 pages)",
            total(&short), total(&long));
        assert!(
            total(&long) <= 8 * total(&short),
            "total VM steps grew faster than the rows"
        );
    }

    #[test]
    fn streamed_or_finish_is_not_v2_completion() {
        let (_temp, path, conn) = database();
        let mut data = payload(10, false);
        data["time"]["streamed"] = json!(11);
        insert(&conn, "streaming", 10, &data);
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 0);
        assert_eq!(count(&state, "usage_event"), 0);
        data["time"]["completed"] = json!(110);
        data["tokens"]["output"] = json!(29);
        conn.execute(
            "UPDATE session_message SET data=?1,time_updated=110 WHERE id='streaming'",
            [data.to_string()],
        )
        .unwrap();
        assert_eq!(source.drain(&state, 120, &STOP).unwrap().recorded, 1);
        assert_eq!(quantity(&state, "output"), 29);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    #[test]
    fn v2_quiet_window_crosses_between_drains() {
        let (_temp, path, conn) = database();
        let mut data = payload(10, false);
        data["finish"] = Value::Null;
        insert(&conn, "interrupted", 10, &data);
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        assert_eq!(
            source
                .drain(&state, 10 + QUIET_WINDOW - 1, &STOP)
                .unwrap()
                .recorded,
            0
        );
        assert_eq!(count(&state, "usage_event"), 0);
        assert_eq!(
            source
                .drain(&state, 10 + QUIET_WINDOW, &STOP)
                .unwrap()
                .recorded,
            1
        );
        assert_eq!(quantity(&state, "output"), 13);
        assert!(super::super::harness_drain::step_details(&state).is_empty());
    }

    #[test]
    fn v2_malformed_finish_preserves_usage() {
        let (_temp, path, conn) = database();
        let mut data = payload(10, true);
        data["finish"] = json!({"reason":"stop"});
        insert(&conn, "malformed-finish", 10, &data);
        let state = test_state();
        assert_eq!(
            OpenCodeV2Source::at(path)
                .drain(&state, 100, &STOP)
                .unwrap()
                .recorded,
            1
        );
        assert_eq!(quantity(&state, "output"), 13);
        assert!(super::super::harness_drain::step_details(&state).is_empty());
    }

    #[test]
    fn v2_completion_at_the_cursor_timestamp_is_ingested() {
        let (_temp, path, conn) = database();
        let mut data = payload(10, false);
        data["finish"] = Value::Null;
        insert(&conn, "pending", 10, &data);
        insert(&conn, "done", 20, &payload(20, true));
        let state = test_state();
        assert_eq!(
            OpenCodeV2Source::at(&path)
                .drain(&state, 100, &STOP)
                .unwrap()
                .recorded,
            1
        );
        data["time"]["completed"] = json!(20);
        conn.execute(
            "UPDATE session_message SET time_updated=20,data=?1 WHERE id='pending'",
            [data.to_string()],
        )
        .unwrap();
        assert_eq!(
            OpenCodeV2Source::at(path)
                .drain(&state, 110, &STOP)
                .unwrap()
                .recorded,
            1
        );
        assert_eq!(count(&state, "usage_event"), 2);
    }

    #[test]
    fn v2_copied_history_is_counted_without_pinning_full_or_tail_reads() {
        let (_temp, path, conn) = database();
        insert(&conn, "copied-open", 10, &payload(10, false));
        insert(&conn, "copied-complete", 10, &payload(10, true));
        insert(&conn, "live", 20, &payload(20, true));
        conn.execute("UPDATE session_message SET seq=seq*10", [])
            .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        let through = |session: &str| (session == "session").then_some(20);
        let full = source
            .drain_declared(&state, 20, &STOP, ReadOptions::default(), &through)
            .unwrap();
        assert!(full.full);
        assert_eq!(full.skipped_imported, 2);
        assert_eq!(full.recorded, 1);
        assert_eq!(stored_floor(&state), Some(3));
        assert!(source.cache.lock().unwrap().open.is_empty());
        let (_, consumed, high) = runtime(&state);
        assert_eq!((consumed, high), (20, 20));
        let tail = source
            .drain_declared(&state, 21, &STOP, ReadOptions::default(), &through)
            .unwrap();
        assert!(!tail.full);
        assert_eq!(tail.skipped_imported, 2);
        assert_eq!(tail.recorded, 0);
        assert!(source.cache.lock().unwrap().open.is_empty());
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(quantity(&state, "output"), 13);
        assert_eq!(count(&state, "set_aside_record"), 0);
    }

    #[test]
    fn v2_copy_cutoff_releases_a_previously_open_pending_row() {
        let (_temp, path, conn) = database();
        insert(&conn, "pending", 10, &payload(10, false));
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        source.drain(&state, 10, &STOP).unwrap();
        source.drain(&state, 11, &STOP).unwrap();
        assert_eq!(source.cache.lock().unwrap().open.len(), 1);
        let tail = source
            .drain_declared(&state, 12, &STOP, ReadOptions::default(), &|_| Some(1))
            .unwrap();
        assert!(!tail.full);
        assert_eq!(tail.skipped_imported, 1);
        assert!(source.cache.lock().unwrap().open.is_empty());
        assert_eq!(count(&state, "usage_event"), 0);
    }

    #[test]
    fn v2_interrupted_completion_is_ignored_with_a_counted_skip() {
        let (_temp, path, conn) = database();
        insert(&conn, "interrupted", 10, &payload(10, false));
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        assert_eq!(
            source
                .drain(&state, 10 + QUIET_WINDOW, &STOP)
                .unwrap()
                .recorded,
            1
        );
        let before = snapshot(&state);
        let mut data = payload(10, true);
        data["tokens"]["output"] = json!(1000);
        conn.execute(
            "UPDATE session_message SET data=?1,time_updated=?2",
            params![data.to_string(), QUIET_WINDOW + 20],
        )
        .unwrap();
        let outcome = source.drain(&state, QUIET_WINDOW + 30, &STOP).unwrap();
        assert_eq!(outcome.skipped_recorded, 1);
        assert_eq!(outcome.recorded, 0);
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(snapshot(&state), before);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
        assert!(super::super::harness_drain::step_details(&state).is_empty());
    }

    fn legacy(conn: &Connection) {
        let data = json!({"role":"assistant","agent":"\u{200b}build",
            "providerID":"anthropic","modelID":"claude-sonnet-4","path":{"root":"/original/root"},
            "time":{"created":9,"completed":11},"finish":"stop",
            "tokens":{"input":3,"output":13,"reasoning":17,"cache":{"read":5,"write":7}}});
        conn.execute(
            "INSERT INTO message VALUES ('migrated','session',10,11,?1)",
            [data.to_string()],
        )
        .unwrap();
    }

    #[test]
    fn v2_migrated_copy_with_v1_owner_produces_no_event_or_quarantine() {
        let (_temp, path, conn) = database();
        legacy(&conn);
        insert(&conn, "migrated", 11, &payload(10, true));
        let state = test_state();
        let result = OpenCodeV2Source::at(&path)
            .drain(&state, 100, &STOP)
            .unwrap();
        assert_eq!(result.recorded, 0);
        assert_eq!(result.skipped_legacy, 1);
        assert_eq!(count(&state, "usage_event"), 0);
        super::super::opencode_source::OpenCodeSource::at(path)
            .drain(&state, 100, &STOP)
            .unwrap();
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    #[test]
    fn v2_migrated_copy_after_v1_deletion_keeps_ledger_bytes() {
        let (_temp, path, conn) = database();
        legacy(&conn);
        let state = test_state();
        super::super::opencode_source::OpenCodeSource::at(&path)
            .drain(&state, 100, &STOP)
            .unwrap();
        let before = snapshot(&state);
        conn.execute("DELETE FROM message", []).unwrap();
        insert(&conn, "migrated", 11, &payload(10, true));
        let outcome = OpenCodeV2Source::at(path)
            .drain(&state, 200, &STOP)
            .unwrap();
        assert_eq!(outcome.skipped_recorded, 1);
        assert_eq!(outcome.recorded, 0);
        assert_eq!(snapshot(&state), before);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    #[test]
    fn v2_cursor_and_pending_rows_survive_restarts() {
        let (_temp, path, conn) = database();
        let mut pending = payload(10, false);
        pending["finish"] = Value::Null;
        insert(&conn, "pending", 10, &pending);
        insert(&conn, "done", 50, &payload(50, true));
        let state = test_state();
        super::super::harness_drain::ensure_runtime_row(&state, "opencode").unwrap();
        assert_eq!(
            OpenCodeV2Source::at(&path)
                .drain(&state, 100, &STOP)
                .unwrap()
                .recorded,
            1
        );
        assert_eq!(runtime(&state).1, 50);
        let restarted = OpenCodeV2Source::at(&path);
        let result = restarted.drain(&state, 10 + QUIET_WINDOW, &STOP).unwrap();
        assert_eq!(result.recorded, 1);
        assert_eq!(result.skipped_recorded, 1);
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(runtime(&state).1, 50);
        let before = runtime(&state);
        restarted.drain(&state, 20 + QUIET_WINDOW, &STOP).unwrap();
        assert_eq!(runtime(&state), before);
        let result = OpenCodeV2Source::at(path)
            .drain(&state, 30 + QUIET_WINDOW, &STOP)
            .unwrap();
        assert_eq!(result.recorded, 0);
        // The quiet call below the new floor is no longer rediscovered; only
        // the completed row at the inclusive timestamp boundary is replayed.
        assert_eq!(result.skipped_recorded, 1);
        state
            .with_conn(|conn| {
                let cursor: Option<i64> = conn
                    .query_row(
                        "SELECT consumed_ordinal FROM source_runtime WHERE source_key='opencode'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(cursor, None);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn v2_marker_config_and_health_keep_the_v1_path_unchanged() {
        let (_temp, path, conn) = database();
        legacy(&conn);
        insert(&conn, "new", 10, &payload(10, true));
        conn.execute("DROP TABLE session_v2", []).unwrap();
        let source = OpenCodeV2Source::at(&path);
        let state = test_state();
        let initial_runtime_rows = count(&state, "source_runtime");
        assert!(source.drain(&state, 100, &STOP).unwrap().absent);
        assert_eq!(count(&state, "source_runtime"), initial_runtime_rows);
        assert_eq!(count(&state, "usage_event"), 0);
        super::super::opencode_source::OpenCodeSource::at(&path)
            .drain(&state, 100, &STOP)
            .unwrap();
        assert_eq!(count(&state, "usage_event"), 1);
        conn.execute("CREATE TABLE session_v2(id TEXT PRIMARY KEY)", [])
            .unwrap();
        let mut config = state.desired_config();
        config.harness_ingest.exclude = vec!["opencode".into()];
        state.publish_desired(config, 1);
        state.mark_producer_degraded(SOURCE_KEY, "old failure".into());
        super::super::run_iteration_with_harness(&state, &[], &source, &STOP);
        assert_eq!(count(&state, "usage_event"), 1);
        assert!(state.producer_degraded_reason(SOURCE_KEY).is_none());
        let mut config = state.desired_config();
        config.harness_ingest.exclude.clear();
        state.publish_desired(config, 2);
        super::super::run_iteration_with_harness(&state, &[], &source, &STOP);
        assert_eq!(count(&state, "usage_event"), 2);
        assert!(state.producer_degraded_reason(SOURCE_KEY).is_none());
        conn.execute("DROP TABLE session_message", []).unwrap();
        let restarted = OpenCodeV2Source::at(&path);
        super::super::run_iteration_with_harness(&state, &[], &restarted, &STOP);
        assert!(state.producer_degraded_reason(SOURCE_KEY).is_some());
        conn.execute("DROP TABLE session_v2", []).unwrap();
        super::super::run_iteration_with_harness(&state, &[], &restarted, &STOP);
        assert!(state.producer_degraded_reason(SOURCE_KEY).is_none());
        assert_eq!(count(&state, "source_runtime"), initial_runtime_rows + 1);
    }

    #[test]
    fn v2_set_aside_advances_full_and_tail_past_unreadable_rows() {
        let (_temp, path, conn) = database();
        insert(&conn, "good", 10, &payload(10, true));
        insert(&conn, "malformed", 20, &payload(20, true));
        conn.execute(
            "UPDATE session_message SET data='{bad' WHERE id='malformed'",
            [],
        )
        .unwrap();
        insert(&conn, "overflow", 30, &payload(30, true));
        let mut overflow = payload(30, true);
        overflow["tokens"]["input"] = json!(1_u64 << 63);
        conn.execute(
            "UPDATE session_message SET data=?1 WHERE id='overflow'",
            [overflow.to_string()],
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 1);
        assert_eq!(runtime(&state).1, 30);
        insert(&conn, "blob", 40, &payload(40, true));
        conn.execute(
            "UPDATE session_message SET data=CAST(data AS BLOB) WHERE id='blob'",
            [],
        )
        .unwrap();
        insert(&conn, "tail-good", 50, &payload(50, true));
        assert_eq!(source.drain(&state, 110, &STOP).unwrap().recorded, 1);
        assert_eq!(count(&state, "usage_event"), 2);
        super::super::harness_drain::assert_set_aside(&state, SOURCE_KEY, 3);
        assert_eq!(runtime(&state).1, 30);
        assert_eq!(source.drain(&state, 120, &STOP).unwrap().recorded, 0);
        super::super::harness_drain::assert_set_aside(&state, SOURCE_KEY, 3);
        assert_eq!(state.set_aside_watch().counted(SOURCE_KEY), (3, 2));
        assert_eq!(count(&state, "quarantine_evidence"), 0);
    }

    #[test]
    fn noninteger_opencode_v2_update_time_records_evidence_and_all_good_rows() {
        let (_temp, path, conn) = database();
        for (id, time) in [("before", 10), ("bad", 20), ("after", 30)] {
            insert(&conn, id, time, &payload(time, true));
        }
        conn.execute(
            "UPDATE session_message SET time_updated='unknown' WHERE id='bad'",
            [],
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 2);
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(runtime(&state).1, 30);
        super::super::harness_drain::assert_set_aside(&state, SOURCE_KEY, 1);
        let reason: String = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT reason FROM set_aside_record WHERE locator='session_message:bad'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap();
        assert!(reason.contains("update time"), "{reason}");
    }

    #[test]
    fn v2_only_calls_reach_served_cache_steps_and_sessions_once() {
        let (_temp, path, conn) = database();
        let now = crate::state::now_ms();
        insert(&conn, "completed", now, &payload(now, true));
        insert(
            &conn,
            "interrupted",
            now - QUIET_WINDOW - 1,
            &payload(now, false),
        );
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        super::super::run_iteration_with_harness(&state, &[], &source, &STOP);
        let request = json!({"harness":"opencode","session":"session"});
        let steps =
            crate::ops::dispatch(&state, crate::ops::OP_CACHE_STEPS, request.clone()).unwrap();
        let rows = steps["steps"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        let completed = rows
            .iter()
            .find(|row| row["step_ref"] == "completed")
            .unwrap();
        assert_eq!(completed["finish"], "stop");
        let interrupted = rows
            .iter()
            .find(|row| row["step_ref"] == "interrupted")
            .unwrap();
        assert!(interrupted["finish"].is_null());
        let sessions = crate::ops::dispatch(
            &state,
            crate::ops::OP_CACHE_SESSIONS,
            json!({"harness":"opencode","since_ms":now - 60_000}),
        )
        .unwrap();
        let sessions = sessions["sessions"].as_array().unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0]["session"], "session");
        assert_eq!(sessions[0]["steps"], 2);
        state.rebuild_recent_steps();
        assert_eq!(
            crate::ops::dispatch(&state, crate::ops::OP_CACHE_STEPS, request).unwrap(),
            steps
        );
        let before = snapshot(&state);
        let outcome = source.drain(&state, now + 1, &STOP).unwrap();
        assert_eq!(outcome.recorded, 0);
        assert_eq!(outcome.skipped_recorded, 2);
        assert_eq!(snapshot(&state), before);
    }

    #[test]
    fn v2_idle_vm_work_is_constant_and_tail_never_moves_the_cursor() {
        let measure = |history: i64| {
            let (_temp, path, mut conn) = database();
            let tx = conn.transaction().unwrap();
            tx.execute(
                "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
                INSERT INTO session_message SELECT 'user-'||x,'session','user',x,x,x,'{}' FROM n",
                [history],
            )
            .unwrap();
            tx.commit().unwrap();
            let state = test_state();
            let source = OpenCodeV2Source::at(path);
            let mut now = 100_000;
            loop {
                source.drain(&state, now, &STOP).unwrap();
                now += 1;
                let (_, consumed, high) = runtime(&state);
                if consumed == high {
                    break;
                }
                assert!(now < 100_100);
            }
            source.drain(&state, now, &STOP).unwrap();
            let before = runtime(&state);
            let idle = source.drain(&state, now + 1, &STOP).unwrap();
            assert!(!idle.full);
            // sqlite_master probes scan four schema rows, not message history.
            assert_eq!(idle.cost.fullscan_steps, 4);
            assert!(idle.cost.vm_steps < 500);
            assert_eq!(runtime(&state), before);
            insert(
                &conn,
                "new-assistant",
                history + 1,
                &payload(history + 1, true),
            );
            let new = source.drain(&state, now + 2, &STOP).unwrap();
            assert_eq!(new.recorded, 1);
            assert_eq!(new.cost.fullscan_steps, idle.cost.fullscan_steps);
            assert!(new.cost.vm_steps > idle.cost.vm_steps);
            assert!(new.cost.vm_steps < idle.cost.vm_steps + 150);
            assert_eq!(runtime(&state), before);
            println!(
                "history={history}: idle VM steps={}, new-row VM steps={}",
                idle.cost.vm_steps, new.cost.vm_steps
            );
            idle.cost.vm_steps
        };
        assert_eq!(measure(100), measure(20_000));
    }

    #[test]
    fn v2_failed_tail_discards_the_connection_and_recovers() {
        let (_temp, path, conn) = database();
        insert(&conn, "old", 10, &payload(10, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        source.drain(&state, 100, &STOP).unwrap();
        source.drain_fast(&state, 101, &STOP).unwrap();
        #[cfg(unix)]
        assert!(source.cache.lock().unwrap().reader.is_some());
        #[cfg(windows)]
        assert!(source.cache.lock().unwrap().reader.is_none());
        let schema: String = conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE name='session_message'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        conn.execute("DROP TABLE session_message", []).unwrap();
        assert!(source.drain_fast(&state, 102, &STOP).is_err());
        assert!(source.cache.lock().unwrap().reader.is_none());
        assert_eq!(count(&state, "usage_event"), 1);
        conn.execute_batch(&schema).unwrap();
        insert(&conn, "new", 20, &payload(20, true));
        conn.execute("DROP TABLE session_v2", []).unwrap();
        source.drain_fast(&state, 103, &STOP).unwrap();
        assert_eq!(count(&state, "usage_event"), 1);
        assert!(source.cache.lock().unwrap().reader.is_none());
        read_io::reset_counts();
        source.drain_fast(&state, 104, &STOP).unwrap();
        assert_eq!(read_io::counts(), read_io::Counts::default());
        conn.execute("CREATE TABLE session_v2(id TEXT PRIMARY KEY)", [])
            .unwrap();
        assert_eq!(source.drain(&state, 105, &STOP).unwrap().recorded, 1);
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(runtime(&state), ("new".into(), 20, 20));
    }

    #[test]
    fn v2_full_tick_discards_rowids_when_file_identity_is_unknown() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        source.drain(&state, 100, &STOP).unwrap();
        source.drain_fast(&state, 101, &STOP).unwrap();
        {
            let mut cache = source.cache.lock().unwrap();
            assert!(cache.tail.is_some());
            // Simulate a previously unavailable file identity. Fast cycles must
            // keep the connection; only a full tick may re-inspect the path.
            cache.signature.as_mut().unwrap().forget_identity();
        }
        read_io::reset_counts();
        source.drain_fast(&state, 102, &STOP).unwrap();
        #[cfg(unix)]
        assert_eq!(read_io::counts(), read_io::Counts::default());
        #[cfg(windows)]
        {
            let counts = read_io::counts();
            assert_eq!(counts.connection_opens, 1);
            assert!(counts.statement_prepares > 0);
            assert_eq!(counts.metadata_calls, 0);
        }
        {
            let mut cache = source.cache.lock().unwrap();
            // An obsolete pending row must not survive the full identity check.
            cache.open.insert(
                "old-open".to_owned(),
                TailPending {
                    rowid: i64::MAX,
                    open: true,
                },
            );
        }
        assert!(source.drain(&state, 103, &STOP).unwrap().full);
        let cache = source.cache.lock().unwrap();
        assert_eq!(cache.tail, None);
        assert!(cache.open.is_empty());
        assert_eq!(count(&state, "usage_event"), 1);
    }

    /// OpenCode deletes sessions. When the deleted session held every row at or
    /// above the cursor, the store maximum falls below the cursor while the
    /// front row (and so the lineage) is unchanged. The next full pass must
    /// succeed with no new rows and keep the cursor; a later row stamped above
    /// the old cursor is then recorded exactly once.
    ///
    /// No row with `time_updated` between the remaining maximum and the old
    /// cursor is inserted here. OpenCode stamps `time_updated` at write time,
    /// and the cursor is at most the snapshot maximum, no later than the wall
    /// clock at read time, so a genuine later write lands at or above the
    /// cursor. A backdated row in that gap would only arise from a backwards
    /// clock step or a write that computed its timestamp before waiting on
    /// another process's write lock (the limits the v1 reader documents on its
    /// page cutoff), not from an ordinary OpenCode write, so fabricating one
    /// would not represent the producer.
    #[test]
    fn v2_deleted_session_below_the_cursor_keeps_the_cursor_and_reads_later_rows_once() {
        let (_temp, path, conn) = database();
        let insert_in = |id: &str, session: &str, updated: i64, data: &Value| {
            conn.execute(
                "INSERT INTO session_message VALUES (?1,?2,'assistant',
                (SELECT COALESCE(MAX(seq),0)+1 FROM session_message),?3,?3,?4)",
                params![id, session, updated, data.to_string()],
            )
            .unwrap();
        };
        insert_in("keep-oldest", "keep", 10, &payload(10, true));
        insert_in("keep-mid", "keep", 20, &payload(20, true));
        insert_in("gone-newest", "gone", 40, &payload(40, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);

        let first = source.drain(&state, 100, &STOP).unwrap();
        assert_eq!(first.recorded, 3);
        assert_eq!(runtime(&state), ("keep-oldest".into(), 40, 40));
        assert_eq!(quantity(&state, "output"), 39);

        conn.execute("DELETE FROM session_message WHERE session_id='gone'", [])
            .unwrap();
        // The cursor-versus-maximum check under test lives in the full page
        // read; force full passes so the tail's rowid fallback cannot stand in
        // for it.
        source.require_full_pass();
        let second = source.drain(&state, 200, &STOP).unwrap();
        assert_eq!(second.recorded, 0);
        assert_eq!(second.skipped_recorded, 0);
        assert_eq!(
            runtime(&state),
            ("keep-oldest".into(), 40, 40),
            "the cursor is unchanged"
        );
        assert_eq!(count(&state, "usage_event"), 3);
        assert_eq!(quantity(&state, "output"), 39);

        insert_in("new", "new-session", 50, &payload(50, true));
        source.require_full_pass();
        let third = source.drain(&state, 300, &STOP).unwrap();
        assert_eq!(third.recorded, 1);
        source.require_full_pass();
        let fourth = source.drain(&state, 400, &STOP).unwrap();
        assert_eq!(fourth.recorded, 0);
        assert_eq!(fourth.skipped_recorded, 1);
        let new_rows: i64 = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM usage_event WHERE producer_ref='new'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())
            })
            .unwrap();
        assert_eq!(
            new_rows, 1,
            "the row above the old cursor is recorded exactly once"
        );
        assert_eq!(count(&state, "usage_event"), 4);
        assert_eq!(quantity(&state, "output"), 52);
    }

    #[test]
    fn v2_idle_fast_polls_keep_the_rewind_boundary() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 1);

        let append_users = |rows: std::ops::RangeInclusive<i64>, prefix: &str| {
            for rowid in rows {
                conn.execute(
                    "INSERT INTO session_message(rowid,id,session_id,type,seq,time_created,time_updated,data)
                     VALUES (?1,?2,'session','user',?1,20,20,'{}')",
                    params![rowid, format!("{prefix}-{rowid}")],
                )
                .unwrap();
            }
        };
        set_page_limits_for_tests(Some((20, 0)));
        source.drain_fast(&state, 110, &STOP).unwrap();
        append_users(2..=21, "original");
        source.drain_fast(&state, 120, &STOP).unwrap();
        append_users(22..=41, "original");
        source.drain_fast(&state, 130, &STOP).unwrap();
        for now in 131..131 + i64::try_from(TAIL_ANCHOR_CAP).expect("anchor cap fits i64") {
            source.drain_fast(&state, now, &STOP).unwrap();
        }
        conn.execute("DELETE FROM session_message WHERE rowid > 21", [])
            .unwrap();
        append_users(22..=41, "replacement");
        source.drain_fast(&state, 200, &STOP).unwrap();
        set_page_limits_for_tests(None);

        assert_eq!(source.sweep_probe().tail, Some((1, 41)));
    }

    #[test]
    fn v2_missing_boundary_with_higher_top_rewinds_to_the_first_row() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        insert(&conn, "boundary", 20, &payload(20, true));
        conn.execute(
            "UPDATE session_message SET rowid=20 WHERE id='boundary'",
            [],
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 2);
        set_page_limits_for_tests(Some((1, 0)));
        source.drain_fast(&state, 110, &STOP).unwrap();
        conn.execute("DELETE FROM session_message WHERE id='boundary'", [])
            .unwrap();
        insert(&conn, "replacement", 120, &payload(120, true));
        conn.execute_batch(
            "DELETE FROM session_message WHERE id='first';
             INSERT INTO session_message(rowid,id,session_id,type,seq,time_created,time_updated,data)
             VALUES (21,'higher','session','user',21,121,121,'{}');",
        )
        .unwrap();
        source.drain_fast(&state, 200, &STOP).unwrap();
        set_page_limits_for_tests(None);

        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='replacement'"),
            1
        );
    }

    #[test]
    fn v2_idle_poll_does_not_accept_a_replaced_row_as_a_rewind_anchor() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 1);
        conn.execute_batch(
            "WITH RECURSIVE n(x) AS (SELECT 2 UNION ALL SELECT x+1 FROM n WHERE x<6)
             INSERT INTO session_message SELECT 'user-'||x,'session','user',x,20,20,'{}' FROM n",
        )
        .unwrap();
        set_page_limits_for_tests(Some((2, 0)));
        for now in 110..113 {
            source.drain_fast(&state, now, &STOP).unwrap();
        }
        conn.execute(
            "UPDATE session_message SET id='replacement',type='assistant',time_updated=120,data=?1 WHERE rowid=4",
            [payload(120, true).to_string()],
        )
        .unwrap();
        source.drain_fast(&state, 130, &STOP).unwrap();
        conn.execute_batch(
            "DELETE FROM session_message WHERE rowid>=5;
             INSERT INTO session_message(rowid,id,session_id,type,seq,time_created,time_updated,data)
             VALUES (7,'new-7','session','user',7,140,140,'{}'),(8,'new-8','session','user',8,140,140,'{}');",
        )
        .unwrap();
        source.drain_fast(&state, 150, &STOP).unwrap();
        set_page_limits_for_tests(None);

        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='replacement'"),
            1
        );
    }

    #[test]
    fn v2_stateless_tail_rereads_a_pending_call_at_the_start_boundary() {
        let (_temp, path, conn) = database();
        insert(&conn, "finished", 10, &payload(10, true));
        let page = opencode_v2::read_tail(
            &path,
            &OpenCodeTailRequest {
                after_rowid: Some(1),
                seed_rows: 0,
                seed_at_most: None,
                open_rowids: &[1],
                limit: 1,
            },
            100,
            &STOP,
        )
        .unwrap();

        assert_eq!(page.map_or(0, |read| read.messages.len()), 1);
    }

    #[test]
    fn v2_tail_replay_returns_the_shared_page_boundary_once() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        insert(&conn, "boundary", 20, &payload(20, true));
        let request = TailPageRequest {
            scan: OpenCodeTailRequest {
                after_rowid: Some(1),
                seed_rows: 0,
                seed_at_most: None,
                open_rowids: &[],
                limit: 1,
            },
            replay_target: Some(2),
            previous: &[],
            recent: &[],
            verified: None,
            pending: &Default::default(),
        };
        let page = TailReader::open(&path, &STOP)
            .unwrap()
            .unwrap()
            .read_with_sessions(&path, &request, 100, &STOP, true, &|_| {
                SessionPolicy::default()
            })
            .unwrap()
            .unwrap();

        assert_eq!(page.messages.len(), 1);
    }

    #[test]
    fn v2_full_sweep_does_not_treat_a_moved_front_as_pruned() {
        let (_temp, path, conn) = database();
        insert(&conn, "old-front", 10, &payload(10, true));
        insert(&conn, "new-front", 20, &payload(20, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 2);
        assert_eq!(runtime(&state).0, "old-front");
        source.drain_fast(&state, 110, &STOP).unwrap();
        assert_eq!(source.sweep_probe().tail, Some((0, 2)));

        conn.execute(
            "UPDATE session_message SET rowid=3 WHERE id='old-front'",
            [],
        )
        .unwrap();
        source.require_full_pass();
        source.drain(&state, 200, &STOP).unwrap();

        assert_eq!(runtime(&state).0, "new-front");
        assert_eq!(source.sweep_probe().tail, None);
    }

    #[test]
    fn v2_fast_coverage_stays_pending_when_only_an_evicted_call_is_open() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 1);
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO session_message SELECT 'open-'||x,'session','assistant',x+1,110,110,?2 FROM n",
            params![i64::try_from(OPEN_CAP + 1).unwrap(), payload(110, false).to_string()],
        )
        .unwrap();
        set_page_limits_for_tests(Some((OPEN_CAP + 1, 0)));
        source.drain_fast(&state, 120, &STOP).unwrap();
        assert_eq!(source.sweep_probe().open, OPEN_CAP);

        conn.execute_batch(
            "DELETE FROM session_message WHERE rowid>2 AND rowid<(SELECT MAX(rowid) FROM session_message);
             UPDATE session_message SET type='user' WHERE rowid=(SELECT MAX(rowid) FROM session_message);",
        )
        .unwrap();
        source.drain_fast(&state, 140, &STOP).unwrap();
        set_page_limits_for_tests(None);

        let coverage = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT pending_unknown,multiplier_covered_through_ms FROM source_runtime WHERE source_key=?1",
                    [SOURCE_KEY],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(coverage, (1, None));
    }

    #[test]
    fn v2_rewind_does_not_use_an_open_row_at_the_reused_slot_as_a_floor() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        insert(&conn, "replacement", 20, &payload(20, false));
        let request = TailPageRequest {
            scan: OpenCodeTailRequest {
                after_rowid: Some(3),
                seed_rows: 0,
                seed_at_most: None,
                open_rowids: &[],
                limit: 2,
            },
            replay_target: None,
            previous: &[],
            recent: &[
                SweepMark {
                    rowid: 2,
                    message_id: "before-replacement".into(),
                },
                SweepMark {
                    rowid: 3,
                    message_id: "deleted-boundary".into(),
                },
            ],
            verified: None,
            pending: &[(
                "replacement".into(),
                TailPending {
                    rowid: 2,
                    open: true,
                },
            )]
            .into(),
        };
        let page = TailReader::open(&path, &STOP)
            .unwrap()
            .unwrap()
            .read_with_sessions(&path, &request, 100, &STOP, true, &|_| {
                SessionPolicy::default()
            })
            .unwrap()
            .unwrap();

        assert_eq!(page.start_rowid, 0);
    }

    #[test]
    fn v2_rewind_uses_the_earliest_open_row_not_the_first_pending_key() {
        let (_temp, path, conn) = database();
        insert(&conn, "z-earlier", 10, &payload(10, false));
        insert(&conn, "a-later", 20, &payload(20, false));
        insert(&conn, "replacement", 30, &payload(30, true));
        let pending = [("a-later", 2), ("z-earlier", 1)]
            .map(|(id, rowid)| (id.into(), TailPending { rowid, open: true }))
            .into();
        let request = TailPageRequest {
            scan: OpenCodeTailRequest {
                after_rowid: Some(3),
                seed_rows: 0,
                seed_at_most: None,
                open_rowids: &[],
                limit: 3,
            },
            replay_target: None,
            previous: &[],
            recent: &[SweepMark {
                rowid: 3,
                message_id: "deleted-boundary".into(),
            }],
            verified: None,
            pending: &pending,
        };
        let page = TailReader::open(&path, &STOP)
            .unwrap()
            .unwrap()
            .read_with_sessions(&path, &request, 100, &STOP, true, &|_| {
                SessionPolicy::default()
            })
            .unwrap()
            .unwrap();

        assert_eq!(page.start_rowid, 1);
    }

    #[test]
    fn v2_fast_rewind_leaves_the_position_when_a_known_front_changes() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 1);
        source.drain_fast(&state, 110, &STOP).unwrap();
        assert_eq!(source.sweep_probe().tail, Some((0, 1)));

        conn.execute(
            "UPDATE session_message SET id='new-front' WHERE rowid=1",
            [],
        )
        .unwrap();
        insert(&conn, "after-front", 120, &payload(120, true));
        source.drain_fast(&state, 130, &STOP).unwrap();

        assert_eq!(source.sweep_probe().tail, Some((0, 1)));
        assert_eq!(
            count(&state, "usage_event WHERE producer_ref='after-front'"),
            1
        );
    }

    #[test]
    fn v2_sweep_at_shrink_time_does_not_clear_unknown_coverage() {
        let (_temp, path, conn) = database();
        insert(&conn, "front", 100, &payload(100, true));
        conn.execute_batch(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<32)
             INSERT INTO session_message SELECT 'newest-'||x,'session','user',x+1,100,100,'{}' FROM n",
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        drain_full_sweep(&source, &state, 200);
        source.drain_fast(&state, 201, &STOP).unwrap();
        conn.execute("DELETE FROM session_message WHERE rowid>1", [])
            .unwrap();
        insert(&conn, "regrowth", 210, &payload(210, true));
        source.drain_fast(&state, 220, &STOP).unwrap();

        source.require_full_pass();
        assert_eq!(drain_full_sweep(&source, &state, 220).recorded, 1);
        let pending = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT pending_unknown FROM source_runtime WHERE source_key=?1",
                    [SOURCE_KEY],
                    |row| row.get::<_, i64>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(pending, 1);
    }

    #[test]
    fn v2_contiguous_fast_page_clears_coverage_until_it_catches_up() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 1);
        insert(&conn, "second", 110, &payload(110, true));
        insert(&conn, "third", 110, &payload(110, true));
        set_page_limits_for_tests(Some((1, 0)));
        let recorded = source
            .drain_in_lane(&state, 120, &STOP, DrainMode::Fast)
            .unwrap()
            .recorded;
        set_page_limits_for_tests(None);
        assert_eq!(recorded, 1);

        let covered = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT multiplier_covered_through_ms FROM source_runtime WHERE source_key=?1",
                    [SOURCE_KEY],
                    |row| row.get::<_, Option<i64>>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(covered, None);
    }

    #[test]
    fn v2_open_rows_at_capacity_do_not_block_fast_coverage_after_removal() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 1);
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO session_message SELECT 'open-'||x,'session','assistant',x+1,110,110,?2 FROM n",
            params![i64::try_from(OPEN_CAP).unwrap(), payload(110, false).to_string()],
        )
        .unwrap();
        set_page_limits_for_tests(Some((OPEN_CAP, 0)));
        source.drain_fast(&state, 120, &STOP).unwrap();
        assert_eq!(source.sweep_probe().open, OPEN_CAP);

        conn.execute_batch(
            "DELETE FROM session_message WHERE rowid>1 AND rowid<(SELECT MAX(rowid) FROM session_message);
             UPDATE session_message SET type='user' WHERE rowid=(SELECT MAX(rowid) FROM session_message);",
        )
        .unwrap();
        source.drain_fast(&state, 140, &STOP).unwrap();
        set_page_limits_for_tests(None);

        let coverage = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT pending_unknown,multiplier_covered_through_ms FROM source_runtime WHERE source_key=?1",
                    [SOURCE_KEY],
                    |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<i64>>(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(coverage, (0, Some(100)));
    }

    #[test]
    fn v2_fast_tail_leaves_both_evicted_calls_for_the_full_sweep() {
        let (_temp, path, conn) = database();
        insert(&conn, "first", 10, &payload(10, true));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(source.drain(&state, 100, &STOP).unwrap().recorded, 1);
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO session_message SELECT 'open-'||x,'session','assistant',x+1,110,110,?2 FROM n",
            params![i64::try_from(OPEN_CAP + 2).unwrap(), payload(110, false).to_string()],
        )
        .unwrap();
        set_page_limits_for_tests(Some((OPEN_CAP + 2, 0)));
        source.drain_fast(&state, 120, &STOP).unwrap();
        conn.execute(
            "UPDATE session_message SET time_updated=130,data=?1 WHERE id='open-2'",
            [payload(110, true).to_string()],
        )
        .unwrap();
        source.drain_fast(&state, 140, &STOP).unwrap();
        set_page_limits_for_tests(None);

        let settled = "usage_event WHERE producer_ref='open-2'";
        assert_eq!(count(&state, settled), 0);
        source.require_full_pass();
        drain_full_sweep(&source, &state, 150);
        assert_eq!(count(&state, settled), 1);
    }

    include!("opencode_v2_source_tests.rs");
    include!("refresher/opencode_v2_oracle_tests.rs");
    include!("opencode_v2_compaction_tests.rs");
}
