//! Read-only OpenCode 2 `session_message` usage. The `session_v2` marker is
//! required because OpenCode 1 also created a `session_message` table.

use std::cell::Cell;
use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rusqlite::types::{Value, ValueRef};
use rusqlite::{params, params_from_iter, Connection, OptionalExtension};
use serde::Deserialize;

use super::opencode::{
    OpenCodeCursor, OpenCodeMessage, OpenCodeReadError, OpenCodeScanCost, OpenCodeSessionsCreated,
};
use super::opencode_schema::{
    counted_query_row, in_read_snapshot, readonly_uri, remount_matches,
    session_message_id_at as message_id_at, sessions_created, sqlite_error, with_read_snapshot,
    OpenCodeSetAside, OpenCodeTailRequest, V2_LINEAGE_LOOKUP,
};
use crate::TokenBreakdown;

/// One quiet hour bounds streaming latency without dropping billed calls whose
/// process died before settlement. Recent incomplete token snapshots are not final.
pub const QUIET_WINDOW: i64 = 60 * 60 * 1_000;
/// How long a call that is quiet and has no tokens can still be waited for. A
/// tool can run for hours, and OpenCode writes the tokens only when it ends.
pub const SLEEP_WINDOW: i64 = 24 * 60 * 60 * 1_000;

// Unindexed predicates must only inspect a bounded window of the rowid tree.
const SWEEP_ROWID_WINDOW: i64 = 8_192;
// A maintenance drain can take more lightweight windows, but yields before
// starting another window once it has used this many SQLite instructions.
const MAINTENANCE_VM_STEPS: u64 = 3_000_000;

/// The `type` of a row that OpenCode writes for a summary of a long chat, which
/// it asks a model for itself.
const COMPACTION: &str = "compaction";

/// The `type`s of the rows that hold a model call, as an SQL list. Every other
/// row only marks a position.
macro_rules! call_types {
    () => {
        "('assistant','compaction')"
    };
}

/// The same for a `type` read from a row.
fn holds_call(kind: &str) -> bool {
    kind == "assistant" || kind == COMPACTION
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static SWEEP_LIMITS: std::cell::Cell<Option<(i64, u64)>> = const { std::cell::Cell::new(None) };
}

/// Shrink the sweep's rowid window and per-drain instruction budget on this
/// thread, so a small test store needs as many windows as a large real one.
/// `None` restores the production values.
#[cfg(any(test, feature = "test-support"))]
pub fn set_sweep_limits_for_tests(limits: Option<(i64, u64)>) {
    assert!(limits.is_none_or(|(window, steps)| window > 0 && steps > 0));
    SWEEP_LIMITS.with(|cell| cell.set(limits));
}

fn sweep_rowid_window() -> i64 {
    #[cfg(any(test, feature = "test-support"))]
    if let Some((window, _)) = SWEEP_LIMITS.with(std::cell::Cell::get) {
        return window;
    }
    SWEEP_ROWID_WINDOW
}

fn maintenance_vm_steps() -> u64 {
    #[cfg(any(test, feature = "test-support"))]
    if let Some((_, steps)) = SWEEP_LIMITS.with(std::cell::Cell::get) {
        return steps;
    }
    MAINTENANCE_VM_STEPS
}

/// Per-session finality and copied-history boundary for a shared store.
#[derive(Clone, Copy, Default)]
pub struct SessionPolicy {
    pub settled: bool,
    pub imported_through_seq: Option<u64>,
    /// Another source records the compactions of this session. Their rows then
    /// hold no call: they're neither recorded nor waited for.
    pub skip_compactions: bool,
    /// Fill in [`Page::sessions_created`] for this session.
    pub read_created: bool,
}

#[derive(Debug, Default)]
pub struct Page {
    pub messages: Vec<OpenCodeMessage>,
    /// For the sessions of the completed calls in `messages`, in the same
    /// snapshot. Holds only sessions whose policy asks for it.
    pub sessions_created: OpenCodeSessionsCreated,
    pub set_aside: Vec<OpenCodeSetAside>,
    pub open_rows: Vec<SweepMark<String>>,
    /// Calls without tokens that have been quiet for more than
    /// [`QUIET_WINDOW`] but less than [`SLEEP_WINDOW`]. There is nothing to
    /// record yet, and they don't count as in flight. The caller may look them
    /// up again; a sweep that starts cold also lists those below its cursor.
    pub sleeping_rows: Vec<SweepMark<String>>,
    /// Earliest usage time among open rows on this page, or `None` if there
    /// are no open rows or any open row has no valid creation time.
    pub earliest_open_started_at_ms: Option<i64>,
    pub skipped_legacy: usize,
    pub skipped_imported: usize,
    pub lineage: String,
    pub consumed: i64,
    pub high_water: i64,
    pub front_id: Option<String>,
    pub max_rowid: i64,
    pub start_rowid: i64,
    pub through_rowid: i64,
    /// Identities near a changed tail boundary, oldest first. `None` keeps the
    /// identities from a preceding poll at the same boundary.
    pub tail_recent: Option<Vec<SweepMark<String>>>,
    /// End of the older range being replayed. Keep the target after reaching
    /// it if the forward scan has not yet joined the newest page.
    pub tail_replay_target: Option<i64>,
    /// The top shrank farther than the identities the tail could verify.
    pub tail_shrink_unverified: bool,
    /// An anchored rowid changed; cached rowids from before the replay are unsafe.
    pub rowids_invalidated: bool,
    /// The first message was deleted, but same-file anchors kept the cursor.
    pub front_pruned: bool,
    pub cost: OpenCodeScanCost,
    /// Work spent scanning calls below the timestamp cursor.
    pub below_cursor_cost: OpenCodeScanCost,
    pub open_row_floor: Option<i64>,
    pub open_row_floor_id: Option<String>,
    /// The verified sweep mark after this page: every rowid at or below it
    /// was listed by a completed sweep. During a sweep it is the mark the
    /// sweep started from, if that is still valid; when a sweep completes it
    /// is the highest row at or below the sweep's snapshot. The caller stores
    /// it with the cursor and passes it back to start the next sweep.
    pub verified_mark: Option<SweepMark<String>>,
    /// Calls this page saw change after the sweep listed them. Their
    /// new state is beyond this sweep, so the caller looks them up again by
    /// message id, like rows still in flight, instead of waiting for the next sweep.
    pub recheck_rows: Vec<SweepMark<String>>,
    /// Set on the page that finishes a sweep: when that sweep started. Every
    /// row it listed was read, and each call it saw still in flight or
    /// changed after listing is in `open_rows` or `recheck_rows`. Once the
    /// caller has looked those up again, the tail can bound coverage by
    /// the start times of any rows still open. Unlike
    /// [`SweepCoverage::Completed`], this holds even when the sweep met calls
    /// in flight or rows that changed while it ran.
    pub swept_from_ms: Option<i64>,
    /// The pinned snapshot was read, even if newer rowids appeared during catch-up.
    pub reached_sweep_high_water: bool,
    /// Set on the page that finishes a sweep: a listed row was gone from its
    /// rowid when its turn came, so there is no message to look up again. It was
    /// deleted, or it moved to where only another sweep finds it.
    pub lost_rows: bool,
    pub sweep_coverage: SweepCoverage,
    pub continuation: Option<FullProgress>,
}

impl Page {
    /// Call this in the snapshot that the page was read from.
    fn add_sessions_created(
        &mut self,
        connection: &Connection,
        stop: &AtomicBool,
        sessions: &dyn Fn(&str) -> SessionPolicy,
    ) -> Result<(), OpenCodeReadError> {
        let asked = self
            .messages
            .iter()
            .filter(|message| sessions(&message.session_id).read_created);
        self.sessions_created = sessions_created(connection, asked, &mut self.cost, stop)?;
        Ok(())
    }
}

#[derive(Debug, Default)]
pub enum SweepCoverage {
    #[default]
    Unproven,
    /// This page has not invalidated coverage from a preceding sweep.
    Previous,
    /// The sweep finished its snapshot without unresolved rows.
    Completed { started_at_ms: i64 },
}

/// A rowid and the message id stored there. A stored mark is trusted only if
/// the same message still has that rowid, which rejects a store whose rowids
/// were renumbered since the mark was taken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepMark<Id> {
    pub rowid: i64,
    pub message_id: Id,
}

/// In-memory position within a full sweep. The ledger stores the inclusive
/// timestamp and open-row floor, not the position within a key list.
#[derive(Debug, Clone)]
pub struct FullProgress {
    used_durable_cursor: bool,
    lineage: String,
    lower: i64,
    floor: Option<i64>,
    floor_anchor: Option<SweepMark<String>>,
    oldest_open: Option<i64>,
    catch_up_floor: Option<i64>,
    catch_up_yielded: bool,
    started_at_ms: i64,
    /// The upper rowid of already-listed history, if proved by a mark or floor.
    batch_through_rowid: Option<i64>,
    /// The verified mark this sweep started from, while it remains valid.
    verified: Option<SweepMark<String>>,
    /// Changed rows found since the last page, for [`Page::recheck_rows`].
    recheck: Vec<SweepMark<String>>,
    position: FullPosition,
    scan_max: i64,
    key_chunks: Option<Arc<KeyChunk>>,
    /// Key windows can come from different snapshots. Keep the original
    /// timestamp until catch-up has compared all of them.
    paged_key_list: bool,
    keys: Arc<Vec<FullKey>>,
    malformed_count: usize,
    high_water: i64,
    replay_from: Option<i64>,
    /// Listed update time of the earliest key whose point lookup found no row,
    /// because the row moved or was deleted after the key list was taken.
    missed_from: Option<i64>,
    /// One of those rows was gone or replaced, not just changed in place.
    lost_rows: bool,
    observed_high_water: i64,
    snapshot_observed_high_water: i64,
    /// Set for a sweep that starts cold: the update time from which it also
    /// lists sleeping calls that its cursor and floor have passed.
    sleeping_from: Option<i64>,
}

impl FullProgress {
    /// The inclusive update time a restart may resume from before this pass
    /// finishes. Update times only move forward (the reader already assumes no
    /// backward clock steps), so a row that moved after the key list was taken
    /// now sits at or above its listed time. Resuming at or below the earliest
    /// listed time of a missed key therefore finds that row again.
    fn resume_at(&self) -> i64 {
        let consumed = self.replay_from.unwrap_or(self.lower);
        self.missed_from
            .map_or(consumed, |missed| missed.min(consumed))
    }
}

#[derive(Debug, Clone, Copy)]
enum FullPosition {
    ListCurrent(Option<i64>),
    Malformed(usize),
    OldCalls(Option<i64>),
    Current(usize),
    ListCatchUp { after: Option<i64>, max: i64 },
    CatchUp(usize),
}

#[derive(Debug)]
struct KeyChunk {
    // A continuation can share prior windows without copying a growing list.
    previous: Option<Arc<Self>>,
    keys: Vec<FullKey>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct FullKey {
    // Malformed timestamps are ordered separately before the integer keys.
    updated: Option<i64>,
    rowid: i64,
    /// Whether the row's `type` is one that holds a call.
    call: bool,
}

pub struct FullPageRequest<'a> {
    pub cursor: Option<&'a OpenCodeCursor>,
    pub open_row_floor: Option<i64>,
    pub open_row_floor_id: Option<&'a str>,
    /// A saved floor must resolve on startup, when no active reader can
    /// distinguish an ordinary deletion from an offline compaction.
    pub cold_start: bool,
    /// The verified mark stored by the last completed sweep (see
    /// [`Page::verified_mark`]). Windows at or below it hold history that a
    /// completed sweep has listed, so a drain may batch several of them.
    /// Only the mark decides that; an in-place change seen by an earlier
    /// sweep does not withdraw it.
    pub maintenance_through_rowid: Option<SweepMark<&'a str>>,
    pub progress: Option<&'a FullProgress>,
    pub limit: usize,
    /// How long one read transaction of a repeated sweep may keep starting
    /// work. `None` leaves only the other limits.
    pub time_limit: Option<TimeLimit<'a>>,
}

/// Ends a page by time. While a read transaction is open, OpenCode's SQLite
/// can't reuse its write-ahead log, and the number of SQLite instructions says
/// little about how long a window takes when its pages come from a slow disk.
///
/// The limit applies only to a sweep that starts from a verified mark, which
/// reads known history again. A sweep without a mark reads history for the
/// first time and stops only at the instruction and row limits.
#[derive(Clone, Copy)]
pub struct TimeLimit<'a> {
    /// No further window or page starts once the transaction is this old. The
    /// first one always runs, so every page makes progress.
    pub after: Duration,
    /// A clock that never goes backwards, such as time since process start.
    pub clock: &'a dyn Fn() -> Duration,
}

#[derive(Default)]
pub struct SweepLineage {
    /// The current database file has the same known identity as the cursor's file.
    pub same_file: bool,
    /// Only the device changed. Require the durable message anchors to match
    /// in this page's read transaction before reusing the cursor or rowids.
    pub check_remount: bool,
    /// A file shrink can renumber rowids. Drop the anchors unless they still
    /// match after a front-row deletion.
    pub reset_floor: bool,
}

#[derive(Deserialize)]
struct Message {
    /// Only compactions have one: `running`, then `completed` or `failed`.
    #[serde(default, deserialize_with = "super::lenient::string")]
    status: Option<String>,
    model: Option<Model>,
    agent: Option<String>,
    tokens: Option<Tokens>,
    time: Option<Time>,
    #[serde(default, deserialize_with = "super::lenient::string")]
    finish: Option<String>,
}

#[derive(Deserialize)]
struct Model {
    #[serde(rename = "providerID")]
    provider: String,
    id: String,
}

#[derive(Deserialize)]
struct Time {
    created: Option<serde_json::Value>,
    completed: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct Tokens {
    input: Option<u64>,
    output: Option<u64>,
    reasoning: Option<u64>,
    cache: Option<Cache>,
}

#[derive(Deserialize)]
struct Cache {
    read: Option<u64>,
    write: Option<u64>,
}

fn table_exists(
    connection: &Connection,
    cost: &mut OpenCodeScanCost,
    name: &str,
) -> rusqlite::Result<bool> {
    counted_query_row(
        connection,
        cost,
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [name],
        |row| row.get(0),
    )
}

fn begin_page(
    connection: &Connection,
    stop: &AtomicBool,
    check_marker: bool,
) -> Result<Option<Page>, OpenCodeReadError> {
    let mut page = Page::default();
    if check_marker
        && !table_exists(connection, &mut page.cost, "session_v2")
            .map_err(|e| sqlite_error(stop, "detect OpenCode 2", e))?
    {
        return Ok(None);
    }
    page.front_id = counted_query_row(
        connection,
        &mut page.cost,
        "SELECT id FROM session_message WHERE rowid=(SELECT MIN(rowid) FROM session_message)",
        [],
        |row| row.get(0),
    )
    .optional()
    .map_err(|e| sqlite_error(stop, "read OpenCode 2 front row", e))?;
    page.lineage = page.front_id.clone().unwrap_or_else(|| "empty".into());
    page.max_rowid = counted_query_row(
        connection,
        &mut page.cost,
        "SELECT COALESCE(MAX(rowid),0) FROM session_message",
        [],
        |row| row.get(0),
    )
    .map_err(|e| sqlite_error(stop, "read OpenCode 2 largest rowid", e))?;
    Ok(Some(page))
}

/// Only a full pass moves the durable update-time cursor. Old incomplete rows
/// are revisited even below it: merely aging past the quiet window does not
/// change `time_updated`, including when the reader restarts while they wait.
pub fn read_page(
    path: &Path,
    cursor: Option<&OpenCodeCursor>,
    limit: usize,
    now_ms: i64,
    stop: &AtomicBool,
) -> Result<Option<Page>, OpenCodeReadError> {
    read_page_with_settled_sessions(path, cursor, None, limit, now_ms, stop, &|_| false)
}

/// Read a full page with immediate finality for sessions that can no longer write.
/// Other sessions retain the ordinary quiet window, including unlisted sessions.
pub fn read_page_with_settled_sessions(
    path: &Path,
    cursor: Option<&OpenCodeCursor>,
    open_row_floor: Option<i64>,
    limit: usize,
    now_ms: i64,
    stop: &AtomicBool,
    settled: &dyn Fn(&str) -> bool,
) -> Result<Option<Page>, OpenCodeReadError> {
    read_page_with_sessions(
        path,
        cursor,
        open_row_floor,
        limit,
        now_ms,
        stop,
        &|session| SessionPolicy {
            settled: settled(session),
            ..SessionPolicy::default()
        },
    )
}

/// Read a full page, consuming copied history without emitting or retaining it.
pub fn read_page_with_sessions(
    path: &Path,
    cursor: Option<&OpenCodeCursor>,
    open_row_floor: Option<i64>,
    limit: usize,
    now_ms: i64,
    stop: &AtomicBool,
    sessions: &dyn Fn(&str) -> SessionPolicy,
) -> Result<Option<Page>, OpenCodeReadError> {
    read_page_continuing(
        path,
        &FullPageRequest {
            cursor,
            open_row_floor,
            open_row_floor_id: None,
            cold_start: true,
            maintenance_through_rowid: None,
            progress: None,
            limit,
            time_limit: None,
        },
        now_ms,
        stop,
        sessions,
    )
}

pub fn read_page_continuing(
    path: &Path,
    request: &FullPageRequest<'_>,
    now_ms: i64,
    stop: &AtomicBool,
    sessions: &dyn Fn(&str) -> SessionPolicy,
) -> Result<Option<Page>, OpenCodeReadError> {
    read_page_with_lineage(
        path,
        request,
        SweepLineage::default(),
        now_ms,
        stop,
        sessions,
    )
}

pub fn read_page_with_lineage(
    path: &Path,
    request: &FullPageRequest<'_>,
    lineage: SweepLineage,
    now_ms: i64,
    stop: &AtomicBool,
    sessions: &dyn Fn(&str) -> SessionPolicy,
) -> Result<Option<Page>, OpenCodeReadError> {
    let limit = i64::try_from(request.limit)
        .map_err(|_| "OpenCode 2 page limit exceeds SQLite integer range".to_string())?;
    if limit == 0 {
        return Err("OpenCode 2 page limit is zero".to_string().into());
    }
    with_read_snapshot(path, stop, |connection| {
        let time_limit = request
            .time_limit
            .map(|limit| (limit.clock, (limit.clock)().saturating_add(limit.after)));
        let Some(mut page) = begin_page(connection, stop, true)? else {
            return Ok(None);
        };
        let remount_verified =
            if let Some(cursor) = request.cursor.filter(|_| lineage.check_remount) {
                let floor = request.open_row_floor.zip(request.open_row_floor_id);
                let mark = request
                    .maintenance_through_rowid
                    .as_ref()
                    .map(|mark| (mark.rowid, mark.message_id));
                remount_matches(
                    connection,
                    &mut page.cost,
                    stop,
                    V2_LINEAGE_LOOKUP,
                    cursor,
                    floor.into_iter().chain(mark),
                )?
            } else {
                false
            };
        let remount_rejected = lineage.check_remount && !remount_verified;
        let from_start = FullPageRequest {
            cursor: None,
            open_row_floor: None,
            open_row_floor_id: None,
            cold_start: request.cold_start,
            maintenance_through_rowid: None,
            // A payer wait can leave the old cursor on disk across several
            // pages. Keep progress from a replay that already discarded it.
            progress: request
                .progress
                .filter(|progress| !progress.used_durable_cursor),
            limit: request.limit,
            time_limit: request.time_limit,
        };
        let progress_invalidated = remount_rejected
            && request
                .progress
                .is_some_and(|progress| progress.used_durable_cursor);
        let request = if remount_rejected {
            &from_start
        } else {
            request
        };
        let legacy = table_exists(connection, &mut page.cost, "message")
            .map_err(|e| sqlite_error(stop, "detect OpenCode 1 table", e))?;
        let mut sweep = FullSweep {
            connection,
            legacy,
            now_ms,
            stop,
            sessions,
            time_limit: None,
            started_work: Cell::new(false),
        };
        let lineage_changed = request
            .cursor
            .is_some_and(|cursor| cursor.lineage != page.lineage);
        let pruned = lineage_changed
            && (lineage.same_file || remount_verified)
            && sweep.front_was_pruned(&mut page, request)?;
        let represented = request.cursor.filter(|_| !lineage_changed || pruned);
        let previous = request
            .progress
            .filter(|p| p.lineage == page.lineage || pruned);
        let mut renumbered = false;
        if let Some(previous) = previous {
            // Continuations read a new snapshot. A stable front and high
            // rowid do not prove that the floor row stayed in place.
            for anchor in previous.floor_anchor.iter().chain(&previous.verified) {
                let actual = sweep.floor_id(&mut page.cost, anchor.rowid)?;
                if sweep.anchor_moved(
                    &mut page.cost,
                    anchor.rowid,
                    &anchor.message_id,
                    actual.as_deref(),
                )? {
                    renumbered = true;
                    break;
                }
            }
        }
        let continued = previous.filter(|_| !renumbered);
        let use_floor = !renumbered && (!lineage.reset_floor || pruned);
        let mut progress = if let Some(previous) = continued {
            previous.clone()
        } else {
            let lower = represented.map_or(0, |cursor| cursor.ordinal);
            let mut floor = represented
                .and(request.open_row_floor)
                .filter(|_| use_floor);
            let mut floor_anchor = None;
            if let Some(rowid) = floor {
                let actual = sweep.floor_id(&mut page.cost, rowid)?;
                if let Some(expected) = request.open_row_floor_id {
                    renumbered =
                        sweep.anchor_moved(&mut page.cost, rowid, expected, actual.as_deref())?;
                    floor_anchor = Some(SweepMark {
                        rowid,
                        message_id: expected.to_owned(),
                    });
                } else {
                    // A legacy floor has no ID to distinguish a deletion
                    // from a move. Keep its cold-start fallback.
                    renumbered = actual.is_none() && request.cold_start;
                    floor_anchor = actual.map(|message_id| SweepMark { rowid, message_id });
                }
            }
            let mut verified = None;
            if let Some(mark) = represented
                .and(request.maintenance_through_rowid.as_ref())
                .filter(|_| use_floor && !renumbered)
            {
                let actual = sweep.floor_id(&mut page.cost, mark.rowid)?;
                renumbered = sweep.anchor_moved(
                    &mut page.cost,
                    mark.rowid,
                    mark.message_id,
                    actual.as_deref(),
                )?;
                if !renumbered {
                    verified = Some(SweepMark {
                        rowid: mark.rowid,
                        message_id: mark.message_id.to_owned(),
                    });
                }
            }
            if renumbered {
                floor = None;
                floor_anchor = None;
            }
            FullProgress {
                used_durable_cursor: represented.is_some(),
                lineage: page.lineage.clone(),
                lower,
                floor,
                floor_anchor,
                oldest_open: None,
                catch_up_floor: None,
                catch_up_yielded: false,
                started_at_ms: now_ms,
                // A store upgraded before marks were kept has none until its
                // first completed sweep. Until then, a floor at the largest
                // rowid shows that the previous sweep left nothing unread.
                batch_through_rowid: verified
                    .as_ref()
                    .map(|mark| mark.rowid)
                    .or_else(|| floor.filter(|&rowid| rowid == page.max_rowid)),
                verified,
                recheck: Vec::new(),
                position: FullPosition::ListCurrent(None),
                scan_max: page.max_rowid,
                key_chunks: None,
                paged_key_list: false,
                keys: Arc::new(Vec::new()),
                malformed_count: 0,
                high_water: lower,
                observed_high_water: lower,
                snapshot_observed_high_water: lower,
                sleeping_from: request
                    .cold_start
                    .then(|| now_ms.saturating_sub(SLEEP_WINDOW)),
                replay_from: None,
                missed_from: None,
                lost_rows: false,
            }
        };
        progress.lineage.clone_from(&page.lineage);
        sweep.time_limit = time_limit.filter(|_| progress.verified.is_some());
        page.rowids_invalidated =
            progress_invalidated || renumbered || (lineage_changed && !pruned);
        page.front_pruned = pruned;
        page.consumed = progress.resume_at();
        page.high_water = progress.observed_high_water;
        sweep.read(&mut page, progress, continued.is_some(), limit)?;
        page.add_sessions_created(connection, stop, sessions)?;
        Ok(Some(page))
    })
}

struct FullSweep<'a> {
    connection: &'a Connection,
    legacy: bool,
    now_ms: i64,
    stop: &'a AtomicBool,
    sessions: &'a dyn Fn(&str) -> SessionPolicy,
    /// The clock, and its time from which no further window or page starts.
    time_limit: Option<(&'a dyn Fn() -> Duration, Duration)>,
    /// Whether this page has started a window or a page of rows.
    started_work: Cell<bool>,
}

impl FullSweep<'_> {
    /// Whether another window or page of rows may start, and count it as
    /// started. The first always may: a transaction that is slow to open would
    /// otherwise end every page before it read anything.
    fn may_start(&self) -> bool {
        !self.started_work.replace(true)
            || self.time_limit.is_none_or(|(clock, until)| clock() < until)
    }

    fn front_was_pruned(
        &self,
        page: &mut Page,
        request: &FullPageRequest<'_>,
    ) -> Result<bool, OpenCodeReadError> {
        let Some(cursor) = request.cursor else {
            return Ok(false);
        };
        if page.front_id.is_none()
            || self
                .rowid_for_id(&mut page.cost, &cursor.lineage)?
                .is_some()
        {
            return Ok(false);
        }
        // A missing first message can also be an in-place restore. Keep the
        // cursor only if its other identified rows still occupy their slots.
        let floor = request
            .open_row_floor
            .zip(request.open_row_floor_id)
            .map(|(rowid, message_id)| SweepMark { rowid, message_id });
        let mut matched = false;
        for anchor in floor.iter().chain(&request.maintenance_through_rowid) {
            if self.floor_id(&mut page.cost, anchor.rowid)?.as_deref() != Some(anchor.message_id) {
                return Ok(false);
            }
            matched = true;
        }
        Ok(matched)
    }

    fn anchor_moved(
        &self,
        cost: &mut OpenCodeScanCost,
        rowid: i64,
        expected_id: &str,
        id_at_rowid: Option<&str>,
    ) -> Result<bool, OpenCodeReadError> {
        if id_at_rowid == Some(expected_id) {
            return Ok(false);
        }
        // Without AUTOINCREMENT, SQLite can reuse a deleted max rowid on the
        // next insert. An empty or reused slot is not evidence of renumbering:
        // only the original message surviving at another rowid proves a move.
        self.rowid_for_id(cost, expected_id)
            .map(|current| current.is_some_and(|current| current != rowid))
    }

    fn rowid_for_id(
        &self,
        cost: &mut OpenCodeScanCost,
        id: &str,
    ) -> Result<Option<i64>, OpenCodeReadError> {
        counted_query_row(
            self.connection,
            cost,
            "SELECT rowid FROM session_message WHERE id=?1",
            [id],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .map_err(|error| sqlite_error(self.stop, "locate OpenCode 2 anchor message", error))
    }

    fn floor_id(
        &self,
        cost: &mut OpenCodeScanCost,
        rowid: i64,
    ) -> Result<Option<String>, OpenCodeReadError> {
        message_id_at(self.connection, cost, rowid, self.stop)
    }

    fn highest_row_through(
        &self,
        cost: &mut OpenCodeScanCost,
        rowid: i64,
    ) -> Result<Option<SweepMark<String>>, OpenCodeReadError> {
        counted_query_row(
            self.connection,
            cost,
            "SELECT rowid,id FROM session_message WHERE rowid<=?1 ORDER BY rowid DESC LIMIT 1",
            [rowid],
            |row| {
                Ok(SweepMark {
                    rowid: row.get(0)?,
                    message_id: row.get(1)?,
                })
            },
        )
        .optional()
        .map_err(|error| sqlite_error(self.stop, "read OpenCode 2 sweep mark", error))
    }

    fn first_row_at_or_after(
        &self,
        cost: &mut OpenCodeScanCost,
        rowid: i64,
    ) -> Result<Option<SweepMark<String>>, OpenCodeReadError> {
        counted_query_row(
            self.connection,
            cost,
            "SELECT rowid,id FROM session_message WHERE rowid>=?1 ORDER BY rowid LIMIT 1",
            [rowid],
            |row| {
                Ok(SweepMark {
                    rowid: row.get(0)?,
                    message_id: row.get(1)?,
                })
            },
        )
        .optional()
        .map_err(|error| sqlite_error(self.stop, "read OpenCode 2 next floor row", error))
    }

    fn rowid_window(
        &self,
        cost: &mut OpenCodeScanCost,
        after: Option<i64>,
        floor: Option<i64>,
        max: i64,
    ) -> Result<Option<(i64, i64)>, OpenCodeReadError> {
        let mut start = floor.unwrap_or(i64::MIN);
        if let Some(after) = after {
            if after >= max {
                return Ok(None);
            }
            start = start.max(after + 1);
        }
        // Seek across gaps before taking the next window, so sparse rowids
        // do not require a scan step for every empty range.
        let first: Option<i64> = counted_query_row(
            self.connection,
            cost,
            "SELECT MIN(rowid) FROM session_message WHERE rowid BETWEEN ?1 AND ?2",
            params![start, max],
            |row| row.get(0),
        )
        .map_err(|e| sqlite_error(self.stop, "seek OpenCode 2 sweep window", e))?;
        Ok(first.map(|first| {
            (
                first,
                first.saturating_add(sweep_rowid_window() - 1).min(max),
            )
        }))
    }

    fn list_keys(
        &self,
        page: &mut Page,
        progress: &mut FullProgress,
        after: Option<i64>,
        replay_max: Option<i64>,
        read_new_window: &mut bool,
    ) -> Result<bool, OpenCodeReadError> {
        let max = replay_max.unwrap_or(progress.scan_max);
        let window = self.rowid_window(&mut page.cost, after, None, max)?;
        let keys = if let Some((start, end)) = window {
            // If a mark or floor proved a history boundary, keep a tight
            // bound on windows beyond it. Otherwise, batch key listings
            // without treating their rows as consumed history.
            let historical = progress
                .batch_through_rowid
                .is_some_and(|through| end <= through);
            *read_new_window |= progress.batch_through_rowid.is_some() && !historical;
            self.keys_in_window(
                page,
                progress,
                (start, end),
                replay_max.is_some(),
                historical,
            )?
        } else {
            Vec::new()
        };
        page.high_water = progress.observed_high_water;
        if !keys.is_empty() {
            progress.key_chunks = Some(Arc::new(KeyChunk {
                previous: progress.key_chunks.take(),
                keys,
            }));
        }
        if let Some((_, end)) = window.filter(|&(_, end)| end < max) {
            progress.paged_key_list = true;
            progress.position = if replay_max.is_some() {
                FullPosition::ListCatchUp {
                    after: Some(end),
                    max,
                }
            } else {
                FullPosition::ListCurrent(Some(end))
            };
            return Ok(false);
        }

        let mut keys = Vec::new();
        let mut chunk = progress.key_chunks.take();
        while let Some(current) = chunk {
            match Arc::try_unwrap(current) {
                Ok(mut owned) => {
                    keys.append(&mut owned.keys);
                    chunk = owned.previous;
                }
                Err(shared) => {
                    keys.extend_from_slice(&shared.keys);
                    chunk = shared.previous.clone();
                }
            }
        }
        keys.sort_unstable();
        progress.position = if replay_max.is_some() {
            // A catch-up key can precede the prior replay boundary.
            if let Some(first) = keys.first().and_then(|key| key.updated) {
                progress.replay_from = Some(progress.resume_at().min(first));
            }
            progress.missed_from = None;
            progress.lost_rows = false;
            FullPosition::CatchUp(0)
        } else {
            progress.high_water = progress.observed_high_water;
            progress.malformed_count = keys.partition_point(|key| key.updated.is_none());
            FullPosition::Malformed(0)
        };
        progress.keys = Arc::new(keys);
        Ok(true)
    }

    fn keys_in_window(
        &self,
        page: &mut Page,
        progress: &mut FullProgress,
        (start, end): (i64, i64),
        replaying: bool,
        historical: bool,
    ) -> Result<Vec<FullKey>, OpenCodeReadError> {
        let sleeping_from = progress.sleeping_from.filter(|_| !replaying);
        // List invalid timestamps alongside current keys instead of walking
        // the rowid tree again. Catch-up only compares integer timestamps.
        let sql = if replaying {
            concat!(
                "SELECT time_updated,rowid,type IN ",
                call_types!(),
                ",id FROM session_message
             WHERE rowid BETWEEN ?1 AND ?2 AND typeof(time_updated)='integer' AND time_updated>=?3"
            )
        } else if sleeping_from.is_some() {
            // Below the cursor, only sleeping calls. The payload is read for
            // calls of the last day alone. A compaction never gets a completed
            // time; its status says whether it still runs.
            concat!(
                "SELECT CASE WHEN typeof(time_updated)='integer' THEN time_updated END,rowid,type IN ",
                call_types!(),
                ",id
             FROM session_message WHERE rowid BETWEEN ?1 AND ?2
             AND (time_updated>=?3 OR typeof(time_updated)!='integer'
               OR (time_updated>=?4 AND type IN ",
                call_types!(),
                " AND CASE WHEN json_valid(data)
                   THEN json_extract(data,'$.tokens') IS NULL
                    AND json_extract(data,'$.time.completed') IS NULL
                    AND (type='assistant' OR json_extract(data,'$.status')='running') END))"
            )
        } else {
            concat!(
                "SELECT CASE WHEN typeof(time_updated)='integer' THEN time_updated END,rowid,type IN ",
                call_types!(),
                "
             FROM session_message WHERE rowid BETWEEN ?1 AND ?2
             AND (time_updated>=?3 OR typeof(time_updated)!='integer')"
            )
        };
        let mut statement = self
            .connection
            .prepare(sql)
            .map_err(|e| sqlite_error(self.stop, "prepare OpenCode 2 sweep keys", e))?;
        let mut rows = statement
            .query(params_from_iter(
                [start, end, progress.lower]
                    .into_iter()
                    .chain(sleeping_from),
            ))
            .map_err(|e| sqlite_error(self.stop, "query OpenCode 2 sweep keys", e))?;
        let mut keys = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|e| sqlite_error(self.stop, "step OpenCode 2 sweep keys", e))?
        {
            let key = (|| -> rusqlite::Result<_> {
                Ok(FullKey {
                    updated: row.get(0)?,
                    rowid: row.get(1)?,
                    call: row.get(2)?,
                })
            })()
            .map_err(|e| sqlite_error(self.stop, "read OpenCode 2 sweep key", e))?;
            if sleeping_from.is_some() && key.updated.is_some_and(|at| at < progress.lower) {
                page.sleeping_rows.push(SweepMark {
                    rowid: key.rowid,
                    message_id: row
                        .get(3)
                        .map_err(|e| sqlite_error(self.stop, "read OpenCode 2 sleeping id", e))?,
                });
                continue;
            }
            if let Some(updated) = key.updated {
                progress.observed_high_water = progress.observed_high_water.max(updated);
                if key.rowid <= progress.scan_max {
                    progress.snapshot_observed_high_water =
                        progress.snapshot_observed_high_water.max(updated);
                }
                if replaying
                    && !key.call
                    && updated < progress.high_water
                    && updated >= progress.started_at_ms.saturating_sub(QUIET_WINDOW)
                {
                    // A recent row can become an assistant reply after this
                    // window closes. Keep it inside the next sweep's older-row
                    // scan. A message older than that doesn't turn into a
                    // reply. A sweep that starts from nothing lists the whole
                    // history here, and a floor at its first message would make
                    // the next sweep read all of it a second time.
                    progress.catch_up_floor = Some(
                        progress
                            .catch_up_floor
                            .map_or(key.rowid, |floor| floor.min(key.rowid)),
                    );
                }
                if replaying
                    && key.call
                    && updated > progress.high_water
                    && key.rowid <= progress.scan_max
                {
                    // Changed after this sweep's listing; read it again soon.
                    progress.recheck.push(SweepMark {
                        rowid: key.rowid,
                        message_id: row
                            .get(3)
                            .map_err(|e| sqlite_error(self.stop, "read OpenCode 2 sweep id", e))?,
                    });
                }
            }
            let keep_current =
                !replaying && (key.call || !historical || key.updated != Some(progress.lower));
            let keep_catch_up = replaying
                && key.updated <= Some(progress.high_water)
                && key.call
                && progress.keys.binary_search(&key).is_err();
            if keep_current || keep_catch_up {
                keys.push(key);
            }
        }
        drop(rows);
        page.cost.add_statement(&statement);
        Ok(keys)
    }

    fn read(
        &self,
        page: &mut Page,
        mut progress: FullProgress,
        continued: bool,
        mut remaining: i64,
    ) -> Result<(), OpenCodeReadError> {
        if progress.verified.is_none()
            && (page.max_rowid < progress.scan_max
                || progress
                    .batch_through_rowid
                    .is_some_and(|through| page.max_rowid < through))
        {
            progress.batch_through_rowid = None;
        }
        let mut done;
        let mut read_new_window = false;
        loop {
            if let FullPosition::ListCurrent(after) = progress.position {
                if self.may_start() {
                    self.list_keys(page, &mut progress, after, None, &mut read_new_window)?;
                }
            }
            if let FullPosition::Malformed(offset) = progress.position {
                if offset == progress.malformed_count {
                    progress.position = FullPosition::OldCalls(None);
                } else if self.may_start() {
                    let end = self.read_malformed(page, &progress, offset, &mut remaining)?;
                    progress.position = if end == progress.malformed_count {
                        FullPosition::OldCalls(None)
                    } else {
                        FullPosition::Malformed(end)
                    };
                }
            }
            if let FullPosition::OldCalls(after) = progress.position {
                if remaining > 0 && page.cost.vm_steps < maintenance_vm_steps() && self.may_start()
                {
                    progress.position = self
                        .read_older_window(
                            page,
                            &progress,
                            after,
                            &mut remaining,
                            &mut read_new_window,
                        )?
                        .map_or(FullPosition::Current(progress.malformed_count), |end| {
                            FullPosition::OldCalls(Some(end))
                        });
                }
            }
            done = self.read_current(
                page,
                &mut progress,
                continued,
                &mut remaining,
                &mut read_new_window,
            )?;
            if done
                || remaining == 0
                || read_new_window
                || page.cost.vm_steps >= maintenance_vm_steps()
                || !self.may_start()
            {
                break;
            }
        }
        progress.oldest_open = progress
            .oldest_open
            .into_iter()
            .chain(page.open_rows.iter().map(|row| row.rowid))
            .min();
        page.recheck_rows.append(&mut progress.recheck);
        // A restart must replay the unfinished older scan from the original
        // floor, including when it was missing and all older rows are eligible.
        page.open_row_floor = if matches!(
            progress.position,
            FullPosition::Current(_) | FullPosition::ListCatchUp { .. } | FullPosition::CatchUp(_)
        ) {
            progress
                .oldest_open
                .into_iter()
                .chain(
                    progress
                        .catch_up_floor
                        .filter(|_| done && progress.catch_up_yielded),
                )
                .min()
                .or_else(|| page.front_id.as_ref().map(|_| progress.scan_max))
        } else {
            progress.floor
        };
        if let Some(floor) = page.open_row_floor {
            // A session can be deleted after a page observed its open row.
            // Keep a lower bound at the next surviving row rather than
            // losing the floor and replaying history on restart.
            let next = self.first_row_at_or_after(&mut page.cost, floor.min(page.max_rowid))?;
            page.open_row_floor = next.as_ref().map(|anchor| anchor.rowid);
            page.open_row_floor_id = next.map(|anchor| anchor.message_id);
        }
        if done {
            // An inclusive cursor at the last key would still replay it, but
            // reporting the high water as consumed would hide the pending work.
            page.consumed = progress.missed_from.map_or(progress.high_water, |missed| {
                missed.min(progress.high_water.saturating_sub(1))
            });
            page.through_rowid = progress.scan_max;
            page.lost_rows = progress.lost_rows || page.max_rowid < progress.scan_max;
            page.reached_sweep_high_water = progress.missed_from.is_none()
                && page.consumed >= progress.snapshot_observed_high_water
                && page.max_rowid >= progress.scan_max;
            if progress.oldest_open.is_none() && page.reached_sweep_high_water {
                page.sweep_coverage = SweepCoverage::Completed {
                    started_at_ms: progress.started_at_ms,
                };
            }
            // Every rowid up to the snapshot was listed, so the next sweep
            // may batch them. That holds even when catch-up saw a newer
            // update: the next sweep lists that row by its update time. A
            // shrinking maximum does not invalidate a checked mark.
            if page.max_rowid >= progress.scan_max || progress.verified.is_some() {
                page.verified_mark = self.highest_row_through(&mut page.cost, progress.scan_max)?;
                page.swept_from_ms = Some(progress.started_at_ms);
            }
        } else {
            page.verified_mark.clone_from(&progress.verified);
            // The early windows say nothing about a change to an old row in
            // a later window. Keep the preceding sweep's cutoff until done.
            if progress.oldest_open.is_none() && progress.batch_through_rowid.is_some() {
                page.sweep_coverage = SweepCoverage::Previous;
            }
            progress.catch_up_yielded |= matches!(
                progress.position,
                FullPosition::ListCatchUp { .. } | FullPosition::CatchUp(_)
            );
            page.continuation = Some(progress);
        }
        Ok(())
    }

    fn read_older_window(
        &self,
        page: &mut Page,
        progress: &FullProgress,
        after: Option<i64>,
        remaining: &mut i64,
        read_new_window: &mut bool,
    ) -> Result<Option<i64>, OpenCodeReadError> {
        let mut cost = OpenCodeScanCost::default();
        let window = self.rowid_window(&mut cost, after, progress.floor, progress.scan_max)?;
        let mut resume = None;
        if let Some((start, end)) = window {
            *read_new_window |= progress
                .batch_through_rowid
                .is_none_or(|through| end > through);
            // Without a saved floor, replay completed rows too: a call may
            // have finished while the reader was down. The ledger skips calls
            // it already recorded, so replay need not distinguish those here.
            let sql = concat!(
                "SELECT rowid,id,session_id,time_updated,data,seq,type FROM session_message
                 WHERE rowid BETWEEN ?1 AND ?2 AND type IN ",
                call_types!(),
                "
                    AND typeof(time_updated)='integer' AND time_updated<?4
                 ORDER BY rowid LIMIT ?3"
            );
            let mut statement = self
                .connection
                .prepare(sql)
                .map_err(|e| sqlite_error(self.stop, "prepare OpenCode 2 full batch", e))?;
            let mut rows = statement
                .query(params![start, end, *remaining, progress.lower])
                .map_err(|e| sqlite_error(self.stop, "query OpenCode 2 full batch", e))?;
            let mut last = end;
            while let Some(row) = rows
                .next()
                .map_err(|e| sqlite_error(self.stop, "step OpenCode 2 full batch", e))?
            {
                self.read_row(page, row)?;
                last = row
                    .get(0)
                    .map_err(|e| format!("read OpenCode 2 rowid: {e}"))?;
                *remaining -= 1;
            }
            drop(rows);
            cost.add_statement(&statement);
            let through = if *remaining == 0 { last } else { end };
            resume = (through < progress.scan_max).then_some(through);
        }
        page.below_cursor_cost.add_assign_saturating(&cost);
        page.cost.add_assign_saturating(&cost);
        Ok(resume)
    }

    fn read_malformed(
        &self,
        page: &mut Page,
        progress: &FullProgress,
        offset: usize,
        remaining: &mut i64,
    ) -> Result<usize, OpenCodeReadError> {
        let limit = usize::try_from(*remaining).expect("remaining is bounded by the page limit");
        let end = offset.saturating_add(limit).min(progress.malformed_count);
        if end == offset {
            return Ok(end);
        }
        let mut statement = self
            .connection
            .prepare(
                "SELECT rowid,id,session_id,time_updated,data,seq,type FROM session_message
             WHERE rowid=?1 AND typeof(time_updated)!='integer'",
            )
            .map_err(|e| sqlite_error(self.stop, "prepare OpenCode 2 malformed row", e))?;
        for key in &progress.keys[offset..end] {
            let mut rows = statement
                .query([key.rowid])
                .map_err(|e| sqlite_error(self.stop, "query OpenCode 2 malformed row", e))?;
            if let Some(row) = rows
                .next()
                .map_err(|e| sqlite_error(self.stop, "read OpenCode 2 malformed row", e))?
            {
                self.read_row(page, row)?;
            }
            drop(rows);
            page.cost.add_statement(&statement);
            *remaining -= 1;
        }
        Ok(end)
    }

    fn read_current(
        &self,
        page: &mut Page,
        progress: &mut FullProgress,
        continued: bool,
        remaining: &mut i64,
        read_new_window: &mut bool,
    ) -> Result<bool, OpenCodeReadError> {
        loop {
            let (offset, replaying) = match progress.position {
                FullPosition::Current(offset) => (offset, false),
                FullPosition::CatchUp(offset) => (offset, true),
                FullPosition::ListCatchUp { after, max } => {
                    if page.cost.vm_steps >= maintenance_vm_steps() || !self.may_start() {
                        return Ok(false);
                    }
                    if self.list_keys(page, progress, after, Some(max), read_new_window)? {
                        page.consumed = progress.resume_at();
                        continue;
                    }
                    return Ok(false);
                }
                _ => return Ok(false),
            };
            let limit =
                usize::try_from(*remaining).expect("remaining is bounded by the page limit");
            let end = offset.saturating_add(limit).min(progress.keys.len());
            let keys = &progress.keys[offset..end];
            if !keys.is_empty() && !self.may_start() {
                return Ok(false);
            }
            let missed = self.read_keys(page, keys, &mut progress.lost_rows)?;
            progress.missed_from = progress.missed_from.into_iter().chain(missed).min();
            *remaining -= i64::try_from(keys.len()).expect("the keys fit the page limit");
            if end < progress.keys.len() {
                progress.position = if replaying {
                    FullPosition::CatchUp(end)
                } else {
                    FullPosition::Current(end)
                };
                // With one key window, the first payload page can save its
                // last timestamp for replay. A multi-window list keeps the
                // sweep's original lower bound: resuming at the first page's
                // last key could skip a row that changed behind that page.
                if !progress.paged_key_list {
                    if let Some(last) = keys.last().and_then(|key| key.updated) {
                        progress.replay_from.get_or_insert(last);
                    }
                }
                page.consumed = progress.resume_at();
                return Ok(false);
            }
            // Without advancing the timestamp, a change at or after the
            // lower bound stays visible to the next sweep without catch-up.
            if replaying || !continued || progress.high_water == progress.lower {
                return Ok(true);
            }

            // Earlier pages read older snapshots. Since then a row may have
            // become an assistant reply, or had its update time moved anywhere
            // inside the range this pass has already read. Compare the keys
            // once in bounded windows, starting at the pass's lower bound.
            progress.position = FullPosition::ListCatchUp {
                after: None,
                max: page.max_rowid,
            };
        }
    }

    /// Read the listed calls that still have their listed update time.
    /// Returns the earliest listed update time among keys that found no row, and
    /// sets `lost` if what is at such a rowid now can't be the listed message.
    fn read_keys(
        &self,
        page: &mut Page,
        keys: &[FullKey],
        lost: &mut bool,
    ) -> Result<Option<i64>, OpenCodeReadError> {
        let mut missed = None;
        if !keys.iter().any(|key| key.call) {
            return Ok(missed);
        }
        let mut statement = self
            .connection
            .prepare(concat!(
                "SELECT rowid,id,session_id,time_updated,data,seq,type FROM session_message
             WHERE rowid=?1 AND time_updated=?2 AND type IN ",
                call_types!()
            ))
            .map_err(|e| sqlite_error(self.stop, "prepare OpenCode 2 current row", e))?;
        for key in keys.iter().filter(|key| key.call) {
            let mut rows = statement
                .query(params![key.rowid, key.updated])
                .map_err(|e| sqlite_error(self.stop, "query OpenCode 2 current row", e))?;
            if let Some(row) = rows
                .next()
                .map_err(|e| sqlite_error(self.stop, "read OpenCode 2 current row", e))?
            {
                self.read_row(page, row)?;
            } else {
                // Keys are sorted, so the first miss has the earliest time.
                if let Some(updated) = key.updated {
                    missed.get_or_insert(updated);
                }
                let current = counted_query_row(
                    self.connection,
                    &mut page.cost,
                    "SELECT id,typeof(time_updated)='integer' AND time_updated>?2
                     FROM session_message WHERE rowid=?1",
                    params![key.rowid, key.updated],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
                )
                .optional()
                .map_err(|e| sqlite_error(self.stop, "read OpenCode 2 changed row", e))?;
                // A change in place moves the update time forward. Any other
                // time belongs to a different message.
                *lost |= !current.as_ref().is_some_and(|(_, later)| *later);
                if let Some((message_id, _)) = current {
                    page.recheck_rows.push(SweepMark {
                        rowid: key.rowid,
                        message_id,
                    });
                }
            }
            drop(rows);
            page.cost.add_statement(&statement);
        }
        Ok(missed)
    }

    fn read_row(&self, page: &mut Page, row: &rusqlite::Row<'_>) -> Result<(), OpenCodeReadError> {
        take_row(
            self.connection,
            row,
            self.legacy,
            self.now_ms,
            self.stop,
            page,
            self.sessions,
        )
    }
}

/// How a store can be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreLayout {
    /// It has OpenCode 1's `message` table. An OpenCode 2 store need not have
    /// one, and the OpenCode 1 reader fails on a store without it.
    pub has_v1: bool,
    /// It has only the OpenCode 2 layout, and an index that leads to the rows of
    /// one session in the order of `seq`, so [`read_ended_sessions`] can read it.
    pub reads_single_sessions: bool,
}

/// Whether a unique index on exactly `(session_id, seq)` covers every message.
/// Without a unique `seq`, a page could end between two rows with the same one.
const SESSION_INDEX: &str = "SELECT EXISTS(
    SELECT 1 FROM pragma_index_list('session_message') AS i
    WHERE i.\"unique\"=1 AND i.partial=0
      AND (SELECT group_concat(COALESCE(c.name,'?')) FROM pragma_index_info(i.name) AS c)
          ='session_id,seq')";

/// Opened read-only like every other read here.
pub fn store_layout(path: &Path, stop: &AtomicBool) -> Result<StoreLayout, OpenCodeReadError> {
    with_read_snapshot(path, stop, |connection| {
        let mut cost = OpenCodeScanCost::default();
        (|| {
            let has_v1 = table_exists(connection, &mut cost, "message")?;
            Ok(StoreLayout {
                has_v1,
                reads_single_sessions: !has_v1
                    && table_exists(connection, &mut cost, "session_v2")?
                    && counted_query_row(connection, &mut cost, SESSION_INDEX, [], |row| {
                        row.get(0)
                    })?,
            })
        })()
        .map_err(|e| sqlite_error(stop, "detect OpenCode layouts", e))
    })
}

/// The rows of one session after a `seq`. Only calls bring their data: a user
/// message can hold large attachments.
const SESSION_ROWS: &str = concat!(
    "SELECT rowid,id,session_id,time_updated,CASE WHEN type IN ",
    call_types!(),
    " THEN data END,seq,type FROM session_message
     WHERE session_id=?1 AND seq>?2 ORDER BY seq"
);

/// The last row that was read of a session. The next page starts after it only if
/// the same message is still there; otherwise it's another store.
#[derive(Debug, Clone)]
pub struct SessionPosition {
    /// SQLite can store any type here, and orders them all.
    seq: Value,
    message_id: String,
}

pub struct EndedSessionsRequest<'a> {
    /// Sessions that can no longer write, to be read one after the other.
    pub sessions: &'a [String],
    /// Where the last page ended in the first of them.
    pub position: Option<&'a SessionPosition>,
    /// The page ends at the row that reaches one of these.
    pub limit: usize,
    pub byte_limit: usize,
    pub time_limit: TimeLimit<'a>,
}

#[derive(Debug, Default)]
pub struct EndedSessionsPage {
    /// Only what the rows hold. It says nothing about the rest of the store.
    pub page: Page,
    pub rows: usize,
    /// How many of the requested sessions, from the first, are read to the end.
    pub finished: usize,
    /// Where the page ended in the session after those.
    pub position: Option<SessionPosition>,
    /// The messages that hold a call, whether it has anything to record or not.
    pub call_ids: Vec<String>,
}

/// Read the rows of sessions that have ended, and nothing else of the store. Since
/// no row of such a session changes any more, a page can continue from the last
/// one's position, and reading a session to its end reads all its calls.
/// Requires [`StoreLayout::reads_single_sessions`].
pub fn read_ended_sessions(
    path: &Path,
    request: &EndedSessionsRequest<'_>,
    now_ms: i64,
    stop: &AtomicBool,
    sessions: &dyn Fn(&str) -> SessionPolicy,
) -> Result<EndedSessionsPage, OpenCodeReadError> {
    with_read_snapshot(path, stop, |connection| {
        let clock = request.time_limit.clock;
        let until = clock().saturating_add(request.time_limit.after);
        let mut read = EndedSessionsPage::default();
        let legacy = table_exists(connection, &mut read.page.cost, "message")
            .map_err(|e| sqlite_error(stop, "detect OpenCode 1 table", e))?;
        let mut bytes = 0_usize;
        for session in request.sessions {
            let position = request.position.filter(|_| read.finished == 0);
            let after = session_start(connection, &mut read.page.cost, session, position, stop)?;
            let mut statement = crate::read_io::prepare_cached(connection, SESSION_ROWS)
                .map_err(|e| sqlite_error(stop, "prepare OpenCode 2 session", e))?;
            let mut rows = statement
                .query(params![session, after])
                .map_err(|e| sqlite_error(stop, "query OpenCode 2 session", e))?;
            while let Some(row) = rows
                .next()
                .map_err(|e| sqlite_error(stop, "step OpenCode 2 session", e))?
            {
                let message_id: String = row
                    .get(1)
                    .map_err(|e| sqlite_error(stop, "read OpenCode 2 id", e))?;
                if let Ok(ValueRef::Text(data)) = row.get_ref(4) {
                    bytes = bytes.saturating_add(data.len());
                }
                let kind = row
                    .get::<_, String>(6)
                    .map_err(|e| sqlite_error(stop, "read OpenCode 2 type", e))?;
                if holds_call(&kind) {
                    take_row(
                        connection,
                        row,
                        legacy,
                        now_ms,
                        stop,
                        &mut read.page,
                        sessions,
                    )?;
                    read.call_ids.push(message_id.clone());
                }
                read.rows += 1;
                if read.rows >= request.limit || bytes >= request.byte_limit || clock() >= until {
                    let seq = row
                        .get(5)
                        .map_err(|e| sqlite_error(stop, "read OpenCode 2 sequence", e))?;
                    read.position = Some(SessionPosition { seq, message_id });
                    break;
                }
            }
            drop(rows);
            read.page.cost.add_statement(&statement);
            if read.position.is_some() {
                break;
            }
            read.finished += 1;
            if clock() >= until {
                break;
            }
        }
        read.page.add_sessions_created(connection, stop, sessions)?;
        Ok(read)
    })
}

/// The `seq` after which `session` is to be read. A session without a valid
/// position is read from its first row; OpenCode counts up from zero.
fn session_start(
    connection: &Connection,
    cost: &mut OpenCodeScanCost,
    session: &str,
    position: Option<&SessionPosition>,
    stop: &AtomicBool,
) -> Result<Value, OpenCodeReadError> {
    let from_the_first = Value::Integer(i64::MIN);
    let Some(position) = position else {
        return Ok(from_the_first);
    };
    let there: Option<String> = counted_query_row(
        connection,
        cost,
        "SELECT id FROM session_message WHERE session_id=?1 AND seq=?2",
        params![session, position.seq],
        |row| row.get(0),
    )
    .optional()
    .map_err(|e| sqlite_error(stop, "read OpenCode 2 session position", e))?;
    Ok(if there.as_ref() == Some(&position.message_id) {
        position.seq.clone()
    } else {
        from_the_first
    })
}

/// Distinguish a V2-only store from an unrelated or unreadable database.
pub fn has_only_v2_layout(path: &Path, stop: &AtomicBool) -> Result<bool, OpenCodeReadError> {
    with_read_snapshot(path, stop, |connection| {
        let mut cost = OpenCodeScanCost::default();
        (|| {
            Ok(table_exists(connection, &mut cost, "session_v2")?
                && table_exists(connection, &mut cost, "session_message")?
                && !table_exists(connection, &mut cost, "message")?)
        })()
        .map_err(|e| sqlite_error(stop, "detect OpenCode layouts", e))
    })
}

/// A rowid range plus point lookups for rows still in flight. No update-time
/// query or full table scan runs on this path; idle cost is independent of history.
pub fn read_tail(
    path: &Path,
    request: &OpenCodeTailRequest<'_>,
    now_ms: i64,
    stop: &AtomicBool,
) -> Result<Option<Page>, OpenCodeReadError> {
    with_read_snapshot(path, stop, |connection| {
        read_tail_snapshot(connection, request, None, now_ms, stop, true, &|_| {
            SessionPolicy::default()
        })
    })
}

pub struct TailPageRequest<'a> {
    pub scan: OpenCodeTailRequest<'a>,
    pub replay_target: Option<i64>,
    /// Boundaries already read by a tail, oldest first.
    pub previous: &'a [SweepMark<String>],
    /// Most recent row identities, including the last-read boundary.
    pub recent: &'a [SweepMark<String>],
    pub verified: Option<&'a SweepMark<String>>,
    /// Message ids still to be checked, with their last known rowids.
    pub pending: &'a BTreeMap<String, TailPending>,
}

#[derive(Clone, Copy)]
pub struct TailPending {
    pub rowid: i64,
    /// An actual in-flight call, not just a changed row from a sweep.
    pub open: bool,
}

/// Retain the read-only connection and statements, never the read transaction.
pub struct TailReader {
    connection: Connection,
}

impl TailReader {
    pub fn open(path: &Path, stop: &AtomicBool) -> Result<Option<Self>, OpenCodeReadError> {
        let connection =
            super::sqlite_read::open_read_connection(readonly_uri(path)?, path, "OpenCode 2")?;
        // After an error, the path may name a store without the v2 schema.
        let present = in_read_snapshot(&connection, path, stop, |connection| {
            table_exists(connection, &mut OpenCodeScanCost::default(), "session_v2")
                .map_err(|error| sqlite_error(stop, "detect OpenCode 2", error))
        })?;
        Ok(present.then_some(Self { connection }))
    }

    /// Full ticks check the marker. Fast reads may skip that query only after
    /// a full tick established that this store contains the v2 schema.
    pub fn read(
        &self,
        path: &Path,
        request: &OpenCodeTailRequest<'_>,
        now_ms: i64,
        stop: &AtomicBool,
        check_marker: bool,
    ) -> Result<Option<Page>, OpenCodeReadError> {
        self.read_with_settled_sessions(path, request, now_ms, stop, check_marker, &|_| false)
    }

    /// Read a tail with the same per-session finality as a full page.
    pub fn read_with_settled_sessions(
        &self,
        path: &Path,
        request: &OpenCodeTailRequest<'_>,
        now_ms: i64,
        stop: &AtomicBool,
        check_marker: bool,
        settled: &dyn Fn(&str) -> bool,
    ) -> Result<Option<Page>, OpenCodeReadError> {
        in_read_snapshot(&self.connection, path, stop, |connection| {
            read_tail_snapshot(
                connection,
                request,
                None,
                now_ms,
                stop,
                check_marker,
                &|session| SessionPolicy {
                    settled: settled(session),
                    ..SessionPolicy::default()
                },
            )
        })
    }

    /// Read a tail with the same copied-history and finality rules as a full page.
    pub fn read_with_sessions(
        &self,
        path: &Path,
        request: &TailPageRequest<'_>,
        now_ms: i64,
        stop: &AtomicBool,
        check_marker: bool,
        sessions: &dyn Fn(&str) -> SessionPolicy,
    ) -> Result<Option<Page>, OpenCodeReadError> {
        in_read_snapshot(&self.connection, path, stop, |connection| {
            read_tail_snapshot(
                connection,
                &request.scan,
                Some(request),
                now_ms,
                stop,
                check_marker,
                sessions,
            )
        })
    }
}

fn read_tail_snapshot(
    connection: &Connection,
    request: &OpenCodeTailRequest<'_>,
    anchors: Option<&TailPageRequest<'_>>,
    now_ms: i64,
    stop: &AtomicBool,
    check_marker: bool,
    sessions: &dyn Fn(&str) -> SessionPolicy,
) -> Result<Option<Page>, OpenCodeReadError> {
    let Some(mut page) = begin_page(connection, stop, check_marker)? else {
        return Ok(None);
    };
    page.start_rowid = request.after_rowid.unwrap_or_else(|| {
        let seeded = page.max_rowid.saturating_sub(request.seed_rows).max(0);
        request
            .seed_at_most
            .map_or(seeded, |at_most| seeded.min(at_most.max(0)))
    });
    let mut boundary_unchanged = false;
    if let Some(anchors) = anchors {
        if let Some(boundary) = anchors
            .recent
            .last()
            .filter(|a| Some(a.rowid) == request.after_rowid)
        {
            let current = message_id_at(connection, &mut page.cost, boundary.rowid, stop)?;
            match current.as_deref() {
                Some(id) if id == boundary.message_id => {
                    boundary_unchanged = true;
                }
                None if page.max_rowid == 0 => {}
                None if page.max_rowid < boundary.rowid => {
                    // The smaller top may already contain replacement rows.
                    rewind_tail(connection, &mut page, None, anchors, stop)?;
                }
                _ => {
                    // A gap at the old boundary can hide reuse below it, too.
                    rewind_tail(connection, &mut page, Some(boundary.rowid), anchors, stop)?;
                }
            }
        } else if request.after_rowid.is_none() {
            if let Some(mark) = anchors.verified {
                if message_id_at(connection, &mut page.cost, mark.rowid, stop)?.as_deref()
                    != Some(mark.message_id.as_str())
                {
                    page.start_rowid = 0;
                }
            }
        }
    }
    let active_replay = anchors
        .and_then(|anchors| anchors.replay_target)
        .map(|target| target.min(page.max_rowid));
    let replay_target = active_replay.or_else(|| {
        anchors.and_then(|_| {
            // On a shrink, the deleted top cannot separate the replay from
            // new appends: SQLite can reuse those vacant rowids immediately.
            request
                .after_rowid
                .filter(|&after| page.start_rowid < after)
                .map(|after| after.min(page.max_rowid))
        })
    });
    let limit = i64::try_from(request.limit)
        .map_err(|_| "OpenCode 2 tail limit out of range".to_string())?;
    if limit == 0 {
        return Err("OpenCode 2 tail limit is zero".to_string().into());
    }
    let legacy = table_exists(connection, &mut page.cost, "message")
        .map_err(|e| sqlite_error(stop, "detect OpenCode 1 table", e))?;
    let take = |row: &rusqlite::Row<'_>, page: &mut Page| {
        take_row(connection, row, legacy, now_ms, stop, page, sessions)
    };
    // Range over all types so a run of user rows also advances the tail.
    let mut statement = crate::read_io::prepare_cached(
        connection,
        "SELECT rowid,id,session_id,time_updated,data,seq,type FROM session_message
             WHERE rowid>?1 AND rowid<=?2 ORDER BY rowid LIMIT ?3",
    )
    .map_err(|e| sqlite_error(stop, "prepare OpenCode 2 tail", e))?;
    let mut read_range = |page: &mut Page, start, end| -> Result<i64, OpenCodeReadError> {
        let mut rows = statement
            .query(params![start, end, limit])
            .map_err(|e| sqlite_error(stop, "query OpenCode 2 tail", e))?;
        let mut returned = 0;
        let mut through = end;
        while let Some(row) = rows
            .next()
            .map_err(|e| sqlite_error(stop, "step OpenCode 2 tail", e))?
        {
            returned += 1;
            if returned == request.limit {
                through = row
                    .get(0)
                    .map_err(|e| sqlite_error(stop, "read OpenCode 2 rowid", e))?;
            }
            let kind = row
                .get::<_, String>(6)
                .map_err(|e| sqlite_error(stop, "read OpenCode 2 type", e))?;
            if holds_call(&kind) {
                take(row, page)?;
            }
        }
        Ok(through)
    };
    let start = page.start_rowid;
    let max = page.max_rowid;
    // Let the detection poll cross the old top if there is room. On later
    // polls, stop at the replay target until we reach it, then scan toward
    // the current top to close any gap.
    let replay_end = active_replay
        .filter(|&target| start < target)
        .unwrap_or(max);
    page.through_rowid = read_range(&mut page, start, replay_end)?;
    page.cost.add_statement(&statement);
    let mut top_range = None;
    if let Some(target) = replay_target {
        let oldest = read_tail_top_page(connection, &mut page, limit, stop, take)?;
        top_range = Some((oldest, max));
        if page.through_rowid >= target && oldest <= page.through_rowid.saturating_add(1) {
            page.through_rowid = max;
        } else {
            page.tail_replay_target = Some(target);
        }
    } else if anchors.is_none() {
        page.through_rowid = page.through_rowid.max(start);
    }
    if anchors.is_some() && (!boundary_unchanged || request.after_rowid != Some(page.through_rowid))
    {
        page.tail_recent = Some(read_recent_tail_ids(connection, &mut page, stop)?);
    }
    if let Some(anchors) = anchors {
        read_tail_pending(
            connection,
            &mut page,
            anchors,
            top_range.unwrap_or((1, 0)),
            stop,
            take,
        )?;
    } else if request
        .open_rowids
        .iter()
        .any(|&rowid| rowid <= page.start_rowid)
    {
        let mut lookup = crate::read_io::prepare_cached(
            connection,
            concat!(
                "SELECT rowid,id,session_id,time_updated,data,seq,type FROM session_message
                 WHERE rowid=?1 AND type IN ",
                call_types!()
            ),
        )
        .map_err(|e| sqlite_error(stop, "prepare OpenCode 2 pending lookup", e))?;
        let start = page.start_rowid;
        for rowid in request.open_rowids.iter().filter(|&&id| id <= start) {
            let mut rows = lookup
                .query([rowid])
                .map_err(|e| sqlite_error(stop, "query OpenCode 2 pending row", e))?;
            if let Some(row) = rows
                .next()
                .map_err(|e| sqlite_error(stop, "step OpenCode 2 pending row", e))?
            {
                take(row, &mut page)?;
            }
        }
        page.cost.add_statement(&lookup);
    }
    page.add_sessions_created(connection, stop, sessions)?;
    Ok(Some(page))
}

fn read_tail_top_page(
    connection: &Connection,
    page: &mut Page,
    limit: i64,
    stop: &AtomicBool,
    take: impl Fn(&rusqlite::Row<'_>, &mut Page) -> Result<(), OpenCodeReadError>,
) -> Result<i64, OpenCodeReadError> {
    // SQLite assigns new rowids above the current top, which can change
    // again before we see a shrink. Read from the top, not the replay target.
    let mut statement = crate::read_io::prepare_cached(
        connection,
        "SELECT rowid,id,session_id,time_updated,data,seq,type FROM session_message
         WHERE rowid<=?1 ORDER BY rowid DESC LIMIT ?2",
    )
    .map_err(|e| sqlite_error(stop, "prepare OpenCode 2 top page", e))?;
    let mut oldest = page.max_rowid;
    {
        let mut rows = statement
            .query(params![page.max_rowid, limit])
            .map_err(|e| sqlite_error(stop, "query OpenCode 2 top page", e))?;
        while let Some(row) = rows
            .next()
            .map_err(|e| sqlite_error(stop, "step OpenCode 2 top page", e))?
        {
            oldest = row
                .get(0)
                .map_err(|e| sqlite_error(stop, "read OpenCode 2 rowid", e))?;
            if (oldest <= page.start_rowid || oldest > page.through_rowid)
                && holds_call(
                    &row.get::<_, String>(6)
                        .map_err(|e| sqlite_error(stop, "read OpenCode 2 type", e))?,
                )
            {
                take(row, page)?;
            }
        }
    }
    page.cost.add_statement(&statement);
    Ok(oldest)
}

fn read_recent_tail_ids(
    connection: &Connection,
    page: &mut Page,
    stop: &AtomicBool,
) -> Result<Vec<SweepMark<String>>, OpenCodeReadError> {
    let mut statement = crate::read_io::prepare_cached(
        connection,
        "SELECT rowid,id FROM session_message WHERE rowid>0 AND rowid<=?1 ORDER BY rowid DESC LIMIT 16",
    )
    .map_err(|e| sqlite_error(stop, "prepare OpenCode 2 recent tail ids", e))?;
    let mut recent = statement
        .query_map([page.through_rowid], |row| {
            Ok(SweepMark {
                rowid: row.get(0)?,
                message_id: row.get(1)?,
            })
        })
        .and_then(Iterator::collect::<rusqlite::Result<Vec<_>>>)
        .map_err(|e| sqlite_error(stop, "read OpenCode 2 recent tail ids", e))?;
    page.cost.add_statement(&statement);
    recent.reverse();
    Ok(recent)
}

fn known_tail_anchors<'a>(
    anchors: &TailPageRequest<'a>,
    through: i64,
) -> Vec<&'a SweepMark<String>> {
    let mut known: Vec<_> = anchors
        .recent
        .iter()
        .chain(anchors.previous)
        .chain(anchors.verified)
        .filter(|a| a.rowid <= through)
        .collect();
    known.sort_unstable_by_key(|a| Reverse(a.rowid));
    known.dedup();
    known
}

fn rewind_tail(
    connection: &Connection,
    page: &mut Page,
    mut reused: Option<i64>,
    anchors: &TailPageRequest<'_>,
    stop: &AtomicBool,
) -> Result<(), OpenCodeReadError> {
    let through = reused.map_or(page.max_rowid, |rowid| rowid.saturating_sub(1));
    for anchor in known_tail_anchors(anchors, through) {
        if let Some(id) = message_id_at(connection, &mut page.cost, anchor.rowid, stop)? {
            if id == anchor.message_id {
                page.start_rowid = anchor.rowid;
                return Ok(());
            }
            reused.get_or_insert(anchor.rowid);
        }
    }
    let Some(reused) = reused else {
        // The top shrank, but no surviving anchor identifies where reuse
        // could have begun. Leave coverage pending for a full sweep.
        page.tail_shrink_unverified = true;
        return Ok(());
    };
    let mut floor = None;
    for (id, pending) in anchors.pending {
        if pending.open
            && pending.rowid < reused
            && floor.is_none_or(|floor| pending.rowid < floor)
            && message_id_at(connection, &mut page.cost, pending.rowid, stop)?.as_deref()
                == Some(id.as_str())
        {
            floor = Some(pending.rowid);
        }
    }
    page.start_rowid = floor.unwrap_or(0);
    Ok(())
}

fn read_tail_pending(
    connection: &Connection,
    page: &mut Page,
    anchors: &TailPageRequest<'_>,
    top_range: (i64, i64),
    stop: &AtomicBool,
    take: impl Fn(&rusqlite::Row<'_>, &mut Page) -> Result<(), OpenCodeReadError>,
) -> Result<(), OpenCodeReadError> {
    if anchors.pending.is_empty() {
        return Ok(());
    }
    // Both ranges handled rows inside their pages. The id index finds
    // everything else, including a tracked call at a new rowid.
    let mut lookup = crate::read_io::prepare_cached(
        connection,
        concat!(
            "SELECT rowid,id,session_id,time_updated,data,seq,type FROM session_message
         WHERE id=?1 AND type IN ",
            call_types!(),
            " AND (rowid<=?2 OR rowid>?3)
           AND (rowid<?4 OR rowid>?5)"
        ),
    )
    .map_err(|e| sqlite_error(stop, "prepare OpenCode 2 pending lookup", e))?;
    for id in anchors.pending.keys() {
        let mut rows = lookup
            .query(params![
                id,
                page.start_rowid,
                page.through_rowid,
                top_range.0,
                top_range.1
            ])
            .map_err(|e| sqlite_error(stop, "query OpenCode 2 pending message", e))?;
        if let Some(row) = rows
            .next()
            .map_err(|e| sqlite_error(stop, "step OpenCode 2 pending message", e))?
        {
            take(row, page)?;
        }
    }
    page.cost.add_statement(&lookup);
    Ok(())
}

fn take_row(
    connection: &Connection,
    row: &rusqlite::Row<'_>,
    legacy: bool,
    now_ms: i64,
    stop: &AtomicBool,
    page: &mut Page,
    sessions: &dyn Fn(&str) -> SessionPolicy,
) -> Result<(), OpenCodeReadError> {
    if stop.load(Ordering::Relaxed) {
        return Err(OpenCodeReadError::Stopped);
    }
    let rowid: i64 = row
        .get(0)
        .map_err(|e| sqlite_error(stop, "read OpenCode 2 rowid", e))?;
    let id: String = row
        .get(1)
        .map_err(|e| sqlite_error(stop, "read OpenCode 2 id", e))?;
    let decoded = (|| -> Result<Option<OpenCodeMessage>, String> {
        let session_id: String = row.get(2).map_err(|e| format!("read session: {e}"))?;
        let policy = sessions(&session_id);
        let compaction = row
            .get_ref(6)
            .and_then(|kind| Ok(kind.as_str()? == COMPACTION))
            .map_err(|e| format!("read type: {e}"))?;
        if compaction && policy.skip_compactions {
            return Ok(None);
        }
        let updated_at_ms = row.get(3).map_err(|e| format!("read update time: {e}"))?;
        if let Some(through) = policy.imported_through_seq {
            let seq: i64 = row.get(5).map_err(|e| format!("read sequence: {e}"))?;
            if i128::from(seq) <= i128::from(through) {
                // Copied rows cannot be new spend, even if their data is
                // incomplete or malformed. Do not let them pin an open floor.
                page.skipped_imported += 1;
                return Ok(None);
            }
        }
        let mut bytes = row
            .get::<_, String>(4)
            .map_err(|e| format!("read data: {e}"))?
            .into_bytes();
        let message: Message =
            simd_json::from_slice(&mut bytes).map_err(|e| format!("decode data: {e}"))?;
        let (completed, completed_at_ms) = if compaction {
            // OpenCode stores no time of completion for a compaction. Its last
            // write is the one that ends it, and a fork copies that time too.
            let ended = message.status.as_deref() != Some("running");
            (ended, ended.then_some(updated_at_ms))
        } else {
            let at = message
                .time
                .as_ref()
                .and_then(|time| time.completed.as_ref());
            (
                at.is_some(),
                at.and_then(serde_json::Value::as_i64)
                    .filter(|time| *time >= 0),
            )
        };
        let quiet = now_ms.saturating_sub(updated_at_ms) >= QUIET_WINDOW;
        let created_at_ms =
            || usage_time_ms(message.time.as_ref().and_then(|time| time.created.as_ref()));
        if !completed && !quiet && !policy.settled {
            // In OpenCode v1.18.30, message-updater.ts sets the assistant's
            // time.created at step.started and keeps it when adding usage at
            // step.ended. projector.ts writes that same value to the column
            // and payload. The payload is what determines our usage time.
            let started = created_at_ms().ok();
            page.earliest_open_started_at_ms = if page.open_rows.is_empty() {
                started
            } else {
                page.earliest_open_started_at_ms
                    .zip(started)
                    .map(|(earliest, start)| earliest.min(start))
            };
            page.open_rows.push(SweepMark {
                rowid,
                message_id: id.clone(),
            });
            return Ok(None);
        }
        // A quiet reply keeps the tokens it has: its process died. A compaction
        // gets its tokens only with the write that ends it, and if a running one
        // ever had some, they would be part of a sum that still grows.
        let Some(tokens) = message.tokens.filter(|_| completed || !compaction) else {
            if !completed && !policy.settled && now_ms.saturating_sub(updated_at_ms) < SLEEP_WINDOW
            {
                page.sleeping_rows.push(SweepMark {
                    rowid,
                    message_id: id.clone(),
                });
            }
            return Ok(None);
        };
        // A retained v1 row owns this call, even if the migrated projection
        // has lost coordinates or normalized its finish spelling.
        if legacy
            && counted_query_row(
                connection,
                &mut page.cost,
                "SELECT EXISTS(SELECT 1 FROM message WHERE id=?1)",
                [&id],
                |row| row.get::<_, bool>(0),
            )
            .map_err(|e| format!("check legacy owner: {e}"))?
        {
            page.skipped_legacy += 1;
            return Ok(None);
        }
        let occurred_at_ms = created_at_ms()?;
        if compaction && !matches!(message.status.as_deref(), Some("completed" | "failed")) {
            // The tokens of a state this reader doesn't know may not be final.
            return Err("compaction usage has an unknown status".into());
        }
        // A failed compaction doesn't name its model. A reply always does, and
        // the model of a reply next to the compaction can be another one.
        let (provider_id, model_id) = match message.model {
            Some(model) => (Some(model.provider), Some(model.id)),
            None if compaction => (None, None),
            None => return Err("usage lacks provider/model".into()),
        };
        Ok(Some(OpenCodeMessage {
            id: id.clone(),
            session_id,
            updated_at_ms,
            occurred_at_ms,
            completed_at_ms,
            // V2 assistant data has no root. session_v2.directory/path may
            // move and may name a nested location, not the original worktree.
            project_root: None,
            compaction,
            provider_id,
            model_id,
            agent: message.agent,
            // Only settlement has a producer finish. An aged interrupted call
            // carries no invented finish, even if an intermediate row had one.
            finish: if completed { message.finish } else { None },
            tokens: TokenBreakdown {
                input: tokens.input,
                output: tokens.output,
                reasoning: tokens.reasoning,
                cache_read: tokens.cache.as_ref().and_then(|cache| cache.read),
                cache_write: tokens.cache.as_ref().and_then(|cache| cache.write),
            },
        }))
    })();
    match decoded {
        Ok(Some(message)) => page.messages.push(message),
        Ok(None) => {}
        Err(reason) => page.set_aside.push(OpenCodeSetAside { id, reason }),
    }
    Ok(())
}

fn usage_time_ms(created: Option<&serde_json::Value>) -> Result<i64, &'static str> {
    let created = created
        .ok_or("usage lacks creation time")?
        .as_f64()
        .ok_or("usage creation time is not a number")?;
    if !created.is_finite() || created < 0.0 || created > i64::MAX as f64 {
        return Err("usage creation time is out of range");
    }
    // The finite, nonnegative timestamp was checked against i64's range.
    #[allow(clippy::cast_possible_truncation)]
    let occurred_at_ms = created as i64;
    Ok(occurred_at_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    static STOP: AtomicBool = AtomicBool::new(false);

    fn store(index: &str) -> (tempfile::TempDir, std::path::PathBuf, Connection) {
        let temp = tempfile::TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE session_v2(id TEXT PRIMARY KEY);
             CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                 type TEXT NOT NULL,seq INTEGER NOT NULL,time_created INTEGER NOT NULL,
                 time_updated INTEGER NOT NULL,data TEXT NOT NULL);",
        )
        .unwrap();
        conn.execute_batch(index).unwrap();
        (temp, path, conn)
    }

    const INDEX: &str = "CREATE UNIQUE INDEX by_seq ON session_message(session_id,seq);";

    #[test]
    fn only_a_store_with_a_unique_index_on_the_sessions_reads_single_ones() {
        for (index, single) in [
            (INDEX, true),
            ("", false),
            ("CREATE INDEX i ON session_message(session_id,seq)", false),
            (
                "CREATE UNIQUE INDEX i ON session_message(session_id,seq,type)",
                false,
            ),
            (
                "CREATE UNIQUE INDEX i ON session_message(seq,session_id)",
                false,
            ),
            (
                "CREATE UNIQUE INDEX i ON session_message(session_id,seq) WHERE seq>1",
                false,
            ),
        ] {
            let (_temp, path, conn) = store(index);
            let layout = |has_v1, reads_single_sessions| StoreLayout {
                has_v1,
                reads_single_sessions,
            };
            assert_eq!(
                store_layout(&path, &STOP).unwrap(),
                layout(false, single),
                "{index}"
            );
            conn.execute_batch("CREATE TABLE message(id TEXT)").unwrap();
            assert_eq!(
                store_layout(&path, &STOP).unwrap(),
                layout(true, false),
                "{index}"
            );
        }
    }

    #[test]
    fn the_rows_of_a_session_come_in_order_from_the_index() {
        let (_temp, _path, conn) = store(INDEX);
        // OpenCode has more indexes that begin with the session.
        conn.execute_batch(
            "CREATE INDEX by_type ON session_message(session_id,type,seq);
             CREATE INDEX by_time ON session_message(session_id,time_created,id);",
        )
        .unwrap();
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {SESSION_ROWS}"))
            .unwrap()
            .query_map(params!["s", 1], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            plan,
            ["SEARCH session_message USING INDEX by_seq (session_id=? AND seq>?)"]
        );
    }

    #[test]
    fn a_page_of_ended_sessions_ends_at_each_limit_and_continues_there() {
        let (_temp, path, conn) = store(INDEX);
        for (session, seq) in [("a", 5), ("a", 3), ("a", 9), ("b", 1), ("other", 1)] {
            conn.execute(
                "INSERT INTO session_message VALUES (?1||?2,?1,'assistant',?2,1,1,'{}')",
                params![session, seq],
            )
            .unwrap();
        }
        let sessions = ["a".to_owned(), "b".to_owned()];
        let now = Cell::new(Duration::ZERO);
        let clock = || now.replace(now.get() + Duration::from_secs(1));
        let read =
            |done: usize, position: Option<&SessionPosition>, limits: (usize, usize, u64)| {
                read_ended_sessions(
                    &path,
                    &EndedSessionsRequest {
                        sessions: &sessions[done..],
                        position,
                        limit: limits.0,
                        byte_limit: limits.1,
                        time_limit: TimeLimit {
                            after: Duration::from_secs(limits.2),
                            clock: &clock,
                        },
                    },
                    2,
                    &STOP,
                    &|_| SessionPolicy::default(),
                )
                .unwrap()
            };
        let open = (usize::MAX, usize::MAX, 1_000);
        // Two rows, the four bytes of two rows, or two looks at the clock.
        for limits in [
            (2, open.1, open.2),
            (open.0, 3, open.2),
            (open.0, open.1, 2),
        ] {
            let page = read(0, None, limits);
            assert_eq!(
                (page.call_ids, page.finished),
                (vec!["a3".into(), "a5".into()], 0)
            );
            let rest = read(0, page.position.as_ref(), open);
            assert_eq!(
                (rest.call_ids, rest.finished),
                (vec!["a9".into(), "b1".into()], 2)
            );
            assert!(rest.position.is_none());
        }
        let position = read(0, None, (2, open.1, open.2)).position;
        let position = position.as_ref();
        // The position belongs to the first session only.
        assert_eq!(read(1, None, open).call_ids, ["b1"]);
        // Another store: the message at the position is a different one.
        conn.execute("UPDATE session_message SET id='new' WHERE id='a5'", [])
            .unwrap();
        assert_eq!(read(0, position, open).call_ids, ["a3", "new", "a9", "b1"]);
    }
}
