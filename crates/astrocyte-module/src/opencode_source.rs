//! OpenCode's on-disk SQLite producer and ledger ingest mapping.

use super::forked_copies::{log_skipped, OpenCodeCopies, PageStore};
use super::full_pass_schedule::{read_clock, FullPassSchedule};
use super::harness_drain::DrainMode;
use super::store_picture::{self, PassPicture, StorePicture, UnchangedFront};
use super::thalamus_payer_join::{self, Resolution, WaitQueue, WaitingCall};
use std::collections::{BTreeMap, HashMap};
#[cfg(any(test, feature = "test-support"))]
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::ingest::{EventRecordRequest, RecordDisposition, StepDetail};
use astrocyte_readers::file_identity::{file_identity, same_identity};
#[cfg(test)]
use astrocyte_readers::sessions::opencode::{read_opencode_page, read_opencode_page_with_options};
use astrocyte_readers::sessions::opencode::{
    read_opencode_page_with_list, OpenCodeCursor, OpenCodeMessage, OpenCodePage,
    OpenCodePageOptions, OpenCodeReadError, OpenCodeRowList, OpenCodeScanCost, OpenCodeTailPage,
    OpenCodeTailReader, OpenCodeTailRequest, OpenCodeTotals,
};
use astrocyte_readers::sessions::opencode_v2::SweepMark;
use rusqlite::params;

use crate::refresher::SourceDrainError;
use crate::state::SharedState;

pub(crate) const OPENCODE_SOURCE_KEY: &str = "opencode";
pub(crate) const PAGE_LIMIT: usize = super::harness_drain::PAGE_LIMIT as usize;
/// Rows per page while the store holds history that was never read. Those
/// pages also run between ticks, so each must stay near two seconds and let
/// the fast lane and the other sources in between.
pub(crate) const UNREAD_PAGE_LIMIT: usize = 2_000;

/// Where a reader of one OpenCode store keeps its durable cursor and records
/// its set-aside evidence. Shared by the OpenCode 1 and OpenCode 2 readers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CursorHome {
    /// The user's own store: the cursor lives in the source's own
    /// `source_runtime` row, which the reader creates and removes with the store.
    Runtime(&'static str),
    /// A store another module declared: the cursor is one
    /// `declared_store_cursor` row. The declaring source owns the single
    /// `source_runtime` row for all its stores and records its own success once
    /// its whole pass has committed, so a read never touches that row.
    Declared {
        source_key: &'static str,
        store: String,
        layout: &'static str,
    },
}

pub(crate) struct OpenCodeV2Floor {
    pub rowid: i64,
    pub message_id: Option<String>,
}

pub(crate) struct DurablePosition {
    pub cursor: OpenCodeCursor,
    pub floor: Option<OpenCodeV2Floor>,
    pub mark: Option<SweepMark<String>>,
    pub identity: DurableIdentity,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DurableIdentity {
    Unknown,
    Same,
    DeviceChanged,
    Replaced,
}

impl CursorHome {
    pub(crate) fn joins_payer(&self) -> bool {
        matches!(
            self,
            Self::Declared {
                source_key: super::opencode_thalamus_source::SOURCE_KEY,
                ..
            }
        )
    }

    /// Whether the reader looks for calls that a fork copied. The owner of a
    /// declared store states where copied history ends instead.
    pub(crate) fn finds_copies(&self) -> bool {
        matches!(self, Self::Runtime(_))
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
        astrocyte_readers::read_io::retain_harness_connections() && matches!(self, Self::Runtime(_))
    }

    pub(crate) fn read_position(
        &self,
        state: &SharedState,
        signature: FileSignature,
        previous: Option<FileSignature>,
    ) -> Result<Option<DurablePosition>, String> {
        use rusqlite::OptionalExtension;
        let read = |row: &rusqlite::Row<'_>| {
            Ok((
                row.get::<_, Option<String>>(0)?,
                row.get::<_, Option<i64>>(1)?,
                row.get::<_, Option<i64>>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<i64>>(5)?
                    .zip(row.get::<_, Option<String>>(6)?),
            ))
        };
        let row = state.with_conn(|connection| {
            match self {
                Self::Runtime(key) => connection.query_row(
                    "SELECT lineage,consumed_ordinal,open_row_floor,file_identity,open_row_floor_id,
                     sweep_mark_rowid,sweep_mark_id FROM source_runtime WHERE source_key=?1",
                    [key],
                    read,
                ),
                Self::Declared {
                    source_key,
                    store,
                    layout,
                } => connection.query_row(
                    "SELECT lineage,consumed_ordinal,open_row_floor,file_identity,open_row_floor_id,
                     sweep_mark_rowid,sweep_mark_id FROM declared_store_cursor
                     WHERE source_key=?1 AND store_path=?2 AND layout=?3",
                    params![source_key, store, layout],
                    read,
                ),
            }
            .optional()
            .map_err(|error| format!("read OpenCode durable cursor: {error}"))
        })?;
        let Some((Some(lineage), Some(ordinal), floor, stored_identity, floor_id, mark)) = row
        else {
            return Ok(None);
        };
        let identity = signature.durable_identity(stored_identity.as_deref(), previous);
        if identity == DurableIdentity::Replaced {
            return Ok(None);
        }
        let floor = floor.map(|rowid| OpenCodeV2Floor {
            rowid,
            message_id: floor_id,
        });
        Ok(Some(DurablePosition {
            cursor: OpenCodeCursor { lineage, ordinal },
            floor,
            mark: mark.map(|(rowid, message_id)| SweepMark { rowid, message_id }),
            identity,
        }))
    }

    /// Called in the same transaction, and only when the full cursor commits.
    pub(crate) fn record_open_row_floor_in_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        floor: Option<i64>,
        floor_id: Option<&str>,
        covered_through_ms: Option<i64>,
    ) -> rusqlite::Result<usize> {
        match self {
            Self::Runtime(key) => tx.execute(
                "UPDATE source_runtime SET open_row_floor=?2,open_row_floor_id=?3,
                   multiplier_covered_through_ms=?4 WHERE source_key=?1",
                params![key, floor, floor_id, covered_through_ms],
            ),
            Self::Declared {
                source_key,
                store,
                layout,
            } => tx.execute(
                "UPDATE declared_store_cursor SET open_row_floor=?4,open_row_floor_id=?5
                 WHERE source_key=?1 AND store_path=?2 AND layout=?3",
                params![source_key, store, layout, floor, floor_id],
            ),
        }
    }

    /// Record a committed read in `tx`. For the user's own store, a full page
    /// advances the cursor in the `source_runtime` row and records the success
    /// time, and a tail read records only the success time. For a declared
    /// store, a full page writes its `declared_store_cursor` row and a tail
    /// read writes nothing: the declaring source records its success once its
    /// whole pass has committed. Returns the rows changed, which is 1 unless
    /// the source's runtime row has disappeared.
    pub(crate) fn record_read_in_tx(
        &self,
        tx: &rusqlite::Transaction<'_>,
        cursor: Option<&PageCursor<'_>>,
        recorded_at_ms: i64,
    ) -> rusqlite::Result<usize> {
        match (self, cursor) {
            (Self::Runtime(key), Some(cursor)) => {
                let updated = tx.execute(
                    "UPDATE source_runtime
                     SET lineage=?2,consumed_ordinal=?3,high_water_ordinal=?4,
                         last_success_ms=?5,pending_known=0,pending_unknown=?6,
                          file_identity=COALESCE(?7,file_identity)
                     WHERE source_key=?1",
                    params![
                        key,
                        cursor.lineage,
                        cursor.consumed_ordinal,
                        cursor.high_water_ordinal,
                        recorded_at_ms,
                        i64::from(
                            cursor.has_more
                                || cursor.consumed_ordinal < cursor.high_water_ordinal
                                || cursor.unread_beyond
                        ),
                        cursor.file_identity,
                    ],
                )?;
                if let Some(pass) = cursor.complete_pass.filter(|_| updated == 1) {
                    let ordinal = cursor.consumed_ordinal;
                    store_picture::save_in_tx(tx, key, cursor.lineage, ordinal, pass)?;
                }
                Ok(updated)
            }
            (Self::Runtime(key), None) => tx.execute(
                "UPDATE source_runtime SET last_success_ms=?2 WHERE source_key=?1",
                params![key, recorded_at_ms],
            ),
            (
                Self::Declared {
                    source_key,
                    store,
                    layout,
                },
                Some(cursor),
            ) => tx.execute(
                "INSERT INTO declared_store_cursor
                 (source_key,store_path,layout,lineage,consumed_ordinal,high_water_ordinal,file_identity)
                 VALUES (?1,?2,?3,?4,?5,?6,?7)
                 ON CONFLICT(source_key,store_path,layout) DO UPDATE SET
                     lineage=excluded.lineage,consumed_ordinal=excluded.consumed_ordinal,
                     high_water_ordinal=excluded.high_water_ordinal,
                      file_identity=COALESCE(excluded.file_identity,declared_store_cursor.file_identity)",
                params![
                    source_key,
                    store,
                    layout,
                    cursor.lineage,
                    cursor.consumed_ordinal,
                    cursor.high_water_ordinal,
                    cursor.file_identity,
                ],
            ),
            (Self::Declared { .. }, None) => Ok(1),
        }
    }
}

/// How one drain reads a store. The user's own store reads with the default:
/// the producer's agent name as work class, and the normal wait for calls that
/// have tokens but no completion.
#[derive(Debug, Clone, Copy, Default)]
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
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct SessionOptions<'a> {
    pub work_class: &'a str,
    pub settled: bool,
}

impl ReadOptions<'_> {
    pub(crate) fn session_settled(self, session: &str) -> bool {
        self.settled
            || self
                .sessions
                .and_then(|sessions| sessions.get(session))
                .is_some_and(|options| options.settled)
    }

    pub(crate) fn stamp(self, mut request: EventRecordRequest) -> EventRecordRequest {
        if let Some(sessions) = self.sessions {
            // A declared shared store belongs to Thalamus's server. The
            // session listing names owners, not which calls are managed.
            request.runner = Some("thalamus".into());
            request.work_class = request
                .session
                .as_deref()
                .and_then(|session| sessions.get(session))
                .map(|options| options.work_class.to_owned());
            request
        } else {
            stamp_work_class(request, self.work_class)
        }
    }
}

/// When each kind of read runs. See `OpenCodeSource` for the design these
/// numbers tune.
#[derive(Debug, Clone, Copy)]
struct OpenCodeCadence {
    /// The shortest time between two full passes, on the drain's
    /// `recorded_at_ms` clock. `FullPassSchedule` waits longer where a pass is
    /// costly. Together they bound how late the tail's blind spots are caught.
    full_pass_interval_ms: i64,
    /// An open row is re-read by rowid until it has gone this long without an
    /// update. OpenCode leaves rows open forever when its process dies
    /// mid-turn; after this the full pass alone is responsible for them.
    open_row_ttl_ms: i64,
    /// The first tail read in a process starts this many rowids below the
    /// largest one, so rows written just before the process started, and
    /// rows still open then, are watched too.
    seed_rows: i64,
    /// At most this many open rows are re-read per tick. The oldest rowids
    /// are dropped first and left to the full pass.
    open_row_cap: usize,
}

/// Measured in production on 2026-09-23 with a 60 s refresher tick, reading
/// the whole 25 GB, 1.28 million-message store every tick cost about 0.7 s of
/// CPU (release build) and 21.8 million SQLite VM steps, because
/// `time_updated` has no index. A full pass every hour keeps that cost to
/// about 0.02% of a core. That store was in the system's file cache; where a
/// pass reads slowly, it runs less often.
const PRODUCTION_CADENCE: OpenCodeCadence = OpenCodeCadence {
    full_pass_interval_ms: 60 * 60 * 1000,
    open_row_ttl_ms: 24 * 60 * 60 * 1000,
    seed_rows: 2_000,
    open_row_cap: 4_096,
};

/// How a drain read OpenCode's database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenCodePass {
    /// New rows and open rows were read by rowid. The durable cursor did not
    /// move.
    Tail,
    /// One page was read from the durable `time_updated` cursor.
    Full,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct OpenCodeDrainOutcome {
    /// How the database was read; `None` when it was not read at all.
    pub pass: Option<OpenCodePass>,
    pub root_absent: bool,
    pub raw: OpenCodeTotals,
    pub raw_after_cursor: OpenCodeTotals,
    pub emitted: OpenCodeTotals,
    pub emitted_after_cursor: OpenCodeTotals,
    pub rows_recorded: usize,
    pub exact_redeliveries: usize,
    pub quarantined_redeliveries: usize,
    /// Calls not recorded because a fork copied them from another session whose
    /// copy is already recorded.
    pub copies_skipped: usize,
    pub consumed_ordinal: Option<i64>,
    pub high_water_ordinal: Option<i64>,
    /// SQLite work this drain did against OpenCode's database.
    pub cost: OpenCodeScanCost,
    /// How long a full pass spent reading its page.
    #[cfg(test)]
    pub read_time: std::time::Duration,
}

#[derive(Debug, Clone)]
enum OpenCodeRoot {
    Path(PathBuf),
    Unresolved(String),
}

fn compare_file_identities(current: (u64, u64), previous: (u64, u64)) -> DurableIdentity {
    if current.1 != previous.1 {
        DurableIdentity::Replaced
    } else if current.0 != previous.0 {
        DurableIdentity::DeviceChanged
    } else {
        DurableIdentity::Same
    }
}

fn decode_file_identity(key: &str) -> Option<(u64, u64)> {
    let (device, inode) = key.split_once(':')?;
    let parse = |digits: &str| {
        (digits.len() == 16
            && digits
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')))
        .then(|| u64::from_str_radix(digits, 16).ok())
        .flatten()
    };
    Some((parse(device)?, parse(inode)?))
}

/// The database file's identity and size. Comparing the first row's message
/// ID can still detect an overwrite that leaves the file identity unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileSignature {
    identity: Option<(u64, u64)>,
    db_len: u64,
}

impl FileSignature {
    pub(crate) fn capture(database: &fs::File, metadata: &fs::Metadata) -> Self {
        Self {
            identity: file_identity(database, metadata),
            db_len: metadata.len(),
        }
    }

    /// Rowids and the open connection cannot be trusted after a replacement
    /// or shrink. A SQLite VACUUM can shrink a file in place, so a shrink alone
    /// does not reset the time cursor and replay history.
    pub(crate) fn replaces(&self, previous: &Self) -> bool {
        !same_identity(self.identity, previous.identity) || self.shrank(previous)
    }

    pub(crate) fn shrank(&self, previous: &Self) -> bool {
        self.db_len < previous.db_len
    }

    pub(crate) fn identity_changed(&self, previous: &Self) -> bool {
        matches!((self.identity, previous.identity), (Some(current), Some(previous)) if current != previous)
    }

    fn durable_identity(&self, stored: Option<&str>, previous: Option<Self>) -> DurableIdentity {
        use DurableIdentity::{DeviceChanged, Replaced, Unknown};
        let Some(current) = self.identity else {
            return Unknown;
        };
        let stored = stored.map_or(Unknown, |key| {
            decode_file_identity(key).map_or(Replaced, |old| compare_file_identities(current, old))
        });
        let cached = previous
            .and_then(|sig| sig.identity)
            .map_or(Unknown, |old| compare_file_identities(current, old));
        // A mount can get a different device number after reboot or remount.
        // That invalidates the open handle, but matching inodes let the next
        // read snapshot test the saved message anchors before replaying history.
        match (stored, cached) {
            (Replaced, _) | (_, Replaced) => Replaced,
            (DeviceChanged, _) | (_, DeviceChanged) => DeviceChanged,
            (stored, _) => stored,
        }
    }

    pub(crate) fn identity_key(&self) -> Option<String> {
        // Unix and Windows can use all 64 bits of either component; SQLite's
        // INTEGER is signed. Fixed-width hex preserves both numbers.
        self.identity
            .map(|(device, inode)| format!("{device:016x}:{inode:016x}"))
    }

    #[cfg(test)]
    pub(crate) fn simulate_shrink(&mut self) {
        self.db_len = u64::MAX;
    }

    #[cfg(test)]
    pub(crate) fn forget_identity(&mut self) {
        self.identity = None;
    }

    #[cfg(all(test, any(unix, windows)))]
    pub(crate) fn change_device_for_test(&mut self) {
        let (device, inode) = self.identity.unwrap();
        self.identity = Some((device ^ 1, inode));
    }
}

/// Process-local read state. None of it is durable: a restart starts with a
/// full pass from the durable cursor, which does not depend on any of this. If
/// the store has not changed, `skip_unchanged_store` sets what such a pass would.
#[derive(Debug, Default)]
struct OpenCodeCache {
    reader: Option<OpenCodeTailReader>,
    /// File identity and size at the last completed drain.
    signature: Option<FileSignature>,
    /// The front-row fingerprint read in the last full pass's snapshot.
    /// `Some(None)` means that store's `message` table was empty.
    front_row_id: Option<Option<String>>,
    /// When full passes reach high water, and when the next one is due.
    schedule: FullPassSchedule,
    /// When a tail last started without knowing which older rows were open.
    /// A pass that starts afterwards finds those finished by then.
    seeded_at: Option<i64>,
    /// When an open row was last dropped from `open_rows` to bound memory.
    evicted_at: Option<i64>,
    /// The last full pass stopped at its page limit below high water.
    full_backlog: bool,
    /// A full pass has reached high water since the cursor last started over.
    /// Later passes re-read rows the tail has read.
    read_through: bool,
    /// Another full page would read on from the last one. It would not while
    /// a call waits for its billing record, because the durable cursor then
    /// stays put, or while the store is absent.
    reads_on: bool,
    /// The last tail read stopped at its limit below the newest rowid.
    tail_behind: bool,
    /// The rows left to a full pass of many pages, kept until it ends.
    row_list: Option<OpenCodeRowList>,
    /// Every new row up to this rowid has been examined by a tail read.
    /// `None` until the first tail read in this process.
    tail_after_rowid: Option<i64>,
    /// Open rows to re-read: rowid to the `time_updated` last seen.
    open_rows: BTreeMap<i64, i64>,
    /// A full page was read in this process.
    page_read: bool,
    /// The store's files when the running full pass began.
    pass_picture: Option<StorePicture>,
}

impl OpenCodeCache {
    fn choose(
        &self,
        signature: &FileSignature,
        now_ms: i64,
        cadence: &OpenCodeCadence,
    ) -> OpenCodePass {
        let replaced = self
            .signature
            .is_some_and(|previous| signature.replaces(&previous));
        let due = self.schedule.due(
            now_ms,
            cadence.full_pass_interval_ms,
            self.pass_owed(now_ms, cadence),
        );
        if self.full_backlog || replaced || due {
            OpenCodePass::Full
        } else {
            OpenCodePass::Tail
        }
    }

    /// Whether only the next full pass finds or completes something the last
    /// one left. Such a store is read hourly, whatever that costs.
    fn pass_owed(&self, now_ms: i64, cadence: &OpenCodeCadence) -> bool {
        self.seeded_at
            .is_some_and(|seeded| self.schedule.last_started_at() <= Some(seeded))
            // Nothing reads a dropped row again until it changes, so a pass
            // doesn't settle it. A tail would have watched it this long.
            || self
                .evicted_at
                .is_some_and(|at| now_ms.saturating_sub(at) <= cadence.open_row_ttl_ms)
    }

    /// Whether a tail read shows its rowid position no longer describes the
    /// store, so the tail's rows must be dropped and a full pass run instead.
    fn tail_is_stale(&self, page: &OpenCodeTailPage) -> bool {
        // A different row at the smallest rowid: another store now sits at
        // the path, or rows were deleted from the front. Either can change
        // the lineage, which only a full pass works out.
        self.front_row_id.as_ref() != Some(&page.front_row_id)
            // Rowids went backwards: rows at the end were deleted, or the
            // table was renumbered (a VACUUM may renumber a table without an
            // INTEGER PRIMARY KEY). New rows may sit at rowids already passed.
            || page.max_rowid < page.start_rowid
    }

    fn has_unread_history(&self) -> bool {
        // While a full pass has a backlog, every drain reads one of its pages.
        if self.full_backlog {
            self.reads_on && (self.tail_behind || !self.read_through)
        } else {
            self.tail_behind
        }
    }

    fn page_limit(&self) -> usize {
        if self.read_through && !self.tail_behind {
            PAGE_LIMIT
        } else {
            UNREAD_PAGE_LIMIT
        }
    }

    fn forget_tail(&mut self) {
        self.tail_after_rowid = None;
        self.tail_behind = false;
        self.open_rows.clear();
    }

    fn after_full_pass(
        &mut self,
        signature: FileSignature,
        front_row_id: Option<String>,
        consumed_ordinal: i64,
        high_water_ordinal: i64,
        now_ms: i64,
    ) {
        let replaced = self
            .signature
            .is_some_and(|previous| signature.replaces(&previous));
        if replaced || self.front_row_id.as_ref() != Some(&front_row_id) {
            // The tail's rowids referred to the store that was there before.
            self.forget_tail();
            self.reader = None;
        }
        self.front_row_id = Some(front_row_id);
        self.full_backlog = consumed_ordinal < high_water_ordinal;
        if !self.full_backlog {
            // The next page continues after this one (`reads_on`) only if this
            // one stored its cursor.
            self.schedule.complete(now_ms, None, self.reads_on);
            self.read_through = true;
            self.row_list = None;
        }
        self.signature = Some(signature);
    }

    fn after_tail(
        &mut self,
        signature: FileSignature,
        page: &OpenCodeTailPage,
        reread: &[i64],
        now_ms: i64,
        cadence: &OpenCodeCadence,
    ) {
        self.signature = Some(signature);
        if self.tail_after_rowid.is_none() && page.start_rowid > 0 {
            self.seeded_at = Some(now_ms);
        }
        self.tail_after_rowid = Some(page.scanned_through_rowid);
        self.tail_behind = page.scanned_through_rowid < page.max_rowid;
        for rowid in reread {
            self.open_rows.remove(rowid);
        }
        for row in &page.open_rows {
            self.open_rows.insert(row.rowid, row.updated_at_ms);
        }
        self.open_rows.retain(|_, updated_at_ms| {
            now_ms.saturating_sub(*updated_at_ms) <= cadence.open_row_ttl_ms
        });
        while self.open_rows.len() > cadence.open_row_cap {
            self.open_rows.pop_first();
            self.evicted_at = Some(now_ms);
        }
    }
}

/// A durable incremental view over OpenCode's SQLite message store.
///
/// `message.time_updated` has no index, so every read keyed on it walks the
/// whole table. Each tick therefore does one of two things:
///
/// - Tail: read the id at the smallest rowid, rows above the last rowid
///   examined, and each row seen earlier whose tokens were not final yet,
///   all by rowid. The cost is O(log n) plus the rows returned, however
///   large the table is.
/// - Full: the page read from the durable `time_updated` cursor, unchanged.
///   It runs on the first drain in a process, while it has a backlog, when
///   the file's inode changed or it shrank, and when `FullPassSchedule` says
///   that one is due: hourly in a store that is read quickly, and at least
///   once a UTC day in any other. It also runs in place of a tail read, in the
///   same tick, when that read finds a different row at the smallest rowid
///   than the last full pass did (a replaced or front-pruned store) or finds
///   rowids going backwards; the tail's rows are then dropped uncommitted.
///
/// Only a start can find that there is nothing to read: until a full page has
/// been read in this process, a full pass that is due counts as done if the
/// store's files are still what they were when the last complete pass began (see
/// `store_picture.rs`). Tail reads never rely on file length and modification
/// time: coarse file timestamps let two commits carry the same mtime, and a tail
/// read costs only about a thousand SQLite steps.
///
/// The two positions never mix. Only a full pass moves the durable cursor,
/// and it moves it exactly as it always has; the tail keeps its rowid
/// position in memory and ingests out of band. Whatever the tail did or did
/// not see, the next full pass reads everything from the durable cursor, so
/// it cannot skip a row. What the tail ingested first comes back from the full
/// pass as an exact redelivery, because event identity is content-derived.
///
/// What the tail cannot see, and so waits for the next full pass: a final
/// row rewritten later (the ledger quarantines that either way), a row that
/// becomes final after leaving the open set (open longer than
/// `open_row_ttl_ms`, evicted by `open_row_cap`, or already open and older
/// than the seed window when the process started), an assistant row whose
/// role was only written later, and a new row given a rowid at or below one
/// already examined (only after rows at the end are deleted).
///
/// `session.time_updated` is not used. In OpenCode v1.18.30 a message write
/// never touches its session row: the `MessageUpdated` projector in
/// packages/core/src/session/projector.ts upserts `message` alone, and the
/// usage roll-up there (`applyUsage`) explicitly keeps
/// `session.time_updated`. The session is bumped by prompt.ts's
/// `sessions.touch` when a user prompt arrives and by `setSummary`, which
/// processor.ts forks after each finish-step. The cleanup write that adds
/// `time.completed`, and anything else that follows the last session bump,
/// therefore leaves the message newer than its session, so filtering by
/// session would miss ordinary writes, not just rare ones. On 2026-09-23 the
/// live store had 1,995 messages newer than their session: 1,906 finished
/// assistant rows, 1,883 of them the last write in their session (up to
/// 8 h after the session's last bump), plus 38 in-flight assistant rows and
/// 51 user rows.
pub(crate) struct OpenCodeSource {
    root: OpenCodeRoot,
    home: CursorHome,
    cadence: OpenCodeCadence,
    cache: Mutex<OpenCodeCache>,
    waiting: Mutex<WaitQueue>,
    /// Search the table for every page, for comparison with a row list.
    #[cfg(test)]
    scans_every_page: bool,
}

impl OpenCodeSource {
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
        let root = match crate::harness_paths::opencode(env) {
            Ok(path) => OpenCodeRoot::Path(path),
            Err(error) => OpenCodeRoot::Unresolved(error.to_string()),
        };
        Self::with_cadence(root, PRODUCTION_CADENCE)
    }

    /// HOME-only fixture layout keeps existing drain/health tests independent of
    /// process variables. Production discovery uses `from_env` instead.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn from_home(home: Option<OsString>) -> Self {
        let root = match home {
            Some(home) if Path::new(&home).is_absolute() => {
                OpenCodeRoot::Path(PathBuf::from(home).join(".local/share/opencode/opencode.db"))
            }
            Some(home) => OpenCodeRoot::Unresolved(format!(
                "HOME is relative ({home:?}); refusing to resolve the OpenCode database"
            )),
            None => OpenCodeRoot::Unresolved(
                "HOME is unset; cannot resolve the OpenCode database".to_string(),
            ),
        };
        Self::with_cadence(root, PRODUCTION_CADENCE)
    }

    fn with_cadence(root: OpenCodeRoot, cadence: OpenCodeCadence) -> Self {
        Self {
            root,
            home: CursorHome::Runtime(OPENCODE_SOURCE_KEY),
            cadence,
            cache: Mutex::new(OpenCodeCache::default()),
            waiting: Mutex::new(WaitQueue::default()),
            #[cfg(test)]
            scans_every_page: false,
        }
    }

    /// A reader of a store another module declared, at `database`, keeping
    /// its cursor at `home`. Its source drains it on full refresher ticks, and
    /// between them while history is unread, but never in the fast lane. It
    /// chooses between tail reads and full passes by the same rules as the
    /// user's store.
    pub(crate) fn declared(database: PathBuf, home: CursorHome) -> Self {
        Self {
            home,
            ..Self::with_cadence(OpenCodeRoot::Path(database), PRODUCTION_CADENCE)
        }
    }

    pub(crate) fn retarget_declared(&mut self, database: PathBuf) {
        self.root = OpenCodeRoot::Path(database);
        self.cache = Mutex::new(OpenCodeCache::default());
    }

    /// Make the next full drain a full pass from the durable cursor, whatever
    /// the cadence says.
    pub(crate) fn require_full_pass(&self) {
        self.cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .schedule
            .require();
    }

    /// Whether a full pass has reached the store's high water since the last
    /// `require_full_pass`.
    pub(crate) fn full_pass_reached_high_water(&self) -> bool {
        self.cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .schedule
            .is_complete()
    }

    /// When the last completed full pass began.
    #[cfg(test)]
    pub(crate) fn last_full_pass_started(&self) -> Option<i64> {
        let cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        cache.schedule.last_started_at()
    }

    pub(crate) fn payer_waiting(&self) -> usize {
        self.waiting.lock().unwrap_or_else(|p| p.into_inner()).len()
    }

    pub(crate) fn has_payer_waits(&self) -> bool {
        !self
            .waiting
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pending_sessions()
            .is_empty()
    }

    /// Recheck queued calls without opening the producer's store. Its durable
    /// cursor stays held until a full pass can advance it safely.
    pub(crate) fn drain_payer_waits(
        &self,
        state: &SharedState,
        at: i64,
        stop: &AtomicBool,
        mode: DrainMode,
    ) -> Result<(), SourceDrainError> {
        commit_page_in_lane(
            state,
            &self.home,
            None,
            &[],
            &[],
            None,
            at,
            &|| stop.load(Ordering::Relaxed),
            mode,
            &mut self.waiting.lock().unwrap_or_else(|p| p.into_inner()),
        )?;
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn at(root: impl Into<PathBuf>) -> Self {
        Self::with_cadence(OpenCodeRoot::Path(root.into()), PRODUCTION_CADENCE)
    }

    /// A source whose every drain is a full pass, for tests about the full
    /// page read itself.
    #[cfg(test)]
    fn full_pass_every_tick(root: impl Into<PathBuf>) -> Self {
        Self::with_cadence(
            OpenCodeRoot::Path(root.into()),
            OpenCodeCadence {
                full_pass_interval_ms: 0,
                ..PRODUCTION_CADENCE
            },
        )
    }

    /// Read and commit one tick's worth: a tail read or one full page (see
    /// the type's documentation for which). Setting `stop` abandons the read
    /// wherever the drain is, including inside a running SQLite statement,
    /// and returns `SourceDrainError::Stopped` having committed nothing from
    /// it. The durable cursor is untouched; at most the in-memory tail
    /// position is dropped, which only means the next tail read reseeds.
    pub(crate) fn drain(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<OpenCodeDrainOutcome, SourceDrainError> {
        self.drain_with_limit(state, recorded_at_ms, self.page_limit(), stop)
    }

    fn page_limit(&self) -> usize {
        self.cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .page_limit()
    }

    fn drain_with_limit(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        page_limit: usize,
        stop: &AtomicBool,
    ) -> Result<OpenCodeDrainOutcome, SourceDrainError> {
        self.drain_in_lane(state, recorded_at_ms, page_limit, stop, DrainMode::Full)
    }

    pub(crate) fn drain_in_lane(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        page_limit: usize,
        stop: &AtomicBool,
        mode: DrainMode,
    ) -> Result<OpenCodeDrainOutcome, SourceDrainError> {
        self.drain_with_options(
            state,
            recorded_at_ms,
            page_limit,
            stop,
            mode,
            ReadOptions::default(),
        )
    }

    /// One full-tick drain of a declared store, read with `options`.
    pub(crate) fn drain_declared(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
        options: ReadOptions<'_>,
    ) -> Result<OpenCodeDrainOutcome, SourceDrainError> {
        self.drain_with_options(
            state,
            recorded_at_ms,
            self.page_limit(),
            stop,
            DrainMode::Full,
            options,
        )
    }

    fn drain_with_options(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        page_limit: usize,
        stop: &AtomicBool,
        mode: DrainMode,
        options: ReadOptions<'_>,
    ) -> Result<OpenCodeDrainOutcome, SourceDrainError> {
        let result = self.drain_inner(state, recorded_at_ms, page_limit, stop, mode, options);
        if result.is_err() || !self.home.retains_connection() {
            self.cache
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .reader = None;
        }
        result
    }

    fn drain_inner(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        page_limit: usize,
        stop: &AtomicBool,
        mode: DrainMode,
        options: ReadOptions<'_>,
    ) -> Result<OpenCodeDrainOutcome, SourceDrainError> {
        let root = match &self.root {
            OpenCodeRoot::Path(root) => root,
            OpenCodeRoot::Unresolved(reason) => {
                mode.ensure_runtime(state, OPENCODE_SOURCE_KEY)?;
                return Err(reason.clone().into());
            }
        };
        let runtime_key = self.home.runtime_key();

        let mut cache = self
            .cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let signature = if mode.is_full() {
            let database = match astrocyte_readers::read_io::open(root) {
                Ok(database) => {
                    if let Some(key) = runtime_key {
                        crate::refresher::harness_drain::record_source_discovery(
                            state,
                            key,
                            root.display(),
                            true,
                        );
                        mode.ensure_runtime(state, key)?;
                    }
                    database
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    cache.reader = None;
                    cache.reads_on = false;
                    cache.tail_behind = false;
                    cache.row_list = None;
                    if let Some(key) = runtime_key {
                        crate::refresher::harness_drain::record_source_discovery(
                            state,
                            key,
                            root.display(),
                            false,
                        );
                        mode.remove_runtime(state, key)?;
                    }
                    return Ok(OpenCodeDrainOutcome {
                        root_absent: true,
                        ..OpenCodeDrainOutcome::default()
                    });
                }
                Err(error) => {
                    cache.reader = None;
                    if let Some(key) = runtime_key {
                        mode.ensure_runtime(state, key)?;
                    }
                    return Err(
                        format!("inspect OpenCode database {}: {error}", root.display()).into(),
                    );
                }
            };
            let metadata = database.metadata().map_err(|error| {
                SourceDrainError::from(format!(
                    "inspect OpenCode database {}: {error}",
                    root.display()
                ))
            })?;
            let signature = FileSignature::capture(&database, &metadata);
            if cache
                .signature
                .is_some_and(|previous| signature.replaces(&previous))
            {
                cache.reader = None;
            }
            signature
        } else if let Some(signature) = cache.signature.filter(|_| cache.front_row_id.is_some()) {
            signature
        } else {
            return Ok(OpenCodeDrainOutcome::default());
        };
        if mode.is_full()
            && cache.choose(&signature, recorded_at_ms, &self.cadence) == OpenCodePass::Full
        {
            if self.skip_unchanged_store(&mut cache, signature, state, root, recorded_at_ms)? {
                return Ok(OpenCodeDrainOutcome::default());
            }
            return self.full_pass(
                &mut cache,
                signature,
                state,
                root,
                recorded_at_ms,
                page_limit,
                stop,
                options,
            );
        }

        let reread = cache.open_rows.keys().copied().collect::<Vec<_>>();
        let request = OpenCodeTailRequest {
            after_rowid: cache.tail_after_rowid,
            seed_rows: self.cadence.seed_rows,
            seed_at_most: None,
            open_rowids: &reread,
            limit: page_limit,
        };
        if cache.reader.is_none() {
            cache.reader = Some(OpenCodeTailReader::open(root).map_err(read_error)?);
        }
        let read = cache.reader.as_ref().expect("opened tail reader").read(
            root,
            &request,
            self.home.finds_copies(),
            stop,
        );
        if !self.home.retains_connection() {
            cache.reader = None;
        }
        let mut page = match read {
            Ok(page) => page,
            Err(error) => {
                cache.reader = None;
                if mode.is_full() && self.skip_v2_only_store(state, &mut cache, root, stop)? {
                    return Ok(OpenCodeDrainOutcome {
                        root_absent: true,
                        ..OpenCodeDrainOutcome::default()
                    });
                }
                return Err(read_error(error));
            }
        };
        // A known-empty store can acquire its first row between full ticks. There
        // is no old rowid identity to contradict when the tail starts at zero.
        if !mode.is_full() && cache.front_row_id == Some(None) && page.start_rowid == 0 {
            cache.front_row_id = Some(page.front_row_id.clone());
        }
        if cache.tail_is_stale(&page) {
            // Nothing from the tail read is committed: its rowids may belong
            // to another store. The full pass in this same tick works out the
            // lineage again and reads from the durable cursor.
            cache.forget_tail();
            cache.reader = None;
            if !mode.is_full() {
                return Ok(OpenCodeDrainOutcome {
                    cost: page.cost,
                    ..OpenCodeDrainOutcome::default()
                });
            }
            let mut outcome = self.full_pass(
                &mut cache,
                signature,
                state,
                root,
                recorded_at_ms,
                page_limit,
                stop,
                options,
            )?;
            outcome.cost.add_assign_saturating(&page.cost);
            return Ok(outcome);
        }
        let mut set_aside: Vec<_> = std::mem::take(&mut page.set_aside)
            .into_iter()
            .map(|record| crate::refresher::SetAsideRecord {
                locator: format!("{root:?}:message:{}", record.id),
                reason: record.reason,
                spending_missing: true,
            })
            .collect();
        let requests = map_messages(
            root,
            std::mem::take(&mut page.messages),
            &mut set_aside,
            options,
        );
        let committed = commit_page_in_lane(
            state,
            &self.home,
            Some(PageStore {
                database: root,
                sessions_created: &page.sessions_created,
            }),
            &requests,
            &set_aside,
            None,
            recorded_at_ms,
            &|| stop.load(Ordering::Relaxed),
            mode,
            &mut self.waiting.lock().unwrap_or_else(|p| p.into_inner()),
        )?;
        cache.after_tail(signature, &page, &reread, recorded_at_ms, &self.cadence);
        let mut outcome = OpenCodeDrainOutcome {
            pass: Some(OpenCodePass::Tail),
            cost: page.cost,
            ..OpenCodeDrainOutcome::default()
        };
        outcome.count(committed);
        Ok(outcome)
    }

    /// Count a full pass as done without reading, if this process has read no
    /// page yet and the files are as the last complete pass found them.
    fn skip_unchanged_store(
        &self,
        cache: &mut OpenCodeCache,
        signature: FileSignature,
        state: &SharedState,
        root: &Path,
        at: i64,
    ) -> Result<bool, SourceDrainError> {
        let Some(key) = self.home.runtime_key().filter(|_| !cache.page_read) else {
            return Ok(false);
        };
        let Some(UnchangedFront(front)) = store_picture::unchanged_front(state, key, root, at)?
        else {
            return Ok(false);
        };
        DrainMode::Full.write(state, key, |_| Ok(((), tail_mark(&self.home, at))))?;
        cache.signature = Some(signature);
        cache.front_row_id = Some(front);
        cache.read_through = true;
        cache.schedule.complete(at, None, true);
        Ok(true)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "one call site pair; the arguments are the drain's own context"
    )]
    fn full_pass(
        &self,
        cache: &mut OpenCodeCache,
        signature: FileSignature,
        state: &SharedState,
        root: &Path,
        recorded_at_ms: i64,
        page_limit: usize,
        stop: &AtomicBool,
        options: ReadOptions<'_>,
    ) -> Result<OpenCodeDrainOutcome, SourceDrainError> {
        let identity = signature.identity_key();
        let stored = self.home.read_position(state, signature, cache.signature)?;
        // A stop during the read abandons the page before anything is
        // written: no event, no cursor advance, no runtime failure. Every
        // OpenCode event has a content-derived identity, so the next start
        // reads the same page again and loses nothing.
        // Rowids can't be trusted after a replacement or shrink.
        if cache
            .signature
            .is_none_or(|previous| signature.replaces(&previous))
        {
            cache.row_list = None;
            cache.schedule.abandon();
        }
        if !cache.schedule.is_running() {
            cache.pass_picture = self
                .home
                .runtime_key()
                .and_then(|_| StorePicture::take(root, recorded_at_ms));
        }
        let cursor = stored.as_ref().map(|position| &position.cursor);
        let check_remount = stored
            .as_ref()
            .is_some_and(|position| position.identity == DurableIdentity::DeviceChanged);
        #[cfg(test)]
        let read_started = std::time::Instant::now();
        let began = read_clock();
        let read = self.read_page(
            root,
            cursor,
            check_remount,
            page_limit,
            recorded_at_ms,
            &mut cache.row_list,
            stop,
        );
        let reading = read_clock() - began;
        #[cfg(test)]
        let read_time = read_started.elapsed();
        let page = match read {
            Ok(page) => page,
            Err(error) => {
                if self.skip_v2_only_store(state, cache, root, stop)? {
                    return Ok(OpenCodeDrainOutcome {
                        root_absent: true,
                        ..OpenCodeDrainOutcome::default()
                    });
                }
                return Err(read_error(error));
            }
        };
        cache.schedule.page_read(recorded_at_ms, reading);
        let front_row_id = page.front_row_id.clone();
        let mut set_aside: Vec<_> = page
            .set_aside
            .into_iter()
            .map(|record| crate::refresher::SetAsideRecord {
                locator: format!("{root:?}:message:{}", record.id),
                reason: record.reason,
                spending_missing: true,
            })
            .collect();
        let requests = map_messages(root, page.messages, &mut set_aside, options);
        // A picture says that nothing is left to read. The page doesn't know its open
        // calls, but such a call becomes final only by a write, which changes the
        // picture.
        let complete =
            page.consumed_ordinal >= page.high_water_ordinal && cache.open_rows.is_empty();
        let complete_pass = cache
            .pass_picture
            .as_ref()
            .filter(|_| complete)
            .map(|picture| PassPicture {
                picture,
                front_row_id: front_row_id.as_deref(),
            });
        let committed = commit_page_in_lane(
            state,
            &self.home,
            Some(PageStore {
                database: root,
                sessions_created: &page.sessions_created,
            }),
            &requests,
            &set_aside,
            Some(&PageCursor {
                lineage: &page.lineage,
                consumed_ordinal: page.consumed_ordinal,
                high_water_ordinal: page.high_water_ordinal,
                file_identity: identity.as_deref(),
                unread_beyond: false,
                has_more: false,
                complete_pass,
            }),
            recorded_at_ms,
            &|| stop.load(Ordering::Relaxed),
            DrainMode::Full,
            &mut self.waiting.lock().unwrap_or_else(|p| p.into_inner()),
        )?;
        cache.page_read = true;

        // The reader starts over when the front message changed or a remounted
        // file no longer holds the cursor's message.
        if stored.as_ref().is_none_or(|position| {
            position.cursor.lineage != page.lineage
                || page.consumed_ordinal < position.cursor.ordinal
        }) {
            cache.read_through = false;
        }
        cache.reads_on = self.payer_waiting() == 0;
        cache.after_full_pass(
            signature,
            front_row_id,
            page.consumed_ordinal,
            page.high_water_ordinal,
            recorded_at_ms,
        );

        let mut outcome = OpenCodeDrainOutcome {
            pass: Some(OpenCodePass::Full),
            raw: page.raw,
            raw_after_cursor: page.raw_after_cursor,
            emitted: page.emitted,
            emitted_after_cursor: page.emitted_after_cursor,
            consumed_ordinal: Some(page.consumed_ordinal),
            high_water_ordinal: Some(page.high_water_ordinal),
            cost: page.cost,
            #[cfg(test)]
            read_time,
            ..OpenCodeDrainOutcome::default()
        };
        outcome.count(committed);
        Ok(outcome)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the reader's own arguments, passed on"
    )]
    fn read_page(
        &self,
        root: &Path,
        cursor: Option<&OpenCodeCursor>,
        check_remount: bool,
        page_limit: usize,
        now_ms: i64,
        row_list: &mut Option<OpenCodeRowList>,
        stop: &AtomicBool,
    ) -> Result<OpenCodePage, OpenCodeReadError> {
        let options = OpenCodePageOptions {
            check_remount,
            sessions_created: self.home.finds_copies(),
        };
        #[cfg(test)]
        if self.scans_every_page {
            return read_opencode_page_with_options(root, cursor, options, page_limit, stop);
        }
        read_opencode_page_with_list(root, cursor, options, page_limit, now_ms, row_list, stop)
    }

    fn skip_v2_only_store(
        &self,
        state: &SharedState,
        cache: &mut OpenCodeCache,
        root: &Path,
        stop: &AtomicBool,
    ) -> Result<bool, SourceDrainError> {
        let Some(key) = self.home.runtime_key() else {
            return Ok(false);
        };
        if !matches!(
            astrocyte_readers::sessions::opencode_v2::has_only_v2_layout(root, stop),
            Ok(true)
        ) {
            return Ok(false);
        }
        DrainMode::Full.remove_runtime(state, key)?;
        *cache = OpenCodeCache::default();
        Ok(true)
    }
}

impl crate::refresher::harness_drain::HarnessSource for OpenCodeSource {
    fn drain_fast(
        &self,
        state: &SharedState,
        at: i64,
        stop: &AtomicBool,
    ) -> Result<(), SourceDrainError> {
        let outcome = self.drain_in_lane(state, at, PAGE_LIMIT, stop, DrainMode::Fast)?;
        #[cfg(all(test, target_os = "linux"))]
        super::fast_lane_measure::note_vm_steps(outcome.cost.vm_steps);
        let _ = outcome;
        Ok(())
    }

    fn source_key(&self) -> &'static str {
        OPENCODE_SOURCE_KEY
    }

    fn has_unread_history(&self) -> bool {
        self.cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .has_unread_history()
    }

    fn drain_for_health(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        let outcome = self.drain(state, recorded_at_ms, stop)?;
        #[cfg(all(test, target_os = "linux"))]
        super::fast_lane_measure::note_vm_steps(outcome.cost.vm_steps);
        Ok((outcome.quarantined_redeliveries > 0).then(|| {
            format!(
                "{} OpenCode deliveries were quarantined",
                outcome.quarantined_redeliveries
            )
        }))
    }
}

impl OpenCodeDrainOutcome {
    fn count(&mut self, committed: CommittedPage) {
        self.copies_skipped = committed.copies_skipped;
        for disposition in committed.dispositions {
            match disposition {
                RecordDisposition::Recorded => self.rows_recorded += 1,
                RecordDisposition::ExactRedelivery => self.exact_redeliveries += 1,
                RecordDisposition::QuarantinedRedelivery => {
                    self.quarantined_redeliveries += 1;
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "refresher/opencode_v1_oracle_tests.rs"]
mod oracle_tests;

fn read_error(error: OpenCodeReadError) -> SourceDrainError {
    match error {
        OpenCodeReadError::Stopped => SourceDrainError::Stopped,
        OpenCodeReadError::Failed(reason) => SourceDrainError::Failed(reason),
    }
}

fn map_messages(
    path: &Path,
    messages: Vec<OpenCodeMessage>,
    set_aside: &mut Vec<crate::refresher::SetAsideRecord>,
    options: ReadOptions<'_>,
) -> Vec<WaitingCall> {
    let mut requests = Vec::new();
    for message in messages {
        let locator = format!("{path:?}:message:{}", message.id);
        let completed_at_ms = message.completed_at_ms;
        match map_message(message) {
            Ok(request) => requests.push(WaitingCall {
                pi_location: None,
                request: options.stamp(request),
                completed_at_ms,
                native_session: None,
            }),
            Err(reason) => set_aside.push(crate::refresher::SetAsideRecord {
                locator,
                reason,
                spending_missing: true,
            }),
        }
    }
    requests
}

/// Replace the producer's agent name with a declared work class. Identity is
/// unchanged: it is derived from producer, lineage and reference only.
pub(crate) fn stamp_work_class(
    mut request: EventRecordRequest,
    work_class: Option<&str>,
) -> EventRecordRequest {
    if let Some(work_class) = work_class {
        request.work_class = Some(work_class.to_owned());
        request.runner = Some("thalamus".into());
    }
    request
}

/// What committing one page did with its calls.
#[derive(Debug, Default)]
struct CommittedPage {
    dispositions: Vec<RecordDisposition>,
    copies_skipped: usize,
}

/// Where a fully ingested page moves the durable cursor.
pub(crate) struct PageCursor<'a> {
    pub has_more: bool,
    pub lineage: &'a str,
    pub consumed_ordinal: i64,
    pub high_water_ordinal: i64,
    pub file_identity: Option<&'a str>,
    /// Rowids above what this page and the tail have read may hold calls,
    /// so the source stays pending even though the cursor moves. OpenCode 1
    /// pages pass `false`.
    pub unread_beyond: bool,
    /// Set by the last page of a full pass that left nothing to read.
    pub complete_pass: Option<PassPicture<'a>>,
}

/// Ingest one page and, for a full pass, advance the cursor, in a single
/// transaction. With no cursor (a tail read) only
/// `last_success_ms` is recorded; the durable cursor is left exactly as it
/// was, because only a full pass has seen everything below it.
///
/// `stop_requested` is asked before every event. When it answers true the
/// transaction is rolled back, so the page leaves no event and no cursor
/// advance behind. That is safe because OpenCode ingest is idempotent: event
/// identity is derived from content and a read never writes redelivery_log, so
/// the next start ingests the whole page again from the unchanged cursor.
#[cfg(test)]
fn commit_page(
    state: &SharedState,
    requests: &[EventRecordRequest],
    cursor: Option<&PageCursor<'_>>,
    recorded_at_ms: i64,
    stop_requested: &dyn Fn() -> bool,
) -> Result<Vec<RecordDisposition>, SourceDrainError> {
    commit_page_with_evidence(
        state,
        &CursorHome::Runtime(OPENCODE_SOURCE_KEY),
        requests,
        &[],
        cursor,
        recorded_at_ms,
        stop_requested,
    )
}

#[cfg(test)]
fn commit_page_with_evidence(
    state: &SharedState,
    home: &CursorHome,
    requests: &[EventRecordRequest],
    set_aside: &[crate::refresher::SetAsideRecord],
    cursor: Option<&PageCursor<'_>>,
    recorded_at_ms: i64,
    stop_requested: &dyn Fn() -> bool,
) -> Result<Vec<RecordDisposition>, SourceDrainError> {
    let calls = requests
        .iter()
        .map(|request| WaitingCall {
            pi_location: None,
            request: request.clone(),
            completed_at_ms: None,
            native_session: None,
        })
        .collect::<Vec<_>>();
    commit_page_in_lane(
        state,
        home,
        None,
        &calls,
        set_aside,
        cursor,
        recorded_at_ms,
        stop_requested,
        DrainMode::Full,
        &mut WaitQueue::default(),
    )
    .map(|committed| committed.dispositions)
}

#[expect(
    clippy::too_many_arguments,
    reason = "the arguments are the page and the drain's own context"
)]
fn commit_page_in_lane(
    state: &SharedState,
    home: &CursorHome,
    store: Option<PageStore<'_>>,
    calls: &[WaitingCall],
    set_aside: &[crate::refresher::SetAsideRecord],
    cursor: Option<&PageCursor<'_>>,
    recorded_at_ms: i64,
    stop_requested: &dyn Fn() -> bool,
    mode: DrainMode,
    waiting: &mut WaitQueue,
) -> Result<CommittedPage, SourceDrainError> {
    if !mode.has_work(calls.len().saturating_add(waiting.len()), set_aside.len()) {
        return Ok(CommittedPage::default());
    }
    let mut stopped = false;
    let committed = mode.write(state, home.source_key(), |tx| {
        if stop_requested() {
            stopped = true;
            return Err("OpenCode ingest stopped".into());
        }
        let newly_seen = crate::refresher::harness_drain::record_set_aside_in_tx(
            tx,
            home.source_key(),
            set_aside,
            recorded_at_ms,
        )?;
        let resolution = resolve_payer_in_tx(
            tx,
            home,
            waiting,
            calls,
            recorded_at_ms,
            thalamus_payer_join::snapshot_wait_enabled(state),
            thalamus_payer_join::PayerReads::of(state),
        )?;
        let mut dispositions =
            vec![RecordDisposition::ExactRedelivery; resolution.already_recorded];
        let mut copies = OpenCodeCopies::new(home, store, calls);
        for request in &resolution.ready {
            if stop_requested() {
                stopped = true;
                // Returning an error drops the transaction uncommitted.
                return Err("OpenCode ingest stopped".to_string());
            }
            // A store another module declared can hold calls already recorded
            // from another store: a session moved into a runner head keeps its
            // history, recorded earlier from its original store with that
            // store's labels. The first record of a call stands, so the copy
            // counts as already recorded instead of being quarantined again on
            // every pass.
            if matches!(home, CursorHome::Declared { .. }) {
                let id = astrocyte_core::fact::event_id(
                    &request.producer,
                    request.producer_lineage.as_deref(),
                    &request.producer_ref,
                )
                .map_err(|error| format!("derive OpenCode identity: {error:?}"))?;
                let recorded: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM usage_event WHERE event_id=?1)",
                        [&id],
                        |row| row.get(0),
                    )
                    .map_err(|error| error.to_string())?;
                if recorded {
                    dispositions.push(RecordDisposition::ExactRedelivery);
                    continue;
                }
            }
            if copies.skip(tx, request)? {
                continue;
            }
            let result = state
                .record_read_event_in_tx(tx, request, recorded_at_ms)
                .map_err(|error| format!("record OpenCode event: {error:?}"))?;
            dispositions.push(result.disposition);
        }
        let mark = match cursor.filter(|_| resolution.next.is_empty()) {
            _ if !mode.is_full() => None,
            Some(cursor) => {
                record_read_of_source(tx, home, Some(cursor), recorded_at_ms)?;
                None
            }
            None => tail_mark(home, recorded_at_ms),
        };
        let committed = CommittedPage {
            dispositions,
            copies_skipped: copies.skipped,
        };
        Ok(((committed, newly_seen, resolution), mark))
    });
    match committed {
        Ok((page, newly_seen, resolution)) => {
            *waiting = resolution.next;
            thalamus_payer_join::warn_overflow(home.source_key(), resolution.overflowed);
            let newly_recorded = page
                .dispositions
                .iter()
                .filter(|disposition| **disposition == RecordDisposition::Recorded)
                .count();
            crate::refresher::harness_drain::note_committed(
                state,
                home.source_key(),
                recorded_at_ms,
                &newly_seen,
                newly_recorded,
            );
            log_skipped(home.source_key(), page.copies_skipped);
            Ok(page)
        }
        Err(_) if stopped => Err(SourceDrainError::Stopped),
        Err(reason) => Err(SourceDrainError::Failed(reason)),
    }
}

fn record_read_of_source(
    tx: &rusqlite::Transaction<'_>,
    home: &CursorHome,
    cursor: Option<&PageCursor<'_>>,
    recorded_at_ms: i64,
) -> Result<(), String> {
    let updated = home
        .record_read_in_tx(tx, cursor, recorded_at_ms)
        .map_err(|error| format!("record OpenCode source runtime: {error}"))?;
    if updated != 1 {
        return Err("OpenCode source runtime row disappeared before cursor commit".to_string());
    }
    Ok(())
}

/// The mark of a full drain that stored no position. A declared store has none:
/// the source that declares it records the success of its whole pass.
pub(crate) fn tail_mark(
    home: &CursorHome,
    recorded_at_ms: i64,
) -> Option<crate::refresher::harness_drain::Mark> {
    let home = CursorHome::Runtime(home.runtime_key()?);
    Some(Box::new(move |tx| {
        record_read_of_source(tx, &home, None, recorded_at_ms)
    }))
}

/// Only declared THALAMUS stores use payer facts. The user's own store keeps
/// its original requests and recording semantics, even if sessions overlap.
pub(crate) fn resolve_payer_in_tx(
    tx: &rusqlite::Transaction<'_>,
    home: &CursorHome,
    waiting: &WaitQueue,
    calls: &[WaitingCall],
    now: i64,
    await_session_snapshot: bool,
    payer_reads: thalamus_payer_join::PayerReads,
) -> Result<Resolution, String> {
    if home.joins_payer() {
        waiting.resolve_in_tx(
            tx,
            "opencode",
            calls,
            now,
            await_session_snapshot,
            payer_reads,
        )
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

fn map_message(message: OpenCodeMessage) -> Result<EventRecordRequest, String> {
    let measurements = [
        ("input", "usage.input", message.tokens.input),
        ("output", "usage.output", message.tokens.output),
        ("cache_read", "usage.cacheRead", message.tokens.cache_read),
        (
            "cache_write",
            "usage.cacheWrite",
            message.tokens.cache_write,
        ),
        // OpenCode's output excludes reasoning. Pi deliberately subtracts its
        // nested reasoning bucket; applying that convention here would corrupt
        // valid OpenCode turns where reasoning is greater than output.
        ("reasoning", "usage.reasoning", message.tokens.reasoning),
    ]
    .into_iter()
    .filter_map(|(role, source, quantity)| quantity.map(|quantity| (role, source, quantity)))
    .map(|(role, source, quantity)| {
        crate::refresher::harness_drain::measurement(role, source, Some(quantity))
            .map_err(|error| format!("OpenCode {error}"))
    })
    .collect::<Result<Vec<_>, String>>()?;

    Ok(EventRecordRequest {
        producer: OPENCODE_SOURCE_KEY.to_string(),
        // The live schema declares `message.id` as its table-wide PRIMARY KEY,
        // and corpus measurement found no duplicate ids. A session lineage
        // would therefore alter identity without disambiguating anything. A
        // fork copies each message under a new id; `forked_copies` skips those.
        producer_lineage: None,
        producer_ref: message.id.clone(),
        prior_event_ref: None,
        harness: None,
        project_root: message.project_root,
        session: Some(message.session_id),
        run_ref: None,
        flow_ref: None,
        runner: None,
        // Preserve producer spelling byte-for-byte, including U+200B prefixes:
        // visually identical labels with different bytes are distinct work classes.
        work_class: message.agent,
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
        // `data.finish` is kept beside the event for cache diagnostics; it is
        // not part of the event, so decoding it changes no ledger row.
        step_detail: StepDetail {
            finish: message.finish,
            context_limit: None,
            message_id: Some(message.id),
            ..Default::default()
        },
    })
}

// The test tokens and parsed duration fixtures fit their signed storage types.
#[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
#[cfg(test)]
mod tests {
    use super::fixtures::*;
    use super::*;
    use crate::refresher::{
        run_iteration_with_file_sources, ExportPage, Producer, PullError, SourceClient,
        SourceCursor,
    };
    use crate::state::{test_state, SharedState};
    use astrocyte_core::ingest::EventRecordRequest;
    use rusqlite::Connection;
    use std::sync::{mpsc, Arc};
    use std::time::Duration;
    use tempfile::TempDir;

    static NEVER_STOP: AtomicBool = AtomicBool::new(false);

    #[test]
    fn set_aside_opencode_bad_row_keeps_good_rows_and_cursor() {
        for kind in ["malformed", "blob", "overflow"] {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("opencode.db");
            let conn = create_database(&path);
            for (id, time) in [("before", 10), ("bad", 20), ("after", 30)] {
                insert_message(&conn, id, "session", time, time);
            }
            match kind {
                "malformed" => {
                    conn.execute("UPDATE message SET data='{bad' WHERE id='bad'", [])
                        .unwrap();
                }
                "blob" => {
                    conn.execute(
                        "UPDATE message SET data=CAST(data AS BLOB) WHERE id='bad'",
                        [],
                    )
                    .unwrap();
                }
                _ => {
                    conn.execute(
                        "UPDATE message SET data=?1 WHERE id='bad'",
                        [payload("build", "/root", 1_u64 << 63, 0, 20)],
                    )
                    .unwrap();
                }
            }
            let state = test_state();
            let source = OpenCodeSource::at(&path);
            for now in [100, 200] {
                let result = source.drain(&state, now, &NEVER_STOP);
                assert!(result.is_ok(), "{kind}, tick {now}: {result:?}");
                let rows = state
                    .with_conn(|conn| {
                        conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| {
                            row.get::<_, i64>(0)
                        })
                        .map_err(|e| e.to_string())
                    })
                    .unwrap();
                assert_eq!(rows, 2);
                assert_eq!(runtime_cursor(&state).1, 30);
                crate::refresher::harness_drain::assert_set_aside(&state, "opencode", 1);
                assert_eq!(state.set_aside_watch().counted("opencode"), (1, 2));
            }
        }
    }

    #[test]
    fn noninteger_opencode_update_time_records_evidence_and_all_good_rows() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = create_database(&path);
        for (id, time) in [("before", 10), ("bad", 20), ("after", 30)] {
            insert_message(&conn, id, "session", time, time);
        }
        conn.execute(
            "UPDATE message SET time_updated='unknown' WHERE id='bad'",
            [],
        )
        .unwrap();
        let state = test_state();
        let source = OpenCodeSource::at(&path);
        let outcome = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(outcome.rows_recorded, 2);
        assert_eq!(ledger_count(&state, "SELECT COUNT(*) FROM usage_event"), 2);
        assert_eq!(runtime_cursor(&state).1, 30);
        crate::refresher::harness_drain::assert_set_aside(&state, "opencode", 1);
        assert_eq!(ledger_count(&state,
            "SELECT COUNT(*) FROM set_aside_record WHERE locator LIKE '%:message:bad' AND reason LIKE '%update time%'"
        ), 1);

        insert_message(&conn, "bad-tail", "session", 40, 40);
        conn.execute(
            "UPDATE message SET time_updated='unknown' WHERE id='bad-tail'",
            [],
        )
        .unwrap();
        insert_message(&conn, "good-tail", "session", 50, 50);
        let tail = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(tail.pass, Some(OpenCodePass::Tail));
        assert_eq!(tail.rows_recorded, 1);
        crate::refresher::harness_drain::assert_set_aside(&state, "opencode", 2);
    }

    #[test]
    fn set_aside_good_opencode_rows_are_byte_identical() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = create_database(&path);
        insert_message(&conn, "before", "session", 10, 10);
        insert_message(&conn, "after", "session", 30, 30);
        let state = test_state();
        OpenCodeSource::at(&path)
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        crate::refresher::harness_drain::assert_good_snapshot(
            &state,
            "opencode",
            "11ece20b59027050753832cf2355e9d7d5e955cd40e3984d49408cdfe84fc6e8",
        );
    }

    /// `data.finish` is kept in `step_detail`, and reading it changes no
    /// ledger row. The pinned fixture above carries `finish`; the same two
    /// messages without it (still final through `time.completed`) store
    /// exactly the same ledger bytes and no `step_detail` row.
    #[test]
    fn opencode_finish_is_stored_beside_a_byte_identical_ledger() {
        const PINNED: &str = "11ece20b59027050753832cf2355e9d7d5e955cd40e3984d49408cdfe84fc6e8";
        let drain = |finish: Option<serde_json::Value>| {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("opencode.db");
            let conn = create_database(&path);
            for (id, created) in [("before", 10), ("after", 30)] {
                let mut data: serde_json::Value =
                    serde_json::from_str(&payload("build", "/producer/root", 13, 17, created))
                        .unwrap();
                match &finish {
                    Some(finish) => data["finish"] = finish.clone(),
                    None => {
                        data.as_object_mut().unwrap().remove("finish");
                    }
                }
                conn.execute(
                    "INSERT INTO message (id,session_id,time_created,time_updated,data)
                     VALUES (?1,'session',?2,?2,?3)",
                    params![id, created, data.to_string()],
                )
                .unwrap();
            }
            let state = test_state();
            OpenCodeSource::at(&path)
                .drain(&state, 100, &NEVER_STOP)
                .unwrap();
            crate::refresher::harness_drain::assert_good_snapshot(&state, "opencode", PINNED);
            crate::refresher::harness_drain::step_details(&state)
        };
        let stop = Some("stop".to_string());
        assert_eq!(
            drain(Some(serde_json::json!("stop"))),
            [
                ("after".to_string(), stop.clone(), None),
                ("before".to_string(), stop, None)
            ]
        );
        assert!(drain(None).is_empty());
        // A finish that is not a string is not kept, and the message is read.
        assert!(drain(Some(serde_json::json!({"reason": "stop"}))).is_empty());
    }

    #[test]
    fn set_aside_opencode_tail_advances_past_bad_rows() {
        for kind in ["malformed", "blob", "overflow"] {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("opencode.db");
            let conn = create_database(&path);
            insert_message(&conn, "before", "session", 10, 10);
            let source = OpenCodeSource::at(&path);
            let state = test_state();
            source.drain(&state, 100, &NEVER_STOP).unwrap();
            insert_message(&conn, "bad", "session", 20, 20);
            insert_message(&conn, "after", "session", 30, 30);
            match kind {
                "malformed" => {
                    conn.execute("UPDATE message SET data='{bad' WHERE id='bad'", [])
                        .unwrap();
                }
                "blob" => {
                    conn.execute(
                        "UPDATE message SET data=CAST(data AS BLOB) WHERE id='bad'",
                        [],
                    )
                    .unwrap();
                }
                _ => {
                    conn.execute(
                        "UPDATE message SET data=?1 WHERE id='bad'",
                        [payload("build", "/root", 1_u64 << 63, 0, 20)],
                    )
                    .unwrap();
                }
            }
            for now in [200, 300] {
                let result = source.drain(&state, now, &NEVER_STOP).unwrap();
                assert_eq!(result.pass, Some(OpenCodePass::Tail));
                assert_eq!(source.cache.lock().unwrap().tail_after_rowid, Some(3));
                crate::refresher::harness_drain::assert_set_aside(&state, "opencode", 1);
            }
            OpenCodeSource::at(&path)
                .drain(&state, 400, &NEVER_STOP)
                .unwrap();
            assert_eq!(runtime_cursor(&state).1, 30);
            crate::refresher::harness_drain::assert_set_aside(&state, "opencode", 1);
        }
    }

    #[test]
    fn unknown_database_identity_requires_a_full_pass() {
        let signature = FileSignature {
            identity: None,
            db_len: 4096,
        };
        let mut schedule = FullPassSchedule::default();
        schedule.complete(0, None, true);
        let cache = OpenCodeCache {
            signature: Some(signature),
            schedule,
            ..OpenCodeCache::default()
        };
        assert_eq!(
            cache.choose(&signature, 1, &PRODUCTION_CADENCE),
            OpenCodePass::Full
        );
    }

    fn create_database(path: &Path) -> Connection {
        let connection = Connection::open(path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE message (
                     id TEXT PRIMARY KEY,
                     session_id TEXT NOT NULL,
                     time_created INTEGER NOT NULL,
                     time_updated INTEGER NOT NULL,
                     data TEXT NOT NULL
                 );
                 CREATE TABLE session (
                     id TEXT PRIMARY KEY,
                     directory TEXT NOT NULL,
                     tokens_output INTEGER NOT NULL,
                     time_created INTEGER
                 );",
            )
            .unwrap();
        connection
    }

    #[test]
    fn personal_v1_skips_v2_only_store_and_detects_later_v1_layout() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE session_v2(id TEXT PRIMARY KEY,directory TEXT,path TEXT);
            CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT,type TEXT,seq INTEGER,time_created INTEGER,time_updated INTEGER,data TEXT);").unwrap();
        drop(db);
        let state = test_state();
        let source = OpenCodeSource::at(&path);
        let stop = AtomicBool::new(false);
        let skipped = source.drain(&state, 100, &stop).unwrap();
        assert!(skipped.root_absent);
        assert_eq!(skipped.pass, None);
        assert!(!state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM source_runtime WHERE source_key='opencode')",
                    [],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap());
        let db = create_database(&path);
        insert_message(&db, "v1", "session", 1, 1);
        assert_eq!(source.drain(&state, 200, &stop).unwrap().rows_recorded, 1);
    }

    fn insert_message(
        connection: &Connection,
        id: &str,
        session: &str,
        created: i64,
        updated: i64,
    ) {
        connection
            .execute(
                "INSERT INTO message (id,session_id,time_created,time_updated,data)
                 VALUES (?1,?2,?3,?4,?5)",
                params![
                    id,
                    session,
                    created,
                    updated,
                    payload("build", "/producer/root", 13, 17, created)
                ],
            )
            .unwrap();
    }

    fn drain_one(data: &str, session_output: i64) -> (TempDir, SharedState) {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        connection
            .execute(
                "INSERT INTO session (id,directory,tokens_output)
                 VALUES ('session-1','/wrong/session/directory',?1)",
                [session_output],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO message (id,session_id,time_created,time_updated,data)
                 VALUES ('msg-1','session-1',10,20,?1)",
                [data],
            )
            .unwrap();
        drop(connection);
        let state = test_state();
        OpenCodeSource::at(&path)
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();
        (temp, state)
    }

    fn runtime_cursor(state: &SharedState) -> (String, i64, i64) {
        state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT lineage,consumed_ordinal,high_water_ordinal
                         FROM source_runtime WHERE source_key='opencode'",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn insert_session(connection: &Connection, id: &str, created: Option<i64>) {
        connection
            .execute(
                "INSERT INTO session (id,directory,tokens_output,time_created) VALUES (?1,'/p',0,?2)",
                params![id, created],
            )
            .unwrap();
    }

    /// What `Session.fork` leaves behind: a session created at 5,000 holding
    /// both earlier calls of a session created at 500, with new ids.
    fn insert_original(connection: &Connection) {
        insert_message(connection, "msg-a1", "original", 1_000, 1_000);
        insert_message(connection, "msg-a2", "original", 2_000, 2_000);
    }

    fn insert_fork(connection: &Connection) {
        insert_message(connection, "msg-b1", "forked", 1_000, 5_001);
        insert_message(connection, "msg-b2", "forked", 2_000, 5_002);
    }

    fn fork_database() -> (TempDir, PathBuf, Connection) {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let db = create_database(&path);
        insert_session(&db, "original", Some(500));
        insert_session(&db, "forked", Some(5_000));
        (temp, path, db)
    }

    /// `(events, output tokens, step_detail rows, step_message rows)`.
    fn recorded(state: &SharedState) -> [i64; 4] {
        [
            "SELECT count(*) FROM usage_event",
            "SELECT COALESCE(sum(quantity_units),0) FROM measurement WHERE role='output'",
            "SELECT count(*) FROM step_detail",
            "SELECT count(*) FROM step_message",
        ]
        .map(|sql| ledger_count(state, sql))
    }

    /// Two calls with 26 output tokens stay two calls after a fork, whichever
    /// session is read first, and a skipped copy leaves no step rows either.
    #[test]
    fn a_forked_opencode_session_counts_each_call_once() {
        for order in ["one page", "original first", "copy first"] {
            let (_temp, path, db) = fork_database();
            let state = test_state();
            let source = OpenCodeSource::at(&path);
            let skipped = match order {
                "one page" => {
                    insert_original(&db);
                    insert_fork(&db);
                    source.drain(&state, 10_000, &NEVER_STOP).unwrap()
                }
                "original first" => {
                    insert_original(&db);
                    source.drain(&state, 10_000, &NEVER_STOP).unwrap();
                    insert_fork(&db);
                    source.drain(&state, 10_001, &NEVER_STOP).unwrap()
                }
                _ => {
                    insert_fork(&db);
                    source.drain(&state, 10_000, &NEVER_STOP).unwrap();
                    insert_original(&db);
                    source.drain(&state, 10_001, &NEVER_STOP).unwrap()
                }
            };
            assert_eq!(skipped.copies_skipped, 2, "{order}");
            assert_eq!(recorded(&state), [2, 26, 2, 2], "{order}");

            // Reading the whole store again gives the same two calls.
            state
                .ordered_write(|tx| {
                    tx.execute("DELETE FROM source_runtime", [])
                        .map(|_| ((), true))
                        .map_err(|error| error.to_string())
                })
                .unwrap();
            let again = OpenCodeSource::at(&path)
                .drain(&state, 10_002, &NEVER_STOP)
                .unwrap();
            assert_eq!(
                (
                    again.rows_recorded,
                    again.exact_redeliveries,
                    again.quarantined_redeliveries,
                    again.copies_skipped
                ),
                (0, 2, 0, 2),
                "{order}"
            );
            assert_eq!(recorded(&state), [2, 26, 2, 2], "{order}");
        }
    }

    /// The page brings the fork's created time, so the copies are recognised
    /// although OpenCode deletes the fork before they are recorded, and the
    /// store is not opened while the ledger is locked.
    #[test]
    fn opencode_copies_are_skipped_when_the_fork_is_deleted_after_the_read() {
        use super::super::forked_copies::test_seam;
        use astrocyte_readers::read_io;
        for one_page in [true, false] {
            let (_temp, path, db) = fork_database();
            let state = test_state();
            let source = OpenCodeSource::at(&path);
            insert_original(&db);
            if !one_page {
                source.drain(&state, 10_000, &NEVER_STOP).unwrap();
            }
            insert_fork(&db);
            test_seam::take_lookups();
            test_seam::after_next_page_read(move || {
                db.execute_batch(
                    "DELETE FROM message WHERE session_id='forked';
                     DELETE FROM session WHERE id='forked';",
                )
                .unwrap();
                read_io::reset_counts();
            });
            let outcome = source.drain(&state, 10_001, &NEVER_STOP).unwrap();
            assert_eq!(recorded(&state), [2, 26, 2, 2], "one page: {one_page}");
            assert_eq!(outcome.copies_skipped, 2);
            assert_eq!(test_seam::take_lookups(), 0);
            assert_eq!(read_io::counts().connection_opens, 0);
            if one_page {
                assert_eq!(runtime_cursor(&state), ("msg-a1".into(), 5_002, 5_002));
            }
        }
    }

    /// The copies were recorded from an earlier page, so only a lookup can say
    /// that their session is younger than the calls. One is enough for both.
    #[test]
    fn a_session_outside_the_opencode_page_is_looked_up_once() {
        use super::super::forked_copies::test_seam;
        let (_temp, path, db) = fork_database();
        let state = test_state();
        let source = OpenCodeSource::at(&path);
        insert_fork(&db);
        source.drain(&state, 10_000, &NEVER_STOP).unwrap();
        // The first tail reads the newest rows again. The next one starts after
        // them, so its page holds the original calls alone.
        source.drain(&state, 10_001, &NEVER_STOP).unwrap();
        insert_original(&db);
        test_seam::take_lookups();
        let outcome = source.drain(&state, 10_002, &NEVER_STOP).unwrap();
        assert_eq!(outcome.copies_skipped, 2);
        assert_eq!(test_seam::take_lookups(), 1);
    }

    #[test]
    fn a_skipped_opencode_copy_does_not_degrade_health() {
        use crate::refresher::harness_drain::HarnessSource;
        let (_temp, path, db) = fork_database();
        insert_original(&db);
        insert_fork(&db);
        let state = test_state();
        let reason = OpenCodeSource::at(&path)
            .drain_for_health(&state, 10_000, &NEVER_STOP)
            .unwrap();
        assert_eq!(reason, None);
        assert_eq!(recorded(&state), [2, 26, 2, 2]);
    }

    /// Copies recorded by an older version stay, and come back as exact
    /// redeliveries rather than as skips or quarantines.
    #[test]
    fn opencode_copies_already_recorded_stay_exact_redeliveries() {
        let (_temp, path, db) = fork_database();
        insert_original(&db);
        insert_fork(&db);
        // Without session times nothing proves a copy, as before the check.
        db.execute("UPDATE session SET time_created=NULL", [])
            .unwrap();
        let state = test_state();
        let source = OpenCodeSource::full_pass_every_tick(&path);
        source.drain(&state, 10_000, &NEVER_STOP).unwrap();
        assert_eq!(recorded(&state), [4, 52, 4, 4]);

        db.execute("UPDATE session SET time_created=5000 WHERE id='forked'", [])
            .unwrap();
        state
            .ordered_write(|tx| {
                tx.execute("DELETE FROM source_runtime", [])
                    .map(|_| ((), true))
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        let again = OpenCodeSource::at(&path)
            .drain(&state, 10_001, &NEVER_STOP)
            .unwrap();
        assert_eq!(
            (
                again.exact_redeliveries,
                again.quarantined_redeliveries,
                again.copies_skipped
            ),
            (4, 0, 0)
        );
        assert_eq!(recorded(&state), [4, 52, 4, 4]);
    }

    /// A script can start the same prompt in two sessions in the same
    /// millisecond. Neither session is younger than its call, so both are real.
    #[test]
    fn identical_opencode_calls_in_the_same_millisecond_are_both_counted() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let db = create_database(&path);
        insert_session(&db, "left", Some(999));
        insert_session(&db, "right", Some(1_000));
        insert_message(&db, "msg-l", "left", 1_000, 1_002);
        insert_message(&db, "msg-r", "right", 1_000, 1_003);
        let state = test_state();
        let outcome = OpenCodeSource::at(&path)
            .drain(&state, 10_000, &NEVER_STOP)
            .unwrap();
        assert_eq!(outcome.copies_skipped, 0);
        assert_eq!(recorded(&state), [2, 26, 2, 2]);
    }

    /// OpenCode names a paid account differently from the vendor when a
    /// subscription of the vendor is configured beside it.
    #[test]
    fn an_opencode_call_of_a_paid_account_is_recorded_under_the_vendor() {
        for (name, vendor) in [
            ("anthropic-platform", "anthropic"),
            ("google-platform", "google"),
            ("openai-platform", "openai"),
            ("other-platform", "other-platform"),
        ] {
            let data = payload("build", "/producer/root", 13, 17, 1_000).replace(
                r#""providerID":"anthropic""#,
                &format!(r#""providerID":"{name}""#),
            );
            assert!(data.contains(name));
            let (_temp, state) = drain_one(&data, 0);
            assert_eq!(recorded_providers(&state), [vendor]);
        }
    }

    fn recorded_providers(state: &SharedState) -> Vec<String> {
        state
            .with_conn(|conn| {
                conn.prepare("SELECT provider FROM usage_event ORDER BY event_key")
                    .and_then(|mut statement| {
                        statement
                            .query_map([], |row| row.get(0))?
                            .collect::<rusqlite::Result<_>>()
                    })
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    /// Leave the ledger as it was before the readers used the vendor's name.
    fn store_under_paid_account_name(state: &SharedState) {
        state
            .ordered_write(|tx| {
                tx.execute_batch(
                    "DROP TRIGGER usage_event_update_guard;
                     UPDATE usage_event SET provider=provider||'-platform';
                     DELETE FROM source_runtime;",
                )
                .map(|()| ((), true))
                .map_err(|error| error.to_string())
            })
            .unwrap();
    }

    /// Reading an old call again neither sets it aside nor rewrites it, and a
    /// copy of it in a forked session is still recognised.
    #[test]
    fn an_opencode_call_stored_under_a_paid_account_name_is_read_again_and_forked() {
        let (_temp, path, db) = fork_database();
        insert_original(&db);
        let state = test_state();
        OpenCodeSource::at(&path)
            .drain(&state, 10_000, &NEVER_STOP)
            .unwrap();
        store_under_paid_account_name(&state);
        insert_fork(&db);
        db.execute(
            "UPDATE message SET data=json_set(data,'$.providerID','anthropic-platform')",
            [],
        )
        .unwrap();
        let again = OpenCodeSource::at(&path)
            .drain(&state, 10_001, &NEVER_STOP)
            .unwrap();
        assert_eq!(
            (
                again.rows_recorded,
                again.exact_redeliveries,
                again.quarantined_redeliveries,
                again.copies_skipped
            ),
            (0, 2, 0, 2)
        );
        assert_eq!(recorded_providers(&state), ["anthropic-platform"; 2]);
        assert_eq!(recorded(&state), [2, 26, 2, 2]);
    }

    /// The fork's own session is proof enough once its parent is deleted. With
    /// both sessions gone nothing proves a copy, and the calls are recorded.
    #[test]
    fn an_opencode_fork_of_a_deleted_session_is_skipped_only_while_its_own_session_remains() {
        for (deleted, expected) in [("id='original'", [2, 26, 2, 2]), ("1", [4, 52, 4, 4])] {
            let (_temp, path, db) = fork_database();
            insert_original(&db);
            let state = test_state();
            let source = OpenCodeSource::at(&path);
            source.drain(&state, 10_000, &NEVER_STOP).unwrap();
            insert_fork(&db);
            db.execute("DELETE FROM message WHERE session_id='original'", [])
                .unwrap();
            db.execute(&format!("DELETE FROM session WHERE {deleted}"), [])
                .unwrap();
            source.drain(&state, 10_001, &NEVER_STOP).unwrap();
            assert_eq!(recorded(&state), expected, "deleted {deleted}");
        }
    }

    /// Any stored fact that differs, or a missing completed time, means the
    /// call is not a copy even though its session is younger.
    #[test]
    fn an_opencode_call_that_differs_from_the_original_is_not_a_copy() {
        for change in [
            "'$.tokens.cache.read',6",
            "'$.modelID','claude-opus-5'",
            "'$.providerID','other'",
            "'$.finish','length'",
            "'$.time.created',1001",
            "'$.time.completed',NULL",
        ] {
            let (_temp, path, db) = fork_database();
            insert_message(&db, "msg-a1", "original", 1_000, 1_000);
            insert_message(&db, "msg-b1", "forked", 1_000, 5_001);
            db.execute(
                &format!("UPDATE message SET data=json_set(data,{change}) WHERE id='msg-b1'"),
                [],
            )
            .unwrap();
            let state = test_state();
            let outcome = OpenCodeSource::at(&path)
                .drain(&state, 10_000, &NEVER_STOP)
                .unwrap();
            assert_eq!(
                (outcome.rows_recorded, outcome.copies_skipped),
                (2, 0),
                "{change}"
            );
        }
    }

    #[test]
    fn reasoning_measurement_is_stored_as_given_not_subtracted() {
        let (_temp, state) = drain_one(
            &payload("build", "/producer/root", 4, 9, 1_700_000_000_001),
            999_999,
        );
        let quantities: (i64, i64) = state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT
                           MAX(CASE WHEN role='output' THEN quantity_units END),
                           MAX(CASE WHEN role='reasoning' THEN quantity_units END)
                         FROM measurement",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(quantities, (4, 9));
    }

    #[test]
    fn zero_width_space_work_class_is_stored_byte_identical() {
        let agent = "\u{200b}Alfonso - CTO";
        let (_temp, state) = drain_one(
            &payload(agent, "/producer/root", 4, 9, 1_700_000_000_001),
            999_999,
        );
        let stored: String = state
            .with_conn(|connection| {
                connection
                    .query_row("SELECT work_class FROM usage_event", [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(stored.as_bytes(), agent.as_bytes());
    }

    #[test]
    fn stored_project_root_comes_from_message_path_not_session_directory() {
        let (_temp, state) = drain_one(
            &payload("build", "/producer/declared/root", 4, 9, 1_700_000_000_001),
            999_999,
        );
        let stored: String = state
            .with_conn(|connection| {
                connection
                    .query_row("SELECT project_root FROM usage_event", [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(stored, "/producer/declared/root");
    }

    #[test]
    fn stored_output_ignores_session_token_rollup() {
        let (_temp, state) = drain_one(
            &payload("build", "/producer/root", 7, 11, 1_700_000_000_001),
            999_999,
        );
        let stored: i64 = state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT quantity_units FROM measurement WHERE role='output'",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(stored, 7);
    }

    #[test]
    fn durable_cursor_advances_and_second_drain_reads_strictly_fewer_rows() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        insert_message(&connection, "msg-oldest", "session-1", 10, 20);
        insert_message(&connection, "msg-newest", "session-1", 30, 40);
        drop(connection);
        let state = test_state();
        // The second drain must be a full pass for its cursor to be under
        // test; under the default cadence it would be a tail read.
        let source = OpenCodeSource::full_pass_every_tick(&path);

        let first = source.drain(&state, 100, &NEVER_STOP).unwrap();
        let second = source.drain(&state, 200, &NEVER_STOP).unwrap();

        assert_eq!(first.raw.records, 2);
        assert_eq!(first.rows_recorded, 2);
        assert_eq!(second.raw.records, 1);
        assert!(second.raw.records < first.raw.records);
        assert_eq!(second.exact_redeliveries, 1);
        assert_eq!(runtime_cursor(&state), ("msg-oldest".to_string(), 40, 40));
    }

    /// The inclusive cursor makes every drain read its boundary message again.
    /// That re-read is ours, not OpenCode sending the message twice, so it is
    /// an exact redelivery that leaves no redelivery_log row.
    #[test]
    fn boundary_reread_is_an_exact_redelivery_without_a_redelivery_log_row() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        insert_message(&connection, "msg-only", "session-1", 10, 20);
        drop(connection);
        let state = test_state();
        // The boundary re-read happens only in a full pass.
        let source = OpenCodeSource::full_pass_every_tick(&path);

        source.drain(&state, 100, &NEVER_STOP).unwrap();
        let second = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(second.exact_redeliveries, 1);
        let logged: i64 = state
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM redelivery_log", [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(logged, 0);
    }

    #[test]
    fn tied_timestamp_boundary_is_inclusive_so_no_message_is_skipped() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        insert_message(&connection, "msg-oldest", "session-1", 10, 10);
        insert_message(&connection, "msg-tied-a", "session-1", 20, 20);
        insert_message(&connection, "msg-tied-b", "session-1", 21, 20);
        insert_message(&connection, "msg-later", "session-1", 30, 30);
        drop(connection);
        let state = test_state();
        let source = OpenCodeSource::at(&path);

        let first = source
            .drain_with_limit(&state, 100, 2, &NEVER_STOP)
            .unwrap();
        assert_eq!(first.consumed_ordinal, Some(20));
        assert_eq!(first.rows_recorded, 3);

        // The two tied rows fill the whole page at the cursor's own time, so
        // the cutoff moves to the next update time: both tied rows are read
        // again (free exact redeliveries) together with the later row, and
        // the cursor passes the tie instead of staying on it for good.
        let second = source
            .drain_with_limit(&state, 200, 2, &NEVER_STOP)
            .unwrap();
        assert_eq!(second.consumed_ordinal, Some(30));
        assert_eq!(second.raw.records, 3);
        assert_eq!(second.exact_redeliveries, 2);
        assert_eq!(second.rows_recorded, 1);

        let (tied_b, later): (i64, i64) = state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT
                           (SELECT COUNT(*) FROM usage_event WHERE producer_ref='msg-tied-b'),
                           (SELECT COUNT(*) FROM usage_event WHERE producer_ref='msg-later')",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(tied_b, 1, "the second tied message must be ingested");
        assert_eq!(later, 1, "the cursor must pass a tie that fills a page");
    }

    #[test]
    #[cfg(any(unix, windows))]
    fn changed_opencode_file_identity_replays_below_the_cursor() {
        for restart in [true, false] {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("opencode.db");
            let conn = create_database(&path);
            insert_message(&conn, "front", "session", 10, 10);
            insert_message(&conn, "tail", "session", 30, 30);
            drop(conn);
            let state = test_state();
            let mut source = OpenCodeSource::at(&path);
            assert_eq!(
                source
                    .drain(&state, 100, &NEVER_STOP)
                    .unwrap()
                    .rows_recorded,
                2
            );

            let staged = temp.path().join("replacement.db");
            let conn = create_database(&staged);
            insert_message(&conn, "front", "session", 10, 10);
            insert_message(&conn, "restored", "session", 20, 20);
            insert_message(&conn, "tail", "session", 30, 30);
            drop(conn);
            fs::rename(&path, temp.path().join("original.db")).unwrap();
            fs::rename(&staged, &path).unwrap();
            if restart {
                source = OpenCodeSource::at(&path);
            }

            let result = source.drain(&state, 200, &NEVER_STOP).unwrap();
            assert_eq!(result.pass, Some(OpenCodePass::Full));
            assert_eq!(result.rows_recorded, 1, "restart: {restart}");
            assert_eq!(result.exact_redeliveries, 2);
            assert_eq!(
                ledger_count(
                    &state,
                    "SELECT COUNT(*) FROM usage_event WHERE producer_ref='restored'"
                ),
                1
            );
            assert_eq!(runtime_cursor(&state), ("front".to_string(), 30, 30));
        }
    }

    #[test]
    #[cfg(any(unix, windows))]
    fn opencode_device_change_keeps_cursor_on_restart_and_remount() {
        use super::fixtures::{change_cursor_device, cursor_identity, cursor_test_home};

        for declared in [false, true] {
            for restart in [false, true] {
                let temp = TempDir::new().unwrap();
                let path = temp.path().join("opencode.db");
                let conn = create_database(&path);
                insert_message(&conn, "front", "session", 10, 10);
                insert_message(&conn, "boundary", "session", 30, 30);
                let state = test_state();
                let home = cursor_test_home(declared, OPENCODE_SOURCE_KEY, "v1");
                let open = || OpenCodeSource::declared(path.clone(), home.clone());
                let mut source = open();
                assert_eq!(
                    source
                        .drain(&state, 100, &NEVER_STOP)
                        .unwrap()
                        .rows_recorded,
                    2
                );
                let actual = cursor_identity(&state, &home).unwrap();
                change_cursor_device(&state, &home);
                assert_ne!(
                    cursor_identity(&state, &home).as_deref(),
                    Some(actual.as_str())
                );
                if restart {
                    source = open();
                } else {
                    source.drain(&state, 110, &NEVER_STOP).unwrap();
                    let mut cache = source.cache.lock().unwrap();
                    assert!(cache.tail_after_rowid.is_some());
                    assert_eq!(cache.reader.is_some(), home.retains_connection());
                    cache.signature.as_mut().unwrap().change_device_for_test();
                    cache.open_rows.insert(999, 110);
                }

                insert_message(&conn, "new", "session", 40, 40);
                let page = source.drain(&state, 200, &NEVER_STOP).unwrap();
                assert_eq!(page.pass, Some(OpenCodePass::Full));
                assert_eq!(page.rows_recorded, 1);
                // The normal inclusive boundary is reread, but no earlier row is read.
                assert_eq!(
                    page.raw.records, 2,
                    "declared: {declared}, restart: {restart}"
                );
                assert_eq!(page.exact_redeliveries, 1);
                assert_eq!(page.consumed_ordinal, Some(40));
                assert_eq!(cursor_identity(&state, &home), Some(actual));
                let cache = source.cache.lock().unwrap();
                assert!(cache.reader.is_none() && cache.tail_after_rowid.is_none());
                assert!(cache.open_rows.is_empty());
                drop(cache);

                insert_message(&conn, "after-match", "session", 50, 50);
                let page = open().drain(&state, 300, &NEVER_STOP).unwrap();
                assert_eq!(page.raw.records, 2);
                assert_eq!(page.rows_recorded, 1);
                assert_eq!(page.consumed_ordinal, Some(50));
                assert_eq!(ledger_count(&state, "SELECT COUNT(*) FROM usage_event"), 4);
            }
        }
    }

    #[test]
    #[cfg(any(unix, windows))]
    fn opencode_device_change_without_lineage_replays_history() {
        use super::fixtures::{cursor_test_home, set_cursor_identity};

        for declared in [false, true] {
            for replace in [false, true] {
                let temp = TempDir::new().unwrap();
                let path = temp.path().join("opencode.db");
                let conn = create_database(&path);
                insert_message(&conn, "front", "session", 10, 10);
                insert_message(&conn, "boundary", "session", 30, 30);
                let state = test_state();
                let home = cursor_test_home(declared, OPENCODE_SOURCE_KEY, "v1");
                let open = || OpenCodeSource::declared(path.clone(), home.clone());
                open().drain(&state, 100, &NEVER_STOP).unwrap();
                let conn = if replace {
                    drop(conn);
                    fs::rename(&path, temp.path().join("old.db")).unwrap();
                    let conn = create_database(&path);
                    insert_message(&conn, "new-front", "session", 15, 15);
                    conn
                } else {
                    conn.execute("DELETE FROM message WHERE id='front'", [])
                        .unwrap();
                    conn
                };
                insert_message(&conn, "below-cursor", "session", 20, 20);
                let file = fs::File::open(&path).unwrap();
                let mut signature = FileSignature::capture(&file, &file.metadata().unwrap());
                signature.change_device_for_test();
                set_cursor_identity(&state, &home, &signature.identity_key().unwrap());

                let page = open().drain(&state, 200, &NEVER_STOP).unwrap();
                assert_eq!(page.raw.records, 2);
                assert_eq!(page.rows_recorded, if replace { 2 } else { 1 });
                assert_eq!(
                    ledger_count(&state, "SELECT COUNT(*) FROM usage_event"),
                    if replace { 4 } else { 3 }
                );
            }
        }
    }

    #[test]
    #[cfg(any(unix, windows))]
    fn opencode_shrink_and_legacy_cursor_keep_the_time_position() {
        for legacy in [false, true] {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("opencode.db");
            let conn = create_database(&path);
            insert_message(&conn, "front", "session", 10, 10);
            insert_message(&conn, "tail", "session", 30, 30);
            let state = test_state();
            let mut source = OpenCodeSource::at(&path);
            source.drain(&state, 100, &NEVER_STOP).unwrap();
            insert_message(&conn, "below-cursor", "session", 20, 20);
            if legacy {
                state.with_conn(|conn| {
                    conn.execute("UPDATE source_runtime SET file_identity=NULL WHERE source_key='opencode'", [])
                        .map_err(|e| e.to_string())
                }).unwrap();
                source = OpenCodeSource::at(&path);
            } else {
                source
                    .cache
                    .lock()
                    .unwrap()
                    .signature
                    .as_mut()
                    .unwrap()
                    .simulate_shrink();
            }
            let outcome = source.drain(&state, 200, &NEVER_STOP).unwrap();
            assert_eq!(outcome.pass, Some(OpenCodePass::Full));
            assert_eq!(outcome.rows_recorded, 0, "legacy cursor: {legacy}");
            assert_eq!(outcome.exact_redeliveries, 1);
            assert_eq!(runtime_cursor(&state).1, 30);
            assert_eq!(ledger_count(&state,
                "SELECT COUNT(*) FROM source_runtime WHERE source_key='opencode' AND file_identity IS NOT NULL"
            ), 1);
        }
    }

    #[test]
    fn opencode_cursor_write_without_identity_keeps_known_identity_in_both_homes() {
        let state = test_state();
        super::super::harness_drain::ensure_runtime_row(&state, OPENCODE_SOURCE_KEY).unwrap();
        for home in [
            CursorHome::Runtime(OPENCODE_SOURCE_KEY),
            CursorHome::Declared {
                source_key: "declared-test",
                store: "store".into(),
                layout: "v1",
            },
        ] {
            state
                .ordered_write(|tx| {
                    let mut cursor = PageCursor {
                        has_more: false,
                        lineage: "front",
                        consumed_ordinal: 10,
                        high_water_ordinal: 10,
                        file_identity: Some("0000000000000000:ffffffffffffffff"),
                        unread_beyond: false,
                        complete_pass: None,
                    };
                    home.record_read_in_tx(tx, Some(&cursor), 100)
                        .map_err(|e| e.to_string())?;
                    cursor.consumed_ordinal = 20;
                    cursor.high_water_ordinal = 20;
                    cursor.file_identity = None;
                    home.record_read_in_tx(tx, Some(&cursor), 200)
                        .map_err(|e| e.to_string())?;
                    Ok(((), true))
                })
                .unwrap();
            assert_eq!(
                home.read_position(
                    &state,
                    FileSignature {
                        identity: Some((0, u64::MAX)),
                        db_len: 0
                    },
                    None
                )
                .unwrap()
                .unwrap()
                .cursor
                .ordinal,
                20
            );
            assert!(home
                .read_position(
                    &state,
                    FileSignature {
                        identity: Some((0, u64::MAX - 1)),
                        db_len: 0
                    },
                    None
                )
                .unwrap()
                .is_none());
        }
    }

    #[test]
    fn different_oldest_message_lineage_resets_replaced_store_cursor() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let first_store = create_database(&path);
        insert_message(&first_store, "old-store-first", "session-old", 10, 20);
        insert_message(&first_store, "old-store-last", "session-old", 30, 40);
        drop(first_store);
        let state = test_state();
        let source = OpenCodeSource::at(&path);
        source.drain(&state, 100, &NEVER_STOP).unwrap();

        fs::remove_file(&path).unwrap();
        let replacement = create_database(&path);
        insert_message(&replacement, "new-store-first", "session-new", 1, 5);
        drop(replacement);

        let outcome = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(outcome.rows_recorded, 1);
        assert_eq!(
            runtime_cursor(&state),
            ("new-store-first".to_string(), 5, 5)
        );
        let replacement_rows: i64 = state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM usage_event
                         WHERE producer='opencode' AND producer_ref='new-store-first'",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(replacement_rows, 1, "replacement rows must not be skipped");
    }

    /// OpenCode deletes sessions. When the deleted session held every row at or
    /// above the cursor, the store maximum falls below the cursor while the
    /// oldest row (and so the lineage) is unchanged. The next full pass must
    /// succeed with no new rows and keep the cursor; a later row stamped above
    /// the old cursor is then recorded exactly once.
    ///
    /// No row with `time_updated` between the remaining maximum and the old
    /// cursor is inserted here. OpenCode stamps `time_updated` with `Date.now()`
    /// on every insert and upsert (see the page-cutoff comment in
    /// `opencode_schema`), and the cursor is at most the snapshot maximum, no
    /// later than the wall clock at read time, so a genuine later write lands
    /// at or above the cursor. A backdated row in that gap would only arise
    /// from the documented clock-step or write-lock races, not from an
    /// ordinary OpenCode write, so fabricating one would not represent the
    /// producer.
    #[test]
    fn deleted_session_below_the_cursor_keeps_the_cursor_and_reads_later_rows_once() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        insert_message(&connection, "msg-keep-oldest", "session-keep", 10, 10);
        insert_message(&connection, "msg-keep-mid", "session-keep", 20, 20);
        insert_message(&connection, "msg-gone-newest", "session-gone", 30, 40);
        let state = test_state();
        // Every drain here is a full pass: the cursor-versus-maximum check
        // under test lives in the full page read, and the tail would only
        // reach it indirectly through its stale-rowid fallback.
        let source = OpenCodeSource::full_pass_every_tick(&path);

        let first = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(first.rows_recorded, 3);
        assert_eq!(
            runtime_cursor(&state),
            ("msg-keep-oldest".to_string(), 40, 40)
        );
        assert_eq!(
            ledger_count(
                &state,
                "SELECT SUM(quantity_units) FROM measurement WHERE role='output'"
            ),
            39
        );

        connection
            .execute("DELETE FROM message WHERE session_id='session-gone'", [])
            .unwrap();
        let second = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(second.rows_recorded, 0);
        assert_eq!(second.exact_redeliveries, 0);
        assert_eq!(
            runtime_cursor(&state),
            ("msg-keep-oldest".to_string(), 40, 40),
            "the cursor is unchanged"
        );
        assert_eq!(ledger_count(&state, "SELECT COUNT(*) FROM usage_event"), 3);
        assert_eq!(
            ledger_count(
                &state,
                "SELECT SUM(quantity_units) FROM measurement WHERE role='output'"
            ),
            39
        );

        insert_message(&connection, "msg-new", "session-new", 45, 50);
        drop(connection);
        let third = source.drain(&state, 300, &NEVER_STOP).unwrap();
        assert_eq!(third.rows_recorded, 1);
        let fourth = source.drain(&state, 400, &NEVER_STOP).unwrap();
        assert_eq!(fourth.rows_recorded, 0);
        assert_eq!(fourth.exact_redeliveries, 1);
        let new_rows: i64 = state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT COUNT(*) FROM usage_event WHERE producer_ref='msg-new'",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            new_rows, 1,
            "the row above the old cursor is recorded exactly once"
        );
        assert_eq!(ledger_count(&state, "SELECT COUNT(*) FROM usage_event"), 4);
        assert_eq!(
            ledger_count(
                &state,
                "SELECT SUM(quantity_units) FROM measurement WHERE role='output'"
            ),
            52
        );
    }

    /// Lifecycle states of one assistant message, following OpenCode's
    /// processor: created with zero tokens, then `finish` and the final tokens
    /// at finish-step, then `time.completed` at cleanup. A process that dies
    /// between the last two leaves the row in the `Finished` state forever.
    #[derive(Clone, Copy)]
    enum Lifecycle {
        InFlight,
        Finished,
        Completed,
    }

    const FINAL_TOKENS: (u64, u64, u64, u64, u64) = (2, 380, 11, 251_076, 443);

    fn lifecycle_payload(state: Lifecycle) -> String {
        let (input, output, reasoning, cache_read, cache_write) = match state {
            Lifecycle::InFlight => (0, 0, 0, 0, 0),
            Lifecycle::Finished | Lifecycle::Completed => FINAL_TOKENS,
        };
        let mut value = serde_json::json!({
            "role": "assistant",
            "agent": "build",
            "modelID": "claude-sonnet-4",
            "providerID": "anthropic",
            "path": {"root": "/producer/root"},
            "time": {"created": 1_700_000_000_000_i64},
            "tokens": {
                "input": input,
                "output": output,
                "reasoning": reasoning,
                "cache": {"read": cache_read, "write": cache_write}
            }
        });
        if matches!(state, Lifecycle::Finished | Lifecycle::Completed) {
            value["finish"] = serde_json::json!("tool-calls");
        }
        if matches!(state, Lifecycle::Completed) {
            value["time"]["completed"] = serde_json::json!(1_700_000_009_000_i64);
        }
        value.to_string()
    }

    fn write_lifecycle(connection: &Connection, id: &str, updated: i64, state: Lifecycle) {
        connection
            .execute(
                "INSERT INTO message (id,session_id,time_created,time_updated,data)
                 VALUES (?1,'session-1',10,?2,?3)
                 ON CONFLICT(id) DO UPDATE SET time_updated=?2,data=?3",
                params![id, updated, lifecycle_payload(state)],
            )
            .unwrap();
    }

    fn ledger_count(state: &SharedState, sql: &str) -> i64 {
        state
            .with_conn(|connection| {
                connection
                    .query_row(sql, [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn stored_measurements(state: &SharedState, producer_ref: &str) -> Vec<(String, i64)> {
        state
            .with_conn(|connection| {
                let mut statement = connection
                    .prepare(
                        "SELECT m.role,m.quantity_units FROM measurement m
                         JOIN usage_event e ON e.event_key=m.event_key
                         WHERE e.producer='opencode' AND e.producer_ref=?1
                         ORDER BY m.role",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([producer_ref], |row| Ok((row.get(0)?, row.get(1)?)))
                    .map_err(|error| error.to_string())?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string());
                rows
            })
            .unwrap()
    }

    fn final_measurements() -> Vec<(String, i64)> {
        let (input, output, reasoning, cache_read, cache_write) = FINAL_TOKENS;
        let mut expected = vec![
            ("cache_read".to_string(), cache_read as i64),
            ("cache_write".to_string(), cache_write as i64),
            ("input".to_string(), input as i64),
            ("output".to_string(), output as i64),
            ("reasoning".to_string(), reasoning as i64),
        ];
        expected.sort();
        expected
    }

    #[test]
    fn in_flight_message_is_not_ingested() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        write_lifecycle(&connection, "msg-streaming", 20, Lifecycle::InFlight);
        drop(connection);
        let state = test_state();

        let outcome = OpenCodeSource::at(&path)
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();

        assert_eq!(outcome.rows_recorded, 0);
        assert_eq!(
            ledger_count(&state, "SELECT COUNT(*) FROM usage_event"),
            0,
            "a streaming message's zero tokens must not reach the ledger"
        );
    }

    /// Skipping an in-flight row is only correct if a later drain picks it up
    /// once final. This drives the cursor past the in-flight row (a later
    /// completed row sets the page boundary), then completes the row at a
    /// later `time_updated`, as OpenCode's completion write does.
    #[test]
    fn in_flight_message_completed_later_is_ingested_with_final_figures_and_no_quarantine() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        write_lifecycle(&connection, "msg-streaming", 20, Lifecycle::InFlight);
        write_lifecycle(&connection, "msg-other", 30, Lifecycle::Completed);
        let state = test_state();
        // Full passes only: this is about the durable cursor moving past an
        // in-flight row. The tail picks the same row up by rowid, which
        // would pass this test without exercising the cursor at all.
        let source = OpenCodeSource::full_pass_every_tick(&path);

        let first = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(first.consumed_ordinal, Some(30), "cursor passed the row");

        write_lifecycle(&connection, "msg-streaming", 40, Lifecycle::Completed);
        drop(connection);
        let second = source.drain(&state, 200, &NEVER_STOP).unwrap();

        // The quarantine is asserted first: it is what an ingested zero
        // followed by the completed figure produces in a write-once ledger.
        assert_eq!(
            ledger_count(&state, "SELECT COUNT(*) FROM rejected_delivery"),
            0,
            "the completed figure must not be rejected"
        );
        assert_eq!(
            first.quarantined_redeliveries + second.quarantined_redeliveries,
            0
        );
        assert_eq!(
            stored_measurements(&state, "msg-streaming"),
            final_measurements()
        );
    }

    /// OpenCode stamps `time_updated` with the wall clock in milliseconds, so
    /// a completion can share the cursor's exact timestamp. The inclusive
    /// lower bound must still select it.
    #[test]
    fn completion_at_the_cursor_timestamp_is_still_ingested() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        write_lifecycle(&connection, "msg-streaming", 20, Lifecycle::InFlight);
        write_lifecycle(&connection, "msg-other", 30, Lifecycle::Completed);
        let state = test_state();
        // Full passes only: the inclusive lower bound is what is under test,
        // and the tail would ingest the completion without consulting it.
        let source = OpenCodeSource::full_pass_every_tick(&path);

        let first = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(first.consumed_ordinal, Some(30));

        write_lifecycle(&connection, "msg-streaming", 30, Lifecycle::Completed);
        drop(connection);
        source.drain(&state, 200, &NEVER_STOP).unwrap();

        assert_eq!(
            stored_measurements(&state, "msg-streaming"),
            final_measurements()
        );
    }

    /// A process that dies between finish-step and cleanup leaves `finish`
    /// and the final tokens but never `time.completed`. Those tokens were
    /// consumed and must be ingested.
    #[test]
    fn aborted_message_with_finish_but_no_completion_is_ingested() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        write_lifecycle(&connection, "msg-aborted", 20, Lifecycle::Finished);
        drop(connection);
        let state = test_state();

        OpenCodeSource::at(&path)
            .drain(&state, 100, &NEVER_STOP)
            .unwrap();

        assert_eq!(
            stored_measurements(&state, "msg-aborted"),
            final_measurements()
        );
    }

    /// Ingesting at `finish` is only safe if the later cleanup write, which
    /// adds `time.completed`, changes nothing the reader maps. This compares
    /// the mapped requests for both states directly, then checks the ledger
    /// sees the completed row as an exact redelivery.
    #[test]
    fn finished_and_completed_states_map_to_identical_requests() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        write_lifecycle(&connection, "msg-turn", 20, Lifecycle::Finished);
        let state = test_state();
        let source = OpenCodeSource::at(&path);

        let finished_page = read_opencode_page(&path, None, 10, &NEVER_STOP).unwrap();
        source.drain(&state, 100, &NEVER_STOP).unwrap();
        write_lifecycle(&connection, "msg-turn", 40, Lifecycle::Completed);
        drop(connection);
        let completed_page = read_opencode_page(&path, None, 10, &NEVER_STOP).unwrap();
        let second = source.drain(&state, 200, &NEVER_STOP).unwrap();

        let finished = finished_page
            .messages
            .into_iter()
            .map(|message| map_message(message).unwrap())
            .collect::<Vec<_>>();
        let completed = completed_page
            .messages
            .into_iter()
            .map(|message| map_message(message).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(finished.len(), 1);
        assert_eq!(finished, completed);
        assert_eq!(second.exact_redeliveries, 1);
        assert_eq!(
            ledger_count(&state, "SELECT COUNT(*) FROM rejected_delivery"),
            0
        );
    }

    /// The tail's blind spot, shaped like the messages measured newer than
    /// their session: the session row's `time_updated` is never bumped, and a
    /// row turns final only after it left the open set (here because it had
    /// been open longer than the open-row TTL, as a turn abandoned by a dead
    /// process is). Only the periodic full pass can ingest it.
    #[test]
    fn a_change_the_tail_cannot_see_is_ingested_by_the_periodic_full_pass() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        connection
            .execute_batch(
                "ALTER TABLE session ADD COLUMN time_updated INTEGER NOT NULL DEFAULT 0;
                 INSERT INTO session (id,directory,tokens_output,time_updated)
                 VALUES ('session-1','/project',0,5);",
            )
            .unwrap();
        write_lifecycle(&connection, "msg-abandoned", 20, Lifecycle::InFlight);
        let state = test_state();
        let source = OpenCodeSource::with_cadence(
            OpenCodeRoot::Path(path.clone()),
            OpenCodeCadence {
                full_pass_interval_ms: 1_000,
                open_row_ttl_ms: 100,
                ..PRODUCTION_CADENCE
            },
        );

        let first = source.drain(&state, 1_000, &NEVER_STOP).unwrap();
        assert_eq!(first.pass, Some(OpenCodePass::Full));
        write_lifecycle(&connection, "msg-other", 30, Lifecycle::Completed);
        let seeded = source.drain(&state, 1_100, &NEVER_STOP).unwrap();
        assert_eq!(seeded.pass, Some(OpenCodePass::Tail));
        assert_eq!(seeded.rows_recorded, 1, "the tail ingests the new row");

        write_lifecycle(&connection, "msg-abandoned", 40, Lifecycle::Completed);
        let blind = source.drain(&state, 1_200, &NEVER_STOP).unwrap();
        assert_eq!(blind.pass, Some(OpenCodePass::Tail));
        assert!(
            stored_measurements(&state, "msg-abandoned").is_empty(),
            "the tail must not see this row, or this test does not exercise the full pass"
        );

        let full = source.drain(&state, 2_000, &NEVER_STOP).unwrap();
        assert_eq!(full.pass, Some(OpenCodePass::Full));
        assert_eq!(
            stored_measurements(&state, "msg-abandoned"),
            final_measurements()
        );
        assert_eq!(
            ledger_count(&state, "SELECT COUNT(*) FROM rejected_delivery"),
            0
        );
    }

    /// A pass that takes minutes to read runs again after hours, or when the UTC
    /// day changes. The first one after a tail started without knowing which
    /// older calls were in flight still comes after an hour.
    #[test]
    fn a_costly_full_pass_runs_less_often_once_nothing_is_owed() {
        use crate::refresher::full_pass_schedule::test_clock;
        const HOUR: i64 = 60 * 60 * 1_000;
        const MIDNIGHT: i64 = 1_000 * 24 * HOUR;
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        for call in 0..3 {
            let id = format!("msg-{call}");
            write_lifecycle(&connection, &id, 20 + call, Lifecycle::Completed);
        }
        let state = test_state();
        let source = OpenCodeSource::with_cadence(
            OpenCodeRoot::Path(path),
            OpenCodeCadence {
                seed_rows: 1,
                ..PRODUCTION_CADENCE
            },
        );
        test_clock::set_step(std::time::Duration::from_secs(90));
        let mut passes = Vec::new();
        for hour in 0..=16 {
            for minute in [0, 1] {
                let now = MIDNIGHT + hour * HOUR + minute * 60_000;
                let drained = source.drain(&state, now, &NEVER_STOP).unwrap();
                if drained.pass == Some(OpenCodePass::Full) {
                    passes.push((hour, minute));
                }
            }
        }
        test_clock::set_step(std::time::Duration::ZERO);
        // 200 times 90 seconds are five hours.
        assert_eq!(passes, [(0, 0), (1, 0), (6, 0), (11, 0), (16, 0)]);
    }

    #[test]
    fn an_evicted_open_row_keeps_the_pass_hourly_as_long_as_a_tail_would_watch_it() {
        let ttl = PRODUCTION_CADENCE.open_row_ttl_ms;
        let cache = OpenCodeCache {
            evicted_at: Some(1_000),
            ..OpenCodeCache::default()
        };
        assert!(cache.pass_owed(1_000 + ttl, &PRODUCTION_CADENCE));
        assert!(!cache.pass_owed(1_001 + ttl, &PRODUCTION_CADENCE));
        assert!(!OpenCodeCache::default().pass_owed(0, &PRODUCTION_CADENCE));
    }

    /// An ordinary new turn reaches the ledger on the very next tick through
    /// the tail, long before a full pass is due, and the tail leaves the
    /// durable cursor where the last full pass put it.
    #[test]
    fn a_new_message_is_ingested_by_the_tail_on_the_next_tick_without_a_full_pass() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        write_lifecycle(&connection, "msg-first", 20, Lifecycle::Completed);
        let state = test_state();
        let source = OpenCodeSource::at(&path);

        let first = source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(first.pass, Some(OpenCodePass::Full));
        write_lifecycle(&connection, "msg-new", 30, Lifecycle::Completed);
        let next = source.drain(&state, 200, &NEVER_STOP).unwrap();

        assert_eq!(next.pass, Some(OpenCodePass::Tail));
        assert_eq!(next.rows_recorded, 1);
        assert_eq!(stored_measurements(&state, "msg-new"), final_measurements());
        assert_eq!(
            runtime_cursor(&state),
            ("msg-first".to_string(), 20, 20),
            "only a full pass may move the durable cursor"
        );
    }

    /// Tokens-final through the tail: a row the tail saw in flight is looked
    /// up again by rowid and ingested once final, with its final figures.
    #[test]
    fn an_open_row_the_tail_saw_is_ingested_by_the_tail_once_final() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        write_lifecycle(&connection, "msg-first", 20, Lifecycle::Completed);
        let state = test_state();
        let source = OpenCodeSource::at(&path);
        source.drain(&state, 100, &NEVER_STOP).unwrap();

        write_lifecycle(&connection, "msg-streaming", 30, Lifecycle::InFlight);
        let streaming = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(streaming.pass, Some(OpenCodePass::Tail));
        assert!(stored_measurements(&state, "msg-streaming").is_empty());

        write_lifecycle(&connection, "msg-streaming", 40, Lifecycle::Completed);
        let completed = source.drain(&state, 300, &NEVER_STOP).unwrap();
        assert_eq!(completed.pass, Some(OpenCodePass::Tail));
        assert_eq!(completed.quarantined_redeliveries, 0);
        assert_eq!(
            stored_measurements(&state, "msg-streaming"),
            final_measurements()
        );
    }

    /// Drives a store of `rows` finished messages to a steady state and
    /// returns the SQLite cost of a tick that finds nothing new.
    fn steady_state_tick_cost(rows: i64) -> OpenCodeScanCost {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let mut connection = create_database(&path);
        let tx = connection.transaction().unwrap();
        for index in 0..rows {
            insert_message(&tx, &format!("msg-{index}"), "session-1", index, index + 1);
        }
        tx.commit().unwrap();
        drop(connection);
        let state = test_state();
        let source = OpenCodeSource::at(&path);

        // A first read takes several pages at 5,000 rows.
        while !source.full_pass_reached_high_water() {
            assert_eq!(
                source.drain(&state, 100, &NEVER_STOP).unwrap().pass,
                Some(OpenCodePass::Full)
            );
        }
        // The first tail read in a process reads the seed window.
        assert_eq!(
            source.drain(&state, 200, &NEVER_STOP).unwrap().pass,
            Some(OpenCodePass::Tail)
        );
        let steady = source.drain(&state, 300, &NEVER_STOP).unwrap();
        assert_eq!(steady.pass, Some(OpenCodePass::Tail));
        assert_eq!(steady.rows_recorded + steady.exact_redeliveries, 0);
        steady.cost
    }

    /// With nothing new, a tick's work does not grow with the table. Asserted
    /// on SQLite's own step counters, not on time.
    #[test]
    fn a_steady_state_tick_does_not_scan_the_message_table() {
        let small = steady_state_tick_cost(10);
        let large = steady_state_tick_cost(5_000);

        assert_eq!(large.fullscan_steps, 0, "no full scan of message");
        assert!(large.vm_steps > 0, "the tail read did run");
        assert_eq!(
            large, small,
            "the same tick must cost the same at 10 and at 5,000 rows"
        );
    }

    /// A store replaced by overwriting the file in place keeps its inode, is
    /// no smaller and has more rows, so the inode, shrink and rowid
    /// regression checks are all blind to it, as they are on a file system
    /// that hands a recreated file the inode number just freed. Only the
    /// front-row fingerprint read from the content can notice, and it must
    /// turn the next tick into a full pass that resets the lineage.
    #[test]
    fn a_replaced_store_resets_lineage_on_the_next_tick_by_its_content() {
        use std::io::Write;

        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let original = create_database(&path);
        insert_message(&original, "old-store-first", "session-old", 10, 20);
        drop(original);
        let state = test_state();
        let source = OpenCodeSource::at(&path);
        source.drain(&state, 100, &NEVER_STOP).unwrap();
        assert_eq!(
            source.drain(&state, 150, &NEVER_STOP).unwrap().pass,
            Some(OpenCodePass::Tail)
        );
        assert_eq!(runtime_cursor(&state).0, "old-store-first");

        let staged = temp.path().join("replacement.db");
        let replacement = create_database(&staged);
        insert_message(&replacement, "new-store-first", "session-new", 1, 5);
        insert_message(&replacement, "new-store-second", "session-new", 2, 6);
        insert_message(&replacement, "new-store-third", "session-new", 3, 7);
        drop(replacement);
        let database = fs::File::open(&path).unwrap();
        let before = FileSignature::capture(&database, &database.metadata().unwrap());
        let bytes = fs::read(&staged).unwrap();
        let mut file = fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        file.write_all(&bytes).unwrap();
        drop(file);
        let after = FileSignature::capture(&database, &database.metadata().unwrap());
        assert!(
            !after.replaces(&before),
            "the file metadata must not reveal the replacement, or this test proves nothing"
        );

        let outcome = source.drain(&state, 200, &NEVER_STOP).unwrap();
        assert_eq!(outcome.pass, Some(OpenCodePass::Full));
        assert_eq!(
            runtime_cursor(&state),
            ("new-store-first".to_string(), 7, 7)
        );
        assert_eq!(
            stored_measurements(&state, "new-store-third").len(),
            5,
            "the replacement's rows are ingested"
        );
    }
    struct BrocaEventSource;

    impl SourceClient for BrocaEventSource {
        fn pull(&self, _since: Option<SourceCursor>, _limit: u32) -> Result<ExportPage, PullError> {
            let event: EventRecordRequest = crate::wire_map::map_fact(
                serde_json::from_value(crate::wire_map::wire_fixture()).unwrap(),
            )
            .unwrap();
            let cursor = SourceCursor {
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
    fn opencode_read_failure_does_not_prevent_broca_or_pi_rows_committing_same_tick() {
        let temp = TempDir::new().unwrap();
        let unreadable_database = temp.path().join("database-is-a-directory");
        fs::create_dir(&unreadable_database).unwrap();
        let opencode = OpenCodeSource::at(unreadable_database);

        let pi_root = temp.path().join("pi");
        let pi_session = pi_root.join("encoded");
        fs::create_dir_all(&pi_session).unwrap();
        fs::write(
            pi_session.join("session.jsonl"),
            concat!(
                r#"{"type":"session","id":"pi-session","timestamp":"2026-09-01T00:00:00.000Z","cwd":"/pi/project"}"#,
                "\n",
                r#"{"type":"message","id":"entry-1","timestamp":"2026-09-01T00:00:01.000Z","message":{"role":"assistant","provider":"anthropic","model":"claude-sonnet-4","responseId":"pi-response","usage":{"input":11,"output":7,"cacheRead":13,"cacheWrite":17,"reasoning":2,"totalTokens":50}}}"#,
                "\n"
            ),
        )
        .unwrap();
        let pi = super::super::pi_source::PiSource::at(pi_root);
        let state = test_state();
        let broca = Producer {
            source_key: "broca".to_string(),
            client: Arc::new(BrocaEventSource),
        };

        run_iteration_with_file_sources(&state, &[broca], &opencode, &pi, &AtomicBool::new(false));

        let (broca_rows, pi_rows): (i64, i64) = state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT
                           (SELECT COUNT(*) FROM usage_event WHERE producer='broca'),
                           (SELECT COUNT(*) FROM usage_event WHERE producer='pi')",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            broca_rows, 1,
            "BROCA facts, not only its cursor, must commit"
        );
        assert_eq!(pi_rows, 1, "Pi facts must commit after OpenCode fails");
        assert!(state.producer_degraded_reason("opencode").is_some());
        assert!(state.producer_degraded_reason("broca").is_none());
        assert!(state.producer_degraded_reason("pi").is_none());
    }
    /// Runs `work` on its own thread, so that work which ignores the stop
    /// fails the test's bounded wait instead of hanging the suite, and
    /// returns a guard that sets `stop` and joins the thread when the test
    /// ends, also when an assertion fails before the test sets it.
    fn spawn_stoppable(
        stop: &Arc<AtomicBool>,
        work: impl FnOnce() + Send + 'static,
    ) -> crate::test_support::Background<()> {
        let stop = Arc::clone(stop);
        crate::test_support::Background::new(
            "the OpenCode drain",
            std::thread::spawn(work),
            move || stop.store(true, Ordering::Relaxed),
        )
    }

    /// A drain inside a statement that would run for hours must return
    /// `Stopped` once the stop is set. This proves only that the drain
    /// returns. It cannot show that nothing was committed; the next test
    /// covers that.
    #[test]
    fn stop_interrupts_a_drain_blocked_inside_the_page_statement() {
        let temp = TempDir::new().unwrap();
        let path = slow_page_database(temp.path());
        let state = Arc::new(test_state());
        let stop = Arc::new(AtomicBool::new(false));
        let (done, returned) = mpsc::channel();
        let mut drain = {
            let state = Arc::clone(&state);
            let stop_flag = Arc::clone(&stop);
            let path = path.clone();
            spawn_stoppable(&stop, move || {
                let result = OpenCodeSource::at(path).drain(&state, 100, &stop_flag);
                let _ = done.send(result);
            })
        };
        wait_until_drain_reaches_the_page_statement(&path);
        assert!(
            returned.try_recv().is_err(),
            "the drain finished before the stop, so the fixture was not slow and nothing was interrupted"
        );

        drain.signal_stop();
        // The fixture's statement runs for hours, so a drain that returns
        // within this bound was interrupted; the bound itself only stops a
        // drain that ignores the stop from hanging the suite.
        let result = returned.recv_timeout(STOP_BOUND).unwrap_or_else(|_| {
            panic!("the drain did not return within {STOP_BOUND:?} of the stop")
        });
        drain.stop_and_join();

        assert_eq!(result.unwrap_err(), SourceDrainError::Stopped);
    }

    /// Nothing leaks from an interrupted page: the cursor row is unchanged,
    /// no event or rejected delivery is written, and the stop does not
    /// register as a failure in health or in `source_runtime`. This runs the
    /// refresher's own iteration because that is where a drain result becomes
    /// health. A drain that returned on the stop but committed its page would
    /// pass the test above and fail this one.
    #[test]
    fn an_interrupted_page_commits_nothing_and_does_not_degrade_health() {
        let temp = TempDir::new().unwrap();
        let path = slow_page_database(temp.path());
        let state = Arc::new(test_state());
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO source_runtime
                     (source_key,source_module,desired_generation,lineage,consumed_ordinal,
                      high_water_ordinal,last_success_ms,pending_known,pending_unknown)
                     SELECT 'opencode','opencode',generation,'msg-slow',5,5,42,0,0
                     FROM desired_config WHERE id=1",
                    [],
                )
                .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        let before = opencode_runtime_row(&state);
        let stop = Arc::new(AtomicBool::new(false));
        let (done, returned) = mpsc::channel();
        let mut iteration = {
            let state = Arc::clone(&state);
            let stop_flag = Arc::clone(&stop);
            let pi = super::super::pi_source::PiSource::at(temp.path().join("no-pi"));
            let path = path.clone();
            spawn_stoppable(&stop, move || {
                run_iteration_with_file_sources(
                    &state,
                    &[],
                    &OpenCodeSource::at(path),
                    &pi,
                    &stop_flag,
                );
                let _ = done.send(());
            })
        };
        wait_until_drain_reaches_the_page_statement(&path);
        assert!(
            returned.try_recv().is_err(),
            "the iteration finished before the stop, so nothing was interrupted"
        );
        iteration.signal_stop();
        returned.recv_timeout(STOP_BOUND).unwrap_or_else(|_| {
            panic!("the iteration did not return within {STOP_BOUND:?} of the stop")
        });
        iteration.stop_and_join();

        assert_eq!(opencode_runtime_row(&state), before);
        assert_eq!(ledger_count(&state, "SELECT COUNT(*) FROM usage_event"), 0);
        assert_eq!(
            ledger_count(&state, "SELECT COUNT(*) FROM rejected_delivery"),
            0
        );
        assert_eq!(state.producer_degraded_reason("opencode"), None);
    }

    /// A stop that arrives partway through ingesting a page rolls the whole
    /// page back: no event from it, and no cursor advance. The stop signal is
    /// driven by a counter rather than a clock so the stop lands exactly after
    /// two events have been written inside the transaction.
    #[test]
    fn stop_during_page_ingest_rolls_back_every_event_of_the_page() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let connection = create_database(&path);
        for index in 0..5 {
            insert_message(
                &connection,
                &format!("msg-{index}"),
                "session-1",
                10 + index,
                20 + index,
            );
        }
        drop(connection);
        let state = test_state();
        crate::refresher::harness_drain::ensure_runtime_row(&state, OPENCODE_SOURCE_KEY).unwrap();
        let before = opencode_runtime_row(&state);
        let page = read_opencode_page(&path, None, 100, &NEVER_STOP).unwrap();
        let cursor = PageCursor {
            has_more: false,
            lineage: &page.lineage,
            consumed_ordinal: page.consumed_ordinal,
            high_water_ordinal: page.high_water_ordinal,
            file_identity: None,
            unread_beyond: false,
            complete_pass: None,
        };
        let requests = page
            .messages
            .clone()
            .into_iter()
            .map(map_message)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(requests.len(), 5);
        let asked = std::cell::Cell::new(0);

        let result = commit_page(&state, &requests, Some(&cursor), 100, &|| {
            asked.set(asked.get() + 1);
            asked.get() == 3
        });

        assert_eq!(result.unwrap_err(), SourceDrainError::Stopped);
        assert_eq!(
            asked.get(),
            3,
            "the stop must land after two events were written, not before the first"
        );
        assert_eq!(ledger_count(&state, "SELECT COUNT(*) FROM usage_event"), 0);
        assert_eq!(ledger_count(&state, "SELECT COUNT(*) FROM measurement"), 0);
        assert_eq!(opencode_runtime_row(&state), before);
    }

    fn ledger_totals(state: &SharedState) -> OpenCodeTotals {
        use crate::test_support::read_count;

        state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT
                           (SELECT COUNT(*) FROM usage_event WHERE producer='opencode'),
                           COALESCE(SUM(CASE WHEN role='input' THEN quantity_units ELSE 0 END),0),
                           COALESCE(SUM(CASE WHEN role='output' THEN quantity_units ELSE 0 END),0),
                           COALESCE(SUM(CASE WHEN role='cache_read' THEN quantity_units ELSE 0 END),0),
                           COALESCE(SUM(CASE WHEN role='cache_write' THEN quantity_units ELSE 0 END),0),
                           COALESCE(SUM(CASE WHEN role='reasoning' THEN quantity_units ELSE 0 END),0)
                         FROM measurement
                         WHERE event_id IN (
                           SELECT event_id FROM usage_event WHERE producer='opencode'
                         )",
                        [],
                        |row| {
                            Ok(OpenCodeTotals {
                                records: read_count(row, 0)?,
                                input: read_count(row, 1)?,
                                output: read_count(row, 2)?,
                                cache_read: read_count(row, 3)?,
                                cache_write: read_count(row, 4)?,
                                reasoning: read_count(row, 5)?,
                            })
                        },
                    )
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    #[test]
    #[ignore = "reads and temporarily ingests the mutable ~/.local/share/opencode/opencode.db corpus"]
    fn live_opencode_raw_reader_and_ledger_populations_match_without_quarantine() {
        use astrocyte_core::store::storage_descriptor_at_store;
        use cortexkit_store::open_sqlite;

        let root = std::env::var_os("OPENCODE_DB")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(std::env::var_os("HOME").unwrap())
                    .join(".local/share/opencode/opencode.db")
            });
        let temporary = TempDir::new().unwrap();
        let ledger_path = temporary.path().join("ledger.db");
        let descriptor = storage_descriptor_at_store(&ledger_path.to_string_lossy());
        let store = open_sqlite(&descriptor).unwrap();
        astrocyte_core::store::migrate_store(&store).unwrap();
        let state = SharedState::from_store(store).unwrap();
        let root_for_report = root.clone();
        let source = OpenCodeSource::at(root);
        let mut raw = OpenCodeTotals::default();
        let mut emitted = OpenCodeTotals::default();
        let mut quarantined = 0usize;
        let mut previous_cursor = None;

        for tick in 0..10_000_i64 {
            let outcome = source
                .drain(&state, 1_800_000_000_000 + tick, &NEVER_STOP)
                .unwrap();
            raw.add_assign_saturating(&outcome.raw_after_cursor);
            emitted.add_assign_saturating(&outcome.emitted_after_cursor);
            quarantined = quarantined.saturating_add(outcome.quarantined_redeliveries);
            let consumed = outcome.consumed_ordinal.unwrap();
            let high_water = outcome.high_water_ordinal.unwrap();
            if consumed == high_water {
                break;
            }
            assert!(
                previous_cursor.is_none_or(|previous| consumed > previous),
                "the live drain must make durable progress"
            );
            previous_cursor = Some(consumed);
            assert!(tick < 9_999, "live drain did not converge");
        }

        let ledger = ledger_totals(&state);
        let corpus = Connection::open_with_flags(
            format!("file:{}?mode=ro", root_for_report.display()),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
        )
        .unwrap();
        let mut by_kind = corpus
            .prepare(
                "SELECT
                   CASE
                     WHEN json_extract(data,'$.time.completed') IS NOT NULL THEN 'completed'
                     WHEN json_extract(data,'$.finish') IS NOT NULL THEN 'finish-only (included)'
                     ELSE 'neither (excluded)'
                   END,
                   COUNT(*),
                   SUM(COALESCE(json_extract(data,'$.tokens.input'),0)
                       + COALESCE(json_extract(data,'$.tokens.output'),0)
                       + COALESCE(json_extract(data,'$.tokens.reasoning'),0)
                       + COALESCE(json_extract(data,'$.tokens.cache.read'),0)
                       + COALESCE(json_extract(data,'$.tokens.cache.write'),0) > 0)
                 FROM message
                 WHERE json_extract(data,'$.role')='assistant'
                   AND json_extract(data,'$.tokens') IS NOT NULL
                 GROUP BY 1 ORDER BY 1",
            )
            .unwrap();
        let kinds = by_kind
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        for (kind, rows, nonzero) in kinds {
            eprintln!("OpenCode assistant rows {kind}: {rows} ({nonzero} with nonzero tokens)");
        }
        eprintln!("OpenCode RAW population: {raw:#?}");
        eprintln!("OpenCode READER-EMITTED population: {emitted:#?}");
        eprintln!("OpenCode LEDGER population: {ledger:#?}");
        eprintln!("OpenCode quarantines: {quarantined}");

        // These populations fence different boundaries and cannot substitute
        // for one another: RAW fences the SQL predicate, READER-EMITTED fences
        // decoding and mapping, and LEDGER fences event identity and ingest.
        assert_eq!(raw, emitted);
        assert_eq!(emitted, ledger);
        assert_eq!(quarantined, 0);
    }

    /// This process's total CPU time in milliseconds, as `ps` reports it
    /// (centisecond resolution on macOS).
    fn process_cpu_ms() -> i64 {
        let output = std::process::Command::new("ps")
            .args(["-o", "cputime=", "-p", &std::process::id().to_string()])
            .output()
            .unwrap();
        let text = String::from_utf8(output.stdout).unwrap();
        // Formats seen: "0:01.23", "1:02:03.45", "1-02:03:04".
        let text = text.trim();
        let (days, clock) = text.split_once('-').unwrap_or(("0", text));
        let mut seconds = days.parse::<f64>().unwrap() * 86_400.0;
        for field in clock.split(':') {
            seconds = seconds * 60.0 + field.parse::<f64>().unwrap();
        }
        (seconds * 1_000.0).round() as i64
    }

    fn wall_clock_ms() -> i64 {
        i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    }

    /// Measures what a caught-up drain costs per tick against the live
    /// OpenCode database, opened read-only, into a temporary ledger. The
    /// temporary ledger's cursor is seeded at the live lineage and high water
    /// so it starts caught up without replaying the whole corpus; the SQLite
    /// work of a tick does not depend on how many events the ledger already
    /// holds. Knobs: OPENCODE_DB, OPENCODE_TICKS (default 10) and
    /// OPENCODE_TICK_MS (pause between ticks, default 5000).
    #[test]
    #[ignore = "reads the live ~/.local/share/opencode/opencode.db read-only and prints per-tick cost"]
    fn live_steady_state_tick_cost() {
        use astrocyte_core::store::storage_descriptor_at_store;
        use cortexkit_store::open_sqlite;

        let root = std::env::var_os("OPENCODE_DB")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(std::env::var_os("HOME").unwrap())
                    .join(".local/share/opencode/opencode.db")
            });
        let ticks: usize = std::env::var("OPENCODE_TICKS")
            .map(|value| value.parse().unwrap())
            .unwrap_or(10);
        let pause_ms: u64 = std::env::var("OPENCODE_TICK_MS")
            .map(|value| value.parse().unwrap())
            .unwrap_or(5_000);
        let temporary = TempDir::new().unwrap();
        let ledger_path = temporary.path().join("ledger.db");
        let descriptor = storage_descriptor_at_store(&ledger_path.to_string_lossy());
        let store = open_sqlite(&descriptor).unwrap();
        astrocyte_core::store::migrate_store(&store).unwrap();
        let state = SharedState::from_store(store).unwrap();

        let probe = read_opencode_page(&root, None, 1, &NEVER_STOP).unwrap();
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO source_runtime
                     (source_key,source_module,desired_generation,lineage,consumed_ordinal,
                      high_water_ordinal,last_success_ms,pending_known,pending_unknown)
                     SELECT 'opencode','opencode',generation,?1,?2,?2,0,0,0
                     FROM desired_config WHERE id=1",
                    params![probe.lineage, probe.high_water_ordinal],
                )
                .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        eprintln!(
            "seeded cursor lineage={} ordinal={}",
            probe.lineage, probe.high_water_ordinal
        );

        let source = OpenCodeSource::at(&root);
        let mut quarantined = 0usize;
        for tick in 0..ticks {
            let cpu_before = process_cpu_ms();
            let outcome = source.drain(&state, wall_clock_ms(), &NEVER_STOP).unwrap();
            let cpu_ms = process_cpu_ms() - cpu_before;
            quarantined += outcome.quarantined_redeliveries;
            eprintln!(
                "tick {tick}: vm_steps={} fullscan_steps={} recorded={} exact={} quarantined={} cpu_ms={cpu_ms}",
                outcome.cost.vm_steps,
                outcome.cost.fullscan_steps,
                outcome.rows_recorded,
                outcome.exact_redeliveries,
                outcome.quarantined_redeliveries,
            );
            std::thread::sleep(Duration::from_millis(pause_ms));
        }
        assert_eq!(quarantined, 0);
    }
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) mod fixtures {
    #[cfg(all(test, any(unix, windows)))]
    pub(crate) fn cursor_test_home(
        declared: bool,
        key: &'static str,
        layout: &'static str,
    ) -> super::CursorHome {
        if declared {
            super::CursorHome::Declared {
                source_key: "declared-test",
                store: "store".into(),
                layout,
            }
        } else {
            super::CursorHome::Runtime(key)
        }
    }

    #[cfg(all(test, any(unix, windows)))]
    pub(crate) fn cursor_identity(
        state: &super::SharedState,
        home: &super::CursorHome,
    ) -> Option<String> {
        use rusqlite::OptionalExtension;
        state.with_conn(|conn| {
            match home {
                super::CursorHome::Runtime(key) => conn.query_row(
                    "SELECT file_identity FROM source_runtime WHERE source_key=?1", [key], |r| r.get(0),
                ),
                super::CursorHome::Declared { source_key, store, layout } => conn.query_row(
                    "SELECT file_identity FROM declared_store_cursor WHERE source_key=?1 AND store_path=?2 AND layout=?3",
                    rusqlite::params![source_key, store, layout], |r| r.get(0),
                ),
            }.optional().map(Option::flatten).map_err(|e| e.to_string())
        }).unwrap()
    }

    #[cfg(all(test, any(unix, windows)))]
    pub(crate) fn set_cursor_identity(
        state: &super::SharedState,
        home: &super::CursorHome,
        identity: &str,
    ) {
        state.with_conn(|conn| {
            match home {
                super::CursorHome::Runtime(key) => conn.execute(
                    "UPDATE source_runtime SET file_identity=?2 WHERE source_key=?1", rusqlite::params![key, identity],
                ),
                super::CursorHome::Declared { source_key, store, layout } => conn.execute(
                    "UPDATE declared_store_cursor SET file_identity=?4 WHERE source_key=?1 AND store_path=?2 AND layout=?3",
                    rusqlite::params![source_key, store, layout, identity],
                ),
            }.map_err(|e| e.to_string())
        }).unwrap();
    }

    #[cfg(all(test, any(unix, windows)))]
    pub(crate) fn change_cursor_device(
        state: &super::SharedState,
        home: &super::CursorHome,
    ) -> bool {
        let Some(identity) = cursor_identity(state, home) else {
            return false;
        };
        let (device, inode) = identity.split_once(':').unwrap();
        let device = u64::from_str_radix(device, 16).unwrap() ^ 1;
        set_cursor_identity(state, home, &format!("{device:016x}:{inode}"));
        true
    }

    use super::*;
    use rusqlite::Connection;
    use std::time::Duration;
    /// A finished turn as OpenCode stores it: `finish` and `time.completed`
    /// are both set, so the reader treats its tokens as final.
    pub(super) fn payload(
        agent: &str,
        root: &str,
        output: u64,
        reasoning: u64,
        occurred: i64,
    ) -> String {
        serde_json::json!({
            "role": "assistant",
            "agent": agent,
            "modelID": "claude-sonnet-4",
            "providerID": "anthropic",
            "path": {"root": root},
            "time": {"created": occurred, "completed": occurred + 1},
            "finish": "stop",
            "tokens": {
                "input": 3,
                "output": output,
                "reasoning": reasoning,
                "cache": {"read": 5, "write": 7}
            }
        })
        .to_string()
    }

    /// Iterations of the counting loop inside the slow fixture's page
    /// statement. Run by hand with the sqlite3 shell, queries that don't read
    /// `data`, like the walk before the page statement, finished in
    /// milliseconds, and its page statement took about 8 s at 5,000,000
    /// iterations. At this count it runs for hours, so a drain that returns
    /// within seconds did so because the statement was interrupted, not
    /// because it finished.
    const SLOW_PAGE_SPIN: i64 = 5_000_000_000;

    /// Hang guard on a stop ending a drain, counted from the stop. It never
    /// decides a healthy run: interrupting costs one watcher poll (20 ms) plus
    /// one SQLite step, two orders of magnitude below this even on a slow CI
    /// runner. It is also far below the fixture's natural running time, so a
    /// drain that returns within it was interrupted rather than finished.
    pub const STOP_BOUND: Duration = Duration::from_secs(10);

    /// An OpenCode database whose page statement runs for hours and whose
    /// other queries are instant. `message` is a view over one real finished
    /// turn, with a `rowid` column because a view has no row IDs of its own. Its
    /// `data` column hides a scalar subquery that counts to
    /// `SLOW_PAGE_SPIN`. Only the page statement reads `data` (through
    /// json_extract), so only that statement pays for the count. This keeps
    /// the slow part inside the one statement a stop has to interrupt.
    pub fn slow_page_database(dir: &Path) -> PathBuf {
        let path = dir.join("opencode.db");
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch(&format!(
                "CREATE TABLE message_rows (
                     id TEXT PRIMARY KEY,
                     session_id TEXT NOT NULL,
                     time_created INTEGER NOT NULL,
                     time_updated INTEGER NOT NULL,
                     data TEXT NOT NULL
                 );
                 CREATE VIEW message AS
                 SELECT rowid AS rowid,id,session_id,time_created,time_updated,
                        CASE WHEN (
                            WITH RECURSIVE spin(i) AS (
                                SELECT 1 UNION ALL
                                SELECT i+1 FROM spin WHERE i<{SLOW_PAGE_SPIN}
                            )
                            SELECT count(*) FROM spin
                        )>0 THEN data END AS data
                 FROM message_rows;"
            ))
            .unwrap();
        connection
            .execute(
                "INSERT INTO message_rows (id,session_id,time_created,time_updated,data)
                 VALUES ('msg-slow','session-1',10,20,?1)",
                [payload("build", "/producer/root", 13, 17, 10)],
            )
            .unwrap();
        path
    }

    /// Block until a drain holds its read snapshot of `database`, the slow
    /// fixture.
    ///
    /// The drain checks its stop flag once before it opens the OpenCode
    /// database and returns `Stopped` there without running a statement, so a
    /// stop that landed that early would pass the stop tests without ever
    /// exercising the interrupt. Once the drain's read transaction has read
    /// from the file it holds SQLite's shared lock until the snapshot ends.
    /// From then on the only way out is an interrupt of a running statement:
    /// the walk over the rows finishes in milliseconds, and the page statement
    /// runs for hours. Waiting on a fixed sleep instead let a loaded runner
    /// set the stop before the drain got this far.
    ///
    /// The lock is seen from a second connection: `BEGIN EXCLUSIVE` with no
    /// busy wait fails with SQLITE_BUSY exactly while another connection holds
    /// a shared lock. When it succeeds the probe rolls back at once, and the
    /// drain's connection waits out that instant with its own busy timeout.
    pub fn wait_until_drain_reaches_the_page_statement(database: &Path) {
        let probe = Connection::open(database).unwrap();
        probe.busy_timeout(Duration::ZERO).unwrap();
        crate::test_support::wait_until("the OpenCode drain opening its read snapshot", || {
            match probe.execute_batch("BEGIN EXCLUSIVE") {
                Ok(()) => {
                    probe.execute_batch("ROLLBACK").unwrap();
                    false
                }
                Err(error)
                    if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) =>
                {
                    true
                }
                Err(error) => panic!("probing the OpenCode fixture's lock: {error}"),
            }
        });
    }

    type RuntimeRow = (
        Option<String>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        i64,
        i64,
    );

    pub fn opencode_runtime_row(state: &SharedState) -> RuntimeRow {
        state
            .with_conn(|connection| {
                connection
                    .query_row(
                        "SELECT lineage,consumed_ordinal,high_water_ordinal,last_success_ms,
                                pending_known,pending_unknown
                         FROM source_runtime WHERE source_key='opencode'",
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
            .unwrap()
    }
}
