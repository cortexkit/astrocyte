// Copied from tokscale v4.17.0,
// crates/tokscale-core/src/sessions/opencode_schema.rs at
// dcf8d3656bbcecf05d112c6f35f9be328e4f66b7.
// tokscale is MIT licensed, Copyright (c) 2025 Junho Yeo.
// See ../../LICENSE-tokscale for the full upstream license text.
// ASTROCYTE DIVERGENCE: this is the OpenCode `message`-table subset only. The
// shared MiCode/Kilo variants, legacy JSON path, fingerprint merge cache, cost
// attribution, and session metadata joins are intentionally omitted.

//! SQLite driver for OpenCode's current `message` schema.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use rusqlite::{params, Connection, ErrorCode, OptionalExtension, Statement, StatementStatus};
use serde::Deserialize;

use super::opencode::{OpenCodeMessage, OpenCodeTotals};
use crate::TokenBreakdown;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCodeCursor {
    pub lineage: String,
    pub ordinal: i64,
}

/// How much SQLite work one read did, summed over every statement it ran.
/// These are SQLite's own per-statement counters, so they are deterministic
/// for a given database and do not depend on the machine's speed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenCodeScanCost {
    /// Virtual-machine instructions executed (SQLITE_STMTSTATUS_VM_STEP).
    pub vm_steps: u64,
    /// Forward steps taken by full table or index scans
    /// (SQLITE_STMTSTATUS_FULLSCAN_STEP). A query that walks the whole
    /// `message` table adds roughly one per row here.
    pub fullscan_steps: u64,
}

impl OpenCodeScanCost {
    pub(super) fn add_statement(&mut self, statement: &Statement<'_>) {
        let read = |status| u64::try_from(statement.reset_status(status)).unwrap_or(0);
        self.vm_steps = self.vm_steps.saturating_add(read(StatementStatus::VmStep));
        self.fullscan_steps = self
            .fullscan_steps
            .saturating_add(read(StatementStatus::FullscanStep));
    }

    pub fn add_assign_saturating(&mut self, other: &Self) {
        self.vm_steps = self.vm_steps.saturating_add(other.vm_steps);
        self.fullscan_steps = self.fullscan_steps.saturating_add(other.fullscan_steps);
    }
}

/// Run a single-row query and add its statement's SQLite work to `cost`.
pub(super) fn counted_query_row<T, P: rusqlite::Params>(
    connection: &Connection,
    cost: &mut OpenCodeScanCost,
    sql: &str,
    params: P,
    map: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    let mut statement = crate::read_io::prepare_cached(connection, sql)?;
    let result = statement.query_row(params, map);
    cost.add_statement(&statement);
    result
}

/// SQL for an assistant message row. Only these can carry usage.
const ASSISTANT_ROW: &str = "json_extract(data,'$.role')='assistant'";
/// SQL for a row that has a token object at all.
const HAS_TOKENS: &str = "json_extract(data,'$.tokens') IS NOT NULL";
/// SQL for a row whose token figures are final. The full page read explains
/// why either marker is enough.
const TOKENS_FINAL: &str = "(json_extract(data,'$.time.completed') IS NOT NULL
     OR json_extract(data,'$.finish') IS NOT NULL)";

/// CASE short-circuits JSON extraction even for a malformed or BLOB value.
/// Invalid rows must still be returned so the caller can retain their locators.
pub(super) fn eligible_row(final_only: bool) -> String {
    let valid = if final_only {
        format!("{ASSISTANT_ROW} AND {HAS_TOKENS} AND {TOKENS_FINAL}")
    } else {
        ASSISTANT_ROW.to_string()
    };
    format!("CASE WHEN typeof(data)!='text' OR NOT json_valid(data) THEN 1 ELSE ({valid}) END")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCodeSetAside {
    pub id: String,
    pub reason: String,
}

/// The id of the row with the smallest rowid: a cheap fingerprint of the
/// store's front. A different store at the same path, or a store whose
/// oldest rows were deleted, almost always has a different row there, so
/// comparing it between reads finds a replacement from the content itself,
/// without trusting file metadata. Both lookups use the rowid B-tree; the
/// plan (asserted by `the_front_row_probe_searches_by_rowid_and_never_scans`)
/// is:
///
///   SEARCH message USING INTEGER PRIMARY KEY (rowid=?)
///   SCALAR SUBQUERY 1: SEARCH message
const FRONT_ROW_SQL: &str = "SELECT id FROM message WHERE rowid=(SELECT MIN(rowid) FROM message)";

/// Read the front-row fingerprint; `None` for an empty table.
pub(super) fn read_front_row_id(
    connection: &Connection,
    cost: &mut OpenCodeScanCost,
    stop: &AtomicBool,
) -> Result<Option<String>, OpenCodeReadError> {
    counted_query_row(connection, cost, FRONT_ROW_SQL, [], |row| {
        row.get::<_, String>(0)
    })
    .map(Some)
    .or_else(|error| match error {
        rusqlite::Error::QueryReturnedNoRows => Ok(None),
        other => Err(other),
    })
    .map_err(|error| sqlite_error(stop, "read OpenCode front row", error))
}

/// What a tail read should look at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenCodeTailRequest<'a> {
    /// Examine rows whose rowid is larger than this. `None` means no tail
    /// read has happened yet: start `seed_rows` below the largest rowid.
    pub after_rowid: Option<i64>,
    pub seed_rows: i64,
    /// With no `after_rowid`, start no higher than this rowid either, so a
    /// first read leaves no unread rowid above where a completed full read
    /// ended. OpenCode 1 reads pass `None`.
    pub seed_at_most: Option<i64>,
    /// Rowids of assistant rows an earlier tail read saw with tokens that
    /// were not final yet. Each is looked up again by rowid.
    pub open_rowids: &'a [i64],
    /// At most this many new assistant rows are examined; the next read
    /// continues after the last one.
    pub limit: usize,
}

/// An assistant row whose tokens were not final when the tail read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenCodeOpenRow {
    pub rowid: i64,
    pub updated_at_ms: i64,
}

/// What a full page read does besides reading calls.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenCodePageOptions {
    /// Only the file's device changed, so check that the saved cursor's message
    /// still exists before the page uses that cursor.
    pub check_remount: bool,
    /// Fill in the page's `sessions_created`.
    pub sessions_created: bool,
}

/// When sessions were created, by session id. `None` is the answer for a
/// session that is not in the store or has no stored time. A session without an
/// entry was not looked up.
pub type OpenCodeSessionsCreated = BTreeMap<String, Option<i64>>;

/// The result of one tail read.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenCodeTailPage {
    pub set_aside: Vec<OpenCodeSetAside>,
    /// The largest rowid in `message` when the read's snapshot began.
    pub max_rowid: i64,
    /// New rows were examined after this rowid (the resolved start).
    pub start_rowid: i64,
    /// Every new row up to and including this rowid has been examined.
    pub scanned_through_rowid: i64,
    /// Rows with final tokens, from new rows and from re-read open rows.
    pub messages: Vec<OpenCodeMessage>,
    /// For the sessions of the completed calls in `messages`, in the same
    /// snapshot. Empty unless the reader was asked for them.
    pub sessions_created: OpenCodeSessionsCreated,
    /// Assistant rows, new or re-read, whose tokens are still not final.
    pub open_rows: Vec<OpenCodeOpenRow>,
    /// The id at the smallest rowid, in this read's snapshot.
    pub front_row_id: Option<String>,
    pub cost: OpenCodeScanCost,
}

#[derive(Debug, Clone, PartialEq)]
pub struct OpenCodePage {
    pub set_aside: Vec<OpenCodeSetAside>,
    pub lineage: String,
    pub consumed_ordinal: i64,
    pub high_water_ordinal: i64,
    pub raw: OpenCodeTotals,
    pub raw_after_cursor: OpenCodeTotals,
    pub emitted: OpenCodeTotals,
    pub emitted_after_cursor: OpenCodeTotals,
    pub messages: Vec<OpenCodeMessage>,
    /// For the sessions of the completed calls in `messages`, in the same
    /// snapshot. Empty unless the reader was asked for them.
    pub sessions_created: OpenCodeSessionsCreated,
    /// The id at the smallest rowid, in the same snapshot as the page. A
    /// later tail read that finds a different one is reading another store.
    pub front_row_id: Option<String>,
    pub cost: OpenCodeScanCost,
}

impl OpenCodePage {
    pub(super) fn empty(lineage: String, consumed_ordinal: i64, high_water_ordinal: i64) -> Self {
        Self {
            set_aside: Vec::new(),
            lineage,
            consumed_ordinal,
            high_water_ordinal,
            raw: OpenCodeTotals::default(),
            raw_after_cursor: OpenCodeTotals::default(),
            emitted: OpenCodeTotals::default(),
            emitted_after_cursor: OpenCodeTotals::default(),
            messages: Vec::new(),
            sessions_created: OpenCodeSessionsCreated::new(),
            front_row_id: None,
            cost: OpenCodeScanCost::default(),
        }
    }

    /// Call this in the snapshot that the page was read from.
    pub(super) fn add_sessions_created(
        &mut self,
        connection: &Connection,
        stop: &AtomicBool,
    ) -> Result<(), OpenCodeReadError> {
        self.sessions_created = sessions_created(connection, &self.messages, &mut self.cost, stop)?;
        Ok(())
    }
}

/// Why a page read returned no page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenCodeReadError {
    /// The caller's stop flag was set and the read was abandoned. Nothing was
    /// wrong with the store; the same page is simply read again on the next
    /// start.
    Stopped,
    /// The read failed.
    Failed(String),
}

impl From<String> for OpenCodeReadError {
    fn from(reason: String) -> Self {
        Self::Failed(reason)
    }
}

impl std::fmt::Display for OpenCodeReadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stopped => formatter.write_str("OpenCode read stopped"),
            Self::Failed(reason) => formatter.write_str(reason),
        }
    }
}

/// How often the interrupt watcher looks at the stop flag. A stop is noticed
/// within this interval, and the running statement aborts at SQLite's next
/// virtual-machine step after that.
const INTERRUPT_POLL: Duration = Duration::from_millis(20);

/// Map a SQLite error. SQLITE_INTERRUPT is a stop only when our own stop flag
/// is set: an interrupt nobody here asked for is a real failure and must not be
/// swallowed as a quiet shutdown.
pub(super) fn sqlite_error(
    stop: &AtomicBool,
    context: &str,
    error: rusqlite::Error,
) -> OpenCodeReadError {
    if error.sqlite_error_code() == Some(ErrorCode::OperationInterrupted)
        && stop.load(Ordering::Relaxed)
    {
        OpenCodeReadError::Stopped
    } else {
        OpenCodeReadError::Failed(format!("{context}: {error}"))
    }
}

#[derive(Debug, Deserialize)]
struct StoredMessage {
    role: Option<String>,
    #[serde(rename = "modelID")]
    model_id: Option<String>,
    #[serde(rename = "providerID")]
    provider_id: Option<String>,
    tokens: Option<StoredTokens>,
    time: Option<StoredTime>,
    agent: Option<String>,
    #[serde(default, deserialize_with = "deserialize_path")]
    path: Option<StoredPath>,
    /// The step's finish reason (`stop`, `tool-calls`, ...). The page query
    /// already reads `finish` as a marker that the tokens are final; this
    /// keeps its value for cache diagnostics. Decoded leniently so a
    /// non-string value cannot make a message that decoded before fail now.
    #[serde(default, deserialize_with = "super::lenient::string")]
    finish: Option<String>,
}

#[derive(Debug, Deserialize)]
struct StoredTokens {
    // ASTROCYTE DIVERGENCE: every numeric bucket is optional. An absent value
    // is not a producer-reported zero and must remain absent through ingestion.
    input: Option<u64>,
    output: Option<u64>,
    reasoning: Option<u64>,
    cache: Option<StoredCache>,
}

#[derive(Debug, Deserialize)]
struct StoredCache {
    read: Option<u64>,
    write: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct StoredTime {
    created: Option<f64>,
    completed: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct StoredPath {
    root: Option<String>,
}

fn deserialize_path<'de, D>(deserializer: D) -> Result<Option<StoredPath>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(deserializer)?;
    let root = value
        .get("root")
        .and_then(|root| root.as_str())
        .map(str::to_string);
    Ok(Some(StoredPath { root }))
}

pub(super) fn read_page(
    db_path: &Path,
    since: Option<&OpenCodeCursor>,
    options: OpenCodePageOptions,
    limit: usize,
    stop: &AtomicBool,
) -> Result<OpenCodePage, OpenCodeReadError> {
    if limit == 0 {
        return Err("OpenCode page limit must be positive".to_string().into());
    }
    with_read_snapshot(db_path, stop, |connection| {
        let mut page = read_snapshot(connection, since, options.check_remount, limit, stop)?;
        if options.sessions_created {
            page.add_sessions_created(connection, stop)?;
        }
        Ok(page)
    })
}

pub(super) fn read_tail(
    db_path: &Path,
    request: &OpenCodeTailRequest<'_>,
    stop: &AtomicBool,
) -> Result<OpenCodeTailPage, OpenCodeReadError> {
    if request.limit == 0 {
        return Err("OpenCode tail limit must be positive".to_string().into());
    }
    OpenCodeTailReader::open(db_path)?.read(db_path, request, false, stop)
}

/// A read-only tail connection. Each read ends its snapshot before returning,
/// leaving the producer free to checkpoint its WAL between reads.
#[derive(Debug)]
pub struct OpenCodeTailReader {
    connection: Connection,
}

impl OpenCodeTailReader {
    pub fn open(db_path: &Path) -> Result<Self, OpenCodeReadError> {
        Ok(Self {
            connection: super::sqlite_read::open_read_connection(
                readonly_uri(db_path)?,
                db_path,
                "OpenCode",
            )?,
        })
    }

    /// `sessions_created` fills in the page's member of that name.
    pub fn read(
        &self,
        db_path: &Path,
        request: &OpenCodeTailRequest<'_>,
        sessions_created: bool,
        stop: &AtomicBool,
    ) -> Result<OpenCodeTailPage, OpenCodeReadError> {
        if request.limit == 0 {
            return Err("OpenCode tail limit must be positive".to_string().into());
        }
        in_read_snapshot(&self.connection, db_path, stop, |connection| {
            let mut page = read_tail_snapshot(connection, request, stop)?;
            if sessions_created {
                page.sessions_created =
                    self::sessions_created(connection, &page.messages, &mut page.cost, stop)?;
            }
            Ok(page)
        })
    }
}

/// Open `db_path` read-only, run `read` inside one read transaction, and make
/// `stop` able to abort a statement that is already running.
pub(super) fn with_read_snapshot<T>(
    db_path: &Path,
    stop: &AtomicBool,
    read: impl FnOnce(&Connection) -> Result<T, OpenCodeReadError>,
) -> Result<T, OpenCodeReadError> {
    if stop.load(Ordering::Relaxed) {
        return Err(OpenCodeReadError::Stopped);
    }

    let connection =
        super::sqlite_read::open_read_connection(readonly_uri(db_path)?, db_path, "OpenCode")?;
    in_read_snapshot(&connection, db_path, stop, read)
}

pub(super) fn in_read_snapshot<T>(
    connection: &Connection,
    db_path: &Path,
    stop: &AtomicBool,
    read: impl FnOnce(&Connection) -> Result<T, OpenCodeReadError>,
) -> Result<T, OpenCodeReadError> {
    if stop.load(Ordering::Relaxed) {
        return Err(OpenCodeReadError::Stopped);
    }
    crate::read_io::execute(connection, "BEGIN DEFERRED")
        .map_err(|error| sqlite_error(stop, "begin OpenCode read snapshot", error))?;

    // A single statement of the full page read can run for minutes on a large
    // store: the page query has no usable index, so SQLite finishes the whole
    // scan and sort before it yields a first row, and a stop flag checked
    // between rows is never reached. The watcher thread therefore interrupts
    // the statement itself. It keeps interrupting while the flag is set,
    // because an interrupt issued between two statements does not carry over
    // to the next one. The snapshot is read-only, so an interrupted read
    // leaves nothing behind in either store.
    let interrupt = connection.get_interrupt_handle();
    let (read_done, watcher_exit) = mpsc::channel::<()>();
    let result = std::thread::scope(|scope| {
        // The watcher ends when `read_done` is dropped (the channel
        // disconnects), which happens as soon as the read returns.
        scope.spawn(move || {
            while let Err(mpsc::RecvTimeoutError::Timeout) =
                watcher_exit.recv_timeout(INTERRUPT_POLL)
            {
                if stop.load(Ordering::Relaxed) {
                    interrupt.interrupt();
                }
            }
        });
        let result = read(connection);
        drop(read_done);
        result
    });
    let finish = crate::read_io::execute(
        connection,
        if result.is_ok() { "COMMIT" } else { "ROLLBACK" },
    );
    match (result, finish) {
        (Ok(page), Ok(())) => Ok(page),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(sqlite_error(
            stop,
            &format!("finish OpenCode read snapshot {}", db_path.display()),
            error,
        )),
    }
}

pub(super) const V1_LINEAGE_LOOKUP: &str = "SELECT 1 FROM message WHERE id=?1";
pub(super) const V2_LINEAGE_LOOKUP: &str = "SELECT 1 FROM session_message WHERE id=?1";
const V2_ROW_ANCHOR_LOOKUP: &str = "SELECT id FROM session_message WHERE rowid=?1";

pub(super) fn session_message_id_at(
    connection: &Connection,
    cost: &mut OpenCodeScanCost,
    rowid: i64,
    stop: &AtomicBool,
) -> Result<Option<String>, OpenCodeReadError> {
    counted_query_row(connection, cost, V2_ROW_ANCHOR_LOOKUP, [rowid], |row| {
        row.get(0)
    })
    .optional()
    .map_err(|e| sqlite_error(stop, "read OpenCode 2 row anchor", e))
}

/// Inodes are local to a device. When only the device changed, check every
/// saved message anchor before the page uses any part of the durable position.
pub(super) fn remount_matches<'a>(
    connection: &Connection,
    cost: &mut OpenCodeScanCost,
    stop: &AtomicBool,
    lineage_lookup: &str,
    cursor: &OpenCodeCursor,
    row_anchors: impl IntoIterator<Item = (i64, &'a str)>,
) -> Result<bool, OpenCodeReadError> {
    // The empty-store lineage names no message and cannot prove continuity.
    if cursor.lineage == EMPTY_LINEAGE
        || counted_query_row(connection, cost, lineage_lookup, [&cursor.lineage], |_| {
            Ok(())
        })
        .optional()
        .map_err(|e| sqlite_error(stop, "verify OpenCode cursor message", e))?
        .is_none()
    {
        return Ok(false);
    }
    for (rowid, expected) in row_anchors {
        if session_message_id_at(connection, cost, rowid, stop)?.as_deref() != Some(expected) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The cursor to read from, or `None` if the store may be another one than the
/// cursor's.
pub(super) fn trusted_cursor<'a>(
    connection: &Connection,
    cost: &mut OpenCodeScanCost,
    since: Option<&'a OpenCodeCursor>,
    check_remount: bool,
    stop: &AtomicBool,
) -> Result<Option<&'a OpenCodeCursor>, OpenCodeReadError> {
    let Some(cursor) = since.filter(|_| check_remount) else {
        return Ok(since);
    };
    let same = remount_matches(connection, cost, stop, V1_LINEAGE_LOOKUP, cursor, [])?;
    Ok(since.filter(|_| same))
}

/// The ID of the oldest message, which names the store's lineage.
pub(super) fn read_lineage(
    connection: &Connection,
    cost: &mut OpenCodeScanCost,
    stop: &AtomicBool,
) -> Result<String, OpenCodeReadError> {
    counted_query_row(
        connection,
        cost,
        "SELECT id FROM message ORDER BY time_created,id LIMIT 1",
        [],
        |row| row.get::<_, String>(0),
    )
    .or_else(|error| match error {
        rusqlite::Error::QueryReturnedNoRows => Ok(EMPTY_LINEAGE.to_string()),
        other => Err(other),
    })
    .map_err(|error| sqlite_error(stop, "read OpenCode lineage", error))
}

/// The lineage of a store without messages.
pub(super) const EMPTY_LINEAGE: &str = "empty";

/// Read one page with one SQL query for each thing the page needs to know. Each
/// query scans the whole table, so the module reads with
/// `read_opencode_page_with_list` instead. This function says what a page is,
/// and tests compare the other one with it.
fn read_snapshot(
    connection: &Connection,
    since: Option<&OpenCodeCursor>,
    check_remount: bool,
    limit: usize,
    stop: &AtomicBool,
) -> Result<OpenCodePage, OpenCodeReadError> {
    // The oldest message id is immutable while the store's front remains
    // intact and changes when a fresh store starts with different contents. If
    // OpenCode prunes from the front, this deliberately changes lineage and
    // causes a conservative full replay; content-derived event ids make that
    // extra work safe, while retaining the old cursor could skip live rows.
    let mut cost = OpenCodeScanCost::default();
    let since = trusted_cursor(connection, &mut cost, since, check_remount, stop)?;
    let lineage = read_lineage(connection, &mut cost, stop)?;
    let high_water_ordinal = counted_query_row(
        connection,
        &mut cost,
        "SELECT COALESCE(MAX(time_updated),0) FROM message WHERE typeof(time_updated)='integer'",
        [],
        |row| row.get::<_, i64>(0),
    )
    .map_err(|error| sqlite_error(stop, "read OpenCode high water", error))?;

    let represented = since.filter(|cursor| cursor.lineage == lineage);
    let lower_bound = represented.map_or(0, |cursor| cursor.ordinal);
    // Deleting a session can leave every timestamp below the cursor. Keep
    // both ordinals at the cursor rather than re-reading history, but still
    // collect malformed timestamps, which have no position on that cursor.
    let high_water_ordinal = high_water_ordinal.max(lower_bound);
    // The two lower bounds below must use the same comparison. `time_updated`
    // is not unique: on 2026-09-20 the live store had 1,241,262 messages but
    // only 1,235,249 distinct update timestamps, so 6,013 rows shared an
    // ordinal and a page cutoff can land inside a tie. Mixing inclusive and
    // exclusive bounds makes boundary selection and row scanning disagree,
    // which can skip rows or perform unintended duplicate work. Both are kept
    // inclusive as the conservative policy because a boundary re-read becomes
    // a free ExactRedelivery under content-derived identity. The test
    // `tied_timestamp_boundary_is_inclusive_so_no_message_is_skipped` fences
    // one-sided edits to this pair; changing both bounds to exclusive is also
    // safe and should update that test's expected boundary replay behavior.
    let page_offset = i64::try_from(limit.saturating_sub(1))
        .map_err(|_| "OpenCode page limit exceeds SQLite integer range".to_string())?;

    // The cutoff counts every row, including assistant rows whose tokens are
    // not final yet, so the cursor can move past an in-flight message. That
    // is safe because of how OpenCode writes the row. Every message write
    // sets `time_updated` to `Date.now()` at write time: drizzle applies the
    // column's `$onUpdate` hook to the insert and to the upsert's `set`. The
    // write that makes the tokens final happens after this read saw the row
    // in flight. This cursor is at most the snapshot's MAX(time_updated),
    // which is no later than the wall clock at read time. So the final write
    // lands at a `time_updated` no lower than the cursor. It may be equal
    // (millisecond resolution), which the inclusive lower bound catches. The
    // test `completion_at_the_cursor_timestamp_is_still_ingested` fences that
    // equal case.
    //
    // The alternative, stopping the cutoff at the first row that is not final
    // yet, is unusable. Messages whose process died before any final write
    // stay non-final forever. On 2026-09-22 the live store held 586 such
    // assistant rows, the oldest last updated 195 days earlier, and they
    // would pin the cursor there permanently.
    //
    // Two limits of a wall-clock cursor apply to every row, not only to
    // in-flight ones: a backwards clock step, and a writer that computed
    // `Date.now()` before waiting on another process's write lock. Either can
    // commit a `time_updated` below a cursor that was already read.
    let cutoff = counted_query_row(
        connection,
        &mut cost,
        "SELECT time_updated
         FROM message
         WHERE typeof(time_updated)='integer' AND time_updated>=?1 AND time_updated<=?2
         ORDER BY time_updated,id
         LIMIT 1 OFFSET ?3",
        params![lower_bound, high_water_ordinal, page_offset],
        |row| row.get::<_, i64>(0),
    )
    .or_else(|error| match error {
        rusqlite::Error::QueryReturnedNoRows => Ok(high_water_ordinal),
        other => Err(other),
    })
    .map_err(|error| sqlite_error(stop, "select OpenCode page boundary", error))?;
    // A whole page of rows sharing the cursor's own update time puts the
    // cutoff back on the cursor, which would then never move. Take the next
    // update time as the cutoff instead, so the page reads every tied row plus
    // the rows at that next time, and the cursor passes the tie.
    let cutoff = if cutoff == lower_bound && lower_bound < high_water_ordinal {
        counted_query_row(
            connection,
            &mut cost,
            "SELECT MIN(time_updated) FROM message
             WHERE typeof(time_updated)='integer' AND time_updated>?1",
            params![lower_bound],
            |row| row.get::<_, Option<i64>>(0),
        )
        .map_err(|error| sqlite_error(stop, "select OpenCode page boundary past a tie", error))?
        .unwrap_or(high_water_ordinal)
    } else {
        cutoff
    };

    // The ledger stores measurements write-once, so a message is selected
    // only once its token figure is final. While a turn streams, OpenCode
    // keeps the row with all-zero tokens. Ingesting that row would store the
    // zeros, and the later completed figure would then be quarantined as a
    // conflicting redelivery. A row that is not yet final is skipped here and
    // picked up by a later drain. The comment on the page cutoff explains why
    // the cursor may still move past it.
    //
    // Either marker below means the tokens are final:
    // - `time.completed` is set by the processor's cleanup, which is the last
    //   write of a turn.
    // - `finish` is NOT a terminal marker. It means the tokens are final. In
    //   OpenCode v1.18.30, packages/opencode/src/session/processor.ts, the
    //   `finish-step` handler (L457-470) sets `finish` and assigns the step's
    //   final `tokens` in the same persisted update. `cleanup()` (L609-610)
    //   later adds only `time.completed`, and no field this reader maps comes
    //   from it. Each assistant message holds one model step: prompt.ts
    //   creates a new message per loop iteration, and `streamText` is called
    //   with the AI SDK default `stopWhen = stepCountIs(1)`. Checking this
    //   marker keeps the tokens of a message whose process died between
    //   finish-step and cleanup; such a message never gains `time.completed`.
    //   If OpenCode ever rewrites tokens after finish-step (a stream retry
    //   or a multi-step message), the rewrite arrives as a quarantined
    //   redelivery, a visible failure, rather than a silently lost figure.
    //   Re-check the cited lines when upgrading OpenCode.
    //
    // The predicate text is shared with the tail read (`TOKENS_FINAL`), so
    // both paths select exactly the same rows as final. Invalid timestamps
    // bypass the time range so they reach the set-aside path.
    let mut statement = connection
        .prepare(&format!(
            "SELECT id,session_id,time_updated,data
             FROM message
             WHERE typeof(time_updated)!='integer'
                OR (time_updated>=?1 AND time_updated<=?2 AND {})
             ORDER BY time_updated,id",
            eligible_row(true)
        ))
        .map_err(|error| sqlite_error(stop, "prepare OpenCode message scan", error))?;
    let mut rows = statement
        .query(params![lower_bound, cutoff])
        .map_err(|error| sqlite_error(stop, "query OpenCode messages", error))?;

    let mut page = OpenCodePage::empty(lineage, cutoff, high_water_ordinal);
    add_page_rows(&mut page, &mut rows, represented, stop)?;
    drop(rows);
    cost.add_statement(&statement);
    page.front_row_id = read_front_row_id(connection, &mut cost, stop)?;
    page.cost = cost;
    Ok(page)
}

/// Decode the rows of a page's statement, whose columns are `id`, `session_id`,
/// `time_updated` and `data`. `represented` is the cursor the page starts from.
pub(super) fn add_page_rows(
    page: &mut OpenCodePage,
    rows: &mut rusqlite::Rows<'_>,
    represented: Option<&OpenCodeCursor>,
    stop: &AtomicBool,
) -> Result<(), OpenCodeReadError> {
    while let Some(row) = rows
        .next()
        .map_err(|error| sqlite_error(stop, "step OpenCode message scan", error))?
    {
        // Decoding rows is ordinary Rust work that the SQLite interrupt does
        // not reach. Abandoning the partial page here is safe: the caller
        // commits nothing without a whole page, and the next start reads the
        // same page again.
        if stop.load(Ordering::Relaxed) {
            return Err(OpenCodeReadError::Stopped);
        }
        let row = PageRow::read(row, [0, 1, 2, 3])?;
        let after_cursor = represented.is_none_or(|cursor| row.is_after(cursor.ordinal));
        add_page_row(page, row, after_cursor);
    }
    Ok(())
}

/// A `message` row as stored. A value that can't be read becomes evidence for
/// that one message instead of failing the page.
pub(super) struct PageRow {
    pub(super) id: String,
    session_id: String,
    pub(super) updated_at_ms: Result<i64, String>,
    data: Result<String, String>,
}

impl PageRow {
    /// `columns` are the positions of `id`, `session_id`, `time_updated` and
    /// `data`.
    pub(super) fn read(
        row: &rusqlite::Row<'_>,
        [id, session_id, time_updated, data]: [usize; 4],
    ) -> Result<Self, OpenCodeReadError> {
        let id = row
            .get::<_, String>(id)
            .map_err(|error| format!("read OpenCode message id: {error}"))?;
        let session_id = row
            .get::<_, String>(session_id)
            .map_err(|error| format!("read OpenCode session id for {id}: {error}"))?;
        Ok(Self {
            id,
            session_id,
            updated_at_ms: row
                .get(time_updated)
                .map_err(|error| format!("read OpenCode update time: {error}")),
            data: row
                .get(data)
                .map_err(|error| format!("read OpenCode data: {error}")),
        })
    }
}

impl PageRow {
    pub(super) fn is_after(&self, updated_at_ms: i64) -> bool {
        self.updated_at_ms
            .as_ref()
            .is_ok_and(|time| *time > updated_at_ms)
    }
}

/// Decode one row into the page's calls, totals or evidence.
pub(super) fn add_page_row(page: &mut OpenCodePage, row: PageRow, after_cursor: bool) {
    let PageRow {
        id,
        session_id,
        updated_at_ms,
        data,
    } = row;
    let (updated_at_ms, data) = match updated_at_ms.and_then(|time| data.map(|data| (time, data))) {
        Ok(values) => values,
        Err(reason) => {
            page.set_aside.push(OpenCodeSetAside { id, reason });
            return;
        }
    };
    let mut bytes = data.into_bytes();
    let stored: StoredMessage = match simd_json::from_slice(&mut bytes) {
        Ok(stored) => stored,
        Err(error) => {
            page.set_aside.push(OpenCodeSetAside {
                id,
                reason: format!("decode OpenCode data: {error}"),
            });
            page.raw.records = page.raw.records.saturating_add(1);
            if after_cursor {
                page.raw_after_cursor.records = page.raw_after_cursor.records.saturating_add(1);
            }
            return;
        }
    };
    let Some(tokens) = stored.tokens.as_ref() else {
        return;
    };
    let breakdown = token_breakdown(tokens);
    page.raw.add_tokens(&breakdown);
    if after_cursor {
        page.raw_after_cursor.add_tokens(&breakdown);
    }
    let Some(message) = map_stored(id.clone(), session_id, updated_at_ms, stored, breakdown) else {
        page.set_aside.push(OpenCodeSetAside {
            id,
            reason: "OpenCode usage lacks a usable time, provider or model".into(),
        });
        return;
    };
    page.emitted.add_tokens(&message.tokens);
    if after_cursor {
        page.emitted_after_cursor.add_tokens(&message.tokens);
    }
    page.messages.push(message);
}

fn token_breakdown(tokens: &StoredTokens) -> TokenBreakdown {
    TokenBreakdown {
        input: tokens.input,
        output: tokens.output,
        cache_read: tokens.cache.as_ref().and_then(|cache| cache.read),
        cache_write: tokens.cache.as_ref().and_then(|cache| cache.write),
        reasoning: tokens.reasoning,
    }
}

/// Read rows by rowid instead of by `time_updated`. The rowid is the table's
/// own B-tree key, so a range starting at a known rowid and a lookup of one
/// rowid cost O(log n) plus the rows returned, whatever the table's size.
/// OpenCode inserts a message once and later rewrites it in place with
/// `ON CONFLICT DO UPDATE`, which keeps its rowid, and SQLite gives a new row
/// a rowid above the current largest one. So new rows appear above the last
/// rowid examined, and the only later writes that matter to the ledger, a
/// row's tokens becoming final, land on rows already known to be open.
///
/// This read never decides the durable cursor and is not a complete view:
/// see `OpenCodeSource` for what it can miss and what catches that.
fn read_tail_snapshot(
    connection: &Connection,
    request: &OpenCodeTailRequest<'_>,
    stop: &AtomicBool,
) -> Result<OpenCodeTailPage, OpenCodeReadError> {
    let mut cost = OpenCodeScanCost::default();
    let max_rowid = counted_query_row(
        connection,
        &mut cost,
        "SELECT COALESCE(MAX(rowid),0) FROM message",
        [],
        |row| row.get::<_, i64>(0),
    )
    .map_err(|error| sqlite_error(stop, "read OpenCode largest rowid", error))?;
    let start_rowid = request
        .after_rowid
        .unwrap_or_else(|| max_rowid.saturating_sub(request.seed_rows).max(0));
    let offset = i64::try_from(request.limit.saturating_sub(1))
        .map_err(|_| "OpenCode tail limit exceeds SQLite integer range".to_string())?;
    // Choose the raw rowid window before testing role or decoding JSON. A
    // long run of user messages must use the same budget as assistant rows.
    let through = counted_query_row(
        connection,
        &mut cost,
        "SELECT rowid FROM message WHERE rowid>?1 AND rowid<=?2 ORDER BY rowid LIMIT 1 OFFSET ?3",
        params![start_rowid, max_rowid, offset],
        |row| row.get(0),
    )
    .optional()
    .map_err(|error| sqlite_error(stop, "select OpenCode tail boundary", error))?
    .unwrap_or_else(|| start_rowid.max(max_rowid));
    let columns = format!(
        "SELECT rowid,id,session_id,time_updated,data,(CASE WHEN typeof(data)='text' AND json_valid(data) THEN ({HAS_TOKENS} AND {TOKENS_FINAL}) ELSE 0 END)
         FROM message"
    );
    let mut page = OpenCodeTailPage {
        set_aside: Vec::new(),
        max_rowid,
        start_rowid,
        scanned_through_rowid: through,
        messages: Vec::new(),
        sessions_created: OpenCodeSessionsCreated::new(),
        open_rows: Vec::new(),
        front_row_id: read_front_row_id(connection, &mut cost, stop)?,
        cost: OpenCodeScanCost::default(),
    };

    let mut new_rows = crate::read_io::prepare_cached(
        connection,
        &format!(
            "{columns}
             WHERE rowid>?1 AND rowid<=?2 AND (typeof(time_updated)!='integer' OR {})
             ORDER BY rowid",
            eligible_row(false)
        ),
    )
    .map_err(|error| sqlite_error(stop, "prepare OpenCode tail scan", error))?;
    let mut rows = new_rows
        .query(params![start_rowid, through])
        .map_err(|error| sqlite_error(stop, "query OpenCode tail scan", error))?;
    while let Some(row) = rows
        .next()
        .map_err(|error| sqlite_error(stop, "step OpenCode tail scan", error))?
    {
        take_tail_row(row, &mut page, stop)?;
    }
    drop(rows);
    cost.add_statement(&new_rows);

    if request
        .open_rowids
        .iter()
        .any(|rowid| *rowid <= start_rowid)
    {
        let mut lookup = crate::read_io::prepare_cached(
            connection,
            &format!(
                "{columns} WHERE rowid=?1 AND (typeof(time_updated)!='integer' OR {})",
                eligible_row(false)
            ),
        )
        .map_err(|error| sqlite_error(stop, "prepare OpenCode open-row lookup", error))?;
        // Rows above the start were already examined by the range scan above.
        for &rowid in request
            .open_rowids
            .iter()
            .filter(|&&rowid| rowid <= start_rowid)
        {
            let mut rows = lookup
                .query([rowid])
                .map_err(|error| sqlite_error(stop, "query OpenCode open row", error))?;
            if let Some(row) = rows
                .next()
                .map_err(|error| sqlite_error(stop, "step OpenCode open row", error))?
            {
                take_tail_row(row, &mut page, stop)?;
            }
        }
        cost.add_statement(&lookup);
    }
    page.cost = cost;
    Ok(page)
}

/// Sort one tail row into the page: a final row becomes a message, a row
/// that is not final yet becomes an open row. Returns the row's rowid.
fn take_tail_row(
    row: &rusqlite::Row<'_>,
    page: &mut OpenCodeTailPage,
    stop: &AtomicBool,
) -> Result<i64, OpenCodeReadError> {
    // As in the full page read: decoding is Rust work the SQLite interrupt
    // does not reach, and the caller commits nothing from a partial read.
    if stop.load(Ordering::Relaxed) {
        return Err(OpenCodeReadError::Stopped);
    }
    let rowid = row
        .get::<_, i64>(0)
        .map_err(|error| format!("read OpenCode rowid: {error}"))?;
    let id = row
        .get::<_, String>(1)
        .map_err(|error| format!("read OpenCode message id at rowid {rowid}: {error}"))?;
    let session_id = row
        .get::<_, String>(2)
        .map_err(|error| format!("read OpenCode session id for {id}: {error}"))?;
    let updated_at_ms = match row.get::<_, i64>(3) {
        Ok(time) => time,
        Err(error) => {
            page.set_aside.push(OpenCodeSetAside {
                id,
                reason: format!("read OpenCode update time: {error}"),
            });
            return Ok(rowid);
        }
    };
    let data = match row.get::<_, String>(4) {
        Ok(data) => data,
        Err(error) => {
            page.set_aside.push(OpenCodeSetAside {
                id,
                reason: format!("read OpenCode data: {error}"),
            });
            return Ok(rowid);
        }
    };
    let mut bytes = data.into_bytes();
    let stored: StoredMessage = match simd_json::from_slice(&mut bytes) {
        Ok(stored) => stored,
        Err(error) => {
            page.set_aside.push(OpenCodeSetAside {
                id,
                reason: format!("decode OpenCode data: {error}"),
            });
            return Ok(rowid);
        }
    };
    let is_final = row
        .get::<_, bool>(5)
        .map_err(|error| format!("read OpenCode finality for {id}: {error}"))?;
    if !is_final {
        page.open_rows.push(OpenCodeOpenRow {
            rowid,
            updated_at_ms,
        });
        return Ok(rowid);
    }
    if let Some(breakdown) = stored.tokens.as_ref().map(token_breakdown) {
        if let Some(message) = map_stored(id.clone(), session_id, updated_at_ms, stored, breakdown)
        {
            page.messages.push(message);
        } else {
            page.set_aside.push(OpenCodeSetAside {
                id,
                reason: "OpenCode usage lacks a usable time, provider or model".into(),
            });
        }
    }
    Ok(rowid)
}

fn map_stored(
    id: String,
    session_id: String,
    updated_at_ms: i64,
    stored: StoredMessage,
    tokens: TokenBreakdown,
) -> Option<OpenCodeMessage> {
    if stored.role.as_deref() != Some("assistant") {
        return None;
    }
    let time = stored.time?;
    let completed_at_ms = time
        .completed
        .as_ref()
        .and_then(serde_json::Value::as_i64)
        .filter(|time| *time >= 0);
    let occurred_at_ms = time.created?;
    if !occurred_at_ms.is_finite() || occurred_at_ms < 0.0 || occurred_at_ms > i64::MAX as f64 {
        return None;
    }
    let occurred_at_ms = if occurred_at_ms >= i64::MAX as f64 {
        i64::MAX
    } else {
        // The check above keeps this finite timestamp in the i64 range.
        #[allow(clippy::cast_possible_truncation)]
        let occurred_at_ms = occurred_at_ms as i64;
        occurred_at_ms
    };

    Some(OpenCodeMessage {
        id,
        session_id,
        updated_at_ms,
        occurred_at_ms,
        completed_at_ms,
        // ASTROCYTE DIVERGENCE: use the path OpenCode stored on this message.
        // The session directory is only a session-level coordinate and can name
        // a different location than the project where this message occurred.
        project_root: stored.path.and_then(|path| path.root),
        // ASTROCYTE DIVERGENCE: preserve provider/model ids verbatim so the
        // ledger retains OpenCode's identities instead of substituted display aliases.
        compaction: false,
        provider_id: Some(stored.provider_id?),
        model_id: Some(stored.model_id?),
        // ASTROCYTE DIVERGENCE: retain the exact producer label, including
        // U+200B prefixes. Normalizing visually identical labels at ingest
        // destroys evidence that OpenCode declared distinct work classes.
        agent: stored.agent,
        finish: stored.finish,
        // OpenCode reports output and reasoning as separate buckets. Subtracting
        // reasoning would corrupt turns where reasoning exceeds output.
        tokens,
    })
}

/// Of `session` (OpenCode 1) and `session_v2` (OpenCode 2), the tables this
/// store has with a created time. A migrated store has both.
fn session_time_tables(connection: &Connection) -> rusqlite::Result<Vec<&'static str>> {
    let mut tables = Vec::new();
    for table in ["session", "session_v2"] {
        if connection.column_exists(None, table, "time_created")? {
            tables.push(table);
        }
    }
    Ok(tables)
}

/// The session's created time, or `None` when the store no longer has the
/// session or never stored a time for it. If both tables have the session,
/// the earlier time counts.
fn session_created_ms(
    connection: &Connection,
    tables: &[&str],
    cost: &mut OpenCodeScanCost,
    session: &str,
) -> rusqlite::Result<Option<i64>> {
    let mut earliest: Option<i64> = None;
    for table in tables {
        let created: Option<i64> = counted_query_row(
            connection,
            cost,
            &format!(
                "SELECT time_created FROM {table}
                 WHERE id=?1 AND typeof(time_created)='integer'"
            ),
            [session],
            |row| row.get(0),
        )
        .optional()?;
        earliest = earliest.into_iter().chain(created).min();
    }
    Ok(earliest)
}

/// When the sessions of the completed calls in `messages` were created, one
/// lookup by primary key for each session and table.
pub(super) fn sessions_created<'a>(
    connection: &Connection,
    messages: impl IntoIterator<Item = &'a OpenCodeMessage>,
    cost: &mut OpenCodeScanCost,
    stop: &AtomicBool,
) -> Result<OpenCodeSessionsCreated, OpenCodeReadError> {
    let sessions: BTreeSet<&str> = messages
        .into_iter()
        .filter(|message| message.completed_at_ms.is_some())
        .map(|message| message.session_id.as_str())
        .collect();
    let mut created = OpenCodeSessionsCreated::new();
    if sessions.is_empty() {
        return Ok(created);
    }
    let tables = session_time_tables(connection)
        .map_err(|error| sqlite_error(stop, "find OpenCode session tables", error))?;
    for session in sessions {
        if stop.load(Ordering::Relaxed) {
            return Err(OpenCodeReadError::Stopped);
        }
        let time = session_created_ms(connection, &tables, cost, session).map_err(|error| {
            sqlite_error(stop, "read an OpenCode session's created time", error)
        })?;
        created.insert(session.to_owned(), time);
    }
    Ok(created)
}

/// A connection for the created times of sessions that were not on a page. It
/// sees the store as it is now, not as it was when the page was read.
#[derive(Debug)]
pub struct OpenCodeSessionTimes {
    connection: Connection,
    tables: Vec<&'static str>,
}

impl OpenCodeSessionTimes {
    pub fn open(db_path: &Path) -> Result<Self, String> {
        let connection =
            super::sqlite_read::open_read_connection(readonly_uri(db_path)?, db_path, "OpenCode")?;
        let tables = session_time_tables(&connection)
            .map_err(|error| format!("find OpenCode session tables: {error}"))?;
        Ok(Self { connection, tables })
    }

    /// `None` when the store no longer has the session or never stored a time
    /// for it.
    pub fn created_ms(&self, session: &str) -> Result<Option<i64>, String> {
        let mut cost = OpenCodeScanCost::default();
        session_created_ms(&self.connection, &self.tables, &mut cost, session)
            .map_err(|error| format!("read an OpenCode session's created time: {error}"))
    }
}

pub(super) fn readonly_uri(path: &Path) -> Result<String, String> {
    let raw = path
        .to_str()
        .ok_or_else(|| format!("OpenCode database path is not UTF-8: {}", path.display()))?;
    Ok(crate::sqlite_uri::sqlite_readonly_uri(raw))
}

#[cfg(test)]
mod tests {
    #[test]
    fn opencode_remount_anchor_query_plans_are_point_lookups() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE message(id TEXT PRIMARY KEY, time_updated INTEGER, data TEXT);
             CREATE TABLE session_message(id TEXT PRIMARY KEY, time_updated INTEGER, data TEXT);",
        )
        .unwrap();
        for (sql, table, lookup) in [
            (
                V1_LINEAGE_LOOKUP,
                "message",
                "USING COVERING INDEX sqlite_autoindex_message_1 (id=?)",
            ),
            (
                V2_LINEAGE_LOOKUP,
                "session_message",
                "USING COVERING INDEX sqlite_autoindex_session_message_1 (id=?)",
            ),
            (
                V2_ROW_ANCHOR_LOOKUP,
                "session_message",
                "USING INTEGER PRIMARY KEY (rowid=?)",
            ),
        ] {
            let mut query = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let plans = query
                .query_map([1], |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            eprintln!("{sql}: {plans:?}");
            assert_eq!(plans, [format!("SEARCH {table} {lookup}")]);
        }
    }

    #[test]
    fn tail_limits_raw_rows_before_filtering_non_assistants() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT,time_updated INTEGER,data TEXT);
            WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<1000)
            INSERT INTO message SELECT 'user-'||x,'s',x,'{\"role\":\"user\"}' FROM n;").unwrap();
        conn.execute("INSERT INTO message VALUES ('assistant','s',1001,?1)", [r#"{"role":"assistant","providerID":"provider","modelID":"model","tokens":{"input":1,"output":1},"finish":"stop","time":{"created":1}}"#]).unwrap();
        let stop = AtomicBool::new(false);
        let mut request = OpenCodeTailRequest {
            after_rowid: Some(0),
            seed_rows: 0,
            seed_at_most: None,
            open_rowids: &[],
            limit: 8,
        };
        let page = read_tail(&path, &request, &stop).unwrap();
        assert_eq!(page.scanned_through_rowid, 8);
        assert!(page.messages.is_empty());
        assert!(page.cost.vm_steps < 500);
        request.after_rowid = Some(998);
        let page = read_tail(&path, &request, &stop).unwrap();
        assert_eq!(page.scanned_through_rowid, 1001);
        assert_eq!(page.messages[0].id, "assistant");
    }

    #[test]
    fn page_selects_final_token_rows_and_retains_malformed_evidence() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,time_created INTEGER NOT NULL,time_updated INTEGER NOT NULL,data TEXT NOT NULL); CREATE INDEX message_session_time_created_id_idx ON message(session_id,time_created,id);").unwrap();
        for (ordinal, (id, data)) in [
            ("final-finish", r#"{"role":"assistant","providerID":"provider","modelID":"model","tokens":{"input":100,"output":20},"finish":"stop","time":{"created":1}}"#),
            ("final-completed", r#"{"role":"assistant","providerID":"provider","modelID":"model","tokens":{"input":7,"output":3},"time":{"created":1,"completed":2}}"#),
            ("in-flight", r#"{"role":"assistant","providerID":"provider","modelID":"model","tokens":{"input":50},"time":{"created":1}}"#),
            ("no-tokens", r#"{"role":"assistant","providerID":"provider","modelID":"model","finish":"stop","time":{"created":1}}"#),
            ("bad-json", "{broken"),
        ].into_iter().enumerate() {
            let time = i64::try_from(ordinal + 1).unwrap();
            conn.execute("INSERT INTO message VALUES (?1,'s',?2,?2,?3)", params![id, time, data]).unwrap();
        }
        let page = read_page(
            &path,
            None,
            OpenCodePageOptions::default(),
            10,
            &AtomicBool::new(false),
        )
        .unwrap();
        assert_eq!(
            page.messages
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            ["final-finish", "final-completed"]
        );
        assert_eq!(
            page.set_aside
                .iter()
                .map(|row| row.id.as_str())
                .collect::<Vec<_>>(),
            ["bad-json"]
        );
        assert_eq!(page.high_water_ordinal, 5);
        assert_eq!(page.consumed_ordinal, 5);
    }

    /// A session that was read and is not there has an entry without a time. A
    /// session that was not read has no entry.
    #[test]
    fn a_page_brings_the_created_times_of_its_completed_calls_sessions() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,time_created INTEGER NOT NULL,time_updated INTEGER NOT NULL,data TEXT NOT NULL);
             CREATE TABLE session(id TEXT PRIMARY KEY,time_created INTEGER);
             CREATE TABLE session_v2(id TEXT PRIMARY KEY,time_created INTEGER);
             INSERT INTO session VALUES ('both',700),('no-time',NULL),('unfinished',1),('no-calls',1);
             INSERT INTO session_v2 VALUES ('both',600),('second-only',800);",
        )
        .unwrap();
        for (session, time) in [
            ("both", r#"{"created":1,"completed":2}"#),
            ("second-only", r#"{"created":1,"completed":2}"#),
            ("no-time", r#"{"created":1,"completed":2}"#),
            ("deleted", r#"{"created":1,"completed":2}"#),
            ("unfinished", r#"{"created":1}"#),
        ] {
            let data = format!(
                r#"{{"role":"assistant","providerID":"p","modelID":"m","tokens":{{"input":1}},"finish":"stop","time":{time}}}"#
            );
            conn.execute(
                "INSERT INTO message VALUES ('call-'||?1,?1,1,2,?2)",
                params![session, data],
            )
            .unwrap();
        }
        let expected: OpenCodeSessionsCreated = [
            ("both", Some(600)),
            ("second-only", Some(800)),
            ("no-time", None),
            ("deleted", None),
        ]
        .into_iter()
        .map(|(session, created)| (session.to_owned(), created))
        .collect();
        let stop = AtomicBool::new(false);
        let request = OpenCodeTailRequest {
            after_rowid: None,
            seed_rows: 10,
            seed_at_most: None,
            open_rowids: &[],
            limit: 10,
        };
        for asked in [true, false] {
            let options = OpenCodePageOptions {
                sessions_created: asked,
                ..OpenCodePageOptions::default()
            };
            let page = read_page(&path, None, options, 10, &stop).unwrap();
            let tail = OpenCodeTailReader::open(&path)
                .unwrap()
                .read(&path, &request, asked, &stop)
                .unwrap();
            assert_eq!((page.messages.len(), tail.messages.len()), (5, 5));
            let expected = if asked {
                expected.clone()
            } else {
                OpenCodeSessionsCreated::new()
            };
            assert_eq!(page.sessions_created, expected);
            assert_eq!(tail.sessions_created, expected);
        }
    }

    /// More rows than a page share the cursor's update time. The cursor must
    /// still pass them, or every later message stays unread for good.
    #[test]
    fn a_tie_larger_than_a_page_at_the_cursor_does_not_stall_it() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,time_created INTEGER NOT NULL,time_updated INTEGER NOT NULL,data TEXT NOT NULL);").unwrap();
        let data = r#"{"role":"assistant","providerID":"provider","modelID":"model","tokens":{"input":1,"output":1},"finish":"stop","time":{"created":1}}"#;
        for index in 0..12 {
            conn.execute(
                "INSERT INTO message VALUES (?1,'s',10,10,?2)",
                params![format!("tied-{index:02}"), data],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO message VALUES ('later','s',20,20,?1)",
            params![data],
        )
        .unwrap();
        let stop = AtomicBool::new(false);
        let first = read_page(&path, None, OpenCodePageOptions::default(), 4, &stop).unwrap();
        assert_eq!(first.consumed_ordinal, 10);
        let cursor = OpenCodeCursor {
            lineage: first.lineage.clone(),
            ordinal: first.consumed_ordinal,
        };
        let second = read_page(
            &path,
            Some(&cursor),
            OpenCodePageOptions::default(),
            4,
            &stop,
        )
        .unwrap();
        assert_eq!(second.consumed_ordinal, 20, "the cursor must pass the tie");
        assert!(second.messages.iter().any(|row| row.id == "later"));
        assert_eq!(
            second
                .messages
                .iter()
                .filter(|row| row.id.starts_with("tied-"))
                .count(),
            12,
            "every tied row is read again with the next update time"
        );
    }
    #[test]
    fn forward_slash_unc_uri_keeps_the_server_in_the_filename() {
        assert_eq!(
            super::readonly_uri(std::path::Path::new("//server/share/x.db")).unwrap(),
            "file:%2F%2Fserver/share/x.db?mode=ro"
        );
    }

    use super::*;

    fn interrupted() -> rusqlite::Error {
        rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_INTERRUPT),
            None,
        )
    }

    /// The front-row probe runs on every tick, so it must stay a lookup by
    /// rowid. This builds OpenCode's schema, including its one index on
    /// `message`, and checks the planner's choice.
    #[test]
    fn the_front_row_probe_searches_by_rowid_and_never_scans() {
        let temp = tempfile::TempDir::new().unwrap();
        let connection = Connection::open(temp.path().join("opencode.db")).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE message (
                     id text PRIMARY KEY,
                     session_id text NOT NULL,
                     time_created integer NOT NULL,
                     time_updated integer NOT NULL,
                     data text NOT NULL
                 );
                 CREATE INDEX message_session_time_created_id_idx
                     ON message (session_id,time_created,id);",
            )
            .unwrap();
        let mut plan = connection
            .prepare(&format!("EXPLAIN QUERY PLAN {FRONT_ROW_SQL}"))
            .unwrap();
        let details = plan
            .query_map([], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert!(
            details
                .iter()
                .any(|detail| detail.starts_with("SEARCH message USING INTEGER PRIMARY KEY")),
            "{details:?}"
        );
        assert!(
            details.iter().all(|detail| !detail.contains("SCAN")),
            "{details:?}"
        );
    }

    /// Something other than our stop can interrupt the connection. Reporting
    /// that as a stop would hide a real failure behind a quiet shutdown, so
    /// only an interrupt that arrives while our own flag is set counts as one.
    #[test]
    fn an_interrupt_is_a_stop_only_when_our_stop_flag_is_set() {
        assert_eq!(
            sqlite_error(&AtomicBool::new(true), "step", interrupted()),
            OpenCodeReadError::Stopped
        );
        assert!(matches!(
            sqlite_error(&AtomicBool::new(false), "step", interrupted()),
            OpenCodeReadError::Failed(reason) if reason.starts_with("step: ")
        ));
        assert!(matches!(
            sqlite_error(
                &AtomicBool::new(true),
                "step",
                rusqlite::Error::QueryReturnedNoRows
            ),
            OpenCodeReadError::Failed(_)
        ));
    }
}
