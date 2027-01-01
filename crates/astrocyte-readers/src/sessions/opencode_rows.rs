//! Reads the messages of an OpenCode store forward by rowid, from a position the
//! caller keeps. OpenCode 1 and OpenCode 2 differ in the table, in which of its
//! rows hold a call, and in how a row becomes a message; those parts are in
//! `opencode_schema.rs` and `opencode_v2.rs`.
//!
//! OpenCode inserts a message once and later rewrites it in place, which keeps its
//! rowid, and SQLite gives a new row a rowid above the largest one. So a row above
//! the position is new, and a row at or below it was read. Three things break that
//! order, and the anchors show each of them (see [`Continuity`]): the rows at the
//! top were deleted and SQLite gave their rowids to new ones, the table was
//! renumbered, or another store took this one's place.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use rusqlite::types::ValueRef;
use rusqlite::{params, Connection, OptionalExtension};

use super::opencode::{
    OpenCodeMessage, OpenCodeReadError, OpenCodeScanCost, OpenCodeSessionsCreated,
};
use super::opencode_schema::{
    counted_query_row, in_read_snapshot, read_session_details, readonly_uri, sqlite_error,
    table_exists, OpenCodeSetAside, V1_CALL, V1_NEW_ROWS,
};
use super::opencode_v2::{SessionPolicy, V2_CALL, V2_NEW_ROWS};

/// A call that isn't final keeps its row for later. Once OpenCode hasn't written to
/// the row for this long, the call isn't running any more: its process has died, or
/// a tool of it runs for hours.
pub const QUIET_WINDOW: i64 = 60 * 60 * 1_000;

/// The longest wait for a call whose row carries a time in the future, which
/// happens when the computer's clock was set back.
const FUTURE_WAIT: i64 = 24 * 60 * 60 * 1_000;

/// How many of the last rows read are anchors.
const RECENT_ANCHORS: usize = 16;

/// Which of OpenCode's two message tables is read. A migrated store has both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    V1,
    V2,
}

impl Layout {
    fn table(self) -> &'static str {
        match self {
            Self::V1 => "message",
            Self::V2 => "session_message",
        }
    }
}

/// A row that was read: where it was, and the message it held.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Anchor {
    pub rowid: i64,
    pub message_id: String,
}

/// A call that was read before its tokens were final.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCall {
    pub message_id: String,
    pub rowid: i64,
    pub updated_at_ms: i64,
    /// When the call started, if its row says so.
    pub started_at_ms: Option<i64>,
    /// It still runs, as far as its row shows. A call that has been quiet for
    /// [`QUIET_WINDOW`] doesn't.
    pub in_flight: bool,
}

/// What some rows of a store hold.
#[derive(Debug, Default)]
pub struct Rows {
    pub messages: Vec<OpenCodeMessage>,
    pub set_aside: Vec<OpenCodeSetAside>,
    pub open: Vec<OpenCall>,
    pub skipped_legacy: usize,
    pub skipped_imported: usize,
}

/// Everything besides the row that decides what the row becomes.
pub(super) struct RowContext<'a> {
    pub connection: &'a Connection,
    /// The store has OpenCode 1's table too.
    pub legacy: bool,
    pub now_ms: i64,
    pub stop: &'a AtomicBool,
    pub sessions: &'a dyn Fn(&str) -> SessionPolicy,
    /// When the caller first saw this call unfinished.
    pub first_seen_ms: Option<i64>,
}

impl RowContext<'_> {
    pub(super) fn quiet(&self, updated_at_ms: i64) -> bool {
        self.now_ms >= quiet_at(updated_at_ms, self.first_seen_ms.unwrap_or(self.now_ms))
    }
}

/// When a call that OpenCode doesn't write to any more counts as quiet.
pub fn quiet_at(updated_at_ms: i64, first_seen_ms: i64) -> i64 {
    updated_at_ms
        .saturating_add(QUIET_WINDOW)
        .min(first_seen_ms.saturating_add(FUTURE_WAIT))
}

/// Ends a page by time. While a read transaction is open, OpenCode's SQLite
/// can't reuse its write-ahead log.
#[derive(Clone, Copy)]
pub struct TimeLimit<'a> {
    pub after: Duration,
    /// A clock that never goes backwards, such as time since process start.
    pub clock: &'a dyn Fn() -> Duration,
}

/// A page ends at the row that reaches one of these. It always reads a row, so
/// every page makes progress.
#[derive(Clone, Copy)]
pub struct PageLimits<'a> {
    pub rows: usize,
    pub bytes: usize,
    pub time: TimeLimit<'a>,
}

/// What is left of a page's limits.
pub(super) struct Budget<'a> {
    rows: usize,
    bytes: usize,
    until: Duration,
    clock: &'a dyn Fn() -> Duration,
}

impl<'a> Budget<'a> {
    pub(super) fn start(limits: PageLimits<'a>) -> Self {
        Self {
            rows: limits.rows,
            bytes: limits.bytes,
            until: (limits.time.clock)().saturating_add(limits.time.after),
            clock: limits.time.clock,
        }
    }

    /// Count one row that was read, with `bytes` of data.
    pub(super) fn spend(&mut self, bytes: usize) {
        self.rows = self.rows.saturating_sub(1);
        self.bytes = self.bytes.saturating_sub(bytes);
    }

    pub(super) fn is_spent(&self) -> bool {
        self.rows == 0 || self.bytes == 0 || (self.clock)() >= self.until
    }
}

pub struct ReadRequest<'a> {
    /// Every row at or below was read.
    pub read_rowid: i64,
    /// Oldest first. A position above 0 needs at least one.
    pub anchors: &'a [Anchor],
    /// Once after importing an OpenCode 2 sweep mark, also read from before the
    /// lowest rowid created at or after this time, looking for untracked quiet tools.
    pub rewind_sleeping_since_ms: Option<i64>,
    /// Open calls to look up by message ID, and when each was first seen.
    pub open: &'a [(&'a str, i64)],
    /// Rows to read again, after the first rowid through the second. They are read
    /// only if no new row is left unread and the position still holds.
    pub look: Option<(i64, i64)>,
    pub limits: PageLimits<'a>,
    /// Check that the store still has the layout, and look at every anchor instead of
    /// going on from the newest one that fits. Without it the read may fail, and a
    /// table that was renumbered so that this one row kept its place goes unnoticed.
    pub check_store: bool,
}

/// What the anchors say about the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Continuity {
    /// The newest anchor is in its place, or nothing was read yet. Reading goes on
    /// from the position.
    Same,
    /// The rows after an older anchor were deleted, and new rows may have their
    /// rowids. Everything after that anchor is read again.
    TopDeleted,
    /// An anchor's message is at another rowid. Read from the first row.
    Renumbered,
    /// No anchor's message is there, so it's another store. Read from the first row.
    Unknown,
}

/// The result of one read, all from the same snapshot.
#[derive(Debug)]
pub struct StoreRead {
    pub continuity: Continuity,
    /// New rows were read after this rowid.
    pub start: i64,
    /// Every row at or below is read now. The read stopped early if
    /// `newest_rowid` is higher.
    pub read_rowid: i64,
    pub newest_rowid: i64,
    /// The last new rows, oldest first, at most [`RECENT_ANCHORS`].
    pub last_rows: Vec<Anchor>,
    pub new: Rows,
    /// The open calls that were looked up.
    pub reopened: Rows,
    /// Those of them whose message isn't there any more. A restored store can bring
    /// it back.
    pub gone: Vec<String>,
    pub look: Rows,
    /// How far the rows to read again were read, if any were.
    pub looked_through: Option<i64>,
    pub sessions_created: OpenCodeSessionsCreated,
    pub cost: OpenCodeScanCost,
}

/// A read-only connection to a store. It is kept between reads, the read
/// transaction never.
#[derive(Debug)]
pub struct StoreReader {
    connection: Connection,
    layout: Layout,
}

impl StoreReader {
    pub fn open(path: &Path, layout: Layout) -> Result<Self, OpenCodeReadError> {
        let connection =
            super::sqlite_read::open_read_connection(readonly_uri(path)?, path, "OpenCode")?;
        Ok(Self { connection, layout })
    }

    /// A number that changes when another connection commits to the store. It says
    /// nothing about a file that was put in the store's place.
    pub fn data_version(&self) -> Result<i64, OpenCodeReadError> {
        crate::read_io::prepare_cached(&self.connection, "PRAGMA data_version")
            .and_then(|mut statement| statement.query_row([], |row| row.get(0)))
            .map_err(|error| format!("read OpenCode's data version: {error}").into())
    }

    /// `None` when the store has no OpenCode 2 layout and the request asks for the
    /// check. A store without OpenCode 1's table is an error, which the caller
    /// explains.
    pub fn read(
        &self,
        path: &Path,
        request: &ReadRequest<'_>,
        now_ms: i64,
        stop: &AtomicBool,
        sessions: &dyn Fn(&str) -> SessionPolicy,
    ) -> Result<Option<StoreRead>, OpenCodeReadError> {
        if request.limits.rows == 0 || request.limits.bytes == 0 {
            return Err("an OpenCode page limit is zero".to_string().into());
        }
        in_read_snapshot(&self.connection, path, stop, |connection| {
            let mut cost = OpenCodeScanCost::default();
            let exists = |cost: &mut OpenCodeScanCost, table| {
                table_exists(connection, cost, table)
                    .map_err(|error| sqlite_error(stop, "detect OpenCode's layout", error))
            };
            let v2 = self.layout == Layout::V2;
            if v2 && request.check_store && !exists(&mut cost, "session_v2")? {
                return Ok(None);
            }
            let snapshot = Snapshot {
                layout: self.layout,
                row: RowContext {
                    connection,
                    legacy: v2 && exists(&mut cost, "message")?,
                    now_ms,
                    stop,
                    sessions,
                    first_seen_ms: None,
                },
            };
            snapshot.read(request, cost).map(Some)
        })
    }
}

struct Snapshot<'a> {
    layout: Layout,
    row: RowContext<'a>,
}

// A partial index can omit the oldest qualifying row; an index that doesn't
// lead with time_created cannot seek straight to the time range.
const TIME_INDEX: &str = "SELECT i.name FROM pragma_index_list('session_message') AS i
    WHERE i.partial=0 AND EXISTS(
        SELECT 1 FROM pragma_index_xinfo(i.name) AS c
        WHERE c.seqno=0 AND c.name='time_created' AND c.coll='BINARY' COLLATE NOCASE
    ) ORDER BY (i.name='session_message_time_created_idx') DESC LIMIT 1";

fn sleeping_floor_sql(index: &str) -> String {
    // Force the covering time range; SQLite can otherwise walk old rowids for MIN.
    let index = index.replace('"', "\"\"");
    format!(
        "SELECT MIN(rowid) FROM session_message INDEXED BY \"{index}\"
         WHERE time_created COLLATE BINARY>=?1"
    )
}

impl Snapshot<'_> {
    fn read(
        &self,
        request: &ReadRequest<'_>,
        mut cost: OpenCodeScanCost,
    ) -> Result<StoreRead, OpenCodeReadError> {
        let newest_rowid = counted_query_row(
            self.row.connection,
            &mut cost,
            &format!("SELECT COALESCE(MAX(rowid),0) FROM {}", self.layout.table()),
            [],
            |row| row.get(0),
        )
        .map_err(|error| self.failed("read OpenCode's largest rowid", error))?;
        let (continuity, mut start) = self.place(request, &mut cost)?;
        if let Some(since) = request
            .rewind_sleeping_since_ms
            .filter(|_| self.layout == Layout::V2 && start > 0)
        {
            start = self.rewind_sleeping_tools(start, since, &mut cost)?;
        }
        let mut budget = Budget::start(request.limits);
        let mut new = Rows::default();
        let mut last_rows = VecDeque::with_capacity(RECENT_ANCHORS + 1);
        let read_rowid = self.read_range(
            (start, newest_rowid),
            &mut budget,
            &mut new,
            &mut cost,
            Some(&mut last_rows),
        )?;
        let (mut reopened, gone) = self.read_open(request.open, (start, read_rowid), &mut cost)?;
        let mut look = Rows::default();
        let looked_through = match request.look {
            Some(range)
                if continuity == Continuity::Same
                    && read_rowid >= newest_rowid
                    && !budget.is_spent() =>
            {
                Some(self.read_range(range, &mut budget, &mut look, &mut cost, None)?)
            }
            _ => None,
        };
        let sessions_created = read_session_details(
            &self.row,
            [&mut new, &mut reopened, &mut look]
                .into_iter()
                .flat_map(|rows| &mut rows.messages),
            self.layout == Layout::V2,
            &mut cost,
        )?;
        Ok(StoreRead {
            continuity,
            start,
            read_rowid,
            newest_rowid,
            last_rows: last_rows.into(),
            new,
            reopened,
            gone,
            look,
            looked_through,
            sessions_created,
            cost,
        })
    }

    fn failed(&self, context: &str, error: rusqlite::Error) -> OpenCodeReadError {
        sqlite_error(self.row.stop, context, error)
    }

    fn rewind_sleeping_tools(
        &self,
        start: i64,
        since: i64,
        cost: &mut OpenCodeScanCost,
    ) -> Result<i64, OpenCodeReadError> {
        let index: Option<String> =
            counted_query_row(self.row.connection, cost, TIME_INDEX, [], |row| row.get(0))
                .optional()
                .map_err(|error| self.failed("find OpenCode's creation time index", error))?;
        let Some(index) = index else {
            // Read in ordinary pages rather than scan all timestamps before page one.
            return Ok(0);
        };
        let earliest: Option<i64> = counted_query_row(
            self.row.connection,
            cost,
            &sleeping_floor_sql(&index),
            [since],
            |row| row.get(0),
        )
        .map_err(|error| self.failed("find OpenCode's earliest recent rowid", error))?;
        Ok(earliest.map_or(start, |rowid| start.min(rowid.saturating_sub(1).max(0))))
    }

    /// Where to read on. The newest anchor decides unless it is gone; then the
    /// next older one does, and so on.
    fn place(
        &self,
        request: &ReadRequest<'_>,
        cost: &mut OpenCodeScanCost,
    ) -> Result<(Continuity, i64), OpenCodeReadError> {
        let table = self.layout.table();
        if request.anchors.is_empty() && request.read_rowid == 0 {
            return Ok((Continuity::Same, 0));
        }
        let mut place = None;
        for (index, anchor) in request.anchors.iter().rev().enumerate() {
            let there: Option<String> = counted_query_row(
                self.row.connection,
                cost,
                &format!("SELECT id FROM {table} WHERE rowid=?1"),
                [anchor.rowid],
                |row| row.get(0),
            )
            .optional()
            .map_err(|error| self.failed("read an OpenCode anchor", error))?;
            if there.as_deref() == Some(anchor.message_id.as_str()) {
                place.get_or_insert(if index == 0 {
                    (Continuity::Same, request.read_rowid)
                } else {
                    let start = request.read_rowid.min(anchor.rowid);
                    (Continuity::TopDeleted, start)
                });
                if !request.check_store {
                    break;
                }
                continue;
            }
            let elsewhere = counted_query_row(
                self.row.connection,
                cost,
                &format!("SELECT 1 FROM {table} WHERE id=?1"),
                [&anchor.message_id],
                |_| Ok(()),
            )
            .optional()
            .map_err(|error| self.failed("find an OpenCode anchor's message", error))?;
            if elsewhere.is_some() {
                return Ok((Continuity::Renumbered, 0));
            }
        }
        Ok(place.unwrap_or((Continuity::Unknown, 0)))
    }

    /// Read the rows after the first rowid through the second, until the budget is
    /// spent. Returns the last rowid that needs no further read.
    fn read_range(
        &self,
        (after, through): (i64, i64),
        budget: &mut Budget<'_>,
        out: &mut Rows,
        cost: &mut OpenCodeScanCost,
        mut last_rows: Option<&mut VecDeque<Anchor>>,
    ) -> Result<i64, OpenCodeReadError> {
        let sql = match self.layout {
            Layout::V1 => V1_NEW_ROWS.as_str(),
            Layout::V2 => V2_NEW_ROWS,
        };
        let mut statement = crate::read_io::prepare_cached(self.row.connection, sql)
            .map_err(|error| self.failed("prepare OpenCode's new rows", error))?;
        let mut rows = statement
            .query(params![after, through])
            .map_err(|error| self.failed("query OpenCode's new rows", error))?;
        let mut end = through.max(after);
        while let Some(row) = rows
            .next()
            .map_err(|error| self.failed("step OpenCode's new rows", error))?
        {
            let rowid = row
                .get(0)
                .map_err(|error| self.failed("read an OpenCode rowid", error))?;
            if let Some(last_rows) = &mut last_rows {
                last_rows.push_back(Anchor {
                    rowid,
                    message_id: row
                        .get(1)
                        .map_err(|error| self.failed("read an OpenCode message id", error))?,
                });
                if last_rows.len() > RECENT_ANCHORS {
                    last_rows.pop_front();
                }
            }
            self.take(row, &self.row, out)?;
            budget.spend(match self.layout {
                Layout::V1 => usize::try_from(row.get::<_, i64>(5).unwrap_or(0)).unwrap_or(0),
                Layout::V2 => data_bytes(row),
            });
            if budget.is_spent() {
                end = rowid;
                break;
            }
        }
        drop(rows);
        cost.add_statement(&statement);
        Ok(end)
    }

    /// Look open calls up by message ID, wherever their rows are now. Those in the
    /// range that was just read have been taken from there.
    fn read_open(
        &self,
        open: &[(&str, i64)],
        (start, read): (i64, i64),
        cost: &mut OpenCodeScanCost,
    ) -> Result<(Rows, Vec<String>), OpenCodeReadError> {
        let mut out = Rows::default();
        let mut gone = Vec::new();
        if open.is_empty() {
            return Ok((out, gone));
        }
        let sql = match self.layout {
            Layout::V1 => V1_CALL.as_str(),
            Layout::V2 => V2_CALL,
        };
        let mut statement = crate::read_io::prepare_cached(self.row.connection, sql)
            .map_err(|error| self.failed("prepare OpenCode's open calls", error))?;
        for (message_id, first_seen_ms) in open {
            let mut rows = statement
                .query([message_id])
                .map_err(|error| self.failed("query an open OpenCode call", error))?;
            let Some(row) = rows
                .next()
                .map_err(|error| self.failed("step an open OpenCode call", error))?
            else {
                gone.push((*message_id).to_owned());
                continue;
            };
            let rowid: i64 = row
                .get(0)
                .map_err(|error| self.failed("read an OpenCode rowid", error))?;
            if rowid <= start || rowid > read {
                let context = RowContext {
                    first_seen_ms: Some(*first_seen_ms),
                    ..self.row
                };
                self.take(row, &context, &mut out)?;
            }
        }
        cost.add_statement(&statement);
        Ok((out, gone))
    }

    fn take(
        &self,
        row: &rusqlite::Row<'_>,
        context: &RowContext<'_>,
        out: &mut Rows,
    ) -> Result<(), OpenCodeReadError> {
        match self.layout {
            Layout::V1 => super::opencode_schema::take_row(row, context, out),
            Layout::V2 => super::opencode_v2::take_row(row, context, out),
        }
    }
}

/// How much message data a row brought, in its fifth column.
pub(super) fn data_bytes(row: &rusqlite::Row<'_>) -> usize {
    match row.get_ref(4) {
        Ok(ValueRef::Text(data) | ValueRef::Blob(data)) => data.len(),
        _ => 0,
    }
}

/// The anchors after a read: the last rows, and older ones at growing distances.
/// Each distance from one power of two to the next keeps its oldest anchor, which
/// is the one that reaches the next power first. So whatever was deleted at the
/// top, an anchor is left that is at most a few times as far away.
pub fn next_anchors(known: &[Anchor], read: &StoreRead) -> Vec<Anchor> {
    if read.continuity == Continuity::Same && read.last_rows.is_empty() {
        return known.to_vec();
    }
    let mut rows: Vec<Anchor> = known
        .iter()
        .filter(|anchor| anchor.rowid <= read.start)
        .chain(&read.last_rows)
        .cloned()
        .collect();
    let recent = rows.split_off(rows.len().saturating_sub(RECENT_ANCHORS));
    let mut distance = 0;
    rows.retain(|anchor| {
        let power = read.read_rowid.saturating_sub(anchor.rowid).max(1).ilog2();
        std::mem::replace(&mut distance, power) != power
    });
    rows.extend(recent);
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    static STOP: AtomicBool = AtomicBool::new(false);

    fn read_through(rowid: i64, rows: std::ops::RangeInclusive<i64>) -> StoreRead {
        StoreRead {
            continuity: Continuity::Same,
            start: rows.start() - 1,
            read_rowid: rowid,
            newest_rowid: rowid,
            last_rows: rows
                .rev()
                .take(RECENT_ANCHORS)
                .map(|rowid| Anchor {
                    rowid,
                    message_id: format!("m{rowid}"),
                })
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect(),
            new: Rows::default(),
            reopened: Rows::default(),
            gone: Vec::new(),
            look: Rows::default(),
            looked_through: None,
            sessions_created: OpenCodeSessionsCreated::new(),
            cost: OpenCodeScanCost::default(),
        }
    }

    /// Whatever is deleted at the top, not much more than that is read again.
    #[test]
    fn anchors_stay_few_and_near_at_every_distance() {
        for step in [1, 7, 2_000] {
            let mut anchors = Vec::new();
            let mut newest = 0;
            for _ in 0..3_000 {
                let read = read_through(newest + step, newest + 1..=newest + step);
                newest += step;
                anchors = next_anchors(&anchors, &read);
                assert!(anchors.is_sorted_by_key(|anchor| anchor.rowid));
                assert!(anchors.len() <= 16 + 23, "{}", anchors.len());
            }
            for deleted in [1, 15, 100, 1_000, newest / 3] {
                let left = newest - deleted;
                let from = anchors
                    .iter()
                    .rev()
                    .map(|anchor| anchor.rowid)
                    .find(|rowid| *rowid <= left)
                    .unwrap();
                assert!(
                    left - from <= 4 * deleted.max(step),
                    "step {step}, {deleted} deleted: read again from {from} of {left}"
                );
            }
        }
    }

    fn store() -> (tempfile::TempDir, std::path::PathBuf, Connection) {
        let temp = tempfile::TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE session_v2(id TEXT PRIMARY KEY);
             CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                 type TEXT NOT NULL,seq INTEGER NOT NULL,time_created INTEGER NOT NULL,
                 time_updated INTEGER NOT NULL,data TEXT NOT NULL);
             CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                 time_created INTEGER NOT NULL,time_updated INTEGER NOT NULL,data TEXT NOT NULL);",
        )
        .unwrap();
        (temp, path, conn)
    }

    const DATA: &str = r#"{"role":"assistant","providerID":"p","modelID":"m",
        "model":{"providerID":"p","id":"m"},"finish":"stop","tokens":{"input":1,"output":1},
        "time":{"created":1,"completed":2}}"#;

    fn insert(conn: &Connection, layout: Layout, id: &str, call: bool) {
        match layout {
            Layout::V1 => conn.execute(
                "INSERT INTO message VALUES (?1,'s',1,2,?2)",
                params![id, if call { DATA } else { r#"{"role":"user"}"# }],
            ),
            Layout::V2 => conn.execute(
                "INSERT INTO session_message VALUES (?1,'s',?2,1,1,2,?3)",
                params![id, if call { "assistant" } else { "user" }, DATA],
            ),
        }
        .unwrap();
    }

    fn limits(rows: usize, bytes: usize, clock: &dyn Fn() -> Duration) -> PageLimits<'_> {
        PageLimits {
            rows,
            bytes,
            time: TimeLimit {
                after: Duration::from_secs(5),
                clock,
            },
        }
    }

    fn read(path: &Path, layout: Layout, request: &ReadRequest<'_>) -> StoreRead {
        StoreReader::open(path, layout)
            .unwrap()
            .read(path, request, 10, &STOP, &|_| SessionPolicy::default())
            .unwrap()
            .unwrap()
    }

    fn ids(rows: &Rows) -> Vec<&str> {
        rows.messages.iter().map(|row| row.id.as_str()).collect()
    }

    #[test]
    fn a_page_ends_at_each_limit_and_the_next_one_goes_on_there() {
        for layout in [Layout::V1, Layout::V2] {
            let (_temp, path, conn) = store();
            for (id, call) in [("a", true), ("u", false), ("b", true), ("c", true)] {
                insert(&conn, layout, id, call);
            }
            let still = || Duration::ZERO;
            let time = std::cell::Cell::new(Duration::ZERO);
            let running = || time.replace(time.get() + Duration::from_secs(2));
            // Three rows, the data of two calls, or the third look at the clock.
            for limits in [
                limits(3, usize::MAX, &still),
                limits(100, DATA.len() + 100, &still),
                limits(100, usize::MAX, &running),
            ] {
                let first = read(
                    &path,
                    layout,
                    &ReadRequest {
                        read_rowid: 0,
                        anchors: &[],
                        rewind_sleeping_since_ms: None,
                        open: &[],
                        look: None,
                        limits,
                        check_store: true,
                    },
                );
                assert_eq!((first.read_rowid, first.newest_rowid), (3, 4), "{layout:?}");
                assert_eq!(ids(&first.new), ["a", "b"]);
                let anchors = next_anchors(&[], &first);
                assert_eq!(anchors.len(), 3);
                let second = read(
                    &path,
                    layout,
                    &ReadRequest {
                        read_rowid: 3,
                        anchors: &anchors,
                        rewind_sleeping_since_ms: None,
                        open: &[],
                        look: None,
                        limits,
                        check_store: true,
                    },
                );
                assert_eq!(second.continuity, Continuity::Same);
                assert_eq!((ids(&second.new), second.read_rowid), (vec!["c"], 4));
            }
        }
    }

    /// Each way a store can change under its position, and from where it is read
    /// again.
    #[test]
    fn the_newest_anchor_that_is_still_there_decides_where_to_read_on() {
        for (change, continuity, start) in [
            ("SELECT 1", Continuity::Same, 6),
            // The first chat was deleted.
            ("DELETE FROM t WHERE rowid<4", Continuity::Same, 6),
            // The top went, and a new row got one of its rowids.
            ("DELETE FROM t WHERE rowid>3", Continuity::TopDeleted, 3),
            (
                "DELETE FROM t WHERE rowid>3; UPDATE t SET id='x' WHERE rowid=3",
                Continuity::TopDeleted,
                2,
            ),
            // Deleted rows in front, and a VACUUM that closed the gap.
            (
                "DELETE FROM t WHERE rowid=1; UPDATE t SET rowid=rowid-1",
                Continuity::Renumbered,
                0,
            ),
            // The newest row kept its place, and the others changed theirs.
            (
                "UPDATE t SET rowid=-rowid WHERE rowid<6; UPDATE t SET rowid=6+rowid WHERE rowid<0",
                Continuity::Renumbered,
                0,
            ),
            // The newest row went, too, so only an older one shows it.
            (
                "DELETE FROM t WHERE rowid IN (1,6); UPDATE t SET rowid=rowid-1",
                Continuity::Renumbered,
                0,
            ),
            ("UPDATE t SET id='other-'||id", Continuity::Unknown, 0),
            ("DELETE FROM t", Continuity::Unknown, 0),
        ] {
            for layout in [Layout::V1, Layout::V2] {
                let (_temp, path, conn) = store();
                let anchors: Vec<Anchor> = (1..=6)
                    .map(|rowid| {
                        let message_id = format!("m{rowid}");
                        insert(&conn, layout, &message_id, true);
                        Anchor { rowid, message_id }
                    })
                    .collect();
                conn.execute_batch(
                    &change
                        .replace("FROM t", &format!("FROM {}", layout.table()))
                        .replace("UPDATE t", &format!("UPDATE {}", layout.table())),
                )
                .unwrap();
                let clock = || Duration::ZERO;
                let read = read(
                    &path,
                    layout,
                    &ReadRequest {
                        read_rowid: 6,
                        anchors: &anchors,
                        rewind_sleeping_since_ms: None,
                        open: &[],
                        look: None,
                        limits: limits(100, usize::MAX, &clock),
                        check_store: true,
                    },
                );
                assert_eq!(
                    (read.continuity, read.start),
                    (continuity, start),
                    "{change}"
                );
            }
        }
    }

    #[test]
    fn a_row_becomes_a_call_an_open_call_or_evidence() {
        let call = |more: &str| {
            format!(
                r#"{{"role":"assistant","providerID":"p","modelID":"m","model":{{"providerID":"p","id":"m"}},"time":{{"created":7{more}"#
            )
        };
        let tokens = r#""tokens":{"input":1}}"#;
        let bodies = [
            ("completed", call(r#","completed":8},"#) + tokens),
            ("finished", call(r#"},"finish":"stop","#) + tokens),
            ("odd-finish", call(r#"},"finish":5,"#) + tokens),
            ("streaming", call("},") + tokens),
            ("no-tokens", call(r#","completed":8},"finish":"stop"}"#)),
            ("broken", "{broken".to_owned()),
            (
                "no-model",
                format!(r#"{{"role":"assistant","time":{{"created":7,"completed":8}},{tokens}"#),
            ),
        ];
        // OpenCode 2 never takes a finish for the end of a call.
        for (layout, calls, open) in [
            (
                Layout::V1,
                vec!["completed", "finished", "odd-finish"],
                vec![("streaming", true), ("no-tokens", false)],
            ),
            (
                Layout::V2,
                vec!["completed"],
                vec![
                    ("finished", true),
                    ("odd-finish", true),
                    ("streaming", true),
                ],
            ),
        ] {
            let (_temp, path, conn) = store();
            for (id, body) in &bodies {
                insert(&conn, layout, id, true);
                conn.execute(
                    &format!("UPDATE {} SET data=?2 WHERE id=?1", layout.table()),
                    params![id, body],
                )
                .unwrap();
            }
            // A time that is no whole number makes even a user's row evidence in
            // OpenCode 1, where only the data says whose row it is.
            insert(&conn, layout, "no-time", layout == Layout::V2);
            conn.execute(
                &format!(
                    "UPDATE {} SET time_updated='x' WHERE id='no-time'",
                    layout.table()
                ),
                [],
            )
            .unwrap();
            let clock = || Duration::ZERO;
            let first_row = [Anchor {
                rowid: 1,
                message_id: "completed".into(),
            }];
            let read_at = |now, open: &[(&str, i64)]| {
                StoreReader::open(&path, layout)
                    .unwrap()
                    .read(
                        &path,
                        &ReadRequest {
                            read_rowid: if open.is_empty() { 0 } else { 8 },
                            anchors: if open.is_empty() { &[] } else { &first_row },
                            rewind_sleeping_since_ms: None,
                            open,
                            look: None,
                            limits: limits(100, usize::MAX, &clock),
                            check_store: true,
                        },
                        now,
                        &STOP,
                        &|_| SessionPolicy::default(),
                    )
                    .unwrap()
                    .unwrap()
            };
            let read = read_at(10, &[]);
            assert_eq!(ids(&read.new), calls, "{layout:?}");
            let found: Vec<(&str, bool)> = read
                .new
                .open
                .iter()
                .map(|call| (call.message_id.as_str(), call.in_flight))
                .collect();
            assert_eq!(found, open, "{layout:?}");
            assert!(read
                .new
                .open
                .iter()
                .all(|call| call.started_at_ms == Some(7)));
            let evidence: Vec<&str> = read
                .new
                .set_aside
                .iter()
                .map(|record| record.id.as_str())
                .collect();
            assert_eq!(evidence, ["broken", "no-model", "no-time"], "{layout:?}");

            // After an hour without a write, only OpenCode 2 takes the tokens as
            // they are. A row from the future counts as quiet after a day.
            let later = read_at(2 + QUIET_WINDOW, &[("streaming", 10)]);
            assert_eq!(
                later.reopened.messages.len(),
                usize::from(layout == Layout::V2)
            );
            assert!(later.reopened.open.iter().all(|call| !call.in_flight));
            conn.execute(
                &format!("UPDATE {} SET time_updated=?1", layout.table()),
                [i64::MAX],
            )
            .unwrap();
            for (now, running) in [(9 + FUTURE_WAIT, 1), (10 + FUTURE_WAIT, 0)] {
                let read = read_at(now, &[("streaming", 10)]);
                let in_flight = read.reopened.open.iter().filter(|call| call.in_flight);
                assert_eq!(in_flight.count(), running, "{layout:?}");
            }
        }
    }

    /// A session that is not in the store has an entry without a time. One that
    /// was not looked up has no entry.
    #[test]
    fn a_read_brings_the_created_times_of_its_completed_calls_sessions() {
        let (_temp, path, conn) = store();
        conn.execute_batch(
            "CREATE TABLE session(id TEXT PRIMARY KEY,time_created INTEGER);
             ALTER TABLE session_v2 ADD COLUMN time_created INTEGER;
             INSERT INTO session VALUES ('both',700),('no-time',NULL),('unfinished',1),('no-calls',1);
             INSERT INTO session_v2 VALUES ('both',600),('second-only',800);",
        )
        .unwrap();
        for session in [
            "both",
            "second-only",
            "no-time",
            "deleted",
            "unfinished",
            "unasked",
        ] {
            insert(&conn, Layout::V1, session, true);
            let data = if session == "unfinished" {
                DATA.replace(r#","completed":2"#, "")
            } else {
                DATA.to_owned()
            };
            conn.execute(
                "UPDATE message SET session_id=id,data=?2 WHERE id=?1",
                params![session, data],
            )
            .unwrap();
        }
        let clock = || Duration::ZERO;
        let read = StoreReader::open(&path, Layout::V1)
            .unwrap()
            .read(
                &path,
                &ReadRequest {
                    read_rowid: 0,
                    anchors: &[],
                    rewind_sleeping_since_ms: None,
                    open: &[],
                    look: None,
                    limits: limits(100, usize::MAX, &clock),
                    check_store: false,
                },
                10,
                &STOP,
                &|session| SessionPolicy {
                    read_created: session != "unasked",
                    ..SessionPolicy::default()
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(read.new.messages.len(), 6);
        let expected: OpenCodeSessionsCreated = [
            ("both", Some(600)),
            ("second-only", Some(800)),
            ("no-time", None),
            ("deleted", None),
        ]
        .into_iter()
        .map(|(session, created)| (session.to_owned(), created))
        .collect();
        assert_eq!(read.sessions_created, expected);
    }

    #[test]
    fn a_v2_page_shares_one_indexed_session_read_for_folder_and_created_time() {
        let (_temp, path, conn) = store();
        conn.execute_batch(
            "ALTER TABLE session_v2 ADD COLUMN time_created INTEGER;
             INSERT INTO session_v2 VALUES ('s',1);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<500)
             INSERT INTO session_v2 SELECT 'unrelated-'||i,1 FROM n;",
        )
        .unwrap();
        for i in 0..64 {
            insert(&conn, Layout::V2, &format!("call-{i}"), true);
        }
        let clock = || Duration::ZERO;
        let read = |read_rowid, anchors| {
            StoreReader::open(&path, Layout::V2)
                .unwrap()
                .read(
                    &path,
                    &ReadRequest {
                        read_rowid,
                        anchors,
                        rewind_sleeping_since_ms: None,
                        open: &[],
                        look: None,
                        limits: limits(100, usize::MAX, &clock),
                        check_store: false,
                    },
                    10,
                    &STOP,
                    &|_| SessionPolicy {
                        read_created: true,
                        ..SessionPolicy::default()
                    },
                )
                .unwrap()
                .unwrap()
        };
        let without_directory = read(0, &[]);
        let idle = read(without_directory.read_rowid, &without_directory.last_rows);
        assert_eq!(without_directory.new.messages.len(), 64);
        assert!(without_directory
            .new
            .messages
            .iter()
            .all(|message| message.project_root.is_none()));

        conn.execute_batch(
            "ALTER TABLE session_v2 ADD COLUMN directory TEXT;
             UPDATE session_v2 SET directory='/work' WHERE id='s';",
        )
        .unwrap();
        let with_directory = read(0, &[]);
        assert_eq!(with_directory.new.messages.len(), 64);
        assert!(with_directory
            .new
            .messages
            .iter()
            .all(|message| message.project_root.as_deref() == Some("/work")));
        assert_eq!(with_directory.sessions_created["s"], Some(1));
        assert_eq!(
            with_directory.cost.fullscan_steps,
            without_directory.cost.fullscan_steps
        );
        // Returning another column takes a few instructions, not another seek.
        assert!(with_directory.cost.vm_steps <= without_directory.cost.vm_steps + 8);
        assert_eq!(
            read(with_directory.read_rowid, &with_directory.last_rows).cost,
            idle.cost
        );
    }

    /// The four queries of a read each go straight to their rows.
    #[test]
    fn no_query_of_a_read_walks_the_table() {
        let (_temp, _path, conn) = store();
        for (sql, expected) in [
            (
                V1_NEW_ROWS.as_str(),
                "SEARCH message USING INTEGER PRIMARY KEY (rowid>? AND rowid<?)",
            ),
            (
                V2_NEW_ROWS,
                "SEARCH session_message USING INTEGER PRIMARY KEY (rowid>? AND rowid<?)",
            ),
            (
                V1_CALL.as_str(),
                "SEARCH message USING INDEX sqlite_autoindex_message_1 (id=?)",
            ),
            (
                V2_CALL,
                "SEARCH session_message USING INDEX sqlite_autoindex_session_message_1 (id=?)",
            ),
        ] {
            let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let given = vec![1; statement.parameter_count()];
            let plan = statement
                .query_map(rusqlite::params_from_iter(given), |row| {
                    row.get::<_, String>(3)
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(plan, [expected], "{sql}");
        }
    }

    #[test]
    fn opencode_2_upgrade_finds_the_floor_in_a_covering_time_range() {
        let (_temp, _path, conn) = store();
        let index = "session_message_time_created_idx";
        conn.execute_batch(
            "CREATE INDEX session_message_time_created_idx ON session_message(time_created)",
        )
        .unwrap();
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {}", sleeping_floor_sql(index)))
            .unwrap()
            .query_map([10], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            plan,
            ["SEARCH session_message USING COVERING INDEX session_message_time_created_idx (time_created>?)"]
        );
    }

    #[test]
    fn opencode_2_upgrade_respects_the_floor_and_anchor_and_includes_future_rows() {
        let (_temp, path, conn) = store();
        for id in ["one", "two", "future", "recent", "five", "mark"] {
            insert(&conn, Layout::V2, id, false);
        }
        conn.execute_batch(
            "UPDATE session_message SET time_created=100 WHERE id='future';
             UPDATE session_message SET time_created=9 WHERE id='recent';
             CREATE INDEX session_message_time_created_idx ON session_message(time_created);",
        )
        .unwrap();
        let anchors = [Anchor {
            rowid: 6,
            message_id: "mark".into(),
        }];
        let read_from = |read_rowid, since| {
            read(
                &path,
                Layout::V2,
                &ReadRequest {
                    read_rowid,
                    anchors: &anchors,
                    rewind_sleeping_since_ms: Some(since),
                    open: &[],
                    look: None,
                    limits: limits(1, usize::MAX, &|| Duration::ZERO),
                    check_store: true,
                },
            )
        };

        // The lowest rowid can have a later time than the next one.
        let page = read_from(6, 9);
        assert_eq!((page.start, page.read_rowid), (2, 3));
        assert_eq!(read_from(6, 10).start, 2);
        assert_eq!(read_from(6, 101).start, 6);
        assert_eq!(read_from(1, 9).start, 1);

        conn.execute_batch(
            "DROP INDEX session_message_time_created_idx;
             CREATE INDEX session_message_time_created_idx ON session_message(time_created)
                 WHERE time_created>100;
             CREATE INDEX session_and_time ON session_message(session_id,time_created);",
        )
        .unwrap();
        assert_eq!(read_from(6, 9).start, 0);

        conn.execute_batch(
            r#"CREATE INDEX "by""time" ON session_message(time_created DESC);
               UPDATE session_message SET rowid=7 WHERE id='mark';"#,
        )
        .unwrap();
        let page = read_from(6, 9);
        assert_eq!((page.continuity, page.start), (Continuity::Renumbered, 0));
        conn.execute_batch("UPDATE session_message SET rowid=6 WHERE id='mark'")
            .unwrap();
        assert_eq!(read_from(6, 9).start, 2);
    }
}
