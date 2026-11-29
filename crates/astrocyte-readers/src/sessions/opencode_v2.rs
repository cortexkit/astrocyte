//! Read-only OpenCode 2 `session_message` usage. The `session_v2` marker is
//! required because OpenCode 1 also created a `session_message` table.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;

use super::opencode::{OpenCodeCursor, OpenCodeMessage, OpenCodeReadError, OpenCodeScanCost};
use super::opencode_schema::{
    counted_query_row, in_read_snapshot, readonly_uri, sqlite_error, with_read_snapshot,
    OpenCodeOpenRow, OpenCodeSetAside, OpenCodeTailRequest,
};
use crate::TokenBreakdown;

/// One quiet hour bounds streaming latency without dropping billed calls whose
/// process died before settlement. Recent incomplete token snapshots are not final.
pub const QUIET_WINDOW: i64 = 60 * 60 * 1_000;

// Unindexed predicates must only inspect a bounded window of the rowid tree.
const SWEEP_ROWID_WINDOW: i64 = 8_192;

/// Per-session finality and copied-history boundary for a shared store.
#[derive(Clone, Copy, Default)]
pub struct SessionPolicy {
    pub settled: bool,
    pub imported_through_seq: Option<u64>,
}

#[derive(Debug, Default)]
pub struct Page {
    pub messages: Vec<OpenCodeMessage>,
    pub set_aside: Vec<OpenCodeSetAside>,
    pub open_rows: Vec<OpenCodeOpenRow>,
    pub skipped_legacy: usize,
    pub skipped_imported: usize,
    pub lineage: String,
    pub consumed: i64,
    pub high_water: i64,
    pub front_id: Option<String>,
    pub max_rowid: i64,
    pub start_rowid: i64,
    pub through_rowid: i64,
    pub cost: OpenCodeScanCost,
    /// Work spent scanning assistant rows below the timestamp cursor.
    pub below_cursor_cost: OpenCodeScanCost,
    pub open_row_floor: Option<i64>,
    pub continuation: Option<FullProgress>,
}

/// In-memory position within a full sweep. The ledger stores the inclusive
/// timestamp and open-row floor, not the position within a key list.
#[derive(Debug, Clone)]
pub struct FullProgress {
    lineage: String,
    lower: i64,
    floor: Option<i64>,
    oldest_open: Option<i64>,
    position: FullPosition,
    scan_max: i64,
    key_chunks: Option<Arc<KeyChunk>>,
    /// Key windows can come from different snapshots. Keep the original
    /// timestamp until catch-up has compared all of them.
    paged_key_list: bool,
    keys: Arc<Vec<FullKey>>,
    high_water: i64,
    replay_from: Option<i64>,
    /// Listed update time of the earliest key whose point lookup found no row,
    /// because the row moved or was deleted after the key list was taken.
    missed_from: Option<i64>,
    observed_high_water: i64,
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
    Malformed(Option<i64>),
    OldAssistant(Option<i64>),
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
    updated: i64,
    rowid: i64,
    assistant: bool,
}

pub struct FullPageRequest<'a> {
    pub cursor: Option<&'a OpenCodeCursor>,
    pub open_row_floor: Option<i64>,
    pub progress: Option<&'a FullProgress>,
    pub limit: usize,
}

#[derive(Deserialize)]
struct Message {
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
    created: Option<f64>,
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
            progress: None,
            limit,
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
    let limit = i64::try_from(request.limit)
        .map_err(|_| "OpenCode 2 page limit exceeds SQLite integer range".to_string())?;
    if limit == 0 {
        return Err("OpenCode 2 page limit is zero".to_string().into());
    }
    with_read_snapshot(path, stop, |connection| {
        let Some(mut page) = begin_page(connection, stop, true)? else {
            return Ok(None);
        };
        let represented = request
            .cursor
            .filter(|cursor| cursor.lineage == page.lineage);
        let legacy = table_exists(connection, &mut page.cost, "message")
            .map_err(|e| sqlite_error(stop, "detect OpenCode 1 table", e))?;
        let sweep = FullSweep {
            connection,
            legacy,
            now_ms,
            stop,
            sessions,
        };
        let continued = request.progress.filter(|p| p.lineage == page.lineage);
        let progress = if let Some(previous) = continued {
            previous.clone()
        } else {
            let lower = represented.map_or(0, |cursor| cursor.ordinal);
            FullProgress {
                lineage: page.lineage.clone(),
                lower,
                floor: represented.and(request.open_row_floor),
                oldest_open: None,
                position: FullPosition::ListCurrent(None),
                scan_max: page.max_rowid,
                key_chunks: None,
                paged_key_list: false,
                keys: Arc::new(Vec::new()),
                high_water: lower,
                observed_high_water: lower,
                replay_from: None,
                missed_from: None,
            }
        };
        page.consumed = progress.resume_at();
        page.high_water = progress.observed_high_water;
        sweep.read(&mut page, progress, continued.is_some(), limit)?;
        Ok(Some(page))
    })
}

struct FullSweep<'a> {
    connection: &'a Connection,
    legacy: bool,
    now_ms: i64,
    stop: &'a AtomicBool,
    sessions: &'a dyn Fn(&str) -> SessionPolicy,
}

impl FullSweep<'_> {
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
        Ok(first.map(|first| (first, first.saturating_add(SWEEP_ROWID_WINDOW - 1).min(max))))
    }

    fn list_keys(
        &self,
        page: &mut Page,
        progress: &mut FullProgress,
        after: Option<i64>,
        replay_max: Option<i64>,
    ) -> Result<bool, OpenCodeReadError> {
        let max = replay_max.unwrap_or(progress.scan_max);
        let window = self.rowid_window(&mut page.cost, after, None, max)?;
        let (keys, high_water) = if let Some((start, end)) = window {
            self.keys_in_window(&mut page.cost, progress, start, end, replay_max.is_some())?
        } else {
            (Vec::new(), progress.lower)
        };
        progress.observed_high_water = progress.observed_high_water.max(high_water);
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
            if let Some(first) = keys.first() {
                progress.replay_from = Some(progress.resume_at().min(first.updated));
            }
            progress.missed_from = None;
            FullPosition::CatchUp(0)
        } else {
            progress.high_water = progress.observed_high_water;
            FullPosition::Malformed(None)
        };
        progress.keys = Arc::new(keys);
        Ok(true)
    }

    fn keys_in_window(
        &self,
        cost: &mut OpenCodeScanCost,
        progress: &FullProgress,
        start: i64,
        end: i64,
        replaying: bool,
    ) -> Result<(Vec<FullKey>, i64), OpenCodeReadError> {
        let mut statement = self
            .connection
            .prepare(
                "SELECT time_updated,rowid,CASE WHEN type='assistant' THEN 1 ELSE 0 END
                 FROM session_message WHERE rowid BETWEEN ?1 AND ?2
                   AND typeof(time_updated)='integer' AND time_updated>=?3",
            )
            .map_err(|e| sqlite_error(self.stop, "prepare OpenCode 2 sweep keys", e))?;
        let mut rows = statement
            .query(params![start, end, progress.lower])
            .map_err(|e| sqlite_error(self.stop, "query OpenCode 2 sweep keys", e))?;
        let mut keys = Vec::new();
        let mut high_water = progress.lower;
        while let Some(row) = rows
            .next()
            .map_err(|e| sqlite_error(self.stop, "step OpenCode 2 sweep keys", e))?
        {
            let key = (|| -> rusqlite::Result<_> {
                Ok(FullKey {
                    updated: row.get(0)?,
                    rowid: row.get(1)?,
                    assistant: row.get(2)?,
                })
            })()
            .map_err(|e| sqlite_error(self.stop, "read OpenCode 2 sweep key", e))?;
            high_water = high_water.max(key.updated);
            if !replaying
                || (key.updated <= progress.high_water
                    && key.assistant
                    && progress.keys.binary_search(&key).is_err())
            {
                keys.push(key);
            }
        }
        drop(rows);
        cost.add_statement(&statement);
        Ok((keys, high_water))
    }

    fn read(
        &self,
        page: &mut Page,
        mut progress: FullProgress,
        continued: bool,
        mut remaining: i64,
    ) -> Result<(), OpenCodeReadError> {
        if let FullPosition::ListCurrent(after) = progress.position {
            self.list_keys(page, &mut progress, after, None)?;
        }
        if let FullPosition::Malformed(after) = progress.position {
            progress.position = self
                .read_older_window(page, &progress, after, true, &mut remaining)?
                .map_or(FullPosition::OldAssistant(None), |end| {
                    FullPosition::Malformed(Some(end))
                });
        }
        if let FullPosition::OldAssistant(after) = progress.position {
            if remaining > 0 {
                progress.position = self
                    .read_older_window(page, &progress, after, false, &mut remaining)?
                    .map_or(FullPosition::Current(0), |end| {
                        FullPosition::OldAssistant(Some(end))
                    });
            }
        }
        let done = self.read_current(page, &mut progress, continued, remaining)?;
        progress.oldest_open = progress
            .oldest_open
            .into_iter()
            .chain(page.open_rows.iter().map(|row| row.rowid))
            .min();
        // A restart must replay the unfinished older scan from the original
        // floor, including when it was missing and all older rows are eligible.
        page.open_row_floor = if matches!(
            progress.position,
            FullPosition::Current(_) | FullPosition::ListCatchUp { .. } | FullPosition::CatchUp(_)
        ) {
            Some(progress.oldest_open.unwrap_or(progress.scan_max))
        } else {
            progress.floor
        };
        if done {
            // An inclusive cursor at the last key would still replay it, but
            // reporting the high water as consumed would hide the pending work.
            page.consumed = progress.missed_from.map_or(progress.high_water, |missed| {
                missed.min(progress.high_water.saturating_sub(1))
            });
        } else {
            page.continuation = Some(progress);
        }
        Ok(())
    }

    fn read_older_window(
        &self,
        page: &mut Page,
        progress: &FullProgress,
        after: Option<i64>,
        malformed: bool,
        remaining: &mut i64,
    ) -> Result<Option<i64>, OpenCodeReadError> {
        let mut cost = OpenCodeScanCost::default();
        let floor = if malformed { None } else { progress.floor };
        let window = self.rowid_window(&mut cost, after, floor, progress.scan_max)?;
        let mut resume = None;
        if let Some((start, end)) = window {
            // Without a saved floor, replay completed rows too: a call may
            // have finished while the reader was down. The ledger skips calls
            // it already recorded, so replay need not distinguish those here.
            let sql = if malformed {
                "SELECT rowid,id,session_id,time_updated,data,seq FROM session_message
                 WHERE rowid BETWEEN ?1 AND ?2 AND typeof(time_updated)!='integer'
                 ORDER BY rowid LIMIT ?3"
            } else {
                "SELECT rowid,id,session_id,time_updated,data,seq FROM session_message
                 WHERE rowid BETWEEN ?1 AND ?2 AND type='assistant'
                   AND typeof(time_updated)='integer' AND time_updated<?4
                 ORDER BY rowid LIMIT ?3"
            };
            let mut statement = self
                .connection
                .prepare(sql)
                .map_err(|e| sqlite_error(self.stop, "prepare OpenCode 2 full batch", e))?;
            let bindings = [start, end, *remaining, progress.lower];
            let count = statement.parameter_count();
            let mut rows = statement
                .query(rusqlite::params_from_iter(bindings.into_iter().take(count)))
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
        if !malformed {
            page.below_cursor_cost.add_assign_saturating(&cost);
        }
        page.cost.add_assign_saturating(&cost);
        Ok(resume)
    }

    fn read_current(
        &self,
        page: &mut Page,
        progress: &mut FullProgress,
        continued: bool,
        remaining: i64,
    ) -> Result<bool, OpenCodeReadError> {
        let mut remaining =
            usize::try_from(remaining).expect("remaining is bounded by the page limit");
        loop {
            let (offset, replaying) = match progress.position {
                FullPosition::Current(offset) => (offset, false),
                FullPosition::CatchUp(offset) => (offset, true),
                FullPosition::ListCatchUp { after, max } => {
                    if self.list_keys(page, progress, after, Some(max))? {
                        page.consumed = progress.resume_at();
                        continue;
                    }
                    return Ok(false);
                }
                _ => return Ok(false),
            };
            let end = offset.saturating_add(remaining).min(progress.keys.len());
            let keys = &progress.keys[offset..end];
            if let Some(missed) = self.read_keys(page, keys)? {
                progress.missed_from = Some(progress.missed_from.map_or(missed, |m| m.min(missed)));
            }
            remaining -= keys.len();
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
                    if let Some(last) = keys.last() {
                        progress.replay_from.get_or_insert(last.updated);
                    }
                }
                page.consumed = progress.resume_at();
                return Ok(false);
            }
            if replaying || !continued {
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

    /// Read the listed assistant rows that still have their listed update time.
    /// Returns the earliest listed update time among keys that found no row.
    fn read_keys(
        &self,
        page: &mut Page,
        keys: &[FullKey],
    ) -> Result<Option<i64>, OpenCodeReadError> {
        let mut missed = None;
        if !keys.iter().any(|key| key.assistant) {
            return Ok(missed);
        }
        let mut statement = self
            .connection
            .prepare(
                "SELECT rowid,id,session_id,time_updated,data,seq FROM session_message
             WHERE rowid=?1 AND time_updated=?2 AND type='assistant'",
            )
            .map_err(|e| sqlite_error(self.stop, "prepare OpenCode 2 current row", e))?;
        for key in keys.iter().filter(|key| key.assistant) {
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
                missed.get_or_insert(key.updated);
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

/// Whether the store at `path` has OpenCode 1's `message` table. An OpenCode 2
/// store need not have one, and the OpenCode 1 reader fails on a store
/// without it. Opened read-only like every other read here.
pub fn has_v1_message_table(path: &Path, stop: &AtomicBool) -> Result<bool, OpenCodeReadError> {
    with_read_snapshot(path, stop, |connection| {
        table_exists(connection, &mut OpenCodeScanCost::default(), "message")
            .map_err(|e| sqlite_error(stop, "detect OpenCode 1 table", e))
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
        read_tail_snapshot(connection, request, now_ms, stop, true, &|_| {
            SessionPolicy::default()
        })
    })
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
        self.read_with_sessions(path, request, now_ms, stop, check_marker, &|session| {
            SessionPolicy {
                settled: settled(session),
                ..SessionPolicy::default()
            }
        })
    }

    /// Read a tail with the same copied-history and finality rules as a full page.
    pub fn read_with_sessions(
        &self,
        path: &Path,
        request: &OpenCodeTailRequest<'_>,
        now_ms: i64,
        stop: &AtomicBool,
        check_marker: bool,
        sessions: &dyn Fn(&str) -> SessionPolicy,
    ) -> Result<Option<Page>, OpenCodeReadError> {
        in_read_snapshot(&self.connection, path, stop, |connection| {
            read_tail_snapshot(connection, request, now_ms, stop, check_marker, sessions)
        })
    }
}

fn read_tail_snapshot(
    connection: &Connection,
    request: &OpenCodeTailRequest<'_>,
    now_ms: i64,
    stop: &AtomicBool,
    check_marker: bool,
    sessions: &dyn Fn(&str) -> SessionPolicy,
) -> Result<Option<Page>, OpenCodeReadError> {
    let Some(mut page) = begin_page(connection, stop, check_marker)? else {
        return Ok(None);
    };
    page.start_rowid = request
        .after_rowid
        .unwrap_or_else(|| page.max_rowid.saturating_sub(request.seed_rows).max(0));
    page.through_rowid = page.start_rowid.max(page.max_rowid);
    let limit = i64::try_from(request.limit)
        .map_err(|_| "OpenCode 2 tail limit out of range".to_string())?;
    if limit == 0 {
        return Err("OpenCode 2 tail limit is zero".to_string().into());
    }
    let legacy = table_exists(connection, &mut page.cost, "message")
        .map_err(|e| sqlite_error(stop, "detect OpenCode 1 table", e))?;
    // Range over all types so a run of user rows also advances the tail.
    let mut statement = crate::read_io::prepare_cached(
        connection,
        "SELECT rowid,id,session_id,time_updated,data,seq,type FROM session_message
             WHERE rowid>?1 AND rowid<=?2 ORDER BY rowid LIMIT ?3",
    )
    .map_err(|e| sqlite_error(stop, "prepare OpenCode 2 tail", e))?;
    let mut rows = statement
        .query(params![page.start_rowid, page.max_rowid, limit])
        .map_err(|e| sqlite_error(stop, "query OpenCode 2 tail", e))?;
    let mut returned = 0;
    while let Some(row) = rows
        .next()
        .map_err(|e| sqlite_error(stop, "step OpenCode 2 tail", e))?
    {
        returned += 1;
        if returned == request.limit {
            page.through_rowid = row
                .get(0)
                .map_err(|e| sqlite_error(stop, "read OpenCode 2 rowid", e))?;
        }
        if row
            .get::<_, String>(6)
            .map_err(|e| sqlite_error(stop, "read OpenCode 2 type", e))?
            == "assistant"
        {
            take_row(connection, row, legacy, now_ms, stop, &mut page, sessions)?;
        }
    }
    drop(rows);
    page.cost.add_statement(&statement);
    if request
        .open_rowids
        .iter()
        .any(|&rowid| rowid <= page.start_rowid)
    {
        let mut lookup = crate::read_io::prepare_cached(connection,
            "SELECT rowid,id,session_id,time_updated,data,seq FROM session_message WHERE rowid=?1 AND type='assistant'",
        ).map_err(|e| sqlite_error(stop, "prepare OpenCode 2 pending lookup", e))?;
        let start = page.start_rowid;
        for rowid in request.open_rowids.iter().filter(|&&id| id <= start) {
            let mut rows = lookup
                .query([rowid])
                .map_err(|e| sqlite_error(stop, "query OpenCode 2 pending row", e))?;
            if let Some(row) = rows
                .next()
                .map_err(|e| sqlite_error(stop, "step OpenCode 2 pending row", e))?
            {
                take_row(connection, row, legacy, now_ms, stop, &mut page, sessions)?;
            }
        }
        page.cost.add_statement(&lookup);
    }
    Ok(Some(page))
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
        let updated_at_ms = row.get(3).map_err(|e| format!("read update time: {e}"))?;
        let session_id: String = row.get(2).map_err(|e| format!("read session: {e}"))?;
        let policy = sessions(&session_id);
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
        let completed_at_ms = message
            .time
            .as_ref()
            .and_then(|time| time.completed.as_ref())
            .and_then(serde_json::Value::as_i64)
            .filter(|time| *time >= 0);
        let completed = message
            .time
            .as_ref()
            .is_some_and(|time| time.completed.is_some());
        let quiet = now_ms.saturating_sub(updated_at_ms) >= QUIET_WINDOW;
        if !completed && !quiet && !policy.settled {
            page.open_rows.push(OpenCodeOpenRow {
                rowid,
                updated_at_ms,
            });
            return Ok(None);
        }
        let Some(tokens) = message.tokens else {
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
        let created = message
            .time
            .and_then(|time| time.created)
            .ok_or("usage lacks creation time")?;
        if !created.is_finite() || created < 0.0 || created > i64::MAX as f64 {
            return Err("usage creation time is out of range".into());
        }
        // The finite, nonnegative timestamp was checked against i64's range.
        #[allow(clippy::cast_possible_truncation)]
        let occurred_at_ms = created as i64;
        let model = message.model.ok_or("usage lacks provider/model")?;
        Ok(Some(OpenCodeMessage {
            id: id.clone(),
            session_id,
            updated_at_ms,
            occurred_at_ms,
            completed_at_ms,
            // V2 assistant data has no root. session_v2.directory/path may
            // move and may name a nested location, not the original worktree.
            project_root: None,
            provider_id: model.provider,
            model_id: model.id,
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
