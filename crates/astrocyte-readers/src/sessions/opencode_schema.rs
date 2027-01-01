// Copied from tokscale v4.17.0,
// crates/tokscale-core/src/sessions/opencode_schema.rs at
// dcf8d3656bbcecf05d112c6f35f9be328e4f66b7.
// tokscale is MIT licensed, Copyright (c) 2025 Junho Yeo.
// See ../../LICENSE-tokscale for the full upstream license text.
// ASTROCYTE DIVERGENCE: this is the OpenCode `message`-table subset only. The
// shared MiCode/Kilo variants, legacy JSON path, fingerprint merge cache, cost
// attribution, and session metadata joins are intentionally omitted.

//! SQLite driver for OpenCode's current `message` schema.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, LazyLock};
use std::time::Duration;

use rusqlite::types::ValueRef;
use rusqlite::{Connection, ErrorCode, OptionalExtension, Statement, StatementStatus};
use serde::Deserialize;

use super::opencode::OpenCodeMessage;
use super::opencode_rows::{OpenCall, RowContext, Rows};
use crate::TokenBreakdown;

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

/// SQL for a row that holds a call, or that can't be read and is kept as evidence.
/// CASE keeps the JSON functions away from a malformed value or a BLOB.
const HOLDS_CALL: &str = "(typeof(time_updated)!='integer'
     OR CASE WHEN typeof(data)!='text' OR NOT json_valid(data) THEN 1
             ELSE json_extract(data,'$.role')='assistant' END)";

/// The columns that [`take_row`] reads, then the size of the data. SQLite has to
/// read the data of every row to find the role, so all of it counts.
fn columns() -> String {
    format!(
        "SELECT rowid,id,session_id,time_updated,CASE WHEN {HOLDS_CALL} THEN data END,
             octet_length(data)
         FROM message"
    )
}

/// Every message after one rowid through another, in their order.
pub(super) static V1_NEW_ROWS: LazyLock<String> = LazyLock::new(|| {
    let columns = columns();
    format!("{columns} WHERE rowid>?1 AND rowid<=?2 ORDER BY rowid")
});

/// One message by its ID.
pub(super) static V1_CALL: LazyLock<String> = LazyLock::new(|| {
    let columns = columns();
    format!("{columns} WHERE id=?1")
});

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCodeSetAside {
    pub id: String,
    pub reason: String,
}

/// When sessions were created, by session id. `None` is the answer for a
/// session that is not in the store or has no stored time. A session without an
/// entry was not looked up.
pub type OpenCodeSessionsCreated = BTreeMap<String, Option<i64>>;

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
    /// The step's finish reason (`stop`, `tool-calls`, ...). Any value shows that
    /// the tokens are final. Only a text is kept, for cache diagnostics.
    finish: Option<serde_json::Value>,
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

    // A step of a statement can take long when its pages come from a slow disk,
    // and a stop flag checked between rows is not reached meanwhile. The watcher
    // thread therefore interrupts the statement itself. It keeps interrupting
    // while the flag is set,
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

/// Decode a row into a call, an open call or evidence. A value that can't be read
/// becomes evidence for that one message instead of failing the page.
pub(super) fn take_row(
    row: &rusqlite::Row<'_>,
    context: &RowContext<'_>,
    out: &mut Rows,
) -> Result<(), OpenCodeReadError> {
    // Decoding is Rust work, which the SQLite interrupt does not reach. The
    // caller commits nothing from a partial read.
    if context.stop.load(Ordering::Relaxed) {
        return Err(OpenCodeReadError::Stopped);
    }
    let failed = |what: &str, error: rusqlite::Error| {
        OpenCodeReadError::Failed(format!("read OpenCode {what}: {error}"))
    };
    if matches!(row.get_ref(4), Ok(ValueRef::Null)) {
        return Ok(());
    }
    let rowid: i64 = row.get(0).map_err(|error| failed("rowid", error))?;
    let id: String = row.get(1).map_err(|error| failed("message id", error))?;
    let session_id: String = row.get(2).map_err(|error| failed("session id", error))?;
    let decoded = (|| -> Result<_, String> {
        let updated_at_ms: i64 = row
            .get(3)
            .map_err(|error| format!("read OpenCode update time: {error}"))?;
        let mut bytes = row
            .get::<_, String>(4)
            .map_err(|error| format!("read OpenCode data: {error}"))?
            .into_bytes();
        let stored: StoredMessage = simd_json::from_slice(&mut bytes)
            .map_err(|error| format!("decode OpenCode data: {error}"))?;
        Ok((updated_at_ms, stored))
    })();
    let (updated_at_ms, stored) = match decoded {
        Ok(decoded) => decoded,
        Err(reason) => {
            out.set_aside.push(OpenCodeSetAside { id, reason });
            return Ok(());
        }
    };
    let time = stored.time.as_ref();
    // `time.completed` is set by the last write of a turn. `finish` is written
    // together with the step's final `tokens`: in OpenCode v1.18.30,
    // packages/opencode/src/session/processor.ts, the `finish-step` handler
    // (L457-470) sets both in one update, and `cleanup()` (L609-610) later adds
    // only `time.completed`. Each assistant message holds one model step:
    // prompt.ts creates a new message per loop iteration. So `finish` keeps the
    // tokens of a message whose process died in between. While a turn streams, the
    // row has all-zero tokens; if they were recorded, the final ones would
    // contradict them. Re-check the cited lines when upgrading OpenCode.
    let ended = stored.finish.is_some() || time.is_some_and(|time| time.completed.is_some());
    let Some(tokens) = stored.tokens.as_ref().filter(|_| ended) else {
        out.open.push(OpenCall {
            message_id: id,
            rowid,
            updated_at_ms,
            started_at_ms: time.and_then(|time| time.created).and_then(start_ms),
            in_flight: !ended && !context.quiet(updated_at_ms),
        });
        return Ok(());
    };
    let breakdown = token_breakdown(tokens);
    match map_stored(
        rowid,
        id.clone(),
        session_id,
        updated_at_ms,
        stored,
        breakdown,
    ) {
        Some(message) => out.messages.push(message),
        None => out.set_aside.push(OpenCodeSetAside {
            id,
            reason: "OpenCode usage lacks a usable time, provider or model".into(),
        }),
    }
    Ok(())
}

/// A creation time as whole milliseconds, if it is one that can be stored.
fn start_ms(created: f64) -> Option<i64> {
    if !created.is_finite() || created < 0.0 || created > i64::MAX as f64 {
        return None;
    }
    // A cast from a float to an integer takes the nearest value in range, and
    // the check above leaves only 2^63 itself outside.
    #[allow(clippy::cast_possible_truncation)]
    let created = created as i64;
    Some(created)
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

fn map_stored(
    rowid: i64,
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
    let occurred_at_ms = start_ms(time.created?)?;

    Some(OpenCodeMessage {
        rowid,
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
        claude_agent_sessions: Vec::new(),
        // ASTROCYTE DIVERGENCE: retain the exact producer label, including
        // U+200B prefixes. Normalizing visually identical labels at ingest
        // destroys evidence that OpenCode declared distinct work classes.
        agent: stored.agent,
        finish: stored
            .finish
            .as_ref()
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        // OpenCode reports output and reasoning as separate buckets. Subtracting
        // reasoning would corrupt turns where reasoning exceeds output.
        tokens: Some(tokens),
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

/// Enrich a page's calls from the same snapshot, with at most one lookup by
/// primary key per session in each table. V1 calls keep their own roots.
pub(super) fn read_session_details<'a>(
    context: &RowContext<'_>,
    messages: impl IntoIterator<Item = &'a mut OpenCodeMessage>,
    read_directory: bool,
    cost: &mut OpenCodeScanCost,
) -> Result<OpenCodeSessionsCreated, OpenCodeReadError> {
    let mut sessions = BTreeMap::<_, (bool, Vec<_>)>::new();
    for message in messages {
        let read_created = message.completed_at_ms.is_some()
            && (context.sessions)(&message.session_id).read_created;
        if read_directory || read_created {
            let (wants_created, calls) = sessions.entry(message.session_id.clone()).or_default();
            *wants_created |= read_created;
            if read_directory {
                calls.push(message);
            }
        }
    }
    let mut created = OpenCodeSessionsCreated::new();
    if sessions.is_empty() {
        return Ok(created);
    }
    let connection = context.connection;
    let stop = context.stop;
    let has_directory = read_directory
        && connection
            .column_exists(None, "session_v2", "directory")
            .map_err(|error| sqlite_error(stop, "find OpenCode 2 session directory", error))?;
    let mut time_tables = if sessions.values().any(|(read_created, _)| *read_created) {
        session_time_tables(connection)
    } else {
        Ok(Vec::new())
    }
    .map_err(|error| sqlite_error(stop, "find OpenCode session tables", error))?;
    let read_v2_time_with_directory = has_directory && time_tables.contains(&"session_v2");
    if read_v2_time_with_directory {
        time_tables.retain(|table| *table != "session_v2");
    }
    for (session, (read_created, calls)) in sessions {
        if stop.load(Ordering::Relaxed) {
            return Err(OpenCodeReadError::Stopped);
        }
        let mut v2_time = None;
        if has_directory {
            let (directory, time) = read_v2_session(
                connection,
                cost,
                &session,
                read_created && read_v2_time_with_directory,
            )
            .map_err(|error| sqlite_error(stop, "read OpenCode 2 session details", error))?;
            v2_time = time;
            if let Some(directory) = directory {
                for call in calls {
                    call.project_root = Some(directory.clone());
                }
            }
        }
        if !read_created {
            continue;
        }
        let time =
            session_created_ms(connection, &time_tables, cost, &session).map_err(|error| {
                sqlite_error(stop, "read an OpenCode session's created time", error)
            })?;
        created.insert(session, time.into_iter().chain(v2_time).min());
    }
    Ok(created)
}

fn read_v2_session(
    connection: &Connection,
    cost: &mut OpenCodeScanCost,
    session: &str,
    read_created: bool,
) -> rusqlite::Result<(Option<String>, Option<i64>)> {
    let sql = if read_created {
        "SELECT directory, CASE WHEN typeof(time_created)='integer' THEN time_created END
         FROM session_v2 WHERE id=?1"
    } else {
        "SELECT directory, NULL FROM session_v2 WHERE id=?1"
    };
    counted_query_row(connection, cost, sql, [session], |row| {
        let directory = row
            .get_ref(0)?
            .as_str()
            .ok()
            .filter(|directory| super::opencode_v2::absolute_directory(directory))
            .map(str::to_owned);
        Ok((directory, row.get(1)?))
    })
    .optional()
    .map(Option::unwrap_or_default)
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

pub(super) fn table_exists(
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

pub(super) fn readonly_uri(path: &Path) -> Result<String, String> {
    let raw = path
        .to_str()
        .ok_or_else(|| format!("OpenCode database path is not UTF-8: {}", path.display()))?;
    Ok(crate::sqlite_uri::sqlite_readonly_uri(raw))
}

#[cfg(test)]
mod tests {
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
