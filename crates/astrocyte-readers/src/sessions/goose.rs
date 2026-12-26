// Copied from tokscale v4.17.0 (tag commit
// dcf8d3656bbcecf05d112c6f35f9be328e4f66b7),
// crates/tokscale-core/src/sessions/goose.rs.
// tokscale is MIT licensed, Copyright (c) 2025 Junho Yeo.
// See ../../LICENSE-tokscale for the full upstream license text.
//
// ASTROCYTE DIVERGENCE (whole file): upstream turns each Goose session row
// into one `UnifiedMessage` for reporting. This copy reads the rows of
// `usage_ledger`, one per model request, and from the session row only what
// those don't hold. It keeps upstream's `accumulated_*` columns, the
// `model_name` lookup in `model_config_json` and the `created_at` parse, and
// adds: a read-only snapshot opened with `mode=ro` and `query_only`, counters
// read strictly from their SQLite type (absent stays absent, a non-integer or
// negative value is counted, never zeroed), the cache-read and cache-write
// columns upstream does not read, the session's working directory and last
// update time. Dropped: the fallback from an absent accumulated counter to
// the last call's counter (one call's usage is not the session's), the
// reasoning "inferred" from `total - input - output` (a guess, and the
// measured total has no such gap), the skip of all-zero sessions (a
// reported zero is a measurement), the date-only `created_at` form (midnight
// would be an invented time), and provider inference from the model name.

//! Goose session reader.
//!
//! Reads Goose's SQLite store
//! (`$XDG_DATA_HOME/goose/sessions/sessions.db`, else
//! `~/.local/share/goose/sessions/sessions.db`), which Goose owns: the store
//! is opened read-only and never written, indexed or migrated.
//!
//! Since schema version 15 (Goose 1.45) Goose adds one row to `usage_ledger`
//! for each model request, in the transaction that adds the same counters to
//! `accumulated_*_tokens` of the chat's `sessions` row. A [`GooseRequest`] is
//! one such row. Rows are never changed, and only deleted with their chat.
//!
//! A [`GooseSession`] is a chat's accumulated usage WITHOUT ITS REQUESTS: what
//! Goose spent before it kept a row per request. In a store without
//! `usage_ledger` that is the whole chat. Such a total grows while the chat is
//! live or resumed, so the caller must decide when it is settled enough to
//! record.
//!
//! When Goose continues a chat from before the ledger, it first adds a row
//! with `cost_source='carried_forward'` that holds the chat's total so far.
//! That row is no request. Its amount is part of the [`GooseSession`].
//!
//! Token convention: in a request, `input_tokens` is the whole input and the
//! cache counters are parts of it, for every provider. The accumulated
//! counters are sums of the same values, but when their mapping was written
//! only one measured session existed (2026-09-24), which did not show where
//! the cache belongs. So beside a non-zero cache read or cache write the
//! `input` role of a chat's total is underivable. It stays that way because
//! totals recorded under that mapping are delivered again and must not differ.
//! No reasoning count exists; `output` is stored as reported.

use super::normalize_workspace_key;
use super::roles::DerivedRole;
use rusqlite::types::Value;
use rusqlite::{Connection, OptionalExtension, Row, Statement};
use serde::Deserialize;
use std::collections::HashSet;
use std::path::Path;

/// The `model_config_json` field this reader uses.
#[derive(Debug, Deserialize)]
struct GooseModelConfig {
    model_name: Option<String>,
}

/// `model_name` from `model_config_json`, or `None` when the column is
/// absent, not that JSON, or names no model. Never guessed from messages.
fn parse_model_config(json: Option<&str>) -> Option<String> {
    let config: GooseModelConfig = serde_json::from_str(json?).ok()?;
    let name = config.model_name?.trim().to_string();
    (!name.is_empty()).then_some(name)
}

/// A Goose timestamp column: RFC 3339, or SQLite's `CURRENT_TIMESTAMP`
/// form `YYYY-MM-DD HH:MM:SS` in UTC. `None` for anything else.
fn parse_timestamp_ms(text: Option<&str>) -> Option<i64> {
    let text = text?;
    if let Ok(timestamp) = chrono::DateTime::parse_from_rfc3339(text) {
        return Some(timestamp.timestamp_millis());
    }
    chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S")
        .ok()
        .map(|timestamp| timestamp.and_utc().timestamp_millis())
}

/// Token usage in disjoint roles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GooseUsage {
    pub input: DerivedRole,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
    pub output: Option<u64>,
}

impl GooseUsage {
    /// Goose counts the cache parts inside `input_tokens`. A provider that
    /// doesn't report one leaves it NULL, and then nothing is taken out for it.
    fn of_request(counters: Counters) -> Self {
        let cached = counters.cache_read.unwrap_or(0) + counters.cache_write.unwrap_or(0);
        Self {
            input: DerivedRole::difference(counters.input, Some(cached)),
            cache_read: counters.cache_read,
            cache_write: counters.cache_write,
            output: counters.output,
        }
    }

    /// The input of a total is underivable beside a non-zero cache counter
    /// (see the token convention above).
    fn of_total(counters: Counters) -> Self {
        let cached = [counters.cache_read, counters.cache_write]
            .into_iter()
            .flatten()
            .any(|count| count > 0);
        Self {
            input: DerivedRole::verbatim(counters.input).unless(cached),
            cache_read: counters.cache_read,
            cache_write: counters.cache_write,
            output: counters.output,
        }
    }

    /// Every counter is zero or absent.
    pub fn is_empty(&self) -> bool {
        matches!(self.input, DerivedRole::Absent | DerivedRole::Measured(0))
            && [self.cache_read, self.cache_write, self.output]
                .into_iter()
                .flatten()
                .all(|count| count == 0)
    }
}

/// One model request: a row of `usage_ledger`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GooseRequest {
    /// `usage_ledger.id`. Goose never reuses one within a database file.
    pub id: i64,
    pub session_id: String,
    /// `created_timestamp`, in seconds: when the request's usage was known.
    pub created_at_s: i64,
    pub created_at_ms: i64,
    /// The chat's `working_dir`, normalized.
    pub project_root: Option<String>,
    /// The chat's `provider_name`: the present one, because the row holds none.
    pub provider: Option<String>,
    /// The row's `model`.
    pub model: Option<String>,
    pub usage: GooseUsage,
}

/// A row of `usage_ledger` that can't be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GooseUnreadableRequest {
    pub id: i64,
    pub provider: Option<String>,
    pub reason: String,
}

/// One chat's accumulated usage without its requests. Not one call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GooseSession {
    /// `sessions.id` (for example `20260711_1`).
    pub session_id: String,
    /// `working_dir`, normalized.
    pub project_root: Option<String>,
    /// `provider_name` verbatim.
    pub provider: Option<String>,
    /// `model_config_json.model_name` verbatim.
    pub model: Option<String>,
    /// `created_at`; absent when it does not parse. Never a file mtime.
    pub created_at_ms: Option<i64>,
    /// `updated_at`: when Goose last changed the session. The caller's quiet
    /// window is measured from it.
    pub updated_at_ms: Option<i64>,
    /// The chat has at least one request in `usage_ledger`.
    pub has_requests: bool,
    /// The chat was created when the database already had `usage_ledger`.
    pub created_with_ledger: bool,
    pub usage: GooseUsage,
}

/// Counts for one read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GooseReadCounts {
    /// Session payloads decoded, including rows with unreadable counters.
    pub rows_read: u64,
    /// Session rows with a counter that is not a non-negative integer (a real,
    /// a text, a negative), and sessions from before the ledger with a request
    /// that can't be read. Not read further and not ingested.
    pub unreadable_rows: u64,
}

/// Where a read starts. The default reads every session and no requests.
#[derive(Debug, Clone, Default)]
pub struct GooseReadFrom {
    /// Read sessions changed at or after this `GooseRead::through`.
    pub updated: Option<f64>,
    /// Sessions to read again even if they did not change.
    pub recheck: HashSet<String>,
    /// Last committed row of each table, together with the value needed to
    /// tell that row from a new record using the same number.
    pub requests: Option<GooseAnchor>,
    pub sessions: Option<GooseAnchor>,
    /// Ledger rows to read at most.
    pub request_limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct GooseAnchor {
    rowid: i64,
    record: String,
}

/// Result of one [`read_goose`] call.
#[derive(Debug, Default)]
pub struct GooseRead {
    /// The selected sessions that have accumulated counters, and those of
    /// every request in `requests`, ordered by id.
    pub sessions: Vec<GooseSession>,
    pub counts: GooseReadCounts,
    /// SQLite's normalized update-time ordinal, inclusive on the next read.
    pub through: Option<f64>,
    /// Unreadable rows must be reconsidered even if their update time is old.
    pub recheck: HashSet<String>,
    pub restarted: bool,
    pub sessions_anchor: Option<GooseAnchor>,
    /// The database has `usage_ledger`.
    pub has_ledger: bool,
    /// Ordered by id.
    pub requests: Vec<GooseRequest>,
    pub unreadable_requests: Vec<GooseUnreadableRequest>,
    /// The highest ledger id this read saw, including unreadable rows.
    pub requests_anchor: Option<GooseAnchor>,
    pub unreadable_sessions: Vec<GooseUnreadableSession>,
    /// The read stopped at `request_limit`, so more rows may follow.
    pub more_requests: bool,
}

#[derive(Debug)]
pub struct GooseUnreadableSession {
    pub rowid: i64,
    pub provider: Option<String>,
    pub reason: &'static str,
}

#[derive(Debug, Clone, Copy, Default)]
struct Counters {
    input: Option<u64>,
    output: Option<u64>,
    cache_read: Option<u64>,
    cache_write: Option<u64>,
}

/// A counter column: `Ok(None)` for NULL, `Err` for anything that is not a
/// non-negative integer.
fn counter(row: &Row<'_>, column: &str) -> rusqlite::Result<Result<Option<u64>, ()>> {
    Ok(match row.get::<_, Value>(column)? {
        Value::Null => Ok(None),
        Value::Integer(value) => u64::try_from(value).map(Some).map_err(|_| ()),
        _ => Err(()),
    })
}

fn readonly_uri(path: &Path) -> Result<String, String> {
    let raw = path
        .to_str()
        .ok_or_else(|| format!("Goose database path is not UTF-8: {}", path.display()))?;
    Ok(crate::sqlite_uri::sqlite_readonly_uri(raw))
}

const SESSIONS_QUERY: &str = "SELECT rowid, id, working_dir, created_at, updated_at, provider_name,
        model_config_json, accumulated_input_tokens, accumulated_output_tokens,
        accumulated_cache_read_tokens, accumulated_cache_write_tokens,
        julianday(updated_at) AS update_ordinal FROM sessions";

/// The rows that `cost_source` marks as carried forward are no requests.
const NO_REQUEST: &str = "'carried_forward'";

// Only producer-owned ledger fields identify a request. The session joined to
// it can change its provider or working directory without replacing that row.
const REQUEST_RECORD: &str = "json_array(typeof(l.session_id),hex(l.session_id),
    typeof(l.created_timestamp),hex(l.created_timestamp),typeof(l.model),hex(l.model),
    typeof(l.input_tokens),hex(l.input_tokens),typeof(l.output_tokens),hex(l.output_tokens),
    typeof(l.cache_read_tokens),hex(l.cache_read_tokens),typeof(l.cache_write_tokens),
    hex(l.cache_write_tokens),typeof(l.cost_source),hex(l.cost_source))";
const SESSION_RECORD: &str = "json_array(typeof(id),hex(id))";

/// When the database got `usage_ledger`: that is part of schema version 15,
/// and a new database starts with its current version only.
const LEDGER_SINCE_QUERY: &str = "SELECT MIN(applied_at) FROM schema_version WHERE version>=15";

/// Reads every session row of the Goose store at `db_path` in one read-only
/// snapshot, and no requests. `Err` when the store cannot be opened or queried
/// (a missing file included: the caller checks presence first).
pub fn read_goose_sessions(db_path: &Path) -> Result<GooseRead, String> {
    read_goose(db_path, &GooseReadFrom::default())
}

/// Read one page of requests, and changed sessions: every tie at the previous
/// update time, those still unsettled or unreadable on the last committed
/// read, and those the page's requests belong to.
/// No page limit splits timestamp ties. Goose owns the schema: without a
/// producer update-time index SQLite still scans timestamp metadata, but old
/// payloads and model JSON are not decoded on each tick.
pub fn read_goose(db_path: &Path, from: &GooseReadFrom) -> Result<GooseRead, String> {
    // ASTROCYTE DIVERGENCE: upstream's `sqlite_for_each_row` opens the store
    // with its default flags. Goose owns this store, so it is opened with
    // `mode=ro` and `query_only`, the same way the OpenCode reader opens
    // OpenCode's, and read inside one deferred transaction for a consistent
    // snapshot.
    let connection =
        super::sqlite_read::open_read_snapshot(readonly_uri(db_path)?, db_path, "Goose")?;
    let mut ledger = LedgerSums::open(&connection)?;
    let (from, restarted) = checked_start(&connection, ledger.is_some(), from)
        .map_err(|error| format!("check Goose position: {error}"))?;
    let mut read = GooseRead {
        has_ledger: ledger.is_some(),
        restarted,
        requests_anchor: from.requests.clone(),
        sessions_anchor: from.sessions.clone(),
        ..GooseRead::default()
    };
    if ledger.is_some() && from.request_limit > 0 {
        read_requests(&connection, &from, &mut read)
            .map_err(|error| format!("read Goose usage ledger: {error}"))?;
    }

    let mut statement = connection
        .prepare(&format!("{SESSIONS_QUERY} WHERE julianday(updated_at)>=?1 OR ?2 IS NULL OR rowid>?2 ORDER BY id"))
        .map_err(|error| format!("prepare Goose sessions query: {error}"))?;
    let mut rows = statement
        .query(rusqlite::params![
            from.updated,
            from.sessions.as_ref().map(|anchor| anchor.rowid)
        ])
        .map_err(|error| format!("query Goose sessions: {error}"))?;
    let mut seen = HashSet::new();
    loop {
        let row = match rows.next() {
            Ok(Some(row)) => row,
            Ok(None) => break,
            Err(error) => return Err(format!("read Goose session row: {error}")),
        };
        read_selected_row(row, ledger.as_mut(), &mut read, &mut seen)?;
    }
    let mut statement = connection
        .prepare(&format!("{SESSIONS_QUERY} WHERE id=?1"))
        .map_err(|error| format!("prepare Goose unsettled query: {error}"))?;
    let again: HashSet<String> = read
        .requests
        .iter()
        .map(|request| &request.session_id)
        .chain(&from.recheck)
        .filter(|id| !seen.contains(*id))
        .cloned()
        .collect();
    for id in &again {
        let mut rows = statement
            .query([id])
            .map_err(|error| format!("query Goose unsettled session: {error}"))?;
        if let Some(row) = rows
            .next()
            .map_err(|error| format!("read Goose unsettled session: {error}"))?
        {
            read_selected_row(row, ledger.as_mut(), &mut read, &mut HashSet::new())?;
        }
    }
    read.sessions
        .sort_by(|left, right| left.session_id.cmp(&right.session_id));
    read.sessions_anchor = connection
        .query_row(
            &format!("SELECT rowid,{SESSION_RECORD} FROM sessions ORDER BY rowid DESC LIMIT 1"),
            [],
            |row| {
                Ok(GooseAnchor {
                    rowid: row.get(0)?,
                    record: row.get(1)?,
                })
            },
        )
        .optional()
        .map_err(|error| format!("anchor Goose sessions: {error}"))?;
    Ok(read)
}

fn anchor_rowid(anchor: Option<&GooseAnchor>) -> i64 {
    anchor.map_or(0, |anchor| anchor.rowid)
}

fn checked_start(
    connection: &Connection,
    has_ledger: bool,
    from: &GooseReadFrom,
) -> rusqlite::Result<(GooseReadFrom, bool)> {
    let fits = |anchor: &GooseAnchor, sql: &str| -> rusqlite::Result<bool> {
        let record = connection
            .query_row(sql, [anchor.rowid], |row| row.get::<_, String>(0))
            .optional()?;
        Ok(record.as_ref() == Some(&anchor.record))
    };
    let requests_fit = match &from.requests {
        Some(anchor) => {
            has_ledger
                && fits(
                    anchor,
                    &format!("SELECT {REQUEST_RECORD} FROM usage_ledger l WHERE l.id=?1"),
                )?
        }
        None => true,
    };
    let sessions_fit = match &from.sessions {
        Some(anchor) => fits(
            anchor,
            &format!("SELECT {SESSION_RECORD} FROM sessions WHERE rowid=?1"),
        )?,
        None => from.updated.is_none(),
    };
    if requests_fit && sessions_fit {
        return Ok((from.clone(), false));
    }
    Ok((
        GooseReadFrom {
            request_limit: from.request_limit,
            ..GooseReadFrom::default()
        },
        true,
    ))
}

fn text(row: &Row<'_>, column: &str) -> rusqlite::Result<Option<String>> {
    Ok(match row.get::<_, Value>(column)? {
        Value::Text(text) => Some(text),
        _ => None,
    })
}

fn non_blank(value: Option<String>) -> Option<String> {
    value.filter(|text| !text.trim().is_empty())
}

fn read_requests(
    connection: &Connection,
    from: &GooseReadFrom,
    read: &mut GooseRead,
) -> rusqlite::Result<()> {
    let mut statement = connection.prepare(&format!(
        "SELECT l.id AS id, l.session_id AS session_id, l.created_timestamp AS created_timestamp,
                l.model AS model, l.input_tokens AS input_tokens, l.output_tokens AS output_tokens,
                l.cache_read_tokens AS cache_read_tokens,
                l.cache_write_tokens AS cache_write_tokens,
                l.cost_source IS {NO_REQUEST} AS carried_forward,
                s.provider_name AS provider_name, s.working_dir AS working_dir,
                {REQUEST_RECORD} AS anchor
         FROM usage_ledger l LEFT JOIN sessions s ON s.id=l.session_id
         WHERE l.id>?1 ORDER BY l.id LIMIT ?2"
    ))?;
    let limit = i64::try_from(from.request_limit).unwrap_or(i64::MAX);
    let mut rows = statement.query([anchor_rowid(from.requests.as_ref()), limit])?;
    let mut rows_read = 0;
    while let Some(row) = rows.next()? {
        rows_read += 1;
        let id = row.get("id")?;
        read.requests_anchor = Some(GooseAnchor {
            rowid: id,
            record: row.get("anchor")?,
        });
        if row.get("carried_forward")? {
            continue;
        }
        let provider = non_blank(text(row, "provider_name")?);
        match read_request(row, id, provider.clone())? {
            Ok(request) => read.requests.push(request),
            Err(reason) => read.unreadable_requests.push(GooseUnreadableRequest {
                id,
                provider,
                reason,
            }),
        }
    }
    read.more_requests = rows_read == from.request_limit;
    Ok(())
}

fn read_request(
    row: &Row<'_>,
    id: i64,
    provider: Option<String>,
) -> rusqlite::Result<Result<GooseRequest, String>> {
    let counters = match request_counters(row)? {
        Ok(counters) => counters,
        Err(reason) => return Ok(Err(reason)),
    };
    let Some(session_id) = text(row, "session_id")?.filter(|id| !id.is_empty()) else {
        return Ok(Err("session_id is not a text".to_string()));
    };
    let (created_at_s, created_at_ms) = match request_time(row)? {
        Ok(created) => created,
        Err(reason) => return Ok(Err(reason)),
    };
    Ok(Ok(GooseRequest {
        id,
        session_id,
        created_at_s,
        created_at_ms,
        project_root: text(row, "working_dir")?
            .as_deref()
            .and_then(normalize_workspace_key),
        provider,
        model: non_blank(text(row, "model")?),
        usage: GooseUsage::of_request(counters),
    }))
}

/// The counters of a `usage_ledger` row, or why they can't be read.
fn request_counters(row: &Row<'_>) -> rusqlite::Result<Result<Counters, String>> {
    let mut values = [None; 4];
    for (slot, column) in values.iter_mut().zip([
        "input_tokens",
        "output_tokens",
        "cache_read_tokens",
        "cache_write_tokens",
    ]) {
        match counter(row, column)? {
            Ok(value) => *slot = value,
            Err(()) => return Ok(Err(format!("{column} is not a non-negative integer"))),
        }
    }
    let [input, output, cache_read, cache_write] = values;
    Ok(Ok(Counters {
        input,
        output,
        cache_read,
        cache_write,
    }))
}

/// When a `usage_ledger` row was made, in seconds and in milliseconds, or why
/// that can't be read.
fn request_time(row: &Row<'_>) -> rusqlite::Result<Result<(i64, i64), String>> {
    let created = match row.get::<_, Value>("created_timestamp")? {
        Value::Integer(seconds) if seconds >= 0 => seconds
            .checked_mul(1000)
            .map(|milliseconds| (seconds, milliseconds)),
        _ => None,
    };
    Ok(created.ok_or_else(|| "created_timestamp is not a time in seconds".to_string()))
}

/// What `usage_ledger` says about one chat.
struct LedgerSums<'conn> {
    since_ms: Option<i64>,
    requests: Statement<'conn>,
}

impl<'conn> LedgerSums<'conn> {
    /// `None` for a store from before schema version 15.
    fn open(connection: &'conn Connection) -> Result<Option<Self>, String> {
        let open = || -> rusqlite::Result<Option<Self>> {
            let exists: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='usage_ledger')",
                [],
                |row| row.get(0),
            )?;
            if !exists {
                return Ok(None);
            }
            let since: Option<String> =
                connection.query_row(LEDGER_SINCE_QUERY, [], |row| row.get(0))?;
            Ok(Some(Self {
                since_ms: parse_timestamp_ms(since.as_deref()),
                requests: connection.prepare(&format!(
                    "SELECT created_timestamp,input_tokens,output_tokens,cache_read_tokens,
                            cache_write_tokens
                     FROM usage_ledger WHERE session_id=?1 AND cost_source IS NOT {NO_REQUEST}"
                ))?,
            }))
        };
        open().map_err(|error| format!("read Goose usage ledger: {error}"))
    }

    /// Whether the chat has requests, and `total` without them. Goose adds
    /// each row's counters to the total, NULL as zero. `Err` when a request is
    /// one that [`read_request`] sets aside: nobody knows what it added to the
    /// total, so nobody knows the rest either.
    ///
    /// The rows are added up here and not in SQLite, whose sum fails the whole
    /// read when one chat's counters exceed its integers.
    fn without_requests(
        &mut self,
        session_id: &str,
        total: Counters,
    ) -> rusqlite::Result<(bool, Result<Counters, ()>)> {
        let mut has_requests = false;
        let [mut input, mut output, mut cache_read, mut cache_write] = [0_u128; 4];
        let mut rows = self.requests.query([session_id])?;
        while let Some(row) = rows.next()? {
            has_requests = true;
            let (Ok(request), Ok(_)) = (request_counters(row)?, request_time(row)?) else {
                return Ok((true, Err(())));
            };
            for (sum, counter) in [
                (&mut input, request.input),
                (&mut output, request.output),
                (&mut cache_read, request.cache_read),
                (&mut cache_write, request.cache_write),
            ] {
                *sum += u128::from(counter.unwrap_or(0));
            }
        }
        let rest = |total: Option<u64>, requests: u128| {
            total.map(|total| {
                // More requests than total leave nothing.
                u64::try_from(requests).map_or(0, |requests| total.saturating_sub(requests))
            })
        };
        Ok((
            has_requests,
            Ok(Counters {
                input: rest(total.input, input),
                output: rest(total.output, output),
                cache_read: rest(total.cache_read, cache_read),
                cache_write: rest(total.cache_write, cache_write),
            }),
        ))
    }
}

fn read_selected_row(
    row: &Row<'_>,
    ledger: Option<&mut LedgerSums<'_>>,
    read: &mut GooseRead,
    seen: &mut HashSet<String>,
) -> Result<(), String> {
    let ordinal = row
        .get::<_, Option<f64>>("update_ordinal")
        .map_err(|error| error.to_string())?;
    if let Some(ordinal) = ordinal {
        read.through = Some(read.through.map_or(ordinal, |old| old.max(ordinal)));
    }
    let id = match row
        .get::<_, Value>("id")
        .map_err(|error| error.to_string())?
    {
        Value::Text(id) => Some(id),
        _ => None,
    };
    let bad_before = read.counts.unreadable_rows;
    read_row(row, ledger, read).map_err(|error| format!("read Goose session row: {error}"))?;
    if let Some(id) = id {
        if bad_before != read.counts.unreadable_rows {
            read.recheck.insert(id.clone());
        }
        seen.insert(id);
    }
    Ok(())
}

fn read_row(
    row: &Row<'_>,
    ledger: Option<&mut LedgerSums<'_>>,
    read: &mut GooseRead,
) -> rusqlite::Result<()> {
    read.counts.rows_read += 1;
    let created_at_ms = parse_timestamp_ms(text(row, "created_at")?.as_deref());
    let created_with_ledger = ledger
        .as_ref()
        .and_then(|ledger| ledger.since_ms)
        .is_some_and(|since| created_at_ms.is_some_and(|created| created >= since));
    // A chat from after the ledger has its usage in there, so a total that
    // can't be read hides nothing.
    let counters = [
        "accumulated_input_tokens",
        "accumulated_output_tokens",
        "accumulated_cache_read_tokens",
        "accumulated_cache_write_tokens",
    ]
    .map(|column| counter(row, column));
    let mut values = [None; 4];
    for (slot, value) in values.iter_mut().zip(counters) {
        match value? {
            Ok(value) => *slot = value,
            Err(()) => {
                if !created_with_ledger {
                    unreadable_session(row, read, "session has an unreadable accumulated counter")?;
                }
                return Ok(());
            }
        }
    }
    let [input, output, cache_read, cache_write] = values;
    if values.iter().all(Option::is_none) {
        return Ok(());
    }
    let Some(session_id) = text(row, "id")?.filter(|id| !id.is_empty()) else {
        unreadable_session(row, read, "session with usage has no readable id")?;
        return Ok(());
    };
    let total = Counters {
        input,
        output,
        cache_read,
        cache_write,
    };
    let (has_requests, rest) = match ledger {
        Some(ledger) => ledger.without_requests(&session_id, total)?,
        None => (false, Ok(total)),
    };
    let Ok(rest) = rest else {
        if !created_with_ledger {
            unreadable_session(
                row,
                read,
                "cannot separate unreadable requests from the accumulated session counters",
            )?;
        }
        return Ok(());
    };
    read.sessions.push(GooseSession {
        session_id,
        project_root: text(row, "working_dir")?
            .as_deref()
            .and_then(normalize_workspace_key),
        provider: non_blank(text(row, "provider_name")?),
        model: parse_model_config(text(row, "model_config_json")?.as_deref()),
        created_at_ms,
        updated_at_ms: parse_timestamp_ms(text(row, "updated_at")?.as_deref()),
        has_requests,
        created_with_ledger,
        usage: GooseUsage::of_total(rest),
    });
    Ok(())
}

fn unreadable_session(
    row: &Row<'_>,
    read: &mut GooseRead,
    reason: &'static str,
) -> rusqlite::Result<()> {
    read.counts.unreadable_rows += 1;
    read.unreadable_sessions.push(GooseUnreadableSession {
        rowid: row.get("rowid")?,
        provider: non_blank(text(row, "provider_name")?),
        reason,
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SCHEMA_V14: &str = include_str!("../../tests/fixtures/goose/schema-v14.sql");
    const SCHEMA_V18: &str = include_str!("../../tests/fixtures/goose/schema-v18.sql");

    fn store(rows: &[&str]) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sessions.db");
        let connection = Connection::open(&path).unwrap();
        connection.execute_batch(SCHEMA_V14).unwrap();
        for values in rows {
            connection
                .execute_batch(&format!(
                    "INSERT INTO sessions (id,working_dir,created_at,updated_at,provider_name,
                     model_config_json,accumulated_total_tokens,accumulated_input_tokens,
                     accumulated_output_tokens,accumulated_cache_read_tokens,
                     accumulated_cache_write_tokens) VALUES ({values})"
                ))
                .unwrap();
        }
        (dir, path)
    }

    const CONFIG: &str = r#"'{"model_name":"gpt-5.5","context_limit":1050000}'"#;

    #[test]
    fn a_session_row_is_its_accumulated_usage() {
        let (_dir, path) = store(&[&format!(
            "'20260711_1','/Users/u/','2026-07-11 14:17:30','2026-07-11 14:54:30','chatgpt_codex',{CONFIG},122726,119008,3718,0,NULL"
        )]);
        let read = read_goose_sessions(&path).unwrap();
        assert_eq!(read.sessions.len(), 1);
        let session = &read.sessions[0];
        assert_eq!(session.session_id, "20260711_1");
        assert_eq!(session.project_root.as_deref(), Some("/Users/u"));
        assert_eq!(session.provider.as_deref(), Some("chatgpt_codex"));
        assert_eq!(session.model.as_deref(), Some("gpt-5.5"));
        assert_eq!(session.created_at_ms, Some(1_783_779_450_000));
        assert_eq!(session.updated_at_ms, Some(1_783_781_670_000));
        assert_eq!(
            session.usage,
            GooseUsage {
                input: DerivedRole::Measured(119008),
                cache_read: Some(0),
                cache_write: None,
                output: Some(3718),
            }
        );
    }

    /// A NULL counter is omitted, never zero; a session with no counters at
    /// all is not emitted; an unusable model config leaves the
    /// model absent.
    #[test]
    fn absent_counters_are_omitted_not_zero() {
        let (_dir, path) = store(&[
            "'a','/w','2026-07-11 14:17:30','2026-07-11 14:54:30',NULL,'not json',NULL,10,NULL,NULL,NULL",
            "'b','/w','2026-07-11 14:17:30','2026-07-11 14:54:30',NULL,NULL,NULL,NULL,NULL,NULL,NULL",
        ]);
        let read = read_goose_sessions(&path).unwrap();
        assert_eq!(read.sessions.len(), 1);
        let session = &read.sessions[0];
        assert_eq!(session.model, None);
        assert_eq!(session.provider, None);
        assert_eq!(session.usage.output, None);
        assert_eq!(session.usage.cache_read, None);
        assert_eq!(session.usage.input, DerivedRole::Measured(10));
    }

    /// A counter that is not a non-negative integer is counted and its row
    /// not ingested, never read as zero. (A numeric text such as `'12'` is
    /// stored as an integer by the column's INTEGER affinity, so the text
    /// case uses a non-numeric one.)
    #[test]
    fn a_malformed_counter_is_counted_not_zeroed() {
        let (_dir, path) = store(&[
            "'a','/w','2026-07-11 14:17:30','2026-07-11 14:54:30',NULL,NULL,NULL,-5,1,NULL,NULL",
            "'b','/w','2026-07-11 14:17:30','2026-07-11 14:54:30',NULL,NULL,NULL,1.5,1,NULL,NULL",
            "'c','/w','2026-07-11 14:17:30','2026-07-11 14:54:30',NULL,NULL,NULL,'12 tokens',1,NULL,NULL",
            "'d','/w','2026-07-11 14:17:30','2026-07-11 14:54:30',NULL,NULL,NULL,7,1,NULL,NULL",
        ]);
        let read = read_goose_sessions(&path).unwrap();
        assert_eq!(read.counts.unreadable_rows, 3);
        assert_eq!(read.sessions.len(), 1);
        assert_eq!(read.sessions[0].session_id, "d");
    }

    /// Where a cache read or write sits relative to the input count is not
    /// measured, so beside a non-zero one the input role is underivable.
    #[test]
    fn a_non_zero_cache_counter_leaves_input_underivable() {
        let (_dir, path) = store(&[
            "'a','/w','2026-07-11 14:17:30','2026-07-11 14:54:30',NULL,NULL,122726,119008,3718,43520,NULL",
        ]);
        let read = read_goose_sessions(&path).unwrap();
        let usage = read.sessions[0].usage;
        assert_eq!(usage.input, DerivedRole::Underivable);
        assert_eq!(usage.cache_read, Some(43520));
    }

    /// Reading leaves the store byte-for-byte unchanged, and a timestamp in
    /// neither accepted form is absent rather than invented.
    #[test]
    fn reading_never_writes_the_store_and_odd_times_are_absent() {
        let (_dir, path) =
            store(&["'a','/w','2026-07-11','not a time',NULL,NULL,NULL,1,1,NULL,NULL"]);
        let before = std::fs::read(&path).unwrap();
        let read = read_goose_sessions(&path).unwrap();
        assert_eq!(read.sessions[0].created_at_ms, None);
        assert_eq!(read.sessions[0].updated_at_ms, None);
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
    fn ledger_store(rows: &[&str]) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sessions.db");
        let connection = Connection::open(&path).unwrap();
        connection.execute_batch(SCHEMA_V18).unwrap();
        connection
            .execute_batch(
                "INSERT INTO sessions (id,working_dir,provider_name,accumulated_input_tokens)
                 VALUES ('chat','/w/','openai',0)",
            )
            .unwrap();
        for values in rows {
            connection
                .execute_batch(&format!(
                    "INSERT INTO usage_ledger (session_id,created_timestamp,model,input_tokens,
                     output_tokens,cache_read_tokens,cache_write_tokens,cost_source)
                     VALUES ({values})"
                ))
                .unwrap();
        }
        (dir, path)
    }

    fn requests_after(path: &Path, request_id: i64, request_limit: usize) -> GooseRead {
        let requests = (request_id > 0)
            .then(|| requests_after(path, 0, usize::try_from(request_id).unwrap()).requests_anchor)
            .flatten();
        read_goose(
            path,
            &GooseReadFrom {
                requests,
                request_limit,
                ..GooseReadFrom::default()
            },
        )
        .unwrap()
    }

    #[test]
    fn a_ledger_row_is_one_request_and_a_carried_forward_row_is_none() {
        let (_dir, path) = ledger_store(&[
            "'chat',1785542400,NULL,9000,900,800,0,'carried_forward'",
            "'chat',1785542400,'gpt-6',1000,50,700,100,'provider_reported'",
        ]);
        let read = requests_after(&path, 0, 10);
        assert_eq!(
            read.requests,
            [GooseRequest {
                id: 2,
                session_id: "chat".into(),
                created_at_s: 1_785_542_400,
                created_at_ms: 1_785_542_400_000,
                project_root: Some("/w".into()),
                provider: Some("openai".into()),
                model: Some("gpt-6".into()),
                usage: GooseUsage {
                    input: DerivedRole::Measured(200),
                    cache_read: Some(700),
                    cache_write: Some(100),
                    output: Some(50),
                },
            }]
        );
    }

    /// NULL is what Goose writes for a counter the provider doesn't report.
    #[test]
    fn absent_cache_counters_stay_absent_and_impossible_ones_conflict() {
        let (_dir, path) = ledger_store(&[
            "'chat',1785542400,'m',1000,50,NULL,NULL,NULL",
            "'chat',1785542401,'m',1000,50,300,NULL,NULL",
            "'chat',1785542402,'m',1000,50,900,101,NULL",
            "'chat',1785542403,'m',NULL,50,NULL,NULL,NULL",
        ]);
        let usages: Vec<_> = requests_after(&path, 0, 10)
            .requests
            .iter()
            .map(|request| (request.usage.input, request.usage.cache_read))
            .collect();
        assert_eq!(
            usages,
            [
                (DerivedRole::Measured(1000), None),
                (DerivedRole::Measured(700), Some(300)),
                (DerivedRole::Conflicted, Some(900)),
                (DerivedRole::Absent, None),
            ]
        );
    }

    #[test]
    fn a_page_starts_after_the_last_id_and_ends_at_the_limit() {
        let row = "'chat',1785542400,'m',1,1,NULL,NULL,NULL";
        let (_dir, path) = ledger_store(&[row; 5]);
        let first = requests_after(&path, 0, 2);
        assert_eq!(
            (
                first.requests_anchor.map(|anchor| anchor.rowid),
                first.more_requests
            ),
            (Some(2), true)
        );
        let last = requests_after(&path, 2, 4);
        let ids: Vec<_> = last.requests.iter().map(|request| request.id).collect();
        assert_eq!((ids, last.more_requests), (vec![3, 4, 5], false));
        assert!(requests_after(&path, 5, 2).requests.is_empty());
    }

    #[test]
    fn an_unreadable_ledger_row_does_not_stop_the_next_one() {
        let (_dir, path) = ledger_store(&[
            "'chat',1785542400,'m','many',1,NULL,NULL,NULL",
            "'chat',1785542400,'m',1,-1,NULL,NULL,NULL",
            "'chat',1785542400,'m',1,1,0.5,NULL,NULL",
            "'chat','noon','m',1,1,NULL,NULL,NULL",
            "'chat',1785542400,'m',1,1,NULL,NULL,NULL",
        ]);
        let read = requests_after(&path, 0, 10);
        assert_eq!(read.requests.len(), 1);
        assert_eq!(read.requests[0].id, 5);
        let reasons: Vec<_> = read
            .unreadable_requests
            .iter()
            .map(|row| (row.id, row.reason.as_str()))
            .collect();
        assert_eq!(
            reasons,
            [
                (1, "input_tokens is not a non-negative integer"),
                (2, "output_tokens is not a non-negative integer"),
                (3, "cache_read_tokens is not a non-negative integer"),
                (4, "created_timestamp is not a time in seconds"),
            ]
        );
    }
}
