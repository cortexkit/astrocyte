//! The live step feed behind `usage.steps.read` and `usage.steps.subscribe`.
//!
//! The feed is the `step_feed` table: one row per emission of a served cache
//! step, keyed by an `AUTOINCREMENT` feed cursor that grows in commit order
//! and is never reused. In the transaction that records steps, [`append_changes`]
//! recomputes the served rows of every session that gained or changed steps
//! and appends the rows that differ from the newest row stored for the same
//! `harness` and `step_ref`. So a step whose served fields change (a finish
//! reason that arrives late, or a verdict recomputed because an earlier step
//! of its session arrived late) is appended again at a new cursor, and the
//! newest row for an identity wins.
//!
//! A row expires 24 hours after it was committed. From then on it is no longer
//! served, and [`prune_expired`] deletes it within about a minute. A read from a
//! cursor before the newest expired one is refused `cursor_expired`, and the
//! client reloads per-session history with `usage.cache.steps`.

use cortexkit_usage_steps::Cause;
use rusqlite::{params, types::ValueRef, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::cache_diagnostics::{self as cache, CacheStep};
use crate::rewrite_evidence::{self as evidence, Evidence};
use crate::step_tier;
use crate::step_turn::{self, Recorded};
use crate::usage_origin::Origin;

pub(crate) mod bars;
pub mod changes;
pub mod context;
pub mod hosts;
pub mod startup;
pub use bars::Version as BarVersion;

/// How long the feed keeps a row after it was committed, and how old a step
/// may be when it is committed and still enter the feed.
pub const FEED_WINDOW_MS: i64 = 24 * 60 * 60 * 1000;
pub const READ_DEFAULT_LIMIT: u32 = 200;
pub const READ_MAX_LIMIT: u32 = 1_000;

/// A runner may announce a step under its own name before the host is known.
/// Summaries and updates must consider the same names when a chat changes hosts.
fn live_hosts() -> impl Iterator<Item = &'static str> {
    cortexkit_usage_steps::FEED_HOSTS.iter().copied().chain([
        step_tier::MODEL_RUNNER,
        "thalamus",
        cache::PAYER_PRODUCER,
    ])
}
/// Expired rows deleted at once, so that a large backlog of deletions never
/// stalls the writer; the next prune deletes the rest.
const PRUNE_BATCH: i64 = 1_000;

/// Where a feed row's step came from.
///
/// `File` is a step read from a harness store, a runner's durable log or, for
/// Antigravity, the payer record of its request.
/// `Runner` is a step known so far only from the `step.finished.v1` event a
/// runner published on the bus (see [`append_runner_step`]); the durable
/// read of the same step later appends its `file` row, which wins as the
/// newer row for the identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedSource {
    File,
    Runner,
}

impl FeedSource {
    fn wire_name(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Runner => "runner",
        }
    }
}

/// A step a runner announced on the bus, already mapped to the feed's
/// identity and the ledger's count conventions. Display data only: it is
/// never written to the ledger.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunnerStep {
    /// The event's runner identity, separate from the feed identity in `harness`.
    pub runner: String,
    pub evidence: Evidence,
    /// The identity's `harness`: the hosting harness when the event names the
    /// host's record, otherwise the runner's module id.
    pub harness: String,
    pub session: String,
    pub run_id: String,
    /// `step_ref` is the identity's step id and `cursor` is unused. `output`
    /// excludes `reasoning`, as the ledger stores it; the served row adds
    /// them back together.
    pub step: cache::StepRow,
    pub cache_write_5m: Option<u64>,
    pub cache_write_1h: Option<u64>,
    /// The usage-feed counter names marked estimated by the runner.
    pub estimated: Vec<String>,
    /// Reported only by the runner. Stored in feed row JSON, which the feed keeps
    /// for a day, not in the 30-day `step_evidence` table.
    pub cache_chain: Option<CacheChain>,
    /// The id the runner serves for the assistant message the step's reply
    /// was placed in, as the event sent it; `None` when the event has none.
    pub message_id: Option<String>,
}

impl RunnerStep {
    fn estimates(&self) -> impl Iterator<Item = (&str, u64)> {
        self.estimated.iter().filter_map(|name| {
            let count = match name.as_str() {
                "input" => self.step.input,
                "cache_read" => self.step.cache_read,
                "cache_write" => self.step.cache_write,
                "cache_write_5m" => self.cache_write_5m,
                "cache_write_1h" => self.cache_write_1h,
                "output" => cache::served_output(self.step.output, self.step.reasoning),
                "reasoning" => self.step.reasoning,
                _ => None,
            };
            // Normalization can discard a counter, for example when incomplete
            // refusal counters make the answering attempt's usage unknown.
            Some((name.as_str(), count?))
        })
    }
}

/// Whether the step extended the provider's server-side conversation chain.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CacheChain {
    pub continued: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// What [`append_runner_step`] did with a runner step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunnerAppend {
    /// A new row was appended.
    Appended,
    /// The newest row for the identity is already this runner row.
    Unchanged,
    /// The newest row for the identity came from a durable read, which is
    /// the step's record; the runner's hint is dropped.
    Superseded,
    /// The step happened before the feed window.
    OutsideWindow,
}

/// `usage.steps.read` params.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedReadRequest {
    #[serde(default)]
    pub after: Option<String>,
    #[serde(default)]
    pub limit: Option<u32>,
    #[serde(default)]
    pub harness: Option<String>,
    #[serde(default)]
    pub session: Option<String>,
    #[serde(default)]
    pub origin: Origin,
}

/// Selects feed rows by their exact `harness` and `session` values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedFilter {
    pub harness: String,
    pub session: String,
}

impl FeedFilter {
    pub fn from_pair(
        harness: Option<String>,
        session: Option<String>,
    ) -> Result<Option<Self>, &'static str> {
        match (harness, session) {
            (None, None) => Ok(None),
            (Some(harness), Some(session)) => Ok(Some(Self { harness, session })),
            _ => Err("harness and session must come together"),
        }
    }
}

// All page queries leave out expired rows themselves. After the wall clock
// stepped back, an expired row can follow a live one, beyond the point up to
// which cursors are refused. The unary plus keeps SQLite from choosing the index
// on `committed_at_ms`, with which it would sort a whole day for one page.
// Select the bounded page before joining any evidence. The outer ordering can
// then sort at most one page and its lookahead, never the retained feed.
// Test for a newer row regardless of its origin: a hidden file row still
// supersedes the older runner row for the same step.
macro_rules! read_sql {
    ($filter:literal) => {
        read_sql!("step_feed f", "f.feed_cursor", concat!(
            $filter,
            " AND EXISTS (SELECT 1 FROM unmanaged_feed_step u WHERE u.feed_cursor=f.feed_cursor)=?6"
        ))
    };
    ($from:literal, $cursor:literal, $filter:expr) => {
        concat!(
            "WITH page AS MATERIALIZED (
                SELECT f.feed_cursor,f.row_json,f.harness,f.step_ref FROM ", $from,
            " WHERE ", $cursor, ">?1 AND ", $cursor, "<=?2 AND +f.committed_at_ms>=?4 ",
            $filter,
            " AND NOT EXISTS (SELECT 1 FROM step_feed n WHERE n.harness=f.harness
                    AND n.step_ref=f.step_ref AND n.feed_cursor>f.feed_cursor AND n.feed_cursor<=?2)
                ORDER BY ", $cursor, " LIMIT ?3
            )
            SELECT page.feed_cursor,page.row_json,e.runner,e.facts_json,t.value,s.value,
                ", evidence::latest_cause_sql!("cause", "page.harness", "page.step_ref"),
                ",page.harness,page.step_ref
            FROM page
            LEFT JOIN step_evidence e ON e.harness=page.harness AND e.step_ref=page.step_ref
                AND e.recorded_at_ms>=?5
            LEFT JOIN step_digest t ON t.digest_key=e.tools_key
            LEFT JOIN step_digest s ON s.digest_key=e.system_key
            ORDER BY page.feed_cursor"
        )
    };
}

const READ_SQL: &str = read_sql!("");
const FILTERED_READ_SQL: &str = read_sql!("AND f.harness=?7 AND f.session=?8");
// For one chat, start at that chat's cursor index. For all unmanaged steps,
// start with just their cursors: a whole day may contain only one of them.
const UNMANAGED_READ_SQL: &str = read_sql!(
    "unmanaged_feed_step u CROSS JOIN step_feed f ON f.feed_cursor=u.feed_cursor",
    "u.feed_cursor",
    ""
);

/// One `usage.steps.read` reply.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FeedPage {
    pub rows: Vec<Value>,
    pub next: Option<String>,
    pub through: String,
}

/// A refused read, with the detail `cursor_expired` carries.
#[derive(Debug, Clone, PartialEq)]
pub struct FeedRefusal {
    pub code: &'static str,
    pub message: String,
    pub detail: Option<Value>,
}

#[derive(Debug)]
pub enum FeedError {
    Refused(FeedRefusal),
    Store(rusqlite::Error),
}

impl From<rusqlite::Error> for FeedError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(error)
    }
}

fn refused(code: &'static str, message: String) -> FeedError {
    FeedError::Refused(FeedRefusal {
        code,
        message,
        detail: None,
    })
}

/// The opaque string form of a feed cursor.
pub fn encode_cursor(cursor: i64) -> String {
    format!("c{cursor}")
}

/// The feed cursor a string names, or `None` when it is not one astrocyte
/// writes.
pub fn decode_cursor(text: &str) -> Option<i64> {
    let digits = text.strip_prefix('c')?;
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// The newest feed cursor ever committed, including cursors retention has
/// deleted; 0 before the first row.
pub fn through(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='step_feed'),0)",
        [],
        |row| row.get(0),
    )
}

/// The served row of `step` without its cursor, as stored in `row_json`.
fn row_body(
    producer: &str,
    session: &str,
    source: FeedSource,
    step: &CacheStep,
    message_id: Option<&str>,
) -> serde_json::Result<Value> {
    let Value::Object(mut row) = serde_json::to_value(step)? else {
        unreachable!("a cache step serializes as an object");
    };
    // The cache cursor is the store's; the feed row carries its own.
    row.remove("cursor");
    row.insert("harness".into(), Value::from(producer));
    row.insert("source".into(), Value::from(source.wire_name()));
    row.insert("session".into(), Value::from(session));
    if let Some(message_id) = message_id {
        row.insert("message_id".into(), Value::from(message_id));
    }
    Ok(Value::Object(row))
}

/// The `file` or `runner` source of the newest row for an identity committed
/// at or after `window_start`, with its body, if any.
fn newest_row(
    conn: &Connection,
    harness: &str,
    step_ref: &str,
    window_start: i64,
) -> rusqlite::Result<Option<(String, String)>> {
    conn.prepare_cached(
        "SELECT source,row_json FROM step_feed WHERE harness=?1 AND step_ref=?2
           AND committed_at_ms>=?3 ORDER BY feed_cursor DESC LIMIT 1",
    )?
    .query_row(params![harness, step_ref, window_start], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })
    .optional()
}

fn stored_estimates(row: &Value) -> impl Iterator<Item = (&str, u64)> {
    row["estimated"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|name| {
            let name = name.as_str()?;
            Some((name, row[name].as_u64()?))
        })
}

/// Keep a runner estimate on the feed only when it describes the served value.
fn carry_estimates<'a>(row: &mut Value, estimates: impl Iterator<Item = (&'a str, u64)>) -> bool {
    let mut added = false;
    for (name, count) in estimates {
        if let Some(recorded) = row.get(name) {
            if recorded.as_u64() != Some(count) {
                continue;
            }
        } else {
            // Reasoning is a breakdown of output, so never add a count that
            // would make the two measurements contradict one another.
            if (name == "reasoning" && row["output"].as_u64().is_some_and(|n| n < count))
                || (name == "output" && row["reasoning"].as_u64().is_some_and(|n| n > count))
            {
                continue;
            }
            row[name] = Value::from(count);
        }
        let marks = row
            .as_object_mut()
            .expect("a feed row is an object")
            .entry("estimated")
            .or_insert_with(|| Value::Array(Vec::new()))
            .as_array_mut()
            .expect("estimate marks are an array");
        let mark = Value::from(name);
        if !marks.contains(&mark) {
            marks.push(mark);
            added = true;
        }
    }
    if added {
        // The feed's prompt total includes any input-side estimates it serves.
        row["prompt"] = Value::from(served_counts(row).prompt());
    }
    added
}

fn served_counts(row: &Value) -> cache::StepCounts {
    let count = |name: &str| row.get(name).and_then(Value::as_u64);
    cache::StepCounts {
        input: count("input"),
        cache_read: count("cache_read"),
        cache_write: count("cache_write"),
        // Feed rows have no member for it. Only rows a runner announced are
        // judged from the feed, and an announcement doesn't say it either.
        several_turns: false,
    }
}

// These queries skip rows past the feed's window themselves: such a row can
// wait for the next prune, and no verdict may depend on when that runs.
const RUNNER_PREVIOUS_SQL: &str = "SELECT e.latest_feed_cursor,f.row_json FROM step_evidence e
    JOIN step_feed f ON f.feed_cursor=e.latest_feed_cursor
    WHERE e.harness=?1 AND e.session=?2 AND e.step_ref<>?3 AND e.feed_source='runner'
      AND e.latest_feed_cursor IS NOT NULL AND e.occurred_at_ms<?4 AND f.committed_at_ms>=?5
    ORDER BY e.occurred_at_ms DESC,e.latest_feed_cursor DESC LIMIT 1";
macro_rules! runner_cache_sql {
    ($filter:literal) => {
        concat!(
            "SELECT e.latest_feed_cursor,f.row_json FROM step_evidence e
    JOIN step_feed f ON f.feed_cursor=e.latest_feed_cursor
    WHERE e.harness=?1 AND e.session=?2 AND e.step_ref<>?3 AND e.feed_source='runner'
      AND e.latest_feed_cursor IS NOT NULL AND e.reports_cache=1 AND e.occurred_at_ms<?4
      AND f.committed_at_ms>=?5",
            $filter,
            "
    ORDER BY e.occurred_at_ms DESC,e.latest_feed_cursor DESC LIMIT 1"
        )
    };
}
const RUNNER_CACHE_SQL: &str = runner_cache_sql!("");
/// [`RUNNER_CACHE_SQL`], passing over failed requests, whose empty prompt is no
/// baseline. It decodes stored rows, so it runs only when the last
/// cache-reporting step is such a request.
const RUNNER_PROMPTED_CACHE_SQL: &str =
    runner_cache_sql!(" AND json_extract(f.row_json,'$.prompt')>0");
const RUNNER_POSITIVE_SQL: &str = "SELECT e.latest_feed_cursor,f.row_json FROM step_evidence e
    JOIN step_feed f ON f.feed_cursor=e.latest_feed_cursor
    WHERE e.harness=?1 AND e.session=?2 AND e.step_ref<>?3 AND e.feed_source='runner'
      AND e.latest_feed_cursor IS NOT NULL AND e.positive_read=1 AND f.committed_at_ms>=?4
    ORDER BY e.latest_feed_cursor DESC LIMIT 1";
const RUNNER_UNKNOWN_SQL: &str = "SELECT f.row_json FROM step_evidence e
    INDEXED BY step_evidence_runner_cache
    JOIN step_feed f ON f.feed_cursor=e.latest_feed_cursor
    WHERE e.harness=?1 AND e.session=?2 AND e.feed_source='runner'
      AND e.latest_feed_cursor IS NOT NULL AND e.reports_cache=1 AND e.occurred_at_ms BETWEEN ?4 AND ?3
      AND f.committed_at_ms>=?4 AND json_extract(f.row_json,'$.verdict')='unknown'
    ORDER BY e.occurred_at_ms,e.latest_feed_cursor";

fn unrecorded_body(body: &str) -> rusqlite::Result<cache::UnrecordedStep> {
    let row: Value = serde_json::from_str(body).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })?;
    Ok(cache::UnrecordedStep {
        occurred_at_ms: row
            .get("occurred_at_ms")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        counts: served_counts(&row),
        request_body_len: row["request_body_len"].as_u64(),
    })
}

/// The verdict needs three witnesses: the latest earlier step, the latest
/// earlier cache report with a prompt, and any positive cache read (even a
/// later one).
/// These chains span runners, unlike the runner-scoped rewrite comparison.
fn runner_only_steps(
    conn: &Connection,
    harness: &str,
    session: &str,
    step_ref: &str,
    at: i64,
    window_start: i64,
) -> rusqlite::Result<Vec<cache::UnrecordedStep>> {
    let mut witnesses = std::collections::BTreeMap::new();
    let mut witness = |sql: &str| {
        let mut statement = conn.prepare_cached(sql)?;
        let read = |row: &rusqlite::Row<'_>| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?));
        let stored = if sql == RUNNER_POSITIVE_SQL {
            statement.query_row(params![harness, session, step_ref, window_start], read)
        } else {
            statement.query_row(params![harness, session, step_ref, at, window_start], read)
        };
        let Some((cursor, body)) = stored.optional()? else {
            return Ok::<_, rusqlite::Error>(None);
        };
        let step = unrecorded_body(&body)?;
        witnesses.insert(cursor, step);
        Ok(Some(step))
    };
    witness(RUNNER_PREVIOUS_SQL)?;
    if witness(RUNNER_CACHE_SQL)?.is_some_and(|step| !step.counts.is_baseline()) {
        witness(RUNNER_PROMPTED_CACHE_SQL)?;
    }
    witness(RUNNER_POSITIVE_SQL)?;
    // max_by_key keeps the last equal-time row. Preserve the old list's feed
    // cursor order when two different witnesses share an occurrence time.
    Ok(witnesses.into_values().collect())
}

/// Add a step a runner announced to the feed as a `runner` row, unless the
/// same runner row is already served or a durable `file` row takes precedence.
/// A durable row can still gain evidence, a missing cache-chain report or estimates.
/// Runner row values are computed as for a recorded step of its session
/// (see `cache_diagnostics::unrecorded_step`). Must run on the writer's
/// connection inside a transaction or savepoint of its own.
pub fn append_runner_step(
    conn: &Connection,
    now_ms: i64,
    step: &RunnerStep,
) -> rusqlite::Result<RunnerAppend> {
    let window_start = now_ms.saturating_sub(FEED_WINDOW_MS);
    if step.step.occurred_at_ms < window_start {
        return Ok(RunnerAppend::OutsideWindow);
    }
    let (harness, session) = (step.harness.as_str(), step.session.as_str());
    let step_ref = step.step.step_ref.as_str();
    let to_sql = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let old_position = evidence::position(conn, harness, step_ref)?;
    let facts_changed = evidence::save(
        conn,
        now_ms,
        harness,
        step_ref,
        &step.runner,
        &step.evidence,
    )?;
    if let Some((_, body)) = newest_row(conn, harness, step_ref, window_start)?
        .filter(|(source, _)| source == FeedSource::File.wire_name())
    {
        // The durable read can beat the bus event. Its counts remain authoritative,
        // but the event can add facts about prompt changes, a cache-chain report or estimates.
        let mut enriched = None;
        if step.cache_chain.is_some() || !step.estimated.is_empty() {
            let mut row: Value = serde_json::from_str(&body).map_err(to_sql)?;
            let mut changed = carry_estimates(&mut row, step.estimates());
            if let Some(chain) = &step.cache_chain {
                if row.get("cache_chain").is_none() {
                    row["cache_chain"] = serde_json::to_value(chain).map_err(to_sql)?;
                    changed = true;
                }
            }
            if changed {
                enriched = Some(row);
            }
        }
        if facts_changed {
            let body = enriched.map_or(body, |row| row.to_string());
            append_body(conn, now_ms, &body, true, old_position)?;
        } else if let Some(row) = enriched {
            // Feed-only updates leave the stored `step_evidence` facts as they are.
            insert_body(conn, now_ms, harness, step_ref, &row, &row.to_string())?;
        } else {
            return Ok(RunnerAppend::Superseded);
        }
        return Ok(RunnerAppend::Appended);
    }
    let unrecorded = runner_only_steps(
        conn,
        harness,
        session,
        step_ref,
        step.step.occurred_at_ms,
        window_start,
    )?;
    let first_positive = step.step.cache_read.is_some_and(|read| read > 0)
        && cache::CacheModel::of(harness) == cache::CacheModel::Explicit
        && !unrecorded
            .iter()
            .any(|row| row.counts.cache_read.is_some_and(|read| read > 0))
        && (!cache::CACHE_HARNESSES.contains(&harness)
            || !cache::session_reads_cache(conn, harness, session, Origin::CortexKit)?);
    let mut served =
        cache::unrecorded_step(conn, harness, session, step.step.clone(), &unrecorded)?;
    served.estimated = step.estimates().map(|(name, _)| name.to_owned()).collect();
    let mut row = row_body(harness, session, FeedSource::Runner, &served, None).map_err(to_sql)?;
    row["run_id"] = Value::from(step.run_id.as_str());
    if harness == step_tier::MODEL_RUNNER {
        // The attempt's durable record can arrive before its announcement.
        let row = row.as_object_mut().expect("a feed row is an object");
        step_tier::set_from_run(conn, row, &step.run_id)?;
    }
    if let Some(message_id) = &step.message_id {
        row["message_id"] = Value::from(message_id.as_str());
    }
    if let Some(chain) = &step.cache_chain {
        row["cache_chain"] = serde_json::to_value(chain).map_err(to_sql)?;
    }
    for (name, value) in [
        ("cache_write_5m", step.cache_write_5m),
        ("cache_write_1h", step.cache_write_1h),
    ] {
        if let Some(value) = value {
            row[name] = Value::from(value);
        }
    }
    let body = row.to_string();
    let mut appended = append_body(conn, now_ms, &body, facts_changed, old_position)?;
    if first_positive {
        if let Some(before) = step.step.occurred_at_ms.checked_sub(1) {
            appended |= refresh_unknown_runner_steps(conn, now_ms, harness, session, before)? > 0;
        }
    }
    Ok(if appended {
        RunnerAppend::Appended
    } else {
        RunnerAppend::Unchanged
    })
}

fn insert_body(
    conn: &Connection,
    now_ms: i64,
    harness: &str,
    step_ref: &str,
    row: &Value,
    body: &str,
) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
         VALUES (?1,?2,?3,?4,?5,?6)",
    )?
    .execute(params![
        harness,
        step_ref,
        row["source"].as_str(),
        row["session"].as_str(),
        now_ms,
        body
    ])?;
    Ok(())
}

/// Append a changed row and corrections to its old and new successors' explanations.
/// Evidence is joined when serving, never duplicated in immutable feed JSON.
fn append_body(
    conn: &Connection,
    now_ms: i64,
    body: &str,
    force: bool,
    old_position: Option<evidence::Position>,
) -> rusqlite::Result<bool> {
    let to_sql = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let mut row: Map<String, Value> = serde_json::from_str(body).map_err(to_sql)?;
    let next = evidence::compute(conn, now_ms, &mut row, old_position)?;
    let row = Value::Object(row);
    let body = row.to_string();
    let harness = row["harness"].as_str().unwrap();
    let step_ref = row["step_ref"].as_str().unwrap();
    let changed = force || newest_body(conn, harness, step_ref)?.as_deref() != Some(&body);
    if changed {
        insert_body(conn, now_ms, harness, step_ref, &row, &body)?;
    }
    let corrected = !next.is_empty();
    for (harness, step_ref, body) in next {
        let row: Value = serde_json::from_str(&body).map_err(to_sql)?;
        insert_body(conn, now_ms, &harness, &step_ref, &row, &body)?;
    }
    Ok(changed || corrected)
}

/// Re-judge retained runner-only steps from producers whose ledger events
/// aggregate several steps. Run once at startup, after the feed is caught up,
/// on the writer's connection inside a transaction or savepoint. Corrections
/// append new rows; file rows and single-step ledger producers are untouched.
pub fn rejudge_runner_steps(conn: &Connection, now_ms: i64) -> rusqlite::Result<usize> {
    let window_start = now_ms.saturating_sub(FEED_WINDOW_MS);
    let candidates = conn
        .prepare_cached(
            "SELECT f.harness,f.row_json FROM step_feed f
             WHERE f.source='runner' AND f.committed_at_ms>=?1
               AND json_extract(f.row_json,'$.occurred_at_ms')>=?1
               AND NOT EXISTS (SELECT 1 FROM step_feed n WHERE n.harness=f.harness
                   AND n.step_ref=f.step_ref AND n.feed_cursor>f.feed_cursor)
             ORDER BY json_extract(f.row_json,'$.occurred_at_ms'),f.feed_cursor",
        )?
        .query_map([window_start], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut appended = 0;
    for (harness, body) in candidates {
        if cache::CACHE_HARNESSES.contains(&harness.as_str()) {
            continue;
        }
        if refresh_runner_diagnostics(conn, now_ms, &body)? {
            appended += 1;
        }
    }
    Ok(appended)
}

fn refresh_unknown_runner_steps(
    conn: &Connection,
    now_ms: i64,
    harness: &str,
    session: &str,
    through_ms: i64,
) -> rusqlite::Result<usize> {
    let window_start = now_ms.saturating_sub(FEED_WINDOW_MS);
    let old = conn
        .prepare_cached(RUNNER_UNKNOWN_SQL)?
        .query_map(params![harness, session, through_ms, window_start], |row| {
            row.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut appended = 0;
    for body in old {
        appended += usize::from(refresh_runner_diagnostics(conn, now_ms, &body)?);
    }
    Ok(appended)
}

/// Re-emit an existing runner row with updated diagnostics, leaving its measurements unchanged.
fn refresh_runner_diagnostics(
    conn: &Connection,
    now_ms: i64,
    body: &str,
) -> rusqlite::Result<bool> {
    let to_sql = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let mut body: Value = serde_json::from_str(body).map_err(to_sql)?;
    let original = body.clone();
    let harness = original["harness"].as_str().expect("stored runner harness");
    let session = original["session"].as_str().expect("stored runner session");
    let step_ref = original["step_ref"]
        .as_str()
        .expect("stored runner step reference");
    let count = |name| body.get(name).and_then(Value::as_u64);
    // Only diagnostic fields are copied back. Output, reasoning, names,
    // run id and cache-write splits remain exactly as the runner stored them.
    let row = cache::StepRow {
        cursor: 0,
        step_ref: step_ref.to_owned(),
        occurred_at_ms: body["occurred_at_ms"].as_i64().unwrap_or(0),
        input: count("input"),
        cache_read: count("cache_read"),
        cache_write: count("cache_write"),
        output: None,
        reasoning: None,
        provider: None,
        model: None,
        finish: None,
        context_limit: None,
        request_body_len: count("request_body_len"),
        several_turns: false,
    };
    let unrecorded = runner_only_steps(
        conn,
        harness,
        session,
        step_ref,
        row.occurred_at_ms,
        now_ms.saturating_sub(FEED_WINDOW_MS),
    )?;
    let served = cache::unrecorded_step(conn, harness, session, row, &unrecorded)?;
    let served = serde_json::to_value(served).map_err(to_sql)?;
    let fields = body
        .as_object_mut()
        .expect("a stored runner row is an object");
    for field in [
        "prompt",
        "retention",
        "verdict",
        "prompt_dropped",
        "request_size",
    ] {
        if let Some(value) = served.get(field) {
            fields.insert(field.into(), value.clone());
        } else {
            fields.remove(field);
        }
    }
    // A row whose verdict fields are unchanged needs nothing: the step's rewrite
    // cause was computed by comparing it with the preceding step on append.
    // Skipping it avoids storing an identical row or comparing those steps again.
    if body == original {
        return Ok(false);
    }
    append_body(conn, now_ms, &body.to_string(), true, None)
}

/// The newest stored row body for an identity, if any.
fn newest_body(
    conn: &Connection,
    harness: &str,
    step_ref: &str,
) -> rusqlite::Result<Option<String>> {
    conn.prepare_cached(
        "SELECT row_json FROM step_feed WHERE harness=?1 AND step_ref=?2
         ORDER BY feed_cursor DESC LIMIT 1",
    )?
    .query_row(params![harness, step_ref], |row| row.get(0))
    .optional()
}

const NEWEST_CACHE_CHAIN_SQL: &str = "SELECT json_extract(row_json,'$.cache_chain')
    FROM step_feed WHERE harness=?1 AND step_ref=?2
      AND json_extract(row_json,'$.cache_chain') IS NOT NULL
    ORDER BY feed_cursor DESC LIMIT 1";

const NEWEST_ESTIMATES_SQL: &str = "SELECT
    CASE WHEN json_type(row_json,'$.estimated')='array' THEN row_json END
    FROM step_feed WHERE harness=?1 AND step_ref=?2
    ORDER BY feed_cursor DESC LIMIT 1";

fn recorded_for_file(
    lookup: &mut step_turn::FileLookup<'_>,
    row: &Map<String, Value>,
) -> rusqlite::Result<Recorded> {
    lookup.read(
        row["harness"].as_str().unwrap(),
        row["step_ref"].as_str().unwrap(),
        row["session"].as_str().unwrap(),
        row["occurred_at_ms"].as_i64().unwrap(),
    )
}

fn warn_if_run_disagrees(conn: &Connection, row: &Value, run_id: &str) -> rusqlite::Result<()> {
    let ref_params = params![row["harness"].as_str(), row["step_ref"].as_str(), run_id];
    // Once a file row carries the durable key, later appends need not compare
    // it with a runner row they already superseded.
    let announced: Option<String> = conn
        .prepare_cached(
            "SELECT json_extract(row_json,'$.run_id') FROM step_feed
             WHERE harness=?1 AND step_ref=?2 AND source='runner'
               AND (SELECT json_extract(row_json,'$.run_id') FROM step_feed
                    WHERE harness=?1 AND step_ref=?2 ORDER BY feed_cursor DESC LIMIT 1) IS NOT ?3
             ORDER BY feed_cursor DESC LIMIT 1",
        )?
        .query_row(ref_params, |row| row.get::<_, Option<String>>(0))
        .optional()?
        .flatten();
    if let Some(announced) = announced.filter(|announced| announced != run_id) {
        tracing::warn!(target: "astrocyte", harness = %row["harness"], step_ref = %row["step_ref"],
            runner_run_id = %announced, stored_run_id = %run_id,
            "step's stored turn disagrees with the runner's turn; serving the stored turn on the file row");
    }
    Ok(())
}

/// Revise only the turn key of retained file rows, in the same transaction
/// that records the payer link. A step without a file row will see the link
/// when its file row first reaches the feed. Of the calls recorded by
/// `thalamus-harness`, only Antigravity's steps have one.
pub fn revise_payer_run_link(
    conn: &Connection,
    now_ms: i64,
    attempt_id: &str,
) -> rusqlite::Result<()> {
    let bodies = conn
        .prepare_cached(
            "SELECT f.row_json FROM thalamus_payer_call_identity i
             CROSS JOIN usage_event e ON e.event_id=i.event_id
             CROSS JOIN step_feed f ON f.feed_cursor=(
                 SELECT feed_cursor FROM step_feed
                 WHERE harness=CASE e.producer WHEN 'thalamus-harness' THEN 'antigravity'
                         ELSE e.producer END
                     AND step_ref=e.producer_ref
                 ORDER BY feed_cursor DESC LIMIT 1)
             WHERE i.attempt_id=?1 AND f.source='file' AND f.committed_at_ms>=?2",
        )?
        .query_map(
            params![attempt_id, now_ms.saturating_sub(FEED_WINDOW_MS)],
            |row| row.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut recorded = step_turn::FileLookup::new(conn);
    for body in bodies {
        let mut row: Map<String, Value> = serde_json::from_str(&body)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let run_id = recorded_for_file(&mut recorded, &row)?.run_id;
        if row.get("run_id").and_then(Value::as_str) == run_id.as_deref() {
            continue;
        }
        row.remove("run_id");
        if let Some(run_id) = &run_id {
            row.insert("run_id".into(), Value::from(run_id.as_str()));
        }
        let row = Value::Object(row);
        if let Some(run_id) = &run_id {
            warn_if_run_disagrees(conn, &row, run_id)?;
        }
        insert_body(
            conn,
            now_ms,
            row["harness"].as_str().unwrap(),
            row["step_ref"].as_str().unwrap(),
            &row,
            &row.to_string(),
        )?;
    }
    Ok(())
}

/// Add the service levels of a just-recorded Model Runner attempt to its
/// announced row, in the transaction that records the attempt. An attempt not
/// announced yet gets its levels when its row is appended.
///
/// A revision is a whole new row, and some providers state `standard` on every
/// reply. Sending each of those steps twice would tell a reader nothing, so
/// only a step with another level is sent again.
pub(crate) fn revise_attempt_levels(
    conn: &Connection,
    now_ms: i64,
    attempt_id: &str,
    fact_id: &str,
) -> rusqlite::Result<()> {
    let window_start = now_ms.saturating_sub(FEED_WINDOW_MS);
    let Some((_, body)) = newest_row(conn, step_tier::MODEL_RUNNER, attempt_id, window_start)?
    else {
        return Ok(());
    };
    let mut row: Map<String, Value> = serde_json::from_str(&body)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    if step_tier::set_from_fact(conn, &mut row, fact_id)? && step_tier::is_not_standard(&row) {
        let row = Value::Object(row);
        let body = row.to_string();
        insert_body(
            conn,
            now_ms,
            step_tier::MODEL_RUNNER,
            attempt_id,
            &row,
            &body,
        )?;
    }
    Ok(())
}

/// Bring the feed up to date with the steps the ledger holds. Must run on the
/// writer's connection, inside a savepoint of the transaction that records the
/// steps: it reads the cache cursor the feed has caught up to, appends rows for
/// every changed step, and records the new cursors. With no new step and no late
/// detail it writes nothing, so a transaction that recorded no step doesn't grow.
/// `late_keys` may also request a refresh for particular events.
/// Returns how many rows were appended.
pub fn append_changes(
    conn: &Connection,
    now_ms: i64,
    late_keys: &[i64],
) -> rusqlite::Result<usize> {
    let caught_up: i64 = conn.query_row(
        "SELECT cache_high_water FROM step_feed_state WHERE id=1",
        [],
        |row| row.get(0),
    )?;
    let newest = cache::last_event_key(conn)?;
    let (detail_through, mut pending_details) = cache::late_detail_batch(conn)?;
    pending_details.extend_from_slice(late_keys);
    pending_details.sort_unstable();
    pending_details.dedup();
    let window_start = now_ms.saturating_sub(FEED_WINDOW_MS);
    let mut appended = 0;
    for changed in cache::changed_sessions(conn, caught_up, newest, &pending_details)? {
        let (producer, session) = (changed.producer.as_str(), changed.session.as_str());
        // A session whose steps had never read the cache before, and now do,
        // can change the verdict of every earlier step: recompute the whole
        // window. Otherwise only the changed steps and the ones after them
        // can change.
        let origin = changed.origin;
        let flipped = cache::CacheModel::of(producer) == cache::CacheModel::Explicit
            && !cache::session_read_cache_through(conn, producer, session, origin, caught_up)?
            && cache::session_reads_cache(conn, producer, session, origin)?;
        let since = if flipped {
            window_start
        } else {
            changed.earliest_ms.max(window_start)
        };
        appended += append_session(conn, now_ms, producer, session, origin, since)?;
        if flipped && origin == Origin::CortexKit {
            // File rows above already replaced any matching runner rows. Rejudge
            // the retained runner-only steps that just gained session cache evidence.
            appended += refresh_unknown_runner_steps(conn, now_ms, producer, session, i64::MAX)?;
        }
    }
    if newest != caught_up || detail_through.is_some() {
        conn.execute(
            "UPDATE step_feed_state SET cache_high_water=?1,
                                        late_detail_high_water=COALESCE(?2,late_detail_high_water)
             WHERE id=1",
            params![newest, detail_through],
        )?;
    }
    if let Some(detail_through) = detail_through {
        conn.execute(
            "DELETE FROM step_detail_late WHERE pending_id<=?1",
            [detail_through],
        )?;
    }
    Ok(appended)
}

/// Serve recorded steps of the last day that the feed was never told of.
///
/// [`append_changes`] starts at the ledger position the feed has reached, so a
/// kind of step that is served from a newer version on leaves its earlier calls
/// behind that position. Run once per start, on the writer's connection inside
/// a transaction or savepoint, after [`append_changes`]. Once every recent step
/// has its row, this reads the recent steps' identities and appends nothing.
pub fn append_unserved_steps(conn: &Connection, now_ms: i64) -> rusqlite::Result<usize> {
    let window_start = now_ms.saturating_sub(FEED_WINDOW_MS);
    let mut appended = 0;
    for (harness, session) in cache::sessions_missing_from_feed(conn, window_start)? {
        appended += append_session(
            conn,
            now_ms,
            harness,
            &session,
            Origin::CortexKit,
            window_start,
        )?;
    }
    Ok(appended)
}

/// Append the recorded steps of a session at or after `since_ms` whose served
/// row differs from the newest one the feed holds.
fn append_session(
    conn: &Connection,
    now_ms: i64,
    harness: &str,
    session: &str,
    origin: Origin,
    since_ms: i64,
) -> rusqlite::Result<usize> {
    let to_sql = |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error));
    let mut appended = 0;
    cache::visit_session_steps_since(conn, harness, session, origin, since_ms, |mut step| {
        let message_id: Option<String> = conn
            .prepare_cached(MESSAGE_ID_SQL)?
            .query_row([step.cursor], |row| row.get(0))?;
        step.set_recorded(step_turn::for_cursor(conn, step.cursor)?);
        // The history marks these counts as estimated, so the feed must, too.
        cache::hydrate_step_estimates(conn, std::slice::from_mut(&mut step))?;
        let mut row = row_body(
            harness,
            session,
            FeedSource::File,
            &step,
            message_id.as_deref(),
        )
        .map_err(to_sql)?;
        if row.get("cache_chain").is_none() {
            let chain: Option<String> = conn
                .prepare_cached(NEWEST_CACHE_CHAIN_SQL)?
                .query_row(params![harness, step.step_ref], |row| row.get(0))
                .optional()?;
            if let Some(chain) = chain {
                row["cache_chain"] = serde_json::from_str(&chain).map_err(to_sql)?;
            }
        }
        let previous: Option<Option<String>> = conn
            .prepare_cached(NEWEST_ESTIMATES_SQL)?
            .query_row(params![harness, step.step_ref], |row| row.get(0))
            .optional()?;
        if let Some(body) = previous.flatten() {
            let previous = serde_json::from_str(&body).map_err(to_sql)?;
            carry_estimates(&mut row, stored_estimates(&previous));
        }
        if let Some(run_id) = step.run_id.as_deref() {
            warn_if_run_disagrees(conn, &row, run_id)?;
        }
        if append_body(conn, now_ms, &row.to_string(), false, None)? {
            appended += 1;
        }
        Ok(())
    })?;
    Ok(appended)
}

const PRUNE_CANDIDATES_SQL: &str =
    "SELECT feed_cursor,committed_at_ms FROM step_feed ORDER BY feed_cursor LIMIT ?1";

// Look up content-free host metadata by the shared cursor, never by decoding
// a step reference. The left join keeps older calls without an id unchanged.
const MESSAGE_ID_SQL: &str = "SELECT m.message_id FROM cache_step_sequence s
    LEFT JOIN step_message m ON m.event_key=s.event_key WHERE s.cursor=?1";

/// Delete feed rows past the feed's 24 hours and step evidence past its 30 days,
/// at most `PRUNE_BATCH` of each. Returns whether more may be waiting. Reads and
/// verdicts skip expired rows themselves, so when this runs changes no answer.
/// Must run on the writer's connection inside a transaction or savepoint.
pub fn prune_expired(conn: &Connection, now_ms: i64) -> rusqlite::Result<bool> {
    let more_rows = prune(conn, now_ms.saturating_sub(FEED_WINDOW_MS))?;
    let more_evidence = evidence::prune(conn, now_ms)?;
    Ok(more_rows || more_evidence)
}

/// Delete the expired prefix among the oldest `PRUNE_BATCH`, and record its newest
/// cursor deleted so reads from before it are refused. Returns whether the whole
/// batch had expired.
///
/// A wall-clock rollback can put an expired row after a live one. Wait for
/// that live row to expire before crossing it: reads skip every cursor up to
/// the recorded boundary. Limiting the window keeps each prune bounded.
fn prune(conn: &Connection, window_start: i64) -> rusqlite::Result<bool> {
    let mut expired = 0_i64;
    let mut newest_expired: Option<i64> = None;
    {
        let mut statement = conn.prepare_cached(PRUNE_CANDIDATES_SQL)?;
        let mut rows = statement.query([PRUNE_BATCH])?;
        while let Some(row) = rows.next()? {
            if row.get::<_, i64>(1)? >= window_start {
                break;
            }
            newest_expired = Some(row.get(0)?);
            expired += 1;
        }
    }
    let Some(newest_expired) = newest_expired else {
        return Ok(false);
    };
    conn.execute(
        "DELETE FROM step_feed WHERE feed_cursor<=?1 AND committed_at_ms<?2",
        params![newest_expired, window_start],
    )?;
    conn.execute(
        "UPDATE step_feed_state SET pruned_through=MAX(pruned_through,?1) WHERE id=1",
        [newest_expired],
    )?;
    Ok(expired == PRUNE_BATCH)
}

/// Walks the table from its oldest row, which reads only what the next prune
/// deletes. With the index on `committed_at_ms`, SQLite would sort a whole day.
const EXPIRED_THROUGH_SQL: &str =
    "SELECT MAX(pruned_through,COALESCE((SELECT MAX(feed_cursor) FROM step_feed
             WHERE feed_cursor<COALESCE((SELECT feed_cursor FROM step_feed NOT INDEXED
                 WHERE committed_at_ms>=?1 ORDER BY feed_cursor LIMIT 1),9223372036854775807)),0))
         FROM step_feed_state WHERE id=1";

// With no live cursor, the walk uses i64::MAX as its exclusive end. Seek
// directly to the last row below that end instead.
const ALL_EXPIRED_THROUGH_SQL: &str =
    "SELECT MAX(pruned_through,COALESCE((SELECT MAX(feed_cursor) FROM step_feed
             WHERE feed_cursor<9223372036854775807),0)) FROM step_feed_state WHERE id=1";

fn has_live_rows(conn: &Connection, window_start: i64) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT 1 FROM step_feed INDEXED BY step_feed_committed WHERE committed_at_ms>=?1 LIMIT 1",
    )?
    .exists([window_start])
}

/// The newest cursor the feed no longer serves: deleted, or in the expired prefix
/// that the next prune deletes. Like [`prune`], this stops at the first live row.
fn expired_through(conn: &Connection, window_start: i64) -> rusqlite::Result<i64> {
    expired_through_with_live(conn, window_start, has_live_rows(conn, window_start)?)
}

fn expired_through_with_live(
    conn: &Connection,
    window_start: i64,
    live: bool,
) -> rusqlite::Result<i64> {
    if live {
        conn.prepare_cached(EXPIRED_THROUGH_SQL)?
            .query_row([window_start], |row| row.get(0))
    } else {
        conn.prepare_cached(ALL_EXPIRED_THROUGH_SQL)?
            .query_row([], |row| row.get(0))
    }
}

fn read_limit(limit: Option<u32>) -> Result<u32, FeedError> {
    let limit = limit.unwrap_or(READ_DEFAULT_LIMIT);
    if limit == 0 {
        return Err(refused(
            "invalid_request",
            "limit must be at least 1".into(),
        ));
    }
    if limit > READ_MAX_LIMIT {
        return Err(refused(
            "range_too_large",
            format!("limit {limit} is above the maximum of {READ_MAX_LIMIT}"),
        ));
    }
    Ok(limit)
}

fn request_cursor(field: &str, text: &str) -> Result<i64, FeedError> {
    decode_cursor(text).ok_or_else(|| {
        refused(
            "invalid_request",
            format!("{field} {text:?} is not a cursor astrocyte issued"),
        )
    })
}

fn check_cursor(
    field: &str,
    cursor: i64,
    expired_through: i64,
    through: i64,
) -> Result<(), FeedError> {
    // A cursor past the newest one comes from a ledger that a restored backup or an
    // undone update has replaced.
    if !(expired_through..=through).contains(&cursor) {
        return Err(FeedError::Refused(FeedRefusal {
            code: "cursor_expired",
            message: format!(
                "{field} is older than the rows the feed still holds, or newer than its \
                 newest one; reload history with usage.cache.steps and read from through"
            ),
            detail: Some(serde_json::json!({ "through": encode_cursor(through) })),
        }));
    }
    Ok(())
}

/// One `usage.steps.read` page, read in one snapshot. Superseded rows (an
/// identity with a newer row) are left out, even when the newer row is hidden
/// by the origin filter. Rows that expired before `now_ms` are not served.
pub fn read(
    conn: &Connection,
    now_ms: i64,
    request: FeedReadRequest,
) -> Result<FeedPage, FeedError> {
    let filter = FeedFilter::from_pair(request.harness, request.session)
        .map_err(|message| refused("invalid_request", message.into()))?;
    let limit = read_limit(request.limit)?;
    let through = through(conn)?;
    let window_start = now_ms.saturating_sub(FEED_WINDOW_MS);
    let expired_through = expired_through(conn, window_start)?;
    let after = match request.after.as_deref() {
        None => expired_through,
        Some(text) => request_cursor("after", text)?,
    };
    check_cursor("after", after, expired_through, through)?;
    let fetch = i64::from(limit) + 1;
    let evidence_start = evidence::retained_from(now_ms);
    let unmanaged = request.origin == Origin::Unmanaged;
    let mut statement = conn.prepare_cached(if filter.is_some() {
        FILTERED_READ_SQL
    } else if unmanaged {
        UNMANAGED_READ_SQL
    } else {
        READ_SQL
    })?;
    let mut joined = if let Some(filter) = filter {
        statement.query(params![
            after,
            through,
            fetch,
            window_start,
            evidence_start,
            unmanaged,
            filter.harness,
            filter.session
        ])?
    } else if unmanaged {
        statement.query(params![after, through, fetch, window_start, evidence_start])?
    } else {
        statement.query(params![
            after,
            through,
            fetch,
            window_start,
            evidence_start,
            unmanaged
        ])?
    };
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut rows = Vec::new();
    let mut last_cursor = None;
    let mut next = None;
    let mut recorded = step_turn::FileLookup::new(conn);
    while let Some(joined) = joined.next()? {
        // The extra row only establishes that another page exists. Decode its
        // body and evidence only when it becomes a visible row on a later read.
        if rows.len() == limit {
            next = last_cursor.map(encode_cursor);
            break;
        }
        let cursor = joined.get(0)?;
        let body: String = joined.get(1)?;
        let mut row = decode_read_row(cursor, &body)?;
        // The feed schema does not enforce that the body names the joined step.
        for (key, column) in [("harness", 7), ("step_ref", 8)] {
            let body_key = row.get(key).and_then(Value::as_str).map(str::as_bytes);
            if !matches!(joined.get_ref(column)?, ValueRef::Text(stored) if body_key == Some(stored))
            {
                return Err(read_body_error(serde::de::Error::custom(
                    "feed row identity does not match its stored keys",
                ))
                .into());
            }
        }
        apply_read_file_fields(&mut recorded, &mut row)?;
        // The evidence row's runner is not served, but it still has to decode as text.
        let _: Option<String> = joined.get(2)?;
        if let Some(facts) = joined.get::<_, Option<String>>(3)? {
            evidence::apply_map_facts(&mut row, &facts, joined.get(4)?, joined.get(5)?)?;
        }
        let cause: Option<String> = joined.get(6)?;
        set_read_cause(&mut row, cause.as_deref().map(Cause::from_wire));
        rows.push(Value::Object(row));
        last_cursor = Some(cursor);
    }
    Ok(FeedPage {
        rows,
        next,
        through: encode_cursor(through),
    })
}

fn read_body_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(1, rusqlite::types::Type::Text, Box::new(error))
}

fn decode_read_row(cursor: i64, body: &str) -> rusqlite::Result<Map<String, Value>> {
    let mut row: Map<String, Value> = serde_json::from_str(body).map_err(read_body_error)?;
    row.insert("cursor".into(), Value::from(encode_cursor(cursor)));
    Ok(row)
}

fn apply_read_file_fields(
    lookup: &mut step_turn::FileLookup<'_>,
    row: &mut Map<String, Value>,
) -> rusqlite::Result<()> {
    let source = row.get("source").and_then(Value::as_str).ok_or_else(|| {
        read_body_error(serde::de::Error::custom("feed row has no string source"))
    })?;
    // For file steps, the recorded call supplies the run ID and service tiers.
    if source == FeedSource::File.wire_name()
        && row
            .get("harness")
            .and_then(Value::as_str)
            .is_some_and(|harness| cache::CACHE_HARNESSES.contains(&harness))
    {
        let recorded = recorded_for_file(lookup, row)?;
        for (name, value) in [
            ("run_id", recorded.run_id),
            ("service_tier_applied", recorded.service_tier_applied),
            ("service_tier_served", recorded.service_tier_served),
        ] {
            row.remove(name);
            if let Some(value) = value {
                row.insert(name.into(), Value::from(value));
            }
        }
    }
    Ok(())
}

fn set_read_cause(row: &mut Map<String, Value>, cause: Option<Cause>) {
    row.remove("cause");
    if let Some(cause) = cause {
        row.insert("cause".into(), Value::from(cause.as_str()));
    }
}

#[cfg(test)]
mod read_tests;

#[cfg(test)]
mod origin_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::conn;

    #[test]
    fn step_feed_removes_published_late_detail_queue_entries() {
        use crate::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};

        let now = 2 * FEED_WINDOW_MS;
        for history in [2, 64] {
            let conn = conn();
            let record = |event: &EventRecordRequest| {
                let tx = conn.unchecked_transaction().unwrap();
                record_event_in_tx(&tx, event, now, DeliveryPath::Read).unwrap();
                tx.commit().unwrap();
            };
            let publish = || {
                let tx = conn.unchecked_transaction()?;
                let appended = append_changes(&tx, now, &[])?;
                tx.commit()?;
                Ok::<_, rusqlite::Error>(appended)
            };
            let count = |sql| conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap();
            let mut previous_pending = 0;
            for step in 0..history {
                let mut event: EventRecordRequest = serde_json::from_value(serde_json::json!({
                    "producer":"pi", "producer_ref":step.to_string(), "session":step.to_string(),
                    "charge_basis":"unknown", "occurred_at_ms":now, "measurements":[]
                }))
                .unwrap();
                record(&event);
                assert_eq!(publish().unwrap(), 1);
                let before = through(&conn).unwrap();
                event.step_detail.finish = Some("tool-calls".into());
                record(&event);
                let pending = count("SELECT max(pending_id) FROM step_detail_late");
                assert!(
                    pending > previous_pending,
                    "the saved cursor must not hide new work"
                );
                previous_pending = pending;
                if step == 0 {
                    conn.execute_batch(
                        "CREATE TEMP TRIGGER fail_feed BEFORE INSERT ON main.step_feed
                         BEGIN SELECT RAISE(ABORT, 'injected feed failure'); END;",
                    )
                    .unwrap();
                    assert!(publish().is_err());
                    assert_eq!(count("SELECT count(*) FROM step_detail_late"), 1);
                    assert_eq!(through(&conn).unwrap(), before);
                    conn.execute_batch("DROP TRIGGER fail_feed").unwrap();
                }
                assert_eq!(publish().unwrap(), 1);
                assert_eq!(count("SELECT count(*) FROM step_detail_late"), 0);
                let finish: String = conn
                    .query_row(
                        "SELECT json_extract(row_json,'$.finish') FROM step_feed WHERE feed_cursor>?1",
                        [before],
                        |row| row.get(0),
                    )
                    .unwrap();
                assert_eq!(finish, "tool-calls");
            }
            assert_eq!(
                count("SELECT count(*) FROM step_detail"),
                i64::from(history)
            );
            assert_eq!(publish().unwrap(), 0);
        }
    }

    #[test]
    fn step_feed_queue_upgrade_preserves_pending_ids_and_the_saved_cursor() {
        use crate::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
        use crate::store::{initialize_connection, MIGRATIONS};

        for pending in [false, true] {
            let conn = Connection::open_in_memory().unwrap();
            initialize_connection(&conn).unwrap();
            let mut migrations = MIGRATIONS.iter();
            let upgrade = loop {
                let migration = migrations.next().unwrap();
                if migration
                    .statements
                    .contains("RENAME TO step_detail_late_old")
                {
                    break migration;
                }
                conn.execute_batch(migration.statements).unwrap();
            };
            // Today's recorder reads the charge-basis decision and the credit
            // marks of every repeated call and writes how many turns a step had.
            // Later migrations add those tables and that column, so stand in for
            // them here.
            conn.execute_batch(
                "CREATE TABLE charge_basis_decision(event_key INTEGER PRIMARY KEY, producer_basis TEXT);
                 CREATE TABLE plan_credit(event_key INTEGER PRIMARY KEY, paid_credits INTEGER, provider_paid_credits INTEGER);
                 ALTER TABLE step_detail ADD COLUMN message_entries INTEGER;",
            )
            .unwrap();
            let event = |name| {
                let event: EventRecordRequest = serde_json::from_value(serde_json::json!({
                    "producer":"pi", "producer_ref":name, "session":"s",
                    "charge_basis":"unknown", "occurred_at_ms":100, "measurements":[]
                }))
                .unwrap();
                let tx = conn.unchecked_transaction().unwrap();
                record_event_in_tx(&tx, &event, 100, DeliveryPath::Read).unwrap();
                tx.commit().unwrap();
                event
            };
            let mut published = event("published");
            let mut retained = event("pending");
            let mut next = event("next");
            conn.execute("UPDATE step_feed_state SET cache_high_water=3", [])
                .unwrap();
            let add_detail = |event: &mut EventRecordRequest| {
                event.step_detail.finish = Some("tool-calls".into());
                let tx = conn.unchecked_transaction().unwrap();
                record_event_in_tx(&tx, event, 100, DeliveryPath::Read).unwrap();
                tx.commit().unwrap();
            };
            add_detail(&mut published);
            conn.execute("UPDATE step_detail_late SET pending_id=100", [])
                .unwrap();
            conn.execute("UPDATE step_feed_state SET late_detail_high_water=100", [])
                .unwrap();
            if pending {
                add_detail(&mut retained);
            }
            conn.execute_batch(upgrade.statements).unwrap();
            add_detail(&mut next);
            let ids = conn
                .prepare("SELECT pending_id FROM step_detail_late ORDER BY pending_id")
                .unwrap()
                .query_map([], |row| row.get::<_, i64>(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(ids, if pending { vec![101, 102] } else { vec![101] });
            let preserved: String = conn
                .query_row(
                    "SELECT finish FROM step_detail WHERE event_key=1",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(preserved, "tool-calls");
        }
    }

    fn runner_step(step_ref: &str, at: i64) -> RunnerStep {
        RunnerStep {
            runner: "broca".into(),
            evidence: Evidence {
                started_at_ms: Some(u64::try_from(at).unwrap()),
                ..Evidence::default()
            },
            harness: "pi".into(),
            session: "session".into(),
            run_id: "run".into(),
            step: cache::StepRow {
                cursor: 0,
                step_ref: step_ref.into(),
                occurred_at_ms: at,
                input: Some(100),
                cache_read: Some(50),
                cache_write: None,
                output: Some(10),
                reasoning: None,
                provider: Some("anthropic".into()),
                model: Some("model".into()),
                finish: None,
                context_limit: None,
                request_body_len: Some(1000),
                several_turns: false,
            },
            cache_write_5m: None,
            cache_write_1h: None,
            estimated: Vec::new(),
            cache_chain: None,
            message_id: None,
        }
    }

    #[test]
    fn a_runner_announcement_does_not_inherit_a_standalone_cache_hit() {
        use crate::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
        let conn = conn();
        let at = 2 * FEED_WINDOW_MS;
        let outside: EventRecordRequest = serde_json::from_value(serde_json::json!({
            "producer":"pi", "session":"session", "producer_ref":"outside",
            "occurred_at_ms":at, "charge_basis":"unknown", "measurements":[{
                "role":"cache_read", "unit":"token", "kind":"billed", "source":"fixture",
                "quantity_units":50000, "quantity_exponent":0
            }]
        }))
        .unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        record_event_in_tx(&tx, &outside, at, DeliveryPath::Read).unwrap();
        append_changes(&tx, at, &[]).unwrap();
        tx.commit().unwrap();
        let mut initial = runner_step("first", at + 1);
        initial.step.cache_read = Some(0);
        let latest = || {
            let body = newest_body(&conn, "pi", "first").unwrap().unwrap();
            serde_json::from_str::<Value>(&body).unwrap()
        };
        append_runner_step(&conn, at + 1, &initial).unwrap();
        assert_eq!(latest()["verdict"], "unknown");
        assert_eq!(latest()["prompt_dropped"], false);
        append_runner_step(&conn, at + 2, &runner_step("next", at + 2)).unwrap();
        assert_eq!(latest()["verdict"], "cold_start");
    }

    fn evidence_only_predecessor_cause(
        predecessor_account: &str,
        current_account: &str,
        evidence_age_ms: i64,
    ) -> cortexkit_usage_steps::Cause {
        let conn = conn();
        let first_at = 2 * FEED_WINDOW_MS;
        let current_at = first_at + 36 * 60 * 60 * 1000;
        let mut first = runner_step("first", first_at);
        first.evidence.account_ref = Some(predecessor_account.into());
        first.evidence.finished_at_ms = Some(u64::try_from(first_at + 1_000).unwrap());
        first.evidence.cache_ttl_ms = Some(3_600_000);
        append_runner_step(&conn, first_at, &first).unwrap();
        let mut current = runner_step("current", current_at);
        current.step.cache_read = Some(0);
        current.evidence.account_ref = Some(current_account.into());
        // Judge against `first` as for a recorded step, whose earlier steps the
        // ledger keeps: only the cause is left without a feed row to compare with.
        let earlier = runner_only_steps(&conn, "pi", "session", "current", current_at, 0).unwrap();
        let served =
            cache::unrecorded_step(&conn, "pi", "session", current.step, &earlier).unwrap();
        let body = row_body("pi", "session", FeedSource::Runner, &served, None)
            .unwrap()
            .to_string();
        evidence::save(
            &conn,
            current_at,
            "pi",
            "current",
            "broca",
            &current.evidence,
        )
        .unwrap();
        if evidence_age_ms > evidence::EVIDENCE_WINDOW_MS {
            conn.execute(
                "UPDATE step_evidence SET recorded_at_ms=?1 WHERE step_ref='first'",
                [current_at - evidence_age_ms],
            )
            .unwrap();
        }
        prune(&conn, current_at.saturating_sub(FEED_WINDOW_MS)).unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM step_feed WHERE step_ref='first'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            0,
            "the fixture must exercise an evidence-only predecessor"
        );
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM step_evidence WHERE step_ref='first'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            1,
            "the age cutoff must be enforced by the lookup, not fixture deletion"
        );
        append_body(&conn, current_at, &body, true, None).unwrap();
        evidence::cause(&conn, "pi", "current").unwrap().unwrap()
    }

    #[test]
    fn rewrite_evidence_only_predecessor_explains_account_change() {
        assert_eq!(
            evidence_only_predecessor_cause("account-a", "account-b", 0),
            cortexkit_usage_steps::Cause::AccountOrModelChanged
        );
    }

    #[test]
    fn rewrite_evidence_only_predecessor_explains_cache_expiry() {
        assert_eq!(
            evidence_only_predecessor_cause("account-a", "account-a", 0),
            cortexkit_usage_steps::Cause::CacheExpired
        );
    }

    #[test]
    fn rewrite_predecessor_outside_evidence_window_stays_unexplained() {
        assert_eq!(
            evidence_only_predecessor_cause(
                "account-a",
                "account-b",
                evidence::EVIDENCE_WINDOW_MS + 1,
            ),
            cortexkit_usage_steps::Cause::Unexplained
        );
    }

    #[test]
    fn rewrite_empty_evidence_only_predecessor_stays_unexplained() {
        let conn = conn();
        let first_at = 2 * FEED_WINDOW_MS;
        let current_at = first_at + 36 * 60 * 60 * 1000;
        let first = runner_step("first", first_at);
        let body = row_body(
            "pi",
            "session",
            FeedSource::Runner,
            &cache::unrecorded_step(&conn, "pi", "session", first.step, &[]).unwrap(),
            None,
        )
        .unwrap()
        .to_string();
        append_body(&conn, first_at, &body, true, None).unwrap();
        let mut current = runner_step("current", current_at);
        current.step.cache_read = Some(0);
        let earlier = runner_only_steps(&conn, "pi", "session", "current", current_at, 0).unwrap();
        let served =
            cache::unrecorded_step(&conn, "pi", "session", current.step, &earlier).unwrap();
        let body = row_body("pi", "session", FeedSource::File, &served, None)
            .unwrap()
            .to_string();
        prune(&conn, current_at.saturating_sub(FEED_WINDOW_MS)).unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT facts_json FROM step_evidence WHERE step_ref='first'",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap(),
            "{}"
        );
        append_body(&conn, current_at, &body, true, None).unwrap();
        assert_eq!(
            evidence::cause(&conn, "pi", "current").unwrap(),
            Some(cortexkit_usage_steps::Cause::Unexplained)
        );
    }

    #[test]
    fn rewrite_order_seeks_keep_start_time_ties_warmups_and_chain_moves() {
        let conn = conn();
        let mut first = runner_step("first", 100);
        first.evidence.started_at_ms = Some(300);
        first.evidence.warm_up = Some(true);
        append_runner_step(&conn, 1_000, &first).unwrap();
        let first_cursor: i64 = conn
            .query_row(
                "SELECT first_feed_cursor FROM step_evidence WHERE step_ref='first'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let mut earlier = runner_step("earlier", 200);
        earlier.evidence.started_at_ms = Some(100);
        earlier.step.model = Some("other-model".into());
        append_runner_step(&conn, 1_000, &earlier).unwrap();
        let mut last = runner_step("last", 300);
        last.step.cache_read = Some(0);
        append_runner_step(&conn, 1_000, &last).unwrap();
        assert_eq!(
            evidence::cause(&conn, "pi", "last").unwrap(),
            Some(cortexkit_usage_steps::Cause::Unexplained)
        );
        first.evidence.started_at_ms = Some(500);
        append_runner_step(&conn, 1_000, &first).unwrap();
        assert_eq!(
            evidence::cause(&conn, "pi", "last")
                .unwrap()
                .unwrap()
                .as_str(),
            "account_or_model_changed"
        );
        assert_eq!(
            conn.query_row(
                "SELECT first_feed_cursor FROM step_evidence WHERE step_ref='first'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            first_cursor
        );
        let last: Value =
            serde_json::from_str(&newest_body(&conn, "pi", "last").unwrap().unwrap()).unwrap();
        assert_eq!(last["cause"], "account_or_model_changed");
    }

    #[test]
    fn rewrite_expired_evidence_keeps_live_steps_as_unknown_neighbours() {
        let conn = conn();
        let mut first = runner_step("first", 100);
        first.step.model = Some("other-model".into());
        append_runner_step(&conn, 1_000, &first).unwrap();
        let mut last = runner_step("last", 200);
        last.step.cache_read = Some(0);
        let earlier = runner_only_steps(&conn, "pi", "session", "last", 200, 0).unwrap();
        let served = cache::unrecorded_step(&conn, "pi", "session", last.step, &earlier).unwrap();
        let body = row_body("pi", "session", FeedSource::File, &served, None)
            .unwrap()
            .to_string();
        append_body(&conn, 1_000, &body, true, None).unwrap();
        assert_eq!(
            evidence::cause(&conn, "pi", "last")
                .unwrap()
                .unwrap()
                .as_str(),
            "unexplained"
        );
        conn.execute(
            "UPDATE step_evidence SET recorded_at_ms=?1 WHERE step_ref='first'",
            [1_000 - evidence::EVIDENCE_WINDOW_MS - 1],
        )
        .unwrap();
        evidence::prune(&conn, 1_000).unwrap();
        append_body(&conn, 1_000, &body, true, None).unwrap();
        assert_eq!(
            evidence::cause(&conn, "pi", "last")
                .unwrap()
                .unwrap()
                .as_str(),
            "account_or_model_changed"
        );
        assert_eq!(
            conn.query_row(
                "SELECT runner,facts_json,recorded_at_ms FROM step_evidence WHERE step_ref='first'",
                [],
                |row| Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?
                ))
            )
            .unwrap(),
            (None, "{}".into(), 1_000)
        );
    }

    #[test]
    fn regression_runner_first_positive_revises_retained_earlier_verdicts() {
        let mut costs = Vec::new();
        for earlier in [10_i64, 1_000] {
            let conn = conn();
            let tx = conn.unchecked_transaction().unwrap();
            for at in 1..=earlier {
                let mut step = runner_step(&format!("old-{at}"), at);
                step.harness = "broca".into();
                step.step.cache_read = Some(0);
                append_runner_step(&tx, 2_000, &step).unwrap();
            }
            let mut positive = runner_step("positive", earlier + 1);
            positive.harness = "broca".into();
            let counter = crate::store::VmCounter::start(&tx);
            append_runner_step(&tx, 2_000, &positive).unwrap();
            costs.push(counter.steps());
            let corrected: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM step_feed WHERE feed_cursor>?1 AND step_ref LIKE 'old-%'
                 AND json_extract(row_json,'$.verdict') IN ('cold_start','stable')",
                    [earlier],
                    |row| row.get(0),
                )
                .unwrap();
            let first: Value =
                serde_json::from_str(&newest_body(&tx, "broca", "old-1").unwrap().unwrap())
                    .unwrap();
            assert_eq!(first["verdict"], "cold_start");
            assert_eq!(corrected, earlier);
            tx.commit().unwrap();
        }
        eprintln!("runner first-positive append at 10 / 1000 earlier rows: {costs:?} VM steps");
        assert!(costs[1] < costs[0] * 125, "{costs:?}");
    }

    /// A failed live request has an empty prompt: it is no dropped prompt, and
    /// the next live step is compared with the last answered one.
    #[test]
    fn an_empty_live_prompt_neither_drops_nor_becomes_the_baseline() {
        let conn = conn();
        let mut warm = runner_step("warm", 1);
        warm.step.cache_read = Some(40_000);
        append_runner_step(&conn, 10, &warm).unwrap();
        for (step_ref, at, count) in [("absent", 2, None), ("zero", 3, Some(0))] {
            let mut failed = runner_step(step_ref, at);
            failed.step.input = count;
            failed.step.cache_read = count;
            append_runner_step(&conn, 10, &failed).unwrap();
        }
        let mut lost = runner_step("lost", 4);
        lost.step.cache_read = Some(10_000);
        append_runner_step(&conn, 10, &lost).unwrap();
        let served = |step_ref: &str| -> Value {
            serde_json::from_str(&newest_body(&conn, "pi", step_ref).unwrap().unwrap()).unwrap()
        };
        for step_ref in ["absent", "zero"] {
            assert_eq!(served(step_ref)["prompt"], 0);
            assert_eq!(served(step_ref)["prompt_dropped"], false, "{step_ref}");
        }
        assert_eq!(served("lost")["verdict"], "bust");
        assert_eq!(served("lost")["prompt_dropped"], true);
    }

    #[test]
    fn rewrite_runner_append_work_is_independent_of_session_history() {
        let mut costs = Vec::new();
        for count in [1_000, 10_000] {
            let conn = conn();
            let step = runner_step("seed", 1);
            append_runner_step(&conn, 20_000, &step).unwrap();
            let mut body: Value =
                serde_json::from_str(&newest_body(&conn, "pi", "seed").unwrap().unwrap()).unwrap();
            // Seed immutable emissions directly so fixture construction does not
            // hide the cost of the one real append measured below.
            for index in 1..count {
                body["step_ref"] = format!("seed-{index}").into();
                body["occurred_at_ms"] = index.into();
                evidence::save(
                    &conn,
                    20_000,
                    "pi",
                    body["step_ref"].as_str().unwrap(),
                    "broca",
                    &Evidence::default(),
                )
                .unwrap();
                conn.execute("INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                    VALUES ('pi',?1,'runner','session',20000,?2)",
                    params![body["step_ref"].as_str(), body.to_string()]).unwrap();
            }
            let counter = crate::store::VmCounter::start(&conn);
            assert_eq!(
                append_runner_step(&conn, 20_000, &runner_step("new", 15_000)).unwrap(),
                RunnerAppend::Appended
            );
            costs.push(counter.steps());
            let stored: Value =
                serde_json::from_str(&newest_body(&conn, "pi", "new").unwrap().unwrap()).unwrap();
            assert_eq!(stored["cache_read"], 50);
            assert_eq!(stored["cause"], "unexplained");
        }
        eprintln!("runner append VM instructions at 1,000 / 10,000 steps: {costs:?}");
        assert!(
            costs[1] < costs[0] + 200,
            "runner append scanned session history: {costs:?}"
        );
    }

    #[test]
    fn rewrite_runner_witness_queries_seek_their_indexes() {
        let conn = conn();
        for (sql, index) in [
            (RUNNER_PREVIOUS_SQL, "step_evidence_runner_previous"),
            (RUNNER_CACHE_SQL, "step_evidence_runner_cache"),
            (RUNNER_PROMPTED_CACHE_SQL, "step_evidence_runner_cache"),
            (RUNNER_POSITIVE_SQL, "step_evidence_runner_positive"),
        ] {
            let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let values: Vec<&dyn rusqlite::ToSql> = if sql == RUNNER_POSITIVE_SQL {
                vec![&"pi", &"session", &"excluded", &0]
            } else {
                vec![&"pi", &"session", &"excluded", &100, &0]
            };
            let plan = statement
                .query_map(values.as_slice(), |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert!(
                plan.iter()
                    .any(|line| line.contains(&format!("SEARCH e USING INDEX {index}"))),
                "{plan:?}"
            );
            assert!(
                plan.iter()
                    .any(|line| line.contains("SEARCH f USING INTEGER PRIMARY KEY")),
                "{plan:?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|line| line.contains("SCAN") || line.contains("TEMP B-TREE")),
                "{plan:?}"
            );
        }
    }

    fn full_runner_only_steps(
        conn: &Connection,
        harness: &str,
        session: &str,
        step_ref: &str,
    ) -> Vec<cache::UnrecordedStep> {
        // Retain the original full-list query as an independent retrieval oracle.
        conn.prepare(
            "SELECT f.row_json FROM step_feed f
             WHERE f.harness=?1 AND f.session=?2 AND f.source='runner' AND f.step_ref<>?3
               AND NOT EXISTS (SELECT 1 FROM step_feed n WHERE n.harness=f.harness
                   AND n.step_ref=f.step_ref AND n.feed_cursor>f.feed_cursor)",
        )
        .unwrap()
        .query_map(params![harness, session, step_ref], |row| {
            row.get::<_, String>(0)
        })
        .unwrap()
        .map(|body| unrecorded_body(&body.unwrap()).unwrap())
        .collect()
    }

    fn witness_signature(
        rows: &[cache::UnrecordedStep],
        at: i64,
    ) -> (
        Option<cache::UnrecordedStep>,
        Option<cache::UnrecordedStep>,
        bool,
    ) {
        let earlier = || rows.iter().copied().filter(|row| row.occurred_at_ms < at);
        (
            earlier().max_by_key(|row| row.occurred_at_ms),
            earlier()
                .filter(|row| row.counts.is_baseline())
                .max_by_key(|row| row.occurred_at_ms),
            rows.iter()
                .any(|row| row.counts.cache_read.is_some_and(|read| read > 0)),
        )
    }

    #[test]
    fn rewrite_runner_witnesses_match_full_lists_in_randomized_sessions() {
        let conn = conn();
        let mut random = 0x51a7_332du64;
        let mut next = || {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            random >> 32
        };
        let mut later_positive = 0;
        let mut equal_times = 0;
        let mut replacements = 0;
        for emission in 0..400 {
            let mut step = runner_step(
                &format!("step-{}", next() % 48),
                i64::try_from(next() % 16 + 1).unwrap(),
            );
            step.session = format!("session-{}", next() % 2);
            step.harness = if next() % 2 == 0 { "pi" } else { "broca" }.into();
            step.runner = if next() % 2 == 0 { "broca" } else { "thalamus" }.into();
            step.step.cache_read = match next() % 3 {
                0 => None,
                1 => Some(0),
                _ => Some(10 + next() % 100),
            };
            if next() % 2 == 0 {
                step.step.input = None;
            }
            step.step.request_body_len = Some(next() % 10_000);
            let full =
                full_runner_only_steps(&conn, &step.harness, &step.session, &step.step.step_ref);
            let sought = runner_only_steps(
                &conn,
                &step.harness,
                &step.session,
                &step.step.step_ref,
                step.step.occurred_at_ms,
                0,
            )
            .unwrap();
            assert_eq!(
                witness_signature(&sought, step.step.occurred_at_ms),
                witness_signature(&full, step.step.occurred_at_ms),
                "emission {emission}"
            );
            let expected = cache::unrecorded_step(
                &conn,
                &step.harness,
                &step.session,
                step.step.clone(),
                &full,
            )
            .unwrap();
            assert_eq!(
                cache::unrecorded_step(
                    &conn,
                    &step.harness,
                    &step.session,
                    step.step.clone(),
                    &sought
                )
                .unwrap(),
                expected,
                "emission {emission}"
            );
            later_positive += usize::from(full.iter().any(|row| {
                row.occurred_at_ms > step.step.occurred_at_ms
                    && row.counts.cache_read.is_some_and(|read| read > 0)
            }));
            equal_times += usize::from(
                full.iter()
                    .any(|row| row.occurred_at_ms == step.step.occurred_at_ms),
            );
            replacements += usize::from(
                newest_body(&conn, &step.harness, &step.step.step_ref)
                    .unwrap()
                    .is_some(),
            );
            if next() % 3 == 0 {
                let body = row_body(
                    &step.harness,
                    &step.session,
                    FeedSource::File,
                    &expected,
                    None,
                )
                .unwrap()
                .to_string();
                append_body(&conn, 20_000, &body, true, None).unwrap();
            } else {
                append_runner_step(&conn, 20_000, &step).unwrap();
            }
            if emission % 37 == 0 {
                // A replacement can keep the feed row alive after its original
                // event facts expire. The old list still includes that row.
                conn.execute(
                    "UPDATE step_evidence SET recorded_at_ms=?3 WHERE harness=?1 AND step_ref=?2",
                    params![
                        step.harness,
                        step.step.step_ref,
                        20_000 - evidence::EVIDENCE_WINDOW_MS - 1
                    ],
                )
                .unwrap();
                evidence::prune(&conn, 20_000).unwrap();
                assert_eq!(conn.query_row("SELECT runner,facts_json FROM step_evidence WHERE harness=?1 AND step_ref=?2",
                    params![step.harness,step.step.step_ref],|row|Ok((row.get::<_,Option<String>>(0)?,row.get::<_,String>(1)?))).unwrap(),(None,"{}".into()));
                for at in [step.step.occurred_at_ms, step.step.occurred_at_ms + 1, 30] {
                    let full = full_runner_only_steps(&conn, &step.harness, &step.session, "probe");
                    let sought =
                        runner_only_steps(&conn, &step.harness, &step.session, "probe", at, 0)
                            .unwrap();
                    assert_eq!(
                        witness_signature(&sought, at),
                        witness_signature(&full, at),
                        "expired evidence at emission {emission}"
                    );
                }
            }
        }
        assert!(later_positive>0 && equal_times>0 && replacements>0,
            "fixture missed later reads, ties or replacements: {later_positive}/{equal_times}/{replacements}");
    }

    fn feed_rows(conn: &Connection, committed_at_ms: i64, count: usize) {
        for _ in 0..count {
            conn.execute(
                "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                 VALUES ('pi','s','file','x',?1,'{}')",
                [committed_at_ms],
            )
            .unwrap();
        }
    }

    fn prune_steps(conn: &Connection, window_start: i64) -> u64 {
        let counter = crate::store::VmCounter::start(conn);
        prune(conn, window_start).unwrap();
        counter.steps()
    }

    #[test]
    fn pruning_with_nothing_expired_costs_the_same_whatever_the_feed_holds() {
        let mut costs = Vec::new();
        for live_rows in [1_000, 10_000] {
            let conn = conn();
            feed_rows(&conn, 200, live_rows);
            costs.push(prune_steps(&conn, 100));
            let kept: i64 = conn
                .query_row("SELECT COUNT(*) FROM step_feed", [], |row| row.get(0))
                .unwrap();
            assert_eq!(kept, i64::try_from(live_rows).unwrap());
        }
        assert!(
            costs[1] < costs[0] + 100,
            "an append with nothing expired must not read the whole feed: {costs:?}"
        );
    }

    #[test]
    fn finding_the_newest_expired_row_costs_the_same_whatever_the_feed_holds() {
        let costs = [1_000, 10_000].map(|live_rows| {
            let conn = conn();
            feed_rows(&conn, 50, 3);
            feed_rows(&conn, 200, live_rows);
            let counter = crate::store::VmCounter::start(&conn);
            assert_eq!(expired_through(&conn, 100).unwrap(), 3);
            counter.steps()
        });
        assert!(
            costs[1] < costs[0] + 100,
            "every read of the feed runs this, so it must not read a whole day: {costs:?}"
        );
    }

    #[test]
    fn regression_feed_clock_rollback_does_not_hide_retained_rows() {
        let conn = conn();
        for (id, at) in [
            ("live", 3_600_000),
            ("expired", 1),
            ("later", FEED_WINDOW_MS + 2),
        ] {
            let tx = conn.unchecked_transaction().unwrap();
            assert_eq!(
                append_runner_step(&tx, at, &runner_step(id, at)).unwrap(),
                RunnerAppend::Appended
            );
            prune_expired(&tx, at).unwrap();
            tx.commit().unwrap();
        }
        // The expired step between the two live ones is not served, whether
        // the read selects a session or not. With one row per page it doesn't
        // take the place of a live one either.
        let step = runner_step("live", 3_600_000);
        for session in [None, Some((step.harness, step.session))] {
            let (harness, session) = session.unzip();
            for limit in [None, Some(1)] {
                let mut steps = Vec::new();
                let mut pages = Vec::new();
                let mut after = None;
                loop {
                    let page = read(
                        &conn,
                        FEED_WINDOW_MS + 2,
                        FeedReadRequest {
                            after: after.clone(),
                            limit,
                            harness: harness.clone(),
                            session: session.clone(),
                            origin: Origin::CortexKit,
                        },
                    )
                    .unwrap();
                    pages.push(page.rows.len());
                    steps.extend(
                        page.rows
                            .iter()
                            .map(|row| row["step_ref"].as_str().unwrap().to_owned()),
                    );
                    after = page.next;
                    if after.is_none() {
                        break;
                    }
                }
                assert_eq!(steps, ["live", "later"], "session {session:?}");
                assert_eq!(pages, if limit.is_some() { vec![1, 1] } else { vec![2] });
            }
        }
        let (pruned, first_live): (i64, i64) = conn.query_row(
            "SELECT pruned_through,(SELECT MIN(feed_cursor) FROM step_feed WHERE step_ref='live') FROM step_feed_state",
            [], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert!(pruned < first_live);
    }

    /// An expired row can wait for the next prune. Until then it is not served, and
    /// the verdict of a new step doesn't look at it.
    #[test]
    fn an_expired_row_changes_no_answer_while_it_waits_for_the_prune() {
        let first_at = FEED_WINDOW_MS;
        let now = first_at + FEED_WINDOW_MS + 1;
        let answers = [true, false].map(|pruned| {
            let conn = conn();
            let mut first = runner_step("first", first_at);
            first.step.cache_read = Some(90);
            append_runner_step(&conn, first_at, &first).unwrap();
            if pruned {
                prune_expired(&conn, now).unwrap();
            }
            let rows: i64 = conn
                .query_row("SELECT COUNT(*) FROM step_feed", [], |row| row.get(0))
                .unwrap();
            assert_eq!(rows, i64::from(!pruned));
            let mut second = runner_step("second", now - 1);
            second.step.cache_read = Some(0);
            append_runner_step(&conn, now, &second).unwrap();
            let request = |after: Option<&str>| FeedReadRequest {
                after: after.map(str::to_owned),
                limit: None,
                harness: None,
                session: None,
                origin: Origin::CortexKit,
            };
            // Before the window, and from a newer ledger that a backup has replaced.
            let [refused, ahead] =
                ["c0", "c3"].map(|after| match read(&conn, now, request(Some(after))) {
                    Err(FeedError::Refused(refusal)) => refusal,
                    other => panic!("{after} was not refused: {other:?}"),
                });
            assert_eq!(ahead, refused);
            (read(&conn, now, request(None)).unwrap(), refused)
        });
        assert_eq!(answers[0], answers[1]);
        assert_eq!(answers[0].0.rows.len(), 1);
        assert_eq!(answers[0].0.rows[0]["verdict"], "unknown");
        assert_eq!(answers[0].1.code, "cursor_expired");
    }

    #[test]
    fn pruning_deletes_the_oldest_expired_rows_and_records_the_cursor() {
        let conn = conn();
        feed_rows(&conn, 50, 3);
        feed_rows(&conn, 200, 2);
        prune(&conn, 100).unwrap();
        let left: Vec<i64> = conn
            .prepare("SELECT committed_at_ms FROM step_feed ORDER BY feed_cursor")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(left, [200, 200]);
        let (pruned, oldest_kept): (i64, i64) = conn
            .query_row(
                "SELECT pruned_through, (SELECT MIN(feed_cursor) FROM step_feed)
                 FROM step_feed_state WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(pruned + 1, oldest_kept);
    }

    #[test]
    fn step_message_lookup_seeks_cursor_and_message_keys() {
        let conn = conn();
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {MESSAGE_ID_SQL}"))
            .unwrap()
            .query_map([1], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        for table in ["s", "m"] {
            assert!(plan.iter().any(|line| line.contains(&format!("SEARCH {table} USING INTEGER PRIMARY KEY"))), "{plan:?}");
        }
        assert!(!plan.iter().any(|line| line.contains("SCAN")), "{plan:?}");
    }

    #[test]
    fn newest_cache_chain_lookup_seeks_the_step_feed_identity_index() {
        let conn = conn();
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {NEWEST_CACHE_CHAIN_SQL}"))
            .unwrap()
            .query_map(["pi", "msg_a"], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            plan,
            ["SEARCH step_feed USING INDEX step_feed_identity (harness=? AND step_ref=?)"]
        );
    }

    #[test]
    fn filtered_read_seeks_the_session_cursor_index() {
        let conn = conn();
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {FILTERED_READ_SQL}"))
            .unwrap()
            .query_map(params![0, 100, 3, 0, 0, false, "pi", "chosen"], |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        println!("filtered read query plan: {plan:?}");
        assert!(
            plan.iter().any(|line| {
                line.contains("SEARCH f USING INDEX step_feed_session_cursor")
                    && line.contains("harness=? AND session=? AND feed_cursor>?")
            }),
            "filtered read must seek its session cursor index: {plan:?}"
        );
        assert!(
            plan.iter()
                .filter(|line| line.contains("SCAN "))
                .all(|line| line == "SCAN page"),
            "filtered read must not scan step_feed: {plan:?}"
        );
    }

    #[test]
    fn a_newer_identity_in_another_session_supersedes_a_filtered_row() {
        let conn = conn();
        for session in ["chosen", "other"] {
            let body = serde_json::json!({
                "harness": "pi", "session": session, "step_ref": "same", "source": "file"
            });
            conn.execute(
                "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                 VALUES ('pi','same','file',?1,0,?2)",
                params![session, body.to_string()],
            )
            .unwrap();
        }
        let page = read(
            &conn,
            0,
            serde_json::from_value(serde_json::json!({"harness": "pi", "session": "chosen"}))
                .unwrap(),
        )
        .unwrap();
        assert!(page.rows.is_empty());
        assert_eq!(page.next, None);
        assert_eq!(page.through, "c2");
    }
}
