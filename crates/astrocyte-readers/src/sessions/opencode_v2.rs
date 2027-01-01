//! Read-only OpenCode 2 `session_message` usage. The `session_v2` marker is
//! required because OpenCode 1 also created a `session_message` table.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use rusqlite::types::Value;
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;

use super::opencode::{
    OpenCodeMessage, OpenCodeReadError, OpenCodeScanCost, OpenCodeSessionsCreated,
};
use super::opencode_rows::{data_bytes, Budget, OpenCall, PageLimits, RowContext, Rows};
use super::opencode_schema::{
    counted_query_row, read_session_details, sqlite_error, table_exists, with_read_snapshot,
    OpenCodeSetAside,
};
use crate::TokenBreakdown;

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

/// The same for a row, whose `type` is in the seventh column.
fn holds_call(row: &rusqlite::Row<'_>) -> bool {
    row.get_ref(6)
        .is_ok_and(|kind| matches!(kind.as_str(), Ok("assistant" | COMPACTION)))
}

/// Per-session finality and copied-history boundary for a shared store.
#[derive(Clone, Copy, Default)]
pub struct SessionPolicy {
    pub settled: bool,
    pub imported_through_seq: Option<u64>,
    /// Another source records the compactions of this session. Their rows then
    /// hold no call: they're neither recorded nor waited for.
    pub skip_compactions: bool,
    /// Report when this session was created, with its calls.
    pub read_created: bool,
    /// Return completed error replies with no tokens for the payer join.
    pub read_without_tokens: bool,
}

#[derive(Deserialize)]
struct Message {
    /// Only compactions have one: `running`, then `completed` or `failed`.
    #[serde(default, deserialize_with = "super::lenient::string")]
    status: Option<String>,
    model: Option<Model>,
    agent: Option<String>,
    #[serde(default, deserialize_with = "present_tokens")]
    tokens: Option<Option<Tokens>>,
    error: Option<serde::de::IgnoredAny>,
    time: Option<Time>,
    #[serde(default, deserialize_with = "super::lenient::string")]
    finish: Option<String>,
}

// Only an omitted member identifies a reply whose counts the payer can supply.
fn present_tokens<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<Tokens>>, D::Error> {
    Option::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
struct Model {
    #[serde(rename = "providerID")]
    provider: String,
    id: String,
}

fn claude_agent_sessions(data: &str) -> Vec<String> {
    #[derive(Deserialize)]
    struct Content<'a> {
        #[serde(borrow)]
        content: Vec<&'a serde_json::value::RawValue>,
    }

    #[derive(Deserialize)]
    struct Part {
        native: serde_json::Value,
    }

    let Ok(data) = serde_json::from_str::<Content<'_>>(data) else {
        return Vec::new();
    };
    // Unknown or malformed parts don't make the rest of the reply unreadable.
    data.content
        .into_iter()
        .filter(|part| part.get().trim_start().starts_with('{'))
        .filter_map(|part| serde_json::from_str::<Part>(part.get()).ok())
        .filter_map(|part| part.native.get("sessionID")?.as_str().map(str::to_owned))
        .collect()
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

/// Every message after one rowid through another, in their order. Only calls bring
/// their data: a user message can hold large attachments.
pub(super) const V2_NEW_ROWS: &str = concat!(
    "SELECT rowid,id,session_id,time_updated,CASE WHEN type IN ",
    call_types!(),
    " THEN data END,seq,type FROM session_message
     WHERE rowid>?1 AND rowid<=?2 ORDER BY rowid"
);

/// One message by its ID, if it holds a call.
pub(super) const V2_CALL: &str = concat!(
    "SELECT rowid,id,session_id,time_updated,data,seq,type FROM session_message
     WHERE id=?1 AND type IN ",
    call_types!()
);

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
    pub limits: PageLimits<'a>,
}

#[derive(Debug, Default)]
pub struct EndedSessionsPage {
    pub rows: Rows,
    pub sessions_created: OpenCodeSessionsCreated,
    pub cost: OpenCodeScanCost,
    /// How many rows the page read, whatever they hold.
    pub read: usize,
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
        let mut budget = Budget::start(request.limits);
        let mut page = EndedSessionsPage::default();
        let context = RowContext {
            connection,
            legacy: table_exists(connection, &mut page.cost, "message")
                .map_err(|e| sqlite_error(stop, "detect OpenCode 1 table", e))?,
            now_ms,
            stop,
            sessions,
            first_seen_ms: None,
        };
        for session in request.sessions {
            let position = request.position.filter(|_| page.finished == 0);
            let after = session_start(connection, &mut page.cost, session, position, stop)?;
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
                take_row(row, &context, &mut page.rows)?;
                if holds_call(row) {
                    page.call_ids.push(message_id.clone());
                }
                page.read += 1;
                budget.spend(data_bytes(row));
                if budget.is_spent() {
                    let seq = row
                        .get(5)
                        .map_err(|e| sqlite_error(stop, "read OpenCode 2 sequence", e))?;
                    page.position = Some(SessionPosition { seq, message_id });
                    break;
                }
            }
            drop(rows);
            page.cost.add_statement(&statement);
            if page.position.is_some() {
                break;
            }
            page.finished += 1;
            if budget.is_spent() {
                break;
            }
        }
        page.sessions_created =
            read_session_details(&context, &mut page.rows.messages, true, &mut page.cost)?;
        Ok(page)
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

/// Decode a row into a call, an open call or evidence. Other rows hold nothing.
pub(super) fn take_row(
    row: &rusqlite::Row<'_>,
    context: &RowContext<'_>,
    out: &mut Rows,
) -> Result<(), OpenCodeReadError> {
    let stop = context.stop;
    if stop.load(Ordering::Relaxed) {
        return Err(OpenCodeReadError::Stopped);
    }
    if !holds_call(row) {
        return Ok(());
    }
    let rowid: i64 = row
        .get(0)
        .map_err(|e| sqlite_error(stop, "read OpenCode 2 rowid", e))?;
    let id: String = row
        .get(1)
        .map_err(|e| sqlite_error(stop, "read OpenCode 2 id", e))?;
    let decoded = (|| -> Result<Option<OpenCodeMessage>, String> {
        let session_id: String = row.get(2).map_err(|e| format!("read session: {e}"))?;
        let policy = (context.sessions)(&session_id);
        let compaction = row
            .get_ref(6)
            .and_then(|kind| Ok(kind.as_str()? == COMPACTION))
            .map_err(|e| format!("read type: {e}"))?;
        if compaction && policy.skip_compactions {
            return Ok(None);
        }
        let updated_at_ms: i64 = row.get(3).map_err(|e| format!("read update time: {e}"))?;
        if let Some(through) = policy.imported_through_seq {
            let seq: i64 = row.get(5).map_err(|e| format!("read sequence: {e}"))?;
            if i128::from(seq) <= i128::from(through) {
                // Copied rows cannot be new spend, even if their data is
                // incomplete or malformed. Nothing waits for them.
                out.skipped_imported += 1;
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
        let created_at_ms =
            || usage_time_ms(message.time.as_ref().and_then(|time| time.created.as_ref()));
        // In OpenCode v1.18.30, message-updater.ts sets the assistant's time.created
        // at step.started and keeps it when adding usage at step.ended.
        // projector.ts writes that same value to the column and payload. The
        // payload is what determines our usage time.
        let open = |in_flight| OpenCall {
            message_id: id.clone(),
            rowid,
            updated_at_ms,
            started_at_ms: created_at_ms().ok(),
            in_flight,
        };
        if !completed && !policy.settled && !context.quiet(updated_at_ms) {
            out.open.push(open(true));
            return Ok(None);
        }
        // A quiet reply keeps the tokens it has: its process died. A compaction
        // gets its tokens only with the write that ends it, and if a running one
        // ever had some, they would be part of a sum that still grows.
        let waits_for_counts = policy.read_without_tokens
            && completed
            && !compaction
            && message.error.is_some()
            && message.tokens.is_none();
        let tokens = message
            .tokens
            .flatten()
            .filter(|_| completed || !compaction);
        if tokens.is_none() && !waits_for_counts {
            // OpenCode writes the tokens of a step only when it ends, and a tool of
            // it can run for hours.
            if !completed && !policy.settled {
                out.open.push(open(false));
            }
            return Ok(None);
        }
        // A retained v1 row owns this call, even if the migrated projection
        // has lost coordinates or normalized its finish spelling.
        if context.legacy
            && crate::read_io::prepare_cached(
                context.connection,
                "SELECT EXISTS(SELECT 1 FROM message WHERE id=?1)",
            )
            .and_then(|mut owner| owner.query_row([&id], |row| row.get::<_, bool>(0)))
            .map_err(|e| format!("check legacy owner: {e}"))?
        {
            out.skipped_legacy += 1;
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
        // Inspect content only for this provider. The first decode ignores it
        // and simd-json may have changed the bytes it read in place.
        let claude_agent_sessions =
            if completed && !compaction && provider_id.as_deref() == Some("claude-agent") {
                row.get_ref(4)
                    .and_then(|data| Ok(data.as_str()?))
                    .map_or_else(|_| Vec::new(), claude_agent_sessions)
            } else {
                Vec::new()
            };
        Ok(Some(OpenCodeMessage {
            rowid,
            id: id.clone(),
            session_id,
            updated_at_ms,
            occurred_at_ms,
            completed_at_ms,
            // The page fills this from the session, not from the message data.
            project_root: None,
            compaction,
            provider_id,
            model_id,
            claude_agent_sessions,
            agent: message.agent,
            // Only settlement has a producer finish. An aged interrupted call
            // carries no invented finish, even if an intermediate row had one.
            finish: if completed { message.finish } else { None },
            tokens: tokens.map(|tokens| TokenBreakdown {
                input: tokens.input,
                output: tokens.output,
                reasoning: tokens.reasoning,
                cache_read: tokens.cache.as_ref().and_then(|cache| cache.read),
                cache_write: tokens.cache.as_ref().and_then(|cache| cache.write),
            }),
        }))
    })();
    match decoded {
        Ok(Some(message)) => out.messages.push(message),
        Ok(None) => {}
        Err(reason) => out.set_aside.push(OpenCodeSetAside { id, reason }),
    }
    Ok(())
}

/// A store can contain paths written on another OS. Validate their form without
/// resolving them on this machine or changing the producer's spelling.
pub(super) fn absolute_directory(directory: &str) -> bool {
    fn drive_rooted(path: &str) -> bool {
        matches!(path.as_bytes(), [letter, b':', b'/' | b'\\', ..] if letter.is_ascii_alphabetic())
    }

    fn has_server_and_share(path: &str) -> bool {
        let mut parts = path.split(['\\', '/']);
        parts.next().is_some_and(|server| !server.is_empty())
            && parts.next().is_some_and(|share| !share.is_empty())
    }

    if directory.starts_with('/') || drive_rooted(directory) {
        return true;
    }
    if let Some(verbatim) = directory.strip_prefix(r"\\?\") {
        return drive_rooted(verbatim)
            || verbatim
                .strip_prefix(r"UNC\")
                .is_some_and(has_server_and_share);
    }
    directory
        .strip_prefix(r"\\")
        .is_some_and(has_server_and_share)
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
    use std::cell::Cell;
    use std::time::Duration;

    use super::super::opencode_rows::TimeLimit;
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

    #[test]
    fn a_folder_is_absolute_in_the_form_of_any_system() {
        for path in [
            "/",
            "/home/person/project",
            "c:/project",
            r"C:\project",
            r"\\server\share",
            "\\\\server/share/project",
            r"\\?\C:\project",
            r"\\?\UNC\server\share\project",
        ] {
            assert!(absolute_directory(path), "{path}");
        }
        for path in [
            "",
            "project",
            "./project",
            "c:project",
            "1:/project",
            r"\project",
            r"\\server",
            r"\\server\",
            r"\\?\project",
            r"\\?\UNC\server",
        ] {
            assert!(!absolute_directory(path), "{path}");
        }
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
    fn claude_agent_native_session_is_read_only_from_completed_replies() {
        let (_temp, path, conn) = store(INDEX);
        let session = "a9b25bde-79f2-4c50-a1dd-ff73d07db293";
        let content = serde_json::json!([
            null,
            [{"sessionID":"not-an-object-part"}],
            {"type":"text","native":{"sessionID":42}},
            {"type":"text","native":false},
            {"type":"tool","native":{"sessionID":session,"messageID":"message"}}
        ]);
        for (seq, kind, provider, completed) in [
            (1, "assistant", "claude-agent", Some(2)),
            (2, "assistant", "anthropic", Some(2)),
            (3, "assistant", "claude-agent", None),
            (4, "compaction", "claude-agent", Some(2)),
        ] {
            let data = serde_json::json!({
                "status":"completed",
                "model":{"providerID":provider,"id":"opus"},
                "tokens":{"input":1,"output":2},
                "time":{"created":1,"completed":completed},
                "content":content,
            });
            conn.execute(
                "INSERT INTO session_message VALUES ('m'||?1,'s',?2,?1,1,2,?3)",
                params![seq, kind, data.to_string()],
            )
            .unwrap();
        }
        let page = read_ended_sessions(
            &path,
            &EndedSessionsRequest {
                sessions: &["s".into()],
                position: None,
                limits: PageLimits {
                    rows: 10,
                    bytes: usize::MAX,
                    time: TimeLimit {
                        after: Duration::MAX,
                        clock: &|| Duration::ZERO,
                    },
                },
            },
            3,
            &STOP,
            &|_| SessionPolicy {
                settled: true,
                ..SessionPolicy::default()
            },
        )
        .unwrap();
        let messages = page.rows.messages;
        assert_eq!(messages.len(), 4);
        assert_eq!(messages[0].claude_agent_sessions, [session]);
        assert!(messages[1..]
            .iter()
            .all(|row| row.claude_agent_sessions.is_empty()));
        assert!(page.rows.set_aside.is_empty());
    }

    #[test]
    fn only_a_declared_cut_reply_can_wait_for_counts_not_a_compaction() {
        use serde_json::{json, Value};

        let (_temp, path, conn) = store(INDEX);
        let cut = json!({
            "time":{"created":1,"firstToken":2,"streamed":3,"completed":4},"agent":"build",
            "model":{"id":"claude-opus-5-5","providerID":"anthropic","variant":"xhigh"},
            "content":[{"type":"text","text":"partial reply"}],"finish":"error",
            "error":{"type":"provider.transport","message":"Connection lost while reading the response","status":200}
        });
        let mut no_error = cut.clone();
        no_error.as_object_mut().unwrap().remove("error");
        let mut unfinished = cut.clone();
        unfinished["time"]
            .as_object_mut()
            .unwrap()
            .remove("completed");
        let mut null = cut.clone();
        null["tokens"] = Value::Null;
        let mut compaction = cut.clone();
        compaction["status"] = json!("failed");
        for (seq, (kind, data)) in [
            ("assistant", cut),
            ("assistant", no_error),
            ("assistant", unfinished),
            ("assistant", null),
            ("compaction", compaction),
        ]
        .into_iter()
        .enumerate()
        {
            conn.execute(
                "INSERT INTO session_message VALUES ('m'||?1,'s',?2,?1,1,4,?3)",
                params![i64::try_from(seq).unwrap(), kind, data.to_string()],
            )
            .unwrap();
        }
        for declared in [false, true] {
            let page = read_ended_sessions(
                &path,
                &EndedSessionsRequest {
                    sessions: &["s".into()],
                    position: None,
                    limits: PageLimits {
                        rows: 10,
                        bytes: usize::MAX,
                        time: TimeLimit {
                            after: Duration::MAX,
                            clock: &|| Duration::ZERO,
                        },
                    },
                },
                5,
                &STOP,
                &|_| SessionPolicy {
                    settled: true,
                    read_without_tokens: declared,
                    ..SessionPolicy::default()
                },
            )
            .unwrap();
            assert!(page.rows.open.is_empty());
            assert!(page.rows.set_aside.is_empty());
            assert_eq!(page.rows.messages.len(), usize::from(declared));
            if declared {
                let message = &page.rows.messages[0];
                assert_eq!(message.id, "m0");
                assert_eq!(message.completed_at_ms, Some(4));
                assert_eq!(message.tokens, None);
            }
        }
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
                        limits: PageLimits {
                            rows: limits.0,
                            bytes: limits.1,
                            time: TimeLimit {
                                after: Duration::from_secs(limits.2),
                                clock: &clock,
                            },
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
