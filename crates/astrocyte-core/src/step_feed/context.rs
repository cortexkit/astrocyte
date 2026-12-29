//! One page of one chat's steps, for its Context page: the recorded history
//! merged with the runner announcements that have no recorded call. The caller
//! owns the read snapshot, and reads the live feed after `through` for whatever
//! was committed since.

use cortexkit_usage_steps::Cause;
use rusqlite::{params, CachedStatement, Connection, OptionalExtension, Row, Rows};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Map, Value};

use super::{
    cache, carry_estimates, encode_cursor, evidence, read_body_error, refused, set_read_cause,
    step_tier, stored_estimates, through, FeedError, FeedRefusal, FeedSource, Origin,
    FEED_WINDOW_MS,
};
use crate::cache_diagnostics::context::History;

/// The most steps on one page. Fewer than `usage.cache.steps` serves, since a
/// phone shows them all at once.
pub const MAX_LIMIT: u32 = 500;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub harness: String,
    pub session: String,
    #[serde(default)]
    pub origin: Origin,
    #[serde(default, deserialize_with = "present")]
    pub limit: Option<u32>,
    /// The `next` of the page that these steps come before.
    #[serde(default, deserialize_with = "present")]
    pub before: Option<String>,
}

/// An omitted member is `None`; `null` is refused.
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Page {
    pub harness: String,
    pub session: String,
    pub origin: Origin,
    /// Oldest first.
    pub steps: Vec<Step>,
    /// The newest feed position in this snapshot, over all chats.
    pub through: String,
    pub earlier_steps: bool,
    pub undated_steps: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    /// On the newest page only, and only when none of its steps has a prompt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latest_prompt: Option<LatestPrompt>,
}

/// The members of a served step that this page shows. Counts that are missing
/// stay missing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Step {
    /// The step's `usage.cache.steps` cursor; a step known only from its
    /// announcement has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<i64>,
    pub step_ref: String,
    pub occurred_at_ms: i64,
    pub verdict: String,
    pub prompt: u64,
    pub prompt_dropped: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub estimated: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_version: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatestPrompt {
    pub step_ref: String,
    pub occurred_at_ms: i64,
    pub prompt: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub estimated: Vec<String>,
}

/// What `next` and `before` hold: the last step taken from each stream, for
/// one selection. A stream that no page has taken a step from has no member.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    harness: String,
    session: String,
    origin: Origin,
    /// The `usage.cache.steps` cursor of a recorded step.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    history: Option<i64>,
    /// The time and feed cursor of a step known only from its announcement.
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    live: Option<(i64, i64)>,
}

/// Names the version of the encoding.
const POSITION_PREFIX: &str = "s1:";

impl Position {
    fn encode(&self) -> rusqlite::Result<String> {
        let body = serde_json::to_string(self)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        Ok(format!("{POSITION_PREFIX}{body}"))
    }

    /// Accepts only text that [`Self::encode`] can write.
    fn decode(text: &str) -> Option<Self> {
        let position: Self = serde_json::from_str(text.strip_prefix(POSITION_PREFIX)?).ok()?;
        let named = position.history.is_some() || position.live.is_some();
        (named && position.encode().ok()? == text).then_some(position)
    }
}

fn bad_position(problem: &str) -> FeedError {
    refused("invalid_request", format!("before {problem}"))
}

/// A step announced by a runner whose newest feed row is still that
/// announcement. A file row that replaced one has a recorded call.
struct Announcement {
    step_ref: String,
    at: i64,
    cursor: i64,
    unmanaged: bool,
}

impl Announcement {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            step_ref: row.get(0)?,
            at: row.get(1)?,
            cursor: row.get(2)?,
            unmanaged: row.get(3)?,
        })
    }
}

// Step through one chat's announcements newest first, and stop with the page.
// Only their keys are read here, not their bodies. An expired row stays in the
// table until the next prune.
const ANNOUNCEMENTS: &str = "SELECT e.step_ref,e.occurred_at_ms,e.latest_feed_cursor,
        EXISTS (SELECT 1 FROM unmanaged_feed_step u WHERE u.feed_cursor=e.latest_feed_cursor)
    FROM step_evidence e INDEXED BY step_evidence_runner_previous
    CROSS JOIN step_feed f ON f.feed_cursor=e.latest_feed_cursor
    WHERE e.harness=?1 AND e.session=?2 AND e.feed_source='runner'
      AND e.latest_feed_cursor IS NOT NULL AND e.occurred_at_ms<=?3
      AND (e.occurred_at_ms,e.latest_feed_cursor)<(?3,?4) AND f.committed_at_ms>=?5
    ORDER BY e.occurred_at_ms DESC,e.latest_feed_cursor DESC";

// The first column tells whether the row is one this selection can have been
// sent, the second whether it is still the newest one of its step.
const ANCHOR: &str = "SELECT f.harness=?2 AND f.session=?3 AND f.source='runner'
        AND json_extract(f.row_json,'$.occurred_at_ms') IS ?4
        AND EXISTS (SELECT 1 FROM unmanaged_feed_step u WHERE u.feed_cursor=f.feed_cursor)=?5,
        f.committed_at_ms>=?6 AND EXISTS (SELECT 1 FROM step_evidence e
            WHERE e.harness=f.harness AND e.step_ref=f.step_ref
              AND e.latest_feed_cursor=f.feed_cursor)
    FROM step_feed f WHERE f.feed_cursor=?1";

// The newest retained row of one step, if it still belongs to this chat, time
// and origin. The unary plus keeps SQLite on the step's own key.
const CURRENT: &str = "SELECT f.row_json FROM step_evidence e
    CROSS JOIN step_feed f ON f.feed_cursor=e.latest_feed_cursor
    WHERE e.harness=?1 AND e.step_ref=?2 AND +e.session=?3 AND +e.occurred_at_ms=?4
      AND +e.feed_source=?5 AND f.committed_at_ms>=?6
      AND EXISTS (SELECT 1 FROM unmanaged_feed_step u WHERE u.feed_cursor=f.feed_cursor)=?7";

/// One chat within one origin, at one time.
struct Chat<'a> {
    conn: &'a Connection,
    now_ms: i64,
    window_start: i64,
    query: &'a cache::StepsQuery,
}

impl Chat<'_> {
    fn unmanaged(&self) -> bool {
        self.query.origin == Origin::Unmanaged
    }

    /// Refuse a live position unless its row is still the served one. Going on
    /// from a row that is gone or replaced could leave out steps unnoticed.
    fn check_anchor(&self, (at, cursor): (i64, i64)) -> Result<(), FeedError> {
        let row: Option<(bool, bool)> = self
            .conn
            .prepare_cached(ANCHOR)?
            .query_row(
                params![
                    cursor,
                    self.query.producer,
                    self.query.session,
                    at,
                    self.unmanaged(),
                    self.window_start
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        match row {
            Some((true, true)) => Ok(()),
            Some((false, _)) => Err(bad_position("names a live step of another selection")),
            None if cursor < 1 => Err(bad_position("is not a position astrocyte issued")),
            None | Some((true, false)) => Err(FeedError::Refused(FeedRefusal {
                code: "cursor_expired",
                message: "before continues from a live step that has expired or changed; \
                          read this chat again from its newest page"
                    .into(),
                detail: Some(json!({ "through": encode_cursor(through(self.conn)?) })),
            })),
        }
    }

    /// The stored feed row of a step while it is retained and comes from
    /// `source`. A body that names another step than its keys is an error: it
    /// must neither be shown nor be left out as if there were no such step.
    fn current(
        &self,
        step_ref: &str,
        at: i64,
        source: FeedSource,
    ) -> rusqlite::Result<Option<Value>> {
        let (harness, session) = (self.query.producer.as_str(), self.query.session.as_str());
        let body: Option<String> = self
            .conn
            .prepare_cached(CURRENT)?
            .query_row(
                params![
                    harness,
                    step_ref,
                    session,
                    at,
                    source.wire_name(),
                    self.window_start,
                    self.unmanaged()
                ],
                |row| row.get(0),
            )
            .optional()?;
        let Some(body) = body else {
            return Ok(None);
        };
        let row: Map<String, Value> = serde_json::from_str(&body).map_err(read_body_error)?;
        let text = |key: &str| row.get(key).and_then(Value::as_str);
        if text("harness") != Some(harness)
            || text("step_ref") != Some(step_ref)
            || text("session") != Some(session)
            || text("source") != Some(source.wire_name())
            || row.get("occurred_at_ms").and_then(Value::as_i64) != Some(at)
        {
            return Err(read_body_error(serde::de::Error::custom(
                "feed row identity does not match its stored keys",
            )));
        }
        Ok(Some(Value::Object(row)))
    }

    fn announced(&self, step: &Announcement) -> rusqlite::Result<Value> {
        self.current(&step.step_ref, step.at, FeedSource::Runner)?
            .ok_or(rusqlite::Error::QueryReturnedNoRows)
    }

    /// The counts and verdict shown for a recorded step, and whether they are
    /// those of its announcement.
    ///
    /// Model Runner's announcement says more than its recorded attempt, so it
    /// is shown while the feed keeps it. For the other harnesses the recorded
    /// call wins, and the feed only adds the estimates it carried over to it.
    fn recorded(&self, step: &cache::CacheStep) -> rusqlite::Result<(Value, bool)> {
        let live = |source| self.current(&step.step_ref, step.occurred_at_ms, source);
        if self.query.producer == step_tier::MODEL_RUNNER {
            if let Some(row) = live(FeedSource::Runner)? {
                return Ok((row, true));
            }
        }
        let mut shown = serde_json::to_value(step).map_err(read_body_error)?;
        if self.query.producer != step_tier::MODEL_RUNNER {
            if let Some(row) = live(FeedSource::File)? {
                carry_estimates(&mut shown, stored_estimates(&row));
            }
        }
        Ok((shown, false))
    }

    /// A feed row with the evidence and the latest cause of its step, as
    /// `usage.steps.read` serves it.
    fn with_evidence(&self, row: Value) -> rusqlite::Result<Value> {
        let Value::Object(mut row) = row else {
            unreachable!("a checked feed row is an object");
        };
        evidence::hydrate(self.conn, &mut row, self.now_ms)?;
        let step_ref = row["step_ref"].as_str().unwrap_or_default();
        let cause: Option<Cause> = evidence::cause(self.conn, &self.query.producer, step_ref)?;
        set_read_cause(&mut row, cause);
        Ok(Value::Object(row))
    }
}

fn shown<T: serde::de::DeserializeOwned>(row: Value) -> rusqlite::Result<T> {
    serde_json::from_value(row).map_err(read_body_error)
}

/// The step that [`Merge::next`] took. A recorded one stays in the history.
enum Taken {
    Recorded,
    Announced(Announcement),
}

/// Both streams, merged newest first.
struct Merge<'a, 'rows> {
    history: History<'a>,
    announcements: Rows<'rows>,
    head: Option<Announcement>,
    unmanaged: bool,
}

impl Merge<'_, '_> {
    /// Take the next older step.
    ///
    /// An announcement at the same time as a recorded step counts as newer. One
    /// that has a recorded step is passed over, because that step has its own
    /// place in the history. Announcements older than the next recorded step
    /// are not looked at yet, so this never runs ahead of the page.
    fn next(&mut self) -> rusqlite::Result<Option<Taken>> {
        loop {
            let recorded_at = self.history.peek_ms()?;
            if self.head.is_none() {
                self.head = self
                    .announcements
                    .next()?
                    .map(Announcement::read)
                    .transpose()?;
            }
            let newer = self
                .head
                .take_if(|head| recorded_at.is_none_or(|at| head.at >= at));
            let Some(announced) = newer else {
                return Ok(recorded_at.map(|_| Taken::Recorded));
            };
            if announced.unmanaged == self.unmanaged
                && self
                    .history
                    .recorded(&announced.step_ref, announced.at)?
                    .is_none()
            {
                return Ok(Some(Taken::Announced(announced)));
            }
        }
    }
}

/// Read one page in the caller's snapshot.
pub fn read(conn: &Connection, now_ms: i64, request: Request) -> Result<Page, FeedError> {
    let position = match request.before.as_deref() {
        None => None,
        Some(text) => Some(
            Position::decode(text)
                .ok_or_else(|| bad_position("is not a position astrocyte issued"))?,
        ),
    };
    if let Some(limit) = request.limit.filter(|&limit| limit > MAX_LIMIT) {
        return Err(refused(
            "range_too_large",
            format!("limit {limit} is above the maximum of {MAX_LIMIT}"),
        ));
    }
    let query = cache::CacheStepsRequest {
        harness: request.harness,
        session: request.session,
        origin: request.origin,
        limit: request.limit,
        after_cursor: None,
        before_cursor: position.as_ref().and_then(|position| position.history),
    }
    .validate()
    .map_err(|refusal| refused(refusal.code(), refusal.message()))?;
    if position.as_ref().is_some_and(|position| {
        (&position.harness, &position.session, position.origin)
            != (&query.producer, &query.session, query.origin)
    }) {
        return Err(bad_position(
            "belongs to another harness, session or origin",
        ));
    }

    let chat = Chat {
        conn,
        now_ms,
        window_start: now_ms.saturating_sub(FEED_WINDOW_MS),
        query: &query,
    };
    let opening = position.is_none();
    let mut history_at = query.before_cursor;
    let mut live_at = position.and_then(|position| position.live);
    let Some(history) = History::open(conn, &query)? else {
        return Err(bad_position("is not a step with a time in this session"));
    };
    if let Some(live) = live_at {
        chat.check_anchor(live)?;
    }

    // The pages before took every announcement at or after their last recorded
    // step. Start below that step too, so that a long chat's announcements are
    // not looked up again for every page. One that arrived there since is after
    // the first page's `through`, where the caller finds it.
    let above = (i64::MAX, i64::MAX);
    let start = history
        .starts_before_ms()
        .map_or(above, |at| (at, i64::MIN))
        .min(live_at.unwrap_or(above));
    let mut statement: CachedStatement<'_> = conn.prepare_cached(ANNOUNCEMENTS)?;
    let mut merge = Merge {
        history,
        announcements: statement.query(params![
            query.producer,
            query.session,
            start.0,
            start.1,
            chat.window_start
        ])?,
        head: None,
        unmanaged: chat.unmanaged(),
    };

    let mut taken = Vec::new();
    while taken.len() < query.limit {
        let Some(step) = merge.next()? else {
            break;
        };
        match &step {
            Taken::Recorded => history_at = merge.history.take().map(|row| row.cursor),
            Taken::Announced(step) => live_at = Some((step.at, step.cursor)),
        }
        taken.push(step);
    }

    let mut recorded = merge.history.taken(now_ms)?.into_iter();
    let mut steps = Vec::with_capacity(taken.len());
    for step in taken.iter().rev() {
        let row = match step {
            Taken::Announced(step) => chat.with_evidence(chat.announced(step)?)?,
            Taken::Recorded => {
                let step = recorded
                    .next()
                    .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
                let (mut row, announced) = chat.recorded(&step)?;
                if announced {
                    row = chat.with_evidence(row)?;
                }
                row["cursor"] = Value::from(step.cursor);
                row
            }
        };
        steps.push(shown::<Step>(row)?);
    }

    let mut older = merge.next()?;
    let earlier_steps = older.is_some();
    let mut latest_prompt = None;
    if opening && steps.iter().all(|step| step.prompt == 0) {
        while let Some(step) = older {
            latest_prompt = prompt_of(&chat, &mut merge.history, &step)?;
            if latest_prompt.is_some() {
                break;
            }
            older = merge.next()?;
        }
    }
    let next = if earlier_steps {
        let position = Position {
            harness: query.producer.clone(),
            session: query.session.clone(),
            origin: query.origin,
            history: history_at,
            live: live_at,
        };
        Some(position.encode()?)
    } else {
        None
    };
    Ok(Page {
        steps,
        through: encode_cursor(through(conn)?),
        earlier_steps,
        undated_steps: merge.history.undated()?,
        next,
        latest_prompt,
        origin: query.origin,
        harness: query.producer.clone(),
        session: query.session.clone(),
    })
}

/// The prompt shown for a step behind the page, if it is not empty. Causes,
/// digests and verdicts are not looked up.
fn prompt_of(
    chat: &Chat<'_>,
    history: &mut History<'_>,
    step: &Taken,
) -> rusqlite::Result<Option<LatestPrompt>> {
    let filled = |row: &Value| row["prompt"].as_u64() != Some(0);
    let row = match step {
        Taken::Announced(step) => chat.announced(step)?,
        Taken::Recorded => {
            let mut step = history.prompt_only()?;
            let (row, announced) = chat.recorded(&step)?;
            if announced || !filled(&row) {
                row
            } else {
                history.mark_estimates(&mut step)?;
                chat.recorded(&step)?.0
            }
        }
    };
    filled(&row).then(|| shown(row)).transpose()
}

#[cfg(test)]
mod tests;
