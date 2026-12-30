//! Cursor pages of compact changes for the desktop's chat summaries.

use std::collections::BTreeSet;

use rusqlite::{params, Connection, Statement};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{
    bars, check_cursor, encode_cursor, expired_through_with_live, has_live_rows, read_body_error,
    read_limit, refused, request_cursor, startup, through, BarVersion, FeedError, FEED_WINDOW_MS,
};

#[derive(Debug, Deserialize)]
#[serde(try_from = "String")]
pub enum View {
    Changes,
}

impl TryFrom<String> for View {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.as_str() {
            "changes" => Ok(Self::Changes),
            _ => Err("view must be changes"),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub after: String,
    pub limit: Option<u32>,
    pub until: Option<String>,
    pub view: View,
    #[serde(default)]
    pub version: BarVersion,
}

#[derive(Debug, Serialize)]
pub struct Page {
    pub through: String,
    pub next: Option<String>,
    pub as_of_ms: i64,
    pub rows: Vec<Value>,
    pub refresh: Vec<String>,
}

// Page boundaries count raw emissions, even if none can be returned. Read
// only the cursor of the lookahead row.
const WALK: &str = "SELECT feed_cursor FROM step_feed
    WHERE feed_cursor>?1 AND feed_cursor<=?2 ORDER BY feed_cursor LIMIT ?3";

// Find both neighbours by identity. Neither the page endpoint nor visibility
// bounds supersession, and visibility must not change which row is the
// immediate predecessor.
const VERSION: &str = "SELECT f.harness,f.step_ref,f.session,f.source,f.committed_at_ms,
        f.committed_at_ms>=?2 AND NOT EXISTS
            (SELECT 1 FROM unmanaged_feed_step u WHERE u.feed_cursor=f.feed_cursor),
        EXISTS (SELECT 1 FROM step_feed n INDEXED BY step_feed_identity
            WHERE n.harness=f.harness AND n.step_ref=f.step_ref AND n.feed_cursor>f.feed_cursor),
        p.feed_cursor,p.session,p.source
    FROM step_feed f LEFT JOIN step_feed p ON p.feed_cursor=(
        SELECT v.feed_cursor FROM step_feed v INDEXED BY step_feed_identity
        WHERE v.harness=f.harness AND v.step_ref=f.step_ref AND v.feed_cursor<f.feed_cursor
        ORDER BY v.feed_cursor DESC LIMIT 1
    ) AND p.committed_at_ms>=?2 AND NOT EXISTS
        (SELECT 1 FROM unmanaged_feed_step u WHERE u.feed_cursor=p.feed_cursor)
    WHERE f.feed_cursor=?1";

const BODY: &str = "SELECT row_json FROM step_feed WHERE feed_cursor=?1";
const ORDER: &str = "SELECT first_feed_cursor FROM step_evidence WHERE harness=?1 AND step_ref=?2";

// Only the latest version on another host can compete for the same step
// reference in the same chat. Check its session and origin after finding it.
const COMPETITOR: &str = "SELECT 1 FROM step_feed f WHERE f.feed_cursor=(
        SELECT n.feed_cursor FROM step_feed n INDEXED BY step_feed_identity
        WHERE n.harness=?1 AND n.step_ref=?2 ORDER BY n.feed_cursor DESC LIMIT 1
    ) AND f.session=?3 AND f.committed_at_ms>=?4
      AND NOT EXISTS (SELECT 1 FROM unmanaged_feed_step u WHERE u.feed_cursor=f.feed_cursor)";

/// Read one page in the caller's snapshot. `until` fixes which emissions are
/// walked, not which versions are current in the snapshot.
pub fn read(conn: &Connection, now_ms: i64, request: Request) -> Result<Page, FeedError> {
    read_inner(conn, now_ms, request, false).map(|(page, _)| page)
}

/// Read a page and, on the first page, its clock. Both use the same test for
/// retained rows in the caller's snapshot.
pub fn read_with_clock(
    conn: &Connection,
    now_ms: i64,
    request: Request,
) -> Result<(Page, Option<startup::Clock>), FeedError> {
    let first = request.until.is_none();
    read_inner(conn, now_ms, request, first)
}

fn read_inner(
    conn: &Connection,
    now_ms: i64,
    request: Request,
    include_clock: bool,
) -> Result<(Page, Option<startup::Clock>), FeedError> {
    let limit = read_limit(request.limit)?;
    let newest = through(conn)?;
    let window_start = now_ms.saturating_sub(FEED_WINDOW_MS);
    // Like the regular feed, cursor validation can walk an unpruned expired
    // prefix if there is a live row after it.
    let live = has_live_rows(conn, window_start)?;
    let expired = expired_through_with_live(conn, window_start, live)?;
    let after = request_cursor("after", &request.after)?;
    check_cursor("after", after, expired, newest)?;
    let stop = match request.until.as_deref() {
        None => newest,
        Some(text) => {
            let until = request_cursor("until", text)?;
            check_cursor("until", until, expired, newest)?;
            if until < after {
                return Err(refused("invalid_request", "until is before after".into()));
            }
            until
        }
    };

    let mut walk = conn.prepare_cached(WALK)?;
    let mut versions = conn.prepare_cached(VERSION)?;
    let mut bodies = conn.prepare_cached(BODY)?;
    let mut orders = conn.prepare_cached(ORDER)?;
    let mut competitors = conn.prepare_cached(COMPETITOR)?;
    let mut projection =
        (request.version == BarVersion::V2).then(|| bars::FeedProjection::new(conn, now_ms));
    let mut walk = walk.query(params![after, stop, i64::from(limit) + 1])?;
    let mut rows = Vec::new();
    let mut refresh = BTreeSet::new();
    let mut last = after;
    let mut next = None;
    let mut remaining = limit;
    while let Some(raw) = walk.next()? {
        if remaining == 0 {
            next = Some(encode_cursor(last));
            break;
        }
        remaining -= 1;
        last = raw.get(0)?;
        let version = Version::read(&mut versions, last, window_start)?;
        if version.superseded || !version.visible {
            // A suppressed change can leave both its own chat and its
            // predecessor's chat stale when a step moves more than once.
            if version.visible {
                refresh.insert(version.session);
            }
            if let Some(previous) = version.previous {
                refresh.insert(previous.session);
            }
            continue;
        }

        let body = Body::read(&mut bodies, last)?;
        body.check_keys(
            &version.harness,
            &version.step_ref,
            &version.session,
            &version.source,
        )?;
        if let Some(previous) = version.previous {
            if previous.invalidated_by(&mut bodies, &body)? {
                refresh.insert(previous.session);
            }
        }
        if has_competitor(&mut competitors, &body, window_start)? {
            refresh.insert(version.session);
        }
        let order: i64 =
            orders.query_row(params![version.harness, version.step_ref], |row| row.get(0))?;
        rows.push(body.compact(order, version.committed_at_ms, projection.as_mut())?);
    }
    let clock = include_clock
        .then(|| startup::clock_with_live(conn, now_ms, window_start, live))
        .transpose()?;
    Ok((
        Page {
            through: request.until.unwrap_or_else(|| encode_cursor(stop)),
            next,
            as_of_ms: now_ms,
            rows,
            refresh: refresh.into_iter().collect(),
        },
        clock,
    ))
}

struct Version {
    harness: String,
    step_ref: String,
    session: String,
    source: String,
    committed_at_ms: i64,
    visible: bool,
    superseded: bool,
    previous: Option<Previous>,
}

impl Version {
    fn read(
        statement: &mut Statement<'_>,
        cursor: i64,
        window_start: i64,
    ) -> rusqlite::Result<Self> {
        statement.query_row(params![cursor, window_start], |row| {
            let previous = match row.get(7)? {
                Some(cursor) => Some(Previous {
                    cursor,
                    session: row.get(8)?,
                    source: row.get(9)?,
                }),
                None => None,
            };
            Ok(Self {
                harness: row.get(0)?,
                step_ref: row.get(1)?,
                session: row.get(2)?,
                source: row.get(3)?,
                committed_at_ms: row.get(4)?,
                visible: row.get(5)?,
                superseded: row.get(6)?,
                previous,
            })
        })
    }
}

struct Previous {
    cursor: i64,
    session: String,
    source: String,
}

impl Previous {
    fn invalidated_by(&self, bodies: &mut Statement<'_>, current: &Body) -> rusqlite::Result<bool> {
        if self.session != current.session || (self.source == "file" && current.source == "runner")
        {
            return Ok(true);
        }
        let prior = Body::read(bodies, self.cursor)?;
        prior.check_keys(
            &current.harness,
            &current.step_ref,
            &self.session,
            &self.source,
        )?;
        Ok((prior.prompt > 0 && current.prompt == 0)
            || prior.occurred_at_ms > current.occurred_at_ms
            || (prior.model_pair().is_some() && current.model_pair().is_none()))
    }
}

#[derive(Deserialize)]
struct Body {
    harness: String,
    step_ref: String,
    session: String,
    source: String,
    occurred_at_ms: i64,
    prompt: u64,
    verdict: String,
    cache_read: Option<u64>,
    estimated: Option<Vec<String>>,
    model: Option<String>,
    provider: Option<String>,
    run_id: Option<Value>,
    service_tier_applied: Option<Value>,
    service_tier_served: Option<Value>,
    view_version: Option<Value>,
}

impl Body {
    fn read(statement: &mut Statement<'_>, cursor: i64) -> rusqlite::Result<Self> {
        let body: String = statement.query_row([cursor], |row| row.get(0))?;
        if !body.trim_start().starts_with('{') {
            return Err(read_body_error(serde::de::Error::custom(
                "feed row body must be an object",
            )));
        }
        serde_json::from_str(&body).map_err(read_body_error)
    }

    fn check_keys(
        &self,
        harness: &str,
        step_ref: &str,
        session: &str,
        source: &str,
    ) -> rusqlite::Result<()> {
        if (
            self.harness.as_str(),
            self.step_ref.as_str(),
            self.session.as_str(),
            self.source.as_str(),
        ) != (harness, step_ref, session, source)
        {
            return Err(read_body_error(serde::de::Error::custom(
                "feed row identity does not match its stored keys",
            )));
        }
        Ok(())
    }

    fn model_pair(&self) -> Option<(&str, &str)> {
        self.model.as_deref().zip(self.provider.as_deref())
    }

    fn compact(
        self,
        order: i64,
        committed_at_ms: i64,
        projection: Option<&mut bars::FeedProjection<'_>>,
    ) -> rusqlite::Result<Value> {
        let mut row = json!({
            "session": self.session,
            "harness": self.harness,
            "step_ref": self.step_ref,
            "source": self.source,
            "occurred_at_ms": self.occurred_at_ms,
            "order": order,
            "prompt": self.prompt,
            "verdict": self.verdict,
            "committed_at_ms": committed_at_ms,
        });
        if let Some(value) = self.cache_read {
            row["cache_read"] = json!(value);
        }
        if let Some((model, provider)) = self.model_pair() {
            row["model"] = json!(model);
            row["provider"] = json!(provider);
        }
        if let Some(value) = self.estimated {
            row["estimated"] = json!(value);
        }
        if let Some(projection) = projection {
            let row = row.as_object_mut().expect("compact row is an object");
            row.extend(
                [
                    ("run_id", self.run_id),
                    (bars::APPLIED, self.service_tier_applied),
                    (bars::SERVED, self.service_tier_served),
                    ("view_version", self.view_version),
                ]
                .into_iter()
                .filter_map(|(name, value)| Some((name.into(), value?))),
            );
            projection.apply(row)?;
        }
        Ok(row)
    }
}

fn has_competitor(
    statement: &mut Statement<'_>,
    body: &Body,
    window_start: i64,
) -> rusqlite::Result<bool> {
    for host in super::live_hosts().filter(|host| *host != body.harness) {
        if statement.exists(params![host, body.step_ref, body.session, window_start])? {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests;
