//! The live and historical hosts available when opening a session's detail.

use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};

use super::{cache, encode_cursor, through, Origin, FEED_WINDOW_MS};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub session: String,
    #[serde(default)]
    pub origin: Origin,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Snapshot {
    pub through: String,
    pub live: Vec<String>,
    pub history: Vec<String>,
}

// A newer cursor for the identity wins even when it moved to another
// session or origin. The occurrence time does not control feed retention.
const LIVE: &str = "SELECT 1 FROM step_feed f INDEXED BY step_feed_session_cursor
    WHERE f.harness=?1 AND f.session=?2 AND f.feed_cursor<=?3 AND +f.committed_at_ms>=?4
      AND EXISTS (SELECT 1 FROM unmanaged_feed_step u WHERE u.feed_cursor=f.feed_cursor)=?5
      AND NOT EXISTS (SELECT 1 FROM step_feed n WHERE n.harness=f.harness AND n.step_ref=f.step_ref
            AND n.feed_cursor>f.feed_cursor AND n.feed_cursor<=?3)
    ORDER BY f.feed_cursor DESC LIMIT 1";

/// Read from the caller's single transaction, using the same committed
/// snapshot for the feed cursor, live membership, and ledger membership.
pub fn read(conn: &Connection, now_ms: i64, request: &Request) -> rusqlite::Result<Snapshot> {
    let cursor = through(conn)?;
    let floor = now_ms.saturating_sub(FEED_WINDOW_MS);
    let unmanaged = request.origin == Origin::Unmanaged;
    let mut live = Vec::new();
    let mut probe = conn.prepare_cached(LIVE)?;
    for host in super::live_hosts() {
        if probe.exists(params![host, request.session, cursor, floor, unmanaged])? {
            live.push(host.to_owned());
        }
    }
    live.sort_unstable();
    Ok(Snapshot {
        through: encode_cursor(cursor),
        live,
        history: cache::hosts::read(conn, &request.session, request.origin)?,
    })
}

#[cfg(test)]
mod tests;
