//! Start at the current chats and a matching live position, not at the first
//! step the computer still remembers. The caller owns the read snapshot.

use super::{
    bars, encode_cursor, has_live_rows, refused, through, BarVersion, FeedError, FEED_WINDOW_MS,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;

pub const MAX_SESSIONS: usize = 200;
const RECENT: u32 = 50;
pub const MAX_BARS: u32 = 10_000;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub sessions: Vec<String>,
    pub limit: Option<u32>,
    #[serde(default)]
    pub version: BarVersion,
}

#[derive(Debug, Serialize)]
pub struct Snapshot {
    pub through: String,
    #[serde(flatten)]
    pub clock: Clock,
    pub sessions: Vec<Summary>,
}

/// A caller can schedule a check even if the feed falls silent. The latest
/// occurrence may belong to a different chat than any on screen.
#[derive(Debug, Serialize)]
pub struct Clock {
    pub as_of_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub newest_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub newest_valid_until_ms: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct Summary {
    session: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    latest: Option<Value>,
    steps: Vec<Value>,
    #[serde(flatten)]
    validity: Validity,
}

// Occurrence time places a step on the chart. Commit time keeps its row in
// the feed. A late correction can make the two dates very different.
#[derive(Debug, Default, Serialize)]
struct Validity {
    #[serde(skip_serializing_if = "Option::is_none")]
    oldest_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    valid_until_ms: Option<i64>,
}

fn expires_at(committed: i64) -> i64 {
    // At exactly 24 hours the row still meets the inclusive lower bound.
    committed.saturating_add(FEED_WINDOW_MS + 1)
}

impl Validity {
    fn include(&mut self, occurred: i64, committed: i64) {
        self.oldest_ms = Some(self.oldest_ms.map_or(occurred, |v| v.min(occurred)));
        let expiry = expires_at(committed);
        self.valid_until_ms = Some(self.valid_until_ms.map_or(expiry, |v| v.min(expiry)));
    }
}

// Every retained identity has one evidence row, including a placeholder when
// no evidence arrived. Its latest cursor follows replacements across chats.
// Sort only positions for the selected chat, not a day's JSON. `order_ms`
// orders prompt rewrites, not steps as they appear on the activity chart.
const POSITIONS: &str = "SELECT e.latest_feed_cursor,e.first_feed_cursor FROM step_evidence e
    INDEXED BY step_evidence_neighbours
    WHERE e.harness IN (SELECT value FROM json_each(?1)) AND e.session=?2
      AND e.latest_feed_cursor IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM unmanaged_feed_step u WHERE u.feed_cursor=e.latest_feed_cursor)
    ORDER BY e.occurred_at_ms DESC,e.first_feed_cursor DESC";

// Even the first read of a quiet chat has the same cutoff as a walk over
// every current row. A late replacement can move a step to another session
// or origin, and the superseded version no longer sets this clock.
const NEWEST: &str = "SELECT json_extract(f.row_json,'$.occurred_at_ms'),f.committed_at_ms
    FROM step_feed f INDEXED BY step_feed_occurred
    WHERE f.committed_at_ms>=?1
      AND NOT EXISTS (SELECT 1 FROM unmanaged_feed_step u WHERE u.feed_cursor=f.feed_cursor)
      AND NOT EXISTS (SELECT 1 FROM step_feed n WHERE n.harness=f.harness
          AND n.step_ref=f.step_ref AND n.feed_cursor>f.feed_cursor)
    ORDER BY json_extract(f.row_json,'$.occurred_at_ms') DESC LIMIT 1";

/// Read the clock in the same snapshot as the first page of changes or the
/// selected summaries. A continuation uses the clock from that first page.
pub fn clock(conn: &Connection, now_ms: i64) -> rusqlite::Result<Clock> {
    let floor = now_ms.saturating_sub(FEED_WINDOW_MS);
    clock_with_live(conn, now_ms, floor, has_live_rows(conn, floor)?)
}

pub(super) fn clock_with_live(
    conn: &Connection,
    now_ms: i64,
    floor: i64,
    live: bool,
) -> rusqlite::Result<Clock> {
    let newest: Option<(i64, i64)> = if live {
        conn.prepare_cached(NEWEST)?
            .query_row([floor], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?
    } else {
        None
    };
    Ok(Clock {
        as_of_ms: now_ms,
        newest_ms: newest.map(|(at, _)| at),
        newest_valid_until_ms: newest.map(|(_, committed)| expires_at(committed)),
    })
}

// Normally a chat has just one host. Probe once per host name so that the
// common case needs no cross-host lookup for each bar on screen.
const MULTIPLE_HOSTS: &str = "SELECT 1 FROM json_each(?1) h
    WHERE EXISTS (SELECT 1 FROM step_evidence e INDEXED BY step_evidence_neighbours
       WHERE e.harness=h.value AND e.session=?2 AND e.latest_feed_cursor IS NOT NULL)
    LIMIT 1 OFFSET 1";

// A chat can switch hosts. For the same reference on different hosts the
// desktop prefers a file to an announcement, then the later first arrival.
// The unary plus makes SQLite seek each exact identity rather than scan
// every step of the other host's chat for each candidate.
const PREFERRED: &str =
    "SELECT e.occurred_at_ms,f.committed_at_ms FROM step_evidence e CROSS JOIN step_feed f
    ON f.feed_cursor=e.latest_feed_cursor
    WHERE e.harness IN (SELECT value FROM json_each(?1)) AND e.step_ref=?2
      AND +e.session=?3 AND e.harness<>?4 AND f.committed_at_ms>=?5 AND e.occurred_at_ms>=?6
      AND (e.feed_source='file',e.first_feed_cursor)>(?7,?8)
      AND NOT EXISTS (SELECT 1 FROM unmanaged_feed_step u WHERE u.feed_cursor=e.latest_feed_cursor)
      AND json_extract(f.row_json,'$.prompt')>0 LIMIT 1";

const BODY: &str =
    "SELECT row_json,committed_at_ms FROM step_feed WHERE feed_cursor=?1 AND committed_at_ms>=?2";

/// A subscriber may drain the feed after `through` even when there were no
/// known sessions. An empty chat is different from one we weren't asked for.
pub fn read(conn: &Connection, now_ms: i64, request: Request) -> Result<Snapshot, FeedError> {
    let limit = request.limit.unwrap_or(RECENT);
    if limit == 0 {
        return Err(refused(
            "invalid_request",
            "limit must be at least 1".into(),
        ));
    }
    if request.sessions.len() > MAX_SESSIONS
        || limit > super::READ_MAX_LIMIT
        || u32::try_from(request.sessions.len())
            .unwrap_or(u32::MAX)
            .saturating_mul(limit)
            > MAX_BARS
    {
        return Err(refused(
            "range_too_large",
            format!(
                "at most {MAX_SESSIONS} sessions, {} steps per session and {MAX_BARS} steps in all",
                super::READ_MAX_LIMIT
            ),
        ));
    }
    let limit = usize::try_from(limit).expect("page size is bounded by READ_MAX_LIMIT");
    let mut seen = BTreeSet::new();
    for session in &request.sessions {
        if session.is_empty() || !seen.insert(session) {
            return Err(refused(
                "invalid_request",
                "expected distinct, nonempty sessions".into(),
            ));
        }
    }
    let through = encode_cursor(through(conn)?);
    let start = now_ms.saturating_sub(FEED_WINDOW_MS);
    let clock = clock(conn, now_ms)?;
    let floor = clock
        .newest_ms
        .unwrap_or(now_ms)
        .saturating_sub(FEED_WINDOW_MS);
    let hosts = super::live_hosts().collect::<Vec<_>>();
    let hosts = json!(hosts).to_string();
    let mut positions = conn.prepare_cached(POSITIONS)?;
    let mut body = conn.prepare_cached(BODY)?;
    let mut preferred = conn.prepare_cached(PREFERRED)?;
    let mut multiple = conn.prepare_cached(MULTIPLE_HOSTS)?;
    let mut projection =
        (request.version == BarVersion::V2).then(|| bars::FeedProjection::new(conn, now_ms));
    let mut sessions = Vec::with_capacity(request.sessions.len());
    for session in request.sessions {
        let switched = multiple.exists(params![hosts, session])?;
        let mut keys = positions.query(params![hosts, session])?;
        let mut latest: Option<serde_json::Map<String, Value>> = None;
        let mut steps = Vec::new();
        let mut validity = Validity::default();
        while let Some(key) = keys.next()? {
            let cursor: i64 = key.get(0)?;
            let order: i64 = key.get(1)?;
            let Some((text, committed)): Option<(String, i64)> = body
                .query_row([cursor, start], |row| Ok((row.get(0)?, row.get(1)?)))
                .optional()?
            else {
                continue;
            };
            let mut row = super::decode_read_row(cursor, &text)?;
            let field = |key: &str| {
                row.get(key).and_then(Value::as_str).ok_or_else(|| {
                    super::read_body_error(serde::de::Error::custom(format!("missing step {key}")))
                })
            };
            let at = row
                .get("occurred_at_ms")
                .and_then(Value::as_i64)
                .ok_or_else(|| {
                    super::read_body_error(serde::de::Error::custom("missing step time"))
                })?;
            if at < floor {
                break;
            }
            if row
                .get("prompt")
                .and_then(Value::as_u64)
                .is_none_or(|n| n == 0)
            {
                continue;
            }
            let harness = field("harness")?;
            let activity = latest.get_or_insert_with(|| {
                validity.include(at, committed);
                serde_json::Map::from_iter([
                    ("harness".into(), json!(harness)),
                    ("occurred_at_ms".into(), json!(at)),
                    ("order".into(), json!(order)),
                ])
            });
            if !activity.contains_key("model") {
                if let (Ok(model), Ok(provider)) = (field("model"), field("provider")) {
                    validity.include(at, committed);
                    if activity["order"] != order {
                        activity.insert("model_at_ms".into(), json!(at));
                        activity.insert("model_order".into(), json!(order));
                    }
                    activity.insert("model".into(), json!(model));
                    activity.insert("provider".into(), json!(provider));
                }
            }
            if steps.len() >= limit {
                if activity.contains_key("model") {
                    break;
                }
                continue;
            }
            let step_ref = field("step_ref")?;
            let source = field("source")?;
            let winner = if switched {
                preferred
                    .query_row(
                        params![
                            hosts,
                            step_ref,
                            session,
                            harness,
                            start,
                            floor,
                            source == "file",
                            order
                        ],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?
            } else {
                None
            };
            if let Some((winner_at, winner_commit)) = winner {
                // A file can outrank a newer announcement from another host,
                // even when that file itself is below the chart's last bar.
                validity.include(winner_at, winner_commit);
                continue;
            }
            validity.include(at, committed);
            if let Some(projection) = &mut projection {
                projection.apply(&mut row)?;
            }
            row.retain(|name, _| {
                matches!(
                    name.as_str(),
                    "harness"
                        | "step_ref"
                        | "source"
                        | "occurred_at_ms"
                        | "prompt"
                        | "cache_read"
                        | "estimated"
                        | "verdict"
                ) || (request.version == BarVersion::V2 && bars::FIELDS.contains(&name.as_str()))
            });
            row.insert("order".into(), json!(order));
            steps.push(Value::Object(row));
            if steps.len() == limit && activity.contains_key("model") {
                break;
            }
        }
        steps.reverse();
        sessions.push(Summary {
            session,
            latest: latest.map(Value::Object),
            steps,
            validity,
        });
    }
    Ok(Snapshot {
        through,
        clock,
        sessions,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{step_feed as feed, test_support::conn};

    const NOW: i64 = 3 * FEED_WINDOW_MS;

    fn step(db: &Connection, session: &str, id: &str, time: i64, prompt: u64, age: i64) {
        let body = json!({"harness":"broca", "step_ref":id, "session":session,
            "source":"runner", "occurred_at_ms":time,"prompt":prompt,"model":"synthetic","provider":"demo",
            "verdict":"first", "cache_read":1,"output":2,"account_ref":"not in a summary"});
        db.execute(
            "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
            VALUES('broca',?1,'runner',?2,?3,?4)",
            params![id, session, NOW - age, body.to_string()],
        )
        .unwrap();
    }

    fn selection() -> Request {
        Request {
            sessions: vec!["current".into(), "empty".into()],
            limit: None,
            version: BarVersion::V1,
        }
    }

    fn one_bar(db: &Connection, now: i64) -> Summary {
        read(
            db,
            now,
            Request {
                limit: Some(1),
                ..selection()
            },
        )
        .unwrap()
        .sessions
        .remove(0)
    }

    #[test]
    fn startup_snapshot_includes_both_runner_names_without_a_host() {
        let db = conn();
        for (i, name) in ["thalamus", "thalamus-harness"].into_iter().enumerate() {
            let body = json!({"harness":name,"session":"current","step_ref":name,
                "source":"runner","occurred_at_ms":NOW,"prompt":12,"verdict":"first"});
            db.execute(
                "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                        VALUES(?1,?1,'runner','current',?2,?3)",
                params![name, NOW, body.to_string()],
            )
            .unwrap();
            let snapshot = read(&db, NOW, selection()).unwrap();
            let current = &snapshot.sessions[0];
            assert_eq!(current.steps.len(), i + 1);
            assert_eq!(current.steps[i]["harness"], name);
            assert_eq!(current.latest.as_ref().unwrap()["harness"], name);
        }
    }

    #[test]
    fn startup_snapshot_replaces_before_selecting_and_resumes_at_the_next_change() {
        let db = conn();
        step(&db, "current", "live", NOW - 1, 12, 0);
        step(&db, "current", "late", NOW - 2, 15, 0);
        step(&db, "current", "live", NOW - 1, 33, 0);
        step(&db, "current", "moved", NOW - 3, 56, 0);
        step(&db, "elsewhere", "moved", NOW - 3, 56, 0);
        step(&db, "current", "expired", NOW - 4, 9, FEED_WINDOW_MS + 1);
        let on_open = read(&db, NOW, selection()).unwrap();
        let current = &on_open.sessions[0];
        assert_eq!(current.session, "current");
        assert_eq!(current.steps.len(), 2);
        assert_eq!(current.steps[0]["step_ref"], "late");
        assert_eq!(current.steps[1]["step_ref"], "live");
        assert_eq!(current.steps[1]["prompt"], 33);
        assert!(current.steps[1].get("account_ref").is_none());
        assert_eq!(current.latest.as_ref().unwrap()["occurred_at_ms"], NOW - 1);
        assert!(on_open.sessions[1].steps.is_empty());
        assert!(on_open.sessions[1].latest.is_none());
        step(&db, "current", "next", NOW, 50, 0);
        let request = serde_json::from_value(json!({"after":on_open.through})).unwrap();
        let delta = feed::read(&db, NOW, request).unwrap();
        assert_eq!(delta.rows.len(), 1);
        assert_eq!(delta.rows[0]["step_ref"], "next");
        assert_eq!(
            delta.through,
            read(
                &db,
                NOW,
                Request {
                    sessions: vec![],
                    ..selection()
                }
            )
            .unwrap()
            .through
        );
    }

    #[test]
    fn startup_snapshot_collapses_hosts_only_after_selecting_latest_positive_metadata() {
        let db = conn();
        step(&db, "current", "live", NOW, 12, 0);
        step(&db, "current", "empty", NOW + 1, 0, 0);
        let put = |reference: &str, at: i64, prompt: u64| {
            let body = json!({"harness":"pi","step_ref":reference,"session":"current","source":"file",
                "occurred_at_ms":at,"prompt":prompt,"verdict":"first"});
            db.execute(
                "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                VALUES('pi',?1,'file','current',?2,?3)",
                params![reference, NOW, body.to_string()],
            )
            .unwrap();
        };
        put("live", NOW - 4, 9);
        put("old", NOW - FEED_WINDOW_MS, 2);
        step(&db, "other", "most-recent", NOW + 5, 10, 0);
        let view = read(&db, NOW, selection()).unwrap();
        assert_eq!(view.clock.newest_ms, Some(NOW + 5));
        assert_eq!(view.sessions[0].steps.len(), 1);
        assert_eq!(view.sessions[0].steps[0]["harness"], "pi");
        assert_eq!(view.sessions[0].steps[0]["prompt"], 9);
        let latest = view.sessions[0].latest.as_ref().unwrap();
        assert_eq!(latest["harness"], "broca");
        assert_eq!(latest["model"], "synthetic");
        put("live", NOW, 0);
        let view = read(&db, NOW, selection()).unwrap();
        assert_eq!(view.sessions[0].steps[0]["harness"], "broca");
    }

    #[test]
    fn startup_snapshot_keeps_first_arrival_and_drops_stale_or_hidden_versions() {
        let db = conn();
        step(&db, "current", "first", NOW, 1, 0);
        let first = through(&db).unwrap();
        step(&db, "current", "second", NOW, 2, 0);
        step(&db, "current", "first", NOW, 3, 0);
        step(&db, "current", "hidden", NOW + FEED_WINDOW_MS, 4, 0);
        db.execute(
            "INSERT INTO unmanaged_feed_step(feed_cursor) VALUES(?1)",
            [through(&db).unwrap()],
        )
        .unwrap();
        step(
            &db,
            "current",
            "expired",
            NOW + FEED_WINDOW_MS,
            5,
            FEED_WINDOW_MS + 1,
        );
        let view = read(&db, NOW, selection()).unwrap();
        assert_eq!(view.clock.newest_ms, Some(NOW));
        let steps = &view.sessions[0].steps;
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0]["order"], first);
        assert_eq!(steps[0]["prompt"], 3);
        assert_eq!(steps[1]["step_ref"], "second");
        let mut narrow = selection();
        narrow.limit = Some(1);
        assert_eq!(
            read(&db, NOW, narrow).unwrap().sessions[0].steps,
            steps[1..]
        );
    }

    #[test]
    fn startup_snapshot_refreshes_when_an_offscreen_maximum_expires() {
        let db = conn();
        let first = read(&db, NOW, selection()).unwrap();
        assert_eq!(first.clock.as_of_ms, NOW);
        assert!(first.clock.newest_ms.is_none());
        assert!(first.clock.newest_valid_until_ms.is_none());
        step(&db, "other", "old-commit", NOW + 1, 0, FEED_WINDOW_MS);
        step(&db, "current", "late", NOW - FEED_WINDOW_MS, 8, 0);
        let quiet = read(&db, NOW, selection()).unwrap();
        assert_eq!(quiet.clock.newest_ms, Some(NOW + 1));
        assert_eq!(quiet.clock.newest_valid_until_ms, Some(NOW + 1));
        assert!(quiet.sessions[0].steps.is_empty());
        assert!(quiet.sessions[0].validity.valid_until_ms.is_none());
        let visible = read(&db, NOW + 1, selection()).unwrap();
        assert_eq!(visible.through, quiet.through);
        assert_eq!(visible.clock.newest_ms, Some(NOW - FEED_WINDOW_MS));
        assert_eq!(visible.sessions[0].steps[0]["step_ref"], "late");
        assert_eq!(
            visible.sessions[0].validity.valid_until_ms,
            Some(NOW + FEED_WINDOW_MS + 1)
        );
    }

    #[test]
    fn startup_snapshot_keeps_the_model_clock_below_the_last_bar() {
        let db = conn();
        step(&db, "current", "known", NOW - 25, 4, FEED_WINDOW_MS);
        let latest = json!({"harness":"broca", "step_ref":"latest", "session":"current",
            "source":"runner", "occurred_at_ms":NOW, "prompt":8,"provider":"other",
            "verdict":"first"});
        db.execute(
            "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
             VALUES('broca','latest','runner','current',?1,?2)",
            params![NOW, latest.to_string()],
        )
        .unwrap();
        let initial = one_bar(&db, NOW);
        assert_eq!(initial.steps.len(), 1);
        let header = initial.latest.unwrap();
        assert_eq!(header["order"], 2);
        assert_eq!(header["model_order"], 1);
        assert_eq!(header["model_at_ms"], NOW - 25);
        assert_eq!(header["provider"], "demo");
        assert_eq!(initial.validity.oldest_ms, Some(NOW - 25));
        assert_eq!(initial.validity.valid_until_ms, Some(NOW + 1));
        let next = one_bar(&db, NOW + 1);
        assert!(next.latest.unwrap().get("model").is_none());
        assert_eq!(initial.steps, next.steps);
    }

    #[test]
    fn startup_snapshot_counts_an_offscreen_winner_in_the_expiry_bound() {
        let db = conn();
        let file = json!({"harness":"pi","step_ref":"shared","session":"current","source":"file",
            "occurred_at_ms":NOW - 20,"prompt":10,"verdict":"first"});
        db.execute(
            "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
            VALUES('pi','shared','file','current',?1,?2)",
            params![NOW - FEED_WINDOW_MS, file.to_string()],
        )
        .unwrap();
        step(&db, "current", "bar", NOW - 1, 12, 0);
        step(&db, "current", "shared", NOW, 16, 0);
        let initial = one_bar(&db, NOW);
        assert_eq!(initial.steps[0]["step_ref"], "bar");
        assert_eq!(initial.validity.oldest_ms, Some(NOW - 20));
        assert_eq!(initial.validity.valid_until_ms, Some(NOW + 1));
        assert_eq!(one_bar(&db, NOW + 1).steps[0]["step_ref"], "shared");
    }

    #[test]
    fn startup_snapshot_bounds_its_query_to_current_chats() {
        let db = conn();
        for i in 0..55 {
            step(&db, "current", &format!("step-{i}"), NOW - i, 20, 0);
        }
        let measured = || {
            let mut query = db.prepare(POSITIONS).unwrap();
            let keys = query
                .query_map([r#"["broca","pi"]"#, "current"], |row| row.get::<_, i64>(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            let work = query.get_status(rusqlite::StatementStatus::VmStep);
            let sessions = read(&db, NOW, selection()).unwrap().sessions;
            assert_eq!(sessions[0].steps.len(), 50);
            assert_eq!(sessions[0].steps[0]["step_ref"], "step-49");
            assert_eq!(sessions[0].steps[49]["step_ref"], "step-0");
            (keys, work, serde_json::to_value(sessions).unwrap())
        };
        let small = measured();
        db.execute("WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<10000)
            INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
            SELECT 'broca','else:'||n,'runner','chat:'||n,?1,json_object('occurred_at_ms',?1) FROM seq",[NOW]).unwrap();
        let large = measured();
        assert_eq!(small.0, large.0);
        assert_eq!(small.2, large.2);
        assert!(
            large.1 <= small.1 + 100,
            "{} to {} instructions",
            small.1,
            large.1
        );
    }
}
