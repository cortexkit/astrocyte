//! Goose stores with `usage_ledger`, written the way Goose writes them.

use super::*;
use crate::refresher::harness_drain::assert_set_aside;
use crate::state::test_state;
use rusqlite::{params, Connection};
use tempfile::TempDir;

static NEVER_STOP: AtomicBool = AtomicBool::new(false);

#[test]
fn read_history_once_goose_request_anchor_matches_record_not_just_number() {
    let temp = TempDir::new().unwrap();
    let goose = Goose::new(&temp);
    let state = test_state();
    goose.chat("original", "openai", LEDGER);
    goose.request("original", usage(20, 2, 0, 0), LEDGER + 1);
    let now = (LEDGER + DAY) * 1000;
    assert_eq!(
        goose
            .source()
            .drain(&state, now, &NEVER_STOP)
            .unwrap()
            .rows_recorded,
        1
    );

    goose.chat("replacement", "openai", LEDGER);
    // Keep the highest number but replace the record at that number.
    goose
        .db
        .execute(
            "UPDATE usage_ledger SET session_id='replacement',input_tokens=27",
            [],
        )
        .unwrap();
    let restarted = goose.source();
    assert_eq!(
        restarted
            .drain(&state, now + 1, &NEVER_STOP)
            .unwrap()
            .rows_recorded,
        1
    );
    assert_eq!(
        restarted
            .drain(&state, now + 2, &NEVER_STOP)
            .unwrap()
            .requests_emitted,
        0
    );
    let refs = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT count(DISTINCT session) FROM usage_event WHERE producer='goose'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(refs, 2);
}

#[test]
fn read_history_once_goose_saves_live_sessions_on_graceful_stop() {
    let temp = TempDir::new().unwrap();
    let goose = Goose::old(&temp);
    let state = test_state();
    // This older chat will drop below the inclusive timestamp cursor.
    goose.chat("live", "openai", LEDGER);
    goose.set_total("live", usage(20, 2, 0, 0), LEDGER);
    goose.chat("cursor", "openai", LEDGER + 1);
    let source = goose.source();
    let now = LEDGER * 1000;
    assert_eq!(
        source
            .drain(&state, now, &NEVER_STOP)
            .unwrap()
            .sessions_live,
        1
    );
    source.flush_history(&state).unwrap();
    let restarted = goose.source();
    assert_eq!(
        restarted
            .drain(&state, now + DAY * 1000, &NEVER_STOP)
            .unwrap()
            .rows_recorded,
        1
    );
    assert_eq!(
        restarted
            .drain(&state, now + DAY * 1000 + 1, &NEVER_STOP)
            .unwrap()
            .rows_recorded,
        0
    );
}

#[test]
fn read_history_once_goose_persists_unreadable_session_usage() {
    let temp = TempDir::new().unwrap();
    let goose = Goose::old(&temp);
    let state = test_state();
    goose.chat("damaged", "openai", LEDGER);
    goose
        .db
        .execute(
            "UPDATE sessions SET accumulated_input_tokens='invalid' WHERE id='damaged'",
            [],
        )
        .unwrap();
    let now = (LEDGER + DAY) * 1000;
    assert_eq!(
        goose
            .source()
            .drain(&state, now, &NEVER_STOP)
            .unwrap()
            .counts
            .unreadable_rows,
        1
    );
    assert_set_aside(&state, GOOSE_SOURCE_KEY, 1);
    assert_eq!(
        goose
            .source()
            .drain(&state, now + 1, &NEVER_STOP)
            .unwrap()
            .counts
            .unreadable_rows,
        1
    );
    assert_set_aside(&state, GOOSE_SOURCE_KEY, 1);
}

#[test]
fn read_history_once_goose_matches_full_history_after_restarts() {
    let temp = TempDir::new().unwrap();
    let goose = Goose::new(&temp);
    let resumed = test_state();
    let oracle = test_state();
    let mut source = goose.source();
    let ledger = |state: &SharedState| -> Vec<(String, String, i64)> {
        state
            .with_conn(|conn| {
                let mut query = conn
                    .prepare(
                        "SELECT event_id,role,quantity_units FROM usage_event
                JOIN measurement USING(event_key) ORDER BY event_id,role,unit",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = query
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                    .map_err(|error| error.to_string())?;
                rows.collect::<Result<_, _>>()
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    };
    let mut rng = 19_230_u32;
    let mut chats: Vec<String> = Vec::new();
    for step in 1..=64_i64 {
        rng ^= rng << 13;
        rng ^= rng >> 17;
        rng ^= rng << 5;
        match rng % 5 {
            0 if !chats.is_empty() => {
                let id = chats.pop().unwrap();
                goose.delete_chat(&id);
            }
            1 if !chats.is_empty() => goose.set_provider(&chats[0], "openai", LEDGER + step),
            kind => {
                let chat = format!("chat-{step}");
                if kind % 2 == 0 {
                    // Inserted after the newer sessions, but spent before them.
                    let old = LEDGER - DAY - step;
                    goose.chat(&chat, "openai", old);
                    goose.set_total(&chat, usage(30 + step, 2, 0, 0), old);
                } else {
                    goose.chat(&chat, "openai", LEDGER + step);
                    goose.request(&chat, usage(30 + step, 2, 0, 0), LEDGER + step);
                }
                chats.push(chat);
            }
        }
        let now = (LEDGER + DAY * 2 + step) * 1000;
        let before = ledger(&resumed);
        let _ = goose.source().drain(&resumed, now, &AtomicBool::new(true));
        assert_eq!(ledger(&resumed), before, "stopped drain, step {step}");
        if rng & 0x80 != 0 {
            source = goose.source();
        }
        source.drain(&resumed, now, &NEVER_STOP).unwrap();
        oracle
            .with_conn(|conn| {
                conn.execute_batch("DELETE FROM goose_position")
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        goose.source().drain(&oracle, now, &NEVER_STOP).unwrap();
        assert_eq!(ledger(&resumed), ledger(&oracle), "step {step}");
    }
    assert!(ledger(&resumed).len() > 25);
}

const SCHEMA_V14: &str =
    include_str!("../../astrocyte-readers/tests/fixtures/goose/schema-v14.sql");
const UPGRADE: &str =
    include_str!("../../astrocyte-readers/tests/fixtures/goose/upgrade-v14-to-v18.sql");
const SCHEMA_V18: &str =
    include_str!("../../astrocyte-readers/tests/fixtures/goose/schema-v18.sql");

const DAY: i64 = 24 * 60 * 60;
/// 2026-08-01 00:00:00 UTC in seconds: when the test databases get the ledger.
const LEDGER: i64 = 1_785_542_400;

/// Input, output, cache read and cache write.
type Usage = [Option<i64>; 4];

fn usage(input: i64, output: i64, cache_read: i64, cache_write: i64) -> Usage {
    [input, output, cache_read, cache_write].map(Some)
}

struct Goose {
    path: PathBuf,
    db: Connection,
}

impl Goose {
    fn create(path: &Path, schema: &str) -> Self {
        let db = Connection::open(path).unwrap();
        db.execute_batch(schema).unwrap();
        let goose = Self {
            path: path.to_path_buf(),
            db,
        };
        goose.stamp_versions(LEDGER);
        goose
    }

    /// A database that a Goose with the ledger created.
    fn new(dir: &TempDir) -> Self {
        Self::create(&dir.path().join("sessions.db"), SCHEMA_V18)
    }

    /// A database of a Goose without the ledger.
    fn old(dir: &TempDir) -> Self {
        Self::create(&dir.path().join("sessions.db"), SCHEMA_V14)
    }

    fn upgrade(&self) {
        self.db.execute_batch(UPGRADE).unwrap();
        self.stamp_versions(LEDGER);
    }

    fn stamp_versions(&self, at_s: i64) {
        self.db
            .execute(
                "UPDATE schema_version SET applied_at=datetime(?1,'unixepoch')",
                [at_s],
            )
            .unwrap();
    }

    fn chat(&self, id: &str, provider: &str, created_s: i64) {
        self.db
            .execute(
                "INSERT INTO sessions (id,working_dir,created_at,updated_at,provider_name,model_config_json)
                 VALUES (?1,'/invented/project',datetime(?2,'unixepoch'),datetime(?2,'unixepoch'),?3,
                         '{\"model_name\":\"chat-model\"}')",
                params![id, created_s, provider],
            )
            .unwrap();
    }

    fn set_provider(&self, id: &str, provider: &str, at_s: i64) {
        self.db
            .execute(
                "UPDATE sessions SET provider_name=?2,updated_at=datetime(?3,'unixepoch') WHERE id=?1",
                params![id, provider, at_s],
            )
            .unwrap();
    }

    /// Set a chat's totals: what an import does, and in a database without the
    /// ledger every request.
    fn set_total(&self, id: &str, [input, output, cache_read, cache_write]: Usage, at_s: i64) {
        self.db
            .execute(
                "UPDATE sessions SET accumulated_input_tokens=?2,accumulated_output_tokens=?3,
                 accumulated_cache_read_tokens=?4,accumulated_cache_write_tokens=?5,
                 updated_at=datetime(?6,'unixepoch') WHERE id=?1",
                params![id, input, output, cache_read, cache_write, at_s],
            )
            .unwrap();
    }

    /// Goose's `record_usage_metrics`, without the cost and the total counter.
    fn request(&self, id: &str, [input, output, cache_read, cache_write]: Usage, at_s: i64) {
        self.db
            .execute(
                "INSERT INTO usage_ledger (session_id,created_timestamp,input_tokens,output_tokens,
                     cache_read_tokens,cache_write_tokens,cost_source)
                 SELECT s.id,?2,
                        MAX(COALESCE(s.accumulated_input_tokens,0)-l.input_sum,0),
                        MAX(COALESCE(s.accumulated_output_tokens,0)-l.output_sum,0),
                        MAX(COALESCE(s.accumulated_cache_read_tokens,0)-l.cache_read_sum,0),
                        MAX(COALESCE(s.accumulated_cache_write_tokens,0)-l.cache_write_sum,0),
                        'carried_forward'
                 FROM sessions s,
                      (SELECT COALESCE(SUM(input_tokens),0) AS input_sum,
                              COALESCE(SUM(output_tokens),0) AS output_sum,
                              COALESCE(SUM(cache_read_tokens),0) AS cache_read_sum,
                              COALESCE(SUM(cache_write_tokens),0) AS cache_write_sum
                       FROM usage_ledger WHERE session_id=?1) l
                 WHERE s.id=?1 AND (COALESCE(s.accumulated_input_tokens,0)>l.input_sum
                                    OR COALESCE(s.accumulated_output_tokens,0)>l.output_sum)",
                params![id, at_s],
            )
            .unwrap();
        self.db
            .execute(
                "UPDATE sessions SET
                     accumulated_input_tokens=COALESCE(accumulated_input_tokens,0)+?2,
                     accumulated_output_tokens=COALESCE(accumulated_output_tokens,0)+?3,
                     accumulated_cache_read_tokens=COALESCE(accumulated_cache_read_tokens,0)+?4,
                     accumulated_cache_write_tokens=COALESCE(accumulated_cache_write_tokens,0)+?5,
                     updated_at=datetime(?6,'unixepoch') WHERE id=?1",
                params![
                    id,
                    input.unwrap_or(0),
                    output.unwrap_or(0),
                    cache_read.unwrap_or(0),
                    cache_write.unwrap_or(0),
                    at_s
                ],
            )
            .unwrap();
        self.db
            .execute(
                "INSERT INTO usage_ledger (session_id,created_timestamp,model,input_tokens,
                     output_tokens,cache_read_tokens,cache_write_tokens,cost_source)
                 VALUES (?1,?2,'request-model',?3,?4,?5,?6,'estimated')",
                params![id, at_s, input, output, cache_read, cache_write],
            )
            .unwrap();
    }

    fn delete_chat(&self, id: &str) {
        for sql in [
            "DELETE FROM usage_ledger WHERE session_id=?1",
            "DELETE FROM sessions WHERE id=?1",
        ] {
            self.db.execute(sql, [id]).unwrap();
        }
    }

    fn source(&self) -> GooseSource {
        GooseSource::at(&self.path)
    }

    fn source_with_page(&self, request_page: usize) -> GooseSource {
        GooseSource {
            request_page,
            ..self.source()
        }
    }
}

fn drain(source: &GooseSource, state: &SharedState, at_s: i64) -> GooseDrainOutcome {
    source.drain(state, at_s * 1000, &NEVER_STOP).unwrap()
}

/// A restart: a new source without a position reads everything again.
fn drain_after_restart(goose: &Goose, state: &SharedState, at_s: i64) -> GooseDrainOutcome {
    drain(&goose.source(), state, at_s)
}

/// What an earlier version did with a chat that had been quiet for a day: one
/// event with everything the chat had used.
fn record_whole_chat(state: &SharedState, id: &str, created_s: i64, total: [u64; 4], at_s: i64) {
    let [input, output, cache_read, cache_write] = total;
    let cached = cache_read + cache_write > 0;
    let request = map_session(GooseSession {
        session_id: id.into(),
        project_root: Some("/invented/project".into()),
        provider: Some("openai".into()),
        model: Some("chat-model".into()),
        created_at_ms: Some(created_s * 1000),
        updated_at_ms: None,
        has_requests: false,
        created_with_ledger: false,
        usage: GooseUsage {
            input: astrocyte_readers::sessions::roles::DerivedRole::Measured(input).unless(cached),
            cache_read: Some(cache_read),
            cache_write: Some(cache_write),
            output: Some(output),
        },
    })
    .unwrap();
    ensure_runtime_row(state, GOOSE_SOURCE_KEY).unwrap();
    let tally = crate::refresher::harness_drain::record_requests(
        state,
        GOOSE_SOURCE_KEY,
        &[request],
        at_s * 1000,
        &|| false,
    )
    .unwrap();
    assert_eq!(tally.recorded, 1);
}

fn count(state: &SharedState, sql: &str) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row(sql, [], |row| row.get(0))
                .map_err(|error| error.to_string())
        })
        .unwrap()
}

/// Every recorded reference, sorted.
fn refs(state: &SharedState) -> Vec<String> {
    state
        .with_conn(|conn| {
            let mut statement = conn
                .prepare("SELECT producer_ref FROM usage_event WHERE producer='goose' ORDER BY 1")
                .unwrap();
            let rows = statement.query_map([], |row| row.get(0)).unwrap();
            Ok(rows.collect::<Result<_, _>>().unwrap())
        })
        .unwrap()
}

/// The recorded sum of one role over all events.
fn recorded(state: &SharedState, role: &str) -> i64 {
    count(
        state,
        &format!(
            "SELECT COALESCE(SUM(quantity_units),0) FROM measurement JOIN usage_event USING(event_key)
             WHERE producer='goose' AND role='{role}'"
        ),
    )
}

fn assert_nothing_refused(state: &SharedState) {
    assert_eq!(count(state, "SELECT COUNT(*) FROM rejected_delivery"), 0);
}

#[test]
fn a_request_is_one_event_without_its_cache_in_the_input() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::new(&dir);
    goose.chat("20260801_1", "openai", LEDGER + 60);
    goose.request("20260801_1", usage(1000, 50, 700, 100), LEDGER + 90);
    goose.request("20260801_1", [Some(400), Some(20), None, None], LEDGER + 95);
    let state = test_state();
    // Seconds after the request, not a day later.
    let outcome = drain(&goose.source(), &state, LEDGER + 100);
    assert_eq!((outcome.requests_emitted, outcome.rows_recorded), (2, 2));
    let rows: Vec<(String, String, String, i64, String)> = state
        .with_conn(|conn| {
            let mut statement = conn
                .prepare(
                    "SELECT producer_ref,producer_lineage||'|'||session||'|'||provider||'|'||
                            model||'|'||project_root,charge_basis,occurred_at_ms,
                            (SELECT group_concat(role||'='||quantity_units,' ') FROM
                                (SELECT * FROM measurement m WHERE m.event_key=e.event_key ORDER BY role))
                     FROM usage_event e ORDER BY occurred_at_ms",
                )
                .unwrap();
            let rows = statement
                .query_map([], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?))
                })
                .unwrap();
            Ok(rows.collect::<Result<_, _>>().unwrap())
        })
        .unwrap();
    let origin = "20260801_1|20260801_1|openai|request-model|/invented/project";
    assert_eq!(
        rows,
        [
            (
                format!("20260801_1:{}:1", LEDGER + 90),
                origin.into(),
                "unknown".into(),
                (LEDGER + 90) * 1000,
                "cache_read=700 cache_write=100 input=200 output=50".into()
            ),
            (
                format!("20260801_1:{}:2", LEDGER + 95),
                origin.into(),
                "unknown".into(),
                (LEDGER + 95) * 1000,
                "input=400 output=20".into()
            ),
        ]
    );
}

/// The fault that made this reader count requests: a chat was counted once,
/// after its first day of rest, and never again.
#[test]
fn a_chat_continued_after_days_counts_its_new_requests() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::new(&dir);
    goose.chat("20260801_1", "openai", LEDGER + 60);
    goose.request("20260801_1", usage(1000, 50, 0, 0), LEDGER + 90);
    let state = test_state();
    let source = goose.source();
    drain(&source, &state, LEDGER + 100);
    drain(&source, &state, LEDGER + 2 * DAY);
    assert_eq!(recorded(&state, "input"), 1000);
    goose.request("20260801_1", usage(3000, 70, 0, 0), LEDGER + 3 * DAY);
    assert_eq!(
        drain(&source, &state, LEDGER + 3 * DAY + 5).rows_recorded,
        1
    );
    assert_eq!(drain(&source, &state, LEDGER + 5 * DAY).rows_recorded, 0);
    assert_eq!(refs(&state).len(), 2);
    assert_eq!(recorded(&state, "input"), 4000);
    assert_eq!(recorded(&state, "output"), 120);
    assert_nothing_refused(&state);
}

/// Goose adds a row with the chat's total so far before the first request it
/// records in an old chat. The old part is counted once, as the chat's total,
/// and without waiting for a quiet day.
#[test]
fn a_continued_old_chat_counts_its_old_part_once() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::old(&dir);
    goose.chat("20260731_1", "openai", LEDGER - DAY);
    goose.set_total("20260731_1", usage(5000, 400, 0, 0), LEDGER - 60);
    let state = test_state();
    let source = goose.source();
    assert_eq!(drain(&source, &state, LEDGER - 30).sessions_live, 1);
    goose.upgrade();
    goose.request("20260731_1", usage(1000, 50, 0, 0), LEDGER + 90);
    assert_eq!(
        goose
            .db
            .query_row("SELECT COUNT(*) FROM usage_ledger", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        2,
        "the store has the carried forward row"
    );
    drain(&source, &state, LEDGER + 100);
    assert_eq!(
        refs(&state),
        [
            "20260731_1".to_string(),
            format!("20260731_1:{}:2", LEDGER + 90)
        ]
    );
    assert_eq!(recorded(&state, "input"), 6000);
    assert_eq!(recorded(&state, "output"), 450);

    goose.request("20260731_1", usage(200, 5, 0, 0), LEDGER + 120);
    drain(&source, &state, LEDGER + 130);
    drain_after_restart(&goose, &state, LEDGER + 140);
    assert_eq!(recorded(&state, "input"), 6200);
    assert_nothing_refused(&state);
}

/// An old chat with a damaged request says nothing of what it used before the
/// ledger: the damaged counters are part of the chat's total.
#[test]
fn a_damaged_request_holds_back_the_old_part_until_it_is_repaired() {
    for (damage, repair) in [
        ("output_tokens=-1", "output_tokens=50"),
        ("output_tokens='many'", "output_tokens=50"),
        ("created_timestamp='never'", "created_timestamp=1785542490"),
    ] {
        let dir = TempDir::new().unwrap();
        let goose = Goose::old(&dir);
        goose.chat("20260731_1", "openai", LEDGER - DAY);
        goose.set_total("20260731_1", usage(5000, 400, 0, 0), LEDGER - 60);
        goose.upgrade();
        goose.request("20260731_1", usage(1000, 50, 0, 0), LEDGER + 90);
        goose.request("20260731_1", usage(2000, 60, 0, 0), LEDGER + 95);
        let set = |change: &str| {
            let sql = format!("UPDATE usage_ledger SET {change} WHERE id=2");
            goose.db.execute_batch(&sql).unwrap();
        };
        set(damage);

        let state = test_state();
        let source = goose.source();
        let good = format!("20260731_1:{}:3", LEDGER + 95);
        assert_eq!(drain(&source, &state, LEDGER + 100).rows_recorded, 1);
        assert_eq!(refs(&state), [good.as_str()], "{damage}");
        assert_eq!(recorded(&state, "output"), 60, "{damage}");
        // The unreadable request and the accumulated usage it prevents us
        // from separating are distinct places in the store.
        assert_set_aside(&state, "goose", 2);

        set(repair);
        drain(&source, &state, LEDGER + 130);
        assert_eq!(refs(&state), ["20260731_1", good.as_str()], "{damage}");
        assert_eq!(recorded(&state, "output"), 460, "{damage}");
        assert_eq!(recorded(&state, "input"), 7000, "{damage}");
        assert_nothing_refused(&state);
    }
}

/// The counters of each chat are valid, but one chat's add up to more than an
/// integer in the database holds.
#[test]
fn one_chats_overflow_does_not_stop_the_others() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::new(&dir);
    for chat in ["20260801_1", "20260801_2"] {
        goose.chat(chat, "openai", LEDGER + 60);
        goose.request(chat, usage(1000, 50, 0, 0), LEDGER + 90);
    }
    // Ids 1 and 3 are the first chat's, id 2 the other's.
    goose.request("20260801_1", usage(1000, 50, 0, 0), LEDGER + 95);
    goose
        .db
        .execute(
            "UPDATE usage_ledger SET output_tokens=?1 WHERE session_id='20260801_1'",
            [i64::MAX],
        )
        .unwrap();
    let state = test_state();
    drain(&goose.source(), &state, LEDGER + 100);
    assert!(refs(&state).contains(&format!("20260801_2:{}:2", LEDGER + 90)));
}

/// Continuing a chat turns its absent cache counters into zero and can change
/// its provider. The recorded total still stands and is not delivered again.
#[test]
fn a_recorded_total_stays_when_goose_continues_the_chat() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::old(&dir);
    goose.chat("20260731_1", "openai", LEDGER - DAY);
    goose.set_total(
        "20260731_1",
        [Some(5000), Some(400), None, None],
        LEDGER - 60,
    );
    let state = test_state();
    goose.upgrade();
    assert_eq!(
        drain(&goose.source(), &state, LEDGER + DAY).rows_recorded,
        1
    );
    goose.set_provider("20260731_1", "anthropic", LEDGER + 2 * DAY);
    goose.request("20260731_1", usage(1000, 50, 0, 0), LEDGER + 2 * DAY);
    let outcome = drain_after_restart(&goose, &state, LEDGER + 2 * DAY + 5);
    assert_eq!((outcome.requests_emitted, outcome.sessions_emitted), (1, 0));
    assert_eq!(recorded(&state, "input"), 6000);
    assert_nothing_refused(&state);
}

/// The total is recorded with the first page here, before the later requests
/// of the same chat are read. They happened before it was recorded, but it
/// doesn't contain them.
#[test]
fn a_total_recorded_with_the_first_page_does_not_hide_later_pages() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::old(&dir);
    goose.chat("20260731_1", "openai", LEDGER - DAY);
    goose.set_total("20260731_1", usage(5000, 400, 0, 0), LEDGER - 60);
    goose.upgrade();
    for step in 1..=5 {
        goose.request("20260731_1", usage(100, 10, 0, 0), LEDGER + step);
    }
    let state = test_state();
    let source = goose.source_with_page(2);
    let mut drains = 1;
    drain(&source, &state, LEDGER + 100);
    while source.has_unread_history() {
        drains += 1;
        drain(&source, &state, LEDGER + 100);
    }
    // Six rows, and the empty page that shows the end.
    assert_eq!(drains, 4);
    assert_eq!(recorded(&state, "input"), 5500);
    assert_eq!(refs(&state).len(), 6);
}

#[test]
fn an_imported_chat_is_left_out_but_its_new_requests_count() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::new(&dir);
    // Goose's import creates a chat now and copies the exported totals into it.
    goose.chat("20260802_1", "openai", LEDGER + DAY);
    goose.set_total("20260802_1", usage(8000, 600, 0, 0), LEDGER + DAY);
    let state = test_state();
    let source = goose.source();
    assert_eq!(drain(&source, &state, LEDGER + 3 * DAY).rows_recorded, 0);
    goose.request("20260802_1", usage(1000, 50, 0, 0), LEDGER + 4 * DAY);
    drain(&source, &state, LEDGER + 6 * DAY);
    assert_eq!(refs(&state), [format!("20260802_1:{}:2", LEDGER + 4 * DAY)]);
    assert_eq!(recorded(&state, "input"), 1000);
}

/// Earlier versions recorded such a chat with its requests in one total.
#[test]
fn requests_inside_an_earlier_whole_total_are_left_out() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::new(&dir);
    goose.chat("20260801_1", "openai", LEDGER + 60);
    goose.request("20260801_1", usage(1000, 50, 0, 0), LEDGER + 90);
    goose.request("20260801_1", usage(2000, 60, 0, 0), LEDGER + 95);
    goose.stamp_versions(LEDGER);
    let state = test_state();
    let whole = [3000, 110, 0, 0];
    record_whole_chat(&state, "20260801_1", LEDGER + 60, whole, LEDGER + 2 * DAY);
    goose.request("20260801_1", usage(400, 7, 0, 0), LEDGER + 3 * DAY);

    drain_after_restart(&goose, &state, LEDGER + 3 * DAY + 5);
    drain_after_restart(&goose, &state, LEDGER + 9 * DAY);
    assert_eq!(
        refs(&state),
        [
            "20260801_1".to_string(),
            format!("20260801_1:{}:3", LEDGER + 3 * DAY)
        ]
    );
    assert_eq!(recorded(&state, "input"), 3400);
    assert_eq!(recorded(&state, "output"), 117);
    assert_nothing_refused(&state);
}

/// The same with a chat from before the ledger: the earlier total holds the old
/// part and the requests.
#[test]
fn an_earlier_whole_total_of_an_old_chat_covers_its_requests() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::old(&dir);
    goose.chat("20260731_1", "openai", LEDGER - DAY);
    goose.set_total("20260731_1", usage(5000, 400, 3000, 0), LEDGER - 60);
    goose.upgrade();
    goose.request("20260731_1", usage(1000, 50, 800, 0), LEDGER + 90);
    let state = test_state();
    let whole = [6000, 450, 3800, 0];
    record_whole_chat(&state, "20260731_1", LEDGER - DAY, whole, LEDGER + 2 * DAY);
    goose.request("20260731_1", usage(400, 7, 100, 0), LEDGER + 3 * DAY);
    drain_after_restart(&goose, &state, LEDGER + 3 * DAY + 5);
    assert_eq!(refs(&state).len(), 2);
    assert_eq!(recorded(&state, "output"), 457);
    assert_eq!(recorded(&state, "cache_read"), 3900);
    assert_nothing_refused(&state);
}

#[test]
fn chats_another_reader_counts_are_left_out() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::old(&dir);
    let providers = [
        "claude-code",
        "claude-acp",
        "codex",
        "codex-acp",
        "gemini-cli",
        "pi-acp",
        "copilot-acp",
        "amp-acp",
        "cursor-agent",
    ];
    for provider in providers {
        let old = format!("old-{provider}");
        goose.chat(&old, provider, LEDGER - DAY);
        goose.set_total(&old, usage(5000, 400, 0, 0), LEDGER - 60);
    }
    goose.upgrade();
    for provider in providers {
        let new = format!("new-{provider}");
        goose.chat(&new, provider, LEDGER + 1);
        goose.request(&new, usage(1000, 50, 0, 0), LEDGER + 90);
    }
    goose
        .db
        .execute_batch(
            "UPDATE usage_ledger SET input_tokens='bad' WHERE session_id='new-claude-code'",
        )
        .unwrap();
    let state = test_state();
    assert_eq!(
        drain(&goose.source(), &state, LEDGER + 2 * DAY).rows_recorded,
        6
    );
    let at = LEDGER + 90;
    assert_eq!(
        refs(&state),
        [
            format!("new-amp-acp:{at}:8"),
            format!("new-copilot-acp:{at}:7"),
            format!("new-cursor-agent:{at}:9"),
            "old-amp-acp".into(),
            "old-copilot-acp".into(),
            "old-cursor-agent".into(),
        ]
    );
    assert_eq!(count(&state, "SELECT COUNT(*) FROM set_aside_record"), 0);
}

#[test]
fn a_database_without_the_ledger_records_chats_after_a_quiet_day() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::old(&dir);
    goose.chat("20260731_1", "openai", LEDGER - DAY);
    goose.set_total("20260731_1", usage(5000, 400, 0, 0), LEDGER);
    goose.chat("20260731_2", "claude-acp", LEDGER - DAY);
    goose.set_total("20260731_2", usage(7000, 500, 0, 0), LEDGER);
    let state = test_state();
    let source = goose.source();
    let live = drain(&source, &state, LEDGER + DAY - 1);
    assert_eq!((live.sessions_live, live.rows_recorded), (1, 0));
    assert_eq!(drain(&source, &state, LEDGER + DAY).rows_recorded, 1);
    assert_eq!(refs(&state), ["20260731_1"]);
    assert_eq!(recorded(&state, "input"), 5000);
}

/// The provider is the chat's present one, so the same request would differ
/// from the recorded one and be refused at every start.
#[test]
fn a_restart_delivers_nothing_again_even_with_another_provider() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::old(&dir);
    goose.chat("20260731_1", "openai", LEDGER - DAY);
    goose.set_total("20260731_1", usage(5000, 400, 0, 0), LEDGER - 60);
    goose.upgrade();
    goose.request("20260731_1", usage(1000, 50, 0, 0), LEDGER + 90);
    goose.request("20260731_1", usage(2000, 60, 0, 0), LEDGER + 95);
    let state = test_state();
    assert_eq!(
        drain(&goose.source(), &state, LEDGER + 100).rows_recorded,
        3
    );
    for provider in ["openai", "anthropic"] {
        goose.set_provider("20260731_1", provider, LEDGER + 200);
        let again = drain_after_restart(&goose, &state, LEDGER + 3 * DAY);
        assert_eq!((again.requests_emitted, again.sessions_emitted), (0, 0));
    }
    assert_eq!(recorded(&state, "input"), 8000);
    assert_nothing_refused(&state);
}

/// Claude Code's reader counted the first request. It must not appear here
/// when the chat has moved on to a provider that only Goose records.
#[test]
fn requests_passed_over_before_a_provider_change_stay_out_after_a_restart() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::new(&dir);
    goose.chat("20260801_1", "claude-acp", LEDGER + 60);
    goose.request("20260801_1", usage(1000, 50, 0, 0), LEDGER + 90);
    let state = test_state();
    let source = goose.source();
    assert_eq!(drain(&source, &state, LEDGER + 100).rows_recorded, 0);
    goose.set_provider("20260801_1", "anthropic", LEDGER + 110);
    goose.request("20260801_1", usage(2000, 60, 0, 0), LEDGER + 120);
    assert_eq!(drain(&source, &state, LEDGER + 130).rows_recorded, 1);
    drain_after_restart(&goose, &state, LEDGER + 140);
    assert_eq!(refs(&state), [format!("20260801_1:{}:2", LEDGER + 120)]);
    assert_eq!(recorded(&state, "input"), 2000);
}

/// A person deletes Goose's database and starts again on the same day: ids and
/// chat ids are the same again, only the time is later.
#[test]
fn a_replaced_database_with_ids_from_one_is_read() {
    let dir = TempDir::new().unwrap();
    let state = test_state();
    let goose = Goose::new(&dir);
    let source = goose.source();
    goose.chat("20260801_1", "openai", LEDGER + 60);
    for step in 0..3 {
        goose.request("20260801_1", usage(1000, 50, 0, 0), LEDGER + 90 + step);
    }
    assert_eq!(drain(&source, &state, LEDGER + 100).rows_recorded, 3);

    // Keep the old file, so that the new one can't get its identity.
    let path = goose.path.clone();
    drop(goose);
    std::fs::rename(&path, dir.path().join("deleted.db")).unwrap();
    let goose = Goose::new(&dir);
    goose.chat("20260801_1", "openai", LEDGER + 1000);
    goose.request("20260801_1", usage(1000, 50, 0, 0), LEDGER + 1090);
    assert_eq!(drain(&source, &state, LEDGER + 1100).rows_recorded, 1);
    goose.request("20260801_1", usage(1000, 50, 0, 0), LEDGER + 1190);
    assert_eq!(
        drain_after_restart(&goose, &state, LEDGER + 1200).rows_recorded,
        1
    );
    assert_eq!(refs(&state).len(), 5);
    assert_eq!(recorded(&state, "input"), 5000);
    assert_nothing_refused(&state);
}

#[test]
fn a_request_after_the_clock_was_set_back_is_read_after_a_restart() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::new(&dir);
    goose.chat("20260801_1", "openai", LEDGER + 60);
    goose.request("20260801_1", usage(1000, 50, 0, 0), LEDGER + 9000);
    let state = test_state();
    drain(&goose.source(), &state, LEDGER + 9001);
    goose.request("20260801_1", usage(2000, 60, 0, 0), LEDGER + 90);
    assert_eq!(
        drain_after_restart(&goose, &state, LEDGER + 9002).rows_recorded,
        1
    );
    assert_eq!(recorded(&state, "input"), 3000);
}

#[test]
fn a_request_written_between_two_pages_is_read() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::new(&dir);
    goose.chat("20260801_1", "openai", LEDGER + 60);
    goose.request("20260801_1", usage(1, 1, 0, 0), LEDGER + 90);
    goose.request("20260801_1", usage(10, 1, 0, 0), LEDGER + 91);
    let state = test_state();
    let source = goose.source_with_page(2);
    assert_eq!(drain(&source, &state, LEDGER + 100).rows_recorded, 2);
    assert!(source.has_unread_history());
    let pending = "SELECT pending_unknown FROM source_runtime WHERE source_key='goose'";
    assert_eq!(count(&state, pending), 1);
    goose.chat("20260801_2", "openai", LEDGER + 92);
    goose.request("20260801_2", usage(100, 1, 0, 0), LEDGER + 92);
    assert_eq!(drain(&source, &state, LEDGER + 101).rows_recorded, 1);
    assert!(!source.has_unread_history());
    assert_eq!(count(&state, pending), 0);
    assert_eq!(recorded(&state, "input"), 111);
    // A quiet store delivers nothing more, and isn't read from the start again:
    // the first page would announce the second one.
    for at in 102..105 {
        let idle = drain(&source, &state, LEDGER + at);
        assert_eq!((idle.requests_emitted, idle.sessions_emitted), (0, 0));
        assert!(!source.has_unread_history());
    }
}

/// A page that isn't committed is read again: the later rows of a chat must not
/// be recorded without it.
#[test]
fn a_page_that_fails_to_commit_is_read_again() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::new(&dir);
    goose.chat("20260801_1", "openai", LEDGER + 60);
    for step in 0..3 {
        goose.request("20260801_1", usage(100, 1, 0, 0), LEDGER + 90 + step);
    }
    let state = test_state();
    let source = goose.source_with_page(2);
    let execute = |sql: &str| {
        state
            .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
            .unwrap();
    };
    execute(
        "CREATE TRIGGER fail_goose BEFORE INSERT ON usage_event
         BEGIN SELECT RAISE(ABORT,'test failure'); END",
    );
    assert!(source
        .drain(&state, (LEDGER + 100) * 1000, &NEVER_STOP)
        .is_err());
    execute("DROP TRIGGER fail_goose");
    assert_eq!(drain(&source, &state, LEDGER + 101).rows_recorded, 2);
    assert_eq!(drain(&source, &state, LEDGER + 102).rows_recorded, 1);
    assert_eq!(recorded(&state, "input"), 300);
}

#[test]
fn a_chat_deleted_in_goose_keeps_its_recorded_requests() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::new(&dir);
    goose.chat("20260801_1", "openai", LEDGER + 60);
    goose.request("20260801_1", usage(1000, 50, 0, 0), LEDGER + 90);
    let state = test_state();
    let source = goose.source();
    drain(&source, &state, LEDGER + 100);
    goose.delete_chat("20260801_1");
    goose.chat("20260801_2", "openai", LEDGER + 110);
    goose.request("20260801_2", usage(200, 5, 0, 0), LEDGER + 120);
    drain(&source, &state, LEDGER + 130);
    drain_after_restart(&goose, &state, LEDGER + 2 * DAY);
    assert_eq!(
        refs(&state),
        [
            format!("20260801_1:{}:1", LEDGER + 90),
            format!("20260801_2:{}:2", LEDGER + 120)
        ]
    );
}

#[test]
fn an_unreadable_request_is_set_aside_and_the_next_one_recorded() {
    let dir = TempDir::new().unwrap();
    let goose = Goose::new(&dir);
    goose.chat("20260801_1", "openai", LEDGER + 60);
    goose.request("20260801_1", usage(1000, 50, 0, 0), LEDGER + 90);
    goose.request("20260801_1", usage(2000, 60, 0, 0), LEDGER + 95);
    goose
        .db
        .execute_batch("UPDATE usage_ledger SET output_tokens='many' WHERE id=1")
        .unwrap();
    let state = test_state();
    for restart in 0..2 {
        let health = goose
            .source()
            .drain_for_health(&state, (LEDGER + 100 + restart) * 1000, &NEVER_STOP)
            .unwrap();
        assert_eq!(health, None);
    }
    assert_eq!(refs(&state), [format!("20260801_1:{}:2", LEDGER + 95)]);
    assert_eq!(recorded(&state, "input"), 2000);
    assert_set_aside(&state, "goose", 1);
    // Health compares it with the recorded request, once.
    assert_eq!(state.set_aside_watch().counted("goose"), (1, 1));
}
