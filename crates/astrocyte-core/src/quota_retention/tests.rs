use super::*;
use rusqlite::{params, Connection};

const PERIOD_ONE: &str = "2020-01-01T00:00:00Z";
const PERIOD_TWO: &str = "2020-01-01T05:00:00Z";

fn store() -> Connection {
    let conn = Connection::open_in_memory().unwrap();
    crate::store::initialize_connection(&conn).unwrap();
    for migration in crate::store::MIGRATIONS {
        conn.execute_batch(migration.statements).unwrap();
    }
    conn
}

fn insert(conn: &Connection, table: &str, instant: i64, resets_at: Option<&str>) {
    // In both tables the first four columns after naming them below form the
    // stream and timestamp key; the identity column differs by sample kind.
    let identity = if table == "window_sample" {
        "account_ref"
    } else {
        "credential_ref"
    };
    conn.execute(
        &format!(
            "INSERT INTO {table} (provider,{identity},pool_key,fetched_at_instant,
                                    used_percent,resets_at,window_minutes)
                  VALUES ('claude','shared-ref','primary',?1,42,?2,300)"
        ),
        params![instant, resets_at],
    )
    .unwrap();
}

fn readings(conn: &Connection, table: &str) -> Vec<i64> {
    conn.prepare(&format!(
        "SELECT fetched_at_instant FROM {table} ORDER BY fetched_at_instant"
    ))
    .unwrap()
    .query_map([], |row| row.get(0))
    .unwrap()
    .collect::<Result<_>>()
    .unwrap()
}

fn check_delete_guard(table: &str) {
    let conn = store();
    let recent = chrono::Utc::now().timestamp_nanos_opt().unwrap() - HOUR_NS;
    insert(&conn, table, 1, Some(PERIOD_ONE));
    insert(&conn, table, 2, Some(PERIOD_ONE));
    insert(&conn, table, recent, Some(PERIOD_ONE));
    let delete = |ts| {
        conn.execute(
            &format!("DELETE FROM {table} WHERE fetched_at_instant=?1"),
            [ts],
        )
    };
    assert_eq!(delete(2).unwrap(), 1, "old non-boundary reading");
    assert!(
        delete(recent).is_err(),
        "recent reading must refuse deletion"
    );
    assert!(delete(1).is_err(), "period first must refuse deletion");
    assert_eq!(readings(&conn, table), vec![1, recent]);
}

#[test]
fn quota_retention_window_sample_delete_guard() {
    check_delete_guard("window_sample");
}

#[test]
fn quota_retention_credential_window_sample_delete_guard() {
    check_delete_guard("credential_window_sample");
}

fn tick(conn: &Connection, walk: &mut QuotaRetention, now_ns: i64) {
    walk.tick_with_budget(
        now_ns / NS_PER_MS,
        &AtomicBool::new(false),
        Duration::MAX,
        |walk, now_ms| {
            let tx = conn.unchecked_transaction()?;
            let batch = walk.batch_in_tx(&tx, now_ms)?;
            tx.commit()?;
            Ok::<_, rusqlite::Error>(batch)
        },
    )
    .unwrap();
}

#[test]
fn quota_retention_keeps_hour_end_and_period_first_per_stream() {
    use crate::quota_history::{quota_history, Grain, QuotaHistoryRequest};

    let conn = store();
    let mut walk = QuotaRetention::default();
    let second_period = 4 * NS_PER_MS;
    for (table, period_first) in [("window_sample", 1), ("credential_window_sample", 2)] {
        insert(&conn, table, period_first, Some(PERIOD_ONE));
        insert(&conn, table, 3, Some(PERIOD_ONE));
        insert(&conn, table, second_period, Some(PERIOD_TWO));
        insert(&conn, table, second_period + 1, Some(PERIOD_TWO));
        // The fetch time can be just before the edge, not an integer millisecond.
        insert(&conn, table, HOUR_NS - 1, Some(PERIOD_TWO));
        for hour in [1, 2] {
            for offset in [0, 1] {
                insert(&conn, table, hour * HOUR_NS + offset, None);
            }
        }
    }
    // The credential period's first instant is not protected in the account stream.
    insert(&conn, "window_sample", 2, Some(PERIOD_ONE));

    // Hour one ends exactly at the 30-day line, so it is not eligible yet.
    let now_ns = RETENTION_NS + 2 * HOUR_NS;
    tick(&conn, &mut walk, now_ns);
    for (table, first) in [("window_sample", 1), ("credential_window_sample", 2)] {
        assert_eq!(
            readings(&conn, table),
            vec![
                first,
                second_period,
                HOUR_NS - 1,
                HOUR_NS,
                HOUR_NS + 1,
                2 * HOUR_NS,
                2 * HOUR_NS + 1
            ],
            "{table}"
        );
    }

    tick(&conn, &mut walk, now_ns + NS_PER_MS);
    for (table, first) in [("window_sample", 1), ("credential_window_sample", 2)] {
        assert_eq!(
            readings(&conn, table),
            vec![
                first,
                second_period,
                HOUR_NS - 1,
                HOUR_NS + 1,
                2 * HOUR_NS,
                2 * HOUR_NS + 1
            ],
            "{table}"
        );
    }

    let report = quota_history(
        &conn,
        &QuotaHistoryRequest {
            from_ms: 0,
            to_ms: HOUR_NS / NS_PER_MS,
            grain: Grain::Hour,
            quota_providers: None,
        },
    )
    .unwrap();
    assert_eq!(report.windows.len(), 2);
    for window in report.windows {
        assert_eq!(window.buckets[0].samples, 3);
        assert_eq!(window.resets.len(), 1);
        assert_eq!(window.resets[0].at_ms, second_period / NS_PER_MS);
    }
}

#[test]
fn quota_retention_caps_rows_per_transaction_and_resumes_after_restart() {
    let conn = store();
    let walk = QuotaRetention::default();
    // Keep the first reading in the first batch and the last reading in the
    // next one. Restart with part of the hour committed but no durable cursor.
    for instant in 1..=MAX_ROWS + 10 {
        insert(&conn, "window_sample", instant, Some(PERIOD_ONE));
    }
    let now_ns = RETENTION_NS + HOUR_NS + NS_PER_MS;
    let tx = conn.unchecked_transaction().unwrap();
    walk.batch_in_tx(&tx, now_ns / NS_PER_MS).unwrap();
    tx.commit().unwrap();
    assert_eq!(
        readings(&conn, "window_sample"),
        std::iter::once(1)
            .chain(MAX_ROWS + 1..=MAX_ROWS + 10)
            .collect::<Vec<_>>()
    );

    let mut walk = QuotaRetention::default();
    tick(&conn, &mut walk, now_ns);
    assert_eq!(readings(&conn, "window_sample"), vec![1, MAX_ROWS + 10]);
    // A finished hour is not visited again, even after a restart.
    insert(&conn, "window_sample", 2, Some(PERIOD_ONE));
    tick(&conn, &mut QuotaRetention::default(), now_ns);
    assert_eq!(readings(&conn, "window_sample"), vec![1, 2, MAX_ROWS + 10]);
}

#[test]
fn quota_retention_tick_cost_does_not_grow_with_thinned_history() {
    use crate::store::VmCounter;

    fn measure(hours: i64) -> (u64, u64) {
        let conn = store();
        let mut walk = QuotaRetention::default();
        for kind in [SampleKind::Account, SampleKind::Credential] {
            let (table, identity) = kind.table_and_identity();
            conn.execute(
                &format!("WITH RECURSIVE past(hour) AS (
                               SELECT 1 UNION ALL SELECT hour+1 FROM past WHERE hour<?1)
                           INSERT INTO {table} (provider,{identity},pool_key,fetched_at_instant,used_percent,resets_at)
                           SELECT 'claude','shared-ref','primary',-hour*?2,42,
                                  strftime('%Y-%m-%dT%H:%M:%SZ','2020-01-01','-'||hour||' hours')
                           FROM past"),
                params![hours, HOUR_NS],
            ).unwrap();
            conn.execute(
                "INSERT INTO quota_retention_cursor VALUES (?1,'claude','shared-ref','primary',0)",
                [kind.credential()],
            )
            .unwrap();
            // Only hour zero will cross the line; leave the newer hour alone.
            for instant in [1, 2, HOUR_NS, HOUR_NS + 1] {
                insert(&conn, table, instant, None);
            }
        }
        // A second account stream forces the walk to seek past the long stream
        // instead of ending at the last key of the table.
        conn.execute("INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent)
                      VALUES ('claude','shared-ref','secondary',?1,42)", [HOUR_NS]).unwrap();

        let now_ns = RETENTION_NS + HOUR_NS + NS_PER_MS;
        let changes_before = conn.total_changes();
        let counter = VmCounter::start(&conn);
        tick(&conn, &mut walk, now_ns);
        let crossing = counter.steps();
        assert_eq!(
            conn.total_changes() - changes_before,
            4,
            "two deletions and two cursor commits"
        );
        for (table, extra) in [("window_sample", 1), ("credential_window_sample", 0)] {
            let remaining = readings(&conn, table);
            assert_eq!(i64::try_from(remaining.len()).unwrap(), hours + 3 + extra);
            assert!(!remaining.contains(&1));
            assert!(remaining.ends_with(&[HOUR_NS, HOUR_NS + 1]));
        }
        let changes_before = conn.total_changes();
        let counter = VmCounter::start(&conn);
        tick(&conn, &mut walk, now_ns);
        let idle = counter.steps();
        assert_eq!(conn.total_changes(), changes_before);
        eprintln!("quota retention: {hours} prior hours per stream; {crossing} SQLite steps crossing, {idle} idle");
        (crossing, idle)
    }

    let small = measure(24);
    let large = measure(12_000);
    assert!(
        large.0 <= small.0 + 32,
        "crossing costs: {small:?}, {large:?}"
    );
    assert!(large.1 <= small.1 + 32, "idle costs: {small:?}, {large:?}");
}
