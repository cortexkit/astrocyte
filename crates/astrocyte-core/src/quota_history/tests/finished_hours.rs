use super::*;
use crate::store::VmCounter;
use rusqlite::StatementStatus::VmStep;

fn step(conn: &Connection, upkeep: &mut QuotaHourMaintenance, now_ms: i64) -> bool {
    upkeep
        .step(now_ms + hours::SETTLE_MS, |upkeep, hour| {
            let tx = conn.unchecked_transaction()?;
            let batch = upkeep.batch(&tx, hour)?;
            tx.commit()?;
            Ok::<_, rusqlite::Error>(batch)
        })
        .unwrap()
}

fn build(conn: &Connection, now_ms: i64) -> QuotaHourMaintenance {
    let mut upkeep = QuotaHourMaintenance::default();
    for _ in 0..100 {
        if !step(conn, &mut upkeep, now_ms) {
            return upkeep;
        }
    }
    panic!("quota upkeep did not catch up");
}

fn hours(conn: &Connection, credential: bool, identity: &str) -> Vec<i64> {
    conn.prepare("SELECT hour FROM quota_hour WHERE credential=?1 AND identity=?2 ORDER BY hour")
        .unwrap()
        .query_map(params![credential, identity], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn replies(conn: &Connection, request: &QuotaHistoryRequest) -> (String, String) {
    (
        serde_json::to_string(&quota_history(conn, request).unwrap()).unwrap(),
        serde_json::to_string(&quota_part(conn, request).unwrap()).unwrap(),
    )
}

fn assert_raw(conn: &Connection, request: &QuotaHistoryRequest) {
    let with_hours = replies(conn, request);
    let tx = conn.unchecked_transaction().unwrap();
    tx.execute("DELETE FROM quota_hour", []).unwrap();
    assert_eq!(with_hours, replies(&tx, request), "{request:?}");
    tx.rollback().unwrap();
}

#[test]
fn quota_finished_hours_preserve_complete_replies_in_shuffled_history() {
    const KEY_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const KEY_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    for mut rng in [73_u64, 11743] {
        let conn = conn();
        let mut readings: Vec<_> = (-3..=4)
            .flat_map(|hour| (0..5_i32).map(move |n| (hour, n)))
            .collect();
        readings.sort_by_cached_key(|_| {
            rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            rng
        });
        for (hour, n) in readings {
            let at = hour * HOUR_MS + i64::from(n);
            let reset = match (hour, n) {
                (..=-2, _) | (_, 3) => PERIOD_ONE,
                (_, 1) => Some("2026-11-01T10:01:00Z"),
                (_, 4) => None,
                (-1..=0, _) => PERIOD_TWO,
                _ => PERIOD_THREE,
            };
            let percent = f64::from(n + 11);
            sample(
                &conn,
                false,
                "workspace",
                at,
                percent,
                Some(percent + 100.125),
                reset,
            );
            sample(&conn, false, "steady", at, percent, None, reset);
            conn.execute(
                "INSERT INTO credential_window_sample(provider,credential_ref,pool_key,fetched_at_instant,
                   used_percent,window_minutes,resets_at,same_key)
                 VALUES ('claude','key','primary',?1,?2,?3,?4,?5)",
                params![at * NANOS_PER_MS, percent, 300 + n, reset,
                        if hour == 1 || n == 3 { KEY_B } else { KEY_A }],
            ).unwrap();
        }
        // The builder must skip an already interrupted account while leaving
        // both forms visible in the reply.
        person_sample(&conn, "ann", HOUR_MS / 2, 45.0, PERIOD_THREE);
        build(&conn, 4 * HOUR_MS);
        assert!(hours(&conn, false, "workspace").is_empty());
        for (credential, identity) in [(true, "key"), (false, "steady")] {
            assert_eq!(hours(&conn, credential, identity), [-3, -2, -1, 0, 1, 2, 3]);
        }
        for (from, to, grain) in [
            (-4 * HOUR_MS + 1, 4 * HOUR_MS + 1, "hour"),
            (-HOUR_MS, HOUR_MS, "hour"),
            (HOUR_MS + 1, 2 * HOUR_MS, "hour"),
            (2 * HOUR_MS, 4 * HOUR_MS, "hour"),
            (-DAY_MS, DAY_MS, "day"),
            (0, DAY_MS, "day"),
        ] {
            let mut query = request(from, to, grain);
            assert_raw(&conn, &query);
            query.quota_providers = Some(vec!["claude".into()]);
            assert_raw(&conn, &query);
        }
    }
}

#[test]
fn quota_finished_hours_fall_back_immediately_after_late_readings_and_thinning() {
    let conn = conn();
    for credential in [false, true] {
        for (at, used, reset) in [
            (-2, 10.0, PERIOD_ONE),
            (0, 2.0, PERIOD_TWO),
            (1, 3.0, PERIOD_TWO),
            (2, 4.0, PERIOD_TWO),
            (HOUR_MS, 7.0, PERIOD_THREE),
        ] {
            sample(&conn, credential, "workspace", at, used, None, reset);
        }
    }
    let query = request(-HOUR_MS, 2 * HOUR_MS, "hour");
    build(&conn, 2 * HOUR_MS);
    let late = f64::from_bits(10.0_f64.to_bits() + 1);
    for credential in [false, true] {
        assert_eq!(hours(&conn, credential, "workspace"), [-1, 0, 1]);
        sample(&conn, credential, "workspace", -1, late, None, PERIOD_ONE);
        assert_eq!(hours(&conn, credential, "workspace"), [0, 1]);
    }
    assert_raw(&conn, &query);
    let history = quota_history(&conn, &query).unwrap();
    assert!(history
        .windows
        .iter()
        .all(|w| w.resets[0].from_percent.to_bits() == late.to_bits()));

    let now = 30 * DAY_MS + 4 * HOUR_MS;
    let stop = std::sync::atomic::AtomicBool::new(false);
    crate::quota_retention::QuotaRetention::default()
        .tick(now, &stop, |upkeep, now| {
            let tx = conn.unchecked_transaction()?;
            let batch = upkeep.batch_in_tx(&tx, now)?;
            tx.commit()?;
            Ok::<_, rusqlite::Error>(batch)
        })
        .unwrap();
    assert_raw(&conn, &query);
    for credential in [false, true] {
        assert_eq!(hours(&conn, credential, "workspace"), [1]);
    }
    let history = quota_history(&conn, &query).unwrap();
    assert!(history.windows.iter().all(|w| w.buckets[1].samples == 2));
    build(&conn, now);
    for credential in [false, true] {
        assert_eq!(hours(&conn, credential, "workspace"), [1]);
    }

    // A person reading arrives after the account's hour has been built.
    // It interrupts the account's stretch without touching its later raw row.
    person_sample(&conn, "ann", HOUR_MS / 2, 35.0, PERIOD_THREE);
    assert_raw(&conn, &query);
    let history = quota_history(&conn, &query).unwrap();
    assert_eq!(history.windows[0].resets.len(), 1);
}

/// The late reading repeats the percentage, so only the reset time tells that the
/// next hour's stored readings belong to the allowance before it.
#[test]
fn quota_finished_hours_notice_a_late_reset_time_without_a_new_percentage() {
    let conn = conn();
    sample(&conn, false, "workspace", -2, 10.0, None, PERIOD_ONE);
    sample(&conn, false, "workspace", 1, 50.0, None, PERIOD_ONE);
    build(&conn, HOUR_MS);
    let query = request(-HOUR_MS, HOUR_MS, "hour");
    let buckets = || {
        quota_history(&conn, &query).unwrap().windows[0]
            .buckets
            .len()
    };
    assert_eq!(buckets(), 2);
    sample(&conn, false, "workspace", -1, 10.0, None, PERIOD_TWO);
    assert_eq!(hours(&conn, false, "workspace"), [0]);
    assert_eq!(buckets(), 1);
    assert_raw(&conn, &query);
}

#[test]
fn quota_finished_month_does_not_step_the_raw_bucket_scan_and_idles_without_sql() {
    let conn = conn();
    let month = 30 * DAY_MS;
    for (kind, identity) in [
        (SeriesKind::Account, "workspace"),
        (SeriesKind::Credential, "key"),
    ] {
        let (table, field) = kind.table_and_identity();
        conn.execute(
            &format!(
                "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i+1 < ?1)
             INSERT INTO {table}(provider,{field},pool_key,fetched_at_instant,used_percent)
             SELECT 'claude',?2,'primary',i*?3,17 FROM n"
            ),
            params![30 * 24 * 24, identity, hours::HOUR_NS / 24],
        )
        .unwrap();
    }
    let query = request(0, month, "day");
    let raw = VmCounter::start(&conn);
    let expected = replies(&conn, &query);
    let raw_steps = raw.steps();
    for kind in [SeriesKind::Account, SeriesKind::Credential] {
        assert!(
            conn.prepare_cached(&samples_sql(kind, "resets_at"))
                .unwrap()
                .reset_status(VmStep)
                > 0
        );
    }
    let upkeep_counter = VmCounter::start(&conn);
    let mut upkeep = build(&conn, month);
    let upkeep_steps = upkeep_counter.steps();
    assert_eq!(hours(&conn, false, "workspace").len(), 720);
    assert_eq!(hours(&conn, true, "key").len(), 720);
    let cached = VmCounter::start(&conn);
    assert_eq!(replies(&conn, &query), expected);
    let cached_steps = cached.steps();
    eprintln!(
        "month, history plus fleet part: SQLite VM steps {raw_steps} raw -> {cached_steps} cached"
    );
    eprintln!("month, building 1,440 series-hours: {upkeep_steps} SQLite VM steps");
    for kind in [SeriesKind::Account, SeriesKind::Credential] {
        let steps = conn
            .prepare_cached(&samples_sql(kind, "resets_at"))
            .unwrap()
            .get_status(VmStep);
        assert_eq!(steps, 0, "raw bucket scan must not run for {kind:?}");
    }
    assert!(cached_steps * 3 < raw_steps);

    // The following hour is still running. Once it finishes, upkeep wakes and
    // stores it without revisiting the previous month.
    sample(&conn, false, "workspace", month, 22.0, None, None);
    let before = conn.total_changes();
    let idle = VmCounter::start(&conn);
    assert!(!step(&conn, &mut upkeep, month + HOUR_MS - 1));
    assert_eq!(idle.steps(), 0);
    assert_eq!(conn.total_changes(), before);
    for _ in 0..5 {
        if !step(&conn, &mut upkeep, month + HOUR_MS) {
            break;
        }
    }
    assert_eq!(hours(&conn, false, "workspace").last(), Some(&720));
    assert_eq!(hours(&conn, true, "key").last(), Some(&719));
}

#[test]
fn quota_finished_hours_skip_dense_hours_without_skipping_the_next_hour() {
    let conn = conn();
    conn.execute(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 4097)
         INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent)
         SELECT 'claude','workspace','primary',i,19 FROM n",
        [],
    )
    .unwrap();
    sample(&conn, false, "workspace", -1, 10.0, None, None);
    sample(&conn, false, "workspace", HOUR_MS, 11.0, None, None);
    build(&conn, 2 * HOUR_MS);
    assert_eq!(hours(&conn, false, "workspace"), [-1, 1]);
    let query = request(-HOUR_MS, 2 * HOUR_MS, "hour");
    assert_raw(&conn, &query);
    assert_eq!(
        quota_history(&conn, &query).unwrap().windows[0].buckets[1].samples,
        4097
    );
}
