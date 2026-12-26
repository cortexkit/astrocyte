use super::*;

fn read_correlated(
    conn: &Connection,
    request: &QuotaHistoryRequest,
    with_data_through: bool,
) -> Result<HistoryRead, HistoryError> {
    read_history_with(
        conn,
        request,
        with_data_through,
        |conn, series, bounds, grain_ms| {
            read_window_with(
                conn,
                series,
                bounds,
                grain_ms,
                &reset_lookup_sql(series.kind()),
                |row, _| row.get(3),
            )
        },
    )
}

#[test]
fn quota_reset_scan_matches_correlated_lookup_for_complete_history() {
    let conn = conn();
    for (credential, person, offset, old, new, jitter) in [
        (
            false,
            None,
            0,
            PERIOD_ONE,
            PERIOD_TWO,
            Some("2026-11-01T05:02:00Z"),
        ),
        (
            true,
            None,
            0,
            PERIOD_TWO,
            PERIOD_THREE,
            Some("2026-11-01T10:02:00Z"),
        ),
        (
            false,
            Some("ann"),
            HOUR_MS,
            PERIOD_ONE,
            PERIOD_TWO,
            Some("2026-11-01T05:02:00Z"),
        ),
        (
            false,
            Some("bob"),
            HOUR_MS,
            PERIOD_TWO,
            PERIOD_THREE,
            Some("2026-11-01T10:02:00Z"),
        ),
    ] {
        for (at, used, reset) in [
            (-2, 87.0, old),
            (-1, 89.0, old),
            (0, 3.0, new),
            (1, 4.0, new),
            (2, 5.0, jitter),
            (3, 6.0, jitter),
            (4, 7.0, Some("not a timestamp")),
            (5, 8.0, Some("not a timestamp")),
            (6, 9.0, None),
            (7, 10.0, None),
            (8, 11.0, new),
            (9, 96.0, old),
            (10, 97.0, old),
        ] {
            if let Some(person) = person {
                person_sample(&conn, person, at + offset, used, reset);
            } else {
                sample(
                    &conn,
                    credential,
                    "workspace",
                    at,
                    used,
                    Some(used + 100.0),
                    reset,
                );
            }
        }
    }
    // The blob has the same bytes as the preceding stale text reset, but the
    // view evaluates it with a different SQLite storage class.
    conn.execute(
        "INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,resets_at)
         VALUES ('claude','workspace','primary',?1,18,CAST(?3 AS BLOB)),
                ('claude','workspace','primary',?2,19,CAST(X'80' AS TEXT))",
        params![11 * NANOS_PER_MS, 12 * NANOS_PER_MS, PERIOD_ONE],
    )
    .unwrap();
    // The whole workspace and Ann's individual series each resume after an
    // interruption with a different period. Ann's last reading is stale.
    sample(
        &conn,
        false,
        "workspace",
        2 * HOUR_MS,
        20.0,
        None,
        PERIOD_ONE,
    );
    sample(
        &conn,
        false,
        "workspace",
        2 * HOUR_MS + 1,
        21.0,
        None,
        PERIOD_ONE,
    );
    person_sample(&conn, "ann", 3 * HOUR_MS, 1.0, PERIOD_THREE);
    person_sample(&conn, "ann", 3 * HOUR_MS + 1, 2.0, PERIOD_THREE);
    person_sample(&conn, "ann", 3 * HOUR_MS + 2, 95.0, PERIOD_TWO);

    for (from, to, grain) in [
        (-HOUR_MS, 4 * HOUR_MS, "hour"),
        (0, HOUR_MS, "hour"),
        (HOUR_MS, 2 * HOUR_MS, "hour"),
        (2 * HOUR_MS, 3 * HOUR_MS, "hour"),
        (3 * HOUR_MS, 4 * HOUR_MS, "hour"),
        (0, DAY_MS, "day"),
        (5 * HOUR_MS, 6 * HOUR_MS, "hour"),
    ] {
        let request = request(from, to, grain);
        for with_data_through in [false, true] {
            assert_eq!(
                read_history(&conn, &request, with_data_through).unwrap(),
                read_correlated(&conn, &request, with_data_through).unwrap(),
                "{request:?}, with_data_through={with_data_through}"
            );
        }
    }
}

#[test]
fn quota_reset_scan_bounds_normalization_for_repeated_values() {
    const SAMPLES: i64 = 1024;
    for raw in [PERIOD_TWO, Some("not a timestamp"), None] {
        let conn = conn();
        for at in 0..SAMPLES {
            sample(&conn, false, "account", at, 12.0, None, raw);
        }
        let (history, steps) = crate::multiplier::vm_steps(&conn, || {
            quota_history(&conn, &request(0, HOUR_MS, "hour")).unwrap()
        });
        assert_eq!(
            history.windows[0].buckets[0].samples,
            u64::try_from(SAMPLES).unwrap()
        );
        // Allow the indexed scan of every row plus fixed query work, not a
        // point lookup and timestamp normalization for each repeated value.
        assert!(steps < 32_000, "{raw:?}: {steps} SQLite VM steps");
    }
}

#[test]
#[ignore = "manual quota history timing run; no wall-clock assertions"]
fn quota_reset_scan_timing() {
    use std::{hint::black_box, time::Instant};

    const DAYS: i64 = 30;
    const INTERVAL_MS: i64 = 5 * 60_000;
    const PER_PERIOD: i64 = 60;
    const PER_SERIES: i64 = DAYS * DAY_MS / INTERVAL_MS;
    let start = chrono::DateTime::parse_from_rfc3339("2026-11-01T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    let conn = conn();
    let tx = conn.unchecked_transaction().unwrap();
    for index in 0..PER_SERIES {
        let at = start + index * INTERVAL_MS;
        let reset_ms = start + (index / PER_PERIOD + 1) * PER_PERIOD * INTERVAL_MS;
        let reset = chrono::DateTime::from_timestamp_millis(reset_ms)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let used = f64::from(u32::try_from(index % PER_PERIOD).unwrap());
        sample(&tx, false, "account", at, used, None, Some(&reset));
        sample(&tx, true, "token", at, used, None, Some(&reset));
        person_sample(&tx, "ann", at, used, Some(&reset));
    }
    tx.commit().unwrap();

    let request = request(start, start + DAYS * DAY_MS, "hour");
    let before = || read_correlated(&conn, &request, true).unwrap();
    let after = || read_history(&conn, &request, true).unwrap();
    let (expected, before_steps) = crate::multiplier::vm_steps(&conn, before);
    let (actual, after_steps) = crate::multiplier::vm_steps(&conn, after);
    assert_eq!(actual, expected);
    assert_eq!(actual.windows.len(), 3);
    assert_eq!(
        actual
            .windows
            .iter()
            .flat_map(|(window, _)| &window.buckets)
            .map(|bucket| bucket.samples)
            .sum::<u64>(),
        u64::try_from(3 * PER_SERIES).unwrap()
    );

    let time = |read: &dyn Fn() -> HistoryRead| {
        let start = Instant::now();
        let output = black_box(read());
        let elapsed = start.elapsed();
        assert_eq!(output, expected);
        elapsed
    };
    let mut before_times = Vec::new();
    let mut after_times = Vec::new();
    for trial in 0..9 {
        if trial % 2 == 0 {
            before_times.push(time(&before));
            after_times.push(time(&after));
        } else {
            after_times.push(time(&after));
            before_times.push(time(&before));
        }
    }
    before_times.sort_unstable();
    after_times.sort_unstable();
    eprintln!(
        "{} samples, median of 9 reads: before {:?} ({before_steps} SQLite VM steps), after {:?} ({after_steps} SQLite VM steps)",
        3 * PER_SERIES, before_times[4], after_times[4]
    );
}
