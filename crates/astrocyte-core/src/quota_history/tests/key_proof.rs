use super::*;

const OLD: &str = "3b80e5a1f6974c2d8e0a5d61c7f4b392";
const KEY: &str = "9f2c41d07be85a36c1d4e0f7382b6a95";

fn key_sample(conn: &Connection, at_ms: i64, same_key: Option<&str>, reset: Option<&str>) {
    conn.execute(
        "INSERT INTO credential_window_sample
         (provider,credential_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,same_key)
         VALUES ('claude','local-key','primary',?1,10,300,?2,?3)",
        params![at_ms * NANOS_PER_MS, reset, same_key],
    ).unwrap();
}

#[test]
fn quota_history_key_proof_cannot_be_filled_from_a_later_reading() {
    for first in [
        None,
        Some(&KEY[..31]),
        Some("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"),
    ] {
        let conn = conn();
        key_sample(&conn, 0, first, PERIOD_ONE);
        key_sample(&conn, 1, Some(KEY), PERIOD_ONE);
        let part = quota_part(&conn, &request(0, HOUR_MS, "hour")).unwrap();
        assert_eq!(part.windows.len(), 1);
        assert_eq!(part.windows[0].same_key, None);
        assert_eq!(part.windows[0].window.buckets[0].samples, 2);
    }
}

#[test]
fn quota_history_key_proof_requires_every_accepted_sample_in_the_widened_range() {
    for interrupted_by in [None, Some(OLD), Some("not hex")] {
        let conn = conn();
        key_sample(&conn, -1, Some(OLD), PERIOD_ONE);
        key_sample(&conn, 0, Some(KEY), PERIOD_TWO);
        key_sample(&conn, 1, interrupted_by, PERIOD_TWO);
        key_sample(&conn, 2, Some(KEY), PERIOD_TWO);
        key_sample(&conn, HOUR_MS, Some(KEY), PERIOD_TWO);
        // The rejected cached reading does not count against the second hour.
        key_sample(&conn, HOUR_MS + 1, Some(OLD), PERIOD_ONE);
        key_sample(&conn, HOUR_MS + 2, Some(KEY), PERIOD_TWO);

        for (request, buckets, expected) in [
            (request(2, 3, "hour"), vec![3], None),
            (request(2, HOUR_MS + 1, "hour"), vec![3, 2], None),
            (
                request(HOUR_MS + 1, HOUR_MS + 3, "hour"),
                vec![2],
                Some(KEY),
            ),
        ] {
            let part = quota_part(&conn, &request).unwrap();
            assert_eq!(part.windows.len(), 1);
            let window = &part.windows[0];
            assert_eq!(
                window.same_key.as_deref(),
                expected,
                "{interrupted_by:?}: {request:?}"
            );
            assert_eq!(window.window.credential.as_deref(), Some("local-key"));
            assert_eq!(
                window
                    .window
                    .buckets
                    .iter()
                    .map(|b| b.samples)
                    .collect::<Vec<_>>(),
                buckets
            );
            let share = serde_json::to_value(window).unwrap();
            assert_eq!(share.get("same_key").map(|v| v.as_str().unwrap()), expected);
            let public = serde_json::to_value(quota_history(&conn, &request).unwrap()).unwrap();
            assert!(public["windows"][0].get("same_key").is_none());
        }
    }
}

#[test]
fn quota_history_key_proof_does_not_rescan_history_outside_the_range() {
    let measure = |extra| {
        let conn = conn();
        for offset in 0..extra {
            key_sample(&conn, -DAY_MS + offset, None, PERIOD_ONE);
            key_sample(&conn, DAY_MS + offset, Some(OLD), PERIOD_THREE);
        }
        key_sample(&conn, -1, None, PERIOD_ONE);
        key_sample(&conn, DAY_MS + 10_000, Some(OLD), PERIOD_THREE);
        key_sample(&conn, 0, Some(KEY), PERIOD_TWO);
        key_sample(&conn, 1, Some(KEY), PERIOD_TWO);
        crate::multiplier::vm_steps(&conn, || {
            let part = quota_part(&conn, &request(0, HOUR_MS, "hour")).unwrap();
            assert_eq!(part.windows.len(), 1);
            assert_eq!(part.windows[0].same_key.as_deref(), Some(KEY));
            assert_eq!(part.windows[0].window.buckets[0].samples, 2);
        })
        .1
    };
    let (small, large) = (measure(100), measure(10_000));
    assert!(
        large <= small + 100,
        "100 to 10,000 old and future readings: {small} -> {large} VM instructions"
    );
}

/// Two computers have the same key, and one of them had another key for a while in
/// the same hour. Thinning that hour must not make its readings look like one key.
#[test]
fn quota_history_key_proof_survives_thinning() {
    use std::sync::atomic::AtomicBool;

    let (a, b) = (conn(), conn());
    for (at, key) in [(0, KEY), (1, OLD), (2, KEY), (3, KEY)] {
        key_sample(&a, at, Some(key), PERIOD_ONE);
    }
    key_sample(&b, 4, Some(KEY), PERIOD_ONE);
    let request = request(0, HOUR_MS, "hour");
    let samples = |conn: &Connection| {
        quota_part(conn, &request).unwrap().windows[0]
            .window
            .buckets[0]
            .samples
    };
    let computers = || {
        let parts = [("a", &a), ("b", &b)].map(|(name, conn)| {
            let part = quota_part(conn, &request).unwrap();
            (name, part)
        });
        crate::fleet_quota::merge(parts)
            .windows
            .iter()
            .map(|window| window.computer.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        (samples(&a), computers()),
        (4, vec!["a".into(), "b".into()])
    );
    crate::quota_retention::QuotaRetention::default()
        .tick(32 * DAY_MS, &AtomicBool::new(false), |walk, now| {
            let tx = a.unchecked_transaction()?;
            let batch = walk.batch_in_tx(&tx, now)?;
            tx.commit()?;
            Ok::<_, rusqlite::Error>(batch)
        })
        .unwrap();
    assert_eq!(
        (samples(&a), computers()),
        (3, vec!["a".into(), "b".into()])
    );
}
