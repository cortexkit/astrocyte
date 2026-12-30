use super::*;

#[test]
fn cache_session_discovery_matches_ledger_replies_without_scanning_calls() {
    let mut conn = conn();
    let sample = counts(Some(10), Some(90), None);
    let mut steps = Vec::new();
    for harness in CACHE_HARNESSES.into_iter().filter(|h| *h != ANTIGRAVITY) {
        steps.extend([
            step(harness, "a", 1, Some(100), sample),
            step(harness, "z", 1, Some(100), sample),
            step(harness, "no-span", 1, None, sample),
            Step {
                runner: None,
                ..step(harness, "a", 2, Some(120), sample)
            },
            Step {
                runner: None,
                ..step(harness, "z", 2, Some(120), sample)
            },
        ]);
    }
    let mut outside_tail = side_call(OPENCODE, "a", 5, 800, sample);
    outside_tail.runner = None;
    steps.extend([
        side_call(OPENCODE, "a", 3, 900, sample),
        side_call(OPENCODE, "only-side", 4, 1_000, sample),
        step(OPENCODE, "too-old", 1, Some(99), sample),
        side_call(OPENCODE, "too-old", 6, 1_000, sample),
        outside_tail,
    ]);
    record(&mut conn, &steps);
    let discover = |conn: &Connection| {
        let counter = crate::store::VmCounter::start(conn);
        let chats = active_sessions(conn, 100, Some(OPENCODE), 2).unwrap();
        (chats, counter.steps())
    };
    let (control, control_work) = discover(&conn);
    let unrelated = (0..2_000)
        .map(|i| step("goose", "other", i, Some(110), sample))
        .collect::<Vec<_>>();
    record(&mut conn, &unrelated);
    let tx = conn.unchecked_transaction().unwrap();
    assert!(!tx
        .prepare("SELECT 1 FROM step_span WHERE session='no-span'")
        .unwrap()
        .exists([])
        .unwrap());
    for (origin, legacy) in [
        (Origin::CortexKit, CORTEXKIT_ACTIVE_SESSIONS_SQL),
        (Origin::Unmanaged, UNMANAGED_ACTIVE_SESSIONS_SQL),
    ] {
        for harness in [None, Some(OPENCODE)] {
            for limit in [1, 25] {
                let request = CacheSessionsRequest {
                    origin,
                    since_ms: Some(100),
                    harness: harness.map(str::to_owned),
                    limit: Some(limit),
                };
                let mut stmt = tx.prepare_cached(legacy).unwrap();
                let rows = stmt
                    .query_map(params![100, harness, limit], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    })
                    .unwrap();
                let expected = SessionsReply {
                    since_ms: 100,
                    sessions: rows
                        .map(|row| {
                            let (producer, session, at) = row.unwrap();
                            session_summary(
                                &tx,
                                origin_session_sql(&producer, origin).unwrap(),
                                producer,
                                session,
                                100,
                                at,
                            )
                            .unwrap()
                        })
                        .collect(),
                };
                assert_eq!(expected.sessions[0].session, "a");
                assert!(expected.sessions.iter().all(|chat| {
                    matches!(chat.session.as_str(), "a" | "z")
                        && chat.last_activity_ms
                            == if origin == Origin::CortexKit {
                                100
                            } else {
                                120
                            }
                }));
                let actual = cache_sessions(&tx, request, 1_000).unwrap();
                assert_eq!(
                    serde_json::to_value(actual).unwrap(),
                    serde_json::to_value(expected).unwrap()
                );
            }
        }
    }
    let (chats, work) = discover(&tx);
    assert_eq!(
        chats,
        [
            (OPENCODE.into(), "a".into(), 120),
            (OPENCODE.into(), "z".into(), 120)
        ]
    );
    assert_eq!(chats, control);
    assert!(
        work <= control_work + 100,
        "active session discovery took {work} SQLite VM steps with other calls, {control_work} without"
    );
}
