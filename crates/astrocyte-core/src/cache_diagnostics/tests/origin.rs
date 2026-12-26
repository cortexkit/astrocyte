use super::*;

fn outside(mut step: Step) -> Step {
    step.runner = None;
    step
}

#[test]
fn mixed_origin_feed_uses_the_same_cache_baseline_as_history() {
    use crate::step_feed::{append_changes, read, FeedReadRequest};
    let mut conn = conn();
    let at = 100_000;
    let harness = "opencode";
    let session = "mixed";
    let small = counts(Some(100), Some(0), None);
    let big = counts(Some(100), Some(50_000), None);
    for next in [
        step(harness, session, 1, Some(at), small),
        outside(step(harness, session, 2, Some(at + 1), big)),
        step(harness, session, 3, Some(at + 2), small),
        outside(step(harness, session, 4, Some(at + 3), small)),
        step(harness, session, 5, Some(at + 4), big),
    ] {
        record(&mut conn, &[next]);
        append_changes(&conn, at + 10, &[]).unwrap();
        for origin in [StepOrigin::Cortexkit, StepOrigin::Unmanaged] {
            let q = StepsQuery {
                origin,
                ..query(harness, session, 10, None)
            };
            let steps = steps_from_store(&conn, &q).unwrap().steps;
            let feed = read(
                &conn,
                at + 10,
                FeedReadRequest {
                    origin,
                    after: None,
                    limit: None,
                    harness: None,
                    session: None,
                },
            )
            .unwrap();
            assert_eq!(feed.rows.len(), steps.len());
            for step in steps {
                let item = feed
                    .rows
                    .iter()
                    .find(|r| r["step_ref"] == step.step_ref)
                    .unwrap();
                let expected = serde_json::to_value(step).unwrap();
                for key in ["verdict", "retention", "prompt_dropped"] {
                    assert_eq!(item[key], expected[key], "{origin:?}: {key}, {item}");
                }
            }
        }
    }
}

#[test]
fn origin_filters_the_chat_before_paging_and_summary() {
    for harness in ["opencode", "codex"] {
        let mut conn = conn();
        let primary = "shared";
        let low = counts(Some(100), Some(0), None);
        let high = counts(Some(100), Some(30_000), None);
        let fixture = |id, time, counts| step(harness, primary, id, time, counts);
        record(
            &mut conn,
            &[
                outside(fixture(1, Some(100), high)),
                Step {
                    project_root: Some("/managed"),
                    ..fixture(2, Some(110), low)
                },
                outside(Step {
                    project_root: Some("/outside"),
                    detail: StepDetail {
                        context_limit: Some(20_000),
                        ..Default::default()
                    },
                    ..fixture(3, Some(120), high)
                }),
                fixture(4, Some(130), low),
                outside(fixture(5, Some(140), low)),
                fixture(6, None, low),
                outside(fixture(7, None, low)),
                outside(fixture(8, None, low)),
                step(harness, "managed-only", 1, Some(125), low),
                outside(step(harness, "outside-only", 1, Some(145), high)),
            ],
        );
        let all = load_session(&conn, harness, primary, 10).unwrap();
        assert_eq!((all.rows.len(), all.undated, all.reads_cache), (5, 3, true));

        let page = |origin, session, limit, after_cursor, before_cursor| {
            steps_from_store(
                &conn,
                &StepsQuery {
                    origin,
                    before_cursor,
                    ..query(harness, session, limit, after_cursor)
                },
            )
        };
        let managed = StepOrigin::Cortexkit;
        let unmanaged = StepOrigin::Unmanaged;
        let m = page(managed, primary, 2, None, None).unwrap();
        let u = page(unmanaged, primary, 2, None, None).unwrap();
        let refs = |reply: &StepsReply| {
            reply
                .steps
                .iter()
                .map(|step| step.step_ref.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(refs(&m), ["shared:2", "shared:4"]);
        assert_eq!(refs(&u), ["shared:3", "shared:5"]);
        assert_eq!((m.earlier_steps, m.undated_steps), (false, 1));
        assert_eq!((u.earlier_steps, u.undated_steps), (true, 2));
        assert!(!m.steps[1].prompt_dropped, "the large baseline is outside");
        assert!(u.steps[1].prompt_dropped);
        if harness == "opencode" {
            assert_eq!(m.steps[0].verdict, Verdict::Unknown);
            assert_eq!(m.steps[1].verdict, Verdict::Unknown);
            assert_eq!(u.steps[1].verdict, Verdict::FullBust);
        }

        for (origin, window, other, first) in [
            (managed, &m, &u, "shared:2"),
            (unmanaged, &u, &m, "shared:3"),
        ] {
            let after = page(origin, primary, 2, Some(window.steps[0].cursor), None).unwrap();
            assert_eq!(after.steps, window.steps[1..]);
            assert_eq!(after.earlier_steps, window.earlier_steps);
            let before = page(origin, primary, 1, None, Some(window.steps[1].cursor)).unwrap();
            assert_eq!(refs(&before), [first]);
            assert!(matches!(
                page(origin, primary, 1, None, Some(other.steps[1].cursor)),
                Err(CacheError::Refused(CacheRefusal::InvalidRequest(_)))
            ));
        }
        assert!(page(managed, "outside-only", 10, None, None)
            .unwrap()
            .steps
            .is_empty());
        assert!(page(unmanaged, "managed-only", 10, None, None)
            .unwrap()
            .steps
            .is_empty());

        let sessions = |origin, limit, since_ms| {
            cache_sessions(
                &conn,
                CacheSessionsRequest {
                    origin,
                    limit: Some(limit),
                    since_ms: Some(since_ms),
                    harness: None,
                },
                150,
            )
            .unwrap()
            .sessions
        };
        let m = sessions(managed, 1, 100);
        let u = sessions(unmanaged, 2, 100);
        assert_eq!(
            (m[0].session.as_str(), m[0].last_activity_ms, m[0].steps),
            (primary, 130, 2)
        );
        assert_eq!(m[0].project_root.as_deref(), Some("/managed"));
        assert_eq!(m[0].context_limit, None);
        assert_eq!(m[0].busts, u64::from(harness == "codex"));
        assert_eq!(m[0].hit_ratio, Some(0.0));
        assert_eq!(u[0].session, "outside-only");
        assert_eq!(
            (u[1].session.as_str(), u[1].last_activity_ms, u[1].steps),
            (primary, 140, 3)
        );
        assert_eq!(u[1].project_root.as_deref(), Some("/outside"));
        assert_eq!(u[1].context_limit, Some(20_000));
        assert_eq!(u[1].busts, 1);
        assert!(sessions(managed, 10, 135).is_empty());
        assert_eq!(sessions(unmanaged, 10, 135)[1].steps, 1);
    }
}

#[test]
fn antigravity_is_never_an_outside_chat() {
    let mut conn = conn();
    record(
        &mut conn,
        &[step(
            ANTIGRAVITY,
            "payer",
            1,
            Some(100),
            counts(Some(10), Some(100), None),
        )],
    );
    let query = query(ANTIGRAVITY, "payer", 10, None);
    let managed = steps_from_store(&conn, &query).unwrap();
    assert_eq!(managed.steps.len(), 1);
    let mut query = StepsQuery {
        origin: StepOrigin::Unmanaged,
        ..query
    };
    assert!(steps_from_store(&conn, &query).unwrap().steps.is_empty());
    query.before_cursor = Some(managed.steps[0].cursor);
    assert!(matches!(
        steps_from_store(&conn, &query),
        Err(CacheError::Refused(CacheRefusal::InvalidRequest(_)))
    ));
    assert!(
        active_sessions_by_origin(&conn, 0, None, 10, StepOrigin::Unmanaged)
            .unwrap()
            .is_empty()
    );
}

/// A session can contain a long standalone history and later continue on
/// Model Runner. Looking for the first hosted OpenCode steps there must not
/// walk either of the other histories, even to prove that none exist yet.
#[test]
fn a_missing_origin_is_an_empty_range_not_a_walk_of_the_other_histories() {
    let costs = |length| {
        let mut conn = conn();
        conn.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
             INSERT INTO usage_event(event_id,producer,producer_ref,session,occurred_at_ms,recorded_at_ms,charge_basis,runner)
             SELECT 'noise'||i,CASE WHEN i%2=0 THEN 'broca' ELSE 'opencode' END,
                'noise'||i,'shared',i,1,'unknown',CASE WHEN i%2=0 THEN 'broca' END FROM n",
            [length],
        ).unwrap();
        conn.execute(
            "INSERT INTO measurement SELECT event_key,'cache_read','token','billed','noise',500,0
             FROM usage_event WHERE runner IS NULL",
            [],
        )
        .unwrap();
        let page = || query("opencode", "shared", 10, None);
        let (empty, missing) = vm_steps(&conn, || steps_from_store(&conn, &page()).unwrap());
        assert!(empty.steps.is_empty());
        assert!(!empty.earlier_steps);
        record(
            &mut conn,
            &[step(
                "opencode",
                "shared",
                1,
                Some(100_000),
                counts(Some(10), Some(0), None),
            )],
        );
        let (first, started) = vm_steps(&conn, || steps_from_store(&conn, &page()).unwrap());
        assert_eq!(first.steps.len(), 1);
        assert_eq!(first.steps[0].verdict, Verdict::Unknown);
        assert!(!first.earlier_steps);
        [missing, started]
    };
    let short = costs(200);
    let long = costs(12_000);
    assert!(short.into_iter().all(|n| n > 0));
    assert_eq!(short, long);
}

/// Old standalone calls and recent managed calls use one OpenCode chat id.
/// Once a page is in either part of the chat, requesting more pages must seek
/// to the cursor rather than revisiting the other part of the timeline.
#[test]
fn mixed_origin_pages_seek_to_their_own_history() {
    fn costs(noise: i64) -> [u64; 5] {
        let mut conn = conn();
        let shared = "shared";
        let high = counts(Some(10), Some(30_000), None);
        record(
            &mut conn,
            &[outside(step("opencode", shared, 1, Some(1), high))],
        );
        conn.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
             INSERT INTO usage_event(event_id,producer,producer_ref,session,occurred_at_ms,recorded_at_ms,charge_basis,runner)
             SELECT 'noise'||i,'opencode','noise'||i,
                CASE WHEN i%2=0 THEN 'shared' ELSE 'unrelated' END,
                CASE WHEN i%4<2 THEN i+1 ELSE 110000+i END, 1, 'unknown',
                CASE WHEN i%4>=2 THEN 'thalamus' END FROM n",
            [noise],
        ).unwrap();
        conn.execute(
            "INSERT INTO measurement
             SELECT event_key,'cache_read','token','billed','noise',500,0
             FROM usage_event WHERE runner='thalamus'",
            [],
        )
        .unwrap();
        let steps: Vec<_> = (0_u64..60)
            .flat_map(|i| {
                let at = 100_000 + i64::try_from(i).unwrap();
                [
                    outside(step(
                        "opencode",
                        shared,
                        i + 2,
                        Some(at),
                        counts(Some(10), Some(0), None),
                    )),
                    step("opencode", shared, i + 100, Some(at + 100_000), high),
                ]
            })
            .collect();
        record(&mut conn, &steps);
        for origin in [StepOrigin::Cortexkit, StepOrigin::Unmanaged] {
            let sql = origin_session_sql("opencode", origin).unwrap();
            let plan = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {}", sql.window))
                .unwrap()
                .query_map(params![shared, "opencode", 5, 200_030, i64::MAX], |row| {
                    row.get::<_, String>(3)
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert!(
                plan.iter()
                    .any(|line| line.starts_with("SEARCH e USING INDEX usage_event_session_time")),
                "{origin:?}: {plan:?}"
            );
        }
        let mut m = query("opencode", shared, 5, None);
        let mut u = StepsQuery {
            origin: StepOrigin::Unmanaged,
            ..m.clone()
        };
        let (_, newest_managed) = vm_steps(&conn, || steps_from_store(&conn, &m).unwrap());
        let first = steps_from_store(&conn, &query("opencode", shared, 30, None)).unwrap();
        m.before_cursor = Some(first.steps[0].cursor);
        let unmanaged = steps_from_store(
            &conn,
            &StepsQuery {
                limit: 30,
                ..u.clone()
            },
        )
        .unwrap();
        u.before_cursor = Some(unmanaged.steps[0].cursor);
        let page_cost = |q| {
            let (page, cost) = vm_steps(&conn, || steps_from_store(&conn, q).unwrap());
            assert_eq!(page.steps.len(), 5);
            assert!(page.earlier_steps);
            cost
        };
        let after = StepsQuery {
            after_cursor: Some(first.steps[0].cursor),
            before_cursor: None,
            ..m.clone()
        };
        let (summary, summary_cost) = vm_steps(&conn, || {
            cache_sessions(
                &conn,
                CacheSessionsRequest {
                    since_ms: Some(200_050),
                    harness: None,
                    origin: StepOrigin::Cortexkit,
                    limit: Some(1),
                },
                200_060,
            )
            .unwrap()
        });
        assert_eq!(summary.sessions[0].steps, 10);
        [
            newest_managed,
            page_cost(&m),
            page_cost(&u),
            page_cost(&after),
            summary_cost,
        ]
    }
    let short = costs(200);
    let long = costs(12_000);
    assert!(
        short.into_iter().all(|steps| steps > 0),
        "the bound must measure real work"
    );
    println!("SQLite VM steps [newest managed, earlier managed, earlier unmanaged, after managed, managed summary]: {short:?} / {long:?}");
    assert_eq!(
        short, long,
        "older opposite-origin and unrelated calls must cost nothing on these pages"
    );
}
