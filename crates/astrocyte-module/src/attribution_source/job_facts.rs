use super::*;
use astrocyte_core::attribution::{JobKey, JobKind, MemberSubject, Resolver};

const MASON: &str = include_str!("../../test-vectors/attribution-facts-v2/mason-follow-up.json");
const LEGACY: &str =
    include_str!("../../test-vectors/attribution-facts-v2/mason-follow-up-legacy.json");

fn echo(cursor: &Value) -> Value {
    json!({"result":{"facts":[],"next":cursor,"through":cursor}})
}

fn row_counts(state: &SharedState) -> (i64, i64, String, bool) {
    state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT (SELECT count(*) FROM job_fact), (SELECT count(*) FROM attribution_fact),
                    cursor, EXISTS(SELECT 1 FROM job_fact_replay)
             FROM attribution_cursor WHERE publisher='prefrontal-core'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

#[test]
fn job_facts_reader_replays_all_frozen_opt_in_replies() {
    for (fixture, jobs, members, cursor) in [
        (MASON, 2, 3, "5"),
        (
            include_str!("../../test-vectors/attribution-facts-v2/athena-seat.json"),
            2,
            2,
            "4",
        ),
        (
            include_str!("../../test-vectors/attribution-facts-v2/sidekick-lanes.json"),
            2,
            5,
            "7",
        ),
        (
            include_str!("../../test-vectors/attribution-facts-v2/worker-retry.json"),
            4,
            4,
            "8",
        ),
    ] {
        let state = test_state();
        let mut peer = Peer::new(vec![
            serde_json::from_str(fixture).unwrap(),
            echo(&json!(cursor)),
        ]);
        run(&state, Publisher::Prefrontal, &mut peer);
        assert_eq!(
            peer.calls,
            [
                json!({"after":"0","limit":LIMIT,"job_facts":true}),
                json!({"after":cursor,"limit":LIMIT,"job_facts":true}),
            ]
        );
        assert_eq!(
            row_counts(&state),
            (jobs, members, json!(cursor).to_string(), true)
        );
    }
}

/// A quick session is a chat that isn't an Alfonso. Prefrontal's recorded
/// fact files it under its project with no Alfonso and no job, so project,
/// workspace and computer limits count its spend and per-Alfonso limits don't.
#[test]
fn quick_session_fact_files_under_its_project_with_no_alfonso_or_job() {
    let recorded: Value = serde_json::from_str(include_str!(
        "../../test-vectors/prefrontal-quick-session-attribution-v1/attribution.json"
    ))
    .unwrap();
    let state = test_state();
    let mut peer = Peer::new(vec![recorded["reply"].clone(), echo(&json!("1"))]);
    run(&state, Publisher::Prefrontal, &mut peer);
    let stored = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT subject_kind,subject_runner,subject_harness,subject_session,alfonso,
                        workload,task,project_id,(SELECT count(*) FROM job_fact)
                 FROM attribution_fact",
                [],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, Option<String>>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, String>(6)?,
                        r.get::<_, String>(7)?,
                        r.get::<_, i64>(8)?,
                    ))
                },
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(
        stored,
        (
            "session".into(),
            "broca".into(),
            "broca".into(),
            "quick-session-chat".into(),
            None,
            "session".into(),
            "prefrontal.session.chat".into(),
            "proj_example".into(),
            0,
        )
    );
}

#[test]
fn job_facts_reader_rewinds_legacy_cursor_once_and_resumes_after_partial_replay() {
    let state = test_state();
    let legacy: Value = serde_json::from_str(LEGACY).unwrap();
    let legacy_page: Page = serde_json::from_value(legacy["result"].clone()).unwrap();
    state
        .ordered_write(|tx| {
            // An earlier reader committed this page without requesting job facts.
            let changed =
                attribution::commit_page(tx, Publisher::Prefrontal, None, &legacy_page, 1)?;
            Ok(((), changed))
        })
        .unwrap();
    assert_eq!(row_counts(&state), (0, 3, "\"5\"".into(), false));

    let members = || {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare("SELECT body FROM attribution_fact ORDER BY fact_id")
                    .unwrap();
                let bodies = statement.query_map([], |r| r.get::<_, String>(0)).unwrap();
                Ok(bodies.collect::<rusqlite::Result<Vec<_>>>().unwrap())
            })
            .unwrap()
    };
    let original = members();
    let key = JobKey {
        job_kind: JobKind::Worker,
        id: "bg_mason_sample".into(),
    };
    state
        .with_conn(|conn| {
            let mut resolver = Resolver::default();
            let session = resolver
                .execution_member(
                    conn,
                    MemberSubject::Session {
                        runner: "broca",
                        name: "alfonso:bg_mason_sample",
                    },
                    100,
                )?
                .unwrap();
            assert_eq!(session.job.as_ref(), Some(&key));
            Ok(())
        })
        .unwrap();

    let opt_in: Value = serde_json::from_str(MASON).unwrap();
    let facts = opt_in["result"]["facts"].as_array().unwrap();
    let mut fail = Peer::new(vec![json!({"error":{"code":"warming"}})]);
    run(&state, Publisher::Prefrontal, &mut fail);
    assert_eq!(fail.calls[0]["after"], "0");
    assert_eq!(row_counts(&state), (0, 3, "\"5\"".into(), false));

    let mut first = Peer::new(vec![
        json!({"result":{"facts": &facts[..3],"next":"3","through":5}}),
    ]);
    first.replies.push_back(Err(()));
    run(&state, Publisher::Prefrontal, &mut first);
    assert_eq!(
        first.calls[0],
        json!({"after":"0","limit":LIMIT,"job_facts":true})
    );
    assert_eq!(row_counts(&state), (1, 3, "\"3\"".into(), true));

    let mut resumed = Peer::new(vec![
        json!({"result":{"facts": &facts[3..],"next":"5","through":5}}),
        echo(&json!("5")),
    ]);
    run(&state, Publisher::Prefrontal, &mut resumed);
    assert_eq!(resumed.calls[0]["after"], "3");
    assert_eq!(row_counts(&state), (2, 3, "\"5\"".into(), true));
    assert_eq!(
        members(),
        original,
        "replayed session and run facts stay immutable"
    );
    assert_eq!(set_aside_count(&state), 0);

    state
        .with_conn(|conn| {
            let mut resolver = Resolver::default();
            let head = resolver.execution_job(conn, &key, 100)?.unwrap();
            assert_eq!(head.started_at_ms, 100);
            assert_eq!(head.ended_at_ms, Some(120));
            assert_eq!(head.status.as_deref(), Some("succeeded"));
            let run = resolver
                .execution_member(conn, MemberSubject::Run("run_mason_follow_up"), 100)?
                .unwrap();
            assert_eq!(run.job, Some(key));
            assert_eq!(run.attribution.task.as_deref(), Some("prefrontal.mason"));
            Ok(())
        })
        .unwrap();
    let before = transaction_attempts_for_test();
    let mut caught_up = Peer::new(vec![echo(&json!("5"))]);
    run(&state, Publisher::Prefrontal, &mut caught_up);
    assert_eq!(caught_up.calls[0]["after"], "5");
    assert_eq!(transaction_attempts_for_test(), before);
}

#[tokio::test(start_paused = true)]
async fn job_facts_poll_catches_up_on_schedule_while_refresher_is_busy() {
    let state = test_state();
    let (release, blocked) = std::sync::mpsc::channel();
    let (in_refresher, entered) = tokio::sync::oneshot::channel();
    let refresher_state = state.clone();
    let refresher = std::thread::spawn(move || {
        let mut in_refresher = Some(in_refresher);
        drain_selected(
            &refresher_state,
            &AtomicBool::new(false),
            true,
            || 100,
            |publisher| {
                assert_ne!(
                    publisher,
                    Publisher::Prefrontal,
                    "the refresher must not also read prefrontal"
                );
                if publisher == Publisher::Basal {
                    in_refresher.take().unwrap().send(()).unwrap();
                    blocked.recv_timeout(Duration::from_secs(5)).unwrap();
                }
                Ok(true)
            },
        );
    });
    entered.await.unwrap();

    let worker_state = state.clone();
    let (reports, mut report) = tokio::sync::mpsc::unbounded_channel();
    let work = tokio::spawn(async move {
        let stop = AtomicBool::new(false);
        let mut nonempty: Value = serde_json::from_str(MASON).unwrap();
        nonempty["result"]["next"] = Value::Null;
        let mut first = Some(nonempty);
        let mut idle = Some(echo(&json!("0")));
        let state = &worker_state;
        let stop = &stop;
        let reports = &reports;
        poll_job_facts(state, stop, || {
            let reply = first
                .take()
                .or_else(|| idle.take())
                .unwrap_or_else(|| json!({"error":{"code":"warming"}}));
            async move {
                let mut peer = Peer::new(vec![reply]);
                let caught_up = drain_pages(state, Publisher::Prefrontal, 100, stop, &mut peer)
                    .await
                    .map_err(DrainError::Page)?;
                reports.send((Instant::now(), caught_up)).unwrap();
                Ok(caught_up)
            }
        })
        .await;
    });
    let next_report = async |report: &mut tokio::sync::mpsc::UnboundedReceiver<(Instant, bool)>| {
        tokio::time::timeout(JOB_FACT_POLL + Duration::from_secs(1), report.recv())
            .await
            .unwrap()
            .unwrap()
    };
    let (first, caught_up) = next_report(&mut report).await;
    assert!(caught_up, "a nonempty terminal page counts as current");
    assert!(state.job_facts_current());
    assert_eq!(row_counts(&state).0, 2);
    let (idle, caught_up) = next_report(&mut report).await;
    assert_eq!(idle, first + JOB_FACT_POLL);
    assert!(caught_up, "an empty caught-up read renews currency");
    assert!(!state
        .job_fact_currency()
        .is_current_at(idle + JOB_FACT_FRESHNESS));
    assert!(state
        .job_fact_currency()
        .is_current_at(first + JOB_FACT_FRESHNESS));

    let wake = state
        .event_wakes()
        .wake(crate::event_wakes::Source::Attribution(
            Publisher::Prefrontal.key(),
        ));
    let (woke_at, caught_up) = next_report(&mut report).await;
    assert_eq!(woke_at, idle);
    assert!(!caught_up);
    assert!(!wake.await.unwrap(), "a refused wake is not acknowledged");
    assert!(state.job_facts_current());
    assert!(!state
        .job_fact_currency()
        .is_current_at(idle + JOB_FACT_FRESHNESS));
    release.send(()).unwrap();
    refresher.join().unwrap();
    work.abort();
    assert!(work.await.unwrap_err().is_cancelled());
}
