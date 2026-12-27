use super::*;
use crate::step_feed::{self as feed, FeedReadRequest};
use crate::store::{initialize_connection, migration_parts};
use crate::test_support::conn;
use serde_json::json;

const NOW: i64 = 2 * FEED_WINDOW_MS;

fn event(
    db: &Connection,
    session: &str,
    producer: &str,
    harness: &str,
    id: &str,
    at: Option<i64>,
    runner: Option<&str>,
) -> i64 {
    db.query_row(
        "INSERT INTO usage_event(event_id,producer,producer_ref,harness,session,occurred_at_ms,
                                 runner,recorded_at_ms,charge_basis)
         VALUES (?1||':'||?2,?1,?2,?3,?4,?5,?6,1,'unknown') RETURNING event_key",
        params![producer, id, harness, session, at, runner],
        |r| r.get(0),
    )
    .unwrap()
}

fn record(db: &Connection, producer: &str, id: &str, session: &str, at: i64, managed: bool) {
    event(
        db,
        session,
        producer,
        producer,
        id,
        Some(at),
        managed.then_some("thalamus"),
    );
}

fn payer(db: &Connection, session: &str, harness: &str, id: &str, at: i64, kind: &str) {
    event(
        db,
        session,
        cache::PAYER_PRODUCER,
        harness,
        id,
        Some(at),
        None,
    );
    db.execute(
        "INSERT OR IGNORE INTO thalamus_payer_session VALUES (?1,?2,NULL,1)",
        [harness, session],
    )
    .unwrap();
    db.execute(
        "INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,
                                          request_kind,recorded_at_ms,provider,model,auth_selection)
         VALUES (?1,?2,'i',?3,?4,?5,?2,'example-provider','example-model','login')",
        params![id, at, harness, session, kind],
    )
    .unwrap();
}

fn attempt(db: &Connection, event_key: i64, fact: &str, share: i64, id: Option<&str>) {
    db.execute(
        "INSERT INTO broca_attempt_detail(event_key,fact_id,share_index,attempt_id,step_id,
                attempt,outcome,content_received,response_bytes,recorded_at_ms,requested_service_tier)
         VALUES (?1,?2,?3,?4,1,1,'completed',1,0,1,'auto')",
        params![event_key, fact, share, id],
    )
    .unwrap();
}

fn live_row(db: &Connection, harness: &str, id: &str, session: &str, source: &str, commit: i64) {
    let body = json!({
        "harness":harness, "step_ref":id, "session":session, "source":source,
        "occurred_at_ms":1, "prompt":0
    });
    db.execute(
        "INSERT INTO step_feed(harness,step_ref,session,source,committed_at_ms,row_json)
         VALUES (?1,?2,?3,?4,?5,?6)",
        params![harness, id, session, source, commit, body.to_string()],
    )
    .unwrap();
}

fn snapshot(db: &Connection, session: &str, origin: Origin) -> Snapshot {
    let tx = db.unchecked_transaction().unwrap();
    let answer = read(
        &tx,
        NOW,
        &Request {
            session: session.into(),
            origin,
        },
    )
    .unwrap();
    tx.commit().unwrap();
    answer
}

fn history_pairs(db: &Connection, session: &str, origin: Origin) -> Vec<String> {
    let mut hosts: Vec<_> = cache::CACHE_HARNESSES
        .into_iter()
        .chain(cache::HISTORY_ONLY_HARNESSES)
        .filter(|host| {
            let pair = cache::steps_from_store(
                db,
                &cache::StepsQuery {
                    producer: (*host).into(),
                    session: session.into(),
                    origin,
                    limit: 1,
                    after_cursor: None,
                    before_cursor: None,
                },
            )
            .unwrap();
            !pair.steps.is_empty() || pair.undated_steps > 0
        })
        .map(str::to_owned)
        .collect();
    hosts.sort_unstable();
    hosts
}

fn live_pairs(db: &Connection, session: &str, origin: Origin) -> Vec<String> {
    let mut hosts: Vec<_> = cortexkit_usage_steps::FEED_HOSTS
        .iter()
        .copied()
        .chain(["broca", "thalamus", "thalamus-harness"])
        .filter(|host| {
            !feed::read(
                db,
                NOW,
                FeedReadRequest {
                    after: None,
                    limit: Some(1),
                    harness: Some((*host).into()),
                    session: Some(session.into()),
                    origin,
                },
            )
            .unwrap()
            .rows
            .is_empty()
        })
        .map(str::to_owned)
        .collect();
    hosts.sort_unstable();
    hosts
}

#[test]
fn step_hosts_match_both_pair_reads_in_a_mixed_session() {
    let db = conn();
    for (host, id, at, managed) in [
        ("opencode", "same-ref", 1, true), // No cache measurements or prompt.
        ("pi", "same-ref", 2, true),
        ("pi", "standalone", 1, false),
        ("pi", "standalone-later", 10, false),
        ("pi", "pi:operation:managed-later", 11, true),
        ("kimi", "kimi:operation:side-only", 24, true),
        ("claude-code", "session:advisor:side-only", 25, true),
        ("opencode", "compaction:unmanaged-only", 26, false),
        ("opencode-v2", "unused-name", 27, false),
    ] {
        record(&db, host, id, "chat", at, managed);
    }
    event(
        &db,
        "chat",
        "codex",
        "codex",
        "undated",
        None,
        Some("thalamus"),
    );
    event(&db, "chat", "gemini", "gemini", "undated-app", None, None);

    // Same ref on two hosts does not deduplicate across hosts. A non-chat
    // runner row can still be returned by the pair-specific feed read.
    live_row(&db, "opencode", "same-ref", "chat", "file", NOW);
    live_row(&db, "pi", "same-ref", "chat", "runner", NOW);
    live_row(&db, "broca", "keep-warm", "chat", "runner", NOW);
    live_row(&db, "thalamus", "announced", "chat", "runner", NOW);
    live_row(&db, "thalamus-harness", "announced", "chat", "runner", NOW);
    live_row(&db, "pi", "standalone", "chat", "file", NOW);

    live_row(&db, "kimi", "changed-chat", "chat", "runner", NOW);
    live_row(&db, "kimi", "changed-chat", "elsewhere", "runner", NOW);
    live_row(&db, "omp", "changed-origin", "chat", "runner", NOW);
    record(&db, "omp", "changed-origin", "chat", 1, false);
    live_row(&db, "omp", "changed-origin", "chat", "file", NOW);
    live_row(
        &db,
        "gemini",
        "expired",
        "chat",
        "runner",
        NOW - FEED_WINDOW_MS - 1,
    );
    live_row(
        &db,
        "antigravity",
        "cutoff",
        "elsewhere",
        "runner",
        NOW - FEED_WINDOW_MS,
    );

    for (session, origin, live, history) in [
        (
            "chat",
            Origin::CortexKit,
            &["broca", "opencode", "pi", "thalamus", "thalamus-harness"][..],
            &["codex", "opencode", "pi"][..],
        ),
        (
            "chat",
            Origin::Unmanaged,
            &["omp", "pi"][..],
            &["gemini", "omp", "pi"][..],
        ),
        (
            "elsewhere",
            Origin::CortexKit,
            &["antigravity", "kimi"][..],
            &[][..],
        ),
        ("elsewhere", Origin::Unmanaged, &[][..], &[][..]),
        ("quiet", Origin::CortexKit, &[][..], &[][..]),
    ] {
        let actual = snapshot(&db, session, origin);
        assert_eq!(actual.through, "c12");
        assert_eq!(actual.live, live, "{session} {origin:?}");
        assert_eq!(actual.history, history, "{session} {origin:?}");
        assert_eq!(actual.live, live_pairs(&db, session, origin));
        assert_eq!(actual.history, history_pairs(&db, session, origin));
    }
}

fn seed_special_history(db: &Connection) {
    record(db, "pi", "ordinary", "chat", 9, true);
    payer(db, "chat", "antigravity", "main", 10, "main");
    payer(db, "titles-only", "antigravity", "title", 11, "title");
    payer(db, "other-harness", "pi", "pi-payer", 12, "main");
    event(
        db,
        "no-payer",
        cache::PAYER_PRODUCER,
        "antigravity",
        "missing-payer",
        Some(13),
        None,
    );

    let b = |session, id, at| event(db, session, "broca", "broca", id, at, None);
    attempt(db, b("chat", "whole", Some(20)), "whole", 0, Some("whole"));
    attempt(db, b("no-attempt-id", "no-id", Some(21)), "no-id", 0, None);
    b("sums-only", "sum", Some(22));
    attempt(
        db,
        b("split-only", "split-0", Some(23)),
        "split",
        0,
        Some("split"),
    );
    attempt(
        db,
        b("split-only", "split-1", Some(24)),
        "split",
        1,
        Some("split"),
    );
    attempt(
        db,
        b("undated", "undated-whole", None),
        "undated-whole",
        0,
        Some("undated-whole"),
    );
}

fn all_spans(db: &Connection) -> Vec<(String, String, i64, i64, i64)> {
    db.prepare("SELECT session,producer,standalone,first_ms,last_ms FROM step_span ORDER BY 1,2,3")
        .unwrap()
        .query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn step_hosts_upgrade_keeps_both_batch_edges_and_skips_empty_key_ranges() {
    let mut db = Connection::open_in_memory().unwrap();
    initialize_connection(&db).unwrap();
    let (previous, migration) = migration_parts(119);
    for m in previous {
        db.execute_batch(m.statements).unwrap();
    }
    for (key, at) in [
        (7, 40),
        (7 + 131_071, 10),
        (7 + 131_072, 50),
        (i64::MAX, 20),
    ] {
        let session = if key == i64::MAX { "distant" } else { "chat" };
        let id = format!("attempt-{key}");
        db.execute(
            "INSERT INTO usage_event(event_key,event_id,producer,producer_ref,session,
                                     occurred_at_ms,recorded_at_ms,charge_basis)
             VALUES (?1,?2,'broca',?2,?3,?4,1,'unknown')",
            params![key, id, session, at],
        )
        .unwrap();
        attempt(&db, key, &id, 0, Some(&id));
    }
    // A loop walking empty batches up to i64::MAX must fail, not hang.
    db.progress_handler(1_000_000, Some(|| true)).unwrap();
    db.execute_batch(migration.statements).unwrap();
    db.progress_handler(0, None::<fn() -> bool>).unwrap();
    assert_eq!(
        all_spans(&db),
        [
            ("chat".into(), "broca".into(), 0, 10, 50),
            ("distant".into(), "broca".into(), 0, 20, 20),
        ]
    );
    let remaining: i64 = db.query_row(
        "SELECT count(*) FROM sqlite_temp_schema WHERE name IN ('attempt_batch','collect_attempt_batch')",
        [], |row| row.get(0),
    ).unwrap();
    assert_eq!(remaining, 0);
}

#[test]
fn step_hosts_upgrade_skips_unrelated_history() {
    fn work(summaries: i64) -> u64 {
        let db = Connection::open_in_memory().unwrap();
        initialize_connection(&db).unwrap();
        let (previous, migration) = migration_parts(119);
        for m in previous {
            db.execute_batch(m.statements).unwrap();
        }
        seed_special_history(&db);
        // A run summary is not a request, even when it names a chat.
        db.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
             INSERT INTO usage_event(event_id,producer,producer_ref,session,
                                     occurred_at_ms,recorded_at_ms,charge_basis)
             SELECT 'summary-'||i,'broca','summary-'||i,'no-requests',i,i,'unknown' FROM n",
            [summaries],
        )
        .unwrap();
        let count = crate::store::VmCounter::start(&db);
        db.execute_batch(migration.statements).unwrap();
        let steps = count.steps();
        assert_eq!(all_spans(&db).len(), 6);
        steps
    }
    let small = work(1);
    let large = work(2_000);
    assert!(small > 0 && large <= small + 100, "{small} vs {large}");
}

#[test]
fn step_hosts_upgrade_118_to_119_matches_a_new_store() {
    let upgraded = Connection::open_in_memory().unwrap();
    initialize_connection(&upgraded).unwrap();
    let (previous, migration) = migration_parts(119);
    assert_eq!(previous.last().unwrap().version, 118);
    for m in previous {
        upgraded.execute_batch(m.statements).unwrap();
    }
    seed_special_history(&upgraded);
    let old_span = ("chat".into(), "pi".into(), 0, 9, 9);
    assert_eq!(all_spans(&upgraded), std::slice::from_ref(&old_span));
    let original_pairs = history_pairs(&upgraded, "chat", Origin::CortexKit);
    assert_eq!(original_pairs, ["antigravity", "broca", "pi"]);
    upgraded.execute_batch(migration.statements).unwrap();

    let fresh = conn();
    seed_special_history(&fresh);
    assert_eq!(all_spans(&upgraded), all_spans(&fresh));
    assert_eq!(
        all_spans(&upgraded),
        [
            ("chat".into(), "broca".into(), 0, 20, 20),
            old_span.clone(),
            ("chat".into(), "thalamus-harness".into(), 0, 10, 10),
            ("no-payer".into(), "thalamus-harness".into(), 0, 13, 13),
            ("split-only".into(), "broca".into(), 0, 23, 24),
            ("titles-only".into(), "thalamus-harness".into(), 0, 11, 11),
        ]
    );
    for db in [&upgraded, &fresh] {
        assert_eq!(history_pairs(db, "chat", Origin::CortexKit), original_pairs);
        for (session, expected) in [
            ("chat", &["antigravity", "broca", "pi"][..]),
            ("titles-only", &[][..]),
            ("other-harness", &[][..]),
            ("no-payer", &[][..]),
            ("no-attempt-id", &[][..]),
            ("sums-only", &[][..]),
            ("split-only", &[][..]),
            ("undated", &["broca"][..]),
        ] {
            for origin in [Origin::CortexKit, Origin::Unmanaged] {
                let expected = if origin == Origin::CortexKit {
                    expected
                } else {
                    &[]
                };
                let found = snapshot(db, session, origin).history;
                assert_eq!(found, expected, "{session} {origin:?}");
                assert_eq!(found, history_pairs(db, session, origin));
            }
        }

        // Insert both before and after the original span, as well as inside
        // it. Model Runner cannot extend its span until its detail is written.
        for (id, at) in [("late", 50), ("early", 4), ("middle", 35)] {
            payer(db, "chat", "antigravity", id, at, "main");
            let key = event(db, "chat", "broca", "broca", id, Some(at), None);
            if id == "late" {
                assert_eq!(all_spans(db)[0].4, 20);
            }
            attempt(db, key, id, 0, Some(id));
        }
        let all = all_spans(db);
        assert_eq!(all[0], ("chat".into(), "broca".into(), 0, 4, 50));
        assert_eq!(all[1], old_span);
        assert_eq!(all[2], ("chat".into(), "thalamus-harness".into(), 0, 4, 50));
    }
    assert_eq!(all_spans(&upgraded), all_spans(&fresh));
}

#[test]
fn step_hosts_seek_only_the_session_and_start_with_its_latest_candidates() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    let mut db = conn();
    db.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<6000)
         INSERT INTO usage_event(event_id,producer,producer_ref,session,occurred_at_ms,runner,
                                 recorded_at_ms,charge_basis)
         SELECT 'unrelated:'||i,'pi','unrelated:'||i,'elsewhere',i,'thalamus',1,'unknown' FROM n
         UNION ALL
         SELECT 'selected:'||i,'pi','pi:operation:'||i,'chat',i,'thalamus',1,'unknown' FROM n;
         INSERT INTO step_feed(harness,step_ref,session,source,committed_at_ms,row_json)
         SELECT 'pi',producer_ref,session,'runner',172800000,'{\"occurred_at_ms\":1}'
         FROM usage_event WHERE session='elsewhere';",
    )
    .unwrap();
    record(&db, "pi", "newest", "chat", 6001, true);
    live_row(&db, "pi", "newest", "chat", "runner", NOW);

    let ticks = Arc::new(AtomicUsize::new(0));
    let callback = Arc::clone(&ticks);
    db.progress_handler(
        100,
        Some(move || {
            callback.fetch_add(1, Ordering::Relaxed);
            false
        }),
    )
    .unwrap();
    let found = snapshot(&db, "chat", Origin::CortexKit);
    db.progress_handler(0, None::<fn() -> bool>).unwrap();
    assert_eq!(found.live, ["pi"]);
    assert_eq!(found.history, ["pi"]);
    let ticks = ticks.load(Ordering::Relaxed);
    assert!(
        ticks < 20,
        "host probes took at least {} VM instructions",
        ticks * 100
    );
}
