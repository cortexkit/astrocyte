use super::*;
use crate::test_support::conn;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use serde_json::json;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

const NOW: i64 = 2 * evidence::EVIDENCE_WINDOW_MS;

fn request(limit: u32, filtered: bool) -> FeedReadRequest {
    FeedReadRequest {
        after: None,
        limit: Some(limit),
        harness: filtered.then(|| "pi".into()),
        session: filtered.then(|| "chosen".into()),
        origin: Origin::CortexKit,
    }
}

fn busy_feed() -> Connection {
    let conn = conn();
    conn.execute(
        "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<8000),
         steps AS (SELECT printf('step:%d',n) AS ref,
                   CASE WHEN n%2=0 THEN 'pi' ELSE 'opencode' END AS harness,
                   CASE WHEN n%3=0 THEN 'other' ELSE 'chosen' END AS session FROM seq)
         INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
         SELECT harness,ref,'runner',session,?1,json_object('harness',harness,'step_ref',ref,
            'session',session,'source','runner','occurred_at_ms',?1,'provider','anthropic',
            'model','synthetic','input',10,'output',3,'cache_read',100,'prompt',110,
            'prompt_dropped',json('false'),'verdict','rewrite') FROM steps",
        [NOW],
    )
    .unwrap();
    conn.execute_batch(
        "INSERT INTO step_digest VALUES (1,'tools-digest'),(2,'system-digest');
         UPDATE step_evidence SET runner='synthetic-runner',
              facts_json='{\"account_ref\":\"synthetic\",\"cache_ttl_ms\":300000,\"view_version\":1}',
              tools_key=1,system_key=2;
         INSERT INTO step_cause(harness,step_ref,cause) SELECT harness,step_ref,'unexplained' FROM step_feed;",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO step_cause(harness,step_ref,cause) SELECT harness,step_ref,?1 FROM step_feed",
        [Cause::CacheExpired.as_str()],
    )
    .unwrap();
    conn
}

#[test]
fn expired_feed_reads_do_not_walk_the_backlog() {
    let conn = busy_feed();
    let at = NOW + FEED_WINDOW_MS + 1;
    let floor = at - FEED_WINDOW_MS;
    let tx = conn.unchecked_transaction().unwrap();
    let through = encode_cursor(through(&tx).unwrap());
    let summary = || {
        startup::read(
            &tx,
            at,
            serde_json::from_value(json!({"sessions":[]})).unwrap(),
        )
        .unwrap()
    };
    let changes = |after: &str| {
        changes::read_with_clock(
            &tx,
            at,
            serde_json::from_value(json!({"view":"changes","after":after})).unwrap(),
        )
    };
    let counter = crate::store::VmCounter::start(&tx);
    let empty_summary = summary();
    let (empty_changes, empty_clock) = changes(&through).unwrap();
    let empty_page = read(&tx, at, request(10, false)).unwrap();
    let work = counter.steps();
    assert_eq!(
        json!(empty_summary),
        json!({"as_of_ms":at,"through":through,"sessions":[]})
    );
    assert_eq!(
        json!(empty_changes),
        json!({"as_of_ms":at,"through":through,"next":null,"rows":[],"refresh":[]})
    );
    assert_eq!(json!(empty_clock), json!({"as_of_ms":at}));
    assert_eq!(
        json!(empty_page),
        json!({"through":through,"next":null,"rows":[]})
    );
    let Err(FeedError::Refused(error)) = changes("c7999") else {
        panic!("the cursor before the expired prefix must be refused");
    };
    assert_eq!(error.code, "cursor_expired");
    assert_eq!(error.detail, Some(json!({"through":through})));

    tx.execute(
        "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
         SELECT harness,'at-floor',source,session,?1,json_set(row_json,'$.step_ref','at-floor',
             '$.occurred_at_ms',?2) FROM step_feed WHERE feed_cursor=1",
        params![floor, NOW - 1],
    )
    .unwrap();
    assert_eq!(
        json!(summary()),
        json!({"as_of_ms":at,"through":"c8001","sessions":[],
        "newest_ms":NOW - 1,"newest_valid_until_ms":at + 1})
    );
    let page = read(&tx, at, request(10, false)).unwrap();
    let expected = legacy_page_at(&tx, at, &request(10, false)).unwrap();
    assert_eq!(json!(&page), json!(expected));
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0]["cursor"], "c8001");
    let (changes, clock) = changes(&through).unwrap();
    assert_eq!(
        json!(clock),
        json!({"as_of_ms":at,"newest_ms":NOW - 1,"newest_valid_until_ms":at + 1})
    );
    assert_eq!(
        json!(changes),
        json!({"through":"c8001","next":null,"as_of_ms":at,"refresh":[],"rows":[{
            "harness":"opencode","session":"chosen","step_ref":"at-floor","source":"runner",
            "occurred_at_ms":NOW - 1,"order":8001,"prompt":110,"cache_read":100,"verdict":"rewrite",
            "committed_at_ms":floor,"provider":"anthropic","model":"synthetic"
        }]})
    );
    assert!(
        work < 1_000,
        "expired feed reads used {work} SQLite VM steps"
    );
}

#[test]
fn expired_feed_cursor_keeps_pruned_mark_and_exclusive_end() {
    let conn = conn();
    for (cursor, step) in [(9, "old"), (i64::MAX, "end")] {
        conn.execute(
            "INSERT INTO step_feed(feed_cursor,harness,step_ref,source,session,committed_at_ms,row_json)
             VALUES (?1,'pi',?2,'runner','chat',0,'{}')",
            params![cursor, step],
        )
        .unwrap();
    }
    for (pruned, expected) in [(7, 9), (12, 12)] {
        conn.execute("UPDATE step_feed_state SET pruned_through=?1", [pruned])
            .unwrap();
        let legacy: i64 = conn
            .query_row(EXPIRED_THROUGH_SQL, [1], |row| row.get(0))
            .unwrap();
        assert_eq!(legacy, expected);
        assert_eq!(expired_through(&conn, 1).unwrap(), legacy);
    }
}

#[test]
fn step_feed_read_evidence_statement_work_does_not_grow_per_row() {
    let mut conn = busy_feed();
    // The authorizer runs at prepare time. With no statement cache, repeated
    // prepare_cached calls are counted too, not just each distinct SQL string.
    conn.set_prepared_statement_cache_capacity(0);
    let reads = Arc::new([const { AtomicUsize::new(0) }; 3]);
    let counts = Arc::clone(&reads);
    conn.authorizer(Some(move |context: AuthContext<'_>| {
        if let AuthAction::Read { table_name, .. } = context.action {
            let index = match table_name {
                "step_evidence" => Some(0),
                "step_digest" => Some(1),
                "step_cause" => Some(2),
                _ => None,
            };
            if let Some(index) = index {
                counts[index].fetch_add(1, Ordering::Relaxed);
            }
        }
        Authorization::Allow
    }))
    .unwrap();
    for filtered in [false, true] {
        let accesses = |limit| {
            let page = read(&conn, NOW, request(limit, filtered)).unwrap();
            assert_eq!(page.rows.len(), usize::try_from(limit).unwrap());
            assert!(page.next.is_some());
            std::array::from_fn::<_, 3, _>(|index| reads[index].swap(0, Ordering::Relaxed))
        };
        let one = accesses(1);
        assert!(one.iter().all(|count| *count > 0), "{one:?}");
        assert_eq!(accesses(1_000), one, "filtered={filtered}");
    }
}

// The previous read path, for valid requests: select and trim the page, then
// look up evidence and cause separately for each returned identity.
fn legacy_page(conn: &Connection, request: &FeedReadRequest) -> rusqlite::Result<FeedPage> {
    legacy_page_at(conn, NOW, request)
}

fn legacy_page_at(
    conn: &Connection,
    now: i64,
    request: &FeedReadRequest,
) -> rusqlite::Result<FeedPage> {
    macro_rules! legacy_sql {
        ($filter:literal) => {
            concat!(
                "SELECT f.feed_cursor,f.row_json FROM step_feed f
                 WHERE f.feed_cursor>?1 AND f.feed_cursor<=?2 AND +f.committed_at_ms>=?4 ",
                $filter,
                " AND NOT EXISTS (SELECT 1 FROM step_feed n WHERE n.harness=f.harness
                     AND n.step_ref=f.step_ref AND n.feed_cursor>f.feed_cursor AND n.feed_cursor<=?2)
                 ORDER BY f.feed_cursor LIMIT ?3"
            )
        };
    }
    let through = through(conn)?;
    let window_start = now - FEED_WINDOW_MS;
    let expired = conn.query_row(EXPIRED_THROUGH_SQL, [window_start], |row| row.get(0))?;
    let after = request
        .after
        .as_deref()
        .map_or(expired, |c| decode_cursor(c).unwrap());
    let limit = request.limit.unwrap();
    let fetch = i64::from(limit) + 1;
    let decode = |row: &rusqlite::Row<'_>| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?));
    let mut selected = if let (Some(harness), Some(session)) = (&request.harness, &request.session)
    {
        conn.prepare_cached(legacy_sql!("AND f.harness=?5 AND f.session=?6"))?
            .query_map(
                params![after, through, fetch, window_start, harness, session],
                decode,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?
    } else {
        conn.prepare_cached(legacy_sql!(""))?
            .query_map(params![after, through, fetch, window_start], decode)?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    let limit = usize::try_from(limit).unwrap();
    let more = selected.len() > limit;
    selected.truncate(limit);
    let next = if more {
        selected.last().map(|(cursor, _)| encode_cursor(*cursor))
    } else {
        None
    };
    let mut recorded = step_turn::FileLookup::new(conn);
    let rows = selected
        .into_iter()
        .map(|(cursor, body)| {
            let mut row = decode_read_row(cursor, &body)?;
            apply_read_file_fields(&mut recorded, &mut row)?;
            evidence::hydrate(conn, &mut row, now)?;
            row.remove("cause");
            if let Some(cause) = evidence::cause(
                conn,
                row["harness"].as_str().unwrap(),
                row["step_ref"].as_str().unwrap(),
            )? {
                row.insert("cause".into(), Value::from(cause.as_str()));
            }
            Ok(Value::Object(row))
        })
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(FeedPage {
        rows,
        next,
        through: encode_cursor(through),
    })
}

fn add_row(conn: &Connection, harness: &str, session: &str, id: &str, source: FeedSource, at: i64) {
    let body = json!({
        "harness": harness, "session": session, "step_ref": id, "source": source.wire_name(),
        "occurred_at_ms": at, "run_id": "embedded-run", "service_tier_applied": "priority",
        "service_tier_served": "priority", "cause": "unexplained", "account_ref": "embedded-account"
    });
    insert_body(conn, at, harness, id, &body, &body.to_string()).unwrap();
}

#[test]
fn step_feed_read_evidence_matches_legacy_reply_bytes() {
    use crate::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};

    let conn = conn();
    let expired = NOW - FEED_WINDOW_MS - 1;
    for (harness, session, id, source, at) in [
        (
            "pi",
            "chosen",
            "expired-prefix",
            FeedSource::Runner,
            expired,
        ),
        ("pi", "chosen", "replaced", FeedSource::Runner, NOW),
        ("pi", "chosen", "shared", FeedSource::Runner, NOW),
        ("opencode", "other", "shared", FeedSource::Runner, NOW),
        ("pi", "chosen", "expired-gap", FeedSource::Runner, expired),
        ("pi", "chosen", "replaced", FeedSource::File, NOW),
        ("pi", "other", "unmatched", FeedSource::Runner, NOW),
    ] {
        add_row(&conn, harness, session, id, source, at);
    }

    let tx = conn.unchecked_transaction().unwrap();
    let mut event: EventRecordRequest = serde_json::from_value(json!({
        "producer": "pi", "producer_ref": "replaced", "session": "chosen",
        "occurred_at_ms": NOW, "run_ref": "ledger-run", "charge_basis": "unknown"
    }))
    .unwrap();
    event.runner = Some("thalamus".into());
    record_event_in_tx(&tx, &event, NOW, DeliveryPath::Read).unwrap();
    tx.commit().unwrap();

    let cutoff = NOW - evidence::EVIDENCE_WINDOW_MS;
    for (harness, id, at, account) in [
        ("pi", "shared", cutoff, "at-cutoff"),
        ("opencode", "shared", cutoff - 1, "expired"),
        ("pi", "replaced", NOW, "kept-after-replacement"),
    ] {
        evidence::save(
            &conn,
            at,
            harness,
            id,
            "runner",
            &Evidence {
                account_ref: Some(account.into()),
                tools_digest: Some("tools".into()),
                system_digest: Some("system".into()),
                ..Evidence::default()
            },
        )
        .unwrap();
        // Updating an existing placeholder preserves its original recorded time.
        conn.execute(
            "UPDATE step_evidence SET recorded_at_ms=?3 WHERE harness=?1 AND step_ref=?2",
            params![harness, id, at],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO step_cause(harness,step_ref,cause) VALUES
            ('pi','shared',?1),('pi','shared',NULL),
            ('opencode','shared','unexplained'),('opencode','shared',?1)",
        [Cause::CacheExpired.as_str()],
    )
    .unwrap();

    for (filtered, expected_cursors) in [
        (false, &["c3", "c4", "c6", "c7"][..]),
        (true, &["c3", "c6"][..]),
    ] {
        for limit in [1, 2, 10] {
            let mut request = request(limit, filtered);
            let mut cursors = Vec::new();
            loop {
                let expected = legacy_page(&conn, &request).unwrap();
                let actual = read(&conn, NOW, request.clone()).unwrap();
                assert_eq!(
                    serde_json::to_string(&actual).unwrap(),
                    serde_json::to_string(&expected).unwrap()
                );
                assert_eq!(actual.through, "c7");
                for row in &actual.rows {
                    let cursor = row["cursor"].as_str().unwrap();
                    cursors.push(cursor.to_owned());
                    match cursor {
                        "c3" => {
                            assert_eq!(row["account_ref"], "at-cutoff");
                            assert_eq!(row["tools_digest"], "tools");
                            assert_eq!(row["system_digest"], "system");
                            assert_eq!(row["run_id"], "embedded-run");
                            assert_eq!(row["service_tier_served"], "priority");
                            assert!(row.get("cause").is_none());
                        }
                        "c4" => {
                            assert_eq!(row["account_ref"], "embedded-account");
                            assert!(row.get("tools_digest").is_none());
                            assert_eq!(row["cause"], Cause::CacheExpired.as_str());
                        }
                        "c6" => {
                            assert_eq!(row["run_id"], "ledger-run");
                            assert_eq!(row["account_ref"], "kept-after-replacement");
                            assert!(row.get("service_tier_applied").is_none());
                            assert!(row.get("service_tier_served").is_none());
                        }
                        "c7" => assert!(row.get("cause").is_none()),
                        _ => panic!("unexpected row: {row}"),
                    }
                }
                request.after = actual.next;
                if request.after.is_none() {
                    break;
                }
            }
            assert_eq!(cursors, expected_cursors);
        }
    }
}

#[test]
fn step_feed_read_rejects_bad_visible_rows_but_not_bad_lookahead() {
    for bad_body in [false, true] {
        let conn = conn();
        add_row(&conn, "pi", "chosen", "good", FeedSource::Runner, NOW);
        if bad_body {
            // SQLite can index a JSONB value, but the read must reject a BLOB
            // where the feed stores a JSON string.
            conn.execute(
                "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                 VALUES ('pi','bad','runner','chosen',?1,
                        jsonb_object('harness','pi','step_ref','bad','source','runner','session','chosen'))",
                [NOW],
            ).unwrap();
        } else {
            add_row(&conn, "pi", "chosen", "bad", FeedSource::Runner, NOW);
            conn.execute(
                "UPDATE step_evidence SET facts_json='[]' WHERE step_ref='bad'",
                [],
            )
            .unwrap();
        }
        for filtered in [false, true] {
            let mut request = request(1, filtered);
            let page = read(&conn, NOW, request.clone()).unwrap();
            assert_eq!(page.rows.len(), 1);
            assert_eq!(page.rows[0]["step_ref"], "good");
            assert_eq!(page.through, "c2");
            assert_eq!(page.next.as_deref(), Some("c1"));
            request.after = page.next;
            let error = read(&conn, NOW, request).unwrap_err();
            if bad_body {
                assert!(
                    matches!(
                        error,
                        FeedError::Store(rusqlite::Error::InvalidColumnType(
                            1,
                            _,
                            rusqlite::types::Type::Blob
                        ))
                    ),
                    "{error:?}"
                );
            } else {
                assert!(
                    matches!(
                        error,
                        FeedError::Store(rusqlite::Error::ToSqlConversionFailure(_))
                    ),
                    "{error:?}"
                );
            }
        }
    }
}

fn insert_bad_body_after_good_row(conn: &Connection, body: Value) {
    add_row(conn, "pi", "chosen", "good", FeedSource::Runner, NOW);
    conn.execute(
        "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
         VALUES ('pi','stored','runner','chosen',?1,?2)",
        params![NOW, body.to_string()],
    )
    .unwrap();
}

fn assert_rejects_bad_body_when_visible(conn: &Connection, message: &str) {
    for filtered in [false, true] {
        let mut request = request(1, filtered);
        let page = read(conn, NOW, request.clone()).unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0]["step_ref"], "good");
        assert_eq!(page.next.as_deref(), Some("c1"));
        request.after = page.next;
        let error = read(conn, NOW, request).unwrap_err();
        let FeedError::Store(rusqlite::Error::FromSqlConversionFailure(1, _, body_error)) = error
        else {
            panic!("expected a row body error, got {error:?}");
        };
        assert_eq!(body_error.to_string(), message);
    }
}

#[test]
fn step_feed_read_rejects_invalid_body_identity_before_attaching_evidence() {
    for (harness, step_ref) in [("opencode", "stored"), ("pi", "different")] {
        let conn = conn();
        insert_bad_body_after_good_row(
            &conn,
            json!({
                "harness": harness, "step_ref": step_ref, "session": "chosen", "source": "runner",
                "occurred_at_ms": NOW, "provider": "anthropic", "model": "synthetic",
                "input": 10, "output": 3, "prompt": 10, "verdict": "cold_start"
            }),
        );
        for (harness, step_ref, account) in [
            ("pi", "stored", "stored-account"),
            (harness, step_ref, "body-account"),
        ] {
            evidence::save(
                &conn,
                NOW,
                harness,
                step_ref,
                "runner",
                &Evidence {
                    account_ref: Some(account.into()),
                    ..Evidence::default()
                },
            )
            .unwrap();
        }
        assert_rejects_bad_body_when_visible(
            &conn,
            "feed row identity does not match its stored keys",
        );
    }
}

#[test]
fn step_feed_read_rejects_invalid_body_without_source() {
    let conn = conn();
    insert_bad_body_after_good_row(
        &conn,
        json!({"harness": "pi", "step_ref": "stored", "session": "chosen", "occurred_at_ms": NOW}),
    );
    assert_rejects_bad_body_when_visible(&conn, "feed row has no string source");
}

#[test]
fn step_feed_read_joins_evidence_after_bounded_page() {
    let conn = conn();
    for (sql, values) in [
        (READ_SQL, params![0, 100, 3, 0, 0, false]),
        (UNMANAGED_READ_SQL, params![0, 100, 3, 0, 0]),
        (
            FILTERED_READ_SQL,
            params![0, 100, 3, 0, 0, false, "pi", "chosen"],
        ),
    ] {
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(values, |row| {
                Ok((row.get::<_, i64>(1)?, row.get::<_, String>(3)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        if sql == UNMANAGED_READ_SQL {
            assert!(
                plan.iter().any(|(_, detail)| detail
                    .contains("SEARCH u USING INTEGER PRIMARY KEY (rowid>? AND rowid<?)")),
                "{plan:?}"
            );
            assert!(
                plan.iter()
                    .any(|(_, detail)| detail
                        .contains("SEARCH f USING INTEGER PRIMARY KEY (rowid=?)")),
                "{plan:?}"
            );
        }
        for expected in [
            "MATERIALIZE page",
            "SCAN page",
            "SEARCH e USING INDEX sqlite_autoindex_step_evidence_1",
            "SEARCH t USING INTEGER PRIMARY KEY",
            "SEARCH s USING INTEGER PRIMARY KEY",
            "SEARCH step_cause USING INDEX step_cause_identity",
        ] {
            assert!(
                plan.iter().any(|(_, detail)| detail.contains(expected)),
                "missing {expected}: {plan:?}"
            );
        }
        for (parent, detail) in &plan {
            if detail.contains("SCAN ") {
                assert_eq!(detail, "SCAN page", "{plan:?}");
            }
            if detail.contains("USE TEMP B-TREE") {
                assert_eq!(*parent, 0, "only the bounded outer page may sort: {plan:?}");
            }
        }
    }
}

#[test]
#[ignore = "synthetic timing probe; run with --ignored --nocapture"]
fn step_feed_read_busy_page_timings() {
    use std::{hint::black_box, time::Instant};

    let conn = busy_feed();
    for filtered in [false, true] {
        let request = request(1_000, filtered);
        let before = || legacy_page(&conn, &request).unwrap();
        let after = || read(&conn, NOW, request.clone()).unwrap();
        let expected = before();
        assert_eq!(expected.rows.len(), 1_000);
        assert_eq!(
            serde_json::to_vec(&after()).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
        let time_run = |run: &dyn Fn() -> FeedPage| {
            let start = Instant::now();
            black_box(run());
            start.elapsed()
        };
        for _ in 0..10 {
            time_run(&before);
            time_run(&after);
        }
        let mut old = Vec::new();
        let mut joined = Vec::new();
        for i in 0..100 {
            if i % 2 == 0 {
                old.push(time_run(&before));
                joined.push(time_run(&after));
            } else {
                joined.push(time_run(&after));
                old.push(time_run(&before));
            }
        }
        old.sort_unstable();
        joined.sort_unstable();
        println!("filtered={filtered}, 100 timed 1000-step pages per path: old median {:?}, joined median {:?}; old p95 {:?}, joined p95 {:?}",
            old[50], joined[50], old[94], joined[94]);
    }
}
