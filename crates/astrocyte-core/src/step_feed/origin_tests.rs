use super::*;
use crate::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
use crate::store::{initialize_connection, MIGRATIONS};
use crate::test_support::conn;
use serde_json::json;

const NOW: i64 = 2 * FEED_WINDOW_MS;

fn event(
    producer: &str,
    step_ref: &str,
    session: &str,
    at: i64,
    runner: Option<&str>,
) -> EventRecordRequest {
    let mut event: EventRecordRequest = serde_json::from_value(json!({
        "producer": producer, "producer_ref": step_ref, "session": session,
        "occurred_at_ms": at, "charge_basis": "unknown",
        "run_ref": "not-an-origin-label",
        "measurements": [{"role":"input", "unit":"token", "kind":"billed",
            "source":"fixture", "quantity_units":10, "quantity_exponent":0}]
    }))
    .unwrap();
    event.runner = runner.map(Into::into);
    event
}

fn record(conn: &Connection, event: &EventRecordRequest) {
    let tx = conn.unchecked_transaction().unwrap();
    record_event_in_tx(&tx, event, NOW, DeliveryPath::Read).unwrap();
    tx.commit().unwrap();
}

fn add_row(
    conn: &Connection,
    harness: &str,
    step_ref: &str,
    session: &str,
    source: FeedSource,
    committed: i64,
) {
    let body = json!({
        "harness": harness, "step_ref": step_ref, "session": session,
        "source": source.wire_name(), "occurred_at_ms": NOW
    });
    insert_body(conn, committed, harness, step_ref, &body, &body.to_string()).unwrap();
}

fn outside_cursors(conn: &Connection) -> Vec<i64> {
    conn.prepare("SELECT feed_cursor FROM unmanaged_feed_step ORDER BY feed_cursor")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn step_feed_origin_request_defaults_only_when_omitted() {
    for (json, expected) in [
        (json!({}), Origin::CortexKit),
        (json!({"origin":"cortexkit"}), Origin::CortexKit),
        (json!({"origin":"unmanaged"}), Origin::Unmanaged),
    ] {
        assert_eq!(
            serde_json::from_value::<FeedReadRequest>(json)
                .unwrap()
                .origin,
            expected
        );
    }
    for invalid in [json!(null), json!(false), json!("outside")] {
        assert!(serde_json::from_value::<FeedReadRequest>(json!({"origin":invalid})).is_err());
    }
}

#[test]
fn step_feed_and_reports_agree_on_every_app_before_and_after_upgrade() {
    use crate::usage_origin::{classify, UNMANAGED_PRODUCERS};

    let c = Connection::open_in_memory().unwrap();
    initialize_connection(&c).unwrap();
    let (before, split) = crate::store::migration_parts(115);
    for migration in before {
        c.execute_batch(migration.statements).unwrap();
    }
    let mut expected = Vec::new();
    for phase in ["existing", "new"] {
        for producer in
            UNMANAGED_PRODUCERS
                .into_iter()
                .chain(["broca", "thalamus-harness", "magic-context"])
        {
            for runner in [None, Some("thalamus")] {
                let id = format!("{producer}:{phase}:{runner:?}");
                record(&c, &event(producer, &id, "one-chat", NOW, runner));
                add_row(&c, producer, &id, "one-chat", FeedSource::File, NOW);
                if classify(producer, runner) == Origin::Unmanaged {
                    expected.push(through(&c).unwrap());
                }
            }
        }
        if phase == "existing" {
            c.execute_batch(split.statements).unwrap();
        }
        assert_eq!(outside_cursors(&c), expected, "{phase}");
    }
}

#[test]
fn step_span_upgrade_and_late_events_match_the_same_origin_bounds() {
    let c = Connection::open_in_memory().unwrap();
    initialize_connection(&c).unwrap();
    let migration = MIGRATIONS
        .iter()
        .position(|m| m.statements.contains("CREATE TABLE step_span"))
        .unwrap();
    for m in &MIGRATIONS[..migration] {
        c.execute_batch(m.statements).unwrap();
    }
    // Both sides of the same session overlap, and insertion is out of order.
    let seed = |session: &str| {
        for &producer in crate::cache_diagnostics::CACHE_HARNESSES
            .iter()
            .filter(|&&name| name != "antigravity")
        {
            for (at, runner) in [
                (7, None),
                (6, Some("thalamus")),
                (3, None),
                (8, Some("thalamus")),
            ] {
                record(
                    &c,
                    &event(producer, &format!("{session}:{at}"), session, at, runner),
                );
            }
        }
    };
    seed("old");
    let active =
        |c: &Connection| crate::cache_diagnostics::active_sessions(c, 0, None, 100).unwrap();
    let before = active(&c);
    assert_eq!(
        before.len(),
        crate::cache_diagnostics::CACHE_HARNESSES.len() - 1
    );
    c.execute_batch(MIGRATIONS[migration].statements).unwrap();
    assert_eq!(active(&c), before);
    seed("new");
    let spans = |session: &str| {
        c.prepare("SELECT producer,standalone,first_ms,last_ms FROM step_span WHERE session=?1 ORDER BY 1,2")
            .unwrap().query_map([session], |r| Ok((r.get::<_, String>(0)?,r.get::<_,bool>(1)?,r.get::<_,i64>(2)?,r.get::<_,i64>(3)?)))
            .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap()
    };
    let old = spans("old");
    assert_eq!(old, spans("new"));
    assert_eq!(
        old.len(),
        (crate::cache_diagnostics::CACHE_HARNESSES.len() - 1) * 2
    );
    for (_, outside, first, last) in old {
        assert_eq!((first, last), if outside { (3, 7) } else { (6, 8) });
    }
    record(&c, &event("opencode", "late", "old", 1, Some("thalamus")));
    record(&c, &event("opencode", "latest", "old", 10, None));
    assert_eq!(
        spans("old")
            .into_iter()
            .filter(|r| r.0 == "opencode")
            .map(|r| (r.1, r.2, r.3))
            .collect::<Vec<_>>(),
        [(false, 1, 8), (true, 3, 10)]
    );
}

#[test]
fn step_feed_origin_migration_backfills_retained_rows_and_prunes_markers() {
    let conn = Connection::open_in_memory().unwrap();
    initialize_connection(&conn).unwrap();
    let (earlier, migration) = MIGRATIONS
        .iter()
        .find(|migration| {
            migration
                .statements
                .contains("CREATE TABLE unmanaged_feed_step")
        })
        .map(|migration| crate::store::migration_parts(migration.version))
        .unwrap();
    for migration in earlier {
        conn.execute_batch(migration.statements).unwrap();
    }

    for (producer, harness, id, recorded_session, at, runner, source) in [
        ("pi", "pi", "outside", "chosen", NOW, None, FeedSource::File),
        (
            "pi",
            "pi",
            "managed",
            "chosen",
            NOW,
            Some("thalamus"),
            FeedSource::File,
        ),
        (
            "pi",
            "pi",
            "another-session",
            "other",
            NOW,
            None,
            FeedSource::File,
        ),
        (
            "pi",
            "pi",
            "another-time",
            "chosen",
            NOW - 1,
            None,
            FeedSource::File,
        ),
        (
            "codex",
            "pi",
            "another-producer",
            "chosen",
            NOW,
            None,
            FeedSource::File,
        ),
        (
            "pi",
            "pi",
            "announcement",
            "chosen",
            NOW,
            None,
            FeedSource::Runner,
        ),
        (
            "thalamus-harness",
            "antigravity",
            "payer",
            "chosen",
            NOW,
            None,
            FeedSource::File,
        ),
        (
            "broca",
            "broca",
            "model-runner",
            "chosen",
            NOW,
            None,
            FeedSource::File,
        ),
        (
            "opencode-v2",
            "opencode-v2",
            "v2",
            "chosen",
            NOW,
            None,
            FeedSource::File,
        ),
    ] {
        record(&conn, &event(producer, id, recorded_session, at, runner));
        let committed = if id == "outside" {
            NOW - FEED_WINDOW_MS - 1
        } else {
            NOW
        };
        add_row(&conn, harness, id, "chosen", source, committed);
    }
    add_row(
        &conn,
        "pi",
        "missing-event",
        "chosen",
        FeedSource::File,
        NOW,
    );

    // Simulate a damaged retained row. The evidence trigger normally rejects
    // malformed JSON on insert, so reinstate it before running the migration.
    let evidence_trigger: String = conn
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name='step_feed_index_evidence'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    conn.execute_batch("DROP TRIGGER step_feed_index_evidence")
        .unwrap();
    record(&conn, &event("pi", "malformed", "chosen", NOW, None));
    conn.execute(
        "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
         VALUES ('pi','malformed','file','chosen',?1,'{')",
        [NOW],
    )
    .unwrap();
    conn.execute_batch(&evidence_trigger).unwrap();

    conn.execute_batch(migration.statements).unwrap();
    assert_eq!(outside_cursors(&conn), [1, 9]);

    let backfill = migration
        .statements
        .split_once("INSERT INTO unmanaged_feed_step")
        .unwrap()
        .1;
    let backfill = backfill.split_once(';').unwrap().0;
    let plan = conn
        .prepare(&format!(
            "EXPLAIN QUERY PLAN INSERT INTO unmanaged_feed_step{backfill}"
        ))
        .unwrap()
        .query_map([], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        plan.iter().any(|line| line.starts_with("SEARCH e ")
            && line
                .contains("USING INDEX usage_event_session_time (session=? AND occurred_at_ms=?)")),
        "{plan:?}"
    );

    assert!(conn
        .execute("UPDATE step_feed SET row_json='{}' WHERE feed_cursor=1", [])
        .is_err());
    assert!(conn
        .execute(
            "UPDATE usage_event SET runner='thalamus' WHERE producer='pi'",
            []
        )
        .is_err());
    assert!(!prune_expired(&conn, NOW).unwrap());
    assert_eq!(outside_cursors(&conn), [9]);
    assert_eq!(through(&conn).unwrap(), 11);
}

#[test]
fn step_feed_origin_filters_before_lookahead_and_after_supersession() {
    let conn = conn();
    add_row(&conn, "pi", "superseded", "chosen", FeedSource::Runner, NOW);
    for (id, session, runner) in [
        ("outside-first", "chosen", None),
        ("managed-first", "chosen", Some("thalamus")),
        ("superseded", "chosen", None),
        ("other-session", "other", None),
        ("managed-last", "chosen", Some("thalamus")),
        ("outside-last", "chosen", None),
    ] {
        record(&conn, &event("pi", id, session, NOW, runner));
        add_row(&conn, "pi", id, session, FeedSource::File, NOW);
    }
    assert_eq!(outside_cursors(&conn), [2, 4, 5, 7]);

    for filtered in [false, true] {
        for origin in [Origin::CortexKit, Origin::Unmanaged] {
            let expected: &[&str] = match (origin, filtered) {
                (Origin::CortexKit, _) => &["c3", "c6"],
                (Origin::Unmanaged, true) => &["c2", "c4", "c7"],
                (Origin::Unmanaged, false) => &["c2", "c4", "c5", "c7"],
            };
            let mut request = FeedReadRequest {
                after: None,
                limit: Some(1),
                harness: filtered.then(|| "pi".into()),
                session: filtered.then(|| "chosen".into()),
                origin,
            };
            for (index, cursor) in expected.iter().enumerate() {
                let page = read(&conn, NOW, request.clone()).unwrap();
                assert_eq!(page.through, "c7");
                assert_eq!(page.rows.len(), 1);
                assert_eq!(page.rows[0]["cursor"], *cursor);
                assert_eq!(page.rows[0]["source"], "file");
                assert!(page.rows[0].get("origin").is_none());
                assert_eq!(
                    page.next.as_deref(),
                    (index + 1 < expected.len()).then_some(*cursor)
                );
                request.after = page.next;
            }
        }
    }
}

#[test]
fn step_feed_origin_keeps_managed_and_unmanaged_recorded_corrections() {
    let conn = conn();
    for (id, runner, origin) in [
        ("managed", Some("thalamus"), Origin::CortexKit),
        ("outside", None, Origin::Unmanaged),
    ] {
        let mut call = event("pi", id, id, NOW, runner);
        record(&conn, &call);
        append_changes(&conn, NOW, &[]).unwrap();
        let before = through(&conn).unwrap();

        call.step_detail.finish = Some("tool-calls".into());
        record(&conn, &call);
        append_changes(&conn, NOW, &[]).unwrap();
        let page = read(
            &conn,
            NOW,
            FeedReadRequest {
                after: Some(encode_cursor(before)),
                limit: Some(1),
                harness: Some("pi".into()),
                session: Some(id.into()),
                origin,
            },
        )
        .unwrap();
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0]["finish"], "tool-calls");
        assert_eq!(page.rows[0]["source"], "file");
        assert!(page.next.is_none());
    }
}
