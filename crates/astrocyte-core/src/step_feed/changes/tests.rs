use super::*;
use crate::{step_feed as feed, test_support::conn};

const NOW: i64 = 3 * FEED_WINDOW_MS;
const EXPIRED: i64 = NOW - FEED_WINDOW_MS - 1;

fn step(session: &str, reference: &str) -> Value {
    json!({
        "harness": "codex", "session": session, "step_ref": reference, "source": "runner",
        "occurred_at_ms": NOW, "prompt": 31, "verdict": "stable",
    })
}

fn put(db: &Connection, body: &Value, at: i64) -> i64 {
    put_as(db, body, body, at)
}

fn put_as(db: &Connection, keys: &Value, body: &Value, at: i64) -> i64 {
    db.execute(
        "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
         VALUES (?1,?2,?3,?4,?5,?6)",
        params![
            keys["harness"].as_str(),
            keys["step_ref"].as_str(),
            keys["source"].as_str(),
            keys["session"].as_str(),
            at,
            body.to_string()
        ],
    )
    .unwrap();
    db.last_insert_rowid()
}

fn hide(db: &Connection, cursor: i64) {
    db.execute("INSERT INTO unmanaged_feed_step VALUES (?1)", [cursor])
        .unwrap();
}

fn request(after: i64, until: Option<i64>, limit: Option<u32>) -> Request {
    Request {
        after: encode_cursor(after),
        until: until.map(encode_cursor),
        limit,
        view: View::Changes,
        version: BarVersion::V1,
    }
}

fn page(db: &Connection, after: i64, until: Option<i64>, limit: Option<u32>) -> Page {
    read(db, NOW, request(after, until, limit)).unwrap()
}

fn refusal(db: &Connection, request: Request) -> feed::FeedRefusal {
    match read(db, NOW, request) {
        Err(FeedError::Refused(error)) => error,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn closed_params_and_limits() {
    assert!(serde_json::from_value::<Request>(json!({"after":"c0","view":"changes"})).is_ok());
    for bad in [
        json!({"view":"changes"}),
        json!({"after":null,"view":"changes"}),
        json!({"after":"c0"}),
        json!({"after":"c0","view":"other"}),
        json!({"after":"c0","view":null}),
        json!({"after":"c0","view":{"changes":null}}),
        json!({"after":"c0","view":"changes","limit":-1}),
        json!({"after":"c0","view":"changes","until":1}),
    ] {
        assert!(
            serde_json::from_value::<Request>(bad.clone()).is_err(),
            "{bad}"
        );
    }
    for key in ["harness", "session", "origin", "unknown"] {
        let mut bad = json!({"after":"c0","view":"changes"});
        bad[key] = Value::Null;
        assert!(serde_json::from_value::<Request>(bad).is_err(), "{key}");
    }
    let db = conn();
    assert_eq!(
        refusal(&db, request(0, None, Some(0))).code,
        "invalid_request"
    );
    assert_eq!(
        refusal(&db, request(0, None, Some(feed::READ_MAX_LIMIT + 1))).code,
        "range_too_large"
    );
    for n in 0..=feed::READ_DEFAULT_LIMIT {
        put(&db, &step("chat", &n.to_string()), NOW);
    }
    let default = page(&db, 0, None, None);
    assert_eq!(
        default.rows.len(),
        usize::try_from(feed::READ_DEFAULT_LIMIT).unwrap()
    );
    assert_eq!(
        default.next,
        Some(encode_cursor(i64::from(feed::READ_DEFAULT_LIMIT)))
    );
    let max = page(&db, 0, None, Some(feed::READ_MAX_LIMIT));
    assert_eq!(max.rows.len(), default.rows.len() + 1);
    assert_eq!(max.next, None);
}

#[test]
fn cursor_refusals_match_regular_read_after_pruning_and_restore() {
    let db = conn();
    let dropped = put(&db, &step("old", "gone"), EXPIRED);
    let kept = put(&db, &step("chat", "kept"), NOW);
    feed::prune_expired(&db, NOW).unwrap();
    assert_eq!(page(&db, dropped, None, None).rows[0]["step_ref"], "kept");
    let bad_until = refusal(&db, request(kept, Some(dropped), None));
    assert_eq!(bad_until.code, "invalid_request");
    for text in ["c-1", "1", "c", "c9223372036854775808"] {
        let mut bad_after = request(kept, None, None);
        bad_after.after = text.into();
        let mut bad_until = request(kept, None, None);
        bad_until.until = Some(text.into());
        for bad in [bad_after, bad_until] {
            assert_eq!(refusal(&db, bad).code, "invalid_request");
        }
    }
    let mut restored = conn();
    assert_eq!(
        rusqlite::backup::Backup::new(&db, &mut restored)
            .unwrap()
            .step(-1)
            .unwrap(),
        rusqlite::backup::StepResult::Done,
    );
    let lost = put(&db, &step("chat", "lost-after-backup"), NOW);
    for cursor in [0, lost] {
        let changes = refusal(&restored, request(cursor, None, None));
        let old = feed::read(
            &restored,
            NOW,
            serde_json::from_value(json!({"after":encode_cursor(cursor)})).unwrap(),
        );
        let Err(FeedError::Refused(old)) = old else {
            panic!("expected normal feed refusal")
        };
        assert_eq!(changes, old);
        assert_eq!(changes.code, "cursor_expired");
        assert_eq!(changes.detail, Some(json!({"through":encode_cursor(kept)})));
        let until = refusal(&restored, request(dropped, Some(cursor), None));
        assert_eq!(until.code, changes.code);
        assert_eq!(until.detail, changes.detail);
    }
}

#[test]
fn fixed_stop_can_be_a_gap_and_next_is_an_actual_raw_cursor() {
    let db = conn();
    let first = put(&db, &step("chat", "first"), NOW);
    let gap = put(&db, &step("chat", "gap"), NOW);
    let third = put(&db, &step("chat", "third"), NOW);
    let stop = put(&db, &step("chat", "stop"), NOW);
    let outside = put(&db, &step("chat", "outside"), NOW);
    db.execute(
        "DELETE FROM step_feed WHERE feed_cursor IN (?1,?2)",
        [gap, stop],
    )
    .unwrap();

    assert_eq!(
        json!(page(&db, first, Some(gap), Some(1))),
        json!({
            "through":encode_cursor(gap),"next":null,"as_of_ms":NOW,"rows":[],"refresh":[],
        })
    );
    let head = page(&db, first, Some(outside), Some(1));
    assert_eq!(head.rows[0]["step_ref"], "third");
    assert_eq!(head.next, Some(encode_cursor(third)));
    let fixed = page(&db, first, Some(stop), Some(1));
    assert_eq!(fixed.through, encode_cursor(stop));
    assert_eq!(fixed.next, None);
    assert_eq!(fixed.rows[0]["step_ref"], "third");
    assert_eq!(page(&db, third, Some(third), None).next, None);
    assert_eq!(page(&db, gap, Some(outside), None).rows.len(), 2);
    let mut opaque = request(first, Some(gap), Some(1));
    let stop_text = format!("c00{gap}");
    opaque.until = Some(stop_text.clone());
    assert_eq!(read(&db, NOW, opaque).unwrap().through, stop_text);
}

#[test]
fn hidden_and_expired_rows_consume_pages_without_decoding_or_leaking() {
    let db = conn();
    let base = put(&db, &step("acknowledged", "base"), NOW);
    let hidden = put_as(&db, &step("hidden-owner", "hidden"), &json!([]), NOW + 100);
    hide(&db, hidden);
    let expired = put_as(&db, &step("expired-owner", "expired"), &json!([]), EXPIRED);
    let first = page(&db, base, None, Some(1));
    assert_eq!(
        json!(first),
        json!({
            "through":encode_cursor(expired),"next":encode_cursor(hidden),"as_of_ms":NOW,
            "rows":[],"refresh":[],
        })
    );
    let tail = page(&db, hidden, Some(expired), Some(1));
    assert!(tail.rows.is_empty());
    assert!(tail.refresh.is_empty());
    assert_eq!(tail.next, None);
}

#[test]
fn hidden_replacement_refreshes_only_the_old_visible_owner_even_across_the_stop() {
    let db = conn();
    let original = put(&db, &step("visible-owner", "moved"), NOW);
    let mut keys = step("hidden-owner", "moved");
    keys["source"] = json!("file");
    let hidden = put_as(
        &db,
        &keys,
        &json!({"session":"hidden-body","private_clock":-1}),
        NOW,
    );
    hide(&db, hidden);

    for (after, until) in [(0, original), (original, hidden)] {
        assert_eq!(
            json!(page(&db, after, Some(until), Some(1))),
            json!({
                "through":encode_cursor(until),"next":null,"as_of_ms":NOW,
                "rows":[],"refresh":["visible-owner"],
            })
        );
    }
    let head = page(&db, 0, None, Some(1));
    assert_eq!(head.next, Some(encode_cursor(original)));
    assert!(head.rows.is_empty());
    assert_eq!(head.refresh, ["visible-owner"]);
    let returned = put(&db, &step("managed-again", "moved"), NOW);
    let visible = page(&db, hidden, None, None);
    assert_eq!(visible.through, encode_cursor(returned));
    assert_eq!(visible.rows[0]["session"], "managed-again");
    assert_eq!(visible.rows[0]["order"], original);
    assert!(visible.refresh.is_empty());
}

#[test]
fn superseded_middle_version_refreshes_both_owners_and_a_visible_move_refreshes_the_old_owner() {
    let db = conn();
    let a = put(&db, &step("z-oldest", "moves"), NOW);
    let b = put(&db, &step("a-middle", "moves"), NOW);
    let c = put(&db, &step("current", "moves"), NOW);
    let mut middle = page(&db, a, None, Some(1));
    assert_eq!(middle.refresh, ["a-middle", "z-oldest"]);
    assert!(middle.rows.is_empty());
    assert_eq!(middle.next.take(), Some(encode_cursor(b)));
    let final_page = page(&db, b, Some(c), Some(1));
    assert_eq!(final_page.refresh, ["a-middle"]);
    assert_eq!(final_page.rows[0]["session"], "current");
    let all = page(&db, 0, None, None);
    assert_eq!(all.refresh, ["a-middle", "z-oldest"]);
    assert_eq!(all.rows, final_page.rows);
}

#[test]
fn expired_replacement_removes_the_bar_but_an_expired_predecessor_cannot_invalidate() {
    let db = conn();
    let shown = put(&db, &step("old-visible", "same"), NOW);
    let expired = put_as(&db, &step("expired-owner", "same"), &json!([]), EXPIRED);
    let removed = page(&db, shown, Some(expired), None);
    assert_eq!(removed.refresh, ["old-visible"]);
    assert!(removed.rows.is_empty());

    put(&db, &step("current", "same"), NOW);
    let back = page(&db, expired, None, None);
    assert!(back.refresh.is_empty());
    assert_eq!(back.rows[0]["session"], "current");
}

#[test]
fn same_chat_refreshes_only_for_changes_that_invalidate_its_summary() {
    for (field, value, invalidated) in [
        ("prompt", json!(0), true),
        ("occurred_at_ms", json!(NOW - 1), true),
        ("source", json!("runner"), true),
        ("model", Value::Null, true),
        ("provider", Value::Null, true),
        ("model", json!("another"), false),
        ("verdict", json!("bust"), false),
    ] {
        let db = conn();
        let mut row = step("same-chat", "reference");
        row["model"] = json!("old");
        row["provider"] = json!("demo");
        row["source"] = json!("file");
        let first = put(&db, &row, NOW);
        row[field] = value.clone();
        put(&db, &row, NOW);
        let delta = page(&db, first, None, None);
        let expected: &[&str] = if invalidated { &["same-chat"] } else { &[] };
        assert_eq!(delta.refresh, expected, "{field}");
        assert_eq!(delta.rows.len(), 1, "{field}");
        if value.is_null() {
            assert!(delta.rows[0].get("model").is_none());
            assert!(delta.rows[0].get("provider").is_none());
        } else {
            assert_eq!(delta.rows[0][field], value);
        }
    }

    let db = conn();
    let mut row = step("chat", "eventual-file");
    let live_only = put(&db, &row, NOW);
    row["source"] = json!("file");
    row["model"] = json!("late-model");
    row["provider"] = json!("late-provider");
    put(&db, &row, NOW);
    let delta = page(&db, live_only, None, None);
    assert!(delta.refresh.is_empty());
    assert_eq!(delta.rows[0]["source"], "file");
    assert_eq!(delta.rows[0]["model"], "late-model");
    assert_eq!(delta.rows[0]["provider"], "late-provider");
}

#[test]
fn cross_host_competition_checks_the_exact_current_visible_step() {
    for (host, session, reference, committed, hidden, moved, collision) in [
        ("pi", "chat", "shared", NOW, false, false, true),
        (
            feed::cache::HISTORY_ONLY_HARNESSES[0],
            "chat",
            "shared",
            NOW,
            false,
            false,
            true,
        ),
        ("thalamus", "chat", "shared", NOW, false, false, true),
        (
            "thalamus-harness",
            "chat",
            "shared",
            NOW,
            false,
            false,
            true,
        ),
        ("pi", "chat", "other", NOW, false, false, false),
        ("pi", "other", "shared", NOW, false, false, false),
        ("pi", "chat", "shared", EXPIRED, false, false, false),
        ("pi", "chat", "shared", NOW, true, false, false),
        ("pi", "chat", "shared", NOW, false, true, false),
        ("unlisted-host", "chat", "shared", NOW, false, false, false),
    ] {
        let db = conn();
        let base = put(&db, &step("chat", "base"), NOW);
        let mut other = step(session, reference);
        other["harness"] = json!(host);
        let competing = put(&db, &other, committed);
        if hidden {
            hide(&db, competing);
        }
        let last = if moved {
            other["session"] = json!("moved-away");
            put(&db, &other, NOW)
        } else {
            competing
        };
        let change = put(&db, &step("chat", "shared"), NOW);
        let delta = page(&db, last.max(base), Some(change), None);
        assert_eq!(delta.rows[0]["harness"], "codex");
        let expected: &[&str] = if collision { &["chat"] } else { &[] };
        assert_eq!(delta.refresh, expected, "{host}/{session}/{reference}");
    }
}

#[test]
fn compact_rows_keep_first_arrival_and_typed_fields_even_for_old_quiet_steps() {
    let db = conn();
    let mut early = step("chat", "first-tie");
    let mut late = step("chat", "second-tie");
    // Occurrence time does not affect a changes page, even for zero prompts.
    early["occurred_at_ms"] = json!(0);
    late["occurred_at_ms"] = json!(0);
    early["prompt"] = json!(0);
    let first = put(&db, &early, NOW - 2);
    let second = put(&db, &late, NOW - 1);
    early["cache_read"] = json!(0);
    early["estimated"] = json!(["cache_read"]);
    early["model"] = json!("model-without-provider");
    early["source"] = json!("file");
    for key in [
        "account_ref",
        "output",
        "facts",
        "runner",
        "message_id",
        "cursor",
        "evidence",
        "digests",
        "cause",
    ] {
        early[key] = json!("not in the page");
    }
    let final_cursor = put(&db, &early, NOW);
    db.execute(
        "UPDATE step_evidence SET facts_json='{\"private_evidence\":1}' WHERE step_ref='first-tie'",
        [],
    )
    .unwrap();
    let delta = page(&db, first, None, None);
    assert_eq!(
        json!(delta),
        json!({
            "through":encode_cursor(final_cursor), "next":null, "as_of_ms":NOW, "refresh":[],
            "rows":[
                {"session":"chat","harness":"codex","step_ref":"second-tie","source":"runner",
                 "occurred_at_ms":0,"order":second,"prompt":31,"verdict":"stable","committed_at_ms":NOW-1},
                {"session":"chat","harness":"codex","step_ref":"first-tie","source":"file",
                 "occurred_at_ms":0,"order":first,"prompt":0,"verdict":"stable","committed_at_ms":NOW,
                 "cache_read":0,"estimated":["cache_read"]},
            ],
        })
    );
}

#[test]
fn malformed_served_rows_fail_the_page_but_not_lookahead() {
    let valid = step("chat", "bad");
    let mut bad = vec![
        json!([]),
        json!(["codex", "bad", "chat", "runner", NOW, 31, "stable", null, null, null, null]),
    ];
    for (field, wrong) in [
        ("session", json!("wrong")),
        ("harness", json!("pi")),
        ("step_ref", json!("wrong")),
        ("source", json!("file")),
        ("prompt", json!("31")),
        ("occurred_at_ms", Value::Null),
        ("cache_read", json!(-1)),
        ("estimated", json!([1])),
    ] {
        let mut row = valid.clone();
        row[field] = wrong;
        bad.push(row);
    }
    for field in ["verdict", "prompt", "occurred_at_ms"] {
        let mut row = valid.clone();
        row.as_object_mut().unwrap().remove(field);
        bad.push(row);
    }
    for body in bad {
        let db = conn();
        let good = put(&db, &step("chat", "good"), NOW);
        put_as(&db, &valid, &body, NOW);
        let limited = page(&db, 0, None, Some(1));
        assert_eq!(limited.rows[0]["step_ref"], "good");
        assert_eq!(limited.next, Some(encode_cursor(good)));
        assert!(
            matches!(
                read(&db, NOW, request(0, None, None)),
                Err(FeedError::Store(_))
            ),
            "{body}"
        );
    }

    let db = conn();
    put(&db, &valid, NOW);
    db.execute("UPDATE step_evidence SET first_feed_cursor=NULL", [])
        .unwrap();
    assert!(matches!(
        read(&db, NOW, request(0, None, None)),
        Err(FeedError::Store(_))
    ));
}

#[test]
fn the_walk_and_every_lookup_seek_and_cost_does_not_depend_on_other_rows() {
    use rusqlite::StatementStatus::VmStep;

    let statements = [
        ("walk", WALK, 3),
        ("version", VERSION, 2),
        ("body", BODY, 1),
        ("order", ORDER, 2),
        ("competitor", COMPETITOR, 4),
    ];
    let db = conn();
    for (label, sql, count) in statements {
        let mut explain = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let plan = explain
            .query_map(rusqlite::params_from_iter(0..count), |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(
            plan.iter()
                .all(|line| !line.contains("SCAN") && !line.contains("TEMP B-TREE")),
            "{label}: {plan:?}"
        );
        let identity_seeks = plan
            .iter()
            .filter(|line| line.contains("USING COVERING INDEX step_feed_identity"))
            .count();
        let expected = match label {
            "version" => 2,
            "competitor" => 1,
            _ => 0,
        };
        assert_eq!(identity_seeks, expected, "{label}: {plan:?}");
        eprintln!("{label}: {plan:?}");
    }

    let measure = |unrelated| {
        let db = conn();
        // Most entries share the selected chat on another host, but not its
        // step reference. Put them before the fixed interval, and put the rest
        // after it, so neither the collision probe nor the walk may scan them.
        let add_unrelated = |count, prefix| {
            db.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 WHERE ?1>0 UNION ALL SELECT i+1 FROM n WHERE i<?1)
                 INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                 SELECT 'pi',?2||i,'runner','chat',?3,'{}' FROM n",
                params![count, prefix, NOW],
            ).unwrap();
        };
        add_unrelated(unrelated / 2, "before-");
        let base = put(&db, &step("chat", "shared"), NOW);
        let mut moved = step("chat", "shared");
        moved["source"] = json!("file");
        let fixed = put(&db, &moved, NOW);
        add_unrelated(unrelated / 2, "after-");
        let mut sqls = statements.map(|(_, sql, _)| sql).to_vec();
        sqls.push(feed::EXPIRED_THROUGH_SQL);
        for sql in &sqls {
            db.prepare_cached(sql).unwrap().reset_status(VmStep);
        }
        let result = page(&db, base, Some(fixed), Some(1));
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0]["step_ref"], "shared");
        assert!(result.refresh.is_empty());
        assert_eq!(result.next, None);
        sqls.iter()
            .map(|sql| db.prepare_cached(sql).unwrap().get_status(VmStep))
            .collect::<Vec<_>>()
    };
    let baseline = measure(0);
    let large = measure(10_000);
    eprintln!("VM steps (walk, version, body, order, competitor, expired prefix): {baseline:?} / {large:?}");
    // At EOF a seek can terminate a few instructions earlier than it does
    // when it lands on a row outside the requested range.
    for (sparse, populated) in baseline.into_iter().zip(large) {
        assert!(sparse > 0 && populated > 0);
        assert!(populated <= sparse + 8, "{populated} vs {sparse} VM steps");
    }
}
