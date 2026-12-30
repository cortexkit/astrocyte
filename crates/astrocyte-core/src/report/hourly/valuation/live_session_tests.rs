use super::*;

fn session_fact(
    id: &str,
    owner: &str,
    harness: &str,
    session: &str,
    parent: serde_json::Value,
) -> serde_json::Value {
    json!({
        "fact_id":id,"subject":{"kind":"session","runner":"thalamus-harness","harness":harness,"session":session},
        "alfonso":owner,"parent":parent,"workload":"mason","effective_from_ms":0,"recorded_at_ms":1
    })
}

#[test]
fn valuation_live_session_batches_match_the_point_report_and_see_new_owners() {
    let mut conn = conn();
    rate(&conn, "A", 1_000_000_000);
    call(&mut conn, "child", 1, "native-chat", "A", "metered_api", 19);
    conn.execute_batch(
        "INSERT INTO session_alias VALUES('thalamus','opencode','native-chat','alias-mid');
         INSERT INTO session_alias VALUES('thalamus-harness','opencode2','alias-mid','publisher-chat');",
    ).unwrap();
    publish_facts(
        &mut conn,
        Publisher::Prefrontal,
        json!([
            session_fact(
                "child",
                "old-owner",
                "opencode2",
                "publisher-chat",
                json!({
                    "kind":"session","runner":"thalamus","harness":"other-harness","session":"launcher-chat"
                })
            ),
            session_fact(
                "parent",
                "launcher",
                "other-harness",
                "launcher-chat",
                json!(null)
            ),
        ]),
    );
    prepare(&mut conn);
    let query = request(json!({"grouping":["alfonso","parent_alfonso"]}));
    let check = |conn: &Connection, owner| {
        attribution::LEGACY_SESSION_READS.set(true);
        let cold = spend_report(conn, &query, 10);
        attribution::LEGACY_SESSION_READS.set(false);
        let warm = spend_report(conn, &query, 10).unwrap();
        assert_eq!(
            serde_json::to_string(&warm).unwrap(),
            serde_json::to_string(&cold.unwrap()).unwrap()
        );
        assert_eq!(warm.rows.len(), 1);
        assert_eq!(warm.rows[0].grouping["alfonso"].as_deref(), Some(owner));
        assert_eq!(
            warm.rows[0].grouping["parent_alfonso"].as_deref(),
            Some("launcher")
        );
    };
    check(&conn, "old-owner");
    let mut new = session_fact(
        "new-child",
        "new-owner",
        "opencode2",
        "publisher-chat",
        json!({
            "kind":"session","runner":"thalamus","harness":"other-harness","session":"launcher-chat"
        }),
    );
    new["supersedes"] = json!("child");
    new["recorded_at_ms"] = json!(2);
    publish_facts(&mut conn, Publisher::Prefrontal, json!([new]));
    check(&conn, "new-owner");
}

#[test]
fn valuation_live_session_statement_count_does_not_grow_with_the_hour() {
    let measure = |count| {
        let mut conn = conn();
        rate(&conn, "A", 1_000_000_000);
        let mut facts = Vec::new();
        for i in 0..count {
            let chat = format!("chat-{i}");
            call(&mut conn, &chat, 1, &chat, "A", "metered_api", 4);
            if i % 2 == 0 {
                facts.push(session_fact(&chat, "owner", "opencode", &chat, json!(null)));
            }
        }
        publish_facts(&mut conn, Publisher::Prefrontal, json!(facts));
        prepare(&mut conn);
        let query = request(json!({"grouping":["alfonso"]}));
        attribution::LEGACY_SESSION_READS.set(true);
        let (old, point_statements, _) =
            super::super::perf_tests::captured(&conn, || spend_report(&conn, &query, 10));
        attribution::LEGACY_SESSION_READS.set(false);
        let (report, statements, _) =
            super::super::perf_tests::captured(&conn, || spend_report(&conn, &query, 10).unwrap());
        assert_eq!(report.totals[0].events_total, count);
        assert_eq!(
            serde_json::to_string(&report).unwrap(),
            serde_json::to_string(&old.unwrap()).unwrap()
        );
        (statements.len(), point_statements.len())
    };
    let (small, small_point) = measure(4);
    let (large, large_point) = measure(200);
    assert!(large_point >= small_point + 196 * 4);
    assert_eq!(small, large, "the large hour issued extra SQL statements");
    eprintln!(
        "4/200 sessions: point reads {small_point}/{large_point}; batch reads {small}/{large}"
    );
}
