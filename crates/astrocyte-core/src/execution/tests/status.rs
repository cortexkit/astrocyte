use super::*;

fn status(conn: &Connection, snapshot: StatusSnapshot, input: GoverningInput, id: &str) -> Status {
    conn.query_row(
        &format!(
            "{DECODED} SELECT start_source,ended,terminal,last_activity_ms FROM execution
         WHERE governing_input=?1 AND id=?2"
        ),
        params![input.as_str(), id],
        |r| {
            let source: String = r.get(0)?;
            let terminal: Option<String> = r.get(2)?;
            Ok(snapshot.derive(input, &source, r.get(1)?, terminal.as_deref(), r.get(3)?))
        },
    )
    .unwrap()
}

#[test]
fn execution_status_maps_terminal_words_without_rewriting_them() {
    let conn = test_support::conn();
    let snapshot = StatusSnapshot::new(30, true, true);
    for (index, (terminal, expected)) in [
        (Some("completed"), Status::Succeeded),
        (Some("cancelled"), Status::Stopped),
        (Some("interrupted"), Status::Stopped),
        (Some("stopped"), Status::Stopped),
        (Some("error"), Status::Failed),
        (Some("max_steps"), Status::Failed),
        (Some("budget_exhausted"), Status::Failed),
        (Some("transform_unavailable"), Status::Failed),
        (Some("failed"), Status::Failed),
        (Some("new_terminal"), Status::CompletedUnclassified),
        (None, Status::CompletedUnclassified),
    ]
    .into_iter()
    .enumerate()
    {
        let run = format!("run-{index}");
        write(&conn, |tx| {
            record_run_event(
                tx,
                &RunEvent {
                    event_key: &run,
                    runner: Runner::Broca {
                        run_id: &run,
                        session: None,
                    },
                    kind: Kind::Ended,
                    session_ref: "fixture-ref",
                    epoch: None,
                    seq: None,
                    at_ms: 30,
                    terminal,
                    error_class: Some("fixture-class"),
                    body: b"fixture",
                },
                "digest",
                30,
            )
            .unwrap();
        });
        assert_eq!(
            status(&conn, snapshot, GoverningInput::Runs, &run),
            expected
        );
        assert_eq!(
            conn.query_row(
                &format!("{DECODED} SELECT terminal,error_class FROM execution WHERE kind='broca' AND id=?1"),
                [&run],
                |r| Ok((r.get::<_, Option<String>>(0)?, r.get::<_, String>(1)?)),
            )
            .unwrap(),
            (terminal.map(str::to_owned), "fixture-class".into())
        );
    }
}

#[test]
fn execution_status_job_uses_only_job_lifecycle_and_can_revive() {
    let conn = test_support::conn();
    let snapshot = StatusSnapshot::new(140, true, true);
    let job_status = |snapshot| status(&conn, snapshot, GoverningInput::Prefrontal, "job");
    record(
        &conn,
        "member-start",
        "member",
        "session",
        Kind::Started,
        70,
    );
    record(&conn, "member-end", "member", "session", Kind::Ended, 80);
    facts(&conn, vec![run_fact("join", "member", Some("job"), None)]);
    assert_eq!(job_status(snapshot), Status::Unknown);
    assert_eq!(
        text(
            &conn,
            "SELECT json_array(start_source,ended_at_ms,ended) FROM execution"
        ),
        [r#"["runner",null,0]"#]
    );

    let mut previous_fact = None;
    for (word, expected) in [
        ("succeeded", Status::Succeeded),
        ("failed", Status::Failed),
        ("stopped", Status::Stopped),
        ("error", Status::CompletedUnclassified),
    ] {
        let mut job = job_fact(word, "job", previous_fact);
        job["ended_at_ms"] = json!(110);
        job["status"] = json!(word);
        let before = revision(&conn).unwrap();
        facts(&conn, vec![job]);
        assert_eq!(revision(&conn).unwrap(), before + 1);
        assert_eq!(job_status(snapshot), expected);
        previous_fact = Some(word);
    }

    let before = revision(&conn).unwrap();
    facts(&conn, vec![job_fact("revived", "job", previous_fact)]);
    assert_eq!(revision(&conn).unwrap(), before + 1);
    assert_eq!(job_status(snapshot), Status::Running);
    assert_eq!(
        job_status(StatusSnapshot::new(140, true, false)),
        Status::Unknown
    );
    assert_eq!(
        job_status(StatusSnapshot::new(140, false, true)),
        Status::Running
    );
    assert_eq!(
        text(
            &conn,
            "SELECT json_array(start_source,ended_at_ms,terminal,ended) FROM execution"
        ),
        [r#"["job",null,null,0]"#]
    );
}

#[test]
fn execution_status_tick_does_not_count_first_call_member_only_or_ended_rows() {
    let conn = test_support::conn();
    call(
        &conn,
        "broca",
        "broca",
        "call",
        json!({"run_ref":"call-only"}),
        10,
    );
    record(
        &conn,
        "member-start",
        "member",
        "session",
        Kind::Started,
        10,
    );
    facts(&conn, vec![run_fact("join", "member", Some("job"), None)]);
    record(&conn, "end", "ended", "session", Kind::Ended, 13);
    record(&conn, "start", "ended", "session", Kind::Started, 12);
    let current = StatusSnapshot::new(15, true, true);
    assert_eq!(
        status(&conn, current, GoverningInput::Runs, "call-only"),
        Status::Unknown
    );
    assert_eq!(
        status(&conn, current, GoverningInput::Prefrontal, "job"),
        Status::Unknown
    );
    let before = revision(&conn).unwrap();
    assert!(!write(&conn, |tx| tick_status(
        tx,
        StatusSnapshot::default(),
        current
    )
    .unwrap()));
    assert_eq!(revision(&conn).unwrap(), before);
}

#[test]
fn execution_status_revision_advances_on_title_and_attribution_without_moving_the_key() {
    let conn = test_support::conn();
    let mut job = job_fact("first", "job", None);
    facts(&conn, vec![job.clone()]);
    let read = |sql| text(&conn, sql);
    let key = read("SELECT json_array(kind,id,sort_start_ms,state,revision) FROM execution_key");
    let first_revision = revision(&conn).unwrap();

    job["fact_id"] = json!("renamed");
    job["supersedes"] = json!("first");
    job["title"] = json!("New title");
    facts(&conn, vec![job.clone()]);
    assert_eq!(revision(&conn).unwrap(), first_revision + 1);
    assert_eq!(read("SELECT title FROM execution"), ["New title"]);

    job["fact_id"] = json!("reattributed");
    job["supersedes"] = json!("renamed");
    job["alfonso"] = json!("new-owner");
    facts(&conn, vec![job.clone()]);
    assert_eq!(revision(&conn).unwrap(), first_revision + 2);
    assert_eq!(read("SELECT alfonso FROM execution"), ["new-owner"]);
    assert_eq!(
        read("SELECT json_array(kind,id,sort_start_ms,state,revision) FROM execution_key"),
        key
    );

    facts(&conn, vec![job]);
    assert_eq!(revision(&conn).unwrap(), first_revision + 2);
}
