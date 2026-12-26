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

fn turn(conn: &Connection, turn_id: &str, chat: &str, kind: Kind, at: i64) {
    let key = format!("{turn_id}-{kind:?}");
    write(conn, |tx| {
        let event = RunEvent {
            event_key: &key,
            runner: Runner::Thalamus {
                turn_id,
                harness: "thalamus",
                ended_at_ms: None,
            },
            kind,
            session_ref: chat,
            epoch: None,
            seq: None,
            at_ms: at,
            terminal: (kind == Kind::Ended).then_some("cancelled"),
            error_class: None,
            body: b"fixture",
        };
        record_run_event(tx, &event, &key, at).unwrap();
    });
}

fn ends(conn: &Connection) -> Vec<String> {
    text(
        conn,
        "SELECT json_array(id,ended,ended_at_ms,terminal) FROM execution ORDER BY sort_start_ms",
    )
}

/// Only a later turn of the same chat that has ended itself shows that a turn is over.
/// The turn's own end event still has the last word.
#[test]
fn execution_status_a_later_turn_of_the_chat_ends_one_without_an_end() {
    let conn = test_support::conn();
    let status_of = |turn: &str| {
        status(
            &conn,
            StatusSnapshot::new(100, true, true),
            GoverningInput::Runs,
            turn,
        )
    };
    turn(&conn, "lost", "chat", Kind::Started, 10);
    turn(&conn, "elsewhere", "other", Kind::Started, 20);
    turn(&conn, "elsewhere", "other", Kind::Ended, 21);
    turn(&conn, "next", "chat", Kind::Started, 30);
    assert_eq!(status_of("lost"), Status::Running);

    let before = revision(&conn).unwrap();
    turn(&conn, "next", "chat", Kind::Ended, 40);
    assert_eq!(status_of("lost"), Status::CompletedUnclassified);
    assert!(revision(&conn).unwrap() > before);
    assert_eq!(
        ends(&conn),
        [
            r#"["lost",1,null,null]"#,
            r#"["elsewhere",1,21,"cancelled"]"#,
            r#"["next",1,40,"cancelled"]"#
        ]
    );
    let projected = snapshot(&conn);
    write(&conn, |tx| rebuild(tx).unwrap());
    assert_eq!(snapshot(&conn), projected);

    turn(&conn, "lost", "chat", Kind::Ended, 29);
    assert_eq!(status_of("lost"), Status::Stopped);
    assert_eq!(ends(&conn)[0], r#"["lost",1,29,"cancelled"]"#);
}

/// The last segment of a Model Runner run says how it ended. That counts while the end
/// event is missing, and is dropped once it is there.
#[test]
fn execution_status_the_last_segment_ends_a_run_without_an_end() {
    let conn = test_support::conn();
    let learn = |run: &str, at, terminal| {
        write(&conn, |tx| {
            crate::run_event::learn_run_end(tx, run, at, terminal).unwrap();
            drain(tx).unwrap();
        });
    };
    let learned = || -> i64 {
        conn.query_row("SELECT count(*) FROM run_end_learned", [], |row| row.get(0))
            .unwrap()
    };
    record(&conn, "start", "lost", "session", Kind::Started, 10);
    learn("lost", 20, "error");
    // A run that went on has a later last segment.
    learn("lost", 30, "completed");
    learn("lost", 25, "error");
    assert_eq!(ends(&conn), [r#"["lost",1,30,"completed"]"#]);
    assert_eq!(
        status(
            &conn,
            StatusSnapshot::new(100, true, true),
            GoverningInput::Runs,
            "lost"
        ),
        Status::Succeeded
    );
    let projected = snapshot(&conn);
    write(&conn, |tx| rebuild(tx).unwrap());
    assert_eq!(snapshot(&conn), projected);

    record(&conn, "end", "lost", "session", Kind::Ended, 31);
    assert_eq!(ends(&conn), [r#"["lost",1,31,"cancelled"]"#]);
    assert_eq!(learned(), 0);
    learn("lost", 40, "completed");
    assert_eq!(learned(), 0);
    assert_eq!(ends(&conn), [r#"["lost",1,31,"cancelled"]"#]);
}
