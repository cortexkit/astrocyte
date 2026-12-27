use super::*;
use crate::run_event::learn_run_end;

fn turn<'a>(key: &'a str, turn_id: &'a str, kind: Kind) -> RunEvent<'a> {
    RunEvent {
        event_key: key,
        runner: Runner::Thalamus {
            turn_id,
            harness: "pi",
            ended_at_ms: None,
        },
        kind,
        session_ref: "session",
        epoch: Some("1"),
        seq: Some(1),
        at_ms: 10,
        terminal: Some("any outcome"),
        error_class: None,
        body: br#"{ "kept": "exactly" }"#,
    }
}

fn thalamus(run_id: &str) -> RunIdentity {
    RunIdentity {
        runner: RunSpender::ThalamusHarness,
        run_id: run_id.into(),
    }
}

#[test]
fn budget_end_evidence_replay_keeps_first_header_or_late_id() {
    let mut conn = crate::test_support::conn();
    let tx = conn.transaction().unwrap();
    let write = |event: &RunEvent<'_>, header| {
        record_with_budget_ends(&tx, event, "fixture", 20, header).unwrap()
    };
    let covered = turn("a", "turn-a", Kind::Ended);
    assert_eq!(
        write(&covered, Some("original")),
        (RecordOutcome::Inserted, vec![thalamus("original")])
    );
    assert_eq!(
        write(&covered, Some("ignored")),
        (RecordOutcome::Replayed, vec![thalamus("original")])
    );
    // A conflicting delivery must not retire a run's spending approval, even
    // when an exact replay of the stored event would identify the run.
    assert_eq!(
        write(
            &RunEvent {
                body: b"conflict",
                ..covered
            },
            Some("original")
        ),
        (RecordOutcome::SetAside, vec![])
    );
    let uncovered = turn("b", "turn-b", Kind::Ended);
    let long = "a".repeat(513);
    assert_eq!(write(&uncovered, None), (RecordOutcome::Inserted, vec![]));
    for bad in ["", "valid\u{7f}suffix", long.as_str()] {
        assert_eq!(
            write(&uncovered, Some(bad)),
            (RecordOutcome::Replayed, vec![])
        );
    }
    assert_eq!(
        write(
            &RunEvent {
                body: b"conflict",
                ..uncovered
            },
            Some("set-aside")
        ),
        (RecordOutcome::SetAside, vec![])
    );
    assert_eq!(
        write(&uncovered, Some("late")),
        (RecordOutcome::Replayed, vec![thalamus("late")])
    );
    assert_eq!(
        write(&uncovered, Some("ignored")),
        (RecordOutcome::Replayed, vec![thalamus("late")])
    );
    assert_eq!(
        write(&turn("start", "turn-c", Kind::Started), Some("started")),
        (RecordOutcome::Inserted, vec![])
    );
    tx.commit().unwrap();

    let mut stmt = conn
        .prepare("SELECT budget_run_id,run_id,body FROM run_event ORDER BY event_key")
        .unwrap();
    let stored = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, Option<String>>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Vec<u8>>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        stored,
        [
            (Some("original".into()), None, covered.body.to_vec()),
            (None, None, uncovered.body.to_vec()),
            (None, None, covered.body.to_vec())
        ]
    );
    for (id, expected) in [
        ("original", true),
        ("late", true),
        ("ignored", false),
        ("turn-a", false),
        ("turn-b", false),
        ("started", false),
        ("set-aside", false),
        ("Original", false),
    ] {
        assert_eq!(has_ended(&conn, &thalamus(id)).unwrap(), expected, "{id}");
    }
}

#[test]
fn budget_end_evidence_legacy_learned_row_is_not_proof_until_a_real_final_segment() {
    let mut conn = crate::test_support::conn();
    conn.execute(
        "INSERT INTO run_end_learned(run_id,at_ms,terminal) VALUES ('run',400,'legacy')",
        [],
    )
    .unwrap();
    let run = RunIdentity {
        runner: RunSpender::Broca,
        run_id: "run".into(),
    };
    assert!(!has_ended(&conn, &run).unwrap());
    let tx = conn.transaction().unwrap();
    learn_run_end(&tx, "run", 300, "final").unwrap();
    tx.commit().unwrap();
    assert!(has_ended(&conn, &run).unwrap());
    assert!(!has_ended(&conn, &thalamus("run")).unwrap());
    let legacy: (i64, String, i64) = conn
        .query_row(
            "SELECT at_ms,terminal,warm_checked FROM run_end_learned WHERE run_id='run'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(legacy, (400, "legacy".into(), 1));

    let event = RunEvent {
        runner: Runner::Broca {
            run_id: "run",
            session: None,
        },
        ..turn("event", "unused", Kind::Ended)
    };
    let tx = conn.transaction().unwrap();
    assert_eq!(
        record_with_budget_ends(&tx, &event, "fixture", 20, None).unwrap(),
        (RecordOutcome::Inserted, vec![run.clone()])
    );
    let conflicting = RunEvent {
        runner: Runner::Broca {
            run_id: "different-run",
            session: None,
        },
        ..event
    };
    assert_eq!(
        record_with_budget_ends(&tx, &conflicting, "conflict", 21, None).unwrap(),
        (RecordOutcome::SetAside, vec![])
    );
    tx.commit().unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM run_end_learned", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert!(has_ended(&conn, &run).unwrap());
}
