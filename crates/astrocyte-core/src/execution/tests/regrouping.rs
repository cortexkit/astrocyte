use super::*;

type SortPair = (i64, String, String);

fn pair(at: i64, kind: &str, id: &str) -> SortPair {
    (at, kind.into(), id.into())
}

fn page(conn: &Connection, after: Option<&SortPair>) -> Vec<SortPair> {
    let order = "ORDER BY sort_start_ms DESC,kind DESC,id DESC LIMIT 2";
    let (filter, params): (&str, &[&dyn rusqlite::ToSql]) = match after {
        Some((at, kind, id)) => ("WHERE (sort_start_ms,kind,id)<(?1,?2,?3)", &[at, kind, id]),
        None => ("", &[]),
    };
    conn.prepare(&format!(
        "{DECODED} SELECT sort_start_ms,kind,id FROM execution {filter} {order}"
    ))
    .unwrap()
    .query_map(params, |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

fn job(id: &str) -> JobKey {
    JobKey {
        job_kind: JobKind::Worker,
        id: id.into(),
    }
}

fn run(id: &str) -> Identity {
    Identity::Run(RunId::Broca { run_id: id.into() })
}

fn retired_run(id: &str, replacement: &JobKey) -> RetiredKey {
    RetiredKey {
        key: run(id),
        replaced_by: Some(Identity::Job(replacement.clone())),
    }
}

#[test]
fn execution_regrouping_page_revision_is_exclusive() {
    let conn = test_support::conn();
    let owner = job("job");
    record(&conn, "first", "first", "session", Kind::Started, 90);
    let before_retirement = revision(&conn).unwrap();
    facts(&conn, vec![run_fact("join", "first", Some("job"), None)]);
    let after_retirement = revision(&conn).unwrap();
    assert_eq!(
        retired_since(&conn, before_retirement).unwrap(),
        [retired_run("first", &owner)]
    );
    assert!(retired_since(&conn, after_retirement).unwrap().is_empty());
}

#[test]
fn execution_regrouping_walk_keeps_unmoved_keys_and_fixed_pairs_in_both_orders() {
    for job_fact_first in [false, true] {
        let conn = test_support::conn();
        let owner = job("job");
        for (id, at) in [("top", 120), ("first", 100), ("second", 80), ("tail", 70)] {
            record(&conn, id, id, "session", Kind::Started, at);
        }
        record(&conn, "end", "middle", "session", Kind::Ended, 90);
        if job_fact_first {
            facts(&conn, vec![job_fact("own", "job", None)]);
            assert!(replaces(&conn, &owner).unwrap().is_empty());
            assert_eq!(
                text(&conn, "SELECT id FROM execution ORDER BY id"),
                ["first", "job", "middle", "second", "tail", "top"]
            );
        }
        let page_revision = revision(&conn).unwrap();
        let first = page(&conn, None);
        assert_eq!(
            first,
            [pair(120, "broca", "top"), pair(100, "broca", "first")]
        );

        facts(&conn, vec![run_fact("join1", "first", Some("job"), None)]);
        assert_eq!(replaces(&conn, &owner).unwrap(), [run("first")]);
        if !job_fact_first {
            facts(&conn, vec![job_fact("own", "job", None)]);
            assert_eq!(
                page(&conn, None),
                [pair(120, "broca", "top"), pair(100, "worker", "job")]
            );
        }
        facts(&conn, vec![run_fact("join2", "second", Some("job"), None)]);
        facts(&conn, vec![run_fact("join3", "direct", Some("job"), None)]);
        record(&conn, "direct", "direct", "session", Kind::Started, 60);
        record(&conn, "late-start", "middle", "session", Kind::Started, 10);
        assert_eq!(
            text(
                &conn,
                "SELECT started_at_ms || ':' || sort_start_ms FROM execution WHERE id='middle'"
            ),
            ["10:90"]
        );
        assert_eq!(
            replaces(&conn, &owner).unwrap(),
            [run("first"), run("second")]
        );
        let retired = [retired_run("first", &owner), retired_run("second", &owner)];
        assert_eq!(retired_since(&conn, page_revision).unwrap(), retired);
        let job_sort = if job_fact_first { "50" } else { "100" };
        assert_eq!(
            text(
                &conn,
                "SELECT CAST(sort_start_ms AS TEXT) FROM execution WHERE id='job'"
            ),
            [job_sort]
        );

        let second = page(&conn, first.last());
        assert_eq!(
            second,
            [pair(90, "broca", "middle"), pair(70, "broca", "tail")]
        );
        let previous = snapshot(&conn);
        write(&conn, |tx| rebuild(tx).unwrap());
        assert_eq!(snapshot(&conn), previous);
        assert_eq!(retired_since(&conn, page_revision).unwrap(), retired);
        let third = page(&conn, second.last());
        if job_fact_first {
            assert_eq!(third, [pair(50, "worker", "job")]);
        } else {
            assert!(third.is_empty());
        }
    }
}

fn session_fact(id: &str, owner: Option<&str>, supersedes: Option<&str>) -> Value {
    json!({
        "fact_id":id,"subject":{"kind":"session","runner":"broca","harness":"broca","session":"members"},
        "recorded_at_ms":100,"effective_from_ms":100,"supersedes":supersedes,
        "workload":"mason","job":owner.map(|id| json!({"kind":"worker","id":id})),
    })
}

#[test]
fn execution_regrouping_vm_steps_scale_with_members_moved() {
    let owner = job("job");
    let measure = |n: usize| {
        let conn = test_support::conn();
        for i in 0..n {
            let id = format!("member-{i}");
            record(&conn, &id, &id, "members", Kind::Started, 80);
        }
        let counter = VmCounter::start(&conn);
        facts(&conn, vec![session_fact("join", Some("job"), None)]);
        let grouping = counter.steps();
        assert_eq!(replaces(&conn, &owner).unwrap().len(), n);
        assert_eq!(text(&conn, "SELECT id FROM execution"), ["job"]);

        // Measure the cost of recomputing a job that retains its existing members.
        record(&conn, "late", "late", "other", Kind::Started, 70);
        let counter = VmCounter::start(&conn);
        facts(&conn, vec![run_fact("add", "late", Some("job"), None)]);
        let absorb_one = counter.steps();
        assert_eq!(replaces(&conn, &owner).unwrap().len(), n + 1);

        let counter = VmCounter::start(&conn);
        facts(&conn, vec![session_fact("split", None, Some("join"))]);
        let splitting = counter.steps();
        assert_eq!(replaces(&conn, &owner).unwrap(), [run("late")]);
        assert_eq!(text(&conn, "SELECT id FROM execution").len(), n + 1);

        println!("{n} members: SQLite VM steps grouping {grouping}, splitting {splitting}, absorbing one {absorb_one}");
        (grouping, splitting)
    };
    let one = measure(1);
    let ten = measure(10);
    let hundred = measure(100);
    for (one, ten, hundred) in [(one.0, ten.0, hundred.0), (one.1, ten.1, hundred.1)] {
        assert!(one > 0 && one < ten && ten < hundred);
        let small_slope = (ten - one) / 9;
        let large_slope = (hundred - ten) / 90;
        assert!(
            small_slope.abs_diff(large_slope) <= small_slope / 4,
            "VM steps per extra member grew from {small_slope} to {large_slope}"
        );
    }
}

#[test]
fn execution_regrouping_reports_only_current_replacement_and_restores_the_lone_key() {
    for own_fact in [false, true] {
        let conn = test_support::conn();
        let original = job("original");
        let next = job("next");
        record(&conn, "end", "run", "session", Kind::Ended, 80);
        let first = page(&conn, None);
        assert_eq!(first, [pair(80, "broca", "run")]);
        let page_revision = revision(&conn).unwrap();
        facts(&conn, vec![run_fact("join", "run", Some("original"), None)]);
        if own_fact {
            facts(&conn, vec![job_fact("own", "original", None)]);
        }
        assert_eq!(
            retired_since(&conn, page_revision).unwrap(),
            [retired_run("run", &original)]
        );

        facts(
            &conn,
            vec![run_fact("move", "run", Some("next"), Some("join"))],
        );
        assert!(replaces(&conn, &original).unwrap().is_empty());
        assert_eq!(replaces(&conn, &next).unwrap(), [run("run")]);
        let original_retired = RetiredKey {
            key: Identity::Job(original),
            replaced_by: None,
        };
        let next_retired = RetiredKey {
            key: Identity::Job(next.clone()),
            replaced_by: None,
        };
        let mut expected = vec![retired_run("run", &next)];
        if !own_fact {
            expected.push(original_retired.clone());
        }
        assert_eq!(retired_since(&conn, page_revision).unwrap(), expected);

        record(&conn, "late-start", "run", "session", Kind::Started, 20);
        facts(&conn, vec![run_fact("split", "run", None, Some("move"))]);
        assert!(replaces(&conn, &next).unwrap().is_empty());
        if own_fact {
            assert_eq!(
                page(&conn, None),
                [pair(80, "worker", "original"), first[0].clone()]
            );
            assert_eq!(retired_since(&conn, page_revision).unwrap(), [next_retired]);
        } else {
            assert_eq!(page(&conn, None), first);
            assert_eq!(
                retired_since(&conn, page_revision).unwrap(),
                [original_retired, next_retired]
            );
        }
        assert_eq!(
            text(
                &conn,
                "SELECT state FROM execution_key WHERE kind='broca' AND id='run'"
            ),
            ["current"]
        );
        assert_eq!(
            text(&conn, "SELECT CAST(count(*) AS TEXT) FROM execution_key"),
            ["3"]
        );
    }
}
