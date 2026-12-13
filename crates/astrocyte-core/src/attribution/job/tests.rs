use super::super::{commit_page, page_needs_commit, MemberSubject, Page, Resolver};
use super::*;
use crate::{store::VmCounter, test_support};
use serde_json::json;

fn fact(id: &str, supersedes: Option<&str>, recorded: i64) -> Value {
    json!({
        "fact_id": id, "subject": {"kind":"job", "job_kind":"worker", "id":"worker-1"},
        "recorded_at_ms": recorded, "effective_from_ms": recorded,
        "started_at_ms": 10, "supersedes": supersedes, "workload":"mason",
        "task":"prefrontal.mason", "project_id":"job-project",
    })
}

fn page(facts: Vec<Value>) -> Page {
    Page {
        facts,
        through: json!(3),
        next: None,
    }
}

fn commit(conn: &Connection, page: &Page) -> bool {
    let tx = conn.unchecked_transaction().unwrap();
    let changed = commit_page(&tx, Publisher::Prefrontal, None, page, 100).unwrap();
    tx.commit().unwrap();
    changed
}

fn key() -> JobKey {
    JobKey {
        job_kind: JobKind::Worker,
        id: "worker-1".into(),
    }
}

#[test]
fn job_fact_head_follows_supersession_not_arrival_or_timestamp_and_revival_clears_end() {
    let conn = test_support::conn();
    let started = fact("started", None, 100);
    let mut ended = fact("ended", Some("started"), 60);
    ended["ended_at_ms"] = json!(60);
    ended["status"] = json!("stopped");
    let end_first = page(vec![ended.clone(), started]);
    assert!(commit(&conn, &end_first));
    let mut resolver = Resolver::default();
    let result = resolver.execution_job(&conn, &key(), 10).unwrap().unwrap();
    assert_eq!(result.fact_id, "ended");
    assert_eq!(result.ended_at_ms, Some(60));
    assert_eq!(result.status.as_deref(), Some("stopped"));
    assert!(!page_needs_commit(&conn, Publisher::Prefrontal, &end_first).unwrap());

    let mut changed_end = ended;
    changed_end["status"] = json!("failed");
    let altered = page(vec![changed_end]);
    assert!(page_needs_commit(&conn, Publisher::Prefrontal, &altered).unwrap());
    assert!(commit(&conn, &altered));
    assert_eq!(
        resolver.execution_job(&conn, &key(), 10).unwrap().unwrap(),
        result
    );
    let reason: String = conn
        .query_row("SELECT reason FROM set_aside_record", [], |r| r.get(0))
        .unwrap();
    assert_eq!(reason, "fact_body_changed");

    assert!(commit(
        &conn,
        &page(vec![fact("revived", Some("ended"), 110)])
    ));
    let result = resolver.execution_job(&conn, &key(), 10).unwrap().unwrap();
    assert_eq!(result.fact_id, "revived");
    assert_eq!(result.started_at_ms, 10);
    assert_eq!(result.ended_at_ms, None);
    assert_eq!(result.status, None);
    assert_eq!(result.attribution.task.as_deref(), Some("prefrontal.mason"));
    let stored: i64 = conn
        .query_row("SELECT count(*) FROM job_fact", [], |r| r.get(0))
        .unwrap();
    assert_eq!(stored, 3);
    for sql in [
        "UPDATE job_fact SET body='{}'",
        "DELETE FROM job_fact",
        "INSERT OR REPLACE INTO job_fact SELECT * FROM job_fact",
    ] {
        assert!(conn.execute(sql, []).is_err(), "allowed {sql}");
    }
}

#[test]
fn job_fact_member_link_and_task_do_not_change_explore_attribution() {
    let conn = test_support::conn();
    let run = json!({
        "fact_id":"run", "subject":{"kind":"run","harness":"broca","run_id":"run-1"},
        "recorded_at_ms":20, "effective_from_ms":20, "project_id":"run-project",
        "job":{"kind":"worker","id":"worker-1"}, "workload":"worker", "task":"work.run",
    });
    assert!(commit(&conn, &page(vec![run, fact("job", None, 10)])));
    let mut resolver = Resolver::default();
    let member = resolver
        .execution_member(&conn, MemberSubject::Run("run-1"), 1)
        .unwrap()
        .unwrap();
    assert_eq!(member.job, Some(key()));
    assert_eq!(member.attribution.task.as_deref(), Some("work.run"));
    let execution = resolver.execution_job(&conn, &key(), 1).unwrap().unwrap();
    assert_eq!(
        execution.attribution.project_id.as_deref(),
        Some("job-project")
    );
    let explore = resolver
        .resolve(&conn, None, None, Some("run-1"), None, Some(1))
        .unwrap();
    assert_eq!(explore.project_id.as_deref(), Some("run-project"));
    assert_eq!(explore.task, None);
    assert!(serde_json::to_value(explore).unwrap().get("task").is_none());
}

fn apply(conn: &Connection, page: &Page) {
    assert!(page_needs_commit(conn, Publisher::Prefrontal, page).unwrap());
    assert!(commit(conn, page));
}

#[test]
fn job_fact_commit_cost_does_not_grow_with_unrelated_history() {
    let measure = |history_rows: i64| {
        let conn = test_support::conn();
        let start = page(vec![fact("started", None, 10)]);
        let end = page(vec![fact("ended", Some("started"), 20)]);
        apply(&conn, &start);
        assert_eq!(
            conn.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < ?1)
             INSERT INTO job_fact(fact_id,job_kind,job_id,body,effective_from_ms,recorded_at_ms)
             SELECT 'unrelated-fact-' || i,'worker','unrelated-job-' || i,'{}',1,1 FROM n",
                [history_rows],
            )
            .unwrap(),
            usize::try_from(history_rows).unwrap()
        );
        let counter = VmCounter::start(&conn);
        apply(&conn, &end);
        counter.steps()
    };
    let small = measure(128);
    let large = measure(1_280);
    println!("job_fact update commit: {small} steps (128 rows), {large} steps (1280 rows)");
    assert!(small > 0);
    assert!(small.abs_diff(large) <= 50, "{small} vs {large} VM steps");
}

#[test]
#[ignore = "requires a disposable VACUUM INTO copy in ASTROCYTE_JOB_FACT_BENCH_STORE"]
fn job_fact_live_store_commit_cost() {
    use crate::store::{initialize_connection, migrate_store, storage_descriptor_at_store};
    use std::time::{Instant, SystemTime, UNIX_EPOCH};

    let path = std::env::var("ASTROCYTE_JOB_FACT_BENCH_STORE").unwrap();
    assert!(std::path::Path::new(&path).is_file());
    let store = cortexkit_store::open_sqlite(&storage_descriptor_at_store(&path)).unwrap();
    migrate_store(&store).unwrap();
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    store.with_conn(|conn| {
        initialize_connection(conn).unwrap();
        let journal_mode: String = conn.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
        let synchronous: i64 = conn.pragma_query_value(None, "synchronous", |row| row.get(0))?;
        assert_eq!(journal_mode, "wal");
        assert!(synchronous >= 2, "benchmark must include FULL durability");
        let inputs = (0..100).map(|sample| {
            let id = format!("bench-{nonce}-{sample}");
            let start_id = format!("{id}-start");
            let mut start = fact(&start_id, None, 10);
            let mut end = fact(&format!("{id}-end"), Some(&start_id), 20);
            start["subject"]["id"] = json!(id);
            end["subject"]["id"] = json!(id);
            end["ended_at_ms"] = json!(20);
            end["status"] = json!("succeeded");
            apply(conn, &page(vec![start]));
            page(vec![end])
        }).collect::<Vec<_>>();
        let mut elapsed = Vec::new();
        for input in &inputs {
            let started = Instant::now();
            apply(conn, input);
            elapsed.push(started.elapsed());
        }
        let first = elapsed[0];
        elapsed.sort_unstable();
        let ms = |time: std::time::Duration| time.as_secs_f64() * 1_000.0;
        println!("100 job_fact update commits, fsync included (ms): first={:.3} median={:.3} p95={:.3} max={:.3}",
            ms(first), ms(elapsed[49]), ms(elapsed[94]), ms(elapsed[99]));
        Ok(())
    }).unwrap();
}
