use super::*;
use crate::attribution::{commit_page, Page, Publisher};
use crate::fact::event_id;
use crate::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
use crate::run_event::{record_run_event, Kind, RunEvent, Runner};
use crate::{store::VmCounter, test_support};
use serde_json::{json, Value};

mod allowance;
#[path = "read/share/tests.rs"]
mod fleet_share;
mod list_v2;
mod regrouping;
mod run_figures;
mod runs_summary;
mod status;
mod turn_calls;

fn write<T>(conn: &Connection, apply: impl FnOnce(&Transaction<'_>) -> T) -> T {
    let tx = conn.unchecked_transaction().unwrap();
    let result = apply(&tx);
    tx.commit().unwrap();
    result
}

fn facts(conn: &Connection, facts: Vec<Value>) {
    write(conn, |tx| {
        commit_page(
            tx,
            Publisher::Prefrontal,
            None,
            &Page {
                facts,
                next: None,
                through: json!(0),
            },
            100,
        )
        .unwrap()
    });
}

fn record(conn: &Connection, key: &str, run: &str, session: &str, kind: Kind, at: i64) {
    write(conn, |tx| {
        let event = RunEvent {
            event_key: key,
            runner: Runner::Broca {
                run_id: run,
                session: Some(session),
            },
            kind,
            session_ref: "fixture-ref",
            epoch: None,
            seq: None,
            at_ms: at,
            terminal: (kind == Kind::Ended).then_some("cancelled"),
            error_class: (kind == Kind::Ended).then_some("Caller.Stop"),
            body: b"fixture",
        };
        record_run_event(tx, &event, key, at).unwrap();
    });
}

fn call(conn: &Connection, runner: &str, producer: &str, name: &str, refs: Value, at: i64) {
    let mut request = json!({
        "producer":producer,"producer_ref":name,"session":"ledger-session",
        "occurred_at_ms":at,"provider":"fixture-provider","model":"fixture-model",
        "charge_basis":"metered_api","measurements":[],
    });
    request
        .as_object_mut()
        .unwrap()
        .extend(refs.as_object().unwrap().clone());
    let flow_ref = request.as_object_mut().unwrap().remove("flow_ref");
    let mut request: EventRecordRequest = serde_json::from_value(request).unwrap();
    request.runner = Some(runner.into());
    request.flow_ref = flow_ref.map(|flow| flow.as_str().unwrap().to_owned());
    write(conn, |tx| {
        record_event_in_tx(tx, &request, at.max(0), DeliveryPath::Read).unwrap();
        drain(tx).unwrap();
    });
}

fn run_fact(id: &str, run: &str, job: Option<&str>, supersedes: Option<&str>) -> Value {
    json!({
        "fact_id":id,"subject":{"kind":"run","harness":"broca","run_id":run},
        "recorded_at_ms":100,"effective_from_ms":100,"supersedes":supersedes,
        "workload":"mason","job":job.map(|id| json!({"kind":"worker","id":id})),
    })
}

fn job_fact(id: &str, job: &str, supersedes: Option<&str>) -> Value {
    json!({
        "fact_id":id,"subject":{"kind":"job","job_kind":"worker","id":job},
        "recorded_at_ms":100,"effective_from_ms":100,"supersedes":supersedes,
        "started_at_ms":50,"workload":"mason","task":"prefrontal.mason",
    })
}

// Decode stored identifiers so assertions can compare wire-visible values.
const DECODED: &str = "WITH execution AS (
    SELECT k.kind,k.name AS id,e.sort_start_ms,e.started_at_ms,e.ended_at_ms,e.ended,e.last_activity_ms,
           e.first_call_ms,e.last_call_ms,e.title,
           (SELECT value FROM summary_value WHERE value_id=e.start_source) AS start_source,
           (SELECT value FROM summary_value WHERE value_id=e.governing_input) AS governing_input,
           (SELECT value FROM summary_value WHERE value_id=e.terminal) AS terminal,
           e.error_class,
           (SELECT value FROM summary_value WHERE value_id=e.alfonso) AS alfonso,
           (SELECT value FROM summary_value WHERE value_id=e.parent_alfonso) AS parent_alfonso,
           (SELECT value FROM summary_value WHERE value_id=e.workload) AS workload,
           (SELECT value FROM summary_value WHERE value_id=e.task) AS task,
           (SELECT value FROM summary_value WHERE value_id=e.project_id) AS project_id,
           (SELECT value FROM summary_value WHERE value_id=e.workspace) AS workspace
    FROM main.execution e JOIN execution_local_id k ON k.local_id=e.execution_id
), execution_key AS (
    SELECT k.kind,k.name AS id,e.sort_start_ms,e.state,e.revision,r.kind AS replaced_by_kind,r.name AS replaced_by_id
    FROM main.execution_key e JOIN execution_local_id k ON k.local_id=e.execution_id
    LEFT JOIN execution_local_id r ON r.local_id=e.replaced_by
), execution_atom AS (
    SELECT k.kind AS runner,k.name AS atom,o.name AS id,a.session,a.run_id,a.session_ref
    FROM main.execution_atom a JOIN execution_local_id k ON k.local_id=a.atom_id
    JOIN execution_local_id o ON o.local_id=a.execution_id
), execution_task AS (
    SELECT w.value AS workload,t.value AS task FROM main.execution_task e
    JOIN summary_value w ON w.value_id=e.workload JOIN summary_value t ON t.value_id=e.task
)";

fn text(conn: &Connection, query: &str) -> Vec<String> {
    conn.prepare(&format!("{DECODED} {query}"))
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn snapshot(conn: &Connection) -> Vec<Vec<Vec<rusqlite::types::Value>>> {
    [
        "execution_key",
        "execution",
        "execution_atom",
        "execution_runner",
        "execution_task",
        "execution_dependency",
    ]
    .into_iter()
    .map(|table| {
        let mut statement = conn
            .prepare(&format!("SELECT * FROM {table} ORDER BY 1,2"))
            .unwrap();
        let width = statement.column_count();
        statement
            .query_map([], |row| (0..width).map(|column| row.get(column)).collect())
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    })
    .collect()
}

#[test]
fn execution_end_first_keeps_fixed_pair_and_late_start_does_not_change_key_revision() {
    let conn = test_support::conn();
    record(&conn, "end", "run", "session", Kind::Ended, 30);
    assert_eq!(text(&conn,"SELECT json_array(sort_start_ms,started_at_ms,start_source,ended_at_ms,terminal,error_class,ended,governing_input) FROM execution"),
        [r#"[30,null,"unknown",30,"cancelled","Caller.Stop",1,"runs"]"#]);
    let original = text(
        &conn,
        "SELECT json_array(kind,id,sort_start_ms,state,revision) FROM execution_key",
    );
    let before = revision(&conn).unwrap();
    record(&conn, "start", "run", "session", Kind::Started, 40);
    assert_eq!(text(&conn,"SELECT json_array(sort_start_ms,started_at_ms,start_source,ended_at_ms,ended,last_activity_ms) FROM execution"),
        [r#"[30,40,"runner",30,1,40]"#]);
    assert_eq!(
        original,
        text(
            &conn,
            "SELECT json_array(kind,id,sort_start_ms,state,revision) FROM execution_key"
        )
    );
    assert_eq!(revision(&conn).unwrap(), before + 1);
}

#[test]
fn execution_regroup_and_split_keep_registered_sort_positions() {
    let conn = test_support::conn();
    record(&conn, "one", "one", "session", Kind::Started, 50);
    record(&conn, "two", "two", "session", Kind::Started, 30);
    facts(
        &conn,
        vec![
            run_fact("join1", "one", Some("job"), None),
            run_fact("join2", "two", Some("job"), None),
        ],
    );
    assert_eq!(text(&conn,"SELECT json_array(kind,id,sort_start_ms,state,replaced_by_id) FROM execution_key ORDER BY kind,id"),
        [r#"["broca","one",50,"retired","job"]"#,r#"["broca","two",30,"retired","job"]"#,
         r#"["worker","job",30,"current",null]"#]);
    record(&conn, "three", "three", "session", Kind::Started, 20);
    facts(&conn, vec![run_fact("join3", "three", Some("job"), None)]);
    assert_eq!(
        text(
            &conn,
            "SELECT json_array(id,sort_start_ms,started_at_ms) FROM execution"
        ),
        [r#"["job",30,20]"#]
    );
    let retired = revision(&conn).unwrap();
    facts(
        &conn,
        vec![
            run_fact("split1", "one", None, Some("join1")),
            run_fact("split2", "two", None, Some("join2")),
            run_fact("split3", "three", None, Some("join3")),
        ],
    );
    assert_eq!(text(&conn,"SELECT json_array(kind,id,sort_start_ms,state,replaced_by_id) FROM execution_key ORDER BY kind,id"),
        [r#"["broca","one",50,"current",null]"#,r#"["broca","three",20,"current",null]"#,
         r#"["broca","two",30,"current",null]"#,r#"["worker","job",30,"retired",null]"#]);
    assert_eq!(revision(&conn).unwrap(), retired + 1);
    let previous = snapshot(&conn);
    write(&conn, |tx| rebuild(tx).unwrap());
    assert_eq!(snapshot(&conn), previous);
}

#[test]
fn execution_system_one_run_calls_list_but_flow_only_does_not() {
    let conn = test_support::conn();
    call(
        &conn,
        "broca",
        "broca",
        "system-one-run",
        json!({"run_ref":"run"}),
        80,
    );
    call(
        &conn,
        "broca",
        "broca",
        "system-one-flow",
        json!({"flow_ref":"flow"}),
        70,
    );
    assert_eq!(text(&conn,"SELECT json_array(kind,id,started_at_ms,start_source,ended,first_call_ms,last_call_ms) FROM execution"),
        [r#"["broca","run",80,"first_call",0,80,80]"#]);
}

#[test]
fn execution_wire_key_uses_runner_specific_handle() {
    for (identity, expected) in [
        (
            Identity::Run(RunId::Broca {
                run_id: "same".into(),
            }),
            json!({"kind":"run","id":{"runner":"broca","run_id":"same"},"computer":"daemon-id"}),
        ),
        (
            Identity::Run(RunId::Thalamus {
                turn_id: "same".into(),
            }),
            json!({"kind":"run","id":{"runner":"thalamus","turn_id":"same"},"computer":"daemon-id"}),
        ),
        (
            Identity::Job(JobKey {
                job_kind: JobKind::Seat,
                id: "attempt_1".into(),
            }),
            json!({"kind":"job","id":{"job_kind":"seat","id":"attempt_1"},"computer":"daemon-id"}),
        ),
    ] {
        let key = Key {
            computer: "daemon-id".into(),
            identity,
        };
        assert_eq!(serde_json::to_value(&key).unwrap(), expected);
        assert_eq!(serde_json::from_value::<Key>(expected).unwrap(), key);
    }
}

fn fixture(source: &str) -> Vec<Value> {
    let reply: Value = serde_json::from_str(source).unwrap();
    reply["result"]["facts"].as_array().unwrap().clone()
}

macro_rules! prefrontal_fixture {
    ($name:literal) => {
        fixture(include_str!(concat!(
            "../../../astrocyte-module/test-vectors/attribution-facts-v2/",
            $name,
            ".json"
        )))
    };
}

#[test]
fn execution_prefrontal_worker_follow_up_retry_and_seat_attempts() {
    let conn = test_support::conn();
    facts(&conn, prefrontal_fixture!("mason-follow-up"));
    record(
        &conn,
        "initial",
        "run_mason_initial",
        "alfonso:bg_mason_sample",
        Kind::Started,
        103,
    );
    // The follow-up has no run fact yet but already matches its session's job.
    record(
        &conn,
        "follow-up",
        "run_new_follow_up",
        "alfonso:bg_mason_sample",
        Kind::Started,
        110,
    );
    assert_eq!(text(&conn, "SELECT id FROM execution"), ["bg_mason_sample"]);
    assert_eq!(
        text(
            &conn,
            "SELECT atom || ':' || id FROM execution_atom ORDER BY atom"
        ),
        [
            "run_mason_initial:bg_mason_sample",
            "run_new_follow_up:bg_mason_sample"
        ]
    );

    let conn = test_support::conn();
    facts(&conn, prefrontal_fixture!("worker-retry"));
    record(
        &conn,
        "first",
        "run_worker_first",
        "first",
        Kind::Started,
        150,
    );
    record(
        &conn,
        "retry",
        "run_worker_retry",
        "retry",
        Kind::Started,
        180,
    );
    assert_eq!(
        text(&conn, "SELECT id FROM execution ORDER BY id"),
        ["bg_worker_first", "bg_worker_retry"]
    );
    assert_eq!(
        text(
            &conn,
            "SELECT atom || ':' || id FROM execution_atom ORDER BY atom"
        ),
        [
            "run_worker_first:bg_worker_first",
            "run_worker_retry:bg_worker_retry"
        ]
    );

    let conn = test_support::conn();
    facts(&conn, prefrontal_fixture!("athena-seat"));
    let mut second_attempt = job_fact("second-seat", "attempt_second", None);
    second_attempt["subject"]["job_kind"] = json!("seat");
    second_attempt["workload"] = json!("athena_seat");
    facts(&conn, vec![second_attempt]);
    record(
        &conn,
        "seat",
        "run_seat_sample",
        "alfonso:seat_sample",
        Kind::Started,
        130,
    );
    assert_eq!(text(&conn,"SELECT json_array(kind,id,started_at_ms,start_source,workload,task,project_id) FROM execution ORDER BY id"),
        [r#"["seat","attempt_attribution_sample",100,"job","athena_seat","prefrontal.athena.classifier","fixture-project"]"#,
         r#"["seat","attempt_second",50,"job","athena_seat","prefrontal.mason",null]"#]);
    assert_eq!(
        text(&conn, "SELECT id FROM execution_atom"),
        ["attempt_attribution_sample"]
    );
}

#[test]
fn execution_sidekick_attribution_and_rebuild_match_in_all_input_orders() {
    for order in [[0, 1, 2], [1, 2, 0], [2, 0, 1]] {
        let conn = test_support::conn();
        for input in order {
            match input {
                0 => {
                    record(
                        &conn,
                        "lane-two",
                        "run_lane_two",
                        "alfonso:sidekick-lane-two",
                        Kind::Started,
                        160,
                    );
                    record(
                        &conn,
                        "lane-one",
                        "run_lane_one",
                        "alfonso:sidekick-lane-one",
                        Kind::Started,
                        140,
                    );
                }
                1 => facts(&conn, prefrontal_fixture!("sidekick-lanes")),
                _ => {
                    // Billing alone puts lane two first. The earlier lane-one
                    // start, whenever it arrives, makes lane one win the task.
                    call(
                        &conn,
                        "broca",
                        "broca",
                        "call-two",
                        json!({"run_ref":"run_lane_two"}),
                        165,
                    );
                    call(
                        &conn,
                        "broca",
                        "broca",
                        "call-one",
                        json!({"run_ref":"run_lane_one"}),
                        175,
                    );
                }
            }
        }
        assert_eq!(text(&conn,"SELECT json_array(id,alfonso,parent_alfonso,workload,task,first_call_ms,last_call_ms,ended,terminal) FROM execution"),
            [r#"["sk_attribution_sample","fixture-agent","fixture-agent","sidekick","prefrontal.sidekick.explore",165,175,1,"succeeded"]"#]);
        assert_eq!(
            text(
                &conn,
                "SELECT task FROM execution_task WHERE workload='sidekick' ORDER BY task"
            ),
            ["prefrontal.sidekick.explore", "prefrontal.sidekick.map"]
        );
        let previous = snapshot(&conn);
        let previous_revision = revision(&conn).unwrap();
        write(&conn, |tx| rebuild(tx).unwrap());
        assert_eq!(snapshot(&conn), previous);
        assert_eq!(revision(&conn).unwrap(), previous_revision);
        write(&conn, |tx| {
            tx.execute_batch(
                "DELETE FROM execution; DELETE FROM execution_runner; DELETE FROM execution_task;",
            )
            .unwrap();
            rebuild(tx).unwrap();
        });
        assert_eq!(snapshot(&conn), previous);
    }
}

fn payer_link(
    conn: &Connection,
    event: &str,
    attempt: &str,
    turn: &str,
    session: &str,
    raw_run: &str,
) {
    write(conn, |tx| {
        tx.execute("INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,provider,model,auth_selection)
            VALUES(?1,1,'fixture','pi',?2,'main',50,'fixture-provider','fixture-model','fixture-auth')",params![attempt,session]).unwrap();
        let event = event_id("pi", None, event).unwrap();
        tx.execute(
            "INSERT INTO thalamus_payer_call_identity VALUES(?1,?2)",
            params![attempt, event],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO thalamus_payer_run_link VALUES(?1,?2,?3)",
            params![attempt, turn, raw_run],
        )
        .unwrap();
        drain(tx).unwrap();
    });
}

#[test]
fn execution_thalamus_payer_turns_use_session_ref_not_the_colliding_run_id() {
    let conn = test_support::conn();
    let session_fact = |id: &str, session: &str, job: &str| {
        json!({
            "fact_id":id,"subject":{"kind":"session","runner":"thalamus-harness","harness":"pi","session":session},
            "recorded_at_ms":100,"effective_from_ms":100,"workload":"mason","project_id":job,
            "job":{"kind":"worker","id":job},
        })
    };
    payer_link(
        &conn,
        "call-one",
        "attempt-one",
        "turn-one",
        "session-one",
        "same-run",
    );
    assert!(text(&conn, "SELECT id FROM execution").is_empty());
    call(
        &conn,
        "thalamus",
        "pi",
        "call-one",
        json!({"run_ref":"same-run"}),
        50,
    );
    call(
        &conn,
        "thalamus",
        "pi",
        "call-two",
        json!({"run_ref":"same-run"}),
        70,
    );
    payer_link(
        &conn,
        "call-two",
        "attempt-two",
        "turn-two",
        "session-two",
        "same-run",
    );
    assert_eq!(text(&conn,"SELECT json_array(id,started_at_ms,start_source,ended,terminal) FROM execution ORDER BY id"),
        [r#"["turn-one",50,"first_call",0,null]"#,r#"["turn-two",70,"first_call",0,null]"#]);
    facts(
        &conn,
        vec![
            session_fact("one", "session-one", "job-one"),
            session_fact("two", "session-two", "job-two"),
            run_fact("three", "same-run", Some("job-broca"), None),
        ],
    );
    record(
        &conn,
        "broca-start",
        "same-run",
        "irrelevant",
        Kind::Started,
        40,
    );
    assert_eq!(text(&conn,"SELECT json_array(runner,atom,id,session,run_id) FROM execution_atom ORDER BY runner,atom"),
        [r#"["broca","same-run","job-broca","irrelevant","same-run"]"#,
         r#"["thalamus","turn-one","job-one","session-one","same-run"]"#,
         r#"["thalamus","turn-two","job-two","session-two","same-run"]"#]);
    assert_eq!(text(&conn,"SELECT json_array(id,started_at_ms,start_source,project_id) FROM execution ORDER BY id"),
        [r#"["job-broca",40,"runner",null]"#,r#"["job-one",50,"first_call","job-one"]"#,
         r#"["job-two",70,"first_call","job-two"]"#]);
    // A competing claim invalidates the previously listed turn, not the other
    // session or the identically named Model Runner run.
    payer_link(
        &conn,
        "call-one",
        "conflict",
        "different-turn",
        "session-one",
        "same-run",
    );
    assert_eq!(
        text(&conn, "SELECT id FROM execution ORDER BY id"),
        ["job-broca", "job-two"]
    );
    assert_eq!(text(&conn,"SELECT id FROM execution_key WHERE state='retired' AND replaced_by_kind IS NULL ORDER BY id"),["job-one","turn-one"]);
}

#[test]
fn execution_payer_native_session_can_gain_its_bound_reference_later() {
    use cortexkit_role_llm_runner::{session_ref, SessionIdentity};
    let conn = test_support::conn();
    let runner = "thalamus-harness";
    let reference = session_ref(&SessionIdentity {
        runner,
        harness: "pi",
        session: "binding",
    });
    facts(
        &conn,
        vec![json!({
            "fact_id":"bound","subject":{"kind":"session","runner":runner,"harness":"pi","session":"binding"},
            "recorded_at_ms":100,"effective_from_ms":100,"workload":"mason",
            "job":{"kind":"worker","id":"job"},
        })],
    );
    payer_link(&conn, "call", "attempt", "turn", "native", "same-run");
    call(&conn, "thalamus", "pi", "call", json!({}), 50);
    assert_eq!(text(&conn, "SELECT id FROM execution"), ["turn"]);
    write(&conn, |tx| {
        crate::attribution::append_aliases(tx, runner, "pi", "native", &[&reference]).unwrap()
    });
    assert_eq!(text(&conn, "SELECT id FROM execution"), ["job"]);
    assert_eq!(
        text(&conn, "SELECT session_ref FROM execution_atom"),
        [reference]
    );
}

#[test]
fn execution_attribution_resolves_placement_at_fixed_sort_time() {
    let conn = test_support::conn();
    record(&conn, "end", "run", "session", Kind::Ended, 60);
    let mut run = run_fact("owner", "run", None, None);
    run["project_id"] = json!("project");
    facts(&conn, vec![run]);
    record(&conn, "start", "run", "session", Kind::Started, 40);
    // Both placements arrive after the corrected start. Only the later one
    // is in force at the fixed sort time of 60.
    write(&conn, |tx| {
        commit_page(tx, Publisher::Entorhinal, None, &Page {
        facts: vec![
            json!({"fact_id":"before","project_id":"project","workspace_id":"before","effective_from_ms":20,"recorded_at_ms":100}),
            json!({"fact_id":"at-sort","project_id":"project","workspace_id":"at-sort","effective_from_ms":50,"recorded_at_ms":110}),
        ], next:None, through:json!(0),
    },110).unwrap()
    });
    assert_eq!(
        text(
            &conn,
            "SELECT json_array(workspace,sort_start_ms,started_at_ms) FROM execution"
        ),
        [r#"["at-sort",60,40]"#]
    );
}

#[test]
fn execution_commit_vm_steps_do_not_grow_with_unrelated_rows() {
    let measure = |history: i64| {
        let conn = test_support::conn();
        let unrelated = (0..history)
            .map(|i| job_fact(&format!("fact-{i}"), &format!("job-{i}"), None))
            .collect();
        facts(&conn, unrelated);
        for i in 0..history {
            let atom = format!("atom-{i}");
            record(&conn, &atom, &atom, &atom, Kind::Started, i);
        }
        record(&conn, "started", "target", "session", Kind::Started, 100);
        facts(&conn, vec![job_fact("original", "target-job", None)]);
        let counter = VmCounter::start(&conn);
        record(&conn, "ended", "target", "session", Kind::Ended, 200);
        let event = counter.steps();
        let counter = VmCounter::start(&conn);
        let mut end = job_fact("finished", "target-job", Some("original"));
        end["ended_at_ms"] = json!(200);
        end["status"] = json!("succeeded");
        facts(&conn, vec![end]);
        (event, counter.steps())
    };
    let small = measure(128);
    let large = measure(1280);
    println!("(event, job fact) SQLite VM steps: {small:?} at 128; {large:?} at 1280");
    assert!(small.0 > 0 && small.1 > 0);
    assert!(small.0.abs_diff(large.0) <= 50 && small.1.abs_diff(large.1) <= 50);
}
