use super::*;
use crate::report::{AtomMaintenance, SummaryMaintenance};
use crate::runs::{self, ListRequest};

const HOUR: i64 = 3_600_000;

fn rebuild_hours(conn: &Connection) {
    let mut maintenance = SummaryMaintenance::default();
    for _ in 0..30 {
        if maintenance.read_chunk(conn, 100).unwrap() {
            write(conn, |tx| maintenance.publish(tx, 100).unwrap());
        } else if !maintenance.has_pending() {
            let mut atoms = AtomMaintenance::default();
            for _ in 0..60 {
                if atoms.read_chunk(conn).unwrap() {
                    assert!(write(conn, |tx| atoms.publish(tx).unwrap()));
                } else if !atoms.has_pending() {
                    return;
                }
            }
            panic!("atom rebuild did not finish");
        }
    }
    panic!("hour rebuild did not finish");
}

fn read(conn: &Connection, kind: &str, id: &str, range: (i64, i64)) -> RecordedFigures {
    let key = Identity::from_storage(kind, id.to_owned()).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    figures(&tx, &key, Some(range)).unwrap()
}

#[test]
fn atom_figures_sum_members_and_split_boundary_hours_without_cutting_at_the_end() {
    let conn = test_support::conn();
    let at = -HOUR / 2;
    let mut ended_job = job_fact("ended", "job", None);
    ended_job["ended_at_ms"] = json!(75);
    ended_job["status"] = json!("succeeded");
    facts(
        &conn,
        vec![
            run_fact("first", "a", Some("job"), None),
            run_fact("second", "b", Some("job"), None),
            ended_job,
        ],
    );
    record(&conn, "a-end", "a", "session", Kind::Ended, 0);
    for (name, atom, at, model, input) in [
        ("left", "a", Some(at - 1), "m1", 1),
        ("first", "a", Some(at), "m1", 10),
        ("full", "b", Some(HOUR / 2), "m2", 100),
        ("last", "a", Some(HOUR + HOUR / 4 - 1), "m1", 1_000),
        ("right", "b", Some(HOUR + HOUR / 4), "m2", 10_000),
        ("undated", "b", None, "m2", 100_000),
    ] {
        call(
            &conn,
            "broca",
            "broca",
            name,
            json!({
                "run_ref":atom,"occurred_at_ms":at,"model":model,
                "measurements":[
                    {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":input,"quantity_exponent":0},
                    {"role":"output","unit":"token","kind":"billed","source":"fixture","quantity_units":2,"quantity_exponent":0},
                    {"role":"reasoning","unit":"token","kind":"billed","source":"fixture","quantity_units":3,"quantity_exponent":0},
                    {"role":"cache_write","unit":"token_cache_1h","kind":"billed","source":"fixture","quantity_units":4,"quantity_exponent":0}
                ]
            }),
            at.unwrap_or(200),
        );
    }
    // A System One call carrying a Model Runner run handle belongs to that run.
    call(
        &conn,
        "broca",
        "system-one",
        "classify",
        json!({"run_ref":"a"}),
        1,
    );
    let range = (at, HOUR + HOUR / 4);
    let live = read(&conn, "worker", "job", range);
    assert_eq!(
        text(
            &conn,
            "SELECT CAST(ended_at_ms AS TEXT) FROM execution WHERE kind='worker' AND id='job'"
        ),
        ["75"]
    );
    let in_range = live.range.as_ref().unwrap();
    assert_eq!(in_range.total.calls, 4);
    assert_eq!(in_range.total.tokens().unwrap().counts.input, Some(1_110));
    assert_eq!(in_range.total.tokens().unwrap().counts.output, Some(15));
    assert_eq!(in_range.total.tokens().unwrap().cache_write_1h, Some(12));
    assert_eq!(in_range.total.pending_measurements, 12);
    assert_eq!(
        in_range.models[&(Some("fixture-provider".into()), Some("m1".into()))].calls,
        2
    );
    assert_eq!(live.whole.total.calls, 7);
    assert_eq!(
        live.whole.total.tokens().unwrap().counts.input,
        Some(111_111)
    );
    assert_eq!(read(&conn, "broca", "a", range).whole.total.calls, 0);

    rebuild_hours(&conn);
    assert_eq!(
        text(
            &conn,
            "SELECT DISTINCT k.kind||':'||k.name AS atom FROM summary_atom_cell c
             JOIN execution_local_id k ON k.local_id=c.atom_id ORDER BY atom"
        ),
        ["broca:a", "broca:b"]
    );
    assert_eq!(read(&conn, "worker", "job", range), live);
    let key = Identity::from_storage("worker", "job".into()).unwrap();
    let whole_only = figures(&conn, &key, None).unwrap();
    assert_eq!(whole_only.whole, live.whole);
    assert!(whole_only.range.is_none());

    // A membership correction moves existing cells without rebuilding an hour.
    facts(&conn, vec![run_fact("split", "b", None, Some("second"))]);
    assert!(text(&conn, "SELECT hour_number FROM summary_dirty_hour").is_empty());
    assert_eq!(read(&conn, "worker", "job", range).whole.total.calls, 4);
    assert_eq!(read(&conn, "broca", "b", range).whole.total.calls, 3);
}

#[test]
fn atom_figures_keep_recorded_adjustments_and_plan_coverage_separate() {
    let conn = test_support::conn();
    for (name, basis) in [
        ("api", "metered_api"),
        ("covered", "subscription_included"),
        ("declined", "unknown"),
    ] {
        call(
            &conn,
            "broca",
            "broca",
            name,
            json!({
                "run_ref":"run","charge_basis":basis,
                "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":5,"quantity_exponent":0}]
            }),
            1,
        );
    }
    write(&conn, |tx| {
        tx.execute("UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE producer_ref IN ('api','covered')", []).unwrap();
        tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
            SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',100,1,9,'unknown','fixture',100,'{}','pricing_pass',100 FROM usage_event WHERE producer_ref='api'", []).unwrap();
        tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,origin,recorded_at_ms)
            SELECT event_key,'input','token',1,'covered','subscription_included',1,'USD',0,'pricing_pass',1 FROM usage_event WHERE producer_ref='covered'", []).unwrap();
    });
    rebuild_hours(&conn);
    let range = (0, HOUR);
    assert_eq!(
        read(&conn, "broca", "run", range).whole.total.cost,
        BTreeMap::from([("USD".into(), 100)])
    );
    // The correction was posted later, but it belongs to the call's hour.
    conn.execute("INSERT INTO adjustment(adjustment_id,event_key,currency,amount_nanos,reason,occurred_at_ms,recorded_at_ms,origin)
        SELECT 'refund',event_key,'USD',-30,'refund',?1,?1,'correction_ingest' FROM usage_event WHERE producer_ref='api'", [2 * HOUR]).unwrap();
    let dirty = read(&conn, "broca", "run", range);
    assert_eq!(
        text(
            &conn,
            "SELECT CAST(hour_number AS TEXT) FROM summary_dirty_hour"
        ),
        ["0"]
    );
    assert_eq!(
        text(
            &conn,
            "SELECT CAST(hour_number AS TEXT) FROM summary_atom_dirty_hour"
        ),
        ["0"]
    );
    assert_eq!(dirty.whole.total.cost, BTreeMap::from([("USD".into(), 70)]));
    assert_eq!(dirty.whole.total.covered_by_plan_calls, 1);
    assert_eq!(dirty.whole.total.unpriced_measurements, 1);
    assert_eq!(dirty.whole.total.pending_measurements, 0);
    assert_eq!(dirty.whole.total.tokens().unwrap().counts.input, Some(15));
    assert_eq!(dirty.range.as_ref().unwrap(), &dirty.whole);
    rebuild_hours(&conn);
    assert_eq!(read(&conn, "broca", "run", range), dirty);
}

#[test]
fn atom_figures_new_call_invalidates_an_already_built_hour() {
    let conn = test_support::conn();
    let record = |name| call(&conn, "broca", "broca", name, json!({"run_ref":"run"}), 1);
    record("first");
    rebuild_hours(&conn);
    let range = (0, HOUR);
    assert_eq!(read(&conn, "broca", "run", range).whole.total.calls, 1);

    record("second");
    let live = read(&conn, "broca", "run", range);
    assert_eq!(
        live.whole.total.calls, 2,
        "the stale atom cell must not hide a new call"
    );
    assert_eq!(
        text(
            &conn,
            "SELECT CAST(hour_number AS TEXT) FROM summary_dirty_hour"
        ),
        ["0"]
    );
    assert_eq!(
        text(
            &conn,
            "SELECT CAST(hour_number AS TEXT) FROM summary_atom_dirty_hour"
        ),
        ["0"]
    );
    rebuild_hours(&conn);
    assert_eq!(read(&conn, "broca", "run", range), live);
}

fn mirror(conn: &Connection, attempt: &str) {
    conn.execute("INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,provider,model,auth_selection)
        VALUES(?1,1,'fixture','pi','native','main',10,'fixture-provider','fixture-model','fixture-auth')", [attempt]).unwrap();
}

fn fill_link(conn: &Connection, attempt: &str, turn: &str, name: &str) {
    write(conn, |tx| {
        tx.execute(
            "INSERT INTO thalamus_payer_call_identity VALUES(?1,?2)",
            params![attempt, event_id("pi", None, name).unwrap()],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO thalamus_payer_run_link VALUES(?1,?2,'raw-run')",
            params![attempt, turn],
        )
        .unwrap();
        drain(tx).unwrap();
    });
}

#[test]
fn atom_figures_payer_fill_moves_each_call_once_and_fences_in_flight_builds() {
    let conn = test_support::conn();
    for attempt in [
        "mirror-head",
        "mirror-agreement",
        "mirror-conflict",
        "mirror-worker",
    ] {
        mirror(&conn, attempt);
    }
    // The payer mirror had already advanced past these rows before it could read their links.
    conn.execute(
        "INSERT INTO thalamus_payer_cursor(singleton,incarnation,through_seq) VALUES(1,'fixture',4)",
        [],
    )
    .unwrap();
    call(
        &conn,
        "thalamus",
        "pi",
        "head",
        json!({"run_ref":"raw-run"}),
        -1,
    );
    call(
        &conn,
        "thalamus",
        "pi",
        "worker",
        json!({"run_ref":"raw-run"}),
        HOUR,
    );
    rebuild_hours(&conn);
    let earlier = || {
        text(&conn, "SELECT e.producer_ref FROM execution_call_atom a JOIN usage_event e USING(event_key) WHERE e.runner='thalamus' AND a.atom IS NULL ORDER BY e.producer_ref")
    };
    let range = (-HOUR, 2 * HOUR);
    assert_eq!(earlier(), ["head", "worker"]);
    assert_eq!(read(&conn, "thalamus", "turn", range).whole.total.calls, 0);
    assert!(text(&conn, "SELECT atom_id FROM summary_atom_cell").is_empty());

    // A ledger write has already queued this negative hour. Merely queuing it
    // again when the link lands would let the old in-flight build clear it.
    call(&conn, "broca", "broca", "unrelated", json!({}), -2);
    let mut build = AtomMaintenance::default();
    assert!(!build.read_chunk(&conn).unwrap());
    assert!(build.read_chunk(&conn).unwrap());
    let summary_hours = || {
        text(
            &conn,
            "SELECT printf('%d:%d:%d',hour_number,revision,built_revision)
        FROM summary_hour ORDER BY hour_number",
        )
    };
    let summary_queue = || {
        text(
            &conn,
            "SELECT CAST(hour_number AS TEXT) FROM summary_dirty_hour ORDER BY hour_number",
        )
    };
    let summary_before = (summary_hours(), summary_queue());
    let v1 = || {
        serde_json::to_value(
            runs::list(
                &conn,
                &ListRequest {
                    from_ms: range.0,
                    to_ms: range.1,
                    harness: None,
                    limit: None,
                    after: None,
                },
            )
            .unwrap(),
        )
        .unwrap()
    };
    let sessions = v1();
    fill_link(&conn, "mirror-head", "turn", "head");
    fill_link(&conn, "mirror-agreement", "turn", "head");
    fill_link(&conn, "mirror-worker", "worker-turn", "worker");
    assert!(!write(&conn, |tx| build.publish(tx).unwrap()));
    assert_eq!((summary_hours(), summary_queue()), summary_before);
    assert_eq!(summary_queue(), ["-1"]);
    assert_eq!(
        text(
            &conn,
            "SELECT CAST(hour_number AS TEXT) FROM summary_atom_dirty_hour ORDER BY hour_number"
        ),
        ["-1", "1"]
    );
    assert!(earlier().is_empty());
    let dirty_head = read(&conn, "thalamus", "turn", range);
    let dirty_worker = read(&conn, "thalamus", "worker-turn", range);
    assert_eq!(dirty_head.whole.total.calls, 1);
    assert_eq!(dirty_worker.whole.total.calls, 1);
    assert_eq!(dirty_head.range.as_ref().unwrap().total.calls, 1);
    assert_eq!(dirty_worker.range.as_ref().unwrap().total.calls, 1);

    rebuild_hours(&conn);
    assert!(earlier().is_empty());
    assert_eq!(read(&conn, "thalamus", "turn", range), dirty_head);
    assert_eq!(read(&conn, "thalamus", "worker-turn", range), dirty_worker);
    assert_eq!(v1(), sessions);

    fill_link(&conn, "mirror-conflict", "another-turn", "head");
    for rebuild in [false, true] {
        if rebuild {
            rebuild_hours(&conn);
        }
        assert_eq!(earlier(), ["head"]);
        assert_eq!(read(&conn, "thalamus", "turn", range).whole.total.calls, 0);
        assert_eq!(
            read(&conn, "thalamus", "another-turn", range)
                .whole
                .total
                .calls,
            0
        );
        assert_eq!(read(&conn, "thalamus", "worker-turn", range), dirty_worker);
        assert_eq!(v1(), sessions);
    }
    assert_eq!(
        text(
            &conn,
            "SELECT k.kind||':'||k.name FROM summary_atom_cell c
              JOIN execution_local_id k ON k.local_id=c.atom_id"
        ),
        ["thalamus:worker-turn"]
    );
}
