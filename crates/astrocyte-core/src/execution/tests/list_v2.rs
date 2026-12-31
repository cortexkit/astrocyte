use super::*;

const COMPUTER: &str = "fixture-computer";
const HOUR: i64 = 3_600_000;

fn page(conn: &Connection, request: Value, clock: StatusSnapshot, now: i64) -> Value {
    let tx = conn.unchecked_transaction().unwrap();
    let request = serde_json::from_value(request).unwrap();
    let reply = read::list(&tx, &request, Some(COMPUTER), clock, now, chrono_tz::UTC).unwrap();
    serde_json::to_value(reply).unwrap()
}

fn list(conn: &Connection, filter: Value, after: Value, limit: u32) -> Value {
    page(
        conn,
        json!({"v":2,"from_ms":0,"to_ms":250,"limit":limit,"where":filter,"after":after}),
        StatusSnapshot::default(),
        250,
    )
}

fn rows(reply: &Value) -> &[Value] {
    reply["rows"].as_array().unwrap()
}

fn key_id(key: &Value) -> &str {
    key["id"]["run_id"]
        .as_str()
        .or_else(|| key["id"]["id"].as_str())
        .unwrap()
}

fn ids(reply: &Value) -> Vec<&str> {
    rows(reply).iter().map(|row| key_id(&row["key"])).collect()
}

#[test]
fn runs_list_v2_cursor_breaks_timestamp_ties_by_wire_key_not_insertion_order() {
    let conn = test_support::conn();
    for id in ["a", "z", "m"] {
        record(&conn, id, id, "session", Kind::Started, 50);
    }
    facts(&conn, vec![job_fact("own", "job", None)]);
    let first = list(&conn, json!({}), Value::Null, 2);
    assert_eq!(ids(&first), ["job", "z"]);
    let next = list(&conn, json!({}), first["next"].clone(), 2);
    assert_eq!(ids(&next), ["m", "a"]);
    assert!(next.get("next").is_none());
}

#[test]
fn runs_list_v2_walk_reports_both_late_members_in_both_input_orders() {
    for job_first in [true, false] {
        let conn = test_support::conn();
        let mut job = job_fact("own", "job", None);
        job["started_at_ms"] = json!(95);
        for (id, at) in [
            ("top", 120),
            ("first", 100),
            ("middle", 90),
            ("second", 80),
            ("tail", 70),
        ] {
            record(&conn, id, id, "session", Kind::Started, at);
        }
        if job_first {
            facts(&conn, vec![job.clone()]);
        }
        let first = list(&conn, json!({}), Value::Null, 2);
        assert_eq!(ids(&first), ["top", "first"]);
        facts(
            &conn,
            vec![run_fact("join-first", "first", Some("job"), None)],
        );
        if !job_first {
            facts(&conn, vec![job]);
        }
        let second = list(&conn, json!({}), first["next"].clone(), 1);
        assert_eq!(ids(&second), if job_first { ["job"] } else { ["middle"] });
        assert_eq!(key_id(&second["retired"][0]["key"]), "first");
        assert_eq!(key_id(&second["retired"][0]["replaced_by"]), "job");
        let listed = list(&conn, json!({}), Value::Null, 10);
        let listed_job = rows(&listed)
            .iter()
            .find(|row| key_id(&row["key"]) == "job")
            .unwrap();
        assert_eq!(listed_job["replaces"][0]["id"]["run_id"], "first");

        facts(
            &conn,
            vec![run_fact("join-second", "second", Some("job"), None)],
        );
        let fresh = list(&conn, json!({}), Value::Null, 10);
        let fresh_job = rows(&fresh)
            .iter()
            .find(|row| key_id(&row["key"]) == "job")
            .unwrap();
        assert_eq!(fresh_job["sort_start_ms"], listed_job["sort_start_ms"]);
        assert_eq!(fresh_job["transcript"]["runs"].as_array().unwrap().len(), 2);
        let third = list(&conn, json!({}), second["next"].clone(), 10);
        let retired = third["retired"].as_array().unwrap();
        assert_eq!(
            retired
                .iter()
                .map(|entry| key_id(&entry["key"]))
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert!(retired
            .iter()
            .all(|entry| key_id(&entry["replaced_by"]) == "job"));
        let walk = [ids(&first), ids(&second), ids(&third)].concat();
        assert_eq!(walk.iter().collect::<BTreeSet<_>>().len(), walk.len());
        for key in ["top", "middle", "tail"] {
            assert!(walk.contains(&key));
        }
        if job_first {
            assert!(walk.contains(&"job"));
        }
        assert!(third.get("next").is_none());

        write(&conn, |tx| rebuild(tx).unwrap());
        let rebuilt = list(&conn, json!({}), second["next"].clone(), 10);
        assert_eq!(rebuilt["rows"], third["rows"]);
        assert_eq!(rebuilt["retired"], third["retired"]);
        assert_eq!(
            list(&conn, json!({}), Value::Null, 10)["rows"],
            fresh["rows"]
        );
        record(&conn, "new", "new", "session", Kind::Started, 200);
        assert_eq!(ids(&list(&conn, json!({}), Value::Null, 1)), ["new"]);
        assert!(!ids(&list(&conn, json!({}), second["next"].clone(), 10)).contains(&"new"));
    }
}

#[test]
fn runs_list_v2_range_figures_and_transcripts_keep_billed_call_boundaries() {
    let conn = test_support::conn();
    let from = HOUR / 2;
    let to = HOUR + 3 * HOUR / 4;
    record(&conn, "start", "run", "session", Kind::Started, 1);
    record(&conn, "end", "run", "session", Kind::Ended, 2);
    record(&conn, "no-calls", "point", "empty", Kind::Started, from);
    record(&conn, "outside", "at-to", "empty", Kind::Started, to);
    for (name, at, units) in [
        ("a", from - 1, 1),
        ("b", from, 10),
        ("c", to - 1, 100),
        ("d", to, 1000),
    ] {
        call(
            &conn,
            "broca",
            "broca",
            name,
            json!({"run_ref":"run","charge_basis":"subscription_included",
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":units,"quantity_exponent":0}]}),
            at,
        );
    }
    write(&conn, |tx| {
        tx.execute(
            "UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE producer_ref='b'",
            [],
        )
        .unwrap();
        tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,origin,recorded_at_ms)
            SELECT event_key,'input','token',1,'covered','subscription_included',1,'USD',0,'pricing_pass',1 FROM usage_event WHERE producer_ref='b'", []).unwrap();
    });
    let reply = page(
        &conn,
        json!({"v":2,"from_ms":from,"to_ms":to}),
        StatusSnapshot::default(),
        to,
    );
    assert_eq!(ids(&reply), ["point", "run"]);
    let point = &rows(&reply)[0];
    assert_eq!(point["no_calls"], true);
    assert_eq!(point["whole"]["calls"], 0);
    let run = &rows(&reply)[1];
    assert_eq!(run["status"], "stopped");
    assert_eq!(run["ended_at_ms"], 2);
    assert_eq!(
        run["transcript"],
        json!({"runner":"broca","run_id":"run","session_ref":"fixture-ref","session":"session"})
    );
    assert!(run.get("no_calls").is_none());
    assert_eq!(run["range"]["calls"], 2);
    assert_eq!(run["whole"]["calls"], 4);
    assert_eq!(run["range"]["tokens"]["input"], 110);
    assert_eq!(run["whole"]["tokens"]["input"], 1111);
    assert_eq!(run["range"]["cost"], json!([]));
    assert_eq!(run["range"]["covered_by_plan_calls"], 1);
    assert_eq!(run["models"][0]["range"], run["range"]);
    assert_eq!(reply["totals"]["covered_by_plan_calls"], 1);
}

/// The run is going on at 200, and its only call is dated after the range.
#[test]
fn runs_list_v2_leaves_out_a_running_execution_whose_future_calls_miss_the_range() {
    let conn = test_support::conn();
    record(&conn, "start", "run", "session", Kind::Started, 100);
    let future_call = |name: &str, at: i64| {
        call(&conn, "broca", "broca", name, json!({"run_ref":"run"}), at);
    };
    let future = || {
        let running = StatusSnapshot::new(200, true, true);
        let request = json!({"v":2,"from_ms":250,"to_ms":350});
        page(&conn, request, running, 200)
    };
    future_call("after", 400);
    let missed = future();
    assert_eq!(ids(&missed), [""; 0]);
    assert_eq!(missed["totals"]["executions"], 0);
    // The end of the range belongs to the next one.
    future_call("at-end", 350);
    assert_eq!(future()["totals"]["executions"], 0);
    // Calls on both sides of the range, and none in it.
    future_call("before", 249);
    assert_eq!(future()["totals"]["executions"], 0);
    future_call("inside", 300);
    let matched = future();
    assert_eq!(ids(&matched), ["run"]);
    assert_eq!(matched["totals"]["executions"], 1);
    assert_eq!(rows(&matched)[0]["status"], "running");
}

#[test]
fn runs_list_v2_filters_use_job_attribution_and_any_matching_member() {
    let conn = test_support::conn();
    let mut job = job_fact("own", "job", None);
    let parent = json!({"kind":"session","runner":"broca","harness":"broca","session":"parent"});
    job["parent"] = parent.clone();
    job["project_id"] = json!("job-project");
    let mut map = run_fact("map", "b", Some("job"), None);
    map["project_id"] = json!("member-project");
    map["workload"] = json!("sidekick");
    map["task"] = json!("prefrontal.sidekick.map");
    facts(
        &conn,
        vec![
            job,
            map,
            run_fact("first", "a", Some("job"), None),
            json!({"fact_id":"parent-fact","subject":parent,"alfonso":"head","workload":"head",
                "recorded_at_ms":1,"effective_from_ms":1}),
        ],
    );
    call(
        &conn,
        "broca",
        "broca",
        "a-call",
        json!({"run_ref":"a"}),
        60,
    );
    call(
        &conn,
        "broca",
        "system-one",
        "b-call",
        json!({"run_ref":"b"}),
        70,
    );
    call(
        &conn,
        "broca",
        "broca",
        "flow-only",
        json!({"flow_ref":"batch"}),
        80,
    );
    let filters = json!({"project_id":[null,"job-project"],"work":[{"workload":"sidekick","task":"prefrontal.sidekick.map"}],
        "runner":[{"runner":"thalamus"},{"runner":"broca","harness":"system-one"}],"status":["running"]});
    let request = json!({"v":2,"from_ms":0,"to_ms":250,"include_unmanaged":true,"where":filters});
    let running = StatusSnapshot::new(200, true, true);
    let reply = page(&conn, request.clone(), running, 200);
    assert_eq!(ids(&reply), ["job"]);
    let row = &rows(&reply)[0];
    assert_eq!(row["project_id"], "job-project");
    assert_eq!(row["parent_alfonso"], "head");
    assert_eq!(row["workload"], "mason");
    assert_eq!(
        row["range"]["calls"], 2,
        "runner and task filters do not cut figures"
    );
    assert_eq!(reply["totals"]["running"], 1);
    assert_eq!(reply["totals"]["earlier_calls"], json!([]));
    assert_eq!(reply["totals"]["unmanaged"], json!([]));
    assert!(rows(&page(
        &conn,
        request.clone(),
        StatusSnapshot::default(),
        200
    ))
    .is_empty());
    let mut member_project = request;
    member_project["where"]["project_id"] = json!(["member-project"]);
    assert!(rows(&page(&conn, member_project, running, 200)).is_empty());
}

/// The runs of one runner are walked in the order of the list, the others are sorted.
#[test]
fn runs_list_v2_pages_of_one_runner_are_the_pages_of_all_without_the_others() {
    let conn = test_support::conn();
    for i in 0..40 {
        let (runner, id) = (["broca", "thalamus"][i % 2], format!("run-{i}"));
        let at = 10 + i64::try_from(i / 3).unwrap();
        if runner == "broca" {
            call(&conn, runner, "pi", &id, json!({"run_ref":id}), at);
        } else {
            call(&conn, runner, "pi", &id, json!({}), at);
            payer_link(&conn, &id, &id, &id, &id, &id);
        }
    }
    let pages = |filter: Value| {
        let (mut keys, mut after) = (Vec::new(), Value::Null);
        loop {
            let reply = list(&conn, filter.clone(), after, 3);
            keys.extend(rows(&reply).iter().map(|row| row["key"].clone()));
            after = reply["next"].clone();
            if after.is_null() {
                return (keys, reply["totals"]["executions"].clone());
            }
        }
    };
    let (all, _) = pages(json!({}));
    assert_eq!(all.len(), 40);
    for runner in ["broca", "thalamus"] {
        let expected: Vec<_> = all
            .iter()
            .filter(|key| key["id"]["runner"] == runner)
            .cloned()
            .collect();
        for filter in [
            json!({"runner":[{"runner":runner}]}),
            json!({"runner":[{"runner":runner,"harness":"pi"}]}),
            json!({"runner":[{"runner":runner}],"alfonso":[null]}),
        ] {
            assert_eq!(pages(filter), (expected.clone(), json!(20)));
        }
    }
    assert_eq!(
        pages(json!({"runner":[{"runner":"broca","harness":"codex"}]})).0,
        [] as [Value; 0]
    );
}

#[test]
fn runs_list_v2_matches_earlier_calls_by_their_own_task() {
    let conn = test_support::conn();
    facts(
        &conn,
        vec![
            json!({"fact_id":"batch-task","subject":{"kind":"flow","flow_id":"batch"},
        "workload":"sidekick","task":"prefrontal.sidekick.map","recorded_at_ms":1,"effective_from_ms":1}),
        ],
    );
    call(
        &conn,
        "broca",
        "broca",
        "with-task",
        json!({"flow_ref":"batch"}),
        10,
    );
    call(
        &conn,
        "broca",
        "broca",
        "no-task",
        json!({"flow_ref":"other"}),
        20,
    );
    let reply = list(
        &conn,
        json!({"work":[{"workload":"sidekick","task":"prefrontal.sidekick.map"}]}),
        Value::Null,
        50,
    );
    assert!(rows(&reply).is_empty());
    let earlier = reply["totals"]["earlier_calls"].as_array().unwrap();
    assert_eq!(earlier.len(), 1);
    assert_eq!(earlier[0]["reason"], "not_a_run");
    assert_eq!(earlier[0]["calls"], 1);
}

#[test]
fn runs_list_v2_cursor_binds_range_where_and_unmanaged_but_not_page_size() {
    let conn = test_support::conn();
    for i in 0..52 {
        let id = format!("run-{i}");
        record(&conn, &id, &id, "session", Kind::Started, i);
    }
    let request = json!({"v":2,"from_ms":0,"to_ms":250});
    let first = page(&conn, request.clone(), StatusSnapshot::default(), 250);
    assert_eq!(rows(&first).len(), 50);
    assert_eq!(first["totals"]["executions"], 52);
    let mut continued = request;
    continued["after"] = first["next"].clone();
    continued["limit"] = json!(200);
    assert_eq!(
        ids(&page(
            &conn,
            continued.clone(),
            StatusSnapshot::default(),
            250
        )),
        ["run-1", "run-0"]
    );
    for (field, value) in [
        ("from_ms", json!(1)),
        ("to_ms", json!(251)),
        ("where", json!({"workspace":[null]})),
        ("include_unmanaged", json!(true)),
    ] {
        let mut mismatch = continued.clone();
        mismatch[field] = value;
        let request = serde_json::from_value(mismatch).unwrap();
        let tx = conn.unchecked_transaction().unwrap();
        assert!(matches!(
            read::list(
                &tx,
                &request,
                Some(COMPUTER),
                StatusSnapshot::default(),
                250,
                chrono_tz::UTC
            ),
            Err(crate::runs::Error::Refusal("invalid_request"))
        ));
    }
}

#[test]
#[ignore = "requires an authorized, migrated and caught-up VACUUM INTO copy in ASTROCYTE_RUNS_LIST_BENCH_STORE"]
fn runs_list_v2_live_store_copy() {
    use rusqlite::OpenFlags;
    use std::time::{Instant, SystemTime, UNIX_EPOCH};
    const DAY: i64 = 86_400_000;
    let path = std::env::var_os("ASTROCYTE_RUNS_LIST_BENCH_STORE").unwrap();
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let to: i64 = conn
        .query_row("SELECT max(occurred_at_ms) + 1 FROM usage_event", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(
        !has_pending(&conn).unwrap(),
        "finish projecting the disposable copy before measuring"
    );
    let project: String = conn.query_row("SELECT d.value FROM execution e JOIN summary_value d ON d.value_id=e.project_id
        WHERE e.sort_start_ms>=?1 AND e.sort_start_ms<?2 GROUP BY e.project_id ORDER BY count(*) DESC,d.value LIMIT 1",
        params![to - 30 * DAY, to], |r| r.get(0)).expect("the copy must have a recent attributed execution");
    let now = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let mut measurements = Vec::new();
    for (days, filters, budget_ms) in [
        (7, json!({}), 200),
        (30, json!({"project_id":[project]}), 500),
    ] {
        let request =
            serde_json::from_value(json!({"v":2,"from_ms":to-days*DAY,"to_ms":to,"where":filters}))
                .unwrap();
        let start = Instant::now();
        let tx = conn.unchecked_transaction().unwrap();
        let ((reply, stages), plan) = read::profile::with_plans(|| {
            read::profile::with_stages(|| {
                read::list(
                    &tx,
                    &request,
                    Some(COMPUTER),
                    StatusSnapshot::default(),
                    now,
                    chrono_tz::UTC,
                )
            })
        });
        let reply = reply.unwrap();
        let bytes = serde_json::to_vec(&reply).unwrap().len();
        tx.commit().unwrap();
        let milliseconds = start.elapsed().as_secs_f64() * 1000.0;
        println!(
            "{}",
            json!({"days":days,"filtered":days==30,"rows":reply.rows.len(),"matched":reply.totals.executions,
            "bytes":bytes,"milliseconds":milliseconds,"budget_ms":budget_ms,"stages_ms":stages,"day_totals_plan":plan})
        );
        assert_eq!(
            reply.rows.len(),
            50.min(usize::try_from(reply.totals.executions).unwrap())
        );
        assert!(!reply.rows.is_empty());
        if days == 7 {
            assert_eq!(reply.rows.len(), 50);
        }
        measurements.push((days, milliseconds, f64::from(budget_ms)));
    }
    assert!(
        measurements.iter().all(|(_, ms, budget)| ms < budget),
        "list wall-time budgets missed: {measurements:?}"
    );
}

#[test]
#[ignore = "requires an authorized, migrated and caught-up VACUUM INTO copy in ASTROCYTE_RUNS_LIST_BENCH_STORE"]
fn runs_rows_v2_live_store_copy() {
    use rusqlite::OpenFlags;
    use std::time::{Instant, SystemTime, UNIX_EPOCH};
    const DAY: i64 = 86_400_000;
    let path = std::env::var_os("ASTROCYTE_RUNS_LIST_BENCH_STORE").unwrap();
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    assert!(
        !has_pending(&conn).unwrap(),
        "finish projecting the disposable copy before measuring"
    );
    let to: i64 = conn
        .query_row("SELECT max(occurred_at_ms) + 1 FROM usage_event", [], |r| {
            r.get(0)
        })
        .unwrap();
    let now = i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap();
    let list_request =
        serde_json::from_value(json!({"v":2,"from_ms":to-7*DAY,"to_ms":to})).unwrap();
    let clock = StatusSnapshot::default();
    let cache = read::TotalsCache::default();
    let tx = conn.unchecked_transaction().unwrap();
    let listed = read::list_cached(
        &tx,
        &list_request,
        Some(COMPUTER),
        clock,
        now,
        chrono_tz::UTC,
        &cache,
    )
    .unwrap();
    assert_eq!(listed.rows.len(), 50);
    tx.commit().unwrap();
    let keys: Vec<_> = listed.rows.iter().map(|r| &r.key).collect();
    let request =
        serde_json::from_value(json!({"v":2,"keys":keys,"from_ms":to-7*DAY,"to_ms":to})).unwrap();
    let expected_totals = serde_json::to_value(&listed.totals).unwrap();
    let uncached = read::TotalsCache::default();
    let mut warm_ms = None;
    for (mode, cache) in [("after_list", &cache), ("empty_totals_cache", &uncached)] {
        let start = Instant::now();
        let tx = conn.unchecked_transaction().unwrap();
        let reply = read::rows(
            &tx,
            &request,
            Some(COMPUTER),
            clock,
            now,
            chrono_tz::UTC,
            cache,
        )
        .unwrap();
        let bytes = serde_json::to_vec(&reply).unwrap().len();
        tx.commit().unwrap();
        let milliseconds = start.elapsed().as_secs_f64() * 1000.0;
        println!(
            "{}",
            json!({"mode":mode,"days":7,"rows":reply.rows.len(),"bytes":bytes,"milliseconds":milliseconds})
        );
        assert_eq!(reply.rows.len(), 50);
        assert_eq!(serde_json::to_value(reply.totals).unwrap(), expected_totals);
        if mode == "after_list" {
            warm_ms = Some(milliseconds);
        }
    }
    assert!(
        warm_ms.is_some_and(|ms| ms < 100.0),
        "visible-row refresh exceeded 100 ms: {warm_ms:?}"
    );
}

#[test]
fn runs_rows_v2_distinguishes_retirement_unknown_and_reattribution() {
    let conn = test_support::conn();
    let cache = read::TotalsCache::default();
    let clock = StatusSnapshot::default();
    let lone = |id| json!({"computer":COMPUTER,"kind":"run","id":{"runner":"broca","run_id":id}});
    let job = json!({"computer":COMPUTER,"kind":"job","id":{"job_kind":"worker","id":"job"}});
    let refresh = |keys, filter| {
        let tx = conn.unchecked_transaction().unwrap();
        let request = serde_json::from_value(
            json!({"v":2,"keys":keys,"from_ms":0,"to_ms":250,"where":filter}),
        )
        .unwrap();
        let reply = read::rows(
            &tx,
            &request,
            Some(COMPUTER),
            clock,
            250,
            chrono_tz::UTC,
            &cache,
        )
        .unwrap();
        serde_json::to_value(reply).unwrap()
    };
    record(&conn, "start", "run", "session", Kind::Started, 100);
    record(&conn, "other-start", "other", "session", Kind::Started, 110);
    let mut first = run_fact("original", "run", None, None);
    first["alfonso"] = json!("alpha");
    facts(&conn, vec![first]);
    let alpha = json!({"alfonso":["alpha"]});
    let before = refresh(vec![lone("run"), lone("missing")], alpha.clone());
    assert_eq!(ids(&before), ["run"]);
    assert_eq!(before["left"], json!([lone("missing")]));
    assert_eq!(
        before["totals"],
        list(&conn, alpha.clone(), Value::Null, 50)["totals"]
    );

    let mut reattributed = run_fact("reattributed", "run", None, Some("original"));
    reattributed["alfonso"] = json!("beta");
    facts(&conn, vec![reattributed]);
    let after = refresh(vec![lone("run")], alpha.clone());
    assert_eq!(after["rows"], json!([]));
    assert_eq!(after["left"], json!([lone("run")]));
    assert_eq!(after["totals"]["executions"], 0);

    facts(
        &conn,
        vec![run_fact("join", "run", Some("job"), Some("reattributed"))],
    );
    let regrouped = refresh(vec![lone("run")], alpha);
    assert_eq!(
        regrouped["retired"],
        json!([{"key":lone("run"),"replaced_by":job}])
    );
    assert_eq!(regrouped["left"], json!([]));
    assert_eq!(
        regrouped["rows"],
        json!([]),
        "a replacement is not an implicit new key"
    );
    facts(&conn, vec![run_fact("split", "run", None, Some("join"))]);
    let split = refresh(vec![lone("run"), job.clone()], json!({}));
    assert_eq!(ids(&split), ["run"]);
    assert_eq!(split["left"], json!([job]));
    assert_eq!(split["retired"], json!([]));
    assert_eq!(
        split["totals"]["executions"], 2,
        "totals include unrequested matches"
    );
}

#[test]
fn runs_detail_v2_pages_whole_job_with_or_without_range_figures() {
    let conn = test_support::conn();
    for (run, name, at) in [("a", "early", 60), ("b", "in-range", 70), ("a", "late", 80)] {
        call(&conn, "broca", "broca", name, json!({"run_ref":run}), at);
    }
    facts(
        &conn,
        vec![
            job_fact("own", "job", None),
            run_fact("join-a", "a", Some("job"), None),
            run_fact("join-b", "b", Some("job"), None),
        ],
    );
    let key = json!({"computer":COMPUTER,"kind":"job","id":{"job_kind":"worker","id":"job"}});
    let detail = |request| {
        let tx = conn.unchecked_transaction().unwrap();
        let request = serde_json::from_value(request).unwrap();
        read::detail(
            &tx,
            &request,
            Some(COMPUTER),
            StatusSnapshot::default(),
            100,
            chrono_tz::UTC,
        )
        .map(|reply| serde_json::to_value(reply).unwrap())
    };
    let first = detail(json!({"v":2,"key":key,"limit":2,"from_ms":70,"to_ms":71})).unwrap();
    assert_eq!(first["row"]["range"]["calls"], 1);
    assert_eq!(first["row"]["whole"]["calls"], 3);
    assert_eq!(first["items"][0]["segment_ref"], "early");
    assert_eq!(first["items"][1]["segment_ref"], "in-range");
    let second =
        detail(json!({"v":2,"key":key,"from_ms":70,"to_ms":71,"after":first["next"]})).unwrap();
    assert_eq!(second["row"], first["row"]);
    assert_eq!(second["items"][0]["segment_ref"], "late");
    assert!(second.get("next").is_none());
    assert!(matches!(
        detail(json!({"v":2,"key":key,"after":first["next"]})),
        Err(crate::runs::Error::Refusal("invalid_request"))
    ));
    let whole = detail(json!({"v":2,"key":key})).unwrap();
    assert!(whole["row"].get("range").is_none());
    assert!(whole["row"]["models"][0].get("range").is_none());
    assert_eq!(whole["row"]["whole"], first["row"]["whole"]);
    assert_eq!(whole["items"].as_array().unwrap().len(), 3);
}
