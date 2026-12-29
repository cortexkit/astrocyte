use super::*;
use crate::report::{allowances, fleet, spend_attribution_reports_in_zone, spend_report_in_zone};
use sha2::{Digest, Sha256};

const NOW: i64 = 4 * DAY_MS;
const SEAM: i64 = 66_600_000; // January 2 midnight in Kolkata.
const ZONE: Tz = chrono_tz::Asia::Kolkata;

fn metered(conn: &mut Connection, id: &str, at: i64, session: &str, provider: &str) {
    let mut event: ingest::EventRecordRequest = serde_json::from_value(json!({
        "producer":"opencode", "producer_ref":id, "provider":provider, "model":"a",
        "harness":"opencode", "session":session, "occurred_at_ms":at, "charge_basis":"metered_api",
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
    })).unwrap();
    event.runner = (id != "unmanaged").then(|| "thalamus".into());
    event.resolved_credential = (provider == "provider").then(|| "free".into());
    let saved = ingest::record_event(conn, &event, 1).unwrap();
    let key = conn
        .query_row(
            "SELECT event_key FROM usage_event WHERE event_id=?1",
            [saved.event_id],
            |r| r.get(0),
        )
        .unwrap();
    price(conn, key, "metered_api", 1);
}

fn fixture() -> Connection {
    let mut conn = conn();
    conn.execute_batch(
        "INSERT INTO vault_allowance_history VALUES('free','1970-01','2','token',1);
         INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms,effective_to_ms)
         VALUES ('account','provider','plan',31,'USD',2,'month',0,86400000),
                ('account','provider','plan',62,'USD',2,'month',86400000,172800000);",
    ).unwrap();
    for (id, at, session) in [
        ("free", SEAM - 1, "session-a"),
        ("half-a", SEAM, "session-a"),
        ("half-b", SEAM + 1, "session-b"),
        ("fully-billed", 2 * DAY_MS, "session-b"),
        ("unmanaged", SEAM + 2, "session-b"),
    ] {
        metered(&mut conn, id, at, session, "provider");
    }
    for (id, at, session, model, quantity) in [
        ("covered-outside", SEAM - 2, "session-a", "a", 3),
        ("covered-a", SEAM + 3, "session-a", "a", 1),
        ("covered-b", DAY_MS + 1, "session-b", "a", 2),
        ("excluded", DAY_MS + 2, "session-a", "excluded", 6),
    ] {
        call(
            &mut conn,
            id,
            at,
            session,
            model,
            "subscription_included",
            quantity,
        );
    }
    metered(
        &mut conn,
        "second-provider",
        DAY_MS + 3,
        "session-a",
        "other",
    );
    let mut unknown: ingest::EventRecordRequest = serde_json::from_value(json!({
        "producer":"opencode", "producer_ref":"unknown", "provider":"provider", "model":"a",
        "occurred_at_ms": DAY_MS + 4, "charge_basis":"metered_api",
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture"}]
    }))
    .unwrap();
    unknown.runner = Some("thalamus".into());
    ingest::record_event(&mut conn, &unknown, 1).unwrap();
    facts(&mut conn);
    rate(&conn, "a", 1_000_000_000);
    rate(&conn, "excluded", 1_000_000_000);
    conn
}

fn fully_rated_fixture() -> Connection {
    let conn = fixture();
    let history = serde_json::from_value(json!({
        "source":"synthetic", "provider_id":"other", "model_id":"a", "fact_prefix":"rate.",
        "eras":[], "served_by_key":{
            "rate.input":[{"from_ms":0,"until_ms":null,"state":"value","value":{"state":"priced","units":1000000000,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}}}]
        }
    })).unwrap();
    publish(&conn, &fetched(history, "other", "a", None).unwrap(), 1).unwrap();
    conn
}

fn breakdowns() -> Vec<ReportRequest> {
    ["project_id", "alfonso", "workload"]
        .map(|name| {
            request(json!({
                "grouping":[name], "timezone":ZONE.name(), "from_ms":SEAM,
                "to_ms":SEAM + 2 * DAY_MS, "where":{"model":["a"]}
            }))
        })
        .into()
}

fn billing(conn: &Connection, query: &ReportRequest) -> allowances::Billing {
    let plan = allowances::Plan::load(conn, query, ZONE, None).unwrap();
    plan.billing(plan.local_usage(conn).unwrap(), []).unwrap()
}

fn fingerprint(value: impl Serialize) -> String {
    format!("{:x}", Sha256::digest(serde_json::to_vec(&value).unwrap()))
}

#[test]
fn attribution_batch_single_request_controls() {
    let mut conn = fixture();
    let mut queries = breakdowns();
    queries.extend([
        request(json!({"grouping":["alfonso","provider"], "grain":"week", "from_ms":null, "to_ms":null})),
        request(json!({"grouping":[], "grain":"month", "where":{"alfonso":["agent-a"]}})),
        request(json!({"grouping":["alfonso"], "grain":"range", "where":{"origin":["unmanaged"]}})),
        request(json!({"grouping":["model"], "grain":"hour", "where":{"project_id":["project-a"]}})),
        request(json!({"grouping":["provider"], "grain":"range"})),
    ]);
    // Hash the full serialized replies from the single-reader implementation.
    for (phase, views_hash, parts_hash) in [
        (
            "dirty",
            "38d18f2b214265cd1c711ff7dee1342ebb9b5598cb6620dee2731bb65dc2c64e",
            "667bf21a73a2f925de4933852e522020875f9bbf87a71b4893d2594c48a36db5",
        ),
        (
            "unvalued",
            "7ce221d614fdee0c5bd9e0b0c2deb9e3a0d2c9ae4aeb958cc7d50f507821ceb0",
            "be61edea83c0a8b4ea1c05f34bbfb9a419325a4df47e4cbdadcdc0093a64ed3f",
        ),
        (
            "cached",
            "532304d3f74f9e1f9378fe8601ff890bb518ac6ce2f572129d0eb2fe7e7d1c01",
            "5d2804a3c2829960f6759fe24744a5f58362a64bc8b811092a9bf4affd514bf5",
        ),
    ] {
        match phase {
            "unvalued" => {
                summaries(&mut conn);
                prepare(&mut conn);
            }
            "cached" => {
                drain(&mut conn);
            }
            _ => {}
        }
        let tx = conn.unchecked_transaction().unwrap();
        let views: Vec<_> = queries
            .iter()
            .map(|query| spend_report_in_zone(&tx, query, NOW, ZONE).unwrap())
            .collect();
        let parts: Vec<_> = queries
            .iter()
            .map(|query| fleet::read_billed_part(&tx, query, NOW, &billing(&tx, query)).unwrap())
            .collect();
        assert_eq!(fingerprint(views), views_hash, "local {phase}");
        assert_eq!(fingerprint(parts), parts_hash, "fleet {phase}");
    }
}

fn usd(report: &SpendReport) -> &SpendTotal {
    report
        .totals
        .iter()
        .find(|total| total.currency.as_deref() == Some("USD"))
        .unwrap()
}

#[test]
fn attribution_batch_credit_owners_come_only_from_the_selected_calls() {
    let mut conn = conn();
    conn.execute(
        "INSERT INTO vault_allowance_history VALUES('free','1970-01','2','token',1)",
        [],
    )
    .unwrap();
    for (producer, owner, key) in [
        ("broca", "worker", "free"),
        ("colliculus", "caller", "free"),
        ("broca", "other", "paid"),
    ] {
        let mut event: ingest::EventRecordRequest = serde_json::from_value(json!({
            "producer":producer, "producer_ref":owner,
            "provider":"provider", "model":"a", "occurred_at_ms":1,
            "charge_basis":"metered_api", "auth_selection":key,
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
        })).unwrap();
        event.runner = Some(producer.into());
        let saved = ingest::record_event(&mut conn, &event, 1).unwrap();
        let id = conn
            .query_row(
                "SELECT event_key FROM usage_event WHERE event_id=?1",
                [saved.event_id],
                |r| r.get(0),
            )
            .unwrap();
        if producer == "broca" {
            broca_stamp(
                &mut conn,
                owner,
                CallKind::Segment,
                ScopeStamp {
                    agent_id: Some(owner.into()),
                    ..ScopeStamp::default()
                },
            );
        } else {
            conn.execute(
                "INSERT INTO media_caller(event_key,agent_id) VALUES(?1,?2)",
                params![id, owner],
            )
            .unwrap();
        }
        price(&conn, id, "metered_api", 1);
    }
    rate(&conn, "a", 1_000_000_000);
    summaries(&mut conn);
    drain(&mut conn);
    let (result, sql, _) = super::super::perf_tests::captured(&conn, || {
        spend_report(&conn, &request(json!({})), NOW).unwrap()
    });
    let amounts = result
        .rows
        .iter()
        .map(|row| (row.grouping["alfonso"].as_deref().unwrap(), row.total_nanos))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        amounts,
        BTreeMap::from([("worker", 0), ("caller", 0), ("other", 3)])
    );
    assert_eq!(usd(&result).allowance_credit, AllowanceCredit::usd(6));
    for table in ["broca_scope_stamp", "media_caller"] {
        let reads: Vec<_> = sql.iter().filter(|s| s.contains(table)).collect();
        assert_eq!(reads.len(), 1, "{reads:?}");
        assert!(!reads[0].contains("usage_event"), "{}", reads[0]);
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {}", reads[0]))
            .unwrap()
            .query_map(["[1,2]"], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|entry| entry.contains("USING INTEGER PRIMARY KEY (rowid=?)")),
            "{plan:?}"
        );
    }
}

#[test]
fn attribution_batch_projects_once_and_preserves_credit_rounding() {
    let mut conn = fully_rated_fixture();
    let mut queries = breakdowns();
    for phase in ["dirty", "unvalued", "cached", "attribution dirty"] {
        match phase {
            "unvalued" => {
                summaries(&mut conn);
                prepare(&mut conn);
            }
            "cached" => {
                drain(&mut conn);
            }
            "attribution dirty" => {
                conn.execute(
                    "UPDATE attribution_hour SET revision=revision+1 WHERE kind=0 AND hour_number=?1",
                    [SEAM.div_euclid(HOUR_MS)],
                ).unwrap();
            }
            _ => {}
        }
        let tx = conn.unchecked_transaction().unwrap();
        let read = || spend_attribution_reports_in_zone(&tx, &queries, NOW, ZONE).unwrap();
        if matches!(phase, "dirty" | "unvalued") {
            let controls = queries
                .iter()
                .map(|query| spend_report_in_zone(&tx, query, NOW, ZONE).unwrap())
                .collect::<Vec<_>>();
            same_bytes(read(), controls);
            continue;
        }
        let (reports, sql, _) = super::super::perf_tests::captured(&tx, read);
        let counts = |sql: &[String]| {
            let cell = |text: &&String| text.contains("FROM attribution_valuation_cell WHERE");
            let allowance = |text: &&String| {
                text.starts_with(
                    "SELECT event_key,occurred_at_ms,currency,charge_basis,attempt_ordinal",
                ) && text.contains("WHERE charge_basis='metered_api' AND occurred_at_ms>=?1")
            };
            let plan = |text: &&String| {
                text.contains("WITH keys AS MATERIALIZED (SELECT key,value FROM json_each(?3))")
            };
            [
                sql.iter().filter(cell).count(),
                sql.iter().filter(allowance).count(),
                sql.iter().filter(plan).count(),
            ]
        };
        let expected_cells = if phase == "cached" { 3 } else { 2 };
        assert_eq!(counts(&sql), [expected_cells, 2, 1]);
        let (controls, repeated, _) = super::super::perf_tests::captured(&tx, || {
            queries
                .iter()
                .map(|query| spend_report_in_zone(&tx, query, NOW, ZONE).unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(
            counts(&repeated),
            [3 * expected_cells, 6, 3],
            "three single reads are not a shared pass"
        );
        same_bytes(&reports, &controls);
        for ((report, query), (a, b)) in reports.iter().zip(&queries).zip([
            (Some("project-a"), None),
            (Some("agent-a"), Some("agent-b")),
            (Some("mason"), Some("summary")),
        ]) {
            let total = usd(report);
            assert_eq!(total.total_nanos, 10);
            assert_eq!(total.metered_nanos, 10);
            assert_eq!(total.allowance_credit, AllowanceCredit::usd(2));
            // Day one's selected call has 1/4 of its pool weight. Day two's
            // selected call has 2/8, even though the other model is filtered out.
            assert_eq!(
                total.valuation.row.deduced.as_ref().unwrap().nanos,
                7_500_010
            );
            assert_eq!(report.undated.events_report_total, 7);
            assert_eq!(
                report
                    .attribution_coverage
                    .as_ref()
                    .unwrap()
                    .attributed_calls,
                6
            );
            assert_eq!(
                report
                    .attribution_coverage
                    .as_ref()
                    .unwrap()
                    .unattributed_calls,
                1
            );
            let paid: BTreeSet<_> = report
                .rows
                .iter()
                .filter(|row| row.currency.as_deref() == Some("USD"))
                .map(|row| {
                    (
                        row.bucket_start_ms,
                        row.grouping[&query.grouping[0]].as_deref(),
                        row.total_nanos,
                    )
                })
                .collect();
            assert_eq!(
                paid,
                BTreeSet::from([(SEAM, a, 5), (SEAM, b, 2), (SEAM + DAY_MS, b, 3)])
            );
            assert!(report
                .rows
                .iter()
                .any(|row| row.usage.unknown_quantities.get("input") == Some(&1)));
        }
    }

    for query in &mut queries {
        query.filters = BTreeMap::from([("device".into(), vec![None])]);
    }
    for name in ["provider", "model"] {
        let mut query = queries[0].clone();
        query.grouping = vec![name.into()];
        queries.push(query);
    }
    queries[0].grain = "range".into();
    queries[0].from_ms = Some(SEAM + 10);
    let tx = conn.unchecked_transaction().unwrap();
    let reports = spend_attribution_reports_in_zone(&tx, &queries, NOW, ZONE).unwrap();
    for (report, query) in reports.iter().zip(&queries) {
        same_bytes(
            report,
            &spend_report_in_zone(&tx, query, NOW, ZONE).unwrap(),
        );
    }
    assert_eq!(usd(&reports[0]).allowance_credit, AllowanceCredit::usd(2));
    assert_eq!(usd(&reports[3]).allowance_credit, AllowanceCredit::usd(3));
    let billed = reports[3]
        .rows
        .iter()
        .filter_map(|row| row.grouping["provider"].as_deref())
        .collect::<BTreeSet<_>>();
    assert_eq!(billed, BTreeSet::from(["other", "provider"]));

    let filtered = ["alfonso", "provider"].map(|group| {
        request(json!({
            "grouping":[group], "timezone":ZONE.name(), "from_ms":SEAM, "to_ms":SEAM + DAY_MS,
            "where":{"alfonso":["agent-a"]}
        }))
    });
    for report in spend_attribution_reports_in_zone(&tx, &filtered, NOW, ZONE).unwrap() {
        assert_eq!(usd(&report).allowance_credit, AllowanceCredit::usd(1));
        assert_eq!(
            report
                .attribution_coverage
                .as_ref()
                .unwrap()
                .attributed_calls,
            6
        );
        assert_eq!(report.undated.events_report_total, 4);
    }
}

#[test]
fn attribution_batch_fleet_allocates_fees_after_combining_computer_weights() {
    let mut local = fully_rated_fixture();
    let mut peer = fully_rated_fixture();
    call(
        &mut peer,
        "peer-only-denominator",
        SEAM - 3,
        "session-a",
        "a",
        "subscription_included",
        4,
    );
    for conn in [&mut local, &mut peer] {
        summaries(conn);
        drain(conn);
    }
    let local = local.unchecked_transaction().unwrap();
    let peer = peer.unchecked_transaction().unwrap();
    let mut queries = breakdowns();
    queries[1].grain = "range".into();
    let plan = allowances::Plan::load(&local, &queries[0], ZONE, None).unwrap();
    let billing = plan
        .billing(
            plan.local_usage(&local).unwrap(),
            [plan.local_usage(&peer).unwrap()],
        )
        .unwrap();
    let parts = |db| fleet::read_billed_attribution_parts(db, &queries, NOW, &billing).unwrap();
    for ((query, local_part), peer_part) in queries.iter().zip(parts(&local)).zip(parts(&peer)) {
        let control = |db| fleet::read_billed_part(db, query, NOW, &billing).unwrap();
        let inputs = |local_part, peer_part| {
            BTreeMap::from([("local".into(), local_part), ("peer".into(), peer_part)])
        };
        let merged = fleet::merge(
            query,
            NOW,
            "local",
            inputs(local_part.clone(), peer_part.clone()),
        )
        .unwrap();
        let expected =
            fleet::merge(query, NOW, "local", inputs(control(&local), control(&peer))).unwrap();
        same_bytes(local_part, control(&local));
        same_bytes(peer_part, control(&peer));
        same_bytes(&merged.report, &expected.report);
        same_bytes(&merged.computers, &expected.computers);
        let total = merged
            .report
            .totals
            .iter()
            .find(|total| total.currency.as_deref() == Some("USD"))
            .unwrap();
        // The global allowance was exhausted on the preceding local day.
        assert_eq!(total.total_nanos, 24);
        assert_eq!(total.allowance_credit, None);
        // The shared UTC days earn 2/12 of the 10M fee and 4/16 of the
        // 20M fee. Adding the two locally allocated fees would overcharge.
        assert_eq!(
            total.valuation.row.deduced.as_ref().unwrap().nanos,
            6_666_691
        );
    }
}

#[test]
fn attribution_batch_refuses_incompatible_requests_without_reading() {
    let conn = Connection::open_in_memory().unwrap();
    let queries = breakdowns();
    let invalid = |batch: &[ReportRequest]| {
        assert!(matches!(
            spend_attribution_reports_in_zone(&conn, batch, NOW, ZONE),
            Err(ReportError::Integrity(_) | ReportError::Refused(_))
        ));
        assert!(matches!(
            fleet::read_billed_attribution_parts(
                &conn,
                batch,
                NOW,
                &allowances::Billing::default()
            ),
            Err(ReportError::Integrity(_) | ReportError::Refused(_))
        ));
    };
    invalid(&[]);
    invalid(&[queries.clone(), queries.clone()].concat());
    for change in [
        json!({"grouping":[]}),
        json!({"grouping":["alfonso","project_id"]}),
        json!({"grouping":["model"]}),
        json!({"grouping":["task"]}),
        json!({"where":{"model":["b"]}}),
        json!({"where":{"origin":["unmanaged"],"model":["a"]}}),
        json!({"where":{"project":["/recorded/folder"]}}),
        json!({"timezone":"UTC"}),
        json!({"grain":"week"}),
        json!({"grain":"hour", "timezone":"UTC"}),
        json!({"from_ms":null,"to_ms":null}),
        json!({"to_ms":SEAM + 3 * DAY_MS}),
    ] {
        let mut changed = serde_json::to_value(&queries[1]).unwrap();
        changed
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        invalid(&[queries[0].clone(), serde_json::from_value(changed).unwrap()]);
    }
    let empty = super::conn();
    let hourly = ["alfonso", "workload"].map(|group| {
        request(json!({
            "grouping":[group], "grain":"hour", "from_ms":1, "to_ms":HOUR_MS,
        }))
    });
    let reports = spend_attribution_reports_in_zone(&empty, &hourly, NOW, chrono_tz::UTC).unwrap();
    assert_eq!(reports.len(), 2);
    assert!(reports
        .iter()
        .all(|report| report.rows.is_empty() && report.totals.is_empty()));
}
