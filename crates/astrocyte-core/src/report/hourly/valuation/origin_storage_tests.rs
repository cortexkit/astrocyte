use super::*;
use crate::execution::{read as runs_read, StatusSnapshot as RunsStatusSnapshot};
use crate::report::hourly::attribution::{decode_dictionary_tuple, Attribution, Payload};
use crate::report::hourly::valuation::execution::{cells::Ungrouped, Valuer};
use crate::report::hourly::{intern_summary_value, sum};
use crate::usage_origin::{self, Origin};
use serde_json::{json, Value};

const NOW: i64 = 3 * fees::DAY_MS;
const KOLKATA_MIDNIGHT: i64 = fees::DAY_MS - 11 * HOUR_MS / 2;

#[test]
fn a_broken_origin_marker_is_not_a_cortexkit_call() {
    for raw in [
        r#"["other",{}]"#,
        r#"["unmanaged",null]"#,
        r#"["unmanaged",{},{}]"#,
        r#"["unmanaged"]"#,
        "not-json",
    ] {
        assert!(
            matches!(
                decode_dictionary_tuple(Some(raw)),
                Err(ReportError::Integrity(_))
            ),
            "{raw}"
        );
    }
}

fn schema_before_114(conn: &Connection) {
    crate::store::initialize_connection(conn).unwrap();
    for migration in crate::store::MIGRATIONS
        .iter()
        .filter(|migration| migration.version < 114)
    {
        conn.execute_batch(migration.statements).unwrap();
    }
    crate::test_support::add_plan_credit_schema_for_historical_report(conn);
    crate::test_support::add_runs_credit_schema_for_historical_report(conn);
    conn.execute(
        "UPDATE summary_audit_state SET next_due_ms=9223372036854775807",
        [],
    )
    .unwrap();
}

#[allow(clippy::too_many_arguments)]
fn origin_call(
    conn: &mut Connection,
    id: &str,
    producer: &str,
    runner: Option<&str>,
    flow: Option<&str>,
    account: Option<&str>,
    at: Option<i64>,
    basis: &str,
    quantity: i64,
    cost: i64,
) {
    let mut request: ingest::EventRecordRequest = serde_json::from_value(json!({
        "producer":producer,"producer_ref":id,"provider":"provider","model":"A",
        "account_ref":account,"occurred_at_ms":at,"charge_basis":basis,
        "measurements":[
            {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":quantity,"quantity_exponent":0},
            {"role":"output","unit":"token","kind":"billed","source":"fixture","quantity_units":quantity/2,"quantity_exponent":0}
        ]
    }))
    .unwrap();
    request.runner = runner.map(str::to_owned);
    request.flow_ref = flow.map(str::to_owned);
    let outcome = ingest::record_event(conn, &request, 1).unwrap();
    let key: i64 = conn
        .query_row(
            "SELECT event_key FROM usage_event WHERE event_id=?1",
            [&outcome.event_id],
            |row| row.get(0),
        )
        .unwrap();
    if basis == "subscription_included" {
        conn.execute(
            "UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_key=?1",
            [key],
        )
        .unwrap();
        for role in ["input", "output"] {
            conn.execute(
                "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,origin,recorded_at_ms)
                 VALUES(?1,?2,'token',1,'covered','subscription_included',1,'USD',0,'pricing_pass',1)",
                params![key, role],
            )
            .unwrap();
        }
    } else {
        super::recorded_price(conn, key, cost);
    }
}

fn publish_flow(conn: &mut Connection, flow: &str, alfonso: &str, workload: &str, project: &str) {
    let page: crate::attribution::Page = serde_json::from_value(json!({
        "facts":[{
            "fact_id":format!("fact-{flow}"),
            "subject":{"kind":"flow","flow_id":flow},
            "alfonso":alfonso,"workload":workload,"project_id":project,
            "effective_from_ms":0,"recorded_at_ms":0
        }],
        "next":null,"through":1
    }))
    .unwrap();
    let tx = conn.transaction().unwrap();
    crate::attribution::commit_page(&tx, crate::attribution::Publisher::Basal, None, &page, 1)
        .unwrap();
    tx.commit().unwrap();
}

fn drain_summaries_all(conn: &mut Connection) {
    let mut summary = SummaryMaintenance::default();
    for step in 0..2_000 {
        assert!(
            step < 1_999,
            "summary and attribution backlog did not drain"
        );
        if summary.read_chunk(conn, AFTER_EVERY_HOUR_MS).unwrap() {
            let tx = conn.transaction().unwrap();
            summary.publish(&tx, AFTER_EVERY_HOUR_MS).unwrap();
            tx.commit().unwrap();
        } else if !summary.has_pending() {
            break;
        }
    }
}

fn drain_all(conn: &mut Connection) {
    for _ in 0..100 {
        if !crate::execution::has_pending(conn).unwrap() {
            break;
        }
        let tx = conn.transaction().unwrap();
        crate::execution::drain_batch(&tx).unwrap();
        tx.commit().unwrap();
    }
    drain_summaries_all(conn);
    for _ in 0..100 {
        if !crate::execution::has_pending(conn).unwrap() {
            break;
        }
        let tx = conn.transaction().unwrap();
        crate::execution::drain_batch(&tx).unwrap();
        tx.commit().unwrap();
    }
    super::drain(conn);
    for stale in [
        "summary_dirty_hour",
        "summary_hour WHERE built_revision IS NOT revision OR format_version IS NOT 6",
        "valuation_hour WHERE state='dirty'",
        "attribution_hour a JOIN summary_hour s USING(kind,hour_number) JOIN valuation_hour v USING(kind,hour_number) WHERE a.summary_revision IS NOT s.revision OR a.valuation_revision IS NOT v.revision OR a.summary_attribution_revision IS NOT a.revision OR a.valuation_attribution_revision IS NOT a.revision",
        "valuation_run_dirty_hour",
        "valuation_run_day_dirty",
    ] {
        let count: i64 = conn
            .query_row(&format!("SELECT count(*) FROM {stale}"), [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0, "still queued after drain: {stale}");
    }
}

fn merge_payload(target: &mut Payload, source: &Payload) {
    target.recorded.cell.merge(&source.recorded.cell).unwrap();
    for (key, quantity) in &source.recorded.quantities {
        crate::report::hourly::valuation::merge_quantity(
            &mut target.recorded.quantities,
            key,
            quantity,
        )
        .unwrap();
    }
    for (key, money) in &source.recorded.money {
        crate::report::hourly::valuation::merge_money(&mut target.recorded.money, key, money)
            .unwrap();
    }
    target.recorded.base_rate_tier_untested_tokens +=
        source.recorded.base_rate_tier_untested_tokens;
    sum(&mut target.metered, source.metered).unwrap();
    target.stamp_disagreement_calls += source.stamp_disagreement_calls;
}

fn unmarked_dictionary_id(conn: &Connection, raw: Option<&str>) -> i64 {
    let (attribution, _) = decode_dictionary_tuple(raw).unwrap();
    match attribution.dictionary_value().unwrap() {
        None => 0,
        Some(text) => intern_summary_value(conn, &text).unwrap(),
    }
}

/// Rewrites one hour's stored attribution cells into the unsplit rows a build at
/// schema 113 would have written for the same calls.
fn rewrite_hour_as_113(conn: &Connection, hour_number: i64) {
    let mut recorded: BTreeMap<(i64, i64, i64, i64), Payload> = BTreeMap::new();
    {
        let mut stmt = conn
            .prepare(
                "SELECT c.currency,c.provider,c.model,c.payload,v.value
                 FROM attribution_cell c JOIN summary_value v ON v.value_id=c.attribution
                 WHERE c.kind=0 AND c.hour_number=?1",
            )
            .unwrap();
        let mut rows = stmt.query([hour_number]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            let currency: i64 = row.get(0).unwrap();
            let provider: i64 = row.get(1).unwrap();
            let model: i64 = row.get(2).unwrap();
            let payload: Payload = serde_json::from_str(&row.get::<_, String>(3).unwrap()).unwrap();
            let raw: Option<String> = row.get(4).unwrap();
            let unmarked = unmarked_dictionary_id(conn, raw.as_deref());
            match recorded.entry((currency, unmarked, provider, model)) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(payload);
                }
                std::collections::btree_map::Entry::Occupied(mut slot) => {
                    merge_payload(slot.get_mut(), &payload);
                }
            }
        }
    }

    type ValuedRow = (
        String,
        Option<String>,
        Option<String>,
        Payload,
        i128,
        crate::valuation::Unvalued,
    );
    let mut valued: BTreeMap<(i64, i64, i64, i64, String), ValuedRow> = BTreeMap::new();
    {
        let mut stmt = conn
            .prepare(
                "SELECT c.currency,c.provider,c.model,c.plan_key,c.plan,c.plan_account,c.plan_record,
                        c.recorded,c.list_numerator,c.unvalued,v.value
                 FROM attribution_valuation_cell c JOIN summary_value v ON v.value_id=c.attribution
                 WHERE c.kind=0 AND c.hour_number=?1",
            )
            .unwrap();
        let mut rows = stmt.query([hour_number]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            let currency: i64 = row.get(0).unwrap();
            let provider: i64 = row.get(1).unwrap();
            let model: i64 = row.get(2).unwrap();
            let plan_key: String = row.get(3).unwrap();
            let plan: String = row.get(4).unwrap();
            let plan_account: Option<String> = row.get(5).unwrap();
            let plan_record: Option<String> = row.get(6).unwrap();
            let payload: Payload = serde_json::from_str(&row.get::<_, String>(7).unwrap()).unwrap();
            let numerator: i128 = row.get::<_, String>(8).unwrap().parse().unwrap();
            let unvalued: crate::valuation::Unvalued =
                serde_json::from_str(&row.get::<_, String>(9).unwrap()).unwrap();
            let raw: Option<String> = row.get(10).unwrap();
            let unmarked = unmarked_dictionary_id(conn, raw.as_deref());
            match valued.entry((currency, unmarked, provider, model, plan_key)) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert((
                        plan,
                        plan_account,
                        plan_record,
                        payload,
                        numerator,
                        unvalued,
                    ));
                }
                std::collections::btree_map::Entry::Occupied(mut slot) => {
                    let entry = slot.get_mut();
                    merge_payload(&mut entry.3, &payload);
                    sum(&mut entry.4, numerator).unwrap();
                    crate::report::hourly::valuation::merge_unvalued(&mut entry.5, &unvalued)
                        .unwrap();
                }
            }
        }
    }

    let tx = conn.unchecked_transaction().unwrap();
    tx.execute(
        "DELETE FROM attribution_cell WHERE kind=0 AND hour_number=?1",
        [hour_number],
    )
    .unwrap();
    for ((currency, attribution, provider, model), payload) in recorded {
        tx.execute(
            "INSERT INTO attribution_cell(kind,hour_number,currency,attribution,provider,model,payload)
             VALUES(0,?1,?2,?3,?4,?5,?6)",
            params![
                hour_number,
                currency,
                attribution,
                provider,
                model,
                serde_json::to_string(&payload).unwrap()
            ],
        )
        .unwrap();
    }
    tx.execute(
        "DELETE FROM attribution_valuation_cell WHERE kind=0 AND hour_number=?1",
        [hour_number],
    )
    .unwrap();
    for (
        (currency, attribution, provider, model, plan_key),
        (plan, plan_account, plan_record, payload, numerator, unvalued),
    ) in valued
    {
        tx.execute(
            "INSERT INTO attribution_valuation_cell(kind,hour_number,currency,attribution,provider,model,plan_key,plan,plan_account,plan_record,recorded,list_numerator,unvalued)
             VALUES(0,?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![
                hour_number,
                currency,
                attribution,
                provider,
                model,
                plan_key,
                plan,
                plan_account,
                plan_record,
                serde_json::to_string(&payload).unwrap(),
                numerator.to_string(),
                serde_json::to_string(&unvalued).unwrap()
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();
}

fn apply_114(conn: &Connection) {
    let migration = crate::store::MIGRATIONS
        .iter()
        .find(|migration| migration.version == 114)
        .unwrap();
    conn.execute_batch(migration.statements).unwrap();
}

fn table_snapshot(conn: &Connection, table: &str) -> Vec<Vec<rusqlite::types::Value>> {
    let mut stmt = conn
        .prepare(&format!("SELECT * FROM {table} ORDER BY 1,2"))
        .unwrap();
    let width = stmt.column_count();
    stmt.query_map([], |row| {
        (0..width)
            .map(|index| row.get::<_, rusqlite::types::Value>(index))
            .collect()
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

fn report_requests() -> Vec<ReportRequest> {
    [
        json!({"grouping":["alfonso"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":3 * fees::DAY_MS}),
        json!({"grouping":["workload"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":3 * fees::DAY_MS}),
        json!({"grouping":["project_id","model"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":3 * fees::DAY_MS}),
        json!({"grouping":["alfonso"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":3 * fees::DAY_MS,"where":{"alfonso":["flow-owner"]}}),
        json!({"grouping":["workload"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":3 * fees::DAY_MS,"where":{"model":["A"]}}),
        json!({"grouping":["model"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":3 * fees::DAY_MS}),
        json!({"grouping":["alfonso","workload","model"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":3 * fees::DAY_MS,"where":{"alfonso":["no-such-owner"]}}),
        json!({"grouping":["alfonso"],"grain":"day","timezone":"Asia/Kolkata","from_ms":KOLKATA_MIDNIGHT,"to_ms":KOLKATA_MIDNIGHT + fees::DAY_MS}),
    ]
    .into_iter()
    .map(|value| serde_json::from_value(value).unwrap())
    .collect()
}

fn select_origin(mut request: ReportRequest, origin: Origin) -> ReportRequest {
    request
        .filters
        .insert("origin".into(), vec![Some(origin.as_str().into())]);
    request
}

fn report_calls(report: &SpendReport) -> u64 {
    report.totals.iter().map(|total| total.events_total).sum()
}

fn assert_cached_origin_report(conn: &Connection, request: &ReportRequest, valuation_table: &str) {
    let (_, statements, _) =
        super::perf_tests::captured(conn, || spend_report(conn, request, NOW).unwrap());
    assert!(statements
        .iter()
        .any(|sql| sql.contains(&format!("FROM {valuation_table} WHERE"))));
    let first_seek = first_recorded_seek_sql(analytics::origin_filter(&request.filters).unwrap());
    // The first-occurrence metadata still needs its index lookup and single
    // bounded seek. The ordinary reader issues ledger queries even for the
    // empty set of live hours; their constant false predicate visits no rows.
    assert!(
        statements
            .iter()
            .filter(|sql| sql.contains("usage_event"))
            .all(|sql| sql == first_dated_ms_sql()
                || *sql == first_seek
                || sql.contains("FROM usage_event WHERE (0) AND")),
        "expected only stored valuation cells and first occurrence: {statements:?}"
    );
}

fn runs_json(conn: &Connection, include: Option<bool>) -> Value {
    let mut body = json!({"v":2,"from_ms":0,"to_ms":3 * fees::DAY_MS,"limit":200,"where":{}});
    if let Some(include) = include {
        body["include_unmanaged"] = json!(include);
    }
    let request: crate::execution::read::ListRequest = serde_json::from_value(body).unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let reply = runs_read::list(
        &tx,
        &request,
        Some("fixture"),
        RunsStatusSnapshot::default(),
        NOW,
        chrono_tz::UTC,
    )
    .unwrap();
    serde_json::to_value(reply).unwrap()
}

fn origin_report_counts(
    conn: &Connection,
    table: &str,
    kind: i64,
    hour: Option<i64>,
    payload_col: &str,
) -> (u64, u64) {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT v.value,json_extract(c.{payload_col},'$.cell.events')
             FROM {table} c JOIN summary_value v ON v.value_id=c.attribution
             WHERE c.kind=?1 AND (?2 IS NULL OR c.hour_number=?2)"
        ))
        .unwrap();
    let mut rows = stmt.query(params![kind, hour]).unwrap();
    let (mut inside, mut outside) = (0_u64, 0_u64);
    while let Some(row) = rows.next().unwrap() {
        let raw: Option<String> = row.get(0).unwrap();
        let (_, origin) = decode_dictionary_tuple(raw.as_deref()).unwrap();
        match origin {
            Origin::Unmanaged => assert!(raw.as_deref().is_some_and(|text| text.starts_with('['))),
            Origin::CortexKit => assert!(raw.as_deref().is_none_or(|text| text.starts_with('{'))),
        }
        let events: u64 = crate::store::read_sql_integer(row, 1).unwrap();
        if origin == Origin::Unmanaged {
            outside += events;
        } else {
            inside += events;
        }
    }
    (inside, outside)
}

#[test]
fn runs_ungrouped_and_report_classifier_share_one_rule_and_default_stays_false() {
    let request: crate::execution::read::ListRequest = serde_json::from_value(json!({
        "v":2,"from_ms":0,"to_ms":1
    }))
    .unwrap();
    assert!(!request.include_unmanaged);

    for producer in usage_origin::UNMANAGED_PRODUCERS {
        for runner in [None, Some("pi"), Some("thalamus"), Some("broca")] {
            let origin = usage_origin::classify(producer, runner);
            match Ungrouped::classify(runner, producer.to_owned()) {
                Ungrouped::Unmanaged(name) => {
                    assert_eq!(origin, Origin::Unmanaged);
                    assert_eq!(name, producer);
                }
                Ungrouped::Earlier("recorded_before_run_data") => {
                    assert_eq!(origin, Origin::CortexKit);
                    assert_eq!(runner, Some("thalamus"));
                }
                Ungrouped::Earlier("not_a_run") => {
                    assert_eq!(origin, Origin::CortexKit);
                    assert_ne!(runner, Some("thalamus"));
                }
                Ungrouped::Earlier(other) => panic!("unexpected earlier reason {other}"),
            }
        }
    }
    for producer in ["broca", "magic-context", "thalamus-harness"] {
        assert_eq!(usage_origin::classify(producer, None), Origin::CortexKit);
        assert!(matches!(
            Ungrouped::classify(None, producer.to_owned()),
            Ungrouped::Earlier(_)
        ));
    }
}

#[test]
fn migration_114_bypasses_mixed_113_cells_and_rebuilds_marked_split_cells() {
    let mut conn = Connection::open_in_memory().unwrap();
    schema_before_114(&conn);
    super::rate(&conn, "A", 1_000_000_000);
    super::plan(
        &conn,
        crate::subscription::PlanLedger::Account,
        "provider",
        "pool",
        0,
        None,
    );
    publish_flow(
        &mut conn,
        "flow-out",
        "flow-owner",
        "flow-workload",
        "flow-project",
    );

    let h = HOUR_MS;
    origin_call(
        &mut conn,
        "out-default",
        "pi",
        None,
        None,
        None,
        Some(h + 1),
        "metered_api",
        10,
        101,
    );
    origin_call(
        &mut conn,
        "in-default",
        "pi",
        Some("thalamus"),
        None,
        None,
        Some(h + 2),
        "metered_api",
        20,
        202,
    );
    origin_call(
        &mut conn,
        "out-flow",
        "claude-code",
        None,
        Some("flow-out"),
        None,
        Some(h + 3),
        "metered_api",
        30,
        303,
    );
    origin_call(
        &mut conn,
        "in-flow",
        "pi",
        Some("thalamus"),
        Some("flow-out"),
        None,
        Some(h + 4),
        "metered_api",
        40,
        404,
    );
    origin_call(
        &mut conn,
        "out-covered",
        "pi",
        None,
        None,
        Some("pool"),
        Some(h + 5),
        "subscription_included",
        50,
        0,
    );
    origin_call(
        &mut conn,
        "in-covered",
        "pi",
        Some("thalamus"),
        None,
        Some("pool"),
        Some(h + 6),
        "subscription_included",
        60,
        0,
    );
    origin_call(
        &mut conn,
        "before-kolkata-midnight",
        "codex",
        None,
        None,
        None,
        Some(KOLKATA_MIDNIGHT - 1),
        "metered_api",
        7,
        77,
    );
    origin_call(
        &mut conn,
        "after-kolkata-midnight",
        "pi",
        Some("thalamus"),
        None,
        None,
        Some(KOLKATA_MIDNIGHT),
        "metered_api",
        8,
        88,
    );
    origin_call(
        &mut conn,
        "h3-in-run",
        "pi",
        Some("thalamus"),
        None,
        None,
        Some(3 * h + 1),
        "metered_api",
        9,
        99,
    );
    origin_call(
        &mut conn,
        "h3-in-push",
        "magic-context",
        None,
        None,
        None,
        Some(3 * h + 2),
        "metered_api",
        11,
        111,
    );

    drain_all(&mut conn);
    let requests = report_requests();
    let origin_cases: Vec<_> = [Origin::CortexKit, Origin::Unmanaged]
        .into_iter()
        .flat_map(|origin| {
            requests
                .iter()
                .cloned()
                .zip(match origin {
                    Origin::CortexKit => [6, 6, 6, 1, 6, 6, 0, 1],
                    Origin::Unmanaged => [4, 4, 4, 1, 4, 4, 0, 0],
                })
                .map(move |(request, calls)| (select_origin(request, origin), calls))
        })
        .collect();
    let expected_reports: Vec<_> = origin_cases
        .iter()
        .map(|(request, calls)| {
            let report = spend_report(&conn, request, NOW).unwrap();
            assert_eq!(report_calls(&report), *calls, "where {:?}", request.filters);
            assert_eq!(report.rate_staleness.measurements_total, calls * 2);
            if let Some(coverage) = &report.attribution_coverage {
                if request.from_ms == Some(KOLKATA_MIDNIGHT) {
                    assert_eq!(coverage.attributed_calls, 0);
                    assert_eq!(coverage.unattributed_calls, *calls);
                    for row in &report.rows {
                        assert_eq!(row.bucket_start_ms, KOLKATA_MIDNIGHT);
                        assert_eq!(row.usage.tokens.counts.input, Some(8));
                        assert_eq!(row.total_nanos, 88);
                    }
                } else {
                    let population = if request.filters["origin"][0].as_deref() == Some("cortexkit")
                    {
                        6
                    } else {
                        4
                    };
                    assert_eq!(coverage.attributed_calls, 1);
                    assert_eq!(coverage.unattributed_calls, population - 1);
                }
                assert!(!report
                    .rows
                    .iter()
                    .any(|row| row.grouping.contains_key("origin")));
            }
            serde_json::to_value(report).unwrap()
        })
        .collect();

    rewrite_hour_as_113(&conn, 1);
    let seam_hour = KOLKATA_MIDNIGHT / h;
    rewrite_hour_as_113(&conn, seam_hour);
    rewrite_hour_as_113(&conn, 3);

    // Simulate an older ordinary valuation cell that still names a real plan
    // for the unmanaged call. The attribution migration leaves it current.
    let plan_record = serde_json::to_string(&PlanRecordId {
        ledger: crate::subscription::PlanLedger::Account,
        provider: "provider".into(),
        identity: "pool".into(),
        effective_from_ms: 0,
    })
    .unwrap();
    assert_eq!(
        conn.execute(
            &format!(
                "UPDATE valuation_cell SET plan='provider',plan_account='pool',plan_record=?1
         WHERE hour_number=1 AND plan='none' AND json_extract(summary_key,'$[0][{}]')='pi'",
                Grouping::Producer as usize,
            ),
            [&plan_record]
        )
        .unwrap(),
        1
    );
    let assert_plan_evidence = |conn: &Connection, label: &str| {
        let mut req: ReportRequest = serde_json::from_value(json!({
            "grouping":["plan","plan_account","account","charge_basis"], "grain":"hour", "timezone":"UTC",
            "from_ms":h, "to_ms":2*h, "where":{"origin":["unmanaged"],"account":["pool"]}
        })).unwrap();
        let report = spend_report(conn, &req, NOW).unwrap();
        assert_eq!(report.rows.len(), 1);
        let row = &report.rows[0];
        assert_eq!(row.grouping["plan"].as_deref(), Some(label));
        assert_eq!(row.grouping["plan_account"], None);
        assert_eq!(row.grouping["account"].as_deref(), Some("pool"));
        assert_eq!(
            row.grouping["charge_basis"].as_deref(),
            Some("subscription_included")
        );
        assert_eq!(row.valuation.deduced.as_ref().unwrap().pending_days, 0);
        assert_eq!(row.valuation.deduced.as_ref().unwrap().nanos, 0);
        for (filter, value) in [("plan", "provider"), ("plan_account", "pool")] {
            req.filters.insert(filter.into(), vec![Some(value.into())]);
            let filtered = spend_report(conn, &req, NOW).unwrap();
            assert!(filtered.rows.is_empty());
            assert_eq!(filtered.undated.events_report_total, 0);
            assert_eq!(filtered.rate_staleness.measurements_total, 0);
            req.filters.remove(filter);
        }
    };
    let assert_fees = |conn: &Connection| {
        // Day 0's one managed pool call earns its whole day. Days 1 and 2 have
        // no pool calls, so their two days of fees remain unspread.
        let managed = spend_report(conn, &requests[0], NOW).unwrap();
        let total = managed
            .totals
            .iter()
            .find(|total| total.currency.as_deref() == Some("USD"))
            .unwrap();
        let runs = runs_json(conn, Some(false));
        assert_eq!(
            runs["totals"]["deduced"]["nanos"].as_i64().unwrap() - total.total_nanos,
            645_161_290
        );
        assert_eq!(runs["totals"]["unspread_fees"]["nanos"], 1_290_322_581);
        assert_eq!(total.valuation.deduced_unspread_nanos, Some(1_290_322_581));
        assert_eq!(
            runs["totals"]["deduced"]["nanos"],
            total.valuation.row.deduced.as_ref().unwrap().nanos
        );
    };

    // Both default-attributed origins now share one unsplit NULL-attribution row at 113.
    let mixed_events: i64 = conn
        .query_row(
            "SELECT json_extract(payload,'$.cell.events') FROM attribution_cell
             WHERE kind=0 AND hour_number=1 AND attribution=0",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(mixed_events, 4);
    let mixed_valued_events: i64 = conn
        .query_row(
            "SELECT sum(json_extract(recorded,'$.cell.events')) FROM attribution_valuation_cell
             WHERE kind=0 AND hour_number=1 AND attribution=0",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(mixed_valued_events, 4);

    // The old payload can satisfy the whole-hour check even though it has lost
    // the split. Migration must invalidate it rather than rely on that check.
    let (unsplit_report, unsplit_sql, _) =
        super::perf_tests::captured(&conn, || spend_report(&conn, &requests[0], NOW).unwrap());
    assert_eq!(report_calls(&unsplit_report), 10);
    assert_eq!(
        unsplit_report
            .attribution_coverage
            .unwrap()
            .attributed_calls,
        2
    );
    assert!(unsplit_sql
        .iter()
        .any(|s| s.contains("FROM attribution_valuation_cell WHERE")));
    assert!(!unsplit_sql
        .iter()
        .any(|s| s.contains("session,run_ref,flow_ref")));

    let runs_default = runs_json(&conn, None);
    let runs_false = runs_json(&conn, Some(false));
    let runs_true = runs_json(&conn, Some(true));
    assert_eq!(runs_default, runs_false, "Runs switch defaults to false");
    assert!(runs_false["totals"].get("unmanaged").is_none());
    assert!(runs_true["totals"]["unmanaged"]
        .as_array()
        .is_some_and(|rows| !rows.is_empty()));
    assert_ne!(runs_true["totals"], runs_false["totals"]);

    let member_id: i64 = conn
        .query_row(
            "SELECT weight_member FROM valuation_run_cell WHERE weight_member IS NOT NULL LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    for (table, time, owner) in [
        ("valuation_run_cell", "hour_number=1", "unmanaged"),
        (
            "valuation_run_hour_global",
            "hour_number=1",
            "sum-unmanaged",
        ),
        ("valuation_run_day", "day=0", "sum-unmanaged"),
    ] {
        let changed = conn.execute(&format!(
            "UPDATE {table} SET weight_member=?1,weight_hi=list_hi,weight_lo=list_lo
             WHERE {time} AND owner_id=(SELECT local_id FROM execution_local_id WHERE kind=?2 AND name='pi')"
        ), params![member_id, owner]).unwrap();
        assert!(
            changed > 0,
            "legacy {table} cell needs a recorded outside weight"
        );
    }
    assert_eq!(
        runs_json(&conn, Some(true)),
        runs_true,
        "legacy unmanaged rollups carry no fee weight"
    );

    let summaries_before = table_snapshot(&conn, "summary_hour");
    let valuations_before = table_snapshot(&conn, "valuation_hour");
    let atoms_before = table_snapshot(&conn, "summary_atom_hour");
    let hour_revisions = |conn: &Connection, hour: i64| -> (i64, i64, i64) {
        conn.query_row(
            "SELECT revision,summary_attribution_revision,valuation_attribution_revision FROM attribution_hour WHERE kind=0 AND hour_number=?1",
            [hour],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
    };
    let hour1_rev = hour_revisions(&conn, 1);
    let hour3_rev = hour_revisions(&conn, 3);
    assert_eq!(hour1_rev.1, hour1_rev.0);
    assert_eq!(hour1_rev.2, hour1_rev.0);

    let hour3_stored_before: Vec<Vec<rusqlite::types::Value>> = {
        let mut stmt = conn
            .prepare("SELECT * FROM attribution_valuation_cell WHERE kind=0 AND hour_number=3 ORDER BY 1,2,3,4,5,6,7")
            .unwrap();
        let width = stmt.column_count();
        stmt.query_map([], |row| {
            (0..width)
                .map(|i| row.get::<_, rusqlite::types::Value>(i))
                .collect()
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
    };

    apply_114(&conn);

    assert_plan_evidence(&conn, "none");
    assert_fees(&conn);

    let dirty = conn.unchecked_transaction().unwrap();
    dirty
        .execute(
            "UPDATE summary_hour SET revision=revision+1 WHERE kind=0 AND hour_number=1",
            [],
        )
        .unwrap();
    assert_plan_evidence(&dirty, "none");
    dirty.rollback().unwrap();
    let pending = conn.unchecked_transaction().unwrap();
    pending
        .execute(
            "UPDATE valuation_hour SET state='not_yet_valued' WHERE kind=0 AND hour_number=1",
            [],
        )
        .unwrap();
    assert_plan_evidence(&pending, "pending");
    pending.rollback().unwrap();

    assert_eq!(table_snapshot(&conn, "summary_hour"), summaries_before);
    assert_eq!(table_snapshot(&conn, "valuation_hour"), valuations_before);
    assert_eq!(table_snapshot(&conn, "summary_atom_hour"), atoms_before);
    assert_eq!(
        hour_revisions(&conn, 1),
        (hour1_rev.0 + 1, hour1_rev.1, hour1_rev.2)
    );
    assert_eq!(
        hour_revisions(&conn, 3),
        hour3_rev,
        "inside-only clean hour is untouched"
    );

    let queued_runs: BTreeSet<i64> = conn
        .prepare("SELECT hour_number FROM valuation_run_dirty_hour WHERE kind=0")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(queued_runs, BTreeSet::from([1, seam_hour]));

    {
        let mut valuer = Valuer::new(&conn, NOW).unwrap();
        let ready_hours = valuer.ready_hours(0, fees::DAY_MS).unwrap();
        assert!(
            !ready_hours.contains(&1),
            "queued Runs hour is not served from cache"
        );
        assert!(
            ready_hours.contains(&3),
            "untouched inside-only Runs hour stays cached"
        );
        let ready_days = valuer.ready_days(0, fees::DAY_MS, &ready_hours).unwrap();
        assert!(
            !ready_days.contains(&0),
            "day with a queued hour is not served from day cache"
        );
    }

    // Poison hour 1's bypassed stored valuation numerators: if any stale row is read
    // for hour 1, its list value changes. Hour 3 is current and keeps serving cache.
    conn.execute(
        "UPDATE attribution_valuation_cell SET list_numerator='999999999999999' WHERE kind=0 AND hour_number=1",
        [],
    )
    .unwrap();
    for ((request, _), expected) in origin_cases.iter().zip(&expected_reports) {
        let got = serde_json::to_value(spend_report(&conn, request, NOW).unwrap()).unwrap();
        assert_eq!(
            &got, expected,
            "live fallback changed answers after upgrade"
        );
    }
    let hour3_stored_after: Vec<Vec<rusqlite::types::Value>> = {
        let mut stmt = conn
            .prepare("SELECT * FROM attribution_valuation_cell WHERE kind=0 AND hour_number=3 ORDER BY 1,2,3,4,5,6,7")
            .unwrap();
        let width = stmt.column_count();
        stmt.query_map([], |row| {
            (0..width)
                .map(|i| row.get::<_, rusqlite::types::Value>(i))
                .collect()
        })
        .unwrap()
        .map(Result::unwrap)
        .collect()
    };
    assert_eq!(hour3_stored_after, hour3_stored_before);
    let (_, bypass_sql, _) =
        super::perf_tests::captured(&conn, || spend_report(&conn, &requests[0], NOW).unwrap());
    assert!(
        bypass_sql
            .iter()
            .any(|s| s.contains("session,run_ref,flow_ref")),
        "stale hours read live right after upgrade: {bypass_sql:?}"
    );
    assert!(
        bypass_sql
            .iter()
            .any(|s| s.contains("FROM attribution_valuation_cell WHERE")),
        "current inside-only hour 3 still serves stored cells: {bypass_sql:?}"
    );
    assert_eq!(runs_json(&conn, None), runs_default);
    assert_eq!(runs_json(&conn, Some(false)), runs_false);
    assert_eq!(runs_json(&conn, Some(true)), runs_true);

    // Drain immediately with this build: marked split cells must be published.
    drain_all(&mut conn);
    assert_plan_evidence(&conn, "none");
    assert_fees(&conn);
    assert_eq!(table_snapshot(&conn, "summary_hour"), summaries_before);
    assert_eq!(table_snapshot(&conn, "valuation_hour"), valuations_before);
    assert_eq!(table_snapshot(&conn, "summary_atom_hour"), atoms_before);

    let h1_after = hour_revisions(&conn, 1);
    assert_eq!(h1_after.1, h1_after.0);
    assert_eq!(h1_after.2, h1_after.0);

    // Group stored cells by decoded (origin, inner attribution) and verify exact split counts.
    let mut stored_groups: BTreeMap<(Origin, Attribution), u64> = BTreeMap::new();
    {
        let mut stmt = conn
            .prepare(
                "SELECT v.value,json_extract(c.recorded,'$.cell.events')
                 FROM attribution_valuation_cell c JOIN summary_value v ON v.value_id=c.attribution
                 WHERE c.kind=0 AND c.hour_number=1",
            )
            .unwrap();
        let mut rows = stmt.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            let raw: Option<String> = row.get(0).unwrap();
            let (inner, origin) = decode_dictionary_tuple(raw.as_deref()).unwrap();
            if origin == Origin::Unmanaged {
                assert!(raw.as_deref().is_some_and(|text| text.starts_with('[')));
            } else {
                assert!(raw.is_none() || raw.as_deref().is_some_and(|text| text.starts_with('{')));
            }
            *stored_groups.entry((origin, inner)).or_default() +=
                crate::store::read_sql_integer::<u64>(row, 1).unwrap();
        }
    }
    assert_eq!(
        stored_groups.len(),
        4,
        "both origins split by inner attribution: {stored_groups:?}"
    );
    let events_for = |origin: Origin, alfonso: Option<&str>| -> u64 {
        stored_groups
            .iter()
            .find(|((o, inner), _)| *o == origin && inner.alfonso.as_deref() == alfonso)
            .map(|(_, events)| *events)
            .unwrap_or_else(|| panic!("missing group {origin:?} {alfonso:?}"))
    };
    assert_eq!(events_for(Origin::Unmanaged, None), 2);
    assert_eq!(events_for(Origin::CortexKit, None), 2);
    assert_eq!(events_for(Origin::Unmanaged, Some("flow-owner")), 1);
    assert_eq!(events_for(Origin::CortexKit, Some("flow-owner")), 1);
    let outside_flow = stored_groups
        .iter()
        .find(|((o, inner), _)| *o == Origin::Unmanaged && inner.alfonso.is_some())
        .map(|((_, inner), _)| inner.clone())
        .unwrap();
    let inside_flow = stored_groups
        .iter()
        .find(|((o, inner), _)| *o == Origin::CortexKit && inner.alfonso.is_some())
        .map(|((_, inner), _)| inner.clone())
        .unwrap();
    assert_eq!(
        outside_flow, inside_flow,
        "marker never alters the inner attribution tuple"
    );
    assert_eq!(outside_flow.workload.as_deref(), Some("flow-workload"));

    assert_eq!(
        origin_report_counts(&conn, "attribution_cell", 0, Some(1), "payload"),
        (3, 3)
    );
    assert_eq!(
        origin_report_counts(&conn, "attribution_valuation_cell", 0, Some(1), "recorded"),
        (3, 3)
    );
    let runs_marked: i64 = conn
        .query_row(
            "SELECT count(*) FROM valuation_run_cell c JOIN summary_value v ON v.value_id=c.attribution WHERE v.value LIKE '[%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        runs_marked, 0,
        "Runs cells never carry the attribution origin marker"
    );

    for ((request, _), expected) in origin_cases.iter().zip(&expected_reports) {
        let got = serde_json::to_value(spend_report(&conn, request, NOW).unwrap()).unwrap();
        assert_eq!(
            &got, expected,
            "rebuilt split cells changed attribution answers"
        );
    }
    for origin in [Origin::CortexKit, Origin::Unmanaged] {
        for (index, table) in [(0, "attribution_valuation_cell"), (5, "valuation_cell")] {
            assert_cached_origin_report(
                &conn,
                &select_origin(requests[index].clone(), origin),
                table,
            );
        }
    }
    assert_eq!(runs_json(&conn, None), runs_default);
    assert_eq!(runs_json(&conn, Some(false)), runs_false);
    assert_eq!(runs_json(&conn, Some(true)), runs_true);

    {
        let mut valuer = Valuer::new(&conn, NOW).unwrap();
        let ready_hours = valuer.ready_hours(0, fees::DAY_MS).unwrap();
        assert!(ready_hours.contains(&1) && ready_hours.contains(&3));
        let ready_days = valuer.ready_days(0, fees::DAY_MS, &ready_hours).unwrap();
        assert!(
            ready_days.contains(&0),
            "rebuilt Runs day is served from day cache again"
        );
    }
}

#[test]
fn drain_immediately_after_114_splits_clean_dirty_and_undated_cells_and_answers() {
    let mut conn = Connection::open_in_memory().unwrap();
    schema_before_114(&conn);
    super::rate(&conn, "A", 1_000_000_000);
    publish_flow(&mut conn, "flow-b", "owner-b", "workload-b", "project-b");
    let h = HOUR_MS;

    // Hour 1 is clean and mixed; hour 2 starts built and later becomes dirty.
    origin_call(
        &mut conn,
        "h1-out",
        "pi",
        None,
        None,
        None,
        Some(h + 1),
        "metered_api",
        5,
        40,
    );
    origin_call(
        &mut conn,
        "h1-in",
        "pi",
        Some("thalamus"),
        None,
        None,
        Some(h + 2),
        "metered_api",
        6,
        50,
    );
    origin_call(
        &mut conn,
        "h2-out-before",
        "codex",
        None,
        None,
        None,
        Some(2 * h + 1),
        "metered_api",
        7,
        60,
    );
    origin_call(
        &mut conn,
        "h2-in",
        "pi",
        Some("thalamus"),
        Some("flow-b"),
        None,
        Some(2 * h + 2),
        "metered_api",
        8,
        70,
    );
    origin_call(
        &mut conn,
        "u-out",
        "gemini",
        None,
        None,
        None,
        None,
        "metered_api",
        3,
        20,
    );
    origin_call(
        &mut conn,
        "u-in",
        "pi",
        Some("thalamus"),
        None,
        None,
        None,
        "metered_api",
        4,
        30,
    );
    drain_all(&mut conn);
    rewrite_hour_as_113(&conn, 1);
    rewrite_hour_as_113(&conn, 2);

    // A late standalone OpenCode call invalidates hour 2 after schema 113
    // stored that hour's totals.
    origin_call(
        &mut conn,
        "h2-out-late",
        "opencode",
        None,
        None,
        None,
        Some(2 * h + 50),
        "metered_api",
        9,
        90,
    );
    let dirty: i64 = conn
        .query_row(
            "SELECT count(*) FROM summary_dirty_hour WHERE kind=0 AND hour_number=2",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(dirty, 1);

    apply_114(&conn);
    // Drain immediately after the migration, with no report read in between.
    drain_all(&mut conn);

    assert_eq!(
        origin_report_counts(&conn, "attribution_cell", 0, None, "payload"),
        (2, 3),
        "every dated attribution_cell is already split by origin"
    );
    assert_eq!(
        origin_report_counts(&conn, "attribution_cell", 1, None, "payload"),
        (1, 1),
        "undated attribution_cell is already split by origin"
    );
    assert_eq!(
        origin_report_counts(&conn, "attribution_valuation_cell", 0, None, "recorded"),
        (2, 3),
        "every dated attribution_valuation_cell is already split by origin"
    );

    let request: ReportRequest = serde_json::from_value(
        json!({"grouping":["alfonso"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":fees::DAY_MS * 3}),
    )
    .unwrap();
    let cases = [
        (select_origin(request.clone(), Origin::CortexKit), 2, 1),
        (select_origin(request, Origin::Unmanaged), 3, 0),
    ];
    let cached = cases.each_ref().map(|(request, calls, attributed)| {
        let report = spend_report(&conn, request, NOW).unwrap();
        assert_eq!(report_calls(&report), *calls);
        let coverage = report.attribution_coverage.as_ref().unwrap();
        assert_eq!(coverage.attributed_calls, *attributed);
        assert_eq!(coverage.unattributed_calls, calls - attributed);
        serde_json::to_value(report).unwrap()
    });

    conn.execute("UPDATE attribution_hour SET revision=revision+1", [])
        .unwrap();
    for ((request, _, _), expected) in cases.iter().zip(cached) {
        let live = spend_report(&conn, request, NOW).unwrap();
        assert_eq!(
            expected,
            serde_json::to_value(live).unwrap(),
            "stored marked cells and live reduction agree for {:?}",
            request.filters,
        );
    }
}
