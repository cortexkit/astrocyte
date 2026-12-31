use super::*;
use crate::broca::{record_scope_in_tx, CallKind, ScopeStamp};
use crate::plan_credit::PlanCredit;
use crate::report::hourly;

const SIGN_IN: &str = "chatgpt:openai";
const OTHER_SIGN_IN: &str = "chatgpt:openai:second";
const CONFIRMED: &str = r#"{"credit_billing":{"price_is_estimated":false}}"#;
const ESTIMATED: &str = r#"{"credit_billing":{"price_is_estimated":true}}"#;
const MINUTE: i64 = 60_000;

fn instant(text: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(text)
        .unwrap()
        .timestamp_millis()
}

fn record(
    conn: &mut Connection,
    model: &str,
    at: i64,
    payer: &str,
    mark: Option<PlanCredit>,
    measurements: &[(&str, Option<i64>)],
) -> String {
    let mut call: ingest::EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca", "producer_ref":model, "model":model, "provider":"openai",
        "occurred_at_ms":at, "charge_basis":"metered_api", "auth_selection":"fixture-route"
    }))
    .unwrap();
    call.runner = Some("broca".into());
    call.resolved_credential = Some(payer.into());
    call.plan_credit = mark;
    call.measurements = measurements
        .iter()
        .map(|(role, units)| crate::test_support::measurement(role, *units))
        .collect();
    let tx = conn.transaction().unwrap();
    let initial = ingest::record_event_in_tx(&tx, &call, at, ingest::DeliveryPath::Read).unwrap();
    tx.commit().unwrap();
    let tx = conn.transaction().unwrap();
    let replay =
        ingest::record_event_in_tx(&tx, &call, at + 1, ingest::DeliveryPath::Read).unwrap();
    assert_eq!(
        replay.disposition,
        ingest::RecordDisposition::ExactRedelivery
    );
    assert_eq!(initial.event_id, replay.event_id);
    let stamp = ScopeStamp {
        agent_id: Some(model.into()),
        ..Default::default()
    };
    assert_eq!(
        record_scope_in_tx(&tx, model, CallKind::Segment, &stamp).unwrap(),
        1
    );
    tx.commit().unwrap();
    initial.event_id
}

fn price(conn: &Connection, event: &str, role: &str, currency: &str, nanos: i64, catalog: &str) {
    conn.execute("UPDATE usage_event SET currency=?2,pricing_generation=pricing_generation+1 WHERE event_id=?1", params![event, currency]).unwrap();
    conn.execute(
        "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
            basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,
            resolved_at_ms,catalog_entry,supersedes,origin,recorded_at_ms)
         SELECT e.event_key,?2,'token',e.pricing_generation,'priced','metered_api',0,?3,?4,1,9,
                'unknown','fixture',e.occurred_at_ms,?5,
                (SELECT h.charge_key FROM priced_charge h WHERE h.event_key=e.event_key AND h.role=?2
                 ORDER BY h.pricing_generation DESC LIMIT 1),'pricing_pass',e.recorded_at_ms
         FROM usage_event e WHERE e.event_id=?1",
        params![event, role, currency, nanos, catalog],
    ).unwrap();
}

fn list_rates(conn: &Connection, model: &str) {
    let prices = json!([{"from_ms":0,"until_ms":null,"state":"value","value":{
        "state":"priced","units":1_000_000,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}
    }}]);
    let history = serde_json::from_value(json!({
        "source":"synthetic", "provider_id":"openai", "model_id":model,
        "fact_prefix":"rate.", "eras":[], "served_by_key":{"rate.input":prices,"rate.output":prices}
    }))
    .unwrap();
    publish(conn, &fetched(history, "openai", model, None).unwrap(), 1).unwrap();
}

fn extras(
    nanos: i64,
    estimated_nanos: i64,
    calls: u64,
    estimated_calls: u64,
    unpriced_calls: u64,
) -> PaidExtras {
    PaidExtras {
        nanos,
        estimated_nanos,
        calls,
        estimated_calls,
        unpriced_calls,
    }
}

fn request(grain: &str, timezone: &str, grouping: &[&str]) -> ReportRequest {
    ReportRequest {
        grain: grain.into(),
        timezone: timezone.into(),
        grouping: grouping.iter().map(ToString::to_string).collect(),
        ..Default::default()
    }
}

fn currency_total<'a>(report: &'a SpendReport, currency: Option<&str>) -> &'a SpendTotal {
    report
        .totals
        .iter()
        .find(|total| total.currency.as_deref() == currency)
        .unwrap()
}

fn without_extras(mut value: serde_json::Value) -> serde_json::Value {
    for collection in ["rows", "totals"] {
        for row in value[collection].as_array_mut().unwrap() {
            row.as_object_mut().unwrap().remove("paid_extras");
        }
    }
    value
}

fn reopened(conn: &Connection) -> Connection {
    let mut copy = Connection::open_in_memory().unwrap();
    let backup = rusqlite::backup::Backup::new(conn, &mut copy).unwrap();
    assert_eq!(backup.step(-1).unwrap(), rusqlite::backup::StepResult::Done);
    drop(backup);
    crate::store::initialize_connection(&copy).unwrap();
    copy
}

fn refund(conn: &Connection, event: &str, at: i64) {
    conn.execute(
        "INSERT INTO adjustment(adjustment_id,event_key,currency,amount_nanos,reason,occurred_at_ms,recorded_at_ms,origin)
         SELECT 'fixture-refund',event_key,'USD',-21,'refund',?2,?2,'operator'
         FROM usage_event WHERE event_id=?1",
        params![event, at],
    ).unwrap();
}

#[test]
fn spend_report_paid_extras_match_recorded_valuation_and_attribution_across_a_month_edge() {
    let mut conn = conn();
    let seam = instant("2025-01-31T18:30:00Z");
    let before = seam - 10 * MINUTE;
    let after = seam + 10 * MINUTE;
    let now = seam + 2 * fees::DAY_MS;
    let confirmed = PlanCredit::new(false, Some(true));
    let routed = PlanCredit::new(true, None);
    let declined = PlanCredit::new(true, Some(false));

    // History can represent a synthetic dollar allowance on this sign-in.
    conn.execute(
        "INSERT INTO vault_allowance_history VALUES(?1,'2025-02','1','usd',1)",
        [OTHER_SIGN_IN],
    )
    .unwrap();
    let allowance = record(
        &mut conn,
        "allowance",
        after,
        OTHER_SIGN_IN,
        confirmed,
        &[("input", Some(10)), ("output", Some(2))],
    );
    price(&conn, &allowance, "input", "USD", 2_000_000_000, CONFIRMED);
    price(&conn, &allowance, "output", "USD", 1_000_000_000, ESTIMATED);
    let partial = record(
        &mut conn,
        "partial",
        before,
        SIGN_IN,
        confirmed,
        &[
            ("input", Some(2)),
            ("output", Some(3)),
            ("reasoning", Some(1)),
        ],
    );
    price(&conn, &partial, "input", "USD", 999, "{}");
    price(&conn, &partial, "input", "USD", 200, CONFIRMED);
    price(&conn, &partial, "output", "USD", 50, ESTIMATED);
    refund(&conn, &partial, before);

    for (model, mark, currency, amount, evidence) in [
        ("explicit-false", declined, "USD", 7, "{}"),
        ("unmarked", None, "USD", 88, "{}"),
        ("priced-zero", routed, "USD", 0, ESTIMATED),
        ("euro", routed, "EUR", 9, CONFIRMED),
    ] {
        let event = record(
            &mut conn,
            model,
            after + HOUR_MS,
            SIGN_IN,
            mark,
            &[("input", Some(amount))],
        );
        // A later basis correction does not change the original evidence.
        conn.execute("UPDATE usage_event SET charge_basis='metered_api',pricing_generation=pricing_generation+1 WHERE event_id=?1 AND charge_basis<>'metered_api'", [&event]).unwrap();
        price(&conn, &event, "input", currency, amount, evidence);
    }
    record(
        &mut conn,
        "pending",
        after,
        SIGN_IN,
        routed,
        &[("input", None)],
    );
    record(&mut conn, "no-measurement", after, SIGN_IN, confirmed, &[]);
    let zero = record(
        &mut conn,
        "declined-zero",
        after,
        SIGN_IN,
        confirmed,
        &[("input", Some(0))],
    );
    crate::report::tests::unpriced_head(&conn, &zero, "input", "token", "no_rate");
    for model in [
        "allowance",
        "partial",
        "explicit-false",
        "unmarked",
        "priced-zero",
        "euro",
        "pending",
        "no-measurement",
        "declined-zero",
    ] {
        list_rates(&conn, model);
    }

    let mut plain = reopened(&conn);
    plain.execute_batch("DROP TABLE plan_credit").unwrap();
    crate::test_support::add_plan_credit_schema_for_historical_report(&plain);
    let zone = chrono_tz::Asia::Kolkata;
    let mut cases = [
        request("day", "Asia/Kolkata", &[]),
        request("hour", "UTC", &["model"]),
        request("range", "Asia/Kolkata", &["alfonso", "model"]),
        request("day", "UTC", &["plan"]),
    ];
    cases[1].from_ms = Some(seam - HOUR_MS);
    cases[1].to_ms = Some(seam + 2 * HOUR_MS);
    cases[2].from_ms = Some(seam - fees::DAY_MS);
    cases[2].to_ms = Some(seam + fees::DAY_MS);
    cases[3]
        .filters
        .insert("plan".into(), vec![Some("api".into())]);
    let mut dirty = Vec::new();
    for maintenance in [false, true] {
        if maintenance {
            summaries(&mut conn);
            drain(&mut conn);
            summaries(&mut plain);
            drain(&mut plain);
            conn = reopened(&conn);
        }
        for (i, request) in cases.iter().enumerate() {
            let report = spend_report_in_zone(&conn, request, now, zone).unwrap();
            let usd = currency_total(&report, Some("USD"));
            assert_eq!(usd.total_nanos, 2_000_000_324, "{request:?}");
            assert_eq!(usd.allowance_credit, AllowanceCredit::usd(1_000_000_000));
            assert_eq!(
                usd.paid_extras,
                Some(extras(3_000_000_250, 1_000_000_050, 3, 3, 1))
            );
            assert_eq!(
                currency_total(&report, Some("EUR")).paid_extras,
                Some(extras(9, 9, 1, 1, 0))
            );
            assert_eq!(
                currency_total(&report, None).paid_extras,
                Some(extras(0, 0, 3, 1, 2))
            );
            if request.grouping.iter().any(|name| name == "model") {
                for (model, expected) in [
                    (
                        "allowance",
                        Some(extras(3_000_000_000, 1_000_000_000, 1, 1, 0)),
                    ),
                    ("partial", Some(extras(250, 50, 1, 1, 1))),
                    ("priced-zero", Some(extras(0, 0, 1, 1, 0))),
                    ("declined-zero", Some(extras(0, 0, 1, 0, 0))),
                    ("euro", Some(extras(9, 9, 1, 1, 0))),
                    ("pending", Some(extras(0, 0, 1, 1, 1))),
                    ("no-measurement", Some(extras(0, 0, 1, 0, 1))),
                    ("explicit-false", None),
                    ("unmarked", None),
                ] {
                    let row = report
                        .rows
                        .iter()
                        .find(|row| row.grouping["model"].as_deref() == Some(model))
                        .unwrap();
                    assert_eq!(row.paid_extras, expected, "{model}: {request:?}");
                    match model {
                        "allowance" => assert_eq!(row.total_nanos, 2_000_000_000),
                        "partial" => assert_eq!(row.total_nanos, 229),
                        _ => {}
                    }
                }
            }
            let json = serde_json::to_value(report).unwrap();
            assert_eq!(
                without_extras(json.clone()),
                serde_json::to_value(spend_report_in_zone(&plain, request, now, zone).unwrap())
                    .unwrap()
            );
            // Valuation readiness and fees can differ before the cache is built;
            // only the recorded subset should be identical across those reads.
            let subset: Vec<_> = json["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["paid_extras"].clone())
                .collect();
            if maintenance {
                assert_eq!(subset, dirty[i]);
            } else {
                dirty.push(subset);
            }
        }
    }
    let utc = request("day", "UTC", &[]);
    let cached = hourly::spend(&conn, &utc, now, true).unwrap().unwrap();
    assert_eq!(
        currency_total(&cached, Some("USD")).paid_extras,
        Some(extras(3_000_000_250, 1_000_000_050, 3, 3, 1))
    );
    assert_eq!(
        cached,
        crate::report::spend_report_base(&conn, &utc, now, None, true).unwrap()
    );
    let month = ReportRequest {
        from_ms: Some(seam),
        to_ms: Some(seam + fees::DAY_MS),
        ..request("day", "Asia/Kolkata", &[])
    };
    let month = spend_report_in_zone(&conn, &month, now, zone).unwrap();
    assert_eq!(
        currency_total(&month, Some("USD")).paid_extras,
        Some(extras(3_000_000_000, 1_000_000_000, 2, 2, 0))
    );
}

#[test]
fn spend_report_paid_extras_follow_repricing_and_effective_basis_in_dirty_and_rebuilt_hours() {
    let mut conn = conn();
    let marked = PlanCredit::new(false, Some(true));
    let call = record(
        &mut conn,
        "repriced",
        1,
        SIGN_IN,
        marked,
        &[("input", Some(10)), ("output", Some(2))],
    );
    price(&conn, &call, "input", "USD", 20, CONFIRMED);
    price(&conn, &call, "output", "USD", 5, ESTIMATED);
    let waiting = record(
        &mut conn,
        "corrected",
        2,
        SIGN_IN,
        PlanCredit::new(true, None),
        &[],
    );
    list_rates(&conn, "repriced");
    list_rates(&conn, "corrected");
    let report = |conn: &Connection, paid, unfinished| {
        for grouping in [&["plan"][..], &["model", "alfonso"][..], &[]] {
            let report = spend_report(conn, &request("day", "UTC", grouping), HOUR_MS).unwrap();
            assert_eq!(currency_total(&report, Some("USD")).paid_extras, Some(paid));
            assert_eq!(currency_total(&report, None).paid_extras, unfinished);
        }
    };
    summaries(&mut conn);
    drain(&mut conn);
    report(&conn, extras(25, 5, 1, 1, 0), Some(extras(0, 0, 1, 1, 1)));
    price(&conn, &call, "output", "USD", 9, CONFIRMED);
    for (basis, expected) in [
        ("subscription_included", None),
        ("metered_api", Some(extras(0, 0, 1, 1, 1))),
    ] {
        conn.execute("UPDATE usage_event SET charge_basis=?1,pricing_generation=pricing_generation+1 WHERE event_id=?2", params![basis, waiting]).unwrap();
        assert!(conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM summary_dirty_hour WHERE kind=0 AND hour_number=0)",
                [],
                |row| row.get::<_, bool>(0)
            )
            .unwrap());
        report(&conn, extras(29, 0, 1, 0, 0), expected);
        summaries(&mut conn);
        drain(&mut conn);
        report(&conn, extras(29, 0, 1, 0, 0), expected);
    }
}

#[test]
fn spend_report_paid_extras_fault_is_selected_by_group_and_does_not_pin_maintenance() {
    let mut conn = conn();
    let marked = PlanCredit::new(false, Some(true));
    let first = record(
        &mut conn,
        "fault",
        1,
        SIGN_IN,
        marked,
        &[("input", Some(1))],
    );
    let neighbor = record(
        &mut conn,
        "neighbor",
        2,
        SIGN_IN,
        marked,
        &[("input", Some(1))],
    );
    price(&conn, &first, "input", "USD", 11, CONFIRMED);
    price(&conn, &neighbor, "input", "USD", 22, CONFIRMED);
    for model in ["fault", "neighbor", "later"] {
        list_rates(&conn, model);
    }
    summaries(&mut conn);
    drain(&mut conn);
    price(
        &conn,
        &first,
        "input",
        "USD",
        13,
        r#"{"credit_billing":{"price_is_estimated":null}}"#,
    );

    let at = 2 * HOUR_MS + 1;
    let later = record(
        &mut conn,
        "later",
        at,
        SIGN_IN,
        marked,
        &[("input", Some(1))],
    );
    price(&conn, &later, "input", "USD", 33, ESTIMATED);
    let check = |conn: &Connection| {
        for dimension in ["model", "alfonso"] {
            let mut query = ReportRequest {
                from_ms: Some(0),
                to_ms: Some(4 * HOUR_MS),
                ..request("hour", "UTC", &[dimension])
            };
            assert!(
                matches!(spend_report(conn, &query, 4 * HOUR_MS), Err(error) if PaidExtraError::is_integrity(&error))
            );
            query
                .filters
                .insert(dimension.into(), vec![Some("neighbor".into())]);
            assert_eq!(
                spend_report(conn, &query, 4 * HOUR_MS).unwrap().totals[0].paid_extras,
                Some(extras(22, 0, 1, 0, 0))
            );
            query.filters.clear();
            query.from_ms = Some(2 * HOUR_MS);
            query.to_ms = Some(3 * HOUR_MS);
            assert_eq!(
                spend_report(conn, &query, 4 * HOUR_MS).unwrap().totals[0].paid_extras,
                Some(extras(33, 33, 1, 1, 0))
            );
        }
        let mut plan = request("day", "UTC", &["plan"]);
        plan.filters
            .insert("plan".into(), vec![Some("none".into())]);
        assert!(spend_report(conn, &plan, 4 * HOUR_MS)
            .unwrap()
            .rows
            .is_empty());
        let coverage = ledger_coverage(conn, &LedgerCoverageRequest {}, 4 * HOUR_MS).unwrap();
        assert_eq!((coverage.events_total, coverage.events_unpriced), (3, 0));
        let classes = work_class_report(conn, &WorkClassReportRequest {}).unwrap();
        assert_eq!(classes.rows[0].cost_sample_n, 3);
        assert_eq!(classes.rows[0].p50_nanos, Some(22));
        let subscriptions = subscription_report(conn, &SubscriptionReportRequest {}).unwrap();
        assert!(subscriptions.rows.is_empty() && subscriptions.credential_rows.is_empty());
    };
    check(&conn);

    let mut maintenance = SummaryMaintenance::default();
    conn.execute("UPDATE summary_audit_state SET next_due_ms=0", [])
        .unwrap();
    let mut now = 5 * HOUR_MS;
    let mut audited = Vec::new();
    let mut rebuilt = Vec::new();
    let mut saw_error = false;
    for _ in 0..12 {
        match maintenance.read_chunk(&conn, now) {
            Err(error) if PaidExtraError::is_integrity(&error) => {
                saw_error = true;
                maintenance.defer_after_error(now);
                assert!(!maintenance.read_chunk(&conn, now + HOUR_MS - 1).unwrap());
                now += HOUR_MS;
            }
            Ok(true) => {
                let tx = conn.transaction().unwrap();
                let outcome = maintenance.publish(&tx, now).unwrap();
                tx.commit().unwrap();
                if outcome.audit_completed {
                    break;
                }
                if outcome.audited {
                    audited.push(outcome.hour.unwrap().1);
                }
                if outcome.published {
                    rebuilt.push(outcome.hour.unwrap().1);
                }
            }
            other => panic!("unexpected maintenance step: {other:?}"),
        }
    }
    assert!(saw_error);
    assert_eq!(rebuilt, [2]);
    assert_eq!(audited, [0, 2]);
    assert_eq!(
        conn.query_row("SELECT hour_number FROM summary_dirty_hour", [], |row| row
            .get::<_, i64>(
            0
        ))
        .unwrap(),
        0
    );
    prepare(&mut conn);
    let mut valuations = ValuationMaintenance::default();
    let mut earlier_fault = false;
    for _ in 0..12 {
        match valuations.read_chunk(&conn, now) {
            Ok(true) => {
                let tx = conn.transaction().unwrap();
                assert!(valuations.publish(&tx).unwrap());
                tx.commit().unwrap();
            }
            Err(error) if PaidExtraError::is_integrity(&error) => earlier_fault = true,
            Ok(false) => (),
            Err(error) => panic!("unexpected valuation error: {error:?}"),
        }
        let ready = execution::Valuer::new(&conn, now)
            .unwrap()
            .ready_hours(0, 3 * HOUR_MS)
            .unwrap();
        if earlier_fault && ready.contains(&2) {
            assert!(!ready.contains(&0));
            break;
        }
    }
    assert!(earlier_fault);
    assert_eq!(state(&conn, 2), "built");
    assert_eq!(
        execution::Valuer::new(&conn, now)
            .unwrap()
            .ready_hours(0, 3 * HOUR_MS)
            .unwrap(),
        BTreeSet::from([2])
    );
    check(&reopened(&conn));

    price(&conn, &first, "input", "USD", 13, CONFIRMED);
    summaries(&mut conn);
    drain(&mut conn);
    for grouping in [&["plan"][..], &["alfonso"][..], &[]] {
        assert_eq!(
            spend_report(&conn, &request("day", "UTC", grouping), now)
                .unwrap()
                .totals[0]
                .paid_extras,
            Some(extras(68, 33, 3, 1, 0))
        );
    }

    // Simulate corruption found only by the audit: no ledger write marked
    // this otherwise clean hour dirty.
    conn.execute_batch(
        "DROP TRIGGER priced_charge_no_update; UPDATE summary_audit_state SET next_due_ms=0",
    )
    .unwrap();
    conn.execute("UPDATE priced_charge SET catalog_entry='{}' WHERE charge_key=(SELECT MAX(charge_key) FROM priced_charge JOIN usage_event USING(event_key) WHERE event_id=?1)", [&first]).unwrap();
    let mut audit = SummaryMaintenance::default();
    assert!(audit.read_chunk(&conn, now).unwrap());
    let tx = conn.transaction().unwrap();
    let outcome = audit.publish(&tx, now).unwrap();
    assert!(outcome.audited && outcome.mismatch);
    assert_eq!(outcome.hour, Some((0, 0)));
    tx.commit().unwrap();
    check(&conn);
}

fn paid_valuation_call(conn: &mut Connection, model: &str, at: i64, nanos: i64) -> String {
    let event = record(
        conn,
        model,
        at,
        SIGN_IN,
        PlanCredit::new(false, Some(true)),
        &[("input", Some(1))],
    );
    price(conn, &event, "input", "USD", nanos, CONFIRMED);
    list_rates(conn, model);
    event
}

#[test]
fn fast_reports_ordinary_spans_keep_bought_credit_in_whole_and_cut_hours() {
    let mut conn = conn();
    let now = fees::DAY_MS;
    let cut = 18 * HOUR_MS + 30 * MINUTE;
    for (model, at, nanos) in [
        ("whole", HOUR_MS, 11),
        ("early", cut - 1, 21),
        ("late", cut, 31),
    ] {
        paid_valuation_call(&mut conn, model, at, nanos);
    }
    summaries(&mut conn);
    drain(&mut conn);
    let zone = chrono_tz::Asia::Kolkata;
    let mut maintenance = SummaryMaintenance::default();
    for _ in 0..5 {
        if maintenance.read_span(&conn, now, zone).unwrap() {
            let tx = conn.transaction().unwrap();
            assert!(maintenance.publish_span(&tx).unwrap());
            tx.commit().unwrap();
        }
    }
    let query = ReportRequest {
        from_ms: Some(0),
        to_ms: Some(now),
        ..request("range", zone.name(), &["plan"])
    };
    let read = || crate::report::spend_report_in_zone(&conn, &query, now, zone).unwrap();
    let (cached, sql, _) = super::perf_tests::captured(&conn, read);
    assert_eq!(cached.totals[0].paid_extras, Some(extras(63, 0, 3, 0, 0)));
    assert_eq!(
        sql.iter()
            .filter(|q| q.contains("FROM valuation_span_cell WHERE"))
            .count(),
        3
    );
    conn.execute("DELETE FROM valuation_span_cell", []).unwrap();
    assert_eq!(
        serde_json::to_string(&cached).unwrap(),
        serde_json::to_string(&read()).unwrap()
    );
}

#[test]
fn fleet_report_keeps_bought_credit_once_per_call_across_computers() {
    let mut here = conn();
    let mut there = conn();
    let day = fees::DAY_MS;
    paid_valuation_call(&mut here, "previous", 1, 9);
    paid_valuation_call(&mut here, "here", day + 1, 21);
    let call = record(
        &mut there,
        "there",
        day + 2,
        SIGN_IN,
        PlanCredit::new(true, None),
        &[("input", Some(10))],
    );
    price(&there, &call, "input", "USD", 42, ESTIMATED);
    list_rates(&there, "there");
    record(
        &mut there,
        "pending",
        day + 3,
        SIGN_IN,
        PlanCredit::new(true, None),
        &[("input", None)],
    );
    list_rates(&there, "pending");
    let now = day * 3;
    for pass in 0..3 {
        for db in [&mut here, &mut there] {
            match pass {
                1 => summaries(db),
                2 => {
                    drain(db);
                }
                _ => {}
            }
        }
        for (from, to, grain, group) in [
            (0, day, "day", "model"),
            (day, 2 * day, "day", "model"),
            (day, 2 * day, "range", "provider"),
            (day, 2 * day, "range", "alfonso"),
        ] {
            let mut query = request(grain, "UTC", &[group]);
            query.from_ms = Some(from);
            query.to_ms = Some(to);
            let read = |db| fleet::read_part(db, &query, now).unwrap();
            let peer = serde_json::to_value(read(&there)).unwrap();
            let part = serde_json::from_value(peer.clone()).unwrap();
            assert_eq!(serde_json::to_value(&part).unwrap(), peer);
            let merged = fleet::merge(
                &query,
                now,
                "here",
                BTreeMap::from([("here".into(), read(&here)), ("there".into(), part)]),
            )
            .unwrap();
            let report = &merged.report;
            let total_for = |currency| {
                report
                    .totals
                    .iter()
                    .find(|total| total.currency.as_deref() == currency)
                    .unwrap()
            };
            if from == 0 {
                let total = total_for(Some("USD"));
                assert_eq!(total.total_nanos, 9);
                assert_eq!(total.paid_extras, Some(extras(9, 0, 1, 0, 0)));
                continue;
            }
            assert_eq!(report.totals.len(), 2);
            let total = total_for(Some("USD"));
            assert_eq!(total.total_nanos, 63);
            assert_eq!(total.paid_extras, Some(extras(63, 42, 2, 1, 0)));
            assert_eq!(total_for(None).paid_extras, Some(extras(0, 0, 1, 1, 1)));
            for total in &report.totals {
                let mut rows = PaidExtrasSum::default();
                for row in &report.rows {
                    if row.currency == total.currency {
                        rows.add_reported(row.paid_extras).unwrap();
                    }
                }
                assert_eq!(rows.finish().unwrap(), total.paid_extras);
            }
        }
    }
}

fn corrupt_head_without_invalidation(conn: &Connection, event: &str) {
    // Simulate corruption on disk rather than a new charge, so the existing
    // summary can still look current when valuation first discovers the fault.
    assert_eq!(conn.execute(
        "UPDATE priced_charge SET catalog_entry='{}' WHERE charge_key=(
            SELECT MAX(charge_key) FROM priced_charge JOIN usage_event USING(event_key) WHERE event_id=?1)",
        [event],
    ).unwrap(), 1);
}

fn valuation_fault_snapshot(conn: &Connection, hour: i64) -> (i64, bool) {
    conn.query_row(
        "SELECT s.revision, d.kind IS NOT NULL FROM summary_hour s
         LEFT JOIN summary_dirty_hour d USING(kind,hour_number)
         WHERE s.kind=0 AND s.hour_number=?1",
        [hour],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .unwrap()
}

#[test]
fn spend_report_paid_extras_valuation_faults_leave_other_queues_a_turn() {
    let mut conn = conn();
    let now = 6 * HOUR_MS;
    paid_valuation_call(&mut conn, "attribution-only", 1, 5);
    let first = paid_valuation_call(&mut conn, "first-fault", HOUR_MS + 1, 11);
    paid_valuation_call(&mut conn, "clean-neighbor", HOUR_MS + 2, 19);
    let second = paid_valuation_call(&mut conn, "second-fault", 2 * HOUR_MS + 1, 23);
    summaries(&mut conn);
    drain(&mut conn);

    let attr = Hour { kind: 0, number: 0 };
    let attr_stale = |conn: &Connection| {
        conn.query_row(
            "SELECT valuation_attribution_revision IS NOT revision FROM attribution_hour
             WHERE kind=0 AND hour_number=0",
            [],
            |r| r.get::<_, bool>(0),
        )
        .unwrap()
    };
    attribution::bump(&conn, attr);
    assert!(attr_stale(&conn));
    paid_valuation_call(&mut conn, "independent-run", 3 * HOUR_MS + 1, 29);
    let run_dirty = |conn: &Connection| {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM valuation_run_dirty_hour WHERE kind=0 AND hour_number=3)",
            [],
            |r| r.get::<_, bool>(0),
        )
        .unwrap()
    };
    assert!(run_dirty(&conn));
    conn.execute_batch("DROP TRIGGER priced_charge_no_update")
        .unwrap();
    corrupt_head_without_invalidation(&conn, &first);
    corrupt_head_without_invalidation(&conn, &second);
    // Independently request a revaluation, as a rate change would do, while
    // these two recorded summaries have not yet been audited.
    prepare(&mut conn);
    assert_eq!(
        conn.execute(
            "UPDATE valuation_hour SET state='dirty', revision=revision+1
         WHERE kind=0 AND hour_number IN (1,2)",
            []
        )
        .unwrap(),
        2
    );
    assert_eq!(state(&conn, 0), "built");
    let revisions = [1, 2].map(|hour| {
        let (revision, dirty) = valuation_fault_snapshot(&conn, hour);
        assert!(!dirty);
        revision
    });
    let cells = [1, 2].map(|hour| stored_cells(&conn, hour));

    let mut valuation = ValuationMaintenance::default();
    let mut valuation_errors = 0;
    let mut published = Vec::new();
    for _ in 0..16 {
        match valuation.read_chunk(&conn, now) {
            Ok(true) => {
                let hour = valuation
                    .pending
                    .as_ref()
                    .map(|pending| pending.hour.number);
                let tx = conn.transaction().unwrap();
                if valuation.publish(&tx).unwrap() {
                    published.push(hour);
                }
                tx.commit().unwrap();
            }
            Ok(false) if !valuation.has_pending() => break,
            Ok(false) => (),
            Err(error) if PaidExtraError::is_integrity(&error) => {
                // A failed read returns control to the next tick.
                if [1, 2]
                    .into_iter()
                    .any(|hour| !valuation_fault_snapshot(&conn, hour).1)
                {
                    valuation_errors += 1;
                }
            }
            Err(error) => panic!("unexpected valuation error: {error:?}"),
        }
    }
    assert!(
        !run_dirty(&conn),
        "the two credit faults pinned the Runs queue"
    );
    assert!(
        !attr_stale(&conn),
        "the two credit faults pinned attribution valuation"
    );
    let mut runs = execution::Valuer::new(&conn, now).unwrap();
    assert!(runs
        .ready_hours(3 * HOUR_MS, 4 * HOUR_MS)
        .unwrap()
        .contains(&3));
    assert_eq!(valuation_errors, 0);
    assert!(published.contains(&Some(0)));
    for ((hour, revision), cells) in [1, 2].into_iter().zip(revisions).zip(cells) {
        assert!(!published.contains(&Some(hour)));
        assert_eq!(valuation_fault_snapshot(&conn, hour), (revision + 1, true));
        assert_eq!(state(&conn, hour), "dirty");
        assert_eq!(stored_cells(&conn, hour), cells);
    }

    // A restart reads the dirty report from base facts. The neighboring call
    // still answers through both grouping paths without selecting either fault.
    let mut conn = reopened(&conn);
    for dimension in ["model", "alfonso"] {
        let mut query = ReportRequest {
            from_ms: Some(HOUR_MS),
            to_ms: Some(3 * HOUR_MS),
            ..request("hour", "UTC", &[dimension])
        };
        assert!(spend_report(&conn, &query, now)
            .is_err_and(|error| PaidExtraError::is_integrity(&error)));
        query
            .filters
            .insert(dimension.into(), vec![Some("clean-neighbor".into())]);
        assert_eq!(
            spend_report(&conn, &query, now).unwrap().totals[0].paid_extras,
            Some(extras(19, 0, 1, 0, 0))
        );
    }
    price(&conn, &first, "input", "USD", 13, ESTIMATED);
    price(&conn, &second, "input", "USD", 31, CONFIRMED);
    summaries(&mut conn);
    drain(&mut conn);
    for dimension in ["model", "alfonso"] {
        let query = ReportRequest {
            from_ms: Some(HOUR_MS),
            to_ms: Some(3 * HOUR_MS),
            ..request("hour", "UTC", &[dimension])
        };
        assert_eq!(
            spend_report(&conn, &query, now).unwrap().totals[0].paid_extras,
            Some(extras(63, 13, 3, 1, 0))
        );
    }
}

#[test]
fn spend_report_paid_extras_valuation_fault_is_fenced_at_publication() {
    let mut conn = conn();
    let now = 2 * HOUR_MS;
    let call = paid_valuation_call(&mut conn, "repaired", 1, 11);
    summaries(&mut conn);
    drain(&mut conn);
    conn.execute_batch("DROP TRIGGER priced_charge_no_update")
        .unwrap();
    corrupt_head_without_invalidation(&conn, &call);
    conn.execute(
        "UPDATE valuation_hour SET state='dirty', revision=revision+1",
        [],
    )
    .unwrap();

    let mut already_queued = reopened(&conn);
    let mut valuation = ValuationMaintenance::default();
    assert!(valuation.read_chunk(&already_queued, now).unwrap());
    let (revision, dirty) = valuation_fault_snapshot(&already_queued, 0);
    assert!(!dirty);
    // A summary may be queued without a revision bump, for example to add
    // missing payers. Fault publication must not invalidate it a second time.
    already_queued
        .execute("INSERT INTO summary_dirty_hour VALUES(0,0)", [])
        .unwrap();
    let tx = already_queued.transaction().unwrap();
    assert!(!valuation.publish(&tx).unwrap());
    tx.commit().unwrap();
    assert_eq!(
        valuation_fault_snapshot(&already_queued, 0),
        (revision, true)
    );
    // Dropping the pending build is not sufficient. If the picker keeps
    // selecting the queued hour, the next run's figures never become ready.
    paid_valuation_call(&mut already_queued, "next-run", HOUR_MS + 1, 23);
    prepare(&mut already_queued);
    let mut runs_fault = false;
    for _ in 0..8 {
        let ready = valuation.read_chunk(&already_queued, now);
        assert!(
            valuation.pending.is_none(),
            "valuation retried an hour already queued for summary rebuild"
        );
        match ready {
            Ok(true) => {
                let tx = already_queued.transaction().unwrap();
                valuation.publish(&tx).unwrap();
                tx.commit().unwrap();
            }
            // Runs visits the dirty hour independently of report valuation.
            Err(error) if PaidExtraError::is_integrity(&error) => runs_fault = true,
            Ok(false) => (),
            Err(error) => panic!("unexpected valuation error: {error:?}"),
        }
    }
    assert!(runs_fault);
    assert!(execution::Valuer::new(&already_queued, now)
        .unwrap()
        .ready_hours(HOUR_MS, 2 * HOUR_MS)
        .unwrap()
        .contains(&1));

    let mut valuation = ValuationMaintenance::default();
    assert!(valuation.read_chunk(&conn, now).unwrap());
    assert_eq!(valuation_fault_snapshot(&conn, 0), (revision, false));
    price(&conn, &call, "input", "USD", 17, ESTIMATED);
    summaries(&mut conn);
    drain(&mut conn);
    let (repaired_revision, dirty) = valuation_fault_snapshot(&conn, 0);
    assert!(repaired_revision > revision && !dirty);
    let tx = conn.transaction().unwrap();
    assert!(!valuation.publish(&tx).unwrap());
    tx.commit().unwrap();
    assert_eq!(
        valuation_fault_snapshot(&conn, 0),
        (repaired_revision, false)
    );
    assert_eq!(state(&conn, 0), "built");
    for dimension in ["model", "alfonso"] {
        let query = ReportRequest {
            from_ms: Some(0),
            to_ms: Some(HOUR_MS),
            ..request("hour", "UTC", &[dimension])
        };
        assert_eq!(
            spend_report(&conn, &query, now).unwrap().totals[0].paid_extras,
            Some(extras(17, 17, 1, 1, 0))
        );
    }
}

#[test]
fn spend_report_paid_extras_round_trip_sparse_attribution_payload_and_use_clean_caches() {
    let historical = concat!(
        r#"{"base_rate_tier_untested_tokens":0,"cell":{"events":0,"priced":0,"measurements":0,"zero_measurements":0,"budget_uncertain":0,"priced_measurements":0,"head_contributions":0,"oldest":null,"#,
        r#""heads":"0","adjustments":"0","total":"0","reasons":{},"declines":{},"work_excluded":{},"work_unknown":0,"subscription_complete":0,"#,
        r#""subscription_missing_account":0,"covered_measurements":0},"quantities":[],"money":[],"metered":"0"}"#,
    );
    let mut payload: attribution::Payload = serde_json::from_str(historical).unwrap();
    assert_eq!(hourly::encode(&payload).unwrap(), historical);
    let wide = PaidExtrasSum {
        nanos: i128::from(u64::MAX) + 1,
        estimated_nanos: 9,
        calls: 2,
        estimated_calls: 1,
        unpriced_calls: 1,
    };
    payload.recorded.cell.add_paid_extras(wide).unwrap();
    let saved = hourly::encode(&payload).unwrap();
    assert_eq!(saved.matches("paid_extras").count(), 1);
    assert!(saved.contains(r#""covered_measurements":0,"paid_extras":{"nanos":18446744073709551616,"estimated_nanos":9,"calls":2,"estimated_calls":1,"unpriced_calls":1}}"#));
    assert_eq!(
        serde_json::from_str::<attribution::Payload>(&saved).unwrap(),
        payload
    );

    let mut conn = conn();
    let call = record(
        &mut conn,
        "selected",
        fees::DAY_MS + 1,
        SIGN_IN,
        PlanCredit::new(true, None),
        &[("input", Some(10))],
    );
    price(&conn, &call, "input", "USD", 42, CONFIRMED);
    list_rates(&conn, "selected");
    summaries(&mut conn);
    drain(&mut conn);
    let conn = reopened(&conn);
    // A clean bounded report must be possible with only the recorded cells:
    // even preparing a live evidence query would now fail.
    conn.execute_batch("DROP TABLE plan_credit").unwrap();
    for grouping in [&["plan"][..], &["alfonso"][..], &[]] {
        let query = ReportRequest {
            from_ms: Some(fees::DAY_MS),
            to_ms: Some(2 * fees::DAY_MS),
            ..request("day", "UTC", grouping)
        };
        let report = spend_report(&conn, &query, 2 * fees::DAY_MS).unwrap();
        assert_eq!(report.rows[0].paid_extras, Some(extras(42, 42, 1, 1, 0)));
        assert_eq!(
            currency_total(&report, Some("USD")).paid_extras,
            Some(extras(42, 42, 1, 1, 0))
        );
    }
}
