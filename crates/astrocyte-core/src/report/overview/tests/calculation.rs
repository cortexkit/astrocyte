use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use chrono_tz::{Asia::Kolkata, Tz};
use rusqlite::{params, Connection};
use serde_json::{json, to_value, Value};

use crate::report::allowances::Billing;
use crate::report::overview::{
    read_billed_parts, read_local, Selection, SelectionRequest, Slot, SlotReport,
};
use crate::report::valuation::surface::attribution_report::PROJECTION_READS;
use crate::report::valuation::{capture_report_sql, ValuationMaintenance};
use crate::report::{
    fleet, local_billing, spend_report_in_zone, AllowanceCredit, SpendReport, SummaryMaintenance,
};
use crate::usage_origin::Origin;
use crate::{attribution, ingest, rate_era, test_support};

const CHART_ZONE: Tz = chrono_tz::America::New_York;
pub(super) const NOW: i64 = 1_731_024_000_000; // November 8, 2024, UTC.
const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

fn at(text: &str) -> i64 {
    text.parse::<DateTime<Utc>>().unwrap().timestamp_millis()
}

fn repeated_hours() -> [i64; 2] {
    [at("2024-11-03T05:00:00Z"), at("2024-11-03T06:00:00Z")]
}

fn record(
    conn: &mut Connection,
    id: &str,
    origin: Origin,
    at: i64,
    currency: Option<&str>,
    tokens: Option<i64>,
    basis: &str,
) {
    let mut event: ingest::EventRecordRequest = serde_json::from_value(json!({
        "producer": "opencode", "producer_ref": format!("{}-{id}", origin.as_str()),
        "provider": "provider", "model": "model", "account_ref": "account",
        "harness": "opencode", "session": if id == "first-fold" { "assigned" } else { "unassigned" },
        "occurred_at_ms": at, "charge_basis": basis,
        "measurements": [test_support::measurement("input", tokens)]
    })).unwrap();
    event.project_root = id.strip_prefix("path:").map(str::to_owned);
    event.runner = (origin == Origin::CortexKit).then(|| "thalamus".into());
    event.resolved_credential =
        (currency == Some("USD") && basis == "metered_api").then(|| "free".into());
    let saved = ingest::record_event(conn, &event, 1).unwrap();
    let Some(currency) = currency else { return };
    let key = conn
        .query_row(
            "UPDATE usage_event SET pricing_generation=1,currency=?2 WHERE event_id=?1 RETURNING event_key",
            params![saved.event_id, currency],
            |r| r.get::<_, i64>(0),
        )
        .unwrap();
    if basis == "subscription_included" {
        conn.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,origin,recorded_at_ms) VALUES(?1,'input','token',1,'covered',?2,1,?3,0,'pricing_pass',1)", params![key, basis, currency]).unwrap();
    } else {
        conn.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms) VALUES(?1,'input','token',1,'priced',?2,0,?3,?4,3,9,'unknown','fusiform',100,'{}','pricing_pass',100)", params![key, basis, currency, tokens.unwrap() * 3]).unwrap();
    }
}

pub(super) fn fixture() -> Connection {
    let mut conn = test_support::conn();
    conn.execute_batch(
        "INSERT INTO vault_allowance_history VALUES('free','2024-09','1','token',1),('free','2024-11','3','token',1);
         INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms)
         VALUES ('account','provider','plan',30,'USD',2,'month',0);",
    ).unwrap();
    let [first, second] = repeated_hours();
    for origin in [Origin::CortexKit, Origin::Unmanaged] {
        for (id, when, currency, units, basis) in [
            (
                "september",
                at("2024-09-01T10:00:00Z"),
                Some("USD"),
                Some(2),
                "metered_api",
            ),
            (
                "november",
                at("2024-11-02T10:00:00Z"),
                Some("USD"),
                Some(2),
                "metered_api",
            ),
            (
                "first-fold",
                first + 12_345,
                Some("USD"),
                Some(2),
                "metered_api",
            ),
            (
                "second-fold",
                second + 12_345,
                Some("EUR"),
                Some(2),
                "metered_api",
            ),
            ("zero", second + 23_456, Some("USD"), Some(0), "metered_api"),
            ("missing", second + 34_567, None, None, "metered_api"),
            (
                "covered",
                first + DAY + 12_345,
                Some("USD"),
                Some(5),
                "subscription_included",
            ),
        ] {
            record(&mut conn, id, origin, when, currency, units, basis);
        }
    }
    let history = serde_json::from_value(json!({
        "source":"synthetic", "provider_id":"provider", "model_id":"model",
        "fact_prefix":"rate.", "eras":[], "served_by_key":{
            "rate.input":[{"from_ms":0,"until_ms":null,"state":"value","value":{"state":"priced","units":1000000000,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}}}]
        }
    })).unwrap();
    let rate = rate_era::fetched(history, "provider", "model", None).unwrap();
    rate_era::publish(&conn, &rate, 1).unwrap();
    let page = serde_json::from_value(json!({"facts":[{
        "fact_id":"assigned", "supersedes":null,
        "subject":{"kind":"session","runner":"thalamus-harness","harness":"opencode2","session":"assigned"},
        "alfonso":"agent", "parent":null, "workload":"review", "task":null,
        "project_id":"project", "effective_from_ms":0, "recorded_at_ms":1
    }], "next":null, "through":1})).unwrap();
    let tx = conn.transaction().unwrap();
    attribution::commit_page(&tx, attribution::Publisher::Prefrontal, None, &page, 1).unwrap();
    tx.commit().unwrap();
    conn
}

pub(super) fn refresh(conn: &mut Connection) {
    let mut summaries = SummaryMaintenance::default();
    for step in 0.. {
        assert!(step < 64, "fixture summaries did not drain");
        if !summaries.read_chunk(conn, NOW).unwrap() {
            break;
        }
        let tx = conn.transaction().unwrap();
        summaries.publish(&tx, NOW).unwrap();
        tx.commit().unwrap();
    }
    let tx = conn.transaction().unwrap();
    ValuationMaintenance::prepare(&tx).unwrap();
    tx.commit().unwrap();
    let mut valuation = ValuationMaintenance::default();
    for step in 0.. {
        assert!(step < 64, "fixture valuations did not drain");
        if valuation.read_chunk(conn, NOW).unwrap() {
            let tx = conn.transaction().unwrap();
            valuation.publish(&tx).unwrap();
            tx.commit().unwrap();
        } else if !valuation.has_pending() {
            break;
        }
    }
}

pub(super) fn selection(origin: Origin, grain: &str, disjoint: bool, filters: Value) -> Selection {
    let [first, second] = repeated_hours();
    let previous = if disjoint {
        [at("2024-09-01T04:00:00Z"), at("2024-09-02T03:59:59Z")]
    } else {
        [at("2024-11-02T04:00:00Z"), first + HOUR - 1]
    };
    let window = |from, to| json!({"from_ms":from,"to_ms":to,"compare_to_ms":to});
    let mut request = json!({
        "timezone": CHART_ZONE.name(), "grain":grain, "split":"alfonso",
        "compare_grain":"hour", "lists":["model","workload","provider","project_id"],
        "current":window(first + 1,second + DAY + HOUR), "previous": window(previous[0],previous[1]),
        "where":filters,
    });
    request["where"]["origin"] = json!([origin.as_str()]);
    serde_json::from_value::<SelectionRequest>(request)
        .unwrap()
        .validate()
        .unwrap()
}

fn compare_with_separate_reads(
    tx: &Connection,
    selection: &Selection,
    projection_reads: usize,
) -> Vec<SlotReport<SpendReport>> {
    let counts = PROJECTION_READS.get();
    let local = read_local(tx, selection, NOW, Kolkata).unwrap();
    assert_eq!(
        PROJECTION_READS.get() - counts,
        projection_reads,
        "local passes"
    );

    let billing = match selection.allowance_plan(tx, Kolkata).unwrap() {
        Some(plan) => plan.billing(plan.local_usage(tx).unwrap(), []).unwrap(),
        None => Billing::in_zone(Kolkata),
    };
    let counts = PROJECTION_READS.get();
    let parts = read_billed_parts(tx, selection, NOW, &billing).unwrap();
    assert_eq!(
        PROJECTION_READS.get() - counts,
        projection_reads,
        "pre-fee passes"
    );

    let expected_slots = [
        "current",
        "previous",
        "compare",
        "model",
        "workload",
        "provider",
        "project_id",
    ];
    assert_eq!(
        local.iter().map(|r| r.slot.as_str()).collect::<Vec<_>>(),
        expected_slots
    );
    assert_eq!(
        parts.iter().map(|r| r.slot.as_str()).collect::<Vec<_>>(),
        expected_slots
    );

    let separate_passes = selection
        .reports()
        .iter()
        .filter(|r| r.is_attribution())
        .count();
    let counts = PROJECTION_READS.get();
    check_separate_reads(tx, selection, &local, &parts);
    assert_eq!(
        PROJECTION_READS.get() - counts,
        2 * separate_passes,
        "separate controls must visit each attribution report on each path"
    );
    local
}

fn check_separate_reads(
    tx: &Connection,
    selection: &Selection,
    local: &[SlotReport<SpendReport>],
    parts: &[SlotReport<fleet::ReportPart>],
) {
    assert_eq!(local.len(), selection.reports().len());
    assert_eq!(parts.len(), selection.reports().len());
    for ((selected, local), part) in selection.reports().iter().zip(local).zip(parts) {
        let request = selected.request();
        assert_eq!(local.slot, selected.slot());
        assert_eq!(part.slot, selected.slot());
        let separate = spend_report_in_zone(tx, request, NOW, Kolkata).unwrap();
        assert_eq!(
            serde_json::to_vec(&local.report).unwrap(),
            serde_json::to_vec(&separate).unwrap(),
            "local {}",
            selected.slot().as_str()
        );

        let separate_billing = local_billing(tx, request, Kolkata).unwrap();
        let separate = fleet::read_billed_part(tx, request, NOW, &separate_billing).unwrap();
        assert_eq!(
            serde_json::to_vec(&part.report).unwrap(),
            serde_json::to_vec(&separate).unwrap(),
            "pre-fee {}",
            selected.slot().as_str()
        );
        let wire = to_value(part).unwrap();
        assert_eq!(wire["slot"], selected.slot().as_str());
        let decoded: SlotReport<fleet::ReportPart> = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(decoded.slot, selected.slot());
        assert_eq!(to_value(decoded).unwrap(), wire);
    }
}

#[test]
fn daily_split_and_lists_share_one_attribution_pass_on_both_paths() {
    let mut conn = fixture();
    refresh(&mut conn);
    let tx = conn.unchecked_transaction().unwrap();
    let mixed = selection(Origin::CortexKit, "day", false, json!({}));
    // The current split and the two attribution lists share one pass. The
    // previous split is separate; Compare, model and provider are ordinary.
    let local = compare_with_separate_reads(&tx, &mixed, 2);
    assert!(local[2].report.attribution_coverage.is_none());
    assert!(local[3].report.attribution_coverage.is_none());
    let current = &local[0].report;
    assert!(current
        .rows
        .iter()
        .any(|r| r.grouping["alfonso"].as_deref() == Some("agent")));
    assert!(current.rows.iter().any(|r| r.grouping["alfonso"].is_none()));
    let usd = current
        .totals
        .iter()
        .find(|t| t.currency.as_deref() == Some("USD"))
        .unwrap();
    assert_eq!(usd.allowance_credit, AllowanceCredit::usd(3));
    assert!(usd.valuation.row.deduced.as_ref().unwrap().nanos > usd.total_nanos);

    let filtered = selection(Origin::CortexKit, "day", false, json!({"alfonso":[null]}));
    // Now all four lists are attribution reports. The previous split and
    // ungrouped Compare still read separately, even with the same filter.
    let local = compare_with_separate_reads(&tx, &filtered, 3);
    assert!(local[0]
        .report
        .rows
        .iter()
        .all(|r| r.grouping["alfonso"].is_none()));
    let compare = &local[2].report;
    assert!(!compare.rows.is_empty());
    assert!(compare.rows.iter().all(|r| r.grouping.is_empty()));
    assert!(compare.attribution_coverage.is_some());
}

#[test]
fn hourly_and_range_reports_keep_separate_calendar_buckets_and_months() {
    let conn = fixture();
    let tx = conn.unchecked_transaction().unwrap();
    for origin in [Origin::CortexKit, Origin::Unmanaged] {
        let query = selection(origin, "hour", true, json!({}));
        // The hour splits each take a pass; the day lists share a third pass.
        let reports = compare_with_separate_reads(&tx, &query, 3);
        let [first, second] = repeated_hours();
        let current = &reports[0].report;
        assert_eq!(
            current
                .rows
                .iter()
                .map(|r| r.bucket_start_ms)
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([first, second, first + DAY]),
        );
        assert_eq!(
            current
                .totals
                .iter()
                .map(|r| r.currency.as_deref())
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([Some("USD"), Some("EUR"), None])
        );
        assert!(current
            .rows
            .iter()
            .any(|r| r.currency.as_deref() == Some("EUR") && r.valuation.deduced.is_none()));
        assert!(current.rows.iter().any(|r| r.bucket_start_ms == second
            && r.currency.as_deref() == Some("USD")
            && r.valuation.deduced.as_ref().is_some_and(|d| d.nanos == 0)));
        assert!(current
            .rows
            .iter()
            .any(|r| r.currency.is_none() && r.usage.unknown_quantities.get("input") == Some(&1)));
        let previous = &reports[1].report;
        assert_eq!(previous.totals.len(), 1);
        assert_eq!(
            previous.totals[0].allowance_credit,
            (origin == Origin::CortexKit).then_some(AllowanceCredit {
                currency: "USD",
                nanos: 3
            })
        );

        let empty = selection(origin, "day", true, json!({"model":["no such model"]}));
        let reports = compare_with_separate_reads(&tx, &empty, 2);
        assert!(reports.iter().all(|r| r.report.rows.is_empty()
            && r.report.totals.iter().all(|total| total.events_total == 0)
            && r.report.first_recorded_ms.is_some()));
        assert_eq!(reports[0].slot, Slot::Current);
        assert!(reports[0].report.attribution_coverage.is_some());
    }
}

#[test]
fn empty_store_preserves_absent_dates_and_present_zero_coverage() {
    let conn = test_support::conn();
    let tx = conn.unchecked_transaction().unwrap();
    let query = selection(Origin::CortexKit, "day", true, json!({}));
    let reports = compare_with_separate_reads(&tx, &query, 2);
    assert!(reports.iter().all(|r| r.report.rows.is_empty()
        && r.report.totals.is_empty()
        && r.report.first_recorded_ms.is_none()));
    assert_eq!(
        reports[0].report.attribution_coverage,
        Some(Default::default())
    );
    assert_eq!(reports[2].report.attribution_coverage, None);
}

const CELL_READ: &str = " FROM valuation_cell WHERE ";
const ALLOWANCE_CALL_READ: &str =
    "FROM usage_event WHERE charge_basis='metered_api' AND occurred_at_ms>=?1";

fn ordinary_selection(origin: Origin, same_grain: bool, plan_filter: bool) -> Selection {
    let start = at("2024-10-03T18:30:00Z");
    let window = |from, to| json!({"from_ms":from,"to_ms":to,"compare_to_ms":to});
    let query = json!({
        "timezone": if same_grain { Kolkata } else { CHART_ZONE }.name(),
        "grain": "day", "split": "project",
        "compare_grain": if same_grain { "day" } else { "hour" },
        "lists": if plan_filter { vec!["model"] } else { vec!["alfonso", "model", "workload", "project_id"] },
        "current": window(start, start + DAY), "previous": window(start - DAY, start),
        "where": if plan_filter { json!({"origin":[origin.as_str()],"plan":["api"]}) }
                 else { json!({"origin":[origin.as_str()]}) },
    });
    serde_json::from_value::<SelectionRequest>(query)
        .unwrap()
        .validate()
        .unwrap()
}

fn ordinary_fixture() -> Connection {
    let mut conn = fixture();
    conn.execute(
        "INSERT INTO vault_allowance_history VALUES('free','2024-10','1','token',1)",
        [],
    )
    .unwrap();
    let start = at("2024-10-03T18:30:00Z");
    for origin in [Origin::CortexKit, Origin::Unmanaged] {
        for (id, when, currency, tokens, basis) in [
            (
                "path:/previous",
                start - 1,
                Some("EUR"),
                Some(1),
                "metered_api",
            ),
            (
                "path:/covered",
                start,
                Some("USD"),
                Some(5),
                "subscription_included",
            ),
            (
                "path:/one",
                start + HOUR,
                Some("USD"),
                Some(1),
                "metered_api",
            ),
            (
                "path:/two",
                start + HOUR + 1,
                Some("USD"),
                Some(1),
                "metered_api",
            ),
            ("path:/unknown", start + 2 * HOUR, None, None, "metered_api"),
        ] {
            record(&mut conn, id, origin, when, currency, tokens, basis);
        }
    }
    refresh(&mut conn);
    // Older ordinary valuation cells did not store their paying credential.
    // Keep the paid events themselves intact so the allowance scan can find it.
    assert!(
        conn.execute(
            "UPDATE valuation_cell SET summary_key=json_set(summary_key,'$[2]',NULL)
         WHERE kind=0 AND hour_number=?1 AND json_extract(summary_key,'$[2]')='free'",
            [(start + HOUR).div_euclid(HOUR)],
        )
        .unwrap()
            > 0
    );
    conn
}

fn count_reads(sql: &[String], signature: &str) -> usize {
    sql.iter()
        .filter(|statement| statement.contains(signature))
        .count()
}

fn allowance_event_reads(sql: &[String]) -> usize {
    sql.iter()
        .filter(|statement| {
            statement.starts_with("SELECT event_key,occurred_at_ms,")
                && statement.contains(ALLOWANCE_CALL_READ)
        })
        .count()
}

fn compare_ordinary_reads(
    tx: &Connection,
    query: &Selection,
    expected_cells: usize,
    separate_cells: usize,
    allowance: Option<(usize, usize)>,
) -> Vec<SlotReport<SpendReport>> {
    let billing = match query.allowance_plan(tx, Kolkata).unwrap() {
        Some(plan) => plan.billing(plan.local_usage(tx).unwrap(), []).unwrap(),
        None => Billing::in_zone(Kolkata),
    };
    let (local, local_sql, _) =
        capture_report_sql(tx, || read_local(tx, query, NOW, Kolkata).unwrap());
    let (parts, part_sql, _) =
        capture_report_sql(tx, || read_billed_parts(tx, query, NOW, &billing).unwrap());
    let ((), separate_sql, _) =
        capture_report_sql(tx, || check_separate_reads(tx, query, &local, &parts));
    for sql in [&local_sql, &part_sql] {
        assert_eq!(count_reads(sql, CELL_READ), expected_cells);
        if let Some((expected, _)) = allowance {
            assert_eq!(allowance_event_reads(sql), expected);
        }
    }
    // The separate-read check runs each report twice: locally and as a pre-fee part.
    assert_eq!(count_reads(&separate_sql, CELL_READ), 2 * separate_cells);
    if let Some((_, separate)) = allowance {
        assert_eq!(allowance_event_reads(&separate_sql), 2 * separate);
    }
    local
}

#[test]
fn ordinary_batch_shares_folder_model_and_compare_reads_in_slot_order() {
    let mut conn = ordinary_fixture();
    for pending in [false, true] {
        if pending {
            conn.execute(
                "UPDATE valuation_hour SET state='not_yet_valued' WHERE kind=0 AND hour_number=?1",
                [at("2024-10-03T20:00:00Z").div_euclid(HOUR)],
            )
            .unwrap();
        }
        let tx = conn.transaction().unwrap();
        let hours = 3 - usize::from(pending);
        for origin in [Origin::CortexKit, Origin::Unmanaged] {
            let query = ordinary_selection(origin, true, false);
            let local = compare_ordinary_reads(&tx, &query, 2 * hours, 4 * hours, None);
            assert_eq!(
                local.iter().map(|r| r.slot.as_str()).collect::<Vec<_>>(),
                [
                    "current",
                    "previous",
                    "compare",
                    "alfonso",
                    "model",
                    "workload",
                    "project_id"
                ]
            );
            assert!(local[0].report.hierarchy_resolution.is_some());
            assert!(local[2].report.hierarchy_resolution.is_none());
            assert!(local[4].report.hierarchy_resolution.is_none());
            assert_eq!(local[0].report.undated.events_report_total, 4);
            assert_eq!(local[1].report.undated.events_report_total, 1);
            assert!(local[0].report.rows.iter().any(|row| row.currency.is_none()
                && row.valuation.list_value.not_yet_valued_hours == usize::from(pending)));
            let usd = |report: &SpendReport| {
                report
                    .totals
                    .iter()
                    .find(|t| t.currency.as_deref() == Some("USD"))
                    .unwrap()
                    .clone()
            };
            let project = usd(&local[0].report);
            let model = usd(&local[4].report);
            if origin == Origin::CortexKit {
                assert_eq!(project.allowance_credit, AllowanceCredit::usd(2));
                assert_eq!(model.allowance_credit, AllowanceCredit::usd(3));
                assert!(project.valuation.row.deduced.unwrap().nanos > project.total_nanos);
            } else {
                assert!(project.allowance_credit.is_none());
                assert_eq!(
                    project.valuation.row.deduced.unwrap().nanos,
                    project.total_nanos
                );
            }
        }
        tx.commit().unwrap();
    }
}

#[test]
fn ordinary_batch_separates_hours_from_days_even_when_both_begin_at_midnight() {
    let conn = ordinary_fixture();
    let tx = conn.unchecked_transaction().unwrap();
    let midnight = at("2024-10-04T00:00:00Z");
    let day =
        |start: i64| json!({"from_ms":start, "to_ms":start + DAY, "compare_to_ms": start + DAY});
    let query = serde_json::from_value::<SelectionRequest>(json!({
        "timezone":"UTC", "grain":"day", "split":"project", "compare_grain":"hour",
        "lists":["model"], "current":day(midnight), "previous":day(midnight - DAY), "where":{}
    }))
    .unwrap()
    .validate()
    .unwrap();
    let previous = &query.reports()[1];
    let compare = &query.reports()[2];
    assert_eq!(previous.normalized_range(), compare.normalized_range());
    assert_ne!(previous.bucket_grid(), compare.bucket_grid());
    let local = read_local(&tx, &query, NOW, Kolkata).unwrap();
    for (index, width) in [(1, DAY), (2, HOUR)] {
        let report = &local[index].report;
        let expected =
            spend_report_in_zone(&tx, query.reports()[index].request(), NOW, Kolkata).unwrap();
        assert_eq!(*report, expected);
        assert!(!report.rows.is_empty());
        assert!(report
            .rows
            .iter()
            .all(|row| row.bucket_end_ms - row.bucket_start_ms == width));
    }
}

#[test]
fn ordinary_batch_keeps_compare_grain_and_visits_allowance_fallback_once() {
    let conn = ordinary_fixture();
    let tx = conn.unchecked_transaction().unwrap();
    let different = ordinary_selection(Origin::CortexKit, false, false);
    compare_ordinary_reads(&tx, &different, 9, 12, None);

    // Attribution reports cannot accept a plan filter. The ordinary-only
    // selection also isolates SQL from the ordinary allowance fallback.
    let filtered = ordinary_selection(Origin::CortexKit, true, true);
    let reports = compare_ordinary_reads(&tx, &filtered, 6, 12, Some((1, 2)));
    assert_eq!(reports[0].report.undated.events_report_total, 3);
    assert_eq!(
        reports[0].report.totals[1].allowance_credit,
        AllowanceCredit::usd(2)
    );
}

#[test]
fn slot_identifiers_reject_unknown_strings_and_enum_shapes() {
    for invalid in [
        json!("Current"),
        json!("harnesses"),
        json!({"List":"model"}),
        Value::Null,
    ] {
        assert!(serde_json::from_value::<Slot>(invalid).is_err());
    }
}
