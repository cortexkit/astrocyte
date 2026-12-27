use super::*;
use crate::report::{allowances::Billing, ReportError};

const COMPUTER: &str = "fixture";
const HOUR: i64 = 3_600_000;
const NOW: i64 = 3 * HOUR;

fn request(run: &str) -> read::DetailRequest {
    serde_json::from_value(json!({
        "v":2,"from_ms":0,"to_ms":HOUR,
        "key":{"computer":COMPUTER,"kind":"run","id":{"runner":"broca","run_id":run}}
    }))
    .unwrap()
}

fn detail(
    conn: &Connection,
    request: &read::DetailRequest,
    share: bool,
) -> Result<Value, crate::runs::Error> {
    let status = StatusSnapshot::default();
    let computer = Some(COMPUTER);
    Ok(if share {
        serde_json::to_value(read::shared_detail(
            conn,
            request,
            computer,
            status,
            NOW,
            &Billing::default(),
        )?)
    } else {
        serde_json::to_value(read::detail(
            conn,
            request,
            computer,
            status,
            NOW,
            chrono_tz::UTC,
        )?)
    }
    .unwrap())
}

// The schema accepts a charge record for this measurement, but the pricing writer never adds one.
fn charge_observed_duration(conn: &Connection) {
    conn.execute_batch(
        "UPDATE usage_event SET pricing_generation=1;
         INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
             charge_basis,basis_covered,unpriced_reason,origin,recorded_at_ms)
         SELECT event_key,'duration','second',1,'unpriced','metered_api',0,
             'no_rate','pricing_pass',2 FROM usage_event;",
    )
    .unwrap();
}

#[test]
fn runs_summary_refuses_an_observed_measurement_with_a_charge() {
    let conn = test_support::conn();
    record(&conn, "start", "run", "session", Kind::Started, 1);
    call(
        &conn,
        "broca",
        "broca",
        "mixed",
        json!({"run_ref":"run","measurements":[
            {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0},
            {"role":"duration","unit":"second","kind":"observed","source":"fixture","quantity_units":1,"quantity_exponent":0}
        ]}),
        2,
    );
    charge_observed_duration(&conn);
    for built in [false, true] {
        if built {
            run_figures::rebuild_hours(&conn);
        }
        let tx = conn.unchecked_transaction().unwrap();
        for share in [false, true] {
            let mut request = request("run");
            let page = detail(&tx, &request, share).unwrap();
            let measurements = page["items"][0]["measurements"].as_array().unwrap();
            assert_eq!(measurements.len(), 2);
            assert_eq!(measurements[0]["reason"], "observed_only");
            assert_eq!(measurements[1]["state"], "pending");
            request.view = Some(read::DetailView::Summary);
            assert!(matches!(
                detail(&tx, &request, share),
                Err(crate::runs::Error::Store(ReportError::Integrity(
                    "observed Runs measurement has a charge"
                )))
            ));
        }
    }
}

#[test]
fn runs_summary_checks_observed_charges_before_reducing_the_row() {
    let conn = test_support::conn();
    record(
        &conn,
        "start",
        "observed",
        "ledger-session",
        Kind::Started,
        1,
    );
    call(
        &conn,
        "broca",
        "broca",
        "observed-only",
        json!({
            "run_ref":"observed","measurements":[
                {"role":"duration","unit":"second","kind":"observed","source":"fixture","quantity_units":1,"quantity_exponent":0}
            ],
        }),
        2,
    );
    charge_observed_duration(&conn);
    let tx = conn.unchecked_transaction().unwrap();
    let mut request = request("observed");
    request.view = Some(read::DetailView::Summary);
    for share in [false, true] {
        assert!(matches!(
            detail(&tx, &request, share),
            Err(crate::runs::Error::Store(ReportError::Integrity(
                "observed Runs measurement has a charge"
            )))
        ));
    }
}

fn seed_paged(conn: &Connection) {
    record(conn, "start", "paged", "ledger-session", Kind::Started, 1);
    for index in 0..50 {
        call(
            conn,
            "broca",
            "broca",
            &format!("early-{index}"),
            json!({
                "run_ref":"paged", "occurred_at_ms":(index > 0).then_some(2),
            }),
            2,
        );
    }
    let measurement = |role, unit, kind, quantity| {
        json!({
            "role":role,"unit":unit,"kind":kind,"source":"fixture",
            "quantity_units":quantity,"quantity_exponent":0,
        })
    };
    for (name, basis, measurements) in [
        (
            "late",
            "metered_api",
            vec![
                measurement("duration", "second", "observed", 0),
                measurement("credits", "credit", "observed", 4),
                measurement("pending", "token", "billed", 4),
                measurement("declined", "token", "billed", 0),
                measurement("repriced", "token", "billed", 0),
            ],
        ),
        (
            "derived",
            "unknown",
            vec![measurement("input", "token", "billed", 0)],
        ),
        (
            "covered",
            "subscription_included",
            vec![measurement("input", "token", "billed", 3)],
        ),
    ] {
        call(
            conn,
            "broca",
            "broca",
            name,
            json!({
                "run_ref":"paged", "charge_basis":basis, "measurements":measurements,
            }),
            HOUR + 1,
        );
    }
    conn.execute_batch(
        "UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE producer_ref IN ('late','covered');
         INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
             charge_basis,basis_covered,unpriced_reason,origin,recorded_at_ms)
         SELECT m.event_key,m.role,m.unit,1,'unpriced','metered_api',0,'no_rate','pricing_pass',2
           FROM measurement m JOIN usage_event e USING(event_key)
           WHERE e.producer_ref='late' AND m.role IN ('declined','repriced');
         UPDATE usage_event SET pricing_generation=2 WHERE producer_ref='late';
         INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
             charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,
             floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms,supersedes)
         SELECT event_key,role,unit,2,'priced','metered_api',0,'USD',0,1,9,
             'none','fixture',3,'{}','operator_reprice',3,charge_key
         FROM priced_charge WHERE role='repriced';
         INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
             charge_basis,basis_covered,currency,charge_nanos,origin,recorded_at_ms)
         SELECT event_key,'input','token',1,'covered','subscription_included',1,'USD',0,'pricing_pass',2
         FROM usage_event WHERE producer_ref='covered';",
    ).unwrap();
}

fn gaps(page: &Value) -> (usize, usize, usize) {
    let items = page["items"].as_array().unwrap();
    let (mut unpriced, mut pending) = (0, 0);
    for measurement in items
        .iter()
        .flat_map(|item| item["measurements"].as_array().unwrap())
    {
        match measurement["state"].as_str().unwrap() {
            "unpriced" => unpriced += 1,
            "covered" | "priced" => (),
            _ => pending += 1,
        }
    }
    (items.len(), unpriced, pending)
}

#[test]
fn runs_summary_matches_all_pages_in_stale_and_built_hours() {
    let conn = test_support::conn();
    seed_paged(&conn);
    for built in [false, true] {
        if built {
            run_figures::rebuild_hours(&conn);
        }
        let tx = conn.unchecked_transaction().unwrap();
        for share in [false, true] {
            let mut request = request("paged");
            let first = detail(&tx, &request, share).unwrap();
            assert_eq!(gaps(&first), (50, 0, 0));
            assert_eq!(first["items"][0]["occurred_at_ms"], Value::Null);
            request.after = Some(first["next"].as_str().unwrap().into());
            let last = detail(&tx, &request, share).unwrap();
            assert_eq!(gaps(&last), (3, 4, 1));
            assert!(last.get("next").is_none());
            assert_eq!(last["items"][0]["measurements"][4]["state"], "priced");
            assert_eq!(last["items"][0]["measurements"][4]["amount_nanos"], 0);
            assert_eq!(
                last["items"][1]["measurements"][0]["reason"],
                "charge_basis_unknown"
            );
            assert_eq!(last["items"][2]["measurements"][0]["state"], "covered");
            request.after = None;
            request.view = Some(read::DetailView::Summary);
            let summary = detail(&tx, &request, share).unwrap();
            assert_eq!(summary["row"], first["row"]);
            assert_eq!(summary["row"], last["row"]);
            assert_eq!(summary["row"]["range"]["calls"], 49);
            assert_eq!(summary["row"]["whole"]["calls"], 53);
            assert_eq!(
                summary["whole_pricing"],
                json!({"calls":53,"unpriced_measurements":4,"pending_measurements":1})
            );
            assert_eq!(summary.as_object().unwrap().len(), 3);
        }
    }
}

#[test]
fn runs_summary_counts_undated_measurements_and_returns_zero_for_no_calls() {
    let conn = test_support::conn();
    record(&conn, "empty", "empty", "ledger-session", Kind::Started, 1);
    record(
        &conn,
        "undated",
        "undated",
        "ledger-session",
        Kind::Started,
        1,
    );
    call(
        &conn,
        "broca",
        "broca",
        "undated-call",
        json!({
            "run_ref":"undated", "occurred_at_ms":null, "measurements":[
                {"role":"duration","unit":"second","kind":"observed","source":"fixture","quantity_units":9,"quantity_exponent":0}
            ],
        }),
        2,
    );
    let tx = conn.unchecked_transaction().unwrap();
    for (run, calls, unpriced) in [("empty", 0, 0), ("undated", 1, 1)] {
        for share in [false, true] {
            let mut request = request(run);
            let page = detail(&tx, &request, share).unwrap();
            assert_eq!(gaps(&page), (calls, unpriced, 0));
            request.view = Some(read::DetailView::Summary);
            let summary = detail(&tx, &request, share).unwrap();
            assert_eq!(summary["row"], page["row"]);
            assert_eq!(
                summary["whole_pricing"],
                json!({"calls":calls,"unpriced_measurements":unpriced,"pending_measurements":0})
            );
        }
    }
}

unsafe extern "C" fn trace_statements(
    _: u32,
    context: *mut std::ffi::c_void,
    statement: *mut std::ffi::c_void,
    _: *mut std::ffi::c_void,
) -> std::ffi::c_int {
    // The test installs this callback only for the lifetime of the statement log.
    unsafe {
        let sql = rusqlite::ffi::sqlite3_sql(statement.cast());
        if !sql.is_null() {
            let log = &mut *context.cast::<Vec<String>>();
            log.push(std::ffi::CStr::from_ptr(sql).to_string_lossy().into_owned());
        }
    }
    0
}

#[test]
fn runs_summary_skips_the_detail_item_walk_and_legacy_loads_membership_once() {
    let conn = test_support::conn();
    record(&conn, "start", "trace", "ledger-session", Kind::Started, 1);
    call(
        &conn,
        "broca",
        "broca",
        "trace-call",
        json!({
            "run_ref":"trace","measurements":[
                {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0},
                {"role":"duration","unit":"second","kind":"observed","source":"fixture","quantity_units":2,"quantity_exponent":0}
            ],
        }),
        2,
    );
    run_figures::rebuild_hours(&conn);
    let tx = conn.unchecked_transaction().unwrap();
    for share in [false, true] {
        for view in [None, Some(read::DetailView::Summary)] {
            let mut request = request("trace");
            request.view = view;
            let mut statements = Vec::<String>::new();
            unsafe {
                rusqlite::ffi::sqlite3_trace_v2(
                    tx.handle(),
                    rusqlite::ffi::SQLITE_TRACE_STMT,
                    Some(trace_statements),
                    std::ptr::from_mut(&mut statements).cast(),
                );
            }
            let result = detail(&tx, &request, share);
            unsafe {
                rusqlite::ffi::sqlite3_trace_v2(tx.handle(), 0, None, std::ptr::null_mut());
            }
            let result = result.unwrap();
            let count = |text| statements.iter().filter(|sql| sql.contains(text)).count();
            let page = usize::from(view.is_none());
            assert_eq!(
                count("SELECT k.kind,k.name FROM execution_local_id owner"),
                1
            );
            assert_eq!(
                count("SELECT event_key,occurred_at_ms FROM execution_call_atom"),
                1
            );
            assert_eq!(
                count("CROSS JOIN step_message m ON m.event_key=k.value"),
                page
            );
            assert_eq!(count("FROM selected e LEFT JOIN measurement"), page);
            assert_eq!(
                count("FROM priced_charge h INDEXED BY priced_charge_generation_identity"),
                1 - page
            );
            assert_eq!(
                count("FROM priced_charge WHERE supersedes"),
                0,
                "clean hour fell back to the ledger"
            );
            if view.is_some() {
                assert_eq!(
                    result["whole_pricing"],
                    json!({"calls":1,"unpriced_measurements":1,"pending_measurements":1})
                );
                let observed = statements
                    .iter()
                    .find(|sql| sql.contains("WHERE m.kind='observed'"))
                    .unwrap();
                let mut explain = tx
                    .prepare(&format!("EXPLAIN QUERY PLAN {observed}"))
                    .unwrap();
                let plan = explain
                    .query_map(["[1]"], |row| row.get::<_, String>(3))
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap()
                    .join("\n");
                assert!(
                    plan.contains("SEARCH m USING") && plan.contains("event_key=?"),
                    "{plan}"
                );
                assert!(
                    plan.contains(
                        "SEARCH h USING COVERING INDEX priced_charge_generation_identity"
                    ),
                    "{plan}"
                );
            }
        }
    }
}
