use chrono::DateTime;
use serde_json::json;

use super::*;

fn request(zone: Tz, first: &str, last: &str, credentials: &[&str]) -> EvidenceRequest {
    EvidenceRequest::new(
        zone,
        first.parse().unwrap(),
        last.parse().unwrap(),
        credentials.iter().map(|key| (*key).into()).collect(),
        usize::MAX,
    )
    .unwrap()
}

fn ms(text: &str) -> i64 {
    DateTime::parse_from_rfc3339(text)
        .unwrap()
        .timestamp_millis()
}

fn call(
    conn: &Connection,
    id: &str,
    date: &str,
    undated: bool,
    selected: &str,
    resolved: Option<&str>,
    producer: &str,
) -> i64 {
    let at = ms(date);
    conn.query_row(
        "INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,
             auth_selection,resolved_credential,charge_basis)
         VALUES (?1,?2,?1,?3,?4,?5,?6,'metered_api') RETURNING event_key",
        params![
            id,
            producer,
            (!undated).then_some(at),
            at,
            selected,
            resolved
        ],
        |row| row.get(0),
    )
    .unwrap()
}

fn measurement(
    conn: &Connection,
    event: i64,
    unit: &str,
    kind: &str,
    quantity: Option<i64>,
    exponent: i32,
) {
    conn.execute(
        "INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
         VALUES (?1,'input',?2,?3,'fixture',?4,?5)",
        params![event, unit, kind, quantity, quantity.map(|_| exponent)],
    )
    .unwrap();
}

fn price(conn: &Connection, event: i64, nanos: i64, supersedes: Option<i64>) -> i64 {
    let generation = if supersedes.is_some() { 2 } else { 1 };
    let origin = if supersedes.is_some() {
        "operator_reprice"
    } else {
        "pricing_pass"
    };
    let tx = conn.unchecked_transaction().unwrap();
    tx.execute(
        "UPDATE usage_event SET pricing_generation=?2,currency='USD' WHERE event_key=?1",
        params![event, generation],
    )
    .unwrap();
    let charge_key = tx.query_row(
        "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
             basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,
             resolved_at_ms,catalog_entry,origin,recorded_at_ms,supersedes)
         VALUES (?1,'input','token',?2,'priced','metered_api',0,'USD',?3,1,9,'none','fixture',1,'{}',?4,1,?5)
         RETURNING charge_key",
        params![event, generation, nanos, origin, supersedes], |row| row.get(0),
    ).unwrap();
    tx.commit().unwrap();
    charge_key
}

#[test]
fn shared_evidence_produces_complete_days_in_each_months_unit() {
    let conn = crate::test_support::conn();
    conn.execute_batch(
        "INSERT INTO vault_allowance_history VALUES
          ('payer','2026-01','10','request',30),
          ('payer','2026-02','0.01','usd',20),
          ('payer','2026-02','0.02','usd',10),
          ('payer','2026-03',NULL,NULL,40),
          ('unmeasured','2026-01','1','request',30),
          ('outside','2026-01','1','request',30),
          ('zero','2026-01','1','usd',30)",
    )
    .unwrap();
    let jan = "2026-01-19T12:00:00Z";
    let jan_last = "2026-02-01T00:30:00Z";
    let feb = "2026-02-01T05:30:00Z";
    let unpriced = call(
        &conn,
        "unpriced",
        jan,
        false,
        "alias",
        Some("payer"),
        "fixture",
    );
    measurement(&conn, unpriced, "request", "billed", Some(25), -1);
    measurement(&conn, unpriced, "token", "billed", Some(99), 0);
    let undated = call(&conn, "undated", jan_last, true, "payer", None, "fixture");
    measurement(&conn, undated, "request", "billed", Some(1), 0);
    let observed = call(&conn, "observed", jan, false, "payer", None, "fixture");
    measurement(&conn, observed, "request", "observed", Some(99), 0);
    let outside = call(&conn, "outside", jan, false, "outside", None, "claude-code");
    measurement(&conn, outside, "request", "billed", Some(99), 0);
    let outside = call(
        &conn,
        "outside-undated",
        jan,
        true,
        "payer",
        None,
        "claude-code",
    );
    measurement(&conn, outside, "request", "billed", Some(99), 0);
    call(
        &conn,
        "missing",
        "2025-12-31T12:00:00Z",
        false,
        "payer",
        None,
        "fixture",
    );
    call(
        &conn,
        "removed",
        "2026-03-01T12:00:00Z",
        false,
        "payer",
        None,
        "fixture",
    );
    let unmeasured = call(
        &conn,
        "unmeasured",
        jan,
        false,
        "unmeasured",
        None,
        "fixture",
    );
    measurement(&conn, unmeasured, "request", "billed", None, 0);
    let zero = call(&conn, "zero", jan, false, "zero", None, "fixture");
    measurement(&conn, zero, "token", "billed", Some(0), 0);
    price(&conn, zero, 0, None);
    let charged = call(&conn, "charged", feb, false, "payer", None, "fixture");
    measurement(&conn, charged, "token", "billed", Some(1), 0);
    let superseded = price(&conn, charged, 81, None);
    price(&conn, charged, 12, Some(superseded));
    let second = call(&conn, "second", feb, true, "payer", None, "fixture");
    measurement(&conn, second, "token", "billed", None, 0);
    price(&conn, second, 7, None);
    conn.pragma_update(None, "query_only", true).unwrap();

    let request = request(
        chrono_tz::America::New_York,
        "2025-12",
        "2026-04",
        &["payer", "alias", "unmeasured", "outside", "zero"],
    );
    let evidence = request.read(&conn).unwrap();
    let unused = |key| json!({"credential":key,"state":"unused"});
    let none = |month, state| {
        json!({"month":month,"entries":[
            {"credential":"payer","state":state},unused("alias"),unused("unmeasured"),unused("outside"),unused("zero")
        ]})
    };
    let actual = serde_json::to_value(evidence.part()).unwrap();
    assert_eq!(
        actual,
        json!({"months":[
            none("2025-12", "missing"),
            {"month":"2026-01","entries":[
                {"credential":"payer","state":"active","amount":"10","unit":"request","days":[["2026-01-19","2.5"],["2026-01-31","1"]]},
                unused("alias"),
                {"credential":"unmeasured","state":"active","amount":"1","unit":"request","days":[]},
                unused("outside"),
                {"credential":"zero","state":"active","amount":"1","unit":"usd","days":[]}
            ]},
            {"month":"2026-02","entries":[
                {"credential":"payer","state":"active","amount":"0.02","unit":"usd","days":[["2026-02-01","19"]]},
                unused("alias"),unused("unmeasured"),unused("outside"),unused("zero")
            ]},
            none("2026-03", "removed"),
            none("2026-04", "unused")
        ]})
    );
    assert_eq!(request.decode_part(actual).unwrap(), evidence);
}

#[test]
fn shared_evidence_month_is_complete_when_the_clock_returns_to_it() {
    let conn = crate::test_support::conn();
    conn.execute_batch(
        "INSERT INTO vault_allowance_history VALUES ('key','2009-10','10','request',1)",
    )
    .unwrap();
    // At 02:31Z the local clock turned back from 00:01 to 23:01 on October 31.
    for (id, when, quantity) in [
        ("before", "2009-11-01T02:25:00Z", 2),
        ("first-november", "2009-11-01T02:30:30Z", 7),
        ("returned-to-october", "2009-11-01T02:40:00Z", 3),
        ("second-november", "2009-11-01T03:30:30Z", 11),
    ] {
        let event = call(&conn, id, when, false, "key", None, "fixture");
        measurement(&conn, event, "request", "billed", Some(quantity), 0);
    }
    let zone = chrono_tz::America::St_Johns;
    let read = |first, last| {
        let evidence = request(zone, first, last, &["key"]).read(&conn).unwrap();
        serde_json::to_value(evidence.part()).unwrap()
    };
    let october = read("2009-10", "2009-10");
    let november = read("2009-11", "2009-11");
    assert_eq!(
        october["months"][0]["entries"][0]["days"],
        json!([["2009-10-31", "5"]])
    );
    assert_eq!(
        november["months"][0]["entries"][0]["days"],
        json!([["2009-11-01", "18"]])
    );
    assert_eq!(
        read("2009-10", "2009-11"),
        json!({"months":[october["months"][0],november["months"][0]]})
    );
}

#[test]
fn shared_evidence_queries_use_both_metered_date_indexes() {
    let conn = crate::test_support::conn();
    let plan = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {}", usage_sql()))
        .unwrap()
        .query_map(params![0, 100, "[\"key\"]"], |row| row.get::<_, String>(3))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    for (index, column) in [
        ("usage_event_budget_occurred", "occurred_at_ms"),
        ("usage_event_budget_undated_recorded", "recorded_at_ms"),
    ] {
        let entry = format!("SEARCH usage_event USING INDEX {index} ({column}>? AND {column}<?)");
        assert!(plan.contains(&entry), "{plan:#?}");
    }
    assert!(
        !plan
            .iter()
            .any(|entry| entry.starts_with("SCAN usage_event")),
        "{plan:#?}"
    );
}

#[test]
fn shared_evidence_surfaces_corrupt_settings_and_store_failures() {
    let request = request(chrono_tz::UTC, "2026-01", "2026-01", &["key"]);
    let conn = crate::test_support::conn();
    conn.execute_batch(
        "INSERT INTO vault_allowance_history VALUES ('key','2026-01','0.001','usd',1)",
    )
    .unwrap();
    // Validation is of applicable recorded settings, even where nothing used them.
    assert!(matches!(
        request.read(&conn),
        Err(Error::Report(ReportError::Integrity(_)))
    ));
    assert!(matches!(
        request.read(&Connection::open_in_memory().unwrap()),
        Err(Error::Report(ReportError::Store(_)))
    ));
}
