use serde_json::json;

use super::*;

fn request(spans: Value) -> CalendarRequest {
    CalendarRequest::decode(json!({"time_zone":"UTC","spans":spans})).unwrap()
}

#[test]
fn shared_calendar_coalesces_positive_changes_without_enumerating_months() {
    let conn = crate::test_support::conn();
    conn.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2049)
         INSERT INTO vault_allowance_history
           SELECT printf('key-%04d',i),'2026-01','10','request',1 FROM n
           UNION ALL
           SELECT printf('key-%04d',i),'2026-02','0.01','usd',2 FROM n",
    )
    .unwrap();
    let request = request(json!([{"last":"2026-02"}]));
    let part = request.read_part(&conn).unwrap();
    assert_eq!(part.periods.len(), 2049);
    for (index, period) in part.periods.iter().enumerate() {
        assert_eq!(&*period.credential, format!("key-{:04}", index + 1));
        assert_eq!(
            (period.first, period.last),
            ("2026-01".parse().unwrap(), "2026-02".parse().unwrap())
        );
    }
    assert_eq!(
        request
            .decode_part(serde_json::to_value(&part).unwrap())
            .unwrap(),
        part
    );
}

#[test]
fn shared_calendar_clips_to_spans_and_uses_append_order_not_effective_order() {
    let conn = crate::test_support::conn();
    conn.execute_batch(
        "INSERT INTO vault_allowance_history VALUES
          ('key','2025-12','1','request',5),
          ('key','2026-04','1','usd',40),
          ('key','2026-03',NULL,NULL,30),
          ('key','2026-05','1','usd',50),
          ('key','2026-06','2','usd',60),
          ('skipped','2026-07','not-a-decimal','usd',40),
          ('skipped','2026-08',NULL,NULL,50)",
    )
    .unwrap();
    let spans = json!([
        {"first":"2026-01","last":"2026-05"},
        {"first":"2026-06","last":"2026-06"},
        {"first":"2026-08","last":"2026-08"}
    ]);
    let request = request(spans.clone());
    assert_eq!(
        serde_json::to_value(&request).unwrap(),
        json!({"time_zone":"UTC","spans":spans})
    );
    let part = request.read_part(&conn).unwrap();
    let expected = json!({"periods":[
        {"credential":"key","first":"2026-01","last":"2026-02"},
        {"credential":"key","first":"2026-05","last":"2026-06"},
        {"credential":"key","first":"2026-08","last":"2026-08"}
    ]});
    assert_eq!(serde_json::to_value(&part).unwrap(), expected);
    assert_eq!(request.decode_part(expected).unwrap(), part);
}

#[test]
fn shared_calendar_bounds_rows_locally_and_as_received() {
    let conn = crate::test_support::conn();
    conn.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4097)
         INSERT INTO vault_allowance_history SELECT CAST(i AS TEXT),'2026-01','10','request',1 FROM n",
    ).unwrap();
    let request = request(json!([{"last":"2026-01"}]));
    assert!(matches!(request.read_part(&conn), Err(Error::TooLarge)));
    let period = json!({"credential":"key","first":"2026-01","last":"2026-01"});
    let too_many = json!({"periods": vec![period; MAX_PERIODS + 1]});
    assert!(matches!(
        request.decode_part(too_many),
        Err(Error::TooLarge)
    ));
}

#[test]
fn shared_calendar_rejects_noncanonical_spans_and_nonmaximal_reply_periods() {
    let distinct = |count| {
        let spans = (1..=count)
            .map(|year| {
                let month = format!("{:04}-01", 2000 + year);
                json!({"first":month,"last":month})
            })
            .collect::<Vec<_>>();
        CalendarRequest::decode(json!({"time_zone":"UTC","spans":spans}))
    };
    assert!(distinct(16).is_ok());
    assert!(distinct(17).is_err());
    for spans in [
        json!([]),
        json!(vec![json!({"last":"2026-01"}); 17]),
        json!([["2026-01", "2026-02"]]),
        json!([{"first":null,"last":"2026-01"}]),
        json!([{"last":"2026-01","extra":1}]),
        json!([{"first":"2026-01"}]),
        json!([{"last":"0000-01"}]),
        json!([{"last":"10000-01"}]),
        json!([{"last":"2026-1"}]),
        json!([{"last":"2026-13"}]),
        json!([{"first":"2026-02","last":"2026-01"}]),
        json!([{"last":"2026-01"},{"first":"2026-02","last":"2026-03"}]),
        json!([{"first":"2026-01","last":"2026-02"},{"first":"2026-02","last":"2026-03"}]),
        json!([{"first":"2026-03","last":"2026-03"},{"first":"2026-01","last":"2026-02"}]),
    ] {
        let value = json!({"time_zone":"UTC","spans":spans});
        assert!(CalendarRequest::decode(value.clone()).is_err(), "{value}");
    }
    let request = request(json!([
        {"first":"2026-01","last":"2026-03"}, {"first":"2026-05","last":"2026-06"}
    ]));
    let period = |first, last| json!({"credential":"key","first":first,"last":last});
    for periods in [
        json!([period("2026-01", "2026-02"), period("2026-02", "2026-03")]),
        json!([period("2026-01", "2026-01"), period("2026-02", "2026-03")]),
        json!([period("2026-01", "2026-05")]),
        json!([period("2025-12", "2026-01")]),
        json!([period("2026-03", "2026-02")]),
        json!([["key", "2026-01", "2026-01"]]),
        json!([null]),
        json!([{"credential":"key","first":"2026-01","last":"2026-01","extra":1}]),
    ] {
        let value = json!({"periods":periods});
        assert!(request.decode_part(value.clone()).is_err(), "{value}");
    }
}

#[test]
fn shared_calendar_surfaces_applicable_corruption_and_store_errors() {
    let conn = crate::test_support::conn();
    conn.execute_batch(
        "INSERT INTO vault_allowance_history VALUES ('key','2026-01','0','request',1)",
    )
    .unwrap();
    let request = request(json!([{"last":"2026-01"}]));
    assert!(matches!(
        request.read_part(&conn),
        Err(Error::Report(ReportError::Integrity(_)))
    ));
    assert!(matches!(
        request.read_part(&Connection::open_in_memory().unwrap()),
        Err(Error::Report(ReportError::Store(_)))
    ));
}
