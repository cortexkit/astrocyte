use super::*;

fn paid_call(conn: &mut Connection, id: &str, at: Option<i64>, payer: &str, tokens: i64) -> i64 {
    let mut event: ingest::EventRecordRequest = serde_json::from_value(json!({
        "producer":"opencode", "producer_ref":id, "provider":"provider", "model":"a",
        "harness":"opencode", "session":"session-a", "occurred_at_ms":at, "charge_basis":"metered_api",
        "measurements":[
            {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":tokens,"quantity_exponent":0},
            {"role":"request","unit":"request","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
    })).unwrap();
    event.runner = Some("thalamus".into());
    event.auth_selection = Some("selected-key".into());
    event.resolved_credential = Some(payer.into());
    let saved = ingest::record_event(conn, &event, 1).unwrap();
    let key = conn
        .query_row(
            "SELECT event_key FROM usage_event WHERE event_id=?1",
            [saved.event_id],
            |r| r.get(0),
        )
        .unwrap();
    price(conn, key, "metered_api", tokens);
    key
}

fn paid_drain(conn: &mut Connection, now: i64, hours: usize) {
    let mut build = SummaryMaintenance::default();
    for _ in 0..hours {
        let reader = conn.transaction().unwrap();
        assert!(build.read_paid(&reader, now).unwrap());
        reader.commit().unwrap();
        let writer = conn.transaction().unwrap();
        assert!(build.publish_paid(&writer).unwrap());
        writer.commit().unwrap();
    }
    assert!(!build.read_paid(conn, now).unwrap(), "paid hours remain");
}

fn allowance(conn: &Connection, payer: &str, amount: &str, unit: &str) {
    conn.execute(
        "INSERT INTO vault_allowance_history VALUES(?1,'1970-01',?2,?3,1)",
        params![payer, amount, unit],
    )
    .unwrap();
}

fn spend(conn: &mut Connection, query: &ReportRequest, zone: Tz) -> SpendReport {
    let tx = conn.transaction().unwrap();
    crate::report::spend_report_in_zone(&tx, query, 2 * DAY_MS, zone).unwrap()
}

#[test]
fn fast_reports_paid_credit_rounds_once_per_local_day_and_includes_new_keys() {
    let mut conn = conn();
    for hour in [1, 2] {
        paid_call(
            &mut conn,
            &format!("hour-{hour}"),
            Some(hour * HOUR_MS),
            "new-key",
            1,
        );
    }
    summaries(&mut conn);
    drain(&mut conn);
    paid_drain(&mut conn, DAY_MS, 2);
    let query = request(json!({"grouping":["model","workload"],"grain":"range"}));
    assert_eq!(spend(&mut conn, &query, Tz::UTC).totals[0].total_nanos, 6);
    // Both hours were cached before the key had an allowance. Two three-nano
    // calls at half price bill three nanos together, not two nanos per hour.
    allowance(&conn, "new-key", "1", "request");
    let cached = spend(&mut conn, &query, Tz::UTC);
    assert_eq!(cached.totals[0].total_nanos, 3);
    assert_eq!(cached.rows[0].metered_nanos, 3);
    conn.execute_batch(
        "DELETE FROM paid_call_cell; DELETE FROM paid_key_usage;
                        UPDATE attribution_hour SET paid_revision=NULL;",
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(cached).unwrap(),
        serde_json::to_value(spend(&mut conn, &query, Tz::UTC)).unwrap()
    );
}

#[test]
fn fast_reports_paid_late_call_is_visible_before_rebuild() {
    let mut conn = conn();
    allowance(&conn, "payer", "1", "request");
    paid_call(&mut conn, "early", Some(HOUR_MS + 1), "payer", 1);
    summaries(&mut conn);
    drain(&mut conn);
    paid_drain(&mut conn, DAY_MS, 1);
    let query = request(json!({"grouping":["workload"],"grain":"range"}));
    assert_eq!(spend(&mut conn, &query, Tz::UTC).totals[0].total_nanos, 0);
    paid_call(&mut conn, "late", Some(HOUR_MS + 2), "payer", 3);
    let late = spend(&mut conn, &query, Tz::UTC);
    assert_eq!(late.totals[0].events_total, 2);
    assert_eq!(late.totals[0].total_nanos, 6);
    assert_eq!(late.rows[0].metered_nanos, 6);
    conn.execute_batch(
        "DELETE FROM paid_call_cell; DELETE FROM paid_key_usage;
                        UPDATE attribution_hour SET paid_revision=NULL;",
    )
    .unwrap();
    assert_eq!(
        serde_json::to_value(late).unwrap(),
        serde_json::to_value(spend(&mut conn, &query, Tz::UTC)).unwrap()
    );
}
