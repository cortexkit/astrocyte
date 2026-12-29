use super::*;

fn instant(text: &str) -> i64 {
    chrono::DateTime::parse_from_rfc3339(text)
        .unwrap()
        .timestamp_millis()
}

#[test]
fn allowance_hourly_spend_matches_a_full_base_row_scan_in_the_shared_zone() {
    let mut conn = conn();
    conn.execute(
        "INSERT INTO vault_allowance_history VALUES('free','2025-01','3','token',1)",
        [],
    )
    .unwrap();
    for (id, at, payer, list) in [
        ("a", "2025-01-04T17:10:00Z", "free", 3),
        ("b", "2025-01-04T18:10:00Z", "free", 7),
        ("c", "2025-01-04T18:40:00Z", "free", 1),
        ("d", "2025-01-04T19:10:00Z", "free", 1),
        ("e", "2025-01-05T19:10:00Z", "free", 9),
        ("f", "2025-01-04T20:10:00Z", "no-allowance", 5),
        ("outside", "2025-01-04T18:20:00Z", "free", 33),
    ] {
        let mut call: ingest::EventRecordRequest = serde_json::from_value(serde_json::json!({
            "producer":if id == "outside" { "pi" } else { "fixture" },"producer_ref":id,"provider":"provider","occurred_at_ms":instant(at),
            "charge_basis":"metered_api","auth_selection":"alias",
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0},
                            {"role":"output","unit":"token","kind":"billed","source":"fixture","quantity_units":0,"quantity_exponent":0}]
        })).unwrap();
        call.resolved_credential = Some(payer.into());
        let id = ingest::record_event(&mut conn, &call, 1).unwrap().event_id;
        priced(&mut conn, &id, "USD", list);
    }
    catch_up(&mut conn);
    let request = ReportRequest {
        from_ms: Some(instant("2025-01-04T00:00:00Z")),
        to_ms: Some(instant("2025-01-06T00:00:00Z")),
        ..request("UTC", "day", &[])
    };
    let mut scan = conn
        .prepare(
            "SELECT strftime('%s',occurred_at_ms/1000,'unixepoch','start of day')*1000,
                date(occurred_at_ms/1000,'unixepoch','+330 minutes'),
                resolved_credential,SUM(charge_nanos)
         FROM priced_charge JOIN usage_event USING(event_key)
         WHERE outcome='priced' AND producer_ref<>'outside' GROUP BY 1,2,3",
        )
        .unwrap();
    let mut base = BTreeMap::<i64, (i64, i64)>::new();
    let mut rows = scan.query([]).unwrap();
    while let Some(row) = rows.next().unwrap() {
        let at: i64 = row.get(0).unwrap();
        let shared_day: String = row.get(1).unwrap();
        let payer: String = row.get(2).unwrap();
        let list: i64 = row.get(3).unwrap();
        // Two free calls, then two calls that share the last free unit, then
        // a fully billed day. The two one-nano calls round once, not twice.
        let billed = match (payer.as_str(), shared_day.as_str()) {
            ("free", "2025-01-04") => 0,
            ("free", "2025-01-05") => list / 2,
            _ => list,
        };
        let subtotal = base.entry(at).or_default();
        subtotal.0 += billed;
        subtotal.1 += list - billed;
    }
    assert_eq!(
        base.values().copied().collect::<Vec<_>>(),
        [(6, 11), (9, 0)]
    );
    let zone = chrono_tz::Asia::Kolkata;
    for grouping in [vec![], vec!["workspace".into()]] {
        let mut request = ReportRequest {
            grouping,
            ..request.clone()
        };
        let report = spend_report_in_zone(&conn, &request, request.to_ms.unwrap(), zone).unwrap();
        let actual: Vec<_> = report
            .rows
            .iter()
            .map(|row| (row.bucket_start_ms, row.total_nanos, row.metered_nanos))
            .collect();
        let expected: Vec<_> = base
            .iter()
            .map(|(&at, &(billed, _))| (at, billed, billed))
            .collect();
        assert_eq!(actual, expected);
        let credit: i64 = base.values().map(|&(_, credit)| credit).sum();
        assert_eq!(
            report.totals[0].allowance_credit,
            AllowanceCredit::usd(credit)
        );
        request
            .filters
            .insert("origin".into(), vec![Some("unmanaged".into())]);
        let outside = spend_report_in_zone(&conn, &request, request.to_ms.unwrap(), zone).unwrap();
        assert_eq!(outside.rows.len(), 1);
        assert_eq!(outside.rows[0].total_nanos, 33);
        assert_eq!(outside.rows[0].metered_nanos, 33);
        assert_eq!(outside.totals[0].allowance_credit, None);
        assert_eq!(
            outside.totals[0]
                .valuation
                .row
                .deduced
                .as_ref()
                .unwrap()
                .nanos,
            33
        );
    }
}
