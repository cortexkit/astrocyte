use super::*;
use crate::fleet_runs::{Read, Walk};
use crate::report::{
    allowances::{
        shared::{CalendarRequest, CreditConflicts, EvidencePlan},
        AllowancePart, Billing,
    },
    fleet,
    overview::{self, SelectionRequest, Slot},
    ReportRequest,
};

fn conflicts(pairs: &[(&str, &str)], billing: Option<&Billing>) -> CreditConflicts {
    let pairs = pairs
        .iter()
        .map(|&(key, month)| (key.into(), month.parse().unwrap()))
        .collect();
    CreditConflicts::new(Kolkata, pairs, billing).unwrap()
}

fn request(group: &str, filters: Value) -> ReportRequest {
    serde_json::from_value(json!({
        "grain":"day", "timezone":Kolkata.name(), "grouping":[group],
        "from_ms":FROM, "to_ms":TO, "where":filters,
    }))
    .unwrap()
}

fn seed_control_calls(conn: &Connection) {
    paid(conn, "zero", None, "zero", FROM + 1, 0);
    call(
        conn,
        "broca",
        "broca",
        "unpriced",
        json!({"auth_selection":"unpriced"}),
        FROM + 2,
    );
    call(
        conn,
        "broca",
        "broca",
        "undated",
        json!({
            "auth_selection":"undated", "occurred_at_ms":null,
            "measurements":[test_support::measurement("input", Some(1))],
        }),
        FROM,
    );
    charge(conn, "undated", 17);
    let event: EventRecordRequest = serde_json::from_value(json!({
        "producer":"opencode", "producer_ref":"outside", "provider":"fixture-provider",
        "model":"fixture-model", "occurred_at_ms":FROM + 2, "charge_basis":"metered_api",
        "auth_selection":"outside", "measurements":[test_support::measurement("input", Some(1))],
    }))
    .unwrap();
    write(conn, |tx| {
        record_event_in_tx(tx, &event, FROM, DeliveryPath::Read).unwrap();
        drain(tx).unwrap();
    });
    charge(conn, "outside", 23);
}

fn charge_heads(conn: &Connection) -> Vec<(String, i64)> {
    conn.prepare(
        "SELECT e.producer_ref,c.charge_nanos FROM priced_charge c JOIN usage_event e USING(event_key)
         WHERE NOT EXISTS (SELECT 1 FROM priced_charge next WHERE next.supersedes=c.charge_key)
         ORDER BY e.producer_ref",
    )
    .unwrap()
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
    .unwrap()
    .collect::<Result<_, _>>()
    .unwrap()
}

fn list_rates(conn: &Connection) {
    let history = serde_json::from_value(json!({
        "source":"synthetic", "provider_id":"fixture-provider", "model_id":"fixture-model",
        "fact_prefix":"rate.", "eras":[], "served_by_key":{
            "rate.input":[{"from_ms":0,"until_ms":null,"state":"value","value":{
                "state":"priced","units":3_000_000,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}
            }}]
        }
    })).unwrap();
    let rate =
        crate::rate_era::fetched(history, "fixture-provider", "fixture-model", None).unwrap();
    crate::rate_era::publish(conn, &rate, 1).unwrap();
}

#[test]
fn shared_credit_witnesses_report_uses_selected_priced_rows_only() {
    let conn = test_support::conn();
    list_rates(&conn);
    seed_control_calls(&conn);
    paid(&conn, "a-1", Some("a"), "alpha", FROM + 1, 13);
    paid(&conn, "a-2", Some("a"), "alpha", SECOND_DAY + 1, 15);
    paid(&conn, "b", Some("b"), "beta", FROM + 2, 9);
    paid(&conn, "agreed", Some("b"), "agree", FROM + 3, 10);
    let conflicts = conflicts(
        &[
            ("alpha", "2024-12"),
            ("alpha", "2025-01"),
            ("beta", "2025-01"),
            ("outside", "2025-01"),
            ("undated", "2025-01"),
            ("unpriced", "2025-01"),
            ("zero", "2025-01"),
        ],
        None,
    );
    let allowance: AllowancePart = serde_json::from_value(json!({
        "time_zone":Kolkata.name(), "fractions":{"agree":{"2025-01-04":["1","2"]}},
    }))
    .unwrap();
    let billing = Billing::from_part(allowance).unwrap();
    let heads = charge_heads(&conn);
    assert_eq!(
        heads
            .iter()
            .map(|(key, price)| (key.as_str(), *price))
            .collect::<Vec<_>>(),
        [
            ("a-1", 13),
            ("a-2", 15),
            ("agreed", 10),
            ("b", 9),
            ("outside", 23),
            ("undated", 17),
            ("zero", 0),
        ]
    );

    for cached in [false, true] {
        if cached {
            rebuild_hours(&conn);
        }
        for group in ["provider", "workload"] {
            let query = request(group, json!({"model":["fixture-model"]}));
            let (figures, hits) =
                fleet::read_billed_part_with_hits(&conn, &query, TO, &billing, &conflicts).unwrap();
            assert_eq!(hits, [1, 2]);
            let ordinary = fleet::read_billed_part(&conn, &query, TO, &billing).unwrap();
            assert_eq!(json!(&figures), json!(ordinary));
            let report = fleet::merge(
                &query,
                TO,
                COMPUTER,
                [(COMPUTER.to_owned(), figures)].into(),
            )
            .unwrap()
            .report;
            let usd = report
                .totals
                .iter()
                .find(|total| total.currency.as_deref() == Some("USD"))
                .unwrap();
            assert_eq!((usd.total_nanos, usd.metered_nanos), (42, 42));
            assert_eq!(
                json!(usd.allowance_credit),
                json!({"currency":"USD","nanos":5})
            );
            assert_eq!(usd.valuation.row.list_value.nanos, 15);
            let none = request(group, json!({"model":["not-selected"]}));
            let (_, hits) =
                fleet::read_billed_part_with_hits(&conn, &none, TO, &billing, &conflicts).unwrap();
            assert!(hits.is_empty());
        }
    }
    assert_eq!(charge_heads(&conn), heads);
}

#[test]
fn shared_credit_witnesses_follow_both_midnights_in_one_hour() {
    let conn = test_support::conn();
    let zone = chrono_tz::America::St_Johns;
    let start = 1_257_040_800_000_i64;
    let end = start + HOUR;
    // The local date is November 1 for one minute between two parts of October 31.
    for (name, minute, price) in [("nov", 30, 7), ("oct", 31, 11)] {
        paid(
            &conn,
            name,
            Some("run"),
            name,
            start + minute * 60_000,
            price,
        );
    }
    let conflicts = CreditConflicts::new(
        zone,
        ["nov", "oct"]
            .into_iter()
            .flat_map(|key| {
                ["2009-10", "2009-11"]
                    .into_iter()
                    .map(move |month| (key.into(), month.parse().unwrap()))
            })
            .collect(),
        None,
    )
    .unwrap();
    let billing = Billing::default();
    for cached in [false, true] {
        if cached {
            rebuild_hours(&conn);
        }
        for group in ["provider", "workload"] {
            let mut query = request(group, json!({}));
            query.from_ms = Some(start);
            query.to_ms = Some(end);
            query.timezone = "UTC".into();
            query.grain = "hour".into();
            let (figures, hits) =
                fleet::read_billed_part_with_hits(&conn, &query, end, &billing, &conflicts)
                    .unwrap();
            assert_eq!(hits, [1, 2], "{group}, cached={cached}");
            assert_eq!(
                json!(figures),
                json!(fleet::read_billed_part(&conn, &query, end, &billing).unwrap())
            );
        }
        let query = serde_json::from_value(json!({"v":2,"from_ms":start,"to_ms":end})).unwrap();
        let walk = Walk::plan(&query, COMPUTER, []).unwrap();
        let (figures, hits, row_hits) = read::runs_part_with_hits(
            &conn,
            &query,
            Some(COMPUTER),
            StatusSnapshot::default(),
            end,
            walk.reads().next().unwrap(),
            &billing,
            &conflicts,
        )
        .unwrap();
        assert_eq!(hits, [1, 2]);
        assert_eq!(row_hits, [vec![1, 2]]);
        assert_eq!(json!(figures.totals.cost), usd(18));
    }
}

#[test]
fn shared_credit_witnesses_overview_keeps_previous_usage_after_comparison_cutoff() {
    let conn = test_support::conn();
    let utc_hour = |at: i64| at.div_euclid(HOUR) * HOUR;
    let (previous_start, current_start, current_end) =
        (utc_hour(FROM), utc_hour(SECOND_DAY), utc_hour(TO));
    // Both sides disagree about a request allowance. The local priced call
    // measures tokens, not requests, but still witnesses the dispute.
    write(&conn, |tx| {
        tx.execute(
            "INSERT INTO vault_allowance_history VALUES('prior','2025-01','3','request',1)",
            [],
        )
        .unwrap();
    });
    call(
        &conn,
        "broca",
        "broca",
        "prior",
        json!({
            "auth_selection":"prior", "measurements":[test_support::measurement("input", Some(1))],
        }),
        previous_start + 2 * HOUR,
    );
    charge(&conn, "prior", 7);
    let calendar = CalendarRequest::through(Kolkata, TO).unwrap();
    let periods = calendar.read_part(&conn).unwrap();
    let plan = EvidencePlan::new(&calendar, [&periods], [], 1024 * 1024, 16).unwrap();
    let [request] = plan.requests() else {
        panic!("expected one evidence batch")
    };
    let local = request.read(&conn).unwrap();
    assert_eq!(
        json!(local.part())["months"][0]["entries"][0]["days"],
        json!([])
    );
    let peer = request
        .decode_part(json!({"months":[{"month":"2025-01","entries":[
            {"credential":"prior","state":"active","unit":"request","amount":"4","days":[]}
        ]}]}))
        .unwrap();
    let shared = plan.reduce(&[vec![local], vec![peer]], []).unwrap();
    assert!(shared.billing.part().is_none());
    let mut pairs = shared.disputes;
    let month = "2025-01".parse().unwrap();
    pairs.push(("repeat".into(), month));
    paid(&conn, "prev", None, "repeat", previous_start + 1, 11);
    paid(&conn, "curr", None, "repeat", current_start + 1, 19);
    let conflicts = CreditConflicts::new(Kolkata, pairs, None).unwrap();
    let selection = serde_json::from_value::<SelectionRequest>(json!({
        "timezone":UTC.name(), "grain":"hour", "split":"model", "compare_grain":"hour",
        "lists":["provider","workload"],
        "previous":{"from_ms":previous_start,"to_ms":current_start,"compare_to_ms":previous_start + HOUR},
        "current":{"from_ms":current_start,"to_ms":current_end,"compare_to_ms":current_start + HOUR},
    }))
    .unwrap()
    .validate()
    .unwrap();
    let (parts, hits) =
        overview::read_billed_parts_with_hits(&conn, &selection, TO, &shared.billing, &conflicts)
            .unwrap();
    assert_eq!(hits, [0, 1]);
    assert_eq!(
        json!(&parts),
        json!(overview::read_billed_parts(&conn, &selection, TO, &shared.billing).unwrap())
    );
    let merged = overview::merge(
        &selection,
        TO,
        COMPUTER,
        [(COMPUTER.to_owned(), parts)].into(),
    )
    .unwrap();
    let previous = &merged
        .iter()
        .find(|row| row.slot == Slot::Previous)
        .unwrap()
        .report;
    assert_eq!(
        previous
            .totals
            .iter()
            .find(|total| total.currency.as_deref() == Some("USD"))
            .unwrap()
            .total_nanos,
        18
    );
    assert!(previous
        .rows
        .iter()
        .any(|row| row.bucket_start_ms >= previous_start + HOUR && row.total_nanos == 7));
    let projected = overview::project_fleet(&selection, &merged).unwrap();
    assert_eq!(json!(projected)["changes"]["calls"]["rows"], json!([]));
    assert_eq!(
        charge_heads(&conn),
        [
            ("curr".to_owned(), 19),
            ("prev".to_owned(), 11),
            ("prior".to_owned(), 7)
        ]
    );
}

#[test]
fn shared_credit_witnesses_runs_separates_range_and_candidate_hits() {
    let conn = test_support::conn();
    list_rates(&conn);
    seed_control_calls(&conn);
    paid(&conn, "old-a", Some("a"), "early-a", DECEMBER, 11);
    paid(&conn, "new-a", Some("a"), "alpha", FROM + 1, 13);
    paid(&conn, "old-b", Some("b"), "early-b", DECEMBER + HOUR, 17);
    paid(&conn, "new-b", Some("b"), "not-disputed", FROM + 3, 19);
    paid(
        &conn,
        "old-clean",
        Some("clean"),
        "not-disputed",
        DECEMBER - HOUR,
        3,
    );
    paid(
        &conn,
        "new-clean",
        Some("clean"),
        "not-disputed",
        FROM + 4,
        5,
    );
    let conflicts = conflicts(
        &[
            ("alpha", "2025-01"),
            ("early-a", "2024-12"),
            ("early-b", "2024-12"),
            ("outside", "2025-01"),
            ("undated", "2025-01"),
            ("unpriced", "2025-01"),
            ("zero", "2025-01"),
        ],
        None,
    );
    let billing = Billing::default();
    let mut query: read::ListRequest = serde_json::from_value(json!({
        "v":2,"from_ms":FROM,"to_ms":TO,"include_unmanaged":true,"limit":1,
    }))
    .unwrap();
    let clock = StatusSnapshot::default();
    let range = |request: &read::ListRequest, read: Read<'_>| {
        read::runs_part_with_hits(
            &conn,
            request,
            Some(COMPUTER),
            clock,
            TO,
            read,
            &billing,
            &conflicts,
        )
        .unwrap()
    };
    let walk = Walk::plan(&query, COMPUTER, []).unwrap();
    let read = walk.reads().next().unwrap();
    let (figures, hits, row_hits) = range(&query, read);
    assert_eq!((hits, row_hits), (vec![0], vec![vec![2]]));
    assert_eq!(figures.rows[0].key.identity.storage_parts(), ("broca", "b"));
    assert_eq!(json!(figures.totals.cost), usd(60));
    assert_eq!(
        json!(figures.totals.unmanaged.as_ref().unwrap()[0].figures.cost),
        usd(23)
    );
    assert!(figures.totals.allowance_credit.is_none());
    assert_eq!(
        json!(&figures),
        json!(read::runs_part(&conn, &query, Some(COMPUTER), clock, TO, read, &billing).unwrap())
    );
    let (all, _, row_hits) = range(&query, Read { limit: 3, ..read });
    assert_eq!(row_hits, [vec![2], vec![0, 1], vec![]]);
    assert_eq!(all.rows[1].key.identity.storage_parts(), ("broca", "a"));
    assert_eq!(all.rows[2].key.identity.storage_parts(), ("broca", "clean"));
    let (figures_only, hits, rows) = range(
        &query,
        Read {
            figures_only: true,
            ..read
        },
    );
    assert!(figures_only.rows.is_empty() && rows.is_empty());
    assert_eq!(hits, [0]);
    query.after = walk.merge(figures, Default::default()).unwrap().next;
    assert!(query.after.is_some());
    let walk = Walk::plan(&query, COMPUTER, []).unwrap();
    let (figures, hits, row_hits) = range(&query, walk.reads().next().unwrap());
    assert_eq!(figures.rows[0].key.identity.storage_parts(), ("broca", "a"));
    assert_eq!((hits, row_hits), (vec![0], vec![vec![0, 1]]));
    assert_eq!(json!(figures.totals.cost), usd(60));
    let filtered = serde_json::from_value(json!({
        "v":2,"from_ms":FROM,"to_ms":TO,"where":{"runner":[{"runner":"thalamus"}]},
    }))
    .unwrap();
    let filtered_read = Read {
        computer: COMPUTER,
        position: None,
        first_revision: None,
        figures_only: false,
        limit: 1,
    };
    let (filtered, hits, row_hits) = range(&filtered, filtered_read);
    assert!(filtered.rows.is_empty() && hits.is_empty() && row_hits.is_empty());

    let mut detail: read::DetailRequest = serde_json::from_value(json!({
        "v":2,"key":figures.rows[0].key,"from_ms":FROM,"to_ms":TO,"view":"summary",
    }))
    .unwrap();
    let detail_page = |request: &read::DetailRequest| {
        let (figures, hits) = read::shared_detail_with_hits(
            &conn,
            request,
            Some(COMPUTER),
            clock,
            TO,
            &billing,
            &conflicts,
        )
        .unwrap();
        assert_eq!(hits, [0, 1]);
        let figures = json!(figures);
        assert_eq!(figures["row"]["whole"]["cost"], usd(24));
        assert_eq!(figures["row"]["range"]["cost"], usd(13));
        assert_eq!(figures["row"]["whole"]["list_value"]["nanos"], 6);
        figures
    };
    assert_eq!(detail_page(&detail)["whole_pricing"]["calls"], 2);
    detail.view = None;
    detail.limit = Some(1);
    let first = detail_page(&detail);
    detail.after = Some(first["next"].as_str().unwrap().to_owned());
    let second = detail_page(&detail);
    assert_ne!(first["items"], second["items"]);
    assert_eq!(
        charge_heads(&conn),
        [
            ("new-a".to_owned(), 13),
            ("new-b".to_owned(), 19),
            ("new-clean".to_owned(), 5),
            ("old-a".to_owned(), 11),
            ("old-b".to_owned(), 17),
            ("old-clean".to_owned(), 3),
            ("outside".to_owned(), 23),
            ("undated".to_owned(), 17),
            ("zero".to_owned(), 0),
        ]
    );
}
