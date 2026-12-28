use super::super::allowance_vectors::{seed_call, Call};
use super::*;

const PAID: i64 = 6_000_000;

pub(super) fn overview_params(from: i64, to: i64) -> Value {
    json!({"grain":"day","timezone":"UTC","split":"model","lists":[],
        "computers":"fleet","credit_history":"shared",
        "current":{"from_ms":from,"to_ms":to,"compare_to_ms":to},
        "previous":{"from_ms":from-DAY,"to_ms":from,"compare_to_ms":from}})
}

pub(super) fn list_params(from: i64, to: i64) -> Value {
    json!({"v":2,"from_ms":from,"to_ms":to,"computers":"fleet","credit_history":"shared","limit":1})
}

fn detail_summary(computer: &str, run: &str) -> Value {
    let mut params = detail(computer, run);
    params.as_object_mut().unwrap().remove("limit");
    params["credit_history"] = json!("shared");
    params["view"] = json!("summary");
    params
}

fn usd(nanos: i64) -> Value {
    json!({"currency":"USD","nanos":nanos})
}

fn check_report_totals(totals: &Value, meter: i64, list: i64, credit: i64) {
    assert_eq!(totals["total_nanos"], meter, "totals: {totals}");
    assert_eq!(totals["metered_nanos"], meter);
    assert_eq!(totals["list_value"]["nanos"], list);
    if credit > 0 {
        assert_eq!(totals["allowance_credit"], usd(credit));
    } else {
        assert!(totals.get("allowance_credit").is_none());
    }
}

fn usd_total(reply: &Value) -> &Value {
    reply["totals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["currency"] == "USD")
        .unwrap_or_else(|| panic!("expected USD figures: {reply}"))
}

#[test]
fn shared_credit_peer_only_witness_reaches_report_and_overview_and_all_readers_agree() {
    let local = state(LOCAL);
    let peer = state(OWNER);
    let prior = AT - 2 * DAY;
    for who in [&local, &peer] {
        who.reconcile_budget_in_utc_for_test(NOW);
        setting(who, "2025-01", Some("0.01"), Some("usd"));
    }
    seed_call(
        &local,
        false,
        "broca",
        "outside-window",
        Call {
            at: prior,
            ..Call::default()
        },
    );
    seed_call(
        &peer,
        false,
        "broca",
        "selected-paid",
        Call {
            at: AT + 2,
            run: Some("selected"),
            ..Call::default()
        },
    );
    let daemon = serve_peer(OWNER, &peer);
    daemon.install(&local);

    for disputed in [false, true] {
        if disputed {
            setting(&local, "2025-01", Some("10"), Some("request"));
        }
        let expected = if disputed { PAID } else { 2_000_000 };
        let warning = if disputed {
            json!([{"month":"2025-01","keys":1}])
        } else {
            json!([])
        };
        let mut report_request = report_params();
        report_request["from_ms"] = json!(AT + 2);
        report_request["to_ms"] = json!(AT + 3);
        let report = report(&local, report_request).unwrap();
        let overview = ops::dispatch_with_clock(
            &local,
            ops::OP_OVERVIEW,
            overview_params(AT + 2, AT + 3),
            || NOW,
        )
        .unwrap();
        let list =
            ops::dispatch_with_clock(&local, ops::OP_RUNS_LIST, list_params(AT, AT + 3), || NOW)
                .unwrap();
        let detail = ops::dispatch_with_clock(
            &local,
            ops::OP_RUNS_DETAIL,
            detail_summary(OWNER, "selected"),
            || NOW,
        )
        .unwrap();
        check_report_totals(usd_total(&report), expected, PAID, PAID - expected);
        let current = usd_total(&overview["current"]);
        assert_eq!(current["total_nanos"], expected, "overview: {overview}");
        assert_eq!(current["list_value"]["nanos"], PAID);
        for figures in [
            &list["totals"],
            &list["rows"][0]["whole"],
            &detail["row"]["whole"],
        ] {
            assert_eq!(figures["cost"], json!([usd(expected)]));
        }
        if disputed {
            assert!(list["totals"].get("allowance_credit").is_none());
        } else {
            assert_eq!(list["totals"]["allowance_credit"], usd(PAID - expected));
        }
        for result in [&report, &overview, &list, &detail] {
            assert_eq!(result["credit_warnings"], warning);
            assert!(result.get("credit_hits").is_none());
        }
    }
    let requests = daemon.requests();
    let figures: Vec<_> = requests
        .iter()
        .filter_map(|(_, request)| {
            let params = &request["params"];
            matches!(
                params["part"].as_str(),
                Some("report" | "overview" | "runs_list" | "runs_detail")
            )
            .then_some(params)
        })
        .collect();
    assert_eq!(figures.len(), 8);
    for request in &figures[..4] {
        assert_eq!(
            request["allowance"]["fractions"][KEY]["2025-01-15"],
            json!(["2000000", "6000000"])
        );
        assert!(request.get("credit_conflicts").is_none());
    }
    for request in &figures[4..] {
        assert_eq!(
            request["credit_conflicts"]["pairs"],
            json!([[KEY, "2025-01"]])
        );
        assert!(request.get("allowance").is_none());
    }
    for who in [&local, &peer] {
        check_heads(who, &[PAID]);
    }
}

fn check_heads(state: &SharedState, expected: &[i64]) {
    let charges = state
        .with_conn(|conn| {
            let charges = conn
                .prepare(
                    "SELECT charge_nanos FROM priced_charge c
            WHERE NOT EXISTS (SELECT 1 FROM priced_charge next WHERE next.supersedes=c.charge_key)
            ORDER BY charge_nanos",
                )
                .unwrap()
                .query_map([], |row| row.get::<_, i64>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            Ok(charges)
        })
        .unwrap();
    assert_eq!(charges, expected);
}

#[test]
fn shared_credit_overview_warns_when_only_local_figures_witness() {
    let local = state(LOCAL);
    seed(&local, true);
    let peer = state(OWNER);
    seed_call(
        &peer,
        false,
        "broca",
        "outside-both-windows",
        Call {
            at: AT - 2 * DAY,
            ..Call::default()
        },
    );
    let daemon = serve_peer(OWNER, &peer);
    daemon.install(&local);
    let selected = ops::dispatch_with_clock(
        &local,
        ops::OP_OVERVIEW,
        overview_params(AT, AT + 1),
        || NOW,
    )
    .unwrap();
    assert_eq!(selected["current"]["totals"][0]["total_nanos"], PAID);
    assert_eq!(
        selected["credit_warnings"],
        json!([{"month":"2025-01","keys":1}])
    );
    assert_eq!(entry(&selected, OWNER)["included"], true);
}

pub(super) fn multi_month() -> (Value, Value) {
    const UNIT_CONFLICT: &str = "fixture-unit-conflict";
    const AMOUNT_CONFLICT: &str = "fixture-amount-conflict";
    const CLEAN: &str = "fixture-independent";
    const SCHEDULED: &str = "fixture-scheduled-changes";
    let local = state(LOCAL);
    let peer = state(OWNER);
    let march = FEBRUARY + 28 * DAY;
    let valuation = march + 2 * DAY;
    for (who, unit, amount, february_amount) in [
        (&local, "usd", "0.01", "0.01"),
        (&peer, "request", "1", "00.01"),
    ] {
        who.reconcile_budget_in_utc_for_test(valuation);
        setting(who, "2025-01", Some("1"), Some("request"));
        setting(who, "2025-02", Some(february_amount), Some("usd"));
        setting(who, "2025-03", None, None);
        for (month, amount) in [
            ("2025-01", Some("0.01")),
            ("2025-02", Some("0.02")),
            ("2025-03", None),
        ] {
            set_credit(who, SCHEDULED, month, amount, amount.map(|_| "usd"));
        }
        set_credit(who, UNIT_CONFLICT, "2025-01", Some(amount), Some(unit));
        set_credit(
            who,
            AMOUNT_CONFLICT,
            "2025-02",
            Some(if unit == "usd" { "0.01" } else { "0.02" }),
            Some("usd"),
        );
        for (model, key, at) in [
            ("switch-unit", KEY, AT),
            ("switch-unit", KEY, FEBRUARY + DAY),
            ("switch-unit", KEY, march + DAY),
            ("change-amount", SCHEDULED, AT),
            ("change-amount", SCHEDULED, FEBRUARY + DAY),
            ("change-amount", SCHEDULED, march + DAY),
            ("unit-conflict", UNIT_CONFLICT, AT),
            ("unit-conflict", UNIT_CONFLICT, FEBRUARY + DAY),
            ("amount-conflict", AMOUNT_CONFLICT, FEBRUARY + DAY),
        ] {
            seed_call(
                who,
                false,
                "broca",
                &format!("{model}-{at}"),
                Call {
                    at,
                    model,
                    key,
                    request: key == KEY && at == AT,
                    ..Call::default()
                },
            );
        }
    }
    set_credit(&local, CLEAN, "2025-02", Some("0.01"), Some("usd"));
    seed_call(
        &local,
        false,
        "broca",
        "independent",
        Call {
            at: FEBRUARY + DAY,
            model: "independent",
            key: CLEAN,
            ..Call::default()
        },
    );
    let daemon = serve_peer(OWNER, &peer);
    daemon.install(&local);
    let mut params = report_params();
    params["to_ms"] = json!(valuation);
    let result =
        ops::dispatch_with_clock(&local, ops::OP_REPORT, params.clone(), || valuation).unwrap();
    check_report_totals(&result["totals"][0], 70_000_000, 114_000_000, 44_000_000);
    assert_eq!(
        result["credit_warnings"],
        json!([{"month":"2025-01","keys":1},{"month":"2025-02","keys":2}])
    );
    assert_eq!(entry(&result, OWNER)["included"], true);
    let mut rows: Vec<_> = result["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["bucket_start_ms"].as_i64().unwrap(),
                row["metered_nanos"].as_i64().unwrap(),
                row["list_value"]["nanos"].as_i64().unwrap(),
            )
        })
        .collect();
    rows.sort_unstable();
    assert_eq!(
        rows,
        [
            (AT - DAY / 2, 2_000_000, 12_000_000),
            (AT - DAY / 2, 6_000_000, 12_000_000),
            (AT - DAY / 2, 12_000_000, 12_000_000),
            (FEBRUARY + DAY, 0, 6_000_000),
            (FEBRUARY + DAY, 0, 12_000_000),
            (FEBRUARY + DAY, 2_000_000, 12_000_000),
            (FEBRUARY + DAY, 12_000_000, 12_000_000),
            (FEBRUARY + DAY, 12_000_000, 12_000_000),
            (march + DAY, 12_000_000, 12_000_000),
            (march + DAY, 12_000_000, 12_000_000),
        ]
    );
    let evidence = dispatch_share_read(
        &peer,
        json!({"v":1,"part":"allowance_evidence","origin":"cortexkit",
        "time_zone":"UTC","first":"2025-01","last":"2025-02","credentials":[KEY]}),
    )
    .unwrap();
    assert_eq!(
        evidence["months"],
        json!([
            {"month":"2025-01","entries":[{"credential":KEY,"state":"active","amount":"1","unit":"request","days":[["2025-01-15","1"]]}]},
            {"month":"2025-02","entries":[{"credential":KEY,"state":"active","amount":"00.01","unit":"usd","days":[["2025-02-02","6000000"]]}]}
        ])
    );
    check_heads(&local, &[PAID; 10]);
    check_heads(&peer, &[PAID; 9]);
    (params, result)
}

#[test]
fn shared_credit_uses_the_asking_spending_zone_at_the_month_boundary() {
    let local = state(LOCAL);
    let peer = state(OWNER);
    let at = FEBRUARY + 30 * 60_000;
    setting(&peer, "2025-01", Some("0.01"), Some("usd"));
    setting(&peer, "2025-02", None, None);
    seed_call(
        &peer,
        false,
        "broca",
        "after-utc-midnight",
        Call {
            at,
            ..Call::default()
        },
    );
    let daemon = serve_peer(OWNER, &peer);
    daemon.install(&local);
    let mut params = report_params();
    params["from_ms"] = json!(at);
    params["to_ms"] = json!(at + 1);
    for (zone, meter) in [("America/New_York", 0), ("UTC", PAID)] {
        local.reconcile_budget_in_zone_for_test(at, zone);
        let result =
            ops::dispatch_with_clock(&local, ops::OP_REPORT, params.clone(), || at).unwrap();
        check_report_totals(&result["totals"][0], meter, PAID, PAID - meter);
        assert_eq!(result["credit_warnings"], json!([]));
        assert_eq!(entry(&result, OWNER)["included"], true);
    }
    check_heads(&peer, &[PAID]);
}

#[test]
fn shared_credit_rounds_report_groups_independently_of_the_whole_run() {
    let local = state(LOCAL);
    local.reconcile_budget_in_utc_for_test(NOW);
    setting(&local, "2025-01", Some("1"), Some("usd"));
    for (model, nanos) in [("small-a", 1), ("small-b", 1), ("large", 1_999_999_998)] {
        seed_call(
            &local,
            false,
            "broca",
            model,
            Call {
                model,
                nanos,
                run: Some("rounding"),
                ..Call::default()
            },
        );
    }
    let daemon = Daemon::start(|target, request| async move {
        if open(&request) {
            return Reply::Invalid;
        }
        assert_eq!(target, "callosum");
        roster(vec![])
    });
    daemon.install(&local);
    let grouped = report(&local, report_params()).unwrap();
    check_report_totals(
        usd_total(&grouped),
        999_999_999,
        2_000_000_000,
        1_000_000_001,
    );
    let list = ops::dispatch_with_clock(&local, ops::OP_RUNS_LIST, list_params(AT, AT + 2), || NOW)
        .unwrap();
    let detail = ops::dispatch_with_clock(
        &local,
        ops::OP_RUNS_DETAIL,
        detail_summary(LOCAL, "rounding"),
        || NOW,
    )
    .unwrap();
    for whole in [&list["rows"][0]["whole"], &detail["row"]["whole"]] {
        assert_eq!(whole["cost"], json!([usd(1_000_000_000)]));
    }
    assert_eq!(list["totals"]["allowance_credit"], usd(1_000_000_000));
    check_heads(&local, &[1, 1, 1_999_999_998]);
}
