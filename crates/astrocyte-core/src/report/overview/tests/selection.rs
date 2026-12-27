use std::collections::BTreeMap;

use chrono::DateTime;
use chrono_tz::{America::St_Johns, Asia::Kolkata, UTC};
use rusqlite::Connection;
use serde_json::{json, Value};

use super::{report, row};
use crate::report::overview::{Selection, SelectionRequest, Slot};
use crate::report::{allowances::Plan, spend_report, ReportError, ReportRequest};
use crate::usage_origin::Origin;

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

fn at(text: &str) -> i64 {
    DateTime::parse_from_rfc3339(text)
        .unwrap()
        .timestamp_millis()
}

fn window(from_ms: i64, to_ms: i64, compare_to_ms: i64) -> Value {
    json!({"from_ms": from_ms, "to_ms": to_ms, "compare_to_ms": compare_to_ms})
}

fn request() -> Value {
    json!({
        "timezone": "UTC",
        "current": window(10 * DAY + 1, 11 * DAY + 2, 11 * DAY),
        "previous": window(1, DAY + 2, DAY),
        "grain": "day",
        "split": "model",
        "lists": [],
    })
}

fn decode(value: Value) -> SelectionRequest {
    serde_json::from_value(value).unwrap()
}

fn refusal(error: ReportError) -> &'static str {
    match error {
        ReportError::Refused(error) => error.code(),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn selection_shape_rejects_bad_members_but_allows_nullable_filter_values() {
    for (name, value) in [
        ("unknown", json!(1)),
        ("computers", json!("fleet")),
        ("timezone", Value::Null),
        ("grain", json!("week")),
        ("grain", json!(1)),
        ("grain", json!({"day": null})),
        ("compare_grain", json!("range")),
        ("compare_grain", json!({"hour": null})),
        ("compare_grain", Value::Null),
        ("split", json!("task")),
        ("split", json!({"model": null})),
        ("lists", json!(["project"])),
        ("lists", json!([{"model": null}])),
        ("lists", Value::Null),
        (
            "lists",
            json!(["alfonso", "provider", "workload", "project_id", "harness"]),
        ),
        ("where", Value::Null),
        ("where", json!({"origin": null})),
        ("where", json!({"model": [1]})),
        (
            "current",
            json!({"from_ms": 1, "to_ms": 2, "compare_to_ms": 2, "extra": 3}),
        ),
        ("current", json!({"from_ms": 1, "to_ms": 2})),
        ("current", json!([1, 2, 1])),
        ("previous", json!([1, 2, 1])),
        (
            "previous",
            json!({"from_ms": null, "to_ms": 2, "compare_to_ms": 1}),
        ),
    ] {
        let mut input = request();
        input[name] = value;
        assert!(
            serde_json::from_value::<SelectionRequest>(input).is_err(),
            "{name}"
        );
    }
    let period = window(1, 2, 1);
    let positional = json!(["UTC", {}, period, period, "day", "model", [], "hour"]);
    assert!(serde_json::from_value::<SelectionRequest>(positional).is_err());
    for field in ["timezone", "current", "previous", "grain", "split", "lists"] {
        let mut input = request();
        input.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<SelectionRequest>(input).is_err(),
            "{field}"
        );
    }
    let mut input = request();
    input["where"] = json!({"model": [null]});
    let raw = decode(input);
    assert!(!raw.has_explicit_origin());
    let selection = raw.validate().unwrap();
    assert_eq!(selection.origin(), Origin::CortexKit);
    assert!(selection.request().has_explicit_origin());
    assert_eq!(selection.reports()[0].request().filters["model"], [None]);
    assert_eq!(
        serde_json::to_value(selection.request()).unwrap()["where"]["origin"],
        json!(["cortexkit"]),
    );
}

#[test]
fn selection_expands_disjoint_reports_in_order_with_or_without_compare() {
    let mut input = request();
    input["grain"] = json!("hour");
    input["lists"] = json!(["workload", "provider", "alfonso", "project_id"]);
    input["where"] = json!({"alfonso": [null], "origin": ["unmanaged"]});

    let selection = decode(input.clone()).validate().unwrap();
    assert_eq!(selection.origin(), Origin::Unmanaged);
    let details = |selection: &Selection| {
        selection
            .reports()
            .iter()
            .map(|report| {
                let request = report.request();
                (
                    report.slot().as_str(),
                    request.grain.clone(),
                    request.grouping.clone(),
                    (request.from_ms.unwrap(), request.to_ms.unwrap()),
                    report.normalized_range(),
                )
            })
            .collect::<Vec<_>>()
    };
    let current = (10 * DAY + 1, 11 * DAY + 2);
    let previous = (1, DAY + 2);
    let current_days = (10 * DAY, 12 * DAY);
    let mut expected = vec![
        (
            "current",
            "hour".into(),
            vec!["model".into()],
            current,
            (10 * DAY, 11 * DAY + HOUR),
        ),
        (
            "previous",
            "hour".into(),
            vec!["model".into()],
            previous,
            (0, DAY + HOUR),
        ),
    ];
    expected.extend(
        ["workload", "provider", "alfonso", "project_id"].map(|group| {
            (
                group,
                "range".into(),
                vec![group.into()],
                current,
                current_days,
            )
        }),
    );
    assert_eq!(details(&selection), expected);

    input["compare_grain"] = json!("day");
    let selection = decode(input).validate().unwrap();
    expected.insert(2, ("compare", "day".into(), vec![], previous, (0, 2 * DAY)));
    assert_eq!(details(&selection), expected);
    assert_eq!(selection.reports()[2].slot(), Slot::Compare);
    for report in selection.reports() {
        assert!(report.is_attribution());
        assert_eq!(report.request().origin().unwrap(), Origin::Unmanaged);
        assert_eq!(report.request().filters["alfonso"], [None]);
    }
}

#[test]
fn selection_rejects_invalid_origins_lists_and_cutoffs() {
    for origin in [
        json!([]),
        json!([null]),
        json!(["unknown"]),
        json!(["cortexkit", "unmanaged"]),
    ] {
        let mut input = request();
        input["where"] = json!({"origin": origin});
        assert_eq!(
            refusal(decode(input).validate().unwrap_err()),
            "invalid_filter"
        );
    }
    for lists in [json!(["harness", "harness"]), json!(["model"])] {
        let mut input = request();
        input["lists"] = lists;
        assert_eq!(
            refusal(decode(input).validate().unwrap_err()),
            "invalid_grouping"
        );
    }
    for side in ["current", "previous"] {
        for (cutoff, valid) in [(0, false), (1, true), (2, true), (3, true), (4, false)] {
            let mut input = request();
            input[side] = window(1, 3, cutoff);
            let result = decode(input).validate();
            if valid {
                assert!(result.is_ok());
            } else {
                assert_eq!(refusal(result.unwrap_err()), "invalid_range");
            }
        }
    }
}

#[test]
fn selection_validates_each_slot_like_spend_report_even_for_unmanaged() {
    let conn = Connection::open_in_memory().unwrap();
    for (edits, ordinary, code) in [
        (
            json!({"previous": window(3, 1, 2)}),
            json!({"from_ms": 3, "to_ms": 1}),
            "invalid_range",
        ),
        (
            json!({"timezone": "unknown/zone"}),
            json!({"timezone": "unknown/zone"}),
            "invalid_timezone",
        ),
        (
            json!({"where": {"origin": ["unmanaged"], "model": []}}),
            json!({"where": {"origin": ["unmanaged"], "model": []}}),
            "invalid_filter",
        ),
        (
            json!({"lists": ["project_id", "harness"], "where": {"origin": ["unmanaged"], "alfonso": [null]}}),
            json!({"grouping": ["harness"], "grain": "range", "where": {"origin": ["unmanaged"], "alfonso": [null]}}),
            "combination_unavailable",
        ),
        (
            json!({"compare_grain": "hour", "timezone": "Asia/Kolkata"}),
            json!({"grouping": [], "grain": "hour", "timezone": "Asia/Kolkata"}),
            "hour_timezone_unsupported",
        ),
        (
            json!({"compare_grain": "hour", "previous": window(1, 31 * DAY + 1, 1)}),
            json!({"grouping": [], "grain": "hour", "to_ms": 31 * DAY + 1}),
            "range_too_large",
        ),
        (
            json!({"current": window(1, 400 * DAY + 1, 1)}),
            json!({"to_ms": 400 * DAY + 1}),
            "range_too_large",
        ),
    ] {
        let mut input = request();
        input["where"] = json!({"origin": ["unmanaged"]});
        input
            .as_object_mut()
            .unwrap()
            .extend(edits.as_object().unwrap().clone());
        let mut control = json!({
            "grouping": ["model"], "grain": "day", "timezone": "UTC",
            "from_ms": 1, "to_ms": DAY + 2, "where": {"origin": ["unmanaged"]},
        });
        control
            .as_object_mut()
            .unwrap()
            .extend(ordinary.as_object().unwrap().clone());
        let control: ReportRequest = serde_json::from_value(control).unwrap();
        assert_eq!(
            refusal(spend_report(&conn, &control, DAY).unwrap_err()),
            code
        );
        assert_eq!(refusal(decode(input).validate().unwrap_err()), code);
    }
}

#[test]
fn selection_cutoffs_change_only_comparable_buckets_for_both_grains_and_sides() {
    for (grain, width) in [("hour", HOUR), ("day", DAY)] {
        let current_start = 10 * DAY;
        let previous_start = 0;
        let make_report = |start, counts: [u64; 2]| {
            let mut first = row(Some("/path"), (start, start + width));
            first.events_total = counts[0];
            let mut second = row(Some("/path"), (start + width, start + 2 * width));
            second.events_total = counts[1];
            report(vec![first, second])
        };
        let current = make_report(current_start, [6, 50]);
        let previous = make_report(previous_start, [2, 80]);
        let assemble = |current_cutoff, previous_cutoff| {
            let mut input = request();
            input["current"] = window(
                current_start + 1,
                current_start + width + 2,
                current_start + current_cutoff,
            );
            input["previous"] = window(
                previous_start + 1,
                previous_start + width + 2,
                previous_start + previous_cutoff,
            );
            input["grain"] = json!(grain);
            input["split"] = json!("project");
            input["compare_grain"] = json!("hour");
            input["lists"] = json!(["model"]);
            decode(input).validate().unwrap()
        };
        let closed = width + 2;
        let full = assemble(closed, closed);
        let full_paths = serde_json::to_value(full.comparisons(&current, &previous).unwrap())
            .unwrap()["paths"]
            .clone();
        assert_eq!(full_paths["calls"]["bars"][0]["whole"]["amount"], 6);
        assert_eq!(full_paths["calls"]["bars"][1]["whole"]["amount"], 50);
        for (c, p, expected_c, expected_p) in [
            (closed, closed, 56, 82),
            (1, closed, 0, 82),
            (closed, 1, 56, 0),
            (2, closed, 6, 82),
            (closed, 2, 56, 2),
            (width, width, 6, 2),
        ] {
            let selection = assemble(c, p);
            assert_eq!(selection.reports().len(), full.reports().len());
            for (slot, control) in selection.reports().iter().zip(full.reports()) {
                assert_eq!(slot.slot(), control.slot());
                assert_eq!(slot.request(), control.request());
            }
            let reply =
                serde_json::to_value(selection.comparisons(&current, &previous).unwrap()).unwrap();
            assert_eq!(reply["paths"], full_paths);
            assert_eq!(
                reply["changes"]["calls"]["rows"],
                json!([
                    {"key": "/path", "previous": expected_p, "current": expected_c}
                ]),
                "{grain}: {c}, {p}"
            );
        }
    }
}

fn allowance_history(first_month: &str, keys: usize) -> Connection {
    let conn = crate::test_support::conn();
    for key in 0..keys {
        conn.execute(
            "INSERT INTO vault_allowance_history VALUES(?1,?2,'1','token',1)",
            (format!("key-{key:02}"), first_month),
        )
        .unwrap();
    }
    conn
}

#[test]
fn selection_allowances_match_ordinary_months_at_the_st_johns_rollback() {
    let conn = allowance_history("2009-10", 1);
    let current = at("2009-11-01T02:25:00Z");
    let previous = at("2009-10-25T02:25:00Z");
    let mut input = request();
    input["current"] = window(current, current + 1, current);
    input["previous"] = window(previous, previous + 1, previous);
    input["grain"] = json!("hour");
    let selection = decode(input).validate().unwrap();
    // Both ends of the widened UTC hour are in October, but the clock visits
    // November for one minute between them. The ordinary plan uses the ends.
    let plan = selection.allowance_plan(&conn, St_Johns).unwrap().unwrap();
    assert_eq!(plan.requests().len(), 1);
    let requests = serde_json::to_value(plan.requests()).unwrap();
    assert_eq!(requests[0]["from_ms"], at("2009-10-01T00:00:00-02:30"));
    assert_eq!(requests[0]["to_ms"], at("2009-11-01T00:00:00-02:30"));
    for selected in selection.reports() {
        let ordinary = Plan::load(&conn, selected.request(), St_Johns, None).unwrap();
        assert_eq!(requests, serde_json::to_value(ordinary.requests()).unwrap());
    }
}

#[test]
fn selection_allowances_use_normalized_spans_in_the_allowance_zone_without_gap_months() {
    let conn = allowance_history("2024-10", 1);
    let mut input = request();
    let current = at("2025-01-31T18:31:00Z");
    let previous = at("2024-10-10T05:30:00Z");
    input["current"] = window(current, current + 1, current);
    input["previous"] = window(previous, previous + 1, previous);
    input["grain"] = json!("hour");
    let plan = decode(input.clone())
        .validate()
        .unwrap()
        .allowance_plan(&conn, Kolkata)
        .unwrap()
        .unwrap();
    let spans: Vec<_> = plan
        .requests()
        .iter()
        .map(|request| {
            assert_eq!(request.validate().unwrap(), Kolkata);
            let query = serde_json::to_value(request).unwrap();
            (
                query["from_ms"].as_i64().unwrap(),
                query["to_ms"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        spans,
        [
            (
                at("2024-10-01T00:00:00+05:30"),
                at("2024-11-01T00:00:00+05:30")
            ),
            // The narrow request starts in February here, but its UTC bucket also covers January.
            (
                at("2025-01-01T00:00:00+05:30"),
                at("2025-03-01T00:00:00+05:30")
            ),
        ]
    );

    input["where"] = json!({"origin": ["unmanaged"]});
    conn.execute("DROP TABLE vault_allowance_history", [])
        .unwrap();
    conn.execute("CREATE TABLE vault_allowance_history (unreadable)", [])
        .unwrap();
    assert!(decode(input)
        .validate()
        .unwrap()
        .allowance_plan(&conn, Kolkata)
        .unwrap()
        .is_none());
}

#[test]
fn selection_allowance_key_batches_count_overlapping_usage_once() {
    let conn = allowance_history("2025-01", 65);
    let january = at("2025-01-01T00:00:00Z");
    let mut input = request();
    input["current"] = window(january + DAY, january + 3 * DAY, january + 3 * DAY);
    input["previous"] = window(january, january + 2 * DAY, january + 2 * DAY);
    input["compare_grain"] = json!("hour");
    input["lists"] = json!(["provider", "workload"]);
    let plan = decode(input)
        .validate()
        .unwrap()
        .allowance_plan(&conn, UTC)
        .unwrap()
        .unwrap();
    assert_eq!(plan.requests().len(), 2);
    let mut parts = Vec::new();
    for (request, size) in plan.requests().iter().zip([64, 1]) {
        assert_eq!(request.validate().unwrap(), UTC);
        let query = serde_json::to_value(request).unwrap();
        assert_eq!(query["from_ms"], january);
        assert_eq!(query["to_ms"], january + 31 * DAY);
        let keys = query["keys"].as_array().unwrap();
        assert_eq!(keys.len(), size);
        parts.push(
            keys.iter()
                .map(|key| {
                    (
                        key["credential"].as_str().unwrap().to_owned(),
                        vec![("2025-01-02".into(), "2".into())],
                    )
                })
                .collect(),
        );
    }
    let usage = plan.peer_usage(parts).unwrap();
    let billing = plan
        .billing(plan.local_usage(&conn).unwrap(), [usage])
        .unwrap();
    let actual = serde_json::to_value(billing.part().unwrap()).unwrap();
    let expected: BTreeMap<_, _> = (0..65)
        .map(|key| {
            (
                format!("key-{key:02}"),
                json!({"2025-01-02": ["1000000000", "2000000000"]}),
            )
        })
        .collect();
    assert_eq!(actual["fractions"], json!(expected));
}

#[test]
fn selection_allowances_keep_the_month_batch_limit_across_overlapping_spans() {
    let conn = allowance_history("2024-01", 1);
    let feb_2024 = at("2024-02-01T00:00:00Z");
    let feb_2025 = at("2025-02-01T00:00:00Z");
    let mar_2025 = at("2025-03-01T00:00:00Z");
    let apr_2025 = at("2025-04-01T00:00:00Z");
    let mar_2026 = at("2026-03-01T00:00:00Z");
    let mut input = request();
    input["current"] = window(feb_2025, mar_2026, mar_2026);
    input["previous"] = window(feb_2024, mar_2025, mar_2025);
    let plan = decode(input)
        .validate()
        .unwrap()
        .allowance_plan(&conn, UTC)
        .unwrap()
        .unwrap();
    let spans: Vec<_> = plan
        .requests()
        .iter()
        .map(|request| {
            assert_eq!(request.validate().unwrap(), UTC);
            let query = serde_json::to_value(request).unwrap();
            (
                query["from_ms"].as_i64().unwrap(),
                query["to_ms"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(spans, [(feb_2024, apr_2025), (apr_2025, mar_2026)]);
}
