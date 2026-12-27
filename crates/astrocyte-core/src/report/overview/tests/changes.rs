use serde::Serialize;
use serde_json::json;

use super::{comparisons, project, report, row, total, value, NANO};
use crate::report::{overview::Comparisons, ReportError};

#[test]
fn changes_use_exclusive_bucket_starts_and_flatten_without_paths_for_ordinary_splits() {
    #[derive(Serialize)]
    struct Reply {
        ready: bool,
        #[serde(flatten)]
        comparisons: Comparisons,
    }

    let model = |name, bounds, calls| {
        let mut row = row(Some(name), bounds);
        let project = row.grouping.remove("project").unwrap();
        row.grouping.insert("model".into(), project);
        row.events_total = calls;
        row
    };
    let current = report(vec![
        model("shared", (12, 24), 6),
        model("shared", (24, 36), 50),
        model("not-comparable", (24, 36), 70),
    ]);
    let previous = report(vec![
        model("shared", (0, 4), 2),
        model("shared", (4, 12), 80),
        model("gone", (0, 4), 9),
    ]);
    let reply = serde_json::to_value(Reply {
        ready: true,
        comparisons: comparisons(&current, &previous, "model", 24, 4).unwrap(),
    })
    .unwrap();
    assert_eq!(reply["ready"], true);
    assert!(reply.get("paths").is_none());
    assert_eq!(
        reply["changes"]["calls"],
        json!({"unvalued": false, "rows": [
            {"key": "gone", "previous": 9, "current": 0},
            {"key": "shared", "previous": 2, "current": 6}
        ]})
    );
    let cut_inside =
        serde_json::to_value(comparisons(&current, &previous, "model", 13, 1).unwrap()).unwrap();
    assert_eq!(cut_inside["changes"], reply["changes"]);
}

#[test]
fn paid_uses_one_current_currency_and_bounds_even_for_unpriced_currencyless_rows() {
    let money = |currency: Option<&str>, nanos, bounds| {
        let mut row = row(Some("/path"), bounds);
        row.currency = currency.map(str::to_owned);
        row.total_nanos = nanos;
        row
    };
    let mut unpriced = money(None, 500 * NANO, (1, 2));
    unpriced.events_unpriced = 1;
    let mut current = report(vec![
        money(Some("USD"), NANO, (1, 2)),
        money(Some("GBP"), 7 * NANO, (1, 2)),
        money(Some("EUR"), 12 * NANO, (1, 2)),
        unpriced,
    ]);
    current.totals = vec![
        total(Some("GBP"), 15 * NANO),
        total(None, 500 * NANO),
        total(Some("EUR"), 12 * NANO),
        total(Some("EUR"), 3 * NANO),
    ];
    let mut previous = report(vec![
        money(Some("GBP"), -8 * NANO, (0, 1)),
        money(Some("USD"), 99 * NANO, (0, 1)),
    ]);
    previous.totals = vec![total(Some("USD"), 99 * NANO)];

    let result = project(&current, &previous);
    assert_eq!(
        result["changes"]["paid"],
        json!({"unvalued": false, "rows": [
            {"key": "/path", "previous": -8_000_000_000_i64, "current": 7_000_000_000_i64}
        ]})
    );
    assert_eq!(
        result["paths"]["paid"]["bars"][0]["whole"],
        json!({"amount": 7_000_000_000_i64, "bound": true, "has_calls": true})
    );
    assert_eq!(
        result["paths"]["calls"]["bars"][0]["whole"],
        json!({"amount": 4, "bound": false, "has_calls": true})
    );

    current.totals.push(total(Some("EUR"), 1));
    let european = project(&current, &previous);
    assert_eq!(
        european["changes"]["paid"]["rows"],
        json!([{"key": "/path", "previous": 0, "current": 12_000_000_000_i64}])
    );
    current.totals.push(total(Some("USD"), 0));
    let result = project(&current, &previous);
    assert_eq!(
        result["changes"]["paid"]["rows"],
        json!([{"key": "/path", "previous": 99_000_000_000_i64, "current": 1_000_000_000_i64}])
    );
    current.totals = vec![total(None, 0)];
    assert_eq!(
        project(&current, &previous)["changes"]["paid"],
        result["changes"]["paid"]
    );
}

#[test]
fn signed_changes_are_not_chart_clamped_and_equal_amounts_are_not_unvalued() {
    let mut old = row(Some("/net"), (0, 1));
    value(&mut old, 1, Some(11));
    let mut now = row(Some("/net"), (1, 2));
    value(&mut now, 1, Some(5));
    let result = project(&report(vec![now]), &report(vec![old]));
    assert_eq!(
        result["changes"]["saved"],
        json!({"unvalued": false, "rows": [{"key": "/net", "previous": -10, "current": -4}]})
    );
    assert_eq!(
        result["changes"]["list"],
        json!({"unvalued": false, "rows": []})
    );
}

#[test]
fn saved_subtracts_nanos_before_conversion_to_display_units() {
    let mut now = row(Some("/path"), (0, 1));
    value(&mut now, i64::MAX, Some(i64::MAX - 1));
    let result = project(&report(vec![now]), &report(vec![]));
    assert_eq!(
        result["changes"]["saved"],
        json!({"unvalued": false, "rows": [{"key": "/path", "previous": 0, "current": 1}]})
    );
    assert_eq!(
        result["paths"]["saved"]["bars"][0]["whole"],
        json!({"amount": 1, "bound": false, "has_calls": true})
    );
}

#[test]
fn checked_counts_and_saved_subtraction_refuse_overflow() {
    let empty = report(vec![]);
    let mut huge = row(Some("/path"), (0, 1));
    huge.events_total = u64::MAX;
    let one = row(Some("/path"), (0, 1));
    assert!(matches!(
        comparisons(&report(vec![huge, one]), &empty, "project", 1, 0),
        Err(ReportError::Arithmetic)
    ));

    let mut saved = row(Some("/path"), (0, 1));
    value(&mut saved, i64::MAX, Some(-1));
    assert!(matches!(
        comparisons(&report(vec![saved]), &empty, "project", 1, 0),
        Err(ReportError::Arithmetic)
    ));
}
