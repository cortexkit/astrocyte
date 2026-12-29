use serde_json::json;

use super::{comparisons, project, report, row, value, NANO};
use crate::report::ReportError;

#[test]
fn saved_other_and_whole_value_raw_rows_before_deriving_or_clamping_savings() {
    let mut rows = Vec::new();
    for path in [
        "/winner0", "/winner1", "/winner2", "/winner3", "/winner4", "/winner5",
    ] {
        let mut winner = row(Some(path), (0, 1));
        value(&mut winner, 10 * NANO, Some(0));
        rows.push(winner);
    }
    let mut named_other = row(Some("/Other"), (0, 1));
    value(&mut named_other, 20 * NANO, None);
    let mut loss = row(Some("/loss"), (0, 1));
    value(&mut loss, 4 * NANO, Some(9 * NANO));
    let mut unknown = row(None, (0, 1));
    value(&mut unknown, 0, Some(NANO));
    rows.extend([named_other, loss, unknown, row(Some("/winner0"), (2, 3))]);

    let empty = report(vec![]);
    // Both periods have empty comparison windows, but the chart shows the full current report.
    let answer =
        serde_json::to_value(comparisons(&report(rows), &empty, "project", 0, 0).unwrap()).unwrap();
    assert_eq!(
        answer["changes"]["saved"],
        json!({"unvalued": false, "rows": []})
    );
    let saved = &answer["paths"]["saved"];
    assert_eq!(
        saved["keys"],
        json!([
            "/winner0", "/winner1", "/winner2", "/winner3", "/winner4", "/winner5", null, {"other": true}
        ])
    );
    assert_eq!(
        saved["bars"][0]["cells"][6],
        json!({"amount": -NANO, "bound": false, "has_calls": true})
    );
    assert_eq!(
        saved["bars"][0]["cells"][7],
        json!({"amount": 15 * NANO, "bound": false, "has_calls": true})
    );
    assert_eq!(
        saved["bars"][0]["whole"],
        json!({"amount": 74 * NANO, "bound": false, "has_calls": true})
    );
    assert_eq!(saved["bars"][1]["bucket_start_ms"], 2);
    assert_eq!(
        saved["bars"][1]["cells"][7],
        json!({"amount": null, "bound": false, "has_calls": false})
    );
    assert_eq!(
        answer["paths"]["calls"]["bars"][1]["cells"][7],
        json!({"amount": 0, "bound": false, "has_calls": false})
    );

    let list = &answer["paths"]["list"];
    assert_eq!(
        list["keys"],
        json!([
            "/Other", "/winner0", "/winner1", "/winner2", "/winner3", "/winner4", null, {"other": true}
        ])
    );
    assert_eq!(
        list["bars"][0]["cells"][0],
        json!({"amount": 20 * NANO, "bound": false, "has_calls": true})
    );
    assert_eq!(
        list["bars"][0]["cells"][6],
        json!({"amount": 0, "bound": false, "has_calls": true})
    );
    assert_eq!(
        list["bars"][0]["cells"][7],
        json!({"amount": 14 * NANO, "bound": false, "has_calls": true})
    );
}

#[test]
fn pending_absent_computed_zero_and_missing_cells_stay_distinct() {
    let mut pending = row(Some("/a"), (0, 1));
    pending.valuation.list_value.not_yet_valued_hours = 1;
    pending.valuation.deduced.as_mut().unwrap().pending_days = 2;
    let mut pending_again = pending.clone();
    pending_again
        .valuation
        .deduced
        .as_mut()
        .unwrap()
        .pending_days = 3;
    let mut absent = row(Some("/c"), (0, 1));
    absent.valuation = Default::default();
    let answer = project(
        &report(vec![
            row(Some("/b"), (0, 1)),
            pending,
            absent,
            pending_again,
            row(Some("/a"), (1, 2)),
        ]),
        &report(vec![]),
    );
    let zero = json!({"amount": 0, "bound": false, "has_calls": true});
    let missing = json!({"amount": null, "bound": false, "has_calls": false});
    let unavailable = json!({"amount": null, "bound": false, "has_calls": true});
    for metric in ["deduced", "list", "saved"] {
        let chart = &answer["paths"][metric];
        assert_eq!(chart["keys"], json!(["/a", "/b", "/c"]));
        assert_eq!(
            chart["bars"][0]["cells"],
            json!([unavailable, zero, unavailable])
        );
        assert_eq!(chart["bars"][1]["cells"], json!([zero, missing, missing]));
        assert_eq!(
            answer["changes"][metric],
            json!({"unvalued": true, "rows": []})
        );
    }
    for metric in ["deduced", "list", "paid", "saved", "tokens", "calls"] {
        let bars = &answer["paths"][metric]["bars"];
        assert_eq!(bars[0]["pending_days"], 5);
        assert_eq!(bars[1]["pending_days"], 0);
    }
    for metric in ["deduced", "list"] {
        assert_eq!(
            answer["paths"][metric]["bars"][0]["whole"],
            json!({"amount": 0, "bound": true, "has_calls": true})
        );
    }
    assert_eq!(
        answer["paths"]["saved"]["bars"][0]["whole"],
        json!({"amount": null, "bound": true, "has_calls": true})
    );
}

#[test]
fn only_reported_token_classes_and_uncertainty_contribute() {
    let mut classes = row(Some("/classes"), (0, 1));
    classes.usage.tokens.counts.input = Some(10);
    classes.usage.tokens.counts.cache_read = Some(3);
    classes.usage.tokens.counts.cache_write = Some(4);
    classes.usage.tokens.cache_write_5m = Some(4);
    classes.usage.tokens.counts.output = Some(0);
    classes.usage.tokens.counts.reasoning = Some(100);
    classes.usage.unknown_quantities.insert("input".into(), 0);
    classes.valuation.list_value.unvalued.measurements = 1;
    let mut reasoning = row(Some("/reasoning"), (0, 1));
    reasoning.usage.tokens.counts.reasoning = Some(5);
    reasoning.usage.unknown_quantities.insert("input".into(), 1);
    reasoning
        .valuation
        .list_value
        .base_rate_tier_untested_tokens = 1;
    let absent = row(Some("/no-tokens"), (0, 1));
    let result = project(&report(vec![reasoning, absent, classes]), &report(vec![]));
    assert_eq!(
        result["paths"]["tokens"]["keys"],
        json!(["/classes", "/reasoning", "/no-tokens"])
    );
    assert_eq!(
        result["paths"]["tokens"]["bars"][0]["cells"],
        json!([
            {"amount": 17, "bound": false, "has_calls": true},
            {"amount": 5, "bound": true, "has_calls": true},
            {"amount": 0, "bound": false, "has_calls": true}
        ])
    );
    for metric in ["list", "saved"] {
        assert_eq!(
            result["paths"][metric]["keys"],
            json!(["/classes", "/no-tokens", "/reasoning"])
        );
        assert_eq!(
            result["paths"][metric]["bars"][0]["cells"],
            json!([
                {"amount": 0, "bound": true, "has_calls": true},
                {"amount": 0, "bound": false, "has_calls": true},
                {"amount": 0, "bound": true, "has_calls": true}
            ])
        );
    }
}

#[test]
fn empty_intervals_have_no_bars_and_extraneous_paths_do_not_grow_the_reply() {
    let empty = report(vec![]);
    let answer = project(&empty, &empty);
    for metric in ["deduced", "list", "paid", "saved", "tokens", "calls"] {
        assert_eq!(
            answer["changes"][metric],
            json!({"unvalued": false, "rows": []})
        );
        assert_eq!(answer["paths"][metric], json!({"keys": [], "bars": []}));
    }

    let mut current = report(
        (0..7)
            .map(|i| row(Some(&format!("/name-{i}")), (1, 2)))
            .collect(),
    );
    let original = serde_json::to_vec(&project(&current, &empty)).unwrap();
    current.rows.extend((0..10_000).map(|i| {
        let mut extra = row(Some(&format!("/z-extra-unranked-project-{i}")), (1, 2));
        extra.events_total = 0;
        extra
    }));
    assert_eq!(
        serde_json::to_vec(&project(&current, &empty)).unwrap(),
        original
    );
}

#[test]
fn whole_bucket_pending_days_cannot_wrap() {
    let mut pending = row(Some("/a"), (0, 1));
    pending.valuation.deduced.as_mut().unwrap().pending_days = usize::MAX;
    let mut more = row(Some("/b"), (0, 1));
    more.valuation.deduced.as_mut().unwrap().pending_days = 1;
    assert!(matches!(
        comparisons(
            &report(vec![pending, more]),
            &report(vec![]),
            "project",
            0,
            0
        ),
        Err(ReportError::Arithmetic)
    ));
}
