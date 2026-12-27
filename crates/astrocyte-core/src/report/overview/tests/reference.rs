use std::collections::BTreeMap;

use serde::Deserialize;

use crate::runs::Tokens;
use crate::valuation::Unvalued;

use super::{comparisons, report, row, total, value, SpendReport, Value};

#[derive(Deserialize)]
struct Selection {
    split: String,
    current_cutoff: i64,
    previous_cutoff: i64,
}

#[derive(Deserialize)]
struct InputReport {
    rows: Vec<InputRow>,
    totals: Vec<InputTotal>,
}

#[derive(Deserialize)]
struct InputTotal {
    currency: Option<String>,
    total_nanos: i64,
}

#[derive(Deserialize)]
struct InputRow {
    project: Option<String>,
    bucket_start_ms: i64,
    bucket_end_ms: i64,
    currency: Option<String>,
    total_nanos: i64,
    events_total: u64,
    events_unpriced: u64,
    tokens: Tokens,
    #[serde(default)]
    unknown_quantities: BTreeMap<String, u64>,
    list_value: InputListValue,
    deduced: Option<InputDeduced>,
}

#[derive(Deserialize)]
struct InputListValue {
    nanos: i64,
    not_yet_valued_hours: usize,
    #[serde(default)]
    base_rate_tier_untested_tokens: i64,
    unvalued: Unvalued,
}

#[derive(Deserialize)]
struct InputDeduced {
    nanos: i64,
    pending_days: usize,
}

fn load(input: &str) -> SpendReport {
    let input: InputReport = serde_json::from_str(input).unwrap();
    let mut result = report(
        input
            .rows
            .into_iter()
            .map(|r| {
                let mut row = row(r.project.as_deref(), (r.bucket_start_ms, r.bucket_end_ms));
                row.currency = r.currency;
                row.total_nanos = r.total_nanos;
                row.events_total = r.events_total;
                row.events_unpriced = r.events_unpriced;
                row.usage.tokens.counts = r.tokens;
                row.usage.unknown_quantities = r.unknown_quantities;
                value(
                    &mut row,
                    r.list_value.nanos,
                    r.deduced.as_ref().map(|d| d.nanos),
                );
                row.valuation.list_value.not_yet_valued_hours = r.list_value.not_yet_valued_hours;
                row.valuation.list_value.base_rate_tier_untested_tokens =
                    r.list_value.base_rate_tier_untested_tokens;
                row.valuation.list_value.unvalued = r.list_value.unvalued;
                if let (Some(deduced), Some(input)) = (&mut row.valuation.deduced, r.deduced) {
                    deduced.pending_days = input.pending_days;
                }
                row
            })
            .collect(),
    );
    result.totals = input
        .totals
        .into_iter()
        .map(|t| total(t.currency.as_deref(), t.total_nanos))
        .collect();
    result
}

#[test]
fn six_chart_and_change_metrics_match_the_desktop_reference() {
    let selection: Selection =
        serde_json::from_str(include_str!("fixtures/selection.json")).unwrap();
    let current = load(include_str!("fixtures/current.json"));
    let previous = load(include_str!("fixtures/previous.json"));
    let expected: Value = serde_json::from_str(include_str!("fixtures/expected.json")).unwrap();
    let mut actual = serde_json::to_value(
        comparisons(
            &current,
            &previous,
            &selection.split,
            selection.current_cutoff,
            selection.previous_cutoff,
        )
        .unwrap(),
    )
    .unwrap();
    // The reference data does not include whole-bucket figures or pending-day counts.
    // Their wire values are checked separately in the synthetic bucket tests.
    for chart in actual["paths"].as_object_mut().unwrap().values_mut() {
        for bar in chart["bars"].as_array_mut().unwrap() {
            let bar = bar.as_object_mut().unwrap();
            bar.remove("whole");
            bar.remove("pending_days");
        }
    }
    for metric in ["deduced", "list", "paid", "saved", "tokens", "calls"] {
        assert_eq!(
            actual["changes"][metric], expected["changes"][metric],
            "{metric} changes"
        );
        assert_eq!(
            actual["paths"][metric], expected["paths"][metric],
            "{metric} chart"
        );
    }
}
