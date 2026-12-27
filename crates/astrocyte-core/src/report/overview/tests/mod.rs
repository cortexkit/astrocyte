mod calculation;
mod changes;
mod paths;
mod peer;
mod projection;
mod reference;
mod selection;

use std::collections::BTreeMap;

use serde_json::Value;

use super::super::valuation::{fees::Deduced, surface::ListValue};
use super::super::{
    Availability, IngestFreshness, RateStaleness, SpendReport, SpendRow, SpendTotal,
    UndatedCoverage,
};
use super::comparisons;

const NANO: i64 = 1_000_000_000;

fn row(project: Option<&str>, (bucket_start_ms, bucket_end_ms): (i64, i64)) -> SpendRow {
    let mut row = SpendRow {
        valuation: Default::default(),
        quantities: Default::default(),
        usage: Default::default(),
        bucket_start_ms,
        bucket_end_ms,
        grouping: BTreeMap::from([("project".into(), project.map(str::to_owned))]),
        currency: Some("USD".into()),
        total_nanos: 0,
        metered_nanos: 0,
        paid_extras: None,
        events_total: 1,
        events_priced: 1,
        events_unpriced: 0,
        cost_sample_n: 0,
        zero_measurement_events: 0,
        measurements_total: 0,
        unpriced_events_by_reason: BTreeMap::new(),
        unpriced_measurements_by_reason: BTreeMap::new(),
    };
    value(&mut row, 0, Some(0));
    row
}

fn value(row: &mut SpendRow, list: i64, deduced: Option<i64>) {
    row.valuation.list_value = ListValue {
        currency: "USD",
        nanos: list,
        ..Default::default()
    };
    row.valuation.deduced = deduced.map(|nanos| Deduced {
        currency: "USD",
        nanos,
        pending_days: 0,
        by_rule_share: None,
    });
}

fn total(currency: Option<&str>, total_nanos: i64) -> SpendTotal {
    SpendTotal {
        valuation: Default::default(),
        usage: Default::default(),
        currency: currency.map(str::to_owned),
        total_nanos,
        metered_nanos: 0,
        paid_extras: None,
        allowance_credit: None,
        events_total: 0,
        events_priced: 0,
        events_unpriced: 0,
        cost_sample_n: 0,
        zero_measurement_events: 0,
    }
}

fn report(rows: Vec<SpendRow>) -> SpendReport {
    SpendReport {
        totals: Vec::new(),
        rows,
        first_recorded_ms: None,
        undated: UndatedCoverage {
            events_undated: 0,
            events_report_total: 0,
            reasons: BTreeMap::new(),
        },
        ingest_freshness: IngestFreshness {
            status: Availability::Unavailable,
            reason: None,
            producers: Vec::new(),
        },
        rate_staleness: RateStaleness {
            as_of_ms: 0,
            measurements_total: 0,
            priced_measurements: 0,
            oldest_resolved_at_ms: None,
            age_ms: None,
        },
        hierarchy_resolution: None,
        attribution_coverage: None,
    }
}

fn project(current: &SpendReport, previous: &SpendReport) -> Value {
    serde_json::to_value(comparisons(current, previous, "project", i64::MAX, i64::MAX).unwrap())
        .unwrap()
}
