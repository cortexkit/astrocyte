use std::collections::BTreeMap;

use chrono_tz::Asia::Kolkata;
use serde_json::{from_value, json, to_value, Value};

use crate::money::NUMERATOR_SCALE;
use crate::report::{
    fleet::{ExactListValue, FeeSpan, PartFees, ReportPart, ShareRow, ShareTotal},
    overview::{
        check_peer, merge, project, project_fleet, read_local, OverviewPart, Selection,
        SelectionRequest, Slot, SlotReport,
    },
    spend_report_in_zone,
    valuation::fees::{DayWeights, Weights},
};
use crate::usage_origin::Origin;

use super::{
    calculation::{fixture, refresh, selection, NOW},
    report, row, total,
};

fn keep(value: &mut Value, fields: &[&str]) {
    value
        .as_object_mut()
        .unwrap()
        .retain(|key, _| fields.contains(&key.as_str()));
}

fn displayed(mut entry: Value, extra: &[&str]) -> Value {
    let mut fields = vec![
        "currency",
        "total_nanos",
        "events_total",
        "events_unpriced",
        "tokens",
        "unknown_quantities",
        "list_value",
        "deduced",
    ];
    fields.extend_from_slice(extra);
    keep(&mut entry, &fields);
    keep(
        &mut entry["tokens"],
        &["input", "cache_read", "cache_write", "output", "reasoning"],
    );
    keep(
        &mut entry["list_value"],
        &[
            "nanos",
            "not_yet_valued_hours",
            "base_rate_tier_untested_tokens",
            "unvalued",
        ],
    );
    keep(&mut entry["list_value"]["unvalued"], &["measurements"]);
    if let Some(deduced) = entry.get_mut("deduced") {
        keep(deduced, &["nanos", "pending_days"]);
    }
    entry
}

fn displayed_rows(report: &Value, extra: &[&str]) -> Value {
    Value::Array(
        report["rows"]
            .as_array()
            .unwrap()
            .iter()
            .cloned()
            .map(|row| displayed(row, extra))
            .collect(),
    )
}

fn displayed_totals(report: &Value) -> Value {
    Value::Array(
        report["totals"]
            .as_array()
            .unwrap()
            .iter()
            .cloned()
            .map(|total| {
                displayed(
                    total,
                    &[
                        "deduced_unspread_nanos",
                        "deduced_non_usd_plans",
                        "deduced_conflict_plans",
                    ],
                )
            })
            .collect(),
    )
}

#[test]
fn overview_projection_agrees_with_ordinary_reports_for_every_display_field() {
    let mut conn = fixture();
    refresh(&mut conn);
    let snapshot = conn.transaction().unwrap();
    for (origin, filters) in [
        (Origin::CortexKit, json!({"alfonso":["agent",null]})),
        (Origin::Unmanaged, json!({})),
    ] {
        let selection = selection(origin, "day", false, filters);
        let reports = read_local(&snapshot, &selection, NOW, Kolkata).unwrap();
        let projected = to_value(project(&selection, &reports).unwrap()).unwrap();
        assert_eq!(
            projected
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            [
                "changes",
                "compare",
                "current",
                "first_recorded_ms",
                "lists"
            ]
        );
        assert_eq!(
            projected["first_recorded_ms"],
            json!(reports[0].report.first_recorded_ms.unwrap())
        );
        for selected in selection.reports() {
            let ordinary = to_value(
                spend_report_in_zone(&snapshot, selected.request(), NOW, Kolkata).unwrap(),
            )
            .unwrap();
            match selected.slot() {
                Slot::Current => {
                    let current = &projected["current"];
                    assert_eq!(
                        current["rows"],
                        displayed_rows(&ordinary, &["bucket_start_ms", "bucket_end_ms", "alfonso"])
                    );
                    assert_eq!(current["totals"], displayed_totals(&ordinary));
                    assert_eq!(
                        current.get("attribution_coverage"),
                        ordinary.get("attribution_coverage")
                    );
                    assert_eq!(current.as_object().unwrap().len(), 3);
                }
                Slot::Compare => {
                    let compare = &projected["compare"];
                    assert_eq!(
                        compare["rows"],
                        displayed_rows(&ordinary, &["bucket_start_ms", "bucket_end_ms"])
                    );
                    assert_eq!(compare["totals"], displayed_totals(&ordinary));
                    assert_eq!(compare.as_object().unwrap().len(), 2);
                }
                Slot::List(dimension) => {
                    let name = dimension.as_str();
                    let list = &projected["lists"][name];
                    assert!(!list["rows"].as_array().unwrap().is_empty());
                    assert_eq!(list["rows"], displayed_rows(&ordinary, &[name]));
                    assert_eq!(
                        list.get("attribution_coverage"),
                        ordinary.get("attribution_coverage")
                    );
                    assert_eq!(
                        list.as_object().unwrap().len(),
                        1 + usize::from(ordinary.get("attribution_coverage").is_some())
                    );
                }
                Slot::Previous => {}
            }
        }
    }
}

const DAY: i64 = 86_400_000;

fn path_selection() -> Selection {
    from_value::<SelectionRequest>(json!({
        "current": {"from_ms":1,"to_ms":DAY,"compare_to_ms":DAY},
        "previous": {"from_ms":-DAY,"to_ms":0,"compare_to_ms":0},
        "grain":"day","timezone":"UTC","split":"project","lists":[]
    }))
    .unwrap()
    .validate()
    .unwrap()
}

fn path_share(selection: &Selection, prefix: &str, first_ms: Option<i64>) -> OverviewPart {
    let reports = selection
        .reports()
        .iter()
        .map(|selected| {
            let edges = selected.normalized_range();
            let mut rows = Vec::new();
            let mut totals = Vec::new();
            if selected.slot() == Slot::Current {
                // Each row is 0.35 nanos in list value. Summing the rounded
                // totals from both computers gives 4 nanos instead of 5.
                let per_path = NUMERATOR_SCALE * 35 / 100;
                let mut candidates = (0..6)
                    .map(|i| (format!("/{prefix}-{i}"), 10))
                    .collect::<Vec<_>>();
                candidates.push(("/both".into(), 9));
                for (key, paid_nanos) in candidates {
                    let mut row = row(Some(&key), edges);
                    row.total_nanos = paid_nanos;
                    rows.push(ShareRow::new(
                        &row,
                        ExactListValue {
                            numerator: per_path,
                            ..Default::default()
                        },
                        &Weights::default(),
                        true,
                    ));
                }
                totals.push(ShareTotal::new(
                    &total(Some("USD"), 69),
                    ExactListValue {
                        numerator: per_path * 7,
                        ..Default::default()
                    },
                ));
            }
            let mut disclosures = report(Vec::new());
            disclosures.first_recorded_ms = first_ms;
            let fees = PartFees::new(
                Some(FeeSpan {
                    start_ms: edges.0,
                    end_ms: edges.1,
                }),
                std::iter::empty(),
                &DayWeights::default(),
                None,
            );
            SlotReport {
                slot: selected.slot(),
                report: ReportPart::new(disclosures, rows, totals, fees),
            }
        })
        .collect();
    OverviewPart {
        selection: selection.request().clone(),
        now_ms: NOW,
        reports,
    }
}

#[test]
fn overview_fleet_path_winners_are_ranked_after_every_computer_has_merged() {
    let selection = path_selection();
    let make = |id, first_ms| {
        let reply = path_share(&selection, id, first_ms);
        check_peer(&selection, NOW, id, &reply).unwrap();
        reply.reports
    };
    for id in ["local", "peer"] {
        let reports = merge(
            &selection,
            NOW,
            id,
            BTreeMap::from([(id.into(), make(id, None))]),
        )
        .unwrap();
        let projected = to_value(project_fleet(&selection, &reports).unwrap()).unwrap();
        let keys = projected["paths"]["paid"]["keys"].as_array().unwrap();
        assert_eq!(keys.len(), 7);
        assert!(!keys.contains(&json!("/both")));
        assert!(projected.get("first_recorded_ms").is_none());
    }
    let reports = merge(
        &selection,
        NOW,
        "local",
        BTreeMap::from([
            ("local".into(), make("local", Some(10))),
            ("peer".into(), make("peer", Some(5))),
        ]),
    )
    .unwrap();
    let projected = to_value(project_fleet(&selection, &reports).unwrap()).unwrap();
    let chart = &projected["paths"]["paid"];
    assert_eq!(chart["keys"][0], "/both");
    assert_eq!(
        chart["bars"][0]["cells"][0],
        json!({"amount":18,"bound":false,"has_calls":true})
    );
    assert_eq!(chart["bars"][0]["whole"]["amount"], 138);
    assert_eq!(
        projected["changes"]["paid"]["rows"][0],
        json!({"key":"/both","current":18,"previous":0})
    );
    assert_eq!(projected["current"]["totals"][0]["total_nanos"], 138);
    assert_eq!(projected["current"]["totals"][0]["list_value"]["nanos"], 5);
    assert_eq!(projected["paths"]["list"]["bars"][0]["whole"]["amount"], 1);
    assert!(projected["current"].get("rows").is_none());
    assert!(projected["current"].get("attribution_coverage").is_none());
    assert_eq!(projected["first_recorded_ms"], 5);
    assert_eq!(projected["lists"], json!({}));
    assert!(projected.get("compare").is_none());
}
