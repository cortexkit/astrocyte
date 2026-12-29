use std::collections::BTreeMap;

use chrono_tz::Asia::Kolkata;
use rusqlite::Connection;
use serde_json::{from_value, json, to_value, Value};

use crate::report::{
    allowances::Billing,
    overview::{check_peer, merge, read_billed_parts, OverviewPart, Selection},
    ReportError,
};
use crate::usage_origin::Origin;

use super::calculation::{fixture, refresh, selection, NOW};

fn wire(selection: &Selection) -> Value {
    wire_in(&fixture(), selection)
}

fn wire_in(conn: &Connection, selection: &Selection) -> Value {
    to_value(OverviewPart {
        reports: read_billed_parts(conn, selection, NOW, &Billing::in_zone(Kolkata)).unwrap(),
        now_ms: NOW,
        selection: selection.request().clone(),
    })
    .unwrap()
}

fn verify(selection: &Selection, reply: Value) -> Result<(), ReportError> {
    check_peer(selection, NOW, "peer", &from_value(reply).unwrap())
}

fn refused(selection: &Selection, reply: Value, message: &'static str) {
    let result = verify(selection, reply);
    assert!(
        matches!(result, Err(ReportError::Integrity(reason)) if reason == message),
        "{result:?}"
    );
}

#[test]
fn overview_peer_requires_the_echo_and_exact_slot_order() {
    let selection = selection(Origin::CortexKit, "day", false, json!({}));
    let valid = wire(&selection);
    verify(&selection, valid.clone()).unwrap();
    for (pointer, value) in [
        (
            "/selection/lists",
            json!(["workload", "model", "provider", "project_id"]),
        ),
        ("/selection/where/origin", json!(["unmanaged"])),
        ("/now_ms", json!(NOW + 1)),
    ] {
        let mut reply = valid.clone();
        *reply.pointer_mut(pointer).unwrap() = value;
        refused(
            &selection,
            reply,
            "overview peer echoed a different selection or clock",
        );
    }
    for change in 0..4 {
        let mut reply = valid.clone();
        let slots = reply["reports"].as_array_mut().unwrap();
        match change {
            0 => {
                slots.remove(2);
            }
            1 => slots.push(slots[2].clone()),
            2 => slots[2] = slots[0].clone(),
            _ => slots.swap(0, 1),
        }
        refused(
            &selection,
            reply,
            "overview report slots differ from the selection",
        );
    }
}

#[test]
fn overview_peer_checks_widened_spans_hour_and_day_buckets_and_exact_keys() {
    let selection = selection(Origin::CortexKit, "hour", false, json!({}));
    let valid = wire(&selection);
    let current = &valid["reports"][0]["report"];
    assert!(current["rows"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row.get("alfonso") == Some(&Value::Null)));
    verify(&selection, valid.clone()).unwrap();

    let mut reply = valid.clone();
    let widened_start = current["fee_span"]["start_ms"].as_i64().unwrap();
    reply["reports"][0]["report"]["fee_span"]["start_ms"] = json!(widened_start + 1);
    refused(
        &selection,
        reply,
        "overview fee span differs from its request",
    );

    for slot in [0, 3] {
        // The hour split and a day-bucketed range list.
        for field in ["bucket_start_ms", "bucket_end_ms"] {
            let mut reply = valid.clone();
            let edge = &mut reply["reports"][slot]["report"]["rows"][0][field];
            *edge = json!(edge.as_i64().unwrap() + 1);
            refused(
                &selection,
                reply,
                "overview row is outside its report buckets",
            );
        }
    }

    let mut reply = valid.clone();
    reply["reports"][0]["report"]["rows"][0]
        .as_object_mut()
        .unwrap()
        .remove("alfonso")
        .unwrap();
    refused(
        &selection,
        reply,
        "overview row has unexpected grouping keys",
    );

    let mut reply = valid.clone();
    reply["reports"][2]["report"]["rows"][0]["model"] = Value::Null;
    refused(
        &selection,
        reply,
        "overview row has unexpected grouping keys",
    );
}

#[test]
fn overview_peer_rejects_duplicate_rows_and_currency_totals_within_a_slot() {
    let selection = selection(Origin::CortexKit, "day", false, json!({}));
    let valid = wire(&selection);
    let model_list = &valid["reports"][3]["report"];
    let rows = model_list["rows"].as_array().unwrap();
    assert!(rows.iter().any(|row| rows.iter().any(|other| {
        row["model"] == other["model"]
            && row["currency"] == other["currency"]
            && row["bucket_start_ms"] != other["bucket_start_ms"]
    })));
    let totals = model_list["totals"].as_array().unwrap();
    assert!(totals.iter().any(|total| total["currency"] == "EUR"));
    assert!(totals.iter().any(|total| total["currency"] == "USD"));
    verify(&selection, valid.clone()).unwrap();

    for (field, message) in [
        ("rows", "overview slot repeats a row"),
        ("totals", "overview slot repeats a currency total"),
    ] {
        let mut reply = valid.clone();
        let entries = reply["reports"][3]["report"][field].as_array_mut().unwrap();
        let null_currency = entries
            .iter()
            .find(|entry| entry["currency"].is_null())
            .unwrap();
        entries.push(null_currency.clone());
        refused(&selection, reply, message);
    }
}

#[test]
fn overview_peer_requires_consistent_dates_and_classifier_coverage() {
    let ordinary = selection(Origin::CortexKit, "day", true, json!({}));
    let valid = wire(&ordinary);
    let mut reply = valid.clone();
    let date = reply["reports"][0]["report"]["first_recorded_ms"]
        .as_i64()
        .unwrap();
    reply["reports"][1]["report"]["first_recorded_ms"] = json!(date + 1);
    refused(
        &ordinary,
        reply,
        "overview peer slots disagree on the earliest date",
    );
    let mut reply = valid.clone();
    for entry in reply["reports"].as_array_mut().unwrap() {
        entry["report"]
            .as_object_mut()
            .unwrap()
            .remove("first_recorded_ms")
            .unwrap();
    }
    verify(&ordinary, reply).unwrap();

    let zeros = json!({"attributed_calls":0,"unattributed_calls":0});
    let mut reply = valid;
    assert!(reply["reports"][2]["report"]
        .get("attribution_coverage")
        .is_none());
    reply["reports"][2]["report"]["attribution_coverage"] = zeros.clone();
    refused(
        &ordinary,
        reply,
        "overview peer slot has unexpected attribution coverage",
    );

    let filtered = selection(Origin::CortexKit, "day", true, json!({"alfonso":["agent"]}));
    let mut reply = wire(&filtered);
    let compare = &mut reply["reports"][2]["report"];
    assert!(compare.get("attribution_coverage").is_some());
    compare["attribution_coverage"] = zeros;
    verify(&filtered, reply.clone()).unwrap();
    reply["reports"][2]["report"]
        .as_object_mut()
        .unwrap()
        .remove("attribution_coverage");
    refused(
        &filtered,
        reply,
        "overview peer slot has unexpected attribution coverage",
    );
}

#[test]
fn overview_peer_checks_records_fee_terms_weights_and_rendering() {
    let selection = selection(Origin::CortexKit, "day", false, json!({}));
    let mut conn = fixture();
    refresh(&mut conn);
    let valid = wire_in(&conn, &selection);
    verify(&selection, valid.clone()).unwrap();
    let slot = &valid["reports"][0]["report"];
    let weight_row = slot["rows"]
        .as_array()
        .unwrap()
        .iter()
        .position(|row| !row["weights"].as_array().unwrap().is_empty())
        .unwrap();
    let checks = [
        (
            "/records/0/identity".into(),
            json!("not-the-record-in-the-key"),
            Some("fleet report plan key disagrees with its record"),
        ),
        (
            "/records/0/period".into(),
            json!("fortnight"),
            Some("invalid subscription period"),
        ),
        ("/weights/0/numerator".into(), json!("-1"), None),
        (
            format!("/rows/{weight_row}/weights/0/numerator"),
            json!("-1"),
            None,
        ),
        (
            "/rows/0/list_value/numerator".into(),
            json!(i128::MAX.to_string()),
            None,
        ),
        (
            "/totals/0/list_value/numerator".into(),
            json!(i128::MAX.to_string()),
            None,
        ),
    ];
    for (pointer, value, reason) in checks {
        let mut reply = valid.clone();
        *reply["reports"][0]["report"]
            .pointer_mut(&pointer)
            .unwrap_or_else(|| panic!("missing fixture field {pointer}")) = value;
        if let Some(message) = reason {
            refused(&selection, reply, message);
        } else {
            let result = verify(&selection, reply);
            assert!(
                matches!(result, Err(ReportError::Arithmetic)),
                "{pointer}: {result:?}"
            );
        }
    }
}

#[test]
fn overview_peer_valid_parts_can_still_overflow_only_when_combined() {
    let selection = selection(Origin::CortexKit, "day", false, json!({}));
    let mut wire = wire(&selection);
    wire["reports"][0]["report"]["rows"][0]["events_total"] = json!(u64::MAX);
    let make = |id| {
        let reply: OverviewPart = from_value(wire.clone()).unwrap();
        check_peer(&selection, NOW, id, &reply).unwrap();
        reply.reports
    };
    let result = merge(
        &selection,
        NOW,
        "local",
        BTreeMap::from([
            ("local".into(), make("local")),
            ("peer".into(), make("peer")),
        ]),
    );
    assert!(matches!(result, Err(ReportError::Arithmetic)));
}
