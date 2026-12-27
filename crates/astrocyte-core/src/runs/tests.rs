use super::*;
use crate::{ingest, test_support::conn};
use serde_json::{json, Value};

/// The one detail item of a call with these measurements.
fn only_item(measurements: &Value) -> DetailItem {
    let mut conn = conn();
    let request = serde_json::from_value(json!({
        "producer":"opencode","producer_ref":"call","session":"session",
        "provider":"provider","model":"model","occurred_at_ms":1,
        "charge_basis":"metered_api","measurements":measurements,
    }))
    .unwrap();
    ingest::record_event(&mut conn, &request, 1).unwrap();
    let key = conn
        .query_row("SELECT event_key FROM usage_event", [], |row| row.get(0))
        .unwrap();
    let mut items = detail_items(&conn, &[key]).unwrap();
    assert_eq!(items.len(), 1);
    items.remove(0)
}

#[test]
fn runs_observed_only_readings_are_unpriced_not_pending_or_free() {
    let item = only_item(&json!([
        {"role":"duration","unit":"second","kind":"observed","source":"fixture","quantity_units":0,"quantity_exponent":0},
        {"role":"credits","unit":"credit","kind":"observed","source":"fixture","quantity_units":12,"quantity_exponent":0}
    ]));
    assert_eq!(item.measurements.len(), 2);
    for m in &item.measurements {
        assert_eq!(m.state, "unpriced");
        assert_eq!(m.reason.as_deref(), Some("observed_only"));
        assert_eq!(m.amount_nanos, None);
    }
}

#[test]
fn runs_detail_keeps_decimal_quantities_exact() {
    let quantity = |role: &str, units: i64, exponent: i32| {
        json!({"role":role,"unit":"token","kind":"billed","source":"fixture",
            "quantity_units":units,"quantity_exponent":exponent})
    };
    let item = only_item(&json!([
        quantity("input", 100, -1),
        quantity("output", 1, -1),
        quantity("reasoning", 2, 0),
    ]));
    let quantities: Vec<_> = item
        .measurements
        .iter()
        .map(|m| (m.role.as_str(), m.quantity.clone().unwrap()))
        .collect();
    let exact = |units, exponent| Quantity { units, exponent };
    assert_eq!(
        quantities,
        [
            ("input", exact(100, -1)),
            ("output", exact(1, -1)),
            ("reasoning", exact(2, 0)),
        ]
    );
}

fn plan(c: &Connection, sql: &str) -> String {
    let mut statement = c.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    for parameter in 1..=statement.parameter_count() {
        statement
            .raw_bind_parameter(parameter, rusqlite::types::Null)
            .unwrap();
    }
    let mut rows = statement.raw_query();
    let mut text = String::new();
    while let Some(row) = rows.next().unwrap() {
        text.push_str(&row.get::<_, String>(3).unwrap());
        text.push('\n');
    }
    text
}
#[test]
fn runs_query_plans_seek_the_selected_events_and_their_measurements() {
    let p = plan(&conn(), &detail_sql());
    assert!(p.contains("INTEGER PRIMARY KEY"), "{p}");
    assert!(p.contains("SEARCH usage_event"), "{p}");
    assert!(p.contains("SEARCH credit USING PRIMARY KEY"), "{p}");
    assert!(!p.contains("SCAN usage_event"), "{p}");
    assert!(!p.contains("SCAN m"), "{p}");
}
