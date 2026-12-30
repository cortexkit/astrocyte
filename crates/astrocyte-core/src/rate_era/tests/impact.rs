use super::*;
use crate::test_support::priced_era;
use serde_json::json;

const HOUR: i64 = 3_600_000;

fn refresh(conn: &Connection, before: Value, after: Value) -> Vec<i64> {
    publish(conn, &synthetic("p", "m", before), 1).unwrap();
    conn.execute("DELETE FROM rate_dirty_hour", []).unwrap();
    assert!(publish(conn, &synthetic("p", "m", after), 2).unwrap());
    conn.prepare("SELECT hour_number FROM rate_dirty_hour ORDER BY 1")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn corrections_mark_intersecting_hours_including_aliases_but_not_the_exclusive_end() {
    let conn = conn();
    let mut alias = synthetic("q", "other", json!({}));
    alias.reference = Some(CatalogModel {
        provider_id: "p".into(),
        model_id: "m".into(),
    });
    publish(&conn, &alias, 1).unwrap();
    for hour in -3..=4 {
        if hour == 1 {
            summary_cell(&conn, "q", "other", hour);
        } else {
            summary_cell(&conn, "p", "m", hour);
        }
    }
    let before = json!({"rate.input": [priced_era(-3*HOUR, None, 100)]});
    let after = json!({"rate.input": [
        priced_era(-3*HOUR, Some(-1), 100),
        priced_era(-1, Some(2*HOUR), 110),
        priced_era(2*HOUR, None, 100)
    ]});
    assert_eq!(refresh(&conn, before.clone(), after.clone()), [-1, 0, 1]);
    assert_eq!(refresh(&conn, after, before), [-1, 0, 1]);
}

#[test]
fn disjoint_price_corrections_queue_changed_hours_but_not_the_gap() {
    for key in ["rate.input", "rate.cache_write.ttl.5m"] {
        let conn = conn();
        for hour in 0..=7 {
            summary_cell(&conn, "p", "m", hour);
        }
        let mut before = json!({"rate.input": [priced_era(0, None, 100)]});
        before[key] = json!([priced_era(0, None, 100)]);
        let mut after = before.clone();
        after[key] = json!([
            priced_era(0, Some(HOUR - 1), 100),
            priced_era(HOUR - 1, Some(HOUR + 1), 110),
            priced_era(HOUR + 1, Some(5 * HOUR), 100),
            priced_era(5 * HOUR, Some(7 * HOUR), 120),
            priced_era(7 * HOUR, None, 100),
        ]);
        assert_eq!(refresh(&conn, before, after), [0, 1, 5, 6], "{key}");
    }
}

#[test]
fn price_corrections_that_meet_in_one_hour_queue_the_hours_of_both() {
    let conn = conn();
    for hour in 0..=6 {
        summary_cell(&conn, "p", "m", hour);
    }
    let before = json!({"rate.input": [priced_era(0, None, 100)]});
    let after = json!({"rate.input": [
        priced_era(0, Some(HOUR), 100),
        priced_era(HOUR, Some(2 * HOUR + 1), 110),
        priced_era(2 * HOUR + 1, Some(5 * HOUR), 120),
        priced_era(5 * HOUR, None, 100),
    ]});
    assert_eq!(refresh(&conn, before, after), [1, 2, 3, 4]);
}

#[test]
fn the_same_dated_answer_split_into_two_intervals_queues_nothing() {
    let conn = conn();
    summary_cell(&conn, "p", "m", 0);
    let before = json!({"rate.input": [priced_era(0, None, 100)]});
    let after = json!({"rate.input": [priced_era(0, Some(7), 100), priced_era(7, None, 100)]});
    assert!(refresh(&conn, before, after).is_empty());
}

#[test]
fn a_price_correction_does_not_dirty_hours_that_precede_its_price() {
    let conn = conn();
    for hour in [0, 27, 28, 99, 100] {
        summary_cell(&conn, "p", "m", hour);
    }
    let history = |rate| {
        json!({"rate.input": [
            {"from_ms":0,"until_ms":100*HOUR,"state":"absent"},
            priced_era(100*HOUR, None, rate)
        ]})
    };
    assert_eq!(refresh(&conn, history(100), history(120)), [100]);
}

#[test]
fn a_new_tier_mode_or_bad_price_cannot_be_ignored_for_plain_tokens() {
    let conn = conn();
    summary_cell(&conn, "p", "m", 1);
    conn.execute(
        "UPDATE summary_hour SET built_revision=revision,format_version=?1",
        [crate::report::hourly::FORMAT],
    )
    .unwrap();
    conn.execute("DELETE FROM summary_dirty_hour", []).unwrap();
    let before = json!({"rate.input": [priced_era(0, None, 100)]});
    for (key, price) in [
        (
            "rate.cache_write.ttl.5m.above_context.100",
            priced_era(0, None, 1),
        ),
        ("rate.cache_write.ttl.5m.mode.fast", priced_era(0, None, 1)),
        (
            "rate.cache_write.ttl.5m",
            json!({"from_ms":0,"until_ms":null,"state":"value","value":{}}),
        ),
    ] {
        let mut after = before.clone();
        after[key] = json!([price]);
        assert_eq!(refresh(&conn, before.clone(), after.clone()), [1], "{key}");
        assert_eq!(refresh(&conn, after, before.clone()), [1], "{key}");
    }
}

#[test]
fn mixed_updates_use_the_right_span_and_only_trust_current_summaries() {
    let conn = conn();
    for hour in 0..=7 {
        summary_cell(&conn, "p", "m", hour);
    }
    conn.execute(
        "UPDATE summary_hour SET built_revision=revision,format_version=?1",
        [crate::report::hourly::FORMAT],
    )
    .unwrap();
    conn.execute_batch(
        "DELETE FROM summary_dirty_hour;
         UPDATE summary_hour SET built_revision=NULL WHERE hour_number=1;
         UPDATE summary_hour SET format_version=NULL WHERE hour_number=2;
         INSERT INTO summary_dirty_hour(kind,hour_number) VALUES(0,3);
         UPDATE summary_hour SET built_revision=NULL WHERE hour_number=5;",
    )
    .unwrap();
    let before = json!({"rate.input": [priced_era(0, None, 100)]});
    let after = json!({
        "rate.input": [priced_era(0, Some(7*HOUR), 100), priced_era(7*HOUR, None, 120)],
        "rate.cache_write.ttl.5m": [priced_era(0, Some(5*HOUR), 20)]
    });
    assert_eq!(refresh(&conn, before, after), [1, 2, 3, 7]);
}

#[test]
fn a_new_conditional_threshold_can_redirect_a_plain_write_at_an_existing_input_tier() {
    let conn = conn();
    summary_cell(&conn, "p", "m", 1);
    conn.execute(
        "UPDATE summary_hour SET built_revision=revision,format_version=?1",
        [crate::report::hourly::FORMAT],
    )
    .unwrap();
    conn.execute("DELETE FROM summary_dirty_hour", []).unwrap();
    let before = json!({
        "rate.input.above_context.100": [priced_era(0, None, 10)],
        "rate.cache_write.mode.fast": [priced_era(0, None, 10)]
    });
    let mut after = before.clone();
    after["rate.cache_write.mode.fast.ttl.1h.above_context.100"] = json!([priced_era(0, None, 20)]);
    assert_eq!(refresh(&conn, before, after), [1]);
}
