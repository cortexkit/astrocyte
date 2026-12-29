//! List values of calls to providers that charge more in certain hours.

use super::*;
use crate::test_support::{publish_windows, window_history, SEPTEMBER_1_MS};
use crate::valuation::UnvaluedReason;
use fusiform_protocol::HistoryResponse;

const MINUTE_MS: i64 = 60_000;
const FLASH: (&str, &str) = ("deepseek", "deepseek-flash");
const OLLAMA: (&str, &str) = ("ollama-cloud", "deepseek-v4.1-flash");
/// A million input tokens of either model, outside and inside the window.
const BASE: i64 = 150_000_000;
const PEAK: i64 = 300_000_000;

/// `minute` of the UTC day on September `day`, 2026.
fn september(day: i64, minute: i64) -> i64 {
    SEPTEMBER_1_MS + (day - 1) * fees::DAY_MS + minute * MINUTE_MS
}

/// Records a call with a million tokens of each role.
fn call(conn: &mut Connection, (provider, model): (&str, &str), at: i64, roles: &[&str]) {
    let measurements: Vec<_> = roles
        .iter()
        .map(|role| {
            json!({"role":role,"unit":"token","kind":"billed","source":"fixture",
            "quantity_units":1_000_000,"quantity_exponent":0})
        })
        .collect();
    let request = serde_json::from_value(json!({
        "producer":"opencode","producer_ref":format!("{provider}-{at}"),"provider":provider,
        "model":model,"occurred_at_ms":at,"charge_basis":"metered_api","measurements":measurements,
    }))
    .unwrap();
    ingest::record_event(conn, &request, 1).unwrap();
}

/// The list value of the days that hold `from..=to`, first from the calls and
/// then from the built hours, which must agree.
fn list_value_for(
    conn: &mut Connection,
    from: i64,
    to: i64,
    origin: &str,
) -> super::super::surface::ListValue {
    let request = ReportRequest {
        from_ms: Some(from - from.rem_euclid(fees::DAY_MS)),
        to_ms: Some(to - to.rem_euclid(fees::DAY_MS) + fees::DAY_MS),
        grain: "range".into(),
        timezone: "UTC".into(),
        filters: BTreeMap::from([("origin".into(), vec![Some(origin.into())])]),
        ..ReportRequest::default()
    };
    let read = |conn: &Connection| {
        let now = request.to_ms.unwrap() + fees::DAY_MS;
        let mut report = spend_report(conn, &request, now).unwrap();
        assert_eq!(report.rows.len(), 1);
        report.rows.remove(0).valuation.list_value
    };
    let from_calls = read(conn);
    summaries(conn);
    drain(conn);
    let built = read(conn);
    assert_eq!(built.not_yet_valued_hours, 0);
    assert_eq!(
        (from_calls.nanos, &from_calls.unvalued),
        (built.nanos, &built.unvalued)
    );
    built
}

fn list_value(conn: &mut Connection, from: i64, to: i64) -> super::super::surface::ListValue {
    list_value_for(conn, from, to, "unmanaged")
}

fn value_at(history: HistoryResponse, at: i64) -> i64 {
    let mut conn = conn();
    let model = (history.provider_id.clone(), history.model_id.clone());
    publish_windows(&conn, history);
    call(&mut conn, (&model.0, &model.1), at, &["input"]);
    let value = list_value(&mut conn, at, at);
    assert_eq!(value.unvalued.measurements, 0);
    value.nanos
}

/// The window ends at 03:30, in the middle of a UTC hour.
#[test]
fn the_time_of_a_call_and_not_its_hour_decides_its_price_window() {
    let history = || {
        let mut history = window_history(FLASH.0, FLASH.1);
        history.time_windows[0].spans[0].end_minute = 210;
        history
    };
    let end = september(1, 210);
    assert_eq!(value_at(history(), end - 1), PEAK);
    assert_eq!(value_at(history(), end), BASE);

    let mut conn = conn();
    publish_windows(&conn, history());
    call(&mut conn, FLASH, end - 1, &["input"]);
    call(&mut conn, FLASH, end, &["input"]);
    assert_eq!(list_value(&mut conn, end, end).nanos, PEAK + BASE);
    let cells = stored_cells(&conn, end / HOUR_MS);
    assert_eq!(cells.len(), 1, "the hour needs no second cell");
}

/// The Mid-Autumn Festival takes 25 September 2026 out of the peak hours.
#[test]
fn a_holiday_and_a_day_before_the_first_window_have_the_base_value() {
    let two = 2 * 60;
    for (day, expected) in [(18, PEAK), (25, BASE)] {
        let history = window_history(FLASH.0, FLASH.1);
        assert_eq!(value_at(history, september(day, two)), expected, "{day}");
    }
    // DeepSeek's first definition began at 16:00 UTC on 16 August 2026.
    let first = 1_786_896_000_000;
    for (at, expected) in [(first - 14 * HOUR_MS, BASE), (first + 10 * HOUR_MS, PEAK)] {
        assert_eq!(value_at(window_history(FLASH.0, FLASH.1), at), expected);
    }
}

/// As in the ledger, the base rate doesn't stand in for a window rate that is
/// missing.
#[test]
fn a_role_without_a_window_rate_has_no_value_inside_the_window() {
    let mut conn = conn();
    let mut history = window_history(FLASH.0, FLASH.1);
    let served = history.served_by_key.as_mut().unwrap();
    served.remove("rate.output.window.peak").unwrap();
    publish_windows(&conn, history);
    let at = september(1, 2 * 60);
    call(&mut conn, FLASH, at, &["input", "output"]);
    let value = list_value(&mut conn, at, at);
    assert_eq!(value.nanos, PEAK);
    assert_eq!(
        value.unvalued.by_reason,
        BTreeMap::from([(UnvaluedReason::NoRate, 1)])
    );
}

/// Media tokens with selectors take another path to their rate.
#[test]
fn media_tokens_follow_the_price_window_too() {
    for (minute, expected) in [(2 * 60, 8), (5 * 60, 4)] {
        let mut conn = conn();
        let at = september(1, minute);
        let rate = |units| {
            json!([{"from_ms":0,"until_ms":null,"state":"value","value":{
            "state":"priced","units":units,"exponent":9,"currency":"USD",
            "unit_provenance":{"kind":"stated"}}}])
        };
        let mut history = window_history(FLASH.0, FLASH.1);
        history.provider_id = "provider".into();
        history.model_id = "media".into();
        history.served_by_key = serde_json::from_value(json!({
            "rate.output_image.quality.high": rate(2_000_000),
            "rate.output_image.quality.high.window.peak": rate(4_000_000),
        }))
        .unwrap();
        for window in &mut history.time_windows {
            window.provider = "provider".into();
        }
        publish_windows(&conn, history);
        let tokens = [("output_image", "2")];
        record_media_token_usage(&mut conn, at, json!({"quality":"high"}), &tokens);
        assert_eq!(
            list_value_for(&mut conn, at, at, "cortexkit").nanos,
            expected,
            "{minute}"
        );
    }
}

/// What the previous version cached and valued: the window rates without their
/// definitions, and every call at the base rate. The update values the hours of
/// that provider again, once, when its rates were read again, and no other hour.
#[test]
fn old_hours_of_a_provider_with_windows_are_valued_again_after_the_update() {
    let mut conn = Connection::open_in_memory().unwrap();
    crate::store::initialize_connection(&conn).unwrap();
    let (previous, migration) = crate::store::migration_parts(110);
    for step in previous {
        conn.execute_batch(step.statements).unwrap();
    }
    crate::test_support::add_media_purpose_schema(&conn);
    crate::test_support::add_plan_credit_schema_for_historical_report(&conn);
    crate::test_support::add_runs_credit_schema_for_historical_report(&conn);
    let history = || window_history(OLLAMA.0, OLLAMA.1);
    crate::test_support::seed_historical_rates(
        &conn,
        &crate::rate_era::FetchedModel {
            provider: OLLAMA.0.into(),
            model: OLLAMA.1.into(),
            reference: None,
            segments: history().served_by_key.unwrap(),
        },
    );
    crate::test_support::seed_historical_rates(&conn, &fixed_rates("ordinary", 1_000_000_000));
    // Ollama Cloud's peak is 12:00 to 18:00 UTC on weekdays. The 28th is a Monday.
    let (peak, evening, other) = (
        september(28, 13 * 60),
        september(28, 20 * 60),
        september(28, 14 * 60),
    );
    call(&mut conn, OLLAMA, peak, &["input"]);
    call(&mut conn, OLLAMA, evening, &["input"]);
    call(&mut conn, ("provider", "ordinary"), other, &["input"]);
    summaries(&mut conn);
    drain(&mut conn);
    let nanos = |conn: &Connection, at: i64| -> i64 {
        let cells = stored_cells(conn, at / HOUR_MS);
        round_nano_num(cells.values().map(|cell| cell.numerator).sum()).unwrap()
    };
    assert_eq!(nanos(&conn, peak), BASE);
    let row = |conn: &Connection, at: i64| -> (String, i64, i64) {
        conn.query_row(
            "SELECT state,revision,rate_generation FROM valuation_hour WHERE kind=0 AND hour_number=?1",
            [at / HOUR_MS],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
    };
    let untouched = (row(&conn, other), stored_cells(&conn, other / HOUR_MS));

    conn.execute_batch(migration.statements).unwrap();
    let unread = |conn: &Connection| crate::rate_era::pending(conn, 20).unwrap();
    assert_eq!(unread(&conn), [(OLLAMA.0.to_owned(), OLLAMA.1.to_owned())]);
    assert_eq!(
        drain(&mut conn),
        [0_i64; 0],
        "nothing to do before the read"
    );

    publish_windows(&conn, history());
    assert_eq!(drain(&mut conn), [peak / HOUR_MS, evening / HOUR_MS]);
    assert_eq!((nanos(&conn, peak), nanos(&conn, evening)), (PEAK, BASE));
    assert_eq!(
        (row(&conn, other), stored_cells(&conn, other / HOUR_MS)),
        untouched
    );
    // The next read finds the same rates.
    assert!(unread(&conn).is_empty());
    publish_windows(&conn, history());
    assert_eq!(drain(&mut conn), [0_i64; 0]);
}
