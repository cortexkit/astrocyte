//! The cached window rates and definitions of providers that charge more in
//! certain hours.

use super::*;
use crate::catalog_client::{CatalogCallError, CatalogConnection};
use crate::multiplier::resolve_rates;
use crate::test_support::{publish_windows, window_history, SEPTEMBER_1_MS};
use serde_json::json;

const HOUR_MS: i64 = 3_600_000;
const DEEPSEEK: &str = include_str!(
    "../../../test-vectors/fusiform-history-prefix-1226/deepseek--deepseek-flash.json"
);
const OPENAI: &str =
    include_str!("../../../test-vectors/fusiform-history-prefix-1226/openai--gpt-6.2-sol.json");
/// 02:00 UTC on Monday, 14 September 2026, in DeepSeek's peak hours.
const PEAK: i64 = SEPTEMBER_1_MS + 13 * 24 * HOUR_MS + 2 * HOUR_MS;

fn recorded(name: &str, bytes: &str) -> HistoryResponse {
    let checksums = include_str!("../../../test-vectors/fusiform-history-prefix-1226/SHA256SUMS");
    let line = format!("{}  {name}", hex::encode(Sha256::digest(bytes)));
    assert!(checksums.lines().any(|listed| listed == line), "{name}");
    serde_json::from_str(bytes).unwrap()
}

/// A million input tokens at `at_ms`: the value in nanodollars and the reason
/// for having none.
fn input_value(rates: &ModelResolution, at_ms: i64) -> (i128, Option<String>) {
    let call = EventTokens {
        producer: "opencode".into(),
        provider: "recorded".into(),
        occurred_at_ms: Some(at_ms),
        model: Some("recorded".into()),
        mode: None,
        one_request: false,
        roles: vec![(
            "input".into(),
            "token".into(),
            "fixture".into(),
            Some(1_000_000),
            Some(0),
        )],
    };
    let value = value_event(Some(rates), &call).unwrap();
    let reason = value.unpriced.into_iter().next().map(|row| row.reason);
    (value.numerator / 1_000_000, reason)
}

fn cached_value(conn: &Connection, model: (&str, &str), at_ms: i64) -> (i128, Option<String>) {
    let rates = resolve(conn, model.0, model.1, at_ms).unwrap().unwrap();
    input_value(&rates, at_ms)
}

/// The model's first price also counts for the three days before it. A call of
/// these days has the hours of the definition in force at its own time.
#[test]
fn a_recorded_history_brings_the_calendar_of_its_window_rates() {
    let conn = conn();
    publish_windows(&conn, recorded("deepseek--deepseek-flash.json", DEEPSEEK));
    let flash = ("deepseek", "deepseek-flash");
    let first_price = 1_789_057_672_364;
    for (at_ms, expected) in [
        (first_price - 72 * HOUR_MS - 1, (0, Some("no_rate".into()))),
        (first_price - 72 * HOUR_MS, (150_000_000, None)),
        // 02:00 UTC on 8 and 10 September, before and after a new definition.
        (SEPTEMBER_1_MS + (7 * 24 + 2) * HOUR_MS, (300_000_000, None)),
        (SEPTEMBER_1_MS + (9 * 24 + 2) * HOUR_MS, (300_000_000, None)),
        (first_price - 1, (150_000_000, None)),
        (first_price, (150_000_000, None)),
        (PEAK, (300_000_000, None)),
        (PEAK + 2 * HOUR_MS, (150_000_000, None)),
    ] {
        assert_eq!(cached_value(&conn, flash, at_ms), expected, "{at_ms}");
    }

    publish_windows(&conn, recorded("openai--gpt-6.2-sol.json", OPENAI));
    let calendars: Vec<String> = conn
        .prepare("SELECT provider FROM rate_era WHERE fact_key='time_windows'")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(calendars, ["deepseek"]);
}

/// Only what decides a price counts as a change of the timeline, because a
/// change values every hour of the model again.
#[test]
fn new_wording_in_a_definition_changes_no_timeline_but_a_new_holiday_does() {
    let conn = conn();
    let history = || window_history("deepseek", "deepseek-flash");
    publish_windows(&conn, history());
    let changed = |history| {
        let read = fetched(history, "deepseek", "deepseek-flash", None).unwrap();
        publish(&conn, &read, 2).unwrap()
    };

    let mut reworded = history();
    for window in &mut reworded.time_windows {
        window.quote.push_str(" read again");
        window.source_ref.push_str(" read again");
        window.review_by_ms += 1;
        for exception in &mut window.exceptions {
            exception.note.push_str(" read again");
        }
    }
    assert!(!changed(reworded));

    let mut holiday = history();
    holiday.time_windows[1].exceptions[0].from_ms = PEAK - HOUR_MS;
    assert!(changed(holiday));
    let flash = ("deepseek", "deepseek-flash");
    assert_eq!(cached_value(&conn, flash, PEAK), (150_000_000, None));
}

/// Such a reply leaves the model unread, so it is asked for again. The timeline
/// from before stays in use.
#[test]
fn window_rates_without_a_definition_are_not_stored() {
    let mut history = window_history("ollama-cloud", "deepseek-v4.1-flash");
    history.time_windows.clear();
    let refused = fetched(history, "ollama-cloud", "deepseek-v4.1-flash", None);
    assert!(matches!(refused, Err(MultiplierError::Catalog(_))));
}

/// From the day DeepSeek's prices depend on the hour, a price without a calendar
/// says nothing about the hour of a call. Ledger pricing refuses it too.
#[test]
fn a_deepseek_call_without_a_calendar_has_no_value() {
    let conn = conn();
    let mut history = window_history("deepseek", "deepseek-flash");
    history.time_windows.clear();
    let served = history.served_by_key.as_mut().unwrap();
    served.retain(|key, _| !key.contains(".window."));
    publish_windows(&conn, history);
    let flash = ("deepseek", "deepseek-flash");
    assert_eq!(
        cached_value(&conn, flash, 1_786_896_000_000),
        (0, Some("rate_time_banded".into()))
    );
    assert_eq!(
        cached_value(&conn, flash, 1_786_896_000_000 - 1),
        (150_000_000, None)
    );
}

/// A plan's model that the catalog prices by DeepSeek's public card. Its own
/// provider has a window too, at all hours and at four times the price.
struct BorrowedCard;

impl BorrowedCard {
    fn borrowed(units: i64) -> Value {
        json!({"state":"priced","units":units,"exponent":9,"currency":"USD",
            "unit_provenance":{"kind":"stated"},"inherited_from":{
                "provider_id":"deepseek","family":"","model_id":"deepseek-flash",
                "basis":"quota_proxy"}})
    }

    fn own_window() -> Value {
        json!([{"provider":"plan","window":"peak","multiplier":{"numerator":4,"denominator":1},
            "timezone":"UTC","established_at_ms":0,"review_by_ms":0,"source_ref":"","quote":"",
            "spans":[{"weekdays":[1,2,3,4,5,6,7],"start_minute":0,"end_minute":1440}]}])
    }
}

impl CatalogConnection for BorrowedCard {
    fn catalog_status(
        &self,
        _: fusiform_protocol::StatusRequest,
    ) -> Result<fusiform_protocol::StatusResponse, CatalogCallError> {
        unreachable!("the fixture supplies the history boundary")
    }

    fn catalog_get(
        &self,
        request: fusiform_protocol::CatalogGetRequest,
    ) -> Result<fusiform_protocol::CatalogGetResponse, CatalogCallError> {
        let provider = request.provider_id.unwrap();
        let (facts, windows) = if provider == "deepseek" {
            let history = window_history("deepseek", "deepseek-flash");
            let facts: serde_json::Map<_, _> = history
                .served_by_key
                .unwrap()
                .into_iter()
                .map(|(key, eras)| (key, eras.last().unwrap().value.clone().unwrap()))
                .collect();
            (Value::Object(facts), json!(history.time_windows))
        } else if request.auth_method.is_some() {
            (
                json!({"rate.input": Self::borrowed(150_000_000)}),
                json!([]),
            )
        } else {
            let zero = json!({"state":"stated_zero"});
            (
                json!({"rate.input": zero, "rate.input.window.peak": zero}),
                Self::own_window(),
            )
        };
        Ok(serde_json::from_value(json!({
            "source":"synthetic","resolved_at_ms":request.at_ms.unwrap_or(PEAK),"catalog_version":1,
            "models":{(format!("{provider}/{}", request.model_id.unwrap())):facts},
            "withheld":[],"uncertain":[],"fact_overrides":[],"time_windows":windows,
        }))
        .unwrap())
    }

    fn catalog_history(
        &self,
        request: fusiform_protocol::HistoryRequest,
        _: std::time::Duration,
    ) -> Result<HistoryResponse, CatalogCallError> {
        if request.provider_id == "deepseek" {
            return Ok(window_history("deepseek", "deepseek-flash"));
        }
        let zero = json!([{"from_ms":0,"until_ms":null,"state":"value",
            "value":{"state":"stated_zero"}}]);
        Ok(serde_json::from_value(json!({
            "source":"synthetic","provider_id":request.provider_id,"model_id":request.model_id,
            "fact_prefix":"rate.","eras":[],"time_windows":Self::own_window(),
            "served_by_key":{"rate.input":zero,"rate.input.window.peak":zero},
        }))
        .unwrap())
    }
}

/// The value is what the same use would have cost on the public card at that
/// moment, with that card's hours. Both ways to read rates agree.
#[test]
fn a_model_priced_by_another_providers_card_follows_that_cards_windows() {
    let catalog = CatalogClient::new(std::sync::Arc::new(BorrowedCard), 0);
    let conn = conn();
    let plan = ("plan", "flash");
    conn.execute(
        "INSERT INTO rate_model(provider,model) VALUES('plan','flash')",
        [],
    )
    .unwrap();
    prepare(&conn, 1).unwrap();
    for _ in 0..2 {
        for (provider, model) in pending(&conn, 20).unwrap() {
            publish(&conn, &fetch(&catalog, &provider, &model).unwrap(), 1).unwrap();
        }
    }
    let names = BTreeSet::from([("plan".to_owned(), "flash".to_owned())]);
    let dated = resolve_rates(&catalog, &names, PEAK + 24 * HOUR_MS).unwrap();
    let from_catalog = dated.models.values().next().unwrap();
    for (at_ms, nanos) in [(PEAK, 300_000_000), (PEAK + 2 * HOUR_MS, 150_000_000)] {
        assert_eq!(cached_value(&conn, plan, at_ms), (nanos, None));
        assert_eq!(input_value(from_catalog, at_ms), (nanos, None));
    }
}
