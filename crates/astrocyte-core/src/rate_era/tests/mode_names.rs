//! Calls recorded under `<model>-<mode>`, a name that only the harness uses.

use super::*;
use crate::multiplier::resolve_rates;
use crate::test_support::{priced_era, TimelineCatalog};
use crate::valuation::{list_value_event, ListValue, UnvaluedReason};
use serde_json::json;

const DOLLAR: i64 = 1_000_000_000;
const TIER: i64 = 200_000;

/// Base rates in dollars per million: input 2, output 8, cache read 1.
/// The mode `fast` prices input at 5 and output at 20, and no cache read.
/// Above the threshold only input has a price for the mode.
fn base_card() -> Value {
    json!({
        "rate.input": [priced_era(0, None, 2 * DOLLAR)],
        "rate.output": [priced_era(0, None, 8 * DOLLAR)],
        "rate.cache_read": [priced_era(0, None, DOLLAR)],
        "rate.input.above_context.200000": [priced_era(0, None, 4 * DOLLAR)],
        "rate.output.above_context.200000": [priced_era(0, None, 16 * DOLLAR)],
        "rate.input.mode.fast": [priced_era(0, None, 5 * DOLLAR)],
        "rate.output.mode.fast": [priced_era(0, None, 20 * DOLLAR)],
        "rate.input.above_context.200000.mode.fast": [priced_era(0, None, 10 * DOLLAR)],
    })
}

/// Reads every queued model from the catalog, as the refresher does.
fn fill(conn: &Connection, catalog: &CatalogClient, version: i64) {
    prepare(conn, version).unwrap();
    for _ in 0..10 {
        let models = pending(conn, 10).unwrap();
        if models.is_empty() {
            return;
        }
        for (provider, model) in models {
            let fetched = fetch(catalog, &provider, &model).unwrap();
            publish(conn, &fetched, version).unwrap();
        }
    }
    panic!("the rate models did not settle");
}

fn queue(conn: &Connection, model: &str) {
    conn.execute(
        "INSERT INTO rate_model(provider,model) VALUES('p',?1)",
        [model],
    )
    .unwrap();
}

fn call(model: &str, roles: &[(&str, i64)]) -> EventTokens {
    EventTokens {
        producer: "opencode".into(),
        provider: "p".into(),
        occurred_at_ms: None,
        model: Some(model.into()),
        mode: None,
        broca_attempt: false,
        roles: roles
            .iter()
            .map(|(role, quantity)| {
                (
                    (*role).into(),
                    "token".into(),
                    "fixture".into(),
                    Some(*quantity),
                    Some(0),
                )
            })
            .collect(),
    }
}

/// The call's value from the cached timelines. The dated read, which an
/// operator's recompute uses, must give the same value.
fn value(catalog: &CatalogClient, model: &str, at_ms: i64, roles: &[(&str, i64)]) -> ListValue {
    let conn = conn();
    queue(&conn, model);
    fill(&conn, catalog, 1);
    let call = call(model, roles);
    let key = ("p".to_string(), model.to_string());
    let cached = resolve(&conn, "p", model, at_ms).unwrap().expect("fetched");
    let value = list_value_event(Some(&cached), &call).unwrap();
    let models = BTreeSet::from([key.clone()]);
    let observed = resolved_rates(&conn, &models, at_ms).unwrap();
    let dated = resolve_rates(catalog, &models, at_ms).unwrap();
    for (path, resolution) in [
        ("observation", &observed.models[&key]),
        ("dated", &dated.models[&key]),
    ] {
        assert_eq!(
            list_value_event(Some(resolution), &call).unwrap(),
            value,
            "{path}"
        );
    }
    value
}

/// Whole nanodollars of a value that needs no rounding.
fn nanos(value: &ListValue) -> i128 {
    assert_eq!(value.numerator % 1_000_000, 0);
    value.numerator / 1_000_000
}

#[test]
fn a_mode_name_gets_exactly_the_rates_of_that_mode() {
    let catalog = TimelineCatalog::client(&[("p/m-1", base_card())]);
    let roles = [("input", 100_000), ("output", 10_000)];
    let fast = value(&catalog, "m-1-fast", 10, &roles);
    // 0.1 million at $5 and 0.01 million at $20.
    assert_eq!(nanos(&fast), 700_000_000);
    assert_eq!(fast.unvalued.measurements, 0);
    assert_eq!(nanos(&value(&catalog, "m-1", 10, &roles)), 280_000_000);

    let above = value(&catalog, "m-1-fast", 10, &[("input", TIER + 100_000)]);
    assert_eq!(nanos(&above), 3_000_000_000);
    assert_eq!(above.unvalued.measurements, 0);
}

#[test]
fn a_mode_name_is_a_recorded_mode() {
    let catalog = TimelineCatalog::client(&[("p/m-1", base_card())]);
    let conn = conn();
    queue(&conn, "m-1-fast");
    fill(&conn, &catalog, 1);
    let rates = resolve(&conn, "p", "m-1-fast", 10).unwrap().unwrap();
    let mut call = call("m-1-fast", &[("input", 100)]);
    // The name only requests a mode, so a mode in the record itself wins.
    for (recorded, dollars) in [(None, 5), (Some("standard"), 2), (Some("fast"), 5)] {
        call.mode = recorded.map(str::to_owned);
        let value = value_event(Some(&rates), &call).unwrap();
        assert_eq!(
            value.numerator,
            100 * i128::from(dollars * DOLLAR),
            "{recorded:?}"
        );
        assert_eq!(value.mode_unrecorded_tokens, 0, "{recorded:?}");
    }
    // A stored observation is valued again from its own copy of the rates.
    let stored = serde_json::from_value(serde_json::to_value(&rates).unwrap()).unwrap();
    assert_eq!(rates, stored);
}

#[test]
fn an_exact_model_with_prices_wins_over_the_mode_of_its_base() {
    let catalog = TimelineCatalog::client(&[
        ("p/m-1", base_card()),
        (
            "p/m-1-fast",
            json!({"rate.input": [priced_era(0, None, 3 * DOLLAR)]}),
        ),
    ]);
    let value = value(
        &catalog,
        "m-1-fast",
        10,
        &[("input", 100_000), ("output", 10_000)],
    );
    assert_eq!(nanos(&value), 300_000_000);
    // The exact row has no output price. The base must not fill it in.
    assert_eq!(value.unvalued.by_reason[&UnvaluedReason::NoRate], 1);
}

/// The dated read before the exact row starts sees no row, but the name is
/// still a real model.
#[test]
fn an_exact_model_wins_also_before_its_first_price() {
    let catalog = TimelineCatalog::client(&[
        ("p/m-1", base_card()),
        (
            "p/m-1-fast",
            json!({"rate.input": [priced_era(50, None, 3 * DOLLAR)]}),
        ),
    ]);
    let value = value(&catalog, "m-1-fast", 10, &[("input", 100_000)]);
    assert_eq!(value.numerator, 0);
    assert_eq!(value.unvalued.by_reason[&UnvaluedReason::NoRate], 1);
}

/// A corrected-away price or a stated zero is what the catalog says about a
/// row that exists. The base's mode must not hide it.
#[test]
fn a_refused_or_free_exact_row_does_not_take_the_mode_of_its_base() {
    for (era, reason) in [
        (
            json!({"from_ms":0,"until_ms":null,"state":"refused","reason":"correction"}),
            "refused",
        ),
        (
            json!({"from_ms":0,"until_ms":null,"state":"value","value":{"state":"stated_zero"}}),
            "stated_zero_requires_policy",
        ),
    ] {
        let catalog = TimelineCatalog::client(&[
            ("p/m-1", base_card()),
            ("p/m-1-fast", json!({"rate.input": [era]})),
        ]);
        let conn = conn();
        queue(&conn, "m-1-fast");
        fill(&conn, &catalog, 1);
        assert_eq!(
            numerator(&conn, "p", "m-1-fast", 10, "input", "token", 100),
            (0, vec![reason.into()])
        );
    }
}

#[test]
fn a_role_or_tier_without_a_rate_for_the_mode_stays_unvalued() {
    let catalog = TimelineCatalog::client(&[("p/m-1", base_card())]);
    let role = value(
        &catalog,
        "m-1-fast",
        10,
        &[("input", 100_000), ("cache_read", 10_000)],
    );
    assert_eq!(nanos(&role), 500_000_000);
    assert_eq!(role.unvalued.tokens, 10_000);
    assert_eq!(role.unvalued.by_reason[&UnvaluedReason::NoRate], 1);

    let tier = value(
        &catalog,
        "m-1-fast",
        10,
        &[("input", TIER + 100_000), ("output", 10_000)],
    );
    assert_eq!(nanos(&tier), 3_000_000_000);
    assert_eq!(tier.unvalued.tokens, 10_000);

    // The same holds when the base has no price for the role or tier either.
    let mut card = base_card();
    for key in ["rate.cache_read", "rate.output.above_context.200000"] {
        card.as_object_mut().unwrap().remove(key);
    }
    let bare = TimelineCatalog::client(&[("p/m-1", card)]);
    let role = value(&bare, "m-1-fast", 10, &[("cache_read", 10_000)]);
    assert_eq!((role.numerator, role.unvalued.tokens), (0, 10_000));
    let mut card = base_card();
    for key in [
        "rate.input.above_context.200000",
        "rate.output.above_context.200000",
        "rate.input.above_context.200000.mode.fast",
    ] {
        card.as_object_mut().unwrap().remove(key);
    }
    card["rate.cache_read.above_context.200000"] = json!([priced_era(0, None, 2 * DOLLAR)]);
    let bare = TimelineCatalog::client(&[("p/m-1", card)]);
    let tier = value(
        &bare,
        "m-1-fast",
        10,
        &[("input", TIER), ("cache_read", 10_000)],
    );
    assert_eq!(nanos(&tier), 1_000_000_000);
    assert_eq!(tier.unvalued.tokens, 10_000);

    let conn = conn();
    queue(&conn, "m-1-fast");
    fill(&conn, &catalog, 1);
    let rates = resolve(&conn, "p", "m-1-fast", 10).unwrap();
    let call = call("m-1-fast", &[("input", TIER + 100_000), ("output", 10_000)]);
    let reasons: Vec<_> = value_event(rates.as_ref(), &call)
        .unwrap()
        .unpriced
        .into_iter()
        .map(|row| (row.role, row.reason))
        .collect();
    assert_eq!(reasons, [("output".into(), "mode_rate_above_tier".into())]);
}

#[test]
fn a_mode_name_uses_the_rate_in_force_at_the_call() {
    let catalog = TimelineCatalog::client(&[(
        "p/m-1",
        json!({
            "rate.input": [priced_era(0, None, 2 * DOLLAR)],
            "rate.input.mode.fast": [
                priced_era(100, Some(200), 5 * DOLLAR),
                priced_era(200, None, 7 * DOLLAR),
            ],
        }),
    )]);
    for (at, expected) in [
        (99, 0),
        (100, 500_000_000),
        (199, 500_000_000),
        (200, 700_000_000),
    ] {
        let value = value(&catalog, "m-1-fast", at, &[("input", 100_000)]);
        assert_eq!(nanos(&value), expected, "call at {at}");
        assert_eq!(
            value.unvalued.measurements,
            u64::from(expected == 0),
            "call at {at}"
        );
    }
}

#[test]
fn a_name_with_an_unknown_mode_stays_without_a_rate() {
    let catalog = TimelineCatalog::client(&[("p/m-1", base_card())]);
    for name in [
        "m-1-slow",
        "m-1fast",
        "m-1-",
        "other-fast",
        "m-1-fast-2",
        "m-1-default",
    ] {
        let value = value(&catalog, name, 10, &[("input", 100_000)]);
        assert_eq!(value.numerator, 0, "{name}");
        assert_eq!(
            value.unvalued.by_reason,
            BTreeMap::from([(UnvaluedReason::NoRate, 1)]),
            "{name}"
        );
    }
    let conn = conn();
    queue(&conn, "m-1-slow");
    fill(&conn, &catalog, 1);
    let models: i64 = conn
        .query_row("SELECT COUNT(*) FROM rate_model", [], |row| row.get(0))
        .unwrap();
    assert_eq!(models, 1, "a wrong split must not queue a model");
}

/// The catalog names the target itself, so the name states no mode, although it
/// ends with one that the target has. The base's own alias is not followed.
#[test]
fn an_alias_never_gives_a_mode() {
    let rows = [("p/m-1", base_card())];
    let aliases = [("p/m-1-fast", "p/m-1"), ("p/other", "p/m-1")];
    let catalog = CatalogClient::new(TimelineCatalog::with_aliases(&rows, &aliases), 0);
    let roles = [("input", 100_000)];
    assert_eq!(nanos(&value(&catalog, "m-1-fast", 10, &roles)), 200_000_000);
    assert_eq!(value(&catalog, "other-fast", 10, &roles).numerator, 0);
}

/// A base can have its own row and still be an alias today. The mode was found
/// in the base's own row, so its rate comes from there, too.
#[test]
fn a_mode_comes_from_the_base_itself_not_from_what_the_base_is_an_alias_of() {
    let mut target = base_card();
    target["rate.input.mode.fast"] = json!([priced_era(0, None, 9 * DOLLAR)]);
    let rows = [("p/m-1", base_card()), ("p/target", target)];
    let aliases = [("p/m-1", "p/target")];
    let catalog = CatalogClient::new(TimelineCatalog::with_aliases(&rows, &aliases), 0);
    let value = value(&catalog, "m-1-fast", 10, &[("input", 100_000)]);
    assert_eq!(nanos(&value), 500_000_000);
}

/// The catalog knows this name and states no price for it. That is not the
/// same as not knowing it.
#[test]
fn an_exact_row_without_any_price_does_not_take_the_mode_of_its_base() {
    let context = json!([{"from_ms":0,"until_ms":null,"state":"value","value":200_000}]);
    let catalog = TimelineCatalog::client(&[
        ("p/m-1", base_card()),
        ("p/m-1-fast", json!({"limit.context": context})),
    ]);
    let value = value(&catalog, "m-1-fast", 10, &[("input", 100_000)]);
    assert_eq!(value.numerator, 0);
    assert_eq!(value.unvalued.by_reason[&UnvaluedReason::NoRate], 1);
}

/// A quota proxy differs from an alias: the name has its own row.
#[test]
fn a_quota_proxy_to_the_base_gives_no_mode() {
    let conn = conn();
    publish(&conn, &synthetic("p", "m-1", base_card()), 1).unwrap();
    let mut proxy = synthetic("p", "m-1-fast", json!({}));
    proxy.reference = Some(CatalogModel {
        provider_id: "p".into(),
        model_id: "m-1".into(),
    });
    publish(&conn, &proxy, 1).unwrap();
    assert_eq!(
        numerator(&conn, "p", "m-1-fast", 10, "input", "token", 100).0,
        100 * i128::from(2 * DOLLAR)
    );
}

#[test]
fn a_reasoning_level_stays_a_reasoning_level() {
    let mut card = base_card();
    card["rate.input.mode.high"] = json!([priced_era(0, None, 9 * DOLLAR)]);
    let catalog = TimelineCatalog::client(&[("p/m-1", card)]);
    for name in ["m-1-high", "m-1-low"] {
        let value = value(&catalog, name, 10, &[("input", 100_000)]);
        assert_eq!(nanos(&value), 200_000_000, "{name}");
    }
}

/// Billing does not remove a reasoning level, so no path may find a mode there.
#[test]
fn a_mode_name_with_a_reasoning_level_gets_no_value() {
    let catalog = TimelineCatalog::client(&[("p/m-1", base_card())]);
    for name in ["m-1-fast-high", "m-1-fast-low"] {
        let value = value(&catalog, name, 10, &[("input", 100_000)]);
        assert_eq!(value.numerator, 0, "{name}");
        assert_eq!(value.unvalued.by_reason[&UnvaluedReason::NoRate], 1);
    }
}

/// The name only requests the discount, as with a requested service tier.
#[test]
fn a_requested_discount_uses_the_standard_rate() {
    let mut card = base_card();
    card["rate.input.mode.flex"] = json!([priced_era(100, None, DOLLAR)]);
    let catalog = TimelineCatalog::client(&[("p/m-1", card)]);
    // Before the base served the mode, the name has no value.
    for (at, expected) in [(50, 0), (150, 200_000_000)] {
        let value = value(&catalog, "m-1-flex", at, &[("input", 100_000)]);
        assert_eq!(nanos(&value), expected, "call at {at}");
        assert_eq!(value.unvalued.measurements, u64::from(expected == 0));
    }
}

#[test]
fn only_a_name_without_a_row_costs_one_more_request() {
    let rows = [
        ("p/m-1", base_card()),
        ("p/own-fast", base_card()),
        ("p/own", base_card()),
    ];
    let catalog = TimelineCatalog::with_aliases(&rows, &[("p/alias-fast", "p/m-1")]);
    let client = CatalogClient::new(catalog.clone(), 0);
    let reads = |read: &dyn Fn()| {
        let before = catalog.reads.load(std::sync::atomic::Ordering::SeqCst);
        read();
        catalog.reads.load(std::sync::atomic::Ordering::SeqCst) - before
    };
    // `missing` cannot be split, so its counts are those without the rule.
    for (name, cached, dated) in [
        ("own-fast", 2, 1),
        ("alias-fast", 2, 3),
        ("missing", 2, 2),
        ("m-1-fast", 3, 3),
        ("a-b-c-d", 3, 3),
    ] {
        let fetched = reads(&|| {
            fetch(&client, "p", name).unwrap();
        });
        assert_eq!(fetched, cached, "cached read of {name}");
        let resolved = reads(&|| {
            resolve_rates(&client, &BTreeSet::from([("p".into(), name.into())]), 10).unwrap();
        });
        assert_eq!(resolved, dated, "dated read of {name}");
    }
}

#[test]
fn a_rate_change_of_the_base_marks_the_hours_of_the_mode_name() {
    let conn = conn();
    summary_cell(&conn, "p", "m-1-fast", 1);
    summary_cell(&conn, "p", "m-1", 2);
    summary_cell(&conn, "p", "other", 3);
    queue(&conn, "m-1-fast");
    fill(
        &conn,
        &TimelineCatalog::client(&[("p/m-1", base_card())]),
        1,
    );
    conn.execute("DELETE FROM rate_dirty_hour", []).unwrap();
    let mut changed = base_card();
    changed["rate.input.mode.fast"] = json!([priced_era(0, None, 6 * DOLLAR)]);
    let changed = TimelineCatalog::client(&[("p/m-1", changed)]);
    let base = fetch(&changed, "p", "m-1").unwrap();
    assert!(publish(&conn, &base, 2).unwrap());
    let hours: Vec<i64> = conn
        .prepare("SELECT hour_number FROM rate_dirty_hour ORDER BY 1")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(hours, [1, 2]);
    assert_eq!(
        numerator(&conn, "p", "m-1-fast", 10, "input", "token", 100),
        (100 * i128::from(6 * DOLLAR), vec![])
    );
}
