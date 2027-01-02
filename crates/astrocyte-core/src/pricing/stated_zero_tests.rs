// Rates that the provider itself states as zero. Public price lists write 0
// both for "free" and for "we don't know", so what the other rates of the same
// reply say decides whether the zero is a price.

const PRICED_BESIDE_ZERO: i64 = 3_000_000_000;

fn stated_zero() -> Value {
    json!({"state": "stated_zero"})
}

fn borrowed(mut value: Value) -> Value {
    value["inherited_from"] =
        json!({"basis": "open_weights", "family": "glm", "provider_id": "zai"});
    value
}

fn facts<const N: usize>(rates: [(&str, Value); N]) -> BTreeMap<String, Value> {
    rates
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

/// Prices a call with a million tokens of each measurement and returns its
/// charge rows by role.
fn price_million_of_each(
    conn: &mut Connection,
    measured: &[(&str, &str)],
    mode: Option<&str>,
    fake: Arc<FakeCatalog>,
) -> (String, Vec<WindowRow>) {
    let measurements = measured
        .iter()
        .map(|(role, unit)| MeasurementInput {
            unit: (*unit).into(),
            ..measurement(role, Some(ONE_MILLION))
        })
        .collect();
    let event_id = record(
        conn,
        "stated-zero-call",
        ChargeBasis::MeteredApi,
        Some(700),
        measurements,
    );
    let mut plan = read_reprice(conn, &event_id).unwrap();
    plan.mode = mode.map(str::to_owned);
    let resolved = resolve_reprice(&plan, &client(fake)).unwrap();
    let tx = conn.transaction().unwrap();
    commit_reprice_in_tx(&tx, &plan, &resolved, 1_000, PricingOrigin::PricingPass).unwrap();
    tx.commit().unwrap();
    let rows = window_rows(conn, &event_id);
    (event_id, rows)
}

const INPUT_AND_OUTPUT: &[(&str, &str)] = &[("input", "token"), ("output", "token")];

/// A decision model that charges for input and states output as zero.
#[test]
fn a_stated_zero_beside_an_own_rate_is_an_ordinary_charge_of_zero() {
    for currency in ["USD", "EUR"] {
        let mut input = rate(PRICED_BESIDE_ZERO);
        input["currency"] = json!(currency);
        let mut conn = conn();
        let (event_id, rows) = price_million_of_each(
            &mut conn,
            INPUT_AND_OUTPUT,
            None,
            FakeCatalog::new(facts([
                ("rate.input", input),
                ("rate.output", stated_zero()),
            ])),
        );
        assert_eq!(
            rows,
            [
                priced_row("input", PRICED_BESIDE_ZERO, "rate.input"),
                priced_row("output", 0, "rate.output"),
            ]
        );
        // The zero names no currency; the row takes the one of the event's
        // other rows.
        let currencies: Vec<String> = conn
            .prepare("SELECT currency FROM priced_charge UNION ALL SELECT currency FROM usage_event")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(currencies, [currency; 3]);

        let explained = crate::report::explain_charge(
            &conn,
            &crate::report::ChargeExplainRequest { event_id },
        )
        .unwrap();
        let output = &explained.measurements[1];
        assert_eq!(output.measurement.role, "output");
        let charge = &output.charges[0];
        assert_eq!(charge.outcome, "priced");
        assert_eq!(charge.unpriced_reason, None);
        assert_eq!(
            (charge.charge_nanos, charge.rate_units, charge.rate_exponent),
            (Some(0), Some(0), Some(9))
        );
        assert_eq!(charge.catalog_source.as_deref(), Some("models.dev"));
        assert_eq!(
            charge.catalog_entry,
            Some(json!({
                "fact_key": "rate.output", "value": {"state": "stated_zero"}, "overridden": null
            }))
        );
    }
}

/// A model that costs nothing, such as one that runs on the person's own computer,
/// has ordinary prices of 0. They need no other rate beside them.
#[test]
fn ordinary_prices_of_zero_are_charges_of_zero() {
    let (_, rows) = price_million_of_each(
        &mut conn(),
        INPUT_AND_OUTPUT,
        None,
        FakeCatalog::new(facts([("rate.input", rate(0)), ("rate.output", rate(0))])),
    );
    assert_eq!(
        rows,
        [
            priced_row("input", 0, "rate.input"),
            priced_row("output", 0, "rate.output"),
        ]
    );
}

/// Without a rate above zero that the provider itself published and the
/// catalog stands behind, a zero says nothing about the model.
#[test]
fn a_stated_zero_without_an_own_rate_above_zero_stays_unpriced() {
    let zero = "stated_zero_requires_policy";
    for (name, input, input_reason) in [
        ("all zero", stated_zero(), zero),
        ("priced at zero", rate(0), ""),
        ("borrowed", borrowed(rate(PRICED_BESIDE_ZERO)), "rate_inherited"),
    ] {
        let (_, rows) = price_million_of_each(
            &mut conn(),
            INPUT_AND_OUTPUT,
            None,
            FakeCatalog::new(facts([
                ("rate.input", input),
                ("rate.output", stated_zero()),
            ])),
        );
        let input = if input_reason.is_empty() {
            priced_row("input", 0, "rate.input")
        } else {
            refused_row("input", input_reason, Some("rate.input"))
        };
        assert_eq!(
            rows,
            [input, refused_row("output", zero, Some("rate.output"))],
            "{name}"
        );
    }

    // A price per request is no token rate, and a rate the catalog marks
    // uncertain is not established.
    let mut per_request = rate(PRICED_BESIDE_ZERO);
    per_request["per"] = json!(1);
    let fake = FakeCatalog::new(facts([
        ("rate.request.per_request", per_request),
        ("rate.input", rate(PRICED_BESIDE_ZERO)),
        ("rate.output", stated_zero()),
    ]));
    fake.response.lock().unwrap().uncertain = vec![UncertainFactWire {
        provider_id: "provider".into(),
        model_id: "model".into(),
        fact_key: "rate.input".into(),
        superseded_after_ms: 600,
        superseded_by_ms: 800,
    }];
    let (_, rows) = price_million_of_each(&mut conn(), INPUT_AND_OUTPUT, None, fake);
    assert_eq!(
        rows,
        [
            refused_row("input", "rate_uncertain", Some("rate.input")),
            refused_row("output", zero, Some("rate.output")),
        ]
    );
}

#[test]
fn a_borrowed_zero_beside_an_own_rate_stays_inherited() {
    let (_, rows) = price_million_of_each(
        &mut conn(),
        INPUT_AND_OUTPUT,
        None,
        FakeCatalog::new(facts([
            ("rate.input", rate(PRICED_BESIDE_ZERO)),
            ("rate.output", borrowed(stated_zero())),
        ])),
    );
    assert_eq!(
        rows,
        [
            priced_row("input", PRICED_BESIDE_ZERO, "rate.input"),
            refused_row("output", "rate_inherited", Some("rate.output")),
        ]
    );
}

/// A zero stated for a mode or a cache lifetime prices only calls under that
/// condition, and a condition without a rate of its own never borrows it.
#[test]
fn a_stated_zero_under_a_selector_prices_only_that_selector() {
    let served = || {
        FakeCatalog::new(facts([
            ("rate.input", rate(PRICED_BESIDE_ZERO)),
            ("rate.output", stated_zero()),
            ("rate.output.mode.fast", rate(PRICED_BESIDE_ZERO)),
            ("rate.input.mode.slow", stated_zero()),
            ("rate.cache_write.ttl.1h", stated_zero()),
        ]))
    };
    let (_, rows) = price_million_of_each(&mut conn(), INPUT_AND_OUTPUT, Some("slow"), served());
    assert_eq!(
        rows,
        [
            priced_row("input", 0, "rate.input.mode.slow"),
            refused_row("output", "no_rate", Some("rate.output.mode.slow")),
        ]
    );
    let (_, rows) = price_million_of_each(
        &mut conn(),
        &[
            ("cache_write", "token_cache_5m"),
            ("cache_write", "token_cache_1h"),
        ],
        None,
        served(),
    );
    assert_eq!(rows.len(), 2);
    assert!(rows.contains(&priced_row("cache_write", 0, "rate.cache_write.ttl.1h")));
    assert!(rows.contains(&refused_row(
        "cache_write",
        "no_rate",
        Some("rate.cache_write.ttl.5m")
    )));
}

/// A reasoning token billed as output costs what output costs.
#[test]
fn reasoning_billed_as_a_stated_zero_output_is_charged_zero() {
    let (_, rows) = price_million_of_each(
        &mut conn(),
        &[("input", "token"), ("reasoning", "token")],
        None,
        FakeCatalog::new(facts([
            ("rate.input", rate(PRICED_BESIDE_ZERO)),
            ("rate.output", stated_zero()),
            (
                "rate.reasoning",
                json!({"state":"billed_as","key":"rate.output"}),
            ),
        ])),
    );
    assert_eq!(
        rows,
        [
            priced_row("input", PRICED_BESIDE_ZERO, "rate.input"),
            priced_row("reasoning", 0, "rate.output"),
        ]
    );
}

/// A window rate is the base rate times a multiplier, so a zero in a window is
/// a price only when the base rate is a stated zero too.
#[test]
fn a_stated_zero_in_a_price_window_needs_a_stated_zero_base() {
    let base_rate = || served_reply("deepseek-peak-both-schedules.json").models
        ["deepseek/deepseek-flash"]["rate.output"]
        .clone();
    for (base, expected) in [
        (stated_zero(), priced_row("output", 0, "rate.output.window.peak")),
        (
            base_rate(),
            refused_row("output", "rate_uncertain", Some("rate.output.window.peak")),
        ),
    ] {
        let mut reply = served_reply("deepseek-peak-both-schedules.json");
        let model = reply.models.get_mut("deepseek/deepseek-flash").unwrap();
        model.insert("rate.output".into(), base);
        model.insert("rate.output.window.peak".into(), stated_zero());
        let mut conn = conn();
        let (event_id, _) =
            price_window_call(&mut conn, "peak", DEEPSEEK_FLASH, september(1, 1), reply);
        assert_eq!(
            window_rows(&conn, &event_id),
            [deepseek_peak().remove(0), expected]
        );
    }
}

/// List valuation keeps its cached hours, so the same reply that prices a call
/// at zero in the ledger leaves its list value open there.
#[test]
fn list_valuation_still_has_no_rate_for_a_stated_zero() {
    let snapshot = CatalogSnapshot {
        source: "models.dev".into(),
        resolved_at_ms: 1_000,
        model_key: "provider/model".into(),
        facts: facts([
            ("rate.input", rate(PRICED_BESIDE_ZERO)),
            ("rate.output", stated_zero()),
        ]),
        withheld_facts: BTreeMap::new(),
        uncertain_facts: BTreeMap::new(),
        fact_overrides: BTreeMap::new(),
        alias_target: None,
        time_windows: Vec::new(),
    };
    let value = |role| {
        measurement_list_numerator(&snapshot, role, "token", (ONE_MILLION, 0), None, None, None)
    };
    assert_eq!(
        value("input").unwrap(),
        i128::from(PRICED_BESIDE_ZERO) * i128::from(ONE_MILLION)
    );
    assert_eq!(
        value("output").unwrap_err(),
        crate::valuation::UnvaluedReason::NoRate
    );
}
