/// A charge's role, amount and refusal.
type ModeNameCharge = (String, Option<i64>, Option<String>);

/// Prices one metered call of `model` against a base row `provider/model`, and
/// returns its charges, its explanation and the number of catalog requests.
fn mode_name_charges(model: &str) -> (Vec<ModeNameCharge>, Value, usize) {
    recorded_mode_charges(model, None)
}

/// Like [`mode_name_charges`], but the call's record also states a mode.
fn recorded_mode_charges(
    model: &str,
    recorded: Option<&str>,
) -> (Vec<ModeNameCharge>, Value, usize) {
    let mut conn = conn();
    let event_id = record_for_model(
        &mut conn,
        "mode-name",
        ("provider", model),
        ChargeBasis::MeteredApi,
        Some(700),
        vec![
            measurement("input", Some(1_000)),
            measurement("cache_read", Some(1_000)),
        ],
    );
    conn.execute(
        "INSERT INTO event_requested_mode(event_key,mode)
         SELECT event_key,?1 FROM usage_event WHERE ?1 IS NOT NULL",
        [recorded],
    )
    .unwrap();
    let fake = FakeCatalog::new(BTreeMap::from([
        ("rate.input".into(), rate(3_000_000_000)),
        ("rate.cache_read".into(), rate(1_000_000_000)),
        ("rate.input.mode.fast".into(), rate(7_000_000_000)),
        ("rate.input.mode.flex".into(), rate(2_000_000_000)),
        ("rate.input.mode.ultrafast".into(), rate(9_000_000_000)),
    ]));
    reprice_event(
        &mut conn,
        &event_id,
        &client(fake.clone()),
        1_000,
        PricingOrigin::PricingPass,
    )
    .unwrap();
    let rows = conn
        .prepare("SELECT role,charge_nanos,unpriced_reason FROM priced_charge ORDER BY role DESC")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let request = crate::report::ChargeExplainRequest { event_id };
    let explained = crate::report::explain_charge(&conn, &request).unwrap();
    let requests = fake.calls.load(Ordering::SeqCst);
    (rows, serde_json::to_value(explained).unwrap(), requests)
}

#[test]
fn a_metered_call_with_a_mode_name_is_charged_the_rate_of_that_mode() {
    let (rows, explained, requests) = mode_name_charges("model-fast");
    // The base has a cache-read price, but none for the mode.
    assert_eq!(
        rows,
        [
            ("input".into(), Some(7_000_000), None),
            ("cache_read".into(), None, Some("no_rate".into())),
        ]
    );
    assert_eq!(requests, 2);
    assert_eq!(explained["event"]["model"], "model-fast");
    assert_eq!(explained["mode"], "fast");
    assert_eq!(explained["mode_source"], "requested");
    let measurements = explained["measurements"].as_array().unwrap();
    let input = measurements
        .iter()
        .find(|row| row["measurement"]["role"] == "input")
        .unwrap();
    let entry = &input["charges"][0]["catalog_entry"];
    assert_eq!(entry["fact_key"], "rate.input.mode.fast");
    assert_eq!(
        entry["mode_name"],
        json!({"base_model":"model","requested_mode":"fast"})
    );
}

#[test]
fn a_metered_call_with_a_discount_name_is_charged_the_standard_rate() {
    let (rows, explained, _) = mode_name_charges("model-flex");
    assert_eq!(rows[0], ("input".into(), Some(3_000_000), None));
    assert_eq!(explained["mode"], "flex");
    assert_eq!(explained["mode_source"], "requested");
}

/// The model name asks for `fast`, the record of the call for `ultrafast`.
#[test]
fn a_metered_call_is_charged_the_mode_its_record_states_not_the_one_in_its_name() {
    let (rows, explained, _) = recorded_mode_charges("model-fast", Some("ultrafast"));
    assert_eq!(rows[0], ("input".into(), Some(9_000_000), None));
    assert_eq!(explained["mode"], "ultrafast");
}

#[test]
fn a_metered_call_uses_no_mode_that_the_base_lacks() {
    for (model, input, requests) in [
        ("model-slow", None, 2),
        ("model-high", None, 1),
        ("model", Some(3_000_000), 1),
    ] {
        let (rows, explained, made) = mode_name_charges(model);
        assert_eq!(rows[0].1, input, "{model}");
        assert!(explained.get("mode").is_none(), "{model}");
        assert_eq!(made, requests, "{model}");
    }
}
