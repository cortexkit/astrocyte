fn shared_event(measurements: &[(&str, &str, i64)]) -> EventTokens {
    EventTokens {
        producer: "codex".into(),
        provider: "openai".into(),
        occurred_at_ms: None,
        model: Some("m".into()),
        mode: None,
        one_request: false,
        roles: measurements
            .iter()
            .map(|(role, unit, quantity)| {
                (
                    role.to_string(),
                    unit.to_string(),
                    "usage".into(),
                    Some(*quantity),
                    Some(0),
                )
            })
            .collect(),
    }
}

/// List value follows the rule of the ledger. A call without a time is one of
/// BROCA's first.
#[test]
fn early_xai_output_is_valued_as_stored() {
    let from = crate::pricing::XAI_OUTPUT_INCLUDES_REASONING_FROM_MS;
    for (occurred_at_ms, removed) in [(None, 0), (Some(from - 1), 0), (Some(from), 40)] {
        let mut event = shared_event(&[("output", "token", 42), ("reasoning", "token", 40)]);
        event.producer = "broca".into();
        event.provider = "xai".into();
        event.occurred_at_ms = occurred_at_ms;
        event.roles[0].2 = crate::ingest::INCLUSIVE_OUTPUT_SOURCE.into();
        let value = crate::valuation::value_event(None, &event).unwrap();
        assert_eq!(value.inclusive_output_adjustment, removed, "{occurred_at_ms:?}");
    }
}

#[test]
fn pricing_batch2_mutation_partial_quantity_precedes_unsupported_unit() {
    use crate::valuation::value_event;
    let mut event = shared_event(&[("output", "image", 7)]);
    event.roles[0].4 = None;
    let actual = value_event(None, &event).unwrap();
    let diagnostics: Vec<_> = actual
        .unpriced
        .iter()
        .map(|d| {
            (
                d.reason.as_str(),
                d.role.as_str(),
                d.quantity,
                d.measurements.as_slice(),
            )
        })
        .collect();
    assert_eq!(
        (actual.numerator, diagnostics),
        (0, vec![("missing_quantity", "output", 7, &[0][..])])
    );
}

#[test]
fn pricing_batch2_mutation_cache_write_rule_does_not_price_missing_output() {
    use crate::valuation::{list_value_event, UnvaluedReason};
    let resolution = ModelResolution::Rates(ModelRates {
        base: BTreeMap::from([
            ("input".into(), priced(3)),
            (
                "cache_write".into(),
                RateState::BilledAs {
                    key: crate::catalog_client::BillingRateKey::Input,
                },
            ),
        ]),
        ..ModelRates::default()
    });
    let event = shared_event(&[("cache_write", "token", 7), ("output", "token", 11)]);
    let value = list_value_event(Some(&resolution), &event).unwrap();
    assert_eq!(
        (
            value.numerator,
            value.unvalued.tokens,
            value.unvalued.by_reason
        ),
        (21, 11, BTreeMap::from([(UnvaluedReason::NoRate, 1)])),
    );
}

#[test]
fn pricing_batch2_mutation_without_cache_write_rule_input_rate_is_not_used() {
    use crate::valuation::{list_value_event, UnvaluedReason};
    let resolution = ModelResolution::Rates(ModelRates {
        base: BTreeMap::from([("input".into(), priced(3))]),
        ..ModelRates::default()
    });
    let event = shared_event(&[("input", "token", 11), ("cache_write", "token", 7)]);
    let value = list_value_event(Some(&resolution), &event).unwrap();
    assert_eq!(
        (
            value.numerator,
            value.unvalued.tokens,
            value.unvalued.by_reason
        ),
        (33, 7, BTreeMap::from([(UnvaluedReason::NoRate, 1)])),
    );
}

#[test]
fn pricing_batch2_mutation_cache_write_rule_uses_stated_mode_input_rate() {
    use crate::valuation::list_value_event;
    let resolution = ModelResolution::Rates(ModelRates {
        base: BTreeMap::from([(
            "cache_write".into(),
            RateState::BilledAs {
                key: crate::catalog_client::BillingRateKey::Input,
            },
        )]),
        modes: BTreeMap::from([("fast".into(), BTreeMap::from([("input".into(), priced(3))]))]),
        ..ModelRates::default()
    });
    let mut event = shared_event(&[("cache_write", "token", 7)]);
    event.mode = Some("fast".into());
    let value = list_value_event(Some(&resolution), &event).unwrap();
    assert_eq!(
        (
            value.numerator,
            value.unvalued.tokens,
            value.unvalued.by_reason
        ),
        (21, 0, BTreeMap::new()),
    );
}

#[test]
fn shared_valuer_unvalued_tokens_count_only_token_units() {
    use crate::valuation::{list_value_event, UnvaluedReason};
    let event = shared_event(&[
        ("input", "token", 7),
        ("cache_write", "token_cache_5m", 11),
        ("cache_write", "token_cache_1h", 13),
        ("input", "token_audio", 17),
        ("output", "second", 19),
        ("output", "character", 23),
        ("output", "image", 29),
        ("output", "request", 31),
        ("reasoning", "token", 0),
        ("output", "request", 0),
    ]);
    let value = list_value_event(None, &event).unwrap();
    assert_eq!(value.numerator, 0);
    assert_eq!(value.unvalued.measurements, 8);
    assert_eq!(value.unvalued.tokens, 48);
    assert_eq!(
        value.unvalued.by_reason,
        BTreeMap::from([(UnvaluedReason::NoRate, 8)])
    );
}

#[test]
fn shared_valuer_maps_legacy_reasons_only_in_list_adapter() {
    use crate::valuation::{list_value_event, UnvaluedReason};
    let event = shared_event(&[
        ("input", "token", 7),
        ("cache_write", "token_cache_5m", 11),
        ("cache_write", "token_cache_1h", 13),
    ]);
    for (reason, expected) in [
        ("refused", UnvaluedReason::Refused),
        ("rate_withheld", UnvaluedReason::Refused),
        ("rate_uncertain", UnvaluedReason::Refused),
        ("non_usd", UnvaluedReason::NonUsd),
        ("missing_model", UnvaluedReason::MissingModel),
        ("valuation_error", UnvaluedReason::ValuationError),
        ("unit_not_priced", UnvaluedReason::NoRate),
        ("rate_not_resolved", UnvaluedReason::NoRate),
        ("rate_tiered", UnvaluedReason::NoRate),
        ("no_catalog_coverage", UnvaluedReason::NoRate),
    ] {
        let resolution = ModelResolution::Unpriceable {
            reason: reason.into(),
        };
        let detailed = crate::valuation::value_event(Some(&resolution), &event).unwrap();
        assert_eq!(detailed.unpriced.len(), 3);
        assert!(detailed
            .unpriced
            .iter()
            .all(|diagnostic| diagnostic.reason == reason));
        let value = list_value_event(Some(&resolution), &event).unwrap();
        assert_eq!(value.unvalued.measurements, 3, "{reason}");
        assert_eq!(value.unvalued.tokens, 31, "{reason}");
        assert_eq!(
            value.unvalued.by_reason,
            BTreeMap::from([(expected, 3)]),
            "{reason}"
        );
    }
    let mut missing_model = event;
    missing_model.model = None;
    let value = list_value_event(None, &missing_model).unwrap();
    assert_eq!(
        value.unvalued.by_reason,
        BTreeMap::from([(UnvaluedReason::MissingModel, 3)])
    );
}

#[test]
fn shared_valuer_counts_each_unpriced_measurement_and_keeps_priced_value() {
    use crate::valuation::{list_value_event, UnvaluedReason};
    let resolution = ModelResolution::Rates(ModelRates {
        base: BTreeMap::from([
            ("input".into(), priced(3)),
            (
                "output".into(),
                RateState::Unpriced {
                    reason: "non_usd".into(),
                },
            ),
        ]),
        ..ModelRates::default()
    });
    let event = shared_event(&[
        ("input", "token", 7),
        ("output", "token", 11),
        ("cache_write", "token_cache_5m", 13),
        ("cache_write", "token_cache_1h", 17),
        ("reasoning", "token", 0),
    ]);
    let value = list_value_event(Some(&resolution), &event).unwrap();
    assert_eq!(value.numerator, 21);
    assert_eq!(value.unvalued.measurements, 3);
    assert_eq!(value.unvalued.tokens, 41);
    assert_eq!(
        value.unvalued.by_reason,
        BTreeMap::from([(UnvaluedReason::NoRate, 2), (UnvaluedReason::NonUsd, 1)])
    );
}

#[test]
fn shared_valuer_repeated_role_measurements_are_counted_once_each() {
    use crate::valuation::{list_value_event, UnvaluedReason};
    let event = shared_event(&[
        ("output", "token", 7),
        ("output", "token", 11),
        ("output", "image", 13),
    ]);
    let value = list_value_event(None, &event).unwrap();
    assert_eq!(value.unvalued.measurements, 3);
    assert_eq!(value.unvalued.tokens, 18);
    assert_eq!(
        value.unvalued.by_reason,
        BTreeMap::from([(UnvaluedReason::NoRate, 3)])
    );
}

#[test]
fn shared_valuer_event_error_discards_value_and_counts_positive_measurements() {
    use crate::valuation::{list_value_event, UnvaluedReason};
    // Inject an arithmetic error with negative lifetime-split write quantities.
    // The image still counts as a failed measurement, never as failed tokens.
    let event = shared_event(&[
        ("input", "token", 7),
        ("cache_write", "token_cache_5m", -i64::MAX),
        ("cache_write", "token_cache_1h", -2),
        ("output", "image", 13),
        ("reasoning", "token", 0),
    ]);
    let value = list_value_event(None, &event).unwrap();
    assert_eq!(value.numerator, 0);
    assert_eq!(value.base_rate_tier_untested_tokens, 0);
    assert_eq!(value.unvalued.measurements, 2);
    assert_eq!(value.unvalued.tokens, 7);
    assert_eq!(
        value.unvalued.by_reason,
        BTreeMap::from([(UnvaluedReason::ValuationError, 2)])
    );
}

#[test]
fn shared_valuer_bundles_keep_base_value_and_untested_counter() {
    use crate::valuation::list_value_event;
    let rates = rates_for(&[("openai", "m")], 3, Some((100, 9)));
    let resolution = rates.models.get(&("openai".into(), "m".into()));
    for producer in ["broca", "goose"] {
        let mut event = shared_event(&[("input", "token", 101), ("output", "token", 11)]);
        event.producer = producer.into();
        let value = list_value_event(resolution, &event).unwrap();
        assert_eq!(value.numerator, 336);
        assert_eq!(value.base_rate_tier_untested_tokens, 112);
        assert_eq!(value.unvalued.measurements, 0);
    }
}

/// The multiplier reads its events with its own query. It must tell a single
/// request of a Goose chat from the chat's total as pricing does.
#[test]
fn multiplier_events_tell_a_goose_request_from_a_chat_total() {
    let mut conn = crate::test_support::conn();
    for (time, producer, reference) in [
        (1, "goose", "chat:1785542400:7"),
        (2, "goose", "chat"),
        (3, "kimi", "chat:1785542400:7"),
    ] {
        let request = serde_json::from_value(serde_json::json!({
            "producer":producer,"producer_lineage":"chat","producer_ref":reference,
            "session":"chat","occurred_at_ms":time,"charge_basis":"unknown","measurements":[]
        }))
        .unwrap();
        crate::ingest::record_event(&mut conn, &request, 1).unwrap();
    }
    let mut single = Vec::new();
    for_events(
        &conn,
        "1",
        &[SqlValue::Integer(0), SqlValue::Integer(10)],
        |event, _| {
            single.push(event.tokens.one_request);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(single, [true, false, false]);
}

#[test]
fn reciprocal_money_ratios_cancel_before_the_product_can_overflow() {
    let ratio = NanoRatio::new(i128::MAX, 2).unwrap();
    let reciprocal = NanoRatio::new(2, i128::MAX).unwrap();
    assert_eq!(ratio.mul(reciprocal).and_then(NanoRatio::round), Ok(1));
}

#[test]
fn subscription_allocation_reuses_a_shared_denominator() {
    let share = NanoRatio::new(1, i128::from(MINUTES_PER_MONTH)).unwrap();
    let shares = ["a", "b", "c", "d", "e"].map(|account| (account.into(), share));
    assert_eq!(allocate_subscription(&shares, 0), Ok(vec![0; 5]));
}

#[test]
fn subscription_allocation_awards_the_nano_to_the_largest_fraction() {
    let shares = [
        ("a".into(), NanoRatio::new(2, 5).unwrap()),
        ("b".into(), NanoRatio::new(1, 2).unwrap()),
    ];
    assert_eq!(allocate_subscription(&shares, 1), Ok(vec![0, 1]));
}
