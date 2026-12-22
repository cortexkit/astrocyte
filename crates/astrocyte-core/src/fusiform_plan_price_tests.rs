#[test]
fn plan_prices_decodes_pinned_synthetic_quota_pool() {
    use sha2::{Digest, Sha256};

    const PAYLOAD: &[u8] =
        include_bytes!("../test-vectors/fusiform-28bf597d/plan-prices-synthetic-quota-pool.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(PAYLOAD)),
        "869eaeb7b9f22a16a18c1b6b5b82973df9ae3103a2afbb14a1773e1c8bfc09a2"
    );
    let response: PlanPricesResponse = serde_json::from_slice(PAYLOAD).unwrap();
    assert_eq!(response.resolved_at_ms, -1);
    let [pool] = response.quota_pools.as_slice() else {
        panic!("expected one quota pool, got {:?}", response.quota_pools);
    };
    assert_eq!(pool.provider_id, "google");
    assert_eq!(pool.pool_id, "Weekly");
    assert_eq!(pool.models, ["google/antigravity-gemini-4-hydrogen"]);
    assert_eq!(pool.established_at_ms, 1000);
}

#[test]
fn fusiform_071_curated_plan_prices_keep_allegro_fee_without_credit_rate() {
    use sha2::{Digest, Sha256};

    const PAYLOAD: &[u8] =
        include_bytes!("../test-vectors/fusiform-protocol-0.71.0/plan-prices.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(PAYLOAD)),
        "6e46f10cdf2953dedd8ca192e7fdb6cb72b1be9ac40148e56d04d985195f7c70"
    );

    struct CapturedPlanPrices;
    impl PlanPriceSource for CapturedPlanPrices {
        fn plan_prices(
            &self,
            request: PlanPricesRequest,
        ) -> Result<PlanPricesResponse, CatalogCallError> {
            assert_eq!(request.provider_id, None);
            // Decode the entire reply as the transport does, so a service tier
            // without a purchased-credit rate cannot erase every plan fee.
            serde_json::from_slice(PAYLOAD).map_err(|error| CatalogCallError {
                code: "undecodable".into(),
                message: format!("fusiform plan.prices result: {error}"),
            })
        }
    }

    let raw: Value = serde_json::from_slice(PAYLOAD).unwrap();
    assert_eq!(raw["prices"].as_array().unwrap().len(), 13);
    let allegro = raw["prices"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["provider_id"] == "kimi-code-plan-global" && row["tier"] == "allegro")
        .unwrap();
    let fast = &allegro["service_tiers"]["tiers"][0];
    assert_eq!(fast["tier"], "fast");
    assert_eq!(
        fast["included_usage_rate"],
        json!({"units": 2, "exponent": 0})
    );
    assert!(fast.get("credit_rate").is_none());

    let conn = conn();
    fixture_vault_plan(&conn, "kimi-code-plan-global/allegro");
    fixture_pool_schema_at_genesis(&conn);
    let start = 1_795_000_000_000_i64.div_euclid(HOUR_MS) * HOUR_MS;
    let end = start + DAY;
    // A reading every ten minutes keeps the whole day covered: the multiplier
    // drops quota used across a long gap between readings, even when the plan
    // fee is known, and this test needs the day measured.
    for step in 0_i64..=144 {
        let at_ms = start + step * 600_000;
        let used = if at_ms == end { 10 } else { 0 };
        conn.execute(
            "INSERT INTO window_sample (provider, account_ref, pool_key, fetched_at_instant,
                 used_percent, resets_at, window_minutes, source, model_scope)
             VALUES ('kimi-code-plan-global', 'acct', 'primary', ?1, ?2,
                 '2026-12-01T00:00:00Z', 10080, 'vault', 'all')",
            params![at_ms * NANOS_PER_MS, used],
        )
        .unwrap();
    }
    let tx = conn.unchecked_transaction().unwrap();
    let day = pools::capture_pool_day(&tx, "kimi-code-plan-global", start, end).unwrap();
    tx.commit().unwrap();
    let prices = CapturedPlanPrices
        .plan_prices(PlanPricesRequest {
            provider_id: None,
            at_ms: Some(end),
        })
        .expect("all curated plan prices decode even when a service tier has no credit rate");
    let planned = pools::plan_pools(&day.readings, &prices.quota_pools);
    let observation = pools::compute_pool_observations(
        &day,
        &planned,
        &ResolvedRates::default(),
        &Default::default(),
        &prices,
        end,
    )
    .unwrap()
    .remove(0);
    let [used] = observation.plan_prices.as_slice() else {
        panic!("expected one plan fee")
    };
    assert_eq!(used.source.as_deref(), Some("fusiform"));
    assert_eq!(used.monthly_nanos, Some(99_000_000_000));
    assert_eq!(used.unpriceable_reason, None);
    assert!(!used.plan_price_overdue);

    // The monthly $99 fee still funds the weekly quota and one day's paid
    // share. An unstated purchased-credit rate is neither zero nor a fee.
    assert_eq!(observation.subscription_nanos, 2_310_000_000);
    assert_eq!(observation.fee_paid_nanos, 3_300_000_000);
    assert_eq!(observation.accounts_included.len(), 1);
    assert!(observation.accounts_excluded.is_empty());
}

/// fusiform-protocol 0.90.0 adds per-model speed tiers (`service_tier_models`)
/// to `plan.prices`. Astrocyte reads no speed-tier data, but it decodes the
/// whole reply strictly, so every served shape must still decode: before the
/// new list existed, with it, and the full curated catalog with quota pools.
#[test]
fn fusiform_090_plan_prices_decode_with_and_without_model_speed_tiers() {
    use sha2::{Digest, Sha256};

    const CASES: [(&[u8], &str, usize, usize); 4] = [
        (
            include_bytes!(
                "../test-vectors/fusiform-protocol-0.90.0/plan-prices-before-model-speed-tiers.json"
            ),
            "92906b75dd0a3ff2597c51b7d0183fae0d64f0ce4850aca35f79567c60138cb4",
            5,
            0,
        ),
        (
            include_bytes!(
                "../test-vectors/fusiform-protocol-0.90.0/plan-prices-current-model-speed-tiers.json"
            ),
            "ddfebfcd66f593d1a63fd40ca35c659389ce2d63fae72840360b64833cbd35b6",
            5,
            0,
        ),
        (
            include_bytes!(
                "../test-vectors/fusiform-protocol-0.90.0/plan-prices-pro-200-sol-ultrafast.json"
            ),
            "ed7a217cb3897c3336d12ce8ba6a5da55cbbac77e77f6174f765c51ac1158dc6",
            5,
            0,
        ),
        (
            include_bytes!(
                "../test-vectors/fusiform-protocol-0.90.0/plan-prices-every-curated-row.json"
            ),
            "9276e58ccf9ebbaeb157f05941c76714294930f35d42d09b78321dde00420932",
            14,
            8,
        ),
    ];
    for (payload, digest, prices, pools) in CASES {
        assert_eq!(format!("{:x}", Sha256::digest(payload)), digest);
        let response: PlanPricesResponse = serde_json::from_slice(payload).unwrap();
        assert_eq!(response.prices.len(), prices, "{digest}");
        assert_eq!(response.quota_pools.len(), pools, "{digest}");
    }
}

/// Fusiform adds the vendor's plan name (`name`) and the catalog's provider
/// name (`provider_name`) to `plan.prices` rows. Astrocyte prices plans by key
/// and ignores display names, but it decodes the whole reply, so a reply that
/// carries them must still decode on the pinned protocol.
#[test]
fn fusiform_plan_prices_with_plan_names_decode() {
    use sha2::{Digest, Sha256};

    const CASES: [(&[u8], &str, usize, usize); 2] = [
        (
            include_bytes!("../test-vectors/fusiform-plan-names-1203/all-providers.json"),
            "340791dff7bf898670b089fbce7e70601a7ef26ad9b360b9b0e7445d73f3e007",
            14,
            7,
        ),
        (
            include_bytes!("../test-vectors/fusiform-plan-names-1203/anthropic.json"),
            "6167ec2685389604f48da56c7fbe98f29489e32a885d6ebc45cc72bd4fa96f7b",
            3,
            1,
        ),
    ];
    for (payload, digest, prices, pools) in CASES {
        assert_eq!(format!("{:x}", Sha256::digest(payload)), digest);
        let response: PlanPricesResponse = serde_json::from_slice(payload).unwrap();
        assert_eq!(response.prices.len(), prices, "{digest}");
        assert_eq!(response.quota_pools.len(), pools, "{digest}");
    }
}

const CHARGE_BASIS_CURRENT: &[u8] =
    include_bytes!("../test-vectors/fusiform-charge-basis-v1/current.json");

// Filename, exact response bytes, and the basis in force for ChatGPT Plus.
const CHARGE_BASIS_CASES: [(&str, &[u8], Option<&str>); 4] = [
    (
        "current.json",
        CHARGE_BASIS_CURRENT,
        Some("subscription_included"),
    ),
    (
        "before-entries.json",
        include_bytes!("../test-vectors/fusiform-charge-basis-v1/before-entries.json"),
        None,
    ),
    (
        "synthetic-before-transition.json",
        include_bytes!("../test-vectors/fusiform-charge-basis-v1/synthetic-before-transition.json"),
        Some("metered_api"),
    ),
    (
        "synthetic-at-transition.json",
        include_bytes!("../test-vectors/fusiform-charge-basis-v1/synthetic-at-transition.json"),
        Some("subscription_included"),
    ),
];

fn charge_basis_plan_index(wire: &Value, provider_id: &str, tier: &str) -> usize {
    wire["prices"]
        .as_array()
        .unwrap()
        .iter()
        .position(|row| row["provider_id"] == provider_id && row["tier"] == tier)
        .unwrap_or_else(|| panic!("expected a plan row for {provider_id}/{tier}"))
}

#[test]
fn fusiform_charge_basis_replies_preserve_multiplier_and_vault_plan_reads() {
    use sha2::{Digest, Sha256};

    const CHECKSUMS: &str = include_str!("../test-vectors/fusiform-charge-basis-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(CHECKSUMS)),
        "e904b14ddf41f3ad96c022d9a530552396bc9c5c7fd0acf11c567611a71db465"
    );
    let checksums: BTreeMap<_, _> = CHECKSUMS
        .lines()
        .map(|line| {
            let (digest, name) = line.split_once("  ").unwrap();
            (name, digest)
        })
        .collect();
    assert_eq!(checksums.len(), CHARGE_BASIS_CASES.len());

    let conn = conn();
    fixture_vault_plan(&conn, "openai/plus");
    fixture_pool_schema_at_genesis(&conn);
    let start = 1_796_947_200_000;
    let end = start + DAY;
    // Sample every ten minutes so the pool measures the day's quota change
    // rather than discarding it as a gap between readings.
    for step in 0_i64..=144 {
        let at_ms = start + step * 600_000;
        let used = if at_ms == end { 10 } else { 0 };
        conn.execute(
            "INSERT INTO window_sample (provider, account_ref, pool_key, fetched_at_instant,
                 used_percent, resets_at, window_minutes, source, model_scope, api_provider)
             VALUES ('codex', 'acct', 'primary', ?1, ?2,
                 '2026-12-15T00:00:00Z', 10080, 'vault', 'all', 'openai')",
            params![at_ms * NANOS_PER_MS, used],
        )
        .unwrap();
    }
    account_event(
        &conn,
        "call",
        "codex",
        "openai",
        "gpt-test",
        "subscription_included",
        start + HOUR_MS,
        &[("input", "fixture", 1_000_000)],
    );
    let tx = conn.unchecked_transaction().unwrap();
    let day = pools::capture_pool_day(&tx, "codex", start, end).unwrap();
    let vault_plans = crate::vault_plan::at(&tx, end).unwrap();
    tx.commit().unwrap();

    let rates = rates_for(&[("openai", "gpt-test")], TEN_PER_M, None);
    let observe = |prices: &PlanPricesResponse| {
        let planned = pools::plan_pools(&day.readings, &prices.quota_pools);
        pools::compute_pool_observations(&day, &planned, &rates, &Default::default(), prices, end)
            .unwrap()
    };
    let reconcile = |prices: &PlanPricesResponse| {
        use crate::subscription::{plan_in_force, PlanLedger};

        let tx = conn.unchecked_transaction().unwrap();
        let diagnostics = crate::vault_plan::prepare_reconciliation(
            &tx,
            &vault_plans,
            &BTreeMap::new(),
            prices,
            end,
        )
        .unwrap()
        .apply_in_tx(&tx)
        .unwrap();
        let plan = plan_in_force(&tx, PlanLedger::Credential, "openai", "fixture-acct", end)
            .unwrap()
            .expect("opened the vault plan from the catalog price");
        tx.rollback().unwrap();
        (plan, diagnostics)
    };

    for (name, payload, expected_plus_basis) in CHARGE_BASIS_CASES {
        assert_eq!(
            format!("{:x}", Sha256::digest(payload)),
            checksums[name],
            "{name}"
        );
        let mut wire: Value = serde_json::from_slice(payload).unwrap();
        let prices: PlanPricesResponse = serde_json::from_value(wire.clone()).unwrap();
        assert!(prices.plan_charge_basis.is_empty(), "{name}");
        // Check the round trip so silently discarding an unknown member cannot
        // count as decoding it.
        let decoded = serde_json::to_value(&prices).unwrap();
        let plus = charge_basis_plan_index(&decoded, "openai", "plus");
        assert_eq!(
            decoded["prices"][plus].get("charge_basis").cloned(),
            expected_plus_basis.map(Value::from),
            "{name}: decoded reply must retain the per-plan charge basis"
        );
        if name == "current.json" {
            let free = charge_basis_plan_index(&decoded, "ollama-cloud", "free");
            assert!(decoded["prices"][free].get("charge_basis").is_none());
        }
        assert_eq!(
            decoded["charge_basis"], wire["charge_basis"],
            "{name}: decoded reply must retain the charge-basis list"
        );

        let observations = observe(&prices);
        let reconciliation = reconcile(&prices);
        for row in wire["prices"].as_array_mut().unwrap() {
            row.as_object_mut().unwrap().remove("charge_basis");
        }
        let without_plan_basis: PlanPricesResponse = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(
            observations,
            observe(&without_plan_basis),
            "{name}: without per-plan basis"
        );
        assert_eq!(
            reconciliation,
            reconcile(&without_plan_basis),
            "{name}: without per-plan basis"
        );

        wire.as_object_mut()
            .unwrap()
            .remove("charge_basis")
            .unwrap();
        let legacy: PlanPricesResponse = serde_json::from_value(wire).unwrap();
        assert_eq!(
            observations,
            observe(&legacy),
            "{name}: without charge-basis fields"
        );
        assert_eq!(
            reconciliation,
            reconcile(&legacy),
            "{name}: without charge-basis fields"
        );
        let [observation] = observations.as_slice() else {
            panic!("{name}: expected one measured pool");
        };
        let [price] = observation.plan_prices.as_slice() else {
            panic!("{name}: expected one plan price");
        };
        assert_eq!(price.monthly_nanos, Some(20_000_000_000));
        assert_eq!(observation.api_nanos, TEN_PER_M, "{name}");
        assert!(observation.subscription_nanos > 0, "{name}");
        assert!(observation.fee_paid_nanos > 0, "{name}");
        assert!(
            observation.multiplier.is_some_and(|ratio| ratio > 0.0),
            "{name}"
        );

        let (plan, _) = reconciliation;
        assert_eq!(plan.plan_name, "openai/plus");
        assert_eq!(plan.recurring_cost_nanos().unwrap(), 20_000_000_000);
    }
}

#[test]
fn fusiform_charge_basis_unknown_auth_method_and_basis_decode() {
    let mut wire: Value = serde_json::from_slice(CHARGE_BASIS_CURRENT).unwrap();
    wire["charge_basis"][0]["auth_method"] = json!("future_sign_in");
    wire["charge_basis"][0]["basis"] = json!("future_billing_basis");
    let plus = charge_basis_plan_index(&wire, "openai", "plus");
    wire["prices"][plus]["charge_basis"] = json!("future_plan_basis");
    let prices: PlanPricesResponse = serde_json::from_value(wire.clone()).unwrap();
    let decoded = serde_json::to_value(prices).unwrap();
    assert_eq!(decoded["charge_basis"], wire["charge_basis"]);
    assert_eq!(
        decoded["prices"][plus]["charge_basis"],
        wire["prices"][plus]["charge_basis"]
    );
}

#[test]
fn fusiform_charge_basis_v2_samples_preserve_plan_timelines() {
    use crate::{charge_basis::ChargeBasisFacts, fact::ChargeBasis};
    use sha2::{Digest, Sha256};

    const CHECKSUMS: &str = include_str!("../test-vectors/fusiform-charge-basis-v2/SHA256SUMS");
    const CASES: [(&str, &[u8], Option<ChargeBasis>); 4] = [
        (
            "before-entries.json",
            include_bytes!("../test-vectors/fusiform-charge-basis-v2/before-entries.json"),
            None,
        ),
        (
            "current.json",
            include_bytes!("../test-vectors/fusiform-charge-basis-v2/current.json"),
            Some(ChargeBasis::SubscriptionIncluded),
        ),
        (
            "synthetic-at-transition.json",
            include_bytes!("../test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"),
            Some(ChargeBasis::SubscriptionIncluded),
        ),
        (
            "synthetic-before-transition.json",
            include_bytes!(
                "../test-vectors/fusiform-charge-basis-v2/synthetic-before-transition.json"
            ),
            Some(ChargeBasis::MeteredApi),
        ),
    ];
    assert_eq!(
        format!("{:x}", Sha256::digest(CHECKSUMS)),
        "7b62401e70ae12cf26f269a9ed5f4f28727b69b107e6b7c769aceab4ad7ed847"
    );
    assert_eq!(CHECKSUMS.lines().count(), CASES.len());
    for (name, payload, expected_basis) in CASES {
        let expected_checksum = format!("{:x}  {name}", Sha256::digest(payload));
        assert!(CHECKSUMS.lines().any(|line| line == expected_checksum));
        let wire: Value = serde_json::from_slice(payload).unwrap();
        let prices: PlanPricesResponse = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(
            serde_json::to_value(&prices).unwrap()["plan_charge_basis"],
            wire["plan_charge_basis"],
            "{name}"
        );
        let at_ms = prices.resolved_at_ms;
        let facts = ChargeBasisFacts::from_catalog(prices).unwrap();
        assert_eq!(
            facts.plan_at("openai", "plus", at_ms),
            expected_basis,
            "{name}"
        );
    }
}
