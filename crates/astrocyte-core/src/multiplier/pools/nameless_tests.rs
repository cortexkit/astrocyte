//! Calls that name neither an account nor a sign-in, as an app outside CortexKit
//! records them. The quota readings hold their use, but nobody can say whose.
use super::*;

const BUSY_HOURS: i64 = 10;

/// A call without an account or a sign-in, and with a price for `other`.
fn nameless(conn: &Connection, id: &str, (provider, model): (&str, Option<&str>), at: i64) {
    super::super::call_tests::call_from(
        conn,
        id,
        "pi",
        (Some(provider), model),
        (None, None, None),
        (at, "unknown"),
    );
}

fn day_rows(conn: &Connection) -> Vec<Observation> {
    rows(
        &capture_day(conn),
        &prices(Vec::new()),
        &PoolModelIdentities::default(),
    )
}

#[test]
fn a_plan_that_a_terminal_uses_too_has_too_few_clean_hours() {
    let conn = fixture();
    // Three days with ten clean hours each. The counter moves during each gap
    // between them, so the gap's hours aren't clean.
    for day in 0..3 {
        for step in 0..=BUSY_HOURS * 6 {
            counter_sample(
                &conn,
                ACCOUNT,
                "secondary",
                (
                    START + day * DAY + step * STEP,
                    day * (BUSY_HOURS + 1) + step / 6,
                ),
                (WEEK, ALL),
            );
        }
    }
    let hours: Vec<i64> = (0..3)
        .flat_map(|day| (0..BUSY_HOURS).map(move |hour| START + day * DAY + hour * HOUR_MS))
        .collect();
    for at in &hours {
        event(
            &conn,
            &format!("named-{at}"),
            "other",
            Some(ACCOUNT),
            at + 1,
        );
    }
    let measure = || {
        let tx = conn.unchecked_transaction().unwrap();
        let capture = capture_pool_day(&tx, PROVIDER, START, START + 3 * DAY).unwrap();
        rows(
            &capture,
            &prices(Vec::new()),
            &PoolModelIdentities::default(),
        )
        .remove(0)
    };
    let alone = measure();
    assert!(alone.routing_eligible, "{:?}", alone.eligibility_reasons);
    assert_eq!(json!(alone.clean_hours_share), json!(30.0 / 72.0));
    assert_eq!(alone.outside_hours, Some(0));

    // Recorded plan coverage and a named account do not make an unmanaged call
    // part of the managed pool, and they do not veto its quota reading.
    super::super::call_tests::call_from(
        &conn,
        "named-outside",
        "pi",
        (Some(CATALOG_PROVIDER), Some("other")),
        (Some(ACCOUNT.1), None, None),
        (hours[0] + 2, "subscription_included"),
    );
    assert_eq!(measure(), alone);

    for at in &hours[..25] {
        nameless(
            &conn,
            &format!("terminal-{at}"),
            (CATALOG_PROVIDER, Some("other")),
            at + 2,
        );
    }
    let shared = measure();
    assert!(!shared.routing_eligible);
    assert!(shared
        .eligibility_reasons
        .contains(&"insufficient_clean_hours".into()));
    assert_eq!(shared.outside_hours, Some(25));
    assert_eq!(json!(shared.clean_hours_share), json!(5.0 / 72.0));
    assert_eq!(json!(shared.unpriced_share), json!(25.0 / 72.0));
    assert_eq!(json!(shared.delta_percent), json!(5.0));
    assert_eq!(shared.api_nanos, alone.api_nanos / 6);
    // The fee ratio never claimed to know all use.
    assert_eq!(shared.fee_api_nanos, alone.fee_api_nanos);
    assert_eq!(shared.fee_multiplier, alone.fee_multiplier);
}

#[test]
fn a_nameless_call_takes_its_hour_from_every_login_of_its_provider_only() {
    let conn = fixture();
    let elsewhere = (PlanLedger::Account, "elsewhere");
    vault_plan(&conn, TWO, Some(PLAN), 0);
    vault_plan(&conn, elsewhere, Some("openai/pro"), 0);
    for login in [ACCOUNT, TWO, elsewhere] {
        counter(&conn, login, "secondary", ALL, 1);
    }
    conn.execute(
        "UPDATE window_sample SET api_provider='openai' WHERE account_ref=?1",
        [elsewhere.1],
    )
    .unwrap();
    let mut served = prices(Vec::new());
    let other_plan = PlanPriceWire {
        provider_id: "openai".into(),
        tier: "pro".into(),
        ..served.prices[0].clone()
    };
    served.prices.push(other_plan);
    let identities = PoolModelIdentities::default();
    let before = rows(&capture_day(&conn), &served, &identities);
    assert_eq!(before.len(), 2);
    assert_eq!(before[1].plan.as_deref(), Some("openai/pro"));
    assert_eq!(json!(before[0].delta_percent), json!(24.0));
    assert_eq!(json!(before[1].delta_percent), json!(12.0));

    // Also without a model: this limit covers all of them.
    nameless(&conn, "terminal", (CATALOG_PROVIDER, None), START + 1);
    let after = rows(&capture_day(&conn), &served, &identities);
    assert_eq!(after[0].outside_hours, Some(2));
    assert_eq!(json!(after[0].delta_percent), json!(12.0));
    assert_eq!(json!(after[0].clean_hours_share), json!(2.0 / 48.0));
    assert_eq!(json!(after[0].unpriced_share), json!(2.0 / 48.0));
    assert_eq!(after[1], before[1]);
}

#[test]
fn a_limit_on_some_models_loses_only_the_hours_of_nameless_calls_of_these_models() {
    let conn = fixture();
    counter(&conn, ACCOUNT, FABLE, SUBSET, 1);
    let served = prices(vec![list(CATALOG_PROVIDER, "Fable", &["anthropic/fable"])]);
    let mut identities = PoolModelIdentities::default();
    for (model, via_fallback) in [("fable", false), ("fable-low", true)] {
        identities.record(
            CATALOG_PROVIDER,
            model,
            CATALOG_PROVIDER,
            "fable",
            via_fallback,
        );
    }
    identities.record(CATALOG_PROVIDER, "other", CATALOG_PROVIDER, "other", false);
    let before = rows(&capture_day(&conn), &served, &identities);
    assert_eq!(before[0].outside_hours, Some(0));

    nameless(&conn, "other", (CATALOG_PROVIDER, Some("other")), START + 1);
    nameless(&conn, "no-model", (CATALOG_PROVIDER, None), START + 1);
    nameless(&conn, "elsewhere", ("openai-codex", Some("gpt")), START + 1);
    assert_eq!(rows(&capture_day(&conn), &served, &identities), before);

    nameless(
        &conn,
        "own",
        (CATALOG_PROVIDER, Some("fable-low")),
        START + 1,
    );
    let day = capture_day(&conn);
    let after = rows(&day, &served, &identities);
    assert_eq!(after[0].outside_hours, Some(1));
    assert_eq!(json!(after[0].delta_percent), json!(6.0));
    assert_eq!(after[0].pool_member_models, Some(Vec::new()));
    // The catalog is asked about the models of this provider alone.
    assert_eq!(
        day.models_for_subsets(&plan_pools(&day.readings, &served.quota_pools), &[]),
        BTreeSet::from([
            (CATALOG_PROVIDER.into(), "fable-low".into()),
            (CATALOG_PROVIDER.into(), "other".into()),
        ])
    );
}

#[test]
fn a_nameless_call_counts_for_the_provider_behind_an_apps_sign_in_name() {
    for (recorded, provider) in [
        ("openai", "openai"),
        ("openai-codex", "openai"),
        ("chatgpt_codex", "openai"),
        ("kimi-coding", "kimi-code-plan-global"),
        ("kimi-code", "kimi-code-plan-global"),
        ("kimi-for-coding", "kimi-code-plan-global"),
        ("xai-oauth", "xai"),
        ("google-antigravity", "google"),
        ("antigravity", "google"),
        ("google-gemini-cli", "google"),
    ] {
        let conn = fixture();
        vault_plan(&conn, TWO, Some(&format!("{provider}/max")), 0);
        counter(&conn, TWO, "secondary", ALL, 1);
        counter(&conn, TWO, FABLE, SUBSET, 1);
        // Without a stated provider, the plan's key names it.
        conn.execute(
            "UPDATE window_sample SET api_provider=CASE pool_key WHEN 'secondary' THEN NULL ELSE ?1 END",
            [provider],
        )
        .unwrap();
        // The catalog marks the models that Google serves to Antigravity.
        let model = if recorded.ends_with("antigravity") {
            format!("{provider}/antigravity-m")
        } else {
            format!("{provider}/m")
        };
        let mut served = prices(vec![list(provider, "Fable", &[&model])]);
        for price in &mut served.prices {
            price.provider_id = provider.into();
        }
        nameless(&conn, "terminal", (recorded, Some("m")), START + 1);
        nameless(
            &conn,
            "another",
            ("mistral", Some("m")),
            START + HOUR_MS + 1,
        );
        let rows = rows(
            &capture_day(&conn),
            &served,
            &PoolModelIdentities::default(),
        );
        assert_eq!(rows.len(), 2, "{recorded}");
        for row in rows {
            assert_eq!(
                row.outside_hours,
                Some(1),
                "{recorded}: {}",
                row.window_pool_key
            );
        }
    }
}

#[test]
fn a_call_that_names_somebody_without_a_plan_or_pays_per_use_changes_nothing() {
    let conn = fixture();
    counter(&conn, ACCOUNT, "secondary", ALL, 1);
    event(&conn, "named", "other", Some(ACCOUNT), START + 1);
    let before = day_rows(&conn);
    for (id, names, basis) in [
        ("account", (Some("planless"), None, None), "unknown"),
        ("sign-in", (None, None, Some("planless")), "unknown"),
        ("paid", (None, None, None), "metered_api"),
    ] {
        call(
            &conn,
            id,
            (Some(CATALOG_PROVIDER), Some("other")),
            names,
            (START + 2, basis),
        );
    }
    assert_eq!(day_rows(&conn), before);
}

#[test]
fn the_measurements_of_nameless_calls_are_not_read() {
    use crate::multiplier::{fleet::read_multiplier_hours, DECODED_ROLES};

    let conn = fixture();
    counter(&conn, ACCOUNT, "secondary", ALL, 1);
    event(&conn, "named", "other", Some(ACCOUNT), START + 1);
    for minute in 1..=2 {
        nameless(
            &conn,
            &format!("terminal-{minute}"),
            (CATALOG_PROVIDER, Some("other")),
            START + minute * 60_000,
        );
    }
    let decoded = || DECODED_ROLES.with(|count| count.replace(0));
    decoded();
    let day = capture_day(&conn);
    assert_eq!(decoded(), 1);

    let request = day.readings.multiplier_hours_request(SNAPSHOT);
    let tx = conn.unchecked_transaction().unwrap();
    let reply = read_multiplier_hours(&tx, &request, END).unwrap();
    assert_eq!(decoded(), 1);
    assert_eq!(reply.slices.len(), 2);
}
