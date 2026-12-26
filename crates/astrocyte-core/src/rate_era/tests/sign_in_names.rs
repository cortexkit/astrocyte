//! Calls recorded under a subscription's sign-in, a provider name of the app.

use super::*;
use crate::multiplier::resolve_rates;
use crate::test_support::{priced_era, TimelineCatalog};
use serde_json::json;

const DOLLAR: i64 = 1_000_000_000;

fn card(dollars: i64) -> Value {
    json!({"rate.input": [priced_era(0, None, dollars * DOLLAR)]})
}

/// Both ways to read rates give such a call the vendor's price, also when the name
/// ends in a reasoning level or a mode, and say whose price it is.
#[test]
fn a_call_under_a_sign_in_name_gets_the_vendors_price() {
    let catalog = TimelineCatalog::client(&[
        (
            "openai/m-1",
            json!({
                "rate.input": [priced_era(0, None, 2 * DOLLAR)],
                "rate.input.mode.fast": [priced_era(0, None, 6 * DOLLAR)],
            }),
        ),
        ("google/m-2", card(3)),
        ("google/antigravity-m-2", card(4)),
        ("kimi-for-coding/search", card(5)),
    ]);
    let conn = conn();
    let mut names = BTreeSet::new();
    for (provider, model) in [
        ("openai-codex", "m-1"),
        ("openai-codex", "m-1-high"),
        ("openai-codex", "m-1-fast"),
        ("openai-codex", "unlisted"),
        ("google-antigravity", "m-2"),
        ("kimi-for-coding", "search"),
    ] {
        names.insert((provider.to_owned(), model.to_owned()));
        conn.execute(
            "INSERT INTO rate_model(provider,model) VALUES(?1,?2)",
            [provider, model],
        )
        .unwrap();
    }
    prepare(&conn, 1).unwrap();
    for _ in 0..5 {
        for (provider, model) in pending(&conn, 20).unwrap() {
            let fetched = fetch(&catalog, &provider, &model).unwrap();
            publish(&conn, &fetched, 1).unwrap();
        }
    }
    assert!(pending(&conn, 20).unwrap().is_empty());

    let dated = resolve_rates(&catalog, &names, 10).unwrap();
    for (provider, model, dollars, priced_as) in [
        ("openai-codex", "m-1", 2, Some(("openai", "m-1"))),
        ("openai-codex", "m-1-high", 2, Some(("openai", "m-1"))),
        ("openai-codex", "m-1-fast", 6, Some(("openai", "m-1"))),
        ("openai-codex", "unlisted", 0, None),
        (
            "google-antigravity",
            "m-2",
            4,
            Some(("google", "antigravity-m-2")),
        ),
        ("kimi-for-coding", "search", 5, None),
    ] {
        let call = EventTokens {
            producer: "pi".into(),
            provider: provider.into(),
            occurred_at_ms: None,
            model: Some(model.into()),
            mode: None,
            one_request: false,
            roles: vec![(
                "input".into(),
                "token".into(),
                "fixture".into(),
                Some(100),
                Some(0),
            )],
        };
        let cached = resolve(&conn, provider, model, 10).unwrap().unwrap();
        let from_catalog = &dated.models[&(provider.to_owned(), model.to_owned())];
        for rates in [&cached, from_catalog] {
            let value = value_event(Some(rates), &call).unwrap();
            assert_eq!(
                value.numerator,
                100 * i128::from(dollars * DOLLAR),
                "{provider}/{model}"
            );
        }
        if let (ModelResolution::Rates(rates), Some((provider_id, model_id))) = (&cached, priced_as)
        {
            let source = rates.reference_model.as_ref().unwrap();
            assert_eq!(
                (source.provider_id.as_str(), source.model_id.as_str()),
                (provider_id, model_id)
            );
        }
    }
}
