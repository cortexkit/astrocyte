//! Model Runner's recorded attempts at Flex, Spot, Priority and the fast levels.
//! On Fireworks a level is a model id of its own, so the id in the reply proves
//! it, and `served_speed` says so. The other providers report the level.

use super::*;

const DIRECTORY: &str = "tests/vectors/broca-service-levels-1223";

/// The attempts of one sample, as paid calls.
fn attempts(name: &str) -> Vec<Value> {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join(DIRECTORY);
    let body = std::fs::read_to_string(directory.join(name)).unwrap();
    let checksums = std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap();
    let hash = format!("{:x}", Sha256::digest(body.as_bytes()));
    assert!(
        checksums
            .lines()
            .any(|line| line == format!("{hash}  {name}")),
        "{name}"
    );
    let mut attempts = match serde_json::from_str(&body).unwrap() {
        Value::Array(attempts) => attempts,
        attempt => vec![attempt],
    };
    for attempt in &mut attempts {
        attempt["charge_basis"] = json!("metered_api");
    }
    attempts
}

fn priced(attempts: &[Value]) -> SharedState {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "service-levels", 1);
    append_values(&path, attempts);
    let state = test_state();
    drain(&state, &path);
    assert_eq!(set_aside_rows(&state), []);
    let catalog = CatalogClient::connect(Arc::new(RateCatalog {
        fast: true,
        ultrafast: true,
        tiered: false,
    }))
    .unwrap();
    state.install_catalog(Some(catalog)).unwrap();
    crate::refresher::price_unpriced_events(&state, 4000, &AtomicBool::new(false)).unwrap();
    state
}

fn charges(state: &SharedState) -> Vec<(String, Option<i64>)> {
    read_rows(
        state,
        "SELECT role,charge_nanos FROM priced_charge ORDER BY role,charge_key",
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
}

/// Each call has 3 input tokens and 1 output token at 1,000 nanodollars each.
/// Flex and Spot cost half of that, Fast four times and Ultra-fast eight times
/// as much. The catalog has no price for Priority.
#[test]
fn a_reported_level_is_charged_at_its_own_price() {
    for (name, mode, token_nanos) in [
        ("fireworks-flex-attempt.json", "flex", Some(500)),
        ("fireworks-spot-attempt.json", "spot", Some(500)),
        // The reply also carries a level word of the provider's own.
        (
            "fireworks-spot-both-reports-attempt.json",
            "spot",
            Some(500),
        ),
        ("fireworks-ultrafast-attempt.json", "ultrafast", Some(8_000)),
        ("google-flex-attempt.json", "flex", Some(500)),
        ("google-priority-attempt.json", "priority", None),
        ("openai-fast-attempt.json", "fast", Some(4_000)),
        ("openai-flex-attempt.json", "flex", Some(500)),
        ("openai-ultrafast-attempt.json", "ultrafast", Some(8_000)),
    ] {
        let state = priced(&attempts(name));
        assert_eq!(recorded_mode(&state).as_deref(), Some(mode), "{name}");
        assert_eq!(
            charges(&state),
            [
                ("input".to_owned(), token_nanos.map(|nanos| 3 * nanos)),
                ("output".to_owned(), token_nanos),
            ],
            "{name}"
        );
        let explained = charge_explanation(&state);
        assert_eq!(explained["mode"], mode, "{name}");
        assert_eq!(explained["mode_source"], "served", "{name}");
    }
}

/// A level that nobody knows has no price, and it is not Standard either.
#[test]
fn an_unknown_reported_level_has_no_price() {
    let state = priced(&attempts("google-unknown-report-attempt.json"));
    assert_eq!(
        charges(&state),
        [("input".to_owned(), None), ("output".to_owned(), None)]
    );
}

/// Model Runner names no level if nobody chose one, and `service_tier_requested`
/// alone if the chosen level was not sent. Both went out at Standard.
#[test]
fn a_call_without_a_sent_level_counts_at_standard() {
    for chosen in [None, Some("fast")] {
        let mut attempts = attempts("openai-fast-attempt.json");
        let attempt = attempts[0].as_object_mut().unwrap();
        for member in [
            "service_tier_requested",
            "service_tier_applied",
            "service_tier_served",
        ] {
            attempt.remove(member).unwrap();
        }
        attempt["usage_by_model"][0]
            .as_object_mut()
            .unwrap()
            .remove("served_service_tier")
            .unwrap();
        if let Some(chosen) = chosen {
            attempt.insert("service_tier_requested".into(), json!(chosen));
        }
        let state = priced(&attempts);
        assert_eq!(recorded_mode(&state), None, "{chosen:?}");
        assert_eq!(
            charges(&state),
            [
                ("input".to_owned(), Some(3_000)),
                ("output".to_owned(), Some(1_000))
            ],
            "{chosen:?}"
        );
    }
}

/// The first request was refused. The second one was answered by another model
/// id, so nothing proves the discount, and the call counts at Standard.
#[test]
fn a_spot_call_that_another_model_answered_counts_at_standard() {
    let both = attempts("fireworks-spot-retried-attempts.json");
    let total = |attempts: &[Value]| {
        charges(&priced(attempts))
            .iter()
            .map(|(_, nanos)| nanos.unwrap())
            .sum::<i64>()
    };
    assert_eq!(total(&both[..1]), 0);
    assert_eq!(total(&both), 4_000);

    let answered = priced(&both[1..]);
    assert_eq!(recorded_mode(&answered).as_deref(), Some("spot"));
    let explained = charge_explanation(&answered);
    assert_eq!(explained["mode"], "spot");
    assert_eq!(explained["mode_source"], "requested");
}
