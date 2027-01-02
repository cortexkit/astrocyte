use super::*;
use sha2::{Digest, Sha256};

const KEY: &str = "apikey:openai:fixture";
const OCCURRED_AT: i64 = 1_797_206_401_000;

struct Catalog;

impl PlanPriceSource for Catalog {
    fn plan_prices(&self, _: PlanPricesRequest) -> Result<PlanPricesResponse, CatalogCallError> {
        Ok(serde_json::from_value(json!({
            "resolved_at_ms": OCCURRED_AT, "prices": [], "tier_vocabulary":"vendor",
            "unit_policy":"list", "quota_pools":[], "service_tier_models":[],
            "charge_basis": [{"provider_id":"openai", "auth_method":"apikey",
                "basis":"metered_api", "established_at_ms":1,
                "source":{"ref":"https://example.invalid/pair","quote":"Billed by token"}}],
            "plan_charge_basis": [{"provider_id":"openai", "tier":"plus",
                "basis":"subscription_included", "established_at_ms":1,
                "source":{"ref":"https://example.invalid/plan","quote":"Included in Plus"}}]
        }))
        .unwrap())
    }
}

fn vault_listing(id: &str, tier: Option<&str>, basis: Option<&str>, source: Option<&str>) -> Value {
    let mut reply = listing(&["openai"], tier, Some(1));
    let row = &mut reply["result"]["credentials"][0];
    row["id"] = json!(id);
    row["type"] = json!("apikey");
    if let Some(basis) = basis {
        row["charge_basis"] = json!(basis);
    }
    if let Some(source) = source {
        row["charge_basis_source"] = json!(source);
    }
    reply
}

fn apply(stage: &mut Stage, state: &SharedState, reply: Value) {
    let listing = decode_listing(reply, OCCURRED_AT).unwrap();
    stage.reader.snapshots.lock().unwrap().push(Ok(listing));
    stage.tick(state, None, OCCURRED_AT);
}

fn record(state: &SharedState, reference: &str, key: &str) -> String {
    ops::dispatch(
        state,
        ops::OP_EVENT_INGEST,
        json!({
            "producer":"pushed-fixture", "producer_ref":reference,
            "provider":"openai", "model":"fixture", "auth_selection":key,
            "occurred_at_ms":OCCURRED_AT, "charge_basis":"metered_api",
            "measurements":[{"role":"input", "unit":"token", "kind":"raw",
                "source":"usage", "quantity_units":1, "quantity_exponent":0}]
        }),
    )
    .unwrap()["event_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn assert_decision(state: &SharedState, id: &str, producer: &str, basis: &str, source: &str) {
    let stored: (String, String, String, String) = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT d.producer_basis,e.charge_basis,d.decided_basis,d.source
                   FROM usage_event e JOIN charge_basis_decision d USING(event_key)
                  WHERE e.event_id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(
        (
            stored.0.as_str(),
            stored.1.as_str(),
            stored.2.as_str(),
            stored.3.as_str()
        ),
        (producer, basis, basis, source)
    );
}

#[test]
fn vault_charge_basis_override_wins_over_metered_catalog_pair() {
    let state = test_state();
    state.refresh_charge_basis(&Catalog, 1).unwrap();
    assert_eq!(
        state
            .charge_basis_cache()
            .snapshot()
            .unwrap()
            .1
            .pair_at("openai", "apikey", OCCURRED_AT),
        Some(astrocyte_core::fact::ChargeBasis::MeteredApi)
    );
    apply(
        &mut stage(),
        &state,
        vault_listing(KEY, None, Some("subscription_included"), Some("override")),
    );
    let id = record(&state, "overridden", KEY);
    assert_decision(
        &state,
        &id,
        "metered_api",
        "subscription_included",
        "vault:override",
    );
}

fn assert_listing_decision(reply: Value, key: &str, basis: &str, source: &str) {
    let state = test_state();
    state.refresh_charge_basis(&Catalog, 1).unwrap();
    apply(&mut stage(), &state, reply);
    let id = record(&state, "call", key);
    assert_decision(&state, &id, "metered_api", basis, source);
}

/// A person's own model server is in the listing without an account or a plan, and
/// the catalog has no charge basis for its provider. Its calls are pay-per-use, with
/// and without a key, because the Vault says so.
#[test]
fn vault_charge_basis_of_an_own_model_server_makes_its_calls_metered() {
    for has_key in [true, false] {
        let id = "apikey:own-7k2m9x";
        let mut reply = vault_listing(id, None, Some("metered_api"), Some("method"));
        let row = reply["result"]["credentials"][0].as_object_mut().unwrap();
        row.remove("account_id");
        row["categories"] = json!(["own-endpoint"]);
        row["provider_ids"] = json!(["own-7k2m9x"]);
        row["auth_method"] = json!("endpoint");
        row.insert(
            "endpoint".into(),
            json!({"name":"Box","base_url":"http://127.0.0.1:11434/v1","has_key":has_key}),
        );
        let state = test_state();
        state.refresh_charge_basis(&Catalog, 1).unwrap();
        apply(&mut stage(), &state, reply);
        let call = ops::dispatch(
            &state,
            ops::OP_EVENT_INGEST,
            json!({
                "producer":"pushed-fixture", "producer_ref":"own",
                "provider":"own-7k2m9x", "model":"small", "auth_selection":id,
                "occurred_at_ms":OCCURRED_AT,
                "measurements":[{"role":"input", "unit":"token", "kind":"raw",
                    "source":"usage", "quantity_units":1, "quantity_exponent":0}]
            }),
        )
        .unwrap();
        let call = call["event_id"].as_str().unwrap();
        assert_decision(&state, call, "unknown", "metered_api", "vault:method");
    }
}

#[test]
fn vault_charge_basis_plan_wins_over_metered_catalog_pair() {
    assert_listing_decision(
        vault_listing(KEY, None, Some("subscription_included"), Some("plan")),
        KEY,
        "subscription_included",
        "vault:plan",
    );
}

#[test]
fn vault_charge_basis_method_wins_over_catalog_plan() {
    assert_listing_decision(
        vault_listing(KEY, Some("plus"), Some("metered_api"), Some("method")),
        KEY,
        "metered_api",
        "vault:method",
    );
}

#[test]
fn vault_charge_basis_without_members_uses_catalog_plan() {
    assert_listing_decision(
        vault_listing(KEY, Some("plus"), None, None),
        KEY,
        "subscription_included",
        "catalog:plan:openai/plus",
    );
}

#[test]
fn vault_charge_basis_without_members_or_matching_plan_uses_catalog_pair() {
    assert_listing_decision(
        vault_listing(KEY, Some("unlisted"), None, None),
        KEY,
        "metered_api",
        "catalog:pair",
    );
}

#[test]
fn vault_charge_basis_omitted_credential_uses_catalog_pair() {
    assert_listing_decision(
        vault_listing(
            "apikey:openai:other",
            Some("plus"),
            Some("subscription_included"),
            Some("override"),
        ),
        KEY,
        "metered_api",
        "catalog:pair",
    );
}

#[test]
fn vault_charge_basis_without_any_matching_fact_is_unknown() {
    assert_listing_decision(
        vault_listing(KEY, None, None, None),
        "oauth:openai:unlisted",
        "unknown",
        "none",
    );
}

/// Somebody saves a key, says that he pays per use, and starts his first chat. The
/// next full tick can be half a minute away. A failed read before the listing stays
/// quiet, and one without a listing waits for the tick.
#[test]
fn vault_listing_decides_the_first_call_of_a_new_key_before_the_next_full_tick() {
    let state = test_state();
    state.refresh_charge_basis(&Catalog, 1).unwrap();
    let mut stage = stage();
    apply(&mut stage, &state, vault_listing(KEY, None, None, None));
    let new = "apikey:new-provider:mine";
    let (_listening, problems) = crate::test_support::listen_to_problems();
    let waiting = Arc::clone(&stage.reader.snapshots);
    waiting.lock().unwrap().push(Err("vault_starting".into()));
    stage.between_ticks(&state, None, OCCURRED_AT);
    assert_eq!(waiting.lock().unwrap().len(), 1);

    let reply = vault_listing(new, None, Some("metered_api"), Some("override"));
    let listing = decode_listing(reply, OCCURRED_AT).unwrap();
    waiting.lock().unwrap().push(Ok(listing));
    stage.between_ticks(&state, None, OCCURRED_AT);
    assert!(waiting.lock().unwrap().is_empty());
    let id = record(&state, "first", new);
    assert_decision(&state, &id, "metered_api", "metered_api", "vault:override");
    assert!(problems.lock().unwrap().is_empty());
}

#[test]
fn vault_charge_basis_cold_cache_keeps_producer_basis_without_vault_answer() {
    let state = test_state();
    apply(&mut stage(), &state, vault_listing(KEY, None, None, None));
    let id = record(&state, "cold", KEY);
    assert_decision(&state, &id, "metered_api", "metered_api", "producer");
}

#[test]
fn vault_charge_basis_new_listings_only_change_future_recordings() {
    let state = test_state();
    state.refresh_charge_basis(&Catalog, 1).unwrap();
    let mut stage = stage();
    apply(
        &mut stage,
        &state,
        vault_listing(KEY, None, Some("subscription_included"), Some("override")),
    );
    let first = record(&state, "first", KEY);
    apply(
        &mut stage,
        &state,
        vault_listing(KEY, None, Some("metered_api"), Some("override")),
    );
    let second = record(&state, "second", KEY);
    apply(
        &mut stage,
        &state,
        vault_listing("apikey:openai:other", None, None, None),
    );
    let third = record(&state, "third", KEY);
    assert_decision(
        &state,
        &first,
        "metered_api",
        "subscription_included",
        "vault:override",
    );
    assert_decision(
        &state,
        &second,
        "metered_api",
        "metered_api",
        "vault:override",
    );
    assert_decision(&state, &third, "metered_api", "metered_api", "catalog:pair");
}

#[test]
fn vault_charge_basis_unrecognized_value_does_not_refuse_row_or_override_catalog() {
    assert_listing_decision(
        vault_listing(KEY, Some("plus"), Some("future_basis"), Some("override")),
        KEY,
        "subscription_included",
        "catalog:plan:openai/plus",
    );
}

#[test]
fn vault_charge_basis_unrecognized_or_missing_source_does_not_discard_basis() {
    for source in [Some("future_source"), None] {
        assert_listing_decision(
            vault_listing(KEY, None, Some("subscription_included"), source),
            KEY,
            "subscription_included",
            "vault:unknown",
        );
    }
}

#[test]
fn vault_charge_basis_published_listings_decode_without_rewriting_sample_bytes() {
    let bytes = include_bytes!("../../tests/vectors/claustrum-charge-basis-v1/scoped.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "c3cf1ede52ed84f2cbd71a24f703d23d7af9a81d1f8783d6570ebf59f4acbaca"
    );
    let sample: Value = serde_json::from_slice(bytes).unwrap();
    let no_copy = decode_listing(sample["no_copy"].clone(), OCCURRED_AT).unwrap();
    let saved_copy = decode_listing(sample["saved_copy"].clone(), OCCURRED_AT).unwrap();
    let answer = |basis, source| VaultAnswer {
        decision: VaultBasis {
            basis,
            source: Some(source),
        },
        allowance: None,
        retired: false,
    };
    let override_answer = answer(ChargeBasis::MeteredApi, VaultBasisSource::Override);
    assert_eq!(
        no_copy.charge_bases,
        [(
            "apikey:openai:charge-basis-override".to_owned(),
            override_answer.clone()
        ),]
        .into()
    );
    assert_eq!(
        saved_copy.charge_bases,
        [
            (
                "apikey:openai:charge-basis-override".to_owned(),
                override_answer
            ),
            (
                "apikey:openai:charge-basis-plan".to_owned(),
                answer(ChargeBasis::SubscriptionIncluded, VaultBasisSource::Plan)
            ),
            (
                "apikey:openai:charge-basis-method".to_owned(),
                answer(ChargeBasis::SubscriptionIncluded, VaultBasisSource::Method)
            ),
            (
                "apikey:openai:charge-basis-future".to_owned(),
                answer(ChargeBasis::SubscriptionIncluded, VaultBasisSource::Method)
            ),
            (
                "apikey:openai:charge-basis-missing-plan".to_owned(),
                answer(ChargeBasis::SubscriptionIncluded, VaultBasisSource::Method)
            ),
        ]
        .into()
    );
}

const OPENCODE_GO: &str = "apikey:opencode-go";

/// One listing that answers for each of `answers`: credential id, basis and
/// source, the members the vault adds to each credential row.
fn answers_listing(answers: &[(&str, &str, &str)]) -> Value {
    let mut reply = vault_listing(answers[0].0, None, None, None);
    let template = reply["result"]["credentials"][0].clone();
    reply["result"]["credentials"] = answers
        .iter()
        .map(|(id, basis, source)| {
            let mut row = template.clone();
            row["id"] = json!(id);
            row["charge_basis"] = json!(basis);
            row["charge_basis_source"] = json!(source);
            row
        })
        .collect();
    reply
}

fn saved_answers(state: &SharedState) -> Vec<(String, String, Option<String>)> {
    state
        .with_conn(|conn| {
            conn.prepare(
                "SELECT credential_id,charge_basis,charge_basis_source
                   FROM vault_charge_basis_cache ORDER BY credential_id",
            )
            .and_then(|mut statement| {
                statement
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                    .collect()
            })
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

#[test]
fn vault_charge_basis_restart_uses_saved_answer_on_first_push() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&directory);
    apply(
        &mut stage(),
        &state,
        vault_listing(
            OPENCODE_GO,
            None,
            Some("subscription_included"),
            Some("override"),
        ),
    );
    drop(state);

    // No stage and no listing after the restart: the vault has not answered.
    let state = crate::state::leased_test_state(&directory);
    let id = record(&state, "first-after-restart", OPENCODE_GO);
    assert_decision(
        &state,
        &id,
        "metered_api",
        "subscription_included",
        "vault:override",
    );
}

#[test]
fn vault_charge_basis_fresh_listing_replaces_saved_answers() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&directory);
    let mut stage = stage();
    apply(
        &mut stage,
        &state,
        answers_listing(&[
            (OPENCODE_GO, "subscription_included", "override"),
            (KEY, "subscription_included", "plan"),
        ]),
    );
    assert_eq!(
        saved_answers(&state),
        [
            (
                KEY.into(),
                "subscription_included".into(),
                Some("plan".into())
            ),
            (
                OPENCODE_GO.into(),
                "subscription_included".into(),
                Some("override".into())
            ),
        ]
    );
    // The next listing changes one answer and drops the other credential.
    apply(
        &mut stage,
        &state,
        answers_listing(&[(OPENCODE_GO, "metered_api", "method")]),
    );
    assert_eq!(
        saved_answers(&state),
        [(
            OPENCODE_GO.into(),
            "metered_api".into(),
            Some("method".into())
        )]
    );
    drop(state);

    let state = crate::state::leased_test_state(&directory);
    let changed = record(&state, "changed", OPENCODE_GO);
    assert_decision(
        &state,
        &changed,
        "metered_api",
        "metered_api",
        "vault:method",
    );
    // With no saved answer and no catalog facts, the producer's basis stands.
    let removed = record(&state, "removed", KEY);
    assert_decision(&state, &removed, "metered_api", "metered_api", "producer");
}

#[test]
fn vault_charge_basis_failed_listing_keeps_saved_answers() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&directory);
    let mut first = stage();
    apply(
        &mut first,
        &state,
        vault_listing(
            OPENCODE_GO,
            None,
            Some("subscription_included"),
            Some("override"),
        ),
    );
    let saved = saved_answers(&state);
    assert_eq!(saved.len(), 1);
    first
        .reader
        .snapshots
        .lock()
        .unwrap()
        .push(Err("vault_timeout".into()));
    first.tick(&state, None, OCCURRED_AT);
    assert_eq!(saved_answers(&state), saved);
    drop(state);

    let state = crate::state::leased_test_state(&directory);
    let mut restarted = stage();
    restarted
        .reader
        .snapshots
        .lock()
        .unwrap()
        .push(Err("vault_unavailable".into()));
    restarted.tick(&state, None, OCCURRED_AT);
    assert_eq!(
        state.vault_report()["vault_read_status"],
        json!({"status":"unavailable","reason":"vault_unavailable"})
    );
    assert_eq!(saved_answers(&state), saved);
    let id = record(&state, "after-failed-listing", OPENCODE_GO);
    assert_decision(
        &state,
        &id,
        "metered_api",
        "subscription_included",
        "vault:override",
    );
}
