use super::*;
use sha2::{Digest, Sha256};

const SCOPED: &[u8] = include_bytes!("../../tests/vectors/charge-allowance-v1/scoped.json");
const ADMIN: &[u8] = include_bytes!("../../tests/vectors/charge-allowance-v1/admin.json");
const KEY: &str = "apikey:openai:charge-allowance-sample";

fn pinned_listing() -> (Value, Value) {
    let sample: Value = serde_json::from_slice(SCOPED).unwrap();
    let mut reply = listing(&[], None, None);
    reply["result"]["credentials"] = json!([sample["list_scoped_row"]]);
    (reply, sample["watch_changed"].clone())
}

#[test]
fn vault_allowance_pinned_listing_and_digest_notice_preserve_the_first_observation() {
    let checksums = [("admin.json", ADMIN), ("scoped.json", SCOPED)]
        .into_iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect::<String>();
    assert_eq!(
        checksums,
        include_str!("../../tests/vectors/charge-allowance-v1/SHA256SUMS")
    );
    let (mut reply, notice) = pinned_listing();
    WatchNotice::decode(&serde_json::to_vec(&notice).unwrap()).unwrap();
    let state = test_state();
    let mut stage = stage();
    // At 01:00 UTC on February 1 the shared zone is still in January.
    let first = chrono::DateTime::parse_from_rfc3339("2026-02-01T01:00:00Z")
        .unwrap()
        .timestamp_millis();
    for (at, amount) in [(first, "1000"), (first + DAY_MS, "750")] {
        assert_eq!(
            reply["result"]["credentials"][0]["charge_allowance"]["amount"],
            amount
        );
        stage
            .reader
            .snapshots
            .lock()
            .unwrap()
            .push(decode_listing_in_zone(
                reply.clone(),
                at,
                BudgetTimezone::from_iana("America/New_York").unwrap(),
            ));
        stage.tick(&state, None, at);
        let saved = state.with_conn(load_vault_answers).unwrap();
        let allowance = saved[KEY].allowance.as_ref().unwrap();
        assert_eq!(allowance.first_seen_month, "2026-01");
        assert_eq!(allowance.setting.unit, "request");
        assert_eq!(allowance.setting.amount, amount);
        assert_eq!(allowance.provider.as_deref(), Some("openai"));
        reply["result"]["credentials"][0]["charge_allowance"]["amount"] = json!("750");
    }
}

#[test]
fn vault_allowance_bad_amount_drops_only_that_allowance_and_warns_once() {
    let (mut reply, _) = pinned_listing();
    let mut second = reply["result"]["credentials"][0].clone();
    second["id"] = json!("apikey:openai:other");
    reply["result"]["credentials"]
        .as_array_mut()
        .unwrap()
        .push(second);
    let state = test_state();
    let mut stage = stage();
    for (at, amount) in [(1, json!(1000)), (2, json!("1.5"))] {
        reply["result"]["credentials"][0]["charge_allowance"]["amount"] = amount;
        stage.apply(&state, vec![decode_listing(reply.clone(), at)], None, at);
        let saved = state.with_conn(load_vault_answers).unwrap();
        assert_eq!(saved[KEY].decision.basis, ChargeBasis::MeteredApi);
        assert!(saved[KEY].allowance.is_none());
        assert!(saved["apikey:openai:other"].allowance.is_some());
        assert_eq!(stage.warned_invalid_allowances.len(), 1);
    }
    reply["result"]["credentials"][1]["charge_basis"] = json!("subscription_included");
    let snapshot = decode_listing(reply, 3).unwrap();
    assert!(snapshot.charge_bases["apikey:openai:other"]
        .allowance
        .is_none());
}
