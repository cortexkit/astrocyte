use super::*;
use astrocyte_core::{fleet_quota, quota_history};

const FIRST: &str = "9f2c41d07be85a36c1d4e0f7382b6a95";
const SECOND: &str = "3b80e5a1f6974c2d8e0a5d61c7f4b392";
const EPOCH: &str = "00000000-0000-4000-8000-000000000001";

const TWO_KEYS: &[u8] = br#"{"completeProviders":["deepseek"],"result":[
  {"apiProvider":"deepseek","credentialRef":"apikey:deepseek","fetchedAt":"2026-01-15T12:00:00.000000000+00:00","provider":"deepseek","sameKey":"9f2c41d07be85a36c1d4e0f7382b6a95","source":"vault","usage":{"primary":{"resetsAt":"2026-01-15T13:00:00Z","usedPercent":10.0,"windowKind":"hourly","windowMinutes":60}}},
  {"apiProvider":"deepseek","credentialRef":"apikey:deepseek:server","fetchedAt":"2026-01-15T12:00:00.000000000+00:00","label":"server","provider":"deepseek","sameKey":"3b80e5a1f6974c2d8e0a5d61c7f4b392","source":"vault","usage":{"primary":{"resetsAt":"2026-01-15T13:00:00Z","usedPercent":70.0,"windowKind":"hourly","windowMinutes":60}}}
]}"#;
const OTHER_COMPUTER: &[u8] = br#"{"completeProviders":["deepseek"],"result":[
  {"apiProvider":"deepseek","credentialRef":"apikey:deepseek:desktop-copy","fetchedAt":"2026-01-15T12:00:00.000000000+00:00","label":"desktop-copy","provider":"deepseek","sameKey":"9f2c41d07be85a36c1d4e0f7382b6a95","source":"vault","usage":{"primary":{"resetsAt":"2026-01-15T13:00:00Z","usedPercent":10.0,"windowKind":"hourly","windowMinutes":60}}}
]}"#;
const BUS_CHANGE: &str = r#"{"apiProvider":"deepseek","credentialRef":"apikey:deepseek:server","epoch":"00000000-0000-4000-8000-000000000001","fetchedAt":"2026-01-15T12:01:00.000000000+00:00","label":"server","provider":"deepseek","sameKey":"3b80e5a1f6974c2d8e0a5d61c7f4b392","seq":3,"source":"vault","usage":{"primary":{"resetsAt":"2026-01-15T13:00:00Z","usedPercent":75.0,"windowKind":"hourly","windowMinutes":60}}}"#;

struct Poll<'a>(&'a [u8]);

impl CapacitySource for Poll<'_> {
    fn poll(&self) -> Result<CapacitySnapshot, PullError> {
        crate::qta_client::decode_usage_response(self.0).map_err(PullError::Unavailable)
    }
}

fn polled(payload: &[u8]) -> SharedState {
    let state = crate::state::test_state();
    state
        .configure_capacity_runtime(true, 30_000, now_ms())
        .unwrap();
    tick(&state, Some(&Poll(payload)));
    state
}

fn deliver(state: &SharedState, body: &str, digest: String, seq: u64) {
    let control = state.quota_bus();
    let key = "337f0c8fa99e266eaa40dc78e74c58f773d1cc03ba22c535ead79a96a002bd7a";
    let notice = Notice {
        provider: "deepseek".into(),
        account: None,
        person: None,
        seq,
        epoch: EPOCH.into(),
        key: key.into(),
        digest: digest.clone(),
    };
    let published_at = control.0.lock().unwrap().snapshot_boundary_ms + 1;
    let bytes = format!(r#"{{"result":{{"body":{body},"digest":"{digest}","event_key":"{key}","event_name":"quota_sampled","published_at":{published_at}}}}}"#).into_bytes();
    runtime().block_on(async {
        let mut admitted = Box::pin(control.1.admit(control, notice, async { Ok(bytes) }));
        assert!(futures_util::poll!(admitted.as_mut()).is_pending());
        drain(state, &AtomicBool::new(false));
        tokio::time::timeout(Duration::from_secs(5), admitted)
            .await
            .unwrap()
            .unwrap();
    });
}

fn request() -> quota_history::QuotaHistoryRequest {
    let from = chrono::DateTime::parse_from_rfc3339("2026-01-15T12:00:00Z")
        .unwrap()
        .timestamp_millis();
    serde_json::from_value(json!({"from_ms": from, "to_ms": from + 3_600_000, "grain": "hour"}))
        .unwrap()
}

fn share(state: &SharedState) -> Value {
    state
        .with_conn(|conn| {
            Ok(serde_json::to_value(quota_history::quota_part(conn, &request()).unwrap()).unwrap())
        })
        .unwrap()
}

#[test]
fn quota_history_key_proof_from_poll_and_bus_preserves_two_stored_keys() {
    let state = polled(TWO_KEYS);
    let other = polled(OTHER_COMPUTER);
    state
        .quota_bus()
        .1
         .0
        .lock()
        .unwrap()
        .insert((("deepseek".into(), None), None), (EPOCH.into(), 2));
    deliver(
        &state,
        BUS_CHANGE,
        "de6436619b380df60223a432a41d870758d22366903ad9c23a6e88c7f1b01f81".into(),
        3,
    );

    let here = share(&state);
    let there = share(&other);
    assert_eq!(here["windows"].as_array().unwrap().len(), 2);
    assert_eq!(here["windows"][0]["same_key"], FIRST);
    assert_eq!(here["windows"][1]["same_key"], SECOND);
    assert_eq!(there["windows"][0]["same_key"], FIRST);
    for window in here["windows"]
        .as_array()
        .unwrap()
        .iter()
        .chain(there["windows"].as_array().unwrap())
    {
        assert!(window.get("label").is_none());
    }
    let fleet = fleet_quota::merge([
        ("b", serde_json::from_value(there).unwrap()),
        ("a", serde_json::from_value(here).unwrap()),
    ]);
    let fleet = serde_json::to_value(fleet).unwrap();
    let rows: Vec<_> = fleet["windows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| {
            assert!(w.get("same_key").is_none() && w.get("label").is_none());
            json!([
                w["computer"],
                w["credential"],
                w["buckets"][0]["used_percent_max"],
                w["buckets"][0]["samples"]
            ])
        })
        .collect();
    assert_eq!(
        rows,
        [
            json!(["a", "apikey:deepseek", 10.0, 1]),
            json!(["a", "apikey:deepseek:server", 75.0, 2])
        ]
    );
}

#[test]
fn quota_history_key_proof_with_bad_wire_values_keeps_valid_readings() {
    let mut polled_reply: Value = serde_json::from_slice(TWO_KEYS).unwrap();
    polled_reply["result"][0]["sameKey"] = json!({"wrong": "type"});
    polled_reply["result"][1]["label"] = json!(["not a label"]);
    let state = polled(&serde_json::to_vec(&polled_reply).unwrap());
    let before = share(&state);
    assert!(before["windows"][0].get("same_key").is_none());
    assert_eq!(
        before["windows"][0]["buckets"][0]["used_percent_max"],
        json!(10.0)
    );
    assert_eq!(before["windows"][1]["same_key"], SECOND);

    state
        .quota_bus()
        .1
         .0
        .lock()
        .unwrap()
        .insert((("deepseek".into(), None), None), (EPOCH.into(), 2));
    let event = BUS_CHANGE.replace(&format!("\"{SECOND}\""), "17");
    deliver(
        &state,
        &event,
        format!("{:x}", Sha256::digest(event.as_bytes())),
        3,
    );
    let after = share(&state);
    assert!(after["windows"][1].get("same_key").is_none());
    assert_eq!(
        after["windows"][1]["buckets"][0]["used_percent_max"],
        json!(75.0)
    );
    assert_eq!(after["windows"][1]["buckets"][0]["samples"], 2);
}
