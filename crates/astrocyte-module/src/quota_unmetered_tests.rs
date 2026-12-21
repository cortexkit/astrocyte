//! Insula accounts whose provider reports no usage: a serving `usage.get` entry
//! with `usage.unmeteredPools` and no windows. The Tracker ignores the pools
//! themselves; these tests pin what it does with the windowless entry, using
//! insula's recorded replies.
use super::*;
use crate::refresher::{CapacitySource, PullError};
use crate::state::test_state;
use astrocyte_core::capacity::{CapacityFreshness, WindowlessEntry};
use serde_json::{json, Value};
use std::sync::atomic::AtomicUsize;

const MIXED: &str = "usage-get-unmetered.json";
const UNMETERED_ONLY: &str = "usage-get-unknown-charge.json";
const SUMS: &str = include_str!("../test-vectors/insula-unmetered-v1/SHA256SUMS");
const MEMBER: &str = "member@example.com";
const PERSONAL: &str = "personal@example.com";
const NO_USABLE: &str = "capacity response contained no usable windows";

/// Returns a recorded reply after checking it against the folder's
/// `SHA256SUMS`, which must itself list the digests insula published.
fn sample(name: &str) -> &'static [u8] {
    assert_eq!(
        SUMS,
        "4f93164c5714ac1c521f8c6978ee50e5cdaaa5e84c856990bea0695551cef07b  usage-get-unknown-charge.json\n\
         9532d1065af56ffba2d61f7c1b81da4914dc888200d25caebd8f69182e947d0d  usage-get-unmetered.json\n"
    );
    let bytes: &'static [u8] = match name {
        MIXED => include_bytes!("../test-vectors/insula-unmetered-v1/usage-get-unmetered.json"),
        UNMETERED_ONLY => {
            include_bytes!("../test-vectors/insula-unmetered-v1/usage-get-unknown-charge.json")
        }
        other => panic!("no sample named {other}"),
    };
    let line = format!("{:x}  {name}", Sha256::digest(bytes));
    assert!(
        SUMS.lines().any(|listed| listed == line),
        "{name} does not match SHA256SUMS"
    );
    bytes
}

/// Serves one reply through the decoder the insula client uses, and counts the
/// snapshots the refresher takes.
struct Reply(&'static [u8], AtomicUsize);

impl Reply {
    fn new(bytes: &'static [u8]) -> Self {
        Self(bytes, AtomicUsize::new(0))
    }

    fn polls(&self) -> usize {
        self.1.load(Ordering::SeqCst)
    }
}

impl CapacitySource for Reply {
    fn poll(&self) -> Result<CapacitySnapshot, PullError> {
        self.1.fetch_add(1, Ordering::SeqCst);
        crate::qta_client::decode_usage_response(self.0).map_err(PullError::Unavailable)
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn tick(state: &SharedState, capacity: Option<&dyn CapacitySource>) {
    crate::refresher::run_iteration_with_capacity(state, &[], capacity, &AtomicBool::new(false));
}

fn configured() -> SharedState {
    let state = test_state();
    state
        .configure_capacity_runtime(true, 30_000, now_ms())
        .unwrap();
    state
}

fn strings(state: &SharedState, sql: &str) -> Vec<String> {
    state
        .with_conn(|conn| {
            let mut statement = conn.prepare(sql).map_err(|e| e.to_string())?;
            let rows = statement
                .query_map([], |row| row.get(0))
                .map_err(|e| e.to_string())?
                .collect::<rusqlite::Result<Vec<String>>>()
                .map_err(|e| e.to_string())?;
            Ok(rows)
        })
        .unwrap()
}

fn freshness(state: &SharedState) -> CapacityFreshness {
    state
        .with_conn(|conn| astrocyte_core::capacity::freshness(conn).map_err(|e| e.to_string()))
        .unwrap()
}

/// Every row the reader can store, one string per row, labelled by table.
fn stored_rows(state: &SharedState) -> Vec<String> {
    strings(
        state,
        "SELECT 'window|'||account_ref||'|'||pool_key||'|'||used_percent FROM capacity_window
         UNION ALL SELECT 'observation|'||account_ref||'|'||observation_state FROM capacity_observation
         UNION ALL SELECT 'sample|'||account_ref||'|'||pool_key||'|'||used_percent FROM window_sample
         UNION ALL SELECT 'credential_sample|'||credential_ref||'|'||pool_key FROM credential_window_sample
         UNION ALL SELECT 'provider_reading|'||provider||'|'||pool_key FROM capacity_provider_reading
         ORDER BY 1",
    )
}

/// The unmetered account's entry from the mixed reply, published as its own
/// `quota_sampled` event, and the event-body reply that carries it.
fn member_event(seq: u64) -> (Notice, Vec<u8>) {
    let reply: Value = serde_json::from_slice(sample(MIXED)).unwrap();
    let mut entry = reply["result"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["account"] == MEMBER)
        .unwrap()
        .clone();
    entry["epoch"] = json!("run1");
    entry["seq"] = json!(seq);
    let body = serde_json::to_string(&entry).unwrap();
    let notice = Notice {
        provider: "antigravity".into(),
        account: Some(MEMBER.into()),
        person: None,
        epoch: "run1".into(),
        seq,
        key: "b".repeat(64),
        digest: format!("{:x}", Sha256::digest(body.as_bytes())),
    };
    let bytes = format!(
        r#"{{"result":{{"body":{body},"digest":"{}","event_key":"{}","event_name":"quota_sampled","published_at":{}}}}}"#,
        notice.digest,
        notice.key,
        now_ms() + 60_000
    )
    .into_bytes();
    (notice, bytes)
}

/// Admits one in-sequence event and lets the refresher apply it.
fn deliver(state: &SharedState, cursors: &Cursors, notice: Notice, bytes: Vec<u8>) -> usize {
    let fetched = AtomicUsize::new(0);
    runtime().block_on(async {
        let mut admitted = Box::pin(cursors.admit(state.quota_bus(), notice, async {
            fetched.fetch_add(1, Ordering::SeqCst);
            Ok(bytes)
        }));
        assert!(
            futures_util::poll!(admitted.as_mut()).is_pending(),
            "the event was not queued for the refresher, so it owed a full read instead"
        );
        tick(state, None);
        admitted.await.unwrap();
    });
    fetched.load(Ordering::SeqCst)
}

#[test]
fn unmetered_only_reply_is_a_successful_read_and_keeps_snapshots_quiet() {
    let state = configured();
    let reply = Reply::new(sample(UNMETERED_ONLY));
    tick(&state, Some(&reply));
    assert_eq!(reply.polls(), 1);

    let fresh = freshness(&state);
    assert_eq!(fresh.runtime_variant, "active");
    assert!(fresh.last_success_ms.is_some());
    assert_eq!(fresh.last_success_ms, fresh.last_attempt_ms);
    assert_eq!(fresh.detail, None);
    assert_eq!(fresh.degraded_entries, 0);
    assert_eq!(
        state.public_projection().health(now_ms()).capacity_runtime["stale"],
        json!(false)
    );
    assert!(
        stored_rows(&state).is_empty(),
        "an unmetered account must record no reading: {:?}",
        stored_rows(&state)
    );

    // With the event reader healthy, a fresh reading leaves later updates to
    // events instead of polling the whole inventory on every tick.
    state
        .quota_bus()
        .pulled(chrono::Utc::now().timestamp() + 3_600, now_ms());
    tick(&state, Some(&reply));
    tick(&state, Some(&reply));
    assert_eq!(reply.polls(), 1, "the snapshot poll fired again");
}

#[test]
fn unusable_entries_still_report_no_usable_windows() {
    // An entry whose only window fails validation is unusable, not windowless.
    let state = configured();
    tick(
        &state,
        Some(&Reply::new(
            br#"{"completeProviders":["antigravity"],"result":[{"provider":"antigravity","credentialRef":"antigravity:google:example","usage":{"primary":{"usedPercent":150.0}}}]}"#,
        )),
    );
    let fresh = freshness(&state);
    assert_eq!(fresh.runtime_variant, "configured_unavailable");
    assert_eq!(fresh.last_success_ms, None);
    assert!(fresh.last_attempt_ms.is_some());
    assert_eq!(fresh.detail.as_deref(), Some(NO_USABLE));
    assert!(stored_rows(&state).is_empty());
}

#[test]
fn event_for_unmetered_account_keeps_the_freshness_detail() {
    let state = configured();
    tick(&state, Some(&Reply::new(sample(MIXED))));
    let before = freshness(&state);
    assert_eq!(before.runtime_variant, "active");
    assert!(before.last_success_ms.is_some());
    assert_eq!(before.detail, None);
    let rows_before = stored_rows(&state);

    let cursors = Cursors(Mutex::new(
        [(
            (("antigravity".into(), Some(MEMBER.into())), None),
            ("run1".into(), 1),
        )]
        .into(),
    ));
    let (notice, bytes) = member_event(2);
    assert_eq!(deliver(&state, &cursors, notice, bytes), 1);

    let after = freshness(&state);
    assert_eq!(
        after.detail, None,
        "the event overwrote the freshness detail"
    );
    assert_eq!(after.runtime_variant, "active");
    assert_eq!(after.last_success_ms, before.last_success_ms);
    assert_eq!(after.degraded_entries, 0);
    assert!(after.last_attempt_ms >= before.last_attempt_ms);
    assert_eq!(stored_rows(&state), rows_before);
}

#[test]
fn complete_reply_keeps_cursors_of_listed_unmetered_accounts() {
    let state = configured();
    let cursors = &state.quota_bus().1;
    let key = |account: &str| (("antigravity".to_string(), Some(account.to_string())), None);
    for account in [MEMBER, PERSONAL, "unlisted@example.com"] {
        cursors
            .0
            .lock()
            .unwrap()
            .insert(key(account), ("run1".into(), 1));
    }
    tick(&state, Some(&Reply::new(sample(MIXED))));
    {
        let kept = cursors.0.lock().unwrap();
        let mut accounts = kept
            .keys()
            .map(|((_, account), _)| account.clone().unwrap())
            .collect::<Vec<_>>();
        accounts.sort();
        assert_eq!(accounts, [MEMBER, PERSONAL]);
    }

    // The unmetered account's next event is applied on its own; it owes no
    // full read.
    let (notice, bytes) = member_event(2);
    assert_eq!(deliver(&state, cursors, notice, bytes), 1);
    let inner = state.quota_bus().0.lock().unwrap();
    assert_eq!(inner.owed, inner.fulfilled, "the event owed a full read");
    drop(inner);
    assert_eq!(
        cursors.0.lock().unwrap().get(&key(MEMBER)),
        Some(&("run1".to_string(), 2))
    );
}

#[test]
fn metered_account_beside_unmetered_one_is_recorded_as_if_alone() {
    let mixed = crate::qta_client::decode_usage_response(sample(MIXED)).unwrap();
    let mut alone: Value = serde_json::from_slice(sample(MIXED)).unwrap();
    alone["result"]
        .as_array_mut()
        .unwrap()
        .retain(|entry| entry["account"] == PERSONAL);
    assert_eq!(alone["result"].as_array().unwrap().len(), 1);
    let alone =
        crate::qta_client::decode_usage_response(&serde_json::to_vec(&alone).unwrap()).unwrap();

    assert_eq!(mixed.windows, alone.windows);
    assert_eq!(mixed.observations, alone.observations);
    assert_eq!(mixed.provider_readings, alone.provider_readings);
    assert_eq!(mixed.complete_providers, alone.complete_providers);
    assert_eq!(mixed.degraded_entries, 0);
    assert_eq!(alone.degraded_entries, 0);
    assert_eq!(
        mixed.windowless_entries,
        [WindowlessEntry {
            provider: "antigravity".into(),
            account_ref: Some(MEMBER.into()),
        }]
    );
    assert!(alone.windowless_entries.is_empty());

    let state = configured();
    tick(&state, Some(&Reply::new(sample(MIXED))));
    assert_eq!(
        stored_rows(&state),
        [
            format!("observation|{PERSONAL}|usable"),
            format!("sample|{PERSONAL}|extra:13:gemini-weekly|42.0"),
            format!("window|{PERSONAL}|extra:13:gemini-weekly|42.0"),
        ]
    );
    let fresh = freshness(&state);
    assert_eq!(fresh.runtime_variant, "active");
    assert!(fresh.last_success_ms.is_some());
    assert_eq!(fresh.detail, None);
    assert_eq!(fresh.degraded_entries, 0);
}

#[test]
fn account_turning_unmetered_loses_its_old_windows() {
    let state = configured();
    tick(
        &state,
        Some(&Reply::new(
            br#"{"completeProviders":["antigravity"],"result":[{"provider":"antigravity","apiProvider":"google","account":"member@example.com","source":"vault","fetchedAt":"2026-12-19T15:00:00Z","usage":{"primary":{"usedPercent":100.0}}}]}"#,
        )),
    );
    assert_eq!(
        stored_rows(&state),
        [
            format!("observation|{MEMBER}|usable"),
            format!("sample|{MEMBER}|primary|100.0"),
            format!("window|{MEMBER}|primary|100.0"),
        ]
    );
    tick(&state, Some(&Reply::new(sample(MIXED))));
    // The complete reply no longer reports a window for the member account, so
    // its 100% reading is gone; only the history sample remains.
    assert_eq!(
        stored_rows(&state),
        [
            format!("observation|{PERSONAL}|usable"),
            format!("sample|{MEMBER}|primary|100.0"),
            format!("sample|{PERSONAL}|extra:13:gemini-weekly|42.0"),
            format!("window|{PERSONAL}|extra:13:gemini-weekly|42.0"),
        ]
    );
}
