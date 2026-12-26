use super::*;
use std::fmt::Write as _;

fn status_bytes(state: &SharedState, now: i64) -> Vec<u8> {
    reply_bytes(status(state, now))
}

pub(super) fn reply_bytes(reply: Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec_pretty(&json!({"result":reply})).unwrap();
    bytes.push(b'\n');
    bytes
}

/// A totals record as it was before `settings`, which is how it is pinned in
/// `test-vectors` up to `budget-fleet-v1.3`.
pub(in crate::state::budget::tests) fn without_settings(record: Vec<u8>) -> Vec<u8> {
    let text = String::from_utf8(record).unwrap();
    let start = text.find(",\"settings\":{").unwrap();
    let end = start + text[start..].find('}').unwrap() + 1;
    [&text[..start], &text[end..]].concat().into_bytes()
}

/// A totals record as an older Tracker sends it: with a project, a sign-in or a Fonso
/// only if it has a limit there. In the scenarios that use this, none has.
pub(in crate::state::budget::tests) fn without_unlimited_scopes(record: Vec<u8>) -> Vec<u8> {
    let text = String::from_utf8(record).unwrap();
    let start = text.find(",{\"scope\":").unwrap();
    let end = text.find("],\"media\":").unwrap();
    [&text[..start], &text[end..]].concat().into_bytes()
}

pub(super) fn original_scenarios() -> Vec<(&'static str, Vec<u8>)> {
    let (state, _) = fixture();
    state.identify_budget_computer(Some(MachineId::parse(OWN).unwrap()));
    state.reset_budget_watch_clock_for_test();
    limits(&state, json!({"overall":{"day_usd":12,"month_usd":30}}));
    let mut initial = request("example-local", 2);
    initial["hold_id"] = json!("example-local-hold");
    hold(&verdict(&state, initial, NOW));
    assert!(state.flush_budget_mirror().unwrap());

    let local = status_bytes(&state, NOW);
    let record_bytes = state
        .fleet_totals_record(NOW, Some("Studio Desk".into()))
        .unwrap()
        .unwrap();
    let spend = amounts(2, 1, 1);
    let mut peer = record(
        PEER,
        NOW,
        vec![json!({"scope":"overall", "day":spend, "month":spend})],
    );
    peer["limits_fingerprint"] = json!(settings_fingerprint(&state));
    peer["name"] = json!("Workshop Desk");
    assert!(receive(&state, &peer, NOW + 1).unwrap());
    let mut no_spend = record(OTHER, NOW, vec![json!({"scope":"overall"})]);
    no_spend["limits_fingerprint"] = peer["limits_fingerprint"].clone();
    assert!(receive(&state, &no_spend, NOW + 1).unwrap());
    let status_with_peers = status(&state, NOW + 1);
    assert_eq!(
        status_with_peers["overall"]["day"]["by_computer"][OTHER],
        amounts(0, 0, 0)
    );
    assert_eq!(status_with_peers["computers"][1]["name"], "Workshop Desk");
    assert!(status_with_peers["computers"][2].get("name").is_none());
    let in_period = status_bytes(&state, NOW + 1);

    peer["written_at_ms"] = json!(NOW + 2);
    peer["limits_fingerprint"] = json!("a".repeat(64));
    assert!(receive(&state, &peer, NOW + 2).unwrap());
    let limits_differ = status_bytes(&state, NOW + 2);

    limits(
        &state,
        json!({"overall":{"day_usd":12,"month_usd":30}, "when_unreachable":"stop", "at_limit":"card"}),
    );
    let stopped = verdict(&state, request("example-unsynced", 1), NOW + 3);
    assert_eq!(stopped["decision"], "refuse");
    assert_eq!(stopped["limit"]["reason"], "totals_unsynced");
    assert_eq!(stopped["limit"]["spent_nanos"], 11 * DOLLAR);
    assert_no_acknowledgement(&state, "example-unsynced");

    limits(&state, json!({"overall":{"day_usd":12,"month_usd":30}}));
    let mut stale = request("example-stale", 1);
    stale["hold_id"] = json!("example-stale-hold");
    let allowed = verdict(&state, stale, NOW + SIX_MINUTES);
    hold(&allowed);
    assert!(state.flush_budget_mirror().unwrap());

    let midnight = BudgetPeriods::at(NOW, zone("UTC").zone())
        .unwrap()
        .day
        .resets_at_ms;
    state.reconcile_budget_at(midnight, zone("UTC"));
    let rolled = status(&state, midnight);
    assert_eq!(rolled["overall"]["day"]["priced_nanos"], 0);
    assert_eq!(rolled["overall"]["month"]["priced_nanos"], 7 * DOLLAR);
    assert_eq!(rolled["computers"][1]["stale"], true);
    assert!(rolled["overall"]["day"]["by_computer"].get(PEER).is_none());
    assert!(rolled["overall"]["month"]["by_computer"]
        .get(PEER)
        .is_some());

    vec![
        ("status-local.reply.json", local),
        ("status-in-period.reply.json", in_period),
        ("status-limits-differ.reply.json", limits_differ),
        ("status-stale-rollover.reply.json", reply_bytes(rolled)),
        ("verdict-stop-unsynced.reply.json", reply_bytes(stopped)),
        ("verdict-keep-going-stale.reply.json", reply_bytes(allowed)),
        ("totals-record.json", without_settings(record_bytes)),
    ]
}

/// `live` with the set's own texts, and the checksums of all of it.
fn with_texts<'a>(
    dir: &Path,
    live: &BTreeMap<&'a str, Vec<u8>>,
) -> (BTreeMap<&'a str, Vec<u8>>, String) {
    let mut files = live.clone();
    for name in ["README.md", "SOURCE.md"] {
        files.insert(name, std::fs::read(dir.join(name)).unwrap());
    }
    let mut hashes = String::new();
    for (name, bytes) in &files {
        writeln!(hashes, "{:x}  {name}", Sha256::digest(bytes)).unwrap();
    }
    (files, hashes)
}

pub(super) fn check_exact_set(dir: &Path, live: &BTreeMap<&str, Vec<u8>>) {
    let (files, hashes) = with_texts(dir, live);
    for (name, bytes) in &files {
        assert_eq!(&std::fs::read(dir.join(name)).unwrap(), bytes, "{name}");
    }
    assert_eq!(
        &std::fs::read(dir.join("SHA256SUMS")).unwrap(),
        hashes.as_bytes(),
        "SHA256SUMS"
    );
}

pub(super) fn write_exact_set(dir: &Path, output: &Path, live: &BTreeMap<&str, Vec<u8>>) {
    let (_, hashes) = with_texts(dir, live);
    std::fs::create_dir_all(output).unwrap();
    for (name, bytes) in live {
        std::fs::write(output.join(name), bytes).unwrap();
    }
    std::fs::write(output.join("SHA256SUMS"), hashes).unwrap();
}

fn without_computer_zones(mut reply: Value) -> Value {
    for computer in reply["result"]["computers"].as_array_mut().unwrap() {
        assert_eq!(
            computer.as_object_mut().unwrap().remove("time_zone"),
            Some(json!("UTC"))
        );
    }
    reply
}

/// The reply as it was when a computer's reservations counted for as long as its
/// record did. The published samples in `budget-fleet-v1.1` to `v1.3` have that
/// reply, and those in `budget-fleet-v1.6` have the present one.
fn with_reservations_of_old_records(reply: &[u8]) -> Vec<u8> {
    let mut reply: Value = serde_json::from_slice(reply).unwrap();
    let month = &mut reply["result"]["overall"]["month"];
    for path in [
        "/held_nanos".to_owned(),
        format!("/by_computer/{PEER}/held_nanos"),
    ] {
        let held = month.pointer_mut(&path).unwrap();
        assert_eq!(held.take(), json!(0));
        *held = json!(DOLLAR);
    }
    reply_bytes(reply["result"].take())
}

// Older status replies had neither an empty media list nor a zone per computer.
fn check_v1_1_set(dir: &Path, live: &BTreeMap<&str, Vec<u8>>) {
    for (name, bytes) in live {
        let pinned = std::fs::read(dir.join(name)).unwrap();
        if pinned == *bytes {
            continue;
        }
        let expected: Value = serde_json::from_slice(&pinned).unwrap();
        let mut actual = without_computer_zones(serde_json::from_slice(bytes).unwrap());
        assert_eq!(
            actual["result"].as_object_mut().unwrap().remove("media"),
            Some(json!([])),
            "{name}"
        );
        assert_eq!(actual, expected, "{name}");
    }
}

#[test]
fn budget_fleet_vectors_match_real_dispatch_and_sha256sums() {
    assert_checksums(
        "budget-fleet-v1",
        "691de26534dbb389fd09f56f2e9fd32d1d44996e4b349d9579648205fa1f40d5",
    );
    assert_checksums(
        "budget-fleet-v1.1",
        "3d41abe8ebc3222017688553e3b59c7cc1ae90efd922df348f8c803d8cefe1fd",
    );
    assert_checksums(
        "budget-fleet-v1.2",
        "09d6d0663d96eea8f11f889af01d41b9f06a651905eb5650666abbe6b81be5ab",
    );
    let mut live: BTreeMap<_, _> = original_scenarios().into_iter().collect();
    let rollover = live.get_mut("status-stale-rollover.reply.json").unwrap();
    *rollover = with_reservations_of_old_records(rollover);
    check_v1_1_set(&sample_dir("budget-fleet-v1.1"), &live);
    let mut previous = live.clone();
    for (name, bytes) in &mut previous {
        if name.starts_with("status-") {
            let reply = without_computer_zones(serde_json::from_slice(bytes).unwrap());
            *bytes = reply_bytes(reply["result"].clone());
        }
    }
    check_exact_set(&sample_dir("budget-fleet-v1.2"), &previous);
    let (shared, mismatch, media_record) = super::super::super::media_rules::shared_zone_samples();
    live.insert("status-shared-zone.reply.json", reply_bytes(shared));
    live.insert("status-zone-mismatch.reply.json", reply_bytes(mismatch));
    live.insert("totals-media-record.json", media_record);
    check_exact_set(&sample_dir("budget-fleet-v1.3"), &live);
}

/// The computers send the project and the Fonso without a limit, too.
#[test]
fn budget_fleet_scope_vectors_match_real_dispatch_and_sha256sums() {
    let (shared, mismatch, record) =
        super::super::super::media_rules::zone_samples(|record| record);
    for reply in [&shared, &mismatch] {
        for (scope, id) in [("alfonso", "example-agent"), ("project", "example-project")] {
            assert_eq!(
                reply[scope][id]["day"]["by_computer"][PEER],
                amounts(0, 3, 0)
            );
        }
    }
    let live = BTreeMap::from([
        ("status-shared-zone.reply.json", reply_bytes(shared)),
        ("status-zone-mismatch.reply.json", reply_bytes(mismatch)),
        ("totals-media-record.json", record),
    ]);
    let dir = sample_dir("budget-fleet-v1.5");
    if let Some(output) = std::env::var_os("ASTROCYTE_WRITE_FLEET_VECTORS") {
        write_exact_set(&dir, Path::new(&output), &live);
    } else {
        check_exact_set(&dir, &live);
    }
}
