use super::*;
use std::fmt::Write as _;
use std::path::Path;

fn status_bytes(state: &SharedState, now: i64) -> Vec<u8> {
    reply_bytes(status(state, now))
}

fn reply_bytes(reply: Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec_pretty(&json!({"result":reply})).unwrap();
    bytes.push(b'\n');
    bytes
}

fn vectors() -> Vec<(&'static str, Vec<u8>)> {
    let (state, _) = fixture();
    state.identify_budget_computer(Some(MachineId::parse(OWN).unwrap()));
    state.reset_budget_watch_clock_for_test();
    limits(&state, json!({"overall":{"day_usd":12,"month_usd":30}}));
    let mut initial = request("example-local", 2);
    initial["hold_id"] = json!("example-local-hold");
    hold(&verdict(&state, initial, NOW));
    assert!(state.flush_budget_mirror().unwrap());

    let local = status_bytes(&state, NOW);
    let record_bytes = state.fleet_totals_record(NOW).unwrap().unwrap();
    let spend = amounts(2, 1, 1);
    let mut peer = record(
        PEER,
        NOW,
        vec![json!({"scope":"overall", "day":spend, "month":spend})],
    );
    peer["limits_fingerprint"] = json!(settings_fingerprint(&state));
    assert!(receive(&state, &peer, NOW + 1).unwrap());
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
    assert_eq!(rolled["computers"][1]["in_period"], false);

    vec![
        ("status-local.reply.json", local),
        ("status-in-period.reply.json", in_period),
        ("status-limits-differ.reply.json", limits_differ),
        ("status-stale-rollover.reply.json", reply_bytes(rolled)),
        ("verdict-stop-unsynced.reply.json", reply_bytes(stopped)),
        ("verdict-keep-going-stale.reply.json", reply_bytes(allowed)),
        ("totals-record.json", record_bytes),
    ]
}

#[test]
fn budget_fleet_vectors_match_real_dispatch_and_sha256sums() {
    let dir = sample_dir("budget-fleet-v1");
    let export = std::env::var_os("ASTROCYTE_WRITE_FLEET_VECTORS").map(PathBuf::from);
    if let Some(output) = &export {
        std::fs::create_dir_all(output).unwrap();
    }
    let mut files: BTreeMap<_, _> = vectors().into_iter().collect();
    for name in ["README.md", "SOURCE.md"] {
        files.insert(name, std::fs::read(dir.join(name)).unwrap());
    }
    let mut hashes = String::new();
    for (name, bytes) in files {
        writeln!(hashes, "{:x}  {name}", Sha256::digest(&bytes)).unwrap();
        if !matches!(name, "README.md" | "SOURCE.md") {
            check_or_export(&dir, export.as_deref(), name, &bytes);
        }
    }
    check_or_export(&dir, export.as_deref(), "SHA256SUMS", hashes.as_bytes());
}

fn check_or_export(dir: &Path, export: Option<&Path>, name: &str, bytes: &[u8]) {
    if let Some(output) = export {
        std::fs::write(output.join(name), bytes).unwrap();
    } else {
        assert_eq!(std::fs::read(dir.join(name)).unwrap(), bytes, "{name}");
    }
}
