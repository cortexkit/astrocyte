use std::path::Path;

use sha2::{Digest, Sha256};

use super::allowance_vectors::{AT, NOW};
use super::*;

mod packing;

const DAY: i64 = 86_400_000;
const REPO: &str = "/example/project";
const UNKNOWN: &str = "worker_checkouts:unknown";
const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/report-worker-folders-v1"
);

fn checkout(parent: &str, name: &str) -> String {
    let hash = format!("{:x}", Sha256::digest(parent.as_bytes()));
    format!("/example/worktrees/{}/bg_{name}", &hash[..16])
}

fn seed(state: &SharedState, id: &str, time: i64, root: Option<&str>, nanos: i64) {
    state.ordered_write(|tx| {
        let event = serde_json::from_value(json!({
            "producer":"broca", "producer_ref":id, "provider":"sample-provider", "model":"sample-model",
            "occurred_at_ms":time, "project_root":root, "charge_basis":"metered_api",
            "measurements":[{"role":"input", "unit":"token", "kind":"billed", "source":"fixture",
                "quantity_units":1, "quantity_exponent":0}]
        })).unwrap();
        let saved = astrocyte_core::ingest::record_event_in_tx(tx, &event, NOW, astrocyte_core::ingest::DeliveryPath::Read).unwrap();
        tx.execute("UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_id=?1", [&saved.event_id]).unwrap();
        tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
            SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',?3,?3,9,'none','fixture',?2,'{}','pricing_pass',?2 FROM usage_event WHERE event_id=?1", (&saved.event_id, NOW, nanos)).unwrap();
        Ok(((), true))
    }).unwrap();
}

fn samples() -> Vec<(&'static str, String)> {
    let local = fixture();
    let daemon = peers(true);
    daemon.install(&local);
    let month = params();
    let mut day = month.clone();
    day["grain"] = json!("day");
    let mut pressed = month.clone();
    pressed["where"]["project"] = json!([REPO]);
    let mut unknown = month.clone();
    unknown["where"]["project"] = json!([UNKNOWN]);
    let mut fleet = month.clone();
    fleet["computers"] = json!("fleet");
    let mut legacy = month.clone();
    legacy.as_object_mut().unwrap().remove("worker_folders");
    let mut samples: Vec<_> = [
        ("month-range.json", month),
        ("month-by-day.json", day),
        ("pressed-repository.json", pressed),
        ("unknown-repository.json", unknown),
        ("fleet-older-peer.json", fleet),
        ("legacy-range.json", legacy),
    ]
    .into_iter()
    .map(|(name, params)| {
        let result = report(&local, params.clone());
        let sample = json!({"method":ops::OP_REPORT, "params":params, "result":result});
        (name, serde_json::to_string_pretty(&sample).unwrap() + "\n")
    })
    .collect();
    let mut share = share_params(params());
    share["pack"] = json!("zstd");
    let sample = json!({"method":ops::OP_SHARE_READ, "params":share,
        "result":routed_result(&local, share)});
    samples.push((
        "packed-share.json",
        serde_json::to_string_pretty(&sample).unwrap() + "\n",
    ));
    samples
}

fn checksums(samples: &[(&str, String)]) -> String {
    let mut samples: Vec<_> = samples.iter().collect();
    samples.sort_by_key(|(name, _)| *name);
    samples
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())))
        .collect()
}

#[test]
fn worker_folders_served_vectors_including_legacy_bytes_match() {
    let samples = samples();
    for (name, want) in &samples {
        let got = std::fs::read_to_string(Path::new(DIR).join(name)).unwrap();
        assert_eq!(&got, want, "{name}");
    }
    assert_eq!(
        std::fs::read_to_string(Path::new(DIR).join("SHA256SUMS")).unwrap(),
        checksums(&samples)
    );
}

#[test]
#[ignore = "regenerates the public desktop samples"]
fn worker_folders_write_samples() {
    let samples = samples();
    let path = std::env::var_os("ASTROCYTE_WRITE_REPORT_WORKER_FOLDERS_VECTORS")
        .map_or_else(|| Path::new(DIR).to_path_buf(), std::path::PathBuf::from);
    std::fs::create_dir_all(&path).unwrap();
    for (name, bytes) in &samples {
        std::fs::write(path.join(name), bytes).unwrap();
    }
    std::fs::write(path.join("SHA256SUMS"), checksums(&samples)).unwrap();
    println!(
        "Maximum routed report share body: {} bytes",
        crate::route_reply::BODY_LIMIT
    );
}

fn fixture() -> SharedState {
    let local = state(LOCAL);
    let a = checkout(REPO, "one");
    let b = checkout(REPO, "two");
    let unknown = checkout("/example/absent-project", "three");
    seed(&local, "repository", AT, Some(REPO), 700);
    seed(&local, "worker-one-first", AT, Some(&a), 1_003);
    seed(&local, "worker-one-second", AT + DAY, Some(&a), 2_007);
    seed(&local, "worker-two", AT + DAY, Some(&b), 3_011);
    seed(&local, "unknown-worker", AT, Some(&unknown), 4_013);
    seed(&local, "no-project", AT, None, 5_017);
    local
}

fn params() -> Value {
    json!({"grouping":["project"], "grain":"range", "timezone":"UTC",
        "from_ms":AT - 14 * DAY - DAY / 2, "to_ms":AT + 17 * DAY - DAY / 2,
        "worker_folders":"in_repository"})
}

fn share_params(mut params: Value) -> Value {
    params["where"]["origin"] = json!(["cortexkit"]);
    params["now_ms"] = json!(NOW);
    ops::share_read::encode(ops::share_read::SharePart::Report, params).unwrap()
}

fn routed_result(state: &SharedState, params: Value) -> Value {
    let outcome = ops::share_read::dispatch_routed(state, params);
    let subc_client_rs::HandlerOutcome::Response(body) =
        crate::route_reply::finish(ops::OP_SHARE_READ, outcome)
    else {
        panic!("expected a routed share response");
    };
    serde_json::from_slice::<Value>(&body).unwrap()["result"].take()
}

fn report(state: &SharedState, params: Value) -> Value {
    ops::dispatch_with_clock(state, ops::OP_REPORT, params, || NOW).unwrap()
}

fn row<'a>(reply: &'a Value, project: &str) -> &'a Value {
    reply["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["project"] == project)
        .unwrap()
}

fn entry<'a>(reply: &'a Value, id: &str) -> &'a Value {
    reply["computers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["computer"] == id)
        .unwrap()
}

fn peers(know_repo: bool) -> Daemon {
    let peer = state(OWNER);
    let old = state(OTHER);
    if know_repo {
        seed(&peer, "peer-repository", AT, Some(REPO), 11);
    }
    let a = checkout(REPO, "one");
    seed(&peer, "peer-worker", AT, Some(&a), 19);
    seed(&peer, "peer-worker-again", AT + DAY, Some(&a), 23);
    seed(&old, "old-work", AT, Some(&a), 1_000_000);
    Daemon::start(move |target, request| {
        let peer = peer.clone();
        let old = old.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![
                    computer(OWNER, "owner", json!("Current peer"), true, true),
                    computer(OTHER, "older", json!("Older peer"), true, true),
                ]);
            }
            let params = request["params"].clone();
            assert_eq!(params["part"], "report");
            if params.get("worker_folders").is_some() {
                assert_eq!(params["pack"], "zstd");
            } else {
                assert!(params.get("pack").is_none());
            }
            let remote = if target == "fed:older:astrocyte" {
                if params.get("worker_folders").is_some() {
                    return Reply::Refusal(
                        "malformed",
                        "share read params: unknown field `worker_folders`",
                    );
                }
                old
            } else {
                assert_eq!(target, "fed:owner:astrocyte");
                peer
            };
            tokio::task::spawn_blocking(move || dispatch_share_read(&remote, params))
                .await
                .unwrap()
                .into()
        }
    })
}

#[test]
fn worker_folders_fleet_folds_per_computer_adds_distinct_counts_and_excludes_older() {
    for known in [true, false] {
        let local = fixture();
        let daemon = peers(known);
        daemon.install(&local);
        let mut query = params();
        query["computers"] = json!("fleet");
        let reply = report(&local, query.clone());
        assert_eq!(entry(&reply, OTHER)["reason"], "older_build");
        assert_eq!(entry(&reply, OWNER)["included"], true);
        assert_eq!(
            row(&reply, REPO)["worker_checkouts"],
            if known { 3 } else { 2 }
        );
        assert_eq!(
            row(&reply, UNKNOWN)["worker_checkouts"],
            if known { 1 } else { 2 }
        );
        assert_eq!(
            row(&reply, REPO)["total_nanos"],
            if known { 6_774 } else { 6_721 }
        );
        assert_eq!(
            row(&reply, UNKNOWN)["total_nanos"],
            if known { 4_013 } else { 4_055 }
        );
        query["where"]["project"] = json!([REPO]);
        let selected = report(&local, query);
        assert_eq!(selected["rows"], json!([row(&reply, REPO)]));
    }
}

#[test]
fn worker_folders_without_project_are_byte_identical_and_keep_older_computers() {
    let local = fixture();
    let daemon = peers(true);
    daemon.install(&local);
    let mut query = params();
    query["computers"] = json!("fleet");
    query["grouping"] = json!(["provider"]);
    let enabled = report(&local, query.clone());
    query.as_object_mut().unwrap().remove("worker_folders");
    let absent = report(&local, query);
    assert_eq!(
        serde_json::to_vec(&enabled).unwrap(),
        serde_json::to_vec(&absent).unwrap()
    );
    assert_eq!(entry(&enabled, OTHER)["included"], true);
    assert!(daemon
        .requests()
        .iter()
        .all(|(_, req)| req["params"].get("worker_folders").is_none()));
}

#[test]
fn worker_folders_only_accepts_the_published_enum_value() {
    let local = fixture();
    for invalid in [
        Value::Null,
        json!(false),
        json!("checkout"),
        json!(["in_repository"]),
    ] {
        let mut query = params();
        query["worker_folders"] = invalid;
        let public =
            ops::dispatch_with_clock(&local, ops::OP_REPORT, query.clone(), || NOW).unwrap_err();
        query["where"] = json!({"origin":["cortexkit"]});
        query["now_ms"] = json!(NOW);
        query["v"] = json!(ops::share_read::VERSION);
        query["part"] = json!("report");
        assert_eq!(dispatch_share_read(&local, query).unwrap_err().0, public.0);
        assert_eq!(public.0, "malformed");
    }
    let schema = ops::operation_schemas();
    let operations = schema["operations"].as_array().unwrap();
    let find = |name| operations.iter().find(|op| op["name"] == name).unwrap();
    assert_eq!(
        find(ops::OP_REPORT)["params"]["properties"]["worker_folders"],
        json!({"enum":["in_repository"]})
    );
    let share = find(ops::OP_SHARE_READ)["params"]["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .find(|form| form["properties"]["part"]["enum"] == json!(["report"]))
        .unwrap();
    assert_eq!(
        share["properties"]["worker_folders"],
        json!({"enum":["in_repository"]})
    );
}
