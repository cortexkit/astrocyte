use std::path::Path;

use sha2::{Digest, Sha256};

use super::super::allowance_vectors::{seed_call, Call};
use super::readers::{list_params, multi_month};
use super::*;

const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/shared-credit-history-v1"
);

fn served(method: &str, params: Value, result: Value) -> Value {
    json!({"method":method,"params":params,"result":result})
}

fn empty() -> Value {
    let local = state(LOCAL);
    let peer = state(OWNER);
    let daemon = serve_peer(OWNER, &peer);
    daemon.install(&local);
    let params = report_params();
    let result = report(&local, params.clone()).unwrap();
    assert_eq!(result["rows"], json!([]));
    assert_eq!(result["credit_warnings"], json!([]));
    assert_eq!(entry(&result, OWNER)["included"], true);
    assert_eq!(daemon.requests().len(), 3);
    served(ops::OP_REPORT, params, result)
}

#[test]
fn shared_credit_report_keeps_both_computers_billed_when_one_lacks_a_setting() {
    let local = state(LOCAL);
    seed(&local, true);
    let peer = state(OWNER);
    seed(&peer, false);
    let daemon = serve_peer(OWNER, &peer);
    daemon.install(&local);
    let result = report(&local, report_params()).unwrap();
    assert_eq!(
        result["credit_warnings"],
        json!([{"month":"2025-01","keys":1}])
    );
    assert_eq!(result["totals"][0]["total_nanos"], 12_000_000);
    assert_eq!(entry(&result, OWNER)["included"], true);
}

fn incomplete() -> Value {
    let local = state(LOCAL);
    seed(&local, true);
    let daemon = Daemon::start(|target, request| async move {
        if open(&request) {
            return Reply::Invalid;
        }
        if target == "callosum" {
            return roster(vec![computer(
                OWNER,
                "older",
                json!("Older peer"),
                true,
                true,
            )]);
        }
        assert_eq!(request["params"]["part"], "allowance_calendar");
        Reply::Refusal("malformed", "share_part_unsupported: unknown part")
    });
    daemon.install(&local);
    let params = report_params();
    let result = report(&local, params.clone()).unwrap();
    assert_eq!(entry(&result, OWNER)["reason"], "older_build");
    assert_eq!(result["totals"][0]["metered_nanos"], 0);
    assert_eq!(result["credit_warnings"], json!([]));
    assert_eq!(daemon.requests().len(), 2);
    served(ops::OP_REPORT, params, result)
}

fn paged_runs(disputed: bool) -> Value {
    let local = state(LOCAL);
    let peer = state(OWNER);
    for (who, at, run) in [(&local, AT + 5, "newer-run"), (&peer, AT, "older-run")] {
        who.reconcile_budget_in_utc_for_test(NOW);
        if !disputed || std::ptr::eq(who, &local) {
            setting(who, "2025-01", Some("0.01"), Some("usd"));
        }
        seed_run(who, run, at);
        seed_call(
            who,
            false,
            "broca",
            "fixture-paid",
            Call {
                at: at + 1,
                run: Some(run),
                ..Call::default()
            },
        );
    }
    let daemon = serve_peer(OWNER, &peer);
    daemon.install(&local);
    let params = list_params(AT, AT + 10);
    let read =
        |params| ops::dispatch_with_clock(&local, ops::OP_RUNS_LIST, params, || NOW).unwrap();
    let first = read(params.clone());
    assert_eq!(first["rows"][0]["key"]["id"]["run_id"], "newer-run");
    let mut next = params.clone();
    assert!(first["next"].is_string());
    next["after"] = first["next"].clone();
    let second = read(next.clone());
    assert_eq!(second["rows"][0]["key"]["id"]["run_id"], "older-run");
    assert_eq!(first["totals"], second["totals"]);
    let (cost, warnings) = if disputed {
        (12_000_000, json!([{"month":"2025-01","keys":1}]))
    } else {
        (2_000_000, json!([]))
    };
    assert_eq!(
        second["totals"]["cost"],
        json!([{"currency":"USD","nanos":cost}])
    );
    for page in [&first, &second] {
        assert_eq!(page["credit_warnings"], warnings);
    }
    json!({"pages":[served(ops::OP_RUNS_LIST, params, first), served(ops::OP_RUNS_LIST, next, second)]})
}

const RETIRED_SAMPLE: &str = "disputed-overview.json";
const RETIRED_BODY: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/shared-credit-history-v1/disputed-overview.json"
));

fn samples() -> [(&'static str, String); 5] {
    let (params, result) = multi_month();
    [
        ("empty-report.json", empty()),
        ("incomplete-computer.json", incomplete()),
        (
            "multi-month-report.json",
            served(ops::OP_REPORT, params, result),
        ),
        ("paged-runs.json", paged_runs(false)),
        ("disputed-runs.json", paged_runs(true)),
    ]
    .map(|(name, value)| {
        (
            name,
            format!("{}\n", serde_json::to_string_pretty(&value).unwrap()),
        )
    })
}

fn checksums(samples: &[(&str, String)]) -> String {
    let mut sums: Vec<_> = samples
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect();
    // Keep checking the entire published set, including the retired sample's bytes.
    sums.insert(
        1,
        format!("{:x}  {RETIRED_SAMPLE}\n", Sha256::digest(RETIRED_BODY)),
    );
    sums.concat()
}

#[test]
fn shared_credit_served_samples_match_handlers() {
    let samples = samples();
    for (name, result) in &samples {
        assert_eq!(
            &std::fs::read_to_string(Path::new(DIR).join(name)).unwrap(),
            result,
            "{name}"
        );
    }
    assert_eq!(
        std::fs::read_to_string(Path::new(DIR).join("SHA256SUMS")).unwrap(),
        checksums(&samples)
    );
}

#[test]
#[ignore = "regenerates the shared monthly credit samples"]
fn shared_credit_write_served_samples() {
    let path = std::env::var_os("ASTROCYTE_SHARED_CREDIT_VECTOR_DIR");
    let dir = path.as_deref().map_or_else(|| Path::new(DIR), Path::new);
    let samples = samples();
    for (name, result) in &samples {
        std::fs::write(dir.join(name), result).unwrap();
    }
    std::fs::write(dir.join(RETIRED_SAMPLE), RETIRED_BODY).unwrap();
    std::fs::write(dir.join("SHA256SUMS"), checksums(&samples)).unwrap();
}
