use super::*;
use crate::ops::OP_LIMITS_STATUS;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

mod usage_reports;

const VERDICT_FILE: &str = "budget.verdict.request.json";
const RELEASE_FILE: &str = "budget.release.request.json";
const PLEXUS_SET: &str = "plexus-web-search-budget-v1";
const ESTIMATE: u64 = 15_000_000;

fn vectors() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("test-vectors")
}

#[test]
fn plexus_budget_request_samples_match_the_published_checksums() {
    assert_checksums(
        PLEXUS_SET,
        "c1ce09040395d158dffa20994caeb9056ed518d0c4b201bd94859d93d9cd1984",
    );
}

fn assert_checksums(set: &str, manifest_digest: &str) {
    let dir = vectors().join(set);
    let checksums = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(checksums.as_bytes())),
        manifest_digest
    );
    for line in checksums.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(dir.join(name)).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
    }
}

fn read_sample(set: &str, name: &str) -> Value {
    let path = vectors().join(set).join(name);
    let bytes = std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn send(state: &SharedState, name: &str, body: &Value, now: i64) -> Value {
    let method = body["method"].as_str().unwrap();
    dispatch_with_clock(state, method, body["params"].clone(), || now)
        .unwrap_or_else(|error| panic!("{name}: {error:?}"))
}

#[test]
fn plexus_budget_request_samples_reserve_release_and_link_a_pushed_report() {
    let search = read_sample(PLEXUS_SET, VERDICT_FILE);
    let terms = &search["params"];
    assert_eq!(terms["kind"], "search", "{VERDICT_FILE}");
    let agent = terms["agent_id"].as_str().unwrap();
    let project = terms["project_id"].as_str().unwrap();
    let request_id = terms["request_id"].as_str().unwrap();

    let state = test_state();
    limits(
        &state,
        json!({
            "overall":{"day_usd":0.02},
            "alfonso":{(agent):{"day_usd":0.02}},
            "project":{(project):{"day_usd":0.02}}
        }),
    );
    state.reconcile_budget_at(NOW, zone("UTC"));
    let allowed = send(&state, VERDICT_FILE, &search, NOW);
    let hold_id = hold(&allowed);
    let status = dispatch_with_clock(&state, OP_LIMITS_STATUS, json!({}), || NOW).unwrap();
    for (scope, row) in [
        ("overall", &status["overall"]),
        ("alfonso", &status["alfonso"][agent]),
        ("project", &status["project"][project]),
    ] {
        assert_eq!(
            row["day"]["held_nanos"], ESTIMATE,
            "{VERDICT_FILE}: {scope}"
        );
    }

    let mut release = read_sample(PLEXUS_SET, RELEASE_FILE);
    assert_eq!(
        release["params"]["hold_id"], "example-hold",
        "{RELEASE_FILE}"
    );
    release["params"]["hold_id"] = json!(hold_id);
    assert_eq!(
        send(&state, RELEASE_FILE, &release, NOW + 1),
        json!({"released":true}),
        "{RELEASE_FILE}"
    );
    state.with_budget_ledger(|ledger, _, _| {
        let placed = ledger.holds.by_request(request_id).unwrap();
        assert_eq!(placed.hold_id(), hold_id, "{RELEASE_FILE}");
        assert!(placed.is_released(), "{RELEASE_FILE}");
    });

    let mut report = read_sample("budget-owner-v1", "pushed-report.request.json");
    let params = &mut report["params"];
    params["budget_request_id"] = json!(request_id);
    params["producer_ref"] = json!("plexus-search-report");
    params["occurred_at_ms"] = json!(NOW + 2);
    params["owner"] = json!({"agent_id":agent,"project_id":project});
    let recorded = send(&state, "pushed-report", &report, NOW + 2);
    assert_eq!(recorded["disposition"], "recorded");
    assert!(state.flush_budget_mirror().unwrap());

    let linked: (String, String, String, String) = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT l.request_id, h.hold_id, l.agent_id, l.project_id
                 FROM usage_event e JOIN budget_event_link l ON l.event_id=e.event_key
                 JOIN budget_hold h ON h.request_id=l.request_id WHERE e.event_id=?1",
                [recorded["event_id"].as_str().unwrap()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(
        linked,
        (
            request_id.into(),
            hold_id.into(),
            agent.into(),
            project.into()
        )
    );
}

#[test]
fn plexus_budget_verdict_refuses_or_opens_a_card_at_the_stamped_limit() {
    let search = read_sample(PLEXUS_SET, VERDICT_FILE);
    let agent = search["params"]["agent_id"].as_str().unwrap();
    let project = search["params"]["project_id"].as_str().unwrap();
    let request_id = search["params"]["request_id"].as_str().unwrap();

    for (settings, decision, scope, id) in [
        (
            json!({"alfonso":{(agent):{"day_usd":0.01}}}),
            "refuse",
            "alfonso",
            agent,
        ),
        (
            json!({"project":{(project):{"day_usd":0.01}},"at_limit":"card"}),
            "pending",
            "project",
            project,
        ),
    ] {
        let state = test_state();
        limits(&state, settings);
        state.reconcile_budget_at(NOW, zone("UTC"));
        state.0.budget.published.write().unwrap().card_capabilities =
            Some(cards::Capabilities::default());
        let reply = send(&state, VERDICT_FILE, &search, NOW);
        assert_eq!(reply["decision"], decision, "{VERDICT_FILE}");
        assert_eq!(reply["limit"]["scope"], scope, "{VERDICT_FILE}");
        assert_eq!(reply["limit"]["id"], id, "{VERDICT_FILE}");
        assert_eq!(reply["limit"]["period"], "day", "{VERDICT_FILE}");
        assert!(reply.get("hold_id").is_none(), "{VERDICT_FILE}");
        state.with_budget_ledger(|ledger, _, _| {
            assert!(
                ledger.holds.by_request(request_id).is_none(),
                "{VERDICT_FILE}"
            );
            if decision == "pending" {
                let card_id = reply["card_id"].as_str().unwrap();
                let card = &ledger.cards()[card_id];
                assert_eq!(card.request_id, request_id, "{VERDICT_FILE}");
                assert_eq!(card.state, "pending", "{VERDICT_FILE}");
            } else {
                assert!(reply.get("card_id").is_none(), "{VERDICT_FILE}");
                assert!(ledger.cards().is_empty(), "{VERDICT_FILE}");
            }
        });
    }
}
