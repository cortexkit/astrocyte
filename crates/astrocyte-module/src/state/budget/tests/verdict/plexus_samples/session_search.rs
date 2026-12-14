use super::*;

const SET: &str = "plexus-session-search-v1";
const FILES: [(&str, &str); 2] = [
    (
        "01-broca-budget-verdict.request.json",
        "01-broca-usage.request.json",
    ),
    (
        "02-thalamus-budget-verdict.request.json",
        "02-thalamus-usage.request.json",
    ),
];

#[test]
fn plexus_session_search_samples_match_the_published_checksums() {
    let dir = sample_dir(SET);
    let manifest = std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest.as_bytes())),
        "c7519c201c68718479fd7aa36c7f5ea66e66afffc7066f945c4153db7514c588"
    );
    for (verdict_file, usage_file) in FILES {
        for name in [verdict_file, usage_file] {
            let entries: Vec<_> = manifest
                .lines()
                .filter_map(|line| {
                    let (hash, file) = line.split_once("  ")?;
                    (file == name).then_some(hash)
                })
                .collect();
            assert_eq!(entries.len(), 1, "{name}");
            assert_eq!(
                format!(
                    "{:x}",
                    Sha256::digest(std::fs::read(dir.join(name)).unwrap())
                ),
                entries[0],
                "{name}"
            );
        }
    }
}

#[test]
fn plexus_session_search_budget_and_unheld_ingest_project_without_alfonso() {
    for (verdict_file, usage_file) in FILES {
        let search = read_sample(SET, verdict_file);
        let report = read_sample(SET, usage_file);
        let now = report["params"]["occurred_at_ms"].as_i64().unwrap();
        let state = test_state();
        limits(
            &state,
            json!({"project":{"proj_example":{"day_usd":0.01}},"alfonso_default":{"day_usd":0.000001}}),
        );
        state.reconcile_budget_at(now - 1, zone("UTC"));
        let allowed = send(&state, verdict_file, &search, now - 1);
        hold(&allowed);

        let report_state = test_state();
        limits(
            &report_state,
            json!({"project":{"proj_example":{"day_usd":0.01}},"alfonso_default":{"day_usd":0.000001}}),
        );
        let recorded = send(&report_state, usage_file, &report, now);
        assert_eq!(recorded["disposition"], "recorded", "{usage_file}");
        let event_id = recorded["event_id"].as_str().unwrap();
        let link: (
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        ) = report_state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT s.project_id,s.agent_id,l.request_id,s.budget_request_id
                FROM usage_event e JOIN budget_event_stamp s ON s.event_id=e.event_key
                LEFT JOIN budget_event_link l ON l.event_id=e.event_key
                WHERE e.event_id=?1",
                    [event_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            link,
            (Some("proj_example".into()), None, None, None),
            "{usage_file}"
        );
        assert_eq!(usage_reports::run_pricing(&report_state, now + 1, false), 1);
        report_state.reconcile_budget_at(now + 1, zone("UTC"));
        let status =
            dispatch_with_clock(&report_state, OP_LIMITS_STATUS, json!({}), || now + 1).unwrap();
        assert_eq!(status["overall"]["day"]["priced_nanos"], 5_000_000);
        assert_eq!(
            status["project"]["proj_example"]["day"]["priced_nanos"],
            5_000_000
        );
        assert!(status["alfonso"].as_object().unwrap().is_empty());

        let refused_state = test_state();
        limits(
            &refused_state,
            json!({"project":{"proj_example":{"day_usd":0.005}},"alfonso_default":{"day_usd":0.000001}}),
        );
        refused_state.reconcile_budget_at(now - 1, zone("UTC"));
        let refused = send(&refused_state, verdict_file, &search, now - 1);
        assert_eq!(refused["decision"], "refuse");
        assert_eq!(refused["limit"]["scope"], "project");
        assert_eq!(refused["limit"]["id"], "proj_example");
    }
}
