//! The caller gets the owner from the service. The Tracker has to use that
//! owner before the summary's own attribution record or bill exists.

use super::*;

const AGENT: &str = "example-agent";
const PROJECT: &str = "example-project";
const KEY: &str = "apikey:anthropic-pool-key-2";

fn summary(id: &str, nanos: i64) -> Value {
    json!({"kind":"model", "request_id":id, "est_cost_nanos":nanos,
           "agent_id":AGENT, "project_id":PROJECT, "credential_id":KEY, "card":"never"})
}

#[test]
fn memory_owner_checks_each_limit_before_and_after_a_zero_placement() {
    for (scope, settings) in [
        ("alfonso", json!({"alfonso":{(AGENT):{"day_usd":0}}})),
        ("project", json!({"project":{(PROJECT):{"day_usd":0}}})),
        ("sign_in", json!({"sign_in":{(KEY):{"day_usd":0}}})),
        ("overall", json!({"overall":{"day_usd":0}})),
    ] {
        let state = test_state();
        limits(&state, settings);
        state.reconcile_budget_at(NOW, zone("UTC"));
        let initial = verdict(&state, summary("first", 1), NOW);
        let placed = verdict(&state, summary(RUN, 0), NOW);
        let id = hold(&placed);
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        assert_eq!(hold(&verdict(&state, summary(RUN, 0), NOW + 1)), id);
        // A step may omit the owner fields when it extends a known hold.
        let step = verdict(&state, extension("next", 1, id), NOW + 2);
        for reply in [initial, step] {
            assert_eq!(reply["decision"], "refuse", "{scope}");
            assert_eq!(reply["limit"]["scope"], scope);
        }
        state.with_budget_ledger(|ledger, _, _| {
            assert!(ledger.holds.by_increment("first").is_none());
            assert!(ledger.holds.by_increment("next").is_none());
            assert!(ledger.cards().is_empty());
        });
    }
}

#[test]
fn memory_owner_counts_the_attempt_once_against_the_checked_owner() {
    let state = test_state();
    limits(&state, json!({"alfonso":{(AGENT):{"day_usd":0.01}}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let approved = verdict(&state, summary(RUN, 10_000_000), NOW);
    let id = hold(&approved);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(
        hold(&verdict(&state, summary(RUN, 10_000_000), NOW + 1)),
        id
    );
    let mut attempt = facts().remove(0);
    attempt["session"]["session"] = json!("summary-child");
    attempt["admission_id"] = json!(RUN);
    let batch = [attempt];
    let ids = record(&state, &batch, NOW + 2);
    assert_eq!(ids.len(), 1);
    assert_eq!(linked_holds(&state), [Some(RUN.to_owned())]);
    // Epoch 2 tells the reader that the export restarted its sequence numbers.
    // It must deliver row 1 again instead of skipping past the old cursor.
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("run-index.db");
    model_runner::create_store(&path, "second-admission", 2);
    model_runner::add_segment(
        &path,
        1,
        batch[0]["fact_id"].as_str().unwrap(),
        &batch[0].to_string(),
    );
    let replay = drain_once(
        &state,
        &model_runner::source(&path),
        BROCA_SOURCE_KEY,
        100,
        NOW + 3,
    )
    .unwrap();
    assert_eq!(replay.events_recorded, 1);
    assert_eq!(replay.quarantined_redeliveries, 0);
    assert_eq!(linked_holds(&state), [Some(RUN.to_owned())]);
    price_amount(&state, &ids[0], 10_000_000);
    state.reconcile_budget_at(NOW + 4, zone("UTC"));
    let totals = state.budget_totals().unwrap();
    for scope in [
        Scope::Overall,
        Scope::Alfonso(AGENT.into()),
        Scope::Project(PROJECT.into()),
        Scope::SignIn(KEY.into()),
    ] {
        assert_eq!(totals.scopes[&scope].day_nanos, 10_000_000);
    }
    assert_eq!(
        verdict(&state, summary("over", 1), NOW + 5)["decision"],
        "refuse"
    );
    let mut other = summary("other", 1);
    other["agent_id"] = json!("another-agent");
    assert_eq!(verdict(&state, other, NOW + 5)["decision"], "allow");
}

#[test]
fn memory_owner_distinguishes_paid_search_from_project_and_personal_upkeep() {
    let state = test_state();
    limits(
        &state,
        json!({"alfonso":{(AGENT):{"day_usd":0}},"project":{(PROJECT):{"day_usd":0}}}),
    );
    state.reconcile_budget_at(NOW, zone("UTC"));
    let mut search = summary("search", 1);
    search["kind"] = json!("embedding");
    assert_eq!(verdict(&state, search, NOW)["limit"]["scope"], "alfonso");
    let project = json!({"request_id":"nightly","kind":"model","project_id":PROJECT,"est_cost_nanos":1,"card":"never"});
    assert_eq!(verdict(&state, project, NOW)["limit"]["scope"], "project");
    let personal =
        json!({"request_id":"personal","kind":"model","est_cost_nanos":1,"card":"never"});
    assert_eq!(verdict(&state, personal, NOW)["decision"], "allow");
}
