//! A Model Runner run can ask twice whether it may spend, for example when routing
//! moved it before anything was sent. Its usage then names the admission whose hold
//! it uses, because the run ID leads to the first one.

use super::*;
use crate::refresher::{
    broca_source::{tests as model_runner, BROCA_SOURCE_KEY},
    drain_once,
};

const RUN: &str = "run-7";
const AGAIN: &str = "routing-decision-2";
const DOLLAR: i64 = 1_000_000_000;

/// One fact of each kind that is billed: a request, a segment recorded without its
/// requests, and a batch call. All belong to [`RUN`].
fn facts() -> Vec<Value> {
    let samples =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/broca-attempt-facts-1119");
    let first_line = |file: &str, kind: Value| -> Value {
        std::fs::read_to_string(samples.join(file))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .find(|fact| fact["kind"] == kind)
            .unwrap()
    };
    let mut attempt = first_line(
        "pooled-key-fast-tier-cache-split.jsonl",
        json!("model_attempt"),
    );
    attempt["sent_at_ms"] = json!(NOW);
    let mut segment = first_line("no-attempt-before-the-usage-so-unmarked.jsonl", Value::Null);
    segment["occurred_at_ms"] = json!(NOW);
    let mut batch = crate::wire_map::system_one_fixture();
    batch["occurred_at_ms"] = json!(NOW);
    let mut facts = vec![attempt, segment, batch];
    for fact in &mut facts {
        fact["run_id"] = json!(RUN);
    }
    facts
}

/// Records the facts as the refresher does, and returns the event IDs in their order.
fn record(state: &SharedState, facts: &[Value]) -> Vec<String> {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("run-index.db");
    model_runner::create_store(&path, "second-admission", 1);
    for (seq, fact) in (1..).zip(facts) {
        let id = fact["fact_id"].as_str().unwrap();
        model_runner::add_segment(&path, seq, id, &fact.to_string());
    }
    let source = model_runner::source(&path);
    drain_once(state, &source, BROCA_SOURCE_KEY, 100, NOW).unwrap();
    let events: Vec<String> = column(state, "SELECT event_id FROM usage_event ORDER BY event_key");
    assert_eq!(events.len(), facts.len());
    events
}

fn column<T: rusqlite::types::FromSql>(state: &SharedState, sql: &str) -> Vec<T> {
    state
        .with_conn(|conn| {
            conn.prepare(sql)
                .and_then(|mut rows| rows.query_map([], |row| row.get(0))?.collect())
                .map_err(|error| error.to_string())
        })
        .unwrap()
}

fn linked_holds(state: &SharedState) -> Vec<Option<String>> {
    column(
        state,
        "SELECT l.request_id FROM usage_event e
         LEFT JOIN budget_event_link l ON l.event_id=e.event_key ORDER BY e.event_key",
    )
}

/// Both holds are open. The first is for two dollars, the second for three.
fn admitted_twice() -> (SharedState, String) {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":100}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let first = hold(&verdict(&state, request(RUN, 2), NOW)).to_owned();
    hold(&verdict(&state, request(AGAIN, 3), NOW));
    (state, first)
}

#[test]
fn budget_second_admission_every_billed_fact_uses_the_hold_it_names() {
    let (state, first) = admitted_twice();
    let mut facts = facts();
    for fact in &mut facts {
        fact["admission_id"] = json!(AGAIN);
    }
    let events = record(&state, &facts);
    assert_eq!(linked_holds(&state), vec![Some(AGAIN.to_owned()); 3]);

    // Nothing was sent under the first admission, so its hold is given back. The
    // second one keeps what the call hasn't used up yet.
    dispatch_with_clock(&state, OP_BUDGET_RELEASE, json!({"hold_id": first}), || NOW).unwrap();
    price_amount(&state, &events[0], DOLLAR);
    let after_grace = NOW + 120_000;
    state.reconcile_budget_at(after_grace, zone("UTC"));
    let status = dispatch_with_clock(&state, crate::ops::OP_LIMITS_STATUS, json!({}), || {
        after_grace
    })
    .unwrap();
    let day = &status["overall"]["day"];
    assert_eq!(day["priced_nanos"], DOLLAR);
    assert_eq!(day["held_nanos"], 2 * DOLLAR);
}

#[test]
fn budget_second_admission_a_fact_that_names_none_uses_the_hold_of_its_run() {
    let (state, _) = admitted_twice();
    record(&state, &facts());
    assert_eq!(linked_holds(&state), vec![Some(RUN.to_owned()); 3]);
}

/// With no limit in force at the second question, it got no hold. The first hold
/// must not take over what belongs to the second.
#[test]
fn budget_second_admission_without_a_hold_leaves_the_first_hold_alone() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":100}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    hold(&verdict(&state, request(RUN, 2), NOW));
    let mut facts = facts();
    for fact in &mut facts {
        fact["admission_id"] = json!(AGAIN);
    }
    record(&state, &facts);
    assert_eq!(linked_holds(&state), vec![None; 3]);
}
