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
fn record(state: &SharedState, facts: &[Value], now: i64) -> Vec<String> {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("run-index.db");
    model_runner::create_store(&path, "second-admission", 1);
    for (seq, fact) in (1..).zip(facts) {
        let id = fact["fact_id"].as_str().unwrap();
        model_runner::add_segment(&path, seq, id, &fact.to_string());
    }
    let source = model_runner::source(&path);
    drain_once(state, &source, BROCA_SOURCE_KEY, 100, now).unwrap();
    column(state, "SELECT event_id FROM usage_event ORDER BY event_key")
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
    let events = record(&state, &facts, NOW);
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
    record(&state, &facts(), NOW);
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
    record(&state, &facts, NOW);
    assert_eq!(linked_holds(&state), vec![None; 3]);
}

/// What Model Runner recorded of three such runs: its questions to `budget.verdict`
/// with the replies, and the usage facts. The holds that routing places before are
/// in no file, so the test places them as routing does.
#[test]
fn budget_second_admission_recorded_runs_keep_one_hold_each() {
    const AT: i64 = 1_800_000_000_000;
    const SAMPLES: &str = "broca-second-admission-v1";
    const FIRST: &str = "example-run";
    const SECOND: &str = "example-run:00000000000000a1";
    assert_checksums(
        SAMPLES,
        "1326a7d7139560d82ca4778d44156a2abc9ae37c7f99a1e84019794a27f97aae",
    );
    let lines = |name: String| -> Vec<Value> {
        std::fs::read_to_string(sample_dir(SAMPLES).join(name))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    for (scenario, placed, calls) in [
        ("asked-again", vec![FIRST, SECOND], 3),
        ("moved", vec![SECOND], 2),
        ("conflict", vec![FIRST, SECOND], 1),
    ] {
        let state = test_state();
        limits(&state, json!({"overall":{"day_usd":100}}));
        state.reconcile_budget_at(AT, zone("UTC"));
        let holds: Vec<String> = placed
            .iter()
            .map(|id| hold(&verdict(&state, request(id, 1), AT)).to_owned())
            .collect();
        let real = |sample: &Value| {
            let number = sample.as_str().unwrap().strip_prefix("example-hold-");
            &holds[number.unwrap().parse::<usize>().unwrap() - 1]
        };
        for line in lines(format!("{scenario}.spending.jsonl")) {
            let method = line["request"]["method"].as_str().unwrap();
            let mut params = line["request"]["params"].clone();
            if let Some(id) = params.get_mut("hold_id") {
                *id = json!(real(id));
            }
            let finds_its_hold = method == OP_VERDICT && params.get("hold_id").is_none();
            let before = reserved(&state, AT);
            let mut reply = dispatch_with_clock(&state, method, params, || AT).unwrap();
            let mut expected = line["reply"]["result"].clone();
            if let Some(id) = expected.get_mut("hold_id") {
                *id = json!(real(id));
            }
            // The recorder replaced every time by the same number.
            for value in [&mut reply, &mut expected] {
                value.as_object_mut().unwrap().remove("hold_expires_at_ms");
            }
            assert_eq!(reply, expected, "{scenario}: {line}");
            if finds_its_hold {
                assert_eq!(reserved(&state, AT), before, "{scenario}: {line}");
            }
        }
        // Afterwards, because the usage often arrives when the hold is already released.
        record(&state, &lines(format!("{scenario}.usage.jsonl")), AT);
        assert_eq!(
            linked_holds(&state),
            vec![Some(SECOND.to_owned()); calls],
            "{scenario}"
        );
    }
}

fn reserved(state: &SharedState, now: i64) -> Value {
    let status =
        dispatch_with_clock(state, crate::ops::OP_LIMITS_STATUS, json!({}), || now).unwrap();
    status["overall"]["day"]["held_nanos"].clone()
}
