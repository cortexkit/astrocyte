//! A Model Runner run can ask twice whether it may spend, for example when routing
//! moved it before anything was sent. Its usage then names the admission whose hold
//! it uses, because the run ID leads to the first one.

use super::*;

mod memory_owner;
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
    let of_run = Some(RUN.to_owned());
    // The last fact is a batch call, which runs beside the run's steps.
    assert_eq!(linked_holds(&state), vec![of_run.clone(), of_run, None]);
}

/// A decision model runs beside its run's step. Its price counts, but the step still
/// needs what it reserved. With a hold of its own, the price reduces that one.
#[test]
fn budget_second_admission_a_decision_beside_the_step_leaves_its_reservation() {
    for (named, held) in [(None, 5 * DOLLAR), (Some(AGAIN), 4 * DOLLAR)] {
        let (state, _) = admitted_twice();
        let mut decision = facts().pop().unwrap();
        if let Some(named) = named {
            decision["admission_id"] = json!(named);
        }
        let events = record(&state, &[decision], NOW);
        price_amount(&state, &events[0], DOLLAR);
        state.reconcile_budget_at(NOW, zone("UTC"));
        let status =
            dispatch_with_clock(&state, crate::ops::OP_LIMITS_STATUS, json!({}), || NOW).unwrap();
        let day = &status["overall"]["day"];
        assert_eq!(day["priced_nanos"], DOLLAR, "{named:?}");
        assert_eq!(day["held_nanos"], held, "{named:?}");
    }
}

/// The batch has a three-dollar grant. Its first priced item must not free
/// the rest, even when the next item's usage has not arrived yet.
#[test]
fn budget_second_admission_batch_prices_use_one_grant_in_parts() {
    let item = |index: i64| {
        let mut fact = crate::wire_map::system_one_fixture();
        fact["fact_id"] = json!(format!("batch-item-{index}"));
        fact["item_index"] = json!(index);
        fact["occurred_at_ms"] = json!(NOW + index * 60_000);
        fact["run_id"] = json!(RUN);
        fact["admission_id"] = json!(AGAIN);
        fact
    };
    for count in 1..=3 {
        let (state, _) = admitted_twice();
        let now = NOW + count * 60_000;
        let items: Vec<_> = (0..count).map(item).collect();
        let events = record(&state, &items, now);
        assert_eq!(events.len(), items.len());
        for id in events {
            price_amount(&state, &id, DOLLAR);
        }
        state.reconcile_budget_at(now, zone("UTC"));
        let status =
            dispatch_with_clock(&state, crate::ops::OP_LIMITS_STATUS, json!({}), || now).unwrap();
        let day = &status["overall"]["day"];
        assert_eq!(day["priced_nanos"], count * DOLLAR);
        assert_eq!(day["held_nanos"], (5 - count) * DOLLAR);
        let matched = state
            .with_conn(astrocyte_core::budget_holds::store::read_matched)
            .unwrap();
        assert_eq!(matched[AGAIN].priced_nanos, i128::from(count * DOLLAR));
        assert_eq!(matched[AGAIN].newest_priced_ms, None);
    }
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
/// with the replies, and the usage facts. The holds that routing places are in no
/// file, so the test places them as routing does, before the question whose number is
/// given.
#[test]
fn budget_second_admission_recorded_runs_keep_one_hold_each() {
    const AT: i64 = 1_800_000_000_000;
    const SAMPLES: &str = "broca-second-admission-v1";
    const FIRST: &str = "example-run";
    const SECOND: &str = "example-run:00000000000000a1";
    assert_checksums(
        SAMPLES,
        "70db0dedbc2766fb632ab01e4d54f13258bbe28283d561eed9292d480ce75395",
    );
    let lines = |name: String| -> Vec<Value> {
        std::fs::read_to_string(sample_dir(SAMPLES).join(name))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    const OTHER_KEY: &str = "apikey:example-paid-a";
    const LIMITED_KEY: &str = "apikey:example-paid-b";
    let place = |state: &SharedState, id: &str, key: &str| {
        let mut params = request(id, 1);
        params["credential_id"] = json!(key);
        hold(&verdict(state, params, AT)).to_owned()
    };
    // A run that ends right after the move asks for its hold with the first key, to
    // give it back. The admission alone decides which hold it is.
    let asks_to_give_back = |state: &SharedState, its_hold: &str| {
        let mut last = request(SECOND, 0);
        last["credential_id"] = json!(OTHER_KEY);
        let before = reserved(state, SECOND);
        assert_eq!(hold(&verdict(state, last, AT)), its_hold);
        assert_eq!(reserved(state, SECOND), before);
    };
    for (scenario, limited, placed, calls) in [
        (
            "asked-again",
            json!({"overall":{"day_usd":100}}),
            vec![(0, FIRST), (0, SECOND)],
            3,
        ),
        // Its first key has no limit, so routing places the only hold at the move.
        (
            "moved",
            json!({"sign_in":{LIMITED_KEY:{"day_usd":100}}}),
            vec![(1, SECOND)],
            3,
        ),
        (
            "conflict",
            json!({"overall":{"day_usd":100}}),
            vec![(0, FIRST), (0, SECOND)],
            1,
        ),
    ] {
        let state = test_state();
        limits(&state, limited);
        state.reconcile_budget_at(AT, zone("UTC"));
        let mut holds = Vec::new();
        let mut asked = false;
        for (number, line) in lines(format!("{scenario}.spending.jsonl"))
            .into_iter()
            .enumerate()
        {
            for (_, id) in placed.iter().filter(|(before, _)| *before == number) {
                holds.push(place(&state, id, LIMITED_KEY));
            }
            let real = |sample: &Value| {
                let number = sample.as_str().unwrap().strip_prefix("example-hold-");
                &holds[number.unwrap().parse::<usize>().unwrap() - 1]
            };
            let method = line["request"]["method"].as_str().unwrap();
            let mut params = line["request"]["params"].clone();
            if method == OP_BUDGET_RELEASE && holds.len() == placed.len() {
                asks_to_give_back(&state, holds.last().unwrap());
                asked = true;
            }
            if let Some(id) = params.get_mut("hold_id") {
                *id = json!(real(id));
            }
            let finds_its_hold = method == OP_VERDICT && params.get("hold_id").is_none();
            let before = reserved(&state, SECOND);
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
                assert_eq!(reserved(&state, SECOND), before, "{scenario}: {line}");
            }
        }
        if !asked {
            asks_to_give_back(&state, holds.last().unwrap());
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

/// A cache refresh on a paid key asks for itself and names its own admission in its
/// usage, beside the run whose cache it keeps. Model Runner recorded both. The times
/// in the usage are changed to the test's.
#[test]
fn budget_second_admission_a_cache_refresh_uses_its_own_hold() {
    const SAMPLES: &str = "broca-refresh-spending-v1";
    assert_checksums(
        SAMPLES,
        "b22ec0eec80d37fabf29a2ed984179dd337534a6cfdc5dd0f9a2c7b4ab6b4102",
    );
    let read = |name: &str| -> Value {
        let text = std::fs::read(sample_dir(SAMPLES).join(name)).unwrap();
        serde_json::from_slice(&text).unwrap()
    };
    let ask = |state: &SharedState, name: &str| {
        dispatch_with_clock(state, OP_VERDICT, read(name), || NOW).unwrap()
    };
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":100}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let mut fact = read("warm-fact.json");
    let run = fact["run_id"].as_str().unwrap().to_owned();
    hold(&verdict(&state, request(&run, 2), NOW));

    let question = read("allowed.json");
    let refresh = question["request_id"].as_str().unwrap();
    let reply = ask(&state, "allowed.json");
    assert_eq!(reply["decision"], "allow");
    hold(&reply);
    assert_eq!(reserved(&state, refresh), Some(50_000));
    for time in ["occurred_at_ms", "pricing_at_ms"] {
        fact[time] = json!(NOW);
    }
    // The Credential Vault says who pays for this key. Here is none.
    fact["charge_basis"] = json!("metered_api");
    let events = record(&state, &[fact], NOW);
    assert_eq!(linked_holds(&state), vec![Some(refresh.to_owned())]);

    // Its price takes the place of its own estimate, and the turn keeps what it
    // reserved.
    price_amount(&state, &events[0], 40_000);
    state.reconcile_budget_at(NOW, zone("UTC"));
    let status =
        dispatch_with_clock(&state, crate::ops::OP_LIMITS_STATUS, json!({}), || NOW).unwrap();
    let day = &status["overall"]["day"];
    assert_eq!(day["priced_nanos"], 40_000);
    assert_eq!(day["held_nanos"], 2 * DOLLAR + 10_000);

    // At the limit the answer is "refuse" and no card.
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":0}, "at_limit":"card"}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    for name in ["refused.json", "unpriced.json"] {
        let reply = ask(&state, name);
        assert_eq!(reply["decision"], "refuse", "{name}: {reply}");
    }
}

/// What the hold was granted in all, or `None` without a hold.
fn reserved(state: &SharedState, id: &str) -> Option<i128> {
    state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger.holds.by_request(id)?;
        Some(hold.reservation(Default::default()).unwrap())
    })
}
