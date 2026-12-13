use super::check::Vectors;
use crate::{
    ops,
    state::{test_state, SharedState},
};
use astrocyte_core::{
    attribution::{self, Page, Publisher},
    ingest::{self, DeliveryPath, EventRecordRequest},
    run_event::{record_run_event, Kind, RunEvent, Runner},
};
use rusqlite::params;
use serde_json::{json, Value};

const COMPUTER: &str = "00000000000000000000000000000001";
pub(super) const NOW: i64 = 200;

pub(super) fn fixture() -> SharedState {
    let state = test_state();
    state.identify_budget_computer(Some(COMPUTER.parse().unwrap()));
    state
}

pub(super) fn read(state: &SharedState, method: &str, params: Value) -> Value {
    read_at(state, method, params, NOW)
}

pub(super) fn read_at(state: &SharedState, method: &str, params: Value, now: i64) -> Value {
    match ops::dispatch_with_clock(state, method, params, || now) {
        Ok(result) => json!({"result":result}),
        Err((code, message)) => json!({"error":{"code":code,"message":message}}),
    }
}

fn list(state: &SharedState, filter: Value, limit: u32, after: Value, unmanaged: bool) -> Value {
    read(
        state,
        ops::OP_RUNS_LIST,
        json!({
            "v":2,"from_ms":0,"to_ms":250,"where":filter,"limit":limit,
            "after":after,"include_unmanaged":unmanaged,
        }),
    )
}

fn refresh(state: &SharedState, filter: Value, before: &Value) -> Value {
    let keys: Vec<_> = rows(before).iter().map(|row| &row["key"]).collect();
    read(
        state,
        ops::OP_RUNS_ROWS,
        json!({"v":2,"from_ms":0,"to_ms":250,"where":filter,"keys":keys}),
    )
}

pub(super) fn rows(reply: &Value) -> &[Value] {
    reply["result"]["rows"]
        .as_array()
        .unwrap_or_else(|| panic!("expected rows: {reply}"))
}

pub(super) fn save(vectors: &mut Vectors, name: &str, reply: &Value) {
    vectors.record(name, &serde_json::to_vec(reply).unwrap());
}

fn save_published_thalamus_list(vectors: &mut Vectors, name: &str, mut reply: Value) {
    // Keep host_session but omit host_harness to match the published v2 bytes.
    for row in reply["result"]["rows"].as_array_mut().unwrap() {
        if row["transcript"]["runner"] == "thalamus" {
            row["transcript"]
                .as_object_mut()
                .unwrap()
                .remove("host_harness");
        }
    }
    save(vectors, name, &reply);
}

pub(super) fn key(kind: &str, id: Value) -> Value {
    json!({"computer":COMPUTER,"kind":kind,"id":id})
}

pub(super) fn broca_key(run: &str) -> Value {
    key("run", json!({"runner":"broca","run_id":run}))
}

pub(super) fn commit_facts(state: &SharedState, facts: Vec<Value>) {
    let page = Page {
        facts,
        through: json!(0),
        next: None,
    };
    state
        .ordered_write(|tx| {
            let changed = attribution::commit_page(tx, Publisher::Prefrontal, None, &page, NOW)?;
            Ok(((), changed))
        })
        .unwrap();
}

fn frozen_facts(source: &str) -> Vec<Value> {
    let reply: Value = serde_json::from_str(source).unwrap();
    serde_json::from_value::<Page>(reply["result"].clone())
        .unwrap()
        .facts
}

pub(super) fn lifecycle(
    state: &SharedState,
    run: &str,
    session: &str,
    at: i64,
    terminal: Option<&str>,
) {
    let event_key = format!("{run}:{}", if terminal.is_some() { "end" } else { "start" });
    let event = RunEvent {
        event_key: &event_key,
        runner: Runner::Broca {
            run_id: run,
            session: Some(session),
        },
        kind: if terminal.is_some() {
            Kind::Ended
        } else {
            Kind::Started
        },
        session_ref: session,
        epoch: None,
        seq: None,
        at_ms: at,
        terminal,
        error_class: None,
        body: event_key.as_bytes(),
    };
    state
        .ordered_write(|tx| {
            record_run_event(tx, &event, &event_key, NOW).unwrap();
            Ok(((), false))
        })
        .unwrap();
}

pub(super) fn call(
    state: &SharedState,
    producer: &str,
    name: &str,
    at: i64,
    run: Option<&str>,
    covered: bool,
) -> String {
    let mut request: EventRecordRequest = serde_json::from_value(json!({
        "producer":producer,"producer_ref":name,"session":"sample-session","run_ref":run,
        "provider":"sample-provider","model":"sample-model","occurred_at_ms":at,
        "charge_basis": if covered { "subscription_included" } else { "metered_api" },
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"sample",
        "quantity_units":at,"quantity_exponent":0}],
    }))
    .unwrap();
    if producer == "pi" {
        request.runner = Some("thalamus".into());
    }
    state.ordered_write(|tx| {
        let event_id = ingest::record_event_in_tx(tx, &request, NOW, DeliveryPath::Read).unwrap().event_id;
        if covered {
            tx.execute("UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_id=?1", [&event_id]).unwrap();
            tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,origin,recorded_at_ms)
                SELECT event_key,'input','token',1,'covered','subscription_included',1,'USD',0,'pricing_pass',?2
                FROM usage_event WHERE event_id=?1", params![event_id,NOW]).unwrap();
        }
        astrocyte_core::execution::drain_batch(tx)?;
        Ok((event_id, true))
    }).unwrap()
}

fn link_pi_turn(state: &SharedState, call_id: &str) {
    state.ordered_write(|tx| {
        // The payer link is mirrored evidence, not a Thalamus lifecycle event.
        tx.execute_batch("INSERT INTO thalamus_payer_record
            (attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,provider,model,auth_selection)
            VALUES('sample-attempt',1,'sample','pi','sample-session','main',90,'sample-provider','sample-model','sample-auth')").unwrap();
        tx.execute("INSERT INTO thalamus_payer_call_identity VALUES('sample-attempt',?1)", [call_id]).unwrap();
        tx.execute_batch("INSERT INTO thalamus_payer_run_link VALUES('sample-attempt','sample-pi-turn','sample-pi-run')").unwrap();
        astrocyte_core::execution::drain_batch(tx)?;
        Ok(((), true))
    }).unwrap();
}

fn work_and_runner(vectors: &mut Vectors) {
    let state = fixture();
    let mut mason_facts = frozen_facts(include_str!(
        "../../test-vectors/attribution-facts-v2/mason-follow-up.json"
    ));
    let done = mason_facts.pop().unwrap();
    commit_facts(&state, mason_facts);
    for (run, started_at) in [("run_mason_initial", 103), ("run_mason_follow_up", 110)] {
        lifecycle(&state, run, "alfonso:bg_mason_sample", started_at, None);
    }
    call(
        &state,
        "broca",
        "initial-call",
        108,
        Some("run_mason_initial"),
        true,
    );
    call(
        &state,
        "broca",
        "follow-up-call",
        114,
        Some("run_mason_follow_up"),
        false,
    );
    let pi_call = call(&state, "pi", "pi-call", 90, None, false);
    link_pi_turn(&state, &pi_call);
    call(&state, "codex", "unmanaged-call", 93, None, false);
    call(&state, "colliculus", "media-call", 95, None, false);
    let pi_fact = json!({
        "fact_id":"pi-owner","subject":{"kind":"session","runner":"thalamus-harness",
            "harness":"pi","session":"sample-session"},
        "alfonso":"sample-head","workload":"interactive","effective_from_ms":1,"recorded_at_ms":1,
    });
    commit_facts(
        &state,
        vec![
            pi_fact.clone(),
            json!({
                "fact_id":"gather-job","subject":{"kind":"job","job_kind":"sidekick","id":"sk_sample_gather"},
                "started_at_ms":130,"effective_from_ms":130,"recorded_at_ms":130,
                "workload":"sidekick","task":"prefrontal.sidekick.gather","title":"Gather context",
            }),
        ],
    );
    state.job_fact_currency().caught_up_for_test();

    let mason = key("job", json!({"job_kind":"worker","id":"bg_mason_sample"}));
    let gather = key(
        "job",
        json!({"job_kind":"sidekick","id":"sk_sample_gather"}),
    );
    let pi = key(
        "run",
        json!({"runner":"thalamus","turn_id":"sample-pi-turn"}),
    );

    let inclusive = list(&state, json!({}), 50, Value::Null, true);
    let exclusive = list(&state, json!({}), 50, Value::Null, false);
    let totals = &inclusive["result"]["totals"];
    assert_eq!(totals["executions"], 3);
    assert_eq!(totals["unmanaged"][0]["harness"], "codex");
    assert_eq!(totals["unmanaged"][0]["calls"], 1);
    assert_eq!(totals["earlier_calls"][0]["reason"], "not_a_run");
    assert_eq!(totals["earlier_calls"][0]["calls"], 1);
    assert_eq!(totals["covered_by_plan_calls"], 1);
    assert!(exclusive["result"]["totals"].get("unmanaged").is_none());
    assert_eq!(rows(&inclusive), rows(&exclusive));
    save_published_thalamus_list(vectors, "list-with-unmanaged.json", inclusive);
    save_published_thalamus_list(vectors, "list-without-unmanaged.json", exclusive);

    let work = json!({"work":[{"workload":"mason"},{"workload":"sidekick","task":"prefrontal.sidekick.gather"}]});
    let work_list = list(&state, work.clone(), 50, Value::Null, false);
    assert_eq!(work_list["result"]["totals"]["executions"], 2);
    assert_eq!(rows(&work_list)[0]["key"], gather);
    assert_eq!(rows(&work_list)[0]["no_calls"], true);
    assert_eq!(rows(&work_list)[1]["key"], mason);
    assert_eq!(rows(&work_list)[1]["whole"]["calls"], 2);
    assert_eq!(
        rows(&work_list)[1]["transcript"]["runs"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    save(vectors, "list-work-filter.json", &work_list);

    let runners = json!({"runner":[{"runner":"broca"},{"runner":"thalamus","harness":"pi"}]});
    let runner_list = list(&state, runners.clone(), 50, Value::Null, false);
    assert_eq!(runner_list["result"]["totals"]["executions"], 2);
    assert_eq!(rows(&runner_list)[0]["key"], mason);
    assert_eq!(rows(&runner_list)[1]["key"], pi);
    assert_eq!(rows(&runner_list)[1]["start_source"], "first_call");
    save_published_thalamus_list(vectors, "list-runner-filter.json", runner_list);

    let mut running_work = work;
    running_work["status"] = json!(["running"]);
    let running_before = list(&state, running_work.clone(), 50, Value::Null, false);
    assert_eq!(rows(&running_before), rows(&work_list));
    commit_facts(&state, vec![done]);
    let work_refresh = refresh(&state, running_work.clone(), &running_before);
    assert_eq!(work_refresh["result"]["left"], json!([mason]));
    assert_eq!(rows(&work_refresh)[0]["key"], gather);
    assert_eq!(
        work_refresh["result"]["totals"],
        list(&state, running_work, 50, Value::Null, false)["result"]["totals"]
    );
    save(vectors, "rows-work-left.json", &work_refresh);

    let mut owner_runners = runners;
    owner_runners["alfonso"] = json!([null, "sample-head"]);
    let owner_before = list(&state, owner_runners.clone(), 50, Value::Null, false);
    assert_eq!(rows(&owner_before).len(), 2);
    assert_eq!(rows(&owner_before)[1]["alfonso"], "sample-head");
    let mut new_pi_fact = pi_fact;
    new_pi_fact["fact_id"] = json!("pi-new-owner");
    new_pi_fact["supersedes"] = json!("pi-owner");
    new_pi_fact["recorded_at_ms"] = json!(140);
    new_pi_fact["alfonso"] = json!("another-head");
    commit_facts(&state, vec![new_pi_fact]);
    let runner_refresh = refresh(&state, owner_runners.clone(), &owner_before);
    assert_eq!(runner_refresh["result"]["left"], json!([pi]));
    assert_eq!(rows(&runner_refresh)[0]["key"], mason);
    assert_eq!(
        runner_refresh["result"]["totals"],
        list(&state, owner_runners, 50, Value::Null, false)["result"]["totals"]
    );
    save(vectors, "rows-runner-left.json", &runner_refresh);

    let detail = read(&state, ops::OP_RUNS_DETAIL, json!({"v":2,"key":mason}));
    let ranged = read(
        &state,
        ops::OP_RUNS_DETAIL,
        json!({"v":2,"key":mason,"from_ms":112,"to_ms":125}),
    );
    assert!(detail["result"]["row"].get("range").is_none());
    assert!(detail["result"]["row"]["models"][0].get("range").is_none());
    assert_eq!(ranged["result"]["row"]["range"]["calls"], 1);
    assert_eq!(ranged["result"]["row"]["whole"]["calls"], 2);
    assert_eq!(detail["result"]["items"], ranged["result"]["items"]);
    assert_eq!(detail["result"]["items"].as_array().unwrap().len(), 2);
    save(vectors, "detail-whole.json", &detail);
    save(vectors, "detail-range.json", &ranged);
}

fn retry(vectors: &mut Vectors) {
    let state = fixture();
    commit_facts(
        &state,
        frozen_facts(include_str!(
            "../../test-vectors/attribution-facts-v2/worker-retry.json"
        )),
    );
    for (run, session, at) in [
        ("run_worker_first", "alfonso:bg_worker_first", 103),
        ("run_worker_retry", "alfonso:bg_worker_retry", 123),
    ] {
        lifecycle(&state, run, session, at, None);
    }
    let reply = list(&state, json!({}), 50, Value::Null, false);
    assert_eq!(reply["result"]["totals"]["executions"], 2);
    assert_eq!(rows(&reply)[0]["key"]["id"]["id"], "bg_worker_retry");
    assert_eq!(rows(&reply)[1]["key"]["id"]["id"], "bg_worker_first");
    assert_eq!(rows(&reply)[0]["status"], "succeeded");
    assert_eq!(rows(&reply)[1]["status"], "failed");
    save(vectors, "list-worker-retry.json", &reply);
}

fn paging_and_refusals(vectors: &mut Vectors) {
    let state = fixture();
    lifecycle(&state, "paging-newer", "page-session", 180, None);
    lifecycle(
        &state,
        "end-first",
        "timing-session",
        140,
        Some("completed"),
    );
    lifecycle(&state, "paging-older", "page-session", 110, None);
    lifecycle(&state, "paging-tail", "tail-session", 90, None);
    let first = list(&state, json!({}), 2, Value::Null, false);
    let cursor = first["result"]["next"].clone();
    assert!(cursor.is_string());
    assert_eq!(rows(&first)[0]["key"], broca_key("paging-newer"));
    let missing_start = &rows(&first)[1];
    assert_eq!(missing_start["key"], broca_key("end-first"));
    assert_eq!(missing_start["start_source"], "unknown");
    assert!(missing_start.get("started_at_ms").is_none());
    assert_eq!(missing_start["ended_at_ms"], 140);
    save(vectors, "list-first-page.json", &first);

    commit_facts(
        &state,
        vec![json!({
            "fact_id":"late-job-link","subject":{"kind":"session","runner":"broca","harness":"broca","session":"page-session"},
            "effective_from_ms":1,"recorded_at_ms":190,"workload":"mason",
            "job":{"kind":"worker","id":"bg_late_group"},
        })],
    );
    lifecycle(&state, "end-first", "timing-session", 145, None);
    let continuation = list(&state, json!({}), 2, cursor.clone(), false);
    let job = key("job", json!({"job_kind":"worker","id":"bg_late_group"}));
    assert_eq!(rows(&continuation)[0]["key"], job);
    assert_eq!(rows(&continuation)[0]["sort_start_ms"], 110);
    assert_eq!(rows(&continuation)[1]["key"], broca_key("paging-tail"));
    let retired = continuation["result"]["retired"].as_array().unwrap();
    assert_eq!(retired.len(), 2);
    for run in ["paging-older", "paging-newer"] {
        assert!(retired.contains(&json!({"key":broca_key(run),"replaced_by":job})));
    }
    save(vectors, "list-next-page-retired.json", &continuation);

    let refresh = refresh(&state, json!({}), &first);
    let start_late = &rows(&refresh)[0];
    assert_eq!(start_late["key"], missing_start["key"]);
    assert_eq!(start_late["sort_start_ms"], missing_start["sort_start_ms"]);
    assert_eq!(start_late["started_at_ms"], 145);
    assert_eq!(start_late["ended_at_ms"], 140);
    assert_eq!(start_late["status"], "succeeded");
    assert_eq!(
        refresh["result"]["retired"],
        json!([{"key":broca_key("paging-newer"),"replaced_by":job}])
    );
    save(vectors, "rows-late-start.json", &refresh);

    for (name, reply, code) in [
        (
            "list-range-too-large.json",
            read(
                &state,
                ops::OP_RUNS_LIST,
                json!({"v":2,"from_ms":0,"to_ms":31_i64*86_400_000+1}),
            ),
            "range_too_large",
        ),
        (
            "list-mismatched-cursor.json",
            list(&state, json!({}), 2, cursor, true),
            "invalid_request",
        ),
        (
            "rows-too-many-keys.json",
            read(
                &state,
                ops::OP_RUNS_ROWS,
                json!({"v":2,"from_ms":0,"to_ms":250,"keys":vec![job;201]}),
            ),
            "invalid_request",
        ),
        (
            "rows-malformed-key.json",
            read(
                &state,
                ops::OP_RUNS_ROWS,
                json!({"v":2,"from_ms":0,"to_ms":250,"keys":[broca_key("")]}),
            ),
            "invalid_request",
        ),
    ] {
        assert_eq!(reply["error"]["code"], code);
        save(vectors, name, &reply);
    }
}

#[test]
fn runs_v2_vectors_match_real_dispatch_and_sha256sums() {
    let mut vectors = Vectors::new("usage-runs-v2");
    work_and_runner(&mut vectors);
    retry(&mut vectors);
    paging_and_refusals(&mut vectors);
    vectors.finish();
}
