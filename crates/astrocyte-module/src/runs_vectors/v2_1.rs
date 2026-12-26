use super::{
    check::Vectors,
    v2::{broca_key, call, commit_facts, fixture, key, lifecycle, read, read_at, rows, save, NOW},
};
use crate::{
    ops,
    state::{SharedState, TableReads},
};
use astrocyte_core::{
    attribution::{self, Page, Publisher},
    execution,
    ingest::{self, DeliveryPath, EventRecordRequest},
    rate_era::{fetched, publish},
    report::{valuation::ValuationMaintenance, AtomMaintenance, SummaryMaintenance},
    run_event::{record_run_event, Kind, RunEvent, Runner},
};
use rusqlite::params;
use serde_json::{json, Value};
use std::time::{Duration, Instant};

const TURN: &str = "sample-payer-turn";
const NATIVE_HARNESS: &str = "Pi Native";
const NATIVE_SESSION: &str = "sample-native-session";

fn start(state: &SharedState, runner: Runner<'_>, session_ref: &str, at_ms: i64) {
    let event_key = format!("sample-start:{session_ref}");
    let event = RunEvent {
        event_key: &event_key,
        runner,
        kind: Kind::Started,
        session_ref,
        epoch: None,
        seq: None,
        at_ms,
        terminal: None,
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

fn thalamus_detail(state: &SharedState) -> Value {
    read(
        state,
        ops::OP_RUNS_DETAIL,
        json!({"v":2,"key":key("run", json!({"runner":"thalamus","turn_id":TURN}))}),
    )
}

fn thalamus_details() -> (Value, Value) {
    let state = fixture();
    start(
        &state,
        Runner::Thalamus {
            turn_id: TURN,
            harness: "pi",
            ended_at_ms: None,
        },
        "sample-bound-session-ref",
        80,
    );
    let without_payer = thalamus_detail(&state);
    assert_eq!(
        without_payer["result"]["row"]["transcript"],
        json!({"runner":"thalamus","session_ref":"sample-bound-session-ref"})
    );

    for (attempt, at, harness, session) in [
        ("sample-earliest", 90, NATIVE_HARNESS, NATIVE_SESSION),
        ("sample-later", 95, "Other Harness", "sample-other-session"),
    ] {
        let call_id = call(&state, "pi", attempt, at, None, false);
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO thalamus_payer_record
                     (attempt_id,seq,incarnation,harness,session,request_kind,recorded_at_ms,provider,model,auth_selection)
                     VALUES(?1,1,'sample',?2,?3,'main',?4,'sample-provider','sample-model','sample-auth')",
                    params![attempt, harness, session, at],
                ).unwrap();
                tx.execute("INSERT INTO thalamus_payer_call_identity VALUES(?1,?2)", params![attempt, call_id]).unwrap();
                tx.execute("INSERT INTO thalamus_payer_run_link VALUES(?1,?2,'sample-host-run')", params![attempt, TURN]).unwrap();
                execution::drain_batch(tx)?;
                Ok(((), true))
            })
            .unwrap();
    }
    let paired = thalamus_detail(&state);
    let row = &paired["result"]["row"];
    assert_eq!(
        row["runners"],
        json!([{"runner":"thalamus","harness":"pi"}])
    );
    assert_eq!(
        row["transcript"],
        json!({"runner":"thalamus","session_ref":"sample-bound-session-ref",
            "host_session":NATIVE_SESSION,"host_harness":NATIVE_HARNESS,"run_id":"sample-host-run"})
    );
    (without_payer, paired)
}

#[test]
fn runs_v2_transcript_preserves_the_payer_host_pair() {
    thalamus_details();
}

const DAY_MS: i64 = 86_400_000;
const RANGE_END: i64 = 2 * DAY_MS;
const PAID_JOB: &str = "bg_sample_paid";
const MULTI_CURRENCY_RUN: &str = "sample-multi-currency";

fn install_plan_and_rates(state: &SharedState) {
    let rate = json!([{"from_ms":0,"until_ms":null,"state":"value","value":{
        "state":"priced","units":1_000_000_000,"exponent":9,"currency":"USD",
        "unit_provenance":{"kind":"stated"}
    }}]);
    let history = serde_json::from_value(json!({
        "source":"synthetic","provider_id":"sample-provider","model_id":"sample-model",
        "fact_prefix":"rate.","eras":[],"served_by_key":{
            "rate.input":rate,"rate.cache_write.ttl.5m":rate,"rate.cache_write.ttl.1h":rate,
        }
    }))
    .unwrap();
    state.ordered_write(|tx| {
        tx.execute("INSERT INTO account_subscription
            (account_ref,provider,plan_name,recurring_cost_minor,currency,amount_exponent,period,effective_from_ms)
            VALUES('sample-account','sample-provider','sample-plan',20000,'USD',2,'month',0)", []).unwrap();
        publish(tx, &fetched(history, "sample-provider", "sample-model", None).unwrap(), RANGE_END).unwrap();
        Ok(((), false))
    }).unwrap();
}

fn record_money_call(
    state: &SharedState,
    label: &str,
    run: &str,
    at: i64,
    metered: Option<(&str, i64)>,
) {
    let measurement = |role, unit, quantity_units| {
        json!({
            "role":role,"unit":unit,"quantity_units":quantity_units,"quantity_exponent":0,
            "kind":"billed","source":"sample",
        })
    };
    let mut measurements = vec![measurement("input", "token", 100_000)];
    if metered.is_none() {
        measurements.extend([
            measurement("cache_write", "token_cache_5m", 30_000),
            measurement("cache_write", "token_cache_1h", 70_000),
        ]);
    }
    let request: EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca","producer_ref":label,"run_ref":run,
        "account_ref":metered.is_none().then_some("sample-account"),
        "provider":"sample-provider","model":"sample-model","occurred_at_ms":at,
        "charge_basis":if metered.is_some() { "metered_api" } else { "subscription_included" },
        "measurements":measurements,
    }))
    .unwrap();
    state.ordered_write(|tx| {
        let event = ingest::record_event_in_tx(tx, &request, RANGE_END, DeliveryPath::Read).unwrap().event_id;
        tx.execute("UPDATE usage_event SET pricing_generation=1,currency=?2 WHERE event_id=?1",
            params![event, metered.map_or("USD", |(currency, _)| currency)]).unwrap();
        if let Some((currency, nanos)) = metered {
            tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
                basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,
                resolved_at_ms,catalog_entry,origin,recorded_at_ms)
                SELECT event_key,'input','token',1,'priced',charge_basis,0,?2,?3,?3*10,9,'none','synthetic',?4,
                    '{}','pricing_pass',?4 FROM usage_event WHERE event_id=?1", params![event,currency,nanos,RANGE_END]).unwrap();
        } else {
            tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
                basis_covered,currency,charge_nanos,origin,recorded_at_ms)
                SELECT e.event_key,m.role,m.unit,1,'covered',e.charge_basis,1,'USD',0,'pricing_pass',?2
                FROM usage_event e JOIN measurement m USING(event_key) WHERE e.event_id=?1", params![event,RANGE_END]).unwrap();
        }
        execution::drain_batch(tx)?;
        Ok(((), true))
    }).unwrap();
}

fn publish_figures(state: &SharedState) {
    state
        .with_conn(|conn| {
            let deadline = Instant::now() + Duration::from_secs(30);
            let mut atoms = AtomMaintenance::default();
            loop {
                assert!(
                    Instant::now() < deadline,
                    "Runs atom maintenance did not drain"
                );
                if atoms.read_chunk(conn).unwrap() {
                    let tx = conn.unchecked_transaction().unwrap();
                    assert!(atoms.publish(&tx).unwrap());
                    tx.commit().unwrap();
                } else if !atoms.has_pending() {
                    break;
                }
            }
            let mut summaries = SummaryMaintenance::default();
            loop {
                assert!(Instant::now() < deadline, "Spend summary did not drain");
                if summaries.read_chunk(conn, RANGE_END).unwrap() {
                    let tx = conn.unchecked_transaction().unwrap();
                    summaries.publish(&tx, RANGE_END).unwrap();
                    tx.commit().unwrap();
                } else if !summaries.has_pending() {
                    break;
                }
            }
            let tx = conn.unchecked_transaction().unwrap();
            ValuationMaintenance::prepare(&tx).unwrap();
            tx.commit().unwrap();
            let mut valuation = ValuationMaintenance::default();
            loop {
                assert!(Instant::now() < deadline, "Runs valuation did not drain");
                if valuation.read_chunk(conn, i64::MAX).unwrap() {
                    let tx = conn.unchecked_transaction().unwrap();
                    assert!(valuation.publish(&tx).unwrap());
                    tx.commit().unwrap();
                } else if !valuation.has_pending() {
                    break;
                }
            }
            Ok(())
        })
        .unwrap();
}

fn money_fixture() -> SharedState {
    let state = fixture();
    install_plan_and_rates(&state);
    commit_facts(
        &state,
        vec![json!({
            "fact_id":"sample-paid-link","subject":{"kind":"session","runner":"broca","harness":"broca","session":"sample-job-session"},
            "effective_from_ms":1,"recorded_at_ms":1,"workload":"mason","job":{"kind":"worker","id":PAID_JOB},
        })],
    );
    lifecycle(
        &state,
        "sample-covered-run",
        "sample-job-session",
        100,
        None,
    );
    lifecycle(
        &state,
        "sample-metered-run",
        "sample-job-session",
        110,
        None,
    );
    start(
        &state,
        Runner::Broca {
            run_id: MULTI_CURRENCY_RUN,
            session: Some("sample-model-session"),
        },
        "sample-model-session-ref",
        120,
    );
    record_money_call(&state, "sample-covered", "sample-covered-run", 108, None);
    record_money_call(
        &state,
        "sample-metered",
        "sample-metered-run",
        114,
        Some(("USD", 250_000_000)),
    );
    record_money_call(
        &state,
        "sample-usd",
        MULTI_CURRENCY_RUN,
        124,
        Some(("USD", 125_000_000)),
    );
    record_money_call(
        &state,
        "sample-eur",
        MULTI_CURRENCY_RUN,
        128,
        Some(("EUR", 75_000_000)),
    );
    publish_figures(&state);
    state
}

fn money_vectors(vectors: &mut Vectors) {
    let state = money_fixture();
    let job = key("job", json!({"job_kind":"worker","id":PAID_JOB}));
    let run = broca_key(MULTI_CURRENCY_RUN);
    let request = |method, params| read_at(&state, method, params, RANGE_END);
    let list = request(
        ops::OP_RUNS_LIST,
        json!({"v":2,"from_ms":0,"to_ms":RANGE_END}),
    );
    let [model_row, job_row] = rows(&list) else {
        panic!("expected a job and a run: {list}")
    };
    assert_eq!(job_row["key"], job);
    assert_eq!(job_row["transcript"]["runs"].as_array().unwrap().len(), 2);
    assert_eq!(
        job_row["range"]["cost"],
        json!([{"currency":"USD","nanos":250_000_000}])
    );
    assert_eq!(
        job_row["range"]["tokens"],
        json!({"input":200_000,"cache_write":100_000,
        "cache_write_5m":30_000,"cache_write_1h":70_000})
    );
    // The $200 monthly fee is spread over 31 days in January.
    let day_fee = json!({"currency":"USD","nanos":6_451_612_903_i64});
    assert_eq!(job_row["range"]["fee_share"], day_fee);
    assert_eq!(job_row["range"]["deduced"]["nanos"], 6_701_612_903_i64);
    assert_eq!(list["result"]["totals"]["unspread_fees"], day_fee);
    assert_eq!(model_row["key"], run);
    assert_eq!(
        model_row["range"]["cost"],
        json!([
            {"currency":"EUR","nanos":75_000_000},{"currency":"USD","nanos":125_000_000}
        ])
    );
    assert_eq!(
        model_row["transcript"],
        json!({"runner":"broca","run_id":MULTI_CURRENCY_RUN,
        "session_ref":"sample-model-session-ref","session":"sample-model-session"})
    );
    save(vectors, "list-money.json", &list);

    let refreshed = request(
        ops::OP_RUNS_ROWS,
        json!({"v":2,"from_ms":0,"to_ms":RANGE_END,"keys":[run,job]}),
    );
    assert_eq!(rows(&refreshed), rows(&list));
    assert_eq!(refreshed["result"]["totals"], list["result"]["totals"]);
    save(vectors, "rows-money.json", &refreshed);

    let job_request = json!({"v":2,"key":job,"from_ms":0,"to_ms":RANGE_END,"limit":1});
    let first = request(ops::OP_RUNS_DETAIL, job_request.clone());
    assert_eq!(&first["result"]["row"], job_row);
    assert_eq!(first["result"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(first["result"]["items"][0]["occurred_at_ms"], 108);
    let after = &first["result"]["next"];
    assert!(after.is_string());
    save(vectors, "detail-job-first.json", &first);

    let mut next_request = job_request;
    next_request["after"] = after.clone();
    let next = request(ops::OP_RUNS_DETAIL, next_request);
    assert_eq!(&next["result"]["row"], job_row);
    let next_items = next["result"]["items"].as_array().unwrap();
    assert_eq!(next_items.len(), 1);
    assert_eq!(next_items[0]["occurred_at_ms"], 114);
    assert!(next["result"].get("next").is_none());
    save(vectors, "detail-job-next.json", &next);

    let model = request(
        ops::OP_RUNS_DETAIL,
        json!({"v":2,"key":run,"from_ms":0,"to_ms":RANGE_END}),
    );
    assert_eq!(&model["result"]["row"], model_row);
    save(vectors, "detail-model-runner.json", &model);
}

fn remove_fees(figures: &mut Value) {
    let figures = figures.as_object_mut().unwrap();
    figures.remove("fee_share").unwrap();
    figures.remove("deduced").unwrap();
}

/// The detail that another computer gets is the local one without its fee
/// figures, and no page of it may read the weights that divide a plan's fee.
#[test]
fn runs_detail_share_equals_the_local_detail_without_computing_fees() {
    let state = money_fixture();
    // This call is on the second day and its list value is not in the summaries
    // yet, so both replies must agree on a pending figure too.
    let late = DAY_MS + 5;
    record_money_call(&state, "sample-late", "sample-covered-run", late, None);
    let weights = TableReads::watch(&state, "valuation_cell");

    let job = key("job", json!({"job_kind":"worker","id":PAID_JOB}));
    for (range, periods) in [
        (
            json!({"from_ms":0,"to_ms":RANGE_END}),
            &["range", "whole"][..],
        ),
        (json!({}), &["whole"][..]),
    ] {
        let mut request = range;
        request["key"] = job.clone();
        request["limit"] = json!(2);
        for items in [2, 1] {
            let mut share_request = request.clone();
            share_request["v"] = json!(1);
            share_request["part"] = json!("runs_detail");
            share_request["now_ms"] = json!(RANGE_END);
            let (read_weights, shared) =
                weights.during(|| ops::dispatch_share_read(&state, share_request).unwrap());
            assert!(!read_weights, "a shared run detail read plan fee weights");

            let mut local_request = request.clone();
            local_request["v"] = json!(2);
            let (read_weights, reply) =
                weights.during(|| read_at(&state, ops::OP_RUNS_DETAIL, local_request, RANGE_END));
            assert!(read_weights, "the local detail divides the plan's fee");
            let mut local = reply["result"].clone();
            assert_eq!(local["row"]["whole"]["calls"], 3);
            for period in periods {
                let row = &mut local["row"];
                assert!(row[period]["fee_share"]["nanos"].as_i64().unwrap() > 0);
                remove_fees(&mut row[period]);
                remove_fees(&mut row["models"][0][period]);
            }
            assert_eq!(shared, local);
            assert_eq!(shared["items"].as_array().unwrap().len(), items);
            assert_eq!(shared.get("next").is_some(), items == 2);
            if let Some(next) = shared.get("next") {
                request["after"] = next.clone();
            }
        }
    }
}

fn diagnostics_vector(vectors: &mut Vectors) {
    let state = fixture();
    let run = "sample-diagnostics-run";
    let session = "sample-diagnostics-session";
    let project = "sample-project";
    let workspace = "sample-workspace";
    let head = "sample-alfonso";
    commit_facts(
        &state,
        vec![json!({
            "fact_id":"sample-diagnostics-attribution",
            "subject":{"kind":"session","runner":"broca","harness":"broca","session":session},
            "effective_from_ms":1,"recorded_at_ms":1,"project_id":project,"alfonso":head,
            "workload":"mason","task":"prefrontal.mason",
        })],
    );
    lifecycle(&state, run, session, 100, None);

    // A Model Runner call without an attempt uses the base tier. The catalog
    // can value its input but has no output rate.
    let rate = |units: i64| {
        json!([{"from_ms":0,"until_ms":null,"state":"value","value":{
            "state":"priced","units":units,"exponent":9,"currency":"USD",
            "unit_provenance":{"kind":"stated"},
        }}])
    };
    let history = serde_json::from_value(json!({
        "source":"synthetic","provider_id":"sample-provider","model_id":"sample-model",
        "fact_prefix":"rate.","eras":[],"served_by_key":{
            "rate.input":rate(1_000_000_000),"rate.input.above_context.100":rate(3_000_000_000),
        },
    }))
    .unwrap();
    let request: EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca","producer_ref":"sample-base-tier-call","run_ref":run,
        "provider":"sample-provider","model":"sample-model","occurred_at_ms":105,
        "charge_basis":"metered_api","measurements":[
            {"role":"input","unit":"token","kind":"billed","source":"sample","quantity_units":101,"quantity_exponent":0},
            {"role":"output","unit":"token","kind":"billed","source":"sample","quantity_units":7,"quantity_exponent":0},
        ],
    })).unwrap();
    state
        .ordered_write(|tx| {
            let placement = Page {
                facts: vec![
                    json!({"fact_id":"sample-project-placement","project_id":project,
                "workspace_id":workspace,"effective_from_ms":1,"recorded_at_ms":1}),
                ],
                through: json!(0),
                next: None,
            };
            attribution::commit_page(tx, Publisher::Entorhinal, None, &placement, NOW)?;
            publish(
                tx,
                &fetched(history, "sample-provider", "sample-model", None).unwrap(),
                NOW,
            )
            .unwrap();
            ingest::record_event_in_tx(tx, &request, NOW, DeliveryPath::Read).unwrap();
            execution::drain_batch(tx)?;
            Ok(((), true))
        })
        .unwrap();
    call(
        &state,
        "magic-context",
        "sample-context-summary",
        110,
        None,
        false,
    );
    call(&state, "pi", "sample-unlinked-pi-call", 115, None, false);
    publish_figures(&state);

    let reply = read_at(
        &state,
        ops::OP_RUNS_LIST,
        json!({"v":2,"from_ms":0,"to_ms":RANGE_END}),
        RANGE_END,
    );
    let [row] = rows(&reply) else {
        panic!("expected one diagnostics run: {reply}")
    };
    assert_eq!(row["key"], broca_key(run));
    for (field, expected) in [
        ("project_id", project),
        ("workspace", workspace),
        ("alfonso", head),
        ("workload", "mason"),
        ("task", "prefrontal.mason"),
    ] {
        assert_eq!(row[field], expected, "{field}");
    }
    let list_value = &row["range"]["list_value"];
    assert_eq!(
        list_value["unvalued"],
        json!({"by_reason":{"no_rate":1},"measurements":1,"tokens":7})
    );
    assert_eq!(list_value["base_rate_tier_untested_tokens"], 108);
    let earlier = reply["result"]["totals"]["earlier_calls"]
        .as_array()
        .unwrap();
    let reasons: Vec<_> = earlier
        .iter()
        .map(|group| (&group["reason"], &group["calls"]))
        .collect();
    assert_eq!(
        reasons,
        [
            (&json!("not_a_run"), &json!(1)),
            (&json!("recorded_before_run_data"), &json!(1))
        ]
    );
    save(vectors, "list-diagnostics.json", &reply);
}

#[test]
fn runs_v2_vectors_v2_1_match_real_dispatch_and_sha256sums() {
    record_cases(Vectors::new("usage-runs-v2.1"));
}

#[test]
fn runs_v2_vectors_v2_2_match_real_dispatch_and_sha256sums() {
    record_cases(Vectors::new("usage-runs-v2.2"));
}

fn record_cases(mut vectors: Vectors) {
    money_vectors(&mut vectors);
    let (without_payer, paired) = thalamus_details();
    save(&mut vectors, "detail-thalamus.json", &paired);
    save(
        &mut vectors,
        "detail-thalamus-no-payer.json",
        &without_payer,
    );
    diagnostics_vector(&mut vectors);
    vectors.finish();
}
