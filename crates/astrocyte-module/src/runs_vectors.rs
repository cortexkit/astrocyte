//! Synthetic Runs wire vectors, regenerated through the real read dispatch.
use crate::{
    ops,
    state::{test_state, SharedState},
};
use astrocyte_core::ingest;
use rusqlite::params;
use serde_json::{json, Value};

mod broca_references;
mod check;
mod thalamus_references;
mod v2;
mod v2_1;
mod v2_3;
mod v2_4;

const SESSION: &str = "ses_SyntheticRuns7pUwcjKtrYmEu0ILcUmY92";
const RUN: &str = "run-sid-7pUwcjKtrYmEu0ILcUmY92";

fn state() -> SharedState {
    let state = test_state();
    state.with_conn(|c|{
        let events=[
            ("opencode",Some(SESSION),None,None,"alpha",10,"priced",vec![("input",Some(100)),("output",Some(20)),("reasoning",Some(5))]),
            ("opencode",Some(SESSION),None,None,"beta",20,"covered",vec![("input",Some(200)),("cache_read",Some(30))]),
            ("opencode",Some(SESSION),None,None,"alpha",30,"unpriced",vec![("output",Some(0))]),
            ("opencode",Some(SESSION),None,None,"beta",40,"pending",vec![("cache_write",None)]),
            ("broca",None,Some(RUN),None,"alpha",6,"priced",vec![("input",Some(5))]),
            ("broca",None,None,Some("flow_synthetic_batch"),"beta",7,"unpriced",vec![("input",Some(7))]),
            ("goose",Some("ses_SyntheticGooseTotal"),None,None,"alpha",8,"covered",vec![("input",Some(500))]),
        ];
        for (i,(producer,session,run,flow,model,time,outcome,measurements)) in events.into_iter().enumerate(){
            let mut request:ingest::EventRecordRequest=serde_json::from_value(json!({"producer":producer,"producer_ref":format!("synthetic-fact-{i}"),"session":session,"run_ref":run,"provider":"synthetic-provider","model":model,"occurred_at_ms":time,"work_class":if flow.is_some(){Some("batch-synthetic")}else{None},"charge_basis":if outcome=="covered"{"subscription_included"}else{"metered_api"},"measurements":measurements.iter().map(|(role,q)|json!({"role":role,"unit":"token","kind":"billed","source":"synthetic","quantity_units":q,"quantity_exponent":q.map(|_|0)})).collect::<Vec<_>>() })).unwrap();
            request.flow_ref=flow.map(str::to_owned);
            let tx=c.unchecked_transaction().unwrap();
            let id=ingest::record_event_in_tx(&tx,&request,100,ingest::DeliveryPath::Pushed).unwrap().event_id;
            tx.commit().unwrap();
            if outcome=="pending"{continue;}
            let tx=c.unchecked_transaction().unwrap();let priced=outcome=="priced";let covered=outcome=="covered";
            let currency=if priced||covered{Some("USD")}else{None};
            tx.execute("UPDATE usage_event SET pricing_generation=1,currency=?2 WHERE event_id=?1",params![id,currency]).unwrap();
            for (role,_) in measurements {
                let amount=match role{"input"=>31,"output"=>17,_=>7};
                tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,unpriced_reason,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms) VALUES((SELECT event_key FROM usage_event WHERE event_id=?1),?2,'token',1,?3,?4,?5,?6,?7,?8,?9,?10,?14,?11,?12,?13,'pricing_pass',100)",params![id,role,outcome,if covered{"subscription_included"}else{"metered_api"},i64::from(covered),currency,if priced{Some(amount)}else if covered{Some(0)}else{None},if outcome=="unpriced"{Some("no_rate")}else{None},if priced{Some(1)}else{None},if priced{Some(9)}else{None},if priced{Some("synthetic")}else{None},if priced{Some(100)}else{None},if priced{Some("{}")}else{None},if priced{Some("none")}else{None}]).unwrap();
            }
            tx.commit().unwrap();
        }
        Ok::<_,String>(())
    }).unwrap();
    state
}
fn served(state: &SharedState, method: &str, params: Value) -> Value {
    match ops::dispatch(state, method, params) {
        Ok(result) => json!({"result":result}),
        Err((code, message)) => json!({"error":{"code":code,"message":message}}),
    }
}

#[test]
fn runs_list_v2_dispatch_checks_version_bounds_and_cursor_scope() {
    let state = state();
    const COMPUTER: &str = "00000000000000000000000000000001";
    state.identify_budget_computer(Some(subc_protocol::MachineId::parse(COMPUTER).unwrap()));
    state
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction().unwrap();
            astrocyte_core::execution::drain_batch(&tx).unwrap();
            tx.commit().unwrap();
            Ok::<_, String>(())
        })
        .unwrap();
    let read = |params| served(&state, ops::OP_RUNS_LIST, params);
    let v2 = read(json!({"v":2,"from_ms":0,"to_ms":100,"include_unmanaged":true}));
    assert_eq!(v2["result"]["v"], 2);
    assert_eq!(
        v2["result"]["rows"][0]["key"],
        json!({"computer":COMPUTER,"kind":"run","id":{"runner":"broca","run_id":RUN}})
    );
    assert_eq!(
        v2["result"]["totals"]["earlier_calls"][0]["reason"],
        "not_a_run"
    );
    assert_eq!(v2["result"]["totals"]["unmanaged"][0]["harness"], "goose");
    assert_eq!(v2["result"]["totals"]["unmanaged"][1]["calls"], 4);
    for (params, error) in [
        (json!({"v":3,"from_ms":0,"to_ms":100}), "invalid_request"),
        (json!({"v":"2","from_ms":0,"to_ms":100}), "invalid_request"),
        (json!({"v":2,"from_ms":1,"to_ms":1}), "invalid_range"),
        (
            json!({"v":2,"from_ms":0,"to_ms":31_i64*86_400_000+1}),
            "range_too_large",
        ),
        (
            json!({"v":2,"from_ms":0,"to_ms":1,"limit":201}),
            "invalid_request",
        ),
        (
            json!({"v":2,"from_ms":0,"to_ms":100,"where":{"status":["new"]}}),
            "invalid_request",
        ),
        (
            json!({"v":2,"from_ms":0,"to_ms":100,"after":"not-a-cursor"}),
            "invalid_request",
        ),
    ] {
        assert_eq!(read(params)["error"]["code"], error);
    }
}

#[test]
fn runs_rows_and_detail_v2_dispatch_validate_requests() {
    let state = state();
    const COMPUTER: &str = "00000000000000000000000000000001";
    state.identify_budget_computer(Some(subc_protocol::MachineId::parse(COMPUTER).unwrap()));
    state
        .ordered_write(|tx| {
            astrocyte_core::execution::drain_batch(tx)?;
            Ok(((), false))
        })
        .unwrap();
    let key = json!({"computer":COMPUTER,"kind":"run","id":{"runner":"broca","run_id":RUN}});
    let read = |params| served(&state, ops::OP_RUNS_ROWS, params);
    let good = json!({"v":2,"keys":[key],"from_ms":0,"to_ms":100});
    assert_eq!(read(good.clone())["result"]["rows"][0]["key"], key);
    assert_eq!(
        read(json!({"v":2,"keys":vec![key.clone(); 200],"from_ms":0,"to_ms":100}))["result"]
            ["rows"][0]["key"],
        key
    );
    for (field, value) in [
        ("v", json!(1)),
        ("keys", json!(vec![key.clone(); 201])),
        (
            "keys",
            json!([{"computer":COMPUTER,"kind":"run","id":{"runner":"broca","run_id":""}}]),
        ),
        (
            "keys",
            json!([{"computer":COMPUTER,"kind":"run","id":{"runner":"broca","run_id":RUN},"extra":true}]),
        ),
        (
            "keys",
            json!([{"computer":COMPUTER,"kind":"job","id":{"job_kind":"seat","id":"attempt","extra":true}}]),
        ),
        ("where", json!({"status":["new"]})),
    ] {
        let mut bad = good.clone();
        bad[field] = value;
        assert_eq!(read(bad)["error"]["code"], "invalid_request", "{field}");
    }
    let detail = |params| served(&state, ops::OP_RUNS_DETAIL, params);
    let reply = detail(json!({"v":2,"key":key,"from_ms":10,"to_ms":100}));
    assert_eq!(reply["result"]["v"], 2);
    assert_eq!(reply["result"]["row"]["range"]["calls"], 0);
    assert_eq!(reply["result"]["row"]["whole"]["calls"], 1);
    assert_eq!(reply["result"]["items"][0]["occurred_at_ms"], 6);
    assert_eq!(
        detail(json!({"v":2,"key":key,"from_ms":10}))["error"]["code"],
        "invalid_range"
    );
    assert_eq!(
        detail(json!({"v":2,"key":key,"limit":201}))["error"]["code"],
        "invalid_request"
    );
}
