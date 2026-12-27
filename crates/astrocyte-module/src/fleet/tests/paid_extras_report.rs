use super::*;
use astrocyte_core::{ingest, plan_credit::PlanCredit};

const DAY: i64 = 86_400_000;
const NOW: i64 = 4 * DAY;

fn seed(state: &SharedState, ordinary: i64, paid: i64, (paid_at, estimate): (i64, bool)) {
    state.ordered_write(|tx| {
        for (model, nanos, at, mark) in [
            ("a-ordinary", ordinary, DAY + 1, None),
            ("z-paid", paid, paid_at, PlanCredit::new(false, Some(true))),
        ] {
            let mut call: ingest::EventRecordRequest = serde_json::from_value(json!({
                "producer":"broca","producer_ref":model,"provider":"openai","model":model,
                "occurred_at_ms":at,"charge_basis":"metered_api",
                "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture",
                    "quantity_units":1,"quantity_exponent":0}]
            })).unwrap();
            call.runner = Some("broca".into());
            call.resolved_credential = Some(if mark.is_some() { "chatgpt:openai" } else { "apikey:openai:fixture" }.into());
            call.plan_credit = mark;
            let event = ingest::record_event_in_tx(tx, &call, at, ingest::DeliveryPath::Read).unwrap().event_id;
            tx.execute("UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_id=?1", [&event]).unwrap();
            tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
                 SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',?2,1,9,'none','fixture',?3,?4,'pricing_pass',?3 FROM usage_event WHERE event_id=?1",
                (&event, nanos, at, json!({"credit_billing":{"price_is_estimated":estimate}}).to_string())).unwrap();
        }
        Ok(((), true))
    }).unwrap();
}

fn stripped(mut reply: Value) -> Value {
    fn strip(rows: &mut Value) {
        for row in rows.as_array_mut().unwrap() {
            row.as_object_mut().unwrap().remove("paid_extras");
        }
    }
    strip(&mut reply["rows"]);
    strip(&mut reply["totals"]);
    if let Some(computers) = reply.get_mut("computers").and_then(Value::as_array_mut) {
        for computer in computers {
            strip(&mut computer["totals"]);
        }
    }
    reply
}

#[test]
fn spend_report_paid_extras_dispatch_merges_range_and_computer_totals_from_new_and_older_peers() {
    let local = state(LOCAL);
    let peer = state(OWNER);
    seed(&local, 5, 20, (DAY + 2, false));
    seed(&peer, 7, 30, (2 * DAY + 1, true));
    let subset = |nanos, estimated_nanos, calls, estimated_calls| {
        json!({
            "nanos":nanos,"estimated_nanos":estimated_nanos,"calls":calls,
            "estimated_calls":estimated_calls,"unpriced_calls":0
        })
    };
    let mut params =
        json!({"grain":"range","timezone":"UTC","grouping":["model"],"from_ms":DAY,"to_ms":3*DAY});
    let read = |params: &Value| {
        ops::dispatch_with_clock(&local, ops::OP_REPORT, params.clone(), || NOW).unwrap()
    };
    let only_local = read(&params);
    assert_eq!(only_local["totals"][0]["paid_extras"], subset(20, 0, 1, 0));
    assert!(only_local["rows"][0].get("paid_extras").is_none());
    assert_eq!(only_local["rows"][1]["paid_extras"], subset(20, 0, 1, 0));

    let older = Arc::new(AtomicBool::new(false));
    let serve_older = older.clone();
    let daemon = Daemon::start(move |target, request| {
        let peer = peer.clone();
        let older = serve_older.load(Ordering::SeqCst);
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)]);
            }
            assert_eq!(target, "fed:owner:astrocyte");
            let mut part = tokio::task::spawn_blocking(move || {
                dispatch_share_read(&peer, request["params"].clone())
            })
            .await
            .unwrap()
            .unwrap();
            assert_eq!(part["rows"].as_array().unwrap().len(), 2);
            assert_eq!(part["rows"][1]["model"], "z-paid");
            assert_eq!(part["paid_extras"]["rows"][0][0], 1);
            part["rows"].as_array_mut().unwrap().reverse();
            part["paid_extras"]["rows"][0][0] = json!(0);
            if older {
                part.as_object_mut().unwrap().remove("paid_extras");
            }
            Reply::Result(part)
        }
    });
    daemon.install(&local);
    params["computers"] = json!("fleet");
    let fleet = read(&params);
    assert_eq!(fleet["totals"][0]["total_nanos"], 62);
    assert_eq!(fleet["totals"][0]["paid_extras"], subset(50, 30, 2, 1));
    assert_eq!(fleet["rows"].as_array().unwrap().len(), 2);
    assert_eq!(fleet["rows"][0]["model"], "a-ordinary");
    assert!(fleet["rows"][0].get("paid_extras").is_none());
    assert_eq!(fleet["rows"][1]["model"], "z-paid");
    assert_eq!(fleet["rows"][1]["paid_extras"], subset(50, 30, 2, 1));
    assert_eq!(
        fleet["computers"][0]["totals"][0]["paid_extras"],
        subset(20, 0, 1, 0)
    );
    assert_eq!(
        fleet["computers"][1]["totals"][0]["paid_extras"],
        subset(30, 30, 1, 1)
    );

    older.store(true, Ordering::SeqCst);
    let older = read(&params);
    assert_eq!(older["totals"][0]["paid_extras"], subset(20, 0, 1, 0));
    assert!(older["computers"][1]["totals"][0]
        .get("paid_extras")
        .is_none());
    assert_eq!(stripped(older), stripped(fleet));
}
