use super::v2::{broca_key, fixture, read_at, rows};
use crate::{
    fleet::tests::{computer, roster, Daemon, Reply},
    ops,
    state::{test_state, SharedState},
};
use astrocyte_core::{
    ingest::{self, DeliveryPath, EventRecordRequest},
    plan_credit::PlanCredit,
};
use rusqlite::params;
use serde_json::{json, Value};

const START: i64 = 1_736_812_800_000; // 14 January 2025, 00:00 UTC
const END: i64 = START + 86_400_000;
const SIGN_IN: &str = "oauth:anthropic:fixture";
const PEER: &str = "00000000000000000000000000000002";
const CONFIRMED: Option<PlanCredit> = Some(PlanCredit {
    paid_credits: false,
    provider_paid_credits: Some(true),
});
const ROUTED: Option<PlanCredit> = Some(PlanCredit {
    paid_credits: true,
    provider_paid_credits: None,
});
const PRICE_CONFIRMED: &str = r#"{"credit_billing":{"price_is_estimated":false}}"#;
const PRICE_ESTIMATED: &str = r#"{"credit_billing":{"price_is_estimated":true}}"#;

fn call(
    state: &SharedState,
    name: &str,
    run: Option<&str>,
    offset: i64,
    mark: Option<PlanCredit>,
    price: Option<(&str, i64, &str)>,
) {
    let at = START + offset;
    let mut request: EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca","producer_ref":name,"session":run,"run_ref":run,
        "provider":"anthropic","model":"fixture-model","occurred_at_ms":at,
        "charge_basis":"metered_api","auth_selection":"fixture-alias",
        "measurements":if price.is_some() {json!([{"role":"input","unit":"token","kind":"billed",
            "source":"fixture","quantity_units":3,"quantity_exponent":0}])} else {json!([])},
    }))
    .unwrap();
    request.resolved_credential = Some(SIGN_IN.into());
    request.runner = Some("broca".into());
    request.plan_credit = mark;
    state
        .ordered_write(|tx| {
            let id = ingest::record_event_in_tx(tx, &request, at, DeliveryPath::Read)
                .unwrap()
                .event_id;
            if let Some((currency, nanos, catalog)) = price {
                tx.execute(
                    "UPDATE usage_event SET pricing_generation=1,currency=?2 WHERE event_id=?1",
                    params![id, currency],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
                        charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,
                        floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
                     SELECT event_key,'input','token',1,'priced','metered_api',0,?2,?3,1,9,
                        'none','fixture',occurred_at_ms,?4,'pricing_pass',recorded_at_ms
                     FROM usage_event WHERE event_id=?1",
                    params![id, currency, nanos, catalog],
                )
                .unwrap();
            }
            astrocyte_core::execution::drain_batch(tx)?;
            Ok(((), true))
        })
        .unwrap();
}

fn extras(nanos: i64, estimated_nanos: i64, calls: u64, estimated: u64, unpriced: u64) -> Value {
    json!({"nanos":nanos,"estimated_nanos":estimated_nanos,"calls":calls,
        "estimated_calls":estimated,"unpriced_calls":unpriced})
}

fn read(state: &SharedState, method: &str, params: Value) -> Value {
    read_at(state, method, params, END)
}

fn flags(payer: bool, price: bool) -> Value {
    json!({"payer_is_estimated":payer,"price_is_estimated":price})
}

#[test]
fn runs_paid_extras_dispatch_clips_rows_and_models_but_keeps_all_detail_items() {
    let state = fixture();
    state
        .ordered_write(|tx| {
            tx.execute(
                "INSERT INTO vault_allowance_history VALUES(?1,'2025-01','1','usd',?2)",
                (SIGN_IN, START),
            )
            .unwrap();
            Ok(((), false))
        })
        .unwrap();
    state.reconcile_budget_in_utc_for_test(END);
    let three = 3_000_000_000;
    call(
        &state,
        "spend",
        Some("paid"),
        10,
        CONFIRMED,
        Some(("USD", three, PRICE_ESTIMATED)),
    );
    call(
        &state,
        "zero",
        Some("paid"),
        20,
        CONFIRMED,
        Some(("USD", 0, PRICE_CONFIRMED)),
    );
    call(&state, "missing", Some("paid"), 30, ROUTED, None);
    call(
        &state,
        "eur",
        Some("paid"),
        40,
        ROUTED,
        Some(("EUR", 5, PRICE_ESTIMATED)),
    );
    call(&state, "earlier", None, 50, CONFIRMED, None);
    let not_paid = PlanCredit::new(true, Some(false));
    call(&state, "not-paid", Some("ordinary"), 60, not_paid, None);
    call(&state, "ordinary-item", Some("paid"), 70, None, None);

    let list = read(
        &state,
        ops::OP_RUNS_LIST,
        json!({"v":2,"from_ms":START,"to_ms":END}),
    );
    let totals = &list["result"]["totals"];
    assert_eq!(totals["paid_extras"], extras(three, three, 4, 2, 2));
    assert_eq!(totals["earlier_calls"][0]["reason"], "not_a_run");
    assert_eq!(
        totals["earlier_calls"][0]["paid_extras"],
        extras(0, 0, 1, 0, 1)
    );
    assert_eq!(
        totals["cost"],
        json!([{"currency":"EUR","nanos":5},{"currency":"USD","nanos":2_000_000_000}])
    );
    assert_eq!(totals["allowance_credit"]["nanos"], 1_000_000_000);

    let ordinary = broca_key("ordinary");
    let refresh = read(
        &state,
        ops::OP_RUNS_ROWS,
        json!({"v":2,"keys":[ordinary],"from_ms":START,"to_ms":END}),
    );
    assert_eq!(refresh["result"]["totals"], *totals);
    assert_eq!(rows(&refresh).len(), 1);
    assert_eq!(rows(&refresh)[0]["key"], ordinary);
    assert!(rows(&refresh)[0]["whole"].get("paid_extras").is_none());

    let key = broca_key("paid");
    let list_row = rows(&list).iter().find(|row| row["key"] == key).unwrap();
    let detail = read(
        &state,
        ops::OP_RUNS_DETAIL,
        json!({"v":2,"key":key,"from_ms":START+20,"to_ms":END}),
    );
    let row = &detail["result"]["row"];
    for figures in [list_row, &list_row["models"][0]] {
        for period in ["range", "whole"] {
            assert_eq!(
                figures[period]["paid_extras"],
                extras(three, three, 3, 2, 1)
            );
        }
    }
    for figures in [row, &row["models"][0]] {
        assert_eq!(
            figures["whole"]["paid_extras"],
            extras(three, three, 3, 2, 1)
        );
        assert_eq!(figures["range"]["paid_extras"], extras(0, 0, 2, 1, 1));
    }
    let items = detail["result"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 5);
    assert_eq!(items[0]["occurred_at_ms"], START + 10);
    assert_eq!(items[0]["paid_extra"], flags(false, true));
    assert_eq!(items[1]["paid_extra"], flags(false, false));
    assert_eq!(items[2]["paid_extra"], flags(true, false));
    assert_eq!(items[3]["paid_extra"], flags(true, true));
    assert_eq!(items[3]["measurements"][0]["currency"], "EUR");
    assert!(items[4].get("paid_extra").is_none());
    let detail = read(&state, ops::OP_RUNS_DETAIL, json!({"v":2,"key":ordinary}));
    assert!(detail["result"]["items"][0].get("paid_extra").is_none());
}

#[test]
fn runs_paid_extras_dispatch_keeps_exact_fleet_totals_after_the_paid_peer_is_exhausted() {
    let local = fixture();
    let peer = test_state();
    peer.identify_budget_computer(Some(PEER.parse().unwrap()));
    for (run, offset) in [("local-newest", 30), ("local-oldest", 10)] {
        call(&local, run, Some(run), offset, None, None);
    }
    call(
        &peer,
        "peer-newest",
        Some("peer"),
        40,
        ROUTED,
        Some(("USD", 90, PRICE_CONFIRMED)),
    );
    let list = |scope, after| {
        json!({"v":2,"from_ms":START,"to_ms":END,
        "computers":scope,"limit":1,"after":after})
    };
    let solo = read(&local, ops::OP_RUNS_LIST, list("this", Value::Null));
    assert_eq!(solo["result"]["totals"]["executions"], 2);
    assert!(solo["result"]["totals"].get("paid_extras").is_none());

    let serving = peer.clone();
    let daemon = Daemon::start(move |target, request| {
        let peer = serving.clone();
        async move {
            if request["op"] == "route.open" {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(PEER, "peer", json!("Fixture"), true, true)]);
            }
            tokio::task::spawn_blocking(move || {
                ops::dispatch_share_read(&peer, request["params"].clone())
            })
            .await
            .unwrap()
            .into()
        }
    });
    daemon.install(&local);
    let mut after = Value::Null;
    let expected = extras(90, 90, 1, 1, 0);
    for run in ["peer", "local-newest", "local-oldest"] {
        let page = read(&local, ops::OP_RUNS_LIST, list("fleet", after));
        assert_eq!(page["result"]["totals"]["executions"], 3, "{page}");
        assert_eq!(page["result"]["totals"]["paid_extras"], expected);
        assert_eq!(rows(&page).len(), 1);
        let row = &rows(&page)[0];
        assert_eq!(row["key"]["id"]["run_id"], run);
        if run == "peer" {
            let detail = read(
                &local,
                ops::OP_RUNS_DETAIL,
                json!({"v":2,"key":row["key"],
                "computers":"fleet","from_ms":START,"to_ms":END}),
            );
            assert_eq!(
                detail["result"]["items"][0]["paid_extra"],
                flags(true, false)
            );
            for entry in [
                row,
                &row["models"][0],
                &detail["result"]["row"],
                &detail["result"]["row"]["models"][0],
            ] {
                assert_eq!(entry["whole"]["paid_extras"], expected);
                assert_eq!(entry["range"]["paid_extras"], expected);
            }
        } else {
            assert!(row["whole"].get("paid_extras").is_none());
        }
        after = page["result"]["next"].clone();
    }
    assert!(after.is_null());
    assert!(daemon
        .requests()
        .iter()
        .any(|(_, request)| request["params"]["figures_only"] == true));

    call(&local, "local-earlier", None, 15, CONFIRMED, None);
    call(
        &peer,
        "peer-earlier",
        None,
        20,
        CONFIRMED,
        Some(("USD", 10, PRICE_ESTIMATED)),
    );
    let reply = read(&local, ops::OP_RUNS_LIST, list("fleet", Value::Null));
    let totals = &reply["result"]["totals"];
    assert_eq!(totals["paid_extras"], extras(100, 100, 3, 2, 1));
    assert_eq!(totals["earlier_calls"][0]["reason"], "not_a_run");
    assert_eq!(
        totals["earlier_calls"][0]["paid_extras"],
        extras(10, 10, 2, 1, 1)
    );
}

#[test]
fn runs_paid_extras_dispatch_rejects_bad_evidence_only_when_selected() {
    let state = fixture();
    call(
        &state,
        "malformed",
        None,
        10,
        CONFIRMED,
        Some(("USD", 15, "{}")),
    );
    call(
        &state,
        "good",
        Some("good"),
        20,
        CONFIRMED,
        Some(("USD", 25, PRICE_CONFIRMED)),
    );
    let list = |from, filters| {
        read(
            &state,
            ops::OP_RUNS_LIST,
            json!({"v":2,"from_ms":from,
        "to_ms":END,"where":filters}),
        )
    };
    let error = list(START, json!({}));
    assert_eq!(error["error"]["code"], "internal");
    assert!(error["error"]["message"]
        .as_str()
        .unwrap()
        .contains("priced plan credit head lacks a valid price estimate flag"));
    for page in [
        list(START + 11, json!({})),
        list(START, json!({"runner":[{"runner":"broca"}]})),
    ] {
        assert_eq!(rows(&page).len(), 1);
        assert_eq!(rows(&page)[0]["key"], broca_key("good"));
        assert_eq!(
            page["result"]["totals"]["paid_extras"],
            extras(25, 0, 1, 0, 0)
        );
        assert_eq!(
            page["result"]["totals"]["cost"],
            json!([{"currency":"USD","nanos":25}])
        );
    }
}
