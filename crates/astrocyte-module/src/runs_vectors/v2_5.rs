use super::{
    check::Vectors,
    v2::{broca_key, fixture, lifecycle, read_at, rows, save},
};
use crate::{
    fleet::tests::{computer, roster, Daemon, Reply},
    ops,
    state::{test_state, SharedState},
};
use astrocyte_core::{
    ingest::{self, DeliveryPath, EventRecordRequest},
    rate_era,
};
use rusqlite::params;
use serde_json::{json, Value};

pub(super) const PEER: &str = "00000000000000000000000000000002";
const OLDER: &str = "00000000000000000000000000000003";
const KEY: &str = "apikey:anthropic:sample-allowance";
pub(super) const FIRST_DAY: i64 = 1_736_812_800_000; // 14 January 2025, 00:00 UTC
pub(super) const SECOND_DAY: i64 = FIRST_DAY + 86_400_000;
pub(super) const END: i64 = SECOND_DAY + 86_400_000;
const NOON: i64 = 43_200_000;
/// What a Spending Tracker from before the member existed answers to it.
const OLDER_REFUSAL: &str =
    "share read params: unknown field `allowance`, expected one of `v`, `from_ms`, `to_ms`";

/// A call that the key paid for. One token costs one nanodollar.
fn paid(state: &SharedState, name: &str, run: Option<&str>, at: i64, nanos: i64) {
    let mut request: EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca","producer_ref":name,"session":run,"run_ref":run,
        "provider":"anthropic","model":"sample-model","occurred_at_ms":at,
        "charge_basis":"metered_api","auth_selection":"sample-alias",
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"sample",
            "quantity_units":nanos,"quantity_exponent":0}],
    }))
    .unwrap();
    request.resolved_credential = Some(KEY.into());
    state
        .ordered_write(|tx| {
            let id = ingest::record_event_in_tx(tx, &request, at, DeliveryPath::Read)
                .unwrap()
                .event_id;
            tx.execute(
                "UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_id=?1",
                [&id],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
                 SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',?2,1000000,9,'none','sample',?3,'{}','pricing_pass',?3
                 FROM usage_event WHERE event_id=?1",
                params![id, nanos, at],
            )
            .unwrap();
            astrocyte_core::execution::drain_batch(tx)?;
            Ok(((), true))
        })
        .unwrap();
}

fn publish_rate(state: &SharedState) {
    let history = serde_json::from_value(json!({
        "source":"sample","provider_id":"anthropic","model_id":"sample-model",
        "fact_prefix":"rate.","eras":[],"served_by_key":{"rate.input":[{
            "from_ms":0,"until_ms":null,"state":"value","value":{
                "state":"priced","units":1_000_000,"exponent":9,"currency":"USD",
                "unit_provenance":{"kind":"stated"}}}]},
    }))
    .unwrap();
    let fetched = rate_era::fetched(history, "anthropic", "sample-model", None).unwrap();
    state
        .ordered_write(|tx| {
            rate_era::publish(tx, &fetched, 1).unwrap();
            Ok(((), true))
        })
        .unwrap();
}

fn run(state: &SharedState, name: &str, first: i64, second: i64) {
    let start = FIRST_DAY + NOON;
    lifecycle(state, name, name, start, None);
    paid(
        state,
        &format!("{name}-first"),
        Some(name),
        start + 1,
        first,
    );
    let end = SECOND_DAY + NOON;
    paid(state, &format!("{name}-second"), Some(name), end, second);
    lifecycle(state, name, name, end + 1, Some("completed"));
}

/// The key has $0.01 a month for free. This computer used $0.004 of it on the first
/// day and the other one $0.003. The second day uses up the rest.
pub(super) fn computers() -> (SharedState, SharedState) {
    let local = fixture();
    let peer = test_state();
    peer.identify_budget_computer(Some(PEER.parse().unwrap()));
    for state in [&local, &peer] {
        publish_rate(state);
    }
    local
        .ordered_write(|tx| {
            tx.execute(
                "INSERT INTO vault_allowance_history VALUES(?1,'2025-01','0.01','usd',?2)",
                (KEY, FIRST_DAY),
            )
            .unwrap();
            Ok(((), false))
        })
        .unwrap();
    local.reconcile_budget_in_utc_for_test(END);
    run(&local, "sample-run", 4_000_000, 5_000_001);
    paid(&local, "sample-loose", None, SECOND_DAY + NOON, 3_000_000);
    run(&peer, "sample-peer-run", 3_000_000, 3_000_001);
    (local, peer)
}

/// `older` knows allowances in the spend report but not in Runs.
pub(super) fn fleet(peer: &SharedState, with_older: bool) -> Daemon {
    let peer = peer.clone();
    let older = test_state();
    older.identify_budget_computer(Some(OLDER.parse().unwrap()));
    Daemon::start(move |target, request| {
        let state = if target == "fed:older:astrocyte" {
            older.clone()
        } else {
            peer.clone()
        };
        async move {
            if request["op"] == "route.open" {
                return Reply::Invalid;
            }
            if target == "callosum" {
                let mut computers =
                    vec![computer(PEER, "peer", json!("Sample desktop"), true, true)];
                if with_older {
                    computers.push(computer(
                        OLDER,
                        "older",
                        json!("Older computer"),
                        true,
                        true,
                    ));
                }
                return roster(computers);
            }
            let params = request["params"].clone();
            let runs = params["part"].as_str().unwrap().starts_with("runs_");
            if target == "fed:older:astrocyte" && runs {
                assert!(params.get("allowance").is_some());
                return Reply::Refusal("malformed", OLDER_REFUSAL);
            }
            tokio::task::spawn_blocking(move || ops::dispatch_share_read(&state, params))
                .await
                .unwrap()
                .into()
        }
    })
}

fn list_params(computers: &str) -> Value {
    json!({"v":2,"from_ms":FIRST_DAY,"to_ms":END,"computers":computers})
}

fn served(state: &SharedState, method: &str, params: Value) -> Value {
    let reply = read_at(state, method, params, END);
    assert!(reply.get("result").is_some(), "{reply}");
    reply
}

fn explore(state: &SharedState, computers: &str) -> Value {
    let params = json!({"grain":"range","timezone":"UTC","grouping":[],
        "from_ms":FIRST_DAY,"to_ms":END,"computers":computers});
    served(state, ops::OP_REPORT, params)["result"]["totals"][0].clone()
}

fn assert_matches_explore(runs: &Value, explore: &Value, billed: i64) {
    let totals = &runs["result"]["totals"];
    assert_eq!(totals["cost"], json!([{"currency":"USD","nanos":billed}]));
    assert_eq!(explore["total_nanos"], billed);
    assert_eq!(
        totals["allowance_credit"],
        json!({"currency":"USD","nanos":10_000_000})
    );
    assert_eq!(totals["allowance_credit"], explore["allowance_credit"]);
    let nanos = |figures: &Value| figures["cost"][0]["nanos"].as_i64().unwrap();
    let listed: i64 = rows(runs).iter().map(|row| nanos(&row["range"])).sum();
    assert_eq!(listed + nanos(&totals["earlier_calls"][0]), billed);
}

fn recorded(vectors: &mut Vectors) {
    let (local, peer) = computers();
    let list = served(&local, ops::OP_RUNS_LIST, list_params("this"));
    assert_matches_explore(&list, &explore(&local, "this"), 2_000_001);
    let row = &rows(&list)[0];
    assert_eq!(row["range"]["list_value"]["nanos"], 9_000_001);
    save(vectors, "list-allowance.json", &list);

    let key = broca_key("sample-run");
    let params = json!({"v":2,"from_ms":FIRST_DAY,"to_ms":END,"keys":[key]});
    let refreshed = served(&local, ops::OP_RUNS_ROWS, params);
    assert_eq!(rows(&refreshed), rows(&list));
    assert_eq!(refreshed["result"]["totals"], list["result"]["totals"]);
    save(vectors, "rows-allowance.json", &refreshed);

    let params = json!({"v":2,"key":key,"from_ms":FIRST_DAY,"to_ms":SECOND_DAY});
    let detail = served(&local, ops::OP_RUNS_DETAIL, params);
    assert_eq!(detail["result"]["row"]["whole"], row["whole"]);
    assert_eq!(
        detail["result"]["row"]["range"]["cost"],
        json!([{"currency":"USD","nanos":0}])
    );
    save(vectors, "detail-allowance.json", &detail);

    let daemon = fleet(&peer, true);
    daemon.install(&local);
    let list = served(&local, ops::OP_RUNS_LIST, list_params("fleet"));
    assert_matches_explore(&list, &explore(&local, "fleet"), 8_000_002);
    let older = &list["result"]["computers"][2];
    assert_eq!(older["computer"], OLDER);
    assert_eq!(older["included"], false);
    assert_eq!(older["reason"], "older_build");
    save(vectors, "list-allowance-fleet.json", &list);

    for row in rows(&list) {
        let params = json!({"v":2,"key":row["key"],"computers":"fleet"});
        let detail = served(&local, ops::OP_RUNS_DETAIL, params);
        assert_eq!(detail["result"]["row"]["whole"], row["whole"]);
        if row["key"]["computer"] == PEER {
            save(vectors, "detail-allowance-fleet.json", &detail);
        }
    }
}

#[test]
fn runs_v2_vectors_v2_5_match_real_dispatch_and_sha256sums() {
    let mut vectors = Vectors::new("usage-runs-v2.5");
    recorded(&mut vectors);
    vectors.finish();
}

/// Without its usage, the free part of the key's days isn't known for the calls of a
/// computer. They are left out, never shown at list price.
#[test]
fn runs_leave_out_a_computer_that_does_not_give_its_allowance_usage() {
    let (local, peer) = computers();
    let daemon = Daemon::start(move |target, request| {
        let peer = peer.clone();
        async move {
            if request["op"] == "route.open" {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(PEER, "peer", json!("Peer"), true, true)]);
            }
            if request["params"]["part"] == "allowance_usage" {
                assert_eq!(request["params"]["origin"], "cortexkit");
                return Reply::Refusal("internal", "store is busy");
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
    let list = served(&local, ops::OP_RUNS_LIST, list_params("fleet"));
    assert_eq!(list["result"]["computers"][1]["reason"], "error");
    assert_matches_explore(&list, &explore(&local, "this"), 2_000_001);

    let mut key = broca_key("sample-peer-run");
    key["computer"] = json!(PEER);
    let params = json!({"v":2,"key":key,"computers":"fleet"});
    let detail = read_at(&local, ops::OP_RUNS_DETAIL, params, END);
    assert_eq!(detail["error"]["code"], "computer_unavailable");
}
