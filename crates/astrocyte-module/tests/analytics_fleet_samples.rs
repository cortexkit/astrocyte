use std::{
    path::Path,
    process::{Child, Command, Stdio},
};

use astrocyte_core::{
    ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest},
    rate_era::{fetched, publish},
    report::{valuation::ValuationMaintenance, SummaryMaintenance},
    vault_plan::VAULT_OPERATOR,
};
use astrocyte_module::{
    ops::{self, OpResult},
    state::{test_state, SharedState},
    test_support::{computer, dispatch_at, roster, seed_run, FleetDaemon, FleetReply, HANG_GUARD},
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_protocol::{
    session::ModuleControlRequest, BindIdentity, Flags, Frame, FrameType, ModuleHelloAckBody,
    Principal, Priority, RouteTarget,
};
use subc_transport::{auth::authenticate_server, read_frame, write_frame};
use tokio::{io::AsyncWriteExt, net::TcpStream};

// Reuse the binary copy helper without the other startup-test helpers.
#[allow(dead_code, unused_imports)]
mod common;

const LOCAL: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const PEER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const PEER_FINGERPRINT: &str = "11111111111111111111111111111111";
const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
const NOW: i64 = 3 * DAY;
const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/analytics-fleet-v1"
);
const DIR_V1_1: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/test-vectors/analytics-fleet-v1.1"
);

fn tracker(box_id: &str) -> SharedState {
    let tracker = test_state();
    tracker.identify_budget_computer(Some(box_id.parse().unwrap()));
    tracker
}

#[derive(Clone, Copy)]
enum Reach {
    Shared,
    Offline,
    OlderBuild,
    DiscoveryRefused,
}

fn connect(local: &SharedState, peer: SharedState, reach: Reach) -> FleetDaemon {
    let daemon = FleetDaemon::start(move |target, request| {
        let peer = peer.clone();
        async move {
            if target == "callosum" {
                if request["op"] == "route.open" {
                    return FleetReply::Invalid;
                }
                assert_eq!(
                    request,
                    json!({"method":"callosum.remote_providers_read","params":{}})
                );
                if matches!(reach, Reach::DiscoveryRefused) {
                    return FleetReply::Refusal("not_permitted", "Discovery is not shared");
                }
                let offline = matches!(reach, Reach::Offline);
                let mut desktop =
                    computer(PEER, PEER_FINGERPRINT, json!("Desktop"), true, !offline);
                if offline {
                    desktop["away_since_ms"] = json!((2 * DAY).to_string());
                }
                return roster(vec![desktop]);
            }
            assert_eq!(target, format!("fed:{PEER_FINGERPRINT}:astrocyte"));
            assert!(!matches!(reach, Reach::Offline | Reach::DiscoveryRefused));
            if request["op"] == "route.open" {
                return FleetReply::Invalid;
            }
            assert_eq!(request["method"], ops::OP_SHARE_READ);
            if matches!(reach, Reach::OlderBuild) {
                return FleetReply::Refusal("unknown_method", "Share read not served");
            }
            ops::dispatch_share_read(&peer, request["params"].clone()).into()
        }
    });
    daemon.install(local);
    daemon
}

fn rate(conn: &Connection, model: &str) {
    let history = serde_json::from_value(json!({
        "source":"synthetic", "provider_id":"anthropic", "model_id":model,
        "fact_prefix":"rate.", "eras":[], "served_by_key":{
            "rate.input":[{"from_ms":0,"until_ms":null,"state":"value","value":{
                "state":"priced","units":1000000000,"exponent":9,"currency":"USD",
                "unit_provenance":{"kind":"stated"}}}]
        }
    }))
    .unwrap();
    publish(
        conn,
        &fetched(history, "anthropic", model, None).unwrap(),
        1,
    )
    .unwrap();
}

fn build_hours(conn: &Connection) {
    let deadline = std::time::Instant::now() + HANG_GUARD;
    let mut summaries = SummaryMaintenance::default();
    while conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM summary_dirty_hour)",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "summary did not drain"
        );
        if summaries
            .read_chunk(conn, astrocyte_module::test_support::AFTER_EVERY_HOUR_MS)
            .unwrap()
        {
            let tx = conn.unchecked_transaction().unwrap();
            summaries
                .publish(&tx, astrocyte_module::test_support::AFTER_EVERY_HOUR_MS)
                .unwrap();
            tx.commit().unwrap();
        }
    }
    let tx = conn.unchecked_transaction().unwrap();
    ValuationMaintenance::prepare(&tx).unwrap();
    tx.commit().unwrap();
    let mut valuation = ValuationMaintenance::default();
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "valuation did not drain"
        );
        let tx = conn.unchecked_transaction().unwrap();
        let ready = valuation.read_chunk(&tx, i64::MAX).unwrap();
        tx.commit().unwrap();
        if ready {
            let tx = conn.unchecked_transaction().unwrap();
            assert!(valuation.publish(&tx).unwrap());
            tx.commit().unwrap();
        } else if !valuation.has_pending() {
            break;
        }
    }
}

enum Plan {
    Vault,
    Hand,
}

struct Book {
    plan: Plan,
    start: i64,
    end: i64,
    cents: i64,
}

fn seed_report(
    tracker: &SharedState,
    book: Book,
    model: &str,
    calls: &[(i64, i64)],
    current: bool,
) {
    tracker.with_conn(|conn| {
        if current {
            rate(conn, model);
        }
        let tx = conn.unchecked_transaction().unwrap();
        match book.plan {
            Plan::Vault => tx.execute(
                "INSERT INTO credential_subscription(credential_ref,provider,plan_name,recurring_cost_minor,currency,
                 amount_exponent,period,effective_from_ms,effective_to_ms,operator,account_alias_at_open)
                 VALUES('oauth:fixture','anthropic','shared plan',?1,'USD',2,'month',?2,?3,?4,'login')",
                params![book.cents, book.start, book.end, VAULT_OPERATOR],
            ),
            Plan::Hand => tx.execute(
                "INSERT INTO account_subscription(account_ref,provider,plan_name,recurring_cost_minor,currency,
                 amount_exponent,period,effective_from_ms,effective_to_ms)
                 VALUES('login','anthropic','manual plan',?1,'USD',2,'month',?2,?3)",
                params![book.cents, book.start, book.end],
            ),
        }.unwrap();
        for &(at, tokens) in calls {
            let mut call: EventRecordRequest = serde_json::from_value(json!({
                "producer":"opencode", "producer_ref":format!("{model}-{at}"),
                "provider":"anthropic", "model":model, "account_ref":"login", "auth_selection":"selected",
                "occurred_at_ms":at, "charge_basis":"subscription_included",
                "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture",
                    "quantity_units":tokens,"quantity_exponent":0}]
            })).unwrap();
            call.runner = Some("thalamus".into());
            if matches!(book.plan, Plan::Vault) {
                call.resolved_credential = Some("oauth:fixture".into());
            }
            let call = record_event_in_tx(&tx, &call, at, DeliveryPath::Read).unwrap();
            tx.execute("UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_id=?1", [&call.event_id]).unwrap();
            tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
                basis_covered,currency,charge_nanos,origin,recorded_at_ms)
                SELECT event_key,'input','token',1,'covered','subscription_included',1,'USD',0,'pricing_pass',?2
                FROM usage_event WHERE event_id=?1", params![call.event_id, at]).unwrap();
        }
        tx.commit().unwrap();
        build_hours(conn);
        Ok(())
    }).unwrap();
}

fn report_params(to: i64) -> Value {
    json!({"computers":"fleet","grouping":["model"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":to})
}

fn frame_body(outcome: OpResult) -> Value {
    match outcome {
        Ok(result) => json!({"result":result}),
        Err((code, message)) => json!({"code":code,"message":message}),
    }
}

fn exchange(tracker: &SharedState, method: &str, params: Value) -> Value {
    let reply = frame_body(dispatch_at(tracker, method, params.clone(), NOW));
    json!({"request":{"method":method,"params":params},"reply":reply})
}

fn sample(name: &str, exchanges: impl IntoIterator<Item = Value>) -> Value {
    json!({"name":name,"exchanges":exchanges.into_iter().collect::<Vec<_>>()})
}

fn report_result(call: &Value) -> &Value {
    call["reply"]
        .get("result")
        .unwrap_or_else(|| panic!("report refused: {call}"))
}

fn deduced_total(call: &Value) -> &Value {
    &report_result(call)["totals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|total| total["currency"] == "USD")
        .unwrap()["deduced"]["nanos"]
}

fn row_amounts(call: &Value) -> Vec<i64> {
    report_result(call)["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["deduced"]["nanos"].as_i64().unwrap())
        .collect()
}

fn shared_vault_samples() -> Vec<Value> {
    let local = tracker(LOCAL);
    let peer = tracker(PEER);
    seed_report(
        &local,
        Book {
            plan: Plan::Vault,
            start: 6 * HOUR,
            end: DAY,
            cents: 3100,
        },
        "alpha",
        &[(6 * HOUR, 1)],
        true,
    );
    seed_report(
        &peer,
        Book {
            plan: Plan::Vault,
            start: 12 * HOUR,
            end: DAY,
            cents: 3100,
        },
        "beta",
        &[(12 * HOUR, 3)],
        true,
    );
    let mut cases = Vec::new();
    for (name, reach) in [
        ("shared-vault-different-start-times", Reach::Shared),
        ("peer-offline", Reach::Offline),
        ("peer-older-build", Reach::OlderBuild),
        ("discovery-refused", Reach::DiscoveryRefused),
    ] {
        // A fresh asker ensures the refused discovery cannot reuse another
        // case's successful roster. The peer always keeps the same data.
        let asker = if matches!(reach, Reach::Shared) {
            local.clone()
        } else {
            let asker = tracker(LOCAL);
            seed_report(
                &asker,
                Book {
                    plan: Plan::Vault,
                    start: 6 * HOUR,
                    end: DAY,
                    cents: 3100,
                },
                "alpha",
                &[(6 * HOUR, 1)],
                true,
            );
            asker
        };
        let daemon = connect(&asker, peer.clone(), reach);
        let mut implicit = report_params(DAY);
        implicit.as_object_mut().unwrap().remove("computers");
        let before = exchange(&asker, ops::OP_REPORT, implicit.clone());
        assert!(daemon.requests().is_empty());
        let call = exchange(&asker, ops::OP_REPORT, report_params(DAY));
        if matches!(reach, Reach::DiscoveryRefused) {
            assert_eq!(call["reply"]["code"], "fleet_unavailable");
        } else {
            assert!(call["reply"].get("result").is_some(), "{name}: {call}");
            assert_eq!(deduced_total(&call), 750_000_000);
            assert_eq!(report_result(&call)["computers"][0]["computer"], LOCAL);
            let other = &report_result(&call)["computers"][1];
            assert_eq!(other["computer"], PEER);
            match reach {
                Reach::Shared => {
                    assert_eq!(other["included"], true);
                    assert_eq!(row_amounts(&call), [187_500_000, 562_500_000]);
                }
                Reach::Offline => {
                    assert_eq!(other["reason"], "offline");
                    assert_eq!(other["away_since_ms"], 2 * DAY);
                    assert_eq!(row_amounts(&call), [750_000_000]);
                }
                Reach::OlderBuild => {
                    assert_eq!(other["reason"], "older_build");
                    assert_eq!(row_amounts(&call), [750_000_000]);
                }
                Reach::DiscoveryRefused => unreachable!(),
            }
        }
        cases.push(sample(name, [call]));
        if matches!(reach, Reach::Shared) {
            let requests = daemon.requests();
            implicit["computers"] = json!("this");
            let after = exchange(&asker, ops::OP_REPORT, implicit);
            assert_eq!(
                serde_json::to_vec(&before["reply"]).unwrap(),
                serde_json::to_vec(&after["reply"]).unwrap()
            );
            assert!(after["reply"]["result"].get("computers").is_none());
            assert_eq!(daemon.requests(), requests);
            cases.push(sample("this-is-the-local-reply", [before, after]));
        }
    }
    cases
}

fn plan_samples() -> Vec<Value> {
    let mut cases = Vec::new();
    for (name, a, b, local_calls, remote_calls, remote_current, expected) in [
        (
            "fractional-fee-two-days-two-computers",
            Book {
                plan: Plan::Hand,
                start: 0,
                end: 2 * DAY,
                cents: 1,
            },
            Book {
                plan: Plan::Hand,
                start: 0,
                end: 2 * DAY,
                cents: 1,
            },
            [(HOUR, 1), (DAY + HOUR, 2)].as_slice(),
            [(2 * HOUR, 2), (DAY + 2 * HOUR, 1)].as_slice(),
            true,
            645_161,
        ),
        (
            "hand-plan-conflict",
            Book {
                plan: Plan::Hand,
                start: 0,
                end: DAY,
                cents: 3100,
            },
            Book {
                plan: Plan::Hand,
                start: 0,
                end: DAY,
                cents: 6200,
            },
            [(HOUR, 1)].as_slice(),
            [(2 * HOUR, 3)].as_slice(),
            true,
            0,
        ),
        (
            "hand-plan-shadows-vault",
            Book {
                plan: Plan::Vault,
                start: 6 * HOUR,
                end: DAY,
                cents: 3100,
            },
            Book {
                plan: Plan::Hand,
                start: 0,
                end: DAY,
                cents: 6200,
            },
            [(6 * HOUR, 1)].as_slice(),
            [(12 * HOUR, 3)].as_slice(),
            true,
            2_000_000_000,
        ),
        (
            "shared-vault-starts-on-different-days",
            Book {
                plan: Plan::Vault,
                start: 6 * HOUR,
                end: 2 * DAY,
                cents: 3100,
            },
            Book {
                plan: Plan::Vault,
                start: DAY + 12 * HOUR,
                end: 2 * DAY,
                cents: 3100,
            },
            [(6 * HOUR, 1)].as_slice(),
            [(DAY + 12 * HOUR, 3)].as_slice(),
            true,
            1_750_000_000,
        ),
        (
            "peer-hour-pending",
            Book {
                plan: Plan::Hand,
                start: 0,
                end: DAY,
                cents: 3100,
            },
            Book {
                plan: Plan::Hand,
                start: 0,
                end: DAY,
                cents: 3100,
            },
            [(HOUR, 1)].as_slice(),
            [(2 * HOUR, 3)].as_slice(),
            false,
            0,
        ),
    ] {
        let end = a.end;
        let local = tracker(LOCAL);
        let peer = tracker(PEER);
        seed_report(&local, a, "alpha", local_calls, true);
        seed_report(&peer, b, "beta", remote_calls, remote_current);
        let _daemon = connect(&local, peer, Reach::Shared);
        let mut params = report_params(end);
        if !remote_current {
            params["grouping"] = json!(["model", "plan"]);
        }
        let call = exchange(&local, ops::OP_REPORT, params.clone());
        assert!(call["reply"].get("result").is_some(), "{name}: {call}");
        assert_eq!(deduced_total(&call), expected, "{name}: {call}");
        let result = report_result(&call);
        assert_eq!(result["computers"][0]["included"], true);
        assert_eq!(result["computers"][1]["included"], true);
        let mut exchanges = vec![call];
        let day = &exchanges[0];
        match name {
            "fractional-fee-two-days-two-computers" => {
                assert_eq!(row_amounts(day), [107_527, 215_054, 215_054, 107_527]);
                params["grain"] = json!("range");
                let range = exchange(&local, ops::OP_REPORT, params);
                assert_eq!(row_amounts(&range), [322_581, 322_581]);
                assert_eq!(deduced_total(&range), 645_161);
                exchanges.push(range);
            }
            "hand-plan-conflict" => {
                let usd = &report_result(day)["totals"][0];
                assert_eq!(usd["deduced_conflict_plans"], 1);
                assert_eq!(usd["deduced_unspread_nanos"], 1_000_000_000);
                assert_eq!(row_amounts(day), [0, 0]);
            }
            "hand-plan-shadows-vault" => assert_eq!(row_amounts(day), [500_000_000, 1_500_000_000]),
            "shared-vault-starts-on-different-days" => {
                assert_eq!(row_amounts(day), [750_000_000, 1_000_000_000])
            }
            "peer-hour-pending" => {
                let result = report_result(day);
                assert_eq!(result["totals"][0]["deduced"]["pending_days"], 1);
                assert_eq!(result["rows"][1]["plan"], "pending");
                assert_eq!(row_amounts(day), [0, 0]);
            }
            _ => unreachable!(),
        }
        cases.push(sample(name, exchanges));
    }
    cases
}

fn quota_reading(tracker: &SharedState, account: &str, at: i64, percent: i64, reset: &str) {
    tracker
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,
            used_percent,window_minutes,resets_at) VALUES('claude',?1,'primary',?2,?3,300,?4)",
                params![account, at * 1_000_000, percent, reset],
            )
            .unwrap();
            Ok(())
        })
        .unwrap();
}

fn quota_sample() -> Value {
    let local = tracker(LOCAL);
    let peer = tracker(PEER);
    let reset = "1970-01-01T05:00:00Z";
    quota_reading(&local, "shared-login", 10, 95, reset);
    quota_reading(&peer, "shared-login", 20, 45, reset);
    quota_reading(&peer, "shared-login", 30, 15, "1970-01-01T10:00:00Z");
    quota_reading(&local, "local-login", 40, 20, reset);
    let _daemon = connect(&local, peer, Reach::Shared);
    let call = exchange(
        &local,
        ops::OP_QUOTA_HISTORY,
        json!({
            "computers":"fleet","from_ms":0,"to_ms":HOUR,"grain":"hour","quota_providers":["claude"]
        }),
    );
    let reply = &call["reply"]["result"];
    assert_eq!(reply["earliest_sample_ms"], 10);
    assert_eq!(reply["computers"][0]["data_through_ms"], 40);
    assert_eq!(reply["computers"][1]["data_through_ms"], 30);
    assert_eq!(reply["windows"].as_array().unwrap().len(), 2);
    assert_eq!(reply["windows"][0]["computer"], LOCAL);
    assert_eq!(reply["windows"][1]["computer"], PEER);
    assert_eq!(
        reply["windows"][1]["buckets"],
        json!([{"start_ms":0,"samples":2,"used_percent_max":45.0}])
    );
    assert_eq!(
        reply["windows"][1]["resets"],
        json!([{"at_ms":30,"from_percent":45.0,"to_percent":15.0}])
    );
    sample("quota-freshest-computer-per-series", [call])
}

fn priced_runs(tracker: &SharedState, runs: &[(&str, i64)], nanos: i64) {
    for &(id, at) in runs {
        seed_run(tracker, id, at);
    }
    tracker.with_conn(|conn| {
        rate(conn, "fixture-model");
        let tx = conn.unchecked_transaction().unwrap();
        tx.execute("UPDATE usage_event SET pricing_generation=1,currency='USD'", []).unwrap();
        tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
            basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,
            resolved_at_ms,catalog_entry,origin,recorded_at_ms)
            SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',?1,?1*1000000,9,'none','fixture',1,
                '{}','pricing_pass',occurred_at_ms
            FROM usage_event", [nanos]).unwrap();
        tx.commit().unwrap();
        build_hours(conn);
        Ok(())
    }).unwrap();
}

fn run_keys(call: &Value) -> Vec<(&str, &str)> {
    call["reply"]["result"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["key"]["computer"].as_str().unwrap(),
                row["key"]["id"]["run_id"].as_str().unwrap(),
            )
        })
        .collect()
}

fn runs_samples() -> Vec<Value> {
    let local = tracker(LOCAL);
    let peer = tracker(PEER);
    priced_runs(
        &local,
        &[("local-first", 60), ("same-start", 40), ("local-last", 20)],
        19,
    );
    priced_runs(
        &peer,
        &[("peer-first", 50), ("same-start", 40), ("peer-last", 10)],
        29,
    );
    let daemon = connect(&local, peer, Reach::Shared);
    let mut list = json!({"v":2,"computers":"fleet","from_ms":0,"to_ms":HOUR,"limit":3});
    let first = exchange(&local, ops::OP_RUNS_LIST, list.clone());
    list["after"] = first["reply"]["result"]["next"].clone();
    assert!(list["after"].is_string());
    let second = exchange(&local, ops::OP_RUNS_LIST, list);
    assert_eq!(
        run_keys(&first),
        [
            (LOCAL, "local-first"),
            (PEER, "peer-first"),
            (LOCAL, "same-start")
        ]
    );
    assert_eq!(
        run_keys(&second),
        [
            (PEER, "same-start"),
            (LOCAL, "local-last"),
            (PEER, "peer-last")
        ]
    );
    assert!(second["reply"]["result"].get("next").is_none());
    assert_eq!(
        first["reply"]["result"]["totals"],
        second["reply"]["result"]["totals"]
    );
    assert_eq!(first["reply"]["result"]["totals"]["executions"], 6);
    assert_eq!(
        first["reply"]["result"]["totals"]["cost"],
        json!([{"currency":"USD","nanos":144}])
    );
    assert!(first["reply"]["result"]["computers"][1]["revision"].is_number());
    let prior = daemon.requests().len();
    let detail = exchange(
        &local,
        ops::OP_RUNS_DETAIL,
        json!({
            "v":2,"computers":"fleet","key":{"computer":PEER,"kind":"run","id":{"runner":"broca","run_id":"same-start"}}
        }),
    );
    let reply = &detail["reply"]["result"];
    assert_eq!(reply["row"]["key"]["computer"], PEER);
    assert_eq!(reply["items"].as_array().unwrap().len(), 1);
    assert_eq!(
        reply["row"]["whole"]["cost"],
        json!([{"currency":"USD","nanos":29}])
    );
    assert!(reply.get("revision").is_none());
    let requests = daemon.requests();
    assert_eq!(requests.len(), prior + 1);
    assert_eq!(requests[prior].1["params"]["part"], "runs_detail");
    vec![
        sample("runs-interleaved-two-page-walk-with-tie", [first, second]),
        sample("runs-forwarded-detail", [detail]),
    ]
}

fn excluded_report_samples() -> Vec<Value> {
    let mut cases = Vec::new();
    for (name, reason, null_name) in [
        ("peer-not-shared", "not_shared", false),
        ("peer-busy", "busy", false),
        ("peer-timeout", "timeout", false),
        ("peer-undecodable", "error", false),
        ("peer-unknown-name", "busy", true),
    ] {
        let local = tracker(LOCAL);
        let daemon = FleetDaemon::start(move |target, request| async move {
            if request["op"] == "route.open" {
                return FleetReply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(
                    PEER,
                    PEER_FINGERPRINT,
                    if null_name {
                        Value::Null
                    } else {
                        json!("Desktop")
                    },
                    true,
                    true,
                )]);
            }
            assert_eq!(target, format!("fed:{PEER_FINGERPRINT}:astrocyte"));
            assert_eq!(request["method"], ops::OP_SHARE_READ);
            match reason {
                "not_shared" => FleetReply::Refusal("fed_not_exposed", "Share is off"),
                "busy" => FleetReply::Refusal("fed_busy", "Peer is busy"),
                "timeout" => std::future::pending::<FleetReply>().await,
                "error" => FleetReply::Invalid,
                _ => unreachable!(),
            }
        });
        daemon.install(&local);
        let call = exchange(&local, ops::OP_REPORT, report_params(DAY));
        let entries = report_result(&call)["computers"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["computer"], LOCAL);
        assert_eq!(entries[0]["included"], true);
        assert_eq!(
            entries[1],
            json!({
                "computer": PEER,
                "name": if null_name { Value::Null } else { json!("Desktop") },
                "included": false,
                "reason": reason,
            })
        );
        cases.push(sample(name, [call]));
    }
    cases
}

fn runs_peer_fails_second_page() -> Value {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    let local = tracker(LOCAL);
    let peer = tracker(PEER);
    priced_runs(&local, &[("local-first", 60), ("local-last", 20)], 19);
    priced_runs(&peer, &[("peer-first", 50), ("peer-last", 10)], 29);
    let shares = Arc::new(AtomicUsize::new(0));
    let daemon = FleetDaemon::start(move |target, request| {
        let peer = peer.clone();
        let shares = shares.clone();
        async move {
            if request["op"] == "route.open" {
                return FleetReply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(
                    PEER,
                    PEER_FINGERPRINT,
                    json!("Desktop"),
                    true,
                    true,
                )]);
            }
            assert_eq!(target, format!("fed:{PEER_FINGERPRINT}:astrocyte"));
            assert_eq!(request["method"], ops::OP_SHARE_READ);
            if shares.fetch_add(1, Ordering::SeqCst) > 0 {
                return FleetReply::Refusal("fed_busy", "Peer is busy");
            }
            ops::dispatch_share_read(&peer, request["params"].clone()).into()
        }
    });
    daemon.install(&local);
    let mut params = json!({"v":2,"computers":"fleet","from_ms":0,"to_ms":HOUR,"limit":2});
    let first = exchange(&local, ops::OP_RUNS_LIST, params.clone());
    assert_eq!(
        run_keys(&first),
        [(LOCAL, "local-first"), (PEER, "peer-first")]
    );
    let included = &first["reply"]["result"]["computers"][1];
    assert_eq!(included["computer"], PEER);
    assert_eq!(included["name"], "Desktop");
    assert_eq!(included["included"], true);
    assert!(included["revision"].is_number());
    params["after"] = first["reply"]["result"]["next"].clone();
    assert!(params["after"].is_string());
    let second = exchange(&local, ops::OP_RUNS_LIST, params);
    assert_eq!(run_keys(&second), [(LOCAL, "local-last")]);
    let entries = second["reply"]["result"]["computers"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0]["computer"], LOCAL);
    assert_eq!(entries[0]["included"], true);
    assert_eq!(
        entries[1],
        json!({"computer":PEER,"name":"Desktop","included":false,"reason":"busy"})
    );
    sample("runs-peer-fails-second-page", [first, second])
}

#[test]
fn analytics_fleet_v1_1_samples_match_served_handlers_and_sha256sums() {
    let mut cases = excluded_report_samples();
    cases.push(runs_peer_fails_second_page());
    let vector = json!({"cases":cases});
    let mut bytes = serde_json::to_vec_pretty(&vector).unwrap();
    bytes.push(b'\n');
    let dir = Path::new(DIR_V1_1);
    let readme = std::fs::read(dir.join("README.md")).unwrap();
    let hashes = format!(
        "{:x}  cases.json\n{:x}  README.md\n",
        Sha256::digest(&bytes),
        Sha256::digest(&readme)
    );
    if let Some(output) = std::env::var_os("ASTROCYTE_EXPORT_FLEET_V1_1_SAMPLES") {
        let output = Path::new(&output);
        std::fs::create_dir_all(output).unwrap();
        std::fs::write(output.join("cases.json"), bytes).unwrap();
        std::fs::write(output.join("SHA256SUMS"), hashes).unwrap();
    } else {
        assert_eq!(std::fs::read(dir.join("cases.json")).unwrap(), bytes);
        assert_eq!(
            std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
            hashes
        );
    }
}

struct TrackerProcess(Child);

impl Drop for TrackerProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn send(
    stream: &mut TcpStream,
    kind: FrameType,
    channel: u16,
    epoch: u32,
    corr: u64,
    body: Vec<u8>,
) {
    let frame = Frame::build(
        kind,
        Flags::new(false, Priority::Interactive, false),
        channel,
        epoch,
        corr,
        body,
    )
    .unwrap();
    write_frame(stream, &frame).await.unwrap();
    stream.flush().await.unwrap();
}

async fn receive(stream: &mut TcpStream, channel: u16, corr: u64) -> Frame {
    loop {
        let frame = read_frame(stream)
            .await
            .unwrap()
            .expect("Tracker connection closed");
        if frame.header.channel == channel && frame.header.corr == corr {
            return frame;
        }
    }
}

async fn check_share_refusal() -> Value {
    use astrocyte_module::test_support::fake_daemon;

    let home = tempfile::tempdir().unwrap();
    let (listener, path, connection) = fake_daemon("fleet-share-sample", 7, 9);
    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
    let _connection_file = tempfile::TempPath::try_from_path(&path).unwrap();
    let _child = TrackerProcess(
        Command::new(common::ckdev_binary())
            .arg("--subc")
            .arg(&path)
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("USERPROFILE", home.path())
            .env("APPDATA", home.path().join("data"))
            .env("LOCALAPPDATA", home.path().join("data"))
            .env("XDG_DATA_HOME", home.path().join("data"))
            .env("XDG_CONFIG_HOME", home.path().join("config"))
            .env("XDG_RUNTIME_DIR", home.path().join("run"))
            .env_remove("SUBC_REGISTRATION_FD")
            .env_remove("SUBC_DAEMON_PID")
            .env_remove("SUBC_LAUNCH_NONCE_FD")
            .env_remove("SUBC_LAUNCH_NONCE")
            .env("SUBC_MODULE_ID", "astrocyte")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let (mut stream, _) = listener.accept().await.unwrap();
    authenticate_server(
        &mut stream,
        &connection.key,
        &connection.daemon_id,
        &connection.daemon_ver,
        HANG_GUARD,
    )
    .await
    .unwrap();
    let hello = read_frame(&mut stream).await.unwrap().unwrap();
    assert_eq!(hello.header.ty, FrameType::Hello);
    send(
        &mut stream,
        FrameType::HelloAck,
        0,
        0,
        hello.header.corr,
        serde_json::to_vec(&ModuleHelloAckBody {
            negotiated_ver: subc_protocol::PROTOCOL_VERSION,
            subc_ops: vec![],
            subc_capabilities: vec![],
            storage: None,
            machine_id: Some(LOCAL.into()),
            resume_token: None,
        })
        .unwrap(),
    )
    .await;
    let bind = serde_json::to_vec(&ModuleControlRequest::RouteBind {
        route_channel: 7,
        epoch: 1,
        target: RouteTarget::ManagementSurface {
            module_id: "astrocyte".into(),
        },
        identity: BindIdentity::new("analytics-sample", "local-app"),
        principal: Some(Principal::Direct),
        consumer_capabilities: None,
        role_versions: None,
        admission_facts: None,
        scope: None,
        call_mode: None,
    })
    .unwrap();
    send(&mut stream, FrameType::Request, 0, 0, 7, bind).await;
    assert_eq!(
        receive(&mut stream, 0, 7).await.header.ty,
        FrameType::Response
    );
    let request = json!({"method":ops::OP_SHARE_READ,"params":{"v":1,"part":"quota","from_ms":0,"to_ms":HOUR,"grain":"hour"}});
    send(
        &mut stream,
        FrameType::Request,
        7,
        1,
        8,
        serde_json::to_vec(&request).unwrap(),
    )
    .await;
    let error = receive(&mut stream, 7, 8).await;
    assert_eq!(error.header.ty, FrameType::Error);
    let reply: Value = serde_json::from_slice(&error.body).unwrap();
    assert_eq!(reply["code"], "not_permitted");
    sample(
        "share-refuses-non-computer",
        [json!({"caller":"direct","request":request,"reply":reply})],
    )
}

#[test]
fn analytics_fleet_samples_match_served_handlers_and_sha256sums() {
    let mut cases = shared_vault_samples();
    cases.extend(plan_samples());
    cases.push(quota_sample());
    cases.extend(runs_samples());
    cases.push(
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                tokio::time::timeout(HANG_GUARD, check_share_refusal())
                    .await
                    .expect("Tracker did not serve the share refusal")
            }),
    );

    // Keep the published fleet vectors on their original report shape.
    for case in &mut cases {
        for exchange in case["exchanges"].as_array_mut().unwrap() {
            if exchange["request"]["method"] != ops::OP_REPORT {
                continue;
            }
            if let Some(result) = exchange["reply"].get_mut("result") {
                assert!(result
                    .as_object_mut()
                    .unwrap()
                    .remove("first_recorded_ms")
                    .is_some_and(|date| date.is_i64()));
            }
        }
    }
    let vector = json!({"cases":cases});
    let mut bytes = serde_json::to_vec_pretty(&vector).unwrap();
    bytes.push(b'\n');
    let dir = Path::new(DIR);
    let readme = std::fs::read(dir.join("README.md")).unwrap();
    let hashes = format!(
        "{:x}  cases.json\n{:x}  README.md\n",
        Sha256::digest(&bytes),
        Sha256::digest(&readme)
    );
    if let Some(output) = std::env::var_os("ASTROCYTE_EXPORT_FLEET_SAMPLES") {
        let output = Path::new(&output);
        std::fs::create_dir_all(output).unwrap();
        std::fs::write(output.join("cases.json"), bytes).unwrap();
        std::fs::write(output.join("SHA256SUMS"), hashes).unwrap();
    } else {
        let saved = std::fs::read(dir.join("cases.json")).unwrap();
        let saved_vector = serde_json::from_slice::<Value>(&saved).unwrap();
        let saved_cases = saved_vector["cases"].as_array().unwrap();
        let actual_cases = vector["cases"].as_array().unwrap();
        assert_eq!(saved_cases.len(), actual_cases.len());
        for (saved, actual) in saved_cases.iter().zip(actual_cases) {
            assert_eq!(saved, actual, "sample {}", actual["name"]);
        }
        assert!(
            saved == bytes,
            "cases.json differs from the canonical JSON encoding"
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
            hashes
        );
    }
}

#[test]
fn analytics_reads_v8_samples_match_served_handlers_and_sha256sums() {
    let local = tracker(LOCAL);
    let peer = tracker(PEER);
    let book = || Book {
        plan: Plan::Vault,
        start: 0,
        end: 2 * DAY,
        cents: 3_100,
    };
    seed_report(
        &local,
        book(),
        "local",
        &[(6 * HOUR, 1), (DAY + HOUR, 2)],
        true,
    );
    seed_report(&peer, book(), "peer", &[(2 * HOUR, 1)], true);
    let _daemon = connect(&local, peer, Reach::Offline);
    let mut params = report_params(2 * DAY);
    params["from_ms"] = json!(DAY);
    params["computers"] = json!("this");
    let this = exchange(&local, ops::OP_REPORT, params.clone());
    assert_eq!(report_result(&this)["first_recorded_ms"], 6 * HOUR);
    assert_eq!(report_result(&this)["totals"][0]["events_total"], 1);
    params["computers"] = json!("fleet");
    let fleet = exchange(&local, ops::OP_REPORT, params);
    assert_eq!(report_result(&fleet)["first_recorded_ms"], 6 * HOUR);
    assert_eq!(report_result(&fleet)["computers"][1]["reason"], "offline");

    let mut bytes = serde_json::to_vec_pretty(
        &json!({"cases":[sample("this", [this]), sample("fleet-one-offline", [fleet])]}),
    )
    .unwrap();
    bytes.push(b'\n');
    let dir = Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/analytics-reads-v8"
    ));
    let hashes = format!(
        "{:x}  cases.json\n{:x}  README.md\n",
        Sha256::digest(&bytes),
        Sha256::digest(std::fs::read(dir.join("README.md")).unwrap())
    );
    if let Some(output) = std::env::var_os("ASTROCYTE_EXPORT_ANALYTICS_V8_SAMPLES") {
        let output = Path::new(&output);
        std::fs::create_dir_all(output).unwrap();
        std::fs::write(output.join("cases.json"), bytes).unwrap();
        std::fs::write(output.join("SHA256SUMS"), hashes).unwrap();
    } else {
        assert_eq!(std::fs::read(dir.join("cases.json")).unwrap(), bytes);
        assert_eq!(
            std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
            hashes
        );
    }
}
