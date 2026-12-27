use super::*;
use crate::ops::{OP_LIMITS_EVENTS, OP_LIMITS_STATUS, OP_LIMITS_SUBSCRIBE};
use astrocyte_core::allowance::Setting;
use astrocyte_core::catalog_client::CatalogCallError;
use astrocyte_core::charge_basis::{VaultAllowance, VaultAnswer, VaultBasis};
use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::multiplier::PlanPriceSource;
use fusiform_protocol::{PlanPricesRequest, PlanPricesResponse};
use subc_protocol::MachineId;

const SCREEN_NOW: i64 = 1_773_144_000_000; // 10 March 2026, 12:00 UTC.
const OWN: &str = "00000000000000000000000000000001";
const STALE: &str = "00000000000000000000000000000002";
const UNREADABLE: &str = "00000000000000000000000000000003";
const SIGN_IN: &str = "apikey:example:work";
const UNKNOWN: &str = "apikey:example:unknown";

struct Catalog(PlanPricesResponse);

impl PlanPriceSource for Catalog {
    fn plan_prices(&self, _: PlanPricesRequest) -> Result<PlanPricesResponse, CatalogCallError> {
        Ok(self.0.clone())
    }
}

fn seed_payers(state: &SharedState) {
    let mut reply: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../astrocyte-core/test-vectors/fusiform-charge-basis-v2/synthetic-at-transition.json"
    )))
    .unwrap();
    reply["charge_basis"] = json!([]);
    reply["plan_charge_basis"] = json!([]);
    state
        .refresh_charge_basis(&Catalog(serde_json::from_value(reply).unwrap()), 1)
        .unwrap();
    state.apply_vault_listing(
        [SIGN_IN.into(), UNKNOWN.into()].into(),
        BTreeMap::from([(
            SIGN_IN.into(),
            VaultAnswer {
                decision: VaultBasis {
                    basis: ChargeBasis::MeteredApi,
                    source: None,
                },
                allowance: Some(VaultAllowance {
                    setting: Setting {
                        amount: "5".into(),
                        unit: "request".into(),
                    },
                    provider: Some("example".into()),
                    first_seen_month: "2026-03".into(),
                }),
                retired: false,
            },
        )]),
    );
    dispatch(
        state,
        OP_EVENT_INGEST,
        json!({"producer":"fixture", "producer_ref":"example-unknown-call",
            "provider":"example", "model":"example-model", "auth_selection":UNKNOWN,
            "occurred_at_ms":SCREEN_NOW-3_600_000, "charge_basis":"unknown",
            "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture",
                "quantity_units":1,"quantity_exponent":0}]}),
    )
    .unwrap();
    crate::refresher::rebuild_summaries_for_test(state);
    state.count_unknown_payers_when_due(SCREEN_NOW, &mut std::time::Instant::now());
}

fn status_fixture() -> SharedState {
    let state = test_state();
    let settings = json!({"time_zone":"Europe/Madrid",
        "overall":{"day_usd":10,"month_usd":30}, "alfonso_default":{"day_usd":4},
        "alfonso":{"example-alfonso":{"month_usd":8}},
        "project":{"example-project":{"month_usd":12}},
        "sign_in":{(SIGN_IN):{"month_usd":9}},
        "media":[{"id":"example-image-rule","scope":{"overall":true},"kind":"image","mode":"ask"}]
    });
    limits(&state, settings.clone());
    state.identify_budget_computer(Some(MachineId::parse(OWN).unwrap()));
    state.reconcile_budget_at(SCREEN_NOW, zone("Europe/Madrid"));
    seed_payers(&state);
    state.reconcile_budget_at(SCREEN_NOW, zone("Europe/Madrid"));
    let mut params = request("example-task", 2);
    params["agent_id"] = json!("example-alfonso");
    params["project_id"] = json!("example-project");
    params["credential_id"] = json!(SIGN_IN);
    hold(&verdict(&state, params, SCREEN_NOW));

    let peer = test_state();
    let old = SCREEN_NOW - 6 * 60_000;
    limits(&peer, settings);
    peer.identify_budget_computer(Some(MachineId::parse(STALE).unwrap()));
    peer.reconcile_budget_at(old, zone("Europe/Madrid"));
    hold(&verdict(&peer, request("earlier-task", 1), old));
    let record = peer.fleet_totals_record(old, None).unwrap().unwrap();
    assert!(state
        .receive_fleet_totals(&MachineId::parse(STALE).unwrap(), &record, SCREEN_NOW)
        .unwrap());
    assert!(state
        .receive_fleet_totals(&MachineId::parse(UNREADABLE).unwrap(), b"{}", SCREEN_NOW)
        .is_err());
    state.reset_budget_watch_clock_for_test();
    state
}

fn call_status(state: &SharedState, params: Value, now: i64) -> Value {
    dispatch_with_clock(state, OP_LIMITS_STATUS, params, || now).unwrap()
}

fn same_members_except(full: &Value, compact: &Value, changed: &[&str]) {
    let full = full.as_object().unwrap();
    let compact = compact.as_object().unwrap();
    for (name, value) in full {
        if !changed.contains(&name.as_str()) {
            assert_eq!(compact.get(name), Some(value), "member {name}");
        }
    }
    assert!(compact.keys().all(|name| full.contains_key(name)));
}

fn assert_status_views(full: &Value, budgets: &Value, sign_ins: &Value) {
    assert_eq!(full["status_revision"], SCREEN_NOW);
    assert_eq!(
        full["overall"]["month"]["by_computer"][OWN]["held_nanos"],
        2_000_000_000
    );
    assert_eq!(full["computers"][1]["computer"], STALE);
    assert_eq!(full["computers"][1]["stale"], true);
    assert_eq!(full["computers"][2]["computer"], UNREADABLE);
    assert_eq!(full["computers"][2]["stale"], true);
    assert!(full["computers"][2].get("time_zone").is_none());
    assert!(full["overall"]["month"]["by_computer"]
        .get(UNREADABLE)
        .is_none());
    assert_eq!(full["media"][0]["rule_id"], "example-image-rule");
    assert_eq!(
        full["unknown_payer"],
        json!([{"credential_id":UNKNOWN,"calls_this_month":1}])
    );
    assert_eq!(full["sign_in"][SIGN_IN]["allowance"]["left"], "5");

    let scopes = ["alfonso", "project", "sign_in"];
    same_members_except(full, budgets, &scopes);
    for scope in scopes {
        let rows = full[scope].as_object().unwrap();
        assert_eq!(budgets[scope].as_object().unwrap().len(), rows.len());
        for (id, row) in rows {
            let compact = &budgets[scope][id];
            same_members_except(row, compact, &["day", "month"]);
            for period in ["day", "month"] {
                assert!(row[period]["by_computer"].get(OWN).is_some());
                same_members_except(&row[period], &compact[period], &["by_computer"]);
                assert!(compact[period].get("by_computer").is_none());
            }
        }
    }

    let budgets_only = [
        "at_limit",
        "when_unreachable",
        "alfonso_default",
        "alfonso",
        "project",
        "media",
    ];
    for member in budgets_only {
        assert!(sign_ins.get(member).is_none());
    }
    same_members_except(
        full,
        sign_ins,
        &[budgets_only.as_slice(), &["sign_in"]].concat(),
    );
    let rows = full["sign_in"].as_object().unwrap();
    assert_eq!(sign_ins["sign_in"].as_object().unwrap().len(), rows.len());
    for (id, row) in rows {
        let compact = &sign_ins["sign_in"][id];
        same_members_except(row, compact, &["day", "month"]);
        assert!(compact.get("day").is_none());
        same_members_except(&row["month"], &compact["month"], &["by_computer"]);
        assert!(compact["month"].get("by_computer").is_none());
    }
    assert!(sign_ins["sign_in"].get("apikey:example:missing").is_none());
}

#[test]
fn spend_limits_reads_period_uses_the_dst_calendar_without_publishing_a_status() {
    let state = test_state();
    state.reconcile_budget_at(SCREEN_NOW, zone("Europe/Madrid"));
    let at = |rfc3339| {
        chrono::DateTime::parse_from_rfc3339(rfc3339)
            .unwrap()
            .timestamp_millis()
    };
    let april = at("2026-03-31T22:00:00Z");
    let may = at("2026-04-30T22:00:00Z");
    let read = |now| call_status(&state, json!({"view":"period"}), now);
    let expected =
        |reset| json!({"time_zone":"Europe/Madrid","overall":{"month":{"resets_at_ms":reset}}});
    assert_eq!(read(april - 1), expected(april));
    assert!(state
        .0
        .budget
        .published
        .read()
        .unwrap()
        .last_status
        .is_none());

    let full = limits_status(&state, april - 1);
    assert_eq!(full["overall"]["month"]["resets_at_ms"], april);
    let snapshot = || {
        state
            .0
            .budget
            .published
            .read()
            .unwrap()
            .last_status
            .clone()
            .unwrap()
    };
    let march_status = snapshot();
    assert_eq!(read(april), expected(may));
    assert!(std::sync::Arc::ptr_eq(&march_status, &snapshot()));
    let april_status = call_status(&state, json!({"view":"sign_ins"}), april);
    assert_eq!(april_status["overall"]["month"]["resets_at_ms"], may);
    assert!(april_status["status_revision"].as_u64() > full["status_revision"].as_u64());
    assert_eq!(april_status["computers"], json!([]));
    assert_eq!(april_status["sign_in"], json!({}));
    assert!(april_status.get("unknown_payer").is_none());
    assert!(april_status.get("unknown_cost_requests").is_none());
}

#[test]
fn spend_limits_reads_dispatch_refuses_malformed_requests() {
    let state = test_state();
    let reads = crate::state::TableReads::watch(&state, "sqlite_sequence");
    for (method, params) in [
        (OP_LIMITS_STATUS, json!({"view":null})),
        (OP_LIMITS_STATUS, json!({"view":"full"})),
        (OP_LIMITS_STATUS, json!({"view":"period","extra":1})),
        (OP_LIMITS_STATUS, json!(["period"])),
        (OP_LIMITS_SUBSCRIBE, json!({"view":"budgets"})),
        (OP_LIMITS_EVENTS, json!({"newest":null})),
        (OP_LIMITS_EVENTS, json!({"newest":false})),
        (OP_LIMITS_EVENTS, json!({"newest":1})),
        (OP_LIMITS_EVENTS, json!({"newest":true,"after":"c0"})),
        (OP_LIMITS_EVENTS, json!({"newest":true,"after":null})),
        (OP_LIMITS_EVENTS, json!([null, null, true])),
    ] {
        let (read, result) = reads.during(|| {
            dispatch_with_clock(&state, method, params.clone(), || panic!("read clock"))
        });
        assert!(
            !read,
            "{method} read the cursor for malformed params {params}"
        );
        assert_eq!(result.unwrap_err().0, "malformed", "{method}: {params}");
    }
    for newest in [json!({}), json!({"newest":true})] {
        for (limit, expected) in [(0, "invalid_request"), (1001, "range_too_large")] {
            let mut params = newest.clone();
            params["limit"] = json!(limit);
            assert_eq!(
                dispatch(&state, OP_LIMITS_EVENTS, params).unwrap_err().0,
                expected
            );
        }
    }
}

fn exchange(method: &str, params: Value, result: &Value) -> Value {
    json!({"request":{"method":method,"params":params},"reply":{"result":result}})
}

fn newest_exchange() -> Value {
    let state = test_state();
    state.reconcile_budget_at(NOW, zone("UTC"));
    for (cap, name) in [(1, "oldest"), (2, "earlier"), (3, "removed"), (4, "latest")] {
        set_day_limit(&state, cap);
        let decision = verdict(&state, request(name, 5), NOW - i64::try_from(cap).unwrap());
        assert_eq!(decision["decision"], "refuse");
    }
    assert!(state.flush_budget_mirror().unwrap());
    state
        .ordered_write(|tx| {
            tx.execute("DELETE FROM spend_limit_event WHERE cursor=3", [])
                .map_err(|error| error.to_string())?;
            Ok(((), false))
        })
        .unwrap();

    let page = |params| dispatch(&state, OP_LIMITS_EVENTS, params).unwrap();
    let params = json!({"newest":true,"limit":2});
    let window = page(params.clone());
    let forward = page(json!({"after":null,"limit":null}));
    assert_eq!(forward, page(json!({})));
    assert_eq!(
        window,
        json!({"through":"c4","rows":[forward["rows"][1],forward["rows"][2]]})
    );
    assert_eq!(window["rows"][0]["cursor"], "c2");
    assert_eq!(window["rows"][1]["cursor"], "c4");
    assert!(window["rows"][0]["at_ms"].as_i64() > window["rows"][1]["at_ms"].as_i64());

    set_day_limit(&state, 5);
    assert_eq!(
        verdict(&state, request("after-window", 6), NOW)["decision"],
        "refuse"
    );
    assert!(state.flush_budget_mirror().unwrap());
    let resumed = page(json!({"after":window["through"]}));
    assert_eq!(resumed["rows"].as_array().unwrap().len(), 1);
    assert_eq!(resumed["rows"][0]["request_id"], "after-window");
    assert_eq!(resumed["rows"][0]["cursor"], "c5");
    assert_eq!(resumed["through"], "c5");
    exchange(OP_LIMITS_EVENTS, params, &window)
}

#[test]
fn spend_limits_reads_newest_and_forward_keep_the_same_default_and_maximum() {
    let state = test_state();
    set_day_limit(&state, 1);
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(
        verdict(&state, request("first", 2), NOW)["decision"],
        "refuse"
    );
    assert!(state.flush_budget_mirror().unwrap());
    let mut event = stored_events(&state).pop().unwrap().1;
    state
        .ordered_write(|tx| {
            for index in 2..=201 {
                event.request_id = format!("fixture-{index}");
                event.limit.limit_nanos = index * 1_000_000_000;
                store::append_event(tx, &event).map_err(|error| error.to_string())?;
            }
            Ok(((), false))
        })
        .unwrap();

    let page = |params| dispatch(&state, OP_LIMITS_EVENTS, params).unwrap();
    let forward = page(json!({}));
    let newest = page(json!({"newest":true}));
    for window in [&forward, &newest] {
        assert_eq!(window["rows"].as_array().unwrap().len(), 200);
    }
    assert_eq!(forward["rows"][0]["request_id"], "first");
    assert_eq!(forward["rows"][199]["request_id"], "fixture-200");
    assert_eq!(newest["rows"][0]["request_id"], "fixture-2");
    assert_eq!(newest["rows"][199]["request_id"], "fixture-201");
    assert_eq!(forward["through"], newest["through"]);
    assert_eq!(newest["through"], newest["rows"][199]["cursor"]);
    let all = page(json!({"newest":true,"limit":1000}));
    assert_eq!(all, page(json!({"limit":1000})));
    assert_eq!(all["rows"].as_array().unwrap().len(), 201);
}

#[test]
fn spend_limits_reads_vectors_pin_the_full_reply_and_the_compact_views() {
    let state = status_fixture();
    let full = limits_status(&state, SCREEN_NOW);
    let budgets_params = json!({"view":"budgets"});
    let sign_ins_params = json!({"view":"sign_ins"});
    let period_params = json!({"view":"period"});
    let budgets = call_status(&state, budgets_params.clone(), SCREEN_NOW);
    let sign_ins = call_status(&state, sign_ins_params.clone(), SCREEN_NOW);
    let period = call_status(&state, period_params.clone(), SCREEN_NOW);
    assert_status_views(&full, &budgets, &sign_ins);
    assert_eq!(
        period["overall"]["month"]["resets_at_ms"],
        full["overall"]["month"]["resets_at_ms"]
    );
    assert_eq!(limits_status(&state, SCREEN_NOW), full);

    let size = |result: &Value| serde_json::to_vec(&json!({"result":result})).unwrap().len();
    let (a, b, c, d) = (size(&full), size(&budgets), size(&sign_ins), size(&period));
    assert!(a > b && b > c && c > d);
    println!("Compact JSON reply bytes: full={a}, budgets={b}, sign_ins={c}, period={d}");

    let vectors = json!([
        exchange(OP_LIMITS_STATUS, json!({}), &full),
        exchange(OP_LIMITS_STATUS, budgets_params, &budgets),
        exchange(OP_LIMITS_STATUS, sign_ins_params, &sign_ins),
        exchange(OP_LIMITS_STATUS, period_params, &period),
        newest_exchange(),
    ]);
    let bytes = format!("{}\n", serde_json::to_string_pretty(&vectors).unwrap());
    let checksums = format!("{:x}  exchanges.json\n", Sha256::digest(bytes.as_bytes()));
    if let Some(output) = std::env::var_os("ASTROCYTE_WRITE_BUDGET_SCREEN_VECTORS") {
        let output = PathBuf::from(output);
        std::fs::create_dir_all(&output).unwrap();
        std::fs::write(output.join("exchanges.json"), &bytes).unwrap();
        std::fs::write(output.join("SHA256SUMS"), &checksums).unwrap();
    } else {
        let pinned = sample_dir("budget-screen-v1");
        assert_eq!(
            std::fs::read_to_string(pinned.join("exchanges.json")).unwrap(),
            bytes
        );
        assert_eq!(
            std::fs::read_to_string(pinned.join("SHA256SUMS")).unwrap(),
            checksums
        );
    }
}
