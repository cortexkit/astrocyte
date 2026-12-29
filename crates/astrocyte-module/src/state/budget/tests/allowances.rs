use super::*;

use crate::ops::{
    dispatch_with_clock, OP_ALLOWANCE_LEFT, OP_BUDGET_RELEASE, OP_LIMITS_STATUS, OP_VERDICT,
};
use crate::state::budget::allowance::ProviderUnits;
use crate::state::CallDelivery;
use astrocyte_core::allowance::{Setting, UNIT_SCALE};
use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use astrocyte_core::charge_basis::{VaultAllowance, VaultAnswer, VaultBasis};
use astrocyte_core::fact::ChargeBasis;
use fusiform_protocol::{
    catalog_trust_path, CatalogGetRequest, CatalogGetResponse, StatusRequest, StatusResponse,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use subc_protocol::MachineId;

const KEY: &str = "apikey:tavily:search";
const USD: &str = "apikey:openai:cash";
const BAD_UNIT: &str = "apikey:openai:wrong-unit";
const OWN: &str = "00000000000000000000000000000001";
const PEER: &str = "00000000000000000000000000000002";
const NANOS: i64 = 1_000_000_000;

fn date(day: u32) -> i64 {
    chrono::NaiveDate::from_ymd_opt(2026, 1, day)
        .unwrap()
        .and_hms_opt(12, 0, 0)
        .unwrap()
        .and_utc()
        .timestamp_millis()
}

pub(super) fn answer(
    amount: &str,
    unit: &str,
    provider: &str,
    first_seen_at_ms: i64,
) -> VaultAnswer {
    VaultAnswer {
        decision: VaultBasis {
            basis: ChargeBasis::MeteredApi,
            source: None,
        },
        allowance: Some(VaultAllowance {
            setting: Setting {
                amount: amount.into(),
                unit: unit.into(),
            },
            provider: Some(provider.into()),
            first_seen_month: chrono::DateTime::from_timestamp_millis(first_seen_at_ms)
                .unwrap()
                .format("%Y-%m")
                .to_string(),
        }),
        retired: false,
    }
}

pub(super) fn seed_call(state: &SharedState, key: &str, at: i64, units: i64, nanos: i64) {
    let mut event: astrocyte_core::ingest::EventRecordRequest = serde_json::from_value(json!({
            "producer":"allowance-fixture", "producer_ref":format!("{key}-{at}-{units}"),
            "provider":"tavily", "model":"search", "occurred_at_ms":at, "auth_selection":key,
            "charge_basis":"metered_api", "measurements":[{
                "role":"request", "unit":"request", "kind":"billed", "source":"fixture",
                "quantity_units":units, "quantity_exponent":0
            }]
    }))
    .unwrap();
    event.resolved_credential = Some(key.into());
    state
        .ordered_write(|tx| {
            let outcome = state
                .record_call_in_tx(tx, &event, at, CallDelivery::Transcript)
                .map_err(|error| format!("{error:?}"))?;
            let id = &outcome.event_id;
            let price = || -> rusqlite::Result<()> {
                tx.execute(
                    "UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_id=?1",
                    [id],
                )?;
                tx.execute(
                    "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
                charge_basis,basis_covered,currency,charge_nanos,rate_units,rate_exponent,
                floor_state,catalog_source,resolved_at_ms,catalog_entry,origin,recorded_at_ms)
                SELECT event_key,'request','request',1,'priced','metered_api',0,'USD',?2,1,9,
                'none','fixture',?3,'{}','pricing_pass',?3 FROM usage_event WHERE event_id=?1",
                    params![id, nanos, at],
                )?;
                Ok(())
            };
            price().map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
}

fn read(state: &SharedState, method: &str, params: Value, now: i64) -> Value {
    dispatch_with_clock(state, method, params, || now).unwrap()
}

fn cost(id: &str) -> Value {
    json!({"request_id": id, "kind": "model", "credential_id": KEY, "est_cost_nanos": 2 * NANOS})
}

fn state_with_limit() -> SharedState {
    let state = test_state();
    state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
        "time_zone": "UTC", "sign_in": {(KEY): {"month_usd": 1}}, "at_limit":"refuse"
    }))
    .unwrap();
    state.replace_vault_answers(BTreeMap::from([(
        KEY.into(),
        answer("3", "request", "tavily", date(12)),
    )]));
    seed_call(&state, KEY, date(11), 1, NANOS);
    state.reconcile_budget_at(date(12), zone("UTC"));
    state
}

fn wire_sample(set: &str, body: &Value) {
    let bytes = format!("{}\n", serde_json::to_string_pretty(body).unwrap());
    let directory = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors")
        .join(set);
    let checksums = format!("{:x}  exchanges.json\n", Sha256::digest(bytes.as_bytes()));
    if std::env::var_os("ASTROCYTE_WRITE_ALLOWANCE_VECTORS").is_some() {
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join("exchanges.json"), bytes).unwrap();
        std::fs::write(directory.join("SHA256SUMS"), checksums).unwrap();
    } else {
        assert_eq!(
            std::fs::read(directory.join("exchanges.json")).unwrap(),
            bytes.as_bytes()
        );
        assert_eq!(
            std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
            checksums
        );
    }
}

fn exchange(method: &str, params: Value, result: Value) -> Value {
    json!({"request": {"method": method, "params": params}, "reply": {"result": result}})
}

#[test]
fn allowance_left_vectors_from_dispatch() {
    let state = state_with_limit();
    let now = date(12);
    state.replace_vault_answers(BTreeMap::from([
        (KEY.into(), answer("3", "request", "tavily", now)),
        (USD.into(), answer("1.25", "usd", "openai", now)),
        (BAD_UNIT.into(), answer("7", "result", "openai", now)),
    ]));
    state
        .0
        .budget
        .allowance_catalog
        .write()
        .unwrap()
        .providers
        .insert(
            "openai".into(),
            ProviderUnits {
                version: Some(1),
                units: ["token".into()].into(),
            },
        );
    seed_call(&state, USD, date(11), 1, 650_000_001);
    state.identify_budget_computer(Some(MachineId::parse(OWN).unwrap()));
    state
        .0
        .budget
        .published
        .write()
        .unwrap()
        .fleet
        .known_computers
        .insert(PEER.into());
    state.reconcile_budget_at(now, zone("UTC"));
    let params = json!({"credentials": [KEY, "unknown-key", BAD_UNIT, USD]});
    let reply = read(&state, OP_ALLOWANCE_LEFT, params.clone(), now);
    assert_eq!(
        reply,
        json!({"month":"2026-01", "time_zone":"UTC", "keys":[
            {"credential":KEY,"status":"active","allowance":{"amount":"3","unit":"request"},
                "used":"1","left":"2","computers_missing":[PEER]},
            {"credential":"unknown-key","status":"none","computers_missing":[]},
            {"credential":BAD_UNIT,"status":"unit_not_billed","allowance":{"amount":"7","unit":"result"},"computers_missing":[PEER]},
            {"credential":USD,"status":"active","allowance":{"amount":"1.25","unit":"usd"},
                "used":"0.650000001","left":"0.599999999","computers_missing":[PEER]}
        ]})
    );
    wire_sample(
        "allowance-left-v1",
        &exchange(OP_ALLOWANCE_LEFT, params, reply),
    );
}

/// A Model Catalog that bills in one unit, or doesn't answer while there is none.
#[derive(Default)]
struct UnitCatalog(std::sync::Mutex<Option<&'static str>>);

impl UnitCatalog {
    fn unit(&self) -> Result<&'static str, CatalogCallError> {
        self.0.lock().unwrap().ok_or(CatalogCallError {
            code: "unavailable".into(),
            message: "no route".into(),
        })
    }
}

impl CatalogConnection for UnitCatalog {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        self.unit()?;
        Ok(serde_json::from_value(json!({
            "source":"fake", "catalog_version":1, "rates_version":1, "model_count":1,
            "era_count":1, "recent_polls":[], "history_begins_at_ms":1
        }))
        .unwrap())
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let key = match self.unit()? {
            "token" => "rate.input".to_owned(),
            unit => format!("rate.input.per_{unit}"),
        };
        let rate = json!({"state":"priced", "units":1, "exponent":0, "currency":"USD",
            "unit_provenance":{"kind":"stated"}});
        let model = format!("{}/model", request.provider_id.unwrap());
        Ok(serde_json::from_value(json!({
            "source":"fake", "resolved_at_ms":1, "catalog_version":1, "models":{model:{key:rate}}
        }))
        .unwrap())
    }
}

/// With the free amount counted as usable, Service Connections would be told of free
/// searches that don't exist.
#[test]
fn allowance_unit_that_is_not_billed_stays_so_until_the_catalog_answers_again() {
    let directory = tempfile::tempdir().unwrap();
    let trust_file = catalog_trust_path(directory.path());
    std::fs::create_dir_all(trust_file.parent().unwrap()).unwrap();
    let trusted = |state: &SharedState, sample: &[u8]| {
        std::fs::write(&trust_file, sample).unwrap();
        state.catalog_trust().expire_check_for_test();
        assert!(state.check_catalog_trust().is_none());
    };
    let state = state_with_limit();
    let now = date(12);
    let catalog = Arc::new(UnitCatalog::default());
    *catalog.0.lock().unwrap() = Some("token");
    state
        .configure_catalog_trust(directory.path(), catalog.clone())
        .unwrap();
    trusted(
        &state,
        include_bytes!("../../../../test-vectors/fusiform-catalog-trust-v1/verified-file.json"),
    );
    state
        .install_catalog(Some(CatalogClient::connect(catalog.clone()).unwrap()))
        .unwrap();
    let answers = || BTreeMap::from([(BAD_UNIT.into(), answer("7", "result", "openai", now))]);
    state.replace_vault_answers(answers());
    let left = || {
        let reply = read(
            &state,
            OP_ALLOWANCE_LEFT,
            json!({"credentials":[BAD_UNIT]}),
            now,
        );
        (
            reply["keys"][0]["status"].clone(),
            reply["keys"][0]["left"].clone(),
        )
    };
    let not_billed = (json!("unit_not_billed"), Value::Null);
    state.refresh_allowance_catalog();
    assert_eq!(left(), not_billed);

    let (_listener, problems) = crate::test_support::listen_to_problems();
    let failures = || {
        let lines = problems.lock().unwrap();
        let read = |line: &&String| line.contains("could not read which units a provider bills");
        lines.iter().filter(read).count()
    };
    *catalog.0.lock().unwrap() = None;
    trusted(
        &state,
        include_bytes!("../../../../test-vectors/fusiform-catalog-trust-v1/recovered-file.json"),
    );
    // The new trust period also waits for a new listing of the vault.
    state.replace_vault_answers(answers());
    for _ in 0..3 {
        state.refresh_allowance_catalog();
        assert_eq!(left(), not_billed);
    }
    assert_eq!(failures(), 1);

    *catalog.0.lock().unwrap() = Some("result");
    state.refresh_allowance_catalog();
    assert_eq!(left(), (json!("active"), json!("7")));
    assert_eq!(failures(), 1);

    // An outage while the answer is current needs no line, and the next failed read
    // gets a new one.
    *catalog.0.lock().unwrap() = None;
    state.refresh_allowance_catalog();
    assert_eq!(failures(), 1);
    state.reread_allowance_catalog();
    state.refresh_allowance_catalog();
    assert_eq!(failures(), 2);
}

/// The budget pass can hold the ledger connection for seconds. A spender that
/// asks what is left meanwhile gets the usage of the last pass at once.
#[test]
fn allowance_left_answers_while_a_budget_pass_holds_the_ledger_connection() {
    let state = state_with_limit();
    let (sender, receiver) = std::sync::mpsc::channel();
    let asking = state.clone();
    state
        .with_budget_reader(|_| {
            std::thread::spawn(move || {
                let params = json!({"credentials": [KEY, "unknown-key"]});
                sender.send(read(&asking, OP_ALLOWANCE_LEFT, params, date(12)))
            });
            let reply = receiver
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("the answer waited for the ledger connection");
            assert_eq!(reply["keys"][0]["left"], "2");
            assert_eq!(reply["keys"][1]["status"], "none");
            Ok(())
        })
        .unwrap();
}

/// The last pass can be older than a new month or a changed setting. Then the
/// ledger answers.
#[test]
fn allowance_left_reads_the_ledger_when_the_last_pass_does_not_fit() {
    let state = state_with_limit();
    let left = |now| {
        let reply = read(
            &state,
            OP_ALLOWANCE_LEFT,
            json!({"credentials": [KEY]}),
            now,
        );
        (
            reply["month"].as_str().unwrap().to_owned(),
            reply["keys"][0]["status"].as_str().unwrap().to_owned(),
            reply["keys"][0]["left"].as_str().map(str::to_owned),
        )
    };
    let active = |month: &str, left: &str| (month.into(), "active".into(), Some(left.into()));
    assert_eq!(left(date(12)), active("2026-01", "2"));
    let february = date(12) + 31 * 86_400_000;
    assert_eq!(left(february), active("2026-02", "3"));

    state.replace_vault_answers(BTreeMap::from([(
        KEY.into(),
        answer("10", "request", "tavily", date(12)),
    )]));
    assert_eq!(left(date(12)), active("2026-01", "9"));
    // Two requests so far, which cost four dollars together.
    seed_call(&state, KEY, date(11) + 1, 1, 3 * NANOS);
    state.reconcile_budget_at(date(12), zone("UTC"));
    assert_eq!(left(date(12)), active("2026-01", "8"));
    state.replace_vault_answers(BTreeMap::from([(
        KEY.into(),
        answer("10", "usd", "tavily", date(12)),
    )]));
    assert_eq!(left(date(12)), active("2026-01", "6"));

    state.replace_vault_answers(BTreeMap::new());
    assert_eq!(left(date(12)), ("2026-01".into(), "none".into(), None));
}

#[test]
fn budget_allowance_vectors_from_dispatch() {
    let state = state_with_limit();
    let now = date(12);
    let inside_params = cost("inside-allowance");
    let mut inside = read(&state, OP_VERDICT, inside_params.clone(), now);
    assert_eq!(inside["decision"], "allow");
    let hold = inside["hold_id"].as_str().unwrap();
    assert_eq!(
        read(&state, OP_BUDGET_RELEASE, json!({"hold_id":hold}), now)["released"],
        true
    );
    inside["hold_id"] = json!("example-hold");
    seed_call(&state, KEY, date(11) + 1, 3, 3 * NANOS);
    state.reconcile_budget_at(now, zone("UTC"));
    let mut status = read(&state, OP_LIMITS_STATUS, json!({}), now);
    assert_eq!(status["overall"]["month"]["priced_nanos"], NANOS);
    assert_eq!(status["sign_in"][KEY]["month"]["priced_nanos"], NANOS);
    assert_eq!(
        status["sign_in"][KEY]["allowance"],
        json!({"amount":"3","unit":"request","used":"4","left":"0"})
    );
    let list_price = state
        .with_conn(|conn| {
            conn.query_row("SELECT SUM(charge_nanos) FROM priced_charge", [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(
        list_price,
        4 * NANOS,
        "credit must not change recorded charges"
    );
    let over_params = cost("past-allowance");
    let over = read(&state, OP_VERDICT, over_params.clone(), now);
    assert_eq!(over["decision"], "refuse");
    assert_eq!(over["limit"]["spent_nanos"], NANOS);
    assert!(status["status_revision"].is_u64());
    status["status_revision"] = json!(now);
    wire_sample(
        "budget-allowance-v1",
        &json!({
            "inside": exchange(OP_VERDICT, inside_params, inside),
            "status": exchange(OP_LIMITS_STATUS, json!({}), status),
            "past": exchange(OP_VERDICT, over_params, over)
        }),
    );
}

#[test]
fn allowance_parallel_holds_cannot_both_claim_the_last_free_units_even_after_reload() {
    let state = state_with_limit();
    let now = date(12);
    let (a, b) = std::thread::scope(|scope| {
        let first = scope.spawn(|| read(&state, OP_VERDICT, cost("a"), now));
        let second = scope.spawn(|| read(&state, OP_VERDICT, cost("b"), now));
        (first.join().unwrap(), second.join().unwrap())
    });
    let (allowed, denied) = if a["decision"] == "allow" {
        (&a, &b)
    } else {
        (&b, &a)
    };
    assert_eq!(denied["decision"], "refuse");
    let hold = allowed["hold_id"].as_str().unwrap();
    assert_eq!(
        read(&state, OP_LIMITS_STATUS, json!({}), now)["sign_in"][KEY]["month"]["held_nanos"],
        0
    );
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, totals, _| {
        let month = totals.unwrap().periods.month.start_ms;
        assert_eq!(
            ledger
                .holds
                .allowance_held(KEY, "request", month, &Default::default(), now),
            2 * UNIT_SCALE
        );
    });
    assert_eq!(
        read(&state, OP_VERDICT, cost("after-reload"), now)["decision"],
        "refuse"
    );
    assert_eq!(
        read(&state, OP_BUDGET_RELEASE, json!({"hold_id":hold}), now)["released"],
        true
    );
    assert_eq!(
        read(&state, OP_VERDICT, cost("after-release"), now)["decision"],
        "allow"
    );
}

/// A picture's key can be known only after its first question. The free units of
/// that key then come off what the order reserves.
#[test]
fn allowance_of_a_key_named_later_comes_off_the_media_hold() {
    let state = state_with_limit();
    let now = date(12);
    state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
        "time_zone": "UTC", "overall": {"month_usd": 50}, "sign_in": {(KEY): {"month_usd": 1}},
        "at_limit": "refuse"
    }))
    .unwrap();
    let mut order = json!({"request_id":"order", "kind":"media", "est_cost_nanos":2 * NANOS,
        "media":{"kind":"speech", "use":"stack", "provider":"tavily", "model":"search",
            "output":"one message"}});
    let overall =
        || read(&state, OP_LIMITS_STATUS, json!({}), now)["overall"]["month"]["held_nanos"].clone();
    let placed = read(&state, OP_VERDICT, order.clone(), now);
    assert_eq!(overall(), 2 * NANOS);
    order["credential_id"] = json!(KEY);
    // Without the free units, two dollars would not fit into this key's one.
    assert_eq!(read(&state, OP_VERDICT, order.clone(), now), placed);
    assert_eq!(overall(), 0);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(overall(), 0);
    assert_eq!(read(&state, OP_VERDICT, order, now), placed);
    state.with_budget_ledger(|ledger, totals, _| {
        let month = totals.unwrap().periods.month.start_ms;
        let held = ledger
            .holds
            .allowance_held(KEY, "request", month, &Default::default(), now);
        assert_eq!(held, 2 * UNIT_SCALE);
    });
}

#[test]
fn allowance_reopened_hold_does_not_restore_released_or_expired_free_portions() {
    for released in [true, false] {
        let state = state_with_limit();
        let start = date(12);
        let original = read(&state, OP_VERDICT, cost("original"), start);
        let old_hold = original["hold_id"].as_str().unwrap();
        let now = if released {
            assert_eq!(
                read(
                    &state,
                    OP_BUDGET_RELEASE,
                    json!({"hold_id":old_hold}),
                    start
                )["released"],
                true
            );
            start
        } else {
            start + 31 * 60_000
        };
        let intervening = read(&state, OP_VERDICT, cost("intervening"), now);
        let other_hold = intervening["hold_id"].as_str().unwrap();
        let mut reopen = cost("reopen");
        reopen["hold_id"] = json!(old_hold);
        reopen["est_cost_nanos"] = json!(0);
        assert_eq!(read(&state, OP_VERDICT, reopen, now)["hold_id"], old_hold);
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        state.with_budget_ledger(|ledger, totals, _| {
            let month = totals.unwrap().periods.month.start_ms;
            assert_eq!(
                ledger
                    .holds
                    .allowance_held(KEY, "request", month, &Default::default(), now),
                2 * UNIT_SCALE
            );
        });
        assert_eq!(
            read(
                &state,
                OP_BUDGET_RELEASE,
                json!({"hold_id":other_hold}),
                now
            )["released"],
            true
        );
        let mut renewal = cost("new-grant");
        renewal["hold_id"] = json!(old_hold);
        assert_eq!(read(&state, OP_VERDICT, renewal, now)["hold_id"], old_hold);
    }
}

#[test]
fn budget_run_estimate_allowance_reuses_placement_credit_without_reserving_it_twice() {
    let state = test_state();
    let now = date(12);
    let switched = "apikey:tavily:second";
    state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
        "time_zone": "UTC", "sign_in": {(KEY):{"month_usd":0}, (switched):{"month_usd":0}},
        "at_limit":"refuse"
    }))
    .unwrap();
    state.replace_vault_answers(BTreeMap::from([
        (KEY.into(), answer("101", "request", "tavily", now)),
        (switched.into(), answer("4", "request", "tavily", now)),
    ]));
    seed_call(&state, KEY, date(11), 1, NANOS);
    seed_call(&state, switched, date(11), 1, NANOS);
    state.reconcile_budget_at(now, zone("UTC"));
    let ask = |id, key, dollars, hold_id: Option<&str>, at| {
        let mut params = json!({"request_id": id, "kind": "model", "credential_id": key,
            "est_cost_nanos": dollars * NANOS});
        if let Some(hold_id) = hold_id {
            params["hold_id"] = json!(hold_id);
        } else if id == "run" {
            params["est_covers"] = json!("run");
        }
        read(&state, OP_VERDICT, params, at)
    };
    let held = |key, at| {
        state.with_budget_ledger(|ledger, totals, _| {
            ledger.holds.allowance_held(
                key,
                "request",
                totals.unwrap().periods.month.start_ms,
                &Default::default(),
                at,
            ) / UNIT_SCALE
        })
    };
    let placed = ask("run", KEY, 80, None, now);
    assert_eq!(placed["decision"], "allow");
    let original = placed["hold_id"].as_str().unwrap();
    assert_eq!(held(KEY, now), 80);
    assert_eq!(
        ask("half-a", KEY, 50, Some(original), now + 1)["decision"],
        "allow"
    );
    assert_eq!(held(KEY, now + 1), 80);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(
        ask("half-b", KEY, 50, Some(original), now + 2)["decision"],
        "allow"
    );
    assert_eq!(held(KEY, now + 2), 100);
    assert_eq!(
        ask("third", KEY, 1, Some(original), now + 3)["decision"],
        "refuse"
    );
    assert_eq!(ask("other", KEY, 1, None, now + 3)["decision"], "refuse");
    assert_eq!(
        ask("wrong-key", switched, 4, Some(original), now + 4)["decision"],
        "refuse"
    );
    assert_eq!(
        ask("move-key", switched, 3, Some(original), now + 5)["decision"],
        "allow"
    );
    assert_eq!(held(switched, now + 5), 3);
    assert_eq!(held(KEY, now + 5), 100);

    let expired = now + 31 * 60_000;
    assert_eq!(
        ask("intervening", KEY, 80, None, expired)["decision"],
        "allow"
    );
    assert_eq!(
        ask("expired", KEY, 21, Some(original), expired)["decision"],
        "refuse"
    );
    assert_eq!(
        ask("reopen", KEY, 10, Some(original), expired)["decision"],
        "allow"
    );
    assert_eq!(
        ask("new-epoch", KEY, 11, Some(original), expired + 1)["decision"],
        "refuse"
    );
    assert_eq!(held(KEY, expired + 1), 90);
}

#[test]
fn allowance_fleet_day_usage_round_trips_and_reallocates_monday_on_each_computer() {
    let now = date(14);
    for (peer_day, billed_local) in [(11, 4), (13, 0)] {
        let new_box = |computer, day, units| {
            let state = test_state();
            state.identify_budget_computer(Some(MachineId::parse(computer).unwrap()));
            state.replace_vault_answers(BTreeMap::from([(
                KEY.into(),
                answer("10", "request", "tavily", date(12)),
            )]));
            seed_call(&state, KEY, date(day), units, units * NANOS);
            state.reconcile_budget_at(now, zone("UTC"));
            state
        };
        let local = new_box(OWN, 12, 6);
        let peer = new_box(PEER, peer_day, 8);
        let give = |target: &SharedState, id, bytes: &[u8]| {
            assert!(target
                .receive_fleet_totals(&MachineId::parse(id).unwrap(), bytes, now)
                .unwrap());
        };
        // The publisher carries daily usage. A record without it, as an older
        // Tracker publishes, leaves that computer missing.
        let mut old: Value =
            serde_json::from_slice(&peer.fleet_totals_record(now, None).unwrap().unwrap()).unwrap();
        assert!(old.get("allowance_usage").is_some());
        assert_eq!(old["managed_usage"], true);
        let members = old.as_object_mut().unwrap();
        members.remove("allowance_usage");
        members.remove("managed_usage");
        give(&local, PEER, &serde_json::to_vec(&old).unwrap());
        let request = json!({"credentials": [KEY]});
        let local_left = read(&local, OP_ALLOWANCE_LEFT, request.clone(), now);
        assert_eq!(local_left["keys"][0]["used"], "6");
        assert_eq!(local_left["keys"][0]["computers_missing"], json!([PEER]));

        let peer_bytes = peer.fleet_totals_record_with_allowances(now);
        let record: Value = serde_json::from_slice(&peer_bytes).unwrap();
        assert_eq!(record["managed_usage"], true);
        assert_eq!(
            record["allowance_usage"][KEY]["days"],
            json!([[peer_day, "8"]])
        );
        give(&local, PEER, &peer_bytes);
        give(&peer, OWN, &local.fleet_totals_record_with_allowances(now));
        let merged = read(&local, OP_ALLOWANCE_LEFT, request.clone(), now);
        assert_eq!(merged["keys"][0]["used"], "14");
        assert_eq!(merged["keys"][0]["computers_missing"], json!([]));

        local.reconcile_budget_at(now, zone("UTC"));
        peer.reconcile_budget_at(now, zone("UTC"));
        give(&local, PEER, &peer.fleet_totals_record_with_allowances(now));
        let status = read(&local, OP_LIMITS_STATUS, json!({}), now);
        assert_eq!(
            status["overall"]["month"]["by_computer"][OWN]["priced_nanos"],
            billed_local * NANOS
        );
        assert_eq!(status["overall"]["month"]["priced_nanos"], 4 * NANOS);
        let stale = read(&local, OP_ALLOWANCE_LEFT, request, now + 301_000);
        assert_eq!(stale["keys"][0]["used"], "14");
        assert_eq!(stale["keys"][0]["computers_missing"], json!([PEER]));
    }
}

/// This computer used 6 requests on the 12th and the other one 8 on the 11th, on a
/// key with 10 free a month. Four are billed here, which reaches the $4 limit.
fn computers_sharing_an_allowance(now: i64) -> (SharedState, SharedState) {
    let new_box = |computer, day, units| {
        let state = test_state();
        state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
            "time_zone": "UTC", "overall": {"month_usd": 4}, "at_limit":"refuse"
        }))
        .unwrap();
        state.identify_budget_computer(Some(MachineId::parse(computer).unwrap()));
        state.replace_vault_answers(BTreeMap::from([(
            KEY.into(),
            answer("10", "request", "tavily", date(12)),
        )]));
        seed_call(&state, KEY, date(day), units, units * NANOS);
        state.reconcile_budget_at(now, zone("UTC"));
        state
    };
    (new_box(OWN, 12, 6), new_box(PEER, 11, 8))
}

#[test]
fn allowance_usage_from_a_sleeping_or_clock_ahead_computer_keeps_counting_this_month() {
    let now = date(14);
    let (local, peer) = computers_sharing_an_allowance(now);
    local
        .receive_fleet_totals(
            &MachineId::parse(PEER).unwrap(),
            &peer.fleet_totals_record_with_allowances(now),
            now,
        )
        .unwrap();
    let last_of_month = date(31);
    for (at, missing) in [
        (now, json!([])),
        (now - 60_000, json!([])),
        (now + 301_000, json!([PEER])),
        (last_of_month, json!([PEER])),
    ] {
        local.reconcile_budget_at(at, zone("UTC"));
        let status = read(&local, OP_LIMITS_STATUS, json!({}), at);
        assert_eq!(status["overall"]["month"]["priced_nanos"], 4 * NANOS);
        assert_eq!(
            status["sign_in"][KEY]["allowance"],
            json!({"amount":"10","unit":"request","used":"14","left":"0"})
        );
        let left = read(&local, OP_ALLOWANCE_LEFT, json!({"credentials":[KEY]}), at);
        assert_eq!(left["keys"][0]["used"], "14");
        assert_eq!(left["keys"][0]["left"], "0");
        assert_eq!(left["keys"][0]["computers_missing"], missing);
        let verdict = read(&local, OP_VERDICT, cost(&format!("run-{at}")), at);
        assert_eq!(verdict["decision"], "refuse");
        assert_eq!(verdict["limit"]["spent_nanos"], 4 * NANOS);
    }
}

#[test]
fn allowance_unmarked_peer_totals_still_enforce_limits_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let now = date(14);
    let later = now + 301_000;
    let local_state = || {
        let state = crate::state::leased_test_state(&dir);
        state.identify_budget_computer_at(Some(OWN.parse().unwrap()), now);
        state.0.desired.write().unwrap().config.spend_limits = serde_json::from_value(json!({
            "time_zone": "UTC", "overall": {"month_usd": 4}, "at_limit":"refuse"
        }))
        .unwrap();
        state.replace_vault_answers(BTreeMap::from([(
            KEY.into(),
            answer("10", "request", "tavily", date(12)),
        )]));
        state
    };
    let local = local_state();
    seed_call(&local, KEY, date(12), 6, 6 * NANOS);
    let (_, peer) = computers_sharing_an_allowance(now);
    let mut record: Value =
        serde_json::from_slice(&peer.fleet_totals_record_with_allowances(now)).unwrap();
    assert_eq!(
        record.as_object_mut().unwrap().remove("managed_usage"),
        Some(json!(true))
    );
    assert!(local
        .receive_fleet_totals(
            &PEER.parse().unwrap(),
            &serde_json::to_vec(&record).unwrap(),
            now
        )
        .unwrap());

    let check = |state: &SharedState| {
        state.reconcile_budget_at(later, zone("UTC"));
        let left = read(
            state,
            OP_ALLOWANCE_LEFT,
            json!({"credentials":[KEY]}),
            later,
        );
        assert_eq!(left["keys"][0]["used"], "14");
        assert_eq!(left["keys"][0]["left"], "0");
        assert_eq!(left["keys"][0]["computers_missing"], json!([PEER]));
        let verdict = read(state, OP_VERDICT, cost("still-over"), later);
        assert_eq!(verdict["decision"], "refuse");
        assert_eq!(verdict["limit"]["spent_nanos"], 4 * NANOS);
    };
    check(&local);
    local.save_fleet_totals(later).unwrap();
    drop(local);
    check(&local_state());
}

#[test]
fn allowance_usage_counts_only_for_a_month_that_started_at_the_same_moment() {
    let now = date(14);
    let (_, peer) = computers_sharing_an_allowance(now);
    let record: Value =
        serde_json::from_slice(&peer.fleet_totals_record_with_allowances(now)).unwrap();
    let used_with = |record: &Value| {
        let (local, _) = computers_sharing_an_allowance(now);
        let id = MachineId::parse(PEER).unwrap();
        let bytes = serde_json::to_vec(record).unwrap();
        assert!(local.receive_fleet_totals(&id, &bytes, now).unwrap());
        local.reconcile_budget_at(now, zone("UTC"));
        read(&local, OP_ALLOWANCE_LEFT, json!({"credentials":[KEY]}), now)["keys"][0].clone()
    };
    let mut other_name = record.clone();
    other_name["time_zone"] = json!("Etc/GMT");
    assert_eq!(used_with(&other_name), used_with(&record));
    assert_eq!(used_with(&other_name)["computers_missing"], json!([]));

    let mut other_zone = record.clone();
    other_zone["time_zone"] = json!("America/New_York");
    for start in ["day_start_ms", "month_start_ms"] {
        other_zone[start] = json!(other_zone[start].as_i64().unwrap() + 5 * 3_600_000);
    }
    let mut other_month = record;
    other_month["month_start_ms"] =
        json!(other_month["month_start_ms"].as_i64().unwrap() - 31 * 86_400_000);
    // Nobody said that the second one is still paired. It may have been removed.
    for (record, missing) in [(other_zone, json!([PEER])), (other_month, json!([]))] {
        let (local, _) = computers_sharing_an_allowance(now);
        assert!(local
            .receive_fleet_totals(
                &MachineId::parse(PEER).unwrap(),
                &serde_json::to_vec(&record).unwrap(),
                now,
            )
            .unwrap());
        local.reconcile_budget_at(now, zone("UTC"));
        let left = read(&local, OP_ALLOWANCE_LEFT, json!({"credentials":[KEY]}), now);
        assert_eq!(left["keys"][0]["used"], "6");
        assert_eq!(left["keys"][0]["computers_missing"], missing);
        let status = read(&local, OP_LIMITS_STATUS, json!({}), now);
        assert_eq!(status["overall"]["month"]["priced_nanos"], 0);
    }
}

/// Link the newest call to `request` as `budget_request_id` does at ingest.
fn link_newest_call(state: &SharedState, request: &str, at: i64) {
    state
        .ordered_write(|tx| {
            let owner = state.with_budget_ledger(|ledger, _, _| {
                ledger.holds.by_request(request).unwrap().link_owner()
            });
            let key = tx
                .query_row("SELECT max(event_key) FROM usage_event", [], |row| {
                    row.get(0)
                })
                .unwrap();
            astrocyte_core::budget_holds::store::save_link(tx, key, request, &owner, at).unwrap();
            Ok(((), true))
        })
        .unwrap();
}

#[test]
fn allowance_units_used_by_a_holds_calls_are_no_longer_reserved() {
    // Two of the five free units are left after the hold's call. An unpriced call
    // has already drawn from the allowance, so it frees its reservation too.
    for priced in [true, false] {
        let state = state_with_limit();
        let now = date(12);
        state.replace_vault_answers(BTreeMap::from([(
            KEY.into(),
            answer("5", "request", "tavily", now),
        )]));
        state.reconcile_budget_at(now, zone("UTC"));
        let first = read(&state, OP_VERDICT, cost("run"), now);
        assert_eq!(first["decision"], "allow");
        seed_call(&state, KEY, now, 2, 2 * NANOS);
        if !priced {
            state
                .ordered_write(|tx| {
                    tx.execute(
                        "UPDATE usage_event SET pricing_generation=2
                         WHERE event_key=(SELECT max(event_key) FROM usage_event)",
                        [],
                    )
                    .unwrap();
                    tx.execute(
                        "INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,
                             charge_basis,basis_covered,unpriced_reason,supersedes,origin,recorded_at_ms)
                         SELECT event_key,role,unit,2,'unpriced','metered_api',0,'no_rate',charge_key,
                             'operator_reprice',?1 FROM priced_charge ORDER BY charge_key DESC LIMIT 1",
                        [now],
                    )
                    .unwrap();
                    Ok(((), true))
                })
                .unwrap();
        }
        link_newest_call(&state, "run", now);
        state.reconcile_budget_at(now, zone("UTC"));
        let left = read(&state, OP_ALLOWANCE_LEFT, json!({"credentials":[KEY]}), now);
        assert_eq!(left["keys"][0]["left"], "2");

        let mut next = cost("run-step-2");
        next["hold_id"] = first["hold_id"].clone();
        assert_eq!(read(&state, OP_VERDICT, next, now)["decision"], "allow");
        // The step reserved the last two free units, so another run must pay.
        assert_eq!(
            read(&state, OP_VERDICT, cost("other-run"), now)["decision"],
            "refuse"
        );
    }
}

/// The first step's calls ran before the second step reserved its free units, so
/// they must not use up that reservation.
#[test]
fn allowance_units_reserved_for_a_later_step_survive_an_earlier_step_without_a_price() {
    let state = state_with_limit();
    let now = date(12);
    state.replace_vault_answers(BTreeMap::from([(
        KEY.into(),
        answer("5", "request", "tavily", now),
    )]));
    state.reconcile_budget_at(now, zone("UTC"));
    let mut without_price = cost("run");
    without_price
        .as_object_mut()
        .unwrap()
        .remove("est_cost_nanos");
    let first = read(&state, OP_VERDICT, without_price, now);
    assert_eq!(first["decision"], "allow");
    seed_call(&state, KEY, now + 1, 2, 2 * NANOS);
    link_newest_call(&state, "run", now + 1);
    state.reconcile_budget_at(now + 2, zone("UTC"));
    let left = read(
        &state,
        OP_ALLOWANCE_LEFT,
        json!({"credentials":[KEY]}),
        now + 2,
    );
    assert_eq!(left["keys"][0]["left"], "2");

    let mut next = cost("run-step-2");
    next["hold_id"] = first["hold_id"].clone();
    assert_eq!(read(&state, OP_VERDICT, next, now + 3)["decision"], "allow");
    // The step reserved the last two free units, so another run must pay $2
    // against the $1 limit.
    assert_eq!(
        read(&state, OP_VERDICT, cost("other-run"), now + 4)["decision"],
        "refuse"
    );
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(
        read(&state, OP_VERDICT, cost("after-reload"), now + 5)["decision"],
        "refuse"
    );
    // Only the reservation stood in the way: without it the two units are free.
    assert_eq!(
        read(
            &state,
            OP_BUDGET_RELEASE,
            json!({"hold_id":first["hold_id"]}),
            now + 6
        )["released"],
        true
    );
    assert_eq!(
        read(&state, OP_VERDICT, cost("after-release"), now + 7)["decision"],
        "allow"
    );
}
