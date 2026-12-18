//! Two ChatGPT seats in one Business workspace, replayed with and without the
//! `person_id` the vault states on ChatGPT sign-ins.
//!
//! A ChatGPT row's `account_id` names the shared workspace, so both seats list
//! the same account and differ only in `person_id`. A person ID that does not
//! extend into its account ID (the Claude `<person>:<organization>` shape) must
//! not become an alias: every reply, the multiplier's pool rows and the store's
//! invalidation counters must match the replay where no `person_id` was ever sent.
use super::*;
use astrocyte_core::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
use astrocyte_core::multiplier::{self, pools, ResolvedRates};

const WORKSPACE: &str = "workspace-0001";
const SEATS: [&str; 2] = ["chatgpt:openai:seat-a", "chatgpt:openai:seat-b"];
const START: i64 = 1_711_929_600_000; // 2024-04-01 UTC
const HOUR: i64 = 3_600_000;
const END: i64 = START + DAY_MS;
const CLOCK: i64 = END + DAY_MS;

/// One vault listing: each seat's `person_id`, absent when `None`.
type Persons<'a> = [Option<&'a str>; 2];

fn listing(persons: Persons<'_>, now: i64) -> Snapshot {
    let credentials: Vec<Value> = SEATS
        .iter()
        .zip(persons)
        .map(|(id, person)| {
            let mut row = json!({
                "id":id, "categories":["llm-provider","openai-native"], "type":"oauth",
                "auth_method":"chatgpt", "serves":[], "provider_ids":["openai"], "state":"active",
                "record_version":1, "operations":["list"], "account_id":WORKSPACE,
                "plan_tier":"team", "plan_tier_source":"detected", "plan_tier_observed_at_ms":START
            });
            // "Not known yet" is an absent member, never null or empty.
            if let Some(person) = person {
                row["person_id"] = json!(person);
            }
            row
        })
        .collect();
    decode_listing(
        json!({"result":{
            "credentials":credentials, "grants":1, "view":"opaque",
            "grant_tuples":[{"selector_kind":"category","selector":"llm-provider","operation":"list"}]
        }}),
        now,
    )
}

fn record_call(state: &SharedState, step: &str, at: i64, seat: &str) -> String {
    let request: EventRecordRequest = serde_json::from_value(json!({
        "producer":"broca", "producer_ref":step, "producer_lineage":"lineage",
        "provider":"openai", "model":"gpt-example", "account_ref":WORKSPACE,
        "auth_selection":seat, "occurred_at_ms":at, "charge_basis":"subscription_included",
        "measurements":[{"role":"input","unit":"token","kind":"billed",
            "source":"usage.input","quantity_units":10,"quantity_exponent":0}]
    }))
    .unwrap();
    state
        .ordered_write(|tx| {
            let result = record_event_in_tx(tx, &request, at, DeliveryPath::Read)
                .map_err(|error| format!("{error:?}"))?;
            Ok((result.event_id, true))
        })
        .unwrap()
}

fn publish_list_rate(state: &SharedState) {
    use astrocyte_core::rate_era::{fetched, publish};
    let history = serde_json::from_value(json!({
        "source":"synthetic", "provider_id":"openai", "model_id":"gpt-example",
        "fact_prefix":"rate.", "eras":[], "served_by_key":{
            "rate.input":[{"from_ms":0,"until_ms":null,"state":"value","value":{
                "state":"priced","units":1000000000,"exponent":9,"currency":"USD",
                "unit_provenance":{"kind":"stated"}
            }}]
        }
    }))
    .unwrap();
    let rate = fetched(history, "openai", "gpt-example", None).unwrap();
    state
        .ordered_write(|tx| {
            publish(tx, &rate, START).map_err(|error| format!("{error:?}"))?;
            Ok(((), true))
        })
        .unwrap();
}

fn record_readings(state: &SharedState) {
    state.ordered_write(|tx| {
        for (hours, used) in [(0, 10), (10, 30), (24, 50)] {
            tx.execute(
                "INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider)
                 VALUES ('codex',?1,'primary',?2,?3,10080,'2024-04-07T00:00:00Z','all','openai')",
                rusqlite::params![WORKSPACE, (START + hours * HOUR) * 1_000_000, used],
            ).map_err(|error| error.to_string())?;
        }
        Ok(((), true))
    }).unwrap();
}

/// Pool rows for the day, stored so the multiplier report can serve them.
fn multiplier_rows(state: &SharedState) -> Value {
    let capture = state
        .with_conn(|conn| {
            let tx = conn
                .unchecked_transaction()
                .map_err(|error| error.to_string())?;
            pools::capture_pool_day(&tx, "codex", START, END).map_err(|error| format!("{error:?}"))
        })
        .unwrap();
    let plans = pools::plan_pools(&capture.readings, &[]);
    let identities = pools::PoolModelIdentities::default();
    let logins: Vec<Vec<String>> = plans
        .iter()
        .map(|plan| {
            capture
                .select_calls(plan, &identities)
                .unwrap()
                .calls
                .iter()
                .map(|call| call.login.id.clone())
                .collect()
        })
        .collect();
    let prices = Prices(vec![("team", 3000)])
        .plan_prices(PlanPricesRequest {
            provider_id: None,
            at_ms: Some(END),
        })
        .unwrap();
    let observations = pools::compute_pool_observations(
        &capture,
        &plans,
        &ResolvedRates::default(),
        &identities,
        &prices,
        END,
    )
    .unwrap();
    state
        .ordered_write(|tx| {
            for observation in &observations {
                multiplier::insert_observation_in_tx(tx, observation)
                    .map_err(|error| format!("{error:?}"))?;
            }
            Ok(((), true))
        })
        .unwrap();
    json!({"logins":logins, "observations":observations})
}

struct Replay {
    /// Everything compared between replays: replies, pool rows and the
    /// counters a coverage invalidation bumps.
    seen: Value,
    /// The recorded history, which keeps each stated `person_id`.
    persons: Vec<(String, Option<String>)>,
}

/// Replays one workspace day: a hand plan on the workspace account, calls on
/// both seats over the day, then each listing in turn an hour apart.
fn replay(listings: &[Persons<'_>]) -> Replay {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&directory);
    let stop = AtomicBool::new(false);
    let mut stage = stage();
    ops::dispatch(&state, ops::OP_SUBSCRIPTION_SET, json!({
        "provider":"openai","account_ref":WORKSPACE,"plan_name":"business seats","recurring_cost_minor":6000,
        "currency":"USD","amount_exponent":2,"period":"month","effective_from":START
    })).unwrap();
    let calls = [
        record_call(&state, "a-early", START + HOUR, SEATS[0]),
        record_call(&state, "b-early", START + 3 * HOUR, SEATS[1]),
        record_call(&state, "a-late", START + 15 * HOUR, SEATS[0]),
        record_call(&state, "b-late", START + 20 * HOUR, SEATS[1]),
    ];
    publish_list_rate(&state);
    refresher::run_pricing_pass(&state, END, &stop).unwrap();
    // Build the valuation hours first, so a later invalidation would show as
    // a bumped revision.
    super::claude_org_replay::refresh_report_valuation(&state);
    for (step, persons) in (1_i64..).zip(listings) {
        let now = END + step * HOUR;
        stage.apply(
            &state,
            vec![listing(*persons, now)],
            Some(&Prices(vec![("team", 3000)])),
            now,
        );
        refresher::run_pricing_pass(&state, now, &stop).unwrap();
        super::claude_org_replay::refresh_report_valuation(&state);
    }
    record_readings(&state);
    let pools = multiplier_rows(&state);
    Replay {
        seen: seen(&state, &calls, pools),
        persons: state
            .with_conn(|conn| {
                conn.prepare(
                    "SELECT credential_id,person_id FROM vault_plan_history ORDER BY history_id",
                )
                .and_then(|mut stmt| {
                    stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
                        .collect()
                })
                .map_err(|error| error.to_string())
            })
            .unwrap(),
    }
}

fn seen(state: &SharedState, calls: &[String], pools: Value) -> Value {
    let report = |op, params| ops::dispatch_with_clock(state, op, params, || CLOCK).unwrap();
    let spend = |group| {
        report(
            ops::OP_REPORT,
            json!({"grouping":[group], "grain":"day", "timezone":"UTC", "from_ms":START, "to_ms":END}),
        )
    };
    let counters = state
        .with_conn(|conn| {
            let generations: (i64, i64) = conn
                .query_row(
                    "SELECT (SELECT plan_generation FROM pricing_selection_state WHERE id=1),
                            (SELECT plan_generation FROM valuation_state WHERE id=1)",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|error| error.to_string())?;
            let hours: Vec<(i64, i64, String)> = conn
                .prepare("SELECT hour_number,revision,state FROM valuation_hour WHERE kind=0 ORDER BY hour_number")
                .and_then(|mut stmt| {
                    stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                        .collect()
                })
                .map_err(|error| error.to_string())?;
            let credential_plans: i64 = conn
                .query_row("SELECT count(*) FROM credential_subscription", [], |row| row.get(0))
                .map_err(|error| error.to_string())?;
            Ok(json!({"generations":generations, "hours":hours, "credential_plans":credential_plans}))
        })
        .unwrap();
    json!({
        "heads": calls.iter().map(|call| head(state, call)).collect::<Vec<_>>(),
        "subscription": report(ops::OP_SUBSCRIPTION_REPORT, json!({})),
        "coverage": report(ops::OP_LEDGER_COVERAGE, json!({})),
        "multiplier_report": report(ops::OP_MULTIPLIER_REPORT, json!({"from_ms":START,"to_ms":CLOCK})),
        "spend_account": spend("account"),
        "spend_credential": spend("auth_selection"),
        "spend_plan_account": spend("plan_account"),
        "pools": pools,
        "counters": counters,
    })
}

fn persons(rows: &[(&str, Option<&str>)]) -> Vec<(String, Option<String>)> {
    rows.iter()
        .map(|(credential, person)| ((*credential).into(), person.map(str::to_owned)))
        .collect()
}

/// The replay with no `person_id` covers every call with the one workspace
/// plan, charges one fee and keeps both seats in one multiplier pool login.
fn assert_one_workspace_plan(seen: &Value) {
    for head in seen["heads"].as_array().unwrap() {
        assert_eq!(head, &json!(["covered", null]));
    }
    let rows = seen["subscription"]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["account_ref"], WORKSPACE);
    assert_eq!(rows[0]["covered_events"], 4);
    assert_eq!(seen["subscription"]["credential_rows"], json!([]));
    assert_eq!(seen["counters"]["credential_plans"], 0);
    let plan_rows = seen["spend_plan_account"]["rows"].as_array().unwrap();
    assert_eq!(plan_rows.len(), 1, "{plan_rows:?}");
    assert_eq!(plan_rows[0]["plan_account"], WORKSPACE);
    assert_eq!(plan_rows[0]["events_total"], 4);
    let observations = seen["pools"]["observations"].as_array().unwrap();
    assert_eq!(observations.len(), 1, "{observations:?}");
    // Both seats' calls count as one login: the shared workspace account,
    // since it has more than one credential.
    let logins = seen["pools"]["logins"][0].as_array().unwrap();
    assert_eq!(logins, &vec![json!(WORKSPACE); 4]);
}

#[test]
fn chatgpt_workspace_seats_with_person_ids_replay_like_seats_without_them() {
    let without = replay(&[[None, None]]);
    assert_one_workspace_plan(&without.seen);
    let with = replay(&[[Some("user-a"), Some("user-b")]]);
    assert_eq!(
        with.persons,
        persons(&[(SEATS[0], Some("user-a")), (SEATS[1], Some("user-b"))])
    );
    assert_eq!(with.seen, without.seen);

    // Person IDs usually arrive with a row's next token refresh, after the
    // seat was first listed without one.
    let without = replay(&[[None, None], [None, None]]);
    let later = replay(&[[None, None], [Some("user-a"), Some("user-b")]]);
    assert_eq!(
        later.persons,
        persons(&[
            (SEATS[0], None),
            (SEATS[1], None),
            (SEATS[0], Some("user-a")),
            (SEATS[1], Some("user-b")),
        ])
    );
    assert_eq!(later.seen, without.seen);
}

#[test]
fn chatgpt_seat_relogin_to_another_person_changes_no_coverage_or_fee() {
    let without = replay(&[[None, None], [None, None]]);
    assert_one_workspace_plan(&without.seen);
    let relogin = replay(&[
        [Some("user-a"), Some("user-b")],
        [Some("user-c"), Some("user-b")],
    ]);
    assert_eq!(
        relogin.persons,
        persons(&[
            (SEATS[0], Some("user-a")),
            (SEATS[1], Some("user-b")),
            (SEATS[0], Some("user-c")),
        ])
    );
    assert_eq!(relogin.seen, without.seen);
}

#[test]
fn chatgpt_person_id_absent_after_present_changes_nothing() {
    // A row served from another computer's vault carries no person ID yet.
    let without = replay(&[[None, None], [None, None]]);
    let absent = replay(&[[Some("user-a"), Some("user-b")], [None, None]]);
    assert_eq!(
        absent.persons,
        persons(&[(SEATS[0], Some("user-a")), (SEATS[1], Some("user-b"))])
    );
    assert_eq!(absent.seen, without.seen);
}
