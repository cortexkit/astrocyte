use super::*;
use crate::refresher::harness_drain::HarnessSource;
use crate::refresher::thalamus_payer_join::{PayerReads, WaitQueue, WaitingCall};
use crate::refresher::thalamus_payer_source::ThalamusPayerSource;
use crate::test_support::thalamus_payer::{insert_recorded_row, open_store};
use astrocyte_core::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
use astrocyte_core::multiplier::{self, pools, Observation, ResolvedRates};

const GET: &str = include_str!(
    "../../test-vectors/claude-org-identity-v1/get-scoped-claude-org-identity-v1.json"
);
const LIST: &str = include_str!(
    "../../test-vectors/claude-org-identity-v1/list-scoped-claude-org-identity-v1.json"
);
const LOGIN: &str = "oauth:anthropic:example";
const OLD: &str = "11111111-2222-4333-8444-555555555555";
const NEW: &str = "11111111-2222-4333-8444-555555555555:66666666-7777-4888-9999-000000000000";
const START: i64 = 1_711_929_600_000; // 2024-04-01 UTC
const HOUR: i64 = 3_600_000;
const SWITCH: i64 = START + 12 * HOUR;
const END: i64 = START + DAY_MS;

#[test]
fn pinned_claude_org_identity_decodes() {
    let list = decode_listing(serde_json::from_str(LIST).unwrap(), START).unwrap();
    assert_eq!(list.plans.len(), 1);
    assert_eq!(list.plans[0].credential_id, LOGIN);
    assert_eq!(list.plans[0].account_id.as_deref(), Some(NEW));
    assert_eq!(list.plans[0].person_id.as_deref(), Some(OLD));
    assert_eq!(list.plans[0].plan_tier, None);

    // The tracker only lists credentials. This checks the shared client's
    // credential-reply decoder without introducing a secret read into the tracker.
    let get =
        cortexkit_claustrum_client::decode_credential_reply(serde_json::from_str(GET).unwrap())
            .unwrap();
    assert_eq!(get.account_id.as_deref(), Some(NEW));
    assert_eq!(get.org_name.as_deref(), Some("Combined Example Org"));
}

struct ClaudePrice;

impl PlanPriceSource for ClaudePrice {
    fn plan_prices(
        &self,
        request: PlanPricesRequest,
    ) -> Result<PlanPricesResponse, CatalogCallError> {
        let mut response = Prices(vec![("max_20x", 20_000)]).plan_prices(request)?;
        response.prices[0].provider_id = "anthropic".into();
        Ok(response)
    }
}

fn claude_plan(account: &str, at: i64) -> Snapshot {
    let mut listing: Value = serde_json::from_str(LIST).unwrap();
    let row = &mut listing["result"]["credentials"][0];
    row["account_id"] = json!(account);
    row["provider_ids"] = json!(["anthropic"]);
    row["plan_tier"] = json!("max_20x");
    decode_listing(listing, at)
}

fn call(step: &str, at: i64, account: Option<&str>, auth: Option<&str>) -> EventRecordRequest {
    serde_json::from_value(json!({
        "producer":"claude-code", "producer_ref":step, "producer_lineage":"session-a",
        "provider":"anthropic", "model":"claude-example", "account_ref":account,
        "auth_selection":auth, "occurred_at_ms":at, "session":"session-a",
        "charge_basis": if account.is_some() { "subscription_included" } else { "unknown" },
        "measurements":[{"role":"input","unit":"token","kind":"billed",
            "source":"usage.input","quantity_units":10,"quantity_exponent":0}]
    }))
    .unwrap()
}

fn record_call(
    state: &SharedState,
    step: &str,
    at: i64,
    account: &str,
    auth: Option<&str>,
) -> String {
    state
        .ordered_write(|tx| {
            let mut hosted = call(step, at, Some(account), auth);
            hosted.runner = Some("thalamus".into());
            let result = record_event_in_tx(tx, &hosted, at, DeliveryPath::Read)
                .map_err(|error| format!("{error:?}"))?;
            Ok((result.event_id, true))
        })
        .unwrap()
}

fn record_new_call_from_payer(state: &SharedState, stop: &AtomicBool) -> String {
    let home = tempfile::tempdir().unwrap();
    let payer = open_store(home.path());
    payer
        .execute(
            "INSERT INTO payer_session VALUES ('claude-code','session-a','owner',?1)",
            [START],
        )
        .unwrap();
    insert_recorded_row(
        &payer,
        &json!({"attempt_id":"after", "harness":"claude-code", "session":"session-a",
            "request_kind":"main", "step_ref":"after", "recorded_at_ms":SWITCH + 1,
            "provider":"anthropic", "model":"claude-example", "auth_selection":LOGIN,
            "account_ref":NEW, "charge_basis":"subscription_included"}),
    );
    ThalamusPayerSource::from_data_home(home.path().to_path_buf())
        .drain_for_health(state, SWITCH + 1, stop)
        .unwrap();
    let pending = WaitingCall {
        request: call("after", SWITCH, None, None),
        completed_at_ms: Some(SWITCH + 1),
        native_session: Some("session-a".into()),
        pi_location: None,
        requires_payer_usage: false,
    };
    state
        .ordered_write(|tx| {
            let resolved = WaitQueue::default().resolve_in_tx(
                tx,
                "claude-code",
                &[pending],
                SWITCH + 1,
                true,
                PayerReads::LastSuccess(Some(SWITCH + 1)),
            )?;
            assert_eq!(resolved.ready.len(), 1);
            let request = &resolved.ready[0];
            assert_eq!(request.account_ref.as_deref(), Some(NEW));
            assert_eq!(request.auth_selection.as_deref(), Some(LOGIN));
            assert_eq!(
                request.charge_basis,
                astrocyte_core::fact::ChargeBasis::SubscriptionIncluded
            );
            let result = record_event_in_tx(tx, request, SWITCH + 1, DeliveryPath::Read)
                .map_err(|error| format!("{error:?}"))?;
            Ok((result.event_id, true))
        })
        .unwrap()
}

fn record_readings(state: &SharedState, readings: &[(&str, i64, i32)]) {
    state.ordered_write(|tx| {
        for &(account, hours, used) in readings {
            tx.execute(
                "INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider)
                 VALUES ('claude',?1,'primary',?2,?3,10080,'2024-04-07T00:00:00Z','all','anthropic')",
                rusqlite::params![account, (START + hours * HOUR) * 1_000_000, used],
            ).map_err(|error| error.to_string())?;
        }
        Ok(((), true))
    }).unwrap();
}

fn capture_day(state: &SharedState) -> pools::PoolDayCapture {
    state
        .with_conn(|conn| {
            let tx = conn
                .unchecked_transaction()
                .map_err(|error| error.to_string())?;
            pools::capture_pool_day(&tx, "claude", START, END).map_err(|error| format!("{error:?}"))
        })
        .unwrap()
}

fn pool_observations(
    capture: &pools::PoolDayCapture,
    plans: &[pools::PlannedPool<'_>],
) -> Vec<Observation> {
    let prices = ClaudePrice
        .plan_prices(PlanPricesRequest {
            provider_id: None,
            at_ms: Some(END),
        })
        .unwrap();
    pools::compute_pool_observations(
        capture,
        plans,
        &ResolvedRates::default(),
        &pools::PoolModelIdentities::default(),
        &prices,
        END,
    )
    .unwrap()
}

fn assert_one_pool_login(state: &SharedState) {
    record_readings(
        state,
        &[(OLD, 0, 10), (OLD, 10, 30), (NEW, 12, 31), (NEW, 24, 50)],
    );
    let captured = capture_day(state);
    let plans = pools::plan_pools(&captured.readings, &[]);
    assert_eq!(plans.len(), 1);
    let rows = pool_observations(&captured, &plans);
    assert_eq!(rows[0].fee_paid_nanos, 6_666_666_667);
    assert_eq!(rows[0].plan_prices.len(), 1);
    assert_eq!(rows[0].plan_prices[0].account_ref, NEW);
    let selection = captured
        .select_calls(&plans[0], &pools::PoolModelIdentities::default())
        .unwrap();
    assert_eq!(
        selection
            .calls
            .iter()
            .map(|call| call.login.id.as_str())
            .collect::<Vec<_>>(),
        [LOGIN, LOGIN]
    );
    let runs = &plans[0].reading_runs;
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().any(|run| run
        .readings
        .iter()
        .all(|reading| reading.fetched_at_ms() < SWITCH)));
    assert!(runs.iter().any(|run| run
        .readings
        .iter()
        .all(|reading| reading.fetched_at_ms() >= SWITCH)));
}

fn spend(state: &SharedState, group: &str) -> Value {
    ops::dispatch(
        state,
        ops::OP_REPORT,
        json!({
            "grouping":[group], "grain":"day", "timezone":"UTC", "from_ms":START, "to_ms":END
        }),
    )
    .unwrap()
}

fn publish_list_rate(state: &SharedState, value: Value) {
    use astrocyte_core::rate_era::{fetched, publish};
    let history = serde_json::from_value(json!({
        "source":"synthetic", "provider_id":"anthropic", "model_id":"claude-example",
        "fact_prefix":"rate.", "eras":[], "served_by_key":{
            "rate.input":[{"from_ms":0,"until_ms":null,"state":"value","value":value}]
        }
    }))
    .unwrap();
    let rate = fetched(history, "anthropic", "claude-example", None).unwrap();
    state
        .ordered_write(|tx| {
            publish(tx, &rate, START).map_err(|error| format!("{error:?}"))?;
            Ok(((), true))
        })
        .unwrap();
}

pub(super) fn refresh_report_valuation(state: &SharedState) {
    use astrocyte_core::report::{valuation::ValuationMaintenance, SummaryMaintenance};

    let mut summaries = SummaryMaintenance::default();
    for _ in 0..8 {
        if state
            .with_conn(|conn| {
                summaries
                    .read_chunk(conn, crate::test_support::AFTER_EVERY_HOUR_MS)
                    .map_err(|error| format!("{error:?}"))
            })
            .unwrap()
        {
            state
                .ordered_write(|tx| {
                    summaries
                        .publish(tx, crate::test_support::AFTER_EVERY_HOUR_MS)
                        .map_err(|error| format!("{error:?}"))?;
                    Ok(((), true))
                })
                .unwrap();
        }
    }
    state
        .ordered_write(|tx| {
            ValuationMaintenance::prepare(tx).map_err(|error| format!("{error:?}"))?;
            Ok(((), true))
        })
        .unwrap();
    let mut valuations = ValuationMaintenance::default();
    for _ in 0..1_000 {
        let ready = state
            .with_conn(|conn| {
                let tx = conn
                    .unchecked_transaction()
                    .map_err(|error| error.to_string())?;
                valuations
                    .read_chunk(&tx, i64::MAX)
                    .map_err(|error| format!("{error:?}"))
            })
            .unwrap();
        if ready {
            state
                .ordered_write(|tx| {
                    valuations
                        .publish(tx)
                        .map_err(|error| format!("{error:?}"))?;
                    Ok(((), true))
                })
                .unwrap();
        } else if !valuations.has_pending() {
            return;
        }
    }
    panic!("valuation did not drain");
}

#[test]
fn claude_org_replay_covers_calls_in_either_listing_order() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&directory);
    let stop = AtomicBool::new(false);
    let mut stage = stage();
    let before = record_call(&state, "before", START, OLD, None);
    stage.apply(
        &state,
        vec![claude_plan(OLD, START)],
        Some(&ClaudePrice),
        START,
    );
    refresher::run_pricing_pass(&state, START, &stop).unwrap();
    assert_eq!(head(&state, &before), ("covered".into(), None));

    let new_with_payer = record_call(&state, "new-with-payer", SWITCH - 1, NEW, Some(LOGIN));
    let new_without_payer = record_call(&state, "new-without-payer", SWITCH - 1, NEW, None);
    refresher::run_pricing_pass(&state, SWITCH - 1, &stop).unwrap();
    assert_eq!(head(&state, &new_with_payer), ("covered".into(), None));
    assert_eq!(
        head(&state, &new_without_payer),
        ("unpriced".into(), Some("no_subscription_in_force".into()))
    );

    stage.apply(
        &state,
        vec![claude_plan(NEW, SWITCH)],
        Some(&ClaudePrice),
        SWITCH,
    );
    let after = record_new_call_from_payer(&state, &stop);
    let old_after_switch = record_call(&state, "old-after", SWITCH, OLD, None);
    let new_after_switch = record_call(&state, "new-after", SWITCH, NEW, None);
    refresher::run_pricing_pass(&state, SWITCH + 1, &stop).unwrap();
    for event in [
        before,
        new_with_payer,
        new_without_payer,
        after,
        old_after_switch,
        new_after_switch,
    ] {
        assert_eq!(head(&state, &event), ("covered".into(), None), "{event}");
    }
    assert_eq!(history_starts(&state), [START, SWITCH]);
    let latest = state
        .with_conn(|conn| vault_plan::latest(conn, LOGIN).map_err(|error| error.to_string()))
        .unwrap()
        .unwrap();
    assert_eq!(latest.account_id.as_deref(), Some(NEW));
    assert_eq!(latest.plan_key.as_deref(), Some("anthropic/max_20x"));
    assert_eq!(latest.effective_from_ms, SWITCH);
    let ledger: Vec<(String, i64, Option<i64>)> = state.with_conn(|conn| {
        conn.prepare("SELECT credential_ref,effective_from_ms,effective_to_ms FROM credential_subscription ORDER BY effective_from_ms")
            .and_then(|mut stmt| stmt.query_map([], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)))?.collect())
            .map_err(|error| error.to_string())
    }).unwrap();
    assert_eq!(ledger, [(LOGIN.into(), START, None)]);
}

#[test]
fn claude_org_replay_charges_one_multiplier_fee_and_one_report_fee() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&directory);
    let stop = AtomicBool::new(false);
    let mut stage = stage();
    record_call(&state, "before", START, OLD, Some(LOGIN));
    stage.apply(
        &state,
        vec![claude_plan(OLD, START)],
        Some(&ClaudePrice),
        START,
    );
    stage.apply(
        &state,
        vec![claude_plan(NEW, SWITCH)],
        Some(&ClaudePrice),
        SWITCH,
    );
    record_new_call_from_payer(&state, &stop);
    refresher::run_pricing_pass(&state, SWITCH + 1, &stop).unwrap();
    assert_one_pool_login(&state);

    publish_list_rate(
        &state,
        json!({"state":"unpriced","reason":"unknown_charge_basis"}),
    );
    refresh_report_valuation(&state);
    let missing_rates = spend(&state, "auth_selection");
    assert_eq!(
        missing_rates["totals"][0]["deduced_unspread_nanos"],
        6_666_666_667_i64
    );
    publish_list_rate(
        &state,
        json!({
            "state":"priced","units":1000000000,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}
        }),
    );
    refresh_report_valuation(&state);
    let account = spend(&state, "account");
    let credential = spend(&state, "auth_selection");
    let subscription = ops::dispatch(&state, ops::OP_SUBSCRIPTION_REPORT, json!({})).unwrap();
    assert_eq!(subscription["rows"].as_array().unwrap().len(), 1);
    assert_eq!(subscription["rows"][0]["account_ref"], NEW);
    assert_eq!(subscription["rows"][0]["covered_events"], 2);
    assert_eq!(subscription["credential_rows"], json!([]));
    let account_rows = account["rows"].as_array().unwrap();
    assert_eq!(account_rows.len(), 2);
    assert!(account_rows
        .iter()
        .any(|row| row["account"] == OLD && row["events_total"] == 1));
    assert!(account_rows
        .iter()
        .any(|row| row["account"] == NEW && row["events_total"] == 1));
    assert_eq!(credential["rows"].as_array().unwrap().len(), 1);
    assert_eq!(credential["rows"][0]["auth_selection"], LOGIN);
    assert_eq!(credential["rows"][0]["events_total"], 2);
    for report in [account, credential] {
        assert_eq!(report["totals"][0]["deduced"]["nanos"], 6_666_666_667_i64);
        assert_eq!(report["totals"][0]["deduced_unspread_nanos"], 0);
    }
}

fn set_old_hand_plan(state: &SharedState) {
    ops::dispatch(state, ops::OP_SUBSCRIPTION_SET, json!({
        "provider":"anthropic","account_ref":OLD,"plan_name":"manual","recurring_cost_minor":20000,
        "currency":"USD","amount_exponent":2,"period":"month","effective_from":START
    })).unwrap();
}

fn assert_hand_report(state: &SharedState) {
    let assert_subscription = || {
        let report = ops::dispatch(state, ops::OP_SUBSCRIPTION_REPORT, json!({})).unwrap();
        let rows = report["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["account_ref"], OLD);
        assert_eq!(rows[0]["plan_cost_nanos"], 200_000_000_000_i64);
        assert_eq!(rows[0]["covered_events"], 2);
        assert_eq!(rows[0]["covered_measurements"], 2);
        assert_eq!(report["credential_rows"], json!([]));
        assert_eq!(report["coverage"]["events_unpriced"], 0);
    };
    assert_subscription();
    publish_list_rate(
        state,
        json!({
            "state":"priced","units":1000000000,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}
        }),
    );
    refresh_report_valuation(state);
    assert_subscription();
    let report = spend(state, "plan_account");
    assert_eq!(report["totals"][0]["deduced"]["nanos"], 6_666_666_667_i64);
    assert_eq!(report["totals"][0]["deduced_unspread_nanos"], 0);
    assert_eq!(report["rows"].as_array().unwrap().len(), 1);
    assert_eq!(report["rows"][0]["plan_account"], OLD);
    assert_eq!(report["rows"][0]["events_total"], 2);
}

#[test]
fn claude_org_replay_hand_plan_covers_both_accounts_and_charges_one_fee() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&directory);
    let stop = AtomicBool::new(false);
    let mut stage = stage();
    set_old_hand_plan(&state);
    let before = record_call(&state, "before", START, OLD, None);
    stage.apply(
        &state,
        vec![claude_plan(OLD, START)],
        Some(&ClaudePrice),
        START,
    );
    let after = record_new_call_from_payer(&state, &stop);
    refresher::run_pricing_pass(&state, SWITCH + 1, &stop).unwrap();
    assert_eq!(
        head(&state, &after),
        ("unpriced".into(), Some("no_subscription_in_force".into()))
    );
    stage.apply(
        &state,
        vec![claude_plan(NEW, SWITCH)],
        Some(&ClaudePrice),
        SWITCH,
    );
    refresher::run_pricing_pass(&state, SWITCH + 1, &stop).unwrap();
    for event in [before, after] {
        assert_eq!(head(&state, &event), ("covered".into(), None), "{event}");
    }
    state
        .with_conn(|conn| {
            let count = conn
                .query_row("SELECT count(*) FROM credential_subscription", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| error.to_string())?;
            assert_eq!(count, 0);
            Ok(())
        })
        .unwrap();
    let differences = &stage.diagnostics.hand_vault_differences;
    assert_eq!(differences.len(), 1);
    assert_eq!(differences[0].account_id, OLD);
    assert_eq!(differences[0].ledger_plan, "manual");
    assert_eq!(
        differences[0].vault_plan.as_deref(),
        Some("anthropic/max_20x")
    );
    assert_hand_report(&state);
}

#[test]
fn claude_org_replay_repair_backfills_after_person_id_arrives_and_has_no_second_fee() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&directory);
    let stop = AtomicBool::new(false);
    let mut stage = stage();
    set_old_hand_plan(&state);
    let before = record_call(&state, "before", START, OLD, None);
    stage.apply(
        &state,
        vec![claude_plan(OLD, START)],
        Some(&ClaudePrice),
        START,
    );
    let mut legacy_listing = claude_plan(NEW, SWITCH).unwrap();
    legacy_listing.plans[0].person_id = None;
    stage.apply(&state, vec![Ok(legacy_listing)], None, SWITCH);
    let after = record_new_call_from_payer(&state, &stop);
    refresher::run_pricing_pass(&state, SWITCH + 1, &stop).unwrap();
    assert_eq!(
        head(&state, &after),
        ("unpriced".into(), Some("no_subscription_in_force".into()))
    );
    state.ordered_write(|tx| {
        tx.execute(
            "INSERT INTO credential_subscription VALUES (?1,'anthropic','anthropic/max_20x',20000,'USD',2,'month',?2,NULL,'vault',?3)",
            rusqlite::params![LOGIN, START, NEW],
        ).map_err(|error| error.to_string())?;
        tx.execute_batch("ALTER TABLE vault_plan_history DROP COLUMN person_id")
            .map_err(|error| error.to_string())?;
        let repair = astrocyte_core::store::MIGRATIONS.iter().find(|m| m.version == 94).unwrap();
        tx.execute_batch(repair.statements).map_err(|error| error.to_string())?;
        let until: i64 = tx.query_row("SELECT effective_to_ms FROM credential_subscription", [], |row| row.get(0))
            .map_err(|error| error.to_string())?;
        assert_eq!(until, START + 1);
        Ok(((), true))
    }).unwrap();
    refresher::run_pricing_pass(&state, SWITCH + 1, &stop).unwrap();
    assert_eq!(
        head(&state, &after),
        ("unpriced".into(), Some("no_subscription_in_force".into()))
    );
    stage.apply(
        &state,
        vec![claude_plan(NEW, SWITCH + 2)],
        Some(&ClaudePrice),
        SWITCH + 2,
    );
    refresher::run_pricing_pass(&state, SWITCH + 2, &stop).unwrap();
    for event in [before, after] {
        assert_eq!(head(&state, &event), ("covered".into(), None), "{event}");
    }
    assert_hand_report(&state);
}

#[test]
fn claude_org_replay_repointed_credential_does_not_borrow_the_old_hand_plan() {
    const OTHER: &str = "new-person:organization";
    let state = test_state();
    let mut stage = stage();
    set_old_hand_plan(&state);
    stage.apply(
        &state,
        vec![claude_plan(OLD, START)],
        Some(&ClaudePrice),
        START,
    );
    let exact = record_call(&state, "exact-account", START, OLD, None);
    let other = record_call(&state, "other-account", SWITCH, OTHER, Some(LOGIN));
    let mut listing: Value = serde_json::from_str(LIST).unwrap();
    let row = &mut listing["result"]["credentials"][0];
    row["account_id"] = json!(OTHER);
    row["person_id"] = json!("new-person");
    row["provider_ids"] = json!(["anthropic"]);
    row["plan_tier"] = json!("max_20x");
    stage.apply(
        &state,
        vec![decode_listing(listing, SWITCH)],
        Some(&ClaudePrice),
        SWITCH,
    );
    refresher::run_pricing_pass(&state, SWITCH + 1, &AtomicBool::new(false)).unwrap();
    assert_eq!(head(&state, &exact), ("covered".into(), None));
    assert_eq!(head(&state, &other), ("covered".into(), None));
    let report = ops::dispatch(&state, ops::OP_SUBSCRIPTION_REPORT, json!({})).unwrap();
    let rows = report["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows
        .iter()
        .any(|row| row["account_ref"] == OTHER && row["covered_events"] == 1));
}

#[test]
fn claude_org_replay_v93_preserves_served_replies_for_an_unchanged_account() {
    let directory = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&directory);
    record_call(&state, "before", START, OLD, Some(LOGIN));
    state.ordered_write(|tx| {
        let plan = claude_plan(OLD, START)?.plans.remove(0);
        vault_plan::append_in_tx(tx, &plan).map_err(|error| error.to_string())?;
        tx.execute(
            "INSERT INTO account_subscription VALUES (?1,'anthropic','anthropic/max_20x',20000,'USD',2,'month',?2,NULL,'vault')",
            rusqlite::params![OLD, START],
        ).map_err(|error| error.to_string())?;
        Ok(((), true))
    }).unwrap();
    refresher::run_pricing_pass(&state, START, &AtomicBool::new(false)).unwrap();
    record_readings(&state, &[(OLD, 0, 10), (OLD, 24, 10)]);
    let compute = || {
        let day = capture_day(&state);
        let plans = pools::plan_pools(&day.readings, &[]);
        pool_observations(&day, &plans)
    };
    let observations = compute();
    assert_eq!(observations.len(), 1);
    assert_eq!(observations[0].fee_paid_nanos, 6_666_666_667);
    state
        .ordered_write(|tx| {
            multiplier::insert_observation_in_tx(tx, &observations[0])
                .map_err(|error| format!("{error:?}"))?;
            Ok(((), true))
        })
        .unwrap();
    publish_list_rate(
        &state,
        json!({
            "state":"priced","units":1000000000,"exponent":9,"currency":"USD","unit_provenance":{"kind":"stated"}
        }),
    );
    refresh_report_valuation(&state);
    let snapshot = || {
        let report =
            |op, params| ops::dispatch_with_clock(&state, op, params, || END + DAY_MS).unwrap();
        let spend = |group| {
            report(
                ops::OP_REPORT,
                json!({
                    "grouping":[group], "grain":"day", "timezone":"UTC", "from_ms":START, "to_ms":END
                }),
            )
        };
        let replies = [
            report(ops::OP_SUBSCRIPTION_REPORT, json!({})),
            report(ops::OP_LEDGER_COVERAGE, json!({})),
            report(
                ops::OP_MULTIPLIER_REPORT,
                json!({"from_ms":START,"to_ms":END + DAY_MS}),
            ),
            spend("account"),
            spend("auth_selection"),
            spend("plan_account"),
        ];
        assert_eq!(replies[0]["rows"][0]["account_ref"], OLD);
        assert_eq!(replies[0]["rows"][0]["covered_events"], 1);
        assert_eq!(replies[0]["credential_rows"], json!([]));
        assert_eq!(
            replies[3]["totals"][0]["deduced"]["nanos"],
            6_666_666_667_i64
        );
        serde_json::to_vec(&replies).unwrap()
    };
    let before = snapshot();
    state
        .ordered_write(|tx| {
            // The current readers need the empty column from migration 93 to inspect the fixture's
            // legacy ledger. Undo those schema additions before running the real transfer.
            tx.execute_batch(
                "DROP TRIGGER credential_subscription_alias_guard;
                          ALTER TABLE credential_subscription DROP COLUMN account_alias_at_open;
                          DROP INDEX vault_plan_alias;
                          DROP INDEX vault_subscription_one_open;",
            )
            .map_err(|error| error.to_string())?;
            let migration = astrocyte_core::store::MIGRATIONS
                .iter()
                .find(|migration| migration.version == 93)
                .unwrap();
            tx.execute_batch(migration.statements)
                .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    assert_eq!(snapshot(), before);
    assert_eq!(
        serde_json::to_vec(&compute()).unwrap(),
        serde_json::to_vec(&observations).unwrap()
    );
}
