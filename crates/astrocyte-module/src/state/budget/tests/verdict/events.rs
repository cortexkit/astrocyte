use super::*;
use cortexkit_role_budget::{Period, Scope as WireScope, SpendLimit};

mod screen;

fn set_day_limit(state: &SharedState, dollars: u64) {
    limits(state, json!({"overall": {"day_usd": dollars}}));
}

fn seed_eight_dollars(state: &SharedState) {
    let event = ingest(state, "eight-dollars", NOW, "metered_api");
    price_amount(state, &event, 8_000_000_000);
    state.reconcile_budget_at(NOW, zone("UTC"));
}

fn stored_events(state: &SharedState) -> Vec<(i64, store::LimitEvent)> {
    state
        .with_conn(|conn| store::load_events(conn).map_err(|error| error.to_string()))
        .unwrap()
}

fn limits_status(state: &SharedState, now: i64) -> Value {
    dispatch_with_clock(state, "spend.limits.status", json!({}), || now).unwrap()
}

#[test]
fn spend_limits_reads_status_lists_configured_and_spending_scopes() {
    let state = test_state();
    limits(
        &state,
        json!({"overall":{"day_usd":10}, "alfonso_default":{"day_usd":3},
            "alfonso":{"override-only":{"day_usd":2,"month_usd":6}},
            "project":{"configured":{"month_usd":9}},
            "sign_in":{"configured-key":{"day_usd":1}}, "at_limit":"card"}),
    );
    let event = dispatch(&state, OP_EVENT_INGEST, json!({
        "producer":"fixture", "producer_ref":"with-owner", "occurred_at_ms":NOW,
        "charge_basis":"metered_api", "owner":{"agent_id":"inherited","project_id":"observed"},
        "measurements":[{"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}]
    })).unwrap()["event_id"].as_str().unwrap().to_owned();
    state
        .ordered_write(|tx| {
            let event_key = tx
                .query_row(
                    "SELECT event_key FROM usage_event WHERE event_id=?1",
                    [&event],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())?;
            store::save_link(
                tx,
                event_key,
                "earlier-grant",
                &astrocyte_core::budget_holds::HoldOwner {
                    credential_id: Some("vault-key".into()),
                    ..Default::default()
                },
                NOW,
            )
            .map_err(|error| error.to_string())?;
            Ok(((), false))
        })
        .unwrap();
    price_amount(&state, &event, 1_000_000_000);
    ingest(&state, "unmatched", NOW, "metered_api");
    ingest(&state, "not-metered", NOW, "subscription_included");
    state.reconcile_budget_at(NOW, zone("Europe/Madrid"));

    let mut params = request("below-cap", 2);
    params["agent_id"] = json!("inherited");
    hold(&verdict(&state, params, NOW));
    let status = limits_status(&state, NOW + 25);
    assert_eq!(status["time_zone"], "Europe/Madrid");
    assert_eq!(status["at_limit"], "card");
    assert_eq!(
        status["alfonso_default"],
        json!({"day_nanos":3_000_000_000_u64})
    );
    assert_eq!(
        status["alfonso"]["override-only"]["day"]["source"],
        "override"
    );
    assert_eq!(
        status["alfonso"]["override-only"]["month"]["limit_nanos"],
        6_000_000_000_u64
    );
    assert_eq!(status["alfonso"]["inherited"]["day"]["source"], "default");
    assert_eq!(status["alfonso"]["inherited"]["day"]["reached"], true);
    assert_eq!(status["alfonso"]["inherited"]["month"]["source"], "none");
    assert!(status["alfonso"]["inherited"]["month"]
        .get("limit_nanos")
        .is_none());
    assert_eq!(
        status["project"]["configured"]["month"]["limit_nanos"],
        9_000_000_000_u64
    );
    assert_eq!(
        status["project"]["observed"]["month"]["priced_nanos"],
        1_000_000_000
    );
    assert_eq!(
        status["sign_in"]["configured-key"]["day"]["limit_nanos"],
        1_000_000_000
    );
    assert_eq!(
        status["sign_in"]["vault-key"]["day"]["priced_nanos"],
        1_000_000_000
    );
    assert_eq!(
        status["overall"]["day"],
        json!({
            "priced_nanos":1_000_000_000, "held_nanos":2_000_000_000_u64, "estimated_nanos":0,
            "limit_nanos":10_000_000_000_u64, "resets_at_ms":1_767_394_800_000_i64, "reached":false,
            "by_computer":{}
        })
    );
    assert_eq!(status["unresolved_unmatched_metered_calls"], 1);
    assert_eq!(status["mirror_lag_ms"], 25);
    assert!(state.flush_budget_mirror().unwrap());
    let expired = limits_status(&state, NOW + 31 * 60_000);
    assert_eq!(expired["overall"]["day"]["held_nanos"], 0);
    assert_eq!(expired["mirror_lag_ms"], 0);
    assert!(
        expired["status_revision"].as_u64().unwrap() > status["status_revision"].as_u64().unwrap()
    );
}

#[test]
fn spend_limits_reads_events_pages_only_committed_latches() {
    let state = test_state();
    seed_eight_dollars(&state);
    limits(&state, json!({"overall":{"day_usd":10,"month_usd":10}}));
    let mut params = request("day-refusal", 3);
    params["agent_id"] = json!("alfa");
    params["project_id"] = json!("project");
    let day = verdict(&state, params, NOW);
    assert_eq!(day["limit"]["spent_nanos"], 8_000_000_000_u64);
    assert_eq!(
        limits_status(&state, NOW)["overall"]["day"]["reached"],
        true
    );
    let page = |params| dispatch(&state, "spend.limits.events", params).unwrap();
    assert_eq!(page(json!({})), json!({"rows":[], "through":"c0"}));

    limits(&state, json!({"overall":{"day_usd":12,"month_usd":10}}));
    assert_eq!(
        limits_status(&state, NOW)["overall"]["day"]["reached"],
        false
    );
    let month = verdict(&state, request("month-refusal", 3), NOW);
    assert_eq!(month["limit"]["period"], "month");
    assert!(state.flush_budget_mirror().unwrap());
    assert_eq!(
        page(json!({"limit":1})),
        json!({"rows":[{
        "cursor":"c1", "at_ms":NOW, "limit":day["limit"], "decision":"refuse", "request_id":"day-refusal",
        "spender_module":"unknown", "agent_id":"alfa", "project_id":"project"
    }], "through":"c2"})
    );
    assert_eq!(
        page(json!({"after":"c1"})),
        json!({"rows":[{
        "cursor":"c2", "at_ms":NOW, "limit":month["limit"], "decision":"refuse", "request_id":"month-refusal",
        "spender_module":"unknown"
    }], "through":"c2"})
    );
}

#[tokio::test(start_paused = true)]
async fn spend_limits_reads_watch_coalesces_to_a_trailing_latest_revision_and_committed_cursor() {
    use crate::step_feed::NoticeSink;
    use subc_client_rs::HandlerOutcome;
    use tokio::sync::{mpsc, watch};

    struct Sink(mpsc::UnboundedSender<Value>);
    #[subc_client_rs::async_trait]
    impl NoticeSink for Sink {
        async fn emit(&self, notice: Vec<u8>) -> Result<(), String> {
            self.0
                .send(serde_json::from_slice(&notice).unwrap())
                .map_err(|error| error.to_string())
        }

        async fn ended(&self) {
            std::future::pending().await
        }
    }

    async fn frame(receiver: &mut mpsc::UnboundedReceiver<Value>) -> Value {
        tokio::time::timeout(HANG_GUARD, receiver.recv())
            .await
            .unwrap()
            .unwrap()
    }

    let state = test_state();
    seed_eight_dollars(&state);
    set_day_limit(&state, 10);
    let (stopping, stop) = watch::channel(false);
    let (output, mut notices) = mpsc::unbounded_channel();
    let serving = tokio::spawn({
        let state = state.clone();
        async move { crate::spend_limits_feed::subscribe(&state, json!({}), &Sink(output), stop).await }
    });
    let initial = frame(&mut notices).await;
    let initial_revision = initial["status_revision"].as_u64().unwrap();
    assert_eq!(initial["events_cursor"], "c0");

    hold(&verdict(&state, request("fits", 1), NOW));
    state.sample_budget_watch(NOW);
    let grant = frame(&mut notices).await;
    let grant_revision = grant["status_revision"].as_u64().unwrap();
    assert!(grant_revision > initial_revision);
    assert_eq!(grant["events_cursor"], "c0");

    assert_eq!(
        verdict(&state, request("crossed", 2), NOW)["decision"],
        "refuse"
    );
    state.sample_budget_watch(NOW);
    let staged = limits_status(&state, NOW);
    assert_eq!(staged["overall"]["day"]["reached"], true);
    assert_eq!(state.budget_events_cursor(), 0);
    assert!(state.flush_budget_mirror().unwrap());
    state.sample_budget_watch(NOW);
    let committed = limits_status(&state, NOW)["status_revision"]
        .as_u64()
        .unwrap();
    assert!(committed > staged["status_revision"].as_u64().unwrap());

    for cap in [12, 14] {
        set_day_limit(&state, cap);
        state.sample_budget_watch(NOW);
    }
    let newest = limits_status(&state, NOW);
    assert_eq!(newest["overall"]["day"]["limit_nanos"], 14_000_000_000_u64);
    assert!(newest["status_revision"].as_u64().unwrap() > committed);
    tokio::time::advance(Duration::from_secs(4)).await;
    assert_eq!(notices.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    assert_eq!(
        frame(&mut notices).await,
        json!({
            "status_revision": newest["status_revision"], "events_cursor": "c1"
        })
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(notices.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    stopping.send(true).unwrap();
    assert!(matches!(
        tokio::time::timeout(HANG_GUARD, serving)
            .await
            .unwrap()
            .unwrap(),
        HandlerOutcome::Streamed
    ));
}

fn day_limit_reached(state: &SharedState) -> bool {
    let desired = state.0.desired.read().unwrap();
    let cap = desired
        .config
        .spend_limits
        .overall
        .day
        .as_ref()
        .unwrap()
        .nanos();
    state.with_budget_ledger(|ledger, totals, _| {
        let totals = totals.unwrap();
        let priced = totals.scopes[&Scope::Overall].day_nanos;
        let reserved = totals
            .reservations
            .get(&Scope::Overall)
            .copied()
            .unwrap_or_default()
            .day;
        let counted = priced + reserved.held_nanos + reserved.estimated_nanos;
        let limit = SpendLimit::new(
            WireScope::Overall,
            Period::Day,
            u64::try_from(cap).unwrap(),
            u64::try_from(counted).unwrap(),
            u64::try_from(totals.periods.day.resets_at_ms).unwrap(),
        );
        ledger.limit_reached(&limit, totals.periods)
    })
}

#[test]
fn budget_limit_events_latch_a_refusal_below_the_cap_by_value_even_after_restart() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    seed_eight_dollars(&state);
    set_day_limit(&state, 10);
    assert!(!day_limit_reached(&state));

    let first = verdict(&state, request("first-refusal", 3), NOW);
    assert_eq!(first["decision"], "refuse");
    assert_eq!(first["limit"]["spent_nanos"], 8_000_000_000_u64);
    assert!(day_limit_reached(&state));
    assert_eq!(
        state.with_budget_ledger(|ledger, _, _| ledger.events().len()),
        1
    );
    assert_eq!(state.budget_events_cursor(), 0);
    assert!(stored_events(&state).is_empty());

    assert_eq!(
        verdict(&state, request("second-refusal", 3), NOW + 1),
        first
    );
    assert!(state.flush_budget_mirror().unwrap());
    let rows = stored_events(&state);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.request_id, "first-refusal");
    assert_eq!(rows[0].1.at_ms, NOW);
    assert_eq!(rows[0].1.decision, "refuse");
    assert!(rows[0].1.card_id.is_none());
    assert_eq!(rows[0].1.spent_nanos, 8_000_000_000);
    assert_eq!(
        Some(rows[0].1.resets_at_ms),
        first["limit"]["resets_at_ms"].as_i64()
    );
    assert_eq!(state.budget_events_cursor(), rows[0].0);

    set_day_limit(&state, 12);
    assert!(!day_limit_reached(&state));
    drop(state);
    let state = leased_test_state(&directory);
    set_day_limit(&state, 12);
    state.reconcile_budget_at(NOW + 2, zone("UTC"));
    assert!(!day_limit_reached(&state));
    set_day_limit(&state, 10);
    assert!(day_limit_reached(&state));
    assert_eq!(verdict(&state, request("third-refusal", 3), NOW + 2), first);
    assert!(!state.flush_budget_mirror().unwrap());
    assert_eq!(stored_events(&state), rows);
    assert_eq!(state.budget_events_cursor(), rows[0].0);
}

#[test]
fn budget_limit_events_an_exact_cap_grant_reaches_the_limit_without_an_event() {
    let state = test_state();
    seed_eight_dollars(&state);
    set_day_limit(&state, 10);
    assert!(!day_limit_reached(&state));

    hold(&verdict(&state, request("exact-fit", 2), NOW));
    state.reconcile_budget_at(NOW + 1, zone("UTC"));
    assert!(day_limit_reached(&state));
    assert!(state.flush_budget_mirror().unwrap());
    assert!(stored_events(&state).is_empty());
    assert_eq!(state.budget_events_cursor(), 0);
}

#[test]
fn budget_limit_events_retry_replaces_an_unflushed_event_lost_in_a_crash() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    seed_eight_dollars(&state);
    set_day_limit(&state, 10);

    let params = request("run", 3);
    let first = verdict(&state, params.clone(), NOW);
    assert_eq!(first["decision"], "refuse");
    assert_eq!(
        state.with_budget_ledger(|ledger, _, _| ledger.events().len()),
        1
    );
    drop(state); // The verdict was returned, but its event was not flushed.

    let state = leased_test_state(&directory);
    set_day_limit(&state, 10);
    state.reconcile_budget_at(NOW + 1, zone("UTC"));
    assert!(state.with_budget_ledger(|ledger, _, _| ledger.events().is_empty()));
    assert!(!day_limit_reached(&state));
    assert_eq!(state.budget_events_cursor(), 0);
    assert_eq!(verdict(&state, params, NOW + 1), first);
    assert!(day_limit_reached(&state));
    assert!(state.flush_budget_mirror().unwrap());
    let rows = stored_events(&state);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.at_ms, NOW + 1);
    assert_eq!(rows[0].1.request_id, "run");
    assert_eq!(state.budget_events_cursor(), rows[0].0);
}

#[test]
fn budget_limit_events_prune_only_rows_older_than_ninety_days() {
    let state = test_state();
    set_day_limit(&state, 1);
    let day_start = BudgetPeriods::at(NOW, zone("UTC").zone())
        .unwrap()
        .day
        .start_ms;
    for (id, when) in [("old", day_start - 1), ("on-the-boundary", day_start)] {
        state.reconcile_budget_at(when, zone("UTC"));
        assert_eq!(verdict(&state, request(id, 2), when)["decision"], "refuse");
    }
    assert!(state.flush_budget_mirror().unwrap());
    let before = stored_events(&state);
    assert_eq!(before.len(), 2);
    let last_cursor = before[1].0;

    const NINETY_DAYS: i64 = 90 * 86_400_000;
    state.reconcile_budget_inner(day_start + NINETY_DAYS, Some(zone("UTC")), PRUNE);
    assert_eq!(
        state.with_budget_ledger(|ledger, _, _| ledger.events().len()),
        1
    );
    assert!(state.flush_budget_mirror().unwrap());
    assert_eq!(stored_events(&state), before[1..]);
    let page = dispatch(
        &state,
        "spend.limits.events",
        json!({"after":"c0","limit":1}),
    )
    .unwrap();
    assert_eq!(page["rows"].as_array().unwrap().len(), 1);
    assert_eq!(page["rows"][0]["request_id"], "on-the-boundary");
    assert_eq!(page["rows"][0]["cursor"], page["through"]);

    state.reconcile_budget_inner(day_start + NINETY_DAYS + 1, Some(zone("UTC")), PRUNE);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert!(stored_events(&state).is_empty());
    assert!(state.with_budget_ledger(|ledger, _, _| ledger.events().is_empty()));
    assert_eq!(state.budget_events_cursor(), last_cursor);

    let newest = dispatch(&state, "spend.limits.events", json!({"newest":true})).unwrap();
    assert_eq!(newest, json!({"rows":[], "through":page["through"]}));
    let now = day_start + NINETY_DAYS + 1;
    assert_eq!(
        verdict(&state, request("after-prune", 2), now)["decision"],
        "refuse"
    );
    assert!(state.flush_budget_mirror().unwrap());
    let resumed = dispatch(
        &state,
        "spend.limits.events",
        json!({"after":newest["through"]}),
    )
    .unwrap();
    assert_eq!(resumed["rows"].as_array().unwrap().len(), 1);
    assert_eq!(resumed["rows"][0]["request_id"], "after-prune");
    assert_eq!(resumed["rows"][0]["cursor"], resumed["through"]);
}
