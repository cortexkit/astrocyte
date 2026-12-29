use std::collections::{BTreeMap, BTreeSet};

use fusiform_protocol::HistorySegment;

use crate::multiplier::fleet::{
    read_multiplier_hours, MultiplierHoursReply, MultiplierSlice, SliceState, SliceUsage,
};
use crate::multiplier::pools::calls::map_remote_slices;
use crate::rate_era::{self, FetchedModel};

use super::*;

fn publish(conn: &Connection, model: &str, values: &[(i64, Option<i64>, i64)]) {
    let segments: Vec<HistorySegment> = values
        .iter()
        .map(|(from, until, units)| {
            serde_json::from_value(json!({
                "from_ms": from, "until_ms": until, "state": "value", "value": {
                    "state": "priced", "currency": "USD", "exponent": 9,
                    "units": units, "unit_provenance": { "kind": "stated" }
                }
            }))
            .unwrap()
        })
        .collect();
    let segments = if segments.is_empty() {
        BTreeMap::new()
    } else {
        BTreeMap::from([("rate.input".into(), segments)])
    };
    rate_era::publish(
        conn,
        &FetchedModel {
            provider: CATALOG_PROVIDER.into(),
            model: model.into(),
            reference: None,
            segments,
        },
        1,
    )
    .unwrap();
}

fn current_rates(conn: &Connection, models: &[&str]) -> ResolvedRates {
    let models = models
        .iter()
        .map(|model| (CATALOG_PROVIDER.into(), (*model).into()))
        .collect();
    rate_era::resolved_rates(conn, &models, SNAPSHOT).unwrap()
}

fn capture_interval(conn: &Connection, start: i64, end: i64) -> PoolDayCapture {
    let tx = conn.unchecked_transaction().unwrap();
    let capture = capture_pool_day(&tx, PROVIDER, start, end).unwrap();
    tx.commit().unwrap();
    capture
}

/// Adds a member that this version doesn't know to every object of a reply
/// except `by_producer`, whose keys are producers.
fn add_newer_members(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Array(items) => items.iter_mut().for_each(add_newer_members),
        serde_json::Value::Object(members) => {
            for (name, member) in members.iter_mut() {
                if name == "by_producer" {
                    let producers = member.as_object_mut().unwrap();
                    producers.values_mut().for_each(add_newer_members);
                } else {
                    add_newer_members(member);
                }
            }
            members.insert("added_later".into(), true.into());
        }
        _ => {}
    }
}

fn reply(conn: &Connection, day: &PoolDayCapture, caught_up_at_ms: i64) -> MultiplierHoursReply {
    let request = day.readings.multiplier_hours_request(SNAPSHOT);
    let tx = conn.unchecked_transaction().unwrap();
    let reply = read_multiplier_hours(&tx, &request, caught_up_at_ms).unwrap();
    tx.commit().unwrap();
    reply.validate_for(&request).unwrap();
    let mut wire = serde_json::to_value(&reply).unwrap();
    assert_eq!(
        serde_json::from_value::<MultiplierHoursReply>(wire.clone()).unwrap(),
        reply
    );
    add_newer_members(&mut wire);
    assert_eq!(
        serde_json::from_value::<MultiplierHoursReply>(wire).unwrap(),
        reply,
        "a newer Tracker's reply must stay readable"
    );
    reply
}

fn compute(
    day: &PoolDayCapture,
    rates: &ResolvedRates,
    served: &PlanPricesResponse,
    identities: &PoolModelIdentities,
    replies: &[MultiplierHoursReply],
) -> Vec<Observation> {
    let pools = plan_pools(&day.readings, &served.quota_pools);
    compute_fleet_pool_observations(day, &pools, rates, identities, served, SNAPSHOT, replies)
        .unwrap()
}

#[test]
fn fleet_multiplier_merges_exact_figures_against_one_quota_movement() {
    let local = fixture();
    let remote = fixture();
    counter(&local, ACCOUNT, "secondary", ALL, 1);
    for (conn, id) in [(&local, "local"), (&remote, "away")] {
        publish(conn, "other", &[(0, None, 25)]);
        event(conn, id, "other", Some(ACCOUNT), START + 1);
    }
    publish(&remote, "tiny", &[(0, None, 20)]);
    event(&remote, "away-tiny", "tiny", Some(ACCOUNT), START + 1);
    // Two 575,000 numerators on the first line round to 1 nano. The second
    // line's 460,000 rounds to 0; the sum before rounding gives 2 nanos.
    let day = capture_day(&local);
    let served = prices(Vec::new());
    let identity = PoolModelIdentities::default();
    let rates = current_rates(&local, &["other"]);
    let alone = compute(&day, &rates, &served, &identity, &[]);
    let plan = plan_pools(&day.readings, &served.quota_pools);
    assert_eq!(
        alone,
        compute_pool_observations(&day, &plan, &rates, &identity, &served, SNAPSHOT).unwrap()
    );
    assert_eq!(alone[0].tokens.input, MATERIAL);
    let away = reply(&remote, &day, END);
    assert_eq!(away.slices[0].account.as_deref(), Some(ACCOUNT.1));
    assert!(away.slices[0].payer.is_none());
    assert_eq!(away.slices[0].alias_login.as_deref(), Some("oauth:login"));
    assert_eq!(away.slices[0].provider, CATALOG_PROVIDER);
    assert_eq!(
        serde_json::to_value(&away).unwrap()["slices"][0]["usage"]["by_producer"]
            ["fixture-producer"]["numerator"],
        "575000"
    );
    let merged = compute(&day, &rates, &served, &identity, &[away]);
    assert_eq!(json!(merged[0].delta_percent), json!(12.0));
    assert_eq!(merged[0].subscription_nanos, 840_000_000);
    assert_eq!(merged[0].api_nanos, 2);
    assert_eq!(merged[0].fee_api_nanos, Some(2));
    assert_eq!(merged[0].tokens.input, 3 * MATERIAL);
    assert_eq!(merged[0].api_nanos_by_model[0].events, 2);
    assert_eq!(merged[0].api_nanos_by_model[0].api_nanos, 1);
    assert_eq!(merged[0].api_nanos_by_model[1].api_nanos, 0);
    assert_eq!(json!(merged[0].multiplier), json!(2.0 / 840_000_000.0));
}

/// The other computer's calls count for the person whose sign-in paid them,
/// also when its own vault never stated a person.
#[test]
fn fleet_multiplier_counts_remote_calls_for_the_person_who_paid() {
    use super::people_tests::{paid, readings, sign_in, PERIOD, WORKSPACE};

    let local = fixture();
    let remote = fixture();
    for (credential, person) in [("ann-1", "ann"), ("ann-2", "ann"), ("bob", "bob")] {
        sign_in(&local, credential, Some(person), 0);
    }
    sign_in(&remote, "ann-2", None, 0);
    for conn in [&local, &remote] {
        publish(conn, "other", &[(0, None, 2_000_000_000)]);
    }
    readings(&local, Some("ann"), 0..=12, (10, 1), PERIOD);
    readings(&local, Some("bob"), 0..=12, (50, 2), PERIOD);
    paid(&local, "local", Some("bob"), START + 1);
    paid(&remote, "away", Some("ann-2"), START + 2);
    paid(&remote, "away-unsigned", None, START + 3);

    let day = capture_day(&local);
    let away = reply(&remote, &day, END);
    assert!(away
        .slices
        .iter()
        .all(|slice| slice.account.as_deref() == Some(WORKSPACE)));
    let rates = current_rates(&local, &["other"]);
    let rows = compute(
        &day,
        &rates,
        &prices(Vec::new()),
        &PoolModelIdentities::default(),
        &[away],
    );
    assert_eq!(rows[0].tokens.input, 2 * MATERIAL);
    assert_eq!(rows[0].accounts_included.len(), 2);
}

#[test]
fn fleet_multiplier_dirty_vetoes_but_pending_computers_contribute_nothing() {
    let local = fixture();
    let dirty = fixture();
    let partial = fixture();
    let empty = fixture();
    counter(&local, ACCOUNT, "secondary", ALL, 1);
    let good = "good";
    let bad = "bad";
    for conn in [&local, &dirty, &partial] {
        publish(conn, good, &[(0, None, 2_000_000_000)]);
        publish(conn, bad, &[]);
    }
    event(&local, "local-first", good, Some(ACCOUNT), START + 10);
    event(
        &local,
        "local-second",
        good,
        Some(ACCOUNT),
        START + HOUR_MS + 10,
    );
    event(&dirty, "away-dirty", bad, Some(ACCOUNT), START + 20);
    for (id, model, hour) in [
        ("partial-dirty", bad, 0),
        ("partial-clean", good, 1),
        ("partial-pending", "unloaded", 2),
    ] {
        event(
            &partial,
            id,
            model,
            Some(ACCOUNT),
            START + hour * HOUR_MS + 20,
        );
    }
    let day = capture_day(&local);
    let served = prices(Vec::new());
    let identity = PoolModelIdentities::default();
    let rates = current_rates(&local, &[good, bad]);
    let alone = compute(&day, &rates, &served, &identity, &[]);
    let zero = reply(&empty, &day, END);
    assert!(!zero.is_pending(END));
    assert_eq!(compute(&day, &rates, &served, &identity, &[zero]), alone);

    let bad = reply(&dirty, &day, END);
    assert_eq!(bad.slices[0].state, SliceState::Dirty);
    let after_veto = compute(&day, &rates, &served, &identity, std::slice::from_ref(&bad));
    assert_eq!(after_veto[0].api_nanos, 46_000_000);
    assert_eq!(after_veto[0].tokens.input, MATERIAL);
    assert_eq!(after_veto[0].fee_api_nanos, Some(92_000_000));
    assert_eq!(json!(after_veto[0].delta_percent), json!(6.0));
    assert_eq!(after_veto[0].unpriced_tokens[0].tokens, MATERIAL);

    let pending = reply(&partial, &day, END);
    assert_eq!(
        pending
            .slices
            .iter()
            .map(|slice| slice.state)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([SliceState::Pending, SliceState::Dirty, SliceState::Clean])
    );
    assert!(pending.is_pending(END));
    assert_eq!(
        compute(
            &day,
            &rates,
            &served,
            &identity,
            std::slice::from_ref(&pending)
        ),
        alone
    );
    assert_eq!(
        compute(&day, &rates, &served, &identity, &[bad, pending]),
        after_veto
    );
    let short = reply(&dirty, &day, END - 1);
    assert!(short.is_pending(END));
    assert_eq!(compute(&day, &rates, &served, &identity, &[short]), alone);
}

#[test]
fn fleet_multiplier_nameless_call_on_another_computer_takes_the_hour() {
    let local = fixture();
    let remote = fixture();
    counter(&local, ACCOUNT, "secondary", ALL, 1);
    publish(&local, "other", &[(0, None, 2_000_000_000)]);
    for (id, at) in [("first", START + 10), ("second", START + HOUR_MS + 10)] {
        event(&local, id, "other", Some(ACCOUNT), at);
    }
    let day = capture_day(&local);
    let served = prices(Vec::new());
    let identity = PoolModelIdentities::default();
    let rates = current_rates(&local, &["other"]);
    let alone = compute(&day, &rates, &served, &identity, &[]);
    assert_eq!(alone[0].api_nanos, 92_000_000);

    let before = reply(&local, &day, END);
    super::super::call_tests::call_from(
        &local,
        "named-outside",
        "pi",
        (Some(CATALOG_PROVIDER), Some("other")),
        (Some(ACCOUNT.1), None, None),
        (START + 20, INCLUDED),
    );
    assert_eq!(reply(&local, &day, END), before);

    // The other computer hasn't loaded a rate for this model.
    for (id, account) in [("terminal-1", None), ("terminal-2", Some(""))] {
        super::super::call_tests::call_from(
            &remote,
            id,
            "pi",
            (Some(CATALOG_PROVIDER), Some("unloaded")),
            (account, None, None),
            (START + 20, "unknown"),
        );
    }
    let away = reply(&remote, &day, END);
    assert_eq!(
        away.slices,
        [MultiplierSlice {
            account: None,
            payer: None,
            provider: CATALOG_PROVIDER.into(),
            model: Some("unloaded".into()),
            start_ms: START,
            end_ms: START + HOUR_MS,
            alias_login: None,
            state: SliceState::Dirty,
            zero_measurement_events: 0,
            missing_quantity_events: 0,
            usage: SliceUsage::default(),
            fee: SliceUsage::default(),
        }]
    );
    assert!(!away.is_pending(END));
    // An asker from before looks only for the login of a slice, and finds none.
    assert!(map_remote_slices(&day.readings, std::slice::from_ref(&away)).is_empty());

    let shared = compute(&day, &rates, &served, &identity, &[away]);
    assert_eq!(shared[0].outside_hours, Some(1));
    assert_eq!(shared[0].api_nanos, 46_000_000);
    assert_eq!(json!(shared[0].delta_percent), json!(6.0));
    assert_eq!(shared[0].fee_api_nanos, alone[0].fee_api_nanos);
    assert_eq!(shared[0].unpriced_tokens, alone[0].unpriced_tokens);

    let short = reply(&remote, &day, END - 1);
    assert_eq!(compute(&day, &rates, &served, &identity, &[short]), alone);

    // A computer with an older Tracker leaves such calls out and doesn't say so.
    let mut older = serde_json::to_value(reply(&fixture(), &day, END)).unwrap();
    older.as_object_mut().unwrap().remove("nameless_included");
    let older = serde_json::from_value(older).unwrap();
    let unknown = compute(&day, &rates, &served, &identity, &[older]);
    assert_eq!(unknown[0].outside_hours, None);
    assert_eq!(unknown[0].api_nanos, alone[0].api_nanos);
}

/// Discovery never asks the catalog about an empty model name, so neither the
/// day's own rates nor another computer's reply may wait for one.
#[test]
fn fleet_multiplier_does_not_wait_for_the_rates_of_an_empty_model_name() {
    let local = fixture();
    let remote = fixture();
    counter(&local, ACCOUNT, "secondary", ALL, 1);
    for (conn, id) in [(&local, "local"), (&remote, "away")] {
        event(conn, id, "", Some(ACCOUNT), START + 10);
    }
    let day = capture_day(&local);
    let planned = plan_pools(&day.readings, &[]);
    assert_eq!(
        day.select_calls(&planned[0], &PoolModelIdentities::default())
            .unwrap()
            .calls
            .len(),
        1
    );
    assert_eq!(day.models_for_pools(&planned), BTreeSet::new());
    let away = reply(&remote, &day, END);
    assert_eq!(away.slices[0].state, SliceState::Dirty);
    assert!(!away.is_pending(END));
    assert_eq!(away.models().count(), 0);
}

#[test]
fn fleet_multiplier_two_subset_pools_match_the_single_ledger() {
    let local = fixture();
    let remote = fixture();
    let sonnet = "extra:6:Sonnet";
    for key in [FABLE, sonnet] {
        counter(&local, ACCOUNT, key, SUBSET, 1);
    }
    let served = prices(vec![
        list(CATALOG_PROVIDER, "Fable", &["anthropic/fable"]),
        list(CATALOG_PROVIDER, "Sonnet", &["anthropic/other"]),
    ]);
    let mut identities = PoolModelIdentities::default();
    identities.record(
        CATALOG_PROVIDER,
        "fable-low",
        CATALOG_PROVIDER,
        "fable",
        true,
    );
    for conn in [&local, &remote] {
        publish(conn, "other", &[(0, None, 2_000_000_000)]);
        publish(conn, "fable-low", &[(0, None, 3_000_000_000)]);
    }
    event(&local, "local-sonnet", "other", Some(ACCOUNT), START + 10);
    let calls = [("away-sonnet", "other"), ("away-fable", "fable-low")];
    for (id, model) in calls {
        event(&remote, id, model, Some(ACCOUNT), START + 20);
    }
    let rates = current_rates(&local, &["other", "fable-low"]);
    let day = capture_day(&local);
    let merged = compute(
        &day,
        &rates,
        &served,
        &identities,
        &[reply(&remote, &day, END)],
    );
    for (id, model) in calls {
        event(&local, id, model, Some(ACCOUNT), START + 20);
    }
    assert_eq!(
        merged,
        rows_at(&capture_day(&local), &rates, &served, &identities)
    );
    assert_eq!(merged.len(), 2);
    assert_eq!(
        merged
            .iter()
            .find(|row| row.window_pool_key == sonnet)
            .unwrap()
            .api_nanos,
        92_000_000
    );
    let fable = merged
        .iter()
        .find(|row| row.window_pool_key == FABLE)
        .unwrap();
    assert_eq!(fable.api_nanos, 69_000_000);
    assert_eq!(
        fable.pool_member_models,
        Some(vec!["anthropic/fable-low".into()])
    );
}

fn rows_at(
    day: &PoolDayCapture,
    rates: &ResolvedRates,
    served: &PlanPricesResponse,
    identities: &PoolModelIdentities,
) -> Vec<Observation> {
    let planned = plan_pools(&day.readings, &served.quota_pools);
    compute_pool_observations(day, &planned, rates, identities, served, SNAPSHOT).unwrap()
}

#[test]
fn fleet_multiplier_calls_without_readings_match_the_single_ledger() {
    let local = fixture();
    let remote = crate::test_support::conn();
    counter(&local, ACCOUNT, "secondary", ALL, 1);
    let served = prices(Vec::new());
    let identities = PoolModelIdentities::default();
    for conn in [&local, &remote] {
        publish(conn, "other", &[(0, None, 2_000_000_000)]);
    }
    event(&remote, "away-only", "other", Some(ACCOUNT), START + 20);
    let day = capture_day(&local);
    assert!(day
        .models_for_pools(&plan_pools(&day.readings, &[]))
        .is_empty());
    let rates = current_rates(&local, &["other"]);
    let merged = compute(
        &day,
        &rates,
        &served,
        &identities,
        &[reply(&remote, &day, END)],
    );
    event(&local, "away-only", "other", Some(ACCOUNT), START + 20);
    assert_eq!(
        merged,
        rows_at(&capture_day(&local), &rates, &served, &identities)
    );
    assert_eq!(merged[0].api_nanos, 46_000_000);
}

#[test]
fn fleet_multiplier_token_interval_cut_matches_the_single_ledger() {
    let local = fixture();
    let remote = fixture();
    let start = START + STEP;
    let end = END - STEP;
    counter(&local, ACCOUNT, "secondary", ALL, 1);
    for conn in [&local, &remote] {
        publish(
            conn,
            "other",
            &[
                (0, Some(start), 5_000_000_000),
                (start, None, 2_000_000_000),
            ],
        );
    }
    let served = prices(Vec::new());
    let ids = PoolModelIdentities::default();
    let calls = [
        ("outside-start", start - 1),
        ("inside-start", start),
        ("inside-full-hour", START + HOUR_MS),
        ("outside-end", end),
    ];
    for (id, at) in calls {
        event(&remote, id, "other", Some(ACCOUNT), at);
    }
    let day = capture_interval(&local, start, end);
    let away = reply(&remote, &day, end);
    assert_eq!(
        away.slices
            .iter()
            .map(|slice| (slice.start_ms, slice.end_ms))
            .collect::<Vec<_>>(),
        [
            (start, START + HOUR_MS),
            (START + HOUR_MS, START + 2 * HOUR_MS)
        ]
    );
    let rates = current_rates(&local, &["other"]);
    let merged = compute(&day, &rates, &served, &ids, &[away]);
    for (id, at) in calls {
        event(&local, id, "other", Some(ACCOUNT), at);
    }
    assert_eq!(
        merged,
        rows_at(&capture_interval(&local, start, end), &rates, &served, &ids)
    );
    assert_eq!(merged[0].api_nanos, 46_000_000);
    assert_eq!(merged[0].fee_api_nanos, Some(92_000_000));
}

fn add_alias(conn: &Connection, account: &str, credential: &str) {
    let tx = conn.unchecked_transaction().unwrap();
    vault_plan::append_in_tx(
        &tx,
        &VaultPlan {
            credential_id: credential.into(),
            provider: Some(CATALOG_PROVIDER.into()),
            account_id: Some(account.into()),
            person_id: None,
            plan_key: Some(PLAN.into()),
            plan_tier: Some("max".into()),
            source: "operator".into(),
            effective_from_ms: -1,
            observed_at_ms: -1,
        },
    )
    .unwrap();
    tx.commit().unwrap();
}

#[test]
fn fleet_multiplier_remote_alias_fallback_matches_the_single_ledger() {
    let local = fixture();
    let remote = crate::test_support::conn();
    let alias = (PlanLedger::Account, "older-account-label");
    let served = prices(Vec::new());
    let identities = PoolModelIdentities::default();
    counter(&local, ACCOUNT, "secondary", ALL, 1);
    add_alias(&remote, alias.1, "oauth:login");
    for conn in [&local, &remote] {
        publish(conn, "other", &[(0, None, 2_000_000_000)]);
    }
    event(&remote, "away-alias", "other", Some(alias), START + 20);
    let day = capture_day(&local);
    let rates = current_rates(&local, &["other"]);
    let away = reply(&remote, &day, END);
    assert_eq!(away.slices[0].alias_login.as_deref(), Some("oauth:login"));
    let merged = compute(
        &day,
        &rates,
        &served,
        &identities,
        std::slice::from_ref(&away),
    );
    assert_eq!(merged[0].api_nanos, 46_000_000);

    add_alias(&local, alias.1, "a-different-local-credential");
    assert_eq!(
        compute(&capture_day(&local), &rates, &served, &identities, &[away])[0].api_nanos,
        0
    );

    let combined = fixture();
    add_alias(&combined, alias.1, "oauth:login");
    // Preserve the asker's display account while making the older label
    // an alias of the same credential in the single ledger.
    vault_plan(&combined, ACCOUNT, Some(PLAN), 1);
    counter(&combined, ACCOUNT, "secondary", ALL, 1);
    event(&combined, "away-alias", "other", Some(alias), START + 20);
    assert_eq!(
        merged,
        rows_at(&capture_day(&combined), &rates, &served, &identities)
    );
}

#[test]
fn fleet_multiplier_mid_hour_plan_change_matches_the_single_ledger() {
    let local = fixture();
    let remote = fixture();
    let change = START + HOUR_MS + STEP;
    vault_plan(&local, ACCOUNT, Some("anthropic/other-plan"), change);
    counter(&local, ACCOUNT, "secondary", ALL, 1);
    let served = prices(Vec::new());
    let ids = PoolModelIdentities::default();
    for conn in [&local, &remote] {
        publish(
            conn,
            "other",
            &[
                (0, Some(change), 2_000_000_000),
                (change, None, 3_000_000_000),
            ],
        );
    }
    let calls = [("away-before", change - 1), ("away-after", change)];
    for (id, at) in calls {
        event(&remote, id, "other", Some(ACCOUNT), at);
    }
    let day = capture_day(&local);
    assert_eq!(
        day.readings.multiplier_hours_request(SNAPSHOT).cuts_ms,
        [change]
    );
    let away = reply(&remote, &day, END);
    assert_eq!(away.slices.len(), 2);
    assert_eq!(away.slices[1].start_ms, change);
    assert_eq!(
        away.slices[1].usage.by_producer["fixture-producer"].numerator,
        69_000_000_000_000
    );
    let rates = current_rates(&local, &["other"]);
    let merged = compute(&day, &rates, &served, &ids, &[away]);
    for (id, at) in calls {
        event(&local, id, "other", Some(ACCOUNT), at);
    }
    assert_eq!(merged, rows_at(&capture_day(&local), &rates, &served, &ids));
    let old = merged
        .iter()
        .find(|row| row.plan.as_deref() == Some(PLAN))
        .unwrap();
    assert_eq!(old.fee_api_nanos, Some(46_000_000));
}

/// The peak ends in the middle of the hour that holds both calls. Another
/// computer values its calls by the same clock.
#[test]
fn a_plan_day_values_calls_inside_and_outside_a_price_window() {
    let (provider, model) = ("ollama-cloud", "deepseek-v4.1-flash");
    let mut history = crate::test_support::window_history(provider, model);
    let window = &mut history.time_windows[0];
    window.established_at_ms = 0;
    window.spans[0].start_minute = 0;
    window.spans[0].end_minute = 30;
    for eras in history.served_by_key.as_mut().unwrap().values_mut() {
        eras.retain(|era| era.value.is_some());
        eras[0].from_ms = 0;
    }
    let local = fixture();
    let remote = fixture();
    counter(&local, ACCOUNT, "secondary", ALL, 1);
    for conn in [&local, &remote] {
        crate::test_support::publish_windows(conn, history.clone());
    }
    let edge = START + 30 * 60_000;
    let calls = [("peak", edge - 1), ("after", edge)];
    let record = |conn: &Connection| {
        for (id, at) in calls {
            let login = (Some(ACCOUNT.1), None, None);
            call(
                conn,
                id,
                (Some(provider), Some(model)),
                login,
                (at, INCLUDED),
            );
        }
    };
    record(&remote);
    let served = prices(Vec::new());
    let ids = PoolModelIdentities::default();
    let models = BTreeSet::from([(provider.to_owned(), model.to_owned())]);
    let rates = rate_era::resolved_rates(&local, &models, SNAPSHOT).unwrap();
    let day = capture_day(&local);
    let from_remote = compute(&day, &rates, &served, &ids, &[reply(&remote, &day, END)]);
    record(&local);
    let from_local = rows_at(&capture_day(&local), &rates, &served, &ids);
    assert_eq!(from_remote, from_local);

    // 23,000 input tokens at $0.30 and at $0.15 per million.
    let list = 6_900_000 + 3_450_000;
    assert_eq!(from_local[0].api_nanos, list);
    assert!(from_local[0].unpriced_tokens.is_empty());
    let quota = from_local[0].subscription_nanos;
    assert_eq!(
        json!(from_local[0].multiplier),
        json!(list as f64 / quota as f64)
    );
}
