use super::*;
use crate::ops::budget_verdict_for_module_with_clock;
use subc_client_rs::HandlerOutcome;

fn run(id: &str, dollars: u64) -> Value {
    let mut params = request(id, dollars);
    params["est_covers"] = json!("run");
    params
}

fn served(state: &SharedState, params: &Value, now: i64) -> Value {
    let reply = budget_verdict_for_module_with_clock(state, params, "routing", || now);
    let HandlerOutcome::Response(body) = crate::route_reply::from_dispatch(OP_VERDICT, reply)
    else {
        panic!("expected a serialized verdict for {params}");
    };
    cortexkit_role_budget::decode_verdict_reply_with_approval(&body).unwrap();
    serde_json::from_slice::<Value>(&body).unwrap()["result"].clone()
}

#[test]
fn budget_run_estimate_steps_share_the_placement_and_cross_only_above_the_limit() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":10}}));
    state.reconcile_budget_at(NOW, zone("UTC"));

    let grant = served(&state, &run("synthetic-run", 8), NOW);
    let id = hold(&grant);
    assert_eq!(
        hold(&verdict(&state, extension("step-a", 4, id), NOW + 1)),
        id
    );
    assert_eq!(
        hold(&verdict(&state, extension("step-b", 6, id), NOW + 2)),
        id
    );
    let refused = served(&state, &extension("step-c", 1, id), NOW + 3);
    assert_eq!(refused["decision"], "refuse");
    assert_eq!(refused["limit"]["spent_nanos"], 10_000_000_000_u64);
    assert!(refused["limit"].get("held_nanos").is_none());
    crate::state::budget::assert_reserved(
        &state,
        &extension("step-c", 1, id),
        NOW + 3,
        10_000_000_000,
    );
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment("step-c").is_none());
    });
}

#[test]
fn budget_run_estimate_reopening_counts_the_restored_amount_even_without_a_step_price() {
    for unpriced in [false, true] {
        let state = test_state();
        limits(&state, json!({"overall":{"day_usd":10}}));
        state.reconcile_budget_at(NOW, zone("UTC"));
        let original = served(&state, &run("paused", 8), NOW);
        let now = NOW + HOLD_TIME;
        hold(&served(&state, &request("other", 5), now));
        let mut step = extension("resume", 0, hold(&original));
        if unpriced {
            step.as_object_mut().unwrap().remove("est_cost_nanos");
        }
        let reply = served(&state, &step, now + 1);
        assert_eq!(reply["decision"], "refuse", "{step}: {reply}");
        assert_eq!(spent_today(&state, now + 1), [0, 5, 0]);
    }
}

#[test]
fn budget_run_estimate_bills_only_current_placement_and_uses_unpriced_step_floor() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":50}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let params = run("synthetic-run", 8);
    let old = served(&state, &params, NOW);
    let current = NOW + HOLD_TIME;
    let grant = served(&state, &params, current);
    let id = hold(&grant);
    assert_ne!(id, hold(&old));
    assert!(state.flush_budget_mirror().unwrap());

    report_call(&state, "synthetic-run", NOW + 1, Some(3), current + 1);
    assert_eq!(spent_today(&state, current + 1), [3, 8, 0]);
    assert_eq!(served(&state, &run("synthetic-run", 0), current + 1), grant);
    let step = extension("step-a", 4, id);
    hold(&served(&state, &step, current + 2));
    report_call(&state, "synthetic-run", current + 3, Some(5), current + 3);
    assert_eq!(spent_today(&state, current + 3), [8, 3, 0]);

    hold(&served(&state, &extension("step-b", 6, id), current + 4));
    assert_eq!(spent_today(&state, current + 4), [8, 6, 0]);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.reconcile_budget_at(current + 5, zone("UTC"));
    assert_eq!(spent_today(&state, current + 5), [8, 6, 0]);
    report_call(&state, "synthetic-run", current + 5, Some(9), current + 5);
    assert_eq!(spent_today(&state, current + 5), [17, 0, 0]);
    hold(&served(&state, &extension("step-c", 2, id), current + 6));
    assert_eq!(spent_today(&state, current + 6), [17, 2, 0]);
    let release = dispatch_with_clock(&state, OP_BUDGET_RELEASE, json!({"hold_id":id}), || {
        current + 7
    })
    .unwrap();
    assert_eq!(release["released"], true);
    assert_eq!(spent_today(&state, current + 8), [17, 2, 0]);
    assert_eq!(spent_today(&state, current + 7 + 2 * 60_000), [17, 0, 0]);
}

#[test]
fn budget_run_estimate_validates_shape_and_keeps_first_hold_terms_after_reload() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":10}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let malformed = |value, now| {
        assert_eq!(
            dispatch_with_clock(&state, OP_VERDICT, value, || now).unwrap_err(),
            ("malformed".to_owned(), "est_covers".to_owned())
        );
    };
    malformed(
        json!({"request_id":"x","kind":"model","est_covers":"run"}),
        NOW,
    );
    malformed(
        json!({"request_id":"x","kind":"model","est_cost_nanos":1,"est_covers":"step"}),
        NOW,
    );
    malformed(
        json!({"request_id":"x","kind":"model","est_cost_nanos":1,"est_covers":"run","hold_id":"old"}),
        NOW,
    );
    malformed(
        json!({"request_id":"x","kind":"media","est_cost_nanos":1,"est_covers":"run",
        "media":{"kind":"image","use":"stack","provider":"example","model":"example","output":"one image"}}),
        NOW,
    );
    let mut legacy = request("legacy", 1);
    legacy["max_cost_nanos"] = json!(1_000_000_000_u64);
    let ordinary = served(&state, &legacy, NOW);
    assert!(state.flush_budget_mirror().unwrap());
    state
        .with_conn(|conn| {
            let terms: String = conn
                .query_row(
                    "SELECT request_terms FROM budget_increment WHERE request_id='legacy'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())?;
            let terms: Value = serde_json::from_str(&terms).unwrap();
            assert!(terms.get("est_covers").is_none());
            Ok(())
        })
        .unwrap();
    state.reload_budget().unwrap();
    let mut originally_unmarked = run("legacy", 9);
    originally_unmarked["max_cost_nanos"] = json!(10_000_000_000_u64);
    assert_eq!(served(&state, &originally_unmarked, NOW + 1), ordinary);
    assert_eq!(served(&state, &legacy, NOW + 1), ordinary);

    let mut params = run("synthetic-run", 2);
    params["max_cost_nanos"] = json!(4_000_000_000_u64);
    let placed = served(&state, &params, NOW + 2);
    assert_eq!(spent_today(&state, NOW + 2), [0, 5, 0]);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(
        served(&state, &request("synthetic-run", 0), NOW + 3),
        placed
    );
    let mut changed = request("synthetic-run", 7);
    changed["max_cost_nanos"] = json!(8_000_000_000_u64);
    assert_eq!(served(&state, &changed, NOW + 4), placed);
    assert_eq!(spent_today(&state, NOW + 4), [0, 5, 0]);
    state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger.holds.by_request("synthetic-run").unwrap();
        let saved = hold.placement_terms().unwrap();
        assert!(saved.covers_run());
        assert_eq!(saved.est_cost_nanos, Some(2_000_000_000));
        assert_eq!(saved.max_cost_nanos, Some(4_000_000_000));
    });
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_run_estimate_fresh_placement_uses_new_zero_positive_and_sign_in_terms() {
    for (released, next_dollars) in [(true, 0_u64), (true, 3), (false, 0), (false, 3)] {
        let state = test_state();
        limits(
            &state,
            json!({"sign_in":{"old":{"day_usd":10},"new":{"day_usd":3}}}),
        );
        state.reconcile_budget_at(NOW, zone("UTC"));
        let mut original = if next_dollars == 0 {
            run("synthetic-run", 8)
        } else {
            request("synthetic-run", 8)
        };
        original["credential_id"] = json!("old");
        let old = served(&state, &original, NOW);
        if released {
            let reply = dispatch_with_clock(
                &state,
                OP_BUDGET_RELEASE,
                json!({"hold_id":hold(&old)}),
                || NOW + 1,
            )
            .unwrap();
            assert_eq!(reply["released"], true);
        }
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        let mut fresh = if next_dollars == 0 {
            request("synthetic-run", 0)
        } else {
            let mut marked = run("synthetic-run", 2);
            marked["max_cost_nanos"] = json!(3_000_000_000_u64);
            marked
        };
        fresh["credential_id"] = json!("new");
        let now = NOW + if released { 2 } else { HOLD_TIME };
        let grant = served(&state, &fresh, now);
        assert_ne!(hold(&grant), hold(&old));
        let status = dispatch_with_clock(&state, "spend.limits.status", json!({}), || now).unwrap();
        assert_eq!(status["sign_in"]["old"]["day"]["held_nanos"], 0);
        assert_eq!(
            status["sign_in"]["new"]["day"]["held_nanos"],
            next_dollars * 1_000_000_000
        );
        state.with_budget_ledger(|ledger, _, _| {
            let hold = ledger.holds.by_request("synthetic-run").unwrap();
            assert_eq!(hold.covers_run(), next_dollars != 0);
            assert_eq!(hold.owner().credential_id.as_deref(), Some("new"));
        });
    }
}

#[test]
fn budget_same_key_and_unnamed_repeats_keep_a_granted_step_and_matched_hold() {
    let state = test_state();
    limits(
        &state,
        json!({"sign_in":{"payer":{"day_usd":10},"other-payer":{"day_usd":1}}}),
    );
    state.reconcile_budget_at(NOW, zone("UTC"));
    let mut initial = run("run", 4);
    initial["credential_id"] = json!("payer");
    let placed = served(&state, &initial, NOW);
    let mut step = extension("step", 2, hold(&placed));
    step["credential_id"] = json!("payer");
    let extended = served(&state, &step, NOW + 1);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    step["est_cost_nanos"] = json!(50_000_000_000_u64);
    step["max_cost_nanos"] = json!(55_000_000_000_u64);
    assert_eq!(served(&state, &step, NOW + 2), extended);
    assert_eq!(served(&state, &run("step", 9), NOW + 3), extended);
    step["credential_id"] = json!("other-payer");
    assert_eq!(served(&state, &step, NOW + 3), extended);
    let mut renamed = request("run", 9);
    renamed["credential_id"] = json!("other-payer");
    assert_eq!(served(&state, &renamed, NOW + 3), extended);
    assert_eq!(served(&state, &request("run", 0), NOW + 3), extended);
    assert!(!state.flush_budget_mirror().unwrap());

    report_call(&state, "run", NOW + 4, Some(2), NOW + 4);
    let expired = NOW + 1 + HOLD_TIME;
    assert_eq!(served(&state, &request("run", 0), expired), extended);
    assert_eq!(served(&state, &run("step", 9), expired), extended);
    state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger.holds.by_request("run").unwrap();
        assert_eq!(hold.original_estimate("step"), Some(2_000_000_000));
        assert_eq!(hold.original_estimate("run"), Some(4_000_000_000));
        assert_eq!(hold.sign_ins(), std::collections::BTreeSet::from(["payer"]));
    });
}

#[tokio::test]
async fn budget_run_estimate_replacement_card_wins_over_the_expired_grant_with_a_late_bill() {
    for approve in [false, true] {
        let state = test_state();
        limits(&state, json!({"overall":{"day_usd":10},"at_limit":"card"}));
        state.reconcile_budget_at(NOW, zone("UTC"));
        state.publish_card_capabilities(Some(cards::Capabilities::default()));
        let params = run("synthetic-run", 7);
        let old = served(&state, &params, NOW);
        let elapsed = NOW + HOLD_TIME;
        hold(&served(&state, &request("other", 5), elapsed));
        let pending = served(&state, &params, elapsed + 1);
        assert_eq!(pending["decision"], "pending");
        let card = pending["card_id"].as_str().unwrap();
        assert!(state.flush_budget_mirror().unwrap());
        report_call(&state, "synthetic-run", NOW + 1, Some(1), elapsed + 2);
        assert_eq!(spent_today(&state, elapsed + 2), [1, 5, 0]);
        state.reload_budget().unwrap();
        assert_eq!(served(&state, &params, elapsed + 3), pending);
        if approve {
            cards::tests::approve_once(&state, card, elapsed + 4).await;
        } else {
            cards::tests::deny_once(&state, card, elapsed + 4).await;
        }
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        let reply = served(&state, &params, elapsed + 5);
        if approve {
            assert_ne!(hold(&reply), hold(&old));
            assert_eq!(spent_today(&state, elapsed + 5), [1, 12, 0]);
        } else {
            assert_eq!(reply["decision"], "refuse");
            assert_eq!(spent_today(&state, elapsed + 5), [1, 5, 0]);
            // The late bill remains associated with the expired grant.
            state.with_budget_ledger(|ledger, _, _| {
                let lapsed = ledger.holds.by_request("synthetic-run").unwrap();
                assert_eq!(lapsed.hold_id(), hold(&old));
                assert!(!lapsed.is_open(elapsed + 5));
            });
        }
    }
}

#[tokio::test]
async fn budget_replacement_card_wins_over_a_released_grant_during_pricing_grace() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":20}, "at_limit":"card"}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    state.publish_card_capabilities(Some(cards::Capabilities::default()));
    let params = run("run", 7);
    let released = served(&state, &params, NOW);
    hold(&served(&state, &request("other", 5), NOW + 1));
    let release = dispatch_with_clock(
        &state,
        OP_BUDGET_RELEASE,
        json!({"hold_id": hold(&released)}),
        || NOW + 2,
    )
    .unwrap();
    assert_eq!(release["released"], true);
    assert!(state.flush_budget_mirror().unwrap());

    limits(&state, json!({"overall":{"day_usd":10}, "at_limit":"card"}));
    let pending = served(&state, &params, NOW + 3);
    assert_eq!(pending["decision"], "pending");
    let card = pending["card_id"].as_str().unwrap();
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    report_call(&state, "run", NOW + 1, Some(1), NOW + 4);
    assert_eq!(served(&state, &request("run", 0), NOW + 5), pending);

    cards::tests::approve_once(&state, card, NOW + 6).await;
    let grant = served(&state, &request("run", 0), NOW + 7);
    assert_ne!(hold(&grant), hold(&released));
    assert_eq!(spent_today(&state, NOW + 7), [1, 12, 0]);
}
