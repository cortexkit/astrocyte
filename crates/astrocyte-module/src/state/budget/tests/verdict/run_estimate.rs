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
    assert_eq!(refused["limit"]["held_nanos"], 10_000_000_000_u64);
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_increment("step-c").is_none());
    });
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
fn budget_run_estimate_refuses_invalid_or_changed_coverage_after_reload_and_release() {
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
    malformed(run("legacy", 1), NOW + 1);
    assert_eq!(served(&state, &legacy, NOW + 1), ordinary);

    let mut params = run("synthetic-run", 2);
    params["max_cost_nanos"] = json!(4_000_000_000_u64);
    let placed = served(&state, &params, NOW + 2);
    assert_eq!(spent_today(&state, NOW + 2), [0, 5, 0]);
    let id = hold(&placed);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert_eq!(served(&state, &run("synthetic-run", 0), NOW + 2), placed);
    malformed(request("synthetic-run", 2), NOW + 2 + HOLD_TIME);
    dispatch_with_clock(&state, OP_BUDGET_RELEASE, json!({"hold_id":id}), || NOW + 3).unwrap();
    malformed(request("synthetic-run", 2), NOW + 4);
    let renewed = served(&state, &params, NOW + 4);
    assert_ne!(id, hold(&renewed));
    assert_eq!(spent_today(&state, NOW + 4), [0, 5, 0]);
}

#[test]
fn budget_run_estimate_fresh_placement_uses_new_zero_positive_and_sign_in_terms() {
    for (released, next_dollars) in [(true, 0), (true, 3), (false, 0), (false, 3)] {
        let state = test_state();
        limits(
            &state,
            json!({"sign_in":{"old":{"day_usd":10},"new":{"day_usd":3}}}),
        );
        state.reconcile_budget_at(NOW, zone("UTC"));
        let mut original = run("synthetic-run", 8);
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
        let mut fresh = run("synthetic-run", next_dollars);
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
    }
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
