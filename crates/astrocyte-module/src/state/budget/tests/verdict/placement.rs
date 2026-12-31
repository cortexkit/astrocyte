use super::*;

#[test]
fn budget_placement_same_hold_id_replaces_owner_time_and_old_increments_on_disk() {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":20}}));
    state.reconcile_budget_at(NOW, zone("UTC"));

    let mut initial = extension("placement", 7, "same-hold");
    initial["agent_id"] = json!("old-agent");
    assert_eq!(hold(&verdict(&state, initial, NOW)), "same-hold");
    let first = state.with_budget_ledger(|ledger, _, _| {
        ledger.holds.by_request("placement").unwrap().placement_id()
    });
    let extended = verdict(&state, extension("old-step", 1, "same-hold"), NOW + 1);
    assert_eq!(hold(&extended), "same-hold");
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(
            ledger
                .holds
                .by_increment("old-step")
                .unwrap()
                .placement_id(),
            first
        );
    });
    assert!(state.flush_budget_mirror().unwrap());

    let later = NOW + 1 + HOLD_TIME;
    assert_eq!(
        hold(&verdict(
            &state,
            extension("placement", 3, "same-hold"),
            later
        )),
        "same-hold"
    );
    let replacement = state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger.holds.by_request("placement").unwrap();
        assert!(hold.incarnation() > first.incarnation);
        assert_eq!(hold.owner().agent_id, None);
        assert_eq!(hold.placed_at_ms(), later);
        assert!(ledger.holds.by_increment("old-step").is_none());
        hold.clone()
    });
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.holds.by_request("placement"), Some(&replacement));
        assert!(ledger.holds.by_increment("old-step").is_none());
        assert_eq!(
            ledger.holds.highest_incarnation(),
            replacement.incarnation()
        );
    });
}

fn give_back(state: &SharedState, hold_id: &str, nothing_sent: bool, now: i64) {
    let mut params = json!({"hold_id": hold_id});
    if nothing_sent {
        params["nothing_sent"] = json!(true);
    }
    let reply = dispatch_with_clock(state, OP_BUDGET_RELEASE, params, || now).unwrap();
    assert_eq!(reply, json!({"released":true}));
}

/// A message that is stopped before it was sent, and asked again right away.
#[test]
fn budget_release_of_an_unused_hold_frees_its_room_at_once() {
    const GRACE: i64 = 2 * 60_000;
    let fits = |state: &SharedState, id: &str, dollars, now| {
        verdict(state, request(id, dollars), now)["decision"] == "allow"
    };
    for extended in [false, true] {
        for released_before in [false, true] {
            for nothing_sent in [false, true] {
                let state = test_state();
                limits(&state, json!({"overall":{"day_usd":10}}));
                state.reconcile_budget_at(NOW, zone("UTC"));
                let first = verdict(&state, request("first", 6), NOW);
                let id = hold(&first).to_owned();
                if extended {
                    hold(&verdict(&state, extension("first-step", 1, &id), NOW));
                }
                assert!(!fits(&state, "early", 10, NOW));
                if released_before {
                    give_back(&state, &id, false, NOW + 1);
                    assert!(!fits(&state, "released", 10, NOW + 1));
                }
                give_back(&state, &id, nothing_sent, NOW + 2);
                assert!(state.flush_budget_mirror().unwrap());
                state.reload_budget_with_clock(|| NOW + 2).unwrap();
                state.reconcile_budget_at(NOW + 2, zone("UTC"));
                let context = format!("{extended} {released_before} {nothing_sent}");
                // The whole limit is free again, to the nanodollar.
                assert_eq!(
                    fits(&state, "again", 10, NOW + 2),
                    nothing_sent,
                    "{context}"
                );
                assert!(fits(&state, "again", 10, NOW + 2 + GRACE), "{context}");
                assert!(!fits(&state, "more", 1, NOW + 2 + GRACE), "{context}");
            }
        }
    }
}

/// Send the first request of this hold, and record its call.
fn record_call(state: &SharedState, now: i64) -> String {
    let reply = dispatch_with_clock(
        state,
        OP_EVENT_INGEST,
        json!({
            "producer":"fixture", "producer_ref":"sent", "budget_request_id":"first",
            "provider":"anthropic", "model":"claude", "occurred_at_ms":now,
            "charge_basis":"metered_api",
            "measurements":[{"role":"input", "unit":"token", "kind":"billed",
                "source":"fixture", "quantity_units":1, "quantity_exponent":0}]
        }),
        || now,
    )
    .unwrap();
    state.reconcile_budget_at(now, zone("UTC"));
    reply["event_id"].as_str().unwrap().to_owned()
}

/// The word can be wrong. A call is counted whether it was recorded before or after it.
#[test]
fn budget_release_that_wrongly_says_nothing_was_sent_still_counts_the_call() {
    let decide = |state: &SharedState, id: &str, dollars, now| {
        verdict(state, request(id, dollars), now)["decision"].clone()
    };
    for recorded_before in [true, false] {
        let state = test_state();
        limits(&state, json!({"overall":{"day_usd":10}}));
        state.reconcile_budget_at(NOW, zone("UTC"));
        let id = hold(&verdict(&state, request("first", 6), NOW)).to_owned();
        let event = if recorded_before {
            let event = record_call(&state, NOW + 1);
            give_back(&state, &id, true, NOW + 2);
            // Its price is still missing, so the estimate stands in for it.
            assert_eq!(decide(&state, "over", 5, NOW + 2), "refuse");
            event
        } else {
            give_back(&state, &id, true, NOW + 2);
            record_call(&state, NOW + 1)
        };
        price_amount(&state, &event, 6_000_000_000);
        state.reconcile_budget_at(NOW + 3, zone("UTC"));
        assert_eq!(decide(&state, "five", 5, NOW + 3), "refuse");
        assert_eq!(decide(&state, "four", 4, NOW + 3), "allow");
    }

    // The hold had a call, so the word is wrong for it. Its second step may be sent, too.
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":10}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let id = hold(&verdict(&state, request("first", 6), NOW)).to_owned();
    price_amount(&state, &record_call(&state, NOW + 1), 6_000_000_000);
    state.reconcile_budget_at(NOW + 1, zone("UTC"));
    hold(&verdict(&state, extension("second", 2, &id), NOW + 2));
    give_back(&state, &id, true, NOW + 3);
    assert_eq!(decide(&state, "three", 3, NOW + 3), "refuse");
    assert_eq!(decide(&state, "two", 2, NOW + 3), "allow");
}
