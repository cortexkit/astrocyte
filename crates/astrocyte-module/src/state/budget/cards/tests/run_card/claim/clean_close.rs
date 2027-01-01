use super::*;

mod placement;
mod restart;

fn start(directory: &tempfile::TempDir) -> SharedState {
    let state = leased_test_state(directory);
    state.reconcile_budget();
    state.identify_budget_computer_from_hello(Some(MACHINE));
    state.publish_card_capabilities(Some(full_capabilities()));
    state
}

fn configure(state: &SharedState) {
    crate::managed_settings::apply(
        state,
        json!({"spend_limits":{"time_zone":"UTC", "overall":{"month_usd":5}, "at_limit":"card"}}),
    )
    .unwrap();
    state.reconcile_budget();
}

fn run_step(id: &str, nanos: u64) -> Value {
    let mut ask = step(id, nanos, None);
    ask["run_id"] = json!(id);
    ask
}

fn marker(state: &SharedState) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT clean FROM budget_clean_close WHERE id=1",
                [],
                |row| row.get(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

#[tokio::test]
async fn budget_clean_close_reuses_only_the_saved_ceiling_after_clean_restart() {
    let directory = tempfile::TempDir::new().unwrap();
    let state = start(&directory);
    configure(&state);
    let now = now_ms();
    let ask = step("initial", 6 * ONE_DOLLAR, None);
    let id = approve(&state, &approve_again(&state, &ask, now), ALLOW_RUN, None).await;
    let granted = approve_again(&state, &ask, now + 3);
    assert_eq!(granted["decision"], "allow");
    let first_use = saved(&state, &id).first_use().unwrap().clone();
    assert_eq!(marker(&state), 0);
    state.close_budget_ledger(true).unwrap();
    assert_eq!(marker(&state), 1);
    drop(state);

    let state = start(&directory);
    assert_eq!(marker(&state), 0);
    assert_eq!(saved(&state, &id).first_use(), Some(&first_use));
    let hold = granted["hold_id"].as_str().unwrap();
    let mut next = step("next", 4 * ONE_DOLLAR, Some(hold));
    next["card"] = json!("never");
    assert_eq!(approve_again(&state, &next, now + 4)["hold_id"], hold);
    assert_eq!(
        holds(&state, "next").unwrap().original_estimate("next"),
        Some(4 * ONE_DOLLAR)
    );
    let mut over = step("over", 1, Some(hold));
    over["card"] = json!("never");
    assert_eq!(approve_again(&state, &over, now + 5)["decision"], "refuse");
    assert!(holds(&state, "over").is_none());
    assert_eq!(saved(&state, &id).state, "abandoned");
}

struct FailOnce<'a> {
    peer: &'a Fake,
    fail: std::sync::atomic::AtomicBool,
}

impl ConsentPeer for FailOnce<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, Unavailable> {
        if self.fail.swap(false, std::sync::atomic::Ordering::Relaxed) {
            assert_eq!(method, "consent.withdraw");
            return Err(Unavailable::Peer);
        }
        self.peer.call(method, params).await
    }
}

#[tokio::test]
async fn budget_clean_close_interrupted_terminal_release_retires_authority_and_only_takes_back_known_recent_cards(
) {
    let directory = tempfile::TempDir::new().unwrap();
    let state = start(&directory);
    configure(&state);
    let now = now_ms();
    let ask = step("grant", 6 * ONE_DOLLAR, None);
    let grant = approve(&state, &approve_again(&state, &ask, now), ALLOW_RUN, None).await;
    let granted = approve_again(&state, &ask, now + 3);
    let hold = granted["hold_id"].as_str().unwrap();

    let peer = Fake::default();
    let mut pending = Vec::new();
    for request in [
        "recent",
        "lost-id",
        "old",
        "answer",
        "run-marked",
        "ordinary",
    ] {
        let mut ask = run_step(request, 1);
        if request == "run-marked" {
            // A whole-run estimate can name a run but cannot offer reusable approval.
            ask["est_covers"] = json!("run");
        }
        if request == "ordinary" {
            ask.as_object_mut().unwrap().remove("run_id");
        }
        let reply = approve_again(&state, &ask, now + 4);
        let id = pending_id(&reply).to_owned();
        pending.push((request, id));
    }
    let id_of = |name| {
        pending
            .iter()
            .find(|(request, _)| *request == name)
            .unwrap()
            .1
            .as_str()
    };
    assert!(saved(&state, id_of("run-marked")).names_run());
    assert!(run_question(&saved(&state, id_of("run-marked"))).is_none());
    flush_and_file(&state, &peer, now + 5).await;
    let mut old = saved(&state, id_of("old"));
    old.card_expires_at_ms = Some(u64::try_from(now + 60_000).unwrap());
    state.with_budget_ledger(|ledger, _, _| ledger.stage_card(old, now + 5));
    let stale = saved(&state, id_of("recent"));
    for request in ["answer", "run-marked"] {
        let id = id_of(request);
        let choice = if request == "answer" {
            ALLOW_RUN
        } else {
            ALLOW
        };
        peer.answer(id, "answered", Some(choice), true);
    }
    tick(&state, &peer, now + 6).await;
    for request in ["answer", "run-marked"] {
        assert_eq!(saved(&state, id_of(request)).state, "approved");
    }
    let mut lost = saved(&state, id_of("lost-id"));
    lost.elicitation_id = None;
    state.with_budget_ledger(|ledger, _, _| ledger.stage_card(lost, now + 6));
    while state.flush_budget_mirror().unwrap() {}
    assert_eq!(marker(&state), 0, "an ordinary mirror flush must not seal");

    let mut saved_cards = state.with_budget_ledger(|ledger, _, _| ledger.cards().clone());
    let saved_hold = holds(&state, "grant").unwrap();
    let mut end = cortexkit_role_budget::ReleaseRequest::new(hold);
    end.ended_run_id = Some("run".into());
    assert!(state
        .budget_release_for_module(end, "broca", now + 7)
        .unwrap());
    assert_eq!(saved(&state, &grant).state, "abandoned");
    // Aged in the store and only after it was filed: on the first day of a month, a
    // card from the day before belongs to an earlier limit and isn't filed at all.
    let aged = now - CARD_LIFETIME_MS;
    saved_cards.get_mut(id_of("old")).unwrap().created_at_ms = aged;
    state
        .with_conn(|conn| {
            let changed = conn
                .execute(
                    "UPDATE budget_card SET created_at_ms=?1 WHERE card_id=?2",
                    rusqlite::params![aged, id_of("old")],
                )
                .unwrap();
            assert_eq!(changed, 1);
            Ok(())
        })
        .unwrap();
    drop(state); // The process lost the batch recording the release and abandonment.

    let state = start(&directory);
    for (id, prior) in &mut saved_cards {
        if prior.names_run() {
            prior.state = "abandoned".into();
        }
        assert_eq!(saved(&state, id), *prior, "startup changes only card state");
    }
    assert_eq!(holds(&state, "grant"), Some(saved_hold));
    let mut next = step("next", 1, Some(hold));
    next["card"] = json!("never");
    assert_eq!(approve_again(&state, &next, now + 8)["decision"], "refuse");
    assert!(holds(&state, "next").is_none());

    let take_back = || state.cards_to_take_back(now + 8);
    let eligible = take_back();
    assert_eq!(
        eligible
            .iter()
            .map(|card| card.request_id.as_str())
            .collect::<Vec<_>>(),
        ["recent"]
    );
    let failing_peer = FailOnce {
        peer: &peer,
        fail: true.into(),
    };
    state
        .take_back_cards(&failing_peer, eligible, now + 8)
        .await;
    assert_eq!(
        take_back(),
        [stale.clone()].map(|mut card| {
            card.state = "abandoned".into();
            card
        })
    );
    state
        .take_back_cards(&failing_peer, take_back(), now + 9)
        .await;
    assert!(take_back().is_empty());
    {
        let observed = peer.0.lock().unwrap();
        assert_eq!(observed.records[id_of("recent")]["state"], "withdrawn");
        for request in ["lost-id", "old"] {
            assert_eq!(observed.records[id_of(request)]["state"], "pending");
        }
    }
    for request in ["lost-id", "old"] {
        peer.answer(id_of(request), "answered", Some(ALLOW_RUN), true);
    }
    state.apply_peer_update(
        &stale,
        PeerUpdate::outcome("approved"),
        now + 10,
        &|| now + 10,
        true,
    );
    tick(&state, &peer, now + 10).await;
    state.close_budget_ledger(true).unwrap();
    drop(state);

    let state = start(&directory);
    assert_eq!(approve_again(&state, &next, now + 11)["decision"], "refuse");
    for (request, id) in pending.iter().filter(|(request, _)| *request != "ordinary") {
        assert_eq!(saved(&state, id).state, "abandoned", "{request}");
        assert_ne!(
            pending_id(&approve_again(&state, &run_step(request, 1), now + 11)),
            id
        );
    }
}
