use super::*;
use crate::ops::{budget_verdict_for_module_with_clock, dispatch_budget_withdraw};

mod vectors;

const NOW: i64 = FIRST_OF_MONTH;
const OWNER: &str = "example-search-spender";
const OTHER: &str = "example-other-spender";

fn search(id: &str) -> Value {
    let mut params = request(id, 2, None);
    params["kind"] = json!("search");
    params
}

fn ask(state: &SharedState, params: &Value, now: i64) -> Value {
    budget_verdict_for_module_with_clock(state, params, OWNER, || now).unwrap()
}

async fn withdraw(state: &SharedState, peer: &impl ConsentPeer, id: &str, spender: &str) -> Value {
    let outcome = dispatch_budget_withdraw(json!({"request_id": id}), |id| async move {
        state
            .withdraw_card_using(&id, spender, peer, NOW + 10_000)
            .await
    })
    .await;
    let subc_client_rs::HandlerOutcome::Response(body) =
        crate::route_reply::from_dispatch("budget.withdraw", outcome)
    else {
        panic!("expected a served withdrawal result");
    };
    serde_json::from_slice(&body).unwrap()
}

async fn file(state: &SharedState, peer: &Fake) {
    flush_and_file(state, peer, NOW).await;
}

#[tokio::test]
async fn budget_card_wait_reasks_keep_the_open_card_without_writes_or_peer_calls() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let params = search("example-search");
    let pending = ask(&state, &params, NOW);
    let id = pending_id(&pending);
    assert!(pending.get("approval").is_none());
    file(&state, &peer).await;
    state.reload_budget().unwrap();
    let (before, elicitation_id) = {
        let rows = peer.0.lock().unwrap();
        (
            rows.calls.clone(),
            rows.records[id]["elicitation_id"].clone(),
        )
    };
    assert_eq!(elicitation_id, "el_1");
    let mut filed = pending.clone();
    filed["approval"] = json!({"elicitation_id":elicitation_id});
    for now in [NOW + 2_000, NOW + 4_000, NOW + 180_000] {
        assert_eq!(ask(&state, &params, now), filed);
        assert!(!state.flush_budget_mirror().unwrap());
    }
    let rows = peer.0.lock().unwrap();
    assert_eq!(rows.calls, before);
    assert_eq!(rows.filings.len(), 1);
    assert_eq!(rows.filings[0]["prompt"], "Your $1.00 daily limit has $1.00 left, counting reservations. This request could cost $2.00. “Allow once” runs this search if the program that requested it is still waiting. Otherwise, that program must resume the same search.");
}

#[tokio::test]
async fn budget_card_wait_search_without_a_fonso_names_the_requesting_program() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let mut params = search("example-script");
    params.as_object_mut().unwrap().remove("agent_id");
    assert_eq!(ask(&state, &params, NOW)["decision"], "pending");
    file(&state, &peer).await;
    let rows = peer.0.lock().unwrap();
    assert_eq!(rows.filings.len(), 1);
    let card = &rows.filings[0];
    assert!(card["scope"].get("agent_id").is_none());
    assert_eq!(card["prompt"], "Your $1.00 daily limit has $1.00 left, counting reservations. This request could cost $2.00. “Allow once” runs this search if the program that requested it is still waiting. Otherwise, that program must resume the same search.");
}

#[tokio::test]
async fn budget_card_wait_withdraw_checks_filing_principal_after_restart() {
    let temp = tempfile::tempdir().unwrap();
    let state = leased_test_state(&temp);
    prepare(&state, 1, 10);
    let peer = Fake::default();
    // The limit event belongs to another request. It cannot identify this card's owner.
    budget_verdict_for_module_with_clock(&state, &search("first"), OTHER, || NOW).unwrap();
    let params = search("example-search");
    let pending = ask(&state, &params, NOW);
    let id = pending_id(&pending);
    file(&state, &peer).await;
    drop(state);

    let state = leased_test_state(&temp);
    prepare(&state, 1, 10);
    let request_id = params["request_id"].as_str().unwrap();
    let before = peer.0.lock().unwrap().calls.len();
    assert_eq!(
        withdraw(&state, &peer, request_id, OTHER).await,
        json!({"result":{"withdrawn":false}})
    );
    assert_eq!(
        withdraw(&state, &peer, "example-unknown", OWNER).await,
        json!({"result":{"withdrawn":false}})
    );
    assert_eq!(peer.0.lock().unwrap().calls.len(), before);
    assert!(!state.flush_budget_mirror().unwrap());

    assert_eq!(
        withdraw(&state, &peer, request_id, OWNER).await,
        json!({"result":{"withdrawn":true}})
    );
    assert!(state.flush_budget_mirror().unwrap());
    assert_eq!(peer.0.lock().unwrap().records[id]["state"], "withdrawn");
    drop(state);

    let state = leased_test_state(&temp);
    prepare(&state, 1, 10);
    let before = peer.0.lock().unwrap().calls.len();
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.active_card(request_id).is_none());
        let settled = &ledger.cards()[id];
        assert_eq!(settled.answered_at_ms, Some(NOW + 10_000));
        assert!(settled.elicitation_id.is_some());
    });
    assert_eq!(
        withdraw(&state, &peer, request_id, OWNER).await,
        json!({"result":{"withdrawn":false}})
    );
    assert_eq!(peer.0.lock().unwrap().calls.len(), before);
    assert_ne!(pending_id(&ask(&state, &params, NOW + 12_000)), id);
}

#[tokio::test]
async fn budget_card_wait_withdraw_loses_to_an_answer_and_grants_the_same_request() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let params = search("example-search");
    let pending = ask(&state, &params, NOW);
    file(&state, &peer).await;
    peer.answer(pending_id(&pending), "answered", Some(ALLOW), true);
    assert_eq!(
        withdraw(&state, &peer, "example-search", OWNER).await,
        json!({"result":{"withdrawn":false}})
    );
    assert_eq!(
        peer.0.lock().unwrap().records[pending_id(&pending)]["answered_choice_id"],
        ALLOW
    );
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    let allow = ask(&state, &params, NOW + 12_000);
    assert_eq!(allow["decision"], "allow");
    assert_eq!(ask(&state, &params, NOW + 14_000), allow);
    state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger.holds.by_increment("example-search").unwrap();
        assert_eq!(
            hold.original_estimate("example-search"),
            Some(2 * ONE_DOLLAR)
        );
    });
}

/// Withdrawing the card of a later step leaves the run's reservation as it was. Only
/// `budget.release` gives that money back.
#[tokio::test]
async fn budget_card_wait_withdraw_of_a_later_step_keeps_the_reservation_until_the_release() {
    let state = test_state();
    prepare(&state, 5, 100);
    let peer = Fake::default();
    let run = ask(&state, &request("run", 1, None), NOW);
    let hold = run["hold_id"].as_str().unwrap();
    let pending = ask(&state, &request("run:step-2", 9, Some(hold)), NOW);
    file(&state, &peer).await;
    assert_eq!(
        withdraw(&state, &peer, "run", OWNER).await,
        json!({"result":{"withdrawn":false}}),
        "the run's own ID isn't the question's"
    );
    assert_eq!(
        withdraw(&state, &peer, "run:step-2", OWNER).await,
        json!({"result":{"withdrawn":true}})
    );
    assert_eq!(peer_state(&peer, pending_id(&pending)), "withdrawn");
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    let now = NOW + 20_000;
    let never = |id| {
        let mut params = request(id, 5, None);
        params["card"] = json!("never");
        params
    };
    assert_eq!(ask(&state, &never("before"), now)["decision"], "refuse");
    assert!(state.budget_release(hold, now));
    let later = now + 3 * 60_000;
    assert_eq!(ask(&state, &never("after"), later)["decision"], "allow");
}

#[tokio::test]
async fn budget_card_wait_poller_retires_a_withdrawn_card_without_latching_a_refusal() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let params = search("example-search");
    let pending = ask(&state, &params, NOW);
    file(&state, &peer).await;
    peer.answer(pending_id(&pending), "withdrawn", None, false);
    tick(&state, &peer, NOW + 10_000).await;
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    let fresh = ask(&state, &params, NOW + 12_000);
    assert_ne!(pending_id(&fresh), pending_id(&pending));
    assert!(fresh.get("approval").is_none());
}

#[tokio::test]
async fn budget_card_wait_withdraw_never_files_a_known_unsent_card() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    ask(&state, &search("example-search"), NOW);
    assert_eq!(
        withdraw(&state, &peer, "example-search", OWNER).await,
        json!({"result":{"withdrawn":true}})
    );
    assert!(state.flush_budget_mirror().unwrap());
    tick(&state, &peer, NOW + 12_000).await;
    assert!(peer.0.lock().unwrap().calls.is_empty());
}

#[tokio::test]
async fn budget_card_wait_search_wording_is_pinned_before_filing() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let mut params = search("example-search");
    let pending = ask(&state, &params, NOW);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    params["kind"] = json!("model");
    assert_eq!(ask(&state, &params, NOW + 2_000), pending);
    tick(&state, &peer, NOW + 2_000).await;
    let rows = peer.0.lock().unwrap();
    assert_eq!(rows.filings[0]["prompt"], "Your $1.00 daily limit has $1.00 left, counting reservations. This request could cost $2.00. “Allow once” runs this search if the program that requested it is still waiting. Otherwise, that program must resume the same search.");
}

/// No connector spender waits on its card, so a connector card makes no
/// promise to run later.
#[tokio::test]
async fn budget_card_wait_connector_card_keeps_the_plain_question() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let mut params = search("example-connector");
    params["kind"] = json!("connector");
    ask(&state, &params, NOW);
    file(&state, &peer).await;
    let rows = peer.0.lock().unwrap();
    assert_eq!(
        rows.filings[0]["prompt"],
        "Your $1.00 daily limit has $1.00 left, counting reservations. This request could cost $2.00. Allow it once?"
    );
}

#[tokio::test]
async fn budget_words_withdraw_after_a_lost_reply_never_files_a_second_question() {
    let temp = tempfile::tempdir().unwrap();
    let state = leased_test_state(&temp);
    prepare(&state, 1, 10);
    let capabilities = Capabilities {
        words: true,
        ..full_capabilities()
    };
    state.publish_card_capabilities(Some(capabilities));
    let peer = Fake::default();
    let pending = ask(&state, &search("example-search"), NOW);
    peer.0.lock().unwrap().lose_next_reply = true;
    assert!(state.flush_budget_mirror().unwrap());
    state
        .poll_budget_cards(&peer, capabilities, state.pending_card_work(|| NOW), || NOW)
        .await;
    drop(state);
    let state = leased_test_state(&temp);
    prepare(&state, 1, 10);
    assert_eq!(
        withdraw(&state, &peer, "example-search", OWNER).await,
        json!({"result":{"withdrawn":true}})
    );
    let rows = peer.0.lock().unwrap();
    assert_eq!(rows.filings.len(), 1);
    assert!(rows.filings[0]["words"].is_object());
    assert_eq!(rows.records[pending_id(&pending)]["state"], "withdrawn");
}

#[tokio::test]
async fn budget_card_wait_withdraw_recovers_a_filing_that_lost_its_reply_after_restart() {
    let temp = tempfile::tempdir().unwrap();
    let state = leased_test_state(&temp);
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let pending = ask(&state, &search("example-search"), NOW);
    peer.0.lock().unwrap().lose_next_reply = true;
    file(&state, &peer).await;
    drop(state);

    let state = leased_test_state(&temp);
    prepare(&state, 1, 10);
    assert_eq!(
        withdraw(&state, &peer, "example-search", OWNER).await,
        json!({"result":{"withdrawn":true}})
    );
    let rows = peer.0.lock().unwrap();
    assert_eq!(rows.records.len(), 1);
    assert_eq!(rows.records[pending_id(&pending)]["state"], "withdrawn");
    assert_eq!(rows.filings[0], rows.filings[1]);
}

#[tokio::test]
async fn budget_card_wait_withdraw_recovers_an_answer_without_refiling() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let params = search("example-search");
    let pending = ask(&state, &params, NOW);
    peer.0.lock().unwrap().lose_next_reply = true;
    file(&state, &peer).await;
    state.reload_budget().unwrap();
    peer.answer(pending_id(&pending), "answered", Some(ALLOW), true);
    assert_eq!(
        withdraw(&state, &peer, "example-search", OWNER).await,
        json!({"result":{"withdrawn":false}})
    );
    assert_eq!(ask(&state, &params, NOW + 12_000)["decision"], "allow");
    assert_eq!(peer.0.lock().unwrap().filings.len(), 1);
}

#[tokio::test]
async fn budget_card_wait_withdraw_retires_a_filing_accepted_while_it_waits() {
    struct PausedPeer {
        fake: Fake,
        accepted: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    impl ConsentPeer for PausedPeer {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, Unavailable> {
            let reply = self.fake.call(method, params).await;
            if method == "consent.request" {
                self.accepted.notify_one();
                self.release.notified().await;
            }
            reply
        }
    }

    let state = test_state();
    prepare(&state, 1, 10);
    let peer = PausedPeer {
        fake: Fake::default(),
        accepted: Default::default(),
        release: Default::default(),
    };
    let pending = ask(&state, &search("example-search"), NOW);
    assert!(state.flush_budget_mirror().unwrap());
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let polling = state.poll_budget_cards(
            &peer,
            full_capabilities(),
            state.pending_card_work(|| NOW),
            || NOW,
        );
        let cancel = async {
            peer.accepted.notified().await;
            let cancel = withdraw(&state, &peer, "example-search", OWNER);
            tokio::pin!(cancel);
            // Poll the cancellation until it has tried to take the gate. While
            // consent.request is blocked, cancellation must not have a result.
            std::future::poll_fn(|cx| {
                use std::future::Future;
                assert!(cancel.as_mut().poll(cx).is_pending());
                peer.release.notify_one();
                std::task::Poll::Ready(())
            })
            .await;
            cancel.await
        };
        let ((), cancelled) = tokio::join!(polling, cancel);
        assert_eq!(cancelled, json!({"result":{"withdrawn":true}}));
    })
    .await
    .unwrap();
    let rows = peer.fake.0.lock().unwrap();
    assert_eq!(rows.filings.len(), 1);
    assert_eq!(rows.records[pending_id(&pending)]["state"], "withdrawn");
}

/// Cingulate's recorded `consent.withdraw` exchanges for a Spending Tracker
/// card (tag `consent-requester-astrocyte-withdraw-v1`, pinned verbatim with
/// its SHA256SUMS). The recording files the `rule-ask` media card, so the
/// replay gives the Tracker's card that card's requester ref and presence
/// rule. Every reply byte is Cingulate's.
#[tokio::test]
async fn budget_card_wait_withdraw_replays_cingulate_recorded_replies() {
    const DIR: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test-vectors/cingulate-withdraw-v1/"
    );
    let read = |name: &str| std::fs::read(format!("{DIR}{name}")).unwrap();
    let sums = String::from_utf8(read("SHA256SUMS")).unwrap();
    assert_eq!(sums.lines().count(), 24);
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        use sha2::{Digest, Sha256};
        let actual = format!("{:x}", Sha256::digest(read(name)));
        assert_eq!(actual, digest, "{name} changed since it was recorded");
    }

    struct Recorded(Vec<u8>);
    impl ConsentPeer for Recorded {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, Unavailable> {
            assert_eq!(method, "consent.withdraw");
            assert_eq!(params, json!({"elicitation_id": "el_1"}));
            Ok(self.0.clone())
        }
    }

    let state = test_state();
    prepare(&state, 1, 10);
    let pending = ask(&state, &search("example-search"), NOW);
    let mut card =
        state.with_budget_ledger(|ledger, _, _| ledger.cards()[pending_id(&pending)].clone());
    card.card_id = "example-card".into();
    card.require_presence = false;
    let request: Value =
        serde_json::from_slice(&read("withdraw-pending-withdraw-request.json")).unwrap();
    assert_eq!(request["method"], "consent.withdraw");

    // Withdrawn while pending: this withdraw settled the card.
    let peer = Recorded(read("withdraw-pending-withdraw-reply.json"));
    let withdrawn = super::super::withdrawal::withdraw_peer_card(&peer, &card, "el_1").await;
    assert!(matches!(withdrawn, Ok((update, true)) if update.outcome == Some("abandoned")));

    // The phone answered first: the answer stands and nothing was withdrawn.
    let peer = Recorded(read("answered-then-withdraw-withdraw-reply.json"));
    let answered = super::super::withdrawal::withdraw_peer_card(&peer, &card, "el_1").await;
    assert!(matches!(answered, Ok((update, false)) if update.outcome == Some("approved")));

    // A second withdraw returns the same withdrawn record. The Tracker never
    // sends it: a card it already holds as withdrawn answers `false` locally
    // (`budget_card_wait_withdraw_checks_filing_principal_after_restart`).
    assert_eq!(
        read("withdraw-twice-withdraw-again-reply.json"),
        read("withdraw-twice-withdraw-reply.json")
    );

    // An id Cingulate doesn't hold for this requester is a missing card.
    let refusal: Value =
        serde_json::from_slice(&read("withdraw-unknown-withdraw-refusal.json")).unwrap();
    assert!(is_missing_card(refusal["code"].as_str().unwrap()));
}

fn peer_state(peer: &Fake, card: &str) -> Value {
    peer.0.lock().unwrap().records[card]["state"].clone()
}

#[tokio::test]
async fn budget_card_startup_recovers_an_interrupted_settings_change() {
    let temp = tempfile::tempdir().unwrap();
    let state = leased_test_state(&temp);
    prepare(&state, 5, 100);
    let peer = Fake::default();
    let pending = verdict(&state, request("over", 9, None), NOW);
    let id = pending_id(&pending);
    file(&state, &peer).await;
    crate::managed_settings::apply(
        &state,
        json!({"spend_limits":{
            "overall":{"day_usd":50},"at_limit":"card"
        }}),
    )
    .unwrap();
    // Simulate a restart after saving the raised limit but before flushing
    // the corresponding change to the unanswered card.
    drop(state);
    let state = leased_test_state(&temp);
    state.with_budget_ledger(|ledger, _, _| assert_eq!(ledger.cards()[id].state, "pending"));
    crate::hydrate_startup(&state);
    state.with_budget_ledger(|ledger, _, _| assert_eq!(ledger.cards()[id].state, "pending"));
    state.acknowledge_module_hello();
    state.with_budget_ledger(|ledger, _, _| assert_eq!(ledger.cards()[id].state, "abandoned"));
}

#[tokio::test]
async fn budget_card_settings_change_retires_only_the_question_that_changed() {
    let state = test_state();
    prepare(&state, 5, 100);
    let step = request("same-day", 9, None);
    let pending = verdict(&state, step.clone(), NOW);
    let id = pending_id(&pending);
    let peer = Fake::default();
    flush_and_file(&state, &peer, NOW).await;
    state.reload_budget().unwrap();

    limits(&state, 5, 200);
    state.retire_changed_questions(&state.desired_config().spend_limits, NOW + 1);
    assert_eq!(pending_id(&verdict(&state, step.clone(), NOW + 1)), id);
    assert!(state.cards_to_take_back(NOW + 1).is_empty());

    limits(&state, 50, 200);
    state.retire_changed_questions(&state.desired_config().spend_limits, NOW + 2);
    assert_eq!(state.cards_to_take_back(NOW + 2).len(), 1);
    assert_eq!(verdict(&state, step, NOW + 2)["decision"], "allow");
}

/// A withdrawal must reach Approvals even if it is offline or the Tracker
/// restarts between retiring the question and sending the withdrawal.
#[tokio::test]
async fn budget_card_that_no_longer_matters_is_taken_back() {
    let day = 24 * 60 * 60 * 1_000;
    let noon = NOW + day / 2;
    for reason in ["raised", "removed", "refuse", "released", "midnight"] {
        let temp = tempfile::tempdir().unwrap();
        let state = leased_test_state(&temp);
        prepare(&state, 5, 100);
        let peer = Fake::default();
        let run = verdict(&state, request("run", 1, None), noon);
        let hold = run["hold_id"].as_str().unwrap();
        let step = request("run:step-1", 9, Some(hold));
        let pending = verdict(&state, step.clone(), noon);
        let card = pending_id(&pending).to_owned();
        flush_and_file(&state, &peer, noon).await;
        assert_eq!(peer_state(&peer, &card), "pending");

        let mut now = noon + 60_000;
        match reason {
            "raised" | "removed" => {
                let mut config = state.desired_config();
                let day = if reason == "raised" {
                    json!({"day_usd":50})
                } else {
                    json!({})
                };
                config.spend_limits = serde_json::from_value(json!({
                    "at_limit":"card", "overall":day
                }))
                .unwrap();
                state.publish_desired(config, state.desired_generation());
                assert_eq!(verdict(&state, step, now)["decision"], "allow");
            }
            "refuse" => {
                let mut config = state.desired_config();
                config.spend_limits.at_limit = AtLimit::Refuse;
                state.publish_desired(config, state.desired_generation());
                assert_eq!(verdict(&state, step, now)["decision"], "refuse");
            }
            "released" => assert!(state.budget_release(hold, now)),
            _ => now = NOW + day - 1_000,
        }
        if reason == "midnight" {
            tick(&state, &peer, now).await;
            assert_eq!(peer_state(&peer, &card), "pending", "the day isn't over");
            now += 2_000;
            tick(&state, &peer, now).await;
        }
        // Out of reach once, and started again.
        assert!(state.flush_budget_mirror().unwrap(), "{reason}");
        assert!(state.cards_to_take_back(now).len() <= 1);
        state.reload_budget().unwrap();
        tick(&state, &peer, now).await;
        assert_eq!(peer_state(&peer, &card), "withdrawn", "{reason}");
        let calls = peer.0.lock().unwrap().calls.len();
        tick(&state, &peer, now + 2_000).await;
        assert_eq!(peer.0.lock().unwrap().calls.len(), calls, "{reason}: once");
        state.flush_budget_mirror().unwrap();
        state.reload_budget().unwrap();
        assert!(state.cards_to_take_back(now).is_empty(), "{reason}");
    }
}

/// An approval that was used is over, and so is a card that Approvals has let
/// expire: neither is asked about again.
#[tokio::test]
async fn budget_card_that_was_answered_or_expired_is_not_taken_back() {
    let state = test_state();
    prepare(&state, 1, 10);
    let pending = verdict(&state, request("used", 2, None), NOW);
    approve_once(&state, pending_id(&pending), NOW).await;
    let granted = verdict(&state, request("used", 2, None), NOW);
    assert_eq!(granted["decision"], "allow");
    assert!(state.cards_to_take_back(NOW).is_empty());

    let peer = Fake::default();
    let pending = verdict(&state, request("old", 2, None), NOW);
    let card = pending_id(&pending).to_owned();
    file(&state, &peer).await;
    limits(&state, 50, 100);
    state.retire_changed_questions(&state.desired_config().spend_limits, NOW);
    assert_eq!(
        verdict(&state, request("old", 2, None), NOW)["decision"],
        "allow"
    );
    assert_eq!(
        state.cards_to_take_back(NOW + CARD_LIFETIME_MS - 1).len(),
        1
    );
    assert!(state.cards_to_take_back(NOW + CARD_LIFETIME_MS).is_empty());
    assert_eq!(peer_state(&peer, &card), "pending");
}
