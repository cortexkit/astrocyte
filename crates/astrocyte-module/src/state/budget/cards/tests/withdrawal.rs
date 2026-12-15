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
    assert!(state.flush_budget_mirror().unwrap());
    tick(state, peer, NOW).await;
    assert!(state.flush_budget_mirror().unwrap());
}

#[tokio::test]
async fn budget_card_wait_reasks_keep_the_open_card_without_writes_or_peer_calls() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let params = search("example-search");
    let pending = ask(&state, &params, NOW);
    file(&state, &peer).await;
    let before = peer.0.lock().unwrap().calls.clone();
    for now in [NOW + 2_000, NOW + 4_000, NOW + 180_000] {
        assert_eq!(ask(&state, &params, now), pending);
        assert!(!state.flush_budget_mirror().unwrap());
    }
    let rows = peer.0.lock().unwrap();
    assert_eq!(rows.calls, before);
    assert_eq!(rows.filings.len(), 1);
    assert_eq!(rows.filings[0]["prompt"], "Your $1.00 daily limit is reached. This needs about $2.00 more. Allow once runs this search. If the agent has stopped waiting, it runs when the agent resumes it.");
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
async fn budget_card_wait_connector_wording_is_pinned_before_filing() {
    let state = test_state();
    prepare(&state, 1, 10);
    let peer = Fake::default();
    let mut params = search("example-connector");
    params["kind"] = json!("connector");
    let pending = ask(&state, &params, NOW);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    params["kind"] = json!("model");
    assert_eq!(ask(&state, &params, NOW + 2_000), pending);
    tick(&state, &peer, NOW + 2_000).await;
    let rows = peer.0.lock().unwrap();
    assert_eq!(rows.filings[0]["prompt"], "Your $1.00 daily limit is reached. This needs about $2.00 more. Allow once runs this call. If the agent has stopped waiting, it runs when the agent resumes it.");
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
            Capabilities {
                presence: true,
                no_answer: true,
            },
            state.pending_card_work(NOW),
            NOW,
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
