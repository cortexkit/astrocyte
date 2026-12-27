use super::*;

const NOW: i64 = FIRST_OF_MONTH;

fn languages() -> Capabilities {
    Capabilities {
        words: true,
        ..full_capabilities()
    }
}

fn new_question(state: &SharedState, capabilities: Capabilities) -> String {
    prepare(state, 1, 10);
    state.publish_card_capabilities(Some(capabilities));
    let reply = verdict(state, request("over", 2, None), NOW);
    assert!(state.flush_budget_mirror().unwrap());
    pending_id(&reply).to_owned()
}

async fn poll(state: &SharedState, peer: &Fake, capabilities: Capabilities) {
    state
        .poll_budget_cards(peer, capabilities, state.pending_card_work(|| NOW), || NOW)
        .await;
}

#[tokio::test]
async fn budget_words_lost_reply_keeps_one_card_after_restart_or_downgrade() {
    for (capabilities, answered) in [
        (languages(), false),
        (full_capabilities(), false),
        (languages(), true),
    ] {
        let home = tempfile::tempdir().unwrap();
        let state = leased_test_state(&home);
        let peer = Fake::default();
        let id = new_question(&state, languages());
        peer.0.lock().unwrap().lose_next_reply = true;
        poll(&state, &peer, languages()).await;
        let body = peer.0.lock().unwrap().filings[0].clone();
        assert_eq!(body["words"]["title"]["code"], "spending_limit");
        if answered {
            peer.answer(&id, "answered", Some(ALLOW), true);
        }
        // Crash before persisting even the fact that a request went out.
        drop(state);
        let state = leased_test_state(&home);
        prepare(&state, 1, 10);
        poll(&state, &peer, capabilities).await;
        state.with_budget_ledger(|ledger, _, _| {
            let card = &ledger.cards()[&id];
            assert_eq!(card.elicitation_id.as_deref(), Some("el_1"));
            assert_eq!(card.state, if answered { "approved" } else { "pending" });
            assert_eq!(filing(card).unwrap(), body);
        });
        assert_eq!(peer.0.lock().unwrap().filings.len(), 1);
    }
}

#[tokio::test]
async fn budget_words_unknown_submission_never_changes_format() {
    let state = test_state();
    let peer = Fake::default();
    let id = new_question(&state, languages());
    peer.0.lock().unwrap().lose_next_reply = true;
    poll(&state, &peer, languages()).await;
    assert!(state.flush_budget_mirror().unwrap());
    // Nothing reached Approvals. A change of capabilities isn't a rejection.
    peer.0.lock().unwrap().records.remove(&id);
    poll(&state, &peer, full_capabilities()).await;
    assert_eq!(peer.0.lock().unwrap().filings.len(), 1);
    poll(&state, &peer, languages()).await;
    let rows = peer.0.lock().unwrap();
    assert_eq!(rows.filings.len(), 2);
    assert!(rows.filings[0]["words"].is_object());
    assert_eq!(rows.filings[0], rows.filings[1]);
}

#[tokio::test]
async fn budget_words_fallback_waits_for_durable_english_and_never_readds_words() {
    for (original, at_send, rejected) in [
        (languages(), languages(), true),
        (languages(), full_capabilities(), false),
        (full_capabilities(), languages(), false),
    ] {
        let state = test_state();
        let peer = Fake::default();
        let id = new_question(&state, original);
        let expected = state.with_budget_ledger(|ledger, _, _| {
            let mut params = filing(&ledger.cards()[&id]).unwrap();
            params.as_object_mut().unwrap().remove("words");
            params
        });
        if original.words {
            peer.0.lock().unwrap().reject_words = rejected;
            poll(&state, &peer, at_send).await;
            assert!(state.pending_card_work(|| NOW).is_empty());
            assert_eq!(peer.0.lock().unwrap().filings.len(), usize::from(rejected));
            assert!(state.flush_budget_mirror().unwrap());
        }
        state.reload_budget().unwrap();
        poll(&state, &peer, languages()).await;
        let rows = peer.0.lock().unwrap();
        assert_eq!(rows.filings.len(), usize::from(rejected) + 1);
        assert_eq!(rows.filings.last(), Some(&expected));
        assert_eq!(rows.records.len(), 1);
    }
}
