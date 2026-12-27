use super::*;

const HOME: &str = "00000000000000000000000000000001";
const AWAY: &str = "00000000000000000000000000000002";

fn restart(dir: &tempfile::TempDir) -> SharedState {
    let state = leased_test_state(dir);
    // Reload checks the saved question against the active limit and calendar.
    prepare(&state, 5, 100);
    state
        .reload_budget_with_clock(|| FIRST_OF_MONTH + 10)
        .unwrap();
    state
}

#[tokio::test]
async fn copy_restore_a_run_card_can_precede_the_first_computer_history_write() {
    for history in [true, false] {
        for owner in [HOME, AWAY] {
            let dir = tempfile::tempdir().unwrap();
            let state = restart(&dir);
            state.identify_budget_computer_from_hello_at(Some(HOME), FIRST_OF_MONTH);
            if history {
                state.save_fleet_totals(FIRST_OF_MONTH).unwrap();
            }
            let mut cards = Vec::new();
            for name in ["open", "answered", "used", "withdrawal"] {
                let mut card = example(700 * CENT, 8 * CENT, 100 * CENT, true);
                card.card_id = name.to_owned();
                card.request_id = name.to_owned();
                card.hold_request_id = name.to_owned();
                card.elicitation_id = Some(format!("el_{name}"));
                card.sent_state = "sent".into();
                card.filing_request
                    .as_mut()
                    .unwrap()
                    .run
                    .as_mut()
                    .unwrap()
                    .run_id = name.into();
                card.proof = SavedField::Valid(CardProof {
                    target: SavedField::Valid(CardTarget::New {
                        highest_issued_incarnation: 0,
                    }),
                    ..CardProof::default()
                });
                if matches!(name, "answered" | "used") {
                    card.state = "approved".into();
                    card.answered_at_ms = Some(FIRST_OF_MONTH + 2);
                }
                if name == "used" {
                    card.proof.as_mut().unwrap().first_use = SavedField::Valid(FirstUse {
                        used_at_ms: FIRST_OF_MONTH + 3,
                    });
                }
                if name == "withdrawal" {
                    card.state = "abandoned".into();
                }
                assert!(!damaged_saved_authority(&card));
                state.with_budget_ledger(|ledger, _, _| {
                    ledger.stage_card(card.clone(), FIRST_OF_MONTH + 4)
                });
                cards.push(card);
            }
            assert!(state.flush_budget_mirror().unwrap());
            state.close_budget_ledger(true).unwrap();
            drop(state);

            let state = restart(&dir);
            state.with_budget_ledger(|ledger, _, _| {
                for card in &cards {
                    assert_eq!(&ledger.cards()[&card.card_id], card);
                }
            });
            let peer = Fake::default();
            tick(&state, &peer, FIRST_OF_MONTH + 10).await;
            assert!(!state
                .withdraw_card_using("open", "broca", &peer, FIRST_OF_MONTH + 10)
                .await
                .unwrap());
            assert!(peer.0.lock().unwrap().calls.is_empty());
            state.identify_budget_computer_from_hello_at(Some(owner), FIRST_OF_MONTH + 10);
            if owner == HOME {
                assert_eq!(
                    state.pending_card_work(|| FIRST_OF_MONTH + 10),
                    [cards[0].clone()]
                );
                assert_eq!(
                    state.cards_to_take_back(FIRST_OF_MONTH + 10),
                    [cards[3].clone()]
                );
                assert!(!state.flush_budget_mirror().unwrap());
                continue;
            }
            assert!(state.pending_card_work(|| FIRST_OF_MONTH + 10).is_empty());
            let to_withdraw = state.cards_to_take_back(FIRST_OF_MONTH + 10);
            assert!(
                to_withdraw.is_empty(),
                "history={history}, foreign withdrawals: {:?}",
                to_withdraw.iter().map(|c| &c.card_id).collect::<Vec<_>>()
            );
            assert!(state.flush_budget_mirror().unwrap());
            drop(state);
            let state = restart(&dir);
            state.with_budget_ledger(|ledger, _, _| {
                for card in &cards {
                    let loaded = &ledger.cards()[&card.card_id];
                    assert_eq!(loaded.state, "abandoned");
                    assert_eq!(loaded.elicitation_id, None);
                    assert_eq!(loaded.answered_at_ms, card.answered_at_ms);
                    assert_eq!(loaded.first_use(), card.first_use());
                    assert!(ledger
                        .cards_for_run(&card.named_run().unwrap().0)
                        .next()
                        .is_none());
                }
            });
        }
    }
}
