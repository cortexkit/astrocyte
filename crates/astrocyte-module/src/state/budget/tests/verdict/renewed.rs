use super::*;

fn setup(placement: &str) -> SharedState {
    let state = test_state();
    limits(&state, json!({"overall":{"day_usd":20}}));
    state.reconcile_budget_at(NOW, zone("UTC"));
    let mut first = extension(placement, 1, "old");
    first["agent_id"] = json!("old-agent");
    assert_eq!(hold(&verdict(&state, first, NOW)), "old");
    assert_eq!(
        hold(&verdict(&state, extension("step", 1, "old"), NOW + 1)),
        "old"
    );
    assert!(state.flush_budget_mirror().unwrap());
    state
}

#[test]
fn budget_renewed_step_keeps_the_new_reservation_in_either_save_order() {
    // The original reservation's request ID sorts before "step" or after it.
    for id in ["a", "z"] {
        for renewed in ["old", "new"] {
            let state = setup(id);
            let later = NOW + 1 + HOLD_TIME;
            assert_eq!(
                hold(&verdict(&state, extension(id, 1, renewed), later)),
                renewed
            );
            assert_eq!(
                hold(&verdict(&state, extension("step", 2, "second"), later + 1)),
                "second"
            );
            let expected = state.with_budget_ledger(|ledger, _, _| ledger.holds.clone());
            assert!(state.flush_budget_mirror().unwrap());
            state.reload_budget().unwrap();
            state.with_budget_ledger(|ledger, _, _| {
                for name in [id, "step"] {
                    assert_eq!(
                        ledger.holds.by_increment(name),
                        expected.by_increment(name),
                        "{id} {renewed}"
                    );
                }
            });
            state.reconcile_budget_at(later + 2, zone("UTC"));
            assert_eq!(spent_today(&state, later + 2), [0, 3, 0]);
            assert_eq!(
                verdict(&state, request("too-much", 18), later + 2)["decision"],
                "refuse"
            );
        }
    }
}

#[test]
fn budget_renewed_step_moves_even_if_its_old_release_is_still_queued() {
    for id in ["a", "z"] {
        for flush in [false, true] {
            let state = setup(id);
            assert!(state.budget_release("old", NOW + 2));
            if flush {
                assert!(state.flush_budget_mirror().unwrap());
            }
            // The replacement exceeds the limit, so only the release needs saving.
            assert_eq!(
                verdict(&state, request(id, 21), NOW + 3)["decision"],
                "refuse"
            );
            // The caller has a different reservation now. Even a clock rollback
            // to the original grant time must not pin the step to its old parent.
            assert_eq!(
                hold(&verdict(&state, extension("other", 1, "second"), NOW + 1)),
                "second"
            );
            assert_eq!(
                hold(&verdict(&state, extension("step", 2, "second"), NOW + 1)),
                "second"
            );
            let expected = state.with_budget_ledger(|ledger, _, _| {
                ledger.holds.by_increment("step").unwrap().clone()
            });
            assert!(state.flush_budget_mirror().unwrap());
            state.reload_budget().unwrap();
            state.with_budget_ledger(|ledger, _, _| {
                assert_eq!(ledger.holds.by_increment("step"), Some(&expected));
                let old = ledger.holds.by_request(id).unwrap();
                assert!(old.is_released());
                assert!(old.original_estimate("step").is_none());
            });
        }
    }
}

#[test]
fn budget_renewed_placement_id_can_become_a_step_of_another_hold() {
    for id in ["a", "z"] {
        for flush in [false, true] {
            let state = setup(id);
            assert!(state.budget_release("old", NOW + 2));
            if flush {
                assert!(state.flush_budget_mirror().unwrap());
            }
            assert_eq!(
                verdict(&state, request(id, 21), NOW + 3)["decision"],
                "refuse"
            );
            assert_eq!(
                hold(&verdict(&state, extension("other", 1, "second"), NOW + 4)),
                "second"
            );
            assert_eq!(
                hold(&verdict(&state, extension(id, 2, "second"), NOW + 5)),
                "second"
            );
            let expected = state
                .with_budget_ledger(|ledger, _, _| ledger.holds.by_increment(id).unwrap().clone());
            assert!(state.flush_budget_mirror().unwrap());
            state.reload_budget().unwrap();
            state.with_budget_ledger(|ledger, _, _| {
                assert_eq!(ledger.holds.by_increment(id), Some(&expected));
                assert!(ledger.holds.by_hold_id("old").is_none());
                assert!(ledger.holds.by_increment("step").is_none());
            });
        }
    }
}

#[test]
fn budget_renewed_expired_step_keeps_both_reservations_consistent() {
    for id in ["a", "z"] {
        let state = setup(id);
        let later = NOW + 1 + HOLD_TIME;
        assert_eq!(
            hold(&verdict(&state, extension("step", 2, "second"), later)),
            "second"
        );
        let expected = state.with_budget_ledger(|ledger, _, _| ledger.holds.clone());
        assert!(expected
            .by_request(id)
            .unwrap()
            .original_estimate("step")
            .is_none());
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        state.with_budget_ledger(|ledger, _, _| {
            for name in ["step", id] {
                assert_eq!(
                    ledger.holds.by_increment(name),
                    expected.by_increment(name),
                    "{name}"
                );
            }
        });
    }
}

#[test]
fn budget_renewed_hold_id_cannot_be_reclaimed_by_a_queued_release() {
    for id in ["a", "z"] {
        let state = setup(id);
        assert!(state.budget_release("old", NOW + 2));
        assert_eq!(
            verdict(&state, request(id, 21), NOW + 3)["decision"],
            "refuse"
        );
        assert_eq!(
            hold(&verdict(&state, extension("taker", 3, "old"), NOW + 4)),
            "old"
        );
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        state.with_budget_ledger(|ledger, _, _| {
            assert!(ledger.holds.by_request(id).is_none());
            assert!(ledger.holds.by_increment("step").is_none());
            assert_eq!(
                ledger.holds.by_hold_id("old").unwrap().request_id(),
                "taker"
            );
        });
    }
}
