use super::*;
use crate::state::budget::match_index::MatchState;
use astrocyte_core::budget_holds::RequestTerms;

#[test]
fn budget_strict_placement_nonmetered_link_needs_a_represented_original() {
    for keep_legacy in [false, true] {
        for restart in [false, true] {
            let state = test_state();
            ask_at_limit(&state, OLD);
            let original = routing(&state, &quote(100), OLD);
            state.with_budget_ledger(|ledger, _, _| {
                ledger.holds.set_terms(ID, RequestTerms::default());
                assert!(ledger.stage_hold(ID, OLD));
            });
            let event = linked(&state, "on-plan", "subscription_included");
            assert!(state.flush_budget_mirror().unwrap());
            if !keep_legacy {
                state.with_budget_ledger(|ledger, _, _| {
                    ledger.stage_prune(vec![ID.into()], 0, 0);
                });
                assert!(state.flush_budget_mirror().unwrap());
            }
            if restart {
                state.reload_budget().unwrap();
            }
            ask_at_limit(&state, NOW);
            let retry = quote(101);
            if keep_legacy {
                let old = placed(&state).unwrap();
                assert!(!old.is_open(NOW));
                assert!(old.placement_terms().unwrap().placement.is_absent());
                let new = routing(&state, &retry, NOW);
                assert_ne!(hold(&original), hold(&new));
                assert_eq!(placed(&state).unwrap().original_estimate(ID), Some(101));
            } else {
                assert_mismatch(&state, &retry, NOW);
                state.reconcile_budget_at(i64::MAX, zone("UTC"));
                assert_mismatch(&state, &retry, NOW);
                assert!(placed(&state).is_none());
                assert!(!state.flush_budget_mirror().unwrap());

                // An unrelated ID still takes the ordinary limit check.
                let mut new_id = retry;
                new_id["request_id"] = json!("unrelated");
                assert!(routing(&state, &new_id, NOW)["hold_id"].is_string());
            }
            state
                .with_conn(|conn| {
                    assert_eq!(
                        conn.query_row(
                            "SELECT l.request_id FROM budget_event_link l
                     JOIN usage_event e ON e.event_key = l.event_id WHERE e.event_id = ?1",
                            [&event],
                            |row| row.get::<_, String>(0),
                        )
                        .unwrap(),
                        ID
                    );
                    Ok(())
                })
                .unwrap();
        }
    }
}

#[test]
fn budget_strict_placement_metered_link_is_proof_without_a_reservation_amount() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    ask_at_limit(&state, OLD);
    let proposal = quote(100);
    let first = routing(&state, &proposal, OLD);
    let original = placed(&state).unwrap();
    assert!(state.flush_budget_mirror().unwrap());
    linked(&state, "without-measurement", "metered_api");
    drop(state);

    let state = leased_test_state(&directory);
    assert!(!state
        .0
        .budget
        .published
        .read()
        .unwrap()
        .matched
        .contains_key(ID));
    state.reconcile_budget_at(i64::MAX, zone("UTC"));
    assert_eq!(routing(&state, &proposal, NOW), first);
    assert_mismatch(&state, &quote(101), NOW);
    assert_eq!(placed(&state), Some(original));
    assert!(!state.flush_budget_mirror().unwrap());
    state.with_budget_ledger(|ledger, _, _| ledger.stage_prune(vec![ID.into()], 0, 0));
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert!(placed(&state).is_none());
    assert_mismatch(&state, &proposal, NOW);
    assert_mismatch(&state, &quote(101), NOW);
    let mut unrelated = quote(100);
    unrelated["request_id"] = json!("unrelated");
    assert_eq!(
        routing(&state, &unrelated, NOW),
        json!({"decision":"allow"})
    );
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_strict_placement_announced_link_wins_after_hold_pruned() {
    for unreadable in [false, true] {
        check_link_while_pruning(unreadable);
    }
}

fn check_link_while_pruning(unreadable: bool) {
    let state = test_state();
    ask_at_limit(&state, OLD);
    let proposal = quote(100);
    assert!(routing(&state, &proposal, OLD)["hold_id"].is_string());
    assert!(state.flush_budget_mirror().unwrap());
    ask_at_limit(&state, NOW);
    let outcome = EventRecordOutcome {
        event_id: ingest(&state, "link-in-flight", NOW, "metered_api"),
        disposition: RecordDisposition::Recorded,
        transitions_written: 0,
        quarantine_evidence_written: 0,
        waiting_for_target: false,
    };
    let observer = state.clone();
    state
        .0
        .budget
        .fail_next_mark_read
        .store(unreadable, std::sync::atomic::Ordering::Relaxed);
    state.0.budget.mark_settlement_pause.lock().unwrap()[1] = Some(Box::new(move || {
        assert!(placed(&observer).is_none());
        assert_mismatch(&observer, &quote(100), NOW);
    }));
    state
        .ordered_write(|tx| {
            state
                .link_budget_event(tx, &outcome, Some(ID), NOW)
                .map_err(|error| error.to_string())?;
            state.with_budget_ledger(|ledger, _, _| ledger.stage_prune(vec![ID.into()], 0, 0));
            assert!(placed(&state).is_none());
            assert_mismatch(&state, &proposal, NOW);
            Ok(((), true))
        })
        .unwrap();
    assert_mismatch(&state, &proposal, NOW);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert!(placed(&state).is_none());
    assert_mismatch(&state, &proposal, NOW);
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_strict_placement_uses_committed_evidence_during_a_first_bill_and_rollback() {
    for commit in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        ask_at_limit(&state, OLD);
        let original = routing(&state, &quote(100), OLD);
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget().unwrap();
        ask_at_limit(&state, NOW);
        let before = placed(&state).unwrap();
        let outcome = EventRecordOutcome {
            event_id: ingest(&state, "first-bill", NOW, "metered_api"),
            disposition: RecordDisposition::Recorded,
            transitions_written: 0,
            quarantine_evidence_written: 0,
            waiting_for_target: false,
        };
        let check_in_flight = |state: &SharedState| {
            assert_mismatch(state, &quote(101), NOW);
            let reply = routing(state, &quote(100), NOW);
            assert_eq!(reply["decision"], "refuse");
            assert_eq!(reply["limit"]["scope"], "overall");
            assert!(reply.get("card_id").is_none());
        };
        if commit {
            let observer = state.clone();
            state.0.budget.mark_settlement_pause.lock().unwrap()[1] = Some(Box::new(move || {
                check_in_flight(&observer);
            }));
        }
        let write: Result<(), String> = state.ordered_write(|tx| {
            state
                .link_budget_event(tx, &outcome, Some(ID), NOW)
                .map_err(|error| error.to_string())?;
            check_in_flight(&state);
            if commit {
                Ok(((), true))
            } else {
                Err("roll back first bill".into())
            }
        });
        assert_eq!(placed(&state), Some(before));
        assert!(!state.flush_budget_mirror().unwrap());
        if commit {
            write.unwrap();
            state.reconcile_budget_at(NOW, zone("UTC"));
            state.reload_budget().unwrap();
            assert_eq!(routing(&state, &quote(100), NOW), original);
            assert_mismatch(&state, &quote(101), NOW);
            assert!(!state.flush_budget_mirror().unwrap());
        } else {
            assert_eq!(write.unwrap_err(), "roll back first bill");
            let new = routing(&state, &quote(100), NOW);
            assert_ne!(hold(&original), hold(&new));
            assert!(state.flush_budget_mirror().unwrap());
            state.reload_budget().unwrap();
            assert_eq!(routing(&state, &quote(100), NOW + 1), new);
        }
    }
}

#[test]
fn budget_strict_placement_uses_a_later_metered_correction_without_a_price() {
    let state = test_state();
    ask_at_limit(&state, OLD);
    let grant = routing(&state, &quote(100), OLD);
    assert!(state.flush_budget_mirror().unwrap());
    let event = linked_with_measurements(
        &state,
        "becomes-metered",
        "subscription_included",
        json!([
            {"role":"input","unit":"token","kind":"billed","source":"fixture","quantity_units":1,"quantity_exponent":0}
        ]),
    );
    let unrelated = ingest(&state, "unrelated-old", OLD, "metered_api");
    state
        .ordered_write(|tx| {
            tx.execute(
                "INSERT INTO budget_event_link(event_id,request_id,linked_at_ms)
             SELECT event_key,'unrelated',1 FROM usage_event WHERE event_id=?1",
                [&unrelated],
            )
            .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    ask_at_limit(&state, NOW);
    dispatch(
        &state,
        OP_BASIS_CORRECT,
        json!({"event_id":event,
        "corrected_basis":"metered_api", "reason":"confirmed list billing"}),
    )
    .unwrap();
    let check = |refreshed| {
        let published = state.0.budget.published.read().unwrap();
        assert_eq!(published.matched.state(ID), MatchState::Matched);
        // The link is confirmed at commit, but the unpriced measurement only
        // enters reservation accounting at the next spending refresh.
        if refreshed {
            let amount = published.matched.get(ID).unwrap();
            assert_eq!(amount.priced_nanos, 0);
            assert_eq!(amount.earliest_unresolved_ms, Some(NOW));
        } else {
            assert!(!published.matched.contains_key(ID));
        }
        drop(published);
        assert_eq!(routing(&state, &quote(100), NOW), grant);
        assert_mismatch(&state, &quote(101), NOW);
    };
    check(false);
    state.reconcile_budget_at(NOW, zone("UTC"));
    check(true);
    state.reconcile_budget_inner(NOW, Some(zone("UTC")), PRUNE);
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    check(true);
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_strict_placement_keeps_a_link_committed_during_a_stale_pass() {
    for edit_zone in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        ask_at_limit(&state, OLD);
        let grant = routing(&state, &quote(100), OLD);
        assert!(state.flush_budget_mirror().unwrap());
        let hold = placed(&state).unwrap();
        crate::managed_settings::apply(
            &state,
            json!({"spend_limits":{
                "time_zone":"UTC", "overall":{"day_usd":1}
            }}),
        )
        .unwrap();
        state.reconcile_budget_inner(NOW, None, Upkeep::default());
        let writer = state.clone();
        state.pause_next_read_for_test(move |conn| {
            let count: i64 = conn
                .query_row("SELECT count(*) FROM budget_event_link", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(count, 0);
            linked(&writer, "arrives-during-pass", "metered_api");
            if edit_zone {
                crate::managed_settings::apply(
                    &writer,
                    json!({"spend_limits":{
                        "time_zone":"Europe/Madrid", "overall":{"day_usd":1}
                    }}),
                )
                .unwrap();
            }
        });
        state.reconcile_budget_inner(NOW, None, Upkeep::default());
        assert_eq!(
            state
                .0
                .budget
                .published
                .read()
                .unwrap()
                .matched
                .state("unrelated"),
            if edit_zone {
                MatchState::Unknown
            } else {
                MatchState::Unrecorded
            }
        );
        for reload in [false, true] {
            if reload {
                state.reload_budget().unwrap();
            }
            assert_eq!(routing(&state, &quote(100), NOW), grant);
            assert_mismatch(&state, &quote(101), NOW);
            assert_eq!(placed(&state), Some(hold.clone()));
            assert!(!state.flush_budget_mirror().unwrap());
        }
    }
}
