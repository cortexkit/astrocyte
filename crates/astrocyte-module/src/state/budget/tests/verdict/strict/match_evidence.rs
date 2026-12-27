use super::*;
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
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_strict_placement_announced_link_wins_after_hold_pruned() {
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
    assert!(state.flush_budget_mirror().unwrap());
    state.reload_budget().unwrap();
    assert!(placed(&state).is_none());
    assert_mismatch(&state, &proposal, NOW);
    assert!(!state.flush_budget_mirror().unwrap());
}
