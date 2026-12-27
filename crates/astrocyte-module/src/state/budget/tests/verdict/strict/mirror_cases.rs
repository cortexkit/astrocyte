use super::*;
use astrocyte_core::budget_holds::{
    store::{CardProof, CardTarget, LimitKey, RunMark},
    RequestTerms, RunBinding, RunIdentity, RunSpender, SavedField,
};

#[test]
fn budget_strict_placement_cleanup_keeps_released_link_target() {
    for strict_original in [false, true] {
        let state = test_state();
        ask_at_limit(&state, NOW);
        let mut proposal = quote(100);
        proposal["agent_id"] = json!("agent");
        proposal["project_id"] = json!("project");
        if !strict_original {
            proposal.as_object_mut().unwrap().remove("strict_placement");
        }
        let first = routing(&state, &proposal, NOW);
        let id = hold(&first);
        if !strict_original {
            // Only the extension is run-bound; the placement is still unmarked.
            assert_eq!(
                hold(&verdict(&state, extension("step", 0, id), NOW + 1)),
                id
            );
            state.with_budget_ledger(|ledger, _, _| {
                ledger.holds.set_terms(
                    "step",
                    RequestTerms {
                        run_binding: SavedField::Valid(RunBinding {
                            run: RunIdentity {
                                runner: RunSpender::Broca,
                                run_id: "run".into(),
                            },
                            newest_priced_ms: None,
                            limit: LimitKey {
                                scope: "overall".into(),
                                scope_id: "overall".into(),
                                period_kind: "day".into(),
                                period_start_ms: NOW,
                                limit_nanos: 1_000_000_000,
                            },
                            counted_nanos: 0,
                            resets_at_ms: NOW + 86_400_000,
                            ordinal: 1,
                        }),
                        ..RequestTerms::default()
                    },
                );
            });
        }
        assert!(release(&state, id, NOW + 2));
        let original = placed(&state).unwrap();
        assert!(original.is_open(NOW + 3)); // The released hold still reserves during grace.
        assert!(original.is_released());
        assert!(state.flush_budget_mirror().unwrap());
        limits(&state, json!({}));
        for restart in [false, true] {
            if restart {
                state.reload_budget().unwrap();
            }
            let mut cleanup = request(ID, 0);
            cleanup["card"] = json!("never");
            assert_eq!(
                verdict(&state, cleanup, NOW + 3),
                json!({"decision":"allow"})
            );
            assert_eq!(placed(&state), Some(original.clone()));
            assert!(!state.flush_budget_mirror().unwrap());
        }
        linked(&state, "after-cleanup", "metered_api");
        state.with_conn(|conn| {
            let attribution: (String, String, String, i64) = conn.query_row(
                "SELECT agent_id,project_id,credential_id,incarnation FROM budget_event_link WHERE request_id=?1",
                [ID],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            ).unwrap();
            assert_eq!(attribution, ("agent".into(), "project".into(), "a".into(), original.incarnation()));
            Ok(())
        }).unwrap();
    }
}

#[test]
fn budget_strict_placement_keeps_later_card_beside_older_link() {
    let state = test_state();
    ask_at_limit(&state, OLD);
    let a = quote(100);
    let b = quote(2_000_000_000);
    let original = routing(&state, &a, OLD);
    linked(&state, "old-call", "subscription_included");
    assert!(state.flush_budget_mirror().unwrap());

    ask_at_limit(&state, NOW);
    let card_id = approve(&state, &b, NOW);
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.active_card(ID).unwrap().card_id, card_id);
        assert_eq!(
            ledger.holds.by_request(ID).unwrap().predecessor_summary(),
            &PredecessorSummary::None
        );
    });
    assert_mismatch(&state, &quote(2_000_000_001), NOW + 1);
    let new = routing(&state, &b, NOW + 1);
    assert_ne!(hold(&original), hold(&new));
    assert!(state.flush_budget_mirror().unwrap());

    // A delayed report retaining the old placement's incarnation cannot hide
    // the newer saved terms, even when it is committed after the replacement.
    let event = ingest(&state, "late-old-call", NOW, "metered_api");
    state.ordered_write(|tx| {
        tx.execute(
            "INSERT INTO budget_event_link(event_id,request_id,credential_id,linked_at_ms,incarnation)
             SELECT event_key,?2,'a',?3,(SELECT min(incarnation) FROM budget_event_link WHERE request_id=?2)
             FROM usage_event WHERE event_id=?1",
            params![event, ID, NOW],
        ).map_err(|error| error.to_string())?;
        Ok(((), true))
    }).unwrap();
    state.reload_budget().unwrap();
    assert_eq!(routing(&state, &b, NOW + 2), new);
    assert_eq!(
        placed(&state).unwrap().predecessor_summary(),
        &PredecessorSummary::None
    );
    assert!(!state.flush_budget_mirror().unwrap());
}

#[test]
fn budget_strict_placement_upkeep_keeps_outstanding_questions_and_their_holds() {
    let very_old = NOW - 75 * 86_400_000;
    for (run_marked, approved) in [(false, false), (false, true), (true, false), (true, true)] {
        let state = test_state();
        ask_at_limit(&state, very_old);
        let original = routing(&state, &quote(100), very_old);
        let snapshot = placed(&state).unwrap();
        assert!(state.flush_budget_mirror().unwrap());
        ask_at_limit(&state, NOW);
        let mut proposal = quote(2_000_000_000);
        if run_marked {
            proposal.as_object_mut().unwrap().remove("strict_placement");
            proposal["hold_id"] = json!(hold(&original));
            proposal["request_id"] = json!("step");
        }
        let pending = routing(&state, &proposal, NOW);
        assert_eq!(pending["decision"], "pending");
        let id = pending["card_id"].as_str().unwrap();
        state.with_budget_ledger(|ledger, _, _| {
            let mut card = ledger.cards()[id].clone();
            if approved {
                card.state = "approved".into();
                card.answered_at_ms = Some(NOW);
            }
            if run_marked {
                card.filing_request.as_mut().unwrap().spender_module = "broca".into();
                card.proof = SavedField::Valid(CardProof {
                    run_mark: SavedField::Valid(RunMark {
                        computer: "00000000000000000000000000000001".into(),
                        resets_at_ms: None,
                        run: RunIdentity {
                            runner: RunSpender::Broca,
                            run_id: "run".into(),
                        },
                    }),
                    target: SavedField::Valid(CardTarget::Existing {
                        placement: snapshot.placement_id(),
                        released_at_ms: None,
                    }),
                    ..CardProof::default()
                });
            }
            ledger.stage_card(card, NOW);
        });
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget_with_clock(|| NOW).unwrap();
        state.reconcile_budget_inner(NOW, Some(zone("UTC")), PRUNE);
        assert!(state.flush_budget_mirror().unwrap());
        state.reload_budget_with_clock(|| NOW).unwrap();
        assert_eq!(placed(&state), Some(snapshot.clone()));
        state.with_budget_ledger(|ledger, _, _| {
            let card = &ledger.cards()[id];
            assert_eq!(card.hold_request_id, ID);
            assert_eq!(card.state, if approved { "approved" } else { "pending" });
            assert!(card.names_run() || card.is_strict_placement());
        });

        // Release ends a question on the expired hold, not a new placement question.
        assert!(state.budget_release(hold(&original), NOW + 1));
        assert_eq!(state.flush_budget_mirror().unwrap(), run_marked);
        state.reload_budget_with_clock(|| NOW + 1).unwrap();
        assert_eq!(placed(&state), Some(snapshot));
        state.with_budget_ledger(|ledger, _, _| {
            let expected = match (run_marked, approved) {
                (true, _) => "abandoned",
                (false, true) => "approved",
                (false, false) => "pending",
            };
            assert_eq!(ledger.cards()[id].state, expected);
        });
    }
}
