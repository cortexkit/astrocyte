use super::super::run_amount::{RunCheck, RunProjection};
use super::*;
use astrocyte_core::budget_holds::store::{CardParticipant, LimitKey};
use astrocyte_core::budget_holds::{
    HoldOwner, Increment, PlacementId, PlacementKind, PlacementTerms, RequestTerms, RunBinding,
    RunIdentity, RunSpender, SavedField,
};
use astrocyte_core::budget_hours::run_prices::AmountProof;

fn run() -> RunIdentity {
    RunIdentity {
        runner: RunSpender::Broca,
        run_id: "run".into(),
    }
}

fn limit() -> LimitKey {
    LimitKey {
        scope: "overall".into(),
        scope_id: "overall".into(),
        period_kind: "day".into(),
        period_start_ms: BudgetPeriods::at(NOW, zone("UTC").zone())
            .unwrap()
            .day
            .start_ms,
        limit_nanos: 100,
    }
}

fn placement(state: &SharedState, id: &str, at: i64, run: Option<RunIdentity>) -> PlacementId {
    state.with_budget_ledger(|ledger, _, _| {
        let hold = ledger
            .place_hold(
                id.into(),
                HoldOwner::default(),
                Increment {
                    request_id: id.into(),
                    estimated_nanos: 0,
                    credential_id: None,
                    granted_at_ms: at,
                },
            )
            .unwrap()
            .placement_id();
        let resets_at_ms = BudgetPeriods::at(NOW, zone("UTC").zone())
            .unwrap()
            .day
            .resets_at_ms;
        ledger.holds.set_terms(
            id,
            RequestTerms {
                placement: SavedField::Valid(PlacementTerms {
                    kind: PlacementKind::Model,
                    spender_module: if run.is_none() { "striatum" } else { "broca" }.into(),
                    strict: false,
                }),
                est_cost_nanos: Some(0),
                run_binding: run.map_or(SavedField::Absent, |run| {
                    SavedField::Valid(RunBinding {
                        run,
                        ordinal: 1,
                        limit: limit(),
                        counted_nanos: 0,
                        resets_at_ms,
                        newest_priced_ms: None,
                    })
                }),
                ..RequestTerms::default()
            },
        );
        ledger.stage_grant(id, id, at);
        hold
    })
}

fn write(state: &SharedState, update: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<()>) {
    state
        .ordered_write(|tx| {
            update(tx)
                .map(|()| ((), false))
                .map_err(|error| error.to_string())
        })
        .unwrap();
}

fn link(state: &SharedState, event: &str, id: &str) {
    write(state, |tx| {
        let key = tx.query_row(
            "SELECT event_key FROM usage_event WHERE event_id=?1",
            [event],
            |r| r.get(0),
        )?;
        store::save_link(tx, key, id, &HoldOwner::default(), NOW)
    });
}

fn project(
    state: &SharedState,
    target: Option<&PlacementId>,
    participants: Option<&[CardParticipant]>,
    total: i128,
) -> Result<RunProjection, AmountProof> {
    let budget = &state.0.budget;
    budget.project_run(
        &mut budget.published.write().unwrap(),
        RunCheck {
            run: &run(),
            limit: &limit(),
            participants,
            target,
            target_reserved: 0,
            step_nanos: 0,
            ordinary_total: total,
            now: NOW,
        },
    )
}

#[test]
fn budget_run_amount_notes_a_listed_but_uncovered_placement_and_uses_only_the_new_pass() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    let placement = placement(
        &state,
        "routing",
        NOW - astrocyte_core::budget_holds::IDLE_MS - 1,
        None,
    );
    let event = ingest(&state, "call", NOW, "metered_api");
    link(&state, &event, &placement.request_id);
    price_amount(&state, &event, 5);
    state.reconcile_budget_at(NOW, zone("UTC"));
    state.0.budget.signal.lock().unwrap().pending = false;
    assert_eq!(
        project(&state, Some(&placement), None, 5),
        Err(AmountProof::AwaitsPass)
    );
    assert!(state.0.budget.signal.lock().unwrap().pending);
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(
        project(&state, Some(&placement), None, 5),
        Ok(RunProjection {
            run_nanos: 5,
            adjusted_total: 5
        })
    );
    state.flush_budget_mirror().unwrap();
    drop(state);

    let state = leased_test_state(&directory);
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(
        project(&state, Some(&placement), None, 5),
        Err(AmountProof::AwaitsPass)
    );
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(
        project(&state, Some(&placement), None, 5)
            .unwrap()
            .run_nanos,
        5
    );
}

#[test]
fn budget_run_amount_withholds_proof_for_a_write_between_marks_and_snapshot() {
    for kind in ["link", "unlink", "owner stamp"] {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        state
            .0
            .budget
            .check_every_pass
            .store(false, std::sync::atomic::Ordering::Relaxed);
        let id = placement(&state, "request", NOW, Some(run()));
        let event = ingest(&state, "call", NOW, "metered_api");
        price_amount(&state, &event, 5);
        if kind != "link" {
            link(&state, &event, "request");
        }
        state.reconcile_budget_at(NOW, zone("UTC"));
        let writer = state.clone();
        state.pause_next_read_for_test(move |_| {
            if kind == "link" {
                link(&writer, &event, "request");
            } else {
                write(&writer, |tx| {
                    let statement = if kind == "unlink" {
                        "DELETE FROM budget_event_link WHERE event_id=(SELECT event_key FROM usage_event WHERE event_id=?1)"
                    } else {
                        "INSERT INTO budget_event_stamp(event_id,agent_id) SELECT event_key,'owner' FROM usage_event WHERE event_id=?1"
                    };
                    tx.execute(statement, [&event])?;
                    Ok(())
                });
            }
            writer.0.budget.signal.lock().unwrap().pending = false;
        });
        state.reconcile_budget_at(NOW, zone("UTC"));
        assert_eq!(
            state.budget_totals().unwrap().scopes[&Scope::Overall].day_nanos,
            5
        );
        assert_eq!(
            project(&state, Some(&id), None, 5),
            Err(AmountProof::AwaitsPass),
            "{kind}"
        );
        assert!(state.0.budget.signal.lock().unwrap().pending, "{kind}");
        state.reconcile_budget_at(NOW, zone("UTC"));
        let expected = if kind == "unlink" { 0 } else { 5 };
        assert_eq!(
            project(&state, Some(&id), None, 5).unwrap().run_nanos,
            expected
        );
    }
}

#[test]
fn budget_run_amount_withholds_proof_while_a_write_has_not_settled_or_marks_need_repair() {
    for (after_commit, repair) in [(false, false), (true, false), (true, true)] {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        let budget = &state.0.budget;
        budget
            .check_every_pass
            .store(false, std::sync::atomic::Ordering::Relaxed);
        let id = placement(&state, "request", NOW, Some(run()));
        let event = ingest(&state, "call", NOW, "metered_api");
        price_amount(&state, &event, 5);
        state.reconcile_budget_at(NOW, zone("UTC"));
        if repair {
            budget
                .fail_next_mark_read
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let reader = state.clone();
        let pending_id = id.clone();
        budget.mark_settlement_pause.lock().unwrap()[usize::from(after_commit)] =
            Some(Box::new(move || {
                reader.reconcile_budget_at(NOW, zone("UTC"));
                assert_eq!(
                    project(&reader, Some(&pending_id), None, 5),
                    Err(AmountProof::AwaitsPass)
                );
            }));
        link(&state, &event, "request");
        if repair {
            assert_eq!(
                project(&state, Some(&id), None, 5),
                Err(AmountProof::AwaitsPass)
            );
        }
        state.reconcile_budget_at(NOW, zone("UTC"));
        assert_eq!(project(&state, Some(&id), None, 5).unwrap().run_nanos, 5);
    }
}

#[test]
fn budget_run_amount_freezes_the_first_covered_join_across_reloads() {
    use astrocyte_core::budget_holds::store::{
        CardProof, CardTarget, ParticipantJoin, RunQuestion,
    };

    let state = test_state();
    state.0.desired.write().unwrap().config.spend_limits =
        serde_json::from_value(json!({"overall":{"day_usd":5},"at_limit":"card"})).unwrap();
    state.reconcile_budget_at(NOW - 10, zone("UTC"));
    state.publish_card_capabilities(Some(cards::tests::full_capabilities()));
    let reply = crate::ops::budget_verdict_for_module_with_clock(
        &state,
        &json!({"request_id":"first", "kind":"model", "est_cost_nanos":6_000_000_000_u64,
            "credential_id":"example-key"}),
        "broca",
        || NOW - 10,
    )
    .unwrap();
    let card_id = reply["card_id"].as_str().unwrap();
    let id = placement(&state, "joined", NOW - 5, None);
    let join = NOW - 2;
    // At the join the price read was unavailable. The first pass after
    // restart must use the original join time, not the time of that pass.
    state.with_budget_ledger(|ledger, _, _| {
        let mut card = ledger.cards()[card_id].clone();
        card.filing_request.as_mut().unwrap().run = SavedField::Valid(RunQuestion {
            run_id: run().run_id,
            computer: "00000000000000000000000000000001".into(),
            resets_at_ms: BudgetPeriods::at(NOW, zone("UTC").zone())
                .unwrap()
                .day
                .resets_at_ms,
            run_counted_nanos: 0,
            projected_nanos: 6_000_000_000,
            extra_nanos: 5_000_000_000,
            reusable: true,
        });
        card.proof = SavedField::Valid(CardProof {
            target: SavedField::Valid(CardTarget::New {
                highest_issued_incarnation: 0,
            }),
            participants: SavedField::Valid(vec![CardParticipant {
                placement: id.clone(),
                last_ordinal: 0,
                join: Some(ParticipantJoin {
                    joined_at_ms: join,
                    deduction_nanos: None,
                }),
            }]),
            ..CardProof::default()
        });
        assert!(!cards::damaged_saved_authority(&card));
        assert!(card.frozen_run_covers(10_000_000_000, 10_000_000_000));
        assert!(!card.frozen_run_covers(10_000_000_001, 10_000_000_001));
        ledger.stage_card(card, join);
    });
    let bill = |name, at, amount| {
        let event = ingest(&state, name, at, "metered_api");
        link(&state, &event, &id.request_id);
        price_amount(&state, &event, amount);
    };
    bill("before", join - 1, 6);
    bill("at-join", join, 4);
    let reload = || {
        state.flush_budget_mirror().unwrap();
        state.reload_budget_with_clock(|| NOW).unwrap();
    };
    let participants = || {
        state.with_budget_ledger(|ledger, _, _| {
            let card = &ledger.cards()[card_id];
            assert_eq!(card.state, "pending");
            card.proof
                .as_ref()
                .unwrap()
                .participants
                .as_ref()
                .unwrap()
                .clone()
        })
    };
    reload();
    state.reconcile_budget_at(NOW, zone("UTC"));
    let frozen = participants();
    assert_eq!(frozen[0].join.as_ref().unwrap().deduction_nanos, Some(6));
    assert_eq!(
        project(&state, None, Some(&frozen), 10).unwrap().run_nanos,
        4
    );
    reload();
    assert_eq!(participants(), frozen);
    bill("late", join - 1, 2);
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(participants(), frozen);
    assert_eq!(
        project(&state, None, Some(&frozen), 12).unwrap().run_nanos,
        6
    );
}

#[test]
fn budget_run_amount_loses_proof_for_a_disappeared_or_shared_placement() {
    let state = test_state();
    let old = placement(&state, "old", NOW, Some(run()));
    let mut other_run = run();
    other_run.run_id = "other".into();
    let shared = placement(&state, "shared", NOW, Some(other_run));
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(
        project(&state, Some(&shared), None, 0),
        Err(AmountProof::Lost)
    );
    state.with_budget_ledger(|ledger, _, _| {
        ledger.holds.remove(&old.request_id);
    });
    let replacement = placement(&state, "old", NOW, Some(run()));
    assert_ne!(replacement.incarnation, old.incarnation);
    let saved = [CardParticipant {
        placement: old,
        last_ordinal: 1,
        join: None,
    }];
    assert_eq!(
        project(&state, Some(&replacement), Some(&saved), 0),
        Err(AmountProof::Lost)
    );
}
