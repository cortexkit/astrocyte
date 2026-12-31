use super::*;
use astrocyte_core::budget_holds::{
    store::{CardContext, CardFilingRequest, CardProof, CardTarget},
    RequestTerms, SavedField,
};

#[derive(Clone, Copy)]
enum Stage {
    Queued,
    InFlight,
    Saved,
}

fn place_request(state: &SharedState, request: &str, id: &str, now: i64) {
    state.with_budget_ledger(|ledger, _, _| {
        ledger
            .place_hold(id.into(), owner(), grant(request, now))
            .unwrap();
        assert!(ledger.stage_hold(request, now));
    });
}

fn reject_inserts(state: &SharedState, request: &str) {
    state
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "CREATE TRIGGER reject_test_hold BEFORE INSERT ON budget_hold
             WHEN NEW.request_id='{request}' BEGIN SELECT RAISE(ABORT,'hold rejected'); END;"
            ))
            .map_err(|error| error.to_string())
        })
        .unwrap();
}

fn allow_inserts(state: &SharedState) {
    state
        .with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER reject_test_hold")
                .map_err(|error| error.to_string())
        })
        .unwrap();
}

fn prepare_other_owner(
    state: &SharedState,
    a: &str,
    stage: Stage,
    old_id: bool,
    approved: bool,
) -> BudgetCard {
    if old_id {
        place_request(state, a, "h0", NOW);
        state.with_budget_ledger(|ledger, _, _| {
            ledger
                .holds
                .extend("h0", grant("old-step", NOW + 1))
                .unwrap();
            assert!(ledger.stage_hold(a, NOW + 1));
        });
        assert!(state.budget_release("h0", NOW + 2));
        assert!(state.flush_budget_mirror().unwrap());
        state.with_budget_ledger(|ledger, _, _| ledger.holds.forget_released(a));
    }
    place_request(state, a, HOLD, NOW + 3);
    assert!(state.budget_release(HOLD, NOW + 4));
    let mut replacement = card(NOW + 5);
    replacement.request_id = a.into();
    replacement.hold_request_id = a.into();
    if approved {
        replacement.state = "approved".into();
        replacement.answered_at_ms = Some(NOW + 6);
    }
    state.with_budget_ledger(|ledger, _, _| {
        ledger.holds.forget_released(a);
        assert!(ledger.holds.by_request(a).is_none());
        ledger.stage_card(replacement.clone(), NOW + 6);
    });
    match stage {
        Stage::Queued => {}
        Stage::InFlight => {
            reject_inserts(state, a);
            assert!(state
                .flush_budget_mirror()
                .unwrap_err()
                .contains("hold rejected"));
            allow_inserts(state);
        }
        Stage::Saved => assert!(state.flush_budget_mirror().unwrap()),
    }
    replacement
}

fn assert_reloaded(state: &SharedState, a: &str, replacement: &BudgetCard, taker_id: Option<&str>) {
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, _, _| {
        assert!(ledger.holds.by_request(a).is_none());
        assert!(ledger.holds.by_hold_id("h0").is_none());
        assert!(ledger.holds.by_increment("old-step").is_none());
        assert_eq!(
            ledger
                .holds
                .by_request("taker")
                .map(astrocyte_core::budget_holds::Hold::hold_id),
            taker_id
        );
        assert_eq!(
            ledger
                .holds
                .by_hold_id(HOLD)
                .map(astrocyte_core::budget_holds::Hold::request_id),
            (taker_id == Some(HOLD)).then_some("taker")
        );
        assert_eq!(ledger.cards().get(&replacement.card_id), Some(replacement));
    });
}

#[test]
fn budget_placement_taken_hold_id_reloads_with_new_owner_in_all_mirror_orders() {
    for (stage, old_id, a) in [
        (Stage::Queued, false, "a"),
        (Stage::Queued, false, "z"),
        (Stage::Queued, true, "a"),
        (Stage::Queued, true, "z"),
        (Stage::InFlight, true, "z"),
        (Stage::Saved, false, "a"),
    ] {
        for approved in [false, true] {
            let state = test_state();
            let b = prepare_other_owner(&state, a, stage, old_id, approved);
            place_request(&state, "taker", HOLD, NOW + 7);
            while state.flush_budget_mirror().unwrap() {}
            assert_reloaded(&state, a, &b, Some(HOLD));
            assert!(state.budget_release(HOLD, NOW + 8));
            assert!(state.flush_budget_mirror().unwrap());
            assert_reloaded(&state, a, &b, Some(HOLD));
            state.with_budget_ledger(|ledger, _, _| {
                assert!(ledger.holds.by_hold_id(HOLD).unwrap().is_released());
            });
        }
    }
}

#[test]
fn budget_placement_displacement_survives_taker_replacement_prune_and_retry() {
    for (stage, old_id, a) in [(Stage::Queued, true, "z"), (Stage::Saved, false, "a")] {
        for approved in [false, true] {
            let state = test_state();
            let b = prepare_other_owner(&state, a, stage, old_id, approved);
            place_request(&state, "taker", HOLD, NOW + 7);
            assert!(state.budget_release(HOLD, NOW + 8));
            state.with_budget_ledger(|ledger, _, _| ledger.holds.forget_released("taker"));
            place_request(&state, "taker", "h2", NOW + 9);
            reject_inserts(&state, "taker");
            assert!(state
                .flush_budget_mirror()
                .unwrap_err()
                .contains("hold rejected"));
            state
                .with_conn(|conn| {
                    let saved = store::load_holds(conn).unwrap();
                    assert!(saved.by_request("taker").is_none());
                    assert!(saved.by_request(a).is_some());
                    Ok(())
                })
                .unwrap();
            allow_inserts(&state);
            assert!(state.flush_budget_mirror().unwrap());
            assert_reloaded(&state, a, &b, Some("h2"));
            assert!(!state.budget_release(HOLD, NOW + 10));
            assert_reloaded(&state, a, &b, Some("h2"));
        }
    }

    let state = test_state();
    let b = prepare_other_owner(&state, "a", Stage::Saved, false, false);
    state.reload_budget().unwrap();
    state.with_budget_ledger(|ledger, _, _| ledger.holds.forget_released("a"));
    assert!(!state.flush_budget_mirror().unwrap());
    // Not reusing the ID leaves A's saved row where a late report can find it.
    state
        .with_conn(|conn| {
            assert_eq!(
                store::load_holds(conn)
                    .unwrap()
                    .by_hold_id(HOLD)
                    .unwrap()
                    .request_id(),
                "a"
            );
            Ok(())
        })
        .unwrap();
    place_request(&state, "taker", HOLD, NOW + 7);
    state.with_budget_ledger(|ledger, _, _| ledger.stage_prune(vec!["taker".into()], NOW, NOW));
    assert!(state.flush_budget_mirror().unwrap());
    assert_reloaded(&state, "a", &b, None);
    assert!(!state.budget_release(HOLD, NOW + 10));
}

#[test]
fn budget_placement_clock_rollback_still_allocates_above_saved_links_and_cards() {
    for (stamp, next) in [(12, 24), (77, 78)] {
        let state = test_state();
        place_request(&state, RUN, HOLD, NOW);
        let event = pushed(&state, "next-incarnation", RUN);
        let mut question = card(NOW);
        question.request_id = "new-question".into();
        question.hold_request_id.clone_from(&question.request_id);
        question.proof = SavedField::Valid(CardProof {
            target: SavedField::Valid(CardTarget::New {
                highest_issued_incarnation: stamp,
            }),
            ..CardProof::default()
        });
        state.with_budget_ledger(|ledger, _, _| ledger.stage_card(question, NOW));
        assert!(state.flush_budget_mirror().unwrap());
        state.with_conn(|conn| {
            let linked: i64 = conn.query_row(
                "SELECT incarnation FROM budget_event_link JOIN usage_event ON event_key=budget_event_link.event_id WHERE usage_event.event_id=?1",
                [&event], |row| row.get(0),
            ).unwrap();
            assert_eq!(linked, 1);
            conn.execute("UPDATE budget_event_link SET incarnation=23", []).unwrap();
            Ok(())
        }).unwrap();
        state.reload_budget().unwrap();
        place_request(&state, "other", "other-hold", NOW - 1);
        state.with_budget_ledger(|ledger, _, _| {
            assert_eq!(
                ledger.holds.by_request("other").unwrap().incarnation(),
                next
            );
        });
    }
}

#[test]
fn budget_placement_damaged_card_proof_is_abandoned_without_losing_withdrawal_evidence() {
    for (path, value, media) in [
        ("$.filing_request.run", "null", false),
        ("$.filing_request.run", r#"{"run_id":"broken"}"#, true),
        (
            "$.proof.run_mark",
            r#"{"computer":"not-a-machine","run":{"runner":"broca","run_id":"run"}}"#,
            false,
        ),
        ("$.proof.run_mark", r#"{"computer":"only-one-field"}"#, true),
        ("$.proof.first_use", r#"{"used_at_ms":"broken"}"#, false),
        ("$.proof.first_use", "null", true),
    ] {
        let state = test_state();
        let mut question = card(NOW);
        question.hold_request_id.clone_from(&question.request_id);
        question.elicitation_id = Some("elicitation-to-withdraw".into());
        if media {
            question.media_context = Some(CardContext {
                terms: RequestTerms {
                    stack_media: true,
                    ..RequestTerms::default()
                },
                rule_id: None,
                rule: None,
                crossed_media: Vec::new(),
                crossed_ordinary: Vec::new(),
            });
        }
        question.filing_request = Some(CardFilingRequest {
            spender_module: "broca".into(),
            format: Default::default(),
            round_money: false,
            round_run_total: false,
            wording: None,
            balance: None,
            run: SavedField::Absent,
        });
        question.proof = SavedField::Valid(CardProof {
            target: SavedField::Valid(CardTarget::New {
                highest_issued_incarnation: 1,
            }),
            ..CardProof::default()
        });
        state.with_budget_ledger(|ledger, _, _| ledger.stage_card(question.clone(), NOW));
        assert!(state.flush_budget_mirror().unwrap());
        state
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE budget_card SET media_context=json_set(media_context,?1,json(?2))",
                    [path, value],
                )
                .unwrap();
                Ok(())
            })
            .unwrap();
        for restart in 0..2 {
            state.reload_budget().unwrap();
            state.with_budget_ledger(|ledger, _, _| {
                let abandoned = &ledger.cards()[&question.card_id];
                assert_eq!(abandoned.state, "abandoned", "{path}, restart {restart}");
                assert!(ledger.active_card(&question.request_id).is_none());
                assert_eq!(abandoned.elicitation_id, question.elicitation_id);
                assert_eq!(abandoned.media_context, question.media_context);
                assert_eq!(abandoned.answered_at_ms, None);
            });
            assert_eq!(state.flush_budget_mirror().unwrap(), restart == 0);
        }
        state.with_conn(|conn| {
            let kind: String = conn.query_row("SELECT json_type(media_context,?1) FROM budget_card", [path], |row| row.get(0)).unwrap();
            assert_eq!(kind, if path.ends_with("run_mark") && !media { "object" } else { "null" });
            conn.execute("UPDATE budget_card SET media_context=json_remove(media_context,'$.filing_request.spender_module')", []).unwrap();
            assert!(store::load_cards(conn).is_err());
            Ok(())
        }).unwrap();
    }
}
