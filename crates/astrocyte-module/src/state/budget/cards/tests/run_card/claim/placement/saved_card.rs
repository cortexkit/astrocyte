//! The saved card of a placement that names its run.

use super::*;
use astrocyte_core::budget_holds::store::CardTarget;

async fn answered(reusable: bool) -> (SharedState, BudgetCard) {
    let state = test_state();
    ready(&state, 5);
    reserve(&state, "other", 5 * ONE_DOLLAR);
    let mut ask = place("message", FIRST);
    if !reusable {
        ask = without(&ask, "est_cost_nanos");
    }
    let choice = if reusable { ALLOW_RUN } else { ALLOW };
    let id = approve(&state, &routing(&state, &ask, AT), choice, None).await;
    reload_at(&state, AT + 3);
    let card = saved(&state, &id);
    (state, card)
}

/// Versions up to 0.1.6 can't let Routing name a run. On loading they abandon a saved
/// card whose mark stands beside a question, or whose mark names another runner than
/// the module that asked. So after an undone update the person is asked again, and
/// the approval is never used. Because those versions can read the mark, they also
/// take back a question that is still open.
#[tokio::test]
async fn placement_run_card_is_one_that_earlier_versions_put_aside() {
    for reusable in [true, false] {
        let (_, card) = answered(reusable).await;
        assert_eq!(run_question(&card).is_some(), reusable);
        let mark = card.proof.as_ref().unwrap().run_mark.as_ref().unwrap();
        assert_eq!((&mark.run, mark.computer.as_str()), (&the_run(), MACHINE));
        assert_ne!(
            card.filing_request.as_ref().unwrap().spender_module,
            mark.run.runner.as_str()
        );
        // Those versions refuse an unknown member of the question or the proof.
        let proof = json!(card.proof.as_ref().unwrap());
        let mut members: Vec<_> = proof.as_object().unwrap().keys().cloned().collect();
        members.retain(|member| member != "participants");
        assert_eq!(members, ["request_terms", "run_mark", "target"]);
        if let Some(question) = run_question(&card) {
            assert_eq!(json!(question).as_object().unwrap().len(), 7);
        }
    }
}

#[tokio::test]
async fn placement_run_card_that_contradicts_itself_gives_no_permission() {
    for change in [
        "none",
        "mark removed",
        "mark names another run",
        "mark names the other runner",
        "mark names another computer",
        "mark names another reset",
        "question names another run",
        "terms name another run",
        "terms name no run",
        "target is an existing hold",
        "a runner asked",
    ] {
        let (state, original) = answered(true).await;
        let mut card = original.clone();
        let proof = card.proof.as_mut().unwrap();
        let another = RunIdentity {
            run_id: "another".into(),
            ..the_run()
        };
        let mark = proof.run_mark.as_mut().unwrap();
        match change {
            "none" => {}
            "mark removed" => proof.run_mark = SavedField::Absent,
            "mark names another run" => mark.run = another,
            "mark names the other runner" => mark.run.runner = RunSpender::ThalamusHarness,
            "mark names another computer" => mark.computer = AWAY.into(),
            "mark names another reset" => mark.resets_at_ms = Some(1),
            "question names another run" => {
                let filing = card.filing_request.as_mut().unwrap();
                filing.run.as_mut().unwrap().run_id = "another".into();
            }
            "terms name another run" => {
                proof.request_terms.as_mut().unwrap().placed_for = SavedField::Valid(another);
            }
            "terms name no run" => {
                proof.request_terms.as_mut().unwrap().placed_for = SavedField::Absent;
            }
            "target is an existing hold" => {
                proof.target = SavedField::Valid(CardTarget::Existing {
                    placement: holds(&state, "other").unwrap().placement_id(),
                    released_at_ms: None,
                });
            }
            "a runner asked" => {
                card.filing_request.as_mut().unwrap().spender_module = "broca".into();
            }
            _ => unreachable!(),
        }
        state
            .ordered_write(|tx| {
                store::save_card(tx, &card).map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        state.reload_budget_with_clock(|| AT + 4).unwrap();
        let intact = change == "none";
        assert_eq!(
            saved(&state, &card.card_id).state,
            if intact { "approved" } else { "abandoned" },
            "{change}"
        );
        let reply = routing(&state, &no_card(&place("message", FIRST)), AT + 5);
        assert_eq!(
            reply["decision"],
            if intact { "allow" } else { "refuse" },
            "{change}"
        );
    }
}

/// A question for one request has no run of its own, so only the mark names it.
#[tokio::test]
async fn placement_run_card_of_another_module_gives_no_permission() {
    for (module, state_after) in [
        ("striatum", "approved"),
        ("broca", "approved"),
        ("thalamus-harness", "abandoned"),
        ("unknown", "abandoned"),
    ] {
        let (state, mut card) = answered(false).await;
        assert!(run_question(&card).is_none());
        card.filing_request.as_mut().unwrap().spender_module = module.into();
        state
            .ordered_write(|tx| {
                store::save_card(tx, &card).map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        state.reload_budget_with_clock(|| AT + 4).unwrap();
        assert_eq!(saved(&state, &card.card_id).state, state_after, "{module}");
    }
}
