use super::*;

/// Restart after the question, after the answer, and after the hold was placed.
#[tokio::test]
async fn budget_clean_close_keeps_one_question_and_one_hold_for_a_placements_run() {
    let directory = tempfile::TempDir::new().unwrap();
    let state = start(&directory);
    configure(&state);
    let now = now_ms();
    let mut ask = step("message", 6 * ONE_DOLLAR, None);
    ask.as_object_mut().unwrap().remove("run_id");
    ask["run"] = json!({"runner":"broca", "run_id":"run"});
    ask["strict_placement"] = json!(true);
    let restart = |state: SharedState| {
        state.close_budget_ledger(true).unwrap();
        drop(state);
        start(&directory)
    };
    let pending = admit(&state, &ask, "striatum", now);
    let state = restart(state);
    let repeat = admit(&state, &ask, "striatum", now);
    assert_eq!(pending_id(&repeat), pending_id(&pending));

    let id = approve(&state, &repeat, ALLOW_RUN, None).await;
    let state = restart(state);
    let placed = admit(&state, &ask, "striatum", now + 3);
    let hold = placed["hold_id"].as_str().unwrap();
    let state = restart(state);
    assert_eq!(admit(&state, &ask, "striatum", now + 4), placed);
    assert_eq!(
        saved(&state, &id).first_use().map(|used| used.used_at_ms),
        Some(now + 3)
    );

    let mut next = step("step-2", 4 * ONE_DOLLAR, Some(hold));
    next["card"] = json!("never");
    assert_eq!(approve_again(&state, &next, now + 5)["hold_id"], hold);
    let mut over = step("step-3", 1, Some(hold));
    over["card"] = json!("never");
    assert_eq!(approve_again(&state, &over, now + 6)["decision"], "refuse");
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards().len(), 1);
        assert_eq!(ledger.holds.placements().count(), 1);
    });
}

/// After a crash nobody knows what the approval was last used for.
#[tokio::test]
async fn budget_clean_close_a_crash_ends_the_approval_of_a_placements_run() {
    let directory = tempfile::TempDir::new().unwrap();
    let state = start(&directory);
    configure(&state);
    let now = now_ms();
    let mut ask = step("message", 6 * ONE_DOLLAR, None);
    ask.as_object_mut().unwrap().remove("run_id");
    ask["run"] = json!({"runner":"broca", "run_id":"run"});
    ask["strict_placement"] = json!(true);
    let pending = admit(&state, &ask, "striatum", now);
    let id = approve(&state, &pending, ALLOW_RUN, None).await;
    let placed = admit(&state, &ask, "striatum", now + 3);
    assert!(state.flush_budget_mirror().unwrap());
    drop(state);

    let state = start(&directory);
    assert_eq!(saved(&state, &id).state, "abandoned");
    assert_eq!(admit(&state, &ask, "striatum", now + 4), placed);
    let mut next = step("step-2", 1, placed["hold_id"].as_str());
    next["card"] = json!("never");
    assert_eq!(approve_again(&state, &next, now + 5)["decision"], "refuse");
}
