use super::*;

fn exec(state: &SharedState, sql: &str) {
    state
        .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
        .unwrap();
}

fn count(state: &SharedState, sql: &str) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row(sql, [], |row| row.get(0))
                .map_err(|error| error.to_string())
        })
        .unwrap()
}

fn configured(state: &SharedState) {
    crate::managed_settings::apply(state, json!({"spend_limits":{"overall":{"day_usd":5}}}))
        .unwrap();
}

fn reserve(state: &SharedState, id: &str) -> String {
    let ask = cortexkit_role_budget::decode_verdict_ask(&json!({"request_id": id,
        "kind":"model", "est_cost_nanos":0}))
    .unwrap();
    let result = state.budget_verdict(ask, "broca", NOW).unwrap();
    json!(result)["hold_id"].as_str().unwrap().into()
}

#[test]
fn budget_clean_close_failed_batch_can_be_retried_but_a_failed_final_drain_never_seals() {
    for can_retry in [false, true] {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_test_state(&directory);
        configured(&state);
        reserve(&state, "staged");
        exec(
            &state,
            "CREATE TRIGGER reject_hold BEFORE INSERT ON budget_hold
                      BEGIN SELECT RAISE(ABORT, 'hold write failed'); END;",
        );
        assert!(state
            .flush_budget_mirror()
            .unwrap_err()
            .contains("hold write failed"));
        assert_eq!(count(&state, "SELECT count(*) FROM budget_hold"), 0);
        if can_retry {
            exec(&state, "DROP TRIGGER reject_hold;");
        }
        assert_eq!(state.close_budget_ledger(true).is_ok(), can_retry);
        assert_eq!(
            count(&state, "SELECT clean FROM budget_clean_close"),
            i64::from(can_retry)
        );
        assert_eq!(
            count(&state, "SELECT count(*) FROM budget_hold"),
            i64::from(can_retry)
        );
        assert!(state.begin_budget_handler().is_none());
    }
}

#[test]
fn budget_clean_close_drains_concurrent_grants_but_does_not_seal_or_save_work_after_the_last_batch()
{
    use std::sync::mpsc::channel;

    let directory = tempfile::TempDir::new().unwrap();
    let state = leased_test_state(&directory);
    configured(&state);
    reserve(&state, "before-fence");
    let pause_next_commit = || {
        let (at_commit, committed) = channel();
        let (resume, resumed) = channel();
        state.0.budget.mark_settlement_pause.lock().unwrap()[1] = Some(Box::new(move || {
            at_commit.send(()).unwrap();
            resumed.recv_timeout(HANG_GUARD).unwrap();
        }));
        (committed, resume)
    };
    let (mut committed, mut resume) = pause_next_commit();
    let closing = state.clone();
    let task = std::thread::spawn(move || closing.close_budget_ledger(true));
    // Pause after the commit of each batch in both drains. Admission still
    // grants while the write is paused; the last grant has no batch left.
    for (index, id) in ["during-first", "after-first", "during-second", "after-last"]
        .into_iter()
        .enumerate()
    {
        committed.recv_timeout(HANG_GUARD).unwrap();
        reserve(&state, id);
        if index < 3 {
            let (next_commit, next_resume) = pause_next_commit();
            resume.send(()).unwrap();
            (committed, resume) = (next_commit, next_resume);
        } else {
            resume.send(()).unwrap();
        }
    }
    task.join().unwrap().unwrap();
    assert_eq!(count(&state, "SELECT clean FROM budget_clean_close"), 0);
    assert_eq!(count(&state, "SELECT count(*) FROM budget_hold"), 4);
    assert!(state.begin_budget_handler().is_none());
    assert!(
        state.with_budget_ledger(|ledger, _, _| ledger.holds.by_request("after-last").is_some())
    );
    drop(state);
    let state = leased_test_state(&directory);
    assert!(
        state.with_budget_ledger(|ledger, _, _| ledger.holds.by_request("after-last").is_none())
    );
}

#[test]
fn budget_clean_close_an_active_handler_prevents_proof_and_late_work_cannot_save() {
    let state = test_state();
    configured(&state);
    let generation = state.desired_generation();
    let hold = reserve(&state, "released-late");
    let guard = state.begin_budget_handler().unwrap();
    state.close_budget_ledger(true).unwrap();
    assert_eq!(count(&state, "SELECT clean FROM budget_clean_close"), 0);
    assert!(state.begin_budget_handler().is_none());

    let ask = cortexkit_role_budget::decode_verdict_ask(&json!({"request_id":"late",
        "kind":"model", "est_cost_nanos":0}))
    .unwrap();
    assert_eq!(
        state.budget_verdict(ask, "broca", NOW).unwrap_err().0,
        "internal"
    );
    let mut end = cortexkit_role_budget::ReleaseRequest::new(hold);
    end.ended_run_id = Some("run".into());
    assert_eq!(
        state
            .budget_release_for_module(end, "broca", NOW)
            .unwrap_err()
            .0,
        "internal"
    );
    let late = json!({"spend_limits":{"overall":{"day_usd":4}}});
    assert!(crate::managed_settings::apply(&state, late).is_err());
    assert_eq!(state.desired_generation(), generation);
    assert_eq!(
        count(
            &state,
            "SELECT count(*) FROM budget_hold WHERE released_at_ms IS NULL"
        ),
        1
    );
    assert!(state.with_budget_ledger(|ledger, _, _| ledger.holds.by_request("late").is_none()));
    drop(guard);
    state.close_budget_ledger(true).unwrap();
    assert_eq!(count(&state, "SELECT clean FROM budget_clean_close"), 0);
}

#[test]
fn budget_clean_close_panicked_handler_cannot_leave_proof_after_its_guard_drops() {
    let state = test_state();
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = state.begin_budget_handler().unwrap();
        panic!("handler panicked during dispatch");
    }));
    assert!(panicked.is_err());
    state.close_budget_ledger(true).unwrap();
    assert_eq!(count(&state, "SELECT clean FROM budget_clean_close"), 0);
}

#[test]
fn budget_clean_close_crash_during_the_final_write_prevents_proof() {
    let directory = tempfile::TempDir::new().unwrap();
    let state = leased_test_state(&directory);
    configured(&state);
    reserve(&state, "first");
    let closing = state.clone();
    state.0.budget.mark_settlement_pause.lock().unwrap()[1] = Some(Box::new(move || {
        closing.report_crash("failure before the last batch was acknowledged".into());
    }));
    state.close_budget_ledger(true).unwrap();
    assert!(state.crash_cause().is_some());
    assert_eq!(count(&state, "SELECT count(*) FROM budget_hold"), 1);
    assert_eq!(count(&state, "SELECT clean FROM budget_clean_close"), 0);
}

#[test]
fn budget_clean_close_a_change_in_a_fully_flushed_batch_still_prevents_proof() {
    let directory = tempfile::TempDir::new().unwrap();
    let state = leased_test_state(&directory);
    configured(&state);
    let hold = reserve(&state, "first");
    let closing = state.clone();
    state.0.budget.mark_settlement_pause.lock().unwrap()[1] = Some(Box::new(move || {
        assert!(closing.budget_release(&hold, NOW + 1));
    }));
    state.close_budget_ledger(true).unwrap();
    assert_eq!(
        count(&state, "SELECT released_at_ms FROM budget_hold"),
        NOW + 1
    );
    // Nothing remains to save, but the hold was released while the ledger was closing.
    assert_eq!(count(&state, "SELECT clean FROM budget_clean_close"), 0);
}

#[test]
fn budget_clean_close_a_failed_seal_does_not_reopen_the_ledger() {
    let directory = tempfile::TempDir::new().unwrap();
    let state = leased_test_state(&directory);
    configured(&state);
    reserve(&state, "first");
    exec(
        &state,
        "CREATE TRIGGER skip_seal BEFORE UPDATE ON budget_clean_close
                  BEGIN SELECT RAISE(IGNORE); END;",
    );
    assert!(state
        .close_budget_ledger(true)
        .unwrap_err()
        .contains("running budget marker"));
    assert!(state.begin_budget_handler().is_none());
    exec(&state, "DROP TRIGGER skip_seal");
    state.close_budget_ledger(true).unwrap();
    assert_eq!(count(&state, "SELECT clean FROM budget_clean_close"), 0);
    assert_eq!(count(&state, "SELECT count(*) FROM budget_hold"), 1);
}
