use super::*;

use astrocyte_core::budget_fleet::load_computers;
use subc_protocol::MachineId;

const OLD: &str = "00000000000000000000000000000001";
const NEW: &str = "00000000000000000000000000000002";

fn restart(directory: &tempfile::TempDir) -> SharedState {
    let state = leased_test_state(directory);
    crate::hydrate_startup(&state);
    prepare(&state, 1, 10);
    state
}

fn execute(state: &SharedState, sql: &str) {
    state
        .with_conn(|conn| conn.execute_batch(sql).map_err(|e| e.to_string()))
        .unwrap();
}

fn computers(state: &SharedState) -> Vec<String> {
    state
        .with_conn(|conn| {
            Ok(load_computers(conn)
                .map_err(|e| e.to_string())?
                .into_iter()
                .map(|row| row.computer)
                .collect())
        })
        .unwrap()
}

fn identify(state: &SharedState, id: &str, now: i64) {
    state.identify_budget_computer_at(Some(MachineId::parse(id).unwrap()), now);
}

#[tokio::test]
async fn copy_restore_card_tick_waits_for_hello_ack() {
    let directory = tempfile::tempdir().unwrap();
    let state = restart(&directory);
    state.install_quota_bus_access(directory.path().join("not-connected"), "astrocyte".into());
    let mut consumer = None;
    assert!(state.card_tick(&mut consumer).await.is_ok());
    assert!(consumer.is_none());
}

#[tokio::test]
async fn copy_restore_manual_identity_waits_for_the_retiring_mirror_batch() {
    let origin = tempfile::tempdir().unwrap();
    let replacement = tempfile::tempdir().unwrap();
    let then = FIRST_OF_MONTH;
    let now = then + 1_000;
    let peer = Fake::default();
    let original = restart(&origin);
    identify(&original, OLD, then);
    original.save_fleet_totals(then).unwrap();
    let yes = verdict(&original, request("over", 2, None), then);
    let open = verdict(&original, request("pending", 3, None), then);
    let withdrawn = verdict(&original, request("withdrawn", 4, None), then);
    flush_and_file(&original, &peer, then).await;
    peer.answer(pending_id(&yes), "answered", Some(ALLOW), true);
    tick(&original, &peer, then).await;
    original.with_budget_ledger(|ledger, _, _| {
        let to_abandon = ledger.cards()[pending_id(&withdrawn)].clone();
        ledger.abandon_card(to_abandon, then);
    });
    assert!(original.flush_budget_mirror().unwrap());
    drop(original);
    std::fs::copy(
        origin.path().join("ledger.db"),
        replacement.path().join("ledger.db"),
    )
    .unwrap();

    let state = restart(&replacement);
    assert_eq!(
        verdict(&state, request("older-write", 1, None), now)["decision"],
        "allow"
    );
    execute(
        &state,
        "CREATE TRIGGER fail_older BEFORE INSERT ON budget_hold
        BEGIN SELECT RAISE(ABORT,'older write failed'); END;",
    );
    assert!(state
        .flush_budget_mirror()
        .unwrap_err()
        .contains("older write failed"));

    identify(&state, NEW, now);
    state.save_fleet_totals(now).unwrap();
    assert_eq!(
        computers(&state),
        [OLD],
        "retirement is still behind the older batch"
    );
    state.with_budget_ledger(|ledger, _, _| {
        for id in [&yes, &open, &withdrawn].map(pending_id) {
            let card = &ledger.cards()[id];
            assert_eq!(card.state, "abandoned");
            assert_eq!(card.elicitation_id, None);
        }
    });
    peer.0.lock().unwrap().calls.clear();
    tick(&state, &peer, now).await;
    assert!(
        peer.0.lock().unwrap().calls.is_empty(),
        "the copied cards must not file, poll or withdraw"
    );

    execute(&state, "DROP TRIGGER fail_older;");
    assert!(state.flush_budget_mirror().unwrap());
    state.save_fleet_totals(now).unwrap();
    assert_eq!(
        computers(&state),
        [OLD],
        "the older batch did not retire the cards"
    );
    execute(
        &state,
        "CREATE TABLE test_parent(id INTEGER PRIMARY KEY);
         CREATE TABLE test_child(id INTEGER REFERENCES test_parent(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER fail_retirement AFTER UPDATE ON budget_card
         BEGIN INSERT INTO test_child VALUES (1); END;",
    );
    assert!(state
        .flush_budget_mirror()
        .unwrap_err()
        .contains("FOREIGN KEY constraint failed"));
    state.save_fleet_totals(now).unwrap();
    assert_eq!(
        computers(&state),
        [OLD],
        "failed retirement must not unblock history"
    );
    drop(state);

    let state = restart(&replacement);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[pending_id(&yes)].state, "approved")
    });
    identify(&state, NEW, now);
    let asked_again = verdict(&state, request("over", 2, None), now);
    assert_ne!(
        pending_id(&asked_again),
        pending_id(&yes),
        "a new ask must not reuse the copied approval"
    );
    assert!(state
        .flush_budget_mirror()
        .unwrap_err()
        .contains("FOREIGN KEY constraint failed"));
    execute(&state, "DROP TRIGGER fail_retirement;");
    assert!(state.flush_budget_mirror().unwrap());
    // Work behind the successful retirement batch must not delay the new identity.
    let later = verdict(&state, request("later-write", 3, None), now);
    state.save_fleet_totals(now).unwrap();
    assert_eq!(computers(&state), [OLD, NEW]);
    drop(state);

    let state = restart(&replacement);
    identify(&state, NEW, now + 1);
    state.save_fleet_totals(now + 1).unwrap();
    assert_eq!(computers(&state), [OLD, NEW]);
    state.with_budget_ledger(|ledger, _, _| {
        assert_eq!(ledger.cards()[pending_id(&yes)].state, "abandoned");
        assert_eq!(ledger.cards()[pending_id(&asked_again)].state, "pending");
        assert!(!ledger.cards().contains_key(pending_id(&later)));
        assert!(ledger.holds.by_increment("older-write").is_some());
    });
}
