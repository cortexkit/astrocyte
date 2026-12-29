use super::*;
use crate::state::leased_test_state;
use astrocyte_core::budget_fleet::{self, SavedRecord};

pub(super) fn peer_record(id: &str, when: i64, spend: u64) -> Value {
    record(
        id,
        when,
        vec![json!({"scope":"overall", "month":amounts(spend, 0, 0)})],
    )
}

pub(super) fn configure(state: &SharedState, id: &str, mode: &str, now: i64) {
    limits(
        state,
        json!({"overall":{"month_usd":10}, "when_unreachable":mode}),
    );
    state.identify_budget_computer_at(Some(id.parse().unwrap()), now);
    state.reconcile_budget_at(now, zone("UTC"));
}

fn seed(state: &SharedState, id: &str, text: &str, received_at_ms: i64) {
    state
        .ordered_write(|tx| {
            budget_fleet::save_record(tx, id, text, received_at_ms)
                .map_err(|error| error.to_string())?;
            Ok(((), false))
        })
        .unwrap();
}

fn saved(state: &SharedState) -> Vec<SavedRecord> {
    state
        .with_conn(|conn| budget_fleet::load_records(conn).map_err(|error| error.to_string()))
        .unwrap()
}

#[test]
fn budget_fleet_restart_without_hub_refuses_at_peer_limit() {
    let dir = tempfile::tempdir().unwrap();
    let state = leased_test_state(&dir);
    configure(&state, OWN, "keep_going", NOW);
    assert!(receive(&state, &peer_record(PEER, NOW, 10), NOW).unwrap());
    state.save_fleet_totals(NOW).unwrap();
    drop(state);

    let state = leased_test_state(&dir);
    configure(&state, OWN, "keep_going", NOW + 1);
    let reply = verdict(&state, request("over-remote-limit", 1), NOW + 1);
    assert_eq!(reply["decision"], "refuse");
    assert_eq!(reply["limit"]["spent_nanos"], 10 * DOLLAR);
    let totals = status(&state, NOW + 1);
    assert_eq!(
        totals["overall"]["month"]["by_computer"][PEER],
        amounts(10, 0, 0)
    );
    assert!(totals["synced_at_ms"].is_null());
}

#[test]
fn budget_fleet_restart_with_stop_still_requires_publish_and_read() {
    let dir = tempfile::tempdir().unwrap();
    let state = leased_test_state(&dir);
    seed(&state, PEER, &peer_record(PEER, NOW, 4).to_string(), NOW);
    drop(state);

    let state = leased_test_state(&dir);
    configure(&state, OWN, "stop", NOW);
    let totals = status(&state, NOW);
    assert_eq!(
        totals["overall"]["month"]["by_computer"][PEER],
        amounts(4, 0, 0)
    );
    assert!(totals["synced_at_ms"].is_null());
    let blocked = |id| verdict(&state, request(id, 1), NOW);
    assert_eq!(blocked("not-synced")["limit"]["reason"], "totals_unsynced");
    state.note_fleet_totals_published(NOW, NOW, None);
    assert_eq!(blocked("not-read")["limit"]["reason"], "totals_unsynced");
    state.note_fleet_totals_read(NOW);
    assert_eq!(blocked("synced")["decision"], "allow");
}

#[test]
fn budget_fleet_restart_skips_own_expired_and_undecodable_saved_records() {
    const INVALID: &str = "00000000000000000000000000000004";
    let dir = tempfile::tempdir().unwrap();
    let state = leased_test_state(&dir);
    let old = NOW - 40 * 24 * 60 * 60_000;
    for (id, when) in [(PEER, NOW), (OWN, NOW), (OTHER, old)] {
        seed(&state, id, &peer_record(id, when, 4).to_string(), when);
    }
    seed(&state, INVALID, "{\"v\":200}", NOW);
    drop(state);

    let state = leased_test_state(&dir);
    configure(&state, OWN, "keep_going", NOW);
    let totals = status(&state, NOW);
    assert_eq!(totals["overall"]["month"]["priced_nanos"], 4 * DOLLAR);
    let ids: Vec<_> = totals["computers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|computer| computer["computer"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [OWN, PEER]);
    state.save_fleet_totals(NOW).unwrap();
    assert!(!saved(&state).iter().any(|row| row.computer == OTHER));
}

#[test]
fn budget_fleet_hub_record_orders_against_saved_write_and_receive_times() {
    let dir = tempfile::tempdir().unwrap();
    let state = leased_test_state(&dir);
    seed(
        &state,
        PEER,
        &peer_record(PEER, NOW, 4).to_string(),
        NOW + 3,
    );
    drop(state);

    let state = leased_test_state(&dir);
    configure(&state, OWN, "keep_going", NOW + 4);
    let peer = |when, spend| peer_record(PEER, when, spend);
    let total = || status(&state, NOW + 4)["overall"]["month"]["priced_nanos"].clone();
    assert_eq!(total(), 4 * DOLLAR);
    assert!(!receive(&state, &peer(NOW - 1, 5), NOW + 5).unwrap());
    assert!(!receive(&state, &peer(NOW, 6), NOW + 2).unwrap());
    assert_eq!(total(), 4 * DOLLAR);
    assert!(receive(&state, &peer(NOW, 7), NOW + 4).unwrap());
    assert_eq!(total(), 7 * DOLLAR);
    assert!(receive(&state, &peer(NOW + 1, 8), NOW + 3).unwrap());
    assert_eq!(total(), 8 * DOLLAR);
}

fn moved_ledger(dir: &tempfile::TempDir) -> SharedState {
    let a = leased_test_state(dir);
    configure(&a, OWN, "keep_going", NOW);
    a.save_fleet_totals(NOW).unwrap();
    drop(a);
    let c = leased_test_state(dir);
    configure(&c, OTHER, "keep_going", NOW + 1);
    c
}

#[test]
fn budget_fleet_first_record_after_identity_change_names_previous_computers() {
    let dir = tempfile::tempdir().unwrap();
    let c = moved_ledger(&dir);
    let first = c.fleet_totals_record(NOW + 1, None).unwrap().unwrap();
    let first: Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(first["computer"], OTHER);
    assert_eq!(
        first["replaces"],
        json!([{"computer":OWN,"until_ms":NOW + 1}])
    );
    let ids = c
        .with_conn(|conn| budget_fleet::load_computers(conn).map_err(|error| error.to_string()))
        .unwrap();
    assert_eq!(ids.len(), 1, "the first record precedes the refresher save");
    assert_eq!(ids[0].computer, OWN);
    c.save_fleet_totals(NOW + 2).unwrap();
    drop(c);

    let c = leased_test_state(&dir);
    configure(&c, OTHER, "keep_going", NOW + 3);
    let bytes = c.fleet_totals_record(NOW + 3, None).unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["replaces"],
        first["replaces"]
    );
}

#[test]
fn budget_fleet_moved_ledger_counts_once_unless_old_computer_writes_later() {
    let dir = tempfile::tempdir().unwrap();
    let c = moved_ledger(&dir);
    let b = test_state();
    configure(&b, PEER, "keep_going", NOW + 1);
    let allowance = json!({"example-credential":{"unit":"request","days":[[1,"2"]]}});
    let mut a = peer_record(OWN, NOW + 1, 6);
    a["allowance_usage"] = allowance.clone();
    a["managed_usage"] = json!(true);
    assert!(receive(&b, &a, NOW + 1).unwrap());
    assert_eq!(
        verdict(&b, request("before-move", 5), NOW + 1)["decision"],
        "refuse"
    );

    assert!(verdict(&c, request("restored-spend", 6), NOW + 1)["hold_id"].is_string());
    let bytes = c.fleet_totals_record(NOW + 1, None).unwrap().unwrap();
    let mut c_record: Value = serde_json::from_slice(&bytes).unwrap();
    c_record["allowance_usage"] = allowance;
    c_record["managed_usage"] = json!(true);
    c_record["replaces"].as_array_mut().unwrap().extend([
        json!({"computer":OWN,"until_ms":"not a time"}),
        json!({"computer":"not a machine id","until_ms":NOW + 1}),
        json!({"computer":PEER,"until_ms":-1}),
        Value::Null,
    ]);
    assert!(receive(&b, &c_record, NOW + 2).unwrap());
    let totals = || status(&b, NOW + 2);
    assert_eq!(totals()["overall"]["month"]["held_nanos"], 6 * DOLLAR);
    assert_eq!(totals()["overall"]["month"]["priced_nanos"], 0);
    assert_eq!(totals()["computers"].as_array().unwrap().len(), 2);
    assert!(totals()["overall"]["month"]["by_computer"]
        .get(OWN)
        .is_none());

    let periods = BudgetPeriods::at(NOW, zone("UTC").zone()).unwrap();
    let usages = b.synced_allowance_usage(
        &Default::default(),
        &[("example-credential", "request")],
        periods,
    );
    assert_eq!(
        usages.len(),
        1,
        "the quota report must not count the retired copy"
    );
    let (usage, missing) = {
        let mut published = b.0.budget.published.write().unwrap();
        published.fleet.known_computers = [OWN.into(), PEER.into(), OTHER.into()].into();
        published.fleet.allowance_usage(
            "example-credential",
            "request",
            periods,
            NOW + 2,
            Default::default(),
        )
    };
    assert_eq!(usage, usages[0]["example-credential"]);
    assert!(missing.is_empty(), "the retired copy is not missing");
    b.save_fleet_totals(NOW + 2).unwrap();
    assert!(
        saved(&b).iter().any(|row| row.computer == OWN),
        "even a replaced record is saved"
    );

    assert!(receive(&b, &peer_record(OWN, NOW + 2, 5), NOW + 2).unwrap());
    let reply = verdict(&b, request("both-alive", 1), NOW + 2);
    assert_eq!(reply["decision"], "refuse");
    assert_eq!(reply["limit"]["spent_nanos"], 11 * DOLLAR);
    assert_eq!(totals()["computers"].as_array().unwrap().len(), 3);
}

/// A computer's ledger file was copied to a new computer, which replaces it. Then
/// the old computer was used again and published the same totals with a later
/// time. Only that time says that it counts again, so a restart without the hub
/// must still know it. The new computer's record can arrive before or after it.
#[test]
fn budget_fleet_computer_that_returned_after_a_move_counts_after_a_restart() {
    const MOVED: i64 = NOW + 60_000;
    const RETURNED: i64 = NOW + 120_000;
    let returning = |when| {
        let mut record = peer_record(OWN, when, 6);
        record["allowance_usage"] =
            json!({"example-credential":{"unit":"request","days":[[1,"2"]]}});
        record["managed_usage"] = json!(true);
        record
    };
    let mut replacing = peer_record(OTHER, NOW + 1, 5);
    replacing["replaces"] = json!([{"computer":OWN,"until_ms":MOVED}]);

    for replacement_first in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let b = leased_test_state(&dir);
        configure(&b, PEER, "keep_going", NOW);
        assert!(receive(&b, &returning(NOW), NOW).unwrap());
        b.save_fleet_totals(NOW).unwrap();
        let mut later = [returning(RETURNED), replacing.clone()];
        if replacement_first {
            later.reverse();
        }
        for record in &later {
            assert!(receive(&b, record, RETURNED).unwrap());
            b.save_fleet_totals(RETURNED).unwrap();
        }

        let counted = |state: &SharedState| {
            let status = status(state, RETURNED + 1);
            let usage = state.synced_allowance_usage(
                &Default::default(),
                &[("example-credential", "request")],
                BudgetPeriods::at(NOW, zone("UTC").zone()).unwrap(),
            );
            (
                status["overall"]["month"]["by_computer"].clone(),
                status["computers"].as_array().unwrap().len(),
                usage,
            )
        };
        let before = counted(&b);
        assert_eq!(before.0[OWN], amounts(6, 0, 0));
        assert_eq!(before.0[OTHER], amounts(5, 0, 0));
        assert_eq!(
            before.2,
            [BTreeMap::from([(
                "example-credential".into(),
                BTreeMap::from([(1, 2_000_000_000)])
            )])]
        );
        drop(b);

        let b = leased_test_state(&dir);
        configure(&b, PEER, "keep_going", RETURNED + 1);
        assert_eq!(
            counted(&b),
            before,
            "replacement received first: {replacement_first}"
        );
        let reply = verdict(&b, request("after-restart", 1), RETURNED + 1);
        assert_eq!(reply["decision"], "refuse");
        assert_eq!(reply["limit"]["spent_nanos"], 11 * DOLLAR);
    }
}

#[test]
fn budget_fleet_restored_computer_ignores_its_earlier_computers_hub_record() {
    let dir = tempfile::tempdir().unwrap();
    let c = moved_ledger(&dir);
    assert!(receive(&c, &peer_record(OWN, NOW, 10), NOW + 2).unwrap());
    assert!(receive(&c, &peer_record(PEER, NOW, 4), NOW + 2).unwrap());
    assert_eq!(
        verdict(&c, request("not-double-counted", 1), NOW + 2)["decision"],
        "allow"
    );
    assert!(status(&c, NOW + 2)["overall"]["month"]["by_computer"]
        .get(OWN)
        .is_none());
    c.save_fleet_totals(NOW + 2).unwrap();
    drop(c);
    let c = leased_test_state(&dir);
    configure(&c, OTHER, "keep_going", NOW + 3);
    let by_computer = &status(&c, NOW + 3)["overall"]["month"]["by_computer"];
    assert!(by_computer.get(OWN).is_none());
    assert_eq!(by_computer[PEER], amounts(4, 0, 0));
}

#[test]
fn budget_fleet_history_keeps_latest_eight_distinct_earlier_computers() {
    let state = test_state();
    let id = |number| format!("{number:032x}");
    // Both identical clock readings and a backward clock step must make room
    // for a new ID without reusing the history key.
    for (number, now) in (1..=10)
        .map(|number| (number, NOW))
        .chain([(3, NOW - 1), (10, NOW - 2)])
    {
        state.identify_budget_computer_at(Some(id(number).parse().unwrap()), now);
    }
    state.reconcile_budget_at(NOW, zone("UTC"));
    let bytes = state.fleet_totals_record(NOW, None).unwrap().unwrap();
    let record: Value = serde_json::from_slice(&bytes).unwrap();
    let expected: Vec<_> = [
        (3, 11),
        (9, 9),
        (8, 8),
        (7, 7),
        (6, 6),
        (5, 5),
        (4, 4),
        (2, 2),
    ]
    .into_iter()
    .map(|(number, offset)| json!({"computer":id(number),"until_ms":NOW + offset}))
    .collect();
    assert_eq!(record["replaces"], json!(expected));
    state.save_fleet_totals(NOW).unwrap();
    let history = state
        .with_conn(|conn| budget_fleet::load_computers(conn).map_err(|error| error.to_string()))
        .unwrap();
    assert_eq!(history.len(), 12);
    assert_eq!(history[11].since_ms, NOW + 11);
}

#[test]
fn budget_fleet_repeated_save_failure_warns_once_and_a_later_save_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let state = leased_test_state(&dir);
    configure(&state, OWN, "keep_going", NOW);
    let run = |sql: &'static str| {
        state
            .ordered_write(|tx| {
                tx.execute_batch(sql).map_err(|error| error.to_string())?;
                Ok(((), false))
            })
            .unwrap();
    };
    let (_listener, problems) = crate::test_support::listen_to_problems();
    let warnings = || {
        let lines = problems.lock().unwrap();
        lines
            .iter()
            .filter(|line| line.contains("Could not save fleet spend totals"))
            .count()
    };
    const REFUSE: &str = "CREATE TRIGGER refuse BEFORE INSERT ON fleet_spend_record
        BEGIN SELECT RAISE(ABORT,'refused by the test'); END";

    run(REFUSE);
    assert!(receive(&state, &peer_record(PEER, NOW, 4), NOW).unwrap());
    for tick in 1..=3 {
        assert!(state.save_fleet_totals(NOW + tick).is_err());
    }
    assert_eq!(warnings(), 1);
    assert!(saved(&state).is_empty());

    run("DROP TRIGGER refuse");
    state.save_fleet_totals(NOW + 4).unwrap();
    assert_eq!(saved(&state).len(), 1);

    // The same failure after a success is a new one.
    run(REFUSE);
    assert!(receive(&state, &peer_record(PEER, NOW + 5, 5), NOW + 5).unwrap());
    assert!(state.save_fleet_totals(NOW + 5).is_err());
    assert_eq!(warnings(), 2);
}
