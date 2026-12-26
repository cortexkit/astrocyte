fn v2_creation_time_result(created: Value) -> (usize, Option<i64>, i64) {
    let (_temp, path, conn) = database();
    let mut data = payload(10, true);
    data["time"]["created"] = created;
    insert(&conn, "creation-time", 11, &data);

    let state = test_state();
    let outcome = OpenCodeV2Source::at(path).drain(&state, 20, &STOP).unwrap();
    let occurred = state
        .with_conn(|conn| {
            conn.query_row("SELECT MAX(occurred_at_ms) FROM usage_event", [], |row| {
                row.get(0)
            })
            .map_err(|e| e.to_string())
        })
        .unwrap();
    (
        outcome.recorded,
        occurred,
        count(&state, "set_aside_record"),
    )
}

#[test]
fn v2_creation_time_rejects_oversized_exponent_number() {
    assert_eq!(v2_creation_time_result(json!(1e20)), (0, None, 1));
}

#[test]
fn v2_creation_time_rejects_negative_fraction_that_truncates_to_zero() {
    assert_eq!(v2_creation_time_result(json!(-0.5)), (0, None, 1));
}

#[test]
fn v2_creation_time_rejects_negative_integer() {
    assert_eq!(v2_creation_time_result(json!(-1)), (0, None, 1));
}

#[test]
fn v2_creation_time_records_the_epoch() {
    assert_eq!(v2_creation_time_result(json!(0)), (1, Some(0), 0));
}

#[test]
fn v2_creation_time_rejects_the_next_value_above_the_float_limit() {
    assert_eq!(
        v2_creation_time_result(json!(9_223_372_036_854_777_856_u64)),
        (0, None, 1)
    );
}

#[test]
fn v2_creation_time_records_the_rounded_i64_limit() {
    assert_eq!(
        v2_creation_time_result(json!(9_223_372_036_854_775_808_u64)),
        (1, Some(i64::MAX), 0)
    );
}

#[test]
fn v2_idle_tail_returns_the_already_published_cutoff() {
    let (_temp, path, conn) = database();
    insert(&conn, "open", 180, &payload(170, false));
    let state = test_state();
    let source = OpenCodeV2Source::at(path);

    drain_full_sweep(&source, &state, 200);
    let first = poll_replay_tail(&source, &state, 201);
    assert_eq!(first.multiplier_covered_through_ms, Some(169));

    let idle = poll_replay_tail(&source, &state, 202);
    assert_eq!(
        (idle.recorded, idle.multiplier_covered_through_ms),
        (0, Some(169))
    );
}

fn v2_declared_source_for_payer_test(path: &std::path::Path) -> OpenCodeV2Source {
    OpenCodeV2Source::declared(
        path.to_path_buf(),
        CursorHome::Declared {
            source_key: super::super::opencode_thalamus_source::SOURCE_KEY,
            store: path.to_string_lossy().into_owned(),
            layout: "opencode-2",
        },
    )
}

#[test]
fn v2_replay_counts_the_queued_copy_already_recorded_by_another_reader() {
    let (_temp, path, conn) = database();
    let state = test_state();
    let declared = v2_declared_source_for_payer_test(&path);
    insert(&conn, "waiting", 10, &payload(10, true));
    let pending = declared
        .drain_declared(&state, 20, &STOP, ReadOptions::default(), &|_| None)
        .unwrap();
    assert_eq!((pending.recorded, declared.payer_waiting()), (0, 1));

    insert(&conn, "another", 11, &payload(11, true));
    let other = OpenCodeV2Source::at(path).drain(&state, 21, &STOP).unwrap();
    assert_eq!(other.recorded, 2);

    declared.require_full_pass();
    let replay = declared
        .drain_declared(&state, 22, &STOP, ReadOptions::default(), &|_| None)
        .unwrap();
    assert_eq!(
        (
            replay.recorded,
            replay.skipped_recorded,
            declared.payer_waiting()
        ),
        (0, 3, 0)
    );
}

#[test]
fn v2_event_write_error_is_not_a_shutdown() {
    let (_temp, path, conn) = database();
    let state = test_state();
    insert(&conn, "call", 10, &payload(10, true));
    state
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER refuse_opencode_call BEFORE INSERT ON usage_event
                 BEGIN SELECT RAISE(ABORT, 'fixture refused the OpenCode call'); END;",
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();

    let result = OpenCodeV2Source::at(path).drain(&state, 20, &STOP);
    let kind = match result {
        Err(SourceDrainError::Failed(reason))
            if reason.contains("fixture refused the OpenCode call") =>
        {
            "write failure"
        }
        Err(SourceDrainError::Failed(_)) => "other failure",
        Err(SourceDrainError::Stopped) => "stopped",
        Err(SourceDrainError::Deferred) => "deferred",
        Ok(_) => "committed",
    };
    assert_eq!(kind, "write failure");
    assert_eq!(count(&state, "usage_event"), 0);
}

#[test]
fn v2_stopped_payer_wait_drain_is_not_a_write_error() {
    let (_temp, path, conn) = database();
    let state = test_state();
    let declared = v2_declared_source_for_payer_test(&path);
    insert(&conn, "waiting", 10, &payload(10, true));
    let pending = declared
        .drain_declared(&state, 20, &STOP, ReadOptions::default(), &|_| None)
        .unwrap();
    assert_eq!((pending.recorded, declared.payer_waiting()), (0, 1));

    let stop = AtomicBool::new(true);
    assert_eq!(
        declared.drain_payer_waits(&state, 21, &stop, DrainMode::Full),
        Err(SourceDrainError::Stopped)
    );
    assert_eq!(
        (count(&state, "usage_event"), declared.payer_waiting()),
        (0, 1)
    );
}

fn v2_first_legacy_floor_payload_page(tied_users: i64, grow: bool) -> (usize, i64) {
    let (_temp, path, conn) = database();
    conn.execute(
        "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<?1)
         INSERT INTO session_message SELECT 'user-'||x,'session','user',x,10,10,'{}' FROM n",
        [tied_users],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO session_message VALUES ('last','session','user',?1,10,10,'{}')",
        [tied_users + 1],
    )
    .unwrap();
    let state = test_state();
    let source = OpenCodeV2Source::at(&path);
    assert_eq!(drain_full_sweep(&source, &state, 20).recorded, 0);
    assert_eq!(stored_floor(&state), Some(tied_users + 1));
    state
        .with_conn(|conn| {
            conn.execute(
                "UPDATE source_runtime SET sweep_mark_rowid=NULL,sweep_mark_id=NULL
                 WHERE source_key=?1",
                [SOURCE_KEY],
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    conn.execute(
        "UPDATE session_message SET type='assistant',data=?1 WHERE id='last'",
        [payload(10, true).to_string()],
    )
    .unwrap();

    let restarted = OpenCodeV2Source::at(path);
    set_page_limits_for_tests(Some((1, 0)));
    if grow {
        opencode_v2::set_sweep_limits_for_tests(Some((1, 1)));
        let listing = restarted.drain(&state, 21, &STOP);
        opencode_v2::set_sweep_limits_for_tests(None);
        assert_eq!(listing.unwrap().recorded, 0);
        conn.execute(
            "INSERT INTO session_message VALUES ('appended','session','user',?1,10,10,'{}')",
            [tied_users + 2],
        )
        .unwrap();
    }
    let page = restarted.drain(&state, 22, &STOP);
    set_page_limits_for_tests(None);
    (
        page.unwrap().recorded,
        count(&state, "usage_event WHERE producer_ref='last'"),
    )
}

#[test]
fn v2_legacy_floor_at_top_keeps_tied_user_rows_out_of_the_payload_page() {
    assert_eq!(v2_first_legacy_floor_payload_page(1, false), (1, 1));
}

#[test]
fn v2_legacy_floor_does_not_clear_when_the_snapshot_top_is_equal() {
    assert_eq!(v2_first_legacy_floor_payload_page(2, false), (1, 1));
}

#[test]
fn v2_legacy_floor_does_not_clear_when_the_live_top_grows() {
    assert_eq!(v2_first_legacy_floor_payload_page(2, true), (1, 1));
}

#[test]
fn v2_legacy_floor_does_not_clear_at_the_inclusive_snapshot_boundary() {
    assert_eq!(v2_first_legacy_floor_payload_page(3, false), (1, 1));
}

#[test]
fn v2_legacy_batch_boundary_equal_to_the_top_keeps_its_tie_filter() {
    assert_eq!(v2_first_legacy_floor_payload_page(4, false), (1, 1));
}

#[test]
fn v2_legacy_batch_boundary_below_the_live_top_keeps_its_tie_filter() {
    assert_eq!(v2_first_legacy_floor_payload_page(4, true), (1, 1));
}

#[test]
fn v2_legacy_batch_boundary_keeps_the_first_payload_page_at_the_top() {
    assert_eq!(v2_first_legacy_floor_payload_page(5, false), (1, 1));
}

fn v2_page_after_malformed_fills_limit(limit: usize) -> (usize, usize, i64) {
    let (_temp, path, conn) = database();
    conn.execute(
        "INSERT INTO session_message VALUES ('cursor','session','user',1,100,100,'{}')",
        [],
    )
    .unwrap();
    let state = test_state();
    let source = OpenCodeV2Source::at(path);
    assert_eq!(drain_full_sweep(&source, &state, 110).recorded, 0);
    assert_eq!(runtime(&state).1, 100);

    insert(&conn, "backdated", 50, &payload(50, true));
    for index in 0..limit {
        insert(&conn, &format!("bad-{index}"), 60, &payload(60, true));
    }
    conn.execute(
        "UPDATE session_message SET time_updated='bad' WHERE id LIKE 'bad-%'",
        [],
    )
    .unwrap();
    source.require_full_pass();
    set_page_limits_for_tests(Some((limit, 0)));
    let malformed = source.drain(&state, 120, &STOP);
    let next = source.drain(&state, 121, &STOP);
    set_page_limits_for_tests(None);
    (
        malformed.unwrap().recorded,
        next.unwrap().recorded,
        count(&state, "usage_event WHERE producer_ref='backdated'"),
    )
}

#[test]
fn v2_malformed_page_does_not_spend_the_zero_remaining_payload_slots() {
    assert_eq!(v2_page_after_malformed_fills_limit(1), (0, 1, 1));
}

#[test]
fn v2_older_payload_waits_when_the_remaining_slot_count_equals_zero() {
    assert_eq!(v2_page_after_malformed_fills_limit(2), (0, 1, 1));
}

fn v2_read_backdated_with_budget(steps: u64) -> (usize, u64) {
    let (_temp, path, conn) = database();
    conn.execute(
        "INSERT INTO session_message VALUES ('cursor','session','user',1,100,100,'{}')",
        [],
    )
    .unwrap();
    let state = test_state();
    let source = OpenCodeV2Source::at(&path);
    assert_eq!(drain_full_sweep(&source, &state, 110).recorded, 0);
    state
        .with_conn(|conn| {
            conn.execute(
                "UPDATE source_runtime SET open_row_floor=NULL,open_row_floor_id=NULL,
                 sweep_mark_rowid=NULL,sweep_mark_id=NULL WHERE source_key=?1",
                [SOURCE_KEY],
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    insert(&conn, "backdated", 50, &payload(50, true));

    opencode_v2::set_sweep_limits_for_tests(Some((100, steps)));
    let page = OpenCodeV2Source::at(path).drain(&state, 120, &STOP);
    opencode_v2::set_sweep_limits_for_tests(None);
    let page = page.unwrap();
    (page.recorded, page.cost.vm_steps)
}

#[test]
fn v2_older_payload_waits_when_the_instruction_budget_is_exactly_spent() {
    let (records, listing_steps) = v2_read_backdated_with_budget(1);
    assert_eq!(records, 0);
    assert_eq!(v2_read_backdated_with_budget(listing_steps).0, 0);
}

#[test]
fn v2_one_page_sweep_finishes_when_payload_spends_its_budget() {
    let (_temp, path, conn) = database();
    insert(&conn, "call", 10, &payload(10, true));
    let drain = |steps| {
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        opencode_v2::set_sweep_limits_for_tests(Some((100, steps)));
        let result = source.drain(&state, 20, &STOP);
        opencode_v2::set_sweep_limits_for_tests(None);
        (result.unwrap().recorded, source.sweep_probe().in_sweep)
    };
    let (mut no_payload, mut reads_payload) = (1, 10_000);
    assert_eq!(drain(no_payload).0, 0);
    assert_eq!(drain(reads_payload).0, 1);
    while no_payload + 1 < reads_payload {
        let middle = u64::midpoint(no_payload, reads_payload);
        if drain(middle).0 == 0 {
            no_payload = middle;
        } else {
            reads_payload = middle;
        }
    }
    assert_eq!(drain(reads_payload), (1, false));
}

#[test]
fn v2_older_window_at_verified_mark_does_not_yield_before_backdated_call() {
    let (_temp, path, conn) = database();
    insert(&conn, "still-open", 10, &payload(10, false));
    conn.execute(
        "INSERT INTO session_message VALUES ('cursor','session','user',2,100,100,'{}')",
        [],
    )
    .unwrap();
    let state = test_state();
    let source = OpenCodeV2Source::at(path);
    assert_eq!(drain_full_sweep(&source, &state, 110).recorded, 0);
    assert_eq!(source.sweep_probe().verified, Some(2));
    assert_eq!(stored_floor(&state), Some(1));

    insert(&conn, "backdated", 50, &payload(50, true));
    insert(&conn, "bad", 60, &payload(60, true));
    conn.execute(
        "UPDATE session_message SET time_updated='bad' WHERE id='bad'",
        [],
    )
    .unwrap();

    source.require_full_pass();
    opencode_v2::set_sweep_limits_for_tests(Some((2, 10_000)));
    set_page_limits_for_tests(Some((1, 0)));
    let malformed = source.drain(&state, 120, &STOP);
    set_page_limits_for_tests(Some((2, 0)));
    let older = source.drain(&state, 121, &STOP);
    set_page_limits_for_tests(None);
    opencode_v2::set_sweep_limits_for_tests(None);
    assert_eq!(
        (
            malformed.unwrap().recorded,
            older.unwrap().recorded,
            count(&state, "usage_event WHERE producer_ref='backdated'"),
        ),
        (0, 1, 1)
    );
}

#[test]
fn v2_first_sweep_keeps_the_user_key_at_its_lower_bound() {
    let (_temp, path, conn) = database();
    conn.execute(
        "INSERT INTO session_message VALUES ('user','session','user',1,0,0,'{}')",
        [],
    )
    .unwrap();
    insert(&conn, "call", 10, &payload(10, true));
    let state = test_state();
    let source = OpenCodeV2Source::at(path);
    set_page_limits_for_tests(Some((1, 0)));
    let first = source.drain(&state, 20, &STOP);
    set_page_limits_for_tests(None);
    assert_eq!((first.unwrap().recorded, runtime(&state).1), (0, 0));
    assert_eq!(drain_full_sweep(&source, &state, 21).recorded, 1);
}

#[test]
fn v2_rowid_window_advances_past_each_listed_row() {
    let (_temp, path, conn) = database();
    insert(&conn, "first", 10, &payload(10, true));
    insert(&conn, "second", 20, &payload(20, true));
    let state = test_state();
    let source = OpenCodeV2Source::at(path);

    opencode_v2::set_sweep_limits_for_tests(Some((1, 1_000)));
    let mut records = 0;
    for now in 30..38 {
        records += source.drain(&state, now, &STOP).unwrap().recorded;
        if source.full_pass_reached_high_water() {
            break;
        }
    }
    opencode_v2::set_sweep_limits_for_tests(None);
    assert_eq!((records, source.sweep_probe().verified), (2, Some(2)));
}

#[test]
fn v2_rowid_window_seeks_forward_with_a_larger_page() {
    let (_temp, path, conn) = database();
    insert(&conn, "first", 10, &payload(10, true));
    insert(&conn, "second", 20, &payload(20, true));
    insert(&conn, "third", 30, &payload(30, true));
    opencode_v2::set_sweep_limits_for_tests(Some((2, 1_000)));
    let mut progress = None;
    let mut consumed = 0;
    let mut messages = 0;
    for now in 40..48 {
        let request = opencode_v2::FullPageRequest {
            cursor: None,
            open_row_floor: None,
            open_row_floor_id: None,
            cold_start: progress.is_none(),
            maintenance_through_rowid: None,
            progress: progress.as_ref(),
            limit: 10,
            time_limit: None,
        };
        let page = opencode_v2::read_page_continuing(&path, &request, now, &STOP, &|_| {
            opencode_v2::SessionPolicy::default()
        })
        .unwrap()
        .unwrap();
        messages += page.messages.len();
        consumed = page.consumed;
        progress = page.continuation;
        if progress.is_none() {
            break;
        }
    }
    opencode_v2::set_sweep_limits_for_tests(None);
    assert_eq!((messages, consumed), (3, 30));
}

fn v2_first_listing_at_budget(width: i64) -> (usize, i64) {
    let (_temp, path, conn) = database();
    insert(&conn, "first", 10, &payload(10, true));
    insert(&conn, "second", 20, &payload(20, true));
    insert(&conn, "third", 30, &payload(30, true));
    opencode_v2::set_sweep_limits_for_tests(Some((width, 1)));
    let page = opencode_v2::read_page(&path, None, 10, 40, &STOP);
    opencode_v2::set_sweep_limits_for_tests(None);
    let page = page.unwrap().unwrap();
    (page.messages.len(), page.high_water)
}

#[test]
fn v2_rowid_window_one_row_lists_only_the_first_timestamp() {
    assert_eq!(v2_first_listing_at_budget(1), (0, 10));
}

#[test]
fn v2_rowid_window_two_rows_stops_before_the_third_timestamp() {
    assert_eq!(v2_first_listing_at_budget(2), (0, 20));
}

#[test]
fn v2_sweep_does_not_reach_high_water_after_user_top_is_deleted() {
    let (_temp, path, conn) = database();
    insert(&conn, "first", 10, &payload(10, true));
    insert(&conn, "second", 20, &payload(20, true));
    conn.execute(
        "INSERT INTO session_message VALUES ('top','session','user',3,30,30,'{}')",
        [],
    )
    .unwrap();

    let first = opencode_v2::read_page(&path, None, 1, 40, &STOP)
        .unwrap()
        .unwrap();
    assert_eq!(first.messages.len(), 1);
    let progress = first.continuation.unwrap();
    conn.execute("DELETE FROM session_message WHERE id='top'", [])
        .unwrap();
    let request = opencode_v2::FullPageRequest {
        cursor: None,
        open_row_floor: None,
        open_row_floor_id: None,
        cold_start: false,
        maintenance_through_rowid: None,
        progress: Some(&progress),
        limit: 10,
        time_limit: None,
    };
    let last = opencode_v2::read_page_continuing(&path, &request, 41, &STOP, &|_| {
        opencode_v2::SessionPolicy::default()
    })
    .unwrap()
    .unwrap();
    assert_eq!(
        (last.messages.len(), last.reached_sweep_high_water),
        (1, false)
    );
}

#[test]
fn v2_sweep_with_an_open_call_does_not_publish_completed_coverage() {
    let (_temp, path, conn) = database();
    insert(&conn, "open", 10, &payload(10, false));
    let page = opencode_v2::read_page(&path, None, 10, 20, &STOP)
        .unwrap()
        .unwrap();
    let completed_at = match page.sweep_coverage {
        opencode_v2::SweepCoverage::Completed { started_at_ms } => Some(started_at_ms),
        _ => None,
    };
    assert_eq!(
        (
            page.open_rows.len(),
            page.reached_sweep_high_water,
            completed_at
        ),
        (1, true, None)
    );
}

#[test]
fn v2_unfinished_first_sweep_has_no_previous_coverage() {
    let (_temp, path, conn) = database();
    insert(&conn, "first", 10, &payload(10, true));
    insert(&conn, "second", 20, &payload(20, true));
    let page = opencode_v2::read_page(&path, None, 1, 30, &STOP)
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            page.messages.len(),
            page.continuation.is_some(),
            matches!(page.sweep_coverage, opencode_v2::SweepCoverage::Unproven),
        ),
        (1, true, true)
    );
}

#[test]
fn v2_fast_poll_records_a_tracked_call_after_the_first_session_is_removed() {
    tracked_call_at_changed_front(true);
}

#[test]
fn v2_fast_poll_records_a_tracked_call_when_the_first_session_stays() {
    tracked_call_at_changed_front(false);
}

fn tracked_call_at_changed_front(delete_older: bool) {
    let (_temp, path, conn) = database();
    conn.execute_batch(
        "INSERT INTO session_v2 VALUES ('older','/older','/older'), ('kept','/kept','/kept');
         INSERT INTO session_message VALUES ('older-user','older','user',1,10,10,'{}'),
                                            ('kept-user','kept','user',1,20,20,'{}');",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO session_message VALUES ('kept-call','kept','assistant',2,21,21,?1)",
        [payload(21, false).to_string()],
    )
    .unwrap();
    let state = test_state();
    let source = OpenCodeV2Source::at(&path);
    assert_eq!(drain_full_sweep(&source, &state, 30).recorded, 0);
    assert_eq!(poll_replay_tail(&source, &state, 31).recorded, 0);
    assert_eq!(source.sweep_probe().open, 1);
    let tail = source.sweep_probe().tail;
    let cursor = runtime(&state);

    if delete_older {
        delete_replay_session(&conn, "older");
    }
    conn.execute(
        "UPDATE session_message SET time_updated=32,data=?1 WHERE id='kept-call'",
        [payload(21, true).to_string()],
    )
    .unwrap();
    let completion = poll_replay_tail(&source, &state, 33);
    let tail_after = source.sweep_probe().tail;
    assert_eq!(runtime(&state), cursor);
    delete_replay_session(&conn, "kept");
    assert_eq!(poll_replay_tail(&source, &state, 34).recorded, 0);
    let sweep = source.drain(&state, 35, &STOP).unwrap();
    if delete_older {
        assert!(
            sweep.full,
            "the next full-lane drain must sweep immediately"
        );
    }
    if !sweep.full || !source.full_pass_reached_high_water() {
        source.require_full_pass();
        drain_full_sweep(&source, &state, 36);
    }

    assert_eq!(
        count(&state, "usage_event WHERE producer_ref='kept-call'"),
        1
    );
    assert_eq!(completion.recorded, 1);
    assert_eq!(quantity(&state, "output"), 13);
    if delete_older {
        assert!(completion.multiplier_unread);
        assert_eq!(completion.multiplier_covered_through_ms, None);
        assert_eq!(tail_after, tail);
    }
}

#[test]
fn v2_fast_poll_reads_a_new_call_below_a_regrown_top() {
    new_call_below_regrown_top(true);
}

#[test]
fn v2_fast_poll_reads_a_new_call_when_the_regrown_boundary_stays() {
    new_call_below_regrown_top(false);
}

fn new_call_below_regrown_top(delete_boundary: bool) {
    let (_temp, path, conn) = database();
    conn.execute_batch(
        "INSERT INTO session_v2 VALUES ('newest','/newest','/newest'), ('call','/call','/call'),
                                       ('boundary','/boundary','/boundary'), ('stays','/stays','/stays');
         INSERT INTO session_message VALUES ('first','session','user',1,10,10,'{}'),
                                            ('mark','session','user',2,11,11,'{}');",
    )
    .unwrap();
    let state = test_state();
    let source = OpenCodeV2Source::at(&path);
    drain_full_sweep(&source, &state, 20);
    conn.execute_batch(
        "INSERT INTO session_message VALUES ('newest-first','newest','user',1,21,21,'{}'),
                                            ('newest-last','newest','user',2,22,22,'{}');",
    )
    .unwrap();
    assert_eq!(poll_replay_tail(&source, &state, 23).recorded, 0);
    assert_eq!(source.sweep_probe().tail, Some((0, 4)));

    delete_replay_session(&conn, "newest");
    let top = || {
        conn.query_row("SELECT MAX(rowid) FROM session_message", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap()
    };
    assert_eq!(top(), 2);
    conn.execute(
        "INSERT INTO session_message VALUES ('regrown-call','call','assistant',1,24,24,?1)",
        [payload(24, true).to_string()],
    )
    .unwrap();
    assert_eq!(conn.last_insert_rowid(), 3);
    conn.execute_batch(
        "INSERT INTO session_message VALUES ('new-boundary','boundary','user',1,25,25,'{}'),
                                            ('new-top','stays','user',1,26,26,'{}');",
    )
    .unwrap();
    assert_eq!(top(), 5);
    if delete_boundary {
        delete_replay_session(&conn, "boundary");
    }
    let completion = poll_replay_tail(&source, &state, 27);
    delete_replay_session(&conn, "call");
    assert_eq!(poll_replay_tail(&source, &state, 28).recorded, 0);
    source.require_full_pass();
    drain_full_sweep(&source, &state, 29);

    assert_eq!(
        count(&state, "usage_event WHERE producer_ref='regrown-call'"),
        1
    );
    assert_eq!(completion.recorded, 1);
    assert_eq!(quantity(&state, "output"), 13);
}

#[test]
fn v2_sweep_after_a_first_full_read_does_not_read_the_history_again() {
    const HISTORY: i64 = 600;
    let now = 10 * opencode_v2::QUIET_WINDOW;
    let (_temp, path, conn) = database();
    for n in 1..=HISTORY {
        insert(&conn, &format!("old-{n}"), n, &payload(n, true));
    }
    conn.execute(
        "UPDATE session_message SET type='user' WHERE rowid%2=1",
        [],
    )
    .unwrap();
    // This message is recent enough to become a reply behind the cursor, which
    // the call after it moves past the message's update time.
    insert(&conn, "recent", now - 1_000, &payload(now - 1_000, false));
    conn.execute(
        "UPDATE session_message SET type='user' WHERE id='recent'",
        [],
    )
    .unwrap();
    insert(&conn, "latest", now - 500, &payload(now - 500, true));

    let state = test_state();
    let source = OpenCodeV2Source::at(&path);
    // Small windows make the catch-up of the first read cross snapshots.
    opencode_v2::set_sweep_limits_for_tests(Some((64, 1_000)));
    let first = drain_full_sweep(&source, &state, now);
    assert_eq!(first.recorded, usize::try_from(HISTORY / 2 + 1).unwrap());
    assert_eq!(stored_floor(&state), Some(HISTORY + 1));

    conn.execute(
        "UPDATE session_message SET type='assistant',time_updated=?1,
         data=json_set(data,'$.time.completed',?1) WHERE id='recent'",
        [now - 900],
    )
    .unwrap();
    source.require_full_pass();
    let second = drain_full_sweep(&source, &state, now + opencode_v2::QUIET_WINDOW);
    opencode_v2::set_sweep_limits_for_tests(None);
    assert_eq!(second.recorded, 1, "the message that became a reply");
    assert_eq!(second.skipped_recorded, 1, "only the call at the cursor");
}

fn recorded_provider_names(state: &SharedState) -> Vec<String> {
    state
        .with_conn(|conn| {
            conn.prepare("SELECT provider FROM usage_event ORDER BY event_key")
                .and_then(|mut statement| {
                    statement
                        .query_map([], |row| row.get(0))?
                        .collect::<rusqlite::Result<_>>()
                })
                .map_err(|e| e.to_string())
        })
        .unwrap()
}

/// OpenCode names a paid account differently from the vendor when a
/// subscription of the vendor is configured beside it.
#[test]
fn an_opencode_2_call_of_a_paid_account_is_recorded_under_the_vendor() {
    let (_temp, path, conn) = database();
    for (created, name) in (1_000..).zip([
        "anthropic-platform",
        "google-platform",
        "openai-platform",
        "other-platform",
    ]) {
        let mut data = payload(created, true);
        data["model"]["providerID"] = json!(name);
        insert(&conn, name, created, &data);
    }
    let state = test_state();
    OpenCodeV2Source::at(path)
        .drain(&state, 10_000, &STOP)
        .unwrap();
    assert_eq!(
        recorded_provider_names(&state),
        ["anthropic", "google", "openai", "other-platform"]
    );
}

/// A call recorded before the reader used the vendor's name is neither recorded
/// again nor rewritten, and a copy of it in a forked session is recognised.
#[test]
fn an_opencode_2_call_stored_under_a_paid_account_name_is_read_again_and_forked() {
    let (_temp, path, conn) = fork_database([Some(500), Some(5_000)]);
    insert_in_session(&conn, "old", "original", 1_000);
    let state = test_state();
    OpenCodeV2Source::at(&path)
        .drain(&state, 10_000, &STOP)
        .unwrap();
    state
        .ordered_write(|tx| {
            tx.execute_batch(
                "DROP TRIGGER usage_event_update_guard;
                 UPDATE usage_event SET provider='anthropic-platform';
                 DELETE FROM source_runtime;",
            )
            .map(|()| ((), true))
            .map_err(|e| e.to_string())
        })
        .unwrap();
    insert_in_session(&conn, "copy", "forked", 1_000);
    conn.execute(
        "UPDATE session_message SET data=json_set(data,'$.model.providerID','anthropic-platform')",
        [],
    )
    .unwrap();
    let again = OpenCodeV2Source::at(&path)
        .drain(&state, 20_000, &STOP)
        .unwrap();
    assert_eq!((again.recorded, again.skipped_copies), (0, 1));
    assert_eq!(recorded_provider_names(&state), ["anthropic-platform"]);
    assert_eq!(count(&state, "rejected_delivery"), 0);
}

mod costly_passes {
    use super::*;
    use crate::refresher::full_pass_schedule::test_clock;

    const DAY: i64 = 24 * FULL_INTERVAL;
    /// 10:00 on a UTC day.
    const MORNING: i64 = 1_000 * DAY + 10 * FULL_INTERVAL;
    const MINUTE: i64 = 60_000;
    /// Each read of the clock counts this long. A page looks at the clock
    /// before each window, so it ends after one.
    const SLOW: Duration = Duration::from_secs(10);

    fn users(conn: &Connection, from: i64, rows: i64, updated: i64) {
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT ?1 UNION ALL SELECT x+1 FROM n WHERE x+1<?1+?2)
             INSERT INTO session_message SELECT 'user-'||x,'session','user',x,?3,?3,'{}' FROM n",
            params![from, rows, updated],
        )
        .unwrap();
    }

    /// A store of 20 windows whose first pass has just ended.
    fn store(step: Duration) -> (TempDir, Connection, SharedState, OpenCodeV2Source) {
        let (temp, path, conn) = database();
        users(&conn, 1, 200, MORNING - DAY);
        opencode_v2::set_sweep_limits_for_tests(Some((10, 1_000_000)));
        test_clock::set_step(step);
        let state = test_state();
        let source = OpenCodeV2Source::at(path);
        drain_full_sweep(&source, &state, MORNING);
        assert!(!source.drain(&state, MORNING, &STOP).unwrap().full);
        (temp, conn, state, source)
    }

    fn reset() {
        opencode_v2::set_sweep_limits_for_tests(None);
        set_page_limits_for_tests(None);
        test_clock::set_step(Duration::ZERO);
    }

    /// The hours after `from`, up to midnight, at which a drain starts a pass.
    fn passes(source: &OpenCodeV2Source, state: &SharedState, from: i64) -> Vec<i64> {
        let midnight = (from.div_euclid(DAY) + 1) * DAY;
        let mut starts = Vec::new();
        let mut now = from;
        while now + FULL_INTERVAL < midnight {
            now += FULL_INTERVAL;
            if source.drain(state, now, &STOP).unwrap().full {
                starts.push((now - from) / FULL_INTERVAL);
                while !source.full_pass_reached_high_water() || source.sweep_probe().in_sweep {
                    source.drain(state, now, &STOP).unwrap();
                }
            }
        }
        starts
    }

    #[test]
    fn a_store_that_is_read_quickly_keeps_its_hourly_pass() {
        let (_temp, _conn, state, source) = store(Duration::ZERO);
        assert_eq!(passes(&source, &state, MORNING), (1..14).collect::<Vec<_>>());
        reset();
    }

    /// The tail records new and completed calls at once, however long the
    /// interval is, and leaves the cursor and mark of the last pass alone.
    #[test]
    fn a_costly_pass_waits_until_the_day_changes_while_the_tail_records_calls() {
        let (_temp, conn, state, source) = store(SLOW);
        let stored = || {
            state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT consumed_ordinal,open_row_floor,sweep_mark_rowid
                         FROM source_runtime WHERE source_key=?1",
                        [SOURCE_KEY],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap()
        };
        let before: (i64, Option<i64>, i64) = stored();
        let mut now = MORNING;
        for hour in 1..14 {
            now = MORNING + hour * FULL_INTERVAL;
            insert(&conn, &format!("new-{hour}"), now, &payload(now, true));
            insert(&conn, &format!("open-{hour}"), now, &payload(now, false));
            assert_eq!(poll_replay_tail(&source, &state, now).recorded, 1, "{hour}");
            conn.execute(
                "UPDATE session_message SET time_updated=?2,
                 data=json_set(data,'$.time.completed',?2) WHERE id=?1",
                params![format!("open-{hour}"), now + MINUTE],
            )
            .unwrap();
            let done = source.drain(&state, now + MINUTE, &STOP).unwrap();
            assert_eq!((done.full, done.recorded), (false, 1), "{hour}");
        }
        assert_eq!(stored(), before);
        assert_eq!(source.sweep_probe().last_full, Some(MORNING));

        // The interval ends with the UTC day, not after 24 hours.
        assert_eq!((now + FULL_INTERVAL).rem_euclid(DAY), 0);
        let midnight = source.drain(&state, now + FULL_INTERVAL, &STOP).unwrap();
        assert!(midnight.full);
        drain_full_sweep(&source, &state, now + FULL_INTERVAL);
        assert!(stored().0 > before.0 && stored().2 > before.2);
        reset();
    }

    /// A pass stays hourly while only the next one can settle something.
    #[test]
    fn an_owed_pass_stays_hourly_whatever_the_last_one_cost() {
        // The tail lost its place: the newest rows and every anchor are gone.
        let (_temp, conn, state, source) = store(SLOW);
        users(&conn, 201, 100, MORNING);
        assert!(!poll_replay_tail(&source, &state, MORNING + MINUTE).full);
        conn.execute("DELETE FROM session_message WHERE rowid>150", [])
            .unwrap();
        assert!(!poll_replay_tail(&source, &state, MORNING + 2 * MINUTE).full);
        assert!(source.sweep_probe().owed);
        assert_eq!(passes(&source, &state, MORNING), [1], "one pass settles it");
        reset();

        // More calls were in flight than the tail keeps in mind.
        let (_temp, conn, state, source) = store(SLOW);
        conn.execute(
            "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
             INSERT INTO session_message
             SELECT 'open-'||x,'session','assistant',x,?2,?2,?3 FROM n",
            params![
                i64::try_from(OPEN_CAP + 1).unwrap(),
                MORNING,
                payload(MORNING, false).to_string()
            ],
        )
        .unwrap();
        set_page_limits_for_tests(Some((OPEN_CAP + 2, 2_000)));
        poll_replay_tail(&source, &state, MORNING + MINUTE);
        assert!(source.sweep_probe().owed);
        conn.execute("DELETE FROM session_message WHERE id LIKE 'open-%'", [])
            .unwrap();
        assert_eq!(passes(&source, &state, MORNING), [1], "one pass settles it");
        reset();
    }

    /// The states behind `owed` that take many steps to reach in a store.
    #[test]
    fn each_state_that_relies_on_the_next_pass_is_owed() {
        let settled = || Cache {
            last_sweep_start: Some(100),
            verified: Some(SweepMark {
                rowid: 50,
                message_id: "mark".into(),
            }),
            tail_start: Some(50),
            evicted_at: Some(99),
            ..Cache::default()
        };
        assert!(!settled().pass_owed());
        type Change = fn(&mut Cache);
        let states: [(&str, Change); 6] = [
            ("evicted since the pass began", |c| c.evicted_at = Some(100)),
            ("unverified shrink", |c| c.unverified_shrink_at = Some(101)),
            ("a listed row was gone", |c| c.sweep_lost_rows = true),
            ("nothing proved", |c| c.last_sweep_start = None),
            ("rowids between mark and tail", |c| c.tail_start = Some(51)),
            ("no mark below the tail", |c| c.verified = None),
        ];
        for (state, change) in states {
            let mut cache = settled();
            change(&mut cache);
            assert!(cache.pass_owed(), "{state}");
        }
    }

    /// A page of a repeated pass starts nothing after 500 ms, and the pass goes
    /// on between ticks. A first read has no such limit.
    #[test]
    fn only_a_repeated_pass_ends_its_pages_by_time() {
        for (step, pages) in [(Duration::ZERO, 1), (SLOW, 20)] {
            let (_temp, path, conn) = database();
            users(&conn, 1, 200, MORNING - DAY);
            opencode_v2::set_sweep_limits_for_tests(Some((10, 1_000_000)));
            test_clock::set_step(step);
            let state = test_state();
            let source = OpenCodeV2Source::at(path);
            let first = drain_full_sweep(&source, &state, MORNING);
            assert_eq!(first.recorded, 0);
            assert_eq!(source.sweep_probe().last_full, Some(MORNING));

            source.require_full_pass();
            let mut drained = 0;
            loop {
                let page = source.drain(&state, MORNING + 1, &STOP).unwrap();
                assert!(page.full);
                drained += 1;
                if !source.sweep_probe().in_sweep {
                    break;
                }
                assert!(source.has_unread_history(), "after {drained} pages");
            }
            assert!(!source.has_unread_history());
            assert!(drained >= pages && (pages > 1 || drained == 1), "{step:?}: {drained}");
            reset();
        }

        // The first read of the same store takes as many pages as without a
        // clock, though each of its windows takes longer than the limit.
        let pages = [Duration::ZERO, SLOW].map(|step| {
            let (_temp, path, conn) = database();
            users(&conn, 1, 200, MORNING - DAY);
            opencode_v2::set_sweep_limits_for_tests(Some((10, 1_000_000)));
            test_clock::set_step(step);
            let state = test_state();
            let source = OpenCodeV2Source::at(path);
            let mut pages = 1;
            source.drain(&state, MORNING, &STOP).unwrap();
            while !source.full_pass_reached_high_water() {
                source.drain(&state, MORNING, &STOP).unwrap();
                pages += 1;
            }
            reset();
            pages
        });
        assert!(pages[0] > 1);
        assert_eq!(pages[0], pages[1]);
    }

    /// Calls are always in flight here, so only a pass that starts after
    /// midnight lets the multiplier's day complete. The loop below spends time
    /// like the refresher: after each page it rests as long as the page took.
    #[test]
    fn a_long_interval_does_not_delay_the_multipliers_day() {
        let (_temp, conn, state, source) = store(SLOW);
        let midnight = 1_001 * DAY;
        let drained_through = |end: i64| {
            state
                .with_conn(|conn| {
                    let stale: Vec<String> = conn
                        .prepare(crate::refresher::STALE_SOURCES_SQL)
                        .and_then(|mut statement| {
                            statement.query_map([end], |row| row.get(0))?.collect()
                        })
                        .map_err(|error| error.to_string())?;
                    Ok(!stale.iter().any(|source| source == SOURCE_KEY))
                })
                .unwrap()
        };
        let mut open: Option<String> = None;
        let mut turn = |now: i64| {
            if let Some(id) = open.take() {
                conn.execute(
                    "UPDATE session_message SET time_updated=?2,
                     data=json_set(data,'$.time.completed',?2) WHERE id=?1",
                    params![id, now],
                )
                .unwrap();
            }
            let id = format!("call-{now}");
            insert(&conn, &id, now, &payload(now, false));
            open = Some(id);
            poll_replay_tail(&source, &state, now);
        };

        let mut now = midnight - 3 * FULL_INTERVAL;
        while now < midnight {
            turn(now);
            assert!(!source.drain(&state, now, &STOP).unwrap().full);
            assert!(!drained_through(midnight), "claimed at {now}");
            now += 10 * MINUTE;
        }
        test_clock::set_step(Duration::from_secs(2));
        while !drained_through(midnight) {
            turn(now);
            let began = test_clock::now();
            source.drain(&state, now, &STOP).unwrap();
            let read = i64::try_from((test_clock::now() - began).as_millis()).unwrap();
            now += (2 * read).max(1_000);
            // `MULTIPLIER_SOURCE_WAIT_MS`: later, the day is recorded as incomplete.
            assert!(
                now < midnight + 2 * FULL_INTERVAL,
                "the day did not complete: {:?}",
                source.sweep_probe()
            );
        }
        let ledger = count(&state, "usage_event");
        assert!(ledger >= 18, "{ledger} calls before midnight");

        // The pass listed calls that finished before it read them. The tail has
        // read those, so they don't bring the next pass forward.
        assert!(source.cache.lock().unwrap().sweep_unread);
        for _ in 0..30 {
            now += 10 * MINUTE;
            turn(now);
            assert!(!source.drain(&state, now, &STOP).unwrap().full);
        }
        reset();
    }

    /// A listed row that is gone from its rowid, or replaced there, leaves the
    /// tail nothing to look up. Only the next pass finds a message that moved.
    /// A pass lists the store a second time before it ends, so this matters for
    /// a row that is lost after the second listing.
    #[test]
    fn a_row_lost_during_a_pass_keeps_the_next_one_hourly() {
        for (change, owed) in [
            ("UPDATE session_message SET time_updated=time_updated+1 WHERE rowid=150", false),
            ("DELETE FROM session_message WHERE rowid=150", true),
            ("UPDATE session_message SET id='other',time_updated=time_updated-1 WHERE rowid=150", true),
        ] {
            let (_temp, conn, state, source) = store(SLOW);
            let now = MORNING + MINUTE;
            insert(&conn, "last", now, &payload(now, true));
            let drain_until = |reached: &dyn Fn(&str) -> bool| loop {
                source.drain(&state, now, &STOP).unwrap();
                let cache = source.cache.lock().unwrap();
                if reached(&format!("{:?}", cache.full_progress.as_ref().unwrap())) {
                    break;
                }
            };
            source.require_full_pass();
            drain_until(&|pass| !pass.contains("position: ListCurrent"));
            conn.execute(
                "UPDATE session_message SET type='assistant',time_updated=?1,data=?2 WHERE rowid=150",
                params![now - 10, payload(now - 10, true).to_string()],
            )
            .unwrap();
            drain_until(&|pass| pass.contains("position: CatchUp(0)"));
            assert_eq!(conn.execute(change, []).unwrap(), 1, "{change}");
            drain_full_sweep(&source, &state, now + 1);
            assert!(source.cache.lock().unwrap().sweep_unread, "{change}");
            assert_eq!(source.sweep_probe().owed, owed, "{change}");
            reset();
        }
    }

    /// The fast lane never opens a declared store. Its new calls must not wait
    /// until a long pass over it ends.
    #[test]
    fn a_declared_store_records_new_calls_while_a_pass_repeats_its_history() {
        let (_temp, path, conn) = database();
        users(&conn, 1, 200, MORNING - DAY);
        opencode_v2::set_sweep_limits_for_tests(Some((10, 1_000_000)));
        test_clock::set_step(SLOW);
        let state =
            crate::refresher::thalamus_payer_join::test_state_without_payer_source();
        let source = v2_declared_source_for_payer_test(&path);
        let drain = |now| {
            source
                .drain_declared(&state, now, &STOP, ReadOptions::default(), &|_| None)
                .unwrap()
        };
        let stored = || {
            state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT consumed_ordinal,open_row_floor,sweep_mark_rowid
                         FROM declared_store_cursor",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap()
        };
        drain(MORNING);
        while !source.full_pass_reached_high_water() {
            drain(MORNING);
        }
        assert!(!drain(MORNING).full);
        let before: (i64, Option<i64>, i64) = stored();

        source.require_full_pass();
        assert!(drain(MORNING + 1).full);
        for call in 0..5 {
            let now = MORNING + 2 + call;
            insert(&conn, &format!("call-{call}"), now, &payload(now, true));
            let page = drain(now);
            assert!(page.full && source.sweep_probe().in_sweep, "{call}");
            assert_eq!(page.recorded, 1, "{call}");
            assert_eq!(stored(), before, "{call}");
        }
        reset();
    }

    /// While a finished call waits for its payer record, a pass can't store its
    /// cursor, and a restart would read everything since the stored one again.
    /// After two days of that, the next pass comes after an hour.
    #[test]
    fn a_cursor_held_for_payer_records_keeps_a_costly_pass_hourly() {
        for held in [true, false] {
            let (_temp, path, conn) = database();
            users(&conn, 1, 200, MORNING - DAY);
            opencode_v2::set_sweep_limits_for_tests(Some((10, 1_000_000)));
            test_clock::set_step(SLOW);
            let state = test_state();
            let source = v2_declared_source_for_payer_test(&path);
            let drain = |now| {
                state.note_payer_read(now);
                source
                    .drain_declared(&state, now, &STOP, ReadOptions::default(), &|_| None)
                    .unwrap()
            };
            for day in 0..3 {
                let now = MORNING + day * DAY;
                if held {
                    // Yesterday's call has given up waiting; this one starts.
                    insert(&conn, &format!("call-{day}"), now, &payload(now, true));
                }
                assert!(drain(now).full, "{held}, day {day}");
                while !source.full_pass_reached_high_water() || source.sweep_probe().in_sweep {
                    drain(now);
                }
                assert_eq!(source.payer_waiting(), usize::from(held), "day {day}");
                let next = drain(now + FULL_INTERVAL);
                assert_eq!(next.full, held && day == 2, "{held}, day {day}");
                assert!(!source.sweep_probe().owed, "{held}, day {day}");
            }
            reset();
        }
    }
}

/// A step whose tool runs for hours has no tokens and doesn't change until the
/// tool ends. It then has to be recorded without a full pass, also when the
/// reader was restarted in the meantime.
mod sleeping_calls {
    use super::*;

    /// 01:00 on a UTC day.
    const START: i64 = 1_000 * 24 * FULL_INTERVAL + FULL_INTERVAL;
    const MINUTE: i64 = 60_000;

    fn without_tokens(created: i64) -> Value {
        let mut data = payload(created, false);
        data["tokens"] = Value::Null;
        data
    }

    fn finish(conn: &Connection, id: &str, now: i64) {
        let changed = conn
            .execute(
                "UPDATE session_message SET time_updated=?2,data=json_set(data,
                 '$.time.completed',?2,'$.tokens',json('{\"input\":1,\"output\":2}')) WHERE id=?1",
                params![id, now],
            )
            .unwrap();
        assert_eq!(changed, 1);
    }

    fn sleeping(source: &OpenCodeV2Source) -> Vec<String> {
        source.cache.lock().unwrap().sleeping.keys().cloned().collect()
    }

    fn runtime(state: &SharedState) -> (bool, Option<i64>) {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT pending_unknown,multiplier_covered_through_ms FROM source_runtime
                     WHERE source_key=?1",
                    [SOURCE_KEY],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    #[test]
    fn a_full_tick_records_a_call_that_finishes_after_hours_of_silence() {
        for restart in [false, true] {
            let (_temp, path, conn) = database();
            insert(&conn, "first", START, &payload(START, true));
            insert(&conn, "long", START, &without_tokens(START));
            let state = test_state();
            let mut source = OpenCodeV2Source::at(&path);
            drain_full_sweep(&source, &state, START + 1);
            assert_eq!(poll_replay_tail(&source, &state, START + 2).recorded, 0);
            assert!(runtime(&state).0, "a call in flight holds the day");

            // Two passes later the durable cursor and floor are past the call.
            for hour in 1..=2 {
                let now = START + hour * FULL_INTERVAL + MINUTE;
                insert(&conn, &format!("later-{hour}"), now, &payload(now, true));
                poll_replay_tail(&source, &state, now);
                drain_full_sweep(&source, &state, now + 1);
                poll_replay_tail(&source, &state, now + 2);
            }
            let mut now = START + 2 * FULL_INTERVAL + 2 * MINUTE;
            if restart {
                source = OpenCodeV2Source::at(&path);
                drain_full_sweep(&source, &state, now);
                now += 1;
            }
            assert_eq!(sleeping(&source), ["long"]);
            assert!(!source.drain(&state, now, &STOP).unwrap().full);
            assert_eq!(sleeping(&source), ["long"], "a look-up keeps it");
            assert_eq!(source.sweep_probe().open, 0);
            assert!(!runtime(&state).0, "it doesn't hold the day any more");

            // It moves again, and is read like any call in flight.
            now += MINUTE;
            conn.execute(
                "UPDATE session_message SET time_updated=?1 WHERE id='long'",
                [now],
            )
            .unwrap();
            poll_replay_tail(&source, &state, now);
            assert_eq!(source.sweep_probe().open, 0, "the fast lane skips it");
            assert!(!source.drain(&state, now, &STOP).unwrap().full);
            assert_eq!(source.sweep_probe().open, 1);
            assert!(sleeping(&source).is_empty());
            finish(&conn, "long", now + 1);
            assert_eq!(poll_replay_tail(&source, &state, now + 1).recorded, 1);
        }
    }

    #[test]
    fn a_sleeping_call_is_forgotten_after_a_day_or_with_its_row() {
        let (_temp, path, conn) = database();
        for id in ["erased", "silent"] {
            insert(&conn, id, START, &without_tokens(START));
        }
        insert(&conn, "finishes", START, &without_tokens(START));
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        drain_full_sweep(&source, &state, START + 2 * FULL_INTERVAL);
        assert_eq!(sleeping(&source), ["erased", "finishes", "silent"]);

        conn.execute("DELETE FROM session_message WHERE id='erased'", [])
            .unwrap();
        // The first row was erased, so this tick reads the store once more.
        drain_full_sweep(&source, &state, START + 2 * FULL_INTERVAL + 1);
        let now = START + 2 * FULL_INTERVAL + 2;
        finish(&conn, "finishes", now);
        assert_eq!(source.drain(&state, now, &STOP).unwrap().recorded, 1);
        assert_eq!(sleeping(&source), ["silent"]);

        let day = START + 24 * FULL_INTERVAL;
        drain_full_sweep(&source, &state, day - 1);
        source.drain(&state, day - 1, &STOP).unwrap();
        assert_eq!(sleeping(&source), ["silent"]);
        assert!(!source.drain(&state, day, &STOP).unwrap().full);
        assert!(sleeping(&source).is_empty());
    }

    #[test]
    fn a_full_list_of_sleeping_calls_drops_the_oldest() {
        let mut calls: BTreeMap<_, _> = (0..=OPEN_CAP)
            .map(|row| {
                let rowid = i64::try_from(row).unwrap();
                (format!("call-{row}"), TailPending { rowid, open: false })
            })
            .collect();
        assert!(drop_oldest(&mut calls));
        assert_eq!(calls.len(), OPEN_CAP);
        assert!(!calls.contains_key("call-0") && calls.contains_key("call-1"));
        assert!(!drop_oldest(&mut calls));
    }
}
