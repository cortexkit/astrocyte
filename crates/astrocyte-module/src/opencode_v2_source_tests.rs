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
