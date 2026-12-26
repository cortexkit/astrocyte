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

    let fast = |now| {
        source
            .drain_in_lane(&state, now, &STOP, DrainMode::Fast)
            .unwrap()
    };
    source.drain(&state, 200, &STOP).unwrap();
    let first = fast(201);
    assert_eq!(first.multiplier_covered_through_ms, Some(169));

    let idle = fast(202);
    assert_eq!(
        (idle.recorded, idle.multiplier_covered_through_ms),
        (0, Some(169))
    );
}

fn v2_declared_source_for_payer_test(path: &std::path::Path) -> Follower {
    Follower::new(
        Layout::V2,
        Ok(path.to_path_buf()),
        StoreHome::Declared {
            source_key: super::super::opencode_thalamus_source::SOURCE_KEY,
            store: path.to_string_lossy().into_owned(),
        },
    )
}

#[test]
fn v2_replay_counts_the_queued_copy_already_recorded_by_another_reader() {
    let (_temp, path, conn) = database();
    let state = test_state();
    let declared = v2_declared_source_for_payer_test(&path);
    insert(&conn, "waiting", 10, &payload(10, true));
    let options = ReadOptions::default();
    let pending = declared
        .drain(&state, 20, &STOP, DrainMode::Full, &options)
        .unwrap();
    assert_eq!((pending.recorded, declared.payer_waiting()), (0, 1));

    insert(&conn, "another", 11, &payload(11, true));
    let other = OpenCodeV2Source::at(path).drain(&state, 21, &STOP).unwrap();
    assert_eq!(other.recorded, 2);

    declared.want_whole_look();
    let replay = declared
        .drain(&state, 22, &STOP, DrainMode::Full, &options)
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
    let options = ReadOptions::default();
    let pending = declared
        .drain(&state, 20, &STOP, DrainMode::Full, &options)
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
                 DELETE FROM opencode_position;",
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
