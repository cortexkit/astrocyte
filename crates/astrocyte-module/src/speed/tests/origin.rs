use super::*;
use crate::step_feed::record_steps_with_runner_for_test;
use astrocyte_core::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};

#[test]
fn speed_origin_runner_only_coverage_grows_from_attachment() {
    let state = test_state();
    state.speed().set_now_for_test(NOW);
    state.rebuild_recent_steps();
    let _attached = state.speed().attach();
    let at = NOW + 10_000;
    state.speed().set_now_for_test(at);
    announce(&state, "runner-only", at, output(700));
    state
        .ordered_write(|tx| {
            tx.execute("DELETE FROM source_runtime", [])
                .map_err(|error| error.to_string())?;
            for key in ["pi", "codex", "broca", "colliculus"] {
                ensure_runtime_row_in_tx(tx, key).map_err(|error| error.to_string())?;
                mark_current_in_tx(tx, key, key, at)?;
            }
            Ok(((), true))
        })
        .unwrap();

    let reply = read(&state);
    assert_eq!(covered(&reply), [10_000; 3]);
    assert_eq!(totals(&reply, MINUTE), (1, 700));
    assert_eq!(
        covered(&read_at(&state, NOW + 70_000)),
        [60_000, 70_000, 70_000]
    );
    let full = read_at(&state, NOW + HOUR_MS);
    assert_eq!(covered(&full), WINDOWS_MS);
    assert_eq!(totals(&full, HOUR), (1, 700));
    assert_eq!(full["live"], true);
}

#[test]
fn speed_origin_hides_file_duplicates_and_runner_replays_live_and_after_restart() {
    let state = test_state();
    let now = now_ms();
    state.speed().set_now_for_test(now - HOUR_MS);
    let _attached = state.speed().attach();
    state.speed().set_now_for_test(now);
    let at = now - 20_000;
    record(&state, "pi", "managed", at, Some(700));
    announce(&state, "superseded", at, output(1_500));
    assert_eq!(totals(&read(&state), MINUTE), (2, 2_200));

    let outside = |step_ref| TestStep {
        occurred_at_ms: at,
        output: Some(5_000),
        ..TestStep::now("session_a", step_ref)
    };
    record_steps_with_runner_for_test(
        &state,
        "pi",
        &[outside("superseded"), outside("outside-only")],
        false,
        None,
    )
    .unwrap();
    assert_eq!(totals(&read(&state), MINUTE), (1, 700));
    // The correction and the replay can append more file rows for the same
    // identities. Keep the managed correction and neither unmanaged step.
    record_levels(&state, "managed", Some("fast"), None);
    announce(&state, "superseded", at, output(1_500));
    announce(&state, "outside-only", at, output(1_500));
    let live = read(&state);
    assert_eq!(totals(&live, HOUR), (1, 700));
    assert_eq!(live["windows"][HOUR]["models"].as_array().unwrap().len(), 1);
    assert_eq!(live["windows"][HOUR]["models"][0]["service_tier"], "fast");

    let restarted = Speed::default();
    restarted.set_now_for_test(now - HOUR_MS);
    let _attached = restarted.attach();
    restarted.set_now_for_test(now);
    let replay = runner_step("superseded", at, output(1_500));
    // Exercise a replay both before loading the durable file and after it.
    restarted.announced(&replay, None, true);
    state
        .with_conn(|conn| restarted.load(conn).map_err(|error| error.to_string()))
        .unwrap();
    assert_eq!(json!(restarted.reply()), live);
    restarted.announced(&replay, None, true);
    assert_eq!(json!(restarted.reply()), live);

    // A newer managed record can reuse a step reference in another lineage.
    // Only that latest file row may undo the suppression.
    let mut managed: EventRecordRequest = serde_json::from_value(json!({
        "producer":"pi", "producer_ref":"superseded", "producer_lineage":"managed-session",
        "session":"managed-session", "occurred_at_ms":at,
        "charge_basis":"unknown", "measurements":[{"role":"output", "unit":"token",
            "kind":"billed", "source":"fixture", "quantity_units":300, "quantity_exponent":0}]
    }))
    .unwrap();
    managed.runner = Some("thalamus".into());
    state
        .ordered_write(|tx| {
            record_event_in_tx(tx, &managed, now, DeliveryPath::Read)
                .map_err(|error| format!("{error:?}"))?;
            Ok(((), true))
        })
        .unwrap();
    assert_eq!(totals(&read(&state), HOUR), (2, 1_000));
    state
        .with_conn(|conn| restarted.load(conn).map_err(|error| error.to_string()))
        .unwrap();
    assert_eq!(totals(&json!(restarted.reply()), HOUR), (2, 1_000));
}
