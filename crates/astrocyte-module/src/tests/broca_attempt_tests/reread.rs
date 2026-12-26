//! Facts that an earlier version set aside are recorded once this one can read them.

use super::*;

/// The state an earlier version leaves behind: its cursor is past the facts,
/// and each of them is set aside.
fn set_aside_all(state: &SharedState, path: &Path, facts: i64) {
    let lineage = "attempt-vectors:1";
    state
        .ordered_write(|tx| {
            crate::refresher::harness_drain::ensure_runtime_row_in_tx(tx, BROCA_SOURCE_KEY)
                .map_err(|error| error.to_string())?;
            tx.execute(
                "UPDATE source_runtime SET lineage=?1,consumed_ordinal=?2,high_water_ordinal=?2,
                        last_success_ms=1,pending_known=0,pending_unknown=0
                 WHERE source_key='broca'",
                rusqlite::params![lineage, facts],
            )
            .map_err(|error| error.to_string())?;
            let records = (1..=facts)
                .map(|seq| crate::refresher::SetAsideRecord {
                    locator: locator(path, lineage, seq),
                    reason: format!("decode attempt of fact {seq}: missing field"),
                    spending_missing: true,
                })
                .collect::<Vec<_>>();
            crate::refresher::harness_drain::record_set_aside_in_tx(tx, "broca", &records, 1)?;
            Ok(((), true))
        })
        .unwrap();
}

fn full_tick(state: &SharedState, reader: &Arc<BrocaSource>) {
    run_iteration(
        state,
        &[Producer {
            client: Arc::clone(reader) as Arc<dyn SourceClient>,
            source_key: BROCA_SOURCE_KEY.into(),
        }],
        &AtomicBool::new(false),
    );
}

fn calls(state: &SharedState) -> Vec<(String, String)> {
    read_rows(
        state,
        "SELECT producer_ref,event_id FROM usage_event ORDER BY producer_ref",
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
}

#[test]
fn an_old_attempt_without_an_id_is_recovered_once_from_its_original_position() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "attempt-vectors", 1);
    let mut attempt = sample_rows(RETRIED)
        .into_iter()
        .find(|row| row["kind"] == "model_attempt" && row["usage_by_model"].is_array())
        .unwrap();
    attempt.as_object_mut().unwrap().remove("attempt_id");
    attempt["sent_at_ms"] = json!(47);
    attempt["recorded_at_ms"] = json!(98);
    attempt["usage_by_model"] = json!([{
        "provider":"example", "model":"one", "segment_fact_id":"prior",
        "usage":{"input_tokens":81, "output_tokens":17}
    }]);
    append_values(&path, &[attempt.clone()]);
    let state = test_state();
    set_aside_all(&state, &path, 1);
    let evidence = set_aside_rows(&state);
    assert_eq!(evidence.len(), 1);
    assert_eq!(source(&path).reread_page(&state, 100).unwrap(), 1);
    assert_eq!(source(&path).reread_page(&state, 101).unwrap(), 0);
    assert_eq!(set_aside_rows(&state), evidence);
    assert_eq!(count(&state, "usage_event"), 1);
    assert_eq!(count(&state, "rejected_delivery"), 0);
    let quantities = read_rows(
        &state,
        "SELECT m.role,m.quantity_units FROM measurement m JOIN usage_event e USING(event_key)
         JOIN broca_attempt_detail a USING(event_key)
         WHERE a.attempt_id IS NULL AND e.occurred_at_ms=47 AND a.recorded_at_ms=98 ORDER BY m.role",
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
    );
    assert_eq!(quantities, [("input".into(), 81), ("output".into(), 17)]);

    // A changed identity is a contradiction, not permission to reassign the call.
    attempt["attempt_id"] = json!("unexpected");
    let store = Connection::open(&path).unwrap();
    store
        .execute(
            "UPDATE export_facts SET segment_json=?1",
            [attempt.to_string()],
        )
        .unwrap();
    store
        .execute("UPDATE export_meta SET source_epoch=2", [])
        .unwrap();
    assert_eq!(drain(&state, &path).quarantined_redeliveries, 1);
    assert_eq!(count(&state, "usage_event"), 1);
    assert_eq!(count(&state, "rejected_delivery"), 1);
}

#[test]
fn facts_that_were_set_aside_are_recorded_exactly_once() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    load_vectors(RETRIED, &path);
    let facts = i64::try_from(sample_rows(RETRIED).len()).unwrap();
    // A fact of a form that this version doesn't know either.
    add_segment(
        &path,
        facts + 1,
        "future",
        r#"{"kind":"model_attempt","fact_id":"future","form":"new"}"#,
    );

    let expected = test_state();
    drain(&expected, &path);
    assert!(!calls(&expected).is_empty());

    let state = test_state();
    set_aside_all(&state, &path, facts + 1);
    let evidence = set_aside_rows(&state);
    full_tick(&state, &Arc::new(source(&path)));
    assert_eq!(calls(&state), calls(&expected));
    assert_eq!(
        state.set_aside_watch().counted(BROCA_SOURCE_KEY),
        (0, 0),
        "health counts new records only"
    );
    assert_eq!(
        count(&state, "broca_attempt_detail"),
        count(&expected, "broca_attempt_detail")
    );

    // The next starts find nothing new, and the evidence stays as it was.
    full_tick(&state, &Arc::new(source(&path)));
    assert_eq!(source(&path).reread_page(&state, 9).unwrap(), 0);
    assert_eq!(calls(&state), calls(&expected));
    assert_eq!(count(&state, "rejected_delivery"), 0);
    assert_eq!(set_aside_rows(&state), evidence);
}

/// Another database counts its facts anew, so the same position names another fact.
#[test]
fn facts_of_a_rebuilt_store_are_not_taken_for_the_old_ones() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    load_vectors(RETRIED, &path);
    let state = test_state();
    let facts = i64::try_from(sample_rows(RETRIED).len()).unwrap();
    set_aside_all(&state, &path, facts);
    Connection::open(&path)
        .unwrap()
        .execute("UPDATE export_meta SET source_instance_id='rebuilt'", [])
        .unwrap();
    assert_eq!(source(&path).reread_page(&state, 9).unwrap(), 0);
    assert_eq!(count(&state, "usage_event"), 0);
}

/// One tick tries a limited number of facts, and the next one goes on.
#[test]
fn a_long_list_is_tried_again_over_several_ticks() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("run-index.db");
    create_store(&path, "attempt-vectors", 1);
    let sample = sample_rows(LEGACY)
        .into_iter()
        .chain(sample_rows(RETRIED))
        .find(|row| row["kind"] == "model_attempt")
        .unwrap();
    let rows = (0..1_100)
        .map(|index| {
            let mut row = sample.clone();
            row["fact_id"] = json!(format!("fact-{index:04}"));
            row["usage_by_model"] = Value::Null;
            row
        })
        .collect::<Vec<_>>();
    append_values(&path, &rows);
    let state = test_state();
    set_aside_all(&state, &path, 1_100);
    let reader = source(&path);
    assert_eq!(reader.reread_page(&state, 9).unwrap(), 1_000);
    assert_eq!(reader.reread_page(&state, 9).unwrap(), 100);
    assert_eq!(reader.reread_page(&state, 9).unwrap(), 0);
    assert_eq!(count(&state, "usage_event"), 1_100);
}
