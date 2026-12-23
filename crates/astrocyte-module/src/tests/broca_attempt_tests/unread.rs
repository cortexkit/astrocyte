//! Health says when most of what Model Runner newly writes can't be read.

use super::*;

const HOUR: i64 = 60 * 60 * 1_000;

/// Attempts of one call each. `form` is applied to every one of them.
fn attempts(from: usize, to: usize, form: impl Fn(&mut Value)) -> Vec<(i64, Value)> {
    let sample = sample_rows(RETRIED)
        .into_iter()
        .find(|row| row["kind"] == "model_attempt")
        .unwrap();
    (from..to)
        .map(|seq| {
            let mut row = sample.clone();
            row["fact_id"] = json!(format!("fact-{seq:05}"));
            row["usage_by_model"] = Value::Null;
            form(&mut row);
            (i64::try_from(seq).unwrap(), row)
        })
        .collect()
}

fn readable(_: &mut Value) {}

/// A renamed member, which this version can't decode.
fn renamed(row: &mut Value) {
    let id = row.as_object_mut().unwrap().remove("attempt_id").unwrap();
    row["request_id"] = id;
}

/// One transaction for all rows, because the tests write thousands.
fn add_all(path: &Path, rows: &[(i64, Value)]) {
    let mut connection = Connection::open(path).unwrap();
    let tx = connection.transaction().unwrap();
    for (seq, row) in rows {
        tx.execute(
            "INSERT INTO export_facts (export_seq,fact_id,run_id,segment_json)
             VALUES (?1,?2,'run-1',?3)",
            rusqlite::params![seq, row["fact_id"].as_str().unwrap(), row.to_string()],
        )
        .unwrap();
    }
    tx.execute(
        "UPDATE export_meta SET high_water=(SELECT MAX(export_seq) FROM export_facts)",
        [],
    )
    .unwrap();
    tx.commit().unwrap();
}

fn new_store(directory: &TempDir) -> PathBuf {
    let path = directory.path().join("run-index.db");
    create_store(&path, "attempt-vectors", 1);
    path
}

/// One tick of the refresher, on the real clock.
fn tick(state: &SharedState, path: &Path) {
    run_iteration(
        state,
        &[Producer {
            client: Arc::new(source(path)),
            source_key: BROCA_SOURCE_KEY.into(),
        }],
        &AtomicBool::new(false),
    );
}

fn reason_at(state: &SharedState, at: i64) -> Option<String> {
    state.public_projection().health(at).degraded_reason
}

fn reason(state: &SharedState) -> Option<String> {
    reason_at(state, crate::state::now_ms())
}

/// Every drain commits, so without the warning health would stay `ok` while
/// most of the spending is missing.
#[test]
fn a_renamed_member_degrades_health_until_the_hour_has_passed() {
    let directory = TempDir::new().unwrap();
    let path = new_store(&directory);
    add_all(&path, &attempts(1, 404, readable));
    add_all(&path, &attempts(404, 1_681, renamed));
    let state = test_state();
    tick(&state, &path);

    assert_eq!(count(&state, "usage_event"), 403);
    assert_eq!(set_aside_rows(&state).len(), 1_277);
    let text = "Model Runner: 1,277 of 1,680 new records in the last hour could not be read, so \
                their spending is missing. Updating CortexKit usually fixes this.";
    assert_eq!(reason(&state).as_deref(), Some(text));

    // Later drains find the source healthy. The same records seen again are
    // not counted twice, also not when a start tries them once more.
    for _ in 0..3 {
        tick(&state, &path);
        assert_eq!(state.producer_degraded_reason(BROCA_SOURCE_KEY), None);
        assert_eq!(reason(&state).as_deref(), Some(text));
    }

    // No drain runs in the next hour, so the source itself has become stale.
    assert_eq!(
        reason_at(&state, crate::state::now_ms() + HOUR).as_deref(),
        Some("ingest_freshness_unavailable")
    );
}

#[test]
fn a_long_history_with_some_broken_entries_stays_healthy() {
    let directory = TempDir::new().unwrap();
    let path = new_store(&directory);
    add_all(&path, &attempts(1, 31, renamed));
    add_all(&path, &attempts(31, 1_000, readable));
    let state = test_state();
    tick(&state, &path);
    assert_eq!(set_aside_rows(&state).len(), 30);
    assert_eq!(reason(&state), None);
}

/// Calls recorded in an earlier hour are redelivered when a source is read
/// from its start again. They must not hide that every new record is unread.
#[test]
fn calls_that_were_recorded_before_do_not_count_as_recorded() {
    let directory = TempDir::new().unwrap();
    let path = new_store(&directory);
    add_all(&path, &attempts(1, 101, readable));
    let state = test_state();
    let drain_at = |at| drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, at);
    drain_at(HOUR).unwrap();
    assert_eq!(reason_at(&state, HOUR), None);

    add_all(&path, &attempts(101, 111, renamed));
    state
        .ordered_write(|tx| {
            tx.execute(
                "UPDATE source_runtime SET lineage=NULL,consumed_ordinal=NULL,high_water_ordinal=NULL
                 WHERE source_key='broca'",
                [],
            )
            .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    assert_eq!(drain_at(3 * HOUR).unwrap().events_recorded, 100);
    assert_eq!(count(&state, "usage_event"), 100);
    assert!(reason_at(&state, 3 * HOUR)
        .unwrap()
        .starts_with("Model Runner: 10 of 10 new records"));
}

#[test]
fn a_tenth_unread_record_degrades_health() {
    let directory = TempDir::new().unwrap();
    let path = new_store(&directory);
    add_all(&path, &attempts(1, 10, renamed));
    let state = test_state();
    tick(&state, &path);
    assert_eq!(set_aside_rows(&state).len(), 9);
    assert_eq!(reason(&state), None);
    add_all(&path, &attempts(10, 11, renamed));
    tick(&state, &path);
    assert!(reason(&state).unwrap().contains(" 10 of 10 new records "));
}

/// The call is in the ledger already, so nothing is missing.
#[test]
fn segments_that_were_billed_before_do_not_degrade_health() {
    let samples = sample_rows(RETRIED);
    let billed = samples[0]["fact_id"].as_str().unwrap();
    let mut paid = Vec::new();
    let mut late = Vec::new();
    for index in 0..12 {
        let rename = |row: &Value| -> Value {
            let text = row
                .to_string()
                .replace(billed, &format!("segment-{index:02}"));
            serde_json::from_str(&text).unwrap()
        };
        let mut attempt = rename(&samples[3]);
        attempt["fact_id"] = json!(format!("attempt-{index:02}"));
        attempt["usage_by_model"][0]["usage"] = samples[0]["usage"].clone();
        paid.push((index + 1, attempt));
        let mut segment = rename(&samples[0]);
        segment.as_object_mut().unwrap().remove("usage_in_attempts");
        late.push((index + 13, segment));
    }
    let directory = TempDir::new().unwrap();
    let path = new_store(&directory);
    let state = test_state();
    let drain_at = |at| drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, at);
    add_all(&path, &paid);
    drain_at(HOUR).unwrap();
    assert_eq!(count(&state, "usage_event"), 12);

    add_all(&path, &late);
    drain_at(3 * HOUR).unwrap();
    let aside = set_aside_rows(&state);
    assert_eq!(aside.len(), 12);
    for (_, reason) in &aside {
        assert!(reason.starts_with("segment_already_billed:"), "{reason}");
    }
    assert_eq!(reason_at(&state, 3 * HOUR), None);
}

/// Neither an excluded nor an uninstalled source is read, so nothing about it
/// can be wrong any more.
#[test]
fn an_excluded_or_absent_source_does_not_stay_degraded() {
    for excluded in [true, false] {
        let directory = TempDir::new().unwrap();
        let path = new_store(&directory);
        add_all(&path, &attempts(1, 21, renamed));
        let state = test_state();
        tick(&state, &path);
        assert!(reason(&state).is_some());
        if excluded {
            crate::managed_settings::apply(
                &state,
                json!({"harness_ingest": {"enabled": true, "exclude": ["broca"]}}),
            )
            .unwrap();
            tick(&state, &path);
        } else {
            tick(&state, &directory.path().join("absent.db"));
        }
        assert_eq!(reason(&state), None, "excluded: {excluded}");
    }
}
