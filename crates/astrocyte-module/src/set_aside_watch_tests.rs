use super::*;
use crate::state::{test_state, SharedState};

const MINUTE: i64 = 60 * 1_000;
const HOUR: i64 = 60 * MINUTE;
/// Not on a full minute, so tests also cover the start of a bucket.
const NOW: i64 = 1_000 * HOUR + 17_000;

fn records(missing: usize, not_missing: usize) -> Vec<SetAsideRecord> {
    (0..missing + not_missing)
        .map(|index| SetAsideRecord {
            locator: format!("record:{index}"),
            reason: "test".into(),
            spending_missing: index < missing,
        })
        .collect()
}

/// A state without any source row, so only the watch can degrade its health.
fn state_without_sources() -> SharedState {
    let state = test_state();
    state
        .ordered_write(|tx| {
            tx.execute("DELETE FROM source_runtime", [])
                .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    state
}

fn health_reason(state: &SharedState, at: i64) -> Option<String> {
    let health = state.public_projection().health(at);
    assert_eq!(
        health.status,
        if health.degraded_reason.is_some() {
            "degraded"
        } else {
            "ok"
        }
    );
    assert_eq!(health.summary.is_some(), health.degraded_reason.is_some());
    health.degraded_reason
}

#[test]
fn nine_unread_records_are_fine_and_ten_are_not() {
    let state = state_without_sources();
    state.set_aside_watch().note("pi", NOW, &records(9, 0), 0);
    assert_eq!(health_reason(&state, NOW), None);
    state.set_aside_watch().note("pi", NOW, &records(1, 0), 0);
    assert_eq!(
        health_reason(&state, NOW).as_deref(),
        Some(
            "Pi: 10 of 10 new records in the last hour could not be read, so their spending is \
             missing. Updating CortexKit usually fixes this."
        )
    );
    assert_eq!(
        state.public_projection().health(NOW).summary.as_deref(),
        Some("New records of Pi could not be read, so spending may be missing. Updating CortexKit usually fixes this.")
    );
}

/// The comparison is what tells a changed form from a long history with some
/// old broken entries.
#[test]
fn unread_records_degrade_only_while_they_outnumber_recorded_calls() {
    let state = state_without_sources();
    let watch = state.set_aside_watch();
    watch.note("codex", NOW, &records(50, 0), 49);
    assert!(health_reason(&state, NOW).is_some());
    // Recording catches up, and the alarm ends without waiting for the hour.
    watch.note("codex", NOW + MINUTE, &[], 1);
    assert_eq!(health_reason(&state, NOW + MINUTE), None);
    watch.note("codex", NOW + 2 * MINUTE, &records(1, 0), 0);
    assert!(health_reason(&state, NOW + 2 * MINUTE).is_some());
}

/// Records that were read, or that say nothing about a call, are kept as
/// evidence but no spending is missing.
#[test]
fn records_whose_spending_is_not_missing_do_not_count() {
    let state = state_without_sources();
    let watch = state.set_aside_watch();
    watch.note("broca", NOW, &records(0, 5_000), 0);
    assert_eq!(health_reason(&state, NOW), None);
    watch.note("broca", NOW, &records(12, 5_000), 3);
    assert!(health_reason(&state, NOW)
        .unwrap()
        .starts_with("Model Runner: 12 of 15 new records"));
}

#[test]
fn the_alarm_ends_after_an_hour_without_another_drain() {
    let state = state_without_sources();
    state
        .set_aside_watch()
        .note("goose", NOW, &records(10, 0), 0);
    assert!(health_reason(&state, NOW + 58 * MINUTE).is_some());
    assert_eq!(health_reason(&state, NOW + HOUR), None);
}

/// Old records leave one minute at a time, not all at once with the newest.
#[test]
fn only_the_last_hour_is_counted() {
    let state = state_without_sources();
    let watch = state.set_aside_watch();
    watch.note("goose", NOW, &records(6, 0), 0);
    watch.note("goose", NOW + 30 * MINUTE, &records(6, 0), 0);
    assert!(health_reason(&state, NOW + 30 * MINUTE).is_some());
    assert_eq!(health_reason(&state, NOW + HOUR), None);
    watch.note("goose", NOW + HOUR, &records(4, 0), 0);
    assert!(health_reason(&state, NOW + HOUR)
        .unwrap()
        .contains("10 of 10"));
}

#[test]
fn a_clock_set_back_does_not_keep_the_alarm() {
    let state = state_without_sources();
    state
        .set_aside_watch()
        .note("goose", NOW + 48 * HOUR, &records(10, 0), 0);
    assert_eq!(health_reason(&state, NOW), None);
}

/// A healthy drain clears `producer_degraded` every time. The two must not
/// clear or replace each other.
#[test]
fn a_drain_failure_and_unread_records_are_reported_side_by_side() {
    let state = state_without_sources();
    state.set_aside_watch().note("pi", NOW, &records(10, 0), 0);
    state
        .set_aside_watch()
        .note("codex", NOW, &records(1_277, 0), 403);
    state.mark_producer_degraded("pi", "read failed".into());
    let unread = "Codex: 1,277 of 1,680 new records in the last hour could not be read, so their \
                  spending is missing. Pi: 10 of 10 new records in the last hour could not be \
                  read, so their spending is missing. Updating CortexKit usually fixes this.";
    assert_eq!(
        health_reason(&state, NOW),
        Some(format!("producer pi degraded: read failed; {unread}"))
    );
    state.clear_producer_degraded("pi");
    assert_eq!(health_reason(&state, NOW).as_deref(), Some(unread));
    state.set_aside_watch().forget("codex");
    assert!(health_reason(&state, NOW).unwrap().starts_with("Pi: "));
}

#[test]
fn every_source_has_a_name_for_people() {
    for key in crate::config::INGEST_SOURCES
        .into_iter()
        .chain(["opencode-v2"])
    {
        assert_ne!(display_name(key), key);
    }
}

#[test]
fn thousands_are_grouped() {
    for (number, text) in [
        (0, "0"),
        (999, "999"),
        (1_000, "1,000"),
        (45_678, "45,678"),
        (1_234_567, "1,234,567"),
    ] {
        assert_eq!(grouped(number), text);
    }
}
#[test]
fn set_aside_source_display_names_keep_saved_and_unknown_keys_distinct() {
    for (key, name) in [
        ("claude-code", "Claude Code"),
        (
            "claude-code-thalamus",
            "Claude Code in Third-Party Harnesses",
        ),
        ("pi-thalamus", "Pi in Third-Party Harnesses"),
        ("codex", "Codex"),
        ("opencode", "OpenCode"),
        ("opencode-thalamus", "OpenCode in Third-Party Harnesses"),
        ("thalamus-payer", "Third-Party Harnesses"),
        ("pi", "Pi"),
        ("gemini", "Gemini CLI"),
        ("goose", "Goose"),
        ("omp", "Oh My Pi"),
        ("kimi", "Kimi"),
        ("broca", "Model Runner"),
        ("colliculus", "Voice and Media"),
        ("opencode-v2", "OpenCode 2"),
        ("opencode2", "opencode2"),
        ("antigravity", "antigravity"),
        ("unknown-source", "unknown-source"),
    ] {
        assert_eq!(super::display_name(key), name);
    }
}
