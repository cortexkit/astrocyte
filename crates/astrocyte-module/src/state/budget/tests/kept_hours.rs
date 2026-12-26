use super::*;
use astrocyte_core::budget_holds::HoldOwner;
use std::sync::atomic::Ordering;

fn unresolved(state: &SharedState) -> i64 {
    let published = state.0.budget.published.read().unwrap();
    published.unresolved_unmatched_metered_calls
}

fn link(state: &SharedState, id: &str) {
    state
        .ordered_write(|tx| {
            let key = tx
                .query_row(
                    "SELECT event_key FROM usage_event WHERE event_id=?1",
                    [id],
                    |row| row.get(0),
                )
                .unwrap();
            store::save_link(tx, key, "request", &HoldOwner::default(), NOW).unwrap();
            Ok(((), false))
        })
        .unwrap();
}

#[test]
fn budget_kept_hours_follow_a_link_that_commits_during_a_pass_and_its_removal() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    let id = ingest(&state, "unpriced", NOW, "metered_api");
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(unresolved(&state), 1);

    let writer = state.clone();
    state.pause_next_read_for_test(move |conn| {
        // Open the pass's snapshot, then commit a write it cannot see.
        conn.query_row("SELECT count(*) FROM usage_event", [], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap();
        link(&writer, &id);
    });
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(unresolved(&state), 1);
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(unresolved(&state), 0);

    state.with_budget_ledger(|ledger, _, _| ledger.stage_prune(Vec::new(), NOW + 1, 0));
    assert!(state.flush_budget_mirror().unwrap());
    state.reconcile_budget_at(NOW, zone("UTC"));
    assert_eq!(unresolved(&state), 1);
}

/// NOW is 2 January. December's unpriced call can no longer change the month
/// that the status shows.
#[test]
fn budget_status_counts_unpriced_calls_of_this_month_only() {
    let state = test_state();
    ingest(&state, "december", NOW - 2 * 86_400_000, "metered_api");
    ingest(&state, "january", NOW, "metered_api");
    let mut shown = Vec::new();
    for now in [NOW, NOW + 31 * 86_400_000] {
        state.reconcile_budget_at(now, zone("UTC"));
        let status =
            crate::ops::dispatch_with_clock(&state, "spend.limits.status", json!({}), || now)
                .unwrap();
        shown.push(status["unresolved_unmatched_metered_calls"].clone());
    }
    assert_eq!(shown, [json!(1), json!(0)]);
}

#[test]
fn a_started_budget_worker_does_not_read_the_whole_ledger() {
    let state = test_state();
    let budget = &state.0.budget;
    budget.check_every_pass.store(false, Ordering::Relaxed);
    ingest(&state, "call", now_ms(), "metered_api");
    let _worker = BudgetWorker::start(&state, Duration::from_millis(1)).unwrap();
    wait_until("the budget worker's first pass", || unresolved(&state) == 1);
    ingest(&state, "later", now_ms(), "metered_api");
    wait_until("a later pass", || unresolved(&state) == 2);
    assert_eq!(budget.checks.load(Ordering::Relaxed), 0);
}

#[test]
fn a_check_replaces_kept_hours_that_missed_a_write_and_names_them() {
    let state = test_state();
    let budget = &state.0.budget;
    budget.check_every_pass.store(false, Ordering::Relaxed);
    let id = ingest(&state, "unpriced", NOW, "metered_api");
    ingest(&state, "unchanged", NOW - 3_600_000, "metered_api");
    let pass = |check| {
        let upkeep = Upkeep {
            prune: false,
            check,
        };
        state.reconcile_budget_inner(NOW, Some(zone("UTC")), upkeep);
        unresolved(&state)
    };
    assert_eq!(pass(false), 2);

    // Without its trigger the write leaves no mark, as a forgotten writer would.
    state
        .with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER temp.budget_dirty_hour_link")
                .map_err(|error| error.to_string())
        })
        .unwrap();
    link(&state, &id);
    let logs = Warnings::default();
    let _subscriber = crate::test_support::listen_to_logs(logs.clone());
    assert_eq!(pass(false), 2);
    assert!(logs.0.lock().unwrap().is_empty());
    assert_eq!(pass(true), 1);
    assert_eq!(pass(false), 1);
    assert_eq!(pass(true), 1);
    assert_eq!(*logs.0.lock().unwrap(), ["2026-01-02T08Z"]);
}

const HOUR_MS: i64 = 3_600_000;

fn saved_rows(state: &SharedState) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row("SELECT count(*) FROM budget_hour_saved", [], |row| {
                row.get(0)
            })
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

/// How many hours the first pass took over, and how many it read.
fn first_pass(state: &SharedState) -> (usize, usize) {
    state.reconcile_budget_at(NOW, zone("UTC"));
    let reads = state.0.budget.hours.lock().unwrap().reads();
    (reads.saved, reads.hours)
}

#[test]
fn budget_restart_reads_only_hours_that_were_not_saved_or_were_linked_meanwhile() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    let linked = ingest(&state, "linked", NOW - 6 * HOUR_MS, "metered_api");
    ingest(&state, "unchanged", NOW - 5 * HOUR_MS, "metered_api");
    ingest(&state, "current", NOW, "metered_api");
    assert_eq!(first_pass(&state), (0, 3));

    // Memory doesn't know this link when the hours are saved.
    link(&state, &linked);
    assert_eq!(state.0.budget.wait(Instant::now()), Some(true));
    state.save_budget_hours(NOW, false).unwrap();
    assert_eq!(saved_rows(&state), 1);
    let pending = state.0.budget.signal.lock().unwrap().pending;
    assert!(!pending, "a save must not cause another pass");
    drop(state);

    let state = leased_test_state(&directory);
    assert_eq!(first_pass(&state), (1, 2));
    assert_eq!(unresolved(&state), 2);
    state.save_budget_hours(NOW, true).unwrap();
    assert_eq!(saved_rows(&state), 3);
    drop(state);

    let state = leased_test_state(&directory);
    assert_eq!(first_pass(&state), (3, 0));
    assert_eq!(unresolved(&state), 2);
}

#[test]
fn budget_worker_saves_the_current_hour_when_it_stops() {
    let directory = tempfile::tempdir().unwrap();
    let state = leased_test_state(&directory);
    ingest(&state, "current", now_ms(), "metered_api");
    crate::hydrate_startup(&state);
    drop(BudgetWorker::start(&state, Duration::from_secs(3_600)).unwrap());
    assert_eq!(saved_rows(&state), 1);
    drop(state);

    let state = leased_test_state(&directory);
    crate::hydrate_startup(&state);
    let reads = state.0.budget.hours.lock().unwrap().reads();
    assert_eq!((reads.saved, reads.measurements), (1, 0));
}

#[test]
fn budget_failed_save_leaves_the_store_and_the_totals_alone() {
    let state = test_state();
    let id = ingest(&state, "call", NOW - 5 * HOUR_MS, "metered_api");
    price(&state, &id);
    assert_eq!(first_pass(&state), (0, 1));
    let run = |sql: &str| {
        state
            .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
            .unwrap();
    };
    run(
        "CREATE TRIGGER reject_test_hour BEFORE INSERT ON budget_hour_saved
         BEGIN SELECT RAISE(ABORT,'hour rejected'); END;",
    );
    let error = state.save_budget_hours(NOW, false).unwrap_err();
    assert!(error.contains("hour rejected"), "{error}");
    assert_eq!(saved_rows(&state), 0);
    reconcile_and_compare(&state);

    run("DROP TRIGGER reject_test_hour");
    state.save_budget_hours(NOW, false).unwrap();
    assert_eq!(saved_rows(&state), 1);
}

/// The `hours` field of each warning logged on this thread.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

impl tracing::field::Visit for Warnings {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "hours" {
            self.0.lock().unwrap().push(format!("{value:?}"));
        }
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut self.clone());
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}
