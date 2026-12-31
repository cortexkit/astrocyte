//! Summary and valuation maintenance have independent budgets, separate from tick scheduling.

use super::*;
use astrocyte_core::budget_periods::BudgetTimezone;
use astrocyte_core::report::ReportError;

fn interrupt_read_chunk(
    conn: &rusqlite::Connection,
    stop: &AtomicBool,
    work: impl FnOnce() -> Result<bool, ReportError>,
) -> Result<bool, ReportError> {
    interrupt_on_stop(conn, stop, || Ok(work()))?
}

/// Valuation owns a separate budget, so a stale list value never delays the
/// summary maintenance that serves existing recorded-spend reports.
pub(super) fn valuation_tick(
    state: &SharedState,
    valuations: &mut astrocyte_core::report::valuation::ValuationMaintenance,
    stop: &AtomicBool,
    budget: Duration,
) {
    use astrocyte_core::report::valuation::ValuationMaintenance;
    if stop.load(Ordering::Relaxed) {
        return;
    }
    let needed = state.with_read_op(|conn| {
        ValuationMaintenance::needs_prepare(conn).map_err(|error| {
            (
                "internal".into(),
                format!("valuation prepare check: {error:?}"),
            )
        })
    });
    let needed = match needed {
        Ok(needed) => needed,
        Err((_, error)) => {
            tracing::warn!(%error,"valuation preparation check failed");
            return;
        }
    };
    let result = if needed {
        state.ordered_write(|tx| {
            ValuationMaintenance::prepare(tx)
                .map_err(|error| format!("valuation prepare: {error:?}"))?;
            Ok(((), false))
        })
    } else {
        Ok(())
    };
    if let Err(error) = result {
        tracing::warn!(%error, "valuation preparation failed");
        return;
    }
    let started = std::time::Instant::now();
    while !stop.load(Ordering::Relaxed) && started.elapsed() < budget {
        let now = current_time_ms();
        let result = state.with_read_op(|conn| {
            valuations
                .read_chunk_with(conn, now, |work| interrupt_read_chunk(conn, stop, work))
                .map_err(|error| ("internal".into(), format!("valuation read: {error:?}")))
        });
        let ready = match result {
            Ok(ready) => ready,
            Err((_, error)) => {
                tracing::warn!(%error, "valuation chunk failed");
                return;
            }
        };
        if ready && !stop.load(Ordering::Relaxed) {
            if let Err(error) = state.ordered_write(|tx| {
                valuations
                    .publish(tx)
                    .map(|published| (published, false))
                    .map_err(|error| format!("valuation publish: {error:?}"))
            }) {
                tracing::warn!(%error, "valuation publication failed");
                return;
            }
        }
        if !valuations.has_pending() && !ready {
            break;
        }
    }
}

/// Fresh summary work follows ingestion and pricing, with short snapshot chunks
/// and a separate revision-checked writer transaction for publication.
///
/// Returns true when the budget ran out while hours still wait to be rebuilt,
/// so the caller may give the rebuild more time before the next full tick.
pub(super) fn summary_tick(
    state: &SharedState,
    summaries: &mut astrocyte_core::report::SummaryMaintenance,
    stop: &AtomicBool,
) -> bool {
    summary_tick_within(state, summaries, stop, Duration::from_millis(1_500))
}

/// Build the summaries of every hour that has calls. An hour is built once it has
/// ended, so the clock here is an hour ahead.
#[cfg(test)]
pub(crate) fn rebuild_summaries_for_test(state: &SharedState) {
    let mut summaries = astrocyte_core::report::SummaryMaintenance::default();
    let unfinished = summary_tick_at(
        state,
        &mut summaries,
        &AtomicBool::new(false),
        crate::test_support::HANG_GUARD,
        || current_time_ms() + 3_600_000,
    );
    assert!(!unfinished, "the summary rebuild did not finish");
}

pub(super) fn summary_tick_within(
    state: &SharedState,
    summaries: &mut astrocyte_core::report::SummaryMaintenance,
    stop: &AtomicBool,
    budget: Duration,
) -> bool {
    let started = std::time::Instant::now();
    if summary_tick_at(state, summaries, stop, budget, current_time_ms) {
        return true;
    }
    if stop.load(Ordering::Relaxed) || started.elapsed() >= budget {
        return false;
    }
    // Both projections use one zone snapshot so paid work cannot publish a
    // layout that the span walk never saw if the zone changes and changes back.
    let zone = state.allowance_time_zone();
    let span = span_step(state, summaries, stop, zone);
    if paid_tick(
        state,
        summaries,
        stop,
        budget.saturating_sub(started.elapsed()),
        current_time_ms,
        zone,
    ) || span
    {
        return true;
    }
    quota_hour_tick(
        state,
        summaries,
        stop,
        budget.saturating_sub(started.elapsed()),
    )
}

fn quota_hour_tick(
    state: &SharedState,
    summaries: &mut astrocyte_core::report::SummaryMaintenance,
    stop: &AtomicBool,
    budget: Duration,
) -> bool {
    let started = std::time::Instant::now();
    let mut slowest = Duration::ZERO;
    while !stop.load(Ordering::Relaxed) && started.elapsed().saturating_add(slowest) < budget {
        let batch_started = std::time::Instant::now();
        let more = summaries
            .quota_hours
            .step(current_time_ms(), |upkeep, hour| {
                state.ordered_tail_write(|tx| {
                    interrupt_on_stop(tx, stop, || Ok(upkeep.batch(tx, hour)))
                        .map_err(|error| error.to_string())?
                        .map(|batch| (batch, false))
                        .map_err(|error| format!("quota hour batch: {error}"))
                })
            });
        match more {
            Ok(false) => return false,
            Ok(true) => slowest = slowest.max(batch_started.elapsed()),
            Err(error) => {
                if !stop.load(Ordering::Relaxed) {
                    tracing::warn!(target: "summary", %error, "quota hour build failed");
                }
                return false;
            }
        }
    }
    !stop.load(Ordering::Relaxed)
}

fn summary_tick_at(
    state: &SharedState,
    summaries: &mut astrocyte_core::report::SummaryMaintenance,
    stop: &AtomicBool,
    budget: Duration,
    clock: impl Fn() -> i64,
) -> bool {
    let started = std::time::Instant::now();
    let mut slowest = Duration::ZERO;
    loop {
        if stop.load(Ordering::Relaxed) {
            return false;
        }
        let chunk = std::time::Instant::now();
        let now = clock();
        let ready = state.with_read_op(|conn| {
            summaries
                .read_chunk_with(conn, now, |work| interrupt_read_chunk(conn, stop, work))
                .map_err(|error| ("internal".into(), format!("summary read: {error:?}")))
        });
        let ready = match ready {
            Ok(ready) => ready,
            Err((_, error)) => {
                if !stop.load(Ordering::Relaxed) {
                    tracing::warn!(target: "summary", %error, "summary chunk failed; retry after one hour");
                    summaries.defer_after_error(now);
                }
                return false;
            }
        };
        if stop.load(Ordering::Relaxed) {
            return false;
        }
        if ready {
            let result = state.ordered_write(|tx| {
                let outcome = interrupt_on_stop(tx, stop, || Ok(summaries.publish(tx, now)))
                    .map_err(|error| error.to_string())?
                    .map_err(|error| format!("summary publish: {error:?}"))?;
                // Derived rows do not change the cached config/capacity projection.
                Ok((outcome, false))
            });
            match result {
                Ok(outcome) => {
                    if outcome.deferred {
                        tracing::warn!(target: "summary", hour=?outcome.hour,
                            "hour exceeds bounded summary publication; retaining live aggregation");
                    }
                    if outcome.mismatch {
                        tracing::warn!(target: "summary", hour=?outcome.hour,
                            examined=outcome.examined, "clean hourly summary differs from base facts; requeued");
                    }
                    if outcome.audit_completed {
                        tracing::info!(target: "summary", examined=outcome.examined,
                            hours=outcome.hours, mismatches=outcome.mismatches,
                            chunks=outcome.chunks, reduce_compare_ms=outcome.spent_ms,
                            max_step_ms=outcome.max_chunk_ms, elapsed_ms=outcome.audit_elapsed_ms,
                            "hourly summary full-ledger audit completed");
                    }
                }
                Err(error) => {
                    if !stop.load(Ordering::Relaxed) {
                        tracing::warn!(target: "summary", %error, "summary publication failed; retry after one hour");
                        summaries.defer_after_error(now);
                    }
                    return false;
                }
            }
        } else if !summaries.has_pending() {
            return false;
        }
        slowest = slowest.max(chunk.elapsed());
        if started.elapsed().saturating_add(slowest) > budget {
            return summaries.rebuild_backlog();
        }
    }
}

fn span_step(
    state: &SharedState,
    summaries: &mut astrocyte_core::report::SummaryMaintenance,
    stop: &AtomicBool,
    zone: BudgetTimezone,
) -> bool {
    let now = current_time_ms();
    let ready = state.with_read_op(|conn| {
        summaries
            .read_span(conn, now, zone.zone())
            .map_err(|error| {
                (
                    "internal".into(),
                    format!("attribution span check: {error:?}"),
                )
            })
    });
    match ready {
        Ok(true) if !stop.load(Ordering::Relaxed) => match state.ordered_write(|tx| {
            interrupt_on_stop(tx, stop, || Ok(summaries.publish_span(tx)))
                .map_err(|error| error.to_string())?
                .map(|published| (published, false))
                .map_err(|error| format!("attribution span publish: {error:?}"))
        }) {
            Ok(published) => return published,
            Err(error) if !stop.load(Ordering::Relaxed) => {
                tracing::warn!(target: "summary", %error, "attribution span publication failed");
            }
            Err(_) => (),
        },
        Err((_, error)) => {
            tracing::warn!(target: "summary", %error, "attribution span check failed")
        }
        _ => (),
    }
    false
}

fn paid_tick(
    state: &SharedState,
    summaries: &mut astrocyte_core::report::SummaryMaintenance,
    stop: &AtomicBool,
    budget: Duration,
    clock: impl Fn() -> i64,
    zone: BudgetTimezone,
) -> bool {
    let started = std::time::Instant::now();
    let mut slowest = Duration::ZERO;
    while !stop.load(Ordering::Relaxed) && started.elapsed().saturating_add(slowest) < budget {
        let chunk = std::time::Instant::now();
        let ready = state.with_read_op(|conn| {
            summaries
                .read_paid_with(conn, clock(), zone.zone(), |work| {
                    interrupt_read_chunk(conn, stop, work)
                })
                .map_err(|error| ("internal".into(), format!("paid call read: {error:?}")))
        });
        match ready {
            Ok(true) if !stop.load(Ordering::Relaxed) => {
                if let Err(error) = state.ordered_write(|tx| {
                    interrupt_on_stop(tx, stop, || Ok(summaries.publish_paid(tx)))
                        .map_err(|error| error.to_string())?
                        .map(|published| (published, false))
                        .map_err(|error| format!("paid call publish: {error:?}"))
                }) {
                    tracing::warn!(target: "summary", %error, "paid call publication failed");
                    return false;
                }
            }
            Ok(_) => return false,
            Err((_, error)) => {
                if !stop.load(Ordering::Relaxed) {
                    tracing::warn!(target: "summary", %error, "paid call build failed");
                }
                return false;
            }
        }
        slowest = slowest.max(chunk.elapsed());
    }
    !stop.load(Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::HANG_GUARD;

    #[test]
    fn idle_valuation_summary_and_paid_checks_start_no_watchers() {
        use astrocyte_core::report::{valuation::ValuationMaintenance, SummaryMaintenance};

        let state = crate::state::test_state();
        state
            .ordered_write(|tx| {
                tx.execute("UPDATE summary_audit_state SET next_due_ms=?1", [i64::MAX])
                    .map_err(|error| error.to_string())?;
                Ok(((), false))
            })
            .unwrap();
        let stop = AtomicBool::new(false);
        let mut summaries = SummaryMaintenance::default();
        let started = || super::super::queue::WATCHERS_STARTED.with(std::cell::Cell::get);
        let before = started();
        valuation_tick(
            &state,
            &mut ValuationMaintenance::default(),
            &stop,
            HANG_GUARD,
        );
        let valuation = started() - before;
        assert!(!summary_tick_at(
            &state,
            &mut summaries,
            &stop,
            HANG_GUARD,
            current_time_ms
        ));
        let summary = started() - before - valuation;
        assert!(!paid_tick(
            &state,
            &mut summaries,
            &stop,
            HANG_GUARD,
            current_time_ms,
            state.allowance_time_zone(),
        ));
        assert_eq!(
            (valuation, summary, started() - before - valuation - summary),
            (0, 0, 0)
        );
    }

    #[test]
    fn stop_interrupts_a_running_read_chunk_without_leaking_to_the_next_query() {
        use std::{sync::Arc, time::Instant};

        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        let stop = AtomicBool::new(false);
        let (entered, running) = std::sync::mpsc::sync_channel(1);
        let deadline = Instant::now() + HANG_GUARD;
        let timed_out = Arc::new(AtomicBool::new(false));
        let timed_out_in_sql = Arc::clone(&timed_out);
        conn.progress_handler(
            1_000,
            Some(move || {
                let _ = entered.try_send(());
                let expired = Instant::now() >= deadline;
                if expired {
                    timed_out_in_sql.store(true, Ordering::Relaxed);
                }
                expired
            }),
        )
        .unwrap();
        let result = std::thread::scope(|scope| {
            let stop = &stop;
            scope.spawn(move || {
                running.recv_timeout(HANG_GUARD).unwrap();
                stop.store(true, Ordering::Relaxed);
            });
            interrupt_read_chunk(&conn, stop, || {
                Ok(conn.query_row(
                    "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<1000000000)
                     SELECT count(*)>0 FROM n",
                    [],
                    |row| row.get(0),
                )?)
            })
        });
        assert!(
            matches!(result, Err(ReportError::Store(rusqlite::Error::SqliteFailure(error, _)))
            if error.code == rusqlite::ErrorCode::OperationInterrupted),
            "{result:?}"
        );
        assert!(
            !timed_out.load(Ordering::Relaxed),
            "the stop flag did not interrupt SQL"
        );
        conn.progress_handler(0, None::<fn() -> bool>).unwrap();
        assert_eq!(
            conn.query_row("SELECT 1", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
}
