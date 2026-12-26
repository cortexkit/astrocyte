//! Read marks: how far astrocyte has recorded the logs of another module.
//!
//! The module that writes the logs may erase what its mark covers, so a mark
//! must never cover something that hasn't been read. A mark is a time on this
//! computer's clock. After that clock is set back, new logs carry times that an
//! earlier mark already covers, although nobody has read them. A mark stored
//! ahead of the clock therefore counts as no mark until a complete pass replaces
//! it.

use rusqlite::{params, Connection, OptionalExtension, Transaction};

use crate::state::SharedState;

/// Store the mark of a complete pass that started at `read_at_ms`. It replaces
/// the earlier mark even when that one is later: the later one was made before
/// the clock was set back.
pub(crate) fn store_in_tx(
    tx: &Transaction<'_>,
    source_key: &str,
    watermark_ms: i64,
    read_at_ms: i64,
) -> Result<(), String> {
    tx.execute(
        "INSERT INTO read_watermark (source_key,watermark_ms,updated_at_ms) VALUES (?1,?2,?3)
         ON CONFLICT(source_key) DO UPDATE SET
             watermark_ms=excluded.watermark_ms,
             updated_at_ms=excluded.updated_at_ms",
        params![source_key, watermark_ms, read_at_ms],
    )
    .map_err(|error| format!("store {source_key} read watermark: {error}"))?;
    Ok(())
}

/// The source's mark in Unix milliseconds. `None` before its first complete
/// pass, and while the pass that stored the mark lies ahead of the clock.
pub(crate) fn current(
    connection: &Connection,
    source_key: &str,
    now_ms: i64,
) -> Result<Option<i64>, String> {
    connection
        .query_row(
            "SELECT watermark_ms FROM read_watermark WHERE source_key=?1 AND updated_at_ms<=?2",
            params![source_key, now_ms],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| format!("read {source_key} read watermark: {error}"))
}

/// Delete all marks when Astrocyte starts. While it was stopped, the clock can
/// have been wrong and corrected again. A log written meanwhile then carries a
/// time that a kept mark covers, although nobody has read it, and nothing shows
/// it. The first complete pass, seconds later, stores new marks.
pub(super) fn drop_at_start(state: &SharedState) -> Result<(), String> {
    drop_stored_after(state, i64::MIN).map(drop)
}

/// Delete the marks stored ahead of the clock. Otherwise such a mark would come
/// back once the clock has caught up, still without covering what was written in
/// between.
pub(super) fn drop_ahead_of_clock(state: &SharedState, now_ms: i64) -> Result<(), String> {
    let dropped = drop_stored_after(state, now_ms)?;
    if dropped > 0 {
        tracing::info!(
            dropped,
            "This computer's clock was set back; read watermarks wait for a new complete pass"
        );
    }
    Ok(())
}

/// Delete the marks of passes later than `at_ms`. Writes only if there are any.
fn drop_stored_after(state: &SharedState, at_ms: i64) -> Result<usize, String> {
    let found = state.with_conn(|connection| {
        connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM read_watermark WHERE updated_at_ms>?1)",
                [at_ms],
                |row| row.get::<_, bool>(0),
            )
            .map_err(|error| format!("look for outdated read watermarks: {error}"))
    })?;
    if !found {
        return Ok(0);
    }
    state.ordered_write(|tx| {
        let dropped = tx
            .execute("DELETE FROM read_watermark WHERE updated_at_ms>?1", [at_ms])
            .map_err(|error| format!("delete outdated read watermarks: {error}"))?;
        Ok((dropped, dropped > 0))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use serde_json::json;

    use super::*;
    use crate::refresher::{
        current_time_ms, hold_pricing_pass_for_test, opencode_thalamus_source, run_tick,
        thalamus_payer_source, FileSources, MultiplierStage, PricingBudget, PricingWalk,
        QueueReconciler, QUEUE_RECONCILE_CHUNK, QUEUE_RECONCILE_TICK_BUDGET,
    };
    use crate::state::test_state;

    const KEYS: [&str; 2] = [
        opencode_thalamus_source::SOURCE_KEY,
        thalamus_payer_source::SOURCE_KEY,
    ];

    fn stored(state: &SharedState, key: &str) -> Option<i64> {
        state
            .with_conn(|connection| current(connection, key, i64::MAX))
            .unwrap()
    }

    /// Also a mark that 0.1.0 left: it kept the later of two marks beside the
    /// time of the newer pass, so the mark alone doesn't look wrong.
    #[test]
    fn a_start_serves_no_mark_before_a_new_complete_pass() {
        let state = test_state();
        let now = current_time_ms();
        for (watermark, read_at) in [(now - 90_000, now - 30_000), (now, now - 3_600_000)] {
            state
                .ordered_write(|tx| {
                    for key in KEYS {
                        store_in_tx(tx, key, watermark, read_at)?;
                    }
                    Ok(((), true))
                })
                .unwrap();

            crate::hydrate_startup(&state);

            for key in KEYS {
                assert_eq!(stored(&state, key), None, "{key}");
            }
            assert_eq!(
                state.bus_publications().staged_watermark_for_test(),
                Some(json!({"watermark_ms": null}))
            );
        }
    }

    #[test]
    fn a_full_tick_deletes_marks_ahead_of_the_clock() {
        for ahead in KEYS {
            let state = test_state();
            let _hold = hold_pricing_pass_for_test(&state);
            let now = current_time_ms();
            state
                .ordered_write(|tx| {
                    for key in KEYS {
                        let read_at = if key == ahead { now + 3_600_000 } else { now };
                        store_in_tx(tx, key, read_at - 60_000, read_at)?;
                    }
                    Ok(((), true))
                })
                .unwrap();
            assert_eq!(stored(&state, ahead), Some(now + 3_540_000));

            run_tick(
                &state,
                &[],
                &FileSources::default(),
                None,
                &mut None,
                &mut MultiplierStage::new(None),
                &mut PricingWalk::new(PricingBudget::PER_TICK),
                &mut QueueReconciler::new(QUEUE_RECONCILE_CHUNK, QUEUE_RECONCILE_TICK_BUDGET),
                &AtomicBool::new(false),
            );

            for key in KEYS {
                let expected = (key != ahead).then_some(now - 60_000);
                assert_eq!(stored(&state, key), expected, "{key} with {ahead} ahead");
            }
            assert_eq!(
                state.bus_publications().staged_watermark_for_test(),
                Some(json!({"watermark_ms": null}))
            );
        }
    }
}
