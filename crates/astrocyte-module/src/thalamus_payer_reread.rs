//! Try payer rows again that an earlier version of this program could not read.
//!
//! The cursor moves past a row that is set aside, so without this a THALAMUS that
//! starts to write a new form first would cost the ledger every call that has no
//! transcript until this program learns it. The mirror keeps all values of such a
//! row, so each start tries it once more without the payer store. The set-aside
//! rows stay as evidence.
//!
//! A transcript call that was recorded meanwhile keeps an unknown payer: a
//! recorded call is never rewritten.

use std::collections::VecDeque;

use rusqlite::{Connection, OptionalExtension, Transaction};

use super::{call_references, record_row, rowless_kind, sql, Record, SOURCE_KEY};
use crate::state::SharedState;
use astrocyte_core::fact::event_id;

/// Rows tried again per full read, so that the writer isn't held for long.
const PAGE: usize = 1_000;

/// The attempts still to try. `None` before the first full read.
pub(super) type Queue = Option<VecDeque<String>>;

/// Coverage names a set-aside row by its attempt, except for a row whose columns
/// couldn't be read. That one isn't in the mirror.
fn queue(conn: &Connection) -> rusqlite::Result<VecDeque<String>> {
    conn.prepare("SELECT identity FROM thalamus_payer_coverage WHERE kind='set_aside'")?
        .query_map([], |row| row.get(0))?
        .collect()
}

fn mirrored(tx: &Transaction<'_>, attempt: &str) -> rusqlite::Result<Option<Record>> {
    tx.prepare_cached(
        "SELECT seq,attempt_id,harness,session,request_kind,step_ref,recorded_at_ms,
                provider,model,charge_basis,auth_selection,account_ref,outcome,
                provider_request_id,provider_response_id,usage_json,admission_id,
                 paid_credits,provider_paid_credits,sign_in_provider,sign_in_method
         FROM thalamus_payer_record WHERE attempt_id=?1",
    )?
    .query_row([attempt], Record::from_row)
    .optional()
}

/// Try one page, and return how many rows became calls.
pub(super) fn page(state: &SharedState, pending: &mut Queue, at: i64) -> Result<usize, String> {
    let pending = match pending {
        Some(pending) => pending,
        None => pending.insert(state.with_conn(|conn| queue(conn).map_err(sql))?),
    };
    // Taken off first: a page that fails is tried again at the next start.
    let attempts: Vec<String> = pending.drain(..pending.len().min(PAGE)).collect();
    if attempts.is_empty() {
        return Ok(0);
    }
    let recorded = state.ordered_tail_write(|tx| {
        let before = tx.total_changes();
        let mut recorded = 0;
        for attempt in &attempts {
            let Some(record) = mirrored(tx, attempt).map_err(sql)? else {
                continue;
            };
            recorded += usize::from(record_again(state, tx, &record, at)?);
        }
        Ok((recorded, tx.total_changes() != before))
    })?;
    if recorded != 0 {
        tracing::info!(
            source = SOURCE_KEY,
            calls = recorded,
            "recorded calls that were set aside before"
        );
    }
    Ok(recorded)
}

/// Whether the row became a call of its own just now.
fn record_again(
    state: &SharedState,
    tx: &Transaction<'_>,
    record: &Record,
    at: i64,
) -> Result<bool, String> {
    let rowless = rowless_kind(&record.harness, &record.request_kind);
    let calls = call_references(
        &record.attempt_id,
        (&record.harness, &record.session),
        &record.request_kind,
        record.step_ref.as_deref(),
        record.usage_json.as_deref(),
        &record.model,
    );
    for (producer, lineage, reference) in calls {
        let event = event_id(producer, lineage, &reference)
            .map_err(|error| format!("derive the identity of a set-aside payer row: {error:?}"))?;
        let recorded: bool = tx
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM usage_event WHERE event_id=?1)")
            .map_err(sql)?
            .query_row([&event], |row| row.get(0))
            .map_err(sql)?;
        if recorded {
            if rowless {
                // An earlier start recorded it. This one may read it differently.
                return Ok(false);
            }
            continue;
        }
        // The row's turn was linked when it was set aside, without its calls. Runs
        // finds them through these, and only if they are there first.
        tx.prepare_cached(
            "INSERT INTO thalamus_payer_call_identity(attempt_id,event_id)
             SELECT attempt_id,?2 FROM thalamus_payer_run_link l WHERE attempt_id=?1
               AND NOT EXISTS (SELECT 1 FROM thalamus_payer_call_identity i
                               WHERE i.attempt_id=l.attempt_id AND i.event_id=?2)",
        )
        .map_err(sql)?
        .execute([&record.attempt_id, &event])
        .map_err(sql)?;
    }
    Ok(record_row(state, tx, record, at)?.is_none() && rowless)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use serde_json::json;

    use super::*;
    use crate::refresher::harness_drain::HarnessSource;
    use crate::refresher::thalamus_payer_source::ThalamusPayerSource;
    use crate::test_support::thalamus_payer::{fixture, insert_recorded_row};

    fn count(state: &SharedState, from: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(&format!("SELECT COUNT(*) FROM {from}"), [], |row| {
                    row.get(0)
                })
                .map_err(sql)
            })
            .unwrap()
    }

    /// An earlier version that didn't know `keep_warm` read the store, and
    /// THALAMUS has deleted its row since.
    #[test]
    fn a_payer_row_that_was_set_aside_is_recorded_once_after_an_update() {
        let (home, source, store, state) = fixture();
        let usage = json!({"usage":{"input_tokens":17,"output_tokens":11}}).to_string();
        let mut row = json!({
            "attempt_id":"warm", "harness":"pi", "session":"session-a",
            "request_kind":"a kind of the future", "recorded_at_ms":1_000,
            "provider":"anthropic", "model":"model-a", "charge_basis":"metered_api",
            "auth_selection":"login-a", "account_ref":"account-a", "usage_json":usage,
        });
        insert_recorded_row(&store, &row);
        row["attempt_id"] = json!("still-unknown");
        insert_recorded_row(&store, &row);
        let stop = AtomicBool::new(false);
        source.drain_for_health(&state, 100_000, &stop).unwrap();
        assert_eq!(count(&state, "usage_event"), 0);
        assert_eq!(count(&state, "set_aside_record"), 2);
        state
            .with_conn(|conn| {
                conn.execute_batch(
                    "DROP TRIGGER thalamus_payer_record_no_update;
                     UPDATE thalamus_payer_record SET request_kind='keep_warm'
                         WHERE attempt_id='warm';
                     INSERT INTO thalamus_payer_run_link(attempt_id,turn_id,run_id)
                         VALUES('warm','turn-a','run-a');",
                )
                .map_err(sql)
            })
            .unwrap();
        store.execute("DELETE FROM payer_record", []).unwrap();

        // The version that wrote the row down doesn't try it again by itself.
        source.drain_for_health(&state, 200_000, &stop).unwrap();
        assert_eq!(count(&state, "usage_event"), 0);
        for start in 0..2 {
            let source = ThalamusPayerSource::from_data_home(home.path().to_path_buf());
            for tick in 0..2 {
                let at = 300_000 + start * 60_000 + tick;
                assert_eq!(source.drain_for_health(&state, at, &stop), Ok(None));
                assert_eq!(count(&state, "usage_event"), 1);
            }
        }
        let call = "usage_event e JOIN measurement USING(event_key) \
             JOIN thalamus_payer_call_run r ON r.event_key=e.event_key \
             WHERE producer_ref='warm' AND occurred_at_ms=1000 AND work_class='owner-a' \
             AND charge_basis='metered_api' AND auth_selection='login-a' \
             AND account_ref='account-a' AND r.turn_id='turn-a' AND r.run_id='run-a' \
             AND role='input' AND quantity_units=17";
        assert_eq!(count(&state, call), 1);
        assert_eq!(count(&state, "rejected_delivery"), 0);
        assert_eq!(count(&state, "set_aside_record"), 2, "the evidence stays");
        // Old records don't count as what the last hour brought.
        assert_eq!(state.set_aside_watch().counted(SOURCE_KEY), (2, 0));
    }
}
