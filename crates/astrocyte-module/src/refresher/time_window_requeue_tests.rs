//! The pricing pass's catch-up for calls refused `rate_time_banded` before
//! fusiform served the provider's price window schedule.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use fusiform_protocol::{CatalogGetRequest, CatalogGetResponse, StatusRequest, StatusResponse};

use super::pricing::tests::insert_event_unqueued;
use super::run_pricing_pass;
use crate::state::{test_state, SharedState};

/// 2026-09-01 02:00 UTC, a Tuesday: peak under DeepSeek's first schedule.
const OLD_PEAK_CALL: i64 = 1_788_228_000_000;
/// 2026-09-14 11:00 UTC, a Monday: off-peak under the weekday schedule.
const NEW_OFF_PEAK_CALL: i64 = 1_789_383_600_000;

/// fusiform's `catalog.get` reply for `deepseek/deepseek-flash`, from the
/// golden served payloads at fusiform 62368b98 (the core crate's
/// `test-vectors/fusiform-62368b98`, pinned by its `SHA256SUMS`).
fn reply(vector: &[u8]) -> CatalogGetResponse {
    let case: serde_json::Value = serde_json::from_slice(vector).unwrap();
    serde_json::from_value(case["response"].clone()).unwrap()
}

fn before_first_schedule() -> CatalogGetResponse {
    reply(include_bytes!(
        "../../../astrocyte-core/test-vectors/fusiform-62368b98/deepseek-before-first-schedule.json"
    ))
}

fn both_schedules() -> CatalogGetResponse {
    reply(include_bytes!(
        "../../../astrocyte-core/test-vectors/fusiform-62368b98/deepseek-peak-both-schedules.json"
    ))
}

/// Serves `reply` to every dated read, stamped with the read's instant.
struct ServedReply {
    reply: Mutex<CatalogGetResponse>,
}

impl CatalogConnection for ServedReply {
    fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        Ok(serde_json::from_value(serde_json::json!({
            "source": "fake", "catalog_version": 1, "model_count": 0, "era_count": 0,
            "recent_polls": [], "history_begins_at_ms": 500, "rates_version": 1,
        }))
        .unwrap())
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        let mut reply = self.reply.lock().unwrap().clone();
        reply.resolved_at_ms = request.at_ms.unwrap_or(reply.resolved_at_ms);
        Ok(reply)
    }
}

fn record_deepseek_call(state: &SharedState, event_id: &str, occurred_at_ms: i64) {
    state
        .ordered_write(|tx| {
            insert_event_unqueued(
                tx,
                event_id,
                "deepseek",
                "account",
                occurred_at_ms,
                "metered_api",
                "deepseek-flash",
            )?;
            astrocyte_core::pricing::enqueue_if_unpriced_in_tx(tx, event_id)
                .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
}

/// (outcome, charge_nanos, unpriced_reason, fact key, supersedes) of every
/// charge row of the event, in the order written.
type ChargeRow = (String, Option<i64>, Option<String>, Option<String>, bool);

fn charge_rows(state: &SharedState, event_id: &str) -> Vec<ChargeRow> {
    state
        .with_conn(|conn| {
            conn.prepare(
                "SELECT outcome,charge_nanos,unpriced_reason,
                        json_extract(catalog_entry,'$.fact_key'),supersedes IS NOT NULL
                 FROM priced_charge
                 WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)
                 ORDER BY charge_key",
            )
            .and_then(|mut statement| {
                statement
                    .query_map([event_id], |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

fn queued(state: &SharedState) -> Vec<String> {
    super::pricing::tests::queued_event_ids(state)
}

/// A DeepSeek call refused `rate_time_banded` while the catalog served no
/// schedule is queued again by the first pass whose read serves a definition
/// covering it, repriced once at its peak rate by a head that supersedes the
/// refusal, and never queued again.
#[test]
fn the_pricing_pass_reprices_a_call_refused_before_its_schedule_exactly_once() {
    let state = test_state();
    let never_stop = AtomicBool::new(false);
    let fake = Arc::new(ServedReply {
        reply: Mutex::new(before_first_schedule()),
    });
    state
        .install_catalog(Some(CatalogClient::connect(fake.clone()).unwrap()))
        .unwrap();

    record_deepseek_call(&state, "ev-old", OLD_PEAK_CALL);
    let first = run_pricing_pass(&state, 1, &never_stop).unwrap();
    assert_eq!((first.priced, first.rescheduled), (1, 0));
    let refused: ChargeRow = (
        "unpriced".into(),
        None,
        Some("rate_time_banded".into()),
        None,
        false,
    );
    assert_eq!(charge_rows(&state, "ev-old"), vec![refused.clone()]);
    assert!(queued(&state).is_empty());

    // fusiform now serves DeepSeek's schedules. A new call's read brings them
    // to the pass, which queues the refused call.
    *fake.reply.lock().unwrap() = both_schedules();
    record_deepseek_call(&state, "ev-new", NEW_OFF_PEAK_CALL);
    let second = run_pricing_pass(&state, 2, &never_stop).unwrap();
    assert_eq!((second.priced, second.rescheduled), (1, 1));
    assert_eq!(
        charge_rows(&state, "ev-new"),
        vec![(
            "priced".into(),
            Some(1_500),
            None,
            Some("rate.input".into()),
            false
        )]
    );
    assert_eq!(queued(&state), vec!["ev-old".to_string()]);

    // The next pass reprices it at the window rate; its own read serves the
    // schedules again, and nothing is left to queue.
    let third = run_pricing_pass(&state, 3, &never_stop).unwrap();
    assert_eq!((third.priced, third.rescheduled), (1, 0));
    let repriced: ChargeRow = (
        "priced".into(),
        Some(3_000),
        None,
        Some("rate.input.window.peak".into()),
        true,
    );
    assert_eq!(
        charge_rows(&state, "ev-old"),
        vec![refused.clone(), repriced.clone()]
    );
    assert!(queued(&state).is_empty());

    let fourth = run_pricing_pass(&state, 4, &never_stop).unwrap();
    assert_eq!((fourth.priced, fourth.rescheduled), (0, 0));
    assert_eq!(charge_rows(&state, "ev-old"), vec![refused, repriced]);
}
