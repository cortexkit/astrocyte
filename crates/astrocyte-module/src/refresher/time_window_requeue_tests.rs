//! The pricing pass's catch-up for calls refused `rate_time_banded` before
//! fusiform served the provider's price window schedule.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use astrocyte_core::catalog_client::{CatalogCallError, CatalogClient, CatalogConnection};
use fusiform_protocol::{CatalogGetRequest, CatalogGetResponse, StatusRequest, StatusResponse};

use super::pricing::tests::insert_event_unqueued;
use super::{run_pricing_walk, PricingBudget, PricingPass, PricingWalk};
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

/// One pricing pass on `walk`, which carries over between passes as in the
/// refresher loop. A fresh walk stands for a module that has just started.
fn pass(state: &SharedState, walk: &mut PricingWalk, at: i64) -> PricingPass {
    run_pricing_walk(state, at, &AtomicBool::new(false), walk).unwrap()
}

/// (priced, rescheduled, time_band_seeded) of a pass.
fn counts(pass: &PricingPass) -> (usize, usize, usize) {
    (pass.priced, pass.rescheduled, pass.time_band_seeded)
}

/// Move the rates version the rate cache is keyed on, as the refresher's
/// rates tick does when fusiform reports a new one.
fn move_rates_version(state: &SharedState, version: i64) {
    state
        .ordered_write(|tx| {
            astrocyte_core::rate_era::prepare(tx, version).map_err(|error| error.message())?;
            Ok(((), true))
        })
        .unwrap();
}

fn refused() -> ChargeRow {
    (
        "unpriced".into(),
        None,
        Some("rate_time_banded".into()),
        None,
        false,
    )
}

fn install(state: &SharedState, reply: CatalogGetResponse) -> Arc<ServedReply> {
    let fake = Arc::new(ServedReply {
        reply: Mutex::new(reply),
    });
    state
        .install_catalog(Some(CatalogClient::connect(fake.clone()).unwrap()))
        .unwrap();
    fake
}

/// A DeepSeek call refused `rate_time_banded` while the catalog served no
/// schedule is queued again by the first pass whose read serves a definition
/// covering it, repriced once at its peak rate by a head that supersedes the
/// refusal, and never queued again.
///
/// The passes share one walk, as in the refresher loop: a fresh walk would
/// stand for a restart before each pass, and the start-up seed would queue
/// the refused call on its own.
#[test]
fn the_pricing_pass_reprices_a_call_refused_before_its_schedule_exactly_once() {
    let state = test_state();
    let fake = install(&state, before_first_schedule());
    let mut walk = PricingWalk::new(PricingBudget::WHOLE_QUEUE);

    record_deepseek_call(&state, "ev-old", OLD_PEAK_CALL);
    let first = pass(&state, &mut walk, 1);
    assert_eq!(counts(&first), (1, 0, 0));
    assert_eq!(charge_rows(&state, "ev-old"), vec![refused()]);
    assert!(queued(&state).is_empty());

    // fusiform now serves DeepSeek's schedules. A new call's read brings them
    // to the pass, which queues the refused call.
    *fake.reply.lock().unwrap() = both_schedules();
    record_deepseek_call(&state, "ev-new", NEW_OFF_PEAK_CALL);
    let second = pass(&state, &mut walk, 2);
    assert_eq!(counts(&second), (1, 1, 0));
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
    let third = pass(&state, &mut walk, 3);
    assert_eq!(counts(&third), (1, 0, 0));
    let repriced: ChargeRow = (
        "priced".into(),
        Some(3_000),
        None,
        Some("rate.input.window.peak".into()),
        true,
    );
    assert_eq!(
        charge_rows(&state, "ev-old"),
        vec![refused(), repriced.clone()]
    );
    assert!(queued(&state).is_empty());

    let fourth = pass(&state, &mut walk, 4);
    assert_eq!(counts(&fourth), (0, 0, 0));
    assert_eq!(charge_rows(&state, "ev-old"), vec![refused(), repriced]);
}

/// Assert that each event holds exactly its first refusal and one priced head
/// that supersedes it: repriced once, never twice.
fn assert_repriced_once(state: &SharedState, event_ids: &[&str]) {
    for event_id in event_ids {
        let rows = charge_rows(state, event_id);
        assert_eq!(rows.len(), 2, "{event_id}: {rows:?}");
        assert_eq!(rows[0], refused(), "{event_id}");
        assert_eq!(rows[1].0, "priced", "{event_id}: {rows:?}");
        assert!(
            rows[1].1.is_some_and(|nanos| nanos > 0),
            "{event_id}: {rows:?}"
        );
        assert!(rows[1].4, "{event_id}: {rows:?}");
    }
}

/// Calls refused `rate_time_banded` are caught up once fusiform serves
/// DeepSeek's schedules even though no new DeepSeek call arrives: a module
/// that starts queues the newest refused call, its read brings the schedules,
/// and the catch-up queues the rest. Each call is repriced exactly once.
#[test]
fn the_seed_catches_up_refused_calls_without_a_new_call() {
    let state = test_state();
    let fake = install(&state, before_first_schedule());
    let calls = ["ev-a", "ev-b", "ev-c"];
    for (offset, event_id) in (0..).zip(calls) {
        record_deepseek_call(&state, event_id, OLD_PEAK_CALL + offset * 3_600_000);
    }
    let mut before_restart = PricingWalk::new(PricingBudget::WHOLE_QUEUE);
    assert_eq!(counts(&pass(&state, &mut before_restart, 1)), (3, 0, 0));
    for event_id in calls {
        assert_eq!(charge_rows(&state, event_id), vec![refused()]);
    }

    // fusiform now serves the schedules, but no DeepSeek call arrives to read
    // them. The module restarts.
    *fake.reply.lock().unwrap() = both_schedules();
    let mut walk = PricingWalk::new(PricingBudget::WHOLE_QUEUE);
    let seeded = pass(&state, &mut walk, 2);
    // The seed queued the newest refused call; the same pass priced it, and
    // its read brought the schedules that queue the other two.
    assert_eq!(counts(&seeded), (1, 2, 1));
    assert_repriced_once(&state, &["ev-c"]);
    assert_eq!(queued(&state), vec!["ev-a".to_string(), "ev-b".to_string()]);

    assert_eq!(counts(&pass(&state, &mut walk, 3)), (2, 0, 0));
    assert!(queued(&state).is_empty());
    assert_eq!(counts(&pass(&state, &mut walk, 4)), (0, 0, 0));
    assert_repriced_once(&state, &calls);

    // A later version move seeds again, but no refusal is left to queue.
    move_rates_version(&state, 2);
    assert_eq!(counts(&pass(&state, &mut walk, 5)), (0, 0, 0));
    assert!(queued(&state).is_empty());
    assert_repriced_once(&state, &calls);
}

/// While fusiform serves no schedule, the seed queues one refused call after
/// start and one per move of the rates version. That call is refused again,
/// and nothing is queued again until the version moves.
#[test]
fn without_a_served_schedule_the_seed_queues_one_call_per_rates_version() {
    let state = test_state();
    install(&state, before_first_schedule());
    let mut walk = PricingWalk::new(PricingBudget::WHOLE_QUEUE);
    record_deepseek_call(&state, "ev-a", OLD_PEAK_CALL);
    record_deepseek_call(&state, "ev-b", OLD_PEAK_CALL + 3_600_000);
    // The start-up seed ran before any call was refused.
    assert_eq!(counts(&pass(&state, &mut walk, 1)), (2, 0, 0));
    assert_eq!(counts(&pass(&state, &mut walk, 2)), (0, 0, 0));

    move_rates_version(&state, 2);
    assert_eq!(counts(&pass(&state, &mut walk, 3)), (1, 0, 1));
    assert!(queued(&state).is_empty());
    for at in 4..7 {
        assert_eq!(counts(&pass(&state, &mut walk, at)), (0, 0, 0));
    }
    assert!(queued(&state).is_empty());
    // Only the newest refused call was read again, and only once.
    assert_eq!(charge_rows(&state, "ev-a"), vec![refused()]);
    let refused_again: ChargeRow = (
        "unpriced".into(),
        None,
        Some("rate_time_banded".into()),
        None,
        true,
    );
    assert_eq!(
        charge_rows(&state, "ev-b"),
        vec![refused(), refused_again.clone()]
    );

    move_rates_version(&state, 3);
    assert_eq!(counts(&pass(&state, &mut walk, 7)), (1, 0, 1));
    assert_eq!(counts(&pass(&state, &mut walk, 8)), (0, 0, 0));
    assert_eq!(
        charge_rows(&state, "ev-b"),
        vec![refused(), refused_again.clone(), refused_again]
    );
    assert_eq!(charge_rows(&state, "ev-a"), vec![refused()]);
}

/// The seed queues nothing for DeepSeek when none of its calls is refused,
/// neither at start nor when the rates version moves.
#[test]
fn the_seed_queues_nothing_without_a_refused_call() {
    let state = test_state();
    install(&state, both_schedules());
    record_deepseek_call(&state, "ev-new", NEW_OFF_PEAK_CALL);
    let mut before_restart = PricingWalk::new(PricingBudget::WHOLE_QUEUE);
    assert_eq!(counts(&pass(&state, &mut before_restart, 1)), (1, 0, 0));
    let priced = charge_rows(&state, "ev-new");
    assert_eq!(priced.len(), 1);
    assert_eq!(priced[0].0, "priced");

    let mut walk = PricingWalk::new(PricingBudget::WHOLE_QUEUE);
    assert_eq!(counts(&pass(&state, &mut walk, 2)), (0, 0, 0));
    move_rates_version(&state, 2);
    assert_eq!(counts(&pass(&state, &mut walk, 3)), (0, 0, 0));
    assert!(queued(&state).is_empty());
    assert_eq!(charge_rows(&state, "ev-new"), priced);
}
