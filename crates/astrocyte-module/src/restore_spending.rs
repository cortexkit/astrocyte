//! Replay the calls that only the taken-back ledger still has.

use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

use astrocyte_core::{
    ingest::{
        carry::RecordedCall, record_adjustment_in_tx, AdjustmentReason, AdjustmentRecordRequest,
        AdjustmentWriteContext, RecordDisposition,
    },
    pricing::establish_carried_currency_in_tx,
    usage_origin::UNMANAGED_PRODUCERS_SQL,
};
use rusqlite::{params, OptionalExtension, Transaction};

use crate::{
    refresher::{harness_drain, thalamus_payer_source::carry::Payer, SetAsideRecord},
    restore_check::{latest_schema, open_ledger, Undone, UNDONE_NAME},
    state::{now_ms, SharedState},
};

const BATCH_SIZE: i64 = 128;
const SOURCE: &str = "restore_undo";

#[cfg(test)]
mod tests;

#[derive(Debug)]
pub(crate) struct AwaitPricing {
    pub(crate) pending: BTreeSet<i64>,
    marker: PathBuf,
}

impl AwaitPricing {
    pub(crate) fn finish(self, state: &SharedState) {
        if let Err(error) = fs::remove_file(self.marker) {
            failed(state, &format!("remove the undo marker: {error}"));
        } else {
            state.finish_undo_spending();
        }
    }
}

/// Copy the calls before reading any source. Keep the marker until pricing has
/// had a chance to count them, so a restart during pricing keeps admission closed.
pub(crate) fn run(state: &SharedState, stop: &AtomicBool) -> Option<AwaitPricing> {
    let data = state.take_undo_import_folder()?;
    match import_calls(state, &data, stop, BATCH_SIZE, || {}) {
        Ok(imported) => imported,
        Err(reason) => {
            failed(state, &reason);
            None
        }
    }
}

fn failed(state: &SharedState, reason: &str) {
    tracing::warn!(%reason, "Could not count spending from before the undo");
    state.note_undo_import_failure(format!(
        "Spending from before the undo could not be counted: {reason}."
    ));
    state.finish_undo_spending();
}

fn import_calls(
    state: &SharedState,
    data: &Path,
    stop: &AtomicBool,
    batch_size: i64,
    mut after_batch: impl FnMut(),
) -> Result<Option<AwaitPricing>, String> {
    if stop.load(Ordering::Relaxed) {
        return Ok(None);
    }
    let marker = Undone::read(data).map_err(|error| error.to_string())?;
    let mut db = open_ledger(&marker.taken_back)
        .map_err(|error| format!("read the taken-back ledger: {error}"))?
        .ok_or("the taken-back ledger is missing")?;
    let snapshot = db.transaction().map_err(sql)?;
    let version: u32 = snapshot
        .query_row(
            "SELECT max(version) FROM cortexkit_schema_version WHERE namespace='astrocyte'",
            [],
            |r| r.get(0),
        )
        .map_err(sql)?;
    if u64::from(version) != latest_schema() {
        return Err(format!(
            "the taken-back ledger uses schema {version}, not {}",
            latest_schema()
        ));
    }
    let boundary: Option<i64> = snapshot
        .query_row(
            "SELECT last_event_key FROM restore_takeover WHERE id=1",
            [],
            |r| r.get(0),
        )
        .optional()
        .map_err(sql)?;
    let pending = if let Some(boundary) = boundary {
        let Some(pending) = copy_batches(
            state,
            &snapshot,
            boundary,
            stop,
            batch_size,
            &mut after_batch,
        )?
        else {
            return Ok(None);
        };
        pending
    } else {
        BTreeSet::new()
    };
    Ok(Some(AwaitPricing {
        pending,
        marker: data.join(UNDONE_NAME),
    }))
}

fn sql(error: rusqlite::Error) -> String {
    format!("read or write the spending ledger: {error}")
}

fn copy_batches(
    state: &SharedState,
    source: &Transaction<'_>,
    boundary: i64,
    stop: &AtomicBool,
    batch_size: i64,
    after_batch: &mut impl FnMut(),
) -> Result<Option<BTreeSet<i64>>, String> {
    let mut keys = source
        .prepare(&format!(
            "SELECT event_key FROM usage_event WHERE event_key>?1
         AND producer NOT IN ('broca','colliculus')
         AND (runner IS 'thalamus' OR producer NOT IN ({UNMANAGED_PRODUCERS_SQL}))
         ORDER BY event_key LIMIT ?2"
        ))
        .map_err(sql)?;
    let mut after = boundary;
    let mut pending = BTreeSet::new();
    while !stop.load(Ordering::Relaxed) {
        let batch = keys
            .query_map(params![after, batch_size], |row| row.get::<_, i64>(0))
            .map_err(sql)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(sql)?;
        let Some(&last) = batch.last() else {
            return Ok(Some(pending));
        };
        let calls = batch
            .into_iter()
            .map(|key| Call::read(source, key, boundary))
            .collect::<Result<Vec<_>, _>>()?;
        if stop.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let at = now_ms();
        let (recorded, set_aside, queued) = state.ordered_tail_write(|tx| {
            let mut recorded = 0;
            let mut set_aside = Vec::new();
            let mut queued = Vec::new();
            for call in &calls {
                let disposition = call.record(tx, &mut set_aside)?;
                if disposition == RecordDisposition::Recorded {
                    recorded += 1;
                }
                if disposition != RecordDisposition::QuarantinedRedelivery {
                    queued.extend(call.pending_metered_key(tx).map_err(sql)?);
                }
            }
            let evidence = harness_drain::record_set_aside_in_tx(tx, SOURCE, &set_aside, at)?;
            Ok(((recorded, evidence, queued), recorded != 0))
        })?;
        pending.extend(queued);
        harness_drain::note_committed(state, SOURCE, at, &set_aside, recorded);
        after = last;
        after_batch();
    }
    Ok(None)
}

struct Correction {
    adjustment_id: String,
    correction_id: Option<String>,
    recorded_at_ms: i64,
    request: AdjustmentRecordRequest,
}

impl Correction {
    fn read(source: &Transaction<'_>, key: i64, event_id: &str) -> rusqlite::Result<Vec<Self>> {
        source.prepare_cached(
            "SELECT adjustment_id,correction_id,recorded_at_ms,currency,amount_nanos,reason,occurred_at_ms,note
             FROM adjustment WHERE event_key=?1 AND origin='correction_ingest' ORDER BY rowid",
        )?.query_map([key], |row| {
            let reason = match row.get::<_, String>(5)?.as_str() {
                "vendor_restatement" => AdjustmentReason::VendorRestatement,
                "our_repricing" => AdjustmentReason::OurRepricing,
                "refund" => AdjustmentReason::Refund,
                "goodwill" => AdjustmentReason::Goodwill,
                "write_off" => AdjustmentReason::WriteOff,
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            Ok(Self {
                adjustment_id: row.get(0)?,
                correction_id: row.get(1)?,
                recorded_at_ms: row.get(2)?,
                request: AdjustmentRecordRequest {
                    event_id: event_id.into(),
                    currency: row.get(3)?,
                    amount_nanos: row.get(4)?,
                    reason,
                    occurred_at_ms: row.get(6)?,
                    note: row.get(7)?,
                },
            })
        })?.collect()
    }

    fn record(&self, tx: &Transaction<'_>, event_id: &str) -> Result<(), String> {
        if self.request.event_id != event_id {
            return Err("The correction's call identity changed during import.".into());
        }
        let id = self
            .correction_id
            .clone()
            .ok_or("The correction does not have a retry identity.")?;
        record_adjustment_in_tx(
            tx,
            &self.request,
            &AdjustmentWriteContext::correction_ingest(id),
            self.recorded_at_ms,
        )
        .map_err(|error| format!("Could not record the producer correction: {error:?}"))?;
        Ok(())
    }
}

struct Call {
    event: RecordedCall,
    payers: Vec<Payer>,
    corrections: Vec<Correction>,
}

impl Call {
    fn read(source: &Transaction<'_>, key: i64, boundary: i64) -> Result<Self, String> {
        let event = RecordedCall::read(source, key)
            .map_err(|error| format!("read carried call: {error:?}"))?;
        let payers = Payer::for_call(source, &event, boundary).map_err(sql)?;
        let corrections = Correction::read(source, key, &event.event_id).map_err(sql)?;
        Ok(Self {
            event,
            payers,
            corrections,
        })
    }

    fn pending_metered_key(&self, tx: &Transaction<'_>) -> rusqlite::Result<Option<i64>> {
        tx.prepare_cached(
            "SELECT e.event_key FROM usage_event e JOIN pricing_pending p USING(event_key)
             WHERE e.event_id=?1 AND e.charge_basis='metered_api'",
        )?
        .query_row([&self.event.event_id], |row| row.get(0))
        .optional()
    }

    fn record(
        &self,
        tx: &Transaction<'_>,
        set_aside: &mut Vec<SetAsideRecord>,
    ) -> Result<RecordDisposition, String> {
        let outcome = self
            .event
            .record(tx)
            .map_err(|error| format!("record carried call: {error:?}"))?;
        if outcome.disposition != RecordDisposition::Recorded {
            return Ok(outcome.disposition);
        }
        for payer in &self.payers {
            payer.record(tx)?;
        }
        if !self.corrections.is_empty() {
            if let Some(currency) = &self.event.currency {
                establish_carried_currency_in_tx(tx, &outcome.event_id, currency).map_err(sql)?;
            }
            for correction in &self.corrections {
                if let Err(reason) = correction.record(tx, &outcome.event_id) {
                    set_aside.push(SetAsideRecord {
                        locator: format!("correction:{}", correction.adjustment_id),
                        reason,
                        spending_missing: true,
                    });
                }
            }
        }
        Ok(outcome.disposition)
    }
}
