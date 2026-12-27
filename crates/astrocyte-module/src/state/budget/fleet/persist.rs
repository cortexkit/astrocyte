use super::{Arc, BTreeMap, MachineId, Received, Record, SharedState, SpendLimits};
use astrocyte_core::budget_fleet::{self, UnreadableRecord};
use serde_json::value::RawValue;

const MAX_MONTH_AGE_MS: i64 = 32 * 24 * 60 * 60_000;
const SAVE_HEARTBEAT_MS: i64 = 60 * 60_000;

/// A mirror of completed writes. The refresher can hold its lock while writing
/// because the bus and verdicts only touch the published in-memory totals.
#[derive(Default)]
pub(in crate::state::budget) struct StoredFleet {
    records: BTreeMap<MachineId, Arc<Received>>,
    unreadable: BTreeMap<MachineId, UnreadableRecord>,
    since_ms: Option<i64>,
    last_error: Option<String>,
}

pub(super) fn within_month(since_ms: i64, now: i64) -> bool {
    now.saturating_sub(since_ms) <= MAX_MONTH_AGE_MS
}

/// Whether the month of `record` can still be the current one in some time zone.
pub(super) fn month_can_count(record: &Record, now: i64) -> bool {
    within_month(record.month_start_ms, now)
}

/// Whether a computer is still shown with the others: for a month after its last
/// record, and while that one counts.
pub(super) fn is_listed(record: &Record, now: i64, settings: &SpendLimits) -> bool {
    within_month(record.written_at_ms, now) || still_counts(record, now, settings)
}

fn still_counts(record: &Record, now: i64, settings: &SpendLimits) -> bool {
    month_can_count(record, now)
        || record.media.iter().any(|row| {
            settings
                .media
                .iter()
                .any(|rule| super::super::media::matches_once(rule, row))
        })
}

fn same_payload(left: &str, right: &str) -> bool {
    fn members(text: &str) -> Option<BTreeMap<String, &RawValue>> {
        let mut fields = serde_json::from_str::<BTreeMap<String, &RawValue>>(text).ok()?;
        fields.remove("written_at_ms");
        Some(fields)
    }
    // Compare unknown members too, without interpreting numbers or nested data
    // a newer Tracker may have written. The original text is what we save.
    let (Some(left), Some(right)) = (members(left), members(right)) else {
        return left == right;
    };
    left.len() == right.len()
        && left.iter().all(|(key, value)| {
            right
                .get(key)
                .is_some_and(|other| value.get() == other.get())
        })
}

impl SharedState {
    pub(in crate::state) fn load_fleet_totals(&self) -> Result<(), String> {
        let (rows, unreadable, history) = self
            .with_budget_reader(|conn| {
                Ok((
                    budget_fleet::load_records(conn).map_err(|error| error.to_string())?,
                    budget_fleet::load_unreadable(conn).map_err(|error| error.to_string())?,
                    budget_fleet::load_computers(conn).map_err(|error| error.to_string())?,
                ))
            })
            .map_err(|error| format!("load saved fleet totals: {error}"))?;
        let mut records = BTreeMap::new();
        for row in rows {
            let decoded = Record::decode(row.record.as_bytes()).and_then(|record| {
                (record.computer.as_str() == row.computer)
                    .then_some(record)
                    .ok_or_else(|| "fleet totals computer does not match the saved key".into())
            });
            match decoded {
                Ok(record) => {
                    records.insert(
                        record.computer.clone(),
                        Arc::new(Received {
                            record,
                            text: row.record,
                            received_at_ms: row.received_at_ms,
                        }),
                    );
                }
                Err(error) => {
                    tracing::warn!(computer = row.computer, %error, "Ignored invalid saved fleet spend totals record")
                }
            }
        }
        // Only a valid ID is ever saved.
        let unreadable: BTreeMap<_, _> = unreadable
            .into_iter()
            .filter_map(|(computer, record)| Some((MachineId::parse(&computer).ok()?, record)))
            .collect();
        let mut stored = self
            .0
            .budget
            .fleet_disk
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        stored.since_ms = history.last().map(|entry| entry.since_ms);
        published.fleet.history = history;
        published.fleet.loaded = records.clone();
        stored.records = records;
        published.fleet.unreadable.clone_from(&unreadable);
        stored.unreadable = unreadable;
        Ok(())
    }

    pub(crate) fn save_fleet_totals(&self, now: i64) -> Result<(), String> {
        let mut stored = self
            .0
            .budget
            .fleet_disk
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let result = self.write_fleet_totals(now, &mut stored);
        let error = result.as_ref().err();
        if error != stored.last_error.as_ref() {
            if let Some(error) = error {
                tracing::warn!(%error, "Could not save fleet spend totals");
            }
            stored.last_error = error.cloned();
        }
        result
    }

    fn write_fleet_totals(&self, now: i64, stored: &mut StoredFleet) -> Result<(), String> {
        let (settings, records, unreadable, cutoffs, computers) = {
            let desired = self
                .0
                .desired
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let published = self
                .0
                .budget
                .published
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let fleet = &published.fleet;
            let saved = fleet.history.partition_point(|entry| {
                stored.since_ms.is_some_and(|since| entry.since_ms <= since)
            });
            // Until the retiring batch commits, a restart must still see the
            // previous identity so that it detects the copy again.
            let computers = if published.ledger.copy_retirement_pending() {
                Vec::new()
            } else {
                fleet.history[saved..].to_vec()
            };
            // Save replaced records too: a later identity or publication can
            // make a previously hidden computer count again.
            (
                desired.config.spend_limits.clone(),
                fleet.remotes.clone(),
                fleet.unreadable.clone(),
                fleet.replacement_cutoffs.clone(),
                computers,
            )
        };
        let keep = |received: &Received| is_listed(&received.record, now, &settings);
        // When a computer's ledger file is copied to a new computer, that one
        // names the old computer and the time of the change. The old computer's
        // record counts only if it was written after that time, or its spend
        // would count twice. When the saved copy and the current one lie on
        // different sides of that time, a restart would change whether the spend
        // counts, so the current one is saved at once, not within the hour.
        let replaced = |id: &MachineId, received: &Received| {
            cutoffs
                .get(id)
                .is_some_and(|cutoff| received.record.written_at_ms <= *cutoff)
        };
        let upserts: BTreeMap<_, _> = records
            .into_iter()
            .filter(|(id, received)| {
                keep(received)
                    && stored.records.get(id).is_none_or(|prior| {
                        !Arc::ptr_eq(prior, received)
                            && (received
                                .record
                                .written_at_ms
                                .saturating_sub(prior.record.written_at_ms)
                                > SAVE_HEARTBEAT_MS
                                || replaced(id, prior) != replaced(id, received)
                                || !same_payload(&received.text, &prior.text))
                    })
            })
            .collect();
        let deletes: Vec<_> = stored
            .records
            .iter()
            .filter(|(id, received)| !keep(received) && !upserts.contains_key(*id))
            .map(|(id, _)| id.clone())
            .collect();
        // A newer Tracker writes such a record about once a minute, too.
        let new_unreadable: BTreeMap<_, _> = unreadable
            .iter()
            .filter(|(id, record)| {
                stored.unreadable.get(id).is_none_or(|prior| {
                    record.seen_at_ms.saturating_sub(prior.seen_at_ms) > SAVE_HEARTBEAT_MS
                })
            })
            .collect();
        let readable_again: Vec<_> = stored
            .unreadable
            .keys()
            .filter(|id| !unreadable.contains_key(id))
            .cloned()
            .collect();
        if upserts.is_empty()
            && deletes.is_empty()
            && computers.is_empty()
            && new_unreadable.is_empty()
            && readable_again.is_empty()
        {
            return Ok(());
        }

        self.ordered_write(|tx| {
            for (id, received) in &upserts {
                budget_fleet::save_record(tx, id.as_str(), &received.text, received.received_at_ms)
                    .map_err(|error| error.to_string())?;
            }
            for id in &deletes {
                budget_fleet::delete_record(tx, id.as_str()).map_err(|error| error.to_string())?;
            }
            for (id, record) in &new_unreadable {
                budget_fleet::save_unreadable(tx, id.as_str(), record)
                    .map_err(|error| error.to_string())?;
            }
            for id in &readable_again {
                budget_fleet::delete_unreadable(tx, id.as_str())
                    .map_err(|error| error.to_string())?;
            }
            for entry in &computers {
                budget_fleet::save_computer(tx, entry).map_err(|error| error.to_string())?;
            }
            // These copies are not ledger writes and do not change the report projection.
            Ok(((), false))
        })?;
        for id in deletes {
            stored.records.remove(&id);
        }
        stored.records.extend(upserts);
        for id in &readable_again {
            stored.unreadable.remove(id);
        }
        let saved = new_unreadable.into_iter();
        stored
            .unreadable
            .extend(saved.map(|(id, record)| (id.clone(), record.clone())));
        if let Some(last) = computers.last() {
            stored.since_ms = Some(last.since_ms);
        }
        Ok(())
    }
}
