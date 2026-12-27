//! Read facts again that an earlier version of this program could not decode.
//!
//! The cursor moves past a fact that is set aside, so without this a Model
//! Runner that starts to write a new form first would cost the ledger every
//! call until this program learns it. Each start tries those facts once more.
//! The set-aside rows stay as evidence.

use std::collections::VecDeque;

use astrocyte_core::broca;
use astrocyte_readers::read_io;
use rusqlite::Connection;

use super::{
    encode_lineage, interrupt_on_stop, locator, readonly_uri, row_text, sqlite_error, BrocaRoot,
    BrocaSource, PullError, StoreRow, BROCA_SOURCE_KEY, FACT_ID_MARK,
};
use crate::refresher::{harness_drain, source_drain};
use crate::state::SharedState;

/// Facts tried again per full tick, so that the writer isn't held for long.
const PAGE: usize = 1_000;

pub(super) type Queue = VecDeque<(String, i64)>;

/// The lineage and position in a locator. A share's locator has no position at
/// its end, and its fact was decoded.
///
/// After an older copy of the store was put back, the position can name another
/// fact than the one set aside. That does no harm: a fact is recorded by its own
/// ID, and the read from the first fact would record the same one.
fn position(locator: &str) -> Option<(String, i64)> {
    let (store, position) = locator.rsplit_once(":export_seq:")?;
    let (_, lineage) = store.rsplit_once("\":")?;
    let export_seq = position
        .split_once(FACT_ID_MARK)
        .map_or(position, |(export_seq, _)| export_seq);
    Some((lineage.to_owned(), export_seq.parse().ok()?))
}

fn queue(conn: &Connection) -> rusqlite::Result<Queue> {
    // The other two reasons belong to facts that were decoded.
    let mut statement = conn.prepare(
        "SELECT locator FROM set_aside_record WHERE source_key=?1
           AND reason NOT LIKE 'segment_already_billed:%'
           AND reason NOT LIKE 'conflicting evidence for BROCA segment%'",
    )?;
    let mut positions = Vec::new();
    for locator in statement.query_map([BROCA_SOURCE_KEY], |row| row.get::<_, String>(0))? {
        positions.extend(position(&locator?));
    }
    positions.sort_unstable();
    positions.dedup();
    Ok(positions.into())
}

impl BrocaSource {
    /// Try one page, and return how many facts it recorded.
    pub(super) fn reread_page(&self, state: &SharedState, now_ms: i64) -> Result<usize, PullError> {
        let BrocaRoot::Path(path) = &self.root else {
            return Ok(0);
        };
        let mut pending = self
            .reread
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if pending.is_none() {
            let read = state.with_conn(|conn| queue(conn).map_err(|error| error.to_string()));
            *pending = Some(read.map_err(PullError::Store)?);
        }
        let pending = pending.as_mut().expect("the queue was just read");
        let Some((lineage, _)) = pending.front().cloned() else {
            return Ok(0);
        };
        // Taken off first: a page that fails is tried again at the next start.
        let mut export_seqs = Vec::new();
        while export_seqs.len() < PAGE {
            match pending.pop_front_if(|(of, _)| *of == lineage) {
                Some((_, export_seq)) => export_seqs.push(export_seq),
                None => break,
            }
        }

        let connection = read_io::connect(&readonly_uri(path)?)
            .map_err(|error| sqlite_error(&self.stop, "open BROCA store", error))?;
        let rows = interrupt_on_stop(&connection, &self.stop, || {
            let mut statement = connection.prepare(
                "SELECT m.source_instance_id,m.source_epoch,
                        f.export_seq,f.fact_id,f.segment_json
                 FROM export_meta m JOIN export_facts f
                 WHERE m.id=1 AND f.export_seq IN (SELECT value FROM json_each(?1))
                 ORDER BY f.export_seq",
            )?;
            let rows = statement
                .query_map([serde_json::json!(export_seqs).to_string()], |row| {
                    let store = encode_lineage(&row.get::<_, String>(0)?, row.get(1)?);
                    let fact = StoreRow {
                        export_seq: row.get(2)?,
                        fact_id: row_text(row.get_ref(3)?, "fact_id"),
                        segment_json: row_text(row.get_ref(4)?, "segment_json"),
                    };
                    Ok((store, fact))
                })?
                .collect::<rusqlite::Result<Vec<_>>>();
            rows
        })
        .map_err(|error| sqlite_error(&self.stop, "read BROCA facts again", error))?;
        drop(connection);
        let mut facts = rows
            .into_iter()
            // A rebuilt store counts its facts anew.
            .filter(|(store, _)| *store == lineage)
            .filter_map(|(_, row)| Some((row.export_seq, row.decode().ok()?)))
            .collect::<Vec<_>>();
        if facts.is_empty() {
            return Ok(0);
        }

        let (recorded, newly_seen) = state
            .ordered_tail_write(|tx| {
                let mut known = Ok(());
                facts.retain(|(_, fact)| {
                    let recorded = broca::fact_is_recorded(tx, fact.scope().0);
                    match recorded {
                        Ok(recorded) => !recorded,
                        Err(error) => {
                            known = Err(format!("look up a set-aside fact: {error:?}"));
                            false
                        }
                    }
                });
                known?;
                if facts.is_empty() {
                    return Ok(((source_drain::RecordedFacts::default(), Vec::new()), false));
                }
                let mut set_aside = Vec::new();
                let recorded = source_drain::record_broca_facts(
                    state,
                    tx,
                    &facts,
                    |export_seq| locator(path, &lineage, export_seq),
                    &mut set_aside,
                    now_ms,
                )?;
                let newly_seen = harness_drain::record_set_aside_in_tx(
                    tx,
                    BROCA_SOURCE_KEY,
                    &set_aside,
                    now_ms,
                )?;
                Ok(((recorded, newly_seen), true))
            })
            .map_err(PullError::Store)?;
        state.retire_ended_runs(recorded.ended);
        let recorded = recorded.events;
        // Health compares new records only. These are old, and thousands of them
        // could hide that the new ones can't be read either.
        harness_drain::warn_set_aside(BROCA_SOURCE_KEY, &newly_seen);
        if recorded != 0 {
            tracing::info!(
                calls = recorded,
                "recorded calls that were set aside before"
            );
        }
        Ok(recorded)
    }
}
