//! Recognise a call that a harness copied into another session, so that one
//! provider response is recorded once.
//!
//! When a user forks a session, OpenCode, Oh My Pi and Kimi CLI write the earlier
//! calls again under a new session, with their original times and token counts. Each copy has its own
//! ledger identity, so the ordinary redelivery check cannot match it. Whichever
//! copy is read first is recorded; the later ones are skipped before they
//! become events, so they leave no measurement, step detail or live-feed step.
//!
//! A copy that is already recorded is never skipped here. It goes on to the
//! ordinary redelivery check, which accepts it unchanged.

use std::collections::{BTreeSet, HashSet};
use std::path::Path;

use astrocyte_core::fact::event_id;
use astrocyte_core::ingest::EventRecordRequest;
use astrocyte_core::opencode_provider;
use astrocyte_readers::sessions::opencode::OpenCodeSessionTimes;
use rusqlite::{params, OptionalExtension, Transaction};

use super::opencode_source::CursorHome;
use super::thalamus_payer_join::WaitingCall;

/// Calls of the same producer, provider and model that started at the same
/// millisecond in another session. The index is named so that this stays one
/// seek per new call: another plan could read the producer's whole history.
const SAME_START_SQL: &str =
    "SELECT e.event_key,e.session,d.finish,e.producer_ref,e.vendor_request_id
     FROM usage_event e INDEXED BY usage_event_multiplier_scope_time
     LEFT JOIN step_detail d ON d.event_key=e.event_key
     WHERE e.producer=?1 AND e.provider IS ?2 AND e.occurred_at_ms=?3 AND e.model IS ?4
       AND e.session<>?5";

struct RecordedCall {
    event_key: i64,
    session: String,
    finish: Option<String>,
    producer_ref: String,
    vendor_request_id: Option<String>,
}

/// Recorded calls that could be the original of `request`. A call without a
/// start time or a session has none: neither can be compared, and looking for
/// undated calls would read every undated call of the producer. The original of
/// an OpenCode call can be recorded under OpenCode's own name for the provider,
/// so that name is looked up too.
fn recorded_at_same_start(
    tx: &Transaction<'_>,
    request: &EventRecordRequest,
) -> Result<Vec<RecordedCall>, String> {
    let (Some(started), Some(session)) = (request.occurred_at_ms, request.session.as_deref())
    else {
        return Ok(Vec::new());
    };
    let read = |provider: Option<&str>| {
        tx.prepare_cached(SAME_START_SQL)?
            .query_map(
                params![request.producer, provider, started, request.model, session],
                |row| {
                    Ok(RecordedCall {
                        event_key: row.get(0)?,
                        session: row.get(1)?,
                        finish: row.get(2)?,
                        producer_ref: row.get(3)?,
                        vendor_request_id: row.get(4)?,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()
    };
    let provider = request.provider.as_deref();
    let earlier = opencode_provider::earlier_name(&request.producer, provider);
    let mut calls = Vec::new();
    for provider in std::iter::once(provider).chain(earlier.map(Some)) {
        calls.extend(read(provider).map_err(|error| format!("look up a copied call: {error}"))?);
    }
    Ok(calls)
}

/// Whether both calls report the same token counts, and at least one count.
fn same_token_counts(
    tx: &Transaction<'_>,
    recorded: &RecordedCall,
    request: &EventRecordRequest,
) -> Result<bool, String> {
    type Count = (String, String, Option<i64>, Option<i32>);
    if request
        .measurements
        .iter()
        .all(|measurement| measurement.quantity_units.is_none())
    {
        return Ok(false);
    }
    let read = || {
        tx.prepare_cached(
            "SELECT role,unit,quantity_units,quantity_exponent FROM measurement WHERE event_key=?1",
        )?
        .query_map([recorded.event_key], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?
        .collect::<rusqlite::Result<BTreeSet<Count>>>()
    };
    let stored = read().map_err(|error| format!("read a copied call's token counts: {error}"))?;
    let incoming = request
        .measurements
        .iter()
        .map(|measurement| {
            (
                measurement.role.clone(),
                measurement.unit.clone(),
                measurement.quantity_units,
                measurement.quantity_exponent,
            )
        })
        .collect::<BTreeSet<_>>();
    Ok(stored == incoming)
}

/// Whether this exact call, not a copy of it, is already in the ledger.
fn already_recorded(tx: &Transaction<'_>, request: &EventRecordRequest) -> Result<bool, String> {
    let id = event_id(
        &request.producer,
        request.producer_lineage.as_deref(),
        &request.producer_ref,
    )
    .map_err(|error| format!("derive a copied call's identity: {error:?}"))?;
    tx.prepare_cached("SELECT 1 FROM usage_event WHERE event_id=?1")
        .and_then(|mut statement| statement.query_row([&id], |_| Ok(())).optional())
        .map(|found| found.is_some())
        .map_err(|error| format!("look up a copied call's identity: {error}"))
}

/// How a JSONL harness shows that two calls in different sessions are one
/// provider response. Every such harness copies the lines as they are, so a copy
/// also keeps its timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CopyRule {
    /// Oh My Pi: the provider's response id. When either copy lacks one, the
    /// entry id and every token count must be equal; forks keep entry ids.
    ResponseId,
    /// Kimi CLI: the message id, which is the provider's completion id and the
    /// call's own reference.
    MessageId,
}

impl CopyRule {
    /// Whether `request` is a copy of a call already recorded from another
    /// session, and is not recorded itself.
    pub(crate) fn is_copy(
        self,
        tx: &Transaction<'_>,
        request: &EventRecordRequest,
    ) -> Result<bool, String> {
        for recorded in recorded_at_same_start(tx, request)? {
            let same_reference = recorded.producer_ref == request.producer_ref;
            let same_response = match self {
                Self::MessageId => same_reference,
                Self::ResponseId => match (
                    known_id(&recorded.vendor_request_id),
                    known_id(&request.vendor_request_id),
                ) {
                    (Some(recorded), Some(incoming)) => recorded == incoming,
                    _ => same_reference && same_token_counts(tx, &recorded, request)?,
                },
            };
            if same_response {
                return Ok(!already_recorded(tx, request)?);
            }
        }
        Ok(false)
    }
}

fn known_id(id: &Option<String>) -> Option<&str> {
    id.as_deref().filter(|id| !id.is_empty())
}

/// Report skipped copies in the drain log. They are ordinary after a fork, so
/// they do not affect health.
pub(crate) fn log_skipped(source: &str, copies: usize) {
    if copies > 0 {
        tracing::info!(
            target: "drain",
            source,
            copies,
            "skipped calls copied from another session; each is already recorded once"
        );
    }
}

/// The copy check for one page read from the user's own OpenCode store.
///
/// Equal content alone does not prove a copy: a script can start identical
/// prompts in two sessions in the same millisecond. A copied call is also older
/// than the session it sits in, because a fork creates its session first and
/// keeps the messages' old times. A real call can never start before its own
/// session exists. So one of the two sessions must be younger than the call.
/// It can be either one, because the copy may have been read first.
pub(crate) struct OpenCodeCopies<'a> {
    /// `None` for a store another module declared. Its owner states where the
    /// copied history ends, and that cutoff is applied while reading.
    database: Option<&'a Path>,
    /// References of the calls that have a completed time. OpenCode 2 forks
    /// only completed calls, and an unfinished call's counts can still change.
    completed: HashSet<&'a str>,
    sessions: Option<OpenCodeSessionTimes>,
    pub(crate) skipped: usize,
}

impl<'a> OpenCodeCopies<'a> {
    pub(crate) fn new(
        home: &CursorHome,
        database: Option<&'a Path>,
        calls: &'a [WaitingCall],
    ) -> Self {
        Self {
            database: database.filter(|_| matches!(home, CursorHome::Runtime(_))),
            completed: calls
                .iter()
                .filter(|call| call.completed_at_ms.is_some())
                .map(|call| call.request.producer_ref.as_str())
                .collect(),
            sessions: None,
            skipped: 0,
        }
    }

    /// Whether to skip `request` as a copy of a recorded call. Counts the skip.
    pub(crate) fn skip(
        &mut self,
        tx: &Transaction<'_>,
        request: &EventRecordRequest,
    ) -> Result<bool, String> {
        let Some(database) = self.database else {
            return Ok(false);
        };
        if !self.completed.contains(request.producer_ref.as_str()) {
            return Ok(false);
        }
        let mut originals = Vec::new();
        for recorded in recorded_at_same_start(tx, request)? {
            // A stored call can lack its finish reason, so only two known and
            // different reasons tell the calls apart.
            let finish_differs = matches!(
                (&recorded.finish, &request.step_detail.finish),
                (Some(recorded), Some(incoming)) if recorded != incoming
            );
            if !finish_differs && same_token_counts(tx, &recorded, request)? {
                originals.push(recorded);
            }
        }
        if originals.is_empty() || already_recorded(tx, request)? {
            return Ok(false);
        }
        let times = match &self.sessions {
            Some(times) => times,
            None => self.sessions.insert(OpenCodeSessionTimes::open(database)?),
        };
        for session in request
            .session
            .iter()
            .chain(originals.iter().map(|original| &original.session))
        {
            if times.created_ms(session)? > request.occurred_at_ms {
                self.skipped += 1;
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The lookup runs for every new call, so it must seek on every column up
    /// to the start time, including a missing provider.
    #[test]
    fn the_copy_lookup_is_one_index_seek() {
        let plan = crate::state::test_state()
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(&format!("EXPLAIN QUERY PLAN {SAME_START_SQL}"))
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map(
                        params!["kimi", None::<String>, 1, None::<String>, "s"],
                        |row| row.get::<_, String>(3),
                    )
                    .map_err(|error| error.to_string())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|error| error.to_string());
                rows
            })
            .unwrap();
        assert_eq!(
            plan,
            [
                "SEARCH e USING INDEX usage_event_multiplier_scope_time \
                 (producer=? AND provider=? AND occurred_at_ms=? AND model=?)",
                "SEARCH d USING INTEGER PRIMARY KEY (rowid=?) LEFT-JOIN",
            ]
        );
    }
}
