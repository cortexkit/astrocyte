//! Transactional payer selection and bounded, process-local transcript waits.

use std::collections::{BTreeMap, HashMap, HashSet};

use astrocyte_core::{
    claude_part,
    fact::{event_id, ChargeBasis},
    ingest::{EventRecordRequest, PI_CACHE_WRITE},
    report::DISMISSED_WITHOUT_COUNTS,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction};

use super::thalamus_payer_source::{
    count_coverage, mark_conflicts, payer_match, CacheSplitMatch, PayerMatch,
};

/// What the source of a measurement taken from a payer record starts with.
pub(crate) const PAYER_SOURCE_PREFIX: &str = "thalamus-payer.";
pub(crate) const PAYER_WAIT_MS: i64 = 600_000;
/// A call without counts of its own is lost if its row comes too late, and Thalamus
/// can write the row of a cut request well after ten minutes, such as after a restart.
pub(crate) const COUNTS_WAIT_MS: i64 = 3_600_000;
pub(crate) const MAX_WAITING_CALLS: usize = 10_000;

/// A completed transcript call. Completion is separate from the
/// event payload, whose occurrence time may be the start of a streamed call.
#[derive(Debug, Clone)]
pub(crate) struct WaitingCall {
    pub(crate) request: EventRecordRequest,
    pub(crate) completed_at_ms: Option<i64>,
    /// The transcript's native session id (Claude Code's own id) when
    /// `request.session` holds core's bound conversation id. Payer membership
    /// and deletion acknowledgements still use this native id.
    pub(crate) native_session: Option<String>,
    pub(crate) pi_location: Option<PiTranscriptLocation>,
    /// There is no transcript usage to record if the payer join fails.
    pub(crate) requires_payer_usage: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct PiTranscriptLocation {
    pub(crate) path: std::path::PathBuf,
    pub(crate) offset: u64,
}

impl WaitingCall {
    fn payer_wait_ms(&self) -> i64 {
        if self.requires_payer_usage {
            COUNTS_WAIT_MS
        } else {
            PAYER_WAIT_MS
        }
    }

    fn native_session(&self) -> Option<&str> {
        self.native_session
            .as_deref()
            .or(self.request.session.as_deref())
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct WaitQueue {
    waiting: BTreeMap<(String, Option<PiTranscriptLocation>), WaitingCall>,
    deferred_sessions: HashSet<String>,
}

/// The proposed queue and events belong to one ledger transaction. Record all
/// `ready` events before committing, then replace the reader's queue with
/// `next`. On any failure keep the original queue and reader resume state.
pub(crate) struct Resolution {
    pub(crate) ready: Vec<EventRecordRequest>,
    pub(crate) declared_pi: Vec<DeclaredPiCall>,
    pub(crate) next: WaitQueue,
    pub(crate) already_recorded: usize,
    /// Calls that had to wait but found the queue full.
    pub(crate) overflowed: usize,
}

pub(crate) struct DeclaredPiCall {
    pub(crate) location: PiTranscriptLocation,
    pub(crate) native_session: Option<String>,
    pub(crate) transcript_measurements: Vec<astrocyte_core::ingest::MeasurementInput>,
    pub(crate) request: EventRecordRequest,
}

impl Resolution {
    fn push_ready(&mut self, call: &WaitingCall, request: EventRecordRequest) {
        if let Some(location) = &call.pi_location {
            self.declared_pi.push(DeclaredPiCall {
                location: location.clone(),
                native_session: call.native_session().map(str::to_owned),
                transcript_measurements: call.request.measurements.clone(),
                request,
            });
        } else {
            self.ready.push(request);
        }
    }

    fn wait_for_payer(
        &mut self,
        tx: &Transaction<'_>,
        id: String,
        call: &WaitingCall,
        now: i64,
        looked_at: Option<i64>,
    ) -> Result<bool, String> {
        let wait = call.payer_wait_ms();
        let started = match call.completed_at_ms {
            Some(completed) if now.saturating_sub(completed) >= wait => completed,
            // Once a future timestamp becomes past, keep any earlier observation
            // so crossing the producer's clock cannot extend the wait.
            Some(completed) if completed <= now => {
                stored_first_seen(tx, &id)?.map_or(completed, |seen| seen.min(completed))
            }
            _ => first_seen(tx, &id, now)?,
        };
        // No row says something about the call only if somebody could look for it.
        if looked_at.is_none_or(|at| at.saturating_sub(started) < wait) {
            if self.next.len() < MAX_WAITING_CALLS {
                self.next
                    .waiting
                    .insert((id, call.pi_location.clone()), call.clone());
                return Ok(true);
            }
            self.overflowed += 1;
        }
        if !call.requires_payer_usage {
            count_coverage(tx, "without_payer", &id)?;
        }
        Ok(false)
    }
}

pub(crate) fn snapshot_wait_enabled(state: &crate::state::SharedState) -> bool {
    state
        .desired_config()
        .harness_ingest
        .ingests(super::thalamus_payer_source::SOURCE_KEY)
}

/// Whether the payer records could be read, for the calls that wait for one.
#[derive(Debug, Clone, Copy)]
pub(crate) enum PayerReads {
    /// The person excluded the payer records, so nobody is going to look.
    Excluded,
    /// When the last read began that succeeded, since this program started.
    LastSuccess(Option<i64>),
}

impl PayerReads {
    pub(crate) fn of(state: &crate::state::SharedState) -> Self {
        if snapshot_wait_enabled(state) {
            Self::LastSuccess(state.payer_read_at())
        } else {
            Self::Excluded
        }
    }

    /// Up to when somebody looked. A read dated after `now` was made before the
    /// clock was set back, and says nothing about the time since.
    fn looked_at(self, now: i64) -> Option<i64> {
        match self {
            Self::Excluded => Some(now),
            Self::LastSuccess(at) => at.filter(|at| *at <= now),
        }
    }
}

#[cfg(test)]
pub(crate) fn test_state_without_payer_source() -> crate::state::SharedState {
    let state = crate::state::test_state();
    let mut config = state.desired_config();
    config
        .harness_ingest
        .exclude
        .push(super::thalamus_payer_source::SOURCE_KEY.into());
    state.publish_desired(config, 1);
    state
}

impl WaitQueue {
    pub(crate) fn producer_refs(&self) -> impl Iterator<Item = &str> {
        self.waiting
            .values()
            .map(|call| call.request.producer_ref.as_str())
    }

    /// Keep the waits unreleased until a full drain can confirm the cutoff for
    /// the replaced journal.
    pub(crate) fn defer_sessions(&mut self, sessions: HashSet<String>) {
        self.deferred_sessions = sessions;
    }

    pub(crate) fn has_deferred_sessions(&self) -> bool {
        !self.deferred_sessions.is_empty()
    }

    pub(crate) fn discard_deferred_sessions(&mut self) {
        let sessions = std::mem::take(&mut self.deferred_sessions);
        if !sessions.is_empty() {
            self.waiting
                .retain(|_, call| !Self::deferred(&sessions, call));
        }
    }

    fn deferred(sessions: &HashSet<String>, call: &WaitingCall) -> bool {
        let session = if call.pi_location.is_some() {
            call.request.session.as_deref()
        } else {
            call.native_session()
        };
        session.is_some_and(|session| sessions.contains(session))
    }

    /// A refused declaration must not release calls queued under its owner.
    /// Full transcript scans can rediscover them once the declaration is valid.
    pub(crate) fn retain_recorded_sessions(&mut self, owners: &HashSet<String>) {
        self.waiting.retain(|_, call| {
            call.request
                .session
                .as_ref()
                .is_some_and(|owner| owners.contains(owner))
        });
    }

    pub(crate) fn retain_pi_locations(&mut self, keep: impl Fn(&std::path::Path) -> bool) {
        self.waiting.retain(|_, call| {
            call.pi_location
                .as_ref()
                .is_none_or(|location| keep(&location.path))
        });
    }

    /// Declared Pi folders acknowledge their owner, not the native Pi id.
    pub(crate) fn pending_recorded_sessions(&self) -> HashSet<String> {
        self.waiting
            .values()
            .filter_map(|call| call.request.session.clone())
            .collect()
    }

    /// Refresh only the recorded session of unrecorded calls from current
    /// declarations. Keep the native id for payer membership and deletion acks.
    pub(crate) fn update_recorded_sessions(&mut self, sessions: &HashMap<&str, &str>) {
        for call in self.waiting.values_mut() {
            let Some(native_session) = call.native_session() else {
                continue;
            };
            let Some(&session) = sessions.get(native_session) else {
                continue;
            };
            let native_session = native_session.to_owned();
            call.request.session = Some(session.to_owned());
            call.native_session = Some(native_session);
        }
    }

    pub(crate) fn remove_native_sessions(&mut self, sessions: &HashSet<&str>) {
        self.waiting.retain(|_, call| {
            call.native_session()
                .is_none_or(|session| !sessions.contains(session))
        });
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }
    /// The harness's own IDs of the messages whose calls wait.
    pub(crate) fn message_ids(&self) -> impl Iterator<Item = &str> {
        self.waiting
            .values()
            .filter_map(|call| call.request.step_detail.message_id.as_deref())
    }
    pub(crate) fn len(&self) -> usize {
        self.waiting.len()
    }

    /// Sessions still waiting cannot be acknowledged for deletion. A durable
    /// cursor or watermark must not advance past any of their waiting calls.
    pub(crate) fn pending_sessions(&self) -> HashSet<String> {
        self.waiting
            .values()
            .filter_map(WaitingCall::native_session)
            .map(str::to_owned)
            .collect()
    }

    /// Recheck existing waits before new calls on both the periodic full scan
    /// and the incremental scan of changed files, after the payer source has
    /// drained. This does not mutate the queue. Hold persisted read positions,
    /// deletion acknowledgements and watermarks until `next` is empty. A
    /// per-session acknowledgement may advance only for a session absent from
    /// `next.pending_sessions()`.
    pub(crate) fn resolve_in_tx(
        &self,
        tx: &Transaction<'_>,
        harness: &str,
        calls: &[WaitingCall],
        now_ms: i64,
        await_session_snapshot: bool,
        payer_reads: PayerReads,
    ) -> Result<Resolution, String> {
        self.resolve_with_early_stops(
            tx,
            harness,
            calls,
            now_ms,
            await_session_snapshot,
            payer_reads,
            &HashSet::new(),
        )
        .map(|(resolution, _)| resolution)
    }

    /// Also returns the positions of payer-settled responses in the ready list.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn resolve_with_early_stops(
        &self,
        tx: &Transaction<'_>,
        harness: &str,
        calls: &[WaitingCall],
        now_ms: i64,
        await_session_snapshot: bool,
        payer_reads: PayerReads,
        early_stops: &HashSet<usize>,
    ) -> Result<(Resolution, HashSet<usize>), String> {
        let looked_at = payer_reads.looked_at(now_ms);
        let mut early_ready = HashSet::new();
        let mut result = Resolution {
            ready: Vec::new(),
            declared_pi: Vec::new(),
            next: Self {
                waiting: BTreeMap::new(),
                deferred_sessions: self.deferred_sessions.clone(),
            },
            already_recorded: 0,
            overflowed: 0,
        };
        if !self.deferred_sessions.is_empty() {
            result.next.waiting.extend(
                self.waiting
                    .iter()
                    .filter(|(_, call)| Self::deferred(&self.deferred_sessions, call))
                    .map(|(key, call)| (key.clone(), call.clone())),
            );
        }
        for (incoming, call) in self.waiting.values().map(|call| (None, call)).chain(
            calls
                .iter()
                .enumerate()
                .map(|(index, call)| (Some(index), call)),
        ) {
            if Self::deferred(&self.deferred_sessions, call) {
                continue;
            }
            let request = &call.request;
            let id = event_id(
                &request.producer,
                request.producer_lineage.as_deref(),
                &request.producer_ref,
            )
            .map_err(|e| format!("derive waiting call identity: {e:?}"))?;
            // A transcript may redeliver a queued call while replaying a held
            // durable cursor. Keep its completion and payload; the roots reader
            // refreshes only the queued session attribution from declarations.
            let key = (id.clone(), call.pi_location.clone());
            if incoming.is_some() && self.waiting.contains_key(&key) {
                continue;
            }
            let early = incoming.is_some_and(|index| early_stops.contains(&index));
            if early && event_recorded(tx, &id)? {
                result.already_recorded += 1;
                continue;
            }
            if call.requires_payer_usage {
                if dismissed_without_counts(tx, &id)? {
                    continue;
                }
                if matches!(payer_reads, PayerReads::Excluded) {
                    count_coverage(tx, DISMISSED_WITHOUT_COUNTS, &id)?;
                    continue;
                }
            }
            // A Pi folder still needs its own token comparison when the response
            // is already recorded. It needs neither another payer lookup nor
            // another event. A location also keeps different copies from
            // suppressing each other while they wait for payer facts.
            if call.pi_location.is_some() && event_recorded(tx, &id)? {
                result.push_ready(call, request.clone());
                continue;
            }
            let native_session = call.native_session();
            let owner = payer_session_owner(tx, harness, native_session)?;
            let (Some(native_session), Some(owner)) = (
                native_session,
                owner.or_else(|| call.requires_payer_usage.then_some(None)),
            ) else {
                if early {
                    return Err("Claude Code stopped response lost its payer session".into());
                }
                if await_session_snapshot && call.native_session().is_some() {
                    let start = match request.occurred_at_ms.or(call.completed_at_ms) {
                        Some(start) => start,
                        None => first_seen(tx, &id, now_ms)?,
                    };
                    // Equal timestamps don't show whether the call began before the snapshot.
                    if looked_at.is_none_or(|begin| begin <= start) {
                        if call.pi_location.is_none() && event_recorded(tx, &id)? {
                            result.already_recorded += 1;
                            continue;
                        }
                        if result.next.waiting.contains_key(&key) {
                            continue;
                        }
                        if result.wait_for_payer(tx, id, call, now_ms, looked_at)? {
                            continue;
                        }
                    }
                }
                result.push_ready(call, request.clone());
                continue;
            };
            if let (Some(owner), Some(roots_owner)) =
                (owner.as_deref(), request.work_class.as_deref())
            {
                if roots_owner != owner {
                    count_coverage(tx, "owner_disagreement", &id)?;
                }
            }
            // A declaration may arrive after the call was recorded. Keep the
            // first payload, including an absent work class, on transcript replay.
            if call.pi_location.is_none() && event_recorded(tx, &id)? {
                result.already_recorded += 1;
                continue;
            }
            let mut ready = request.clone();
            // Only Claude Code, Pi and OpenCode have Thalamus declarations
            // today. Other local harnesses remain unmanaged until their host
            // coordinates declaration support with this reader.
            ready.runner = Some("thalamus".into());
            if ready.work_class.is_none() {
                ready.work_class = owner;
            }
            // No payer record names a call that was made inside a response: it
            // was paid by whoever paid for the response, so that record decides
            // and both calls wait for it.
            let response = claude_part::response_of(&request.producer, &request.producer_ref);
            let step = response.unwrap_or(&request.producer_ref);
            let payer = payer_match(tx, harness, native_session, step)?;
            // A response emitted early has no transcript counts to fall back
            // to. Retry the staged read if the mirror changed before recording.
            if early
                && !matches!(
                    &payer,
                    PayerMatch::Found {
                        counted_stop: true,
                        ..
                    }
                )
            {
                return Err(
                    "Claude Code stopped response lost its authoritative payer counts".into(),
                );
            }
            match payer {
                // The rest of the record describes the response, not this call:
                // its counts, its model, its speed and its budget hold.
                PayerMatch::Found {
                    basis,
                    auth,
                    account,
                    plan_credit,
                    ..
                } if response.is_some() => {
                    ready.charge_basis = basis;
                    ready.auth_selection = Some(auth);
                    ready.account_ref = account;
                    if let Some(credit) = plan_credit {
                        credit.attach_to(&mut ready, false);
                    }
                }
                PayerMatch::Found {
                    basis,
                    auth,
                    account,
                    admission_id,
                    plan_credit,
                    cache_split,
                    stopped_usage,
                    reported_usage,
                    provider_model,
                    requested_mode,
                    ..
                } => {
                    ready.charge_basis = basis;
                    ready.auth_selection = Some(auth);
                    ready.account_ref = account;
                    ready.budget_request_id = admission_id;
                    if let Some((provider, model)) = provider_model {
                        if let Some(mode) = requested_mode {
                            // The payer states the model and namespace the speed
                            // applies to; a host may use a local provider alias.
                            // A speed the transcript says was served still
                            // decides over the one the payer asked for.
                            ready.provider = Some(provider);
                            ready.model = Some(model);
                            ready.step_detail.requested_mode = Some(mode);
                        } else if ready.provider.as_deref() == Some(provider.as_str())
                            && ready.model.as_ref().is_some_and(|model| !model.is_empty())
                        {
                            ready.model = Some(model);
                        }
                    }
                    if let Some(credit) = plan_credit {
                        credit.attach_to(&mut ready, true);
                    }
                    let usage = if call.requires_payer_usage {
                        stopped_usage.or(reported_usage)
                    } else {
                        stopped_usage
                    };
                    if let Some(usage) = usage {
                        ready.measurements = usage.measurements;
                        ready.step_detail.estimated_measurements = usage.estimated_measurements;
                    } else if !call.requires_payer_usage
                        && !apply_cache_split(&mut ready, cache_split)?
                    {
                        count_coverage(tx, "cache_split_mismatch", &id)?;
                    }
                }
                PayerMatch::Conflict => {
                    mark_conflicts(tx, harness, native_session, step, now_ms)?;
                    unknown(&mut ready);
                }
                PayerMatch::Missing => {
                    if result.next.waiting.contains_key(&key) {
                        continue;
                    }
                    if result.wait_for_payer(tx, id.clone(), call, now_ms, looked_at)? {
                        continue;
                    }
                    unknown(&mut ready);
                }
            }
            if call.requires_payer_usage && ready.measurements.is_empty() {
                count_coverage(tx, DISMISSED_WITHOUT_COUNTS, &id)?;
            } else {
                if early {
                    early_ready.insert(result.ready.len());
                }
                result.push_ready(call, ready);
            }
        }
        Ok((result, early_ready))
    }
}

pub(super) fn payer_session_owner(
    conn: &Connection,
    harness: &str,
    session: Option<&str>,
) -> Result<Option<Option<String>>, String> {
    conn.query_row(
        "SELECT owner_principal FROM thalamus_payer_session WHERE harness=?1 AND session=?2",
        params![harness, session],
        |row| row.get(0),
    )
    .optional()
    .map_err(|e| e.to_string())
}

fn dismissed_without_counts(tx: &Transaction<'_>, id: &str) -> Result<bool, String> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM thalamus_payer_coverage WHERE kind=?1 AND identity=?2)",
        [DISMISSED_WITHOUT_COUNTS, id],
        |row| row.get(0),
    )
    .map_err(|error| error.to_string())
}

fn event_recorded(tx: &Transaction<'_>, id: &str) -> Result<bool, String> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM usage_event WHERE event_id=?1)",
        [id],
        |row| row.get(0),
    )
    .map_err(|error| error.to_string())
}

/// Replace the transcript's cache write by the payer's two parts. Returns whether
/// the two agree; if they don't, the transcript's counts stay.
fn apply_cache_split(
    request: &mut EventRecordRequest,
    split: CacheSplitMatch,
) -> Result<bool, String> {
    let split = match split {
        CacheSplitMatch::Missing => return Ok(true),
        CacheSplitMatch::Disagreement => return Ok(false),
        CacheSplitMatch::Agreed(split) => split,
    };
    // The transcript must supply one exact total, or the two parts that Pi's
    // reader takes from it. Unknown or fractional measurements and any other
    // division cannot authorize replacing its cache-write facts.
    let (mut total, mut short, mut long) = (None, None, None);
    for write in request
        .measurements
        .iter()
        .filter(|m| m.role == "cache_write")
    {
        let part = match write.unit.as_str() {
            "token" => &mut total,
            "token_cache_5m" if write.source == PI_CACHE_WRITE.five_minutes => &mut short,
            "token_cache_1h" if write.source == PI_CACHE_WRITE.one_hour => &mut long,
            _ => return Ok(false),
        };
        let quantity = write.quantity_units.and_then(|n| u64::try_from(n).ok());
        if write.kind != "billed" || write.quantity_exponent != Some(0) || quantity.is_none() {
            return Ok(false);
        }
        *part = quantity;
    }
    let payer = (split.cache_write_5m_tokens, split.cache_write_1h_tokens);
    let agrees = match (total, short, long) {
        (Some(total), None, None) => payer.0.checked_add(payer.1) == Some(total),
        // The reader leaves out a part of zero, and the payer states it.
        (None, short, Some(long)) => (short.unwrap_or(0), long) == payer,
        _ => false,
    };
    if !agrees {
        return Ok(false);
    }
    let measurements = [
        (
            "token_cache_5m",
            "thalamus-payer.cache_write_5m_tokens",
            split.cache_write_5m_tokens,
        ),
        (
            "token_cache_1h",
            "thalamus-payer.cache_write_1h_tokens",
            split.cache_write_1h_tokens,
        ),
    ]
    .into_iter()
    .map(|(unit, source, quantity)| {
        super::harness_drain::measurement_with_unit("cache_write", unit, source, Some(quantity))
    })
    .collect::<Result<Vec<_>, _>>()?;
    request.measurements.retain(|m| m.role != "cache_write");
    request.measurements.extend(measurements);
    Ok(true)
}

fn unknown(request: &mut EventRecordRequest) {
    request.charge_basis = ChargeBasis::Unknown;
    request.auth_selection = None;
    request.account_ref = None;
}

fn first_seen(tx: &Transaction<'_>, id: &str, now_ms: i64) -> Result<i64, String> {
    tx.execute(
        "INSERT OR IGNORE INTO thalamus_payer_first_seen(event_id,first_seen_ms) VALUES (?1,?2)",
        params![id, now_ms],
    )
    .map_err(|e| e.to_string())?;
    stored_first_seen(tx, id)?.ok_or_else(|| "waiting call first observation disappeared".into())
}

fn stored_first_seen(tx: &Transaction<'_>, id: &str) -> Result<Option<i64>, String> {
    tx.query_row(
        "SELECT first_seen_ms FROM thalamus_payer_first_seen WHERE event_id=?1",
        [id],
        |row| row.get(0),
    )
    .optional()
    .map_err(|e| e.to_string())
}

/// Call only after adopting a committed resolution, never before the write.
pub(crate) fn warn_overflow(source: &str, calls: usize) {
    if calls > 0 {
        tracing::warn!(
            source,
            calls,
            limit = MAX_WAITING_CALLS,
            "payer wait queue full; new calls recorded without a payer"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{test_state, SharedState};
    use serde_json::json;

    fn call(reference: &str, completed: Option<i64>) -> WaitingCall {
        WaitingCall { request: serde_json::from_value(json!({"producer":"pi","producer_ref":reference,"session":"session-a","provider":"anthropic","model":"model-a","occurred_at_ms":100,"charge_basis":"unknown","measurements":[]})).unwrap(),completed_at_ms:completed, native_session:None, pi_location:None, requires_payer_usage: false }
    }
    fn manage(state: &SharedState) {
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO thalamus_payer_session VALUES ('pi','session-a','owner',0)",
                    [],
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
    }
    fn payer(state: &SharedState, attempt: &str, step: &str, basis: Option<&str>, auth: &str) {
        state.ordered_write(|tx| {
            tx.execute("INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,request_kind,step_ref,recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref) VALUES (?1,1,'first','pi','session-a','main',?2,0,'anthropic','model-a',?3,?4,'account')",params![attempt,step,basis,auth]).unwrap();
            Ok(((),true))
        }).unwrap();
    }
    /// A pass right after the payer records were read.
    fn pass(
        state: &SharedState,
        queue: &mut WaitQueue,
        calls: &[WaitingCall],
        now: i64,
    ) -> (usize, usize, usize) {
        state.note_payer_read(now);
        pass_without_a_look(state, queue, calls, now)
    }
    fn pass_without_a_look(
        state: &SharedState,
        queue: &mut WaitQueue,
        calls: &[WaitingCall],
        now: i64,
    ) -> (usize, usize, usize) {
        let resolution = state
            .ordered_write(|tx| {
                let resolution = queue.resolve_in_tx(
                    tx,
                    "pi",
                    calls,
                    now,
                    snapshot_wait_enabled(state),
                    PayerReads::of(state),
                )?;
                for request in &resolution.ready {
                    astrocyte_core::ingest::record_event_in_tx(
                        tx,
                        request,
                        now,
                        astrocyte_core::ingest::DeliveryPath::Read,
                    )
                    .map_err(|e| format!("{e:?}"))?;
                }
                Ok((resolution, true))
            })
            .unwrap();
        let counts = (
            resolution.ready.len(),
            resolution.already_recorded,
            resolution.overflowed,
        );
        warn_overflow("fixture", resolution.overflowed);
        *queue = resolution.next;
        counts
    }
    fn stored(state: &SharedState) -> Vec<(String, String, Option<String>, Option<String>)> {
        state.with_conn(|conn|conn.prepare("SELECT producer_ref,charge_basis,auth_selection,account_ref FROM usage_event ORDER BY producer_ref").map_err(|e|e.to_string())?.query_map([],|row|Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).map_err(|e|e.to_string())?.collect::<rusqlite::Result<Vec<_>>>().map_err(|e|e.to_string())).unwrap()
    }

    #[test]
    fn main_payer_join_does_not_supply_file_step_cache_ttl() {
        use crate::refresher::harness_drain::HarnessSource;
        use crate::refresher::thalamus_payer_source::ThalamusPayerSource;
        use crate::test_support::thalamus_payer::{insert_recorded_row, open_store};
        use cortexkit_bus_naming::AccountNames;
        use std::sync::atomic::AtomicBool;

        for harness in ["opencode", "pi", "claude-code"] {
            let state = test_state();
            let home = tempfile::TempDir::new().unwrap();
            let store = open_store(home.path());
            let now = crate::state::now_ms();
            let start = now - 1_000;
            store
                .execute(
                    "INSERT INTO payer_session VALUES (?1,'session-a','owner',?2)",
                    (harness, start),
                )
                .unwrap();
            let split = json!({"cache_write_5m_tokens": 1, "cache_write_1h_tokens": 2});
            // Claude Code's main report does not carry cache metadata. Also
            // probe the common join with an unsupported nested cache member.
            let valid = (harness != "claude-code").then(|| split.to_string());
            let mut with_cache = split;
            with_cache["cache"] = json!({"ttl_ms": 300_000});
            for (step, usage) in [
                ("joined", valid),
                ("nested-cache", Some(with_cache.to_string())),
            ] {
                insert_recorded_row(
                    &store,
                    &json!({
                        "attempt_id": step, "harness": harness, "session": "session-a", "request_kind": "main",
                        "step_ref": step, "recorded_at_ms": start + 10, "provider": "anthropic", "model": "model-a",
                        "auth_selection": "joined-auth", "usage_json": usage
                    }),
                );
            }
            ThalamusPayerSource::from_data_home(home.path().to_path_buf())
                .drain_for_health(&state, now, &AtomicBool::new(false))
                .unwrap();

            let calls = ["joined", "nested-cache"].map(|step| {
                let mut call = call(step, Some(start + 10));
                call.request.producer = harness.into();
                call.request.occurred_at_ms = Some(start);
                call.request.measurements = serde_json::from_value(json!([
                    {"role":"input", "unit":"token", "kind":"billed", "source":"usage.input", "quantity_units":10, "quantity_exponent":0},
                    {"role":"cache_write", "unit":"token", "kind":"billed", "source":"usage.cache_write", "quantity_units":3, "quantity_exponent":0}
                ])).unwrap();
                call
            });
            state
                .ordered_write(|tx| {
                    let resolution = WaitQueue::default().resolve_in_tx(
                        tx,
                        harness,
                        &calls,
                        now,
                        true,
                        PayerReads::of(&state),
                    )?;
                    assert_eq!(resolution.next.len(), 1, "{harness}");
                    assert_eq!(resolution.ready.len(), 1, "{harness}");
                    let request = &resolution.ready[0];
                    assert_eq!(request.producer_ref, "joined", "{harness}");
                    assert_eq!(
                        request.auth_selection.as_deref(),
                        Some("joined-auth"),
                        "{harness}"
                    );
                    astrocyte_core::ingest::record_event_in_tx(
                        tx,
                        request,
                        now,
                        astrocyte_core::ingest::DeliveryPath::Read,
                    )
                    .map_err(|error| format!("{error:?}"))?;
                    Ok(((), true))
                })
                .unwrap();
            let feed = || {
                crate::step_feed::read(&state, json!({"harness": harness, "session": "session-a"}))
                    .unwrap_or_else(|_| panic!("feed read refused"))
                    .rows
            };
            let file = feed();
            assert_eq!(file.len(), 1, "{harness}");
            assert_eq!(file[0]["source"], "file");
            assert!(file[0].get("cache_ttl_ms").is_none(), "{harness}");

            let (subject, body) = crate::runner_steps::test_event(
                &AccountNames::derive("box_feed").unwrap(),
                "minimal",
                "thalamus-harness",
                |body| {
                    body["harness"] = json!(harness);
                    body["session"] = json!("session-a");
                    body["harness_step_ref"] = json!("joined");
                    body["started_at_ms"] = json!(start);
                    body["finished_at_ms"] = json!(start + 10);
                    body["cache"] = json!({"ttl_ms": 3_600_000});
                },
            );
            crate::runner_steps::admit(&state, &subject, &body);
            let enriched = feed();
            assert_eq!(enriched.len(), 1, "{harness}");
            assert_eq!(enriched[0]["source"], "file");
            assert_eq!(enriched[0]["step_ref"], "joined");
            assert_eq!(enriched[0]["cache_ttl_ms"], 3_600_000, "{harness}");
        }
    }

    #[test]
    fn payer_waits_for_a_snapshot_that_can_see_a_new_declared_session() {
        let state = test_state();
        let original = call("new-session", Some(105));
        state.note_payer_read(99);
        let mut queue = WaitQueue::default();
        assert_eq!(
            pass_without_a_look(&state, &mut queue, std::slice::from_ref(&original), 106).0,
            0
        );
        assert_eq!(queue.len(), 1);
        assert!(stored(&state).is_empty());

        // A restart loses the process-local queue, not the unread transcript.
        let mut queue = WaitQueue::default();
        assert_eq!(
            pass_without_a_look(&state, &mut queue, &[original], 110).0,
            0
        );
        manage(&state);
        payer(
            &state,
            "new-payer",
            "new-session",
            Some("metered_api"),
            "new-login",
        );
        state.note_payer_read(111);
        assert_eq!(pass_without_a_look(&state, &mut queue, &[], 112).0, 1);
        assert_eq!(
            stored(&state),
            [(
                "new-session".into(),
                "metered_api".into(),
                Some("new-login".into()),
                Some("account".into())
            )]
        );
    }

    /// Half of these calls belong to a declared session, and half to one that no
    /// read has shown yet. Each half has a call without a time.
    #[test]
    fn a_call_waits_for_its_payer_as_long_as_nobody_could_look() {
        const DAY: i64 = 86_400_000;
        let state = test_state();
        manage(&state);
        let calls = ["session-a", "session-u"].map(|session| {
            [Some(100), None].map(|completed| {
                let mut call = call(&format!("{session}-{completed:?}"), completed);
                call.request.occurred_at_ms = completed;
                call.request.session = Some(session.into());
                call
            })
        });
        let calls = calls.concat();
        let mut queue = WaitQueue::default();
        for now in [100, 600_100, DAY] {
            assert_eq!(
                pass_without_a_look(&state, &mut queue, &calls, now),
                (0, 0, 0)
            );
        }
        // A look in time that was followed by a fault says nothing about now.
        state.note_payer_read(600_099);
        queue = WaitQueue::default();
        assert_eq!(
            pass_without_a_look(&state, &mut queue, &calls[..2], DAY),
            (0, 0, 0)
        );
        // Neither does one from before the clock was set back.
        state.note_payer_read(DAY + 1);
        assert_eq!(
            pass_without_a_look(&state, &mut queue, &calls, DAY),
            (0, 0, 0)
        );
        assert!(stored(&state).is_empty());

        // The store is back, and has the row of one of them.
        payer(&state, "a", "session-a-None", Some("metered_api"), "login");
        assert_eq!(pass(&state, &mut queue, &[], DAY).0, 4);
        let recorded = stored(&state);
        assert_eq!(recorded.len(), 4);
        for (reference, basis, sign_in, _) in recorded {
            let paid = reference == "session-a-None";
            assert_eq!(basis == "metered_api", paid, "{reference}");
            assert_eq!(sign_in.is_some(), paid, "{reference}");
        }
    }

    #[test]
    fn payer_join_refuses_another_native_sessions_sole_payer() {
        let state = test_state();
        manage(&state);
        payer(
            &state,
            "wrong",
            "shared",
            Some("metered_api"),
            "wrong-login",
        );
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO thalamus_payer_session VALUES ('pi','session-b','owner',0)",
                    [],
                )
                .unwrap();
                Ok(((), true))
            })
            .unwrap();
        let mut original = call("shared", Some(100));
        original.native_session = Some("session-b".into());
        let mut queue = WaitQueue::default();
        assert_eq!(pass(&state, &mut queue, &[original], 600_100).0, 1);
        assert_eq!(
            stored(&state),
            [("shared".into(), "unknown".into(), None, None)]
        );
    }

    #[test]
    fn payer_wait_future_completion_expires_from_first_observation_after_restart() {
        let state = test_state();
        manage(&state);
        // Cover a timestamp still in the future at timeout and one that has since passed.
        let calls = [
            call("far-future", Some(86_400_000)),
            call("near-future", Some(200)),
        ];
        let mut queue = WaitQueue::default();
        assert_eq!(pass(&state, &mut queue, &calls, 100).0, 0);
        assert!(stored(&state).is_empty());
        let mut queue = WaitQueue::default();
        assert_eq!(pass(&state, &mut queue, &calls, 600_099).0, 0);
        assert_eq!(pass(&state, &mut queue, &[], 600_100).0, 2);
        assert!(queue.is_empty());
        assert_eq!(
            stored(&state),
            [
                ("far-future".into(), "unknown".into(), None, None),
                ("near-future".into(), "unknown".into(), None, None),
            ]
        );
    }

    #[test]
    fn payer_wait_queue_unmanaged_call_is_byte_identical_and_immediate() {
        let state = test_state_without_payer_source();
        let original = call("unmanaged", Some(100));
        let mut queue = WaitQueue::default();
        state
            .ordered_write(|tx| {
                let calls = std::slice::from_ref(&original);
                let resolved =
                    queue.resolve_in_tx(tx, "pi", calls, 101, false, PayerReads::Excluded)?;
                assert_eq!(resolved.ready, vec![original.request.clone()]);
                assert!(resolved.next.is_empty());
                Ok(((), true))
            })
            .unwrap();
        assert_eq!(pass(&state, &mut queue, &[original], 101).0, 1);
    }

    #[test]
    fn paid_extras_transcript_join_sets_runner_when_payer_has_credit_evidence() {
        let state = test_state();
        manage(&state);
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,
                        request_kind,step_ref,recorded_at_ms,provider,model,charge_basis,auth_selection,
                        provider_paid_credits)
                     VALUES ('attempt',1,'first','pi','session-a','main','joined',0,'anthropic',
                             'model-a','metered_api','oauth:anthropic',1)",
                    [],
                )
                .map_err(|e| e.to_string())?;
                assert!(matches!(
                    payer_match(tx, "pi", "session-a", "joined")?,
                    PayerMatch::Found { plan_credit: Some(_), .. }
                ));
                Ok(((), true))
            })
            .unwrap();
        assert_eq!(
            pass(
                &state,
                &mut WaitQueue::default(),
                &[call("joined", Some(100))],
                101
            )
            .0,
            1
        );
        state
            .with_conn(|conn| {
                let recorded = conn
                    .query_row(
                        "SELECT runner,auth_selection FROM usage_event WHERE producer_ref='joined'",
                        [],
                        |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, String>(1)?)),
                    )
                    .map_err(|e| e.to_string())?;
                assert_eq!(
                    recorded,
                    (Some("thalamus".into()), "oauth:anthropic".into())
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn payer_wait_queue_matched_facts_are_stated_not_inferred_and_never_rewrite() {
        let state = test_state();
        manage(&state);
        payer(
            &state,
            "a",
            "known",
            Some("subscription_included"),
            "login-one",
        );
        payer(&state, "b", "null", None, "login-two");
        payer(&state, "c", "other", Some("future_basis"), "login-three");
        let calls = [
            call("known", Some(100)),
            call("null", Some(100)),
            call("other", Some(100)),
        ];
        let mut queue = WaitQueue::default();
        assert_eq!(pass(&state, &mut queue, &calls, 101).0, 3);
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row(
                        "SELECT count(*) FROM usage_event WHERE runner='thalamus'",
                        [],
                        |r| r.get::<_, i64>(0)
                    )
                    .unwrap(),
                    3
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(
            stored(&state),
            vec![
                (
                    "known".into(),
                    "subscription_included".into(),
                    Some("login-one".into()),
                    Some("account".into())
                ),
                (
                    "null".into(),
                    "unknown".into(),
                    Some("login-two".into()),
                    Some("account".into())
                ),
                (
                    "other".into(),
                    "unknown".into(),
                    Some("login-three".into()),
                    Some("account".into())
                )
            ]
        );
        payer(&state, "d", "known", Some("metered_api"), "different");
        assert_eq!(pass(&state, &mut queue, &calls, 102), (0, 3, 0));
        assert_eq!(stored(&state)[0].1, "subscription_included");
    }

    #[test]
    fn payer_wait_queue_later_pass_records_once_and_timeout_uses_completion() {
        let state = test_state();
        manage(&state);
        let mut queue = WaitQueue::default();
        assert_eq!(
            pass(
                &state,
                &mut queue,
                &[call("later", Some(10_000)), call("never", Some(10_000))],
                10_001
            )
            .0,
            0
        );
        assert_eq!(
            queue.pending_sessions(),
            HashSet::from(["session-a".into()])
        );
        payer(&state, "a", "later", Some("metered_api"), "login");
        assert_eq!(pass(&state, &mut queue, &[], 10_002).0, 1);
        assert_eq!(queue.len(), 1);
        assert_eq!(pass(&state, &mut queue, &[], 609_999).0, 0);
        assert_eq!(pass(&state, &mut queue, &[], 610_000).0, 1);
        assert!(queue.is_empty());
        assert_eq!(
            stored(&state),
            vec![
                (
                    "later".into(),
                    "metered_api".into(),
                    Some("login".into()),
                    Some("account".into())
                ),
                ("never".into(), "unknown".into(), None, None)
            ]
        );
        assert_eq!(
            pass(&state, &mut queue, &[call("never", Some(10_000))], 620_000).1,
            1
        );
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row(
                        "SELECT COUNT(*) FROM thalamus_payer_coverage WHERE kind='without_payer'",
                        [],
                        |row| row.get::<_, i64>(0)
                    )
                    .unwrap(),
                    1
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn payer_wait_queue_undated_wait_survives_restart_and_resolution_rolls_back() {
        let state = test_state();
        manage(&state);
        let original = call("undated", None);
        let mut queue = WaitQueue::default();
        pass(&state, &mut queue, std::slice::from_ref(&original), 10_000);
        // A restarted reader replays its held cursor or process-local files.
        queue = WaitQueue::default();
        assert_eq!(pass(&state, &mut queue, &[original], 609_999).0, 0);
        let failed = state.ordered_write::<()>(|tx| {
            let looked = PayerReads::LastSuccess(Some(610_000));
            let proposed = queue.resolve_in_tx(tx, "pi", &[], 610_000, true, looked)?;
            assert_eq!(proposed.ready.len(), 1);
            assert!(proposed.next.is_empty());
            Err("injected failure before commit".into())
        });
        assert!(failed.is_err());
        assert_eq!(queue.len(), 1);
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row("SELECT COUNT(*) FROM thalamus_payer_coverage", [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .unwrap(),
                    0
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(pass(&state, &mut queue, &[], 610_000).0, 1);
    }

    #[test]
    fn payer_wait_queue_conflict_sets_both_aside_and_records_unknown() {
        let state = test_state();
        manage(&state);
        payer(&state, "a", "conflicted", Some("metered_api"), "one");
        payer(&state, "b", "conflicted", Some("metered_api"), "two");
        let mut queue = WaitQueue::default();
        assert_eq!(
            pass(&state, &mut queue, &[call("conflicted", Some(100))], 101).0,
            1
        );
        assert_eq!(
            stored(&state),
            vec![("conflicted".into(), "unknown".into(), None, None)]
        );
        state
            .with_conn(|conn| {
                assert_eq!(
                    conn.query_row(
                        "SELECT COUNT(*) FROM set_aside_record WHERE source_key='thalamus-payer'",
                        [],
                        |row| row.get::<_, i64>(0)
                    )
                    .unwrap(),
                    2
                );
                assert_eq!(
                    conn.query_row(
                        "SELECT COUNT(*) FROM thalamus_payer_coverage WHERE kind='set_aside'",
                        [],
                        |row| row.get::<_, i64>(0)
                    )
                    .unwrap(),
                    2
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn payer_wait_queue_bound_records_overflow_unknown_and_says_how_many() {
        let state = test_state();
        manage(&state);
        let calls = (0..MAX_WAITING_CALLS + 2)
            .map(|index| call(&format!("step-{index}"), Some(100)))
            .collect::<Vec<_>>();
        let mut queue = WaitQueue::default();
        assert_eq!(pass(&state, &mut queue, &calls, 101), (2, 0, 2));
        assert_eq!(queue.len(), MAX_WAITING_CALLS);
        assert_eq!(
            pass(&state, &mut queue, &[call("another", Some(100))], 102),
            (1, 0, 1)
        );
        // Nobody could look since, and still no more than that wait.
        assert_eq!(
            pass_without_a_look(&state, &mut queue, &[call("late", Some(100))], 900_000),
            (1, 0, 1)
        );
        assert_eq!(queue.len(), MAX_WAITING_CALLS);
        assert_eq!(pass(&state, &mut queue, &[], 900_001).0, MAX_WAITING_CALLS);
        assert!(queue.is_empty());
    }
}
