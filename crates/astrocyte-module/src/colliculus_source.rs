//! Acknowledged media usage, drained only on full refresher ticks.

use std::collections::BTreeMap;
#[cfg(test)]
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use astrocyte_core::ingest::RecordDisposition;
use cortexkit_role_media::usage::{
    self, UsageAckAnswer, UsageAckRequest, UsageEntry, UsageFeed, UsageReadRequest,
};
use rusqlite::{params, OptionalExtension};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::{CallError, CallOptions, NotSentCause, RouteHandle, SubcConsumer};
#[cfg(test)]
use subc_protocol::SUBC_MODULE_ID_ENV;
use subc_protocol::{error_codes, RouteTarget};

use crate::absent_backoff::AbsentBackoff;
use crate::peer_exchange::{open_route, PeerAccess};
use crate::refresher::{
    harness_drain::{self, WakeDrainOutcome},
    SetAsideRecord, SourceDrainError,
};
use crate::state::{CallDelivery, CallRecordError, SharedState};

#[path = "colliculus_source/held.rs"]
mod held;

pub(crate) const SOURCE_KEY: &str = "colliculus";
const BUDGET: Duration = Duration::from_secs(10);
const LIMIT: u64 = 1_000;
const PAGES_PER_DRAIN: usize = 8;

#[derive(Debug, PartialEq, Eq)]
enum FeedError {
    Absent,
    Transient(String),
    Failed(String),
    Stopped,
}

impl From<String> for FeedError {
    fn from(reason: String) -> Self {
        Self::Failed(reason)
    }
}

fn refusal(code: &str, detail: &Value) -> FeedError {
    match code {
        error_codes::UNKNOWN_MODULE | error_codes::MODULE_REMOVED => FeedError::Absent,
        error_codes::MODULE_WARMING
        | error_codes::MODULE_RELOADING
        | error_codes::UNKNOWN_CHANNEL
        | error_codes::STALE_ROUTE_EPOCH => FeedError::Transient(code.into()),
        "bad_consumer_identity" => FeedError::Failed("colliculus identity refused".into()),
        _ => FeedError::Failed(format!("colliculus refusal {code}: {detail}")),
    }
}

fn call_options() -> CallOptions {
    // The SDK normally waits through long module restarts. Keep its backoff and
    // implicit launch identity, but bound retries to this reader's tick budget.
    CallOptions {
        timeout: BUDGET,
        route_retry_deadline: BUDGET,
        ..CallOptions::default()
    }
}

fn sdk_error(error: CallError) -> FeedError {
    let cause = error.not_sent_cause();
    let code = error
        .route_open_refusal()
        .map(|body| body.code.as_str())
        .or_else(|| error.code())
        .or(match &cause {
            Some(
                NotSentCause::RouteOpenRefused { code }
                | NotSentCause::DaemonRefusedBeforeForward { code },
            ) => Some(code.as_str()),
            _ => None,
        });
    // A daemon refusal can echo the route's launch credential. Retain only the
    // known structural codes, never its message, detail or debug rendering.
    match code {
        Some(
            code @ (error_codes::UNKNOWN_MODULE
            | error_codes::MODULE_REMOVED
            | error_codes::MODULE_WARMING
            | error_codes::MODULE_RELOADING
            | error_codes::UNKNOWN_CHANNEL
            | error_codes::STALE_ROUTE_EPOCH
            | error_codes::TARGET_UNAVAILABLE
            | "feed_not_admitted"
            | "bad_consumer_identity"),
        ) => refusal(code, &Value::Null),
        _ => FeedError::Failed("colliculus operation unavailable".into()),
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ReadPage {
    entries: Vec<ReadEntry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    feed: Option<UsageFeed>,
}

#[derive(Deserialize, Serialize)]
struct ReadEntry {
    seq: u64,
    #[serde(flatten)]
    payload: serde_json::Map<String, Value>,
}

impl ReadEntry {
    fn evidence_locator(&self, identified_feed: bool) -> Result<String, String> {
        if !identified_feed {
            return Ok(format!("usage.read/seq/{}", self.seq));
        }
        // Feed sequence numbers can be reused for different records. Hash the id
        // so an unreadable entry cannot put arbitrary text in the locator.
        if let Some(id) = self
            .payload
            .get("record")
            .and_then(|record| record.get("record_id"))
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        {
            return Ok(format!("usage.read/record/{:x}", Sha256::digest(id)));
        }
        // An unreadable record may not have an id. Hash its payload without the
        // sequence so the same evidence survives renumbering.
        let payload = serde_json::to_vec(&self.payload).map_err(|error| error.to_string())?;
        Ok(format!("usage.read/payload/{:x}", Sha256::digest(payload)))
    }

    fn decode(self) -> Result<UsageEntry, serde_json::Error> {
        let mut body = self.payload;
        body.insert("seq".into(), self.seq.into());
        serde_json::from_value(Value::Object(body))
    }
}

fn raw_entry_reason(raw: &impl Serialize) -> Result<String, String> {
    let serialized = serde_json::to_vec(raw).map_err(|error| error.to_string())?;
    let value: Value = serde_json::from_slice(&serialized).map_err(|error| error.to_string())?;
    let keys = value.as_object().map_or_else(String::new, |object| {
        object
            .keys()
            .take(16)
            .map(|key| harness_drain::bounded_producer_string(key))
            .collect::<Vec<_>>()
            .join(",")
    });
    // The same reason is persisted and logged. Values stay out of both; the
    // digest still lets an operator correlate this entry with the producer.
    Ok(format!(
        "raw media entry: type={}, keys=[{}], serialized_bytes={}, sha256={:x}",
        harness_drain::json_type(&value),
        keys,
        serialized.len(),
        Sha256::digest(&serialized)
    ))
}

fn check_page_structure(page: &ReadPage) -> Result<(), FeedError> {
    // The contract's answer check also validates every record. Check only the
    // envelope here so one unreadable entry cannot stall the whole feed.
    if page.entries.len() > usize::try_from(LIMIT).expect("small page limit") {
        return Err(FeedError::Failed(
            "media page exceeds requested limit".into(),
        ));
    }
    if page.feed.as_ref().is_some_and(|feed| {
        !(1..=64).contains(&feed.id.len())
            || !feed.id.bytes().all(|byte| (0x21..=0x7E).contains(&byte))
            || page.last_seq.is_some_and(|last| last > feed.head_seq)
    }) {
        return Err(FeedError::Failed("invalid media feed identity".into()));
    }
    let mut previous = 0;
    for entry in &page.entries {
        if entry.seq <= previous {
            return Err(FeedError::Failed(
                "invalid media page: sequence numbers must strictly increase from zero".into(),
            ));
        }
        previous = entry.seq;
    }
    if page.last_seq != page.entries.last().map(|entry| entry.seq)
        || serde_json::to_vec(page)
            .map_err(|error| format!("invalid media page: {error}"))?
            .len()
            > cortexkit_role_media::MESSAGE_MAX
    {
        return Err(FeedError::Failed(
            "invalid media page: last_seq mismatch or message too large".into(),
        ));
    }
    Ok(())
}

/// What became of one entry of the feed.
enum Entry {
    Recorded(RecordDisposition),
    /// Work done on this computer, which costs nothing.
    Local,
    Unreadable {
        record: SetAsideRecord,
        /// Whether a later version can read it. An entry that Voice and Media
        /// found too large to serve has no content.
        may_improve: bool,
    },
}

fn record_entry(
    state: &SharedState,
    tx: &rusqlite::Transaction<'_>,
    entry: ReadEntry,
    identified_feed: bool,
    now: i64,
) -> Result<Entry, String> {
    let locator = entry.evidence_locator(identified_feed)?;
    let unreadable = |reason: String, may_improve: bool| Entry::Unreadable {
        record: SetAsideRecord {
            locator,
            reason,
            spending_missing: true,
        },
        may_improve,
    };
    let entry = match entry.decode() {
        Ok(entry) => entry,
        Err(error) => {
            return Ok(unreadable(
                format!("undecodable media entry: {error}"),
                true,
            ))
        }
    };
    if let Err(error) = usage::check_usage_entry(&entry) {
        return Ok(unreadable(format!("invalid media entry: {error}"), true));
    }
    let Some(record) = &entry.record else {
        // A checked entry has either a record or its raw bytes.
        let oversize = (entry.raw.as_ref()).is_some_and(|raw| raw.reason == "oversize");
        return Ok(unreadable(raw_entry_reason(&entry.raw)?, !oversize));
    };
    let (event, media) = match astrocyte_core::media::map_record(record) {
        Ok(Some(mapped)) => mapped,
        Ok(None) => return Ok(Entry::Local),
        Err(reason) => {
            let reason = format!("record {}: {reason}", record.record_id);
            return Ok(unreadable(reason, true));
        }
    };
    let outcome = state
        .record_call_in_tx(
            tx,
            &event,
            now,
            CallDelivery::Media {
                evidence: &media,
                sign_in_method: astrocyte_core::media::charge_basis_sign_in_method(record),
            },
        )
        .map_err(|error| match error {
            CallRecordError::Record(error) => format!("record media event: {error:?}"),
            CallRecordError::Link(error) => format!("link media budget event: {error}"),
        })?;
    Ok(Entry::Recorded(outcome.disposition))
}

struct Route {
    consumer: SubcConsumer,
    handle: RouteHandle,
}

impl Route {
    async fn open(access: &PeerAccess, stop: &AtomicBool) -> Result<Self, FeedError> {
        let consumer = access.connect(BUDGET).await.map_err(str::to_string)?;
        if stop.load(Ordering::Relaxed) {
            return Err(FeedError::Stopped);
        }
        let handle = open_route(
            &consumer,
            RouteTarget::ManagementSurface {
                module_id: SOURCE_KEY.into(),
            },
            "media-usage",
            call_options(),
        )
        .await
        .map_err(sdk_error)?;
        Ok(Self { consumer, handle })
    }

    async fn exchange(&mut self, body: Value) -> Result<Value, FeedError> {
        let bytes = serde_json::to_vec(&body).map_err(|error| error.to_string())?;
        let response = self
            .consumer
            .request(&self.handle, bytes, call_options())
            .await
            .map_err(sdk_error)?;
        serde_json::from_slice(&response).map_err(|error| error.to_string().into())
    }

    async fn request<T: DeserializeOwned>(
        &mut self,
        method: &str,
        params: Value,
    ) -> Result<T, FeedError> {
        let value = self
            .exchange(json!({"method":method,"params":params}))
            .await?;
        serde_json::from_value(
            value
                .get("result")
                .cloned()
                .ok_or("colliculus result missing".to_string())?,
        )
        .map_err(|error| FeedError::Failed(format!("colliculus {method} reply: {error}")))
    }

    async fn ack(&mut self, through_seq: u64) -> Result<(), FeedError> {
        let answer: UsageAckAnswer = self
            .request("usage.ack", json!(UsageAckRequest::new(through_seq)))
            .await?;
        if answer.acked_through_seq < through_seq {
            return Err(FeedError::Failed(
                "colliculus acknowledgement regressed".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Default)]
struct MediaCursor {
    seq: u64,
    feed_id: Option<String>,
    pending_ack: bool,
}

fn load_cursor(state: &SharedState) -> Result<MediaCursor, String> {
    state.with_conn(|conn| {
        let row: Option<(String, Option<String>, bool)> = conn
            .query_row(
                "SELECT through_seq,feed_id,pending_ack IS NOT NULL
                 FROM media_feed_cursor WHERE source_key=?1",
                [SOURCE_KEY],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        row.map_or(
            Ok(MediaCursor::default()),
            |(text, feed_id, pending_ack)| {
                let seq = text
                    .parse::<u64>()
                    .map_err(|error| format!("invalid media cursor: {error}"))?;
                Ok(MediaCursor {
                    seq,
                    feed_id,
                    pending_ack,
                })
            },
        )
    })
}

fn write_cursor(
    tx: &rusqlite::Transaction<'_>,
    seq: u64,
    feed_id: Option<&str>,
    skipped_local: i64,
    pending_ack: bool,
) -> Result<(), String> {
    tx.execute(
        "INSERT INTO media_feed_cursor(source_key,through_seq,feed_id,skipped_local,pending_ack)
         VALUES(?1,?2,?3,?4,?5) ON CONFLICT(source_key) DO UPDATE SET
         through_seq=excluded.through_seq,
         feed_id=COALESCE(excluded.feed_id,media_feed_cursor.feed_id),
         skipped_local=media_feed_cursor.skipped_local+excluded.skipped_local,
         pending_ack=excluded.pending_ack
         WHERE through_seq IS NOT excluded.through_seq
            OR feed_id IS NOT COALESCE(excluded.feed_id,feed_id)
            OR excluded.skipped_local<>0 OR pending_ack IS NOT excluded.pending_ack",
        params![
            SOURCE_KEY,
            seq.to_string(),
            feed_id,
            skipped_local,
            pending_ack.then_some(1)
        ],
    )
    .map_err(|error| error.to_string())?;
    Ok(())
}

pub(crate) struct ColliculusSource {
    #[cfg(test)]
    fixture_connection: Option<PathBuf>,
    transient_logged: AtomicBool,
    legacy_ack: Mutex<Option<u64>>,
    /// The last position acknowledged since the start, so that a held entry
    /// doesn't send the same acknowledgement with every page.
    acknowledged: Mutex<Option<u64>>,
    /// Up to where the entries held at the start were read again; `None` once done.
    reread_from: Mutex<Option<u64>>,
    absent: Mutex<AbsentBackoff>,
}

impl ColliculusSource {
    pub(crate) fn new() -> Self {
        Self {
            #[cfg(test)]
            fixture_connection: None,
            transient_logged: AtomicBool::new(false),
            legacy_ack: Mutex::new(None),
            acknowledged: Mutex::new(None),
            reread_from: Mutex::new(Some(0)),
            absent: Mutex::new(AbsentBackoff::default()),
        }
    }

    async fn open(&self, state: &SharedState, stop: &AtomicBool) -> Result<Route, FeedError> {
        #[cfg(test)]
        if let Some(path) = &self.fixture_connection {
            return Route::open(&PeerAccess::Fixture(path.clone()), stop).await;
        }
        let access = state
            .peer_access()
            .ok_or("colliculus attested module identity unavailable".to_string())?;
        Route::open(&access, stop).await
    }

    fn legacy_ack(&self) -> MutexGuard<'_, Option<u64>> {
        self.legacy_ack
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Acknowledge what was committed up to `through_seq`, or up to the oldest entry
    /// that is held. Returns whether nothing is left to acknowledge.
    async fn acknowledge(
        &self,
        state: &SharedState,
        route: &mut Route,
        through_seq: u64,
        feed_id: Option<&str>,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<bool, FeedError> {
        if feed_id.is_none() {
            *self.legacy_ack() = Some(through_seq);
        }
        if stop.load(Ordering::Relaxed) {
            return Err(FeedError::Stopped);
        }
        let target = state.with_conn(|conn| held::acknowledge_through(conn, through_seq, now))?;
        if target < through_seq {
            if target > 0 && self.acknowledged().replace(target) != Some(target) {
                route
                    .ack(target)
                    .await
                    .inspect_err(|_| *self.acknowledged() = None)?;
            }
            return Ok(false);
        }
        route.ack(through_seq).await?;
        if let Some(feed_id) = feed_id {
            state.ordered_write(|tx| {
                // Only entries that are too old can be left here.
                let expired = held::release_through(tx, through_seq)?;
                let changed = tx.execute(
                    "UPDATE media_feed_cursor SET pending_ack=NULL
                     WHERE source_key=?1 AND through_seq=?2 AND feed_id=?3 AND pending_ack IS NOT NULL",
                    params![SOURCE_KEY, through_seq.to_string(), feed_id],
                ).map_err(|error| error.to_string())?;
                Ok(((), changed != 0 || expired))
            })?;
        } else {
            *self.legacy_ack() = None;
        }
        Ok(true)
    }

    fn acknowledged(&self) -> MutexGuard<'_, Option<u64>> {
        self.acknowledged
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn reread_from(&self) -> MutexGuard<'_, Option<u64>> {
        self.reread_from
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The rest of a drain that has reached the end of the feed. Returns whether it
    /// has to go on in the next one.
    async fn reread_and_catch_up(
        &self,
        state: &SharedState,
        route: &mut Route,
        cursor: u64,
        feed_id: &str,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<bool, FeedError> {
        if self.reread_from().is_none() {
            return Ok(false);
        }
        let more = match self
            .reread_held(state, route, cursor, feed_id, now, stop)
            .await
        {
            Ok(more) => more,
            Err(FeedError::Stopped) => return Err(FeedError::Stopped),
            // The feed itself was read. A route that is away is tried again.
            Err(FeedError::Absent | FeedError::Transient(_)) => return Ok(false),
            Err(FeedError::Failed(error)) => {
                *self.reread_from() = None;
                tracing::warn!(source = SOURCE_KEY, %error, "reading set-aside records again failed");
                return Ok(false);
            }
        };
        if !more {
            self.acknowledge(state, route, cursor, Some(feed_id), now, stop)
                .await?;
        }
        Ok(more)
    }

    /// Read the entries again that were held when this program started. Each start
    /// tries them once, and an entry that can be read now is recorded and released.
    /// Moves neither the committed position nor the acknowledgement. Returns whether
    /// more pages are left.
    async fn reread_held(
        &self,
        state: &SharedState,
        route: &mut Route,
        cursor: u64,
        feed_id: &str,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<bool, FeedError> {
        for _ in 0..PAGES_PER_DRAIN {
            let Some(from) = *self.reread_from() else {
                return Ok(false);
            };
            let next = state.with_conn(|conn| held::next_after(conn, from, now))?;
            let Some(first) = next.filter(|seq| *seq <= cursor) else {
                *self.reread_from() = None;
                return Ok(false);
            };
            if stop.load(Ordering::Relaxed) {
                return Err(FeedError::Stopped);
            }
            let page: ReadPage = route
                .request(
                    "usage.read",
                    json!(UsageReadRequest::new(LIMIT).with_after_seq(first - 1)),
                )
                .await?;
            check_page_structure(&page)?;
            let same = |feed: &UsageFeed| feed.id == feed_id && feed.head_seq >= cursor;
            if !page.feed.as_ref().is_some_and(same) {
                // The next ordinary read sees the replaced feed and starts over.
                return Ok(false);
            }
            let last = page.last_seq.map_or(cursor, |last| last.min(cursor));
            let mut stopped = false;
            let committed = state.ordered_tail_write(|tx| {
                let mut entries: BTreeMap<u64, ReadEntry> = page
                    .entries
                    .into_iter()
                    .map(|entry| (entry.seq, entry))
                    .collect();
                let (mut recorded, mut local) = (0_usize, 0_i64);
                for seq in held::between(tx, first, last)? {
                    if stop.load(Ordering::Relaxed) {
                        stopped = true;
                        return Err("media ingest stopped".into());
                    }
                    // An entry that isn't in the page is gone from the feed.
                    if let Some(entry) = entries.remove(&seq) {
                        match record_entry(state, tx, entry, true, now)? {
                            Entry::Recorded(disposition) => {
                                recorded += usize::from(disposition == RecordDisposition::Recorded);
                            }
                            Entry::Local => local += 1,
                            Entry::Unreadable { record, .. } => {
                                let record = std::slice::from_ref(&record);
                                harness_drain::record_set_aside_in_tx(tx, SOURCE_KEY, record, now)?;
                                continue;
                            }
                        }
                    }
                    held::release(tx, seq)?;
                }
                write_cursor(tx, cursor, Some(feed_id), local, true)?;
                Ok((recorded, true))
            });
            let recorded = match committed {
                Err(_) if stopped => return Err(FeedError::Stopped),
                other => other?,
            };
            if recorded != 0 {
                tracing::info!(
                    source = SOURCE_KEY,
                    calls = recorded,
                    "recorded calls that were set aside before"
                );
            }
            *self.reread_from() = Some(last);
        }
        Ok(true)
    }

    async fn drain(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<WakeDrainOutcome, FeedError> {
        let started = Instant::now();
        let MediaCursor {
            seq: mut cursor,
            mut feed_id,
            mut pending_ack,
        } = load_cursor(state)?;
        if stop.load(Ordering::Relaxed) {
            return Err(FeedError::Stopped);
        }
        let mut route = self.open(state, stop).await?;
        if stop.load(Ordering::Relaxed) {
            return Err(FeedError::Stopped);
        }
        let nothing_held = state
            .with_conn(|conn| held::next_after(conn, 0, now))?
            .is_none();
        if nothing_held {
            // What this program sets aside itself, it can't read any better.
            *self.reread_from() = None;
        }
        let mut unhealthy = false;
        let mut more = true;
        let mut replayed = false;
        for _ in 0..PAGES_PER_DRAIN {
            if stop.load(Ordering::Relaxed) {
                return Err(FeedError::Stopped);
            }
            let page: ReadPage = route
                .request(
                    "usage.read",
                    json!(UsageReadRequest::new(LIMIT).with_after_seq(cursor)),
                )
                .await?;
            if stop.load(Ordering::Relaxed) {
                return Err(FeedError::Stopped);
            }
            check_page_structure(&page)?;
            if let Some(feed) = page.feed.as_ref().filter(|feed| {
                feed_id
                    .as_ref()
                    .is_some_and(|last| *last != feed.id || feed.head_seq < cursor)
            }) {
                // The probe used the old cursor, so its entries may start after
                // unseen records in the replacement feed. Discard it and go to zero.
                *self.legacy_ack() = None;
                *self.acknowledged() = None;
                state.ordered_write(|tx| {
                    // The entries that were held are gone, or come again as new ones.
                    held::release_through(tx, u64::MAX)?;
                    write_cursor(tx, 0, Some(&feed.id), 0, false)?;
                    Ok(((), true))
                })?;
                feed_id = Some(feed.id.clone());
                cursor = 0;
                pending_ack = false;
                replayed = false;
                continue;
            }
            let page_feed_id = page.feed.map(|feed| feed.id);
            // A saved cursor does not prove that a fresh route serves the same
            // feed. Retry a committed ack only after a read confirms its identity.
            let legacy_ack = self.legacy_ack().take();
            if pending_ack && page_feed_id.is_some() && page_feed_id == feed_id {
                pending_ack = !self
                    .acknowledge(state, &mut route, cursor, feed_id.as_deref(), now, stop)
                    .await?;
            } else if page_feed_id.is_none() && legacy_ack == Some(cursor) {
                self.acknowledge(state, &mut route, cursor, None, now, stop)
                    .await?;
            }
            let observed_cursor = page.last_seq.is_some_and(|last| last >= cursor);
            let next = page.last_seq.unwrap_or(cursor).max(cursor);
            if !page.entries.is_empty() && next == cursor {
                if replayed {
                    return Err(FeedError::Failed("media feed made no progress".into()));
                }
                replayed = true;
            } else {
                replayed = false;
            }
            let has_entries = !page.entries.is_empty();
            let should_ack = has_entries && observed_cursor;
            pending_ack = (should_ack && page_feed_id.is_some()) || (pending_ack && next == cursor);
            let mut stopped = false;
            let committed = harness_drain::DrainMode::Full.write(state, SOURCE_KEY, |tx| {
                let mut local = 0_i64;
                let mut evidence = Vec::new();
                let mut quarantined = false;
                let mut newly_recorded = 0;
                for entry in page.entries {
                    if stop.load(Ordering::Relaxed) {
                        stopped = true;
                        return Err("media ingest stopped".into());
                    }
                    let seq = entry.seq;
                    match record_entry(state, tx, entry, page_feed_id.is_some(), now)? {
                        Entry::Recorded(disposition) => {
                            newly_recorded +=
                                usize::from(disposition == RecordDisposition::Recorded);
                            quarantined |= disposition == RecordDisposition::QuarantinedRedelivery;
                        }
                        Entry::Local => local += i64::from(seq > cursor),
                        Entry::Unreadable {
                            record,
                            may_improve,
                        } => {
                            evidence.push(record);
                            // Without a feed ID the number may name another entry later.
                            if may_improve && page_feed_id.is_some() {
                                held::hold(tx, seq, now)?;
                            }
                            continue;
                        }
                    }
                    if seq <= cursor {
                        held::release(tx, seq)?;
                    }
                }
                if stop.load(Ordering::Relaxed) {
                    stopped = true;
                    return Err("media ingest stopped".into());
                }
                let new = harness_drain::record_set_aside_in_tx(tx, SOURCE_KEY, &evidence, now)?;
                write_cursor(
                    tx,
                    next,
                    page_feed_id.as_deref().or(feed_id.as_deref()),
                    local,
                    pending_ack,
                )?;
                harness_drain::ensure_runtime_row_in_tx(tx, SOURCE_KEY)
                    .map_err(|error| error.to_string())?;
                let mark = harness_drain::progress_mark(
                    SOURCE_KEY,
                    SOURCE_KEY,
                    now,
                    harness_drain::Coverage::of(has_entries, false),
                );
                Ok(((new, newly_recorded, quarantined), Some(mark)))
            });
            let (new, newly_recorded, anomalous) = match committed {
                Err(_) if stopped => return Err(FeedError::Stopped),
                other => other?,
            };
            harness_drain::note_committed(state, SOURCE_KEY, now, &new, newly_recorded);
            unhealthy |= anomalous;
            cursor = next;
            if let Some(id) = page_feed_id.as_ref() {
                feed_id = Some(id.clone());
            }
            if !has_entries {
                more = false;
                if let Some(id) = page_feed_id.as_deref() {
                    more = self
                        .reread_and_catch_up(state, &mut route, cursor, id, now, stop)
                        .await?;
                }
                break;
            }
            // The write returns only after SQLite commits events, evidence,
            // coverage and the cursor. No acknowledgement can precede that act.
            if should_ack {
                let caught_up = self
                    .acknowledge(
                        state,
                        &mut route,
                        cursor,
                        page_feed_id.as_deref(),
                        now,
                        stop,
                    )
                    .await?;
                if page_feed_id.is_some() {
                    pending_ack = !caught_up;
                }
            }
            // Yield between pages, leaving the committed cursor and pending
            // coverage for the next wake even when the feed never becomes quiet.
            if started.elapsed() >= BUDGET {
                break;
            }
        }
        Ok(WakeDrainOutcome {
            health_reason: unhealthy.then(|| "colliculus deliveries were quarantined".into()),
            more,
        })
    }
}

impl ColliculusSource {
    fn read_for_health(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        notice: bool,
    ) -> Result<WakeDrainOutcome, SourceDrainError> {
        #[cfg(not(test))]
        let wait_for_hello = true;
        #[cfg(test)]
        let wait_for_hello = self.fixture_connection.is_none();
        if wait_for_hello && !state.quota_bus().hello_acked() {
            return Err(SourceDrainError::Deferred);
        }
        let mut absent = self
            .absent
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !notice && !absent.may_try(now) {
            // Still waiting after colliculus was found absent: treat it as
            // absent again, which leaves health and runtime rows untouched.
            return Ok(WakeDrainOutcome::default());
        }
        // The blocking refresher owns this runtime. Consumer tasks and their
        // connections are dropped with it after the drain ends.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())?;
        let outcome = runtime.block_on(self.drain(state, now, stop));
        // A peer may fail as shutdown starts. Do not turn that stopped attempt
        // into an absence/backoff decision or a newly failed runtime row.
        if stop.load(Ordering::Relaxed) {
            return Err(SourceDrainError::Stopped);
        }
        match &outcome {
            Err(FeedError::Absent) => absent.absent(now),
            Err(FeedError::Stopped) => {}
            // Any other answer, a warming refusal included, means colliculus
            // is installed, so the next tick asks again.
            _ => absent.present(),
        }
        drop(absent);
        if let Err(FeedError::Transient(reason)) = &outcome {
            if !self.transient_logged.swap(true, Ordering::Relaxed) {
                tracing::info!(source = SOURCE_KEY, %reason, "media route temporarily unavailable; retrying next tick");
            }
            return Err(SourceDrainError::Deferred);
        }
        self.transient_logged.store(false, Ordering::Relaxed);
        match outcome {
            Ok(outcome) => Ok(outcome),
            Err(FeedError::Absent) => {
                harness_drain::remove_runtime_row(state, SOURCE_KEY)?;
                if notice {
                    Err(SourceDrainError::Deferred)
                } else {
                    Ok(WakeDrainOutcome::default())
                }
            }
            Err(FeedError::Stopped) => Err(SourceDrainError::Stopped),
            Err(FeedError::Failed(reason)) => {
                harness_drain::ensure_runtime_row(state, SOURCE_KEY)?;
                Err(SourceDrainError::Failed(reason))
            }
            Err(FeedError::Transient(_)) => unreachable!("handled above"),
        }
    }
}

impl harness_drain::HarnessSource for ColliculusSource {
    fn source_key(&self) -> &'static str {
        SOURCE_KEY
    }

    fn drain_for_health(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        self.read_for_health(state, now, stop, false)
            .map(|outcome| outcome.health_reason)
    }

    fn drain_after_notice(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        self.read_for_health(state, now, stop, true)
            .map(|outcome| outcome.health_reason)
    }

    fn drain_wake(
        &self,
        state: &SharedState,
        now: i64,
        stop: &AtomicBool,
        notice: bool,
    ) -> Result<WakeDrainOutcome, SourceDrainError> {
        self.read_for_health(state, now, stop, notice)
    }
}

#[cfg(test)]
#[path = "colliculus_source_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "refresher/stop_colliculus_tests.rs"]
mod stop_tests;
