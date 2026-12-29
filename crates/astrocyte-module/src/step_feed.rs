//! Serving the live step feed: `usage.steps.subscribe` and `usage.steps.read`.
//!
//! The feed itself (its table, change detection and paged read) lives in
//! `astrocyte_core::step_feed`. This module appends to it in the transaction
//! that records the steps (`FeedHub::append`), tells open subscriptions once
//! that has committed (`FeedHub::publish`), serves the read, and decides who
//! may call.
//!
//! A subscription carries only `{"through": <newest cursor>}` notices. Each
//! subscriber has a bounded queue of the cursors published since it last
//! sent a notice; it sends the newest one at most four times a second. A
//! subscriber whose queue fills, because its sends are held up by the serve
//! helper's bounded outbound queue, ends with the error `lagged`.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use astrocyte_core::step_feed::{
    self as feed, FeedError, FeedFilter, FeedPage, FeedReadRequest, RunnerAppend, RunnerStep,
};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::{json, Value};
use subc_client_rs::{async_trait, HandlerOutcome, RequestCtx};
use subc_protocol::Principal;
use tokio::sync::{mpsc, watch, Notify, Semaphore};

use crate::ops::decode::{typed, Refusal};
use crate::speed::FedStep;
use crate::state::SharedState;

pub(crate) mod hosts;

/// Subscriptions open at once. Each holds a request slot of the serve
/// helper for as long as it is open; one more is refused
/// `subscription_capacity`.
pub const MAX_FEED_SUBSCRIPTIONS: usize = 16;

/// Cursors a subscriber may have waiting while it sends a notice. A notice
/// carries only the newest cursor, so a subscriber that keeps up never holds
/// more than one; 64 means its sends have been held up for 64 commits (at
/// the fast lane's 2-second cadence, about two minutes), and it ends `lagged`.
pub const SUBSCRIBER_QUEUE: usize = 64;

/// The shortest gap between two notices to one subscriber: at most four a
/// second, as the contract says.
const NOTICE_INTERVAL: Duration = Duration::from_millis(250);

/// How often expired rows are deleted. A deletion at every step would add pages
/// to each commit; one minute brings far fewer rows than one prune can delete.
const PRUNE_INTERVAL_MS: i64 = 60_000;

/// Turn the shared bind-time admission decision into one consistent refusal.
pub fn require_read_permission(method: &str, allowed: bool) -> Result<(), (String, String)> {
    if allowed {
        Ok(())
    } else {
        Err((
            "not_permitted".into(),
            format!("{method} is served only to local apps and Callosum's phone routes"),
        ))
    }
}

/// The principals that may read the feed and Runs: local apps (`Direct`) and
/// Callosum's routes for the person's own apps on another computer, whose
/// bind names the device in the harness field: a phone (`fed-phone:`) or a
/// paired desktop (`fed-app:`), each followed by its fingerprint. Simulators
/// (`fed-sim:`), other computers (`fed-computer:`) and every other principal
/// are refused `not_permitted`.
pub fn may_read_feed(principal: Option<&Principal>, harness: &str) -> bool {
    match principal {
        Some(Principal::Direct) => true,
        Some(Principal::Reserved { module_id }) => {
            module_id == "callosum"
                && (harness.starts_with("fed-phone:") || harness.starts_with("fed-app:"))
        }
        _ => false,
    }
}

/// `usage.steps.subscribe` params. `harness` and `session` select one session
/// and must be supplied together.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedSubscribeRequest {
    #[serde(default)]
    pub harness: Option<String>,
    #[serde(default)]
    pub session: Option<String>,
}

pub(crate) fn decode_subscribe(params: Value) -> Result<FeedSubscribeRequest, Refusal> {
    typed(params, "steps subscribe")
}

pub(crate) enum ReadView {
    Full(FeedReadRequest),
    Changes(feed::changes::Request),
}

pub(crate) fn decode_read(params: Value) -> Result<ReadView, Refusal> {
    if params.get("view").is_some() {
        validate_bar_version(&params)?;
        typed(params, "step changes").map(ReadView::Changes)
    } else {
        if params.get("version").is_some() {
            return Err((
                "invalid_request".into(),
                "version requires view: changes".into(),
            ));
        }
        typed(params, "steps read").map(ReadView::Full)
    }
}

pub(crate) fn decode_summary(params: Value) -> Result<feed::startup::Request, Refusal> {
    validate_bar_version(&params)?;
    typed(params, "steps summary")
}

fn validate_bar_version(params: &Value) -> Result<(), Refusal> {
    if let Some(version) = params.get("version") {
        if !version.is_number() {
            return Err(("malformed".into(), "version must be a number".into()));
        }
        serde_json::from_value::<feed::BarVersion>(version.clone())
            .map_err(|_| ("invalid_request".into(), "version must be 1 or 2".into()))?;
    }
    Ok(())
}

pub(crate) fn decode_context(params: Value) -> Result<feed::context::Request, Refusal> {
    if !params.is_object() {
        return Err((
            "malformed".into(),
            "steps context: expected an object".into(),
        ));
    }
    typed(params, "steps context")
}

pub(crate) fn context(state: &SharedState, params: Value) -> crate::ops::OpResult {
    let request = decode_context(params)?;
    let page = read_snapshot(state, |conn, now| feed::context::read(conn, now, request))
        .map_err(|error| (error.code, error.message))?;
    Ok(json!(page))
}

pub(crate) fn summary(state: &SharedState, params: Value) -> crate::ops::OpResult {
    let request = decode_summary(params)?;
    let snapshot = state.with_read_op(|conn| {
        feed::startup::read(conn, state.step_feed().now_ms(), request).map_err(
            |error| match error {
                FeedError::Refused(r) => (r.code.to_owned(), r.message),
                FeedError::Store(error) => {
                    ("internal".to_owned(), format!("steps summary: {error}"))
                }
            },
        )
    })?;
    Ok(json!(snapshot))
}

struct Subscriber {
    queue: mpsc::Sender<i64>,
    lagged: Notify,
    filter: Option<FeedFilter>,
}

#[derive(Default)]
struct HubState {
    /// The newest feed cursor published, or `None` before the first
    /// publication at startup.
    through: Option<i64>,
    subscribers: Vec<Arc<Subscriber>>,
}

/// The open subscriptions and the newest cursor told to them.
pub struct FeedHub {
    pub(crate) publications: crate::bus_publications::Control,
    pub(crate) speed: crate::speed::Speed,
    state: Mutex<HubState>,
    /// Whether this process has served the recorded steps an older version left
    /// out of the feed.
    unserved_appended: AtomicBool,
    /// An append failed and none has been committed since. The next commit then
    /// tries again, also one that changes nothing the feed serves.
    append_owed: AtomicBool,
    /// When expired rows are next deleted.
    next_prune_ms: AtomicI64,
    pub(crate) slots: Arc<Semaphore>,
    runner: Mutex<RunnerCounts>,
    /// Stands in for the wall clock. See `set_now_for_test`.
    #[cfg(test)]
    now: Mutex<Option<i64>>,
}

/// What a transaction did for the feed beyond adding rows. The hub takes note of
/// it only once the transaction has committed, because a rollback undoes it.
#[derive(Clone, Copy, Default)]
pub(crate) struct Written {
    /// The feed holds everything recorded so far.
    appended: bool,
    /// The steps an older version left out of the feed were looked for.
    caught_up: bool,
    /// Expired rows were deleted, and this is when to do it again.
    next_prune_ms: Option<i64>,
}

impl Default for FeedHub {
    fn default() -> Self {
        Self {
            publications: crate::bus_publications::Control::default(),
            speed: crate::speed::Speed::default(),
            state: Mutex::new(HubState::default()),
            unserved_appended: AtomicBool::new(false),
            append_owed: AtomicBool::new(false),
            next_prune_ms: AtomicI64::new(i64::MIN),
            slots: Arc::new(Semaphore::new(MAX_FEED_SUBSCRIPTIONS)),
            runner: Mutex::new(RunnerCounts::default()),
            #[cfg(test)]
            now: Mutex::new(None),
        }
    }
}

/// What became of the `step.finished.v1` events astrocyte received since it
/// started. Every event lands in exactly one count.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RunnerCounts {
    /// Caused a feed append, which can include a refreshed `file` row.
    pub appended: u64,
    /// The feed's newest row for the step was already this runner row.
    pub unchanged: u64,
    /// The feed already serves the step from a durable read and did not append.
    pub superseded: u64,
    /// The step finished before the feed's 24-hour window.
    pub outside_window: u64,
    /// The subject or body did not decode, or its counts or times could not
    /// be served.
    pub dropped: u64,
    /// Decoded, but the feed write failed.
    pub failed: u64,
}

/// Where a subscription's notices go. The production sink is the request's
/// stream; tests supply their own to hold a subscriber back.
#[async_trait]
pub trait NoticeSink: Send + Sync {
    /// Send one notice. An error means the stream is gone.
    async fn emit(&self, notice: Vec<u8>) -> Result<(), String>;
    /// Completes when the subscriber cancels or its route closes.
    async fn ended(&self);
}

#[async_trait]
impl NoticeSink for RequestCtx {
    async fn emit(&self, notice: Vec<u8>) -> Result<(), String> {
        RequestCtx::emit(self, notice)
            .await
            .map_err(|error| error.to_string())
    }

    async fn ended(&self) {
        self.cancelled().await;
    }
}

/// Why a received `step.finished.v1` event added nothing to the feed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunnerFailure {
    /// The event could not be decoded or served.
    Dropped,
    /// The feed write failed.
    Failed,
}

/// How a subscription's stream ended on its own account.
enum StreamEnd {
    /// The sink is gone.
    Gone,
    /// The subscriber's queue filled; `through` is the last cursor it was
    /// sent.
    Lagged { through: i64 },
}

/// Removes a subscriber from the hub when its subscription ends.
struct Registration<'a> {
    hub: &'a FeedHub,
    subscriber: Arc<Subscriber>,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.hub
            .lock()
            .subscribers
            .retain(|other| !Arc::ptr_eq(other, &self.subscriber));
    }
}

impl FeedHub {
    fn lock(&self) -> std::sync::MutexGuard<'_, HubState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// The feed's clock.
    pub(crate) fn now_ms(&self) -> i64 {
        #[cfg(test)]
        if let Some(now_ms) = *self.now.lock().unwrap() {
            return now_ms;
        }
        crate::state::now_ms()
    }

    /// Append, prune and read the feed at `now_ms` instead of the wall clock.
    #[cfg(test)]
    pub(crate) fn set_now_for_test(&self, now_ms: i64) {
        *self.now.lock().unwrap() = Some(now_ms);
    }

    /// Append inside the caller's savepoint. Only a successful rollback lets
    /// the caller keep the recorded steps and retry the feed on a later write.
    pub(crate) fn append(&self, conn: &Connection, registered: bool) -> rusqlite::Result<Written> {
        // The first commit after registration also looks for recorded steps that
        // were not served when they were recorded. It belongs here rather than in
        // startup: registration doesn't wait for it, and subscribers are told.
        let catch_up = registered && !self.unserved_appended.load(Ordering::Relaxed);
        let now_ms = self.now_ms();
        feed::append_changes(conn, now_ms, &[])?;
        if catch_up {
            feed::append_unserved_steps(conn, now_ms)?;
        }
        Ok(Written {
            appended: true,
            caught_up: catch_up,
            next_prune_ms: self.prune_if_due(conn, now_ms)?,
        })
    }

    /// Note that a transaction couldn't append. If it rolls back, the next one
    /// looks for rows once too often, which does no harm.
    pub(crate) fn owe_append(&self) {
        self.append_owed.store(true, Ordering::Relaxed);
    }

    /// Whether the next transaction must append whatever it changes itself.
    pub(crate) fn owes_append(&self) -> bool {
        self.append_owed.load(Ordering::Relaxed)
    }

    /// Delete expired rows if a minute has passed since the last time, and return
    /// when to do it again: at the next append if the batch was full.
    fn prune_if_due(&self, conn: &Connection, now_ms: i64) -> rusqlite::Result<Option<i64>> {
        let due = self.next_prune_ms.load(Ordering::Relaxed);
        // A time further ahead than the interval was set before the clock went back.
        if now_ms < due && due.saturating_sub(now_ms) <= PRUNE_INTERVAL_MS {
            return Ok(None);
        }
        let more = feed::prune_expired(conn, now_ms)?;
        Ok(Some(if more {
            now_ms
        } else {
            now_ms.saturating_add(PRUNE_INTERVAL_MS)
        }))
    }

    /// Tell subscribers of the rows committed since they were last told. Called
    /// only after a commit, on the writer's connection under the writer fence (see
    /// `SharedState::publish_step_feed`). It only reads.
    pub(crate) fn publish(&self, conn: &Connection, written: Written) -> rusqlite::Result<()> {
        self.tell(conn, written)?;
        self.speed.note_readers(conn)
    }

    /// Correct retained aggregate-producer runner verdicts, using the same
    /// committed-row notices as ordinary feed appends. Startup no longer runs
    /// it: it repaired rows judged before live verdicts compared only with
    /// earlier live steps, and those rows have aged out of the feed. Run on
    /// every start it read each retained runner step's whole session and held
    /// registration past the daemon's two-minute deadline.
    #[cfg(test)]
    pub(crate) fn rejudge_runner_steps(
        &self,
        conn: &Connection,
        now_ms: i64,
    ) -> rusqlite::Result<()> {
        let tx = conn.unchecked_transaction()?;
        feed::rejudge_runner_steps(&tx, now_ms)?;
        tx.commit()?;
        self.tell(conn, Written::default())
    }

    fn tell(&self, conn: &Connection, written: Written) -> rusqlite::Result<()> {
        if written.appended {
            self.append_owed.store(false, Ordering::Relaxed);
        }
        if written.caught_up {
            self.unserved_appended.store(true, Ordering::Relaxed);
        }
        if let Some(at) = written.next_prune_ms {
            self.next_prune_ms.store(at, Ordering::Relaxed);
        }
        let through = feed::through(conn)?;
        // Start at the last cursor told, not at this commit's first row: a commit
        // whose notice failed, or a payer link that revised rows, gets its notice
        // too. The first call at startup only learns where the feed stands.
        let before = self.through().unwrap_or(through);
        // Read only the new cursor range, not the retained feed, to decide which
        // session subscriptions need a notice and to bring the output speed up
        // to date.
        let mut changed = Vec::new();
        let mut fed = Vec::new();
        if through > before {
            let mut statement = conn.prepare_cached(
                "SELECT f.harness,f.session,f.step_ref,f.source,f.row_json,f.feed_cursor,
                        CASE WHEN u.feed_cursor IS NOT NULL
                             THEN json_extract(f.row_json,'$.occurred_at_ms') END
                 FROM step_feed f LEFT JOIN unmanaged_feed_step u ON u.feed_cursor=f.feed_cursor
                 WHERE f.feed_cursor>?1 ORDER BY f.feed_cursor",
            )?;
            let mut rows = statement.query([before])?;
            while let Some(row) = rows.next()? {
                let harness: String = row.get(0)?;
                fed.extend(FedStep::decode(
                    row.get(5)?,
                    harness.clone(),
                    row.get(2)?,
                    row.get_ref(3)?.as_str()?,
                    row.get_ref(4)?.as_str()?,
                    row.get(6)?,
                ));
                changed.push(FeedFilter {
                    harness,
                    session: row.get(1)?,
                });
            }
        }
        self.speed.fed(&fed);
        self.notify(through, &changed);
        Ok(())
    }

    /// Append one runner-announced step to the feed and tell subscribers.
    /// Called on the writer's connection under the writer fence (see
    /// `SharedState::publish_runner_step`). This write has no outer transaction
    /// to roll it back if committing fails. Give it its own before notifying.
    pub(crate) fn publish_runner(
        &self,
        conn: &Connection,
        step: &RunnerStep,
    ) -> rusqlite::Result<RunnerAppend> {
        let now_ms = self.now_ms();
        let tx = conn.unchecked_transaction()?;
        let outcome = feed::append_runner_step(&tx, now_ms, step)?;
        let next_prune_ms = self.prune_if_due(&tx, now_ms)?;
        tx.commit()?;
        let written = Written {
            next_prune_ms,
            ..Written::default()
        };
        if let Err(error) = self.tell(conn, written) {
            tracing::warn!(target: "astrocyte", %error,
                "step feed subscribers not told of a live step; the next commit tells them");
        }
        Ok(outcome)
    }

    /// Count one received `step.finished.v1` event.
    pub(crate) fn count_runner(&self, outcome: Result<RunnerAppend, RunnerFailure>) {
        let mut counts = self
            .runner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let count = match outcome {
            Ok(RunnerAppend::Appended) => &mut counts.appended,
            Ok(RunnerAppend::Unchanged) => &mut counts.unchanged,
            Ok(RunnerAppend::Superseded) => &mut counts.superseded,
            Ok(RunnerAppend::OutsideWindow) => &mut counts.outside_window,
            Err(RunnerFailure::Dropped) => &mut counts.dropped,
            Err(RunnerFailure::Failed) => &mut counts.failed,
        };
        *count = count.saturating_add(1);
    }

    /// The `step.finished.v1` events received since startup, by outcome.
    pub fn runner_counts(&self) -> RunnerCounts {
        *self
            .runner
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// Queue a newer `through` for unfiltered subscribers and for subscribers
    /// whose exact `(harness, session)` pair gained a row. A full queue marks
    /// its subscriber lagged and
    /// drops it from the hub.
    fn notify(&self, through: i64, changed: &[FeedFilter]) {
        let mut hub = self.lock();
        if hub.through.is_some_and(|told| told >= through) {
            return;
        }
        hub.through = Some(through);
        if !changed.is_empty() {
            self.publications.steps(feed::encode_cursor(through));
        }
        hub.subscribers.retain(|subscriber| {
            if let Some(filter) = &subscriber.filter {
                if !changed.contains(filter) {
                    return true;
                }
            }
            match subscriber.queue.try_send(through) {
                Ok(()) => true,
                Err(mpsc::error::TrySendError::Full(_)) => {
                    subscriber.lagged.notify_one();
                    false
                }
                Err(mpsc::error::TrySendError::Closed(_)) => false,
            }
        });
    }

    /// The newest feed cursor told to subscribers.
    pub fn through(&self) -> Option<i64> {
        self.lock().through
    }

    /// Subscriptions open now.
    pub fn open_subscriptions(&self) -> usize {
        MAX_FEED_SUBSCRIPTIONS - self.slots.available_permits()
    }

    async fn stream(
        &self,
        sink: &dyn NoticeSink,
        subscriber: &Subscriber,
        mut queue: mpsc::Receiver<i64>,
        opened_at: i64,
    ) -> StreamEnd {
        let mut last_told = opened_at;
        let mut last_sent: Option<tokio::time::Instant> = None;
        loop {
            // A full queue must interrupt even a blocked outbound send, or the
            // subscriber keeps its shared slot until the client reads again.
            let sent = tokio::select! {
                biased;
                () = subscriber.lagged.notified() => return StreamEnd::Lagged { through: last_told },
                sent = async {
                    let mut through = queue.recv().await?;
                    if let Some(sent) = last_sent {
                        tokio::time::sleep_until(sent + NOTICE_INTERVAL).await;
                    }
                    while let Ok(newer) = queue.try_recv() {
                        through = newer;
                    }
                    let notice = json!({ "through": feed::encode_cursor(through) });
                    sink.emit(notice.to_string().into_bytes()).await.ok()?;
                    Some(through)
                } => sent,
            };
            let Some(through) = sent else {
                return StreamEnd::Gone;
            };
            last_told = through;
            last_sent = Some(tokio::time::Instant::now());
        }
    }
}

fn refusal(code: &str, message: impl Into<String>) -> HandlerOutcome {
    HandlerOutcome::Error {
        code: code.into(),
        message: message.into(),
    }
}

/// Serve one `usage.steps.subscribe` request to the end of its stream. The
/// caller has already checked the route's principal with `may_read_feed`.
///
/// A refusal before the first notice is an error reply. The stream then
/// ends in one of four ways: the subscriber cancels (`cancelled`), its
/// route closes (no reply reaches anyone, the route is gone), astrocyte
/// stops or drains (a clean stream end), or the subscriber falls behind
/// its queue (`lagged`, with the last cursor it was told in
/// `detail.through`).
pub async fn subscribe(
    state: &SharedState,
    params: Value,
    sink: &dyn NoticeSink,
    mut stopping: watch::Receiver<bool>,
) -> HandlerOutcome {
    let request = match decode_subscribe(params) {
        Ok(request) => request,
        Err((code, message)) => return refusal(&code, message),
    };
    let filter = match FeedFilter::from_pair(request.harness, request.session) {
        Ok(filter) => filter,
        Err(message) => return refusal("invalid_request", message),
    };
    if *stopping.borrow() {
        return refusal(
            "draining",
            "astrocyte is stopping; subscribe again once it is back",
        );
    }
    let hub = state.step_feed();
    let Ok(_slot) = Arc::clone(&hub.slots).try_acquire_owned() else {
        return refusal(
            "subscription_capacity",
            format!("at most {MAX_FEED_SUBSCRIPTIONS} step feed subscriptions may be open"),
        );
    };
    let (queue_sender, queue) = mpsc::channel(SUBSCRIBER_QUEUE);
    let subscriber = Arc::new(Subscriber {
        queue: queue_sender,
        lagged: Notify::new(),
        filter,
    });
    let opened_at = {
        let mut hub_state = hub.lock();
        hub_state.subscribers.push(Arc::clone(&subscriber));
        hub_state.through.unwrap_or(0)
    };
    let _registration = Registration {
        hub,
        subscriber: Arc::clone(&subscriber),
    };
    let ended = tokio::select! {
        biased;
        () = sink.ended() => return refusal("cancelled", "subscription cancelled"),
        _ = stopping.wait_for(|stopping| *stopping) => return HandlerOutcome::Streamed,
        ended = hub.stream(sink, &subscriber, queue, opened_at) => ended,
    };
    match ended {
        StreamEnd::Gone => HandlerOutcome::Streamed,
        StreamEnd::Lagged { through } => HandlerOutcome::ErrorWithDetail {
            code: "lagged".into(),
            message: "the subscriber fell behind its queue; subscribe again and read from \
                      the last cursor it holds"
                .into(),
            detail: json!({ "through": feed::encode_cursor(through) }),
        },
    }
}

/// A refused `usage.steps.read`, with the detail `cursor_expired` carries.
pub struct ReadRefusal {
    pub code: String,
    pub message: String,
    pub detail: Option<Value>,
}

/// Read a full page, including its evidence. Compact updates never request it.
pub fn read(state: &SharedState, params: Value) -> Result<FeedPage, ReadRefusal> {
    let request = typed(params, "steps read").map_err(plain_refusal)?;
    full_page(state, request)
}

fn full_page(state: &SharedState, request: FeedReadRequest) -> Result<FeedPage, ReadRefusal> {
    read_snapshot(state, |conn, now| feed::read(conn, now, request))
}

fn plain_refusal((code, message): Refusal) -> ReadRefusal {
    ReadRefusal {
        code,
        message,
        detail: None,
    }
}

fn read_snapshot<T>(
    state: &SharedState,
    operation: impl FnOnce(&Connection, i64) -> Result<T, FeedError>,
) -> Result<T, ReadRefusal> {
    let page = state
        .with_read_op(|conn| Ok(operation(conn, state.step_feed().now_ms())))
        .map_err(plain_refusal)?;
    page.map_err(|error| match error {
        FeedError::Refused(refused) => ReadRefusal {
            code: refused.code.into(),
            message: refused.message,
            detail: refused.detail,
        },
        FeedError::Store(error) => ReadRefusal {
            code: "internal".into(),
            message: format!("steps read: {error}"),
            detail: None,
        },
    })
}

/// The first page fixes the end and the clock for a whole walk. When the
/// caller supplies the end, that position's clock is already on the client.
pub(crate) fn read_view(state: &SharedState, params: Value) -> Result<Value, ReadRefusal> {
    let request = match decode_read(params).map_err(plain_refusal)? {
        ReadView::Full(req) => return full_page(state, req).map(|page| json!(page)),
        ReadView::Changes(req) => req,
    };
    let first = request.until.is_none();
    let (page, clock) = read_snapshot(state, |conn, now| {
        let page = feed::changes::read(conn, now, request)?;
        let clock = first.then(|| feed::startup::clock(conn, now)).transpose()?;
        Ok((page, clock))
    })?;
    let mut answer = json!(page);
    if let Some(feed::startup::Clock {
        newest_ms: Some(at),
        newest_valid_until_ms,
        ..
    }) = clock
    {
        answer["newest_ms"] = json!(at);
        answer["newest_valid_until_ms"] = json!(newest_valid_until_ms);
    }
    Ok(answer)
}

/// [`read_view`] as the serve helper's outcome: `{"result": <page>}`, or the
/// refusal with its detail.
pub fn read_outcome(state: &SharedState, params: Value) -> HandlerOutcome {
    match read_view(state, params) {
        Ok(page) => match serde_json::to_vec(&std::collections::BTreeMap::from([("result", page)]))
        {
            Ok(body) => HandlerOutcome::Response(body),
            Err(error) => refusal("internal", format!("steps read reply: {error}")),
        },
        Err(ReadRefusal {
            code,
            message,
            detail: Some(detail),
        }) => HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        },
        Err(ReadRefusal { code, message, .. }) => HandlerOutcome::Error { code, message },
    }
}

/// Record steps `(session, step_ref, occurred_at_ms, cache_read, output,
/// reasoning)` for `producer` in one transaction through the writer, as a
/// reader would, so the feed's rows and notices take their real path. With `fail` the
/// transaction records them and then fails, so it rolls back.
#[cfg(any(test, feature = "test-support"))]
pub fn record_steps_for_test(
    state: &SharedState,
    producer: &str,
    steps: &[TestStep<'_>],
    fail: bool,
) -> Result<(), String> {
    record_steps_with_runner_for_test(state, producer, steps, fail, Some("thalamus"))
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn record_steps_with_runner_for_test(
    state: &SharedState,
    producer: &str,
    steps: &[TestStep<'_>],
    fail: bool,
    runner: Option<&str>,
) -> Result<(), String> {
    use astrocyte_core::fact::ChargeBasis;
    use astrocyte_core::ingest::{
        record_event_in_tx, DeliveryPath, EventRecordRequest, MeasurementInput, StepDetail,
    };
    let token = |role: &str, units: u64| MeasurementInput {
        role: role.into(),
        unit: "token".into(),
        kind: "billed".into(),
        source: format!("usage.{role}"),
        quantity_units: Some(i64::try_from(units).unwrap()),
        quantity_exponent: Some(0),
    };
    let request = |step: &TestStep<'_>| {
        let mut measurements = vec![token("input", 10), token("cache_read", step.cache_read)];
        if let Some(output) = step.output {
            measurements.push(token("output", output));
        }
        if let Some(reasoning) = step.reasoning {
            measurements.push(token("reasoning", reasoning));
        }
        EventRecordRequest {
            producer: producer.into(),
            producer_lineage: None,
            producer_ref: step.step_ref.into(),
            prior_event_ref: None,
            harness: None,
            project_root: None,
            session: Some(step.session.into()),
            run_ref: None,
            flow_ref: None,
            runner: runner.map(Into::into),
            work_class: None,
            occurred_at_ms: Some(step.occurred_at_ms),
            emitted_at_ms: None,
            terminal_status: None,
            attempt_ordinal: None,
            vendor_request_id: None,
            provider: Some("anthropic".into()),
            model: Some("model".into()),
            account_ref: None,
            auth_selection: None,
            resolved_credential: None,
            plan_credit: None,
            raw_plan_credit: None,
            budget_request_id: None,
            owner: None,
            charge_basis: ChargeBasis::Unknown,
            charge_basis_mapping_version: None,
            charge_basis_overrides: None,
            measurements,
            step_detail: StepDetail {
                finish: None,
                context_limit: None,
                message_id: step.message_id.map(Into::into),
                ..Default::default()
            },
        }
    };
    state.ordered_write(|tx| {
        for step in steps {
            record_event_in_tx(tx, &request(step), 1, DeliveryPath::Read)
                .map_err(|error| format!("{error:?}"))?;
        }
        if fail {
            return Err("the test failed this transaction after recording".into());
        }
        Ok(((), true))
    })
}

/// One step for `record_steps_for_test`.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Copy)]
pub struct TestStep<'a> {
    pub session: &'a str,
    pub step_ref: &'a str,
    pub occurred_at_ms: i64,
    pub cache_read: u64,
    pub output: Option<u64>,
    pub reasoning: Option<u64>,
    /// The host message id the reader would record for the step.
    pub message_id: Option<&'a str>,
}

#[cfg(any(test, feature = "test-support"))]
impl<'a> TestStep<'a> {
    /// A step that happened just now, reading 100 cached tokens.
    pub fn now(session: &'a str, step_ref: &'a str) -> Self {
        Self {
            session,
            step_ref,
            occurred_at_ms: crate::state::now_ms(),
            cache_read: 100,
            output: Some(3),
            reasoning: None,
            message_id: None,
        }
    }
}

#[cfg(test)]
pub(crate) fn assert_message_ids_for_test(
    state: &SharedState,
    producer: &str,
    expected: &[(&str, &str)],
) {
    let actual = state
        .with_conn(|conn| {
            conn.prepare(
                "SELECT e.producer_ref,m.message_id FROM usage_event e
            JOIN step_message m ON m.event_key=e.event_key WHERE e.producer=?1
            ORDER BY e.producer_ref",
            )
            .and_then(|mut statement| {
                statement
                    .query_map([producer], |row| {
                        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let expected = expected
        .iter()
        .map(|(step, message)| (step.to_string(), message.to_string()))
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
}

#[cfg(test)]
#[path = "step_feed_commit_tests.rs"]
mod commit_tests;

#[cfg(test)]
mod change_vectors;

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::state::{leased_test_state, now_ms, test_state};
    use crate::test_support::HANG_GUARD;
    use cortexkit_usage_steps::{ReadReply, ReadRequest, SubscribeRequest};

    // Use the pinned package's bytes without depending on a machine's Cargo cache.
    macro_rules! wire_vector {
        ($path:literal) => {
            include_bytes!(concat!("../test-vectors/usage-steps-0.2.1/", $path))
        };
    }

    /// A sink that hands each notice to the test, waits for a permit before
    /// sending one, and never ends on its own.
    struct TestSink {
        sent: mpsc::UnboundedSender<Value>,
        entered: mpsc::UnboundedSender<()>,
        permits: Arc<Semaphore>,
    }

    #[async_trait]
    impl NoticeSink for TestSink {
        async fn emit(&self, notice: Vec<u8>) -> Result<(), String> {
            let _ = self.entered.send(());
            self.permits
                .acquire()
                .await
                .map_err(|error| error.to_string())?
                .forget();
            self.sent
                .send(serde_json::from_slice(&notice).unwrap())
                .map_err(|error| error.to_string())
        }

        async fn ended(&self) {
            std::future::pending::<()>().await;
        }
    }

    fn read_page(state: &SharedState, params: Value) -> Value {
        match read(state, params) {
            Ok(page) => json!(page),
            Err(refusal) => panic!("read refused {}: {}", refusal.code, refusal.message),
        }
    }

    fn wire_params(request: &impl serde::Serialize) -> Value {
        let bytes = serde_json::to_vec(request).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn check_wire_reply(body: &[u8]) {
        #[derive(Deserialize)]
        struct Reply {
            result: ReadReply,
        }
        let reply: Reply = serde_json::from_slice(body).unwrap();
        for row in &reply.result.rows {
            row.check_counts().unwrap();
        }
    }

    fn read_wire_page(state: &SharedState, request: ReadRequest) -> Value {
        read_wire_bytes(state, &serde_json::to_vec(&request).unwrap())
    }

    fn read_wire_bytes(state: &SharedState, bytes: &[u8]) -> Value {
        let request: ReadRequest = serde_json::from_slice(bytes).unwrap();
        request.check_pairing().unwrap();
        let outcome = read_outcome(state, serde_json::from_slice(bytes).unwrap());
        let HandlerOutcome::Response(body) = outcome else {
            panic!("shared read request was refused: {outcome:?}");
        };
        check_wire_reply(&body);
        let reply: Value = serde_json::from_slice(&body).unwrap();
        reply["result"].clone()
    }

    fn replay_shared_read_vectors() {
        let state = test_state();
        state
            .with_conn(|conn| {
                for (cursor, bytes) in [
                    (109, wire_vector!("read/row-every-member.json").as_slice()),
                    (110, wire_vector!("read/row-required-only.json").as_slice()),
                ] {
                    let mut row: Value = serde_json::from_slice(bytes).unwrap();
                    row.as_object_mut().unwrap().remove("cursor");
                    conn.execute(
                        "INSERT INTO step_feed(feed_cursor,harness,step_ref,source,session,committed_at_ms,row_json)
                         VALUES (?1,?2,?3,?4,?5,?6,?7)",
                        rusqlite::params![
                            cursor,
                            row["harness"].as_str().unwrap(),
                            row["step_ref"].as_str().unwrap(),
                            row["source"].as_str().unwrap(),
                            row["session"].as_str().unwrap(),
                            now_ms(),
                            row.to_string(),
                        ],
                    )
                    .map_err(|error| error.to_string())?;
                }
                Ok(())
            })
            .unwrap();
        let mut expected: Value =
            serde_json::from_slice(wire_vector!("read/reply-last-page.json")).unwrap();
        // Cursors are opaque: these seeded rows use the provider's spelling,
        // not the zero-padded spelling used by the client's examples.
        expected["rows"][0]["cursor"] = json!("c109");
        expected["rows"][1]["cursor"] = json!("c110");
        expected["through"] = json!("c110");
        for bytes in [
            wire_vector!("read/request-from-oldest.json").as_slice(),
            wire_vector!("read/request-after.json").as_slice(),
            wire_vector!("tolerant/read-request-null-members.json").as_slice(),
        ] {
            assert_eq!(read_wire_bytes(&state, bytes), expected);
        }
        let mut empty: Value =
            serde_json::from_slice(wire_vector!("read/reply-session-empty.json")).unwrap();
        empty["through"] = json!("c110");
        assert_eq!(
            read_wire_bytes(&state, wire_vector!("read/request-session.json")),
            empty
        );
        let selected = read_wire_page(
            &state,
            ReadRequest::new().for_session("example-runner", "ses_ex_f"),
        );
        assert_eq!(selected["rows"], json!([expected["rows"][0]]));
        assert_eq!(selected["next"], Value::Null);
        assert_eq!(selected["through"], "c110");
    }

    fn feed_rows(state: &SharedState) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM step_feed", [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn step<'a>(session: &'a str, step_ref: &'a str, at: i64, cache_read: u64) -> TestStep<'a> {
        TestStep {
            occurred_at_ms: at,
            cache_read,
            ..TestStep::now(session, step_ref)
        }
    }

    /// A transaction that recorded steps and then rolled back appends
    /// nothing to the feed and tells no subscriber; a committed one appends
    /// its rows and tells subscribers the cursor a fresh reader sees.
    #[test]
    fn a_notice_is_sent_only_after_its_steps_commit() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_test_state(&directory);
        let told = state.step_feed().through();
        record_steps_for_test(&state, "pi", &[TestStep::now("rolled-back", "rb:1")], true)
            .unwrap_err();
        assert_eq!(
            state.step_feed().through(),
            told,
            "subscribers were told of a transaction that rolled back"
        );
        assert_eq!(feed_rows(&state), 0);
        record_steps_for_test(
            &state,
            "pi",
            &[TestStep::now("kept", "k:1"), TestStep::now("other", "o:1")],
            false,
        )
        .unwrap();
        let reader = Connection::open(directory.path().join("ledger.db")).unwrap();
        let committed = feed::through(&reader).unwrap();
        assert_eq!(state.step_feed().through(), Some(committed));
        assert_eq!(feed_rows(&state), 2);
    }

    /// Pages follow `next` in commit order until `next` is null, and every
    /// page states the same `through`.
    #[test]
    fn reads_page_through_the_feed_in_commit_order() {
        let state = test_state();
        let at = now_ms();
        for (index, step_ref) in ["a:1", "a:2", "a:3", "a:4", "a:5"].iter().enumerate() {
            let offset = i64::try_from(index).unwrap();
            record_steps_for_test(
                &state,
                "pi",
                &[step("a", step_ref, at + offset, 100)],
                false,
            )
            .unwrap();
        }
        let mut seen = Vec::new();
        let mut params = json!({"limit": 2});
        loop {
            let page = read_page(&state, params.clone());
            assert_eq!(page["through"], json!(feed::encode_cursor(5)));
            for row in page["rows"].as_array().unwrap() {
                seen.push(row["step_ref"].as_str().unwrap().to_string());
                assert_eq!(row["harness"], "pi");
                assert_eq!(row["session"], "a");
                assert_eq!(row["source"], "file");
            }
            match page["next"].as_str() {
                Some(next) => params = json!({"after": next, "limit": 2}),
                None => break,
            }
        }
        assert_eq!(seen, ["a:1", "a:2", "a:3", "a:4", "a:5"]);
        for (after, code) in [("c99", "cursor_expired"), ("99", "invalid_request")] {
            let refused = read(&state, json!({"after": after})).err().unwrap();
            assert_eq!(refused.code, code, "{after}");
        }
    }

    #[test]
    fn unfiltered_read_keeps_its_reply_bytes() {
        let state = test_state();
        let step = TestStep::now("s", "s:1");
        record_steps_for_test(&state, "pi", &[step], false).unwrap();
        let request = ReadRequest::new();
        request.check_pairing().unwrap();
        let HandlerOutcome::Response(body) = read_outcome(&state, wire_params(&request)) else {
            panic!("unfiltered read did not return a response");
        };
        check_wire_reply(&body);
        let body = String::from_utf8(body).unwrap();
        let time = format!("\"occurred_at_ms\":{}", step.occurred_at_ms);
        assert_eq!(body.matches(&time).count(), 1);
        assert_eq!(
            body.replace(&time, "\"occurred_at_ms\":0").as_bytes(),
            br#"{"result":{"next":null,"rows":[{"cache_read":100,"cursor":"c1","harness":"pi","input":10,"model":"model","occurred_at_ms":0,"output":3,"prompt":110,"prompt_dropped":false,"provider":"anthropic","session":"s","source":"file","step_ref":"s:1","verdict":"cold_start"}],"through":"c1"}}"#
        );
    }

    #[test]
    fn filtered_reads_page_only_the_sessions_latest_rows() {
        let state = test_state();
        let at = now_ms();
        for (harness, session, reference, time) in [
            ("pi", "chosen", "later", at),
            ("pi", "other", "other", at),
            ("opencode", "chosen", "other-harness", at),
            ("pi", "chosen", "earlier", at - 1_000),
            ("pi", "other", "tail", at + 1_000),
        ] {
            record_steps_for_test(
                &state,
                harness,
                &[step(session, reference, time, 100)],
                false,
            )
            .unwrap();
        }
        let first = read_wire_page(
            &state,
            ReadRequest::new().for_session("pi", "chosen").with_limit(1),
        );
        assert_eq!(first["through"], "c6", "a changed step was not sent again");
        assert_eq!(
            first["next"], "c4",
            "filtered pagination counted an unrelated row"
        );
        assert_eq!(first["rows"].as_array().unwrap().len(), 1);
        assert_eq!(first["rows"][0]["step_ref"], "earlier");
        let last = read_wire_page(
            &state,
            ReadRequest::new()
                .for_session("pi", "chosen")
                .with_limit(1)
                .after(first["next"].as_str().unwrap()),
        );
        assert_eq!(last["through"], "c6");
        assert_eq!(last["next"], Value::Null);
        assert_eq!(last["rows"].as_array().unwrap().len(), 1);
        assert_eq!(last["rows"][0]["step_ref"], "later");
        assert_eq!(last["rows"][0]["cursor"], "c5");
        assert_ne!(last["rows"][0]["verdict"], "cold_start");
        for page in [&first, &last] {
            assert_eq!(page["rows"][0]["harness"], "pi");
            assert_eq!(page["rows"][0]["session"], "chosen");
        }
        for request in [
            ReadRequest::new().for_session("pi", "chosen").after("c6"),
            ReadRequest::new().for_session("PI", "chosen"),
            ReadRequest::new().for_session("pi", "Chosen"),
        ] {
            let empty = read_wire_page(&state, request);
            assert_eq!(empty, json!({"rows": [], "next": null, "through": "c6"}));
        }
        replay_shared_read_vectors();
    }

    #[tokio::test]
    async fn feed_filters_require_a_pair_and_keep_unknown_members_malformed() {
        let state = test_state();
        let (sent, _notices) = mpsc::unbounded_channel();
        let (entered, _entered) = mpsc::unbounded_channel();
        let sink = TestSink {
            sent,
            entered,
            permits: Arc::new(Semaphore::new(0)),
        };
        let (_stop, stopping) = watch::channel(false);
        for (params, expected) in [
            (json!({"harness": "pi"}), "invalid_request"),
            (json!({"session": "s"}), "invalid_request"),
            (json!({"harness": "pi", "session": null}), "invalid_request"),
            (json!({"harness": null, "session": "s"}), "invalid_request"),
            (json!({"unknown": "s"}), "malformed"),
            (json!({"harness": 1, "session": "s"}), "malformed"),
            (
                serde_json::from_slice(wire_vector!("rejected/read-request-harness-alone.json"))
                    .unwrap(),
                "invalid_request",
            ),
            (
                serde_json::from_slice(wire_vector!(
                    "rejected/subscribe-request-session-alone.json"
                ))
                .unwrap(),
                "invalid_request",
            ),
        ] {
            let (read_params, subscribe_params) = if expected == "invalid_request" {
                let read: ReadRequest = serde_json::from_value(params.clone()).unwrap();
                let subscription: SubscribeRequest = serde_json::from_value(params).unwrap();
                assert!(read.check_pairing().is_err());
                assert!(subscription.check_pairing().is_err());
                assert!(cortexkit_usage_steps::codes::SUBSCRIBE_REFUSALS.contains(&expected));
                (wire_params(&read), wire_params(&subscription))
            } else {
                (params.clone(), params)
            };
            let refused = read(&state, read_params).err().unwrap();
            assert_eq!(refused.code, expected);
            let outcome = tokio::time::timeout(
                HANG_GUARD,
                subscribe(&state, subscribe_params, &sink, stopping.clone()),
            )
            .await
            .expect("an invalid filter opened a subscription instead of being refused");
            let HandlerOutcome::Error { code, .. } = outcome else {
                panic!("invalid filter was not refused: {outcome:?}");
            };
            assert_eq!(code, expected);
            assert_eq!(state.step_feed().open_subscriptions(), 0);
        }
        assert_eq!(
            read_page(&state, json!({"harness": null, "session": null})),
            read_page(&state, json!({}))
        );
        assert_eq!(
            read_page(&state, json!({"harness": "", "session": ""})),
            json!({"rows": [], "next": null, "through": "c0"})
        );
    }

    /// A step that arrives late, earlier in its session than a step already
    /// in the feed, changes that later step's verdict: the later step's whole
    /// row is sent again at a new cursor, and a read returns only its newest
    /// row.
    #[test]
    fn a_verdict_changed_by_a_late_earlier_step_is_sent_again() {
        let state = test_state();
        let at = now_ms();
        record_steps_for_test(&state, "pi", &[step("s", "later", at, 100)], false).unwrap();
        let first = read_page(&state, json!({}));
        assert_eq!(first["rows"][0]["verdict"], "cold_start");
        let first_cursor = first["rows"][0]["cursor"].as_str().unwrap().to_string();

        record_steps_for_test(
            &state,
            "pi",
            &[step("s", "earlier", at - 1_000, 100)],
            false,
        )
        .unwrap();
        let page = read_page(&state, json!({ "after": first_cursor }));
        let rows = page["rows"].as_array().unwrap();
        let by_ref = |step_ref: &str| {
            rows.iter()
                .find(|row| row["step_ref"] == step_ref)
                .unwrap_or_else(|| panic!("{step_ref} was not sent again: {page}"))
                .clone()
        };
        assert_eq!(by_ref("earlier")["verdict"], "cold_start");
        let later = by_ref("later");
        assert_ne!(later["verdict"], "cold_start", "{later}");
        assert_ne!(later["cursor"], json!(first_cursor));
        let whole = read_page(&state, json!({}));
        let laters: Vec<_> = whole["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["step_ref"] == "later")
            .collect();
        assert_eq!(
            laters.len(),
            1,
            "the newest row for an identity wins: {whole}"
        );
        assert_eq!(laters[0]["cursor"], later["cursor"]);
    }

    /// Once retention has deleted rows after a cursor, a read from that
    /// cursor is refused `cursor_expired` with the newest cursor in the
    /// detail.
    #[test]
    fn a_read_from_beyond_the_window_is_refused_cursor_expired() {
        let state = test_state();
        record_steps_for_test(&state, "pi", &[TestStep::now("s", "s:1")], false).unwrap();
        let held = read_page(&state, json!({"after": "c0"}));
        assert_eq!(held["rows"].as_array().unwrap().len(), 1);
        let a_day_later = now_ms() + feed::FEED_WINDOW_MS + 60_000;
        state
            .with_conn(|conn| {
                feed::prune_expired(conn, a_day_later).map_err(|error| error.to_string())
            })
            .unwrap();
        let refused = read(&state, json!({"after": "c0"})).err().unwrap();
        assert_eq!(refused.code, "cursor_expired");
        assert_eq!(refused.detail, Some(json!({"through": held["through"]})));
        let reply = crate::route_reply::finish(
            crate::ops::OP_STEPS_READ,
            read_outcome(&state, json!({"after": "c0"})),
        );
        let HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } = reply
        else {
            panic!("a read from an expired cursor must be refused with the newest cursor");
        };
        assert_eq!(code, "cursor_expired");
        assert_eq!(
            message,
            "after is older than the rows the feed still holds, or newer than its newest one; \
             reload history with usage.cache.steps and read from through"
        );
        assert_eq!(
            detail,
            json!({"through":held["through"], "causes":[{"code":"step_position_expired", "group":"wait"}]})
        );
        let fresh = read_page(&state, json!({}));
        assert_eq!(fresh["rows"], json!([]));
        assert_eq!(fresh["through"], held["through"]);
        let refused = read(
            &state,
            json!({"after": "c0", "harness": "pi", "session": "s"}),
        )
        .err()
        .unwrap();
        assert_eq!(refused.code, "cursor_expired");
        assert_eq!(refused.detail, Some(json!({"through": held["through"]})));
    }

    struct ByteSink(mpsc::UnboundedSender<Vec<u8>>);

    #[async_trait]
    impl NoticeSink for ByteSink {
        async fn emit(&self, notice: Vec<u8>) -> Result<(), String> {
            self.0.send(notice).map_err(|error| error.to_string())
        }

        async fn ended(&self) {
            std::future::pending::<()>().await;
        }
    }

    #[tokio::test]
    async fn cache_chain_published_vectors_match_real_step_feed_handlers() {
        use cortexkit_bus_naming::AccountNames;

        const AT: i64 = 4_000_000_000_000;
        const SESSION: &str = "synthetic-cache-chain";
        let state = test_state();
        let params = json!({"harness": "pi", "session": SESSION});
        let (stop, stopping) = watch::channel(false);
        let (sent, mut notices) = mpsc::unbounded_channel();
        let serving = tokio::spawn({
            let state = state.clone();
            let params = params.clone();
            async move { subscribe(&state, params, &ByteSink(sent), stopping).await }
        });
        tokio::time::timeout(HANG_GUARD, async {
            while state.step_feed().open_subscriptions() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("subscription did not open");

        let examples = [
            ("continued", Some(json!({"continued": true}))),
            (
                "expired",
                Some(json!({"continued": false, "reason": "expired"})),
            ),
            (
                "first-request",
                Some(json!({"continued": false, "reason": "first_request"})),
            ),
            ("no-reason", Some(json!({"continued": false}))),
            ("no-chain", None),
        ];
        let names = AccountNames::derive("box_feed").unwrap();
        for (index, (step_ref, chain)) in examples.iter().enumerate() {
            let (subject, body) =
                crate::runner_steps::test_event(&names, "minimal", "broca", |body| {
                    let at = AT + i64::try_from(index).unwrap() * 100;
                    body["harness_step_ref"] = json!(step_ref);
                    body["session"] = json!(SESSION);
                    body["started_at_ms"] = json!(at);
                    body["finished_at_ms"] = json!(at + 10);
                    if let Some(chain) = chain {
                        body["cache"] = json!({"chain": chain});
                    }
                });
            crate::runner_steps::admit(&state, &subject, &body);
        }

        let notice = tokio::time::timeout(HANG_GUARD, notices.recv())
            .await
            .expect("subscriber was not notified")
            .unwrap();
        stop.send(true).unwrap();
        let outcome = tokio::time::timeout(HANG_GUARD, serving)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(outcome, HandlerOutcome::Streamed));

        let HandlerOutcome::Response(reply) = read_outcome(&state, params) else {
            panic!("step feed read refused");
        };
        check_wire_reply(&reply);
        let reply: Value = serde_json::from_slice(&reply).unwrap();
        let rows = reply["result"]["rows"].as_array().unwrap();
        assert_eq!(rows.len(), examples.len());
        for (row, (step_ref, chain)) in rows.iter().zip(&examples) {
            assert_eq!(row["source"], "runner");
            assert_eq!(row["step_ref"], *step_ref);
            assert_eq!(row.get("cache_chain"), chain.as_ref(), "{step_ref}");
        }
        let parsed_notice: Value = serde_json::from_slice(&notice).unwrap();
        assert_eq!(
            parsed_notice,
            json!({"through": reply["result"]["through"]})
        );
        let mut read_bytes = serde_json::to_vec_pretty(&reply).unwrap();
        read_bytes.push(b'\n');
        let mut notice_bytes = notice;
        notice_bytes.push(b'\n');
        check_cache_chain_vectors([
            ("reply-feed-read.json", read_bytes),
            ("notice-feed-subscribe.json", notice_bytes),
        ]);
    }

    fn check_cache_chain_vectors(frames: [(&str, Vec<u8>); 2]) {
        check_step_feed_vector_set(
            "usage-steps-cache-chain-v1",
            "ASTROCYTE_REGENERATE_CACHE_CHAIN",
            "# Usage step feed cache chain v1\n\n\
Synthetic samples from astrocyte's `usage.steps.read` and `usage.steps.subscribe`\n\
handlers after admitting llm-runner 0.10.7 step events. The read shows a continued\n\
chain, `expired`, `first_request`, a non-continuation with no reason, and a step\n\
with no chain report. The coalesced notice contains only the newest committed\n\
cursor (`through`). All identities, timestamps and counts are invented.\n\n\
Regenerate the files with `ASTROCYTE_REGENERATE_CACHE_CHAIN=1 cargo test\n\
--workspace --locked cache_chain_published_vectors_match_real_step_feed_handlers`,\n\
but only before the set is tagged and shared. Readers pin these bytes, so once\n\
the set is shared a change goes in a new versioned folder instead.\n\
The ordinary test compares the samples, SHA256SUMS and this README byte for byte.\n\n",
            frames,
        );
    }

    #[test]
    fn cache_chain_v2_published_vectors_match_real_step_feed_handlers() {
        use cortexkit_bus_naming::AccountNames;

        const AT: i64 = 4_000_000_000_000;
        const SESSION: &str = "synthetic-cache-chain-v2";
        let state = test_state();
        let names = AccountNames::derive("box_feed").unwrap();
        let admit = |step_ref: &str, at: i64, chain: Value| {
            let (subject, body) =
                crate::runner_steps::test_event(&names, "minimal", "broca", |body| {
                    body["harness_step_ref"] = json!(step_ref);
                    body["session"] = json!(SESSION);
                    body["started_at_ms"] = json!(at - 10);
                    body["finished_at_ms"] = json!(at);
                    body["cache"] = json!({"chain": chain});
                });
            crate::runner_steps::admit(&state, &subject, &body);
        };
        let read = || {
            let HandlerOutcome::Response(reply) =
                read_outcome(&state, json!({"harness": "pi", "session": SESSION}))
            else {
                panic!("step feed read refused");
            };
            check_wire_reply(&reply);
            serde_json::from_slice::<Value>(&reply).unwrap()
        };

        let continued = json!({"continued": true});
        admit("runner-then-file", AT, continued.clone());
        let runner = read();
        assert_eq!(runner["result"]["rows"][0]["source"], "runner");
        assert_eq!(runner["result"]["rows"][0]["cache_chain"], continued);

        record_steps_for_test(
            &state,
            "pi",
            &[
                step(SESSION, "runner-then-file", AT, 100),
                step(SESSION, "file-then-runner", AT + 100, 100),
                step(SESSION, "file-only", AT + 200, 100),
            ],
            false,
        )
        .unwrap();
        let expired = json!({"continued": false, "reason": "expired"});
        admit("file-then-runner", AT + 100, expired.clone());
        let files = read();
        let rows = files["result"]["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        for (step_ref, chain) in [
            ("runner-then-file", Some(continued)),
            ("file-then-runner", Some(expired)),
            ("file-only", None),
        ] {
            let row = rows.iter().find(|row| row["step_ref"] == step_ref).unwrap();
            assert_eq!(row["source"], "file");
            assert_eq!(row.get("cache_chain"), chain.as_ref(), "{step_ref}");
        }
        assert_eq!(rows.last().unwrap()["step_ref"], "file-then-runner");

        let pretty = |reply: &Value| {
            let mut bytes = serde_json::to_vec_pretty(reply).unwrap();
            bytes.push(b'\n');
            bytes
        };
        check_step_feed_vector_set(
            "usage-steps-cache-chain-v2",
            "ASTROCYTE_REGENERATE_CACHE_CHAIN_V2",
            "# Usage step feed cache chain v2\n\n\
Synthetic samples from astrocyte's `usage.steps.read` handler. The first reply\n\
shows a runner row with a continued chain. In the second reply, its file row\n\
keeps that chain, a late runner event has re-emitted a different file row\n\
with an `expired` chain report, and a file-only step has no report. All\n\
identities, timestamps and counts are invented.\n\n\
Regenerate the files with `ASTROCYTE_REGENERATE_CACHE_CHAIN_V2=1 cargo test\n\
--workspace --locked cache_chain_v2_published_vectors_match_real_step_feed_handlers`,\n\
but only before the set is tagged and shared. Readers pin these bytes, so once\n\
the set is shared a change goes in a new versioned folder instead.\n\
The ordinary test compares the samples, SHA256SUMS and this README byte for byte.\n\n",
            [
                ("reply-feed-read-runner.json", pretty(&runner)),
                ("reply-feed-read-files.json", pretty(&files)),
            ],
        );
    }

    pub(crate) fn check_step_feed_vector_set<const N: usize>(
        set: &str,
        regenerate_env: &str,
        readme: &str,
        frames: [(&str, Vec<u8>); N],
    ) {
        use sha2::{Digest, Sha256};

        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("test-vectors")
            .join(set);
        let regenerate = std::env::var_os(regenerate_env).is_some();
        if regenerate {
            std::fs::create_dir_all(&dir).unwrap();
        }
        let check = |file, bytes: Vec<u8>| {
            let path = dir.join(file);
            if regenerate {
                std::fs::write(path, bytes).unwrap();
            } else {
                assert_eq!(std::fs::read(path).unwrap(), bytes, "{file}");
            }
        };
        let mut sums = String::new();
        let mut table = String::new();
        for (file, bytes) in frames {
            let hash = format!("{:x}", Sha256::digest(&bytes));
            sums.push_str(&format!("{hash}  {file}\n"));
            table.push_str(&format!("| `{file}` | `{hash}` |\n"));
            check(file, bytes);
        }
        check("SHA256SUMS", sums.into_bytes());
        check(
            "README.md",
            format!("{readme}| File | SHA-256 |\n| --- | --- |\n{table}").into_bytes(),
        );
    }

    #[tokio::test]
    async fn stopped_step_estimate_vectors_match_real_step_feed_handlers() {
        use cortexkit_bus_naming::AccountNames;

        const AT: i64 = 4_000_000_000_000;
        const SESSION: &str = "synthetic-stopped-usage";
        let state = test_state();
        let params = json!({"harness": "pi", "session": SESSION});
        let (stop, stopping) = watch::channel(false);
        let (sent, mut notices) = mpsc::unbounded_channel();
        let serving = tokio::spawn({
            let state = state.clone();
            let params = params.clone();
            async move { subscribe(&state, params, &ByteSink(sent), stopping).await }
        });
        tokio::time::timeout(HANG_GUARD, async {
            while state.step_feed().open_subscriptions() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("subscription did not open");

        let names = AccountNames::derive("box_feed").unwrap();
        for (index, (step_ref, sample)) in [
            ("reported", "stopped_estimated"),
            ("estimated", "stopped_estimated"),
            ("crashed", "stopped_crash_input_estimated"),
        ]
        .into_iter()
        .enumerate()
        {
            let (subject, body) =
                crate::runner_steps::test_event(&names, sample, "broca", |body| {
                    let at = AT + i64::try_from(index).unwrap() * 100;
                    body["harness_step_ref"] = json!(step_ref);
                    body["step_id"] = json!(step_ref);
                    body["attempt_id"] = json!(step_ref);
                    body["seq"] = json!(index + 1);
                    body["session"] = json!(SESSION);
                    body["started_at_ms"] = json!(at);
                    body["finished_at_ms"] = json!(at + 10);
                    if step_ref == "reported" {
                        body.as_object_mut().unwrap().remove("estimated");
                        body["reasoning_tokens"] = json!(0);
                    }
                });
            crate::runner_steps::admit(&state, &subject, &body);
        }

        let notice = tokio::time::timeout(HANG_GUARD, notices.recv())
            .await
            .expect("subscriber was not notified")
            .unwrap();
        stop.send(true).unwrap();
        let outcome = tokio::time::timeout(HANG_GUARD, serving)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(outcome, HandlerOutcome::Streamed));

        let HandlerOutcome::Response(reply) = read_outcome(&state, params) else {
            panic!("step feed read refused");
        };
        check_wire_reply(&reply);
        let reply: Value = serde_json::from_slice(&reply).unwrap();
        let rows = reply["result"]["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        for row in rows {
            assert_eq!(row["source"], "runner");
            cortexkit_usage_steps::StepRow::check_closed(row).unwrap();
        }
        assert_eq!(rows[0]["step_ref"], "reported");
        assert_eq!(rows[0]["output"], 12);
        assert_eq!(rows[0]["reasoning"], 0);
        assert!(rows[0].get("estimated").is_none());
        assert_eq!(rows[1]["step_ref"], "estimated");
        assert_eq!(rows[1]["input"], 84);
        assert_eq!(rows[1]["output"], 12);
        assert_eq!(rows[1]["estimated"], json!(["output"]));
        assert!(rows[1].get("reasoning").is_none());
        assert_eq!(rows[2]["step_ref"], "crashed");
        assert_eq!(rows[2]["input"], 64);
        assert_eq!(rows[2]["estimated"], json!(["input"]));
        assert!(rows[2].get("output").is_none());
        assert!(rows[2].get("reasoning").is_none());
        assert_eq!(
            serde_json::from_slice::<Value>(&notice).unwrap(),
            json!({"through": reply["result"]["through"]})
        );

        let mut read_bytes = serde_json::to_vec_pretty(&reply).unwrap();
        read_bytes.push(b'\n');
        let mut notice_bytes = notice;
        notice_bytes.push(b'\n');
        check_step_feed_vector_set(
            "usage-steps-estimated-v1",
            "ASTROCYTE_REGENERATE_STEP_ESTIMATES",
            "# Usage step feed estimates v1\n\n\
Synthetic samples from the `usage.steps.read` and `usage.steps.subscribe` handlers.\n\
The read includes reported usage with measured zero reasoning, a stopped step\n\
with estimated output and unknown hidden reasoning, and a crash with estimated\n\
input but no output or reasoning counters. The notice carries only `through`,\n\
the newest committed feed cursor.\n\n\
Regenerate with `ASTROCYTE_REGENERATE_STEP_ESTIMATES=1 cargo test --workspace\n\
--locked stopped_step_estimate_vectors_match_real_step_feed_handlers`. The ordinary\n\
test checks the samples, SOURCE.md, SHA256SUMS and this README byte for byte. Once\n\
shared, keep the bytes pinned and add a versioned folder for any changes.\n\n",
            [
                ("reply-feed-read.json", read_bytes),
                ("notice-feed-subscribe.json", notice_bytes),
                (
                    "SOURCE.md",
                    b"# Source\n\n\
The runner inputs are the published `stopped_estimated` and\n\
`stopped_crash_input_estimated` examples from `cortexkit-role-llm-runner` 0.10.25,\n\
`test-vectors/llm-runner-v1/step-events.json` (commons release `52f93fbc`).\n\
The test assigns synthetic feed identities, sequence numbers and timestamps.\n\
The reported case uses the stopped sample's counts without `estimated` and\n\
adds an explicit provider-reported zero for reasoning. The other cases retain\n\
the published counters and estimate marks unchanged.\n\n\
Astrocyte admits these inputs through the runner event reader and runs the\n\
same handlers that serve feed reads and subscription notices. The snapshots\n\
contain no captured account, session or provider data.\n"
                        .to_vec(),
                ),
            ],
        );
    }

    #[test]
    fn stopped_step_estimates_follow_file_counts_in_both_arrival_orders() {
        use crate::ops::{dispatch, OP_CACHE_STEPS, OP_STEPS_READ};
        use cortexkit_bus_naming::AccountNames;

        const AT: i64 = 4_000_000_000_000;
        let names = AccountNames::derive("box_feed").unwrap();
        for runner_first in [true, false] {
            let state = test_state();
            let cases = [
                ("missing", None, 12, true),
                ("matching", Some(12), 12, true),
                ("different", Some(0), 0, false),
            ];
            let steps = cases.map(|(step_ref, output, _, _)| TestStep {
                output,
                occurred_at_ms: AT,
                ..TestStep::now("stopped-usage", step_ref)
            });
            let record = || record_steps_for_test(&state, "pi", &steps, false).unwrap();
            if !runner_first {
                record();
            }
            for (index, step) in steps.iter().enumerate() {
                let (subject, body) =
                    crate::runner_steps::test_event(&names, "stopped_estimated", "broca", |body| {
                        body["harness_step_ref"] = json!(step.step_ref);
                        body["step_id"] = json!(step.step_ref);
                        body["attempt_id"] = json!(step.step_ref);
                        body["seq"] = json!(index + 1);
                        body["session"] = json!(step.session);
                        body["cache_write_tokens"] = json!(30);
                        body["estimated"] = json!(["output_tokens", "cache_write_tokens"]);
                        body["started_at_ms"] = json!(AT);
                        body["finished_at_ms"] = json!(AT + 10);
                    });
                crate::runner_steps::admit(&state, &subject, &body);
            }
            if runner_first {
                record();
            }
            let params = json!({"harness": "pi", "session": "stopped-usage"});
            let feed = dispatch(&state, OP_STEPS_READ, params.clone()).unwrap();
            let cache = dispatch(&state, OP_CACHE_STEPS, params).unwrap();
            let feed = feed["rows"].as_array().unwrap();
            let cache = cache["steps"].as_array().unwrap();
            assert_eq!(feed.len(), cases.len());
            assert_eq!(cache.len(), cases.len());
            for (name, recorded, served, marked) in cases {
                let context = format!("{name}, runner_first={runner_first}");
                let row = feed.iter().find(|row| row["step_ref"] == name).unwrap();
                assert_eq!(row["source"], "file", "{context}");
                assert_eq!(row["output"], served, "{context}");
                assert_eq!(row["cache_write"], 30, "{context}");
                assert_eq!(row["prompt"], 140, "{context}");
                assert_eq!(
                    row["estimated"],
                    if marked {
                        json!(["output", "cache_write"])
                    } else {
                        json!(["cache_write"])
                    },
                    "{context}"
                );
                let durable = cache.iter().find(|row| row["step_ref"] == name).unwrap();
                assert_eq!(durable.get("output").cloned(), recorded.map(Value::from));
                assert_eq!(durable["prompt"], 110);
                assert!(durable.get("cache_write").is_none());
                assert!(durable.get("estimated").is_none());
            }
        }
    }

    #[tokio::test]
    async fn filtered_subscriptions_only_queue_their_sessions_appends() {
        let state = test_state();
        let (stop, stopping) = watch::channel(false);
        let (filtered_tx, mut filtered) = mpsc::unbounded_channel();
        let (all_tx, mut all) = mpsc::unbounded_channel();
        let (vector_tx, mut vector_filtered) = mpsc::unbounded_channel();
        let (vector_all_tx, mut vector_all) = mpsc::unbounded_channel();
        let mut serving = Vec::new();
        for (bytes, sender) in [
            (
                serde_json::to_vec(&SubscribeRequest::new().for_session("pi", "chosen")).unwrap(),
                filtered_tx,
            ),
            (
                serde_json::to_vec(&SubscribeRequest::new()).unwrap(),
                all_tx,
            ),
            (
                wire_vector!("subscribe/request-session.json").to_vec(),
                vector_tx,
            ),
            (
                wire_vector!("subscribe/request.json").to_vec(),
                vector_all_tx,
            ),
        ] {
            let request: SubscribeRequest = serde_json::from_slice(&bytes).unwrap();
            request.check_pairing().unwrap();
            let params = serde_json::from_slice(&bytes).unwrap();
            let state = state.clone();
            let stopping = stopping.clone();
            serving.push(tokio::spawn(async move {
                subscribe(&state, params, &ByteSink(sender), stopping).await
            }));
        }
        tokio::time::timeout(HANG_GUARD, async {
            while state.step_feed().lock().subscribers.len() != 4 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("subscriptions never registered");
        for (harness, session, reference) in [
            ("pi", "other", "other"),
            ("opencode", "chosen", "other-harness"),
        ] {
            record_steps_for_test(&state, harness, &[TestStep::now(session, reference)], false)
                .unwrap();
            // Publication is synchronous; an unrelated append must not even
            // occupy a filtered queue slot or cause that subscriber to lag.
            let hub = state.step_feed().lock();
            for subscriber in hub.subscribers.iter().filter(|s| s.filter.is_some()) {
                assert_eq!(
                    subscriber.queue.capacity(),
                    SUBSCRIBER_QUEUE,
                    "an unrelated append occupied the filtered queue"
                );
            }
        }
        let unfiltered = tokio::time::timeout(HANG_GUARD, all.recv())
            .await
            .expect("unfiltered subscription was not notified")
            .unwrap();
        assert_eq!(unfiltered, br#"{"through":"c2"}"#);
        let unfiltered_vector = tokio::time::timeout(HANG_GUARD, vector_all.recv())
            .await
            .expect("unfiltered vector subscription was not notified")
            .unwrap();
        assert_eq!(unfiltered_vector, br#"{"through":"c2"}"#);
        assert!(filtered.try_recv().is_err());
        assert!(vector_filtered.try_recv().is_err());
        record_steps_for_test(&state, "pi", &[TestStep::now("chosen", "own")], false).unwrap();
        let own = tokio::time::timeout(HANG_GUARD, filtered.recv())
            .await
            .expect("filtered subscription was not notified")
            .unwrap();
        assert_eq!(own, br#"{"through":"c3"}"#);
        assert!(vector_filtered.try_recv().is_err());
        record_steps_for_test(
            &state,
            "opencode",
            &[TestStep::now("ses_demo01", "vector-own")],
            false,
        )
        .unwrap();
        let vector_notice = tokio::time::timeout(HANG_GUARD, vector_filtered.recv())
            .await
            .expect("filtered vector subscription was not notified")
            .unwrap();
        assert_eq!(vector_notice, br#"{"through":"c4"}"#);
        stop.send(true).unwrap();
        for task in serving {
            let outcome = tokio::time::timeout(HANG_GUARD, task)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(outcome, HandlerOutcome::Streamed));
        }
        assert_eq!(state.step_feed().open_subscriptions(), 0);
    }

    /// A runner row wakes the subscription filtered to its own harness and
    /// session, and only that one.
    #[tokio::test]
    async fn a_runner_row_wakes_its_sessions_filtered_subscription() {
        let state = test_state();
        let (stop, stopping) = watch::channel(false);
        let (own_tx, mut own) = mpsc::unbounded_channel();
        let (other_tx, mut other) = mpsc::unbounded_channel();
        let mut serving = Vec::new();
        for (session, sender) in [("session_a", own_tx), ("session_b", other_tx)] {
            let state = state.clone();
            let stopping = stopping.clone();
            let params = json!({"harness": "broca", "session": session});
            serving.push(tokio::spawn(async move {
                subscribe(&state, params, &ByteSink(sender), stopping).await
            }));
        }
        tokio::time::timeout(HANG_GUARD, async {
            while state.step_feed().lock().subscribers.len() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("subscriptions never registered");
        let names = cortexkit_bus_naming::AccountNames::derive("box_feed").unwrap();
        let (subject, body) = crate::runner_steps::test_event(&names, "minimal", "broca", |_| {});
        crate::runner_steps::admit(&state, &subject, &body);
        // Publication is synchronous: only the matching session's queue
        // receives a notice.
        for subscriber in state.step_feed().lock().subscribers.iter() {
            if subscriber.filter.as_ref().unwrap().session == "session_b" {
                assert_eq!(subscriber.queue.capacity(), SUBSCRIBER_QUEUE);
            }
        }
        let notice = tokio::time::timeout(HANG_GUARD, own.recv())
            .await
            .expect("the session's subscription was not notified of its runner row")
            .unwrap();
        assert_eq!(notice, br#"{"through":"c1"}"#);
        assert!(other.try_recv().is_err());
        stop.send(true).unwrap();
        for task in serving {
            tokio::time::timeout(HANG_GUARD, task)
                .await
                .unwrap()
                .unwrap();
        }
    }

    #[tokio::test]
    async fn rejudged_runner_rows_are_window_bounded_ordered_and_notify_subscribers() {
        let state = test_state();
        let at = now_ms();
        let old = at - feed::FEED_WINDOW_MS - 1;
        state
            .with_conn(|conn| {
                // Reverse the insertion order to check that correction order follows
                // the steps' times, not their old feed cursors.
                for (step_ref, session, occurred, committed, read) in [
                    ("newer", "s", at - 1_000, at, 110),
                    ("older", "s", at - 2_000, at, 100),
                    ("expired-commit", "expired", at - 1_000, old, 100),
                    ("expired-step", "expired", old, at, 100),
                ] {
                    let body = json!({
                        "harness": "goose", "source": "runner", "session": session,
                        "step_ref": step_ref, "run_id": "r", "occurred_at_ms": occurred,
                        "input": 10, "cache_read": read, "prompt": read + 10,
                        "verdict": "bust", "retention": 0.5, "prompt_dropped": true
                    });
                    conn.execute(
                    "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                     VALUES ('goose',?1,'runner',?2,?3,?4)",
                    rusqlite::params![step_ref, session, committed, body.to_string()],
                 ).map_err(|error| error.to_string())?;
                }
                // The seeded rows stand in for history published before either subscription.
                state
                    .step_feed()
                    .notify(feed::through(conn).map_err(|error| error.to_string())?, &[]);
                Ok(())
            })
            .unwrap();
        let (stop, stopping) = watch::channel(false);
        let (own_tx, mut own) = mpsc::unbounded_channel();
        let (other_tx, mut other) = mpsc::unbounded_channel();
        let mut serving = Vec::new();
        for (session, sender) in [("s", own_tx), ("expired", other_tx)] {
            let state = state.clone();
            let stopping = stopping.clone();
            serving.push(tokio::spawn(async move {
                subscribe(
                    &state,
                    json!({"harness": "goose", "session": session}),
                    &ByteSink(sender),
                    stopping,
                )
                .await
            }));
        }
        tokio::time::timeout(HANG_GUARD, async {
            while state.step_feed().open_subscriptions() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("subscriptions never registered");
        state
            .with_conn(|conn| {
                state
                    .step_feed()
                    .rejudge_runner_steps(conn, at)
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        let notice = tokio::time::timeout(HANG_GUARD, own.recv())
            .await
            .expect("the correction was not announced")
            .unwrap();
        assert_eq!(notice, br#"{"through":"c7"}"#);
        assert!(other.try_recv().is_err());
        let page = read_page(&state, json!({"after":"c4"}));
        assert_eq!(page["rows"].as_array().unwrap().len(), 2);
        assert_eq!(page["rows"][0]["step_ref"], "older");
        assert_eq!(page["rows"][0]["verdict"], "cold_start");
        assert_eq!(page["rows"][1]["step_ref"], "newer");
        assert_eq!(page["rows"][1]["verdict"], "stable");
        assert_eq!(page["rows"][1]["retention"], json!(1.0));
        assert_eq!(
            feed_rows(&state),
            7,
            "two diagnostic corrections and a successor cause correction stay within the window"
        );
        stop.send(true).unwrap();
        for task in serving {
            tokio::time::timeout(HANG_GUARD, task)
                .await
                .unwrap()
                .unwrap();
        }
    }

    /// Served rows report `output` with reasoning inside it, on the feed and
    /// on `usage.cache.steps` alike, while the ledger keeps them disjoint. A
    /// step that stored only reasoning reports no output.
    #[test]
    fn served_output_includes_reasoning_on_both_reads() {
        let state = test_state();
        let at = now_ms();
        let with = TestStep {
            output: Some(30),
            reasoning: Some(12),
            ..step("s", "with", at, 100)
        };
        let alone = TestStep {
            output: None,
            reasoning: Some(5),
            ..step("s", "alone", at + 1, 100)
        };
        record_steps_for_test(&state, "pi", &[with, alone], false).unwrap();
        let stored: i64 = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT quantity_units FROM measurement WHERE role='output'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            stored, 30,
            "the ledger keeps output disjoint from reasoning"
        );
        let feed_page = read_page(&state, json!({}));
        let history = crate::ops::dispatch(
            &state,
            crate::ops::OP_CACHE_STEPS,
            json!({"harness": "pi", "session": "s"}),
        )
        .unwrap();
        for (read, rows) in [("feed", &feed_page["rows"]), ("history", &history["steps"])] {
            let rows = rows.as_array().unwrap();
            assert_eq!(
                rows[0]["output"],
                json!(42),
                "{read} served disjoint output"
            );
            assert_eq!(rows[0]["reasoning"], json!(12), "{read}");
            assert!(rows[1].get("output").is_none(), "{read}: {}", rows[1]);
            assert_eq!(rows[1]["reasoning"], json!(5), "{read}");
        }
    }

    #[test]
    fn late_step_detail_is_published_after_an_append_failure_and_restart() {
        use astrocyte_core::{ingest, store};

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("ledger.db");
        let mut conn = Connection::open(&path).unwrap();
        store::initialize_connection(&conn).unwrap();
        for migration in store::MIGRATIONS {
            conn.execute_batch(migration.statements).unwrap();
        }

        let hub = FeedHub::default();
        let now = now_ms();
        let mut event: ingest::EventRecordRequest = serde_json::from_value(json!({
            "producer":"pi","producer_ref":"one","session":"s",
            "charge_basis":"unknown","occurred_at_ms":now,"measurements":[]
        }))
        .unwrap();
        let record = |conn: &mut Connection, event: &ingest::EventRecordRequest| {
            let tx = conn.transaction().unwrap();
            let outcome =
                ingest::record_event_in_tx(&tx, event, now, ingest::DeliveryPath::Read).unwrap();
            tx.commit().unwrap();
            outcome.disposition
        };
        let bring_up_to_date = |hub: &FeedHub, conn: &Connection| {
            let tx = conn.unchecked_transaction()?;
            let written = hub.append(&tx, true)?;
            tx.commit()?;
            hub.publish(conn, written)
        };
        record(&mut conn, &event);
        bring_up_to_date(&hub, &conn).unwrap();
        let first = feed::through(&conn).unwrap();
        assert!(first > 0);

        event.step_detail.finish = Some("tool-calls".into());
        event.step_detail.context_limit = Some(32_000);
        assert_eq!(
            record(&mut conn, &event),
            ingest::RecordDisposition::ExactRedelivery
        );
        conn.execute_batch(
            "CREATE TEMP TRIGGER fail_feed BEFORE INSERT ON main.step_feed
             BEGIN SELECT RAISE(ABORT, 'injected feed failure'); END;",
        )
        .unwrap();
        assert!(bring_up_to_date(&hub, &conn).is_err());
        assert_eq!(feed::through(&conn).unwrap(), first);
        drop(conn);

        let conn = Connection::open(path).unwrap();
        store::initialize_connection(&conn).unwrap();
        let hub = FeedHub::default();
        bring_up_to_date(&hub, &conn).unwrap();
        let row: String = conn
            .query_row(
                "SELECT row_json FROM step_feed WHERE feed_cursor>?1",
                [first],
                |row| row.get(0),
            )
            .unwrap();
        let row: Value = serde_json::from_str(&row).unwrap();
        assert_eq!(row["finish"], "tool-calls");
        assert_eq!(row["context_limit"], 32_000);
        let published = feed::through(&conn).unwrap();
        bring_up_to_date(&hub, &conn).unwrap();
        assert_eq!(feed::through(&conn).unwrap(), published);
    }

    /// A subscriber whose sends are held up while more commits arrive than
    /// its queue holds ends `lagged`, naming the last cursor it was told.
    #[tokio::test]
    async fn a_lagged_subscriber_releases_its_slot_while_the_sink_is_blocked() {
        let state = test_state();
        let (sent_tx, mut sent) = mpsc::unbounded_channel();
        let (entered_tx, mut entered) = mpsc::unbounded_channel();
        let sink = TestSink {
            sent: sent_tx,
            entered: entered_tx,
            permits: Arc::new(Semaphore::new(1)),
        };
        let (_stop, stopping) = watch::channel(false);
        let subscribing = state.clone();
        let serving =
            tokio::spawn(async move { subscribe(&subscribing, json!({}), &sink, stopping).await });
        tokio::time::timeout(HANG_GUARD, async {
            while state.step_feed().open_subscriptions() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the subscription never opened");
        record_steps_for_test(&state, "pi", &[TestStep::now("s", "s:0")], false).unwrap();
        tokio::time::timeout(HANG_GUARD, entered.recv())
            .await
            .expect("the subscriber never tried to send")
            .unwrap();
        let first = state.step_feed().through().unwrap();
        let told = tokio::time::timeout(HANG_GUARD, sent.recv())
            .await
            .expect("the first notice was never sent")
            .unwrap();
        assert_eq!(told, json!({"through": feed::encode_cursor(first)}));
        record_steps_for_test(&state, "pi", &[TestStep::now("s", "s:1")], false).unwrap();
        // The second send has no permit; only the first was delivered.
        tokio::time::timeout(HANG_GUARD, entered.recv())
            .await
            .expect("the subscriber never tried to send again")
            .unwrap();
        for index in 2..=SUBSCRIBER_QUEUE + 2 {
            let step_ref = format!("s:{index}");
            record_steps_for_test(&state, "pi", &[TestStep::now("s", &step_ref)], false).unwrap();
        }
        let ended = tokio::time::timeout(HANG_GUARD, serving)
            .await
            .expect("the subscription did not end")
            .unwrap();
        let HandlerOutcome::ErrorWithDetail { code, detail, .. } = ended else {
            panic!("a lagging subscriber did not end lagged: {ended:?}");
        };
        assert_eq!(code, "lagged");
        assert_eq!(detail, json!({"through": feed::encode_cursor(first)}));
        assert_eq!(state.step_feed().open_subscriptions(), 0);
        assert!(sent.try_recv().is_err());
    }

    #[test]
    fn only_local_apps_and_callosum_phones_and_desktops_may_read_the_feed() {
        let callosum = Principal::Reserved {
            module_id: "callosum".into(),
        };
        assert!(may_read_feed(Some(&Principal::Direct), "anything"));
        assert!(may_read_feed(Some(&callosum), "fed-phone:abc"));
        assert!(may_read_feed(Some(&callosum), "fed-app:abc"));
        assert!(!may_read_feed(Some(&callosum), "fed-appx:abc"));
        assert!(!may_read_feed(Some(&callosum), "fed-sim:abc"));
        assert!(!may_read_feed(Some(&callosum), "fed-computer:abc"));
        assert!(!may_read_feed(
            Some(&Principal::Unverified),
            "fed-phone:abc"
        ));
        assert!(!may_read_feed(None, "fed-phone:abc"));
    }
}
