//! Durable intake of Model Runner lifecycle and Thalamus turn claim checks.

use std::sync::{Mutex, Once};
use std::time::Duration;

use astrocyte_core::run_event::{budget_ends, set_aside_run_event, Kind, RunEvent, Runner};
use async_nats::jetstream::{self, consumer::PullConsumer, AckKind};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::NatsConnection;
use cortexkit_bus_trait::ContentDigest;
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::json;
use subc_client_rs::{CallError, OutcomeUnknownCause, RouteHandle, SubcConsumer};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};
use tokio::time::{self, Instant};

use crate::peer_exchange::{self, PeerAccess};
use crate::state::{now_ms, SharedState};

mod thalamus;
use thalamus::ThalamusFetcher;

const RUNS_DURABLE: &str = "m_astrocyte_runs";
const IDLE_POLL: Duration = Duration::from_secs(30);
const CURRENT_FOR: Duration = Duration::from_secs(120);
const BROKER_DEADLINE: Duration = Duration::from_secs(3);
const FETCH_DEADLINE: Duration = Duration::from_secs(5);
const LAST_DELIVERY: i64 = 5;

pub(crate) struct Control {
    caught_up: Mutex<Option<(Instant, async_nats::Client)>>,
    intake_notice: Once,
}

impl Default for Control {
    fn default() -> Self {
        Self {
            caught_up: Mutex::new(None),
            intake_notice: Once::new(),
        }
    }
}

impl Control {
    pub(crate) fn is_current_at(&self, now: Instant) -> bool {
        self.caught_up
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|(at, client)| {
                now.saturating_duration_since(*at) <= CURRENT_FOR
                    && client.connection_state() == async_nats::connection::State::Connected
            })
    }

    fn stale(&self) {
        *self.caught_up.lock().unwrap() = None;
    }
}

// Credential rotation and shutdown cancel the follower rather than unwinding its loop.
struct ClearOnDrop<'a>(&'a Control);

impl Drop for ClearOnDrop<'_> {
    fn drop(&mut self) {
        self.0.stale();
    }
}

trait BodyFetcher {
    /// False when the fetch contract is not available, not when one request fails.
    fn available(&self) -> bool;

    /// Fetch by key and return the original canonical JSON bytes.
    async fn fetch(&self, session_ref: &str, event_key: &str) -> Result<Vec<u8>, &'static str>;
}

struct BrocaFetcher(CachedRoute);

impl BrocaFetcher {
    fn new(access: Option<PeerAccess>) -> Self {
        Self(CachedRoute::new(access, "broca"))
    }
}

impl BodyFetcher for BrocaFetcher {
    fn available(&self) -> bool {
        true
    }

    async fn fetch(&self, _session_ref: &str, event_key: &str) -> Result<Vec<u8>, &'static str> {
        let params = json!({"event_key":event_key});
        match self.0.request("run.event.get", params).await {
            Ok(bytes) => decode_reply(&bytes, event_key),
            Err(RouteError::Module(_)) => Err("run_event_unreadable_reply"),
            Err(RouteError::Unavailable(reason)) => Err(reason),
        }
    }
}

struct CachedRoute {
    access: Option<PeerAccess>,
    module: &'static str,
    route: tokio::sync::Mutex<Option<Route>>,
}

enum RouteError {
    Module(ErrorBody),
    Unavailable(&'static str),
}

impl CachedRoute {
    fn new(access: Option<PeerAccess>, module: &'static str) -> Self {
        Self {
            access,
            module,
            route: tokio::sync::Mutex::new(None),
        }
    }

    async fn request(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<Vec<u8>, RouteError> {
        let mut cached = self.route.lock().await;
        // Take ownership so cancellation at the fetch deadline also discards the route.
        let route = match cached.take() {
            Some(route) => route,
            None => {
                let access = self
                    .access
                    .as_ref()
                    .ok_or(RouteError::Unavailable("run_event_fetch_unavailable"))?;
                Route::open(access, self.module)
                    .await
                    .map_err(RouteError::Unavailable)?
            }
        };
        let request = json!({"method":method,"params":params});
        let reply = route
            .consumer
            .request(
                &route.handle,
                request.to_string().into_bytes(),
                peer_exchange::options(FETCH_DEADLINE),
            )
            .await;
        match reply {
            Ok(bytes) => {
                *cached = Some(route);
                Ok(bytes)
            }
            Err(CallError::Module(error)) => {
                *cached = Some(route);
                Err(RouteError::Module(error))
            }
            Err(error) => Err(RouteError::Unavailable(fetch_error(&error))),
        }
    }
}

struct Route {
    consumer: SubcConsumer,
    handle: RouteHandle,
}

impl Route {
    async fn open(access: &PeerAccess, module: &str) -> Result<Self, &'static str> {
        let consumer = access
            .connect(FETCH_DEADLINE)
            .await
            .map_err(|_| "run_event_fetch_unavailable")?;
        // Model Runner allocates a bookkeeping row per bind identity. Keep the
        // pair fixed across reopens, outside the harness used for its real chats.
        // Admission uses the daemon-stamped principal, not this bind identity.
        let handle = consumer
            .open_route(
                RouteTarget::ManagementSurface {
                    module_id: module.into(),
                },
                BindIdentity::new("astrocyte", "runs-reader"),
                peer_exchange::options(FETCH_DEADLINE),
            )
            .await
            .map_err(|error| fetch_error(&error))?;
        Ok(Self { consumer, handle })
    }
}

fn fetch_error(error: &CallError) -> &'static str {
    if error.outcome_cause() == Some(OutcomeUnknownCause::Deadline) {
        "run_event_fetch_timeout"
    } else {
        "run_event_fetch_unavailable"
    }
}

#[derive(Deserialize)]
struct FetchReply {
    result: FetchResult,
}

#[derive(Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum FetchResult {
    Found { event_key: String, jcs: String },
    Absent,
}

fn decode_reply(bytes: &[u8], requested_key: &str) -> Result<Vec<u8>, &'static str> {
    let reply: FetchReply =
        serde_json::from_slice(bytes).map_err(|_| "run_event_unreadable_reply")?;
    match reply.result {
        FetchResult::Found { event_key, jcs } if event_key == requested_key => Ok(jcs.into_bytes()),
        FetchResult::Found { .. } => Err("run_event_key_mismatch"),
        FetchResult::Absent => Err("run_event_absent"),
    }
}

pub(crate) async fn follow(state: &SharedState, bus: &NatsConnection, names: &AccountNames) {
    let access = state.peer_access();
    let broca = BrocaFetcher::new(access.clone());
    let thalamus = ThalamusFetcher::new(access);
    let control = state.run_events();
    let _reset = ClearOnDrop(control);
    if !broca.available() {
        return std::future::pending().await;
    }
    control.intake_notice.call_once(|| {
        tracing::info!(target: "run_events", "run intake enabled for Model Runner lifecycle and Thalamus turn events");
    });
    let Ok(subjects) = Subjects::new(names) else {
        return std::future::pending().await;
    };
    let mut retry = Duration::from_millis(250);
    loop {
        let result = match bind(bus, &names.streams().event).await {
            Ok(consumer) => {
                retry = Duration::from_millis(250);
                run_session(
                    state,
                    &bus.client(),
                    &consumer,
                    &subjects,
                    &broca,
                    &thalamus,
                )
                .await
            }
            Err(reason) => Err(reason),
        };
        control.stale();
        if let Err(reason) = result {
            tracing::debug!(target: "run_events", reason, "run intake will retry");
        }
        time::sleep(retry).await;
        retry = (retry * 2).min(IDLE_POLL);
    }
}

async fn bind(bus: &NatsConnection, stream: &str) -> Result<PullConsumer, &'static str> {
    // Bootstrap owns the durable and its filters. A missing durable is not a request to create it.
    let consumer: PullConsumer = time::timeout(
        BROKER_DEADLINE,
        jetstream::new(bus.client()).get_consumer_from_stream(RUNS_DURABLE, stream),
    )
    .await
    .map_err(|_| "runs durable bind timed out")?
    .map_err(|_| "runs durable unavailable")?;
    if consumer.cached_info().config.ack_policy != jetstream::consumer::AckPolicy::Explicit {
        return Err("runs durable does not use explicit acknowledgement");
    }
    Ok(consumer)
}

struct Subjects {
    started: String,
    ended: String,
    turn_started: String,
    turn_ended: String,
}

enum Subject {
    Broca(Kind),
    Thalamus(Kind),
}

impl Subjects {
    fn new(names: &AccountNames) -> Result<Self, cortexkit_bus_naming::NamingError> {
        Ok(Self {
            started: names.event_subject("broca", "run.started", 1)?,
            ended: names.event_subject("broca", "run.ended", 1)?,
            turn_started: names.event_subject(
                thalamus::MODULE,
                thalamus::event_name(Kind::Started),
                1,
            )?,
            turn_ended: names.event_subject(
                thalamus::MODULE,
                thalamus::event_name(Kind::Ended),
                1,
            )?,
        })
    }

    fn kind(&self, subject: &str) -> Option<Subject> {
        if subject == self.started {
            Some(Subject::Broca(Kind::Started))
        } else if subject == self.ended {
            Some(Subject::Broca(Kind::Ended))
        } else if subject == self.turn_started {
            Some(Subject::Thalamus(Kind::Started))
        } else if subject == self.turn_ended {
            Some(Subject::Thalamus(Kind::Ended))
        } else {
            None
        }
    }
}

async fn run_session(
    state: &SharedState,
    client: &async_nats::Client,
    consumer: &PullConsumer,
    subjects: &Subjects,
    broca: &impl BodyFetcher,
    thalamus: &ThalamusFetcher,
) -> Result<(), &'static str> {
    loop {
        let start = Instant::now();
        let next = pull_once(state, client, consumer, subjects, broca, thalamus).await?;
        time::sleep_until(start + next).await;
    }
}

async fn pull_once(
    state: &SharedState,
    client: &async_nats::Client,
    consumer: &PullConsumer,
    subjects: &Subjects,
    broca: &impl BodyFetcher,
    thalamus: &ThalamusFetcher,
) -> Result<Duration, &'static str> {
    let message = time::timeout(BROKER_DEADLINE, async {
        // Pull a single message so that its claim-check fetch never keeps a
        // queue of already-delivered messages waiting on the broker ack clock.
        let mut batch = consumer
            .fetch()
            .max_messages(1)
            .expires(Duration::from_secs(1))
            .messages()
            .await
            .map_err(|_| "runs pull failed")?;
        batch
            .next()
            .await
            .transpose()
            .map_err(|_| "runs pull failed")
    })
    .await
    .map_err(|_| "runs pull timed out")??;

    let control = state.run_events();
    if let Some(message) = message {
        control.stale();
        if let Some(subject) = subjects.kind(message.subject.as_str()) {
            process(state, &message, subject, broca, thalamus).await?;
        } else {
            // Only the four recognized runner lifecycle subjects belong in run_event.
            acknowledge(&message).await?;
        }
        return Ok(Duration::ZERO);
    }

    // A no-wait pull can be empty during delayed redelivery. The broker owns
    // the pending acks, including ones from an earlier connection or process.
    let info = time::timeout(BROKER_DEADLINE, consumer.get_info())
        .await
        .map_err(|_| "runs durable info timed out")?
        .map_err(|_| "runs durable info unavailable")?;
    if info.num_pending == 0 && info.num_ack_pending == 0 {
        *control.caught_up.lock().unwrap() = Some((Instant::now(), client.clone()));
        Ok(IDLE_POLL)
    } else {
        control.stale();
        Ok(Duration::from_secs(1))
    }
}

async fn acknowledge(message: &jetstream::Message) -> Result<(), &'static str> {
    message
        .double_ack()
        .await
        .map_err(|_| "runs acknowledgement failed")
}

async fn process(
    state: &SharedState,
    message: &jetstream::Message,
    subject: Subject,
    broca: &impl BodyFetcher,
    thalamus: &ThalamusFetcher,
) -> Result<(), &'static str> {
    let delivery = message
        .info()
        .map_err(|_| "invalid runs delivery metadata")?;
    let locator = format!("{}:{}", delivery.stream, delivery.stream_sequence);
    let result = time::timeout(FETCH_DEADLINE, async {
        match subject {
            Subject::Broca(kind) => fetch_broca(message, kind, broca).await,
            Subject::Thalamus(kind) => thalamus.fetch(message, kind).await.map(Fetched::Thalamus),
        }
    })
    .await
    .unwrap_or(Err("run_event_fetch_timeout"));

    match result {
        Ok(fetched) => {
            write_event(
                state,
                &fetched.event(),
                &locator,
                fetched.budget_run_header(),
            )?;
        }
        Err(reason) if delivery.delivered >= LAST_DELIVERY => {
            write(state, |tx| {
                set_aside_run_event(tx, &locator, reason, now_ms())
            })?;
        }
        Err(_) => {
            let exponent = u32::try_from(delivery.delivered.clamp(1, LAST_DELIVERY - 1) - 1)
                .expect("bounded delivery count");
            let delay = Duration::from_secs(1 << exponent);
            return message
                .ack_with(AckKind::Nak(Some(delay)))
                .await
                .map_err(|_| "runs retry acknowledgement failed");
        }
    }
    acknowledge(message).await
}

enum Fetched<'a> {
    Broca {
        claim: Claim<'a>,
        body: Body,
        bytes: Vec<u8>,
        kind: Kind,
    },
    Thalamus(thalamus::Turn<'a>),
}

impl Fetched<'_> {
    fn budget_run_header(&self) -> Option<&str> {
        match self {
            Self::Broca { .. } => None,
            Self::Thalamus(turn) => turn.budget_run_header(),
        }
    }

    fn event(&self) -> RunEvent<'_> {
        match self {
            Self::Broca {
                claim,
                body,
                bytes,
                kind,
            } => RunEvent {
                event_key: claim.key,
                runner: Runner::Broca {
                    run_id: claim.run_id,
                    session: claim.session,
                },
                kind: *kind,
                session_ref: claim.session_ref,
                epoch: Some(claim.epoch),
                seq: Some(claim.seq),
                at_ms: body.at_ms,
                terminal: body.terminal.as_deref(),
                error_class: body.error_class.as_deref(),
                body: bytes,
            },
            Self::Thalamus(turn) => turn.event(),
        }
    }
}

async fn fetch_broca<'a>(
    message: &'a jetstream::Message,
    kind: Kind,
    broca: &impl BodyFetcher,
) -> Result<Fetched<'a>, &'static str> {
    let claim = Claim::decode(message, kind)?;
    let bytes = broca.fetch(claim.session_ref, claim.key).await?;
    if ContentDigest::of_bytes(&bytes) != claim.digest {
        return Err("run_event_digest_mismatch");
    }
    let body = claim.decode_body(&bytes)?;
    Ok(Fetched::Broca {
        claim,
        body,
        bytes,
        kind,
    })
}

pub(crate) fn write_event(
    state: &SharedState,
    event: &RunEvent<'_>,
    locator: &str,
    budget_run_header: Option<&str>,
) -> Result<(), &'static str> {
    let (_, ended) = write(state, |tx| {
        budget_ends::record_with_budget_ends(tx, event, locator, now_ms(), budget_run_header)
    })?;
    state.retire_ended_runs(ended);
    Ok(())
}

fn write<T>(
    state: &SharedState,
    store: impl FnOnce(&rusqlite::Transaction<'_>) -> rusqlite::Result<T>,
) -> Result<T, &'static str> {
    state
        .ordered_tail_write(|tx| {
            let before = tx.total_changes();
            let value = store(tx).map_err(|err| err.to_string())?;
            Ok((value, tx.total_changes() != before))
        })
        .map_err(|_| "runs store transaction failed")
}

struct Claim<'a> {
    key: &'a str,
    digest: ContentDigest,
    session_ref: &'a str,
    session: Option<&'a str>,
    run_id: &'a str,
    epoch: &'a str,
    seq: u64,
}

fn header<'a>(headers: &'a async_nats::HeaderMap, name: &'static str) -> Option<&'a str> {
    headers
        .get_last(name)
        .map(|value| value.as_str())
        .filter(|value| !value.is_empty())
}

impl<'a> Claim<'a> {
    fn decode(message: &'a jetstream::Message, kind: Kind) -> Result<Self, &'static str> {
        const INVALID: &str = "run_event_invalid_claim";
        let headers = message.headers.as_ref().ok_or(INVALID)?;
        let get = |name| header(headers, name);
        let expected = match kind {
            Kind::Started => "run.started",
            Kind::Ended => "run.ended",
        };
        if get("kind") != Some(expected) {
            return Err(INVALID);
        }
        // SQLite's seq column holds a signed integer even though the wire uses u64.
        let seq = get("seq")
            .ok_or(INVALID)?
            .parse::<u64>()
            .map_err(|_| INVALID)?;
        i64::try_from(seq).map_err(|_| INVALID)?;
        Ok(Self {
            key: get("Nats-Msg-Id").ok_or(INVALID)?,
            digest: get("Ck-Content-Digest")
                .ok_or(INVALID)?
                .parse()
                .map_err(|_| INVALID)?,
            session_ref: get("session_ref").ok_or(INVALID)?,
            session: get("session"),
            run_id: get("run_id").ok_or(INVALID)?,
            epoch: get("epoch").ok_or(INVALID)?,
            seq,
        })
    }

    fn decode_body(&self, bytes: &[u8]) -> Result<Body, &'static str> {
        let body: Body = serde_json::from_slice(bytes).map_err(|_| "run_event_invalid_body")?;
        if body.v != 1
            || body.run_id != self.run_id
            || body.session_ref != self.session_ref
            || body.seq != self.seq
        {
            return Err("run_event_body_identity_mismatch");
        }
        Ok(body)
    }
}

#[derive(Deserialize)]
struct Body {
    v: u32,
    at_ms: i64,
    run_id: String,
    session_ref: String,
    seq: u64,
    terminal: Option<String>,
    error_class: Option<String>,
}

#[cfg(test)]
mod tests;
