//! Durable intake of Model Runner lifecycle claim checks.

use std::sync::{Mutex, Once};
use std::time::Duration;

use astrocyte_core::run_event::{record_run_event, set_aside_run_event, Kind, RunEvent, Runner};
use async_nats::jetstream::{self, consumer::PullConsumer, AckKind};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::NatsConnection;
use cortexkit_bus_trait::ContentDigest;
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::json;
use subc_client_rs::{CallError, OutcomeUnknownCause, RouteHandle, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::time::{self, Instant};

use crate::peer_exchange::{self, PeerAccess};
use crate::state::{now_ms, SharedState};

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

struct BrocaFetcher {
    access: Option<PeerAccess>,
    route: tokio::sync::Mutex<Option<Route>>,
}

impl BrocaFetcher {
    fn new(access: Option<PeerAccess>) -> Self {
        Self {
            access,
            route: tokio::sync::Mutex::new(None),
        }
    }
}

impl BodyFetcher for BrocaFetcher {
    fn available(&self) -> bool {
        true
    }

    async fn fetch(&self, _session_ref: &str, event_key: &str) -> Result<Vec<u8>, &'static str> {
        let mut cached = self.route.lock().await;
        // Take ownership so cancellation at the fetch deadline also discards the route.
        let route = match cached.take() {
            Some(route) => route,
            None => Route::open(self.access.as_ref().ok_or("run_event_fetch_unavailable")?).await?,
        };
        let request = json!({"method":"run.event.get","params":{"event_key":event_key}});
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
                decode_reply(&bytes, event_key)
            }
            Err(CallError::Module(_)) => {
                *cached = Some(route);
                Err("run_event_unreadable_reply")
            }
            Err(error) => Err(fetch_error(&error)),
        }
    }
}

struct Route {
    consumer: SubcConsumer,
    handle: RouteHandle,
}

impl Route {
    async fn open(access: &PeerAccess) -> Result<Self, &'static str> {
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
                    module_id: "broca".into(),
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
    follow_with(state, bus, names, &BrocaFetcher::new(state.peer_access())).await;
}

async fn follow_with(
    state: &SharedState,
    bus: &NatsConnection,
    names: &AccountNames,
    broca: &impl BodyFetcher,
) {
    let control = state.run_events();
    let _reset = ClearOnDrop(control);
    if !broca.available() {
        return std::future::pending().await;
    }
    // Model Runner lifecycle events are fetched here; Thalamus turns are not ingested.
    control.intake_notice.call_once(|| {
        tracing::info!(target: "run_events", "run intake enabled for Model Runner lifecycle events");
    });
    let Ok(subjects) = Subjects::new(names) else {
        return std::future::pending().await;
    };
    let mut retry = Duration::from_millis(250);
    loop {
        let result = match bind(bus, &names.streams().event).await {
            Ok(consumer) => {
                retry = Duration::from_millis(250);
                run_session(state, &bus.client(), &consumer, &subjects, broca).await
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
}

impl Subjects {
    fn new(names: &AccountNames) -> Result<Self, cortexkit_bus_naming::NamingError> {
        Ok(Self {
            started: names.event_subject("broca", "run.started", 1)?,
            ended: names.event_subject("broca", "run.ended", 1)?,
        })
    }

    fn kind(&self, subject: &str) -> Option<Kind> {
        if subject == self.started {
            Some(Kind::Started)
        } else if subject == self.ended {
            Some(Kind::Ended)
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
) -> Result<(), &'static str> {
    loop {
        let start = Instant::now();
        let next = pull_once(state, client, consumer, subjects, broca).await?;
        time::sleep_until(start + next).await;
    }
}

async fn pull_once(
    state: &SharedState,
    client: &async_nats::Client,
    consumer: &PullConsumer,
    subjects: &Subjects,
    broca: &impl BodyFetcher,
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
        if let Some(kind) = subjects.kind(message.subject.as_str()) {
            process(state, &message, kind, broca).await?;
        } else {
            // The same durable also carries Thalamus turn events. Only Broca's
            // wire format is handled here; leave no local record of a turn.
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
    kind: Kind,
    broca: &impl BodyFetcher,
) -> Result<(), &'static str> {
    let delivery = message
        .info()
        .map_err(|_| "invalid runs delivery metadata")?;
    let locator = format!("{}:{}", delivery.stream, delivery.stream_sequence);
    let result = async {
        let claim = Claim::decode(message, kind)?;
        let bytes = time::timeout(FETCH_DEADLINE, broca.fetch(claim.session_ref, claim.key))
            .await
            .map_err(|_| "run_event_fetch_timeout")??;
        if ContentDigest::of_bytes(&bytes) != claim.digest {
            return Err("run_event_digest_mismatch");
        }
        let body = claim.decode_body(&bytes)?;
        Ok((claim, body, bytes))
    }
    .await;

    match result {
        Ok((claim, body, bytes)) => {
            let event = RunEvent {
                event_key: claim.key,
                runner: Runner::Broca {
                    run_id: claim.run_id,
                    session: claim.session,
                },
                kind,
                session_ref: claim.session_ref,
                epoch: Some(claim.epoch),
                seq: Some(claim.seq),
                at_ms: body.at_ms,
                terminal: body.terminal.as_deref(),
                error_class: body.error_class.as_deref(),
                body: &bytes,
            };
            write(state, |tx| {
                record_run_event(tx, &event, &locator, now_ms()).map(|_| ())
            })?;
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

fn write(
    state: &SharedState,
    store: impl FnOnce(&rusqlite::Transaction<'_>) -> rusqlite::Result<()>,
) -> Result<(), &'static str> {
    state
        .ordered_tail_write(|tx| {
            let before = tx.total_changes();
            store(tx).map_err(|err| err.to_string())?;
            Ok(((), tx.total_changes() != before))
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

impl<'a> Claim<'a> {
    fn decode(message: &'a jetstream::Message, kind: Kind) -> Result<Self, &'static str> {
        const INVALID: &str = "run_event_invalid_claim";
        let headers = message.headers.as_ref().ok_or(INVALID)?;
        let get = |name: &'static str| {
            headers
                .get_last(name)
                .map(|value| value.as_str())
                .filter(|value| !value.is_empty())
        };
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
