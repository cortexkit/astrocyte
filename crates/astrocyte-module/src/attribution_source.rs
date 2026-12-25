//! Read attribution on publisher wakes and scheduled refreshes.
use crate::peer_exchange::open_route;
use crate::state::SharedState;
use astrocyte_core::attribution::{self, Page, Publisher};
use rusqlite::{params, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::future::Future;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};
use std::time::Duration;
use subc_client_rs::{
    CallError, CallOptions, NotSentCause, RetryBackoff, RouteHandle, SubcConsumer,
};
use subc_protocol::{error_codes, RouteTarget};
use tokio::time::Instant;

const LIMIT: usize = 128;
const PAGES_PER_TURN: usize = 8;
const BUDGET: Duration = Duration::from_secs(10);
const JOB_FACT_POLL: Duration = Duration::from_secs(30);
const JOB_FACT_FRESHNESS: Duration = Duration::from_secs(120);

#[derive(Default)]
pub(crate) struct JobFactCurrency(Mutex<Option<Instant>>);

impl JobFactCurrency {
    fn caught_up(&self, now: Instant) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(now);
    }

    #[cfg(test)]
    pub(crate) fn caught_up_for_test(&self) {
        self.caught_up(Instant::now());
    }

    pub(crate) fn is_current_at(&self, now: Instant) -> bool {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some_and(|last| now.saturating_duration_since(last) < JOB_FACT_FRESHNESS)
    }
}
fn options() -> CallOptions {
    CallOptions {
        timeout: BUDGET,
        // The SDK applies this deadline to the first attempt as well. Give a
        // healthy publisher time to answer, but keep even the minimum jittered
        // delay (half the base) past the deadline: only the drain retries.
        route_retry_deadline: Duration::from_secs(2),
        route_retry: RetryBackoff {
            base: Duration::from_secs(5),
            cap: Duration::from_secs(5),
            ..Default::default()
        },
        ..Default::default()
    }
}
trait ReadTransport {
    async fn read(&mut self, params: Value) -> Result<Vec<u8>, ()>;
}
struct Route {
    consumer: SubcConsumer,
    handle: RouteHandle,
    publisher: Publisher,
}

#[derive(Debug, PartialEq, Eq)]
enum OpenError {
    Absent,
    Other,
}

impl From<CallError> for OpenError {
    fn from(error: CallError) -> Self {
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
        // A route refusal can echo launch credentials. Classify by code without
        // inspecting or logging the message or details.
        match code {
            Some(
                error_codes::TARGET_UNAVAILABLE
                | error_codes::UNKNOWN_MODULE
                | error_codes::MODULE_REMOVED
                | error_codes::MODULE_WARMING,
            ) => Self::Absent,
            _ => Self::Other,
        }
    }
}

async fn open_publisher<T, F: Future<Output = Result<T, CallError>>>(
    publisher: Publisher,
    open: impl FnOnce(&'static str) -> F,
) -> Result<T, OpenError> {
    open(publisher.module()).await.map_err(OpenError::from)
}

impl Route {
    async fn open(state: &SharedState, publisher: Publisher) -> Result<Self, OpenError> {
        let access = state.peer_access().ok_or(OpenError::Other)?;
        let consumer = access.connect(BUDGET).await.map_err(|_| OpenError::Other)?;
        let session = publisher.source();
        let handle = open_publisher(publisher, |module| {
            open_route(
                &consumer,
                RouteTarget::ManagementSurface {
                    module_id: module.into(),
                },
                &session,
                options(),
            )
        })
        .await?;
        Ok(Self {
            consumer,
            handle,
            publisher,
        })
    }
}
impl ReadTransport for Route {
    async fn read(&mut self, params: Value) -> Result<Vec<u8>, ()> {
        let request =
            serde_json::to_vec(&json!({"method":self.publisher.read_name(),"params":params}))
                .map_err(|_| ())?;
        self.consumer
            .request(&self.handle, request, options())
            .await
            .map(|reply| reply.to_vec())
            .map_err(|_| ())
    }
}

fn malformed_page(
    state: &SharedState,
    publisher: Publisher,
    bytes: &[u8],
    reason: &str,
    now: i64,
) -> Result<(), String> {
    let digest = Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let locator = format!("{}/page/{digest}", publisher.read_name());
    let new = state.with_conn(|conn| {
        conn.query_row(
            "SELECT 1 FROM set_aside_record WHERE source_key=?1 AND locator=?2",
            params![publisher.source(), locator],
            |_| Ok(()),
        )
        .optional()
        .map(|known| known.is_none())
        .map_err(|e| e.to_string())
    })?;
    if new {
        state.ordered_write(|tx| {
        let changed=tx.execute("INSERT OR IGNORE INTO set_aside_record(source_key,locator,reason,first_seen_ms,last_seen_ms) VALUES(?1,?2,?3,?4,?4)",params![publisher.source(),locator,reason,now]).map_err(|e|e.to_string())?!=0;
        Ok(((),changed))
    })?;
    }
    Ok(())
}

/// Whether the publisher's newest fact has a lower number than the last one read
/// from it. Some publishers number their facts, as text or as a number; positions
/// in any other form can't be compared.
fn is_behind(through: &Value, read: &Value) -> bool {
    let number = |value: &Value| value.as_u64().or_else(|| value.as_str()?.parse().ok());
    number(through)
        .zip(number(read))
        .is_some_and(|(through, read)| through < read)
}

async fn drain_pages<T: ReadTransport>(
    state: &SharedState,
    publisher: Publisher,
    now: i64,
    stop: &AtomicBool,
    route: &mut T,
) -> Result<bool, String> {
    let job_facts = publisher == Publisher::Prefrontal;
    let (stored, mut replay) = state.with_conn(|conn| {
        let replay = job_facts
            && !conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM job_fact_replay WHERE id=1)",
                    [],
                    |r| r.get::<_, bool>(0),
                )
                .map_err(|error| error.to_string())?;
        if replay {
            return Ok((None, true));
        }
        let stored = conn
            .query_row(
                "SELECT cursor FROM attribution_cursor WHERE publisher=?1",
                [publisher.key()],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()
            .map(Option::flatten)
            .map_err(|e| e.to_string())?;
        Ok((stored, false))
    })?;
    let mut cursor = if replay {
        Some(json!("0"))
    } else {
        stored
            .map(|cursor| serde_json::from_str::<Value>(&cursor).map_err(|e| e.to_string()))
            .transpose()?
    };
    let mut seen = Vec::new();
    if let Some(cursor) = &cursor {
        seen.push(cursor.clone());
    }
    for request in 0..PAGES_PER_TURN {
        if stop.load(Ordering::Relaxed) {
            return Ok(false);
        }
        let mut params = json!({"limit":LIMIT});
        if job_facts {
            params["job_facts"] = json!(true);
        }
        if let Some(cursor) = &cursor {
            params["after"] = cursor.clone();
        }
        // SDK failures and served refusals say nothing about ledger health.
        // They are retried on the next scheduled refresh without a durable write.
        let Ok(bytes) = route.read(params).await else {
            return Ok(false);
        };
        if stop.load(Ordering::Relaxed) {
            return Ok(false);
        }
        let reply = serde_json::from_slice::<Value>(&bytes);
        if reply
            .as_ref()
            .ok()
            .and_then(|reply| reply.get("error"))
            .is_some_and(|error| !error.is_null())
        {
            return Ok(false);
        }
        let parsed = reply
            .ok()
            .and_then(|reply| reply.get("result").cloned())
            .and_then(|result| serde_json::from_value::<Page>(result).ok());
        let Some(mut page) = parsed.filter(|page| page.facts.len() <= LIMIT) else {
            malformed_page(state, publisher, &bytes, "malformed_page", now)?;
            return Ok(false);
        };
        // An older copy of the publisher's store was put back from a backup. It has
        // nothing after our position and will number its next facts below it, so they
        // would never be read. A fact keeps its ID, so reading all of them again
        // records none twice.
        if request == 0
            && cursor
                .as_ref()
                .is_some_and(|read| is_behind(&page.through, read))
        {
            tracing::info!(
                publisher = publisher.source(),
                "owner facts start over after a restore; reading them again"
            );
            cursor = None;
            seen.clear();
            continue;
        }
        // A caught-up publisher may answer with no facts and echo the cursor
        // it was sent. That ends the feed; it isn't a loop.
        let echoed = page.facts.is_empty() && page.next.is_some() && page.next == cursor;
        if echoed && !replay {
            return Ok(true);
        }
        if !echoed && page.next.as_ref().is_some_and(|next| seen.contains(next)) {
            malformed_page(state, publisher, &bytes, "cursor_not_advanced", now)?;
            return Ok(false);
        }
        let caught_up = echoed || page.next.is_none();
        // Even an empty first reply must replace the old cursor. Commit the
        // rewind with the first page so a crash cannot skip part of the replay.
        if replay && page.next.is_none() {
            page.next.clone_from(&cursor);
        }
        let needs_commit = replay
            || state.with_conn(|conn| attribution::page_needs_commit(conn, publisher, &page))?;
        if needs_commit {
            if stop.load(Ordering::Relaxed) {
                return Ok(false);
            }
            state.ordered_write(|tx| {
                let mut changed =
                    attribution::commit_page(tx, publisher, cursor.as_ref(), &page, now)?;
                if replay {
                    changed |= tx
                        .execute("INSERT INTO job_fact_replay(id) VALUES(1)", [])
                        .map_err(|error| error.to_string())?
                        != 0;
                }
                if stop.load(Ordering::Relaxed) {
                    return Err("attribution drain stopped".into());
                }
                Ok(((), changed))
            })?;
            replay = false;
        }
        if caught_up {
            return Ok(true);
        }
        seen.extend(page.next.iter().cloned());
        cursor = page.next;
    }
    // Other publishers get a turn before we resume. Leave the notice pending
    // and keep the publisher due on the next full tick until its suffix is read.
    Ok(false)
}

enum DrainError {
    Absent,
    Page(String),
}

async fn read_publisher(
    state: &SharedState,
    stop: &AtomicBool,
    publisher: Publisher,
) -> Result<bool, DrainError> {
    // Absence and routing refusals are normal while publishers roll out. Do
    // not create source_runtime rows or change an existing health result.
    let mut route = match Route::open(state, publisher).await {
        Ok(route) => route,
        Err(OpenError::Absent) => return Err(DrainError::Absent),
        Err(OpenError::Other) => return Ok(false),
    };
    drain_pages(state, publisher, crate::state::now_ms(), stop, &mut route)
        .await
        .map_err(DrainError::Page)
}

pub(crate) async fn follow_job_facts(state: &SharedState, stop: &AtomicBool) {
    while !state.quota_bus().hello_acked() {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    poll_job_facts(state, stop, || {
        read_publisher(state, stop, Publisher::Prefrontal)
    })
    .await;
}

async fn poll_job_facts<F: Future<Output = Result<bool, DrainError>>>(
    state: &SharedState,
    stop: &AtomicBool,
    mut read: impl FnMut() -> F,
) {
    let publisher = Publisher::Prefrontal;
    let source = crate::event_wakes::Source::Attribution(publisher.key());
    let wakes = state.event_wakes();
    let mut next_due = Instant::now();
    while !stop.load(Ordering::Relaxed) {
        tokio::select! {
            () = tokio::time::sleep_until(next_due) => {},
            () = wakes.prefrontal_wake() => {},
        }
        let started = Instant::now();
        let now = crate::state::now_ms();
        let Some(ticket) = wakes.begin_periodic(source, started >= next_due, now) else {
            continue;
        };
        next_due = started + JOB_FACT_POLL;
        if stop.load(Ordering::Relaxed) {
            ticket.finish(false);
            return;
        }
        let result = read().await;
        if matches!(result, Ok(true)) && !stop.load(Ordering::Relaxed) {
            state.job_fact_currency().caught_up(Instant::now());
        }
        finish_read(stop, publisher, ticket, now, result);
    }
}

pub(super) fn drain_all(state: &SharedState, stop: &AtomicBool, full_tick: bool) {
    if !state.quota_bus().hello_acked() {
        return;
    }
    let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    else {
        return;
    };
    drain_selected(state, stop, full_tick, crate::state::now_ms, |publisher| {
        runtime.block_on(read_publisher(state, stop, publisher))
    });
}

fn drain_selected(
    state: &SharedState,
    stop: &AtomicBool,
    full_tick: bool,
    mut now_ms: impl FnMut() -> i64,
    mut read: impl FnMut(Publisher) -> Result<bool, DrainError>,
) {
    for publisher in Publisher::ALL
        .into_iter()
        .filter(|publisher| *publisher != Publisher::Prefrontal)
    {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let now = now_ms();
        let Some(ticket) = state.event_wakes().begin(
            crate::event_wakes::Source::Attribution(publisher.key()),
            full_tick,
            now,
        ) else {
            continue;
        };
        finish_read(stop, publisher, ticket, now, read(publisher));
    }
}

fn finish_read(
    stop: &AtomicBool,
    publisher: Publisher,
    ticket: crate::event_wakes::Ticket<'_>,
    now: i64,
    result: Result<bool, DrainError>,
) {
    match result {
        Err(DrainError::Absent) => ticket.finish_absent(now),
        Ok(committed) => ticket.finish(committed),
        Err(DrainError::Page(error)) => {
            ticket.finish(false);
            if !stop.load(Ordering::Relaxed) {
                tracing::warn!(publisher = publisher.key(), %error, "attribution page was not committed");
            }
        }
    }
}

pub(super) fn append_roots(
    state: &SharedState,
    entries: &[attribution::SessionAliases],
    stop: &AtomicBool,
) -> Result<(), crate::refresher::SourceDrainError> {
    use crate::refresher::SourceDrainError;
    if stop.load(Ordering::Relaxed) {
        return Err(SourceDrainError::Stopped);
    }
    if !state.with_conn(|conn| attribution::aliases_need_commit(conn, entries))? {
        return Ok(());
    }
    state
        .ordered_write(|tx| {
            let changed = attribution::append_alias_batch(tx, entries)?;
            if stop.load(Ordering::Relaxed) {
                return Err("session alias drain stopped".into());
            }
            Ok(((), changed))
        })
        .map_err(|reason| {
            if stop.load(Ordering::Relaxed) {
                SourceDrainError::Stopped
            } else {
                reason.into()
            }
        })
}

#[cfg(test)]
#[path = "attribution_source/tests.rs"]
mod tests;
