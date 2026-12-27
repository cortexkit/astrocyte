use std::sync::Arc;
use std::time::Duration;

use astrocyte_core::budget_holds::store::{self, LimitEvent};
use astrocyte_core::step_feed::{decode_cursor, encode_cursor, READ_DEFAULT_LIMIT, READ_MAX_LIMIT};
use cortexkit_role_budget::{Period, Scope, SpendLimit, MAX_NANOS};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::HandlerOutcome;
use tokio::sync::watch;

use crate::ops::{
    decode::{typed, Refusal},
    OpResult,
};
use crate::state::SharedState;
use crate::step_feed::{NoticeSink, MAX_FEED_SUBSCRIPTIONS};

const NOTICE_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EmptyRequest {}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StatusView {
    Budgets,
    SignIns,
    Period,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScreenRequest {
    view: StatusView,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AllowanceRequest {
    credentials: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ForwardEventsRequest {
    after: Option<String>,
    limit: Option<u32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewestEventsRequest {
    #[serde(rename = "newest", deserialize_with = "true_only")]
    _newest: (),
    limit: Option<u32>,
}

fn true_only<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<(), D::Error> {
    if bool::deserialize(deserializer)? {
        Ok(())
    } else {
        Err(serde::de::Error::custom("newest must be true"))
    }
}

pub(crate) struct EventsRequest {
    page: EventPage,
    limit: Option<u32>,
}

enum EventPage {
    Forward(Option<String>),
    Newest,
}

#[derive(Serialize)]
struct EventRow {
    cursor: String,
    at_ms: i64,
    limit: SpendLimit,
    decision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    card_id: Option<String>,
    request_id: String,
    spender_module: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
}

pub(crate) fn decode_status(params: Value) -> Result<Option<StatusView>, Refusal> {
    if params.get("view").is_some() {
        typed::<ScreenRequest>(params, "limits status").map(|request| Some(request.view))
    } else {
        typed::<EmptyRequest>(params, "limits status").map(|_| None)
    }
}

pub(crate) fn decode_allowance_left(params: Value) -> Result<AllowanceRequest, Refusal> {
    let request: AllowanceRequest = typed(params, "allowance left")?;
    if !(1..=64).contains(&request.credentials.len())
        || request.credentials.iter().any(String::is_empty)
    {
        return Err((
            "malformed".into(),
            "allowance left params: expected 1 to 64 credential ids".into(),
        ));
    }
    Ok(request)
}

pub(crate) fn decode_events(params: Value) -> Result<EventsRequest, Refusal> {
    if params.get("newest").is_some() {
        // The newest request has no `after` member, even if its value is null.
        let request: NewestEventsRequest = typed(params, "limits events")?;
        Ok(EventsRequest {
            page: EventPage::Newest,
            limit: request.limit,
        })
    } else {
        let request: ForwardEventsRequest = typed(params, "limits events")?;
        Ok(EventsRequest {
            page: EventPage::Forward(request.after),
            limit: request.limit,
        })
    }
}

pub(crate) fn status(state: &SharedState, params: Value, clock: impl FnOnce() -> i64) -> OpResult {
    let view = decode_status(params)?;
    let now = clock();
    match view {
        None => state.read_budget_status(now),
        Some(view) => state.read_budget_screen(now, view),
    }
    .map_err(|error| ("internal".into(), error))
}

pub(crate) fn allowance_left(
    state: &SharedState,
    params: Value,
    clock: impl FnOnce() -> i64,
) -> OpResult {
    let request = decode_allowance_left(params)?;
    let reply = state
        .read_allowance_left(request.credentials, clock())
        .map_err(|error| ("internal".into(), error))?;
    serde_json::to_value(reply).map_err(|error| ("internal".into(), error.to_string()))
}

pub(crate) fn events(state: &SharedState, params: Value) -> OpResult {
    let request = decode_events(params)?;
    let limit = request.limit.unwrap_or(READ_DEFAULT_LIMIT);
    if limit == 0 {
        return Err(("invalid_request".into(), "limit must be at least 1".into()));
    }
    if limit > READ_MAX_LIMIT {
        return Err((
            "range_too_large".into(),
            format!("limit {limit} is above the maximum of {READ_MAX_LIMIT}"),
        ));
    }
    state.with_read_op(|conn| {
        let internal = |error: rusqlite::Error| ("internal".into(), error.to_string());
        let through = store::newest_event_cursor(conn).map_err(internal)?;
        let rows = match request.page {
            EventPage::Newest => store::page_newest_events(conn, i64::from(limit)),
            EventPage::Forward(after) => {
                let after = match after.as_deref() {
                    None => 0,
                    Some(text) => decode_cursor(text)
                        .filter(|&cursor| cursor <= through)
                        .ok_or_else(|| {
                            (
                                "invalid_request".into(),
                                format!("after {text:?} is not a cursor astrocyte issued"),
                            )
                        })?,
                };
                store::page_events(conn, after, i64::from(limit))
            }
        };
        let rows = rows
            .map_err(internal)?
            .into_iter()
            .map(event_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| ("internal".into(), error))?;
        Ok(json!({"rows":rows,"through":encode_cursor(through)}))
    })
}

fn event_row((cursor, event): (i64, LimitEvent)) -> Result<EventRow, String> {
    let scope = match event.limit.scope.as_str() {
        "overall" => Scope::Overall,
        "alfonso" => Scope::Alfonso,
        "project" => Scope::Project,
        "sign_in" => Scope::SignIn,
        other => return Err(format!("unknown stored spend limit scope {other:?}")),
    };
    let period = match event.limit.period_kind.as_str() {
        "day" => Period::Day,
        "month" => Period::Month,
        other => return Err(format!("unknown stored spend limit period {other:?}")),
    };
    let money = |nanos| {
        u64::try_from(nanos)
            .ok()
            .filter(|&nanos| nanos <= MAX_NANOS)
            .ok_or_else(|| "stored spend limit event is outside the budget money range".to_string())
    };
    let overall = scope == Scope::Overall;
    let mut limit = SpendLimit::new(
        scope,
        period,
        money(event.limit.limit_nanos)?,
        money(event.spent_nanos)?,
        u64::try_from(event.resets_at_ms).map_err(|error| error.to_string())?,
    );
    if !overall {
        limit = limit.with_id(event.limit.scope_id);
    }
    Ok(EventRow {
        cursor: encode_cursor(cursor),
        at_ms: event.at_ms,
        limit,
        decision: event.decision,
        card_id: event.card_id,
        request_id: event.request_id,
        spender_module: event.spender_module,
        agent_id: event.agent_id,
        project_id: event.project_id,
    })
}

pub(crate) fn decode_subscribe(params: Value) -> Result<EmptyRequest, Refusal> {
    typed(params, "limits subscribe")
}

pub(crate) fn dispatch_subscribe(params: Value) -> OpResult {
    decode_subscribe(params)?;
    Err((
        "invalid_request".into(),
        "spend.limits.subscribe is served only as a stream".into(),
    ))
}

fn refusal(code: impl Into<String>, message: impl Into<String>) -> HandlerOutcome {
    HandlerOutcome::Error {
        code: code.into(),
        message: message.into(),
    }
}

/// Serve a watch after the route has passed the read-principal check.
pub async fn subscribe(
    state: &SharedState,
    params: Value,
    sink: &dyn NoticeSink,
    mut stopping: watch::Receiver<bool>,
) -> HandlerOutcome {
    if let Err((code, message)) = decode_subscribe(params) {
        return refusal(code, message);
    }
    if *stopping.borrow() {
        return refusal(
            "draining",
            "astrocyte is stopping; subscribe again once it is back",
        );
    }
    let Ok(_slot) = Arc::clone(&state.step_feed().slots).try_acquire_owned() else {
        return refusal(
            "subscription_capacity",
            format!("at most {MAX_FEED_SUBSCRIPTIONS} feed subscriptions may be open"),
        );
    };
    let mut notices = match state.open_budget_watch() {
        Ok(notices) => notices,
        Err(error) => return refusal("internal", error),
    };
    let stream = async {
        loop {
            let notice = *notices.borrow_and_update();
            let frame = json!({
                "status_revision": notice.status_revision,
                "events_cursor": encode_cursor(notice.events_cursor),
            });
            if sink.emit(frame.to_string().into_bytes()).await.is_err() {
                return;
            }
            let next = tokio::time::Instant::now() + NOTICE_INTERVAL;
            if notices.changed().await.is_err() {
                return;
            }
            // Read the latest value after the wait, so a burst still sends its
            // last revision even if nothing else changes after the burst.
            tokio::time::sleep_until(next).await;
        }
    };
    tokio::select! {
        biased;
        () = sink.ended() => refusal("cancelled", "subscription cancelled"),
        _ = stopping.wait_for(|stopping| *stopping) => HandlerOutcome::Streamed,
        () = stream => HandlerOutcome::Streamed,
    }
}
