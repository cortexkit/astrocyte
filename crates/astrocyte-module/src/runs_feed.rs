//! A held change notice for Runs, sharing the step watch's admission and slots.

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use subc_client_rs::HandlerOutcome;
use tokio::sync::watch;

use crate::{
    state::SharedState,
    step_feed::{NoticeSink, MAX_FEED_SUBSCRIPTIONS},
};

const INTERVAL: Duration = Duration::from_secs(2);
// Both primary keys are append-only. SQLite answers each MAX with an indexed
// seek, not a scan of the ledger, even when a commit inserted no billable call.
const WATERMARK: &str = "SELECT COALESCE((SELECT MAX(event_key) FROM usage_event),0), COALESCE((SELECT MAX(charge_key) FROM priced_charge),0), (SELECT revision FROM execution_revision WHERE id=1)";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Notice {
    pub(crate) cursor: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    revision: Option<i64>,
}

#[derive(PartialEq, Eq)]
struct Mark {
    ledger: (i64, i64, u64),
    revision: i64,
}

pub(crate) struct Hub {
    summary: AtomicU64,
    v1: watch::Sender<Notice>,
    v2: watch::Sender<Notice>,
    last: Mutex<Option<Mark>>,
}

impl Default for Hub {
    fn default() -> Self {
        Self {
            summary: AtomicU64::new(0),
            v1: watch::channel(Notice::default()).0,
            v2: watch::channel(Notice::default()).0,
            last: Mutex::new(None),
        }
    }
}

impl Hub {
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn subscribers(&self) -> usize {
        self.v1.receiver_count() + self.v2.receiver_count()
    }
    fn snapshot(&self, conn: &Connection) -> Result<(), String> {
        let (event, charge, revision): (i64, i64, i64) = conn
            .query_row(WATERMARK, [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(|error| error.to_string())?;
        let summary = self.summary.load(Ordering::Relaxed);
        let mut last = self
            .last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mark = Mark {
            ledger: (event, charge, summary),
            revision,
        };
        if last.as_ref() != Some(&mark) {
            // This is a process-held watch, not a durable resume position. The
            // summary counter restarts with the process and can repeat a cursor;
            // subscribers reconnect and re-read rather than resume across restarts.
            if last.as_ref().is_none_or(|last| last.ledger != mark.ledger) {
                self.v1.send_replace(Notice {
                    cursor: format!("runs1:{event:016x}:{charge:016x}:{summary:016x}"),
                    revision: None,
                });
            }
            self.v2.send_replace(Notice {
                cursor: format!("runs2:{event:016x}:{charge:016x}:{summary:016x}:{revision:016x}"),
                revision: Some(revision),
            });
            *last = Some(mark);
        }
        Ok(())
    }

    pub(crate) fn committed(&self, conn: &Connection) {
        if self.v1.receiver_count() == 0 && self.v2.receiver_count() == 0 {
            return;
        }
        if let Err(error) = self.snapshot(conn) {
            tracing::warn!(%error, "runs change watermark unavailable");
        }
    }

    pub(crate) fn summary_committed(&self, conn: &Connection) {
        self.summary.fetch_add(1, Ordering::Relaxed);
        self.committed(conn);
    }

    pub(crate) fn open(
        &self,
        conn: &Connection,
        v2: bool,
    ) -> Result<watch::Receiver<Notice>, String> {
        self.snapshot(conn)?;
        Ok(if v2 { &self.v2 } else { &self.v1 }.subscribe())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    #[serde(default = "v1")]
    v: u32,
}

fn v1() -> u32 {
    1
}

impl Request {
    pub(crate) fn parse(params: Value) -> Result<Self, (String, String)> {
        if params
            .get("v")
            .is_some_and(|v| !matches!(v.as_u64(), Some(1 | 2)))
        {
            return Err((
                "invalid_request".into(),
                "runs subscribe version must be 1 or 2".into(),
            ));
        }
        serde_json::from_value(params).map_err(|error| {
            (
                "malformed".into(),
                format!("runs subscribe params: {error}"),
            )
        })
    }
}

fn refusal(code: &str, message: impl Into<String>) -> HandlerOutcome {
    HandlerOutcome::Error {
        code: code.into(),
        message: message.into(),
    }
}

pub async fn subscribe(
    state: &SharedState,
    params: Value,
    sink: &dyn NoticeSink,
    mut stopping: watch::Receiver<bool>,
) -> HandlerOutcome {
    let request = match Request::parse(params) {
        Ok(request) => request,
        Err((code, message)) => return refusal(&code, message),
    };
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
    let mut notices = match state.open_runs_watch(request.v == 2) {
        Ok(notices) => notices,
        Err(error) => return refusal("internal", error),
    };
    let stream = async {
        let mut next = tokio::time::Instant::now();
        loop {
            if notices.changed().await.is_err() {
                return;
            }
            tokio::time::sleep_until(next).await;
            let notice = notices.borrow_and_update().clone();
            if sink
                .emit(serde_json::to_vec(&notice).expect("JSON notice"))
                .await
                .is_err()
            {
                return;
            }
            next = tokio::time::Instant::now() + INTERVAL;
        }
    };
    tokio::select! {
        biased;
        () = sink.ended() => refusal("cancelled", "subscription cancelled"),
        _ = stopping.wait_for(|stopping| *stopping) => HandlerOutcome::Streamed,
        () = stream => HandlerOutcome::Streamed,
    }
}

#[cfg(test)]
#[path = "runs_feed_tests.rs"]
mod tests;
