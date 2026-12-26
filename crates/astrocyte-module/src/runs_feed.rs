//! A held change notice for Runs, sharing the step watch's admission and slots.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use subc_client_rs::HandlerOutcome;
use tokio::sync::watch;

use crate::{
    ops::decode::{require_runs_v2, typed, Refusal},
    state::SharedState,
    step_feed::{NoticeSink, MAX_FEED_SUBSCRIPTIONS},
};

const INTERVAL: Duration = Duration::from_secs(2);
// Both primary keys are append-only. SQLite answers each MAX with an indexed
// seek, not a scan of the ledger, even when a commit inserted no billable call.
// The other two tables hold one row each.
const WATERMARK: &str = "SELECT COALESCE((SELECT MAX(event_key) FROM usage_event),0), COALESCE((SELECT MAX(charge_key) FROM priced_charge),0), f.watermark, r.revision FROM runs_figure_state f JOIN execution_revision r ON r.id=1 WHERE f.id=1";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Notice {
    pub(crate) cursor: String,
    revision: i64,
}

/// The newest event and charge keys, the watermark of the figures Runs caches,
/// and the execution revision. The watermark moves when an hour's summary is
/// rebuilt and when its list prices arrive, which can be the last change
/// before the ledger goes idle.
type Mark = (i64, i64, i64, i64);

pub(crate) struct Hub {
    notices: watch::Sender<Notice>,
    last: Mutex<Option<Mark>>,
}

impl Default for Hub {
    fn default() -> Self {
        Self {
            notices: watch::channel(Notice::default()).0,
            last: Mutex::new(None),
        }
    }
}

impl Hub {
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn subscribers(&self) -> usize {
        self.notices.receiver_count()
    }
    fn snapshot(&self, conn: &Connection) -> Result<(), String> {
        let mark: Mark = conn
            .query_row(WATERMARK, [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })
            .map_err(|error| error.to_string())?;
        let mut last = self
            .last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if last.as_ref() != Some(&mark) {
            let (event, charge, figures, revision) = mark;
            // This is a process-held watch, not a durable resume position:
            // subscribers reconnect and re-read rather than resume across restarts.
            self.notices.send_replace(Notice {
                cursor: format!("runs2:{event:016x}:{charge:016x}:{figures:016x}:{revision:016x}"),
                revision,
            });
            *last = Some(mark);
        }
        Ok(())
    }

    pub(crate) fn committed(&self, conn: &Connection) {
        if self.notices.receiver_count() == 0 {
            return;
        }
        if let Err(error) = self.snapshot(conn) {
            tracing::warn!(%error, "runs change watermark unavailable");
        }
    }

    pub(crate) fn open(&self, conn: &Connection) -> Result<watch::Receiver<Notice>, String> {
        self.snapshot(conn)?;
        Ok(self.notices.subscribe())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    #[serde(rename = "v")]
    _version: u32,
}

impl Request {
    pub(crate) fn decode(params: Value) -> Result<Self, Refusal> {
        require_runs_v2(&params, "runs subscribe params")?;
        typed(params, "runs subscribe")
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
    if let Err((code, message)) = Request::decode(params) {
        return refusal(&code, message);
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
    let mut notices = match state.open_runs_watch() {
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
