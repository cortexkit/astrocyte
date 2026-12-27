//! Stops a served read once its caller can no longer receive the answer.
//!
//! A caller that times out sends a cancellation, and one that exits loses its
//! route. Neither stops SQLite: the statement would run to its end and keep
//! one of the two pooled read connections from every other caller.

use std::{future::Future, sync::Arc};
use tokio_util::sync::CancellationToken;

/// True once nobody can receive the answer any more. It never turns false again.
pub(crate) type CallerGone = Arc<dyn Fn() -> bool + Send + Sync>;

tokio::task_local! {
    /// Operations are synchronous and reach the store through many functions,
    /// so the request's cancellation travels with its task, not as a parameter
    /// of each. Work outside a served read has none and is never stopped.
    static CALLER_GONE: CancellationToken;
}

/// Stop store reads and pending peer exchanges when the caller leaves.
/// Only for operations that never write: a write must finish or fail for
/// reasons of its own, not because its caller stopped waiting.
pub async fn stop_reads_when<F: Future>(caller_gone: CancellationToken, request: F) -> F::Output {
    CALLER_GONE.scope(caller_gone, request).await
}

pub(crate) fn cancellation() -> Option<CancellationToken> {
    CALLER_GONE.try_with(Clone::clone).ok()
}

pub(crate) fn caller_gone() -> Option<CallerGone> {
    let token = cancellation()?;
    Some(Arc::new(move || token.is_cancelled()))
}

/// What a stopped read answers. The serve helper gives a request cancelled
/// before its handler starts the same answer.
pub(crate) fn refusal() -> (String, String) {
    ("cancelled".into(), "request cancelled".into())
}
