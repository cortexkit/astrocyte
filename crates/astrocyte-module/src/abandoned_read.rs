//! Stops a served read once its caller can no longer receive the answer.
//!
//! A caller that times out sends a cancellation, and one that exits loses its
//! route. Neither stops SQLite: the statement would run to its end and keep
//! one of the two pooled read connections from every other caller.

use std::{future::Future, sync::Arc};

/// True once nobody can receive the answer any more. It never turns false again.
pub(crate) type CallerGone = Arc<dyn Fn() -> bool + Send + Sync>;

tokio::task_local! {
    /// Operations are synchronous and reach the store through many functions,
    /// so the request's cancellation travels with its task, not as a parameter
    /// of each. Work outside a served read has none and is never stopped.
    static CALLER_GONE: CallerGone;
}

/// Run `request` so that its store reads stop once `caller_gone` returns true.
/// Only for operations that never write: a write must finish or fail for
/// reasons of its own, not because its caller stopped waiting.
pub async fn stop_reads_when<F: Future>(
    caller_gone: impl Fn() -> bool + Send + Sync + 'static,
    request: F,
) -> F::Output {
    CALLER_GONE.scope(Arc::new(caller_gone), request).await
}

pub(crate) fn caller_gone() -> Option<CallerGone> {
    CALLER_GONE.try_with(Arc::clone).ok()
}

/// Refuses to go on with a served read whose caller is gone. Work outside a
/// served read always goes on.
pub(crate) fn check() -> Result<(), (String, String)> {
    if caller_gone().is_some_and(|gone| gone()) {
        return Err(refusal());
    }
    Ok(())
}

/// What a stopped read answers. The serve helper gives a request cancelled
/// before its handler starts the same answer.
pub(crate) fn refusal() -> (String, String) {
    ("cancelled".into(), "request cancelled".into())
}
