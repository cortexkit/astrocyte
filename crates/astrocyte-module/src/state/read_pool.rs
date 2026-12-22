use std::{
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};

use rusqlite::Connection;

use crate::abandoned_read::CallerGone;

/// How many SQLite virtual-machine steps a read runs between two checks that
/// its caller is still there. That is well under a millisecond when the pages
/// are in memory, and a check costs much less than the steps between them.
const STEPS_PER_CHECK: i32 = 1_000;

/// How often a request waiting for a free reader checks that its caller is
/// still there.
const WAIT_PER_CHECK: Duration = Duration::from_millis(50);

/// Make every statement on `conn` fail with SQLite's interrupted error once
/// `caller_gone` returns true. A progress handler is used, not an interrupt
/// handle: an interrupt only stops the statement running at that moment, so
/// the report's next statement would run, and one sent late could stop the
/// connection's next user instead.
pub(super) fn stop_when(conn: &mut Connection, caller_gone: &CallerGone) -> rusqlite::Result<()> {
    let caller_gone = Arc::clone(caller_gone);
    conn.progress_handler(STEPS_PER_CHECK, Some(move || caller_gone()))
}

pub(super) fn never_stop(conn: &mut Connection) -> rusqlite::Result<()> {
    conn.progress_handler(0, None::<fn() -> bool>)
}

pub(super) struct ReadPool {
    idle: Mutex<Vec<Connection>>,
    available: Condvar,
}

impl ReadPool {
    pub(super) fn new(connections: [Connection; 2]) -> Self {
        Self {
            idle: Mutex::new(Vec::from(connections)),
            available: Condvar::new(),
        }
    }

    /// Run `read` on a pooled reader, waiting for one if both are in use.
    /// Returns `Ok(None)` without running it if the caller was already gone
    /// when its turn came.
    pub(super) fn with<T>(
        &self,
        caller_gone: Option<&CallerGone>,
        read: impl FnOnce(&Connection) -> T,
    ) -> rusqlite::Result<Option<T>> {
        let Some(mut loan) = self.borrow(caller_gone) else {
            return Ok(None);
        };
        let conn = loan.conn.as_mut().expect("a loan holds its reader");
        if let Some(caller_gone) = caller_gone {
            stop_when(conn, caller_gone)?;
        }
        Ok(Some(read(conn)))
    }

    fn borrow(&self, caller_gone: Option<&CallerGone>) -> Option<ReaderLoan<'_>> {
        let is_gone = || caller_gone.is_some_and(|gone| gone());
        // Hold the pool lock only for checkout and return, not for the read.
        let mut idle = self
            .idle
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        loop {
            // Take a reader before asking whether the caller is gone. A
            // returned reader wakes one waiter only, so a waiter that left
            // without taking it would leave the others asleep.
            if let Some(conn) = idle.pop() {
                drop(idle);
                let loan = ReaderLoan {
                    pool: self,
                    conn: Some(conn),
                };
                return (!is_gone()).then_some(loan);
            }
            if is_gone() {
                return None;
            }
            idle = if caller_gone.is_some() {
                self.available
                    .wait_timeout(idle, WAIT_PER_CHECK)
                    .unwrap_or_else(|poison| poison.into_inner())
                    .0
            } else {
                self.available
                    .wait(idle)
                    .unwrap_or_else(|poison| poison.into_inner())
            };
        }
    }
}

struct ReaderLoan<'a> {
    pool: &'a ReadPool,
    conn: Option<Connection>,
}

impl Drop for ReaderLoan<'_> {
    fn drop(&mut self) {
        // A panicking read drops its transaction before returning the reader.
        if let Some(mut conn) = self.conn.take() {
            // The next user of this reader has a caller of its own. Removing
            // the handler can only fail on a connection owned by other code,
            // which a pooled reader never is.
            let _ = never_stop(&mut conn);
            self.pool
                .idle
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(conn);
            self.pool.available.notify_one();
        }
    }
}
