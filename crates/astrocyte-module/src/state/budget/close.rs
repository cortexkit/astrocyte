use super::{Connection, SharedState};

pub(in crate::state) fn consume_close_proof(conn: &Connection) -> rusqlite::Result<()> {
    let tx = conn.unchecked_transaction()?;
    let clean: bool = tx.query_row(
        "SELECT count(*)=1 AND max(id=1 AND typeof(clean)='integer' AND clean=1) IS 1
         FROM budget_clean_close",
        [],
        |row| row.get(0),
    )?;
    tx.execute("DELETE FROM budget_clean_close", [])?;
    let started = tx.execute("INSERT INTO budget_clean_close(id,clean) VALUES (1,0)", [])?;
    if started != 1 {
        return Err(rusqlite::Error::StatementChangedRows(started));
    }
    if !clean {
        // Inspect the saved fields, not just decodable approvals. A damaged
        // run marker or first use is not evidence that a card was ordinary.
        tx.execute(
            "UPDATE budget_card SET state='abandoned'
             WHERE state IN ('pending','approved') AND (
                 json_type(media_context, '$.filing_request.run') IS NOT NULL
                 OR json_type(media_context, '$.proof.run_mark') IS NOT NULL
                 OR json_type(media_context, '$.proof.first_use') IS NOT NULL
             )",
            [],
        )?;
    }
    tx.commit()
}

#[derive(Default)]
pub(super) enum CloseState {
    #[default]
    Open,
    Closing {
        changed: bool,
    },
    Closed,
}

impl CloseState {
    pub(super) fn note_change(&mut self) {
        if let Self::Closing { changed } = self {
            *changed = true;
        }
    }
}

/// Keeps a dispatched request or settings delivery visible until its future
/// returns or is dropped. Do not detach work that can outlive this guard.
pub struct BudgetHandlerGuard<'a> {
    state: &'a SharedState,
}

impl Drop for BudgetHandlerGuard<'_> {
    fn drop(&mut self) {
        let mut published = self
            .state
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // The SDK handles the panic and its reply; keep separate evidence in
        // case the shutdown hook runs before the SDK reports the serve error.
        published.handler_panicked |= std::thread::panicking();
        published.running_handlers -= 1;
    }
}

impl SharedState {
    #[doc(hidden)]
    pub fn begin_budget_handler(&self) -> Option<BudgetHandlerGuard<'_>> {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if published.ledger.is_closed() {
            return None;
        }
        published.running_handlers += 1;
        Some(BudgetHandlerGuard { state: self })
    }

    /// The settings transaction and ledger close share the writer mutex, so
    /// settings cannot pass this check and commit after the ledger closes.
    pub(crate) fn begin_budget_settings_write(&self) -> Result<(), String> {
        let mut published = self
            .0
            .budget
            .published
            .write()
            .map_err(|_| "budget lock poisoned")?;
        if published.ledger.is_closed() {
            return Err("the budget ledger is closed".into());
        }
        published.ledger.note_change();
        Ok(())
    }

    /// Call once after the refresher has joined and the connection has ended.
    #[doc(hidden)]
    pub fn close_budget_ledger(&self, eligible: bool) -> Result<(), String> {
        let budget = &self.0.budget;
        {
            let mut published = budget
                .published
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !published.ledger.start_closing() {
                return Ok(());
            }
        }
        let drained = self.drain_budget_at_close();
        if let (Ok(_writer), Ok(mut published)) = (self.0.writer.lock(), budget.published.write()) {
            if eligible
                && drained.is_ok()
                && published.ledger.ready_to_close_cleanly()
                && published.running_handlers == 0
                && !published.handler_panicked
                && self.crash_cause().is_none()
            {
                published.ledger.close();
                drop(published);
                return self.with_conn(|conn| {
                    let rows = conn
                        .execute(
                            "UPDATE budget_clean_close SET clean=1 WHERE id=1 AND clean=0",
                            [],
                        )
                        .map_err(|error| error.to_string())?;
                    if rows != 1 {
                        return Err("the running budget marker is missing".into());
                    }
                    Ok(())
                });
            }
        }

        let last_drain = self.drain_budget_at_close();
        let _writer = self.0.writer.lock();
        budget
            .published
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .ledger
            .close();
        drained.and(last_drain)
    }

    fn drain_budget_at_close(&self) -> Result<(), String> {
        // The worker has joined. At most two batches remain when close starts:
        // a batch to retry and the accumulated pending work. Do not chase
        // new work indefinitely if a producer was still running.
        if self.flush_budget_mirror()? {
            self.flush_budget_mirror()?;
        }
        Ok(())
    }
}
