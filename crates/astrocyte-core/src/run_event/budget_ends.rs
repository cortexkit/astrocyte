//! Committed run-end evidence for budget approvals, separate from execution IDs.

use super::{Kind, RecordOutcome, RunEvent, Runner};
use crate::budget_holds::{valid_run_id, RunIdentity, RunSpender};
use rusqlite::{params, Connection, Transaction};

/// Return the accepted end's affected runs. The caller must commit before
/// acting on them. The optional Thalamus header is not part of event identity.
pub fn record_with_budget_ends(
    tx: &Transaction<'_>,
    event: &RunEvent<'_>,
    locator: &str,
    observed_at_ms: i64,
    run_header: Option<&str>,
) -> rusqlite::Result<(RecordOutcome, Vec<RunIdentity>)> {
    let header = run_header.filter(|id| {
        event.kind == Kind::Ended
            && matches!(event.runner, Runner::Thalamus { .. })
            && valid_run_id(id)
    });
    let outcome = super::record(tx, event, locator, observed_at_ms, header)?;
    let ended = if outcome == RecordOutcome::SetAside || event.kind != Kind::Ended {
        Vec::new()
    } else {
        match event.runner {
            Runner::Broca { run_id, .. } => vec![RunIdentity {
                runner: RunSpender::Broca,
                run_id: run_id.to_owned(),
            }],
            Runner::Thalamus { turn_id, .. } => {
                if let (RecordOutcome::Replayed, Some(header)) = (outcome, header) {
                    tx.prepare_cached(
                        "INSERT OR IGNORE INTO thalamus_budget_run_late_id(turn_id,run_id)
                         SELECT turn_id,?2 FROM run_event WHERE event_key=?1 AND budget_run_id IS NULL",
                    )?
                    .execute(params![event.event_key, header])?;
                }
                thalamus_turn_runs(tx, turn_id)?
            }
        }
    };
    Ok((outcome, ended))
}

fn thalamus_turn_runs(conn: &Connection, turn_id: &str) -> rusqlite::Result<Vec<RunIdentity>> {
    conn.prepare_cached(
        "SELECT budget_run_id FROM run_event WHERE runner='thalamus' AND kind='ended'
             AND turn_id=?1 AND budget_run_id IS NOT NULL
         UNION SELECT run_id FROM thalamus_budget_run_late_id WHERE turn_id=?1
         UNION SELECT run_id FROM thalamus_payer_run_link WHERE turn_id=?1 AND run_id IS NOT NULL",
    )?
    .query_map([turn_id], |row| {
        Ok(RunIdentity {
            runner: RunSpender::ThalamusHarness,
            run_id: row.get(0)?,
        })
    })?
    .collect()
}

/// Called when a payer link is inserted. An end that arrives later finds the
/// same link from the other direction, by the turn ID.
pub fn thalamus_turn_ended(conn: &Connection, turn_id: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(
        "SELECT EXISTS (SELECT 1 FROM run_event WHERE runner='thalamus' AND kind='ended' AND turn_id=?1)",
    )?
    .query_row([turn_id], |row| row.get(0))
}

/// Look up evidence by budget run ID, never by the Thalamus execution ID.
pub fn has_ended(conn: &Connection, run: &RunIdentity) -> rusqlite::Result<bool> {
    let query = match run.runner {
        RunSpender::Broca => {
            "SELECT EXISTS (SELECT 1 FROM run_event WHERE runner='broca' AND kind='ended' AND run_id=?1)
                 OR EXISTS (SELECT 1 FROM run_end_learned WHERE run_id=?1 AND warm_checked=1)"
        }
        RunSpender::ThalamusHarness => {
            "SELECT EXISTS (SELECT 1 FROM run_event WHERE budget_run_id=?1)
                 OR EXISTS (SELECT 1 FROM thalamus_budget_run_late_id WHERE run_id=?1)
                 OR EXISTS (
                     SELECT 1 FROM thalamus_payer_run_link l
                     CROSS JOIN run_event e ON e.turn_id=l.turn_id
                     WHERE l.run_id=?1 AND e.runner='thalamus' AND e.kind='ended')"
        }
    };
    conn.prepare_cached(query)?
        .query_row([&run.run_id], |row| row.get(0))
}

#[cfg(test)]
mod tests;
