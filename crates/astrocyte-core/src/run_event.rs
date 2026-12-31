//! Append-only runner lifecycle facts. The caller fetches and verifies the body
//! before opening the write transaction, and acknowledges only after commit.

use rusqlite::{params, OptionalExtension, Transaction};

pub mod budget_ends;

use crate::store::sql_integer;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Runner<'a> {
    Broca {
        run_id: &'a str,
        session: Option<&'a str>,
    },
    Thalamus {
        turn_id: &'a str,
        /// A producer label, not part of the turn's identity.
        harness: &'a str,
        ended_at_ms: Option<i64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Started,
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunEvent<'a> {
    pub event_key: &'a str,
    pub runner: Runner<'a>,
    pub kind: Kind,
    pub session_ref: &'a str,
    /// Hexadecimal text from Broca, or the decimal spelling of Thalamus's epoch.
    pub epoch: Option<&'a str>,
    pub seq: Option<u64>,
    pub at_ms: i64,
    /// The runner's word as sent (`outcome` for Thalamus).
    pub terminal: Option<&'a str>,
    pub error_class: Option<&'a str>,
    /// Exact fetched bytes, not a reserialization of the decoded fields.
    pub body: &'a [u8],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordOutcome {
    Inserted,
    Replayed,
    SetAside,
}

/// Records a fetched event or sets aside conflicting content at the supplied
/// delivery locator. The caller must commit before relying on the outcome.
/// Use a single serialized writer or an immediate transaction so a second
/// writer cannot insert the key between the lookup and the insert.
pub fn record_run_event(
    tx: &Transaction<'_>,
    event: &RunEvent<'_>,
    locator: &str,
    observed_at_ms: i64,
) -> rusqlite::Result<RecordOutcome> {
    record(tx, event, locator, observed_at_ms, None)
}

fn record(
    tx: &Transaction<'_>,
    event: &RunEvent<'_>,
    locator: &str,
    observed_at_ms: i64,
    budget_run_id: Option<&str>,
) -> rusqlite::Result<RecordOutcome> {
    let (runner, run_id, turn_id, session, harness, ended_at_ms) = match event.runner {
        Runner::Broca { run_id, session } => ("broca", Some(run_id), None, session, None, None),
        Runner::Thalamus {
            turn_id,
            harness,
            ended_at_ms,
        } => (
            "thalamus",
            None,
            Some(turn_id),
            None,
            Some(harness),
            ended_at_ms,
        ),
    };
    let (kind, at_ms) = match event.kind {
        Kind::Started => ("started", event.at_ms),
        Kind::Ended => ("ended", ended_at_ms.unwrap_or(event.at_ms)),
    };
    let seq = event.seq.map(sql_integer).transpose()?;
    let values = params![
        event.event_key,
        runner,
        kind,
        run_id,
        turn_id,
        event.session_ref,
        session,
        harness,
        event.epoch,
        seq,
        at_ms,
        event.terminal,
        event.error_class,
        event.body,
    ];

    // IS treats two absent fields as equal; compare the exact body bytes too.
    let matches: Option<bool> = tx
        .prepare_cached(
            "SELECT runner IS ?2 AND kind IS ?3 AND run_id IS ?4 AND turn_id IS ?5
             AND session_ref IS ?6 AND session IS ?7 AND harness IS ?8 AND epoch IS ?9
             AND seq IS ?10 AND at_ms IS ?11 AND terminal IS ?12 AND error_class IS ?13
             AND body IS ?14 FROM run_event WHERE event_key = ?1",
        )?
        .query_row(values, |row| row.get(0))
        .optional()?;
    match matches {
        Some(true) => Ok(RecordOutcome::Replayed),
        Some(false) => {
            set_aside_run_event(tx, locator, "event_key_content_mismatch", observed_at_ms)?;
            Ok(RecordOutcome::SetAside)
        }
        None => {
            tx.prepare_cached(
                "INSERT INTO run_event (event_key, runner, kind, run_id, turn_id, session_ref,
                    session, harness, epoch, seq, at_ms, terminal, error_class, body, budget_run_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            )?
            .execute(rusqlite::params_from_iter(
                values
                    .iter()
                    .copied()
                    .chain([&budget_run_id as &dyn rusqlite::ToSql]),
            ))?;
            let refresh = |id: &str| {
                crate::execution::event(tx, runner, id).map_err(|error| {
                    rusqlite::Error::ToSqlConversionFailure(std::io::Error::other(error).into())
                })
            };
            if let (Kind::Ended, Some(run_id)) = (event.kind, run_id) {
                // The runner's own word replaces what its last segment said.
                tx.prepare_cached("DELETE FROM run_end_learned WHERE run_id=?1")?
                    .execute([run_id])?;
            }
            refresh(run_id.or(turn_id).unwrap_or_default())?;
            if let Some(turn_id) = turn_id {
                for earlier in open_turns_before(tx, turn_id)? {
                    refresh(&earlier)?;
                }
            }
            Ok(RecordOutcome::Inserted)
        }
    }
}

/// Once both events are present, find earlier turns on this chat whose own end is missing.
fn open_turns_before(tx: &Transaction<'_>, turn_id: &str) -> rusqlite::Result<Vec<String>> {
    // Turns strictly before the last complete start were renewed when it completed,
    // or found it already complete when their own start arrived. Turns tied with that
    // start did not have a strictly later start then, so include them in the range.
    let mut statement = tx.prepare_cached(
        "SELECT DISTINCT earlier.turn_id FROM run_event this
         CROSS JOIN run_event earlier INDEXED BY run_event_thalamus_chat
         WHERE this.runner='thalamus' AND this.kind='started' AND this.turn_id=?1
           AND EXISTS (SELECT 1 FROM run_event e
               WHERE e.runner='thalamus' AND e.kind='ended' AND e.turn_id=?1)
           AND earlier.runner='thalamus' AND earlier.kind='started'
           AND earlier.session_ref=this.session_ref AND earlier.at_ms<this.at_ms
           AND earlier.turn_id<>?1
           AND earlier.at_ms>=COALESCE((
               SELECT previous.at_ms FROM run_event previous INDEXED BY run_event_thalamus_chat
               WHERE previous.runner='thalamus' AND previous.kind='started'
                 AND previous.session_ref=this.session_ref AND previous.at_ms<this.at_ms
                 AND previous.turn_id<>?1 AND EXISTS (SELECT 1 FROM run_event e
                     WHERE e.runner='thalamus' AND e.kind='ended' AND e.turn_id=previous.turn_id)
               ORDER BY previous.at_ms DESC LIMIT 1
           ), -9223372036854775808)
           AND NOT EXISTS (SELECT 1 FROM run_event e
               WHERE e.runner='thalamus' AND e.kind='ended' AND e.turn_id=earlier.turn_id)",
    )?;
    let turns = statement.query_map([turn_id], |row| row.get(0))?;
    turns.collect()
}

/// Keep how a Model Runner run ended, as the last segment of its usage says it. This is
/// for a run whose end event never arrives; [`record_run_event`] drops it otherwise.
/// The caller checks that the segment is not a warm-up.
pub fn learn_run_end(
    tx: &Transaction<'_>,
    run_id: &str,
    at_ms: i64,
    terminal: &str,
) -> rusqlite::Result<()> {
    let learned = tx
        .prepare_cached(
            "INSERT INTO run_end_learned(run_id,at_ms,terminal,warm_checked)
             SELECT ?1,?2,?3,1 WHERE NOT EXISTS (
                 SELECT 1 FROM run_event WHERE runner='broca' AND kind='ended' AND run_id=?1)
             ON CONFLICT(run_id) DO UPDATE SET warm_checked=1,
                 at_ms=MAX(at_ms,excluded.at_ms),
                 terminal=CASE WHEN excluded.at_ms>at_ms THEN excluded.terminal ELSE terminal END
             WHERE warm_checked<>1 OR excluded.at_ms>at_ms",
        )?
        .execute(params![run_id, at_ms, terminal])?;
    if learned != 0 {
        tx.prepare_cached(
            "INSERT OR IGNORE INTO execution_dirty_atom(runner,atom) VALUES('broca',?1)",
        )?
        .execute([run_id])?;
    }
    Ok(())
}

/// Keeps the first set-aside reason at a delivery's location. Retrying the
/// same location after a commit but before acknowledgement adds no evidence.
pub fn set_aside_run_event(
    tx: &Transaction<'_>,
    locator: &str,
    reason: &str,
    observed_at_ms: i64,
) -> rusqlite::Result<()> {
    tx.prepare_cached(
        "INSERT INTO set_aside_record (source_key, locator, reason, first_seen_ms, last_seen_ms)
         VALUES ('run_event', ?1, ?2, ?3, ?3) ON CONFLICT (source_key, locator) DO NOTHING",
    )?
    .execute(params![locator, reason, observed_at_ms])?;
    Ok(())
}

#[cfg(test)]
mod tests;
