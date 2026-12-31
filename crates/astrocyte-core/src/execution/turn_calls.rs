use super::{evidence::opt, sql, Atom};
use crate::store::execute_cached;
use rusqlite::{params, Connection, Params};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

// Drive from the turn index, not from the grouped all-calls view. Two claims
// that disagree on turn assign neither, as in the view.
pub(super) const ALL_CALLS: &str = "SELECT coalesce(e.occurred_at_ms,e.recorded_at_ms),e.event_key,
    l.attempt_id,e.producer,p.session,p.harness,l.run_id FROM thalamus_payer_run_link l
    CROSS JOIN thalamus_payer_record p ON p.attempt_id=l.attempt_id
    CROSS JOIN thalamus_payer_call_identity i ON i.attempt_id=l.attempt_id
    CROSS JOIN usage_event e ON e.event_id=i.event_id AND e.runner='thalamus'
    WHERE l.turn_id=?1 AND NOT EXISTS (
        SELECT 1 FROM thalamus_payer_call_identity oi
        CROSS JOIN thalamus_payer_run_link ol ON ol.attempt_id=oi.attempt_id
        WHERE oi.event_id=e.event_id AND ol.turn_id<>?1
    ) ORDER BY coalesce(e.occurred_at_ms,e.recorded_at_ms),e.event_key,l.attempt_id";

pub(super) const ONE_CALL: &str = "SELECT coalesce(e.occurred_at_ms,e.recorded_at_ms),e.event_key,
    l.attempt_id,e.producer,p.session,p.harness,l.run_id FROM usage_event e
    CROSS JOIN thalamus_payer_call_identity i ON i.event_id=e.event_id
    CROSS JOIN thalamus_payer_run_link l ON l.attempt_id=i.attempt_id
    CROSS JOIN thalamus_payer_record p ON p.attempt_id=l.attempt_id
    WHERE e.event_id=?2 AND e.runner='thalamus' AND l.turn_id=?1";

pub(super) const CLAIMED_ELSEWHERE: &str = "SELECT EXISTS (
    SELECT 1 FROM thalamus_payer_call_identity i
    CROSS JOIN thalamus_payer_run_link l ON l.attempt_id=i.attempt_id
    WHERE i.event_id=?2 AND l.turn_id<>?1)";

#[derive(Default, Deserialize, Serialize)]
pub(super) struct TurnCalls {
    first: Option<FirstCall>,
    last: Option<i64>,
    producers: BTreeSet<String>,
    run_ids: RunIds,
}

#[derive(Deserialize, Serialize)]
struct FirstCall {
    // Keep the entire SQL sort key: a late call or an earlier-sorting second
    // payer claim can replace the payer of the first call without a recount.
    position: (i64, i64, String),
    session: String,
    harness: String,
}

// Only a unique run ID is shown. Append-only evidence can add a distinct ID
// but cannot remove one; a cross-turn conflict recounts the remaining calls.
#[derive(Default, Deserialize, Serialize)]
enum RunIds {
    #[default]
    None,
    One(String),
    Several,
}

impl TurnCalls {
    pub(super) fn renew(conn: &Connection, turn: &str) -> Result<Self, String> {
        let stored: Option<String> = opt(
            conn,
            "SELECT summary FROM execution_turn_calls WHERE turn_id=?1",
            [turn],
            |r| r.get(0),
        )?;
        let calls = if let Some(stored) = stored {
            let mut calls: Self = serde_json::from_str(&stored).map_err(|err| err.to_string())?;
            let mut pending = sql(
                conn.prepare_cached("SELECT event_id FROM execution_new_call WHERE turn_id=?1")
            )?;
            let events = sql(sql(pending.query_map([turn], |r| r.get::<_, String>(0)))?
                .collect::<rusqlite::Result<Vec<_>>>())?;
            if events.is_empty() {
                return Ok(calls);
            }
            for event in events {
                let conflict = sql(sql(conn.prepare_cached(CLAIMED_ELSEWHERE))?
                    .query_row(params![turn, event], |r| r.get::<_, bool>(0)))?;
                if conflict {
                    // This call may already be in the summary, so skipping it
                    // would leave behind evidence that no longer belongs here.
                    calls = Self::recount(conn, turn)?;
                    break;
                }
                calls.fold(conn, ONE_CALL, params![turn, event])?;
            }
            calls
        } else {
            Self::recount(conn, turn)?
        };

        let encoded = serde_json::to_string(&calls).map_err(|err| err.to_string())?;
        sql(execute_cached(
            conn,
            "INSERT INTO execution_turn_calls VALUES (?1,?2)
             ON CONFLICT(turn_id) DO UPDATE SET summary=excluded.summary
             WHERE summary IS NOT excluded.summary",
            params![turn, encoded],
        ))?;
        sql(execute_cached(
            conn,
            "DELETE FROM execution_new_call WHERE turn_id=?1",
            [turn],
        ))?;
        Ok(calls)
    }

    fn recount(conn: &Connection, turn: &str) -> Result<Self, String> {
        let mut calls = Self::default();
        calls.fold(conn, ALL_CALLS, [turn])?;
        Ok(calls)
    }

    fn fold(&mut self, conn: &Connection, query: &str, params: impl Params) -> Result<(), String> {
        let mut statement = sql(conn.prepare_cached(query))?;
        let mut rows = sql(statement.query(params))?;
        while let Some(row) = sql(rows.next())? {
            let at = sql(row.get(0))?;
            let position = (at, sql(row.get(1))?, sql(row.get(2))?);
            if self
                .first
                .as_ref()
                .is_none_or(|first| position < first.position)
            {
                self.first = Some(FirstCall {
                    position,
                    session: sql(row.get(4))?,
                    harness: sql(row.get(5))?,
                });
            }
            self.last = Some(self.last.map_or(at, |last| last.max(at)));
            self.producers.insert(sql(row.get(3))?);
            match (&self.run_ids, sql(row.get::<_, Option<String>>(6))?) {
                (RunIds::None, Some(id)) => self.run_ids = RunIds::One(id),
                (RunIds::One(one), Some(id)) if one != &id => self.run_ids = RunIds::Several,
                _ => {}
            }
        }
        Ok(())
    }

    pub(super) fn apply(self, atom: &mut Atom) {
        if let Some(first) = self.first {
            let at = first.position.0;
            atom.first_call = Some(at);
            atom.observe(at);
            if atom.session.is_none() {
                atom.session = Some(first.session);
                atom.payer_harness = Some(first.harness);
            }
        }
        if let Some(last) = self.last {
            atom.last_call = Some(last);
            atom.observe(last);
        }
        if let RunIds::One(run_id) = self.run_ids {
            atom.run_id = Some(run_id);
        }
        atom.harnesses = self.producers;
    }
}
