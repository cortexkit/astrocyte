//! One chat's recorded steps, read newest first in small batches.
//!
//! The chat's Context page mixes these steps with announcements that have no
//! recorded call. It can stop at any step, so the steps are handed out one at a
//! time, and the ones it took are judged together at the end by the same rules
//! as a `usage.cache.steps` page.

use std::collections::VecDeque;

use rusqlite::{params, Connection, OptionalExtension};

use super::{
    baseline_before, hydrate_step_estimates, origin_session_sql, reads_cache, step_policy,
    step_producer, steps_reply, undated_steps, CacheStep, Lead, SessionSql, StepRow, StepsQuery,
    MODEL_RUNNER, NEWEST,
};
use crate::app_rules::StepPolicy;
use crate::side_calls::side_call_sql;
use crate::usage_origin::Origin;

/// How many further steps to read at once when a page needs more than its
/// first batch: another step had the same reference, or no step on the page
/// had a prompt.
const NEXT_BATCH: usize = 200;

/// The cache cursor of the dated step that `?3` names in session `?1` of
/// harness `?2`, whose producer is `?4`.
///
/// File readers either record a call without a lineage or use its session as
/// the lineage. An event of each kind can have the same reference. The newest
/// of the two wins, as it does in `step_turn.rs`.
macro_rules! file_step_by_ref_sql {
    ($steps:ident, $origin:ident) => {
        concat!(
            "SELECT s.cursor FROM (SELECT event_key FROM usage_event",
            " WHERE producer=?4 AND producer_lineage IS NULL AND producer_ref=?3",
            " UNION ALL SELECT event_key FROM usage_event",
            " WHERE producer=?4 AND producer_lineage=?1 AND producer_ref=?3) r",
            " CROSS JOIN usage_event e ON e.event_key=r.event_key",
            " CROSS JOIN cache_step_sequence s ON s.event_key=e.event_key",
            " WHERE e.session=?1 AND ",
            session_step_sql!($steps, $origin),
            " AND e.occurred_at_ms IS NOT NULL ORDER BY e.event_key DESC LIMIT 1"
        )
    };
}

/// The same for a Model Runner attempt sent at `?4`. No index holds an attempt's
/// id, but its announcement has the time at which it was sent.
const ATTEMPT_BY_REF_SQL: &str = concat!(
    "SELECT s.cursor FROM usage_event e INDEXED BY usage_event_session_time",
    " CROSS JOIN broca_attempt_detail a ON a.event_key=e.event_key",
    " CROSS JOIN cache_step_sequence s ON s.event_key=e.event_key",
    " WHERE e.session=?1 AND e.occurred_at_ms=?4 AND a.attempt_id=?3 AND ",
    step_of_sql!(attempt),
    " ORDER BY e.event_key DESC LIMIT 1"
);

const PAYER_BY_REF_SQL: &str = file_step_by_ref_sql!(payer, all);
const CORTEXKIT_BY_REF_SQL: &str = file_step_by_ref_sql!(producer, cortexkit);
const CORTEXKIT_SIDE_CALLS_BY_REF_SQL: &str = file_step_by_ref_sql!(side_calls, cortexkit);
const UNMANAGED_BY_REF_SQL: &str = file_step_by_ref_sql!(producer, unmanaged);
const UNMANAGED_SIDE_CALLS_BY_REF_SQL: &str = file_step_by_ref_sql!(side_calls, unmanaged);

/// The statement that finds one step of `harness`, for the same harnesses and
/// origins as [`origin_session_sql`].
fn by_ref_sql(harness: &str, origin: Origin) -> Option<&'static str> {
    match (step_policy(harness), origin) {
        (StepPolicy::PayerMain, Origin::CortexKit) => Some(PAYER_BY_REF_SQL),
        (StepPolicy::WholeAttempts, Origin::CortexKit) => Some(ATTEMPT_BY_REF_SQL),
        (StepPolicy::PayerMain | StepPolicy::WholeAttempts, Origin::Unmanaged) => None,
        (StepPolicy::ExcludeSideCalls(_), Origin::CortexKit) => {
            Some(CORTEXKIT_SIDE_CALLS_BY_REF_SQL)
        }
        (StepPolicy::ExcludeSideCalls(_), Origin::Unmanaged) => {
            Some(UNMANAGED_SIDE_CALLS_BY_REF_SQL)
        }
        (StepPolicy::All | StepPolicy::None, Origin::CortexKit) => Some(CORTEXKIT_BY_REF_SQL),
        (StepPolicy::All | StepPolicy::None, Origin::Unmanaged) => Some(UNMANAGED_BY_REF_SQL),
    }
}

/// The recorded steps of one harness, session and origin before one place.
pub(crate) struct History<'a> {
    conn: &'a Connection,
    /// `None` for a harness that has no steps of this origin.
    sql: Option<&'static SessionSql>,
    query: &'a StepsQuery,
    /// The time and event key that the next batch ends before.
    before: (i64, i64),
    batch: usize,
    waiting: VecDeque<StepRow>,
    exhausted: bool,
    /// Steps needed to judge this page, including any repeated reference.
    /// Once the page is complete the prompt search retains no older rows.
    walked: Vec<StepRow>,
    /// Cursors in `walked` of the steps that were passed over.
    repeated: Vec<i64>,
    page_complete: bool,
}

impl<'a> History<'a> {
    /// Start before the step with cache cursor `query.before_cursor`, or at the
    /// newest step. `None` if the cursor is not a dated step of this selection.
    pub(crate) fn open(
        conn: &'a Connection,
        query: &'a StepsQuery,
    ) -> rusqlite::Result<Option<Self>> {
        let mut history = Self {
            conn,
            sql: origin_session_sql(&query.producer, query.origin),
            query,
            before: NEWEST,
            // One more than the page tells whether there are earlier steps.
            batch: query.limit.saturating_add(1),
            waiting: VecDeque::new(),
            exhausted: false,
            walked: Vec::new(),
            repeated: Vec::new(),
            page_complete: false,
        };
        if let Some(cursor) = query.before_cursor {
            let Some(place) = history.place(cursor)? else {
                return Ok(None);
            };
            history.before = place;
        }
        Ok(Some(history))
    }

    /// The time of the step that this walk started before, if it did not start
    /// at the newest step. Only meaningful until the first step is read.
    pub(crate) fn starts_before_ms(&self) -> Option<i64> {
        self.query.before_cursor.map(|_| self.before.0)
    }

    fn place(&self, cursor: i64) -> rusqlite::Result<Option<(i64, i64)>> {
        let Some(sql) = self.sql else {
            return Ok(None);
        };
        self.conn
            .prepare_cached(sql.dated_step)?
            .query_row(
                params![self.query.session, self.query.producer, cursor],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
    }

    /// Make sure the next step, if there is one, is in `waiting`.
    fn fill(&mut self) -> rusqlite::Result<()> {
        let Some(sql) = self.sql else {
            return Ok(());
        };
        if self.exhausted || !self.waiting.is_empty() {
            return Ok(());
        }
        let rows = self
            .conn
            .prepare_cached(sql.window)?
            .query_map(
                params![
                    self.query.session,
                    self.query.producer,
                    i64::try_from(self.batch).unwrap_or(i64::MAX),
                    self.before.0,
                    self.before.1
                ],
                sql.row,
            )?
            .collect::<rusqlite::Result<VecDeque<_>>>()?;
        self.exhausted = rows.len() < self.batch;
        if let Some(last) = rows.back().filter(|_| !self.exhausted) {
            self.before = self
                .place(last.cursor)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        }
        self.batch = NEXT_BATCH;
        self.waiting = rows;
        Ok(())
    }

    /// The time of the next older step, without taking it.
    ///
    /// Two events of a chat can share a step reference. Only the one that the
    /// reference names today is served.
    pub(crate) fn peek_ms(&mut self) -> rusqlite::Result<Option<i64>> {
        loop {
            self.fill()?;
            let Some(row) = self.waiting.front() else {
                return Ok(None);
            };
            let named = self.recorded(&row.step_ref, row.occurred_at_ms)?;
            if named.is_none_or(|cursor| cursor == row.cursor) {
                return Ok(Some(row.occurred_at_ms));
            }
            if self.page_complete {
                self.waiting.pop_front();
            } else {
                self.repeated.push(row.cursor);
                self.walked.extend(self.waiting.pop_front());
            }
        }
    }

    /// Take the step that [`Self::peek_ms`] just found.
    pub(crate) fn take(&mut self) -> Option<&StepRow> {
        let row = self.waiting.pop_front()?;
        self.walked.push(row);
        self.walked.last()
    }

    /// The cache cursor of the step of this selection that `step_ref` names.
    /// `at` is its time, which only Model Runner's lookup needs.
    pub(crate) fn recorded(&self, step_ref: &str, at: i64) -> rusqlite::Result<Option<i64>> {
        let (harness, session) = (&self.query.producer, &self.query.session);
        let Some(sql) = by_ref_sql(harness, self.query.origin) else {
            return Ok(None);
        };
        let mut statement = self.conn.prepare_cached(sql)?;
        let cursor = |row: &rusqlite::Row<'_>| row.get(0);
        if harness == MODEL_RUNNER {
            statement.query_row(params![session, harness, step_ref, at], cursor)
        } else {
            let producer = step_producer(harness);
            statement.query_row(params![session, harness, step_ref, producer], cursor)
        }
        .optional()
    }

    /// The steps taken so far, oldest first, with their verdicts, causes,
    /// evidence and estimate marks.
    pub(crate) fn taken(&mut self, now_ms: i64) -> rusqlite::Result<Vec<CacheStep>> {
        self.page_complete = true;
        self.fill()?;
        let (conn, query) = (self.conn, self.query);
        let (Some(sql), Some(oldest)) = (self.sql, self.walked.last()) else {
            return Ok(Vec::new());
        };
        let mut lead = Lead::default();
        if !self.waiting.is_empty() {
            lead.earlier_steps = true;
            lead.baseline = baseline_before(
                conn,
                sql,
                &query.producer,
                &query.session,
                oldest.occurred_at_ms,
                oldest.cursor,
            )?
            .map(|(_, counts)| counts);
        }
        let reads_cache = self
            .walked
            .iter()
            .any(|row| row.cache_read.is_some_and(|read| read > 0))
            || reads_cache(conn, sql, &query.producer, &query.session)?;
        let mut rows = std::mem::take(&mut self.walked);
        rows.reverse();
        let mut steps = steps_reply(query, rows, lead, reads_cache, 0).steps;
        steps.retain(|step| !self.repeated.contains(&step.cursor));
        crate::rewrite_evidence::hydrate_cache_steps(conn, &query.producer, &mut steps, now_ms)?;
        hydrate_step_estimates(conn, &mut steps)?;
        Ok(steps)
    }

    /// Consume the next recorded row for its prompt alone. A chat with no
    /// positive prompt can take many batches, but only one stays in memory.
    pub(crate) fn prompt_only(&mut self) -> rusqlite::Result<CacheStep> {
        let row = self
            .waiting
            .pop_front()
            .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
        let mut steps = steps_reply(self.query, vec![row], Lead::default(), false, 0).steps;
        steps.pop().ok_or(rusqlite::Error::QueryReturnedNoRows)
    }

    /// Mark the estimated counts of one step.
    pub(crate) fn mark_estimates(&self, step: &mut CacheStep) -> rusqlite::Result<()> {
        hydrate_step_estimates(self.conn, std::slice::from_mut(step))
    }

    pub(crate) fn undated(&self) -> rusqlite::Result<u64> {
        self.sql.map_or(Ok(0), |sql| {
            undated_steps(self.conn, sql, &self.query.producer, &self.query.session)
        })
    }
}

#[cfg(test)]
pub(crate) const BY_REF_SQL: [&str; 6] = [
    ATTEMPT_BY_REF_SQL,
    PAYER_BY_REF_SQL,
    CORTEXKIT_BY_REF_SQL,
    CORTEXKIT_SIDE_CALLS_BY_REF_SQL,
    UNMANAGED_BY_REF_SQL,
    UNMANAGED_SIDE_CALLS_BY_REF_SQL,
];
