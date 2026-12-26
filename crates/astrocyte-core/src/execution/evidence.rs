use super::{sql, Local};
use crate::attribution::{JobKey, MemberAttribution, MemberSubject, Resolver};
use rusqlite::{params, Connection, OptionalExtension, Params};
use std::collections::BTreeSet;

const BROCA_EVENTS: &str = "SELECT kind,at_ms,terminal,error_class,session_ref,session
    FROM run_event WHERE runner='broca' AND run_id=?1 ORDER BY at_ms,event_key";
const THALAMUS_EVENTS: &str = "SELECT kind,at_ms,terminal,error_class,session_ref,session
    FROM run_event WHERE runner='thalamus' AND turn_id=?1 ORDER BY at_ms,event_key";

const BROCA_CALLS: &str =
    "SELECT coalesce(occurred_at_ms,recorded_at_ms),producer,session,NULL,NULL
    FROM usage_event INDEXED BY usage_event_run_time WHERE run_ref=?1
    AND (runner='broca' OR (runner IS NULL AND producer='broca'))
    ORDER BY coalesce(occurred_at_ms,recorded_at_ms),event_key";

// Drive from the turn index, not from the grouped all-calls view. The exclusion
// is the same as the view: two claims that disagree on turn assign neither.
const THALAMUS_CALLS: &str = "SELECT coalesce(e.occurred_at_ms,e.recorded_at_ms),e.producer,
    p.session,p.harness,l.run_id FROM thalamus_payer_run_link l
    CROSS JOIN thalamus_payer_record p ON p.attempt_id=l.attempt_id
    CROSS JOIN thalamus_payer_call_identity i ON i.attempt_id=l.attempt_id
    CROSS JOIN usage_event e ON e.event_id=i.event_id AND e.runner='thalamus'
    WHERE l.turn_id=?1 AND NOT EXISTS (
        SELECT 1 FROM thalamus_payer_call_identity oi
        CROSS JOIN thalamus_payer_run_link ol ON ol.attempt_id=oi.attempt_id
        WHERE oi.event_id=e.event_id AND ol.turn_id<>?1
    ) ORDER BY coalesce(e.occurred_at_ms,e.recorded_at_ms),e.event_key,l.attempt_id";

// When Model Runner's own end event didn't reach us, the last segment of the run says
// how it ended.
const LEARNED_END: &str = "SELECT at_ms,terminal FROM run_end_learned WHERE run_id=?1";

// A chat runs one turn at a time. So a turn is over once a turn that started after it on
// the same chat has ended, even if its own end event didn't reach us.
const LATER_TURN_ENDED: &str = "SELECT EXISTS (
    SELECT 1 FROM run_event later INDEXED BY run_event_thalamus_chat
    WHERE later.runner='thalamus' AND later.kind='started' AND later.session_ref=?1
      AND later.at_ms>?2 AND later.turn_id<>?3
      AND EXISTS (SELECT 1 FROM run_event e WHERE e.runner='thalamus' AND e.kind='ended'
                  AND e.turn_id=later.turn_id))";

pub(super) struct End {
    /// `None` if only a later turn shows that this one is over.
    pub at: Option<i64>,
    pub terminal: Option<String>,
    pub error_class: Option<String>,
}

pub(super) struct Atom {
    pub key: Local,
    pub first: i64,
    pub last: i64,
    pub start: Option<i64>,
    pub end: Option<End>,
    pub first_call: Option<i64>,
    pub last_call: Option<i64>,
    pub session_ref: Option<String>,
    pub session: Option<String>,
    pub run_id: Option<String>,
    pub payer_harness: Option<String>,
    pub harnesses: BTreeSet<String>,
}

#[derive(Default)]
pub(super) struct Facts {
    pub run: Option<MemberAttribution>,
    pub session: Option<MemberAttribution>,
    pub payer_ref: Option<String>,
}

impl Facts {
    pub(super) fn job(&self) -> Option<&JobKey> {
        self.run
            .as_ref()
            .and_then(|fact| fact.job.as_ref())
            .or_else(|| self.session.as_ref().and_then(|fact| fact.job.as_ref()))
    }
}

impl Atom {
    pub(super) fn read(conn: &Connection, key: &Local) -> Result<Option<Self>, String> {
        let broca = key.kind == "broca";
        let mut atom = Self {
            key: key.clone(),
            first: i64::MAX,
            last: i64::MIN,
            start: None,
            end: None,
            first_call: None,
            last_call: None,
            session_ref: None,
            session: None,
            run_id: broca.then(|| key.id.clone()),
            payer_harness: None,
            harnesses: BTreeSet::new(),
        };
        let mut events =
            sql(conn.prepare_cached(if broca { BROCA_EVENTS } else { THALAMUS_EVENTS }))?;
        let mut events = sql(events.query([&key.id]))?;
        while let Some(event) = sql(events.next())? {
            let at = sql(event.get(1))?;
            atom.observe(at);
            if sql(event.get_ref(0))? == rusqlite::types::ValueRef::Text(b"started") {
                atom.start.get_or_insert(at);
            } else {
                atom.end = Some(End {
                    at: Some(at),
                    terminal: sql(event.get(2))?,
                    error_class: sql(event.get(3))?,
                });
            }
            if atom.session_ref.is_none() {
                atom.session_ref = sql(event.get(4))?;
            }
            if atom.session.is_none() {
                atom.session = sql(event.get(5))?;
            }
        }
        if atom.end.is_none() {
            atom.end = atom.end_without_event(conn)?;
        }

        let mut calls = sql(conn.prepare_cached(if broca { BROCA_CALLS } else { THALAMUS_CALLS }))?;
        let mut calls = sql(calls.query([&key.id]))?;
        let mut run_ids = BTreeSet::new();
        while let Some(call) = sql(calls.next())? {
            let at = sql(call.get(0))?;
            atom.observe(at);
            atom.first_call.get_or_insert(at);
            atom.last_call = Some(at);
            atom.harnesses.insert(sql(call.get(1))?);
            if atom.session.is_none() {
                atom.session = sql(call.get(2))?;
                atom.payer_harness = sql(call.get(3))?;
            }
            if let Some(run_id) = sql(call.get::<_, Option<String>>(4))? {
                run_ids.insert(run_id);
            }
        }
        if !broca && run_ids.len() == 1 {
            atom.run_id = run_ids.pop_first();
        }
        Ok(
            (atom.start.is_some() || atom.end.is_some() || atom.first_call.is_some())
                .then_some(atom),
        )
    }

    /// How the run ended if its runner's end event is missing here.
    fn end_without_event(&self, conn: &Connection) -> Result<Option<End>, String> {
        let end = |at, terminal| End {
            at,
            terminal,
            error_class: None,
        };
        if self.key.kind == "broca" {
            return opt(conn, LEARNED_END, [&self.key.id], |row| {
                Ok(end(row.get(0)?, row.get(1)?))
            });
        }
        let (Some(start), Some(chat)) = (self.start, &self.session_ref) else {
            return Ok(None);
        };
        let over = sql(sql(conn.prepare_cached(LATER_TURN_ENDED))?
            .query_row(params![chat, start, self.key.id], |row| {
                row.get::<_, bool>(0)
            }))?;
        Ok(over.then(|| end(None, None)))
    }

    fn observe(&mut self, at: i64) {
        self.first = self.first.min(at);
        self.last = self.last.max(at);
    }

    pub(super) fn attribution(
        &self,
        conn: &Connection,
        resolver: &mut Resolver,
        at: i64,
    ) -> Result<Facts, String> {
        let runner = self.key.kind;
        let run = if runner == "broca" {
            resolver.execution_member(conn, MemberSubject::Run(&self.key.id), at)?
        } else {
            None
        };
        let mut session = None;
        let mut payer_ref = None;
        if let Some(name) = self.session_ref.as_deref() {
            session =
                resolver.execution_member(conn, MemberSubject::Session { runner, name }, at)?;
        }
        if session.is_none() {
            if runner == "broca" {
                if let Some(name) = self.session.as_deref() {
                    session = resolver.execution_member(
                        conn,
                        MemberSubject::Session { runner, name },
                        at,
                    )?;
                }
            } else if let Some((host, harness)) =
                self.session.as_deref().zip(self.payer_harness.as_deref())
            {
                let (reference, fact) =
                    resolver.execution_payer_session(conn, harness, host, at)?;
                session = fact;
                payer_ref = Some(reference);
            }
        }
        Ok(Facts {
            run,
            session,
            payer_ref,
        })
    }
}

pub(super) fn opt<T, P: Params>(
    conn: &Connection,
    query: &str,
    params: P,
    read: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Option<T>, String> {
    sql(sql(conn.prepare_cached(query))?
        .query_row(params, read)
        .optional())
}
