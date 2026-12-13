//! Prefrontal's job lifecycle evidence is separate from call attribution.
use super::{aside, named, sql, text, Action, Publisher, Subject};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    Worker,
    Seat,
    Sidekick,
}

impl JobKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::Seat => "seat",
            Self::Sidekick => "sidekick",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct JobKey {
    pub job_kind: JobKind,
    pub id: String,
}

#[derive(Deserialize)]
pub(super) struct Body {
    pub fact_id: String,
    pub(super) subject: JobKey,
    effective_from_ms: i64,
    pub recorded_at_ms: i64,
    supersedes: Option<String>,
    pub started_at_ms: i64,
    pub ended_at_ms: Option<i64>,
    pub status: Option<String>,
    pub title: Option<String>,
    pub alfonso: Option<String>,
    pub parent: Option<Subject>,
    pub workload: String,
    pub task: Option<String>,
    pub project_id: Option<String>,
}

pub(super) fn action(conn: &Connection, id: &str, body: &Value) -> Result<Action, String> {
    let Ok(fact) = serde_json::from_value::<Body>(body.clone()) else {
        return Ok(Action::Aside("malformed_fact"));
    };
    if fact.subject.id.is_empty()
        || fact.alfonso.as_deref() == Some("")
        || fact.project_id.as_deref() == Some("")
        || fact.supersedes.as_deref() == Some(id)
        || fact.parent.as_ref().is_some_and(|parent| {
            parent
                .validate()
                .is_err_and(|reason| reason != "subject_missing_runner")
        })
    {
        return Ok(Action::Aside("malformed_fact"));
    }
    if !named(&fact.workload, 64, false) {
        return Ok(Action::Aside("invalid_workload"));
    }
    if fact
        .task
        .as_deref()
        .is_some_and(|task| !named(task, 128, true))
    {
        return Ok(Action::Aside("invalid_task"));
    }
    if let Some(previous) = &fact.supersedes {
        let invalid = sql(sql(conn.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM job_fact WHERE fact_id=?1 AND (job_kind<>?2 OR job_id<>?3))",
        ))?.query_row(params![previous, fact.subject.job_kind.as_str(), fact.subject.id], |r| r.get::<_, bool>(0)))?;
        if invalid {
            return Ok(Action::Aside("supersedes_other_subject"));
        }
    }
    Ok(Action::Job(Box::new(fact)))
}

pub(super) fn insert(
    conn: &Connection,
    fact: &Body,
    body: &Value,
    now: i64,
    changes: &mut crate::execution::Changes,
) -> Result<(), String> {
    changes.job(&fact.subject);
    let kind = fact.subject.job_kind.as_str();
    sql(sql(conn.prepare_cached(
        "INSERT INTO job_fact(fact_id,job_kind,job_id,body,effective_from_ms,recorded_at_ms,supersedes)
         VALUES (?1,?2,?3,?4,?5,?6,?7)",
    ))?.execute(params![fact.fact_id, kind, fact.subject.id, text(body)?, fact.effective_from_ms, fact.recorded_at_ms, fact.supersedes]))?;
    // A correction may arrive before its predecessor. Keep both facts but
    // set the correction aside if the predecessor proves it had another job.
    let mut statement = sql(conn.prepare_cached(
        "SELECT body FROM job_fact WHERE supersedes=?1 AND (job_kind<>?2 OR job_id<>?3)",
    ))?;
    let claims = sql(
        statement.query_map(params![fact.fact_id, kind, fact.subject.id], |row| {
            row.get::<_, String>(0)
        }),
    )?;
    for claim in claims {
        let body: Value = serde_json::from_str(&sql(claim)?).map_err(|error| error.to_string())?;
        let invalid: Body =
            serde_json::from_value(body.clone()).map_err(|error| error.to_string())?;
        changes.job(&invalid.subject);
        aside(
            conn,
            Publisher::Prefrontal,
            &body,
            "supersedes_other_subject",
            now,
        )?;
    }
    Ok(())
}

pub(super) fn head(conn: &Connection, key: &JobKey) -> Result<Option<Body>, String> {
    let mut statement = sql(conn.prepare_cached(
        "SELECT f.body FROM job_fact f WHERE f.job_kind=?1 AND f.job_id=?2
           AND NOT EXISTS (SELECT 1 FROM job_fact p WHERE p.fact_id=f.supersedes
                           AND (p.job_kind<>f.job_kind OR p.job_id<>f.job_id))
           AND NOT EXISTS (SELECT 1 FROM job_fact n WHERE n.supersedes=f.fact_id
                           AND n.job_kind=f.job_kind AND n.job_id=f.job_id)
         ORDER BY f.recorded_at_ms DESC,f.effective_from_ms DESC,f.fact_id DESC LIMIT 1",
    ))?;
    sql(statement
        .query_row(params![key.job_kind.as_str(), key.id], |r| {
            r.get::<_, String>(0)
        })
        .optional())?
    .map(|body| serde_json::from_str(&body).map_err(|error| error.to_string()))
    .transpose()
}

pub(super) fn last_activity(conn: &Connection, key: &JobKey) -> Result<i64, String> {
    sql(sql(conn.prepare_cached(
        "SELECT max(f.recorded_at_ms) FROM job_fact f WHERE f.job_kind=?1 AND f.job_id=?2
           AND NOT EXISTS (SELECT 1 FROM job_fact p WHERE p.fact_id=f.supersedes
                           AND (p.job_kind<>f.job_kind OR p.job_id<>f.job_id))",
    ))?
    .query_row(params![key.job_kind.as_str(), key.id], |r| r.get(0)))
}

pub(super) fn member_link(conn: &Connection, fact_id: &str) -> Result<Option<JobKey>, String> {
    let mut statement = sql(
        conn.prepare_cached("SELECT body FROM attribution_fact WHERE fact_id=?1 AND publisher=?2")
    )?;
    let body = sql(statement
        .query_row(params![fact_id, Publisher::Prefrontal.key()], |r| {
            r.get::<_, String>(0)
        })
        .optional())?;
    let Some(body) = body else { return Ok(None) };
    let body: Value = serde_json::from_str(&body).map_err(|error| error.to_string())?;
    // Old readers stored the whole body even though they did not use this
    // field. Read it here without rewriting any immutable attribution fact.
    #[derive(Deserialize)]
    struct Link {
        kind: JobKind,
        id: String,
    }
    Ok(serde_json::from_value::<Link>(body["job"].clone())
        .ok()
        .filter(|link| !link.id.is_empty())
        .map(|link| JobKey {
            job_kind: link.kind,
            id: link.id,
        }))
}

#[cfg(test)]
mod tests;
