//! Runs v2 keyset reads. One transaction spans the projection and ledger reads.
use super::{
    replaces, retired_since, revision, GoverningInput, Identity, Key, Status, StatusSnapshot,
};
use crate::report::hourly::valuation::execution::Valuer;
use crate::{
    attribution::Attribution,
    fleet_runs::Retired,
    report::ReportError,
    runs::{self, Error},
};
use billed::Billed;
use chrono_tz::Tz;
use rusqlite::{params, types::Value, Connection};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod amounts;
mod billed;
mod detail;
mod references;
mod refresh;
mod selection;
mod share;
pub use amounts::{Figures, Totals};
pub use detail::{
    detail, shared_detail, shared_detail_with_hits, DetailReply, DetailRequest, DetailView,
    WholePricing,
};
pub use refresh::{rows, RowsReply, RowsRequest, TotalsCache};
pub use share::{runs_part, runs_part_with_hits, RunsPartHits};

/// Store-scoped material for caching totals. The caller also keys on the
/// requested range, filters and inclusion of unmanaged calls.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct TotalsCacheStamp {
    pub revision: i64,
    pub figure_watermark: i64,
    pub status: StatusSnapshot,
    pub fee_day: i64,
}

/// Read inside the same snapshot used for a Runs reply.
pub fn totals_cache_stamp(
    conn: &Connection,
    status: StatusSnapshot,
    now_ms: i64,
) -> Result<TotalsCacheStamp, ReportError> {
    Ok(TotalsCacheStamp {
        revision: revision(conn)
            .map_err(|_| ReportError::Integrity("cannot read execution revision"))?,
        figure_watermark: conn.query_row(
            "SELECT watermark FROM runs_figure_state WHERE id=1",
            [],
            |row| row.get(0),
        )?,
        status,
        fee_day: now_ms.div_euclid(crate::report::hourly::valuation::fees::DAY_MS),
    })
}

#[cfg(test)]
pub(crate) mod profile;
#[cfg(test)]
use profile::measure;

#[cfg(not(test))]
fn measure<T>(_name: &str, run: impl FnOnce() -> T) -> T {
    run()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListRequest {
    pub v: u32,
    pub from_ms: i64,
    pub to_ms: i64,
    #[serde(default, rename = "where")]
    pub filters: Filters,
    #[serde(default)]
    pub include_unmanaged: bool,
    pub limit: Option<u32>,
    pub after: Option<String>,
}

#[derive(Clone, Copy)]
struct RangeRequest<'a> {
    from_ms: i64,
    to_ms: i64,
    filters: &'a Filters,
    include_unmanaged: bool,
}

impl RangeRequest<'_> {
    fn bounds(&self) -> (i64, i64) {
        (self.from_ms, self.to_ms)
    }

    fn digest(&self, operation: &str) -> Result<String, ReportError> {
        Ok(hex::encode(Sha256::digest(encode(&(
            operation,
            self.from_ms,
            self.to_ms,
            self.filters,
            self.include_unmanaged,
        ))?)))
    }
}

impl<'a> From<&'a ListRequest> for RangeRequest<'a> {
    fn from(request: &'a ListRequest) -> Self {
        Self {
            from_ms: request.from_ms,
            to_ms: request.to_ms,
            filters: &request.filters,
            include_unmanaged: request.include_unmanaged,
        }
    }
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Filters {
    #[serde(deserialize_with = "present")]
    workspace: Option<Vec<Option<String>>>,
    #[serde(deserialize_with = "present")]
    project_id: Option<Vec<Option<String>>>,
    #[serde(deserialize_with = "present")]
    alfonso: Option<Vec<Option<String>>>,
    #[serde(deserialize_with = "present")]
    status: Option<Vec<Status>>,
    #[serde(deserialize_with = "present")]
    work: Option<Vec<Work>>,
    #[serde(deserialize_with = "present")]
    runner: Option<Vec<Runner>>,
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Work {
    workload: String,
    #[serde(default, deserialize_with = "present")]
    task: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Runner {
    runner: RunnerKind,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    harness: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum RunnerKind {
    Broca,
    Thalamus,
}

impl RunnerKind {
    fn stored(value: &str) -> Result<Self, ReportError> {
        match value {
            "broca" => Ok(Self::Broca),
            "thalamus" => Ok(Self::Thalamus),
            _ => Err(ReportError::Integrity("invalid execution runner")),
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum Transcript {
    Run(RunTranscript),
    Job { runs: Vec<RunTranscript> },
    Unavailable { unavailable: &'static str },
}

#[derive(Debug, Serialize)]
#[serde(tag = "runner", rename_all = "snake_case")]
enum RunTranscript {
    Broca {
        run_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        session_ref: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        session: Option<String>,
        #[serde(flatten)]
        references: references::References,
    },
    Thalamus {
        #[serde(skip_serializing_if = "Option::is_none")]
        session_ref: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        host_session: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        host_harness: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        run_id: Option<String>,
        #[serde(flatten)]
        references: references::References,
    },
}

#[derive(Debug, Serialize)]
pub struct Row {
    pub key: Key,
    pub sort_start_ms: i64,
    #[serde(flatten)]
    timing: RowTiming,
    pub status: Status,
    #[serde(flatten)]
    metadata: RowMetadata,
    models: Vec<Model<Figures>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    range: Option<Figures>,
    whole: Figures,
}

#[derive(Debug, Serialize)]
struct RowTiming {
    #[serde(skip_serializing_if = "Option::is_none")]
    started_at_ms: Option<i64>,
    start_source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    ended_at_ms: Option<i64>,
}

#[derive(Debug, Serialize)]
struct RowMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    terminal: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    alfonso: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_alfonso: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    workload: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    task: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    workspace: Option<String>,
    runners: Vec<Runner>,
    transcript: Transcript,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    replaces: Vec<Key>,
    #[serde(skip_serializing_if = "Option::is_none")]
    no_calls: Option<bool>,
}

struct RowHeader {
    key: Key,
    sort_start_ms: i64,
    timing: RowTiming,
    status: Status,
    metadata: RowMetadata,
}

#[derive(Debug, Serialize)]
struct Model<F> {
    provider: Option<String>,
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    range: Option<F>,
    whole: F,
}

#[derive(Debug, Serialize)]
pub struct ListReply {
    pub v: u32,
    pub revision: i64,
    pub rows: Vec<Row>,
    retired: Vec<Retired>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
    pub totals: Totals,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    sort_start_ms: i64,
    key: Identity,
    revision: i64,
    digest: String,
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, ReportError> {
    serde_json::to_vec(value).map_err(|_| ReportError::Integrity("cannot encode runs list"))
}

type LocalPair = (String, String);

fn key(computer: &str, identity: Identity) -> Key {
    Key {
        computer: computer.into(),
        identity,
    }
}

fn identity((kind, id): LocalPair) -> Result<Identity, ReportError> {
    Identity::from_storage(&kind, id).map_err(|_| ReportError::Integrity("invalid execution key"))
}

impl Filters {
    fn ungrouped(&self, a: &Attribution) -> bool {
        [
            (&self.workspace, &a.workspace),
            (&self.project_id, &a.project_id),
            (&self.alfonso, &a.alfonso),
        ]
        .into_iter()
        .all(|(filter, name)| filter.as_ref().is_none_or(|values| values.contains(name)))
            && self.work.as_ref().is_none_or(|work| {
                work.iter().any(|entry| {
                    a.workload.as_ref() == Some(&entry.workload)
                        && entry
                            .task
                            .as_ref()
                            .is_none_or(|task| a.task.as_ref() == Some(task))
                })
            })
    }

    fn executions_only(&self) -> bool {
        self.status.is_some() || self.runner.is_some()
    }

    fn is_empty(&self) -> bool {
        self.runner.is_none() && self.dense()
    }

    /// Whether a page fills up after few runs. That's so without filters and with a
    /// runner, because each runner has many. The other filters can match few runs.
    fn dense(&self) -> bool {
        self.status.is_none()
            && self.workspace.is_none()
            && self.project_id.is_none()
            && self.alfonso.is_none()
            && self.work.is_none()
    }

    fn sql(&self, query: &mut String, bindings: &mut Vec<Value>) -> Result<(), ReportError> {
        for (field, values) in [
            ("workspace", &self.workspace),
            ("project_id", &self.project_id),
            ("alfonso", &self.alfonso),
        ] {
            let Some(values) = values else { continue };
            if let [value] = values.as_slice() {
                if let Some(value) = value {
                    query.push_str(&format!(
                        " AND e.{field}=(SELECT value_id FROM summary_value WHERE value=?)"
                    ));
                    bindings.push(Value::Text(value.clone()));
                } else {
                    query.push_str(&format!(" AND e.{field} IS NULL"));
                }
                continue;
            }
            query.push_str(&format!(
                " AND (e.{field} IN (SELECT d.value_id FROM json_each(?) j
                    CROSS JOIN summary_value d ON d.value=j.value)"
            ));
            bindings.push(Value::Text(json_text(values)?));
            if values.contains(&None) {
                query.push_str(&format!(" OR e.{field} IS NULL"));
            }
            query.push(')');
        }
        // Resolve the requested names once per statement, not once per execution.
        if let Some(work) = &self.work {
            query.push_str(
                " AND (e.workload IN (SELECT d.value_id FROM json_each(?) w
                    CROSS JOIN summary_value d ON d.value=json_extract(w.value,'$.workload')
                    WHERE json_extract(w.value,'$.task') IS NULL)
                OR EXISTS (SELECT 1 FROM execution_task t WHERE t.execution_id=e.execution_id
                    AND (t.workload,t.task) IN (SELECT d.value_id,s.value_id FROM json_each(?) w
                        CROSS JOIN summary_value d ON d.value=json_extract(w.value,'$.workload')
                        CROSS JOIN summary_value s ON s.value=json_extract(w.value,'$.task'))))",
            );
            let work = Value::Text(json_text(work)?);
            bindings.extend([work.clone(), work]);
        }
        if let Some(runners) = &self.runner {
            query.push_str(
                " AND EXISTS (SELECT 1 FROM execution_runner r WHERE r.execution_id=e.execution_id
                AND (r.runner IN (SELECT d.value_id FROM json_each(?) f
                        CROSS JOIN summary_value d ON d.value=json_extract(f.value,'$.runner')
                        WHERE json_extract(f.value,'$.harness') IS NULL)
                    OR (r.runner,r.harness) IN (SELECT d.value_id,h.value_id FROM json_each(?) f
                        CROSS JOIN summary_value d ON d.value=json_extract(f.value,'$.runner')
                        CROSS JOIN summary_value h ON h.value=json_extract(f.value,'$.harness')
                        WHERE h.value<>'')))",
            );
            let runners = Value::Text(json_text(runners)?);
            bindings.extend([runners.clone(), runners]);
        }
        Ok(())
    }
}

fn json_text(value: &impl Serialize) -> Result<String, ReportError> {
    serde_json::to_string(value)
        .map_err(|_| ReportError::Integrity("cannot encode runs list query"))
}

struct Candidate {
    identity: Identity,
    sort_start_ms: i64,
    started_at_ms: Option<i64>,
    start_source: String,
    ended_at_ms: Option<i64>,
    status: Status,
    terminal: Option<String>,
    error_class: Option<String>,
    title: Option<String>,
    attribution: Attribution,
}

#[derive(Default)]
struct Count {
    executions: u64,
    running: u64,
    unknown: u64,
}

fn runners(conn: &Connection, (kind, id): (&str, &str)) -> Result<Vec<Runner>, ReportError> {
    let mut stmt = conn.prepare_cached(
        "SELECT d.value,nullif(h.value,'')
        FROM execution_local_id k CROSS JOIN execution_runner r ON r.execution_id=k.local_id
        CROSS JOIN summary_value d ON d.value_id=r.runner
        CROSS JOIN summary_value h ON h.value_id=r.harness
        WHERE (k.kind,k.name)=(?1,?2) ORDER BY d.value,h.value",
    )?;
    let mut rows = stmt.query(params![kind, id])?;
    let mut result = Vec::new();
    while let Some(row) = rows.next()? {
        result.push(Runner {
            runner: RunnerKind::stored(&row.get::<_, String>(0)?)?,
            harness: row.get(1)?,
        });
    }
    Ok(result)
}

fn transcript(
    conn: &Connection,
    identity: &Identity,
    with_references: bool,
) -> Result<Transcript, ReportError> {
    let (kind, id) = identity.storage_parts();
    let mut stmt = conn.prepare_cached(
        "SELECT k.kind,k.name,a.session_ref,a.session,a.run_id,a.payer_harness
        FROM execution_local_id owner CROSS JOIN execution_atom a ON a.execution_id=owner.local_id
        CROSS JOIN execution_local_id k ON k.local_id=a.atom_id
        WHERE (owner.kind,owner.name)=(?1,?2) ORDER BY k.kind,k.name",
    )?;
    let mut rows = stmt.query(params![kind, id])?;
    let mut runs = Vec::new();
    while let Some(row) = rows.next()? {
        let session_ref = row.get(2)?;
        let session = row.get(3)?;
        let runner = RunnerKind::stored(&row.get::<_, String>(0)?)?;
        let atom_id: String = row.get(1)?;
        let references = if with_references {
            references::References::read(conn, &runner, &atom_id)?
        } else {
            references::References::default()
        };
        runs.push(match runner {
            RunnerKind::Broca => RunTranscript::Broca {
                run_id: atom_id,
                session_ref,
                session,
                references,
            },
            RunnerKind::Thalamus => {
                // Emit the host pair together; an older atom may have only the session.
                let (host_session, host_harness) = session.zip(row.get(5)?).unzip();
                RunTranscript::Thalamus {
                    session_ref,
                    host_session,
                    host_harness,
                    run_id: row.get(4)?,
                    references,
                }
            }
        });
    }
    Ok(if runs.is_empty() {
        Transcript::Unavailable {
            unavailable: "no_runs",
        }
    } else if matches!(identity, Identity::Job(_)) {
        Transcript::Job { runs }
    } else {
        Transcript::Run(runs.pop().expect("checked nonempty"))
    })
}

fn retired(
    conn: &Connection,
    computer: &str,
    first_revision: i64,
) -> Result<Vec<Retired>, ReportError> {
    Ok(retired_since(conn, first_revision)
        .map_err(|_| ReportError::Integrity("cannot read retired execution keys"))?
        .into_iter()
        .map(|retired| Retired {
            key: key(computer, retired.key),
            replaced_by: retired.replaced_by.map(|id| key(computer, id)),
        })
        .collect())
}

impl Candidate {
    fn header(
        self,
        conn: &Connection,
        computer: &str,
        no_calls: Option<bool>,
        with_references: bool,
    ) -> Result<RowHeader, ReportError> {
        let replaces = match &self.identity {
            Identity::Job(job) => replaces(conn, job)
                .map_err(|_| ReportError::Integrity("cannot read execution replacements"))?
                .into_iter()
                .map(|id| key(computer, id))
                .collect(),
            Identity::Run(_) => Vec::new(),
        };
        let runners = runners(conn, self.identity.storage_parts())?;
        let transcript = transcript(conn, &self.identity, with_references)?;
        Ok(RowHeader {
            key: key(computer, self.identity),
            sort_start_ms: self.sort_start_ms,
            timing: RowTiming {
                started_at_ms: self.started_at_ms,
                start_source: self.start_source,
                ended_at_ms: self.ended_at_ms,
            },
            status: self.status,
            metadata: RowMetadata {
                terminal: self.terminal,
                error_class: self.error_class,
                title: self.title,
                alfonso: self.attribution.alfonso,
                parent_alfonso: self.attribution.parent_alfonso,
                workload: self.attribution.workload,
                task: self.attribution.task,
                project_id: self.attribution.project_id,
                workspace: self.attribution.workspace,
                runners,
                transcript,
                replaces,
                no_calls,
            },
        })
    }

    fn render(
        self,
        conn: &Connection,
        computer: &str,
        amounts: amounts::RowAmounts<Figures>,
        with_references: bool,
    ) -> Result<Row, ReportError> {
        let RowHeader {
            key,
            sort_start_ms,
            timing,
            status,
            metadata,
        } = self.header(conn, computer, amounts.no_calls, with_references)?;
        Ok(Row {
            key,
            sort_start_ms,
            timing,
            status,
            metadata,
            models: amounts.models,
            range: amounts.range,
            whole: amounts.whole,
        })
    }
}

/// List current rows and report retirements since the first page of the walk.
/// The caller supplies the same read transaction for every query on this page, and the
/// time zone whose days and months the keys' allowances follow.
pub fn list(
    conn: &Connection,
    request: &ListRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    zone: Tz,
) -> Result<ListReply, Error> {
    list_inner(conn, request, computer, clock, now_ms, zone, None)
}

/// List rows while keeping the filtered totals available for a visible-row refresh.
pub fn list_cached(
    conn: &Connection,
    request: &ListRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    zone: Tz,
    cache: &TotalsCache,
) -> Result<ListReply, Error> {
    list_inner(conn, request, computer, clock, now_ms, zone, Some(cache))
}

fn list_inner(
    conn: &Connection,
    request: &ListRequest,
    computer: Option<&str>,
    clock: StatusSnapshot,
    now_ms: i64,
    zone: Tz,
    cache: Option<&TotalsCache>,
) -> Result<ListReply, Error> {
    if request.v != 2 {
        return Err(Error::Refusal("invalid_request"));
    }
    runs::check_list_range(request.from_ms, request.to_ms)?;
    let n = runs::limit(request.limit, 50, 200)?;
    let range = RangeRequest::from(request);
    let digest = range.digest("usage.runs.list/v2")?;
    let after: Option<Cursor> = request.after.as_deref().map(runs::decode).transpose()?;
    let revision =
        revision(conn).map_err(|_| ReportError::Integrity("cannot read execution revision"))?;
    if after
        .as_ref()
        .is_some_and(|c| c.digest != digest || !(0..=revision).contains(&c.revision))
    {
        return Err(Error::Refusal("invalid_request"));
    }
    let computer = computer.ok_or(ReportError::Integrity("daemon machine ID unavailable"))?;
    let first_revision = after.as_ref().map_or(revision, |c| c.revision);
    let query = selection::Query::new(&range, clock, now_ms)?;
    let candidates = measure("selection", || {
        query.select(conn, after.as_ref().map(Into::into), n)
    })?;
    let mut valuer = Valuer::new(conn, now_ms)?;
    let figures = refresh::range_figures(conn, &mut valuer, &range, &query, clock, zone, cache)?;
    let mut billed = figures.billed.clone();
    let mut rows = Vec::new();
    let more = candidates.len() > n;
    for candidate in candidates.into_iter().take(n) {
        let values = measure("row_figures", || {
            amounts::row(
                conn,
                &mut valuer,
                &candidate.identity,
                Some((range.bounds(), &figures.allocation)),
                &mut billed,
                None,
            )
        })?;
        rows.push(measure("row_metadata", || {
            candidate.render(conn, computer, values, false)
        })?);
    }
    let next = rows
        .last()
        .filter(|_| more)
        .map(|row| {
            encode(&Cursor {
                sort_start_ms: row.sort_start_ms,
                key: row.key.identity.clone(),
                revision: first_revision,
                digest,
            })
            .map(hex::encode)
        })
        .transpose()?;
    Ok(ListReply {
        v: 2,
        revision,
        rows,
        retired: retired(conn, computer, first_revision)?,
        next,
        totals: figures.totals.clone(),
    })
}
