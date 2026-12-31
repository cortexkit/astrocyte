use super::*;
use crate::execution::status::TERMINALS;
use crate::store::read_sql_integer;
use std::fmt::Write as _;

#[cfg(test)]
mod bench;

const KEY_LOOKUP: &str = "execution_local_id k CROSS JOIN execution e ON e.execution_id=k.local_id";
const LIST_LOOKUP: &str =
    "execution e CROSS JOIN execution_local_id k ON k.local_id=e.execution_id";
const START_LOOKUP: &str =
    "execution_start k CROSS JOIN execution e ON e.execution_id=k.execution_id";

fn running_sql(run_cutoff: u8, job_cutoff: u8) -> String {
    let runs = GoverningInput::Runs;
    let jobs = GoverningInput::Prefrontal;
    format!(
        "(CASE e.governing_input
        WHEN (SELECT value_id FROM summary_value WHERE value='{}')
        THEN e.start_source=(SELECT value_id FROM summary_value WHERE value='{}') AND e.last_activity_ms>=?{run_cutoff}
        WHEN (SELECT value_id FROM summary_value WHERE value='{}')
        THEN e.start_source=(SELECT value_id FROM summary_value WHERE value='{}') AND e.last_activity_ms>=?{job_cutoff}
        ELSE 0 END) IS TRUE",
        runs.as_str(),
        runs.required_start(),
        jobs.as_str(),
        jobs.required_start()
    )
}

fn status_sql(running: &str) -> String {
    let mut sql = format!(
        "CASE WHEN NOT e.ended THEN CASE WHEN {running} THEN '{}' ELSE '{}' END",
        Status::Running.as_str(),
        Status::Unknown.as_str()
    );
    for (input, status, words) in TERMINALS {
        sql.push_str(" WHEN ");
        if let Some(input) = input {
            write!(
                sql,
                "e.governing_input=(SELECT value_id FROM summary_value WHERE value='{}') AND ",
                input.as_str()
            )
            .unwrap();
        }
        write!(
            sql,
            "e.terminal IN (SELECT value_id FROM summary_value WHERE value IN ('{}')) THEN '{}'",
            words.join("','"),
            status.as_str()
        )
        .unwrap();
    }
    write!(
        sql,
        " ELSE '{}' END",
        Status::CompletedUnclassified.as_str()
    )
    .unwrap();
    sql
}

pub(super) struct Query {
    filter: String,
    owner_filter: String,
    status: String,
    /// Walk the runs by their start time instead of sorting the matching ones.
    by_start: bool,
    pub(super) params: Vec<Value>,
}

pub(super) struct PageAfter<'a> {
    pub sort_start_ms: i64,
    pub kind: &'a str,
    pub id: &'a str,
    pub includes_equal: bool,
}

impl<'a> From<&'a Cursor> for PageAfter<'a> {
    fn from(cursor: &'a Cursor) -> Self {
        let (kind, id) = cursor.key.storage_parts();
        Self {
            sort_start_ms: cursor.sort_start_ms,
            kind,
            id,
            includes_equal: false,
        }
    }
}

impl Query {
    pub(super) fn new(
        request: &RangeRequest<'_>,
        clock: StatusSnapshot,
        now: i64,
    ) -> Result<Self, ReportError> {
        let runs = clock.first_running_activity_ms(GoverningInput::Runs);
        let jobs = clock.first_running_activity_ms(GoverningInput::Prefrontal);
        let first = runs.into_iter().chain(jobs).fold(request.from_ms, i64::min);
        let mut params = vec![
            request.from_ms.into(),
            request.to_ms.into(),
            now.into(),
            runs.map_or(Value::Null, Value::Integer),
            jobs.map_or(Value::Null, Value::Integer),
            first.into(),
            request
                .filters
                .status
                .as_ref()
                .map(json_text)
                .transpose()?
                .map_or(Value::Null, Value::Text),
        ];
        let running = running_sql(4, 5);
        let status = status_sql(&running);
        let mut filter = format!("WHERE e.last_activity_ms>=?6
            AND min(e.sort_start_ms,coalesce(e.started_at_ms,e.sort_start_ms),coalesce(e.first_call_ms,e.sort_start_ms))<?2
            AND (CASE WHEN e.ended THEN coalesce(max(e.ended_at_ms,e.last_call_ms),e.ended_at_ms,e.last_call_ms,e.last_activity_ms)
                 WHEN {running} THEN ?3 ELSE e.last_activity_ms END >= ?1");
        if now < request.from_ms {
            // A future-dated call can match even though a running span stops at now.
            filter.push_str(&format!(
                " OR (NOT e.ended AND {running} AND e.last_call_ms>=?1 AND (
                e.last_call_ms<?2 OR (e.first_call_ms>=?1 AND e.first_call_ms<?2) OR EXISTS (
                    SELECT 1 FROM execution_atom a CROSS JOIN execution_local_id k ON k.local_id=a.atom_id
                    CROSS JOIN execution_call_atom c
                    WHERE a.execution_id=e.execution_id AND c.atom=k.kind||':'||k.name
                    AND c.occurred_at_ms>=?1 AND c.occurred_at_ms<?2)))"
            ));
        }
        let mut owner_filter =
            format!("(?7 IS NULL OR {status} IN (SELECT value FROM json_each(?7)))");
        request.filters.sql(&mut owner_filter, &mut params)?;
        write!(filter, ") AND {owner_filter}").unwrap();
        Ok(Self {
            filter,
            owner_filter,
            status,
            by_start: request.filters.dense(),
            params,
        })
    }

    pub(super) fn matched(&self) -> String {
        // The caller already has an in-range call or hour cell for the owner.
        // Only the execution's attribution, status and runner filters remain.
        format!(
            "SELECT e.execution_id FROM execution e WHERE {}",
            self.owner_filter
        )
    }

    pub(super) fn matched_activity(&self) -> String {
        // The extra bounds only prune owners for which a call in the clipped
        // hours is impossible. A late billed call extends both activity and
        // the first/last call coordinates, independently of the recorded end.
        format!("SELECT e.execution_id FROM execution e INDEXED BY execution_range_activity
            WHERE {} AND e.last_activity_ms>=?
            AND min(e.sort_start_ms,coalesce(e.started_at_ms,e.sort_start_ms),coalesce(e.first_call_ms,e.sort_start_ms))<?",
            self.owner_filter)
    }

    pub(super) fn count(&self, conn: &Connection) -> Result<Count, ReportError> {
        let status = &self.status;
        super::measure("selection_count", || {
            Ok(conn
            .prepare_cached(&format!(
                "SELECT count(*),coalesce(sum(({status})='running'),0),
             coalesce(sum(({status})='unknown'),0) FROM execution e INDEXED BY execution_range_activity {}",
                self.filter
            ))?
            .query_row(rusqlite::params_from_iter(&self.params), |row| {
                Ok(Count {
                    executions: read_sql_integer(row, 0)?,
                    running: read_sql_integer(row, 1)?,
                    unknown: read_sql_integer(row, 2)?,
                })
            })?)
        })
    }

    pub(super) fn select(
        &self,
        conn: &Connection,
        after: Option<PageAfter<'_>>,
        n: usize,
    ) -> Result<Vec<Candidate>, ReportError> {
        let (sql, params) = self.page_sql(after, n)?;
        let mut stmt = conn.prepare_cached(&sql)?;
        let mut rows = stmt.query(rusqlite::params_from_iter(params))?;
        let mut candidates = Vec::new();
        while let Some(row) = rows.next()? {
            candidates.push(candidate(row)?);
        }
        Ok(candidates)
    }

    fn page_sql(
        &self,
        after: Option<PageAfter<'_>>,
        n: usize,
    ) -> Result<(String, Vec<Value>), ReportError> {
        let mut params = self.params.clone();
        let (from, sort) = if self.by_start {
            (START_LOOKUP, "k.sort_start_ms")
        } else {
            (LIST_LOOKUP, "e.sort_start_ms")
        };
        let mut sql = format!("{} {}", candidate_sql(&self.status, from), self.filter);
        if let Some(after) = after {
            if !self.by_start {
                // Only the timestamp bound can seek an index before joining the key.
                sql.push_str(" AND e.sort_start_ms<=?");
                params.push(after.sort_start_ms.into());
            }
            let op = if after.includes_equal { "<=" } else { "<" };
            write!(sql, " AND ({sort},k.kind,k.name){op}(?,?,?)").unwrap();
            params.extend([
                after.sort_start_ms.into(),
                Value::Text(after.kind.into()),
                Value::Text(after.id.into()),
            ]);
        }
        // Local IDs reflect insertion order, not the public key's tie-break.
        write!(sql, " ORDER BY {sort} DESC,k.kind DESC,k.name DESC LIMIT ?").unwrap();
        params.push(
            i64::try_from(n + 1)
                .map_err(|_| ReportError::Arithmetic)?
                .into(),
        );
        Ok((sql, params))
    }

    pub(super) fn lookup(
        &self,
        conn: &Connection,
        id: &Identity,
    ) -> Result<Option<Candidate>, ReportError> {
        let (kind, id) = id.storage_parts();
        let mut stmt = conn.prepare_cached(&format!(
            "{} {} AND (k.kind,k.name)=(?,?)",
            candidate_sql(&self.status, KEY_LOOKUP),
            self.filter
        ))?;
        let mut rows = stmt.query(rusqlite::params_from_iter(
            self.params
                .iter()
                .map(|value| value as &dyn rusqlite::ToSql)
                .chain([&kind as &dyn rusqlite::ToSql, &id]),
        ))?;
        rows.next()?.map(candidate).transpose()
    }
}

fn candidate_sql(status: &str, from: &str) -> String {
    let columns = [
        "start_source",
        "terminal",
        "alfonso",
        "parent_alfonso",
        "workload",
        "task",
        "project_id",
        "workspace",
    ]
    .map(|column| format!("(SELECT value FROM summary_value WHERE value_id=e.{column})"));
    let [start, terminal, alfonso, parent, workload, task, project, workspace] = columns;
    format!("SELECT k.kind,k.name,e.sort_start_ms,e.started_at_ms,{start},e.ended_at_ms,
        {status},{terminal},e.error_class,e.title,{alfonso},{parent},{workload},{task},{project},{workspace}
        FROM {from}")
}

pub(super) fn lookup_whole(
    conn: &Connection,
    id: &Identity,
    clock: StatusSnapshot,
) -> Result<Option<Candidate>, ReportError> {
    let (kind, id) = id.storage_parts();
    let status = status_sql(&running_sql(3, 4));
    let mut stmt = conn.prepare_cached(&format!(
        "{} WHERE (k.kind,k.name)=(?1,?2)",
        candidate_sql(&status, KEY_LOOKUP)
    ))?;
    let mut rows = stmt.query(params![
        kind,
        id,
        clock.first_running_activity_ms(GoverningInput::Runs),
        clock.first_running_activity_ms(GoverningInput::Prefrontal)
    ])?;
    rows.next()?.map(candidate).transpose()
}

fn candidate(row: &rusqlite::Row<'_>) -> Result<Candidate, ReportError> {
    let status = match row.get::<_, String>(6)?.as_str() {
        "running" => Status::Running,
        "unknown" => Status::Unknown,
        "succeeded" => Status::Succeeded,
        "stopped" => Status::Stopped,
        "failed" => Status::Failed,
        "completed_unclassified" => Status::CompletedUnclassified,
        _ => return Err(ReportError::Integrity("invalid derived execution status")),
    };
    Ok(Candidate {
        identity: identity((row.get(0)?, row.get(1)?))?,
        sort_start_ms: row.get(2)?,
        started_at_ms: row.get(3)?,
        start_source: row.get(4)?,
        ended_at_ms: row.get(5)?,
        status,
        terminal: row.get(7)?,
        error_class: row.get(8)?,
        title: row.get(9)?,
        attribution: Attribution {
            alfonso: row.get(10)?,
            parent_alfonso: row.get(11)?,
            workload: row.get(12)?,
            task: row.get(13)?,
            project_id: row.get(14)?,
            workspace: row.get(15)?,
            device: None,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_v2_sql_status_matches_scalar_derivation() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE summary_value(value_id INTEGER PRIMARY KEY, value TEXT UNIQUE)",
        )
        .unwrap();
        let intern = |text| crate::report::hourly::intern_summary_value(&conn, text).unwrap();
        let status = status_sql(&running_sql(4, 5));
        let mut stmt = conn
            .prepare(&format!(
                "WITH e AS (SELECT ?1 AS governing_input,?2 AS start_source,
            ?3 AS ended,?6 AS terminal,?7 AS last_activity_ms) SELECT {status} FROM e"
            ))
            .unwrap();
        let words = TERMINALS
            .iter()
            .flat_map(|(_, _, words)| words.iter().copied().map(Some))
            .chain([Some("unrecognized"), None]);
        for terminal in words {
            for input in [GoverningInput::Runs, GoverningInput::Prefrontal] {
                for start_source in ["runner", "job", "first_call", "unknown"] {
                    for ended in [false, true] {
                        for clock in [
                            StatusSnapshot::default(),
                            StatusSnapshot::new(8_000_000, true, false),
                            StatusSnapshot::new(8_000_000, false, true),
                        ] {
                            for activity in [800_000, 800_001] {
                                let actual: String = stmt
                                    .query_row(
                                        params![
                                            intern(input.as_str()),
                                            intern(start_source),
                                            ended,
                                            clock.first_running_activity_ms(GoverningInput::Runs),
                                            clock.first_running_activity_ms(
                                                GoverningInput::Prefrontal
                                            ),
                                            terminal.map(intern),
                                            activity
                                        ],
                                        |row| row.get(0),
                                    )
                                    .unwrap();
                                assert_eq!(
                                    actual,
                                    clock
                                        .derive(input, start_source, ended, terminal, activity)
                                        .as_str()
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}
