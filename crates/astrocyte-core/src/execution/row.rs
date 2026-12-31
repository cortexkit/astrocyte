use super::{evidence::opt, local_id, members, sql, Atom, GoverningInput, Local, Revision};
use crate::store::execute_cached;
use crate::{
    attribution::{Attribution, JobAttribution, Resolver},
    report::hourly::intern_summary_value,
};
use rusqlite::{params, Connection};
use std::collections::{BTreeMap, BTreeSet};

const WRITE_ROW: &str = "INSERT INTO execution VALUES (
    ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19
) ON CONFLICT(execution_id) DO UPDATE SET
    started_at_ms=?3,start_source=?4,ended_at_ms=?5,terminal=?6,error_class=?7,
    last_activity_ms=?8,ended=?9,governing_input=?10,first_call_ms=?11,last_call_ms=?12,
    title=?13,alfonso=?14,parent_alfonso=?15,workload=?16,task=?17,project_id=?18,workspace=?19
WHERE (started_at_ms,start_source,ended_at_ms,terminal,error_class,last_activity_ms,ended,
    governing_input,first_call_ms,last_call_ms,title,alfonso,parent_alfonso,workload,task,project_id,workspace)
    IS NOT (?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)";

type Pairs = BTreeSet<(String, String)>;

pub(super) fn refresh(
    conn: &Connection,
    key: &Local,
    replacement: Option<&Local>,
    revision: &mut Revision,
    turn_evidence: &mut BTreeMap<Local, Atom>,
) -> Result<(), String> {
    let job = key.as_job();
    let id = sql(local_id(conn, key.kind, &key.id))?;
    let mut atoms = Vec::new();
    for member in members(conn, id)? {
        // A member has only one owner. Reuse the evidence that selected it when
        // this group renewed the member as well as the owner's row.
        let evidence = match turn_evidence.remove(&member) {
            Some(atom) => Some(atom),
            None => Atom::read(conn, &member)?,
        };
        if let Some(atom) = evidence {
            atoms.push(atom);
        }
    }
    // Ordering by the members' evidence, not by whether they were ever listed
    // on their own, makes the attribution winner independent of arrival order.
    atoms.sort_by(|a, b| (a.first, &a.key).cmp(&(b.first, &b.key)));
    let mut resolver = Resolver::for_execution();
    let registered = opt(
        conn,
        "SELECT sort_start_ms FROM execution_key WHERE execution_id=?1",
        [id],
        |r| r.get::<_, i64>(0),
    )?;
    let first = atoms.first().map(|atom| atom.first);
    let job_fact = job
        .as_ref()
        .map(|job| resolver.execution_job(conn, job, registered.or(first).unwrap_or(0)))
        .transpose()?
        .flatten();
    let time = first
        .into_iter()
        .chain(job_fact.as_ref().map(|fact| fact.started_at_ms))
        .chain(job_fact.as_ref().and_then(|fact| fact.ended_at_ms))
        .min();
    let Some(time) = time else {
        if registered.is_some() {
            set_key(conn, id, "retired", replacement, revision)?;
        }
        if sql(execute_cached(
            conn,
            "DELETE FROM execution WHERE execution_id=?1",
            [id],
        ))? != 0
        {
            revision.changed(conn)?;
        }
        write_indexes(conn, id, Pairs::new(), Pairs::new(), revision)?;
        return write_dependencies(conn, id, resolver);
    };

    let sort_start_ms =
        if let Some(registered) = registered {
            set_key(conn, id, "current", None, revision)?;
            registered
        } else {
            let replaced =
                if job.is_some() {
                    opt(conn,
                "SELECT min(k.sort_start_ms) FROM execution_atom a CROSS JOIN execution_key k
                 ON k.execution_id=a.atom_id WHERE a.execution_id=?1",
                 [id], |r| r.get::<_, Option<i64>>(0))?.flatten()
                } else {
                    None
                };
            let start = replaced.unwrap_or(time);
            let new_revision = revision.changed(conn)?;
            sql(execute_cached(
                conn,
                "INSERT INTO execution_key VALUES(?1,?2,'current',NULL,?3)",
                params![id, start, new_revision],
            ))?;
            start
        };

    // The provisional job lookup establishes listability only. Resolve its
    // workspace with the actual fixed sort time, just as for each member.
    let job_fact = job
        .as_ref()
        .map(|job| resolver.execution_job(conn, job, sort_start_ms))
        .transpose()?
        .flatten();
    let mut attribution = job_fact
        .as_ref()
        .map_or_else(Attribution::default, |fact| fact.attribution.clone());
    let mut tasks = Pairs::new();
    add_task(&mut tasks, &attribution);
    let mut session_attribution = Attribution::default();
    let mut runners = Pairs::new();
    for atom in &atoms {
        let facts = atom.attribution(conn, &mut resolver, sort_start_ms)?;
        if let Some(fact) = facts.run {
            add_task(&mut tasks, &fact.attribution);
            fill(&mut attribution, fact.attribution);
        }
        if let Some(fact) = facts.session {
            add_task(&mut tasks, &fact.attribution);
            fill(&mut session_attribution, fact.attribution);
        }
        if atom.harnesses.is_empty() {
            runners.insert((atom.key.kind.into(), String::new()));
        }
        runners.extend(
            atom.harnesses
                .iter()
                .map(|harness| (atom.key.kind.into(), harness.clone())),
        );
    }
    fill(&mut attribution, session_attribution);
    add_task(&mut tasks, &attribution);
    write_row(
        conn,
        (id, sort_start_ms),
        &atoms,
        job_fact.as_ref(),
        &attribution,
        job.is_some(),
        revision,
    )?;
    write_indexes(conn, id, runners, tasks, revision)?;
    write_dependencies(conn, id, resolver)
}

fn set_key(
    conn: &Connection,
    id: i64,
    state: &str,
    replacement: Option<&Local>,
    revision: &mut Revision,
) -> Result<(), String> {
    let replacement = replacement
        .map(|key| local_id(conn, key.kind, &key.id))
        .transpose();
    let changed = sql(execute_cached(
        conn,
        "UPDATE execution_key SET state=?2,replaced_by=?3
        WHERE execution_id=?1 AND (state,replaced_by) IS NOT (?2,?3)",
        params![id, state, sql(replacement)?],
    ))? != 0;
    if changed {
        let revision = revision.changed(conn)?;
        sql(execute_cached(
            conn,
            "UPDATE execution_key SET revision=?2 WHERE execution_id=?1",
            params![id, revision],
        ))?;
    }
    Ok(())
}

fn fill(row: &mut Attribution, source: Attribution) {
    row.alfonso = row.alfonso.take().or(source.alfonso);
    row.parent_alfonso = row.parent_alfonso.take().or(source.parent_alfonso);
    row.workload = row.workload.take().or(source.workload);
    row.task = row.task.take().or(source.task);
    row.project_id = row.project_id.take().or(source.project_id);
    row.workspace = row.workspace.take().or(source.workspace);
}

fn add_task(tasks: &mut Pairs, attribution: &Attribution) {
    if let Some((workload, task)) = attribution.workload.as_ref().zip(attribution.task.as_ref()) {
        tasks.insert((workload.clone(), task.clone()));
    }
}

fn write_row(
    conn: &Connection,
    (id, sort_start_ms): (i64, i64),
    atoms: &[Atom],
    job: Option<&JobAttribution>,
    attribution: &Attribution,
    is_job: bool,
    revision: &mut Revision,
) -> Result<(), String> {
    let first_call = atoms.iter().filter_map(|atom| atom.first_call).min();
    let last_call = atoms.iter().filter_map(|atom| atom.last_call).max();
    let runner_start = atoms.iter().filter_map(|atom| atom.start).min();
    let (start, source) = if let Some(job) = job {
        (Some(job.started_at_ms), "job")
    } else if runner_start.is_some() {
        (runner_start, "runner")
    } else if first_call.is_some() {
        (first_call, "first_call")
    } else {
        (None, "unknown")
    };
    let (end, terminal, error_class, ended) = if let Some(job) = job {
        let ended = job.ended_at_ms.is_some()
            || matches!(
                job.status.as_deref(),
                Some("succeeded" | "failed" | "stopped")
            );
        (
            job.ended_at_ms,
            job.status.as_deref().filter(|_| ended),
            None,
            ended,
        )
    } else if let Some(end) = atoms
        .first()
        .and_then(|atom| atom.end.as_ref())
        .filter(|_| !is_job)
    {
        (
            end.at,
            end.terminal.as_deref(),
            end.error_class.as_deref(),
            true,
        )
    } else {
        (None, None, None, false)
    };
    let last_activity = atoms
        .iter()
        .map(|atom| atom.last)
        .chain(job.map(|job| job.last_activity_ms))
        .chain(start)
        .chain(end)
        .max()
        .unwrap_or(sort_start_ms);
    let input = if is_job {
        GoverningInput::Prefrontal
    } else {
        GoverningInput::Runs
    };
    let title = job.and_then(|job| job.title.as_deref());
    let intern = |text: &str| sql(intern_summary_value(conn, text));
    let optional = |text: Option<&str>| text.map(intern).transpose();
    let changed = sql(sql(conn.prepare_cached(WRITE_ROW))?.execute(params![
        id,
        sort_start_ms,
        start,
        intern(source)?,
        end,
        optional(terminal)?,
        error_class,
        last_activity,
        ended,
        intern(input.as_str())?,
        first_call,
        last_call,
        title,
        optional(attribution.alfonso.as_deref())?,
        optional(attribution.parent_alfonso.as_deref())?,
        optional(attribution.workload.as_deref())?,
        optional(attribution.task.as_deref())?,
        optional(attribution.project_id.as_deref())?,
        optional(attribution.workspace.as_deref())?,
    ]))? != 0;
    if changed {
        revision.changed(conn)?;
    }
    Ok(())
}

fn write_indexes(
    conn: &Connection,
    id: i64,
    runners: Pairs,
    tasks: Pairs,
    revision: &mut Revision,
) -> Result<(), String> {
    for (table, columns, next) in [
        ("execution_runner", "runner,harness", runners),
        ("execution_task", "workload,task", tasks),
    ] {
        if write_pairs(conn, id, table, columns, next)? {
            revision.changed(conn)?;
        }
    }
    Ok(())
}

fn write_dependencies(conn: &Connection, id: i64, resolver: Resolver) -> Result<(), String> {
    let mut register = sql(
        conn.prepare_cached("INSERT OR IGNORE INTO execution_input_id(source,name) VALUES(?1,?2)")
    )?;
    let mut lookup = sql(
        conn.prepare_cached("SELECT input_id FROM execution_input_id WHERE (source,name)=(?1,?2)")
    )?;
    let mut next = BTreeSet::new();
    for input in resolver.into_execution_inputs() {
        let pair = params![input.source, input.name];
        sql(register.execute(pair))?;
        next.insert(sql(lookup.query_row(pair, |row| row.get::<_, i64>(0)))?);
    }
    let mut current = sql(
        conn.prepare_cached("SELECT input_id FROM execution_dependency WHERE execution_id=?1")
    )?;
    let current =
        sql(sql(current.query_map([id], |row| row.get(0)))?
            .collect::<rusqlite::Result<BTreeSet<_>>>())?;
    let mut delete = sql(conn
        .prepare_cached("DELETE FROM execution_dependency WHERE (execution_id,input_id)=(?1,?2)"))?;
    let mut insert = sql(conn.prepare_cached("INSERT INTO execution_dependency VALUES(?1,?2)"))?;
    for input in current.difference(&next) {
        sql(delete.execute(params![id, input]))?;
    }
    for input in next.difference(&current) {
        sql(insert.execute(params![id, input]))?;
    }
    Ok(())
}

fn write_pairs(
    conn: &Connection,
    id: i64,
    table: &str,
    columns: &str,
    next: Pairs,
) -> Result<bool, String> {
    let next = next
        .into_iter()
        .map(|(a, b)| {
            Ok((
                intern_summary_value(conn, &a)?,
                intern_summary_value(conn, &b)?,
            ))
        })
        .collect::<rusqlite::Result<BTreeSet<_>>>();
    let next = sql(next)?;
    let mut statement = sql(conn.prepare_cached(&format!(
        "SELECT {columns} FROM {table} WHERE execution_id=?1"
    )))?;
    let current = sql(
        sql(statement.query_map([id], |r| Ok((r.get(0)?, r.get(1)?))))?
            .collect::<rusqlite::Result<BTreeSet<_>>>(),
    )?;
    if current == next {
        return Ok(false);
    }
    sql(execute_cached(
        conn,
        &format!("DELETE FROM {table} WHERE execution_id=?1"),
        [id],
    ))?;
    let mut statement = sql(conn.prepare_cached(&format!("INSERT INTO {table} VALUES(?1,?2,?3)")))?;
    for (first, second) in next {
        sql(statement.execute(params![id, first, second]))?;
    }
    Ok(true)
}
