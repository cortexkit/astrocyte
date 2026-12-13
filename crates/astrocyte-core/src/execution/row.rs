use super::{evidence::opt, local_id, members, sql, Atom, GoverningInput, Local, Revision};
use crate::attribution::{Attribution, JobAttribution, Resolver};
use rusqlite::{params, Connection};
use std::collections::BTreeSet;

const WRITE_ROW: &str = "INSERT INTO execution VALUES (
    ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20
) ON CONFLICT(kind,id) DO UPDATE SET
    started_at_ms=?4,start_source=?5,ended_at_ms=?6,terminal=?7,error_class=?8,
    last_activity_ms=?9,ended=?10,governing_input=?11,first_call_ms=?12,last_call_ms=?13,
    title=?14,alfonso=?15,parent_alfonso=?16,workload=?17,task=?18,project_id=?19,workspace=?20
WHERE (started_at_ms,start_source,ended_at_ms,terminal,error_class,last_activity_ms,ended,
    governing_input,first_call_ms,last_call_ms,title,alfonso,parent_alfonso,workload,task,project_id,workspace)
    IS NOT (?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20)";

type Pairs = BTreeSet<(String, String)>;

pub(super) fn refresh(
    conn: &Connection,
    key: &Local,
    replacement: Option<&Local>,
    revision: &mut Revision,
) -> Result<(), String> {
    let job = key.as_job();
    let mut atoms = Vec::new();
    for member in members(conn, key)? {
        if let Some(atom) = Atom::read(conn, &member)? {
            atoms.push(atom);
        }
    }
    // Ordering by the members' evidence, not by whether they were ever listed
    // on their own, makes the attribution winner independent of arrival order.
    atoms.sort_by(|a, b| (a.first, &a.key).cmp(&(b.first, &b.key)));
    let mut resolver = Resolver::for_execution();
    let registered = opt(
        conn,
        "SELECT sort_start_ms FROM execution_key WHERE kind=?1 AND id=?2",
        params![key.kind, key.id],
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
            set_key(conn, key, "retired", replacement, revision)?;
        }
        if sql(conn.execute(
            "DELETE FROM execution WHERE kind=?1 AND id=?2",
            params![key.kind, key.id],
        ))? != 0
        {
            revision.changed(conn)?;
        }
        write_indexes(conn, key, Pairs::new(), Pairs::new(), revision)?;
        return write_dependencies(conn, key, resolver);
    };

    let sort_start_ms =
        if let Some(registered) = registered {
            set_key(conn, key, "current", None, revision)?;
            registered
        } else {
            let replaced =
                if job.is_some() {
                    opt(conn,
                "SELECT min(k.sort_start_ms) FROM execution_atom a CROSS JOIN execution_key k
                 ON k.kind=a.runner AND k.id=a.atom WHERE a.kind=?1 AND a.id=?2",
                params![key.kind,key.id], |r| r.get::<_, Option<i64>>(0))?.flatten()
                } else {
                    None
                };
            let start = replaced.unwrap_or(time);
            let new_revision = revision.changed(conn)?;
            sql(conn.execute(
                "INSERT INTO execution_key VALUES(?1,?2,?3,'current',NULL,NULL,?4)",
                params![key.kind, key.id, start, new_revision],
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
        key,
        sort_start_ms,
        &atoms,
        job_fact.as_ref(),
        attribution,
        revision,
    )?;
    write_indexes(conn, key, runners, tasks, revision)?;
    write_dependencies(conn, key, resolver)
}

fn set_key(
    conn: &Connection,
    key: &Local,
    state: &str,
    replacement: Option<&Local>,
    revision: &mut Revision,
) -> Result<(), String> {
    let kind = replacement.map(|key| key.kind);
    let id = replacement.map(|key| key.id.as_str());
    let changed = sql(conn.execute(
        "UPDATE execution_key SET state=?3,replaced_by_kind=?4,replaced_by_id=?5
        WHERE kind=?1 AND id=?2 AND (state,replaced_by_kind,replaced_by_id) IS NOT (?3,?4,?5)",
        params![key.kind, key.id, state, kind, id],
    ))? != 0;
    if changed {
        let revision = revision.changed(conn)?;
        sql(conn.execute(
            "UPDATE execution_key SET revision=?3 WHERE kind=?1 AND id=?2",
            params![key.kind, key.id, revision],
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
    key: &Local,
    sort_start_ms: i64,
    atoms: &[Atom],
    job: Option<&JobAttribution>,
    attribution: Attribution,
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
    let is_job = key.as_job().is_some();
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
            Some(end.at),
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
    let changed = sql(sql(conn.prepare_cached(WRITE_ROW))?.execute(params![
        key.kind,
        key.id,
        sort_start_ms,
        start,
        source,
        end,
        terminal,
        error_class,
        last_activity,
        ended,
        input.as_str(),
        first_call,
        last_call,
        title,
        attribution.alfonso,
        attribution.parent_alfonso,
        attribution.workload,
        attribution.task,
        attribution.project_id,
        attribution.workspace,
    ]))? != 0;
    if changed {
        revision.changed(conn)?;
    }
    Ok(())
}

fn write_indexes(
    conn: &Connection,
    key: &Local,
    runners: Pairs,
    tasks: Pairs,
    revision: &mut Revision,
) -> Result<(), String> {
    for (table, columns, next) in [
        ("execution_runner", "runner,harness", runners),
        ("execution_task", "workload,task", tasks),
    ] {
        if write_pairs(conn, key, table, columns, next)? {
            revision.changed(conn)?;
        }
    }
    Ok(())
}

fn write_dependencies(conn: &Connection, key: &Local, resolver: Resolver) -> Result<(), String> {
    let id = sql(local_id(conn, key.kind, &key.id))?;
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
    key: &Local,
    table: &str,
    columns: &str,
    next: Pairs,
) -> Result<bool, String> {
    let mut statement = sql(conn.prepare_cached(&format!(
        "SELECT {columns} FROM {table} WHERE kind=?1 AND id=?2"
    )))?;
    let current = sql(sql(
        statement.query_map(params![key.kind, key.id], |r| Ok((r.get(0)?, r.get(1)?)))
    )?
    .collect::<rusqlite::Result<Pairs>>())?;
    if current == next {
        return Ok(false);
    }
    sql(conn.execute(
        &format!("DELETE FROM {table} WHERE kind=?1 AND id=?2"),
        params![key.kind, key.id],
    ))?;
    let mut statement =
        sql(conn.prepare_cached(&format!("INSERT INTO {table} VALUES(?1,?2,?3,?4)")))?;
    for (first, second) in next {
        sql(statement.execute(params![key.kind, key.id, first, second]))?;
    }
    Ok(true)
}
