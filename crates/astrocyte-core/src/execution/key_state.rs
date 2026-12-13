use super::{sql, Identity, JobKey, Local};
use rusqlite::{params, Connection};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetiredKey {
    pub key: Identity,
    pub replaced_by: Option<Identity>,
}

/// Keys whose recorded revision is later than `revision` and are still retired.
/// Pass the first execution page's revision to omit keys retired before the walk.
pub fn retired_since(conn: &Connection, revision: i64) -> Result<Vec<RetiredKey>, String> {
    let mut statement = sql(conn.prepare_cached(
        "SELECT k.kind,k.name,r.kind,r.name FROM execution_key e
         CROSS JOIN execution_local_id k ON k.local_id=e.execution_id
         LEFT JOIN execution_local_id r ON r.local_id=e.replaced_by
         WHERE e.state='retired' AND e.revision>?1 ORDER BY e.revision,k.kind,k.name",
    ))?;
    let mut rows = sql(statement.query([revision]))?;
    let mut retired = Vec::new();
    while let Some(row) = sql(rows.next())? {
        let (kind, id) = sql(Local::read(row))?;
        let replacement_kind: Option<String> = sql(row.get(2))?;
        let replacement_id: Option<String> = sql(row.get(3))?;
        retired.push(RetiredKey {
            key: Identity::from_storage(&kind, id)?,
            replaced_by: replacement_kind
                .zip(replacement_id)
                .map(|(kind, id)| Identity::from_storage(&kind, id))
                .transpose()?,
        });
    }
    Ok(retired)
}

/// Previously listed keys now replaced by this job, in local key order. Runs
/// that joined the job before ever being listed on their own have no key here.
pub fn replaces(conn: &Connection, job: &JobKey) -> Result<Vec<Identity>, String> {
    let mut statement = sql(conn.prepare_cached(
        "SELECT k.kind,k.name FROM execution_local_id owner
         CROSS JOIN execution_key e ON e.replaced_by=owner.local_id
         CROSS JOIN execution_local_id k ON k.local_id=e.execution_id
         WHERE (owner.kind,owner.name)=(?1,?2) AND e.state='retired'
         ORDER BY k.kind,k.name",
    ))?;
    let rows = sql(statement.query_map(params![job.job_kind.as_str(), job.id], Local::read))?;
    rows.map(|row| {
        let (kind, id) = sql(row)?;
        Identity::from_storage(&kind, id)
    })
    .collect()
}
