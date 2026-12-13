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
        "SELECT kind,id,replaced_by_kind,replaced_by_id FROM execution_key
         WHERE state='retired' AND revision>?1 ORDER BY revision,kind,id",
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
        "SELECT kind,id FROM execution_key
         WHERE replaced_by_kind=?1 AND replaced_by_id=?2 AND state='retired'
         ORDER BY kind,id",
    ))?;
    let rows = sql(statement.query_map(params![job.job_kind.as_str(), job.id], Local::read))?;
    rows.map(|row| {
        let (kind, id) = sql(row)?;
        Identity::from_storage(&kind, id)
    })
    .collect()
}
