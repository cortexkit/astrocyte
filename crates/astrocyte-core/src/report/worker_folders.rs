use super::{Connection, ReportError};
use crate::worker_folders::{Folder, WorkerFolders};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerFoldersMode {
    InRepository,
}

pub(super) fn decode<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<WorkerFoldersMode>, D::Error> {
    // Omission is the only opt-out; a present member must name the mode.
    serde::Deserialize::deserialize(deserializer).map(Some)
}

pub(super) fn load(conn: &Connection) -> Result<WorkerFolders, ReportError> {
    let has_summary: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='summary_value')",
        [],
        |r| r.get(0),
    )?;
    let sql = if has_summary {
        // The event trigger creates an hour for every call. Read dirty or
        // outdated hours by timestamp, not by scanning the whole ledger.
        "SELECT value FROM summary_value WHERE value IS NOT NULL
         UNION
         SELECT e.project_root FROM summary_hour s CROSS JOIN usage_event e
         WHERE s.kind=0 AND (s.built_revision IS NOT s.revision OR s.format_version IS NOT ?1
              OR EXISTS(SELECT 1 FROM summary_dirty_hour d WHERE d.kind=s.kind AND d.hour_number=s.hour_number))
           AND e.occurred_at_ms>=s.hour_number*3600000 AND e.occurred_at_ms<(s.hour_number+1)*3600000
           AND e.project_root IS NOT NULL
         UNION
         SELECT e.project_root FROM summary_hour s CROSS JOIN usage_event e
         WHERE s.kind=1 AND (s.built_revision IS NOT s.revision OR s.format_version IS NOT ?1
              OR EXISTS(SELECT 1 FROM summary_dirty_hour d WHERE d.kind=s.kind AND d.hour_number=s.hour_number))
           AND e.occurred_at_ms IS NULL AND e.project_root IS NOT NULL"
    } else {
        "SELECT DISTINCT project_root FROM usage_event WHERE ?1 IS NOT NULL AND project_root IS NOT NULL"
    };
    let mut statement = conn.prepare_cached(sql)?;
    let values = statement
        .query_map([super::hourly::FORMAT], |row| row.get(0))?
        .collect::<rusqlite::Result<BTreeSet<String>>>()?;
    Ok(WorkerFolders::new(values))
}

/// Rewrite the display key and return the recorded checkout for counting.
pub(super) fn fold_project(
    grouping: &mut BTreeMap<String, Option<String>>,
    folders: &WorkerFolders,
) -> Option<String> {
    let value = grouping.get_mut("project")?;
    let checkout = match folders.classify(value.as_deref()?) {
        Folder::Ordinary => None,
        Folder::Checkout(repository) => value.replace(repository.to_owned()),
    };
    if let Some(capital) = value
        .as_deref()
        .and_then(crate::project_root::with_capital_drive)
    {
        *value = Some(capital);
    }
    checkout.map(|path| crate::project_root::with_capital_drive(&path).unwrap_or(path))
}
