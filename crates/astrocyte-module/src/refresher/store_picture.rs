//! What the files of the user's OpenCode store looked like when the last complete
//! pass over it began.
//!
//! A full pass walks a whole table, which can take a slow disk a quarter of a
//! minute, and a start owes one. If the files still look the same, that pass
//! would find nothing, so the start counts it as done without opening the store.
//!
//! Size and modification time prove nothing about a write that came right after
//! the picture was taken, because a file's clock can be coarse. A picture is
//! therefore taken only of files that had been left alone for a moment. SQLite
//! writes new pages to the write-ahead log first, so the log is in the picture.

use std::ffi::OsString;
use std::path::Path;
use std::time::UNIX_EPOCH;

use astrocyte_readers::file_identity::file_identity;
use astrocyte_readers::read_io;
use rusqlite::{params, OptionalExtension, Transaction};

use crate::state::SharedState;

/// A file changed later than this before the read may change again without a new
/// time. FAT keeps times to two seconds, the coarsest of the usual file systems.
const SETTLED_AFTER_NS: i64 = 2_000_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
struct FilePicture {
    identity: String,
    size: i64,
    modified_ns: i64,
}

impl FilePicture {
    /// `Ok(None)` if there is no such file, or an empty one. An error if anything
    /// about it is unknown, changed a moment ago or lies in the future.
    fn take(path: &Path, now_ms: i64) -> Result<Option<Self>, ()> {
        let file = match read_io::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(()),
        };
        let metadata = read_io::file_metadata(&file).map_err(|_| ())?;
        if metadata.len() == 0 {
            return Ok(None);
        }
        let (device, inode) = file_identity(&file, &metadata).ok_or(())?;
        let modified = metadata.modified().map_err(|_| ())?;
        let modified = modified.duration_since(UNIX_EPOCH).map_err(|_| ())?;
        let modified_ns = i64::try_from(modified.as_nanos()).map_err(|_| ())?;
        if modified_ns > now_ms.saturating_mul(1_000_000) - SETTLED_AFTER_NS {
            return Err(());
        }
        Ok(Some(Self {
            identity: format!("{device:016x}:{inode:016x}"),
            size: i64::try_from(metadata.len()).map_err(|_| ())?,
            modified_ns,
        }))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StorePicture {
    database: FilePicture,
    /// `None` without a log and for an empty one, which a reader can create.
    wal: Option<FilePicture>,
}

impl StorePicture {
    /// `None` if there is any doubt about what the files hold.
    pub(crate) fn take(database: &Path, now_ms: i64) -> Option<Self> {
        // If the path is a link, SQLite keeps the log beside the real file.
        let database = std::fs::canonicalize(database).ok()?;
        let mut wal = OsString::from(&database);
        wal.push("-wal");
        // The log first: a checkpoint in between then shows in the database.
        let wal = FilePicture::take(Path::new(&wal), now_ms).ok()?;
        if cfg!(windows) && wal.is_some() {
            // Windows promises a file's time only once whoever wrote it has
            // closed it, and OpenCode keeps the log open while it runs.
            return None;
        }
        Some(Self {
            database: FilePicture::take(&database, now_ms).ok()??,
            wal,
        })
    }
}

/// What a complete pass leaves for the next start.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PassPicture<'a> {
    pub picture: &'a StorePicture,
    /// The ID at the smallest rowid. The tail compares it before it trusts
    /// rowids.
    pub front_row_id: Option<&'a str>,
}

/// Save a complete pass's picture with the cursor it committed.
pub(crate) fn save_in_tx(
    tx: &Transaction<'_>,
    source_key: &str,
    lineage: &str,
    consumed_ordinal: i64,
    pass: PassPicture<'_>,
) -> rusqlite::Result<()> {
    let StorePicture { database, wal } = pass.picture;
    let wal = wal.as_ref();
    tx.execute(
        "INSERT OR REPLACE INTO opencode_store_picture
         (source_key,lineage,consumed_ordinal,front_row_id,file_identity,size_bytes,modified_ns,
          wal_identity,wal_size_bytes,wal_modified_ns)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
        params![
            source_key,
            lineage,
            consumed_ordinal,
            pass.front_row_id,
            database.identity,
            database.size,
            database.modified_ns,
            wal.map(|wal| wal.identity.as_str()),
            wal.map(|wal| wal.size),
            wal.map(|wal| wal.modified_ns),
        ],
    )?;
    Ok(())
}

/// The front of the store at `database` if it is still as the last complete pass
/// found it. `None` means that the store must be read.
///
/// The picture counts only together with the cursor of its pass, and not after
/// a drain that failed or left something unread, or if the clock was set back.
pub(crate) fn unchanged_front(
    state: &SharedState,
    source_key: &str,
    database: &Path,
    now_ms: i64,
) -> Result<Option<UnchangedFront>, String> {
    let saved = state.with_conn(|connection| {
        connection
            .query_row(
                "SELECT p.front_row_id,p.file_identity,p.size_bytes,p.modified_ns,
                        p.wal_identity,p.wal_size_bytes,p.wal_modified_ns
                 FROM opencode_store_picture p JOIN source_runtime r USING(source_key)
                 WHERE p.source_key=?1 AND r.lineage=p.lineage
                   AND r.consumed_ordinal=p.consumed_ordinal
                   AND r.high_water_ordinal=p.consumed_ordinal
                   AND r.pending_known=0 AND r.pending_unknown=0 AND r.last_success_ms<=?2",
                params![source_key, now_ms],
                |row| {
                    let wal = match row.get::<_, Option<String>>(4)? {
                        Some(identity) => Some(FilePicture {
                            identity,
                            size: row.get(5)?,
                            modified_ns: row.get(6)?,
                        }),
                        None => None,
                    };
                    let database = FilePicture {
                        identity: row.get(1)?,
                        size: row.get(2)?,
                        modified_ns: row.get(3)?,
                    };
                    Ok((UnchangedFront(row.get(0)?), StorePicture { database, wal }))
                },
            )
            .optional()
            .map_err(|error| format!("read the picture of the {source_key} store: {error}"))
    })?;
    Ok(saved
        .filter(|(_, picture)| StorePicture::take(database, now_ms).as_ref() == Some(picture))
        .map(|(front, _)| front))
}

/// The ID at the smallest rowid of an unchanged store, or `None` if its table is
/// empty.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct UnchangedFront(pub Option<String>);

#[cfg(test)]
#[path = "store_picture_tests.rs"]
mod tests;
