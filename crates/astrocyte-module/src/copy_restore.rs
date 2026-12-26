//! Apply a copy-restore instruction before any shared state reads the ledger.

use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use cortexkit_store::SqliteStore;
use serde::Deserialize;

use crate::{ModuleError, DEFAULT_MODULE_ID};

const MAX_BYTES: u64 = 1024 * 1024;

#[derive(Deserialize)]
struct Marker {
    format: String,
    module: String,
    entries: Vec<Entry>,
    #[serde(rename = "restored_at_ms")]
    _restored_at_ms: u64,
}

#[derive(Deserialize)]
struct Entry {
    id: String,
}

pub(super) struct Restore(PathBuf);

impl Restore {
    fn error(&self, action: &str, error: &dyn std::fmt::Display) -> ModuleError {
        ModuleError::Message(format!(
            "{action} restore marker {}: {error}",
            self.0.display()
        ))
    }

    pub(super) fn read(store_path: &Path) -> Result<Option<Self>, ModuleError> {
        let restore = Self(store_path.with_file_name("restored.json"));
        let Some(file) = open_marker(&restore.0).map_err(|e| restore.error("read", &e))? else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        file.take(MAX_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|e| restore.error("read", &e))?;
        if bytes.len() > 1024 * 1024 {
            return Err(restore.error("validate", &"more than 1 MiB"));
        }
        let marker: Marker =
            serde_json::from_slice(&bytes).map_err(|error| restore.error("decode", &error))?;
        if marker.format != "engram-restore/v1"
            || marker.module != DEFAULT_MODULE_ID
            || marker.entries.len() != 1
            || marker.entries[0].id != "astrocyte/store"
        {
            return Err(restore.error(
                "validate",
                &"expected engram-restore/v1 for astrocyte with exactly one astrocyte/store entry",
            ));
        }
        // A normal start can create an empty store. A restore must never do so
        // in place of a missing copy and then tell the service it succeeded.
        let meta =
            fs::symlink_metadata(store_path).map_err(|e| restore.error("check store for", &e))?;
        require_regular_file(&meta).map_err(|e| restore.error("check store for", &e))?;
        if meta.len() == 0 {
            return Err(restore.error("check store for", &"empty ledger file"));
        }
        Ok(Some(restore))
    }

    pub(super) fn retire_cards(&self, store: &SqliteStore) -> Result<(), ModuleError> {
        // Elicitation IDs belong to the old runtime. Do not invent an answer or
        // touch holds and matches that are still needed to count late charges.
        store.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "UPDATE budget_card SET state='abandoned', elicitation_id=NULL
                 WHERE state IN ('pending','approved') OR
                       (state='abandoned' AND answered_at_ms IS NULL AND elicitation_id IS NOT NULL)",
                [],
            )?;
            tx.commit()
        }).map_err(|error| self.error("apply", &error))
    }

    /// Removal acknowledges success. Wait until both the write and the initial
    /// reads have succeeded, including opening the separate report readers.
    pub(super) fn acknowledge(self) -> Result<(), ModuleError> {
        fs::remove_file(&self.0).map_err(|error| self.error("remove", &error))
    }
}

fn open_marker(path: &Path) -> io::Result<Option<File>> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => require_regular_file(&metadata)?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    }
    let mut options = OpenOptions::new();
    options.read(true);
    // Keep the open itself from following a link substituted after the check.
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::custom_flags(
        &mut options,
        libc::O_NOFOLLOW | libc::O_NONBLOCK,
    );
    #[cfg(windows)]
    std::os::windows::fs::OpenOptionsExt::custom_flags(&mut options, FILE_FLAG_OPEN_REPARSE_POINT);
    let file = options.open(path)?;
    require_regular_file(&file.metadata()?)?;
    Ok(Some(file))
}

#[cfg(windows)]
const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
#[cfg(windows)]
const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0000_0400;

fn require_regular_file(metadata: &Metadata) -> io::Result<()> {
    let regular = metadata.is_file();
    #[cfg(windows)]
    let regular = {
        use std::os::windows::fs::MetadataExt;
        regular && metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0
    };
    if !regular {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected a regular file, not a link",
        ));
    }
    Ok(())
}
