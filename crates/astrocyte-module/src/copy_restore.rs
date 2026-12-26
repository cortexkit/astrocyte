//! Apply a copy-restore instruction before any shared state reads the ledger.

use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, BufReader};
use std::path::Path;

use cortexkit_store::SqliteStore;
use serde::Deserialize;

use crate::{now_ms, ModuleError, DEFAULT_MODULE_ID};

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

pub(super) fn prepare_store(store: &SqliteStore, store_path: &Path) -> Result<(), ModuleError> {
    let path = store_path.with_file_name("restored.json");
    let context = |action: &str, error: &dyn std::fmt::Display| {
        ModuleError::Message(format!(
            "{action} restore marker {}: {error}",
            path.display()
        ))
    };
    let marker = open_marker(&path).map_err(|error| context("read", &error))?;
    if let Some(file) = marker.as_ref() {
        let marker: Marker = serde_json::from_reader(BufReader::new(file))
            .map_err(|error| context("decode", &error))?;
        if marker.format != "engram-restore/v1"
            || marker.module != DEFAULT_MODULE_ID
            || marker
                .entries
                .iter()
                .filter(|entry| entry.id == "astrocyte/store")
                .count()
                != 1
        {
            return Err(context(
                "validate",
                &"expected engram-restore/v1 for astrocyte with exactly one astrocyte/store entry",
            ));
        }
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
        }).map_err(|error| context("apply", &error))?;
    }
    store
        .with_conn(|conn| astrocyte_core::issued_numbers::lift_to_clock(conn, now_ms()))
        .map_err(|error| ModuleError::Message(format!("prepare cursors: {error}")))?;
    if marker.is_some() {
        drop(marker);
        // Only remove the instruction after the writes commit. Reapplying it
        // after a crash between these two steps changes no further cards.
        fs::remove_file(&path).map_err(|error| context("remove", &error))?;
    }
    Ok(())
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
