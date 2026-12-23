//! Tells Backup and Restore (Engram) what to save.
//!
//! Engram finds its work by reading `engram-catalog.json` in every module's data
//! folder. A folder without that file is never backed up, so the module writes
//! its own at every start.

use std::path::Path;

const FILE_NAME: &str = "engram-catalog.json";
/// The file as this repository holds it. A copy in the data folder that differs
/// is replaced: an edit there was never reviewed, and an old one could save the
/// wrong files.
const CONTENT: &[u8] = include_bytes!("../engram-catalog.json");

/// Write the list beside the store. The ledger works without it, so a failure is
/// logged and doesn't stop the start.
pub fn write_beside(store: &Path) {
    let path = store.with_file_name(FILE_NAME);
    if std::fs::read(&path).is_ok_and(|content| content == CONTENT) {
        return;
    }
    match crate::refresher::declared_roots::write_private(&path, CONTENT) {
        Ok(()) => {
            tracing::info!(target: "astrocyte", path = %path.display(), "wrote the backup list")
        }
        Err(error) => tracing::error!(
            target: "astrocyte",
            path = %path.display(),
            %error,
            "cannot write the backup list; Backup and Restore won't save the spending ledger"
        ),
    }
}
