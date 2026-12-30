//! Finish taking over a restored ledger before any shared state reads it.

use std::fmt::Display;
use std::fs;
use std::path::Path;

use astrocyte_core::store::MIGRATIONS;
use cortexkit_restore::answer::codes;
use cortexkit_restore::folder::{Destination, Restored, REFUSED_NAME, RESTORED_NAME};
use cortexkit_store::{LeaseError, SqliteStore, StoreError};
use rusqlite::Connection;

use crate::{ModuleError, DEFAULT_MODULE_ID};

const STORE_FILE: &str = "store.db";
const FIRST_PUBLIC_SCHEMA: u64 = 109;

pub(super) struct Restore(Restored);

impl Restore {
    pub(super) fn take(store_path: &Path) -> Result<Option<Self>, ModuleError> {
        let data_folder = store_path.parent().unwrap_or_else(|| Path::new(""));
        let Some(restored) = Restored::take(data_folder).map_err(|error| {
            // A damaged handoff still needs a refusal so the service can undo
            // the copy now. Never replace an earlier refusal, even an unreadable one.
            if fs::symlink_metadata(data_folder.join(RESTORED_NAME)).is_ok()
                && matches!(fs::symlink_metadata(data_folder.join(REFUSED_NAME)),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound)
            {
                if let Err(write) = Restored::refuse_in(data_folder, error.code()) {
                    return ModuleError::Message(format!(
                        "read restore marker restored.json: {error}; write restore refusal: {write}"
                    ));
                }
            }
            ModuleError::Message(format!("read restore marker restored.json: {error}"))
        })?
        else {
            return Ok(None);
        };
        // The service may already be putting the old files back. Never reopen
        // the copy or overwrite a refusal from the previous start.
        if let Some(code) = restored
            .already_refused()
            .map_err(|error| ModuleError::Message(format!("read restored-refused.json: {error}")))?
        {
            return Err(ModuleError::Message(format!(
                "restore already refused: {code}"
            )));
        }
        Ok(Some(Self(restored)))
    }

    pub(super) fn check_placement(&self, store_path: &Path) -> Result<(), Failure> {
        let handoff = &self.0.handoff;
        if handoff.module != DEFAULT_MODULE_ID {
            return Err(Failure {
                error: ModuleError::Message(format!(
                    "restored.json is for module {:?}, not {DEFAULT_MODULE_ID}",
                    handoff.module
                )),
                code: codes::OTHER_MODULE,
                damaged: false,
            });
        }
        let [entry] = handoff.entries.as_slice() else {
            return Err(Failure::invalid(
                "validate restored.json",
                "expected exactly one astrocyte/store entry",
            ));
        };
        if entry.id != "astrocyte/store"
            || entry.destination() != Some(Destination::File(STORE_FILE))
            || store_path.file_name().and_then(|name| name.to_str()) != Some(STORE_FILE)
        {
            return Err(Failure::invalid(
                "validate restored.json",
                "expected astrocyte/store placed as the file store.db",
            ));
        }
        if let Some(&version) = entry.formats.get(STORE_FILE) {
            check_version("declared store schema in restored.json", version)?;
        }
        // Entry paths refer to the handoff folder that held the files before
        // placement, not this data folder.
        let meta = fs::symlink_metadata(store_path)
            .map_err(|error| Failure::invalid("inspect restored store file", error))?;
        let regular = meta.is_file();
        #[cfg(windows)]
        let regular = {
            use std::os::windows::fs::MetadataExt;
            const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
            regular && meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT == 0
        };
        if !regular || meta.len() == 0 {
            return Err(Failure::invalid(
                "inspect restored store file",
                "expected a nonempty regular file, not a link",
            ));
        }
        Ok(())
    }

    pub(super) fn check_store(&self, store: &SqliteStore) -> Result<(), Failure> {
        // Check the leased writer's view, including its WAL, before any
        // migration could turn a foreign SQLite file into a fresh ledger.
        let handoff = &self.0.handoff;
        let verified_copy = handoff
            .restore_run
            .as_deref()
            .is_some_and(|id| !id.trim().is_empty())
            && matches!(handoff.entries.as_slice(), [entry] if entry.digest.is_some());
        store
            .with_conn(|conn| Ok(check_ledger(conn, verified_copy)))
            .map_err(|error| Failure::invalid("inspect restored store", error))?
    }

    pub(super) fn record_takeover(&self, store: &SqliteStore) -> Result<(), Failure> {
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
            // The marker is removed before serving. A resumed takeover therefore
            // records the same boundary, while a later restore replaces it.
            tx.execute(
                "INSERT INTO restore_takeover(id,last_event_key,taken_over_at_ms)
                 VALUES (1,(SELECT coalesce(max(event_key),0) FROM usage_event),?1)
                 ON CONFLICT(id) DO UPDATE SET last_event_key=excluded.last_event_key,
                     taken_over_at_ms=excluded.taken_over_at_ms",
                [crate::now_ms()],
            )?;
            tx.commit()
        }).map_err(|error| Failure::invalid("record restored ledger takeover", error))
    }

    /// Removal acknowledges success. Wait until both the write and the initial
    /// reads have succeeded, including opening the separate report readers.
    pub(super) fn done(self) -> Result<(), ModuleError> {
        self.0.done().map_err(|error| {
            ModuleError::Message(format!("remove restore marker restored.json: {error}"))
        })
    }
}

pub(super) struct Failure {
    error: ModuleError,
    code: &'static str,
    damaged: bool,
}

impl From<ModuleError> for Failure {
    fn from(error: ModuleError) -> Self {
        Self {
            error,
            code: codes::FOLDER_UNREADABLE,
            damaged: false,
        }
    }
}

impl Failure {
    fn invalid(action: &str, error: impl Display) -> Self {
        ModuleError::Message(format!("{action}: {error}")).into()
    }

    pub(super) fn open_store(error: StoreError) -> Self {
        let code = match error {
            StoreError::Lease(LeaseError::Held { .. }) => codes::IN_USE,
            _ => codes::FOLDER_UNREADABLE,
        };
        Self {
            error: ModuleError::Message(format!("open store: {error:?}")),
            code,
            damaged: error.is_damaged(),
        }
    }

    pub(super) fn classified(message: String, damaged: bool) -> Self {
        Self {
            damaged,
            ..ModuleError::Message(message).into()
        }
    }

    pub(super) fn is_damaged(&self) -> bool {
        self.damaged
    }

    pub(super) fn newer_store(error: ModuleError) -> Self {
        Self {
            error,
            code: codes::UPDATE_REQUIRED,
            damaged: false,
        }
    }

    pub(super) fn report(self, restore: Option<&Restore>) -> ModuleError {
        if let Some(restore) = restore {
            if let Err(error) = restore.0.refuse(self.code) {
                return ModuleError::Message(format!(
                    "{}; write restore refusal {}: {error}",
                    self.error, self.code
                ));
            }
        }
        self.error
    }
}

fn check_version(label: &str, version: u64) -> Result<(), Failure> {
    let latest = u64::from(
        MIGRATIONS
            .last()
            .expect("MIGRATIONS is never empty")
            .version,
    );
    if version > latest {
        return Err(Failure::newer_store(ModuleError::Message(format!(
            "{label} version {version} is ahead of this binary's highest migration {latest}"
        ))));
    }
    if version < FIRST_PUBLIC_SCHEMA {
        return Err(Failure::invalid(
            label,
            format_args!(
                "version {version} precedes the first public schema {FIRST_PUBLIC_SCHEMA}"
            ),
        ));
    }
    Ok(())
}

fn check_ledger(conn: &Connection, verified_copy: bool) -> Result<(), Failure> {
    let version: i64 = conn
        .query_row(
            "SELECT max(version) FROM cortexkit_schema_version WHERE namespace='astrocyte'",
            [],
            |row| row.get(0),
        )
        .map_err(|error| Failure::invalid("read restored store schema", error))?;
    let version = u64::try_from(version)
        .map_err(|_| Failure::invalid("read restored store schema", "negative schema version"))?;
    check_version("restored store schema", version)?;

    let tables: u32 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE type='table'
             AND name IN ('usage_event', 'measurement', 'priced_charge')",
            [],
            |row| row.get(0),
        )
        .map_err(|error| Failure::invalid("read restored ledger tables", error))?;
    if tables != 3 {
        return Err(Failure::invalid(
            "read restored ledger tables",
            "expected usage_event, measurement and priced_charge",
        ));
    }

    // Backup and Restore checked integrity and the CortexKit restore command
    // verified the bytes. Scanning every page again can exceed the
    // registration deadline. A manual copy still needs that scan.
    if verified_copy {
        return Ok(());
    }
    let quick_check = || -> rusqlite::Result<Option<String>> {
        let mut query = conn.prepare("PRAGMA quick_check")?;
        let mut rows = query.query([])?;
        let Some(first) = rows.next()? else {
            return Ok(Some("no result".into()));
        };
        let result: String = first.get(0)?;
        if result != "ok" {
            return Ok(Some(result));
        }
        Ok(rows.next()?.map(|_| "extra results after ok".into()))
    };
    match quick_check()
        .map_err(|error| Failure::invalid("check restored store integrity", error))?
    {
        Some(problem) => Err(Failure::invalid("check restored store integrity", problem)),
        None => Ok(()),
    }
}
