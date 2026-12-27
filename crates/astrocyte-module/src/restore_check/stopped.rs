//! Read the destination before a copy restore. The service, not this program,
//! owns the file exchange and undo. Never open a writer to do the check.

use std::{fs, io, path::Path};

use cortexkit_doctor::store::{Store, READ_PRAGMAS};
use cortexkit_restore::{
    answer::{codes, Answer, AnswerResult},
    run::{Phase, RestoreRunReply},
};
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use rusqlite::{config::DbConfig, Connection, OpenFlags};

use super::{check_destination, Refusal};
use crate::config::DEFAULT_MODULE_ID;

/// Use only inside `Store::read`, which checks for concurrent use and
/// provides a URI that accounts for any uncheckpointed changes.
pub fn open_read_only(uri: &str) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    conn.execute_batch(READ_PRAGMAS)?;
    Ok(conn)
}

fn inspect(path: &Path) -> Result<(), Refusal> {
    let result = Store::new(path).read(|uri| {
        let db = open_read_only(uri).map_err(|_| Refusal::HereUnreadable)?;
        let snapshot = db
            .unchecked_transaction()
            .map_err(|_| Refusal::HereUnreadable)?;
        check_destination(&snapshot)
    });
    match result {
        Ok(Some(checked)) => checked,
        Err(_) => Err(Refusal::HereUnreadable),
        Ok(None) => {
            // A missing database beside a write-ahead log isn't a new installation.
            for name in ["store.db-wal", "store.db-shm", "store.db-journal"] {
                match fs::symlink_metadata(path.with_file_name(name)) {
                    Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                    _ => return Err(Refusal::HereUnreadable),
                }
            }
            Ok(())
        }
    }
}

fn run_store(id: &str, reply: RestoreRunReply) -> Option<String> {
    let (_, step) = reply.verify_step_for(id, DEFAULT_MODULE_ID).ok()?;
    if step.phase != Phase::Here {
        return None;
    }
    let storage: StorageDescriptor = serde_json::from_value(step.storage.clone()?).ok()?;
    if storage.module_id != DEFAULT_MODULE_ID
        || storage.storage_namespace != DEFAULT_MODULE_ID
        || !matches!(storage.isolation, Isolation::Module)
    {
        return None;
    }
    match storage.backend {
        StorageBackend::Sqlite { path }
            if Path::new(&path).is_absolute()
                && Path::new(&path).file_name()?.to_str()? == "store.db" =>
        {
            Some(path)
        }
        _ => None,
    }
}

/// Answer `restore --here`. During a run, use only the destination the service
/// returns for this restore ID. A failed lookup must not fall through to HOME.
pub fn answer(id: Option<&str>, lookup: impl FnOnce(&str) -> Option<RestoreRunReply>) -> Answer {
    let store = match id {
        Some(id) => match lookup(id).and_then(|reply| run_store(id, reply)) {
            Some(store) => store,
            None => {
                return Answer::refused(
                    codes::RUN_UNKNOWN,
                    "The service could not confirm this restore step.",
                )
            }
        },
        None => cortexkit_store_types::module_store_path(DEFAULT_MODULE_ID),
    };
    let path = Path::new(&store);
    if !path.is_absolute() {
        return Answer::refused(
            codes::NO_DESTINATION,
            "Spending Tracker could not locate its data folder.",
        );
    }
    match inspect(path) {
        Ok(()) => Answer::new(
            AnswerResult::Nothing,
            "There are no spending records on this computer.",
        ),
        Err(reason) => Answer::refused(
            reason.code(),
            match reason {
                Refusal::SpendingHistoryHere => {
                    "A restore cannot replace the spending records on this computer."
                }
                Refusal::HereUnreadable => {
                    "Spending Tracker could not check this computer for spending records."
                }
            },
        ),
    }
}

#[cfg(test)]
mod tests;
