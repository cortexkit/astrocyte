//! Dispatch stopped restore calls and answer the advisory `--here` check.

use std::{ffi::OsString, fs, io, path::Path, process::ExitCode};

use cortexkit_doctor::store::{NotRead, Store, READ_PRAGMAS};
use cortexkit_restore::{
    answer::{codes, Answer, AnswerError, AnswerResult, Progress},
    call::Call,
    run::{Phase, RestoreRunReply, Step},
};
use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};
use rusqlite::{config::DbConfig, Connection, OpenFlags};

use super::{check_destination, Refusal};
use crate::config::DEFAULT_MODULE_ID;

/// Use with a URI that accounts for uncheckpointed changes, inside
/// `Store::read` or with the writer's lease held.
pub fn open_read_only(uri: &str) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    conn.execute_batch(READ_PRAGMAS)?;
    Ok(conn)
}

fn inspect(path: &Path, data: Option<&Path>) -> Result<(), Refusal> {
    let classify = |error| Refusal::from_sqlite(&error, data);
    let result = Store::new(path).read(|uri| {
        let db = open_read_only(uri).map_err(classify)?;
        let snapshot = db.unchecked_transaction().map_err(classify)?;
        check_destination(&snapshot, data)
    });
    match result {
        Ok(Some(checked)) => checked,
        Err(NotRead::InUse) => Err(Refusal::InUse),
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

pub(super) enum DestinationError {
    Unconfirmed,
    Missing,
}

fn run_store(id: &str, reply: RestoreRunReply) -> Result<String, DestinationError> {
    use DestinationError::Unconfirmed;

    let (_, step) = reply
        .verify_step_for(id, DEFAULT_MODULE_ID)
        .map_err(|_| Unconfirmed)?;
    if step.phase != Phase::Here {
        return Err(Unconfirmed);
    }
    step_store(step)
}

pub(super) fn step_store(step: &Step) -> Result<String, DestinationError> {
    use DestinationError::{Missing, Unconfirmed};

    let storage: StorageDescriptor =
        serde_json::from_value(step.storage.clone().ok_or(Missing)?).map_err(|_| Unconfirmed)?;
    // The service sends "default" here. The local writer uses "astrocyte"
    // to prove ownership of the database when it opens it for writing.
    if storage.module_id != DEFAULT_MODULE_ID
        || storage.storage_namespace != "default"
        || !matches!(storage.isolation, Isolation::Module)
    {
        return Err(Unconfirmed);
    }
    match storage.backend {
        StorageBackend::Sqlite { path }
            if Path::new(&path).is_absolute()
                && Path::new(&path)
                    .file_name()
                    .is_some_and(|name| name == "store.db") =>
        {
            Ok(path)
        }
        _ => Err(Unconfirmed),
    }
}

pub fn command(
    args: impl Iterator<Item = OsString>,
    mut lookup: impl FnMut(&str) -> Option<serde_json::Value>,
    out: &mut impl io::Write,
    err: &mut impl io::Write,
) -> Result<ExitCode, AnswerError> {
    let call = match Call::parse(args) {
        Ok(call) => call,
        Err(error) => {
            let _ = error.write_report(err);
            return Ok(ExitCode::from(2));
        }
    };
    let lookup = |id: &str| RestoreRunReply::from_value(lookup(id)?).ok();
    let mut progress = Progress::new(out, "bytes");
    let answer = if call.is_here() {
        answer(call.run.as_deref(), lookup)
    } else {
        super::exchange::command(call, lookup, &mut progress)?
    };
    Ok(if progress.write_answer(&answer)? == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

/// Answer `restore --here`. During a run, use only the destination the service
/// returns for this restore ID. A failed lookup must not fall through to HOME.
fn answer(id: Option<&str>, lookup: impl FnOnce(&str) -> Option<RestoreRunReply>) -> Answer {
    let store = match id {
        Some(id) => match lookup(id)
            .ok_or(DestinationError::Unconfirmed)
            .and_then(|reply| run_store(id, reply))
        {
            Ok(store) => store,
            Err(DestinationError::Missing) => return no_destination(),
            Err(DestinationError::Unconfirmed) => {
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
        return no_destination();
    }
    match super::exchange::stopped_store(path)
        .and_then(|resolved| inspect(&resolved, path.parent()))
    {
        Ok(()) => Answer::new(
            AnswerResult::Nothing,
            "There are no spending records on this computer.",
        ),
        Err(reason) => destination_refusal(reason),
    }
}

pub(super) fn no_destination() -> Answer {
    Answer::refused(
        codes::NO_DESTINATION,
        "The folder for spending records could not be located.",
    )
}

pub(super) fn destination_refusal(reason: Refusal) -> Answer {
    match reason {
        Refusal::SpendingHistoryHere | Refusal::UndoSpendingPending => Answer::refused(
            reason.code(),
            if reason == Refusal::UndoSpendingPending {
                "Spending from before an undo is still waiting to be counted."
            } else {
                "A restore cannot replace the spending records on this computer."
            },
        )
        .with_causes(
            &crate::causes::Problem::SpendingHistoryHere
                .cause()
                .with_module(DEFAULT_MODULE_ID)
                .into(),
        ),
        Refusal::InUse => Answer::refused(
            reason.code(),
            "The spending records on this computer are in use. Nothing was changed.",
        ),
        Refusal::HereUnreadable | Refusal::StoreDamaged(_) => {
            let answer = Answer::refused(
                reason.code(),
                "The spending records on this computer could not be checked.",
            );
            match reason.damage_cause() {
                Some(cause) => answer.with_causes(&cause.into()),
                None => answer,
            }
        }
    }
}

#[cfg(test)]
mod tests;
