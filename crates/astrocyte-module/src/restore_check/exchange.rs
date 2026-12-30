//! Stopped placement and recovery. The exchange witness separates old files
//! in the destination from new ones, even after the first start removes its marker.

use std::{
    fs, io,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use astrocyte_core::store::storage_descriptor_at_store;
use cortexkit_restore::{
    answer::{codes, Answer, AnswerError, AnswerResult, Progress},
    call::{Call, CallKind},
    folder::{
        FolderError, Handoff, MAX_DOCUMENT_BYTES, PROGRESS_NAME, REFUSED_NAME, RESTORED_NAME,
    },
    plan::Plan,
    run::{Phase, RestoreRunReply, Step},
};
use cortexkit_store::{acquire_store_lease, LeaseError, StoreError, StoreLease};
use sha2::{Digest, Sha256};

use super::{
    stopped::{destination_refusal, no_destination, step_store, DestinationError},
    Refusal,
};
use crate::config::DEFAULT_MODULE_ID;

pub(super) mod files;
mod ledger;
pub(crate) use ledger::open_ledger;
#[cfg(test)]
mod tests;

use files::Directory;

use super::undone::{Undone, TAKEN_BACK, UNDONE_NAME};

const STORE_FILE: &str = "store.db";
// Restore the main database last; its side files must be back before it opens.
const STORE_FILES: [&str; 7] = [
    "store.db-wal",
    "store.db-shm",
    "store.db-journal",
    RESTORED_NAME,
    REFUSED_NAME,
    PROGRESS_NAME,
    STORE_FILE,
];
const EXCHANGED: &str = "exchanged.json";
const EXCHANGED_STAGE: &str = "exchanged.json.partial";
const TAKEN_BACK_STAGE: &str = "taken-back.partial";
const UNDONE_STAGE: &str = "undone.json.partial";

type Outcome<T> = Result<T, Error>;

enum Error {
    Refusal(Box<Answer>),
    Output(AnswerError),
    File(io::Error),
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::File(error)
    }
}

impl From<FolderError> for Error {
    fn from(error: FolderError) -> Self {
        let code = error.code();
        let sentence = if code == codes::OTHER_MODULE {
            "The backup folder belongs to a different module."
        } else {
            "The backup folder could not be read."
        };
        refused(code, sentence)
    }
}

impl From<Refusal> for Error {
    fn from(reason: Refusal) -> Self {
        Self::Refusal(Box::new(destination_refusal(reason)))
    }
}

impl From<AnswerError> for Error {
    fn from(error: AnswerError) -> Self {
        Self::Output(error)
    }
}

fn refused(code: &str, sentence: impl Into<String>) -> Error {
    Error::Refusal(Box::new(Answer::refused(code, sentence)))
}

fn run_unknown() -> Error {
    refused(
        codes::RUN_UNKNOWN,
        "The service could not confirm this restore step.",
    )
}

// The tests interrupt the real command after each filesystem mutation. A
// returned interruption leaves the same files a stopped process would leave.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Boundary {
    StageCreated,
    LedgerStaged,
    RunRechecked,
    OldMoved(&'static str),
    WitnessStaged,
    ExchangeRecorded,
    MarkerStaged,
    MarkerPublished,
    LedgerPublished,
    TakeBackStarted,
    NewMoved(&'static str),
    TakeBackPublished,
    OldReturned(&'static str),
    StageRemoved,
    MarkerStageRemoved,
    WitnessStageRemoved,
    UndoneStageRemoved,
    UndoneStaged,
    UndonePublished,
}

struct Environment<D, S, B> {
    manual_store: D,
    free_bytes: S,
    boundary: B,
}

pub(super) fn command(
    call: Call,
    lookup: impl FnMut(&str) -> Option<RestoreRunReply>,
    progress: &mut Progress<impl io::Write>,
) -> Result<Answer, AnswerError> {
    execute(
        call,
        lookup,
        progress,
        Environment {
            manual_store: || cortexkit_store_types::module_store_path(DEFAULT_MODULE_ID),
            free_bytes: |path: &Path| fs2::available_space(path),
            boundary: |_| Ok(()),
        },
    )
}

pub(super) fn stopped_store(path: &Path) -> Result<PathBuf, Refusal> {
    let data = files::resolve_data_folder(path.parent().ok_or(Refusal::HereUnreadable)?)
        .map_err(|_| Refusal::HereUnreadable)?;
    super::check_pending(&data)?;
    check_store_files(&data)?;
    Ok(data.join(STORE_FILE))
}

fn check_store_files(data: &Path) -> Result<(), Refusal> {
    for name in STORE_FILES {
        files::regular(&data.join(name)).map_err(|_| Refusal::HereUnreadable)?;
    }
    Ok(())
}

fn execute(
    call: Call,
    mut lookup: impl FnMut(&str) -> Option<RestoreRunReply>,
    progress: &mut Progress<impl io::Write>,
    environment: Environment<
        impl FnOnce() -> String,
        impl FnOnce(&Path) -> io::Result<u64>,
        impl FnMut(Boundary) -> io::Result<()>,
    >,
) -> Result<Answer, AnswerError> {
    match perform(call, &mut lookup, progress, environment) {
        Ok(answer) => Ok(answer),
        Err(Error::Refusal(answer)) => Ok(*answer),
        Err(Error::Output(error)) => Err(error),
        Err(Error::File(error)) if error.kind() == io::ErrorKind::StorageFull => {
            Ok(no_room(None, None))
        }
        Err(Error::File(error)) => Ok(Answer::refused(codes::FOLDER_UNREADABLE, error.to_string())),
    }
}

#[derive(PartialEq)]
struct Confirmed {
    plan: Plan,
    step: Step,
}

fn confirmed(
    id: &str,
    phase: Phase,
    argument: &Path,
    lookup: &mut impl FnMut(&str) -> Option<RestoreRunReply>,
) -> Outcome<Confirmed> {
    let reply = lookup(id).ok_or_else(run_unknown)?;
    let (plan, step) = reply
        .verify_step_for(id, DEFAULT_MODULE_ID)
        .map_err(|_| run_unknown())?;
    let expected = if phase == Phase::Undo {
        &step.undo
    } else {
        &step.folder
    };
    if step.phase != phase || !argument.is_absolute() || expected.as_deref() != Some(argument) {
        return Err(run_unknown());
    }
    if phase != Phase::Undo
        && (step.document_sha256.is_none() || !step.undo.as_ref().is_some_and(|p| p.is_absolute()))
    {
        return Err(run_unknown());
    }
    Ok(Confirmed {
        plan: plan.clone(),
        step: step.clone(),
    })
}

fn perform(
    call: Call,
    lookup: &mut impl FnMut(&str) -> Option<RestoreRunReply>,
    progress: &mut Progress<impl io::Write>,
    env: Environment<
        impl FnOnce() -> String,
        impl FnOnce(&Path) -> io::Result<u64>,
        impl FnMut(Boundary) -> io::Result<()>,
    >,
) -> Outcome<Answer> {
    let (phase, argument) = match &call.kind {
        CallKind::Check { folder } => (Phase::Check, folder),
        CallKind::TakeOver { folder, .. } => (Phase::Place, folder),
        CallKind::Undo { folder } => (Phase::Undo, folder),
        CallKind::Here => unreachable!("--here is dispatched separately"),
    };
    let run = call.run.as_deref();
    let confirmation = run
        .map(|id| confirmed(id, phase, argument, lookup))
        .transpose()?;
    let store = match &confirmation {
        Some(confirmed) => step_store(&confirmed.step).map_err(|error| match error {
            DestinationError::Unconfirmed => run_unknown(),
            DestinationError::Missing => Error::Refusal(Box::new(no_destination())),
        })?,
        None => (env.manual_store)(),
    };
    let store = Path::new(&store);
    if !store.is_absolute() || store.file_name().is_none_or(|name| name != STORE_FILE) {
        return Err(Error::Refusal(Box::new(no_destination())));
    }
    let data = files::resolve_data_folder(store.parent().expect("absolute store has a parent"))
        .map_err(|_| Refusal::HereUnreadable)?;
    let named_folder = files::resolve_named_folder(argument)?;
    let mut boundary = env.boundary;
    if phase == Phase::Undo {
        let undo = Directory::private(named_folder)?;
        take_back(&data, &undo, &mut boundary)?;
        return Ok(Answer::new(AnswerResult::Undone, "The restore was undone."));
    }

    super::check_pending(&data)?;

    let _handoff_dir = Directory::open(named_folder.clone())?;
    let mut handoff = Handoff::open(&named_folder, DEFAULT_MODULE_ID)?;
    let undo_spelling = locate_undo(&handoff, confirmation.as_ref(), run)?;
    let undo = Directory::private(files::resolve_named_folder(&undo_spelling)?)?;
    validate_folders(&data, &undo)?;
    require_empty(&undo)?;
    let mut source = ledger::Source::from_handoff(&handoff)?;

    // Both the check and place must use the snapshot seen under the writer's
    // lease. `--replace` cannot authorize deleting spending records.
    let (data, _lease) = lock_destination(&data, &undo)?;
    super::check_pending(&data.path)?;
    require_empty(&undo)?;
    check_store_files(&data.path)?;
    ledger::check_here(&data.path, store.parent())?;
    let stages = StageNames::for_undo(&undo)?;
    stages.require_absent(&data)?;

    handoff.undo = Some(path_text(&undo_spelling)?.to_owned());
    // Only the service can vouch for a run id. Keep manual placements on the
    // first start's full integrity check even if a document claims a run id.
    handoff.restore_run = run.map(str::to_owned);
    let marker = restored_marker(&handoff)?;
    let needs = source
        .len
        .saturating_add(u64::try_from(marker.len()).unwrap() + 3);
    let available = (env.free_bytes)(&data.path)?;
    if available < needs {
        return Err(Error::Refusal(Box::new(no_room(
            Some(needs),
            Some(available),
        ))));
    }
    let verified_bytes = source.verify(progress)?;
    let mut answer = if phase == Phase::Check {
        source.check_schema(None)?;
        Answer::new(
            AnswerResult::WouldPlace,
            "The backup ledger can be placed here.",
        )
    } else {
        let staged = files::create_file(&data.path.join(&stages.ledger))?;
        boundary(Boundary::StageCreated)?;
        let ready = source
            .copy(staged, verified_bytes, progress)
            .and_then(|()| {
                source.check_schema(Some(&data.path.join(&stages.ledger)))?;
                data.sync()?;
                Ok(())
            });
        if let Err(error) = ready {
            data.remove_stage(&stages.ledger)?;
            return Err(error);
        }
        boundary(Boundary::LedgerStaged)?;
        if let (Some(id), Some(before)) = (run, confirmation) {
            if !confirmed(id, phase, argument, lookup).is_ok_and(|after| after == before) {
                data.remove_stage(&stages.ledger)?;
                return Err(run_unknown());
            }
        }
        boundary(Boundary::RunRechecked)?;
        place(&data, &undo, &stages, &marker, &mut boundary)?;
        Answer::new(
            AnswerResult::Placed,
            "The backup ledger was placed for the next start.",
        )
    };
    answer.undo = Some(undo_spelling);
    answer.needs_bytes = Some(needs);
    Ok(answer)
}

fn locate_undo(
    handoff: &Handoff,
    confirmation: Option<&Confirmed>,
    run: Option<&str>,
) -> Outcome<PathBuf> {
    let document_undo = handoff.undo.as_deref().map(Path::new);
    let undo = if let Some(confirmed) = confirmation {
        if confirmed.step.document_sha256.as_deref() != Some(&handoff.document_sha256()?)
            || handoff
                .restore_run
                .as_deref()
                .is_some_and(|id| Some(id) != run)
        {
            return Err(run_unknown());
        }
        let step_undo = confirmed.step.undo.as_deref().ok_or_else(run_unknown)?;
        if document_undo.is_some_and(|path| path != step_undo) {
            return Err(run_unknown());
        }
        handoff.check_source(&confirmed.plan)?;
        step_undo
    } else {
        document_undo.ok_or_else(|| files::invalid("The handoff does not name an undo folder."))?
    };
    Ok(if undo.is_absolute() {
        undo.to_path_buf()
    } else {
        files::absolute(undo)?
    })
}

fn path_text(path: &Path) -> io::Result<&str> {
    path.to_str()
        .ok_or_else(|| files::invalid("The restore path is not UTF-8."))
}

fn restored_marker(handoff: &Handoff) -> Outcome<Vec<u8>> {
    let damaged = || files::invalid("The restore marker could not be encoded.");
    let mut document = serde_json::to_value(handoff).map_err(|_| damaged())?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    document["restored_at_ms"] = u64::try_from(now.as_millis()).unwrap_or(u64::MAX).into();
    let marker = serde_json::to_vec(&document).map_err(|_| damaged())?;
    if marker.len() > MAX_DOCUMENT_BYTES {
        return Err(files::invalid("The restore marker is too large.").into());
    }
    Ok(marker)
}

fn no_room(needs: Option<u64>, available: Option<u64>) -> Answer {
    Answer::no_room(
        "There is not enough room to copy the backup ledger.",
        needs,
        available,
    )
}

fn require_empty(undo: &Directory) -> io::Result<()> {
    if fs::read_dir(&undo.path)?.next().transpose()?.is_some() {
        return Err(files::invalid("A placement requires an empty undo folder."));
    }
    Ok(())
}

fn validate_folders(data: &Path, undo: &Directory) -> Outcome<()> {
    let ancestor = files::existing_ancestor(data).map_err(|_| Refusal::HereUnreadable)?;
    if ancestor.volume()? != undo.volume()? {
        return Err(
            files::invalid("The ledger and undo folder must be on the same volume.").into(),
        );
    }
    let undo_identity = undo.identity()?;
    for path in ancestor.path.ancestors().filter(|path| path.is_absolute()) {
        if Directory::open(path.to_path_buf())?.identity()? == undo_identity {
            return Err(
                files::invalid("The undo folder cannot contain the destination ledger.").into(),
            );
        }
    }
    Ok(())
}

fn lock_destination(data: &Path, undo: &Directory) -> Outcome<(Directory, StoreLease)> {
    // The pinned lease library opens the lease file for writing; refuse a
    // redirected lease path before calling it, as for any other store file.
    if files::metadata(data)?.is_some() {
        for item in fs::read_dir(data)? {
            let path = item?.path();
            if path
                .extension()
                .is_some_and(|extension| extension == "lease")
            {
                files::regular(&path).map_err(|_| Refusal::HereUnreadable)?;
            }
        }
    }
    let descriptor = storage_descriptor_at_store(path_text(&data.join(STORE_FILE))?);
    let lease = acquire_store_lease(&descriptor).map_err(|error| match error {
        StoreError::Lease(LeaseError::Held { .. }) => {
            refused(codes::IN_USE, "The ledger is in use.")
        }
        _ => Refusal::HereUnreadable.into(),
    })?;
    let data = Directory::open(data.to_path_buf()).map_err(|_| Refusal::HereUnreadable)?;
    if data.volume()? != undo.volume()? {
        return Err(
            files::invalid("The ledger and undo folder must be on the same volume.").into(),
        );
    }
    Ok((data, lease))
}

struct StageNames {
    ledger: String,
    marker: String,
}

impl StageNames {
    fn for_undo(undo: &Directory) -> io::Result<Self> {
        // An empty undo folder must not remove another restore's staged
        // file. Identify the folder independently of aliases used to name it.
        let key = Sha256::digest(format!("{:?}", undo.identity()?));
        Ok(Self {
            ledger: format!(".astrocyte-restore-{key:x}.db.partial"),
            marker: format!(".astrocyte-restore-{key:x}.json.partial"),
        })
    }

    fn exists(&self, data: &Path) -> io::Result<bool> {
        let ledger = files::regular(&data.join(&self.ledger))?;
        let marker = files::regular(&data.join(&self.marker))?;
        Ok(ledger.is_some() || marker.is_some())
    }

    fn require_absent(&self, data: &Directory) -> io::Result<()> {
        if self.exists(&data.path)? {
            return Err(files::invalid(
                "Undo the interrupted placement before trying again.",
            ));
        }
        Ok(())
    }
}

fn place(
    data: &Directory,
    undo: &Directory,
    stages: &StageNames,
    marker: &[u8],
    boundary: &mut impl FnMut(Boundary) -> io::Result<()>,
) -> io::Result<()> {
    for name in STORE_FILES.into_iter().rev() {
        if files::regular(&data.path.join(name))?.is_some() {
            data.move_new(name, undo, name)?;
            boundary(Boundary::OldMoved(name))?;
        }
    }
    // Publish the witness only once all the old names are durably away.
    files::write_stage(&undo.path.join(EXCHANGED_STAGE), b"{}\n")?;
    boundary(Boundary::WitnessStaged)?;
    undo.move_new(EXCHANGED_STAGE, undo, EXCHANGED)?;
    boundary(Boundary::ExchangeRecorded)?;
    files::write_stage(&data.path.join(&stages.marker), marker)?;
    boundary(Boundary::MarkerStaged)?;
    data.move_new(&stages.marker, data, RESTORED_NAME)?;
    boundary(Boundary::MarkerPublished)?;
    data.move_new(&stages.ledger, data, STORE_FILE)?;
    boundary(Boundary::LedgerPublished)
}

fn take_back(
    data: &Path,
    undo: &Directory,
    boundary: &mut impl FnMut(Boundary) -> io::Result<()>,
) -> Outcome<()> {
    validate_folders(data, undo)?;
    let stages = StageNames::for_undo(undo)?;
    let taken_back = undo.path.join(TAKEN_BACK);
    let pending = matching_undo_marker(data, &taken_back)?;
    if !pending
        && fs::read_dir(&undo.path)?.next().transpose()?.is_none()
        && !stages.exists(data)?
        && files::regular(&data.join(UNDONE_STAGE))?.is_none()
    {
        return Ok(());
    }
    let (data, _lease) = lock_destination(data, undo)?;
    let recovery = Recovery::read(undo)?;
    stages.exists(&data.path)?;
    let pending = matching_undo_marker(&data.path, &taken_back)?;
    files::regular(&data.path.join(UNDONE_STAGE))?;
    match recovery {
        Recovery::NotExchanged | Recovery::NewFilesAway => check_collisions(undo, &data)?,
        Recovery::TakeBack => {
            take_new_files(&data, undo, boundary)?;
        }
    }
    for name in STORE_FILES {
        if files::regular(&undo.path.join(name))?.is_some() {
            undo.move_new(name, &data, name)?;
            boundary(Boundary::OldReturned(name))?;
        }
    }
    if data.remove_stage(&stages.ledger)? {
        boundary(Boundary::StageRemoved)?;
    }
    if data.remove_stage(&stages.marker)? {
        boundary(Boundary::MarkerStageRemoved)?;
    }
    if undo.remove_stage(EXCHANGED_STAGE)? {
        boundary(Boundary::WitnessStageRemoved)?;
    }
    if data.remove_stage(UNDONE_STAGE)? {
        boundary(Boundary::UndoneStageRemoved)?;
    }
    if !pending
        && files::regular(&taken_back.join(STORE_FILE))?.is_some()
        && files::regular(&taken_back.join(RESTORED_NAME))?.is_none()
    {
        // The restored marker stays until the first start succeeds. A copy
        // that never got that far has no new calls to count after undo.
        let marker = serde_json::to_vec(&Undone::new(taken_back)).map_err(io::Error::from)?;
        files::write_stage(&data.path.join(UNDONE_STAGE), &marker)?;
        boundary(Boundary::UndoneStaged)?;
        data.move_new(UNDONE_STAGE, &data, UNDONE_NAME)?;
        boundary(Boundary::UndonePublished)?;
    }
    Ok(())
}

fn matching_undo_marker(data: &Path, taken_back: &Path) -> io::Result<bool> {
    let pending = super::pending_undo(data)?;
    if pending && Undone::read(data)?.taken_back != taken_back {
        return Err(files::invalid(
            "The undo marker names a different taken-back folder.",
        ));
    }
    Ok(pending)
}

enum Recovery {
    NotExchanged,
    TakeBack,
    NewFilesAway,
}

impl Recovery {
    fn read(undo: &Directory) -> io::Result<Self> {
        for entry in fs::read_dir(&undo.path)? {
            let entry = entry?;
            match entry.file_name().to_str() {
                Some(TAKEN_BACK | TAKEN_BACK_STAGE) => {
                    let dir = Directory::private(entry.path())?;
                    for child in fs::read_dir(dir.path)? {
                        let child = child?;
                        if !child
                            .file_name()
                            .to_str()
                            .is_some_and(|name| STORE_FILES.contains(&name))
                        {
                            return Err(files::invalid(
                                "The taken-back folder contains an unexpected file.",
                            ));
                        }
                        files::regular(&child.path())?;
                    }
                }
                Some(name)
                    if STORE_FILES.contains(&name)
                        || matches!(name, EXCHANGED | EXCHANGED_STAGE) =>
                {
                    files::regular(&entry.path())?;
                }
                _ => {
                    return Err(files::invalid(
                        "The undo folder contains an unexpected file.",
                    ))
                }
            }
        }
        let exchanged = files::regular(&undo.path.join(EXCHANGED))?.is_some();
        let witness_stage = files::regular(&undo.path.join(EXCHANGED_STAGE))?.is_some();
        let taken_back = files::metadata(&undo.path.join(TAKEN_BACK))?.is_some();
        let partial = files::metadata(&undo.path.join(TAKEN_BACK_STAGE))?.is_some();
        match (exchanged, witness_stage, taken_back, partial) {
            (false, _, false, false) => Ok(Self::NotExchanged),
            (true, false, false, _) => Ok(Self::TakeBack),
            (true, false, true, false) => Ok(Self::NewFilesAway),
            _ => Err(files::invalid(
                "The undo folder contains conflicting restore files.",
            )),
        }
    }
}

fn take_new_files(
    data: &Directory,
    undo: &Directory,
    boundary: &mut impl FnMut(Boundary) -> io::Result<()>,
) -> io::Result<()> {
    let path = undo.path.join(TAKEN_BACK_STAGE);
    if files::metadata(&path)?.is_none() {
        // Check every source name before making any change to the undo folder.
        for name in STORE_FILES {
            files::regular(&data.path.join(name))?;
        }
        subc_os::create_private_directory_exclusive(&path)?;
        undo.sync()?;
        boundary(Boundary::TakeBackStarted)?;
    }
    let partial = Directory::private(path)?;
    if partial.volume()? != undo.volume()? {
        return Err(files::invalid(
            "The taken-back folder is on a different volume.",
        ));
    }
    check_collisions(data, &partial)?;
    for name in STORE_FILES.into_iter().rev() {
        if files::regular(&data.path.join(name))?.is_some() {
            data.move_new(name, &partial, name)?;
            boundary(Boundary::NewMoved(name))?;
        }
    }
    partial.sync()?;
    drop(partial);
    undo.move_new(TAKEN_BACK_STAGE, undo, TAKEN_BACK)?;
    boundary(Boundary::TakeBackPublished)
}

fn check_collisions(from: &Directory, to: &Directory) -> io::Result<()> {
    for name in STORE_FILES {
        let source = files::regular(&from.path.join(name))?;
        let target = files::regular(&to.path.join(name))?;
        if source.is_some() && target.is_some() {
            return Err(files::invalid(format!(
                "{name} already exists in both restore folders."
            )));
        }
    }
    Ok(())
}
