use std::{
    fs, io,
    path::{Component, Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use super::exchange::files;

pub(crate) const UNDONE_NAME: &str = "undone.json";
pub(super) const TAKEN_BACK: &str = "taken-back";
const FORMAT: &str = "astrocyte-undo-v1";

pub(crate) fn pending_undo(data: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(data.join(UNDONE_NAME)) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Undone {
    format: String,
    pub(crate) taken_back: PathBuf,
}

impl Undone {
    pub(crate) fn new(taken_back: PathBuf) -> Self {
        Self {
            format: FORMAT.into(),
            taken_back,
        }
    }

    pub(crate) fn read(data: &Path) -> io::Result<Self> {
        let file = files::open_file(&files::resolve_data_folder(data)?.join(UNDONE_NAME))?;
        let marker: Self = serde_json::from_reader(file).map_err(io::Error::from)?;
        if marker.format != FORMAT
            || !marker.taken_back.is_absolute()
            || marker
                .taken_back
                .file_name()
                .is_none_or(|name| name != TAKEN_BACK)
            || marker
                .taken_back
                .components()
                .any(|part| part == Component::ParentDir)
        {
            return Err(files::invalid(
                "The undo marker does not name a taken-back ledger.",
            ));
        }
        Ok(marker)
    }
}
