//! Filesystem operations for the stopped exchange. Keep directory handles for
//! the volume checks and for no-replace renames on Unix.

use std::{
    fs::{self, File, Metadata},
    io::{self, Write},
    path::{Component, Path, PathBuf},
};

pub(in crate::restore_check) fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

pub(super) fn absolute(path: &Path) -> io::Result<PathBuf> {
    let path: PathBuf = std::path::absolute(path)?.components().collect();
    if path.components().any(|part| part == Component::ParentDir) {
        return Err(invalid("Restore paths must not contain '..'."));
    }
    Ok(path)
}

/// A symlink above a named folder is part of the computer's layout. Resolve
/// that layout, but require the named handoff or undo folder itself to be real.
pub(super) fn resolve_named_folder(path: &Path) -> io::Result<PathBuf> {
    let path = absolute(path)?;
    if !metadata(&path)?.is_some_and(|meta| meta.is_dir()) {
        return Err(invalid("The restore folder is not a directory."));
    }
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) => Ok(parent.canonicalize()?.join(name)),
        _ => path.canonicalize(),
    }
}

/// The live writer also follows a link used as the data folder itself. For a
/// fresh install, resolve the existing part and leave the missing names alone.
pub(in crate::restore_check) fn resolve_data_folder(path: &Path) -> io::Result<PathBuf> {
    let path = absolute(path)?;
    for ancestor in path.ancestors().filter(|part| part.is_absolute()) {
        match fs::symlink_metadata(ancestor) {
            Ok(meta) if meta.is_dir() || is_link(&meta) => {
                let resolved = ancestor.canonicalize()?;
                Directory::open(resolved.clone())?;
                let missing = path.strip_prefix(ancestor).expect("an ancestor was opened");
                return Ok(resolved.join(missing));
            }
            Ok(_) => return Err(invalid("A restore folder is not a directory.")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Err(invalid("No parent of the data folder could be found."))
}

pub(super) fn metadata(path: &Path) -> io::Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) if is_link(&meta) => Err(invalid("Restore paths must not be links.")),
        Ok(meta) => Ok(Some(meta)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn is_link(meta: &Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    }
    #[cfg(unix)]
    meta.is_symlink()
}

pub(super) fn regular(path: &Path) -> io::Result<Option<Metadata>> {
    match metadata(path)? {
        Some(meta) if !meta.is_file() => Err(invalid("Expected a regular restore file.")),
        other => Ok(other),
    }
}

/// Even a new destination must have a link-free path to its existing parent.
pub(super) fn existing_ancestor(path: &Path) -> io::Result<Directory> {
    let mut existing = PathBuf::new();
    for piece in path.ancestors().collect::<Vec<_>>().into_iter().rev() {
        if !piece.is_absolute() {
            continue;
        }
        match metadata(piece)? {
            Some(meta) if meta.is_dir() => existing = piece.to_path_buf(),
            Some(_) => return Err(invalid("A restore folder is not a directory.")),
            None => break,
        }
    }
    Directory::open(existing)
}

pub(super) struct Directory {
    pub path: PathBuf,
    handle: File,
}

impl Directory {
    pub fn open(path: PathBuf) -> io::Result<Self> {
        let handle = subc_os::open_directory_nofollow_all(&path).map_err(open_error)?;
        Ok(Self { path, handle })
    }

    pub fn private(path: PathBuf) -> io::Result<Self> {
        let dir = Self::open(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let meta = dir.handle.metadata()?;
            if meta.uid() != subc_os::effective_uid() || meta.mode() & 0o077 != 0 {
                return Err(invalid("The undo folder must be private."));
            }
        }
        #[cfg(windows)]
        subc_os::windows_acl::verify_private_dir(&dir.path)?;
        Ok(dir)
    }

    pub fn volume(&self) -> io::Result<u64> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Ok(self.handle.metadata()?.dev())
        }
        #[cfg(windows)]
        Ok(u64::from(
            subc_os::retained_file_index(&self.handle)?.volume_serial,
        ))
    }

    pub fn identity(&self) -> io::Result<subc_os::RetainedFileIdentity> {
        subc_os::retained_file_identity(&self.handle)
    }

    pub fn move_new(&self, name: &str, to: &Self, new_name: &str) -> io::Result<()> {
        #[cfg(unix)]
        rustix::fs::renameat_with(
            &self.handle,
            name,
            &to.handle,
            new_name,
            rustix::fs::RenameFlags::NOREPLACE,
        )?;
        #[cfg(windows)]
        subc_os::durable_move_to_new_name(&self.path.join(name), &to.path.join(new_name))?;
        to.sync()?;
        self.sync()
    }

    pub fn sync(&self) -> io::Result<()> {
        #[cfg(unix)]
        self.handle.sync_all()?;
        // Windows moves use MoveFileEx with WRITE_THROUGH and without COPY_ALLOWED.
        Ok(())
    }

    pub fn remove_stage(&self, name: &str) -> io::Result<bool> {
        let path = self.path.join(name);
        if regular(&path)?.is_some() {
            fs::remove_file(path)?;
            self.sync()?;
            return Ok(true);
        }
        Ok(false)
    }
}

pub(in crate::restore_check) fn open_file(path: &Path) -> io::Result<File> {
    subc_os::open_regular_nofollow_all(path).map_err(open_error)
}

fn open_error(error: subc_os::OpenRegularError) -> io::Error {
    match error {
        subc_os::OpenRegularError::Io(error) => error,
        _ => invalid("Expected a link-free restore path."),
    }
}

pub(super) fn create_file(path: &Path) -> io::Result<File> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

pub(super) fn write_stage(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = create_file(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}
