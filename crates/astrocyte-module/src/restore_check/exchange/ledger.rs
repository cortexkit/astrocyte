use std::{
    fs::{self, File},
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
};

use astrocyte_readers::sqlite_uri::sqlite_readonly_uri;
use cortexkit_restore::{
    answer::{codes, Progress},
    folder::{Destination, Handoff},
};
use sha2::{Digest, Sha256};

use super::{files, refused, Outcome, STORE_FILE};
use crate::restore_check::{
    check_destination, latest_schema, open_read_only, Refusal, FIRST_PUBLIC_SCHEMA,
};

pub(super) struct Source {
    path: PathBuf,
    relative: String,
    file: File,
    pub len: u64,
    declared_version: Option<u64>,
    digest: Option<String>,
}

impl Source {
    pub fn from_handoff(handoff: &Handoff) -> Outcome<Self> {
        let [entry] = handoff.entries.as_slice() else {
            return Err(files::invalid("Expected exactly one ledger entry.").into());
        };
        if entry.id != "astrocyte/store"
            || entry.destination() != Some(Destination::File(STORE_FILE))
        {
            return Err(files::invalid("The ledger entry must name the file store.db.").into());
        }
        let declared_version = entry.formats.get(STORE_FILE).copied();
        let root = handoff.entry(&entry.id)?;
        let (path, relative) = only_file(root)?;
        let file = files::open_file(&path)?;
        let len = file.metadata()?.len();
        if len == 0 {
            return Err(files::invalid("The backup ledger is empty.").into());
        }
        Ok(Self {
            path,
            relative,
            file,
            len,
            declared_version,
            digest: entry.digest.clone(),
        })
    }

    pub fn verify(&mut self, progress: &mut Progress<impl Write>) -> Outcome<u64> {
        if self.digest.is_some() {
            self.stream(None, 0, progress)?;
            Ok(self.len)
        } else {
            Ok(0)
        }
    }

    pub fn copy(
        &mut self,
        mut destination: File,
        verified_bytes: u64,
        progress: &mut Progress<impl Write>,
    ) -> Outcome<()> {
        // Hash again while copying so the bytes we put in place are the bytes
        // that matched the handoff, even if the source changed after verification.
        self.stream(Some(&mut destination), verified_bytes, progress)?;
        destination.sync_all()?;
        Ok(())
    }

    fn stream(
        &mut self,
        mut destination: Option<&mut File>,
        already_done: u64,
        progress: &mut Progress<impl Write>,
    ) -> Outcome<()> {
        self.file.rewind()?;
        let mut buffer = vec![0; 64 * 1024];
        let mut hash = self.digest.as_ref().map(|_| Sha256::new());
        let mut done = 0u64;
        loop {
            let count = self.file.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            done += u64::try_from(count).expect("buffer size fits u64");
            if done > self.len {
                return Err(files::invalid("The backup ledger changed while it was read.").into());
            }
            if let Some(file) = &mut destination {
                file.write_all(&buffer[..count])?;
            }
            if let Some(hash) = &mut hash {
                hash.update(&buffer[..count]);
            }
            progress.worked(already_done.saturating_add(done), None)?;
        }
        if done != self.len {
            return Err(files::invalid("The backup ledger changed while it was read.").into());
        }
        if let Some((hash, expected)) = hash.zip(self.digest.as_deref()) {
            // The folder digest for a single file hashes its lowercase hex
            // digest, two spaces, its path within the entry, and a newline.
            let line = format!("{:x}  {}\n", hash.finalize(), self.relative);
            if format!("{:x}", Sha256::digest(line)) != expected {
                return Err(files::invalid("The backup ledger does not match its digest.").into());
            }
        }
        Ok(())
    }

    pub fn check_schema(&self, staged: Option<&Path>) -> Outcome<()> {
        let path = staged.unwrap_or(&self.path);
        files::open_file(path)?;
        let db = open_read_only(&uri(path, false)?)
            .map_err(|_| files::invalid("The backup ledger could not be read."))?;
        let version: i64 = db
            .query_row(
                "SELECT max(version) FROM cortexkit_schema_version WHERE namespace='astrocyte'",
                [],
                |row| row.get(0),
            )
            .map_err(|_| files::invalid("The backup ledger has no readable schema version."))?;
        let version = u64::try_from(version)
            .map_err(|_| files::invalid("The backup ledger has a negative schema version."))?;
        if self
            .declared_version
            .is_some_and(|declared| declared != version)
        {
            return Err(
                files::invalid("The backup ledger disagrees with its declared schema.").into(),
            );
        }
        check_version(version)
    }
}

fn only_file(root: PathBuf) -> io::Result<(PathBuf, String)> {
    let mut file = None;
    let mut pending = vec![(root, String::new())];
    while let Some((dir, relative)) = pending.pop() {
        let _dir = files::Directory::open(dir.clone())?;
        for item in fs::read_dir(dir)? {
            let item = item?;
            let name = item.file_name();
            let name = name
                .to_str()
                .filter(|s| !s.contains(['\n', '\r', '\u{2028}', '\u{2029}']))
                .ok_or_else(|| files::invalid("The backup ledger file name is not valid."))?;
            let path = item.path();
            let meta = files::metadata(&path)?
                .ok_or_else(|| files::invalid("A file is missing from the backup ledger entry."))?;
            let relative = if relative.is_empty() {
                name.to_owned()
            } else {
                format!("{relative}/{name}")
            };
            if meta.is_dir() {
                pending.push((path, relative));
            } else if meta.is_file() && file.is_none() {
                file = Some((path, relative));
            } else {
                return Err(files::invalid(
                    "The backup ledger entry must contain only one file.",
                ));
            }
        }
    }
    file.ok_or_else(|| files::invalid("The backup ledger entry contains no file."))
}

fn check_version(version: u64) -> Outcome<()> {
    if version > latest_schema() {
        return Err(refused(
            codes::UPDATE_REQUIRED,
            "The backup requires a newer version.",
        ));
    }
    if version < FIRST_PUBLIC_SCHEMA {
        return Err(
            files::invalid("The backup ledger predates the first supported schema.").into(),
        );
    }
    Ok(())
}

fn uri(path: &Path, wal: bool) -> io::Result<String> {
    let mut uri = sqlite_readonly_uri(
        path.to_str()
            .ok_or_else(|| files::invalid("The path to the ledger is not UTF-8."))?,
    );
    uri.push_str(if wal {
        "&readonly_shm=1"
    } else {
        "&immutable=1"
    });
    Ok(uri)
}

/// Open a stopped ledger including its WAL. Do not recover a journal or let
/// SQLite create a WAL index on disk.
pub(crate) fn open_ledger(data: &Path) -> io::Result<Option<rusqlite::Connection>> {
    files::Directory::open(data.to_path_buf())?;
    let path = data.join(STORE_FILE);
    let log = data.join("store.db-wal");
    let journal = data.join("store.db-journal");
    let wal = files::regular(&log)?;
    let shm = files::regular(&data.join("store.db-shm"))?;
    let rollback = files::regular(&journal)?;
    let Some(db) = files::regular(&path)? else {
        if wal.is_some() || shm.is_some() || rollback.is_some() {
            return Err(files::invalid(
                "The ledger is missing but its side files remain.",
            ));
        }
        return Ok(None);
    };
    if rollback.is_some_and(|meta| meta.len() != 0) {
        let mut first = [0];
        files::open_file(&journal)?.read_exact(&mut first)?;
        if first != [0] {
            return Err(files::invalid("The ledger has an unfinished journal."));
        }
    }
    let wal = wal.is_some_and(|meta| meta.len() != 0);
    if wal {
        if db.len() < 512 || shm.is_none() {
            return Err(files::invalid(
                "The ledger's write-ahead log needs recovery.",
            ));
        }
        let mut header = [0; 32];
        files::open_file(&log)?.read_exact(&mut header)?;
        let magic = u32::from_be_bytes(header[..4].try_into().unwrap());
        let page = u32::from_be_bytes(header[8..12].try_into().unwrap());
        if magic & !1 != 0x377f_0682 || !page.is_power_of_two() || !(512..=65536).contains(&page) {
            return Err(files::invalid("The ledger's write-ahead log is damaged."));
        }
    }
    let conn = open_read_only(&uri(&path, wal)?).map_err(io::Error::other)?;
    Ok(Some(conn))
}

/// Doctor's advisory read refuses when it finds a lease. For the deciding
/// read we hold the writer's lease ourselves.
pub(super) fn check_here(data: &Path, named_data: Option<&Path>) -> Result<(), Refusal> {
    let Some(db) = open_ledger(data).map_err(|error| {
        error
            .get_ref()
            .and_then(|source| source.downcast_ref::<rusqlite::Error>())
            .map_or(Refusal::HereUnreadable, |error| {
                Refusal::from_sqlite(error, named_data)
            })
    })?
    else {
        return Ok(());
    };
    let snapshot = db
        .unchecked_transaction()
        .map_err(|error| Refusal::from_sqlite(&error, named_data))?;
    check_destination(&snapshot, named_data)
}
