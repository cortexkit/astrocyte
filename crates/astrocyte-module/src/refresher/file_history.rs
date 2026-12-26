//! End-of-file receipts. A receipt can avoid opening a transcript after a
//! start; it is not a resume point and says nothing about a changed file.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use astrocyte_core::clock::due;
use rusqlite::{params, Transaction};

use super::FileStat;
use crate::harness_paths::Unlisted;
use crate::refresher::SourceDrainError;
use crate::state::SharedState;

const SAVE_MS: i64 = 10 * 60 * 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Fingerprint {
    pub(crate) size_bytes: i64,
    pub(crate) modified_ns: i64,
    pub(crate) identity: String,
}

type Key = Vec<u8>;
type Saved = (Fingerprint, i64);
type Updates = HashMap<Key, Option<Saved>>;
pub(crate) type FileChanges = HashMap<PathBuf, Option<Fingerprint>>;

#[derive(Debug, Clone, Default)]
pub(crate) struct FileHistory {
    version: i64,
    saved_at: Option<i64>,
    saved: HashMap<Key, Saved>,
    cold: HashSet<Key>,
    pending: Updates,
}

fn key(path: &Path) -> &[u8] {
    path.as_os_str().as_encoded_bytes()
}

fn under_unlisted(path: &[u8], unlisted: &[Unlisted]) -> bool {
    let separator = |byte: &u8| *byte == b'/' || (cfg!(windows) && *byte == b'\\');
    unlisted.iter().any(|gap| {
        let folder = key(&gap.folder);
        path.strip_prefix(folder).is_some_and(|tail| {
            tail.is_empty()
                || folder.last().is_some_and(separator)
                || tail.first().is_some_and(separator)
        })
    })
}

impl FileHistory {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn retain_unread(
        &mut self,
        state: &SharedState,
        source: &str,
        version: i64,
        now: i64,
        files: &mut Vec<PathBuf>,
        unlisted: &[Unlisted],
        stop: &AtomicBool,
    ) -> Result<(), SourceDrainError> {
        if self.saved_at.is_none() {
            self.saved = state.with_conn(|conn| {
                let mut query = conn.prepare_cached("SELECT path,size_bytes,modified_ns,identity,reader_version FROM harness_file WHERE source_key=?1")
                    .map_err(|error| error.to_string())?;
                let rows = query.query_map([source], |row| Ok((row.get(0)?, (Fingerprint {
                    size_bytes: row.get(1)?, modified_ns: row.get(2)?, identity: row.get(3)?,
                }, row.get(4)?)))).map_err(|error| error.to_string())?;
                rows.collect::<Result<_, _>>().map_err(|error| error.to_string())
            })?;
            self.cold.extend(self.saved.keys().cloned());
            self.version = version;
            self.saved_at = Some(now);
        }
        if !(self.saved.is_empty() && self.pending.is_empty()) {
            let listed: HashSet<_> = files.iter().map(|path| key(path)).collect();
            for path in self
                .saved
                .keys()
                .chain(self.pending.keys())
                .filter(|path| !listed.contains(path.as_slice()) && !under_unlisted(path, unlisted))
                .cloned()
                .collect::<HashSet<_>>()
            {
                self.cold.remove(&path);
                self.update(path, None);
            }
        }
        if self.cold.is_empty() {
            return Ok(());
        }
        let mut unread = Vec::with_capacity(files.len());
        for path in std::mem::take(files) {
            if stop.load(Ordering::Relaxed) {
                return Err(SourceDrainError::Stopped);
            }
            let name = key(&path);
            if self.cold.contains(name) {
                let fits = self.saved.get(name).is_some_and(|(saved, version)| {
                    *version == self.version
                        && FileStat::checkpoint_stat(&path)
                            .ok()
                            .and_then(|stat| stat.fingerprint())
                            .as_ref()
                            == Some(saved)
                });
                if fits {
                    continue;
                }
                // This receipt no longer describes the file; the parser now
                // owns the path and may propose a new receipt after its write.
                self.cold.remove(name);
                self.update(name.to_vec(), None);
            }
            unread.push(path);
        }
        *files = unread;
        Ok(())
    }

    fn update(&mut self, path: Key, stamp: Option<Saved>) {
        if self.saved.get(&path) == stamp.as_ref() {
            self.pending.remove(&path);
        } else {
            self.pending.insert(path, stamp);
        }
    }

    fn adopt(&mut self, written: Updates, now: i64) {
        self.saved_at = Some(now);
        self.pending.clear();
        for (path, stamp) in written {
            if let Some(stamp) = stamp {
                self.saved.insert(path, stamp);
            } else {
                self.saved.remove(&path);
            }
        }
    }

    pub(crate) fn flush(&mut self, state: &SharedState, source: &str) -> Result<(), String> {
        if self.pending.is_empty() {
            return Ok(());
        }
        state.ordered_tail_write(|tx| {
            write(tx, source, &self.pending)?;
            Ok(((), true))
        })?;
        self.pending.clear();
        Ok(())
    }
}

/// Writes a batch's receipts with its calls, or leaves them pending for a later
/// write. Nothing from a failed batch reaches either the stored or pending map.
pub(crate) struct SaveFiles<'a> {
    pub(crate) history: &'a mut FileHistory,
    pub(crate) changes: &'a FileChanges,
    pub(crate) now: i64,
}

impl SaveFiles<'_> {
    pub(crate) fn has_work(&self) -> bool {
        !self.changes.is_empty()
            || (!self.history.pending.is_empty() && due(self.history.saved_at, SAVE_MS, self.now))
    }

    pub(super) fn write_if_due(
        &self,
        tx: &Transaction<'_>,
        source: &str,
        ledger_changed: bool,
        settled: &dyn Fn(&Path) -> bool,
    ) -> Result<Option<Updates>, String> {
        let history = &self.history;
        if history.saved_at.is_none()
            || (!ledger_changed && !due(history.saved_at, SAVE_MS, self.now))
        {
            return Ok(None);
        }
        let mut writes = history.pending.clone();
        for (path, fingerprint) in self.changes {
            let stamp = self.stamp(path, fingerprint, settled);
            let path = key(path);
            if history.saved.get(path) == stamp.as_ref() {
                writes.remove(path);
            } else {
                writes.insert(path.to_vec(), stamp);
            }
        }
        write(tx, source, &writes)?;
        Ok(Some(writes))
    }

    fn stamp(
        &self,
        path: &Path,
        fingerprint: &Option<Fingerprint>,
        settled: &dyn Fn(&Path) -> bool,
    ) -> Option<Saved> {
        let fingerprint = fingerprint.clone().filter(|_| settled(path))?;
        Some((fingerprint, self.history.version))
    }

    pub(super) fn committed(self, written: Option<Updates>, settled: &dyn Fn(&Path) -> bool) {
        if let Some(written) = written {
            self.history.adopt(written, self.now);
        } else if self.history.saved_at.is_some() {
            for (path, fingerprint) in self.changes {
                let stamp = self.stamp(path, fingerprint, settled);
                self.history.update(key(path).to_vec(), stamp);
            }
        }
    }
}

fn write(tx: &Transaction<'_>, source: &str, updates: &Updates) -> Result<(), String> {
    for (path, stamp) in updates {
        if let Some((stamp, version)) = stamp {
            tx.prepare_cached(
                "INSERT INTO harness_file (source_key,path,size_bytes,modified_ns,identity,reader_version)
                 VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(source_key,path) DO UPDATE
                 SET size_bytes=excluded.size_bytes,modified_ns=excluded.modified_ns,
                     identity=excluded.identity,reader_version=excluded.reader_version",
            ).and_then(|mut insert| insert.execute(params![source, path, stamp.size_bytes, stamp.modified_ns, stamp.identity, version]))
        } else {
            tx.prepare_cached("DELETE FROM harness_file WHERE source_key=?1 AND path=?2")
                .and_then(|mut delete| delete.execute(params![source, path]))
        }.map_err(|error| error.to_string())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A folder that can't be listed says nothing about its files, so their
    /// marks stay. A folder beside it whose name only begins the same is another.
    #[test]
    fn read_history_once_files_of_an_unlisted_folder_keep_their_marks() {
        let state = crate::state::test_state();
        let folder = PathBuf::from("chats/work");
        let names = ["chats/work/a", "chats/works/b", "chats/c"].map(PathBuf::from);
        let mark = |path: &Path| {
            let stamp = Fingerprint {
                size_bytes: 1,
                modified_ns: 1,
                identity: "1".into(),
            };
            (key(path).to_vec(), Some((stamp, 1)))
        };
        state
            .ordered_write(|tx| {
                write(tx, "omp", &names.iter().map(|name| mark(name)).collect())?;
                Ok(((), true))
            })
            .unwrap();
        let mut history = FileHistory::default();
        let unlisted = [Unlisted {
            folder,
            reason: "permission denied".into(),
        }];
        let stop = AtomicBool::new(false);
        history
            .retain_unread(&state, "omp", 1, 0, &mut vec![], &unlisted, &stop)
            .unwrap();
        history.flush(&state, "omp").unwrap();
        let kept = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT group_concat(CAST(path AS TEXT)) FROM harness_file",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(kept, "chats/work/a");
    }
}
