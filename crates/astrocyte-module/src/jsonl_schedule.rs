//! Process-local read deadlines, published with the drain's committed resume points.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use astrocyte_core::clock::due;
use astrocyte_readers::file_identity::{inode_of, same_identity};

const QUIET_AFTER_MS: i64 = 60 * 60 * 1000;
const QUIET_CHECK_MS: i64 = 5 * 60 * 1000;

/// Whether the path's phase has come round since `checked`, or the clock went
/// backwards.
fn phase_passed(path: &Path, checked: i64, now: i64, interval: i64) -> bool {
    let phase = phase(path, interval);
    let wait = interval - (checked.rem_euclid(interval) - phase).rem_euclid(interval);
    due(Some(checked), wait, now)
}

pub(super) fn phase(path: &Path, interval: i64) -> i64 {
    // Match the resume cache's Path equality: redundant separators and '.'
    // components, plus '/' versus '\\' on Windows, must not move a deadline.
    // A new DefaultHasher has fixed keys for the life of this process.
    let mut hasher = DefaultHasher::new();
    path.hash(&mut hasher);
    i64::try_from(
        hasher.finish() % u64::try_from(interval).expect("positive verification interval"),
    )
    .expect("phase fits the interval")
}

#[derive(Debug, Clone)]
pub(crate) struct FileStat {
    pub(crate) len: u64,
    modified: Option<SystemTime>,
    identity: Option<(u64, u64)>,
    created: Option<SystemTime>,
    path_only: bool,
}

impl FileStat {
    /// Inspect a saved file without opening it for content.
    pub(crate) fn checkpoint_stat(path: &Path) -> std::io::Result<Self> {
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // A metadata-only handle can query the volume and file index even
            // though Rust's path metadata does not expose them on stable Rust.
            let file = std::fs::OpenOptions::new().access_mode(0).open(path)?;
            let metadata = file.metadata()?;
            Self::from_metadata(&metadata, inode_of(&file, &metadata), false)
        }
        #[cfg(not(windows))]
        {
            let metadata = astrocyte_readers::read_io::metadata(path)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if metadata.permissions().mode() & 0o444 == 0 {
                    return Err(std::io::ErrorKind::PermissionDenied.into());
                }
            }
            let identity = astrocyte_readers::file_identity::metadata_identity(&metadata);
            Self::from_metadata(&metadata, identity, false)
        }
    }

    pub(crate) fn fingerprint(&self) -> Option<super::harness_drain::file_history::Fingerprint> {
        Self::fingerprint_of(self.len, self.modified, self.identity)
    }

    pub(crate) fn fingerprint_of(
        len: u64,
        modified: Option<SystemTime>,
        identity: Option<(u64, u64)>,
    ) -> Option<super::harness_drain::file_history::Fingerprint> {
        let modified = modified?;
        let modified_ns = match modified.duration_since(std::time::UNIX_EPOCH) {
            Ok(age) => i64::try_from(age.as_nanos()).ok()?,
            Err(error) => i64::try_from(error.duration().as_nanos())
                .ok()?
                .checked_neg()?,
        };
        // Not the device: its number can change with a restart of the computer or
        // a remount, and then every chat would be read again. The same path, file
        // number, size and time to the nanosecond are the same file.
        let (_, index) = identity?;
        Some(super::harness_drain::file_history::Fingerprint {
            size_bytes: i64::try_from(len).ok()?,
            modified_ns,
            identity: format!("{index:016x}"),
        })
    }

    pub(crate) fn same_file_and_size(&self, other: &Self) -> bool {
        self.len == other.len && self.same_file(other)
    }

    pub(crate) fn fast_changed(&self, previous: Option<&WindowSchedule>, _now_ms: i64) -> bool {
        previous.is_none_or(|window| !self.same(&window.stat))
    }

    /// Whether the file's own time says it was last changed at least
    /// `QUIET_AFTER_MS` before `now`. A time in the future doesn't say that.
    fn last_changed_long_ago(&self, now: i64) -> bool {
        self.modified_ms()
            .is_some_and(|modified| now.saturating_sub(modified) >= QUIET_AFTER_MS)
    }

    fn modified_ms(&self) -> Option<i64> {
        self.modified
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .and_then(|age| i64::try_from(age.as_millis()).ok())
    }

    pub(crate) fn read(path: &Path) -> std::io::Result<Self> {
        let file = astrocyte_readers::read_io::open(path)?;
        let metadata = astrocyte_readers::read_io::file_metadata(&file)?;
        Self::from_metadata(&metadata, inode_of(&file, &metadata), false)
    }

    pub(crate) fn read_in_lane(
        path: &Path,
        mode: super::harness_drain::DrainMode,
    ) -> std::io::Result<Self> {
        if mode.is_full() {
            return Self::read(path);
        }
        let metadata = astrocyte_readers::read_io::symlink_metadata(path)?;
        if !metadata.is_file() {
            return Err(std::io::Error::other(
                "cached transcript is no longer a regular file",
            ));
        }
        #[cfg(unix)]
        let identity = {
            use std::os::unix::fs::MetadataExt;
            Some((metadata.dev(), metadata.ino()))
        };
        #[cfg(not(unix))]
        let identity = None;
        Self::from_metadata(&metadata, identity, true)
    }

    fn from_metadata(
        metadata: &std::fs::Metadata,
        identity: Option<(u64, u64)>,
        path_only: bool,
    ) -> std::io::Result<Self> {
        let stat = Self {
            len: metadata.len(),
            modified: metadata.modified().ok(),
            identity,
            path_only,
            created: {
                #[cfg(windows)]
                {
                    use std::os::windows::fs::MetadataExt;
                    (metadata.creation_time() != 0)
                        .then(|| metadata.created().ok())
                        .flatten()
                }
                #[cfg(not(windows))]
                {
                    metadata.created().ok()
                }
            },
        };
        #[cfg(test)]
        {
            AFTER_STAT.with(|hook| {
                if let Some(hook) = hook.borrow_mut().take() {
                    hook();
                }
            });
            if let Some(fake) = STAT_OVERRIDE.with(|value| value.borrow().clone()) {
                return Ok(fake);
            }
        }
        Ok(stat)
    }

    fn same(&self, other: &Self) -> bool {
        self.len == other.len
            && self.modified.is_some()
            && self.modified == other.modified
            && self.same_file(other)
    }

    fn same_file(&self, other: &Self) -> bool {
        if self.identity.is_some() && other.identity.is_some() {
            return same_identity(self.identity, other.identity);
        }
        // Unix path metadata carries device/inode. Windows fast reads use only
        // creation time as a replacement hint: equal size, mtime and creation
        // time can hide a replacement until a full tick checks handle identity.
        cfg!(windows) && self.path_only && self.created.is_some() && self.created == other.created
    }
}

#[cfg(test)]
thread_local! {
    // Simulate stale file metadata and a stop after stat, before the drain commits.
    static STAT_OVERRIDE: std::cell::RefCell<Option<FileStat>> = const { std::cell::RefCell::new(None) };
    static AFTER_STAT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn after_next_stat(hook: impl FnOnce() + 'static) {
    AFTER_STAT.with(|slot| assert!(slot.borrow_mut().replace(Box::new(hook)).is_none()));
}

/// Drop a hook that no file read has run.
#[cfg(test)]
pub(crate) fn disarm_after_stat() {
    AFTER_STAT.with(|slot| slot.borrow_mut().take());
}

#[derive(Debug, Clone)]
pub(crate) struct WindowSchedule {
    stat: FileStat,
    /// When this process first read the file or last saw it change.
    changed_ms: i64,
    /// The file was already old when it was first read to its end, and has not
    /// changed since. Its quiet hour is over before this process saw it.
    old_when_first_read: bool,
    checked_ms: i64,
    ready: bool,
}

impl WindowSchedule {
    pub(crate) fn checkpoint(
        &self,
        path: &Path,
    ) -> Option<super::harness_drain::file_history::Fingerprint> {
        self.ready
            .then(|| self.stat.fingerprint())
            .flatten()
            .filter(|before| {
                FileStat::checkpoint_stat(path)
                    .ok()
                    .and_then(|after| after.fingerprint())
                    .as_ref()
                    == Some(before)
            })
    }

    /// Skip decompression when the archive has not changed.
    pub(crate) fn defer_archive(&self, stat: &FileStat) -> bool {
        self.ready && stat.same(&self.stat)
    }

    /// Whether a quiet file's content check can wait for the next occurrence of
    /// its path's five-minute phase.
    pub(crate) fn defer(&self, path: &Path, stat: &FileStat, now: i64) -> bool {
        // One quiet hour avoids backing off pauses in active sessions.
        // Stat can only wake a file early; it never renews the content deadline.
        self.ready
            && stat.same(&self.stat)
            && (self.old_when_first_read || now.saturating_sub(self.changed_ms) >= QUIET_AFTER_MS)
            && !phase_passed(path, self.checked_ms, now, QUIET_CHECK_MS)
    }

    pub(crate) fn after_read(
        previous: Option<&Self>,
        stat: FileStat,
        now: i64,
        unchanged: bool,
        ready: bool,
    ) -> Self {
        let kept = previous.filter(|previous| {
            unchanged && stat.same(&previous.stat) && now >= previous.checked_ms
        });
        // Only the read that first reaches the end of the file may trust its
        // time. A later change is seen in the content, and then the file is
        // active even if its time says otherwise.
        let first_complete_read = ready && previous.is_none_or(|previous| !previous.ready);
        let old_when_first_read = kept.is_some_and(|previous| previous.old_when_first_read)
            || (first_complete_read && stat.last_changed_long_ago(now));
        Self {
            stat,
            changed_ms: kept.map_or(now, |previous| previous.changed_ms),
            old_when_first_read,
            checked_ms: now,
            ready,
        }
    }
}

/// Index both clocks that can make a file hot. Range queries avoid walking
/// cold paths, and remain valid if the wall clock moves backwards.
#[derive(Debug, Clone, Default)]
pub(crate) struct WindowSchedules {
    windows: HashMap<PathBuf, WindowSchedule>,
    changed: BTreeMap<i64, BTreeSet<PathBuf>>,
    modified: BTreeMap<i64, BTreeSet<PathBuf>>,
}

impl WindowSchedules {
    pub(crate) fn get(&self, path: &Path) -> Option<&WindowSchedule> {
        self.windows.get(path)
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.windows.is_empty()
    }

    pub(crate) fn insert(&mut self, path: PathBuf, window: WindowSchedule) {
        let changed = window.changed_ms;
        let modified = window.stat.modified_ms();
        if let Some(old) = self.windows.insert(path.clone(), window) {
            remove_from_index(&mut self.changed, old.changed_ms, &path);
            if let Some(modified) = old.stat.modified_ms() {
                remove_from_index(&mut self.modified, modified, &path);
            }
        }
        self.changed
            .entry(changed)
            .or_default()
            .insert(path.clone());
        if let Some(modified) = modified {
            self.modified.entry(modified).or_default().insert(path);
        }
    }

    pub(crate) fn paths(&self) -> impl Iterator<Item = &PathBuf> {
        self.windows.keys()
    }

    pub(crate) fn hot_paths(&self, now: i64) -> Vec<PathBuf> {
        let oldest = now.saturating_sub(QUIET_CHECK_MS);
        self.changed
            .range(oldest..)
            .chain(self.modified.range(oldest..=now))
            .flat_map(|(_, paths)| paths)
            .inspect(|_| {
                #[cfg(test)]
                super::harness_drain::note_fast_file_visit();
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .cloned()
            .collect()
    }

    pub(crate) fn remove(&mut self, path: &Path) {
        if let Some(old) = self.windows.remove(path) {
            remove_from_index(&mut self.changed, old.changed_ms, path);
            if let Some(modified) = old.stat.modified_ms() {
                remove_from_index(&mut self.modified, modified, path);
            }
        }
    }

    pub(crate) fn retain(&mut self, keep: impl Fn(&PathBuf) -> bool) {
        let gone: Vec<PathBuf> = self
            .windows
            .keys()
            .filter(|path| !keep(path))
            .cloned()
            .collect();
        for path in gone {
            self.remove(&path);
        }
    }

    pub(crate) fn extend(&mut self, other: Self) {
        for (path, window) in other.windows {
            self.insert(path, window);
        }
    }
}

fn remove_from_index(index: &mut BTreeMap<i64, BTreeSet<PathBuf>>, time: i64, path: &Path) {
    if let std::collections::btree_map::Entry::Occupied(mut entry) = index.entry(time) {
        entry.get_mut().remove(path);
        if entry.get().is_empty() {
            entry.remove();
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn full_stat_never_reuses_an_unknown_handle_identity() {
        let stat = super::FileStat {
            len: 1,
            modified: Some(std::time::UNIX_EPOCH),
            created: Some(std::time::UNIX_EPOCH),
            identity: None,
            path_only: false,
        };
        let window = super::WindowSchedule::after_read(None, stat.clone(), 0, false, true);
        let path = std::path::Path::new("session.jsonl");
        assert!(!window.defer(path, &stat, 60 * 60 * 1000));
        assert!(!window.defer_archive(&stat));
        assert!(!stat.same(&stat));
        let mut fast = stat.clone();
        fast.path_only = true;
        assert_eq!(fast.same(&stat), cfg!(windows));
        assert_eq!(fast.fast_changed(Some(&window), 1), !cfg!(windows));
        let mut fast_window = super::WindowSchedule::after_read(None, fast, 0, false, true);
        fast_window.changed_ms = -60 * 60 * 1000;
        assert!(!fast_window.defer(path, &stat, 1));
    }
    use super::*;
    use crate::refresher::{
        claude_code_source::ClaudeCodeSource, codex_source::CodexSource,
        gemini_source::GeminiSource, kimi_source::KimiSource, omp_source::OmpSource,
        pi_source::PiSource, SourceDrainError,
    };
    use crate::state::{test_state, SharedState};
    use std::sync::atomic::AtomicBool;

    const DAY: i64 = 86_400_000;
    const HOUR: i64 = 3_600_000;
    const FIVE_MINUTES: i64 = 300_000;

    struct Tick {
        hashed: u64,
        recorded: usize,
        quarantined: usize,
    }

    enum Reader {
        Pi(Box<PiSource>),
        Claude(ClaudeCodeSource),
        Codex(CodexSource),
        Omp(OmpSource),
        Kimi(KimiSource),
        Gemini(GeminiSource),
    }

    impl Reader {
        fn flush(&self, state: &SharedState) {
            let source: &dyn crate::refresher::harness_drain::HarnessSource = match self {
                Self::Pi(source) => &**source,
                Self::Claude(source) => source,
                Self::Codex(source) => source,
                Self::Omp(source) => source,
                Self::Kimi(source) => source,
                Self::Gemini(source) => source,
            };
            source.flush_history(state).unwrap();
        }

        fn restart(&self, root: &Path) -> Self {
            match self {
                Self::Pi(_) => Self::Pi(Box::new(PiSource::at(root.join("pi")))),
                Self::Claude(_) => Self::Claude(ClaudeCodeSource::at(root.join("claude"))),
                Self::Codex(_) => Self::Codex(CodexSource::at(root.join("codex"))),
                Self::Omp(_) => Self::Omp(OmpSource::at(root.join("omp"))),
                Self::Kimi(_) => Self::Kimi(KimiSource::at(root.join("kimi"))),
                Self::Gemini(_) => Self::Gemini(GeminiSource::at(root.join("gemini"))),
            }
        }

        fn key(&self) -> &str {
            match self {
                Self::Pi(_) => "pi",
                Self::Claude(_) => "claude-code",
                Self::Codex(_) => "codex",
                Self::Omp(_) => "omp",
                Self::Kimi(_) => "kimi",
                Self::Gemini(_) => "gemini",
            }
        }

        fn drain(
            &self,
            state: &SharedState,
            now: i64,
            stop: &AtomicBool,
        ) -> Result<Tick, SourceDrainError> {
            macro_rules! tick {
                ($source:expr) => {
                    $source.drain(state, now, stop).map(|outcome| Tick {
                        hashed: outcome.hashed_bytes,
                        recorded: outcome.rows_recorded,
                        quarantined: outcome.quarantined_redeliveries,
                    })
                };
            }
            match self {
                Self::Pi(source) => tick!(source),
                Self::Claude(source) => tick!(source),
                Self::Codex(source) => tick!(source),
                Self::Omp(source) => tick!(source),
                Self::Kimi(source) => tick!(source),
                Self::Gemini(source) => tick!(source),
            }
        }

        fn record(&self, id: &str, input: u64) -> String {
            match self {
                Self::Pi(_) => pi_record(id, input),
                Self::Claude(_) => format!("{{\"type\":\"assistant\",\"timestamp\":\"2026-09-01T00:00:01Z\",\"requestId\":\"{id}\",\"sessionId\":\"session\",\"cwd\":\"/work\",\"message\":{{\"id\":\"msg-{id}\",\"model\":\"claude-sonnet-4\",\"stop_reason\":\"end_turn\",\"usage\":{{\"input_tokens\":{input},\"cached_input_tokens\":0,\"output_tokens\":7,\"reasoning_output_tokens\":0}}}}}}\n"),
                Self::Codex(_) => format!("{{\"timestamp\":\"2026-09-01T00:00:01Z\",\"type\":\"event_msg\",\"payload\":{{\"type\":\"task_started\",\"turn_id\":\"{id}\"}}}}\n{{\"type\":\"turn_context\",\"payload\":{{\"turn_id\":\"{id}\",\"model\":\"gpt-5\"}}}}\n{{\"timestamp\":\"2026-09-01T00:00:02Z\",\"type\":\"event_msg\",\"payload\":{{\"type\":\"token_count\",\"info\":{{\"total_token_usage\":{{\"input_tokens\":{input},\"cached_input_tokens\":0,\"output_tokens\":7,\"reasoning_output_tokens\":0}},\"last_token_usage\":{{\"input_tokens\":{input},\"cached_input_tokens\":0,\"output_tokens\":7,\"reasoning_output_tokens\":0}}}}}}}}\n"),
                Self::Omp(_) => format!("{{\"type\":\"message\",\"id\":\"{id}\",\"timestamp\":\"2026-09-01T00:00:01Z\",\"message\":{{\"role\":\"assistant\",\"provider\":\"openai-codex\",\"model\":\"gpt-5\",\"usage\":{{\"input\":{input},\"output\":7}},\"stopReason\":\"stop\",\"responseId\":\"resp-{id}\"}}}}\n"),
                Self::Kimi(_) => format!("{{\"timestamp\":1771258960.612596,\"message\":{{\"type\":\"StatusUpdate\",\"payload\":{{\"token_usage\":{{\"input_other\":{input},\"output\":7,\"input_cache_read\":0,\"input_cache_creation\":0}},\"message_id\":\"{id}\"}}}}}}\n"),
                Self::Gemini(_) => format!("{{\"id\":\"{id}\",\"timestamp\":\"2026-09-01T00:00:01Z\",\"type\":\"gemini\",\"tokens\":{{\"input\":{input},\"output\":7,\"cached\":0,\"thoughts\":0,\"tool\":0}},\"model\":\"gemini-3-flash-preview\"}}\n"),
            }
        }
    }

    fn pi_record(id: &str, input: u64) -> String {
        format!("{{\"type\":\"message\",\"id\":\"entry-{id}\",\"timestamp\":\"2026-09-01T00:00:01Z\",\"message\":{{\"role\":\"assistant\",\"provider\":\"anthropic\",\"model\":\"claude-sonnet-4\",\"responseId\":\"{id}\",\"usage\":{{\"input\":{input},\"output\":7}}}}}}\n")
    }

    fn fixtures(root: &Path, large: bool) -> Vec<(Reader, std::path::PathBuf, String)> {
        let session = "{\"type\":\"session\",\"version\":3,\"id\":\"session\",\"cwd\":\"/work\",\"timestamp\":\"2026-09-01T00:00:00Z\"}\n";
        let mut result = Vec::new();
        for (reader, relative, header) in [
            (Reader::Pi(Box::new(PiSource::at(root.join("pi")))), "pi/session.jsonl", session),
            (Reader::Claude(ClaudeCodeSource::at(root.join("claude"))), "claude/project/session.jsonl", ""),
            (Reader::Codex(CodexSource::at(root.join("codex"))), "codex/sessions/rollout.jsonl", "{\"type\":\"session_meta\",\"payload\":{\"id\":\"session\",\"cwd\":\"/work\",\"model_provider\":\"openai\"}}\n"),
            (Reader::Omp(OmpSource::at(root.join("omp"))), "omp/session.jsonl", session),
            (Reader::Kimi(KimiSource::at(root.join("kimi"))), "kimi/project/session/wire.jsonl", ""),
            (Reader::Gemini(GeminiSource::at(root.join("gemini"))), "gemini/proj/chats/session-test.jsonl", "{\"sessionId\":\"session\",\"projectHash\":\"project\",\"kind\":\"main\"}\n"),
        ] {
            // With the separators that a folder listing gives, also on Windows.
            let path: std::path::PathBuf = root.join(relative).components().collect();
            let mut contents = format!("{header}{}", reader.record("one", 11));
            if large {
                contents.push_str(&format!("{{\"type\":\"padding\",\"text\":\"{}\"}}\n", "x".repeat(131_072)));
            }
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, &contents).unwrap();
            result.push((reader, path, contents));
        }
        result
    }

    fn success(state: &SharedState, key: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT last_success_ms FROM source_runtime WHERE source_key=?1",
                    [key],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn count(state: &SharedState, table: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn assert_changed_payload(state: &SharedState) {
        let changed: i64 = state.with_conn(|conn| conn.query_row(
            "SELECT COUNT(*) FROM rejected_delivery, json_tree(incoming_payload) WHERE json_tree.key='quantity_units' AND json_tree.atom=19",
            [], |row| row.get(0),
        ).map_err(|error| error.to_string())).unwrap();
        assert!(changed > 0, "the changed quantity must reach quarantine");
    }

    struct FakeStat;
    impl FakeStat {
        fn set(stat: FileStat) -> Self {
            STAT_OVERRIDE.with(|value| *value.borrow_mut() = Some(stat));
            Self
        }
    }
    impl Drop for FakeStat {
        fn drop(&mut self) {
            STAT_OVERRIDE.with(|value| *value.borrow_mut() = None);
        }
    }

    #[test]
    fn failed_legacy_transcript_retries_without_blocking_a_healthy_file() {
        use crate::refresher::harness_drain::HarnessSource;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let (reader, path, contents) = fixtures(root, false)
            .into_iter()
            .find(|(reader, _, _)| reader.key() == "omp")
            .unwrap();
        let Reader::Omp(source) = &reader else {
            unreachable!()
        };
        let healthy = path.with_file_name("z-healthy.jsonl");
        std::fs::write(
            &healthy,
            contents
                .replace("resp-one", "resp-two")
                .replace("\"id\":\"one\"", "\"id\":\"two\""),
        )
        .unwrap();
        let disappearing = path.clone();
        AFTER_STAT.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                std::fs::remove_file(disappearing).unwrap()
            }));
        });
        let state = test_state();
        let stop = AtomicBool::new(false);
        let reason = source
            .drain_for_health(&state, 100, &stop)
            .unwrap()
            .unwrap();
        assert!(reason.contains("read Oh My Pi session"), "{reason}");
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(count(&state, "harness_file"), 1);
        std::fs::write(&path, contents).unwrap();
        let retried = source.drain(&state, 101, &stop).unwrap();
        assert!(retried.read_errors.is_empty());
        assert_eq!(retried.rows_recorded, 1);
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(count(&state, "harness_file"), 2);
    }

    #[test]
    fn read_history_once_chat_start_opens_nothing_but_same_stat_replacement_wakes_it() {
        let temp = tempfile::tempdir().unwrap();
        let stop = AtomicBool::new(false);
        let at = 1_800_000_000_000;
        for (reader, path, contents) in fixtures(temp.path(), false) {
            let key = reader.key();
            let state = test_state();
            set_modified_ms(&path, at);
            assert_eq!(
                reader.drain(&state, at, &stop).unwrap().recorded,
                1,
                "{key}"
            );
            assert_eq!(count(&state, "harness_file"), 1, "{key}");

            let restarted = reader.restart(temp.path());
            astrocyte_readers::read_io::reset_counts();
            let quiet = restarted.drain(&state, at + 1, &stop).unwrap();
            assert_eq!(quiet.hashed, 0, "{key}");
            assert_eq!(astrocyte_readers::read_io::counts().file_opens, 0, "{key}");

            let replacement = contents.replace("one", "two");
            assert_eq!(contents.len(), replacement.len());
            std::fs::rename(&path, path.with_extension("old")).unwrap();
            std::fs::write(&path, replacement).unwrap();
            set_modified_ms(&path, at);
            assert_eq!(
                restarted.drain(&state, at + 2, &stop).unwrap().recorded,
                1,
                "{key}"
            );
            assert_eq!(count(&state, "usage_event"), 2, "{key}");

            // The mark of an older version says nothing about what this one reads.
            state
                .with_conn(|conn| {
                    conn.execute("UPDATE harness_file SET reader_version=0", [])
                        .map_err(|error| error.to_string())
                })
                .unwrap();
            for opens in [true, false] {
                let updated = reader.restart(temp.path());
                astrocyte_readers::read_io::reset_counts();
                assert_eq!(updated.drain(&state, at + 3, &stop).unwrap().recorded, 0);
                let opened = astrocyte_readers::read_io::counts().file_opens > 0;
                assert_eq!(opened, opens, "{key}");
                updated.flush(&state);
            }
        }
    }

    /// Device numbers follow the order in which disks are found, so they can
    /// change with every start of the computer.
    #[test]
    fn read_history_once_another_device_number_is_still_the_same_file() {
        let at = |seconds| Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds));
        let read = FileStat::fingerprint_of(10, at(5), Some((1, 7)));
        assert!(read.is_some());
        assert_eq!(read, FileStat::fingerprint_of(10, at(5), Some((2, 7))));
        for other in [
            FileStat::fingerprint_of(10, at(5), Some((1, 8))),
            FileStat::fingerprint_of(10, at(6), Some((1, 7))),
            FileStat::fingerprint_of(11, at(5), Some((1, 7))),
        ] {
            assert_ne!(read, other);
        }
        assert_eq!(FileStat::fingerprint_of(10, None, Some((1, 7))), None);
        assert_eq!(FileStat::fingerprint_of(10, at(5), None), None);
    }

    /// Switching a source off removes its `source_runtime` row, and so does a
    /// folder on a disk that is not there. Neither makes read chats unread.
    #[test]
    fn read_history_once_a_source_that_comes_back_opens_nothing() {
        let temp = tempfile::tempdir().unwrap();
        let stop = AtomicBool::new(false);
        for (reader, path, _) in fixtures(temp.path(), false) {
            let key = reader.key();
            let state = test_state();
            assert_eq!(reader.drain(&state, 10, &stop).unwrap().recorded, 1);
            crate::refresher::harness_drain::remove_runtime_row(&state, key).unwrap();
            assert_eq!(count(&state, "harness_file"), 1, "{key}: switched off");

            let root = temp.path().join(match key {
                "claude-code" => "claude",
                other => other,
            });
            let away = temp.path().join("away");
            std::fs::rename(&root, &away).unwrap();
            let restarted = reader.restart(temp.path());
            assert_eq!(restarted.drain(&state, 11, &stop).unwrap().recorded, 0);
            std::fs::rename(&away, &root).unwrap();
            assert!(path.exists());
            astrocyte_readers::read_io::reset_counts();
            restarted.drain(&state, 12, &stop).unwrap();
            assert_eq!(astrocyte_readers::read_io::counts().file_opens, 0, "{key}");
        }
    }

    #[test]
    fn read_history_once_incomplete_line_and_open_call_are_not_saved() {
        let temp = tempfile::tempdir().unwrap();
        let stop = AtomicBool::new(false);
        for (reader, path, contents) in fixtures(temp.path(), false) {
            let state = test_state();
            let key = reader.key();
            let incomplete = if key == "claude-code" {
                contents.replace("\"end_turn\"", "null")
            } else {
                contents.strip_suffix("}\n").unwrap().to_owned()
            };
            std::fs::write(&path, &incomplete).unwrap();
            reader.drain(&state, 10, &stop).unwrap();
            assert_eq!(count(&state, "harness_file"), 0, "{key}");
            let restarted = reader.restart(temp.path());
            astrocyte_readers::read_io::reset_counts();
            restarted.drain(&state, 11, &stop).unwrap();
            assert!(astrocyte_readers::read_io::counts().file_opens > 0, "{key}");
            std::fs::write(&path, contents).unwrap();
            assert_eq!(
                restarted.drain(&state, 12, &stop).unwrap().recorded,
                1,
                "{key}"
            );
            assert_eq!(count(&state, "harness_file"), 1, "{key}");
        }
    }

    #[test]
    fn read_history_once_file_receipt_follows_commit_and_idle_marks_stay_batched() {
        use crate::refresher::harness_drain::write_tick_marks;
        let temp = tempfile::tempdir().unwrap();
        let (reader, path, _) = fixtures(temp.path(), false)
            .into_iter()
            .find(|(reader, _, _)| reader.key() == "omp")
            .unwrap();
        let state = test_state();
        let stop = AtomicBool::new(false);
        let sql = |sql| {
            state
                .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
                .unwrap()
        };
        sql("CREATE TRIGGER refuse_history BEFORE INSERT ON usage_event BEGIN SELECT RAISE(ABORT,'test rollback'); END;");
        assert!(reader.drain(&state, 100, &stop).is_err());
        assert_eq!(count(&state, "usage_event"), 0);
        assert_eq!(count(&state, "harness_file"), 0);
        sql("DROP TRIGGER refuse_history");
        let restarted = reader.restart(temp.path());
        assert_eq!(restarted.drain(&state, 101, &stop).unwrap().recorded, 1);
        assert_eq!(count(&state, "harness_file"), 1);

        sql("CREATE TRIGGER refuse_receipt BEFORE INSERT ON harness_file BEGIN SELECT RAISE(ABORT,'no idle receipt write'); END;");
        state.tick_marks().begin();
        assert_eq!(restarted.drain(&state, 102, &stop).unwrap().recorded, 0);
        assert_eq!(success(&state, "omp"), 101);
        assert!(write_tick_marks(&state).is_empty());
        assert_eq!(success(&state, "omp"), 102);
        sql("DROP TRIGGER refuse_receipt");

        std::fs::remove_file(path).unwrap();
        restarted.drain(&state, 600_102, &stop).unwrap();
        assert_eq!(count(&state, "harness_file"), 0);
        assert_eq!(count(&state, "usage_event"), 1);
    }

    fn ledger(state: &SharedState) -> Vec<(String, String, Option<i64>)> {
        state
            .with_conn(|conn| {
                let mut query = conn
                    .prepare(
                        "SELECT event_id,role,quantity_units FROM usage_event
                JOIN measurement USING(event_key) ORDER BY event_id,role,unit",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = query
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                    .map_err(|error| error.to_string())?;
                rows.collect::<Result<_, _>>()
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn randomized_file_history(whole_document: bool) {
        let temp = tempfile::tempdir().unwrap();
        let (reader, mut path, initial) = fixtures(temp.path(), false)
            .into_iter()
            .find(|(reader, _, _)| reader.key() == if whole_document { "gemini" } else { "omp" })
            .unwrap();
        let stop = AtomicBool::new(false);
        let mut current = reader.restart(temp.path());
        if whole_document {
            std::fs::remove_file(&path).unwrap();
            path.set_extension("json");
        }
        let fast = test_state();
        let oracle = test_state();
        let (header, _) = initial.split_once('\n').unwrap();
        let mut records = vec![reader.record("initial", 11)];
        let mut rng = 723_223_u32;
        let mut modified = 1_800_000_000_000;
        for index in 0..80 {
            rng ^= rng << 13;
            rng ^= rng >> 17;
            rng ^= rng << 5;
            let mutation = rng % 7;
            if mutation <= 2 {
                if mutation == 1 {
                    records.truncate(records.len().saturating_sub(2));
                } else if mutation == 2 {
                    records.clear();
                }
                records.push(reader.record(&format!("message-{index}"), 20 + index));
            }
            let present = mutation != 6;
            if mutation == 2 && path.exists() {
                let old = path.with_extension("old");
                std::fs::rename(&path, &old).unwrap();
                std::fs::remove_file(old).unwrap();
            }
            if present {
                let data = if whole_document {
                    format!(
                        "{{\"sessionId\":\"session\",\"messages\":[{}]}}",
                        records
                            .iter()
                            .map(|record| record.trim_end())
                            .collect::<Vec<_>>()
                            .join(",")
                    )
                } else {
                    format!("{header}\n{}", records.concat())
                };
                if mutation != 4 || !path.exists() {
                    std::fs::write(&path, data).unwrap();
                    modified += if mutation == 5 { -500 } else { 1000 };
                }
                set_modified_ms(&path, modified);
            } else if path.exists() {
                std::fs::remove_file(&path).unwrap();
            }

            let now = 1_800_000_000_000 + i64::try_from(index).unwrap() * FIVE_MINUTES;
            let before = ledger(&fast);
            let crashed = reader.restart(temp.path());
            let _ = crashed.drain(&fast, now, &AtomicBool::new(true));
            assert_eq!(ledger(&fast), before, "stopped drain, step {index}");
            if rng & 0x80 != 0 {
                current = reader.restart(temp.path());
            }
            current.drain(&fast, now, &stop).unwrap();
            oracle
                .with_conn(|conn| {
                    conn.execute_batch("DELETE FROM harness_file")
                        .map_err(|error| error.to_string())
                })
                .unwrap();
            reader
                .restart(temp.path())
                .drain(&oracle, now, &stop)
                .unwrap();
            assert_eq!(
                ledger(&fast),
                ledger(&oracle),
                "step {index}, operation {mutation}"
            );
        }
        assert!(ledger(&fast).len() > 25);
    }

    #[test]
    fn read_history_once_append_reader_matches_full_history_after_restarts() {
        randomized_file_history(false);
    }

    #[test]
    fn read_history_once_whole_document_matches_full_history_after_restarts() {
        randomized_file_history(true);
    }

    #[test]
    fn read_history_once_fast_read_keeps_malformed_usage_with_its_byte_offset() {
        use crate::refresher::harness_drain::HarnessSource;
        let temp = tempfile::tempdir().unwrap();
        let stop = AtomicBool::new(false);
        let at = 1_800_000_000_000;
        for (reader, path, contents) in fixtures(temp.path(), false) {
            let (source, bad, evidence): (&dyn HarnessSource, &str, i64) = match &reader {
                Reader::Gemini(source) => (source, r#"{"id":"bad","tokens":{"input":-1}}"#, 1),
                Reader::Kimi(source) => (source, r#"{"message":{"type":"StatusUpdate","payload":{"message_id":"bad","token_usage":{"input_other":-1}}}}"#, 1),
                Reader::Omp(source) => (source, "{\"type\":\"message\",\"message\":{\"role\":\"assistant\",\"usage\":{\"input\":-1}}}\n{\"type\":\"message\",\"message\":{\"role\":\"assistant\",\"usage\":{\"input\":1}}}", 2),
                _ => continue,
            };
            let state = test_state();
            set_modified_ms(&path, at);
            assert_eq!(reader.drain(&state, at, &stop).unwrap().recorded, 1);
            std::fs::write(&path, format!("{contents}{bad}\n")).unwrap();
            set_modified_ms(&path, at + 50);
            source.drain_fast(&state, at + 50, &stop).unwrap();
            assert_eq!(count(&state, "usage_event"), 1, "{}", reader.key());
            assert_eq!(
                count(&state, "set_aside_record"),
                evidence,
                "{}",
                reader.key()
            );
            let locator = format!("{path:?}:byte:{}", contents.len());
            let rows = state
                .with_conn(|conn| {
                    conn.query_row(
                        "SELECT count(*) FROM set_aside_record WHERE locator=?1",
                        [locator],
                        |row| row.get::<_, i64>(0),
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap();
            assert_eq!(rows, 1, "{}", reader.key());
            assert_eq!(count(&state, "harness_file"), 0, "{}", reader.key());
        }
    }

    #[test]
    #[ignore = "synthetic inventory read census"]
    fn read_history_once_measure_start_and_idle_day() {
        use crate::refresher::harness_drain::HarnessSource;
        let stop = AtomicBool::new(false);
        let start = 1_800_000_000_000;
        let poll_ms = 60_000;
        for size in [10_u64, 1_000, 10_000] {
            let temp = tempfile::tempdir().unwrap();
            let (reader, first, contents) = fixtures(temp.path(), false)
                .into_iter()
                .find(|(reader, _, _)| reader.key() == "omp")
                .unwrap();
            let folder = first.parent().unwrap();
            std::fs::remove_file(first.as_path()).unwrap();
            for index in 0..size {
                let path = folder.join(format!("session-{index}.jsonl"));
                std::fs::write(&path, &contents).unwrap();
                set_modified_ms(&path, start - 2 * HOUR);
            }
            let state = test_state();
            astrocyte_readers::read_io::reset_counts();
            let first_pass = reader.drain(&state, start, &stop).unwrap();
            let baseline_start = astrocyte_readers::read_io::counts().file_opens;
            let Reader::Omp(source) = &reader else {
                unreachable!()
            };
            source.flush_history(&state).unwrap();

            let restarted = reader.restart(temp.path());
            astrocyte_readers::read_io::reset_counts();
            let after_start = restarted.drain(&state, start + 1, &stop).unwrap();
            let after_start_opens = astrocyte_readers::read_io::counts().file_opens;
            assert_eq!((after_start_opens, after_start.hashed), (0, 0));

            astrocyte_readers::read_io::reset_counts();
            let mut day_bytes = 0;
            for elapsed in (poll_ms..=DAY).step_by(usize::try_from(poll_ms).unwrap()) {
                day_bytes += restarted
                    .drain(&state, start + elapsed, &stop)
                    .unwrap()
                    .hashed;
            }
            let after_day_opens = astrocyte_readers::read_io::counts().file_opens;
            assert_eq!((after_day_opens, day_bytes), (0, 0));
            println!("files={size} unmarked start opens/bytes {baseline_start}/{}; marked start {after_start_opens}/{}; idle day {after_day_opens}/{day_bytes}",
                first_pass.hashed, after_start.hashed);
        }
    }

    #[test]
    fn quiet_unexpired_tick_reads_no_content_but_commits_health() {
        for large in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            for (reader, path, _) in fixtures(temp.path(), large) {
                let state = test_state();
                let stop = AtomicBool::new(false);
                let start = phase(&path, DAY);
                assert_eq!(reader.drain(&state, start, &stop).unwrap().recorded, 1);
                assert!(reader.drain(&state, start + HOUR, &stop).unwrap().hashed > 0);
                let now = start + HOUR + 1;
                assert_eq!(
                    reader.drain(&state, now, &stop).unwrap().hashed,
                    0,
                    "{}",
                    reader.key()
                );
                assert_eq!(success(&state, reader.key()), now);
                assert_eq!(count(&state, "usage_event"), 1);
            }
        }
    }

    fn set_modified_ms(path: &Path, at: i64) {
        let at =
            SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(u64::try_from(at).unwrap());
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(at))
            .unwrap();
    }

    #[test]
    fn a_file_that_was_old_at_the_start_is_quiet_from_its_first_read() {
        let temp = tempfile::tempdir().unwrap();
        for (reader, path, contents) in fixtures(temp.path(), false) {
            let start = phase(&path, DAY) + 20_000 * DAY;
            for (modified, quiet) in [
                (start - HOUR, true),
                (start - HOUR + 1_000, false),
                (start + 1_000, false),
            ] {
                // Every start reads a new store, so no earlier read is known.
                let restarted = fixtures(temp.path(), false)
                    .into_iter()
                    .find(|(other, _, _)| other.key() == reader.key())
                    .unwrap()
                    .0;
                set_modified_ms(&path, modified);
                let state = test_state();
                let stop = AtomicBool::new(false);
                let read = |now| restarted.drain(&state, now, &stop).unwrap();
                let key = reader.key();
                assert_eq!(read(start).recorded, 1, "{key}");
                assert_eq!(
                    read(start + 1).hashed == 0,
                    quiet,
                    "{key}: changed {} ms before the start",
                    start - modified
                );
                if !quiet {
                    continue;
                }
                assert_eq!(read(start + FIVE_MINUTES - 1).hashed, 0, "{key}");
                assert!(read(start + FIVE_MINUTES).hashed > 0, "{key}");
                // A change makes it an active file, even with an old time.
                std::fs::write(&path, format!("{contents}{}", reader.record("two", 21))).unwrap();
                set_modified_ms(&path, modified - HOUR);
                assert_eq!(read(start + FIVE_MINUTES + 1).recorded, 1, "{key}");
                assert!(read(start + FIVE_MINUTES + 2).hashed > 0, "{key}");
            }
        }
    }

    #[test]
    fn quiet_files_read_together_are_checked_at_different_times() {
        let stat = FileStat {
            len: 1,
            modified: Some(SystemTime::UNIX_EPOCH),
            identity: Some((1, 1)),
            created: None,
            path_only: false,
        };
        let start = 20_000 * DAY;
        let window = WindowSchedule::after_read(None, stat.clone(), start, false, true);
        let mut due_in_minute = [0; 5];
        for index in 0..500 {
            let path = PathBuf::from(format!("sessions/session-{index}.jsonl"));
            let minute = (1..=5)
                .find(|minute| !window.defer(&path, &stat, start + minute * 60_000))
                .expect("every file is checked within five minutes");
            due_in_minute[usize::try_from(minute - 1).unwrap()] += 1;
        }
        assert!(
            due_in_minute.iter().all(|files| *files > 50),
            "{due_in_minute:?}"
        );
    }

    #[test]
    fn quiet_five_minute_bound_catches_hidden_rewrite_and_append() {
        for append in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            for (reader, path, contents) in fixtures(temp.path(), false) {
                let state = test_state();
                let stop = AtomicBool::new(false);
                let start = phase(&path, DAY);
                reader.drain(&state, start, &stop).unwrap();
                reader.drain(&state, start + HOUR, &stop).unwrap();
                let stat = FileStat::read(&path).unwrap();
                let changed = if append {
                    format!("{contents}{}", reader.record("two", 21))
                } else {
                    contents.replace(":11", ":19")
                };
                std::fs::write(&path, changed).unwrap();
                // Model a stale stat snapshot, including a hidden length change.
                // The actual reader must still discover the bytes at the deadline.
                let _fake = FakeStat::set(stat);
                assert_eq!(
                    reader
                        .drain(&state, start + HOUR + FIVE_MINUTES - 1, &stop)
                        .unwrap()
                        .hashed,
                    0
                );
                let due = reader
                    .drain(&state, start + HOUR + FIVE_MINUTES, &stop)
                    .unwrap();
                assert!(due.hashed > 0, "{}", reader.key());
                assert_eq!(due.recorded, usize::from(append));
                assert_eq!(
                    due.quarantined,
                    usize::from(!append),
                    "{} append={append}",
                    reader.key()
                );
                assert_eq!(count(&state, "usage_event"), if append { 2 } else { 1 });
                assert_eq!(count(&state, "rejected_delivery"), i64::from(!append));
                if !append {
                    assert_changed_payload(&state);
                }
                assert!(
                    reader
                        .drain(&state, start + HOUR + FIVE_MINUTES + 1, &stop)
                        .unwrap()
                        .hashed
                        > 0,
                    "a content change must restore active cadence"
                );
            }
        }
    }

    #[test]
    fn quiet_metadata_change_wakes_before_the_window_deadline() {
        for field in ["size", "mtime", "identity"] {
            let temp = tempfile::tempdir().unwrap();
            for (reader, path, contents) in fixtures(temp.path(), false) {
                let state = test_state();
                let stop = AtomicBool::new(false);
                let start = phase(&path, DAY);
                reader.drain(&state, start, &stop).unwrap();
                reader.drain(&state, start + HOUR, &stop).unwrap();
                let mut stat = FileStat::read(&path).unwrap();
                std::fs::write(&path, contents.replace(":11", ":19")).unwrap();
                match field {
                    "size" => stat.len += 1,
                    "mtime" => stat.modified = Some(SystemTime::UNIX_EPOCH),
                    _ => stat.identity = Some((u64::MAX, u64::MAX)),
                }
                let _fake = FakeStat::set(stat);
                let tick = reader.drain(&state, start + HOUR + 1, &stop).unwrap();
                assert!(tick.hashed > 0, "{}: {field}", reader.key());
                assert_eq!(tick.quarantined, 1, "{} {field}", reader.key());
                assert_eq!(count(&state, "rejected_delivery"), 1);
            }
        }
    }
}
