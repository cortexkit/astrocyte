//! Process-local read deadlines, published with the drain's committed resume points.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use astrocyte_core::clock::due;
use astrocyte_readers::file_identity::{inode_of, same_identity};

pub(crate) const DAILY_VERIFY_MS: i64 = 24 * 60 * 60 * 1000;
const QUIET_AFTER_MS: i64 = 60 * 60 * 1000;
const QUIET_CHECK_MS: i64 = 5 * 60 * 1000;

/// The next occurrence of a path's fixed daily phase, strictly after verification.
/// Inventory growth cannot move existing deadlines. The first wait is at most a
/// day, not a day plus a phase offset. Whole due files are never budget-delayed:
/// an oversized due file may exceed any soft per-drain byte budget.
pub(crate) fn full_due(path: &Path, verified: Option<i64>, now: i64, interval: i64) -> bool {
    verified.is_none_or(|verified| phase_passed(path, verified, now, interval))
}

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
    // A new DefaultHasher has fixed keys; phases need not survive a toolchain
    // change because restarting the process fully verifies every file again.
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
    /// Skip archive decompression between daily full-file verifications when
    /// its size, modification time and file identity have not changed.
    pub(crate) fn defer_archive(&self, stat: &FileStat, now: i64, full_due: bool) -> bool {
        self.ready && !full_due && stat.same(&self.stat) && now >= self.checked_ms
    }

    /// Whether a quiet file's content check can wait for the next occurrence of
    /// its path's five-minute phase.
    pub(crate) fn defer(&self, path: &Path, stat: &FileStat, now: i64, full_due: bool) -> bool {
        // One quiet hour avoids backing off pauses in active sessions.
        // Stat can only wake a file early; it never renews the content deadline.
        self.ready
            && !full_due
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
        assert!(!window.defer(path, &stat, 60 * 60 * 1000, false));
        assert!(!window.defer_archive(&stat, 1, false));
        assert!(!stat.same(&stat));
        let mut fast = stat.clone();
        fast.path_only = true;
        assert_eq!(fast.same(&stat), cfg!(windows));
        assert_eq!(fast.fast_changed(Some(&window), 1), !cfg!(windows));
        let mut fast_window = super::WindowSchedule::after_read(None, fast, 0, false, true);
        fast_window.changed_ms = -60 * 60 * 1000;
        assert!(!fast_window.defer(path, &stat, 1, false));
    }
    use super::*;
    use crate::refresher::{
        claude_code_source::ClaudeCodeSource, codex_source::CodexSource,
        gemini_source::GeminiSource, kimi_source::KimiSource, omp_source::OmpSource,
        pi_source::PiSource, SourceDrainError,
    };
    use crate::state::{test_state, SharedState};
    use std::sync::{atomic::AtomicBool, Arc};

    const DAY: i64 = 86_400_000;
    const HOUR: i64 = 3_600_000;
    const FIVE_MINUTES: i64 = 300_000;

    #[test]
    fn equivalent_paths_keep_the_same_daily_phase() {
        let path = Path::new("sessions/pi/session.jsonl");
        let alternate = Path::new("sessions//pi/./session.jsonl");
        assert_eq!(path, alternate);
        assert_eq!(phase(path, DAY), phase(alternate, DAY));
        #[cfg(windows)]
        {
            let native = Path::new(r"sessions\pi\session.jsonl");
            assert_eq!(path, native);
            assert_eq!(phase(path, DAY), phase(native, DAY));
        }
    }

    #[test]
    fn distinct_paths_are_due_at_their_own_daily_phases() {
        let paths = [
            Path::new("sessions/pi/session-a.jsonl"),
            Path::new("sessions/pi/session-b.jsonl"),
        ];
        let phases = paths.map(|path| phase(path, DAY));
        assert_ne!(phases[0], phases[1]);
        for (path, phase) in paths.into_iter().zip(phases) {
            assert!(
                (1..DAY).contains(&phase),
                "fixture must have a nonzero phase"
            );
            assert!(!full_due(path, Some(0), phase - 1, DAY));
            assert!(full_due(path, Some(0), phase, DAY));
            assert!(!full_due(path, Some(phase), phase + DAY - 1, DAY));
            assert!(full_due(path, Some(phase), phase + DAY, DAY));
        }
    }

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
            let path = root.join(relative);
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
        std::fs::write(&path, contents).unwrap();
        let retried = source.drain(&state, 101, &stop).unwrap();
        assert!(retried.read_errors.is_empty());
        assert_eq!(retried.rows_recorded, 1);
        assert_eq!(count(&state, "usage_event"), 2);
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
                .find(|minute| !window.defer(&path, &stat, start + minute * 60_000, false))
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

    #[test]
    fn daily_literal_deadline_overrides_quiet_deferral_and_quarantines_old_bytes() {
        let temp = tempfile::tempdir().unwrap();
        for (reader, path, contents) in fixtures(temp.path(), true) {
            let state = test_state();
            let stop = AtomicBool::new(false);
            // Directory walking and callers can spell the same path differently.
            // Keep the exact deadline even when the clock uses an equivalent path.
            let alternate = path
                .parent()
                .unwrap()
                .join(".")
                .join(path.file_name().unwrap());
            assert_eq!(path, alternate);
            let start = phase(&alternate, DAY);
            reader.drain(&state, start, &stop).unwrap();
            let stat = FileStat::read(&path).unwrap();
            std::fs::write(&path, contents.replace(":11", ":19")).unwrap();
            let _fake = FakeStat::set(stat);
            let before = reader.drain(&state, start + DAY - 1, &stop).unwrap();
            assert_eq!(before.hashed, 65_536);
            assert_eq!(before.quarantined, 0);
            let due = reader.drain(&state, start + DAY, &stop).unwrap();
            assert!(due.hashed > 131_072, "{}", reader.key());
            assert_eq!(due.quarantined, 1, "{}", reader.key());
            assert_eq!(count(&state, "rejected_delivery"), 1);
            assert_changed_payload(&state);
            assert_eq!(count(&state, "usage_event"), 1);
        }
    }

    #[test]
    fn stopped_or_rolled_back_drain_does_not_spend_a_daily_check() {
        for stopped in [true, false] {
            let temp = tempfile::tempdir().unwrap();
            for (reader, path, _) in fixtures(temp.path(), true) {
                let state = test_state();
                let stop = Arc::new(AtomicBool::new(false));
                let start = phase(&path, DAY);
                reader.drain(&state, start, &stop).unwrap();
                if stopped {
                    let stop = stop.clone();
                    AFTER_STAT.with(|hook| {
                        *hook.borrow_mut() = Some(Box::new(move || {
                            stop.store(true, std::sync::atomic::Ordering::Relaxed)
                        }))
                    });
                } else {
                    state.with_conn(|conn| conn.execute_batch("CREATE TRIGGER refuse_health BEFORE UPDATE ON source_runtime BEGIN SELECT RAISE(ABORT,'test rollback'); END;").map_err(|error| error.to_string())).unwrap();
                }
                assert!(reader.drain(&state, start + DAY, &stop).is_err());
                assert_eq!(success(&state, reader.key()), start);
                stop.store(false, std::sync::atomic::Ordering::Relaxed);
                state
                    .with_conn(|conn| {
                        conn.execute_batch("DROP TRIGGER IF EXISTS refuse_health")
                            .map_err(|error| error.to_string())
                    })
                    .unwrap();
                assert!(reader.drain(&state, start + DAY, &stop).unwrap().hashed > 131_072);
                assert_eq!(success(&state, reader.key()), start + DAY);
                assert_eq!(count(&state, "usage_event"), 1);
            }
        }
    }

    #[test]
    fn daily_checks_are_not_postponed_by_appends_on_every_tick() {
        let temp = tempfile::tempdir().unwrap();
        for (reader, path, mut contents) in fixtures(temp.path(), true) {
            let state = test_state();
            let stop = AtomicBool::new(false);
            let start = phase(&path, DAY);
            reader.drain(&state, start, &stop).unwrap();
            contents = contents.replace(":11", ":19");
            for tick in 1..=24 {
                contents.push_str(&reader.record(&format!("tick-{tick}"), 20 + tick));
                std::fs::write(&path, &contents).unwrap();
                let outcome = reader
                    .drain(&state, start + i64::try_from(tick).unwrap() * HOUR, &stop)
                    .unwrap();
                assert_eq!(outcome.recorded, 1, "{} tick {tick}", reader.key());
                assert_eq!(
                    outcome.quarantined,
                    usize::from(tick == 24),
                    "{} tick {tick}",
                    reader.key()
                );
            }
            assert_eq!(count(&state, "usage_event"), 25);
            assert_changed_payload(&state);
        }
    }

    #[test]
    fn clock_reversal_forces_content_verification_and_restart_replays_safely() {
        let temp = tempfile::tempdir().unwrap();
        for (reader, path, contents) in fixtures(temp.path(), true) {
            let state = test_state();
            let stop = AtomicBool::new(false);
            let start = phase(&path, DAY) + 2 * DAY;
            reader.drain(&state, start, &stop).unwrap();
            std::fs::write(&path, contents.replace(":11", ":19")).unwrap();
            let reversed = reader.drain(&state, start - 1, &stop).unwrap();
            assert_eq!(reversed.quarantined, 1, "{}", reader.key());
            assert_changed_payload(&state);
        }
        // Recreate each source with empty process-local caches over the same files.
        let original = fixtures(temp.path(), true);
        for (reader, _, _) in &original {
            let state = test_state();
            let stop = AtomicBool::new(false);
            reader.drain(&state, DAY, &stop).unwrap();
            let restarted = fixtures(temp.path(), true);
            let (new_reader, _, _) = restarted
                .iter()
                .find(|(new_reader, _, _)| new_reader.key() == reader.key())
                .unwrap();
            let replay = new_reader.drain(&state, DAY + 1, &stop).unwrap();
            assert!(replay.hashed > 131_072);
            assert_eq!(replay.recorded, 0);
            assert_eq!(replay.quarantined, 0);
            assert_eq!(count(&state, "usage_event"), 1);
        }
    }

    #[test]
    #[ignore = "synthetic 379-file logical-byte census; hashes about 115 GB, no live sessions"]
    fn synthetic_inventory_daily_read_bytes_before_and_after() {
        use astrocyte_readers::sessions::{
            jsonl_resume::PrefixCheck, omp::parse_omp_file_resumable,
        };
        use std::io::Write;

        fn distribute(files: &mut Vec<(u64, bool)>, count: u64, bytes: u64, active: u64) {
            for index in 0..count {
                files.push((
                    bytes / count + u64::from(index < bytes % count),
                    index < active,
                ));
            }
        }
        // Match the inventoried file-byte and capped 64 KiB-window totals,
        // file counts, six active windows, and Pi's two dominant files.
        // Sizes within the smaller groups are synthetic because only aggregate
        // metadata is available; no real session contents are needed.
        let mut files = vec![(589_407_728, true), (356_757_464, true)];
        distribute(&mut files, 33, 36_595_476, 0);
        distribute(&mut files, 194, 1_241_426, 0);
        distribute(&mut files, 101, 42_243_636, 2);
        distribute(&mut files, 35, 1_540_764, 0);
        distribute(&mut files, 6, 53_097_970, 2);
        distribute(&mut files, 1, 125_607, 0);
        distribute(&mut files, 4, 31_021, 0);
        distribute(&mut files, 1, 135_863, 0);
        distribute(&mut files, 2, 7_825, 0);
        assert_eq!(files.len(), 379);
        assert_eq!(files.iter().map(|(len, _)| len).sum::<u64>(), 1_081_184_780);
        assert_eq!(
            files.iter().map(|(len, _)| (*len).min(65_536)).sum::<u64>(),
            12_258_220
        );
        let temp = tempfile::tempdir().unwrap();
        let mut totals = [(0_u64, 0_u64); 2];
        for (index, (len, active)) in files.into_iter().enumerate() {
            // Scheduling is independent per file, so reuse one scratch file's
            // disk space instead of retaining a gigabyte of synthetic logs.
            let path = temp.path().join(format!("session-{index}.jsonl"));
            let mut file = std::fs::File::create(&path).unwrap();
            let mut remaining = len;
            while remaining > 0 {
                let mut chunk = remaining.min(32_768);
                if remaining > chunk && remaining - chunk < 64 {
                    chunk = remaining - 64;
                }
                let prefix = "{\"type\":\"custom\",\"text\":\"";
                let suffix = "\"}\n";
                let padding = usize::try_from(chunk).unwrap() - prefix.len() - suffix.len();
                write!(file, "{prefix}{}{suffix}", "x".repeat(padding)).unwrap();
                remaining -= chunk;
            }
            drop(file);
            for (slot, poll_ms) in [60_000_i64, 30_000].into_iter().enumerate() {
                let start = phase(&path, DAY) + 2 * DAY;
                let cold = parse_omp_file_resumable(&path, None, PrefixCheck::Full);
                let warm = parse_omp_file_resumable(&path, cold.resume, PrefixCheck::Full);
                let mut before = parse_omp_file_resumable(&path, None, PrefixCheck::Full).resume;
                let mut after = warm.resume;
                let stat = FileStat::read(&path).unwrap();
                let old =
                    WindowSchedule::after_read(None, stat.clone(), start - 2 * HOUR, false, true);
                let mut window = WindowSchedule::after_read(Some(&old), stat, start, true, true);
                let mut verified = start;
                for tick in 1..=DAY / poll_ms {
                    let now = start + tick * poll_ms;
                    let baseline = parse_omp_file_resumable(
                        &path,
                        before,
                        if tick * poll_ms % HOUR == 0 {
                            PrefixCheck::Full
                        } else {
                            PrefixCheck::Window
                        },
                    );
                    totals[slot].0 += baseline.hashed_bytes;
                    before = baseline.resume;
                    if active {
                        std::fs::OpenOptions::new()
                            .write(true)
                            .open(&path)
                            .unwrap()
                            .set_times(std::fs::FileTimes::new().set_modified(
                                SystemTime::UNIX_EPOCH
                                    + std::time::Duration::from_millis(u64::try_from(now).unwrap()),
                            ))
                            .unwrap();
                    }
                    let stat = FileStat::read(&path).unwrap();
                    let due = full_due(&path, Some(verified), now, DAY);
                    if !window.defer(&path, &stat, now, due) {
                        let parsed = parse_omp_file_resumable(
                            &path,
                            after,
                            if due {
                                PrefixCheck::Full
                            } else {
                                PrefixCheck::Window
                            },
                        );
                        totals[slot].1 += parsed.hashed_bytes;
                        after = parsed.resume;
                        window = WindowSchedule::after_read(Some(&window), stat, now, true, true);
                        if due {
                            verified = now;
                        }
                    }
                }
            }
            std::fs::remove_file(path).unwrap();
        }
        for ((before, after), poll_ms) in totals.into_iter().zip([60_000_i64, 30_000]) {
            println!("synthetic files=379 F=1081184780 W=12258220 active_W=393216 poll_ms={poll_ms} before_bytes={before} after_bytes={after} saved_bytes={}", before - after);
            let ticks = u64::try_from(DAY / poll_ms).unwrap();
            assert_eq!(
                before,
                ticks * 12_258_220 + 24 * (1_081_184_780 - 12_258_220)
            );
            assert_eq!(
                after,
                1_081_184_780 + 287 * 11_865_004 + (ticks - 1) * 393_216
            );
        }
    }
}
