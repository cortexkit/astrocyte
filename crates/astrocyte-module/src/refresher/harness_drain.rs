//! Shared harness drain transactions and resume plumbing live here so file readers use one policy.

pub(crate) fn record_set_aside_in_tx(
    tx: &rusqlite::Transaction<'_>,
    source: &str,
    records: &[super::SetAsideRecord],
    now_ms: i64,
) -> Result<Vec<super::SetAsideRecord>, String> {
    let mut newly_seen = Vec::new();
    for record in records {
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO set_aside_record (source_key,locator,reason,first_seen_ms,last_seen_ms) VALUES (?1,?2,?3,?4,?4)",
            rusqlite::params![source, record.locator, record.reason, now_ms],
        ).map_err(|e| format!("record set-aside evidence: {e}"))?;
        if inserted == 1 {
            newly_seen.push(record.clone());
        } else {
            tx.execute("UPDATE set_aside_record SET last_seen_ms=MAX(last_seen_ms,?3) WHERE source_key=?1 AND locator=?2", rusqlite::params![source, record.locator, now_ms]).map_err(|e| format!("refresh set-aside evidence: {e}"))?;
        }
    }
    Ok(newly_seen)
}

/// Report a committed write: warn once per record set aside, and let health
/// compare those records with the calls recorded for the first time.
pub(crate) fn note_committed(
    state: &SharedState,
    source: &str,
    now_ms: i64,
    newly_seen: &[super::SetAsideRecord],
    newly_recorded: usize,
) {
    state
        .set_aside_watch()
        .note(source, now_ms, newly_seen, newly_recorded);
    warn_set_aside(source, newly_seen);
}

pub(crate) fn warn_set_aside(source: &str, newly_seen: &[super::SetAsideRecord]) {
    for record in newly_seen {
        tracing::warn!(source, locator = %record.locator, reason = %record.reason, "producer record set aside");
    }
}

/// The evidence for usage that a reader saw in `path` and could not turn into a
/// call.
pub(crate) fn dropped_usage(
    path: &Path,
    dropped: Vec<DroppedUsage>,
) -> impl Iterator<Item = super::SetAsideRecord> + '_ {
    dropped.into_iter().map(move |usage| super::SetAsideRecord {
        locator: format!("{path:?}:{}", usage.place),
        reason: usage.reason.to_owned(),
        spending_missing: true,
    })
}

/// Quote a producer string for a stored reason without letting its size or
/// control characters make that reason unbounded or multiline.
pub(crate) fn bounded_producer_string(value: &str) -> String {
    const LIMIT: usize = 64;
    let mut chars = value.chars();
    let bounded: String = chars.by_ref().take(LIMIT).collect();
    if chars.next().is_some() {
        format!("{bounded:?} (truncated)")
    } else {
        format!("{bounded:?}")
    }
}

/// The JSON type is safe to retain when a value's contents are not.
pub(crate) fn json_type(value: &serde_json::Value) -> &'static str {
    match value {
        serde_json::Value::Null => "null",
        serde_json::Value::Bool(_) => "boolean",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
    }
}

#[cfg(test)]
pub(crate) fn assert_set_aside(state: &crate::state::SharedState, source: &str, expected: i64) {
    state.with_conn(|conn| {
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM set_aside_record WHERE source_key=?1", [source], |row| row.get(0)).map_err(|e| e.to_string())?;
        assert_eq!(count, expected);
        let (locator, reason, first, last): (String, String, i64, i64) = conn.query_row("SELECT locator,reason,first_seen_ms,last_seen_ms FROM set_aside_record WHERE source_key=?1 LIMIT 1", [source], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).map_err(|e| e.to_string())?;
        assert!(!locator.is_empty() && !reason.is_empty());
        assert!(first <= last);
        let coverage = astrocyte_core::report::ledger_coverage(conn, &astrocyte_core::report::LedgerCoverageRequest {}, 200).map_err(|e| format!("{e:?}"))?;
        assert_eq!(
            coverage.set_aside_by_source[source].records,
            u64::try_from(expected).expect("expected record count is nonnegative")
        );
        assert_eq!(coverage.set_aside_by_source[source].newest_last_seen_ms, Some(last));
        Ok(())
    }).unwrap();
}

/// Appends `dropped`, lines whose usage the source can't turn into a call, to
/// `file` and lets the quick read take them. Checks that each `place` is evidence
/// of missing spending, and that later reads add no second one: the full read,
/// which finds nothing new, and the read from the beginning after a start.
#[cfg(test)]
pub(crate) fn assert_dropped_usage_is_kept(
    new_source: &dyn Fn() -> Box<dyn HarnessSource>,
    file: &Path,
    dropped: &str,
    places: &[String],
) {
    use std::io::Write;
    let state = crate::state::test_state();
    let stop = AtomicBool::new(false);
    let source = new_source();
    let key = source.source_key();
    let kept = || {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare("SELECT locator FROM set_aside_record WHERE source_key=?1")
                    .map_err(|error| error.to_string())?;
                let places = statement
                    .query_map([key], |row| row.get::<_, String>(0))
                    .map_err(|error| error.to_string())?
                    .map(|locator| {
                        let locator = locator.unwrap();
                        locator.rsplit_once(".jsonl\":").unwrap().1.to_owned()
                    })
                    .collect::<std::collections::BTreeSet<_>>();
                Ok(places)
            })
            .unwrap()
    };
    assert_eq!(source.drain_for_health(&state, 100, &stop), Ok(None));
    assert!(kept().is_empty(), "an ordinary history: {:?}", kept());

    let mut append = std::fs::OpenOptions::new().append(true).open(file).unwrap();
    append.write_all(dropped.as_bytes()).unwrap();
    source.drain_fast(&state, 101, &stop).unwrap();
    let expected = places.iter().cloned().collect();
    let missing = u64::try_from(places.len()).unwrap();
    for (read, at) in [("quick", 0), ("full", 102), ("after a start", 103)] {
        if at == 102 {
            assert_eq!(source.drain_for_health(&state, at, &stop), Ok(None));
        } else if at == 103 {
            new_source().drain_for_health(&state, at, &stop).unwrap();
        }
        assert_eq!(kept(), expected, "{read}");
        assert_eq!(state.set_aside_watch().counted(key).0, missing, "{read}");
    }
}

/// `request` as an earlier version recorded it, with the cache write as one total.
#[cfg(test)]
pub(crate) fn with_undivided_cache_write(mut request: EventRecordRequest) -> EventRecordRequest {
    let is_write = |m: &MeasurementInput| m.role == "cache_write";
    let writes = request.measurements.iter().filter(|m| is_write(m));
    let total = writes.map(|m| m.quantity_units.unwrap()).sum::<i64>();
    let total = u64::try_from(total).unwrap();
    request.measurements.retain(|m| !is_write(m));
    let whole = measurement("cache_write", "usage.cacheWrite", Some(total)).unwrap();
    request.measurements.push(whole);
    request
}

/// Unit, quantity and source of each cache write of the only recorded call.
#[cfg(test)]
pub(crate) fn cache_writes(state: &SharedState) -> Vec<(String, i64, String)> {
    state
        .with_conn(|conn| {
            let events: i64 = conn
                .query_row("SELECT COUNT(*) FROM usage_event", [], |row| row.get(0))
                .map_err(|error| error.to_string())?;
            assert_eq!(events, 1);
            let mut statement = conn
                .prepare(
                    "SELECT unit,quantity_units,source FROM measurement
                     WHERE role='cache_write' ORDER BY unit",
                )
                .map_err(|error| error.to_string())?;
            let rows = statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .map_err(|error| error.to_string())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|error| error.to_string());
            rows
        })
        .unwrap()
}

/// Records `earlier` as an earlier version did, reads the files of `source` as
/// after a start, and checks that each call is the one already recorded: no row
/// is added or changed, no delivery is rejected, and the source is healthy.
#[cfg(test)]
pub(crate) fn assert_recorded_calls_stay(
    source: &dyn HarnessSource,
    earlier: &[EventRecordRequest],
) {
    let state = crate::state::test_state();
    let key = source.source_key();
    ensure_runtime_row(&state, key).unwrap();
    let tally = record_requests(&state, key, earlier, 1, &|| false).unwrap();
    assert_eq!(tally.recorded, earlier.len(), "the fixture is recorded");
    let rows = |sql: &str| {
        state
            .with_conn(|conn| {
                let mut statement = conn.prepare(sql).map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([], |row| row.get::<_, String>(0))
                    .map_err(|error| error.to_string())?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(|error| error.to_string());
                rows
            })
            .unwrap()
    };
    let ledger = || {
        rows(
            "SELECT json_array(event_id,project_root,session,occurred_at_ms,provider,model)
             FROM usage_event
             UNION ALL SELECT json_array(event_key,role,unit,kind,source,quantity_units,
                 quantity_exponent) FROM measurement ORDER BY 1",
        )
    };
    let recorded = ledger();
    let stop = AtomicBool::new(false);
    let problem = source.drain_for_health(&state, 2, &stop).unwrap();
    let rejected = rows("SELECT incoming_payload FROM rejected_delivery");
    assert!(rejected.is_empty(), "rejected: {rejected:?}");
    assert_eq!(problem, None, "health");
    assert_eq!(ledger(), recorded, "recorded rows");
}

#[cfg(test)]
pub(crate) fn assert_good_snapshot(
    state: &crate::state::SharedState,
    source: &str,
    expected: &str,
) {
    use sha2::{Digest, Sha256};
    let bytes = state
        .with_conn(|conn| {
            let mut bytes = Vec::new();
            for sql in [
                // Expected hashes cover the original event, measurement and
                // settlement values. Integer IDs can change on a rebuild, so
                // omit the local event key and replace child keys with their
                // event_id strings. Changes to the facts still change the hash.
                "SELECT * FROM usage_event ORDER BY event_id",
                "SELECT e.event_id,m.role,m.unit,m.kind,m.source,m.quantity_units,m.quantity_exponent FROM measurement m JOIN usage_event e USING(event_key) ORDER BY e.event_id,m.role,m.unit",
                "SELECT e.event_id,t.from_state,t.to_state,t.reason,t.resolved_by,t.occurred_at_ms FROM chargeability_transition t JOIN usage_event e USING(event_key) ORDER BY e.event_id",
            ] {
                let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
                let columns: Vec<usize> = (0..stmt.column_count())
                    .filter(|col| stmt.column_name(*col).unwrap() != "event_key")
                    .collect();
                // These columns were added after the hashes were pinned.
                // Missing flow, media, paying-credential and runner facts stay NULL.
                // Leave only those NULLs out so each pinned hash still proves
                // every earlier column is unchanged; values are always hashed.
                let added_columns: Vec<usize> = (0..stmt.column_count())
                    .filter(|col| matches!(stmt.column_name(*col).unwrap(), "flow_ref" | "media_facts" | "resolved_credential" | "runner"))
                    .collect();
                let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
                while let Some(row) = rows.next().map_err(|e| e.to_string())? {
                    for col in &columns {
                        let value = row.get_ref(*col).map_err(|e| e.to_string())?;
                        if added_columns.contains(col)
                            && matches!(value, rusqlite::types::ValueRef::Null)
                        {
                            continue;
                        }
                        bytes.extend(format!("{value:?}|").as_bytes());
                    }
                    bytes.push(b'\n');
                }
            }
            Ok(bytes)
        })
        .unwrap();
    let hash = format!("{:x}", Sha256::digest(&bytes));
    assert_eq!(hash, expected, "{source}: stored ledger bytes changed");
}

/// Every `step_detail` row as `(producer_ref, finish, context_limit)`,
/// ordered by `producer_ref`.
#[cfg(test)]
pub(crate) fn step_details(
    state: &crate::state::SharedState,
) -> Vec<(String, Option<String>, Option<i64>)> {
    state
        .with_conn(|conn| {
            let mut statement = conn
                .prepare(
                    "SELECT e.producer_ref,d.finish,d.context_limit FROM step_detail d
                         JOIN usage_event e USING(event_key) ORDER BY e.producer_ref",
                )
                .map_err(|error| error.to_string())?;
            let rows = statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .map_err(|error| error.to_string())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| error.to_string());
            rows
        })
        .unwrap()
}
#[path = "file_history.rs"]
pub(crate) mod file_history;
#[path = "read_batches.rs"]
pub(crate) mod read_batches;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

use astrocyte_core::ingest::{
    CacheWriteParts, EventRecordRequest, IngestError, MeasurementInput, RecordDisposition,
};
use astrocyte_readers::sessions::jsonl_resume::{PartLimit, PrefixCheck};
use astrocyte_readers::sessions::roles::DerivedRole;
use astrocyte_readers::sessions::DroppedUsage;
use rusqlite::params;

use super::forked_copies::{log_skipped, CopyRule};
use super::SourceDrainError;
use crate::harness_paths::{real_path, session_folders, OtherFolders, SessionFolders, Unlisted};
use crate::state::{CallDelivery, SharedState};
use read_batches::{read_in_batches, with_cache, BatchReader, FilePart, ReadPass, StagedFiles};

#[derive(Default)]
pub(crate) struct WakeDrainOutcome {
    pub health_reason: Option<String>,
    /// The read reached a page or time limit before finding the end.
    pub more: bool,
}

#[derive(Default)]
pub(crate) struct DrainHealth {
    pub unreported: Option<String>,
    /// Set-aside evidence has its own one-time WARN. Keep it visible in health
    /// without logging another warning on every drain.
    pub reported: Option<String>,
}

impl DrainHealth {
    pub(crate) fn into_reason(self) -> Option<String> {
        match (self.unreported, self.reported) {
            (Some(other), Some(reported)) => Some(format!("{other}; {reported}")),
            (other, reported) => other.or(reported),
        }
    }
}

/// A harness store drained once per refresher tick.
pub(crate) trait HarnessSource: Send + Sync {
    /// The `source_runtime` key and the ledger's `producer`.
    fn source_key(&self) -> &'static str;

    /// Save the last already committed read state at a graceful stop.
    fn flush_history(&self, _state: &SharedState) -> Result<(), String> {
        Ok(())
    }

    /// Whether the refresher should also drain this source between full ticks,
    /// because it knows of recorded history it has not read once. Routine
    /// re-checks of history that was already read don't count, with one
    /// exception: the second look at an OpenCode store counts until it ends,
    /// since its pages are short and a watermark can wait for the last one.
    fn has_unread_history(&self) -> bool {
        false
    }

    /// Drain the store and commit what was read. `Ok(None)` is a healthy
    /// drain; `Ok(Some(reason))` committed but saw something that must
    /// be surfaced (a quarantine, usage it could not ingest).
    fn drain_for_health(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError>;

    fn drain_health_report(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<DrainHealth, SourceDrainError> {
        self.drain_for_health(state, recorded_at_ms, stop)
            .map(|unreported| DrainHealth {
                unreported,
                reported: None,
            })
    }

    /// A durable notice requires an actual read, not an absence-backoff hit.
    fn drain_after_notice(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        self.drain_for_health(state, recorded_at_ms, stop)
    }

    fn drain_wake(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
        notice: bool,
    ) -> Result<WakeDrainOutcome, SourceDrainError> {
        let health_reason = if notice {
            self.drain_after_notice(state, recorded_at_ms, stop)
        } else {
            self.drain_for_health(state, recorded_at_ms, stop)
        }?;
        Ok(WakeDrainOutcome {
            health_reason,
            more: false,
        })
    }

    /// Save what the source keeps in memory about how far it has read, before the
    /// refresher ends.
    fn save_position(&self, _state: &SharedState) -> Result<(), String> {
        Ok(())
    }

    /// Read only cheap tails. Sources without an incremental path stay on full ticks.
    fn drain_fast(
        &self,
        _state: &SharedState,
        _recorded_at_ms: i64,
        _stop: &AtomicBool,
    ) -> Result<(), SourceDrainError> {
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DrainMode {
    Full,
    Fast,
}

impl DrainMode {
    pub(crate) fn files(
        self,
        windows: &WindowSchedules,
        now: i64,
        walk: impl FnOnce() -> std::io::Result<Vec<PathBuf>>,
    ) -> std::io::Result<Vec<PathBuf>> {
        if self.is_full() {
            walk()
        } else {
            Ok(windows.hot_paths(now))
        }
    }
    /// Write what a drain of `key` read. A full drain also returns the mark of
    /// its success. The mark commits with the calls, evidence or position the
    /// operation wrote; without any of them it can wait for the tick (see
    /// [`TickMarks`]). A transaction that changes nothing is rolled back.
    pub(crate) fn write<T>(
        self,
        state: &SharedState,
        key: &str,
        operation: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<(T, Option<Mark>), String>,
    ) -> Result<T, String> {
        self.write_files(state, key, None, operation)
    }

    pub(crate) fn write_files<T>(
        self,
        state: &SharedState,
        key: &str,
        save_files: Option<file_history::SaveFiles<'_>>,
        operation: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<(T, Option<Mark>), String>,
    ) -> Result<T, String> {
        self.write_files_when(state, key, save_files, operation, |_, _| true)
    }

    /// `settled` says whether the transaction left nothing of a file open. Such a
    /// file gets no end mark, and loses the one it has.
    pub(crate) fn write_files_when<T>(
        self,
        state: &SharedState,
        key: &str,
        save_files: Option<file_history::SaveFiles<'_>>,
        operation: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<(T, Option<Mark>), String>,
        settled: impl Fn(&T, &Path) -> bool,
    ) -> Result<T, String> {
        let (value, written) = state.ordered_tail_write(|tx| {
            let before = tx.total_changes();
            let (value, mark) = operation(tx)?;
            let written = save_files
                .as_ref()
                .map(|save| {
                    let changed = tx.total_changes() != before;
                    save.write_if_due(tx, key, changed, &|path| settled(&value, path))
                })
                .transpose()?
                .flatten();
            let mark = if tx.total_changes() == before {
                mark.and_then(|mark| state.tick_marks().keep(key, mark))
            } else {
                if self.is_full() {
                    // An earlier batch's mark would undo what this one says.
                    state.tick_marks().take(key);
                }
                mark
            };
            if let Some(mark) = mark {
                mark(tx)?;
            }
            Ok(((value, written), true))
        })?;
        if let Some(save) = save_files {
            save.committed(written, &|path| settled(&value, path));
        }
        Ok(value)
    }
    pub(crate) fn is_full(self) -> bool {
        self == Self::Full
    }

    pub(crate) fn has_work(self, events: usize, evidence: usize) -> bool {
        self.is_full() || events != 0 || evidence != 0
    }

    pub(crate) fn ensure_runtime(self, state: &SharedState, key: &str) -> Result<(), String> {
        if self.is_full() {
            ensure_runtime_row(state, key)?;
        }
        Ok(())
    }

    pub(crate) fn remove_runtime(self, state: &SharedState, key: &str) -> Result<(), String> {
        if self.is_full() {
            remove_runtime_row(state, key)?;
        }
        Ok(())
    }
}

/// Writes into a source's runtime row when it was last read successfully and
/// whether something is left to read.
pub(crate) type Mark = Box<dyn Fn(&rusqlite::Transaction<'_>) -> Result<(), String> + Send>;

/// The marks of the sources in which a full tick found nothing new. The tick
/// writes them in one transaction when it has drained every source, since a
/// commit costs the same however little is in it. If the process ends before
/// that, only the times of the last successful reads are older. Outside a tick
/// nothing is kept, and each drain writes its own mark.
#[derive(Default)]
pub(crate) struct TickMarks(std::sync::Mutex<Option<BTreeMap<String, Mark>>>);

impl TickMarks {
    fn lock(&self) -> std::sync::MutexGuard<'_, Option<BTreeMap<String, Mark>>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn begin(&self) {
        *self.lock() = Some(BTreeMap::new());
    }

    /// Keep a mark for the tick, or give it back if no tick is running.
    fn keep(&self, key: &str, mark: Mark) -> Option<Mark> {
        match self.lock().as_mut() {
            Some(marks) => {
                marks.insert(key.to_owned(), mark);
                None
            }
            None => Some(mark),
        }
    }

    fn take(&self, key: &str) -> Option<Mark> {
        self.lock().as_mut()?.remove(key)
    }
}

/// Write the marks kept during the tick, and return the sources whose mark could
/// not be written. Such a source counts as not read, as when its own transaction
/// fails.
pub(super) fn write_tick_marks(state: &SharedState) -> Vec<String> {
    let marks = state.tick_marks().lock().take().unwrap_or_default();
    if marks.is_empty() {
        return Vec::new();
    }
    let together = state.ordered_write(|tx| {
        for mark in marks.values() {
            mark(tx)?;
        }
        Ok(((), true))
    });
    if together.is_ok() {
        return Vec::new();
    }
    // One source's failure must not cost the others their marks.
    let mut failed = Vec::new();
    for (key, mark) in marks {
        if let Err(reason) = state.ordered_write(|tx| mark(tx).map(|()| ((), true))) {
            mark_drain_failed(state, &key, reason);
            failed.push(key);
        }
    }
    failed
}

#[cfg(test)]
thread_local! {
    pub(crate) static FAST_FILE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn note_fast_file_visit() {
    FAST_FILE_VISITS.with(|visits| visits.set(visits.get() + 1));
}

pub(crate) const PAGE_LIMIT: u32 = 10_000;

pub(crate) use super::jsonl_schedule::{FileStat, WindowSchedule, WindowSchedules};

/// Resume points and quiet-file schedules for one source's files.
///
/// New points are published only after the ledger write that holds the calls
/// before them commits. Rereading a file from an older point records nothing
/// twice, because each call's identity comes from its content.
#[derive(Debug, Clone)]
pub(crate) struct ResumeCache<P> {
    pub resume: HashMap<PathBuf, P>,
    pub windows: WindowSchedules,
    pub history: file_history::FileHistory,
    /// A reader version may be able to recover records this version set aside.
    pub with_set_aside: HashSet<PathBuf>,
    /// Files whose resume point is not at the end that was there to read: they
    /// are read in parts, and more parts follow.
    pub unfinished: std::collections::HashSet<PathBuf>,
}

impl<P> Default for ResumeCache<P> {
    fn default() -> Self {
        Self {
            resume: HashMap::new(),
            windows: WindowSchedules::default(),
            history: file_history::FileHistory::default(),
            with_set_aside: HashSet::new(),
            unfinished: std::collections::HashSet::new(),
        }
    }
}

/// Carry one file's committed read state into the next cache unchanged, for a
/// file this drain did not read: one not due yet, or one that could not be
/// read. The next drain then resumes where the last successful read stopped.
pub(crate) fn keep_file_state<P>(
    path: PathBuf,
    point: Option<P>,
    window: Option<&WindowSchedule>,
    resume: &mut HashMap<PathBuf, P>,
    windows: &mut WindowSchedules,
) {
    if let Some(point) = point {
        resume.insert(path.clone(), point);
    }
    if let Some(window) = window {
        windows.insert(path, window.clone());
    }
}

/// Every regular file below `root` at any depth whose name `keep`
/// accepts, sorted.
pub(crate) fn files_below(
    root: &Path,
    keep: &dyn Fn(&Path) -> bool,
) -> std::io::Result<Vec<PathBuf>> {
    matching_files(root, keep, &|path, _| path)
}

/// Sorted regular files and their directory depth below the root.
/// Do not follow symlinks into other transcript trees or directory cycles.
pub(crate) fn files_with_depth(
    root: &Path,
    keep: &dyn Fn(&Path) -> bool,
) -> std::io::Result<Vec<(PathBuf, usize)>> {
    matching_files(root, keep, &|path, depth| (path, depth))
}

fn matching_files<T: Ord>(
    root: &Path,
    keep: &dyn Fn(&Path) -> bool,
    map: &dyn Fn(PathBuf, usize) -> T,
) -> std::io::Result<Vec<T>> {
    fn visit<T>(
        path: &Path,
        depth: usize,
        keep: &dyn Fn(&Path) -> bool,
        map: &dyn Fn(PathBuf, usize) -> T,
        files: &mut Vec<T>,
    ) -> std::io::Result<()> {
        for entry in astrocyte_readers::read_io::read_dir(path)? {
            let entry = entry?;
            let file_type = entry.file_type()?;
            let path = entry.path();
            if file_type.is_dir() {
                visit(&path, depth + 1, keep, map, files)?;
            } else if file_type.is_file() && keep(&path) {
                files.push(map(path, depth));
            }
        }
        Ok(())
    }

    let mut files = Vec::new();
    visit(root, 0, keep, map, &mut files)?;
    files.sort();
    Ok(files)
}

/// Session files, sorted, and the folders whose files aren't known.
pub(crate) struct SessionFiles {
    pub(crate) files: Vec<PathBuf>,
    pub(crate) unlisted: Vec<Unlisted>,
}

/// `files_below` over all of a harness's session folders. Each folder is listed
/// once, also if it lies in another one or a link leads to it. Only an error in the
/// usual folder ends the listing. In the others, what can be listed is returned
/// beside the folders that can't be.
pub(crate) fn session_files(
    folders: SessionFolders,
    keep: &dyn Fn(&Path) -> bool,
) -> std::io::Result<SessionFiles> {
    let SessionFolders {
        usual,
        others,
        unlisted,
    } = folders;
    let mut walk = SessionWalk {
        keep,
        seen: HashSet::new(),
        found: SessionFiles {
            files: Vec::new(),
            unlisted,
        },
    };
    if let Some(usual) = usual {
        walk.list(&usual, real_path(&usual), true)?;
    }
    for folder in others {
        walk.list(&folder, real_path(&folder), false)?;
    }
    walk.found.files.sort();
    Ok(walk.found)
}

struct SessionWalk<'a> {
    keep: &'a dyn Fn(&Path) -> bool,
    /// Real paths of the folders listed so far.
    seen: HashSet<PathBuf>,
    found: SessionFiles,
}

impl SessionWalk<'_> {
    /// `real` is the folder's real path. Links inside it are not followed, so the
    /// real paths below it follow from the names.
    fn list(&mut self, folder: &Path, real: PathBuf, usual: bool) -> std::io::Result<()> {
        if !self.seen.insert(real.clone()) {
            return Ok(());
        }
        let entries = match astrocyte_readers::read_io::read_dir(folder) {
            Ok(entries) => entries,
            Err(error) => return self.failed(folder, error, usual),
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => return self.failed(folder, error, usual),
            };
            let path = entry.path();
            match entry.file_type() {
                Ok(kind) if kind.is_dir() => {
                    self.list(&path, real.join(entry.file_name()), usual)?;
                }
                Ok(kind) => {
                    if kind.is_file() && (self.keep)(&path) {
                        self.found.files.push(path);
                    }
                }
                Err(error) => self.failed(folder, error, usual)?,
            }
        }
        Ok(())
    }

    fn failed(&mut self, folder: &Path, error: std::io::Error, usual: bool) -> std::io::Result<()> {
        if usual {
            return Err(error);
        }
        let unlisted = &mut self.found.unlisted;
        // What was deleted since its folder was listed is no error.
        if error.kind() != std::io::ErrorKind::NotFound
            && !unlisted.iter().any(|gap| gap.folder == folder)
        {
            unlisted.push(Unlisted::new(folder, &error));
        }
        Ok(())
    }
}

pub(crate) fn jsonl_files(root: &Path) -> std::io::Result<Vec<PathBuf>> {
    files_below(root, &|path| {
        path.extension()
            .is_some_and(|extension| extension == "jsonl")
    })
}

#[derive(Debug, Clone)]
pub(crate) enum SourceRoot {
    Path(PathBuf),
    Unresolved(String),
}

/// Return `Ok(None)` for a missing path, but an error when it cannot be
/// inspected: a failed inspection must not hide an unreadable source.
pub(crate) fn present_root_in_lane<'a>(
    state: &SharedState,
    key: &str,
    root: &'a SourceRoot,
    label: &str,
    mode: DrainMode,
) -> Result<Option<&'a Path>, String> {
    let path = match root {
        SourceRoot::Path(path) => path,
        SourceRoot::Unresolved(reason) => {
            mode.ensure_runtime(state, key)?;
            return Err(reason.clone());
        }
    };
    if !mode.is_full() {
        return Ok(Some(path));
    }
    match astrocyte_readers::read_io::metadata(path) {
        Ok(_) => {
            record_source_discovery(state, key, path.display(), true);
            mode.ensure_runtime(state, key)?;
            Ok(Some(path))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            record_source_discovery(state, key, path.display(), false);
            mode.remove_runtime(state, key)?;
            Ok(None)
        }
        Err(error) => {
            mode.ensure_runtime(state, key)?;
            Err(format!("inspect {label} root {}: {error}", path.display()))
        }
    }
}

pub(crate) fn record_source_discovery(
    state: &SharedState,
    source_key: &str,
    path: impl std::fmt::Display,
    present: bool,
) {
    if !state.source_discovery_changed(source_key, present) {
        return;
    }
    if present {
        tracing::info!(
            target: "drain",
            source = source_key,
            path = %path,
            outcome = "present",
            "source store found"
        );
    } else if was_read_before(state, source_key).unwrap_or(false) {
        tracing::warn!(
            target: "drain",
            source = source_key,
            path = %path,
            outcome = "absent",
            "no source store at the resolved path; the source is not ingested"
        );
    } else {
        tracing::info!(
            target: "drain",
            source = source_key,
            path = %path,
            outcome = "absent",
            "no source store at the resolved path; the source is not ingested"
        );
    }
}

/// Whether the ledger holds records of a store that belongs to CortexKit itself.
/// If such a store is missing, it is lost or was moved, not never installed.
/// Always false for other programs: a person may remove those at any time.
pub(crate) fn was_read_before(state: &SharedState, source_key: &str) -> Result<bool, String> {
    let evidence = match source_key {
        super::broca_source::BROCA_SOURCE_KEY => {
            "SELECT EXISTS(SELECT 1 FROM usage_event WHERE producer='broca')"
        }
        // Most payer rows are no calls of their own, but every read keeps its position.
        super::thalamus_payer_source::SOURCE_KEY => {
            "SELECT EXISTS(SELECT 1 FROM thalamus_payer_cursor)"
        }
        _ => return Ok(false),
    };
    state.with_conn(|conn| {
        conn.query_row(evidence, [], |row| row.get(0))
            .map_err(|error| format!("look for earlier records of {source_key}: {error}"))
    })
}

pub(crate) fn ensure_runtime_row(state: &SharedState, key: &str) -> Result<(), String> {
    state.ordered_tail_write(|tx| {
        let changed = ensure_runtime_row_in_tx(tx, key)
            .map_err(|error| format!("initialize {key} source runtime: {error}"))?;
        Ok(((), changed > 0))
    })
}

pub(crate) fn ensure_runtime_row_in_tx(
    tx: &rusqlite::Transaction<'_>,
    key: &str,
) -> rusqlite::Result<usize> {
    tx.execute(
        "INSERT OR IGNORE INTO source_runtime
             (source_key,source_module,desired_generation,pending_known,pending_unknown)
             SELECT ?1,?1,generation,0,1 FROM desired_config WHERE id=1",
        [key],
    )
}

/// Remove the row of a source that is absent or excluded. What it set aside in
/// the last hour no longer speaks for it either.
pub(crate) fn remove_runtime_row(state: &SharedState, key: &str) -> Result<(), String> {
    state.set_aside_watch().forget(key);
    state.ordered_tail_write(|tx| {
        let changed = tx
            .execute("DELETE FROM source_runtime WHERE source_key=?1", [key])
            .map_err(|error| format!("remove absent {key} source runtime: {error}"))?;
        Ok(((), changed > 0))
    })
}

/// A token measurement: `billed` counters whose source names the
/// harness field, as the other session readers store them.
pub(crate) fn measurement(
    role: &str,
    source: &str,
    quantity: Option<u64>,
) -> Result<MeasurementInput, String> {
    measurement_with_unit(role, "token", source, quantity)
}

pub(crate) fn measurement_with_unit(
    role: &str,
    unit: &str,
    source: &str,
    quantity: Option<u64>,
) -> Result<MeasurementInput, String> {
    let quantity_units = quantity
        .map(|quantity| {
            i64::try_from(quantity).map_err(|_| format!("{source} exceeds stored integer range"))
        })
        .transpose()?;
    Ok(MeasurementInput {
        role: role.to_string(),
        unit: unit.to_string(),
        kind: "billed".to_string(),
        source: source.to_string(),
        quantity_exponent: quantity_units.map(|_| 0),
        quantity_units,
    })
}

/// A measurement from a derived role. A conflicted or underivable role
/// is stored WITHOUT a quantity: the ledger shows the role was reported
/// and could not be priced, instead of dropping it or storing a guess.
pub(crate) fn derived_measurement(
    role: &str,
    source: &str,
    derived: DerivedRole,
) -> Result<Option<MeasurementInput>, String> {
    let (source, quantity) = match derived {
        DerivedRole::Absent => return Ok(None),
        DerivedRole::Measured(quantity) => (source.to_string(), Some(quantity)),
        DerivedRole::Conflicted => (format!("{source}:conflicted"), None),
        DerivedRole::Underivable => (format!("{source}:underivable"), None),
    };
    measurement(role, &source, quantity).map(Some)
}

/// A measurement for a counter stored as reported, or none when absent.
pub(crate) fn verbatim_measurement(
    role: &str,
    source: &str,
    quantity: Option<u64>,
) -> Result<Option<MeasurementInput>, String> {
    quantity
        .map(|quantity| measurement(role, source, Some(quantity)))
        .transpose()
}

/// The cache write of a call. If the harness says how much of it lives for an
/// hour, that part and the rest are stored apart, because they have different
/// prices. A call without such a part, or with one that is larger than the whole,
/// keeps the plain total.
pub(crate) fn cache_write_measurements(
    sources: &CacheWriteParts,
    total: Option<u64>,
    one_hour: Option<u64>,
) -> Result<Vec<MeasurementInput>, String> {
    let divided = one_hour
        .filter(|part| *part > 0)
        .zip(total)
        .and_then(|(part, total)| Some((part, total.checked_sub(part)?)));
    let Some((part, rest)) = divided else {
        let whole = verbatim_measurement("cache_write", sources.total, total)?;
        return Ok(whole.into_iter().collect());
    };
    let mut parts = vec![("token_cache_1h", sources.one_hour, part)];
    if rest > 0 {
        parts.push(("token_cache_5m", sources.five_minutes, rest));
    }
    parts
        .into_iter()
        .map(|(unit, source, quantity)| {
            measurement_with_unit("cache_write", unit, source, Some(quantity))
        })
        .collect()
}

/// What one commit did with its requests.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RecordTally {
    pub recorded: usize,
    pub exact_redeliveries: usize,
    pub quarantined_redeliveries: usize,
    /// Requests not recorded because another session's copy already is.
    pub copies_skipped: usize,
}

impl RecordTally {
    pub(crate) fn from_dispositions(
        dispositions: impl IntoIterator<Item = RecordDisposition>,
    ) -> Self {
        let mut tally = Self::default();
        for disposition in dispositions {
            match disposition {
                RecordDisposition::Recorded => tally.recorded += 1,
                RecordDisposition::ExactRedelivery => tally.exact_redeliveries += 1,
                RecordDisposition::QuarantinedRedelivery => tally.quarantined_redeliveries += 1,
            }
        }
        tally
    }
}

pub(crate) fn mark_current_in_tx(
    tx: &rusqlite::Transaction<'_>,
    key: &str,
    label: &str,
    recorded_at_ms: i64,
) -> Result<(), String> {
    let updated = tx
        .execute(
            "UPDATE source_runtime
             SET lineage=NULL,consumed_ordinal=NULL,high_water_ordinal=NULL,
                 last_success_ms=?2,pending_known=0,pending_unknown=0
             WHERE source_key=?1",
            params![key, recorded_at_ms],
        )
        .map_err(|error| format!("record {label} source runtime: {error}"))?;
    if updated != 1 {
        return Err(format!(
            "{label} source runtime row disappeared before commit"
        ));
    }
    Ok(())
}

/// What the ledger holds of a source once one write of a full drain commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Coverage {
    /// Everything the source has.
    Complete,
    /// The files read so far. The pass goes on after this write.
    MoreToRead,
    /// Not everything: some file could not be read.
    FilesUnreadable,
}

impl Coverage {
    pub(crate) fn of(more_to_read: bool, files_unreadable: bool) -> Self {
        if files_unreadable {
            Self::FilesUnreadable
        } else if more_to_read {
            Self::MoreToRead
        } else {
            Self::Complete
        }
    }
}

/// Record a full drain's progress with the events it committed. A drain that
/// could not read some file keeps the last success time and stays pending, so
/// the source never looks current while calls may be missing. A pass with more
/// files to read did succeed so far, and stays pending for the rest.
pub(crate) fn mark_progress_in_tx(
    tx: &rusqlite::Transaction<'_>,
    key: &str,
    label: &str,
    recorded_at_ms: i64,
    coverage: Coverage,
) -> Result<(), String> {
    match coverage {
        Coverage::Complete => mark_current_in_tx(tx, key, label, recorded_at_ms),
        Coverage::MoreToRead => {
            mark_current_in_tx(tx, key, label, recorded_at_ms)?;
            mark_pending_unknown_in_tx(tx, key)
        }
        Coverage::FilesUnreadable => mark_pending_unknown_in_tx(tx, key),
    }
}

/// Record each request, returning one disposition per request that is not
/// skipped as another session's copy under `copies`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn record_events_in_tx(
    state: &SharedState,
    tx: &rusqlite::Transaction<'_>,
    label: &str,
    requests: &[EventRecordRequest],
    copies: Option<CopyRule>,
    recorded_at_ms: i64,
    stop_requested: &dyn Fn() -> bool,
    stopped: &mut bool,
) -> Result<Vec<RecordDisposition>, String> {
    let mut dispositions = Vec::with_capacity(requests.len());
    for request in requests {
        if stop_requested() {
            *stopped = true;
            return Err(format!("{label} ingest stopped"));
        }
        if let Some(rule) = copies {
            if rule.is_copy(tx, request)? {
                continue;
            }
        }
        let result = state
            .record_call_in_tx(tx, request, recorded_at_ms, CallDelivery::Transcript)
            .map_err(|error| format!("record {label} event: {:?}", IngestError::from(error)))?;
        dispositions.push(result.disposition);
    }
    Ok(dispositions)
}

/// [`mark_progress_in_tx`] as the mark of a full drain.
pub(crate) fn progress_mark(
    key: &str,
    label: &str,
    recorded_at_ms: i64,
    coverage: Coverage,
) -> Mark {
    let (key, label) = (key.to_owned(), label.to_owned());
    Box::new(move |tx| mark_progress_in_tx(tx, &key, &label, recorded_at_ms, coverage))
}

/// Record every request in one transaction and mark the source current, for
/// tests that don't need set-aside evidence or progress.
///
/// `stop_requested` is asked before every event; when it answers true the
/// transaction is rolled back, so no event from this drain is left
/// behind.
#[cfg(test)]
pub(crate) fn record_requests(
    state: &SharedState,
    key: &str,
    requests: &[EventRecordRequest],
    recorded_at_ms: i64,
    stop_requested: &dyn Fn() -> bool,
) -> Result<RecordTally, SourceDrainError> {
    record_requests_and_progress(
        state,
        key,
        requests,
        &[],
        None,
        recorded_at_ms,
        stop_requested,
        DrainMode::Full,
        Coverage::Complete,
    )
}

/// Record requests, set-aside evidence and progress in one transaction.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn record_requests_and_progress(
    state: &SharedState,
    key: &str,
    requests: &[EventRecordRequest],
    evidence: &[super::SetAsideRecord],
    copies: Option<CopyRule>,
    recorded_at_ms: i64,
    stop_requested: &dyn Fn() -> bool,
    mode: DrainMode,
    coverage: Coverage,
) -> Result<RecordTally, SourceDrainError> {
    record_requests_progress_and_files(
        state,
        key,
        requests,
        evidence,
        copies,
        recorded_at_ms,
        stop_requested,
        mode,
        coverage,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_requests_progress_and_files(
    state: &SharedState,
    key: &str,
    requests: &[EventRecordRequest],
    evidence: &[super::SetAsideRecord],
    copies: Option<CopyRule>,
    recorded_at_ms: i64,
    stop_requested: &dyn Fn() -> bool,
    mode: DrainMode,
    coverage: Coverage,
    files: Option<file_history::SaveFiles<'_>>,
) -> Result<RecordTally, SourceDrainError> {
    if !files
        .as_ref()
        .is_some_and(file_history::SaveFiles::has_work)
        && !mode.has_work(requests.len(), evidence.len())
    {
        return Ok(RecordTally::default());
    }
    let mut stopped = false;
    let committed = mode.write_files(state, key, files, |tx| {
        if requests.is_empty() && stop_requested() {
            stopped = true;
            return Err(format!("{key} ingest stopped"));
        }
        let dispositions = record_events_in_tx(
            state,
            tx,
            key,
            requests,
            copies,
            recorded_at_ms,
            stop_requested,
            &mut stopped,
        )?;
        let newly_seen = record_set_aside_in_tx(tx, key, evidence, recorded_at_ms)?;
        let mark = mode
            .is_full()
            .then(|| progress_mark(key, key, recorded_at_ms, coverage));
        Ok(((dispositions, newly_seen), mark))
    });
    let (dispositions, newly_seen) = match committed {
        Ok(dispositions) => dispositions,
        Err(_) if stopped => return Err(SourceDrainError::Stopped),
        Err(reason) => return Err(SourceDrainError::Failed(reason)),
    };
    let copies_skipped = requests.len() - dispositions.len();
    let tally = RecordTally {
        copies_skipped,
        ..RecordTally::from_dispositions(dispositions)
    };
    note_committed(state, key, recorded_at_ms, &newly_seen, tally.recorded);
    log_skipped(key, copies_skipped);
    Ok(tally)
}

/// Mark a harness source degraded with `reason` and its pending work
/// unknown: after a failed or anomalous drain, what is left to read is
/// not known.
pub(crate) fn mark_drain_failed(state: &SharedState, key: &str, reason: String) {
    mark_drain_degraded(state, key, &reason, Some(&reason));
}

pub(crate) fn mark_drain_degraded(
    state: &SharedState,
    key: &str,
    reason: &str,
    warn_reason: Option<&str>,
) {
    // A mark that waits for the tick was made before the problem was seen. Write
    // it first, so it can't declare the source current afterwards.
    let waiting = state.tick_marks().take(key);
    let degraded = state.ordered_write(|tx| {
        if let Some(mark) = &waiting {
            mark(tx)?;
        }
        mark_pending_unknown_in_tx(tx, key)?;
        Ok(((), true))
    });
    let health_reason = match &degraded {
        Ok(()) => reason.to_owned(),
        Err(error) => format!("{reason}; store failure marking drain: {error}"),
    };
    state.mark_producer_degraded(key, health_reason);
    if let Some(reason) = warn_reason.or_else(|| degraded.is_err().then_some(reason)) {
        tracing::warn!(target: "drain", producer = key, %reason, ?degraded, "producer drain failed");
    }
}

fn mark_pending_unknown_in_tx(tx: &rusqlite::Transaction<'_>, key: &str) -> Result<(), String> {
    let changed = tx
        .execute(
            "UPDATE source_runtime SET pending_unknown=1 WHERE source_key=?1",
            [key],
        )
        .map_err(|error| error.to_string())?;
    if changed != 1 {
        return Err(format!(
            "{key} source runtime row missing while marking work pending"
        ));
    }
    Ok(())
}

/// The health reason for files a drain could not read: the first one in full,
/// then a count, so many bad files cannot make the reason unbounded.
pub(crate) fn read_error_reason(read_errors: &[String]) -> Option<String> {
    first_and_count(read_errors, "unreadable files")
}

/// The same for session folders that could not be listed.
pub(crate) fn unlisted_reason(unlisted: &[String]) -> Option<String> {
    first_and_count(unlisted, "folders")
}

fn first_and_count(reasons: &[String], what: &str) -> Option<String> {
    let first = reasons.first()?;
    Some(match reasons.len() - 1 {
        0 => first.clone(),
        more => format!("{first} (and {more} more {what})"),
    })
}

/// A problem that can last for many drains, as last logged: it is logged when it
/// begins or changes, not on every drain.
#[derive(Debug, Default)]
pub(crate) struct LastingProblem(std::sync::Mutex<Option<String>>);

impl LastingProblem {
    /// Say what is wrong now, if anything, and what that costs. Returns whether it
    /// was logged.
    pub(crate) fn note(&self, source: &str, reason: Option<String>, effect: &str) -> bool {
        let mut logged = self.lock();
        let is_new = reason.is_some() && *logged != reason;
        if let Some(reason) = reason.as_deref().filter(|_| is_new) {
            tracing::warn!(target: "drain", source, %reason, effect, "some of a source's sessions are not read");
        }
        *logged = reason;
        is_new
    }

    #[cfg(test)]
    pub(crate) fn logged(&self) -> Option<String> {
        self.lock().clone()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<String>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The health reason for a committed drain, or `None` when healthy.
pub(crate) fn health_reason(
    label: &str,
    quarantined_redeliveries: usize,
    usage_not_ingested: u64,
) -> Option<String> {
    (quarantined_redeliveries > 0 || usage_not_ingested > 0).then(|| {
        format!(
            "{quarantined_redeliveries} {label} deliveries were quarantined and \
                 {usage_not_ingested} usage records were not ingested"
        )
    })
}

/// Per-drain file and ingest counters. Adapters use quarantine and
/// usage-refusal counts when reporting producer health.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct JsonlDrainOutcome<C> {
    pub root_absent: bool,
    pub read_errors: Vec<String>,
    /// One reason per session folder that could not be listed. Its files from
    /// earlier drains are neither read nor forgotten.
    pub unlisted: Vec<String>,
    pub files_read: usize,
    pub files_resumed: usize,
    pub counts: C,
    pub skipped_lines_by_file: std::collections::BTreeMap<PathBuf, u64>,
    pub calls_emitted: usize,
    pub calls_set_aside: u64,
    pub rows_recorded: usize,
    pub exact_redeliveries: usize,
    pub quarantined_redeliveries: usize,
    /// Calls not recorded because another session's copy already is.
    pub copies_skipped: usize,
    pub hashed_bytes: u64,
}

pub(crate) struct JsonlRead<P, C, Call> {
    pub resumed: bool,
    pub hashed_bytes: u64,
    pub counts: C,
    pub calls: Vec<Call>,
    /// Usage that the parser counted but could not turn into a call.
    pub dropped: Vec<DroppedUsage>,
    pub resume: Option<P>,
    pub unsettled: bool,
    /// The read stopped at its part limit.
    pub more: bool,
}

/// Read one file, or a part of it, after its resume point.
type ParseJsonl<'a, P, C, Call> =
    &'a dyn Fn(&Path, Option<P>, PrefixCheck, PartLimit) -> std::io::Result<JsonlRead<P, C, Call>>;

/// OMP and Kimi share commit and resume ordering, not their record formats.
/// Their readers consume resume points; failed drains conservatively reread.
struct JsonlFiles<'a, P, C, Call> {
    state: &'a SharedState,
    key: &'a str,
    label: &'a str,
    cache: &'a mut ResumeCache<P>,
    recorded_at_ms: i64,
    stop: &'a AtomicBool,
    parse: ParseJsonl<'a, P, C, Call>,
    reference: &'a dyn Fn(&Call) -> &str,
    map: &'a dyn Fn(Call) -> Result<EventRecordRequest, String>,
    add_counts: &'a dyn Fn(&mut C, &C) -> u64,
    offset: &'a dyn Fn(&P) -> u64,
    copies: Option<CopyRule>,
    mode: DrainMode,
    unlisted: Vec<Unlisted>,
}

struct JsonlBatch<P> {
    files: StagedFiles<P>,
    requests: Vec<EventRecordRequest>,
    evidence: Vec<super::SetAsideRecord>,
}

impl<P> Default for JsonlBatch<P> {
    fn default() -> Self {
        Self {
            files: StagedFiles::default(),
            requests: Vec::new(),
            evidence: Vec::new(),
        }
    }
}

impl<P, C: Clone + Default, Call> BatchReader for JsonlFiles<'_, P, C, Call> {
    type Batch = JsonlBatch<P>;
    type Outcome = JsonlDrainOutcome<C>;
    type Written = ();

    fn never_read(&self, path: &Path) -> bool {
        self.cache.windows.get(path).is_none()
    }

    fn read_file(
        &mut self,
        path: &Path,
        part: PartLimit,
        batch: &mut Self::Batch,
        outcome: &mut Self::Outcome,
    ) -> Result<FilePart, SourceDrainError> {
        let (mode, now, label) = (self.mode, self.recorded_at_ms, self.label);
        let stat = match FileStat::read_in_lane(path, mode) {
            Ok(stat) => stat,
            Err(error) => {
                outcome
                    .read_errors
                    .push(format!("stat {label} session {}: {error}", path.display()));
                batch.files.paths.push(path.to_path_buf());
                batch.files.checkpoints.insert(path.to_path_buf(), None);
                return Ok(FilePart::Finished);
            }
        };
        let window = self.cache.windows.get(path);
        if !mode.is_full() && self.cache.skipped_by_fast_lane(path, &stat, now) {
            return Ok(FilePart::Finished);
        }
        let resumable = self.cache.resume.contains_key(path);
        if resumable && window.is_some_and(|window| window.defer(path, &stat, now)) {
            return Ok(FilePart::Finished);
        }
        batch.files.paths.push(path.to_path_buf());
        let point = self.cache.resume.remove(path);
        let previous_offset = point.as_ref().map(self.offset);
        let parsed = match (self.parse)(path, point, PrefixCheck::Window, part) {
            Ok(parsed) => parsed,
            Err(_) if self.stop.load(std::sync::atomic::Ordering::Relaxed) => {
                return Err(SourceDrainError::Stopped)
            }
            Err(error) => {
                outcome
                    .read_errors
                    .push(format!("read {label} session {}: {error}", path.display()));
                // The parser consumed the old resume state. Retry from the
                // start rather than accepting partial output or an offset.
                batch.files.next.windows.insert(
                    path.to_path_buf(),
                    WindowSchedule::after_read(window, stat, now, false, false),
                );
                batch.files.checkpoints.insert(path.to_path_buf(), None);
                return Ok(FilePart::Finished);
            }
        };
        let next_offset = parsed.resume.as_ref().map(self.offset);
        batch.files.next.windows.insert(
            path.to_path_buf(),
            WindowSchedule::after_read(
                window,
                stat.clone(),
                now,
                parsed.resumed && next_offset == previous_offset,
                next_offset == Some(stat.len) && !parsed.unsettled,
            ),
        );
        if parsed.more {
            batch.files.next.unfinished.insert(path.to_path_buf());
        } else {
            outcome.files_read += 1;
            outcome.files_resumed += usize::from(parsed.resumed);
        }
        outcome.hashed_bytes += parsed.hashed_bytes;
        let skipped = (self.add_counts)(&mut outcome.counts, &parsed.counts);
        if skipped > 0 {
            *outcome
                .skipped_lines_by_file
                .entry(path.to_path_buf())
                .or_default() += skipped;
        }
        outcome.calls_emitted += parsed.calls.len();
        if let Some(point) = parsed.resume {
            batch.files.next.resume.insert(path.to_path_buf(), point);
        }
        let evidence_before = batch.evidence.len();
        batch.evidence.extend(dropped_usage(path, parsed.dropped));
        for call in parsed.calls {
            let reference = (self.reference)(&call).to_owned();
            match (self.map)(call) {
                Ok(request) => batch.requests.push(request),
                Err(reason) => {
                    let locator = format!("{path:?}:{reference}");
                    batch.evidence.push(super::SetAsideRecord {
                        locator,
                        reason,
                        spending_missing: true,
                    });
                    outcome.calls_set_aside += 1;
                }
            }
        }
        batch.files.note_checkpoint(
            self.cache,
            path,
            parsed.resumed,
            batch.evidence.len() != evidence_before || skipped > 0,
            !parsed.more,
        );
        Ok(FilePart::of(parsed.more))
    }

    fn records(batch: &Self::Batch) -> usize {
        batch.requests.len() + batch.evidence.len()
    }

    fn write(
        &mut self,
        batch: &mut Self::Batch,
        outcome: &mut Self::Outcome,
        more_to_read: bool,
    ) -> Result<(), SourceDrainError> {
        let tally = record_requests_progress_and_files(
            self.state,
            self.key,
            &batch.requests,
            &batch.evidence,
            self.copies,
            self.recorded_at_ms,
            &|| self.stop.load(std::sync::atomic::Ordering::Relaxed),
            self.mode,
            Coverage::of(
                more_to_read,
                !(outcome.read_errors.is_empty() && self.unlisted.is_empty()),
            ),
            Some(file_history::SaveFiles {
                history: &mut self.cache.history,
                changes: &batch.files.checkpoints,
                now: self.recorded_at_ms,
            }),
        )?;
        outcome.rows_recorded += tally.recorded;
        outcome.exact_redeliveries += tally.exact_redeliveries;
        outcome.quarantined_redeliveries += tally.quarantined_redeliveries;
        outcome.copies_skipped += tally.copies_skipped;
        Ok(())
    }

    fn adopt(&mut self, batch: Self::Batch, (): ()) {
        self.cache.adopt(batch.files, self.mode);
    }

    fn roll_back(&mut self, batch: Self::Batch) {
        self.cache.forget_consumed(&batch.files.paths, self.mode);
    }

    fn complete(&mut self, files: &[PathBuf]) {
        if self.mode.is_full() {
            let known = self.cache.below(&self.unlisted);
            self.cache
                .retain_files(&files.iter().chain(&known).collect());
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn drain_jsonl<P, C: Clone + Default, Call>(
    state: &SharedState,
    key: &str,
    reader_version: i64,
    label: &str,
    root: &SourceRoot,
    // Read together with the root on a full drain.
    others: OtherFolders,
    cache: &std::sync::Mutex<ResumeCache<P>>,
    pass: &ReadPass<JsonlDrainOutcome<C>>,
    recorded_at_ms: i64,
    stop: &AtomicBool,
    keep: &dyn Fn(&Path) -> bool,
    parse: impl Fn(&Path, Option<P>, PrefixCheck, PartLimit) -> std::io::Result<JsonlRead<P, C, Call>>,
    reference: impl Fn(&Call) -> &str,
    map: impl Fn(Call) -> Result<EventRecordRequest, String>,
    add_counts: impl Fn(&mut C, &C) -> u64,
    offset: impl Fn(&P) -> u64,
    copies: Option<CopyRule>,
    mode: DrainMode,
) -> Result<JsonlDrainOutcome<C>, SourceDrainError> {
    if mode.is_full() {
        pass.begin_drain();
    }
    let root_label = format!("{label} sessions");
    let folders = match root {
        SourceRoot::Path(usual) if mode.is_full() => session_folders(usual, others),
        _ => SessionFolders::default(),
    };
    let first = folders.first().map(|path| SourceRoot::Path(path.into()));
    let root = first.as_ref().unwrap_or(root);
    let Some(root) = present_root_in_lane(state, key, root, &root_label, mode)? else {
        pass.reset();
        *cache
            .lock()
            .map_err(|_| format!("{label} cache lock poisoned"))? = ResumeCache::default();
        return Ok(JsonlDrainOutcome {
            root_absent: true,
            ..JsonlDrainOutcome::default()
        });
    };
    with_cache(cache, label, |cache| {
        let mut unlisted = Vec::new();
        let mut files = mode
            .files(&cache.windows, recorded_at_ms, || {
                let found = session_files(folders, keep)?;
                unlisted = found.unlisted;
                Ok(found.files)
            })
            .map_err(|error| format!("read {root_label} root {}: {error}", root.display()))?;
        if mode.is_full() {
            cache.history.retain_unread(
                state,
                key,
                reader_version,
                recorded_at_ms,
                &mut files,
                &unlisted,
                stop,
            )?;
        }
        let mut reader = JsonlFiles {
            state,
            key,
            label,
            cache,
            recorded_at_ms,
            stop,
            parse: &parse,
            reference: &reference,
            map: &map,
            add_counts: &add_counts,
            offset: &offset,
            copies,
            mode,
            unlisted,
        };
        let mut outcome = read_in_batches(&mut reader, pass.lane(mode), &files, stop)?;
        outcome.unlisted = reader.unlisted.into_iter().map(|gap| gap.reason).collect();
        Ok(outcome)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Also when one folder lies in another or a link leads to it, and then the
    /// file is found through the usual folder.
    #[test]
    fn a_session_file_is_found_once_wherever_the_folders_lie() {
        let temp = tempfile::tempdir().unwrap();
        let at = |name: &str| temp.path().join(name);
        let usual = at("agent/sessions");
        for name in ["agent/sessions/inner", "other", "linked"] {
            std::fs::create_dir_all(at(name)).unwrap();
        }
        let files = [
            at("agent/beside.jsonl"),
            at("agent/sessions/a.jsonl"),
            at("agent/sessions/inner/b.jsonl"),
            at("other/c.jsonl"),
        ];
        for file in &files {
            std::fs::write(file, "").unwrap();
        }
        #[cfg(unix)]
        for (name, target) in [("usual", &usual), ("agent", &at("agent"))] {
            std::os::unix::fs::symlink(target, at("linked").join(name)).unwrap();
        }
        let listed = |others: &[&str]| {
            let others = OtherFolders {
                folders: others.iter().map(|name| at(name)).collect(),
                unlisted: Vec::new(),
            };
            let folders = session_folders(&usual, others);
            let keep = |path: &Path| path.extension().is_some_and(|kind| kind == "jsonl");
            let found = session_files(folders, &keep).unwrap();
            assert!(found.unlisted.is_empty(), "{:?}", found.unlisted);
            found.files
        };
        assert_eq!(listed(&[]), files[1..3]);
        assert_eq!(listed(&["agent/sessions/inner"]), files[1..3]);
        assert_eq!(listed(&["agent"]), files[..3]);
        assert_eq!(listed(&["other", "other"]), files[1..]);
        #[cfg(unix)]
        assert_eq!(listed(&["linked/usual"]), files[1..3]);
        #[cfg(unix)]
        assert_eq!(listed(&["linked/agent"]).len(), 3);
    }

    #[test]
    fn a_lasting_problem_is_logged_when_it_begins_or_changes() {
        let problem = LastingProblem::default();
        let logged = [Some("a"), Some("a"), Some("b"), None, Some("b")]
            .map(|reason| problem.note("pi", reason.map(str::to_owned), "not read"));
        assert_eq!(logged, [true, false, true, false, true]);
    }

    #[test]
    fn partial_jsonl_drain_keeps_last_success_and_marks_pending_in_commit() {
        let root = tempfile::tempdir().unwrap();
        let good = root.path().join("good.jsonl");
        std::fs::write(&good, "{}\n").unwrap();
        std::fs::write(root.path().join("unreadable.jsonl"), "{}\n").unwrap();
        let state = crate::test_support::test_state();
        let key = "omp";
        ensure_runtime_row(&state, key).unwrap();
        state
            .ordered_write(|tx| {
                mark_current_in_tx(tx, key, key, 100)?;
                Ok(((), true))
            })
            .unwrap();
        let outcome = drain_jsonl(
            &state,
            key,
            1,
            "Oh My Pi",
            &SourceRoot::Path(root.path().to_path_buf()),
            OtherFolders::default(),
            &std::sync::Mutex::new(ResumeCache::<u64>::default()),
            &ReadPass::default(),
            200,
            &AtomicBool::new(false),
            &|_| true,
            |path, _, _, _| {
                if path != good {
                    return Err(std::io::ErrorKind::PermissionDenied.into());
                }
                Ok(JsonlRead {
                    calls: vec!["usable"],
                    dropped: Vec::new(),
                    counts: (),
                    hashed_bytes: 0,
                    resumed: false,
                    resume: None,
                    unsettled: false,
                    more: false,
                })
            },
            |id| id,
            |id| {
                Ok(serde_json::from_value(serde_json::json!({
                    "producer": key, "producer_ref": id, "charge_basis": "unknown",
                    "occurred_at_ms": 50, "measurements": [{"role":"input", "unit":"token",
                    "kind":"raw", "source":"usage", "quantity_units":7, "quantity_exponent":0}]
                }))
                .unwrap())
            },
            |_, _| 0,
            |offset| *offset,
            None,
            DrainMode::Full,
        )
        .unwrap();
        assert_eq!(outcome.rows_recorded, 1);
        assert_eq!(outcome.read_errors.len(), 1);
        let committed = state.with_conn(|conn| {
            conn.query_row(
                "SELECT last_success_ms,pending_unknown,quantity_units FROM source_runtime,measurement
                 JOIN usage_event USING(event_key) WHERE source_key=?1 AND producer_ref='usable'",
                [key], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, bool>(1)?, row.get::<_, i64>(2)?)),
            ).map_err(|err| err.to_string())
        }).unwrap();
        assert_eq!(committed, (100, true, 7));
    }
}
