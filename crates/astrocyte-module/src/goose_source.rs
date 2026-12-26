//! Goose's session store producer and ledger ingest mapping.
//!
//! Reads Goose's platform-specific session database read-only through
//! `astrocyte_readers::sessions::goose`. Goose owns that store; nothing here
//! writes, indexes or migrates it.
//!
//! One event is one model request: a row of `usage_ledger`, which Goose keeps
//! since version 1.45. Its reference is `<session>:<seconds>:<row id>`. The time
//! is in there because row ids start at 1 again when a person deletes the
//! database, on the same day even with the same session id.
//!
//! What the ledger doesn't hold is ONE EVENT WITH A CHAT'S ACCUMULATED USAGE,
//! NOT ONE CALL. Its reference is the session id. Goose keeps nothing finer for
//! chats from before the ledger. While such a chat has no request in the ledger,
//! it can still grow, so it is recorded once its own `updated_at` is at least
//! [`GOOSE_QUIET_WINDOW_MS`] old on the drain's clock. If it grows after that,
//! it is delivered again with the new totals and the ledger quarantines that
//! delivery. The quarantine is the correct and visible outcome: it is a real
//! change in what Goose claims about the session, and it must never be
//! overwritten or re-summed into a second event.
//!
//! The ledger is append-only, so nothing may count twice:
//!
//! - A chat's total is recorded without the chat's requests.
//! - Earlier versions recorded whole chats, requests included. The requests
//!   such a total covers are left out ([`RecordedChat::holds`]).
//! - A row's provider is the chat's present one and can change, so a recorded
//!   request is never delivered again: the ledger would refuse it.
//! - Chats that Goose runs through another app are left out
//!   ([`COUNTED_ELSEWHERE`]).

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
#[cfg(any(test, feature = "test-support"))]
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use astrocyte_core::clock::due;
use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::ingest::{EventRecordRequest, MeasurementInput};
use astrocyte_readers::sessions::goose::{
    read_goose, GooseAnchor, GooseReadCounts, GooseReadFrom, GooseRequest, GooseSession, GooseUsage,
};
use rusqlite::OptionalExtension;

use crate::refresher::harness_drain::{
    derived_measurement, ensure_runtime_row, health_reason, note_committed, progress_mark,
    record_events_in_tx, record_set_aside_in_tx, record_source_discovery, remove_runtime_row,
    verbatim_measurement, Coverage, DrainMode, HarnessSource, RecordTally,
};
use crate::refresher::{SetAsideRecord, SourceDrainError};
use crate::state::SharedState;

pub(crate) const GOOSE_SOURCE_KEY: &str = "goose";

/// How long a session's `updated_at` must be in the past before its
/// accumulated usage is recorded. A day: Goose sessions are interactive, and
/// one resumed within a day of its last change is still being used.
pub(crate) const GOOSE_QUIET_WINDOW_MS: i64 = 24 * 60 * 60 * 1000;
const POSITION_SAVE_MS: i64 = 10 * 60 * 1000;

/// Ledger rows read and committed at once.
const REQUEST_PAGE: usize = 2_000;

/// Values of `provider_name` for programs that Goose starts with their own
/// history on. They write their own session files, which the Claude Code,
/// Codex, Gemini CLI and Pi readers count. Nothing else reads the history of
/// `copilot-acp`, `amp-acp` and `cursor-agent`, so those are counted here.
const COUNTED_ELSEWHERE: [&str; 6] = [
    "claude-code",
    "claude-acp",
    "codex",
    "codex-acp",
    "gemini-cli",
    "pi-acp",
];

/// A chat can change its provider, but Goose keeps only the present one. So a
/// chat is judged as a whole, by the provider it has when it is read.
fn counted_elsewhere(provider: Option<&str>) -> bool {
    provider.is_some_and(|provider| COUNTED_ELSEWHERE.contains(&provider))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct GooseDrainOutcome {
    /// `sessions.db` does not exist: no Goose lane.
    pub root_absent: bool,
    /// The store was queried this drain, including successful idle reads.
    pub store_read: bool,
    pub counts: GooseReadCounts,
    /// Sessions changed within the quiet window: not recorded yet.
    pub sessions_live: usize,
    /// Sessions without a readable `updated_at`, whose quietness cannot be
    /// judged. Not recorded; none measured.
    pub sessions_without_update_time: usize,
    pub sessions_emitted: usize,
    pub requests_emitted: usize,
    pub rows_recorded: usize,
    pub exact_redeliveries: usize,
    pub quarantined_redeliveries: usize,
}

impl GooseDrainOutcome {
    /// Usage in session totals seen and not recorded for a reason other than
    /// waiting out the quiet window. Unreadable requests are set aside instead.
    pub fn usage_not_ingested(&self) -> u64 {
        self.counts.unreadable_rows + self.sessions_without_update_time as u64
    }
}

#[derive(Debug, Clone)]
enum GooseStore {
    Path(PathBuf),
    Unresolved(String),
}

#[derive(Debug, Clone, Default)]
struct GooseCache {
    /// What was last committed for each session, so a session re-read
    /// unchanged is not sent again. That matters for a quarantined session:
    /// every re-send of its changed totals would add another rejected
    /// delivery row.
    sent: HashMap<String, EventRecordRequest>,
    position: GoosePosition,
    saved: GoosePosition,
    saved_for_other_store: bool,
    save_at_ms: Option<i64>,
    /// The last page was full, so more ledger rows may be waiting.
    more_requests: bool,
    signature: Option<(Option<(u64, u64)>, u64)>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct GoosePosition {
    // Keep the exact SQLite update-time bound through a JSON round trip.
    through_bits: Option<u64>,
    recheck: HashSet<String>,
    requests: Option<GooseAnchor>,
    sessions: Option<GooseAnchor>,
}

impl GoosePosition {
    fn load(state: &SharedState, path: &Path) -> Result<(Self, bool), String> {
        let saved = state.with_conn(|conn| {
            conn.query_row(
                "SELECT path,position FROM goose_position WHERE source_key=?1",
                [GOOSE_SOURCE_KEY],
                |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()
            .map_err(|error| error.to_string())
        })?;
        let Some((saved_path, json)) = saved else {
            return Ok((Self::default(), false));
        };
        if saved_path == path.as_os_str().as_encoded_bytes() {
            if let Ok(position) = serde_json::from_str(&json) {
                return Ok((position, false));
            }
        }
        // A moved store or invalid mark must not leave the old row behind
        // even when the new store turns out to be empty.
        Ok((Self::default(), true))
    }

    fn save(&self, tx: &rusqlite::Transaction<'_>, path: &Path) -> Result<(), String> {
        if self == &Self::default() {
            tx.execute(
                "DELETE FROM goose_position WHERE source_key=?1",
                [GOOSE_SOURCE_KEY],
            )
            .map_err(|error| error.to_string())?;
            return Ok(());
        }
        let json = serde_json::to_string(self).map_err(|error| error.to_string())?;
        tx.execute(
            "INSERT INTO goose_position (source_key,path,position) VALUES (?1,?2,?3)
             ON CONFLICT(source_key) DO UPDATE SET path=excluded.path,position=excluded.position",
            rusqlite::params![GOOSE_SOURCE_KEY, path.as_os_str().as_encoded_bytes(), json],
        )
        .map_err(|error| error.to_string())?;
        Ok(())
    }
}

/// A process-local view over Goose's session store.
pub(crate) struct GooseSource {
    store: GooseStore,
    quiet_window_ms: i64,
    request_page: usize,
    cache: Mutex<GooseCache>,
}

impl GooseSource {
    #[cfg_attr(
        any(test, feature = "test-support"),
        expect(
            dead_code,
            reason = "tests inject an environment instead of reading process variables"
        )
    )]
    pub(crate) fn from_environment() -> Self {
        Self::from_env(&cortexkit_paths::SystemEnv)
    }

    pub(crate) fn from_env(env: &impl cortexkit_paths::EnvSource) -> Self {
        Self {
            store: match crate::harness_paths::goose(env) {
                Ok(path) => GooseStore::Path(path),
                Err(error) => GooseStore::Unresolved(error.to_string()),
            },
            quiet_window_ms: GOOSE_QUIET_WINDOW_MS,
            request_page: REQUEST_PAGE,
            cache: Mutex::new(GooseCache::default()),
        }
    }

    /// XDG-only fixture layout keeps existing drain/health tests independent of
    /// the host platform. Production discovery uses `from_env` instead.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn from_home(home: Option<OsString>, xdg_data_home: Option<OsString>) -> Self {
        let configured = xdg_data_home.filter(|value| !value.to_string_lossy().trim().is_empty());
        let data = match (configured, home) {
            (Some(dir), _) if Path::new(&dir).is_absolute() => Ok(PathBuf::from(dir)),
            (Some(dir), _) => Err(format!(
                "XDG_DATA_HOME is relative ({dir:?}); refusing to resolve the Goose store"
            )),
            (None, Some(home)) if Path::new(&home).is_absolute() => {
                Ok(PathBuf::from(home).join(".local").join("share"))
            }
            (None, Some(home)) => Err(format!(
                "HOME is relative ({home:?}); refusing to resolve the Goose store"
            )),
            (None, None) => Err("HOME is unset; cannot resolve the Goose store".to_string()),
        };
        Self {
            store: match data {
                Ok(data) => GooseStore::Path(data.join("goose/sessions/sessions.db")),
                Err(reason) => GooseStore::Unresolved(reason),
            },
            quiet_window_ms: GOOSE_QUIET_WINDOW_MS,
            request_page: REQUEST_PAGE,
            cache: Mutex::new(GooseCache::default()),
        }
    }

    /// A source over the store file at `db_path`.
    #[cfg(test)]
    pub(crate) fn at(db_path: impl Into<PathBuf>) -> Self {
        Self {
            store: GooseStore::Path(db_path.into()),
            quiet_window_ms: GOOSE_QUIET_WINDOW_MS,
            request_page: REQUEST_PAGE,
            cache: Mutex::new(GooseCache::default()),
        }
    }

    /// Read the store and commit the next page of requests and every session
    /// total that is due.
    ///
    /// The store is queried on every drain, never skipped on an unchanged
    /// length or mtime: file metadata is not a reliable change signal. Update
    /// times select changed sessions; live and unreadable sessions are also
    /// reconsidered. Row numbers also find new sessions with old times. An
    /// idle drain marks health without writing history. Setting `stop` abandons
    /// the drain without adopting its position.
    pub(crate) fn drain(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<GooseDrainOutcome, SourceDrainError> {
        let db_path = match &self.store {
            GooseStore::Path(path) => path,
            GooseStore::Unresolved(reason) => {
                ensure_runtime_row(state, GOOSE_SOURCE_KEY)?;
                return Err(reason.clone().into());
            }
        };
        match std::fs::metadata(db_path) {
            Ok(_) => {
                record_source_discovery(state, GOOSE_SOURCE_KEY, db_path.display(), true);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                record_source_discovery(state, GOOSE_SOURCE_KEY, db_path.display(), false);
                remove_runtime_row(state, GOOSE_SOURCE_KEY)?;
                let mut cache = self
                    .cache
                    .lock()
                    .map_err(|_| "Goose cache lock poisoned".to_string())?;
                *cache = GooseCache::default();
                return Ok(GooseDrainOutcome {
                    root_absent: true,
                    ..GooseDrainOutcome::default()
                });
            }
            Err(error) => {
                ensure_runtime_row(state, GOOSE_SOURCE_KEY)?;
                return Err(
                    format!("inspect Goose database {}: {error}", db_path.display()).into(),
                );
            }
        }
        ensure_runtime_row(state, GOOSE_SOURCE_KEY)?;
        let database = astrocyte_readers::read_io::open(db_path)
            .map_err(|error| format!("open Goose database {}: {error}", db_path.display()))?;
        let metadata = database
            .metadata()
            .map_err(|error| format!("inspect Goose database {}: {error}", db_path.display()))?;
        let signature = (
            astrocyte_readers::file_identity::file_identity(&database, &metadata),
            metadata.len(),
        );
        drop(database);

        let mut outcome = GooseDrainOutcome::default();
        if stop.load(Ordering::Relaxed) {
            return Err(SourceDrainError::Stopped);
        }

        let mut cache = self
            .cache
            .lock()
            .map_err(|_| "Goose cache lock poisoned".to_string())?;
        if cache.save_at_ms.is_none() {
            let (saved, stale) = GoosePosition::load(state, db_path)?;
            cache.position = saved.clone();
            cache.saved = saved;
            cache.saved_for_other_store = stale;
            cache.save_at_ms = Some(recorded_at_ms);
        }
        let replaced = cache
            .signature
            .is_some_and(|old| old.0 != signature.0 || signature.1 < old.1);
        let from = if replaced {
            GoosePosition::default()
        } else {
            cache.position.clone()
        };
        let read = read_goose(
            db_path,
            &GooseReadFrom {
                updated: from.through_bits.map(f64::from_bits),
                recheck: from.recheck,
                requests: from.requests,
                sessions: from.sessions,
                request_limit: self.request_page,
            },
        )?;
        outcome.store_read = true;
        outcome.counts = read.counts;

        let mut evidence: Vec<_> = read
            .unreadable_requests
            .iter()
            .filter(|row| !counted_elsewhere(row.provider.as_deref()))
            .map(|row| SetAsideRecord {
                locator: format!("{db_path:?}:usage_ledger:{}", row.id),
                reason: row.reason.clone(),
                spending_missing: true,
            })
            .collect();
        evidence.extend(
            read.unreadable_sessions
                .iter()
                .filter(|row| !counted_elsewhere(row.provider.as_deref()))
                .map(|row| SetAsideRecord {
                    locator: format!("{db_path:?}:sessions:rowid:{}", row.rowid),
                    reason: row.reason.to_owned(),
                    spending_missing: true,
                }),
        );
        let mut requests = new_requests(state, read.requests, &read.sessions)?;
        outcome.requests_emitted = requests.len();

        let mut recheck = read.recheck;
        let mut sent_now = Vec::new();
        for session in read.sessions {
            if counted_elsewhere(session.provider.as_deref()) {
                continue;
            }
            if read.has_ledger && (session.created_with_ledger || session.usage.is_empty()) {
                // Goose writes a row for everything it spends since it has the
                // ledger. If a newer chat has more than its rows explain, it was
                // imported: the rest was spent in the chat it is a copy of, and
                // is counted there.
                continue;
            }
            if session.has_requests {
                // From now on only the rows grow, so the rest is final. Its
                // provider and model are the chat's present ones: delivering a
                // recorded total again could only be refused.
                if RecordedChat::read_total(state, &session.session_id)?.is_some() {
                    continue;
                }
            } else {
                match session.updated_at_ms {
                    None => {
                        evidence.push(SetAsideRecord {
                            locator: format!("{db_path:?}:sessions:id:{:?}", session.session_id),
                            reason: "session with usage has no readable update time".to_owned(),
                            spending_missing: true,
                        });
                        recheck.insert(session.session_id);
                        outcome.sessions_without_update_time += 1;
                        continue;
                    }
                    Some(updated)
                        if recorded_at_ms.saturating_sub(updated) < self.quiet_window_ms =>
                    {
                        outcome.sessions_live += 1;
                        recheck.insert(session.session_id);
                        continue;
                    }
                    Some(_) => {}
                }
            }
            let request = map_session(session)?;
            if replaced || read.restarted || cache.sent.get(&request.producer_ref) != Some(&request)
            {
                sent_now.push((request.producer_ref.clone(), request.clone()));
                requests.push(request);
            }
        }
        outcome.sessions_emitted = sent_now.len();

        let through = if replaced || read.restarted {
            read.through
        } else {
            read.through
                .into_iter()
                .chain(from.through_bits.map(f64::from_bits))
                .reduce(f64::max)
        };
        let position = GoosePosition {
            through_bits: through.map(f64::to_bits),
            recheck,
            requests: read.requests_anchor,
            sessions: read.sessions_anchor,
        };
        let mark = progress_mark(
            GOOSE_SOURCE_KEY,
            GOOSE_SOURCE_KEY,
            recorded_at_ms,
            Coverage::of(read.more_requests, false),
        );
        let mut stopped = false;
        let committed = DrainMode::Full.write(state, GOOSE_SOURCE_KEY, |tx| {
            if stop.load(Ordering::Relaxed) {
                stopped = true;
                return Err("Goose ingest stopped".to_owned());
            }
            let before = tx.total_changes();
            let dispositions = record_events_in_tx(
                state,
                tx,
                GOOSE_SOURCE_KEY,
                &requests,
                None,
                recorded_at_ms,
                &|| stop.load(Ordering::Relaxed),
                &mut stopped,
            )?;
            let newly_seen =
                record_set_aside_in_tx(tx, GOOSE_SOURCE_KEY, &evidence, recorded_at_ms)?;
            let save = (position != cache.saved || cache.saved_for_other_store)
                && (tx.total_changes() != before
                    || due(cache.save_at_ms, POSITION_SAVE_MS, recorded_at_ms));
            if save {
                position.save(tx, db_path)?;
            }
            Ok((
                (
                    RecordTally::from_dispositions(dispositions),
                    newly_seen,
                    save,
                ),
                Some(mark),
            ))
        });
        let (tally, newly_seen, saved) = match committed {
            Ok(result) => result,
            Err(_) if stopped => return Err(SourceDrainError::Stopped),
            Err(reason) => return Err(SourceDrainError::Failed(reason)),
        };
        note_committed(
            state,
            GOOSE_SOURCE_KEY,
            recorded_at_ms,
            &newly_seen,
            tally.recorded,
        );
        outcome.rows_recorded = tally.recorded;
        outcome.exact_redeliveries = tally.exact_redeliveries;
        outcome.quarantined_redeliveries = tally.quarantined_redeliveries;

        if replaced || read.restarted {
            cache.sent.clear();
        }
        cache.sent.extend(sent_now);
        if saved {
            cache.saved = position.clone();
            cache.saved_for_other_store = false;
            cache.save_at_ms = Some(recorded_at_ms);
        }
        cache.position = position;
        cache.more_requests = read.more_requests;
        cache.signature = Some(signature);
        Ok(outcome)
    }
}

impl HarnessSource for GooseSource {
    fn source_key(&self) -> &'static str {
        GOOSE_SOURCE_KEY
    }

    fn flush_history(&self, state: &SharedState) -> Result<(), String> {
        let GooseStore::Path(path) = &self.store else {
            return Ok(());
        };
        let mut cache = self
            .cache
            .lock()
            .map_err(|_| "Goose cache lock poisoned".to_owned())?;
        if cache.position != cache.saved || cache.saved_for_other_store {
            state.ordered_tail_write(|tx| {
                cache.position.save(tx, path)?;
                Ok(((), true))
            })?;
            cache.saved = cache.position.clone();
            cache.saved_for_other_store = false;
        }
        Ok(())
    }

    fn has_unread_history(&self) -> bool {
        self.cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .more_requests
    }

    fn drain_for_health(
        &self,
        state: &SharedState,
        recorded_at_ms: i64,
        stop: &AtomicBool,
    ) -> Result<Option<String>, SourceDrainError> {
        let outcome = self.drain(state, recorded_at_ms, stop)?;
        Ok(health_reason(
            "Goose",
            outcome.quarantined_redeliveries,
            outcome.usage_not_ingested(),
        ))
    }
}

/// What our ledger holds of one chat.
struct RecordedChat {
    /// The id and time of the recorded request with the highest id.
    last_request: Option<(i64, i64)>,
    /// Requests up to this time are part of the recorded total.
    covered_until_ms: Option<i64>,
}

/// The recorded total of a chat.
struct RecordedTotal {
    recorded_at_ms: i64,
    quantities: BTreeMap<String, i64>,
}

impl RecordedChat {
    /// `rest` is the chat's total without its requests, or `None` when it
    /// can't be read.
    fn read(
        state: &SharedState,
        session_id: &str,
        rest: Option<GooseUsage>,
    ) -> Result<Self, String> {
        let rest = rest
            .map(|usage| Ok::<_, String>(quantities(&total_measurements(usage)?)))
            .transpose()?;
        // Earlier versions recorded the whole chat, so their total differs from
        // the rest by the chat's requests up to then. They waited until the
        // chat had been quiet for a day, so the time of the recording clearly
        // separates the requests in the total from later ones. If the rest
        // can't be read, the total may be such a one, so it counts as one.
        let covered_until_ms = Self::read_total(state, session_id)?
            .filter(|total| rest.as_ref() != Some(&total.quantities))
            .map(|total| total.recorded_at_ms);
        Ok(Self {
            last_request: Self::read_last_request(state, session_id)?,
            covered_until_ms,
        })
    }

    fn read_total(state: &SharedState, session_id: &str) -> Result<Option<RecordedTotal>, String> {
        state.with_conn(|conn| {
            let read = || -> rusqlite::Result<Option<RecordedTotal>> {
                let event: Option<(i64, i64)> = conn
                    .prepare_cached(
                        "SELECT event_key,recorded_at_ms FROM usage_event
                         WHERE producer=?1 AND producer_lineage=?2 AND producer_ref=?2",
                    )?
                    .query_row([GOOSE_SOURCE_KEY, session_id], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })
                    .optional()?;
                let Some((event_key, recorded_at_ms)) = event else {
                    return Ok(None);
                };
                let quantities = conn
                    .prepare_cached(
                        "SELECT role,quantity_units FROM measurement
                         WHERE event_key=?1 AND quantity_units<>0",
                    )?
                    .query_map([event_key], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect::<Result<_, _>>()?;
                Ok(Some(RecordedTotal {
                    recorded_at_ms,
                    quantities,
                }))
            };
            read().map_err(|error| format!("read recorded Goose total: {error}"))
        })
    }

    fn read_last_request(
        state: &SharedState,
        session_id: &str,
    ) -> Result<Option<(i64, i64)>, String> {
        state.with_conn(|conn| {
            let read = || -> rusqlite::Result<Option<(i64, i64)>> {
                // `;` follows `:`, so this is every reference that starts with
                // `<session>:`, without the one of the chat's total.
                let mut statement = conn.prepare_cached(
                    "SELECT producer_ref FROM usage_event
                     WHERE producer=?1 AND producer_lineage=?2
                       AND producer_ref>?2||':' AND producer_ref<?2||';'",
                )?;
                let mut rows = statement.query([GOOSE_SOURCE_KEY, session_id])?;
                let mut last = None;
                while let Some(row) = rows.next()? {
                    let reference: String = row.get(0)?;
                    last = last.max(parse_request_ref(&reference));
                }
                Ok(last)
            };
            read().map_err(|error| format!("read recorded Goose requests: {error}"))
        })
    }

    /// Whether `request` is recorded already, or was passed over for a reason
    /// that still holds. Rows are committed in the order of their ids, so a
    /// row below the last recorded one was read before: it is recorded, set
    /// aside, or was left out while the chat ran through another app. A later
    /// time means a new database whose ids started at 1 again.
    fn holds(&self, request: &GooseRequest) -> bool {
        self.last_request
            .is_some_and(|(id, at_s)| request.id <= id && request.created_at_s <= at_s)
            || self
                .covered_until_ms
                .is_some_and(|until| request.created_at_ms <= until)
    }
}

fn request_ref(request: &GooseRequest) -> String {
    format!(
        "{}:{}:{}",
        request.session_id, request.created_at_s, request.id
    )
}

/// The row id and the time in seconds of a [`request_ref`].
fn parse_request_ref(reference: &str) -> Option<(i64, i64)> {
    let mut parts = reference.rsplitn(3, ':');
    let id = parts.next()?.parse().ok()?;
    let at_s = parts.next()?.parse().ok()?;
    Some((id, at_s))
}

/// The quantities that are not zero: Goose turns an absent counter of a total
/// into zero when it continues the chat, and that changes nothing.
fn quantities(measurements: &[MeasurementInput]) -> BTreeMap<String, i64> {
    measurements
        .iter()
        .filter_map(|measured| Some((measured.role.clone(), measured.quantity_units?)))
        .filter(|(_, quantity)| *quantity != 0)
        .collect()
}

/// The requests of one page that have to be recorded.
fn new_requests(
    state: &SharedState,
    page: Vec<GooseRequest>,
    sessions: &[GooseSession],
) -> Result<Vec<EventRecordRequest>, String> {
    let rests: HashMap<&str, GooseUsage> = sessions
        .iter()
        .map(|session| (session.session_id.as_str(), session.usage))
        .collect();
    let mut chats: HashMap<String, RecordedChat> = HashMap::new();
    let mut requests = Vec::new();
    for request in page {
        if counted_elsewhere(request.provider.as_deref()) {
            continue;
        }
        let chat = match chats.entry(request.session_id.clone()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let rest = rests.get(entry.key().as_str()).copied();
                let chat = RecordedChat::read(state, entry.key(), rest)?;
                entry.insert(chat)
            }
        };
        if !chat.holds(&request) {
            requests.push(map_request(request)?);
        }
    }
    Ok(requests)
}

fn map_request(request: GooseRequest) -> Result<EventRecordRequest, String> {
    let usage = request.usage;
    let mut measurements = Vec::with_capacity(4);
    measurements.extend(derived_measurement(
        "input",
        "usage_ledger.input_tokens",
        usage.input,
    )?);
    measurements.extend(verbatim_measurement(
        "cache_read",
        "usage_ledger.cache_read_tokens",
        usage.cache_read,
    )?);
    measurements.extend(verbatim_measurement(
        "cache_write",
        "usage_ledger.cache_write_tokens",
        usage.cache_write,
    )?);
    measurements.extend(verbatim_measurement(
        "output",
        "usage_ledger.output_tokens",
        usage.output,
    )?);
    Ok(EventRecordRequest {
        producer_ref: request_ref(&request),
        project_root: request.project_root,
        occurred_at_ms: Some(request.created_at_ms),
        provider: request.provider,
        model: request.model,
        measurements,
        ..event_of(request.session_id)
    })
}

/// These quantities are ONE SESSION'S ACCUMULATED USAGE, not one call's. The
/// input quantity is the sum of every call's input, not a request's context
/// size, so nothing may select an `.above_context` price tier from it. Pricing
/// tells a total from a request by its reference (`EVENT_ONE_REQUEST_SQL`).
fn total_measurements(usage: GooseUsage) -> Result<Vec<MeasurementInput>, String> {
    let mut measurements = Vec::with_capacity(4);
    measurements.extend(derived_measurement(
        "input",
        "sessions.accumulated_input_tokens",
        usage.input,
    )?);
    measurements.extend(verbatim_measurement(
        "cache_read",
        "sessions.accumulated_cache_read_tokens",
        usage.cache_read,
    )?);
    measurements.extend(verbatim_measurement(
        "cache_write",
        "sessions.accumulated_cache_write_tokens",
        usage.cache_write,
    )?);
    measurements.extend(verbatim_measurement(
        "output",
        "sessions.accumulated_output_tokens",
        usage.output,
    )?);
    Ok(measurements)
}

fn map_session(session: GooseSession) -> Result<EventRecordRequest, String> {
    Ok(EventRecordRequest {
        // One total per session: the session id is the whole identity.
        producer_ref: session.session_id.clone(),
        project_root: session.project_root,
        // The session's start, as upstream dates it.
        occurred_at_ms: session.created_at_ms,
        provider: session.provider,
        model: session.model,
        measurements: total_measurements(session.usage)?,
        ..event_of(session.session_id)
    })
}

/// What every Goose event of a session has in common.
fn event_of(session_id: String) -> EventRecordRequest {
    EventRecordRequest {
        producer: GOOSE_SOURCE_KEY.to_string(),
        producer_lineage: Some(session_id.clone()),
        producer_ref: String::new(),
        prior_event_ref: None,
        harness: None,
        project_root: None,
        session: Some(session_id),
        run_ref: None,
        flow_ref: None,
        runner: None,
        work_class: None,
        occurred_at_ms: None,
        emitted_at_ms: None,
        terminal_status: None,
        attempt_ordinal: None,
        vendor_request_id: None,
        provider: None,
        model: None,
        account_ref: None,
        auth_selection: None,
        resolved_credential: None,
        plan_credit: None,
        budget_request_id: None,
        owner: None,
        charge_basis_mapping_version: None,
        charge_basis_overrides: None,
        // No column states how Goose authenticated; `provider_name` (for
        // example `chatgpt_codex`) names a provider integration, not who
        // paid.
        charge_basis: ChargeBasis::Unknown,
        measurements: Vec::new(),
        step_detail: Default::default(),
    }
}

#[cfg(test)]
#[path = "goose_requests_tests.rs"]
mod requests_tests;

// The SQLite reconciliation fixtures keep all token counts within i64.
#[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
#[cfg(test)]
mod tests {
    use super::*;
    use crate::refresher::run_iteration_with_harness;
    use crate::state::test_state;
    use astrocyte_readers::sessions::goose::read_goose_sessions;
    use rusqlite::Connection;
    use tempfile::TempDir;

    static NEVER_STOP: AtomicBool = AtomicBool::new(false);
    /// 2026-07-11 14:54:30 UTC, the fixture session's `updated_at`.
    const UPDATED_MS: i64 = 1_783_781_670_000;
    const QUIET: i64 = UPDATED_MS + GOOSE_QUIET_WINDOW_MS;

    const SCHEMA: &str =
        include_str!("../../astrocyte-readers/tests/fixtures/goose/schema-v14.sql");

    fn store(dir: &Path) -> PathBuf {
        let path = dir.join("goose/sessions/sessions.db");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let connection = Connection::open(&path).unwrap();
        connection.execute_batch(SCHEMA).unwrap();
        connection
            .execute_batch(
                r#"INSERT INTO sessions (id,working_dir,created_at,updated_at,provider_name,
                   model_config_json,input_tokens,output_tokens,accumulated_total_tokens,
                   accumulated_input_tokens,accumulated_output_tokens,
                   accumulated_cache_read_tokens)
                   VALUES ('20260711_1','/Users/u','2026-07-11 14:17:30','2026-07-11 14:54:30',
                   'chatgpt_codex','{"model_name":"gpt-5.5"}',12964,316,122726,119008,3718,0)"#,
            )
            .unwrap();
        path
    }

    /// Goose resumes a session: its totals grow and `updated_at` moves.
    fn grow(path: &Path, updated_at: &str) {
        Connection::open(path)
            .unwrap()
            .execute(
                "UPDATE sessions SET accumulated_input_tokens=accumulated_input_tokens+100,
                 accumulated_output_tokens=accumulated_output_tokens+10, updated_at=?1",
                [updated_at],
            )
            .unwrap();
    }

    fn drain(source: &GooseSource, state: &SharedState, at: i64) -> GooseDrainOutcome {
        source.drain(state, at, &NEVER_STOP).unwrap()
    }

    #[test]
    fn goose_reused_session_rowid_invalidates_the_saved_position() {
        let temp = TempDir::new().unwrap();
        let path = store(temp.path());
        let db = Connection::open(&path).unwrap();
        let source = GooseSource::at(&path);
        let state = test_state();
        let at = 1_800_000_000_000;
        assert_eq!(drain(&source, &state, at).rows_recorded, 1);
        db.execute(
            "UPDATE sessions SET id='restored',updated_at='2026-07-10 00:00:00'",
            [],
        )
        .unwrap();
        assert_eq!(
            drain(&GooseSource::at(&path), &state, at + 1).rows_recorded,
            1
        );
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='goose'"
            ),
            2
        );
    }

    fn count(state: &SharedState, sql: &str) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row(sql, [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn quantities(state: &SharedState) -> BTreeMap<String, Option<i64>> {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT measurement.role,measurement.quantity_units
                         FROM measurement JOIN usage_event USING(event_key)
                         WHERE usage_event.producer='goose'",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .map_err(|error| error.to_string())?
                    .collect::<Result<BTreeMap<_, _>, _>>()
                    .map_err(|error| error.to_string());
                rows
            })
            .unwrap()
    }

    #[test]
    fn history_scaling_goose_reads_changed_sessions_and_inclusive_ties() {
        let temp = TempDir::new().unwrap();
        let path = store(temp.path());
        let conn = Connection::open(&path).unwrap();
        for index in 0..128 {
            conn.execute("INSERT INTO sessions(id,working_dir,created_at,updated_at,provider_name,model_config_json,accumulated_input_tokens,accumulated_output_tokens) VALUES (?1,'/work','2026-07-10 00:00:00','2026-07-10 00:00:00','provider','{\"model_name\":\"model\"}',1,2)", [format!("old-{index}")]).unwrap();
        }
        let state = test_state();
        let source = GooseSource::at(&path);
        assert_eq!(drain(&source, &state, QUIET).rows_recorded, 129);
        let idle = drain(&source, &state, QUIET + 1);
        println!(
            "Goose sessions=129 idle_payload_rows={}",
            idle.counts.rows_read
        );
        assert_eq!(idle.counts.rows_read, 1);
        assert_eq!(idle.sessions_emitted, 0);
        // A new reader must resume at the same inclusive boundary. Counting
        // only recorded calls would hide a repeat read of all 129 sessions.
        let restarted = drain(&GooseSource::at(&path), &state, QUIET + 1);
        assert_eq!(restarted.counts.rows_read, 1);
        assert_eq!(restarted.rows_recorded, 0);
        for index in 0..3 {
            conn.execute("INSERT INTO sessions(id,working_dir,created_at,updated_at,provider_name,model_config_json,accumulated_input_tokens,accumulated_output_tokens) VALUES (?1,'/work','2026-07-11 00:00:00','2026-07-11 14:54:30','provider','{\"model_name\":\"model\"}',1,2)", [format!("tie-{index}")]).unwrap();
        }
        let tied = drain(&source, &state, QUIET + 2);
        assert_eq!(tied.rows_recorded, 3);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='goose'"
            ),
            132
        );
        conn.execute("UPDATE sessions SET accumulated_output_tokens=3,updated_at='2026-07-11 14:54:31' WHERE id='old-0'", []).unwrap();
        let changed = drain(&source, &state, QUIET + 3);
        assert_eq!(changed.quarantined_redeliveries, 0);
        let quiet = drain(&source, &state, QUIET + 1_000);
        assert_eq!(quiet.quarantined_redeliveries, 1);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='goose'"
            ),
            132
        );
    }

    #[test]
    fn history_scaling_goose_failed_commit_keeps_cursor_and_tail_finds_backdated_inserts() {
        let temp = TempDir::new().unwrap();
        let path = store(temp.path());
        let state = test_state();
        let source = GooseSource::at(&path);
        state.with_conn(|conn| conn.execute_batch("CREATE TRIGGER fail_goose BEFORE INSERT ON usage_event BEGIN SELECT RAISE(ABORT,'test failure'); END;").map_err(|error| error.to_string())).unwrap();
        assert!(source.drain(&state, QUIET, &NEVER_STOP).is_err());
        {
            let cache = source.cache.lock().unwrap();
            assert!(cache.position.through_bits.is_none());
            assert!(cache.sent.is_empty());
        }
        assert_eq!(count(&state, "SELECT COUNT(*) FROM goose_position"), 0);
        state
            .with_conn(|conn| {
                conn.execute_batch("DROP TRIGGER fail_goose")
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(drain(&source, &state, QUIET + 1).rows_recorded, 1);
        Connection::open(&path).unwrap().execute_batch("INSERT INTO sessions (id,working_dir,created_at,updated_at,provider_name,model_config_json,accumulated_input_tokens,accumulated_output_tokens) SELECT 'backdated',working_dir,created_at,'2026-07-10 00:00:00',provider_name,model_config_json,accumulated_input_tokens,accumulated_output_tokens FROM sessions").unwrap();
        let restarted = GooseSource::at(&path);
        assert_eq!(drain(&restarted, &state, QUIET + 2).rows_recorded, 1);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='goose'"
            ),
            2
        );
        assert_eq!(quantities(&state)["output"], Some(3718));
    }

    /// A session still inside its quiet window is not recorded; once quiet
    /// it becomes one event carrying its accumulated usage, dated at its
    /// start, with the session's model, provider and working directory.
    #[test]
    fn a_session_is_one_event_once_its_quiet_window_has_passed() {
        use astrocyte_readers::sessions::roles::DerivedRole;

        let temp = TempDir::new().unwrap();
        let path = store(temp.path());
        let total = map_session(read_goose_sessions(&path).unwrap().sessions.remove(0)).unwrap();
        let call = map_request(GooseRequest {
            id: 8,
            session_id: "20260711_1".into(),
            created_at_s: 1_783_779_460,
            created_at_ms: 1_783_779_460_000,
            project_root: Some("/Users/u".into()),
            provider: Some("chatgpt_codex".into()),
            model: Some("gpt-5.5".into()),
            usage: GooseUsage {
                input: DerivedRole::Measured(11),
                cache_read: Some(5),
                cache_write: Some(0),
                output: Some(7),
            },
        })
        .unwrap();
        for request in [&total, &call] {
            assert_eq!(request.producer, "goose");
            assert_eq!(request.producer_lineage.as_deref(), Some("20260711_1"));
            assert_eq!(request.session.as_deref(), Some("20260711_1"));
            assert_eq!(request.project_root.as_deref(), Some("/Users/u"));
            assert_eq!(request.provider.as_deref(), Some("chatgpt_codex"));
            assert_eq!(request.model.as_deref(), Some("gpt-5.5"));
            assert_eq!(request.charge_basis, ChargeBasis::Unknown);
            assert_eq!(request.plan_credit, None);
            assert_eq!(request.step_detail, Default::default());
        }
        assert_eq!(total.producer_ref, "20260711_1");
        assert_eq!(total.occurred_at_ms, Some(1_783_779_450_000));
        assert_eq!(call.producer_ref, "20260711_1:1783779460:8");
        assert_eq!(call.occurred_at_ms, Some(1_783_779_460_000));
        let measured = |role: &str, source: &str, quantity| MeasurementInput {
            role: role.into(),
            unit: "token".into(),
            kind: "billed".into(),
            source: source.into(),
            quantity_units: Some(quantity),
            quantity_exponent: Some(0),
        };
        assert_eq!(
            total.measurements,
            [
                measured("input", "sessions.accumulated_input_tokens", 119_008),
                measured("cache_read", "sessions.accumulated_cache_read_tokens", 0),
                measured("output", "sessions.accumulated_output_tokens", 3_718),
            ]
        );
        assert_eq!(
            call.measurements,
            [
                measured("input", "usage_ledger.input_tokens", 11),
                measured("cache_read", "usage_ledger.cache_read_tokens", 5),
                measured("cache_write", "usage_ledger.cache_write_tokens", 0),
                measured("output", "usage_ledger.output_tokens", 7),
            ]
        );
        let state = test_state();
        let source = GooseSource::at(&path);
        let live = drain(&source, &state, QUIET - 1);
        assert_eq!((live.sessions_live, live.rows_recorded), (1, 0));
        let quiet = drain(&source, &state, QUIET);
        assert_eq!((quiet.sessions_emitted, quiet.rows_recorded), (1, 1));
        assert_eq!(
            quantities(&state),
            BTreeMap::from([
                ("cache_read".to_string(), Some(0)),
                ("input".to_string(), Some(119008)),
                ("output".to_string(), Some(3718)),
            ])
        );
        let row: (String, String, String, String, String, i64, String) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT producer_lineage,producer_ref,provider,model,project_root,
                            occurred_at_ms,charge_basis FROM usage_event WHERE producer='goose'",
                    [],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                        ))
                    },
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            row,
            (
                "20260711_1".to_string(),
                "20260711_1".to_string(),
                "chatgpt_codex".to_string(),
                "gpt-5.5".to_string(),
                "/Users/u".to_string(),
                1_783_779_450_000,
                "unknown".to_string()
            )
        );
    }

    /// Every drain reads the store and marks the source current, even when
    /// nothing changed; a re-read writes no rows and no redelivery rows.
    /// Skipping an unchanged store once left `last_success_ms` behind and
    /// turned module health degraded.
    #[test]
    fn every_drain_marks_the_source_current_and_re_reads_write_no_rows() {
        let temp = TempDir::new().unwrap();
        let path = store(temp.path());
        let state = test_state();
        let source = GooseSource::at(&path);
        drain(&source, &state, QUIET);
        let unchanged = drain(&source, &state, QUIET + 1);
        assert!(unchanged.store_read);
        assert_eq!(
            (unchanged.rows_recorded, unchanged.sessions_emitted),
            (0, 0)
        );
        assert_eq!(
            count(
                &state,
                "SELECT last_success_ms FROM source_runtime WHERE source_key='goose'"
            ),
            QUIET + 1
        );
        let fresh = drain(&GooseSource::at(&path), &state, QUIET + 2);
        assert_eq!((fresh.rows_recorded, fresh.exact_redeliveries), (0, 1));
        assert_eq!(count(&state, "SELECT COUNT(*) FROM redelivery_log"), 0);
    }

    #[test]
    fn failed_read_keeps_committed_sent_claims_without_repeating_rejections() {
        let temp = TempDir::new().unwrap();
        let path = store(temp.path());
        let state = test_state();
        let source = GooseSource::at(&path);
        assert_eq!(drain(&source, &state, QUIET).rows_recorded, 1);
        grow(&path, "2026-07-11 14:54:30");
        assert_eq!(
            drain(&source, &state, QUIET + 1).quarantined_redeliveries,
            1
        );
        let stored = quantities(&state);
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch("ALTER TABLE sessions RENAME TO unavailable_sessions")
            .unwrap();
        assert!(source.drain(&state, QUIET + 2, &NEVER_STOP).is_err());
        connection
            .execute_batch("ALTER TABLE unavailable_sessions RENAME TO sessions")
            .unwrap();
        drop(connection);
        let recovered = drain(&source, &state, QUIET + 3);
        assert_eq!(
            recovered.sessions_emitted, 0,
            "failed read must not forget a committed claim"
        );
        assert_eq!(count(&state, "SELECT COUNT(*) FROM rejected_delivery"), 1);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='goose'"
            ),
            1
        );
        assert_eq!(quantities(&state), stored);
    }

    /// A session recorded after its quiet window that Goose later resumes
    /// changes what Goose claims about it. The re-emission is quarantined:
    /// one stored event, one quarantine, never a second stored or re-summed
    /// event, and the source's health shows it.
    #[test]
    fn a_session_that_grows_after_being_recorded_is_quarantined_not_re_summed() {
        let temp = TempDir::new().unwrap();
        let path = store(temp.path());
        let state = test_state();
        let source = GooseSource::at(&path);
        assert_eq!(drain(&source, &state, QUIET).rows_recorded, 1);

        grow(&path, "2026-07-20 10:00:00");
        let resumed_ms = 1_784_541_600_000;
        let still_live = drain(&source, &state, resumed_ms + 1);
        assert_eq!((still_live.sessions_live, still_live.rows_recorded), (1, 0));
        assert_eq!(still_live.quarantined_redeliveries, 0);

        let grown = source
            .drain_for_health(&state, resumed_ms + GOOSE_QUIET_WINDOW_MS, &NEVER_STOP)
            .unwrap();
        assert!(
            grown
                .as_deref()
                .is_some_and(|reason| reason.contains("1 Goose deliveries were quarantined")),
            "{grown:?}"
        );
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='goose'"
            ),
            1
        );
        assert_eq!(count(&state, "SELECT COUNT(*) FROM rejected_delivery"), 1);
        // Re-reading the grown store later does not re-send it.
        let later = drain(&source, &state, resumed_ms + GOOSE_QUIET_WINDOW_MS + 1);
        assert!(later.store_read);
        assert_eq!(later.sessions_emitted, 0);
        assert_eq!(count(&state, "SELECT COUNT(*) FROM rejected_delivery"), 1);
        assert_eq!(
            quantities(&state)["input"],
            Some(119008),
            "the stored event keeps the first claim"
        );
    }

    /// A malformed counter is counted and surfaced, never stored as zero.
    #[test]
    fn a_malformed_counter_is_counted_and_surfaced() {
        let temp = TempDir::new().unwrap();
        let path = store(temp.path());
        Connection::open(&path)
            .unwrap()
            .execute_batch("UPDATE sessions SET accumulated_output_tokens=-3")
            .unwrap();
        let state = test_state();
        let reason = GooseSource::at(&path)
            .drain_for_health(&state, QUIET, &NEVER_STOP)
            .unwrap();
        assert!(
            reason
                .as_deref()
                .is_some_and(|reason| reason.contains("1 usage records were not ingested")),
            "{reason:?}"
        );
        assert_eq!(count(&state, "SELECT COUNT(*) FROM usage_event"), 0);
    }

    #[test]
    fn absent_store_is_no_lane_but_an_unreadable_store_is_cold() {
        let temp = TempDir::new().unwrap();
        let state = test_state();
        let absent = GooseSource::from_home(Some(temp.path().as_os_str().to_owned()), None);
        assert!(drain(&absent, &state, 0).root_absent);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM source_runtime WHERE source_key='goose'"
            ),
            0
        );
        let db = temp.path().join(".local/share/goose/sessions/sessions.db");
        std::fs::create_dir_all(&db).unwrap();
        let error = absent
            .drain(&state, 1, &NEVER_STOP)
            .unwrap_err()
            .to_string();
        assert!(error.contains("Goose database"), "{error}");
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM source_runtime
                 WHERE source_key='goose' AND last_success_ms IS NULL AND pending_unknown=1"
            ),
            1
        );
        let xdg = GooseSource::from_home(None, Some(temp.path().as_os_str().to_owned()));
        store(temp.path());
        assert_eq!(drain(&xdg, &state, QUIET).rows_recorded, 1);
        let relative = GooseSource::from_home(Some(OsString::from("relative")), None);
        assert!(relative.drain(&state, 3, &NEVER_STOP).is_err());
    }

    #[test]
    fn refresher_iteration_drains_goose_and_clears_its_health() {
        let temp = TempDir::new().unwrap();
        let path = store(temp.path());
        let state = test_state();
        // The refresher's clock is the real one, long after the fixture.
        run_iteration_with_harness(&state, &[], &GooseSource::at(&path), &NEVER_STOP);
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='goose'"
            ),
            1
        );
        assert!(state.producer_degraded_reason("goose").is_none());
    }

    /// Run with `--ignored`. Reads the live store read-only (checked: its
    /// bytes are unchanged afterwards) into a scratch ledger and reconciles
    /// a raw SQL sum, the reader's sessions and the ledger's rows.
    #[test]
    #[ignore = "reads the mutable ~/.local/share/goose/sessions/sessions.db store"]
    fn live_goose_store_reconciles_raw_reader_and_ledger() {
        let path = std::env::var_os("XDG_DATA_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(std::env::var_os("HOME").unwrap()).join(".local/share")
            })
            .join("goose/sessions/sessions.db");
        let before = std::fs::read(&path).unwrap();
        let raw: [i64; 6] = Connection::open_with_flags(
            format!("file:{}?mode=ro", path.display()),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
        )
        .unwrap()
        .query_row(
            "SELECT COUNT(*), TOTAL(accumulated_input_tokens), TOTAL(accumulated_output_tokens),
                    TOTAL(accumulated_cache_read_tokens), TOTAL(accumulated_cache_write_tokens),
                    SUM(accumulated_total_tokens = accumulated_input_tokens + accumulated_output_tokens)
             FROM sessions WHERE accumulated_input_tokens IS NOT NULL",
            [],
            |row| {
                Ok([
                    row.get(0)?,
                    row.get::<_, f64>(1)? as i64,
                    row.get::<_, f64>(2)? as i64,
                    row.get::<_, f64>(3)? as i64,
                    row.get::<_, f64>(4)? as i64,
                    row.get(5)?,
                ])
            },
        )
        .unwrap();

        let read = read_goose_sessions(&path).unwrap();
        let reader = read.sessions.iter().fold([0_i64; 5], |mut sum, session| {
            sum[0] += 1;
            // Underivable input carries no quantity; the raw value is
            // recovered only for the reconciliation below.
            sum[2] += session.usage.output.unwrap_or(0) as i64;
            sum[3] += session.usage.cache_read.unwrap_or(0) as i64;
            sum[4] += session.usage.cache_write.unwrap_or(0) as i64;
            sum
        });

        let state = test_state();
        let outcome = drain(&GooseSource::at(&path), &state, 4_000_000_000_000);
        let stored = quantities(&state);
        eprintln!("raw [sessions,input,output,cache_read,cache_write,total_identity]: {raw:?}");
        eprintln!(
            "reader counts {:?} sessions {:?}",
            read.counts, read.sessions
        );
        eprintln!("ledger: {stored:?} outcome {outcome:?}");

        // Never a vacuous pass.
        assert!(raw[0] > 0 && raw[1] > 0 && raw[2] > 0);
        assert_eq!(raw[5], raw[0], "accumulated total = input + output");
        assert_eq!(read.counts.unreadable_rows, 0);
        assert_eq!(
            [reader[0], reader[2], reader[3], reader[4]],
            [raw[0], raw[2], raw[3], raw[4]]
        );
        assert_eq!(
            count(
                &state,
                "SELECT COUNT(*) FROM usage_event WHERE producer='goose'"
            ),
            raw[0]
        );
        assert_eq!(stored.get("output").copied().flatten(), Some(raw[2]));
        // Input is stored as a quantity only when no cache counter is
        // reported beside it; otherwise it is present without a quantity.
        let input_measured: i64 = read
            .sessions
            .iter()
            .filter_map(|session| session.usage.input.quantity())
            .map(|quantity| quantity as i64)
            .sum();
        assert_eq!(
            stored.get("input").copied().flatten().unwrap_or(0),
            input_measured
        );
        assert!(stored.contains_key("input"));
        assert_eq!(outcome.quarantined_redeliveries, 0);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            before,
            "the store was not written"
        );
    }
}
