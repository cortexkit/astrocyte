//! BROCA's usage facts, read from BROCA's own store.
//!
//! BROCA writes every spend segment it bills into `export_facts` in
//! `<data home>/cortexkit/broca/run-index.db`: one immutable JSON row per
//! fact, numbered by `export_seq`. The single `export_meta` row names the
//! database (`source_instance_id`, minted when it is created), its
//! `source_epoch`, and `high_water`, which BROCA sets to `MAX(export_seq)` in
//! the same transaction as each insert. This reader tails that table from the
//! durable cursor and decodes each row with the decoder the `usage.export`
//! pull used, so an event keeps the identity and payload the pull gave it.
//! `system_one` batch facts and `model_attempt` request facts have their own
//! decoders. Unrecognized kinds are set aside (see [`decode_store_row`]).
//!
//! When `BROCA_STATE_ROOT` is unset, BROCA writes to the same path, resolving
//! the data home in the same order as this reader
//! (`$XDG_DATA_HOME/cortexkit/broca`, then `~/.local/share/cortexkit/broca`).
//! A `BROCA_STATE_ROOT` naming any other directory puts the store where this
//! reader never looks, and a missing store reads exactly like a machine
//! without BROCA: no runtime row, no warning.
//!
//! The store is opened read-only (`mode=ro`) and nothing here writes to it.
//! Every read is one snapshot, so `export_meta` and the rows read with it
//! agree.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use astrocyte_core::broca::{Attempt, CallKind, MarkedSegment, ScopeStamp};
use astrocyte_core::ingest::EventRecordRequest;
use astrocyte_readers::{
    file_identity::{file_identity, metadata_identity, same_identity},
    read_io,
};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, ErrorCode, OptionalExtension};
use serde_json::Value;

use super::{interrupt_on_stop, ExportPage, PullError, SourceClient, SourceCursor};
use crate::wire_map::{
    map_attempt, map_fact, map_marked_segment, map_system_one_fact, WireModelAttempt,
    WireSpendSegmentFact, WireSystemOneFact, MODEL_ATTEMPT_KIND, SYSTEM_ONE_KIND,
};

#[path = "broca_reread.rs"]
mod reread;
#[path = "broca_scope_backfill.rs"]
mod scope_backfill;

pub(crate) const BROCA_SOURCE_KEY: &str = "broca";

/// Rows read and committed per tick, the same bound as the OpenCode reader's
/// page. A backlog larger than this drains over later ticks.
pub(crate) const PAGE_LIMIT: u32 = super::harness_drain::PAGE_LIMIT;

#[derive(Debug, Clone)]
enum BrocaRoot {
    Path(PathBuf),
    Unresolved(String),
}

/// BROCA's `run-index.db`, read once per refresher tick.
///
/// The cursor is stored in `source_runtime` exactly as the `usage.export`
/// pull stored it: `lineage` is `<source_instance_id>:<source_epoch>` and
/// `consumed_ordinal` is the last `export_seq` read (or `high_water` once a
/// read finds nothing newer). A cursor the pull left behind is therefore
/// continued where it stopped rather than read again.
///
/// A stored lineage that differs from the store's own names another
/// database (BROCA rebuilt `run-index.db`, which mints a new instance id) or
/// a new epoch, and the read restarts at `export_seq` 0. It also does when the
/// stored database is behind the cursor (see [`is_behind`]). The facts read again
/// carry the same content-derived event ids, so they are recorded as exact
/// redeliveries.
pub(crate) struct BrocaSource {
    root: BrocaRoot,
    cache: Mutex<BrocaCache>,
    /// Set-aside facts this start still has to try again; `None` until the
    /// first full read.
    reread: Mutex<Option<reread::Queue>>,
    /// Set on shutdown. A read in progress is interrupted inside SQLite.
    stop: Arc<AtomicBool>,
}

#[derive(Default)]
struct BrocaCache {
    /// The last page ended below BROCA's newest fact.
    behind: bool,
    connection: Option<Connection>,
    signature: Option<Signature>,
}

/// The store file's identity and length.
type Signature = (Option<(u64, u64)>, u64);

/// Whether a connection to the file with the signature `kept` no longer reads the
/// one that is there `now`.
fn is_replaced(kept: Signature, now: Signature) -> bool {
    !same_identity(now.0, kept.0) || now.1 < kept.1
}

impl BrocaSource {
    #[cfg_attr(
        any(test, feature = "test-support"),
        expect(
            dead_code,
            reason = "tests inject the data home directly; only the environment ladder remains unexercised"
        )
    )]
    pub(crate) fn from_environment(stop: Arc<AtomicBool>) -> Self {
        Self::from_data_home(
            PathBuf::from(cortexkit_store_types::resolve_data_home()),
            stop,
        )
    }

    /// The store under `data_home`, refusing a relative home: the shared
    /// ladder ends in a relative `.local/share` when no home variable is set,
    /// and a path resolved against the working directory would read as absent
    /// while BROCA's real store went unread.
    pub(crate) fn from_data_home(data_home: PathBuf, stop: Arc<AtomicBool>) -> Self {
        let root = if data_home.is_absolute() {
            BrocaRoot::Path(data_home.join("cortexkit/broca/run-index.db"))
        } else {
            BrocaRoot::Unresolved(format!(
                "the data home resolved to the relative {data_home:?}; refusing to resolve BROCA's run-index.db"
            ))
        };
        Self {
            root,
            stop,
            cache: Mutex::new(BrocaCache::default()),
            reread: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub(crate) fn at(path: impl Into<PathBuf>, stop: Arc<AtomicBool>) -> Self {
        Self {
            root: BrocaRoot::Path(path.into()),
            stop,
            cache: Mutex::new(BrocaCache::default()),
            reread: Mutex::new(None),
        }
    }
    fn pull_in_lane(
        &self,
        since: Option<SourceCursor>,
        limit: u32,
        full: bool,
    ) -> Result<ExportPage, PullError> {
        let path = match &self.root {
            BrocaRoot::Path(path) => path,
            BrocaRoot::Unresolved(reason) => return Err(PullError::Unavailable(reason.clone())),
        };
        let mut cache = self.cache.lock().unwrap_or_else(|error| error.into_inner());
        if full {
            let file = match read_io::open(path) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    cache.connection = None;
                    cache.behind = false;
                    return Err(PullError::SourceAbsent);
                }
                Err(error) => {
                    cache.connection = None;
                    return Err(PullError::Unavailable(format!(
                        "inspect BROCA store {}: {error}",
                        path.display()
                    )));
                }
            };
            let metadata = astrocyte_readers::read_io::file_metadata(&file).map_err(|error| {
                cache.connection = None;
                PullError::Unavailable(error.to_string())
            })?;
            let signature = (file_identity(&file, &metadata), metadata.len());
            if cache
                .signature
                .is_some_and(|kept| is_replaced(kept, signature))
            {
                cache.connection = None;
            }
            cache.signature = Some(signature);
        } else if cache.connection.is_some() {
            // Only a full read opens the file to inspect it. If the path can't be
            // inspected here, opening the store again states why.
            let now = read_io::metadata(path)
                .ok()
                .map(|metadata| (metadata_identity(&metadata), metadata.len()));
            let same = cache
                .signature
                .zip(now)
                .is_some_and(|(kept, now)| !is_replaced(kept, now));
            if !same {
                cache.connection = None;
                cache.signature = now;
            }
        }
        if self.stop.load(Ordering::Relaxed) {
            cache.connection = None;
            return Err(PullError::Stopped);
        }
        let result = (|| {
            if cache.connection.is_none() {
                let connection = read_io::connect(&readonly_uri(path)?)
                    .map_err(|error| sqlite_error(&self.stop, "open BROCA store", error))?;
                read_io::execute(&connection, "PRAGMA query_only=ON")
                    .map_err(|error| sqlite_error(&self.stop, "configure BROCA reader", error))?;
                cache.connection = Some(connection);
            }
            let snapshot = read_snapshot(
                cache.connection.as_ref().expect("opened BROCA reader"),
                path,
                since.as_ref(),
                limit,
                &self.stop,
            )?;
            if !read_io::retain_harness_connections() {
                cache.connection = None;
            }
            page_from_snapshot(snapshot, path)
        })();
        if result.is_err() || !read_io::retain_harness_connections() {
            cache.connection = None;
        }
        // Every fact beyond the page counts as one that was not read yet. After
        // a restart from the first fact most of them were, but any new one is
        // among them.
        cache.behind = result
            .as_ref()
            .is_ok_and(|page: &ExportPage| page.cursor.ordinal != page.high_water);
        result
    }
}

impl SourceClient for BrocaSource {
    fn pull(&self, since: Option<SourceCursor>, limit: u32) -> Result<ExportPage, PullError> {
        self.pull_in_lane(since, limit, true)
    }

    fn pull_fast(&self, since: Option<SourceCursor>, limit: u32) -> Result<ExportPage, PullError> {
        self.pull_in_lane(since, limit, false)
    }

    fn has_unread_history(&self) -> bool {
        self.cache
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .behind
    }

    fn backfill_scope_stamps(&self, state: &super::SharedState) -> Result<(), PullError> {
        self.backfill_scope_page(state, PAGE_LIMIT).map(|_| ())
    }

    fn reread_set_aside(&self, state: &super::SharedState, now_ms: i64) -> Result<(), PullError> {
        self.reread_page(state, now_ms).map(|_| ())
    }

    fn resolved_path(&self) -> Option<PathBuf> {
        match &self.root {
            BrocaRoot::Path(path) => Some(path.clone()),
            BrocaRoot::Unresolved(_) => None,
        }
    }
}

/// One row of `export_facts`.
struct StoreRow {
    export_seq: i64,
    fact_id: Result<String, String>,
    segment_json: Result<String, String>,
}

/// What one read snapshot saw.
struct Snapshot {
    lineage: String,
    high_water: i64,
    rows: Vec<StoreRow>,
}

fn encode_lineage(source_instance_id: &str, source_epoch: i64) -> String {
    format!("{source_instance_id}:{source_epoch}")
}

/// Split a stored lineage at its LAST colon, as the pull did, so an instance
/// id that itself contains a colon still round-trips.
fn decode_lineage(lineage: &str) -> Option<(&str, i64)> {
    let (source_instance_id, epoch) = lineage.rsplit_once(':')?;
    Some((source_instance_id, epoch.parse().ok()?))
}

/// Whether the stored database now ends before the cursor: the same instance
/// with a lower epoch, or the same epoch with an older newest fact. That is an
/// older copy put back. It numbers its next facts below the cursor, so they would
/// never be read, and is therefore read again from its first fact.
///
/// Such a copy can only be told apart until it has grown past the cursor. Every
/// read looks for it, also the quick one every few seconds. If the copy grows past
/// the cursor between two reads, for example while Spending Tracker is stopped, the
/// facts that it numbered up to the cursor since are never read.
pub(crate) fn is_behind(newest: &SourceCursor, cursor: &SourceCursor) -> bool {
    let (Some((instance, epoch)), Some((read_instance, read_epoch))) = (
        decode_lineage(&newest.lineage),
        decode_lineage(&cursor.lineage),
    ) else {
        return false;
    };
    instance == read_instance && (epoch, newest.ordinal) < (read_epoch, cursor.ordinal)
}

/// Percent-encode `path` into a read-only SQLite URI.
fn readonly_uri(path: &Path) -> Result<String, PullError> {
    let raw = path.to_str().ok_or_else(|| {
        PullError::Unavailable(format!("BROCA store path is not UTF-8: {}", path.display()))
    })?;
    Ok(astrocyte_readers::sqlite_uri::sqlite_readonly_uri(raw))
}

/// An interrupt is a stop only when our own stop flag asked for it; any other
/// SQLite failure means the store could not be read.
fn sqlite_error(stop: &AtomicBool, context: &str, error: rusqlite::Error) -> PullError {
    if error.sqlite_error_code() == Some(ErrorCode::OperationInterrupted)
        && stop.load(Ordering::Relaxed)
    {
        PullError::Stopped
    } else {
        PullError::Unavailable(format!("{context}: {error}"))
    }
}

fn row_text(value: ValueRef<'_>, column: &str) -> Result<String, String> {
    match value {
        ValueRef::Text(bytes) => std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|error| format!("{column} is not UTF-8: {error}")),
        value => Err(format!(
            "{column} is not Text (got {:?})",
            value.data_type()
        )),
    }
}

fn read_snapshot(
    connection: &Connection,
    path: &Path,
    since: Option<&SourceCursor>,
    limit: u32,
    stop: &AtomicBool,
) -> Result<Snapshot, PullError> {
    let context = format!("read BROCA store {}", path.display());
    read_io::execute(connection, "BEGIN DEFERRED")
        .map_err(|error| sqlite_error(stop, &context, error))?;
    let read = interrupt_on_stop(connection, stop, || {
        let mut meta = read_io::prepare_cached(
            connection,
            "SELECT source_instance_id,source_epoch,high_water FROM export_meta WHERE id=1",
        )?;
        let (source_instance_id, source_epoch, high_water) = meta.query_row([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?;
        let lineage = encode_lineage(&source_instance_id, source_epoch);
        // Any other cursor belongs to another database, an earlier epoch or a
        // newer copy, whose positions name other facts.
        let start = since
            .filter(|cursor| cursor.lineage == lineage && cursor.ordinal <= high_water)
            .map_or(0, |cursor| cursor.ordinal);
        let mut statement = read_io::prepare_cached(
            connection,
            "SELECT export_seq,fact_id,segment_json FROM export_facts
             WHERE export_seq > ?1 ORDER BY export_seq LIMIT ?2",
        )?;
        let rows = statement
            .query_map(rusqlite::params![start, i64::from(limit)], |row| {
                Ok(StoreRow {
                    export_seq: row.get(0)?,
                    fact_id: row_text(row.get_ref(1)?, "fact_id"),
                    segment_json: row_text(row.get_ref(2)?, "segment_json"),
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        #[cfg(all(test, target_os = "linux"))]
        super::fast_lane_measure::note_vm_steps(
            u64::try_from(
                meta.reset_status(rusqlite::StatementStatus::VmStep)
                    + statement.reset_status(rusqlite::StatementStatus::VmStep),
            )
            .unwrap(),
        );
        Ok((source_instance_id, source_epoch, high_water, rows))
    });
    let finish = read_io::execute(connection, if read.is_ok() { "COMMIT" } else { "ROLLBACK" });
    let (source_instance_id, source_epoch, high_water, rows) =
        read.map_err(|error| sqlite_error(stop, &context, error))?;
    finish.map_err(|error| sqlite_error(stop, &context, error))?;
    if source_instance_id.is_empty() || source_epoch < 0 || high_water < 0 {
        return Err(PullError::InvalidResponse(format!(
            "BROCA export_meta holds an unusable identity ({source_instance_id:?}, epoch \
             {source_epoch}, high water {high_water})"
        )));
    }
    Ok(Snapshot {
        lineage: encode_lineage(&source_instance_id, source_epoch),
        high_water,
        rows,
    })
}

#[derive(Debug, Clone)]
#[allow(
    clippy::large_enum_variant,
    reason = "avoid allocations for the common legacy event"
)]
pub(crate) enum BrocaFact {
    Event(EventRecordRequest, CallKind, ScopeStamp, bool),
    MarkedSegment(MarkedSegment, ScopeStamp),
    Attempt(Attempt, ScopeStamp),
}

impl BrocaFact {
    pub(super) fn scope(&self) -> (&str, CallKind, &ScopeStamp) {
        match self {
            Self::Event(event, kind, stamp, _) => (&event.producer_ref, *kind, stamp),
            Self::MarkedSegment(segment, stamp) => (&segment.fact_id, CallKind::Segment, stamp),
            Self::Attempt(attempt, stamp) => (&attempt.fact_id, CallKind::ModelAttempt, stamp),
        }
    }
}

/// One call as the fact at `export_seq`, naming no agent, run or flow, for the
/// pages test producers serve.
#[cfg(test)]
pub(crate) fn sequenced_call(export_seq: i64, event: EventRecordRequest) -> (i64, BrocaFact) {
    let fact = BrocaFact::Event(event, CallKind::Segment, ScopeStamp::default(), false);
    (export_seq, fact)
}

/// Decode one row by the `kind` its fact carries.
///
/// A segment with no `kind` is a session fact and is decoded exactly as the
/// `usage.export` pull served it. `system_one` and `model_attempt` identify
/// batch and request facts. Any unrecognized `kind` is refused with the
/// kind named, so the row is set aside as evidence: decoding it as a session
/// fact could record a charge under a shape BROCA did not mean.
fn decode_store_row(
    export_seq: i64,
    fact_id: &str,
    segment_json: &str,
) -> Result<BrocaFact, String> {
    let export_seq = u64::try_from(export_seq)
        .map_err(|_| format!("export_seq {export_seq} of fact {fact_id} is negative"))?;
    let segment: Value = serde_json::from_str(segment_json)
        .map_err(|error| format!("segment_json of fact {fact_id} is not JSON: {error}"))?;
    if !segment.is_object() {
        return Err(format!("segment_json of fact {fact_id} is not an object"));
    }
    match segment.get("kind") {
        None => decode_session_segment(export_seq, fact_id, segment),
        Some(Value::String(kind)) if kind == SYSTEM_ONE_KIND => {
            decode_system_one_segment(export_seq, fact_id, segment)
        }
        Some(Value::String(kind)) if kind == MODEL_ATTEMPT_KIND => {
            let mut wire: WireModelAttempt = serde_json::from_str(segment_json)
                .map_err(|error| format!("decode attempt of fact {fact_id}: {error}"))?;
            refuse_fact_id_mismatch(export_seq, fact_id, &wire.fact_id)?;
            let stamp = wire.take_scope_stamp();
            map_attempt(wire).map(|attempt| BrocaFact::Attempt(attempt, stamp))
        }
        Some(kind) => {
            let kind = match kind {
                Value::String(value) => super::harness_drain::bounded_producer_string(value),
                other => super::harness_drain::json_type(other).into(),
            };
            Err(format!("segment of fact {fact_id} has unknown kind {kind}"))
        }
    }
}

/// Decode a session fact the way `usage.export` served it. `segment_json`
/// carries no `export_seq`; the pull's wire type has it at the top level, so
/// the row's column is put there before decoding. The rest of the row is
/// decoded as stored: `usage.export` re-encoded the same fields without
/// adding any.
fn decode_session_segment(
    export_seq: u64,
    fact_id: &str,
    mut segment: Value,
) -> Result<BrocaFact, String> {
    segment
        .as_object_mut()
        .ok_or_else(|| format!("segment_json of fact {fact_id} is not an object"))?
        .insert("export_seq".to_string(), Value::from(export_seq));
    let mut wire: WireSpendSegmentFact = serde_json::from_value(segment)
        .map_err(|error| format!("decode segment of fact {fact_id}: {error}"))?;
    refuse_fact_id_mismatch(export_seq, fact_id, &wire.fact_id)?;
    let stamp = wire.take_scope_stamp();
    if wire.usage_in_attempts {
        return map_marked_segment(wire).map(|segment| BrocaFact::MarkedSegment(segment, stamp));
    }
    let warm = wire.warm;
    map_fact(wire).map(|event| BrocaFact::Event(event, CallKind::Segment, stamp, warm))
}

fn decode_system_one_segment(
    export_seq: u64,
    fact_id: &str,
    segment: Value,
) -> Result<BrocaFact, String> {
    let mut wire: WireSystemOneFact = serde_json::from_value(segment)
        .map_err(|error| format!("decode {SYSTEM_ONE_KIND} segment of fact {fact_id}: {error}"))?;
    refuse_fact_id_mismatch(export_seq, fact_id, &wire.fact_id)?;
    let stamp = ScopeStamp {
        agent_id: wire.agent_id.take(),
        agent_run_id: wire.run_id.clone(),
        flow_id: wire.flow_id.clone(),
    };
    map_system_one_fact(wire)
        .map(|event| BrocaFact::Event(event, CallKind::SystemOne, stamp, false))
}

/// The column and the segment name the fact the same way whenever BROCA
/// wrote the row; a disagreement means the row is damaged, and ingesting it
/// under either id could record a charge under the wrong identity.
fn refuse_fact_id_mismatch(
    export_seq: u64,
    column_fact_id: &str,
    segment_fact_id: &str,
) -> Result<(), String> {
    if segment_fact_id != column_fact_id {
        return Err(format!(
            "export_facts row {export_seq} names fact {column_fact_id} but its segment names \
             {segment_fact_id}"
        ));
    }
    Ok(())
}

/// How a set-aside fact is named. [`reread`] finds the fact again by it.
pub(crate) fn locator(path: &Path, lineage: &str, export_seq: i64) -> String {
    format!("{path:?}:{lineage}:export_seq:{export_seq}")
}

/// Comes between a fact's position and its ID in the longer form of a locator.
const FACT_ID_MARK: &str = ":fact:";

/// A reason that names its fact, so that two facts at one position never share one.
fn naming(fact_id: &str, reason: String) -> String {
    if reason.contains(fact_id) {
        reason
    } else {
        format!("fact {fact_id}: {reason}")
    }
}

/// Shorten the locators of unreadable facts to their positions, unless a position
/// already names another fact. That happens after an older copy of the store was
/// put back. The other fact's row would swallow this one: health would not count
/// it, and [`reread`] could pass over it because of the other's reason.
pub(crate) fn name_unreadable_facts_in_tx(
    tx: &rusqlite::Transaction<'_>,
    records: &mut [crate::refresher::SetAsideRecord],
) -> rusqlite::Result<()> {
    let mut earlier = tx
        .prepare_cached("SELECT reason FROM set_aside_record WHERE source_key=?1 AND locator=?2")?;
    for record in records {
        let Some((position, fact_id)) = record
            .locator
            .rfind(":export_seq:")
            .and_then(|at| Some(at + record.locator[at..].find(FACT_ID_MARK)?))
            .map(|at| record.locator.split_at(at))
        else {
            continue;
        };
        let fact_id = &fact_id[FACT_ID_MARK.len()..];
        let reason: Option<String> = earlier
            .query_row([BROCA_SOURCE_KEY, position], |row| row.get(0))
            .optional()?;
        // An earlier version could store the same reason without the fact's ID.
        let names_another = reason.is_some_and(|reason| {
            !reason.contains(fact_id) && naming(fact_id, reason) != record.reason
        });
        if !names_another {
            record.locator = position.to_owned();
        }
    }
    Ok(())
}

impl StoreRow {
    fn decode(self) -> Result<BrocaFact, String> {
        let fact_id = self.fact_id?;
        decode_store_row(self.export_seq, &fact_id, &self.segment_json?)
    }
}

fn page_from_snapshot(snapshot: Snapshot, path: &Path) -> Result<ExportPage, PullError> {
    let mut broca_facts = Vec::new();
    let mut set_aside = Vec::new();
    let consumed = snapshot
        .rows
        .last()
        .map_or(snapshot.high_water, |row| row.export_seq);
    for row in snapshot.rows {
        let export_seq = row.export_seq;
        let fact_id = row.fact_id.clone().ok();
        match row.decode() {
            Ok(fact) => broca_facts.push((export_seq, fact)),
            Err(mut reason) => {
                let mut locator = locator(path, &snapshot.lineage, export_seq);
                if let Some(fact_id) = fact_id {
                    locator += FACT_ID_MARK;
                    locator += &fact_id;
                    reason = naming(&fact_id, reason);
                }
                set_aside.push(crate::refresher::SetAsideRecord {
                    locator,
                    reason,
                    spending_missing: true,
                });
            }
        }
    }
    // With rows, the cursor is the last one read. With none, the snapshot
    // holds nothing past the position read from, so the store is read up to
    // its high water; committing that high water is what the pull did for an
    // empty page.
    let high_water = snapshot.high_water.max(consumed);
    Ok(ExportPage {
        broca_facts,
        set_aside,
        cursor: SourceCursor {
            lineage: snapshot.lineage,
            ordinal: consumed,
        },
        high_water,
        // `export_seq` has gaps, so the number of facts left is not the
        // difference of the two positions; the lag is reported as unknown.
        pending_known: 0,
        pending_unknown: consumed != high_water,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::refresher::{drain_once, run_iteration, Producer};
    use crate::state::{test_state, SharedState};
    use crate::wire_map::wire_fixture;
    use tempfile::TempDir;

    /// `export_meta` and `export_facts` exactly as BROCA declares them.
    pub(crate) fn create_store(path: &Path, instance: &str, epoch: i64) {
        let connection = Connection::open(path).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE export_meta (
                     id                  INTEGER PRIMARY KEY CHECK (id = 1),
                     source_epoch       INTEGER NOT NULL DEFAULT 1,
                     source_instance_id TEXT NOT NULL,
                     high_water         INTEGER NOT NULL DEFAULT 0
                 );
                 CREATE TABLE export_facts (
                     export_seq  INTEGER PRIMARY KEY AUTOINCREMENT,
                     fact_id     TEXT NOT NULL UNIQUE,
                     run_id      TEXT NOT NULL,
                     segment_json TEXT NOT NULL
                 );",
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO export_meta (id,source_epoch,source_instance_id,high_water)
                 VALUES (1,?1,?2,0)",
                rusqlite::params![epoch, instance],
            )
            .unwrap();
    }

    #[test]
    fn budget_matching_model_runner_links_segments_and_attempt_shares_by_run_ref() {
        use astrocyte_core::budget_holds::{HoldOwner, Increment};

        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_fact(&path, 1, "segment");
        let attempt = include_str!("../test-vectors/broca-fact-owners-v1/agent-attempt.json");
        let attempt_id = serde_json::from_str::<Value>(attempt).unwrap()["fact_id"]
            .as_str()
            .unwrap()
            .to_owned();
        add_segment(&path, 2, &attempt_id, attempt);
        let state = test_state();
        state.with_budget_ledger(|ledger, _, _| {
            for run in ["run-1", "agent-run"] {
                ledger
                    .holds
                    .place(
                        format!("hold-{run}"),
                        HoldOwner {
                            agent_id: Some("fixture-owner".into()),
                            ..HoldOwner::default()
                        },
                        Increment {
                            request_id: run.into(),
                            estimated_nanos: 100,
                            credential_id: None,
                            granted_at_ms: 1,
                        },
                    )
                    .unwrap();
            }
        });
        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 2).unwrap();
        state
            .with_conn(|conn| {
                let mut query = conn
                    .prepare(
                        "SELECT e.run_ref,l.request_id,l.agent_id FROM usage_event e
                JOIN budget_event_link l ON e.event_key=l.event_id ORDER BY e.run_ref",
                    )
                    .unwrap();
                let links = query
                    .query_map([], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    })
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap();
                assert_eq!(
                    links,
                    [
                        (
                            "agent-run".into(),
                            "agent-run".into(),
                            "fixture-owner".into()
                        ),
                        ("run-1".into(), "run-1".into(), "fixture-owner".into()),
                    ]
                );
                Ok(())
            })
            .unwrap();
    }

    /// The wire fixture as BROCA stores it: no `export_seq`, its own fact id.
    fn stored_segment(fact_id: &str) -> String {
        let mut segment = wire_fixture();
        let object = segment.as_object_mut().unwrap();
        object.remove("export_seq");
        object.insert("fact_id".into(), Value::from(fact_id));
        segment.to_string()
    }

    /// Insert one fact at `export_seq` and move the high water with it in the
    /// same transaction, as BROCA does.
    fn add_fact(path: &Path, export_seq: i64, fact_id: &str) {
        add_segment(path, export_seq, fact_id, &stored_segment(fact_id));
    }

    /// Insert one row with the given segment JSON, as [`add_fact`] does.
    pub(crate) fn add_segment(path: &Path, export_seq: i64, fact_id: &str, segment_json: &str) {
        let mut connection = Connection::open(path).unwrap();
        let tx = connection.transaction().unwrap();
        tx.execute(
            "INSERT INTO export_facts (export_seq,fact_id,run_id,segment_json)
             VALUES (?1,?2,'run-1',?3)",
            rusqlite::params![export_seq, fact_id, segment_json],
        )
        .unwrap();
        tx.execute(
            "UPDATE export_meta SET high_water=(SELECT COALESCE(MAX(export_seq),0) FROM export_facts)",
            [],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    pub(crate) fn source(path: &Path) -> BrocaSource {
        BrocaSource::at(path, Arc::new(AtomicBool::new(false)))
    }

    mod broca_attempt_tests;
    mod broca_scope_tests;

    #[test]
    fn set_aside_broca_blob_keeps_good_rows_and_progress() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_fact(&path, 1, "good-before");
        add_fact(&path, 2, "bad");
        add_fact(&path, 3, "good-after");
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE export_facts SET segment_json=X'7B7D' WHERE export_seq=2",
                [],
            )
            .unwrap();
        let state = test_state();
        let broca = source(&path);
        drain_once(&state, &broca, BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(runtime(&state).unwrap().1, Some(3));
        let rows = set_aside_rows(&state);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].0.ends_with("export_seq:2"));
        assert!(rows[0].1.contains("segment_json") && rows[0].1.contains("Blob"));
    }

    #[test]
    fn set_aside_broca_malformed_fact_ids_keep_good_rows_and_progress() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        for (seq, id) in [(1, "before"), (2, "blob"), (3, "invalid"), (4, "after")] {
            add_fact(&path, seq, id);
        }
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "UPDATE export_facts SET fact_id=X'626C6F62' WHERE export_seq=2;
                 UPDATE export_facts SET fact_id=CAST(X'FF' AS TEXT) WHERE export_seq=3;",
            )
            .unwrap();
        let state = test_state();
        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(runtime(&state).unwrap().1, Some(4));
        let rows = set_aside_rows(&state);
        assert_eq!(rows.len(), 2);
        assert!(rows[0].0.ends_with("export_seq:2"));
        assert!(rows[0].1.contains("fact_id") && rows[0].1.contains("Blob"));
        assert!(rows[1].0.ends_with("export_seq:3"));
        assert!(rows[1].1.contains("fact_id") && rows[1].1.contains("UTF-8"));
    }

    #[test]
    fn set_aside_broca_bad_row_keeps_good_rows_and_progress() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_fact(&path, 1, "good-before");
        add_fact(&path, 2, "bad");
        add_fact(&path, 3, "good-after");
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE export_facts SET segment_json='{}' WHERE export_seq=2",
                [],
            )
            .unwrap();
        let state = test_state();
        let broca = source(&path);
        for now in [100, 200] {
            let result = drain_once(&state, &broca, BROCA_SOURCE_KEY, PAGE_LIMIT, now);
            assert!(
                result.is_ok(),
                "tick {now}: {result:?}; runtime={:?}",
                runtime(&state)
            );
            assert_eq!(count(&state, "usage_event"), 2);
            assert_eq!(runtime(&state).unwrap().1, Some(3));
            crate::refresher::harness_drain::assert_set_aside(&state, "broca", 1);
        }
    }

    /// A session-only store stores exactly the bytes it stored before batch
    /// facts existed: the hash was pinned before the `flow_ref` column was
    /// added, and flow_ref is NULL on every row.
    #[test]
    fn set_aside_good_broca_rows_are_byte_identical() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_fact(&path, 1, "good-before");
        add_fact(&path, 3, "good-after");
        let state = test_state();
        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        crate::refresher::harness_drain::assert_good_snapshot(
            &state,
            "broca",
            "18d861b79abc1b7260f15cbd18702ffd231b5d5011880153024d02fb626a721e",
        );
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(count(&state, "usage_event WHERE flow_ref IS NOT NULL"), 0);
    }

    /// `(lineage, consumed_ordinal, last_success_ms, pending_unknown)` of the
    /// BROCA runtime row, or `None` when there is no row.
    type Runtime = Option<(Option<String>, Option<i64>, Option<i64>, i64)>;

    fn runtime(state: &SharedState) -> Runtime {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT lineage,consumed_ordinal,last_success_ms,pending_unknown
                     FROM source_runtime WHERE source_key='broca'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()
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

    fn tick(state: &SharedState, source: BrocaSource) {
        run_iteration(
            state,
            &[Producer {
                source_key: BROCA_SOURCE_KEY.into(),
                client: Arc::new(source),
            }],
            &AtomicBool::new(false),
        );
    }

    /// The event read from a stored row is the one the pull's decoder made
    /// from the same segment served with `export_seq` flattened in.
    #[test]
    fn a_store_row_decodes_to_the_pull_payload() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_fact(&path, 7, "broca-content-hash");

        let page = source(&path).pull(None, PAGE_LIMIT).unwrap();

        let pulled = map_fact(serde_json::from_value(wire_fixture()).unwrap()).unwrap();
        assert!(
            matches!(&page.broca_facts[..], [(_, BrocaFact::Event(event, _, stamp, _))] if event == &pulled && stamp == &ScopeStamp::default())
        );
        assert_eq!(
            page.cursor,
            SourceCursor {
                lineage: "instance-a:1".into(),
                ordinal: 7
            }
        );
    }

    /// A page stops at the limit and the cursor moves with it; the next drain
    /// starts after it, and a drain past the end reads nothing.
    #[test]
    fn the_tail_is_read_across_pages_and_the_cursor_advances() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        // Gaps in export_seq are normal: sequence numbers are never reused.
        for (seq, fact) in [(1, "f1"), (2, "f2"), (4, "f4"), (5, "f5"), (9, "f9")] {
            add_fact(&path, seq, fact);
        }
        let state = test_state();
        let broca = source(&path);

        let mut seen = Vec::new();
        for now in [10, 20, 30] {
            let outcome = drain_once(&state, &broca, BROCA_SOURCE_KEY, 2, now).unwrap();
            seen.push((
                outcome.events_recorded,
                outcome.consumed_ordinal,
                broca.has_unread_history(),
            ));
        }
        assert_eq!(
            seen,
            [(2, Some(2), true), (2, Some(5), true), (1, Some(9), false)]
        );
        assert_eq!(count(&state, "usage_event"), 5);
        assert_eq!(
            runtime(&state),
            Some((Some("instance-a:1".into()), Some(9), Some(30), 0))
        );

        let outcome = drain_once(&state, &broca, BROCA_SOURCE_KEY, 2, 40).unwrap();
        assert_eq!(outcome.events_recorded, 0);
        assert_eq!(count(&state, "usage_event"), 5);
    }

    /// A drain that finds nothing new still commits, so the source reads as
    /// fresh rather than going stale while BROCA is idle.
    #[test]
    fn a_drain_with_nothing_new_still_advances_last_success() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_fact(&path, 3, "f3");
        let state = test_state();
        let broca = source(&path);

        drain_once(&state, &broca, BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        assert_eq!(
            runtime(&state),
            Some((Some("instance-a:1".into()), Some(3), Some(100), 0))
        );
        drain_once(&state, &broca, BROCA_SOURCE_KEY, PAGE_LIMIT, 200).unwrap();
        assert_eq!(
            runtime(&state),
            Some((Some("instance-a:1".into()), Some(3), Some(200), 0))
        );
    }

    /// A rebuilt store has a new instance id and numbers its facts from 1
    /// again. The stored cursor belongs to the old database, so the read
    /// restarts at 0: the facts come back with their old event ids and are
    /// recorded as exact redeliveries, with no duplicate, no quarantine, no
    /// rejection and no redelivery_log row (a read is not a producer resend).
    #[test]
    fn a_new_source_instance_restarts_at_zero_and_rereads_without_duplicates() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        for (seq, fact) in [(10, "f1"), (11, "f2"), (12, "f3")] {
            add_fact(&path, seq, fact);
        }
        let state = test_state();
        let reader = source(&path);
        drain_once(&state, &reader, BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        let measurements = count(&state, "measurement");
        assert_eq!(count(&state, "usage_event"), 3);

        std::fs::remove_file(&path).unwrap();
        create_store(&path, "instance-b", 1);
        for (seq, fact) in [(1, "f1"), (2, "f2"), (3, "f3")] {
            add_fact(&path, seq, fact);
        }
        let outcome = drain_once(&state, &reader, BROCA_SOURCE_KEY, PAGE_LIMIT, 200).unwrap();

        assert_eq!(outcome.events_recorded, 3, "every fact is read again");
        assert_eq!(outcome.quarantined_redeliveries, 0);
        assert_eq!(
            runtime(&state),
            Some((Some("instance-b:1".into()), Some(3), Some(200), 0))
        );
        assert_eq!(count(&state, "usage_event"), 3);
        assert_eq!(count(&state, "measurement"), measurements);
        assert_eq!(count(&state, "rejected_delivery"), 0);
        assert_eq!(count(&state, "quarantine_evidence"), 0);
        assert_eq!(count(&state, "redelivery_log"), 0);
    }

    /// An older copy of the same database put back: same instance, high water
    /// below the cursor. It is read again from its first fact, so the facts that
    /// it then numbers below the old cursor are all recorded.
    #[test]
    fn a_restored_older_copy_of_the_same_store_is_read_from_its_first_fact() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        for (seq, fact) in [(1, "f1"), (2, "f2"), (3, "f3")] {
            add_fact(&path, seq, fact);
        }
        let state = test_state();
        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();

        std::fs::remove_file(&path).unwrap();
        create_store(&path, "instance-a", 1);
        add_fact(&path, 1, "f1");
        let reader = source(&path);
        drain_once(&state, &reader, BROCA_SOURCE_KEY, PAGE_LIMIT, 200).unwrap();
        assert_eq!(
            runtime(&state),
            Some((Some("instance-a:1".into()), Some(1), Some(200), 0))
        );

        for (seq, fact) in [(2, "g2"), (3, "g3"), (4, "g4")] {
            add_fact(&path, seq, fact);
        }
        drain_once(&state, &reader, BROCA_SOURCE_KEY, PAGE_LIMIT, 300).unwrap();
        assert_eq!(
            runtime(&state),
            Some((Some("instance-a:1".into()), Some(4), Some(300), 0))
        );
        let recorded: Vec<String> = stored_events(&state)
            .into_iter()
            .map(|event| event.0)
            .collect();
        assert_eq!(recorded, ["f1", "f2", "f3", "g2", "g3", "g4"]);
        for table in ["rejected_delivery", "quarantine_evidence", "redelivery_log"] {
            assert_eq!(count(&state, table), 0, "{table}");
        }
    }

    /// The quick read looks for a replaced file as well. Until the next full read
    /// the copy could grow past the cursor, and its facts below would be lost.
    #[test]
    fn a_quick_read_sees_an_older_copy_before_it_grows_past_the_cursor() {
        use crate::refresher::{drain_once_in_lane, harness_drain::DrainMode};
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        for (seq, fact) in [(1, "f1"), (2, "f2"), (3, "f3")] {
            add_fact(&path, seq, fact);
        }
        let state = test_state();
        let reader = source(&path);
        drain_once(&state, &reader, BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();

        std::fs::remove_file(&path).unwrap();
        create_store(&path, "instance-a", 1);
        add_fact(&path, 1, "f1");
        add_fact(&path, 2, "g2");
        let quick = |at| {
            drain_once_in_lane(
                &state,
                &reader,
                BROCA_SOURCE_KEY,
                PAGE_LIMIT,
                at,
                DrainMode::Fast,
            )
            .unwrap()
        };
        assert_eq!(quick(102).consumed_ordinal, Some(2));

        for (seq, fact) in [(3, "g3"), (4, "g4")] {
            add_fact(&path, seq, fact);
        }
        assert_eq!(quick(104).events_recorded, 2);
        let recorded: Vec<String> = stored_events(&state)
            .into_iter()
            .map(|event| event.0)
            .collect();
        assert_eq!(recorded, ["f1", "f2", "f3", "g2", "g3", "g4"]);
    }

    /// In a copy put back, a position can name another fact than the one set
    /// aside under it before. An unreadable fact there gets a row of its own, which
    /// health counts and a later start tries again.
    #[test]
    fn an_unreadable_fact_at_a_position_used_before_is_not_lost() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        let state = test_state();
        let position = locator(&path, "instance-a:1", 1);
        state
            .ordered_write(|tx| {
                let earlier = crate::refresher::SetAsideRecord {
                    locator: position.clone(),
                    reason: "segment_already_billed: f1".into(),
                    spending_missing: false,
                };
                crate::refresher::harness_drain::record_set_aside_in_tx(
                    tx,
                    BROCA_SOURCE_KEY,
                    &[earlier],
                    1,
                )?;
                Ok(((), true))
            })
            .unwrap();
        add_segment(&path, 1, "g1", "{}");
        // The second drain reads the fact again and finds its row.
        for at in [100, 200] {
            drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, at).unwrap();
            let locators: Vec<String> = set_aside_rows(&state)
                .into_iter()
                .map(|(locator, _)| locator)
                .collect();
            assert_eq!(locators, [position.clone(), format!("{position}:fact:g1")]);
            assert_eq!(state.set_aside_watch().counted(BROCA_SOURCE_KEY).0, 1);
            state
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE source_runtime SET consumed_ordinal=0 WHERE source_key='broca'",
                        [],
                    )
                    .map_err(|error| error.to_string())
                })
                .unwrap();
        }

        // Stands for a later version, which can read the fact.
        Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE export_facts SET segment_json=?1",
                [stored_segment("g1")],
            )
            .unwrap();
        assert_eq!(source(&path).reread_page(&state, 300).unwrap(), 1);
        assert_eq!(count(&state, "usage_event"), 1);
    }

    /// The decoder's own reason is the same for both facts. A row that an earlier
    /// version wrote without the ID still stands for the fact when it is read again.
    #[test]
    fn two_facts_at_one_position_with_one_reason_are_told_apart() {
        let unreadable = |fact_id: &str| {
            let attempt = include_str!("../test-vectors/broca-fact-owners-v1/agent-attempt.json");
            let mut attempt: Value = serde_json::from_str(attempt).unwrap();
            attempt["fact_id"] = fact_id.into();
            attempt["usage_by_model"] = serde_json::json!([]);
            attempt.to_string()
        };
        const REASON: &str = "empty usage_by_model";
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        let position = locator(&path, "instance-a:1", 1);
        create_store(&path, "instance-a", 1);
        add_segment(&path, 1, "one", &unreadable("one"));
        add_fact(&path, 2, "f2");
        let state = test_state();
        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        let one = (position.clone(), format!("fact one: {REASON}"));
        assert_eq!(set_aside_rows(&state), std::slice::from_ref(&one));

        let earlier_version = test_state();
        earlier_version
            .ordered_write(|tx| {
                let record = crate::refresher::SetAsideRecord {
                    locator: position.clone(),
                    reason: REASON.into(),
                    spending_missing: true,
                };
                crate::refresher::harness_drain::record_set_aside_in_tx(
                    tx,
                    BROCA_SOURCE_KEY,
                    &[record],
                    1,
                )?;
                Ok(((), true))
            })
            .unwrap();
        let reader = source(&path);
        drain_once(&earlier_version, &reader, BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        assert_eq!(
            set_aside_rows(&earlier_version),
            [(position.clone(), REASON.to_string())]
        );
        let counted = earlier_version.set_aside_watch().counted(BROCA_SOURCE_KEY);
        assert_eq!(counted, (0, 1));

        // An older copy is put back and writes another unreadable fact.
        std::fs::remove_file(&path).unwrap();
        create_store(&path, "instance-a", 1);
        add_segment(&path, 1, "two", &unreadable("two"));
        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 200).unwrap();
        let two = (
            format!("{position}:fact:two"),
            format!("fact two: {REASON}"),
        );
        assert_eq!(set_aside_rows(&state), [one, two]);
        assert_eq!(state.set_aside_watch().counted(BROCA_SOURCE_KEY), (2, 1));
    }

    /// A fact found under the position of a lost one is recorded once, whichever
    /// of the two reads comes first.
    #[test]
    fn a_position_that_names_another_fact_after_a_restore_records_it_once() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_segment(&path, 1, "lost", "{}");
        let state = test_state();
        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        assert_eq!(set_aside_rows(&state).len(), 1);

        std::fs::remove_file(&path).unwrap();
        create_store(&path, "instance-a", 1);
        add_fact(&path, 1, "other");
        assert_eq!(source(&path).reread_page(&state, 200).unwrap(), 1);
        state
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE source_runtime SET consumed_ordinal=0 WHERE source_key='broca'",
                    [],
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 300).unwrap();
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(count(&state, "rejected_delivery"), 0);
    }

    /// The stamps are filled up to the cursor. While the store is behind it, the
    /// cursor belongs to a newer copy, so the pass waits for the next drain.
    #[test]
    fn filling_scope_stamps_waits_while_the_store_is_behind_the_cursor() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        for (seq, fact) in [(1, "f1"), (2, "f2")] {
            add_fact(&path, seq, fact);
        }
        let state = test_state();
        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        std::fs::remove_file(&path).unwrap();
        create_store(&path, "instance-a", 1);
        add_fact(&path, 1, "f1");

        let reader = source(&path);
        assert_eq!(reader.backfill_scope_page(&state, PAGE_LIMIT).unwrap(), 0);
        assert_eq!(count(&state, "broca_scope_backfill"), 0);
        drain_once(&state, &reader, BROCA_SOURCE_KEY, PAGE_LIMIT, 200).unwrap();
        reader.backfill_scope_page(&state, PAGE_LIMIT).unwrap();
        assert_eq!(
            count(&state, "broca_scope_backfill WHERE ordinal=1 AND done=1"),
            1
        );
    }

    /// No store means BROCA is not installed: nothing to read and nothing
    /// stale. The runtime row the migrations seed is removed, and health
    /// carries no BROCA reason.
    #[test]
    fn an_absent_store_writes_no_runtime_row() {
        let directory = TempDir::new().unwrap();
        let state = test_state();
        assert!(runtime(&state).is_some(), "the migrations seed a BROCA row");

        tick(&state, source(&directory.path().join("run-index.db")));

        assert_eq!(runtime(&state), None);
        assert_eq!(state.producer_degraded_reason(BROCA_SOURCE_KEY), None);
    }

    /// A file that exists and is not a readable store is a failed drain: the
    /// row is kept with unknown pending work, and health names the failure.
    #[test]
    fn a_present_but_unreadable_store_is_a_failed_drain() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        std::fs::write(&path, b"not a sqlite database").unwrap();
        let state = test_state();

        tick(&state, source(&path));

        assert_eq!(runtime(&state), Some((None, None, None, 1)));
        let reason = state
            .producer_degraded_reason(BROCA_SOURCE_KEY)
            .expect("an unreadable store degrades health");
        assert!(reason.contains("read BROCA store"), "{reason}");
    }

    /// A relative data home is refused rather than resolved against the
    /// working directory.
    #[test]
    fn a_relative_data_home_is_refused() {
        let broca = BrocaSource::from_data_home(
            PathBuf::from(".local/share"),
            Arc::new(AtomicBool::new(false)),
        );
        let result = broca.pull(None, PAGE_LIMIT);
        assert!(
            matches!(&result, Err(PullError::Unavailable(reason)) if reason.contains("relative")),
            "{result:?}"
        );
    }

    /// A stop requested before the read abandons it without touching the
    /// store, and the refresher treats it as neither success nor failure.
    #[test]
    fn a_stopped_read_commits_nothing_and_does_not_degrade() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_fact(&path, 1, "f1");
        let stop = Arc::new(AtomicBool::new(true));
        let broca = BrocaSource::at(&path, Arc::clone(&stop));
        assert_eq!(
            broca.pull(None, PAGE_LIMIT).unwrap_err(),
            PullError::Stopped
        );

        let state = test_state();
        let before = runtime(&state);
        let result = drain_once(&state, &broca, BROCA_SOURCE_KEY, PAGE_LIMIT, 100);
        assert_eq!(result.unwrap_err(), PullError::Stopped);
        assert_eq!(runtime(&state), before);
        assert_eq!(count(&state, "usage_event"), 0);
    }

    /// SQLite's interrupt is a stop only when this reader's stop flag asked
    /// for it; an interrupt nobody here requested is a failed read.
    #[test]
    fn an_interrupt_is_a_stop_only_when_the_flag_is_set() {
        let interrupted = || {
            rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_INTERRUPT),
                None,
            )
        };
        assert_eq!(
            sqlite_error(&AtomicBool::new(true), "read", interrupted()),
            PullError::Stopped
        );
        assert!(matches!(
            sqlite_error(&AtomicBool::new(false), "read", interrupted()),
            PullError::Unavailable(_)
        ));
    }

    /// A row whose column and segment disagree about the fact id refuses the
    /// page instead of guessing which identity is right.
    #[test]
    fn a_row_whose_fact_id_disagrees_with_its_segment_is_refused() {
        let error = decode_store_row(1, "column-id", &stored_segment("segment-id")).unwrap_err();
        assert!(error.contains("column-id"), "{error}");
        let error = decode_store_row(1, "column-id", &system_one_segment("segment-id", |_| {}))
            .unwrap_err();
        assert!(error.contains("column-id"), "{error}");
    }

    /// A BROCA batch fact as stored: the agreed fixture under `fact_id`,
    /// changed by `edit`.
    fn system_one_segment(
        fact_id: &str,
        edit: impl FnOnce(&mut serde_json::Map<String, Value>),
    ) -> String {
        let mut segment = crate::wire_map::system_one_fixture();
        let object = segment.as_object_mut().unwrap();
        object.insert("fact_id".into(), Value::from(fact_id));
        edit(object);
        segment.to_string()
    }

    /// A batch fact made in a flow: `flow_id` instead of `run_id`, both
    /// counts reported, a work class and no account.
    fn flow_segment(fact_id: &str, flow_id: &str) -> String {
        system_one_segment(fact_id, |object| {
            object.remove("run_id");
            object.remove("account_ref");
            object.insert("flow_id".into(), Value::from(flow_id));
            object.insert("work_class".into(), Value::from("extract"));
            object.insert(
                "usage".into(),
                serde_json::json!({"input_tokens": 40, "output_tokens": 7}),
            );
        })
    }

    /// The stored attribution of every BROCA event, by producer_ref. The
    /// lineage is asserted separately: a tuple holds at most twelve fields.
    type StoredEvent = (
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        String,
        Option<i64>,
        Option<String>,
    );

    fn stored_events(state: &SharedState) -> Vec<StoredEvent> {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT producer_ref,harness,project_root,session,
                                run_ref,flow_ref,provider,model,account_ref,charge_basis,
                                occurred_at_ms,work_class
                         FROM usage_event WHERE producer='broca' ORDER BY producer_ref",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([], |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                            row.get(7)?,
                            row.get(8)?,
                            row.get(9)?,
                            row.get(10)?,
                            row.get(11)?,
                        ))
                    })
                    .map_err(|error| error.to_string())?;
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    /// `(producer_ref, role, source, quantity)` of every stored measurement.
    fn stored_measurements(state: &SharedState) -> Vec<(String, String, String, Option<i64>)> {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT e.producer_ref,m.role,m.source,m.quantity_units
                         FROM measurement m JOIN usage_event e USING(event_key)
                         ORDER BY e.producer_ref,m.role",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([], |row| {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                    })
                    .map_err(|error| error.to_string())?;
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    /// `(locator, reason)` of every BROCA set-aside row, in locator order.
    fn set_aside_rows(state: &SharedState) -> Vec<(String, String)> {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT locator,reason FROM set_aside_record
                         WHERE source_key='broca' ORDER BY locator",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .map_err(|error| error.to_string())?;
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    /// Session facts and batch facts share `export_facts`. Both are recorded
    /// by one drain: a batch fact under its `fact_id`, with its run or flow
    /// and no session, harness or project, and a measurement for each count
    /// it reported and none for a count it did not.
    /// Two recorded runs: one whose requests are billed singly, with a segment before
    /// its last one, and one that is billed by its segment. A batch call isn't a run.
    #[test]
    fn broca_last_segment_of_a_run_says_how_it_ended() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        let samples = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/vectors/broca-attempt-facts-1119");
        let mut facts = Vec::new();
        for (file, run) in [
            ("handed-on-inside-one-request.jsonl", "singly"),
            (
                "no-attempt-before-the-usage-so-unmarked.jsonl",
                "by-segment",
            ),
        ] {
            for line in std::fs::read_to_string(samples.join(file)).unwrap().lines() {
                let mut fact: Value = serde_json::from_str(line).unwrap();
                fact["run_id"] = run.into();
                facts.push(fact);
            }
        }
        let mut batch = crate::wire_map::system_one_fixture();
        batch["terminal_reason"] = "completed".into();
        facts.push(batch);
        for (seq, fact) in (1..).zip(&facts) {
            let id = fact["fact_id"].as_str().unwrap();
            add_segment(&path, seq, id, &fact.to_string());
        }
        let state = test_state();
        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        assert!(set_aside_rows(&state).is_empty());

        let ends: Vec<(String, i64, String)> = state
            .with_conn(|conn| {
                conn.prepare("SELECT run_id,at_ms,terminal FROM run_end_learned ORDER BY run_id")
                    .and_then(|mut rows| {
                        rows.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                            .collect()
                    })
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        let end = |run: &str| (run.to_owned(), 200, "completed".to_owned());
        assert_eq!(ends, [end("by-segment"), end("singly")]);
    }

    #[test]
    fn session_and_system_one_facts_in_one_store_are_both_recorded() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_fact(&path, 1, "session-a");
        add_segment(
            &path,
            2,
            "batch-run",
            &system_one_segment("batch-run", |_| {}),
        );
        add_segment(
            &path,
            3,
            "batch-flow",
            &flow_segment("batch-flow", "flow-1"),
        );
        add_fact(&path, 5, "session-b");
        let state = test_state();

        let outcome =
            drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();

        assert_eq!(outcome.events_recorded, 4);
        assert_eq!(count(&state, "usage_event WHERE runner='broca'"), 4);
        assert_eq!(
            runtime(&state),
            Some((Some("instance-a:1".into()), Some(5), Some(100), 0))
        );
        assert!(set_aside_rows(&state).is_empty());
        let some = |value: &str| Some(value.to_string());
        let session = |fact: &str| -> StoredEvent {
            (
                fact.into(),
                some("test"),
                some("/project"),
                some("session-1"),
                some("run-1"),
                None,
                some("anthropic"),
                some("claude"),
                None,
                "metered_api".into(),
                Some(1000),
                None,
            )
        };
        assert_eq!(
            stored_events(&state),
            vec![
                (
                    "batch-flow".into(),
                    None,
                    None,
                    None,
                    None,
                    some("flow-1"),
                    some("typesafe"),
                    some("jev-1.13.0"),
                    None,
                    "metered_api".into(),
                    Some(1_792_772_000_000),
                    some("extract"),
                ),
                (
                    "batch-run".into(),
                    None,
                    None,
                    None,
                    some("run-1"),
                    None,
                    some("typesafe"),
                    some("jev-1.13.0"),
                    some("primary"),
                    "metered_api".into(),
                    Some(1_792_772_000_000),
                    None,
                ),
                session("session-a"),
                session("session-b"),
            ]
        );
        assert_eq!(
            count(&state, "usage_event WHERE producer_lineage IS NOT NULL"),
            0
        );
        let auth: Vec<Option<String>> = state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT auth_selection FROM usage_event
                         WHERE producer_ref LIKE 'batch-%' ORDER BY producer_ref",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([], |row| row.get(0))
                    .map_err(|error| error.to_string())?;
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(auth, vec![some("apikey:typesafe"), some("apikey:typesafe")]);
        let batch_measurements: Vec<_> = stored_measurements(&state)
            .into_iter()
            .filter(|(fact, ..)| fact.starts_with("batch-"))
            .collect();
        let row = |fact: &str, role: &str, source: &str, quantity: i64| {
            (
                fact.to_string(),
                role.to_string(),
                source.to_string(),
                Some(quantity),
            )
        };
        assert_eq!(
            batch_measurements,
            vec![
                row("batch-flow", "input", "usage.input_tokens", 40),
                row("batch-flow", "output", "usage.output_tokens", 7),
                row("batch-run", "input", "usage.input_tokens", 100),
            ]
        );
    }

    /// Two session facts from BROCA's real producer path (its serve rig,
    /// 2026-10-31): one for a session opened with no folder, whose `session`
    /// carries no `project_root`, and one for a session whose folder came from
    /// its scope. Both must be recorded; the first with no project.
    #[test]
    fn broca_facts_with_and_without_a_session_project_are_recorded() {
        let vector = |name: &str| {
            std::fs::read_to_string(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tests/vectors/broca-session-project")
                    .join(name),
            )
            .unwrap()
        };
        let unscoped = "8fa5240f89fda5796e6252812876e92e1264414477be70534187c0e45cfc25d0";
        let scoped = "4e47b1dea8508e8cf444ac2bc6717567e76a19122459eecd1137088993da827b";
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_segment(&path, 1, unscoped, vector("unscoped.json").trim_end());
        add_segment(&path, 2, scoped, vector("scoped.json").trim_end());
        let state = test_state();

        let outcome =
            drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();

        assert_eq!(outcome.events_recorded, 2);
        assert!(set_aside_rows(&state).is_empty());
        let projects: Vec<(String, Option<String>)> = state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT session,project_root FROM usage_event
                         WHERE producer='broca' ORDER BY session",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .map_err(|error| error.to_string())?;
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(projects[0], ("new-unscoped".into(), None));
        assert_eq!(projects[1].0, "new-workdir");
        assert!(projects[1].1.as_deref().unwrap().ends_with("/elsewhere"));
    }

    /// A fork attempt's fact from BROCA's real billing builder
    /// (tests/vectors/broca-fork-spend, 2026-11-12), beside the same call made
    /// as an ordinary run of the head. A fork is a side question asked of a
    /// head; BROCA bills it under the fork's own run and session, on the head's
    /// credential. The fork's call must be recorded under its own session and
    /// run, priced like the ordinary call, and never land in the head's session.
    #[test]
    fn a_broca_fork_attempt_is_recorded_under_its_own_session_and_run() {
        let vector = |name: &str| {
            std::fs::read_to_string(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tests/vectors/broca-fork-spend")
                    .join(name),
            )
            .unwrap()
        };
        let fork = "142a21796560d3addebac4b60cee4e5de6954cba2d31d42997e52d9f430fc406";
        let ordinary = "dd03e4928d18dfa65c69bebdbf893a53045154ee62572e399b4b6d38fa7e4e1f";
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_segment(
            &path,
            1,
            ordinary,
            vector("segment.ordinary.json").trim_end(),
        );
        add_segment(&path, 2, fork, vector("segment.fork.json").trim_end());
        let state = test_state();

        let outcome =
            drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();

        assert_eq!(outcome.events_recorded, 2);
        assert!(set_aside_rows(&state).is_empty());
        type Recorded = (
            String,
            Option<String>,
            Option<String>,
            String,
            Vec<(String, i64)>,
        );
        let recorded: Vec<Recorded> = state
            .with_conn(|conn| {
                let mut events = conn
                    .prepare(
                        "SELECT event_key,session,run_ref,account_ref,charge_basis FROM usage_event
                         WHERE producer='broca' ORDER BY session",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = events
                    .query_map([], |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, Option<String>>(2)?,
                            row.get::<_, Option<String>>(3)?,
                            row.get::<_, String>(4)?,
                        ))
                    })
                    .map_err(|error| error.to_string())?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string())?;
                let mut measured = conn
                    .prepare(
                        "SELECT role,quantity_units FROM measurement
                         WHERE event_key=?1 ORDER BY role",
                    )
                    .map_err(|error| error.to_string())?;
                rows.into_iter()
                    .map(|(key, session, run, account, basis)| {
                        let measurements = measured
                            .query_map([key], |row| Ok((row.get(0)?, row.get(1)?)))
                            .map_err(|error| error.to_string())?
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(|error| error.to_string())?;
                        Ok((session, run, account, basis, measurements))
                    })
                    .collect()
            })
            .unwrap();
        let [head, fork] = &recorded[..] else {
            panic!("expected two calls, got {recorded:?}");
        };
        assert_eq!(head.0, "head");
        assert_eq!(head.1.as_deref(), Some("head-run"));
        assert_eq!(fork.0, "head:fork:fork-72f6bdfa7eb7fb4cdf456d38c4d99623");
        assert_eq!(
            fork.1.as_deref(),
            Some("fork:1c5eb44ba863f5575b157804a784d72aee9e330ad3e7d5d8806e99272eabd6a0")
        );
        // The same credential, basis and usage as the ordinary call.
        assert_eq!(fork.2.as_deref(), Some("synthetic-account"));
        assert_eq!((&fork.2, &fork.3, &fork.4), (&head.2, &head.3, &head.4));
        assert!(!fork.4.is_empty());
    }

    /// Two session facts from BROCA's real billing builder with its lifetime
    /// split switched on (tests/vectors/broca-cache-write-split, 2026-11-10):
    /// one reporting a 30-token cache write as 10 five-minute and 20 one-hour
    /// tokens, one reporting only the total. The split must be recorded as one
    /// measurement per lifetime, so each prices at its own rate, and the
    /// total alone as a plain cache write. Both samples carry the same fact
    /// id, so each is drained into its own store.
    #[test]
    fn broca_cache_write_lifetime_split_is_recorded_per_lifetime() {
        let cache_writes = |name: &str| {
            let wire = std::fs::read_to_string(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tests/vectors/broca-cache-write-split")
                    .join(name),
            )
            .unwrap();
            let fact = "fc07bbda7b53f37e36b57c65d801576d13a50b3fb38dd39b868dba2e857f9a37";
            let directory = TempDir::new().unwrap();
            let path = directory.path().join("run-index.db");
            create_store(&path, "instance-a", 1);
            add_segment(&path, 1, fact, wire.trim_end());
            let state = test_state();
            let outcome =
                drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
            assert_eq!(outcome.events_recorded, 1, "{name}");
            assert!(set_aside_rows(&state).is_empty(), "{name}");
            state
                .with_conn(|conn| {
                    let mut statement = conn
                        .prepare(
                            "SELECT unit,source,quantity_units FROM measurement
                             WHERE role='cache_write' ORDER BY unit",
                        )
                        .map_err(|error| error.to_string())?;
                    let rows = statement
                        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                        .map_err(|error| error.to_string())?;
                    rows.collect::<Result<Vec<(String, String, Option<i64>)>, _>>()
                        .map_err(|error| error.to_string())
                })
                .unwrap()
        };
        let row = |unit: &str, source: &str, quantity: i64| {
            (unit.to_string(), source.to_string(), Some(quantity))
        };
        assert_eq!(
            cache_writes("anthropic-both-lifetimes.json"),
            [
                row("token_cache_1h", "usage.cache_write_1h_tokens", 20),
                row("token_cache_5m", "usage.cache_write_5m_tokens", 10),
            ]
        );
        assert_eq!(
            cache_writes("anthropic-total-only.json"),
            [row("token", "usage.cache_write_tokens", 30)]
        );
    }

    /// A run through a company gateway key records the Anthropic call it served,
    /// the gateway login it was routed through and the gateway key that paid.
    /// Broca's charge-basis mapping (version 6 onward) marks gateway runs
    /// `metered_api`, so it waits for pricing at Anthropic's rates like any paid
    /// Anthropic call.
    #[test]
    fn broca_gateway_run_records_the_gateway_credential() {
        let wire =
            include_str!("../tests/vectors/broca-gateway-run/gateway-run-export-fact-segment.json");
        let fact = "a6c56fa7981d4f08f301757fad32b09fd1139d05a6140cbb61caa27d30be31ff";
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_segment(&path, 1, fact, wire.trim_end());
        let state = test_state();
        let outcome =
            drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        assert_eq!(outcome.events_recorded, 1);
        assert!(set_aside_rows(&state).is_empty());
        assert_eq!(count(&state, "pricing_pending"), 1);
        state
            .with_conn(|conn| {
                let row: (String, String, String, String, Option<String>) = conn
                    .query_row(
                        "SELECT provider,model,charge_basis,auth_selection,resolved_credential
                     FROM usage_event WHERE producer='broca' AND producer_ref=?1",
                        [fact],
                        |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                            ))
                        },
                    )
                    .map_err(|error| error.to_string())?;
                assert_eq!(
                    row,
                    (
                        "anthropic".into(),
                        "claude-haiku-4-5".into(),
                        "metered_api".into(),
                        "gateway:anthropic-gw-acme".into(),
                        Some("apikey:anthropic-gw-acme".into()),
                    )
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn broca_pool_route_records_the_paying_credential() {
        let wire =
            include_str!("../tests/vectors/broca-pool-route/pool-run-export-fact-segment.json");
        let fact = "886d6ff43025225a8a92fa6599f955af46636f736ba6124194093ca55a72ab98";
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_segment(&path, 1, fact, wire.trim_end());
        let state = test_state();
        let outcome =
            drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        assert_eq!(outcome.events_recorded, 1);
        assert!(set_aside_rows(&state).is_empty());
        assert_eq!(count(&state, "usage_event"), 1);
        assert_eq!(count(&state, "pricing_pending"), 1);
        state
            .with_conn(|conn| {
                let (provider, model, basis, admitted, resolved): (
                    String,
                    String,
                    String,
                    String,
                    Option<String>,
                ) = conn
                    .query_row(
                        "SELECT provider,model,charge_basis,auth_selection,resolved_credential
                     FROM usage_event WHERE producer='broca' AND producer_ref=?1",
                        [fact],
                        |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                            ))
                        },
                    )
                    .map_err(|error| error.to_string())?;
                assert_eq!(provider, "anthropic");
                assert_eq!(model, "claude-haiku-4-5");
                assert_eq!(basis, "metered_api");
                assert_eq!(admitted, "apikey:anthropic-platform");
                assert_eq!(resolved.as_deref(), Some("apikey:anthropic:acct1"));
                let pending: String = conn
                    .query_row(
                        "SELECT e.producer_ref FROM pricing_pending p
                     JOIN usage_event e USING(event_key)",
                        [],
                        |row| row.get(0),
                    )
                    .map_err(|error| error.to_string())?;
                assert_eq!(pending, fact);
                Ok(())
            })
            .unwrap();
        assert_eq!(
            stored_measurements(&state),
            [
                (
                    fact.into(),
                    "input".into(),
                    "usage.input_tokens".into(),
                    Some(1)
                ),
                (
                    fact.into(),
                    "output".into(),
                    "usage.output_tokens".into(),
                    Some(1)
                ),
            ]
        );
    }

    /// The two batch facts BROCA captured from its real producer path, as the
    /// exact `segment_json` bytes it stores (broca
    /// crates/broca-module-serve/tests/golden/, source 32a91294). They pin the
    /// shape BROCA actually writes, not the shape this decoder was written
    /// from: if BROCA renames or nests a member, this drain sets the row aside
    /// and the test fails.
    #[test]
    fn broca_captured_system_one_facts_are_recorded_with_their_provenance() {
        let vector = |name: &str| {
            std::fs::read_to_string(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tests/vectors/broca-system-one")
                    .join(name),
            )
            .unwrap()
        };
        let run_fact = "2e8d91c64676534cfd6e30783b2b95d7ab90905c8bd8bff6ebf80e91437f3f00";
        let flow_fact = "fc713f0ed72c3b03d4e734619bc163705fe49eb4797815f0aa84e7a5e588c8c9";
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_segment(
            &path,
            1,
            run_fact,
            vector("system_one_run_fact.json").trim_end(),
        );
        add_segment(
            &path,
            2,
            flow_fact,
            vector("system_one_flow_fact.json").trim_end(),
        );
        let state = test_state();

        let outcome =
            drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();

        assert_eq!(outcome.events_recorded, 2);
        assert!(set_aside_rows(&state).is_empty());
        let some = |value: &str| Some(value.to_string());
        let stored = |run: Option<String>, flow: Option<String>, fact: &str| -> StoredEvent {
            (
                fact.into(),
                None,
                None,
                None,
                run,
                flow,
                some("typesafe"),
                some("jev-1.13.0"),
                some("primary"),
                "metered_api".into(),
                Some(1_792_772_000_000),
                None,
            )
        };
        assert_eq!(
            stored_events(&state),
            vec![
                stored(Some("run".into()), None, run_fact),
                stored(None, Some("flow-1".into()), flow_fact),
            ]
        );
        let provenance: Vec<(Option<String>, Option<i64>, Option<String>)> = state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT auth_selection,charge_basis_mapping_version,charge_basis_overrides
                         FROM usage_event WHERE producer='broca' ORDER BY producer_ref",
                    )
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                    .map_err(|error| error.to_string())?;
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        let expected = (some("apikey:typesafe:primary"), Some(5), some("none"));
        assert_eq!(provenance, vec![expected.clone(), expected]);
        assert_eq!(
            stored_measurements(&state),
            vec![
                (
                    run_fact.into(),
                    "input".into(),
                    "usage.input_tokens".into(),
                    Some(100)
                ),
                (
                    flow_fact.into(),
                    "input".into(),
                    "usage.input_tokens".into(),
                    Some(100)
                ),
            ]
        );
    }

    /// A row this reader cannot record is set aside with a reason naming the
    /// kind or member, the good rows around it are recorded, and the cursor
    /// passes it. An unknown kind is never decoded as a session fact, even
    /// when the rest of its segment would decode as one.
    #[test]
    fn set_aside_unknown_kind_and_malformed_system_one_rows_keep_good_rows_and_progress() {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        add_fact(&path, 1, "good-session");
        let mut unknown: Value = serde_json::from_str(&stored_segment("unknown-kind")).unwrap();
        unknown["kind"] = Value::from("system_two");
        add_segment(&path, 2, "unknown-kind", &unknown.to_string());
        add_segment(
            &path,
            3,
            "no-provider",
            &system_one_segment("no-provider", |object| {
                object.remove("provider");
            }),
        );
        add_segment(
            &path,
            4,
            "run-and-flow",
            &system_one_segment("run-and-flow", |object| {
                object.insert("flow_id".into(), Value::from("flow-1"));
            }),
        );
        add_segment(
            &path,
            5,
            "no-run-or-flow",
            &system_one_segment("no-run-or-flow", |object| {
                object.remove("run_id");
            }),
        );
        add_segment(
            &path,
            6,
            "good-batch",
            &system_one_segment("good-batch", |_| {}),
        );
        let mut model_step: Value = serde_json::from_str(&stored_segment("unused-step")).unwrap();
        model_step["kind"] = Value::from("model_step");
        add_segment(&path, 7, "unused-step", &model_step.to_string());
        let state = test_state();
        let broca = source(&path);
        for now in [100, 200] {
            drain_once(&state, &broca, BROCA_SOURCE_KEY, PAGE_LIMIT, now).unwrap();
            assert_eq!(
                stored_events(&state)
                    .into_iter()
                    .map(|event| event.0)
                    .collect::<Vec<_>>(),
                vec!["good-batch".to_string(), "good-session".to_string()]
            );
            assert_eq!(runtime(&state).unwrap().1, Some(7));
            let set_aside = set_aside_rows(&state);
            assert_eq!(set_aside.len(), 5, "{set_aside:?}");
            for ((locator, reason), (seq, expected)) in set_aside.iter().zip([
                (2, "unknown kind \"system_two\""),
                (3, "missing field `provider`"),
                (4, "both run_id and flow_id"),
                (5, "neither run_id nor flow_id"),
                (7, "unknown kind \"model_step\""),
            ]) {
                assert!(locator.ends_with(&format!("export_seq:{seq}")), "{locator}");
                assert!(reason.contains(expected), "{seq}: {reason}");
            }
            crate::refresher::harness_drain::assert_set_aside(&state, "broca", 5);
        }
        assert_eq!(count(&state, "measurement"), 5 + 1);
    }

    #[test]
    fn safeguard_broca_unknown_kind_is_bounded_and_structural() {
        const MARKER: &str = "UNKNOWN_KIND_VALUE_MUST_NOT_BE_STORED";
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        let long = format!("line\n\"{}{MARKER}", "x".repeat(80));
        let mut long_kind: Value = serde_json::from_str(&stored_segment("long-kind")).unwrap();
        long_kind["kind"] = Value::from(long);
        add_segment(&path, 1, "long-kind", &long_kind.to_string());
        let mut object_kind: Value = serde_json::from_str(&stored_segment("object-kind")).unwrap();
        object_kind["kind"] = serde_json::json!({"secret":MARKER});
        add_segment(&path, 2, "object-kind", &object_kind.to_string());
        let state = test_state();

        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();

        let rows = set_aside_rows(&state);
        assert_eq!(rows.len(), 2, "{rows:?}");
        let long_reason = &rows[0].1;
        assert!(long_reason.contains("line\\n\\\""), "{long_reason}");
        assert!(long_reason.contains("truncated"), "{long_reason}");
        assert!(!long_reason.contains(MARKER), "{long_reason}");
        assert!(rows[1].1.contains("unknown kind object"), "{rows:?}");
        assert!(!rows[1].1.contains(MARKER), "{rows:?}");
    }

    /// Batch facts re-read from a rebuilt store are exact redeliveries, and a
    /// re-read batch fact whose flow changed is a contradiction: quarantined,
    /// with the stored event left as first written.
    #[test]
    fn a_reread_system_one_fact_is_an_exact_redelivery_and_a_changed_flow_quarantines() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        let write_store = |instance: &str, flow_id: &str| {
            if path.exists() {
                std::fs::remove_file(&path).unwrap();
            }
            create_store(&path, instance, 1);
            add_fact(&path, 1, "session-a");
            add_segment(
                &path,
                2,
                "batch-run",
                &system_one_segment("batch-run", |_| {}),
            );
            add_segment(&path, 3, "batch-flow", &flow_segment("batch-flow", flow_id));
        };
        write_store("instance-a", "flow-1");
        let state = test_state();
        drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 100).unwrap();
        let events = stored_events(&state);
        let measurements = stored_measurements(&state);
        assert_eq!(events.len(), 3);

        write_store("instance-b", "flow-1");
        let outcome =
            drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 200).unwrap();
        assert_eq!(outcome.quarantined_redeliveries, 0);
        assert_eq!(stored_events(&state), events);
        assert_eq!(stored_measurements(&state), measurements);
        assert_eq!(count(&state, "rejected_delivery"), 0);
        assert_eq!(count(&state, "redelivery_log"), 0);

        write_store("instance-c", "flow-2");
        let outcome =
            drain_once(&state, &source(&path), BROCA_SOURCE_KEY, PAGE_LIMIT, 300).unwrap();
        assert_eq!(outcome.quarantined_redeliveries, 1);
        assert_eq!(stored_events(&state), events, "the stored flow is kept");
        assert_eq!(stored_measurements(&state), measurements);
        let rejected: Vec<(String, String)> = state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare("SELECT producer_ref,incoming_payload FROM rejected_delivery")
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                    .map_err(|error| error.to_string())?;
                rows.collect::<Result<Vec<_>, _>>()
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(rejected.len(), 1, "{rejected:?}");
        assert_eq!(rejected[0].0, "batch-flow");
        assert!(
            rejected[0].1.contains(r#""flow_ref":"flow-2""#),
            "{}",
            rejected[0].1
        );
        assert_eq!(
            runtime(&state),
            Some((Some("instance-c:1".into()), Some(3), Some(300), 0))
        );
    }

    #[test]
    fn broca_scope_backfill_ignores_preupgrade_rejected_flow() {
        use astrocyte_core::ingest::{record_event_in_tx, DeliveryPath};

        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        let id = "batch-flow";
        let state = test_state();
        let BrocaFact::Event(original, ..) =
            decode_store_row(1, id, &flow_segment(id, "flow-a")).unwrap()
        else {
            panic!("fixture must decode to a System One event");
        };
        // The old reader recorded the event, but did not yet store scope stamps.
        state
            .ordered_write(|tx| {
                record_event_in_tx(tx, &original, 100, DeliveryPath::Read)
                    .map_err(|error| format!("{error:?}"))?;
                Ok(((), true))
            })
            .unwrap();
        let events = stored_events(&state);
        let measurements = stored_measurements(&state);

        // Only the rejected delivery is still available in the export.
        add_segment(&path, 2, id, &flow_segment(id, "flow-b"));
        let reader = source(&path);
        let rejected = drain_once(&state, &reader, BROCA_SOURCE_KEY, PAGE_LIMIT, 200).unwrap();
        assert_eq!(rejected.quarantined_redeliveries, 1);
        assert_eq!(runtime(&state).unwrap().1, Some(2));
        assert_eq!(count(&state, "broca_scope_stamp"), 0);

        let upgraded = source(&path);
        drain_once(&state, &upgraded, BROCA_SOURCE_KEY, PAGE_LIMIT, 300).unwrap();
        upgraded.backfill_scope_stamps(&state).unwrap();
        assert_eq!(count(&state, "broca_scope_stamp"), 0);
        assert_eq!(stored_events(&state), events);
        assert_eq!(stored_measurements(&state), measurements);
        assert_eq!(count(&state, "rejected_delivery"), 1);
        assert_eq!(
            count(&state, "broca_scope_backfill WHERE ordinal=2 AND done=1"),
            1
        );
    }

    #[test]
    fn broca_scope_backfill_requires_every_recorded_attempt_share_to_match() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        let mut body: Value = serde_json::from_str(include_str!(
            "../test-vectors/broca-fact-owners-v1/agent-attempt.json"
        ))
        .unwrap();
        let id = body["fact_id"].as_str().unwrap().to_owned();
        let shares = body["usage_by_model"].as_array_mut().unwrap();
        shares.push(shares[0].clone());
        let BrocaFact::Attempt(original, _) = decode_store_row(1, &id, &body.to_string()).unwrap()
        else {
            panic!("fixture must decode to an attempt");
        };
        let state = test_state();
        state
            .ordered_write(|tx| {
                astrocyte_core::broca::record_attempt_in_tx(tx, &original, 100)
                    .map_err(|error| format!("{error:?}"))?;
                Ok(((), true))
            })
            .unwrap();
        assert_eq!(count(&state, "broca_attempt_detail"), 2);

        body["agent_id"] = "rejected-owner".into();
        body["usage_by_model"][1]["usage"]["input_tokens"] = 999.into();
        add_segment(&path, 2, &id, &body.to_string());
        let reader = source(&path);
        let rejected = drain_once(&state, &reader, BROCA_SOURCE_KEY, PAGE_LIMIT, 200).unwrap();
        assert_eq!(rejected.quarantined_redeliveries, 1);
        assert_eq!(reader.backfill_scope_page(&state, PAGE_LIMIT).unwrap(), 0);
        assert_eq!(count(&state, "broca_scope_stamp"), 0);
        assert_eq!(count(&state, "usage_event"), 2);
        assert_eq!(count(&state, "rejected_delivery"), 1);
    }
}
