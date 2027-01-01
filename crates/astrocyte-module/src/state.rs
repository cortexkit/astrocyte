//! Shared serving state, desired configuration, and public projections.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, RwLock},
    time::{Duration, Instant},
};

use astrocyte_core::{
    capacity::CapacityFreshness, catalog_client::CatalogClient, charge_basis::VaultAnswer,
    clock::due, store::StoreInitError,
};
use cortexkit_store::SqliteStore;
use rusqlite::{Connection, OpenFlags, Transaction};
use serde_json::{json, Value};

use crate::config::{self, AstrocyteConfig};

mod budget;
pub use budget::BudgetHandlerGuard;
mod charge_basis;
mod health_summary;
pub use budget::BudgetLedger;
pub(crate) use charge_basis::{CallDelivery, CallRecordError};
mod read_pool;
use read_pool::ReadPool;
pub(crate) use read_pool::RefresherReads;

#[cfg(any(test, feature = "test-support"))]
use astrocyte_core::store::MIGRATIONS;

enum StateStore {
    /// The production store: one leased writer, two pooled read-only report
    /// connections, and two more read-only connections to the same WAL file, for
    /// the budget and for the refresher.
    /// The store and its readers are boxed because they are much larger than the
    /// test-only variant; the state is built once per process, so the
    /// indirection is free.
    Leased {
        store: Box<SqliteStore>,
        data_folder: Option<PathBuf>,
        readers: Box<ReadPool>,
        budget_reader: Mutex<Connection>,
        refresher_reader: Mutex<Connection>,
    },
    /// A single in-memory connection. An in-memory database cannot be opened
    /// by a second connection, so reads and writes share this one; tests that
    /// need the separate reader build a `Leased` state over a temporary file.
    #[cfg(any(test, feature = "test-support"))]
    Direct(Mutex<Connection>),
}

#[derive(Clone)]
struct SourceRuntime {
    source_key: String,
    last_success_ms: Option<i64>,
}

#[derive(Clone)]
struct ProjectionSnapshot {
    source_runtime: Vec<SourceRuntime>,
    capacity_runtime: Option<CapacityFreshness>,
}

struct DesiredSnapshot {
    config: AstrocyteConfig,
    generation: u64,
    degraded: Option<String>,
    // A cached view can enforce limits but cannot tell a caller to skip checks
    // during an outage. Only this connection's confirmed settings can do that.
    limits: LimitPresence,
}

#[derive(Clone, Copy)]
enum LimitPresence {
    Unknown,
    // On first delivery the settings client may apply a fallback and report
    // Active between a refused view and its final Failed notification.
    Recovering,
    Ordinary,
    MediaOnly,
    None,
}

impl LimitPresence {
    fn for_kind(self, kind: cortexkit_role_budget::Kind) -> bool {
        match self {
            Self::Unknown | Self::Recovering | Self::Ordinary => true,
            Self::MediaOnly => kind == cortexkit_role_budget::Kind::Media,
            Self::None => false,
        }
    }
}

/// What the vault says about its credentials. One lock covers both members, so
/// that no reader sees the ids of one listing with the answers of another.
#[derive(Default)]
struct VaultCredentials {
    /// How each credential is paid, where the vault knows. Until the first
    /// listing after a start, these are the answers saved before it.
    answers: BTreeMap<String, VaultAnswer>,
    /// Every credential in the last listing read since this start.
    listed: Option<BTreeSet<String>>,
}

struct Inner {
    store: StateStore,
    writer: Mutex<()>,
    budget: budget::BudgetState,
    desired: RwLock<DesiredSnapshot>,
    catalog: RwLock<Option<CatalogClient>>,
    charge_basis_cache: crate::charge_basis_cache::ChargeBasisCache,
    catalog_trust: Arc<crate::catalog_trust::Gate>,
    vault: RwLock<VaultCredentials>,
    producer_degraded: RwLock<BTreeMap<String, String>>,
    set_aside_watch: crate::set_aside_watch::SetAsideWatch,
    tick_marks: crate::refresher::harness_drain::TickMarks,
    projection: RwLock<ProjectionSnapshot>,
    projection_degraded: RwLock<Option<String>>,
    undo_import_folder: Mutex<Option<std::path::PathBuf>>,
    undo_import_failure: OnceLock<String>,
    spend_last_attempt_ms: Mutex<Option<i64>>,
    multiplier_plan_refusal: Mutex<Option<String>>,
    multiplier_reopened_days: Mutex<BTreeSet<(String, String)>>,
    crash: tokio::sync::watch::Sender<Option<String>>,
    /// Until when problems that a start can cause don't degrade health.
    starting_until: OnceLock<Instant>,
    /// Last observed store presence per source, kept after an absent store deletes
    /// its runtime row so the change is logged only once.
    source_discovery: Mutex<HashMap<String, bool>>,
    payer_waiting: Mutex<BTreeMap<String, usize>>,
    /// When the last successful read of the payer records began.
    payer_read_at: Mutex<Option<i64>>,
    claude_payer_revision: std::sync::atomic::AtomicU64,
    quota_bus: Arc<crate::quota_events::Control>,
    fleet_client: crate::fleet::FleetClient,
    run_events: crate::run_events::Control,
    job_fact_currency: crate::refresher::attribution_source::JobFactCurrency,
    #[cfg(any(test, feature = "test-support"))]
    catalog_fixture: std::sync::Mutex<Option<std::path::PathBuf>>,
    event_wakes: crate::event_wakes::Control,
    runs_feed: crate::runs_feed::Hub,
    runs_totals: astrocyte_core::execution::read::TotalsCache,
    vault_report: RwLock<serde_json::Value>,
    /// Recent harness steps kept for `usage.cache.steps`. Lock order: this
    /// mutex before either store connection, never the other way round.
    recent_steps: Mutex<crate::recent_steps::RecentSteps>,
    /// The live step feed's subscriptions (`usage.steps.subscribe`).
    step_feed: crate::step_feed::FeedHub,
    /// Test-only clock for the recent-steps memory, whose 24-hour window is
    /// otherwise measured from the wall clock. See `set_recent_steps_now_for_test`.
    #[cfg(test)]
    recent_steps_now: Mutex<Option<i64>>,
    #[cfg(any(test, feature = "test-support"))]
    dispatch_now: OnceLock<i64>,
    /// Test-only hold on the refresher loop's pricing pass, scoped to this
    /// state so a held test never silences the pass of a test running beside
    /// it. See `hold_pricing_pass_for_test` in refresher.rs.
    #[cfg(any(test, feature = "test-support"))]
    pricing_pass_hold: std::sync::atomic::AtomicBool,
    /// Test-only pause for the next served read, whichever connection it runs
    /// on. See `pause_next_read_for_test`.
    #[cfg(any(test, feature = "test-support"))]
    read_pause: Mutex<Option<ReadPause>>,
    /// Test-only count of the times this state's refresher loop has begun
    /// its wait between ticks. See `interval_waits_for_test`.
    #[cfg(test)]
    interval_waits: std::sync::atomic::AtomicU64,
}

#[cfg(any(test, feature = "test-support"))]
type ReadPause = Box<dyn FnOnce(&Connection) + Send>;

#[derive(Clone)]
pub struct SharedState(Arc<Inner>);

/// A state that does not keep the store open.
pub(crate) struct WeakState(std::sync::Weak<Inner>);

impl WeakState {
    pub(crate) fn upgrade(&self) -> Option<SharedState> {
        self.0.upgrade().map(SharedState)
    }
}

struct WriteCrashGuard<'a>(&'a SharedState);

impl Drop for WriteCrashGuard<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // Transaction and writer guards unwind first, rolling back the
            // transaction before the serving owner is told to stop.
            self.0.report_crash("store write panicked".into());
        }
    }
}

/// Why an ordered write, or a read on the reader connection, did not
/// complete. The two causes are kept apart so the caller's own error `E`
/// reaches it unchanged (for a served operation that is its `(code, message)`
/// refusal, whose code clients branch on), while a failure raised by SQLite at
/// BEGIN or COMMIT, by the store wrapper, or by a poisoned lock is carried as
/// its rendered message. Projection maintenance cannot undo a committed write.
/// Nothing is replaced by a stand-in error that names a condition which never
/// happened, and nothing is recovered by re-parsing a rendered message.
enum StoreFailure<E, S = String> {
    Operation(E),
    Store(S),
}

fn sqlite_write_failure<E>(error: rusqlite::Error) -> StoreFailure<E> {
    StoreFailure::Store(format!("store write: {}", describe_sqlite_error(&error)))
}

fn sqlite_read_failure<E>(error: rusqlite::Error) -> StoreFailure<E, StateOpenError> {
    let message = describe_sqlite_error(&error);
    StoreFailure::Store(StateOpenError::sqlite(&error, message).at("store read"))
}

/// What one ordered write committed, and what is still to be done about it.
struct Committed<T> {
    value: T,
    /// Whether the operation reported a change that served state must follow.
    changed: bool,
    /// `None` if the live step feed had nothing to do.
    feed: Option<FeedWrites>,
}

/// What a transaction did for the live step feed.
#[derive(Default)]
struct FeedWrites {
    /// Event keys whose details arrived late. The feed takes them off their queue
    /// in this transaction, and the recent-steps memory needs them after it.
    late: Vec<i64>,
    written: crate::step_feed::Written,
}

/// Bring the live step feed up to date in the transaction that recorded the
/// steps. A failed append can wait for the next commit. If SQLite cannot
/// undo just the feed changes, abort the whole write rather than commit
/// feed rows without their position or consume the source's reading position.
fn append_step_feed(
    tx: &mut Transaction<'_>,
    feed: &crate::step_feed::FeedHub,
    registered: bool,
) -> rusqlite::Result<FeedWrites> {
    let mut writes = FeedWrites::default();
    let appended = match tx.savepoint() {
        Ok(point) => {
            let result = astrocyte_core::cache_diagnostics::pending_late_step_details(&point)
                .and_then(|late| {
                    writes.late = late;
                    feed.append(&point, registered)
                });
            match result {
                Ok(_) => point.commit()?,
                Err(_) => point.finish()?, // Roll back and release, checking both statements.
            }
            result
        }
        Err(error) => Err(error),
    };
    match appended {
        Ok(written) => writes.written = written,
        Err(error) => {
            feed.owe_append();
            tracing::warn!(target: "astrocyte", error = %describe_sqlite_error(&error),
                "live step feed not advanced; the next commit makes up for it");
        }
    }
    Ok(writes)
}

/// Run one ordered write transaction on `conn`: BEGIN, the caller's
/// operation, the live step feed, COMMIT. Tail reads may roll back an unchanged
/// transaction instead. Any error rolls the transaction back when it drops.
fn run_ordered_transaction<T, E>(
    conn: &Connection,
    operation: impl FnOnce(&Transaction<'_>) -> Result<(T, bool), E>,
    skip_unchanged: bool,
    registered: bool,
    feed: &crate::step_feed::FeedHub,
    budget: &budget::BudgetState,
) -> Result<Committed<T>, StoreFailure<E>> {
    #[cfg(test)]
    TRANSACTION_ATTEMPTS.with(|count| count.set(count.get() + 1));
    let budget_write = budget::BudgetWrite::new(budget);
    let mut tx = conn.unchecked_transaction().map_err(sqlite_write_failure)?;
    let discarded = budget::BudgetWrite::discard_leftovers(&tx);
    let before = tx.total_changes();
    let (value, changed) = operation(&tx).map_err(StoreFailure::Operation)?;
    if tx.total_changes() != before
        && crate::run_status::take_writer_marker(&tx).map_err(sqlite_write_failure)?
        && registered
    {
        // Project after the operation has written its ledger calls and payer links.
        astrocyte_core::execution::drain_batch(&tx)
            .map_err(|error| StoreFailure::Store(format!("project executions: {error}")))?;
    }
    if skip_unchanged && tx.total_changes() == before {
        tx.rollback().map_err(sqlite_write_failure)?;
        return Ok(Committed {
            value,
            changed: false,
            feed: None,
        });
    }
    // In this transaction rather than after it: a commit of its own for the feed
    // cost as much as the ledger's, also when it had nothing to add.
    let feed = (changed || feed.owes_append())
        .then(|| append_step_feed(&mut tx, feed, registered))
        .transpose()
        .map_err(sqlite_write_failure)?;
    let prepared = budget_write.prepare(&mut tx, discarded);
    #[cfg(test)]
    budget.pause_mark_settlement_for_test(false);
    tx.commit().map_err(sqlite_write_failure)?;
    #[cfg(test)]
    budget.pause_mark_settlement_for_test(true);
    budget_write.committed(prepared);
    #[cfg(test)]
    TRANSACTION_COMMITS.with(|count| count.set(count.get() + 1));
    Ok(Committed {
        value,
        changed,
        feed,
    })
}

#[cfg(test)]
thread_local! {
    static TRANSACTION_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TRANSACTION_COMMITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn transaction_attempts_for_test() -> usize {
    TRANSACTION_ATTEMPTS.with(std::cell::Cell::get)
}

#[cfg(test)]
pub(crate) fn transaction_commits_for_test() -> usize {
    TRANSACTION_COMMITS.with(std::cell::Cell::get)
}

/// Render a SQLite error with its text and, when SQLite supplied one, its
/// extended result code, so a log line can tell a full disk
/// (`database or disk is full`, code 13) from a busy timeout or a constraint
/// failure.
fn describe_sqlite_error(error: &rusqlite::Error) -> String {
    match error.sqlite_error() {
        Some(sqlite) => format!(
            "{error} (sqlite code {}, {:?})",
            sqlite.extended_code, sqlite.code
        ),
        None => error.to_string(),
    }
}

/// Prepare a freshly opened connection and read the committed desired
/// configuration from it.
fn initialize_and_hydrate(conn: &Connection) -> Result<(AstrocyteConfig, u64), StateOpenError> {
    astrocyte_core::store::initialize_connection(conn).map_err(|error| match error {
        StoreInitError::Sql(error) => StateOpenError::sqlite(&error, describe_sqlite_error(&error)),
        StoreInitError::ForeignKeysDisabled => "foreign key enforcement did not turn on".into(),
    })?;
    budget::install_writer_marker(conn)
        .map_err(|error| StateOpenError::sqlite(&error, describe_sqlite_error(&error)))?;
    crate::run_status::install_writer_marker(conn)
        .map_err(|error| StateOpenError::sqlite(&error, describe_sqlite_error(&error)))?;
    hydrate_config(conn)
}

/// Initial state could not be loaded. Keep SQLite's classification alongside
/// the existing diagnostic text so startup need not parse a rendered error.
#[derive(Debug)]
pub struct StateOpenError {
    message: String,
    damaged: bool,
}

impl StateOpenError {
    pub fn is_damaged(&self) -> bool {
        self.damaged
    }

    fn sqlite(error: &rusqlite::Error, message: String) -> Self {
        Self {
            message,
            damaged: cortexkit_store::sqlite_error_is_damaged(error),
        }
    }

    fn store(error: &cortexkit_store::StoreError) -> Self {
        Self {
            message: error.to_string(),
            damaged: error.is_damaged(),
        }
    }

    fn at(mut self, step: &str) -> Self {
        self.message = format!("{step}: {}", self.message);
        self
    }
}

impl From<rusqlite::Error> for StateOpenError {
    fn from(error: rusqlite::Error) -> Self {
        Self::sqlite(&error, error.to_string())
    }
}

impl From<String> for StateOpenError {
    fn from(message: String) -> Self {
        Self {
            message,
            damaged: false,
        }
    }
}

impl From<&str> for StateOpenError {
    fn from(message: &str) -> Self {
        message.to_owned().into()
    }
}

impl std::fmt::Display for StateOpenError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for StateOpenError {}

/// Open the read-only connection that served reports run on, beside the
/// store's writer connection.
///
/// Called after the store is opened and migrated, so the file exists and is
/// already in WAL mode; WAL is what lets a reader hold a snapshot while the
/// writer commits, so any other journal mode is refused rather than served
/// with reports that would block ingest again. The reader opens the file
/// directly and takes no lease: the lease excludes a second WRITER, and this
/// connection cannot write. It gets the writer's busy timeout, read back from
/// the writer connection so the two cannot drift apart, then applies report-only
/// mapping and page-cache settings. It does not run
/// `initialize_connection`, whose capability probe creates tables and would
/// fail on a read-only connection; foreign-key enforcement is moot for a
/// connection that cannot write.
fn open_reader(store: &SqliteStore) -> Result<Connection, StateOpenError> {
    let mut settings = None;
    store
        .with_conn(|conn| {
            settings = Some(read_writer_settings(conn));
            Ok(())
        })
        .map_err(|error| StateOpenError::store(&error).at("open store reader"))?;
    let (path, busy_timeout_ms) = settings
        .unwrap_or_else(|| Err("the store did not run the settings read".into()))
        .map_err(|error| error.at("open store reader"))?;
    // The writer is opened with rusqlite's default flags (read-write, create,
    // URI, no-mutex). The reader keeps URI and NO_MUTEX (its own Rust mutex
    // serializes it) and swaps read-write and create for READ_ONLY.
    let reader = Connection::open_with_flags(
        &path,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(reader_error)?;
    reader
        .busy_timeout(Duration::from_millis(busy_timeout_ms))
        .map_err(reader_error)?;
    astrocyte_core::report::configure_report_reader(&reader).map_err(reader_error)?;
    Ok(reader)
}

fn reader_error(error: rusqlite::Error) -> StateOpenError {
    StateOpenError::sqlite(&error, describe_sqlite_error(&error)).at("open store reader")
}

/// The writer connection's file path and busy timeout, after checking it is
/// in WAL mode.
fn read_writer_settings(conn: &Connection) -> Result<(String, u64), StateOpenError> {
    let path = conn
        .path()
        .filter(|path| !path.is_empty())
        .ok_or_else(|| "the store has no file path to open a reader on".to_string())?
        .to_string();
    let journal_mode: String = conn
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .map_err(|error| StateOpenError::sqlite(&error, describe_sqlite_error(&error)))?;
    if !journal_mode.eq_ignore_ascii_case("wal") {
        return Err(format!(
            "the store is in journal mode '{journal_mode}', not WAL; a separate reader \
             would block the writer"
        )
        .into());
    }
    let busy_timeout_ms: i64 = conn
        .pragma_query_value(None, "busy_timeout", |row| row.get(0))
        .map_err(|error| StateOpenError::sqlite(&error, describe_sqlite_error(&error)))?;
    let busy_timeout_ms = u64::try_from(busy_timeout_ms.max(0))
        .map_err(|_| "busy timeout does not fit in u64".to_string())?;
    Ok((path, busy_timeout_ms))
}

impl SharedState {
    /// Publish how many transcript calls a reader is holding back while it
    /// waits for their payer rows. Call it only after the recording
    /// transaction commits and the reader has replaced its in-memory queue
    /// with the queue that transaction produced. Readers of THALAMUS's declared
    /// folders publish the sum across all their folders.
    pub(crate) fn set_payer_waiting(&self, reader: &str, count: usize) {
        self.0
            .payer_waiting
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(reader.to_owned(), count);
    }

    pub(crate) fn payer_waiting(&self) -> BTreeMap<String, usize> {
        self.0
            .payer_waiting
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn from_store(store: SqliteStore) -> Result<Self, StateOpenError> {
        // The closure always returns Ok so that `SqliteStore::with_conn` only
        // fails for reasons of its own; the hydration result travels out
        // beside it with its message intact.
        let mut hydrated = None;
        store
            .with_conn(|conn| {
                hydrated = Some(initialize_and_hydrate(conn).and_then(|settings| {
                    budget::consume_close_proof(conn)
                        .map_err(|error| StateOpenError::from(error).at("mark budget running"))?;
                    Ok(settings)
                }));
                Ok(())
            })
            .map_err(|error| StateOpenError::store(&error).at("hydrate state"))?;
        let (config, generation) = hydrated
            .unwrap_or_else(|| Err("the store did not run the hydration".into()))
            .map_err(|error| error.at("hydrate state"))?;
        let reader = open_reader(&store)?;
        let data_folder = reader
            .path()
            .and_then(|path| Path::new(path).parent())
            .map(Path::to_path_buf);
        let readers = Box::new(ReadPool::new([reader, open_reader(&store)?]));
        // Reports can hold both pooled readers. Keep the budget cadence and
        // the refresher independent of how long those reports run.
        let budget_reader = Mutex::new(open_reader(&store)?);
        let refresher_reader = Mutex::new(open_reader(&store)?);
        let state = Self::from_parts(
            StateStore::Leased {
                store: Box::new(store),
                data_folder,
                readers,
                budget_reader,
                refresher_reader,
            },
            config,
            generation,
        );
        state.with_conn_typed(|conn| {
            if let Some(data) = conn
                .path()
                .and_then(|path| std::path::Path::new(path).parent())
            {
                // Do not open the marker or source ledger at start. Even a failed
                // presence check needs the refresher to report the problem.
                if !matches!(crate::restore_check::pending_undo(data), Ok(false)) {
                    *state.0.undo_import_folder.lock().unwrap() = Some(data.to_owned());
                    state.await_undo_spending();
                }
            }
            Ok(())
        })?;
        if let Err(error) = state.with_conn(|conn| state.charge_basis_cache().load(conn)) {
            tracing::warn!(target: "charge_basis", %error, "could not load cached charge-basis facts");
        }
        // Decide new calls with the vault's last answers until its next
        // listing arrives, rather than with none.
        match state.with_conn(astrocyte_core::charge_basis::load_vault_answers) {
            Ok(answers) => state.replace_vault_answers(answers),
            Err(error) => {
                tracing::warn!(target: "charge_basis", %error, "could not load saved vault charge-basis answers");
            }
        }
        state.reload_budget()?;
        state.load_fleet_totals()?;
        state.refresh_projection().map_err(|error| {
            if error.is_damaged() {
                error.at("load health projection")
            } else {
                error
            }
        })?;
        state.advance_recent_steps(&FeedWrites::default());
        Ok(state)
    }

    fn from_parts(store: StateStore, config: AstrocyteConfig, generation: u64) -> Self {
        Self(Arc::new(Inner {
            store,
            writer: Mutex::new(()),
            budget: budget::BudgetState::new(config.spend_limits.configured_timezone()),
            crash: tokio::sync::watch::channel(None).0,
            starting_until: OnceLock::new(),
            undo_import_folder: Mutex::new(None),
            undo_import_failure: OnceLock::new(),
            desired: RwLock::new(DesiredSnapshot {
                config,
                generation,
                degraded: None,
                limits: LimitPresence::Unknown,
            }),
            catalog: RwLock::new(None),
            charge_basis_cache: crate::charge_basis_cache::ChargeBasisCache::default(),
            catalog_trust: Arc::default(),
            vault: RwLock::default(),
            producer_degraded: RwLock::new(BTreeMap::new()),
            set_aside_watch: crate::set_aside_watch::SetAsideWatch::default(),
            tick_marks: crate::refresher::harness_drain::TickMarks::default(),
            projection_degraded: RwLock::new(None),
            spend_last_attempt_ms: Mutex::new(None),
            multiplier_plan_refusal: Mutex::new(None),
            multiplier_reopened_days: Mutex::default(),
            projection: RwLock::new(ProjectionSnapshot {
                source_runtime: Vec::new(),
                capacity_runtime: None,
            }),
            source_discovery: Mutex::new(HashMap::new()),
            payer_waiting: Mutex::new(BTreeMap::new()),
            payer_read_at: Mutex::new(None),
            claude_payer_revision: std::sync::atomic::AtomicU64::new(0),
            quota_bus: Arc::default(),
            fleet_client: crate::fleet::FleetClient::default(),
            run_events: crate::run_events::Control::default(),
            job_fact_currency: crate::refresher::attribution_source::JobFactCurrency::default(),
            #[cfg(any(test, feature = "test-support"))]
            catalog_fixture: std::sync::Mutex::default(),
            event_wakes: crate::event_wakes::Control::default(),
            runs_feed: crate::runs_feed::Hub::default(),
            runs_totals: astrocyte_core::execution::read::TotalsCache::default(),
            vault_report: RwLock::new(
                serde_json::json!({"vault_read_status":{"status":"not_read"}}),
            ),
            recent_steps: Mutex::new(crate::recent_steps::RecentSteps::default()),
            step_feed: crate::step_feed::FeedHub::default(),
            #[cfg(test)]
            recent_steps_now: Mutex::new(None),
            #[cfg(any(test, feature = "test-support"))]
            dispatch_now: OnceLock::new(),
            #[cfg(any(test, feature = "test-support"))]
            pricing_pass_hold: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-support"))]
            read_pause: Mutex::new(None),
            #[cfg(test)]
            interval_waits: std::sync::atomic::AtomicU64::new(0),
        }))
    }

    pub(crate) fn take_undo_import_folder(&self) -> Option<std::path::PathBuf> {
        self.0.undo_import_folder.lock().unwrap().take()
    }

    pub(crate) fn note_undo_import_failure(&self, reason: String) {
        let _ = self.0.undo_import_failure.set(reason);
    }

    /// A served read, run inside one read transaction on a pooled reader.
    ///
    /// Each reader is a separate read-only connection to the same WAL-mode
    /// file. Reads don't acquire the lock that serializes writes and their
    /// post-commit work or the writer's connection mutex. Reports and ingest
    /// commits therefore don't wait on each other. The transaction holds one
    /// snapshot from the first SELECT until `COMMIT`, so
    /// every SELECT in the operation sees the same committed state, and a
    /// commit made meanwhile is seen by the next call. SQLite refuses a write
    /// on this connection.
    ///
    /// The operation's own `(code, message)` refusal is returned unchanged;
    /// only a failure the operation did not produce (SQLite at BEGIN or COMMIT
    /// on the reader, a poisoned lock) is reported under the code `internal`.
    ///
    /// Inside a served read whose caller is gone, the running statement stops
    /// and the result is `abandoned_read::refusal`.
    pub(crate) fn with_read_op<T>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T, (String, String)>,
    ) -> Result<T, (String, String)> {
        let caller_gone = crate::abandoned_read::caller_gone();
        self.with_read_conn_split(caller_gone.as_ref(), operation)
            .map_err(|failure| match failure {
                // The operation reports the interrupted statement as a failure
                // of its own, so the caller's state decides, not the error.
                _ if caller_gone.as_ref().is_some_and(|gone| gone()) => {
                    crate::abandoned_read::refusal()
                }
                StoreFailure::Operation(refusal) => refusal,
                StoreFailure::Store(error) => ("internal".into(), error.to_string()),
            })
    }

    /// Keep the query's refusal and the transaction's SQLite classification
    /// intact. Committing after a damaged-page error can report the same error
    /// again and replace the query's more specific refusal.
    pub(crate) fn with_restore_read(
        &self,
        inspect: impl FnOnce(&Connection) -> Result<(), crate::restore_check::Refusal>,
    ) -> Result<(), crate::restore_check::Refusal> {
        use crate::restore_check::Refusal;

        let caller_gone = crate::abandoned_read::caller_gone();
        self.with_read_conn_split(caller_gone.as_ref(), inspect)
            .map_err(|failure| match failure {
                _ if caller_gone.as_ref().is_some_and(|gone| gone()) => Refusal::HereUnreadable,
                StoreFailure::Operation(reason) => reason,
                StoreFailure::Store(error) if error.is_damaged() => {
                    let data = match &self.0.store {
                        StateStore::Leased { data_folder, .. } => data_folder.as_deref(),
                        #[cfg(any(test, feature = "test-support"))]
                        StateStore::Direct(_) => None,
                    };
                    Refusal::damaged(data)
                }
                StoreFailure::Store(_) => Refusal::HereUnreadable,
            })
    }

    /// Run one read snapshot, keeping operation errors separate from store errors.
    fn with_read_conn_split<T, E>(
        &self,
        caller_gone: Option<&crate::abandoned_read::CallerGone>,
        operation: impl FnOnce(&Connection) -> Result<T, E>,
    ) -> Result<T, StoreFailure<E, StateOpenError>> {
        match &self.0.store {
            StateStore::Leased {
                readers,
                refresher_reader,
                ..
            } => {
                if let Some(mut reader) = read_pool::for_refresher(refresher_reader) {
                    let Some(caller_gone) = caller_gone else {
                        return self.run_read_transaction(&reader, operation);
                    };
                    read_pool::stop_when(&mut reader, caller_gone).map_err(sqlite_read_failure)?;
                    let output = self.run_read_transaction(&reader, operation);
                    read_pool::never_stop(&mut reader).map_err(sqlite_read_failure)?;
                    return output;
                }
                readers
                    .with(caller_gone, |conn| {
                        self.run_read_transaction(conn, operation)
                    })
                    .map_err(sqlite_read_failure)?
                    .unwrap_or_else(|| Err(StoreFailure::Store("the caller is gone".into())))
            }
            #[cfg(any(test, feature = "test-support"))]
            StateStore::Direct(connection) => {
                let mut guard = connection
                    .lock()
                    .map_err(|_| StoreFailure::Store("store mutex poisoned".into()))?;
                if let Some(caller_gone) = caller_gone {
                    read_pool::stop_when(&mut guard, caller_gone).map_err(sqlite_read_failure)?;
                }
                let output = self.run_read_transaction(&guard, operation);
                read_pool::never_stop(&mut guard).map_err(sqlite_read_failure)?;
                output
            }
        }
    }

    fn run_read_transaction<T, E>(
        &self,
        conn: &Connection,
        operation: impl FnOnce(&Connection) -> Result<T, E>,
    ) -> Result<T, StoreFailure<E, StateOpenError>> {
        let tx = conn.unchecked_transaction().map_err(sqlite_read_failure)?;
        #[cfg(any(test, feature = "test-support"))]
        self.run_read_pause(&tx);
        let output = operation(&tx).map_err(StoreFailure::Operation)?;
        tx.commit().map_err(sqlite_read_failure)?;
        Ok(output)
    }

    /// Make the next served read, on either connection, run `pause` first.
    /// A test uses this to hold a report mid-flight at a point of its choosing.
    #[cfg(any(test, feature = "test-support"))]
    pub fn pause_next_read_for_test(&self, pause: impl FnOnce(&Connection) + Send + 'static) {
        *self.0.read_pause.lock().unwrap() = Some(Box::new(pause));
    }

    #[cfg(any(test, feature = "test-support"))]
    fn run_read_pause(&self, conn: &Connection) {
        let pause = self.0.read_pause.lock().unwrap().take();
        if let Some(pause) = pause {
            pause(conn);
        }
    }

    pub fn with_conn<T>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T, String>,
    ) -> Result<T, String> {
        self.with_conn_typed(|conn| operation(conn).map_err(StateOpenError::from))
            .map_err(|error| error.message)
    }

    fn with_conn_typed<T>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T, StateOpenError>,
    ) -> Result<T, StateOpenError> {
        match &self.0.store {
            StateStore::Leased { store, .. } => {
                // The closure always returns Ok so that `SqliteStore::with_conn`
                // only fails for reasons of its own; the operation's result
                // travels out beside it untouched.
                let mut outcome = None;
                store
                    .with_conn(|conn| {
                        #[cfg(any(test, feature = "test-support"))]
                        self.run_read_pause(conn);
                        outcome = Some(operation(conn));
                        Ok(())
                    })
                    .map_err(|error| StateOpenError::store(&error).at("store read"))?;
                outcome.unwrap_or_else(|| Err("store read: the store did not run the read".into()))
            }
            #[cfg(any(test, feature = "test-support"))]
            StateStore::Direct(connection) => connection
                .lock()
                .map_err(|_| "store mutex poisoned".into())
                .and_then(|guard| {
                    self.run_read_pause(&guard);
                    operation(&guard)
                }),
        }
    }

    pub(crate) fn ordered_write<T>(
        &self,
        operation: impl FnOnce(&Transaction<'_>) -> Result<(T, bool), String>,
    ) -> Result<T, String> {
        self.ordered_write_split(operation, false)
            .map_err(|failure| match failure {
                StoreFailure::Operation(error) | StoreFailure::Store(error) => error,
            })
    }

    /// Tail reads can re-emit already recorded events while seeding their in-memory cursor.
    /// Roll back a transaction with no SQLite changes rather than committing an empty drain.
    pub(crate) fn ordered_tail_write<T>(
        &self,
        operation: impl FnOnce(&Transaction<'_>) -> Result<(T, bool), String>,
    ) -> Result<T, String> {
        self.ordered_write_split(operation, true)
            .map_err(|failure| match failure {
                StoreFailure::Operation(error) | StoreFailure::Store(error) => error,
            })
    }

    /// Panic after inserting into a scratch table inside the production write
    /// boundary, so serving tests can observe rollback and process shutdown.
    #[cfg(any(test, feature = "test-support"))]
    pub fn panic_write_for_test(&self) {
        let _: Result<(), String> = self.ordered_write(|tx| {
            tx.execute("INSERT INTO crash_probe VALUES (1)", [])
                .unwrap();
            panic!("injected writer panic");
        });
    }

    /// Panic in a served read to exercise the real route-handler crash boundary.
    #[cfg(any(test, feature = "test-support"))]
    pub fn panic_next_read_for_test(&self) {
        *self.0.read_pause.lock().unwrap() = Some(Box::new(|_| panic!("injected handler panic")));
    }

    /// A served operation's write. The operation's own `(code, message)`
    /// refusal is returned unchanged; only a failure the operation did not
    /// produce (SQLite at BEGIN or COMMIT or the store wrapper) is reported
    /// under the code `internal`. A failed projection refresh is logged,
    /// but the operation's committed result is still returned.
    pub(crate) fn ordered_op_write<T>(
        &self,
        operation: impl FnOnce(&Transaction<'_>) -> Result<(T, bool), (String, String)>,
    ) -> Result<T, (String, String)> {
        self.ordered_write_split(operation, false)
            .map_err(|failure| match failure {
                StoreFailure::Operation(refusal) => refusal,
                StoreFailure::Store(error) => ("internal".into(), error),
            })
    }

    /// Dropping a failed transaction attempts a rollback but cannot report
    /// its failure. Never keep serving with an unfinished write on the one
    /// connection shared by the ledger and the live feed.
    fn check_rollback<T, E>(&self, conn: &Connection, result: Result<T, E>) -> Result<T, E> {
        if result.is_err() && !conn.is_autocommit() {
            self.report_crash("failed store write left a transaction open".into());
        }
        result
    }

    /// The shared body of `ordered_write` and `ordered_op_write`: one
    /// transaction under the writer fence, then a projection refresh when the
    /// operation reports a change. The error keeps the operation's own error
    /// apart from every other failure so each wrapper can report both honestly.
    fn ordered_write_split<T, E>(
        &self,
        operation: impl FnOnce(&Transaction<'_>) -> Result<(T, bool), E>,
        skip_unchanged: bool,
    ) -> Result<T, StoreFailure<E>> {
        let _crash_guard = WriteCrashGuard(self);
        let _writer = self.0.writer.lock().map_err(|_| {
            self.report_crash("store writer fence poisoned".into());
            StoreFailure::Store("store writer fence poisoned".into())
        })?;
        let registered = self.quota_bus().hello_acked();
        let feed = self.step_feed();
        let committed = match &self.0.store {
            StateStore::Leased { store, .. } => {
                // As in `with_conn`: the store wrapper's own error and the
                // transaction's error are reported separately, and neither is
                // swapped for a placeholder.
                let mut outcome = None;
                store
                    .with_conn(|conn| {
                        let committed = run_ordered_transaction(
                            conn,
                            operation,
                            skip_unchanged,
                            registered,
                            feed,
                            &self.0.budget,
                        );
                        if committed.is_ok() {
                            self.0.runs_feed.committed(conn);
                        }
                        if committed.as_ref().is_ok_and(|committed| committed.changed) {
                            crate::bus_publications::publish_watermark_on_connection(self, conn);
                        }
                        outcome = Some(self.check_rollback(conn, committed));
                        Ok(())
                    })
                    .map_err(|error| StoreFailure::Store(format!("store write: {error}")))?;
                outcome.unwrap_or_else(|| {
                    Err(StoreFailure::Store(
                        "store write: the store did not run the transaction".into(),
                    ))
                })?
            }
            #[cfg(any(test, feature = "test-support"))]
            StateStore::Direct(connection) => {
                let guard = connection
                    .lock()
                    .map_err(|_| StoreFailure::Store("store mutex poisoned".into()))?;
                let result = run_ordered_transaction(
                    &guard,
                    operation,
                    skip_unchanged,
                    registered,
                    feed,
                    &self.0.budget,
                );
                let committed = self.check_rollback(&guard, result)?;
                self.0.runs_feed.committed(&guard);
                if committed.changed {
                    crate::bus_publications::publish_watermark_on_connection(self, &guard);
                }
                committed
            }
        };
        if committed.changed {
            self.refresh_projection_or_mark_stale();
        }
        if let Some(feed) = &committed.feed {
            self.advance_recent_steps(feed);
        }
        Ok(committed.value)
    }

    /// Notify the serving owner of a broken internal invariant. Keep the
    /// first cause so simultaneous failures do not obscure the original crash.
    pub fn report_crash(&self, cause: String) {
        self.0.crash.send_if_modified(|current| {
            if current.is_some() {
                false
            } else {
                *current = Some(cause);
                true
            }
        });
    }

    /// The first crash cause, also available while draining an intended stop.
    pub fn crash_cause(&self) -> Option<String> {
        self.0.crash.borrow().clone()
    }

    /// Wait for a crash, including one that happened before serving began.
    pub async fn crashed(&self) -> String {
        let mut crash = self.0.crash.subscribe();
        loop {
            if let Some(cause) = crash.borrow_and_update().clone() {
                return cause;
            }
            crash
                .changed()
                .await
                .expect("shared state owns the crash sender");
        }
    }

    pub fn public_projection(&self) -> PublicProjection {
        PublicProjection(self.clone())
    }
    pub fn desired_config(&self) -> AstrocyteConfig {
        self.0
            .desired
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .config
            .clone()
    }

    /// Stage the launched module's identity for attested consumers, gated by HELLO_ACK.
    pub fn install_quota_bus_access(&self, path: std::path::PathBuf, module_id: String) {
        self.0.quota_bus.install_access(path, module_id);
    }

    /// Release attested consumers only after the daemon accepts this module's HELLO.
    pub fn acknowledge_module_hello(&self) {
        self.confirm_limit_settings(false);
        // A stop can fall between saving settings and retiring a card under
        // those settings. Finish that work before the first verdict or request
        // to Approvals, but after checking the ledger's previous computer.
        self.retire_changed_questions(&self.desired_config().spend_limits, now_ms());
        self.0.quota_bus.acknowledge_hello();
    }

    pub(crate) fn quota_bus(&self) -> &crate::quota_events::Control {
        &self.0.quota_bus
    }

    pub(crate) fn run_events(&self) -> &crate::run_events::Control {
        &self.0.run_events
    }

    /// Whether the Broca lifecycle durable was recently read to its caught-up edge.
    pub fn broca_run_events_current(&self) -> bool {
        self.run_events().is_current_at(tokio::time::Instant::now())
    }

    pub(crate) fn job_fact_currency(
        &self,
    ) -> &crate::refresher::attribution_source::JobFactCurrency {
        &self.0.job_fact_currency
    }

    pub fn job_facts_current(&self) -> bool {
        self.job_fact_currency()
            .is_current_at(tokio::time::Instant::now())
    }

    pub(crate) fn peer_access(&self) -> Option<crate::peer_exchange::PeerAccess> {
        self.0
            .quota_bus
            .has_staged_access()
            .then(|| crate::peer_exchange::PeerAccess::Module(Arc::clone(&self.0.quota_bus)))
    }

    pub(crate) fn fleet_client(&self) -> &crate::fleet::FleetClient {
        &self.0.fleet_client
    }

    pub(crate) fn multiplier_reopened_days(&self) -> &Mutex<BTreeSet<(String, String)>> {
        &self.0.multiplier_reopened_days
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn install_test_catalog_path(&self, path: std::path::PathBuf) {
        *self.0.catalog_fixture.lock().unwrap() = Some(path);
    }

    pub(crate) fn catalog_access(&self) -> Option<crate::peer_exchange::PeerAccess> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(path) = self.0.catalog_fixture.lock().unwrap().clone() {
            return Some(crate::peer_exchange::PeerAccess::Fixture(path));
        }
        self.peer_access()
    }

    pub(crate) fn vault_report(&self) -> serde_json::Value {
        self.0
            .vault_report
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn set_vault_report(&self, report: serde_json::Value) {
        *self
            .0
            .vault_report
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = report;
    }

    pub(crate) fn capacity_poll_ticket(
        &self,
        now_ms: i64,
    ) -> Option<crate::quota_events::PollTicket> {
        let projection = self.0.projection.read().ok();
        self.quota_bus().poll_ticket(
            now_ms,
            projection
                .as_ref()
                .and_then(|p| p.capacity_runtime.as_ref()),
        )
    }

    pub(crate) fn downgrade(&self) -> WeakState {
        WeakState(Arc::downgrade(&self.0))
    }

    /// Whether Model Catalog data may be used now.
    pub(crate) fn catalog_trust(&self) -> &Arc<crate::catalog_trust::Gate> {
        &self.0.catalog_trust
    }

    pub(crate) fn charge_basis_cache(&self) -> &crate::charge_basis_cache::ChargeBasisCache {
        &self.0.charge_basis_cache
    }

    pub fn catalog_client(&self) -> Option<CatalogClient> {
        self.0
            .catalog
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub(crate) fn configure_capacity_runtime(
        &self,
        enabled: bool,
        cadence_ms: i64,
        now_ms: i64,
    ) -> Result<(), String> {
        let desired_generation = i64::try_from(self.desired_generation())
            .map_err(|_| "desired generation exceeds SQLite range".to_string())?;
        self.ordered_write(|tx| {
            if enabled {
                tx.execute(
                    "UPDATE capacity_runtime SET
                       desired_generation=?1,
                       effective_cadence_ms=?2,
                       runtime_variant=CASE WHEN runtime_variant='disabled'
                                            THEN 'configured_unavailable'
                                            ELSE runtime_variant END,
                       changed_at_ms=NULL,
                       enabled_at_ms=CASE WHEN runtime_variant='disabled' THEN ?3
                                          ELSE enabled_at_ms END,
                       detail=CASE WHEN runtime_variant='disabled'
                                   THEN 'no usable poll completed' ELSE detail END
                     WHERE id=1",
                    rusqlite::params![desired_generation, cadence_ms, now_ms],
                )
                .map_err(|error| error.to_string())?;
            } else {
                tx.execute(
                    "UPDATE capacity_runtime SET
                       desired_generation=?1,
                       effective_cadence_ms=?2,
                       runtime_variant='disabled',
                       changed_at_ms=CASE
                         WHEN runtime_variant='disabled' AND effective_cadence_ms=?2
                         THEN changed_at_ms ELSE ?3 END,
                       enabled_at_ms=NULL,
                       last_attempt_ms=NULL,
                       last_success_ms=NULL,
                       degraded_entries=0,
                       detail=NULL
                     WHERE id=1",
                    rusqlite::params![desired_generation, cadence_ms, now_ms],
                )
                .map_err(|error| error.to_string())?;
            }
            Ok(((), true))
        })
    }

    pub(crate) fn install_catalog(&self, catalog: Option<CatalogClient>) -> Result<(), String> {
        if catalog.is_none() {
            self.0.catalog_trust.disconnect();
        }
        *self
            .0
            .catalog
            .write()
            .map_err(|_| "catalog lock poisoned".to_string())? = catalog;
        Ok(())
    }

    /// Whether this state's refresher loop is holding its pricing pass.
    /// Test-only; see `hold_pricing_pass_for_test` in refresher.rs.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn pricing_pass_held(&self) -> bool {
        self.0
            .pricing_pass_hold
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn set_pricing_pass_hold(&self, held: bool) {
        self.0
            .pricing_pass_hold
            .store(held, std::sync::atomic::Ordering::Relaxed);
    }

    /// How many times this state's refresher loop has begun its wait between
    /// ticks. Test-only: a test that must stop the loop during that wait
    /// waits for this to move instead of guessing with a sleep.
    #[cfg(test)]
    pub(crate) fn interval_waits_for_test(&self) -> u64 {
        self.0
            .interval_waits
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn note_interval_wait_for_test(&self) {
        self.0
            .interval_waits
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn desired_generation(&self) -> u64 {
        self.0
            .desired
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .generation
    }
    /// Old rows keep their stored cadence for compatibility, but a serving
    /// process uses the fixed cadence even before it receives a settings view.
    pub(crate) fn use_production_cadence(&self) {
        self.0
            .desired
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .config
            .poll_interval_secs = config::PRODUCTION_POLL_INTERVAL_SECS;
    }
    pub fn publish_desired(&self, config: AstrocyteConfig, generation: u64) {
        // Replace the complete settings publication at once. Even after a
        // panic, readers see a coherent config, generation and degraded state.
        {
            let mut desired = self
                .0
                .desired
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let zone = config.spend_limits.configured_timezone();
            if zone != desired.config.spend_limits.configured_timezone() {
                self.0.budget.update_timezone(zone);
            }
            if desired.config.spend_limits != config.spend_limits {
                self.retire_changed_questions(&config.spend_limits, now_ms());
            }
            *desired = DesiredSnapshot {
                config,
                generation,
                degraded: None,
                limits: match desired.limits {
                    LimitPresence::Recovering => LimitPresence::Recovering,
                    _ => LimitPresence::Unknown,
                },
            };
        }
        self.refresh_projection_or_mark_stale();
        crate::bus_publications::publish_watermark(self);
    }
    /// Only a complete delivery can tell a spender that no limits are set.
    pub fn confirm_limit_settings(&self, complete: bool) {
        let mut desired = self.0.desired.write().unwrap_or_else(|p| p.into_inner());
        if complete && matches!(desired.limits, LimitPresence::Recovering) {
            return;
        }
        let settings = &desired.config.spend_limits;
        desired.limits = if !complete || desired.degraded.is_some() {
            LimitPresence::Unknown
        } else if settings.has_ordinary_limit() {
            LimitPresence::Ordinary
        } else if !settings.media.is_empty() {
            LimitPresence::MediaOnly
        } else {
            LimitPresence::None
        };
    }

    pub(crate) fn mark_config_degraded(&self, message: String) {
        {
            let mut desired = self.0.desired.write().unwrap_or_else(|p| p.into_inner());
            desired.limits = LimitPresence::Recovering;
            desired.degraded = Some(message);
        }
        self.refresh_projection_or_mark_stale();
    }

    /// Health drains can fail before writing anything. Record the attempt
    /// separately from the committed successes that still govern freshness.
    pub(crate) fn note_spend_drain_attempt(&self, at_ms: i64) {
        *self
            .0
            .spend_last_attempt_ms
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(at_ms);
    }

    pub(crate) fn note_multiplier_plan_refusal(&self, reason: Option<String>) {
        *self
            .0
            .multiplier_plan_refusal
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = reason;
    }

    pub(crate) fn mark_producer_degraded(&self, source_key: &str, reason: String) {
        self.0
            .producer_degraded
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(source_key.to_owned(), reason);
    }

    pub(crate) fn clear_producer_degraded(&self, source_key: &str) {
        self.0
            .producer_degraded
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(source_key);
    }

    pub(crate) fn set_aside_watch(&self) -> &crate::set_aside_watch::SetAsideWatch {
        &self.0.set_aside_watch
    }

    pub(crate) fn tick_marks(&self) -> &crate::refresher::harness_drain::TickMarks {
        &self.0.tick_marks
    }

    /// Note that a read of THALAMUS's payer records that began at `at` succeeded.
    /// Kept in memory only: after a restart nobody has looked yet.
    pub(crate) fn note_payer_read(&self, at: i64) {
        *self
            .0
            .payer_read_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(at);
    }

    pub(crate) fn payer_read_at(&self) -> Option<i64> {
        *self
            .0
            .payer_read_at
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn note_claude_payer_rows(&self) {
        self.0
            .claude_payer_revision
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn claude_payer_revision(&self) -> u64 {
        self.0
            .claude_payer_revision
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Returns true when this source's store is first seen or changes presence.
    pub(crate) fn source_discovery_changed(&self, source_key: &str, present: bool) -> bool {
        let mut outcomes = self
            .0
            .source_discovery
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        outcomes.insert(source_key.to_owned(), present) != Some(present)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn producer_degraded_reason(&self, source_key: &str) -> Option<String> {
        self.0
            .producer_degraded
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(source_key)
            .cloned()
    }

    /// Keep health at "ok" for `period` while the histories are read again and
    /// other modules come up. `ck upgrade` waits three minutes for a module to be
    /// healthy and then takes the update back, and a long history on a slow disk
    /// takes longer than that. The problem is still named.
    pub fn begin_start(&self, period: Duration) {
        let _ = self.0.starting_until.set(Instant::now() + period);
    }

    fn is_starting(&self) -> bool {
        self.0
            .starting_until
            .get()
            .is_some_and(|until| Instant::now() < *until)
    }

    fn refresh_projection_or_mark_stale(&self) {
        if let Err(error) = self.refresh_projection() {
            tracing::error!(target: "astrocyte", %error, "health projection refresh failed");
            *self
                .0
                .projection_degraded
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                Some(format!("projection stale: {error}"));
        }
    }

    fn refresh_projection(&self) -> Result<(), StateOpenError> {
        let (source_runtime, capacity_runtime) = self.with_conn_typed(|conn| {
            let mut statement = conn.prepare(
                "SELECT source_key,last_success_ms FROM source_runtime ORDER BY source_key",
            )?;
            let source_runtime = statement
                .query_map([], |row| {
                    Ok(SourceRuntime {
                        source_key: row.get(0)?,
                        last_success_ms: row.get(1)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let capacity_runtime = astrocyte_core::capacity::freshness(conn)?;
            Ok((source_runtime, Some(capacity_runtime)))
        })?;
        *self
            .0
            .projection
            .write()
            .map_err(|_| "projection lock poisoned".to_string())? = ProjectionSnapshot {
            source_runtime,
            capacity_runtime,
        };
        *self
            .0
            .projection_degraded
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
        Ok(())
    }

    /// Fold the steps committed since the last call into the recent-steps
    /// memory, then tell the live step feed's subscribers. Follows the projection
    /// refresh after a commit, under the writer fence on the writer's connection,
    /// and reads only the events recorded since the previous call. A failure is
    /// logged and leaves memory off; `usage.cache.steps` then reads the store.
    fn advance_recent_steps(&self, feed: &FeedWrites) {
        let now_ms = self.recent_steps_now_ms();
        let mut memory = self
            .0
            .recent_steps
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let advanced = self.with_conn(|conn| {
            let advanced = memory
                .advance(conn, &feed.late, now_ms)
                .map_err(|error| describe_sqlite_error(&error));
            if let Err(error) = advanced {
                tracing::warn!(target: "astrocyte", %error,
                    "recent cache steps not advanced; usage.cache.steps reads the store");
            }
            // After memory, so a subscriber told of a step finds it there.
            self.publish_step_feed(conn, feed.written);
            Ok(())
        });
        if let Err(error) = advanced {
            tracing::warn!(target: "astrocyte", %error,
                "cache memory and step feed subscribers not brought up to date after a commit");
        }
    }

    /// Tell `usage.steps.subscribe` subscribers of the feed rows committed since
    /// the last call. Must run only after the commit that holds them: a notice
    /// for a step that then rolled back would announce a row that never existed.
    fn publish_step_feed(&self, conn: &Connection, written: crate::step_feed::Written) {
        if let Err(error) = self.0.step_feed.publish(conn, written) {
            tracing::warn!(target: "astrocyte", error = %describe_sqlite_error(&error),
                "live step feed subscribers not told; the next commit tells them");
        }
    }

    /// The live step feed's subscriptions.
    pub fn step_feed(&self) -> &crate::step_feed::FeedHub {
        &self.0.step_feed
    }

    pub(crate) fn speed(&self) -> &crate::speed::Speed {
        &self.0.step_feed.speed
    }

    pub(crate) fn event_wakes(&self) -> &crate::event_wakes::Control {
        &self.0.event_wakes
    }

    pub(crate) fn open_runs_watch(
        &self,
    ) -> Result<tokio::sync::watch::Receiver<crate::runs_feed::Notice>, String> {
        self.with_conn(|conn| self.0.runs_feed.open(conn))
    }

    pub(crate) fn runs_totals(&self) -> &astrocyte_core::execution::read::TotalsCache {
        &self.0.runs_totals
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn runs_subscriptions_for_test(&self) -> usize {
        self.0.runs_feed.subscribers()
    }

    pub(crate) fn bus_publications(&self) -> &crate::bus_publications::Control {
        &self.0.step_feed.publications
    }

    /// Append a step a runner announced on the bus to the live step feed,
    /// under the writer fence on the writer's connection, then tell
    /// subscribers. Feed rows only: nothing is written to the ledger.
    pub(crate) fn publish_runner_step(
        &self,
        step: &astrocyte_core::step_feed::RunnerStep,
    ) -> Result<astrocyte_core::step_feed::RunnerAppend, String> {
        let _crash_guard = WriteCrashGuard(self);
        let _writer = self.0.writer.lock().map_err(|_| {
            self.report_crash("store writer fence poisoned".into());
            "store writer fence poisoned".to_string()
        })?;
        self.with_conn(|conn| {
            self.check_rollback(conn, self.0.step_feed.publish_runner(conn, step))
                .map_err(|error| describe_sqlite_error(&error))
        })
    }

    /// Fill the recent-steps memory from the store: the sessions active in
    /// the last 24 hours, their newest steps each. Bounded by the memory's
    /// own limits. The refresher calls it once, before its first tick. A failure
    /// is logged; the store then serves every request. The last hour's output
    /// speed is filled from the store right after it. Once `stop` is set, the
    /// running statement ends and neither is loaded.
    ///
    /// Steps are committed and requests are served meanwhile, and neither waits:
    /// the snapshot is read into a memory of its own, and only taking that over
    /// locks the shared one. It is taken over on the writer's connection, where
    /// nothing can commit until it is done, together with every step recorded
    /// after the snapshot.
    pub(crate) fn load_recent_steps(&self, stop: &Arc<std::sync::atomic::AtomicBool>) {
        use crate::recent_steps::RecentSteps;

        let now_ms = self.recent_steps_now_ms();
        let started = Instant::now();
        let stopping: crate::abandoned_read::CallerGone = {
            let stop = Arc::clone(stop);
            Arc::new(move || stop.load(std::sync::atomic::Ordering::Relaxed))
        };
        let read_failure = |failure: StoreFailure<_, StateOpenError>| match failure {
            StoreFailure::Operation(error) => describe_sqlite_error(&error),
            StoreFailure::Store(error) => error.message,
        };
        let memory = || {
            self.0
                .recent_steps
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        };
        memory().begin_load();
        let loaded = self
            .with_read_conn_split(Some(&stopping), |conn| RecentSteps::read(conn, now_ms))
            .map_err(read_failure)
            .and_then(|loaded| {
                // First, so that a request for the memory doesn't wait for a write
                // that is still running.
                let _writer = self
                    .0
                    .writer
                    .lock()
                    .map_err(|_| "store writer fence poisoned".to_string())?;
                let mut memory = memory();
                self.with_conn(|conn| {
                    memory
                        .finish_load(loaded, conn, now_ms)
                        .map_err(|error| describe_sqlite_error(&error))
                })
            });
        match loaded {
            Ok(()) => tracing::info!(target: "astrocyte",
                elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "recent cache steps loaded"),
            Err(error) => {
                *memory() = RecentSteps::default();
                if !stopping() {
                    tracing::warn!(target: "astrocyte", %error,
                        "recent cache steps not loaded; usage.cache.steps reads the store");
                }
            }
        }
        if stopping() {
            return;
        }
        let loaded = self
            .with_read_conn_split(Some(&stopping), |conn| self.speed().load(conn))
            .map_err(read_failure);
        if let Some(error) = loaded.err().filter(|_| !stopping()) {
            tracing::warn!(target: "astrocyte", %error,
                "last hour's output speed not loaded; it counts from now on");
        }
    }

    #[cfg(test)]
    pub(crate) fn rebuild_recent_steps(&self) {
        self.load_recent_steps(&Arc::default());
    }

    /// `usage.cache.steps` from memory, or `None` when the store must answer.
    pub(crate) fn recent_steps_answer(
        &self,
        query: &astrocyte_core::cache_diagnostics::StepsQuery,
    ) -> Option<astrocyte_core::cache_diagnostics::StepsReply> {
        self.0
            .recent_steps
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .answer(query)
    }

    #[cfg(test)]
    pub(crate) fn with_recent_steps_for_test<T>(
        &self,
        read: impl FnOnce(&crate::recent_steps::RecentSteps) -> T,
    ) -> T {
        read(&self.0.recent_steps.lock().unwrap())
    }

    /// Measure the recent-steps window from `now_ms` instead of the wall
    /// clock, so a test can use fixed step times.
    #[cfg(test)]
    pub(crate) fn set_recent_steps_now_for_test(&self, now_ms: i64) {
        *self.0.recent_steps_now.lock().unwrap() = Some(now_ms);
    }

    fn recent_steps_now_ms(&self) -> i64 {
        #[cfg(test)]
        if let Some(now_ms) = *self.0.recent_steps_now.lock().unwrap() {
            return now_ms;
        }
        now_ms()
    }

    /// Pin the operation clock for samples taken on a real serving connection.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_dispatch_now_for_test(&self, now: i64) {
        self.0.dispatch_now.set(now).unwrap();
    }

    pub(crate) fn dispatch_now_ms(&self) -> i64 {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(&now) = self.0.dispatch_now.get() {
            return now;
        }
        now_ms()
    }
}

pub struct PublicProjection(SharedState);

#[derive(Debug)]
pub struct Health {
    pub status: SpendHealth,
    pub degraded_reason: Option<String>,
    /// The same problem in one sentence for a person.
    pub summary: Option<String>,
    pub causes: Option<cortexkit_causes::Causes>,
    pub capacity_runtime: Value,
    pub spend_last_attempt_ms: Option<i64>,
    pub multiplier_plan_refusal: Option<String>,
    /// Why pricing waits for the Model Catalog's trust, and since when.
    pub catalog_trust: Option<Value>,
}

/// PublicProjection::health distinguishes healthy spend ingestion from
/// degraded configuration, projection or source freshness. Fatal failures stop
/// serving rather than adding a third health state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpendHealth {
    Ok,
    Degraded,
}

impl SpendHealth {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Degraded => "degraded",
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl PartialEq<&str> for SpendHealth {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PublicProjection {
    pub(crate) fn report(
        &self,
        request: &astrocyte_core::report::ReportRequest,
        now_ms: i64,
    ) -> Result<Value, (String, String)> {
        // A refusal (an unknown grouping or grain) keeps its own code, as the
        // other served reports do; only a store failure is `internal`.
        let zone = self.0.allowance_time_zone().zone();
        self.0.with_read_op(|conn| {
            astrocyte_core::report::spend_report_in_zone(conn, request, now_ms, zone)
                .map(|value| json!(value))
                .map_err(crate::ops::map_report_error)
        })
    }
    pub fn health(&self, now_ms: i64) -> Health {
        // Both locks are read THROUGH poison. A poisoned lock means a writer
        // panicked; the projection is an immutable snapshot swapped whole, so
        // the value under a poisoned lock is still the last coherent one.
        // Reading it as `None` was fail-open: no projection meant "not cold",
        // no degraded value meant "not degraded", and the health of a daemon
        // whose writer had just panicked read `ok`.
        let projection = self
            .0
             .0
            .projection
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Ingest freshness is a claim about RECENCY: did a drain succeed within
        // the staleness horizon. It is not a claim about how much remains.
        // `pending_unknown` is the producer-count disclosure (broca supplies no
        // pending count, so it is set whenever the cursor trails high water) and
        // reading it here would mark a daemon degraded for the entire duration
        // of a backfill it is performing correctly, then flip it back every
        // time the producer writes a fact between two ticks. Use the last
        // successful drain time to distinguish a source that has never been
        // read from one that has become stale. File readers track neither a
        // producer identity nor event ordering, so freshness cannot require
        // those coordinates.
        let desired = self
            .0
             .0
            .desired
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let horizon_ms = i64::try_from(desired.config.poll_interval_secs)
            .unwrap_or(i64::MAX)
            .saturating_mul(1_000)
            .saturating_mul(4);
        let wakes = &self.0 .0.event_wakes;
        let late_sources = projection
            .source_runtime
            .iter()
            .filter(|source| {
                let horizon_ms = wakes
                    .freshness_horizon_ms(&source.source_key)
                    .unwrap_or(horizon_ms);
                // The horizon itself is still in time, so an age has to pass it.
                due(source.last_success_ms, horizon_ms.saturating_add(1), now_ms)
            })
            .map(|source| source.source_key.as_str())
            .collect::<Vec<_>>();
        let cold = !late_sources.is_empty();
        let (summary, causes, fails_work) = self.problem(&desired, late_sources, now_ms);
        let degraded_reason = desired
            .degraded
            .clone()
            .or_else(|| {
                self.0
                     .0
                    .projection_degraded
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .clone()
            })
            .or_else(|| {
                self.0
                     .0
                    .producer_degraded
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .iter()
                    .next()
                    .map(|(source, reason)| format!("producer {source} degraded: {reason}"))
            })
            .or_else(|| cold.then_some("ingest_freshness_unavailable".into()));
        let degraded_reason = match (degraded_reason, self.0 .0.budget.detail()) {
            (Some(other), Some(budget)) => Some(format!("{other}; {budget}")),
            (other, budget) => other.or(budget),
        };
        let degraded_reason = if self
            .0
            .fleet_sync_degraded(&desired.config.spend_limits, now_ms)
        {
            const UNSYNCED: &str = "spend_totals_unsynced";
            Some(
                degraded_reason
                    .map_or_else(|| UNSYNCED.into(), |reason| format!("{reason}; {UNSYNCED}")),
            )
        } else {
            degraded_reason
        };
        // Last, because it is whole sentences and the others are fragments.
        let unread = self.0.set_aside_watch().degraded_reason(now_ms);
        let degraded_reason = match (degraded_reason, unread) {
            (Some(other), Some(unread)) => Some(format!("{other}; {unread}")),
            (other, unread) => other.or(unread),
        };
        let degraded_reason = match (degraded_reason, self.0 .0.undo_import_failure.get()) {
            (Some(other), Some(undo)) => Some(format!("{other}; {undo}")),
            (None, Some(undo)) => Some(undo.clone()),
            (other, None) => other,
        };
        Health {
            status: if fails_work || (degraded_reason.is_some() && !self.0.is_starting()) {
                SpendHealth::Degraded
            } else {
                SpendHealth::Ok
            },
            degraded_reason,
            summary,
            causes,
            capacity_runtime: projection
                .capacity_runtime
                .as_ref()
                .map(|freshness| {
                    let horizon_ms = freshness.horizon_ms();
                    json!({
                        "runtimeVariant": freshness.runtime_variant,
                        "changedAtMs": freshness.changed_at_ms,
                        "enabledAtMs": freshness.enabled_at_ms,
                        "lastAttemptMs": freshness.last_attempt_ms,
                        "lastSuccessMs": freshness.last_success_ms,
                        "degradedEntries": freshness.degraded_entries,
                        "detail": freshness.detail,
                        "effectiveHorizonMs": horizon_ms,
                        "stale": astrocyte_core::capacity::is_stale(freshness, now_ms, horizon_ms),
                    })
                })
                .unwrap_or_else(|| json!({})),
            spend_last_attempt_ms: self
                .0
                 .0
                .spend_last_attempt_ms
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .or_else(|| {
                    projection
                        .source_runtime
                        .iter()
                        .filter_map(|source| source.last_success_ms)
                        .max()
                }),
            multiplier_plan_refusal: self
                .0
                 .0
                .multiplier_plan_refusal
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone(),
            catalog_trust: self.0.catalog_trust().report(),
        }
    }

    /// The sentence for a person, and whether the problem keeps the module from
    /// doing its work.
    fn problem(
        &self,
        desired: &DesiredSnapshot,
        late_sources: Vec<&str>,
        now_ms: i64,
    ) -> (Option<String>, Option<cortexkit_causes::Causes>, bool) {
        let state = &self.0;
        let failed = state
            .0
            .producer_degraded
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut reasons = health_summary::Reasons {
            records_unreadable: state
                .0
                .projection_degraded
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_some(),
            settings_refused: desired.degraded.is_some(),
            stopped_without_peers: state.fleet_sync_degraded(&desired.config.spend_limits, now_ms),
            peer_unreadable: state.fleet_record_unreadable(now_ms),
            unread: state.set_aside_watch().unread_sources(now_ms),
            failed_sources: failed.keys().map(String::as_str).collect(),
            late_sources,
            ..Default::default()
        };
        state.0.budget.name_problems(&mut reasons);
        (
            health_summary::sentence(&reasons),
            reasons.causes(),
            reasons.fails_work(),
        )
    }
}

/// System-clock milliseconds, saturating at the store's range and retaining
/// epoch zero for a clock before the Unix epoch.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn hydrate_config(conn: &Connection) -> Result<(AstrocyteConfig, u64), StateOpenError> {
    let (generation, poll_interval_secs, ingest_column, canonical_bytes):
        (i64, i64, Option<String>, Vec<u8>) = conn
        .query_row(
            "SELECT generation,poll_interval_secs,harness_ingest,canonical_bytes FROM desired_config WHERE id=1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
    let poll_interval_secs = u64::try_from(poll_interval_secs)
        .map_err(|error| format!("invalid stored poll interval: {error}"))?;
    if generation == 0 {
        return Ok((config::default_desired().config, 0));
    }
    let harness_ingest = config::decode_harness_ingest_column(ingest_column.as_deref())
        .map_err(|error| error.to_string())?;
    let spend_limits = config::decode_stored_optional_settings(&canonical_bytes)
        .map_err(|error| format!("invalid stored optional settings: {error}"))?;
    let validated = config::canonicalize(AstrocyteConfig {
        poll_interval_secs,
        harness_ingest,
        spend_limits,
    })
    .map_err(|error| error.to_string())?;
    Ok((
        validated.config,
        u64::try_from(generation).map_err(|_| "negative desired generation".to_string())?,
    ))
}

#[cfg(any(test, feature = "test-support"))]
pub fn test_state() -> SharedState {
    use rusqlite::backup::{Backup, StepResult};

    // Running all migrations takes longer than most tests, so they run once per
    // process and every caller gets its own copy of the result.
    static MIGRATED: OnceLock<Mutex<Connection>> = OnceLock::new();
    let migrated = MIGRATED.get_or_init(|| {
        let conn = Connection::open_in_memory().unwrap();
        astrocyte_core::store::initialize_connection(&conn).unwrap();
        for migration in MIGRATIONS {
            conn.execute_batch(migration.statements).unwrap();
        }
        Mutex::new(conn)
    });
    let mut conn = Connection::open_in_memory().unwrap();
    let copied = Backup::new(&migrated.lock().unwrap(), &mut conn)
        .unwrap()
        .step(-1)
        .unwrap();
    assert_eq!(copied, StepResult::Done);
    astrocyte_core::store::initialize_connection(&conn).unwrap();
    budget::install_writer_marker(&conn).unwrap();
    crate::run_status::install_writer_marker(&conn).unwrap();
    let state = SharedState::from_parts(
        StateStore::Direct(Mutex::new(conn)),
        config::default_desired().config,
        0,
    );
    state.refresh_projection().unwrap();
    state.advance_recent_steps(&FeedWrites::default());
    state
}

/// Direct access for SQLite hooks that need a mutable connection.
#[cfg(test)]
impl SharedState {
    pub(crate) fn test_writer(&self) -> std::sync::MutexGuard<'_, Connection> {
        let StateStore::Direct(connection) = &self.0.store else {
            panic!("expected an in-memory test state");
        };
        connection.lock().unwrap()
    }
}

/// Tells whether a read of a [`test_state`] uses one table.
#[cfg(test)]
pub(crate) struct TableReads {
    state: SharedState,
    seen: Arc<std::sync::atomic::AtomicBool>,
}

#[cfg(test)]
impl TableReads {
    pub(crate) fn watch(state: &SharedState, table: &'static str) -> Self {
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        use std::sync::atomic::{AtomicBool, Ordering};

        let seen = Arc::new(AtomicBool::new(false));
        let reads = Arc::clone(&seen);
        state.test_writer()
            .authorizer(Some(move |context: AuthContext<'_>| {
                if matches!(context.action, AuthAction::Read { table_name, .. } if table_name == table)
                {
                    reads.store(true, Ordering::SeqCst);
                }
                Authorization::Allow
            }))
            .unwrap();
        Self {
            state: state.clone(),
            seen,
        }
    }

    /// Run `read` and return whether it used the table, with its result.
    pub(crate) fn during<T>(&self, read: impl FnOnce() -> T) -> (bool, T) {
        use std::sync::atomic::Ordering;

        // SQLite asks only while it prepares a statement, so a cached one
        // would read the table unseen.
        self.state
            .with_conn(|conn| {
                conn.flush_prepared_statement_cache();
                Ok(())
            })
            .unwrap();
        self.seen.store(false, Ordering::SeqCst);
        let value = read();
        (self.seen.load(Ordering::SeqCst), value)
    }
}

/// What was decided at intake about how each call is billed (per use, covered by
/// a plan, or unknown), in the order the calls were recorded.
#[cfg(any(test, feature = "test-support"))]
pub fn charge_basis_decisions(state: &SharedState) -> serde_json::Value {
    let rows: Vec<serde_json::Value> = state
        .with_conn(|conn| {
            conn.prepare(
                "SELECT e.producer,e.provider,d.sign_in_method,d.producer_basis,d.decided_basis,
                        d.source
                 FROM charge_basis_decision d JOIN usage_event e USING(event_key)
                 ORDER BY event_key",
            )
            .and_then(|mut statement| {
                let rows = statement.query_map([], |row| {
                    Ok(serde_json::json!({
                        "producer": row.get::<_, String>(0)?,
                        "provider": row.get::<_, Option<String>>(1)?,
                        "sign_in_method": row.get::<_, String>(2)?,
                        "producer_basis": row.get::<_, String>(3)?,
                        "decided_basis": row.get::<_, String>(4)?,
                        "source": row.get::<_, String>(5)?,
                    }))
                })?;
                rows.collect()
            })
            .map_err(|error| error.to_string())
        })
        .unwrap();
    serde_json::Value::Array(rows)
}

/// A state over a real leased, migrated store in `directory`: the arm
/// production runs, with its separate reader connection. Tests that need two
/// connections to one database use this, since `test_state`'s in-memory
/// database cannot be opened twice.
#[cfg(any(test, feature = "test-support"))]
pub fn leased_test_state(directory: &tempfile::TempDir) -> SharedState {
    use astrocyte_core::store::storage_descriptor_at_store;
    use cortexkit_store::open_sqlite;
    let open = |path: &std::path::Path| {
        let store = open_sqlite(&storage_descriptor_at_store(&path.to_string_lossy())).unwrap();
        astrocyte_core::store::migrate_store(&store).unwrap();
        store
    };
    let path = directory.path().join("ledger.db");
    // A test that restarts the Tracker opens the same store a second time.
    if !path.exists() {
        // As in `test_state`, the migrations run once per process. The last
        // connection that closes a store leaves all of it in the one file.
        static MIGRATED: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();
        let migrated = MIGRATED.get_or_init(|| {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("ledger.db");
            drop(open(&path));
            assert!(!directory.path().join("ledger.db-wal").exists());
            std::fs::read(path).unwrap()
        });
        // The store library creates the file, so that its permissions are right.
        drop(open_sqlite(&storage_descriptor_at_store(&path.to_string_lossy())).unwrap());
        std::fs::write(&path, migrated).unwrap();
    }
    let state = SharedState::from_store(open(&path)).unwrap();
    assert!(matches!(state.0.store, StateStore::Leased { .. }));
    state
}

#[cfg(test)]
mod report_reader_tests {
    use super::*;

    #[test]
    fn leased_writer_batches_wal_checkpoints_without_reducing_durability() {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        state
            .with_conn(|writer| {
                let pragma = |name| {
                    writer
                        .pragma_query_value(None, name, |row| row.get::<_, i64>(0))
                        .unwrap()
                };
                assert_eq!(pragma("wal_autocheckpoint"), 16_000);
                assert_eq!(pragma("journal_size_limit"), 64 * 1024 * 1024);
                assert_eq!(pragma("synchronous"), 2, "the writer must stay at FULL");
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn leased_writer_reuses_wal_after_a_long_reader_releases_its_snapshot() {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        let wal = directory.path().join("ledger.db-wal");
        let size = || std::fs::metadata(&wal).unwrap().len();
        let write = |sql| {
            state
                .ordered_write(|tx| {
                    tx.execute(sql, []).map_err(|error| error.to_string())?;
                    Ok(((), false))
                })
                .unwrap();
        };
        write("CREATE TABLE wal_test (data BLOB)");
        let count = |conn: &Connection| {
            conn.query_row("SELECT count(*) FROM wal_test", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
        };
        const LIMIT: u64 = 64 * 1024 * 1024;
        state
            .with_read_op(|reader| {
                assert_eq!(count(reader), 0);
                write("INSERT INTO wal_test VALUES (zeroblob(67*1024*1024))");
                assert!(
                    size() > LIMIT,
                    "the pinned snapshot prevents recycling the WAL"
                );
                assert_eq!(count(reader), 0);
                Ok(())
            })
            .unwrap();
        // The first commit can now finish the automatic checkpoint; the next
        // restarts the WAL and applies the retained file size limit.
        write("INSERT INTO wal_test VALUES (x'01')");
        write("INSERT INTO wal_test VALUES (x'02')");
        assert!(
            size() <= LIMIT,
            "a recycled WAL obeys the configured size limit"
        );
        drop(state);

        let offline = Connection::open_with_flags(
            directory.path().join("ledger.db"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        assert_eq!(count(&offline), 3);
        assert_eq!(
            offline
                .pragma_query_value(None, "quick_check", |row| row.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
    }

    #[test]
    fn leased_report_reader_has_effective_mapping_and_cache_without_tuning_writer() {
        let directory = tempfile::tempdir().unwrap();
        let state = leased_test_state(&directory);
        let StateStore::Leased { store, readers, .. } = &state.0.store else {
            panic!("leased fixture must use the production reader");
        };
        let assert_reader_settings = |reader: &Connection| {
            let mmap: i64 = reader
                .pragma_query_value(None, "mmap_size", |row| row.get(0))
                .unwrap();
            let cache: i64 = reader
                .pragma_query_value(None, "cache_size", |row| row.get(0))
                .unwrap();
            assert_eq!(mmap, astrocyte_core::report::REPORT_MMAP_BYTES);
            assert_eq!(cache, astrocyte_core::report::REPORT_CACHE_KIB);
            assert!(reader
                .execute("CREATE TABLE must_be_read_only (id INTEGER)", [])
                .is_err());
        };
        let checked = readers
            .with(None, |first| {
                assert_reader_settings(first);
                readers.with(None, assert_reader_settings).unwrap()
            })
            .unwrap();
        assert_eq!(checked, Some(Some(())));
        store
            .with_conn(|writer| {
                let writer_cache: i64 =
                    writer.pragma_query_value(None, "cache_size", |row| row.get(0))?;
                assert_ne!(writer_cache, astrocyte_core::report::REPORT_CACHE_KIB);
                let writer_mmap: i64 =
                    writer.pragma_query_value(None, "mmap_size", |row| row.get(0))?;
                assert_eq!(writer_mmap, 0);
                Ok(())
            })
            .unwrap();
    }
}

#[cfg(test)]
mod health_tests {
    use super::*;

    #[test]
    fn poisoned_desired_lock_can_publish_a_complete_generation() {
        let state = test_state();
        state.mark_config_degraded("invalid startup config".into());
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = state.0.desired.write().unwrap();
            panic!("injected publication panic");
        }));
        let mut config = config::default_desired().config;
        config.poll_interval_secs = 3;
        state.publish_desired(config, 7);

        assert_eq!(state.desired_config().poll_interval_secs, 3);
        assert_eq!(state.desired_generation(), 7);
        assert_ne!(
            state
                .public_projection()
                .health(0)
                .degraded_reason
                .as_deref(),
            Some("invalid startup config")
        );
    }

    /// Drives a sequence-bearing `source_runtime` row through the states the
    /// health arm must tell apart. The fixture writes the complete sequence axis
    /// because the CHECK rejects partial lineage and ordinal coordinates.
    fn drain_broca(state: &SharedState, last_success_ms: i64, consumed: i64, high_water: i64) {
        state
            .ordered_write(|tx| {
                tx.execute(
                    "UPDATE source_runtime SET lineage='inst:1',
                     consumed_ordinal=?1, high_water_ordinal=?2, last_success_ms=?3,
                     pending_known=0, pending_unknown=?4 WHERE source_key='broca'",
                    rusqlite::params![
                        consumed,
                        high_water,
                        last_success_ms,
                        (consumed != high_water) as i64
                    ],
                )
                .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
    }

    #[test]
    fn never_drained_source_is_degraded() {
        let state = test_state();
        let health = state.public_projection().health(10_000);
        assert_eq!(health.status, "degraded");
        assert_eq!(
            health.degraded_reason.as_deref(),
            Some("ingest_freshness_unavailable")
        );
    }

    /// A writer that panicked while holding the projection lock leaves it
    /// poisoned. Reading the poison as "no projection" made `cold` false and
    /// health `ok` -- the daemon read healthiest at the exact moment its
    /// writer had died. The value under the poison is the last coherent
    /// snapshot, so health reads through it and still reports the cold source.
    #[test]
    fn poisoned_projection_lock_does_not_read_as_healthy() {
        let state = test_state();
        let lock = std::sync::Arc::clone(&state.0);
        let _ = std::thread::spawn(move || {
            let _guard = lock.projection.write().unwrap();
            panic!("writer dies holding the lock");
        })
        .join();
        assert!(
            state.0.projection.is_poisoned(),
            "fixture must poison the lock"
        );
        let health = state.public_projection().health(10_000);
        assert_eq!(health.status, "degraded");
        assert_eq!(
            health.degraded_reason.as_deref(),
            Some("ingest_freshness_unavailable")
        );
    }

    /// The production defect: a daemon mid-backfill has a recent success and a
    /// cursor far below high water. That is a healthy daemon doing its job, and
    /// the count it cannot state belongs on the report, not on health.
    #[test]
    fn recent_success_trailing_high_water_is_ok_not_degraded() {
        let state = test_state();
        drain_broca(&state, 9_000, 4_352, 112_645);
        let health = state.public_projection().health(10_000);
        assert_eq!(health.status, "ok", "{:?}", health.degraded_reason);
        assert_eq!(health.degraded_reason, None);
    }

    #[test]
    fn config_publication_marks_a_retained_projection_stale() {
        let state = test_state();
        drain_broca(&state, 9_000, 5, 5);
        assert_eq!(state.public_projection().health(10_000).status, "ok");
        // Hide the runtime table only for the publication that must retain
        // the previous snapshot. Restore it to verify that refresh recovers.
        let rename = |sql| {
            state
                .with_conn(|conn| conn.execute_batch(sql).map_err(|error| error.to_string()))
                .unwrap();
        };
        rename("ALTER TABLE source_runtime RENAME TO hidden_runtime");
        let config = state.desired_config();
        state.publish_desired(config.clone(), 7);
        assert_eq!(state.desired_generation(), 7);
        let health = state.public_projection().health(10_000);
        assert_eq!(health.spend_last_attempt_ms, Some(9_000));
        assert_eq!(health.status, "degraded");
        assert!(health
            .degraded_reason
            .unwrap()
            .starts_with("projection stale:"));

        rename("ALTER TABLE hidden_runtime RENAME TO source_runtime");
        state.publish_desired(config, 8);
        assert_eq!(state.public_projection().health(10_000).status, "ok");
    }

    #[test]
    fn recent_no_sequence_success_is_ok_not_degraded() {
        let state = test_state();
        state
            .ordered_write(|tx| {
                tx.execute(
                    "UPDATE source_runtime SET lineage=NULL,consumed_ordinal=NULL,
                     high_water_ordinal=NULL,last_success_ms=9000,
                     pending_known=0,pending_unknown=0 WHERE source_key='broca'",
                    [],
                )
                .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();

        let health = state.public_projection().health(10_000);
        assert_eq!(health.status, "ok", "{:?}", health.degraded_reason);
        assert_eq!(health.degraded_reason, None);
    }

    /// With a 30-second tick the freshness horizon is two minutes. A success
    /// at the boundary is fresh; one millisecond past it is stale.
    #[test]
    fn success_older_than_the_horizon_is_degraded_and_inside_is_not() {
        let state = test_state();
        let horizon_ms = 120_000;
        drain_broca(&state, 0, 5, 5);
        assert_eq!(state.public_projection().health(horizon_ms).status, "ok");
        assert_eq!(
            state.public_projection().health(horizon_ms + 1).status,
            "degraded"
        );
    }

    #[test]
    fn a_success_dated_after_now_is_late_like_an_old_one() {
        let state = test_state();
        drain_broca(&state, 500_000, 5, 5);
        assert_eq!(state.public_projection().health(500_000).status, "ok");
        assert_eq!(state.public_projection().health(499_999).status, "degraded");
    }

    /// While Colliculus's bus consumer is pulling, its feed is read only on a bus
    /// wake or at the 10-minute backstop, so the ordinary four-interval horizon
    /// would call a quiet, healthy feed stale. Attached, it gets two backstops
    /// (20 minutes); detached, it is polled every tick and keeps the ordinary
    /// horizon.
    #[test]
    fn attached_wake_driven_source_is_fresh_for_two_backstops() {
        use crate::event_wakes::Source;
        let state = test_state();
        state
            .ordered_write(|tx| {
                tx.execute(
                    "INSERT INTO source_runtime(source_key,source_module,desired_generation,
                     last_success_ms,pending_known,pending_unknown)
                     SELECT 'colliculus','colliculus',desired_generation,1000000,0,0
                     FROM source_runtime WHERE source_key='broca'",
                    [],
                )
                .map_err(|error| error.to_string())?;
                Ok(((), true))
            })
            .unwrap();
        let status = |at| {
            // Every other source was read just now.
            drain_broca(&state, at, 5, 5);
            state.public_projection().health(at).status
        };
        let at = 1_000_000 + 300_000;
        assert_eq!(status(at), "degraded");
        state.event_wakes().attached(&[Source::Media], true);
        assert_eq!(status(at), "ok");
        assert_eq!(status(1_000_000 + 1_200_001), "degraded");
        state.event_wakes().attached(&[Source::Media], false);
        assert_eq!(status(at), "degraded");
    }
}

#[cfg(test)]
mod ordered_write_error_tests {
    use super::*;

    #[test]
    fn committed_write_survives_projection_refresh_failure() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_state(&directory);
        create_fk_tables(&state);
        let poisoned = state.clone();
        let _ = std::thread::spawn(move || {
            let _projection = poisoned.0.projection.write().unwrap();
            panic!("injected projection poison");
        })
        .join();

        let result = state.ordered_op_write(|tx| {
            tx.execute("INSERT INTO fk_parent VALUES (1)", [])
                .map_err(|error| ("internal".into(), error.to_string()))?;
            Ok((json!({"committed": true}), true))
        });
        let rows: i64 = state
            .with_read_op(|conn| {
                Ok(conn
                    .query_row("SELECT COUNT(*) FROM fk_parent", [], |row| row.get(0))
                    .unwrap())
            })
            .unwrap();
        assert_eq!(rows, 1);
        assert_eq!(result.unwrap(), json!({"committed": true}));
        let health = state.public_projection().health(0);
        assert_eq!(health.status, "degraded");
        assert!(health.degraded_reason.unwrap().contains("projection"));
    }

    fn leased_state(directory: &tempfile::TempDir) -> SharedState {
        leased_test_state(directory)
    }

    /// Scratch parent/child tables private to these tests, so the failure is
    /// forced without depending on the ledger schema.
    fn create_fk_tables(state: &SharedState) {
        state
            .with_conn(|conn| {
                conn.execute_batch(
                    "PRAGMA foreign_keys=ON;
                     CREATE TABLE fk_parent(id INTEGER PRIMARY KEY);
                     CREATE TABLE fk_child(parent_id INTEGER REFERENCES fk_parent(id));",
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
    }

    /// Inserts an orphan child with foreign-key checks deferred, so the
    /// operation itself succeeds and SQLite refuses the COMMIT.
    fn write_orphan_child(state: &SharedState) -> Result<(), String> {
        state.ordered_write(|tx| {
            tx.execute_batch(
                "PRAGMA defer_foreign_keys=ON;
                 INSERT INTO fk_child(parent_id) VALUES (42);",
            )
            .map_err(|error| error.to_string())?;
            Ok(((), false))
        })
    }

    fn child_rows(state: &SharedState) -> i64 {
        state
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM fk_child", [], |row| row.get(0))
                    .map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn assert_names_the_commit_failure(error: &str) {
        assert!(
            error.contains("FOREIGN KEY constraint failed"),
            "the error must carry SQLite's own message: {error}"
        );
        // 787 is SQLITE_CONSTRAINT_FOREIGNKEY, the extended result code.
        assert!(
            error.contains("sqlite code 787"),
            "the error must carry SQLite's result code: {error}"
        );
        assert!(
            !error.contains("Query is not read-only"),
            "the error must not be replaced by a stand-in: {error}"
        );
    }

    /// Production shape: a COMMIT that SQLite refuses must be reported as what
    /// SQLite said, not as rusqlite's unrelated `InvalidQuery` text. The write
    /// must also have rolled back and left the connection usable.
    #[test]
    fn leased_commit_failure_reports_the_sqlite_error() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_state(&directory);
        create_fk_tables(&state);

        let error = write_orphan_child(&state).unwrap_err();

        assert_names_the_commit_failure(&error);
        assert_eq!(child_rows(&state), 0, "the refused write must roll back");
        state
            .ordered_write(|tx| {
                tx.execute("INSERT INTO fk_parent(id) VALUES (1)", [])
                    .map_err(|error| error.to_string())?;
                Ok(((), false))
            })
            .expect("the next write must still commit");
    }

    /// The operation's own error is still returned exactly as it produced it.
    #[test]
    fn leased_operation_error_is_returned_verbatim() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_state(&directory);
        let error = state
            .ordered_write(|_| Err::<((), bool), _>("caller refused".to_string()))
            .unwrap_err();
        assert_eq!(error, "caller refused");
    }

    /// A served operation's refusal keeps its own code: closing a plan that
    /// was never opened is `no_open_subscription`, which clients branch on,
    /// and must not be flattened to `internal`.
    #[test]
    fn leased_served_refusal_keeps_its_code() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_state(&directory);

        let (code, message) = crate::ops::dispatch(
            &state,
            crate::ops::OP_SUBSCRIPTION_CLOSE,
            json!({"account_ref":"acct","provider":"provider","effective_to":10}),
        )
        .unwrap_err();

        assert_eq!(code, "no_open_subscription", "message: {message}");
    }

    /// A served operation whose own work succeeds but whose COMMIT SQLite
    /// refuses is reported as `internal`, carrying SQLite's message. The
    /// refusal is forced by a temporary trigger that adds an orphan row under a
    /// deferred foreign key whenever the operation inserts a plan.
    #[test]
    fn leased_served_commit_failure_is_internal_with_the_sqlite_error() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_state(&directory);
        state
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TABLE fk_parent(id INTEGER PRIMARY KEY);
                     CREATE TABLE fk_child(parent_id INTEGER
                       REFERENCES fk_parent(id) DEFERRABLE INITIALLY DEFERRED);
                     CREATE TEMP TRIGGER orphan_on_plan AFTER INSERT ON main.account_subscription
                     BEGIN INSERT INTO fk_child(parent_id) VALUES (42); END;",
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();

        let (code, message) = crate::ops::dispatch(
            &state,
            crate::ops::OP_SUBSCRIPTION_SET,
            json!({"account_ref":"acct","provider":"provider","plan_name":"plan",
                   "recurring_cost_minor":100,"currency":"USD","amount_exponent":2,
                   "period":"month","effective_from":1}),
        )
        .unwrap_err();

        assert_eq!(code, "internal", "message: {message}");
        assert_names_the_commit_failure(&message);
        assert_eq!(child_rows(&state), 0, "the refused write must roll back");
    }

    #[test]
    fn direct_commit_failure_reports_the_sqlite_error() {
        let state = test_state();
        create_fk_tables(&state);

        let error = write_orphan_child(&state).unwrap_err();

        assert_names_the_commit_failure(&error);
        assert_eq!(child_rows(&state), 0, "the refused write must roll back");
    }
}

#[cfg(test)]
mod read_connection_tests {
    use super::*;

    fn ingest_event(state: &SharedState, producer_ref: &str) {
        crate::ops::dispatch(
            state,
            crate::ops::OP_EVENT_INGEST,
            json!({
                "producer":"producer", "producer_lineage":"lineage", "producer_ref":producer_ref,
                "charge_basis":"unknown", "occurred_at_ms":10,
                "measurements":[{"role":"input","unit":"token","kind":"raw","source":"usage",
                                 "quantity_units":1,"quantity_exponent":0}]
            }),
        )
        .unwrap();
    }

    fn event_count(conn: &Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| row.get(0))
            .unwrap()
    }

    /// One `with_read_op` call sees one snapshot: an event committed by the
    /// writer between two of its reads is invisible to the second read, and
    /// visible to the next call. Without the read transaction each SELECT
    /// would see the latest commit and the two counts would differ.
    #[test]
    fn one_read_call_sees_one_snapshot_across_a_writer_commit() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_test_state(&directory);
        ingest_event(&state, "before");

        let (first, second) = state
            .with_read_op(|conn| {
                let first = event_count(conn);
                // The writer path takes its own fence and connection, neither
                // of which this read holds, so it commits from inside the read.
                ingest_event(&state, "during");
                let second = event_count(conn);
                Ok((first, second))
            })
            .unwrap();
        assert_eq!(first, 1);
        assert_eq!(
            second, first,
            "a read call must not see a commit made during it"
        );

        let after = state.with_read_op(|conn| Ok(event_count(conn))).unwrap();
        assert_eq!(after, 2, "the next read call must see the committed event");
    }

    /// A served read whose operation refuses returns the operation's own code
    /// and message, not `internal`.
    #[test]
    fn served_read_refusal_keeps_its_code() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_test_state(&directory);

        let refusal = crate::ops::dispatch(
            &state,
            crate::ops::OP_CHARGE_EXPLAIN,
            json!({"event_id":"no-such-event"}),
        )
        .unwrap_err();

        assert_eq!(
            refusal,
            (
                "not_found".to_string(),
                "event 'no-such-event' was not found".to_string()
            )
        );
    }

    /// A failure the operation did not produce is reported as `internal`
    /// carrying SQLite's own message. The failure is SQLite's real refusal of
    /// the reader's BEGIN: the test leaves a transaction open on the reader
    /// connection, so the next BEGIN is refused with "cannot start a
    /// transaction within a transaction". No hook fakes the error.
    #[test]
    fn served_read_store_failure_is_internal_with_the_sqlite_error() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_test_state(&directory);
        let StateStore::Leased { readers, .. } = &state.0.store else {
            unreachable!("leased_test_state builds a leased store")
        };
        readers
            .with(None, |conn| conn.execute_batch("BEGIN").unwrap())
            .unwrap()
            .unwrap();

        let (code, message) =
            crate::ops::dispatch(&state, crate::ops::OP_LEDGER_COVERAGE, json!({})).unwrap_err();

        assert_eq!(code, "internal", "message: {message}");
        assert!(
            message.starts_with("store read: ")
                && message.contains("cannot start a transaction within a transaction"),
            "the message must carry SQLite's own error: {message}"
        );
        // 1 is SQLITE_ERROR, the result code SQLite gives a nested BEGIN.
        assert!(
            message.contains("sqlite code 1,"),
            "the message must carry SQLite's result code: {message}"
        );
    }

    /// The pool lends the reader it got back last, so the read after a stopped
    /// one runs on the same connection. It serves another caller, so the first
    /// caller's cancellation must not stop it.
    #[test]
    fn a_reader_serves_the_next_read_after_a_stopped_one() {
        use tokio_util::sync::CancellationToken;
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_test_state(&directory);
        let count = |conn: &Connection| {
            conn.query_row(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<100000)
                 SELECT COUNT(*) FROM n",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(|error| ("internal".to_string(), error.to_string()))
        };
        let gone = CancellationToken::new();
        let stopped = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(crate::abandoned_read::stop_reads_when(
                gone.clone(),
                async {
                    state.with_read_op(|conn| {
                        assert_eq!(count(conn), Ok(100_000), "the caller still waits");
                        gone.cancel();
                        count(conn)
                    })
                },
            ));
        assert_eq!(stopped, Err(crate::abandoned_read::refusal()));
        assert_eq!(state.with_read_op(count), Ok(100_000));
    }

    /// The reader is opened read-only: SQLite refuses a write on it with its
    /// read-only error, and nothing is written.
    #[test]
    fn the_reader_refuses_writes() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = leased_test_state(&directory);

        let errors = state
            .with_read_op(|conn| {
                Ok([
                    conn.execute("UPDATE source_runtime SET last_success_ms=1", [])
                        .unwrap_err(),
                    conn.execute("CREATE TABLE reader_scratch(id INTEGER)", [])
                        .unwrap_err(),
                ])
            })
            .unwrap();
        for error in errors {
            assert_eq!(
                error.sqlite_error_code(),
                Some(rusqlite::ErrorCode::ReadOnly),
                "{error}"
            );
        }
        let touched: i64 = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*) FROM source_runtime WHERE last_success_ms=1",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(touched, 0);
    }
}
