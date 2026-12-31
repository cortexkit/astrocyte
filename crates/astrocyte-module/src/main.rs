#![forbid(unsafe_code)]

//! `ck-astrocyte`: the serving, startup, and manifest boundary for Astrocyte.
//!
//! The store supplies the initial configuration. The daemon delivers settings
//! separately, after the module has connected.

#[cfg(test)]
use astrocyte_module::test_support;
use astrocyte_module::{
    abandoned_read, config, managed_settings, ops, route_reply, state, step_feed,
};

use std::{
    error::Error,
    ffi::OsString,
    fmt,
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
};

use astrocyte_core::store::{storage_descriptor_at_store, MIGRATIONS};
use cortexkit_role_llm_runner::watermark::LOG_READ_WATERMARK_V1;
use cortexkit_store::open_sqlite;
use cortexkit_store_types::module_store_path;
use futures_util::{future::BoxFuture, FutureExt};
use serde::Deserialize;
use serde_json::{json, Value};
use state::{now_ms, SharedState};
use subc_client_rs::{
    async_trait,
    config::{
        ConfigDeclareRequest, ConfigReviewReply, ConfigReviewRequest, ConfigState, ConfigView,
    },
    BindDecision, ConnectionEnd, HandlerOutcome, HealthAnswer, HealthReport, ModuleHandler,
    ModuleStopHandle, RequestClass, RequestCtx, RequestPools, RouteBindRequest, RouteCloseReason,
    RouteHandle, ServeOptions, SubcModuleError,
};
use subc_protocol::{
    manifest::{
        build_provenance_from_source, BuildGitShaAbsenceReason, BuildGitShaSource,
        CapabilityDeclarations, Concurrency, ConsumerRole, GitTreeState, ManagementOperation,
        ManagementOperationKind, ModuleManifest, OperationDelivery, ProviderRole,
        SelfSignalDeclaration, SelfSignalEffect, SelfSignalKind, SignalAnchor, SignalCadence,
        TrustTier,
    },
    Principal, SUBC_MODULE_ID_ENV,
};

use config::DEFAULT_MODULE_ID;

mod copy_restore;
mod damaged;
mod doctor;
mod fleet_admission;
mod health;
mod route_binds;
use route_binds::{RouteBind, RouteBinds};

fn main() -> Result<std::process::ExitCode, Box<dyn Error>> {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(|arg| arg.to_str()) {
        Some("doctor") => return Ok(doctor::run(&args.collect::<Vec<_>>())),
        Some("restore") => {
            return Ok(astrocyte_module::restore_check::command(
                args,
                restore_run,
                &mut std::io::stdout().lock(),
                &mut std::io::stderr().lock(),
            )?);
        }
        _ => {}
    }
    if std::env::args_os()
        .nth(1)
        .is_some_and(|arg| arg == "--causes")
    {
        cortexkit_cli_output::write_all(astrocyte_module::causes::list().to_json().as_bytes())?;
        return Ok(std::process::ExitCode::SUCCESS);
    }
    let process_started_at_ms = now_ms();
    // `--version` answers before logging, the launch nonce or any config is
    // touched. SubC's placement script runs it to warm a freshly placed binary,
    // unsupervised and with no `--subc`; reaching startup there would log a
    // false module failure.
    if std::env::args_os()
        .nth(1)
        .is_some_and(|arg| arg == "--version")
    {
        cortexkit_cli_output::outln!("{}", version_line());
        return Ok(std::process::ExitCode::SUCCESS);
    }
    // `--manifest` prints the manifest astrocyte would send at HELLO, so SubC's
    // placement check can read which commit the binary was built from
    // (`provenance.build_git_sha`) without starting it. The declaration does
    // not depend on live config, so printing it touches no store, log or network.
    if std::env::args_os()
        .nth(1)
        .is_some_and(|arg| arg == "--manifest")
    {
        let manifest = manifest(DEFAULT_MODULE_ID);
        let manifest = serde_json::to_string(&manifest)? + "\n";
        cortexkit_cli_output::write_all(manifest.as_bytes())?;
        return Ok(std::process::ExitCode::SUCCESS);
    }
    // `ck` lists external command domains by running every `ck-<name>` in its
    // bin dir once with `--ck-domain` and caching the answer. Astrocyte has no
    // `ck astrocyte` subcommands, so it declines silently with a non-zero exit
    // and stays unlisted.
    if std::env::args_os()
        .nth(1)
        .is_some_and(|arg| arg == "--ck-domain")
    {
        return Ok(std::process::ExitCode::FAILURE);
    }
    // This branch intentionally precedes --subc parsing, store acquisition, and
    // every network operation: config checking is a pure preflight command.
    if let Some(config_path) = parse_check_config_arg(std::env::args_os().skip(1))? {
        let stdout = std::io::stdout();
        let mut report = cortexkit_cli_output::Report::new(stdout.lock());
        check_config(&config_path, &mut report)?;
        return Ok(std::process::ExitCode::SUCCESS);
    }

    // Logging and the store both live under the data home, so a home that
    // resolves to a relative path must be refused before either is created.
    // Logging isn't up yet, so the refusal goes to stderr, which the
    // supervisor captures.
    if let Err(message) = absolute_data_home(std::path::PathBuf::from(
        cortexkit_store_types::resolve_data_home(),
    )) {
        cortexkit_cli_output::errln!("ck-astrocyte: {message}");
        return Ok(std::process::ExitCode::FAILURE);
    }
    // Without `--subc` this process was not started by the supervisor: a
    // person or another tool ran the binary by hand. Refuse on stderr before
    // logging starts, so a stray run never writes a false "module stopped"
    // error into the production log that the real module also writes.
    if let Err(error) = parse_subc_arg(std::env::args_os().skip(1)) {
        cortexkit_cli_output::errln!("ck-astrocyte: {error}");
        return Ok(std::process::ExitCode::FAILURE);
    }
    let _log = init_logging()?;
    // Take the launch nonce before anything else starts. When the daemon hands
    // it over on an inherited descriptor, the first read closes that
    // descriptor, and every later call gets the cached answer. A handoff that
    // went wrong stops the module here, as subc-client-rs does: a HELLO
    // without the nonce would be refused, and reading the environment copy
    // instead would hide the broken handoff.
    if let Err(error) = subc_os::launch_nonce() {
        log_terminal_error(&error);
        return Ok(std::process::ExitCode::FAILURE);
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let outcome = runtime.block_on(run_main(process_started_at_ms));
    // Dropping the runtime drops every task still holding the shared state,
    // so the store is closed before `finish_process` can end the process.
    drop(runtime);
    Ok(finish_process(outcome))
}

/// A stopped module has no serving connection. Ask the local service only
/// after parsing a valid restore command with `--run`.
fn restore_run(id: &str) -> Option<Value> {
    use subc_client_rs::{ConsumerOptions, SubcConsumer};

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()?;
    runtime.block_on(async {
        let options = ConsumerOptions::default();
        let timeout = options.call_timeout;
        let client = SubcConsumer::connect_default_local(options).await.ok()?;
        let reply = client.restore_run(id, timeout).await;
        client.close().await;
        reply.ok()
    })
}

/// Turn how serving ended into how the process ends.
///
/// A SIGTERM stop ends by SIGTERM itself. The supervisor treats a clean exit
/// as a deliberate stop and leaves the module down, but respawns a module
/// that died by a signal. Before the handler existed SIGTERM killed the
/// process outright, and the supervisor restarted it; exiting 0 after the
/// clean stop would turn every stray SIGTERM into an outage. So the clean
/// stop runs to completion first (refresher joined, both log lines written,
/// store closed by the caller), and only then does the process die by the
/// signal it was sent. Returned EOF and GOODBYE still exit 0, and errors still
/// exit 1. On the registration channel the SDK exits before returning here
/// for daemon ends: GOODBYE exits 0, while EOF and reset exit 1.
///
/// Callers must have dropped the shared state before calling this, because a
/// SIGTERM outcome does not return.
fn finish_process(outcome: Result<LoopEnd, ModuleError>) -> std::process::ExitCode {
    match outcome {
        Ok(LoopEnd::Sigterm) => die_by_sigterm(),
        Ok(LoopEnd::Eof | LoopEnd::Goodbye) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            log_terminal_error(&error);
            std::process::ExitCode::FAILURE
        }
    }
}

/// Restore SIGTERM's default disposition and raise it, so the parent sees
/// death by signal 15 exactly as it did before `sigterm_received` installed a
/// handler. The logger writes each line to its file synchronously with no
/// buffer, so nothing logged before this call is lost.
#[cfg(unix)]
fn die_by_sigterm() -> ! {
    // With the default disposition restored, raising SIGTERM ends the
    // process; `emulate_default_handler` falls back to abort if it somehow
    // returns. Reaching the line below means even that failed.
    let result = signal_hook::low_level::emulate_default_handler(signal_hook::consts::SIGTERM);
    tracing::error!(target: "astrocyte", ?result, "re-raising SIGTERM did not end the process");
    std::process::abort()
}

#[cfg(not(unix))]
fn die_by_sigterm() -> ! {
    // There is no SIGTERM to re-raise; the non-unix `sigterm_received`
    // never resolves, so this is unreachable there.
    std::process::exit(1)
}

/// Refuse a data home that isn't absolute.
///
/// The shared data-home lookup ends in a relative `.local/share` when no home
/// variable is set, for example under a supervisor that exports none. Joined
/// against the working directory, that would create a second, empty ledger
/// and its logs wherever the process was launched, and that ledger would look
/// healthy.
fn absolute_data_home(home: std::path::PathBuf) -> Result<std::path::PathBuf, String> {
    if !home.is_absolute() {
        return Err(format!(
            "cannot resolve the data directory: the data home resolved to the relative \
             {home:?}, which means none of XDG_DATA_HOME, HOME (or on Windows LOCALAPPDATA and \
             USERPROFILE) is set; a relative path would create a second, empty ledger under \
             the working directory"
        ));
    }
    Ok(home)
}

/// The store's place on Windows before the shared data-home lookup moved from
/// roaming to local app data, or `None` when `XDG_DATA_HOME` decides the place.
fn roaming_store(env: impl Fn(&str) -> Option<std::ffi::OsString>) -> Option<PathBuf> {
    let set = |name| env(name).filter(|value| !value.is_empty());
    if set("XDG_DATA_HOME").is_some() {
        return None;
    }
    let roaming = set("APPDATA").map(PathBuf::from).or_else(|| {
        let profile = set("USERPROFILE").map(PathBuf::from)?;
        Some(profile.join("AppData").join("Roaming"))
    })?;
    Some(
        roaming
            .join("cortexkit")
            .join(DEFAULT_MODULE_ID)
            .join("store.db"),
    )
}

/// Warn when this start will create an empty ledger although an earlier one
/// still lies in the folder used before. Without this line the spending
/// history would seem to have vanished.
fn warn_of_ledger_left_behind(store: &Path, earlier_store: &Path) {
    if store.exists() || !earlier_store.exists() {
        return;
    }
    let folder = |store: &Path| store.parent().unwrap_or(store).display().to_string();
    tracing::warn!(
        target: "astrocyte",
        earlier_folder = %folder(earlier_store),
        new_folder = %folder(store),
        "starting with an empty spending ledger, because the data folder moved and the earlier ledger was left behind; to keep the earlier history, stop CortexKit, replace the new folder with the earlier one, and start CortexKit again"
    );
}

fn log_terminal_error(error: &dyn fmt::Display) {
    tracing::error!(target: "astrocyte", %error, "module stopped");
}

/// Initialise the fleet logger with THIS module's own view of its identity.
///
/// `init_from_env` REFUSES when SUBC_MODULE_ID is absent, while this module's
/// own resolver (`ModuleConfig::from_env`) FALLS BACK to the compiled-in id.
/// Calling the crate's function directly would put two readers of one variable
/// in one binary that disagree about whether its absence is fatal. SYNAPSE
/// found the same pair in their seat, where it panicked; here it would refuse
/// by naming a variable no operator sets by hand, when the real mistake is a
/// missing --subc.
///
/// The supervised path is unchanged --- with the variable present this IS
/// `init_from_env`, including the CK_LOG_MAX_AGE_DAYS and
/// CK_LOG_ALARM_SEGMENT_MB knobs the daemon injects. Only the absent arm is
/// answered locally, with the id we already know.
///
/// This also removes a trap with an ordinary trigger: `--check-config` runs
/// unsupervised and survives today only because it returns BEFORE logging is
/// initialised. Moving initialisation earlier is the most common refactor
/// there is, and under the bare call it would have broken the deploy preflight.
fn init_logging() -> Result<cortexkit_log::Handle, cortexkit_log::InitError> {
    match cortexkit_log::init_from_env() {
        Err(cortexkit_log::InitError::ModuleIdNotInEnvironment) => {
            cortexkit_log::init(cortexkit_log::Config::for_module(DEFAULT_MODULE_ID))
        }
        outcome => outcome,
    }
}

async fn run_main(process_started_at_ms: i64) -> Result<LoopEnd, ModuleError> {
    let module_config = ModuleConfig::from_env()?;
    if cfg!(windows) {
        if let Some(earlier_store) = roaming_store(|name| std::env::var_os(name)) {
            let store = module_store_path(DEFAULT_MODULE_ID);
            warn_of_ledger_left_behind(Path::new(&store), &earlier_store);
        }
    }
    let store_path = module_store_path(DEFAULT_MODULE_ID);
    match open_startup_at_store(&store_path, || {})? {
        Startup::Healthy(state) => run(module_config, state, process_started_at_ms).await,
        Startup::Damaged(error) => damaged::serve(&module_config, &store_path, error).await,
    }
}

fn check_config(config_path: &Path, output: &mut dyn Write) -> Result<(), ModuleError> {
    match config::classify_read_result(std::fs::read(config_path)) {
        config::ConfigReadOutcome::Contents(contents) => managed_settings::check_file(&contents)
            .map_err(|refusal| ModuleError::Message(format!("config file was read but {refusal}"))),
        config::ConfigReadOutcome::Missing => writeln!(
            output,
            "no settings file is present; with no user settings the defaults apply"
        )
        .map_err(|error| ModuleError::Message(format!("report config check: {error}"))),
        config::ConfigReadOutcome::Unreadable(error) => Err(ModuleError::Message(format!(
            "config file could not be read ({:?}): {error}",
            error.kind()
        ))),
    }
}

#[cfg(test)]
fn open_state_at_store(store_path: &str) -> Result<Arc<SharedState>, ModuleError> {
    open_state_at_store_before_ack(store_path, || {})
}

#[cfg(test)]
fn open_state_at_store_before_ack(
    store_path: &str,
    before_ack: impl FnOnce(),
) -> Result<Arc<SharedState>, ModuleError> {
    match open_startup_at_store(store_path, before_ack)? {
        Startup::Healthy(state) => Ok(state),
        Startup::Damaged(error) => Err(error),
    }
}

enum Startup {
    Healthy(Arc<SharedState>),
    Damaged(ModuleError),
}

fn open_startup_at_store(
    store_path: &str,
    before_ack: impl FnOnce(),
) -> Result<Startup, ModuleError> {
    let restore = copy_restore::Restore::take(Path::new(store_path))?;
    let state = match prepare_state_at_store(store_path, restore.as_ref()) {
        Ok(state) => state,
        Err(failure) if restore.is_none() && failure.is_damaged() => {
            return Ok(Startup::Damaged(failure.report(None)));
        }
        Err(failure) => return Err(failure.report(restore.as_ref())),
    };
    astrocyte_module::backup_list::write_beside(Path::new(store_path));
    if let Some(restore) = restore {
        before_ack();
        restore.done()?;
    }
    Ok(Startup::Healthy(Arc::new(state)))
}

fn prepare_state_at_store(
    store_path: &str,
    restore: Option<&copy_restore::Restore>,
) -> Result<SharedState, copy_restore::Failure> {
    if let Some(restore) = restore {
        restore.check_placement(Path::new(store_path))?;
    }
    let descriptor = storage_descriptor_at_store(store_path);
    let store = open_sqlite(&descriptor).map_err(copy_restore::Failure::open_store)?;
    if let Some(restore) = restore {
        restore.check_store(&store)?;
    }
    // The lease is acquired by open_sqlite before migration. No serving socket
    // is opened until both the lease and migration have succeeded, so a long
    // migration delays registration; these lines let an operator tell that
    // apart from a hang.
    tracing::info!(target: "astrocyte", "migrating store if needed before serving");
    let started = std::time::Instant::now();
    let outcome = astrocyte_core::store::migrate_store(&store).map_err(|error| {
        copy_restore::Failure::classified(format!("migrate: {error:?}"), error.is_damaged())
    })?;
    refuse_incompatible_store(&outcome).map_err(copy_restore::Failure::newer_store)?;
    tracing::info!(
        target: "astrocyte",
        schema = outcome.migrated.recorded,
        applied = outcome.migrated.applied,
        seconds = started.elapsed().as_secs_f64(),
        "store ready"
    );
    if let Some(restore) = restore {
        restore.record_takeover(&store)?;
    }
    store
        .with_conn(|conn| astrocyte_core::issued_numbers::lift_to_clock(conn, now_ms()))
        .map_err(|error| {
            copy_restore::Failure::classified(
                format!("prepare cursors: {error}"),
                error.is_damaged(),
            )
        })?;
    SharedState::from_store(store)
        .map_err(|error| copy_restore::Failure::classified(error.to_string(), error.is_damaged()))
}

/// Report a store/binary mismatch before opening a serving socket.
fn refuse_incompatible_store(outcome: &cortexkit_store::MarkedOutcome) -> Result<(), ModuleError> {
    if !outcome.can_serve() {
        return Err(ModuleError::Message(format!(
            "store schema version {} is ahead of this binary's highest migration {}; \
             refusing to serve a store this binary does not understand",
            outcome.migrated.recorded, outcome.migrated.chain_max
        )));
    }
    Ok(())
}

struct ModuleConfig {
    connection_file_path: PathBuf,
    module_id: String,
}

impl ModuleConfig {
    fn from_env() -> Result<Self, ModuleError> {
        let connection_file_path = parse_subc_arg(std::env::args_os().skip(1))?;
        let module_id = std::env::var(SUBC_MODULE_ID_ENV)
            .ok()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_MODULE_ID.to_string());
        Ok(Self {
            connection_file_path,
            module_id,
        })
    }
}

/// How long a start may take to read every history again.
const START_PERIOD: std::time::Duration = std::time::Duration::from_secs(10 * 60);

async fn run(
    config: ModuleConfig,
    state: Arc<SharedState>,
    process_started_at_ms: i64,
) -> Result<LoopEnd, ModuleError> {
    let startup_state = Arc::clone(&state);
    state.begin_start(START_PERIOD);
    connect_after_startup(
        move || astrocyte_module::hydrate_startup(&startup_state),
        || async move {
            // Installed before the refresher starts and before the daemon
            // connection is opened, so any SIGTERM that reaches a module the
            // daemon can see takes the clean stop in `serve_module`. A SIGTERM
            // during hydration still has the default disposition: nothing has
            // started that needs stopping.
            let sigterm = sigterm_received()?;
            serve_module(
                &config,
                state,
                move |state, stop| {
                    astrocyte_module::start_refresher_with_media(state, stop, process_started_at_ms)
                },
                sigterm,
            )
            .await
        },
    )
    .await
}

/// Resolves when the process receives SIGTERM.
///
/// launchd stopping the daemon SIGTERMs its whole process group, which
/// includes this module, and the supervisor's own teardown sends SIGTERM
/// before SIGKILL. Without a handler the default disposition ends the
/// process at once and skips the refresher stop and join that daemon EOF
/// runs. With it, SIGTERM stops serving and shutdown continues on that same
/// path.
///
/// tokio keeps its handler installed for the life of the process, so once
/// this future has fired (or been dropped) any further SIGTERM is recorded
/// and ignored: a second signal while stopping neither kills the process
/// nor starts a second join. Refresher peer stages check stop between calls,
/// so shutdown waits for at most one in-flight 10-second peer call per stage,
/// not every provider or day in its backlog. This is a cooperative bound on
/// peer waits, not on OS scheduling, filesystem I/O or SQLite work; SIGKILL
/// remains the supervisor's 30-second backstop.
#[cfg(unix)]
fn sigterm_received() -> Result<impl std::future::Future<Output = ()>, ModuleError> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate())
        .map_err(|error| ModuleError::Message(format!("install SIGTERM handler: {error}")))?;
    Ok(async move {
        // `None` means the signal driver is gone (runtime shutting down),
        // which is not a request to stop.
        if terminate.recv().await.is_none() {
            std::future::pending::<()>().await;
        }
    })
}

#[cfg(not(unix))]
fn sigterm_received() -> Result<impl std::future::Future<Output = ()>, ModuleError> {
    Ok(std::future::pending::<()>())
}

type RefresherThread = std::thread::JoinHandle<Result<(), String>>;

/// Shared by the serving owner and the connection-end hook. Dropping a poll
/// of either caller must not cancel a join or start shutdown's logs twice.
struct Shutdown {
    stop: Arc<std::sync::atomic::AtomicBool>,
    refresher_join: futures_util::future::Shared<BoxFuture<'static, Result<(), ModuleError>>>,
    started: Mutex<Option<(std::time::Instant, Result<LoopEnd, ModuleError>)>>,
    finished: OnceLock<Result<LoopEnd, ModuleError>>,
}

impl Shutdown {
    fn new(stop: Arc<std::sync::atomic::AtomicBool>, refresher: RefresherThread) -> Self {
        // The blocking worker observes unexpected thread ends too, without
        // keeping the executor busy while the refresher is running.
        let joining = tokio::task::spawn_blocking(move || {
            refresher
                .join()
                .map_err(|_| {
                    ModuleError::Message("internal crash: refresher thread panicked".into())
                })?
                .map_err(ModuleError::Message)
        });
        Self {
            stop,
            refresher_join: async move {
                joining
                    .await
                    .map_err(|error| ModuleError::Message(format!("refresher monitor: {error}")))?
            }
            .boxed()
            .shared(),
            started: Mutex::new(None),
            finished: OnceLock::new(),
        }
    }

    fn begin(
        &self,
        ended: Result<LoopEnd, ModuleError>,
        subscriptions_stopping: &tokio::sync::watch::Sender<bool>,
    ) {
        let mut started = self
            .started
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if started.is_none() {
            let cause = match &ended {
                Ok(end) => end.as_str(),
                Err(_) => "error",
            };
            let stopping_at = std::time::Instant::now();
            tracing::info!(target: "astrocyte", cause, clean = ended.is_ok(), "stopping refresher");
            // The first cause wins, including SIGTERM racing a daemon close.
            // The refresher and its bus/quota reader share this stop flag.
            self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
            subscriptions_stopping.send_replace(true);
            *started = Some((stopping_at, ended));
        }
    }

    async fn unexpected_refresher_end(&self) -> Result<(), ModuleError> {
        let result = self.refresher_join.clone().await;
        let stopping = self
            .started
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .is_some();
        if stopping {
            // The hook may be joining the same thread while serve is polled.
            // Its expected end must not beat the hook and look like a crash.
            std::future::pending().await
        } else {
            result
        }
    }

    /// Join the refresher; the owner or the exit hook checks whether the
    /// connection and its handlers finished cleanly before sealing the budget.
    async fn finish(&self, state: &SharedState) -> Result<LoopEnd, ModuleError> {
        let refresher_result = self.refresher_join.clone().await;
        self.finished
            .get_or_init(|| {
                let started = self
                    .started
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                let (stopping_at, ended) = started.as_ref().expect("shutdown began before joining");
                // The refresher has joined its intake; the budget sealer
                // checks separately for handlers still finishing their work.
                tracing::info!(target: "astrocyte",
                stop_ms = u64::try_from(stopping_at.elapsed().as_millis()).unwrap_or(u64::MAX),
                "refresher stopped; the final budget write is still pending");
                match state.crash_cause() {
                    Some(cause) => Err(ModuleError::Message(format!("internal crash: {cause}"))),
                    None => ended.clone().and_then(|end| refresher_result.map(|()| end)),
                }
            })
            .clone()
    }
}

fn close_budget(
    state: &SharedState,
    outcome: &Result<LoopEnd, ModuleError>,
    end: Option<ConnectionEnd>,
) {
    let eligible = outcome.is_ok() && end.is_some_and(|end| end != ConnectionEnd::Reset);
    // Keep the sealer inside the serving future. While it writes, that future
    // cannot poll the card task or exit and leave a detached sealer behind.
    if let Err(error) = tokio::task::block_in_place(|| state.close_budget_ledger(eligible)) {
        tracing::warn!(target: "astrocyte", %error, "could not close the budget cleanly");
    }
}

fn hook_exits_process(end: ConnectionEnd) -> bool {
    end != ConnectionEnd::Closed && subc_os::registration_channel::supervised()
}

fn finish_connection_end(end: ConnectionEnd, outcome: &Result<LoopEnd, ModuleError>) {
    // Local Closed and TCP connections return to our owner, which logs errors
    // and preserves SIGTERM. The registration SDK exits after this hook and
    // knows only the transport end, not a failed refresher join or a recorded
    // internal crash.
    if !hook_exits_process(end) {
        return;
    }
    match outcome {
        Ok(LoopEnd::Sigterm) => die_by_sigterm(),
        Err(error) => {
            log_terminal_error(error);
            // EOF and reset already exit 1 in the SDK. Only GOODBYE would hide
            // a module failure behind a successful exit after this hook.
            if end == ConnectionEnd::Goodbye {
                std::process::exit(1);
            }
        }
        Ok(LoopEnd::Eof | LoopEnd::Goodbye) => {}
    }
}

fn note_connection_end(connection_end: &Mutex<Option<ConnectionEnd>>, end: ConnectionEnd) {
    if end == ConnectionEnd::Reset {
        tracing::error!(target: "astrocyte", "the daemon connection was reset");
    }
    *connection_end
        .lock()
        .unwrap_or_else(|poison| poison.into_inner()) = Some(end);
}

/// How long the serve helper may take over a stop, per stage. When astrocyte
/// stops serving itself (SIGTERM, a crash, a dead refresher), requests
/// already accepted get up to this long to send their replies; then GOODBYE
/// and the final flush get up to this long again. The helper also waits up
/// to two seconds for drain hooks to start. Its transport/drain work is
/// therefore at most 2 s + 2 x 5 s = 12 s, excluding our connection-end hook.
/// The refresher is told to stop when shutdown begins and joins on a blocking
/// worker beside the helper's drain. That join is cooperative, not a hard
/// timeout: a stage already calling a peer may finish that work before checking
/// stop, so these helper budgets do not bound total shutdown time.
/// The helper's default of 2 s is raised so that a served write already running,
/// such as a statement import, can still answer its caller.
const SERVE_DRAIN_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

/// Serve until the daemon closes, a stop signal arrives, or an internal crash
/// is observed, then stop and join the refresher through one shutdown path.
///
/// The connection itself (connect, authenticate, HELLO, frames, request
/// dispatch, cancellation and the writer) belongs to the shared serve helper
/// in subc-client-rs; this function owns everything around it: the
/// refresher, the crash latch, the stop causes and their two log lines. The
/// injected starter lets tests use the real serving owner with a slow or
/// crashed refresher. Clean stops return their `LoopEnd`; crashes and
/// connection failures return errors.
async fn serve_module<Start, Stop>(
    config: &ModuleConfig,
    state: Arc<SharedState>,
    start_refresher: Start,
    stop_signal: Stop,
) -> Result<LoopEnd, ModuleError>
where
    Stop: std::future::Future<Output = ()>,
    Start: FnOnce(
            Arc<SharedState>,
            Arc<std::sync::atomic::AtomicBool>,
        ) -> Result<RefresherThread, String>
        + Send
        + 'static,
{
    install_quota_bus_access(&state, config)?;

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let starting_state = Arc::clone(&state);
    let starting_stop = Arc::clone(&stop);
    let refresher_thread =
        tokio::task::spawn_blocking(move || start_refresher(starting_state, starting_stop))
            .await
            .map_err(|error| ModuleError::Message(format!("refresher initialization: {error}")))?
            .map_err(|error| ModuleError::Message(format!("refresher thread: {error}")))?;

    let shutdown = Arc::new(Shutdown::new(stop, refresher_thread));

    let connection_end = Arc::new(Mutex::new(None));
    let subscriptions_stopping = tokio::sync::watch::Sender::new(false);
    let handler = AstrocyteHandler {
        module_id: config.module_id.clone(),
        state: Arc::clone(&state),
        routes: RouteBinds::default(),
        connection_end: Arc::clone(&connection_end),
        subscriptions_stopping: subscriptions_stopping.clone(),
        shutdown: Some(Arc::clone(&shutdown)),
        #[cfg(test)]
        confirmation_required: false,
    };
    // HELLO declares even the peers a later settings update might enable,
    // so the daemon's manifest does not miss those calls.
    let stop_handle = ModuleStopHandle::new();
    let serving = ServeOptions::default()
        .with_writer_drain_timeout(SERVE_DRAIN_BUDGET)
        .with_stop_handle(stop_handle.clone())
        .serve_with(
            &config.connection_file_path,
            manifest(&config.module_id),
            handler,
        );
    tokio::pin!(serving);
    tokio::pin!(stop_signal);
    let cards = state.run_budget_cards();
    tokio::pin!(cards);

    let mut serving_result = None;
    let ended = tokio::select! {
        biased;
        cause = state.crashed() => Err(ModuleError::Message(format!("internal crash: {cause}"))),
        result = shutdown.unexpected_refresher_end() => {
            let cause = match &result {
                Ok(()) => "refresher ended without a stop request".to_string(),
                Err(error) => error.to_string(),
            };
            Err(ModuleError::Message(format!("internal crash: {cause}")))
        }
        () = &mut stop_signal => Ok(LoopEnd::Sigterm),
        result = &mut serving => {
            let ended = how_serving_ended(result.as_ref().copied(), &connection_end);
            serving_result = Some(result);
            ended
        }
        () = &mut cards => Err(ModuleError::Message("budget card task stopped".into())),
    };
    shutdown.begin(ended, &subscriptions_stopping);
    // When astrocyte stops on its own account, the helper finishes the
    // requests it accepted, sends GOODBYE and flushes, within
    // SERVE_DRAIN_BUDGET per stage. The refresher is joined at the same time.
    let stopped_serving = if let Some(result) = serving_result {
        result
    } else {
        stop_handle.stop();
        serving.await
    };
    let ended = shutdown.finish(&state).await.and_then(|end| {
        stopped_serving
            .map(|()| end)
            .map_err(|error| serve_error(&error))
    });
    let connection_ended = *connection_end
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    close_budget(&state, &ended, connection_ended);
    match state.crash_cause() {
        Some(cause) => Err(ModuleError::Message(format!("internal crash: {cause}"))),
        None => ended,
    }
}

/// How the helper's serving future ended, as a stop cause. GOODBYE and EOF
/// stop the refresher cleanly; a reset is an error. A returned EOF exits 0,
/// but on the registration channel the SDK exits 1 at EOF so the supervisor
/// restarts the module. Windows can report a killed daemon as a reset where
/// Unix reports EOF; neither is a deliberate registration-channel stop.
fn how_serving_ended(
    result: Result<(), &SubcModuleError>,
    connection_end: &Mutex<Option<ConnectionEnd>>,
) -> Result<LoopEnd, ModuleError> {
    result.map_err(serve_error)?;
    let end = *connection_end
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    match end {
        Some(ConnectionEnd::Goodbye) => Ok(LoopEnd::Goodbye),
        Some(ConnectionEnd::Eof) => Ok(LoopEnd::Eof),
        Some(ConnectionEnd::Reset) => Err(ModuleError::Message(
            "the daemon connection was reset".into(),
        )),
        Some(other) => Err(ModuleError::Message(format!(
            "serving ended without a stop request: {other}"
        ))),
        None => Err(ModuleError::Message(
            "serving ended without reporting how".into(),
        )),
    }
}

/// A serving failure as a module error. A request handler that panicked has
/// already been answered `internal` by the helper; serving then stops, and
/// the process exits 1, because a panic may have left shared state broken.
fn serve_error(error: &SubcModuleError) -> ModuleError {
    match error {
        SubcModuleError::HandlerPanic => ModuleError::Message(
            "internal crash: route handler crashed: a request handler panicked".into(),
        ),
        other => ModuleError::Message(other.to_string()),
    }
}

async fn connect_after_startup<T, Startup, Connect, ConnectFuture>(
    startup: Startup,
    connect: Connect,
) -> Result<T, ModuleError>
where
    Startup: FnOnce() + Send + 'static,
    Connect: FnOnce() -> ConnectFuture,
    ConnectFuture: std::future::Future<Output = Result<T, ModuleError>>,
{
    tokio::task::spawn_blocking(startup)
        .await
        .map_err(|error| ModuleError::Message(format!("startup hydration: {error}")))?;
    connect().await
}

/// Let the module open its own connections to other modules, if the daemon launched it.
fn install_quota_bus_access(state: &SharedState, config: &ModuleConfig) -> Result<(), ModuleError> {
    if astrocyte_module::peer_exchange::launched_by_daemon()
        .map_err(|error| ModuleError::Message(format!("launch nonce: {error}")))?
    {
        state.install_quota_bus_access(
            config.connection_file_path.clone(),
            config.module_id.clone(),
        );
    }
    Ok(())
}

/// What ended serving cleanly; logged as the shutdown `cause`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LoopEnd {
    /// The daemon's connection reached EOF.
    Eof,
    /// The daemon sent GOODBYE on the control channel.
    Goodbye,
    /// The process received SIGTERM.
    Sigterm,
}

impl LoopEnd {
    fn as_str(self) -> &'static str {
        match self {
            Self::Eof => "eof",
            Self::Goodbye => "goodbye",
            Self::Sigterm => "sigterm",
        }
    }
}

/// Astrocyte's side of the serve helper: request dispatch, route binds,
/// health and how the connection ended.
struct AstrocyteHandler {
    #[cfg(test)]
    confirmation_required: bool,
    module_id: String,
    state: Arc<SharedState>,
    routes: RouteBinds,
    connection_end: Arc<Mutex<Option<ConnectionEnd>>>,
    /// Set when the daemon starts draining astrocyte, when the connection
    /// ends and when astrocyte stops itself. Every open `usage.steps.subscribe`
    /// stream ends then, and new ones are refused.
    subscriptions_stopping: tokio::sync::watch::Sender<bool>,
    shutdown: Option<Arc<Shutdown>>,
}

#[cfg(test)]
mod managed_settings_tests;

impl AstrocyteHandler {
    /// Answer one admitted unary request.
    async fn answer(&self, method: &str, params: Value, route: &RouteBind) -> HandlerOutcome {
        if method == ops::OP_STEPS_READ {
            tokio::task::block_in_place(|| step_feed::read_outcome(&self.state, params))
        } else if method == ops::OP_WATERMARK_GET {
            // A read on the reader connection, answered for the principal
            // the daemon attested when this route was bound, never for one
            // the request names.
            let outcome = tokio::task::block_in_place(|| {
                ops::watermark_get(&self.state, route.principal.as_ref(), params)
            });
            route_reply::from_dispatch(method, outcome)
        } else if let (ops::OP_VERDICT, Some(Principal::Reserved { module_id })) =
            (method, route.principal.as_ref())
        {
            let outcome = tokio::task::block_in_place(|| {
                ops::budget_verdict_for_module(
                    &self.state,
                    &params,
                    module_id,
                    route.verdict_format,
                )
            });
            route_reply::from_dispatch(method, outcome)
        } else if let (ops::OP_BUDGET_RELEASE, Some(Principal::Reserved { module_id })) =
            (method, route.principal.as_ref())
        {
            let outcome = tokio::task::block_in_place(|| {
                ops::budget_release_for_module(&self.state, params, module_id)
            });
            route_reply::from_dispatch(method, outcome)
        } else if let (ops::OP_BUDGET_WITHDRAW, Some(Principal::Reserved { module_id })) =
            (method, route.principal.as_ref())
        {
            let outcome = ops::budget_withdraw_for_module(&self.state, params, module_id).await;
            route_reply::from_dispatch(method, outcome)
        } else {
            if let Some(refused) = fleet_admission::refuse_relay_fleet(method, &params, route) {
                return refused;
            }
            dispatch_route_request(&self.state, method, params, route)
        }
    }
}

#[async_trait]
impl ModuleHandler for AstrocyteHandler {
    async fn on_hello_ack(&self, ack: &subc_protocol::ModuleHelloAckBody) {
        let Some(_guard) = self.state.begin_budget_handler() else {
            return;
        };
        self.state
            .identify_budget_computer_from_hello(ack.machine_id.as_deref());
        self.state.acknowledge_module_hello();
    }

    fn config_declaration(&self) -> Option<ConfigDeclareRequest> {
        managed_settings::declaration()
    }

    async fn config_review(&self, request: ConfigReviewRequest) -> ConfigReviewReply {
        managed_settings::review(&self.module_id, request)
    }

    async fn config_apply(&self, view: ConfigView) -> Result<(), Vec<String>> {
        let Some(_guard) = self.state.begin_budget_handler() else {
            return Err(vec!["the budget ledger is closed".into()]);
        };
        // Keep the write inside the SDK's delivery task so connection teardown
        // cannot cancel the task while a detached worker is still publishing.
        tokio::task::block_in_place(|| managed_settings::apply(&self.state, view.effective))
    }

    async fn on_config_state(&self, status: ConfigState) {
        let Some(_guard) = self.state.begin_budget_handler() else {
            return;
        };
        // On initial delivery the SDK may successfully restore the active
        // view after a settings rejection. Keep the refusal visible after recovery.
        if let ConfigState::Failed { reasons, .. } = &status {
            if let Some(reason) = reasons.first() {
                tokio::task::block_in_place(|| {
                    managed_settings::record_apply_failure(&self.state, reason.clone())
                });
            }
        }
        self.state.confirm_limit_settings(matches!(
            status,
            ConfigState::Unstamped(_) | ConfigState::Active(_) | ConfigState::Pending(_)
        ));
    }

    async fn on_config_error(&self, error: subc_client_rs::config::ConfigError) {
        let Some(_guard) = self.state.begin_budget_handler() else {
            return;
        };
        self.state.confirm_limit_settings(false);
        tracing::warn!(%error, "module configuration request failed");
    }

    async fn handle(&self, ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let Some(_guard) = self.state.begin_budget_handler() else {
            return refusal("internal", "the budget ledger is closed".into());
        };
        let request = match decode_route_request(&body) {
            Ok(request) => request,
            Err(refusal) => return refusal,
        };
        let route = self.routes.of(ctx.route_handle());
        if let Some(refused) = fleet_admission::refuse_share_route(&request.method, &route) {
            return refused;
        }
        if let Some(refused) = fleet_admission::refuse_computer_route(&request.method, &route) {
            return refused;
        }
        if let Some(refused) =
            refuse_unsupported_flow_operation(&request.method, route.flow.as_deref())
        {
            return refused;
        }
        if let Some(refused) = fleet_admission::refuse_device_read(&request.method, &route) {
            return refused;
        }
        if let Some(refused) = refuse_budget_principal(&request.method, route.principal.as_ref())
            .or_else(|| refuse_ledger_writer(&request.method, route.principal.as_ref()))
        {
            return refused;
        }
        if request.method == ops::OP_RESTORE_HERE && !route.may_check_restore {
            return refusal(
                "not_permitted",
                "Restore checks require an unscoped local caller".into(),
            );
        }
        if ops::is_spend_limits_read(&request.method)
            && route.flow.is_none()
            && !route.may_read_feed
            && !is_module_itself(route.principal.as_ref())
        {
            return refusal(
                "not_permitted",
                "Spend limits are served to local and paired apps, phones, and reserved modules"
                    .into(),
            );
        }
        let request = match request.decode_params() {
            Ok(request) => request,
            Err(refusal) => return refusal,
        };
        #[cfg(not(test))]
        let confirmation_required = ledger_write_confirmation_required();
        #[cfg(test)]
        let confirmation_required = self.confirmation_required;
        if confirmation_required
            && is_mutating_operation(&request.method)
            && matches!(route.principal, Some(Principal::Direct))
        {
            // The person may take minutes. Wait before dispatch acquires the
            // lock that serializes ledger writes or starts a store transaction.
            if let Err(error) = ctx
                .module_handle()
                .confirm_operation(
                    &ledger_write_summary(&request),
                    &ctx.route_handle(),
                    &request.method,
                )
                .await
            {
                // The client's own sentence for each reason says what the person
                // can do. It never repeats the daemon's message, which may
                // contain private detail.
                return refusal(
                    "operator_confirmation_refused",
                    format!("The ledger wasn't changed: {error}"),
                );
            }
        }
        if request.method == ops::OP_LIMITS_SUBSCRIBE {
            return astrocyte_module::spend_limits_feed::subscribe(
                &self.state,
                request.params,
                &ctx,
                self.subscriptions_stopping.subscribe(),
            )
            .await;
        }
        if matches!(
            request.method.as_str(),
            ops::OP_STEPS_SUBSCRIBE
                | ops::OP_STEPS_READ
                | ops::OP_STEPS_SUMMARY
                | ops::OP_STEPS_HOSTS
                | ops::OP_STEPS_CONTEXT
                | ops::OP_SPEED_READ
                | ops::OP_RUNS_LIST
                | ops::OP_RUNS_ROWS
                | ops::OP_RUNS_DETAIL
                | ops::OP_RUNS_SUBSCRIBE
        ) {
            if let Err((code, message)) =
                step_feed::require_read_permission(&request.method, route.may_read_feed)
            {
                return refusal(&code, message);
            }
            // Flow admission does not replace the principal check on run reads.
            if request.method == ops::OP_RUNS_SUBSCRIBE {
                return astrocyte_module::runs_feed::subscribe(
                    &self.state,
                    request.params,
                    &ctx,
                    self.subscriptions_stopping.subscribe(),
                )
                .await;
            }
            if request.method == ops::OP_STEPS_SUBSCRIBE {
                return step_feed::subscribe(
                    &self.state,
                    request.params,
                    &ctx,
                    self.subscriptions_stopping.subscribe(),
                )
                .await;
            }
        }
        let method = request.method.as_str();
        let answer = self.answer(method, request.params, &route);
        let outcome = if is_mutating_operation(method) {
            answer.await
        } else {
            abandoned_read::stop_reads_when(ctx.cancellation_token(), answer).await
        };
        route_reply::finish(method, outcome)
    }

    /// Open subscriptions can be held for hours, so they get a pool of
    /// their own and can never take the slots the other operations need.
    /// The pool has a few slots more than the subscription limit, so a
    /// subscription over the limit still gets a slot to be refused in.
    fn request_pools(&self) -> RequestPools {
        RequestPools::new().with_long_held(step_feed::MAX_FEED_SUBSCRIPTIONS + 4, classify_request)
    }

    async fn on_draining(&self, _reason: RouteCloseReason, _deadline: std::time::SystemTime) {
        self.subscriptions_stopping.send_replace(true);
    }

    async fn on_bind(&self, request: &RouteBindRequest) -> BindDecision {
        let flow = request
            .scope
            .as_ref()
            .and_then(|stamp| stamp.attributes.flow_id.clone());
        let may_read_feed =
            step_feed::may_read_feed(request.principal.as_ref(), &request.identity.harness);
        self.routes.record_bind(
            request.handle,
            RouteBind {
                flow,
                may_read_feed,
                may_check_restore: request.scope.is_none()
                    && matches!(request.principal, Some(Principal::Direct)),
                verdict_format: request.consumer_capabilities.as_ref().map_or_else(
                    ops::VerdictFormat::default,
                    |caps| ops::VerdictFormat {
                        open_spend_limit: caps
                            .iter()
                            .any(|cap| cap == cortexkit_role_budget::OPEN_SPEND_LIMIT_CONSUMER),
                        limits_known: caps
                            .iter()
                            .any(|cap| cap == cortexkit_role_budget::LIMITS_KNOWN_CONSUMER),
                        spending_unsettled: caps
                            .iter()
                            .any(|cap| cap == cortexkit_role_budget::SPENDING_UNSETTLED_CONSUMER),
                    },
                ),
                principal: request.principal.clone(),
                paired_device: fleet_admission::paired_device(request),
                is_computer_peer: fleet_admission::is_computer_peer(request),
                is_from_computer: fleet_admission::is_from_computer(request),
            },
        );
        BindDecision::accept()
    }

    async fn on_route_gone(&self, handle: &RouteHandle) {
        self.routes.forget(*handle);
    }

    async fn health(&self) -> HealthReport {
        self.health_answer().await.into_parts().0
    }

    async fn health_answer(&self) -> HealthAnswer {
        health::answer(&self.state.public_projection())
    }

    async fn on_connection_end(&self, end: ConnectionEnd) {
        self.subscriptions_stopping.send_replace(true);
        note_connection_end(&self.connection_end, end);
        self.routes.clear();
        if let Some(shutdown) = &self.shutdown {
            shutdown.begin(
                how_serving_ended(Ok(()), &self.connection_end),
                &self.subscriptions_stopping,
            );
            let outcome = shutdown.finish(&self.state).await;
            if hook_exits_process(end) {
                close_budget(&self.state, &outcome, Some(end));
            }
            finish_connection_end(end, &outcome);
        }
    }
}

fn is_mutating_operation(name: &str) -> bool {
    ops::LEDGER_WRITE_OPERATIONS.contains(&name) || ops::is_budget_operation(name)
}

/// Gates the nine direct ledger writes through daemon operator confirmation.
/// Without it, any program that runs as the person could lower the recorded
/// spending and so get past a limit. There is no setting to turn it off,
/// because such a program could change that setting, too. A direct write is
/// refused wherever the daemon can't confirm that the person is there.
fn ledger_write_confirmation_required() -> bool {
    true
}

/// What a write will change, in words for the person who is asked. The daemon
/// puts it after "approve a request from Spending Tracker:". It holds
/// identifiers and amounts, never free-form reasons, notes, credentials,
/// statement paths or the full request. Each identifier is bounded, so that
/// every part of the sentence stays visible within the daemon's limit.
fn ledger_write_summary(request: &RouteRequest) -> String {
    let params = &request.params;
    let short = |field: &str, absent: &str, max: usize| {
        let Some(text) = params[field].as_str() else {
            return absent.to_owned();
        };
        let mut chars = text
            .chars()
            .map(|ch| if ch.is_control() { ' ' } else { ch });
        let mut short: String = chars.by_ref().take(max - 1).collect();
        if chars.next().is_some() {
            short.push('…');
        }
        short
    };
    let target = |field: &str| short(field, "(not given)", 60);
    let money = |field: &str, exponent: u64| {
        let currency = short("currency", "(no currency)", 5);
        match params[field].as_i64() {
            Some(units) => format!("{} {currency}", decimal(units, exponent)),
            None => format!("(no amount) {currency}"),
        }
    };
    let sentence = match request.method.as_str() {
        ops::OP_EVENT_INGEST => format!(
            "add a call to your recorded spending, reported by {} as {}",
            target("producer"),
            target("producer_ref")
        ),
        ops::OP_CORRECTION_INGEST => format!(
            "change the recorded cost of call {} by {}",
            target("event_id"),
            money("amount_nanos", 9)
        ),
        ops::OP_CHARGEABILITY_SETTLE => format!(
            "mark call {} as {}",
            target("event_id"),
            short("to_state", "(not given)", 20).replace('_', " ")
        ),
        ops::OP_STATEMENT_IMPORT => format!(
            "import a statement of {}, account {}",
            target("provider"),
            target("account_ref")
        ),
        ops::OP_SUBSCRIPTION_SET => format!(
            "add a plan that you pay for: {} {}, {} per {}, account {}",
            short("provider", "(no provider)", 24),
            short("plan_name", "(no name)", 24),
            money(
                "recurring_cost_minor",
                params["amount_exponent"].as_u64().unwrap_or(0)
            ),
            short("period", "(no period)", 6),
            target("account_ref")
        ),
        ops::OP_SUBSCRIPTION_CLOSE => format!(
            "end a plan that was entered by hand: {}, account {}",
            target("provider"),
            target("account_ref")
        ),
        ops::OP_EVENT_REPRICE => {
            format!("work out the price of call {} again", target("event_id"))
        }
        ops::OP_BASIS_CORRECT => format!(
            "count call {} as {}",
            target("event_id"),
            match params["corrected_basis"].as_str() {
                Some("metered_api") => "pay per use",
                Some("subscription_included") => "covered by a plan",
                _ => "paid in an unknown way",
            }
        ),
        ops::OP_MULTIPLIER_RECOMPUTE => format!(
            "measure again what {} plans were worth on {}",
            short("quota_provider", "all", 60),
            target("observation_day")
        ),
        // A write without a sentence of its own is still named.
        method => method.to_owned(),
    };
    sentence.chars().take(200).collect()
}

/// `units` of 10^-`exponent` as a decimal with at least two places.
fn decimal(units: i64, exponent: u64) -> String {
    let places = exponent.min(18) as usize;
    let digits = format!("{:0>1$}", units.unsigned_abs(), places + 1);
    let (whole, fraction) = digits.split_at(digits.len() - places);
    let sign = if units < 0 { "-" } else { "" };
    format!("{sign}{whole}.{:0<2}", fraction.trim_end_matches('0'))
}

mod request_params {
    use std::{collections::HashSet, fmt};

    use serde::{de, Deserialize, Deserializer};
    use serde_json::{value::RawValue, Value};

    pub(super) fn decode(params: &RawValue) -> serde_json::Result<Value> {
        // A Value would collapse repeated fields before a typed decoder could
        // refuse them. Check names first without changing how scalars are decoded.
        serde_json::from_str::<UniqueFields>(params.get())?;
        serde_json::from_str(params.get())
    }

    struct UniqueFields;

    impl<'de> Deserialize<'de> for UniqueFields {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            deserializer.deserialize_any(Self)
        }
    }

    impl<'de> de::Visitor<'de> for UniqueFields {
        type Value = Self;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a JSON value with no repeated object fields")
        }

        fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
            let mut names = HashSet::new();
            while let Some(name) = map.next_key::<String>()? {
                if !names.insert(name) {
                    return Err(de::Error::custom("duplicate operation parameter field"));
                }
                map.next_value::<Self>()?;
            }
            Ok(self)
        }

        fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self, A::Error> {
            while seq.next_element::<Self>()?.is_some() {}
            Ok(self)
        }

        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self, E> {
            Ok(self)
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self, E> {
            Ok(self)
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self, E> {
            Ok(self)
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self, E> {
            Ok(self)
        }
        fn visit_str<E: de::Error>(self, _: &str) -> Result<Self, E> {
            Ok(self)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self, E> {
            Ok(self)
        }
    }
}

#[derive(Debug, Deserialize)]
struct RequestEnvelope<'a> {
    method: String,
    #[serde(borrow)]
    params: Option<&'a serde_json::value::RawValue>,
}

struct RouteRequest {
    method: String,
    params: Value,
}

fn refusal(code: &str, message: String) -> HandlerOutcome {
    HandlerOutcome::Error {
        code: code.to_string(),
        message,
    }
}

/// Use the same envelope as dispatch, so whitespace, member order and escapes
/// cannot put a watch in the ordinary pool. The frame reader scans but doesn't
/// materialize params; that work belongs to the scheduled handler.
fn classify_request(body: &[u8]) -> RequestClass {
    match serde_json::from_slice::<RequestEnvelope<'_>>(body)
        .ok()
        .as_ref()
        .map(|request| request.method.as_str())
    {
        Some(ops::OP_STEPS_SUBSCRIBE) => RequestClass::long_held().with_op(ops::OP_STEPS_SUBSCRIBE),
        Some(ops::OP_RUNS_SUBSCRIBE) => RequestClass::long_held().with_op(ops::OP_RUNS_SUBSCRIBE),
        Some(ops::OP_LIMITS_SUBSCRIBE) => {
            RequestClass::long_held().with_op(ops::OP_LIMITS_SUBSCRIBE)
        }
        _ => RequestClass::default_pool(),
    }
}

fn decode_route_request(body: &[u8]) -> Result<RequestEnvelope<'_>, HandlerOutcome> {
    serde_json::from_slice(body).map_err(|error| {
        refusal(
            "invalid_request",
            format!("request body not decodable: {error}"),
        )
    })
}

impl RequestEnvelope<'_> {
    fn decode_params(self) -> Result<RouteRequest, HandlerOutcome> {
        let params = self
            .params
            .map_or(Ok(Value::Null), request_params::decode)
            .map_err(|error| {
                if ops::is_budget_operation(&self.method) {
                    route_reply::budget_malformed("params")
                } else {
                    refusal("malformed", error.to_string())
                }
            })?;
        Ok(RouteRequest {
            method: self.method,
            params,
        })
    }
}

/// Decode and dispatch one unary request body, as `AstrocyteHandler::handle`
/// does for every operation except the subscription.
#[cfg(test)]
fn handle_route_request(
    state: &Arc<SharedState>,
    body: &[u8],
    flow: Option<String>,
) -> HandlerOutcome {
    match decode_route_request(body) {
        Ok(request) => {
            let route = RouteBind {
                flow,
                ..RouteBind::default()
            };
            if let Some(refused) = fleet_admission::refuse_share_route(&request.method, &route) {
                return refused;
            }
            if let Some(refused) =
                refuse_unsupported_flow_operation(&request.method, route.flow.as_deref())
            {
                return refused;
            }
            if let Some(refused) = refuse_budget_principal(&request.method, None) {
                return refused;
            }
            let request = match request.decode_params() {
                Ok(request) => request,
                Err(refusal) => return refusal,
            };
            let method = request.method.as_str();
            let outcome = dispatch_route_request(state, method, request.params, &route);
            route_reply::finish(method, outcome)
        }
        Err(refusal) => refusal,
    }
}

/// One routed unary request, checked against the route's flow and
/// dispatched. The unary handler checks the encoded read result before the
/// serve helper sends it on the request's own route and correlation id.
fn dispatch_route_request(
    state: &Arc<SharedState>,
    method: &str,
    params: Value,
    route: &RouteBind,
) -> HandlerOutcome {
    if let Some(refused) = fleet_admission::refuse_share_route(method, route) {
        return refused;
    }
    if let Some(refused) = fleet_admission::refuse_computer_route(method, route) {
        return refused;
    }
    if method == ops::OP_SHARE_READ {
        return fleet_admission::dispatch_share_read(state, params);
    }
    if let Some(refused) = refuse_unsupported_flow_operation(method, route.flow.as_deref()) {
        return refused;
    }
    if let Some(refused) = fleet_admission::refuse_flow_fleet(method, &params, route) {
        return refused;
    }
    // Dispatch performs synchronous SQLite work and may bridge the fusiform
    // socket through its current-thread runtime. Leave the daemon executor
    // before entering that blocking boundary.
    let outcome = tokio::task::block_in_place(|| ops::dispatch(state, method, params));
    route_reply::from_dispatch(method, outcome)
}

/// Flow admission precedes dispatch and the principal-specific read handlers,
/// so an unlisted operation cannot touch the ledger or open a subscription.
fn refuse_unsupported_flow_operation(method: &str, flow: Option<&str>) -> Option<HandlerOutcome> {
    let flow_id = flow?;
    if ops::is_budget_operation(method) {
        return refuse_budget_principal(method, None);
    }
    (!ops::FLOW_OPERATION_NAMES.contains(&method)).then(|| {
        refusal(
            "flow_scopes_unsupported",
            format!("{method} is not served to a flow (flow {flow_id})"),
        )
    })
}

fn refuse_budget_principal(method: &str, principal: Option<&Principal>) -> Option<HandlerOutcome> {
    (ops::is_budget_operation(method) && !is_module_itself(principal)).then(|| {
        refusal(
            cortexkit_role_budget::NOT_PERMITTED,
            "Budget operations require a reserved module principal".into(),
        )
    })
}

/// Whether a module of this computer makes the call on its own account.
/// Connected Devices never does: it relays calls of phones and other computers
/// under its own principal.
fn is_module_itself(principal: Option<&Principal>) -> bool {
    matches!(principal, Some(Principal::Reserved { module_id }) if module_id != "callosum")
}

/// Ledger writes come from this computer: from a module, or from a program
/// whose write the person confirms. The manifest offers no write to paired
/// devices, but the ledger doesn't rely on the relay to keep to that. A caller
/// the daemon couldn't identify is refused, too, because nobody would be asked.
fn refuse_ledger_writer(method: &str, principal: Option<&Principal>) -> Option<HandlerOutcome> {
    (ops::LEDGER_WRITE_OPERATIONS.contains(&method)
        && !is_module_itself(principal)
        && !matches!(principal, Some(Principal::Direct)))
    .then(|| {
        refusal(
            "not_permitted",
            "Ledger writes are accepted only from programs and modules of this computer".into(),
        )
    })
}

/// The manifest is the public operation authority. Its operation entries and
/// the versioned schema artifact are assembled from one closed name list.
///
/// No `bindings` block. subc-protocol 0.19 made it optional because the daemon
/// reads it on no production path, and the block this used to carry declared
/// `StorageScope::Project` for a store that is machine-global -- a value chosen
/// to satisfy a required field, not to describe the module. Absent is the
/// honest form until the daemon reads it and the enum can say what is true.
///
/// `consumes` and `self_signals` describe the possible peer calls: see
/// [`declared_consumers`] and [`self_signal_declarations`].
fn manifest(module_id: &str) -> ModuleManifest {
    for operation in ops::FLOW_OPERATION_NAMES {
        assert!(
            ops::PUBLIC_OPERATION_NAMES.contains(&operation) && !is_mutating_operation(operation),
            "flow operation {operation} must be a public, non-mutating operation"
        );
    }
    let operations = ops::PUBLIC_OPERATION_NAMES
        .iter()
        .map(|name| ManagementOperation {
            name: (*name).to_string(),
            kind: if is_mutating_operation(name) {
                ManagementOperationKind::Mutate
            } else {
                ManagementOperationKind::Query
            },
            description: Some(format!("Astrocyte operation {name}.")),
        })
        .collect();
    // Provenance is derived at build time by crates/astrocyte-module/build.rs,
    // which resolves HEAD from .git without spawning git and asks git only
    // whether the tree is clean. A clean tree publishes the sha; a dirty tree
    // DECLINES it (a sha that does not describe the bytes is worse than none);
    // no git binary means the sha was derived but its cleanliness was not, and
    // the open reason enum says exactly that rather than "never derived",
    // which would be false.
    let revision = env!("CK_ASTROCYTE_BUILD_GIT_SHA");
    let build_git_sha_source = match env!("CK_ASTROCYTE_BUILD_TREE_STATE") {
        "clean" => BuildGitShaSource::Git {
            revision,
            tree_state: GitTreeState::Clean,
        },
        "dirty" => BuildGitShaSource::Git {
            revision,
            tree_state: GitTreeState::Dirty,
        },
        "unknown" => BuildGitShaSource::NeverDerived,
        "no_git_dir" => BuildGitShaSource::NoGitDir,
        state => panic!("crates/astrocyte-module/build.rs emitted unknown tree state {state:?}"),
    };
    let store_schema_version = MIGRATIONS
        .iter()
        .map(|migration| migration.version)
        .max()
        .expect("MIGRATIONS is never empty")
        .to_string();
    let mut provenance = build_provenance_from_source(
        build_git_sha_source,
        Some(env!("CK_ASTROCYTE_BUILD_LOCK_DIGEST")),
        Some(&store_schema_version),
    )
    .expect("crates/astrocyte-module/build.rs emitted invalid manifest provenance");
    if env!("CK_ASTROCYTE_BUILD_TREE_STATE") == "unknown" {
        provenance.build_git_sha_absence_reason = Some(
            BuildGitShaAbsenceReason::ForwardCompatibleUnknown("tree_state_unknown".to_string()),
        );
    }
    ModuleManifest::builder(module_id.to_string(), env!("CARGO_PKG_VERSION").to_string())
        .registration_channel(true)
        .display_name(Some("Spending Tracker".to_string()))
        .expect("Spending Tracker is a valid module display name")
        .module_name(Some("Astrocyte".to_string()))
        .expect("Astrocyte is a valid module name")
        .icon("chart-line")
        .expect("chart-line is a valid Lucide icon name")
        // Astrocyte reads the logs and databases of the tools it tracks without loading their code.
        .hosts_third_party_code(false)
        // The `claustrum` entry asks the vault for `list` grants on the model,
        // search, media and embedding sign-in categories, which it applies when this first-party
        // module registers, so no one has to grant them by hand. The Tracker
        // reads those sign-ins' metadata (plans, cost settings, allowances, never
        // key material) to price usage and apply monthly allowances. The vault
        // skips a grant with any field besides `category` and `operation`.
        .provider_declarations(Some(
            serde_json::from_value(json!({
            "claustrum": {
                "v": 1,
                "grants": [
                    {"category": "llm-provider", "operation": "list"},
                    {"category": "web-search", "operation": "list"},
                    {"category": "media-provider", "operation": "list"},
                    {"category": "embedding-provider", "operation": "list"}
                ]
            },
            "callosum": {
                "version": 1,
                "phone_operations": [
                    {"surface": "management", "name": ops::OP_CACHE_SESSIONS, "audience": ["app"],
                     "title": "Chats with cache data", "description": "List the chats whose use of the prompt cache was recorded."},
                    {"surface": "management", "name": ops::OP_CACHE_STEPS, "audience": ["app", "phone"],
                     "title": "Cache use of a chat", "description": "Show for each request how much of the prompt came from the cache."},
                    {"surface": "management", "name": ops::OP_STEPS_READ, "audience": ["app", "phone"],
                     "title": "Recent requests", "description": "Read the latest model requests of the chats, with tokens and cache use."},
                    {"surface": "management", "name": ops::OP_STEPS_SUMMARY, "audience": ["app"],
                     "title": "Recent chat activity", "description": "Read recent activity and cache use for the selected chats."},
                    {"surface": "management", "name": ops::OP_STEPS_HOSTS, "audience": ["app"],
                     "title": "Chat history hosts", "description": "Find the hosts that have recent requests or history for one chat."},
                    {"surface": "management", "name": ops::OP_STEPS_CONTEXT, "audience": ["app", "phone"],
                     "title": "Chat context", "description": "Show recent and earlier requests together with their cache use."},
                    {"surface": "management", "name": ops::OP_STEPS_SUBSCRIBE, "audience": ["app", "phone"],
                     "title": "New requests", "description": "Tell when a chat has made another model request."},
                    {"surface": "management", "name": ops::OP_SPEED_READ, "audience": ["app"],
                     "title": "Output speed", "description": "Read how many tokens per second this computer's agents produce."},
                    {"surface": "management", "name": ops::OP_LIMITS_STATUS, "audience": ["app", "phone"],
                     "title": "Spending limits", "description": "Show each limit and what is spent today and this month."},
                    {"surface": "management", "name": ops::OP_ALLOWANCE_LEFT, "audience": ["app", "phone"],
                     "title": "Free usage left", "description": "Show how much monthly free usage each API key has left."},
                    {"surface": "management", "name": ops::OP_LIMITS_MEDIA_CHECK, "audience": ["app", "phone"],
                     "title": "Limits for media", "description": "Check whether an image, video or voice job fits the limits."},
                    {"surface": "management", "name": ops::OP_LIMITS_EVENTS, "audience": ["app", "phone"],
                     "title": "Limit history", "description": "List when a limit stopped a request or asked for approval."},
                    {"surface": "management", "name": ops::OP_LIMITS_SUBSCRIBE, "audience": ["app", "phone"],
                     "title": "Limit updates", "description": "Tell when spending or a limit has changed."},
                    {"surface": "management", "name": ops::OP_REPORT, "audience": ["app", "phone"],
                     "title": "Spending report", "description": "Read spending totals and trends."},
                    {"surface": "management", "name": ops::OP_FIRST_RECORDED, "audience": ["app"],
                     "title": "First recorded request", "description": "Read when request tracking began."},
                    {"surface": "management", "name": ops::OP_OVERVIEW, "audience": ["app"],
                     "title": "Spending overview", "description": "Read spending charts, changes and breakdowns for the selected periods."},
                    {"surface": "management", "name": ops::OP_QUOTA_HISTORY, "audience": ["app", "phone"],
                     "title": "Quota history", "description": "Read recorded quota usage over time."},
                    {"surface": "management", "name": ops::OP_MULTIPLIER_REPORT, "audience": ["app", "phone"],
                     "title": "Multiplier report", "description": "Read the latest and past subscription multiplier measurements."},
                    {"surface": "management", "name": ops::OP_RUNS_LIST, "audience": ["app", "phone"],
                     "title": "Run list", "description": "List runs and their recorded usage and costs."},
                    {"surface": "management", "name": ops::OP_RUNS_ROWS, "audience": ["app", "phone"],
                     "title": "Selected runs", "description": "Refresh usage and costs for selected runs."},
                    {"surface": "management", "name": ops::OP_RUNS_DETAIL, "audience": ["app", "phone"],
                     "title": "Run details", "description": "Read a run's usage and costs with call pages or a whole-run pricing summary."},
                    {"surface": "management", "name": ops::OP_RUNS_SUBSCRIBE, "audience": ["app", "phone"],
                     "title": "Run updates", "description": "Watch for changes to runs and their costs."}
                ]
            }}))
            .expect("provider declarations are an object of objects"),
        ))
        .role_declarations(fleet_admission::peer_sharing_declaration())
        .trust_tier(Some(TrustTier::FirstParty))
        // A listed operation lets the daemon skip the prompt for the trusted
        // desktop app. Every write still asks through `confirm_operation`, so
        // an unlisted one keeps its prompt everywhere.
        .confirm_operations(Some(
            ops::ROUTINE_LEDGER_WRITE_OPERATIONS
                .iter()
                .map(|name| (*name).to_string())
                .collect(),
        ))
        .flow_operations(Some(
            ops::FLOW_OPERATION_NAMES
                .iter()
                .map(|name| (*name).to_string())
                .collect(),
        ))
        .provides(vec![ProviderRole::ManagementSurface {
            // `subc_client_rs::serve` runs each request in its own task, so
            // calls are already concurrent: writes serialize on the writer
            // fence and reads share the read connection's lock. Declaring it
            // lets a held `usage.steps.subscribe` coexist with other calls,
            // which relays such as callosum require before exposing a watch.
            concurrency: Concurrency::ModuleManaged,
            operations,
            config_schema: ops::operation_schemas(),
            observability: Vec::new(),
            identity_scope: Vec::new(),
        }])
        // A device with step access switched off must not regain it through
        // the smaller read when the computer is upgraded.
        .operation_requires(ops::OP_STEPS_SUMMARY, vec![ops::OP_STEPS_READ.into()])
        .expect("the summary and the feed read are management operations")
        .operation_requires(
            ops::OP_STEPS_HOSTS,
            vec![ops::OP_STEPS_READ.into(), ops::OP_CACHE_STEPS.into()],
        )
        .expect("the host inventory and both pair reads are management operations")
        .operation_requires(
            ops::OP_STEPS_CONTEXT,
            vec![ops::OP_STEPS_READ.into(), ops::OP_CACHE_STEPS.into()],
        )
        .expect("the context page requires both history and live steps")
        .operation_requires(ops::OP_FIRST_RECORDED, vec![ops::OP_REPORT.into()])
        .expect("spend.first_recorded has a valid spend.report requirement")
        .operation_requires(ops::OP_OVERVIEW, vec![ops::OP_REPORT.into()])
        .expect("spend.overview has a valid spend.report requirement")
        // Watches hold a request until cancellation; all other reads are unary.
        .operation_delivery(std::collections::BTreeMap::from([
            (
                ops::OP_STEPS_SUBSCRIBE.to_string(),
                OperationDelivery::WATCH,
            ),
            (ops::OP_RUNS_SUBSCRIBE.to_string(), OperationDelivery::WATCH),
            (ops::OP_LIMITS_SUBSCRIBE.to_string(), OperationDelivery::WATCH),
        ]))
        .consumes(declared_consumers())
        // `watermark.get` is the one operation of `log-read-watermark/v1`.
        // `bind-no-project/v1` says no route's project is read at bind (only
        // the principal, the harness and the scope's flow id and peer class),
        // so the daemon sends none. `scope-federated/v1` asks the daemon to
        // pass Connected Devices' federated scope facts on relayed routes; the
        // Tracker reads only their `peer_class`, to tell another computer
        // (served only the spending-figures share) from a phone or paired
        // desktop, whose access stays keyed on the principal and harness.
        // subc-protocol keeps capability claims in this block's `provides`,
        // apart from the role declarations in the manifest's own `provides`.
        .capabilities(Some(CapabilityDeclarations {
            provides: vec![
                LOG_READ_WATERMARK_V1.to_string(),
                "doctor/v1".to_string(),
                cortexkit_role_media::USAGE_INCOMPLETE_CAPABILITY.to_string(),
                cortexkit_role_budget::CONTRACT.to_string(),
                cortexkit_role_budget::BUDGET_MEDIA_CAPABILITY.to_string(),
                cortexkit_role_budget::MEDIA_OUTPUT_FACTS_CAPABILITY.to_string(),
                cortexkit_role_budget::BUDGET_CARD_WAIT_CAPABILITY.to_string(),
                cortexkit_role_budget::BUDGET_UNPRICED_CAPABILITY.to_string(),
                cortexkit_role_budget::BUDGET_UNPRICED_EXTEND_CAPABILITY.to_string(),
                cortexkit_role_budget::BUDGET_RUN_ESTIMATE_CAPABILITY.to_string(),
                cortexkit_role_budget::BUDGET_STRICT_PLACEMENT_CAPABILITY.to_string(),
                cortexkit_role_budget::BUDGET_RUN_APPROVAL_CAPABILITY.to_string(),
                cortexkit_role_budget::BUDGET_RUN_APPROVAL_PLACEMENT_CAPABILITY.to_string(),
                cortexkit_role_budget::BUDGET_RELEASE_UNUSED_CAPABILITY.to_string(),
                cortexkit_role_budget::LIMITS_KNOWN_CAPABILITY.to_string(),
                "usage-steps-summary/v1".to_string(),
                "usage-steps-summary/v2".to_string(),
                "usage-runs-summary/v1".to_string(),
                "analytics-origin/v1".to_string(),
                "shared-credit-history/v1".to_string(),
                "budget-screen/v1".to_string(),
                subc_protocol::scope::BIND_NO_PROJECT_CAPABILITY.to_string(),
                subc_protocol::scope::FLOW_SCOPES_CAPABILITY.to_string(),
                subc_protocol::scope::SCOPE_FEDERATED_CAPABILITY.to_string(),
            ],
            requires: Vec::new(),
            must_never_reach: Vec::new(),
        }))
        .self_signals(Some(self_signal_declarations()))
        .provenance(Some(provenance))
        .build()
}

/// The modules astrocyte can call during this connection. Fusiform, insula
/// and ckbus use attested routes in every configuration. The bus reader
/// authenticates with ckbus to follow runners' step events and quota notices.
/// BROCA never is: its usage is read from its store, not over subc.
/// Claustrum is always called for subscription tiers with a list-only grant.
/// Reload can enable calls to Colliculus without sending a new HELLO.
/// Cingulate is used when spend settings and its catalog capabilities allow cards.
/// Attribution publishers are polled on scheduled refreshes (not the shorter
/// pricing-only cycles) in every configuration;
/// an absent or refusing publisher does not degrade ledger health.
fn declared_consumers() -> Vec<ConsumerRole> {
    let of: Vec<String> = [
        "fusiform",
        "insula",
        "ckbus",
        "callosum",
        "claustrum",
        "colliculus",
        "prefrontal",
        "basal",
        "magic-context",
        "entorhinal",
        "cingulate",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    vec![ConsumerRole::ServiceClient { of }]
}

/// Every call astrocyte can make against another module's surface during the
/// connection. The list is always present, even when empty, because a present
/// list is a survey answer: it claims to be complete, and an empty one claims
/// astrocyte touches no other surface.
///
/// The harness readers and BROCA's store reader are deliberately absent. They
/// read local files the producers write; they call no module and shape no
/// module's surface.
///
/// Names are stable identifiers that analysts key on; do not rename them.
fn self_signal_declarations() -> Vec<SelfSignalDeclaration> {
    // The tick interval bounds fallback polling and discovery retries.
    let tick_cadence = || SignalCadence::Derived {
        source: "desired_config.poll_interval_secs".to_string(),
    };
    let mut declarations = Vec::new();
    {
        // insula is the module that tells self-generated traffic from real
        // traffic, so this poll is the entry it most needs to see.
        declarations.push(SelfSignalDeclaration {
            name: "astrocyte-insula-usage-poll".to_string(),
            kind: SelfSignalKind::Poller,
            effect: SelfSignalEffect::Observe,
            anchored_to: SignalAnchor::FixedInterval,
            cadence: Some(tick_cadence()),
            domain: Some("insula".to_string()),
            note: Some("usage.get on owed snapshots; healthy-bus backstop is ten minutes or one cadence before the freshness horizon, whichever is sooner. Without the bus, poll every refresher tick.".to_string()),
        });
        declarations.push(SelfSignalDeclaration {
            name: "astrocyte-insula-quota-body".to_string(),
            kind: SelfSignalKind::Poller,
            effect: SelfSignalEffect::Observe,
            anchored_to: SignalAnchor::Event {
                event: "insula.quota_sampled".to_string(),
            },
            cadence: None,
            domain: Some("insula".to_string()),
            note: Some(
                "events_get fetches the immutable body of an in-sequence quota notice.".to_string(),
            ),
        });
    }
    // The bus reader follows runners' step events and quota notices.
    declarations.push(SelfSignalDeclaration {
        name: "astrocyte-ckbus-credentials".to_string(),
        kind: SelfSignalKind::Poller,
        effect: SelfSignalEffect::Mutate,
        anchored_to: SignalAnchor::Event { event: "quota_bus_session".to_string() },
        cadence: None,
        domain: Some("ckbus".to_string()),
        note: Some("ckbus.credential, ckbus.credential_renew and ckbus.nonce_sign authenticate the bus reader for runner step events and quota notices; failures retry with bounded backoff.".to_string()),
    });
    declarations.push(SelfSignalDeclaration {
        name: "astrocyte-ckbus-hub-credentials".to_string(),
        kind: SelfSignalKind::Poller,
        effect: SelfSignalEffect::Mutate,
        anchored_to: SignalAnchor::Event { event: "fleet_totals_hub_session".to_string() },
        cadence: None,
        domain: Some("ckbus".to_string()),
        note: Some("ckbus.hub_credential, ckbus.hub_credential_renew and ckbus.nonce_sign authenticate a separate hub connection for fleet spend totals.".to_string()),
    });
    declarations.push(SelfSignalDeclaration {
        name: "astrocyte-callosum-spend-totals-name".to_string(),
        kind: SelfSignalKind::Poller,
        effect: SelfSignalEffect::Observe,
        anchored_to: SignalAnchor::Event { event: "fleet_totals_publish".to_string() },
        cadence: None,
        domain: Some("callosum".to_string()),
        note: Some("callosum.identity_read supplies the optional computer name before a fleet totals publication. The bus reader reuses the result for up to 55 seconds; failures do not block publishing.".to_string()),
    });
    {
        // Rate lookups are reads (Observe) driven by events, not by a clock,
        // so the anchor is the event and there is no cadence to declare.
        //
        // Kind: `Poller`, the kind for a read of another surface. `Busy` is
        // reserved for drain-quiescence gauges and must not be used for
        // work that is not one; `Sweep`, `Cron`, `Keepalive`, `Watchdog` and
        // `Heartbeat` describe other shapes; `Other` is the decoder's
        // fallback for kinds it does not know, so a reader would treat it as
        // unclassified. The `Event` anchor is what tells a reader this poller
        // is event-driven rather than periodic.
        declarations.push(SelfSignalDeclaration {
            name: "astrocyte-fusiform-catalog-lookup".to_string(),
            kind: SelfSignalKind::Poller,
            effect: SelfSignalEffect::Observe,
            anchored_to: SignalAnchor::Event {
                event: "usage_event_needs_rate".to_string(),
            },
            cadence: None,
            domain: Some("fusiform".to_string()),
            note: Some(
                "One catalog.get per usage event that needs a vendor rate, not batched: \
                 each event the pricing pass takes from its queue or coverage backfill, \
                 and each spend.event.reprice or spend.basis.correct request. Skipped \
                 for events that are subscription-covered, not metered, undated, \
                 missing a quantity or model identity, or before the catalog's history \
                 boundary."
                    .to_string(),
            ),
        });
        // Rate lookups need the catalog's history boundary first, and that
        // boundary is read from catalog.status, with a catalog.get fallback
        // for older producers. Discovery runs at startup and once per tick
        // until it succeeds. That retry is periodic and has no
        // triggering event, so it is declared separately.
        declarations.push(SelfSignalDeclaration {
            name: "astrocyte-fusiform-history-status".to_string(),
            kind: SelfSignalKind::Poller,
            effect: SelfSignalEffect::Observe,
            anchored_to: SignalAnchor::FixedInterval,
            cadence: Some(tick_cadence()),
            domain: Some("fusiform".to_string()),
            note: Some(
                "One catalog.status at startup, repeated once per refresher tick \
                 only until the history boundary is discovered; silent afterwards."
                    .to_string(),
            ),
        });
        declarations.push(SelfSignalDeclaration {
            name: "astrocyte-fusiform-history-probe".to_string(),
            kind: SelfSignalKind::Poller,
            effect: SelfSignalEffect::Observe,
            anchored_to: SignalAnchor::FixedInterval,
            cadence: Some(tick_cadence()),
            domain: Some("fusiform".to_string()),
            note: Some(
                "One pre-history catalog.get per discovery attempt only when catalog.status \
                 omits the boundary; silent after discovery."
                    .to_string(),
            ),
        });
        let daily = || {
            Some(SignalCadence::Literal {
                interval_ms: 86_400_000,
            })
        };
        declarations.push(SelfSignalDeclaration {
            name: "astrocyte-fusiform-plan-prices".to_string(),
            kind: SelfSignalKind::Poller,
            effect: SelfSignalEffect::Observe,
            anchored_to: SignalAnchor::FixedInterval,
            cadence: daily(),
            domain: Some("fusiform".to_string()),
            note: Some(
                "Reads plan.prices for each provider day valued by the daily subscription \
                 multiplier or by spend.multiplier.recompute."
                    .to_string(),
            ),
        });
        declarations.push(SelfSignalDeclaration {
            name: "astrocyte-fusiform-multiplier-rates".to_string(),
            kind: SelfSignalKind::Poller,
            effect: SelfSignalEffect::Observe,
            anchored_to: SignalAnchor::FixedInterval,
            cadence: daily(),
            domain: Some("fusiform".to_string()),
            note: Some(
                "One catalog.get per model in a quota provider's measured pools, per \
                 quota provider per UTC day, to value that day's multiplier \
                 observation at list prices, and the same set again for each quota \
                 provider a spend.multiplier.recompute request recomputes."
                    .to_string(),
            ),
        });
    }
    declarations.push(SelfSignalDeclaration {
        name: "astrocyte-colliculus-usage-read".to_string(),
        kind: SelfSignalKind::Poller,
        effect: SelfSignalEffect::Observe,
        anchored_to: SignalAnchor::FixedInterval,
        cadence: Some(tick_cadence()),
        domain: Some("colliculus".to_string()),
        note: Some(
            "Only while Colliculus ingestion is enabled: usage.read on each full \
                 refresher tick, paging within a bounded drain; usage.ack follows each \
                 committed page, and only for a sequence this process has read."
                .to_string(),
        ),
    });
    for publisher in astrocyte_core::attribution::Publisher::ALL {
        declarations.push(SelfSignalDeclaration{
            name:format!("astrocyte-{}-{}",publisher.module(),publisher.read_name().replace('.',"-")),
            kind:SelfSignalKind::Poller,effect:SelfSignalEffect::Observe,
            anchored_to:SignalAnchor::FixedInterval,cadence:Some(tick_cadence()),
            domain:Some(publisher.module().into()),
            note:Some(format!("{} on each full refresher tick, paging from the durable cursor. Terminal suffixes replay without writes; refusals retry next tick without changing health.",publisher.read_name())),
        });
    }
    declarations
}

/// One line naming this build: the crate version, then the commit build.rs
/// stamped and whether the working tree matched it when it was built.
fn version_line() -> String {
    let commit = match (
        env!("CK_ASTROCYTE_BUILD_GIT_SHA"),
        env!("CK_ASTROCYTE_BUILD_TREE_STATE"),
    ) {
        ("", _) => "commit unknown".to_string(),
        (sha, "clean") => format!("commit {sha}"),
        (sha, "dirty") => format!("commit {sha}, built from a dirty tree"),
        (sha, _) => format!("commit {sha}, tree state unknown"),
    };
    format!("ck-astrocyte {} ({commit})", env!("CARGO_PKG_VERSION"))
}

fn parse_check_config_arg(
    args: impl IntoIterator<Item = OsString>,
) -> Result<Option<PathBuf>, ModuleError> {
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        if arg == "--check-config" {
            let value = args.next().ok_or_else(|| {
                ModuleError::Message(
                    "--check-config <path>: validate a Spending Tracker settings file offline"
                        .into(),
                )
            })?;
            return Ok(Some(PathBuf::from(value)));
        }
    }
    Ok(None)
}

fn parse_subc_arg(args: impl IntoIterator<Item = OsString>) -> Result<PathBuf, ModuleError> {
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        if arg == "--subc" {
            let value = args
                .next()
                .ok_or_else(|| ModuleError::Message("--subc requires a path argument".into()))?;
            return Ok(PathBuf::from(value));
        }
    }
    Err(ModuleError::Message(
        "missing required --subc <connection-file> argument".into(),
    ))
}

#[derive(Clone, Debug)]
enum ModuleError {
    Message(String),
}

impl fmt::Display for ModuleError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Message(message) => write!(formatter, "{message}"),
        }
    }
}

impl Error for ModuleError {}

#[cfg(test)]
#[path = "runs_vectors/check.rs"]
mod runs_v2_vector_check;

#[cfg(test)]
mod tests {
    mod copy_restore;
    use std::collections::HashMap;
    mod open_spend_limit;
    use super::*;
    mod budget_clean_close;
    mod budget_run_approval;
    mod health_wire;
    mod ledger_confirmation;
    mod legacy_app_read_errors;
    #[cfg(unix)]
    mod registration_shutdown;
    mod restore_here;
    mod step_hosts;
    mod store_compatibility;
    use crate::test_support::{self as refresher, test_state, HANG_GUARD};

    #[test]
    fn healthy_metrics_omit_degraded_reason_and_degraded_metrics_carry_it() {
        use crate::health::health_metrics;
        use astrocyte_module::state::{Health, SpendHealth};
        let healthy = health_metrics(&Health {
            status: SpendHealth::Ok,
            degraded_reason: None,
            summary: None,
            causes: None,
            capacity_runtime: Value::Null,
            spend_last_attempt_ms: Some(1),
            multiplier_plan_refusal: Some("plan.prices refused".into()),
            catalog_trust: Some(json!({"reason":"catalog_withdrawn","since_ms":5})),
        });
        assert!(
            healthy.get("degradedReason").is_none(),
            "a healthy report must omit degradedReason, not send null: {healthy}"
        );
        assert_eq!(healthy["spendLastAttemptMs"], 1);
        assert_eq!(
            healthy["multiplier"],
            json!({"state":"retrying","reason":"plan.prices refused"})
        );
        assert_eq!(
            healthy["catalogTrust"],
            json!({"reason":"catalog_withdrawn","since_ms":5}),
            "a withdrawal is reported without degrading health"
        );
        let degraded = health_metrics(&Health {
            status: SpendHealth::Degraded,
            degraded_reason: Some("ingest_freshness_unavailable".into()),
            summary: None,
            causes: None,
            capacity_runtime: Value::Null,
            spend_last_attempt_ms: None,
            multiplier_plan_refusal: None,
            catalog_trust: None,
        });
        assert_eq!(degraded["degradedReason"], "ingest_freshness_unavailable");
        assert!(degraded.get("multiplier").is_none());
        assert!(degraded.get("catalogTrust").is_none());
    }
    use cortexkit_role_llm_runner::watermark::{WatermarkReply, NOT_A_READ_SOURCE};
    use subc_protocol::{
        session::{ModuleControlRequest, ModuleControlResponse},
        ErrorBody, Flags, Frame, FrameType, ModuleHelloAckBody, ModuleHelloBody, Priority,
    };
    use subc_transport::{
        auth::authenticate_server,
        connection_file::{self, ConnectionInfo, Endpoint, KEY_LEN, SCHEMA_VERSION},
        read_frame, write_frame,
    };
    use tokio::{io::AsyncWriteExt, net::TcpStream};

    /// A stand-in daemon: a loopback listener and the connection file that
    /// names it, so the module's real serving path (the serve helper's
    /// connect, authentication and HELLO) runs unchanged in tests.
    pub(super) struct FakeDaemon {
        listener: tokio::net::TcpListener,
        connection: ConnectionInfo,
        pub(super) config: ModuleConfig,
        _directory: tempfile::TempDir,
    }

    impl FakeDaemon {
        pub(super) async fn start() -> Self {
            Self::start_on("127.0.0.1").await
        }

        /// Listen on `host`, written to the connection file exactly as given,
        /// so an IPv6 address stays unbracketed as the daemon writes it.
        pub(super) async fn start_on(host: &str) -> Self {
            let bind = if host.contains(':') {
                format!("[{host}]:0")
            } else {
                format!("{host}:0")
            };
            let listener = tokio::net::TcpListener::bind(bind).await.unwrap();
            let connection = ConnectionInfo {
                schema: SCHEMA_VERSION,
                wire_version: None,
                endpoints: vec![Endpoint {
                    host: host.into(),
                    port: listener.local_addr().unwrap().port(),
                }],
                key: vec![7; KEY_LEN],
                daemon_id: [9; 16],
                pid: std::process::id(),
                daemon_ver: "test".into(),
            };
            let directory = tempfile::TempDir::new().unwrap();
            let path = directory.path().join("subc-connection.json");
            connection_file::write_atomic(&path, &connection).unwrap();
            Self {
                listener,
                connection,
                config: ModuleConfig {
                    connection_file_path: path,
                    module_id: DEFAULT_MODULE_ID.to_string(),
                },
                _directory: directory,
            }
        }

        /// Accept the module's connection, authenticate it and read its HELLO.
        pub(super) async fn accept(&self) -> (TcpStream, ModuleHelloBody) {
            let (mut stream, _) = tokio::time::timeout(HANG_GUARD, self.listener.accept())
                .await
                .expect("the module never connected")
                .unwrap();
            authenticate_server(
                &mut stream,
                &self.connection.key,
                &self.connection.daemon_id,
                &self.connection.daemon_ver,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
            let hello = next_frame(&mut stream).await;
            assert_eq!(hello.header.ty, FrameType::Hello);
            (stream, serde_json::from_slice(&hello.body).unwrap())
        }

        /// Accept, authenticate, read HELLO and answer HELLO_ACK.
        pub(super) async fn accept_and_ack(&self) -> TcpStream {
            let (mut stream, _) = self.accept().await;
            send(&mut stream, hello_ack()).await;
            stream
        }
    }

    pub(super) async fn send(stream: &mut TcpStream, frame: Frame) {
        write_frame(stream, &frame).await.unwrap();
        stream.flush().await.unwrap();
    }

    /// The module's next frame. A module that closes the connection instead
    /// fails the test. On the module's GOODBYE the stand-in closes its
    /// sending side, as a real daemon does: a module that stops itself waits
    /// for that close (within its drain budget) before it closes its socket.
    pub(super) async fn next_frame(stream: &mut TcpStream) -> Frame {
        let frame = tokio::time::timeout(HANG_GUARD, read_frame(stream))
            .await
            .expect("no frame from the module")
            .unwrap()
            .expect("the module closed the connection");
        if frame.header.ty == FrameType::Goodbye && frame.header.channel == 0 {
            let _ = stream.shutdown().await;
        }
        frame
    }

    /// Read until the module's GOODBYE, which `next_frame` answers by
    /// closing the stand-in's side.
    async fn read_until_goodbye(stream: &mut TcpStream) {
        while next_frame(stream).await.header.ty != FrameType::Goodbye {}
    }

    /// Read until the module closes its side, then close this one, as a
    /// daemon does when a module ends the connection without GOODBYE.
    async fn close_when_the_module_closes(mut stream: TcpStream) {
        tokio::time::timeout(HANG_GUARD, async {
            while let Ok(Some(_)) = read_frame(&mut stream).await {}
        })
        .await
        .expect("the module never closed the connection");
        drop(stream);
    }

    pub(super) fn hello_ack() -> Frame {
        Frame::build(
            FrameType::HelloAck,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            1,
            serde_json::to_vec(&ModuleHelloAckBody {
                negotiated_ver: subc_protocol::PROTOCOL_VERSION,
                subc_ops: Vec::new(),
                subc_capabilities: Vec::new(),
                storage: None,
                machine_id: None,
                resume_token: None,
            })
            .unwrap(),
        )
        .unwrap()
    }

    pub(super) fn control_request(corr: u64, body: Vec<u8>) -> Frame {
        Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Passive, false),
            0,
            0,
            corr,
            body,
        )
        .unwrap()
    }

    pub(super) fn route_frame(
        ty: FrameType,
        channel: u16,
        epoch: u32,
        corr: u64,
        body: Vec<u8>,
    ) -> Frame {
        Frame::build(
            ty,
            Flags::new(false, Priority::Interactive, false),
            channel,
            epoch,
            corr,
            body,
        )
        .unwrap()
    }

    /// A bind from a local app: the daemon's `Direct` principal.
    pub(super) fn bind_body(channel: u16, epoch: u32, flow_id: Option<&str>) -> Vec<u8> {
        bind_body_as(
            channel,
            epoch,
            flow_id,
            subc_protocol::Principal::Direct,
            "h",
        )
    }

    /// A bind with the principal the daemon attested and the identity's
    /// harness, where Callosum names the device (`fed-phone:<fingerprint>`).
    pub(super) fn bind_body_as(
        channel: u16,
        epoch: u32,
        flow_id: Option<&str>,
        principal: subc_protocol::Principal,
        harness: &str,
    ) -> Vec<u8> {
        use subc_protocol::scope::{ScopeAttributes, ScopeKind, ScopeStamp};
        use subc_protocol::{BindIdentity, Principal, RouteTarget};
        let scope = flow_id.map(|flow_id| {
            ScopeStamp::new(
                Principal::Reserved {
                    module_id: "prefrontal".to_string(),
                },
                "scope-1",
                1,
                ScopeKind::Worker,
            )
            .with_attributes(ScopeAttributes::new().with_flow_id(Some(flow_id.to_string())))
            .with_owner_authorized(true)
        });
        serde_json::to_vec(&ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch,
            target: RouteTarget::ManagementSurface {
                module_id: DEFAULT_MODULE_ID.to_string(),
            },
            identity: BindIdentity::new(harness, "s"),
            principal: Some(principal),
            consumer_capabilities: None,
            role_versions: None,
            admission_facts: None,
            scope,
            call_mode: None,
        })
        .unwrap()
    }

    /// Bind a route the way the daemon does, and wait for the module's ACK.
    /// The serve helper drops requests on a route it has not bound.
    pub(super) async fn bind(stream: &mut TcpStream, channel: u16, epoch: u32, corr: u64) {
        send(
            stream,
            control_request(corr, bind_body(channel, epoch, None)),
        )
        .await;
        loop {
            let reply = next_frame(stream).await;
            if reply.header.channel == 0 && reply.header.corr == corr {
                assert_eq!(reply.header.ty, FrameType::Response, "route.bind refused");
                return;
            }
        }
    }

    /// A refresher stand-in that idles until the serving owner stops it.
    /// Dropping the stand-in also stops it, so a test that fails before
    /// serving ends does not leave the thread running.
    pub(super) struct IdleRefresher(Arc<std::sync::atomic::AtomicBool>);

    impl IdleRefresher {
        pub(super) fn new() -> Self {
            Self(Arc::new(std::sync::atomic::AtomicBool::new(false)))
        }

        pub(super) fn starter(
            &self,
        ) -> impl FnOnce(
            Arc<SharedState>,
            Arc<std::sync::atomic::AtomicBool>,
        ) -> Result<RefresherThread, String>
               + Send
               + 'static {
            let forced = Arc::clone(&self.0);
            move |_, stop| {
                Ok(std::thread::spawn(move || {
                    while !stop.load(std::sync::atomic::Ordering::Relaxed)
                        && !forced.load(std::sync::atomic::Ordering::Relaxed)
                    {
                        std::thread::park_timeout(std::time::Duration::from_millis(10));
                    }
                    Ok(())
                }))
            }
        }
    }

    impl Drop for IdleRefresher {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Serve `state` against `daemon` on a spawned task with an idle
    /// refresher and no stop signal.
    fn serve_idle(
        daemon: &FakeDaemon,
        state: Arc<SharedState>,
        refresher: &IdleRefresher,
    ) -> tokio::task::JoinHandle<Result<LoopEnd, ModuleError>> {
        let config = ModuleConfig {
            connection_file_path: daemon.config.connection_file_path.clone(),
            module_id: daemon.config.module_id.clone(),
        };
        let starter = refresher.starter();
        tokio::spawn(async move {
            serve_module(&config, state, starter, std::future::pending::<()>()).await
        })
    }

    async fn served(
        serving: tokio::task::JoinHandle<Result<LoopEnd, ModuleError>>,
        what: &str,
    ) -> Result<LoopEnd, ModuleError> {
        tokio::time::timeout(HANG_GUARD, serving)
            .await
            .unwrap_or_else(|_| panic!("{what}"))
            .unwrap()
    }

    #[tokio::test]
    async fn hydration_keeps_executor_available_before_connecting() {
        let (pulse, pulsed) = std::sync::mpsc::channel();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            let _ = pulse.send(());
        });
        let hydrated = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let finished = Arc::clone(&hydrated);
        connect_after_startup(
            move || {
                pulsed
                    .recv_timeout(std::time::Duration::from_secs(1))
                    .expect("hydration blocked the executor");
                finished.store(true, std::sync::atomic::Ordering::SeqCst);
            },
            || async move {
                assert!(hydrated.load(std::sync::atomic::Ordering::SeqCst));
                Ok(())
            },
        )
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refresher_initialization_keeps_executor_available_before_hello() {
        let daemon = FakeDaemon::start().await;
        let (pulse, pulsed) = std::sync::mpsc::channel();
        let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let initialized = Arc::clone(&ready);
        let config = ModuleConfig {
            connection_file_path: daemon.config.connection_file_path.clone(),
            module_id: DEFAULT_MODULE_ID.into(),
        };
        let serving = tokio::spawn(async move {
            serve_module(
                &config,
                Arc::new(test_state()),
                move |_, stop| {
                    pulsed
                        .recv_timeout(std::time::Duration::from_secs(1))
                        .map_err(|_| "refresher initialization blocked the executor".to_string())?;
                    initialized.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(std::thread::spawn(move || {
                        while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                            std::thread::park_timeout(std::time::Duration::from_millis(10));
                        }
                        Ok(())
                    }))
                },
                std::future::pending::<()>(),
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let _ = pulse.send(());
        let stream = daemon.accept_and_ack().await;
        assert!(
            ready.load(std::sync::atomic::Ordering::SeqCst),
            "HELLO preceded initialization"
        );
        drop(stream);
        let result = served(serving, "serving did not end at EOF").await;
        assert!(matches!(result.unwrap(), LoopEnd::Eof));
    }

    /// The daemon writes an IPv6 endpoint unbracketed (`::1`), and the serve
    /// helper must still connect, authenticate and send HELLO to it.
    #[tokio::test(flavor = "multi_thread")]
    async fn unbracketed_ipv6_endpoint_connects_and_authenticates() {
        // A host without an IPv6 loopback can't run this test. Report it
        // instead of failing on the host's network setup.
        if let Err(error) = std::net::TcpListener::bind("[::1]:0") {
            eprintln!("skipped: this host has no IPv6 loopback ({error})");
            return;
        }
        let daemon = FakeDaemon::start_on("::1").await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::new(test_state()), &refresher);
        let (stream, hello) = daemon.accept().await;
        assert_eq!(hello.manifest.module_id, DEFAULT_MODULE_ID);
        drop(stream);
        // The connection closed before HELLO_ACK, which is a startup failure.
        assert!(served(serving, "serving did not end").await.is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn crashed_refresher_ends_serving_with_nonzero_exit() {
        for panic_thread in [true, false] {
            let daemon = FakeDaemon::start().await;
            let (crash, crashed) = std::sync::mpsc::channel::<()>();
            let config = ModuleConfig {
                connection_file_path: daemon.config.connection_file_path.clone(),
                module_id: DEFAULT_MODULE_ID.into(),
            };
            let serving = tokio::spawn(async move {
                serve_module(
                    &config,
                    Arc::new(test_state()),
                    move |_, _| {
                        Ok(std::thread::spawn(move || {
                            crashed.recv().unwrap();
                            if panic_thread {
                                panic!("injected refresher panic");
                            }
                            Ok(())
                        }))
                    },
                    std::future::pending::<()>(),
                )
                .await
            });
            let mut stream = daemon.accept_and_ack().await;
            crash.send(()).unwrap();
            // A stop on astrocyte's own account still says GOODBYE.
            loop {
                let frame = next_frame(&mut stream).await;
                if frame.header.ty == FrameType::Goodbye {
                    break;
                }
            }
            let result = served(serving, "serving must end when its refresher crashes").await;
            assert!(result
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("refresher"));
            assert_eq!(finish_process(result), std::process::ExitCode::FAILURE);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn panicked_leased_write_rolls_back_and_ends_serving_with_crash_cause() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        state
            .with_conn(|conn| {
                conn.execute_batch("CREATE TABLE crash_probe(id INTEGER)")
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        let panicking = Arc::clone(&state);
        assert!(
            tokio::task::spawn_blocking(move || panicking.panic_write_for_test())
                .await
                .is_err()
        );
        let reader = rusqlite::Connection::open(directory.path().join("ledger.db")).unwrap();
        let rows: i64 = reader
            .query_row("SELECT COUNT(*) FROM crash_probe", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 0, "the panicked transaction must roll back");
        // The crash stops serving on astrocyte's own account, which says GOODBYE.
        read_until_goodbye(&mut stream).await;
        let result = served(serving, "serving must end after a write panic").await;
        assert!(result.as_ref().unwrap_err().to_string().contains("crash"));
        assert_eq!(finish_process(result), std::process::ExitCode::FAILURE);
    }

    /// A reply larger than the daemon delivers is refused on the request's
    /// own route and correlation id with `frame_too_large`, carrying the
    /// reply's size and the limit, rather than being lost. The request names
    /// a method of 5 MiB, which the `unknown_method` refusal echoes back.
    #[tokio::test(flavor = "multi_thread")]
    async fn oversized_route_reply_is_refused_frame_too_large_on_its_own_correlation() {
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::new(test_state()), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind(&mut stream, 2, 3, 2).await;
        let method = "x".repeat(5 * 1024 * 1024);
        send(
            &mut stream,
            route_frame(
                FrameType::Request,
                2,
                3,
                42,
                serde_json::to_vec(&json!({ "method": method })).unwrap(),
            ),
        )
        .await;
        let response = next_frame(&mut stream).await;
        assert_eq!(
            (
                response.header.ty,
                response.header.channel,
                response.header.epoch,
                response.header.corr
            ),
            (FrameType::Error, 2, 3, 42)
        );
        assert!(response.body.len() < 1024);
        let body: ErrorBody = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(body.code, "frame_too_large");
        let detail = body.detail.expect("the refusal carries size and limit");
        assert_eq!(
            detail["limit"],
            json!(subc_protocol::MAX_DELIVERED_FRAME_LEN)
        );
        assert!(detail["size"].as_u64().unwrap() > 5 * 1024 * 1024);
        drop(stream);
        assert!(matches!(
            served(serving, "serving did not end at EOF").await,
            Ok(LoopEnd::Eof)
        ));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn handler_panic_replies_before_serving_ends_with_nonzero_exit() {
        let directory = tempfile::TempDir::new().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        state.panic_next_read_for_test();
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, state, &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind(&mut stream, 2, 3, 2).await;
        send(
            &mut stream,
            route_frame(
                FrameType::Request,
                2,
                3,
                43,
                serde_json::to_vec(&json!({"method": ops::OP_REPORT,
                    "params": {"grouping": [], "grain": "day", "timezone": "UTC"}}))
                .unwrap(),
            ),
        )
        .await;
        let response = next_frame(&mut stream).await;
        assert_eq!(
            (response.header.ty, response.header.corr),
            (FrameType::Error, 43)
        );
        let error: ErrorBody = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(error.code, "internal");
        close_when_the_module_closes(stream).await;
        let result = served(serving, "handler panic must end serving").await;
        assert!(result
            .as_ref()
            .unwrap_err()
            .to_string()
            .contains("route handler crashed"));
        assert_eq!(finish_process(result), std::process::ExitCode::FAILURE);
    }

    /// GOODBYE is the daemon's planned stop: serving ends cleanly with that
    /// cause, and the process exits 0.
    #[tokio::test(flavor = "multi_thread")]
    async fn daemon_goodbye_ends_serving_cleanly_and_exits_zero() {
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::new(test_state()), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        send(
            &mut stream,
            Frame::build(
                FrameType::Goodbye,
                Flags::new(false, Priority::Passive, false),
                0,
                0,
                0,
                Vec::new(),
            )
            .unwrap(),
        )
        .await;
        let result = served(serving, "serving did not end at GOODBYE").await;
        assert!(matches!(result, Ok(LoopEnd::Goodbye)), "{result:?}");
        assert_eq!(finish_process(result), std::process::ExitCode::SUCCESS);
    }

    /// A connection reset mid-stream is an error, not a deliberate stop: the
    /// process exits 1 so the supervisor restarts it as a failure. Windows
    /// reports a killed daemon this way, where Unix reports EOF.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reset_daemon_connection_ends_serving_with_nonzero_exit() {
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::new(test_state()), &refresher);
        let stream = daemon.accept_and_ack().await;
        // Linger zero makes the close send RST instead of FIN.
        stream.set_zero_linger().unwrap();
        drop(stream);
        let result = served(serving, "serving did not end at the reset").await;
        // A reset must end serving with an error, never a clean stop, so the
        // supervisor restarts the module. Which error text appears is not
        // pinned: usually it is the module's reset error, but on Windows a
        // reset can still surface from the serve helper as a frame I/O error
        // (os error 10054).
        assert!(result.is_err(), "a reset ended serving cleanly: {result:?}");
        assert_eq!(finish_process(result), std::process::ExitCode::FAILURE);
    }

    /// SIGTERM stops serving through the helper's stop handle: it says
    /// GOODBYE to the daemon and ends with the `sigterm` cause.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stop_signal_says_goodbye_and_ends_with_the_sigterm_cause() {
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let (signal, signalled) = tokio::sync::oneshot::channel::<()>();
        let config = ModuleConfig {
            connection_file_path: daemon.config.connection_file_path.clone(),
            module_id: DEFAULT_MODULE_ID.into(),
        };
        let starter = refresher.starter();
        let serving = tokio::spawn(async move {
            serve_module(&config, Arc::new(test_state()), starter, async move {
                let _ = signalled.await;
            })
            .await
        });
        let mut stream = daemon.accept_and_ack().await;
        signal.send(()).unwrap();
        loop {
            let frame = next_frame(&mut stream).await;
            if frame.header.ty == FrameType::Goodbye {
                break;
            }
        }
        let result = served(serving, "serving did not end after the stop signal").await;
        assert!(matches!(result, Ok(LoopEnd::Sigterm)), "{result:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reprice_management_frame_reaches_the_configured_live_catalog() {
        use crate::test_support::catalog::{event, CatalogPeer};
        use crate::test_support::{wait_until, Background};
        use std::sync::atomic::AtomicBool;

        let event_at = 1_000;
        let resolved_at_ms = 45_678;
        let peer = CatalogPeer::start(event_at - 1, 9, resolved_at_ms);
        let state = Arc::new(test_state());
        // Record before the refresher reads the fake catalog's empty basis
        // facts: a cold cache keeps the producer's metered basis.
        let event_id = crate::ops::dispatch(
            &state,
            crate::ops::OP_EVENT_INGEST,
            serde_json::to_value(event(event_at)).unwrap(),
        )
        .unwrap()["event_id"]
            .as_str()
            .unwrap()
            .to_string();
        state.install_test_catalog_path(peer.path.clone());
        let stop = Arc::new(AtomicBool::new(false));
        // The refresher's first loop iteration prices whatever is queued. If
        // the background pass priced this event first, the frame would find it
        // already priced and the frame's own resolution, the path under test,
        // would never run. Hold the pass for the whole test so the frame is
        // the only pricer; the guard releases the hold on drop.
        let _pricing_hold = refresher::hold_pricing_pass_for_test(&state);
        // Stopped and joined when the test ends, also when an assertion
        // fails first, so a failure does not leave the refresher running.
        let refresher_stop = Arc::clone(&stop);
        let refresher = Background::new(
            "the refresher",
            refresher::start_refresher(Arc::clone(&state), Arc::clone(&stop)).unwrap(),
            move || refresher_stop.store(true, std::sync::atomic::Ordering::Relaxed),
        );
        // The frame must resolve against the catalog the refresher installed,
        // so wait until discovery has installed it. Startup already makes the
        // first attempt before start_refresher returns, so this normally
        // observes it immediately; the bound turns a discovery regression
        // into a failure rather than a hang. Without an installed catalog the
        // frame would answer unpriced rows and the assertions below would
        // fail, so this wait changes no assertion's meaning.
        wait_until("the refresher installing the configured catalog", || {
            state.catalog_client().is_some()
        });
        let request = serde_json::to_vec(&json!({
            "method": crate::ops::OP_EVENT_REPRICE,
            "params": {"event_id": event_id}
        }))
        .unwrap();

        let outcome = crate::handle_route_request(&state, &request, None);

        let HandlerOutcome::Response(_) = outcome else {
            panic!("the reprice frame was refused: {outcome:?}");
        };
        let stored: (i64, i64) = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT COUNT(*),MIN(resolved_at_ms) FROM priced_charge WHERE outcome='priced'",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(stored, (5, resolved_at_ms));
        refresher.stop_and_join().unwrap();
        let requests = peer.finish();
        assert_eq!(requests[0]["name"], "catalog.status");
        assert_eq!(
            requests
                .get(1)
                .map(|request| &request["arguments"]["at_ms"]),
            Some(&json!(0)),
            "discovery's text probe must follow status: {requests:?}"
        );
        assert!(
            requests[2..]
                .iter()
                .any(|request| request["arguments"]["at_ms"] == event_at),
            "the frame's resolution never reached the configured catalog: {requests:?}"
        );
    }

    /// subc-protocol 0.19 made trust_tier and bindings optional, which turned
    /// both from compiler-enforced declarations into conventions: deleting the
    /// setter compiles and every other test stays green. This test is what
    /// defends the manifest's two claims -- trust_tier is declared because it
    /// is TRUE, bindings is absent because the old value was NOT -- so a tidy
    /// that removes the one or reinstates the other fails by name.
    /// The manifest is where a consumer reads which operations mutate the
    /// store, and that classification is a separate claim from the surface's
    /// size and from its name set. A test counting fifteen operations passes
    /// while a write is published as a read, and a test counting eight writes
    /// passes on the wrong eight -- so both sides are asserted BY NAME here.
    /// Moving any one name across the write/read boundary fails this test.
    #[test]
    fn manifest_publishes_the_writes_and_reads_by_name() {
        let manifest = manifest("astrocyte");
        let operations = manifest
            .provides
            .iter()
            .find_map(|role| match role {
                ProviderRole::ManagementSurface { operations, .. } => Some(operations),
                _ => None,
            })
            .expect("the manifest declares a management surface");
        let named = |kind: ManagementOperationKind| {
            operations
                .iter()
                .filter(|operation| operation.kind == kind)
                .map(|operation| operation.name.as_str())
                .collect::<std::collections::BTreeSet<_>>()
        };
        assert_eq!(
            named(ManagementOperationKind::Mutate),
            std::collections::BTreeSet::from([
                "budget.release",
                "budget.verdict",
                "budget.withdraw",
                "spend.basis.correct",
                "spend.chargeability.settle",
                "spend.correction.ingest",
                "spend.event.ingest",
                "spend.event.reprice",
                "spend.multiplier.recompute",
                "spend.statement.import",
                "spend.subscription.close",
                "spend.subscription.set",
            ])
        );
        assert_eq!(
            named(ManagementOperationKind::Query),
            std::collections::BTreeSet::from([
                "allowance.left",
                "spend.charge.explain",
                "spend.first_recorded",
                "spend.ledger.coverage",
                "spend.limits.events",
                "spend.limits.media_check",
                "spend.limits.status",
                "spend.limits.subscribe",
                "spend.multiplier.pace",
                "spend.multiplier.report",
                "spend.overview",
                "spend.reconcile",
                "spend.report",
                "spend.share.read",
                "spend.subscription.report",
                "spend.workclass.report",
                "usage.cache.sessions",
                "usage.cache.steps",
                "usage.runs.list",
                "usage.runs.rows",
                "usage.runs.detail",
                "usage.runs.subscribe",
                "spend.quota.history",
                "usage.speed.read",
                "usage.steps.read",
                "usage.steps.summary",
                "usage.steps.hosts",
                "usage.steps.context",
                "usage.steps.subscribe",
                "watermark.get",
                "restore.here",
            ])
        );
    }

    #[test]
    fn manifest_overview_publishes_the_operation_schema_without_the_capability() {
        let manifest = manifest("astrocyte");
        let (operations, schema) = manifest
            .provides
            .iter()
            .find_map(|role| match role {
                ProviderRole::ManagementSurface {
                    operations,
                    config_schema,
                    ..
                } => Some((operations, config_schema)),
                _ => None,
            })
            .unwrap();
        assert!(operations
            .iter()
            .any(|operation| operation.name == ops::OP_OVERVIEW));
        let params = &schema["operations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|operation| operation["name"] == ops::OP_OVERVIEW)
            .unwrap()["params"];
        assert_eq!(
            params["required"],
            serde_json::json!(["timezone", "current", "previous", "grain", "split", "lists"])
        );
        assert_eq!(
            params["properties"]["computers"]["enum"],
            serde_json::json!(["this", "fleet"])
        );
        let wire = serde_json::to_value(manifest).unwrap();
        assert_eq!(
            wire["operation_requires"][ops::OP_OVERVIEW],
            serde_json::json!([ops::OP_REPORT])
        );
        assert!(!wire["capabilities"]["provides"]
            .as_array()
            .unwrap()
            .iter()
            .any(|capability| capability == "spend-overview/v1"));
    }

    #[test]
    fn manifest_display_name_is_spend_ledger() {
        let manifest = manifest("astrocyte");
        assert_eq!(manifest.display_name.as_deref(), Some("Spending Tracker"));
        let wire = serde_json::to_value(&manifest).unwrap();
        assert_eq!(wire["display_name"], "Spending Tracker");
        assert_eq!(wire["icon"], "chart-line");
    }

    #[test]
    fn manifest_declares_first_party_and_no_bindings() {
        let manifest = manifest("astrocyte");
        assert_eq!(manifest.trust_tier, Some(TrustTier::FirstParty));
        assert!(
            manifest.bindings.is_none(),
            "bindings must stay absent: the only value the enum can express is false here"
        );
        // And on the wire, where a serialized default would be a fabrication.
        let wire = serde_json::to_value(&manifest).unwrap();
        assert_eq!(wire["module_id"], DEFAULT_MODULE_ID);
        assert_eq!(wire["trust_tier"], serde_json::json!("first_party"));
        assert!(
            wire.get("bindings").is_none(),
            "bindings serialized: {wire}"
        );
    }

    fn self_signal_names(manifest: &ModuleManifest) -> Vec<String> {
        manifest
            .self_signals
            .as_ref()
            .expect("self_signals is always declared")
            .iter()
            .map(|signal| signal.name.clone())
            .collect()
    }

    fn consumed_modules(manifest: &ModuleManifest) -> Vec<String> {
        manifest
            .consumes
            .iter()
            .flat_map(|role| match role {
                ConsumerRole::ServiceClient { of } => of.clone(),
                other => panic!("unexpected consumer role {other:?}"),
            })
            .collect()
    }

    fn expected_modules(base: &[&str]) -> Vec<String> {
        base.iter()
            .chain(
                [
                    "prefrontal",
                    "basal",
                    "magic-context",
                    "entorhinal",
                    "cingulate",
                ]
                .iter(),
            )
            .map(|name| (*name).into())
            .collect()
    }
    fn expected_signals(base: &[&str]) -> Vec<String> {
        base.iter()
            .chain(
                [
                    "astrocyte-prefrontal-attribution-read",
                    "astrocyte-basal-attribution-read",
                    "astrocyte-magic-context-attribution-read",
                    "astrocyte-entorhinal-placement-read",
                ]
                .iter(),
            )
            .map(|name| (*name).into())
            .collect()
    }

    #[test]
    fn attribution_manifest_declares_four_unconditional_read_pollers() {
        let manifest = manifest("astrocyte");
        let wire = serde_json::to_value(&manifest).unwrap();
        for (module, name) in [
            ("prefrontal", "astrocyte-prefrontal-attribution-read"),
            ("basal", "astrocyte-basal-attribution-read"),
            ("magic-context", "astrocyte-magic-context-attribution-read"),
            ("entorhinal", "astrocyte-entorhinal-placement-read"),
        ] {
            assert!(consumed_modules(&manifest)
                .iter()
                .any(|target| target == module));
            let signal = wire["self_signals"]
                .as_array()
                .unwrap()
                .iter()
                .find(|signal| signal["name"] == name)
                .expect("publisher read must be declared");
            assert_eq!(signal["domain"], module);
            assert_eq!(signal["kind"], "poller");
            assert_eq!(signal["effect"], "observe");
            assert_eq!(signal["anchored_to"], "fixed_interval");
            assert_eq!(
                signal["cadence"],
                json!({"derived":{"source":"desired_config.poll_interval_secs"}})
            );
        }
    }

    /// The self-signal list is a completeness claim, so every call astrocyte
    /// makes against another module under this configuration must be in it
    /// by name, and the consumers must be exactly the modules it calls.
    #[test]
    fn manifest_declares_every_peer_call_with_default_ingestion() {
        let manifest = manifest("astrocyte");
        assert_eq!(manifest.registration_channel, Some(true));
        assert_eq!(
            self_signal_names(&manifest),
            expected_signals(&[
                "astrocyte-insula-usage-poll",
                "astrocyte-insula-quota-body",
                "astrocyte-ckbus-credentials",
                "astrocyte-ckbus-hub-credentials",
                "astrocyte-callosum-spend-totals-name",
                "astrocyte-fusiform-catalog-lookup",
                "astrocyte-fusiform-history-status",
                "astrocyte-fusiform-history-probe",
                "astrocyte-fusiform-plan-prices",
                "astrocyte-fusiform-multiplier-rates",
                "astrocyte-colliculus-usage-read",
            ])
        );
        assert_eq!(
            consumed_modules(&manifest),
            expected_modules(&[
                "fusiform",
                "insula",
                "ckbus",
                "callosum",
                "claustrum",
                "colliculus"
            ])
        );
        let wire = serde_json::to_value(&manifest).unwrap();
        let signals = wire["self_signals"].as_array().unwrap();
        let lookup = signals
            .iter()
            .find(|signal| signal["name"] == "astrocyte-fusiform-catalog-lookup")
            .unwrap();
        assert_eq!(lookup["kind"], "poller");
        assert_eq!(lookup["effect"], "observe");
        assert_eq!(
            lookup["anchored_to"],
            json!({"event": {"event": "usage_event_needs_rate"}})
        );
        assert!(lookup.get("cadence").is_none(), "{lookup}");
        assert_eq!(lookup["domain"], "fusiform");
        let status = signals
            .iter()
            .find(|signal| signal["name"] == "astrocyte-fusiform-history-status")
            .unwrap();
        assert_eq!(status["kind"], "poller");
        assert_eq!(status["effect"], "observe");
        assert_eq!(status["anchored_to"], "fixed_interval");
        assert_eq!(status["domain"], "fusiform");
        assert!(status["note"].as_str().unwrap().contains("catalog.status"));
        let name_read = signals
            .iter()
            .find(|signal| signal["name"] == "astrocyte-callosum-spend-totals-name")
            .unwrap();
        assert_eq!(name_read["domain"], "callosum");
        assert_eq!(
            name_read["anchored_to"],
            json!({"event": {"event": "fleet_totals_publish"}})
        );
        assert!(name_read.get("cadence").is_none());
    }

    #[test]
    fn manifest_declares_daily_multiplier_calls_without_a_settings_declaration() {
        let manifest = manifest("astrocyte");
        let wire = serde_json::to_value(&manifest).unwrap();
        let plan_prices = wire["self_signals"]
            .as_array()
            .unwrap()
            .iter()
            .find(|signal| signal["name"] == "astrocyte-fusiform-plan-prices")
            .unwrap();
        assert_eq!(plan_prices["kind"], "poller");
        assert_eq!(plan_prices["effect"], "observe");
        assert_eq!(plan_prices["anchored_to"], "fixed_interval");
        assert_eq!(
            plan_prices["cadence"],
            json!({"literal": {"interval_ms": 86_400_000}})
        );
        assert_eq!(plan_prices["domain"], "fusiform");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn hello_manifest_is_the_same_with_ingestion_on_and_off() {
        let hello = |enabled| async move {
            let state = Arc::new(test_state());
            let mut desired = state.desired_config();
            desired.harness_ingest.enabled = enabled;
            state.publish_desired(desired, 7);
            let daemon = FakeDaemon::start().await;
            let refresher = IdleRefresher::new();
            let serving = serve_idle(&daemon, state, &refresher);
            let (mut stream, hello) = daemon.accept().await;
            send(&mut stream, hello_ack()).await;
            drop(stream);
            let _ = served(serving, "serving did not end at EOF").await;
            serde_json::to_value(hello.manifest).unwrap()
        };
        let enabled = hello(true).await;
        let disabled = hello(false).await;
        assert!(disabled["consumes"][0]["of"]
            .as_array()
            .unwrap()
            .contains(&json!("colliculus")));
        assert_eq!(disabled, enabled);
    }

    #[test]
    fn manifest_never_declares_a_broca_call() {
        // BROCA is read from its store, never called over subc.
        let manifest = manifest("astrocyte");
        assert!(!consumed_modules(&manifest)
            .iter()
            .any(|module| module == "broca"));
        assert!(!self_signal_names(&manifest)
            .iter()
            .any(|name| name.contains("broca")));
    }
    /// The quota fallback poll is a periodic observation, not a mutation.
    #[test]
    fn manifest_declares_the_quota_poll_cadence() {
        let manifest = manifest("astrocyte");
        let wire = serde_json::to_value(&manifest).unwrap();
        let poll = &wire["self_signals"][0];
        assert_eq!(poll["name"], "astrocyte-insula-usage-poll");
        assert_eq!(poll["kind"], "poller");
        assert_eq!(poll["effect"], "observe");
        assert_eq!(poll["anchored_to"], "fixed_interval");
        assert_eq!(
            poll["cadence"],
            json!({"derived": {"source": "desired_config.poll_interval_secs"}})
        );
        assert_eq!(poll["domain"], "insula");
    }

    #[test]
    fn manifest_describes_when_colliculus_is_called() {
        let wire = serde_json::to_value(manifest("astrocyte")).unwrap();
        let signal = wire["self_signals"]
            .as_array()
            .unwrap()
            .iter()
            .find(|signal| signal["name"] == "astrocyte-colliculus-usage-read")
            .unwrap();
        assert_eq!(signal["domain"], "colliculus");
        assert_eq!(signal["kind"], "poller");
        assert_eq!(signal["effect"], "observe");
        assert_eq!(signal["anchored_to"], "fixed_interval");
        assert_eq!(
            signal["cadence"],
            json!({"derived":{"source":"desired_config.poll_interval_secs"}})
        );
        let note = signal["note"].as_str().unwrap();
        for expected in [
            "Only while Colliculus ingestion is enabled",
            "usage.read",
            "usage.ack",
            "committed page",
        ] {
            assert!(note.contains(expected), "{note}");
        }
    }
    #[test]
    fn check_config_preflight_rejects_retired_catalog_file() {
        let path = std::env::temp_dir().join(format!(
            "astrocyte-check-unknown-{}.jsonc",
            std::process::id()
        ));
        std::fs::write(
            &path,
            br#"{"catalog_file":null,"harness_ingest":{"enabled":true,"exclude":[]}}"#,
        )
        .unwrap();
        assert!(check_config(&path, &mut Vec::new()).is_err());
        std::fs::remove_file(path).unwrap();
    }

    /// The deploy preflight names each `harness_ingest` refusal, so an
    /// operator reads which rule the file broke.
    #[test]
    fn check_config_names_each_harness_ingest_refusal() {
        let path = std::env::temp_dir().join(format!(
            "astrocyte-check-ingest-{}.jsonc",
            std::process::id()
        ));
        let document = |ingest: &str| format!(r#"{{"harness_ingest":{ingest}}}"#);
        for (ingest, needle) in [
            (
                r#"{"enabled":true,"exclude":["cluade-code"]}"#,
                "harness_ingest.exclude names unknown producer 'cluade-code'",
            ),
            (
                r#"{"enabled":true,"exclude":["omp","omp"]}"#,
                "harness_ingest.exclude names producer 'omp' more than once",
            ),
            (
                r#"{"enabled":true,"exclude":[],"only":[]}"#,
                "unknown field `only`",
            ),
        ] {
            std::fs::write(&path, document(ingest)).unwrap();
            let error = check_config(&path, &mut Vec::new())
                .unwrap_err()
                .to_string();
            assert!(
                error.contains("could not be decoded") && error.contains(needle),
                "{needle}: {error}"
            );
        }
        std::fs::remove_file(path).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn duplicate_subscription_fields_are_refused_without_writing() {
        let state = Arc::new(test_state());
        let request = br#"{"method":"spend.subscription.set","params":{
            "account_ref":"duplicate-date","provider":"anthropic","plan_name":"test plan",
            "recurring_cost_minor":100,"amount_exponent":2,"currency":"USD","period":"month",
            "effective_from":100,"effective_from":200}}"#;
        let outcome = handle_route_request(&state, request, None);
        let written: i64 = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM account_subscription WHERE account_ref='duplicate-date'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(
            written, 0,
            "the duplicate field reached the ledger: {outcome:?}"
        );
        assert!(matches!(outcome, HandlerOutcome::Error { code, .. } if code == "malformed"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn event_reprice_is_callable_from_a_management_surface_frame() {
        let state = Arc::new(test_state());
        let event = json!({
            "producer":"producer",
            "producer_lineage":"lineage",
            "producer_ref":"wire-reprice",
            "provider":"provider",
            "model":"model",
            "occurred_at_ms":10,
            "charge_basis":"metered_api",
            "measurements":[{
                "role":"input","unit":"token","kind":"raw","source":"usage",
                "quantity_units":1,"quantity_exponent":0
            }]
        });
        let event_id = ops::dispatch(&state, ops::OP_EVENT_INGEST, event).unwrap()["event_id"]
            .as_str()
            .unwrap()
            .to_string();
        let request = serde_json::to_vec(&json!({
            "method": ops::OP_EVENT_REPRICE,
            "params": {"event_id": event_id}
        }))
        .unwrap();

        let outcome = handle_route_request(&state, &request, None);

        let HandlerOutcome::Response(response) = outcome else {
            panic!("the reprice frame was refused: {outcome:?}");
        };
        let body: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(body["result"]["measurements_repriced"], 1);
        let reason: String = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT unpriced_reason FROM priced_charge WHERE event_key=(SELECT event_key FROM usage_event WHERE event_id=?1)",
                    [&event_id],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        // The test state has no catalog, so the stored reason must say nobody
        // looked — never fusiform's own "looked and found nothing" reason.
        assert_eq!(reason, "catalog_unconfigured");
    }

    /// Serving over TCP with a launch nonce must still return after EOF. The
    /// connection-end hook stops the refresher before that return; serving
    /// must not reconnect or wait for another daemon instead of stopping.
    #[tokio::test(flavor = "multi_thread")]
    async fn module_loop_returns_on_daemon_eof_rather_than_reconnecting_or_waiting() {
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::new(test_state()), &refresher);
        let stream = daemon.accept_and_ack().await;
        // The daemon goes away: drop our end. No GOODBYE, no route.closing --
        // the same thing a daemon cut looks like from the module's side.
        drop(stream);

        let result = served(
            serving,
            "serving did not return after the daemon's connection closed",
        )
        .await;
        assert!(
            matches!(result, Ok(LoopEnd::Eof)),
            "EOF is a clean return, not an error: {result:?}"
        );
    }

    /// A control request this build can't decode must be refused on its own
    /// correlation id while the module keeps serving. The real case is a
    /// newer daemon's `route.bind` whose scope carries an attribute this
    /// build's subc-protocol doesn't know (`ScopeAttributes` refuses unknown
    /// fields); an unknown control op takes the same decode path. The serve
    /// helper owns the refusal now; this test holds astrocyte to it.
    #[tokio::test(flavor = "multi_thread")]
    async fn undecodable_control_request_is_refused_and_the_module_keeps_serving() {
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::new(test_state()), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        send(
            &mut stream,
            control_request(7, br#"{"op":"route.future_op","flow_id":"x"}"#.to_vec()),
        )
        .await;
        send(
            &mut stream,
            control_request(8, br#"{"op":"health.check"}"#.to_vec()),
        )
        .await;

        // The refusal and the health answer, by correlation id: health is
        // answered on its own task.
        let mut replies = HashMap::new();
        while replies.len() < 2 {
            let frame = tokio::time::timeout(HANG_GUARD, read_frame(&mut stream))
                .await
                .expect("no reply: the module stopped serving after the bad request")
                .unwrap()
                .expect("connection closed: the module stopped serving after the bad request");
            if frame.header.channel == 0 {
                replies.insert(frame.header.corr, frame);
            }
        }
        assert_eq!(replies[&7].header.ty, FrameType::Error);
        let refusal: ErrorBody = serde_json::from_slice(&replies[&7].body).unwrap();
        assert_eq!(refusal.code, "invalid_request");
        assert_eq!(replies[&8].header.ty, FrameType::Response);
        assert!(
            matches!(
                serde_json::from_slice::<ModuleControlResponse>(&replies[&8].body).unwrap(),
                ModuleControlResponse::HealthCheck { .. }
            ),
            "the request after the refusal must still be answered"
        );
        assert!(
            !serving.is_finished(),
            "serving ended after a bad control request"
        );

        drop(stream);
        let result = served(serving, "serving did not end at EOF").await;
        assert!(matches!(result, Ok(LoopEnd::Eof)), "{result:?}");
    }

    /// A flow may use only the declared reads. The same write refused on a
    /// flow's route still works on an ordinary route, as the stored rows show.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_flow_stamped_route_may_call_only_declared_operations() {
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        let request = |channel: u16, corr: u64, body: Vec<u8>| {
            route_frame(FrameType::Request, channel, 1, corr, body)
        };
        let set = |account: &str| {
            serde_json::to_vec(&json!({"method": ops::OP_SUBSCRIPTION_SET, "params": {
                "account_ref": account, "provider": "provider", "plan_name": "plan",
                "recurring_cost_minor": 100, "currency": "USD", "amount_exponent": 2,
                "period": "month", "effective_from": 1}}))
            .unwrap()
        };
        let read = serde_json::to_vec(&json!({"method": ops::OP_REPORT, "params": {
            "grouping": [], "grain": "day", "timezone": "UTC"
        }}))
        .unwrap();

        // Channel 5 is a flow's route; channel 6 was opened without one.
        // Binds go on control channel 0. The serve helper handles control
        // frames in arrival order, so both binds are recorded before either
        // route's requests are dispatched.
        send(
            &mut stream,
            control_request(1, bind_body(5, 1, Some("flow-a"))),
        )
        .await;
        send(&mut stream, control_request(2, bind_body(6, 1, None))).await;
        send(&mut stream, request(5, 10, set("flow-acct"))).await;
        send(&mut stream, request(5, 11, read.clone())).await;
        send(&mut stream, request(6, 12, set("owner-acct"))).await;
        send(&mut stream, read_request(5, 14)).await;
        send(
            &mut stream,
            request(
                5,
                13,
                serde_json::to_vec(&json!({
                    "method": ops::OP_MULTIPLIER_PACE, "params": {"astrocyte_probe": true}
                }))
                .unwrap(),
            ),
        )
        .await;

        // Route replies are answered on their own tasks, so collect by corr.
        let mut replies = HashMap::new();
        while replies.len() < 5 {
            let reply = next_frame(&mut stream).await;
            if reply.header.channel != 0 {
                replies.insert(reply.header.corr, reply);
            } else {
                assert_eq!(reply.header.ty, FrameType::Response, "route.bind refused");
            }
        }
        let refused = &replies[&10];
        assert_eq!(
            refused.header.ty,
            FrameType::Error,
            "a flow's write was served"
        );
        let refusal: ErrorBody = serde_json::from_slice(&refused.body).unwrap();
        assert_eq!(refusal.code, "flow_scopes_unsupported");
        assert_eq!(refusal_code_of(&replies[&14]), "flow_scopes_unsupported");
        let pace_refusal: ErrorBody = serde_json::from_slice(&replies[&13].body).unwrap();
        assert_eq!(
            pace_refusal.code, "malformed",
            "a flow's pace request must reach dispatch"
        );
        assert!(pace_refusal.message.starts_with("multiplier pace params: "));
        assert_eq!(
            replies[&11].header.ty,
            FrameType::Response,
            "a flow's read was refused"
        );
        assert_eq!(
            replies[&12].header.ty,
            FrameType::Response,
            "a write on a route opened without a flow was refused: {}",
            String::from_utf8_lossy(&replies[&12].body)
        );
        let accounts: Vec<String> = state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare("SELECT account_ref FROM account_subscription ORDER BY account_ref")
                    .map_err(|error| error.to_string())?;
                let rows = statement
                    .query_map([], |row| row.get(0))
                    .map_err(|error| error.to_string())?;
                rows.collect::<Result<_, _>>()
                    .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(accounts, vec!["owner-acct".to_string()]);

        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// The flow allowlist must be checked before the principal-specific
    /// handlers, even when the principal would normally be allowed to read.
    async fn assert_flow_read_refused(method: &str, principal: Principal) {
        let state = Arc::new(test_state());
        store_thalamus_watermark(&state, 123);
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        record_now(&state, "s-1", "s-1:1").await;
        let through = state.step_feed().through();
        let changes = state.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        send(
            &mut stream,
            control_request(1, bind_body_as(5, 1, Some("flow-a"), principal, "h")),
        )
        .await;
        assert_eq!(
            frame_for(&mut stream, 0, 1).await.header.ty,
            FrameType::Response
        );
        send(&mut stream, request_frame(5, 10, method, json!({}))).await;
        let reply = frame_for(&mut stream, 5, 10).await;
        assert_eq!(refusal_code_of(&reply), "flow_scopes_unsupported");
        let refusal: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
        assert!(refusal.message.contains(method), "{}", refusal.message);
        if method == ops::OP_STEPS_READ {
            send(&mut stream, subscribe_request(5, 11)).await;
            let reply = frame_for(&mut stream, 5, 11).await;
            assert_eq!(refusal_code_of(&reply), "flow_scopes_unsupported");
        }
        assert_eq!(state.step_feed().open_subscriptions(), 0);
        assert_eq!(state.step_feed().through(), through);
        assert_eq!(
            state.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
            changes
        );
        let watermark: i64 = state
            .with_conn(|conn| {
                conn.query_row("SELECT MIN(watermark_ms) FROM read_watermark", [], |row| {
                    row.get(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(watermark, 123);
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_flow_stamped_feed_read_is_refused_before_dispatch() {
        assert_flow_read_refused(ops::OP_STEPS_READ, Principal::Direct).await;
        assert_flow_read_refused(ops::OP_STEPS_SUMMARY, Principal::Direct).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_flow_stamped_speed_read_is_refused_before_dispatch() {
        assert_flow_read_refused(ops::OP_SPEED_READ, Principal::Direct).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn runs_subscribe_flow_is_refused_before_dispatch() {
        assert_flow_read_refused(ops::OP_RUNS_SUBSCRIBE, Principal::Direct).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_flow_stamped_watermark_read_is_refused_before_dispatch() {
        assert_flow_read_refused(ops::OP_WATERMARK_GET, thalamus_harness()).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn budget_limit_events_identify_the_module_attested_at_bind() {
        let state = Arc::new(test_state());
        let mut desired = config::default_desired().config;
        desired.spend_limits = serde_json::from_value(json!({
            "project":{"fixture-project":{"day_usd": 1}}
        }))
        .unwrap();
        state.publish_desired(desired, 1);
        astrocyte_module::hydrate_startup(&state);

        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind_as(
            &mut stream,
            5,
            1,
            thalamus_harness(),
            "fixture-transport-name",
        )
        .await;
        send(
            &mut stream,
            request_frame(
                5,
                10,
                ops::OP_VERDICT,
                json!({
                    "request_id":"run", "kind":"model", "est_cost_nanos":2_000_000_000_u64,
                    "agent_id":"fixture-agent", "project_id":"fixture-project"
                }),
            ),
        )
        .await;
        let reply = answer_of(&frame_for(&mut stream, 5, 10).await);
        assert_eq!(reply["decision"], "refuse");
        state.with_budget_ledger(|ledger, _, _| {
            let event = ledger.events().values().next().unwrap();
            assert_eq!(event.spender_module, "thalamus-harness");
            assert_eq!(event.request_id, "run");
            assert_eq!(event.agent_id.as_deref(), Some("fixture-agent"));
            assert_eq!(event.project_id.as_deref(), Some("fixture-project"));
            assert_eq!(event.limit.scope, "project");
            assert_eq!(event.limit.scope_id, "fixture-project");
        });
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn budget_operations_admit_only_unscoped_reserved_modules() {
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind_as(&mut stream, 5, 1, Principal::Direct, "app").await;
        bind_as(&mut stream, 6, 2, thalamus_harness(), "thalamus").await;
        send(
            &mut stream,
            control_request(
                3,
                bind_body_as(7, 1, Some("flow-a"), thalamus_harness(), "thalamus"),
            ),
        )
        .await;
        assert_eq!(
            frame_for(&mut stream, 0, 3).await.header.ty,
            FrameType::Response
        );

        for (corr, method, params, expected) in [
            (
                10,
                ops::OP_VERDICT,
                json!({"request_id":"run", "kind":"model", "est_cost_nanos":1}),
                json!({"decision":"allow"}),
            ),
            (
                11,
                ops::OP_BUDGET_RELEASE,
                json!({"hold_id":"not-known"}),
                json!({"released":false}),
            ),
            (
                16,
                "budget.withdraw",
                json!({"request_id":"not-known"}),
                json!({"withdrawn":false}),
            ),
        ] {
            for channel in [5, 7] {
                send(
                    &mut stream,
                    request_frame(channel, corr, method, params.clone()),
                )
                .await;
                assert_eq!(
                    refusal_code_of(&frame_for(&mut stream, channel, corr).await),
                    "not_permitted"
                );
            }
            send(&mut stream, request_frame(6, corr, method, params)).await;
            assert_eq!(answer_of(&frame_for(&mut stream, 6, corr).await), expected);
        }

        for (corr, method, params, field) in [
            (
                12,
                ops::OP_VERDICT,
                json!({"est_cost_nanos":1,"project_root":"/retired"}),
                "project_root",
            ),
            (
                13,
                ops::OP_VERDICT,
                json!({"request_id":"run","kind":"model","est_cost_nanos":1.5}),
                "est_cost_nanos",
            ),
            (
                14,
                ops::OP_BUDGET_RELEASE,
                json!({"hold_id":null}),
                "hold_id",
            ),
            (
                17,
                "budget.withdraw",
                json!({"request_id":"not printable"}),
                "request_id",
            ),
            (
                18,
                "budget.withdraw",
                json!({"request_id":"run", "spender_module":"thalamus"}),
                "spender_module",
            ),
            (
                19,
                ops::OP_VERDICT,
                json!({"request_id":"not printable", "kind":"search", "est_cost_nanos":1}),
                "request_id",
            ),
        ] {
            send(&mut stream, request_frame(6, corr, method, params)).await;
            let reply = frame_for(&mut stream, 6, corr).await;
            assert_eq!(reply.header.ty, FrameType::Error);
            let refusal: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(refusal.code, "malformed");
            assert_eq!(refusal.detail, Some(json!({"field":field})));
        }
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn budget_strict_placement_serves_only_routing_and_validates_run_fields() {
        let state = Arc::new(test_state());
        let mut desired = config::default_desired().config;
        desired.spend_limits = serde_json::from_value(json!({"overall":{"day_usd":1}})).unwrap();
        state.publish_desired(desired, 1);
        astrocyte_module::hydrate_startup(&state);

        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind_as(
            &mut stream,
            5,
            1,
            Principal::Reserved {
                module_id: "striatum".into(),
            },
            "routing",
        )
        .await;
        bind_as(&mut stream, 6, 2, thalamus_harness(), "striatum").await;
        bind_as(
            &mut stream,
            7,
            3,
            Principal::Reserved {
                module_id: "ai-model-routing".into(),
            },
            "striatum",
        )
        .await;
        bind_as(&mut stream, 8, 4, Principal::Direct, "striatum").await;

        let placement = json!({"request_id":"placement", "kind":"model", "est_cost_nanos":1,
            "credential_id":"a", "strict_placement":true, "est_covers":"run"});
        send(
            &mut stream,
            request_frame(5, 10, ops::OP_VERDICT, placement.clone()),
        )
        .await;
        let placed = answer_of(&frame_for(&mut stream, 5, 10).await);
        assert_eq!(placed["decision"], "allow");
        let hold_id = placed["hold_id"].as_str().unwrap();
        let unpriced = json!({"request_id":"unpriced", "kind":"model", "strict_placement":true});
        send(&mut stream, request_frame(5, 9, ops::OP_VERDICT, unpriced)).await;
        assert_eq!(
            answer_of(&frame_for(&mut stream, 5, 9).await)["decision"],
            "allow"
        );
        send(
            &mut stream,
            request_frame(8, 8, ops::OP_VERDICT, placement.clone()),
        )
        .await;
        assert_eq!(
            refusal_code_of(&frame_for(&mut stream, 8, 8).await),
            "not_permitted"
        );

        for (corr, channel, method, params, field) in [
            (
                11,
                6,
                ops::OP_VERDICT,
                placement.clone(),
                "strict_placement",
            ),
            (
                12,
                7,
                ops::OP_VERDICT,
                placement.clone(),
                "strict_placement",
            ),
            (
                21,
                5,
                ops::OP_VERDICT,
                json!({"request_id":"step", "kind":"model", "est_cost_nanos":1,
                    "hold_id":hold_id, "strict_placement":true}),
                "strict_placement",
            ),
            (
                22,
                5,
                ops::OP_VERDICT,
                json!({"request_id":"placement", "kind":"model", "est_cost_nanos":1,
                    "credential_id":"a", "run_id":"run", "strict_placement":true}),
                "strict_placement",
            ),
            (
                23,
                5,
                ops::OP_VERDICT,
                json!({"request_id":"placement", "kind":"search", "est_cost_nanos":1,
                    "strict_placement":true}),
                "strict_placement",
            ),
            (
                24,
                5,
                ops::OP_VERDICT,
                json!({"request_id":"placement", "kind":"model", "est_cost_nanos":1,
                    "strict_placement":false}),
                "strict_placement",
            ),
            (
                13,
                6,
                ops::OP_VERDICT,
                json!({"request_id":"step", "kind":"model", "est_cost_nanos":1,
                    "credential_id":"key", "hold_id":hold_id, "run_id":""}),
                "run_id",
            ),
            (
                14,
                6,
                ops::OP_VERDICT,
                json!({"request_id":"step", "kind":"model",
                    "hold_id":hold_id, "run_id":"run"}),
                "run_id",
            ),
            (
                15,
                6,
                ops::OP_BUDGET_RELEASE,
                json!({"hold_id":hold_id, "ended_run_id":"run\n"}),
                "ended_run_id",
            ),
            (
                25,
                6,
                ops::OP_BUDGET_RELEASE,
                json!({"hold_id":hold_id, "spender_module":"broca"}),
                "spender_module",
            ),
        ] {
            send(&mut stream, request_frame(channel, corr, method, params)).await;
            let reply = frame_for(&mut stream, channel, corr).await;
            assert_eq!(reply.header.ty, FrameType::Error, "{field}");
            let refusal: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(refusal.code, "malformed");
            assert_eq!(refusal.detail, Some(json!({"field":field})));
        }

        let mut changed = placement;
        changed["credential_id"] = json!("b");
        send(&mut stream, request_frame(5, 16, ops::OP_VERDICT, changed)).await;
        assert_eq!(
            answer_of(&frame_for(&mut stream, 5, 16).await),
            json!({"decision":"placement_mismatch"})
        );
        send(
            &mut stream,
            request_frame(
                6,
                18,
                ops::OP_VERDICT,
                json!({"request_id":"placement",
                "kind":"model", "est_cost_nanos":0, "card":"never"}),
            ),
        )
        .await;
        assert_eq!(answer_of(&frame_for(&mut stream, 6, 18).await), placed);
        send(
            &mut stream,
            request_frame(6, 17, ops::OP_BUDGET_RELEASE, json!({"hold_id":hold_id})),
        )
        .await;
        assert_eq!(
            answer_of(&frame_for(&mut stream, 6, 17).await),
            json!({"released":true})
        );
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// The actual HELLO must admit the report before a daemon can open a
    /// flow's route. The bound route then returns the stored coverage.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_flow_stamped_subscription_report_is_advertised_and_served() {
        let state = Arc::new(test_state());
        state
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO usage_event (
                    event_id,producer,producer_lineage,producer_ref,occurred_at_ms,
                    recorded_at_ms,provider,account_ref,charge_basis
                 ) VALUES ('event-1','producer','lineage','event-1',10,10,
                           'provider','account','subscription_included')",
                    [],
                )
                .map_err(|error| error.to_string())?;
                Ok(())
            })
            .unwrap();
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let (mut stream, hello) = daemon.accept().await;
        let provides = &hello.manifest.capabilities.as_ref().unwrap().provides;
        assert!(provides
            .iter()
            .any(|capability| capability == subc_protocol::scope::FLOW_SCOPES_CAPABILITY));
        assert!(hello
            .manifest
            .flow_operations
            .as_ref()
            .is_some_and(|operations| operations
                .iter()
                .any(|operation| operation == ops::OP_SUBSCRIPTION_REPORT)));
        send(&mut stream, hello_ack()).await;
        send(
            &mut stream,
            control_request(1, bind_body(5, 1, Some("flow-a"))),
        )
        .await;
        assert_eq!(
            frame_for(&mut stream, 0, 1).await.header.ty,
            FrameType::Response
        );
        let changes = state.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        send(
            &mut stream,
            request_frame(5, 10, ops::OP_SUBSCRIPTION_REPORT, json!({})),
        )
        .await;
        let reply = frame_for(&mut stream, 5, 10).await;
        let report = answer_of(&reply);
        assert_eq!(report["rows"], json!([]));
        assert_eq!(report["coverage"]["events_total"], 1);
        assert_eq!(report["coverage"]["events_unpriced"], 1);
        assert_eq!(
            state.with_conn(|conn| Ok(conn.total_changes())).unwrap(),
            changes
        );
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// A `usage.steps.subscribe` request as a client opens it: flagged as a
    /// held-open subscription.
    fn subscribe_request(channel: u16, corr: u64) -> Frame {
        let mut frame = route_frame(
            FrameType::Request,
            channel,
            1,
            corr,
            serde_json::to_vec(&json!({"method": ops::OP_STEPS_SUBSCRIBE, "params": {}})).unwrap(),
        );
        frame.header.flags = Flags(frame.header.flags.0 | subc_protocol::FLAG_SUBSCRIPTION);
        frame
    }

    fn read_request(channel: u16, corr: u64) -> Frame {
        route_frame(
            FrameType::Request,
            channel,
            1,
            corr,
            serde_json::to_vec(&json!({"method": ops::OP_STEPS_READ, "params": {}})).unwrap(),
        )
    }

    fn request_frame(channel: u16, corr: u64, method: &str, params: Value) -> Frame {
        route_frame(
            FrameType::Request,
            channel,
            1,
            corr,
            serde_json::to_vec(&json!({"method":method,"params":params})).unwrap(),
        )
    }

    /// Bind channel `channel` as `principal` with identity harness `harness`.
    async fn bind_as(
        stream: &mut TcpStream,
        channel: u16,
        corr: u64,
        principal: subc_protocol::Principal,
        harness: &str,
    ) {
        send(
            stream,
            control_request(corr, bind_body_as(channel, 1, None, principal, harness)),
        )
        .await;
        let ack = frame_for(stream, 0, corr).await;
        assert_eq!(ack.header.ty, FrameType::Response, "route.bind refused");
    }

    /// The next frame for request `corr` on `channel`, skipping others.
    async fn frame_for(stream: &mut TcpStream, channel: u16, corr: u64) -> Frame {
        loop {
            let frame = next_frame(stream).await;
            if frame.header.channel == channel && frame.header.corr == corr {
                return frame;
            }
        }
    }

    fn notice_through(frame: &Frame) -> String {
        assert_eq!(
            frame.header.ty,
            FrameType::StreamData,
            "{}",
            String::from_utf8_lossy(&frame.body)
        );
        serde_json::from_slice::<Value>(&frame.body).unwrap()["through"]
            .as_str()
            .unwrap()
            .to_string()
    }

    async fn record_now(state: &Arc<SharedState>, session: &'static str, step_ref: &'static str) {
        let recording = Arc::clone(state);
        tokio::task::spawn_blocking(move || {
            step_feed::record_steps_for_test(
                &recording,
                "pi",
                &[step_feed::TestStep::now(session, step_ref)],
                false,
            )
            .unwrap();
        })
        .await
        .unwrap();
    }

    async fn wait_for_subscriptions(state: &SharedState, open: usize) {
        tokio::time::timeout(HANG_GUARD, async {
            while state.step_feed().open_subscriptions() < open {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the subscriptions never opened");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn spend_limits_reads_and_watch_are_routed_only_to_admitted_callers() {
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        let reserved = |module_id: &str| Principal::Reserved {
            module_id: module_id.into(),
        };
        for (channel, principal, harness) in [
            (5, Principal::Direct, "local"),
            (
                6,
                reserved("callosum"),
                "fed-app:fedcba9876543210fedcba9876543210",
            ),
            (
                7,
                reserved("callosum"),
                "fed-phone:0123456789abcdef0123456789abcdef",
            ),
            (8, reserved("prefrontal"), "prefrontal"),
        ] {
            bind_as(&mut stream, channel, u64::from(channel), principal, harness).await;
            send(
                &mut stream,
                request_frame(channel, 20, "spend.limits.status", json!({})),
            )
            .await;
            let reply = frame_for(&mut stream, channel, 20).await;
            assert_eq!(
                reply.header.ty,
                FrameType::Response,
                "{}",
                String::from_utf8_lossy(&reply.body)
            );
            let status: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(status["result"]["overall"]["day"]["priced_nanos"], 0);
            send(
                &mut stream,
                request_frame(
                    channel,
                    24,
                    ops::OP_ALLOWANCE_LEFT,
                    json!({"credentials":["unknown"]}),
                ),
            )
            .await;
            let allowance = frame_for(&mut stream, channel, 24).await;
            assert_eq!(allowance.header.ty, FrameType::Response);
            assert_eq!(
                serde_json::from_slice::<Value>(&allowance.body).unwrap()["result"]["keys"][0]
                    ["status"],
                "none"
            );

            let mut watch = request_frame(channel, 21, "spend.limits.subscribe", json!({}));
            watch.header.flags = Flags(watch.header.flags.0 | subc_protocol::FLAG_SUBSCRIPTION);
            send(&mut stream, watch).await;
            let reply = frame_for(&mut stream, channel, 21).await;
            assert_eq!(reply.header.ty, FrameType::StreamData);
            let notice: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(notice["events_cursor"], "c0");
            assert_eq!(
                notice["status_revision"],
                status["result"]["status_revision"]
            );

            send(
                &mut stream,
                request_frame(channel, 22, "spend.limits.events", json!({})),
            )
            .await;
            let reply = frame_for(&mut stream, channel, 22).await;
            assert_eq!(reply.header.ty, FrameType::Response);
            assert_eq!(
                serde_json::from_slice::<Value>(&reply.body).unwrap()["result"],
                json!({"rows":[],"through":"c0"})
            );

            send(
                &mut stream,
                request_frame(
                    channel,
                    23,
                    ops::OP_LIMITS_MEDIA_CHECK,
                    json!({"agent_id":"example-agent"}),
                ),
            )
            .await;
            let reply = frame_for(&mut stream, channel, 23).await;
            assert_eq!(reply.header.ty, FrameType::Response);
            let check: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(check["result"]["media"]["video"]["default"], true);
        }

        bind_as(
            &mut stream,
            9,
            9,
            reserved("callosum"),
            "fed-computer:remote",
        )
        .await;
        send(
            &mut stream,
            request_frame(9, 20, "spend.limits.status", json!({})),
        )
        .await;
        assert_eq!(
            refusal_code_of(&frame_for(&mut stream, 9, 20).await),
            "not_permitted"
        );
        send(
            &mut stream,
            request_frame(
                9,
                23,
                ops::OP_LIMITS_MEDIA_CHECK,
                json!({"agent_id":"example-agent"}),
            ),
        )
        .await;
        assert_eq!(
            refusal_code_of(&frame_for(&mut stream, 9, 23).await),
            "not_permitted"
        );
        send(
            &mut stream,
            request_frame(
                9,
                24,
                ops::OP_ALLOWANCE_LEFT,
                json!({"credentials":["unknown"]}),
            ),
        )
        .await;
        assert_eq!(
            refusal_code_of(&frame_for(&mut stream, 9, 24).await),
            "not_permitted"
        );

        bind_as(&mut stream, 11, 11, reserved("plexus"), "plexus").await;
        send(
            &mut stream,
            request_frame(
                11,
                24,
                ops::OP_ALLOWANCE_LEFT,
                json!({"credentials":["unknown"]}),
            ),
        )
        .await;
        assert_eq!(
            frame_for(&mut stream, 11, 24).await.header.ty,
            FrameType::Response
        );

        send(
            &mut stream,
            control_request(10, bind_body(10, 1, Some("flow-a"))),
        )
        .await;
        assert_eq!(
            frame_for(&mut stream, 0, 10).await.header.ty,
            FrameType::Response
        );
        for (method, params, expected) in [
            ("spend.limits.status", json!({}), FrameType::Response),
            (
                ops::OP_ALLOWANCE_LEFT,
                json!({"credentials":["unknown"]}),
                FrameType::Response,
            ),
            (
                ops::OP_LIMITS_MEDIA_CHECK,
                json!({"agent_id":"example-agent"}),
                FrameType::Response,
            ),
            ("spend.limits.events", json!({}), FrameType::Error),
            ("spend.limits.subscribe", json!({}), FrameType::Error),
        ] {
            send(&mut stream, request_frame(10, 20, method, params)).await;
            let reply = frame_for(&mut stream, 10, 20).await;
            assert_eq!(reply.header.ty, expected, "{method}");
            if expected == FrameType::Error {
                assert_eq!(refusal_code_of(&reply), "flow_scopes_unsupported");
            }
        }
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    #[test]
    fn watch_pool_follows_the_decoded_method() {
        let late = format!(
            r#"{{"params":{{}},{}"method":"usage.steps.subscribe"}}"#,
            " ".repeat(520)
        );
        for (body, method, class) in [
            (late.as_bytes(), ops::OP_STEPS_SUBSCRIBE, RequestClass::long_held().with_op(ops::OP_STEPS_SUBSCRIBE)),
            (br#"{"meth\u006fd":"usage.runs.subscr\u0069be","params":{}}"#, ops::OP_RUNS_SUBSCRIBE, RequestClass::long_held().with_op(ops::OP_RUNS_SUBSCRIBE)),
            (br#"{"method":"spend.limits.subscribe","params":{}}"#, ops::OP_LIMITS_SUBSCRIBE, RequestClass::long_held().with_op(ops::OP_LIMITS_SUBSCRIBE)),
            (br#"{"method":"usage.cache.sessions","params":{"harness":"usage.steps.subscribe"}}"#, ops::OP_CACHE_SESSIONS, RequestClass::default_pool()),
        ] {
            assert_eq!(decode_route_request(body).unwrap().method, method);
            assert_eq!(classify_request(body), class, "{method}");
        }
    }

    /// The manifest declares held subscriptions as watches, which lets
    /// the daemon route subscriptions to them.
    /// The surface is module-managed rather than serial: a held watch on a
    /// serial surface would block every other call, and callosum refuses to
    /// relay a watch from a serial module.
    #[test]
    fn manifest_declares_the_step_runs_and_spend_limits_subscriptions_as_watches() {
        let manifest = manifest("astrocyte");
        assert!(manifest.is_watch_operation(ops::OP_STEPS_SUBSCRIBE));
        assert!(manifest.is_watch_operation(ops::OP_RUNS_SUBSCRIBE));
        assert!(manifest.is_watch_operation(ops::OP_LIMITS_SUBSCRIBE));
        let wire = serde_json::to_value(&manifest).unwrap();
        assert_eq!(
            wire["operation_delivery"],
            json!({"usage.steps.subscribe": "watch", "usage.runs.subscribe":"watch", "spend.limits.subscribe":"watch"})
        );
        let relayed = wire["provider_declarations"]["callosum"]["phone_operations"]
            .as_array()
            .unwrap();
        for name in [
            ops::OP_LIMITS_STATUS,
            ops::OP_ALLOWANCE_LEFT,
            ops::OP_LIMITS_MEDIA_CHECK,
            ops::OP_LIMITS_EVENTS,
            ops::OP_LIMITS_SUBSCRIBE,
        ] {
            assert!(
                relayed.iter().any(|entry| {
                    entry["surface"] == "management"
                        && entry["name"] == name
                        && entry["audience"] == json!(["app", "phone"])
                }),
                "{name}"
            );
        }
        // The page "What this phone may do" shows these words. Without them the
        // person would read the operation's name.
        for entry in relayed {
            for (field, longest) in [("title", 60), ("description", 120)] {
                let words = entry[field].as_str().unwrap_or_default();
                assert!((1..=longest).contains(&words.chars().count()), "{entry}");
            }
        }
        let concurrency = manifest
            .provides
            .iter()
            .find_map(|role| match role {
                ProviderRole::ManagementSurface { concurrency, .. } => Some(concurrency),
                _ => None,
            })
            .expect("the manifest declares a management surface");
        assert_eq!(
            *concurrency,
            Concurrency::ModuleManaged,
            "a serial surface cannot have its watch relayed to phones"
        );
    }

    /// The vault applies a first-party module's declared grants when it
    /// registers. It skips a grant carrying any field besides `category` and
    /// `operation`, and rejects the whole entry unless `v` is 1, so the entry
    /// must have exactly these members: list access to model, search,
    /// media and embedding sign-ins.
    #[test]
    fn manifest_declares_exactly_the_vault_list_grants() {
        let wire = serde_json::to_value(manifest("astrocyte")).unwrap();
        assert_eq!(
            wire["provider_declarations"]["claustrum"],
            json!({"v":1,"grants":[
                {"category":"llm-provider","operation":"list"},
                {"category":"web-search","operation":"list"},
                {"category":"media-provider","operation":"list"},
                {"category":"embedding-provider","operation":"list"}
            ]})
        );
    }

    /// Capability claims share the block the daemon validates at HELLO.
    #[test]
    fn manifest_provides_the_log_read_watermark_capability() {
        let manifest = manifest("astrocyte");
        manifest.validate_capability_grammar().unwrap();
        let wire = serde_json::to_value(&manifest).unwrap();
        assert_eq!(
            wire["capabilities"]["provides"],
            json!([
                "log-read-watermark/v1",
                "doctor/v1",
                "media-usage-incomplete/v1",
                "budget/v1",
                "budget-media/v1",
                "media-output-facts/v1",
                "budget-card-wait/v1",
                "budget-unpriced/v1",
                "budget-unpriced-extend/v1",
                "budget-run-estimate/v1",
                "budget-strict-placement/v1",
                "budget-run-approval/v1",
                "budget-run-approval-placement/v1",
                "budget-release-unused/v1",
                "budget-limits-known/v1",
                "usage-steps-summary/v1",
                "usage-steps-summary/v2",
                "usage-runs-summary/v1",
                "analytics-origin/v1",
                "shared-credit-history/v1",
                "budget-screen/v1",
                "bind-no-project/v1",
                "flow-scopes/v1",
                "scope-federated/v1"
            ])
        );
        subc_protocol::manifest::validate_manifest_capability_grammar(&wire).unwrap();
        assert!(ops::PUBLIC_OPERATION_NAMES.contains(&ops::OP_WATERMARK_GET));
        assert!(ops::PUBLIC_OPERATION_NAMES.contains(&ops::OP_STEPS_SUMMARY));
    }

    #[test]
    fn manifest_provides_flow_scopes_and_exact_read_operations() {
        let manifest = manifest("astrocyte");
        let provides = &manifest.capabilities.as_ref().unwrap().provides;
        assert!(provides
            .iter()
            .any(|capability| capability == subc_protocol::scope::FLOW_SCOPES_CAPABILITY));
        let expected = [
            "spend.limits.status",
            "allowance.left",
            "spend.limits.media_check",
            "spend.report",
            "spend.subscription.report",
            "spend.workclass.report",
            "spend.ledger.coverage",
            "spend.charge.explain",
            "spend.reconcile",
            "spend.multiplier.report",
            "spend.multiplier.pace",
            "usage.cache.sessions",
            "usage.cache.steps",
            "usage.runs.list",
            "usage.runs.rows",
            "usage.runs.detail",
        ];
        let operations = manifest
            .flow_operations
            .as_ref()
            .expect("flows have an explicit operation list");
        assert_eq!(operations, &expected);
        for operation in operations {
            assert!(
                ops::PUBLIC_OPERATION_NAMES.contains(&operation.as_str()),
                "{operation}"
            );
            assert!(!is_mutating_operation(operation), "{operation}");
        }
        let wire = serde_json::to_value(&manifest).unwrap();
        assert_eq!(wire["flow_operations"], json!(expected));
        subc_protocol::manifest::validate_manifest_capability_grammar(&wire).unwrap();
    }

    /// Local apps and both paired device routes get a notice after a step is
    /// committed, and the paired device routes can read the declared data.
    #[tokio::test(flavor = "multi_thread")]
    async fn step_feed_and_cache_reads_serve_paired_devices() {
        use subc_protocol::Principal;
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind_as(&mut stream, 5, 1, Principal::Direct, "h").await;
        let callosum = Principal::Reserved {
            module_id: "callosum".into(),
        };
        bind_as(
            &mut stream,
            6,
            2,
            callosum.clone(),
            "fed-phone:0123456789abcdef0123456789abcdef",
        )
        .await;
        bind_as(
            &mut stream,
            7,
            3,
            callosum,
            "fed-app:fedcba9876543210fedcba9876543210",
        )
        .await;
        let subscribers = [(5, 10), (6, 11), (7, 12)];
        for (channel, corr) in subscribers {
            send(&mut stream, subscribe_request(channel, corr)).await;
        }
        wait_for_subscriptions(&state, subscribers.len()).await;
        record_now(&state, "s-1", "s-1:1").await;
        let newest = astrocyte_core::step_feed::encode_cursor(state.step_feed().through().unwrap());
        let mut seen = HashMap::new();
        while seen.len() < subscribers.len() {
            let frame = next_frame(&mut stream).await;
            if frame.header.channel != 0 {
                seen.insert((frame.header.channel, frame.header.corr), frame);
            }
        }
        for key in subscribers {
            assert_eq!(notice_through(&seen[&key]), newest, "{key:?}");
        }
        for channel in [5, 7] {
            send(
                &mut stream,
                request_frame(channel, 30, ops::OP_SPEED_READ, json!({})),
            )
            .await;
            let reply = frame_for(&mut stream, channel, 30).await;
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(reply.header.ty, FrameType::Response, "{body}");
            assert_eq!(body["result"]["live"], false);
            assert_eq!(body["result"]["windows"].as_array().unwrap().len(), 3);
        }
        for channel in [6, 7] {
            send(&mut stream, read_request(channel, 20)).await;
            let reply = frame_for(&mut stream, channel, 20).await;
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(reply.header.ty, FrameType::Response, "{body}");
            assert_eq!(body["result"]["rows"][0]["step_ref"], "s-1:1");

            send(
                &mut stream,
                request_frame(
                    channel,
                    21,
                    ops::OP_CACHE_STEPS,
                    json!({"harness": "pi", "session": "s-1"}),
                ),
            )
            .await;
            let reply = frame_for(&mut stream, channel, 21).await;
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(reply.header.ty, FrameType::Response, "{body}");
            assert_eq!(body["result"]["steps"][0]["step_ref"], "s-1:1");
        }
        send(
            &mut stream,
            request_frame(7, 22, ops::OP_CACHE_SESSIONS, json!({"harness": "pi"})),
        )
        .await;
        let reply = frame_for(&mut stream, 7, 22).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(reply.header.ty, FrameType::Response, "{body}");
        assert_eq!(body["result"]["sessions"][0]["session"], "s-1");
        send(
            &mut stream,
            request_frame(7, 23, ops::OP_STEPS_SUMMARY, json!({"sessions":["s-1"]})),
        )
        .await;
        let reply = frame_for(&mut stream, 7, 23).await;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(reply.header.ty, FrameType::Response, "{body}");
        assert_eq!(body["result"]["through"], newest);
        assert_eq!(
            body["result"]["sessions"][0]["steps"][0]["step_ref"],
            "s-1:1"
        );
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// A simulator and another computer, both on Callosum's routes, are
    /// refused `not_permitted` on both feed operations, as is a route whose
    /// principal is another module; nothing is served to them.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_feed_is_refused_to_simulators_computers_and_other_modules() {
        use subc_protocol::Principal;
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        let callosum = || Principal::Reserved {
            module_id: "callosum".into(),
        };
        let fingerprint = "0123456789abcdef0123456789abcdef";
        let routes = [
            (5, callosum(), format!("fed-sim:{fingerprint}")),
            (6, callosum(), format!("fed-computer:{fingerprint}")),
            (
                7,
                Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                format!("fed-phone:{fingerprint}"),
            ),
        ];
        for (index, (channel, principal, harness)) in routes.iter().enumerate() {
            let corr = u64::try_from(index).unwrap() + 1;
            bind_as(&mut stream, *channel, corr, principal.clone(), harness).await;
        }
        // The read first: it answers at once whether or not it is served,
        // where an admitted subscription would only wait for notices.
        for (channel, _, harness) in &routes {
            let corr = u64::from(*channel) * 10;
            for request in [
                read_request(*channel, corr),
                subscribe_request(*channel, corr + 1),
                request_frame(
                    *channel,
                    corr + 2,
                    ops::OP_RUNS_LIST,
                    json!({"v":2,"from_ms":0,"to_ms":1}),
                ),
                request_frame(*channel, corr + 3, ops::OP_RUNS_DETAIL, missing_run()),
                request_frame(*channel, corr + 4, ops::OP_RUNS_SUBSCRIBE, json!({"v":2})),
                request_frame(*channel, corr + 6, ops::OP_SPEED_READ, json!({})),
                request_frame(
                    *channel,
                    corr + 7,
                    ops::OP_STEPS_SUMMARY,
                    json!({"sessions":["s-1"]}),
                ),
                request_frame(
                    *channel,
                    corr + 5,
                    ops::OP_RUNS_ROWS,
                    json!({"v":2,"keys":[],"from_ms":0,"to_ms":1}),
                ),
            ] {
                let corr = request.header.corr;
                send(&mut stream, request).await;
                let refused = frame_for(&mut stream, *channel, corr).await;
                assert_eq!(
                    refused.header.ty,
                    FrameType::Error,
                    "a feed call was served to {harness}: {}",
                    String::from_utf8_lossy(&refused.body)
                );
                let body: ErrorBody = serde_json::from_slice(&refused.body).unwrap();
                assert_eq!(
                    body.code, "not_permitted",
                    "a feed call was served to {harness}"
                );
            }
        }
        assert_eq!(state.step_feed().open_subscriptions(), 0);
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// Callosum's binds for a paired computer's app carry a federated scope
    /// stamp. Since subc-protocol 0.37.4 the stamp may name the sending
    /// computer's machine id, the principal that opened the call there, the
    /// session's portable project and its run id. Older readers refuse the
    /// whole bind on those members, so this pins that a bind carrying all of
    /// them binds, and that a paired desktop is served Runs.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_federated_desktop_bind_with_every_stamp_member_is_served() {
        use subc_protocol::scope::{
            FederatedAttributes, FederatedPeerClass, FederatedProject, RemoteClaim, RootKey,
            RootKeyKind, ScopeAttributes, ScopeKind, ScopeStamp,
        };
        use subc_protocol::{BindIdentity, Principal, RouteTarget};
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        let fingerprint = "0123456789abcdef0123456789abcdef";
        let mut facts = FederatedAttributes::new(
            FederatedPeerClass::App,
            fingerprint.into(),
            "pair:1".into(),
            "Desktop".into(),
        )
        .with_origin_principal(Some(Principal::Reserved {
            module_id: "prefrontal".into(),
        }))
        .with_project(Some(FederatedProject::new(
            "project",
            RootKey::new(RootKeyKind::Remote, "owner/repo"),
        )))
        .with_remote_claim(Some(RemoteClaim::run("remote-agent").with_run_id("run-1")));
        facts.peer_box_id = Some("d".repeat(32));
        facts.validate().unwrap();
        let callosum = Principal::Reserved {
            module_id: "callosum".into(),
        };
        let scope = ScopeStamp::new(callosum.clone(), "peer", 1, ScopeKind::Federated)
            .with_attributes(ScopeAttributes::new().with_federated(Some(facts)))
            .with_owner_authorized(true);
        let bind = serde_json::to_vec(&ModuleControlRequest::RouteBind {
            route_channel: 8,
            epoch: 1,
            target: RouteTarget::ManagementSurface {
                module_id: DEFAULT_MODULE_ID.to_string(),
            },
            identity: BindIdentity::new(format!("fed-app:{fingerprint}"), "s"),
            principal: Some(callosum),
            consumer_capabilities: None,
            role_versions: None,
            admission_facts: None,
            scope: Some(scope),
            call_mode: None,
        })
        .unwrap();
        for member in ["peer_box_id", "origin_principal", "project", "run_id"] {
            assert!(
                String::from_utf8_lossy(&bind).contains(member),
                "the bind lacks {member}"
            );
        }
        send(&mut stream, control_request(80, bind)).await;
        let ack = frame_for(&mut stream, 0, 80).await;
        assert_eq!(ack.header.ty, FrameType::Response, "route.bind refused");
        state.identify_budget_computer(Some(COMPUTER.parse().unwrap()));
        send(
            &mut stream,
            request_frame(
                8,
                100,
                ops::OP_RUNS_LIST,
                json!({"v":2,"from_ms":0,"to_ms":1}),
            ),
        )
        .await;
        let reply = frame_for(&mut stream, 8, 100).await;
        assert_eq!(reply.header.ty, FrameType::Response);
        let value: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(value["result"]["totals"]["executions"], 0);
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn runs_reads_are_served_to_direct_and_callosum_phone_routes() {
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        for (channel, principal, harness) in [
            (8, subc_protocol::Principal::Direct, "desktop"),
            (
                9,
                subc_protocol::Principal::Reserved {
                    module_id: "callosum".into(),
                },
                "fed-phone:synthetic",
            ),
        ] {
            bind_as(&mut stream, channel, u64::from(channel), principal, harness).await;
            state.identify_budget_computer(Some(COMPUTER.parse().unwrap()));
            send(
                &mut stream,
                request_frame(
                    channel,
                    100,
                    ops::OP_RUNS_LIST,
                    json!({"v":2,"from_ms":0,"to_ms":1}),
                ),
            )
            .await;
            let reply = frame_for(&mut stream, channel, 100).await;
            assert_eq!(reply.header.ty, FrameType::Response);
            let value: Value = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(value["result"]["totals"]["executions"], 0);
            send(
                &mut stream,
                request_frame(channel, 101, ops::OP_RUNS_DETAIL, missing_run()),
            )
            .await;
            let reply = frame_for(&mut stream, channel, 101).await;
            assert_eq!(reply.header.ty, FrameType::Error);
            let body: ErrorBody = serde_json::from_slice(&reply.body).unwrap();
            assert_eq!(body.code, "not_found");
            assert_eq!(body.message, "runs request refused: not_found");
        }
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn runs_subscribe_serves_direct_and_phone_and_releases_on_cancel() {
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        for (channel, principal, harness) in [
            (8, Principal::Direct, "desktop"),
            (
                9,
                Principal::Reserved {
                    module_id: "callosum".into(),
                },
                "fed-phone:synthetic",
            ),
        ] {
            bind_as(&mut stream, channel, u64::from(channel), principal, harness).await;
            send(
                &mut stream,
                request_frame(channel, 100, ops::OP_RUNS_SUBSCRIBE, json!({"v":2})),
            )
            .await;
        }
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while state.runs_subscriptions_for_test() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("both runs watches registered");
        step_feed::record_steps_for_test(
            &state,
            "pi",
            &[step_feed::TestStep::now("runs", "served")],
            false,
        )
        .unwrap();
        let mut received = std::collections::BTreeSet::new();
        while received.len() < 2 {
            let notice = next_frame(&mut stream).await;
            if notice.header.corr != 100 || ![8, 9].contains(&notice.header.channel) {
                continue;
            }
            assert_eq!(notice.header.ty, FrameType::StreamData);
            assert!(received.insert(notice.header.channel));
            let value: Value = serde_json::from_slice(&notice.body).unwrap();
            assert_eq!(value.as_object().unwrap().len(), 2);
            assert!(value["cursor"].is_string());
        }
        send(
            &mut stream,
            route_frame(FrameType::Cancel, 8, 1, 100, Vec::new()),
        )
        .await;
        let cancelled = frame_for(&mut stream, 8, 100).await;
        let error: ErrorBody = serde_json::from_slice(&cancelled.body).unwrap();
        assert_eq!(error.code, "cancelled");
        drop(stream);
        let _ = served(serving, "runs watch did not end at EOF").await;
        assert_eq!(state.runs_subscriptions_for_test(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn runs_subscribe_v2_vectors_match_stream_data_and_sha256sums() {
        use astrocyte_core::run_event::{Kind, RunEvent, Runner};
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind_as(&mut stream, 8, 8, Principal::Direct, "desktop").await;
        let mut request = request_frame(8, 100, ops::OP_RUNS_SUBSCRIBE, json!({"v":2}));
        request.header.flags.0 |= subc_protocol::FLAG_SUBSCRIPTION;
        let mut vectors = crate::runs_v2_vector_check::Vectors::new("usage-runs-subscribe-v2");
        vectors.record("request.json", &request.body);
        send(&mut stream, request).await;
        tokio::time::timeout(HANG_GUARD, async {
            while state.runs_subscriptions_for_test() != 1 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("Runs v2 watch registered");
        let revision = astrocyte_module::test_support::record_run_event_for_test(
            &state,
            &RunEvent {
                event_key: "sample-start",
                runner: Runner::Broca {
                    run_id: "sample-watch-run",
                    session: None,
                },
                kind: Kind::Started,
                session_ref: "sample-watch-session",
                epoch: None,
                seq: None,
                at_ms: 100,
                terminal: None,
                error_class: None,
                body: b"sample-start",
            },
        );
        let notice = frame_for(&mut stream, 8, 100).await;
        assert_eq!(notice.header.ty, FrameType::StreamData);
        let body: Value = serde_json::from_slice(&notice.body).unwrap();
        assert_eq!(revision, 1);
        assert_eq!(body["revision"], revision);
        assert!(body["cursor"].as_str().unwrap().starts_with("runs2:"));
        vectors.record("notice.json", &notice.body);
        drop(stream);
        let _ = served(serving, "Runs v2 watch did not end at EOF").await;
        vectors.finish();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_flow_stamped_runs_read_keeps_principal_checks() {
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        for (channel, principal, permitted) in [
            (5, Principal::Direct, true),
            (
                6,
                Principal::Reserved {
                    module_id: "prefrontal".into(),
                },
                false,
            ),
        ] {
            send(
                &mut stream,
                control_request(
                    u64::from(channel),
                    bind_body_as(channel, 1, Some("flow-a"), principal, "h"),
                ),
            )
            .await;
            assert_eq!(
                frame_for(&mut stream, 0, u64::from(channel))
                    .await
                    .header
                    .ty,
                FrameType::Response
            );
            state.identify_budget_computer(Some(COMPUTER.parse().unwrap()));
            for (corr, method, params) in [
                (10, ops::OP_RUNS_LIST, json!({"v":2,"from_ms":0,"to_ms":1})),
                (11, ops::OP_RUNS_DETAIL, missing_run()),
            ] {
                send(&mut stream, request_frame(channel, corr, method, params)).await;
                let reply = frame_for(&mut stream, channel, corr).await;
                if permitted {
                    if method == ops::OP_RUNS_LIST {
                        assert_eq!(answer_of(&reply)["totals"]["executions"], 0);
                    } else {
                        assert_eq!(refusal_code_of(&reply), "not_found");
                    }
                } else {
                    assert_eq!(refusal_code_of(&reply), "not_permitted");
                }
            }
        }
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// A local app's read over the real serving path returns the committed
    /// step as a feed row.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_local_app_reads_the_feed() {
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind(&mut stream, 5, 1, 1).await;
        record_now(&state, "s-1", "s-1:1").await;
        send(&mut stream, read_request(5, 10)).await;
        let reply = frame_for(&mut stream, 5, 10).await;
        assert_eq!(
            reply.header.ty,
            FrameType::Response,
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
        let page: Value = serde_json::from_slice::<Value>(&reply.body).unwrap()["result"].clone();
        assert_eq!(page["rows"].as_array().unwrap().len(), 1, "{page}");
        assert_eq!(page["rows"][0]["step_ref"], "s-1:1");
        assert_eq!(page["rows"][0]["source"], "file");
        assert_eq!(page["next"], Value::Null);
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// The computer the Runs tests name, since the stand-in daemon's hello
    /// names none. Set it after a bind: the hello was handled before that.
    const COMPUTER: &str = "00000000000000000000000000000001";

    /// Runs detail params for a run nothing was recorded for.
    fn missing_run() -> Value {
        json!({"v":2,"key":{"computer":COMPUTER,"kind":"run","id":{"runner":"broca","run_id":"missing"}}})
    }

    /// THALAMUS's principal as the daemon attests it at bind.
    fn thalamus_harness() -> Principal {
        Principal::Reserved {
            module_id: "thalamus-harness".into(),
        }
    }

    /// The capability crate's own `log-read-watermark.json` vectors.
    fn watermark_vectors() -> Value {
        let file = cortexkit_role_llm_runner::vectors::file("log-read-watermark.json")
            .expect("the crate ships log-read-watermark.json");
        let vectors: Value = serde_json::from_str(file).unwrap();
        assert_eq!(vectors["capability"], LOG_READ_WATERMARK_V1);
        assert_eq!(vectors["op"], ops::OP_WATERMARK_GET);
        vectors
    }

    /// Send `watermark.get` with `params` on route `channel` and return the
    /// module's reply to it.
    async fn ask_watermark(
        stream: &mut TcpStream,
        channel: u16,
        corr: u64,
        params: Value,
    ) -> Frame {
        let body = serde_json::to_vec(&json!({"method": ops::OP_WATERMARK_GET, "params": params}))
            .unwrap();
        send(
            stream,
            route_frame(FrameType::Request, channel, 1, corr, body),
        )
        .await;
        frame_for(stream, channel, corr).await
    }

    fn answer_of(frame: &Frame) -> Value {
        assert_eq!(
            frame.header.ty,
            FrameType::Response,
            "{}",
            String::from_utf8_lossy(&frame.body)
        );
        serde_json::from_slice::<Value>(&frame.body).unwrap()["result"].clone()
    }

    fn refusal_code_of(frame: &Frame) -> String {
        assert_eq!(
            frame.header.ty,
            FrameType::Error,
            "served: {}",
            String::from_utf8_lossy(&frame.body)
        );
        serde_json::from_slice::<ErrorBody>(&frame.body)
            .unwrap()
            .code
    }

    /// Store the same watermark for the THALAMUS session reader and the payer
    /// reader, as each writes after a complete read of its store, so the wire
    /// vectors pin the single value `watermark.get` serves from the two.
    fn store_thalamus_watermark(state: &SharedState, watermark_ms: u64) {
        let watermark_ms = i64::try_from(watermark_ms).unwrap();
        state
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO read_watermark (source_key,watermark_ms,updated_at_ms)
                     VALUES ('opencode-thalamus',?1,?1),('thalamus-payer',?1,?1)",
                    [watermark_ms],
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
    }

    /// The crate's vectors through the real serving path, on a route bound
    /// as `thalamus-harness`: `null` (present, not omitted) before any read
    /// pass, the stored value once one is stored, and `invalid_params` for
    /// every request with a member.
    #[tokio::test(flavor = "multi_thread")]
    async fn watermark_get_answers_thalamus_harness_as_the_crate_vectors_pin() {
        let vectors = watermark_vectors();
        let replies = vectors["replies"].as_array().unwrap();
        let null_reply = replies
            .iter()
            .find(|reply| reply["watermark_ms"].is_null())
            .unwrap();
        let stored_reply = replies
            .iter()
            .find(|reply| reply["watermark_ms"].is_u64())
            .unwrap();
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind_as(&mut stream, 5, 1, thalamus_harness(), "h").await;

        let before = ask_watermark(&mut stream, 5, 10, vectors["request"].clone()).await;
        assert_eq!(answer_of(&before), *null_reply);
        let decoded: WatermarkReply = serde_json::from_value(answer_of(&before)).unwrap();
        assert_eq!(decoded, WatermarkReply::new(None));

        let invalid = vectors["invalid_requests"].as_array().unwrap();
        assert!(!invalid.is_empty());
        for (corr, params) in (20..).zip(invalid) {
            let refused = ask_watermark(&mut stream, 5, corr, params.clone()).await;
            assert_eq!(refusal_code_of(&refused), "invalid_params", "{params}");
        }

        store_thalamus_watermark(&state, stored_reply["watermark_ms"].as_u64().unwrap());
        let after = ask_watermark(&mut stream, 5, 30, vectors["request"].clone()).await;
        assert_eq!(answer_of(&after), *stored_reply);

        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// A local app, other modules and an unverified caller are refused
    /// `not_a_read_source` even while a watermark is stored, and no value
    /// is served to them; the THALAMUS route beside them gets the value.
    #[tokio::test(flavor = "multi_thread")]
    async fn watermark_get_refuses_every_caller_astrocyte_does_not_read() {
        let vectors = watermark_vectors();
        let refusal = vectors["refusal"]["code"].as_str().unwrap();
        assert_eq!(refusal, NOT_A_READ_SOURCE);
        let state = Arc::new(test_state());
        store_thalamus_watermark(&state, 1_700_000_000_000);
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        let module = |module_id: &str| Principal::Reserved {
            module_id: module_id.into(),
        };
        let callers = [
            (5, Principal::Direct),
            (6, module("prefrontal")),
            (7, module("broca")),
            (8, Principal::Unverified),
        ];
        for (corr, (channel, principal)) in (1..).zip(&callers) {
            bind_as(&mut stream, *channel, corr, principal.clone(), "h").await;
        }
        bind_as(&mut stream, 9, 9, thalamus_harness(), "h").await;
        for (channel, principal) in &callers {
            let refused = ask_watermark(&mut stream, *channel, 10, json!({})).await;
            assert_eq!(refusal_code_of(&refused), refusal, "{principal:?}");
        }
        let served_value = ask_watermark(&mut stream, 9, 10, json!({})).await;
        assert_eq!(
            answer_of(&served_value),
            json!({"watermark_ms": 1_700_000_000_000_u64})
        );
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// While `opencode-thalamus` is excluded in `harness_ingest`, THALAMUS itself
    /// is refused `not_a_read_source` although a watermark is stored, so it erases
    /// nothing on a progress value astrocyte is no longer moving. Back on, the value
    /// is served. The switch for the apps' own histories doesn't stop this source.
    #[tokio::test(flavor = "multi_thread")]
    async fn watermark_get_refuses_thalamus_while_its_source_is_excluded() {
        let state = Arc::new(test_state());
        store_thalamus_watermark(&state, 1_700_000_000_000);
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind_as(&mut stream, 5, 1, thalamus_harness(), "h").await;
        let ingest = |enabled: bool, exclude: &[&str]| {
            let mut desired = config::default_desired().config;
            desired.harness_ingest = config::HarnessIngest {
                enabled,
                exclude: exclude.iter().map(|key| (*key).to_string()).collect(),
            };
            desired
        };

        state.publish_desired(ingest(true, &["opencode-thalamus"]), 2);
        let excluded = ask_watermark(&mut stream, 5, 10, json!({})).await;
        assert_eq!(refusal_code_of(&excluded), NOT_A_READ_SOURCE);
        // The apps' histories and other sources leave THALAMUS's answer alone.
        for (generation, others_off) in [(3, ingest(false, &[])), (4, ingest(true, &["opencode"]))]
        {
            state.publish_desired(others_off, generation);
            let served = ask_watermark(&mut stream, 5, 8 + generation, json!({})).await;
            assert_eq!(
                answer_of(&served),
                json!({"watermark_ms": 1_700_000_000_000_u64})
            );
        }
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// The principal recorded at bind is dropped when the route goes and
    /// when the connection ends, so a later route on the same channel and
    /// epoch never answers as THALAMUS without its own bind.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_bind_principal_is_forgotten_when_the_route_or_connection_goes() {
        use subc_protocol::{BindIdentity, RouteTarget};
        let handler = AstrocyteHandler {
            confirmation_required: false,
            module_id: DEFAULT_MODULE_ID.into(),
            state: Arc::new(test_state()),
            routes: RouteBinds::default(),
            connection_end: Arc::new(Mutex::new(None)),
            subscriptions_stopping: tokio::sync::watch::channel(false).0,
            shutdown: None,
        };
        let handle = RouteHandle::detached(5, 1);
        let bind = RouteBindRequest::new(
            handle,
            RouteTarget::ManagementSurface {
                module_id: DEFAULT_MODULE_ID.to_string(),
            },
            BindIdentity::new("h", "s"),
        )
        .with_principal(thalamus_harness());

        handler.on_bind(&bind).await;
        assert_eq!(
            handler.routes.of(handle).principal,
            Some(thalamus_harness())
        );
        handler.on_route_gone(&handle).await;
        assert_eq!(handler.routes.of(handle).principal, None);

        handler.on_bind(&bind).await;
        assert_eq!(
            handler.routes.of(handle).principal,
            Some(thalamus_harness())
        );
        handler.on_connection_end(ConnectionEnd::Eof).await;
        assert_eq!(handler.routes.of(handle).principal, None);
    }

    /// Holds one pooled reader in SQLite statements, like a report over a very
    /// large ledger, until one is interrupted. `finish` ends it either way, so
    /// a failing test leaves nothing running.
    fn hold_next_read(
        state: &SharedState,
        finish: &Arc<std::sync::atomic::AtomicBool>,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Receiver<bool>,
    ) {
        let (started, has_started) = tokio::sync::oneshot::channel();
        let (stopped, was_interrupted) = tokio::sync::oneshot::channel();
        let finish = Arc::clone(finish);
        state.pause_next_read_for_test(move |conn| {
            started.send(()).unwrap();
            let mut interrupted = false;
            while !interrupted && !finish.load(std::sync::atomic::Ordering::Relaxed) {
                let counted = conn.query_row(
                    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<1000000)
                     SELECT COUNT(*) FROM n",
                    [],
                    |row| row.get::<_, i64>(0),
                );
                interrupted = counted.is_err_and(|error| {
                    error.sqlite_error_code() == Some(rusqlite::ErrorCode::OperationInterrupted)
                });
            }
            let _ = stopped.send(interrupted);
        });
        (has_started, was_interrupted)
    }

    /// Ends every read held by `hold_next_read` when the test ends or fails.
    struct FinishOnDrop(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for FinishOnDrop {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// A statement import reads through the pool before it writes. Its caller's
    /// cancellation arrives during that read and must not stop it, or a client
    /// timeout would decide whether a ledger write happens.
    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn a_cancelled_ledger_write_still_completes() {
        let finish = FinishOnDrop(Arc::default());
        let directory = tempfile::TempDir::new().unwrap();
        let folder = directory.path().join("statements");
        std::fs::create_dir(&folder).unwrap();
        std::fs::write(
            folder.join("statement.csv"),
            "line_id,occurred_at,description,quantity,unit,amount_minor,currency,correlation_ref\n\
             line-1,50,charge,1,request,2,USD,\n",
        )
        .unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind(&mut stream, 5, 1, 1).await;

        let (started, stopped) = hold_next_read(&state, &finish.0);
        let import = json!({"path": "statement.csv", "provider": "openai", "account_ref": "a",
            "period_start": 0, "period_end": 100, "amount_exponent": 2, "currency": "USD"});
        let import = request_frame(5, 10, ops::OP_STATEMENT_IMPORT, import);
        send(&mut stream, import).await;
        tokio::time::timeout(HANG_GUARD, started)
            .await
            .expect("the import never started its read")
            .unwrap();
        let cancel = route_frame(FrameType::Cancel, 5, 1, 10, Vec::new());
        send(&mut stream, cancel).await;
        // Frames are handled in order, so an answer to a later request proves
        // that the cancellation has been delivered.
        let later = request_frame(5, 11, ops::OP_SUBSCRIPTION_REPORT, json!({}));
        send(&mut stream, later).await;
        answer_of(&frame_for(&mut stream, 5, 11).await);
        finish.0.store(true, std::sync::atomic::Ordering::Relaxed);

        let interrupted = tokio::time::timeout(HANG_GUARD, stopped)
            .await
            .expect("the import's read never ended")
            .unwrap();
        assert!(!interrupted, "the cancellation interrupted a ledger write");
        answer_of(&frame_for(&mut stream, 5, 10).await);
        let imported = state
            .with_conn(|conn| {
                conn.query_row("SELECT COUNT(*) FROM statement_import", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(imported, 1);
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// Two reports nobody waits for hold both pooled readers. Their callers'
    /// cancellations free the readers for the next report, and one cancelled
    /// before it got a reader is answered while both are still in use.
    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn an_abandoned_report_frees_its_read_connection() {
        let finish = FinishOnDrop(Arc::default());
        let directory = tempfile::TempDir::new().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        state
            .with_conn(|conn| {
                conn.execute_batch(
                    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<500)
                     INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,
                         occurred_at_ms,recorded_at_ms)
                     SELECT 'event-'||i,'fixture','call-'||i,'subscription_included',i,i FROM n;",
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind(&mut stream, 5, 1, 1).await;
        let report = |corr| request_frame(5, corr, ops::OP_SUBSCRIPTION_REPORT, json!({}));
        let cancel = |corr| route_frame(FrameType::Cancel, 5, 1, corr, Vec::new());
        let code = |frame: &Frame| {
            assert_eq!(frame.header.ty, FrameType::Error);
            serde_json::from_slice::<ErrorBody>(&frame.body)
                .unwrap()
                .code
        };

        let mut interrupted = Vec::new();
        for corr in [10, 11] {
            let (started, stopped) = hold_next_read(&state, &finish.0);
            send(&mut stream, report(corr)).await;
            tokio::time::timeout(HANG_GUARD, started)
                .await
                .expect("the report never started its read")
                .unwrap();
            interrupted.push(stopped);
        }

        send(&mut stream, report(12)).await;
        send(&mut stream, cancel(12)).await;
        assert_eq!(code(&frame_for(&mut stream, 5, 12).await), "cancelled");
        assert!(interrupted
            .iter_mut()
            .all(|stopped| stopped.try_recv().is_err()));

        send(&mut stream, report(13)).await;
        for (corr, stopped) in [10, 11].into_iter().zip(interrupted) {
            send(&mut stream, cancel(corr)).await;
            assert!(tokio::time::timeout(HANG_GUARD, stopped)
                .await
                .expect("the abandoned report kept running")
                .unwrap());
        }
        let mut waiting = std::collections::BTreeSet::from([10, 11, 13]);
        while !waiting.is_empty() {
            let frame = next_frame(&mut stream).await;
            if frame.header.channel != 5 || !waiting.remove(&frame.header.corr) {
                continue;
            }
            if frame.header.corr == 13 {
                assert_eq!(answer_of(&frame)["coverage"]["events_total"], 500);
            } else {
                assert_eq!(code(&frame), "cancelled");
            }
        }
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// A subscriber's Cancel ends its subscription with a `cancelled`
    /// refusal on its own correlation id, and frees its slot.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_cancelled_step_subscription_ends_with_cancelled() {
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind(&mut stream, 5, 1, 1).await;
        send(&mut stream, subscribe_request(5, 10)).await;
        wait_for_subscriptions(&state, 1).await;
        record_now(&state, "s-1", "s-1:1").await;
        notice_through(&frame_for(&mut stream, 5, 10).await);
        send(
            &mut stream,
            route_frame(FrameType::Cancel, 5, 1, 10, Vec::new()),
        )
        .await;
        let ended = frame_for(&mut stream, 5, 10).await;
        assert_eq!(ended.header.ty, FrameType::Error);
        let refusal: ErrorBody = serde_json::from_slice(&ended.body).unwrap();
        assert_eq!(refusal.code, "cancelled");
        assert_eq!(state.step_feed().open_subscriptions(), 0);
        drop(stream);
        let _ = served(serving, "serving did not end at EOF").await;
    }

    /// A daemon drain ends every open subscription with a clean stream end
    /// before the daemon's GOODBYE, so no subscription holds the drain open,
    /// and serving then stops with the goodbye cause.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_drain_ends_every_step_subscription_before_goodbye() {
        use subc_protocol::session::ModuleControlCommand;
        let state = Arc::new(test_state());
        let daemon = FakeDaemon::start().await;
        let refresher = IdleRefresher::new();
        let serving = serve_idle(&daemon, Arc::clone(&state), &refresher);
        let mut stream = daemon.accept_and_ack().await;
        bind(&mut stream, 5, 1, 1).await;
        bind(&mut stream, 6, 1, 2).await;
        send(&mut stream, subscribe_request(5, 10)).await;
        send(&mut stream, subscribe_request(6, 11)).await;
        wait_for_subscriptions(&state, 2).await;
        let deadline_ms = u64::try_from(now_ms() + 20_000).unwrap();
        send(
            &mut stream,
            Frame::build(
                FrameType::Push,
                Flags::new(false, Priority::Passive, false),
                0,
                0,
                0,
                serde_json::to_vec(&ModuleControlCommand::Draining {
                    reason: subc_protocol::RouteCloseReason::Restart,
                    deadline_ms,
                })
                .unwrap(),
            )
            .unwrap(),
        )
        .await;
        let mut ended = HashMap::new();
        while ended.len() < 2 {
            let frame = next_frame(&mut stream).await;
            if frame.header.channel != 0 {
                ended.insert((frame.header.channel, frame.header.corr), frame.header.ty);
            }
        }
        assert_eq!(
            ended,
            HashMap::from([
                ((5, 10), FrameType::StreamEnd),
                ((6, 11), FrameType::StreamEnd)
            ])
        );
        assert_eq!(state.step_feed().open_subscriptions(), 0);
        send(
            &mut stream,
            Frame::build(
                FrameType::Goodbye,
                Flags::new(false, Priority::Passive, false),
                0,
                0,
                0,
                Vec::new(),
            )
            .unwrap(),
        )
        .await;
        let result = served(serving, "serving did not end at GOODBYE").await;
        assert!(matches!(result, Ok(LoopEnd::Goodbye)), "{result:?}");
    }

    /// The whole shutdown path under the condition that used to kill the
    /// module: the daemon closes the connection while the refresher is inside
    /// an OpenCode page statement that would run for hours. Serving must see
    /// EOF, stop and join the refresher, and return well inside the
    /// supervisor's 30 s drain window. The test above proves serving returns
    /// on EOF with an idle refresher; it cannot show that the join after it
    /// is bounded. The drain-level tests prove the drain returns and commits
    /// nothing; they cannot show that the stop flag reaches the drain through
    /// the module's own shutdown.
    #[test]
    fn daemon_eof_during_a_slow_opencode_read_joins_the_refresher_promptly() {
        use crate::test_support::opencode as opencode_fixture;

        let temp = tempfile::TempDir::new().unwrap();
        let opencode_database = opencode_fixture::slow_page_database(temp.path());
        let probed_database = opencode_database.clone();
        let state = Arc::new(test_state());
        // Dropping the sender is the daemon's close signal.
        let (close_daemon, daemon_closes) = std::sync::mpsc::channel::<()>();
        let (served, returned) = std::sync::mpsc::channel();
        let serve_state = Arc::clone(&state);
        // The module runs on its own thread and runtime so that a join that
        // never finishes fails the bound below instead of hanging the suite.
        let module = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap();
            let result = runtime.block_on(async move {
                let daemon = FakeDaemon::start().await;
                let config = ModuleConfig {
                    connection_file_path: daemon.config.connection_file_path.clone(),
                    module_id: DEFAULT_MODULE_ID.to_string(),
                };
                let serving = tokio::spawn(async move {
                    serve_module(
                        &config,
                        serve_state,
                        move |state, stop| {
                            refresher::start_refresher_with_opencode(state, stop, opencode_database)
                        },
                        std::future::pending::<()>(),
                    )
                    .await
                });
                // The module connects once its refresher has started. The
                // daemon answers its HELLO, then holds the connection until
                // the test's signal, or until the test drops the sender by
                // failing first: either way the daemon goes away, so the
                // module stops its refresher rather than outliving the test.
                let stream = daemon.accept_and_ack().await;
                let _ = tokio::task::spawn_blocking(move || daemon_closes.recv()).await;
                // No GOODBYE, as in a daemon stop.
                drop(stream);
                serving.await.unwrap()
            });
            let _ = served.send(result);
        });
        let mut module =
            crate::test_support::Background::new("the module thread", module, move || {
                drop(close_daemon)
            });

        opencode_fixture::wait_until_drain_reaches_the_page_statement(&probed_database);
        assert!(
            returned.try_recv().is_err(),
            "the module returned before the daemon closed, so no slow stage was interrupted"
        );
        module.signal_stop();
        let result = returned
            .recv_timeout(opencode_fixture::STOP_BOUND)
            .unwrap_or_else(|_| {
                panic!(
                    "the module did not stop and join its refresher within {:?} of the daemon closing",
                    opencode_fixture::STOP_BOUND
                )
            });
        module.stop_and_join();

        assert!(result.is_ok(), "EOF is a clean return: {result:?}");
        let (lineage, consumed, _, last_success, _, _) =
            opencode_fixture::opencode_runtime_row(&state);
        assert_eq!(
            (lineage, consumed, last_success),
            (None, None, None),
            "the interrupted page must not advance the cursor"
        );
        assert_eq!(state.producer_degraded_reason("opencode"), None);
    }

    /// How the parent ends a child running production `run`.
    #[cfg(unix)]
    #[derive(Clone, Copy, Debug)]
    enum ChildStop {
        /// SIGTERM the child while the fake daemon holds the connection open.
        Sigterm,
        /// The fake daemon closes the connection with no GOODBYE.
        DaemonEof,
    }

    /// What the parent observed of a child that has exited.
    #[cfg(unix)]
    struct ChildEnd {
        status: std::process::ExitStatus,
        /// The child's stdout and stderr, for failure messages.
        output: String,
        /// The child's whole log file.
        log: String,
        /// The message body of each log line, in order.
        bodies: Vec<String>,
    }

    #[cfg(unix)]
    impl ChildEnd {
        /// Both shutdown lines are present, the first naming `cause` and the
        /// second coming after it.
        fn assert_shutdown_lines(&self, cause: &str) {
            let stopping = self
                .bodies
                .iter()
                .position(|body| body.starts_with("stopping refresher"))
                .unwrap_or_else(|| panic!("no stopping line in the child's log:\n{}", self.log));
            assert!(
                self.bodies[stopping].contains(&format!("cause={cause}")),
                "the stopping line must name {cause} as the cause: {}",
                self.bodies[stopping]
            );
            assert!(
                self.bodies[stopping + 1..].iter().any(|body| body
                    .starts_with("refresher stopped; the final budget write is still pending")),
                "the refresher was not joined after the stopping line:\n{}",
                self.log
            );
        }
    }

    /// Runs production `run` (store, hydration, connect, authenticate, HELLO,
    /// the real refresher) and then `finish_process`, the same ending `main`
    /// takes, in a child process against a fake daemon, and ends the child as
    /// `stop` says. The child is this test binary re-executed as the test
    /// named `name`, because a unit test cannot name the `ck-astrocyte`
    /// executable; it calls `run` directly with the `--subc` path already
    /// parsed.
    ///
    /// Returns `None` inside the child, where the calling test must simply
    /// return, and what the parent observed otherwise.
    #[cfg(unix)]
    fn serve_production_run_in_a_child(name: &str, stop: ChildStop) -> Option<ChildEnd> {
        use subc_transport::auth::authenticate_server;
        use subc_transport::connection_file::{ConnectionInfo, Endpoint, KEY_LEN, SCHEMA_VERSION};

        const CHILD_ENV: &str = "ASTROCYTE_SERVE_CHILD_CONNECTION_FILE";
        const LOG_PATH_PREFIX: &str = "ASTROCYTE_LOG_PATH=";
        // Well under the supervisor's 30 s drain window.
        const EXIT_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

        if let Some(connection_file_path) = std::env::var_os(CHILD_ENV) {
            let process_started_at_ms = now_ms();
            let handle = super::init_logging().unwrap();
            println!("{LOG_PATH_PREFIX}{}", handle.path().display());
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let result = runtime.block_on(async {
                let store = module_store_path(DEFAULT_MODULE_ID);
                let state = open_state_at_store(&store).unwrap();
                let config = ModuleConfig {
                    connection_file_path: PathBuf::from(connection_file_path),
                    module_id: DEFAULT_MODULE_ID.to_string(),
                };
                run(config, state, process_started_at_ms).await
            });
            // As in `main`: the runtime goes before `finish_process`.
            drop(runtime);
            let ended = format!("{result:?}");
            // A SIGTERM ending does not return from here.
            let code = finish_process(result);
            assert!(
                code == std::process::ExitCode::SUCCESS,
                "serving ended with {ended} and main would exit with {code:?}"
            );
            return None;
        }

        let temp = tempfile::TempDir::new().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let connection = ConnectionInfo {
            schema: SCHEMA_VERSION,
            wire_version: None,
            endpoints: vec![Endpoint {
                host: "127.0.0.1".into(),
                port: listener.local_addr().unwrap().port(),
            }],
            key: vec![7; KEY_LEN],
            daemon_id: [9; 16],
            pid: std::process::id(),
            daemon_ver: "test".into(),
        };
        let connection_file_path = temp.path().join("subc-connection.json");
        connection_file::write_atomic(&connection_file_path, &connection).unwrap();

        // The fake daemon: authenticate, take HELLO, answer HELLO_ACK, then
        // hold the connection open until released, and close it then.
        let (handshaken, handshake_done) = std::sync::mpsc::channel::<()>();
        let (release_daemon, daemon_released) = std::sync::mpsc::channel::<()>();
        // The accept deadline below must start when the child exists, not
        // when this thread does: on a loaded runner building and spawning the
        // child can take a long while, and that is not the child failing to
        // connect.
        let (child_spawned, child_exists) = std::sync::mpsc::channel::<()>();
        let daemon = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                    // A closed channel means the parent failed before
                    // spawning; there is no child to serve.
                    if tokio::task::spawn_blocking(move || child_exists.recv())
                        .await
                        .unwrap()
                        .is_err()
                    {
                        return;
                    }
                    let (mut stream, _) =
                        tokio::time::timeout(std::time::Duration::from_secs(30), listener.accept())
                            .await
                            .expect("the child never connected")
                            .unwrap();
                    authenticate_server(
                        &mut stream,
                        &connection.key,
                        &connection.daemon_id,
                        &connection.daemon_ver,
                        std::time::Duration::from_secs(5),
                    )
                    .await
                    .unwrap();
                    let hello = read_frame(&mut stream).await.unwrap().unwrap();
                    assert_eq!(hello.header.ty, FrameType::Hello);
                    write_frame(&mut stream, &hello_ack()).await.unwrap();
                    stream.flush().await.unwrap();
                    handshaken.send(()).unwrap();
                    // Close on release, or, as a real daemon does, once the
                    // module's GOODBYE arrives: a module that stops itself
                    // waits for that close before it closes its socket.
                    let released = tokio::task::spawn_blocking(move || daemon_released.recv());
                    tokio::select! {
                        _ = released => {}
                        () = async {
                            while let Ok(Some(frame)) = read_frame(&mut stream).await {
                                if frame.header.ty == FrameType::Goodbye {
                                    break;
                                }
                            }
                        } => {}
                    }
                    drop(stream);
                });
        });

        let stdout_path = temp.path().join("child.stdout");
        let stderr_path = temp.path().join("child.stderr");
        let home = temp.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &format!("tests::{name}"), "--nocapture"])
            .env(CHILD_ENV, &connection_file_path)
            .env("SUBC_MODULE_ID", DEFAULT_MODULE_ID)
            .env("CK_LOG", "info")
            .env("HOME", &home)
            .env("XDG_DATA_HOME", temp.path().join("data"))
            .env("XDG_CONFIG_HOME", temp.path().join("config"))
            .stdout(std::fs::File::create(&stdout_path).unwrap())
            .stderr(std::fs::File::create(&stderr_path).unwrap())
            .spawn()
            .unwrap();
        child_spawned.send(()).unwrap();
        let child_output = || {
            format!(
                "child stdout:\n{}\nchild stderr:\n{}",
                std::fs::read_to_string(&stdout_path).unwrap_or_default(),
                std::fs::read_to_string(&stderr_path).unwrap_or_default()
            )
        };

        if handshake_done
            .recv_timeout(std::time::Duration::from_secs(30))
            .is_err()
        {
            let _ = child.kill();
            panic!(
                "the child never completed the HELLO handshake\n{}",
                child_output()
            );
        }
        // The handler is installed before HELLO is sent, so the child is now
        // serving with the connection open and the refresher running.
        match stop {
            ChildStop::Sigterm => {
                let killed = std::process::Command::new("kill")
                    .args(["-TERM", &child.id().to_string()])
                    .status()
                    .unwrap();
                assert!(killed.success(), "kill -TERM failed");
            }
            ChildStop::DaemonEof => release_daemon.send(()).unwrap(),
        }
        let stopped_at = std::time::Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if stopped_at.elapsed() > EXIT_BOUND {
                let _ = child.kill();
                panic!(
                    "the child did not exit within {EXIT_BOUND:?} of {stop:?}\n{}",
                    child_output()
                );
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        // Already sent, and the receiver gone, in the EOF case.
        let _ = release_daemon.send(());
        daemon.join().unwrap();

        let output = child_output();
        let stdout = std::fs::read_to_string(&stdout_path).unwrap();
        let log_path = stdout
            .lines()
            .find_map(|line| line.strip_prefix(LOG_PATH_PREFIX))
            .unwrap_or_else(|| panic!("the child never reported its log path\n{output}"));
        let log = std::fs::read_to_string(log_path).unwrap();
        let bodies = log
            .lines()
            .map(|line| cortexkit_log::parse_line(line).unwrap().body.to_string())
            .collect();
        Some(ChildEnd {
            status,
            output,
            log,
            bodies,
        })
    }

    /// launchd stopping the daemon SIGTERMs the module's process group, and
    /// the supervisor's teardown sends SIGTERM before SIGKILL. Neither closes
    /// the connection first. The module must take the same clean stop as EOF
    /// (refresher stopped and joined, both shutdown lines logged) and then
    /// die by signal 15, because the supervisor respawns a module that died
    /// by a signal but leaves one that exited 0 stopped.
    ///
    /// Both halves are asserted because each alone is what a broken binary
    /// produced: with no handler the module died by signal 15 with no
    /// shutdown lines, and with a handler that exited 0 it logged both lines
    /// and stayed down.
    #[cfg(unix)]
    #[test]
    fn sigterm_while_the_daemon_connection_is_open_stops_cleanly_then_dies_by_sigterm() {
        use std::os::unix::process::ExitStatusExt;

        let Some(end) = serve_production_run_in_a_child(
            "sigterm_while_the_daemon_connection_is_open_stops_cleanly_then_dies_by_sigterm",
            ChildStop::Sigterm,
        ) else {
            return;
        };
        assert_eq!(
            (end.status.signal(), end.status.code()),
            (Some(15), None),
            "after its clean stop the module must die by SIGTERM so the supervisor \
             respawns it: {:?}\n{}",
            end.status,
            end.output
        );
        end.assert_shutdown_lines("sigterm");
    }

    /// Only SIGTERM re-raises. A non-registration TCP connection returns EOF
    /// to the owner, which still exits 0 after joining the refresher.
    #[cfg(unix)]
    #[test]
    fn tcp_daemon_eof_stops_cleanly_and_exits_zero() {
        use std::os::unix::process::ExitStatusExt;

        let Some(end) = serve_production_run_in_a_child(
            "tcp_daemon_eof_stops_cleanly_and_exits_zero",
            ChildStop::DaemonEof,
        ) else {
            return;
        };
        assert_eq!(
            (end.status.signal(), end.status.code()),
            (None, Some(0)),
            "a non-registration TCP EOF still returns to the owner and exits 0: {:?}\n{}",
            end.status,
            end.output
        );
        end.assert_shutdown_lines("eof");
    }

    #[test]
    fn store_lease_is_acquired_before_serving_connections() {
        let root = std::env::temp_dir().join(format!("astrocyte-lease-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let path = cortexkit_store::sqlite_store_path(root.to_str().unwrap(), DEFAULT_MODULE_ID);
        let first = open_state_at_store(&path).unwrap();
        let descriptor = storage_descriptor_at_store(&path);
        assert!(matches!(
            open_sqlite(&descriptor),
            Err(cortexkit_store::StoreError::Lease(_))
        ));
        drop(first);
        let _ = std::fs::remove_dir_all(root);
    }

    /// Backup and Restore skips a folder without this file, so a new computer
    /// has to get one without anybody's help.
    #[test]
    fn every_start_writes_the_list_that_backup_and_restore_reads() {
        let directory = tempfile::tempdir().unwrap();
        let store = directory.path().join("store.db");
        let list = directory.path().join("engram-catalog.json");
        for earlier in [None, Some("{\"schema_version\":1}")] {
            if let Some(earlier) = earlier {
                std::fs::write(&list, earlier).unwrap();
            }
            drop(open_state_at_store(store.to_str().unwrap()).unwrap());
            let written: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&list).unwrap()).unwrap();
            assert_eq!(written["module_id"], DEFAULT_MODULE_ID);
            let entries = written["entries"].as_array().unwrap();
            assert_eq!(entries.len(), 1, "{written}");
            assert!(directory
                .path()
                .join(entries[0]["path"].as_str().unwrap())
                .is_file());
        }
    }

    #[test]
    fn a_backup_list_that_cannot_be_written_does_not_stop_the_start() {
        let directory = tempfile::tempdir().unwrap();
        let store = directory.path().join("store.db");
        std::fs::create_dir_all(directory.path().join("engram-catalog.json/in the way")).unwrap();
        assert!(open_state_at_store(store.to_str().unwrap()).is_ok());
        // No half-written file stays behind.
        assert!(std::fs::read_dir(directory.path())
            .unwrap()
            .all(|entry| !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".tmp")));
    }

    #[test]
    fn store_refuses_a_different_owner_and_reopens_for_the_daemon() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("store.sqlite");
        let path = path.to_str().unwrap();
        drop(open_state_at_store(path).unwrap());

        for (module_id, storage_namespace) in [
            ("another-module", "astrocyte"),
            ("astrocyte", "another-namespace"),
        ] {
            let mut other = storage_descriptor_at_store(path);
            other.module_id = module_id.into();
            other.storage_namespace = storage_namespace.into();
            assert!(
                matches!(
                    open_sqlite(&other),
                    Err(cortexkit_store::StoreError::OwnershipMismatch { .. })
                ),
                "store accepted a writer owned by ({module_id}, {storage_namespace})"
            );
        }

        assert!(open_state_at_store(path).is_ok());
    }

    #[test]
    fn store_sqlite_version_includes_wal_reset_fix() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("store.sqlite");
        let store = open_sqlite(&storage_descriptor_at_store(path.to_str().unwrap())).unwrap();
        let mut version = String::new();
        store
            .with_conn(|conn| {
                version = conn.query_row("SELECT sqlite_version()", [], |row| row.get(0))?;
                Ok(())
            })
            .unwrap();
        let parts: Vec<u32> = version
            .split('.')
            .map(|part| part.parse().unwrap())
            .collect();
        assert!(
            parts.len() == 3 && parts.as_slice() >= [3, 51, 3].as_slice(),
            "store SQLite {version} is older than the WAL-reset fix (3.51.3)"
        );
    }

    /// A relative data home is refused with the reason, and an absolute one is
    /// kept unchanged. The startup integration test checks that the refusal
    /// leaves no files behind in the launch directory.
    #[test]
    fn data_home_must_be_absolute() {
        let refusal = super::absolute_data_home(PathBuf::from(".local/share")).unwrap_err();
        assert!(refusal.contains("resolved to the relative"), "{refusal}");
        let home = std::env::temp_dir().join("astrocyte-data-home");
        assert_eq!(super::absolute_data_home(home.clone()).unwrap(), home);
    }

    /// The previous folder counts only when `XDG_DATA_HOME` leaves the choice
    /// to the platform, and an empty variable counts as unset.
    #[test]
    fn roaming_store_is_the_windows_default_without_xdg_data_home() {
        let store = |variables: &[(&str, &str)]| {
            super::roaming_store(|name| {
                let (_, value) = variables.iter().find(|(set, _)| *set == name)?;
                Some(value.into())
            })
        };
        let in_folder =
            |folder: PathBuf| Some(folder.join("cortexkit").join("astrocyte").join("store.db"));
        assert_eq!(
            store(&[("XDG_DATA_HOME", ""), ("APPDATA", "roaming")]),
            in_folder(PathBuf::from("roaming"))
        );
        assert_eq!(
            store(&[("APPDATA", ""), ("USERPROFILE", "profile")]),
            in_folder(PathBuf::from("profile").join("AppData").join("Roaming"))
        );
        assert_eq!(
            store(&[("XDG_DATA_HOME", "data"), ("APPDATA", "roaming")]),
            None
        );
        assert_eq!(store(&[]), None);
    }
}

#[cfg(test)]
mod launch_nonce_tests {
    use super::*;
    use subc_protocol::{manifest::LaunchNonceSource, ModuleHelloBody};

    /// Scan every workspace crate's Rust source, including tests. The line-level rule
    /// rejects nonce-key literals on the same line as an env::var or var_os call,
    /// and rejects nonce environment constant identifiers anywhere in code.
    /// Comments are ignored; child env/env_remove setters are not reads. There is
    /// no file allowlist, so production files and this test module are both guarded.
    #[test]
    fn shipped_source_never_reads_launch_nonce_environment_directly() {
        fn rust_files(directory: &Path, files: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    rust_files(&path, files);
                } else if path.extension().is_some_and(|extension| extension == "rs") {
                    files.push(path);
                }
            }
        }

        // Keep comment text out of the scan while preserving newlines for diagnostics.
        fn without_comments(source: &str) -> String {
            let mut chars = source.chars().peekable();
            let mut code = String::new();
            let mut block_depth = 0;
            let mut quoted = false;
            let mut escaped = false;
            while let Some(ch) = chars.next() {
                if block_depth > 0 {
                    if ch == '/' && chars.peek() == Some(&'*') {
                        chars.next();
                        block_depth += 1;
                    } else if ch == '*' && chars.peek() == Some(&'/') {
                        chars.next();
                        block_depth -= 1;
                        code.push(' ');
                    } else if ch == '\n' {
                        code.push(ch);
                    }
                } else if quoted {
                    code.push(ch);
                    if escaped {
                        escaped = false;
                    } else if ch == '\\' {
                        escaped = true;
                    } else if ch == '"' {
                        quoted = false;
                    }
                } else if ch == '/' && chars.peek() == Some(&'/') {
                    for next in chars.by_ref() {
                        if next == '\n' {
                            code.push(next);
                            break;
                        }
                    }
                } else if ch == '/' && chars.peek() == Some(&'*') {
                    chars.next();
                    block_depth = 1;
                    code.push(' ');
                } else {
                    code.push(ch);
                    quoted = ch == '"';
                }
            }
            code
        }

        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap();
        let mut files = Vec::new();
        for entry in std::fs::read_dir(root.join("crates")).unwrap() {
            let src = entry.unwrap().path().join("src");
            if src.is_dir() {
                rust_files(&src, &mut files);
            }
        }
        assert!(!files.is_empty(), "no workspace Rust source was scanned");
        assert!(files.contains(&root.join("crates/astrocyte-module/src/main.rs")));

        let keys = ["SUBC_LAUNCH_NONCE", "SUBC_LAUNCH_NONCE_FD"];
        let constants = [
            concat!("SUBC_LAUNCH_", "NONCE_ENV"),
            concat!("LAUNCH_NONCE_", "ENV"),
            concat!("LAUNCH_NONCE_FD_", "ENV"),
        ];
        // Whether one line reads the launch nonce from the environment: an
        // `env::var(` or `var_os(` call with a nonce key literal on the same line,
        // or any use of a nonce environment-name constant. Whitespace is ignored.
        // Callers pass lines from `without_comments`, so a comment that merely
        // names a key is never flagged.
        let flags_line = |line: &str| {
            let compact: String = line.chars().filter(|ch| !ch.is_whitespace()).collect();
            let reads_env = compact.contains(concat!("env::", "var("))
                || compact.contains(concat!("var_", "os("));
            let nonce_literal = keys
                .iter()
                .any(|key| compact.contains(&format!("\"{key}\"")));
            let nonce_constant = line
                .split(|ch: char| !ch.is_alphanumeric() && ch != '_')
                .any(|token| constants.contains(&token));
            (reads_env && nonce_literal) || nonce_constant
        };

        // Positive control, run every time: reads the scan must catch, built at
        // run time so this file's own text never contains one. A rule change that
        // stops catching any of them fails here, before the scan can pass
        // vacuously. The last line is a child-environment setter, which is not a
        // read and must stay allowed.
        let quoted = |key: &str| format!("\"{key}\"");
        for planted in [
            format!("let n = std::env::{}{});", "var(", quoted(keys[0])),
            format!("let n = std::env::{} {} );", "var_os(", quoted(keys[1])),
            format!("let n = {}::{};", "subc_protocol", constants[0]),
        ] {
            assert!(
                flags_line(&planted),
                "the scan rule missed a planted read: {planted}"
            );
        }
        let setter = format!("command.env_remove({});", quoted(keys[0]));
        assert!(
            !flags_line(&setter),
            "the scan rule flagged a child-env setter: {setter}"
        );

        let mut violations = Vec::new();
        for file in &files {
            let source = std::fs::read_to_string(file).unwrap();
            for (line_index, line) in without_comments(&source).lines().enumerate() {
                if flags_line(line) {
                    violations.push(format!(
                        "{}:{}: {}",
                        file.strip_prefix(root).unwrap().display(),
                        line_index + 1,
                        line.trim()
                    ));
                }
            }
        }
        assert!(
            violations.is_empty(),
            "direct launch-nonce environment access (use subc_os::launch_nonce):\n{}",
            violations.join("\n")
        );
        println!("scanned {} workspace Rust source files", files.len());
    }

    // subc-os reads the nonce once per process and caches it, so each case
    // runs in its own child process with its own environment.
    fn in_child(name: &str, env: &[(&str, &str)], check: impl FnOnce()) {
        if std::env::var("ASTROCYTE_NONCE_TEST").as_deref() == Ok(name) {
            check();
            return;
        }
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                &format!("launch_nonce_tests::{name}"),
                "--nocapture",
            ])
            .env("ASTROCYTE_NONCE_TEST", name)
            .env_remove("SUBC_LAUNCH_NONCE")
            .env_remove("SUBC_LAUNCH_NONCE_FD");
        for (key, value) in env {
            command.env(key, value);
        }
        let output =
            crate::test_support::output_within(&mut command, &format!("child test {name}"));
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    /// Serve against a stand-in daemon through the real serving path and
    /// return how serving ended and the HELLO the daemon received, if any.
    /// The daemon answers HELLO_ACK and then closes the connection.
    async fn hello_or_error() -> (Result<LoopEnd, ModuleError>, Option<ModuleHelloBody>) {
        let daemon = tests::FakeDaemon::start().await;
        let refresher = tests::IdleRefresher::new();
        let config = ModuleConfig {
            connection_file_path: daemon.config.connection_file_path.clone(),
            module_id: DEFAULT_MODULE_ID.to_string(),
        };
        let state = Arc::new(crate::test_support::test_state());
        let starter = refresher.starter();
        let serving = tokio::spawn(async move {
            serve_module(&config, state, starter, std::future::pending::<()>()).await
        });
        let received = tokio::spawn(async move {
            let (mut stream, hello) = daemon.accept().await;
            tests::send(&mut stream, tests::hello_ack()).await;
            hello
        });
        let result = tokio::time::timeout(crate::test_support::HANG_GUARD, serving)
            .await
            .expect("serving did not end")
            .unwrap();
        // A module that never connected leaves the daemon waiting.
        let hello = if result.is_ok() || received.is_finished() {
            Some(received.await.unwrap())
        } else {
            received.abort();
            None
        };
        (result, hello)
    }

    #[test]
    fn a_nonce_from_the_environment_is_sent_and_named_env() {
        in_child(
            "a_nonce_from_the_environment_is_sent_and_named_env",
            &[("SUBC_LAUNCH_NONCE", "env-nonce")],
            || {
                let runtime = tokio::runtime::Runtime::new().unwrap();
                let (result, hello) = runtime.block_on(hello_or_error());
                assert!(matches!(result, Ok(LoopEnd::Eof)), "{result:?}");
                let hello = hello.expect("a HELLO frame");
                assert_eq!(hello.launch_nonce.as_deref(), Some("env-nonce"));
                let provenance = hello.manifest.provenance.expect("provenance");
                assert_eq!(provenance.launch_nonce_source, Some(LaunchNonceSource::Env));
            },
        );
    }

    /// With no nonce handed over, HELLO carries none and names no source:
    /// the provenance never claims a place a nonce was read from.
    #[test]
    fn a_hello_without_a_nonce_names_no_source() {
        in_child("a_hello_without_a_nonce_names_no_source", &[], || {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let (result, hello) = runtime.block_on(hello_or_error());
            assert!(matches!(result, Ok(LoopEnd::Eof)), "{result:?}");
            let hello = hello.expect("a HELLO frame");
            assert_eq!(hello.launch_nonce, None);
            let provenance = hello.manifest.provenance.expect("provenance");
            assert_eq!(provenance.launch_nonce_source, None);
        });
    }

    // Unix descriptor handoffs are authoritative: a malformed one cannot fall
    // back to the environment. Windows has no descriptor handoff and uses env.
    #[cfg(unix)]
    #[test]
    fn a_broken_descriptor_handoff_sends_no_hello_and_never_uses_the_environment_copy() {
        in_child(
            "a_broken_descriptor_handoff_sends_no_hello_and_never_uses_the_environment_copy",
            &[
                ("SUBC_LAUNCH_NONCE_FD", "not-an-fd"),
                ("SUBC_LAUNCH_NONCE", "env-nonce"),
            ],
            || {
                let runtime = tokio::runtime::Runtime::new().unwrap();
                let (result, hello) = runtime.block_on(hello_or_error());
                let error = result
                    .expect_err("a broken handoff must refuse")
                    .to_string();
                assert!(error.contains("launch nonce"), "{error}");
                assert!(hello.is_none(), "a HELLO was sent: {hello:?}");
            },
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_uses_the_environment_nonce_and_ignores_the_descriptor_variable() {
        in_child(
            "windows_uses_the_environment_nonce_and_ignores_the_descriptor_variable",
            &[
                ("SUBC_LAUNCH_NONCE_FD", "not-an-fd"),
                ("SUBC_LAUNCH_NONCE", "env-nonce"),
            ],
            || {
                let runtime = tokio::runtime::Runtime::new().unwrap();
                let (result, hello) = runtime.block_on(hello_or_error());
                assert!(matches!(result, Ok(LoopEnd::Eof)), "{result:?}");
                let hello = hello.expect("a HELLO frame");
                assert_eq!(hello.launch_nonce.as_deref(), Some("env-nonce"));
                let provenance = hello.manifest.provenance.expect("provenance");
                assert_eq!(provenance.launch_nonce_source, Some(LaunchNonceSource::Env));
            },
        );
    }
}

#[cfg(test)]
mod logging_tests {
    use super::*;
    use crate::test_support as refresher;

    // Global subscribers and environment belong to a process, not a test thread.
    // Each child writes only under its parent's unique temporary data directory.
    fn isolated(name: &str, spec: &str, check: impl FnOnce(cortexkit_log::Handle)) {
        if std::env::var("ASTROCYTE_LOG_TEST").as_deref() == Ok(name) {
            check(cortexkit_log::init_from_env().unwrap());
            return;
        }
        let root =
            std::env::temp_dir().join(format!("astrocyte-logging-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let output = crate::test_support::output_within(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &format!("logging_tests::{name}"), "--nocapture"])
                .env("ASTROCYTE_LOG_TEST", name)
                .env("SUBC_MODULE_ID", "astrocyte")
                .env("CK_LOG", spec)
                .env("XDG_DATA_HOME", &root),
            &format!("child test {name}"),
        );
        std::fs::remove_dir_all(root).unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn connection_end_hook_alone_stops_the_refresher_and_logs_once() {
        isolated(
            "connection_end_hook_alone_stops_the_refresher_and_logs_once",
            "info",
            |log| {
                let runtime = tokio::runtime::Runtime::new().unwrap();
                let idle = tests::IdleRefresher::new();
                runtime.block_on(async {
                    let state = Arc::new(refresher::test_state());
                    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
                    let thread = idle.starter()(Arc::clone(&state), Arc::clone(&stop)).unwrap();
                    let shutdown = Arc::new(Shutdown::new(Arc::clone(&stop), thread));
                    let handler = AstrocyteHandler {
                        confirmation_required: false,
                        module_id: DEFAULT_MODULE_ID.into(),
                        state,
                        routes: RouteBinds::default(),
                        connection_end: Arc::new(Mutex::new(None)),
                        subscriptions_stopping: tokio::sync::watch::Sender::new(false),
                        shutdown: Some(Arc::clone(&shutdown)),
                    };
                    // No serve future exists: only the hook can request and
                    // finish this stop before the SDK ends the process.
                    tokio::time::timeout(
                        refresher::HANG_GUARD,
                        handler.on_connection_end(ConnectionEnd::Eof),
                    )
                    .await
                    .expect("the connection-end hook did not finish shutdown");
                    assert!(
                        stop.load(std::sync::atomic::Ordering::Relaxed),
                        "the connection-end hook did not stop the refresher"
                    );
                    assert!(
                        matches!(shutdown.refresher_join.peek(), Some(Ok(()))),
                        "the hook returned before joining the refresher"
                    );
                    assert!(*handler.subscriptions_stopping.borrow());
                    // A later owner or a second end notification cannot log
                    // another shutdown or change the first end cause.
                    handler.on_connection_end(ConnectionEnd::Goodbye).await;
                    assert!(matches!(
                        shutdown.finish(&handler.state).await,
                        Ok(LoopEnd::Eof)
                    ));
                });
                let text = std::fs::read_to_string(log.path()).unwrap();
                let bodies: Vec<_> = text
                    .lines()
                    .map(|line| cortexkit_log::parse_line(line).unwrap().body.to_string())
                    .collect();
                let stopping: Vec<_> = bodies
                    .iter()
                    .enumerate()
                    .filter(|(_, body)| body.starts_with("stopping refresher"))
                    .collect();
                let stopped: Vec<_> = bodies
                    .iter()
                    .enumerate()
                    .filter(|(_, body)| {
                        body.starts_with(
                            "refresher stopped; the final budget write is still pending",
                        )
                    })
                    .collect();
                assert_eq!(stopping.len(), 1, "{text}");
                assert_eq!(stopped.len(), 1, "{text}");
                assert!(stopping[0].0 < stopped[0].0, "{text}");
                assert!(stopping[0].1.contains("cause=eof"), "{text}");
                assert!(stopping[0].1.contains("clean=true"), "{text}");
                assert!(stopped[0].1.contains("stop_ms="), "{text}");
            },
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sigterm_winning_a_connection_end_keeps_its_cause_and_joins_once() {
        let idle = tests::IdleRefresher::new();
        let state = Arc::new(refresher::test_state());
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let thread = idle.starter()(Arc::clone(&state), Arc::clone(&stop)).unwrap();
        let shutdown = Arc::new(Shutdown::new(stop, thread));
        let handler = AstrocyteHandler {
            confirmation_required: false,
            module_id: DEFAULT_MODULE_ID.into(),
            state,
            routes: RouteBinds::default(),
            connection_end: Arc::new(Mutex::new(None)),
            subscriptions_stopping: tokio::sync::watch::Sender::new(false),
            shutdown: Some(Arc::clone(&shutdown)),
        };
        shutdown.begin(Ok(LoopEnd::Sigterm), &handler.subscriptions_stopping);
        tokio::time::timeout(refresher::HANG_GUARD, async {
            tokio::join!(
                handler.on_connection_end(ConnectionEnd::Eof),
                shutdown.finish(&handler.state),
            )
            .1
        })
        .await
        .expect("racing shutdown callers did not finish")
        .map(|end| assert_eq!(end, LoopEnd::Sigterm))
        .unwrap();
    }

    #[test]
    fn wire_module_id_matches_filterable_logger_root() {
        isolated(
            "wire_module_id_matches_filterable_logger_root",
            "off,astrocyte=debug",
            |handle| {
                // `serve_module` hands the serve helper this manifest, and the
                // helper sends it in HELLO unchanged.
                let config = ModuleConfig {
                    connection_file_path: PathBuf::new(),
                    module_id: std::env::var(SUBC_MODULE_ID_ENV).unwrap(),
                };
                let wire_id = manifest(&config.module_id).module_id;
                log_terminal_error(&"root probe");
                let contents = std::fs::read_to_string(handle.path()).unwrap();
                let lines: Vec<_> = contents
                    .lines()
                    .map(|line| cortexkit_log::parse_line(line).unwrap())
                    .collect();
                assert_eq!(lines.len(), 1, "{contents}");
                assert_eq!(lines[0].logger, wire_id);
                assert_eq!(wire_id, "astrocyte");
            },
        );
    }

    #[test]
    fn every_declared_logger_emits_its_component() {
        isolated(
            "every_declared_logger_emits_its_component",
            "trace",
            |handle| {
                log_terminal_error(&"root probe");
                refresher::log_producer_drain_failed("broca", "drain probe", &Ok(()));
                refresher::log_pricing_failed("pricing probe");
                refresher::log_capacity_failed("capacity probe");
                refresher::log_config_retained("config probe");
                let contents = std::fs::read_to_string(handle.path()).unwrap();
                let names: Vec<_> = contents
                    .lines()
                    .map(|line| cortexkit_log::parse_line(line).unwrap().logger)
                    .collect();
                assert_eq!(
                    names,
                    [
                        "astrocyte",
                        "astrocyte.drain",
                        "astrocyte.pricing",
                        "astrocyte.capacity",
                        "astrocyte.config"
                    ]
                );
            },
        );
    }

    #[test]
    fn degraded_state_events_are_warn_or_higher() {
        isolated(
            "degraded_state_events_are_warn_or_higher",
            "trace",
            |handle| {
                refresher::log_config_retained("config probe");
                refresher::log_producer_drain_failed("broca", "drain probe", &Ok(()));
                let contents = std::fs::read_to_string(handle.path()).unwrap();
                let lines: Vec<_> = contents
                    .lines()
                    .map(|line| cortexkit_log::parse_line(line).unwrap())
                    .collect();
                assert_eq!(lines.len(), 2, "{contents}");
                for line in lines {
                    assert!(
                        matches!(
                            line.level,
                            cortexkit_log::ParsedLevel::Warn | cortexkit_log::ParsedLevel::Error
                        ),
                        "degraded event below warn: {line:?}"
                    );
                }
            },
        );
    }

    /// The logger and this module must agree about whether an absent
    /// SUBC_MODULE_ID is fatal. Driven through the PRODUCTION `init_logging`
    /// in a child with the variable removed, so it asserts the fallback arm
    /// rather than the crate's behaviour: a bare `init_from_env` refuses here,
    /// and the refusal would blame a variable no operator sets by hand.
    ///
    /// The stakes are not cosmetic --- `--check-config` runs unsupervised in
    /// the deploy recipe and survives only because it returns before logging
    /// is initialised. This test is what stops a later refactor moving
    /// initialisation earlier and breaking the preflight silently.
    #[test]
    fn unsupervised_startup_names_its_own_module_rather_than_refusing() {
        let name = "unsupervised_startup_names_its_own_module_rather_than_refusing";
        if std::env::var("ASTROCYTE_LOG_TEST").as_deref() == Ok(name) {
            let handle = super::init_logging().expect(
                "unsupervised startup must name its own module rather than refusing on \
                 SUBC_MODULE_ID",
            );
            tracing::error!(target: "astrocyte", "unsupervised probe");
            let contents = std::fs::read_to_string(handle.path()).unwrap();
            let line = cortexkit_log::parse_line(contents.lines().next().unwrap()).unwrap();
            assert_eq!(line.logger, DEFAULT_MODULE_ID);
            return;
        }
        let root =
            std::env::temp_dir().join(format!("astrocyte-logging-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let output = crate::test_support::output_within(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &format!("logging_tests::{name}"), "--nocapture"])
                .env("ASTROCYTE_LOG_TEST", name)
                .env_remove("SUBC_MODULE_ID")
                .env("CK_LOG", "trace")
                .env("XDG_DATA_HOME", &root),
            &format!("child test {name}"),
        );
        std::fs::remove_dir_all(&root).unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn a_ledger_left_in_the_earlier_folder_is_named_in_one_warning() {
        isolated(
            "a_ledger_left_in_the_earlier_folder_is_named_in_one_warning",
            "info",
            |log| {
                let root = tempfile::tempdir().unwrap();
                let (new, earlier) = (root.path().join("new"), root.path().join("earlier"));
                let (new_store, earlier_store) = (new.join("store.db"), earlier.join("store.db"));
                std::fs::create_dir(&earlier).unwrap();

                // No earlier ledger: an ordinary first start.
                warn_of_ledger_left_behind(&new_store, &earlier_store);
                std::fs::write(&earlier_store, b"ledger").unwrap();
                warn_of_ledger_left_behind(&new_store, &earlier_store);
                // The next start finds a ledger in the new folder.
                std::fs::create_dir(&new).unwrap();
                std::fs::write(&new_store, b"ledger").unwrap();
                warn_of_ledger_left_behind(&new_store, &earlier_store);

                let contents = std::fs::read_to_string(log.path()).unwrap();
                let lines: Vec<_> = contents
                    .lines()
                    .map(|line| cortexkit_log::parse_line(line).unwrap())
                    .collect();
                assert_eq!(lines.len(), 1, "{contents}");
                assert_eq!(lines[0].level, cortexkit_log::ParsedLevel::Warn);
                for (field, folder) in [("earlier_folder", &earlier), ("new_folder", &new)] {
                    let name = folder.file_name().unwrap().to_str().unwrap();
                    assert!(
                        contents.contains(field) && contents.contains(name),
                        "{contents}"
                    );
                }
                assert!(contents.contains("stop CortexKit"), "{contents}");
                assert_eq!(std::fs::read(&earlier_store).unwrap(), b"ledger");
            },
        );
    }
}
