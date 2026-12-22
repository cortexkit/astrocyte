//! Catalog discovery and wake handling are separate from scheduling so peer retries stay together.

use super::*;

/// Connect a test catalog without a shutdown flag, using the same discovery
/// probe as the refresher. No local catalog file is read.
#[cfg(test)]
pub fn connect_catalog(
    connection: Arc<dyn CatalogConnection>,
) -> Result<CatalogClient, astrocyte_core::catalog_client::CatalogClientError> {
    CatalogClient::connect(connection)
}

pub fn catalog_history_boundary(client: &CatalogClient) -> i64 {
    client.history_start_ms()
}

/// A configured catalog whose history boundary has not yet been discovered.
/// Built at startup without network; the loop retries discovery each tick.
///
/// Discovery is the one catalog call that cannot be deferred to a per-event
/// pricing failure, because every later call needs the boundary. It used to
/// run at startup and a refusal exited the process. On a daemon restart every
/// module boots at once and fusiform is not yet registered. The supervisor
/// marks a module `failed` after three crashes within ten minutes, and three
/// refusals inside half a second did that: the module stayed down for a peer
/// that was seconds from live. So a module registers first and fails only
/// when it uses the peer; it never blocks startup waiting for one.
pub struct PendingCatalog {
    pub(super) connection: Arc<dyn CatalogConnection>,
}

impl PendingCatalog {
    /// One discovery attempt. `Ok(true)` installed the catalog; `Ok(false)`
    /// means it did not and the caller tries again next tick; `Err` is a
    /// local (store) failure.
    ///
    /// NO REFUSAL FROM THE PEER IS FATAL HERE. This once returned Err on a
    /// non-retryable refusal, which killed the refresher thread at startup
    /// and used up the supervisor's three restarts in seconds -- against a
    /// healthy producer one protocol version behind, whose boundary refusal
    /// carried a code the classifier did not expect. A catalog that cannot be discovered costs
    /// pricing; it must not cost ingest or capacity, which do not depend on
    /// it. The distinction the kind still buys is the log line: a retryable
    /// refusal is the peer warming, anything else is a contract question and
    /// is named as one on every tick until someone reads it.
    pub fn try_connect(&self, state: &SharedState, stop: &AtomicBool) -> Result<bool, String> {
        match CatalogClient::connect_until_stopped(Arc::clone(&self.connection), stop) {
            Ok(Some(catalog)) => {
                if stop.load(Ordering::Relaxed) {
                    return Ok(false);
                }
                let boundary = catalog_history_boundary(&catalog);
                state.install_catalog(Some(catalog))?;
                tracing::info!(target: "pricing", boundary, "fusiform history boundary discovered");
                Ok(true)
            }
            Ok(None) => Ok(false),
            // Refused before it reached the peer, because catalog data may not
            // be used now. The trust gate has logged why.
            Err(astrocyte_core::catalog_client::CatalogClientError::BoundaryRefusal {
                error,
                ..
            }) if state
                .catalog_trust()
                .waiting()
                .is_some_and(|waiting| waiting.reason() == error.code) =>
            {
                Ok(false)
            }
            // Every new computer goes through this, so it is no warning.
            Err(astrocyte_core::catalog_client::CatalogClientError::HistoryLoading) => {
                tracing::info!(target: "pricing", "the catalog is still loading its price history, pricing deferred");
                Ok(false)
            }
            Err(error) if error.is_retryable() => {
                tracing::warn!(target: "pricing", ?error, "catalog not yet reachable, pricing deferred");
                Ok(false)
            }
            Err(error) => {
                tracing::error!(target: "pricing", ?error,
                    "catalog discovery refused (not a warming peer; check the producer's protocol version), pricing deferred"
                );
                Ok(false)
            }
        }
    }
}

/// The pending catalog (if discovery has not yet succeeded) and the plan-price
/// source, both on one fusiform client so they share its connection.
pub(super) type ConfiguredFusiform = (Option<PendingCatalog>, Option<Arc<dyn PlanPriceSource>>);

/// The folder every CortexKit module keeps its data under, this module's own
/// store included. The Model Catalog publishes its trust file there.
fn cortexkit_data_folder() -> PathBuf {
    // Tests must not depend on a developer's live trust file.
    #[cfg(any(test, feature = "test-support"))]
    let home = std::env::temp_dir().join(format!(
        "astrocyte-test-data-without-catalog-trust-{}",
        std::process::id()
    ));
    #[cfg(not(any(test, feature = "test-support")))]
    let home = PathBuf::from(cortexkit_store_types::resolve_data_home());
    home.join("cortexkit")
}

pub(super) fn configure_catalog(
    state: &SharedState,
    access: Option<crate::peer_exchange::PeerAccess>,
    stop: &AtomicBool,
) -> Result<ConfiguredFusiform, String> {
    let Some(access) = access else {
        state.install_catalog(None)?;
        return Ok((None, None));
    };
    // Constructing the transport reads no socket; only discovery does.
    let client = Arc::new(crate::fusiform_client::FusiformClient::new(access.clone())?);
    state.configure_catalog_trust(&cortexkit_data_folder(), client.clone())?;
    let client = Arc::new(crate::catalog_trust::TrustedCatalog::new(state, client));
    let plan_prices: Arc<dyn PlanPriceSource> = client.clone();
    let connection: Arc<dyn CatalogConnection> = client;
    let pending = PendingCatalog { connection };
    // Only fixtures may connect during initialization; the supervised first
    // attempt runs on the refresher after HELLO_ACK, never before serving.
    let can_probe = match access {
        crate::peer_exchange::PeerAccess::Module(_) => false,
        #[cfg(any(test, feature = "test-support"))]
        crate::peer_exchange::PeerAccess::Fixture(_) => true,
    };
    if can_probe && pending.try_connect(state, stop)? {
        return Ok((None, Some(plan_prices)));
    }
    Ok((Some(pending), Some(plan_prices)))
}

/// Reads the trust file again when the bus says that it changed, or when a
/// catalog reply belonged to another trust period. Full ticks check it anyway.
/// A wake within a second of the last read stays queued, so a burst of wakes
/// costs one read.
pub(super) fn catalog_trust_wake_tick(state: &SharedState) {
    let gate = state.catalog_trust();
    if !gate.may_check() {
        return;
    }
    if let Some(ticket) = state.event_wakes().begin_periodic(
        crate::event_wakes::Source::CatalogTrust,
        gate.recheck_due(),
        current_time_ms(),
    ) {
        let waiting = state.check_catalog_trust();
        ticket.finish(waiting != Some(crate::catalog_trust::Waiting::Unreadable));
    }
}

pub(super) fn catalog_wake_tick(
    state: &SharedState,
    pending: &mut Option<PendingCatalog>,
    multiplier: &mut MultiplierStage,
    stop: &AtomicBool,
    full_tick: bool,
) {
    if stop.load(Ordering::Relaxed) {
        return;
    }
    // Copies dropped with an old trust period are read back at once rather
    // than at the next catalog change.
    let reread = state.catalog_trust().take_reread_due();
    let wakes = state.event_wakes();
    let source = crate::event_wakes::Source::Catalog;
    let now = current_time_ms();
    let Some(ticket) = wakes
        .begin(source, full_tick, now)
        .or_else(|| wakes.begin_periodic(source, reread, now))
    else {
        return;
    };
    if let Some(discovery) = pending.as_ref() {
        // Discovery reads the history boundary; rate-era refresh below reads
        // the version. Keep both authoritative reads in this one coalesced
        // cycle when discovery succeeds, as on the original full-tick path.
        match discovery.try_connect(state, stop) {
            Ok(true) => *pending = None,
            Ok(false) => {
                ticket.finish(false);
                return;
            }
            Err(error) => {
                tracing::error!(target: "pricing", %error, "install catalog failed");
                ticket.finish(false);
                return;
            }
        }
    }
    if state.catalog_client().is_none() || stop.load(Ordering::Relaxed) {
        ticket.finish(false);
        return;
    }
    if let Some(waiting) = state.check_catalog_trust() {
        // Nothing can be read until the trust changes, and that change starts
        // a new read, so only an unanswered check is worth retrying.
        ticket.finish(waiting != crate::catalog_trust::Waiting::Unreadable);
        return;
    }
    multiplier.follow_trust_epoch(state.catalog_trust().epoch());
    // The read below answers any request the check itself just made.
    state.catalog_trust().take_reread_due();
    match catalog_rates_tick(
        state,
        &mut multiplier.rate_backoff,
        multiplier.plan_prices.as_deref(),
    ) {
        Ok(pending) => {
            multiplier.rates_pending = pending;
            // Decisions postponed over a trust change wait for the facts, so
            // a failed read of them is retried on every full tick.
            let facts_missing = multiplier.plan_prices.is_some() && state.charge_basis_facts_owed();
            ticket.finish(!facts_missing);
        }
        Err(error) => {
            tracing::warn!(target: "valuation", %error, "rate timeline refresh deferred");
            ticket.finish(false);
        }
    }
}
