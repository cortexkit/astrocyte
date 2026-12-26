//! Whether the Model Catalog may be used right now.
//!
//! The Model Catalog withdraws its trust when a signing key is compromised.
//! While it is withdrawn nothing derived from the catalog may price a call or
//! choose its charge basis, but recording goes on. `fusiform_protocol` owns the
//! trust file's format and the rule for judging a copy; this module decides
//! when to read the file, remembers the answer, and drops this store's copies
//! when the trust period changes.

use std::{
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{Duration, Instant},
};

use astrocyte_core::{
    catalog_client::{CatalogCallError, CatalogConnection},
    catalog_trust::{self, HeldTrust},
    charge_basis::DeferralCause,
    multiplier::PlanPriceSource,
};
use fusiform_protocol::{
    catalog_trust_path, read_catalog_trust, CatalogGetRequest, CatalogGetResponse, CatalogTrust,
    CatalogTrustState, CatalogUse, HistoryRequest, HistoryResponse, PlanPricesRequest,
    PlanPricesResponse, StatusRequest, StatusResponse, CODE_CATALOG_WITHDRAWN,
};
use serde_json::{json, Value};

use crate::state::{SharedState, WeakState};

const CODE_TRUST_UNREADABLE: &str = "catalog_trust_unreadable";
/// The trust file is read at most this often.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);
/// How long to wait for the status reply that stands in for a missing file.
const STATUS_TIMEOUT: Duration = Duration::from_secs(2);

/// Why work that needs the catalog waits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Waiting {
    Withdrawn,
    /// Nobody could say whether the catalog is trusted. The work waits the
    /// same way, but this is never reported as a withdrawal.
    Unreadable,
    /// The catalog has not verified its first release, so it serves no data.
    FirstReleasePending,
}

impl Waiting {
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::Withdrawn => CODE_CATALOG_WITHDRAWN,
            Self::Unreadable => CODE_TRUST_UNREADABLE,
            Self::FirstReleasePending => "catalog_first_release_pending",
        }
    }
}

struct Source {
    path: PathBuf,
    /// Asked for `catalog.status` when the file is missing.
    status: Arc<dyn CatalogConnection>,
}

#[derive(Default)]
struct Current {
    /// Absent when no catalog is configured, and then nothing ever waits.
    source: Option<Arc<Source>>,
    waiting: Option<Waiting>,
    /// What the log last said about `waiting`; see `Finding::NotAsked`.
    logged: Option<Waiting>,
    /// When the present withdrawal began, once the trust file has said so.
    withdrawn_since_ms: Option<i64>,
    /// The id this store's copies were read under and the last state seen.
    held: HeldTrust,
    /// What the store has of `held`. They differ only after a failed write,
    /// which the next check repeats.
    stored: HeldTrust,
    file_missing: bool,
    /// The Model Catalog answered without a trust state, so it predates trust.
    /// That holds until it shows otherwise, except after a withdrawal, which
    /// only a verified state ends. Remembering it saves a status call per
    /// check, and keeps an older catalog's restart from delaying decisions.
    older_catalog: bool,
    last_checked: Option<Instant>,
    /// A reply named another trust period, so the file must be read again.
    recheck: bool,
    /// Moves each time the copies are dropped, for in-memory derived state.
    epoch: u64,
    /// The catalog became usable and its facts have not been read since.
    reread_due: bool,
    /// This process has applied a vault listing requested in this epoch.
    vault_listed: bool,
}

impl Current {
    /// The last state seen was a withdrawal, or nothing verified came since.
    fn withdrawn(&self) -> bool {
        self.held.last_state == Some(CatalogTrustState::Withdrawn)
    }
}

/// The last answer about the catalog's trust, shared by the refresher, intake
/// and the served operations.
#[derive(Default)]
pub(crate) struct Gate {
    current: Mutex<Current>,
    /// Held across a whole check, including its status call and store write.
    /// `current` never is, so intake does not wait for a check.
    checking: Mutex<()>,
}

/// What one look at the trust sources found.
enum Finding {
    Trust(CatalogTrust),
    OlderCatalog,
    Unreadable(String),
    /// The file is missing, and Model Catalog could not be asked yet.
    NotAsked,
}

impl Gate {
    fn current(&self) -> MutexGuard<'_, Current> {
        self.current.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn waiting(&self) -> Option<Waiting> {
        self.current().waiting
    }

    #[cfg(test)]
    pub(crate) fn logged(&self) -> Option<Waiting> {
        self.current().logged
    }

    /// Changes when the catalog copies are dropped. Anything derived from them
    /// in memory under an earlier epoch must be dropped too, even if the
    /// catalog's rates version comes back unchanged.
    pub(crate) fn epoch(&self) -> u64 {
        self.current().epoch
    }

    /// Whether the copies must be read again because the catalog has just
    /// become usable. Cleared by the call: a failed read is retried by the
    /// ordinary full tick.
    pub(crate) fn take_reread_due(&self) -> bool {
        let mut current = self.current();
        current.waiting.is_none() && std::mem::take(&mut current.reread_due)
    }

    /// Whether the vault's present answers, or their absence, belong to this
    /// trust period.
    pub(crate) fn vault_listed(&self) -> bool {
        self.current().vault_listed
    }

    /// A vault listing requested in `epoch` was applied. One requested before
    /// the copies were dropped says nothing about the present period.
    pub(crate) fn note_vault_listed(&self, epoch: u64) {
        let mut current = self.current();
        current.vault_listed |= current.epoch == epoch;
    }

    pub(crate) fn recheck_due(&self) -> bool {
        self.current().recheck
    }

    /// Whether a check now would read the file rather than repeat its last
    /// answer.
    pub(crate) fn may_check(&self) -> bool {
        self.current()
            .last_checked
            .is_none_or(|at| at.elapsed() >= CHECK_INTERVAL)
    }

    /// For reports: why catalog work waits, and since when if it was withdrawn.
    pub(crate) fn report(&self) -> Option<Value> {
        let current = self.current();
        let waiting = current.waiting?;
        let mut report = json!({"reason": waiting.reason()});
        if let (Waiting::Withdrawn, Some(since)) = (waiting, current.withdrawn_since_ms) {
            report["since_ms"] = since.into();
        }
        Some(report)
    }

    /// Let go of the connection, whose runtime must be dropped on the
    /// refresher's thread. The last answer stays in force.
    pub(crate) fn disconnect(&self) {
        let source = self.current().source.take();
        drop(source);
    }

    fn set_waiting(&self, next: Option<Waiting>, since_ms: Option<i64>) {
        let logged = self.replace_waiting(next, since_ms);
        self.current().logged = next;
        if logged != next {
            match next {
                // Every new installation starts like this.
                Some(Waiting::FirstReleasePending) => tracing::info!(target: "pricing",
                    "Model Catalog is loading its first release; pricing and charge-basis decisions wait"),
                Some(waiting) => tracing::warn!(target: "pricing", reason = waiting.reason(),
                    "Model Catalog data is not used; pricing and charge-basis decisions wait"),
                None => tracing::info!(target: "pricing", "Model Catalog data is usable again"),
            }
        }
    }

    /// Set what catalog work waits for without a log line. Returns what the log
    /// said last.
    fn replace_waiting(&self, next: Option<Waiting>, since_ms: Option<i64>) -> Option<Waiting> {
        let mut current = self.current();
        let previous = std::mem::replace(&mut current.waiting, next);
        current.withdrawn_since_ms = since_ms;
        if next.is_none() && previous.is_some() {
            current.reread_due = true;
        }
        current.logged
    }

    fn note_stored(&self, trust: &HeldTrust) {
        let mut current = self.current();
        current.held.clone_from(trust);
        current.stored.clone_from(trust);
    }

    /// Take in a status reply, whoever asked for it. Startup discovery asks
    /// before the first full check, and its answer settles an older catalog.
    fn note_status(&self, status: &StatusResponse) {
        let mut current = self.current();
        current.older_catalog = status.trust.is_none();
        let settles = current.older_catalog
            && current.file_missing
            && !current.withdrawn()
            && current.waiting.is_some();
        drop(current);
        if settles {
            self.set_waiting(None, None);
        }
    }

    /// Refuse a data call that would not be used, before it reaches the peer.
    fn admit(&self) -> Result<(), CatalogCallError> {
        match self.waiting() {
            None => Ok(()),
            Some(waiting) => Err(CatalogCallError {
                code: waiting.reason().into(),
                message: "Model Catalog data may not be used now".into(),
            }),
        }
    }

    /// Whether a reply read under `id` belongs to the trust period this store
    /// holds. If not, catalog data waits until the file is read again.
    fn holds(&self, id: &str) -> bool {
        let mut current = self.current();
        if current.source.is_none() || current.held.id.as_deref() == Some(id) {
            return true;
        }
        current.older_catalog = false;
        current.recheck = true;
        drop(current);
        self.set_waiting(Some(Waiting::Unreadable), None);
        false
    }

    /// Look at the trust file, and at `catalog.status` only when it is missing.
    fn look(&self, source: &Source, ask_status: bool) -> Finding {
        let found = read_catalog_trust(&source.path);
        let missing = matches!(&found, Err(error) if error.kind() == std::io::ErrorKind::NotFound);
        let older = {
            let mut current = self.current();
            current.file_missing = missing;
            current.older_catalog &= missing;
            current.older_catalog && !current.withdrawn()
        };
        match found {
            Ok(trust) => Finding::Trust(trust),
            Err(error) if !missing => Finding::Unreadable(error.to_string()),
            Err(_) if older => Finding::OlderCatalog,
            Err(_) if !ask_status => Finding::NotAsked,
            Err(_) => match source
                .status
                .catalog_status_with_timeout(StatusRequest::default(), STATUS_TIMEOUT)
            {
                Ok(status) => {
                    self.current().older_catalog = status.trust.is_none();
                    status
                        .trust
                        .map_or(Finding::OlderCatalog, |status| Finding::Trust(status.trust))
                }
                Err(error) => Finding::Unreadable(format!("{}: {}", error.code, error.message)),
            },
        }
    }
}

impl SharedState {
    /// Start judging the catalog by the trust file under `data_dir`, the
    /// CortexKit data folder. Reads the file but makes no peer call: a module
    /// may not open a route before the daemon has accepted it.
    pub(crate) fn configure_catalog_trust(
        &self,
        data_dir: &std::path::Path,
        status: Arc<dyn CatalogConnection>,
    ) -> Result<(), String> {
        let held =
            self.with_conn(|conn| catalog_trust::load(conn).map_err(|error| error.to_string()))?;
        let source = Arc::new(Source {
            path: catalog_trust_path(data_dir),
            status,
        });
        {
            let mut current = self.catalog_trust().current();
            *current = Current {
                source: Some(Arc::clone(&source)),
                stored: held.clone(),
                held,
                epoch: current.epoch,
                ..Current::default()
            };
        }
        let _checking = self
            .catalog_trust()
            .checking
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let finding = self.catalog_trust().look(&source, false);
        self.apply_catalog_trust(finding);
        Ok(())
    }

    /// Why a charge-basis decision that would need the catalog must be
    /// postponed, or `None` to decide now.
    pub(crate) fn charge_basis_deferral(&self) -> Option<DeferralCause> {
        let (waiting, withdrawn) = {
            let current = self.catalog_trust().current();
            (current.waiting, current.withdrawn())
        };
        if withdrawn {
            return Some(DeferralCause::Withdrawn);
        }
        match waiting {
            Some(Waiting::Unreadable) => Some(DeferralCause::Unreadable),
            // On a new computer nothing can say yet how a sign-in is paid. CortexKit's
            // own modules leave that open, so without a later decision the first calls
            // would have no price for good.
            Some(Waiting::FirstReleasePending) => Some(DeferralCause::TrustChanged),
            _ => self
                .charge_basis_facts_owed()
                .then_some(DeferralCause::TrustChanged),
        }
    }

    /// Whether the charge-basis facts were dropped and have not been read back.
    ///
    /// An empty cache normally lets the producer's basis stand, for good,
    /// because nothing says that a catalog will ever answer. A held id under a
    /// verified state does say so: it is stored only after a catalog vouched for
    /// its data, and taking up a new id is what empties the cache. So the
    /// facts are on their way, and a call recorded before they arrive waits for
    /// them. Both values are durable, so this holds across a restart. A store
    /// that never held an id is an ordinary cold start. While the first release is
    /// pending, [`Self::charge_basis_deferral`] waits without asking this.
    pub(crate) fn charge_basis_facts_owed(&self) -> bool {
        let held = self.catalog_trust().current().held.clone();
        held.id.is_some()
            && held.last_state == Some(CatalogTrustState::Verified)
            && self.charge_basis_cache().snapshot().is_none()
    }

    /// Whether catalog data may be used, read again if the last answer is over
    /// a second old. Dropping copies from an earlier trust period happens here.
    pub(crate) fn check_catalog_trust(&self) -> Option<Waiting> {
        let gate = Arc::clone(self.catalog_trust());
        let Some(source) = gate.current().source.clone() else {
            return gate.waiting();
        };
        let _checking = gate.checking.lock().unwrap_or_else(PoisonError::into_inner);
        if gate.may_check() {
            gate.current().recheck = false;
            let finding = gate.look(&source, true);
            self.apply_catalog_trust(finding);
            // Counted from the end, so a status call that times out is not
            // repeated by every stage of the same tick.
            gate.current().last_checked = Some(Instant::now());
        }
        gate.waiting()
    }

    fn apply_catalog_trust(&self, finding: Finding) {
        let gate = self.catalog_trust();
        let (held, withdrawn, since_ms, waiting) = {
            let current = gate.current();
            (
                current.held.clone(),
                current.withdrawn(),
                current.withdrawn_since_ms,
                current.waiting,
            )
        };
        let trust = match finding {
            Finding::Trust(trust) => trust,
            // A missing file and an older catalog's reply don't end a
            // withdrawal. Only a verified state does.
            Finding::OlderCatalog | Finding::Unreadable(_) | Finding::NotAsked if withdrawn => {
                return self.hold_withdrawal(held, since_ms);
            }
            Finding::OlderCatalog => return gate.set_waiting(None, None),
            // A Model Catalog that writes no trust file is ordinary, and the
            // first full check asks it a moment later. Until then nothing may
            // use its data, but nothing is wrong either, so say nothing.
            Finding::NotAsked => {
                gate.replace_waiting(Some(Waiting::Unreadable), None);
                return;
            }
            Finding::Unreadable(error) => {
                if gate.current().logged != Some(Waiting::Unreadable) {
                    tracing::warn!(target: "pricing", %error, "Model Catalog trust could not be checked");
                }
                return gate.set_waiting(Some(Waiting::Unreadable), None);
            }
        };
        let pending = trust.state == CatalogTrustState::FirstReleasePending;
        let next = HeldTrust {
            id: Some(trust.id.clone()),
            last_state: Some(if pending && withdrawn {
                CatalogTrustState::Withdrawn
            } else {
                trust.state
            }),
        };
        let stored = match trust.permits(held.id.as_deref()) {
            CatalogUse::Withdrawn => return self.hold_withdrawal(held, Some(trust.since_ms)),
            // Every check says so while the first release is pending, but the
            // copies are dropped once: no data is accepted until it ends.
            CatalogUse::Refresh
                if waiting == Some(Waiting::FirstReleasePending) && held.id == next.id =>
            {
                Ok(())
            }
            CatalogUse::Refresh => self.drop_catalog_copies(&next),
            // Copies without an id that are still current belong to this
            // period. Naming it now lets replies be compared with it.
            CatalogUse::Current => self.save_held_trust(&next),
        };
        if let Err(error) = stored {
            tracing::error!(target: "pricing", %error, "could not record the Model Catalog trust period");
            return gate.set_waiting(Some(Waiting::Unreadable), None);
        }
        gate.set_waiting(pending.then_some(Waiting::FirstReleasePending), None);
    }

    /// Act on a withdrawal seen in a refusal or a status reply. The refresher's
    /// next check may be a while away, and a restart before it would forget.
    fn note_catalog_withdrawn(&self, since_ms: Option<i64>) {
        let gate = self.catalog_trust();
        let _checking = gate.checking.lock().unwrap_or_else(PoisonError::into_inner);
        let (held, known_since_ms) = {
            let mut current = gate.current();
            current.older_catalog = false;
            (current.held.clone(), current.withdrawn_since_ms)
        };
        self.hold_withdrawal(held, since_ms.or(known_since_ms));
    }

    /// Stay stopped, and first make sure that a restart does too. The held id
    /// is kept: the copies are dropped when a new period of trust begins.
    fn hold_withdrawal(&self, held: HeldTrust, since_ms: Option<i64>) {
        let withdrawn = HeldTrust {
            last_state: Some(CatalogTrustState::Withdrawn),
            ..held
        };
        if let Err(error) = self.save_held_trust(&withdrawn) {
            tracing::error!(target: "pricing", %error, "could not record the Model Catalog withdrawal");
            self.catalog_trust().current().held = withdrawn;
        }
        self.catalog_trust()
            .set_waiting(Some(Waiting::Withdrawn), since_ms);
    }

    /// Writes only when something changed, so repeated checks cost no commit.
    fn save_held_trust(&self, trust: &HeldTrust) -> Result<(), String> {
        let gate = self.catalog_trust();
        let changed = gate.current().stored != *trust;
        if changed {
            self.ordered_write(|tx| {
                catalog_trust::save_in_tx(tx, trust).map_err(|error| error.to_string())?;
                Ok(((), false))
            })?;
        }
        gate.note_stored(trust);
        Ok(())
    }

    fn drop_catalog_copies(&self, trust: &HeldTrust) -> Result<(), String> {
        self.ordered_write(|tx| {
            catalog_trust::refresh_in_tx(tx, trust).map_err(|error| error.to_string())?;
            // Intake decides inside a write transaction, so clearing the facts
            // here means that no later call is decided from the dropped ones.
            self.charge_basis_cache().clear();
            self.retire_vault_answers();
            Ok(((), true))
        })?;
        self.reread_allowance_catalog();
        let gate = self.catalog_trust();
        gate.note_stored(trust);
        let mut current = gate.current();
        current.epoch += 1;
        current.reread_due = true;
        current.vault_listed = false;
        drop(current);
        tracing::info!(target: "pricing", "Model Catalog trust period changed; cached catalog data dropped");
        Ok(())
    }
}

/// A fusiform client whose data replies are used only while the catalog is
/// trusted. Status is always answered, since it reports the trust itself.
pub(crate) struct TrustedCatalog {
    gate: Arc<Gate>,
    /// Not owning, because the state holds the catalog client that holds this.
    state: WeakState,
    catalog: Arc<dyn CatalogConnection>,
    plan_prices: Arc<dyn PlanPriceSource>,
}

impl TrustedCatalog {
    pub(crate) fn new<T>(state: &SharedState, client: Arc<T>) -> Self
    where
        T: CatalogConnection + PlanPriceSource + 'static,
    {
        Self {
            gate: Arc::clone(state.catalog_trust()),
            state: state.downgrade(),
            catalog: client.clone(),
            plan_prices: client,
        }
    }

    /// Record a withdrawal before the answer that revealed it is used.
    fn withdrawn(&self, since_ms: Option<i64>) {
        if let Some(state) = self.state.upgrade() {
            state.note_catalog_withdrawn(since_ms);
        }
    }

    fn status(
        &self,
        reply: Result<StatusResponse, CatalogCallError>,
    ) -> Result<StatusResponse, CatalogCallError> {
        let status = reply?;
        match &status.trust {
            Some(status) if status.trust.state == CatalogTrustState::Withdrawn => {
                self.withdrawn(Some(status.trust.since_ms));
            }
            _ => self.gate.note_status(&status),
        }
        Ok(status)
    }

    /// Make a data call only while its reply could be used, and accept the
    /// reply only if it belongs to the trust period this store holds. Several
    /// replies are often combined into one result, so a mixture of periods must
    /// never be returned.
    fn data<T>(
        &self,
        call: impl FnOnce() -> Result<T, CatalogCallError>,
        trust_id: impl FnOnce(&T) -> Option<&str>,
    ) -> Result<T, CatalogCallError> {
        self.gate.admit()?;
        let reply = call().inspect_err(|error| {
            if error.code == CODE_CATALOG_WITHDRAWN {
                self.withdrawn(None);
            }
        })?;
        // Only a catalog that predates trust ids sends none.
        if trust_id(&reply).is_none_or(|id| self.gate.holds(id)) {
            return Ok(reply);
        }
        Err(CatalogCallError {
            code: CODE_TRUST_UNREADABLE.into(),
            message: "the Model Catalog's trust changed; its data must be read again".into(),
        })
    }
}

impl CatalogConnection for TrustedCatalog {
    fn catalog_status(&self, request: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
        self.status(self.catalog.catalog_status(request))
    }

    fn catalog_status_with_timeout(
        &self,
        request: StatusRequest,
        timeout: Duration,
    ) -> Result<StatusResponse, CatalogCallError> {
        self.status(self.catalog.catalog_status_with_timeout(request, timeout))
    }

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        self.data(
            || self.catalog.catalog_get(request),
            |reply| reply.trust_id.as_deref(),
        )
    }

    fn catalog_get_with_timeout(
        &self,
        request: CatalogGetRequest,
        timeout: Duration,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        self.data(
            || self.catalog.catalog_get_with_timeout(request, timeout),
            |reply| reply.trust_id.as_deref(),
        )
    }

    fn catalog_history(
        &self,
        request: HistoryRequest,
        timeout: Duration,
    ) -> Result<HistoryResponse, CatalogCallError> {
        self.data(
            || self.catalog.catalog_history(request, timeout),
            |reply| reply.trust_id.as_deref(),
        )
    }
}

impl PlanPriceSource for TrustedCatalog {
    fn plan_prices(
        &self,
        request: PlanPricesRequest,
    ) -> Result<PlanPricesResponse, CatalogCallError> {
        self.data(
            || self.plan_prices.plan_prices(request),
            |reply| reply.trust_id.as_deref(),
        )
    }
}

#[cfg(test)]
impl Gate {
    /// Let the next check read the file without waiting out the interval.
    pub(crate) fn expire_check_for_test(&self) {
        self.current().last_checked = None;
    }
}
