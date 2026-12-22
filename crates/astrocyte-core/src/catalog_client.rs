//! Typed fusiform catalog boundary for pricing.
//!
//! `fusiform-protocol` owns the request and response envelopes and money types.
//! Its served rate facts remain raw JSON, so this boundary validates them before
//! pricing sees them.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use fusiform_protocol::{
    CatalogGetRequest, CatalogGetResponse, HistoryRequest, HistoryResponse, RateValue, RefusalKind,
    StatusRequest, StatusResponse, TimeWindowWire,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const RATE_FACT_PREFIX: &str = "rate.";
/// Trust changes are rare, so a page set that keeps restarting means the peer is
/// inconsistent, and the caller should try again later.
const MAX_PAGE_SET_RESTARTS: u32 = 3;
const HISTORY_START_MARKER: &str = "fusiform's history begins at ";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogCallError {
    pub code: String,
    pub message: String,
}

/// The transport supplied by the serving slice. Calls are synchronous because
/// pricing performs them only after its read transaction has committed.
pub trait CatalogConnection: Send + Sync {
    fn catalog_status(&self, request: StatusRequest) -> Result<StatusResponse, CatalogCallError>;

    fn catalog_get(
        &self,
        request: CatalogGetRequest,
    ) -> Result<CatalogGetResponse, CatalogCallError>;

    fn catalog_history(
        &self,
        _request: HistoryRequest,
        _timeout: Duration,
    ) -> Result<HistoryResponse, CatalogCallError> {
        Err(CatalogCallError {
            code: "unsupported".into(),
            message: "catalog.history is unavailable".into(),
        })
    }

    fn catalog_get_with_timeout(
        &self,
        request: CatalogGetRequest,
        _timeout: Duration,
    ) -> Result<CatalogGetResponse, CatalogCallError> {
        self.catalog_get(request)
    }

    fn catalog_status_with_timeout(
        &self,
        request: StatusRequest,
        _timeout: Duration,
    ) -> Result<StatusResponse, CatalogCallError> {
        self.catalog_status(request)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogClientError {
    Call(CatalogCallError),
    BoundaryDiscovery(String),
    /// A new computer's catalog serves current data and is still loading its
    /// history, so nothing dated can be asked yet. This takes about a minute.
    HistoryLoading,
    BoundaryRefusal {
        kind: RefusalKind,
        error: CatalogCallError,
    },
    InvalidRate {
        reason: String,
        entry: Value,
    },
    UnrecognizedRateFact {
        fact_key: String,
        entry: Value,
    },
    ProtocolEncoding(String),
    /// A pricing pass reread the catalog status for an event before the
    /// catalog's history start and stopped before the dated lookup. The
    /// reread's result is kept for the rest of the pass, so the caller can
    /// check its own time budget and then resolve the same event again.
    PricingHistoryRechecked,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogSnapshot {
    pub source: String,
    pub resolved_at_ms: i64,
    pub model_key: String,
    pub facts: BTreeMap<String, Value>,
    pub withheld_facts: BTreeMap<String, Value>,
    pub uncertain_facts: BTreeMap<String, Value>,
    pub fact_overrides: BTreeMap<String, Value>,
    pub alias_target: Option<CatalogModel>,
}

impl CatalogSnapshot {
    pub(crate) fn has_base_billing_rule(&self, role: &str) -> bool {
        let fact_key = match role {
            "reasoning" => "rate.reasoning",
            "cache_write" => "rate.cache_write",
            _ => return false,
        };
        !self.withheld_facts.contains_key(fact_key)
            && !self.uncertain_facts.contains_key(fact_key)
            && self.facts.get(fact_key).is_some_and(|entry| {
                matches!(serde_json::from_value::<RateValue>(entry.clone()),
                    Ok(RateValue::BilledAs { key }) if billed_as_target(fact_key, &key).is_some())
            })
    }
}

const INPUT_TIER_PREFIX: &str = "rate.input.above_context.";

/// Known billing targets, serialized as the catalog's rate keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum BillingRateKey {
    Output,
    Input,
    InputAboveContext(u64),
}

impl BillingRateKey {
    fn parse(key: &str) -> Option<Self> {
        match key {
            "rate.output" => Some(Self::Output),
            "rate.input" => Some(Self::Input),
            _ => {
                let suffix = key.strip_prefix(INPUT_TIER_PREFIX)?;
                let threshold = suffix.parse::<u64>().ok()?;
                // Accept the spelling Fusiform serves so the stored key is identical.
                (threshold.to_string() == suffix).then_some(Self::InputAboveContext(threshold))
            }
        }
    }
}

impl TryFrom<String> for BillingRateKey {
    type Error = String;

    fn try_from(key: String) -> Result<Self, Self::Error> {
        Self::parse(&key).ok_or_else(|| format!("unsupported billing target {key:?}"))
    }
}

impl From<BillingRateKey> for String {
    fn from(key: BillingRateKey) -> Self {
        match key {
            BillingRateKey::Output => "rate.output".into(),
            BillingRateKey::Input => "rate.input".into(),
            BillingRateKey::InputAboveContext(threshold) => {
                format!("{INPUT_TIER_PREFIX}{threshold}")
            }
        }
    }
}

pub(crate) fn billed_as_target(fact_key: &str, target_key: &str) -> Option<BillingRateKey> {
    match (fact_key, BillingRateKey::parse(target_key)?) {
        ("rate.reasoning", BillingRateKey::Output) => Some(BillingRateKey::Output),
        ("rate.cache_write", BillingRateKey::Input) => Some(BillingRateKey::Input),
        (fact, target @ BillingRateKey::InputAboveContext(_))
            if fact.strip_prefix("rate.cache_write.above_context.")
                == target_key.strip_prefix(INPUT_TIER_PREFIX) =>
        {
            Some(target)
        }
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogModel {
    pub provider_id: String,
    pub model_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogLookup {
    PreHistory {
        history_start_ms: i64,
    },
    Resolved(CatalogSnapshot),
    /// A historical read the catalog refused as outside its coverage. The
    /// request was fine and the catalog has no row for the model, so there
    /// is nothing to retry: ledger pricing records the event unpriced with
    /// `no_catalog_coverage` and the multiplier treats it as a miss that may
    /// still resolve through a current-read alias.
    NoCoverage,
}

impl CatalogLookup {
    /// Whether the catalog answered that it has nothing for this name.
    pub(crate) fn has_no_row(&self) -> bool {
        match self {
            Self::Resolved(snapshot) => {
                snapshot.facts.is_empty()
                    && snapshot.withheld_facts.is_empty()
                    && snapshot.uncertain_facts.is_empty()
            }
            Self::NoCoverage => true,
            Self::PreHistory { .. } => false,
        }
    }
}

/// Splits `<base>-<mode>`, the name a harness gives to one mode of a model.
/// Use it only for a name without a catalog row, and only if
/// [`serves_mode`] is true for the base's own facts. The base's aliases and
/// quota proxies do not count. `-low` and `-high` are reasoning levels.
pub(crate) fn split_mode_name(model: &str) -> Option<(&str, &str)> {
    let (base, mode) = model.rsplit_once('-')?;
    (!base.is_empty()
        && !matches!(mode, "" | "low" | "high")
        && stated_mode_condition(Some(mode)).is_some())
    .then_some((base, mode))
}

pub(crate) fn serves_mode<'a>(keys: impl IntoIterator<Item = &'a String>, mode: &str) -> bool {
    keys.into_iter().any(|key| {
        parse_rate_key(key).is_ok_and(|key| key.selectors.get("mode").is_some_and(|m| m == mode))
    })
}

/// The mode that prices a call which only requested `mode`. A discount that
/// the provider did not confirm cannot be counted on.
pub(crate) fn requested_rate_mode(mode: &str) -> &str {
    match mode {
        "flex" | "spot" => "standard",
        mode => mode,
    }
}

/// A dated pricing read: the model's lookup and the price window definitions
/// the reply served beside it (`time_windows`, empty when it served no window
/// rate or when no reply was decoded).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PricingRead {
    pub(crate) lookup: CatalogLookup,
    pub(crate) time_windows: Vec<TimeWindowWire>,
}

#[derive(Clone)]
pub struct CatalogClient {
    connection: Arc<dyn CatalogConnection>,
    history_status: Arc<Mutex<HistoryStatus>>,
    deadline: Option<Instant>,
    pricing_history_check: Option<Arc<OnceLock<PricingHistoryCheck>>>,
}

type PricingHistoryCheck = Result<Option<i64>, CatalogClientError>;

struct HistoryStatus {
    start_ms: i64,
    rates_version: Option<i64>,
    pricing_checked: bool,
}

impl CatalogClientError {
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::HistoryLoading => true,
            Self::BoundaryRefusal { kind, .. } => kind.is_retryable(),
            _ => false,
        }
    }
}

impl CatalogClient {
    /// Creates a client after discovering the earliest instant fusiform can
    /// resolve on this connection, using status or a refused read at time zero.
    pub fn connect(connection: Arc<dyn CatalogConnection>) -> Result<Self, CatalogClientError> {
        let history_start_ms = Self::discover_history_start_ms(connection.as_ref())?;
        Ok(Self::new(connection, history_start_ms))
    }

    /// Like [`Self::connect`], but returns `None` without a client when the
    /// stop flag is set before or after either discovery call, so the caller
    /// stays without a catalog and a later run retries. Each call keeps its
    /// normal deadline; a stop prevents the next call, not the in-flight one.
    pub fn connect_until_stopped(
        connection: Arc<dyn CatalogConnection>,
        stop: &AtomicBool,
    ) -> Result<Option<Self>, CatalogClientError> {
        let boundary =
            Self::discover_history_start_ms_until_stopped(connection.as_ref(), Some(stop))?;
        Ok(boundary.map(|history_start_ms| Self::new(connection, history_start_ms)))
    }

    pub(crate) fn new(connection: Arc<dyn CatalogConnection>, history_start_ms: i64) -> Self {
        Self {
            connection,
            history_status: Arc::new(Mutex::new(HistoryStatus {
                start_ms: history_start_ms,
                rates_version: None,
                pricing_checked: false,
            })),
            deadline: None,
            pricing_history_check: None,
        }
    }

    pub fn history_start_ms(&self) -> i64 {
        self.history_status().start_ms
    }

    fn history_status(&self) -> MutexGuard<'_, HistoryStatus> {
        self.history_status
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// Share one on-demand history check across a ledger pricing pass. A failed
    /// check is also shared so the pass cannot record charges from a stale cutoff.
    /// Later passes skip the reread until a status poll finds a different
    /// history start or rates version, but use a dated read to confirm coverage.
    /// The lookup that runs the check returns
    /// [`CatalogClientError::PricingHistoryRechecked`] instead of continuing;
    /// the pass resolves that event again once its budget allows another call.
    pub fn for_pricing_pass(&self) -> Self {
        Self {
            pricing_history_check: Some(Arc::new(OnceLock::new())),
            ..self.clone()
        }
    }

    pub(crate) fn get_for_pricing(
        &self,
        provider_id: &str,
        model_id: &str,
        at_ms: i64,
    ) -> Result<PricingRead, CatalogClientError> {
        if at_ms < self.history_start_ms() {
            let checked_boundary = match &self.pricing_history_check {
                Some(check) => {
                    let mut reread = false;
                    let boundary = check
                        .get_or_init(|| {
                            if self.history_status().pricing_checked {
                                return Ok(None);
                            }
                            reread = true;
                            self.read_status(true).map(|(_, boundary)| boundary)
                        })
                        .clone()?;
                    // The status call can use up the pass's time budget, which
                    // only the caller can check; it must do so before another
                    // catalog call starts.
                    if reread {
                        return Err(CatalogClientError::PricingHistoryRechecked);
                    }
                    boundary
                }
                None => self.read_status(false)?.1,
            };
            if let Some(history_start_ms) = checked_boundary.filter(|&start| at_ms < start) {
                return Ok(PricingRead {
                    lookup: CatalogLookup::PreHistory { history_start_ms },
                    time_windows: Vec::new(),
                });
            }
        }
        self.read_at(provider_id, model_id, Some(at_ms), None, true)
    }

    /// The dated read of the base of a `<base>-<mode>` name, with the base and
    /// the mode. Call it only for a name without a row: it makes one request.
    pub(crate) fn mode_base_at<'a>(
        &self,
        provider_id: &str,
        model_id: &'a str,
        at_ms: i64,
    ) -> Result<Option<(PricingRead, &'a str, &'a str)>, CatalogClientError> {
        let Some((base, mode)) = split_mode_name(model_id) else {
            return Ok(None);
        };
        let read = self.read_at(provider_id, base, Some(at_ms), None, false)?;
        let served = matches!(&read.lookup, CatalogLookup::Resolved(snapshot)
            if serves_mode(snapshot.facts.keys(), mode));
        Ok(served.then_some((read, base, mode)))
    }

    /// All calls through this clone share one deadline, including retries.
    pub fn with_budget(&self, budget: Duration) -> Self {
        Self {
            deadline: Some(Instant::now() + budget),
            ..self.clone()
        }
    }

    fn remaining(&self) -> Result<Duration, CatalogClientError> {
        match self.deadline {
            Some(deadline) => deadline
                .checked_duration_since(Instant::now())
                .ok_or_else(|| {
                    CatalogClientError::Call(CatalogCallError {
                        code: "timeout".into(),
                        message: "rate-cache tick budget exhausted".into(),
                    })
                }),
            None => Ok(Duration::from_secs(10)),
        }
    }

    /// The version that cached rate timelines are keyed on. Fusiform's
    /// `rates_version` moves only when a served price, or a fact prices
    /// inherit through, can have changed. `catalog_version` also moves on every
    /// grade, effort and workload write, and keying on it would re-read every
    /// timeline after each one. A fusiform too old to serve `rates_version`
    /// reports 0, so then this falls back to `catalog_version`.
    pub fn rates_version(&self) -> Result<i64, CatalogClientError> {
        self.read_status(false).map(|(version, _)| version)
    }

    /// Units priced by any current model from this provider. A failed page is
    /// not evidence that the units absent from the preceding pages are unbilled.
    /// All pages must come from one trust period: if `trust_id` changes partway,
    /// the pages read so far are discarded and the read starts again.
    pub fn provider_priced_units(
        &self,
        provider: &str,
    ) -> Result<std::collections::BTreeSet<String>, CatalogClientError> {
        let mut units = std::collections::BTreeSet::new();
        let mut page_token = None;
        let mut trust_id = None;
        let mut restarts = 0;
        loop {
            let response = self
                .connection
                .catalog_get_with_timeout(
                    CatalogGetRequest {
                        paged: true,
                        page_token: page_token.clone(),
                        source: None,
                        at_ms: None,
                        fact_prefixes: Some(vec![RATE_FACT_PREFIX.into()]),
                        include_retired: false,
                        model_id: None,
                        provider_id: Some(provider.to_owned()),
                        auth_method: None,
                    },
                    self.remaining()?,
                )
                .map_err(CatalogClientError::Call)?;
            if page_token.is_some() && response.trust_id != trust_id {
                if restarts == MAX_PAGE_SET_RESTARTS {
                    return Err(CatalogClientError::Call(CatalogCallError {
                        code: fusiform_protocol::CODE_CATALOG_CHANGED.into(),
                        message: "catalog trust kept changing during a paged read".into(),
                    }));
                }
                restarts += 1;
                units.clear();
                page_token = None;
                continue;
            }
            trust_id = response.trust_id;
            for (key, value) in response.models.into_values().flatten() {
                let rate = serde_json::from_value::<RateValue>(value)
                    .map_err(|error| CatalogClientError::ProtocolEncoding(error.to_string()))?;
                if matches!(rate, RateValue::Priced { .. }) {
                    let parsed =
                        parse_rate_key(&key).map_err(CatalogClientError::ProtocolEncoding)?;
                    units.insert(parsed.unit.unwrap_or("token").to_owned());
                }
            }
            page_token = response.next_page_token;
            if page_token.is_none() {
                return Ok(units);
            }
        }
    }

    fn read_status(
        &self,
        remember_pricing_check: bool,
    ) -> Result<(i64, Option<i64>), CatalogClientError> {
        let status = self
            .connection
            .catalog_status_with_timeout(StatusRequest::default(), self.remaining()?)
            .map_err(CatalogClientError::Call)?;
        let rates_version = i64::try_from(status.rates_version)
            .ok()
            .filter(|version| *version > 0)
            .unwrap_or(status.catalog_version);
        let mut history = self.history_status();
        // Keep the discovered cutoff when the status omits its boundary.
        let start_ms = status.history_begins_at_ms.unwrap_or(history.start_ms);
        if start_ms != history.start_ms || history.rates_version != Some(rates_version) {
            history.start_ms = start_ms;
            history.rates_version = Some(rates_version);
            history.pricing_checked = false;
        }
        history.pricing_checked |= remember_pricing_check;
        Ok((rates_version, status.history_begins_at_ms))
    }

    pub fn history(
        &self,
        provider: &str,
        model: &str,
    ) -> Result<HistoryResponse, CatalogClientError> {
        self.connection
            .catalog_history(
                HistoryRequest {
                    source: None,
                    provider_id: provider.into(),
                    model_id: model.into(),
                    fact_key: None,
                    fact_prefix: Some(RATE_FACT_PREFIX.into()),
                    served: Some(true),
                },
                self.remaining()?,
            )
            .map_err(CatalogClientError::Call)
    }

    /// Uses the typed status boundary when available. Older producers omit it,
    /// so request time zero and parse the earliest covered instant from the
    /// refusal's text. Status errors return without probing; the serving loop
    /// leaves pricing pending and retries discovery each tick.
    /// [`CatalogClient::connect`] calls this before constructing the client;
    /// no boundary constant is embedded here.
    fn discover_history_start_ms(
        connection: &dyn CatalogConnection,
    ) -> Result<i64, CatalogClientError> {
        Ok(
            Self::discover_history_start_ms_until_stopped(connection, None)?
                .expect("discovery without a stop flag cannot stop"),
        )
    }

    fn discover_history_start_ms_until_stopped(
        connection: &dyn CatalogConnection,
        stop: Option<&AtomicBool>,
    ) -> Result<Option<i64>, CatalogClientError> {
        let stopped = || stop.is_some_and(|stop| stop.load(Ordering::Relaxed));
        if stopped() {
            return Ok(None);
        }
        let status = connection.catalog_status(StatusRequest::default());
        if stopped() {
            return Ok(None);
        }
        match status {
            Ok(status) => {
                if let Some(boundary) = status.history_begins_at_ms {
                    tracing::info!(
                        history_start_ms = boundary,
                        path = "typed_status",
                        "discovered fusiform history boundary"
                    );
                    return Ok(Some(boundary));
                }
                if status.history_loading {
                    return Err(CatalogClientError::HistoryLoading);
                }
            }
            Err(error) => {
                return Err(CatalogClientError::BoundaryRefusal {
                    kind: RefusalKind::of(&error.code),
                    error,
                });
            }
        }
        let request = CatalogGetRequest {
            paged: false,
            page_token: None,
            source: None,
            at_ms: Some(0),
            fact_prefixes: Some(vec![RATE_FACT_PREFIX.to_string()]),
            include_retired: true,
            model_id: None,
            provider_id: None,
            auth_method: None,
        };
        let response = connection.catalog_get(request);
        if stopped() {
            return Ok(None);
        }
        let boundary = match response {
            Err(error) => match RefusalKind::of(&error.code) {
                RefusalKind::OutsideCoverage => {
                    parse_history_start_ms(&error.message).ok_or_else(|| {
                        CatalogClientError::BoundaryDiscovery(format!(
                            "outside-coverage refusal omitted a parseable history boundary: {}",
                            error.message
                        ))
                    })
                }
                // A producer older than fusiform-protocol 0.14 refuses the
                // pre-history probe as `bad_request`; 0.14 moved it to
                // `no_coverage`. The deployed producer's contract is whatever it
                // serves, so a bad_request carrying a parseable boundary IS the
                // boundary refusal from that older producer -- not our defect.
                // Only a bad_request with no boundary in it is malformed on our
                // side. Remove this arm once every fleet producer is >= 0.14.
                RefusalKind::Malformed => match parse_history_start_ms(&error.message) {
                    Some(boundary) => Ok(boundary),
                    None => Err(CatalogClientError::BoundaryRefusal {
                        kind: RefusalKind::Malformed,
                        error,
                    }),
                },
                kind => Err(CatalogClientError::BoundaryRefusal { kind, error }),
            },
            Ok(_) => Err(CatalogClientError::BoundaryDiscovery(
                "pre-history probe unexpectedly succeeded".into(),
            )),
        }?;
        tracing::info!(
            history_start_ms = boundary,
            path = "text_fallback",
            "discovered fusiform history boundary"
        );
        Ok(Some(boundary))
    }

    pub fn get(
        &self,
        provider_id: &str,
        model_id: &str,
        at_ms: i64,
    ) -> Result<CatalogLookup, CatalogClientError> {
        let history_start_ms = self.history_start_ms();
        if at_ms < history_start_ms {
            return Ok(CatalogLookup::PreHistory { history_start_ms });
        }
        self.get_at(provider_id, model_id, Some(at_ms), None, false)
    }

    /// Current reads expose curated aliases that have no historical identity.
    pub(crate) fn get_current(
        &self,
        provider_id: &str,
        model_id: &str,
    ) -> Result<CatalogLookup, CatalogClientError> {
        self.get_at(provider_id, model_id, None, None, false)
    }

    /// A current lookup with `auth_method: apikey` can identify the public API
    /// model referenced by a plan.
    pub(crate) fn get_current_apikey(
        &self,
        provider_id: &str,
        model_id: &str,
    ) -> Result<CatalogLookup, CatalogClientError> {
        self.get_at(provider_id, model_id, None, Some("apikey"), false)
    }

    fn get_at(
        &self,
        provider_id: &str,
        model_id: &str,
        at_ms: Option<i64>,
        auth_method: Option<&str>,
        confirm_pre_history: bool,
    ) -> Result<CatalogLookup, CatalogClientError> {
        self.read_at(
            provider_id,
            model_id,
            at_ms,
            auth_method,
            confirm_pre_history,
        )
        .map(|read| read.lookup)
    }

    fn read_at(
        &self,
        provider_id: &str,
        model_id: &str,
        at_ms: Option<i64>,
        auth_method: Option<&str>,
        confirm_pre_history: bool,
    ) -> Result<PricingRead, CatalogClientError> {
        let response = match self.connection.catalog_get_with_timeout(
            CatalogGetRequest {
                paged: false,
                page_token: None,
                source: None,
                at_ms,
                fact_prefixes: Some(vec![RATE_FACT_PREFIX.to_string()]),
                include_retired: true,
                model_id: Some(model_id.to_string()),
                provider_id: Some(provider_id.to_string()),
                auth_method: auth_method.map(str::to_string),
            },
            self.remaining()?,
        ) {
            Ok(response) => response,
            Err(error) => {
                let kind = RefusalKind::of(&error.code);
                // fusiform-protocol carries no structured boundary on a refusal;
                // the typed boundary exists only on `catalog.status`. So a dated
                // refusal finishes an event as pre-history only when it is the
                // history-boundary refusal itself: the `no_coverage` code, with a
                // stated boundary later than the requested instant. A
                // `bad_request`, or any other refusal that merely mentions a
                // history start, says nothing reliable about this request and
                // leaves the event queued.
                let boundary = (confirm_pre_history && kind == RefusalKind::OutsideCoverage)
                    .then(|| parse_history_start_ms(&error.message))
                    .flatten();
                if let Some(history_start_ms) =
                    boundary.filter(|&start| at_ms.is_some_and(|at| at < start))
                {
                    return Ok(PricingRead {
                        lookup: CatalogLookup::PreHistory { history_start_ms },
                        time_windows: Vec::new(),
                    });
                }
                // A generic dated coverage refusal says nothing about the history start.
                if at_ms.is_some() && kind == RefusalKind::OutsideCoverage {
                    return Ok(PricingRead {
                        lookup: CatalogLookup::NoCoverage,
                        time_windows: Vec::new(),
                    });
                }
                return Err(CatalogClientError::Call(error));
            }
        };
        let model_key = format!("{provider_id}/{model_id}");
        // Each fact key appears at most once per model. Fusiform builds `models` as a
        // map keyed by fact key, and aliases, plane views and inherited rates all write
        // into that same map rather than appending, so there is no duplicate key here to
        // refuse or to choose between.
        let facts = response.models.get(&model_key).cloned().unwrap_or_default();
        let alias_target = response
            .aliased
            .iter()
            .find(|alias| alias.model == model_key)
            .map(|alias| CatalogModel {
                provider_id: alias.target_provider_id.clone(),
                model_id: alias.target_model_id.clone(),
            })
            .or_else(|| alias_target_from_rates(&facts));
        // Current reads discover identities, not prices. Only historical facts
        // are decoded for valuation, so unfamiliar current rate keys cannot
        // prevent an otherwise usable alias target from being discovered.
        if at_ms.is_some() {
            validate_rate_fact_keys(&facts)?;
        }
        let withheld_facts = response
            .withheld
            .iter()
            .filter(|fact| fact.model == model_key)
            .map(|fact| {
                serde_json::to_value(fact)
                    .map(|value| (fact.fact_key.clone(), value))
                    .map_err(|error| CatalogClientError::ProtocolEncoding(error.to_string()))
            })
            .collect::<Result<_, _>>()?;
        let uncertain_facts = response
            .uncertain
            .iter()
            .filter(|fact| fact.provider_id == provider_id && fact.model_id == model_id)
            .map(|fact| {
                serde_json::to_value(fact)
                    .map(|value| (fact.fact_key.clone(), value))
                    .map_err(|error| CatalogClientError::ProtocolEncoding(error.to_string()))
            })
            .collect::<Result<_, _>>()?;
        let fact_overrides = response
            .fact_overrides
            .iter()
            .filter(|fact| {
                fact.provider_id == provider_id
                    && fact.model_id == model_id
                    && fact.model == model_key
            })
            .map(|fact| {
                serde_json::to_value(fact)
                    .map(|value| (fact.fact_key.clone(), value))
                    .map_err(|error| CatalogClientError::ProtocolEncoding(error.to_string()))
            })
            .collect::<Result<_, _>>()?;
        Ok(PricingRead {
            lookup: CatalogLookup::Resolved(CatalogSnapshot {
                source: response.source,
                resolved_at_ms: response.resolved_at_ms,
                model_key,
                facts,
                withheld_facts,
                uncertain_facts,
                fact_overrides,
                alias_target,
            }),
            time_windows: response.time_windows,
        })
    }
}

fn alias_target_from_rates(facts: &BTreeMap<String, Value>) -> Option<CatalogModel> {
    facts.iter().find_map(|(key, value)| {
        if !key.starts_with(RATE_FACT_PREFIX) {
            return None;
        }
        let origin = match serde_json::from_value::<RateValue>(value.clone()).ok()? {
            RateValue::Priced { inherited_from, .. }
            | RateValue::StatedZero { inherited_from }
            | RateValue::Unpriced { inherited_from, .. } => inherited_from?,
            // A billing rule relates rate keys, not model identities.
            RateValue::BilledAs { .. } => return None,
        };
        if origin.basis != "alias" {
            return None;
        }
        Some(CatalogModel {
            provider_id: origin.provider_id,
            model_id: origin.model_id?,
        })
    })
}

/// Roles the catalog prices. Token rates are `rate.<role>`; unit rates are
/// `rate.<role>.per_<unit>`. This is not only token roles: `input_audio` and
/// `input_video` are also priced per second, and `standby` is priced only
/// per second.
pub const RATE_ROLES: [&str; 15] = [
    "input",
    "output",
    "cache_read",
    "cache_write",
    "reasoning",
    "input_audio",
    "output_audio",
    "cached_input_audio",
    "input_image",
    "cached_input_image",
    "input_video",
    "cached_input_video",
    "output_image",
    "output_video",
    "standby",
];

/// Non-token units have explicit denominators rather than an implied million.
pub const RATE_UNITS: [&str; 9] = [
    "second",
    "character",
    "utf8_byte",
    "utf16_unit",
    "image",
    "megapixel",
    "video",
    "request",
    "result",
];

/// Mode names a request record uses for ordinary (non-premium) service. A
/// request stated in one of these prices at the unconditional `rate.<role>`.
pub const STANDARD_MODES: [&str; 2] = ["standard", "default"];

/// Cache-write lifetimes are stated by each measurement's unit, not its request.
pub(crate) fn cache_write_ttl(unit: &str) -> Option<&'static str> {
    CACHE_WRITE_TTLS
        .iter()
        .find_map(|(known, ttl)| (*known == unit).then_some(*ttl))
}

pub(crate) const CACHE_WRITE_TTLS: [(&str, &str); 5] = [
    ("token_cache_5m", "5m"),
    ("token_cache_30m", "30m"),
    ("token_cache_1h", "1h"),
    ("token_cache_12h", "12h"),
    ("token_cache_24h", "24h"),
];

/// One decoded `rate.*` fact key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateKey {
    pub role: &'static str,
    /// `None` denotes the existing per-million-token grammar.
    pub unit: Option<&'static str>,
    /// Token and unit selectors are an unordered set; each name appears once.
    pub selectors: BTreeMap<String, String>,
}

impl RateKey {
    /// Unknown conditions cannot activate either a price or its tier/mode.
    pub(crate) fn has_only_known_token_selectors(&self) -> bool {
        self.unit.is_none()
            && self
                .selectors
                .keys()
                .all(|selector| matches!(selector.as_str(), "above_context" | "mode" | "ttl"))
    }
}

/// The one rate-key grammar, shared by ledger pricing and the multiplier:
/// Token keys are `rate.<role>` followed by distinct selector/value pairs.
/// Unit keys put `per_<unit>` immediately after the role and may carry
/// several distinct selector/value pairs. The request role is exclusive to
/// `rate.request.per_request`. Unknown roles and units, empty segments and
/// repeated selectors are errors. Token `above_context` thresholds must
/// be whole numbers so an unreadable threshold cannot silently select a base rate.
pub fn parse_rate_key(key: &str) -> Result<RateKey, String> {
    let rest = key
        .strip_prefix(RATE_FACT_PREFIX)
        .ok_or_else(|| format!("rate key {key:?} does not start with {RATE_FACT_PREFIX:?}"))?;
    let segments: Vec<&str> = rest.split('.').collect();
    let unit = segments
        .get(1)
        .and_then(|segment| segment.strip_prefix("per_"));
    let role = RATE_ROLES
        .into_iter()
        .chain((unit == Some("request")).then_some("request"))
        .find(|role| *role == segments[0])
        .ok_or_else(|| format!("rate key {key:?}: role {:?} is not priced", segments[0]))?;
    let unit = if let Some(unit) = unit {
        let unit = RATE_UNITS
            .into_iter()
            .find(|known| *known == unit)
            .ok_or_else(|| format!("rate key {key:?}: unsupported unit {unit:?}"))?;
        if (role == "request") != (unit == "request") {
            return Err(format!(
                "rate key {key:?}: request billing requires rate.request.per_request"
            ));
        }
        Some(unit)
    } else {
        None
    };
    let (pairs, trailing) = segments[if unit.is_some() { 2 } else { 1 }..].as_chunks::<2>();
    if !trailing.is_empty() || pairs.iter().flatten().any(|segment| segment.is_empty()) {
        return Err(format!(
            "rate key {key:?}: selectors require nonempty name/value pairs"
        ));
    }
    let mut selectors = BTreeMap::new();
    for [selector, value] in pairs {
        let mut value = value.to_string();
        if unit.is_none() {
            if *selector == "above_context" {
                if !value.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(format!(
                        "tier key {key:?}: threshold {value:?} is not a whole number"
                    ));
                }
                value = value
                    .parse::<u64>()
                    .map_err(|error| {
                        format!("tier key {key:?}: threshold {value:?} is not a u64 ({error})")
                    })?
                    .to_string();
            }
            if *selector == "ttl" && !CACHE_WRITE_TTLS.iter().any(|(_, ttl)| *ttl == value) {
                return Err(format!("rate key {key:?}: unsupported ttl {value:?}"));
            }
        }
        if selectors.insert(selector.to_string(), value).is_some() {
            return Err(format!("rate key {key:?}: repeated selector {selector:?}"));
        }
    }
    Ok(RateKey {
        role,
        unit,
        selectors,
    })
}

pub(crate) fn token_rate_key(role: &str, selectors: &BTreeMap<String, String>) -> String {
    let mut key = format!("rate.{role}");
    for (selector, value) in selectors {
        key.push_str(&format!(".{selector}.{value}"));
    }
    key
}

/// The mode-conditional rate a request prices at, from the mode its own
/// record states. `None` means the unconditional `rate.<role>` prices it: the
/// record states a standard mode, or states no mode at all. Callers that
/// report how many tokens priced without a recorded mode check for `None`
/// input themselves.
pub fn stated_mode_condition(recorded_mode: Option<&str>) -> Option<&str> {
    recorded_mode.filter(|mode| !STANDARD_MODES.contains(mode))
}

/// `rate.<role>.mode.<mode>`.
pub fn mode_rate_key(role: &str, mode: &str) -> String {
    format!("{RATE_FACT_PREFIX}{role}.mode.{mode}")
}

/// Every `.above_context.<threshold>` key the catalog served for this model.
///
/// An unparseable threshold is an ERROR, never dropped: the producer declared
/// a tier, and a request that crosses it must go unpriced rather than price
/// at the base rate. Dropping the key made the set smaller -- possibly empty --
/// and silently bypassed the threshold-crossing refusal for exactly the
/// models whose tier spelling we did not understand.
pub fn tier_thresholds<'a>(
    keys: impl IntoIterator<Item = &'a String>,
) -> Result<BTreeSet<u64>, String> {
    let mut thresholds = BTreeSet::new();
    for key in keys {
        match parse_rate_key(key) {
            Ok(parsed) if parsed.has_only_known_token_selectors() => {
                if let Some(threshold) = parsed.selectors.get("above_context") {
                    thresholds.insert(
                        threshold
                            .parse::<u64>()
                            .map_err(|error| error.to_string())?,
                    );
                }
            }
            Err(error) if key.contains(".above_context.") => return Err(error),
            _ => {}
        }
    }
    Ok(thresholds)
}

fn validate_rate_fact_keys(facts: &BTreeMap<String, Value>) -> Result<(), CatalogClientError> {
    for (key, entry) in facts {
        if !key.starts_with(RATE_FACT_PREFIX) {
            continue;
        }
        if parse_rate_key(key).is_err() {
            return Err(CatalogClientError::UnrecognizedRateFact {
                fact_key: key.clone(),
                entry: entry.clone(),
            });
        }
    }
    Ok(())
}

fn parse_history_start_ms(message: &str) -> Option<i64> {
    let suffix = message.split_once(HISTORY_START_MARKER)?.1;
    let digits = suffix
        .chars()
        .take_while(|character| character.is_ascii_digit())
        .collect::<String>();
    (!digits.is_empty()).then(|| digits.parse().ok()).flatten()
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use fusiform_protocol::{CatalogGetResponse, Floor, RateValue, UnitProvenance, UnpricedReason};
    use serde_json::json;

    use super::*;

    struct FakeConnection {
        boundary: i64,
        boundary_code: String,
        boundary_message: Option<String>,
        response: CatalogGetResponse,
        requests: Mutex<Vec<CatalogGetRequest>>,
    }

    impl FakeConnection {
        fn new(boundary: i64, facts: BTreeMap<String, Value>) -> Self {
            Self {
                boundary,
                boundary_code: "no_coverage".into(),
                boundary_message: None,
                response: CatalogGetResponse {
                    trust_id: None,
                    overrides: Vec::new(),
                    source: "models.dev".into(),
                    resolved_at_ms: boundary + 10,
                    catalog_version: 99,
                    models: BTreeMap::from([("provider/model".into(), facts)]),
                    withheld: vec![],
                    uncertain: vec![],
                    next_page_token: None,
                    curated: vec![],
                    quality_scores: None,
                    canonical_links: vec![],
                    wire_corrections: vec![],
                    fact_overrides: vec![],
                    retired: vec![],
                    aliased: vec![],
                    plane: None,
                    billing_rules: vec![],
                    login_methods: vec![],
                    speed_twins: vec![],
                    time_windows: vec![],
                },
                requests: Mutex::new(Vec::new()),
            }
        }

        fn with_boundary_code(mut self, code: &str) -> Self {
            self.boundary_code = code.into();
            self
        }

        /// Replace the refusal's message wholesale, so a test can serve a
        /// refusal that carries no boundary at all.
        fn with_boundary_message(mut self, message: &str) -> Self {
            self.boundary_message = Some(message.into());
            self
        }

        fn request_count(&self) -> usize {
            self.requests.lock().unwrap().len()
        }
    }

    impl CatalogConnection for FakeConnection {
        fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
            Ok(
                serde_json::from_value(json!({"source": "fake", "catalog_version": 0,
                "model_count": 0, "era_count": 0, "recent_polls": []}))
                .unwrap(),
            )
        }

        fn catalog_get(
            &self,
            request: CatalogGetRequest,
        ) -> Result<CatalogGetResponse, CatalogCallError> {
            let at_ms = request.at_ms;
            self.requests.lock().unwrap().push(request);
            if at_ms.is_some_and(|instant| instant < self.boundary) {
                return Err(CatalogCallError {
                    code: self.boundary_code.clone(),
                    message: self.boundary_message.clone().unwrap_or_else(|| {
                        format!(
                            "no record at {}: fusiform's history begins at {}. An empty answer would claim the catalog was empty; it was unobserved.",
                            at_ms.unwrap(),
                            self.boundary
                        )
                    }),
                });
            }
            let mut response = self.response.clone();
            response.resolved_at_ms = at_ms.unwrap_or(response.resolved_at_ms);
            Ok(response)
        }
    }

    fn priced_rate(exponent: i64) -> Value {
        json!({
            "state": "priced",
            "units": 3_000,
            "exponent": exponent,
            "currency": "USD",
            "unit_provenance": {"kind": "stated"}
        })
    }

    #[test]
    fn allowance_catalog_reads_current_priced_units_for_the_provider() {
        let fake = Arc::new(FakeConnection::new(
            100,
            BTreeMap::from([
                ("rate.request.per_request".into(), priced_rate(9)),
                ("rate.input".into(), priced_rate(9)),
                (
                    "rate.output_image.per_image".into(),
                    json!({"state":"stated_zero"}),
                ),
            ]),
        ));
        let client = CatalogClient::connect(fake.clone()).unwrap();
        assert_eq!(
            client.provider_priced_units("provider").unwrap(),
            ["request".to_owned(), "token".to_owned()].into()
        );
        let requests = fake.requests.lock().unwrap();
        let request = requests.last().unwrap();
        assert_eq!(request.provider_id.as_deref(), Some("provider"));
        assert!(request.model_id.is_none());
        assert!(request.at_ms.is_none());
    }

    /// Serves a two-page set whose trust period changes after its first page,
    /// `changes` times.
    struct ChangingPages {
        changes: Mutex<u32>,
        period: Mutex<u32>,
        tokens: Mutex<Vec<Option<String>>>,
    }

    impl CatalogConnection for ChangingPages {
        fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
            unreachable!("the client was built without discovery")
        }

        fn catalog_get(
            &self,
            request: CatalogGetRequest,
        ) -> Result<CatalogGetResponse, CatalogCallError> {
            let mut changes = self.changes.lock().unwrap();
            let mut period = self.period.lock().unwrap();
            if request.page_token.is_some() && *changes > 0 {
                *changes -= 1;
                *period += 1;
            }
            // Each period prices a different unit on its first page.
            let unit = ["second", "image", "video", "result", "character"][*period as usize];
            let (key, next) = match &request.page_token {
                None => (format!("rate.input.per_{unit}"), json!("2")),
                Some(_) => ("rate.input".into(), Value::Null),
            };
            self.tokens.lock().unwrap().push(request.page_token);
            Ok(serde_json::from_value(json!({
                "source":"models.dev", "resolved_at_ms":1, "catalog_version":1,
                "trust_id":format!("{:032x}", *period), "next_page_token":next,
                "models":{"provider/model":{key:priced_rate(9)}}
            }))
            .unwrap())
        }
    }

    #[test]
    fn catalog_trust_change_restarts_a_page_set_from_page_one() {
        let read = |changes| {
            let pages = Arc::new(ChangingPages {
                changes: Mutex::new(changes),
                period: Mutex::new(0),
                tokens: Mutex::default(),
            });
            let units = CatalogClient::new(pages.clone(), 0).provider_priced_units("provider");
            let tokens = pages.tokens.lock().unwrap().clone();
            (units, tokens)
        };
        let page_two = || Some("2".to_owned());
        let (units, tokens) = read(1);
        assert_eq!(tokens, [None, page_two(), None, page_two()]);
        assert_eq!(
            units.unwrap(),
            ["image".to_owned(), "token".to_owned()].into(),
            "no unit from the earlier trust period is kept"
        );
        let (units, tokens) = read(4);
        assert_eq!(tokens.len(), 8, "a peer that keeps changing ends the read");
        assert!(matches!(units, Err(CatalogClientError::Call(error))
            if error.code == fusiform_protocol::CODE_CATALOG_CHANGED));
    }

    #[test]
    fn discovered_history_boundary_changes_pre_history_behavior() {
        let early = Arc::new(FakeConnection::new(100, BTreeMap::new()));
        let late = Arc::new(FakeConnection::new(200, BTreeMap::new()));
        let early_client = CatalogClient::connect(early.clone()).unwrap();
        let late_client = CatalogClient::connect(late.clone()).unwrap();
        assert_eq!(
            (
                early_client.history_start_ms(),
                late_client.history_start_ms()
            ),
            (100, 200)
        );
        assert_eq!((early.request_count(), late.request_count()), (1, 1));
        assert!(matches!(
            early_client.get("provider", "model", 150).unwrap(),
            CatalogLookup::Resolved(_)
        ));
        let late_calls_before = late.request_count();
        assert_eq!(
            late_client.get("provider", "model", 150).unwrap(),
            CatalogLookup::PreHistory {
                history_start_ms: 200
            }
        );
        assert_eq!(late.request_count(), late_calls_before);
    }

    #[test]
    fn boundary_discovery_refuses_success_or_unparseable_error() {
        let success = FakeConnection::new(-1, BTreeMap::new());
        assert!(matches!(
            CatalogClient::discover_history_start_ms(&success),
            Err(CatalogClientError::BoundaryDiscovery(_))
        ));
        let missing_boundary = FakeConnection::new(10, BTreeMap::new());
        struct MissingBoundary;
        impl CatalogConnection for MissingBoundary {
            fn catalog_status(&self, _: StatusRequest) -> Result<StatusResponse, CatalogCallError> {
                Ok(
                    serde_json::from_value(json!({"source": "fake", "catalog_version": 0,
                    "model_count": 0, "era_count": 0, "recent_polls": []}))
                    .unwrap(),
                )
            }

            fn catalog_get(
                &self,
                _: CatalogGetRequest,
            ) -> Result<CatalogGetResponse, CatalogCallError> {
                Err(CatalogCallError {
                    code: "no_coverage".into(),
                    message: "no historical record".into(),
                })
            }
        }
        assert!(matches!(
            CatalogClient::discover_history_start_ms(&MissingBoundary),
            Err(CatalogClientError::BoundaryDiscovery(_))
        ));
        assert_eq!(missing_boundary.request_count(), 0);
    }

    #[test]
    fn boundary_refusal_is_classified_outside_coverage_not_by_code_string() {
        let wire_control = FakeConnection::new(64, BTreeMap::new());
        let refusal = wire_control
            .catalog_get(CatalogGetRequest {
                paged: false,
                page_token: None,
                source: None,
                at_ms: Some(0),
                fact_prefixes: Some(vec![RATE_FACT_PREFIX.into()]),
                include_retired: true,
                model_id: None,
                provider_id: None,
                auth_method: None,
            })
            .unwrap_err();
        assert_eq!(RefusalKind::of(&refusal.code), RefusalKind::OutsideCoverage);
        assert!(!refusal.message.trim().is_empty());
        assert_eq!(parse_history_start_ms(&refusal.message), Some(64));

        let covered = FakeConnection::new(64, BTreeMap::new());
        assert_eq!(CatalogClient::discover_history_start_ms(&covered), Ok(64));

        // A producer older than protocol 0.14 refuses the probe as bad_request
        // with the same boundary sentence. That is how such a producer states
        // its boundary, so discovery accepts it; treating it as a failure would
        // stop startup against that producer. Only a bad_request with NO
        // boundary in it is malformed on our side.
        let legacy = FakeConnection::new(64, BTreeMap::new()).with_boundary_code("bad_request");
        assert_eq!(CatalogClient::discover_history_start_ms(&legacy), Ok(64));

        let malformed = FakeConnection::new(64, BTreeMap::new())
            .with_boundary_code("bad_request")
            .with_boundary_message("unknown field `fact_prefixes`");
        assert!(matches!(
            CatalogClient::discover_history_start_ms(&malformed),
            Err(CatalogClientError::BoundaryRefusal {
                kind: RefusalKind::Malformed,
                ..
            })
        ));
    }

    #[test]
    fn dated_pricing_read_takes_pre_history_only_from_the_boundary_refusal() {
        // The fake's status omits a typed boundary, so each lookup below reaches
        // the dated read and its refusal decides the outcome.
        let boundary = Arc::new(FakeConnection::new(64, BTreeMap::new()));
        let client = CatalogClient::connect(boundary.clone()).unwrap();
        assert_eq!(
            client
                .get_for_pricing("provider", "model", 10)
                .map(|read| read.lookup),
            Ok(CatalogLookup::PreHistory {
                history_start_ms: 64
            })
        );

        // An older producer's bad_request with the same sentence still lets the
        // probe discover the boundary, but a dated refusal coded as a malformed
        // request is not the boundary refusal and must not finish the event.
        let legacy =
            Arc::new(FakeConnection::new(64, BTreeMap::new()).with_boundary_code("bad_request"));
        let client = CatalogClient::connect(legacy.clone()).unwrap();
        let requests_before = legacy.request_count();
        assert!(matches!(
            client
                .get_for_pricing("provider", "model", 10)
                .map(|read| read.lookup),
            Err(CatalogClientError::Call(CatalogCallError { code, .. })) if code == "bad_request"
        ));
        assert_eq!(legacy.request_count(), requests_before + 1);

        // A no_coverage refusal whose stated start is not after the requested
        // instant does not place the event before history either.
        let earlier_text = Arc::new(
            FakeConnection::new(64, BTreeMap::new())
                .with_boundary_message("no rate here; fusiform's history begins at 5"),
        );
        let client = CatalogClient::connect(earlier_text).unwrap();
        assert_eq!(
            client
                .get_for_pricing("provider", "model", 10)
                .map(|read| read.lookup),
            Ok(CatalogLookup::NoCoverage)
        );
    }

    #[test]
    fn unrecognized_refusal_code_is_not_retried() {
        let future =
            Arc::new(FakeConnection::new(64, BTreeMap::new()).with_boundary_code("future_code"));
        let Err(error) = CatalogClient::connect(future.clone()) else {
            panic!("unrecognized refusal unexpectedly connected");
        };
        assert!(matches!(
            error,
            CatalogClientError::BoundaryRefusal {
                kind: RefusalKind::Unrecognized,
                ..
            }
        ));
        assert!(!error.is_retryable());
        assert_eq!(future.request_count(), 1);
    }

    #[test]
    fn unknown_state_and_reason_are_refused_by_the_protocol_type() {
        for entry in [
            json!({
                "state": "future_variant",
                "units": 7,
                "metadata": {"must_survive": true}
            }),
            json!({
                "state": "unpriced",
                "reason": "future_reason",
                "metadata": {"must_survive": true}
            }),
        ] {
            assert!(serde_json::from_value::<RateValue>(entry).is_err());
        }
    }

    #[test]
    fn stated_zero_is_not_collapsed_into_priced_zero_or_unpriced() {
        let stated_zero: RateValue =
            serde_json::from_value(json!({"state": "stated_zero"})).unwrap();
        let priced_zero: RateValue = serde_json::from_value(json!({
            "state": "priced",
            "units": 0,
            "exponent": 9,
            "currency": "USD",
            "unit_provenance": {"kind": "stated"}
        }))
        .unwrap();
        let unpriced: RateValue = serde_json::from_value(json!({
            "state": "unpriced",
            "reason": "missing_rate"
        }))
        .unwrap();
        assert_eq!(
            stated_zero,
            RateValue::StatedZero {
                inherited_from: None
            }
        );
        assert!(matches!(priced_zero, RateValue::Priced { .. }));
        assert!(matches!(unpriced, RateValue::Unpriced { .. }));
        assert_ne!(stated_zero, priced_zero);
        assert_ne!(stated_zero, unpriced);
        assert_ne!(priced_zero, unpriced);
    }

    #[test]
    fn protocol_rate_value_refuses_unknown_floor_variant() {
        let mut entry = priced_rate(9);
        entry["floor"] = json!({"kind": "future_floor"});
        assert!(serde_json::from_value::<RateValue>(entry).is_err());
    }

    #[test]
    fn recognized_unpriced_reason_vocabulary_is_exhaustive() {
        for (reason, expected) in [
            ("missing_rate", UnpricedReason::MissingRate),
            ("no_catalog_coverage", UnpricedReason::NoCatalogCoverage),
            ("unknown_charge_basis", UnpricedReason::UnknownChargeBasis),
            ("not_established", UnpricedReason::NotEstablished),
        ] {
            assert_eq!(
                serde_json::from_value::<RateValue>(json!({"state": "unpriced", "reason": reason}))
                    .unwrap(),
                RateValue::Unpriced {
                    reason: expected,
                    inherited_from: None
                }
            );
        }
    }

    #[test]
    fn real_served_rate_fixture_decodes_through_the_protocol_type() {
        let bytes = br#"{"state":"priced","units":300000000,"exponent":9,"currency":"USD","unit_provenance":{"kind":"assumed_by_policy","policy":"models-dev-usd-v1"}}"#;
        let decoded: RateValue = serde_json::from_slice(bytes).unwrap();
        let RateValue::Priced {
            amount,
            floor,
            inherited_from,
            ..
        } = decoded
        else {
            panic!("served priced rate decoded as another state");
        };
        assert!(
            inherited_from.is_none(),
            "a published rate carries no origin"
        );
        assert_eq!(amount.units, 300_000_000);
        assert_eq!(amount.exponent, 9);
        assert_eq!(amount.currency.as_str(), "USD");
        assert_eq!(floor, Floor::Unknown);
        assert!(matches!(
            amount.unit_provenance,
            UnitProvenance::AssumedByPolicy { policy }
                if policy.0 == "models-dev-usd-v1"
        ));
    }

    #[test]
    fn unrecognized_rate_sibling_refuses_with_entry_intact() {
        let entry = priced_rate(9);
        let connection = Arc::new(FakeConnection::new(
            100,
            BTreeMap::from([("rate.input.future_selector".into(), entry.clone())]),
        ));
        let client = CatalogClient::new(connection, 100);
        assert_eq!(
            client.get("provider", "model", 150),
            Err(CatalogClientError::UnrecognizedRateFact {
                fact_key: "rate.input.future_selector".into(),
                entry
            })
        );
    }

    #[test]
    fn cache_write_ttl_snapshot_accepts_tiered_lifetime_keys() {
        let facts = BTreeMap::from([
            ("rate.cache_write".into(), priced_rate(9)),
            (
                "rate.cache_write.above_context.272000.ttl.12h".into(),
                priced_rate(9),
            ),
        ]);
        let client = CatalogClient::new(Arc::new(FakeConnection::new(100, facts.clone())), 100);
        let result = client.get("provider", "model", 150);
        let Ok(CatalogLookup::Resolved(snapshot)) = result else {
            panic!("tiered lifetime catalog snapshot refused: {result:?}");
        };
        assert_eq!(snapshot.facts, facts);
        assert_eq!(
            tier_thresholds(facts.keys()).unwrap(),
            BTreeSet::from([272_000])
        );
    }

    #[test]
    fn cache_write_ttl_conditions_are_an_unordered_set() {
        assert_eq!(
            parse_rate_key("rate.cache_write.above_context.272000.ttl.12h.mode.fast").unwrap(),
            parse_rate_key("rate.cache_write.mode.fast.ttl.12h.above_context.272000").unwrap()
        );
        for ttl in ["5m", "30m", "1h", "12h", "24h"] {
            assert!(parse_rate_key(&format!("rate.cache_write.ttl.{ttl}")).is_ok());
        }
        for key in [
            "rate.cache_write.ttl.1h.ttl.5m",
            "rate.cache_write.mode.fast.mode.fast",
            "rate.cache_write.ttl.2h",
            "rate.cache_write.ttl.",
            "rate.cache_write..1h",
            "rate.cache_write.ttl.1h.above_context.272k",
        ] {
            assert!(parse_rate_key(key).is_err(), "{key} parsed");
        }
    }

    #[test]
    fn rate_keys_preserve_unconditional_and_single_selector_meanings() {
        let parse = |key: &str| parse_rate_key(key).map(|key| (key.role, key.selectors));
        assert_eq!(
            parse("rate.cache_read"),
            Ok(("cache_read", BTreeMap::new()))
        );
        assert_eq!(
            parse("rate.input.above_context.200000"),
            Ok((
                "input",
                BTreeMap::from([("above_context".into(), "200000".into())])
            ))
        );
        assert_eq!(
            parse("rate.cache_read.mode.fast"),
            Ok((
                "cache_read",
                BTreeMap::from([("mode".into(), "fast".into())])
            ))
        );
        assert_eq!(
            parse("rate.input.region.eu"),
            Ok(("input", BTreeMap::from([("region".into(), "eu".into())])))
        );
        for malformed in [
            "rate.input.above_context.200k",
            "rate.input.above_context.",
            "rate.input.future_selector",
            "rate.input.mode.fast.extra",
            "rate.input..fast",
            "rate.tokens",
            "rate.",
            "input",
        ] {
            assert!(parse(malformed).is_err(), "{malformed} parsed");
        }
    }

    #[test]
    fn unit_billing_grammar_accepts_units_roles_and_multiple_selectors() {
        for key in [
            "rate.output_audio",
            "rate.cached_input_audio",
            "rate.input_audio.per_second",
            "rate.standby.per_second",
            "rate.input.per_character",
            "rate.input.per_utf8_byte",
            "rate.input.per_utf16_unit",
            "rate.output.per_image.size.1024x1024.quality.high",
            "rate.output_image.per_megapixel",
            "rate.output_video.per_video.resolution.720p",
            "rate.request.per_request",
            "rate.output.per_result",
        ] {
            assert!(parse_rate_key(key).is_ok(), "{key}");
        }
    }

    #[test]
    fn unit_billing_grammar_refuses_unknown_units_and_repeated_selectors() {
        for key in [
            "rate.input.per_minute",
            "rate.input.per_token",
            "rate.output_video.per_frame",
            "rate.request",
            "rate.request.per_second",
            "rate.input.per_request",
            "rate.request.per_result",
            "rate.output.per_results",
            "rate.input.per_second.size.large.size.small",
            "rate.input.per_second.mode",
            "rate.input.per_second..large",
            "rate.input.size.large.per_second",
        ] {
            assert!(parse_rate_key(key).is_err(), "{key}");
        }
    }

    #[test]
    fn media_token_roles_parse_in_catalog_replies_with_token_conditions() {
        let mut facts = BTreeMap::new();
        for role in [
            "input_image",
            "cached_input_image",
            "input_video",
            "cached_input_video",
            "output_image",
            "output_video",
        ] {
            for suffix in [
                "",
                ".above_context.200000",
                ".mode.fast",
                ".ttl.1h",
                ".mode.fast.ttl.1h.above_context.200000",
            ] {
                facts.insert(format!("rate.{role}{suffix}"), priced_rate(9));
            }
        }
        let connection = Arc::new(FakeConnection::new(100, facts.clone()));
        let client = CatalogClient::new(connection, 100);
        let lookup = client.get("provider", "model", 150).unwrap();
        let CatalogLookup::Resolved(snapshot) = lookup else {
            panic!("media token rates did not resolve: {lookup:?}");
        };
        assert_eq!(snapshot.facts, facts);
        for key in snapshot.facts.keys() {
            let parsed = parse_rate_key(key).unwrap();
            assert!(parsed.unit.is_none(), "{key} gained a denominator");
            assert!(parsed.has_only_known_token_selectors(), "{key}");
        }
        assert_eq!(
            tier_thresholds(facts.keys()).unwrap(),
            BTreeSet::from([200_000])
        );
    }

    #[test]
    fn conditional_rate_siblings_of_any_selector_are_served() {
        let facts = BTreeMap::from([
            ("rate.input".into(), priced_rate(9)),
            ("rate.cache_read.mode.fast".into(), priced_rate(9)),
            ("rate.input.region.eu".into(), priced_rate(9)),
        ]);
        let connection = Arc::new(FakeConnection::new(100, facts.clone()));
        let client = CatalogClient::new(connection, 100);
        let Ok(CatalogLookup::Resolved(snapshot)) = client.get("provider", "model", 150) else {
            panic!("conditional rate keys were refused");
        };
        assert_eq!(snapshot.facts, facts);
        assert_eq!(tier_thresholds(facts.keys()).unwrap(), BTreeSet::new());
    }

    #[test]
    fn only_a_stated_non_standard_mode_selects_a_mode_rate() {
        assert_eq!(stated_mode_condition(None), None);
        assert_eq!(stated_mode_condition(Some("standard")), None);
        assert_eq!(stated_mode_condition(Some("default")), None);
        assert_eq!(stated_mode_condition(Some("fast")), Some("fast"));
        assert_eq!(mode_rate_key("input", "fast"), "rate.input.mode.fast");
    }

    #[test]
    fn tier_keys_are_prefix_matched_and_thresholds_are_data() {
        let facts = BTreeMap::from([
            ("rate.input".into(), priced_rate(9)),
            ("rate.input.above_context.200000".into(), priced_rate(9)),
        ]);
        validate_rate_fact_keys(&facts).unwrap();
        assert_eq!(
            tier_thresholds(facts.keys()).unwrap(),
            BTreeSet::from([200_000])
        );
    }

    #[test]
    fn locked_fusiform_protocol_dependency_set_is_serde_only() {
        let lock = include_str!("../../../Cargo.lock");
        let package = lock
            .split("[[package]]")
            .find(|package| package.contains("name = \"fusiform-protocol\""))
            .expect("fusiform-protocol package in Cargo.lock");
        let dependencies = package
            .split_once("dependencies = [")
            .and_then(|(_, dependencies)| dependencies.split_once(']'))
            .map(|(dependencies, _)| {
                dependencies
                    .lines()
                    .map(str::trim)
                    .filter(|line| line.starts_with('"'))
                    .map(|line| line.trim_matches(&['"', ','][..]))
                    .collect::<Vec<_>>()
            })
            .expect("fusiform-protocol dependencies in Cargo.lock");
        assert_eq!(dependencies, vec!["serde", "serde_json"]);
    }

    #[test]
    fn requests_use_original_instant_and_only_the_rate_prefix() {
        let connection = Arc::new(FakeConnection::new(100, BTreeMap::new()));
        let client = CatalogClient::new(connection.clone(), 100);
        client.get("provider", "model", 777).unwrap();
        let requests = connection.requests.lock().unwrap();
        let request = requests.last().unwrap();
        assert_eq!(request.provider_id.as_deref(), Some("provider"));
        assert_eq!(request.model_id.as_deref(), Some("model"));
        assert_eq!(request.at_ms, Some(777));
        assert_eq!(request.fact_prefixes, Some(vec!["rate.".into()]));
        assert!(request.include_retired);
    }
}
