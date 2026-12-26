//! List-only vault access. Network work belongs to a separate reader, never
//! startup or the ledger writer; the full refresher tick applies its snapshots.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use astrocyte_core::allowance::Setting;
use astrocyte_core::budget_periods::BudgetTimezone;
use astrocyte_core::charge_basis::{
    load_vault_answers, replace_vault_answers, VaultAllowance, VaultAnswer, VaultBasis,
    VaultBasisSource,
};
use astrocyte_core::fact::ChargeBasis;
use astrocyte_core::multiplier::PlanPriceSource;
use astrocyte_core::vault_plan::{self, VaultPlan};
use cortexkit_claustrum_client::{decode_list_scoped_reply, WatchNotice};
use fusiform_protocol::PlanPricesRequest;
use serde::Serialize;
use serde_json::{json, Value};
use subc_client_rs::{CallOptions, ConsumerOptions, RouteHandle, SubcConsumer, SubscribeOptions};
use subc_protocol::{Priority, RouteTarget};
use tokio::sync::mpsc;

use crate::quota_bus_client::Access;
use crate::state::SharedState;

const BUDGET: Duration = Duration::from_secs(10);
const DAY_MS: i64 = 86_400_000;
const UNPRICED_RETRY_MS: i64 = 3_600_000;
const NO_PRICES_RETRY_MS: i64 = 60_000;
type Snapshot = Result<Listing, String>;

#[derive(Debug)]
pub(crate) struct Listing {
    /// Every credential in the listing, whatever its category.
    ids: BTreeSet<String>,
    plans: Vec<VaultPlan>,
    charge_bases: BTreeMap<String, VaultAnswer>,
    month: String,
    listed_at_ms: i64,
    invalid_allowances: Vec<String>,
    invalid_plan_tier_since: Vec<InvalidPlanTierSince>,
    // Without an explicit start date, a new observation timestamp is not
    // evidence that an unchanged plan started at a different time.
    start_date_unspecified: Vec<String>,
    /// The catalog trust epoch (`catalog_trust::Gate::epoch`) known when the
    /// listing was requested.
    trust_epoch: u64,
}

#[derive(Debug, Serialize)]
struct InvalidPlanTierSince {
    credential_id: String,
    reason: &'static str,
}

#[cfg(test)]
fn decode_listing(value: Value, now: i64) -> Snapshot {
    decode_listing_in_zone(value, now, BudgetTimezone::from_iana("UTC").unwrap())
}

/// The members of a credential row that the vault client's decoder may judge.
/// It checks the type of every member it knows, and one bad row makes this
/// module refuse the whole listing. All other members are either ignored here
/// or read leniently from the raw row below.
const CHECKED_ROW_MEMBERS: [&str; 15] = [
    "id",
    "categories",
    "type",
    "serves",
    "provider_ids",
    "auth_method",
    "refresh_adapter",
    "state",
    "record_version",
    "operations",
    "account_id",
    "email",
    "org_name",
    "plan_tier",
    "plan_tier_source",
];

/// `reply` with only the row members named in [`CHECKED_ROW_MEMBERS`].
fn checked_members(mut reply: Value) -> Value {
    let rows = reply
        .pointer_mut("/result/credentials")
        .and_then(Value::as_array_mut);
    for row in rows.into_iter().flatten().filter_map(Value::as_object_mut) {
        row.retain(|member, _| CHECKED_ROW_MEMBERS.contains(&member.as_str()));
    }
    reply
}

fn decode_listing_in_zone(value: Value, now: i64, zone: BudgetTimezone) -> Snapshot {
    let listing = decode_list_scoped_reply(checked_members(value.clone()))
        .map_err(|error| error.code().to_string())?;
    if !listing.undecodable_credentials.is_empty() || !listing.undecodable_grants.is_empty() {
        return Err("invalid_listing".into());
    }
    if !listing
        .grant_tuples
        .iter()
        .any(|grant| grant.operation == "list")
    {
        return Err("list_grant_missing".into());
    }
    let raw = value["result"]["credentials"]
        .as_array()
        .ok_or("invalid_listing")?;
    let month = chrono::DateTime::from_timestamp_millis(now)
        .ok_or("invalid_listing_time")?
        .with_timezone(&zone.zone())
        .format("%Y-%m")
        .to_string();
    let ids = raw
        .iter()
        .filter_map(|row| row["id"].as_str().map(str::to_owned))
        .collect();
    let mut invalid_allowances = Vec::new();
    let charge_bases = raw
        .iter()
        .filter_map(|row| {
            let id = row["id"].as_str()?;
            let basis = match ChargeBasis::parse(row["charge_basis"].as_str()?)? {
                ChargeBasis::Unknown => return None,
                known => known,
            };
            let source = row["charge_basis_source"]
                .as_str()
                .and_then(VaultBasisSource::parse);
            let allowance = (basis == ChargeBasis::MeteredApi)
                .then(|| row.get("charge_allowance"))
                .flatten()
                .and_then(|value| {
                    let setting = serde_json::from_value::<Setting>(value.clone())
                        .ok()
                        .filter(|setting| setting.quantity().is_some());
                    if setting.is_none() {
                        invalid_allowances.push(id.to_owned());
                    }
                    setting.map(|setting| VaultAllowance {
                        setting,
                        provider: row["fusiform_provider_id"]
                            .as_str()
                            .or_else(|| {
                                let ids = row["provider_ids"].as_array()?;
                                let [id] = ids.as_slice() else { return None };
                                id.as_str()
                            })
                            .filter(|id| !id.is_empty())
                            .map(str::to_owned),
                        first_seen_month: month.clone(),
                    })
                });
            Some((
                id.to_owned(),
                VaultAnswer {
                    decision: VaultBasis { basis, source },
                    allowance,
                    retired: false,
                },
            ))
        })
        .collect();
    let mut invalid_plan_tier_since = Vec::new();
    let mut start_date_unspecified = Vec::new();
    let plans = listing
        .credentials
        .into_iter()
        .filter(|record| record.categories.iter().any(|v| v == "llm-provider"))
        .map(|record| {
            let row = raw
                .iter()
                .find(|row| row["id"].as_str() == Some(&record.id));
            let observed = row
                .and_then(|row| row.get("plan_tier_observed_at_ms"))
                .and_then(Value::as_i64);
            let since = row
                .and_then(|row| row.get("plan_tier_since_ms"))
                .and_then(|value| {
                    let result = match value.as_i64() {
                        Some(since) if since >= 0 => {
                            if observed.is_some_and(|observed| since > observed) {
                                Err("after_observed_at")
                            } else {
                                Ok(since)
                            }
                        }
                        _ => Err("not_non_negative_integer"),
                    };
                    match result {
                        Ok(since) => Some(since),
                        Err(reason) => {
                            invalid_plan_tier_since.push(InvalidPlanTierSince {
                                credential_id: record.id.clone(),
                                reason,
                            });
                            None
                        }
                    }
                });
            if since.is_none() {
                start_date_unspecified.push(record.id.clone());
            }
            let effective = since.or(observed).unwrap_or(now);
            let provider = record.provider_ids.first().cloned();
            let plan_key = if record.provider_ids.len() == 1 {
                record
                    .plan_tier
                    .as_ref()
                    .map(|tier| format!("{}/{tier}", record.provider_ids[0]))
            } else {
                None
            };
            VaultPlan {
                credential_id: record.id,
                provider,
                account_id: record.account_id,
                person_id: row
                    .and_then(|row| row.get("person_id"))
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .map(str::to_owned),
                plan_tier: record.plan_tier,
                plan_key,
                source: record.plan_tier_source.unwrap_or_else(|| "vault".into()),
                effective_from_ms: effective,
                observed_at_ms: now,
            }
        })
        .collect();
    Ok(Listing {
        ids,
        plans,
        charge_bases,
        month,
        listed_at_ms: now,
        invalid_allowances,
        invalid_plan_tier_since,
        start_date_unspecified,
        trust_epoch: 0,
    })
}

/// The watch never opened, unlike one that opened and was closed later.
const WATCH_UNAVAILABLE: &str = "vault_watch_unavailable";

struct Route {
    consumer: SubcConsumer,
    handle: RouteHandle,
}

fn call_options() -> CallOptions {
    CallOptions {
        timeout: BUDGET,
        route_retry_deadline: BUDGET,
        ..CallOptions::default()
    }
}

fn sdk_refusal(error: subc_client_rs::CallError) -> String {
    let code = error
        .route_open_refusal()
        .map(|body| body.code.as_str())
        .or_else(|| error.code());
    safe_refusal(&json!({"code": code}))
}

impl Route {
    async fn open(access: &Access) -> Result<Self, String> {
        // Supervised connections get a self claim from the SDK's serving registration owner.
        let consumer = SubcConsumer::connect(&access.path, ConsumerOptions::default())
            .await
            .map_err(|_| "vault_unavailable")?;
        let identity = serde_json::from_value(
            json!({"harness":"ck-astrocyte","session":"subscription-plans"}),
        )
        .map_err(|_| "encode")?;
        let handle = consumer
            .open_route(
                RouteTarget::ManagementSurface {
                    module_id: "claustrum".into(),
                },
                identity,
                call_options(),
            )
            .await
            .map_err(sdk_refusal)?;
        Ok(Self { consumer, handle })
    }

    async fn list(access: &Access, zone: BudgetTimezone) -> Snapshot {
        tokio::time::timeout(BUDGET, async {
            let route = Self::open(access).await?;
            let reply = route
                .consumer
                .request(
                    &route.handle,
                    br#"{"method":"credential.list_scoped","params":{}}"#.to_vec(),
                    call_options(),
                )
                .await
                .map_err(sdk_refusal)?;
            let value = serde_json::from_slice(&reply).map_err(|_| "invalid_response")?;
            decode_listing_in_zone(value, crate::state::now_ms(), zone)
        })
        .await
        .unwrap_or_else(|_| Err("vault_timeout".into()))
    }

    async fn watch(access: Access, notices: mpsc::UnboundedSender<Result<(), String>>) {
        let opened = tokio::time::timeout(BUDGET, async {
            let route = Self::open(&access).await?;
            let subscription = route
                .consumer
                .subscribe_route(
                    &route.handle,
                    br#"{"method":"auth.watch_scoped","params":{}}"#.to_vec(),
                    SubscribeOptions {
                        priority: Priority::Passive,
                        route_open_timeout: BUDGET,
                        ..SubscribeOptions::default()
                    },
                )
                .await
                .map_err(sdk_refusal)?;
            Ok::<_, String>((route, subscription))
        })
        .await;
        let (_route, mut subscription) = match opened {
            Ok(Ok(opened)) => opened,
            _ => {
                let _ = notices.send(Err(WATCH_UNAVAILABLE.into()));
                return;
            }
        };
        while let Some(body) = subscription.events().recv().await {
            let result = WatchNotice::decode(&body)
                .map(|_| ())
                .map_err(|_| "vault_watch_lost".into());
            let ended = result.is_err();
            if notices.send(result).is_err() || ended {
                return;
            }
        }
        let reason = subscription
            .closed()
            .await
            .err()
            .map(sdk_refusal)
            .unwrap_or_else(|| "vault_watch_lost".into());
        let _ = notices.send(Err(reason));
    }
}

// Peer errors can echo launch credentials. Keep only known structural codes.
fn safe_refusal(value: &Value) -> String {
    match value["code"].as_str() {
        Some(
            code @ ("unknown_method"
            | "unknown_module"
            | "module_removed"
            | "unauthorized"
            | "forbidden"
            | "bad_consumer_identity"),
        ) => code.into(),
        _ => "vault_refused".into(),
    }
}

pub(crate) struct Reader {
    ticks: mpsc::UnboundedSender<(Access, BudgetTimezone, u64)>,
    /// The catalog trust epoch last sent with a tick.
    asked_epoch: AtomicU64,
    snapshots: Arc<Mutex<Vec<Snapshot>>>,
    #[cfg(test)]
    entered_polling: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Reader {
    pub(crate) fn start(stop: Arc<AtomicBool>) -> Self {
        let (ticks, mut received) = mpsc::unbounded_channel::<(Access, BudgetTimezone, u64)>();
        let snapshots = Arc::new(Mutex::new(Vec::new()));
        let output = Arc::clone(&snapshots);
        #[cfg(test)]
        let entered_polling = Arc::new(AtomicBool::new(false));
        #[cfg(test)]
        let announce_polling = Arc::clone(&entered_polling);
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build();
            let Ok(runtime) = runtime else {
                return;
            };
            runtime.block_on(async {
                let mut access = None;
                let mut watch: Option<tokio::task::JoinHandle<()>> = None;
                let (notices, mut changed) = mpsc::unbounded_channel();
                let mut polling = false;
                let mut last_list = None;
                let mut listed_epoch = None;
                let mut may_reopen = false;
                while !stop.load(Ordering::Relaxed) {
                    let mut reread = false;
                    tokio::select! {
                        tick = received.recv() => {
                            let Some(tick) = tick else { break; };
                            // Answers derived from the Model Catalog are retired when its
                            // trust period changes, so list again without waiting for a
                            // notice.
                            let new_epoch = listed_epoch != Some(tick.2);
                            access = Some(tick);
                            may_reopen = true;
                            reread = polling || new_epoch
                                || last_list.is_none_or(|at| crate::state::now_ms() - at >= DAY_MS);
                            if watch.as_ref().is_none_or(|task| task.is_finished()) && !polling {
                                 watch = Some(tokio::spawn(Route::watch(access.as_ref().unwrap().0.clone(), notices.clone())));
                            }
                        }
                        notice = changed.recv() => {
                            match notice {
                                Some(Ok(())) => reread = true,
                                Some(Err(code)) if code == "unknown_method" => {
                                    polling = true;
                                    #[cfg(test)]
                                    announce_polling.store(true, Ordering::Release);
                                }
                                Some(Err(code)) => {
                                    last_list = None;
                                    // The daemon closes routes opened before it verified this
                                    // process, about 30 seconds after a start, and a vault
                                    // restart closes them too. A new route usually works at
                                    // once, so reopen without waiting for the next tick. Do
                                    // it once per tick, so a vault that keeps closing routes
                                    // isn't called in a loop.
                                    match &access {
                                        Some((access, _, _)) if may_reopen && code != WATCH_UNAVAILABLE => {
                                            may_reopen = false;
                                            reread = true;
                                            watch = Some(tokio::spawn(Route::watch(access.clone(), notices.clone())));
                                        }
                                        _ => output.lock().unwrap().push(Err(code)),
                                    }
                                }
                                None => break,
                            }
                        }
                        _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                    }
                    if reread {
                         if let Some((access, zone, epoch)) = &access {
                            let mut snapshot = Route::list(access, *zone).await;
                            if let Ok(listing) = &mut snapshot {
                                listing.trust_epoch = *epoch;
                                listed_epoch = Some(*epoch);
                            }
                            last_list = snapshot.as_ref().ok().map(|_| crate::state::now_ms());
                            output.lock().unwrap().push(snapshot);
                        }
                    }
                }
                if let Some(watch) = watch { watch.abort(); }
            });
        });
        Self {
            ticks,
            asked_epoch: AtomicU64::new(0),
            snapshots,
            #[cfg(test)]
            entered_polling,
            thread: Some(thread),
        }
    }

    pub(crate) fn tick(&self, state: &SharedState) -> Vec<Snapshot> {
        self.ask(state);
        self.take()
    }

    fn ask(&self, state: &SharedState) {
        if state.quota_bus().hello_acked() {
            if let Some(access) = state.quota_bus().access() {
                let epoch = state.catalog_trust().epoch();
                let _ = self
                    .ticks
                    .send((access, state.allowance_time_zone(), epoch));
                self.asked_epoch.store(epoch, Ordering::Relaxed);
            }
        }
    }

    fn take(&self) -> Vec<Snapshot> {
        std::mem::take(&mut *self.snapshots.lock().unwrap())
    }

    pub(crate) fn join(mut self) {
        drop(self.ticks);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Read on a connection of its own. These reads can take seconds, and a spend
/// check waits while the writer's connection is busy.
fn read<T>(
    state: &SharedState,
    operation: impl FnOnce(&rusqlite::Connection) -> Result<T, String>,
) -> Result<T, String> {
    state
        .with_read_op(|conn| operation(conn).map_err(|error| ("internal".into(), error)))
        .map_err(|(_, message)| message)
}

#[derive(Default)]
struct SnapshotChanges {
    history: bool,
    /// A sign-in left the vault or came back, which can change how many people
    /// an account has.
    presence: bool,
    seed_confirmed: bool,
}

pub(crate) struct Stage {
    reader: Reader,
    available: bool,
    last_failure: Option<String>,
    last_reconcile_ms: Option<i64>,
    last_mismatch_ms: Option<i64>,
    diagnostics: vault_plan::Diagnostics,
    /// The newest call when the waiting plans of `diagnostics` were looked up, or
    /// the last one compared with them since.
    calls_seen: i64,
    price_available: bool,
    invalid_plan_tier_since: Vec<InvalidPlanTierSince>,
    warned_invalid_allowances: BTreeSet<String>,
    /// Credential id to the plan key the vault's latest listing states for it,
    /// for records whose tier the vault itself sourced (not config seeds).
    /// Reconciliation reads plan history, which keeps a config seed as the
    /// newest row when the vault later states the same tier with no start
    /// date; this map is how it sees that the vault confirms the seed.
    vault_tiers: BTreeMap<String, String>,
}

impl Stage {
    pub(crate) fn new(stop: Arc<AtomicBool>) -> Self {
        Self {
            reader: Reader::start(stop),
            available: false,
            last_failure: None,
            last_reconcile_ms: None,
            last_mismatch_ms: None,
            diagnostics: vault_plan::Diagnostics::default(),
            calls_seen: 0,
            price_available: false,
            invalid_plan_tier_since: Vec::new(),
            warned_invalid_allowances: BTreeSet::new(),
            vault_tiers: BTreeMap::new(),
        }
    }

    pub(crate) fn tick(
        &mut self,
        state: &SharedState,
        source: Option<&dyn PlanPriceSource>,
        now: i64,
    ) {
        let snapshots = self.reader.tick(state);
        self.apply(state, snapshots, source, now);
    }

    /// Between full ticks: apply a listing as soon as it arrives. A person can save
    /// a key and use it at once, and how a call is paid is decided only once, when
    /// the call is recorded. Also ask for a listing as soon as the Model Catalog's
    /// trust period changes: until it arrives, the vault's retired answers decide
    /// nothing. A failed read alone waits for the full tick, see [`Self::apply`].
    pub(crate) fn between_ticks(
        &mut self,
        state: &SharedState,
        source: Option<&dyn PlanPriceSource>,
        now: i64,
    ) {
        if self.reader.asked_epoch.load(Ordering::Relaxed) != state.catalog_trust().epoch() {
            self.reader.ask(state);
        }
        let arrived = {
            let mut snapshots = self.reader.snapshots.lock().unwrap();
            if snapshots.iter().any(Result::is_ok) {
                std::mem::take(&mut *snapshots)
            } else {
                Vec::new()
            }
        };
        if !arrived.is_empty() {
            self.apply(state, arrived, source, now);
        }
    }

    fn apply(
        &mut self,
        state: &SharedState,
        snapshots: Vec<Snapshot>,
        source: Option<&dyn PlanPriceSource>,
        now: i64,
    ) {
        // A failure that a later listing in the same batch has already made good
        // isn't worth a warning, and every start has one. The first read leaves
        // before the daemon has verified this process, so the vault refuses it.
        // When the daemon has done so, the reader asks again. Between ticks a
        // failure waits for that second answer.
        let last_listing = snapshots.iter().rposition(Result::is_ok);
        for (index, snapshot) in snapshots.into_iter().enumerate() {
            match snapshot {
                Err(code) if last_listing.is_some_and(|last| index < last) => {
                    tracing::debug!(target: "astrocyte", reason = %code, "subscription vault read failed once");
                }
                Err(code) => {
                    self.available = false;
                    self.failure(state, code);
                }
                Ok(mut listing) => {
                    for id in &listing.invalid_allowances {
                        if self.warned_invalid_allowances.insert(id.clone()) {
                            tracing::warn!(credential_id = %id, "ignoring an invalid vault charge allowance");
                        }
                    }
                    // The vault may have written a listing requested before the
                    // trust period changed from the catalog it has since dropped.
                    if listing.trust_epoch != state.catalog_trust().epoch() {
                        listing
                            .charge_bases
                            .values_mut()
                            .for_each(VaultAnswer::retire);
                    }
                    let result = self
                        .append_snapshot(state, &mut listing)
                        .and_then(|changes| {
                            // The plan history now has this listing's plans, so
                            // intake uses them already. The spend limit status
                            // must know them before it sees the listing. Without
                            // them it only lists a key for a few minutes longer,
                            // which is no reason to refuse the listing.
                            if let Err(error) = state.refresh_unknown_payer_plans(now) {
                                tracing::warn!(%error, "could not read the plans of API keys with an unknown payer");
                            }
                            state.apply_vault_listing(listing.ids, listing.charge_bases);
                            state.catalog_trust().note_vault_listed(listing.trust_epoch);
                            self.invalid_plan_tier_since = listing.invalid_plan_tier_since;
                            self.vault_tiers = listing
                                .plans
                                .iter()
                                .filter(|plan| plan.source != "config")
                                .filter_map(|plan| {
                                    Some((plan.credential_id.clone(), plan.plan_key.clone()?))
                                })
                                .collect();
                            self.available = true;
                            self.process(state, source, now, changes)?;
                            self.publish(state);
                            Ok(())
                        });
                    if let Err(error) = result {
                        self.failure(state, error);
                        return;
                    }
                }
            }
        }
        if self.available {
            match self.process(state, source, now, SnapshotChanges::default()) {
                Ok(true) => self.publish(state),
                Ok(false) => {}
                Err(error) => self.failure(state, error),
            }
        }
    }

    fn append_snapshot(
        &self,
        state: &SharedState,
        listing: &mut Listing,
    ) -> Result<SnapshotChanges, String> {
        let mut plans = listing.plans.clone();
        let mut answers_changed = false;
        let mut changes = state.with_conn(|conn| {
            let mut changes = SnapshotChanges::default();
            // The saved answers are what a restart decides with until the
            // vault answers again; compare first so an unchanged listing
            // opens no write.
            let previous = load_vault_answers(conn)?;
            for (id, answer) in &mut listing.charge_bases {
                if let (Some(next), Some(old)) = (
                    answer.allowance.as_mut(),
                    previous
                        .get(id)
                        .and_then(|answer| answer.allowance.as_ref()),
                ) {
                    next.first_seen_month.clone_from(&old.first_seen_month);
                }
            }
            answers_changed = previous != listing.charge_bases;
            for plan in &mut plans {
                // With no start date from the vault, an unchanged plan keeps
                // its recorded start, so a later listing does not restamp it;
                // that includes a change only to who stated the tier. A changed
                // provider, account, tier or key starts at this listing's
                // observation time.
                if listing.start_date_unspecified.contains(&plan.credential_id) {
                    let previous = vault_plan::latest(conn, &plan.credential_id)
                        .map_err(|error| error.to_string())?;
                    if let Some(previous) = previous.filter(|previous| previous.same_facts(plan)) {
                        plan.effective_from_ms = previous.effective_from_ms;
                        // An unchanged credential-only seed stays in history,
                        // but its first Vault confirmation can open coverage.
                        changes.seed_confirmed |= previous.source == "config"
                            && plan.source != "config"
                            && plan.account_id.is_none()
                            && plan.plan_key.is_some()
                            && self.vault_tiers.get(&plan.credential_id) != plan.plan_key.as_ref();
                    }
                }
                changes.history |= vault_plan::differs_from_latest(conn, plan)
                    .map_err(|error| error.to_string())?;
            }
            changes.presence = vault_plan::presence_differs(conn, &listing.ids)
                .map_err(|error| error.to_string())?;
            Ok(changes)
        })?;
        if changes.history || changes.presence || answers_changed {
            let append = changes.history;
            changes.history = state.ordered_tail_write(|tx| {
                let mut changed = false;
                if append {
                    for plan in &plans {
                        changed |= vault_plan::append_in_tx(tx, plan)
                            .map_err(|error| error.to_string())?;
                    }
                }
                if answers_changed {
                    replace_vault_answers(
                        tx,
                        &listing.charge_bases,
                        &listing.month,
                        listing.listed_at_ms,
                    )?;
                }
                // After the history, so that a sign-in of this listing isn't
                // taken for one that it lacks.
                vault_plan::note_listing_in_tx(tx, &listing.ids, listing.listed_at_ms)
                    .map_err(|error| error.to_string())?;
                // Only plan history changes what the projection shows.
                Ok((changed, changed))
            })?;
        }
        Ok(changes)
    }

    fn process(
        &mut self,
        state: &SharedState,
        source: Option<&dyn PlanPriceSource>,
        now: i64,
        changes: SnapshotChanges,
    ) -> Result<bool, String> {
        let interval = if self.diagnostics.unpriced_plans.is_empty() {
            DAY_MS
        } else if self.price_available {
            UNPRICED_RETRY_MS
        } else {
            // The catalog didn't answer. It may just not be ready yet.
            NO_PRICES_RETRY_MS
        };
        let reconcile = changes.history
            || changes.presence
            || changes.seed_confirmed
            || self
                .last_reconcile_ms
                .is_none_or(|at| now.saturating_sub(at) >= interval)
            || self.first_call_arrived(state)?;
        let mismatches = changes.history
            || self
                .last_mismatch_ms
                .is_none_or(|at| now.saturating_sub(at) >= DAY_MS);
        if !reconcile && !mismatches {
            return Ok(false);
        }
        let plans = state.with_conn(|conn| {
            vault_plan::at(conn, now.saturating_add(1)).map_err(|error| error.to_string())
        })?;
        // `changes` is gone after this call. If the work fails, a missing time
        // makes the next full tick do it again.
        if mismatches {
            self.last_mismatch_ms = None;
            self.diagnostics.chatgpt_account_mismatches = read(state, |conn| {
                vault_plan::chatgpt_account_mismatches(conn, &plans)
            })?;
            self.last_mismatch_ms = Some(now);
        }
        if reconcile {
            self.last_reconcile_ms = None;
            self.reconcile(state, &plans, source, now)?;
            self.last_reconcile_ms = Some(now);
        }
        Ok(true)
    }

    /// Whether a plan that waited for its first call has one now. Somebody who
    /// signs in makes that call a moment later, and nothing else would bring the
    /// plan into the ledger before the next day.
    fn first_call_arrived(&mut self, state: &SharedState) -> Result<bool, String> {
        let waiting = &self.diagnostics.waiting_plans;
        if waiting.is_empty() {
            return Ok(false);
        }
        let seen = &mut self.calls_seen;
        read(state, |conn| {
            vault_plan::first_call_arrived(conn, waiting, seen).map_err(|error| error.to_string())
        })
    }

    fn reconcile(
        &mut self,
        state: &SharedState,
        plans: &[VaultPlan],
        source: Option<&dyn PlanPriceSource>,
        now: i64,
    ) -> Result<(), String> {
        // Before the plans are looked up: a call recorded in between is then seen
        // here or compared with the waiting plans later.
        let newest_call = read(state, |conn| {
            vault_plan::newest_call(conn).map_err(|error| error.to_string())
        })?;
        // Only reconciliation asks the plan-price source (Fusiform's
        // `plan.prices`), and it does so before any writer
        // transaction starts. Plans it can't price stay listed as unpriced
        // and are retried hourly.
        let result = source
            .ok_or_else(|| "plan_prices_unavailable".to_string())
            .and_then(|source| {
                source
                    .plan_prices(PlanPricesRequest {
                        provider_id: None,
                        at_ms: None,
                    })
                    .map_err(|_| "plan_prices_unavailable".into())
            });
        self.price_available = result.is_ok();
        let prices = result.unwrap_or_else(|_| fusiform_protocol::PlanPricesResponse {
            trust_id: None,
            prices: Vec::new(),
            resolved_at_ms: now,
            tier_vocabulary: String::new(),
            unit_policy: String::new(),
            quota_pools: Vec::new(),
            service_tier_models: Vec::new(),
            charge_basis: Vec::new(),
            plan_charge_basis: Vec::new(),
        });
        let vault_tiers = &self.vault_tiers;
        let prepared = read(state, |conn| {
            vault_plan::prepare_reconciliation(conn, plans, vault_tiers, &prices, now)
        })?;
        let mut report = if prepared.has_changes() {
            // A hand-set plan can win after the preview. Recheck ownership in the
            // write transaction; if no changes remain, roll back rather than commit.
            state.ordered_tail_write(|tx| {
                let prepared =
                    vault_plan::prepare_reconciliation(tx, plans, vault_tiers, &prices, now)?;
                let changed = prepared.has_changes();
                Ok((prepared.apply_in_tx(tx)?, changed))
            })?
        } else {
            prepared.diagnostics
        };
        report.chatgpt_account_mismatches = self.diagnostics.chatgpt_account_mismatches.clone();
        self.diagnostics = report;
        self.calls_seen = newest_call;
        Ok(())
    }

    fn publish(&mut self, state: &SharedState) {
        let report = &self.diagnostics;
        let mut value = json!({"vault_read_status":{"status":"available"},
            "plan_price_status":if self.price_available { "available" } else { "unavailable" },
            "unknown_plans":report.unknown_plans,"unpriced_plans":report.unpriced_plans,
            "hand_vault_differences":report.hand_vault_differences,"vault_record_differences":report.vault_record_differences,
            "chatgpt_account_mismatches":report.chatgpt_account_mismatches});
        if !report.reconciliation_refusals.is_empty() {
            value["reconciliation_refusals"] = json!(report.reconciliation_refusals);
        }
        if !self.invalid_plan_tier_since.is_empty() {
            value["invalid_plan_tier_since"] = json!(self.invalid_plan_tier_since);
        }
        state.set_vault_report(value);
        if self.last_failure.take().is_some() {
            tracing::info!(target: "astrocyte", "subscription vault reads work again");
        }
    }

    fn failure(&mut self, state: &SharedState, code: String) {
        if self.last_failure.as_ref() != Some(&code) {
            tracing::warn!(target: "astrocyte", reason=%code, "subscription vault read unavailable");
            self.last_failure = Some(code.clone());
        }
        let mut report = state.vault_report();
        report["vault_read_status"] = json!({"status":"unavailable","reason":code});
        state.set_vault_report(report);
    }

    pub(crate) fn join(self) {
        self.reader.join();
    }
}

#[cfg(test)]
impl Stage {
    /// Apply a listing reply as if it had been requested in `trust_epoch`.
    pub(crate) fn apply_reply_for_test(
        &mut self,
        state: &SharedState,
        reply: Value,
        trust_epoch: u64,
    ) {
        let mut listing = decode_listing(reply, crate::state::now_ms()).unwrap();
        listing.trust_epoch = trust_epoch;
        self.apply(state, vec![Ok(listing)], None, crate::state::now_ms());
    }
}

#[cfg(test)]
#[path = "vault_source_tests.rs"]
mod tests;
