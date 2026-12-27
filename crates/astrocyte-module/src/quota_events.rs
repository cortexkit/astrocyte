//! Insula event delivery, account-isolated admission, and polling failover.
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use astrocyte_core::capacity::{apply_account_in_tx, AccountPeople, CapacitySnapshot};
use astrocyte_core::clock::due;
use async_nats::jetstream::{self, consumer::PullConsumer};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::NatsConnection;
use cortexkit_provider_usage::ProviderUsage;
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;

use crate::quota_bus_client::{self, Access, Credential};
use crate::state::{now_ms, SharedState};

const BACKSTOP_MS: i64 = 600_000;
const PULL_FRESH_MS: i64 = 5_000;
const QUOTA_DURABLE: &str = "m_astrocyte";
type Account = (String, Option<String>);
type CursorKey = (Account, Option<String>);

struct Pending {
    snapshot: CapacitySnapshot,
    account: Account,
    published_ms: i64,
    done: oneshot::Sender<Result<(), String>>,
}

struct Inner {
    access: Option<Access>,
    hello_acked: bool,
    attached: bool,
    credential_expires_ms: i64,
    last_activity_ms: Option<i64>,
    batch_processing: bool,
    reason: &'static str,
    event_driven: bool,
    owed: u64,
    fulfilled: u64,
    last_snapshot_ms: Option<i64>,
    snapshot_boundary_ms: i64,
    snapshot_in_flight: bool,
    pending: VecDeque<Pending>,
    /// The people of each account in the last committed full read, or `None`
    /// before the first one.
    people: Option<AccountPeople>,
}

impl Inner {
    fn is_split(&self, (provider, account): &Account) -> bool {
        self.people
            .as_ref()
            .zip(account.as_ref())
            .and_then(|(people, account)| people.get(&(provider.clone(), account.clone())))
            .is_some_and(|people| people.len() > 1)
    }
}

/// What an in-sequence event may do with its reading.
enum Standing {
    /// Store it for the account as a whole.
    Whole,
    /// Store it for its person, who is one of these.
    Person(AccountPeople),
    /// Store nothing: only a full read can tell whose readings the account's
    /// series would hold.
    FullRead,
}

/// Process-local cursors restart with a snapshot owed, even if a notice was acked before a crash.
pub(crate) struct Control(Mutex<Inner>, Cursors);

impl Default for Control {
    fn default() -> Self {
        Self(
            Mutex::new(Inner {
                access: None,
                hello_acked: false,
                attached: false,
                credential_expires_ms: 0,
                last_activity_ms: None,
                batch_processing: false,
                reason: "no credential",
                event_driven: false,
                owed: 1,
                fulfilled: 0,
                last_snapshot_ms: None,
                snapshot_boundary_ms: i64::MIN,
                snapshot_in_flight: false,
                pending: VecDeque::new(),
                people: None,
            }),
            Cursors::default(),
        )
    }
}

pub(crate) struct PollTicket {
    owed: u64,
    started_ms: i64,
}

impl Control {
    pub fn install_access(&self, path: PathBuf, module_id: String) {
        let mut inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        inner.hello_acked = false;
        inner.access = Some(Access { path, module_id });
    }

    pub(crate) fn acknowledge_hello(&self) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).hello_acked = true;
    }

    pub(crate) fn hello_acked(&self) -> bool {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).hello_acked
    }

    pub(crate) fn has_staged_access(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .access
            .is_some()
    }

    pub(crate) fn access(&self) -> Option<Access> {
        let inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        // A consumer cannot open an attested route until registration is accepted.
        inner.hello_acked.then(|| inner.access.clone()).flatten()
    }

    #[cfg(test)]
    fn pulled(&self, exp: i64, now: i64) {
        let mut inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        note_pull(&mut inner, exp, now);
    }

    async fn process_batch<T>(
        &self,
        exp: i64,
        now: impl Fn() -> i64,
        batch: impl std::future::Future<Output = Result<T, &'static str>>,
    ) -> Result<T, &'static str> {
        {
            let mut inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
            inner.batch_processing = true;
            note_pull(&mut inner, exp, now());
        }
        // The reader cannot pull again until these notices are fetched,
        // committed and acknowledged. Renewal or shutdown can drop the await.
        let _processing = BatchProcessing(&self.0);
        let result = batch.await;
        if result.is_ok() {
            self.0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .last_activity_ms = Some(now());
        }
        result
    }

    fn unavailable(&self, reason: &'static str) {
        let mut inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        inner.attached = false;
        inner.reason = reason;
        mode(&mut inner, now_ms());
    }

    fn owe_snapshot(&self) {
        let mut inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        inner.owed = inner.owed.saturating_add(1);
    }

    pub fn poll_ticket(
        &self,
        now: i64,
        freshness: Option<&astrocyte_core::capacity::CapacityFreshness>,
    ) -> Option<PollTicket> {
        let mut inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let healthy = mode(&mut inner, now);
        // Empty pulls prove broker health, not producer liveness. Refresh a quiet reading
        // one cadence before its unchanged freshness horizon, and never later than ten minutes.
        let freshness_due = freshness.is_none_or(|freshness| {
            let interval = freshness
                .horizon_ms()
                .saturating_sub(freshness.effective_cadence_ms)
                .clamp(0, BACKSTOP_MS);
            due(freshness.last_success_ms, interval, now)
        });
        if !healthy
            || freshness_due
            || inner.owed != inner.fulfilled
            // Also due when the clock was set back. Until it has caught up, `submit`
            // would drop new notices as already covered by the last full read.
            || due(inner.last_snapshot_ms, BACKSTOP_MS, now)
        {
            inner.snapshot_in_flight = true;
            Some(PollTicket {
                owed: inner.owed,
                started_ms: now,
            })
        } else {
            None
        }
    }

    pub fn finish_poll(&self, ticket: PollTicket, committed: Option<&CapacitySnapshot>) {
        let mut inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        inner.snapshot_in_flight = false;
        if let Some(snapshot) = committed {
            inner.fulfilled = ticket.owed;
            inner.last_snapshot_ms = Some(ticket.started_ms);
            inner.snapshot_boundary_ms = ticket.started_ms;
            inner.people = Some(snapshot.people.clone());
            self.1.retire(snapshot);
        }
    }

    /// `others_seen` says whether events of another person of the account have
    /// arrived since the last full read that listed its people.
    fn standing(&self, notice: &Notice, others_seen: bool) -> Standing {
        let Some(account) = &notice.account else {
            return Standing::Whole;
        };
        let inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        let split = inner.is_split(&notice.account());
        let Some(person) = &notice.person else {
            // A reading of the whole account, though the last full read had
            // people: the account may be merged again.
            return if split {
                Standing::FullRead
            } else {
                Standing::Whole
            };
        };
        let Some(known) = &inner.people else {
            return Standing::FullRead;
        };
        let key = (notice.provider.clone(), account.clone());
        let people = known.get(&key);
        if split {
            Standing::Person(
                people
                    .map(|people| (key, people.clone()))
                    .into_iter()
                    .collect(),
            )
        } else if others_seen
            || people.is_some_and(|people| people.iter().any(|other| other != person))
        {
            Standing::FullRead
        } else {
            Standing::Whole
        }
    }

    fn submit(
        &self,
        notice: &Notice,
        snapshot: CapacitySnapshot,
        published_ms: i64,
    ) -> Option<oneshot::Receiver<Result<(), String>>> {
        let mut inner = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if inner.snapshot_in_flight || inner.owed != inner.fulfilled || inner.pending.len() >= 32 {
            inner.owed = inner.owed.saturating_add(1);
            return None;
        }
        // A full read started after publication already covers this historical notice.
        // Do not replace its newer account windows while draining deliver-all history.
        if published_ms <= inner.snapshot_boundary_ms {
            return None;
        }
        let (done, completed) = oneshot::channel();
        inner.pending.push_back(Pending {
            snapshot,
            account: notice.account(),
            published_ms,
            done,
        });
        Some(completed)
    }
}

struct BatchProcessing<'a>(&'a Mutex<Inner>);

impl Drop for BatchProcessing<'_> {
    fn drop(&mut self) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .batch_processing = false;
    }
}

fn note_pull(inner: &mut Inner, exp: i64, now: i64) {
    inner.attached = true;
    inner.credential_expires_ms = exp.saturating_sub(60).saturating_mul(1000);
    inner.last_activity_ms = Some(now);
    inner.reason = "durable attached and pulling";
    mode(inner, now);
}

fn mode(inner: &mut Inner, now: i64) -> bool {
    let active = inner.batch_processing
        || inner
            .last_activity_ms
            .is_some_and(|last| now.saturating_sub(last) < PULL_FRESH_MS);
    let healthy = inner.attached && now < inner.credential_expires_ms && active;
    if healthy != inner.event_driven {
        let reason = if inner.attached && !active {
            "quota consumer activity is stale"
        } else if inner.attached && now >= inner.credential_expires_ms {
            "credential needs renewal"
        } else {
            inner.reason
        };
        tracing::info!(target: "capacity", mode = if healthy { "event-driven" } else { "polling" }, reason,
            "quota input mode changed");
        inner.event_driven = healthy;
    }
    healthy
}

/// The refresher owns writes, so joining the bus reader cannot leave a SQLite worker behind.
pub(crate) fn drain(state: &SharedState, stop: &AtomicBool) {
    let (pending, snapshot_boundary_ms): (Vec<_>, _) = {
        let mut inner = state
            .quota_bus()
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let pending = std::mem::take(&mut inner.pending)
            .into_iter()
            .map(|reading| {
                let by_person = reading.snapshot.split_accounts().next().is_some();
                let current = by_person == inner.is_split(&reading.account);
                (reading, current)
            })
            .collect();
        (pending, inner.snapshot_boundary_ms)
    };
    for (reading, current) in pending {
        let result = if stop.load(Ordering::Relaxed) {
            Err("quota reader stopping".into())
        } else if reading.published_ms <= snapshot_boundary_ms {
            // A snapshot can commit after this reading is queued but before it is drained.
            Ok(())
        } else if !current {
            // The same snapshot can have split or merged the account, and the
            // reading was mapped for its former state.
            state.quota_bus().owe_snapshot();
            Ok(())
        } else {
            // Rolls back when the reading was known and the stored times are recent.
            state.ordered_tail_write(|tx| {
                apply_account_in_tx(
                    tx,
                    &reading.snapshot,
                    &reading.account.0,
                    reading.account.1.as_deref(),
                    now_ms(),
                )
                .map_err(|error| format!("apply quota account reading: {error}"))?;
                Ok(((), true))
            })
        };
        let _ = reading.done.send(result);
    }
}

#[derive(Clone)]
struct Notice {
    provider: String,
    account: Option<String>,
    person: Option<String>,
    epoch: String,
    seq: u64,
    key: String,
    digest: String,
}

impl Notice {
    fn account(&self) -> Account {
        (self.provider.clone(), self.account.clone())
    }

    fn decode(message: &async_nats::Message) -> Result<Self, &'static str> {
        if !message.payload.is_empty() {
            return Err("quota notice has a body");
        }
        let headers = message
            .headers
            .as_ref()
            .ok_or("quota notice headers absent")?;
        let get = |name: &str| {
            headers
                .get_last(name)
                .map(|value| value.as_str().to_owned())
        };
        if get("kind").as_deref() != Some("quota_sampled") {
            return Err("quota notice kind invalid");
        }
        let notice = Self {
            provider: get("provider").ok_or("quota notice provider absent")?,
            account: get("account"),
            person: get("person"),
            epoch: get("epoch").ok_or("quota notice epoch absent")?,
            seq: get("seq")
                .and_then(|value| value.parse().ok())
                .ok_or("quota notice seq invalid")?,
            key: get("Nats-Msg-Id").ok_or("quota notice key absent")?,
            digest: get("Ck-Content-Digest").ok_or("quota notice digest absent")?,
        };
        if notice.provider.is_empty()
            || notice.epoch.is_empty()
            || notice.account.as_deref() == Some("")
            || notice.person.as_deref() == Some("")
            || notice.seq == 0
            || !hex_digest(&notice.key)
            || digest_hex(&notice.digest).is_none()
        {
            return Err("quota notice identity invalid");
        }
        Ok(notice)
    }
}

fn hex_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn digest_hex(value: &str) -> Option<&str> {
    let value = value.strip_prefix("sha256:").unwrap_or(value);
    hex_digest(value).then_some(value)
}

#[derive(Deserialize)]
struct Fetched<'a> {
    #[serde(borrow)]
    body: &'a RawValue,
    digest: String,
    event_key: String,
    event_name: String,
    published_at: i64,
}

fn reading(
    notice: &Notice,
    bytes: &[u8],
    people: &AccountPeople,
) -> Result<(CapacitySnapshot, i64), &'static str> {
    #[derive(Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        result: Fetched<'a>,
    }
    let fetched: Envelope<'_> =
        serde_json::from_slice(bytes).map_err(|_| "quota body reply invalid")?;
    let fetched = fetched.result;
    let digest = format!("{:x}", Sha256::digest(fetched.body.get().as_bytes()));
    if fetched.event_key != notice.key
        || fetched.event_name != "quota_sampled"
        || fetched.digest != digest
        || digest_hex(&notice.digest) != Some(digest.as_str())
    {
        return Err("quota body digest or identity mismatch");
    }
    #[derive(Deserialize)]
    struct Identity {
        provider: String,
        account: Option<String>,
        #[serde(rename = "personId")]
        person: Option<String>,
        epoch: String,
        seq: u64,
    }
    let identity: Identity =
        serde_json::from_str(fetched.body.get()).map_err(|_| "quota body identity invalid")?;
    if identity.provider != notice.provider
        || identity.account != notice.account
        || identity.person != notice.person
        || identity.epoch != notice.epoch
        || identity.seq != notice.seq
    {
        return Err("quota body does not match notice");
    }
    let entry: ProviderUsage = serde_json::from_str(fetched.body.get())
        .or_else(|error| {
            let mut value = serde_json::from_str(fetched.body.get())?;
            if crate::capacity_map::remove_undecodable_key_metadata(&mut value) {
                serde_json::from_value(value)
            } else {
                Err(error)
            }
        })
        .map_err(|_| "quota reading invalid")?;
    let mut snapshot = crate::capacity_map::map_known_usage(&[entry], None, people)
        .map_err(|_| "quota reading mapping failed")?;
    if snapshot.split_accounts().next().is_some() {
        // One person's failure doesn't say that the account's others failed,
        // and the account has one observation for all of them.
        snapshot
            .observations
            .retain(|observation| observation.observation_state == "usable");
    }
    Ok((snapshot, fetched.published_at))
}

#[derive(Default)]
struct Cursors(Mutex<HashMap<CursorKey, (String, u64)>>);

impl Cursors {
    fn retire(&self, snapshot: &CapacitySnapshot) {
        let Some(complete) = &snapshot.complete_providers else {
            return;
        };
        // An account the response listed without windows (for example one whose
        // provider does not meter usage) is still current. Keep all its cursors
        // so the next in-sequence event for any person does not force a full read.
        let retained: std::collections::HashSet<_> =
            snapshot
                .observations
                .iter()
                .map(|row| (row.provider.as_str(), row.account_ref.as_str()))
                .chain(snapshot.windowless_entries.iter().filter_map(|entry| {
                    Some((entry.provider.as_str(), entry.account_ref.as_deref()?))
                }))
                .collect();
        self.0.lock().unwrap_or_else(|p| p.into_inner()).retain(
            |((provider, account), person), _| {
                let Some(account) = account else { return true };
                if !complete.contains(provider) {
                    return true;
                }
                // A person who left must not make the remaining one's events
                // look like those of a shared account. Without any named
                // person the response says nothing about people.
                let left = person.as_ref().is_some_and(|person| {
                    snapshot
                        .people
                        .get(&(provider.clone(), account.clone()))
                        .is_some_and(|people| !people.contains(person))
                });
                !left && retained.contains(&(provider.as_str(), account.as_str()))
            },
        );
    }

    async fn admit(
        &self,
        control: &Control,
        notice: Notice,
        fetch: impl std::future::Future<Output = Result<Vec<u8>, crate::refresher::PullError>>,
    ) -> Result<(), &'static str> {
        let key = (notice.account(), notice.person.clone());
        let others_seen = {
            let mut cursors = self.0.lock().unwrap_or_else(|p| p.into_inner());
            let last = cursors.get(&key);
            if last.is_some_and(|(epoch, seq)| epoch == &notice.epoch && notice.seq <= *seq) {
                return Ok(());
            }
            let in_sequence = last.is_some_and(|(epoch, seq)| {
                epoch == &notice.epoch && seq.checked_add(1) == Some(notice.seq)
            });
            if !in_sequence {
                cursors.insert(key, (notice.epoch, notice.seq));
                drop(cursors);
                control.owe_snapshot();
                return Ok(());
            }
            cursors
                .keys()
                .any(|(account, person)| *account == key.0 && person.is_some() && *person != key.1)
        };
        // Taken after the cursors are released: a finishing full read locks the
        // control first and the cursors second.
        let people = match control.standing(&notice, others_seen) {
            Standing::Whole => AccountPeople::new(),
            Standing::Person(people) => people,
            Standing::FullRead => {
                self.0
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(key, (notice.epoch, notice.seq));
                control.owe_snapshot();
                return Ok(());
            }
        };
        match fetch
            .await
            .ok()
            .and_then(|body| reading(&notice, &body, &people).ok())
        {
            Some((snapshot, published_ms)) => {
                if let Some(completed) = control.submit(&notice, snapshot, published_ms) {
                    completed
                        .await
                        .map_err(|_| "quota write cancelled")?
                        .map_err(|_| "quota write failed")?;
                }
            }
            None => control.owe_snapshot(),
        }
        // A committed complete snapshot may have retired this account while
        // the reader was fetching or waiting for the refresher to drain it.
        if let Some(cursor) = self
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&key)
        {
            *cursor = (notice.epoch, notice.seq);
        }
        Ok(())
    }
}

pub(crate) struct Reader {
    thread: Option<std::thread::JoinHandle<()>>,
    stop: Arc<AtomicBool>,
}

impl Reader {
    /// Start the module's one bus reader. It holds the module's one ckbus
    /// credential and NATS connection, because a fresh credential revokes the
    /// module's previous one. It always follows runners' live step events,
    /// and also follows the runs durable and pulls quota notices when the
    /// module has access to insula.
    pub fn start(
        state: Arc<SharedState>,
        insula_access: Option<crate::peer_exchange::PeerAccess>,
        stop: Arc<AtomicBool>,
    ) -> Option<Self> {
        let thread_stop = stop.clone();
        let thread = std::thread::Builder::new()
            .name("astrocyte-quota-bus".into())
            .spawn(move || {
                struct Stopped(Arc<SharedState>);
                impl Drop for Stopped {
                    fn drop(&mut self) {
                        self.0.quota_bus().unavailable("reader stopped");
                    }
                }
                let _stopped = Stopped(state.clone());
                // QtaClient's polling runtime is never entered here; event requests run on this reader.
                // Both runtimes are dropped on the OS thread, outside an async context.
                let insula =
                    insula_access.and_then(|access| crate::qta_client::QtaClient::new(access).ok());
                let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                // Each task is boxed: together on this thread's stack they
                // overflow it in a debug build.
                runtime.block_on(async {
                    tokio::select! {
                        () = stopped(&thread_stop) => {},
                        () = Box::pin(reader_loop(&state, insula.as_ref())) => {},
                        () = Box::pin(crate::refresher::attribution_source::follow_job_facts(&state, &thread_stop)) => {},
                        () = Box::pin(crate::run_status::follow(&state)) => {},
                        _ = Box::pin(state.sync_fleet_totals()) => unreachable!("fleet totals task never returns"),
                    }
                });
            });
        match thread {
            Ok(thread) => Some(Self {
                thread: Some(thread),
                stop,
            }),
            Err(_) => {
                tracing::warn!(target: "capacity", "quota bus thread unavailable; retaining polling");
                None
            }
        }
    }

    pub fn join(mut self) {
        if self
            .thread
            .take()
            .is_some_and(|thread| thread.join().is_err())
        {
            tracing::warn!(target: "capacity", "quota bus reader panicked; retaining polling");
        }
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if self
            .thread
            .take()
            .is_some_and(|thread| thread.join().is_err())
        {
            tracing::warn!(target: "capacity", "quota bus reader panicked; retaining polling");
        }
    }
}

pub(crate) async fn stopped(stop: &AtomicBool) {
    while !stop.load(Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn reader_loop(state: &SharedState, insula: Option<&crate::qta_client::QtaClient>) {
    crate::bus_publications::publish_multiplier(state);
    crate::bus_publications::publish_watermark(state);
    let control = state.quota_bus();
    let access = loop {
        if let Some(access) = control.access() {
            break access;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    let client = quota_bus_client::Client::new(access);
    let mut prior = None;
    let mut delay = Duration::from_millis(250);
    loop {
        let credential = match quota_bus_client::credential(&client, prior.as_ref()).await {
            Ok(credential) => credential,
            Err(reason) => {
                control.unavailable(reason);
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(30));
                continue;
            }
        };
        let session = async {
            let (connection, session_end) =
                quota_bus_client::connect(client.clone(), &credential).await?;
            let names =
                AccountNames::derive(&credential.acct).map_err(|_| "invalid bus account")?;
            let quota = match insula {
                Some(insula) => {
                    let subject = names
                        .event_subject("insula", "quota_sampled", 1)
                        .map_err(|_| "invalid quota subject")?;
                    Some((insula, subject))
                }
                None => None,
            };
            delay = Duration::from_millis(250);
            let remaining = credential
                .exp
                .saturating_sub(60)
                .saturating_sub(chrono::Utc::now().timestamp());
            let remaining = Duration::from_secs(u64::try_from(remaining).unwrap_or(0));
            let quota_session = async {
                match &quota {
                    Some((insula, subject)) => {
                        let mut retry = Duration::from_millis(250);
                        let consumer = loop {
                            match bind(&connection, &names.streams().event).await {
                                Ok(consumer) => break consumer,
                                Err(reason) => {
                                    control.unavailable(reason);
                                    tokio::time::sleep(retry).await;
                                    retry = (retry * 2).min(Duration::from_secs(30));
                                }
                            }
                        };
                        run_session(control, insula, &credential, &consumer, subject, &control.1)
                            .await
                    }
                    None => std::future::pending().await,
                }
            };
            // The followers share the connection but retry their own failures
            // without interrupting quota delivery.
            tokio::time::timeout(remaining, async {
                tokio::select! {
                    biased;
                    reason = session_end.reason() => Err(reason),
                    result = quota_session => result,
                    () = crate::runner_steps::follow(state, &connection, &names) => Ok(()),
                    () = crate::run_events::follow(state, &connection, &names) => Ok(()),
                    () = crate::event_wakes::follow(state, &connection, &names) => Ok(()),
                    () = state.bus_publications().follow(&connection, &names) => Ok(()),
                }
            })
            .await
            .unwrap_or(Ok(()))
        }
        .await;
        control.unavailable(session.err().unwrap_or("credential renewal"));
        prior = Some(credential);
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(30));
    }
}

pub(crate) async fn bind(
    connection: &NatsConnection,
    stream: &str,
) -> Result<PullConsumer, &'static str> {
    // Bootstrap owns topology. Even a missing durable must only trigger polling failover.
    jetstream::new(connection.client())
        .get_consumer_from_stream(QUOTA_DURABLE, stream)
        .await
        .map_err(|_| "quota durable unavailable")
}

pub(crate) async fn pull(consumer: &PullConsumer) -> Result<Vec<jetstream::Message>, &'static str> {
    let mut stream = consumer
        .fetch()
        .max_messages(32)
        .expires(Duration::from_secs(1))
        .messages()
        .await
        .map_err(|_| "quota pull failed")?;
    let mut batch = Vec::new();
    while let Some(message) = stream.next().await {
        batch.push(message.map_err(|_| "quota pull failed")?);
    }
    Ok(batch)
}

async fn run_session(
    control: &Control,
    insula: &crate::qta_client::QtaClient,
    credential: &Credential,
    consumer: &PullConsumer,
    subject: &str,
    cursors: &Cursors,
) -> Result<(), &'static str> {
    while chrono::Utc::now().timestamp() < credential.exp.saturating_sub(60) {
        let batch = pull(consumer).await?;
        control
            .process_batch(credential.exp, now_ms, async {
                let commit = async {
                    for message in &batch {
                        if message.subject.as_str() == subject {
                            match Notice::decode(message) {
                                Ok(notice) => {
                                    let key = notice.key.clone();
                                    cursors
                                        .admit(control, notice, insula.event_body(&key))
                                        .await?;
                                }
                                Err(_) => control.owe_snapshot(),
                            }
                        }
                        message
                            .double_ack()
                            .await
                            .map_err(|_| "quota acknowledgement failed")?;
                    }
                    Ok::<(), &'static str>(())
                };
                tokio::pin!(commit);
                let mut progress = tokio::time::interval_at(
                    tokio::time::Instant::now() + Duration::from_secs(5),
                    Duration::from_secs(5),
                );
                loop {
                    tokio::select! {
                        result = &mut commit => { result?; break; }
                        _ = progress.tick() => {
                            for message in &batch {
                                message.ack_with(jetstream::AckKind::Progress).await
                                    .map_err(|_| "quota progress acknowledgement failed")?;
                            }
                        }
                    }
                }
                Ok(())
            })
            .await?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "quota_events_tests.rs"]
pub(crate) mod tests;

#[cfg(test)]
#[path = "quota_unmetered_tests.rs"]
mod unmetered_tests;

#[cfg(test)]
fn empty_snapshot() -> CapacitySnapshot {
    CapacitySnapshot {
        windows: Vec::new(),
        person_windows: Vec::new(),
        people: Default::default(),
        observations: Vec::new(),
        provider_readings: Vec::new(),
        windowless_entries: Vec::new(),
        complete_providers: None,
        degraded_entries: 0,
    }
}

/// A reader whose full read at `now` was committed.
#[cfg(test)]
fn polled(now: i64) -> (Control, astrocyte_core::capacity::CapacityFreshness) {
    let control = Control::default();
    let ticket = control.poll_ticket(now, None).unwrap();
    control.finish_poll(ticket, Some(&empty_snapshot()));
    let freshness = astrocyte_core::capacity::CapacityFreshness {
        runtime_variant: "active".into(),
        effective_cadence_ms: 30_000,
        changed_at_ms: None,
        enabled_at_ms: Some(now),
        last_success_ms: Some(now),
        last_attempt_ms: Some(now),
        degraded_entries: 0,
        detail: None,
    };
    (control, freshness)
}

#[cfg(test)]
#[test]
fn a_slow_quota_batch_does_not_make_an_attached_reader_fall_back_to_polling() {
    use std::cell::Cell;

    let now = Cell::new(10_000);
    let exp = 600;
    let (control, freshness) = polled(now.get());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime
        .block_on(control.process_batch(exp, || now.get(), async {
            now.set(now.get() + PULL_FRESH_MS + 1);
            assert!(
                control.poll_ticket(now.get(), Some(&freshness)).is_none(),
                "a fetched batch can still be committing"
            );
            Ok(())
        }))
        .unwrap();
    assert!(
        control
            .poll_ticket(now.get() + 1, Some(&freshness))
            .is_none(),
        "finishing the batch leaves time for the next pull"
    );
    assert!(
        control
            .poll_ticket(now.get() + PULL_FRESH_MS, Some(&freshness))
            .is_some(),
        "an idle reader without new activity still falls back"
    );
}

/// The last full read lies ahead of a clock that was set back. Until then every
/// notice counts as covered by it, so a new one is due at once.
#[cfg(test)]
#[test]
fn a_quota_read_ahead_of_the_clock_is_repeated_at_once() {
    const BEFORE: i64 = 7_200_000;
    const NOW: i64 = 3_600_000;
    let (control, mut freshness) = polled(BEFORE);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let pull_at = |now: i64| {
        runtime
            .block_on(control.process_batch(1_000_000, || now, async { Ok(()) }))
            .unwrap();
    };
    pull_at(BEFORE);
    assert!(control.poll_ticket(BEFORE, Some(&freshness)).is_none());
    pull_at(NOW);
    freshness.last_success_ms = Some(NOW);
    let ticket = control
        .poll_ticket(NOW, Some(&freshness))
        .expect("the boundary lies ahead");
    control.finish_poll(ticket, None);
    let ticket = control.poll_ticket(NOW, Some(&freshness)).unwrap();
    control.finish_poll(ticket, Some(&empty_snapshot()));
    assert!(control.poll_ticket(NOW, Some(&freshness)).is_none());
    freshness.last_success_ms = Some(BEFORE);
    assert!(control.poll_ticket(NOW, Some(&freshness)).is_some());
}
