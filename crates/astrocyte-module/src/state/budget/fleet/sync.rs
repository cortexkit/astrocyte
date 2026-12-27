use std::collections::BTreeSet;
use std::future::{pending, Future};
use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::{self, kv, stream::DirectGetErrorKind};
use cortexkit_bus_client::{BucketItem, BusClientOptions, Error as BusError, HubClient};
use cortexkit_bus_naming::federation::{SPEND_TOTALS_BUCKET, SPEND_TOTALS_STREAM};
use futures_util::TryStreamExt;
use sha2::{Digest, Sha256};
use subc_client_rs::SubcConsumer;
use subc_protocol::{MachineId, RouteTarget};
use tokio::time::{sleep, sleep_until, timeout, timeout_at, Instant};

use super::{Record, SharedState};
use crate::peer_exchange::{self, PeerAccess};
use crate::state::now_ms;

#[cfg(test)]
mod tests;

const PUT_SPACING: Duration = Duration::from_secs(1);
// Leave time for the identity read, server acknowledgement and watch delivery
// before the 60-second sync window closes on an otherwise idle computer.
const HEARTBEAT: Duration = Duration::from_secs(55);
const HEARTBEAT_MS: i64 = 55_000;
const READ_BACKSTOP: Duration = Duration::from_secs(30);
const IO_TIMEOUT: Duration = Duration::from_secs(3);
const NAME_TIMEOUT: Duration = Duration::from_millis(250);
const NAME_MAX_AGE: Duration = Duration::from_secs(55);

impl SharedState {
    pub(crate) async fn sync_fleet_totals(&self) -> ! {
        // The bus thread starts before the daemon accepts registration. Wait
        // for its canonical machine ID and the SDK's attested consumer route.
        let (own, access, opts) = loop {
            if let (Some(own), Some(bus), Some(access)) = (
                self.fleet_computer(),
                self.quota_bus().access(),
                self.peer_access(),
            ) {
                let Ok(mut opts) = BusClientOptions::new(bus.module_id) else {
                    pending::<()>().await;
                    unreachable!("pending fleet credential setup never completes");
                };
                opts.request_timeout = IO_TIMEOUT;
                opts.startup_grace = IO_TIMEOUT;
                break (own, access, opts);
            }
            sleep(Duration::from_millis(100)).await;
        };
        let mut writer = Publisher::default();
        let mut reader = Reader::new(own.clone());
        let mut last_hub = None;
        loop {
            if let Ok(hub) = connect(&access, &own, &opts).await {
                let mut changes = hub.connection_changes();
                loop {
                    if let Some(hub_id) = hub.hub().map(|reference| reference.id().to_owned()) {
                        if last_hub
                            .as_ref()
                            .is_some_and(|previous| previous != &hub_id)
                        {
                            self.reset_fleet_hub();
                            reader = Reader::new(own.clone());
                        }
                        last_hub = Some(hub_id);
                    }
                    // A replacement may need a fresh seed even if nothing changed locally.
                    writer.last_record = None;
                    writer.own_record_read = false;
                    let sync = async {
                        if let Ok(js) = hub.jetstream() {
                            tokio::join!(
                                writer.run(self, &js, &access),
                                reader.run(self, &hub, &js),
                            );
                        } else {
                            pending::<()>().await;
                        }
                    };
                    tokio::select! {
                        biased;
                        change = changes.changed() => if change.is_err() { break; },
                        () = sync => unreachable!("fleet sync loops run until disconnected"),
                    }
                }
            }
            if !std::mem::replace(&mut writer.outage_logged, true) {
                tracing::info!("Spend totals hub unavailable; retaining last known fleet totals");
            }
            sleep(READ_BACKSTOP).await;
        }
    }
}

async fn connect(
    access: &PeerAccess,
    own: &MachineId,
    opts: &BusClientOptions,
) -> Result<HubClient, ()> {
    let daemon = Arc::new(access.connect(IO_TIMEOUT).await.map_err(|_| ())?);
    let hub = HubClient::connect(daemon, opts.clone())
        .await
        .map_err(|_| ())?;
    if hub
        .box_id()
        .as_ref()
        .is_none_or(|id| id.as_str() != own.as_str())
    {
        return Err(());
    }
    Ok(hub)
}

async fn account_name(access: &PeerAccess, consumer: &mut Option<SubcConsumer>) -> Option<String> {
    account_name_within(access, consumer, NAME_TIMEOUT).await
}

/// Reads this computer's name from Connected Devices. A missing or late answer
/// leaves the name out of the published record rather than delaying it.
async fn account_name_within(
    access: &PeerAccess,
    consumer: &mut Option<SubcConsumer>,
    limit: Duration,
) -> Option<String> {
    let reply = peer_exchange::read_peer(
        access,
        consumer,
        RouteTarget::ManagementSurface {
            module_id: "callosum".into(),
        },
        "fleet-spend-totals",
        br#"{"method":"callosum.identity_read","params":{}}"#.to_vec(),
        Instant::now() + limit,
    )
    .await
    .ok()?;
    // Connected Devices answers with the body itself, not a `result` envelope.
    let reply: serde_json::Value = serde_json::from_slice(&reply).ok()?;
    reply
        .get("account_name")?
        .as_str()
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
}

/// The `written_at_ms` of a published record. It reads only that member, so that
/// a record which this version can't read, such as a newer one's, still counts.
fn published_time(record: &[u8]) -> Option<i64> {
    serde_json::from_slice::<serde_json::Value>(record)
        .ok()?
        .get("written_at_ms")?
        .as_i64()
}

#[derive(Default)]
struct Publisher {
    last_attempt: Option<Instant>,
    last_record: Option<(Instant, Record)>,
    /// The latest `written_at_ms` that another computer can hold from this one.
    last_written_ms: Option<i64>,
    /// Whether this computer's own record was read from the hub since the
    /// connection was made. `Reader` skips it.
    own_record_read: bool,
    last_name_read: Option<(Instant, Option<String>)>,
    /// Whether the log says that the hub or the bucket is out of reach. It outlives
    /// a connection, because an outage often ends with a new one.
    outage_logged: bool,
}

impl Publisher {
    async fn run(&mut self, state: &SharedState, js: &jetstream::Context, access: &PeerAccess) {
        let mut consumer = None;
        loop {
            if let Ok(Ok(bucket)) = timeout(IO_TIMEOUT, js.get_key_value(SPEND_TOTALS_BUCKET)).await
            {
                loop {
                    let started = Instant::now();
                    state.refresh_allowance_computers(access).await;
                    if self
                        .publish(
                            state,
                            &bucket,
                            account_name(access, &mut consumer),
                            now_ms,
                            Instant::now,
                        )
                        .await
                        .is_err()
                    {
                        break;
                    }
                    if std::mem::take(&mut self.outage_logged) {
                        tracing::info!("Spend totals are exchanged again");
                    }
                    let next = self.last_attempt.map_or(started, |last| started.max(last));
                    sleep_until(next + PUT_SPACING).await;
                }
            }
            if !std::mem::replace(&mut self.outage_logged, true) {
                tracing::info!(
                    "Spend totals bucket unavailable; retaining last known fleet totals"
                );
            }
            sleep(READ_BACKSTOP).await;
        }
    }

    async fn publish(
        &mut self,
        state: &SharedState,
        bucket: &kv::Store,
        read_name: impl Future<Output = Option<String>>,
        now: impl Fn() -> i64,
        time: impl Fn() -> Instant,
    ) -> Result<(), ()> {
        let mut record = match state.prepare_fleet_totals(now(), None) {
            Ok(Some(record)) => record,
            Ok(None) => return Ok(()),
            Err(error) => {
                tracing::debug!(%error, "Could not prepare spend totals record");
                return Ok(());
            }
        };
        let at = time();
        let unchanged = |record: &Record, last_record: &Option<(Instant, Record)>| {
            last_record.as_ref().is_some_and(|(last, prior)| {
                // The timer stands still while the computer sleeps, but the age
                // of the record doesn't. Without the second look, this computer
                // would count as cut off for most of a minute after waking up.
                at.duration_since(*last) < HEARTBEAT
                    && now().saturating_sub(prior.written_at_ms) < HEARTBEAT_MS
                    && record.same_totals(prior)
            })
        };
        if self
            .last_attempt
            .is_some_and(|last| at.duration_since(last) < PUT_SPACING)
            || unchanged(&record, &self.last_record)
        {
            return Ok(());
        }
        if !self.own_record_read {
            // An earlier run of this program may have published under a clock
            // that was ahead.
            let stored = timeout(IO_TIMEOUT, bucket.get(record.computer.as_str()))
                .await
                .map_err(|_| ())?
                .map_err(|_| ())?;
            self.last_written_ms = self
                .last_written_ms
                .max(stored.and_then(|bytes| published_time(&bytes)));
            self.own_record_read = true;
        }
        // Other computers ignore a record older than the one they hold. Without
        // this, they would miss everything spent after this computer's clock was
        // set back, until it reached the old time again.
        if let Some(last) = self.last_written_ms {
            record.written_at_ms = record.written_at_ms.max(last.saturating_add(1));
        }
        // Cache a missing name too, so changes in local spend do not trigger
        // repeated reads when Connected Devices cannot supply a name.
        if self
            .last_name_read
            .as_ref()
            .is_none_or(|(last, _)| at.duration_since(*last) >= NAME_MAX_AGE)
        {
            let name = read_name.await;
            self.last_name_read = Some((time(), name));
        }
        record.name = self
            .last_name_read
            .as_ref()
            .and_then(|(_, name)| name.clone());
        // The actual name or the monotonic timestamp can use more room than
        // the spend-only record reserved when it chose the scope rows.
        if record.fit_paid_extras().is_err() || unchanged(&record, &self.last_record) {
            return Ok(());
        }
        let Ok(Some(bytes)) = state.encode_fleet_totals(&record) else {
            return Ok(());
        };
        let at = time();
        self.last_attempt = Some(at);
        // Set before the write, which can arrive although its answer doesn't.
        self.last_written_ms = Some(record.written_at_ms);
        timeout(
            IO_TIMEOUT,
            bucket.put(record.computer.as_str(), bytes.into()),
        )
        .await
        .map_err(|_| ())?
        .map_err(|_| ())?;
        state.note_fleet_totals_published(record.written_at_ms, now(), record.name.clone());
        self.last_record = Some((at, record));
        Ok(())
    }
}

impl SharedState {
    async fn refresh_allowance_computers(&self, access: &PeerAccess) {
        use crate::fleet::client::Discovery;

        if !self
            .0
            .vault
            .read()
            .unwrap()
            .answers
            .values()
            .any(|answer| answer.allowance.is_some())
        {
            return;
        }
        let computers = match self.fleet_client().discover(access).await {
            Discovery::Roster(roster) => roster.computers.keys().cloned().collect(),
            Discovery::NoFleet => BTreeSet::new(),
            // Turning off sharing doesn't unpair a computer or reset its usage.
            Discovery::Disabled | Discovery::Transient => return,
        };
        self.0
            .budget
            .published
            .write()
            .unwrap()
            .fleet
            .known_computers = computers;
    }
}

fn deleted(state: &SharedState, key: &str, now: i64) {
    if let Ok(computer) = MachineId::parse(key) {
        state.note_fleet_key_deleted(&computer, now);
    }
}

struct Reader {
    own: MachineId,
    warned: BTreeSet<(String, [u8; 32])>,
}

impl Reader {
    fn new(own: MachineId) -> Self {
        Self {
            own,
            warned: BTreeSet::new(),
        }
    }

    async fn run(&mut self, state: &SharedState, hub: &HubClient, js: &jetstream::Context) {
        loop {
            let retry_at = Instant::now() + READ_BACKSTOP;
            if let Ok(Ok(mut watch)) =
                timeout(IO_TIMEOUT, hub.watch_bucket(SPEND_TOTALS_BUCKET)).await
            {
                let mut check_at = Instant::now() + READ_BACKSTOP;
                loop {
                    let item = timeout_at(check_at, watch.next()).await;
                    check_at = Instant::now() + READ_BACKSTOP;
                    match item {
                        Ok(Ok(item)) => self.delivery(state, item, now_ms()),
                        Ok(Err(BusError::BucketReset { .. })) => continue,
                        Ok(Err(_)) => break,
                        // The watch can be silently recovering. Check the bucket
                        // without waiting for either a peer write or a rebind.
                        Err(_) => self.backstop(state, js, now_ms).await,
                    }
                }
            }
            self.backstop(state, js, now_ms).await;
            sleep_until(retry_at).await;
        }
    }

    fn delivery(&mut self, state: &SharedState, item: BucketItem, now: i64) {
        match item {
            BucketItem::Put { key, value, .. } => self.accept(state, &key, &value, now),
            BucketItem::Delete { key, .. } => deleted(state, &key, now),
            _ => {}
        }
        // The caught-up marker also covers an empty bucket. Receiving our
        // own write proves the watch is alive, but cannot add to our spend. After
        // another computer's record that couldn't be read, the read still doesn't
        // count as a sync.
        state.note_fleet_totals_read(now);
    }

    fn accept(&mut self, state: &SharedState, key: &str, bytes: &[u8], now: i64) {
        if key == self.own.as_str() {
            return;
        }
        let result = MachineId::parse(key)
            .map_err(|_| "invalid fleet totals bucket key".to_owned())
            .and_then(|id| state.receive_fleet_totals(&id, bytes, now));
        if let Err(error) = result {
            if self
                .warned
                .insert((key.to_owned(), Sha256::digest(bytes).into()))
            {
                tracing::warn!(%key, %error, "Ignored invalid fleet spend totals record");
            }
        }
    }

    async fn backstop(
        &mut self,
        state: &SharedState,
        js: &jetstream::Context,
        now: impl Fn() -> i64,
    ) {
        if matches!(
            timeout(IO_TIMEOUT, self.direct_pass(state, js, &now)).await,
            Ok(Ok(()))
        ) {
            state.note_fleet_totals_read(now());
        }
    }

    async fn direct_pass(
        &mut self,
        state: &SharedState,
        js: &jetstream::Context,
        now: impl Fn() -> i64,
    ) -> Result<(), ()> {
        // List subjects through stream info, not a second consumer. Direct
        // gets can still work when the server cannot open a KV watch.
        let prefix = format!("$KV.{SPEND_TOTALS_BUCKET}.");
        let stream = js.get_stream(SPEND_TOTALS_STREAM).await.map_err(|_| ())?;
        let own_subject = format!("{prefix}{}", self.own.as_str());
        let mut records = stream
            .info_with_subjects(format!("{prefix}>"))
            .await
            .map_err(|_| ())?
            .map_err(|_| ())
            .try_filter(|(subject, _)| std::future::ready(subject != &own_subject))
            .map_ok(|(subject, _)| async {
                match stream.direct_get_last_for_subject(subject.clone()).await {
                    Ok(message) if message.subject.as_str() == subject => {
                        // A deleted key keeps an empty message that says so.
                        let deleted = message
                            .headers
                            .get("KV-Operation")
                            .is_some_and(|kind| matches!(kind.as_str(), "DEL" | "PURGE"));
                        Ok(Some((subject, (!deleted).then_some(message.payload))))
                    }
                    Err(error) if error.kind() == DirectGetErrorKind::NotFound => Ok(None),
                    _ => Err(()),
                }
            })
            .try_buffer_unordered(16);
        while let Some(record) = records.try_next().await? {
            if let Some((subject, bytes)) = record {
                let key = subject.strip_prefix(&prefix).ok_or(())?;
                match bytes {
                    Some(bytes) => self.accept(state, key, &bytes, now()),
                    None => deleted(state, key, now()),
                }
            }
        }
        Ok(())
    }
}
