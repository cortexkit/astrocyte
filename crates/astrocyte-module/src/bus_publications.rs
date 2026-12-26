//! Post-commit mirrors. Writers only replace desired values in memory; the existing
//! bus reader owns all network work, so a broken bus cannot hold a ledger writer.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::NatsConnection;
use futures_util::{FutureExt, StreamExt};
use serde_json::{json, Value};
use tokio::sync::Notify;

use crate::state::SharedState;

type Values = BTreeMap<String, Vec<u8>>;

#[derive(Default)]
struct Desired {
    #[cfg(test)]
    generation: u64,
    steps: Option<String>,
    multiplier: Option<Arc<Values>>,
    /// How often `multiplier` was staged. An equal snapshot counts too, because
    /// each committed one makes the publisher read the bucket again.
    multiplier_staged: u64,
    watermark: Option<Option<Vec<u8>>>,
    acknowledgements: BTreeMap<String, Values>,
    /// How often `watermark` or `acknowledgements` changed.
    read_marks_staged: u64,
}

/// What one pass still has to send, copied so that no lock is held during
/// network work. A mirror comes with the count of the staged state it holds.
struct Owed {
    #[cfg(test)]
    generation: u64,
    steps: Option<String>,
    multiplier: Option<(u64, Arc<Values>)>,
    /// The values, and the key prefixes under which no other key may stay.
    read_marks: Option<(u64, Values, Vec<String>)>,
}

impl Desired {
    /// Copies only what is newer than what this connection already carries, so
    /// a step hint does not copy every acknowledgement.
    fn owed(&self, sent_cursor: Option<&String>, multiplier: &Mirror, read_marks: &Mirror) -> Owed {
        Owed {
            #[cfg(test)]
            generation: self.generation,
            steps: self
                .steps
                .as_ref()
                .filter(|cursor| Some(*cursor) != sent_cursor)
                .cloned(),
            multiplier: self
                .multiplier
                .as_ref()
                .filter(|_| multiplier.applied != self.multiplier_staged)
                .map(|values| (self.multiplier_staged, Arc::clone(values))),
            read_marks: (read_marks.applied != self.read_marks_staged).then(|| {
                let mut values = Values::new();
                let mut prefixes: Vec<_> = self.acknowledgements.keys().cloned().collect();
                if let Some(watermark) = &self.watermark {
                    if let Some(value) = watermark {
                        values.insert("thalamus.watermark".into(), value.clone());
                    }
                    prefixes.push("thalamus.watermark".into());
                }
                for ack in self.acknowledgements.values() {
                    values.extend(ack.iter().map(|(key, value)| (key.clone(), value.clone())));
                }
                (self.read_marks_staged, values, prefixes)
            }),
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Control {
    desired: Arc<Mutex<Desired>>,
    changed: Arc<Notify>,
    multiplier_snapshot: Arc<Mutex<()>>,
    watermark_snapshot: Arc<Mutex<()>>,
    warnings: Arc<Mutex<Warnings>>,
    #[cfg(test)]
    attempts: Arc<std::sync::atomic::AtomicU64>,
    #[cfg(test)]
    attempted: Arc<Notify>,
    #[cfg(test)]
    processed_generation: Arc<std::sync::atomic::AtomicU64>,
    /// The generation of the last attempt that published everything.
    #[cfg(test)]
    published_generation: Arc<std::sync::atomic::AtomicU64>,
    #[cfg(test)]
    fail_next_put: Arc<std::sync::atomic::AtomicBool>,
    /// The buckets opened so far, by name and in order.
    #[cfg(test)]
    bucket_opens: Arc<Mutex<Vec<String>>>,
}

/// Encode every component, including valid ASCII ones, to avoid escape collisions
/// and to keep dots in opaque ids from becoming key separators.
pub(crate) fn key_component(value: &str) -> String {
    use std::fmt::Write;
    let mut encoded = String::from("x");
    for byte in value.bytes() {
        write!(encoded, "{byte:02x}").expect("writing to a String");
    }
    encoded
}

fn multiplier_key(provider: &str, plan: &str, pool: &str) -> String {
    format!(
        "{}.{}.{}",
        key_component(provider),
        key_component(plan),
        key_component(pool)
    )
}

impl Control {
    #[cfg(test)]
    pub(crate) fn clear_multiplier_for_test(&self) {
        self.desired.lock().unwrap().multiplier = None;
    }
    /// The read watermark value that the bucket holds once this is published.
    #[cfg(test)]
    pub(crate) fn staged_watermark_for_test(&self) -> Option<Value> {
        let desired = self.desired.lock().unwrap();
        let bytes = desired.watermark.as_ref()?.as_ref()?;
        Some(serde_json::from_slice(bytes).unwrap())
    }
    fn update(&self, change: impl FnOnce(&mut Desired) -> bool) {
        let mut desired = self.desired.lock().unwrap_or_else(|p| p.into_inner());
        if change(&mut desired) {
            #[cfg(test)]
            {
                desired.generation = desired.generation.saturating_add(1);
            }
            self.changed.notify_one();
        }
    }

    pub(crate) fn steps(&self, cursor: String) {
        self.update(|desired| {
            if desired.steps.as_ref() == Some(&cursor) {
                return false;
            }
            desired.steps = Some(cursor);
            true
        });
    }

    pub(crate) fn multiplier(&self, latest: &[Value]) {
        let values = latest
            .iter()
            .filter_map(|entry| {
                let provider = entry["quota_provider"].as_str()?;
                let key = multiplier_key(
                    provider,
                    entry["plan"].as_str()?,
                    entry["pool_id"].as_str()?,
                );
                Some((
                    key,
                    serde_json::to_vec(entry).expect("JSON value serialization"),
                ))
            })
            .collect();
        self.update(|desired| {
            desired.multiplier = Some(Arc::new(values));
            desired.multiplier_staged += 1;
            true
        });
    }

    pub(crate) fn watermark(&self, value: Option<Value>) {
        let value =
            value.map(|value| serde_json::to_vec(&value).expect("JSON value serialization"));
        self.update(|desired| {
            if desired.watermark.as_ref() == Some(&value) {
                return false;
            }
            desired.watermark = Some(value);
            desired.read_marks_staged += 1;
            true
        });
    }

    pub(crate) fn acknowledgements<'a>(
        &self,
        source: &str,
        entries: impl IntoIterator<Item = (&'a str, i64)>,
    ) {
        let prefix = format!("thalamus.ack.{}.", key_component(source));
        let values = entries
            .into_iter()
            .map(|(session, through_ms)| {
                (
                    format!("{prefix}{}", key_component(session)),
                    serde_json::to_vec(
                        &json!({"source":source,"session":session,"through_ms":through_ms}),
                    )
                    .expect("JSON value serialization"),
                )
            })
            .collect();
        self.update(|desired| {
            if desired.acknowledgements.get(&prefix) == Some(&values) {
                return false;
            }
            desired.acknowledgements.insert(prefix, values);
            desired.read_marks_staged += 1;
            true
        });
    }

    /// Share the existing credential/session. One future serializes all sends and
    /// snapshots again after each wake: commits during a send overwrite its successor.
    pub(crate) async fn follow(&self, connection: &NatsConnection, names: &AccountNames) {
        let mirror = || Mirror {
            warnings: self.warnings.clone(),
            #[cfg(test)]
            fail_next_put: self.fail_next_put.clone(),
            #[cfg(test)]
            bucket_opens: self.bucket_opens.clone(),
            ..Mirror::default()
        };
        let mut multiplier = mirror();
        let mut read_marks = mirror();
        let mut link = connection.connection_state();
        let mut sent_cursor: Option<String> = None;
        let mut retry = Duration::from_secs(5);
        loop {
            // A change already included in this snapshot must not consume the
            // retry delay after a failure. Later changes still wake the follower.
            let _ = self.changed.notified().now_or_never();
            let changed = self.changed.notified();
            // The client reconnects by itself, and the server it then reaches
            // may no longer hold what was put into the buckets before.
            if link.has_changed().unwrap_or(true) {
                link.mark_unchanged();
                multiplier.forget();
                read_marks.forget();
            }
            let mut failed = false;
            let owed = self.desired.lock().unwrap_or_else(|p| p.into_inner()).owed(
                sent_cursor.as_ref(),
                &multiplier,
                &read_marks,
            );
            if let Some(cursor) = owed.steps {
                let result = publish_steps(connection, names, &cursor).await;
                failed |= result.is_err();
                log_streak(&self.warnings, result.is_err(), "step hint");
                if result.is_ok() {
                    sent_cursor = Some(cursor);
                }
            }
            if let Some((staged, values)) = owed.multiplier {
                // Reload the bucket on each committed snapshot so stale keys
                // are removed even if the report's rows did not change.
                multiplier.forget();
                let applied = multiplier
                    .apply(
                        connection,
                        names,
                        "multiplier",
                        &values,
                        None,
                        declared_value_cap("multiplier"),
                    )
                    .await;
                if applied {
                    multiplier.applied = staged;
                }
                failed |= !applied;
            }
            if let Some((staged, values, prefixes)) = owed.read_marks {
                let applied = read_marks
                    .apply(
                        connection,
                        names,
                        "read-marks",
                        &values,
                        Some(&prefixes),
                        declared_value_cap("read-marks"),
                    )
                    .await;
                if applied {
                    read_marks.applied = staged;
                }
                failed |= !applied;
            }
            #[cfg(test)]
            {
                self.processed_generation
                    .store(owed.generation, std::sync::atomic::Ordering::Release);
                if !failed {
                    self.published_generation
                        .store(owed.generation, std::sync::atomic::Ordering::Release);
                }
                self.attempts
                    .fetch_add(1, std::sync::atomic::Ordering::Release);
                self.attempted.notify_one();
            }
            if failed {
                // Mirrors can stay unchanged for a day. Repair the current
                // desired state without waiting for the next ledger change.
                tokio::select! {
                    () = changed => {},
                    () = tokio::time::sleep(retry) => {},
                }
                retry = (retry * 2).min(Duration::from_secs(300));
            } else {
                retry = Duration::from_secs(5);
                changed.await;
            }
        }
    }
}

/// The largest value the bus accepts in one of astrocyte's buckets, as
/// bus-naming declares it. ck-bus provisions each bucket from the same
/// declaration, so a value larger than this would be refused by the server;
/// skipping it here keeps one oversized value from failing the whole mirror.
fn declared_value_cap(bucket: &str) -> usize {
    cortexkit_bus_naming::MODULE_BUCKETS
        .iter()
        .find(|row| row.owner == "astrocyte" && row.name == bucket)
        .and_then(|row| usize::try_from(row.max_value_bytes).ok())
        .unwrap_or_else(|| panic!("bus-naming declares no astrocyte bucket {bucket}"))
}

#[derive(Default)]
struct Warnings {
    failed: BTreeSet<&'static str>,
    oversized: BTreeMap<&'static str, BTreeSet<String>>,
}

fn log_streak(warnings: &Mutex<Warnings>, failure: bool, publication: &'static str) {
    let mut warnings = warnings.lock().unwrap_or_else(|p| p.into_inner());
    if failure && warnings.failed.insert(publication) {
        // Network errors can contain endpoints or credentials; keep the warning structural.
        tracing::warn!(target: "astrocyte", publication, "bus publication deferred; the next change will repair it");
    }
    if !failure {
        warnings.failed.remove(publication);
    }
}

async fn publish_steps(
    connection: &NatsConnection,
    names: &AccountNames,
    cursor: &str,
) -> Result<(), ()> {
    let subject = names
        .live_subject("astrocyte", "steps_committed", 1)
        .map_err(|_| ())?;
    let client = connection.client();
    if client.connection_state() != async_nats::connection::State::Connected {
        return Err(());
    }
    tokio::time::timeout(Duration::from_secs(2), async {
        client
            .publish(
                subject,
                serde_json::to_vec(&json!({"cursor":cursor}))
                    .map_err(|_| ())?
                    .into(),
            )
            .await
            .map_err(|_| ())?;
        client.flush().await.map_err(|_| ())
    })
    .await
    .map_err(|_| ())?
}

#[derive(Default)]
struct Mirror {
    /// The staged state the bucket is known to hold in full, by its count in
    /// `Desired`. 0 stands for none, and also for a mirror never staged.
    applied: u64,
    values: Option<Values>,
    warnings: Arc<Mutex<Warnings>>,
    #[cfg(test)]
    fail_next_put: Arc<std::sync::atomic::AtomicBool>,
    /// The buckets opened so far, by name and in order.
    #[cfg(test)]
    bucket_opens: Arc<Mutex<Vec<String>>>,
    #[cfg(test)]
    key_read_delay: Duration,
}

impl Mirror {
    /// Read the bucket's own contents again before the next comparison.
    fn forget(&mut self) {
        self.applied = 0;
        self.values = None;
    }

    async fn apply(
        &mut self,
        connection: &NatsConnection,
        names: &AccountNames,
        bucket: &'static str,
        desired: &Values,
        prefixes: Option<&[String]>,
        cap: usize,
    ) -> bool {
        let mut oversized = BTreeSet::new();
        {
            let mut warnings = self.warnings.lock().unwrap_or_else(|p| p.into_inner());
            let previous = warnings.oversized.entry(bucket).or_default();
            for (key, value) in desired.iter().filter(|(_, value)| value.len() > cap) {
                if !previous.contains(key) {
                    tracing::warn!(target: "astrocyte", bucket, key, bytes = value.len(),
                    "bus publication omitted: value exceeds bucket limit");
                }
                oversized.insert(key.clone());
            }
            *previous = oversized;
        }
        let desired: Values = desired
            .iter()
            .filter(|(_, value)| value.len() <= cap)
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let failed = self
            .reconcile(connection, names, bucket, &desired, prefixes)
            .await
            .is_err();
        if failed {
            self.forget();
        }
        log_streak(&self.warnings, failed, bucket);
        !failed
    }

    async fn reconcile(
        &mut self,
        connection: &NatsConnection,
        names: &AccountNames,
        bucket: &str,
        desired: &Values,
        prefixes: Option<&[String]>,
    ) -> Result<(), ()> {
        let client = connection.client();
        if client.connection_state() != async_nats::connection::State::Connected {
            return Err(());
        }
        #[cfg(test)]
        self.bucket_opens.lock().unwrap().push(bucket.to_owned());
        let bucket = names
            .module_bucket_name("astrocyte", bucket)
            .map_err(|_| ())?;
        let context = async_nats::jetstream::new(client);
        let store = kv_step(context.get_key_value(bucket)).await?;
        if self.values.is_none() {
            let mut values = Values::new();
            let mut keys = kv_step(store.keys()).await?;
            while let Some(key) = kv_step_raw(keys.next()).await? {
                let key = key.map_err(|_| ())?;
                let value = kv_step(async {
                    #[cfg(test)]
                    if !self.key_read_delay.is_zero() {
                        tokio::time::sleep(self.key_read_delay).await;
                    }
                    store.get(&key).await
                })
                .await?;
                if let Some(value) = value {
                    values.insert(key, value.to_vec());
                }
            }
            self.values = Some(values);
        }
        let values = self.values.as_mut().expect("mirror loaded");
        let removed: Vec<_> = values
            .keys()
            .filter(|key| {
                let managed = prefixes
                    .is_none_or(|prefixes| prefixes.iter().any(|prefix| key.starts_with(prefix)));
                managed && !desired.contains_key(*key)
            })
            .cloned()
            .collect();
        // THALAMUS may delete a session folder only after acknowledgement. Revoke
        // removed keys before replacements, and omit oversized values rather than
        // truncating the evidence THALAMUS uses to decide whether deletion is safe.
        for key in removed {
            kv_step(store.delete(&key)).await?;
            values.remove(&key);
        }
        for (key, value) in desired {
            if values.get(key) != Some(value) {
                #[cfg(test)]
                if self
                    .fail_next_put
                    .swap(false, std::sync::atomic::Ordering::Relaxed)
                {
                    return Err(());
                }
                kv_step(store.put(key, value.clone().into())).await?;
                values.insert(key.clone(), value.clone());
            }
        }
        Ok(())
    }
}

// Bound a stalled broker operation, not the total time to reconcile a bucket.
async fn kv_step_raw<T>(operation: impl std::future::Future<Output = T>) -> Result<T, ()> {
    tokio::time::timeout(Duration::from_secs(2), operation)
        .await
        .map_err(|_| ())
}

async fn kv_step<T, E>(
    operation: impl std::future::Future<Output = Result<T, E>>,
) -> Result<T, ()> {
    kv_step_raw(operation).await?.map_err(|_| ())
}

pub(crate) fn publish_multiplier(state: &SharedState) {
    // Serialize reading and staging together, so a slower caller cannot overwrite
    // a newer committed snapshot after another caller has already staged it.
    let _snapshot = state
        .bus_publications()
        .multiplier_snapshot
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let result = state.with_read_op(|conn| {
        astrocyte_core::multiplier::multiplier_report(
            conn,
            &astrocyte_core::multiplier::MultiplierReportRequest {
                from_ms: 0,
                to_ms: 1,
            },
        )
        .map_err(|error| (error.code().to_string(), error.message()))
    });
    if let Ok(report) = result {
        log_streak(
            &state.bus_publications().warnings,
            false,
            "multiplier snapshot",
        );
        if let Some(latest) = report["latest"].as_array() {
            state.bus_publications().multiplier(latest);
        }
    } else {
        log_streak(
            &state.bus_publications().warnings,
            true,
            "multiplier snapshot",
        );
    }
}

pub(crate) fn publish_watermark(state: &SharedState) {
    if state
        .with_conn(|connection| {
            publish_watermark_on_connection(state, connection);
            Ok(())
        })
        .is_err()
    {
        log_streak(
            &state.bus_publications().warnings,
            true,
            "watermark snapshot",
        );
    }
}

/// Read and stage the watermark after its transaction commits, while the caller
/// still holds the writer connection. Holding it through the in-memory snapshot
/// update prevents an older watermark from replacing a newer one.
pub(crate) fn publish_watermark_on_connection(
    state: &SharedState,
    connection: &rusqlite::Connection,
) {
    let _snapshot = state
        .bus_publications()
        .watermark_snapshot
        .lock()
        .unwrap_or_else(|p| p.into_inner());
    let principal = subc_protocol::Principal::Reserved {
        module_id: "thalamus-harness".into(),
    };
    let desired = state.desired_config();
    let result = crate::ops::watermark_source(&desired, Some(&principal)).and_then(|source| {
        crate::ops::watermark_on_connection(connection, &desired, source, state.dispatch_now_ms())
    });
    match result {
        Ok(value) => {
            log_streak(
                &state.bus_publications().warnings,
                false,
                "watermark snapshot",
            );
            state.bus_publications().watermark(Some(value));
        }
        Err((code, _)) if code == cortexkit_role_llm_runner::watermark::NOT_A_READ_SOURCE => {
            state.bus_publications().watermark(None);
        }
        Err(_) => log_streak(
            &state.bus_publications().warnings,
            true,
            "watermark snapshot",
        ),
    }
}

#[cfg(test)]
pub(crate) mod tests;
