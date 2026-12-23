//! Durable events schedule authoritative reads; their payloads are never evidence.

use std::{collections::BTreeMap, sync::Mutex, time::Duration};

use async_nats::jetstream::{self, consumer::PullConsumer};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::NatsConnection;
use futures_util::{stream::FuturesUnordered, StreamExt};
use tokio::sync::oneshot;

use crate::{absent_backoff::AbsentBackoff, state::SharedState};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Source {
    Media,
    Catalog,
    /// The Model Catalog's trust file changed.
    CatalogTrust,
    Attribution(&'static str),
}

impl Source {
    fn backstop(self) -> i64 {
        match self {
            Self::Media | Self::Catalog | Self::CatalogTrust => 600_000,
            Self::Attribution(_) => 3_600_000,
        }
    }
}

#[derive(Default)]
struct Lane {
    attached: bool,
    last_started: Option<i64>,
    /// The last read did not commit. Until one does, every full tick reads
    /// again, as without a bus consumer. Otherwise a read that fails while
    /// the producer is still starting (for example after a daemon restart)
    /// waits out the whole backstop, and the source shows stale until then.
    failed: bool,
    more: bool,
    absent: AbsentBackoff,
    waiting: Vec<oneshot::Sender<bool>>,
}

#[derive(Default)]
pub(crate) struct Control(Mutex<BTreeMap<Source, Lane>>, tokio::sync::Notify);

pub(crate) struct Ticket<'a> {
    control: &'a Control,
    source: Source,
    waiting: Vec<oneshot::Sender<bool>>,
}

impl Ticket<'_> {
    pub(crate) fn has_notice(&self) -> bool {
        !self.waiting.is_empty()
    }

    pub(crate) fn finish(self, committed: bool) {
        self.finish_with_more(committed, false);
    }

    pub(crate) fn finish_with_more(self, committed: bool, more: bool) {
        self.finish_read(committed, more, None);
    }

    pub(crate) fn finish_absent(self, now: i64) {
        self.finish_read(false, false, Some(now));
    }

    fn finish_read(self, committed: bool, more: bool, absent_at: Option<i64>) {
        let was_absent = {
            let mut lanes = self
                .control
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let lane = lanes.entry(self.source).or_default();
            lane.failed = !committed;
            lane.more = more;
            let was_absent = lane.absent.is_waiting();
            if let Some(now) = absent_at {
                // A notice bypasses the wait. If the publisher is still absent,
                // start again at the first interval rather than extending it.
                if self.has_notice() {
                    lane.absent.present();
                }
                lane.absent.absent(now);
            } else {
                lane.absent.present();
            }
            was_absent
        };
        if let Source::Attribution(publisher) = self.source {
            match (was_absent, absent_at.is_some()) {
                (false, true) => tracing::info!(
                    publisher,
                    "attribution publisher unavailable; backing off route opens"
                ),
                (true, false) => {
                    tracing::info!(publisher, "attribution publisher absence backoff cleared")
                }
                _ => {}
            }
        }
        for waiting in self.waiting {
            let _ = waiting.send(committed);
        }
    }
}

impl Control {
    pub(crate) fn attached(&self, sources: &[Source], attached: bool) {
        let mut lanes = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for source in sources {
            let lane = lanes.entry(*source).or_default();
            lane.attached = attached;
            if !attached {
                lane.waiting.clear();
            }
        }
    }

    /// How long a source with this `source_runtime` key may go without a
    /// successful drain before health calls it stale, when that differs from
    /// the ordinary four poll intervals. While its bus consumer is pulling
    /// messages, a wake-driven source is read only on a wake or at its
    /// backstop, so a quiet feed is current for up to two backstops: one missed
    /// backstop still reads as fresh, two in a row do not.
    pub(crate) fn freshness_horizon_ms(&self, source_key: &str) -> Option<i64> {
        let source = match source_key {
            crate::refresher::colliculus_source::SOURCE_KEY => Source::Media,
            _ => return None,
        };
        let lanes = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        lanes
            .get(&source)
            .filter(|lane| lane.attached)
            .map(|_| source.backstop().saturating_mul(2))
    }

    pub(crate) fn wake(&self, source: Source) -> oneshot::Receiver<bool> {
        let (send, receive) = oneshot::channel();
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(source)
            .or_default()
            .waiting
            .push(send);
        if source == Source::Attribution(astrocyte_core::attribution::Publisher::Prefrontal.key()) {
            self.1.notify_one();
        }
        receive
    }

    pub(crate) async fn prefrontal_wake(&self) {
        self.1.notified().await;
    }

    /// Detach the waiting batch before opening a route. A message arriving during
    /// that read must wait for another read, even if the first one commits.
    pub(crate) fn begin(&self, source: Source, full_tick: bool, now: i64) -> Option<Ticket<'_>> {
        self.begin_when(source, now, |lane| {
            full_tick
                && lane.absent.may_try(now)
                && (!lane.attached
                    || lane.failed
                    || lane
                        .last_started
                        .is_none_or(|last| now.saturating_sub(last) >= source.backstop()))
        })
    }

    /// Record a failure outside a read that [`Self::begin`] started, so the next
    /// full tick reads this source again.
    pub(crate) fn read_failed(&self, source: Source) {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(source)
            .or_default()
            .failed = true;
    }

    pub(crate) fn begin_periodic(&self, source: Source, due: bool, now: i64) -> Option<Ticket<'_>> {
        self.begin_when(source, now, |_| due)
    }

    fn begin_when(
        &self,
        source: Source,
        now: i64,
        due: impl FnOnce(&Lane) -> bool,
    ) -> Option<Ticket<'_>> {
        let mut lanes = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let lane = lanes.entry(source).or_default();
        if lane.waiting.is_empty() && !lane.more && !due(lane) {
            return None;
        }
        lane.more = false;
        lane.last_started = Some(now);
        Some(Ticket {
            control: self,
            source,
            waiting: std::mem::take(&mut lane.waiting),
        })
    }
}

const PUBLISHERS: [astrocyte_core::attribution::Publisher; 4] =
    astrocyte_core::attribution::Publisher::ALL;

pub(crate) async fn follow(state: &SharedState, connection: &NatsConnection, names: &AccountNames) {
    let media = [Source::Media];
    let catalog = [Source::Catalog, Source::CatalogTrust];
    let attribution = PUBLISHERS.map(|publisher| Source::Attribution(publisher.key()));
    tokio::join!(
        follow_one(state, connection, names, "m_astrocyte_media_usage", &media),
        follow_one(state, connection, names, "m_astrocyte_catalog", &catalog),
        follow_one(
            state,
            connection,
            names,
            "m_astrocyte_attribution",
            &attribution
        ),
    );
}

struct Attachment<'a> {
    control: &'a Control,
    sources: &'a [Source],
}
impl Drop for Attachment<'_> {
    fn drop(&mut self) {
        self.control.attached(self.sources, false);
    }
}

async fn follow_one(
    state: &SharedState,
    connection: &NatsConnection,
    names: &AccountNames,
    durable: &str,
    sources: &[Source],
) {
    let control = state.event_wakes();
    loop {
        let bound: Result<PullConsumer, _> = jetstream::new(connection.client())
            .get_consumer_from_stream(durable, &names.streams().event)
            .await;
        if let Ok(consumer) = bound {
            let _attachment = Attachment { control, sources };
            let _ = pull_session(control, &consumer, names, sources).await;
        }
        // Each durable retries independently; a refusal cannot tear down the
        // shared connection or switch another reader back to full-tick polling.
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

fn subject_source(names: &AccountNames, subject: &str, sources: &[Source]) -> Option<Source> {
    sources.iter().copied().find(|source| {
        let (module, event) = match source {
            Source::Media => ("colliculus", "usage_recorded"),
            Source::Catalog => ("fusiform", "catalog_changed"),
            Source::CatalogTrust => ("fusiform", "catalog_trust"),
            Source::Attribution(key) => {
                let Some(publisher) = PUBLISHERS
                    .into_iter()
                    .find(|publisher| publisher.key() == *key)
                else {
                    return false;
                };
                (
                    publisher.module(),
                    if *key == "entorhinal" {
                        "placement_fact"
                    } else {
                        "attribution_fact"
                    },
                )
            }
        };
        names
            .event_subject(module, event, 1)
            .is_ok_and(|expected| expected == subject)
    })
}

async fn pull_session(
    control: &Control,
    consumer: &PullConsumer,
    names: &AccountNames,
    sources: &[Source],
) -> Result<(), ()> {
    let mut messages = consumer.messages().await.map_err(|_| ())?;
    control.attached(sources, true);
    let mut acknowledgements = FuturesUnordered::new();
    loop {
        tokio::select! {
            // Keep pulling while reads are pending. A burst crossing the pull
            // client's batch boundary still shares one coalesced read, rather
            // than forcing a read for every transport batch. Bound retained
            // acknowledgement futures if an excluded source never drains.
            message = messages.next(), if acknowledgements.len() < 4096 => {
                let message = message.ok_or(())?.map_err(|_| ())?;
                if let Some(source) = subject_source(names, message.subject.as_str(), sources) {
                    let committed = control.wake(source);
                    acknowledgements.push(async move {
                        if committed.await.unwrap_or(false) {
                            message.double_ack().await.map_err(|_| ())?;
                        }
                        Ok::<(), ()>(())
                    });
                } else {
                    // A subject this reader doesn't know (a newer event version,
                    // say) wakes nothing. Acknowledge it, or it would be
                    // redelivered forever and count against the durable's
                    // unacknowledged limit.
                    message.ack().await.map_err(|_| ())?;
                }
            }
            Some(result) = acknowledgements.next(), if !acknowledgements.is_empty() => result?,
        }
    }
}

#[cfg(test)]
#[path = "event_wakes_tests.rs"]
mod tests;
