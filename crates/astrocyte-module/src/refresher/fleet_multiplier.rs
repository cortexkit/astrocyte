//! One fleet input batch for a refresher tick or a recompute and its retry.

use std::{
    collections::BTreeMap,
    sync::{atomic::AtomicBool, Arc, Once},
    time::{Duration, Instant},
};

use astrocyte_core::{
    fleet_runs::Reason,
    multiplier::{
        fleet::{MultiplierHoursReply, MultiplierHoursRequest},
        pools::{self, PlannedPool, PoolDayCapture, PoolModelIdentities},
        MultiplierError, Observation, ResolvedRates,
    },
};

use crate::{
    fleet::client::{self, Discovery},
    ops::share_read::{self, SharePart},
    peer_exchange::PeerAccess,
    state::SharedState,
};

use super::{DayError, DayMode, DAY_MS};

const TICK_BUDGET: Duration = Duration::from_secs(10);
const RECOMPUTE_BUDGET: Duration = Duration::from_secs(45);
const MEMO_TTL: Duration = Duration::from_secs(15 * 60);

pub(super) fn measurable(pool: &PlannedPool<'_>) -> bool {
    // When equal-duration quota windows cover the same models, neither wins.
    // Their diagnostics stay local because they cannot produce a multiplier.
    pool.diagnostic.is_none() && pool.coverage().is_some()
}

pub(super) fn assemble(
    capture: &PoolDayCapture,
    planned: &[PlannedPool<'_>],
    rates: &ResolvedRates,
    identities: &PoolModelIdentities,
    served: &fusiform_protocol::PlanPricesResponse,
    snapshot_at_ms: i64,
    remote: &[MultiplierHoursReply],
) -> Result<Vec<Observation>, MultiplierError> {
    let measure = |planned: &[PlannedPool<'_>], remote: &[MultiplierHoursReply]| {
        pools::compute_fleet_pool_observations(
            capture,
            planned,
            rates,
            identities,
            served,
            snapshot_at_ms,
            remote,
        )
    };
    if remote.is_empty() || planned.iter().all(measurable) {
        return measure(planned, remote);
    }
    let (measured, diagnostic): (Vec<_>, Vec<_>) = planned.iter().cloned().partition(measurable);
    let mut fleet_rows = measure(&measured, remote)?.into_iter();
    let mut diagnostic_rows = measure(&diagnostic, &[])?.into_iter();
    Ok(planned
        .iter()
        .map(|pool| {
            if measurable(pool) {
                fleet_rows.next()
            } else {
                diagnostic_rows.next()
            }
            .expect("assembly produces one row per planned pool")
        })
        .collect())
}

/// The day waits for more of the other computers' days. A later tick asks.
pub(super) fn collecting_days() -> DayError {
    (
        "fleet_days_collecting".to_string(),
        "collecting fleet multiplier days".to_string(),
    )
        .into()
}

pub(super) struct Peer {
    access: PeerAccess,
    local: String,
}

impl Peer {
    pub(super) fn new(state: &SharedState) -> Option<Self> {
        let Some(local) = state.attested_computer() else {
            // Without a local identity we cannot exclude this computer from
            // the roster, so measure locally instead of risking double counting.
            static LOG_UNATTESTED: Once = Once::new();
            LOG_UNATTESTED.call_once(|| {
                tracing::info!(target: "multiplier", "measuring locally without a computer attestation");
            });
            return None;
        };
        Some(Self {
            local,
            access: state.fleet_client().access(state)?,
        })
    }

    pub(super) fn fetch(
        &self,
        state: &SharedState,
        requests: Vec<MultiplierHoursRequest>,
        stop: &AtomicBool,
        mode: FetchMode<'_>,
    ) -> Result<Batch, DayError> {
        if requests.is_empty() {
            return Ok(Batch::Pinned(BTreeMap::new()));
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        let Ok(runtime) = runtime else {
            return Ok(Batch::transient(requests));
        };
        let mut temporary = Memo::default();
        let (memo, one_day, budget) = match mode {
            FetchMode::Tick(memo) => (memo, true, TICK_BUDGET),
            FetchMode::Recompute => (&mut temporary, false, RECOMPUTE_BUDGET),
        };
        runtime.block_on(async {
            tokio::select! {
                biased;
                () = crate::quota_events::stopped(stop) => Ok(Batch::Local),
                batch = self.fetch_batch(state, requests, memo, one_day, budget) => batch,
            }
        })
    }

    async fn fetch_batch(
        &self,
        state: &SharedState,
        requests: Vec<MultiplierHoursRequest>,
        memo: &mut Memo,
        one_day: bool,
        budget: Duration,
    ) -> Result<Batch, DayError> {
        let roster = match state.fleet_client().discover(&self.access).await {
            Discovery::Roster(roster) => roster,
            Discovery::NoFleet | Discovery::Disabled => return Ok(Batch::Local),
            Discovery::Transient => return Ok(Batch::transient(requests)),
        };
        // Capturing provider days and discovering the roster can take time.
        memo.expire(Instant::now());
        let plan = DayPlan::new(requests);
        memo.computers.retain(|id, parts| {
            roster.computers.get(id).is_some_and(|peer| {
                peer.fingerprint == parts.fingerprint
                    && roster
                        .unavailable(id)
                        .is_none_or(|why| why.reason != Reason::NotShared)
            })
        });
        let mut attempted = BTreeMap::new();
        let mut failures = BTreeMap::new();
        let mut jobs = BTreeMap::new();
        for id in roster.computers.keys().filter(|id| **id != self.local) {
            if let Some(why) = roster.unavailable(id) {
                failures.insert(id.clone(), why.reason);
                continue;
            }
            let keys = plan.missing_parts(memo.computers.get(id), one_day);
            if keys.is_empty() {
                continue;
            }
            let parts = keys
                .iter()
                .map(|&key| {
                    let members = serde_json::to_value(&plan.parts[key])
                        .map_err(|error| ("internal".into(), error.to_string()))?;
                    share_read::encode(SharePart::MultiplierHours, members)
                })
                .collect::<Result<Vec<_>, _>>()?;
            attempted.insert(id.clone(), keys);
            jobs.insert(id.clone(), parts);
        }
        let peers =
            client::fetch_with_budget::<MultiplierHoursReply>(&self.access, &roster, jobs, budget)
                .await;
        for (id, remote) in peers {
            let keys = &attempted[&id];
            let replies = match remote {
                Ok(replies) if replies.len() == keys.len() => replies,
                Ok(_) => {
                    failures.insert(id, Reason::Error);
                    continue;
                }
                Err(failure) => {
                    let reason = failure.reason();
                    if matches!(reason, Reason::NotShared | Reason::OlderBuild) {
                        memo.computers.remove(&id);
                    }
                    failures.insert(id, reason);
                    continue;
                }
            };
            let fingerprint = &roster.computers[&id].fingerprint;
            let parts = memo.computers.entry(id).or_insert_with(|| ComputerMemo {
                fingerprint: fingerprint.clone(),
                parts: BTreeMap::new(),
            });
            let fetched_at = Instant::now();
            for (&key, reply) in keys.iter().zip(replies) {
                let request = &plan.parts[key];
                if reply.validate_for(request).is_ok() && !reply.is_pending(key.end_ms) {
                    parts.parts.insert(key.clone(), (fetched_at, reply));
                }
            }
        }
        Ok(Batch::pinned(plan.inputs(
            roster.computers.keys().filter(|id| **id != self.local),
            memo,
            &attempted,
            &failures,
        )))
    }
}

pub(super) enum FetchMode<'a> {
    Tick(&'a mut Memo),
    Recompute,
}

#[derive(Default)]
pub(super) struct Memo {
    computers: BTreeMap<String, ComputerMemo>,
}

struct ComputerMemo {
    fingerprint: String,
    parts: BTreeMap<DayPart, (Instant, MultiplierHoursReply)>,
}

impl Memo {
    pub(super) fn expire(&mut self, now: Instant) {
        self.computers.retain(|_, computer| {
            computer
                .parts
                .retain(|_, (fetched_at, _)| now.saturating_duration_since(*fetched_at) < MEMO_TTL);
            !computer.parts.is_empty()
        });
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct DayPart {
    start_ms: i64,
    end_ms: i64,
    cuts_ms: Vec<i64>,
}

impl DayPart {
    fn utc_day(&self) -> i64 {
        self.start_ms.div_euclid(DAY_MS)
    }
}

struct DayPlan {
    parts: BTreeMap<DayPart, MultiplierHoursRequest>,
    // Providers with the same sequence of parts can use the same joined reply.
    groups: BTreeMap<Vec<DayPart>, Vec<MultiplierHoursRequest>>,
}

impl DayPlan {
    fn new(requests: Vec<MultiplierHoursRequest>) -> Self {
        let mut plan = Self {
            parts: BTreeMap::new(),
            groups: BTreeMap::new(),
        };
        for request in requests {
            let mut keys = Vec::new();
            let mut start = request.interval_start_ms;
            while start < request.interval_end_ms {
                let end = start
                    .saturating_add(DAY_MS - start.rem_euclid(DAY_MS))
                    .min(request.interval_end_ms);
                let mut cuts_ms: Vec<_> = request
                    .cuts_ms
                    .iter()
                    .copied()
                    .filter(|&cut| start < cut && cut < end)
                    .collect();
                cuts_ms.sort_unstable();
                cuts_ms.dedup();
                let key = DayPart {
                    start_ms: start,
                    end_ms: end,
                    cuts_ms: cuts_ms.clone(),
                };
                plan.parts
                    .entry(key.clone())
                    .or_insert_with(|| MultiplierHoursRequest {
                        provider: request.provider.clone(),
                        interval_start_ms: start,
                        interval_end_ms: end,
                        snapshot_at_ms: request.snapshot_at_ms,
                        cuts_ms,
                    });
                keys.push(key);
                start = end;
            }
            plan.groups.entry(keys).or_default().push(request);
        }
        plan
    }

    fn missing_parts(&self, memo: Option<&ComputerMemo>, one_day: bool) -> Vec<&DayPart> {
        let mut missing = self
            .parts
            .keys()
            .filter(|key| memo.is_none_or(|memo| !memo.parts.contains_key(*key)))
            .peekable();
        let first = missing.peek().map(|key| key.utc_day());
        missing
            .take_while(|key| !one_day || Some(key.utc_day()) == first)
            .collect()
    }

    fn inputs(
        &self,
        computers: impl Iterator<Item = impl AsRef<str>> + Clone,
        memo: &Memo,
        attempted: &BTreeMap<String, Vec<&DayPart>>,
        failures: &BTreeMap<String, Reason>,
    ) -> Vec<ProviderInputs> {
        let mut inputs = Vec::new();
        for (keys, requests) in &self.groups {
            let mut shared = ProviderReplies::default();
            for id in computers.clone() {
                let id = id.as_ref();
                let failure = failures.get(id);
                // A peer that stopped sharing or does not speak this part
                // is not a source the observation needs to wait for.
                if matches!(failure, Some(Reason::NotShared | Reason::OlderBuild)) {
                    continue;
                }
                let parts = memo.computers.get(id);
                let reply = |key| parts?.parts.get(key).map(|(_, reply)| reply);
                // A failed fetch need not discard other intervals already in
                // the memo, but discovery must still report the peer available.
                let discovered_unavailable = failure.is_some() && !attempted.contains_key(id);
                let days = (!discovered_unavailable)
                    .then(|| keys.iter().map(reply).collect::<Option<Vec<_>>>())
                    .flatten();
                if let Some(days) = days {
                    shared.replies.push(join_days(&days));
                } else if failure.is_some()
                    || attempted.get(id).is_some_and(|asked| {
                        keys.iter()
                            .any(|key| asked.contains(&key) && reply(key).is_none())
                    })
                {
                    shared.missing.push(format!("computer:{id}"));
                } else {
                    shared.collecting = true;
                }
            }
            let shared = Arc::new(shared);
            inputs.extend(requests.iter().map(|request| ProviderInputs {
                request: request.clone(),
                shared: Arc::clone(&shared),
            }));
        }
        inputs
    }
}

fn join_days(days: &[&MultiplierHoursReply]) -> MultiplierHoursReply {
    let mut slices: Vec<_> = days
        .iter()
        .flat_map(|day| day.slices.iter().cloned())
        .collect();
    // The full-interval scan sorts by identity before time, not by day.
    slices.sort_unstable_by(|a, b| {
        (
            &a.account,
            &a.payer,
            &a.provider,
            &a.model,
            a.start_ms,
            a.end_ms,
        )
            .cmp(&(
                &b.account,
                &b.payer,
                &b.provider,
                &b.model,
                b.start_ms,
                b.end_ms,
            ))
    });
    MultiplierHoursReply {
        // Earlier replies have already proven coverage through their own end.
        caught_up_at_ms: days
            .last()
            .expect("a provider interval covers at least one day")
            .caught_up_at_ms,
        slices,
        nameless_included: days.iter().all(|day| day.nameless_included),
    }
}

pub(super) struct ProviderInputs {
    request: MultiplierHoursRequest,
    shared: Arc<ProviderReplies>,
}

#[derive(Default)]
struct ProviderReplies {
    replies: Vec<MultiplierHoursReply>,
    missing: Vec<String>,
    collecting: bool,
}

pub(super) enum Batch {
    Local,
    Pinned(BTreeMap<(String, i64), ProviderInputs>),
}

impl Batch {
    #[cfg(test)]
    pub(super) fn from_weekly(
        replies: impl IntoIterator<Item = (MultiplierHoursRequest, Vec<(String, MultiplierHoursReply)>)>,
    ) -> Self {
        Self::pinned(replies.into_iter().map(|(request, remotes)| {
            let mut shared = ProviderReplies::default();
            for (id, reply) in remotes {
                if reply.validate_for(&request).is_err()
                    || reply.is_pending(request.interval_end_ms)
                {
                    shared.missing.push(format!("computer:{id}"));
                } else {
                    shared.replies.push(reply);
                }
            }
            ProviderInputs {
                request,
                shared: Arc::new(shared),
            }
        }))
    }

    fn pinned(inputs: impl IntoIterator<Item = ProviderInputs>) -> Self {
        Self::Pinned(
            inputs
                .into_iter()
                .map(|input| {
                    let request = &input.request;
                    ((request.provider.clone(), request.interval_end_ms), input)
                })
                .collect(),
        )
    }

    fn transient(requests: Vec<MultiplierHoursRequest>) -> Self {
        let shared = Arc::new(ProviderReplies {
            missing: vec!["computer:discovery".into()],
            ..ProviderReplies::default()
        });
        Self::pinned(requests.into_iter().map(|request| ProviderInputs {
            request,
            shared: Arc::clone(&shared),
        }))
    }

    pub(super) fn inputs(
        &self,
        request: Option<&MultiplierHoursRequest>,
        mode: DayMode,
    ) -> Result<(&[MultiplierHoursReply], &[String]), DayError> {
        let (Self::Pinned(inputs), Some(request)) = (self, request) else {
            return Ok((&[], &[]));
        };
        let Some(input) = inputs
            .get(&(request.provider.clone(), request.interval_end_ms))
            .filter(|input| {
                let pinned = &input.request;
                pinned.snapshot_at_ms == request.snapshot_at_ms
                    && pinned.interval_start_ms == request.interval_start_ms
                    && request
                        .cuts_ms
                        .iter()
                        .all(|cut| pinned.cuts_ms.contains(cut))
            })
        else {
            return Err((
                "provider_day_changed".into(),
                format!(
                    "{} needs new fleet inputs after recapturing the provider day",
                    request.provider
                ),
            )
                .into());
        };
        let ProviderReplies {
            replies,
            missing,
            collecting,
        } = input.shared.as_ref();
        if *collecting {
            return Err(collecting_days());
        }
        super::wait_for_sources(
            missing,
            request.snapshot_at_ms,
            mode,
            request.interval_end_ms,
        )?;
        Ok((replies, missing))
    }
}
