//! One fleet input batch for a refresher tick or a recompute and its retry.

use std::{
    collections::BTreeMap,
    sync::{atomic::AtomicBool, Once},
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

use super::{DayError, DayMode};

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
        runtime.block_on(async {
            tokio::select! {
                biased;
                () = crate::quota_events::stopped(stop) => Ok(Batch::Local),
                batch = self.fetch_batch(state, requests) => batch,
            }
        })
    }

    async fn fetch_batch(
        &self,
        state: &SharedState,
        requests: Vec<MultiplierHoursRequest>,
    ) -> Result<Batch, DayError> {
        let roster = match state.fleet_client().discover(&self.access).await {
            Discovery::Roster(roster) => roster,
            Discovery::NoFleet => return Ok(Batch::Local),
            Discovery::Transient => return Ok(Batch::transient(requests)),
        };
        let parts = requests
            .iter()
            .map(|request| {
                let members = serde_json::to_value(request)
                    .map_err(|error| ("internal".into(), error.to_string()))?;
                share_read::encode(SharePart::MultiplierHours, members)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let jobs = roster
            .computers
            .keys()
            .filter(|id| **id != self.local)
            .map(|id| (id.clone(), parts.clone()))
            .collect();
        let peers = client::fetch::<MultiplierHoursReply>(&self.access, &roster, jobs).await;
        let mut inputs: Vec<_> = requests.into_iter().map(ProviderInputs::new).collect();
        for (box_id, remote) in peers {
            match remote {
                Ok(replies) if replies.len() == inputs.len() => {
                    for (input, reply) in inputs.iter_mut().zip(replies) {
                        if reply.validate_for(&input.request).is_err()
                            || reply.is_pending(input.request.interval_end_ms)
                        {
                            // Discard the whole partial interval, including any
                            // bad calls that would disqualify a login's hour.
                            input.missing.push(format!("computer:{box_id}"));
                        } else {
                            input.replies.push(reply);
                        }
                    }
                }
                // A day can be re-measured without answers from old builds or
                // computers that no longer share, including those off the roster.
                Err(failure)
                    if matches!(failure.reason(), Reason::NotShared | Reason::OlderBuild) => {}
                _ => {
                    for input in &mut inputs {
                        input.missing.push(format!("computer:{box_id}"));
                    }
                }
            }
        }
        Ok(Batch::pinned(inputs))
    }
}

pub(super) struct ProviderInputs {
    request: MultiplierHoursRequest,
    replies: Vec<MultiplierHoursReply>,
    missing: Vec<String>,
}

impl ProviderInputs {
    fn new(request: MultiplierHoursRequest) -> Self {
        Self {
            request,
            replies: Vec::new(),
            missing: Vec::new(),
        }
    }
}

pub(super) enum Batch {
    Local,
    Pinned(BTreeMap<(String, i64), ProviderInputs>),
}

impl Batch {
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
        Self::pinned(requests.into_iter().map(|request| {
            let mut input = ProviderInputs::new(request);
            input.missing.push("computer:discovery".into());
            input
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
        super::wait_for_sources(
            &input.missing,
            request.snapshot_at_ms,
            mode,
            request.interval_end_ms,
        )?;
        Ok((&input.replies, &input.missing))
    }
}
