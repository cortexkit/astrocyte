use std::{collections::BTreeMap, sync::Arc, time::Duration};

use astrocyte_core::fleet_runs::Reason;
use futures_util::future::join_all;
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use subc_client_rs::{CallError, OutcomeUnknownCause};
use subc_protocol::{ErrorBody, RouteTarget};
use tokio::{sync::Mutex, time::Instant};

use super::roster::Roster;
use crate::{
    ops::OP_SHARE_READ,
    peer_exchange::{self, PeerAccess},
};

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(1);
const ROSTER_TTL: Duration = Duration::from_secs(30);
const COMPUTER_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug)]
pub(crate) enum Discovery {
    Roster(Arc<Roster>),
    NoFleet,
    Transient,
}

#[derive(Debug)]
pub(crate) enum Failure {
    Roster(Reason),
    Module(ErrorBody),
    Route(ErrorBody),
    Timeout,
    Invalid,
}

impl Failure {
    pub(crate) fn reason(&self) -> Reason {
        match self {
            Self::Roster(reason) => *reason,
            Self::Timeout => Reason::Timeout,
            Self::Invalid => Reason::Error,
            Self::Module(error) | Self::Route(error) => match error.code.as_str() {
                "fed_not_exposed" => Reason::NotShared,
                "fed_peer_away" | "unknown_module" => Reason::Offline,
                "fed_busy" => Reason::Busy,
                "unknown_method" => Reason::OlderBuild,
                "malformed" if error.message.starts_with("share_part_unsupported") => {
                    Reason::OlderBuild
                }
                _ => Reason::Error,
            },
        }
    }

    fn from_call(error: CallError) -> Self {
        if let CallError::Module(error) = error {
            Self::Module(error)
        } else if let Some(refusal) = error.route_open_refusal() {
            Self::Route(refusal.clone())
        } else if error.outcome_cause() == Some(OutcomeUnknownCause::Deadline) {
            Self::Timeout
        } else {
            Self::Invalid
        }
    }
}

#[derive(Default)]
pub(crate) struct FleetClient {
    roster: Mutex<Option<(Instant, Arc<Roster>)>>,
    #[cfg(any(test, feature = "test-support"))]
    fixture: std::sync::Mutex<Option<std::path::PathBuf>>,
}

impl FleetClient {
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn set_fixture(&self, path: std::path::PathBuf) {
        *self.fixture.lock().unwrap() = Some(path);
    }

    pub(crate) fn access(&self, state: &crate::state::SharedState) -> Option<PeerAccess> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(path) = self.fixture.lock().unwrap().clone() {
            return Some(PeerAccess::Fixture(path));
        }
        state.peer_access()
    }

    pub(crate) async fn discover(&self, access: &PeerAccess) -> Discovery {
        let deadline = Instant::now() + DISCOVERY_TIMEOUT;
        tokio::time::timeout_at(deadline, async {
            // Only discovery is coalesced. No cache guard survives into a
            // share call, local snapshot, or merge.
            let mut cached = self.roster.lock().await;
            if let Some((expires, roster)) = &*cached {
                if Instant::now() < *expires {
                    return Discovery::Roster(Arc::clone(roster));
                }
            }
            *cached = None;
            let reply = exchange(
                access,
                "callosum".into(),
                "fleet-discovery",
                "callosum.remote_providers_read",
                vec![json!({})],
                deadline,
            )
            .await;
            match reply {
                Ok(mut replies) => match replies.pop().and_then(Roster::decode) {
                    Some(roster) => {
                        let roster = Arc::new(roster);
                        *cached = Some((Instant::now() + ROSTER_TTL, Arc::clone(&roster)));
                        Discovery::Roster(roster)
                    }
                    None => Discovery::Transient,
                },
                Err(Failure::Module(error) | Failure::Route(error))
                    if matches!(
                        error.code.as_str(),
                        "not_permitted" | "unknown_module" | "fed_not_authorized"
                    ) =>
                {
                    // Older Callosum builds permanently refuse callers outside their allowlist.
                    Discovery::NoFleet
                }
                Err(_) => Discovery::Transient,
            }
        })
        .await
        .unwrap_or(Discovery::Transient)
    }
}

/// Each computer gets one window for connection, route open and all its parts.
/// A failed part discards the whole computer's batch.
pub(crate) async fn fetch<T: DeserializeOwned>(
    access: &PeerAccess,
    roster: &Roster,
    jobs: BTreeMap<String, Vec<Value>>,
) -> BTreeMap<String, Result<Vec<T>, Failure>> {
    let deadline = Instant::now() + COMPUTER_TIMEOUT;
    join_all(jobs.into_iter().map(|(id, parts)| async move {
        let reply = match roster.unavailable(&id) {
            Some(unavailable) => Err(Failure::Roster(unavailable.reason)),
            None => {
                let target = format!("fed:{}:astrocyte", roster.computers[&id].fingerprint);
                exchange(
                    access,
                    target,
                    "fleet-spending",
                    OP_SHARE_READ,
                    parts,
                    deadline,
                )
                .await
            }
        };
        (id, reply)
    }))
    .await
    .into_iter()
    .collect()
}

fn remaining(deadline: Instant) -> Result<Duration, Failure> {
    let now = Instant::now();
    if now >= deadline {
        Err(Failure::Timeout)
    } else {
        Ok(deadline - now)
    }
}

#[derive(Deserialize)]
struct Envelope<T> {
    result: T,
}

async fn exchange<T: DeserializeOwned>(
    access: &PeerAccess,
    module_id: String,
    session: &str,
    method: &str,
    parts: Vec<Value>,
    deadline: Instant,
) -> Result<Vec<T>, Failure> {
    tokio::time::timeout_at(deadline, async {
        let consumer = access
            .connect(remaining(deadline)?)
            .await
            .map_err(|message| {
                if message == "daemon connection timeout" {
                    Failure::Timeout
                } else {
                    Failure::Invalid
                }
            })?;
        let route = peer_exchange::open_route(
            &consumer,
            RouteTarget::ManagementSurface { module_id },
            session,
            peer_exchange::options(remaining(deadline)?),
        )
        .await
        .map_err(Failure::from_call)?;
        let mut replies = Vec::with_capacity(parts.len());
        for params in parts {
            let body = json!({"method": method, "params": params})
                .to_string()
                .into_bytes();
            let bytes = consumer
                .request(&route, body, peer_exchange::options(remaining(deadline)?))
                .await
                .map_err(Failure::from_call)?;
            let reply: Envelope<T> =
                serde_json::from_slice(&bytes).map_err(|_| Failure::Invalid)?;
            remaining(deadline)?;
            replies.push(reply.result);
        }
        Ok(replies)
    })
    .await
    .unwrap_or(Err(Failure::Timeout))
}
