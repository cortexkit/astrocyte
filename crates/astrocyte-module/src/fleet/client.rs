use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use astrocyte_core::fleet_runs::Reason;
use futures_util::future::join_all;
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use subc_client_rs::{CallError, OutcomeUnknownCause};
use subc_protocol::{ErrorBody, RouteTarget};
use tokio::{sync::Mutex, time::Instant};

use super::roster::{Remote, Roster};
use crate::{
    ops::OP_SHARE_READ,
    packed_share,
    peer_exchange::{self, PeerAccess},
};

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(1);
const ROSTER_TTL: Duration = Duration::from_secs(30);
pub(super) const COMPUTER_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug)]
pub(crate) enum Discovery {
    Roster(Arc<Roster>),
    NoFleet,
    /// Sharing is off, but the computer can still have paired devices.
    Disabled,
    Transient,
}

#[derive(Debug)]
pub(crate) enum Failure {
    Roster(Reason),
    Module(ErrorBody),
    Route(ErrorBody),
    Timeout,
    /// A connection or reply that could not be used, with what went wrong.
    Invalid(String),
}

impl Failure {
    pub(crate) fn reason(&self) -> Reason {
        match self {
            Self::Roster(reason) => *reason,
            Self::Timeout => Reason::Timeout,
            Self::Invalid(_) => Reason::Error,
            Self::Module(error) | Self::Route(error) => match error.code.as_str() {
                "fed_not_exposed" => Reason::NotShared,
                "fed_peer_away" | "unknown_module" => Reason::Offline,
                "fed_busy" => Reason::Busy,
                "unknown_method" => Reason::OlderBuild,
                "malformed"
                    if error.message.starts_with("share_part_unsupported")
                        // This version sends no member that its own reader
                        // refuses, so the peer is the older one.
                        || error
                            .message
                            .starts_with("share read params: unknown field `") =>
                {
                    Reason::OlderBuild
                }
                // Versions that don't separate CortexKit's own usage from other
                // usage refuse `where.origin` this way.
                "invalid_grouping" if error.message == "unknown grouping dimension 'origin'" => {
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
            Self::Invalid(error.to_string())
        }
    }

    /// Older Callosum builds permanently refuse callers outside their
    /// allowlist, and a computer without Connected Devices has no fleet.
    fn means_no_fleet(&self) -> bool {
        matches!(
            self,
            Self::Module(error) | Self::Route(error) if matches!(
                error.code.as_str(),
                "not_permitted" | "unknown_module" | "fed_not_authorized"
            )
        )
    }

    fn devices_off(&self) -> bool {
        // Only the supervisor can confirm a deliberate switch-off. An update
        // or restore can also disable the route, but supplies a reason.
        let Self::Route(error) = self else {
            return false;
        };
        error.code == "target_unavailable"
            && error.detail.as_ref().is_some_and(|detail| {
                detail["state"] == "disabled"
                    && detail["expected_back"] == false
                    && detail.get("reason").is_none()
            })
    }

    fn describe(&self) -> String {
        match self {
            Self::Roster(reason) => format!("roster reason {reason:?}"),
            Self::Module(error) => format!("module refused {}: {}", error.code, error.message),
            Self::Route(error) => format!("route refused {}: {}", error.code, error.message),
            Self::Timeout => "timed out".into(),
            Self::Invalid(detail) => format!("unusable reply or connection: {detail}"),
        }
    }
}

#[derive(Default)]
pub(crate) struct FleetClient {
    roster: Mutex<Option<(Instant, Arc<Roster>)>>,
    /// The last discovery failure logged, so a repeated failure logs once
    /// rather than on every fleet read.
    last_failure: std::sync::Mutex<Option<String>>,
    #[cfg(any(test, feature = "test-support"))]
    fixture: std::sync::Mutex<Option<std::path::PathBuf>>,
}

impl FleetClient {
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn set_fixture(&self, path: std::path::PathBuf) {
        *self.fixture.lock().unwrap() = Some(path);
    }

    #[cfg(test)]
    pub(super) fn expire_roster_for_test(&self) {
        let mut cached = self.roster.try_lock().unwrap();
        cached.as_mut().expect("a roster was cached").0 -= ROSTER_TTL;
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
            let previous = cached.take();
            let reply = exchange(
                access,
                "callosum".into(),
                "fleet-discovery",
                "callosum.remote_providers_read",
                vec![json!({})],
                Reply::Bare,
                deadline,
            )
            .await;
            match reply {
                Ok(mut replies) => match replies.pop().and_then(|reply| {
                    Roster::decode(
                        reply,
                        previous.as_ref().map(|(_, roster)| roster.as_ref()),
                        Instant::now(),
                    )
                }) {
                    Some(roster) => {
                        self.note_discovery(None);
                        let roster = Arc::new(roster);
                        *cached = Some((Instant::now() + ROSTER_TTL, Arc::clone(&roster)));
                        Discovery::Roster(roster)
                    }
                    None => {
                        self.note_discovery(Some("roster reply failed validation".into()));
                        Discovery::Transient
                    }
                },
                Err(failure) if failure.devices_off() => Discovery::Disabled,
                Err(failure) if failure.means_no_fleet() => {
                    self.note_discovery(Some(failure.describe()));
                    Discovery::NoFleet
                }
                Err(failure) => {
                    self.note_discovery(Some(failure.describe()));
                    Discovery::Transient
                }
            }
        })
        .await
        .unwrap_or_else(|_| {
            self.note_discovery(Some("timed out".into()));
            Discovery::Transient
        })
    }

    /// Log a discovery failure when it first appears or changes, and the
    /// recovery once, so a failing fleet read is diagnosable without a line
    /// per request.
    fn note_discovery(&self, failure: Option<String>) {
        let mut last = self
            .last_failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *last == failure {
            return;
        }
        match &failure {
            Some(detail) => {
                tracing::warn!(%detail, "fleet discovery through Connected Devices failed")
            }
            None => tracing::info!("fleet discovery through Connected Devices recovered"),
        }
        *last = failure;
    }
}

/// Each computer gets one window for connection, route open and all its parts.
/// A failed part discards the whole computer's batch.
pub(crate) async fn fetch<T: DeserializeOwned>(
    access: &PeerAccess,
    roster: &Roster,
    jobs: BTreeMap<String, Vec<Value>>,
) -> BTreeMap<String, Result<Vec<T>, Failure>> {
    fetch_with_budget(access, roster, jobs, COMPUTER_TIMEOUT).await
}

pub(crate) async fn fetch_with_budget<T: DeserializeOwned>(
    access: &PeerAccess,
    roster: &Roster,
    jobs: BTreeMap<String, Vec<Value>>,
    budget: Duration,
) -> BTreeMap<String, Result<Vec<T>, Failure>> {
    let deadline = Instant::now() + budget;
    fetch_parts(roster, jobs, deadline, |target, parts| {
        exchange(
            access,
            target,
            "fleet-spending",
            OP_SHARE_READ,
            parts,
            Reply::Enveloped,
            deadline,
        )
    })
    .await
}

/// Share one immutable batch across peers. Each exchange only copies the body
/// it is currently sending, and keeps only validated replies from earlier parts.
pub(super) async fn fetch_decoded<T>(
    access: &PeerAccess,
    roster: &Roster,
    computers: impl IntoIterator<Item = String>,
    bodies: &[Vec<u8>],
    deadline: Instant,
    decode: impl Fn(usize, Value) -> Result<T, Failure>,
) -> BTreeMap<String, Result<Vec<T>, Failure>> {
    let jobs = computers.into_iter().map(|id| (id, ()));
    fetch_decoded_jobs(
        access,
        roster,
        jobs,
        deadline,
        |()| bodies.iter().cloned(),
        decode,
    )
    .await
}

pub(super) async fn fetch_decoded_jobs<J, I, T>(
    access: &PeerAccess,
    roster: &Roster,
    jobs: impl IntoIterator<Item = (String, J)>,
    deadline: Instant,
    bodies: impl Fn(J) -> I,
    decode: impl Fn(usize, Value) -> Result<T, Failure>,
) -> BTreeMap<String, Result<Vec<T>, Failure>>
where
    I: ExactSizeIterator<Item = Vec<u8>>,
{
    let decode = &decode;
    fetch_parts(roster, jobs, deadline, |target, job| {
        exchange_parts(
            access,
            target,
            "fleet-spending",
            bodies(job),
            deadline,
            move |index, bytes| {
                if bytes.len() > crate::route_reply::BODY_LIMIT {
                    return Err(Failure::Invalid(
                        "share reply exceeds the frame limit".into(),
                    ));
                }
                let reply: Envelope<Value> =
                    serde_json::from_slice(bytes).map_err(invalid_reply)?;
                decode(index, reply.result)
            },
        )
    })
    .await
}

async fn fetch_parts<J, T, F: Future<Output = Result<Vec<T>, Failure>>>(
    roster: &Roster,
    jobs: impl IntoIterator<Item = (String, J)>,
    deadline: Instant,
    ask: impl Fn(String, J) -> F,
) -> BTreeMap<String, Result<Vec<T>, Failure>> {
    let ask = &ask;
    join_all(jobs.into_iter().map(|(id, parts)| async move {
        let reply = match roster.unavailable(&id) {
            Some(unavailable) => Err(Failure::Roster(unavailable.reason)),
            None if Instant::now() >= deadline => Err(Failure::Timeout),
            None => {
                let target = format!("fed:{}:astrocyte", roster.computers[&id].fingerprint);
                ask(target, parts).await
            }
        };
        note_computer(&id, &reply);
        let reply = reply.map_err(|failure| {
            // A computer that isn't in the roster any more shares nothing.
            let unknown = roster
                .computers
                .get(&id)
                .is_some_and(Remote::sharing_is_unknown);
            if unknown && failure.reason() == Reason::NotShared {
                Failure::Roster(Reason::Error)
            } else {
                failure
            }
        });
        (id, reply)
    }))
    .await
    .into_iter()
    .collect()
}

/// The last share-read failure logged per computer, so a computer that keeps
/// failing logs once per distinct cause rather than on every fleet read.
static LAST_COMPUTER_FAILURE: std::sync::Mutex<BTreeMap<String, String>> =
    std::sync::Mutex::new(BTreeMap::new());

/// Log why a computer's figures were left out when the cause first appears or
/// changes, and its recovery once. A reason such as `error` alone does not say
/// whether the relay refused or the reply did not decode.
fn note_computer<T>(computer: &str, reply: &Result<T, Failure>) {
    let failure = match reply {
        // A roster reason is already the whole story, and Connected Devices
        // reports it.
        Err(Failure::Roster(_)) => return,
        Err(failure) => Some(failure.describe()),
        Ok(_) => None,
    };
    let mut last = LAST_COMPUTER_FAILURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match failure {
        Some(detail) if last.get(computer) != Some(&detail) => {
            tracing::warn!(computer, %detail, "fleet share read failed");
            last.insert(computer.to_owned(), detail);
        }
        None if last.remove(computer).is_some() => {
            tracing::info!(computer, "fleet share read recovered");
        }
        _ => {}
    }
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

/// How a reply body carries its answer. Connected Devices answers with the
/// body itself (its `remote-providers-v1` and `identity-read-v1` samples);
/// a Spending Tracker answers inside `{"result": ...}`.
#[derive(Clone, Copy)]
enum Reply {
    Bare,
    Enveloped,
}

async fn exchange<T: DeserializeOwned>(
    access: &PeerAccess,
    module_id: String,
    session: &str,
    method: &str,
    parts: Vec<Value>,
    shape: Reply,
    deadline: Instant,
) -> Result<Vec<T>, Failure> {
    let packed: Vec<_> = parts
        .iter()
        .map(|params| method == OP_SHARE_READ && packed_share::requested(params))
        .collect();
    let bodies = parts.into_iter().map(|params| {
        json!({"method": method, "params": params})
            .to_string()
            .into_bytes()
    });
    exchange_parts(
        access,
        module_id,
        session,
        bodies,
        deadline,
        |index, bytes| {
            if packed[index] {
                if bytes.len() > crate::route_reply::BODY_LIMIT {
                    return Err(Failure::Invalid(
                        "share reply exceeds the frame limit".into(),
                    ));
                }
                let reply: Envelope<Value> =
                    serde_json::from_slice(bytes).map_err(invalid_reply)?;
                return unpack_reply(reply.result);
            }
            match shape {
                Reply::Bare => serde_json::from_slice(bytes),
                Reply::Enveloped => {
                    serde_json::from_slice::<Envelope<T>>(bytes).map(|reply| reply.result)
                }
            }
            .map_err(invalid_reply)
        },
    )
    .await
}

fn invalid_reply(error: serde_json::Error) -> Failure {
    Failure::Invalid(format!("reply did not decode: {error}"))
}

pub(super) fn unpack_reply<T: DeserializeOwned>(reply: Value) -> Result<T, Failure> {
    packed_share::unpack(reply).map_err(invalid_reply)
}

async fn exchange_parts<T>(
    access: &PeerAccess,
    module_id: String,
    session: &str,
    bodies: impl ExactSizeIterator<Item = Vec<u8>>,
    deadline: Instant,
    decode: impl Fn(usize, &[u8]) -> Result<T, Failure>,
) -> Result<Vec<T>, Failure> {
    tokio::time::timeout_at(deadline, async {
        let consumer = access
            .connect(remaining(deadline)?)
            .await
            .map_err(|message| {
                if message == "daemon connection timeout" {
                    Failure::Timeout
                } else {
                    Failure::Invalid(message.into())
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
        let mut replies = Vec::with_capacity(bodies.len());
        for (index, body) in bodies.enumerate() {
            let bytes = consumer
                .request(&route, body, peer_exchange::options(remaining(deadline)?))
                .await
                .map_err(Failure::from_call)?;
            let reply = decode(index, &bytes)?;
            remaining(deadline)?;
            replies.push(reply);
        }
        Ok(replies)
    })
    .await
    .unwrap_or(Err(Failure::Timeout))
}

#[test]
fn fleet_discovery_only_the_supervisor_can_confirm_devices_off() {
    let off = json!({"state":"disabled", "expected_back":false});
    let error = |detail| ErrorBody::new("target_unavailable", "disabled").with_detail(detail);
    assert!(Failure::Route(error(off.clone())).devices_off());
    assert!(Failure::Route(error(json!({
        "state":"disabled", "expected_back":false, "causes":[]
    })))
    .devices_off());
    assert!(!Failure::Module(error(off.clone())).devices_off());
    assert!(!Failure::Route(ErrorBody::new("other", "disabled").with_detail(off)).devices_off());
    assert!(!Failure::Route(ErrorBody::new("target_unavailable", "disabled")).devices_off());
    for detail in [
        json!({"state":"starting", "expected_back":false}),
        json!({"state":"failed", "expected_back":false}),
        json!({"state":"disabled", "expected_back":true}),
        json!({"state":"disabled", "expected_back":true, "reason":"updating"}),
        json!({"state":"disabled", "expected_back":false, "reason":"restoring"}),
        json!({"state":"disabled", "expected_back":false, "reason":null}),
        json!({"state":"disabled", "expected_back":"false"}),
        json!({"state":"disabled"}),
        json!({"expected_back":false}),
    ] {
        assert!(
            !Failure::Route(error(detail.clone())).devices_off(),
            "{detail}"
        );
    }
}
