use std::collections::{BTreeMap, BTreeSet};

use astrocyte_core::fleet_runs::{Computer, Reason, RosterComputer, Unavailable};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub(super) struct DiscoveryReply {
    #[serde(rename = "version")]
    _version: String,
    computers: Vec<DiscoveredComputer>,
}

#[derive(Debug, Deserialize)]
struct DiscoveredComputer {
    box_id: Option<String>,
    fingerprint: String,
    name: Option<String>,
    reachable: bool,
    modules: BTreeSet<String>,
    /// False when Connected Devices hasn't learned the computer's modules yet.
    /// Versions before this member leave `modules` empty then.
    #[serde(default = "yes")]
    modules_known: bool,
    away_since_ms: Option<String>,
}

fn yes() -> bool {
    true
}

/// Whether a computer lets others read its spending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Sharing {
    Yes,
    No,
    /// Nobody could look yet, for example right after a start. Its figures may be
    /// missing, so it must not count as a computer that has none.
    Unknown,
}

#[derive(Debug)]
pub(crate) struct Remote {
    pub(crate) fingerprint: String,
    name: Option<String>,
    reachable: bool,
    sharing: Sharing,
    away_since_ms: Option<i64>,
}

impl Remote {
    pub(crate) fn unavailable(&self) -> Option<Unavailable> {
        if self.sharing == Sharing::No {
            Some(Unavailable::new(Reason::NotShared))
        } else if !self.reachable {
            Some(self.with_reason(Reason::Offline))
        } else {
            None
        }
    }

    /// Whether a refusal because the share is off proves nothing. While the
    /// computer's modules aren't known, Connected Devices refuses in the same way.
    pub(super) fn sharing_is_unknown(&self) -> bool {
        self.sharing == Sharing::Unknown
    }

    pub(super) fn with_reason(&self, reason: Reason) -> Unavailable {
        Unavailable {
            reason,
            away_since_ms: if reason == Reason::Offline {
                self.away_since_ms
            } else {
                None
            },
        }
    }
}

#[derive(Debug)]
pub(crate) struct Roster {
    pub(crate) computers: BTreeMap<String, Remote>,
}

impl Roster {
    pub(super) fn decode(reply: DiscoveryReply) -> Option<Self> {
        let mut computers = BTreeMap::new();
        let mut fingerprints = BTreeSet::new();
        for peer in reply.computers {
            let away_since_ms = match peer.away_since_ms {
                Some(ms) => Some(ms.parse().ok()?),
                None => None,
            };
            // Until Callosum binds a box ID, the peer has no identity that can
            // appear in a fleet reply or be kept in a Runs cursor.
            let Some(id) = peer.box_id else { continue };
            if id.is_empty()
                || peer.fingerprint.is_empty()
                || !fingerprints.insert(peer.fingerprint.clone())
                || computers.contains_key(&id)
            {
                return None;
            }
            computers.insert(
                id,
                Remote {
                    fingerprint: peer.fingerprint,
                    name: peer.name,
                    reachable: peer.reachable,
                    sharing: if peer.modules.contains("astrocyte") {
                        Sharing::Yes
                    } else if peer.modules_known && !peer.modules.is_empty() {
                        Sharing::No
                    } else {
                        Sharing::Unknown
                    },
                    away_since_ms,
                },
            );
        }
        Some(Self { computers })
    }

    pub(crate) fn unavailable(&self, id: &str) -> Option<Unavailable> {
        self.computers.get(id).map_or_else(
            || Some(Unavailable::new(Reason::NotShared)),
            Remote::unavailable,
        )
    }

    pub(super) fn runs_roster(&self) -> impl Iterator<Item = RosterComputer> + '_ {
        self.computers.iter().map(|(id, remote)| RosterComputer {
            computer: id.clone(),
            name: remote.name.clone(),
            unavailable: remote.unavailable(),
        })
    }

    pub(super) fn others<'a>(&'a self, local: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.computers
            .keys()
            .map(String::as_str)
            .filter(move |id| *id != local)
    }

    pub(super) fn entries<'a>(
        &'a self,
        local: &'a str,
        mut unavailable: impl FnMut(&str) -> Option<Unavailable> + 'a,
    ) -> impl Iterator<Item = Computer> + 'a {
        std::iter::once(local)
            .chain(self.others(local))
            .map(move |id| {
                let unavailable = if id == local { None } else { unavailable(id) };
                Computer {
                    computer: id.into(),
                    name: self
                        .computers
                        .get(id)
                        .and_then(|remote| remote.name.clone()),
                    included: unavailable.is_none(),
                    unavailable,
                    revision: None,
                }
            })
    }
}
