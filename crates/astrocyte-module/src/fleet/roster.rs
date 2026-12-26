use std::collections::{BTreeMap, BTreeSet};

use astrocyte_core::fleet_runs::{Computer, Reason, RosterComputer, Unavailable};
use serde::Deserialize;
use tokio::time::Instant;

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
    modules_known: Option<bool>,
    away_since_ms: Option<String>,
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
    /// First reachable, empty listing from a Connected Devices version that
    /// doesn't distinguish an unknown list from a known empty one.
    empty_since: Option<Instant>,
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
    pub(super) fn decode(
        reply: DiscoveryReply,
        previous: Option<&Self>,
        now: Instant,
    ) -> Option<Self> {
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
            // Connected Devices 0.1.0 also returns an empty list just after
            // connecting. Require a second fresh observation two minutes later.
            // An explicit unknown, an offline observation or a different peer
            // breaks that sequence. Never age an explicit unknown into a fact.
            let empty_since = (peer.reachable
                && peer.modules.is_empty()
                && peer.modules_known.is_none())
            .then(|| {
                previous
                    .and_then(|roster| roster.computers.get(&id))
                    .filter(|old| old.fingerprint == peer.fingerprint)
                    .and_then(|old| old.empty_since)
                    .unwrap_or(now)
            });
            let sharing = if peer.modules.contains("astrocyte") {
                Sharing::Yes
            } else if peer.modules_known.unwrap_or(!peer.modules.is_empty())
                || empty_since.is_some_and(|first| now.duration_since(first).as_secs() >= 120)
            {
                Sharing::No
            } else {
                Sharing::Unknown
            };
            computers.insert(
                id,
                Remote {
                    fingerprint: peer.fingerprint,
                    name: peer.name,
                    reachable: peer.reachable,
                    sharing,
                    empty_since,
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn fleet_empty_roster_distinguishes_startup_from_a_computer_sharing_nothing() {
        let start = Instant::now();
        let read = |previous: Option<&Roster>,
                    seconds,
                    reachable,
                    known: Option<bool>,
                    fingerprint: &str| {
            let mut row = json!({"box_id":"peer","fingerprint":fingerprint,"reachable":reachable,"modules":[]});
            if let Some(flag) = known {
                row["modules_known"] = json!(flag);
            }
            let reply = serde_json::from_value(json!({"version":"1","computers":[row]})).unwrap();
            Roster::decode(reply, previous, start + Duration::from_secs(seconds)).unwrap()
        };
        let initial = read(None, 0, true, None, "a");
        assert!(initial.computers["peer"].sharing_is_unknown());
        let second = read(Some(&initial), 119, true, None, "a");
        assert!(second.computers["peer"].sharing_is_unknown());
        let known = read(Some(&second), 120, true, None, "a");
        assert_eq!(known.unavailable("peer").unwrap().reason, Reason::NotShared);
        for interrupted in [
            read(Some(&known), 121, false, None, "a"),
            read(Some(&known), 121, true, None, "b"),
            read(Some(&known), 121, true, Some(false), "a"),
        ] {
            assert!(interrupted.computers["peer"].sharing_is_unknown());
            let again = read(Some(&interrupted), 250, true, None, "a");
            assert!(again.computers["peer"].sharing_is_unknown());
        }
        let stated = read(None, 0, true, Some(true), "a");
        assert_eq!(
            stated.unavailable("peer").unwrap().reason,
            Reason::NotShared
        );
    }
}
