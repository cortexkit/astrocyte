use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::super::{placement::CheckSaved, PlacementId, RequestTerms, RunIdentity, SavedField};

/// Saved placement and run evidence for the card. The participants may change
/// as the run joins more placements, without changing the consent question
/// already sent to Approvals.
#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CardProof {
    #[serde(default, skip_serializing_if = "SavedField::is_absent")]
    pub request_terms: SavedField<RequestTerms>,
    #[serde(default, skip_serializing_if = "SavedField::is_absent")]
    pub target: SavedField<CardTarget>,
    #[serde(default, skip_serializing_if = "SavedField::is_absent")]
    pub run_mark: SavedField<RunMark>,
    #[serde(default, skip_serializing_if = "SavedField::is_absent")]
    pub first_use: SavedField<FirstUse>,
    #[serde(default, skip_serializing_if = "SavedField::is_absent")]
    pub participants: SavedField<Vec<CardParticipant>>,
}

impl CheckSaved for CardProof {
    fn is_valid(&self) -> bool {
        // Keep a readable field even if one of its neighbors is damaged.
        true
    }
}

impl CheckSaved for RequestTerms {
    fn is_valid(&self) -> bool {
        // Request terms also reserve spend. Damage to placement proof does not
        // discard the original estimate, coverage or media fields.
        true
    }
}

impl CardProof {
    pub fn highest_incarnation(&self) -> i64 {
        let target = self.target.as_ref().map(CardTarget::incarnation);
        let participants = self.participants.as_ref().into_iter().flatten();
        target
            .into_iter()
            .chain(participants.map(|entry| entry.placement.incarnation))
            .max()
            .unwrap_or(0)
    }

    pub fn is_damaged(&self) -> bool {
        self.target.is_damaged()
            || self.run_mark.is_damaged()
            || self.first_use.is_damaged()
            || self.participants.is_damaged()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CardTarget {
    Existing {
        placement: PlacementId,
        released_at_ms: Option<i64>,
    },
    New {
        highest_issued_incarnation: i64,
    },
}

impl CardTarget {
    fn incarnation(&self) -> i64 {
        match self {
            Self::Existing { placement, .. } => placement.incarnation,
            Self::New {
                highest_issued_incarnation,
            } => *highest_issued_incarnation,
        }
    }
}

impl CheckSaved for CardTarget {
    fn is_valid(&self) -> bool {
        match self {
            Self::Existing { placement, .. } => placement.is_valid(),
            Self::New {
                highest_issued_incarnation,
            } => *highest_issued_incarnation >= 0,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunMark {
    pub run: RunIdentity,
    pub computer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resets_at_ms: Option<i64>,
}

impl CheckSaved for RunMark {
    fn is_valid(&self) -> bool {
        self.run.is_valid()
            && !self.computer.is_empty()
            && self.resets_at_ms.is_none_or(|reset| reset >= 0)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FirstUse {
    pub used_at_ms: i64,
}

impl CheckSaved for FirstUse {
    fn is_valid(&self) -> bool {
        // The wall clock can move back between filing and first use.
        true
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CardParticipant {
    pub placement: PlacementId,
    pub last_ordinal: u64,
    pub join: Option<ParticipantJoin>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ParticipantJoin {
    pub joined_at_ms: i64,
    pub deduction_nanos: Option<u64>,
}

impl CheckSaved for Vec<CardParticipant> {
    fn is_valid(&self) -> bool {
        let mut placements = BTreeSet::new();
        self.iter().all(|entry| {
            entry.placement.is_valid()
                && (entry.join.is_none() || entry.last_ordinal == 0)
                && placements.insert(&entry.placement)
        })
    }
}
