use serde::{Deserialize, Serialize};

use super::{store::LimitKey, Hold, MatchedSpend, RequestTerms};

/// Zero identifies a placement written before incarnations were recorded.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementId {
    pub request_id: String,
    pub hold_id: String,
    pub incarnation: i64,
}

impl PlacementId {
    pub(super) fn is_valid(&self) -> bool {
        !self.request_id.is_empty() && !self.hold_id.is_empty() && self.incarnation >= 0
    }
}

/// A damaged optional field must not become an absent legacy field on a later save.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum SavedField<T> {
    #[default]
    Absent,
    Valid(T),
    Damaged,
}

impl<T> SavedField<T> {
    pub fn is_absent(&self) -> bool {
        matches!(self, Self::Absent)
    }

    pub fn is_damaged(&self) -> bool {
        matches!(self, Self::Damaged)
    }

    pub fn as_ref(&self) -> Option<&T> {
        match self {
            Self::Valid(value) => Some(value),
            Self::Absent | Self::Damaged => None,
        }
    }

    pub fn as_mut(&mut self) -> Option<&mut T> {
        match self {
            Self::Valid(value) => Some(value),
            Self::Absent | Self::Damaged => None,
        }
    }
}

pub(super) trait CheckSaved {
    fn is_valid(&self) -> bool;
}

impl<'de, T: serde::de::DeserializeOwned + CheckSaved> Deserialize<'de> for SavedField<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        Ok(match serde_json::from_value::<T>(value) {
            Ok(value) if value.is_valid() => Self::Valid(value),
            _ => Self::Damaged,
        })
    }
}

impl<T: Serialize> Serialize for SavedField<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.as_ref().serialize(serializer)
    }
}

/// AI Model Routing. It places a hold for a run that a runner then takes, so the
/// module that asked is never the runner there.
pub const ROUTING_MODULE: &str = "striatum";

pub fn valid_run_id(id: &str) -> bool {
    !id.is_empty() && id.chars().count() <= 512 && !id.chars().any(char::is_control)
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum RunSpender {
    Broca,
    ThalamusHarness,
}

impl RunSpender {
    pub fn from_module(module: &str) -> Option<Self> {
        match module {
            "broca" => Some(Self::Broca),
            "thalamus-harness" => Some(Self::ThalamusHarness),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Broca => "broca",
            Self::ThalamusHarness => "thalamus-harness",
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunIdentity {
    pub runner: RunSpender,
    pub run_id: String,
}

impl CheckSaved for RunIdentity {
    fn is_valid(&self) -> bool {
        valid_run_id(&self.run_id)
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PredecessorSummary {
    #[default]
    None,
    One(RunIdentity),
    Shared,
    LostSuccessor,
}

impl PredecessorSummary {
    pub(super) fn is_empty(&self) -> bool {
        matches!(self, Self::None)
    }

    pub fn excludes(&self, run: &RunIdentity) -> bool {
        match self {
            Self::None => false,
            Self::One(prior) => prior != run,
            Self::Shared | Self::LostSuccessor => true,
        }
    }

    pub(super) fn read(value: Option<&str>) -> Self {
        match value.map(serde_json::from_str) {
            None => Self::None,
            Some(Ok(Self::One(run))) if run.is_valid() => Self::One(run),
            Some(Ok(Self::None)) => Self::None,
            Some(Ok(Self::LostSuccessor)) => Self::LostSuccessor,
            _ => Self::Shared,
        }
    }

    pub(super) fn with_bindings<'a>(
        mut self,
        bindings: impl Iterator<Item = &'a SavedField<RunBinding>>,
    ) -> Self {
        for binding in bindings {
            match (&self, binding) {
                (Self::Shared | Self::LostSuccessor, _) => break,
                (_, SavedField::Damaged) => self = Self::Shared,
                (Self::None, SavedField::Valid(binding)) => self = Self::One(binding.run.clone()),
                (Self::One(run), SavedField::Valid(binding)) if run != &binding.run => {
                    self = Self::Shared;
                }
                _ => {}
            }
        }
        self
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementKind {
    Model,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementTerms {
    pub kind: PlacementKind,
    pub spender_module: String,
    pub strict: bool,
}

impl CheckSaved for PlacementTerms {
    fn is_valid(&self) -> bool {
        !self.spender_module.is_empty()
            && !self.spender_module.chars().any(char::is_control)
            && (!self.strict || self.spender_module == ROUTING_MODULE)
    }
}

impl RequestTerms {
    pub fn is_strict_placement(&self) -> bool {
        self.placement.as_ref().is_some_and(|terms| terms.strict)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunBinding {
    pub run: RunIdentity,
    pub newest_priced_ms: Option<i64>,
    pub limit: LimitKey,
    pub counted_nanos: u64,
    pub resets_at_ms: i64,
    pub ordinal: u64,
}

impl CheckSaved for RunBinding {
    fn is_valid(&self) -> bool {
        self.run.is_valid()
            && self.ordinal > 0
            && self.limit.is_valid()
            && self.resets_at_ms > self.limit.period_start_ms
    }
}

impl Hold {
    /// Keep a later estimate until a settling step price is strictly newer than
    /// both its grant and the call that admission already knew about.
    /// The caller applies this difference only to a projected open reservation.
    pub fn run_reservation_extra(
        &self,
        matched: MatchedSpend,
        proposed_nanos: i128,
        last_ordinal: u64,
    ) -> Result<i128, String> {
        let strict = self.reservation_with(matched, proposed_nanos, |increment| {
            self.terms(&increment.request_id)
                .and_then(|terms| terms.run_binding.as_ref())
                .is_some_and(|binding| {
                    binding.ordinal > last_ordinal
                        && matched.newest_priced_ms.is_none_or(|priced| {
                            priced <= increment.granted_at_ms
                                || binding.newest_priced_ms.is_some_and(|at| priced <= at)
                        })
                })
        })?;
        strict
            .checked_sub(self.reservation_after(matched, proposed_nanos)?)
            .ok_or_else(super::overflow)
    }

    pub fn last_run_ordinal(&self) -> u64 {
        self.request_terms
            .values()
            .filter_map(|terms| terms.run_binding.as_ref().map(|binding| binding.ordinal))
            .max()
            .unwrap_or_default()
    }

    /// Older holds under this request ID can rule out run attribution, but
    /// only bindings on the represented hold establish membership.
    pub fn binds_run(&self, run: &RunIdentity) -> bool {
        self.request_terms.values().any(|terms| {
            terms
                .run_binding
                .as_ref()
                .is_some_and(|binding| &binding.run == run)
        })
    }

    pub fn has_run_binding(&self) -> bool {
        self.request_terms
            .values()
            .any(|terms| terms.run_binding.as_ref().is_some())
    }

    pub fn placed_by_routing(&self) -> bool {
        self.placement_terms()
            .and_then(|terms| terms.placement.as_ref())
            .is_some_and(|terms| terms.spender_module == ROUTING_MODULE)
    }

    /// Whether a step was ever added to what the placement reserved.
    pub fn was_extended(&self) -> bool {
        self.increments.len() > 1
    }

    pub fn placement_id(&self) -> PlacementId {
        PlacementId {
            request_id: self.request_id.clone(),
            hold_id: self.hold_id.clone(),
            incarnation: self.incarnation,
        }
    }

    pub fn incarnation(&self) -> i64 {
        self.incarnation
    }

    pub fn predecessor_summary(&self) -> &PredecessorSummary {
        &self.predecessor_summary
    }

    pub fn excludes_run(&self, run: &RunIdentity) -> bool {
        self.attribution_summary().excludes(run)
    }

    pub(super) fn attribution_summary(&self) -> PredecessorSummary {
        self.predecessor_summary
            .clone()
            .with_bindings(self.request_terms.values().map(|terms| &terms.run_binding))
    }
}
