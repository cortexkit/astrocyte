use astrocyte_core::budget_holds::{store::CardContext, RequestTerms};
use cortexkit_role_budget::{Mode, Period, Scope, SpendLimit};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;

use super::{
    saved_limit_amount, Covers, MediaPeriod, MediaScope, RuleStatus, Value, WireRule, MAX_NANOS,
};

const INVALID_AMOUNTS: &str = "Saved budget card has a limit without its amounts.";
const INVALID_LIMIT: &str = "Saved budget card has an invalid limit.";

pub(in crate::state::budget) struct SavedMedia {
    pub terms: RequestTerms,
    pub rule_id: Option<String>,
    pub rule: Option<WireRule>,
    pub crossed_media: Vec<SavedAllowance>,
    pub crossed_ordinary: Vec<SavedOrdinary>,
}

impl SavedMedia {
    pub(in crate::state::budget) fn read(context: &CardContext) -> Result<Self, &'static str> {
        let crossed_media = context
            .crossed_media
            .iter()
            .map(SavedAllowance::read)
            .collect::<Result<Vec<_>, _>>()?;
        let crossed_ordinary = context
            .crossed_ordinary
            .iter()
            .map(SavedOrdinary::read)
            .collect::<Result<Vec<_>, _>>()?;
        let rule = context
            .rule
            .as_ref()
            .map(WireRule::deserialize)
            .transpose()
            .map_err(|_| INVALID_LIMIT)?;
        if let Some(rule) = &rule {
            match rule.mode {
                Mode::Ask => {}
                Mode::Limit => {
                    if rule.limit_nanos.is_none_or(|nanos| nanos > MAX_NANOS)
                        || rule.spent_nanos.is_none_or(|nanos| nanos > MAX_NANOS)
                    {
                        return Err(INVALID_AMOUNTS);
                    }
                    if rule.period.is_none() {
                        return Err(INVALID_LIMIT);
                    }
                }
                _ => return Err(INVALID_LIMIT),
            }
        } else if crossed_ordinary.is_empty() {
            return Err("Saved budget card has no limit.");
        }
        Ok(Self {
            terms: context.terms.clone(),
            rule_id: context.rule_id.clone(),
            rule,
            crossed_media,
            crossed_ordinary,
        })
    }

    pub(in crate::state::budget) fn into_storage(self) -> CardContext {
        CardContext {
            terms: self.terms,
            rule_id: self.rule_id,
            rule: self.rule.map(|rule| json!(rule)),
            crossed_media: self.crossed_media.iter().map(|row| json!(row)).collect(),
            crossed_ordinary: self.crossed_ordinary.iter().map(|row| json!(row)).collect(),
        }
    }

    pub(in crate::state::budget) fn names_crossed(
        &self,
        allowances: &[SavedAllowance],
        limits: &[SavedOrdinary],
    ) -> bool {
        allowances.iter().all(|allowance| {
            self.crossed_media
                .iter()
                .any(|saved| saved.names(allowance))
        }) && limits
            .iter()
            .all(|limit| self.crossed_ordinary.iter().any(|saved| saved.names(limit)))
    }
}

fn check_amounts(row: &Value, members: &[&str]) -> Result<(), &'static str> {
    if members.iter().any(|member| {
        saved_limit_amount(row, member)
            .and_then(|amount| u64::try_from(amount).ok())
            .is_none_or(|amount| amount > MAX_NANOS)
    }) {
        return Err(INVALID_AMOUNTS);
    }
    Ok(())
}

// Old cards match a crossing only when both the key's presence and its value
// agree. A missing or null one-off start cannot match a configured timestamp.
fn present<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::deserialize(deserializer).map(Some)
}

#[derive(Deserialize, Serialize)]
pub(in crate::state::budget) struct SavedAllowance {
    pub rule_id: String,
    pub scope: MediaScope,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub id: Option<Option<String>>,
    pub covers: Covers,
    pub period: MediaPeriod,
    pub limit_nanos: u64,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    resets_at_ms: Option<Option<u64>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    since_ms: Option<Option<i64>>,
    pub remaining_nanos: u64,
}

#[derive(Deserialize, Serialize)]
pub(in crate::state::budget) struct SavedOrdinary {
    #[serde(flatten)]
    pub terms: OrdinaryTerms,
    pub spent_nanos: u64,
    // Keep the reservation for the internal pending verdict. The approval scope
    // shows only the counted total, and a refusal must not report stale holds.
    #[serde(skip_serializing_if = "Option::is_none")]
    held_nanos: Option<u64>,
    pub remaining_nanos: u64,
}

/// Terms that identify a limit independently of what has been spent against it.
/// A saved approval for an entire run compares these terms without reading the balance.
#[derive(Deserialize, Serialize, PartialEq, Eq)]
pub(in crate::state::budget) struct OrdinaryTerms {
    pub scope: Scope,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub id: Option<Option<String>>,
    pub period: Period,
    pub limit_nanos: u64,
    pub resets_at_ms: u64,
}

pub(in crate::state::budget) fn names_limit(named: &[Value], limit: &SpendLimit) -> bool {
    let terms = OrdinaryTerms::from(limit);
    named
        .iter()
        .any(|row| OrdinaryTerms::deserialize(row).is_ok_and(|saved| saved == terms))
}

impl SavedAllowance {
    fn read(value: &Value) -> Result<Self, &'static str> {
        check_amounts(value, &["limit_nanos", "remaining_nanos"])?;
        let row = Self::deserialize(value).map_err(|_| INVALID_LIMIT)?;
        if matches!(row.scope, MediaScope::Unknown(_))
            || matches!(row.period, MediaPeriod::Unknown(_))
            || matches!(row.covers, Covers::Unknown(_))
        {
            return Err(INVALID_LIMIT);
        }
        Ok(row)
    }

    fn names(&self, allowance: &Self) -> bool {
        self.rule_id == allowance.rule_id
            && self.scope == allowance.scope
            && self.id == allowance.id
            && self.covers == allowance.covers
            && self.period == allowance.period
            && self.limit_nanos == allowance.limit_nanos
            && self.resets_at_ms == allowance.resets_at_ms
            && self.since_ms == allowance.since_ms
    }
}

impl SavedOrdinary {
    fn read(value: &Value) -> Result<Self, &'static str> {
        check_amounts(value, &["limit_nanos", "spent_nanos", "remaining_nanos"])?;
        if !matches!(value["period"].as_str(), Some("day" | "month")) {
            return Err("Saved media card has an invalid spending period.");
        }
        let row = Self::deserialize(value).map_err(|_| INVALID_LIMIT)?;
        if matches!(row.terms.scope, Scope::Other(_)) {
            return Err(INVALID_LIMIT);
        }
        if row.held_nanos.is_some_and(|held| held > row.spent_nanos) {
            return Err("Saved budget card has an invalid amount.");
        }
        Ok(row)
    }

    fn names(&self, limit: &Self) -> bool {
        self.terms == limit.terms
    }

    pub(in crate::state::budget) fn reply_limit(&self, pending: bool) -> SpendLimit {
        let mut limit = SpendLimit::new(
            self.terms.scope.clone(),
            self.terms.period.clone(),
            self.terms.limit_nanos,
            self.spent_nanos,
            self.terms.resets_at_ms,
        );
        limit.id = self.terms.id.clone().flatten();
        if pending {
            limit.held_nanos = self.held_nanos;
        }
        limit
    }
}

impl TryFrom<&RuleStatus<'_>> for SavedAllowance {
    type Error = &'static str;

    fn try_from(row: &RuleStatus<'_>) -> Result<Self, Self::Error> {
        let rule = &row.rule;
        let limit_nanos = rule.limit_nanos.ok_or(INVALID_AMOUNTS)?;
        let spent_nanos = rule.spent_nanos.ok_or(INVALID_AMOUNTS)?;
        Ok(Self {
            rule_id: row.rule_id.to_owned(),
            scope: rule.scope.clone(),
            id: rule.id.clone().map(Some),
            covers: rule.covers.clone(),
            period: rule.period.clone().ok_or(INVALID_LIMIT)?,
            limit_nanos,
            resets_at_ms: rule.resets_at_ms.map(Some),
            since_ms: row.since_ms.map(Some),
            remaining_nanos: limit_nanos.saturating_sub(spent_nanos),
        })
    }
}

impl From<&SpendLimit> for SavedOrdinary {
    fn from(limit: &SpendLimit) -> Self {
        Self {
            terms: limit.into(),
            spent_nanos: limit.spent_nanos,
            held_nanos: limit.held_nanos,
            remaining_nanos: limit.limit_nanos.saturating_sub(limit.spent_nanos),
        }
    }
}

impl From<&SpendLimit> for OrdinaryTerms {
    fn from(limit: &SpendLimit) -> Self {
        Self {
            scope: limit.scope.clone(),
            id: limit.id.clone().map(Some),
            period: limit.period.clone(),
            limit_nanos: limit.limit_nanos,
            resets_at_ms: limit.resets_at_ms,
        }
    }
}
