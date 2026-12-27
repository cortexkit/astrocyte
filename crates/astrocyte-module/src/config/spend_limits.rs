use serde::{Deserialize, Serialize};
use serde_json::Number;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

use astrocyte_core::budget_periods::BudgetTimezone;

pub(crate) const MAX_LIMIT_USD: u32 = 1_000_000;
const NANOS_PER_CENT: u32 = 10_000_000;
const _: () = assert!(
    (MAX_LIMIT_USD as u64) * 100 * (NANOS_PER_CENT as u64) <= cortexkit_role_budget::MAX_NANOS
);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AtLimit {
    #[default]
    Refuse,
    Card,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WhenUnreachable {
    #[default]
    KeepGoing,
    Stop,
}

impl WhenUnreachable {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// Keep the submitted dollars in the stored config; consumers use the rounded nanos.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(from = "Number", into = "Number")]
pub struct LimitAmount {
    usd: Number,
    nanos: i64,
}

impl LimitAmount {
    pub fn nanos(&self) -> i64 {
        self.nanos
    }

    fn in_range(&self) -> bool {
        self.usd
            .as_f64()
            .is_some_and(|usd| (0.0..=f64::from(MAX_LIMIT_USD)).contains(&usd))
    }
}

impl From<Number> for LimitAmount {
    fn from(usd: Number) -> Self {
        let nanos = usd.as_f64().map_or(0, dollars_to_nanos);
        Self { usd, nanos }
    }
}

impl From<LimitAmount> for Number {
    fn from(amount: LimitAmount) -> Self {
        amount.usd
    }
}

fn dollars_to_nanos(dollars: f64) -> i64 {
    if !(0.0..=f64::from(MAX_LIMIT_USD)).contains(&dollars) {
        // The schema rejects out-of-range values. A value that bypasses it must
        // not increase how much the user can spend.
        return 0;
    }
    // The epsilon restores exact cents that binary floating-point put just
    // below an integer. Flooring intentionally discards sub-cent amounts.
    #[allow(clippy::cast_possible_truncation)] // 0 through 100,000,000 whole cents fit in i64.
    let cents = (dollars * 100.0 + 1e-6).floor() as i64;
    cents * i64::from(NANOS_PER_CENT)
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct PeriodLimits {
    #[serde(rename = "day_usd", skip_serializing_if = "Option::is_none")]
    pub day: Option<LimitAmount>,
    #[serde(rename = "month_usd", skip_serializing_if = "Option::is_none")]
    pub month: Option<LimitAmount>,
}

impl PeriodLimits {
    pub(crate) fn is_empty(&self) -> bool {
        self.day.is_none() && self.month.is_none()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MediaRule {
    pub id: String,
    pub scope: MediaRuleScope,
    pub kind: MediaRuleKind,
    pub mode: MediaRuleMode,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaRuleScope {
    Alfonso(String),
    Project(String),
    Workspace(String),
    Overall(bool),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaRuleKind {
    All,
    Image,
    Video,
    Speech,
    Transcription,
    Music,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum MediaRuleMode {
    Ask(AskMode),
    Limit(MediaAllowance),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AskMode {
    Ask,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "period", rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaAllowance {
    Day { limit: LimitAmount },
    Month { limit: LimitAmount },
    Once { limit: LimitAmount, since_ms: i64 },
}

impl MediaAllowance {
    pub(crate) fn amount(&self) -> &LimitAmount {
        match self {
            Self::Day { limit } | Self::Month { limit } | Self::Once { limit, .. } => limit,
        }
    }
}

fn media_rules<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Vec<MediaRule>, D::Error> {
    use serde::de::Error as _;
    let rules = Vec::<MediaRule>::deserialize(input)?;
    let mut ids = BTreeSet::new();
    let mut targets = BTreeSet::new();
    for rule in &rules {
        if !ids.insert(&rule.id) {
            return Err(D::Error::custom("duplicate media rule id"));
        }
        if !targets.insert((&rule.scope, rule.kind)) {
            return Err(D::Error::custom("duplicate media rule scope and kind"));
        }
        if rule.scope == MediaRuleScope::Overall(false) {
            return Err(D::Error::custom("media rule scope overall must be true"));
        }
        if let MediaRuleMode::Limit(allowance) = &rule.mode {
            if !allowance.amount().in_range() {
                return Err(D::Error::custom(
                    "media allowance is outside the USD limit range",
                ));
            }
        }
    }
    Ok(rules)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "String", into = "String")]
struct ConfiguredZone(BudgetTimezone);

impl TryFrom<String> for ConfiguredZone {
    type Error = String;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        BudgetTimezone::from_iana(&name)
            .map(Self)
            .ok_or_else(|| format!("invalid spend limits time zone {name:?}"))
    }
}

impl From<ConfiguredZone> for String {
    fn from(zone: ConfiguredZone) -> Self {
        zone.0.zone().name().into()
    }
}

fn configured_zone<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<ConfiguredZone>, D::Error> {
    ConfiguredZone::deserialize(input).map(Some)
}

/// What two computers compare, as one of them publishes it. The choices are
/// plain text, because a newer Spending Tracker may have one that this version
/// doesn't know. They are left out without any limit, where they make no
/// difference.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct ComparedLimits {
    /// Digest of the overall, per-Fonso, per-project and per-sign-in limits.
    pub(crate) amounts: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) at_limit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) when_unreachable: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct SpendLimits {
    #[serde(skip_serializing_if = "PeriodLimits::is_empty")]
    pub overall: PeriodLimits,
    #[serde(skip_serializing_if = "PeriodLimits::is_empty")]
    pub alfonso_default: PeriodLimits,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub alfonso: BTreeMap<String, PeriodLimits>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub project: BTreeMap<String, PeriodLimits>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub sign_in: BTreeMap<String, PeriodLimits>,
    #[serde(
        deserialize_with = "media_rules",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub media: Vec<MediaRule>,
    pub at_limit: AtLimit,
    #[serde(skip_serializing_if = "WhenUnreachable::is_default")]
    pub when_unreachable: WhenUnreachable,
    #[serde(
        deserialize_with = "configured_zone",
        skip_serializing_if = "Option::is_none"
    )]
    time_zone: Option<ConfiguredZone>,
}

impl SpendLimits {
    /// An empty per-key or project object sets no amount. A stated zero is a limit.
    pub(crate) fn has_ordinary_limit(&self) -> bool {
        !self.overall.is_empty()
            || !self.alfonso_default.is_empty()
            || self
                .alfonso
                .values()
                .chain(self.project.values())
                .chain(self.sign_in.values())
                .any(|amounts| !amounts.is_empty())
    }

    pub(super) fn is_default(&self) -> bool {
        *self == Self::default()
    }

    /// Whether any limit is set. Without one, `at_limit` and `when_unreachable`
    /// make no difference.
    fn sets_a_limit(&self) -> bool {
        !(self.overall.is_empty()
            && self.alfonso_default.is_empty()
            && self.alfonso.is_empty()
            && self.project.is_empty()
            && self.sign_in.is_empty()
            && self.media.is_empty())
    }

    /// Two computers with the same fingerprint treat paid usage alike.
    pub(crate) fn fingerprint(&self) -> String {
        let no_limits = Self::default();
        let compared = if self.sets_a_limit() {
            self
        } else {
            &no_limits
        };
        // The record carries the zone and media identities separately from ordinary limits.
        compared.digest_without(&["media", "time_zone"])
    }

    /// The settings behind [`Self::fingerprint`] one by one, so that another
    /// computer can tell the person what is different.
    pub(crate) fn compared(&self) -> ComparedLimits {
        fn name(value: impl Serialize) -> String {
            match serde_json::to_value(value) {
                Ok(serde_json::Value::String(name)) => name,
                other => unreachable!("a choice serializes as its name, not {other:?}"),
            }
        }
        let limited = self.sets_a_limit();
        ComparedLimits {
            amounts: self.digest_without(&["media", "time_zone", "at_limit", "when_unreachable"]),
            at_limit: limited.then(|| name(self.at_limit)),
            when_unreachable: limited.then(|| name(self.when_unreachable)),
        }
    }

    fn digest_without(&self, left_out: &[&str]) -> String {
        let mut value = serde_json::to_value(self).expect("spend limits serialize to JSON");
        let members = value.as_object_mut().expect("spend limits are an object");
        for member in left_out {
            members.remove(*member);
        }
        value.sort_all_objects();
        let bytes = serde_json::to_vec(&value).expect("JSON values serialize to bytes");
        format!("{:x}", Sha256::digest(bytes))
    }

    pub(crate) fn configured_timezone(&self) -> Option<BudgetTimezone> {
        self.time_zone.map(|zone| zone.0)
    }
}
