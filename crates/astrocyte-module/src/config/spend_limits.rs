use serde::{Deserialize, Serialize};
use serde_json::Number;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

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
    pub at_limit: AtLimit,
    #[serde(skip_serializing_if = "WhenUnreachable::is_default")]
    pub when_unreachable: WhenUnreachable,
}

impl SpendLimits {
    pub(super) fn is_default(&self) -> bool {
        *self == Self::default()
    }

    pub(crate) fn fingerprint(&self) -> String {
        let mut value = serde_json::to_value(self).expect("spend limits serialize to JSON");
        value.sort_all_objects();
        let bytes = serde_json::to_vec(&value).expect("JSON values serialize to bytes");
        format!("{:x}", Sha256::digest(bytes))
    }
}

pub(crate) fn decode_stored_spend_limits(bytes: &[u8]) -> Result<SpendLimits, serde_json::Error> {
    // Older generations can contain retired settings. Read only the spend limits.
    #[derive(Deserialize)]
    struct Stored {
        #[serde(default)]
        spend_limits: SpendLimits,
    }

    serde_json::from_slice::<Stored>(bytes).map(|stored| stored.spend_limits)
}
