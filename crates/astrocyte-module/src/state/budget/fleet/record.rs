use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use astrocyte_core::{allowance, budget_holds::IDLE_MS, budget_totals::Scope};
use cortexkit_role_budget::MAX_NANOS;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;
use subc_protocol::MachineId;

use super::{LocalSpend, Spend};
use crate::config::{ComparedLimits, SpendLimits};
use crate::state::budget::{BudgetPeriods, BudgetTimezone};

const VERSION: u8 = 1;
const SIZE_LIMIT: usize = 64 * 1024;
/// Room kept for the computer's name, which is only known when the record is sent.
const NAME_ROOM: usize = 1024;

/// One computer's spend totals on the hub. A person's computers are updated at
/// different times, so a record can come from a newer Spending Tracker. Members
/// it adds are ignored here and in the nested rows: refusing the record would
/// leave that computer's spending out of the limits. A change that an older
/// Tracker must not read past needs a new `v`.
#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct Record {
    v: u8,
    pub(super) computer: MachineId,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    pub(super) name: Option<String>,
    pub(super) written_at_ms: i64,
    pub(super) time_zone: String,
    pub(super) day_start_ms: i64,
    pub(super) month_start_ms: i64,
    pub(super) limits_fingerprint: String,
    /// The settings behind the fingerprint; older Spending Trackers omit them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) settings: Option<ComparedLimits>,
    #[serde(with = "scope_rows")]
    pub(super) scopes: BTreeMap<Scope, PeriodSpend>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) media: Vec<MediaSpend>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) allowance_usage: BTreeMap<String, AllowanceUsage>,
    #[serde(
        default,
        deserialize_with = "decode_replacements",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub(super) replaces: Vec<Replacement>,
}

pub(super) const MAX_REPLACEMENTS: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct Replacement {
    pub(super) computer: MachineId,
    pub(super) until_ms: i64,
}

fn decode_replacements<'de, D: Deserializer<'de>>(
    decoder: D,
) -> Result<Vec<Replacement>, D::Error> {
    let raw = <&RawValue>::deserialize(decoder)?;
    Ok(serde_json::from_str::<Vec<&RawValue>>(raw.get())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|entry| serde_json::from_str::<Replacement>(entry.get()).ok())
        .filter(|entry| entry.until_ms >= 0)
        .collect())
}

pub(super) const MAX_ALLOWANCE_KEYS: usize = 32;

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct AllowanceUsage {
    pub(super) unit: String,
    pub(super) days: Vec<(u32, String)>,
}

impl AllowanceUsage {
    pub(super) fn from_days(unit: &str, days: &allowance::Days) -> Self {
        Self {
            unit: unit.to_owned(),
            days: days
                .iter()
                .map(|(&day, &usage)| {
                    let text = if unit == "usd" {
                        usage.to_string()
                    } else {
                        allowance::format_quantity(usage)
                    };
                    (day, text)
                })
                .collect(),
        }
    }

    pub(super) fn decode_days(&self) -> Option<allowance::Days> {
        let mut days = allowance::Days::new();
        for (day, amount) in &self.days {
            let quantity = if self.unit == "usd" {
                (!amount.is_empty() && amount.bytes().all(|b| b.is_ascii_digit()))
                    .then(|| amount.parse::<i128>().ok())
                    .flatten()?
            } else {
                allowance::parse_quantity(amount, 9)?
            };
            if !(1..=31).contains(day) || quantity <= 0 || days.insert(*day, quantity).is_some() {
                return None;
            }
        }
        Some(days)
    }
}

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(in crate::state::budget) struct MediaSpend {
    pub(in crate::state::budget) rule_id: String,
    pub(in crate::state::budget) rule_digest: String,
    pub(in crate::state::budget) window_start_ms: i64,
    pub(in crate::state::budget) priced_nanos: u64,
    pub(in crate::state::budget) held_nanos: u64,
    pub(in crate::state::budget) estimated_nanos: u64,
}

impl MediaSpend {
    pub(super) fn amounts(&self) -> Spend {
        Spend {
            priced_nanos: self.priced_nanos,
            held_nanos: self.held_nanos,
            estimated_nanos: self.estimated_nanos,
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub(super) struct PeriodSpend {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) day: Option<Spend>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) month: Option<Spend>,
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    decoder: D,
) -> Result<Option<T>, D::Error> {
    // Optional members may be omitted, but explicit null is not a value.
    T::deserialize(decoder).map(Some)
}

mod scope_rows {
    use super::*;

    #[derive(Serialize)]
    struct Row<'a> {
        scope: ScopeName,
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<&'a str>,
        #[serde(flatten)]
        amounts: &'a PeriodSpend,
    }

    // Deserialize the combined object without flattening so that duplicate
    // members cannot be silently consumed by either half of the row.
    #[derive(Deserialize)]
    struct InputRow {
        scope: ScopeName,
        #[serde(default, deserialize_with = "present")]
        id: Option<String>,
        #[serde(default, deserialize_with = "present")]
        day: Option<Spend>,
        #[serde(default, deserialize_with = "present")]
        month: Option<Spend>,
    }

    #[derive(Deserialize, Serialize)]
    #[serde(rename_all = "snake_case")]
    enum ScopeName {
        Overall,
        Alfonso,
        Project,
        SignIn,
        /// A kind of scope that only newer Trackers have. No limit here can
        /// count it, so its row is skipped.
        #[serde(other, skip_serializing)]
        Newer,
    }

    fn row<'a>((scope, amounts): (&'a Scope, &'a PeriodSpend)) -> Row<'a> {
        let (scope, id) = match scope {
            Scope::Overall => (ScopeName::Overall, None),
            Scope::Alfonso(id) => (ScopeName::Alfonso, Some(id.as_str())),
            Scope::Project(id) => (ScopeName::Project, Some(id.as_str())),
            Scope::SignIn(id) => (ScopeName::SignIn, Some(id.as_str())),
        };
        Row { scope, id, amounts }
    }

    pub(super) fn serialize<S: Serializer>(
        scopes: &BTreeMap<Scope, PeriodSpend>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(scopes.iter().map(row))
    }

    /// What one more scope adds to the encoded record, with its comma.
    pub(super) fn added_size(scope: &Scope, amounts: &PeriodSpend) -> Result<usize, EncodeError> {
        super::encoded(&row((scope, amounts))).map(|bytes| bytes.len() + 1)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        decoder: D,
    ) -> Result<BTreeMap<Scope, PeriodSpend>, D::Error> {
        use serde::de::Error;

        let mut scopes = BTreeMap::new();
        for row in Vec::<InputRow>::deserialize(decoder)? {
            let scope = match (row.scope, row.id) {
                (ScopeName::Overall, None) => Scope::Overall,
                (ScopeName::Alfonso, Some(id)) => Scope::Alfonso(id),
                (ScopeName::Project, Some(id)) => Scope::Project(id),
                (ScopeName::SignIn, Some(id)) => Scope::SignIn(id),
                (ScopeName::Newer, _) => continue,
                _ => return Err(D::Error::custom("invalid scope ID")),
            };
            let amounts = PeriodSpend {
                day: row.day,
                month: row.month,
            };
            for spend in [amounts.day, amounts.month].into_iter().flatten() {
                if spend == Spend::default() || !spend.within_wire_range() {
                    return Err(D::Error::custom("invalid period spend"));
                }
            }
            if scopes.insert(scope, amounts).is_some() {
                return Err(D::Error::custom("duplicate scope"));
            }
        }
        if !scopes.contains_key(&Scope::Overall) {
            return Err(D::Error::custom("missing overall scope"));
        }
        Ok(scopes)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum EncodeError {
    Oversize,
    Invalid(String),
}

fn encoded(value: &impl Serialize) -> Result<Vec<u8>, EncodeError> {
    serde_json::to_vec(value).map_err(|error| EncodeError::Invalid(error.to_string()))
}

fn record_spend(spend: &LocalSpend<'_>, scope: Scope) -> Result<(Scope, PeriodSpend), EncodeError> {
    let day = spend.day(&scope).as_record_spend()?;
    let month = spend.month(&scope).as_record_spend()?;
    Ok((scope, PeriodSpend { day, month }))
}

impl Record {
    /// The record without the scopes that have spend but no limit here, which
    /// [`Self::add_unlimited_scopes`] adds.
    pub(super) fn build(
        computer: MachineId,
        name: Option<String>,
        written_at_ms: i64,
        zone: BudgetTimezone,
        settings: &SpendLimits,
        spend: &LocalSpend<'_>,
        media: Vec<MediaSpend>,
    ) -> Result<Self, EncodeError> {
        let mut scopes = BTreeSet::from([Scope::Overall]);
        super::configured_scopes(settings, &mut scopes);
        if !settings.alfonso_default.is_empty() {
            scopes.extend(
                spend
                    .scopes()
                    .filter(|scope| {
                        matches!(scope, Scope::Alfonso(_))
                            && spend.month(scope) != super::WideSpend::default()
                    })
                    .cloned(),
            );
        }
        let scopes = scopes
            .into_iter()
            .map(|scope| record_spend(spend, scope))
            .collect::<Result<_, _>>()?;
        let record = Self {
            v: VERSION,
            computer,
            name,
            written_at_ms,
            time_zone: zone.zone().name().into(),
            day_start_ms: spend.periods.day.start_ms,
            month_start_ms: spend.periods.month.start_ms,
            limits_fingerprint: settings.fingerprint(),
            settings: Some(settings.compared()),
            scopes,
            media,
            allowance_usage: BTreeMap::new(),
            replaces: Vec::new(),
        };
        record
            .validate_metadata()
            .map_err(|error| EncodeError::Invalid(error.into()))?;
        Ok(record)
    }

    /// Add every other scope with spend this month: another computer can have a limit
    /// for it that this one doesn't have. If they don't all fit, the ones with the
    /// least spend stay out. Returns how many did. A record that is too large without
    /// them is left as it is, and encoding refuses it.
    pub(super) fn add_unlimited_scopes(
        &mut self,
        spend: &LocalSpend<'_>,
    ) -> Result<usize, EncodeError> {
        let size = encoded(self)?.len();
        if size >= SIZE_LIMIT {
            return Ok(0);
        }
        let mut room = (SIZE_LIMIT - 1).saturating_sub(size + NAME_ROOM);
        let mut others = spend
            .scopes()
            .filter(|scope| !self.scopes.contains_key(scope))
            .filter(|scope| spend.month(scope) != super::WideSpend::default())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|scope| record_spend(spend, scope.clone()))
            .collect::<Result<Vec<_>, _>>()?;
        others.sort_by_key(|(_, amounts)| Reverse(amounts.month.map(Spend::counted)));
        let mut left = others.len();
        for (scope, amounts) in others {
            let Some(rest) = room.checked_sub(scope_rows::added_size(&scope, &amounts)?) else {
                break;
            };
            room = rest;
            left -= 1;
            self.scopes.insert(scope, amounts);
        }
        Ok(left)
    }

    pub(super) fn same_totals(&self, other: &Self) -> bool {
        self.v == other.v
            && self.computer == other.computer
            && self.time_zone == other.time_zone
            && self.day_start_ms == other.day_start_ms
            && self.month_start_ms == other.month_start_ms
            && self.limits_fingerprint == other.limits_fingerprint
            && self.settings == other.settings
            && self.scopes == other.scopes
            && self.media == other.media
            && self.allowance_usage == other.allowance_usage
            && self.replaces == other.replaces
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>, EncodeError> {
        let bytes = encoded(self)?;
        if bytes.len() >= SIZE_LIMIT {
            return Err(EncodeError::Oversize);
        }
        Ok(bytes)
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() >= SIZE_LIMIT {
            return Err("fleet totals record must be smaller than 64 KiB".into());
        }
        let record: Self = serde_json::from_slice(bytes).map_err(|error| error.to_string())?;
        record.validate_metadata()?;
        Ok(record)
    }

    /// What an amount of this record still counts at `now`. Every hold ends by itself
    /// some time after its last grant, but a computer that sleeps can't say so.
    /// Spending that has happened doesn't end, whatever the record's age.
    pub(super) fn still_held(&self, amounts: Spend, now: i64) -> Spend {
        if now.saturating_sub(self.written_at_ms) < IDLE_MS {
            return amounts;
        }
        Spend {
            held_nanos: 0,
            ..amounts
        }
    }

    /// Usage this record reports for one allowance in the current month, or `None`
    /// when it reports a month that started at another moment, or another unit.
    pub(super) fn usage_in_month(
        &self,
        id: &str,
        unit: &str,
        periods: BudgetPeriods,
    ) -> Option<allowance::Days> {
        if self.month_start_ms != periods.month.start_ms {
            return None;
        }
        self.allowance_usage
            .get(id)
            .filter(|usage| usage.unit == unit)?
            .decode_days()
    }

    fn validate_metadata(&self) -> Result<(), &'static str> {
        if self.v != VERSION {
            return Err("unsupported fleet totals version");
        }
        if self.name.as_deref() == Some("") {
            return Err("empty fleet totals computer name");
        }
        if self.written_at_ms < 0
            || self.month_start_ms > self.day_start_ms
            || self.day_start_ms > self.written_at_ms
            || BudgetTimezone::from_iana(&self.time_zone).is_none()
        {
            return Err("invalid fleet totals periods");
        }
        if !is_digest(&self.limits_fingerprint) {
            return Err("invalid spend limits fingerprint");
        }
        let mut rule_ids = BTreeSet::new();
        if self.media.iter().any(|row| {
            !rule_ids.insert(&row.rule_id)
                || !is_digest(&row.rule_digest)
                || !row.amounts().within_wire_range()
        }) {
            return Err("invalid fleet media spend");
        }
        if self.allowance_usage.len() > MAX_ALLOWANCE_KEYS
            || self.allowance_usage.iter().any(|(key, row)| {
                key.is_empty()
                    || row.unit.is_empty()
                    || row.days.len() > 31
                    || row.decode_days().is_none()
            })
        {
            return Err("invalid fleet allowance usage");
        }
        Ok(())
    }
}

fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

impl Spend {
    fn within_wire_range(self) -> bool {
        [self.priced_nanos, self.held_nanos, self.estimated_nanos]
            .into_iter()
            .all(|amount| amount <= MAX_NANOS)
    }
}

#[cfg(test)]
#[test]
fn budget_fleet_v1_record_without_media_round_trips_byte_identically() {
    let bytes = include_bytes!("../../../../test-vectors/budget-fleet-v1.1/totals-record.json");
    let record = Record::decode(bytes).unwrap();
    assert!(record.media.is_empty());
    assert_eq!(&record.encode().unwrap(), bytes);
}
