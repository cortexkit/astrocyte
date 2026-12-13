use std::collections::{BTreeMap, BTreeSet};

use astrocyte_core::budget_totals::{BudgetTotals, Scope};
use cortexkit_role_budget::MAX_NANOS;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use subc_protocol::MachineId;

use super::{LocalSpend, Spend};
use crate::config::SpendLimits;
use crate::state::budget::BudgetTimezone;

const VERSION: u8 = 1;
const SIZE_LIMIT: usize = 64 * 1024;

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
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
    time_zone: String,
    pub(super) day_start_ms: i64,
    pub(super) month_start_ms: i64,
    pub(super) limits_fingerprint: String,
    #[serde(with = "scope_rows")]
    pub(super) scopes: BTreeMap<Scope, PeriodSpend>,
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

    // Deserialize the combined object without flattening so unknown and duplicate
    // members cannot be silently consumed by either half of the row.
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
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
    }

    pub(super) fn serialize<S: Serializer>(
        scopes: &BTreeMap<Scope, PeriodSpend>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(scopes.iter().map(|(scope, amounts)| {
            let (scope, id) = match scope {
                Scope::Overall => (ScopeName::Overall, None),
                Scope::Alfonso(id) => (ScopeName::Alfonso, Some(id.as_str())),
                Scope::Project(id) => (ScopeName::Project, Some(id.as_str())),
                Scope::SignIn(id) => (ScopeName::SignIn, Some(id.as_str())),
            };
            Row { scope, id, amounts }
        }))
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

impl Record {
    pub(super) fn build(
        computer: MachineId,
        name: Option<String>,
        written_at_ms: i64,
        zone: BudgetTimezone,
        settings: &SpendLimits,
        totals: &BudgetTotals,
        spend: &LocalSpend<'_>,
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
            .map(|scope| {
                let day = spend.day(&scope).as_record_spend()?;
                let month = spend.month(&scope).as_record_spend()?;
                Ok((scope, PeriodSpend { day, month }))
            })
            .collect::<Result<_, EncodeError>>()?;
        let record = Self {
            v: VERSION,
            computer,
            name,
            written_at_ms,
            time_zone: zone.zone().name().into(),
            day_start_ms: totals.periods.day.start_ms,
            month_start_ms: totals.periods.month.start_ms,
            limits_fingerprint: settings.fingerprint(),
            scopes,
        };
        record
            .validate_metadata()
            .map_err(|error| EncodeError::Invalid(error.into()))?;
        Ok(record)
    }

    pub(super) fn same_content(&self, other: &Self) -> bool {
        self.v == other.v
            && self.computer == other.computer
            && self.name == other.name
            && self.time_zone == other.time_zone
            && self.day_start_ms == other.day_start_ms
            && self.month_start_ms == other.month_start_ms
            && self.limits_fingerprint == other.limits_fingerprint
            && self.scopes == other.scopes
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>, EncodeError> {
        let bytes =
            serde_json::to_vec(self).map_err(|error| EncodeError::Invalid(error.to_string()))?;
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
        if self.limits_fingerprint.len() != 64
            || !self
                .limits_fingerprint
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err("invalid spend limits fingerprint");
        }
        Ok(())
    }
}

impl Spend {
    fn within_wire_range(self) -> bool {
        [self.priced_nanos, self.held_nanos, self.estimated_nanos]
            .into_iter()
            .all(|amount| amount <= MAX_NANOS)
    }
}
