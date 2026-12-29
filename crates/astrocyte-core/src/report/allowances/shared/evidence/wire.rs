use std::sync::Arc;

use chrono::{Datelike, NaiveDate};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{add_quantity, Evidence, EvidenceRequest, EvidenceState};
use crate::allowance::{format_quantity, parse_quantity, Days, Setting};
use crate::report::allowances::shared::{decode_object, Error, Month};

const INVALID: Error = Error::Invalid("invalid shared allowance evidence");

impl EvidenceRequest {
    pub fn decode_part(&self, value: Value) -> Result<Evidence, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Reply {
            months: Vec<Value>,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct MonthPart {
            month: Month,
            entries: Vec<Value>,
        }
        let Reply { months } = decode_object(value)?;
        if months.len() != self.month_count {
            return Err(INVALID);
        }
        let slots = self.slots();
        let mut ordered: Vec<Option<_>> = (0..months.len()).map(|_| None).collect();
        for value in months {
            let MonthPart { month, entries } = decode_object(value)?;
            let position = self.month_index(month).ok_or(INVALID)?;
            if ordered[position].is_some() || entries.len() != self.credentials().len() {
                return Err(INVALID);
            }
            let mut states: Vec<Option<_>> = (0..entries.len()).map(|_| None).collect();
            for value in entries {
                let entry: Entry = decode_object(value)?;
                let slot = slots.get(entry.credential()).copied().ok_or(INVALID)?;
                if states[slot].is_some() {
                    return Err(INVALID);
                }
                states[slot] = Some(entry.state(month)?);
            }
            ordered[position] = Some(states.into_iter().collect::<Option<_>>().ok_or(INVALID)?);
        }
        let entries = ordered.into_iter().collect::<Option<_>>().ok_or(INVALID)?;
        Ok(Evidence {
            request: self.clone(),
            entries,
        })
    }
}

#[derive(Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum Entry {
    Unused {
        credential: String,
    },
    Missing {
        credential: String,
    },
    Removed {
        credential: String,
    },
    Active {
        credential: String,
        amount: String,
        unit: String,
        days: Vec<(String, String)>,
    },
}

impl Entry {
    fn credential(&self) -> &str {
        match self {
            Self::Unused { credential }
            | Self::Missing { credential }
            | Self::Removed { credential }
            | Self::Active { credential, .. } => credential,
        }
    }

    fn state(self, month: Month) -> Result<EvidenceState, Error> {
        match self {
            Self::Unused { .. } => Ok(EvidenceState::Unused),
            Self::Missing { .. } => Ok(EvidenceState::Missing),
            Self::Removed { .. } => Ok(EvidenceState::Removed),
            Self::Active {
                amount, unit, days, ..
            } => {
                let setting = Setting { amount, unit };
                if setting.quantity().is_none() {
                    return Err(INVALID);
                }
                let mut quantities = Days::new();
                let mut total = 0;
                for (day, amount) in days {
                    let date = day.parse::<NaiveDate>().map_err(|_| INVALID)?;
                    if Month::containing(date) != Some(month) || day != date.to_string() {
                        return Err(INVALID);
                    }
                    let quantity = if setting.unit == "usd" {
                        amount.parse::<i128>().ok()
                    } else {
                        parse_quantity(&amount, 9)
                    }
                    .filter(|&quantity| quantity > 0)
                    .ok_or(INVALID)?;
                    if quantities.insert(date.day(), quantity).is_some() {
                        return Err(INVALID);
                    }
                    add_quantity(&mut total, quantity)?;
                }
                Ok(EvidenceState::Active {
                    setting: setting.into(),
                    days: quantities,
                })
            }
        }
    }
}

impl Evidence {
    /// Serialize from the compact evidence without copying each credential into
    /// every month of the reply. A caller can count the serialized size first.
    pub fn part(&self) -> impl Serialize + '_ {
        #[derive(Serialize)]
        struct Part<'a> {
            months: MonthsPart<'a>,
        }
        Part {
            months: MonthsPart(self),
        }
    }
}

struct MonthsPart<'a>(&'a Evidence);

impl Serialize for MonthsPart<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct MonthPart<'a> {
            month: Month,
            entries: EntriesPart<'a>,
        }
        serializer.collect_seq(self.0.months().map(|(month, states)| MonthPart {
            month,
            entries: EntriesPart {
                month,
                states,
                credentials: self.0.request.credentials(),
            },
        }))
    }
}

struct EntriesPart<'a> {
    month: Month,
    states: &'a [EvidenceState],
    credentials: &'a [Arc<str>],
}

impl Serialize for EntriesPart<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        #[serde(untagged)]
        enum EntryPart<'a> {
            Empty {
                credential: &'a str,
                state: &'static str,
            },
            Active {
                credential: &'a str,
                state: &'static str,
                amount: &'a str,
                unit: &'a str,
                days: Vec<(String, String)>,
            },
        }
        serializer.collect_seq(self.credentials.iter().zip(self.states).map(
            |(credential, state)| {
                if let EvidenceState::Active { setting, days } = state {
                    let days = days
                        .iter()
                        .map(|(&day, &quantity)| {
                            let date = self
                                .month
                                .start()
                                .with_day(day)
                                .expect("evidence day is in month");
                            let quantity = if setting.unit == "usd" {
                                quantity.to_string()
                            } else {
                                format_quantity(quantity)
                            };
                            (date.to_string(), quantity)
                        })
                        .collect();
                    EntryPart::Active {
                        credential,
                        state: "active",
                        amount: &setting.amount,
                        unit: &setting.unit,
                        days,
                    }
                } else {
                    let state = match state {
                        EvidenceState::Unused => "unused",
                        EvidenceState::Missing => "missing",
                        EvidenceState::Removed => "removed",
                        EvidenceState::Active { .. } => unreachable!(),
                    };
                    EntryPart::Empty { credential, state }
                }
            },
        ))
    }
}
