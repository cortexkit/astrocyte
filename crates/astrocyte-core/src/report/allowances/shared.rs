//! Sparse history discovery and targeted monthly participation evidence.

use std::fmt;
use std::str::FromStr;

use chrono::{Datelike, Months, NaiveDate};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{month_at, month_of, ReportError};

mod calendar;
pub(super) mod conflicts;
mod evidence;
mod history;
mod plan;
mod reduce;

pub use calendar::{CalendarPart, CalendarRequest, MonthSpan, Period, MAX_PERIODS};
pub use conflicts::CreditConflicts;
pub use evidence::{Evidence, EvidenceRequest, EvidenceState};
pub use plan::{EvidencePlan, RetainedUsage, MAX_MONTHS_PER_CREDENTIAL, MAX_PAIRS};
pub use reduce::SharedBilling;

#[derive(Debug)]
pub enum Error {
    TooLarge,
    Invalid(&'static str),
    Report(ReportError),
}

impl From<ReportError> for Error {
    fn from(error: ReportError) -> Self {
        Self::Report(error)
    }
}

impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        Self::Report(error.into())
    }
}

/// A Gregorian calendar month in the wire range 0001-01 through 9999-12.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Month(NaiveDate);

impl Month {
    pub fn at_ms(zone: Tz, at: i64) -> Result<Self, ReportError> {
        Self::containing(month_at(zone, at)?).ok_or(ReportError::Calendar)
    }

    pub fn containing(date: NaiveDate) -> Option<Self> {
        (1..=9999)
            .contains(&date.year())
            .then(|| Self(month_of(date)))
    }

    pub fn start(self) -> NaiveDate {
        self.0
    }

    pub fn next(self) -> Option<Self> {
        Self::containing(self.0.checked_add_months(Months::new(1))?)
    }

    pub fn previous(self) -> Option<Self> {
        Self::containing(self.0.checked_sub_months(Months::new(1))?)
    }

    pub fn months_through(self, last: Self) -> Option<usize> {
        (self <= last).then_some(())?;
        let ordinal = |month: Self| month.0.year_ce().1 * 12 + month.0.month0();
        usize::try_from(ordinal(last) - ordinal(self) + 1).ok()
    }
}

impl FromStr for Month {
    type Err = &'static str;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let invalid = "invalid shared allowance month";
        let [a, b, c, d, b'-', e, f] = *text.as_bytes() else {
            return Err(invalid);
        };
        if ![a, b, c, d, e, f].iter().all(u8::is_ascii_digit) {
            return Err(invalid);
        }
        let year = text[..4].parse().map_err(|_| invalid)?;
        let month = text[5..].parse().map_err(|_| invalid)?;
        NaiveDate::from_ymd_opt(year, month, 1)
            .and_then(Self::containing)
            .ok_or(invalid)
    }
}

impl fmt::Display for Month {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "{:04}-{:02}", self.0.year(), self.0.month())
    }
}

impl Serialize for Month {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Month {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

/// The byte length of a compact JSON string, including quotes and escapes.
pub fn json_string_bytes(text: &str) -> Option<usize> {
    text.bytes().try_fold(2_usize, |count, byte| {
        count.checked_add(match byte {
            b'"' | b'\\' | b'\x08' | b'\x09' | b'\x0a' | b'\x0c' | b'\x0d' => 2,
            0..=0x1f => 6,
            _ => 1,
        })
    })
}

fn decode_object<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, Error> {
    // Serde's derived struct decoder also accepts arrays in field order.
    if !value.is_object() {
        return Err(Error::Invalid("expected a shared allowance object"));
    }
    serde_json::from_value(value).map_err(|_| Error::Invalid("invalid shared allowance object"))
}

fn parse_zone(text: &str) -> Result<Tz, Error> {
    text.parse()
        .map_err(|_| Error::Invalid("invalid shared allowance time zone"))
}

fn serialize_zone<S: serde::Serializer>(zone: &Tz, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(zone.name())
}
