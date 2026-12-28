use std::sync::Arc;

use chrono::{NaiveTime, TimeDelta, TimeZone};
use chrono_tz::Tz;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::super::{analytics, ReportRequest};
use super::{decode_object, history, Error, EvidencePlan, Month, ReportError};

#[cfg(test)]
mod tests;

pub const MAX_PERIODS: usize = 4096;
const MAX_SPANS: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MonthSpan {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_month"
    )]
    pub first: Option<Month>,
    pub last: Month,
}

fn present_month<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Option<Month>, D::Error> {
    Month::deserialize(decoder).map(Some)
}

#[derive(Clone, Debug, Serialize)]
pub struct CalendarRequest {
    #[serde(serialize_with = "super::serialize_zone")]
    time_zone: Tz,
    spans: Vec<MonthSpan>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CalendarPart {
    pub periods: Vec<Period>,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Period {
    #[serde(serialize_with = "serialize_credential")]
    pub credential: Arc<str>,
    pub first: Month,
    pub last: Month,
}

fn serialize_credential<S: serde::Serializer>(
    value: &str,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(value)
}

impl CalendarRequest {
    /// An unbounded report or Runs read asks for history through the valuation month.
    pub fn through(time_zone: Tz, now_ms: i64) -> Result<Self, Error> {
        Self::new(
            time_zone,
            vec![MonthSpan {
                first: None,
                last: Month::at_ms(time_zone, now_ms)?,
            }],
        )
    }

    pub fn for_report(request: &ReportRequest, time_zone: Tz, now_ms: i64) -> Result<Self, Error> {
        let (parsed, _) = analytics::validate(request)?;
        match parsed.range {
            Some(span) => Self::for_spans(time_zone, [span]),
            None => Self::through(time_zone, now_ms),
        }
    }

    /// Convert normalized report bounds to whole months in the spending zone,
    /// merging overlapping or adjacent months without filling gaps between slots.
    pub fn for_spans(
        time_zone: Tz,
        spans: impl IntoIterator<Item = (i64, i64)>,
    ) -> Result<Self, Error> {
        let mut ranges = Vec::new();
        for (from, to) in spans {
            if from >= to {
                return Err(ReportError::Calendar.into());
            }
            let start = Month::at_ms(time_zone, from)?;
            let end = Month::at_ms(time_zone, to - 1)?;
            let mut first = start.min(end);
            let mut last = start.max(end);
            // Both ends can be in October even if the clock reached November
            // and then went back. Check the first instant of the next month
            // and, for the reverse case, the last instant of the previous one.
            if let Some(next) = last.next() {
                let midnight = super::super::midnight(time_zone, next.start())?;
                if (from..to).contains(&midnight) {
                    last = next;
                }
            }
            if let Some(previous) = first.previous() {
                let before = first.start().and_time(NaiveTime::MIN) - TimeDelta::milliseconds(1);
                if time_zone
                    .from_local_datetime(&before)
                    .latest()
                    .is_some_and(|at| (from..to).contains(&at.timestamp_millis()))
                {
                    first = previous;
                }
            }
            ranges.push((first, last));
        }
        ranges.sort_unstable();
        let mut merged = Vec::<MonthSpan>::new();
        for (first, last) in ranges {
            if let Some(prior) = merged
                .last_mut()
                .filter(|prior| first <= prior.last || prior.last.next() == Some(first))
            {
                prior.last = prior.last.max(last);
            } else {
                merged.push(MonthSpan {
                    first: Some(first),
                    last,
                });
            }
        }
        Self::new(time_zone, merged)
    }

    pub fn new(time_zone: Tz, spans: Vec<MonthSpan>) -> Result<Self, Error> {
        if !(1..=MAX_SPANS).contains(&spans.len())
            || spans.iter().any(|span| match span.first {
                Some(first) => first > span.last,
                None => spans.len() != 1,
            })
            || spans
                .windows(2)
                .any(|pair| Some(pair[0].last) >= pair[1].first)
        {
            return Err(Error::Invalid("invalid shared allowance calendar spans"));
        }
        Ok(Self { time_zone, spans })
    }

    /// Decode the calendar-specific members after validating the common share members.
    pub fn decode(value: Value) -> Result<Self, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            time_zone: String,
            spans: Vec<Value>,
        }
        let Wire { time_zone, spans } = decode_object(value)?;
        if !(1..=MAX_SPANS).contains(&spans.len()) {
            return Err(Error::Invalid("invalid shared allowance calendar spans"));
        }
        let spans = spans
            .into_iter()
            .map(decode_object)
            .collect::<Result<_, _>>()?;
        Self::new(super::parse_zone(&time_zone)?, spans)
    }

    pub fn time_zone(&self) -> Tz {
        self.time_zone
    }

    pub fn spans(&self) -> &[MonthSpan] {
        &self.spans
    }

    pub fn read_part(&self, conn: &Connection) -> Result<CalendarPart, Error> {
        let last = self
            .spans
            .last()
            .expect("validated spans are not empty")
            .last;
        let mut stmt = conn.prepare_cached(
            "SELECT credential_id,effective_month,amount,unit,rowid FROM vault_allowance_history
             WHERE effective_month<=?1 ORDER BY credential_id ASC,effective_month ASC,rowid DESC",
        )?;
        let mut periods = Vec::<Period>::new();
        history::segments(stmt.query([last.to_string()])?, last, |row, end| {
            let mut selected = self
                .spans
                .iter()
                .filter_map(|span| {
                    let first = row.first.max(span.first.unwrap_or(row.first));
                    let last = end.min(span.last);
                    (first <= last).then_some((first, last))
                })
                .peekable();
            if selected.peek().is_none() || row.setting()?.is_none() {
                return Ok(());
            }
            if row.credential.is_empty() {
                return Err(ReportError::Integrity(
                    "empty recorded allowance credential reference",
                )
                .into());
            }
            for (first, last) in selected {
                if let Some(prior) = periods.last_mut().filter(|period| {
                    period.credential == row.credential && period.last.next() == Some(first)
                }) {
                    prior.last = last;
                } else {
                    if periods.len() == MAX_PERIODS {
                        return Err(Error::TooLarge);
                    }
                    periods.push(Period {
                        credential: Arc::clone(&row.credential),
                        first,
                        last,
                    });
                }
            }
            Ok(())
        })?;
        Ok(CalendarPart { periods })
    }

    pub fn decode_part(&self, value: Value) -> Result<CalendarPart, Error> {
        self.decode_periods(value, None)
    }

    /// Validate one peer's plan before copying credential strings into shared references.
    pub fn decode_part_bounded(
        &self,
        value: Value,
        frame_limit: usize,
        header_len: usize,
    ) -> Result<CalendarPart, Error> {
        self.decode_periods(value, Some((frame_limit, header_len)))
    }

    fn decode_periods(
        &self,
        value: Value,
        bounds: Option<(usize, usize)>,
    ) -> Result<CalendarPart, Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            periods: Vec<Value>,
        }
        #[derive(Deserialize, Eq, Ord, PartialEq, PartialOrd)]
        #[serde(deny_unknown_fields)]
        struct WirePeriod {
            credential: String,
            first: Month,
            last: Month,
        }
        let Wire { periods } = decode_object(value)?;
        if periods.len() > MAX_PERIODS {
            return Err(Error::TooLarge);
        }
        let mut periods: Vec<WirePeriod> = periods
            .into_iter()
            .map(decode_object)
            .collect::<Result<_, _>>()?;
        periods.sort_unstable();
        if let Some((frame_limit, header_len)) = bounds {
            EvidencePlan::check_periods(
                self,
                periods
                    .iter()
                    .map(|period| (period.credential.as_str(), period.first, period.last)),
                frame_limit,
                header_len,
            )?;
        } else {
            if periods.iter().any(|period| {
                period.credential.is_empty()
                    || period.first > period.last
                    || !self.covers(period.first, period.last)
            }) {
                return Err(Error::Invalid("invalid shared allowance calendar period"));
            }
            if periods.windows(2).any(|pair| {
                pair[0].credential == pair[1].credential
                    && (pair[1].first <= pair[0].last || pair[0].last.next() == Some(pair[1].first))
            }) {
                return Err(Error::Invalid(
                    "shared allowance calendar periods overlap or touch",
                ));
            }
        }
        let mut key = Arc::<str>::from("");
        let periods = periods
            .into_iter()
            .map(|period| {
                if key.as_ref() != period.credential.as_str() {
                    key = Arc::from(period.credential);
                }
                Period {
                    credential: Arc::clone(&key),
                    first: period.first,
                    last: period.last,
                }
            })
            .collect();
        Ok(CalendarPart { periods })
    }

    pub(super) fn covers(&self, mut first: Month, last: Month) -> bool {
        for span in &self.spans {
            if span.last < first {
                continue;
            }
            if span.first.is_some_and(|start| start > first) {
                return false;
            }
            if last <= span.last {
                return true;
            }
            first = span.last.next().expect("last follows span end");
        }
        false
    }
}
