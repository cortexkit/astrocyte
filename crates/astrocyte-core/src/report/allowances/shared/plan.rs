use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::super::{MAX_KEYS, MAX_MONTHS};
use super::{json_string_bytes, CalendarPart, CalendarRequest, Error, EvidenceRequest, Month};
use crate::allowance::Days;

#[cfg(test)]
mod tests;

pub const MAX_MONTHS_PER_CREDENTIAL: usize = 1200;
pub const MAX_PAIRS: usize = 65_536;

/// A key from the caller's snapshot of eligible retained managed usage.
/// The caller keeps computer IDs to exclude live responders at reduction time.
#[derive(Clone, Copy, Debug)]
pub struct RetainedUsage<'a> {
    pub credential: &'a str,
    pub month: Month,
    pub days: &'a Days,
}

impl RetainedUsage<'_> {
    pub(super) fn positive(&self) -> bool {
        self.days.values().any(|&quantity| quantity > 0)
    }
}

#[derive(Debug)]
pub struct EvidencePlan {
    pub(super) calendar_zone: chrono_tz::Tz,
    requests: Vec<EvidenceRequest>,
}

impl EvidencePlan {
    /// Validate one calendar against all the evidence plan limits, before
    /// admitting it to the union. No credential text is copied by this check.
    pub fn check_calendar(
        calendar: &CalendarRequest,
        part: &CalendarPart,
        frame_limit: usize,
        header_len: usize,
    ) -> Result<(), Error> {
        Self::check_periods(calendar, periods(part), frame_limit, header_len)
    }

    pub(super) fn check_periods<'a>(
        calendar: &CalendarRequest,
        periods: impl Iterator<Item = Candidate<'a>>,
        frame_limit: usize,
        header_len: usize,
    ) -> Result<(), Error> {
        compile(calendar, [periods], [], frame_limit, header_len).map(|_| ())
    }

    /// Combine the local and individually checked peer calendars with every
    /// positive retained candidate, then check the complete union at once.
    pub fn new<'a>(
        calendar: &CalendarRequest,
        calendars: impl IntoIterator<Item = &'a CalendarPart>,
        retained: impl IntoIterator<Item = RetainedUsage<'a>>,
        frame_limit: usize,
        header_len: usize,
    ) -> Result<Self, Error> {
        let (keys, batches) = compile(
            calendar,
            calendars.into_iter().map(periods),
            retained,
            frame_limit,
            header_len,
        )?;
        let keys: Vec<Arc<str>> = keys.iter().map(|key| Arc::from(key.credential)).collect();
        let calendar_zone = calendar.time_zone();
        let requests = batches
            .into_iter()
            .map(|batch| {
                EvidenceRequest::planned(
                    calendar_zone,
                    batch.first,
                    batch.last,
                    batch
                        .keys
                        .into_iter()
                        .map(|id| Arc::clone(&keys[id]))
                        .collect(),
                )
            })
            .collect();
        Ok(Self {
            calendar_zone,
            requests,
        })
    }

    pub fn requests(&self) -> &[EvidenceRequest] {
        &self.requests
    }
}

type Interval = (Month, Month);
type Candidate<'a> = (&'a str, Month, Month);

fn periods(part: &CalendarPart) -> impl Iterator<Item = Candidate<'_>> {
    part.periods
        .iter()
        .map(|period| (period.credential.as_ref(), period.first, period.last))
}

struct Key<'a> {
    credential: &'a str,
    encoded_bytes: usize,
    intervals: Vec<Interval>,
}

fn compile<'a, P: Iterator<Item = Candidate<'a>>>(
    calendar: &CalendarRequest,
    calendars: impl IntoIterator<Item = P>,
    retained: impl IntoIterator<Item = RetainedUsage<'a>>,
    frame_limit: usize,
    header_len: usize,
) -> Result<(Vec<Key<'a>>, Vec<Batch>), Error> {
    let mut candidates = BTreeMap::<&str, Vec<Interval>>::new();
    for periods in calendars {
        let mut periods: Vec<_> = periods.take(super::MAX_PERIODS + 1).collect();
        if periods.len() > super::MAX_PERIODS {
            return Err(Error::TooLarge);
        }
        periods.sort_unstable();
        let mut prior = None::<(&str, Month)>;
        for (key, first, last) in periods {
            if key.is_empty() || first > last || !calendar.covers(first, last) {
                return Err(Error::Invalid("invalid shared allowance calendar period"));
            }
            if prior.is_some_and(|(key_before, end)| {
                key == key_before && (first <= end || end.next() == Some(first))
            }) {
                return Err(Error::Invalid(
                    "shared allowance calendar periods overlap or touch",
                ));
            }
            candidates.entry(key).or_default().push((first, last));
            prior = Some((key, last));
        }
    }
    for usage in retained {
        if usage.positive() && calendar.covers(usage.month, usage.month) {
            if usage.credential.is_empty() {
                return Err(Error::Invalid("empty retained allowance credential"));
            }
            candidates
                .entry(usage.credential)
                .or_default()
                .push((usage.month, usage.month));
        }
    }
    let keys = bounded_keys(candidates, frame_limit)?;
    let zone = calendar.time_zone().name();
    let empty_body_bytes = empty_body_bytes(zone)?;
    let batches = batch(&keys, empty_body_bytes, frame_limit, header_len)?;
    Ok((keys, batches))
}

fn bounded_keys(
    candidates: BTreeMap<&str, Vec<Interval>>,
    limit: usize,
) -> Result<Vec<Key<'_>>, Error> {
    let mut pairs = 0;
    let mut bytes = 0;
    let mut keys = Vec::new();
    for (credential, mut intervals) in candidates {
        intervals.sort_unstable();
        let mut disjoint = Vec::<Interval>::new();
        for (first, last) in intervals {
            if let Some(prior) = disjoint
                .last_mut()
                .filter(|prior| first <= prior.1 || prior.1.next() == Some(first))
            {
                prior.1 = prior.1.max(last);
            } else {
                disjoint.push((first, last));
            }
        }
        // Check the union from interval lengths before enumerating key-months
        // or building any batches. A long reference is measured only once.
        let months = disjoint.iter().try_fold(0, |total, (first, last)| {
            let count = first.months_through(*last).ok_or(Error::TooLarge)?;
            bounded_add(total, count, MAX_MONTHS_PER_CREDENTIAL)
        })?;
        pairs = bounded_add(pairs, months, MAX_PAIRS)?;
        let encoded_bytes = json_string_bytes(credential).ok_or(Error::TooLarge)?;
        bytes = bounded_add(
            bytes,
            encoded_bytes.checked_mul(months).ok_or(Error::TooLarge)?,
            limit,
        )?;
        keys.push(Key {
            credential,
            encoded_bytes,
            intervals: disjoint,
        });
    }
    Ok(keys)
}

fn bounded_add(left: usize, right: usize, limit: usize) -> Result<usize, Error> {
    left.checked_add(right)
        .filter(|&sum| sum <= limit)
        .ok_or(Error::TooLarge)
}

// Every month string is exactly seven bytes. Count the complete request with
// an empty credential array, replacing the empty zone with the encoded zone.
fn empty_body_bytes(zone: &str) -> Result<usize, Error> {
    const EMPTY_BODY: &str = r#"{"method":"spend.share.read","params":{"v":1,"part":"allowance_evidence","origin":"cortexkit","time_zone":"","first":"0001-01","last":"0001-01","credentials":[]}}"#;
    (EMPTY_BODY.len() - 2)
        .checked_add(json_string_bytes(zone).ok_or(Error::TooLarge)?)
        .ok_or(Error::TooLarge)
}

struct Batch {
    first: Month,
    last: Month,
    keys: Vec<usize>,
}

fn batch(
    keys: &[Key<'_>],
    overhead: usize,
    frame_limit: usize,
    header_len: usize,
) -> Result<Vec<Batch>, Error> {
    // Walk interval endpoints using only key indices. Skip empty gaps, and
    // retain text references just once, after preflighting all the batches.
    let mut events = BTreeMap::<Month, Vec<(usize, bool)>>::new();
    for (id, key) in keys.iter().enumerate() {
        for &(first, last) in &key.intervals {
            events.entry(first).or_default().push((id, true));
            if let Some(after) = last.next() {
                events.entry(after).or_default().push((id, false));
            }
        }
    }
    let mut active = BTreeSet::new();
    let mut previous = BTreeMap::<Vec<usize>, usize>::new();
    let mut batches = Vec::<Batch>::new();
    let mut total_bytes = 0;
    let mut month = events.first_key_value().map(|(&month, _)| month);
    while let Some(at) = month {
        for (id, starts) in events.remove(&at).into_iter().flatten() {
            if starts {
                active.insert(id);
            } else {
                active.remove(&id);
            }
        }
        let mut current = BTreeMap::new();
        let mut ids = active.iter().copied().peekable();
        while ids.peek().is_some() {
            let chunk: Vec<_> = ids.by_ref().take(MAX_KEYS).collect();
            let extended = previous.remove(chunk.as_slice()).filter(|&i| {
                let batch = &batches[i];
                batch.last.next() == Some(at)
                    && batch.first.months_through(at).is_some_and(|count| {
                        u32::try_from(count).is_ok_and(|count| count <= MAX_MONTHS)
                    })
            });
            let index = if let Some(index) = extended {
                batches[index].last = at;
                index
            } else {
                let start_bytes = bounded_add(overhead, chunk.len() - 1, frame_limit)?;
                let body_bytes = chunk.iter().try_fold(start_bytes, |total, &id| {
                    bounded_add(total, keys[id].encoded_bytes, frame_limit)
                })?;
                bounded_add(body_bytes, header_len, frame_limit)?;
                total_bytes = bounded_add(total_bytes, body_bytes, frame_limit)?;
                let index = batches.len();
                batches.push(Batch {
                    first: at,
                    last: at,
                    keys: chunk.clone(),
                });
                index
            };
            current.insert(chunk, index);
        }
        previous = current;
        month = if active.is_empty() {
            events.first_key_value().map(|(&month, _)| month)
        } else {
            at.next()
        };
    }
    Ok(batches)
}
