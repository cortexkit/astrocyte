//! The short form of a Claude Code call that the ledger already has.
//!
//! A transcript never says that a call is finished. Lines of a call go on after
//! the one with its `stop_reason`, and a compaction copies old lines much later.
//! So every call of a file is remembered for as long as the file exists, and a
//! late line is compared with it. But once the ledger holds a call, a later line
//! can only repeat or contradict it, and for that the texts are not needed: each
//! of them must equal the late line's own text, or the line is refused.
//!
//! [`FinishedCall`] therefore keeps the numbers, and a digest of the texts. With
//! a late line that agrees, [`FinishedCalls::recall`] gives back the whole call,
//! and the reader treats it as if it had never been shortened.

use super::{CallAggregate, ClaudeCallUsage, ClaudeCodeCall, UsageRecord};
use crate::sessions::utils::short_digest;

/// The finished calls of one file.
#[derive(Debug, Default)]
pub(super) struct FinishedCalls {
    /// Sorted by key and without spare room: a hash table would need up to
    /// twice the memory for the same rows.
    rows: Vec<FinishedCall>,
    /// The few different stop reasons and speeds of this file.
    words: Vec<Box<str>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FinishedCall {
    /// Digest of the call key.
    key: [u8; 16],
    /// Digest of the texts that every line of the call must repeat.
    identity: [u8; 8],
    occurred_at_ms: i64,
    counters: [u32; COUNTERS],
    /// Milliseconds from `occurred_at_ms` to the terminal record.
    completed_after_ms: u32,
    source_line: u32,
    first_seen: u32,
    records: u32,
    /// One bit for each counter and time that is not absent.
    present: u8,
    /// Index into `words`, or `NO_WORD`.
    stop_reason: u8,
    /// Index into `words`, or `NO_WORD`.
    speed: u8,
    flags: u8,
    turns: u16,
}

const COUNTERS: usize = 6;
const OCCURRED: u8 = 1 << 6;
const COMPLETED: u8 = 1 << 7;
const NO_WORD: u8 = u8::MAX;
const SPLIT_FROM_TURNS: u8 = 1;
const SETTLED_BY_PAYER: u8 = 2;

/// What is known about the call a record names.
pub(super) enum Recalled {
    /// No finished call has this key.
    Unknown,
    /// The whole call, as it was before it was shortened.
    Call(Box<CallAggregate>),
    /// The payer settled the response; a late transcript line cannot change it.
    SettledByPayer,
    /// The record names another message, session, directory or model.
    Disagrees,
}

type Identity<'a> = [Option<&'a str>; 5];

fn identity_digest(texts: Identity<'_>) -> [u8; 8] {
    // JSON keeps absent and empty texts, and the borders between them, apart.
    let bytes = serde_json::to_vec(&texts).expect("texts are JSON");
    let digest = short_digest(&bytes);
    std::array::from_fn(|index| digest[index])
}

fn usage_counters(usage: &ClaudeCallUsage) -> [Option<u64>; COUNTERS] {
    // Destructured so that a new counter cannot be forgotten here.
    let ClaudeCallUsage {
        input,
        output,
        cache_read,
        cache_write_5m,
        cache_write_1h,
        cache_write_unsplit,
        // No count: `FinishedCall` has a field for it.
        split_from_turns: _,
    } = usage;
    [
        *input,
        *output,
        *cache_read,
        *cache_write_5m,
        *cache_write_1h,
        *cache_write_unsplit,
    ]
}

impl FinishedCall {
    fn has(&self, bit: u8) -> bool {
        self.present & bit != 0
    }
}

impl FinishedCalls {
    /// The short form of a call, or `None` for one that still waits to be handed
    /// over or does not fit, such as one with a counter above 32 bits. That call
    /// stays as it is.
    pub(super) fn shorten(&mut self, aggregate: &CallAggregate) -> Option<FinishedCall> {
        let CallAggregate {
            call,
            first_seen,
            emitted: true,
            changed: false,
        } = aggregate
        else {
            return None;
        };
        let ClaudeCodeCall {
            source_line,
            call_key,
            // Part of the key, so every line with this key repeats it.
            part_of: _,
            request_id,
            message_id,
            session_id,
            project_root,
            model,
            occurred_at_ms,
            completed_at_ms,
            stop_reason,
            settled_by_payer,
            usage,
            turns,
            speed,
            records,
        } = call;
        let mut present = 0;
        let mut counters = [0; COUNTERS];
        for (index, counter) in usage_counters(usage).into_iter().enumerate() {
            if let Some(counter) = counter {
                counters[index] = u32::try_from(counter).ok()?;
                present |= 1 << index;
            }
        }
        if occurred_at_ms.is_some() {
            present |= OCCURRED;
        }
        let mut completed_after_ms = 0;
        if let Some(completed) = completed_at_ms {
            let elapsed = completed.checked_sub((*occurred_at_ms)?)?;
            completed_after_ms = u32::try_from(elapsed).ok()?;
            present |= COMPLETED;
        }
        let numbers = (
            u32::try_from(*source_line).ok()?,
            u32::try_from(*first_seen).ok()?,
        );
        Some(FinishedCall {
            key: short_digest(call_key.as_bytes()),
            identity: identity_digest([
                request_id.as_deref(),
                message_id.as_deref(),
                session_id.as_deref(),
                project_root.as_deref(),
                model.as_deref(),
            ]),
            occurred_at_ms: occurred_at_ms.unwrap_or_default(),
            counters,
            completed_after_ms,
            source_line: numbers.0,
            first_seen: numbers.1,
            records: *records,
            present,
            stop_reason: self.word_index(stop_reason.as_deref())?,
            speed: self.word_index(speed.as_deref())?,
            flags: (u8::from(usage.split_from_turns) * SPLIT_FROM_TURNS)
                | (u8::from(*settled_by_payer) * SETTLED_BY_PAYER),
            turns: *turns,
        })
    }

    fn word_index(&mut self, word: Option<&str>) -> Option<u8> {
        let Some(word) = word else {
            return Some(NO_WORD);
        };
        let known = self.words.iter().position(|it| **it == *word);
        let index = known.unwrap_or(self.words.len());
        let index = u8::try_from(index).ok().filter(|index| *index != NO_WORD)?;
        if known.is_none() {
            self.words.push(word.into());
        }
        Some(index)
    }

    fn word(&self, index: u8) -> Option<String> {
        self.words
            .get(usize::from(index))
            .map(|word| word.to_string())
    }

    /// The finished call that `record` is a late line of.
    pub(super) fn recall(&self, record: &UsageRecord) -> Recalled {
        let Some(row) = self.get(&record.key) else {
            return Recalled::Unknown;
        };
        if row.flags & SETTLED_BY_PAYER != 0 {
            return Recalled::SettledByPayer;
        }
        let identity = identity_digest([
            record.request_id.as_deref(),
            record.message_id.as_deref(),
            record.session_id.as_deref(),
            record.project_root.as_deref(),
            record.model.as_deref(),
        ]);
        if row.identity != identity {
            return Recalled::Disagrees;
        }
        let counter = |index: usize| row.has(1 << index).then(|| u64::from(row.counters[index]));
        let occurred_at_ms = row.has(OCCURRED).then_some(row.occurred_at_ms);
        Recalled::Call(Box::new(CallAggregate {
            call: ClaudeCodeCall {
                source_line: row.source_line.into(),
                call_key: record.key.clone(),
                part_of: record.part_of.clone(),
                request_id: record.request_id.clone(),
                message_id: record.message_id.clone(),
                session_id: record.session_id.clone(),
                project_root: record.project_root.clone(),
                model: record.model.clone(),
                occurred_at_ms,
                completed_at_ms: row
                    .has(COMPLETED)
                    .then(|| row.occurred_at_ms + i64::from(row.completed_after_ms)),
                stop_reason: self.word(row.stop_reason),
                settled_by_payer: false,
                usage: ClaudeCallUsage {
                    input: counter(0),
                    output: counter(1),
                    cache_read: counter(2),
                    cache_write_5m: counter(3),
                    cache_write_1h: counter(4),
                    cache_write_unsplit: counter(5),
                    split_from_turns: row.flags & SPLIT_FROM_TURNS != 0,
                },
                turns: row.turns,
                speed: self.word(row.speed),
                records: row.records,
            },
            first_seen: row.first_seen.into(),
            emitted: true,
            changed: false,
        }))
    }

    fn get(&self, key: &str) -> Option<&FinishedCall> {
        let key = short_digest(key.as_bytes());
        let index = self.rows.binary_search_by_key(&key, |row| row.key).ok()?;
        Some(&self.rows[index])
    }

    pub(super) fn started(&self, key: &str) -> Option<i64> {
        let row = self.get(key)?;
        row.has(OCCURRED).then_some(row.occurred_at_ms)
    }

    /// Add calls, replacing the earlier form of those that are known.
    pub(super) fn add(&mut self, calls: Vec<FinishedCall>) {
        let known = self.rows.len();
        self.rows.reserve_exact(calls.len());
        for call in calls {
            match self.rows[..known].binary_search_by_key(&call.key, |row| row.key) {
                Ok(index) => self.rows[index] = call,
                Err(_) => self.rows.push(call),
            }
        }
        if self.rows.len() > known {
            // Stable sorting merges the long sorted part with the short new one.
            self.rows.sort_by_key(|row| row.key);
        }
        self.rows.shrink_to_fit();
    }

    pub(super) fn remove(&mut self, call_key: &str) {
        let key = short_digest(call_key.as_bytes());
        if let Ok(index) = self.rows.binary_search_by_key(&key, |row| row.key) {
            self.rows.remove(index);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_finished_call_takes_80_bytes() {
        assert_eq!(std::mem::size_of::<FinishedCall>(), 80);
    }

    fn aggregate() -> CallAggregate {
        CallAggregate {
            call: ClaudeCodeCall {
                source_line: 7,
                call_key: "req".into(),
                part_of: None,
                request_id: Some("req".into()),
                message_id: Some("msg".into()),
                session_id: None,
                project_root: Some(String::new()),
                model: Some("model".into()),
                occurred_at_ms: Some(1_000),
                completed_at_ms: Some(4_000),
                stop_reason: Some("end_turn".into()),
                settled_by_payer: false,
                usage: ClaudeCallUsage {
                    input: Some(0),
                    output: Some(u64::from(u32::MAX)),
                    cache_write_1h: Some(5),
                    split_from_turns: true,
                    ..ClaudeCallUsage::default()
                },
                turns: 2,
                speed: Some("fast".into()),
                records: 3,
            },
            first_seen: 2,
            emitted: true,
            changed: false,
        }
    }

    fn late_line(call: &ClaudeCodeCall) -> UsageRecord {
        UsageRecord {
            key: call.call_key.clone(),
            part_of: call.part_of.clone(),
            request_id: call.request_id.clone(),
            message_id: call.message_id.clone(),
            session_id: call.session_id.clone(),
            project_root: call.project_root.clone(),
            model: call.model.clone(),
            timestamp_ms: None,
            stop_reason: None,
            usage: ClaudeCallUsage::default(),
            turns: 0,
            speed: None,
            flat_counters_zero: false,
        }
    }

    #[test]
    fn a_late_line_gives_back_the_whole_call_or_none_of_it() {
        let whole = aggregate();
        let undated = {
            let mut undated = aggregate();
            undated.call.call_key = "undated".into();
            undated.call.occurred_at_ms = None;
            undated.call.completed_at_ms = None;
            undated.call.stop_reason = None;
            undated.call.speed = None;
            undated
        };
        let mut finished = FinishedCalls::default();
        let rows = [&whole, &undated].map(|call| finished.shorten(call).unwrap());
        finished.add(rows.into());
        for expected in [&whole, &undated] {
            let Recalled::Call(found) = finished.recall(&late_line(&expected.call)) else {
                panic!("the line names a finished call");
            };
            assert_eq!(format!("{found:?}"), format!("{expected:?}"));
        }
        // Absent and empty are different texts, and so is every other change.
        let changes: [fn(&mut UsageRecord); 5] = [
            |line| line.request_id = None,
            |line| line.message_id = Some("other".into()),
            |line| line.session_id = Some(String::new()),
            |line| line.project_root = None,
            |line| line.model = Some("Model".into()),
        ];
        for change in changes {
            let mut line = late_line(&whole.call);
            change(&mut line);
            assert!(matches!(finished.recall(&line), Recalled::Disagrees));
        }
        finished.remove("req");
        assert!(matches!(
            finished.recall(&late_line(&whole.call)),
            Recalled::Unknown
        ));
    }

    #[test]
    fn a_call_that_does_not_fit_stays_whole() {
        let changes: [fn(&mut CallAggregate); 6] = [
            |it| it.emitted = false,
            |it| it.changed = true,
            |it| it.call.usage.input = Some(u64::from(u32::MAX) + 1),
            |it| it.call.completed_at_ms = Some(i64::from(u32::MAX) + 1_001),
            |it| it.call.completed_at_ms = Some(999),
            |it| it.call.source_line = u64::MAX,
        ];
        for change in changes {
            let mut call = aggregate();
            change(&mut call);
            assert_eq!(FinishedCalls::default().shorten(&call), None);
        }
        let mut finished = FinishedCalls::default();
        for reason in 0..300 {
            let mut call = aggregate();
            call.call.stop_reason = Some(reason.to_string());
            // The call's speed takes one of the 255 places.
            assert_eq!(finished.shorten(&call).is_some(), reason < 254);
        }
    }
}
