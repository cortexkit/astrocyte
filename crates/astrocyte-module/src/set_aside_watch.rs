//! Notices when most of what a source newly writes can't be read.
//!
//! One bad record is set aside and reading goes on, so a drain that sets every
//! record aside still commits and counts as a success. When a program changes
//! the form of its records, spending is therefore missing while every drain
//! succeeds. This watch counts, per source, the records of the last hour whose
//! spending is missing against the ones that were recorded, and gives health a
//! sentence for the person when the missing ones win.
//!
//! It is kept apart from `producer_degraded`, which every healthy drain clears.
//! It lives in memory only: after a restart a record that was set aside before
//! is not new, so an old problem does not raise the alarm again.

use std::{
    collections::BTreeMap,
    sync::{Mutex, MutexGuard},
};

use crate::refresher::SetAsideRecord;

/// How far back records count.
const WINDOW_MS: u64 = 60 * 60 * 1_000;
/// Records are counted per minute, because one drain can set tens of thousands
/// aside. One can therefore stop counting up to a minute before its hour ends.
const BUCKET_MS: i64 = 60 * 1_000;
/// A few bad records are normal, also for a source that writes little.
const MIN_MISSING: u64 = 10;

#[derive(Clone, Copy, Default)]
struct Counts {
    missing: u64,
    recorded: u64,
}

impl Counts {
    /// The comparison keeps the first read of a long history with some old
    /// broken entries from raising an alarm.
    fn degraded(self) -> bool {
        self.missing >= MIN_MISSING && self.missing > self.recorded
    }
}

/// Counts by the start of their minute.
type Buckets = BTreeMap<i64, Counts>;

#[derive(Default)]
pub(crate) struct SetAsideWatch(Mutex<BTreeMap<String, Buckets>>);

impl SetAsideWatch {
    /// Count what one committed write recorded for the first time and what it
    /// set aside for the first time. A record whose spending is not missing,
    /// for example because its call is already in the ledger, doesn't count.
    pub(crate) fn note(
        &self,
        source_key: &str,
        now_ms: i64,
        newly_seen: &[SetAsideRecord],
        newly_recorded: usize,
    ) {
        let missing = newly_seen.iter().filter(|r| r.spending_missing).count();
        if missing == 0 && newly_recorded == 0 {
            return;
        }
        let mut sources = self.sources();
        let buckets = sources.entry(source_key.to_owned()).or_default();
        buckets.retain(|start, _| in_window(*start, now_ms));
        let counts = buckets
            .entry(now_ms - now_ms.rem_euclid(BUCKET_MS))
            .or_default();
        counts.missing = counts.missing.saturating_add(count(missing));
        counts.recorded = counts.recorded.saturating_add(count(newly_recorded));
    }

    /// Everything counted for a source that is still remembered: missing, recorded.
    #[cfg(test)]
    pub(crate) fn counted(&self, source_key: &str) -> (u64, u64) {
        self.sources().get(source_key).map_or((0, 0), |buckets| {
            buckets
                .values()
                .fold((0, 0), |(missing, recorded), counts| {
                    (missing + counts.missing, recorded + counts.recorded)
                })
        })
    }

    /// Drop what is known of a source that is no longer read.
    pub(crate) fn forget(&self, source_key: &str) {
        self.sources().remove(source_key);
    }

    /// What to tell the person about the hour before `now_ms`, or `None` when
    /// every source is fine. The age is judged here and not when a drain runs,
    /// so a source that went quiet clears too.
    pub(crate) fn degraded_reason(&self, now_ms: i64) -> Option<String> {
        let sentences = self
            .unread(now_ms)
            .into_iter()
            .map(|(source_key, hour)| sentence(&source_key, hour))
            .collect::<Vec<_>>();
        (!sentences.is_empty()).then(|| {
            format!(
                "{} Updating CortexKit usually fixes this.",
                sentences.join(" ")
            )
        })
    }

    /// The sources whose spending of the last hour is mostly missing.
    pub(crate) fn unread_sources(&self, now_ms: i64) -> Vec<String> {
        self.unread(now_ms)
            .into_iter()
            .map(|(key, _)| key)
            .collect()
    }

    fn unread(&self, now_ms: i64) -> Vec<(String, Counts)> {
        self.sources()
            .iter()
            .filter_map(|(source_key, buckets)| {
                let mut hour = Counts::default();
                for (_, counts) in buckets.iter().filter(|(at, _)| in_window(**at, now_ms)) {
                    hour.missing = hour.missing.saturating_add(counts.missing);
                    hour.recorded = hour.recorded.saturating_add(counts.recorded);
                }
                hour.degraded().then(|| (source_key.clone(), hour))
            })
            .collect()
    }

    fn sources(&self) -> MutexGuard<'_, BTreeMap<String, Buckets>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Measured in both directions, so counts from a clock that was far ahead don't
/// stay until the corrected clock catches up.
fn in_window(start_ms: i64, now_ms: i64) -> bool {
    now_ms.abs_diff(start_ms) < WINDOW_MS
}

fn count(records: usize) -> u64 {
    u64::try_from(records).unwrap_or(u64::MAX)
}

fn sentence(source_key: &str, hour: Counts) -> String {
    let consequence = if source_key == crate::refresher::thalamus_payer_source::SOURCE_KEY {
        // Most of these records only say who paid for a call that a transcript
        // reader records, so the call itself is not missing.
        "who paid for some calls is unknown and some spending may be missing"
    } else {
        "their spending is missing"
    };
    format!(
        "{}: {} of {} new records in the last hour could not be read, so {consequence}.",
        display_name(source_key),
        grouped(hour.missing),
        grouped(hour.missing.saturating_add(hour.recorded)),
    )
}

/// The name a person knows a source by. A source without one shows its key.
pub(crate) fn display_name(source_key: &str) -> &str {
    match source_key {
        "broca" => "Model Runner",
        "claude-code" => "Claude Code",
        "claude-code-thalamus" => "Claude Code in Third-Party Harnesses",
        "codex" => "Codex",
        "colliculus" => "Voice and Media",
        "gemini" => "Gemini CLI",
        "goose" => "Goose",
        // Kimi CLI and its successor, Kimi Code.
        "kimi" => "Kimi",
        "omp" => "Oh My Pi",
        "opencode" => "OpenCode",
        "opencode-thalamus" => "OpenCode in Third-Party Harnesses",
        "opencode-v2" => "OpenCode 2",
        "pi" => "Pi",
        "pi-thalamus" => "Pi in Third-Party Harnesses",
        "thalamus-payer" => "Third-Party Harnesses",
        key => key,
    }
}

/// `1277` as `1,277`.
fn grouped(number: u64) -> String {
    let digits = number.to_string();
    let mut text = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index != 0 && (digits.len() - index).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

#[cfg(test)]
#[path = "set_aside_watch_tests.rs"]
mod tests;
