//! Output speed: how many tokens all agents produced in the last minute, five
//! minutes and hour, and how fast one answer of each model was written. Served
//! as `usage.speed.read`.
//!
//! Answers come from memory only, so an app can ask every few seconds without
//! touching the database or waiting for a write. The memory holds one small
//! entry per model step of the last hour. Three places fill it:
//!
//! - a runner's `step.finished.v1` event, counted before the event waits for
//!   the store's writer (`announced`);
//! - every row the live step feed gains, which brings in the steps that only a
//!   harness file knows, recorded counts and service levels (`fed`);
//! - the feed's last hour, once after a start (`load`), while the other two
//!   already add steps.
//!
//! A step counts whole at one moment, never spread over its duration.
//!
//! Lock order: a store connection before this module's lock, never the other
//! way round.

use std::collections::hash_map::RandomState;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::{Arc, Mutex, MutexGuard};

use astrocyte_core::cache_diagnostics::{served_output, StepCounts};
use astrocyte_core::rewrite_evidence::Evidence;
use astrocyte_core::step_feed::RunnerStep;
use rusqlite::Connection;
use serde::{de::IgnoredAny, Deserialize, Serialize};

use crate::ops::decode::{typed, Refusal};
use crate::state::SharedState;

/// The windows served, shortest first.
const WINDOWS_MS: [i64; 3] = [60_000, 5 * 60_000, HOUR_MS];
const HOUR_MS: i64 = 60 * 60_000;

/// A step known only from a harness file counts when it is recorded if it
/// happened less than this long ago. An older one counts at its own time, so
/// reading old history never looks like speed.
const JUST_HAPPENED_MS: i64 = 2 * 60_000;

/// Steps kept at most. At 55 steps a second the whole hour fits; at more, the
/// oldest are dropped and `covered_ms` says how far back the rest reaches.
const MAX_STEPS: usize = 200_000;

/// How often steps older than an hour are removed.
const PRUNE_EVERY_MS: i64 = 10_000;

/// In a shorter answer the wait for the first token weighs too much.
const MIN_ANSWER_TOKENS: u64 = 300;
/// Fewer answers than this are not worth a figure.
const MIN_ANSWERS: u64 = 3;

/// The feed's harness name of both OpenCode versions.
const OPENCODE: &str = "opencode";

/// Sources whose records never become feed rows: the Model Runner's store and
/// the media feed hold no harness steps, and Goose's requests don't go to the
/// feed. How far they are read says nothing about missing steps.
const SOURCES_WITHOUT_STEPS: [&str; 3] = ["broca", "colliculus", "goose"];

/// The sources that have not finished a read begun after `?1`, or left known
/// records behind in it. `pending_unknown` doesn't count: it stays set for hours
/// while a large history is read again, and says nothing about new steps, which
/// are read meanwhile. `consumed_ordinal` isn't compared with
/// `high_water_ordinal` either, because during such a read it stays far behind
/// until the last page.
const BEHIND_SQL: &str = "SELECT source_key FROM source_runtime
     WHERE last_success_ms IS NULL OR last_success_ms<?1 OR pending_known>0";

const LAST_HOUR_SQL: &str = "SELECT f.harness,f.step_ref,f.source,f.row_json,e.facts_json
     FROM step_feed f
     LEFT JOIN step_evidence e ON e.harness=f.harness AND e.step_ref=f.step_ref
     WHERE f.committed_at_ms>=?1 ORDER BY f.committed_at_ms DESC,f.feed_cursor DESC";

/// The `usage.speed.read` params: none.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SpeedReadRequest {}

#[derive(Debug, PartialEq, Serialize)]
struct SpeedReply {
    as_of_ms: i64,
    /// Whether runners' step events are arriving now.
    live: bool,
    windows: Vec<WindowReply>,
}

#[derive(Debug, PartialEq, Serialize)]
struct WindowReply {
    window_ms: i64,
    /// How much of the window is known without a hole. Every other figure of
    /// the window counts only this part.
    covered_ms: i64,
    steps: u64,
    steps_without_output: u64,
    output_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    tokens_per_second: Option<f64>,
    input_tokens: u64,
    cached_input_tokens: u64,
    models: Vec<ModelReply>,
}

#[derive(Debug, PartialEq, Serialize)]
struct ModelReply {
    #[serde(skip_serializing_if = "Option::is_none")]
    provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    service_tier: Option<String>,
    steps: u64,
    output_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    tokens_per_second: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    answer_tokens_per_second: Option<f64>,
    answers_measured: u64,
}

/// A number that may be unreported, in eight bytes. Unreported is never zero.
#[derive(Clone, Copy, Debug)]
struct Reported(u64);

impl Reported {
    const UNKNOWN: Self = Self(u64::MAX);

    fn get(self) -> Option<u64> {
        (self.0 != u64::MAX).then_some(self.0)
    }

    fn or(self, other: Self) -> Self {
        if self.0 == u64::MAX {
            other
        } else {
            self
        }
    }
}

impl From<Option<u64>> for Reported {
    fn from(value: Option<u64>) -> Self {
        value.map_or(Self::UNKNOWN, |value| Self(value.min(u64::MAX - 1)))
    }
}

/// A prompt and the part of it read from a cache, always as one source reported
/// both. With the two taken from different sources, the part could be larger than
/// the whole.
#[derive(Clone, Copy, Debug)]
struct Prompt {
    /// The whole prompt, unknown when no part of it was reported.
    tokens: Reported,
    cached: Reported,
}

impl Prompt {
    fn of(counts: StepCounts) -> Self {
        let any_reported =
            counts.input.is_some() || counts.cache_read.is_some() || counts.cache_write.is_some();
        Self {
            tokens: any_reported.then(|| counts.prompt()).into(),
            cached: counts.cache_read.into(),
        }
    }

    fn is_reported(self) -> bool {
        self.tokens.get().is_some()
    }
}

/// One model step. Kept small: an hour can hold a hundred thousand of them.
#[derive(Clone, Copy, Debug)]
struct Step {
    /// The moment the step counts at.
    at_ms: i64,
    output: Reported,
    prompt: Prompt,
    /// From sending the request to the last content. It includes the wait for
    /// the first token, and so also reasoning that is counted as output but
    /// never streamed. The time between the first and the last content would
    /// miss that, and is nearly zero for a reply that arrives in one piece.
    answer_ms: Reported,
    /// Index into `Rows`.
    row: u32,
    /// The counts come from the recorded step, which outranks the event's.
    recorded: bool,
    /// A request that only kept a cache alive. It is kept so that its recorded
    /// row is not counted as an answer later.
    warm_up: bool,
    /// The step ended normally and none of its counts is an estimate.
    whole_answer: bool,
}

/// What one reply row stands for.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct RowName {
    provider: Option<String>,
    model: Option<String>,
    /// Absent for the standard level and for an unknown one.
    service_tier: Option<String>,
}

/// Row names shared by all steps. Names are never removed: a computer uses a
/// few dozen models.
#[derive(Default)]
struct Rows {
    ids: HashMap<Arc<RowName>, u32>,
    names: Vec<Arc<RowName>>,
}

impl Rows {
    fn id(&mut self, name: RowName) -> u32 {
        if let Some(id) = self.ids.get(&name) {
            return *id;
        }
        let id = u32::try_from(self.names.len()).expect("fewer row names than u32 holds");
        let name = Arc::new(name);
        self.names.push(Arc::clone(&name));
        self.ids.insert(name, id);
        id
    }

    /// The row of a step after `Memory::learn` took over `facts`.
    fn moved(&mut self, row: u32, facts: &Facts<'_>, outranks: bool) -> u32 {
        let current = &self.names[usize::try_from(row).expect("u32 fits usize")];
        let pick = |new: Option<&str>, old: &Option<String>| match new {
            Some(new) if outranks || old.is_none() => Some(new.to_owned()),
            _ => old.clone(),
        };
        let name = RowName {
            provider: pick(facts.provider, &current.provider),
            model: pick(facts.model, &current.model),
            service_tier: match facts.level {
                Some(level) => unusual_level(level),
                None => current.service_tier.clone(),
            },
        };
        self.id(name)
    }
}

fn unusual_level(level: &str) -> Option<String> {
    (level != "standard").then(|| level.to_owned())
}

/// What an event or a feed row says about a step.
struct Facts<'a> {
    /// The step was read from a harness file. Its counts outrank those of a
    /// runner's event.
    recorded: bool,
    output: Option<u64>,
    prompt: Prompt,
    provider: Option<&'a str>,
    model: Option<&'a str>,
    /// `standard` included.
    level: Option<&'a str>,
}

/// The feed row members used here. `output` already includes reasoning.
#[derive(Deserialize)]
struct FeedRow {
    occurred_at_ms: i64,
    provider: Option<String>,
    model: Option<String>,
    /// The level the provider stated.
    service_tier_served: Option<String>,
    /// The level asked for.
    service_tier_applied: Option<String>,
    input: Option<u64>,
    cache_read: Option<u64>,
    cache_write: Option<u64>,
    output: Option<u64>,
    finish: Option<String>,
    estimated: Option<Vec<IgnoredAny>>,
}

impl FeedRow {
    fn facts(&self, from_file: bool) -> Facts<'_> {
        Facts {
            recorded: from_file,
            output: self.output,
            prompt: Prompt::of(StepCounts {
                input: self.input,
                cache_read: self.cache_read,
                cache_write: self.cache_write,
                several_turns: false,
            }),
            provider: self.provider.as_deref(),
            model: self.model.as_deref(),
            level: self
                .service_tier_served
                .as_deref()
                .or(self.service_tier_applied.as_deref()),
        }
    }

    fn cut_short(&self) -> bool {
        self.estimated
            .as_ref()
            .is_some_and(|names| !names.is_empty())
            || self.finish.as_deref().is_some_and(cut_short)
    }
}

/// Whether a step with this finish reason was stopped or failed. A runner step
/// without a finish reason carries its status here instead.
fn cut_short(finish: &str) -> bool {
    matches!(
        finish,
        "aborted" | "cancelled" | "error" | "failed" | "interrupted"
    )
}

/// A row the live step feed gained.
pub(crate) struct FedStep {
    harness: String,
    step_ref: String,
    from_file: bool,
    row: FeedRow,
}

impl FedStep {
    /// The feed row stored as `row_json`, or `None` when it does not decode.
    pub(crate) fn decode(
        harness: String,
        step_ref: String,
        source: &str,
        row_json: &str,
    ) -> Option<Self> {
        Some(Self {
            harness,
            step_ref,
            from_file: source == "file",
            row: serde_json::from_str(row_json).ok()?,
        })
    }
}

/// A step's identity, `(harness, step_ref)`, as two independent hashes. With
/// randomly keyed 128 bits, two of an hour's steps never share one in practice.
type StepKey = (u64, u64);

#[derive(Default)]
struct Memory {
    steps: HashMap<StepKey, Step>,
    rows: Rows,
    pruned_at_ms: i64,
    /// Since when runners' events have been arriving without a break.
    attached_at_ms: Option<i64>,
    /// Whether the readers have since recorded what was missed before
    /// `attached_at_ms`.
    caught_up: bool,
    /// The start of what is known once the readers have caught up: the loaded
    /// hour, or the first attachment when nothing could be loaded.
    known_from_ms: Option<i64>,
    /// The newest step dropped for lack of room.
    dropped_through_ms: i64,
}

impl Memory {
    /// The moment since when no step is missing, or `None` while steps are
    /// being missed.
    fn covered_from(&self) -> Option<i64> {
        let attached = self.attached_at_ms?;
        let from = if self.caught_up {
            self.known_from_ms.unwrap_or(attached)
        } else {
            attached
        };
        Some(from.max(self.dropped_through_ms))
    }

    /// Where a step known only from a harness file counts. One that ended
    /// before the runners' events were followed fills the hole there, so it
    /// keeps its own time however recent it is.
    fn recorded_at(&self, own_ms: i64, now_ms: i64) -> i64 {
        let before_attaching = self.attached_at_ms.is_some_and(|at| own_ms <= at);
        if now_ms.saturating_sub(own_ms) < JUST_HAPPENED_MS && !before_attaching {
            now_ms
        } else {
            own_ms
        }
    }

    fn put(&mut self, key: StepKey, step: Step, now_ms: i64) {
        let oldest = now_ms.saturating_sub(HOUR_MS);
        if step.at_ms <= oldest || step.at_ms <= self.dropped_through_ms {
            // An event can move a step already counted out of the hour.
            self.steps.remove(&key);
            return;
        }
        if now_ms.abs_diff(self.pruned_at_ms) >= PRUNE_EVERY_MS.unsigned_abs() {
            self.steps.retain(|_, step| step.at_ms > oldest);
            self.pruned_at_ms = now_ms;
        }
        if self.steps.len() >= MAX_STEPS {
            // Drop a quarter at once, so making room stays rare.
            let mut times: Vec<i64> = self.steps.values().map(|step| step.at_ms).collect();
            let (_, cut, _) = times.select_nth_unstable(MAX_STEPS / 4);
            let cut = *cut;
            self.steps.retain(|_, step| step.at_ms > cut);
            self.dropped_through_ms = cut;
        }
        self.steps.insert(key, step);
    }

    /// Add `facts` to a step already counted. Known facts replace the step's
    /// when `outranks`, and otherwise only fill in missing ones. The prompt is
    /// taken over whole or not at all: from a record always, even where it lacks
    /// a count, and from an event only while the step has no record.
    fn learn(&mut self, step: &mut Step, facts: &Facts<'_>, outranks: bool) {
        let pick = |new: Option<u64>, old: Reported| {
            if outranks {
                Reported::from(new).or(old)
            } else {
                old.or(new.into())
            }
        };
        step.output = pick(facts.output, step.output);
        let event_counts = !step.recorded
            && facts.prompt.is_reported()
            && (outranks || !step.prompt.is_reported());
        if facts.recorded || event_counts {
            step.prompt = facts.prompt;
        }
        step.row = self.rows.moved(step.row, facts, outranks);
    }

    /// Take over what a feed row says about the step `known`.
    fn correct(&mut self, key: StepKey, mut known: Step, row: &FeedRow, from_file: bool, now: i64) {
        self.learn(&mut known, &row.facts(from_file), from_file);
        known.recorded |= from_file;
        known.whole_answer &= !row.cut_short();
        self.put(key, known, now);
    }

    fn new_step(&mut self, at_ms: i64, facts: &Facts<'_>) -> Step {
        Step {
            at_ms,
            output: facts.output.into(),
            prompt: facts.prompt,
            answer_ms: Reported::UNKNOWN,
            row: self.rows.id(RowName {
                provider: facts.provider.map(str::to_owned),
                model: facts.model.map(str::to_owned),
                service_tier: facts.level.and_then(unusual_level),
            }),
            recorded: facts.recorded,
            warm_up: false,
            whole_answer: false,
        }
    }

    fn reply(&self, now_ms: i64) -> SpeedReply {
        let covered_from = self.covered_from().unwrap_or(now_ms).min(now_ms);
        // Exclusive starts. A shorter window never starts before a longer one.
        let starts = WINDOWS_MS.map(|window| now_ms.saturating_sub(window).max(covered_from));
        // Count each step in the shortest window holding it, then add every
        // window to the next longer one.
        let mut sums = vec![[RowSums::default(); WINDOWS_MS.len()]; self.rows.names.len()];
        for step in self.steps.values() {
            if step.warm_up || step.at_ms > now_ms {
                continue;
            }
            if let Some(window) = starts.iter().position(|start| step.at_ms > *start) {
                sums[usize::try_from(step.row).expect("u32 fits usize")][window].count(step);
            }
        }
        for row in &mut sums {
            for window in 1..row.len() {
                let shorter = row[window - 1];
                row[window].add(&shorter);
            }
        }
        let windows = (0..WINDOWS_MS.len())
            .map(|window| {
                let rows = sums
                    .iter()
                    .zip(&self.rows.names)
                    .map(|(sums, name)| (&sums[window], name.as_ref()))
                    .filter(|(sums, _)| sums.steps > 0)
                    .collect();
                window_reply(WINDOWS_MS[window], now_ms - starts[window], rows)
            })
            .collect();
        SpeedReply {
            as_of_ms: now_ms,
            live: self.attached_at_ms.is_some(),
            windows,
        }
    }
}

/// The answers whose speed is measured.
#[derive(Clone, Copy, Debug, Default)]
struct Answers {
    count: u64,
    tokens: u64,
    ms: u64,
}

impl Answers {
    fn count(&mut self, tokens: u64, ms: Reported) {
        if let Some(ms) = ms.get().filter(|ms| *ms > 0) {
            self.count += 1;
            self.tokens = self.tokens.saturating_add(tokens);
            self.ms = self.ms.saturating_add(ms);
        }
    }

    fn add(&mut self, other: &Self) {
        self.count += other.count;
        self.tokens = self.tokens.saturating_add(other.tokens);
        self.ms = self.ms.saturating_add(other.ms);
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct RowSums {
    steps: u64,
    steps_without_output: u64,
    output: u64,
    prompt: u64,
    cached: u64,
    answers: Answers,
}

impl RowSums {
    fn count(&mut self, step: &Step) {
        self.steps += 1;
        let Prompt { tokens, cached } = step.prompt;
        self.prompt = self.prompt.saturating_add(tokens.get().unwrap_or(0));
        self.cached = self.cached.saturating_add(cached.get().unwrap_or(0));
        let Some(output) = step.output.get() else {
            self.steps_without_output += 1;
            return;
        };
        self.output = self.output.saturating_add(output);
        if step.whole_answer && output >= MIN_ANSWER_TOKENS {
            self.answers.count(output, step.answer_ms);
        }
    }

    fn add(&mut self, other: &Self) {
        self.steps += other.steps;
        self.steps_without_output += other.steps_without_output;
        self.output = self.output.saturating_add(other.output);
        self.prompt = self.prompt.saturating_add(other.prompt);
        self.cached = self.cached.saturating_add(other.cached);
        self.answers.add(&other.answers);
    }
}

fn window_reply(
    window_ms: i64,
    covered_ms: i64,
    mut rows: Vec<(&RowSums, &RowName)>,
) -> WindowReply {
    rows.sort_by(|(left, left_name), (right, right_name)| {
        right
            .output
            .cmp(&left.output)
            .then_with(|| left_name.cmp(right_name))
    });
    let mut total = RowSums::default();
    for (sums, _) in &rows {
        total.add(sums);
    }
    let covered = u64::try_from(covered_ms).unwrap_or(0);
    WindowReply {
        window_ms,
        covered_ms,
        steps: total.steps,
        steps_without_output: total.steps_without_output,
        output_tokens: total.output,
        tokens_per_second: per_second(total.output, covered),
        input_tokens: total.prompt,
        cached_input_tokens: total.cached,
        models: rows
            .into_iter()
            .map(|(sums, name)| {
                let answers = &sums.answers;
                ModelReply {
                    provider: name.provider.clone(),
                    model: name.model.clone(),
                    service_tier: name.service_tier.clone(),
                    steps: sums.steps,
                    output_tokens: sums.output,
                    tokens_per_second: per_second(sums.output, covered),
                    answer_tokens_per_second: (answers.count >= MIN_ANSWERS)
                        .then(|| per_second(answers.tokens, answers.ms))
                        .flatten(),
                    answers_measured: answers.count,
                }
            })
            .collect(),
    }
}

/// `tokens` per second over `ms`, rounded to one decimal place, or `None` over
/// no time at all.
fn per_second(tokens: u64, ms: u64) -> Option<f64> {
    if ms == 0 {
        return None;
    }
    let ms = u128::from(ms);
    let tenths = (u128::from(tokens) * 10_000 + ms / 2) / ms;
    #[allow(clippy::cast_precision_loss)] // Exact far beyond any real speed.
    let tenths = u64::try_from(tenths).unwrap_or(u64::MAX) as f64;
    Some(tenths / 10.0)
}

/// The steps of the last hour and since when they are complete.
#[derive(Default)]
pub(crate) struct Speed {
    memory: Mutex<Memory>,
    hashers: (RandomState, RandomState),
    #[cfg(test)]
    clock: Mutex<Option<i64>>,
}

/// Runners' events are arriving for as long as this lives.
pub(crate) struct Attachment<'a>(&'a Speed);

impl Drop for Attachment<'_> {
    fn drop(&mut self) {
        self.0.detach();
    }
}

impl Speed {
    fn lock(&self) -> MutexGuard<'_, Memory> {
        self.memory
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn now(&self) -> i64 {
        #[cfg(test)]
        if let Some(now) = *self.clock.lock().unwrap() {
            return now;
        }
        crate::state::now_ms()
    }

    #[cfg(test)]
    pub(crate) fn set_now_for_test(&self, now_ms: i64) {
        *self.clock.lock().unwrap() = Some(now_ms);
    }

    fn key(&self, harness: &str, step_ref: &str) -> StepKey {
        let step = (harness, step_ref);
        (self.hashers.0.hash_one(step), self.hashers.1.hash_one(step))
    }

    /// Runners' events are arriving from now on. Whatever was missed before
    /// stays a hole until the readers have caught up.
    pub(crate) fn attach(&self) -> Attachment<'_> {
        let now = self.now();
        let mut memory = self.lock();
        memory.attached_at_ms = Some(now);
        memory.caught_up = false;
        memory.known_from_ms.get_or_insert(now);
        Attachment(self)
    }

    fn detach(&self) {
        self.lock().attached_at_ms = None;
    }

    /// Count a step a runner announced, at the moment it ended.
    /// `sent_to_last_ms` is the time from the request to its last content, and
    /// `completed` is false for a stopped or failed step.
    pub(crate) fn announced(
        &self,
        step: &RunnerStep,
        sent_to_last_ms: Option<u64>,
        completed: bool,
    ) {
        let now = self.now();
        let facts = Facts {
            recorded: false,
            output: served_output(step.step.output, step.step.reasoning),
            prompt: Prompt::of(step.step.counts()),
            provider: step.step.provider.as_deref(),
            model: step.step.model.as_deref(),
            level: None,
        };
        let key = self.key(&step.harness, &step.step.step_ref);
        let mut memory = self.lock();
        let mut counted = match memory.steps.get(&key).copied() {
            Some(mut known) => {
                let outranks = !known.recorded;
                memory.learn(&mut known, &facts, outranks);
                known
            }
            None => memory.new_step(now, &facts),
        };
        counted.describe(
            &step.harness,
            &step.evidence,
            sent_to_last_ms,
            step.step.occurred_at_ms,
            now,
        );
        counted.whole_answer = completed
            && step.estimated.is_empty()
            && !step.step.finish.as_deref().is_some_and(cut_short);
        memory.put(key, counted, now);
    }

    /// Take over the rows the live step feed gained: count a step only a
    /// harness file knows, and correct one already counted.
    pub(crate) fn fed(&self, steps: &[FedStep]) {
        if steps.is_empty() {
            return;
        }
        let now = self.now();
        let mut memory = self.lock();
        for step in steps {
            let key = self.key(&step.harness, &step.step_ref);
            if let Some(known) = memory.steps.get(&key).copied() {
                memory.correct(key, known, &step.row, step.from_file, now);
            } else if step.from_file {
                let at = memory.recorded_at(step.row.occurred_at_ms, now).min(now);
                let new = memory.new_step(at, &step.row.facts(true));
                memory.put(key, new, now);
            }
            // A runner's row without an entry is a step that ended too long
            // ago: its event was already seen by `announced`.
        }
    }

    /// Note whether every reader that records steps has finished a read begun
    /// after the runners' events were attached. The hole before that is then
    /// filled as far as files know it. Called on the writer's connection after
    /// the feed gained what the last commit recorded.
    pub(crate) fn note_readers(&self, conn: &Connection) -> rusqlite::Result<()> {
        let attached = {
            let memory = self.lock();
            match memory.attached_at_ms {
                Some(attached) if !memory.caught_up => attached,
                _ => return Ok(()),
            }
        };
        let mut statement = conn.prepare_cached(BEHIND_SQL)?;
        let mut behind = statement.query([attached])?;
        while let Some(source) = behind.next()? {
            if !SOURCES_WITHOUT_STEPS.contains(&source.get_ref(0)?.as_str()?) {
                return Ok(());
            }
        }
        // A source has a row only once it was found, so before the first read
        // no source is behind either.
        let any_read: bool = conn
            .prepare_cached(
                "SELECT EXISTS (SELECT 1 FROM source_runtime WHERE last_success_ms>=?1)",
            )?
            .query_row([attached], |row| row.get(0))?;
        if !any_read {
            return Ok(());
        }
        let mut memory = self.lock();
        if memory.attached_at_ms == Some(attached) {
            memory.caught_up = true;
        }
        Ok(())
    }

    /// Fill the memory with the steps the feed gained in the last hour. A step
    /// already counted since the start stays counted once; as in `fed`, the
    /// recorded counts replace those of an event. A file step counts at its own
    /// time here, because when it was first recorded isn't stored. Neither is the
    /// time from a request to its last content.
    ///
    /// The lock is taken for one step at a time, so that neither an event nor a
    /// request waits for the whole hour. A reply meanwhile claims to cover only
    /// the time since the start.
    pub(crate) fn load(&self, conn: &Connection) -> rusqlite::Result<()> {
        let now = self.now();
        let from = now.saturating_sub(HOUR_MS);
        let mut statement = conn.prepare_cached(LAST_HOUR_SQL)?;
        let mut rows = statement.query([from])?;
        // Newest first, so the first row of a step is the one that counts.
        while let Some(row) = rows.next()? {
            let (harness, step_ref) = (row.get_ref(0)?.as_str()?, row.get_ref(1)?.as_str()?);
            let key = self.key(harness, step_ref);
            let from_file = row.get_ref(2)?.as_str()? == "file";
            let Ok(stored) = serde_json::from_str::<FeedRow>(row.get_ref(3)?.as_str()?) else {
                continue;
            };
            let evidence = match row.get_ref(4)?.as_str_or_null()? {
                Some(facts) => serde_json::from_str(facts).unwrap_or_default(),
                None => Evidence::default(),
            };
            let mut memory = self.lock();
            if let Some(known) = memory.steps.get(&key).copied() {
                if from_file && !known.recorded {
                    memory.correct(key, known, &stored, true, now);
                }
                continue;
            }
            let mut step =
                memory.new_step(stored.occurred_at_ms.min(now), &stored.facts(from_file));
            step.describe(harness, &evidence, None, stored.occurred_at_ms, now);
            step.whole_answer = !stored.cut_short();
            memory.put(key, step, now);
        }
        let mut memory = self.lock();
        memory.known_from_ms = Some(memory.known_from_ms.map_or(from, |known| known.min(from)));
        Ok(())
    }

    fn reply(&self) -> SpeedReply {
        let now = self.now();
        self.lock().reply(now)
    }
}

impl Step {
    /// Take over what only a runner's event reports: the times and the warm-up
    /// mark. `sent_to_last_ms` is the time from the request to the last content.
    fn describe(
        &mut self,
        harness: &str,
        evidence: &Evidence,
        sent_to_last_ms: Option<u64>,
        own_ms: i64,
        now_ms: i64,
    ) {
        let finished = evidence
            .finished_at_ms
            .and_then(|at| i64::try_from(at).ok())
            .unwrap_or(own_ms);
        // A step can't have ended after it was reported.
        self.at_ms = finished.min(now_ms);
        self.warm_up = evidence.warm_up == Some(true);
        let answer_ms = sent_to_last_ms.or_else(|| {
            // OpenCode runs a step's tools before it finishes the step, so its
            // whole duration can be mostly tool time and says nothing about
            // the model.
            if harness == OPENCODE {
                return None;
            }
            evidence
                .finished_at_ms?
                .checked_sub(evidence.started_at_ms?)
        });
        self.answer_ms = Reported::from(answer_ms).or(self.answer_ms);
    }
}

pub(crate) fn decode_read(params: serde_json::Value) -> Result<SpeedReadRequest, Refusal> {
    typed(params, "speed read")
}

/// Serve one `usage.speed.read`. The caller has already checked the route's
/// principal.
pub(crate) fn read(
    state: &SharedState,
    params: serde_json::Value,
) -> Result<serde_json::Value, (String, String)> {
    let SpeedReadRequest {} = decode_read(params)?;
    Ok(serde_json::json!(state.speed().reply()))
}

#[cfg(test)]
mod tests;
