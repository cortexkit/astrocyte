// Copied from tokscale v4.17.0 (tag commit
// dcf8d3656bbcecf05d112c6f35f9be328e4f66b7),
// crates/tokscale-core/src/sessions/claudecode.rs.
// tokscale is MIT licensed, Copyright (c) 2025 Junho Yeo.
// See ../../LICENSE-tokscale for the full upstream license text.
//
// ASTROCYTE DIVERGENCE (whole file): upstream parses a whole transcript into
// `UnifiedMessage`s for reporting. Astrocyte ingests each API call once into
// a write-once ledger, so this copy keeps only the record shapes
// (`ClaudeEntry`, `ClaudeMessage`, the Anthropic usage block), the timestamp
// parse, the `<synthetic>` placeholder check and the per-field-max merge of
// streaming duplicates, and adds: a call aggregate that REFUSES a decreasing
// copy instead of absorbing it, the 5m/1h cache-write split, a per-record
// `cwd`, the three completion states, a resumable byte-offset read, and
// recognition of the zeroed copies Claude Code writes after a compaction.
// Dropped as not needed for ingest: headless `.json` transcripts, cc-mirror
// variants, tool-result token estimation, subagent display-name resolution,
// turn-start and duration bookkeeping, and model alias canonicalization.
// Divergences inside retained code are marked inline.

//! Claude Code session reader.
//!
//! Reads `~/.claude/projects/**/*.jsonl`. Subagent transcripts live one level
//! deeper (`<project>/<session>/subagents/agent-*.jsonl`), so callers must
//! recurse.
//!
//! Claude Code writes one JSONL record per content block of a response
//! (thinking, text, tool_use), and every one of those records carries the
//! usage of the WHOLE response. The records of one call share a `requestId`.
//! This reader folds them back into one [`ClaudeCodeCall`] per `requestId`,
//! or per `message.id` for a billed call whose transcript entry has no
//! `requestId` (see [`ClaudeCodeCall::call_key`]). A call that another model
//! made inside a response is a [`ClaudeCodeCall`] of its own (see
//! [`ClaudeCodeCall::part_of`]).

use super::jsonl_resume::{JsonlResumePoint, PartLimit, PrefixCheck, PREFIX_WINDOW_BYTES};
use super::normalize_workspace_key;
use super::utils::{parse_json_line, parse_rfc3339_millis};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::path::Path;

#[path = "claudecode_finished.rs"]
mod finished;

use finished::{FinishedCalls, Recalled};

#[path = "claudecode_parts.rs"]
mod parts;

use parts::{PartKind, ResponseParts};

/// How long a file must go without growing before a call that never got a
/// `stop_reason` is ingested as interrupted.
///
/// Derivation (measured 2026-09-23 over `~/.claude/projects`, 43 files, 1,469
/// calls): among the 1,457 calls that DID get a `stop_reason`, 1,024 have more
/// than one record, and the longest gap between two consecutive records of
/// one call is 56.2 s (main sessions; the subagent maximum is 23.1 s). A live
/// call therefore grows its file at least every minute or so. Ten minutes is
/// over ten times that longest gap, so a slow-but-live call is not mistaken
/// for an interrupted one; the 12 interrupted calls in that corpus had been
/// quiet for 11 hours to 11 days. Tightening this below the fixture's
/// straddling gap reddens
/// `a_call_whose_copies_straddle_a_gap_just_under_the_window_stays_live`.
pub const CLAUDE_CODE_QUIET_WINDOW_MS: i64 = 10 * 60 * 1000;

/// How close to the end of a part a call's last line may be before the call
/// waits for the next part.
///
/// Claude Code writes one line per content block, each with the usage of the
/// whole call, and only the last one has the final usage. If a part ends between
/// them, the call must not be handed over as it stands there: the rest would then
/// contradict it. Counted 2026-12-22 in 12 real files with 666 usage records, no
/// line of a call came more than 15 lines after the one with its `stop_reason`.
const HELD_BACK_LINES: u64 = 256;

/// Bytes of the already-consumed prefix that a [`ClaudePrefixCheck::Window`]
/// resume re-hashes.
///
/// ASTROCYTE DIVERGENCE: tokscale has no resumable Claude Code parse. This
/// reader resumes through the shared append-only JSONL resume in
/// `jsonl_resume.rs`, which the Codex reader also uses. The Pi reader keeps
/// its own variant (see that module's documentation).
pub const CLAUDE_PREFIX_WINDOW_BYTES: u64 = PREFIX_WINDOW_BYTES;

/// How much of a file's already-consumed prefix to re-hash before trusting a
/// resume point: the shared [`PrefixCheck`].
pub type ClaudePrefixCheck = PrefixCheck;

/// Claude Code entry structure (from JSONL files).
///
/// ASTROCYTE DIVERGENCE: adds `cwd` (the project root is taken from each
/// usage-bearing record, never decoded from the project directory's name,
/// which collapses `/`, `-` and `.` into one character) and drops the
/// sidechain, agent and provider-hint fields upstream uses for display names.
#[derive(Debug, Deserialize)]
struct ClaudeEntry {
    #[serde(rename = "type")]
    entry_type: String,
    /// Set on `system` records; `compact_boundary` marks a `/compact` (or an
    /// automatic compaction), after which Claude Code replays kept turns.
    subtype: Option<String>,
    timestamp: Option<String>,
    message: Option<ClaudeMessage>,
    /// Request ID for deduplication.
    #[serde(rename = "requestId")]
    request_id: Option<String>,
    #[serde(rename = "sessionId")]
    session_id: Option<String>,
    cwd: Option<String>,
}

/// ASTROCYTE DIVERGENCE: adds `stop_reason`, which decides whether a call is
/// complete and is stored verbatim as the event's terminal status.
#[derive(Debug, Deserialize)]
struct ClaudeMessage {
    model: Option<String>,
    usage: Option<ClaudeUsage>,
    /// Message ID; one-to-one with `requestId` in the measured corpus.
    id: Option<String>,
    stop_reason: Option<String>,
}

/// The Anthropic `usage` block.
///
/// ASTROCYTE DIVERGENCE: upstream's `AnthropicUsage` uses `Option<i64>` and
/// clamps absent and negative values to zero. Here every counter is
/// `Option<u64>`: an absent counter stays absent instead of decoding as zero,
/// and a negative one fails the record's decode, which is counted as a
/// skipped line. Upstream also has no `cache_creation` split.
#[derive(Debug, Deserialize)]
struct ClaudeUsage {
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cache_read_input_tokens: Option<u64>,
    cache_creation_input_tokens: Option<u64>,
    cache_creation: Option<ClaudeCacheCreation>,
    /// `standard` or `fast`. Decoded leniently: a new shape of this member must
    /// not make a call's token counts unreadable.
    #[serde(default, deserialize_with = "super::lenient::string")]
    speed: Option<String>,
    /// The calls inside the response, as they stand: see [`ResponseParts`].
    #[serde(default)]
    iterations: serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct ClaudeCacheCreation {
    ephemeral_5m_input_tokens: Option<u64>,
    ephemeral_1h_input_tokens: Option<u64>,
}

/// Only the record type, for telling an unreadable assistant record (a
/// skipped line) from a record of another type whose shape the typed decode
/// does not expect (not a usage record, so not skipped).
#[derive(Deserialize)]
struct EntryTypeProbe {
    #[serde(rename = "type")]
    entry_type: Option<String>,
}

/// Token counters of one call, as Claude Code reported them.
///
/// Cache writes are kept by lifetime because the two are priced differently.
/// A non-zero `cache_creation` split wins over the flat
/// `cache_creation_input_tokens`, which is not a reliable sum of the split
/// (measured 2026-09-23: 8 of 2,671 records report a flat 0 beside a non-zero
/// 1h split). If both split parts are zero or absent and the flat count is
/// positive, keep the flat count rather than lose those reported tokens.
/// As with a record without a split, store it in `cache_write_unsplit`:
/// attributing it to 5m or 1h would be a guess.
///
/// If the model took several turns in the response, the flat count adds them all
/// up, but the split is the first turn's. Then the splits of the turns in
/// `usage.iterations` count, provided that they add up to the flat count.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClaudeCallUsage {
    pub input: Option<u64>,
    pub output: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write_5m: Option<u64>,
    pub cache_write_1h: Option<u64>,
    pub cache_write_unsplit: Option<u64>,
    /// The split was added up from the turns in `usage.iterations`.
    pub split_from_turns: bool,
}

impl ClaudeCallUsage {
    fn from_usage(usage: &ClaudeUsage, parts: &ResponseParts) -> Self {
        let flat = usage.cache_creation_input_tokens;
        let turns = parts.cache_writes_of_turns().filter(|[short, long]| {
            flat.is_some_and(|flat| flat > 0) && short.checked_add(*long) == flat
        });
        let (cache_write_5m, cache_write_1h, cache_write_unsplit) =
            match (turns, &usage.cache_creation) {
                (Some([short, long]), _) => (Some(short), Some(long), None),
                (None, Some(split))
                    if split.ephemeral_5m_input_tokens.unwrap_or_default() > 0
                        || split.ephemeral_1h_input_tokens.unwrap_or_default() > 0
                        || flat.unwrap_or_default() == 0 =>
                {
                    (
                        split.ephemeral_5m_input_tokens,
                        split.ephemeral_1h_input_tokens,
                        None,
                    )
                }
                _ => (None, None, flat),
            };
        Self {
            input: usage.input_tokens,
            output: usage.output_tokens,
            cache_read: usage.cache_read_input_tokens,
            cache_write_5m,
            cache_write_1h,
            cache_write_unsplit,
            split_from_turns: turns.is_some(),
        }
    }

    /// True when at least one counter is present and above zero.
    fn any_nonzero(&self) -> bool {
        [
            self.input,
            self.output,
            self.cache_read,
            self.cache_write_5m,
            self.cache_write_1h,
            self.cache_write_unsplit,
        ]
        .iter()
        .any(|counter| counter.is_some_and(|count| count > 0))
    }

    /// Per-field maximum of `self` and a LATER copy of the same call.
    ///
    /// ASTROCYTE DIVERGENCE: upstream's `merge_claude_duplicate` takes the
    /// per-field max silently. Measured copies only ever grow (88 of 1,469
    /// calls have differing copies; every step is non-decreasing and only
    /// `output_tokens` moves), so a later copy with a LOWER value, or with a
    /// counter that disappeared, means Claude Code changed how it writes
    /// usage. That call is refused (`Err`) rather than stored at a maximum
    /// nobody can vouch for. `Ok(true)` means some field grew.
    fn merge_later(&mut self, later: &Self) -> Result<bool, ()> {
        fn field(current: &mut Option<u64>, later: Option<u64>) -> Result<bool, ()> {
            match (*current, later) {
                (Some(held), Some(next)) if next < held => Err(()),
                (Some(_), None) => Err(()),
                (Some(held), Some(next)) => {
                    *current = Some(next);
                    Ok(next != held)
                }
                (None, Some(next)) => {
                    *current = Some(next);
                    Ok(true)
                }
                (None, None) => Ok(false),
            }
        }
        let mut grew = false;
        grew |= field(&mut self.input, later.input)?;
        grew |= field(&mut self.output, later.output)?;
        grew |= field(&mut self.cache_read, later.cache_read)?;
        grew |= field(&mut self.cache_write_5m, later.cache_write_5m)?;
        grew |= field(&mut self.cache_write_1h, later.cache_write_1h)?;
        grew |= field(&mut self.cache_write_unsplit, later.cache_write_unsplit)?;
        self.split_from_turns |= later.split_from_turns;
        Ok(grew)
    }
}

/// One API call, folded from every record Claude Code wrote for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaudeCodeCall {
    /// One-based line of the first record folded into this call.
    pub source_line: u64,
    /// The call's identity within its producer: the `requestId` when the
    /// entry has one, otherwise the `message.id`.
    ///
    /// `requestId` is unique per call across the measured corpus (1,469
    /// distinct values over 2,671 records, none in two files, one-to-one with
    /// `message.id`), and the same value a gateway stores as its vendor
    /// request id. A gateway in front of Anthropic may drop or replace the
    /// `request-id` header, and then Claude Code writes the entry without a
    /// `requestId`. Such a call is keyed by its `message.id`, which is also
    /// the value THALAMUS stores as the payer row's `step_ref` when it saw no
    /// request id, so the two still meet. Anthropic request ids start `req_`
    /// and message ids `msg_`, so the two kinds of key never name the same
    /// string; if they ever do, the call is refused rather than merged.
    ///
    /// A call inside a response is keyed `<call key of the response>:advisor:<n>`
    /// or `:compaction:<n>`, with `n` from 1 among the calls of its kind.
    pub call_key: String,
    /// The key of the response this call was made in: the advisor's answer, or
    /// the summary of the conversation. `None` for a response itself.
    pub part_of: Option<String>,
    /// `requestId` verbatim, or `None` for a call keyed by its message id and for
    /// a call inside a response.
    pub request_id: Option<String>,
    pub message_id: Option<String>,
    pub session_id: Option<String>,
    /// The record's own `cwd`, normalized.
    pub project_root: Option<String>,
    pub model: Option<String>,
    /// Earliest record timestamp of the call. Absent when no record of the
    /// call carries a parseable timestamp: never a file mtime.
    pub occurred_at_ms: Option<i64>,
    /// Timestamp of the terminal usage record, separate from the call's start.
    /// Absent for interrupted calls or an undated terminal record.
    pub completed_at_ms: Option<i64>,
    /// Claude Code's `stop_reason` verbatim, or `None` for an interrupted call.
    pub stop_reason: Option<String>,
    /// The payer settled the response before the transcript did.
    pub settled_by_payer: bool,
    pub usage: ClaudeCallUsage,
    /// How many turns the response's model took: more than one if it went on
    /// after it had asked for advice. `usage` adds them up. 0 if not stated.
    pub turns: u16,
    /// The speed Anthropic says it served the call at, `standard` included, or
    /// `None` if no record of the call states one.
    pub speed: Option<String>,
    /// How many records were folded into this call.
    pub records: u32,
}

/// Where one call stands in a file's parse.
#[derive(Debug)]
struct CallAggregate {
    call: ClaudeCodeCall,
    /// File order of the call's first record, so emission order is stable.
    first_seen: u64,
    /// Emitted at least once.
    emitted: bool,
    /// Changed since it was last emitted: its key is in `dirty`.
    changed: bool,
}

impl Clone for CallAggregate {
    fn clone(&self) -> Self {
        #[cfg(any(test, feature = "test-support"))]
        HISTORY_COPIES.with(|copies| copies.set(copies.get() + 1));
        Self {
            call: self.call.clone(),
            first_seen: self.first_seen,
            emitted: self.emitted,
            changed: self.changed,
        }
    }
}

#[cfg(not(test))]
type CallHistory = HashMap<String, CallAggregate>;
#[cfg(test)]
use tests::CallHistory;

/// Call aggregates for one file, carried across resumed reads.
///
/// Every call seen in the file is kept, emitted or not, so a late copy of an
/// already-ingested call is compared against what was stored instead of
/// being ingested as a new, partial call. Once the ledger has a call, it is kept
/// in a short form that loses nothing a late copy could be compared with (see
/// `claudecode_finished.rs`). Resume snapshots share that history;
/// a read journals changed keys until its caller commits or rolls it back.
#[derive(Debug, Clone, Default)]
struct ClaudeParseState {
    lines: u64,
    history: std::sync::Arc<std::sync::Mutex<ClaudeHistory>>,
    /// Calls with new or changed usage since last handed to ingest, and the line
    /// number of each one's newest record.
    /// Every aggregate stays in `calls` so later copies of a request can still
    /// be compared against the usage already read for that request.
    dirty: HashMap<String, u64>,
    pending: usize,
    next_ordinal: u64,
    /// Payer revision and next call ordinal at the last completion check.
    payer_checked: Option<(u64, u64)>,
    /// Timestamp of the latest `compact_boundary` record read in this file.
    last_compact_boundary_ms: Option<i64>,
}

#[derive(Debug, Default)]
struct ClaudeHistory {
    /// Calls that wait for the ledger, and those that a line of the read under
    /// way names. The latter hide their entry in `finished`.
    calls: CallHistory,
    /// Calls the ledger has. Changes only when a read is committed.
    finished: FinishedCalls,
    refused: HashSet<String>,
    /// Request ids seen only in compacted-context copies, not original usage.
    /// See `UsageRecord::is_compaction_replay`; these copies are never emitted.
    replay_only: HashSet<String>,
    active: bool,
    undo: Vec<(String, Option<CallAggregate>, bool, bool)>,
}

impl ClaudeHistory {
    fn save(&mut self, key: &str) {
        if self.active {
            let old = self.calls.get(key).cloned();
            self.undo.push((
                key.to_owned(),
                old,
                self.refused.contains(key),
                self.replay_only.contains(key),
            ));
        }
    }

    fn resolve(&mut self, commit: bool) {
        let undo = std::mem::take(&mut self.undo);
        if !commit {
            for (key, call, refused, replay) in undo.into_iter().rev() {
                if let Some(call) = call {
                    self.calls.insert(key.clone(), call);
                } else {
                    self.calls.remove(&key);
                }
                if refused {
                    self.refused.insert(key.clone());
                } else {
                    self.refused.remove(&key);
                }
                if replay {
                    self.replay_only.insert(key);
                } else {
                    self.replay_only.remove(&key);
                }
            }
        } else if shorten_finished_calls() {
            self.shorten_calls(undo.into_iter().map(|(key, ..)| key));
        }
        self.active = false;
    }

    /// Move the calls among `changed` that the ledger now has to `finished`.
    fn shorten_calls(&mut self, changed: impl Iterator<Item = String>) {
        let mut rows = Vec::new();
        for key in changed {
            if self.refused.contains(&key) {
                self.finished.remove(&key);
            } else if let Some(row) = self
                .calls
                .get(&key)
                .and_then(|aggregate| self.finished.shorten(aggregate))
            {
                rows.push(row);
                self.calls.remove(&key);
            }
        }
        if !rows.is_empty() {
            self.finished.add(rows);
        }
        self.calls.shrink_to_fit();
    }
}

/// A staged reader history must be explicitly resolved after the ledger write.
/// Dropping the token does not publish or undo the read.
#[must_use = "commit the history after the ledger write, or explicitly roll it back"]
#[derive(Default)]
pub struct ReadTransaction {
    resolutions: Vec<Box<dyn FnOnce(bool) + Send>>,
}

impl ReadTransaction {
    pub(crate) fn add(&mut self, resolve: impl FnOnce(bool) + Send + 'static) {
        self.resolutions.push(Box::new(resolve));
    }

    pub fn commit(self) {
        self.resolve(true);
    }

    pub fn rollback(self) {
        self.resolve(false);
    }

    fn resolve(self, commit: bool) {
        for resolve in self.resolutions.into_iter().rev() {
            resolve(commit);
        }
    }
}

fn begin_history(state: &ClaudeResumeState, transaction: &mut ReadTransaction) {
    let history = std::sync::Arc::clone(&state.parse.history);
    {
        let mut held = history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert!(!held.active, "a Claude history read is already staged");
        held.active = true;
    }
    transaction.add(move |commit| {
        history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .resolve(commit)
    });
}

impl ClaudeParseState {
    fn observe_compact_boundary(&mut self, timestamp_ms: Option<i64>) {
        if let Some(timestamp) = timestamp_ms {
            self.last_compact_boundary_ms = Some(
                self.last_compact_boundary_ms
                    .map_or(timestamp, |held| held.max(timestamp)),
            );
        }
    }

    fn observe(
        &mut self,
        record: UsageRecord,
        counts: &mut ClaudeParseCounts,
        payer: Option<&mut ClaudePayer<'_>>,
    ) {
        let mut history = self
            .history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if history.refused.contains(&record.key) {
            return;
        }
        let recorded = || {
            record.part_of.is_none()
                && payer.is_some_and(|payer| {
                    (payer.check)(
                        record.session_id.as_deref(),
                        &record.key,
                        PayerCheck::Recorded,
                    )
                })
        };
        if history
            .calls
            .get(&record.key)
            .is_some_and(|call| call.call.settled_by_payer)
        {
            return;
        }
        history.save(&record.key);
        if !history.calls.contains_key(&record.key) {
            match history.finished.recall(&record) {
                Recalled::Unknown => {}
                Recalled::Call(aggregate) => {
                    history.calls.insert(record.key.clone(), *aggregate);
                }
                Recalled::SettledByPayer => return,
                // What merging the record into the whole call would find.
                Recalled::Disagrees => {
                    if recorded() {
                        return;
                    }
                    counts.calls_refused += 1;
                    counts.calls_refused_after_emission += 1;
                    history.refused.insert(record.key);
                    return;
                }
            }
        }
        if record.is_compaction_replay(self.last_compact_boundary_ms) {
            match history.calls.get(&record.key) {
                // The original was read (in this parse or an earlier resumed
                // one: the aggregates survive resumes). The copy is not a
                // later snapshot, so it is neither merged nor refused.
                Some(aggregate) if !identity_disagrees(&aggregate.call, &record) => {
                    counts.replayed_records += 1;
                    return;
                }
                // A copy that names a different message, session, cwd, model
                // or stop reason than its original is a real disagreement:
                // it falls through to the merge, which refuses it.
                Some(_) => {}
                // No original in this file. The copy's counters are zeroed,
                // so emitting it would store a call at a usage Claude Code
                // never reported; it is counted and never emitted.
                None => {
                    counts.replayed_records += 1;
                    if history.replay_only.insert(record.key) {
                        counts.replay_only_calls += 1;
                    }
                    return;
                }
            }
        }
        let Some(aggregate) = history.calls.get_mut(&record.key) else {
            // A genuine record for a request id seen so far only in replays
            // starts the call as usual.
            history.replay_only.remove(&record.key);
            let ordinal = self.next_ordinal;
            self.next_ordinal += 1;
            self.dirty.insert(record.key.clone(), self.lines);
            self.pending += 1;
            history.calls.insert(
                record.key.clone(),
                CallAggregate {
                    call: ClaudeCodeCall {
                        source_line: self.lines,
                        call_key: record.key,
                        part_of: record.part_of,
                        request_id: record.request_id,
                        message_id: record.message_id,
                        session_id: record.session_id,
                        project_root: record.project_root,
                        model: record.model,
                        occurred_at_ms: record.timestamp_ms,
                        completed_at_ms: record.stop_reason.as_ref().and(record.timestamp_ms),
                        stop_reason: record.stop_reason,
                        settled_by_payer: false,
                        usage: record.usage,
                        turns: record.turns,
                        speed: record.speed,
                        records: 1,
                    },
                    first_seen: ordinal,
                    emitted: false,
                    changed: true,
                },
            );
            return;
        };
        match merge_record(&mut aggregate.call, &record) {
            Ok(changed) => {
                aggregate.call.records += 1;
                aggregate.changed |= changed;
                if aggregate.changed {
                    self.dirty.insert(record.key, self.lines);
                }
            }
            Err(()) if recorded() => {
                // On replay a conflicting late line can reach the parser before
                // the ledger has a chance to recognize the already-recorded call.
                aggregate.call.settled_by_payer = true;
                if !aggregate.emitted {
                    self.dirty.insert(record.key, self.lines);
                }
            }
            Err(()) => {
                counts.calls_refused += 1;
                if aggregate.emitted {
                    counts.calls_refused_after_emission += 1;
                } else {
                    self.pending -= 1;
                }
                self.dirty.remove(&record.key);
                history.calls.remove(&record.key);
                history.refused.insert(record.key);
            }
        }
    }

    /// [`Self::observe`] for a call inside the response that was just observed.
    /// The call has the response's time, which an earlier line can have given.
    fn observe_part(&mut self, part: UsageRecord, counts: &mut ClaudeParseCounts) {
        let (key, response) = (part.key.clone(), part.part_of.clone());
        // The line itself is already counted, as one of the response.
        let mut found = ClaudeParseCounts::default();
        self.observe(part, &mut found, None);
        counts.calls_refused += found.calls_refused;
        counts.calls_refused_after_emission += found.calls_refused_after_emission;
        let mut history = self
            .history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let started = response.and_then(|response| {
            history.calls.get(&response).map_or_else(
                || history.finished.started(&response),
                |aggregate| aggregate.call.occurred_at_ms,
            )
        });
        if let (Some(started), Some(part)) = (started, history.calls.get_mut(&key)) {
            if part.call.occurred_at_ms.is_none_or(|held| started < held) {
                part.call.occurred_at_ms = Some(started);
            }
        }
    }

    /// Calls to hand to ingest now, in file order; marks them emitted. With
    /// `more_to_read`, calls near the end of what was read wait: see
    /// `HELD_BACK_LINES`.
    fn take_emissions(
        &mut self,
        file_quiet: bool,
        more_to_read: bool,
        mut payer: Option<&mut ClaudePayer<'_>>,
    ) -> Vec<ClaudeCodeCall> {
        let mut history = self
            .history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut ready = Vec::new();
        for (key, newest) in &self.dirty {
            if more_to_read && *newest + HELD_BACK_LINES > self.lines {
                continue;
            }
            let aggregate = &history.calls[key];
            // Later changes to ordinary emissions still reach the ledger's
            // contradiction check. The payer can settle only the response;
            // calls inside it still need their own final transcript counts.
            if aggregate.call.stop_reason.is_some()
                || aggregate.emitted
                || file_quiet
                || aggregate.call.settled_by_payer
            {
                ready.push((key.clone(), false));
            } else if aggregate.call.part_of.is_none()
                && payer.as_mut().is_some_and(|payer| {
                    self.payer_checked.is_none_or(|(revision, ordinal)| {
                        revision != payer.revision || aggregate.first_seen >= ordinal
                    }) && (payer.check)(
                        aggregate.call.session_id.as_deref(),
                        key,
                        PayerCheck::Stopped,
                    )
                })
            {
                ready.push((key.clone(), true));
            }
        }
        if let Some(payer) = payer.filter(|_| !more_to_read) {
            self.payer_checked = Some((payer.revision, self.next_ordinal));
        }
        ready.sort_by_key(|(key, _)| history.calls[key].first_seen);
        let emissions = ready
            .into_iter()
            .map(|(key, settled_by_payer)| {
                history.save(&key);
                let aggregate = history.calls.get_mut(&key).expect("dirty call is retained");
                if !aggregate.emitted {
                    self.pending -= 1;
                }
                aggregate.emitted = true;
                aggregate.changed = false;
                aggregate.call.settled_by_payer |= settled_by_payer;
                self.dirty.remove(&key);
                aggregate.call.clone()
            })
            .collect();
        // A first read makes the whole file's calls dirty, and this set stays in
        // memory with the resume point.
        self.dirty.shrink_to_fit();
        emissions
    }

    fn pending_calls(&self) -> usize {
        self.pending
    }
}

/// True when a record names a different call than the one held: another
/// request id (including one record keyed by `requestId` and the other by
/// message id under the same key string), message id, session, cwd or model,
/// or a different stop reason where both have one.
///
/// Measured 2026-09-23: 0 of 1,469 calls disagree across their records on
/// model, session, cwd, message id or stop_reason. A disagreement is not a
/// streaming snapshot, so it is refused rather than resolved by a guess.
fn identity_disagrees(call: &ClaudeCodeCall, record: &UsageRecord) -> bool {
    call.request_id != record.request_id
        || call.message_id != record.message_id
        || call.session_id != record.session_id
        || call.project_root != record.project_root
        || call.model != record.model
        || matches!(
            (&call.stop_reason, &record.stop_reason),
            (Some(held), Some(next)) if held != next
        )
}

/// Fold a LATER record into its call. `Err` refuses the call: a counter
/// decreased or disappeared, or the records disagree on what call this is.
/// `Ok(true)` when anything the ledger stores changed.
fn merge_record(call: &mut ClaudeCodeCall, record: &UsageRecord) -> Result<bool, ()> {
    if identity_disagrees(call, record) {
        return Err(());
    }
    let mut changed = call.usage.merge_later(&record.usage)?;
    merge_speed(&mut call.speed, &record.speed);
    // Like the speed, no change of its own: another turn adds to the counts.
    call.turns = call.turns.max(record.turns);
    if call.stop_reason.is_none() && record.stop_reason.is_some() {
        call.completed_at_ms = record.timestamp_ms;
    }
    if let (None, Some(next)) = (&call.stop_reason, &record.stop_reason) {
        call.stop_reason = Some(next.clone());
        changed = true;
    }
    if let Some(timestamp) = record.timestamp_ms {
        if call.occurred_at_ms.is_none_or(|held| timestamp < held) {
            call.occurred_at_ms = Some(timestamp);
            changed = true;
        }
    }
    Ok(changed)
}

/// Keep the speed that some record of the call states. A record without one, or
/// with `standard`, doesn't take back a faster speed another record states.
///
/// Doesn't count as a change of the call: the ledger takes the mode only with a
/// new call, so sending a recorded call again for it would do nothing.
fn merge_speed(held: &mut Option<String>, next: &Option<String>) {
    if next.is_some() && held.as_deref().is_none_or(|held| held == "standard") {
        held.clone_from(next);
    }
}

/// One usage-bearing assistant record.
struct UsageRecord {
    /// The call key: `requestId`, or `message.id` when there is none.
    key: String,
    /// Set for a call inside a response: see [`ClaudeCodeCall::part_of`].
    part_of: Option<String>,
    request_id: Option<String>,
    message_id: Option<String>,
    session_id: Option<String>,
    project_root: Option<String>,
    model: Option<String>,
    timestamp_ms: Option<i64>,
    stop_reason: Option<String>,
    usage: ClaudeCallUsage,
    /// See [`ClaudeCodeCall::turns`].
    turns: u16,
    speed: Option<String>,
    /// The four flat counters (`input_tokens`, `output_tokens`,
    /// `cache_read_input_tokens`, `cache_creation_input_tokens`) are all
    /// present and zero. The `cache_creation` split is not part of this: a
    /// compaction replay keeps its original split.
    flat_counters_zero: bool,
}

impl UsageRecord {
    /// A copy Claude Code wrote while compacting the transcript, not an API
    /// call.
    ///
    /// After a `compact_boundary` record, Claude Code rewrites the turns it
    /// keeps. Each copied assistant record carries the original `requestId`,
    /// message id, content, model, stop_reason and timestamp, a new `uuid`,
    /// the original `cache_creation` split, and ZERO in all four flat
    /// counters (the true counters survive only in `usage.iterations`). Read as a
    /// later snapshot, it would look like every counter decreased and the call
    /// would be refused. The calls inside a copied response are copies too, so
    /// they take the flat counters' test from it.
    ///
    /// The test is: flat counters all zero, and a timestamp strictly before
    /// the latest `compact_boundary` already read, which a record written
    /// after the boundary can only have if it is a copy of an older turn.
    /// The timestamp keeps a genuine zero-usage call made after a compaction
    /// from being mistaken for a replay.
    ///
    /// Measured 2026-09-27 over `~/.claude/projects` (77 files, 12
    /// `compact_boundary` records, 1,642 request ids): 15 usage records have
    /// all four flat counters zero. All 15 follow a boundary and are
    /// timestamped before it; none precedes any boundary. 7 of them repeat a
    /// call whose earlier record in the same file had non-zero counters; no
    /// record outside those 15 is all zero after a non-zero record of its
    /// call, so a genuine later snapshot never looks like this. The other 8 (4 calls, all in one file) are copies of calls whose
    /// original records were never written to the file. Of the 1,234
    /// non-zero records that follow a boundary, none is timestamped before
    /// it.
    fn is_compaction_replay(&self, last_compact_boundary_ms: Option<i64>) -> bool {
        self.flat_counters_zero
            && matches!(
                (self.timestamp_ms, last_compact_boundary_ms),
                (Some(record), Some(boundary)) if record < boundary
            )
    }
}

fn is_claude_synthetic_placeholder_model(model: &str) -> bool {
    model.trim().eq_ignore_ascii_case("<synthetic>")
}

/// Counts for one parse call. Every count covers only the lines this call
/// consumed, so a resumed parse reports the appended lines alone.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClaudeParseCounts {
    /// Complete (newline-terminated) lines consumed.
    pub lines: u64,
    /// Complete lines that could not be read: not JSON, or an assistant
    /// record whose fields do not decode. Reading continues past them. An
    /// unterminated final line is never consumed and never counted here.
    pub skipped_lines: u64,
    /// Assistant records carrying usage and a call key: a `requestId`, or a
    /// message id (see `records_keyed_by_message_id`).
    pub usage_records: u64,
    /// Assistant records carrying usage but no `requestId` that are not
    /// ingested: every usage counter is zero or absent, or there is no
    /// `message.id` to key the call by. Every such record in the measured
    /// corpus is a local notice with zero usage.
    pub records_without_request_id: u64,
    /// Records with nonzero usage but neither a request nor a message id.
    /// These cannot be identified and are set aside, unlike local notices.
    pub records_with_unidentified_usage: u64,
    /// Assistant records with no `requestId` but a `message.id` and at least
    /// one non-zero usage counter, keyed by the message id. A subset of
    /// `usage_records`. These are billed calls whose `request-id` header a
    /// gateway between Claude Code and Anthropic dropped or replaced.
    pub records_keyed_by_message_id: u64,
    /// Assistant records with the `<synthetic>` placeholder model, which
    /// Claude Code writes for local notices, not API calls.
    pub synthetic_records: u64,
    /// Calls refused in this parse because a later copy decreased a counter
    /// or disagreed on the call's identity.
    pub calls_refused: u64,
    /// The subset of `calls_refused` that had already been emitted.
    pub calls_refused_after_emission: u64,
    /// Usage records ignored as compaction replays: copies Claude Code wrote
    /// after a `compact_boundary`, with zeroed flat counters and a timestamp
    /// older than the boundary. A subset of `usage_records`. They are neither
    /// merged nor refused.
    pub replayed_records: u64,
    /// Calls whose only records in the file are compaction replays: the
    /// original records were never written. Their counters are zeroed, so
    /// they are not emitted; the calls happened, but this reader cannot say
    /// what they used.
    pub replay_only_calls: u64,
    /// Entries of `usage.iterations` of a type this version doesn't know, on
    /// every line read: the lines of one response repeat them.
    pub unknown_parts: u64,
    /// Entries of `usage.iterations` for a call inside a response whose counts
    /// can't be read, on every line read.
    pub unreadable_parts: u64,
}

/// Parser state carried between resumed reads, plus when, on the caller's
/// clock, the file was last seen to grow. Growth is judged against the
/// resume point's observed file length, which includes an unterminated tail.
#[derive(Debug, Clone)]
struct ClaudeResumeState {
    parse: ClaudeParseState,
    last_growth_ms: i64,
}

/// Where a previous [`parse_claude_file_resumable`] stopped.
#[derive(Debug)]
pub struct ClaudeResumePoint(JsonlResumePoint<ClaudeResumeState>);

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static HISTORY_COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "test-support"))]
pub fn take_history_copies() -> usize {
    HISTORY_COPIES.with(|copies| copies.replace(0))
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static KEEP_WHOLE_CALLS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Keep every call in full in this thread's reads, so a test can compare the
/// short form of finished calls with it.
#[cfg(any(test, feature = "test-support"))]
pub fn keep_whole_calls(keep: bool) {
    KEEP_WHOLE_CALLS.with(|it| it.set(keep));
}

#[cfg(any(test, feature = "test-support"))]
fn shorten_finished_calls() -> bool {
    !KEEP_WHOLE_CALLS.with(std::cell::Cell::get)
}

#[cfg(not(any(test, feature = "test-support")))]
fn shorten_finished_calls() -> bool {
    true
}

impl Clone for ClaudeResumePoint {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl ClaudeResumePoint {
    /// Check only calls already read, without inspecting the file or changing
    /// its growth clock. The returned history is staged like a file read.
    pub fn settle_pending(
        mut self,
        payer: &mut ClaudePayer<'_>,
    ) -> (Self, Vec<ClaudeCodeCall>, ReadTransaction) {
        let mut transaction = ReadTransaction::default();
        begin_history(&self.0.state, &mut transaction);
        let calls = self.0.state.parse.take_emissions(false, false, Some(payer));
        (self, calls, transaction)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn state_snapshot(&self) -> String {
        let state = &self.0.state.parse;
        let history = state.history.lock().unwrap();
        let calls: std::collections::BTreeMap<_, _> = history
            .calls
            .iter()
            .map(|(key, value)| (key, format!("{value:?}")))
            .collect();
        let refused: std::collections::BTreeSet<_> = history.refused.iter().collect();
        let replay: std::collections::BTreeSet<_> = history.replay_only.iter().collect();
        let dirty: std::collections::BTreeSet<_> = state.dirty.iter().collect();
        format!(
            "{:?}",
            (
                self.offset(),
                self.0.state.last_growth_ms,
                state.lines,
                state.pending,
                state.next_ordinal,
                state.last_compact_boundary_ms,
                calls,
                &history.finished,
                refused,
                replay,
                dirty
            )
        )
    }
    /// Bytes of the file already consumed; always just past a newline.
    pub fn offset(&self) -> u64 {
        self.0.offset()
    }

    /// Calls seen but not yet emitted: in flight, waiting for a stop_reason
    /// or for the file to go quiet.
    pub fn pending_calls(&self) -> usize {
        self.0.state.parse.pending_calls()
    }
}

/// Result of one [`parse_claude_file_resumable`] call.
#[derive(Debug, Default)]
pub struct ClaudeResumableParse {
    pub io_error: Option<String>,
    pub set_aside: Vec<(u64, String)>,
    /// Calls ready for ingest now, in file order. A call appears here once
    /// when it completes (or goes quiet); it appears again only if a later
    /// copy changed it, which the ledger then quarantines.
    pub calls: Vec<ClaudeCodeCall>,
    /// True when the previous point's prefix verified and parsing started at
    /// its offset; false for a full read from the start.
    pub resumed: bool,
    /// Where the next call may resume, or `None` when the file could not be
    /// read, so the next call reads it in full.
    pub resume: Option<ClaudeResumePoint>,
    /// Bytes fed to SHA-256 by this call. A steady-state resume is
    /// O(window + appended), never O(file): the deterministic cost counter.
    pub hashed_bytes: u64,
    pub counts: ClaudeParseCounts,
    /// The read stopped at its part limit, before the end of the file.
    pub more: bool,
    /// Calls still waiting for completion after this call.
    pub pending_calls: usize,
    /// Byte range of a malformed final line in a done session.
    pub rejected_tail: Option<std::ops::Range<u64>>,
}

/// Read one complete line into the state.
fn parse_line(
    payload: &[u8],
    buffer: &mut Vec<u8>,
    state: &mut ClaudeParseState,
    counts: &mut ClaudeParseCounts,
    copied: bool,
    payer: Option<&mut ClaudePayer<'_>>,
) {
    state.lines += 1;
    let Ok(text) = std::str::from_utf8(payload) else {
        counts.skipped_lines += u64::from(!copied);
        return;
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return;
    }
    let Some(entry) = parse_json_line::<ClaudeEntry>(trimmed, buffer) else {
        if copied {
            return;
        }
        // A record of another type may legitimately have a shape the typed
        // decode rejects; only an unreadable line or an unreadable assistant
        // record is a skipped line.
        match parse_json_line::<EntryTypeProbe>(trimmed, buffer) {
            Some(probe) if probe.entry_type.as_deref() != Some("assistant") => {}
            _ => counts.skipped_lines += 1,
        }
        return;
    };
    if entry.entry_type == "system" && entry.subtype.as_deref() == Some("compact_boundary") {
        state.observe_compact_boundary(parse_rfc3339_millis(entry.timestamp.as_deref()));
        return;
    }
    // Keep compaction context for the first new call, but never create a
    // pending or completed call from a copied assistant record.
    if copied {
        return;
    }
    // Filter by record TYPE, never by position: bookkeeping records carry no
    // cwd and can fill the head of a file.
    if entry.entry_type != "assistant" {
        return;
    }
    let Some(message) = entry.message else {
        return;
    };
    let Some(usage) = message.usage.as_ref() else {
        return;
    };
    if message
        .model
        .as_deref()
        .is_some_and(is_claude_synthetic_placeholder_model)
    {
        counts.synthetic_records += 1;
        return;
    }
    // ASTROCYTE DIVERGENCE: upstream falls back to a `message:{id}` key when
    // `requestId` is absent. Here the fallback is the bare message id, and
    // only for a record that reports some usage. A gateway that drops
    // Anthropic's `request-id` header leaves billed calls without a
    // `requestId`; THALAMUS then records the message id as the payer row's
    // `step_ref`, so keying by the bare message id lets the two meet. Every
    // record without a request id measured before such gateways existed is a
    // local notice whose counters are all zero or absent, so a record like
    // that is still counted and not ingested. A `requestId` that is absent,
    // null or empty counts as missing.
    let parts = ResponseParts::read(&usage.iterations);
    let usage_counts = ClaudeCallUsage::from_usage(usage, &parts);
    let request_id = entry.request_id.filter(|id| !id.is_empty());
    let key = match (&request_id, &message.id) {
        (Some(request_id), _) => request_id.clone(),
        (None, Some(message_id)) if !message_id.is_empty() && usage_counts.any_nonzero() => {
            counts.records_keyed_by_message_id += 1;
            message_id.clone()
        }
        (None, _) => {
            counts.records_without_request_id += 1;
            if usage_counts.any_nonzero() {
                counts.records_with_unidentified_usage += 1;
            }
            return;
        }
    };
    counts.usage_records += 1;
    counts.unknown_parts += parts.unknown;
    let record = UsageRecord {
        key,
        part_of: None,
        request_id,
        message_id: message.id,
        session_id: entry.session_id,
        project_root: entry.cwd.as_deref().and_then(normalize_workspace_key),
        model: message.model,
        timestamp_ms: parse_rfc3339_millis(entry.timestamp.as_deref()),
        stop_reason: message.stop_reason,
        usage: usage_counts,
        turns: parts.turns,
        speed: usage.speed.clone().filter(|speed| !speed.is_empty()),
        flat_counters_zero: [
            usage.input_tokens,
            usage.output_tokens,
            usage.cache_read_input_tokens,
            usage.cache_creation_input_tokens,
        ]
        .iter()
        .all(|counter| *counter == Some(0)),
    };
    let mut inside = Vec::with_capacity(parts.calls.len());
    for part in parts.calls {
        let key = part.key(&record.key);
        let Some(usage) = part.usage else {
            counts.unreadable_parts += 1;
            continue;
        };
        inside.push(UsageRecord {
            key,
            part_of: Some(record.key.clone()),
            // Both ids belong to the response, and one call has each of them.
            request_id: None,
            message_id: None,
            session_id: record.session_id.clone(),
            project_root: record.project_root.clone(),
            model: match part.kind {
                PartKind::Advisor => part.model,
                PartKind::Compaction => record.model.clone(),
            },
            timestamp_ms: record.timestamp_ms,
            // Says that the response is complete, and with it this call.
            stop_reason: record.stop_reason.clone(),
            usage,
            turns: 0,
            speed: None,
            flat_counters_zero: record.flat_counters_zero,
        });
    }
    state.observe(record, counts, payer);
    for part in inside {
        state.observe_part(part, counts);
    }
}

/// Parses a Claude Code session file, continuing from `previous` when the
/// bytes it consumed are unchanged.
///
/// The resume check is the shared one in `jsonl_resume.rs`: a shrunk file or
/// a changed inode forces a full re-read, then `check` re-hashes either the
/// trailing window or the whole consumed prefix. A full re-read starts from
/// empty call state and re-emits every complete call, which the ledger
/// absorbs as exact redeliveries.
///
/// Only newline-terminated lines are consumed; an unterminated tail is left
/// for the next call and is not parsed.
///
/// Completion, per call:
/// - any record carries `stop_reason`: complete, emitted now;
/// - no `stop_reason` and the file grew since the last read (or within
///   `quiet_window_ms` of `now_ms`): in flight, kept for a later call;
/// - no `stop_reason` and the file has not grown for `quiet_window_ms`:
///   interrupted, emitted once with no stop reason.
///
/// Growth is judged on the caller's clock from the file's observed length,
/// never from its mtime. A first read, or a full re-read, counts as growth.
pub fn parse_claude_file_resumable(
    path: &Path,
    previous: Option<ClaudeResumePoint>,
    check: ClaudePrefixCheck,
    now_ms: i64,
    quiet_window_ms: i64,
) -> ClaudeResumableParse {
    let (parse, transaction) =
        parse_claude_file_transactional(path, previous, check, now_ms, quiet_window_ms);
    if parse.io_error.is_some() {
        transaction.rollback();
    } else {
        transaction.commit();
    }
    parse
}

/// Stage a read against shared history. Resolve the returned transaction only
/// after the caller's ledger write succeeds or fails. File rewrites start with
/// fresh history, leaving the old history available on a failed write.
pub fn parse_claude_file_transactional(
    path: &Path,
    previous: Option<ClaudeResumePoint>,
    check: ClaudePrefixCheck,
    now_ms: i64,
    quiet_window_ms: i64,
) -> (ClaudeResumableParse, ReadTransaction) {
    parse_claude_file_with_final_tail(path, previous, check, now_ms, quiet_window_ms, false)
}

/// Use `final_tail` only after the session's producer has marked it done; bytes
/// past the last newline are then final.
pub fn parse_claude_file_with_final_tail(
    path: &Path,
    previous: Option<ClaudeResumePoint>,
    check: ClaudePrefixCheck,
    now_ms: i64,
    quiet_window_ms: i64,
    final_tail: bool,
) -> (ClaudeResumableParse, ReadTransaction) {
    parse_claude_file_with_stop(
        path,
        previous,
        check,
        now_ms,
        quiet_window_ms,
        ClaudeFileOptions {
            final_tail,
            ..ClaudeFileOptions::default()
        },
        &std::sync::atomic::AtomicBool::new(false),
    )
}

#[derive(Clone, Copy, Default)]
pub struct ClaudeFileOptions {
    pub final_tail: bool,
    /// Lines starting before this offset are copied history, not billable usage.
    pub imported_through_bytes: u64,
}

/// A caller-supplied lookup for a declared session; personal reads omit it.
pub struct ClaudePayer<'a> {
    pub revision: u64,
    pub check: &'a mut dyn FnMut(Option<&str>, &str, PayerCheck) -> bool,
}

pub enum PayerCheck {
    /// Is the response already recorded with authoritative counts?
    Recorded,
    /// Can an incomplete response be settled by the payer (or was it already)?
    Stopped,
}

pub fn parse_claude_file_with_stop(
    path: &Path,
    previous: Option<ClaudeResumePoint>,
    check: ClaudePrefixCheck,
    now_ms: i64,
    quiet_window_ms: i64,
    options: ClaudeFileOptions,
    stop: &std::sync::atomic::AtomicBool,
) -> (ClaudeResumableParse, ReadTransaction) {
    parse_claude_file_with_restart(
        path,
        previous,
        check,
        now_ms,
        quiet_window_ms,
        options,
        stop,
        None,
    )
}

/// Resolve the cutoff against the declaration when starting from scratch,
/// including on a first read. The callback gets the opened file's length;
/// an error aborts the read before parsing any records.
#[allow(clippy::too_many_arguments)]
pub fn parse_claude_file_with_restart(
    path: &Path,
    previous: Option<ClaudeResumePoint>,
    check: ClaudePrefixCheck,
    now_ms: i64,
    quiet_window_ms: i64,
    options: ClaudeFileOptions,
    stop: &std::sync::atomic::AtomicBool,
    before_restart: Option<&mut dyn FnMut(u64) -> std::io::Result<u64>>,
) -> (ClaudeResumableParse, ReadTransaction) {
    parse_claude_file_part(
        path,
        previous,
        check,
        now_ms,
        quiet_window_ms,
        options,
        stop,
        before_restart,
        PartLimit::WHOLE_FILE,
    )
}

/// Read no more than one part of the file, and go on from the returned resume
/// point if `more` is set. A call with lines in two parts is one call unless they
/// are far apart; then the later line is compared with the call that was already
/// handed over, as in a file that grew.
#[allow(clippy::too_many_arguments)]
pub fn parse_claude_file_part(
    path: &Path,
    previous: Option<ClaudeResumePoint>,
    check: ClaudePrefixCheck,
    now_ms: i64,
    quiet_window_ms: i64,
    options: ClaudeFileOptions,
    stop: &std::sync::atomic::AtomicBool,
    before_restart: Option<&mut dyn FnMut(u64) -> std::io::Result<u64>>,
    part: PartLimit,
) -> (ClaudeResumableParse, ReadTransaction) {
    parse_claude_file_part_with_payer(
        path,
        previous,
        check,
        now_ms,
        quiet_window_ms,
        options,
        stop,
        before_restart,
        part,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn parse_claude_file_part_with_payer(
    path: &Path,
    previous: Option<ClaudeResumePoint>,
    check: ClaudePrefixCheck,
    now_ms: i64,
    quiet_window_ms: i64,
    options: ClaudeFileOptions,
    stop: &std::sync::atomic::AtomicBool,
    before_restart: Option<&mut dyn FnMut(u64) -> std::io::Result<u64>>,
    part: PartLimit,
    mut payer: Option<&mut ClaudePayer<'_>>,
) -> (ClaudeResumableParse, ReadTransaction) {
    let mut transaction = ReadTransaction::default();
    if let Some(point) = &previous {
        begin_history(&point.0.state, &mut transaction);
    }
    let fresh = ClaudeResumeState {
        parse: ClaudeParseState::default(),
        last_growth_ms: now_ms,
    };
    begin_history(&fresh, &mut transaction);
    let mut counts = ClaudeParseCounts::default();
    let mut set_aside = Vec::new();
    let mut buffer = Vec::with_capacity(4096);
    let mut rejected_tail = None;
    let cutoff = std::cell::Cell::new(options.imported_through_bytes);
    let collected = std::cell::Cell::new(0);
    // Calls that waited for this part don't count towards its size.
    let mut waiting = None;
    let mut refresh = before_restart.map(|refresh| {
        |len| {
            cutoff.set(refresh(len)?);
            Ok(())
        }
    });
    let read = super::jsonl_resume::read_appended_lines(
        path,
        previous.map(|point| point.0),
        super::jsonl_resume::ReadOptions {
            check,
            final_tail: options.final_tail,
            stop,
            before_restart: refresh.as_mut().map(|refresh| refresh as &mut _),
            part,
            collected: &collected,
        },
        // A first read, or a full re-read, counts as growth.
        || fresh,
        |state, start, payload, tail| {
            counts.lines += 1;
            let waiting = *waiting.get_or_insert(state.parse.dirty.len());
            let copied = start < cutoff.get();
            let Some(payload) = payload else {
                state.parse.lines += 1;
                if copied {
                    return;
                }
                counts.skipped_lines += 1;
                set_aside.push((
                    state.parse.lines,
                    "Claude Code JSONL record exceeds 16 MiB".into(),
                ));
                return;
            };
            let skipped = counts.skipped_lines;
            let unidentified = counts.records_with_unidentified_usage;
            let unreadable_parts = counts.unreadable_parts;
            parse_line(
                payload,
                &mut buffer,
                &mut state.parse,
                &mut counts,
                copied,
                payer.as_deref_mut(),
            );
            if counts.records_with_unidentified_usage > unidentified {
                set_aside.push((
                    state.parse.lines,
                    "Claude Code record has usage but neither a request id nor a message id".into(),
                ));
            } else if counts.skipped_lines > skipped && tail.is_some() {
                rejected_tail = tail;
            } else if counts.skipped_lines > skipped {
                set_aside.push((
                    state.parse.lines,
                    "Claude Code record could not be decoded".into(),
                ));
            }
            if counts.unreadable_parts > unreadable_parts {
                set_aside.push((
                    state.parse.lines,
                    "Claude Code record names an advisor or compaction call with unreadable counts"
                        .into(),
                ));
            }
            collected.set(state.parse.dirty.len().saturating_sub(waiting) + set_aside.len());
        },
    );
    let read = match read {
        Ok(read) => read,
        Err(error) => {
            return (
                ClaudeResumableParse {
                    io_error: Some(error.to_string()),
                    ..ClaudeResumableParse::default()
                },
                transaction,
            )
        }
    };
    let mut state = read.state;

    state.last_growth_ms = match read.previous_observed_len {
        Some(len) if len == read.observed_len => state.last_growth_ms,
        _ => now_ms,
    };
    let file_quiet = !read.more && now_ms.saturating_sub(state.last_growth_ms) >= quiet_window_ms;
    let calls = state.parse.take_emissions(file_quiet, read.more, payer);
    let pending_calls = state.parse.pending_calls();

    (
        ClaudeResumableParse {
            io_error: None,
            set_aside,
            calls,
            resumed: read.resumed,
            resume: Some(ClaudeResumePoint(read.cursor.with_state(state))),
            hashed_bytes: read.hashed_bytes,
            counts,
            more: read.more,
            pending_calls,
            rejected_tail,
        },
        transaction,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    /// Count accesses to the retained history itself, not just the dirty set.
    /// No Deref exposes the underlying map: new traversal APIs must count their
    /// visits here before the parser can use them in a test build.
    #[derive(Debug, Clone, Default)]
    pub(super) struct CallHistory {
        rows: HashMap<String, CallAggregate>,
        visits: std::cell::Cell<usize>,
    }

    impl CallHistory {
        fn visit(&self) {
            self.visits.set(self.visits.get() + 1);
        }

        pub(super) fn contains_key(&self, key: &str) -> bool {
            self.visit();
            self.rows.contains_key(key)
        }

        pub(super) fn get(&self, key: &str) -> Option<&CallAggregate> {
            self.visit();
            self.rows.get(key)
        }

        pub(super) fn get_mut(&mut self, key: &String) -> Option<&mut CallAggregate> {
            self.visit();
            self.rows.get_mut(key)
        }

        pub(super) fn insert(&mut self, key: String, value: CallAggregate) {
            self.rows.insert(key, value);
        }

        pub(super) fn remove(&mut self, key: &String) {
            self.visit();
            self.rows.remove(key);
        }

        pub(super) fn shrink_to_fit(&mut self) {
            self.rows.shrink_to_fit();
        }

        pub(super) fn iter(&self) -> impl Iterator<Item = (&String, &CallAggregate)> {
            self.rows.iter().inspect(|_| self.visit())
        }

        pub(super) fn len(&self) -> usize {
            self.rows.len()
        }
    }

    impl std::ops::Index<&String> for CallHistory {
        type Output = CallAggregate;

        fn index(&self, key: &String) -> &Self::Output {
            self.visit();
            &self.rows[key]
        }
    }

    const WINDOW: i64 = CLAUDE_CODE_QUIET_WINDOW_MS;

    #[test]
    fn history_scaling_claude_append_copies_only_changed_entries() {
        for size in [1_000, 10_000] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("session.jsonl");
            let text: String = (0..size)
                .map(|index| record(&format!("r{index}"), 1, Some("end_turn")) + "\n")
                .collect();
            std::fs::write(&path, text).unwrap();
            let first =
                parse_claude_file_resumable(&path, None, ClaudePrefixCheck::Full, 0, WINDOW);
            assert_eq!(first.calls.len(), size);
            let point = first.resume.unwrap();
            take_history_copies();
            let saved = point.clone();
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            writeln!(file, "{}", record("new", 2, Some("end_turn"))).unwrap();
            let next = parse_claude_file_resumable(
                &path,
                Some(point),
                ClaudePrefixCheck::Window,
                1,
                WINDOW,
            );
            assert_eq!(next.calls.len(), 1);
            assert_eq!(next.calls[0].call_key, "new");
            assert_eq!(
                next.resume.unwrap().offset(),
                std::fs::metadata(&path).unwrap().len()
            );
            let copies = take_history_copies();
            println!("Claude history={size} copied_entries={copies}");
            assert_eq!(copies, 1, "history={size}, copied_entries={copies}");
            drop(saved);
        }
    }

    #[test]
    fn history_scaling_claude_rollback_restores_inserts_overwrites_and_refusals() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        std::fs::write(&path, record("old", 2, Some("end_turn")) + "\n").unwrap();
        let point = parse_claude_file_resumable(&path, None, ClaudePrefixCheck::Full, 0, WINDOW)
            .resume
            .unwrap();
        let before = point.state_snapshot();
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        for line in [
            record("old", 3, Some("end_turn")),
            record("new", 1, Some("end_turn")),
            record("new", 0, Some("end_turn")),
        ] {
            writeln!(file, "{line}").unwrap();
        }
        let (staged, transaction) = parse_claude_file_transactional(
            &path,
            Some(point.clone()),
            ClaudePrefixCheck::Window,
            1,
            WINDOW,
        );
        assert_eq!(staged.counts.calls_refused, 1);
        let expected = staged.calls;
        transaction.rollback();
        assert_eq!(point.state_snapshot(), before);
        let retried =
            parse_claude_file_resumable(&path, Some(point), ClaudePrefixCheck::Window, 1, WINDOW);
        assert_eq!(retried.calls, expected);
        assert_eq!(retried.counts.calls_refused, 1);
        assert_eq!(
            retried.resume.unwrap().offset(),
            std::fs::metadata(path).unwrap().len()
        );
    }

    #[test]
    fn quiet_polls_do_not_walk_emitted_history() {
        let mut state = ClaudeParseState::default();
        let mut counts = ClaudeParseCounts::default();
        let mut buffer = Vec::new();
        for index in 0..32 {
            parse_line(
                record(&format!("r{index}"), 1, Some("end_turn")).as_bytes(),
                &mut buffer,
                &mut state,
                &mut counts,
                false,
                None,
            );
        }
        assert_eq!(state.take_emissions(false, false, None).len(), 32);
        assert_eq!(state.pending_calls(), 0);
        {
            let history = state.history.lock().unwrap();
            history.calls.visits.set(0);
            assert_eq!(history.calls.iter().count(), 32);
            assert_eq!(history.calls.visits.get(), 32, "history walks are observed");
            history.calls.visits.set(0);
        }
        for _ in 0..3 {
            assert!(state.take_emissions(true, false, None).is_empty());
            assert_eq!(state.pending_calls(), 0);
        }
        assert_eq!(
            state.history.lock().unwrap().calls.len(),
            32,
            "late-copy comparisons keep their history"
        );
        assert_eq!(
            state.history.lock().unwrap().calls.visits.get(),
            0,
            "quiet polls must not visit emitted aggregates"
        );
    }

    fn with_speed(record: &str, speed: &str) -> String {
        record.replace(r#""usage":{"#, &format!(r#""usage":{{"speed":{speed},"#))
    }

    #[test]
    fn a_speed_stated_by_any_record_of_a_call_is_the_calls_speed() {
        let first = record("r", 1, None);
        let last = record("r", 2, Some("end_turn"));
        for (speeds, expected) in [
            ([None, None], None),
            ([Some("null"), None], None),
            ([None, Some(r#""fast""#)], Some("fast")),
            ([Some(r#""fast""#), None], Some("fast")),
            ([Some(r#""fast""#), Some("null")], Some("fast")),
            ([Some(r#""standard""#), Some(r#""fast""#)], Some("fast")),
            ([Some(r#""fast""#), Some(r#""standard""#)], Some("fast")),
            ([Some("null"), Some(r#""standard""#)], Some("standard")),
            // A shape nobody has seen must not cost the call its tokens.
            ([Some(r#"{"tier":1}"#), None], None),
        ] {
            let lines = [(&first, speeds[0]), (&last, speeds[1])]
                .map(|(line, speed)| speed.map_or(line.clone(), |speed| with_speed(line, speed)));
            let (_dir, path) = file_with(&lines[0]);
            let read = |previous| {
                parse_claude_file_resumable(&path, previous, ClaudePrefixCheck::Full, 0, WINDOW)
            };
            let started = read(None);
            assert!(started.calls.is_empty());
            append(&path, &lines[1]);
            // Once from the saved state, once from the start.
            for previous in [started.resume, None] {
                let calls = read(previous).calls;
                assert_eq!(calls.len(), 1, "{speeds:?}");
                assert_eq!(calls[0].speed.as_deref(), expected, "{speeds:?}");
                assert_eq!(calls[0].usage.output, Some(2));
            }
        }
    }

    /// SplitMix64: the lines must be the same on every machine.
    fn random(state: &mut u64, below: u64) -> u64 {
        *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % below
    }

    /// One line of call `id`, mostly like its other lines.
    fn random_line(seed: &mut u64, id: u64) -> String {
        let mut unusual = |percent| random(seed, 100) < percent;
        let session = if unusual(3) { "other" } else { "s1" };
        let message = if unusual(3) { "other" } else { "msg" };
        let model = if unusual(3) {
            "null"
        } else {
            "\"claude-opus-5\""
        };
        let cwd = if unusual(3) { "/elsewhere" } else { "/work" };
        let stop = match (unusual(25), unusual(5)) {
            (true, _) => "null",
            (false, true) => "\"max_tokens\"",
            _ => "\"end_turn\"",
        };
        // Calls 0 to 9 are timed ten seconds apart, their lines mostly alike.
        let second = 10 * id + if unusual(10) { 1 } else { 5 };
        let timestamp = if unusual(4) {
            String::new()
        } else {
            format!("\"timestamp\":\"2026-09-01T00:00:{second:02}.000Z\",")
        };
        let replayed = unusual(8);
        let output = match (unusual(15), unusual(8)) {
            (true, _) => 40,
            (_, true) => 1,
            _ => 20,
        };
        // Call 9 has a counter that the short form can't hold.
        let read = if id == 9 { 5_000_000_000_u64 } else { 5 };
        let usage = if replayed {
            "\"input_tokens\":0,\"output_tokens\":0,\"cache_read_input_tokens\":0,\"cache_creation_input_tokens\":0".to_string()
        } else if unusual(4) {
            format!("\"output_tokens\":{output}")
        } else {
            format!("\"input_tokens\":3,\"output_tokens\":{output},\"cache_read_input_tokens\":{read},\"cache_creation_input_tokens\":7")
        };
        let speed = match (unusual(10), unusual(40)) {
            (true, _) => ",\"speed\":\"fast\"",
            (_, true) => ",\"speed\":\"standard\"",
            _ => "",
        };
        let request = if id == 8 {
            String::new()
        } else {
            format!("\"requestId\":\"r{id}\",")
        };
        format!(
            "{{\"type\":\"assistant\",{timestamp}{request}\"sessionId\":\"{session}\",\"cwd\":\"{cwd}\",\"message\":{{\"id\":\"{message}_{id}\",\"model\":{model},\"stop_reason\":{stop},\"usage\":{{{usage}{speed}}}}}}}\n"
        )
    }

    /// Whatever line comes after a call was handed over, a reader that keeps
    /// finished calls in their short form reports exactly what one that keeps
    /// them whole reports: the same calls, refusals, replays and waiting calls.
    #[test]
    fn late_lines_give_the_same_result_with_short_and_whole_calls() {
        let mut shortened = 0;
        let mut totals = ClaudeParseCounts::default();
        for seed in 0..80 {
            let mut seed: u64 = seed;
            let (_dir, path) = file_with("");
            let mut points: [Option<ClaudeResumePoint>; 2] = [None, None];
            let mut now = 0;
            for _ in 0..8 {
                let mut text = String::new();
                for _ in 0..random(&mut seed, 8) {
                    if random(&mut seed, 12) == 0 {
                        let second = random(&mut seed, 60);
                        text.push_str(&format!("{{\"type\":\"system\",\"subtype\":\"compact_boundary\",\"timestamp\":\"2026-09-01T00:00:{second:02}.500Z\"}}\n"));
                    }
                    let id = random(&mut seed, 10);
                    text.push_str(&random_line(&mut seed, id));
                }
                if random(&mut seed, 6) == 0 {
                    // Enough lines that calls before them aren't held back.
                    text.push_str(&"{\"type\":\"user\"}\n".repeat(300));
                }
                append(&path, &text);
                let part = PartLimit {
                    records: usize::MAX,
                    bytes: [u64::MAX, 1 + random(&mut seed, 3_000)]
                        [usize::from(random(&mut seed, 2) == 0)],
                };
                now += if random(&mut seed, 3) == 0 { WINDOW } else { 1 };
                let refused_write = random(&mut seed, 4) == 0;
                let mut reports = Vec::new();
                for (index, point) in points.iter_mut().enumerate() {
                    let previous = point.take();
                    // The second reader keeps whole calls.
                    keep_whole_calls(index == 1);
                    let mut previous = previous;
                    let mut report = Vec::new();
                    loop {
                        let read = |previous| {
                            parse_claude_file_part(
                                &path,
                                previous,
                                ClaudePrefixCheck::Window,
                                now,
                                WINDOW,
                                ClaudeFileOptions::default(),
                                &std::sync::atomic::AtomicBool::new(false),
                                None,
                                part,
                            )
                        };
                        if refused_write {
                            read(previous.clone()).1.rollback();
                        }
                        let (parse, transaction) = read(previous.take());
                        transaction.commit();
                        previous = parse.resume;
                        report.push((
                            parse.calls,
                            parse.counts,
                            parse.pending_calls,
                            parse.set_aside,
                        ));
                        if !parse.more {
                            break;
                        }
                    }
                    keep_whole_calls(false);
                    *point = previous;
                    reports.push(report);
                }
                assert_eq!(reports[0], reports[1], "seed {seed}");
                for (_, counts, ..) in &reports[0] {
                    totals.calls_refused_after_emission += counts.calls_refused_after_emission;
                    totals.replayed_records += counts.replayed_records;
                }
                let held = |point: &Option<ClaudeResumePoint>| {
                    let state = &point.as_ref().unwrap().0.state.parse;
                    let calls = state.history.lock().unwrap().calls.len();
                    calls
                };
                shortened += held(&points[1]) - held(&points[0]);
            }
        }
        assert!(shortened > 300, "{shortened}");
        assert!(totals.calls_refused_after_emission > 30, "{totals:?}");
        assert!(totals.replayed_records > 10, "{totals:?}");
    }

    /// Every call of a file read in parts of one line each, in order.
    fn calls_in_parts(path: &Path) -> Vec<(String, Option<u64>)> {
        let part = PartLimit {
            records: usize::MAX,
            bytes: 1,
        };
        let mut calls = Vec::new();
        let mut point = None;
        loop {
            let (parse, transaction) = parse_claude_file_part(
                path,
                point.take(),
                ClaudePrefixCheck::Window,
                0,
                WINDOW,
                ClaudeFileOptions::default(),
                &std::sync::atomic::AtomicBool::new(false),
                None,
                part,
            );
            transaction.commit();
            let read = parse.calls.into_iter();
            calls.extend(read.map(|call| (call.call_key, call.usage.output)));
            if !parse.more {
                assert_eq!(parse.pending_calls, 0);
                return calls;
            }
            point = parse.resume;
        }
    }

    /// The lines of a call stand close together, so a cut between them must not
    /// hand over the first ones alone. A line that comes much later finds a call
    /// that was handed over, as it does in a file that grew.
    #[test]
    fn a_cut_between_the_lines_of_a_call_does_not_split_the_call() {
        let other_lines =
            |count: u64| "{\"type\":\"user\"}\n".repeat(usize::try_from(count).unwrap());
        for (between, expected) in [
            (0, vec![Some(9)]),
            (HELD_BACK_LINES - 1, vec![Some(9)]),
            (HELD_BACK_LINES, vec![Some(7), Some(9)]),
        ] {
            let (_dir, path) = file_with(
                &[
                    record("r1", 7, Some("end_turn")),
                    other_lines(between),
                    record("r1", 9, Some("end_turn")),
                    other_lines(2 * HELD_BACK_LINES),
                ]
                .concat(),
            );
            let outputs: Vec<_> = calls_in_parts(&path)
                .into_iter()
                .map(|call| call.1)
                .collect();
            assert_eq!(outputs, expected, "{between} lines between");
        }
    }

    #[test]
    fn dirty_scheduling_preserves_order_pending_refusals_and_late_changes() {
        let mut state = ClaudeParseState::default();
        let mut counts = ClaudeParseCounts::default();
        let mut buffer = Vec::new();
        for (id, output, stop) in [
            ("z", 3, None),
            ("a", 2, Some("end_turn")),
            ("refused", 3, None),
        ] {
            parse_line(
                record(id, output, stop).as_bytes(),
                &mut buffer,
                &mut state,
                &mut counts,
                false,
                None,
            );
        }
        let first = state.take_emissions(false, false, None);
        assert_eq!(
            first
                .iter()
                .map(|call| call.call_key.as_str())
                .collect::<Vec<_>>(),
            ["a"]
        );
        assert_eq!(state.pending_calls(), 2);
        parse_line(
            record("refused", 1, None).as_bytes(),
            &mut buffer,
            &mut state,
            &mut counts,
            false,
            None,
        );
        assert_eq!(state.pending_calls(), 1);
        parse_line(
            record("a", 4, Some("end_turn")).as_bytes(),
            &mut buffer,
            &mut state,
            &mut counts,
            false,
            None,
        );
        let quiet = state.take_emissions(true, false, None);
        assert_eq!(
            quiet
                .iter()
                .map(|call| call.call_key.as_str())
                .collect::<Vec<_>>(),
            ["z", "a"]
        );
        assert_eq!(quiet[0].usage.output, Some(3));
        assert_eq!(quiet[1].usage.output, Some(4));
        assert_eq!(state.pending_calls(), 0);
        assert_eq!(counts.calls_refused, 1);
        assert_eq!(counts.calls_refused_after_emission, 0);
        parse_line(
            record("a", 4, Some("end_turn")).as_bytes(),
            &mut buffer,
            &mut state,
            &mut counts,
            false,
            None,
        );
        assert!(state.take_emissions(true, false, None).is_empty());
    }

    fn record(request: &str, output: u64, stop: Option<&str>) -> String {
        let stop = stop.map_or("null".to_string(), |stop| format!("\"{stop}\""));
        format!(
            r#"{{"type":"assistant","timestamp":"2026-09-01T00:00:01.000Z","requestId":"{request}","sessionId":"s1","cwd":"/work/a.b-c","message":{{"id":"msg_{request}","model":"claude-opus-5","stop_reason":{stop},"usage":{{"input_tokens":3,"output_tokens":{output},"cache_read_input_tokens":5,"cache_creation_input_tokens":7,"cache_creation":{{"ephemeral_5m_input_tokens":2,"ephemeral_1h_input_tokens":5}}}}}}}}"#
        ) + "\n"
    }

    fn file_with(contents: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        std::fs::write(&path, contents).unwrap();
        (dir, path)
    }

    fn append(path: &Path, text: &str) {
        let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(text.as_bytes()).unwrap();
    }

    fn parse(path: &Path, previous: Option<ClaudeResumePoint>, now: i64) -> ClaudeResumableParse {
        parse_claude_file_resumable(path, previous, ClaudePrefixCheck::Window, now, WINDOW)
    }

    #[test]
    fn bookkeeping_records_and_other_shapes_are_not_skipped_lines() {
        let (_dir, path) = file_with(concat!(
            "{\"type\":\"last-prompt\",\"text\":\"hi\"}\n",
            "{\"type\":\"user\",\"message\":\"a plain string\"}\n",
            "\n"
        ));
        let parse = parse(&path, None, 0);
        assert_eq!(parse.counts.lines, 3);
        assert_eq!(parse.counts.skipped_lines, 0);
        assert!(parse.calls.is_empty());
    }

    #[test]
    fn absent_counter_stays_absent_and_negative_counter_is_a_skipped_line() {
        let (_dir, path) = file_with(concat!(
            r#"{"type":"assistant","requestId":"r1","message":{"model":"claude-opus-5","stop_reason":"end_turn","usage":{"input_tokens":3}}}"#,
            "\n",
            r#"{"type":"assistant","requestId":"r2","message":{"model":"claude-opus-5","stop_reason":"end_turn","usage":{"input_tokens":-3}}}"#,
            "\n"
        ));
        let parse = parse(&path, None, 0);
        assert_eq!(parse.counts.skipped_lines, 1);
        assert_eq!(parse.calls.len(), 1);
        let call = &parse.calls[0];
        assert_eq!(call.usage.input, Some(3));
        assert_eq!(call.usage.output, None);
        assert_eq!(call.usage.cache_write_unsplit, None);
        assert_eq!(
            call.occurred_at_ms, None,
            "no timestamp: undated, not mtime"
        );
    }

    #[test]
    fn flat_cache_write_without_split_is_kept_unsplit() {
        let (_dir, path) = file_with(concat!(
            r#"{"type":"assistant","requestId":"r1","message":{"model":"claude-opus-5","stop_reason":"end_turn","usage":{"input_tokens":3,"cache_creation_input_tokens":9}}}"#,
            "\n"
        ));
        let call = &parse(&path, None, 0).calls[0];
        assert_eq!(
            (
                call.usage.cache_write_5m,
                call.usage.cache_write_1h,
                call.usage.cache_write_unsplit
            ),
            (None, None, Some(9))
        );
    }

    #[test]
    fn flat_cache_write_with_zero_or_missing_split_parts_is_kept_unsplit() {
        for split in [
            r#"{"ephemeral_5m_input_tokens":0,"ephemeral_1h_input_tokens":0}"#,
            r#"{"ephemeral_5m_input_tokens":0}"#,
            r#"{"ephemeral_1h_input_tokens":0}"#,
            "{}",
        ] {
            let text = format!(
                r#"{{"type":"assistant","requestId":"r1","message":{{"model":"claude-opus-5","stop_reason":"end_turn","usage":{{"input_tokens":3,"cache_creation_input_tokens":12,"cache_creation":{split}}}}}}}"#
            ) + "\n";
            let (_dir, path) = file_with(&text);
            let usage = &parse(&path, None, 0).calls[0].usage;
            assert_eq!(
                (
                    usage.cache_write_5m,
                    usage.cache_write_1h,
                    usage.cache_write_unsplit
                ),
                (None, None, Some(12)),
                "{split}"
            );
        }
    }

    #[test]
    fn nonzero_cache_write_split_wins_over_disagreeing_flat_count() {
        for flat in [0, 12] {
            let (_dir, path) = file_with(&live_record(
                "r1",
                "2026-09-25T10:40:42.064Z",
                "claude-opus-5",
                [3, 6, 0, flat],
                7,
            ));
            let usage = &parse(&path, None, 0).calls[0].usage;
            assert_eq!(
                (
                    usage.cache_write_5m,
                    usage.cache_write_1h,
                    usage.cache_write_unsplit
                ),
                (Some(0), Some(7), None),
                "flat count {flat}"
            );
        }
    }

    #[test]
    fn synthetic_and_request_less_records_are_counted_not_ingested() {
        let (_dir, path) = file_with(concat!(
            r#"{"type":"assistant","message":{"model":"<synthetic>","usage":{"input_tokens":0}}}"#,
            "\n",
            r#"{"type":"assistant","message":{"model":"claude-opus-5","stop_reason":"end_turn","usage":{"input_tokens":0}}}"#,
            "\n"
        ));
        let parse = parse(&path, None, 0);
        assert!(parse.calls.is_empty());
        assert_eq!(parse.counts.synthetic_records, 1);
        assert_eq!(parse.counts.records_without_request_id, 1);
        assert_eq!(parse.counts.records_keyed_by_message_id, 0);
    }

    /// One record of a call whose `requestId` a gateway dropped. `request`
    /// is the raw JSON member for `requestId` (or empty for none).
    fn gateway_record(request: &str, message: &str, input: u64, output: u64) -> String {
        format!(
            r#"{{"type":"assistant","timestamp":"2026-09-01T00:00:01.000Z",{request}"sessionId":"s1","cwd":"/work/gw","message":{{"id":"{message}","model":"claude-opus-5","stop_reason":"end_turn","usage":{{"input_tokens":{input},"output_tokens":{output}}}}}}}"#
        ) + "\n"
    }

    #[test]
    fn billed_record_without_request_id_is_keyed_by_its_message_id() {
        // Absent, null and empty `requestId` all count as missing. The two
        // records of the second call fold into one call under one key.
        let (_dir, path) = file_with(
            &[
                gateway_record("", "msg_gw_1", 1200, 42),
                gateway_record(r#""requestId":null,"#, "msg_gw_2", 10, 1),
                gateway_record(r#""requestId":"","#, "msg_gw_2", 10, 2),
                // Zero usage with a message id: still a local notice.
                gateway_record("", "msg_notice", 0, 0),
                // Usage but no message id: nothing to key the call by.
                gateway_record("", "", 5, 5),
                record("req_1", 3, Some("end_turn")),
            ]
            .concat(),
        );
        let parse = parse(&path, None, 0);
        let keys = parse
            .calls
            .iter()
            .map(|call| (call.call_key.as_str(), call.request_id.as_deref()))
            .collect::<Vec<_>>();
        assert_eq!(
            keys,
            [
                ("msg_gw_1", None),
                ("msg_gw_2", None),
                ("req_1", Some("req_1"))
            ]
        );
        assert_eq!(parse.calls[0].message_id.as_deref(), Some("msg_gw_1"));
        assert_eq!(parse.calls[0].usage.input, Some(1200));
        assert_eq!(parse.calls[1].records, 2);
        assert_eq!(parse.calls[1].usage.output, Some(2));
        assert_eq!(parse.counts.records_keyed_by_message_id, 3);
        assert_eq!(parse.counts.records_without_request_id, 2);
        assert_eq!(parse.counts.usage_records, 4);
    }

    #[test]
    fn message_id_key_equal_to_a_request_id_key_is_refused_not_merged() {
        // Anthropic ids never collide (`req_` against `msg_`); a transcript
        // where they do is not trusted to say which call is which.
        let (_dir, path) = file_with(
            &[
                record("same", 3, Some("end_turn")),
                gateway_record("", "same", 10, 1),
            ]
            .concat(),
        );
        let parse = parse(&path, None, 0);
        assert!(parse.calls.is_empty(), "{:?}", parse.calls);
        assert_eq!(parse.counts.calls_refused, 1);
    }

    #[test]
    fn a_complete_call_is_emitted_once_and_an_identical_late_copy_is_not_re_emitted() {
        let (_dir, path) = file_with(&record("r1", 10, Some("tool_use")));
        let first = parse(&path, None, 0);
        assert_eq!(first.calls.len(), 1);
        append(&path, &record("r1", 10, Some("tool_use")));
        let second = parse(&path, first.resume, 1);
        assert!(second.resumed);
        assert!(second.calls.is_empty());
        assert_eq!(second.counts.usage_records, 1);
    }

    #[test]
    fn a_late_copy_that_grows_an_emitted_call_is_emitted_again_for_quarantine() {
        let (_dir, path) = file_with(&record("r1", 10, Some("tool_use")));
        let first = parse(&path, None, 0);
        append(&path, &record("r1", 12, Some("tool_use")));
        let second = parse(&path, first.resume, 1);
        assert_eq!(second.calls.len(), 1);
        assert_eq!(second.calls[0].usage.output, Some(12));
    }

    /// An assistant record shaped like a live Claude Code 2.1 record, with
    /// the four flat counters `[input, output, cache_read, cache_creation]`
    /// and a 1h-only cache-write split.
    fn live_record(
        request: &str,
        timestamp: &str,
        model: &str,
        flat: [u64; 4],
        split_1h: u64,
    ) -> String {
        let [input, output, cache_read, cache_creation] = flat;
        format!(
            r#"{{"type":"assistant","uuid":"u-{request}-{input}","timestamp":"{timestamp}","requestId":"{request}","sessionId":"s1","cwd":"/work/hook-live","message":{{"id":"msg_{request}","model":"{model}","stop_reason":"tool_use","usage":{{"input_tokens":{input},"cache_creation_input_tokens":{cache_creation},"cache_read_input_tokens":{cache_read},"output_tokens":{output},"cache_creation":{{"ephemeral_1h_input_tokens":{split_1h},"ephemeral_5m_input_tokens":0}},"iterations":[{{"input_tokens":2,"output_tokens":115}}]}}}}}}"#
        ) + "\n"
    }

    /// The original record of a call; its values come from a real Claude
    /// Code 2.1.282 transcript that was later compacted.
    fn original(output: u64) -> String {
        live_record(
            "req_A",
            "2026-09-25T10:40:42.064Z",
            "claude-sonnet-5",
            [2, output, 109_580, 354],
            354,
        )
    }

    /// Claude Code's copy of the original after a compaction: same request,
    /// message, timestamp and split; zero flat counters.
    fn replay_copy() -> String {
        live_record(
            "req_A",
            "2026-09-25T10:40:42.064Z",
            "claude-sonnet-5",
            [0, 0, 0, 0],
            354,
        )
    }

    fn compact_boundary() -> String {
        concat!(
            r#"{"type":"system","subtype":"compact_boundary","content":"Conversation compacted","compactMetadata":{"trigger":"manual","preTokens":110244,"postTokens":129},"timestamp":"2026-09-25T10:41:27.755Z","sessionId":"s1","cwd":"/work/hook-live"}"#,
            "\n",
            r#"{"type":"user","isCompactSummary":true,"timestamp":"2026-09-25T10:41:27.753Z","message":{"role":"user","content":"summary"}}"#,
            "\n"
        )
        .to_string()
    }

    fn assert_original_usage(call: &ClaudeCodeCall) {
        assert_eq!(
            call.usage,
            ClaudeCallUsage {
                input: Some(2),
                output: Some(115),
                cache_read: Some(109_580),
                cache_write_5m: Some(0),
                cache_write_1h: Some(354),
                cache_write_unsplit: None,
                split_from_turns: false,
            }
        );
        assert_eq!(call.records, 1, "the replay copy is not folded in");
    }

    #[test]
    fn a_compaction_replay_is_ignored_not_refused_and_the_original_is_emitted_once() {
        let (_dir, path) = file_with(&(original(115) + &compact_boundary() + &replay_copy()));
        let parse = parse(&path, None, 0);
        assert_eq!(parse.calls.len(), 1);
        assert_original_usage(&parse.calls[0]);
        assert_eq!(parse.counts.calls_refused, 0);
        assert_eq!(parse.counts.replayed_records, 1);
        assert_eq!(parse.counts.replay_only_calls, 0);
        assert_eq!(parse.counts.usage_records, 2);
    }

    #[test]
    fn a_compaction_replay_read_in_a_later_resumed_parse_is_ignored_and_not_re_emitted() {
        // Split once right after the original, and once between the boundary
        // and the copy: the call aggregate and the boundary both survive the
        // resume.
        let whole = [original(115), compact_boundary(), replay_copy()];
        for split in 1..=2 {
            let (_dir, path) = file_with(&whole[..split].concat());
            let first = parse(&path, None, 0);
            assert_eq!(first.calls.len(), 1, "split {split}");
            assert_original_usage(&first.calls[0]);
            append(&path, &whole[split..].concat());
            let second = parse(&path, first.resume, 1);
            assert!(second.resumed, "split {split}");
            assert!(second.calls.is_empty(), "split {split}: no second emission");
            assert_eq!(second.counts.calls_refused, 0, "split {split}");
            assert_eq!(second.counts.replayed_records, 1, "split {split}");
            assert_eq!(second.pending_calls, 0, "split {split}");
        }
    }

    #[test]
    fn a_replay_with_no_original_in_the_file_is_counted_and_never_emitted() {
        let (_dir, path) = file_with(&(compact_boundary() + &replay_copy() + &replay_copy()));
        let parse = parse(&path, None, 0);
        assert!(parse.calls.is_empty());
        assert_eq!(parse.pending_calls, 0);
        assert_eq!(parse.counts.calls_refused, 0);
        assert_eq!(parse.counts.replayed_records, 2);
        assert_eq!(parse.counts.replay_only_calls, 1);
    }

    #[test]
    fn a_partial_counter_decrease_is_still_refused_after_a_compaction() {
        let decreased = original(115).replace(r#""output_tokens":115,"#, r#""output_tokens":100,"#);
        assert_ne!(decreased, original(115));
        let (_dir, path) = file_with(&(original(115) + &compact_boundary() + &decreased));
        let parse = parse(&path, None, 0);
        assert!(parse.calls.is_empty());
        assert_eq!(parse.counts.calls_refused, 1);
        assert_eq!(parse.counts.replayed_records, 0);
    }

    #[test]
    fn a_zeroed_copy_that_names_another_model_is_refused() {
        let other_model = live_record(
            "req_A",
            "2026-09-25T10:40:42.064Z",
            "claude-opus-5",
            [0, 0, 0, 0],
            354,
        );
        let (_dir, path) = file_with(&(original(115) + &compact_boundary() + &other_model));
        let parse = parse(&path, None, 0);
        assert!(parse.calls.is_empty());
        assert_eq!(parse.counts.calls_refused, 1);
        assert_eq!(parse.counts.replayed_records, 0);
    }

    #[test]
    fn a_zeroed_copy_with_no_boundary_before_it_is_still_refused() {
        let (_dir, path) = file_with(&(original(115) + &replay_copy()));
        let parse = parse(&path, None, 0);
        assert!(parse.calls.is_empty());
        assert_eq!(parse.counts.calls_refused, 1);
        assert_eq!(parse.counts.replayed_records, 0);
    }

    #[test]
    fn an_all_zero_call_that_is_not_a_replay_is_still_emitted() {
        // Before any boundary, and after one but timestamped after it: both
        // are genuine records of a zero-usage call.
        let before = live_record(
            "req_Z1",
            "2026-09-25T10:40:00.000Z",
            "claude-sonnet-5",
            [0, 0, 0, 0],
            0,
        );
        let after = live_record(
            "req_Z2",
            "2026-09-25T10:42:00.000Z",
            "claude-sonnet-5",
            [0, 0, 0, 0],
            0,
        );
        let (_dir, path) = file_with(&(before + &compact_boundary() + &after));
        let parse = parse(&path, None, 0);
        let ids: Vec<&str> = parse
            .calls
            .iter()
            .map(|call| call.call_key.as_str())
            .collect();
        assert_eq!(ids, ["req_Z1", "req_Z2"]);
        for call in &parse.calls {
            assert_eq!((call.usage.input, call.usage.output), (Some(0), Some(0)));
        }
        assert_eq!(parse.counts.replayed_records, 0);
        assert_eq!(parse.counts.calls_refused, 0);
    }

    #[test]
    fn a_rewritten_prefix_rereads_from_scratch() {
        let (_dir, path) = file_with(&record("r1", 10, Some("end_turn")));
        let first = parse(&path, None, 0);
        std::fs::write(&path, record("r2", 10, Some("end_turn"))).unwrap();
        let second = parse(&path, first.resume, 1);
        assert!(!second.resumed);
        assert_eq!(second.calls.len(), 1);
        assert_eq!(second.calls[0].call_key, "r2");
    }
}
