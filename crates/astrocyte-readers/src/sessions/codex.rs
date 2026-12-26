// Copied from tokscale v4.17.0 (tag commit
// dcf8d3656bbcecf05d112c6f35f9be328e4f66b7),
// crates/tokscale-core/src/sessions/codex.rs.
// tokscale is MIT licensed, Copyright (c) 2025 Junho Yeo.
// See ../../LICENSE-tokscale for the full upstream license text.
//
// ASTROCYTE DIVERGENCE (whole file): upstream folds a rollout into
// `UnifiedMessage` totals for reporting. Astrocyte prices each API call as
// its own ledger row, so this copy keeps only the record shapes
// (`CodexEntry`, `CodexPayload`, `CodexInfo`, `CodexTokenUsage`), the
// timestamp parse, the "unchanged cumulative total is a repeat" rule, the
// `session_meta` fork markers (`forked_from_id` and
// `source.subagent.thread_spawn.parent_thread_id`) and the UUID v7
// millisecond comparison upstream uses to tell a fork's replayed parent turns
// from its own. It adds: counters that stay absent instead of decoding as
// zero, disjoint roles that refuse (rather than clamp) an impossible
// subtraction, a content-stable per-call identity, a per-turn working
// directory, and a resumable byte-offset read. Dropped as not needed for
// ingest: headless `codex exec --json` stdout lines, agent/subagent display
// buckets, OpenClaw ownership, turn-start and duration bookkeeping, the
// deferred-model queue, and the "stale regression" heuristic (a regressing
// total is counted and not ingested instead, except that Codex's own reset to
// zero counters starts a new baseline). Divergences inside retained
// code are marked inline. Archive bounds, request settlement and activity
// diagnostics are adapted from tokscale v4.20.0 (c1973901fc2f7ba0d134252bfd923c714cc123db).

//! Codex CLI session reader.
//!
//! Reads `~/.codex/sessions/YYYY/MM/DD/rollout-*.jsonl` and `.jsonl.zst`
//! (and the same shapes under `~/.codex/archived_sessions/`). Every record is
//! `{"timestamp","ordinal","type","payload"}`.
//!
//! Codex writes an `event_msg` `token_count` record after every completed
//! model response. `last_token_usage` is that response's usage and
//! `total_token_usage` the thread's running total. The same totals are
//! re-sent in later `token_count` records (rate-limit updates) without a new
//! response; those repeats are recognised by an unchanged total and skipped.
//! One advancing `token_count` is one [`CodexCall`].
//!
//! When a request exceeds the context window, Codex replaces the running total
//! with zero counters and a `total_tokens` equal to the window
//! (`TokenUsageInfo::fill_to_context_window` in codex-rs/protocol). That record
//! is no response: it is the new baseline for the totals after it.
//!
//! Token convention, measured 2026-09-24 over every `token_count` on the
//! development machine (29 files, 494 `token_count` records, 487 with usage):
//! `total_tokens == input_tokens + output_tokens` in 487 of 487 running
//! totals and 486 of 487 per-response blocks (the exception is a repeat whose
//! per-response block is all zeros beside a non-zero `total_tokens`, and it
//! is skipped as a repeat). Reasoning is non-zero in 480 totals and still not
//! added on top, so `reasoning_output_tokens` is inside `output_tokens`. No
//! record has `cached_input_tokens > input_tokens` (486 have cached input) or
//! `reasoning_output_tokens > output_tokens`, as a subset relation requires.
//! `cache_write_input_tokens` is 0 in every record. OpenAI's prompt caching page
//! and Codex's own test (100 input, 40 cached, 60 written) show that a cache write
//! is inside `input_tokens` as well, beside the cached part.

use super::jsonl_resume::{JsonlResumePoint, PrefixCheck, PREFIX_WINDOW_BYTES};
use super::normalize_workspace_key;
use super::utils::{parse_json_line, parse_rfc3339_millis};
use serde::Deserialize;
use std::collections::{HashMap, VecDeque};
use std::path::Path;

#[path = "codex_archive.rs"]
mod archive;

/// Whether the rollout is a compressed archive rather than appendable JSONL.
pub fn is_codex_archive(path: &Path) -> bool {
    path.extension().is_some_and(|extension| extension == "zst")
        && path
            .with_extension("")
            .extension()
            .is_some_and(|extension| extension == "jsonl")
}

/// The thread that a plain rollout records, if its first line says that this is
/// a conversation of its own. `None` for a fork or a subagent, whose rollout
/// starts with a copy of another thread's history, and if the line can't tell.
pub fn independent_thread(path: &Path) -> Option<String> {
    use std::io::{BufRead, BufReader, Read};
    // The line also holds Codex's instructions, tens of kilobytes of text.
    const FIRST_LINE_LIMIT: u64 = 1024 * 1024;
    let mut line = Vec::new();
    let file = crate::read_io::open(path).ok()?;
    BufReader::new(file.take(FIRST_LINE_LIMIT))
        .read_until(b'\n', &mut line)
        .ok()?;
    let entry: CodexEntry = serde_json::from_slice(&line).ok()?;
    let payload = entry.payload?;
    if entry.entry_type != "session_meta" || fork_parent(&payload).is_some() {
        return None;
    }
    let thread = payload.id.or_else(|| payload.session_id.clone())?;
    let own_session = payload.session_id.is_none_or(|session| session == thread);
    own_session.then_some(thread)
}

/// Bytes of the already-consumed prefix that a [`CodexPrefixCheck::Window`]
/// resume re-hashes.
///
/// ASTROCYTE DIVERGENCE: tokscale's incremental Codex parse trusts the stored
/// offset. This reader resumes through the shared append-only JSONL resume in
/// `jsonl_resume.rs`, which the Claude Code reader also uses.
pub const CODEX_PREFIX_WINDOW_BYTES: u64 = PREFIX_WINDOW_BYTES;

/// How much of a file's already-consumed prefix to re-hash before trusting a
/// resume point: the shared [`PrefixCheck`].
pub type CodexPrefixCheck = PrefixCheck;

/// One rollout record.
///
/// ASTROCYTE DIVERGENCE: adds `ordinal`, the record's position in its
/// thread, used only when a usage record has no turn id.
#[derive(Debug, Deserialize)]
struct CodexEntry {
    #[serde(rename = "type")]
    entry_type: String,
    timestamp: Option<String>,
    ordinal: Option<u64>,
    payload: Option<CodexPayload>,
}

/// The payload fields this reader uses, from `session_meta`, `turn_context`,
/// `world_state` and `event_msg` payloads alike; every field is optional because each
/// payload kind carries only some of them.
///
/// ASTROCYTE DIVERGENCE: adds `session_id` (the conversation a subagent
/// thread belongs to; `id` is the thread's own id) and drops the display and
/// ownership fields upstream uses.
#[derive(Debug, Deserialize)]
struct CodexPayload {
    #[serde(rename = "type")]
    payload_type: Option<String>,
    id: Option<String>,
    session_id: Option<String>,
    forked_from_id: Option<String>,
    source: Option<serde_json::Value>,
    cwd: Option<String>,
    model_provider: Option<String>,
    model: Option<String>,
    turn_id: Option<String>,
    info: Option<CodexInfo>,
    thread_id: Option<String>,
    response_id: Option<String>,
    usage: Option<CodexTokenUsage>,
    thread_settings: Option<CodexThreadSettings>,
    /// The snapshot of a `world_state` record. Kept as any value, so that
    /// another record's `state` of a different shape can't fail its line.
    state: Option<serde_json::Value>,
}

impl CodexPayload {
    /// The model a `world_state` record names: its `model` section is the name
    /// itself or, in other versions, an object holding it.
    fn world_state_model(&self) -> Option<String> {
        let section = self.state.as_ref()?.get("model")?;
        let name = section
            .as_str()
            .or_else(|| section.get("model").and_then(serde_json::Value::as_str))?;
        (!name.is_empty()).then(|| name.to_string())
    }
}

/// The settings snapshot of a `thread_settings_applied` record. No other record
/// names a service tier.
#[derive(Debug, Deserialize)]
struct CodexThreadSettings {
    service_tier: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CodexInfo {
    last_token_usage: Option<CodexTokenUsage>,
    total_token_usage: Option<CodexTokenUsage>,
    /// The model's context window, kept for cache diagnostics. Decoded
    /// leniently so a malformed value cannot make a record that decoded
    /// before fail now.
    #[serde(default, deserialize_with = "super::lenient::unsigned")]
    model_context_window: Option<u64>,
}

/// One usage block as Codex reported it.
///
/// ASTROCYTE DIVERGENCE: upstream decodes `Option<i64>` and then turns absent
/// and negative values into zero (`unwrap_or(0).max(0)`), which is harmless
/// in a total and wrong in a priced row. Here every counter is
/// `Option<u64>`: an absent counter stays absent, and a negative one fails
/// the record's decode, which is counted as a skipped line. Upstream's
/// `cache_read_input_tokens` alias is dropped (no measured record has it) and
/// `cache_write_input_tokens` is added.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct CodexTokenUsage {
    input_tokens: Option<u64>,
    cached_input_tokens: Option<u64>,
    cache_write_input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    reasoning_output_tokens: Option<u64>,
    total_tokens: Option<u64>,
}

impl CodexTokenUsage {
    fn fields(&self) -> [Option<u64>; 6] {
        [
            self.input_tokens,
            self.cached_input_tokens,
            self.cache_write_input_tokens,
            self.output_tokens,
            self.reasoning_output_tokens,
            self.total_tokens,
        ]
    }

    /// True when any counter reported in both is lower here than in
    /// `previous`: a running total that went backwards.
    fn regresses_from(&self, previous: &Self) -> bool {
        self.fields()
            .into_iter()
            .zip(previous.fields())
            .any(|(now, before)| matches!((now, before), (Some(now), Some(before)) if now < before))
    }

    /// True when every token counter is zero, as after a context-window reset.
    /// `total_tokens` is not one of them: a reset sets it to the window size.
    fn counters_are_zero(&self) -> bool {
        matches!((self.input_tokens, self.output_tokens), (Some(0), Some(0)))
            && self.fields()[..5]
                .iter()
                .all(|counter| counter.unwrap_or(0) == 0)
    }

    /// True when `self - previous`, counter by counter, is exactly `last`.
    /// A counter present on one side only cannot be checked, so it fails.
    fn advances_by(&self, previous: &Self, last: &Self) -> bool {
        self.fields()
            .into_iter()
            .zip(previous.fields())
            .zip(last.fields())
            .all(|((now, before), step)| match (now, before, step) {
                (None, None, None) => true,
                (Some(now), Some(before), Some(step)) => now.checked_sub(before) == Some(step),
                _ => false,
            })
    }
}

/// One disjoint role derived from Codex's nested counters.
///
/// Codex reports `cached_input_tokens` inside `input_tokens` and
/// `reasoning_output_tokens` inside `output_tokens`; the ledger stores
/// disjoint roles, so `input` and `output` are differences.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexDerived {
    /// The disjoint quantity.
    Measured(u64),
    /// The gross counter was not reported: nothing to store.
    Absent,
    /// The gross counter was reported but the disjoint part cannot be known
    /// without a guess, because the counter to subtract is absent.
    Underivable,
    /// The subtraction would go negative (`cached + written > input` or
    /// `reasoning > output`), which the nested convention forbids. Stored
    /// without a quantity so it never prices; never clamped.
    Conflicted,
}

impl CodexDerived {
    pub fn quantity(self) -> Option<u64> {
        match self {
            Self::Measured(quantity) => Some(quantity),
            Self::Absent | Self::Underivable | Self::Conflicted => None,
        }
    }
}

/// Usage of one call in disjoint roles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodexCallUsage {
    /// `input_tokens - cached_input_tokens - cache_write_input_tokens`: ordinary
    /// input. Older versions of Codex don't report the last counter, and then
    /// nothing is subtracted for it.
    pub input: CodexDerived,
    /// `cached_input_tokens` verbatim.
    pub cache_read: Option<u64>,
    /// `cache_write_input_tokens` verbatim.
    pub cache_write: Option<u64>,
    /// `output_tokens - reasoning_output_tokens`: visible output.
    pub output: CodexDerived,
    /// `reasoning_output_tokens` verbatim.
    pub reasoning: Option<u64>,
}

impl CodexCallUsage {
    fn from_usage(usage: &CodexTokenUsage) -> Self {
        let input = match (usage.input_tokens, usage.cached_input_tokens) {
            (None, _) => CodexDerived::Absent,
            (Some(_), None) => CodexDerived::Underivable,
            (Some(input), Some(cached)) => input
                .checked_sub(cached)
                .and_then(|rest| rest.checked_sub(usage.cache_write_input_tokens.unwrap_or(0)))
                .map_or(CodexDerived::Conflicted, CodexDerived::Measured),
        };
        let output = match (usage.output_tokens, usage.reasoning_output_tokens) {
            (None, _) => CodexDerived::Absent,
            // Reasoning is inside output, so without the reasoning count the
            // visible part is unknown. Storing the gross output as visible
            // output would be a guess that reasoning was zero.
            (Some(_), None) => CodexDerived::Underivable,
            (Some(output), Some(reasoning)) => output
                .checked_sub(reasoning)
                .map_or(CodexDerived::Conflicted, CodexDerived::Measured),
        };
        Self {
            input,
            cache_read: usage.cached_input_tokens,
            cache_write: usage.cache_write_input_tokens,
            output,
            reasoning: usage.reasoning_output_tokens,
        }
    }
}

/// One model response, from one advancing `token_count` record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexCall {
    /// True for calls emitted from `token_usage_record`; these use request
    /// identities rather than native `token_count` response positions.
    pub supplementary: bool,
    /// One-based line of the token-count record, retained across resumes.
    pub source_line: u64,
    pub set_aside_reason: Option<String>,
    /// `session_meta.session_id`: the conversation. A subagent thread
    /// carries its parent's value here, so it is shared by every thread of
    /// one conversation. Falls back to the thread id when absent.
    pub session_id: String,
    /// `session_meta.id`: this thread (one rollout file).
    pub thread_id: String,
    /// Stable per call: `<turn_id>:<n>` for the n-th response of the turn
    /// (1-based), or `<turn_id>:after-reset:<n>` for a response below the total
    /// the thread had before a context-window reset. See [`parse_codex_file_resumable`] for why.
    pub producer_ref: String,
    pub turn_id: Option<String>,
    /// From the latest `turn_context` before the record, verbatim.
    pub model: Option<String>,
    /// `session_meta.model_provider` verbatim.
    pub provider: Option<String>,
    /// The latest `turn_context` cwd, else the `session_meta` cwd; normalized.
    pub project_root: Option<String>,
    /// The `token_count` record's timestamp. Absent when it has none: never
    /// a file mtime.
    pub occurred_at_ms: Option<i64>,
    pub usage: CodexCallUsage,
    /// `info.model_context_window` of the `token_count` record, for cache
    /// diagnostics only. `None` for a `token_usage_record` call.
    pub context_limit: Option<u64>,
    /// The non-standard mode the turn was started with, in the Model Catalog's
    /// words. It is what Codex asked for; a rollout never says what was served.
    pub requested_mode: Option<String>,
}

/// Counts for one parse call. Every count covers only the lines this call
/// consumed, so a resumed parse reports the appended lines alone.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CodexParseCounts {
    /// Complete (newline-terminated) lines consumed.
    pub lines: u64,
    /// Complete lines that could not be read: not JSON, or a `session_meta`,
    /// `turn_context`, `task_started`, `thread_settings_applied` or
    /// `token_count` record whose fields do not decode (a negative counter, a wrong type). Reading continues past
    /// them. An unterminated final line is never consumed nor counted.
    pub skipped_lines: u64,
    /// `token_count` records seen.
    pub token_count_records: u64,
    /// `token_count` records with no usage (`info: null`), sent for
    /// rate-limit updates before the first response.
    pub token_counts_without_info: u64,
    /// `token_count` records whose running total equals the previous one:
    /// a re-send, not a new response.
    pub repeated_totals: u64,
    /// Advancing `token_count` records: one per response, including fork
    /// replays.
    pub usage_records: u64,
    /// Responses in a forked thread's replay of its parent's history,
    /// recorded by the parent's own file and not emitted again here.
    pub fork_replays_skipped: u64,
    /// `token_count` records whose running total went backwards. Not
    /// ingested; none measured. A re-send of such a total is a repeat.
    pub regressed_totals: u64,
    /// `token_count` records that reset the running total to zero counters
    /// after the context window filled. Not responses.
    pub total_resets: u64,
    /// Usage records lacking `total_token_usage` or `last_token_usage`.
    /// Not ingested: without the running total a repeat cannot be told from
    /// a new response. None measured.
    pub records_without_usage_pair: u64,
    /// Usage records with no preceding `session_meta` thread id, or with
    /// neither a turn id nor an ordinal. Not ingested; none measured.
    pub records_unidentifiable: u64,
    /// Ingested records whose `last_token_usage` is not exactly the growth
    /// of the running total since the previous response. None measured.
    pub last_disagrees_with_total: u64,
    /// Calls whose `input` is [`CodexDerived::Conflicted`].
    pub input_conflicts: u64,
    /// Calls whose `output` is [`CodexDerived::Conflicted`].
    pub output_conflicts: u64,
    /// Calls whose `input` or `output` is [`CodexDerived::Underivable`].
    pub underivable_roles: u64,
    pub supplementary_requests: u64,
}

impl CodexParseCounts {
    /// Usage records the reader saw and did not emit for a reason other than
    /// a benign repeat or a fork replay: a new shape nobody measured.
    pub fn usage_not_ingested(&self) -> u64 {
        self.regressed_totals + self.records_without_usage_pair + self.records_unidentifiable
    }

    super::utils::add_parse_counts!(
        lines,
        skipped_lines,
        token_count_records,
        token_counts_without_info,
        repeated_totals,
        usage_records,
        fork_replays_skipped,
        regressed_totals,
        total_resets,
        records_without_usage_pair,
        records_unidentifiable,
        last_disagrees_with_total,
        input_conflicts,
        output_conflicts,
        underivable_roles,
        supplementary_requests,
    );
}

/// Only the record type, for telling an unreadable record this reader
/// depends on (a skipped line) from a record of another kind whose shape the
/// typed decode does not expect (not skipped).
#[derive(Deserialize)]
struct EntryTypeProbe {
    #[serde(rename = "type")]
    entry_type: Option<String>,
}

/// Only an `event_msg` payload's type, for the same purpose.
#[derive(Deserialize)]
struct EventPayloadProbe {
    payload: Option<PayloadTypeProbe>,
}

#[derive(Deserialize)]
struct PayloadTypeProbe {
    #[serde(rename = "type")]
    payload_type: Option<String>,
}

/// Whether a line the typed decode rejected is a skipped line: not JSON, or
/// a record kind this reader depends on. Other kinds (`response_item` and
/// the rest) may carry shapes the typed decode was never meant to accept.
fn unreadable_line_is_skipped(trimmed: &str, buffer: &mut Vec<u8>) -> bool {
    let Some(probe) = parse_json_line::<EntryTypeProbe>(trimmed, buffer) else {
        return true;
    };
    match probe.entry_type.as_deref() {
        Some("session_meta") | Some("turn_context") | Some("token_usage_record") => true,
        Some("event_msg") => match parse_json_line::<EventPayloadProbe>(trimmed, buffer) {
            Some(EventPayloadProbe {
                payload: Some(PayloadTypeProbe { payload_type }),
            }) => matches!(
                payload_type.as_deref(),
                Some("token_count") | Some("task_started") | Some("thread_settings_applied")
            ),
            _ => true,
        },
        _ => false,
    }
}

#[derive(Debug, Clone)]
struct ThreadInfo {
    thread_id: String,
    session_id: String,
    provider: Option<String>,
    cwd: Option<String>,
    /// `session_meta` names a parent: the file starts with a replay of the
    /// parent's history.
    is_fork: bool,
    /// Millisecond timestamp in the thread id, when it is a UUID v7.
    created_ms: Option<u64>,
}

impl ThreadInfo {
    /// Whether a turn of this file is copied from the parent thread: `None`
    /// when a fork's turn id has no time to compare with the thread's own.
    fn copied_turn(&self, turn: Option<&str>) -> Option<bool> {
        if !self.is_fork {
            return Some(false);
        }
        // A parent's turn was minted before the fork's own thread, the fork's
        // turns at or after it.
        Some(turn.and_then(uuid_v7_millis)? < self.created_ms?)
    }
}

/// The mode a thread is set to, from its latest settings record.
#[derive(Debug, Clone, Default)]
struct ThreadMode {
    /// `None` for standard, chosen or not.
    mode: Option<String>,
    /// The thread the settings belong to. A fork's copy of its parent's history
    /// keeps the parent's id. Older records name no thread.
    owner: Option<String>,
}

/// Codex's service tier as the Model Catalog names the mode. A name that
/// neither knows is kept, so that its calls stay without a price instead of
/// getting the standard one.
fn catalog_mode(tier: String) -> Option<String> {
    match tier.as_str() {
        "" | "default" => None,
        "priority" => Some("fast".into()),
        _ => Some(tier),
    }
}

/// Parse state for one file, carried across resumed reads.
#[derive(Debug, Clone, Default)]
struct CodexParseState {
    lines: u64,
    thread: Option<ThreadInfo>,
    current_turn: Option<String>,
    current_model: Option<String>,
    current_cwd: Option<String>,
    /// What the next turn will start with.
    thread_mode: ThreadMode,
    /// What the current turn started with.
    turn_mode: ThreadMode,
    /// The current turn has a response. See [`CodexParseState::set_thread_mode`].
    turn_answered: bool,
    /// The running total the next one is compared with: that of the last
    /// response, or of the last reset.
    previous_total: Option<CodexTokenUsage>,
    /// The running total as it stood ignoring every reset; see [`TotalStep`].
    unreset_total: Option<CodexTokenUsage>,
    /// The total of the latest [`TotalStep::Regressed`] record since the last
    /// response, to tell a re-send of it.
    regressed_total: Option<CodexTokenUsage>,
    responses_in_turn: std::sync::Arc<std::sync::Mutex<TurnHistory>>,
    pending: Option<PendingRequest>,
    confirmations: VecDeque<(Option<String>, ResponseUsage)>,
    settled: VecDeque<(Option<String>, ResponseUsage)>,
    activity: bool,
}

/// What a running total says about the `token_count` record that carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TotalStep {
    /// The same total again: a re-send.
    Repeat,
    /// Zero counters after a larger total: a new baseline, not a response.
    Reset,
    /// A smaller total that is not a reset: not a response this reader can
    /// place.
    Regressed,
    /// A new response.
    ///
    /// `past_reset` is true when its total is still below what the thread had
    /// reached before a reset. Those responses are numbered on their own, as
    /// `<turn_id>:after-reset:<n>`, and this second numbering must stay.
    /// Earlier versions did not recognise a reset: they dropped these
    /// responses, and numbered only the ones from the point where the new total
    /// passed the old one. Ledgers hold those later responses as `<turn_id>:1`
    /// and so on. Counting the recovered responses in the same sequence would
    /// shift the numbers. A stored reference would then come back with another
    /// response's usage, which the ledger refuses as a contradiction, and the
    /// stored response would be recorded a second time under its new number.
    Response { past_reset: bool },
}

impl CodexParseState {
    /// Take the mode of a settings record. Codex builds a turn's settings when
    /// the turn starts and keeps them until it ends, so a change during a turn
    /// counts from the next one. Until the turn's first response the record can
    /// still be the one written for its start.
    fn set_thread_mode(&mut self, mode: ThreadMode) {
        if self.current_turn.is_none() || !self.turn_answered {
            self.turn_mode = mode.clone();
        }
        self.thread_mode = mode;
    }

    fn start_turn(&mut self, turn: Option<String>) {
        if self.current_turn != turn {
            self.turn_mode = self.thread_mode.clone();
            self.turn_answered = false;
        }
        self.current_turn = turn;
    }

    /// The mode a response of `turn` was requested in.
    fn requested_mode(&self, thread: &ThreadInfo, turn: Option<&str>) -> Option<String> {
        // Settings copied from the parent describe the parent's calls. A fork
        // writes its own when it starts, so they never reach its own calls
        // unless that record is missing, and then its mode is unknown.
        let parents = thread.is_fork
            && (self.turn_mode.owner.as_ref()).is_some_and(|owner| *owner != thread.thread_id);
        if parents && thread.copied_turn(turn) == Some(false) {
            return None;
        }
        self.turn_mode.mode.clone()
    }

    fn total_step(&self, total: &CodexTokenUsage) -> TotalStep {
        let advances = |from: &Option<CodexTokenUsage>| {
            from.as_ref()
                .is_none_or(|from| from != total && !total.regresses_from(from))
        };
        if advances(&self.unreset_total) {
            TotalStep::Response { past_reset: false }
        } else if [&self.previous_total, &self.regressed_total]
            .iter()
            .any(|seen| seen.as_ref() == Some(total))
        {
            TotalStep::Repeat
        } else if total.counters_are_zero() {
            TotalStep::Reset
        } else if advances(&self.previous_total) {
            TotalStep::Response { past_reset: true }
        } else {
            TotalStep::Regressed
        }
    }

    /// Whether this file also wrote a request record for the response of a
    /// `token_count` that can't be read. That record becomes a call by itself, so
    /// the response is not missing. Without the response's own usage, the request
    /// still unconfirmed in this turn is the one it reports.
    fn has_request_record(
        &self,
        last: Option<&CodexTokenUsage>,
        response_id: Option<&str>,
    ) -> bool {
        let pending = self
            .pending
            .as_ref()
            .filter(|pending| pending.call.turn_id == self.current_turn);
        let Some(last) = last else {
            return pending.is_some();
        };
        pending.is_some_and(|pending| same_response(&pending.response, last, response_id))
            || self.settled.iter().any(|(turn, response)| {
                *turn == self.current_turn && same_response(response, last, response_id)
            })
    }

    /// Evidence for the current line, whose usage does not become a call. None in
    /// a fork's copy of its parent's history: the parent's file has that line too.
    fn drop_usage(
        &self,
        reason: &str,
        recorded_otherwise: bool,
        set_aside: &mut Vec<CodexSetAside>,
    ) {
        let copied = (self.thread.as_ref())
            .and_then(|thread| thread.copied_turn(self.current_turn.as_deref()));
        if copied != Some(true) {
            set_aside.push(CodexSetAside {
                spending_missing: !recorded_otherwise,
                ..CodexSetAside::unread(self.lines, reason)
            });
        }
    }
}

const UNIDENTIFIABLE: &str =
    "Codex usage has no thread, or neither a turn nor a position that identifies the response";

#[derive(Debug, Default)]
struct TurnHistory {
    /// Responses seen, per reference prefix: a turn id, or
    /// `<turn_id>:after-reset`.
    rows: HashMap<String, u32>,
    active: bool,
    undo: Vec<(String, Option<u32>)>,
}

fn begin_turn_history(
    state: &CodexParseState,
    transaction: &mut super::claudecode::ReadTransaction,
) {
    let history = std::sync::Arc::clone(&state.responses_in_turn);
    {
        let mut held = history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert!(!held.active, "a Codex history read is already staged");
        held.active = true;
    }
    transaction.add(move |commit| {
        let mut held = history
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let undo = std::mem::take(&mut held.undo);
        if !commit {
            for (key, value) in undo.into_iter().rev() {
                if let Some(value) = value {
                    held.rows.insert(key, value);
                } else {
                    held.rows.remove(&key);
                }
            }
        }
        held.active = false;
    });
}

#[derive(Debug, Clone)]
struct PendingRequest {
    call: CodexCall,
    response: ResponseUsage,
    compacted: bool,
}

#[derive(Debug, Clone)]
struct ResponseUsage {
    response_id: Option<String>,
    usage: CodexTokenUsage,
}

fn same_response(left: &ResponseUsage, right: &CodexTokenUsage, right_id: Option<&str>) -> bool {
    let left_usage = &left.usage;
    matches!((left_usage.input_tokens, left_usage.output_tokens, right.input_tokens, right.output_tokens),
        (Some(li), Some(lo), Some(ri), Some(ro)) if li == ri && lo == ro)
        && !matches!((left.response_id.as_deref(), right_id), (Some(l), Some(r)) if l != r)
        && left_usage
            .fields()
            .into_iter()
            .zip(right.fields())
            .all(|(l, r)| !matches!((l, r), (Some(l), Some(r)) if l != r))
}

fn take_confirmation(
    records: &mut VecDeque<(Option<String>, ResponseUsage)>,
    turn: &Option<String>,
    usage: &CodexTokenUsage,
    response_id: Option<&str>,
) -> bool {
    let found = records.iter().position(|(record_turn, response)| {
        record_turn == turn && same_response(response, usage, response_id)
    });
    found.is_some_and(|index| records.remove(index).is_some())
}

fn remember_response(
    records: &mut VecDeque<(Option<String>, ResponseUsage)>,
    turn: Option<String>,
    response: ResponseUsage,
) {
    // Late confirmations are local to recent requests, not a transcript-sized cache.
    if records.len() == 256 {
        records.pop_front();
    }
    records.push_back((turn, response));
}

fn settle_pending(
    state: &mut CodexParseState,
    counts: &mut CodexParseCounts,
    calls: &mut Vec<CodexCall>,
) {
    if let Some(pending) = state.pending.take() {
        remember_response(
            &mut state.settled,
            pending.call.turn_id.clone(),
            pending.response,
        );
        counts.supplementary_requests += 1;
        calls.push(pending.call);
    }
}

/// Millisecond timestamp of a UUID v7 (its first 48 bits), or `None` for any
/// other id. Validate the same hyphenated hexadecimal spelling as upstream,
/// including the unused suffix, without allocating normalized strings.
fn uuid_v7_millis(id: &str) -> Option<u64> {
    let bytes = id.as_bytes();
    if bytes.len() != 36 || bytes[14] != b'7' {
        return None;
    }
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 8 | 13 | 18 | 23) {
            if *byte != b'-' {
                return None;
            }
        } else if !byte.is_ascii_hexdigit() {
            return None;
        }
    }
    let mut millis = 0_u64;
    for byte in bytes[..13].iter().filter(|byte| **byte != b'-') {
        let digit = match byte {
            b'0'..=b'9' => byte - b'0',
            b'a'..=b'f' => byte - b'a' + 10,
            b'A'..=b'F' => byte - b'A' + 10,
            _ => return None,
        };
        millis = (millis << 4) | u64::from(digit);
    }
    Some(millis)
}

fn fork_parent(payload: &CodexPayload) -> Option<&str> {
    payload
        .forked_from_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .or_else(|| {
            payload
                .source
                .as_ref()?
                .get("subagent")?
                .get("thread_spawn")?
                .get("parent_thread_id")?
                .as_str()
                .filter(|id| !id.is_empty())
        })
}

fn parse_line(
    payload: &[u8],
    buffer: &mut Vec<u8>,
    state: &mut CodexParseState,
    counts: &mut CodexParseCounts,
    calls: &mut Vec<CodexCall>,
    set_aside: &mut Vec<CodexSetAside>,
) {
    let Ok(text) = std::str::from_utf8(payload) else {
        counts.skipped_lines += 1;
        return;
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return;
    }
    let Some(entry) = parse_json_line::<CodexEntry>(trimmed, buffer) else {
        if unreadable_line_is_skipped(trimmed, buffer) {
            counts.skipped_lines += 1;
        }
        return;
    };
    let Some(payload) = entry.payload else {
        if entry.entry_type == "compacted" {
            if let Some(pending) = state.pending.as_mut() {
                pending.compacted = true;
            }
        }
        return;
    };
    if matches!(entry.entry_type.as_str(), "response_item" | "compacted")
        || (entry.entry_type == "event_msg"
            && payload.payload_type.as_deref() == Some("task_started"))
    {
        state.activity = true;
    }
    if entry.entry_type == "compacted" {
        if let Some(pending) = state.pending.as_mut() {
            pending.compacted = true;
        }
        return;
    }
    if ((entry.entry_type == "turn_context"
        || (entry.entry_type == "event_msg"
            && payload.payload_type.as_deref() == Some("task_started")))
        && payload.turn_id.is_some()
        && payload.turn_id != state.current_turn)
        || (entry.entry_type == "event_msg"
            && matches!(
                payload.payload_type.as_deref(),
                Some("task_complete" | "turn_aborted")
            )
            && (payload.turn_id.is_none()
                || state
                    .pending
                    .as_ref()
                    .is_some_and(|pending| pending.call.turn_id == payload.turn_id)))
    {
        settle_pending(state, counts, calls);
    }
    let mut suppress_token_count = false;
    let mut has_request_record = false;
    let response_id = payload.response_id.as_deref().filter(|id| !id.is_empty());
    if entry.entry_type == "event_msg" && payload.payload_type.as_deref() == Some("token_count") {
        // Before the request is settled or confirmed below.
        has_request_record = payload.info.as_ref().is_some_and(|info| {
            state.has_request_record(info.last_token_usage.as_ref(), response_id)
        });
        let accepted_last = payload.info.as_ref().and_then(|info| {
            let total = info.total_token_usage.as_ref()?;
            let last = info.last_token_usage.as_ref()?;
            match state.total_step(total) {
                TotalStep::Response { past_reset } => Some((last, past_reset)),
                TotalStep::Repeat | TotalStep::Reset | TotalStep::Regressed => None,
            }
        });
        if let Some((last, past_reset)) = accepted_last {
            if state.pending.as_ref().is_some_and(|pending| {
                pending.call.turn_id == state.current_turn
                    && same_response(&pending.response, last, response_id)
            }) {
                if past_reset {
                    // Earlier versions dropped this record and recorded the
                    // request under its own identity. Codex writes the request
                    // record first, so leave it to settle and add no native
                    // copy of a call that ledgers may already hold.
                    suppress_token_count = true;
                } else {
                    state.pending = None;
                }
            } else if take_confirmation(&mut state.settled, &state.current_turn, last, response_id)
            {
                suppress_token_count = true;
            } else {
                remember_response(
                    &mut state.confirmations,
                    state.current_turn.clone(),
                    ResponseUsage {
                        response_id: response_id.map(str::to_owned),
                        usage: last.clone(),
                    },
                );
            }
        }
        if state
            .pending
            .as_ref()
            .is_some_and(|pending| pending.compacted)
        {
            settle_pending(state, counts, calls);
        }
    }
    match (entry.entry_type.as_str(), payload.payload_type.as_deref()) {
        ("token_usage_record", _) => {
            let Some(thread) = state.thread.as_ref() else {
                counts.records_unidentifiable += 1;
                state.drop_usage(UNIDENTIFIABLE, false, set_aside);
                return;
            };
            if payload
                .thread_id
                .as_ref()
                .is_some_and(|id| id != &thread.thread_id)
            {
                return;
            }
            let turn = payload
                .turn_id
                .clone()
                .or_else(|| state.current_turn.clone());
            if thread.copied_turn(turn.as_deref()) == Some(true) {
                return;
            }
            let Some(usage) = payload.usage else {
                return;
            };
            if usage.fields().iter().all(Option::is_none) {
                return;
            }
            if take_confirmation(&mut state.confirmations, &turn, &usage, response_id) {
                return;
            }
            let request_id = response_id
                .map(|id| format!("response:{id}"))
                .or_else(|| entry.ordinal.map(|ordinal| format!("ordinal:{ordinal}")));
            let Some(request_id) = request_id else {
                counts.records_unidentifiable += 1;
                state.drop_usage(UNIDENTIFIABLE, false, set_aside);
                return;
            };
            let requested_mode = state.requested_mode(thread, turn.as_deref());
            let call = CodexCall {
                supplementary: true,
                source_line: state.lines,
                set_aside_reason: (thread.is_fork && turn.is_none())
                    .then(|| "fork replay cannot be identified without a turn id".into()),
                session_id: thread.session_id.clone(),
                thread_id: thread.thread_id.clone(),
                producer_ref: format!("{}:request:{request_id}", thread.thread_id),
                turn_id: turn,
                model: state.current_model.clone(),
                provider: thread.provider.clone(),
                project_root: state
                    .current_cwd
                    .as_deref()
                    .or(thread.cwd.as_deref())
                    .and_then(normalize_workspace_key),
                occurred_at_ms: parse_rfc3339_millis(entry.timestamp.as_deref()),
                usage: CodexCallUsage::from_usage(&usage),
                context_limit: None,
                requested_mode,
            };
            state.turn_answered = true;
            settle_pending(state, counts, calls);
            state.pending = Some(PendingRequest {
                call,
                response: ResponseUsage {
                    response_id: response_id.map(str::to_owned),
                    usage,
                },
                compacted: false,
            });
        }
        ("session_meta", _) => {
            // The first `session_meta` names the file's thread. Measured: one
            // per file, at ordinal 0. Upstream notes newer fork logs may embed
            // the parent's too; a later one never re-labels the thread.
            if state.thread.is_some() {
                return;
            }
            let thread_id = payload.id.clone().or_else(|| payload.session_id.clone());
            let session_id = payload.session_id.clone().or_else(|| payload.id.clone());
            if let (Some(thread_id), Some(session_id)) = (thread_id, session_id) {
                state.thread = Some(ThreadInfo {
                    created_ms: uuid_v7_millis(&thread_id),
                    thread_id,
                    session_id,
                    provider: payload.model_provider.clone(),
                    cwd: payload.cwd.clone(),
                    is_fork: fork_parent(&payload).is_some(),
                });
            }
        }
        ("turn_context", _) => {
            // ASTROCYTE DIVERGENCE: upstream clears the turn id on a
            // `turn_context` without one. Older Codex wrote a `turn_context`
            // without an id for every request of a turn (117 measured), each
            // after the turn's `task_started` announced its id, so the id is
            // kept until another turn announces itself.
            if payload.turn_id.is_some() {
                state.start_turn(payload.turn_id);
            }
            state.current_model = payload.model;
            state.current_cwd = payload.cwd;
        }
        // Some rollouts name the model only here. A `turn_context` is the
        // better source, so its model is never replaced.
        ("world_state", _) if state.current_model.is_none() => {
            state.current_model = payload.world_state_model();
        }
        ("event_msg", Some("task_started")) => {
            state.start_turn(payload.turn_id);
        }
        ("event_msg", Some("thread_settings_applied")) => {
            if let Some(settings) = payload.thread_settings {
                state.set_thread_mode(ThreadMode {
                    mode: settings.service_tier.and_then(catalog_mode),
                    owner: payload.thread_id,
                });
            }
        }
        ("event_msg", Some("token_count")) => {
            counts.token_count_records += 1;
            let Some(info) = payload.info else {
                counts.token_counts_without_info += 1;
                return;
            };
            let context_limit = info.model_context_window;
            let (Some(total), Some(last)) = (info.total_token_usage, info.last_token_usage) else {
                counts.records_without_usage_pair += 1;
                state.drop_usage(
                    "Codex token count lacks the running total or the response's own usage",
                    has_request_record,
                    set_aside,
                );
                return;
            };
            let past_reset = match state.total_step(&total) {
                TotalStep::Repeat => {
                    counts.repeated_totals += 1;
                    return;
                }
                TotalStep::Reset => {
                    counts.total_resets += 1;
                    state.previous_total = Some(total);
                    return;
                }
                TotalStep::Regressed => {
                    counts.regressed_totals += 1;
                    state.drop_usage(
                        "Codex running total went down without a reset",
                        has_request_record,
                        set_aside,
                    );
                    state.regressed_total = Some(total);
                    return;
                }
                TotalStep::Response { past_reset } => past_reset,
            };
            if state
                .previous_total
                .as_ref()
                .is_some_and(|previous| !total.advances_by(previous, &last))
            {
                counts.last_disagrees_with_total += 1;
            }
            if !past_reset {
                state.unreset_total = Some(total.clone());
            }
            state.previous_total = Some(total);
            state.regressed_total = None;
            state.turn_answered = true;
            counts.usage_records += 1;
            // Counted before the replay check so a fork's copy of a parent
            // response gets the same position in the turn as the original.
            let numbered = state.current_turn.as_ref().map(|turn| {
                let prefix = if past_reset {
                    format!("{turn}:after-reset")
                } else {
                    turn.clone()
                };
                let mut history = state
                    .responses_in_turn
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if history.active {
                    let old = history.rows.get(&prefix).copied();
                    #[cfg(any(test, feature = "test-support"))]
                    HISTORY_COPIES
                        .with(|copies| copies.set(copies.get() + usize::from(old.is_some())));
                    history.undo.push((prefix.clone(), old));
                }
                let position = history.rows.entry(prefix.clone()).or_default();
                *position += 1;
                format!("{prefix}:{position}")
            });
            if suppress_token_count {
                return;
            }
            let Some(thread) = &state.thread else {
                counts.records_unidentifiable += 1;
                state.drop_usage(UNIDENTIFIABLE, false, set_aside);
                return;
            };
            // A copied turn keeps the same turn id and response position, hence
            // the same producer_ref, even when its timestamp cannot be compared
            // with the fork's. Without a turn id the source retains evidence
            // instead of ingesting a child-local identity.
            let replayed_turn = thread.copied_turn(state.current_turn.as_deref()) == Some(true);
            if replayed_turn {
                counts.fork_replays_skipped += 1;
                return;
            }
            let producer_ref = match (numbered, entry.ordinal) {
                (Some(numbered), _) => numbered,
                (None, Some(ordinal)) => format!("{}:ordinal:{ordinal}", thread.thread_id),
                (None, None) => {
                    counts.records_unidentifiable += 1;
                    state.drop_usage(UNIDENTIFIABLE, false, set_aside);
                    return;
                }
            };
            let usage = CodexCallUsage::from_usage(&last);
            if usage.input == CodexDerived::Conflicted {
                counts.input_conflicts += 1;
            }
            if usage.output == CodexDerived::Conflicted {
                counts.output_conflicts += 1;
            }
            counts.underivable_roles += [usage.input, usage.output]
                .into_iter()
                .filter(|role| *role == CodexDerived::Underivable)
                .count() as u64;
            calls.push(CodexCall {
                supplementary: false,
                source_line: state.lines,
                set_aside_reason: (thread.is_fork && state.current_turn.is_none())
                    .then(|| "fork replay cannot be identified without a turn id".to_string()),
                session_id: thread.session_id.clone(),
                thread_id: thread.thread_id.clone(),
                producer_ref,
                turn_id: state.current_turn.clone(),
                model: state.current_model.clone(),
                provider: thread.provider.clone(),
                project_root: state
                    .current_cwd
                    .as_deref()
                    .or(thread.cwd.as_deref())
                    .and_then(normalize_workspace_key),
                occurred_at_ms: parse_rfc3339_millis(entry.timestamp.as_deref()),
                usage,
                context_limit,
                requested_mode: state.requested_mode(thread, state.current_turn.as_deref()),
            });
        }
        _ => {}
    }
}

/// Where a previous [`parse_codex_file_resumable`] stopped.
#[derive(Debug)]
pub struct CodexResumePoint(JsonlResumePoint<CodexParseState>);

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static HISTORY_COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "test-support"))]
pub fn take_history_copies() -> usize {
    HISTORY_COPIES.with(|copies| copies.replace(0))
}

impl Clone for CodexResumePoint {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl CodexResumePoint {
    /// Bytes of the file already consumed; always just past a newline.
    pub fn offset(&self) -> u64 {
        self.0.offset()
    }

    /// Request usage still needs a confirming record before it can be emitted.
    pub fn awaits_usage(&self) -> bool {
        self.0.state.pending.is_some()
    }
}

/// A line kept as evidence because it could not become a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexSetAside {
    /// The line in the file, or 0 for the file as a whole.
    pub line: u64,
    pub reason: String,
    /// Whether spending may be missing because of it. False for an archive of
    /// a session that never reported usage: compressing old session files
    /// brings many of those at once.
    pub spending_missing: bool,
}

impl CodexSetAside {
    pub(super) fn unread(line: u64, reason: &str) -> Self {
        Self {
            line,
            reason: reason.to_owned(),
            spending_missing: true,
        }
    }
}

/// Result of one [`parse_codex_file_resumable`] call.
#[derive(Debug, Default)]
pub struct CodexResumableParse {
    pub io_error: Option<String>,
    pub set_aside: Vec<CodexSetAside>,
    /// Calls read by this call, in file order.
    pub calls: Vec<CodexCall>,
    /// True when the previous point's prefix verified and parsing started at
    /// its offset; false for a full read from the start.
    pub resumed: bool,
    /// Where the next call may resume, or `None` when the file could not be
    /// read, so the next call reads it in full.
    pub resume: Option<CodexResumePoint>,
    /// Bytes fed to SHA-256 by this call. A steady-state resume is
    /// O(window + appended), never O(file): the deterministic cost counter.
    pub hashed_bytes: u64,
    /// Decoded archive bytes, including records not used for accounting.
    pub decompressed_bytes: u64,
    /// The read stopped at its part limit, before the end of the file.
    pub more: bool,
    pub counts: CodexParseCounts,
}

/// Parses a Codex rollout, continuing from `previous` when the bytes it
/// consumed are unchanged.
///
/// The resume check is the shared one in `jsonl_resume.rs`: a shrunk file or
/// a changed inode forces a full re-read, then `check` re-hashes either the
/// trailing window or the whole consumed prefix. A full re-read re-emits
/// every call, which the ledger absorbs as exact redeliveries because each
/// call's identity and content come from the file alone.
///
/// Only newline-terminated plain-file lines are consumed; an unterminated
/// tail waits for the next read. Request usage stays pending until confirmed
/// by token counts or settled by compaction, a terminal event or a later request
/// or turn. An unresolved live EOF is not a settlement signal. Archives require
/// complete decoding before any calls are returned.
///
/// Native call identity is `<turn_id>:<n>`, the n-th response of the turn in
/// file order, not the record's `ordinal` or byte offset. UUID-v7 turn ids can
/// identify a fork's parent replay. Older synthetic turn ids remain scoped by
/// the session lineage in the ledger; sharing a positional reference alone does
/// not establish that two calls are copies. Responses recovered after a
/// context-window reset have their own sequence, so they never move the numbers
/// of responses that were recorded without them. Supplementary request keys use a
/// separate namespace and never consume native response positions.
pub fn parse_codex_file_resumable(
    path: &Path,
    previous: Option<CodexResumePoint>,
    check: CodexPrefixCheck,
) -> CodexResumableParse {
    let (parse, transaction) = parse_codex_file_transactional(path, previous, check);
    if parse.io_error.is_some() {
        transaction.rollback();
    } else {
        transaction.commit();
    }
    parse
}

/// Stage turn-counter updates until the caller resolves the returned history
/// transaction after its ledger write. A full reread uses fresh counters.
pub fn parse_codex_file_transactional(
    path: &Path,
    previous: Option<CodexResumePoint>,
    check: CodexPrefixCheck,
) -> (CodexResumableParse, super::claudecode::ReadTransaction) {
    parse_codex_file_with_stop(
        path,
        previous,
        check,
        &std::sync::atomic::AtomicBool::new(false),
        super::jsonl_resume::PartLimit::WHOLE_FILE,
    )
}

pub fn parse_codex_file_with_stop(
    path: &Path,
    previous: Option<CodexResumePoint>,
    check: CodexPrefixCheck,
    stop: &std::sync::atomic::AtomicBool,
    part: super::jsonl_resume::PartLimit,
) -> (CodexResumableParse, super::claudecode::ReadTransaction) {
    let mut transaction = super::claudecode::ReadTransaction::default();
    if is_codex_archive(path) {
        return (archive::parse_archive(path), transaction);
    }
    if let Some(point) = &previous {
        begin_turn_history(&point.0.state, &mut transaction);
    }
    let fresh = CodexParseState::default();
    begin_turn_history(&fresh, &mut transaction);
    let mut counts = CodexParseCounts::default();
    let mut set_aside = Vec::new();
    let mut calls = Vec::new();
    let mut buffer = Vec::with_capacity(4096);
    let collected = std::cell::Cell::new(0);
    let read = super::jsonl_resume::read_appended_lines(
        path,
        previous.map(|point| point.0),
        super::jsonl_resume::ReadOptions::live(check, stop, part, &collected),
        || fresh,
        |state, _, payload, _| {
            state.lines += 1;
            counts.lines += 1;
            let skipped = counts.skipped_lines;
            let Some(payload) = payload else {
                counts.skipped_lines += 1;
                set_aside.push(CodexSetAside::unread(
                    state.lines,
                    "Codex JSONL record exceeds 16 MiB",
                ));
                collected.set(calls.len() + set_aside.len());
                return;
            };
            parse_line(
                payload,
                &mut buffer,
                state,
                &mut counts,
                &mut calls,
                &mut set_aside,
            );
            if counts.skipped_lines > skipped {
                set_aside.push(CodexSetAside::unread(
                    state.lines,
                    "Codex record could not be decoded",
                ));
            }
            collected.set(calls.len() + set_aside.len());
        },
    );
    let read = match read {
        Ok(read) => read,
        Err(error) => {
            return (
                CodexResumableParse {
                    io_error: Some(error.to_string()),
                    ..CodexResumableParse::default()
                },
                transaction,
            )
        }
    };

    (
        CodexResumableParse {
            io_error: None,
            set_aside,
            calls,
            resumed: read.resumed,
            resume: Some(CodexResumePoint(read.cursor.with_state(read.state))),
            hashed_bytes: read.hashed_bytes,
            decompressed_bytes: 0,
            counts,
            more: read.more,
        },
        transaction,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allocating_uuid_reference(id: &str) -> Option<u64> {
        let parts: Vec<&str> = id.split('-').collect();
        let [first, second, third, fourth, fifth] = parts.as_slice() else {
            return None;
        };
        if ![first, second, third, fourth, fifth]
            .iter()
            .map(|part| part.len())
            .eq([8, 4, 4, 4, 12])
            || !parts
                .iter()
                .all(|part| part.bytes().all(|byte| byte.is_ascii_hexdigit()))
            || !third.starts_with('7')
        {
            return None;
        }
        u64::from_str_radix(&format!("{first}{second}"), 16).ok()
    }

    #[test]
    fn uuid_v7_byte_decode_preserves_every_spelling_check() {
        let id = "019f48b9-8c8f-7351-8841-9387ce1e709f";
        for spelling in [
            id.to_string(),
            id.to_uppercase(),
            format!(" {id}"),
            format!("{id} "),
            id.replace('-', ""),
            id.replace('-', "--"),
        ] {
            assert_eq!(
                uuid_v7_millis(&spelling),
                allocating_uuid_reference(&spelling),
                "{spelling}"
            );
        }
        for index in 0..id.len() {
            for replacement in *b"07AfG- " {
                let mut bytes = id.as_bytes().to_vec();
                bytes[index] = replacement;
                let spelling = String::from_utf8(bytes).unwrap();
                assert_eq!(
                    uuid_v7_millis(&spelling),
                    allocating_uuid_reference(&spelling),
                    "{spelling}"
                );
            }
        }
    }

    use std::io::Write;

    const THREAD: &str = "019f48b9-8c8f-7351-8841-9387ce1e709f";
    const TURN: &str = "019f48b9-8d15-7612-a4ec-17a0ce833015";

    fn session_meta(id: &str, session_id: &str, fork_parent: Option<&str>) -> String {
        let fork = fork_parent.map_or(String::new(), |parent| {
            format!(
                r#","forked_from_id":"{parent}","thread_source":"subagent","source":{{"subagent":{{"thread_spawn":{{"parent_thread_id":"{parent}","depth":1}}}}}}"#
            )
        });
        format!(
            r#"{{"timestamp":"2026-07-09T21:12:27.672Z","ordinal":0,"type":"session_meta","payload":{{"session_id":"{session_id}","id":"{id}","cwd":"/work/a.b-c","originator":"Codex Desktop","cli_version":"0.144.0","model_provider":"openai"{fork}}}}}"#
        ) + "\n"
    }

    #[test]
    fn only_an_independent_thread_may_be_read_early() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("rollout.jsonl");
        let first_line = |line: &str| {
            std::fs::write(&path, format!("{line}{}", task_started(1, TURN))).unwrap();
            independent_thread(&path)
        };
        let own = session_meta(THREAD, THREAD, None);
        assert_eq!(first_line(&own).as_deref(), Some(THREAD));
        let unnamed = own.replace(&format!(r#""session_id":"{THREAD}","#), "");
        assert_ne!(unnamed, own);
        assert_eq!(first_line(&unnamed).as_deref(), Some(THREAD));
        assert_eq!(first_line(&session_meta(THREAD, "parent", None)), None);
        assert_eq!(
            first_line(&session_meta(THREAD, THREAD, Some("parent"))),
            None
        );
        assert_eq!(first_line(""), None, "no session_meta");
        assert_eq!(first_line("{\"type\": oops\n"), None);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(independent_thread(&path), None);
    }

    fn task_started(ordinal: u64, turn: &str) -> String {
        format!(
            r#"{{"timestamp":"2026-07-09T21:12:27.672Z","ordinal":{ordinal},"type":"event_msg","payload":{{"type":"task_started","turn_id":"{turn}","started_at":1788103735,"model_context_window":258400}}}}"#
        ) + "\n"
    }

    fn turn_context(ordinal: u64, turn: &str, model: &str, cwd: &str) -> String {
        format!(
            r#"{{"timestamp":"2026-07-09T21:12:28.501Z","ordinal":{ordinal},"type":"turn_context","payload":{{"turn_id":"{turn}","cwd":"{cwd}","approval_policy":"never","model":"{model}","personality":"pragmatic"}}}}"#
        ) + "\n"
    }

    /// `[input, cached, cache_write, output, reasoning]`; `total_tokens` is
    /// input + output, Codex's measured convention.
    fn usage_block(counters: [u64; 5]) -> String {
        let [input, cached, write, output, reasoning] = counters;
        format!(
            r#"{{"input_tokens":{input},"cached_input_tokens":{cached},"cache_write_input_tokens":{write},"output_tokens":{output},"reasoning_output_tokens":{reasoning},"total_tokens":{}}}"#,
            input + output
        )
    }

    fn token_count_raw(ordinal: u64, total: &str, last: &str) -> String {
        format!(
            r#"{{"timestamp":"2026-07-09T21:12:37.335Z","ordinal":{ordinal},"type":"event_msg","payload":{{"type":"token_count","info":{{"total_token_usage":{total},"last_token_usage":{last},"model_context_window":258400}},"rate_limits":{{"limit_id":"codex","plan_type":"pro"}}}}}}"#
        ) + "\n"
    }

    fn token_count(ordinal: u64, total: [u64; 5], last: [u64; 5]) -> String {
        token_count_raw(ordinal, &usage_block(total), &usage_block(last))
    }

    fn file_with(contents: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rollout.jsonl");
        std::fs::write(&path, contents).unwrap();
        (dir, path)
    }

    fn append(path: &Path, text: &str) {
        let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(text.as_bytes()).unwrap();
    }

    fn parse(path: &Path, previous: Option<CodexResumePoint>) -> CodexResumableParse {
        parse_codex_file_resumable(path, previous, CodexPrefixCheck::Window)
    }

    fn head() -> String {
        [
            session_meta(THREAD, THREAD, None),
            task_started(1, TURN),
            turn_context(2, TURN, "gpt-5.6-sol", "/work/a.b-c"),
        ]
        .concat()
    }

    fn world_state(ordinal: u64, model: &str) -> String {
        format!(
            r#"{{"timestamp":"2026-07-09T21:12:28.501Z","ordinal":{ordinal},"type":"world_state","payload":{{"full":true,"state":{{"agents_md":{{}},"model":{model}}}}}}}"#
        ) + "\n"
    }

    #[test]
    fn world_state_names_the_model_until_a_turn_context_does() {
        for named in [r#""gpt-6.1-sol""#, r#"{"model":"gpt-6.1-sol"}"#] {
            let text = [
                session_meta(THREAD, THREAD, None),
                task_started(1, TURN),
                world_state(2, named),
                token_count(3, [100, 0, 0, 10, 0], [100, 0, 0, 10, 0]),
                turn_context(4, TURN, "gpt-6.1-terra", "/work/a.b-c"),
                world_state(5, r#""gpt-6.1-sol""#),
                token_count(6, [300, 0, 0, 30, 0], [200, 0, 0, 20, 0]),
            ]
            .concat();
            let (_dir, path) = file_with(&text);
            let models: Vec<_> = parse(&path, None)
                .calls
                .into_iter()
                .map(|call| call.model)
                .collect();
            assert_eq!(
                models,
                [
                    Some("gpt-6.1-sol".to_string()),
                    Some("gpt-6.1-terra".to_string())
                ],
                "{named}"
            );
            assert_every_resume_equals_a_full_read(&text);
        }
    }

    #[test]
    fn a_world_state_without_a_model_name_is_no_skipped_line() {
        for section in ["null", "7", r#""""#, r#"{"name":"x"}"#] {
            let text = [
                session_meta(THREAD, THREAD, None),
                task_started(1, TURN),
                world_state(2, section),
                token_count(3, [100, 0, 0, 10, 0], [100, 0, 0, 10, 0]),
            ]
            .concat();
            let (_dir, path) = file_with(&text);
            let read = parse(&path, None);
            assert_eq!(read.counts.skipped_lines, 0, "{section}");
            assert_eq!(read.calls[0].model, None, "{section}");
        }
    }

    /// Codex answers a request over the context window by replacing its running
    /// total with zero counters and `total_tokens` set to the window.
    fn context_window_filled(ordinal: u64) -> String {
        let block = |total: u64| {
            format!(
                r#"{{"input_tokens":0,"cached_input_tokens":0,"cache_write_input_tokens":0,"output_tokens":0,"reasoning_output_tokens":0,"total_tokens":{total}}}"#
            )
        };
        token_count_raw(ordinal, &block(1_150_000), &block(0))
    }

    /// The `n`-th response of 50,000 input and 1,000 output after a reset, when
    /// the running total holds only responses since that reset.
    fn after_reset(ordinal: u64, n: u64) -> String {
        token_count_raw(
            ordinal,
            &format!(
                r#"{{"input_tokens":{},"cached_input_tokens":0,"cache_write_input_tokens":0,"output_tokens":{},"reasoning_output_tokens":0,"total_tokens":{}}}"#,
                50_000 * n,
                1_000 * n,
                1_150_000 + 51_000 * n
            ),
            &usage_block([50_000, 0, 0, 1_000, 0]),
        )
    }

    fn refs(calls: &[CodexCall]) -> Vec<&str> {
        calls
            .iter()
            .map(|call| call.producer_ref.as_str())
            .collect()
    }

    /// Reading the file in two parts, split after any line, gives the calls and
    /// counts of one full read.
    fn assert_every_resume_equals_a_full_read(text: &str) {
        let (_dir, path) = file_with(text);
        let full = parse(&path, None);
        let mut split = 0;
        for line in text.split_inclusive('\n') {
            split += line.len();
            std::fs::write(&path, &text[..split]).unwrap();
            let first = parse(&path, None);
            append(&path, &text[split..]);
            let rest = parse(&path, first.resume);
            assert!(rest.resumed, "split at byte {split}");
            let mut counts = first.counts;
            counts.add(&rest.counts);
            assert_eq!(counts, full.counts, "split at byte {split}");
            assert_eq!(
                [first.calls, rest.calls].concat(),
                full.calls,
                "split at byte {split}"
            );
            assert_eq!(
                [first.set_aside, rest.set_aside].concat(),
                full.set_aside,
                "split at byte {split}"
            );
        }
    }

    /// The settings record Codex writes; `tier` is the JSON member, if any.
    fn thread_settings(owner: Option<&str>, tier: Option<&str>) -> String {
        let owner = owner.map_or(String::new(), |id| format!(r#""thread_id":"{id}","#));
        let tier = tier.map_or(String::new(), |tier| format!(r#","service_tier":{tier}"#));
        format!(
            r#"{{"timestamp":"2026-07-09T21:12:27.672Z","ordinal":1,"type":"event_msg","payload":{{"type":"thread_settings_applied",{owner}"thread_settings":{{"model":"gpt-5.6-sol","model_provider_id":"openai"{tier},"cwd":"/work/a.b-c"}}}}}}"#
        ) + "\n"
    }

    fn new_turn(turn: &str) -> String {
        task_started(1, turn) + &turn_context(2, turn, "gpt-5.6-sol", "/work/a.b-c")
    }

    /// The thread's `n`-th response of 10 input and 1 output.
    fn response(n: u64) -> String {
        token_count(3, [10 * n, 0, 0, n, 0], [10, 0, 0, 1, 0])
    }

    fn modes(calls: &[CodexCall]) -> Vec<Option<&str>> {
        calls
            .iter()
            .map(|call| call.requested_mode.as_deref())
            .collect()
    }

    /// Every way a thread's setting changes, with the mode of each response.
    fn switched_rollout() -> (String, Vec<Option<&'static str>>) {
        let own = Some(THREAD);
        let text = [
            session_meta(THREAD, THREAD, None),
            new_turn("before-any-setting") + &response(1),
            thread_settings(own, Some(r#""priority""#)),
            new_turn("on") + &response(2) + &response(3),
            // A turn context alone leaves the thread's setting as it is.
            turn_context(2, "on", "gpt-5.6-sol", "/other") + &response(4),
            new_turn("still-on") + &response(5),
            thread_settings(own, Some(r#""default""#)),
            new_turn("off-by-default") + &response(6),
            thread_settings(own, Some(r#""fast""#)),
            new_turn("on-by-the-old-name") + &response(7),
            thread_settings(own, None),
            new_turn("off-by-absence") + &response(8),
            thread_settings(None, Some(r#""flex""#)),
            new_turn("flex") + &response(9),
            // The running turn keeps what it started with.
            thread_settings(own, Some(r#""priority""#)),
            response(10),
            new_turn("on-again") + &response(11),
            thread_settings(own, Some("null")),
            new_turn("off-by-null") + &response(12),
            // The record can also follow the start of the turn it belongs to.
            task_started(1, "on-after-its-start"),
            thread_settings(own, Some(r#""priority""#)),
            response(13) + &response(14),
            thread_settings(own, Some(r#""turbo""#)),
            new_turn("a-new-name") + &response(15),
        ]
        .concat();
        let (fast, flex) = (Some("fast"), Some("flex"));
        let modes = vec![
            None,
            fast,
            fast,
            fast,
            fast,
            None,
            fast,
            None,
            flex,
            flex,
            fast,
            None,
            fast,
            fast,
            Some("turbo"),
        ];
        (text, modes)
    }

    #[test]
    fn a_threads_tier_holds_for_its_turns_until_the_next_setting() {
        let (text, expected) = switched_rollout();
        let (_dir, path) = file_with(&text);
        let read = parse(&path, None);
        assert_eq!(modes(&read.calls), expected);
        assert_eq!(read.counts.skipped_lines, 0);
        // The thread's state is in the resume point, so no split loses it.
        assert_every_resume_equals_a_full_read(&text);
    }

    #[test]
    fn an_archive_gives_the_same_modes_as_the_plain_file() {
        let (text, expected) = switched_rollout();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rollout.jsonl.zst");
        std::fs::write(&path, archive::tests::frame(text.as_bytes())).unwrap();
        let read = parse(&path, None);
        assert_eq!(read.io_error, None);
        assert_eq!(modes(&read.calls), expected);
    }

    #[test]
    fn a_call_known_only_from_its_request_record_has_the_turns_mode() {
        let request = |n: u64| {
            format!(
                r#"{{"type":"token_usage_record","payload":{{"thread_id":"{THREAD}","turn_id":"turn-{n}","response_id":"resp-{n}","usage":{}}}}}"#,
                usage_block([10, 0, 0, 1, 0])
            ) + "\n"
        };
        let text = [
            session_meta(THREAD, THREAD, None),
            thread_settings(Some(THREAD), Some(r#""priority""#)),
            new_turn("turn-1") + &request(1),
            // Too late for the turn that already has a request.
            thread_settings(Some(THREAD), None) + &request(1).replace("resp-1", "resp-1b"),
            new_turn("turn-2") + &request(2),
            new_turn("turn-3"),
        ]
        .concat();
        let (_dir, path) = file_with(&text);
        let read = parse(&path, None);
        assert!(read.calls.iter().all(|call| call.supplementary));
        assert_eq!(modes(&read.calls), [Some("fast"), Some("fast"), None]);
        assert_every_resume_equals_a_full_read(&text);
    }

    #[test]
    fn an_unreadable_setting_is_set_aside_and_changes_nothing() {
        let text = [
            session_meta(THREAD, THREAD, None),
            thread_settings(Some(THREAD), Some(r#""priority""#)),
            new_turn(TURN) + &response(1),
            thread_settings(Some(THREAD), Some("7")),
            new_turn("next") + &response(2),
        ]
        .concat();
        let (_dir, path) = file_with(&text);
        let read = parse(&path, None);
        assert_eq!(modes(&read.calls), [Some("fast"), Some("fast")]);
        assert_eq!(read.set_aside.len(), 1);
    }

    /// A fork's file starts with a copy of the parent's records, settings
    /// included, and then has the fork's own.
    #[test]
    fn a_fork_takes_neither_its_parents_mode_nor_changes_it() {
        const CHILD: &str = "019f48b9-cb62-7b40-9bb3-db9ad8062d69";
        const CHILD_TURN: &str = "019f48b9-cb87-7b90-9834-5937afde433b";
        let on = Some(r#""priority""#);
        // An older turn id has no time that tells a copy from the fork's own
        // turn, so the copy is handed over too, under the parent's identity.
        for (parent_turn, copies) in [(TURN, 0), ("turn-1", 1)] {
            let parent = thread_settings(Some(THREAD), on) + &new_turn(parent_turn) + &response(1);
            let (_dir, path) = file_with(&(session_meta(THREAD, THREAD, None) + &parent));
            let original = parse(&path, None).calls;
            assert_eq!(modes(&original), [Some("fast")]);
            for (own_settings, own_mode) in [
                (thread_settings(Some(CHILD), None), None),
                (
                    thread_settings(Some(CHILD), Some(r#""flex""#)),
                    Some("flex"),
                ),
                // Without a record of its own, the fork's mode is unknown.
                (String::new(), None),
            ] {
                let text = [
                    session_meta(CHILD, THREAD, Some(THREAD)),
                    parent.clone(),
                    own_settings,
                    new_turn(CHILD_TURN) + &response(2),
                ]
                .concat();
                let (_dir, path) = file_with(&text);
                let read = parse(&path, None).calls;
                assert_eq!(read.len(), copies + 1);
                for copy in &read[..copies] {
                    assert_eq!(copy.producer_ref, original[0].producer_ref);
                    assert_eq!(copy.requested_mode, original[0].requested_mode);
                }
                assert_eq!(read[copies].requested_mode.as_deref(), own_mode);
                assert_every_resume_equals_a_full_read(&text);
            }
        }
    }

    #[test]
    fn calls_after_a_context_window_reset_are_recorded() {
        let big = [1_100_000, 0, 0, 40_000, 0];
        let mut text = head() + &token_count(3, big, big) + &context_window_filled(4);
        // The filled total is re-sent with the next rate-limit update.
        text += &context_window_filled(5);
        text += &task_started(6, "after-the-error");
        for n in 1..=10 {
            text += &after_reset(6 + n, n);
        }
        let (_dir, path) = file_with(&text);
        let parse = parse(&path, None);
        assert_eq!(
            parse.calls.len(),
            11,
            "ten billed responses follow the error"
        );
        assert_eq!(parse.calls[0].producer_ref, format!("{TURN}:1"));
        assert_eq!(
            parse.calls[10].producer_ref,
            "after-the-error:after-reset:10"
        );
        assert_eq!(parse.calls[10].usage.input, CodexDerived::Measured(50_000));
        assert_eq!(
            (
                parse.counts.total_resets,
                parse.counts.repeated_totals,
                parse.counts.usage_not_ingested(),
                parse.counts.last_disagrees_with_total
            ),
            (1, 1, 0, 0)
        );
        assert_eq!(parse.set_aside, []);
        assert_every_resume_equals_a_full_read(&text);
    }

    /// Responses from the point where the new total passes the old one were
    /// recorded before resets were recognised, numbered as if the earlier ones
    /// did not exist. They keep those numbers, in a second reset as well.
    #[test]
    fn responses_past_the_old_total_keep_their_numbers_across_two_resets() {
        let old = [120_000, 0, 0, 2_500, 0];
        let mut text = head() + &token_count(3, old, old) + &context_window_filled(4);
        for n in 1..=4 {
            text += &after_reset(4 + n, n);
        }
        text += &context_window_filled(9);
        text += &task_started(10, "second");
        for n in 1..=5 {
            text += &after_reset(10 + n, n);
        }
        let (_dir, path) = file_with(&text);
        let parse = parse(&path, None);
        let own = |suffix: &str| format!("{TURN}:{suffix}");
        assert_eq!(
            refs(&parse.calls),
            [
                own("1"),
                own("after-reset:1"),
                own("after-reset:2"),
                own("2"),
                own("3"),
                "second:after-reset:1".into(),
                "second:after-reset:2".into(),
                "second:after-reset:3".into(),
                "second:after-reset:4".into(),
                "second:1".into(),
            ]
        );
        assert_eq!(parse.counts.total_resets, 2);
        assert_every_resume_equals_a_full_read(&text);
    }

    /// Newer Codex versions write a request record before each `token_count`.
    /// After a reset those records were already the recorded calls, so no native
    /// copy is added beside them.
    #[test]
    fn request_records_after_a_reset_stay_the_only_copy() {
        let request = |id: &str, counters: [u64; 5]| {
            format!(
                "{{\"type\":\"token_usage_record\",\"payload\":{{\"thread_id\":\"{THREAD}\",\"turn_id\":\"{TURN}\",\"response_id\":\"{id}\",\"usage\":{}}}}}\n",
                usage_block(counters)
            )
        };
        let big = [1_100_000, 0, 0, 40_000, 0];
        let small = [50_000, 0, 0, 1_000, 0];
        let text = [
            head(),
            request("a", big),
            token_count(3, big, big),
            context_window_filled(4),
            request("b", small),
            after_reset(5, 1),
            request("c", small),
            after_reset(6, 2),
            task_started(7, "next"),
        ]
        .concat();
        let (_dir, path) = file_with(&text);
        let parse = parse(&path, None);
        assert_eq!(
            refs(&parse.calls),
            [
                format!("{TURN}:1"),
                format!("{THREAD}:request:response:b"),
                format!("{THREAD}:request:response:c"),
            ]
        );
        assert_every_resume_equals_a_full_read(&text);
    }

    /// Only a reset to zero counters is a new baseline. A total that merely
    /// goes down is still counted and dropped, and does not move the baseline.
    #[test]
    fn a_total_that_merely_goes_down_is_still_dropped() {
        let first = [100, 0, 0, 10, 0];
        let text = [
            head(),
            token_count(3, first, first),
            token_count(4, [50, 0, 0, 5, 0], [50, 0, 0, 5, 0]),
            token_count(5, [60, 0, 0, 6, 0], [10, 0, 0, 1, 0]),
            token_count(6, [0, 0, 0, 5, 0], [0, 0, 0, 5, 0]),
            token_count(7, [150, 0, 0, 15, 0], [50, 0, 0, 5, 0]),
        ]
        .concat();
        let (_dir, path) = file_with(&text);
        let parse = parse(&path, None);
        assert_eq!(
            refs(&parse.calls),
            [format!("{TURN}:1"), format!("{TURN}:2")]
        );
        assert_eq!(
            (parse.counts.regressed_totals, parse.counts.total_resets),
            (3, 0)
        );
        assert_eq!(missing_lines(&parse), [5, 6, 7]);
        assert_every_resume_equals_a_full_read(&text);
    }

    /// The lines whose usage is missing from the calls.
    fn missing_lines(parse: &CodexResumableParse) -> Vec<u64> {
        assert!(parse.set_aside.iter().all(|entry| entry.spending_missing));
        parse.set_aside.iter().map(|entry| entry.line).collect()
    }

    fn without_last_usage(ordinal: u64, total: [u64; 5]) -> String {
        let total = usage_block(total);
        format!(
            r#"{{"ordinal":{ordinal},"type":"event_msg","payload":{{"type":"token_count","info":{{"total_token_usage":{total}}}}}}}"#
        ) + "\n"
    }

    #[test]
    fn usage_that_is_no_call_is_evidence_with_its_line() {
        let first = [100, 0, 0, 10, 0];
        let lower = [50, 0, 0, 5, 0];
        let text = [
            head(),
            token_count(3, first, first),
            without_last_usage(4, [110, 0, 0, 11, 0]),
            token_count(5, lower, lower),
            // The same lower total again, as with a rate limit update.
            token_count(6, lower, lower),
        ]
        .concat();
        let (_dir, path) = file_with(&text);
        assert_eq!(missing_lines(&parse(&path, None)), [5, 6]);
        assert_every_resume_equals_a_full_read(&text);

        // Neither a thread, nor in a thread anything to tell the response by.
        let unnamed = token_count(3, first, first).replace(r#""ordinal":3,"#, "");
        for (text, line) in [
            (task_started(1, TURN) + &token_count(3, first, first), 2),
            (session_meta(THREAD, THREAD, None) + &unnamed, 2),
        ] {
            let (_dir, path) = file_with(&text);
            assert_eq!(missing_lines(&parse(&path, None)), [line]);
        }
    }

    /// The parent's file holds the same line, and reports it.
    #[test]
    fn a_forks_copy_of_unread_usage_is_not_reported_again() {
        const CHILD: &str = "019f48b9-cb62-7b40-9bb3-db9ad8062d69";
        let first = [100, 0, 0, 10, 0];
        let text = [
            session_meta(CHILD, THREAD, Some(THREAD)),
            task_started(1, TURN),
            token_count(2, first, first),
            token_count(3, [50, 0, 0, 5, 0], [50, 0, 0, 5, 0]),
            without_last_usage(4, [60, 0, 0, 6, 0]),
        ]
        .concat();
        let (_dir, path) = file_with(&text);
        let parse = parse(&path, None);
        assert_eq!(parse.counts.usage_not_ingested(), 2);
        assert_eq!(parse.set_aside, []);
    }

    /// The request record is the call, so the unreadable count beside it leaves
    /// no spending out.
    #[test]
    fn a_response_with_a_request_record_is_not_missing() {
        let small = [50, 0, 0, 5, 0];
        let request = format!(
            "{{\"type\":\"token_usage_record\",\"payload\":{{\"thread_id\":\"{THREAD}\",\"turn_id\":\"{TURN}\",\"response_id\":\"a\",\"usage\":{}}}}}\n",
            usage_block(small)
        );
        let first = [100, 0, 0, 10, 0];
        for unreadable in [
            token_count(4, small, small),
            without_last_usage(4, [150, 0, 0, 15, 0]),
        ] {
            let text = [
                head(),
                token_count(3, first, first),
                request.clone(),
                unreadable,
                task_started(5, "next"),
            ]
            .concat();
            let (_dir, path) = file_with(&text);
            let parse = parse(&path, None);
            assert_eq!(
                refs(&parse.calls),
                [format!("{TURN}:1"), format!("{THREAD}:request:response:a")]
            );
            assert_eq!(parse.set_aside.len(), 1);
            assert!(!parse.set_aside[0].spending_missing);
        }
    }

    #[test]
    fn history_scaling_codex_append_copies_only_changed_entries() {
        for size in [1_000_u64, 10_000] {
            let mut text = head();
            for index in 0..size {
                text.push_str(&task_started(index, &format!("turn-{index}")));
                text.push_str(&token_count(
                    index,
                    [index + 1, 0, 0, 0, 0],
                    [1, 0, 0, 0, 0],
                ));
            }
            let (_dir, path) = file_with(&text);
            let first = parse(&path, None);
            assert_eq!(first.counts.usage_records, size);
            let point = first.resume.unwrap();
            take_history_copies();
            let saved = point.clone();
            append(
                &path,
                &(task_started(size, "new-turn")
                    + &token_count(size, [size + 1, 0, 0, 0, 0], [1, 0, 0, 0, 0])),
            );
            let next = parse(&path, Some(point));
            assert_eq!(next.calls.len(), 1);
            assert_eq!(next.calls[0].turn_id.as_deref(), Some("new-turn"));
            assert_eq!(
                next.resume.unwrap().offset(),
                std::fs::metadata(&path).unwrap().len()
            );
            let copies = take_history_copies();
            println!("Codex history={size} copied_entries={copies}");
            assert_eq!(copies, 0, "history={size}, copied_entries={copies}");
            drop(saved);
        }
    }

    #[test]
    fn history_scaling_codex_rollback_restores_new_and_existing_turn_counters() {
        let (_dir, path) = file_with(&(head() + &token_count(3, [1, 0, 0, 0, 0], [1, 0, 0, 0, 0])));
        let point = parse(&path, None).resume.unwrap();
        let before = point.0.state.responses_in_turn.lock().unwrap().rows.clone();
        let before_offset = point.offset();
        append(
            &path,
            &(token_count(4, [2, 0, 0, 0, 0], [1, 0, 0, 0, 0])
                + &task_started(5, "new-turn")
                + &token_count(6, [3, 0, 0, 0, 0], [1, 0, 0, 0, 0])),
        );
        let (staged, transaction) =
            parse_codex_file_transactional(&path, Some(point.clone()), CodexPrefixCheck::Window);
        assert_eq!(staged.calls.len(), 2);
        transaction.rollback();
        assert_eq!(point.0.state.responses_in_turn.lock().unwrap().rows, before);
        assert_eq!(point.offset(), before_offset);
        let retried = parse(&path, Some(point));
        assert_eq!(retried.calls, staged.calls);
        assert_eq!(
            retried.resume.unwrap().offset(),
            std::fs::metadata(path).unwrap().len()
        );
    }

    /// Codex nests cached input inside input and reasoning inside output;
    /// the ledger's roles are disjoint, so both are subtracted, and the
    /// nested counts are stored verbatim beside them.
    #[test]
    fn disjoint_roles_subtract_cached_input_and_reasoning_output() {
        let call = [100, 60, 0, 30, 12];
        let (_dir, path) = file_with(&(head() + &token_count(3, call, call)));
        let parse = parse(&path, None);
        assert_eq!(parse.calls.len(), 1);
        let usage = parse.calls[0].usage;
        assert_eq!(usage.input, CodexDerived::Measured(40));
        assert_eq!(usage.cache_read, Some(60));
        assert_eq!(usage.cache_write, Some(0));
        assert_eq!(usage.output, CodexDerived::Measured(18));
        assert_eq!(usage.reasoning, Some(12));
        let call = &parse.calls[0];
        assert_eq!(call.producer_ref, format!("{TURN}:1"));
        assert_eq!(call.model.as_deref(), Some("gpt-5.6-sol"));
        assert_eq!(call.provider.as_deref(), Some("openai"));
        assert_eq!(call.project_root.as_deref(), Some("/work/a.b-c"));
        assert_eq!(call.session_id, THREAD);
        assert!(call.occurred_at_ms.is_some());
    }

    /// Codex re-sends the running total (rate-limit updates) without a new
    /// response. An unchanged total is a repeat and counts once, even when
    /// the repeat's per-response block differs (measured: one repeat carries
    /// an all-zero block beside a non-zero `total_tokens`).
    #[test]
    fn a_repeated_token_count_with_unchanged_totals_is_counted_once() {
        let first = [100, 60, 0, 30, 12];
        let second = [50, 10, 0, 5, 0];
        let total = [150, 70, 0, 35, 12];
        let (_dir, path) = file_with(
            &[
                head(),
                token_count(3, first, first),
                token_count(4, first, first),
                token_count(5, total, second),
                token_count_raw(
                    6,
                    &usage_block(total),
                    r#"{"input_tokens":0,"cached_input_tokens":0,"cache_write_input_tokens":0,"output_tokens":0,"reasoning_output_tokens":0,"total_tokens":185}"#,
                ),
                r#"{"timestamp":"2026-07-09T21:12:37.335Z","ordinal":7,"type":"event_msg","payload":{"type":"token_count","info":null,"rate_limits":null}}"#.to_string() + "\n",
            ]
            .concat(),
        );
        let parse = parse(&path, None);
        assert_eq!(parse.counts.token_count_records, 5);
        assert_eq!(parse.counts.repeated_totals, 2);
        assert_eq!(parse.counts.token_counts_without_info, 1);
        assert_eq!(parse.counts.usage_records, 2);
        assert_eq!(parse.counts.last_disagrees_with_total, 0);
        let refs: Vec<_> = parse
            .calls
            .iter()
            .map(|call| call.producer_ref.clone())
            .collect();
        assert_eq!(refs, vec![format!("{TURN}:1"), format!("{TURN}:2")]);
        assert_eq!(parse.calls[1].usage.input, CodexDerived::Measured(40));
    }

    /// An absent counter is an omitted measurement, never a zero. Without
    /// `reasoning_output_tokens` the reasoning role is absent and visible
    /// output cannot be derived (reasoning is inside output).
    #[test]
    fn a_missing_reasoning_counter_is_omitted_not_zero() {
        let block = r#"{"input_tokens":100,"cached_input_tokens":60,"cache_write_input_tokens":0,"output_tokens":30,"total_tokens":130}"#;
        let (_dir, path) = file_with(&(head() + &token_count_raw(3, block, block)));
        let parse = parse(&path, None);
        let usage = parse.calls[0].usage;
        assert_eq!(usage.reasoning, None);
        assert_eq!(usage.output, CodexDerived::Underivable);
        assert_eq!(usage.input, CodexDerived::Measured(40));
        assert_eq!(parse.counts.underivable_roles, 1);
    }

    /// A subtraction that would go negative is a contradiction of the nested
    /// convention: the role is conflicted (no quantity, never clamped), the
    /// call still lands with its other roles, and nothing panics.
    #[test]
    fn a_subtraction_conflict_marks_the_role_and_keeps_the_call() {
        let call = [10, 60, 0, 5, 9];
        let (_dir, path) = file_with(&(head() + &token_count(3, call, call)));
        let parse = parse(&path, None);
        assert_eq!(parse.calls.len(), 1);
        let usage = parse.calls[0].usage;
        assert_eq!(usage.input, CodexDerived::Conflicted);
        assert_eq!(usage.output, CodexDerived::Conflicted);
        assert_eq!(usage.cache_read, Some(60));
        assert_eq!(usage.reasoning, Some(9));
        assert_eq!(
            (parse.counts.input_conflicts, parse.counts.output_conflicts),
            (1, 1)
        );
    }

    /// Cached and written tokens are both parts of the input. Together they can't
    /// be more than all of it.
    #[test]
    fn cached_and_written_tokens_are_both_subtracted_from_the_input() {
        for (call, input) in [
            ([100, 40, 60, 30, 12], CodexDerived::Measured(0)),
            ([100, 60, 20, 30, 12], CodexDerived::Measured(20)),
            ([100, 60, 41, 30, 12], CodexDerived::Conflicted),
        ] {
            let (_dir, path) = file_with(&(head() + &token_count(3, call, call)));
            let usage = parse(&path, None).calls[0].usage;
            assert_eq!(usage.input, input, "{call:?}");
            assert_eq!(usage.cache_read, Some(call[1]));
            assert_eq!(usage.cache_write, Some(call[2]));
        }
        // Older versions of Codex report no writes.
        let block = r#"{"input_tokens":100,"cached_input_tokens":60,"output_tokens":30,"reasoning_output_tokens":12,"total_tokens":130}"#;
        let (_dir, path) = file_with(&(head() + &token_count_raw(3, block, block)));
        let usage = parse(&path, None).calls[0].usage;
        assert_eq!(usage.input, CodexDerived::Measured(40));
        assert_eq!(usage.cache_write, None);
    }

    /// A subagent fork's file starts by replaying its parent's turn,
    /// including the parent's responses, then runs its own turn with running
    /// totals continuing from the replay. The replay is skipped; the fork's
    /// own responses land. The replayed response has the same identity as
    /// the parent file's original, so an escaped replay could never be a
    /// second call.
    #[test]
    fn a_forked_thread_skips_its_parents_replayed_responses() {
        let child = "019f48b9-cb62-7b40-9bb3-db9ad8062d69";
        let child_turn = "019f48b9-cb87-7b90-9834-5937afde433b";
        let parent_call = [18000, 9000, 0, 500, 300];
        let parent_second = [18100, 17000, 0, 100, 0];
        let parent_total = [36100, 26000, 0, 600, 300];
        let own = [19000, 18000, 0, 200, 50];
        let own_total = [55100, 44000, 0, 800, 350];
        let (_parent_dir, parent_path) = file_with(
            &[
                head(),
                token_count(3, parent_call, parent_call),
                token_count(4, parent_total, parent_second),
            ]
            .concat(),
        );
        let (_child_dir, child_path) = file_with(
            &[
                session_meta(child, THREAD, Some(THREAD)),
                task_started(1, TURN),
                turn_context(2, TURN, "gpt-5.6-sol", "/work/a.b-c"),
                token_count(12, parent_call, parent_call),
                token_count(14, parent_total, parent_second),
                task_started(16, child_turn),
                turn_context(17, child_turn, "gpt-5.6-terra", "/work/a.b-c"),
                token_count(26, own_total, own),
            ]
            .concat(),
        );
        let parent = parse(&parent_path, None);
        let fork = parse(&child_path, None);
        assert_eq!(fork.counts.fork_replays_skipped, 2);
        assert_eq!(fork.counts.last_disagrees_with_total, 0);
        assert_eq!(fork.calls.len(), 1);
        let call = &fork.calls[0];
        assert_eq!(call.producer_ref, format!("{child_turn}:1"));
        assert_eq!(call.thread_id, child);
        assert_eq!(call.session_id, THREAD, "a fork shares its conversation");
        assert_eq!(call.model.as_deref(), Some("gpt-5.6-terra"));
        assert_eq!(call.usage.input, CodexDerived::Measured(1000));

        let parent_refs: Vec<_> = parent
            .calls
            .iter()
            .map(|c| c.producer_ref.clone())
            .collect();
        assert_eq!(parent_refs, vec![format!("{TURN}:1"), format!("{TURN}:2")]);
    }

    /// Resuming a Codex session appends to the same rollout (measured: one
    /// file resumed a month later in another directory). The appended turn
    /// continues the running total, takes its own cwd, and a resumed read
    /// yields exactly what a full read of the whole file yields.
    #[test]
    fn a_resumed_session_appends_and_resumed_reads_equal_a_full_read() {
        let first = [100, 60, 0, 30, 12];
        let later_turn = "019f0f1b-d703-7231-8c04-91bfd128749d";
        let (_dir, path) = file_with(&(head() + &token_count(3, first, first)));
        let initial = parse(&path, None);
        let appended = [
            task_started(4, later_turn),
            turn_context(5, later_turn, "gpt-5.6-sol", "/elsewhere"),
            token_count(6, [150, 70, 0, 35, 12], [50, 10, 0, 5, 0]),
        ]
        .concat();
        append(&path, &appended);
        let resumed = parse(&path, initial.resume);
        assert!(resumed.resumed);
        assert_eq!(resumed.counts.lines, 3);
        assert_eq!(resumed.calls.len(), 1);
        assert_eq!(resumed.calls[0].project_root.as_deref(), Some("/elsewhere"));
        assert_eq!(resumed.calls[0].producer_ref, format!("{later_turn}:1"));

        let full = parse(&path, None);
        assert_eq!(
            full.calls,
            [initial.calls, resumed.calls].concat(),
            "a resumed read yields the same calls as one full read"
        );
    }

    /// A corrupt line, or a needed record whose counters do not decode, is a
    /// counted skipped line and reading continues; a record of another kind
    /// with an unexpected shape is not. An unterminated tail is not consumed.
    #[test]
    fn unreadable_lines_are_counted_and_a_partial_tail_is_not() {
        let call = [100, 60, 0, 30, 12];
        let negative = r#"{"input_tokens":-1,"cached_input_tokens":0,"cache_write_input_tokens":0,"output_tokens":1,"reasoning_output_tokens":0,"total_tokens":0}"#;
        let tail = token_count(9, [200, 120, 0, 60, 24], call);
        let (_dir, path) = file_with(
            &[
                head(),
                "{\"type\":\"event_msg\",not json\n".to_string(),
                token_count_raw(4, negative, negative),
                r#"{"timestamp":"x","ordinal":5,"type":"response_item","payload":"a plain string"}"#
                    .to_string() + "\n",
                "\n".to_string(),
                token_count(6, call, call),
                tail[..tail.len() / 2].to_string(),
            ]
            .concat(),
        );
        let first = parse(&path, None);
        assert_eq!(first.counts.skipped_lines, 2);
        assert_eq!(
            first.calls.len(),
            1,
            "the line after the corrupt ones reads"
        );
        append(&path, &tail[tail.len() / 2..]);
        let second = parse(&path, first.resume);
        assert!(second.resumed);
        assert_eq!((second.counts.lines, second.calls.len()), (1, 1));
    }

    /// No timestamp: undated, never the file's mtime.
    #[test]
    fn a_record_without_a_timestamp_is_undated() {
        let call = [100, 60, 0, 30, 12];
        let line =
            token_count(3, call, call).replace(r#""timestamp":"2026-07-09T21:12:37.335Z","#, "");
        let (_dir, path) = file_with(&(head() + &line));
        assert_eq!(parse(&path, None).calls[0].occurred_at_ms, None);
    }

    /// Usage before any `session_meta` has no thread to belong to: counted,
    /// not ingested under a made-up identity.
    #[test]
    fn usage_without_a_session_meta_is_counted_not_emitted() {
        let call = [100, 60, 0, 30, 12];
        let (_dir, path) = file_with(&(task_started(1, TURN) + &token_count(3, call, call)));
        let parse = parse(&path, None);
        assert!(parse.calls.is_empty());
        assert_eq!(parse.counts.records_unidentifiable, 1);
        assert_eq!(parse.counts.usage_not_ingested(), 1);
    }

    #[test]
    fn a_rewritten_prefix_rereads_from_scratch() {
        let call = [100, 60, 0, 30, 12];
        let (_dir, path) = file_with(&(head() + &token_count(3, call, call)));
        let first = parse(&path, None);
        let other = [7, 1, 0, 3, 1];
        std::fs::write(&path, head() + &token_count(3, other, other)).unwrap();
        let second = parse(&path, first.resume);
        assert!(!second.resumed);
        assert_eq!(second.calls[0].usage.input, CodexDerived::Measured(6));
    }

    #[test]
    fn uuid_v7_millis_reads_only_version_7_ids() {
        assert_eq!(
            uuid_v7_millis("019f48b9-8c8f-7351-8841-9387ce1e709f"),
            Some(0x019f_48b9_8c8f)
        );
        assert_eq!(uuid_v7_millis("0b1e2c3d-8c8f-4351-8841-9387ce1e709f"), None);
        assert_eq!(uuid_v7_millis("not-a-uuid"), None);
    }
}
