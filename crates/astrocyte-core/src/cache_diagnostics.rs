//! Cache diagnostics: the model steps the harness readers recorded, per
//! session, with the cache verdicts derived from them.
//!
//! Every harness step is already a ledger event (`usage_event` plus its
//! `measurement` rows), and its finish reason and context window sit in
//! `step_detail`. Nothing derived here is stored: steps can arrive late
//! (OpenCode holds in-flight messages back) and stored rows cannot be
//! corrected, so a stored verdict could be frozen wrong. The verdict rules
//! are the Magic Context dashboard's, with one deliberate difference: they
//! run over the whole session's steps in time order, never over the window a
//! caller asked for, so a step's verdict does not depend on the page size.

use rusqlite::{params, Connection, OptionalExtension, Row};
use serde::{Deserialize, Serialize};

use crate::app_rules::{App, StepPolicy};
use crate::pricing::{effective_output, EffectiveOutput};
use crate::side_calls::side_call_sql;
use crate::usage_origin::{self, Origin};

/// The harnesses whose live steps the ledger's rows are: the feed, the steps
/// in memory and the session list are built from their recorded events. Each
/// one but [`ANTIGRAVITY`] is also the producer of its events, which are one
/// model step each, except for the calls some of them make beside the chat (see
/// [`SIDE_CALLS_SQL`]).
/// Goose isn't one of them: the event of a chat from before its usage ledger is
/// the total of many steps.
pub const CACHE_HARNESSES: [&str; 8] = crate::app_rules::LIVE_CACHE_HARNESSES;

/// The harnesses `usage.cache.steps` serves from the ledger in addition to
/// [`CACHE_HARNESSES`]. Model Runner's live rows come from its own events and
/// hold more than its recorded attempts (the finish reason and the context
/// window), so a recorded attempt must never replace a live row. Listing it
/// with the others would do that.
pub const HISTORY_ONLY_HARNESSES: [&str; 1] = crate::app_rules::HISTORY_ONLY_CACHE_HARNESSES;

/// Antigravity keeps no transcript to read. Its steps are the calls
/// third-party harnesses report as sent and paid for, which are recorded with
/// that module as the producer (see `payer_step_sql!`).
const ANTIGRAVITY: &str = app_sql!(cache_name Antigravity);
const MODEL_RUNNER: &str = app_sql!(cache_name ModelRunner);
pub(crate) const PAYER_PRODUCER: &str = app_sql!(producer Antigravity);

/// The producer whose events are the steps of `harness`.
pub(crate) fn step_producer(harness: &str) -> &str {
    App::from_cache_harness(harness).map_or(harness, |app| app.rules().producer)
}

/// The harness a step of `producer` is served under. The statements that read
/// every harness select the producer and leave the name to this: a `CASE` would
/// run for each of their rows. Their predicates already require the Antigravity
/// harness and joined main payer record before returning a payer event.
fn served_harness(producer: String) -> String {
    if producer == PAYER_PRODUCER {
        ANTIGRAVITY.to_string()
    } else {
        producer
    }
}

macro_rules! harnesses_sql {
    () => {
        app_live_cache_producers_sql!()
    };
}

/// Whether event `$event` is an Antigravity step.
///
/// The same producer records calls of other harnesses. Those harnesses have
/// transcripts, and what it records of them (keep-warm requests, titles) is no
/// step of a chat. Antigravity's own titles and compactions are none either: a
/// title request in the chat's session has a small prompt of its own, so it
/// would look like a lost cache. Only the payer record says what kind of
/// request a call was. A request answered by several models is recorded as one
/// call per model under derived references, so none of them is the step the
/// request was; Antigravity never reports one.
///
/// The cheap column tests come first, so an event of another harness costs no
/// lookup. The unary `+` keeps SQLite off the producer indexes, where this
/// producer's history is mostly other harnesses' calls.
macro_rules! payer_step_sql {
    ($event:literal) => {
        concat!(
            "(+",
            $event,
            ".producer='",
            app_sql!(producer Antigravity),
            "' AND +",
            $event,
            ".harness='",
            app_sql!(payer_name Antigravity),
            "' AND EXISTS (SELECT 1 FROM thalamus_payer_record p",
            " WHERE p.attempt_id=",
            $event,
            ".producer_ref AND p.request_kind='main'))"
        )
    };
}

macro_rules! file_step_sql {
    ($origin:ident) => {
        concat!(
            "+e.producer IN ",
            harnesses_sql!(),
            file_origin_sql!($origin, "e"),
            " AND NOT ",
            side_call_sql!("e")
        )
    };
}

/// Whether event `e` is a step of any served harness other than Model Runner.
/// The unary `+` keeps SQLite from walking a producer's whole history when the
/// statement is driven by a cursor range or one key.
macro_rules! any_step_sql {
    () => {
        any_step_sql!(all)
    };
    ($origin:ident) => {
        concat!(
            "(",
            file_step_sql!($origin),
            " OR ",
            payer_step_sql!("e"),
            ")"
        )
    };
}

/// Whether the event with key `$key` is one whole provider attempt of Model
/// Runner.
///
/// Its older events are the sums of whole runs and have no attempt row. They
/// carry cache reads too, so every read that looks for a step must pass over
/// them. An attempt that the provider handed to another model is recorded as
/// one call per model, and none of those calls is the step the attempt was.
/// A call without an attempt id has no step reference to serve.
macro_rules! whole_attempt_sql {
    ($key:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM broca_attempt_detail b WHERE b.event_key=",
            $key,
            " AND b.attempt_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM broca_attempt_detail o",
            " WHERE o.fact_id=b.fact_id AND o.share_index>0))"
        )
    };
}

/// Whether event `e` is a step of harness `?2`: `producer` for a harness that
/// is its own producer, `side_calls` for one that also makes calls beside the
/// chat, `payer` for Antigravity, `attempt` for Model Runner.
///
/// Other harnesses can record calls under the same session id, so the attempt
/// variant tests the producer column before it looks up an attempt.
macro_rules! step_of_sql {
    (producer) => {
        "e.producer=?2"
    };
    (side_calls) => {
        concat!("e.producer=?2 AND NOT ", side_call_sql!("e"))
    };
    (payer) => {
        concat!("?2='", app_sql!(cache_name Antigravity), "' AND ", payer_step_sql!("e"))
    };
    (attempt) => {
        concat!(
            "?2='",
            app_sql!(cache_name ModelRunner),
            "' AND +e.producer='",
            app_sql!(producer ModelRunner),
            "' AND ",
            whole_attempt_sql!("e.event_key")
        )
    };
}

// Like the Runs report, classify these app producers as unmanaged only if the
// ledger event has no runner. Antigravity and Model Runner are handled separately.
macro_rules! file_origin_sql {
    (all, $event:literal) => {
        ""
    };
    (cortexkit, $event:literal) => {
        concat!(" AND ", $event, ".runner IS NOT NULL")
    };
    (unmanaged, $event:literal) => {
        concat!(" AND ", $event, ".runner IS NULL")
    };
}

macro_rules! session_step_sql {
    ($steps:ident, all) => {
        step_of_sql!($steps)
    };
    // Keep per-chat reads on the session index, not a producer's ledger range.
    (producer, $origin:ident) => {
        concat!("+e.producer=?2", file_origin_sql!($origin, "e"))
    };
    (side_calls, $origin:ident) => {
        concat!(
            session_step_sql!(producer, $origin),
            " AND NOT ",
            side_call_sql!("e")
        )
    };
}

// Keep the cursor in the seek itself: a separate upper bound could make
// SQLite walk back from the end of the session on every page. An absent
// span gives a NULL bound, i.e. no dated events of that origin.
macro_rules! step_span_sql {
    (key cortexkit) => { "session=?1 AND producer=?2 AND standalone=0" };
    (key unmanaged) => { "session=?1 AND producer=?2 AND standalone=1" };
    (first $origin:ident) => {
        concat!("(SELECT first_ms FROM step_span WHERE ", step_span_sql!(key $origin), ")")
    };
    (last $origin:ident) => {
        concat!("(SELECT last_ms FROM step_span WHERE ", step_span_sql!(key $origin), ")")
    };
    (all, $col:literal, before $time:literal) => { concat!(" AND ", $col, "<=", $time) };
    ($origin:ident, $col:literal, before $time:literal) => {
        concat!(" AND ", $col, " BETWEEN ", step_span_sql!(first $origin),
                " AND min(", $time, ",", step_span_sql!(last $origin), ")")
    };
    (all, $col:literal, since) => { concat!(" AND ", $col, ">=?3") };
    ($origin:ident, $col:literal, since) => {
        concat!(" AND ", $col, " BETWEEN max(?3,", step_span_sql!(first $origin),
                ") AND ", step_span_sql!(last $origin))
    };
    (all, $col:literal) => { "" };
    ($origin:ident, $col:literal) => {
        concat!(" AND ", $col, " BETWEEN ", step_span_sql!(first $origin),
                " AND ", step_span_sql!(last $origin))
    };
}

mod bars;
pub(crate) mod context;
pub(crate) mod hosts;
pub use bars::{bars_from_store, bars_reply, BarsReply};

/// A prompt that shrank by at least this many tokens since the previous
/// cache-reporting step is a drop. Magic Context's reclaims are tens of
/// thousands of tokens; this stays well above per-step accounting noise.
pub const DROP_MIN_TOKENS: u64 = 15_000;
/// Retention at or above this is `stable`.
pub const STABLE_MIN_RETENTION: f64 = 0.95;
/// Retention at or above this, and below [`STABLE_MIN_RETENTION`], is
/// `warning`; below it is `bust`.
pub const WARNING_MIN_RETENTION: f64 = 0.80;

pub const STEPS_DEFAULT_LIMIT: u32 = 200;
pub const STEPS_MAX_LIMIT: u32 = 1_000;
pub const SESSIONS_DEFAULT_LIMIT: u32 = 50;
pub const SESSIONS_MAX_LIMIT: u32 = 200;
/// The default `usage.cache.sessions` window, and how recent a session must
/// be to be kept in the serving side's memory.
pub const RECENT_WINDOW_MS: i64 = 24 * 60 * 60 * 1000;
/// The oldest `since_ms` `usage.cache.sessions` accepts, measured back from
/// now. The reply reads every step in the window, so the window is bounded.
pub const SESSIONS_MAX_WINDOW_MS: i64 = 7 * RECENT_WINDOW_MS;

/// How a producer's cache reports are read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheModel {
    /// The provider caches a prefix and reports what it wrote (Anthropic's
    /// cache writes) or the uncached input that becomes cacheable. Retention
    /// is measured against what the previous step should have left cached.
    Explicit,
    /// Codex: OpenAI caches prefixes by itself, and only newer versions report
    /// what was written. So retention is the cached share of this step's own
    /// prompt, which includes the written part where it is reported.
    Implicit,
}

impl CacheModel {
    pub fn of(producer: &str) -> Self {
        if producer == app_sql!(producer Codex) {
            Self::Implicit
        } else {
            Self::Explicit
        }
    }
}

/// The token counts the verdict rules read. `None` is a count the reader
/// did not store, which is not a reported zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StepCounts {
    pub input: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
    /// The counts add up several turns that the model took in one response, as
    /// a Claude Code response does when the model asked for advice in between.
    /// Each turn read the same prefix, so the sums say what was billed but not
    /// how much the cache holds.
    pub several_turns: bool,
}

impl StepCounts {
    /// Input plus cache read plus cache write; an absent count adds nothing.
    pub fn prompt(&self) -> u64 {
        self.input
            .unwrap_or(0)
            .saturating_add(self.cache_read.unwrap_or(0))
            .saturating_add(self.cache_write.unwrap_or(0))
    }

    /// Whether later steps are compared with this one: it reported a cache
    /// read, and its prompt is not empty. A model never answers an empty
    /// prompt, so a prompt of zero belongs to a request that failed or was
    /// cancelled, even when its counts are reported zeros. Such a step says
    /// nothing about the cache the session still has.
    pub fn is_baseline(&self) -> bool {
        self.cache_read.is_some() && self.prompt() > 0
    }
}

/// What the verdict rules need to know about the steps before a run of
/// steps: whether there are any, and the last one they are compared with (see
/// [`StepCounts::is_baseline`]).
/// Folding every earlier step of the session with [`Lead::advance`] gives the
/// lead of the next one, so a window's lead carries the whole session.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Lead {
    pub earlier_steps: bool,
    pub baseline: Option<StepCounts>,
    pub request_body_len: Option<u64>,
}

impl Lead {
    pub fn advance(&mut self, step: &StepCounts) {
        self.earlier_steps = true;
        if step.is_baseline() {
            self.baseline = Some(*step);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// The session's first step: there is nothing to compare it with.
    ColdStart,
    Stable,
    Warning,
    Bust,
    /// Nothing was read from the cache although the previous step had a
    /// cache to read from.
    FullBust,
    /// The step reports no cache read, or (for a prefix cache) no step of
    /// its session ever read from the cache, so its cache health cannot be
    /// judged.
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Derived {
    pub prompt: u64,
    pub retention: Option<f64>,
    pub verdict: Verdict,
    pub prompt_dropped: bool,
}

/// Derive every step's values, in time order, from the steps' counts and the
/// lead of the first one.
///
/// `session_reads_cache` says whether any dated step of the whole session
/// read a positive number of cached tokens. A prefix-cache session that
/// never did (ollama-cloud reports a zero read everywhere) does not expose
/// its cache, and every step is `unknown` rather than a false bust.
pub fn derive(
    model: CacheModel,
    session_reads_cache: bool,
    lead: Lead,
    steps: &[StepCounts],
) -> Vec<Derived> {
    let mut lead = lead;
    steps
        .iter()
        .map(|step| {
            let derived = derive_step(model, session_reads_cache, &lead, step);
            lead.advance(step);
            derived
        })
        .collect()
}

fn derive_step(
    model: CacheModel,
    session_reads_cache: bool,
    lead: &Lead,
    step: &StepCounts,
) -> Derived {
    let prompt = step.prompt();
    // The sums of a step of several turns are no size of the cache or of the
    // prompt, so they can't tell whether the next step lost some of either.
    let measured = lead.baseline.filter(|previous| !previous.several_turns);
    let (verdict, retention) = match step.cache_read {
        None => (Verdict::Unknown, None),
        Some(_) if model == CacheModel::Explicit && !session_reads_cache => {
            (Verdict::Unknown, None)
        }
        Some(_) if !lead.earlier_steps => (Verdict::ColdStart, None),
        Some(read) => match model {
            CacheModel::Implicit => {
                if prompt == 0 {
                    (Verdict::Unknown, None)
                } else {
                    retention_verdict(read, prompt)
                }
            }
            CacheModel::Explicit => match lead.baseline {
                // No earlier step reported its cache: no baseline.
                None => (Verdict::Stable, None),
                Some(previous) => {
                    let previous_read = previous.cache_read.unwrap_or(0);
                    if previous_read == 0 {
                        // No cache was established on the previous step, so a
                        // low read now is not a loss.
                        (Verdict::Stable, None)
                    } else if measured.is_none() && read > 0 {
                        (Verdict::Stable, None)
                    } else {
                        // What the previous step added to the cacheable prefix:
                        // its cache write when it reported one, otherwise its
                        // uncached input. Generated output is not counted: the
                        // host may not resend those bytes.
                        let growth = match previous.cache_write {
                            Some(write) if write > 0 => write,
                            _ => previous.input.unwrap_or(0),
                        };
                        retention_verdict(read, previous_read.saturating_add(growth))
                    }
                }
            },
        },
    };
    // A step of several turns counts what it read from the cache once for each
    // turn, so it can seem to have kept more than there was.
    let retention = retention.map(|kept| {
        if step.several_turns {
            kept.min(1.0)
        } else {
            kept
        }
    });
    // An empty prompt is a failed or cancelled request, not a smaller prompt.
    let prompt_dropped = prompt > 0
        && measured.is_some_and(|previous| {
            previous
                .prompt()
                .checked_sub(prompt)
                .is_some_and(|drop| drop >= DROP_MIN_TOKENS)
        });
    Derived {
        prompt,
        retention,
        verdict,
        prompt_dropped,
    }
}

/// The verdict for `read` cached tokens against `expected` (never zero).
fn retention_verdict(read: u64, expected: u64) -> (Verdict, Option<f64>) {
    if read == 0 {
        return (Verdict::FullBust, Some(0.0));
    }
    #[allow(clippy::cast_precision_loss)] // A ratio of token counts; rounding is harmless.
    let retention = read as f64 / expected as f64;
    let verdict = if retention >= STABLE_MIN_RETENTION {
        Verdict::Stable
    } else if retention >= WARNING_MIN_RETENTION {
        Verdict::Warning
    } else {
        Verdict::Bust
    };
    (verdict, Some(retention))
}

/// One model step as the ledger stores it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepRow {
    /// The durable shared cursor. Keys grow in commit order, so a client can ask
    /// for the steps recorded after one it has seen.
    pub cursor: i64,
    /// The harness's own id for the step (`producer_ref`).
    pub step_ref: String,
    pub occurred_at_ms: i64,
    pub input: Option<u64>,
    pub cache_read: Option<u64>,
    /// Every cache-write measurement summed; Claude Code stores its 5-minute
    /// and 1-hour writes separately.
    pub cache_write: Option<u64>,
    /// Output as the ledger stores it: disjoint from `reasoning`. Served rows
    /// add reasoning back in (see `served_output`).
    pub output: Option<u64>,
    pub reasoning: Option<u64>,
    pub provider: Option<String>,
    pub model: Option<String>,
    /// `step_detail.finish`, else the event's `terminal_status` (Claude Code
    /// and Oh My Pi store their stop reason there).
    pub finish: Option<String>,
    pub context_limit: Option<i64>,
    pub request_body_len: Option<u64>,
    /// See [`StepCounts::several_turns`].
    pub several_turns: bool,
}

impl StepRow {
    pub fn counts(&self) -> StepCounts {
        StepCounts {
            input: self.input,
            cache_read: self.cache_read,
            cache_write: self.cache_write,
            several_turns: self.several_turns,
        }
    }
}

/// A step recorded by a harness producer, for the serving side's memory.
/// `step` is `None` for an undated step, which is counted, not placed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedStep {
    /// The harness the step is served under.
    pub producer: String,
    pub session: String,
    pub step: Option<StepRow>,
}

/// The newest steps of one session, oldest first, with what the verdict
/// rules need from the rest of the session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionSteps {
    pub rows: Vec<StepRow>,
    /// The lead of `rows[0]`: whether earlier dated steps exist, and the last
    /// of them that reported its cache.
    pub lead: Lead,
    pub reads_cache: bool,
    pub undated: u64,
}

macro_rules! cache_token_units_sql {
    () => {
        "(SELECT unit FROM cache_token_unit)"
    };
}

/// SQLite integers cannot hold the sum of the three possible token units.
/// Return a single quantity as an integer, or the exact decimal addends for
/// Rust to sum without conversion to a floating-point number.
macro_rules! token_count {
    ($role:literal) => {
        concat!(
            "(SELECT CASE WHEN COUNT(m.quantity_units)=1 THEN MAX(m.quantity_units)
                          ELSE group_concat(m.quantity_units,',') END
              FROM measurement m WHERE m.event_key=e.event_key AND m.role='",
            $role,
            "' AND m.unit IN ",
            cache_token_units_sql!(),
            " AND m.quantity_exponent=0)"
        )
    };
}

/// Whether the detail row `d` says that the step added up several turns.
macro_rules! several_turns_sql {
    () => {
        "COALESCE(d.message_entries>1,0)"
    };
}

/// The columns [`step_row`] reads, from `usage_event e` left-joined to
/// `step_detail d`.
///
/// For a Model Runner attempt the step's id and its ending come from the
/// attempt row, whose `attempt_id` is also the id of the live row. The ledger
/// records no finish reason and no context window for an attempt. The extra
/// last column is for [`attempt_row`]. The joins there are `CROSS JOIN`s so
/// that the session's events drive the read, never all attempts.
macro_rules! step_columns {
    (attempt) => {
        concat!(
            "s.cursor,a.attempt_id,e.occurred_at_ms,e.provider,e.model,",
            "CASE WHEN a.outcome='complete' THEN 'completed'",
            " WHEN a.outcome='cancelled' THEN 'cancelled'",
            " WHEN a.content_received THEN 'cut' ELSE 'failed' END,NULL,",
            step_columns!(counts),
            ",NULL,0,(SELECT m.source FROM measurement m WHERE m.event_key=e.event_key",
            " AND m.role='output' AND m.unit='token')",
            " FROM usage_event e CROSS JOIN broca_attempt_detail a ON a.event_key=e.event_key",
            " CROSS JOIN cache_step_sequence s ON s.event_key=e.event_key"
        )
    };
    (counts) => {
        concat!(
            token_count!("input"),
            ",",
            token_count!("cache_read"),
            ",",
            token_count!("cache_write"),
            ",",
            token_count!("output"),
            ",",
            token_count!("reasoning")
        )
    };
    ($file_or_payer:ident) => {
        concat!(
            "s.cursor,e.producer_ref,e.occurred_at_ms,e.provider,e.model,",
            "COALESCE(d.finish,e.terminal_status),d.context_limit,",
            step_columns!(counts),
            ",NULL,",
            several_turns_sql!(),
            " FROM usage_event e LEFT JOIN step_detail d ON d.event_key=e.event_key",
            " JOIN cache_step_sequence s ON s.event_key=e.event_key"
        )
    };
}

/// Whether the event with key `$key` stored a positive prompt count.
macro_rules! has_prompt {
    ($key:literal) => {
        concat!(
            " AND EXISTS (SELECT 1 FROM measurement q WHERE q.event_key=",
            $key,
            " AND q.role IN ('input','cache_read','cache_write') AND q.unit IN ",
            cache_token_units_sql!(),
            " AND q.quantity_exponent=0 AND q.quantity_units>0)"
        )
    };
}

/// The last dated step before `(?3 time, ?4 cursor)` with a plain token
/// count written by a cache-read measurement, newest by time and then event
/// key. `cache_read_step` holds exactly those steps, keyed in that order, so
/// this is one backwards seek however many steps of the session reported no
/// cache read. Asking the ledger instead walked every earlier step of the
/// session when none had reported one. The `<=` bound lets the seek start at
/// `?3`; the row-value test then drops the steps at `?3` from `?4` on.
///
/// `cache_read_session` is per producer, so an Antigravity session shares its
/// row with the session's titles and with other harnesses' calls of the same
/// session id. Those entries are passed over one by one, and so are a harness's
/// own calls beside the chat. A Model Runner session shares its row
/// with the session's older run sums.
macro_rules! baseline_sql {
    (producer, all, $($filter:tt)*) => {
        concat!(
            "SELECT ",
            step_columns!(producer),
            " WHERE e.event_key=(SELECT r.event_key FROM cache_read_session c",
            " CROSS JOIN cache_read_step r ON r.session_id=c.session_id",
            " WHERE c.producer=?2 AND c.session=?1 AND r.occurred_at_ms<=?3",
            " AND (r.occurred_at_ms,r.cursor)<(?3,?4)",
            $($filter)*,
            " ORDER BY r.occurred_at_ms DESC, r.event_key DESC LIMIT 1)"
        )
    };
    (producer, $origin:ident, $($filter:tt)*) => {
        baseline_sql!(file producer, $origin, "", $($filter)*)
    };
    (side_calls, $origin:ident, $($filter:tt)*) => {
        baseline_sql!(file side_calls, $origin, " AND NOT ", side_call_sql!("v"), $($filter)*)
    };
    (file $steps:ident, $origin:ident, $($filter:tt)*) => {
        concat!(
            "SELECT ",
            step_columns!($steps),
            " WHERE e.event_key=(SELECT r.event_key FROM cache_read_session c",
            " CROSS JOIN cache_read_step r ON r.session_id=c.session_id",
            " CROSS JOIN usage_event v ON v.event_key=r.event_key",
            " WHERE c.producer=?2 AND c.session=?1",
            step_span_sql!($origin, "r.occurred_at_ms", before "?3"),
            " AND (r.occurred_at_ms,r.cursor)<(?3,?4)",
            file_origin_sql!($origin, "v"),
            $($filter)*,
            " ORDER BY r.occurred_at_ms DESC, r.event_key DESC LIMIT 1)"
        )
    };
    (attempt, all, $($filter:tt)*) => {
        concat!(
            "SELECT ",
            step_columns!(attempt),
            " WHERE e.event_key=(SELECT r.event_key FROM cache_read_session c",
            " CROSS JOIN cache_read_step r ON r.session_id=c.session_id",
            " WHERE c.producer='",
            app_sql!(producer ModelRunner),
            "' AND c.session=?1 AND ?2='",
            app_sql!(cache_name ModelRunner),
            "'",
            " AND r.occurred_at_ms<=?3 AND (r.occurred_at_ms,r.cursor)<(?3,?4) AND ",
            whole_attempt_sql!("r.event_key"),
            $($filter)*,
            " ORDER BY r.occurred_at_ms DESC, r.event_key DESC LIMIT 1)"
        )
    };
    (payer, all, $($filter:tt)*) => {
        concat!(
            "SELECT ",
            step_columns!(payer),
            " WHERE e.event_key=(SELECT r.event_key FROM cache_read_session c",
            " CROSS JOIN cache_read_step r ON r.session_id=c.session_id",
            " CROSS JOIN usage_event v ON v.event_key=r.event_key",
            " WHERE c.producer='",
            app_sql!(producer Antigravity),
            "' AND c.session=?1 AND ?2='",
            app_sql!(cache_name Antigravity),
            "'",
            " AND r.occurred_at_ms<=?3 AND (r.occurred_at_ms,r.cursor)<(?3,?4) AND ",
            payer_step_sql!("v"),
            $($filter)*,
            " ORDER BY r.occurred_at_ms DESC, r.event_key DESC LIMIT 1)"
        )
    };
}

/// Whether a dated step of the session read a positive number of cached
/// tokens, from the session's row in the cache-read projection. With `through`,
/// only steps with a cache cursor at or below `?3` count.
///
/// The row's first positive read of an Antigravity session can be a title or
/// another harness's call. It still rules out a session without any positive
/// read; otherwise the session's entries are tried in time order.
///
/// The first positive read of a Model Runner session is mostly one of its older
/// run sums, and thousands of them can come before the first attempt. When it
/// isn't an attempt, the entries are tried from the newest backwards, where an
/// attempt that read its cache is near. That search is a scalar subquery
/// because SQLite ignores the `ORDER BY` of an `EXISTS`, and would start with
/// the run sums. The first positive read of a chat can be that of a call beside
/// it, and is treated the same way.
macro_rules! reads_cache_sql {
    ($steps:ident through, all) => {
        reads_cache_sql!($steps through)
    };
    (producer through, $origin:ident) => {
        reads_cache_sql!(file $origin, " AND c.first_positive_cursor<=?3", " AND r.cursor<=?3", file_origin_sql!($origin, "v"))
    };
    (side_calls through, $origin:ident) => {
        reads_cache_sql!(file $origin, " AND c.first_positive_cursor<=?3", " AND r.cursor<=?3", file_origin_sql!($origin, "v"), " AND NOT ", side_call_sql!("v"))
    };
    (producer) => {
        "SELECT EXISTS (SELECT 1 FROM cache_read_session
     WHERE producer=?2 AND session=?1 AND first_positive_cursor IS NOT NULL)"
    };
    (producer through) => {
        "SELECT EXISTS (SELECT 1 FROM cache_read_session
     WHERE producer=?2 AND session=?1 AND first_positive_cursor<=?3)"
    };
    (side_calls) => {
        reads_cache_sql!(side_calls where " AND c.first_positive_cursor IS NOT NULL", "")
    };
    (side_calls through) => {
        reads_cache_sql!(side_calls where " AND c.first_positive_cursor<=?3", " AND r.cursor<=?3")
    };
    (side_calls where $session:literal, $steps:literal) => {
        reads_cache_sql!(file all, $session, $steps, " AND NOT ", side_call_sql!("v"))
    };
    (producer, $origin:ident) => {
        reads_cache_sql!(file $origin, " AND c.first_positive_cursor IS NOT NULL", "", file_origin_sql!($origin, "v"))
    };
    (side_calls, $origin:ident) => {
        reads_cache_sql!(file $origin, " AND c.first_positive_cursor IS NOT NULL", "", file_origin_sql!($origin, "v"), " AND NOT ", side_call_sql!("v"))
    };
    (file $origin:ident, $session:literal, $steps:literal, $($filter:expr),+) => {
        concat!(
            "SELECT CASE WHEN EXISTS (SELECT 1 FROM cache_read_session c",
            " CROSS JOIN cache_step_sequence s ON s.cursor=c.first_positive_cursor",
            " CROSS JOIN usage_event v ON v.event_key=s.event_key",
            " WHERE c.producer=?2 AND c.session=?1",
            $session,
            $($filter,)+
            ") THEN 1 ELSE (SELECT 1 FROM cache_read_session c",
            " CROSS JOIN cache_read_step r ON r.session_id=c.session_id",
            " CROSS JOIN usage_event v ON v.event_key=r.event_key",
            " WHERE c.producer=?2 AND c.session=?1",
            $session,
            $steps,
            step_span_sql!($origin, "r.occurred_at_ms"),
            $($filter,)+
            " AND EXISTS (SELECT 1 FROM measurement m WHERE m.event_key=r.event_key",
            " AND m.role='cache_read' AND m.unit IN ",
            cache_token_units_sql!(),
            " AND m.quantity_exponent=0 AND m.quantity_units>0)",
            " ORDER BY r.occurred_at_ms DESC, r.event_key DESC LIMIT 1) IS NOT NULL END"
        )
    };
    (payer) => {
        reads_cache_sql!(payer where " AND c.first_positive_cursor IS NOT NULL")
    };
    (payer through) => {
        reads_cache_sql!(payer where " AND c.first_positive_cursor<=?3 AND r.cursor<=?3")
    };
    (attempt) => {
        reads_cache_sql!(attempt where " AND c.first_positive_cursor IS NOT NULL")
    };
    (attempt through) => {
        reads_cache_sql!(attempt where " AND c.first_positive_cursor<=?3 AND s.cursor<=?3")
    };
    (attempt where $range:literal) => {
        concat!(
            "SELECT ?2='",
            app_sql!(cache_name ModelRunner),
            "' AND (EXISTS (SELECT 1 FROM cache_read_session c",
            " CROSS JOIN cache_step_sequence s ON s.cursor=c.first_positive_cursor",
            " WHERE c.producer='",
            app_sql!(producer ModelRunner),
            "' AND c.session=?1",
            $range,
            " AND ",
            whole_attempt_sql!("s.event_key"),
            ") OR (SELECT 1 FROM cache_read_session c",
            " CROSS JOIN cache_read_step s ON s.session_id=c.session_id",
            " WHERE c.producer='",
            app_sql!(producer ModelRunner),
            "' AND c.session=?1",
            $range,
            " AND ",
            whole_attempt_sql!("s.event_key"),
            " AND EXISTS (SELECT 1 FROM measurement m WHERE m.event_key=s.event_key",
            " AND m.role='cache_read' AND m.unit IN ",
            cache_token_units_sql!(),
            " AND m.quantity_exponent=0 AND m.quantity_units>0)",
            " ORDER BY s.occurred_at_ms DESC, s.event_key DESC LIMIT 1) IS NOT NULL)"
        )
    };
    (payer where $range:literal) => {
        concat!(
            "SELECT EXISTS (SELECT 1 FROM cache_read_session c",
            " CROSS JOIN cache_read_step r ON r.session_id=c.session_id",
            " CROSS JOIN usage_event e ON e.event_key=r.event_key",
            " WHERE c.producer='",
            app_sql!(producer Antigravity),
            "' AND c.session=?1",
            $range,
            " AND ",
            step_of_sql!(payer),
            " AND EXISTS (SELECT 1 FROM measurement m WHERE m.event_key=e.event_key",
            " AND m.role='cache_read' AND m.unit IN ",
            cache_token_units_sql!(),
            " AND m.quantity_exponent=0 AND m.quantity_units>0))"
        )
    };
}

/// What the count of undated steps can skip. Every page counts them, and Model
/// Runner's earliest run sums have no time either. No attempt is older than the
/// ledger's first one, so the count starts at that one's key.
macro_rules! undated_from_sql {
    (attempt) => {
        " AND e.event_key>=(SELECT MIN(event_key) FROM broca_attempt_detail)"
    };
    ($file_or_payer:ident) => {
        ""
    };
}

/// The statements that read one session: `?1` session, `?2` harness.
struct SessionSql {
    /// Reads a row of `window` and `since`.
    row: fn(&Row<'_>) -> rusqlite::Result<StepRow>,
    /// The newest dated steps before `(?4 time, ?5 event key)`, `?3` limit.
    window: &'static str,
    /// The time and event key of the dated step with cache cursor `?3`.
    dated_step: &'static str,
    /// Whether there is a dated step before `(?3 time, ?4 cursor)`.
    earlier: &'static str,
    /// The newest time of such a step, or NULL.
    latest_before: &'static str,
    /// The last such step that reported its cache.
    baseline: &'static str,
    /// The same, passing over steps with an empty prompt. Few steps have one,
    /// so this runs only when the last cache-reporting step does, and the usual
    /// read stays free of the extra probe.
    prompted_baseline: &'static str,
    reads_cache: &'static str,
    /// Whether a step with a cache cursor at or below `?3` read its cache.
    read_cache_through: &'static str,
    undated: &'static str,
    /// The dated steps at or after `?3`, oldest first.
    since: &'static str,
    /// The same steps with only what the session summary needs: the cache
    /// counts, whether they add up several turns, and the context limit.
    summary: &'static str,
    /// The newest project root at or after `?3`.
    project_root: &'static str,
}

macro_rules! session_sql {
    ($steps:ident, $row:ident) => {
        session_sql!($steps, $row, all, reads_cache_sql!($steps))
    };
    ($steps:ident, $row:ident, $origin:ident, $reads_cache:expr) => {
        SessionSql {
            row: $row,
            // As in `baseline_sql!`, the `<=` bound is where the seek starts.
            window: concat!(
                "SELECT ",
                step_columns!($steps),
                " WHERE e.session=?1 AND ",
                session_step_sql!($steps, $origin),
                step_span_sql!($origin, "e.occurred_at_ms", before "?4"),
                " AND (e.occurred_at_ms,e.event_key)<(?4,?5)",
                " ORDER BY e.occurred_at_ms DESC, e.event_key DESC LIMIT ?3"
            ),
            dated_step: concat!(
                "SELECT e.occurred_at_ms,e.event_key FROM cache_step_sequence s",
                " CROSS JOIN usage_event e ON e.event_key=s.event_key",
                " WHERE s.cursor=?3 AND e.session=?1 AND ",
                session_step_sql!($steps, $origin),
                " AND e.occurred_at_ms IS NOT NULL"
            ),
            earlier: concat!(
                "SELECT (SELECT 1 FROM usage_event e",
                " JOIN cache_step_sequence s ON s.event_key=e.event_key",
                " WHERE e.session=?1 AND ",
                session_step_sql!($steps, $origin),
                step_span_sql!($origin, "e.occurred_at_ms", before "?3"),
                " AND (e.occurred_at_ms,s.cursor)<(?3,?4)",
                " ORDER BY e.occurred_at_ms DESC, e.event_key DESC LIMIT 1) IS NOT NULL"
            ),
            latest_before: concat!(
                "SELECT MAX(e.occurred_at_ms) FROM usage_event e",
                " JOIN cache_step_sequence s ON s.event_key=e.event_key",
                " WHERE e.session=?1 AND ",
                session_step_sql!($steps, $origin),
                step_span_sql!($origin, "e.occurred_at_ms", before "?3"),
                " AND (e.occurred_at_ms,s.cursor)<(?3,?4)"
            ),
            baseline: baseline_sql!($steps, $origin, ""),
            prompted_baseline: baseline_sql!($steps, $origin, has_prompt!("r.event_key")),
            reads_cache: $reads_cache,
            read_cache_through: reads_cache_sql!($steps through, $origin),
            undated: concat!(
                "SELECT COUNT(*) FROM usage_event e WHERE e.session=?1 AND ",
                session_step_sql!($steps, $origin),
                " AND e.occurred_at_ms IS NULL",
                undated_from_sql!($steps)
            ),
            since: concat!(
                "SELECT ",
                step_columns!($steps),
                " WHERE e.session=?1 AND ",
                session_step_sql!($steps, $origin),
                step_span_sql!($origin, "e.occurred_at_ms", since),
                " ORDER BY e.occurred_at_ms, e.event_key"
            ),
            summary: concat!(
                "SELECT s.cursor,e.occurred_at_ms,d.context_limit,",
                token_count!("input"),
                ",",
                token_count!("cache_read"),
                ",",
                token_count!("cache_write"),
                ",",
                several_turns_sql!(),
                " FROM usage_event e LEFT JOIN step_detail d ON d.event_key=e.event_key",
                " JOIN cache_step_sequence s ON s.event_key=e.event_key",
                " WHERE e.session=?1 AND ",
                session_step_sql!($steps, $origin),
                step_span_sql!($origin, "e.occurred_at_ms", since),
                " ORDER BY e.occurred_at_ms, e.event_key"
            ),
            project_root: concat!(
                "SELECT e.project_root FROM usage_event e WHERE e.session=?1 AND ",
                session_step_sql!($steps, $origin),
                step_span_sql!($origin, "e.occurred_at_ms", since),
                " AND e.project_root IS NOT NULL",
                " ORDER BY e.occurred_at_ms DESC, e.event_key DESC LIMIT 1"
            ),
        }
    };
}

const PRODUCER_SQL: SessionSql = session_sql!(producer, step_row);
/// Some harnesses ask a model for a title or a summary, or keep a cache alive, and
/// a Claude Code response can hold calls of its own (see [`crate::claude_part`]).
/// Such a call is spending of the session but no step of the chat: it reads
/// another prompt, so it would look like a lost cache, and the next reply would be
/// judged against it.
const SIDE_CALLS_SQL: SessionSql = session_sql!(side_calls, step_row);
const PAYER_SQL: SessionSql = session_sql!(payer, step_row);
const ATTEMPT_SQL: SessionSql = session_sql!(attempt, attempt_row);

macro_rules! file_session_sql {
    ($steps:ident, $origin:ident) => {
        session_sql!($steps, step_row, $origin, reads_cache_sql!($steps, $origin))
    };
}

const CORTEXKIT_PRODUCER_SQL: SessionSql = file_session_sql!(producer, cortexkit);
const CORTEXKIT_SIDE_CALLS_SQL: SessionSql = file_session_sql!(side_calls, cortexkit);
const UNMANAGED_PRODUCER_SQL: SessionSql = file_session_sql!(producer, unmanaged);
const UNMANAGED_SIDE_CALLS_SQL: SessionSql = file_session_sql!(side_calls, unmanaged);

// Tests can compare each cache-read projection query to a scan of the same
// session's ledger events.
macro_rules! select_session_sql {
    ($projected:ident, $walk:ident) => {{
        #[cfg(test)]
        if tests::LEDGER_WALK.with(std::cell::Cell::get) {
            return Some(&tests::$walk);
        }
        Some(&$projected)
    }};
}

fn step_policy(harness: &str) -> StepPolicy {
    // Low-level session reads keep their generic producer query for names that
    // the public list and history reject as unknown harnesses.
    App::from_cache_harness(harness).map_or(StepPolicy::None, |app| app.rules().steps)
}

fn session_sql_for(harness: &str, origin: Option<Origin>) -> Option<&'static SessionSql> {
    match (step_policy(harness), origin) {
        (StepPolicy::PayerMain | StepPolicy::WholeAttempts, Some(Origin::Unmanaged)) => None,
        (StepPolicy::PayerMain, _) => select_session_sql!(PAYER_SQL, PAYER_WALK_SQL),
        (StepPolicy::WholeAttempts, _) => select_session_sql!(ATTEMPT_SQL, ATTEMPT_WALK_SQL),
        (StepPolicy::ExcludeSideCalls(_), None) => {
            select_session_sql!(SIDE_CALLS_SQL, SIDE_CALLS_WALK_SQL)
        }
        (StepPolicy::ExcludeSideCalls(_), Some(Origin::CortexKit)) => {
            select_session_sql!(CORTEXKIT_SIDE_CALLS_SQL, CORTEXKIT_SIDE_CALLS_WALK_SQL)
        }
        (StepPolicy::ExcludeSideCalls(_), Some(Origin::Unmanaged)) => {
            select_session_sql!(UNMANAGED_SIDE_CALLS_SQL, UNMANAGED_SIDE_CALLS_WALK_SQL)
        }
        (StepPolicy::All | StepPolicy::None, None) => {
            select_session_sql!(PRODUCER_SQL, PRODUCER_WALK_SQL)
        }
        (StepPolicy::All | StepPolicy::None, Some(Origin::CortexKit)) => {
            select_session_sql!(CORTEXKIT_PRODUCER_SQL, CORTEXKIT_PRODUCER_WALK_SQL)
        }
        (StepPolicy::All | StepPolicy::None, Some(Origin::Unmanaged)) => {
            select_session_sql!(UNMANAGED_PRODUCER_SQL, UNMANAGED_PRODUCER_WALK_SQL)
        }
    }
}

fn origin_session_sql(harness: &str, origin: Origin) -> Option<&'static SessionSql> {
    session_sql_for(harness, Some(origin))
}

fn session_sql(harness: &str) -> &'static SessionSql {
    session_sql_for(harness, None).expect("every harness has unfiltered session SQL")
}

/// `?1` since, `?2` one producer or NULL, `?3` limit. The unary `+` keeps
/// SQLite from walking a producer's whole history through the producer
/// index: the time range on `usage_event_summary_time` is the narrow one.
macro_rules! active_sessions_sql {
    ($origin:ident) => {
        concat!(
            "SELECT producer,session,MAX(occurred_at_ms) FROM usage_event",
            " WHERE occurred_at_ms>=?1 AND +session IS NOT NULL AND +producer IN ",
            harnesses_sql!(),
            file_origin_sql!($origin, "usage_event"),
            " AND NOT ",
            side_call_sql!("usage_event"),
            " AND (?2 IS NULL OR +producer=?2)",
            " GROUP BY producer,session ORDER BY 3 DESC, producer, session LIMIT ?3"
        )
    };
}
const ACTIVE_SESSIONS_SQL: &str = active_sessions_sql!(all);
const CORTEXKIT_ACTIVE_SESSIONS_SQL: &str = active_sessions_sql!(cortexkit);
const UNMANAGED_ACTIVE_SESSIONS_SQL: &str = active_sessions_sql!(unmanaged);

// Migration 115 backfills these producers' dated session events and its
// insert trigger covers later events, including side calls. A span bounds a
// seek, but only a real step can set a chat's activity or put it on the list.
// An unfiltered chat can have spans of both origins; take their latest step.
const ACTIVE_FILE_SPANS_SQL: &str = concat!(
    "SELECT s.producer,s.session,MAX((SELECT e.occurred_at_ms
       FROM usage_event e INDEXED BY usage_event_session_time
       WHERE e.session=s.session AND +e.producer=s.producer
         AND e.occurred_at_ms BETWEEN max(?1,s.first_ms) AND s.last_ms
         AND (e.runner IS NULL)=s.standalone AND NOT ",
    side_call_sql!("e"),
    " ORDER BY e.occurred_at_ms DESC LIMIT 1)) AS at
     FROM step_span s WHERE s.last_ms>=?1 AND s.producer IN ",
    harnesses_sql!(),
    " AND (?2 IS NULL OR s.producer=?2) AND (?4 IS NULL OR s.standalone=?4)
     GROUP BY s.session,s.producer HAVING at IS NOT NULL
     ORDER BY at DESC,s.producer,s.session LIMIT ?3"
);

/// The same for Antigravity: `?1` since, `?2` limit. Its declared sessions
/// drive the read, each with one backwards seek to its newest step. Testing
/// every event of the time range for an Antigravity step instead would make
/// the read of all harnesses pay for the producer's many other calls.
const ACTIVE_PAYER_SESSIONS_SQL: &str = concat!(
    "SELECT session,at FROM (SELECT q.session,(SELECT e.occurred_at_ms FROM usage_event e",
    " WHERE e.session=q.session AND e.occurred_at_ms>=?1 AND ",
    payer_step_sql!("e"),
    " ORDER BY e.occurred_at_ms DESC LIMIT 1) AS at",
    " FROM thalamus_payer_session q WHERE q.harness='",
    app_sql!(payer_name Antigravity),
    "')",
    " WHERE at IS NOT NULL ORDER BY at DESC, session LIMIT ?2"
);
/// `any_step_sql!` keeps the scan on the shared cursor range rather than a
/// producer's full history, as for [`ACTIVE_SESSIONS_SQL`].
macro_rules! recorded_after_sql {
    ($origin:ident) => {
        concat!(
            "SELECT e.producer,e.session,",
            step_columns!(producer),
            " WHERE s.cursor>?1 AND +e.session IS NOT NULL AND ",
            any_step_sql!($origin),
            " ORDER BY s.cursor"
        )
    };
}
macro_rules! by_key_sql {
    ($origin:ident) => {
        concat!(
            "SELECT e.producer,e.session,",
            step_columns!(producer),
            " WHERE e.event_key=?1 AND e.session IS NOT NULL AND ",
            any_step_sql!($origin)
        )
    };
}
const RECORDED_AFTER_SQL: &str = recorded_after_sql!(all);
const BY_KEY_SQL: &str = by_key_sql!(all);

fn count(row: &Row<'_>, column: usize) -> rusqlite::Result<Option<u64>> {
    if matches!(row.get_ref(column)?, rusqlite::types::ValueRef::Text(_)) {
        let addends = row.get::<_, String>(column)?;
        let mut total = 0_u64;
        for units in addends.split(',') {
            let units = units.parse::<u64>().map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    column,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?;
            let Some(sum) = total.checked_add(units) else {
                return Ok(None);
            };
            total = sum;
        }
        return Ok(Some(total));
    }
    row.get::<_, Option<i64>>(column)?
        .map(|value| {
            u64::try_from(value)
                .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(column, value))
        })
        .transpose()
}

/// Read one step from the columns of `step_columns!`, starting at `at`.
/// `occurred_at_ms` is `None` for an undated step.
fn step_parts(row: &Row<'_>, at: usize) -> rusqlite::Result<(Option<i64>, StepRow)> {
    let occurred_at_ms = row.get::<_, Option<i64>>(at + 2)?;
    Ok((
        occurred_at_ms,
        StepRow {
            cursor: row.get(at)?,
            step_ref: row.get(at + 1)?,
            occurred_at_ms: occurred_at_ms.unwrap_or(0),
            provider: row.get(at + 3)?,
            model: row.get(at + 4)?,
            finish: row.get(at + 5)?,
            context_limit: row.get(at + 6)?,
            input: count(row, at + 7)?,
            cache_read: count(row, at + 8)?,
            cache_write: count(row, at + 9)?,
            output: count(row, at + 10)?,
            reasoning: count(row, at + 11)?,
            request_body_len: count(row, at + 12)?,
            several_turns: row.get(at + 13)?,
        },
    ))
}

fn step_row(row: &Row<'_>) -> rusqlite::Result<StepRow> {
    step_parts(row, 0).map(|(_, step)| step)
}

/// Read one Model Runner attempt from the columns of `step_columns!(attempt)`.
///
/// The output of some recorded calls still includes their reasoning, and a
/// served row adds the reasoning to its output (see [`served_output`]). Take it
/// out by the rule that prices those calls. A stored output smaller than its
/// reasoning contradicts itself and is left out, as it is for calls whose
/// contradiction was already found when they were recorded.
fn attempt_row(row: &Row<'_>) -> rusqlite::Result<StepRow> {
    let mut step = step_row(row)?;
    let source: Option<String> = row.get(14)?;
    let units = |count: Option<u64>| count.and_then(|count| i64::try_from(count).ok());
    if let (Some(source), Some(output)) = (source, units(step.output)) {
        step.output = match effective_output(
            app_sql!(producer ModelRunner),
            step.provider.as_deref(),
            Some(step.occurred_at_ms),
            &source,
            output,
            units(step.reasoning),
        ) {
            EffectiveOutput::AsStored => step.output,
            EffectiveOutput::ReasoningRemoved(rest) => u64::try_from(rest).ok(),
            EffectiveOutput::ReasoningExceedsOutput => None,
        };
    }
    Ok(step)
}

/// The place in a session's timeline after its newest step.
const NEWEST: (i64, i64) = (i64::MAX, i64::MAX);

/// The newest `limit` dated steps of one session, oldest first, with the
/// lead of the first, whether the session ever read from its cache, and how
/// many of its steps are undated.
pub fn load_session(
    conn: &Connection,
    producer: &str,
    session: &str,
    limit: usize,
) -> rusqlite::Result<SessionSteps> {
    load_steps_before(
        conn,
        session_sql(producer),
        producer,
        session,
        limit,
        NEWEST,
    )
}

/// The recent-step cache keeps only the CortexKit window of each session.
pub fn load_cortexkit_session(
    conn: &Connection,
    producer: &str,
    session: &str,
    limit: usize,
) -> rusqlite::Result<SessionSteps> {
    load_steps_before(
        conn,
        managed_session_sql(producer),
        producer,
        session,
        limit,
        NEWEST,
    )
}

/// The steps before `(time, event key)`. The other facts are those of the
/// whole session within the selected origin.
fn load_steps_before(
    conn: &Connection,
    sql: &SessionSql,
    producer: &str,
    session: &str,
    limit: usize,
    (before_ms, before_key): (i64, i64),
) -> rusqlite::Result<SessionSteps> {
    // One step more than asked for tells whether there are earlier ones. Asking
    // separately would pass over the events before a session's first step twice.
    let with_next = i64::try_from(limit).unwrap_or(i64::MAX).saturating_add(1);
    let mut statement = conn.prepare_cached(sql.window)?;
    let mut rows = statement
        .query_map(
            params![session, producer, with_next, before_ms, before_key],
            sql.row,
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let earlier_steps = rows.len() > limit;
    rows.truncate(limit);
    rows.reverse();
    let baseline = match rows.first() {
        Some(first) if earlier_steps => baseline_before(
            conn,
            sql,
            producer,
            session,
            first.occurred_at_ms,
            first.cursor,
        )?,
        _ => None,
    };
    let reads_cache = rows
        .iter()
        .any(|row| row.cache_read.is_some_and(|read| read > 0))
        || reads_cache(conn, sql, producer, session)?;
    Ok(SessionSteps {
        rows,
        lead: Lead {
            earlier_steps,
            baseline: baseline.map(|(_, counts)| counts),
            request_body_len: None,
        },
        reads_cache,
        undated: undated_steps(conn, sql, producer, session)?,
    })
}

/// The lead of `step`, read from the session's earlier dated steps.
fn lead_before(
    conn: &Connection,
    sql: &SessionSql,
    producer: &str,
    session: &str,
    occurred_at_ms: i64,
    cursor: i64,
) -> rusqlite::Result<Lead> {
    let earlier_steps = conn
        .prepare_cached(sql.earlier)?
        .query_row(params![session, producer, occurred_at_ms, cursor], |row| {
            row.get::<_, bool>(0)
        })?;
    if !earlier_steps {
        return Ok(Lead::default());
    }
    let baseline = baseline_before(conn, sql, producer, session, occurred_at_ms, cursor)?;
    Ok(Lead {
        earlier_steps,
        baseline: baseline.map(|(_, counts)| counts),
        request_body_len: None,
    })
}

/// The time and counts of the last recorded step before `(occurred_at_ms, cursor)` that
/// later steps are compared with.
fn baseline_before(
    conn: &Connection,
    sql: &SessionSql,
    producer: &str,
    session: &str,
    occurred_at_ms: i64,
    cursor: i64,
) -> rusqlite::Result<Option<(i64, StepCounts)>> {
    let read = |sql: &str| {
        conn.prepare_cached(sql)?
            .query_row(params![session, producer, occurred_at_ms, cursor], |row| {
                step_row(row).map(|step| (step.occurred_at_ms, step.counts()))
            })
            .optional()
    };
    let Some(last) = read(sql.baseline)? else {
        return Ok(None);
    };
    if last.1.is_baseline() {
        return Ok(Some(last));
    }
    read(sql.prompted_baseline)
}

/// A step of a session that the ledger does not hold (one a runner
/// announced on the bus), with what the verdict rules read from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnrecordedStep {
    pub occurred_at_ms: i64,
    pub counts: StepCounts,
    pub request_body_len: Option<u64>,
}

/// The served values of `row`, a step the ledger does not hold, computed by
/// the same rules as a recorded step of its session: its lead folds the
/// session's recorded steps and the `unrecorded` ones that happened before
/// it, and the session reads its cache when any of them, or `row`, did.
/// A recorded step at the same time as `row` counts as earlier.
pub fn unrecorded_step(
    conn: &Connection,
    producer: &str,
    session: &str,
    row: StepRow,
    unrecorded: &[UnrecordedStep],
) -> rusqlite::Result<CacheStep> {
    let at = row.occurred_at_ms;
    // Only these harnesses have one ledger event per model step. Another
    // producer's events sum several steps (BROCA records a run segment, Goose
    // may record a chat's total), so they are no baseline for a single step: such a
    // session is judged from its announced steps alone.
    // Bus announcements always come from CortexKit. A standalone step in
    // the same chat cannot supply the previous prompt or first cache read.
    let recorded = CACHE_HARNESSES
        .contains(&producer)
        .then(|| managed_session_sql(producer));
    let recorded_latest: Option<i64> = if let Some(sql) = recorded {
        conn.prepare_cached(sql.latest_before)?
            .query_row(params![session, producer, at, i64::MAX], |row| row.get(0))?
    } else {
        None
    };
    let recorded_baseline = match (recorded, recorded_latest) {
        (Some(sql), Some(_)) => baseline_before(conn, sql, producer, session, at, i64::MAX)?,
        _ => None,
    };
    let earlier: Vec<&UnrecordedStep> = unrecorded
        .iter()
        .filter(|step| step.occurred_at_ms < at)
        .collect();
    let latest_unrecorded = earlier.iter().max_by_key(|step| step.occurred_at_ms);
    let unrecorded_baseline = earlier
        .iter()
        .filter(|step| step.counts.is_baseline())
        .max_by_key(|step| step.occurred_at_ms);
    // The later of the two baselines is the session's last cache report; on
    // equal times the recorded one is kept, as recorded steps sort first.
    let baseline = match (recorded_baseline, unrecorded_baseline) {
        (Some((recorded_at, _)), Some(other)) if other.occurred_at_ms > recorded_at => {
            Some(other.counts)
        }
        (Some((_, recorded)), _) => Some(recorded),
        (None, other) => other.map(|other| other.counts),
    };
    // The ledger stores no request body lengths, so the previous step's
    // length is known only when that step is an unrecorded one.
    let request_body_len = latest_unrecorded
        .filter(|other| recorded_latest.is_none_or(|recorded| other.occurred_at_ms > recorded))
        .and_then(|other| other.request_body_len);
    let lead = Lead {
        earlier_steps: recorded_latest.is_some() || !earlier.is_empty(),
        baseline,
        request_body_len,
    };
    let reads_cache = row.cache_read.is_some_and(|read| read > 0)
        || unrecorded
            .iter()
            .any(|step| step.counts.cache_read.is_some_and(|read| read > 0))
        || (recorded.is_some() && session_reads_cache(conn, producer, session, Origin::CortexKit)?);
    let query = StepsQuery {
        producer: producer.to_string(),
        session: session.to_string(),
        origin: Origin::CortexKit,
        limit: 1,
        after_cursor: None,
        before_cursor: None,
    };
    let mut steps = steps_reply(&query, vec![row], lead, reads_cache, 0).steps;
    Ok(steps.pop().expect("one step in, one step out"))
}

fn managed_session_sql(producer: &str) -> &'static SessionSql {
    origin_session_sql(producer, Origin::CortexKit).expect("every harness has CortexKit SQL")
}

/// Whether any dated step of this origin read a positive number of cached tokens.
pub(crate) fn session_reads_cache(
    conn: &Connection,
    producer: &str,
    session: &str,
    origin: Origin,
) -> rusqlite::Result<bool> {
    let Some(sql) = origin_session_sql(producer, origin) else {
        return Ok(false);
    };
    reads_cache(conn, sql, producer, session)
}

fn reads_cache(
    conn: &Connection,
    sql: &SessionSql,
    producer: &str,
    session: &str,
) -> rusqlite::Result<bool> {
    conn.prepare_cached(sql.reads_cache)?
        .query_row(params![session, producer], |row| row.get(0))
}

fn undated_steps(
    conn: &Connection,
    sql: &SessionSql,
    producer: &str,
    session: &str,
) -> rusqlite::Result<u64> {
    let undated: i64 = conn
        .prepare_cached(sql.undated)?
        .query_row(params![session, producer], |row| row.get(0))?;
    Ok(u64::try_from(undated).unwrap_or(0))
}

/// Sessions of the served harnesses (or of one) with a dated step at or
/// after `since_ms`, most recently active first: `(harness, session, last
/// activity)`.
pub fn active_sessions(
    conn: &Connection,
    since_ms: i64,
    producer: Option<&str>,
    limit: usize,
) -> rusqlite::Result<Vec<(String, String, i64)>> {
    active_sessions_for(conn, since_ms, producer, limit, None)
}

/// Like [`active_sessions`], restricted to one recorded origin before limiting.
pub fn active_sessions_by_origin(
    conn: &Connection,
    since_ms: i64,
    producer: Option<&str>,
    limit: usize,
    origin: Origin,
) -> rusqlite::Result<Vec<(String, String, i64)>> {
    active_sessions_for(conn, since_ms, producer, limit, Some(origin))
}

fn active_sessions_for(
    conn: &Connection,
    since_ms: i64,
    producer: Option<&str>,
    limit: usize,
    origin: Option<Origin>,
) -> rusqlite::Result<Vec<(String, String, i64)>> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let mut sessions: Vec<(String, String, i64)> = Vec::new();
    if producer != Some(ANTIGRAVITY) {
        let decode = |row: &Row<'_>| Ok((row.get(0)?, row.get(1)?, row.get(2)?));
        let has_spans: bool = conn.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='step_span')",
        )?.query_row([], |row| row.get(0))?;
        sessions = if has_spans {
            conn.prepare_cached(ACTIVE_FILE_SPANS_SQL)?
                .query_map(
                    params![
                        since_ms,
                        producer,
                        limit,
                        origin.map(|origin| origin == Origin::Unmanaged)
                    ],
                    decode,
                )?
                .collect::<rusqlite::Result<_>>()?
        } else {
            // A historical schema without the span backfill still has the
            // original time-index selector.
            let sql = match origin {
                None => ACTIVE_SESSIONS_SQL,
                Some(Origin::CortexKit) => CORTEXKIT_ACTIVE_SESSIONS_SQL,
                Some(Origin::Unmanaged) => UNMANAGED_ACTIVE_SESSIONS_SQL,
            };
            conn.prepare_cached(sql)?
                .query_map(params![since_ms, producer, limit], decode)?
                .collect::<rusqlite::Result<_>>()?
        };
    }
    if origin != Some(Origin::Unmanaged) && producer.is_none_or(|harness| harness == ANTIGRAVITY) {
        let mut statement = conn.prepare_cached(ACTIVE_PAYER_SESSIONS_SQL)?;
        let rows = statement.query_map(params![since_ms, limit], |row| {
            Ok((ANTIGRAVITY.to_string(), row.get(0)?, row.get(1)?))
        })?;
        for row in rows {
            sessions.push(row?);
        }
        // Each list is limited on its own, so together they hold the newest.
        sessions.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| (&a.0, &a.1).cmp(&(&b.0, &b.1))));
        sessions.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    }
    Ok(sessions)
}

/// Every harness step recorded after `after_event_key`, in key order.
pub fn steps_recorded_after(
    conn: &Connection,
    after_event_key: i64,
) -> rusqlite::Result<Vec<RecordedStep>> {
    recorded_after(conn, RECORDED_AFTER_SQL, after_event_key)
}

/// CortexKit steps committed since the recent-step cache last advanced.
pub fn cortexkit_steps_recorded_after(
    conn: &Connection,
    after_event_key: i64,
) -> rusqlite::Result<Vec<RecordedStep>> {
    recorded_after(conn, recorded_after_sql!(cortexkit), after_event_key)
}

fn recorded_after(
    conn: &Connection,
    sql: &str,
    after_event_key: i64,
) -> rusqlite::Result<Vec<RecordedStep>> {
    let mut statement = conn.prepare_cached(sql)?;
    let steps = statement
        .query_map([after_event_key], recorded_step)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(steps)
}

/// The harness steps with these event keys, in key order. Keys of other
/// producers' events are skipped.
pub fn steps_by_key(conn: &Connection, event_keys: &[i64]) -> rusqlite::Result<Vec<RecordedStep>> {
    recorded_by_key(conn, BY_KEY_SQL, event_keys)
}

/// CortexKit steps whose details may have arrived after their ledger events.
pub fn cortexkit_steps_by_key(
    conn: &Connection,
    event_keys: &[i64],
) -> rusqlite::Result<Vec<RecordedStep>> {
    recorded_by_key(conn, by_key_sql!(cortexkit), event_keys)
}

fn recorded_by_key(
    conn: &Connection,
    sql: &str,
    event_keys: &[i64],
) -> rusqlite::Result<Vec<RecordedStep>> {
    let mut statement = conn.prepare_cached(sql)?;
    let mut steps = Vec::new();
    for key in event_keys {
        if let Some(step) = statement.query_row([key], recorded_step).optional()? {
            steps.push(step);
        }
    }
    Ok(steps)
}

fn recorded_step(row: &Row<'_>) -> rusqlite::Result<RecordedStep> {
    let (occurred_at_ms, step) = step_parts(row, 2)?;
    Ok(RecordedStep {
        producer: served_harness(row.get(0)?),
        session: row.get(1)?,
        step: occurred_at_ms.map(|_| step),
    })
}

/// The durable cursor high water, including cursors retired by retention.
pub fn last_event_key(conn: &Connection) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name='cache_step_sequence'),0)",
        [],
        |row| row.get(0),
    )
}

/// Read the event keys whose late detail has not yet been handled by the feed.
pub fn pending_late_step_details(conn: &Connection) -> rusqlite::Result<Vec<i64>> {
    Ok(late_detail_batch(conn)?.1)
}

pub(crate) fn late_detail_batch(conn: &Connection) -> rusqlite::Result<(Option<i64>, Vec<i64>)> {
    let mut statement = conn.prepare_cached(
        "SELECT pending_id,event_key FROM step_detail_late
         WHERE pending_id>(SELECT late_detail_high_water FROM step_feed_state WHERE id=1)
         ORDER BY pending_id",
    )?;
    let mut rows = statement.query([])?;
    let mut through = None;
    let mut keys = Vec::new();
    while let Some(row) = rows.next()? {
        through = Some(row.get(0)?);
        keys.push(row.get(1)?);
    }
    Ok((through, keys))
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheSessionsRequest {
    /// Steps at or after this time count; defaults to the last 24 hours.
    #[serde(default)]
    pub since_ms: Option<i64>,
    /// One harness producer; defaults to all of them.
    #[serde(default)]
    pub harness: Option<String>,
    #[serde(default)]
    pub origin: Origin,
    #[serde(default)]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheStepsRequest {
    pub harness: String,
    pub session: String,
    #[serde(default)]
    pub origin: Origin,
    #[serde(default)]
    pub limit: Option<u32>,
    /// Only steps of the window with a greater cursor are returned.
    #[serde(default)]
    pub after_cursor: Option<i64>,
    /// The cursor of a dated step of this session. The window is the newest
    /// steps that come before it in time order, instead of the newest of all.
    #[serde(default)]
    pub before_cursor: Option<i64>,
}

/// A `usage.cache.steps` request that passed validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepsQuery {
    /// One of [`CACHE_HARNESSES`] or [`HISTORY_ONLY_HARNESSES`].
    pub producer: String,
    pub session: String,
    pub origin: Origin,
    pub limit: usize,
    pub after_cursor: Option<i64>,
    pub before_cursor: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheRefusal {
    /// The request decoded but a value is invalid (an empty session, a zero
    /// limit, a negative time).
    InvalidRequest(String),
    /// The harness is not one of those the operation serves.
    UnknownHarness {
        harness: String,
        served: Vec<&'static str>,
    },
    /// The limit or the time window is larger than the operation serves.
    RangeTooLarge(String),
}

impl CacheRefusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidRequest(_) => "invalid_request",
            Self::UnknownHarness { .. } => "unknown_harness",
            Self::RangeTooLarge(_) => "range_too_large",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::InvalidRequest(message) | Self::RangeTooLarge(message) => message.clone(),
            Self::UnknownHarness { harness, served } => {
                format!("harness '{harness}' is not one of {}", served.join(", "))
            }
        }
    }
}

#[derive(Debug)]
pub enum CacheError {
    Refused(CacheRefusal),
    Store(rusqlite::Error),
}

impl From<rusqlite::Error> for CacheError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Store(error)
    }
}

impl From<CacheRefusal> for CacheError {
    fn from(refusal: CacheRefusal) -> Self {
        Self::Refused(refusal)
    }
}

fn known_harness(harness: &str, served: Vec<&'static str>) -> Result<(), CacheRefusal> {
    if served.contains(&harness) {
        Ok(())
    } else {
        Err(CacheRefusal::UnknownHarness {
            harness: harness.to_string(),
            served,
        })
    }
}

fn limit(requested: Option<u32>, default: u32, max: u32) -> Result<usize, CacheRefusal> {
    let limit = requested.unwrap_or(default);
    if limit == 0 {
        return Err(CacheRefusal::InvalidRequest(
            "limit must be at least 1".into(),
        ));
    }
    if limit > max {
        return Err(CacheRefusal::RangeTooLarge(format!(
            "limit {limit} is above the maximum of {max}"
        )));
    }
    Ok(usize::try_from(limit).unwrap_or(usize::MAX))
}

impl CacheStepsRequest {
    pub fn validate(self) -> Result<StepsQuery, CacheRefusal> {
        known_harness(
            &self.harness,
            [&CACHE_HARNESSES[..], &HISTORY_ONLY_HARNESSES[..]].concat(),
        )?;
        if self.session.is_empty() {
            return Err(CacheRefusal::InvalidRequest(
                "session must not be empty".into(),
            ));
        }
        if self.after_cursor.is_some() && self.before_cursor.is_some() {
            return Err(CacheRefusal::InvalidRequest(
                "after_cursor and before_cursor cannot be used together".into(),
            ));
        }
        Ok(StepsQuery {
            limit: limit(self.limit, STEPS_DEFAULT_LIMIT, STEPS_MAX_LIMIT)?,
            producer: self.harness,
            session: self.session,
            origin: self.origin,
            after_cursor: self.after_cursor,
            before_cursor: self.before_cursor,
        })
    }
}

/// One step of a `usage.cache.steps` reply. Absent counts and names are
/// omitted, never zero.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CacheStep {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<cortexkit_usage_steps::Cause>,
    #[serde(flatten)]
    pub evidence: crate::rewrite_evidence::Evidence,
    pub cursor: i64,
    pub step_ref: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// The level requested for the step, when it isn't standard.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_tier_applied: Option<String>,
    /// The level the reply was served at, when the harness records it and it
    /// isn't standard.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service_tier_served: Option<String>,
    pub occurred_at_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_read: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<u64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub estimated: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finish: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_limit: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_body_len: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_size: Option<&'static str>,
    pub prompt: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention: Option<f64>,
    pub verdict: Verdict,
    pub prompt_dropped: bool,
}

impl CacheStep {
    pub(crate) fn set_recorded(&mut self, recorded: crate::step_turn::Recorded) {
        self.run_id = recorded.run_id;
        self.service_tier_applied = recorded.service_tier_applied;
        self.service_tier_served = recorded.service_tier_served;
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StepsReply {
    pub harness: String,
    pub session: String,
    pub steps: Vec<CacheStep>,
    /// Whether the session has dated steps older than the window.
    pub earlier_steps: bool,
    /// Steps without a time; they are not placed on the timeline.
    pub undated_steps: u64,
}

/// The reply for a window of a session's steps (oldest first) whose first
/// step has `lead`. Both the memory and the store path build their reply
/// here, from the same rows, so they cannot disagree.
pub fn steps_reply(
    query: &StepsQuery,
    window: Vec<StepRow>,
    lead: Lead,
    reads_cache: bool,
    undated_steps: u64,
) -> StepsReply {
    let mut next_lead = lead;
    let model = CacheModel::of(&query.producer);
    let steps = window
        .into_iter()
        .map(|row| served_step(row, model, reads_cache, &mut next_lead))
        .filter(|row| query.after_cursor.is_none_or(|after| row.cursor > after))
        .collect();
    StepsReply {
        harness: query.producer.clone(),
        session: query.session.clone(),
        steps,
        earlier_steps: lead.earlier_steps,
        undated_steps,
    }
}

fn served_step(row: StepRow, model: CacheModel, reads_cache: bool, lead: &mut Lead) -> CacheStep {
    let counts = row.counts();
    let derived = derive_step(model, reads_cache, lead, &counts);
    let request_size = if derived.prompt_dropped {
        row.request_body_len
            .zip(lead.request_body_len)
            .map(|(current, previous)| {
                if current < previous {
                    "smaller"
                } else {
                    "not_smaller"
                }
            })
    } else {
        None
    };
    lead.advance(&counts);
    lead.request_body_len = row.request_body_len;
    CacheStep {
        cause: None,
        evidence: crate::rewrite_evidence::Evidence::default(),
        cursor: row.cursor,
        step_ref: row.step_ref,
        run_id: None,
        service_tier_applied: None,
        service_tier_served: None,
        occurred_at_ms: row.occurred_at_ms,
        input: row.input,
        cache_read: row.cache_read,
        cache_write: row.cache_write,
        output: served_output(row.output, row.reasoning),
        reasoning: row.reasoning,
        estimated: Vec::new(),
        provider: row.provider,
        model: row.model,
        finish: row.finish,
        context_limit: row.context_limit,
        request_body_len: row.request_body_len,
        request_size,
        prompt: derived.prompt,
        retention: derived.retention,
        verdict: derived.verdict,
        prompt_dropped: derived.prompt_dropped,
    }
}

/// A session that gained or changed steps, and the earliest time among
/// them. The live step feed recomputes the session's served rows from there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangedSession {
    /// The harness the session's steps are served under.
    pub producer: String,
    pub session: String,
    pub origin: Origin,
    pub earliest_ms: i64,
}

/// Dated steps whose cache cursor is in `(?1, ?2]`.
///
/// `CROSS JOIN` makes SQLite drive from the cursor range, a short rowid range
/// read on every fast-lane commit. Left to choose, the planner drove from
/// `usage_event`'s producer index and probed each event's cursor, reading the
/// whole ledger (about 1.3 s per call on a 2.3M-event store).
const DATED_STEPS_BETWEEN_SQL: &str = concat!(
    "SELECT e.producer,e.session,e.occurred_at_ms,e.runner FROM cache_step_sequence s",
    " CROSS JOIN usage_event e ON e.event_key=s.event_key",
    " WHERE s.cursor>?1 AND s.cursor<=?2 AND e.session IS NOT NULL",
    " AND e.occurred_at_ms IS NOT NULL AND ",
    any_step_sql!()
);
const DATED_STEP_BY_KEY_SQL: &str = concat!(
    "SELECT e.producer,e.session,e.occurred_at_ms,e.runner FROM usage_event e WHERE e.event_key=?1",
    " AND e.session IS NOT NULL AND e.occurred_at_ms IS NOT NULL AND ",
    any_step_sql!()
);
/// The Antigravity sessions with a step at or after `?1` that has no recorded
/// row in the live feed. The declared sessions drive the read, so it seeks the
/// recent steps of those sessions and never scans a day of every harness.
const UNFED_PAYER_SESSIONS_SQL: &str = concat!(
    "SELECT DISTINCT q.session FROM thalamus_payer_session q",
    " CROSS JOIN usage_event e ON e.session=q.session AND e.occurred_at_ms>=?1",
    " WHERE q.harness='",
    app_sql!(payer_name Antigravity),
    "' AND ",
    payer_step_sql!("e"),
    " AND NOT EXISTS (SELECT 1 FROM step_feed f WHERE f.harness='",
    app_sql!(cache_name Antigravity),
    "'",
    " AND f.step_ref=e.producer_ref AND f.source='file')"
);

/// The sessions with a dated step whose cache cursor is in `(after,
/// through]`, plus the sessions of the events in `late_keys` (events that
/// gained a `step_detail` row after they were recorded), once per origin with
/// its earliest changed time. Recompute only the part that changed.
pub fn changed_sessions(
    conn: &Connection,
    after: i64,
    through: i64,
    late_keys: &[i64],
) -> rusqlite::Result<Vec<ChangedSession>> {
    let mut earliest = std::collections::BTreeMap::new();
    let mut note = |row: &Row<'_>| -> rusqlite::Result<()> {
        let producer: String = row.get(0)?;
        let session: String = row.get(1)?;
        let at: i64 = row.get(2)?;
        let runner: Option<String> = row.get(3)?;
        let origin = usage_origin::classify(&producer, runner.as_deref());
        earliest
            .entry((served_harness(producer), session, origin))
            .and_modify(|earliest: &mut i64| *earliest = (*earliest).min(at))
            .or_insert(at);
        Ok(())
    };
    if through > after {
        let mut statement = conn.prepare_cached(DATED_STEPS_BETWEEN_SQL)?;
        let mut rows = statement.query(params![after, through])?;
        while let Some(row) = rows.next()? {
            note(row)?;
        }
    }
    let mut statement = conn.prepare_cached(DATED_STEP_BY_KEY_SQL)?;
    for key in late_keys {
        statement.query_row([key], &mut note).optional()?;
    }
    Ok(earliest
        .into_iter()
        .map(
            |((producer, session, origin), earliest_ms)| ChangedSession {
                producer,
                session,
                origin,
                earliest_ms,
            },
        )
        .collect())
}

/// The sessions whose recent steps the live feed has never served, as
/// `(harness, session)`. The feed appends a step once, when its cursor is new,
/// so Antigravity calls recorded before their steps were served are behind it.
pub(crate) fn sessions_missing_from_feed(
    conn: &Connection,
    since_ms: i64,
) -> rusqlite::Result<Vec<(&'static str, String)>> {
    conn.prepare_cached(UNFED_PAYER_SESSIONS_SQL)?
        .query_map([since_ms], |row| Ok((ANTIGRAVITY, row.get(0)?)))?
        .collect()
}

/// Whether a dated step of the session recorded at or before cache cursor
/// `through` read a positive number of cached tokens. When this is false
/// but the whole session now reads its cache, every earlier `unknown`
/// verdict of a prefix-cache session can change.
pub fn session_read_cache_through(
    conn: &Connection,
    producer: &str,
    session: &str,
    origin: Origin,
    through: i64,
) -> rusqlite::Result<bool> {
    let Some(sql) = origin_session_sql(producer, origin) else {
        return Ok(false);
    };
    conn.prepare_cached(sql.read_cache_through)?
        .query_row(params![session, producer, through], |row| row.get(0))
}

/// Visit the dated steps at or after `since_ms` in order without buffering a
/// session's history. Carrying the previous cache report and whether an earlier
/// step exists preserves the verdicts served by `usage.cache.steps`.
pub(crate) fn visit_session_steps_since(
    conn: &Connection,
    producer: &str,
    session: &str,
    origin: Origin,
    since_ms: i64,
    mut visit: impl FnMut(CacheStep) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let Some(sql) = origin_session_sql(producer, origin) else {
        return Ok(());
    };
    let mut statement = conn.prepare_cached(sql.since)?;
    let mut rows = statement.query_map(params![session, producer, since_ms], sql.row)?;
    let Some(first) = rows.next().transpose()? else {
        return Ok(());
    };
    let mut lead = lead_before(
        conn,
        sql,
        producer,
        session,
        first.occurred_at_ms,
        first.cursor,
    )?;
    let reads_cache = reads_cache(conn, sql, producer, session)?;
    let model = CacheModel::of(producer);
    for row in std::iter::once(Ok(first)).chain(rows) {
        #[cfg(test)]
        tests::note_step_batch(1);
        visit(served_step(row?, model, reads_cache, &mut lead))?;
    }
    Ok(())
}

/// The `output` a served row reports. The fleet reports reasoning as a
/// breakdown inside output, while the ledger stores the two disjoint (see
/// `StepRow::output`), so a served row adds them back together. Without a
/// stored output the row has none: a count is never made up from reasoning
/// alone.
pub fn served_output(output: Option<u64>, reasoning: Option<u64>) -> Option<u64> {
    output.map(|output| output.saturating_add(reasoning.unwrap_or(0)))
}

// The page's durable cursor identifies the exact call, even when two events
// share a harness step reference. Keep the page as the outer loop so each
// lookup starts with the cursor, not the history of estimated measurements.
const STEP_ESTIMATES_SQL: &str = "SELECT p.key,x.role,x.unit FROM json_each(?1) p
     CROSS JOIN cache_step_sequence s ON s.cursor=p.value
     CROSS JOIN measurement_estimate x ON x.event_key=s.event_key
     CROSS JOIN measurement m ON (m.event_key,m.role,m.unit)=(x.event_key,x.role,x.unit)
     WHERE m.quantity_exponent=0";

fn estimated_row_names(measurements: &[(String, String)]) -> Vec<String> {
    // Both lifetime measurements contribute to the cache_write total. Use the
    // live feed's translation for the wire names, in counter order.
    const COUNTERS: [(&str, &[&str], &str); 7] = [
        ("input", &["token"], "input_tokens"),
        ("cache_read", &["token"], "cached_input_tokens"),
        (
            "cache_write",
            &["token", "token_cache_5m", "token_cache_1h"],
            "cache_write_tokens",
        ),
        ("cache_write", &["token_cache_5m"], "cache_write_5m_tokens"),
        ("cache_write", &["token_cache_1h"], "cache_write_1h_tokens"),
        ("output", &["token"], "output_tokens"),
        ("reasoning", &["token"], "reasoning_tokens"),
    ];
    let estimated = COUNTERS
        .iter()
        .filter(|(role, units, _)| {
            measurements
                .iter()
                .any(|(r, u)| r == role && units.contains(&u.as_str()))
        })
        .map(|&(_, _, name)| name.to_owned())
        .collect::<Vec<_>>();
    cortexkit_usage_steps::live_row_estimated(&estimated)
}

pub(crate) fn hydrate_step_estimates(
    conn: &Connection,
    steps: &mut [CacheStep],
) -> rusqlite::Result<()> {
    if steps.is_empty() {
        return Ok(());
    }
    let cursors = steps.iter().map(|step| step.cursor).collect::<Vec<_>>();
    let cursors = serde_json::to_string(&cursors)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let mut statement = conn.prepare_cached(STEP_ESTIMATES_SQL)?;
    let mut rows = statement.query([cursors])?;
    let mut measurements = vec![Vec::new(); steps.len()];
    while let Some(row) = rows.next()? {
        let index: usize = crate::store::read_sql_integer(row, 0)?;
        measurements[index].push((row.get(1)?, row.get(2)?));
    }
    for (step, measurements) in steps.iter_mut().zip(measurements) {
        if measurements.is_empty() {
            continue;
        }
        // History serves the combined cache_write, not lifetime-specific counters.
        step.estimated = estimated_row_names(&measurements)
            .into_iter()
            .filter(|name| match name.as_str() {
                "input" => step.input.is_some(),
                "cache_read" => step.cache_read.is_some(),
                "cache_write" => step.cache_write.is_some(),
                "output" => step.output.is_some(),
                "reasoning" => step.reasoning.is_some(),
                _ => false,
            })
            .collect();
    }
    Ok(())
}

fn hydrate_recorded(
    conn: &Connection,
    harness: &str,
    steps: &mut [CacheStep],
) -> rusqlite::Result<()> {
    let recorded = if harness == MODEL_RUNNER {
        crate::step_turn::for_model_runner
    } else {
        crate::step_turn::for_cursor
    };
    for step in steps.iter_mut() {
        step.set_recorded(recorded(conn, step.cursor)?);
    }
    Ok(())
}

/// Attach facts, estimate marks, turn links and service levels to the final page, whether its
/// counters came from the recent window in memory or the stored session.
pub fn hydrate_steps(
    conn: &Connection,
    harness: &str,
    steps: &mut [CacheStep],
    now_ms: i64,
) -> rusqlite::Result<()> {
    hydrate_recorded(conn, harness, steps)?;
    crate::rewrite_evidence::hydrate_cache_steps(conn, harness, steps, now_ms)?;
    hydrate_step_estimates(conn, steps)
}

/// `usage.cache.steps` answered from the store.
pub fn steps_from_store(conn: &Connection, query: &StepsQuery) -> Result<StepsReply, CacheError> {
    let mut reply = steps_window_from_store(conn, query)?;
    hydrate_steps(
        conn,
        &query.producer,
        &mut reply.steps,
        chrono::Utc::now().timestamp_millis(),
    )?;
    Ok(reply)
}

fn steps_window_from_store(
    conn: &Connection,
    query: &StepsQuery,
) -> Result<StepsReply, CacheError> {
    let (producer, session) = (query.producer.as_str(), query.session.as_str());
    let sql = origin_session_sql(producer, query.origin);
    let before = match query.before_cursor {
        None => NEWEST,
        Some(cursor) => {
            let place = match sql {
                Some(sql) => conn
                    .prepare_cached(sql.dated_step)?
                    .query_row(params![session, producer, cursor], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })
                    .optional()?,
                None => None,
            };
            place.ok_or_else(|| {
                CacheRefusal::InvalidRequest(format!(
                    "before_cursor {cursor} is not a step with a time in this session"
                ))
            })?
        }
    };
    let Some(sql) = sql else {
        return Ok(steps_reply(query, Vec::new(), Lead::default(), false, 0));
    };
    let loaded = load_steps_before(conn, sql, producer, session, query.limit, before)?;
    Ok(steps_reply(
        query,
        loaded.rows,
        loaded.lead,
        loaded.reads_cache,
        loaded.undated,
    ))
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct CacheSession {
    pub harness: String,
    pub session: String,
    /// The project root of the newest step in the window that names one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_root: Option<String>,
    /// Dated steps in the window.
    pub steps: u64,
    /// Cached tokens over all prompt tokens (read, write and uncached input)
    /// of the window's steps that report their cache; omitted when none do.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hit_ratio: Option<f64>,
    /// Window steps whose verdict is `bust` or `full_bust`.
    pub busts: u64,
    pub last_activity_ms: i64,
    /// The newest positive context limit among the window's steps.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_limit: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SessionsReply {
    pub since_ms: i64,
    pub sessions: Vec<CacheSession>,
}

/// `usage.cache.sessions`: sessions with a step at or after `since_ms`,
/// most recently active first.
pub fn cache_sessions(
    conn: &Connection,
    request: CacheSessionsRequest,
    now_ms: i64,
) -> Result<SessionsReply, CacheError> {
    if let Some(harness) = &request.harness {
        known_harness(harness, CACHE_HARNESSES.to_vec())?;
    }
    let limit = limit(request.limit, SESSIONS_DEFAULT_LIMIT, SESSIONS_MAX_LIMIT)?;
    let since_ms = request
        .since_ms
        .unwrap_or_else(|| now_ms.saturating_sub(RECENT_WINDOW_MS));
    if since_ms < 0 {
        return Err(CacheRefusal::InvalidRequest("since_ms must not be negative".into()).into());
    }
    if since_ms < now_ms.saturating_sub(SESSIONS_MAX_WINDOW_MS) {
        return Err(CacheRefusal::RangeTooLarge(format!(
            "since_ms reaches more than {} days back",
            SESSIONS_MAX_WINDOW_MS / RECENT_WINDOW_MS
        ))
        .into());
    }
    let mut sessions = Vec::new();
    for (producer, session, last_activity_ms) in active_sessions_by_origin(
        conn,
        since_ms,
        request.harness.as_deref(),
        limit,
        request.origin,
    )? {
        sessions.push(session_summary(
            conn,
            origin_session_sql(&producer, request.origin).expect("active session matches origin"),
            producer,
            session,
            since_ms,
            last_activity_ms,
        )?);
    }
    Ok(SessionsReply { since_ms, sessions })
}

fn session_summary(
    conn: &Connection,
    sql: &SessionSql,
    producer: String,
    session: String,
    since_ms: i64,
    last_activity_ms: i64,
) -> rusqlite::Result<CacheSession> {
    let model = CacheModel::of(&producer);
    let reads_cache = reads_cache(conn, sql, &producer, &session)?;
    let mut statement = conn.prepare_cached(sql.summary)?;
    let mut rows = statement.query(params![session, producer, since_ms])?;
    let mut lead = Lead::default();
    let (mut steps, mut busts, mut read, mut prompt) = (0_u64, 0_u64, 0_u64, 0_u64);
    let mut context_limit = None;
    while let Some(row) = rows.next()? {
        #[cfg(test)]
        tests::note_step_batch(1);
        if steps == 0 {
            lead = lead_before(conn, sql, &producer, &session, row.get(1)?, row.get(0)?)?;
        }
        steps = steps.saturating_add(1);
        if let Some(limit) = row.get::<_, Option<i64>>(2)?.filter(|&limit| limit > 0) {
            context_limit = Some(limit);
        }
        let counts = StepCounts {
            input: count(row, 3)?,
            cache_read: count(row, 4)?,
            cache_write: count(row, 5)?,
            several_turns: row.get(6)?,
        };
        let verdict = derive_step(model, reads_cache, &lead, &counts).verdict;
        if matches!(verdict, Verdict::Bust | Verdict::FullBust) {
            busts = busts.saturating_add(1);
        }
        if let Some(cache_read) = counts.cache_read {
            read = read.saturating_add(cache_read);
            prompt = prompt.saturating_add(counts.prompt());
        }
        lead.advance(&counts);
    }
    #[allow(clippy::cast_precision_loss)] // A ratio of token counts; rounding is harmless.
    let hit_ratio = (prompt > 0).then_some(read as f64 / prompt as f64);
    let project_root = conn
        .prepare_cached(sql.project_root)?
        .query_row(params![session, producer, since_ms], |row| row.get(0))
        .optional()?;
    Ok(CacheSession {
        project_root,
        steps,
        hit_ratio,
        busts,
        last_activity_ms,
        context_limit,
        harness: producer,
        session,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fact::ChargeBasis;
    use crate::ingest::{
        record_event_in_tx, DeliveryPath, EventRecordRequest, MeasurementInput, StepDetail,
    };
    use crate::store::{initialize_connection, MIGRATIONS};
    use crate::test_support::conn;

    const OPENCODE: &str = "opencode";
    const CLAUDE_CODE: &str = crate::claude_part::PRODUCER;
    const KIMI: &str = "kimi";
    const OMP: &str = "omp";
    const PI: &str = "pi";

    thread_local! {
        /// Whether this thread's cache-read projection reads run the ledger
        /// walks they replaced instead. See `session_sql`.
        pub(super) static LEDGER_WALK: std::cell::Cell<bool> =
            const { std::cell::Cell::new(false) };
    }

    /// The reads the cache-read projection replaced, as they were. Each walks
    /// the session's history in the ledger; the differential tests use them
    /// as the reference answers.
    macro_rules! walk_baseline_sql {
        ($steps:ident, $origin:ident, $($filter:tt)*) => {
            concat!(
                "SELECT ",
                step_columns!($steps),
                " WHERE e.session=?1 AND ",
                step_of_sql!($steps),
                file_origin_sql!($origin, "e"),
                " AND e.occurred_at_ms IS NOT NULL AND (e.occurred_at_ms,s.cursor)<(?3,?4)",
                " AND EXISTS (SELECT 1 FROM measurement m WHERE m.event_key=e.event_key",
                " AND m.role='cache_read' AND m.unit IN ",
                cache_token_units_sql!(),
                " AND m.quantity_exponent=0)",
                $($filter)*,
                " ORDER BY e.occurred_at_ms DESC, e.event_key DESC LIMIT 1"
            )
        };
    }
    macro_rules! walk_reads_cache_sql {
        ($steps:ident, $origin:ident, $range:literal) => {
            concat!(
                "SELECT EXISTS (SELECT 1 FROM usage_event e",
                " JOIN cache_step_sequence s ON s.event_key=e.event_key",
                " JOIN measurement m ON m.event_key=e.event_key",
                " WHERE e.session=?1 AND ",
                step_of_sql!($steps),
                file_origin_sql!($origin, "e"),
                " AND e.occurred_at_ms IS NOT NULL",
                $range,
                " AND m.role='cache_read' AND m.unit IN ",
                cache_token_units_sql!(),
                " AND m.quantity_exponent=0 AND m.quantity_units>0)"
            )
        };
    }
    macro_rules! walk_sql {
        ($steps:ident, $others:ident) => {
            walk_sql!($steps, $others, all)
        };
        ($steps:ident, $others:ident, $origin:ident) => {
            SessionSql {
                baseline: walk_baseline_sql!($steps, $origin, ""),
                prompted_baseline: walk_baseline_sql!($steps, $origin, has_prompt!("e.event_key")),
                reads_cache: walk_reads_cache_sql!($steps, $origin, ""),
                read_cache_through: walk_reads_cache_sql!($steps, $origin, " AND s.cursor<=?3"),
                ..$others
            }
        };
    }
    pub(super) const PRODUCER_WALK_SQL: SessionSql = walk_sql!(producer, PRODUCER_SQL);
    pub(super) const SIDE_CALLS_WALK_SQL: SessionSql = walk_sql!(side_calls, SIDE_CALLS_SQL);
    pub(super) const PAYER_WALK_SQL: SessionSql = walk_sql!(payer, PAYER_SQL);
    pub(super) const ATTEMPT_WALK_SQL: SessionSql = walk_sql!(attempt, ATTEMPT_SQL);
    pub(super) const CORTEXKIT_PRODUCER_WALK_SQL: SessionSql =
        walk_sql!(producer, CORTEXKIT_PRODUCER_SQL, cortexkit);
    pub(super) const CORTEXKIT_SIDE_CALLS_WALK_SQL: SessionSql =
        walk_sql!(side_calls, CORTEXKIT_SIDE_CALLS_SQL, cortexkit);
    pub(super) const UNMANAGED_PRODUCER_WALK_SQL: SessionSql =
        walk_sql!(producer, UNMANAGED_PRODUCER_SQL, unmanaged);
    pub(super) const UNMANAGED_SIDE_CALLS_WALK_SQL: SessionSql =
        walk_sql!(side_calls, UNMANAGED_SIDE_CALLS_SQL, unmanaged);

    mod history;
    mod origin;
    mod session_discovery;

    /// Run `work` with this thread's projection reads switched to the ledger
    /// walks.
    fn walking<T>(work: impl FnOnce() -> T) -> T {
        LEDGER_WALK.with(|walk| walk.set(true));
        let result = work();
        LEDGER_WALK.with(|walk| walk.set(false));
        result
    }

    /// The changed-session read runs after every commit, so it must read only
    /// the new cursor range, never the ledger.
    #[test]
    fn changed_sessions_reads_only_the_new_cursor_range() {
        let conn = conn();
        let plan = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {DATED_STEPS_BETWEEN_SQL}"))
            .unwrap()
            .query_map(params![0, 10], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(
            plan.first()
                .is_some_and(|line| line.starts_with("SEARCH s USING INTEGER PRIMARY KEY")),
            "the cursor range must drive the read: {plan:?}"
        );
        assert!(
            plan.iter()
                .all(|line| !line.contains("SCAN") && !line.contains("USING INDEX usage_event")),
            "the read must not walk usage_event: {plan:?}"
        );
    }

    fn counts(input: Option<u64>, read: Option<u64>, write: Option<u64>) -> StepCounts {
        StepCounts {
            input,
            cache_read: read,
            cache_write: write,
            several_turns: false,
        }
    }

    /// `(verdict, retention to four places, prompt_dropped)` of each step.
    fn run(
        model: CacheModel,
        reads_cache: bool,
        steps: &[StepCounts],
    ) -> Vec<(Verdict, Option<String>, bool)> {
        derive(model, reads_cache, Lead::default(), steps)
            .into_iter()
            .map(|derived| {
                (
                    derived.verdict,
                    derived.retention.map(|retention| format!("{retention:.4}")),
                    derived.prompt_dropped,
                )
            })
            .collect()
    }

    /// The verdict of the second step after `previous`, in a session that
    /// reads its cache.
    fn after(previous: StepCounts, current: StepCounts) -> (Verdict, Option<String>, bool) {
        run(CacheModel::Explicit, true, &[previous, current])[1].clone()
    }

    fn r(value: &str) -> Option<String> {
        Some(value.to_string())
    }

    /// Every rule of the dashboard's prefix-cache verdict, at its edges.
    #[test]
    fn prefix_cache_verdicts_cover_every_band_and_edge() {
        use Verdict::*;
        // Expected read after a step with read 1,000 and no write or input:
        // exactly 1,000.
        let warm = counts(Some(0), Some(1_000), Some(0));
        let table = [
            (
                counts(Some(0), Some(950), None),
                (Stable, r("0.9500"), false),
            ),
            (
                counts(Some(0), Some(949), None),
                (Warning, r("0.9490"), false),
            ),
            (
                counts(Some(0), Some(800), None),
                (Warning, r("0.8000"), false),
            ),
            (counts(Some(0), Some(799), None), (Bust, r("0.7990"), false)),
            (
                counts(Some(5), Some(0), None),
                (FullBust, r("0.0000"), false),
            ),
            (
                counts(Some(0), Some(1_100), None),
                (Stable, r("1.1000"), false),
            ),
            (counts(Some(3), None, Some(9)), (Unknown, None, false)),
        ];
        for (current, expected) in table {
            assert_eq!(after(warm, current), expected, "{current:?}");
        }

        // Growth is the previous cache write when it is positive...
        let wrote = counts(Some(500), Some(1_000), Some(200));
        assert_eq!(after(wrote, counts(Some(0), Some(1_200), None)).0, Stable);
        assert_eq!(
            after(wrote, counts(Some(0), Some(1_000), None)),
            (Warning, r("0.8333"), false)
        );
        // ...and otherwise the previous uncached input.
        for write in [Some(0), None] {
            let uncached = counts(Some(500), Some(1_000), write);
            assert_eq!(
                after(uncached, counts(Some(0), Some(1_000), None)),
                (Bust, r("0.6667"), false)
            );
        }

        // A previous read of zero is no baseline: stable, without a ratio.
        assert_eq!(
            after(
                counts(Some(9), Some(0), Some(50)),
                counts(Some(0), Some(0), None)
            ),
            (Stable, None, false)
        );
        // The first step of the session is a cold start.
        assert_eq!(
            run(CacheModel::Explicit, true, &[counts(None, Some(10), None)]),
            [(ColdStart, None, false)]
        );
        // A step without a cache report is unknown and is no baseline: the
        // step after it is compared with the last step that reported.
        assert_eq!(
            run(
                CacheModel::Explicit,
                true,
                &[
                    counts(Some(1), Some(1_000), Some(0)),
                    counts(Some(1), None, None),
                    counts(Some(1), Some(0), None),
                ]
            ),
            [
                (ColdStart, None, false),
                (Unknown, None, false),
                (FullBust, r("0.0000"), false)
            ]
        );
        // Only unknown steps before: no baseline, so stable.
        assert_eq!(
            run(
                CacheModel::Explicit,
                true,
                &[counts(Some(1), None, None), counts(Some(1), Some(7), None)]
            ),
            [(Unknown, None, false), (Stable, None, false)]
        );
        // A session that never read from its cache does not expose it.
        assert_eq!(
            run(
                CacheModel::Explicit,
                false,
                &[
                    counts(Some(9), Some(0), None),
                    counts(Some(9), Some(0), None)
                ]
            ),
            [(Unknown, None, false), (Unknown, None, false)]
        );
    }

    /// The counts of a step of several turns add up what each turn read, so the
    /// next step is not measured against them, neither its cache nor its prompt.
    #[test]
    fn a_step_of_several_turns_is_no_measure_for_the_next_one() {
        use Verdict::*;
        let turns = |input, read, write| StepCounts {
            several_turns: true,
            ..counts(Some(input), Some(read), Some(write))
        };
        let advised = turns(3, 140_030, 11_142);
        let next = counts(Some(1), Some(76_767), Some(1_500));
        assert_eq!(after(advised, next), (Stable, None, false));
        // The same counts from one turn are a loss.
        let single = StepCounts {
            several_turns: false,
            ..advised
        };
        assert_eq!(after(single, next), (Bust, r("0.5078"), true));
        assert_eq!(
            after(advised, counts(Some(90_000), Some(0), None)),
            (FullBust, r("0.0000"), false)
        );
        // It read nothing itself, so there was no cache to lose.
        assert_eq!(
            after(turns(3, 0, 11_142), counts(Some(1), Some(0), None)),
            (Stable, None, false)
        );
        // It is measured itself, but can't have kept more than all of the cache.
        let warm = counts(Some(0), Some(60_000), Some(3_000));
        assert_eq!(after(warm, advised), (Stable, r("1.0000"), false));
        assert_eq!(
            after(warm, turns(0, 50_400, 0)),
            (Warning, r("0.8000"), false)
        );
        // Only the step right after it is spared.
        let steps = [warm, advised, next, counts(Some(0), Some(39_134), None)];
        let verdicts = run(CacheModel::Explicit, true, &steps);
        assert_eq!(verdicts[3], (Bust, r("0.5000"), true));
    }

    /// A drop is a prompt at least 15,000 tokens smaller than the previous
    /// cache-reporting step's, whatever the step's own verdict.
    #[test]
    fn a_prompt_drop_is_at_least_fifteen_thousand_tokens() {
        let previous = counts(Some(5_000), Some(15_000), Some(0));
        assert!(
            after(previous, counts(Some(5_000), Some(0), None)).2,
            "exactly 15,000"
        );
        assert!(
            !after(previous, counts(Some(5_001), Some(0), None)).2,
            "14,999"
        );
        assert!(
            after(previous, counts(Some(4_000), None, None)).2,
            "an unknown step drops too"
        );
        assert!(
            !run(
                CacheModel::Explicit,
                true,
                &[counts(Some(1), Some(1), None)]
            )[0]
            .2,
            "the first step has nothing to drop from"
        );
    }

    /// A failed or cancelled request has an empty prompt, with absent counts
    /// or reported zeros. It is no dropped prompt, and the step after it is
    /// compared with the last answered one.
    #[test]
    fn an_empty_prompt_neither_drops_nor_becomes_the_baseline() {
        use Verdict::*;
        let warm = counts(Some(1_000), Some(40_000), None);
        for failed in [
            counts(None, None, None),
            counts(Some(0), Some(0), Some(0)),
            counts(None, Some(0), None),
        ] {
            let derived = run(
                CacheModel::Explicit,
                true,
                &[warm, failed, counts(Some(500), Some(10_000), None)],
            );
            assert!(!derived[1].2, "{failed:?} is no drop: {derived:?}");
            assert_eq!(
                derived[2],
                (Bust, r("0.2439"), true),
                "compared with the step before {failed:?}"
            );
        }

        // The same from the store, for a window that starts after the failed
        // step and for a step a runner announced.
        let mut conn = conn();
        for (session, failed) in [
            ("absent", counts(None, None, None)),
            ("zero", counts(Some(0), Some(0), Some(0))),
        ] {
            record(
                &mut conn,
                &[
                    step("pi", session, 0, Some(10), warm),
                    step("pi", session, 1, Some(20), failed),
                    step("pi", session, 2, Some(30), failed),
                    step(
                        "pi",
                        session,
                        3,
                        Some(40),
                        counts(Some(500), Some(10_000), None),
                    ),
                ],
            );
            let all = steps_from_store(&conn, &query("pi", session, 10, None)).unwrap();
            assert!(all.steps[..3].iter().all(|step| !step.prompt_dropped));
            assert_eq!(all.steps[3].verdict, Bust, "{session}");
            assert!(all.steps[3].prompt_dropped, "{session}");
            let last = steps_from_store(&conn, &query("pi", session, 1, None)).unwrap();
            assert_eq!(last.steps[0], all.steps[3], "{session}");
            let announced = StepRow {
                cursor: 0,
                step_ref: "announced".into(),
                occurred_at_ms: 35,
                input: Some(500),
                cache_read: Some(10_000),
                cache_write: None,
                output: None,
                reasoning: None,
                provider: None,
                model: None,
                finish: None,
                context_limit: None,
                request_body_len: None,
                several_turns: false,
            };
            let live = unrecorded_step(&conn, "pi", session, announced, &[]).unwrap();
            assert_eq!(live.verdict, Bust, "{session}");
            assert!(live.prompt_dropped, "{session}");
        }
    }

    /// Codex: retention is the cached share of the step's own prompt.
    #[test]
    fn implicit_cache_verdicts_use_the_steps_own_prompt() {
        use Verdict::*;
        let steps = [
            counts(Some(100), Some(0), None),
            counts(Some(5), Some(95), None),
            counts(Some(20), Some(80), None),
            counts(Some(21), Some(79), None),
            counts(Some(10), Some(0), None),
            counts(Some(0), Some(0), None),
            counts(Some(10), None, None),
            counts(None, Some(10), None),
        ];
        // A session that never read from its cache is still judged.
        assert_eq!(
            run(CacheModel::Implicit, false, &steps),
            [
                (ColdStart, None, false),
                (Stable, r("0.9500"), false),
                (Warning, r("0.8000"), false),
                (Bust, r("0.7900"), false),
                (FullBust, r("0.0000"), false),
                (Unknown, None, false),
                (Unknown, None, false),
                (Stable, r("1.0000"), false),
            ]
        );
    }

    /// Newer versions of Codex report the tokens written to the cache. They are
    /// a part of the prompt that wasn't read from it.
    #[test]
    fn implicit_cache_verdicts_count_written_tokens_as_not_read() {
        use Verdict::*;
        let steps = [
            counts(Some(5_000), Some(95_000), None),
            counts(Some(0), Some(10_000), Some(90_000)),
            counts(Some(0), Some(0), Some(100_000)),
            counts(Some(1_000), Some(97_000), Some(2_000)),
        ];
        assert_eq!(
            run(CacheModel::Implicit, true, &steps),
            [
                (ColdStart, None, false),
                (Bust, r("0.1000"), false),
                (FullBust, r("0.0000"), false),
                (Stable, r("0.9700"), false),
            ]
        );
    }

    /// A long session with every kind of step.
    fn varied_steps(count: u64) -> Vec<StepCounts> {
        (0..count)
            .map(|index| {
                let read = match index % 11 {
                    3 => None,
                    7 => Some(0),
                    _ => Some(20_000 + (index * 7_919) % 40_000),
                };
                counts(
                    (index % 13 != 5).then_some((index * 37) % 900),
                    read,
                    Some(if index % 4 == 0 { 300 } else { 0 }),
                )
            })
            .collect()
    }

    /// The values of a step do not depend on where a window starts: the last
    /// 500 of 1,000 steps derive the same alone (with their lead) as within
    /// all 1,000.
    #[test]
    fn derived_values_do_not_depend_on_the_window() {
        let steps = varied_steps(1_000);
        for model in [CacheModel::Explicit, CacheModel::Implicit] {
            let whole = derive(model, true, Lead::default(), &steps);
            let mut lead = Lead::default();
            for step in &steps[..500] {
                lead.advance(step);
            }
            assert_eq!(derive(model, true, lead, &steps[500..]), whole[500..]);
            let verdicts = whole
                .iter()
                .map(|d| d.verdict)
                .collect::<std::collections::BTreeSet<_>>();
            assert!(
                verdicts.len() >= 4,
                "the fixture exercises several verdicts: {verdicts:?}"
            );
        }
    }

    #[test]
    fn the_sql_harness_list_excludes_broca_session_spend() {
        assert!(!CACHE_HARNESSES.contains(&"broca"));
        let producers = CACHE_HARNESSES
            .into_iter()
            .filter(|harness| step_producer(harness) == *harness)
            .collect::<Vec<_>>();
        assert_eq!(producers.len() + 1, CACHE_HARNESSES.len());
        assert_eq!(format!("('{}')", producers.join("','")), harnesses_sql!());
        for producer in producers {
            assert_eq!(usage_origin::classify(producer, None), Origin::Unmanaged);
        }
        assert_eq!(
            usage_origin::classify(PAYER_PRODUCER, None),
            Origin::CortexKit
        );
    }

    #[test]
    fn cache_app_live_and_history_names_keep_their_order_and_namespace() {
        let live = [
            "antigravity",
            "claude-code",
            "codex",
            "gemini",
            "kimi",
            "omp",
            "opencode",
            "pi",
        ];
        assert_eq!(CACHE_HARNESSES, live);
        assert_eq!(HISTORY_ONLY_HARNESSES, ["broca"]);
        let history: Vec<&str> = live.into_iter().chain(["broca"]).collect();
        let conn = conn();
        for harness in history.iter().copied().chain([
            "goose",
            "opencode-v2",
            "opencode2",
            "thalamus-harness",
            "unknown-app",
        ]) {
            let steps: CacheStepsRequest = serde_json::from_value(serde_json::json!({
                "harness": harness, "session": "chat"
            }))
            .unwrap();
            match steps.validate() {
                Ok(query) => {
                    assert!(history.contains(&harness));
                    assert_eq!(query.producer, harness);
                }
                Err(CacheRefusal::UnknownHarness {
                    harness: refused,
                    served,
                }) => {
                    assert!(!history.contains(&harness));
                    assert_eq!(refused, harness);
                    assert_eq!(served, history);
                }
                Err(other) => panic!("{harness}: {other:?}"),
            }
            match cache_sessions(
                &conn,
                CacheSessionsRequest {
                    harness: Some(harness.into()),
                    since_ms: Some(0),
                    limit: None,
                    origin: Origin::CortexKit,
                },
                1_000,
            ) {
                Ok(reply) => {
                    assert!(live.contains(&harness));
                    assert!(reply.sessions.is_empty());
                }
                Err(CacheError::Refused(CacheRefusal::UnknownHarness {
                    harness: refused,
                    served,
                })) => {
                    assert!(!live.contains(&harness));
                    assert_eq!(refused, harness);
                    assert_eq!(served, live);
                }
                Err(other) => panic!("{harness}: {other:?}"),
            }
        }

        let v115 = crate::store::migration_parts(115).1.statements;
        let expected = "('claude-code','codex','gemini','kimi','omp','opencode','pi')";
        for prefix in ["AND producer IN ", "AND NEW.producer IN "] {
            assert!(v115.split_once(prefix).unwrap().1.starts_with(expected));
        }
        assert_eq!(harnesses_sql!(), expected);
    }

    #[test]
    fn cache_app_timeline_and_history_keep_the_same_steps_in_a_mixed_chat() {
        let mut conn = conn();
        let session = "one-chat";
        let counts = counts(Some(100), Some(1_000), None);
        let mut fixture = Vec::new();
        let mut expected = Vec::new();
        for (producer, live) in [
            ("claude-code", true),
            ("codex", true),
            ("opencode", true),
            ("pi", true),
            ("gemini", true),
            ("goose", false),
            ("omp", true),
            ("kimi", true),
            ("opencode-v2", false),
            ("broca", false),
            ("thalamus-harness", false),
            ("antigravity-unknown-producer", false),
        ] {
            for runner in [None, Some("thalamus")] {
                for (prefix, owner) in [
                    ("chat:", None),
                    ("compaction:", Some("opencode")),
                    ("pi:operation:", Some("pi")),
                    ("omp:operation:", Some("omp")),
                    ("kimi:operation:", Some("kimi")),
                    ("req:advisor:", Some("claude-code")),
                    ("req:compaction:", Some("claude-code")),
                ] {
                    let index = i64::try_from(fixture.len()).unwrap();
                    let reference = format!("{prefix}{index}");
                    fixture.push(Step {
                        step_ref: reference.clone(),
                        runner,
                        ..step(producer, session, 0, Some(1_000 + index), counts)
                    });
                    if live && owner != Some(producer) {
                        expected.push((producer.to_owned(), reference, runner));
                    }
                }
            }
        }
        for (harness, kind) in [
            ("pi", "main"),
            ("claude-code", "keep_warm"),
            ("antigravity", "title"),
            ("antigravity", "main"),
        ] {
            fixture.push(payer_call(harness, kind, session, 1, 2_000, counts));
        }
        expected.push((
            "antigravity".into(),
            "one-chat:antigravity:main:1".into(),
            Some("thalamus"),
        ));
        record(&mut conn, &fixture);

        let timeline = |steps: Vec<RecordedStep>| {
            steps
                .into_iter()
                .map(|recorded| {
                    assert_eq!(recorded.session, session);
                    (recorded.producer, recorded.step.unwrap().step_ref)
                })
                .collect::<Vec<_>>()
        };
        let expected_for = |managed_only: bool| {
            expected
                .iter()
                .filter(|(_, _, runner)| !managed_only || runner.is_some())
                .map(|(harness, reference, _)| (harness.clone(), reference.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            timeline(steps_recorded_after(&conn, 0).unwrap()),
            expected_for(false)
        );
        assert_eq!(
            timeline(cortexkit_steps_recorded_after(&conn, 0).unwrap()),
            expected_for(true)
        );
        for harness in [
            "antigravity",
            "claude-code",
            "codex",
            "gemini",
            "kimi",
            "omp",
            "opencode",
            "pi",
            "broca",
        ] {
            for origin in [Origin::CortexKit, Origin::Unmanaged] {
                let query = StepsQuery {
                    origin,
                    ..query(harness, session, 100, None)
                };
                let mut actual = steps_from_store(&conn, &query)
                    .unwrap()
                    .steps
                    .into_iter()
                    .map(|step| step.step_ref)
                    .collect::<Vec<_>>();
                actual.sort();
                let mut refs = expected
                    .iter()
                    .filter(|(app, _, runner)| {
                        app == harness && runner.is_some() == (origin == Origin::CortexKit)
                    })
                    .map(|(_, reference, _)| reference.clone())
                    .collect::<Vec<_>>();
                refs.sort();
                assert_eq!(actual, refs, "{harness} {origin:?}");
            }
        }
    }

    #[test]
    fn migration_28_preserves_existing_cache_cursors() {
        let mut conn = Connection::open_in_memory().unwrap();
        initialize_connection(&conn).unwrap();
        for migration in &MIGRATIONS[..27] {
            conn.execute_batch(migration.statements).unwrap();
        }
        let tx = conn.transaction().unwrap();
        // Seed the old schema directly; current ingest requires the latest event columns.
        for id in ["legacy-a", "legacy-b"] {
            tx.execute(
                "INSERT INTO usage_event(event_id,producer,producer_ref,recorded_at_ms,charge_basis)
                 VALUES(?1,'claude-code',?1,1,'metered_api')",
                [id],
            )
            .unwrap();
        }
        tx.commit().unwrap();
        conn.execute_batch(MIGRATIONS[27].statements).unwrap();
        let pairs = conn
            .prepare("SELECT event_key,cursor FROM cache_step_sequence ORDER BY cursor")
            .unwrap()
            .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert_eq!(pairs, [(1, 1), (2, 2)]);
        assert_eq!(last_event_key(&conn).unwrap(), 2);
    }

    fn token(role: &str, unit: &str, units: Option<u64>) -> MeasurementInput {
        let units = units.map(|units| i64::try_from(units).unwrap());
        MeasurementInput {
            role: role.into(),
            unit: unit.into(),
            kind: "billed".into(),
            source: format!("usage.{role}.{unit}"),
            quantity_units: units,
            quantity_exponent: units.map(|_| 0),
        }
    }

    struct Step {
        producer: &'static str,
        session: &'static str,
        step_ref: String,
        at: Option<i64>,
        counts: StepCounts,
        detail: StepDetail,
        project_root: Option<&'static str>,
        runner: Option<&'static str>,
        /// The harness and request kind of a call recorded from a payer record
        /// instead of a transcript.
        payer: Option<(&'static str, &'static str)>,
    }

    fn step(
        producer: &'static str,
        session: &'static str,
        index: u64,
        at: Option<i64>,
        counts: StepCounts,
    ) -> Step {
        Step {
            producer,
            session,
            step_ref: format!("{session}:{index}"),
            at,
            counts,
            detail: StepDetail::default(),
            project_root: None,
            // App fixtures are managed unless they are explicitly standalone.
            runner: (producer != ANTIGRAVITY && CACHE_HARNESSES.contains(&producer))
                .then_some("thalamus"),
            payer: (producer == ANTIGRAVITY).then_some((ANTIGRAVITY, "main")),
        }
    }

    /// A call of `harness` that its payer record names `kind`, in `session`.
    fn payer_call(
        harness: &'static str,
        kind: &'static str,
        session: &'static str,
        index: u64,
        at: i64,
        counts: StepCounts,
    ) -> Step {
        Step {
            step_ref: format!("{session}:{harness}:{kind}:{index}"),
            payer: Some((harness, kind)),
            ..step(PAYER_PRODUCER, session, index, Some(at), counts)
        }
    }

    fn record(conn: &mut Connection, steps: &[Step]) {
        let tx = conn.transaction().unwrap();
        for step in steps {
            let mut measurements = vec![token("output", "token", Some(7))];
            measurements.extend(step.counts.input.map(|n| token("input", "token", Some(n))));
            measurements.extend(
                step.counts
                    .cache_read
                    .map(|n| token("cache_read", "token", Some(n))),
            );
            if let Some(write) = step.counts.cache_write {
                // Claude Code's split write: both lifetimes are summed.
                measurements.push(token("cache_write", "token_cache_5m", Some(write / 2)));
                measurements.push(token(
                    "cache_write",
                    "token_cache_1h",
                    Some(write - write / 2),
                ));
            }
            let request = EventRecordRequest {
                producer: step_producer(step.producer).into(),
                producer_lineage: step.payer.map(|_| step.session.into()),
                producer_ref: step.step_ref.clone(),
                prior_event_ref: None,
                harness: step.payer.map(|(harness, _)| harness.into()),
                project_root: step.project_root.map(str::to_string),
                session: Some(step.session.into()),
                run_ref: None,
                flow_ref: None,
                runner: step.runner.map(str::to_string),
                work_class: None,
                occurred_at_ms: step.at,
                emitted_at_ms: None,
                terminal_status: None,
                attempt_ordinal: None,
                vendor_request_id: None,
                provider: Some("anthropic".into()),
                model: Some("claude-sonnet-4".into()),
                account_ref: None,
                auth_selection: None,
                resolved_credential: None,
                plan_credit: None,
                raw_plan_credit: None,
                budget_request_id: None,
                owner: None,
                charge_basis: ChargeBasis::Unknown,
                charge_basis_mapping_version: None,
                charge_basis_overrides: None,
                measurements,
                step_detail: step.detail.clone(),
            };
            record_event_in_tx(&tx, &request, 1, DeliveryPath::Read).unwrap();
            if let Some((harness, kind)) = step.payer {
                tx.execute(
                    "INSERT OR IGNORE INTO thalamus_payer_session VALUES (?1,?2,NULL,1)",
                    [harness, step.session],
                )
                .unwrap();
                tx.execute(
                    "INSERT INTO thalamus_payer_record(attempt_id,seq,incarnation,harness,session,
                         request_kind,recorded_at_ms,provider,model,auth_selection)
                     VALUES (?1,1,'i',?2,?3,?4,?5,'anthropic','claude-sonnet-4','login')",
                    params![step.step_ref, harness, step.session, kind, step.at],
                )
                .unwrap();
            }
        }
        tx.commit().unwrap();
    }

    fn query(producer: &str, session: &str, limit: usize, after_cursor: Option<i64>) -> StepsQuery {
        StepsQuery {
            producer: producer.into(),
            session: session.into(),
            origin: Origin::CortexKit,
            limit,
            after_cursor,
            before_cursor: None,
        }
    }

    #[test]
    fn cache_steps_estimated_names_match_model_runner_live_feed() {
        let measurements = [
            ("reasoning", "token"),
            ("cache_write", "token_cache_1h"),
            ("output", "token"),
            ("cache_write", "token_cache_5m"),
            ("cache_read", "token"),
            ("input", "token"),
        ]
        .map(|(role, unit)| (role.to_owned(), unit.to_owned()));
        let runner_marks = [
            "input_tokens",
            "cached_input_tokens",
            "cache_write_tokens",
            "cache_write_5m_tokens",
            "cache_write_1h_tokens",
            "output_tokens",
            "reasoning_tokens",
        ]
        .map(str::to_owned);
        assert_eq!(
            estimated_row_names(&measurements),
            cortexkit_usage_steps::live_row_estimated(&runner_marks)
        );
    }

    #[test]
    fn cache_steps_estimated_marks_only_present_counters_of_the_call() {
        let mut conn = conn();
        record(
            &mut conn,
            &[
                step("pi", "s", 1, Some(1_000), counts(Some(10), None, None)),
                step(
                    "claude-code",
                    "s",
                    1,
                    Some(1_000),
                    counts(Some(0), Some(3), Some(7)),
                ),
            ],
        );
        conn.execute_batch(
            "INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
             VALUES (2,'reasoning','token','billed','fixture',NULL,NULL);
             INSERT INTO measurement_estimate(event_key,role,unit) VALUES
                (2,'input','token'),(2,'cache_write','token_cache_5m'),
                (2,'cache_write','token_cache_1h'),(2,'reasoning','token');",
        )
        .unwrap();
        let reply = steps_from_store(&conn, &query("claude-code", "s", 1, None)).unwrap();
        let row = &reply.steps[0];
        assert_eq!(row.input, Some(0));
        assert_eq!(row.cache_write, Some(7));
        assert_eq!(row.reasoning, None);
        assert_eq!(row.estimated, ["input", "cache_write"]);

        let reply = steps_from_store(&conn, &query("pi", "s", 1, None)).unwrap();
        assert_eq!(reply.steps[0].step_ref, "s:1");
        assert!(reply.steps[0].estimated.is_empty());
    }

    /// A 1,000-step session among other sessions and producers.
    fn long_session_store() -> Connection {
        let mut conn = conn();
        let steps = varied_steps(1_000)
            .into_iter()
            .enumerate()
            .flat_map(|(index, counts)| {
                let index = u64::try_from(index).unwrap();
                let at = i64::try_from(index).unwrap() * 1_000;
                [
                    step("claude-code", "long", index, Some(at), counts),
                    step("claude-code", "other", index, Some(at), counts),
                    step("opencode", "long", index, Some(at + 1), counts),
                ]
            })
            .collect::<Vec<_>>();
        record(&mut conn, &steps);
        conn
    }

    /// Asked for 500 or for 1,000 steps, the store gives the newest 500 the
    /// same values: the lead of a window comes from the whole session.
    #[test]
    fn store_steps_are_the_same_whatever_the_window() {
        let conn = long_session_store();
        let whole = steps_from_store(&conn, &query("claude-code", "long", 1_000, None)).unwrap();
        let newest = steps_from_store(&conn, &query("claude-code", "long", 500, None)).unwrap();
        assert_eq!(whole.steps.len(), 1_000);
        assert!(!whole.earlier_steps);
        assert!(newest.earlier_steps);
        assert_eq!(newest.steps, whole.steps[500..]);
        assert_eq!(whole.steps[0].verdict, Verdict::ColdStart);
        assert!(whole.steps.iter().all(|s| s.step_ref.starts_with("long:")));
        // Oldest first, in time order.
        assert!(whole
            .steps
            .windows(2)
            .all(|w| w[0].occurred_at_ms < w[1].occurred_at_ms));
    }

    /// A step's row carries the five counts, the summed split cache write,
    /// the finish (detail first, then terminal status) and the context limit.
    #[test]
    fn a_stored_step_reads_back_with_its_detail() {
        let mut conn = conn();
        let mut first = step("pi", "s", 0, Some(10), counts(Some(3), Some(5), Some(7)));
        first.detail = StepDetail {
            finish: Some("toolUse".into()),
            context_limit: Some(200_000),
            message_id: None,
            ..Default::default()
        };
        let second = step("pi", "s", 1, Some(20), counts(None, None, None));
        let undated = step("pi", "s", 2, None, counts(Some(1), Some(1), None));
        record(&mut conn, &[first, second, undated]);
        let reply = steps_from_store(&conn, &query("pi", "s", 10, None)).unwrap();
        let json = serde_json::to_value(&reply).unwrap();
        assert_eq!(json["undated_steps"], 1);
        assert_eq!(
            json["steps"][0],
            serde_json::json!({
                "cursor": reply.steps[0].cursor, "step_ref": "s:0", "occurred_at_ms": 10,
                "input": 3, "cache_read": 5, "cache_write": 7, "output": 7,
                "provider": "anthropic", "model": "claude-sonnet-4",
                "finish": "toolUse", "context_limit": 200_000,
                "prompt": 15, "verdict": "cold_start", "prompt_dropped": false,
            })
        );
        // Absent counts are omitted, never zero.
        assert_eq!(
            json["steps"][1],
            serde_json::json!({
                "cursor": reply.steps[1].cursor, "step_ref": "s:1", "occurred_at_ms": 20,
                "output": 7, "provider": "anthropic", "model": "claude-sonnet-4",
                "prompt": 0, "verdict": "unknown", "prompt_dropped": false,
            })
        );

        // A terminal status (Claude Code's stop reason) is the finish when
        // there is no detail.
        let tx = conn.transaction().unwrap();
        record_event_in_tx(
            &tx,
            &EventRecordRequest {
                terminal_status: Some("end_turn".into()),
                ..cc_request("cc-1")
            },
            1,
            DeliveryPath::Read,
        )
        .unwrap();
        tx.commit().unwrap();
        let reply = steps_from_store(&conn, &query("claude-code", "cc", 10, None)).unwrap();
        assert_eq!(reply.steps[0].finish.as_deref(), Some("end_turn"));
    }

    fn cc_request(producer_ref: &str) -> EventRecordRequest {
        EventRecordRequest {
            producer: "claude-code".into(),
            producer_lineage: None,
            producer_ref: producer_ref.into(),
            prior_event_ref: None,
            harness: None,
            project_root: None,
            session: Some("cc".into()),
            run_ref: None,
            flow_ref: None,
            runner: Some("thalamus".into()),
            work_class: None,
            occurred_at_ms: Some(5),
            emitted_at_ms: None,
            terminal_status: None,
            attempt_ordinal: None,
            vendor_request_id: None,
            provider: None,
            model: None,
            account_ref: None,
            auth_selection: None,
            resolved_credential: None,
            plan_credit: None,
            raw_plan_credit: None,
            budget_request_id: None,
            owner: None,
            charge_basis: ChargeBasis::Unknown,
            charge_basis_mapping_version: None,
            charge_basis_overrides: None,
            measurements: vec![],
            step_detail: StepDetail::default(),
        }
    }

    /// `after_cursor` keeps the window's steps with a greater cursor; their
    /// values are still those of the whole window.
    #[test]
    fn after_cursor_filters_the_window() {
        let conn = long_session_store();
        let window = steps_from_store(&conn, &query("claude-code", "long", 10, None)).unwrap();
        let cursor = window.steps[6].cursor;
        let after =
            steps_from_store(&conn, &query("claude-code", "long", 10, Some(cursor))).unwrap();
        assert_eq!(after.steps, window.steps[7..]);
        let none = steps_from_store(
            &conn,
            &query("claude-code", "long", 10, Some(window.steps[9].cursor)),
        )
        .unwrap();
        assert!(none.steps.is_empty());
    }

    fn plan(conn: &Connection, sql: &str) -> String {
        let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let values = [
            rusqlite::types::Value::Text("long".into()),
            rusqlite::types::Value::Text("claude-code".into()),
            rusqlite::types::Value::Integer(200),
            rusqlite::types::Value::Integer(i64::MAX),
            rusqlite::types::Value::Integer(i64::MAX),
        ];
        let count = statement.parameter_count();
        statement
            .query_map(rusqlite::params_from_iter(&values[..count]), |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The steps query walks one session's index entries newest first, with
    /// no sort, and its cost does not grow with the rest of the store.
    #[test]
    fn a_session_window_reads_its_own_index_range() {
        let window_sql = CORTEXKIT_PRODUCER_SQL.window;
        let conn = long_session_store();
        // The session list walks the recent time range and the memory's
        // catch-up the new keys, never a producer's whole history.
        let active_plan = plan(&conn, ACTIVE_SESSIONS_SQL);
        assert!(
            active_plan.contains("USING INDEX usage_event_summary_time"),
            "{active_plan}"
        );
        let recorded_plan = plan(&conn, RECORDED_AFTER_SQL);
        assert!(
            recorded_plan.contains("USING INTEGER PRIMARY KEY (rowid>?)"),
            "{recorded_plan}"
        );
        assert!(!recorded_plan.contains("TEMP B-TREE"), "{recorded_plan}");
        let window_plan = plan(&conn, window_sql);
        assert!(
            window_plan.contains("USING INDEX usage_event_session_time"),
            "{window_plan}"
        );
        assert!(!window_plan.contains("TEMP B-TREE"), "{window_plan}");

        let steps_of = |conn: &Connection| {
            let mut statement = conn.prepare(window_sql).unwrap();
            let rows = statement
                .query_map(
                    params!["long", "claude-code", 200, NEWEST.0, NEWEST.1],
                    |_| Ok(()),
                )
                .unwrap()
                .count();
            assert_eq!(rows, 200);
            statement.get_status(rusqlite::StatementStatus::VmStep)
        };
        let before = steps_of(&conn);
        let mut conn = conn;
        let noise = (0..2_000_u64)
            .map(|index| {
                step(
                    "claude-code",
                    "noise",
                    index,
                    Some(500_000),
                    counts(Some(1), Some(1), None),
                )
            })
            .collect::<Vec<_>>();
        record(&mut conn, &noise);
        assert_eq!(
            steps_of(&conn),
            before,
            "another session's steps cost nothing"
        );
    }

    const CHAT: &str = "chat";

    /// A chat of 24 steps with every kind of verdict.
    fn chat_steps(harness: &'static str) -> Vec<Step> {
        varied_steps(24)
            .into_iter()
            .zip(0_u64..)
            .map(|(counts, index)| {
                let at = 1_000 + i64::try_from(index).unwrap() * 100;
                step(harness, CHAT, index, Some(at), counts)
            })
            .collect()
    }

    /// What `usage.cache.steps`, `usage.cache.sessions`, the feed's session
    /// visit and an announced step serve for the chat, without the cursors,
    /// which count the store's other calls too.
    fn chat_reads(harness: &str, conn: &Connection) -> Vec<serde_json::Value> {
        let uncursored = |steps: Vec<CacheStep>| {
            let mut steps = serde_json::to_value(steps).unwrap();
            for step in steps.as_array_mut().unwrap() {
                step.as_object_mut().unwrap().remove("cursor");
            }
            steps
        };
        let mut reads = Vec::new();
        for limit in [1, 3, 10, 200] {
            let reply = steps_from_store(conn, &query(harness, CHAT, limit, None));
            let reply = reply.unwrap();
            assert_eq!(reply.undated_steps, 0);
            reads.push(serde_json::json!([reply.earlier_steps]));
            reads.push(uncursored(reply.steps));
        }
        for since in [0, 1_950, 3_250] {
            let mut steps = Vec::new();
            visit_session_steps_since(conn, harness, CHAT, Origin::CortexKit, since, |step| {
                steps.push(step);
                Ok(())
            })
            .unwrap();
            reads.push(uncursored(steps));
            let sessions = cache_sessions(
                conn,
                CacheSessionsRequest {
                    origin: Origin::CortexKit,
                    since_ms: Some(since),
                    harness: Some(harness.into()),
                    limit: None,
                },
                since,
            )
            .unwrap();
            assert_eq!(sessions.sessions.len(), 1);
            reads.push(serde_json::to_value(sessions).unwrap());
        }
        let announced = StepRow {
            cursor: 0,
            step_ref: "announced".into(),
            occurred_at_ms: 2_050,
            input: Some(5),
            cache_read: Some(1_000),
            cache_write: None,
            output: None,
            reasoning: None,
            provider: None,
            model: None,
            finish: None,
            context_limit: None,
            request_body_len: None,
            several_turns: false,
        };
        let live = unrecorded_step(conn, harness, CHAT, announced, &[]).unwrap();
        reads.push(uncursored(vec![live]));
        reads
    }

    /// The producer of Antigravity's calls also records titles and compactions
    /// of the same chat, other harnesses' calls, and, if two harnesses ever
    /// share a session id, both in one session. None of those is a step, and
    /// none changes a step: every read of the chat is what it is in a store
    /// that holds only the chat's main requests.
    #[test]
    fn antigravity_steps_do_not_depend_on_the_producers_other_calls() {
        let mut alone = conn();
        record(&mut alone, &chat_steps(ANTIGRAVITY));
        let expected = chat_reads(ANTIGRAVITY, &alone);
        let verdicts = steps_from_store(&alone, &query(ANTIGRAVITY, CHAT, 200, None))
            .unwrap()
            .steps
            .iter()
            .map(|step| step.verdict)
            .collect::<std::collections::BTreeSet<_>>();
        assert!(verdicts.len() >= 5, "{verdicts:?}");

        let mut mixed = conn();
        let mut steps = Vec::new();
        for (index, step) in (0_u64..).zip(chat_steps(ANTIGRAVITY)) {
            let at = step.at.unwrap();
            // Around every step: before it, at its very time, and after it.
            for (harness, kind, at) in [
                (ANTIGRAVITY, "title", at - 50),
                (ANTIGRAVITY, "compaction_hook", at),
                ("pi", "keep_warm", at),
                ("claude-code", "title", at + 50),
            ] {
                let small = counts(Some(40), Some(if index % 2 == 0 { 0 } else { 300 }), None);
                steps.push(payer_call(harness, kind, CHAT, index, at, small));
            }
            steps.push(step);
            // The other harness's own chat under the same session id.
            steps.push(self::step(
                "pi",
                CHAT,
                index,
                Some(at),
                counts(Some(1), Some(70_000), None),
            ));
            steps.push(payer_call(
                "pi",
                "keep_warm",
                "other",
                index,
                at,
                counts(Some(9), Some(9), None),
            ));
        }
        record(&mut mixed, &steps);
        assert_eq!(chat_reads(ANTIGRAVITY, &mixed), expected);

        // The unfiltered reads name each session once, under its harness.
        let sessions = active_sessions(&mixed, 0, None, 10).unwrap();
        let named = sessions
            .iter()
            .map(|(harness, session, _)| (harness.as_str(), session.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(named, [(ANTIGRAVITY, CHAT), ("pi", CHAT)]);
        let recorded = steps_recorded_after(&mixed, 0).unwrap();
        assert_eq!(recorded.len(), 48);
        let keys = (1..=last_event_key(&mixed).unwrap()).collect::<Vec<_>>();
        assert_eq!(steps_by_key(&mixed, &keys).unwrap(), recorded);
        assert_eq!(
            changed_sessions(&mixed, 0, i64::MAX, &[]).unwrap(),
            changed_sessions(&mixed, 0, 0, &keys).unwrap()
        );
        assert_eq!(changed_sessions(&mixed, 0, i64::MAX, &[]).unwrap().len(), 2);
    }

    /// A call that `harness` made beside the chat `session`.
    fn side_call(
        harness: &'static str,
        session: &'static str,
        index: u64,
        at: i64,
        counts: StepCounts,
    ) -> Step {
        let id = format!("{session}:c{index}");
        Step {
            step_ref: match harness {
                OPENCODE => crate::opencode_compaction::reference(&id),
                CLAUDE_CODE if index.is_multiple_of(2) => format!("{id}:advisor:1"),
                CLAUDE_CODE => format!("{id}:compaction:1"),
                _ => format!("{harness}:operation:{id}"),
            },
            ..step(harness, session, index, Some(at), counts)
        }
    }

    /// Every harness in the list of calls beside the chat is read with the
    /// statements that leave them out, and no other one is.
    #[test]
    fn harnesses_with_side_calls_have_the_statements_for_them() {
        for harness in CACHE_HARNESSES {
            let listed = side_call_sql!("e").contains(&format!("producer='{harness}'"));
            let left_out = session_sql(harness).window.contains(side_call_sql!("e"));
            assert_eq!(left_out, listed, "{harness}");
        }
    }

    /// Calls beside the chat are recorded in its session, but every read of the
    /// chat's steps returns the same as if there were none, whatever they read
    /// from the cache.
    #[test]
    fn steps_do_not_depend_on_calls_beside_the_chat() {
        for harness in [OPENCODE, PI, OMP, KIMI, CLAUDE_CODE] {
            steps_ignore_side_calls(harness);
        }
    }

    fn steps_ignore_side_calls(harness: &'static str) {
        let mut alone = conn();
        record(&mut alone, &chat_steps(harness));
        let expected = chat_reads(harness, &alone);

        let mut mixed = conn();
        let mut steps = Vec::new();
        for (index, step) in (0_u64..).zip(chat_steps(harness)) {
            let at = step.at.unwrap();
            for (place, at) in (0..).zip([at - 50, at, at + 50]) {
                let read =
                    [None, Some(0), Some(300)][usize::try_from((index + place) % 3).unwrap()];
                let small = counts(Some(40), read, None);
                steps.push(side_call(harness, CHAT, index * 3 + place, at, small));
            }
            steps.push(step);
            // Nothing else ever happened in this chat.
            steps.push(side_call(
                harness,
                "summary-only",
                index,
                at,
                counts(Some(9), Some(9), None),
            ));
        }
        record(&mut mixed, &steps);
        assert_eq!(chat_reads(harness, &mixed), expected, "{harness}");

        let sessions = active_sessions(&mixed, 0, None, 10).unwrap();
        assert_eq!(sessions.len(), 1, "{sessions:?}");
        assert_eq!(sessions[0].1, CHAT);
        let recorded = steps_recorded_after(&mixed, 0).unwrap();
        assert_eq!(recorded.len(), 24);
        let keys = (1..=last_event_key(&mixed).unwrap()).collect::<Vec<_>>();
        assert_eq!(steps_by_key(&mixed, &keys).unwrap(), recorded);
        for (after, keys) in [(0, &[][..]), (i64::MAX, &keys[..])] {
            let changed = changed_sessions(&mixed, after, i64::MAX, keys).unwrap();
            assert_eq!(changed.len(), 1);
            assert_eq!(changed[0].session, CHAT);
        }
        for harness in [harness, ANTIGRAVITY] {
            assert!(
                !session_reads_cache(&mixed, harness, "summary-only", Origin::CortexKit).unwrap()
            );
        }
    }

    /// A chat's reads seek its own entries, and pass over a call beside it by its
    /// key.
    #[test]
    fn reads_that_leave_out_side_calls_seek_the_chats_own_entries() {
        let mut conn = conn();
        record(&mut conn, &chat_steps(OPENCODE));
        for (label, sql) in session_statements(&SIDE_CALLS_SQL) {
            let plan = plan(&conn, sql);
            for line in plan.lines() {
                let scanned = line.strip_prefix("SCAN ").unwrap_or_default();
                let table = scanned.split(' ').next().unwrap_or_default();
                assert!(
                    !["e", "v", "r", "c", "s"].contains(&table),
                    "{label}: {plan}"
                );
                if line.starts_with("SEARCH e ") || line.starts_with("SEARCH v ") {
                    assert!(
                        line.contains("usage_event_session_time") || line.contains("PRIMARY KEY"),
                        "{label}: {plan}"
                    );
                }
            }
        }
        for sql in [SIDE_CALLS_SQL.baseline, SIDE_CALLS_SQL.prompted_baseline] {
            let plan = plan(&conn, sql);
            assert!(
                plan.contains("SEARCH r USING PRIMARY KEY (session_id=? AND occurred_at_ms<?)"),
                "{plan}"
            );
            assert!(!plan.contains("TEMP B-TREE"), "{plan}");
        }
    }

    /// Antigravity's calls are few among the many its producer records for
    /// other harnesses. No read may go through that producer's history, and a
    /// chat's reads cost the same however long that history is.
    #[test]
    fn antigravity_reads_never_walk_the_producers_history() {
        let store = |others: u64| {
            let mut conn = conn();
            record(&mut conn, &chat_steps(ANTIGRAVITY));
            let calls = (0..others)
                .map(|index| {
                    let at = 1_000 + i64::try_from(index).unwrap();
                    let counts = counts(Some(9), Some(9), None);
                    payer_call("claude-code", "keep_warm", "other", index, at, counts)
                })
                .collect::<Vec<_>>();
            record(&mut conn, &calls);
            conn
        };
        let (small, large) = (store(50), store(3_000));
        for (label, sql) in session_statements(&PAYER_SQL) {
            let plan = plan(&large, sql);
            for line in plan.lines() {
                assert!(
                    !line.contains("SCAN e") && !line.contains("SCAN v"),
                    "{label}: {plan}"
                );
                if line.starts_with("SEARCH e ") || line.starts_with("SEARCH v ") {
                    assert!(
                        line.contains("usage_event_session_time") || line.contains("PRIMARY KEY"),
                        "{label}: {plan}"
                    );
                }
                if line.contains("SEARCH p ") {
                    assert!(
                        line.contains("USING PRIMARY KEY (attempt_id=?)"),
                        "{label}: {plan}"
                    );
                }
            }
            let cost = |conn: &Connection| {
                let mut statement = conn.prepare(sql).unwrap();
                let count = statement.parameter_count();
                let values = [
                    rusqlite::types::Value::Text(CHAT.into()),
                    rusqlite::types::Value::Text(ANTIGRAVITY.into()),
                    // The dated step is read by its cursor: the chat's first.
                    rusqlite::types::Value::Integer(if label == "dated step" { 1 } else { 2_000 }),
                    rusqlite::types::Value::Integer(i64::MAX),
                    rusqlite::types::Value::Integer(i64::MAX),
                ];
                let mut rows = statement
                    .query(rusqlite::params_from_iter(&values[..count]))
                    .unwrap();
                while rows.next().unwrap().is_some() {}
                drop(rows);
                statement.get_status(rusqlite::StatementStatus::VmStep)
            };
            assert_eq!(cost(&small), cost(&large), "{label}");
        }
        for (sql, driver) in [
            (
                ACTIVE_SESSIONS_SQL,
                "SEARCH usage_event USING INDEX usage_event_summary_time",
            ),
            (
                ACTIVE_PAYER_SESSIONS_SQL,
                "SEARCH q USING PRIMARY KEY (harness=?)",
            ),
            (
                RECORDED_AFTER_SQL,
                "SEARCH s USING INTEGER PRIMARY KEY (rowid>?)",
            ),
            (BY_KEY_SQL, "SEARCH e USING INTEGER PRIMARY KEY (rowid=?)"),
            (
                DATED_STEPS_BETWEEN_SQL,
                "SEARCH s USING INTEGER PRIMARY KEY",
            ),
            (
                DATED_STEP_BY_KEY_SQL,
                "SEARCH e USING INTEGER PRIMARY KEY (rowid=?)",
            ),
            (
                UNFED_PAYER_SESSIONS_SQL,
                "SEARCH q USING PRIMARY KEY (harness=?)",
            ),
        ] {
            let plan = plan(&large, sql);
            assert!(plan.starts_with(driver), "{sql}: {plan}");
            for table in ["e", "q", "s", "p", "f"] {
                assert!(!plan.contains(&format!("SCAN {table}")), "{plan}");
            }
            assert!(!plan.contains("producer="), "{plan}");
        }
        for sql in [ACTIVE_PAYER_SESSIONS_SQL, UNFED_PAYER_SESSIONS_SQL] {
            let plan = plan(&large, sql);
            assert!(
                plan.contains(
                    "SEARCH e USING INDEX usage_event_session_time (session=? AND occurred_at_ms>?)"
                ),
                "{plan}"
            );
        }
    }

    #[test]
    fn sessions_report_hit_ratio_busts_limit_and_activity() {
        let mut conn = conn();
        let mut steps = vec![
            // cold start, then a bust (500 of an expected 1,000+100).
            step(
                "claude-code",
                "a",
                0,
                Some(1_000),
                counts(Some(100), Some(1_000), Some(0)),
            ),
            step(
                "claude-code",
                "a",
                1,
                Some(2_000),
                counts(Some(100), Some(500), Some(0)),
            ),
            // Unknown: no cache report; not in the hit ratio.
            step(
                "claude-code",
                "a",
                2,
                Some(3_000),
                counts(Some(9_999), None, None),
            ),
            step(
                "codex",
                "b",
                0,
                Some(1_500),
                counts(Some(10), Some(90), None),
            ),
        ];
        steps[0].project_root = Some("/old");
        steps[1].project_root = Some("/work");
        steps[1].detail.context_limit = Some(200_000);
        steps[2].detail.context_limit = Some(0);
        record(&mut conn, &steps);
        let reply = cache_sessions(
            &conn,
            CacheSessionsRequest {
                origin: Origin::CortexKit,
                since_ms: Some(0),
                harness: None,
                limit: None,
            },
            1_000,
        )
        .unwrap();
        let json = serde_json::to_value(&reply).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"since_ms": 0, "sessions": [
                {"harness": "claude-code", "session": "a", "project_root": "/work", "steps": 3,
                 "hit_ratio": 1_500.0 / 1_700.0, "busts": 1, "last_activity_ms": 3_000,
                 "context_limit": 200_000},
                {"harness": "codex", "session": "b", "steps": 1, "hit_ratio": 0.9, "busts": 0,
                 "last_activity_ms": 1_500},
            ]})
        );
        // The window starts at since_ms, but verdicts still see the steps
        // before it: the bust stays a bust.
        let windowed = cache_sessions(
            &conn,
            CacheSessionsRequest {
                origin: Origin::CortexKit,
                since_ms: Some(1_600),
                harness: Some("claude-code".into()),
                limit: Some(1),
            },
            1_600,
        )
        .unwrap();
        assert_eq!(windowed.sessions.len(), 1);
        assert_eq!(windowed.sessions[0].steps, 2);
        assert_eq!(windowed.sessions[0].busts, 1);
    }

    #[test]
    fn sessions_and_steps_refuse_bad_values_with_typed_codes() {
        let conn = conn();
        let now = 10 * RECENT_WINDOW_MS;
        let refuse = |request: CacheSessionsRequest| match cache_sessions(&conn, request, now) {
            Err(CacheError::Refused(refusal)) => refusal.code(),
            other => panic!("{other:?}"),
        };
        let base = CacheSessionsRequest {
            origin: Origin::CortexKit,
            since_ms: None,
            harness: None,
            limit: None,
        };
        assert_eq!(
            refuse(CacheSessionsRequest {
                harness: Some("goose".into()),
                ..base.clone()
            }),
            "unknown_harness"
        );
        assert_eq!(
            refuse(CacheSessionsRequest {
                limit: Some(0),
                ..base.clone()
            }),
            "invalid_request"
        );
        assert_eq!(
            refuse(CacheSessionsRequest {
                limit: Some(SESSIONS_MAX_LIMIT + 1),
                ..base.clone()
            }),
            "range_too_large"
        );
        assert_eq!(
            refuse(CacheSessionsRequest {
                since_ms: Some(-1),
                ..base.clone()
            }),
            "invalid_request"
        );
        assert_eq!(
            refuse(CacheSessionsRequest {
                since_ms: Some(now - SESSIONS_MAX_WINDOW_MS - 1),
                ..base.clone()
            }),
            "range_too_large"
        );
        assert!(cache_sessions(
            &conn,
            CacheSessionsRequest {
                since_ms: Some(now - SESSIONS_MAX_WINDOW_MS),
                ..base
            },
            now
        )
        .is_ok());

        let steps = |harness: &str, session: &str, limit: Option<u32>| {
            CacheStepsRequest {
                origin: Origin::CortexKit,
                harness: harness.into(),
                session: session.into(),
                limit,
                after_cursor: None,
                before_cursor: None,
            }
            .validate()
            .map(|query| query.limit)
            .map_err(|refusal| refusal.code())
        };
        assert_eq!(steps("goose", "s", None), Err("unknown_harness"));
        assert_eq!(steps("pi", "", None), Err("invalid_request"));
        assert_eq!(steps("pi", "s", Some(0)), Err("invalid_request"));
        assert_eq!(
            steps("pi", "s", Some(STEPS_MAX_LIMIT + 1)),
            Err("range_too_large")
        );
        assert_eq!(steps("pi", "s", None), Ok(200));
        assert_eq!(steps("pi", "s", Some(STEPS_MAX_LIMIT)), Ok(1_000));
    }

    /// Every statement the cache-diagnostics reads prepare, including the
    /// ledger walks the cache-read projection replaced.
    fn all_sql() -> Vec<&'static str> {
        let mut all = vec![
            ACTIVE_SESSIONS_SQL,
            CORTEXKIT_ACTIVE_SESSIONS_SQL,
            UNMANAGED_ACTIVE_SESSIONS_SQL,
            ACTIVE_PAYER_SESSIONS_SQL,
            RECORDED_AFTER_SQL,
            BY_KEY_SQL,
        ];
        for sql in [
            PRODUCER_SQL,
            SIDE_CALLS_SQL,
            PAYER_SQL,
            ATTEMPT_SQL,
            PRODUCER_WALK_SQL,
            SIDE_CALLS_WALK_SQL,
            PAYER_WALK_SQL,
            ATTEMPT_WALK_SQL,
            CORTEXKIT_PRODUCER_SQL,
            CORTEXKIT_SIDE_CALLS_SQL,
            UNMANAGED_PRODUCER_SQL,
            UNMANAGED_SIDE_CALLS_SQL,
            CORTEXKIT_PRODUCER_WALK_SQL,
            CORTEXKIT_SIDE_CALLS_WALK_SQL,
            UNMANAGED_PRODUCER_WALK_SQL,
            UNMANAGED_SIDE_CALLS_WALK_SQL,
        ] {
            all.extend(session_statements(&sql).map(|(_, sql)| sql));
        }
        all.sort_unstable();
        all.dedup();
        all
    }

    fn session_statements(sql: &SessionSql) -> [(&'static str, &'static str); 12] {
        [
            ("steps window", sql.window),
            ("dated step", sql.dated_step),
            ("earlier steps", sql.earlier),
            ("latest step before", sql.latest_before),
            ("lead baseline", sql.baseline),
            ("lead baseline with a prompt", sql.prompted_baseline),
            ("session reads cache", sql.reads_cache),
            ("session read cache through", sql.read_cache_through),
            ("undated count", sql.undated),
            ("sessions window", sql.since),
            ("session summary", sql.summary),
            ("project root", sql.project_root),
        ]
    }

    /// VM steps SQLite ran in the cache-diagnostics statements while `work`
    /// ran on `conn`. The reads prepare through the connection's statement
    /// cache, so the cached statements' counters cover all of their runs.
    fn vm_steps<T>(conn: &Connection, work: impl FnOnce() -> T) -> (T, u64) {
        use rusqlite::StatementStatus::VmStep;
        // A statement evicted from the cache would lose its counter, so the
        // cache must hold these and every other statement `work` prepares.
        conn.set_prepared_statement_cache_capacity(256);
        let statements = all_sql();
        for sql in &statements {
            conn.prepare_cached(sql).unwrap().reset_status(VmStep);
        }
        let result = work();
        let steps = statements
            .iter()
            .map(|sql| u64::try_from(conn.prepare_cached(sql).unwrap().get_status(VmStep)).unwrap())
            .sum();
        (result, steps)
    }

    /// Builds a store of 2,050,000 harness events with four measurements
    /// each (10,000 sessions of 200 steps over about four weeks, plus one
    /// 50,000-step session), applies migrations 27 and 28 and then the rest
    /// to it, and prints the migration times (the cache-read projection's
    /// backfill among them), the query plans and the VM steps of the
    /// cache-diagnostics reads. Run on the build server:
    /// `cargo test --workspace --lib -- --ignored --nocapture measure_cache_reads`.
    #[test]
    #[ignore = "builds a 2,050,000-event store; run by hand to measure"]
    fn measure_cache_reads_on_a_two_million_event_store() {
        use std::time::Instant;
        let scratch = std::path::Path::new("target/scratch");
        std::fs::create_dir_all(scratch).unwrap();
        let path = scratch.join(format!("cache-measure-{}.db", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let conn = Connection::open(&path).unwrap();
        conn.pragma_update(None, "journal_mode", "WAL").unwrap();
        initialize_connection(&conn).unwrap();
        for migration in &MIGRATIONS[..26] {
            conn.execute_batch(migration.statements).unwrap();
        }
        // 2026-10-01T00:00:00Z; sessions start four minutes apart, steps
        // are 30 seconds apart, the long session's 5 seconds apart.
        let base: i64 = 1_790_812_800_000;
        let started = Instant::now();
        conn.execute_batch(&format!(
            "BEGIN;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<1999999)
             INSERT INTO usage_event (event_id,producer,producer_ref,session,occurred_at_ms,
                                      recorded_at_ms,charge_basis,provider,model)
             SELECT 'e'||i,
                    CASE (i/200)%3 WHEN 0 THEN 'opencode' WHEN 1 THEN 'pi' ELSE 'claude-code' END,
                    'r'||i,'s'||(i/200),{base}+(i/200)*240000+(i%200)*30000,1,'unknown',
                    'anthropic','claude-sonnet-4'
             FROM n;
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<49999)
             INSERT INTO usage_event (event_id,producer,producer_ref,session,occurred_at_ms,
                                      recorded_at_ms,charge_basis,provider,model)
             SELECT 'big'||i,'opencode','big'||i,'big',{base}+2400000000-250000000+i*5000,1,
                    'unknown','anthropic','claude-sonnet-4'
             FROM n;
             INSERT INTO measurement SELECT event_key,'input','token','billed','x',event_key%900,0 FROM usage_event;
             INSERT INTO measurement SELECT event_key,'cache_read','token','billed','x',20000+event_key%40000,0 FROM usage_event;
             INSERT INTO measurement SELECT event_key,'cache_write','token','billed','x',event_key%500,0 FROM usage_event;
             INSERT INTO measurement SELECT event_key,'output','token','billed','x',event_key%300,0 FROM usage_event;
             COMMIT;"
        ))
        .unwrap();
        println!(
            "built 2,050,000 events and 8,200,000 measurements in {:?}",
            started.elapsed()
        );

        let started = Instant::now();
        conn.execute_batch(MIGRATIONS[26].statements).unwrap();
        println!(
            "migration 27 (step_detail, usage_event_session_time) took {:?}",
            started.elapsed()
        );
        let started = Instant::now();
        conn.execute_batch(MIGRATIONS[27].statements).unwrap();
        println!("migration 28 (shared cursors) took {:?}", started.elapsed());
        let projection = projection_position();
        let started = Instant::now();
        for migration in &MIGRATIONS[28..projection] {
            conn.execute_batch(migration.statements).unwrap();
        }
        println!(
            "migrations 29 to {} took {:?}",
            MIGRATIONS[projection - 1].version,
            started.elapsed()
        );
        let started = Instant::now();
        conn.execute_batch(MIGRATIONS[projection].statements)
            .unwrap();
        println!(
            "migration {} (cache-read projection backfill) took {:?}",
            MIGRATIONS[projection].version,
            started.elapsed()
        );
        for migration in &MIGRATIONS[projection + 1..] {
            conn.execute_batch(migration.statements).unwrap();
        }

        let explain = |label: &str, sql: &str| {
            let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let count = statement.parameter_count();
            let values: Vec<rusqlite::types::Value> = (0..count)
                .map(|index| match index {
                    0 => rusqlite::types::Value::Text("big".into()),
                    1 => rusqlite::types::Value::Text("opencode".into()),
                    _ => rusqlite::types::Value::Integer(base),
                })
                .collect();
            let plan = statement
                .query_map(rusqlite::params_from_iter(values), |row| {
                    row.get::<_, String>(3)
                })
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>();
            println!("plan {label}:\n  {}", plan.join("\n  "));
        };
        for (label, sql) in session_statements(&PRODUCER_SQL).into_iter().chain([
            ("active sessions", ACTIVE_SESSIONS_SQL),
            ("steps recorded after", RECORDED_AFTER_SQL),
            ("step by key", BY_KEY_SQL),
        ]) {
            explain(label, sql);
        }

        let now = base + 2_400_000_000;
        for (label, producer, session, limit) in [
            ("typical session, 200 steps", "pi", "s9997", 200),
            ("long session, 200 steps", "opencode", "big", 200),
            ("long session, 1000 steps", "opencode", "big", 1_000),
        ] {
            let started = Instant::now();
            let (reply, steps) = vm_steps(&conn, || {
                let query = StepsQuery {
                    origin: Origin::Unmanaged,
                    ..query(producer, session, limit, None)
                };
                steps_from_store(&conn, &query).unwrap()
            });
            println!(
                "usage.cache.steps {label}: {} steps returned, {steps} VM steps, {:?}",
                reply.steps.len(),
                started.elapsed()
            );
        }
        let started = Instant::now();
        let (reply, steps) = vm_steps(&conn, || {
            cache_sessions(
                &conn,
                CacheSessionsRequest {
                    origin: Origin::Unmanaged,
                    since_ms: None,
                    harness: None,
                    limit: None,
                },
                now,
            )
            .unwrap()
        });
        println!(
            "usage.cache.sessions last 24h, limit 50: {} sessions, {steps} VM steps, {:?}",
            reply.sessions.len(),
            started.elapsed()
        );
        let started = Instant::now();
        let (sessions, steps) = vm_steps(&conn, || {
            active_sessions(&conn, now - RECENT_WINDOW_MS, None, 200).unwrap()
        });
        println!(
            "memory rebuild session list: {} sessions, {steps} VM steps, {:?}",
            sessions.len(),
            started.elapsed()
        );
        drop(conn);
        let _ = std::fs::remove_file(&path);
    }

    fn projection_position() -> usize {
        MIGRATIONS
            .iter()
            .position(|migration| {
                migration
                    .statements
                    .contains("CREATE TABLE cache_read_session")
            })
            .unwrap()
    }

    #[derive(Clone, Copy)]
    enum CacheHabit {
        /// Never stores a cache read.
        Never,
        /// Stores zero reads, or none.
        ZeroOnly,
        /// Zero reads or none in the early batches, then positive reads too.
        LateReader,
        /// Any mix of none, zero and positive reads.
        Mixed,
    }

    /// The randomized fixture's sessions. Two session names recur under
    /// several producers, which the reads must keep apart.
    const FIXTURE_SESSIONS: [(&str, &str, CacheHabit); 12] = [
        ("claude-code", "a", CacheHabit::Mixed),
        ("claude-code", "never", CacheHabit::Never),
        ("claude-code", "zero", CacheHabit::ZeroOnly),
        ("codex", "a", CacheHabit::Mixed),
        ("codex", "late", CacheHabit::LateReader),
        ("opencode", "late", CacheHabit::LateReader),
        ("opencode", "a", CacheHabit::ZeroOnly),
        ("pi", "never", CacheHabit::Never),
        ("gemini", "m", CacheHabit::Mixed),
        (ANTIGRAVITY, "a", CacheHabit::Mixed),
        (ANTIGRAVITY, "late", CacheHabit::LateReader),
        (ANTIGRAVITY, "zero", CacheHabit::ZeroOnly),
    ];
    const FIXTURE_BATCHES: u64 = 12;
    const FIXTURE_BASE_MS: i64 = 1_790_812_800_000;
    const FIXTURE_NOW_MS: i64 = FIXTURE_BASE_MS + 3 * RECENT_WINDOW_MS + 3_600_000;

    /// A deterministic generator, so every store built from the fixture holds
    /// the same rows.
    struct Lcg(u64);

    impl Lcg {
        fn below(&mut self, bound: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % bound
        }

        fn index(&mut self, len: usize) -> usize {
            usize::try_from(self.below(u64::try_from(len).unwrap())).unwrap()
        }
    }

    /// One batch of the fixture: steps of random sessions at random times in
    /// three days, on a ten-minute grid so that steps tie and later batches
    /// land before earlier ones. A tenth of them are undated.
    fn fixture_batch(rng: &mut Lcg, batch: u64, count: u64) -> Vec<Step> {
        (0..count)
            .map(|index| {
                let (producer, session, habit) =
                    FIXTURE_SESSIONS[rng.index(FIXTURE_SESSIONS.len())];
                let slot = i64::try_from(rng.below(432)).unwrap();
                let at = (rng.below(10) != 0).then_some(FIXTURE_BASE_MS + slot * 600_000);
                let positive = 1 + rng.below(200_000);
                let cache_read = match habit {
                    CacheHabit::Never => None,
                    CacheHabit::ZeroOnly => (rng.below(4) != 0).then_some(0),
                    CacheHabit::LateReader if batch < 8 => (rng.below(3) != 0).then_some(0),
                    CacheHabit::LateReader | CacheHabit::Mixed => match rng.below(6) {
                        0 => None,
                        1 => Some(0),
                        _ => Some(positive),
                    },
                };
                let input = rng.below(60_000);
                let input = (rng.below(10) != 0).then_some(input);
                let write = rng.below(30_000);
                let write = (rng.below(2) == 0).then_some(write);
                let index = batch * 1_000 + index;
                let counts = counts(input, cache_read, write);
                match (producer, at) {
                    // Some of the producer's calls in these sessions are no
                    // steps, whatever cache they read.
                    (ANTIGRAVITY, Some(at)) if index.is_multiple_of(4) => {
                        payer_call(ANTIGRAVITY, "title", session, index, at, counts)
                    }
                    (ANTIGRAVITY, Some(at)) if index % 4 == 1 => {
                        payer_call("pi", "keep_warm", session, index, at, counts)
                    }
                    (OPENCODE | CLAUDE_CODE, Some(at)) if index.is_multiple_of(8) => {
                        side_call(producer, session, index, at, counts)
                    }
                    // A payer record always has a time.
                    (ANTIGRAVITY, None) => {
                        step(producer, session, index, Some(FIXTURE_BASE_MS), counts)
                    }
                    _ => step(producer, session, index, at, counts),
                }
            })
            .collect()
    }

    /// Give a random event a cache-read measurement after it was recorded, as
    /// a late delivery would: the event keeps its time and cursor. Some are
    /// zero reads and some are scaled counts, which are no plain token count.
    /// Sessions named `never` or `zero` are left alone.
    fn late_measurement(conn: &Connection, rng: &mut Lcg) {
        let keys = conn
            .prepare(
                "SELECT event_key FROM usage_event e WHERE session NOT IN ('never','zero')
                 AND NOT EXISTS (SELECT 1 FROM measurement m WHERE m.event_key=e.event_key
                     AND m.role='cache_read' AND m.unit='token')
                 ORDER BY event_key",
            )
            .unwrap()
            .query_map([], |row| row.get::<_, i64>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        if keys.is_empty() {
            return;
        }
        let key = keys[rng.index(keys.len())];
        let units = i64::try_from(rng.below(3) * rng.below(100_000)).unwrap();
        let exponent = if rng.below(5) == 0 { -3 } else { 0 };
        conn.execute(
            "INSERT INTO measurement (event_key,role,unit,kind,source,quantity_units,quantity_exponent)
             VALUES (?1,'cache_read','token','billed','late',?2,?3)",
            params![key, units, exponent],
        )
        .unwrap();
    }

    /// Record the fixture batch by batch. With `feed`, bring the step feed up
    /// to date after every batch, as the writer does in each transaction, with
    /// the ledger walks when `feed` is `Some(true)`.
    fn record_fixture(conn: &mut Connection, feed: Option<bool>) {
        let mut rng = Lcg(0x5eed);
        for batch in 0..FIXTURE_BATCHES {
            let steps = fixture_batch(&mut rng, batch, 40);
            record(conn, &steps);
            for _ in 0..3 {
                late_measurement(conn, &mut rng);
            }
            if let Some(walk) = feed {
                let hours_left = i64::try_from(FIXTURE_BATCHES - 1 - batch).unwrap();
                let now = FIXTURE_NOW_MS - hours_left * 3_600_000;
                let tx = conn.transaction().unwrap();
                let append = || crate::step_feed::append_changes(&tx, now, &[]).unwrap();
                if walk {
                    walking(append);
                } else {
                    append();
                }
                tx.commit().unwrap();
            }
        }
    }

    fn fixture_store(walk: bool) -> Connection {
        let mut conn = conn();
        record_fixture(&mut conn, Some(walk));
        conn
    }

    fn rows_of(conn: &Connection, sql: &str) -> Vec<Vec<rusqlite::types::Value>> {
        let mut statement = conn.prepare(sql).unwrap();
        let columns = statement.column_count();
        statement
            .query_map([], |row| {
                (0..columns).map(|column| row.get(column)).collect()
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    }

    /// Every served read the projection feeds, serialized as served: steps
    /// windows with and without a cursor, the feed's per-session rows, a
    /// runner step's row, `session_read_cache_through` (whether a step at or
    /// before a cursor read a positive cache count) and the sessions report.
    fn served_reads(conn: &Connection) -> Vec<String> {
        fn json<T: Serialize>(value: &T) -> String {
            serde_json::to_string(value).unwrap()
        }
        let mut out = Vec::new();
        let sessions = FIXTURE_SESSIONS
            .iter()
            .map(|(producer, session, _)| (*producer, *session))
            .chain([("claude-code", "absent"), ("kimi", "a")]);
        for (producer, session) in sessions {
            for limit in [1, 2, 5, 17, 1_000] {
                let reply = steps_from_store(conn, &query(producer, session, limit, None)).unwrap();
                let middle = reply
                    .steps
                    .get(reply.steps.len() / 2)
                    .map(|step| step.cursor);
                out.push(json(&reply));
                let after = steps_from_store(conn, &query(producer, session, limit, middle));
                out.push(json(&after.unwrap()));
            }
            for since in [
                FIXTURE_BASE_MS,
                FIXTURE_BASE_MS + RECENT_WINDOW_MS,
                FIXTURE_BASE_MS + 5 * RECENT_WINDOW_MS / 2,
                FIXTURE_NOW_MS,
            ] {
                let mut steps = Vec::new();
                visit_session_steps_since(
                    conn,
                    producer,
                    session,
                    Origin::CortexKit,
                    since,
                    |step| {
                        steps.push(step);
                        Ok(())
                    },
                )
                .unwrap();
                out.push(json(&steps));
            }
            for at in [FIXTURE_BASE_MS + RECENT_WINDOW_MS + 300_000, FIXTURE_NOW_MS] {
                for cache_read in [Some(0), Some(50_000)] {
                    let row = StepRow {
                        cursor: i64::MAX,
                        step_ref: "announced".into(),
                        occurred_at_ms: at,
                        input: Some(1_000),
                        cache_read,
                        cache_write: None,
                        output: None,
                        reasoning: None,
                        provider: None,
                        model: None,
                        finish: None,
                        context_limit: None,
                        request_body_len: None,
                        several_turns: false,
                    };
                    out.push(json(
                        &unrecorded_step(conn, producer, session, row, &[]).unwrap(),
                    ));
                }
            }
            for through in [0, 50, 200, 400, i64::MAX] {
                let read =
                    session_read_cache_through(conn, producer, session, Origin::CortexKit, through)
                        .unwrap();
                out.push(format!("{producer}/{session} through {through}: {read}"));
            }
        }
        for harness in [
            None,
            Some("claude-code"),
            Some("codex"),
            Some("opencode"),
            Some(ANTIGRAVITY),
        ] {
            for since in [FIXTURE_NOW_MS - RECENT_WINDOW_MS, FIXTURE_BASE_MS] {
                let request = CacheSessionsRequest {
                    origin: Origin::CortexKit,
                    since_ms: Some(since),
                    harness: harness.map(str::to_string),
                    limit: Some(SESSIONS_MAX_LIMIT),
                };
                out.push(json(
                    &cache_sessions(conn, request, FIXTURE_NOW_MS).unwrap(),
                ));
            }
        }
        out
    }

    const FEED_ROWS_SQL: &str = "SELECT feed_cursor,harness,step_ref,source,session,
         committed_at_ms,row_json FROM step_feed ORDER BY feed_cursor";

    /// The step feed and every served cache read are byte-identical whether
    /// the session facts come from the cache-read projection or from the
    /// ledger walks it replaced, over a randomized fixture of several
    /// producers' sessions with late arrivals, tied times, zero reads,
    /// undated steps, late measurements and sessions that never read cache.
    #[test]
    fn projection_reads_serve_exactly_what_the_ledger_walks_served() {
        let walked = fixture_store(true);
        let projected = fixture_store(false);
        let feed = rows_of(&projected, FEED_ROWS_SQL);
        assert!(
            feed.len() > 150,
            "the fixture feeds many rows: {}",
            feed.len()
        );
        assert_eq!(rows_of(&walked, FEED_ROWS_SQL), feed, "the step feed");
        assert_eq!(
            rows_of(&walked, "SELECT * FROM step_feed_state"),
            rows_of(&projected, "SELECT * FROM step_feed_state"),
        );
        let reference = walking(|| served_reads(&projected));
        assert_eq!(served_reads(&projected), reference, "the served reads");
        assert_eq!(served_reads(&walked), reference);

        // The fixture reaches the cases the projection must get right.
        let mut verdicts = std::collections::BTreeSet::new();
        let mut undated = 0;
        for (producer, session, _) in FIXTURE_SESSIONS {
            let reply =
                steps_from_store(&projected, &query(producer, session, 1_000, None)).unwrap();
            verdicts.extend(reply.steps.iter().map(|step| step.verdict));
            undated += reply.undated_steps;
        }
        assert!(undated > 0);
        for verdict in [
            Verdict::ColdStart,
            Verdict::Stable,
            Verdict::Bust,
            Verdict::FullBust,
            Verdict::Unknown,
        ] {
            assert!(verdicts.contains(&verdict), "{verdict:?} in {verdicts:?}");
        }
        let sessions = rows_of(
            &projected,
            "SELECT producer,session,first_positive_cursor IS NOT NULL FROM cache_read_session
             ORDER BY producer,session",
        );
        let text = |value: &str| rusqlite::types::Value::Text(value.into());
        let flag = |value: bool| rusqlite::types::Value::Integer(i64::from(value));
        assert!(
            sessions.contains(&vec![text("claude-code"), text("zero"), flag(false)]),
            "a session of zero reads has baselines but never read cache: {sessions:?}"
        );
        assert!(sessions.contains(&vec![text("codex"), text("late"), flag(true)]));
        assert!(
            !sessions.iter().any(|row| row[1] == text("never")),
            "a session without cache reads has no row"
        );
    }

    fn projection_rows(conn: &Connection) -> Vec<Vec<rusqlite::types::Value>> {
        let mut rows = rows_of(
            conn,
            "SELECT producer,session,first_positive_cursor FROM cache_read_session
             ORDER BY producer,session",
        );
        rows.extend(rows_of(
            conn,
            "SELECT c.producer,c.session,r.occurred_at_ms,r.event_key,r.cursor
             FROM cache_read_step r JOIN cache_read_session c USING (session_id)
             ORDER BY c.producer,c.session,r.occurred_at_ms,r.event_key",
        ));
        rows
    }

    /// Upgrading a store backfills the projection with exactly the rows the
    /// trigger keeps on a store that recorded the same history after the
    /// upgrade, and the upgraded store's reads match the ledger walks.
    #[test]
    fn the_projection_migration_backfills_what_the_trigger_maintains() {
        let position = projection_position();
        let mut upgraded = Connection::open_in_memory().unwrap();
        initialize_connection(&upgraded).unwrap();
        // Today's recorder needs the event columns through version 50. Defer
        // only the cache projection until after recording. In particular, 48
        // and 49 replace summary_cell before 50 adds its runner column.
        let through_recorder = MIGRATIONS.partition_point(|m| m.version <= 50);
        assert!(position < through_recorder);
        for (index, migration) in MIGRATIONS[..through_recorder].iter().enumerate() {
            if index != position {
                upgraded.execute_batch(migration.statements).unwrap();
            }
        }
        record_fixture(&mut upgraded, None);
        upgraded
            .execute_batch(MIGRATIONS[position].statements)
            .unwrap();
        for migration in &MIGRATIONS[through_recorder..] {
            upgraded.execute_batch(migration.statements).unwrap();
        }
        let mut maintained = conn();
        record_fixture(&mut maintained, None);
        let rows = projection_rows(&upgraded);
        assert!(rows.len() > 200, "{}", rows.len());
        assert_eq!(rows, projection_rows(&maintained));
        assert_eq!(served_reads(&upgraded), walking(|| served_reads(&upgraded)));
    }

    /// One zero cache read, then `history` steps that report no cache read:
    /// the session has a baseline only at its very start and never read its
    /// cache. The feed is caught up through the history.
    fn cache_free_history(history: u64) -> Connection {
        let mut conn = conn();
        let mut steps = vec![step(
            "claude-code",
            "s",
            0,
            Some(FIXTURE_BASE_MS),
            counts(Some(10), Some(0), None),
        )];
        steps.extend((1..=history).map(|index| {
            let at = FIXTURE_BASE_MS + i64::try_from(index).unwrap() * 1_000;
            step(
                "claude-code",
                "s",
                index,
                Some(at),
                counts(Some(10), None, None),
            )
        }));
        record(&mut conn, &steps);
        crate::step_feed::append_changes(&conn, FIXTURE_BASE_MS + RECENT_WINDOW_MS, &[]).unwrap();
        conn
    }

    thread_local! {
        static BIGGEST_STEP_BATCH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    pub(super) fn note_step_batch(size: usize) {
        BIGGEST_STEP_BATCH.set(BIGGEST_STEP_BATCH.get().max(size));
    }

    #[test]
    fn a_busy_cache_session_streams_its_summary_and_first_positive_feed_replay() {
        let history = 2_000;
        let mut conn = cache_free_history(history);
        let now = FIXTURE_BASE_MS + 5_000_000;
        record(
            &mut conn,
            &[step(
                "claude-code",
                "s",
                history + 1,
                Some(now),
                counts(Some(10), Some(20), None),
            )],
        );
        BIGGEST_STEP_BATCH.set(0);
        let (appended, feed_steps) = vm_steps(&conn, || {
            let tx = conn.unchecked_transaction().unwrap();
            let count = crate::step_feed::append_changes(&tx, now, &[]).unwrap();
            tx.commit().unwrap();
            count
        });
        let feed_batch = BIGGEST_STEP_BATCH.replace(0);
        let (reply, report_steps) = vm_steps(&conn, || {
            cache_sessions(
                &conn,
                CacheSessionsRequest {
                    origin: Origin::CortexKit,
                    limit: Some(1),
                    since_ms: Some(FIXTURE_BASE_MS),
                    harness: Some("claude-code".into()),
                },
                now,
            )
            .unwrap()
        });
        let report_batch = BIGGEST_STEP_BATCH.replace(0);
        eprintln!(
            "cache session: feed {feed_steps} VM steps, {feed_batch} rows at peak; \
             summary {report_steps} VM steps, {report_batch} rows at peak"
        );
        assert_eq!(appended, 2, "one correction and the new positive step");
        assert_eq!(reply.sessions.len(), 1);
        let summary = &reply.sessions[0];
        assert_eq!(summary.steps, history + 2);
        assert_eq!(summary.busts, 0);
        assert_eq!(summary.hit_ratio, Some(0.5));
        assert_eq!(summary.last_activity_ms, now);
        assert_eq!((feed_batch, report_batch), (1, 1));
    }

    /// VM steps of the cache reads for one new step of a session like
    /// [`cache_free_history`]'s: adding it to the step feed, serving its newest ten steps, and the sessions report.
    fn new_step_cost(history: u64) -> [u64; 3] {
        let mut conn = cache_free_history(history);
        let new = step(
            "claude-code",
            "s",
            history + 1,
            Some(FIXTURE_NOW_MS - 60_000),
            counts(Some(10), None, None),
        );
        record(&mut conn, &[new]);
        let (appended, feed) = vm_steps(&conn, || {
            crate::step_feed::append_changes(&conn, FIXTURE_NOW_MS, &[]).unwrap()
        });
        assert_eq!(appended, 1);
        let (reply, steps) = vm_steps(&conn, || {
            steps_from_store(&conn, &query("claude-code", "s", 10, None)).unwrap()
        });
        assert_eq!(reply.steps.len(), 10);
        let (sessions, report) = vm_steps(&conn, || {
            let request = CacheSessionsRequest {
                origin: Origin::CortexKit,
                since_ms: None,
                harness: None,
                limit: None,
            };
            cache_sessions(&conn, request, FIXTURE_NOW_MS).unwrap()
        });
        assert_eq!(sessions.sessions.len(), 1);
        [feed, steps, report]
    }

    /// A session that reported no cache read for a long time costs the same
    /// to publish and to serve however long that time was. The ledger walks
    /// the projection replaced grew with it: they looked back through every
    /// earlier step for the baseline and for a positive read.
    #[test]
    fn a_session_without_cache_reads_costs_the_same_whatever_its_history() {
        let short = new_step_cost(100);
        let long = new_step_cost(2_000);
        let walked_short = walking(|| new_step_cost(100));
        let walked_long = walking(|| new_step_cost(2_000));
        println!(
            "VM steps [feed, steps, sessions] at 100 / 2,000 earlier steps: \
             projection {short:?} / {long:?}, ledger walk {walked_short:?} / {walked_long:?}"
        );
        assert_eq!(short, long, "the earlier history costs nothing");
        for (short, long) in walked_short.iter().zip(walked_long) {
            assert!(
                long > short * 5,
                "the walks grew with history: {short} -> {long}"
            );
        }
    }

    fn explain(conn: &Connection, sql: &str) -> String {
        let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let values = [
            rusqlite::types::Value::Text("long".into()),
            rusqlite::types::Value::Text("claude-code".into()),
            rusqlite::types::Value::Integer(500_000),
            rusqlite::types::Value::Integer(500),
        ];
        let count = statement.parameter_count();
        statement
            .query_map(rusqlite::params_from_iter(&values[..count]), |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn cache_steps_estimated_lookup_seeks_only_the_page() {
        let cost = |history| {
            let conn = cache_free_history(history);
            conn.execute(
                "INSERT INTO measurement_estimate SELECT event_key,role,unit
                 FROM measurement WHERE role='input'",
                [],
            )
            .unwrap();
            let mut statement = conn
                .prepare(&format!("EXPLAIN QUERY PLAN {STEP_ESTIMATES_SQL}"))
                .unwrap();
            let plan = statement
                .query_map(["[1]"], |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
                .join("\n");
            assert!(plan.contains("SCAN p VIRTUAL TABLE"), "{plan}");
            assert!(
                plan.contains("SEARCH s USING INTEGER PRIMARY KEY"),
                "{plan}"
            );
            assert!(
                plan.contains("SEARCH x USING PRIMARY KEY (event_key=?)"),
                "{plan}"
            );
            assert!(plan.contains("SEARCH m USING INDEX"), "{plan}");
            assert_eq!(plan.matches("SCAN ").count(), 1, "{plan}");
            // Filling the feed ran the same cached statement once per step.
            conn.prepare_cached(STEP_ESTIMATES_SQL)
                .unwrap()
                .reset_status(rusqlite::StatementStatus::VmStep);
            let reply = steps_from_store(&conn, &query("claude-code", "s", 10, None)).unwrap();
            assert_eq!(reply.steps.len(), 10);
            let steps = conn
                .prepare_cached(STEP_ESTIMATES_SQL)
                .unwrap()
                .get_status(rusqlite::StatementStatus::VmStep);
            println!("{history} older steps: {steps} VM steps\n{plan}");
            steps
        };
        let short = cost(100);
        assert!(short > 0);
        assert_eq!(short, cost(2_000));
    }

    /// The baseline is one backwards seek in the session's cache-read steps
    /// and the positive-read checks one probe of its session row; none of
    /// them reads the session's events in the ledger.
    #[test]
    fn projection_reads_seek_the_projection_keys() {
        let conn = long_session_store();
        let baseline = explain(&conn, PRODUCER_SQL.baseline);
        println!(
            "baseline plan:\n{baseline}\nwalk plan:\n{}",
            explain(&conn, PRODUCER_WALK_SQL.baseline)
        );
        assert!(
            baseline.contains("SEARCH r USING PRIMARY KEY (session_id=? AND occurred_at_ms<?)"),
            "{baseline}"
        );
        assert!(
            baseline.contains(
                "SEARCH c USING COVERING INDEX sqlite_autoindex_cache_read_session_1 \
                 (producer=? AND session=?)"
            ),
            "{baseline}"
        );
        assert!(
            baseline.contains("SEARCH e USING INTEGER PRIMARY KEY (rowid=?)"),
            "{baseline}"
        );
        assert!(!baseline.contains("usage_event_session_time"), "{baseline}");
        assert!(!baseline.contains("TEMP B-TREE"), "{baseline}");
        for sql in [PRODUCER_SQL.reads_cache, PRODUCER_SQL.read_cache_through] {
            let plan = explain(&conn, sql);
            assert!(
                plan.contains(
                    "SEARCH cache_read_session USING INDEX sqlite_autoindex_cache_read_session_1 \
                     (producer=? AND session=?)"
                ),
                "{plan}"
            );
            assert!(!plan.contains("usage_event"), "{plan}");
            assert!(!plan.contains("measurement"), "{plan}");
        }
    }

    /// The statement ingest records a measurement with.
    const INGEST_MEASUREMENT_SQL: &str = "INSERT INTO measurement (
             event_key,role,unit,kind,source,quantity_units,quantity_exponent
         ) VALUES ((SELECT event_key FROM usage_event WHERE event_id=?1),?2,?3,?4,?5,?6,?7)";

    /// VM steps of recording the measurements of one Claude Code call, the
    /// projection trigger's work included, after `history` calls of its
    /// session.
    fn measurement_cost(history: u64, trigger: bool) -> u64 {
        let mut conn = conn();
        if !trigger {
            conn.execute_batch("DROP TRIGGER cache_read_projection")
                .unwrap();
        }
        let steps = (0..history)
            .map(|index| {
                let at = FIXTURE_BASE_MS + i64::try_from(index).unwrap() * 1_000;
                step(
                    "claude-code",
                    "s",
                    index,
                    Some(at),
                    counts(Some(1), Some(index), Some(2)),
                )
            })
            .collect::<Vec<_>>();
        record(&mut conn, &steps);
        let tx = conn.transaction().unwrap();
        let request = EventRecordRequest {
            session: Some("s".into()),
            occurred_at_ms: Some(FIXTURE_NOW_MS),
            ..cc_request("new")
        };
        record_event_in_tx(&tx, &request, 1, DeliveryPath::Read).unwrap();
        let event_id: String = tx
            .query_row(
                "SELECT event_id FROM usage_event WHERE producer_ref='new'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let mut insert = tx.prepare(INGEST_MEASUREMENT_SQL).unwrap();
        for (role, unit, units) in [
            ("input", "token", 10),
            ("cache_read", "token", 20_000),
            ("cache_write", "token_cache_5m", 30),
            ("cache_write", "token_cache_1h", 30),
            ("output", "token", 7),
        ] {
            insert
                .execute(params![event_id, role, unit, "billed", "x", units, 0])
                .unwrap();
        }
        u64::try_from(insert.get_status(rusqlite::StatementStatus::VmStep)).unwrap()
    }

    /// Keeping the projection adds a fixed amount of work to recording a
    /// call, whatever the session's history.
    #[test]
    fn the_projection_trigger_costs_the_same_whatever_the_history() {
        let short = measurement_cost(10, true);
        let long = measurement_cost(1_000, true);
        let without = measurement_cost(10, false);
        println!(
            "VM steps recording one call's five measurements: {without} without the \
             trigger, {short} with it after 10 calls, {long} after 1,000"
        );
        assert_eq!(short, long);
        assert!(short > without);
    }
}
