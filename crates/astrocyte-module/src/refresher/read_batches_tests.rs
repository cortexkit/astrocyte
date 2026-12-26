use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use super::{BatchLimits, RecentFirst};
use crate::refresher::claude_code_source::ClaudeCodeSource;
use crate::refresher::codex_source::CodexSource;
use crate::refresher::gemini_source::GeminiSource;
use crate::refresher::harness_drain::HarnessSource;
use crate::refresher::jsonl_schedule::{after_next_stat, disarm_after_stat};
use crate::refresher::kimi_source::KimiSource;
use crate::refresher::omp_source::OmpSource;
use crate::refresher::pi_source::PiSource;
use crate::state::{test_state, SharedState};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Pi,
    Claude,
    Codex,
    Omp,
    Kimi,
    Gemini,
}

const KINDS: [Kind; 6] = [
    Kind::Pi,
    Kind::Claude,
    Kind::Codex,
    Kind::Omp,
    Kind::Kimi,
    Kind::Gemini,
];

impl Kind {
    fn key(self) -> &'static str {
        match self {
            Self::Pi => "pi",
            Self::Claude => "claude-code",
            Self::Codex => "codex",
            Self::Omp => "omp",
            Self::Kimi => "kimi",
            Self::Gemini => "gemini",
        }
    }

    /// A reader with an empty memory, as after a restart.
    fn open(self, root: &Path, limits: BatchLimits) -> Box<dyn HarnessSource> {
        macro_rules! open {
            ($source:ident) => {{
                let mut source = $source::at(root);
                source.pass.limits = limits;
                Box::new(source)
            }};
        }
        match self {
            Self::Pi => open!(PiSource),
            Self::Claude => open!(ClaudeCodeSource),
            Self::Codex => open!(CodexSource),
            Self::Omp => open!(OmpSource),
            Self::Kimi => open!(KimiSource),
            Self::Gemini => open!(GeminiSource),
        }
    }
}

const fn limits(records: usize, work: Duration) -> BatchLimits {
    BatchLimits {
        records,
        bytes: u64::MAX,
        work,
    }
}

/// Stops after every file.
const PIECES: BatchLimits = limits(usize::MAX, Duration::ZERO);

/// SplitMix64: the scenarios must be the same on every machine.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound).unwrap()).unwrap()
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }
}

/// One line of a transcript.
#[derive(Debug, Clone)]
enum Line {
    Call {
        id: String,
        input: usize,
        second: usize,
        finish: &'static str,
    },
    /// Not a record of any harness.
    Damaged,
    /// Real usage that contradicts itself, in the harnesses that check it.
    Impossible { id: String },
    /// One more line of a Claude Code call that its file already holds.
    Late {
        id: String,
        input: usize,
        second: usize,
        change: Change,
    },
    /// Claude Code compacted the transcript; copies of older calls follow.
    Compaction,
}

/// How a late line differs from the call's first one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    Nothing,
    MoreOutput,
    LessOutput,
    NoStopReason,
    OtherStopReason,
    EarlierTime,
    OtherMessage,
    /// The copy a compaction writes: no usage.
    Emptied,
}

impl Change {
    const ALL: [Self; 8] = [
        Self::Nothing,
        Self::MoreOutput,
        Self::LessOutput,
        Self::NoStopReason,
        Self::OtherStopReason,
        Self::EarlierTime,
        Self::OtherMessage,
        Self::Emptied,
    ];
}

#[derive(Debug, Clone)]
struct Transcript {
    path: PathBuf,
    session: String,
    /// Pi's header time in minutes, or a header without one.
    minute: Option<usize>,
    cwd: String,
    lines: Vec<Line>,
}

impl Transcript {
    fn call_line(&self, kind: Kind, total: &mut usize, line: &Line) -> String {
        let (id, input, second, finish) = match line {
            Line::Compaction => {
                return "{\"type\":\"system\",\"subtype\":\"compact_boundary\",\"timestamp\":\"2026-09-02T00:00:00Z\"}\n".into()
            }
            Line::Late {
                id,
                input,
                second,
                change,
            } => return self.late_line(id, *input, *second, *change),
            Line::Damaged => return "{\"type\": oops\n".into(),
            Line::Impossible { id } => {
                return match kind {
                    Kind::Pi => format!("{{\"type\":\"message\",\"id\":\"e-{id}\",\"timestamp\":\"2026-09-01T00:00:01Z\",\"message\":{{\"role\":\"assistant\",\"provider\":\"anthropic\",\"model\":\"claude-sonnet-4\",\"responseId\":\"{id}\",\"usage\":{{\"input\":5,\"output\":2,\"reasoning\":7}}}}}}\n"),
                    _ => String::new(),
                }
            }
            Line::Call {
                id,
                input,
                second,
                finish,
            } => (id, *input, *second, *finish),
        };
        let time = format!(
            "2026-09-01T{:02}:{:02}:{:02}Z",
            second / 3600,
            second / 60 % 60,
            second % 60
        );
        let (session, cwd) = (&self.session, &self.cwd);
        *total += input;
        match kind {
            Kind::Pi => format!("{{\"type\":\"message\",\"id\":\"e-{id}\",\"timestamp\":\"{time}\",\"message\":{{\"role\":\"assistant\",\"provider\":\"anthropic\",\"model\":\"claude-sonnet-4\",\"responseId\":\"{id}\",\"stopReason\":\"{finish}\",\"usage\":{{\"input\":{input},\"output\":7}}}}}}\n"),
            Kind::Omp => format!("{{\"type\":\"message\",\"id\":\"{id}\",\"timestamp\":\"{time}\",\"message\":{{\"role\":\"assistant\",\"provider\":\"openai-codex\",\"model\":\"gpt-5\",\"usage\":{{\"input\":{input},\"output\":7}},\"stopReason\":\"stop\",\"responseId\":\"resp-{id}\"}}}}\n"),
            Kind::Claude => format!("{{\"type\":\"assistant\",\"timestamp\":\"{time}\",\"requestId\":\"{id}\",\"sessionId\":\"{session}\",\"cwd\":\"{cwd}\",\"message\":{{\"id\":\"msg-{id}\",\"model\":\"claude-sonnet-4\",\"stop_reason\":\"end_turn\",\"usage\":{{\"input_tokens\":{input},\"output_tokens\":7}}}}}}\n"),
            Kind::Codex => {
                let usage = |input: usize| format!("{{\"input_tokens\":{input},\"cached_input_tokens\":0,\"output_tokens\":7,\"reasoning_output_tokens\":0}}");
                format!("{{\"timestamp\":\"{time}\",\"type\":\"event_msg\",\"payload\":{{\"type\":\"task_started\",\"turn_id\":\"{id}\"}}}}\n{{\"type\":\"turn_context\",\"payload\":{{\"turn_id\":\"{id}\",\"model\":\"gpt-5\"}}}}\n{{\"timestamp\":\"{time}\",\"type\":\"event_msg\",\"payload\":{{\"type\":\"token_count\",\"info\":{{\"total_token_usage\":{},\"last_token_usage\":{}}}}}}}\n", usage(*total), usage(input))
            }
            Kind::Kimi => format!("{{\"timestamp\":{}.5,\"message\":{{\"type\":\"StatusUpdate\",\"payload\":{{\"token_usage\":{{\"input_other\":{input},\"output\":7,\"input_cache_read\":0,\"input_cache_creation\":0}},\"message_id\":\"{id}\"}}}}}}\n", 1_771_258_960 + second),
            Kind::Gemini => format!("{{\"id\":\"{id}\",\"timestamp\":\"{time}\",\"type\":\"gemini\",\"tokens\":{{\"input\":{input},\"output\":7,\"cached\":0,\"thoughts\":0,\"tool\":0}},\"model\":\"gemini-3-flash-preview\"}}\n"),
        }
    }

    fn late_line(&self, id: &str, input: usize, second: usize, change: Change) -> String {
        let (session, cwd) = (&self.session, &self.cwd);
        let day = if change == Change::EarlierTime {
            "08-31"
        } else {
            "09-01"
        };
        let time = format!(
            "2026-{day}T{:02}:{:02}:{:02}Z",
            second / 3600,
            second / 60 % 60,
            second % 60
        );
        let output = match change {
            Change::MoreOutput => 9,
            Change::LessOutput => 5,
            _ => 7,
        };
        let stop = match change {
            Change::NoStopReason => "null",
            Change::OtherStopReason => "\"max_tokens\"",
            _ => "\"end_turn\"",
        };
        let message = if change == Change::OtherMessage {
            "other"
        } else {
            "msg"
        };
        let usage = if change == Change::Emptied {
            "\"input_tokens\":0,\"output_tokens\":0,\"cache_read_input_tokens\":0,\"cache_creation_input_tokens\":0".to_string()
        } else {
            format!("\"input_tokens\":{input},\"output_tokens\":{output}")
        };
        format!("{{\"type\":\"assistant\",\"timestamp\":\"{time}\",\"requestId\":\"{id}\",\"sessionId\":\"{session}\",\"cwd\":\"{cwd}\",\"message\":{{\"id\":\"{message}-{id}\",\"model\":\"claude-sonnet-4\",\"stop_reason\":{stop},\"usage\":{{{usage}}}}}}}\n")
    }

    fn text(&self, kind: Kind) -> String {
        let (session, cwd) = (&self.session, &self.cwd);
        let mut total = 0;
        let is_document = self.path.extension().is_some_and(|it| it == "json");
        if is_document {
            let messages: Vec<_> = self
                .lines
                .iter()
                .filter(|line| matches!(line, Line::Call { .. }))
                .map(|line| self.call_line(kind, &mut total, line))
                .collect();
            return format!(
                "{{\"sessionId\":\"{session}\",\"projectHash\":\"p\",\"messages\":[{}]}}",
                messages.join(",")
            );
        }
        let header = match kind {
            Kind::Pi | Kind::Omp => {
                let time = self.minute.map_or_else(String::new, |minute| {
                    format!(",\"timestamp\":\"2026-08-01T00:{minute:02}:00Z\"")
                });
                format!("{{\"type\":\"title\"}}\n{{\"type\":\"session\",\"version\":3,\"id\":\"{session}\",\"cwd\":\"{cwd}\"{time}}}\n")
            }
            Kind::Codex => format!("{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{session}\",\"cwd\":\"{cwd}\",\"model_provider\":\"openai\"}}}}\n"),
            Kind::Gemini => format!("{{\"sessionId\":\"{session}\",\"projectHash\":\"p\",\"kind\":\"main\"}}\n"),
            Kind::Claude | Kind::Kimi => String::new(),
        };
        let mut text = header;
        for line in &self.lines {
            text.push_str(&self.call_line(kind, &mut total, line));
        }
        text
    }

    fn save(&self, kind: Kind) {
        std::fs::create_dir_all(self.path.parent().unwrap()).unwrap();
        std::fs::write(&self.path, self.text(kind)).unwrap();
    }
}

/// A harness's transcripts and how they change between two passes.
struct Scenario {
    kind: Kind,
    root: PathBuf,
    random: Random,
    files: Vec<Transcript>,
    calls: usize,
}

impl Scenario {
    fn new(kind: Kind, root: &Path, seed: u64) -> Self {
        Self {
            kind,
            root: root.to_path_buf(),
            random: Random(seed),
            files: Vec::new(),
            calls: 0,
        }
    }

    fn new_call(&mut self) -> Line {
        self.calls += 1;
        Line::Call {
            id: format!("call-{}", self.calls),
            input: 10 + self.random.below(50),
            second: self.random.below(80_000),
            finish: ["stop", "toolUse"][self.random.below(2)],
        }
    }

    /// The same call reported with another token count.
    fn contradicted(&mut self, line: Line) -> Line {
        match line {
            Line::Call {
                id, second, finish, ..
            } => {
                self.calls += 1;
                Line::Call {
                    id,
                    input: 1_000 + self.calls,
                    second,
                    finish,
                }
            }
            other => other,
        }
    }

    fn new_lines(&mut self) -> Vec<Line> {
        let mut lines = Vec::new();
        for _ in 0..self.random.below(4) {
            if self.random.chance(10) {
                lines.push(Line::Damaged);
            }
            if self.random.chance(10) {
                self.calls += 1;
                let id = format!("bad-{}", self.calls);
                lines.push(Line::Impossible { id });
            }
            let call = self.new_call();
            lines.push(call);
        }
        lines
    }

    /// More lines of calls that Claude Code wrote into this file before.
    fn late_lines(&mut self, index: usize) -> Vec<Line> {
        if self.kind != Kind::Claude {
            return Vec::new();
        }
        let mut lines = Vec::new();
        if self.random.chance(30) {
            lines.push(Line::Compaction);
        }
        for line in self.files[index].lines.clone() {
            let Line::Call {
                id, input, second, ..
            } = line
            else {
                continue;
            };
            if self.random.chance(40) {
                let change = if self.random.chance(50) {
                    Change::Nothing
                } else {
                    Change::ALL[self.random.below(Change::ALL.len())]
                };
                lines.push(Line::Late {
                    id,
                    input,
                    second,
                    change,
                });
            }
        }
        lines
    }

    /// Some lines of another transcript, a few of them changed.
    fn copied_lines(&mut self) -> Vec<Line> {
        if self.files.is_empty() {
            return Vec::new();
        }
        let source = self.random.below(self.files.len());
        let mut lines = self.files[source].lines.clone();
        lines.truncate(1 + self.random.below(lines.len().max(1)));
        lines
            .into_iter()
            .map(|line| {
                if self.random.chance(15) {
                    self.contradicted(line)
                } else if let (
                    true,
                    Line::Call {
                        id, input, second, ..
                    },
                ) = (self.random.chance(15), &line)
                {
                    Line::Call {
                        id: id.clone(),
                        input: *input,
                        second: *second,
                        finish: "aborted",
                    }
                } else {
                    line
                }
            })
            .collect()
    }

    fn add_file(&mut self) {
        let number = self.files.len();
        // Names in random order, so path order says nothing about rank.
        let name = format!("{:04x}-{number}", self.random.below(0x1_0000));
        let origin = (!self.files.is_empty()).then(|| {
            let index = self.random.below(self.files.len());
            self.files[index].clone()
        });
        let same_session = origin.is_some() && self.random.chance(30);
        let session = match &origin {
            Some(origin) if same_session => origin.session.clone(),
            _ => format!("session-{:04x}-{number}", self.random.below(0x1_0000)),
        };
        let minute = match &origin {
            Some(origin) if same_session => origin.minute,
            _ => (!self.random.chance(15)).then(|| self.random.below(60)),
        };
        let relative = match self.kind {
            Kind::Kimi => format!("{name}/{session}/wire.jsonl"),
            Kind::Codex => format!("sessions/{name}.jsonl"),
            Kind::Gemini if number.is_multiple_of(3) => format!("p/chats/session-{name}.json"),
            Kind::Gemini => format!("p/chats/session-{name}.jsonl"),
            _ => format!("project/{name}.jsonl"),
        };
        let mut lines = match &origin {
            Some(origin) if same_session && self.kind == Kind::Claude => origin.lines.clone(),
            _ if self.random.chance(60) => self.copied_lines(),
            _ => Vec::new(),
        };
        lines.extend(self.new_lines());
        let file = Transcript {
            path: self.root.join(relative),
            session,
            minute,
            // A session that Claude Code resumes in a new file repeats its
            // earlier lines there, from the same folder.
            cwd: match &origin {
                Some(origin) if same_session && self.kind == Kind::Claude => origin.cwd.clone(),
                _ => format!("/work/{}", self.random.below(3)),
            },
            lines,
        };
        file.save(self.kind);
        self.files.push(file);
    }

    fn grow_files(&mut self) {
        for index in 0..self.files.len() {
            if !self.random.chance(35) {
                continue;
            }
            let mut lines = if self.random.chance(40) {
                self.copied_lines()
            } else {
                Vec::new()
            };
            lines.extend(self.new_lines());
            lines.extend(self.late_lines(index));
            self.files[index].lines.extend(lines);
            self.files[index].save(self.kind);
        }
    }

    #[cfg(unix)]
    fn set_readable(&self, index: usize, readable: bool) {
        use std::os::unix::fs::PermissionsExt;
        let mode = if readable { 0o600 } else { 0 };
        std::fs::set_permissions(
            &self.files[index].path,
            std::fs::Permissions::from_mode(mode),
        )
        .unwrap();
    }
}

/// Everything a reader left in the ledger. Integer ids and the times at which
/// this module saw a row depend on when a pass ran, not on what it read.
fn ledger(state: &SharedState) -> BTreeSet<String> {
    use std::fmt::Write;
    let dump = |conn: &rusqlite::Connection| -> rusqlite::Result<BTreeSet<String>> {
        let mut rows = BTreeSet::new();
        for (table, sql) in [
            ("event", "SELECT * FROM usage_event"),
            ("measurement", "SELECT e.event_id,m.* FROM measurement m JOIN usage_event e USING(event_key)"),
            ("detail", "SELECT e.event_id,d.* FROM step_detail d JOIN usage_event e USING(event_key)"),
            ("message", "SELECT e.event_id,d.* FROM step_message d JOIN usage_event e USING(event_key)"),
            ("quarantine", "SELECT e.event_id,r.incoming_payload FROM rejected_delivery r LEFT JOIN usage_event e ON e.event_key=r.stored_event_key"),
            ("set aside", "SELECT source_key,locator,reason FROM set_aside_record"),
        ] {
            let mut statement = conn.prepare(sql)?;
            let columns: Vec<(usize, String)> = statement
                .column_names()
                .enumerate()
                .filter(|(_, name)| !matches!(*name, "event_key" | "recorded_at_ms"))
                .map(|(index, name)| (index, name.to_string()))
                .collect();
            let mut found = statement.query([])?;
            while let Some(row) = found.next()? {
                let mut text = table.to_string();
                for (index, name) in &columns {
                    use rusqlite::types::ValueRef;
                    // Printing bytes one by one would take most of the test.
                    match row.get_ref(*index)? {
                        ValueRef::Text(value) => {
                            let value = std::str::from_utf8(value).unwrap();
                            write!(text, " {name}={value:?}").unwrap();
                        }
                        value => write!(text, " {name}={value:?}").unwrap(),
                    }
                }
                // Equal rows are one row in this set, so none may be equal.
                assert!(rows.insert(text.clone()), "duplicate {text}");
            }
        }
        Ok(rows)
    };
    state
        .with_conn(|conn| dump(conn).map_err(|error| error.to_string()))
        .unwrap()
}

fn count(state: &SharedState, sql: &str) -> i64 {
    state
        .with_conn(|conn| {
            conn.query_row(sql, [], |row| row.get(0))
                .map_err(|error| error.to_string())
        })
        .unwrap()
}

fn events(state: &SharedState) -> i64 {
    count(state, "SELECT COUNT(*) FROM usage_event")
}

/// `(last success, pending)` of one source.
fn progress(state: &SharedState, kind: Kind) -> (Option<i64>, bool) {
    state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT last_success_ms,pending_unknown FROM source_runtime WHERE source_key=?1",
                [kind.key()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap()
}

/// Drain until no history is unread, but not forever: a reader that never says
/// so must fail its test, not hang it.
fn read_everything(source: &dyn HarnessSource, state: &SharedState, now: i64) {
    let never = AtomicBool::new(false);
    for _ in 0..100 {
        source.drain_for_health(state, now, &never).unwrap();
        if !source.has_unread_history() {
            return;
        }
    }
    panic!("history is still unread after 100 drains");
}

/// Let the ledger take `more` further events and then refuse every write.
fn refuse_events_after(state: &SharedState, more: usize) {
    let full = events(state) + i64::try_from(more).unwrap();
    state
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "CREATE TRIGGER ledger_full BEFORE INSERT ON usage_event
                 WHEN (SELECT COUNT(*) FROM usage_event)>={full}
                 BEGIN SELECT RAISE(ABORT,'ledger full'); END;"
            ))
            .map_err(|error| error.to_string())
        })
        .unwrap();
}

fn accept_events(state: &SharedState) {
    state
        .with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER IF EXISTS ledger_full")
                .map_err(|error| error.to_string())
        })
        .unwrap();
}

/// What interrupted the batched passes of one run.
#[derive(Debug, Default)]
struct Interruptions {
    paused: usize,
    failed: usize,
    stopped: usize,
    restarted: usize,
    unreadable: usize,
}

/// A reader whose passes are cut, stopped, refused and restarted.
struct Interrupted<'a> {
    kind: Kind,
    root: &'a Path,
    state: SharedState,
    source: Box<dyn HarnessSource>,
    random: Random,
    may_restart: bool,
    seen: &'a mut Interruptions,
}

impl Interrupted<'_> {
    fn any_limits(random: &mut Random) -> BatchLimits {
        let records = 1 + random.below(6);
        let work = [Duration::MAX, Duration::ZERO][random.below(2)];
        match random.below(4) {
            // Parts of a few lines, also between calls.
            0 => BatchLimits {
                records: usize::MAX,
                bytes: 1 + u64::try_from(random.below(900)).unwrap(),
                work,
            },
            1 => PIECES,
            _ => limits(records, work),
        }
    }

    fn restart(&mut self) {
        self.source = self
            .kind
            .open(self.root, Self::any_limits(&mut self.random));
        self.seen.restarted += 1;
    }

    /// Drain until one pass is complete. `blocked` says that some file can't be
    /// read.
    fn finish_pass(&mut self, now: i64, blocked: bool) {
        let stop = Arc::new(AtomicBool::new(false));
        for attempt in 0.. {
            assert!(attempt < 1_000, "{:?}: the pass does not end", self.kind);
            let accident = self.random.below(8);
            match accident {
                0 => refuse_events_after(&self.state, self.random.below(5)),
                1 => {
                    let stop = Arc::clone(&stop);
                    after_next_stat(move || stop.store(true, Ordering::Relaxed));
                }
                2 if self.may_restart => self.restart(),
                _ => {}
            }
            let result = self.source.drain_for_health(&self.state, now, &stop);
            accept_events(&self.state);
            disarm_after_stat();
            stop.store(false, Ordering::Relaxed);
            let unread = self.source.has_unread_history();
            match result {
                Ok(_) if unread => {
                    self.seen.paused += 1;
                    let (success, pending) = progress(&self.state, self.kind);
                    assert!(pending, "{:?}: history is still unread", self.kind);
                    assert!(blocked || success == Some(now), "{:?}", self.kind);
                }
                Ok(_) => return,
                Err(_) => {
                    assert!(!unread, "a failed drain must wait for the next tick");
                    match accident {
                        0 => self.seen.failed += 1,
                        1 => self.seen.stopped += 1,
                        _ => panic!("{:?}: only accidents may fail", self.kind),
                    }
                }
            }
        }
    }
}

/// The scenarios of a run. A few are enough to meet every kind of interruption,
/// and each one migrates two ledgers. `ASTROCYTE_BATCH_SEEDS=0..60` runs more.
fn seeds() -> std::ops::Range<u64> {
    std::env::var("ASTROCYTE_BATCH_SEEDS")
        .ok()
        .and_then(|range| {
            let (first, end) = range.split_once("..")?;
            Some(first.parse().ok()?..end.parse().ok()?)
        })
        .unwrap_or(0..if cfg!(windows) { 3 } else { 6 })
}

/// A ledger filled by interrupted batches equals the one filled by passes that
/// write everything in one transaction, as every pass did before batches.
fn batches_match_whole_passes(kind: Kind) {
    let never = AtomicBool::new(false);
    let mut seen = Interruptions::default();
    let mut quarantined = 0;
    let mut set_aside = 0;
    // Pi remembers a call's first copy in this process. A restart forgets it, and
    // then the best copy on disk is the one that equal contradictions are measured
    // against. That can be another copy than before if a file was unreadable or
    // came later. So a pass that restarts midway is only comparable with one that
    // started with an empty memory too.
    let forget = |whole: &mut Box<dyn HarnessSource>, batched: &mut Interrupted, phase: i64| {
        if kind == Kind::Pi && phase > 0 && batched.may_restart {
            *whole = kind.open(batched.root, BatchLimits::UNLIMITED);
            batched.restart();
        }
    };
    for seed in seeds() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let mut scenario = Scenario::new(kind, root, seed);
        let whole_state = test_state();
        let mut whole = kind.open(root, BatchLimits::UNLIMITED);
        let mut random = Random(seed ^ 0xbadc_0ffe);
        let first = Interrupted::any_limits(&mut random);
        let mut batched = Interrupted {
            kind,
            root,
            state: test_state(),
            source: kind.open(root, first),
            random,
            may_restart: true,
            seen: &mut seen,
        };
        for _ in 0..4 + scenario.random.below(8) {
            scenario.add_file();
        }
        for phase in 0..4_i64 {
            let now = 1_788_300_000_000 + phase * 1_000_000;
            if phase > 0 {
                scenario.grow_files();
                for _ in 0..scenario.random.below(4) {
                    scenario.add_file();
                }
                if kind == Kind::Pi {
                    batched.may_restart = scenario.random.chance(50);
                }
            }
            #[cfg(unix)]
            {
                let unreadable: Vec<usize> = (0..scenario.files.len())
                    .filter(|_| phase % 2 == 1)
                    .filter(|_| scenario.random.chance(15))
                    .collect();
                if !unreadable.is_empty() {
                    for &index in &unreadable {
                        scenario.set_readable(index, false);
                    }
                    forget(&mut whole, &mut batched, phase);
                    let reason = whole.drain_for_health(&whole_state, now, &never).unwrap();
                    // Gemini doesn't report a JSON document it can't open.
                    assert!(reason.is_some() || kind == Kind::Gemini, "{kind:?}");
                    batched.finish_pass(now, true);
                    batched.seen.unreadable += 1;
                    for index in unreadable {
                        scenario.set_readable(index, true);
                    }
                }
            }
            for later in [1, 2] {
                forget(&mut whole, &mut batched, phase);
                whole
                    .drain_for_health(&whole_state, now + later, &never)
                    .unwrap();
                batched.finish_pass(now + later, false);
                assert_eq!(progress(&batched.state, kind), (Some(now + later), false));
            }
            let (expected, found) = (ledger(&whole_state), ledger(&batched.state));
            let missing: Vec<_> = expected.difference(&found).collect();
            let added: Vec<_> = found.difference(&expected).collect();
            assert!(
                missing.is_empty() && added.is_empty(),
                "{kind:?} seed {seed} phase {phase}\nmissing {missing:#?}\nadded {added:#?}"
            );
        }
        quarantined += count(&whole_state, "SELECT COUNT(*) FROM rejected_delivery");
        set_aside += count(&whole_state, "SELECT COUNT(*) FROM set_aside_record");
    }
    // The comparison is worth something only if all this happened.
    let Interruptions {
        paused,
        failed,
        stopped,
        restarted,
        unreadable,
    } = seen;
    let seen = (paused, failed, stopped, restarted, unreadable);
    println!("{kind:?}: {seen:?} quarantined={quarantined} set_aside={set_aside}");
    assert!(
        paused > 0 && failed > 0 && stopped > 0 && restarted > 0,
        "{seen:?}"
    );
    assert!(cfg!(not(unix)) || unreadable > 0, "{seen:?}");
    if !matches!(kind, Kind::Codex) {
        assert!(quarantined > 0, "{kind:?} scenarios hold no contradiction");
    }
    if matches!(kind, Kind::Pi | Kind::Codex) {
        assert!(set_aside > 0, "{kind:?} scenarios hold no damage");
    }
}

#[test]
fn pi_batches_match_whole_passes() {
    batches_match_whole_passes(Kind::Pi);
}

#[test]
fn claude_code_batches_match_whole_passes() {
    batches_match_whole_passes(Kind::Claude);
}

#[test]
fn codex_batches_match_whole_passes() {
    batches_match_whole_passes(Kind::Codex);
}

#[test]
fn omp_batches_match_whole_passes() {
    batches_match_whole_passes(Kind::Omp);
}

#[test]
fn kimi_batches_match_whole_passes() {
    batches_match_whole_passes(Kind::Kimi);
}

#[test]
fn gemini_batches_match_whole_passes() {
    batches_match_whole_passes(Kind::Gemini);
}

/// `count` transcripts with one call each, `a` first by path and by rank.
fn one_call_files(kind: Kind, root: &Path, count: usize) -> Vec<Transcript> {
    (0..count)
        .map(|index| {
            let letter = char::from(b'a' + u8::try_from(index).unwrap());
            let session = format!("session-{letter}");
            let file = Transcript {
                path: root.join(match kind {
                    Kind::Kimi => format!("group/{session}/wire.jsonl"),
                    Kind::Codex => format!("sessions/{letter}.jsonl"),
                    Kind::Gemini => format!("p/chats/session-{letter}.jsonl"),
                    _ => format!("project/{letter}.jsonl"),
                }),
                session,
                minute: Some(index),
                cwd: "/work".into(),
                lines: vec![Line::Call {
                    id: format!("call-{letter}"),
                    input: 10 + index,
                    second: index,
                    finish: "stop",
                }],
            };
            file.save(kind);
            file
        })
        .collect()
}

#[test]
fn a_failed_batch_keeps_the_earlier_ones_and_the_next_pass_finishes() {
    for kind in KINDS {
        let temp = tempfile::tempdir().unwrap();
        one_call_files(kind, temp.path(), 6);
        let state = test_state();
        let never = AtomicBool::new(false);
        let source = kind.open(temp.path(), limits(2, Duration::MAX));
        refuse_events_after(&state, 3);
        source.drain_for_health(&state, 100, &never).unwrap_err();
        // The second batch held calls three and four; both are rolled back.
        assert_eq!(events(&state), 2, "{kind:?}");
        assert_eq!(progress(&state, kind), (Some(100), true), "{kind:?}");
        assert!(!source.has_unread_history(), "{kind:?}");

        accept_events(&state);
        assert_eq!(source.drain_for_health(&state, 200, &never).unwrap(), None);
        assert_eq!(events(&state), 6, "{kind:?}");
        assert_eq!(progress(&state, kind), (Some(200), false), "{kind:?}");
        assert_eq!(count(&state, "SELECT COUNT(*) FROM rejected_delivery"), 0);
    }
}

#[test]
fn a_pass_pauses_at_its_time_limit_only_while_history_is_unread() {
    for kind in KINDS {
        let temp = tempfile::tempdir().unwrap();
        let files = one_call_files(kind, temp.path(), 4);
        let state = test_state();
        let never = AtomicBool::new(false);
        let source = kind.open(temp.path(), PIECES);
        assert!(!source.has_unread_history());
        for (now, recorded) in [(101, 1), (102, 2), (103, 3), (104, 4)] {
            // No reason: a source that catches up is healthy.
            assert_eq!(source.drain_for_health(&state, now, &never).unwrap(), None);
            assert_eq!(events(&state), recorded, "{kind:?}");
            let more = recorded < 4;
            assert_eq!(source.has_unread_history(), more, "{kind:?} at {now}");
            assert_eq!(progress(&state, kind), (Some(now), more), "{kind:?}");
        }
        // The next pass only checks files it knows. It takes one drain, and so
        // reaches the growth of the last file, although it is out of time.
        let mut last = files.last().unwrap().clone();
        last.lines.push(Line::Call {
            id: "later".into(),
            input: 1,
            second: 50,
            finish: "stop",
        });
        last.save(kind);
        assert_eq!(source.drain_for_health(&state, 105, &never).unwrap(), None);
        assert_eq!(events(&state), 5, "{kind:?}");
        assert!(!source.has_unread_history(), "{kind:?}");
        assert_eq!(progress(&state, kind), (Some(105), false), "{kind:?}");
    }
}

fn set_modified_ms(path: &Path, at: i64) {
    let at = std::time::UNIX_EPOCH + Duration::from_millis(u64::try_from(at).unwrap());
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(at))
        .unwrap();
}

/// After a start, the calls of the files changed since the last success are
/// recorded before the rest of the history. A source without a success keeps
/// its order, and so do two files of one session.
#[test]
fn a_start_reads_the_files_changed_since_the_last_success_first() {
    const LAST: i64 = 1_790_000_000_000;
    const HOUR: i64 = 60 * 60 * 1_000;
    for kind in [Kind::Codex, Kind::Gemini] {
        let temp = tempfile::tempdir().unwrap();
        let mut files = one_call_files(kind, temp.path(), 6);
        for (file, modified) in files.iter_mut().zip([
            LAST - 72 * HOUR,
            LAST - 48 * HOUR,
            // The same session as the next file, whose call says otherwise.
            LAST - HOUR,
            LAST + 2 * HOUR,
            LAST + HOUR,
            LAST - 25 * HOUR,
        ]) {
            let name = file.path.file_stem().unwrap().to_str().unwrap();
            let letter = name.chars().last().unwrap();
            file.session = format!("{}-session", letter.to_string().repeat(8));
            if letter == 'd' {
                file.session = "cccccccc-session".into();
                file.lines = vec![Line::Call {
                    id: "call-c".into(),
                    input: 99,
                    second: 2,
                    finish: "stop",
                }];
            }
            file.save(kind);
            set_modified_ms(&file.path, modified);
        }
        let state = test_state();
        let never = AtomicBool::new(false);
        let sessions = || -> Vec<String> {
            state
                .with_conn(|conn| {
                    conn.prepare("SELECT substr(session,1,1) FROM usage_event ORDER BY event_key")
                        .and_then(|mut rows| {
                            rows.query_map([], |row| row.get(0))?
                                .collect::<rusqlite::Result<Vec<_>>>()
                        })
                        .map_err(|error| error.to_string())
                })
                .unwrap()
        };
        let source = kind.open(temp.path(), PIECES);
        source.drain_for_health(&state, LAST, &never).unwrap();
        assert_eq!(sessions(), ["a"], "{kind:?}: never read before");
        assert_eq!(progress(&state, kind), (Some(LAST), true));

        // The start ends the first pass early. Its batches move the last success,
        // which must not change the order for the rest of the pass. The file that
        // was read to its end before the start isn't read again.
        let source = kind.open(temp.path(), PIECES);
        for (drain, expected) in [
            (1, vec!["a", "c"]),
            (2, vec!["a", "c"]),
            (3, vec!["a", "c", "e"]),
            (4, vec!["a", "c", "e", "b"]),
            (5, vec!["a", "c", "e", "b", "f"]),
        ] {
            let now = LAST + 48 * HOUR + drain;
            source.drain_for_health(&state, now, &never).unwrap();
            assert_eq!(sessions(), expected, "{kind:?} after drain {drain}");
        }
        assert!(!source.has_unread_history(), "{kind:?}");
        assert_eq!(
            (
                count(&state, "SELECT COUNT(*) FROM rejected_delivery"),
                count(&state, "SELECT SUM(quantity_units) FROM measurement JOIN usage_event USING(event_key) WHERE role='input' AND session='cccccccc-session'"),
            ),
            (1, 12),
            "{kind:?}: the first copy by path is the one recorded"
        );
    }
}

/// A changed file takes along the files that carry its session in their name,
/// and one whose session can't be told keeps its place.
#[test]
fn a_changed_file_moves_with_its_unchanged_twin() {
    let temp = tempfile::tempdir().unwrap();
    let state = test_state();
    state
        .with_conn(|conn| {
            conn.execute_batch(
                "INSERT INTO source_runtime(source_key,source_module,desired_generation,
                     pending_known,pending_unknown,last_success_ms)
                 SELECT 'twins','twins',generation,0,0,1790000000000 FROM desired_config",
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    let paths: Vec<PathBuf> = ["a", "b-twin", "c-unknown", "d", "e-twin"]
        .iter()
        .map(|name| temp.path().join(name))
        .collect();
    for (path, modified) in paths
        .iter()
        .zip([1, 1, 1_790_000_000_002, 1, 1_790_000_000_001])
    {
        std::fs::write(path, "").unwrap();
        set_modified_ms(path, modified);
    }
    let in_name = |path: &Path| {
        let name = path.file_name()?.to_str()?;
        Some(name.split_once('-')?.1.to_owned())
    };
    let ordered = RecentFirst::default()
        .order(
            &state,
            "twins",
            paths.clone(),
            |path| in_name(path).filter(|name| name != "unknown"),
            in_name,
        )
        .unwrap();
    let expected = [1, 4, 0, 2, 3].map(|index| paths[index].clone());
    assert_eq!(ordered, expected);
}

/// A drain can fail before it reaches any file. The loop must then wait for the
/// next tick instead of retrying at once.
#[cfg(unix)]
#[test]
fn a_failed_listing_leaves_no_unread_history() {
    use std::os::unix::fs::PermissionsExt;
    for kind in KINDS {
        let temp = tempfile::tempdir().unwrap();
        let files = one_call_files(kind, temp.path(), 3);
        let state = test_state();
        let never = AtomicBool::new(false);
        let source = kind.open(temp.path(), PIECES);
        source.drain_for_health(&state, 100, &never).unwrap();
        assert!(source.has_unread_history(), "{kind:?}");
        let folder = files[2].path.parent().unwrap();
        let set_mode =
            |mode| std::fs::set_permissions(folder, std::fs::Permissions::from_mode(mode)).unwrap();
        set_mode(0);
        let failed = source.drain_for_health(&state, 200, &never);
        set_mode(0o700);
        failed.unwrap_err();
        assert!(!source.has_unread_history(), "{kind:?}");
        read_everything(source.as_ref(), &state, 300);
        assert_eq!(events(&state), 3, "{kind:?}");
    }
}

/// A file that failed early in a pass is not tried again by the drains that
/// continue the pass, but none of them may look healthy or complete.
#[cfg(unix)]
#[test]
fn an_unreadable_file_stays_reported_until_its_pass_ends() {
    use std::os::unix::fs::PermissionsExt;
    for kind in [Kind::Pi, Kind::Claude, Kind::Codex, Kind::Omp, Kind::Kimi] {
        let temp = tempfile::tempdir().unwrap();
        let files = one_call_files(kind, temp.path(), 4);
        let set_mode = |mode| {
            std::fs::set_permissions(&files[0].path, std::fs::Permissions::from_mode(mode)).unwrap()
        };
        set_mode(0);
        let state = test_state();
        let never = AtomicBool::new(false);
        let source = kind.open(temp.path(), PIECES);
        for _ in 0..4 {
            let reason = source.drain_for_health(&state, 100, &never).unwrap();
            assert!(reason.unwrap().contains("session"), "{kind:?}");
            assert_eq!(progress(&state, kind), (None, true), "{kind:?}");
        }
        assert!(!source.has_unread_history());
        assert_eq!(events(&state), 3, "{kind:?}");
        set_mode(0o600);
        assert_eq!(source.drain_for_health(&state, 200, &never).unwrap(), None);
        assert_eq!(events(&state), 4, "{kind:?}");
        assert_eq!(progress(&state, kind), (Some(200), false), "{kind:?}");
    }
}

/// The best-ranked copy owns a call although its file comes last by path and
/// every file is a batch of its own.
#[test]
fn pi_reads_the_best_ranked_copy_first() {
    let temp = tempfile::tempdir().unwrap();
    let shared = Line::Call {
        id: "shared".into(),
        input: 10,
        second: 1,
        finish: "stop",
    };
    // Earlier header time wins, then session id, then project root. A header
    // without a time comes after every one that has it.
    for (name, session, minute, cwd) in [
        ("a", "no-time", None, "/work"),
        ("b", "fork", Some(30), "/work"),
        ("c", "s-2", Some(5), "/a"),
        ("d", "s-1", Some(5), "/z"),
        ("e", "s-1", Some(5), "/b"),
    ] {
        Transcript {
            path: temp.path().join(format!("project/{name}.jsonl")),
            session: session.into(),
            minute,
            cwd: cwd.into(),
            lines: vec![shared.clone()],
        }
        .save(Kind::Pi);
    }
    // Nothing the parser reads: no header, and a header in the making.
    std::fs::write(temp.path().join("project/empty.jsonl"), "").unwrap();
    std::fs::write(temp.path().join("project/new.jsonl"), "{\"type\":\"sess").unwrap();
    let state = test_state();
    let source = Kind::Pi.open(temp.path(), PIECES);
    read_everything(source.as_ref(), &state, 100);
    let owner: (String, String) = state
        .with_conn(|conn| {
            conn.query_row("SELECT session,project_root FROM usage_event", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(owner, ("s-1".into(), "/b".into()));
    assert_eq!(count(&state, "SELECT COUNT(*) FROM rejected_delivery"), 0);
}

/// A Pi file that can't be opened hides only its own calls. A call it shares
/// with a readable file belongs to that file, also after it can be read.
#[cfg(unix)]
#[test]
fn an_unreadable_pi_file_does_not_hold_back_the_others() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let mut files = one_call_files(Kind::Pi, temp.path(), 3);
    // The first file has the best rank and shares its call with the last one.
    let shared = files[0].lines[0].clone();
    files[2].lines.push(shared);
    files[2].save(Kind::Pi);
    let set_mode = |mode| {
        std::fs::set_permissions(&files[0].path, std::fs::Permissions::from_mode(mode)).unwrap()
    };
    for records in [1, usize::MAX] {
        set_mode(0);
        let state = test_state();
        let never = AtomicBool::new(false);
        let source = Kind::Pi.open(temp.path(), limits(records, Duration::MAX));
        for now in [100, 200] {
            let reason = source.drain_for_health(&state, now, &never).unwrap();
            let reason = reason.expect("the file is reported");
            assert!(reason.contains("project/a.jsonl"), "{reason}");
            assert_eq!(events(&state), 3);
            assert!(progress(&state, Kind::Pi).1);
        }
        set_mode(0o600);
        assert_eq!(source.drain_for_health(&state, 300, &never).unwrap(), None);
        assert_eq!(progress(&state, Kind::Pi), (Some(300), false));
        assert_eq!(events(&state), 3);
        let owner: String = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT session FROM usage_event WHERE producer_ref LIKE '%call-a'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(owner, "session-c");
        assert_eq!(count(&state, "SELECT COUNT(*) FROM rejected_delivery"), 0);
    }
}

/// Pi deletes a session between the listing and the read.
#[test]
fn a_pi_file_that_disappears_is_not_an_error() {
    for already_read in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let files = one_call_files(Kind::Pi, temp.path(), 3);
        let state = test_state();
        let never = AtomicBool::new(false);
        let source = Kind::Pi.open(temp.path(), PIECES);
        if already_read {
            read_everything(source.as_ref(), &state, 100);
            assert_eq!(events(&state), 3);
        }
        // Reading the first file deletes the second.
        let gone = files[1].path.clone();
        after_next_stat(move || std::fs::remove_file(gone).unwrap());
        let source = if already_read {
            source
        } else {
            Kind::Pi.open(temp.path(), BatchLimits::UNLIMITED)
        };
        assert_eq!(source.drain_for_health(&state, 200, &never).unwrap(), None);
        assert_eq!(events(&state), if already_read { 3 } else { 2 });
        assert_eq!(progress(&state, Kind::Pi), (Some(200), false));
    }
}

/// A file that can be listed but no longer opened when its turn comes is
/// reported, not taken for one that was read to its end.
#[cfg(unix)]
#[test]
fn a_pi_file_that_becomes_unreadable_before_its_read_is_reported() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempfile::tempdir().unwrap();
    let files = one_call_files(Kind::Pi, temp.path(), 1);
    let state = test_state();
    let never = AtomicBool::new(false);
    let source = Kind::Pi.open(temp.path(), BatchLimits::UNLIMITED);
    let path = files[0].path.clone();
    let set_mode = move |mode| {
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let lock = set_mode.clone();
    after_next_stat(move || lock(0));
    let reason = source.drain_for_health(&state, 100, &never).unwrap();
    let reason = reason.expect("the file is reported");
    assert!(reason.contains("project/a.jsonl"), "{reason}");
    assert_eq!((events(&state), progress(&state, Kind::Pi).1), (0, true));
    set_mode(0o600);
    assert_eq!(source.drain_for_health(&state, 200, &never).unwrap(), None);
    assert_eq!(events(&state), 1);
    assert_eq!(progress(&state, Kind::Pi), (Some(200), false));
}

/// One transcript with `calls` calls.
fn one_long_file(kind: Kind, root: &Path, calls: usize) -> Transcript {
    let mut file = one_call_files(kind, root, 1).remove(0);
    file.lines = (0..calls)
        .map(|index| Line::Call {
            id: format!("call-{index}"),
            input: 10 + index,
            second: index,
            finish: "stop",
        })
        .collect();
    file.save(kind);
    file
}

/// Each drain records what one part holds. The fast lane leaves the rest alone,
/// and the pass goes on in the middle of the file, also behind lines that came
/// meanwhile.
#[test]
fn a_long_file_is_read_in_parts() {
    for kind in KINDS {
        // Claude Code holds calls back near the end of a part, so it needs a
        // file that is longer than that.
        let (calls, records) = if kind == Kind::Claude {
            (900, 300)
        } else {
            (9, 3)
        };
        let temp = tempfile::tempdir().unwrap();
        let mut file = one_long_file(kind, temp.path(), calls);
        let state = test_state();
        let never = AtomicBool::new(false);
        let source = kind.open(temp.path(), limits(records, Duration::ZERO));
        let mut recorded = 0;
        for now in 100.. {
            assert!(now < 110, "{kind:?}: the file does not end");
            assert_eq!(source.drain_for_health(&state, now, &never).unwrap(), None);
            let added = events(&state) - recorded;
            recorded += added;
            let more = source.has_unread_history();
            assert_eq!(progress(&state, kind), (Some(now), more), "{kind:?}");
            if !more {
                break;
            }
            assert!(
                added <= i64::try_from(records).unwrap(),
                "{kind:?}: {added}"
            );
            // The fast lane looks at a file only when it has changed.
            if now == 100 {
                file.lines.push(Line::Call {
                    id: "later".into(),
                    input: 1,
                    second: 5_000,
                    finish: "stop",
                });
                file.save(kind);
            }
            source.drain_fast(&state, now, &never).unwrap();
            assert_eq!(events(&state), recorded, "{kind:?}: the fast lane read on");
        }
        assert_eq!(recorded, i64::try_from(calls).unwrap() + 1, "{kind:?}");
        assert_eq!(count(&state, "SELECT COUNT(*) FROM rejected_delivery"), 0);
        // Once the file was read to its end, the fast lane follows it again.
        file.lines.push(Line::Call {
            id: "last".into(),
            input: 1,
            second: 5_001,
            finish: "stop",
        });
        file.save(kind);
        source.drain_fast(&state, 120, &never).unwrap();
        assert_eq!(events(&state), recorded + 1, "{kind:?}");
    }
}

/// A file that is replaced or cut between two parts is read from its start, and
/// one that can't be read goes on later from where it stopped.
#[test]
fn a_file_may_change_between_two_parts() {
    for kind in KINDS {
        let temp = tempfile::tempdir().unwrap();
        let mut file = one_long_file(kind, temp.path(), 9);
        let state = test_state();
        let never = AtomicBool::new(false);
        let source = kind.open(temp.path(), limits(3, Duration::ZERO));
        source.drain_for_health(&state, 100, &never).unwrap();
        assert!(source.has_unread_history(), "{kind:?}");
        let before = events(&state);
        file.lines.truncate(1);
        file.lines.push(Line::Call {
            id: "new".into(),
            input: 500,
            second: 500,
            finish: "stop",
        });
        file.save(kind);
        read_everything(source.as_ref(), &state, 200);
        // The first call was recorded before, or is recorded now.
        assert_eq!(events(&state), before.max(1) + 1, "{kind:?}");
        assert_eq!(progress(&state, kind), (Some(200), false), "{kind:?}");
        assert_eq!(count(&state, "SELECT COUNT(*) FROM rejected_delivery"), 0);
    }
}
