//! Peak memory of a first read, on request. Only Linux tells a process its own
//! peak; elsewhere run a child with `/usr/bin/time -l` and one of the requests
//! below, such as `ASTROCYTE_MEASURE_LONG_FILE=pi`.
//!
//! Each reader and size runs in a child process of its own, because memory that
//! one measurement freed would hide what the next one needs.

use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::AtomicBool;

use crate::refresher::claude_code_source::ClaudeCodeSource;
use crate::refresher::codex_source::CodexSource;
use crate::refresher::gemini_source::GeminiSource;
use crate::refresher::harness_drain::HarnessSource;
use crate::refresher::kimi_source::KimiSource;
use crate::refresher::omp_source::OmpSource;
use crate::refresher::pi_source::PiSource;

const REQUEST: &str = "ASTROCYTE_MEASURE_FIRST_READ";
const TEST: &str = "first_read_memory_stays_bounded";
const READERS: [&str; 6] = ["pi", "claude-code", "codex", "omp", "kimi", "gemini"];
const CALLS_PER_FILE: usize = 200;

fn open(reader: &str, root: &Path) -> Box<dyn HarnessSource> {
    match reader {
        "pi" => Box::new(PiSource::at(root)),
        "claude-code" => Box::new(ClaudeCodeSource::at(root)),
        "codex" => Box::new(CodexSource::at(root)),
        "omp" => Box::new(OmpSource::at(root)),
        "kimi" => Box::new(KimiSource::at(root)),
        "gemini" => Box::new(GeminiSource::at(root)),
        other => panic!("unknown reader {other}"),
    }
}

/// Write `calls` calls. In every tenth file, half of the lines are copies of the
/// file before it, as a fork writes them.
fn write_history(reader: &str, root: &Path, calls: usize) {
    let cwd = "/home/somebody/Work/Projects/Something/some-project";
    let padding = "x".repeat(400);
    for file in 0..calls / CALLS_PER_FILE {
        let session = format!("019f6989-7600-7000-a3a3-{file:012x}");
        let path = root.join(match reader {
            "kimi" => format!("{:02x}/{session}/wire.jsonl", file % 64),
            "codex" => format!("sessions/{:02}/rollout-{session}.jsonl", file % 64),
            "gemini" => format!("{:02x}/chats/session-{session}.jsonl", file % 64),
            _ => format!("-home-somebody-{:02}/{session}.jsonl", file % 64),
        });
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut out = std::io::BufWriter::new(std::fs::File::create(&path).unwrap());
        let day = file % 28 + 1;
        match reader {
            "pi" | "omp" => writeln!(out, r#"{{"type":"session","version":3,"id":"{session}","timestamp":"2026-08-{day:02}T00:{:02}:{:02}Z","cwd":"{cwd}"}}"#, file / 60 % 60, file % 60),
            "codex" => writeln!(out, r#"{{"type":"session_meta","payload":{{"id":"{session}","cwd":"{cwd}","model_provider":"openai"}}}}"#),
            "gemini" => writeln!(out, r#"{{"sessionId":"{session}","projectHash":"p","kind":"main"}}"#),
            _ => Ok(()),
        }
        .unwrap();
        for index in 0..CALLS_PER_FILE {
            let owner = if file > 0 && file.is_multiple_of(10) && index < CALLS_PER_FILE / 2 {
                file - 1
            } else {
                file
            };
            let call = owner * CALLS_PER_FILE + index;
            let id = format!("msg_01{call:022x}");
            let input = 1_000 + index;
            let second = call % 86_400;
            let time = format!(
                "2026-08-{:02}T{:02}:{:02}:{:02}.000Z",
                owner % 28 + 1,
                second / 3600,
                second / 60 % 60,
                second % 60
            );
            match reader {
                "pi" | "omp" => writeln!(out, r#"{{"type":"message","id":"{call:08x}","timestamp":"{time}","message":{{"role":"assistant","content":"{padding}","provider":"anthropic","model":"claude-sonnet-4","responseId":"{id}","stopReason":"toolUse","usage":{{"input":{input},"output":7,"cacheRead":20000,"cacheWrite":300}}}}}}"#),
                "claude-code" => writeln!(out, r#"{{"type":"assistant","timestamp":"{time}","requestId":"req_{id}","sessionId":"{session}","cwd":"{cwd}","message":{{"id":"{id}","model":"claude-sonnet-4","content":"{padding}","stop_reason":"tool_use","usage":{{"input_tokens":{input},"output_tokens":7,"cache_read_input_tokens":20000,"cache_creation_input_tokens":300}}}}}}"#),
                "codex" => {
                    let turn = format!("019f48b9-8d15-7612-a4ec-{:012x}", call / 8);
                    if index.is_multiple_of(8) {
                        writeln!(out, r#"{{"timestamp":"{time}","type":"event_msg","payload":{{"type":"task_started","turn_id":"{turn}"}}}}"#).unwrap();
                        writeln!(out, r#"{{"type":"turn_context","payload":{{"turn_id":"{turn}","model":"gpt-5","cwd":"{cwd}"}}}}"#).unwrap();
                    }
                    let total = 2_000 * (index + 1);
                    writeln!(out, r#"{{"timestamp":"{time}","type":"event_msg","payload":{{"type":"token_count","info":{{"total_token_usage":{{"input_tokens":{total},"cached_input_tokens":0,"output_tokens":7,"reasoning_output_tokens":0}},"last_token_usage":{{"input_tokens":{input},"cached_input_tokens":0,"output_tokens":7,"reasoning_output_tokens":0}}}}}}}}"#)
                }
                "kimi" => writeln!(out, r#"{{"timestamp":{},"message":{{"type":"StatusUpdate","payload":{{"token_usage":{{"input_other":{input},"output":7,"input_cache_read":20000,"input_cache_creation":300}},"message_id":"{id}"}}}}}}"#, 1_771_258_960 + call),
                _ => writeln!(out, r#"{{"id":"{id}","timestamp":"{time}","type":"gemini","content":"{padding}","tokens":{{"input":{input},"output":7,"cached":0,"thoughts":0,"tool":0}},"model":"gemini-3-flash-preview"}}"#),
            }
            .unwrap();
        }
        out.flush().unwrap();
    }
}

/// One line of `/proc/self/status`, in KiB, or 0 where there is none.
fn status_kib(name: &str) -> u64 {
    if !cfg!(target_os = "linux") {
        return 0;
    }
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix(name))
        .unwrap()
        .trim_start_matches(':')
        .trim_end_matches("kB")
        .trim()
        .parse()
        .unwrap()
}

/// Print `peak kept events` for one first read, in KiB above the start.
fn measure(request: &str) {
    let (reader, calls) = request.split_once(' ').unwrap();
    let transcripts = tempfile::tempdir().unwrap();
    write_history(reader, transcripts.path(), calls.parse().unwrap());
    let store = tempfile::tempdir().unwrap();
    // On disk: a store in memory would count as the reader's memory.
    let state = crate::state::leased_test_state(&store);
    let source = open(reader, transcripts.path());
    let never = AtomicBool::new(false);
    let before = status_kib("VmRSS");
    // Start the peak again from here.
    if cfg!(target_os = "linux") {
        std::fs::write("/proc/self/clear_refs", "5").unwrap();
    }
    let started = std::time::Instant::now();
    source
        .drain_for_health(&state, 1_788_300_000_000, &never)
        .unwrap();
    let peak = status_kib("VmHWM").saturating_sub(before);
    let kept = status_kib("VmRSS").saturating_sub(before);
    let events: i64 = state
        .with_conn(|conn| {
            conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| row.get(0))
                .map_err(|error| error.to_string())
        })
        .unwrap();
    println!(
        "measured {peak} {kept} {events} {}",
        started.elapsed().as_millis()
    );
}

#[test]
#[ignore = "reads 1.8 million synthetic calls; run it alone, in release mode"]
fn first_read_memory_stays_bounded() {
    if let Ok(request) = std::env::var(REQUEST) {
        return measure(&request);
    }
    let mut too_much = Vec::new();
    for reader in READERS {
        for calls in [100_000, 200_000] {
            let output = Command::new(std::env::current_exe().unwrap())
                .args([TEST, "--ignored", "--nocapture"])
                .env(REQUEST, format!("{reader} {calls}"))
                .output()
                .unwrap();
            let text = String::from_utf8_lossy(&output.stdout).into_owned();
            let measured: Vec<u64> = text
                .lines()
                .find_map(|line| line.split_once("measured ").map(|(_, numbers)| numbers))
                .unwrap_or_else(|| panic!("{reader} {calls}: {output:?}"))
                .split(' ')
                .map(|number| number.parse().unwrap())
                .collect();
            let [peak, kept, events, ms] = measured[..] else {
                panic!("{text}")
            };
            println!(
                "MEMORY {reader} calls={calls} events={events} peak={} MB kept={} MB bytes_kept_per_call={} seconds={}",
                peak / 1000,
                kept / 1000,
                kept * 1024 / calls,
                ms / 1000
            );
            if peak > 300_000 {
                too_much.push(format!("{reader} {calls}: {peak} KiB"));
            }
        }
    }
    assert!(too_much.is_empty(), "{too_much:?}");
}

const LONG_REQUEST: &str = "ASTROCYTE_MEASURE_LONG_FILE";
const LONG_TEST: &str = "one_long_file_stays_bounded";
const LONG_CALLS: usize = 60_000;

/// One session with `LONG_CALLS` calls and 10 KB of other text before each.
fn write_long_file(reader: &str, root: &Path) {
    let path = root.join("project/session.jsonl");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut out = std::io::BufWriter::new(std::fs::File::create(path).unwrap());
    if reader == "pi" {
        writeln!(out, r#"{{"type":"session","version":3,"id":"long","timestamp":"2026-08-01T00:00:00Z","cwd":"/work"}}"#).unwrap();
    }
    let text = "word ".repeat(2_000);
    for call in 0..LONG_CALLS {
        let time = format!(
            "2026-08-{:02}T{:02}:{:02}:{:02}.000Z",
            call / 86_400 + 1,
            call / 3600 % 24,
            call / 60 % 60,
            call % 60
        );
        let id = format!("msg_01{call:022x}");
        if reader == "pi" {
            writeln!(out, r#"{{"type":"message","id":"u{call:07x}","timestamp":"{time}","message":{{"role":"toolResult","content":[{{"type":"text","text":"{text}"}}]}}}}"#).unwrap();
            writeln!(out, r#"{{"type":"message","id":"{call:08x}","timestamp":"{time}","message":{{"role":"assistant","provider":"anthropic","model":"claude-sonnet-4","responseId":"{id}","stopReason":"toolUse","usage":{{"input":{call},"output":7,"cacheRead":20000,"cacheWrite":300}}}}}}"#).unwrap();
        } else {
            writeln!(out, r#"{{"type":"user","sessionId":"long","cwd":"/work","message":{{"role":"user","content":"{text}"}}}}"#).unwrap();
            writeln!(out, r#"{{"type":"assistant","timestamp":"{time}","requestId":"req_{id}","sessionId":"long","cwd":"/work","message":{{"id":"{id}","model":"claude-sonnet-4","stop_reason":"tool_use","usage":{{"input_tokens":{call},"output_tokens":7,"cache_read_input_tokens":20000}}}}}}"#).unwrap();
        }
    }
    out.flush().unwrap();
}

/// Print the peak in KiB, and the milliseconds of the longest drain and of all.
fn measure_long_file(reader: &str) {
    let transcripts = tempfile::tempdir().unwrap();
    write_long_file(reader, transcripts.path());
    let store = tempfile::tempdir().unwrap();
    let state = crate::state::leased_test_state(&store);
    // The limits of the running module, which tests otherwise don't use.
    let limits = super::BatchLimits {
        work: super::BatchLimits::WORK,
        ..super::BatchLimits::default()
    };
    let source: Box<dyn HarnessSource> = if reader == "pi" {
        let mut source = PiSource::at(transcripts.path());
        source.pass.limits = limits;
        Box::new(source)
    } else {
        let mut source = ClaudeCodeSource::at(transcripts.path());
        source.pass.limits = limits;
        Box::new(source)
    };
    let never = AtomicBool::new(false);
    let before = status_kib("VmRSS");
    if cfg!(target_os = "linux") {
        std::fs::write("/proc/self/clear_refs", "5").unwrap();
    }
    let mut drains = Vec::new();
    loop {
        let started = std::time::Instant::now();
        source
            .drain_for_health(&state, 1_788_300_000_000, &never)
            .unwrap();
        drains.push(started.elapsed().as_millis());
        if !source.has_unread_history() {
            break;
        }
        assert!(drains.len() < 10_000, "the file does not end");
    }
    let events: i64 = state
        .with_conn(|conn| {
            conn.query_row("SELECT COUNT(*) FROM usage_event", [], |row| row.get(0))
                .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(usize::try_from(events).unwrap(), LONG_CALLS);
    println!(
        "measured {} {} {} {}",
        status_kib("VmHWM").saturating_sub(before),
        drains.iter().max().unwrap(),
        drains.iter().sum::<u128>(),
        drains.len()
    );
}

#[test]
#[ignore = "reads two 600 MB files; run it alone, in release mode"]
fn one_long_file_stays_bounded() {
    if let Ok(reader) = std::env::var(LONG_REQUEST) {
        return measure_long_file(&reader);
    }
    for reader in ["pi", "claude-code"] {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([LONG_TEST, "--ignored", "--nocapture"])
            .env(LONG_REQUEST, reader)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout).into_owned();
        let measured: Vec<u64> = text
            .lines()
            .find_map(|line| line.split_once("measured ").map(|(_, numbers)| numbers))
            .unwrap_or_else(|| panic!("{reader}: {output:?}"))
            .split(' ')
            .map(|number| number.parse().unwrap())
            .collect();
        let [peak, longest, all, drains] = measured[..] else {
            panic!("{text}")
        };
        println!(
            "LONG {reader} calls={LONG_CALLS} peak={} MB longest_drain={longest} ms all={all} ms drains={drains}",
            peak / 1000
        );
        assert!(peak < 150_000, "{reader}: {peak} KiB");
    }
}
