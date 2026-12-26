//! What one Claude Code response used in each of its parts.
//!
//! A response can hold more than one model call. Anthropic lists them in
//! `usage.iterations`: `message` for the model's own turns, `advisor_message`
//! for a second model that was asked for advice, and `compaction` for a summary
//! of the conversation. The response's own counts are the sum of its `message`
//! entries. The other two are billed as well, and appear nowhere else.
//!
//! The member is read leniently: a shape nobody has seen must not make the
//! response's own counts unreadable.

use super::{ClaudeCallUsage, ClaudeUsage};
use serde::Deserialize;
use serde_json::Value;

/// A call of its own inside a response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PartKind {
    Advisor,
    Compaction,
}

impl PartKind {
    /// The word that names the kind in the call's key.
    fn name(self) -> &'static str {
        match self {
            Self::Advisor => "advisor",
            Self::Compaction => "compaction",
        }
    }
}

#[derive(Debug)]
pub(super) struct PartCall {
    pub(super) kind: PartKind,
    /// Its place among the calls of its kind in the response, from 1.
    ordinal: usize,
    pub(super) model: Option<String>,
    /// `None` if one of its counts can't be read.
    pub(super) usage: Option<ClaudeCallUsage>,
}

impl PartCall {
    /// The key of this call in the response with key `response`. The ledger
    /// identifies the call by it and finds the response in it.
    pub(super) fn key(&self, response: &str) -> String {
        format!("{response}:{}:{}", self.kind.name(), self.ordinal)
    }
}

#[derive(Debug, Default)]
pub(super) struct ResponseParts {
    pub(super) calls: Vec<PartCall>,
    /// Entries of a type this version doesn't know. Nothing says whether the
    /// response's own counts include them.
    pub(super) unknown: u64,
    /// How many turns the response's own model took.
    pub(super) turns: u16,
    /// The cache writes of all turns together, for five minutes and for an hour.
    /// `None` if one of them can't be read.
    turn_writes: Option<[u64; 2]>,
}

/// The cache writes of one turn, for five minutes and for an hour.
fn turn_writes(turn: &Value) -> Option<[u64; 2]> {
    let split = ClaudeUsage::deserialize(turn).ok()?.cache_creation;
    Some(split.map_or([0, 0], |split| {
        [
            split.ephemeral_5m_input_tokens.unwrap_or(0),
            split.ephemeral_1h_input_tokens.unwrap_or(0),
        ]
    }))
}

impl ResponseParts {
    /// The cache writes of a response in which the model took several turns, for
    /// five minutes and for an hour. The response's own split is the first turn's.
    pub(super) fn cache_writes_of_turns(&self) -> Option<[u64; 2]> {
        self.turn_writes.filter(|_| self.turns > 1)
    }

    /// Read `usage.iterations`; null if the response has none.
    pub(super) fn read(iterations: &Value) -> Self {
        let mut parts = Self::default();
        let entries = match iterations {
            Value::Null => return parts,
            Value::Array(entries) => entries,
            _ => {
                parts.unknown = 1;
                return parts;
            }
        };
        for entry in entries {
            let kind = match entry.get("type").and_then(Value::as_str) {
                Some("message") => {
                    let turn = turn_writes(entry);
                    parts.turn_writes = if parts.turns == 0 {
                        turn
                    } else {
                        parts.turn_writes.zip(turn).and_then(|(sum, turn)| {
                            Some([sum[0].checked_add(turn[0])?, sum[1].checked_add(turn[1])?])
                        })
                    };
                    parts.turns = parts.turns.saturating_add(1);
                    continue;
                }
                Some("advisor_message") => PartKind::Advisor,
                Some("compaction") => PartKind::Compaction,
                _ => {
                    parts.unknown += 1;
                    continue;
                }
            };
            let earlier = parts.calls.iter().filter(|call| call.kind == kind);
            let ordinal = earlier.count() + 1;
            parts.calls.push(PartCall {
                kind,
                ordinal,
                model: entry
                    .get("model")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                usage: ClaudeUsage::deserialize(entry)
                    .ok()
                    .map(|usage| ClaudeCallUsage::from_usage(&usage, &Self::default())),
            });
        }
        parts
    }
}

#[cfg(test)]
mod tests {
    use crate::sessions::claudecode::{
        parse_claude_file_resumable, ClaudePrefixCheck, ClaudeResumableParse, ClaudeResumePoint,
        CLAUDE_CODE_QUIET_WINDOW_MS,
    };
    use serde_json::{json, Value};
    use std::path::Path;

    fn advisor(output: u64) -> Value {
        json!({"type": "advisor_message", "model": "claude-fable-5", "input_tokens": 70,
            "output_tokens": output, "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0})
    }

    /// A line of response `req`, written `second` seconds after the first one.
    fn line(second: u32, stop: Option<&str>, iterations: Value) -> String {
        let mut usage = json!({"input_tokens": 3, "output_tokens": 9,
            "cache_read_input_tokens": 5, "cache_creation_input_tokens": 0});
        if !iterations.is_null() {
            usage["iterations"] = iterations;
        }
        let line = json!({"type": "assistant", "requestId": "req", "sessionId": "chat",
            "timestamp": format!("2026-09-01T00:00:{second:02}.000Z"), "cwd": "/work",
            "message": {"id": "msg", "model": "claude-opus-5", "stop_reason": stop,
                        "usage": usage}});
        format!("{line}\n")
    }

    fn read(path: &Path, previous: Option<ClaudeResumePoint>, now: i64) -> ClaudeResumableParse {
        let check = ClaudePrefixCheck::Window;
        parse_claude_file_resumable(path, previous, check, now, CLAUDE_CODE_QUIET_WINDOW_MS)
    }

    /// The key, the time in seconds after the first line, and the output.
    fn calls(parse: &ClaudeResumableParse) -> Vec<(&str, i64, Option<u64>)> {
        const FIRST: i64 = 1_788_220_800_000;
        parse
            .calls
            .iter()
            .map(|call| {
                let at = call.occurred_at_ms.unwrap();
                (
                    call.call_key.as_str(),
                    (at - FIRST) / 1_000,
                    call.usage.output,
                )
            })
            .collect()
    }

    /// The call is handed over with its response, when that is complete, and has
    /// the time of the response, which an earlier line gave. A later line may
    /// repeat it; one that takes tokens back refuses this call alone.
    #[test]
    fn a_call_inside_a_response_follows_the_rules_of_a_call() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("chat.jsonl");
        let append = |text: &str| {
            let before = std::fs::read_to_string(&path).unwrap_or_default();
            std::fs::write(&path, before + text).unwrap();
        };
        append(&line(0, None, Value::Null));
        append(&line(4, None, json!([advisor(6)])));
        let running = read(&path, None, 0);
        assert!(running.calls.is_empty());
        assert_eq!(running.pending_calls, 2);

        append(&line(8, Some("end_turn"), json!([advisor(8)])));
        let complete = read(&path, running.resume, 1);
        let expected = [("req", 0, Some(9)), ("req:advisor:1", 0, Some(8))];
        assert_eq!(calls(&complete), expected);
        assert_eq!(complete.calls[1].part_of.as_deref(), Some("req"));
        assert_eq!(complete.calls[1].request_id, None);
        assert_eq!(calls(&read(&path, None, 2)), expected);

        append(&line(8, Some("end_turn"), json!([advisor(8)])));
        let repeated = read(&path, complete.resume, 3);
        assert!(repeated.calls.is_empty());
        assert_eq!(repeated.counts.calls_refused, 0);

        append(&line(8, Some("end_turn"), json!([advisor(7)])));
        let smaller = read(&path, repeated.resume, 4);
        assert_eq!(smaller.counts.calls_refused, 1);
        assert_eq!(calls(&read(&path, None, 5)), [("req", 0, Some(9))]);
    }

    /// A compaction writes the lines it keeps again, with the response's counts
    /// set to zero but `iterations` as they were. Neither the response nor the
    /// call inside it was made again.
    #[test]
    fn a_copy_written_by_a_compaction_repeats_no_call_inside_a_response() {
        let original = line(0, Some("end_turn"), json!([advisor(8)]));
        let boundary = "{\"type\":\"system\",\"subtype\":\"compact_boundary\",\
                        \"timestamp\":\"2026-09-01T00:01:00.000Z\"}\n";
        let mut copy: Value = serde_json::from_str(&original).unwrap();
        for counter in ["input_tokens", "output_tokens", "cache_read_input_tokens"] {
            copy["message"]["usage"][counter] = json!(0);
        }
        let copy = format!("{copy}\n");
        let directory = tempfile::tempdir().unwrap();
        for (name, text, expected) in [
            (
                "both",
                [original.as_str(), boundary, &copy].concat(),
                &["req", "req:advisor:1"][..],
            ),
            ("copy", [boundary, &copy].concat(), &[][..]),
        ] {
            let path = directory.path().join(name);
            std::fs::write(&path, text).unwrap();
            let parse = read(&path, None, 0);
            let keys = parse.calls.iter().map(|call| call.call_key.as_str());
            assert_eq!(keys.collect::<Vec<_>>(), expected, "{name}");
            assert_eq!(parse.counts.calls_refused, 0, "{name}");
            assert_eq!(parse.counts.replayed_records, 1, "{name}: one line");
        }
    }

    /// Whatever stands in `iterations`, the response keeps its own counts.
    #[test]
    fn an_unknown_shape_costs_the_response_nothing() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("chat.jsonl");
        for (iterations, unknown, unreadable) in [
            (json!([]), 0, 0),
            (json!("none"), 1, 0),
            (json!({"advisor_message": 1}), 1, 0),
            (json!([null, 7, {"type": 3}, {"type": "new"}]), 4, 0),
            (
                json!([{"type": "advisor_message", "input_tokens": "many"}]),
                0,
                1,
            ),
            (json!([{"type": "compaction", "cache_creation": 1.5}]), 0, 1),
            (json!([{"type": "message", "input_tokens": -1}]), 0, 0),
        ] {
            std::fs::write(&path, line(0, Some("end_turn"), iterations.clone())).unwrap();
            let parse = read(&path, None, 0);
            assert_eq!(calls(&parse), [("req", 0, Some(9))], "{iterations}");
            assert_eq!(parse.counts.skipped_lines, 0, "{iterations}");
            let counts = (parse.counts.unknown_parts, parse.counts.unreadable_parts);
            assert_eq!(counts, (unknown, unreadable), "{iterations}");
            assert_eq!(parse.set_aside.len(), usize::from(unreadable > 0));
        }
    }
}
