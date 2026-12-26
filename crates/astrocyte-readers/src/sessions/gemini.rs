// Copied from tokscale v4.17.0 (tag commit
// dcf8d3656bbcecf05d112c6f35f9be328e4f66b7),
// crates/tokscale-core/src/sessions/gemini.rs.
// tokscale is MIT licensed, Copyright (c) 2025 Junho Yeo.
// See ../../LICENSE-tokscale for the full upstream license text.
//
// ASTROCYTE DIVERGENCE (whole file): upstream folds Gemini CLI transcripts
// into `UnifiedMessage` totals for reporting. Astrocyte prices each API call
// as its own ledger row, so this copy keeps only the chat-recording shapes
// (`GeminiSession`, `GeminiMessage`, the `tokens` block), the layout filter
// (a `session-*` file, or a file in a `chats/` directory or in a directory
// right below one, which upstream doesn't accept), the JSONL
// recording's header and message lines, and the replace-by-message-id rule
// (as a refusal of a changed copy rather than a silent replace). It adds:
// counters that stay absent instead of decoding as zero, disjoint roles
// checked against each record's own `total`, a resumable byte-offset read
// for the JSONL recording, and a content digest for the rewritten JSON
// document. Dropped: the headless `gemini -p` output shapes (`init` lines,
// `stats`/`result.stats` session aggregates, direct top-level `tokens`
// lines) and the token-key aliases they need (`prompt`, `candidates`,
// `input_tokens`, `promptTokenCount` and the rest), because they are
// session aggregates, not per-call records, and none exist on the measured
// machine; `projectHash`, `startTime` and `lastUpdated`; the hard-coded
// `google` provider; and the file-mtime stand-in for a missing timestamp.

//! Gemini CLI session reader.
//!
//! Reads chat recordings below `~/.gemini/tmp/` (or `$GEMINI_CLI_HOME/tmp/`):
//! `<project>/chats/session-*.json`, a JSON document Gemini CLI rewrites in
//! full as the chat grows, and the newer `<project>/chats/session-*.jsonl`,
//! a header line followed by appended message lines and `{"$set":...}`
//! updates. A subagent's recording is
//! `<project>/chats/<session id of the main chat>/<own session id>.jsonl` and
//! has the same form. Its header carries its own session id, and the main
//! chat's recording doesn't repeat its tokens. Every message of type `gemini`
//! that carries `tokens` is one model response, one [`GeminiCall`].
//!
//! Token convention, measured 2026-09-24 on the development machine (24
//! files, 7 messages with `tokens`, all in JSON documents; too few to rule
//! out every shape, so each record's own `total` is checked):
//! `total == input + output + thoughts + tool` in 7 of 7. `cached` is
//! non-zero in 4 and is NOT added on top, so it is inside `input`.
//! `thoughts` is non-zero in 3 and IS added on top, so it is outside
//! `output`. `tool` is 0 in all 7, so its place is not established: a
//! non-zero `tool` leaves `input` underivable. A record whose `total`
//! contradicts the identity has both `input` and `output` underivable.

use super::jsonl_resume::{
    read_appended_lines, JsonlResumePoint, PartLimit, PrefixCheck, ReadOptions,
};
use super::roles::DerivedRole;
use super::utils::{changed_copy, parse_json_line, parse_rfc3339_millis, short_digest};
use super::DroppedUsage;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::Path;

/// The chat-recording header fields this reader uses.
///
/// ASTROCYTE DIVERGENCE: upstream requires every header field and a
/// `messages` array to accept a document; only `sessionId` identifies a
/// call, and the messages are decoded one by one so one bad message is a
/// counted skip, not a lost document.
#[derive(Debug, Deserialize)]
struct GeminiSession {
    #[serde(rename = "sessionId")]
    session_id: Option<String>,
    messages: Option<Vec<serde_json::Value>>,
}

/// One chat message.
#[derive(Debug, Deserialize)]
struct GeminiMessage {
    id: Option<String>,
    timestamp: Option<String>,
    model: Option<String>,
    tokens: Option<GeminiTokens>,
}

/// The `tokens` block as Gemini CLI reported it.
///
/// ASTROCYTE DIVERGENCE: upstream reads each counter as `Option<i64>` from
/// a loose map and clamps absent and negative values to zero. Here every
/// counter is `Option<u64>`: an absent counter stays absent, and a negative
/// or non-integer one fails the message's decode, which is counted.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
struct GeminiTokens {
    input: Option<u64>,
    output: Option<u64>,
    cached: Option<u64>,
    thoughts: Option<u64>,
    tool: Option<u64>,
    total: Option<u64>,
}

/// Usage of one call in disjoint roles.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GeminiCallUsage {
    /// `input - cached`: uncached input.
    pub input: DerivedRole,
    /// `cached` verbatim.
    pub cache_read: Option<u64>,
    /// `output` verbatim (thoughts are outside it).
    pub output: DerivedRole,
    /// `thoughts` verbatim.
    pub reasoning: Option<u64>,
}

impl GeminiCallUsage {
    fn from_tokens(tokens: &GeminiTokens) -> Self {
        let identity_holds = match tokens.total {
            None => true,
            Some(total) => {
                [tokens.input, tokens.output, tokens.thoughts, tokens.tool]
                    .into_iter()
                    .try_fold(0_u64, |sum, part| sum.checked_add(part?))
                    == Some(total)
            }
        };
        let tool_unmeasured = tokens.tool.is_some_and(|tool| tool > 0);
        Self {
            input: DerivedRole::difference(tokens.input, tokens.cached)
                .unless(tool_unmeasured || !identity_holds),
            cache_read: tokens.cached,
            output: DerivedRole::verbatim(tokens.output).unless(!identity_holds),
            reasoning: tokens.thoughts,
        }
    }
}

/// One model response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeminiCall {
    /// The recording's `sessionId`. One session can be saved in more than
    /// one file (measured: a session in three files, and a project directory
    /// copied under a second name); its calls keep one identity.
    pub session_id: String,
    /// The message's `id`: unique within its session.
    pub message_id: String,
    /// `model` verbatim.
    pub model: Option<String>,
    /// The message's RFC 3339 `timestamp`; absent when it has none or it
    /// does not parse. Never a file mtime.
    pub occurred_at_ms: Option<i64>,
    pub usage: GeminiCallUsage,
}

/// Counts for one parse call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GeminiParseCounts {
    /// Complete (newline-terminated) JSONL lines consumed.
    pub lines: u64,
    /// JSONL lines that are not JSON, plus messages (in either format)
    /// whose fields do not decode (a negative counter, a wrong type).
    /// Reading continues past them.
    pub skipped_lines: u64,
    /// Token messages with a non-null `tokens` value that could not decode.
    pub unreadable_usage: u64,
    /// JSON documents read.
    pub documents: u64,
    /// JSON documents that are not a readable chat recording (not JSON, or
    /// not an object); nothing in them is ingested.
    pub unreadable_documents: u64,
    /// Messages with a `tokens` block.
    pub token_messages: u64,
    /// Token messages whose `id` was already read in this file with
    /// identical content: a re-send, not a new response.
    pub repeated_messages: u64,
    /// Token messages whose `id` was already read in this file with other
    /// content. Not ingested; none measured.
    pub conflicting_messages: u64,
    /// Token messages without a message id, or in a file without a
    /// `sessionId`. Not ingested; none measured.
    pub messages_unidentifiable: u64,
    /// Emitted calls with `input` or `output` underivable.
    pub underivable_roles: u64,
    /// Emitted calls whose `input` subtraction went negative.
    pub input_conflicts: u64,
}

impl GeminiParseCounts {
    /// Usage the reader saw and did not ingest for a reason other than a
    /// benign repeat.
    pub fn usage_not_ingested(&self) -> u64 {
        self.conflicting_messages
            + self.messages_unidentifiable
            + self.unreadable_documents
            + self.unreadable_usage
    }

    super::utils::add_parse_counts!(
        lines,
        skipped_lines,
        unreadable_usage,
        documents,
        unreadable_documents,
        token_messages,
        repeated_messages,
        conflicting_messages,
        messages_unidentifiable,
        underivable_roles,
        input_conflicts,
    );
}

/// What one file has shown so far: its session and every token message
/// read. A message is only ever compared for equality, so digests of its id and
/// of its content are enough for as long as the file exists.
#[derive(Debug, Default)]
pub(crate) struct GeminiParseState {
    session_id: Option<String>,
    seen: HashMap<[u8; 16], [u8; 16]>,
}

impl GeminiParseState {
    /// Read one message value; emits a call for a new token message. `place`
    /// says where the message is, for one that can't be identified.
    fn observe(
        &mut self,
        value: &serde_json::Value,
        place: impl FnOnce() -> String,
        found: &mut Found,
    ) {
        let Found {
            counts,
            calls,
            dropped,
        } = found;
        let Some(tokens_value) = value.get("tokens") else {
            return;
        };
        counts.token_messages += 1;
        let Ok(message) = GeminiMessage::deserialize(value) else {
            counts.skipped_lines += 1;
            if !tokens_value.is_null() {
                counts.unreadable_usage += 1;
                dropped.push(DroppedUsage {
                    place: place(),
                    reason: "Gemini CLI token message could not be decoded",
                });
            }
            return;
        };
        let Some(tokens) = message.tokens else {
            // `"tokens": null`: nothing reported.
            return;
        };
        let (Some(session_id), Some(message_id)) = (
            self.session_id.clone(),
            message.id.filter(|id| !id.is_empty()),
        ) else {
            counts.messages_unidentifiable += 1;
            dropped.push(DroppedUsage {
                place: place(),
                reason: "Gemini CLI usage has no session or message id",
            });
            return;
        };
        let content = (message.model, message.timestamp, tokens);
        let digest = short_digest(&serde_json::to_vec(&content).expect("content is plain values"));
        let id = short_digest(message_id.as_bytes());
        match self.seen.get(&id) {
            Some(earlier) if *earlier == digest => {
                counts.repeated_messages += 1;
                return;
            }
            // ASTROCYTE DIVERGENCE: upstream lets a later copy of a message
            // id replace the earlier one. A changed copy is a revision
            // nobody measured, so it is counted and the first copy stands.
            Some(_) => {
                counts.conflicting_messages += 1;
                // Gemini CLI writes a message again when something else about it
                // changes, so the same changed counts can come more than once.
                dropped.push(DroppedUsage {
                    place: changed_copy(&message_id),
                    reason: "Gemini CLI wrote this message again with other usage",
                });
                return;
            }
            None => {}
        }
        let (model, timestamp, tokens) = &content;
        let usage = GeminiCallUsage::from_tokens(tokens);
        counts.underivable_roles += [usage.input, usage.output]
            .into_iter()
            .filter(|role| *role == DerivedRole::Underivable)
            .count() as u64;
        counts.input_conflicts += u64::from(usage.input == DerivedRole::Conflicted);
        calls.push(GeminiCall {
            session_id,
            message_id,
            model: model.clone(),
            occurred_at_ms: parse_rfc3339_millis(timestamp.as_deref()),
            usage,
        });
        self.seen.insert(id, digest);
    }
}

/// What a read has found so far.
#[derive(Debug, Default)]
struct Found {
    counts: GeminiParseCounts,
    calls: Vec<GeminiCall>,
    dropped: Vec<DroppedUsage>,
}

/// Whether `path` is a chat recording: a `.json` or `.jsonl` file named
/// `session-*`, any such file directly in a `chats/` directory, or one in a
/// directory directly below `chats/`, where Gemini CLI writes the recordings of
/// a chat's subagents (`chatRecordingService.ts` in Gemini CLI v0.74.1; a
/// subagent's own subagents are written there too, not one level deeper).
/// `logs.json` and other project files are not.
pub fn is_gemini_chat_recording(path: &Path) -> bool {
    let extension_ok = path
        .extension()
        .is_some_and(|extension| extension == "json" || extension == "jsonl");
    let named_session = path
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("session-"));
    let in_chats = path
        .ancestors()
        .skip(1)
        .take(2)
        .filter_map(Path::file_name)
        .any(|name| name == "chats");
    extension_ok && (named_session || in_chats)
}

/// The `sessionId` of a chat recording, in either format, without reading the
/// messages after it. `None` if it isn't near the start.
pub fn recording_session(path: &Path) -> Option<String> {
    use std::io::{BufReader, Read};
    const START_BYTES: u64 = 64 * 1024;

    /// Keeps the session id and then ends the read with an error.
    struct FindSession<'a>(&'a mut Option<String>);
    impl<'de> serde::de::Visitor<'de> for FindSession<'_> {
        type Value = ();
        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a chat recording")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while let Some(key) = map.next_key::<String>()? {
                if key == "sessionId" {
                    *self.0 = Some(map.next_value()?);
                    return Err(serde::de::Error::custom("found"));
                }
                map.next_value::<serde::de::IgnoredAny>()?;
            }
            Ok(())
        }
    }

    let mut session = None;
    let start = BufReader::new(crate::read_io::open(path).ok()?.take(START_BYTES));
    let mut json = serde_json::Deserializer::from_reader(start);
    let _ = serde::Deserializer::deserialize_map(&mut json, FindSession(&mut session));
    session.filter(|id| !id.is_empty())
}

/// Result of one [`GeminiDocument::parse`] call.
#[derive(Debug, Default)]
pub struct GeminiDocumentParse {
    /// Every call in the document, in document order.
    pub calls: Vec<GeminiCall>,
    pub dropped: Vec<DroppedUsage>,
    /// SHA-256 of the bytes parsed, for telling a later rewrite apart.
    pub sha256: [u8; 32],
    /// Bytes read and hashed: the whole document.
    pub hashed_bytes: u64,
    pub counts: GeminiParseCounts,
}

/// The bytes of a JSON chat recording and their digest, not decoded yet. Gemini CLI
/// rewrites the document as the chat grows, so there is no append-only prefix to
/// resume from; the caller decides from the digest whether a document changed.
pub struct GeminiDocument {
    bytes: Vec<u8>,
    pub sha256: [u8; 32],
}

impl GeminiDocument {
    /// Reads the opened file to its end.
    pub fn read(mut file: impl std::io::Read) -> std::io::Result<Self> {
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;
        let sha256 = Sha256::digest(&bytes).into();
        Ok(Self { bytes, sha256 })
    }

    /// Bytes read and hashed: the whole document.
    pub fn hashed_bytes(&self) -> u64 {
        self.bytes.len() as u64
    }

    /// Decodes every call. Each token message is emitted again on every decode; the
    /// ledger absorbs those exact redeliveries.
    pub fn parse(&self) -> GeminiDocumentParse {
        #[cfg(any(test, feature = "test-support"))]
        DOCUMENTS_DECODED.with(|decoded| decoded.set(decoded.get() + 1));
        parse_document(self)
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static DOCUMENTS_DECODED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// JSON recordings this thread has decoded so far.
#[cfg(any(test, feature = "test-support"))]
pub fn documents_decoded() -> usize {
    DOCUMENTS_DECODED.with(std::cell::Cell::get)
}

/// Reads and decodes a JSON chat recording. Returns `None` when the file cannot be
/// read.
pub fn parse_gemini_json_document(path: &Path) -> Option<GeminiDocumentParse> {
    let file = std::fs::File::open(path).ok()?;
    Some(GeminiDocument::read(file).ok()?.parse())
}

fn parse_document(document: &GeminiDocument) -> GeminiDocumentParse {
    let mut parse = GeminiDocumentParse {
        sha256: document.sha256,
        hashed_bytes: document.hashed_bytes(),
        ..GeminiDocumentParse::default()
    };
    parse.counts.documents = 1;
    let text = String::from_utf8_lossy(&document.bytes);
    let text = text.trim_start_matches('\u{feff}');
    let Ok(session) = serde_json::from_str::<GeminiSession>(text) else {
        parse.counts.unreadable_documents = 1;
        parse.dropped.push(DroppedUsage {
            place: "document".to_owned(),
            reason: "Gemini CLI recording could not be decoded as a chat document",
        });
        return parse;
    };
    let mut state = GeminiParseState {
        session_id: session.session_id.filter(|id| !id.is_empty()),
        ..GeminiParseState::default()
    };
    let mut found = Found::default();
    for (index, message) in session.messages.iter().flatten().enumerate() {
        state.observe(message, || format!("messages[{index}]"), &mut found);
    }
    parse.counts.add(&found.counts);
    parse.calls = found.calls;
    parse.dropped = found.dropped;
    parse
}

fn parse_jsonl_line(
    payload: &[u8],
    offset: u64,
    buffer: &mut Vec<u8>,
    state: &mut GeminiParseState,
    found: &mut Found,
) {
    let Ok(text) = std::str::from_utf8(payload) else {
        found.counts.skipped_lines += 1;
        return;
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return;
    }
    let Some(value) = parse_json_line::<serde_json::Value>(trimmed, buffer) else {
        found.counts.skipped_lines += 1;
        return;
    };
    if let Some(update) = value.get("$set") {
        // An update of the conversation's fields. A replaced message list
        // is read like appended messages: copies of messages already read
        // are repeats.
        for (index, message) in update
            .get("messages")
            .and_then(|messages| messages.as_array())
            .into_iter()
            .flatten()
            .enumerate()
        {
            let place = || format!("byte:{offset}:messages[{index}]");
            state.observe(message, place, found);
        }
        return;
    }
    if state.session_id.is_none() {
        if let Some(id) = value.get("sessionId").and_then(|id| id.as_str()) {
            // The header line; a later one never re-labels the file.
            state.session_id = Some(id.to_string()).filter(|id| !id.is_empty());
            return;
        }
    }
    state.observe(&value, || format!("byte:{offset}"), found);
}

/// Where a previous [`parse_gemini_jsonl_resumable`] stopped.
#[derive(Debug)]
pub struct GeminiResumePoint(JsonlResumePoint<GeminiParseState>);

impl GeminiResumePoint {
    /// Complete bytes consumed, excluding an unterminated tail.
    pub fn offset(&self) -> u64 {
        self.0.offset()
    }
}

/// Result of one [`parse_gemini_jsonl_resumable`] call.
#[derive(Debug, Default)]
pub struct GeminiResumableParse {
    /// A read failure does not mean the transcript was empty.
    pub io_error: Option<String>,
    /// Calls read by this call, in file order.
    pub calls: Vec<GeminiCall>,
    pub dropped: Vec<DroppedUsage>,
    /// True when the previous point's prefix verified and parsing started at
    /// its offset; false for a full read from the start.
    pub resumed: bool,
    /// Where the next call may resume, or `None` when the file could not be
    /// read, so the next call reads it in full.
    pub resume: Option<GeminiResumePoint>,
    /// Bytes fed to SHA-256 by this call: O(window + appended) on a resume.
    pub hashed_bytes: u64,
    /// The read stopped at its part limit, before the end of the file.
    pub more: bool,
    pub counts: GeminiParseCounts,
}

/// Parses a JSONL chat recording, continuing from `previous` when the bytes
/// it consumed are unchanged (the shared resume in `jsonl_resume.rs`). Only
/// newline-terminated lines are consumed.
pub fn parse_gemini_jsonl_resumable(
    path: &Path,
    previous: Option<GeminiResumePoint>,
    check: PrefixCheck,
) -> GeminiResumableParse {
    match try_parse_gemini_jsonl_resumable(
        path,
        previous,
        check,
        &std::sync::atomic::AtomicBool::new(false),
        PartLimit::WHOLE_FILE,
    ) {
        Ok(parsed) => parsed,
        Err(error) => GeminiResumableParse {
            io_error: Some(error.to_string()),
            ..GeminiResumableParse::default()
        },
    }
}

pub fn try_parse_gemini_jsonl_resumable(
    path: &Path,
    previous: Option<GeminiResumePoint>,
    check: PrefixCheck,
    stop: &std::sync::atomic::AtomicBool,
    part: PartLimit,
) -> std::io::Result<GeminiResumableParse> {
    let mut found = Found::default();
    let mut buffer = Vec::with_capacity(4096);
    let collected = std::cell::Cell::new(0);
    let read = read_appended_lines(
        path,
        previous.map(|point| point.0),
        ReadOptions::live(check, stop, part, &collected),
        GeminiParseState::default,
        |state, offset, payload, _| {
            found.counts.lines += 1;
            if let Some(payload) = payload {
                parse_jsonl_line(payload, offset, &mut buffer, state, &mut found);
            } else {
                found.counts.skipped_lines += 1;
            }
            collected.set(found.calls.len() + found.dropped.len());
        },
    )?;
    Ok(GeminiResumableParse {
        io_error: None,
        calls: found.calls,
        dropped: found.dropped,
        resumed: read.resumed,
        resume: Some(GeminiResumePoint(read.cursor.with_state(read.state))),
        hashed_bytes: read.hashed_bytes,
        counts: found.counts,
        more: read.more,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    const SESSION: &str = "2fd93fbe-0000-4000-8000-000000000001";

    /// `[input, output, cached, thoughts, tool]`; `total` follows the
    /// measured identity (cached not added).
    fn tokens(counters: [u64; 5]) -> String {
        let [input, output, cached, thoughts, tool] = counters;
        format!(
            r#"{{"input":{input},"output":{output},"cached":{cached},"thoughts":{thoughts},"tool":{tool},"total":{}}}"#,
            input + output + thoughts + tool
        )
    }

    fn message(id: &str, tokens: &str) -> String {
        format!(
            r#"{{"id":"{id}","timestamp":"2026-02-19T22:20:48.450Z","type":"gemini","content":"ok","thoughts":[],"tokens":{tokens},"model":"gemini-3-flash-preview"}}"#
        )
    }

    fn document(messages: &[String]) -> String {
        format!(
            r#"{{"sessionId":"{SESSION}","projectHash":"665a","startTime":"2026-02-19T22:18:00.000Z","lastUpdated":"2026-02-19T22:22:00.000Z","messages":[{{"id":"u1","timestamp":"2026-02-19T22:20:40.000Z","type":"user","content":"hi"}},{}]}}"#,
            messages.join(",")
        )
    }

    fn file_with(name: &str, contents: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("proj").join("chats").join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, contents).unwrap();
        (dir, path)
    }

    #[test]
    fn a_recordings_session_is_read_from_its_start() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("session-test.json");
        for (text, session) in [
            (
                r#"{"sessionId":"s-1","projectHash":"p","messages":[{"id""#,
                Some("s-1"),
            ),
            (r#"{"kind":{"a":[1]},"sessionId":"s-2"}"#, Some("s-2")),
            (
                "{\"projectHash\":\"p\"}\n{\"sessionId\":\"later line\"}\n",
                None,
            ),
            (r#"{"sessionId":""}"#, None),
            (r#"{"sessionId":7}"#, None),
            ("[]", None),
            ("", None),
        ] {
            std::fs::write(&path, text).unwrap();
            assert_eq!(recording_session(&path).as_deref(), session, "{text}");
        }
    }

    /// Cached input is inside `input` and subtracted; thoughts are outside
    /// `output` and stored beside it.
    #[test]
    fn cached_input_is_subtracted_and_thoughts_kept_apart() {
        let (_dir, path) = file_with(
            "session-a.json",
            &document(&[message("fc", &tokens([8075, 66, 6031, 23, 0]))]),
        );
        let parse = parse_gemini_json_document(&path).unwrap();
        assert_eq!(parse.calls.len(), 1);
        let call = &parse.calls[0];
        assert_eq!(
            call.usage,
            GeminiCallUsage {
                input: DerivedRole::Measured(2044),
                cache_read: Some(6031),
                output: DerivedRole::Measured(66),
                reasoning: Some(23),
            }
        );
        assert_eq!(
            (call.session_id.as_str(), call.message_id.as_str()),
            (SESSION, "fc")
        );
        assert_eq!(call.model.as_deref(), Some("gemini-3-flash-preview"));
        assert!(call.occurred_at_ms.is_some());
    }

    /// An absent counter is omitted, never zero: without `cached` the
    /// uncached part of `input` is unknown; without `thoughts` nothing is
    /// claimed about reasoning.
    #[test]
    fn absent_counters_are_omitted_not_zero() {
        let (_dir, path) = file_with(
            "session-a.json",
            &document(&[message("m", r#"{"input":10,"output":3}"#)]),
        );
        let usage = parse_gemini_json_document(&path).unwrap().calls[0].usage;
        assert_eq!(usage.input, DerivedRole::Underivable);
        assert_eq!(usage.cache_read, None);
        assert_eq!(usage.reasoning, None);
        assert_eq!(usage.output, DerivedRole::Measured(3));
    }

    /// A negative or non-integer counter fails that message: counted, never
    /// zeroed, and the document's other messages still read.
    #[test]
    fn a_malformed_counter_is_counted_and_the_rest_reads() {
        let (_dir, path) = file_with(
            "session-a.json",
            &document(&[
                message("bad", r#"{"input":-1,"output":3}"#),
                message("str", r#"{"input":"10","output":3}"#),
                message("ok", &tokens([10, 3, 0, 0, 0])),
            ]),
        );
        let parse = parse_gemini_json_document(&path).unwrap();
        assert_eq!(parse.counts.skipped_lines, 2);
        assert_eq!(parse.calls.len(), 1);
        assert_eq!(parse.calls[0].message_id, "ok");
    }

    /// A `total` that contradicts the measured identity, or a non-zero
    /// `tool` count, leaves the affected roles underivable.
    #[test]
    fn a_contradicting_total_or_a_tool_count_is_not_priced() {
        let (_dir, path) = file_with(
            "session-a.json",
            &document(&[
                message(
                    "t",
                    r#"{"input":10,"output":3,"cached":4,"thoughts":1,"tool":0,"total":18}"#,
                ),
                message("u", &tokens([10, 3, 4, 1, 2])),
            ]),
        );
        let parse = parse_gemini_json_document(&path).unwrap();
        assert_eq!(parse.calls[0].usage.input, DerivedRole::Underivable);
        assert_eq!(parse.calls[0].usage.output, DerivedRole::Underivable);
        assert_eq!(parse.calls[1].usage.input, DerivedRole::Underivable);
        assert_eq!(parse.calls[1].usage.output, DerivedRole::Measured(3));
        assert_eq!(parse.counts.underivable_roles, 3);
    }

    /// A document that is not a readable recording is counted.
    #[test]
    fn an_unreadable_document_is_counted() {
        let (_dir, path) = file_with("session-a.json", "{\"sessionId\":");
        let parse = parse_gemini_json_document(&path).unwrap();
        assert!(parse.calls.is_empty());
        assert_eq!(parse.counts.usage_not_ingested(), 1);
    }

    /// The JSONL recording: header, appended messages, `$set` updates. A
    /// resumed read yields only new calls; a copy in `$set` is a repeat; a
    /// resumed read plus the first equals one full read.
    #[test]
    fn a_jsonl_recording_resumes_without_duplicates() {
        let header = format!(
            r#"{{"sessionId":"{SESSION}","projectHash":"0f39","startTime":"2026-06-16T21:45:21.315Z","lastUpdated":"2026-06-16T21:45:21.315Z","kind":"main"}}"#
        ) + "\n";
        let first = message("g1", &tokens([100, 5, 60, 2, 0]));
        let (_dir, path) = file_with(
            "session-b.jsonl",
            &(header
                + r#"{"id":"u1","timestamp":"2026-06-16T21:45:21.315Z","type":"user","content":[{"text":"hi"}]}"#
                + "\n"
                + &first
                + "\n"),
        );
        let initial = parse_gemini_jsonl_resumable(&path, None, PrefixCheck::Window);
        assert_eq!(initial.calls.len(), 1);
        assert_eq!(initial.calls[0].usage.input, DerivedRole::Measured(40));
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        writeln!(file, r#"{{"$set":{{"messages":[{first}]}}}}"#).unwrap();
        writeln!(file, "{}", message("g2", &tokens([7, 1, 0, 0, 0]))).unwrap();
        writeln!(file, "not json").unwrap();
        let resumed = parse_gemini_jsonl_resumable(&path, initial.resume, PrefixCheck::Window);
        assert!(resumed.resumed);
        assert_eq!(resumed.counts.lines, 3);
        assert_eq!(resumed.counts.repeated_messages, 1);
        assert_eq!(resumed.counts.skipped_lines, 1);
        assert_eq!(resumed.calls.len(), 1);
        assert_eq!(resumed.calls[0].session_id, SESSION);

        let full = parse_gemini_jsonl_resumable(&path, None, PrefixCheck::Full);
        assert_eq!(full.calls, [initial.calls, resumed.calls].concat());
    }

    /// A message id re-sent with different tokens is counted, not ingested.
    #[test]
    fn a_changed_copy_of_a_message_is_counted_not_emitted() {
        let (_dir, path) = file_with(
            "session-a.json",
            &document(&[
                message("m", &tokens([10, 3, 0, 0, 0])),
                message("m", &tokens([11, 3, 0, 0, 0])),
            ]),
        );
        let parse = parse_gemini_json_document(&path).unwrap();
        assert_eq!(parse.calls.len(), 1);
        assert_eq!(parse.counts.conflicting_messages, 1);
    }

    #[test]
    fn usage_that_is_no_call_is_evidence_with_its_place() {
        let changed = r#"message:"m":changed copy"#;
        let first = message("m", &tokens([10, 3, 0, 0, 0]));
        let other = message("m", &tokens([11, 3, 0, 0, 0]));
        let unnamed = first.replace(r#""id":"m","#, "");
        let messages = [first.clone(), other.clone(), other, unnamed];
        let places = |dropped: &[DroppedUsage]| {
            dropped
                .iter()
                .map(|usage| usage.place.clone())
                .collect::<Vec<_>>()
        };

        let (_dir, path) = file_with("session-a.json", &document(&messages));
        let parse = parse_gemini_json_document(&path).unwrap();
        // The document starts with the person's own message.
        assert_eq!(places(&parse.dropped), [changed, changed, "messages[4]"]);

        let header = format!(r#"{{"sessionId":"{SESSION}"}}"#) + "\n";
        let text = header + &messages.join("\n") + "\n";
        let unnamed_at = text.rfind(&messages[3]).unwrap();
        let update = format!(r#"{{"$set":{{"messages":[{first},{}]}}}}"#, messages[3]);
        let update_at = text.len();
        let (_dir, path) = file_with("session-b.jsonl", &(text + &update + "\n"));
        let parse = parse_gemini_jsonl_resumable(&path, None, PrefixCheck::Window);
        assert_eq!(
            places(&parse.dropped),
            [
                changed.to_owned(),
                changed.to_owned(),
                format!("byte:{unnamed_at}"),
                format!("byte:{update_at}:messages[1]"),
            ]
        );
    }

    #[test]
    fn the_layout_filter_accepts_chat_recordings_only() {
        assert!(is_gemini_chat_recording(Path::new(
            "/h/.gemini/tmp/p/chats/session-1.json"
        )));
        assert!(is_gemini_chat_recording(Path::new(
            "/h/.gemini/tmp/p/chats/6b3c.jsonl"
        )));
        assert!(is_gemini_chat_recording(Path::new(
            "/h/.gemini/tmp/p/session-1.json"
        )));
        for subagent in ["6b3c.jsonl", "6b3c.json"] {
            let path = Path::new("/h/.gemini/tmp/p/chats/2fd93fbe").join(subagent);
            assert!(is_gemini_chat_recording(&path), "{}", path.display());
        }
        for other in [
            "/h/.gemini/tmp/p/chats/2fd93fbe/6b3c.txt",
            "/h/.gemini/tmp/p/chats/2fd93fbe/deeper/6b3c.jsonl",
            "/h/.gemini/tmp/p/2fd93fbe/6b3c.jsonl",
        ] {
            assert!(!is_gemini_chat_recording(Path::new(other)), "{other}");
        }
        assert!(!is_gemini_chat_recording(Path::new(
            "/h/.gemini/tmp/p/logs.json"
        )));
        assert!(!is_gemini_chat_recording(Path::new(
            "/h/.gemini/tmp/p/chats/notes.txt"
        )));
    }
}
