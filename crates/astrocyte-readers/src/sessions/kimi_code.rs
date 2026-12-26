//! Kimi Code session reader. Kimi Code replaced Kimi CLI, whose sessions
//! `kimi.rs` reads.
//!
//! Astrocyte code, not copied from tokscale. The format was read from the
//! program's source, github.com/MoonshotAI/kimi-code at commit b097f5b.
//!
//! Each agent of a session appends to one file,
//! `<home>/sessions/<project>/<session>/agents/<agent>/wire.jsonl`. After each
//! model request it writes a line of type `usage.record`, which is one
//! [`KimiCodeCall`]. Total input is `inputOther + inputCacheRead +
//! inputCacheCreation`, so `inputOther` is the uncached part. Reasoning isn't
//! reported apart from `output`.
//!
//! A line has no id. A call is known by its agent, its time and its position among
//! the usage lines with that time. A line number would not do: when the file is
//! damaged, Kimi Code cuts it back to its valid beginning.

use std::collections::HashMap;
use std::io;
use std::ops::RangeInclusive;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use serde::Deserialize;
use serde_json::Value;

use super::jsonl_resume::{
    read_appended_lines, JsonlResumePoint, PartLimit, PrefixCheck, ReadOptions,
};
use super::normalize_workspace_key;
use super::utils::parse_json_line;
use crate::provider_identity::inferred_provider_from_model;

const WIRE_FILE: &str = "wire.jsonl";
const AGENTS_FOLDER: &str = "agents";
/// What a model's alias begins with when Kimi Code's own login pays for it.
const MANAGED_ALIAS: &str = "kimi-code/";
/// The Model Catalog's provider for that login. The vault's credentials for it,
/// `oauth:kimi` and `apikey:kimi-for-coding`, name the same provider.
const MANAGED_PROVIDER: &str = "kimi-code-plan-global";
/// What the reference of a call outside a turn begins with. `astrocyte-core` keeps
/// calls with such a reference out of the steps of the chat.
const OPERATION_PREFIX: &str = "kimi:operation:";

/// Whether `path` is an agent's file, going by its name and folders.
pub fn is_kimi_code_wire(path: &Path) -> bool {
    let folder = |level: usize| path.ancestors().nth(level).and_then(Path::file_name);
    folder(0).is_some_and(|name| name == WIRE_FILE)
        && folder(2).is_some_and(|name| name == AGENTS_FOLDER)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KimiCodeUsage {
    /// `inputOther`: input that was neither read from the cache nor written to it.
    pub input: u64,
    /// `inputCacheRead`, which can be absent.
    pub cache_read: Option<u64>,
    /// `inputCacheCreation`.
    pub cache_write: u64,
    /// `output`, including any reasoning.
    pub output: u64,
    /// The counts are Kimi Code's own estimate, or what had arrived when the
    /// request ended early, and not the provider's final report.
    pub estimated: bool,
}

/// One model request, from one `usage.record` line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KimiCodeCall {
    /// The name of the session's folder.
    pub session_id: String,
    pub occurred_at_ms: i64,
    pub provider: Option<String>,
    pub model: Option<String>,
    /// The session's folder of work. `None` when `state.json` names none or could
    /// not be read in time.
    pub project_root: Option<String>,
    pub usage: KimiCodeUsage,
}

/// One usage line that is a call or should have been one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KimiCodeRecord {
    /// The call's reference within its session, or where the line starts in the
    /// file if it can't be recorded.
    pub reference: String,
    /// The call, or why the line can't be recorded.
    pub call: Result<KimiCodeCall, String>,
}

/// Counts for one parse call. A resumed parse reports the appended lines alone.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KimiCodeParseCounts {
    /// Complete (newline-terminated) lines consumed.
    pub lines: u64,
    /// Complete lines that are not a JSON object.
    pub skipped_lines: u64,
    /// `usage.record` lines seen.
    pub usage_records: u64,
    /// Those whose counts are all zero: a request that failed.
    pub empty_usage_records: u64,
}

impl KimiCodeParseCounts {
    super::utils::add_parse_counts!(lines, skipped_lines, usage_records, empty_usage_records);
}

/// Parse state for one file, carried across resumed reads.
#[derive(Debug, Default)]
struct KimiCodeParseState {
    /// How many usage lines had each time so far.
    at_time: HashMap<i64, u32>,
    /// Calls read before that wait for the session's `state.json`.
    waiting: Vec<KimiCodeRecord>,
}

/// The members of a line that this reader uses. Lines of other types can use the
/// same names for other things, so nothing is decoded further here.
#[derive(Debug, Deserialize)]
struct WireLine {
    #[serde(rename = "type")]
    kind: Option<Value>,
    time: Option<Value>,
    model: Option<Value>,
    usage: Option<Value>,
    #[serde(rename = "usageScope")]
    usage_scope: Option<Value>,
}

fn text(value: &Option<Value>) -> Option<&str> {
    value.as_ref().and_then(Value::as_str)
}

fn count(usage: &Value, name: &str) -> Result<Option<u64>, String> {
    match usage.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(count) => count
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("usage.{name} is not a token count")),
    }
}

fn decode_usage(usage: Option<&Value>) -> Result<KimiCodeUsage, String> {
    let usage = usage.ok_or("the usage record has no usage")?;
    let required =
        |name: &str| count(usage, name)?.ok_or_else(|| format!("the usage has no {name}"));
    Ok(KimiCodeUsage {
        input: required("inputOther")?,
        cache_read: count(usage, "inputCacheRead")?,
        cache_write: required("inputCacheCreation")?,
        output: required("output")?,
        // Absent means `remote`, a report of the provider.
        estimated: usage
            .get("source")
            .is_some_and(|source| !source.is_null() && source.as_str() != Some("remote")),
    })
}

/// The provider and model that an alias from the user's configuration stands for.
/// The configuration itself isn't read: it can change later, and then an old call
/// would contradict its record.
fn provider_and_model(alias: Option<&str>) -> (Option<String>, Option<String>) {
    let Some(alias) = alias.filter(|alias| !alias.is_empty()) else {
        return (None, None);
    };
    match alias.strip_prefix(MANAGED_ALIAS) {
        Some(model) if !model.is_empty() => (Some(MANAGED_PROVIDER.into()), Some(model.into())),
        _ => (
            inferred_provider_from_model(alias).map(str::to_string),
            Some(alias.into()),
        ),
    }
}

/// The parts of an agent's file that its path names.
struct WirePath<'a> {
    session: &'a Path,
    session_id: String,
    agent_id: String,
}

impl<'a> WirePath<'a> {
    fn of(path: &'a Path) -> io::Result<Self> {
        let folder = |level: usize| path.ancestors().nth(level);
        let name = |level: usize| {
            folder(level)
                .and_then(Path::file_name)
                .map(|name| name.to_string_lossy().into_owned())
        };
        match (folder(3), name(3), name(1)) {
            (Some(session), Some(session_id), Some(agent_id)) => Ok(Self {
                session,
                session_id,
                agent_id,
            }),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "not a file of a Kimi Code session",
            )),
        }
    }

    /// The folder the session works in, or an error if that can't be known now.
    /// `state.json` is written whole, so another read can succeed.
    fn project_root(&self) -> io::Result<Option<String>> {
        let mut text = String::new();
        // Earlier versions kept the file one folder deeper and called the member
        // `workDir`. Kimi Code changes both only when it opens the session again.
        let mut file = match crate::read_io::open(self.session.join("state.json")) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                crate::read_io::open(self.session.join("session-meta").join("state.json"))?
            }
            opened => opened?,
        };
        io::Read::read_to_string(&mut file, &mut text)?;
        let state: Value = serde_json::from_str(&text)?;
        Ok(["cwd", "workDir"]
            .iter()
            .find_map(|member| state.get(member).and_then(Value::as_str))
            .and_then(normalize_workspace_key))
    }
}

fn parse_line(
    payload: &[u8],
    offset: u64,
    path: &WirePath<'_>,
    buffer: &mut Vec<u8>,
    state: &mut KimiCodeParseState,
    counts: &mut KimiCodeParseCounts,
) -> Option<KimiCodeRecord> {
    let Ok(line) = std::str::from_utf8(payload) else {
        counts.skipped_lines += 1;
        return None;
    };
    let line = line.trim();
    if line.is_empty() {
        return None;
    }
    let Some(line) = parse_json_line::<WireLine>(line, buffer) else {
        counts.skipped_lines += 1;
        return None;
    };
    if text(&line.kind) != Some("usage.record") {
        return None;
    }
    counts.usage_records += 1;
    // Every usage line counts, whatever becomes of it, so that a later version
    // that can record more of them gives the others the same references.
    let place = line
        .time
        .as_ref()
        .and_then(Value::as_i64)
        .filter(|time| *time > 0)
        .map(|time| {
            let seen = state.at_time.entry(time).or_default();
            *seen += 1;
            (time, *seen)
        });
    let unreadable = |reason: String| KimiCodeRecord {
        reference: format!("byte {offset}"),
        call: Err(reason),
    };
    let usage = match decode_usage(line.usage.as_ref()) {
        Ok(usage) => usage,
        Err(reason) => return Some(unreadable(reason)),
    };
    if (usage.input, usage.cache_write, usage.output) == (0, 0, 0)
        && usage.cache_read.unwrap_or(0) == 0
    {
        counts.empty_usage_records += 1;
        return None;
    }
    let Some((time, position)) = place else {
        return Some(unreadable(
            "the usage record has no time, so the call can't be told from others".into(),
        ));
    };
    // Only a turn's requests are steps of the chat. The prefix becomes a part of
    // the call's identity, so a scope that isn't known yet gets it from the start.
    let prefix = match text(&line.usage_scope) {
        None | Some("turn") => "",
        Some(_) => OPERATION_PREFIX,
    };
    let (provider, model) = provider_and_model(text(&line.model));
    Some(KimiCodeRecord {
        reference: format!("{prefix}{}:{time}:{position}", path.agent_id),
        call: Ok(KimiCodeCall {
            session_id: path.session_id.clone(),
            occurred_at_ms: time,
            provider,
            model,
            project_root: None,
            usage,
        }),
    })
}

/// Where a previous [`try_parse_kimi_code_wire_resumable`] stopped.
#[derive(Debug)]
pub struct KimiCodeResumePoint(JsonlResumePoint<KimiCodeParseState>);

impl KimiCodeResumePoint {
    /// Complete bytes consumed, excluding an unterminated tail. Calls among them
    /// can still wait for their project; the point keeps them.
    pub fn offset(&self) -> u64 {
        self.0.offset()
    }

    /// Calls in this file still wait for their session's project attribution.
    pub fn awaits_project(&self) -> bool {
        !self.0.state.waiting.is_empty()
    }
}

/// Result of one [`try_parse_kimi_code_wire_resumable`] call.
#[derive(Debug)]
pub struct KimiCodeResumableParse {
    /// What can be recorded now, or never, in file order.
    pub records: Vec<KimiCodeRecord>,
    /// True when parsing went on from the previous point, false for a read from
    /// the start.
    pub resumed: bool,
    pub resume: KimiCodeResumePoint,
    /// Bytes fed to SHA-256 by this call.
    pub hashed_bytes: u64,
    /// The read stopped at its part limit, before the end of the file.
    pub more: bool,
    pub counts: KimiCodeParseCounts,
}

/// Parses an agent's file, continuing from `previous` when the bytes it consumed
/// are unchanged (the shared resume in `jsonl_resume.rs`).
///
/// A call belongs to the project that the session's `state.json` names. While that
/// file can't be read, calls that started in the time `wait_for_project` stay in
/// the resume point, and a later read hands them over. Other calls are handed over
/// without a project.
pub fn try_parse_kimi_code_wire_resumable(
    path: &Path,
    previous: Option<KimiCodeResumePoint>,
    check: PrefixCheck,
    stop: &AtomicBool,
    part: PartLimit,
    wait_for_project: &RangeInclusive<i64>,
) -> io::Result<KimiCodeResumableParse> {
    let wire = WirePath::of(path)?;
    let mut counts = KimiCodeParseCounts::default();
    let mut found = Vec::new();
    let mut buffer = Vec::with_capacity(4096);
    let collected = std::cell::Cell::new(0);
    let mut read = read_appended_lines(
        path,
        previous.map(|point| point.0),
        ReadOptions::live(check, stop, part, &collected),
        KimiCodeParseState::default,
        |state, offset, payload, _| {
            counts.lines += 1;
            if let Some(payload) = payload {
                found.extend(parse_line(
                    payload,
                    offset,
                    &wire,
                    &mut buffer,
                    state,
                    &mut counts,
                ));
            } else {
                counts.skipped_lines += 1;
            }
            collected.set(found.len());
        },
    )?;
    let mut records = std::mem::take(&mut read.state.waiting);
    records.extend(found);
    if records.iter().any(|record| record.call.is_ok()) {
        if let Ok(project_root) = wire.project_root() {
            for call in records
                .iter_mut()
                .filter_map(|record| record.call.as_mut().ok())
            {
                call.project_root.clone_from(&project_root);
            }
        } else {
            (read.state.waiting, records) = records.into_iter().partition(|record| {
                record
                    .call
                    .as_ref()
                    .is_ok_and(|call| wait_for_project.contains(&call.occurred_at_ms))
            });
        }
    }
    Ok(KimiCodeResumableParse {
        records,
        resumed: read.resumed,
        resume: KimiCodeResumePoint(read.cursor.with_state(read.state)),
        hashed_bytes: read.hashed_bytes,
        more: read.more,
        counts,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::path::PathBuf;

    const TIME: i64 = 1_790_000_000_000;
    /// No call waits for its project.
    const NO_WAIT: RangeInclusive<i64> = 0..=0;

    fn line(time: i64, members: &str) -> String {
        format!(
            r#"{{"type":"usage.record","agentId":"main","model":"kimi-code/k3.1-pro","usage":{{"inputOther":10,"output":20,"inputCacheRead":30,"inputCacheCreation":40}},"time":{time}{members}}}"#
        ) + "\n"
    }

    fn head() -> String {
        concat!(
            r#"{"type":"metadata","protocol_version":"1.5","created_at":1790000000000}"#,
            "\n",
            r#"{"type":"context.append_message","time":1790000000000,"model":{"not":"a name"},"usage":[],"message":"hi"}"#,
            "\n",
        )
        .to_string()
    }

    fn wire(contents: &str) -> (tempfile::TempDir, PathBuf) {
        let home = tempfile::tempdir().unwrap();
        let session = home.path().join("sessions").join("wd_p").join("ses-1");
        let path = session.join("agents").join("main").join("wire.jsonl");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, contents).unwrap();
        std::fs::write(session.join("state.json"), r#"{"cwd":"/work/p/"}"#).unwrap();
        (home, path)
    }

    fn state_file(path: &Path) -> PathBuf {
        path.ancestors().nth(3).unwrap().join("state.json")
    }

    fn append(path: &Path, text: &str) {
        let mut file = std::fs::OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(text.as_bytes()).unwrap();
    }

    fn parse_part(
        path: &Path,
        previous: Option<KimiCodeResumePoint>,
        records: usize,
        wait: &RangeInclusive<i64>,
    ) -> KimiCodeResumableParse {
        try_parse_kimi_code_wire_resumable(
            path,
            previous,
            PrefixCheck::Window,
            &AtomicBool::new(false),
            PartLimit {
                records,
                bytes: u64::MAX,
            },
            wait,
        )
        .unwrap()
    }

    fn parse(path: &Path) -> KimiCodeResumableParse {
        parse_part(path, None, usize::MAX, &NO_WAIT)
    }

    fn references(parse: &KimiCodeResumableParse) -> Vec<&str> {
        parse
            .records
            .iter()
            .map(|record| record.reference.as_str())
            .collect()
    }

    fn call(parse: &KimiCodeResumableParse, index: usize) -> &KimiCodeCall {
        parse.records[index].call.as_ref().unwrap()
    }

    #[test]
    fn a_usage_record_is_one_call_with_what_the_line_says() {
        let (_home, path) = wire(&(head() + &line(TIME, r#","usageScope":"turn""#)));
        assert!(is_kimi_code_wire(&path));
        assert!(!is_kimi_code_wire(&path.with_extension("jsonl.bak")));
        assert!(!is_kimi_code_wire(Path::new(
            "sessions/group/id/wire.jsonl"
        )));
        let parse = parse(&path);
        assert_eq!((parse.counts.lines, parse.counts.skipped_lines), (3, 0));
        assert_eq!(references(&parse), ["main:1790000000000:1"]);
        assert_eq!(
            call(&parse, 0),
            &KimiCodeCall {
                session_id: "ses-1".into(),
                occurred_at_ms: TIME,
                provider: Some("kimi-code-plan-global".into()),
                model: Some("k3.1-pro".into()),
                project_root: Some("/work/p".into()),
                usage: KimiCodeUsage {
                    input: 10,
                    cache_read: Some(30),
                    cache_write: 40,
                    output: 20,
                    estimated: false,
                },
            }
        );
    }

    #[test]
    fn an_alias_of_another_login_is_the_model_as_it_stands() {
        for (alias, provider, model) in [
            (r#""my-claude-5""#, Some("anthropic"), Some("my-claude-5")),
            (r#""work/fast""#, None, Some("work/fast")),
            (r#""kimi-code/""#, Some("moonshotai"), Some("kimi-code/")),
            (r#""""#, None, None),
            ("null", None, None),
        ] {
            let (_home, path) = wire(&line(TIME, "").replace(r#""kimi-code/k3.1-pro""#, alias));
            let parse = parse(&path);
            let call = call(&parse, 0);
            assert_eq!(
                (call.provider.as_deref(), call.model.as_deref()),
                (provider, model),
                "{alias}"
            );
        }
    }

    /// The position counts every usage line with that time, also across reads.
    #[test]
    fn lines_with_one_time_are_numbered_across_parts_and_scopes() {
        let zero = line(TIME, "").replace(":10,", ":0,").replace(":20,", ":0,");
        let zero = zero.replace(":30,", ":0,").replace(":40}", ":0}");
        let contents = [
            line(TIME, r#","usageScope":"turn""#),
            zero,
            line(TIME, r#","usageScope":"session""#),
            line(TIME + 1, ""),
            line(TIME, ""),
            line(TIME + 2, r#","usageScope":"prediction""#),
            line(TIME + 3, r#","usageScope":"one that nobody knows yet""#),
        ]
        .concat();
        let expected = [
            "main:1790000000000:1",
            "kimi:operation:main:1790000000000:3",
            "main:1790000000001:1",
            "main:1790000000000:4",
            "kimi:operation:main:1790000000002:1",
            "kimi:operation:main:1790000000003:1",
        ];
        let (_home, path) = wire(&contents);
        let whole = parse(&path);
        assert_eq!(references(&whole), expected);
        assert_eq!(whole.counts.empty_usage_records, 1);

        let mut parts = Vec::new();
        let mut point = None;
        loop {
            let part = parse_part(&path, point.take(), 1, &NO_WAIT);
            parts.extend(part.records);
            if !part.more {
                break;
            }
            point = Some(part.resume);
        }
        assert_eq!(parts, whole.records);
    }

    #[test]
    fn a_file_cut_back_to_its_valid_beginning_keeps_the_references() {
        let (_home, path) = wire(&(line(TIME, "") + "damaged\n" + &line(TIME, "")));
        let first = parse(&path);
        assert_eq!(first.counts.skipped_lines, 1);
        std::fs::write(&path, line(TIME, "") + &line(TIME + 5, "")).unwrap();
        let cut = parse_part(&path, Some(first.resume), usize::MAX, &NO_WAIT);
        assert!(!cut.resumed);
        assert_eq!(
            references(&cut),
            ["main:1790000000000:1", "main:1790000000005:1"]
        );
    }

    #[test]
    fn only_a_report_of_the_provider_is_no_estimate() {
        for (source, estimated) in [
            ("", false),
            (r#","source":"remote""#, false),
            (r#","source":"partial""#, true),
            (r#","source":"estimated""#, true),
        ] {
            let (_home, path) = wire(&line(TIME, "").replace(":40}", &format!(":40{source}}}")));
            assert_eq!(
                call(&parse(&path), 0).usage.estimated,
                estimated,
                "{source}"
            );
        }
        let (_home, path) = wire(&line(TIME, "").replace(r#""inputCacheRead":30,"#, ""));
        assert_eq!(call(&parse(&path), 0).usage.cache_read, None);
    }

    #[test]
    fn a_line_that_cannot_be_recorded_names_its_place_and_reading_goes_on() {
        let first = line(TIME, "");
        let damaged = [
            first.replace(r#","time":1790000000000"#, ""),
            first.replace(":1790000000000}", ":-1}"),
            first.replace(r#""output":20,"#, ""),
            first.replace(r#""output":20,"#, r#""output":-2,"#),
        ];
        for damaged in damaged {
            let (_home, path) = wire(&[&first, &damaged, &first].map(String::as_str).concat());
            let parse = parse(&path);
            assert_eq!(parse.records.len(), 3, "{damaged}");
            assert_eq!(
                parse.records[1].reference,
                format!("byte {}", first.len()),
                "{damaged}"
            );
            assert!(parse.records[1].call.is_err(), "{damaged}");
            assert!(parse.records[2].call.is_ok(), "{damaged}");
        }
    }

    #[test]
    fn a_call_waits_for_its_project_only_for_a_while() {
        let (_home, path) = wire(&(line(TIME - 10, "") + &line(TIME, "")));
        std::fs::remove_file(state_file(&path)).unwrap();
        let wait = TIME - 5..=TIME + 5;
        let first = parse_part(&path, None, usize::MAX, &wait);
        assert_eq!(references(&first), ["main:1789999999990:1"]);
        assert_eq!(call(&first, 0).project_root, None);

        // Half a file is a read that failed, not a session without a folder.
        std::fs::write(state_file(&path), r#"{"cwd":"/wo"#).unwrap();
        append(&path, &line(TIME + 1, ""));
        let second = parse_part(&path, Some(first.resume), usize::MAX, &wait);
        assert!(second.resumed);
        assert_eq!(references(&second), [""; 0]);

        std::fs::write(state_file(&path), r#"{"cwd":"/work/p"}"#).unwrap();
        let third = parse_part(&path, Some(second.resume), usize::MAX, &wait);
        assert_eq!(
            references(&third),
            ["main:1790000000000:1", "main:1790000000001:1"]
        );
        assert_eq!(call(&third, 1).project_root.as_deref(), Some("/work/p"));
        let fourth = parse_part(&path, Some(third.resume), usize::MAX, &wait);
        assert!(fourth.records.is_empty());
    }

    #[test]
    fn a_session_of_an_earlier_version_keeps_its_project() {
        for (place, state, project) in [
            ("state.json", r#"{"workDir":"/work/old"}"#, "/work/old"),
            (
                "session-meta/state.json",
                r#"{"workDir":"/work/older"}"#,
                "/work/older",
            ),
            (
                "session-meta/state.json",
                r#"{"cwd":"/work/moved"}"#,
                "/work/moved",
            ),
            (
                "state.json",
                r#"{"workDir":"/work/old","cwd":"/work/new"}"#,
                "/work/new",
            ),
        ] {
            let (_home, path) = wire(&line(TIME, ""));
            std::fs::remove_file(state_file(&path)).unwrap();
            let file = state_file(&path).with_file_name(place);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, state).unwrap();
            assert_eq!(
                call(&parse(&path), 0).project_root.as_deref(),
                Some(project)
            );
        }
    }

    #[test]
    fn a_state_without_a_folder_is_not_waited_for() {
        let (_home, path) = wire(&line(TIME, ""));
        std::fs::write(state_file(&path), r#"{"id":"ses-1"}"#).unwrap();
        let parse = parse_part(&path, None, usize::MAX, &(TIME - 5..=TIME + 5));
        assert_eq!(call(&parse, 0).project_root, None);
    }
}
