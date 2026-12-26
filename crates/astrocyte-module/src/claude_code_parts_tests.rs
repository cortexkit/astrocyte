//! Calls that were made inside a Claude Code response, from a transcript to the
//! ledger and the pages. The ids and counts are made up.

use super::*;
use crate::ops::{dispatch, OP_CACHE_SESSIONS, OP_CACHE_STEPS};
use crate::refresher::run_iteration_with_claude_code;
use crate::state::test_state;
use astrocyte_core::cache_diagnostics as cache;
use astrocyte_core::ingest::{record_event_in_tx, DeliveryPath, RecordDisposition};
use serde_json::{json, Value};
use tempfile::TempDir;

/// 2096-10-02T07:06:40Z. Far ahead, so no step leaves the feed's day while a
/// test runs.
const START: i64 = 4_000_000_000_000;
const NOW: i64 = START + 3_600_000;
static STOP: AtomicBool = AtomicBool::new(false);

fn usage(input: u64, output: u64, read: u64, writes: [u64; 2]) -> Value {
    json!({"input_tokens": input, "output_tokens": output, "cache_read_input_tokens": read,
        "cache_creation_input_tokens": writes[0] + writes[1],
        "cache_creation": {"ephemeral_5m_input_tokens": writes[0],
                           "ephemeral_1h_input_tokens": writes[1]}})
}

fn entry(kind: &str, model: Option<&str>, mut usage: Value) -> Value {
    usage["type"] = json!(kind);
    if let Some(model) = model {
        usage["model"] = json!(model);
    }
    usage
}

fn advisor() -> Value {
    entry(
        "advisor_message",
        Some("claude-fable-5"),
        usage(77_025, 3_427, 0, [0, 0]),
    )
}

/// The usage of a response in which the model asked for advice and then went on.
/// Its own counts add up both of its turns, but `cache_creation` is the first
/// one's.
fn advised() -> Value {
    let mut total = usage(3, 900, 140_030, [0, 11_142]);
    total["cache_creation_input_tokens"] = json!(12_323);
    total["iterations"] = json!([
        entry("message", None, usage(2, 300, 63_253, [0, 11_142])),
        advisor(),
        entry("message", None, usage(1, 600, 76_777, [1_181, 0])),
    ]);
    total
}

/// The line of response `id`, `minute` minutes after the start of the chat.
fn line(session: &str, id: &str, minute: i64, usage: &Value) -> String {
    let at = START + minute * 60_000;
    let time = format!("2096-10-02T07:{:02}:40.000Z", 6 + minute);
    assert!(at < NOW);
    let line = json!({"type": "assistant", "timestamp": time, "requestId": id,
        "sessionId": session, "cwd": "/work/example",
        "message": {"id": format!("msg_{id}"), "model": "claude-opus-5",
                    "stop_reason": "end_turn", "usage": usage}});
    format!("{line}\n")
}

fn write(home: &TempDir, name: &str, lines: &[String]) {
    let folder = home.path().join("project");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join(name), lines.concat()).unwrap();
}

/// Rows of a statement that selects one JSON text.
fn rows(state: &SharedState, sql: &str) -> Vec<Value> {
    state
        .with_conn(|conn| {
            let mut statement = conn.prepare(sql).map_err(|error| error.to_string())?;
            let rows = statement
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|error| error.to_string())?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|error| error.to_string())?;
            Ok(rows)
        })
        .unwrap()
        .iter()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect()
}

const EVENTS: &str = "SELECT json_array(producer_ref,session,project_root,occurred_at_ms,
        provider,model,vendor_request_id,terminal_status) FROM usage_event ORDER BY event_key";
const QUANTITIES: &str = "SELECT json_array(e.producer_ref,m.role,m.unit,m.source,m.quantity_units)
    FROM measurement m JOIN usage_event e USING(event_key)
    ORDER BY e.event_key,m.role,m.unit";

/// What reading the whole folder from the start adds, as a start does: no event
/// twice, nothing refused, and a healthy source.
fn read_again(state: &SharedState, home: &TempDir) -> ClaudeCodeDrainOutcome {
    let source = ClaudeCodeSource::at(home.path());
    let outcome = source.drain(state, NOW, &STOP).unwrap();
    assert_eq!(outcome.quarantined_refs, BTreeSet::new());
    assert_eq!(outcome.counts.calls_refused, 0);
    run_iteration_with_claude_code(state, &[], &ClaudeCodeSource::at(home.path()), &STOP);
    assert_eq!(state.producer_degraded_reason("claude-code"), None);
    assert_eq!(
        rows(
            state,
            "SELECT json_array(incoming_payload) FROM rejected_delivery"
        ),
        Vec::<Value>::new()
    );
    outcome
}

/// Record a call as version 0.1.0 did, which knew nothing of `iterations`.
fn record_as_before(state: &SharedState, id: &str, minute: i64, measurements: &Value) {
    let request: EventRecordRequest = serde_json::from_value(json!({
        "producer": "claude-code", "producer_ref": id, "session": "chat",
        "project_root": "/work/example", "occurred_at_ms": START + minute * 60_000,
        "terminal_status": "end_turn", "vendor_request_id": id, "provider": "anthropic",
        "model": "claude-opus-5", "charge_basis": "unknown", "measurements": measurements,
    }))
    .unwrap();
    state
        .ordered_write(|tx| {
            let recorded = record_event_in_tx(tx, &request, START, DeliveryPath::Read)
                .map_err(|error| format!("{error:?}"))?;
            assert_eq!(recorded.disposition, RecordDisposition::Recorded);
            Ok(((), true))
        })
        .unwrap();
}

fn measured(role: &str, unit: &str, source: &str, quantity: u64) -> Value {
    json!({"role": role, "unit": unit, "kind": "billed", "source": source,
        "quantity_units": quantity, "quantity_exponent": 0})
}

/// What version 0.1.0 stored for a response with these counts.
fn as_before(input: u64, output: u64, read: u64, writes: [u64; 2]) -> Value {
    json!([
        measured("input", "token", "usage.input_tokens", input),
        measured("output", "token", "usage.output_tokens", output),
        measured("cache_read", "token", "usage.cache_read_input_tokens", read),
        measured(
            "cache_write",
            "token_cache_5m",
            SHORT_OF_RESPONSE,
            writes[0]
        ),
        measured("cache_write", "token_cache_1h", HOUR_OF_RESPONSE, writes[1]),
    ])
}

/// What version 0.1.0 stored for [`advised`].
fn advised_as_before() -> Value {
    as_before(3, 900, 140_030, [0, 11_142])
}

/// The references of the steps that the cache page and the feed serve, which
/// must be the same.
fn served_steps(state: &SharedState) -> Vec<Value> {
    let request = json!({"harness": "claude-code", "session": "chat"});
    let mut history = request.clone();
    history["origin"] = json!("unmanaged");
    let steps = dispatch(state, OP_CACHE_STEPS, history).unwrap();
    let steps = steps["steps"].as_array().unwrap().clone();
    let feed = crate::step_feed::read(state, request)
        .unwrap_or_else(|_| panic!("the feed read was refused"))
        .rows;
    let mut fed = feed
        .iter()
        .map(|row| (row["occurred_at_ms"].as_i64(), &row["step_ref"]))
        .collect::<Vec<_>>();
    fed.sort_by_key(|(at, _)| *at);
    let served = steps.iter().map(|step| &step["step_ref"]);
    assert_eq!(
        served.collect::<Vec<_>>(),
        fed.iter().map(|(_, step)| *step).collect::<Vec<_>>()
    );
    steps
}

#[test]
fn the_calls_inside_a_response_are_recorded_beside_it_and_are_no_steps() {
    let home = TempDir::new().unwrap();
    let mut used = advised();
    let entries = used["iterations"].as_array_mut().unwrap();
    entries.push(entry("compaction", None, usage(50_000, 700, 9, [0, 0])));
    entries.push(advisor());
    // Whether the response's counts include this one is not known.
    entries.push(entry("something_new", None, usage(1, 1, 1, [1, 1])));
    write(
        &home,
        "chat.jsonl",
        &[
            line("chat", "req_1", 0, &usage(5, 10, 60_000, [0, 3_000])),
            line("chat", "req_2", 1, &used),
            line("chat", "req_3", 2, &usage(1, 40, 76_767, [1_500, 0])),
        ],
    );
    let state = test_state();
    let outcome = read_again(&state, &home);
    assert_eq!(
        (outcome.rows_recorded, outcome.counts.unknown_parts),
        (6, 1)
    );

    let event = |id: &str, minute: i64, model: &str, own: bool| {
        json!([
            id,
            "chat",
            "/work/example",
            START + minute * 60_000,
            "anthropic",
            model,
            own.then_some(id),
            own.then_some("end_turn")
        ])
    };
    assert_eq!(
        rows(&state, EVENTS),
        [
            event("req_1", 0, "claude-opus-5", true),
            event("req_2", 1, "claude-opus-5", true),
            event("req_2:advisor:1", 1, "claude-fable-5", false),
            event("req_2:compaction:1", 1, "claude-opus-5", false),
            event("req_2:advisor:2", 1, "claude-fable-5", false),
            event("req_3", 2, "claude-opus-5", true),
        ]
    );
    let quantities = rows(&state, QUANTITIES);
    let of = |id: &str| {
        let mut found = quantities.clone();
        found.retain(|row| row[0] == id);
        found
    };
    let part = |role: &str, unit: &str, source: &str, quantity: u64| {
        json!([
            "req_2:advisor:1",
            role,
            unit,
            format!("usage.iterations.{source}"),
            quantity
        ])
    };
    assert_eq!(
        of("req_2:advisor:1"),
        [
            part("cache_read", "token", "cache_read_input_tokens", 0),
            part(
                "cache_write",
                "token_cache_1h",
                "cache_creation.ephemeral_1h_input_tokens",
                0
            ),
            part(
                "cache_write",
                "token_cache_5m",
                "cache_creation.ephemeral_5m_input_tokens",
                0
            ),
            part("input", "token", "input_tokens", 77_025),
            part("output", "token", "output_tokens", 3_427),
        ]
    );
    assert_eq!(of("req_2")[3][4], 3, "the response keeps its own input");

    let steps = served_steps(&state);
    let served = steps.iter().map(|step| step["step_ref"].as_str().unwrap());
    assert_eq!(served.collect::<Vec<_>>(), ["req_1", "req_2", "req_3"]);
    let request = json!({"since_ms": START, "harness": "claude-code", "origin": "unmanaged"});
    let sessions = dispatch(&state, OP_CACHE_SESSIONS, request).unwrap();
    assert_eq!(sessions["sessions"][0]["steps"], 3);
    assert_eq!(
        rows(
            &state,
            "SELECT json_array(event_key) FROM step_message
             JOIN usage_event USING(event_key) WHERE producer_ref GLOB '*:*'"
        ),
        Vec::<Value>::new(),
        "the message belongs to the response"
    );
    assert_eq!(read_again(&state, &home).rows_recorded, 0);
}

/// A start reads every file again. The response that an earlier version recorded
/// without looking inside stays as it is, and only what it missed is added.
#[test]
fn a_response_recorded_before_only_gains_the_calls_inside_it() {
    let home = TempDir::new().unwrap();
    write(&home, "chat.jsonl", &[line("chat", "req_1", 0, &advised())]);
    let state = test_state();
    record_as_before(&state, "req_1", 0, &advised_as_before());
    let before = rows(&state, QUANTITIES);

    let outcome = read_again(&state, &home);
    assert_eq!((outcome.rows_recorded, outcome.exact_redeliveries), (1, 1));
    let mut after = rows(&state, QUANTITIES);
    after.retain(|row| row[0] == "req_1");
    assert_eq!(after, before);
    let events = rows(&state, EVENTS);
    let recorded = events.iter().map(|event| event[0].as_str().unwrap());
    assert_eq!(recorded.collect::<Vec<_>>(), ["req_1", "req_1:advisor:1"]);
}

/// A count of such a call that can't be read is kept as evidence with its place.
/// The response's own counts and its other calls are recorded all the same.
#[test]
fn an_unreadable_call_inside_a_response_is_set_aside_with_its_place() {
    let home = TempDir::new().unwrap();
    let mut used = advised();
    let mut unreadable = advisor();
    unreadable["output_tokens"] = json!(-1);
    // One more than the ledger can store.
    let mut too_large = advisor();
    too_large["input_tokens"] = json!(1_u64 << 63);
    let entries = used["iterations"].as_array_mut().unwrap();
    entries.push(unreadable);
    entries.push(too_large);
    write(
        &home,
        "chat.jsonl",
        &[
            line("chat", "req_1", 0, &usage(5, 10, 0, [0, 0])),
            line("chat", "req_2", 1, &used),
        ],
    );
    let state = test_state();
    let outcome = ClaudeCodeSource::at(home.path())
        .drain(&state, NOW, &STOP)
        .unwrap();
    assert_eq!(outcome.rows_recorded, 3);
    let places = rows(&state, "SELECT json_array(locator) FROM set_aside_record");
    assert_eq!(places.len(), 1, "both stand in one line: {places:?}");
    assert!(places[0][0].as_str().unwrap().ends_with(":line:2"));
}

/// The unit, source and tokens of each cache write of a call.
fn cache_writes(state: &SharedState, id: &str) -> Vec<Value> {
    let mut writes = rows(state, QUANTITIES);
    writes.retain(|row| row[0] == id && row[1] == "cache_write");
    writes
        .into_iter()
        .map(|row| json!([row[2], row[3], row[4]]))
        .collect()
}

const HOUR_OF_RESPONSE: &str = "usage.cache_creation.ephemeral_1h_input_tokens";
const SHORT_OF_RESPONSE: &str = "usage.cache_creation.ephemeral_5m_input_tokens";
const HOUR_OF_TURNS: &str = "usage.iterations.cache_creation.ephemeral_1h_input_tokens";
const SHORT_OF_TURNS: &str = "usage.iterations.cache_creation.ephemeral_5m_input_tokens";

/// The response's own split leaves out what the model wrote after the advice.
#[test]
fn cache_writes_of_every_turn_keep_their_lifetime() {
    let home = TempDir::new().unwrap();
    // The turns don't add up to the total, so nothing says what is missing.
    let mut short = advised();
    short["iterations"][2]["cache_creation"]["ephemeral_5m_input_tokens"] = json!(1_180);
    // Measured records have a zero total beside a split.
    let mut zero = advised();
    zero["cache_creation_input_tokens"] = json!(0);
    // One turn alone is the response.
    let mut single = advised();
    single["iterations"].as_array_mut().unwrap().truncate(2);
    write(
        &home,
        "chat.jsonl",
        &[
            line("chat", "req_1", 0, &advised()),
            line("chat", "req_2", 1, &short),
            line("chat", "req_3", 2, &zero),
            line("chat", "req_4", 3, &single),
        ],
    );
    let state = test_state();
    read_again(&state, &home);
    assert_eq!(
        cache_writes(&state, "req_1"),
        [
            json!(["token_cache_1h", HOUR_OF_TURNS, 11_142]),
            json!(["token_cache_5m", SHORT_OF_TURNS, 1_181]),
        ]
    );
    for id in ["req_2", "req_3", "req_4"] {
        assert_eq!(
            cache_writes(&state, id),
            [
                json!(["token_cache_1h", HOUR_OF_RESPONSE, 11_142]),
                json!(["token_cache_5m", SHORT_OF_RESPONSE, 0]),
            ],
            "{id}"
        );
    }
}

/// If the first turn wrote nothing, the earlier version stored the total without
/// a lifetime. That is the same call too.
#[test]
fn a_total_recorded_before_without_a_lifetime_is_the_same_call() {
    let home = TempDir::new().unwrap();
    let mut used = advised();
    used["cache_creation_input_tokens"] = json!(1_181);
    used["cache_creation"]["ephemeral_1h_input_tokens"] = json!(0);
    used["iterations"][0] = entry("message", None, usage(2, 300, 63_253, [0, 0]));
    write(&home, "chat.jsonl", &[line("chat", "req_1", 0, &used)]);
    let state = test_state();
    let mut before = advised_as_before();
    before.as_array_mut().unwrap().truncate(3);
    let total = measured(
        "cache_write",
        "token",
        "usage.cache_creation_input_tokens",
        1_181,
    );
    before.as_array_mut().unwrap().push(total);
    record_as_before(&state, "req_1", 0, &before);

    let outcome = read_again(&state, &home);
    assert_eq!((outcome.rows_recorded, outcome.exact_redeliveries), (1, 1));
    assert_eq!(
        cache_writes(&state, "req_1"),
        [json!(["token", "usage.cache_creation_input_tokens", 1_181])]
    );
}

/// The verdict of each step of the chat, its retention and whether its prompt
/// dropped. Standalone history is served from the store and must match the feed,
/// as must the number of lost caches in the list of chats.
fn verdicts(state: &SharedState) -> Vec<Value> {
    let steps = served_steps(state);
    let request = json!({"harness": "claude-code", "session": "chat"});
    let mut history = request.clone();
    history["origin"] = json!("unmanaged");
    let query = serde_json::from_value::<cache::CacheStepsRequest>(history)
        .unwrap()
        .validate()
        .unwrap();
    assert!(state.recent_steps_answer(&query).is_none());
    let stored = state
        .with_read_op(|conn| {
            cache::steps_from_store(conn, &query)
                .map_err(|error| ("internal".into(), format!("{error:?}")))
        })
        .unwrap();
    assert_eq!(json!(steps), json!(stored.steps));
    let verdict = |row: &Value| {
        json!([
            row["step_ref"],
            row["verdict"],
            row["retention"],
            row["prompt_dropped"]
        ])
    };
    let mut fed = crate::step_feed::read(state, request)
        .unwrap_or_else(|_| panic!("the feed read was refused"))
        .rows;
    fed.sort_by_key(|row| row["occurred_at_ms"].as_i64());
    let verdicts = steps.iter().map(verdict).collect::<Vec<_>>();
    assert_eq!(fed.iter().map(verdict).collect::<Vec<_>>(), verdicts);
    let request = json!({"since_ms": START, "harness": "claude-code", "origin": "unmanaged"});
    let sessions = dispatch(state, OP_CACHE_SESSIONS, request).unwrap();
    let lost = steps.iter().filter(|step| {
        let verdict = step["verdict"].as_str().unwrap();
        ["bust", "full_bust"].contains(&verdict)
    });
    assert_eq!(sessions["sessions"][0]["busts"], lost.count());
    verdicts
}

/// The model read the same prefix twice in the second response, so its counts
/// are no measure for the third. Nothing was lost.
#[test]
fn the_step_after_a_response_of_several_turns_is_no_false_alarm() {
    let after = [
        json!(["req_1", "cold_start", null, false]),
        json!(["req_2", "stable", 1.0, false]),
        json!(["req_3", "stable", null, false]),
        // A cache that was there and is gone stays a loss.
        json!(["req_4", "stable", 1.0, false]),
        json!(["req_5", "full_bust", 0.0, false]),
    ];
    let home = TempDir::new().unwrap();
    write(
        &home,
        "chat.jsonl",
        &[
            line("chat", "req_1", 0, &usage(5, 10, 60_000, [0, 3_000])),
            line("chat", "req_2", 1, &advised()),
            line("chat", "req_3", 2, &usage(1, 40, 76_767, [1_500, 0])),
            line("chat", "req_4", 3, &advised()),
            line("chat", "req_5", 4, &usage(80_000, 40, 0, [0, 0])),
        ],
    );
    let state = test_state();
    state.rebuild_recent_steps();
    read_again(&state, &home);
    assert_eq!(verdicts(&state), after);

    // Calls that an earlier version recorded learn it when a start reads the
    // file again. Until then they are compared as they were.
    let state = test_state();
    state.rebuild_recent_steps();
    record_as_before(&state, "req_1", 0, &as_before(5, 10, 60_000, [0, 3_000]));
    record_as_before(&state, "req_2", 1, &advised_as_before());
    record_as_before(&state, "req_3", 2, &as_before(1, 40, 76_767, [1_500, 0]));
    record_as_before(&state, "req_4", 3, &advised_as_before());
    record_as_before(&state, "req_5", 4, &as_before(80_000, 40, 0, [0, 0]));
    let before = verdicts(&state);
    assert_eq!(
        (&before[2][1], &before[2][3]),
        (&json!("bust"), &json!(true))
    );
    read_again(&state, &home);
    assert_eq!(verdicts(&state), after);
}

/// `/branch`, `/fork` and `--fork-session` write the lines of a chat again under
/// the session of the new one. Whichever file is read first keeps the calls, also
/// those inside a response, and the other one is no fault of the source.
#[test]
fn a_branched_chat_repeats_no_call_and_leaves_the_source_healthy() {
    for [first, second] in [["chat", "branch"], ["branch", "chat"]] {
        let home = TempDir::new().unwrap();
        let lines = |session: &str| {
            [
                line(session, "req_1", 0, &usage(5, 10, 60_000, [0, 3_000])),
                line(session, "req_2", 1, &advised()),
            ]
        };
        write(&home, "1.jsonl", &lines(first));
        let state = test_state();
        assert_eq!(read_again(&state, &home).rows_recorded, 3);
        let recorded = rows(&state, EVENTS);
        let quantities = rows(&state, QUANTITIES);

        let mut branched = lines(second).to_vec();
        branched.push(line(second, "req_3", 2, &usage(1, 40, 76_767, [1_500, 0])));
        write(&home, "2.jsonl", &branched);
        let outcome = read_again(&state, &home);
        assert_eq!(
            (
                outcome.rows_recorded,
                outcome.exact_redeliveries,
                outcome.copies_skipped
            ),
            // The start opens only the new file.
            (1, 0, 3)
        );
        let events = rows(&state, EVENTS);
        assert_eq!(events[..3], recorded);
        assert_eq!(
            (&events[3][0], &events[3][1]),
            (&json!("req_3"), &json!(second))
        );
        assert_eq!(rows(&state, QUANTITIES)[..quantities.len()], quantities);
    }
}

/// A branch can hold a response that an earlier version recorded by its first
/// turn's split from the original chat. That is still the same call.
#[test]
fn a_copy_of_a_response_recorded_before_is_skipped() {
    let home = TempDir::new().unwrap();
    write(&home, "2.jsonl", &[line("branch", "req_1", 0, &advised())]);
    let state = test_state();
    record_as_before(&state, "req_1", 0, &advised_as_before());
    let outcome = read_again(&state, &home);
    assert_eq!((outcome.rows_recorded, outcome.copies_skipped), (1, 1));
}

/// Only the session may differ. Another count, project, time or model under a
/// request id that is already recorded is a contradiction, as it always was.
#[test]
fn a_call_that_differs_in_more_than_its_session_is_no_copy() {
    let original = line("chat", "req_1", 0, &usage(5, 10, 60_000, [0, 3_000]));
    for (member, value) in [
        ("/message/usage/output_tokens", json!(11)),
        ("/cwd", json!("/work/other")),
        ("/timestamp", json!("2096-10-02T07:06:41.000Z")),
        ("/message/model", json!("claude-sonnet-5")),
        ("/message/stop_reason", json!("tool_use")),
    ] {
        let home = TempDir::new().unwrap();
        let mut copy: Value = serde_json::from_str(&original).unwrap();
        copy["sessionId"] = json!("branch");
        *copy.pointer_mut(member).unwrap() = value;
        write(&home, "1.jsonl", std::slice::from_ref(&original));
        write(&home, "2.jsonl", &[format!("{copy}\n")]);
        let state = test_state();
        run_iteration_with_claude_code(&state, &[], &ClaudeCodeSource::at(home.path()), &STOP);
        assert_eq!(rows(&state, EVENTS).len(), 1, "{member}");
        assert_eq!(
            rows(
                &state,
                "SELECT json_array(producer_ref) FROM rejected_delivery"
            ),
            [json!(["req_1"])],
            "{member}"
        );
        let reason = state.producer_degraded_reason("claude-code").unwrap();
        assert!(reason.contains("1 Claude Code deliveries"), "{reason}");
    }
}
