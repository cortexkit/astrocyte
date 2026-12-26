//! Going back through a chat with `before_cursor`, and the chats on Model
//! Runner, whose recorded attempts are served although its live rows aren't
//! built from them.

use super::*;
use crate::broca::{record_attempt_in_tx, Attempt, AttemptCall, AttemptDetail};
use crate::ingest::INCLUSIVE_OUTPUT_SOURCE;
use crate::pricing::XAI_OUTPUT_INCLUDES_REASONING_FROM_MS;

const CHAT: &str = "chat";

/// One provider attempt as Model Runner exports it. The other members of the
/// recorded attempt don't matter to a step.
#[derive(Clone)]
struct Try {
    id: String,
    at: Option<i64>,
    counts: StepCounts,
    /// The source and the size of the stored output.
    output: Option<(&'static str, u64)>,
    reasoning: Option<u64>,
    provider: &'static str,
    outcome: &'static str,
    content_received: bool,
    /// How many models answered. Each gets a call of its own.
    models: usize,
}

fn attempt(id: impl std::fmt::Display, at: Option<i64>, counts: StepCounts) -> Try {
    Try {
        id: format!("att_{id}"),
        at,
        counts,
        output: Some(("usage.output_tokens-reasoning_tokens", 7)),
        reasoning: None,
        provider: "anthropic",
        outcome: "complete",
        content_received: true,
        models: 1,
    }
}

fn record_attempts(conn: &mut Connection, session: &str, attempts: &[Try]) {
    let tx = conn.transaction().unwrap();
    for (seq, tried) in (1..).zip(attempts) {
        let fact_id = format!("fact-{session}-{}", tried.id);
        let mut measurements = Vec::new();
        for (role, units) in [
            ("input", tried.counts.input),
            ("cache_read", tried.counts.cache_read),
            ("cache_write", tried.counts.cache_write),
            ("reasoning", tried.reasoning),
        ] {
            measurements.extend(units.map(|units| token(role, "token", Some(units))));
        }
        measurements.extend(tried.output.map(|(source, units)| MeasurementInput {
            source: source.into(),
            ..token("output", "token", Some(units))
        }));
        let call = |index: usize| AttemptCall {
            event: EventRecordRequest {
                producer: MODEL_RUNNER.into(),
                session: Some(session.into()),
                occurred_at_ms: tried.at,
                run_ref: Some("run".into()),
                provider: Some(tried.provider.into()),
                model: Some(format!("model-{index}")),
                measurements: measurements.clone(),
                ..cc_request(&format!("model_attempt:{fact_id}:{index}"))
            },
            estimated_measurements: Default::default(),
            served_service_tier: None,
            mode: None,
            segment_fact_id: None,
        };
        let recorded = Attempt {
            fact_id: fact_id.clone(),
            detail: AttemptDetail {
                attempt_id: Some(tried.id.clone()),
                step_id: seq,
                attempt: 0,
                outcome: tried.outcome.into(),
                http_status: None,
                content_received: tried.content_received,
                response_bytes: 0,
                recorded_at_ms: 1,
                requested_service_tier: "standard".into(),
                served_speed: None,
                served_account_ref: None,
            },
            calls: (0..tried.models).map(call).collect(),
        };
        record_attempt_in_tx(&tx, &recorded, 1).unwrap();
    }
    tx.commit().unwrap();
}

/// The sum of a whole run, as Model Runner's calls were recorded before they
/// were recorded one by one.
fn run_sum(index: u64, at: Option<i64>, cache_read: u64) -> Step {
    let sum = counts(Some(400_000), Some(cache_read), None);
    step(MODEL_RUNNER, CHAT, index, at, sum)
}

fn page(
    conn: &Connection,
    harness: &str,
    limit: usize,
    before_cursor: Option<i64>,
) -> Result<StepsReply, CacheError> {
    let query = StepsQuery {
        before_cursor,
        ..query(harness, CHAT, limit, None)
    };
    steps_from_store(conn, &query)
}

/// The chat's steps read page by page from the newest back, joined.
fn joined_pages(conn: &Connection, harness: &str, size: usize) -> Vec<CacheStep> {
    let whole = page(conn, harness, 1_000, None).unwrap();
    let mut steps = Vec::new();
    let mut before = None;
    loop {
        let reply = page(conn, harness, size, before).unwrap();
        assert_eq!(reply.undated_steps, whole.undated_steps);
        let left = whole.steps.len() - steps.len();
        assert_eq!(reply.steps.len(), size.min(left), "{harness}, size {size}");
        assert_eq!(reply.earlier_steps, size < left, "{harness}, size {size}");
        before = reply.steps.first().map(|step| step.cursor);
        steps.splice(0..0, reply.steps);
        if !reply.earlier_steps {
            return steps;
        }
    }
}

/// A place on a coarse grid, so that steps share a time and later ones are
/// recorded before earlier ones.
fn tied_time(index: u64) -> i64 {
    1_000 + i64::try_from(index * 7 % 11).unwrap() * 100
}

/// Every page size gives the steps one read of the whole chat gives, with
/// steps at the same time, late arrivals, undated steps and events between
/// them that aren't steps.
#[test]
fn pages_joined_together_equal_one_read_of_the_whole_chat() {
    for harness in ["claude-code", ANTIGRAVITY, MODEL_RUNNER] {
        let mut conn = conn();
        for (index, counts) in (0_u64..).zip(varied_steps(40)) {
            // A payer record always has a time.
            let undated = harness != ANTIGRAVITY && index % 13 == 5;
            let at = (!undated).then(|| tied_time(index));
            let small = super::counts(Some(40), Some(300), None);
            match harness {
                MODEL_RUNNER => {
                    record(&mut conn, &[run_sum(index, at, 700_000)]);
                    let split = Try {
                        models: 2,
                        ..attempt(format!("split_{index}"), at, small)
                    };
                    record_attempts(&mut conn, CHAT, &[split, attempt(index, at, counts)]);
                }
                ANTIGRAVITY => {
                    let title =
                        payer_call(ANTIGRAVITY, "title", CHAT, index, tied_time(index), small);
                    record(&mut conn, &[title, step(harness, CHAT, index, at, counts)]);
                }
                _ => {
                    let other = step("pi", CHAT, index, at, small);
                    record(&mut conn, &[other, step(harness, CHAT, index, at, counts)]);
                }
            }
        }
        let whole = page(&conn, harness, 1_000, None).unwrap();
        let undated = if harness == ANTIGRAVITY { 0 } else { 3 };
        assert_eq!(whole.undated_steps, undated, "{harness}");
        assert_eq!(whole.steps.len() + usize::try_from(undated).unwrap(), 40);
        assert!(!whole.earlier_steps);
        let ordered = |a: &CacheStep, b: &CacheStep| {
            (a.occurred_at_ms, a.cursor) < (b.occurred_at_ms, b.cursor)
        };
        assert!(whole.steps.windows(2).all(|two| ordered(&two[0], &two[1])));
        let verdicts = whole
            .steps
            .iter()
            .map(|step| step.verdict)
            .collect::<std::collections::BTreeSet<_>>();
        assert!(verdicts.len() >= 5, "{harness}: {verdicts:?}");
        for size in 1..=whole.steps.len() {
            assert_eq!(joined_pages(&conn, harness, size), whole.steps, "{size}");
        }
        // Nothing comes before the first step.
        let first = whole.steps[0].cursor;
        let none = page(&conn, harness, 5, Some(first)).unwrap();
        assert_eq!((none.steps.len(), none.earlier_steps), (0, false));
        assert_eq!(none.undated_steps, undated);
    }
}

/// The expected steps are derived here from what was recorded, without the
/// store: only whole attempts count, and neither a run sum nor a split attempt
/// is a step, a baseline, or a reason to say that the chat reads its cache.
#[test]
fn only_whole_attempts_of_model_runner_are_steps() {
    for reads in [true, false] {
        let mut conn = conn();
        let mut rng = Lcg(0xb0ca);
        let mut expected = Vec::new();
        let mut undated = 0;
        for index in 0..300_u64 {
            let slot = i64::try_from(rng.below(40)).unwrap();
            let at = (rng.below(12) != 0).then_some(1_000 + slot * 100);
            match rng.below(8) {
                0 | 1 => record(&mut conn, &[run_sum(index, at, 900_000)]),
                2 => {
                    let split = Try {
                        models: 2,
                        ..attempt(index, at, counts(Some(5), Some(800_000), None))
                    };
                    record_attempts(&mut conn, CHAT, &[split]);
                }
                _ => {
                    let cache_read = match rng.below(6) {
                        0 => None,
                        1 => Some(0),
                        _ => Some(if reads { 1 + rng.below(90_000) } else { 0 }),
                    };
                    let counts = counts(Some(rng.below(40_000)), cache_read, None);
                    record_attempts(&mut conn, CHAT, &[attempt(index, at, counts)]);
                    match at {
                        Some(at) => expected.push((at, index, counts)),
                        None => undated += 1,
                    }
                }
            }
        }
        expected.sort_by_key(|(at, index, _)| (*at, *index));
        let counts = expected.iter().map(|step| step.2).collect::<Vec<_>>();
        let derived = derive(CacheModel::Explicit, reads, Lead::default(), &counts)
            .into_iter()
            .zip(&expected)
            .map(|(step, (_, index, _))| (format!("att_{index}"), step))
            .collect::<Vec<_>>();
        let whole = page(&conn, MODEL_RUNNER, 1_000, None).unwrap();
        let served = whole
            .steps
            .iter()
            .map(|step| {
                let values = Derived {
                    prompt: step.prompt,
                    retention: step.retention,
                    verdict: step.verdict,
                    prompt_dropped: step.prompt_dropped,
                };
                (step.step_ref.clone(), values)
            })
            .collect::<Vec<_>>();
        assert!(served.len() > 150);
        assert_eq!(served, derived);
        assert!(undated > 0);
        assert_eq!(whole.undated_steps, undated);
        if !reads {
            assert!(derived.iter().all(|(_, s)| s.verdict == Verdict::Unknown));
        }
        for size in [1, 17, 100] {
            assert_eq!(joined_pages(&conn, MODEL_RUNNER, size), whole.steps);
            assert_eq!(
                walking(|| joined_pages(&conn, MODEL_RUNNER, size)),
                whole.steps,
                "the cache-read projection and the ledger agree"
            );
        }
    }
}

/// A chat whose calls were all recorded before attempts were has no steps.
#[test]
fn a_chat_of_run_sums_has_no_steps() {
    let mut conn = conn();
    let sums = (0..5).map(|index| run_sum(index, Some(1_000), 9));
    record(&mut conn, &sums.collect::<Vec<_>>());
    record(&mut conn, &[run_sum(5, None, 9)]);
    let reply = page(&conn, MODEL_RUNNER, 10, None).unwrap();
    assert_eq!(
        serde_json::to_value(reply).unwrap(),
        serde_json::json!({
            "harness": "broca", "session": CHAT, "steps": [],
            "earlier_steps": false, "undated_steps": 0,
        })
    );
}

#[test]
fn a_model_runner_step_says_how_its_attempt_ended() {
    let endings = [
        ("complete", true, "completed"),
        ("complete", false, "completed"),
        ("cancelled", true, "cancelled"),
        ("cancelled", false, "cancelled"),
        ("chunk_error", true, "cut"),
        ("connect_failed", false, "failed"),
        ("a_later_outcome", true, "cut"),
        ("a_later_outcome", false, "failed"),
    ];
    let attempts = (0..)
        .zip(endings)
        .map(|(index, (outcome, content_received, _))| Try {
            outcome,
            content_received,
            ..attempt(index, Some(index), counts(None, None, None))
        })
        .collect::<Vec<_>>();
    let mut conn = conn();
    record_attempts(&mut conn, CHAT, &attempts);
    let served = page(&conn, MODEL_RUNNER, 10, None).unwrap().steps;
    assert_eq!(served.len(), endings.len());
    for ((step, tried), (outcome, _, finish)) in served.iter().zip(&attempts).zip(endings) {
        assert_eq!(step.finish.as_deref(), Some(finish), "{outcome}");
        assert_eq!(step.step_ref, tried.id);
        assert_eq!(step.context_limit, None);
        assert_eq!(step.run_id.as_deref(), Some("run"));
    }
}

/// A served output includes the reasoning once, whether or not the stored one
/// does. Which xAI outputs do is decided by their time.
#[test]
fn a_model_runner_output_counts_its_reasoning_once() {
    let from = XAI_OUTPUT_INCLUDES_REASONING_FROM_MS;
    let disjoint = "usage.output_tokens-reasoning_tokens";
    let cases = [
        ("xai", from - 1, INCLUSIVE_OUTPUT_SOURCE, 100, Some(130)),
        ("xai", from, INCLUSIVE_OUTPUT_SOURCE, 100, Some(100)),
        ("xai", from + 1, disjoint, 100, Some(130)),
        ("openai", from - 2, INCLUSIVE_OUTPUT_SOURCE, 100, Some(100)),
        // An output smaller than the reasoning inside it is no output.
        ("xai", from + 2, INCLUSIVE_OUTPUT_SOURCE, 20, None),
    ];
    for (provider, at, source, stored, served) in cases {
        let mut conn = conn();
        let tried = Try {
            provider,
            output: Some((source, stored)),
            reasoning: Some(30),
            ..attempt(1, Some(at), counts(Some(5), Some(5), None))
        };
        record_attempts(&mut conn, CHAT, &[tried]);
        let step = page(&conn, MODEL_RUNNER, 1, None).unwrap().steps.remove(0);
        assert_eq!(step.output, served, "{provider} at {at} from {source}");
        assert_eq!(step.reasoning, Some(30));
    }
}

/// `before_cursor` names a dated step of the chat. Anything else is refused,
/// so a mistaken cursor never reads as the start of the chat.
#[test]
fn a_before_cursor_that_is_no_step_of_the_chat_is_refused() {
    let mut conn = conn();
    let any = counts(Some(1), Some(1), None);
    let mut elsewhere = step("pi", "other", 2, Some(20), any);
    elsewhere.step_ref = "elsewhere".into();
    record(
        &mut conn,
        &[
            step("pi", CHAT, 0, Some(10), any),
            step("pi", CHAT, 1, None, any),
            elsewhere,
            step("claude-code", CHAT, 3, Some(30), any),
            run_sum(4, Some(40), 9),
        ],
    );
    let split = Try {
        models: 2,
        ..attempt("split", Some(50), any)
    };
    record_attempts(&mut conn, CHAT, &[split, attempt(0, Some(60), any)]);
    let refusal = |harness: &str, cursor: i64| match page(&conn, harness, 5, Some(cursor)) {
        Err(CacheError::Refused(refusal)) => Some((refusal.code(), refusal.message())),
        Err(CacheError::Store(error)) => panic!("{error}"),
        Ok(_) => None,
    };
    // In the order they were recorded: two calls of the split attempt, then
    // the whole one.
    assert_eq!(refusal("pi", 1), None);
    assert_eq!(refusal(MODEL_RUNNER, 8), None);
    for (harness, cursor, what) in [
        ("pi", 0, "no step"),
        ("pi", 99, "no step yet"),
        ("pi", 2, "an undated step"),
        ("pi", 3, "a step of another chat"),
        ("pi", 4, "another harness's step"),
        ("pi", 8, "an attempt"),
        (MODEL_RUNNER, 1, "another harness's step"),
        (MODEL_RUNNER, 5, "a run sum"),
        (MODEL_RUNNER, 6, "a call of a split attempt"),
        (MODEL_RUNNER, 7, "a call of a split attempt"),
        (ANTIGRAVITY, 1, "another harness's step"),
    ] {
        let (code, message) = refusal(harness, cursor).unwrap_or_else(|| panic!("{what}"));
        assert_eq!(code, "invalid_request", "{what}");
        assert!(message.contains(&format!("before_cursor {cursor} ")));
    }

    let request = |after_cursor, before_cursor| CacheStepsRequest {
        origin: StepOrigin::Cortexkit,
        harness: "pi".into(),
        session: CHAT.into(),
        limit: None,
        after_cursor,
        before_cursor,
    };
    let both = request(Some(1), Some(1)).validate().unwrap_err();
    assert_eq!(both.code(), "invalid_request");
    assert_eq!(
        request(None, Some(1)).validate().unwrap().before_cursor,
        Some(1)
    );
}

/// The steps read alone serves Model Runner. The session list doesn't, and
/// neither message names a harness the operation refuses.
#[test]
fn only_the_steps_read_serves_model_runner() {
    assert!(!CACHE_HARNESSES.contains(&MODEL_RUNNER));
    let request = |harness: &str| CacheStepsRequest {
        origin: StepOrigin::Cortexkit,
        harness: harness.into(),
        session: CHAT.into(),
        limit: None,
        after_cursor: None,
        before_cursor: None,
    };
    assert!(request(MODEL_RUNNER).validate().is_ok());
    let steps = request("goose").validate().unwrap_err().message();
    assert!(steps.ends_with(", broca"), "{steps}");
    let sessions = CacheSessionsRequest {
        origin: StepOrigin::Cortexkit,
        since_ms: None,
        harness: Some(MODEL_RUNNER.into()),
        limit: None,
    };
    let Err(CacheError::Refused(refusal)) = cache_sessions(&conn(), sessions, 1) else {
        panic!("the session list served Model Runner");
    };
    assert_eq!(refusal.code(), "unknown_harness");
    assert!(refusal.message().ends_with("opencode, pi"));
}

#[test]
fn model_runner_attempts_cannot_be_requested_as_unmanaged() {
    let mut conn = conn();
    record_attempts(
        &mut conn,
        CHAT,
        &[attempt(
            "managed",
            Some(10),
            counts(Some(10), Some(20), None),
        )],
    );
    let managed = page(&conn, MODEL_RUNNER, 10, None).unwrap();
    assert_eq!(managed.steps.len(), 1);
    let mut unmanaged = StepsQuery {
        origin: StepOrigin::Unmanaged,
        ..query(MODEL_RUNNER, CHAT, 10, None)
    };
    assert!(steps_from_store(&conn, &unmanaged)
        .unwrap()
        .steps
        .is_empty());
    unmanaged.before_cursor = Some(managed.steps[0].cursor);
    assert!(matches!(
        steps_from_store(&conn, &unmanaged),
        Err(CacheError::Refused(CacheRefusal::InvalidRequest(_)))
    ));
}

/// The VM steps of each session statement while `work` runs.
fn costs(
    conn: &Connection,
    sql: &SessionSql,
    work: impl FnOnce(),
) -> std::collections::BTreeMap<&'static str, i32> {
    use rusqlite::StatementStatus::VmStep;
    conn.set_prepared_statement_cache_capacity(128);
    let statements = session_statements(sql);
    for (_, sql) in statements {
        conn.prepare_cached(sql).unwrap().reset_status(VmStep);
    }
    work();
    statements
        .iter()
        .map(|(label, sql)| (*label, conn.prepare_cached(sql).unwrap().get_status(VmStep)))
        .collect()
}

/// Each statement cost the same but for a small constant. How the rows happen
/// to lie on the store's pages adds a step here and there, and with run sums the
/// chat's first positive cache read is no attempt, so a second one is looked up.
/// Passing over thousands of rows costs far more than what is allowed here.
fn assert_same_cost(
    left: &std::collections::BTreeMap<&'static str, i32>,
    right: &std::collections::BTreeMap<&'static str, i32>,
) {
    for (label, steps) in left {
        let difference = (steps - right[label]).abs();
        assert!(
            difference <= steps / 100 + 100,
            "{label}: {steps} and {} VM steps",
            right[label]
        );
    }
}

/// The cursor of the chat's step number `index`, counted from the oldest.
fn step_cursor(conn: &Connection, index: u64) -> i64 {
    conn.query_row(
        "SELECT cursor FROM broca_attempt_detail JOIN cache_step_sequence USING (event_key)
         ORDER BY event_key LIMIT 1 OFFSET ?1",
        [i64::try_from(index).unwrap()],
        |row| row.get(0),
    )
    .unwrap()
}

/// A page costs the same in a short and in a long chat, and the run sums before
/// the first attempt cost nothing until a page reaches that attempt. That page
/// passes over them in one statement, once.
#[test]
fn a_model_runner_page_costs_the_same_whatever_the_chats_length() {
    const LIMIT: usize = 100;
    let store = |attempts: u64, sums: u64| {
        let mut conn = conn();
        let sums = (0..sums)
            .map(|index| {
                // The earliest sums have no time.
                let at = i64::try_from(index).unwrap();
                run_sum(index, (index % 10 != 0).then_some(at), 900_000)
            })
            .collect::<Vec<_>>();
        record(&mut conn, &sums);
        let attempts = (0..attempts)
            .map(|index| {
                let at = 1_000_000 + i64::try_from(index).unwrap();
                attempt(index, Some(at), counts(Some(100), Some(50_000), Some(100)))
            })
            .collect::<Vec<_>>();
        record_attempts(&mut conn, CHAT, &attempts);
        conn
    };
    let cost = |conn: &Connection, before: Option<i64>, steps: usize, earlier: bool| {
        costs(conn, &ATTEMPT_SQL, || {
            let reply = page(conn, MODEL_RUNNER, LIMIT, before).unwrap();
            assert_eq!((reply.steps.len(), reply.earlier_steps), (steps, earlier));
            assert_eq!(reply.undated_steps, 0);
        })
    };
    let stores = [(1_000, 0), (20_000, 0), (1_000, 5_000)];
    let costs = stores.map(|(attempts, sums)| {
        let conn = store(attempts, sums);
        let newest = cost(&conn, None, LIMIT, true);
        let middle = cost(&conn, Some(step_cursor(&conn, attempts / 2)), LIMIT, true);
        let full_first = cost(&conn, Some(step_cursor(&conn, 100)), LIMIT, false);
        let short_first = cost(&conn, Some(step_cursor(&conn, 40)), 40, false);
        let total = |cost: &std::collections::BTreeMap<_, i32>| cost.values().sum::<i32>();
        println!(
            "{attempts} attempts after {sums} run sums: newest page {}, middle page {}, \
             first page {} VM steps",
            total(&newest),
            total(&middle),
            total(&full_first)
        );
        [newest, middle, full_first, short_first]
    });
    let [short, long, after_sums] = &costs;
    for (page, short) in short.iter().enumerate() {
        assert_same_cost(short, &long[page]);
        let reaches_the_sums = page >= 2;
        if !reaches_the_sums {
            assert_same_cost(short, &after_sums[page]);
            continue;
        }
        let mut passing = after_sums[page].clone();
        let window = passing.get_mut("steps window").unwrap();
        let passed = *window - short["steps window"];
        assert!((4_500..4_500 * 20).contains(&passed), "{passed}");
        *window -= passed;
        assert_same_cost(short, &passing);
    }
}

/// The other harnesses' chats cost the same to go back through, too.
#[test]
fn a_middle_page_costs_the_same_whatever_the_chats_length() {
    for (harness, sql) in [(CLAUDE_CODE, &SIDE_CALLS_SQL), (ANTIGRAVITY, &PAYER_SQL)] {
        let cost = |length: u64| {
            let mut conn = conn();
            let steps = (0..length)
                .map(|index| {
                    let at = i64::try_from(index).unwrap();
                    let counts = counts(Some(100), Some(50_000), None);
                    step(harness, CHAT, index, Some(at), counts)
                })
                .collect::<Vec<_>>();
            record(&mut conn, &steps);
            costs(&conn, sql, || {
                let middle = i64::try_from(length / 2).unwrap();
                let reply = page(&conn, harness, 50, Some(middle)).unwrap();
                assert_eq!((reply.steps.len(), reply.earlier_steps), (50, true));
            })
        };
        assert_same_cost(&cost(300), &cost(3_000));
    }
}

/// Every read of a Model Runner chat seeks: the chat's own index range or one
/// row at a time, never the attempts or the events as a whole.
#[test]
fn model_runner_reads_seek_the_chat_and_its_attempts() {
    let mut conn = conn();
    let attempts = (0..50)
        .map(|index| attempt(index, Some(index), counts(Some(1), Some(1), None)))
        .collect::<Vec<_>>();
    record_attempts(&mut conn, CHAT, &attempts);
    for (label, sql) in session_statements(&ATTEMPT_SQL) {
        let plan = plan(&conn, sql);
        for line in plan.lines() {
            let scan = line.starts_with("SCAN ") && line != "SCAN CONSTANT ROW";
            // The unit list is a constant of three rows.
            assert!(
                !scan || line.contains("cache_token_unit"),
                "{label}: {plan}"
            );
            if line.starts_with("SEARCH e ") {
                let seeks =
                    line.contains("usage_event_session_time") || line.contains("PRIMARY KEY");
                assert!(seeks, "{label}: {plan}");
            }
            for table in ["a", "b"] {
                if line.starts_with(&format!("SEARCH {table} ")) {
                    assert!(line.contains("(rowid=?)"), "{label}: {plan}");
                }
            }
            if line.starts_with("SEARCH o ") {
                assert!(
                    line.contains("(fact_id=? AND share_index>?)"),
                    "{label}: {plan}"
                );
            }
        }
        assert!(!plan.contains("TEMP B-TREE"), "{label}: {plan}");
    }
    let undated = plan(&conn, ATTEMPT_SQL.undated);
    assert!(
        undated.contains("(session=? AND occurred_at_ms=? AND rowid>?)"),
        "{undated}"
    );
    for sql in [PRODUCER_SQL, PAYER_SQL, ATTEMPT_SQL] {
        let window = plan(&conn, sql.window);
        assert!(
            window.contains(
                "SEARCH e USING INDEX usage_event_session_time (session=? AND occurred_at_ms<?)"
            ),
            "{window}"
        );
        let dated = plan(&conn, sql.dated_step);
        for seek in [
            "SEARCH s USING INTEGER PRIMARY KEY (rowid=?)",
            "SEARCH e USING INTEGER PRIMARY KEY (rowid=?)",
        ] {
            assert!(dated.contains(seek), "{dated}");
        }
    }
}
