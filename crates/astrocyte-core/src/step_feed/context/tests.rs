use super::*;
use crate::broca::{record_attempt_in_tx, Attempt, AttemptCall, AttemptDetail};
use crate::ingest::{record_event_in_tx, DeliveryPath, EventRecordRequest};
use crate::step_feed::{self as feed, append_changes, append_runner_step, RunnerStep};
use crate::store::VmCounter;
use crate::test_support::conn;

const NOW: i64 = 3 * FEED_WINDOW_MS;
const CHAT: &str = "chat";
const RUNNER: &str = step_tier::MODEL_RUNNER;

type Counts = (Option<u64>, Option<u64>, Option<u64>);

fn announcement(harness: &str, id: &str, at: i64, (input, read, write): Counts) -> RunnerStep {
    RunnerStep {
        runner: RUNNER.into(),
        evidence: evidence::Evidence {
            started_at_ms: Some(u64::try_from(at).unwrap()),
            view_version: Some(7),
            tools_digest: Some("digest".into()),
            ..Default::default()
        },
        harness: harness.into(),
        session: CHAT.into(),
        run_id: "run".into(),
        step: cache::StepRow {
            cursor: 0,
            step_ref: id.into(),
            occurred_at_ms: at,
            input,
            cache_read: read,
            cache_write: write,
            output: Some(5),
            reasoning: Some(2),
            provider: Some("anthropic".into()),
            model: Some("model".into()),
            finish: None,
            context_limit: None,
            request_body_len: None,
            several_turns: false,
        },
        cache_write_5m: None,
        cache_write_1h: None,
        estimated: Vec::new(),
        cache_chain: None,
        message_id: None,
    }
}

fn announce_at(db: &Connection, step: &RunnerStep, now: i64) -> i64 {
    let tx = db.unchecked_transaction().unwrap();
    append_runner_step(&tx, now, step).unwrap();
    tx.commit().unwrap();
    through(db).unwrap()
}

fn announce(db: &Connection, id: &str, at: i64, counts: Counts) -> i64 {
    announce_at(db, &announcement(RUNNER, id, at, counts), NOW)
}

fn event(producer: &str, id: &str, at: Option<i64>, counts: Counts) -> EventRecordRequest {
    let measurements: Vec<_> = [
        ("input", counts.0),
        ("cache_read", counts.1),
        ("cache_write", counts.2),
    ]
    .into_iter()
    .filter_map(|(role, units)| {
        Some(
            json!({"role":role,"unit":"token","kind":"billed","source":"fixture",
            "quantity_units":units?,"quantity_exponent":0}),
        )
    })
    .collect();
    let mut event: EventRecordRequest = serde_json::from_value(json!({
        "producer":producer,"producer_ref":id,"session":CHAT,"charge_basis":"unknown",
        "measurements":measurements
    }))
    .unwrap();
    event.occurred_at_ms = at;
    event.runner = Some("thalamus".into());
    event
}

fn record(db: &Connection, event: &EventRecordRequest) {
    let tx = db.unchecked_transaction().unwrap();
    record_event_in_tx(&tx, event, NOW, DeliveryPath::Read).unwrap();
    append_changes(&tx, NOW, &[]).unwrap();
    tx.commit().unwrap();
}

/// Record an attempt of Model Runner that `models` models answered.
fn attempt(db: &Connection, id: &str, at: Option<i64>, counts: Counts, models: usize) {
    let call = |index| {
        let mut event = event(RUNNER, &format!("attempt:{id}:{index}"), at, counts);
        event.runner = None;
        event.run_ref = Some("run".into());
        AttemptCall {
            event,
            estimated_measurements: Default::default(),
            served_service_tier: None,
            mode: None,
            segment_fact_id: None,
        }
    };
    let attempt = Attempt {
        fact_id: format!("fact:{id}"),
        detail: AttemptDetail {
            attempt_id: Some(id.into()),
            step_id: 1,
            attempt: 0,
            outcome: "complete".into(),
            http_status: None,
            content_received: true,
            response_bytes: 0,
            recorded_at_ms: 1,
            requested_service_tier: "standard".into(),
            served_speed: None,
            served_account_ref: None,
        },
        calls: (0..models).map(call).collect(),
    };
    let tx = db.unchecked_transaction().unwrap();
    record_attempt_in_tx(&tx, &attempt, NOW).unwrap();
    append_changes(&tx, NOW, &[]).unwrap();
    tx.commit().unwrap();
}

fn request(harness: &str, limit: u32, before: Option<&str>) -> Request {
    Request {
        harness: harness.into(),
        session: CHAT.into(),
        origin: Origin::CortexKit,
        limit: Some(limit),
        before: before.map(Into::into),
    }
}

fn page(db: &Connection, harness: &str, limit: u32, before: Option<&str>) -> Page {
    read(db, NOW, request(harness, limit, before)).unwrap()
}

fn refusal(db: &Connection, now: i64, request: Request) -> FeedRefusal {
    match read(db, now, request) {
        Err(FeedError::Refused(refusal)) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn refs(page: &Page) -> Vec<&str> {
    page.steps.iter().map(|step| &*step.step_ref).collect()
}

fn position(page: &Page) -> Position {
    Position::decode(page.next.as_deref().unwrap()).unwrap()
}

/// All pages of the walk joined, oldest first.
fn walk(db: &Connection, first: Request) -> Vec<Value> {
    let mut steps = Vec::new();
    let mut before = None;
    loop {
        let page = read(
            db,
            NOW,
            Request {
                before,
                ..first.clone()
            },
        )
        .unwrap();
        let limit = usize::try_from(first.limit.unwrap()).unwrap();
        assert_eq!(page.earlier_steps, page.next.is_some());
        assert!(page.steps.len() == limit || !page.earlier_steps);
        steps.splice(
            0..0,
            page.steps
                .iter()
                .map(|step| serde_json::to_value(step).unwrap()),
        );
        let Some(next) = page.next else {
            return steps;
        };
        before = Some(next);
    }
}

/// The same steps from the two reads that this page replaces, joined here by
/// step reference: the whole recorded history, and all retained feed rows.
fn union(db: &Connection, harness: &str, origin: Origin) -> Vec<Value> {
    let query = cache::StepsQuery {
        producer: harness.into(),
        session: CHAT.into(),
        origin,
        limit: 1_000,
        after_cursor: None,
        before_cursor: None,
    };
    let mut history = cache::steps_from_store(db, &query).unwrap().steps;
    // That read uses the wall clock, at which these fixtures' evidence is long
    // expired.
    evidence::hydrate_cache_steps(db, harness, &mut history, NOW).unwrap();
    let live: feed::FeedReadRequest = serde_json::from_value(
        json!({"harness":harness,"session":CHAT,"origin":origin,"limit":1_000}),
    )
    .unwrap();
    let live = feed::read(db, NOW, live).unwrap();
    assert!(live.next.is_none());
    let mut live: std::collections::BTreeMap<_, _> = live
        .rows
        .into_iter()
        .map(|row| (row["step_ref"].as_str().unwrap().to_owned(), row))
        .collect();
    let mut steps = Vec::new();
    for step in history {
        let mut row = live
            .remove(&step.step_ref)
            .unwrap_or_else(|| serde_json::to_value(&step).unwrap());
        row["cursor"] = json!(step.cursor);
        steps.push(((step.occurred_at_ms, false, step.cursor), row));
    }
    for (_, mut row) in live {
        let cursor = feed::decode_cursor(row["cursor"].as_str().unwrap()).unwrap();
        row.as_object_mut().unwrap().remove("cursor");
        steps.push(((row["occurred_at_ms"].as_i64().unwrap(), true, cursor), row));
    }
    steps.sort_by_key(|(place, _)| *place);
    steps
        .into_iter()
        .map(|(_, mut row)| {
            row.as_object_mut().unwrap().retain(|name, _| {
                [
                    "cursor",
                    "step_ref",
                    "occurred_at_ms",
                    "verdict",
                    "prompt",
                    "prompt_dropped",
                    "input",
                    "cache_read",
                    "cache_write",
                    "output",
                    "estimated",
                    "retention",
                    "cause",
                    "view_version",
                ]
                .contains(&name.as_str())
            });
            row
        })
        .collect()
}

#[test]
fn context_request_is_closed() {
    let base = json!({"harness":"pi","session":CHAT});
    let omitted: Request = serde_json::from_value(base.clone()).unwrap();
    assert_eq!(
        (omitted.origin, omitted.limit, omitted.before),
        (Origin::CortexKit, None, None)
    );
    for name in ["harness", "session", "origin", "limit", "before", "other"] {
        let mut bad = base.clone();
        bad[name] = Value::Null;
        assert!(serde_json::from_value::<Request>(bad).is_err(), "{name}");
    }
    let db = conn();
    let ask = |change: fn(&mut Request)| {
        let mut asked = request("pi", 1, None);
        change(&mut asked);
        refusal(&db, NOW, asked).code
    };
    assert_eq!(ask(|r| r.limit = Some(0)), "invalid_request");
    assert_eq!(ask(|r| r.limit = Some(501)), "range_too_large");
    assert_eq!(ask(|r| r.limit = Some(1_001)), "range_too_large");
    assert_eq!(ask(|r| r.session.clear()), "invalid_request");
    assert_eq!(ask(|r| r.harness = "goose".into()), "unknown_harness");
    assert_eq!(ask(|r| r.harness = "thalamus".into()), "unknown_harness");

    // An empty chat still says where to continue in the feed.
    announce(&db, "elsewhere", NOW, (Some(1), None, None));
    assert_eq!(
        serde_json::to_value(page(&db, "pi", 500, None)).unwrap(),
        json!({"harness":"pi","session":CHAT,"origin":"cortexkit","steps":[],
            "through":"c1","earlier_steps":false,"undated_steps":0})
    );
    for index in 0..201 {
        announce(&db, &format!("more-{index}"), NOW, (Some(1), None, None));
    }
    let mut default = request(RUNNER, 1, None);
    default.limit = None;
    assert_eq!(read(&db, NOW, default).unwrap().steps.len(), 200);
}

/// Every page size gives the union of the two older reads. The chat has
/// recorded attempts with and without an announcement, announcements without a
/// recorded step (warm-ups, and attempts recorded as one call for each of two
/// models), run totals, which are no steps, steps without counts, and many steps
/// at the same time.
#[test]
fn context_pages_equal_the_union_of_history_and_feed() {
    for tied in [false, true] {
        let db = conn();
        for index in 0..60_u32 {
            let id = format!("att-{index}");
            let time = NOW - 1_000 + i64::from(index * 7 % 11) * 10;
            let time = if tied { NOW } else { time };
            let counts = match index % 5 {
                0 => (None, None, None),
                1 => (Some(0), Some(0), None),
                2 => (Some(400), Some(0), Some(90)),
                _ => (
                    Some(u64::from(index) * 900),
                    Some(u64::from(index % 7) * 9_000),
                    None,
                ),
            };
            let live = |id: &str| {
                let mut step = announcement(RUNNER, id, time, counts);
                step.evidence.warm_up = (index % 6 == 0).then_some(true);
                if index % 9 == 0 {
                    step.estimated = vec!["input".into(), "output".into()];
                }
                announce_at(&db, &step, NOW);
            };
            match index % 6 {
                0 => live(&id),
                1 => attempt(&db, &id, Some(time), counts, 1),
                2 => {
                    live(&id);
                    attempt(&db, &id, Some(time), counts, 2);
                }
                3 => {
                    attempt(&db, &id, Some(time), counts, 1);
                    live(&id);
                }
                _ => {
                    live(&id);
                    attempt(&db, &id, Some(time), counts, 1);
                }
            }
            record(
                &db,
                &EventRecordRequest {
                    runner: None,
                    ..event(RUNNER, &format!("sum-{index}"), Some(time), counts)
                },
            );
            // The same reference in another harness and in another chat.
            record(&db, &event("pi", &id, Some(time), counts));
            let mut elsewhere = announcement(RUNNER, &format!("other-{index}"), time, counts);
            elsewhere.session = "elsewhere".into();
            announce_at(&db, &elsewhere, NOW);
        }
        attempt(&db, "undated", None, (Some(1), None, None), 1);
        let expected = union(&db, RUNNER, Origin::CortexKit);
        assert_eq!(expected.len(), 60);
        let live_only = expected.iter().filter(|step| step.get("cursor").is_none());
        assert_eq!(live_only.count(), 20);
        for limit in [1, 2, 3, 7, 59, 60, 61, 500] {
            assert_eq!(
                walk(&db, request(RUNNER, limit, None)),
                expected,
                "tied={tied} limit={limit}"
            );
        }
        let whole = page(&db, RUNNER, 60, None);
        assert_eq!((whole.earlier_steps, whole.undated_steps), (false, 1));
        assert_eq!(whole.through, encode_cursor(through(&db).unwrap()));
        assert_eq!(
            walk(&db, request("pi", 7, None)),
            union(&db, "pi", Origin::CortexKit)
        );
    }
}

#[test]
fn context_positions_move_independently() {
    let db = conn();
    for index in 0..4 {
        attempt(
            &db,
            &format!("old-{index}"),
            Some(NOW - 100 + index),
            (Some(9), None, None),
            1,
        );
    }
    let mut live = Vec::new();
    for index in 0..4 {
        live.push(announce(
            &db,
            &format!("warm-{index}"),
            NOW - 10 + index,
            (Some(9), None, None),
        ));
    }
    let first = page(&db, RUNNER, 2, None);
    assert_eq!(refs(&first), ["warm-2", "warm-3"]);
    let at = position(&first);
    assert_eq!((at.history, at.live), (None, Some((NOW - 8, live[2]))));
    let second = page(&db, RUNNER, 2, first.next.as_deref());
    assert_eq!(refs(&second), ["warm-0", "warm-1"]);
    let third = page(&db, RUNNER, 2, second.next.as_deref());
    assert_eq!(refs(&third), ["old-2", "old-3"]);
    let at = position(&third);
    assert_eq!(at.live, Some((NOW - 10, live[0])));
    assert_eq!(at.history, third.steps[0].cursor);
    let last = page(&db, RUNNER, 2, third.next.as_deref());
    assert_eq!(refs(&last), ["old-0", "old-1"]);
    assert_eq!((last.next, last.earlier_steps), (None, false));

    // The other way round, the live position stays absent.
    let db = conn();
    announce(&db, "warm", NOW - 50, (Some(9), None, None));
    for index in 0..3 {
        attempt(
            &db,
            &format!("new-{index}"),
            Some(NOW - 9 + index),
            (Some(9), None, None),
            1,
        );
    }
    let first = page(&db, RUNNER, 3, None);
    assert_eq!(refs(&first), ["new-0", "new-1", "new-2"]);
    assert_eq!(position(&first).live, None);
    assert_eq!(refs(&page(&db, RUNNER, 3, first.next.as_deref())), ["warm"]);
}

/// What arrives between two pages is either behind the walk, and served by it,
/// or is committed after the first page's `through`.
#[test]
fn context_later_arrivals_do_not_move_the_walk() {
    let db = conn();
    let counts = (Some(9), None, None);
    for index in 0..6 {
        announce(&db, &format!("warm-{index}"), NOW - 60 + index * 10, counts);
    }
    let first = page(&db, RUNNER, 2, None);
    assert_eq!(refs(&first), ["warm-4", "warm-5"]);
    announce(&db, "late-below", NOW - 25, counts);
    announce(&db, "late-above", NOW - 5, counts);
    // The step behind the page is recorded, and another one is announced again.
    attempt(&db, "warm-3", Some(NOW - 30), counts, 1);
    let mut again = announcement(RUNNER, "warm-0", NOW - 60, counts);
    again.evidence.view_version = Some(8);
    announce_at(&db, &again, NOW);

    let second = page(&db, RUNNER, 3, first.next.as_deref());
    assert_eq!(refs(&second), ["warm-2", "warm-3", "late-below"]);
    assert!(second.steps[1].cursor.is_some());
    let last = page(&db, RUNNER, 3, second.next.as_deref());
    assert_eq!(refs(&last), ["warm-0", "warm-1"]);
    assert_eq!(last.steps[0].view_version, Some(8));

    let since =
        serde_json::from_value(json!({"after":first.through,"harness":RUNNER,"session":CHAT}))
            .unwrap();
    let since = feed::read(&db, NOW, since).unwrap().rows;
    assert!(since.iter().any(|row| row["step_ref"] == "late-above"));
}

/// A step that was shown from its announcement can be recorded before the next
/// page. It is then shown again under the same reference, now with its cursor.
#[test]
fn context_walk_keeps_a_step_that_is_recorded_during_it() {
    let db = conn();
    let counts = (Some(9), None, None);
    announce(&db, "warm", NOW, counts);
    announce(&db, "behind", NOW - 10, counts);
    let first = page(&db, RUNNER, 1, None);
    assert_eq!(first.steps[0].cursor, None);
    attempt(&db, "warm", Some(NOW), counts, 1);
    let second = page(&db, RUNNER, 5, first.next.as_deref());
    // "warm" now has a place in the history, from which nothing was taken yet.
    assert_eq!(refs(&second), ["behind", "warm"]);
    assert_eq!(second.steps[0].cursor, None);
    assert!(second.steps[1].cursor.is_some());
    assert_eq!(refs(&page(&db, RUNNER, 5, None)), ["behind", "warm"]);
}

#[test]
fn context_refuses_positions_that_cannot_be_continued() {
    let db = conn();
    let counts = (Some(9), None, None);
    let steps: Vec<_> = (0..3)
        .map(|index| announce(&db, &format!("warm-{index}"), NOW + index, counts))
        .collect();
    attempt(&db, "kept", Some(NOW - 5), counts, 1);
    record(&db, &event("pi", "other", Some(NOW), counts));
    let first = page(&db, RUNNER, 1, None);
    let next = first.next.unwrap();

    for text in [
        "",
        "s1:",
        "s2:{}",
        "c1",
        "s1:null",
        &next.replacen("s1:", "", 1),
        &next.replacen("s1:", "s2:", 1),
        &next.replacen('{', "{ ", 1),
        &next.replacen('{', "{\"other\":1,", 1),
        &next.replacen("\"live\"", "\"history\":null,\"live\"", 1),
        &next.replacen("\"cortexkit\"", "null", 1),
        r#"s1:{"harness":"broca","session":"chat","origin":"cortexkit"}"#,
    ] {
        let refused = refusal(&db, NOW, request(RUNNER, 1, Some(text)));
        assert_eq!(refused.code, "invalid_request", "{text}");
    }
    // A position is only good for the selection it was made for.
    for change in [
        |r: &mut Request| r.harness = "pi".into(),
        |r: &mut Request| r.session = "elsewhere".into(),
        |r: &mut Request| r.origin = Origin::Unmanaged,
    ] {
        let mut crossed = request(RUNNER, 1, Some(&next));
        change(&mut crossed);
        assert_eq!(refusal(&db, NOW, crossed).code, "invalid_request");
    }
    let forged = |harness: &str, history, live| {
        let text = Position {
            harness: harness.into(),
            session: CHAT.into(),
            origin: Origin::CortexKit,
            history,
            live,
        }
        .encode()
        .unwrap();
        refusal(&db, NOW, request(harness, 1, Some(&text)))
    };
    let of_pi = page(&db, "pi", 1, None).steps[0].cursor;
    let newest = through(&db).unwrap();
    for (harness, history, live, code) in [
        (RUNNER, of_pi, None, "invalid_request"),
        (RUNNER, Some(-1), None, "invalid_request"),
        (RUNNER, Some(9_999), None, "invalid_request"),
        ("pi", None, Some((NOW, steps[0])), "invalid_request"),
        (RUNNER, None, Some((NOW + 1, steps[0])), "invalid_request"),
        (RUNNER, None, Some((NOW, 0)), "invalid_request"),
        (RUNNER, None, Some((NOW, newest + 1)), "cursor_expired"),
    ] {
        let refused = forged(harness, history, live);
        assert_eq!(refused.code, code, "{harness} {history:?} {live:?}");
    }

    // The same position while its row is there, after its time, after it is
    // deleted, and after the step is announced again.
    let anchored = || request(RUNNER, 1, Some(&next));
    let last = NOW + FEED_WINDOW_MS;
    assert_eq!(
        refs(&read(&db, last, anchored()).unwrap()),
        ["warm-1"],
        "a row is kept for exactly one day"
    );
    let expired = refusal(&db, last + 1, anchored());
    assert_eq!(expired.code, "cursor_expired");
    assert_eq!(
        expired.detail,
        Some(json!({"through":encode_cursor(through(&db).unwrap())}))
    );
    let mut again = announcement(RUNNER, "warm-2", NOW + 2, counts);
    again.evidence.view_version = Some(8);
    announce_at(&db, &again, NOW);
    assert_eq!(refusal(&db, NOW, anchored()).code, "cursor_expired");
    db.execute("DELETE FROM step_feed WHERE feed_cursor=?1", [steps[2]])
        .unwrap();
    assert_eq!(refusal(&db, NOW, anchored()).code, "cursor_expired");
}

/// A file step keeps its recorded counts and takes the estimates the feed added
/// to it. An announcement is matched by reference even when the recorded time
/// differs, and only within the asked origin.
#[test]
fn context_file_steps_and_origins() {
    let db = conn();
    let mut live = announcement("pi", "both", NOW - 30, (Some(100), Some(50), None));
    live.estimated = vec!["cache_read".into(), "output".into()];
    announce_at(&db, &live, NOW);
    record(
        &db,
        &event("pi", "both", Some(NOW - 30), (Some(120), None, None)),
    );
    // Recorded under a time too old for the feed, so no file row replaces it.
    announce_at(
        &db,
        &announcement("pi", "moved", NOW - 20, (Some(3), None, None)),
        NOW,
    );
    record(
        &db,
        &event(
            "pi",
            "moved",
            Some(NOW - 2 * FEED_WINDOW_MS),
            (Some(4), None, None),
        ),
    );
    announce_at(
        &db,
        &announcement("pi", "unpaired", NOW - 10, (Some(5), None, None)),
        NOW,
    );
    // The app's own step does not hide the runner's step of the same name.
    let alone = |id: &str, at| EventRecordRequest {
        runner: None,
        ..event("pi", id, Some(at), (Some(6), None, None))
    };
    record(&db, &alone("app", NOW - 5));
    record(&db, &alone("unpaired", NOW - 3 * FEED_WINDOW_MS + 1));
    record(&db, &alone("pi:operation:title", NOW));

    let managed = page(&db, "pi", 10, None);
    assert_eq!(refs(&managed), ["moved", "both", "unpaired"]);
    let both = &managed.steps[1];
    assert_eq!((both.input, both.cache_read), (Some(120), Some(50)));
    assert_eq!((both.prompt, both.output), (170, Some(7)));
    assert_eq!(both.estimated, ["cache_read", "output"]);
    assert_eq!(managed.steps[0].prompt, 4);
    for origin in [Origin::CortexKit, Origin::Unmanaged] {
        for limit in 1..4 {
            let mut asked = request("pi", limit, None);
            asked.origin = origin;
            let walked = walk(&db, asked);
            if origin == Origin::Unmanaged {
                let names: Vec<_> = walked.iter().map(|step| &step["step_ref"]).collect();
                assert_eq!(names, ["unpaired", "app"]);
                assert_eq!(walked, union(&db, "pi", origin));
            } else {
                assert_eq!(walked.len(), 3);
                assert_eq!(walked[1], serde_json::to_value(both).unwrap());
            }
        }
    }
    // Model Runner has no steps of apps, so there is nothing to continue from.
    let mut none = request(RUNNER, 1, None);
    none.origin = Origin::Unmanaged;
    assert!(read(&db, NOW, none).unwrap().steps.is_empty());

    // A row marked as an app's is not shown as a runner's.
    let marked = announce(&db, "marked", NOW, (Some(1), None, None));
    db.execute("INSERT INTO unmanaged_feed_step VALUES (?1)", [marked])
        .unwrap();
    assert!(page(&db, RUNNER, 5, None).steps.is_empty());
}

/// A file reader can record a reference once without a lineage and once with
/// its session as lineage. The page shows the reference once, and the steps
/// after it are judged as they are in the history.
#[test]
fn context_shows_a_reused_reference_once() {
    let db = conn();
    let counts = |read| (Some(100), Some(read), None);
    record(&db, &event("pi", "before", Some(NOW - 40), counts(9_000)));
    record(&db, &event("pi", "twice", Some(NOW - 10), counts(80_000)));
    record(&db, &event("pi", "after", Some(NOW - 5), counts(8_000)));
    record(
        &db,
        &EventRecordRequest {
            producer_lineage: Some(CHAT.into()),
            ..event("pi", "twice", Some(NOW - 30), counts(9_100))
        },
    );
    for limit in 1..5 {
        let walked = walk(&db, request("pi", limit, None));
        let names: Vec<_> = walked.iter().map(|step| &step["step_ref"]).collect();
        assert_eq!(names, ["before", "twice", "after"], "limit {limit}");
        assert_eq!(walked[1]["cache_read"], 9_100);
        assert_eq!(walked[2]["verdict"], "bust");
    }
}

#[test]
fn context_finds_the_latest_prompt_behind_the_first_page() {
    let db = conn();
    let empty = (Some(0), Some(0), None);
    // Its input was positive, though no cache read was reported.
    let mut full = announcement(RUNNER, "full", NOW - 1_000, (Some(40), None, None));
    full.estimated = vec!["input".into()];
    attempt(
        &db,
        "older",
        Some(NOW - 2_000),
        (Some(77), Some(5), None),
        1,
    );
    announce_at(&db, &full, NOW);
    // The announcement is what is shown, so its empty prompt counts.
    attempt(&db, "emptied", Some(NOW - 900), (Some(66), None, None), 1);
    announce(&db, "emptied", NOW - 900, empty);
    for index in 0..250 {
        let id = format!("failed-{index}");
        if index % 2 == 0 {
            attempt(&db, &id, Some(NOW - 800 + index), empty, 1);
        } else {
            announce(&db, &id, NOW - 800 + index, (None, None, None));
        }
    }
    let first = page(&db, RUNNER, 2, None);
    assert_eq!(first.steps.len(), 2);
    assert_eq!(
        first.latest_prompt,
        Some(LatestPrompt {
            step_ref: "full".into(),
            occurred_at_ms: NOW - 1_000,
            prompt: 40,
            estimated: vec!["input".into()],
        })
    );
    // Looking for it does not move the walk.
    assert_eq!(walk(&db, request(RUNNER, 100, None)).len(), 253);
    // Later pages, and a page that shows a prompt itself, have no use for it.
    let second = page(&db, RUNNER, 2, first.next.as_deref());
    assert_eq!(second.latest_prompt, None);
    assert_eq!(page(&db, RUNNER, 252, None).latest_prompt, None);
    announce(&db, "new", NOW, (Some(1), None, None));
    assert_eq!(page(&db, RUNNER, 2, None).latest_prompt, None);

    // The recorded prompt is found once the announcement is gone.
    let later = NOW + 2 * FEED_WINDOW_MS;
    let first = read(&db, later, request(RUNNER, 1, None)).unwrap();
    assert_eq!(first.latest_prompt.unwrap().step_ref, "emptied");
}

#[test]
fn context_uses_the_latest_cause_and_expires_evidence() {
    let db = conn();
    let counts = (Some(10), Some(9), None);
    announce(&db, "step", NOW, counts);
    attempt(&db, "past", Some(NOW - 1), counts, 1);
    announce(&db, "past", NOW - 1, counts);
    for cause in [Some("tools_changed"), None, Some("view_changed")] {
        for id in ["step", "past"] {
            db.execute(
                "INSERT INTO step_cause(harness,step_ref,cause) VALUES ('broca',?1,?2)",
                params![id, cause],
            )
            .unwrap();
        }
        for step in page(&db, RUNNER, 2, None).steps {
            assert_eq!(step.cause.as_deref(), cause);
            assert_eq!(step.view_version, Some(7));
        }
    }
    let later = NOW + evidence::EVIDENCE_WINDOW_MS;
    let kept = |now| read(&db, now, request(RUNNER, 2, None)).unwrap().steps;
    assert_eq!(kept(later).len(), 1, "only the recorded step is left");
    assert_eq!(kept(later)[0].view_version, Some(7));
    assert_eq!(kept(later + 1)[0].view_version, None);
    assert_eq!(kept(later + 1)[0].cause.as_deref(), Some("view_changed"));
}

/// A body that names another step fails the read. It is neither served nor
/// left out of the page unnoticed.
#[test]
fn context_does_not_serve_a_body_of_another_step() {
    for (member, value) in [
        ("harness", json!("pi")),
        ("session", json!("elsewhere")),
        ("step_ref", json!("other")),
        ("source", json!("file")),
    ] {
        for recorded in [false, true] {
            let db = conn();
            let cursor = announce(&db, "step", NOW, (Some(1), None, None));
            if recorded {
                attempt(&db, "step", Some(NOW), (Some(1), None, None), 1);
            }
            db.execute(
                "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                 SELECT harness,step_ref,source,session,committed_at_ms,
                        json_set(row_json,'$.'||?1,?2)
                 FROM step_feed WHERE feed_cursor=?3",
                params![member, value.as_str(), cursor],
            )
            .unwrap();
            let failed = read(&db, NOW, request(RUNNER, 1, None));
            assert!(
                matches!(failed, Err(FeedError::Store(_))),
                "{member} {recorded}: {failed:?}"
            );
        }
    }
}

#[test]
fn context_statements_seek_their_indexes() {
    let db = conn();
    let plan = |sql: &str| {
        let mut statement = db.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let unbound = vec![Value::Null; statement.parameter_count()];
        statement
            .query_map(
                rusqlite::params_from_iter(unbound.iter().map(|_| rusqlite::types::Null)),
                |row| row.get::<_, String>(3),
            )
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .join("\n")
    };
    let announcements = plan(ANNOUNCEMENTS);
    assert!(
        announcements.contains("SEARCH e USING INDEX step_evidence_runner_previous (harness=? AND session=? AND occurred_at_ms<?"),
        "{announcements}"
    );
    let current = plan(CURRENT);
    assert!(
        current.contains(
            "SEARCH e USING INDEX sqlite_autoindex_step_evidence_1 (harness=? AND step_ref=?)"
        ),
        "{current}"
    );
    let anchor = plan(ANCHOR);
    let [attempt, files @ ..] = cache::context::BY_REF_SQL.map(plan);
    assert!(
        attempt.contains(
            "SEARCH e USING INDEX usage_event_session_time (session=? AND occurred_at_ms=?)"
        ),
        "{attempt}"
    );
    for file in &files {
        let seeks = file.lines().filter(|line| {
            line.starts_with("SEARCH usage_event USING") && line.ends_with("producer_ref=?)")
        });
        assert_eq!(seeks.count(), 2, "{file}");
    }
    for plan in [&announcements, &current, &anchor, &attempt]
        .into_iter()
        .chain(&files)
    {
        // The two rows of one reference are the only thing gathered or sorted.
        let rows = plan
            .lines()
            .filter(|line| line.contains("SCAN") && *line != "SCAN r");
        assert_eq!(rows.count(), 0, "{plan}");
    }
    assert!(!announcements.contains("TEMP B-TREE"), "{announcements}");
}

/// The work of a page depends on its size. Neither other chats, nor older steps
/// of this one, nor the announcements of recorded steps on earlier pages add to
/// it.
#[test]
fn context_page_work_does_not_grow_with_history() {
    let measured = |steps: i64| {
        let db = conn();
        // Set-based, since thousands of steps through the writer take too long.
        db.execute_batch(&format!(
            "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<{steps})
             INSERT INTO usage_event(event_id,producer,producer_ref,session,occurred_at_ms,
                                     recorded_at_ms,charge_basis)
             SELECT c.name||i,'broca',c.name||i,c.name,{NOW}-i,1,'unknown'
             FROM n CROSS JOIN (SELECT 'chat' AS name UNION ALL SELECT 'elsewhere') c;
             INSERT INTO broca_attempt_detail(event_key,fact_id,share_index,attempt_id,step_id,
                 attempt,outcome,content_received,response_bytes,recorded_at_ms,
                 requested_service_tier)
             SELECT event_key,event_id,0,producer_ref,1,1,'complete',1,0,1,'standard'
             FROM usage_event;
             INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
             SELECT 'broca',producer_ref,'runner',session,{NOW},json_object('harness','broca',
                 'step_ref',producer_ref,'session',session,'source','runner',
                 'occurred_at_ms',occurred_at_ms,'prompt',1,'verdict','stable',
                 'prompt_dropped',json('false')) FROM usage_event;"
        ))
        .unwrap();
        let mut costs = Vec::new();
        let mut before = None;
        for _ in 0..4 {
            // Prepare the statements outside the measured read.
            page(&db, RUNNER, 20, before.as_deref());
            let counter = VmCounter::start(&db);
            let page = page(&db, RUNNER, 20, before.as_deref());
            costs.push(counter.steps());
            assert_eq!(page.steps.len(), 20);
            before = page.next;
        }
        costs
    };
    let (small, large) = (measured(200), measured(4_000));
    println!("instructions of four pages at 200 and 4,000 steps: {small:?} {large:?}");
    for (page, (small, large)) in small.iter().zip(&large).enumerate() {
        assert!(*large < small + small / 10, "page {page}");
    }
}
