use std::sync::mpsc;

use cortexkit_bus_naming::AccountNames;
use serde_json::{json, Value};

use super::*;
use crate::ops::{dispatch, OP_SPEED_READ};
use crate::refresher::harness_drain::{ensure_runtime_row_in_tx, mark_current_in_tx};
use crate::runner_steps::{admit, test_event};
use crate::state::{now_ms, test_state};
use crate::step_feed::{record_steps_for_test, TestStep};
use crate::test_support::HANG_GUARD;

mod origin;

/// Far enough ahead that the step feed's 24-hour window never drops a step.
const NOW: i64 = 4_000_000_000_000;
const MINUTE: usize = 0;
const HOUR: usize = 2;

/// Follow runners' events since an hour ago, so every window is covered.
fn attached_for_an_hour(state: &SharedState) -> Attachment<'_> {
    state.speed().set_now_for_test(NOW - HOUR_MS);
    let attached = state.speed().attach();
    state.speed().set_now_for_test(NOW);
    attached
}

fn event(step_ref: &str, ended: i64, edit: impl FnOnce(&mut Value)) -> (String, Vec<u8>) {
    let names = AccountNames::derive("box_feed").unwrap();
    test_event(&names, "minimal", "broca", |body| {
        body["harness"] = json!("pi");
        body["harness_step_ref"] = json!(step_ref);
        body["provider"] = json!("example-ai");
        body["model"] = json!("example-large");
        body["started_at_ms"] = json!(ended - 5_000);
        body["finished_at_ms"] = json!(ended);
        edit(body);
    })
}

/// A runner's event for a step of the harness `pi`, through the real intake.
fn announce(state: &SharedState, step_ref: &str, ended: i64, edit: impl FnOnce(&mut Value)) {
    let (subject, body) = event(step_ref, ended, edit);
    admit(state, &subject, &body);
}

/// The step an event stands for, without passing it to the feed.
fn runner_step(step_ref: &str, ended: i64, edit: impl FnOnce(&mut Value)) -> RunnerStep {
    let (subject, body) = event(step_ref, ended, edit);
    let decoded = cortexkit_role_llm_runner::step_events::decode_step_finished(&subject, &body);
    crate::runner_steps::feed_step(decoded.unwrap()).unwrap()
}

fn output(tokens: u64) -> impl FnOnce(&mut Value) {
    move |body| body["output_tokens"] = json!(tokens)
}

/// A step read from a harness file, through the real writer.
fn record(state: &SharedState, harness: &str, step_ref: &str, own_ms: i64, tokens: Option<u64>) {
    let step = TestStep {
        occurred_at_ms: own_ms,
        output: tokens,
        ..TestStep::now("session_a", step_ref)
    };
    record_steps_for_test(state, harness, &[step], false).unwrap();
}

/// Give a step its service levels the way recording a Model Runner attempt
/// does: a revised feed row, noticed after the commit.
fn record_levels(state: &SharedState, step_ref: &str, applied: Option<&str>, served: Option<&str>) {
    state
        .ordered_write(|tx| {
            for (member, level) in [
                ("$.service_tier_applied", applied),
                ("$.service_tier_served", served),
            ] {
                if let Some(level) = level {
                    tx.execute(
                        "INSERT INTO step_feed(harness,step_ref,source,session,committed_at_ms,row_json)
                         SELECT harness,step_ref,source,session,committed_at_ms,json_set(row_json,?2,?3)
                         FROM step_feed WHERE step_ref=?1 ORDER BY feed_cursor DESC LIMIT 1",
                        [step_ref, member, level],
                    )
                    .map_err(|error| error.to_string())?;
                }
            }
            Ok(((), true))
        })
        .unwrap();
}

fn read(state: &SharedState) -> Value {
    dispatch(state, OP_SPEED_READ, json!({})).unwrap()
}

fn read_at(state: &SharedState, now: i64) -> Value {
    state.speed().set_now_for_test(now);
    read(state)
}

/// `(steps, output_tokens)` of one window.
fn totals(reply: &Value, window: usize) -> (u64, u64) {
    let window = &reply["windows"][window];
    (
        window["steps"].as_u64().unwrap(),
        window["output_tokens"].as_u64().unwrap(),
    )
}

fn covered(reply: &Value) -> [i64; 3] {
    [0, 1, 2].map(|window| reply["windows"][window]["covered_ms"].as_i64().unwrap())
}

#[test]
fn speed_counts_each_window_from_after_its_start_to_now() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    for (step_ref, age, tokens) in [
        ("now", 0, 1),
        ("inside-minute", 59_999, 10),
        ("minute-edge", 60_000, 100),
        ("five-minute-edge", 300_000, 1_000),
        ("inside-hour", 3_599_999, 10_000),
        ("hour-edge", 3_600_000, 100_000),
    ] {
        announce(&state, step_ref, NOW - age, output(tokens));
    }
    let reply = read(&state);
    assert_eq!(reply["as_of_ms"], NOW);
    assert_eq!(reply["live"], true);
    assert_eq!(covered(&reply), WINDOWS_MS);
    assert_eq!(totals(&reply, 0), (2, 11));
    assert_eq!(totals(&reply, 1), (3, 111));
    assert_eq!(totals(&reply, 2), (5, 11_111));
    assert_eq!(reply["windows"][0]["tokens_per_second"], 0.2);
    assert_eq!(reply["windows"][2]["tokens_per_second"], 3.1);
}

#[test]
fn speed_counts_a_late_event_when_its_step_ended() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    announce(&state, "late", NOW - 45_000, output(600));
    announce(&state, "too-late", NOW - 90_000, output(7));
    assert_eq!(totals(&read(&state), MINUTE), (1, 600));
    assert_eq!(totals(&read_at(&state, NOW + 14_999), MINUTE), (1, 600));
    assert_eq!(totals(&read_at(&state, NOW + 15_000), MINUTE), (0, 0));
    assert_eq!(totals(&read(&state), HOUR), (2, 607));
}

#[test]
fn speed_counts_a_step_once_in_either_order() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    announce(&state, "event-first", NOW - 30_000, output(500));
    record(&state, "pi", "event-first", NOW - 35_000, Some(500));
    assert_eq!(totals(&read(&state), MINUTE), (1, 500));
    // It still counts where the event said it ended.
    assert_eq!(totals(&read_at(&state, NOW + 30_000), MINUTE), (0, 0));

    let now = NOW + 40_000;
    state.speed().set_now_for_test(now);
    record(&state, "pi", "file-first", now - 25_000, Some(300));
    assert_eq!(totals(&read(&state), MINUTE), (1, 300));
    announce(&state, "file-first", now - 20_000, output(300));
    assert_eq!(totals(&read(&state), MINUTE), (1, 300));
    assert_eq!(totals(&read_at(&state, now + 40_000), MINUTE), (0, 0));
    assert_eq!(totals(&read(&state), HOUR), (2, 800));
}

/// A record that arrives once its step has left the minute must not bring the
/// step back into it.
#[test]
fn speed_does_not_count_a_step_again_when_its_record_is_late() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    announce(&state, "slow-record", NOW, output(500));
    let later = NOW + 90_000;
    state.speed().set_now_for_test(later);
    record(&state, "pi", "slow-record", NOW - 5_000, Some(500));
    let reply = read(&state);
    assert_eq!(totals(&reply, MINUTE), (0, 0));
    assert_eq!(totals(&reply, HOUR), (1, 500));
}

#[test]
fn speed_takes_the_recorded_counts_in_either_order() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    let counts = |body: &mut Value| {
        body["output_tokens"] = json!(500);
        body["input_tokens"] = json!(40);
        body["cached_input_tokens"] = json!(60);
    };
    announce(&state, "event-first", NOW - 1_000, counts);
    record(&state, "pi", "event-first", NOW - 6_000, Some(550));
    record(&state, "pi", "file-first", NOW - 6_000, Some(70));
    announce(&state, "file-first", NOW - 1_000, counts);
    let reply = read(&state);
    assert_eq!(totals(&reply, MINUTE), (2, 620));
    // `TestStep` records 10 new and 100 cached input tokens.
    assert_eq!(reply["windows"][0]["input_tokens"], 220);
    assert_eq!(reply["windows"][0]["cached_input_tokens"], 200);
    assert_eq!(reply["windows"][0]["models"][0]["provider"], "anthropic");
    assert_eq!(reply["windows"][0]["models"].as_array().unwrap().len(), 1);
}

/// The recorded counts stay when the event comes second. The feed sends the
/// recorded row again after such an event, which would hide a wrong count, so
/// this event never reaches the feed.
#[test]
fn speed_keeps_recorded_counts_before_the_feed_confirms_them() {
    let speed = Speed::default();
    speed.set_now_for_test(NOW - 60_000);
    let _attached = speed.attach();
    speed.set_now_for_test(NOW);
    let row = json!({"occurred_at_ms": NOW - 5_000, "provider": "recorded-ai",
        "model": "recorded-model", "input": 10, "cache_read": 100, "output": 70});
    let recorded = FedStep::decode(1, "pi".into(), "s".into(), "file", &row.to_string(), None);
    speed.fed(&[recorded.unwrap()]);
    let step = runner_step("s", NOW - 1_000, |body| {
        body["output_tokens"] = json!(500);
        body["input_tokens"] = json!(40);
        body["cached_input_tokens"] = json!(60);
    });
    speed.announced(&step, None, true);
    let minute = &json!(speed.reply())["windows"][0];
    assert_eq!(minute["steps"], 1);
    assert_eq!(minute["output_tokens"], 70);
    assert_eq!(minute["input_tokens"], 110);
    assert_eq!(minute["cached_input_tokens"], 100);
    assert_eq!(minute["models"][0]["provider"], "recorded-ai");
    assert_eq!(minute["models"][0]["model"], "recorded-model");
}

/// A record's prompt is complete as it is. An event that knows more about the
/// cache doesn't fill it in, also before the feed has sent the record again.
#[test]
fn speed_never_fills_a_recorded_prompt_from_an_event() {
    let speed = Speed::default();
    speed.set_now_for_test(NOW - 60_000);
    let _attached = speed.attach();
    speed.set_now_for_test(NOW);
    for (step_ref, counts) in [
        ("no-cache-report", json!({"input": 10})),
        ("no-prompt", json!({})),
    ] {
        let mut row = json!({"occurred_at_ms": NOW - 5_000, "output": 7});
        row.as_object_mut()
            .unwrap()
            .extend(counts.as_object().unwrap().clone());
        let recorded = FedStep::decode(
            1,
            "pi".into(),
            step_ref.into(),
            "file",
            &row.to_string(),
            None,
        );
        speed.fed(&[recorded.unwrap()]);
        let step = runner_step(step_ref, NOW - 1_000, |body| {
            body["input_tokens"] = json!(10);
            body["cached_input_tokens"] = json!(60);
        });
        speed.announced(&step, None, true);
    }
    let minute = &json!(speed.reply())["windows"][0];
    assert_eq!(minute["steps"], 2);
    assert_eq!(minute["input_tokens"], 10);
    assert_eq!(minute["cached_input_tokens"], 0);
}

/// Pi can leave out how much of a prompt was cached although the runner reported
/// it. The record's prompt then stands without a cached part, whichever arrives
/// first, and the same after a restart.
#[test]
fn speed_takes_a_prompt_and_its_cached_part_from_one_source() {
    use crate::refresher::harness_drain::DrainMode;
    use crate::refresher::pi_source::{map_message, PiFileState};
    use astrocyte_core::ingest::{record_event_in_tx, DeliveryPath};

    let state = test_state();
    // Feed rows are committed at the real time, so the clock has to be real.
    let now = now_ms();
    state.speed().set_now_for_test(now - HOUR_MS);
    let _attached = state.speed().attach();
    state.speed().set_now_for_test(now);
    let counts = |body: &mut Value| {
        body["input_tokens"] = json!(10);
        body["cached_input_tokens"] = json!(60);
        body["output_tokens"] = json!(7);
    };
    let time = |at: i64| {
        chrono::DateTime::from_timestamp_millis(at)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    };
    let answer = |id: &str, usage: Value| {
        let at = now - 5_000;
        json!({"type": "message", "id": id, "parentId": null, "timestamp": time(at), "message": {
            "role": "assistant", "api": "anthropic-messages", "provider": "example-ai",
            "model": "example-large", "responseId": id, "stopReason": "stop", "timestamp": at,
            "content": [], "usage": usage}})
    };
    let journal = [
        json!({"type": "session", "id": "pi-session", "timestamp": time(now - 6_000), "cwd": "/repo"}),
        answer("event-first", json!({"input": 10, "output": 7})),
        answer("file-first", json!({"input": 10, "output": 7})),
        answer("cached", json!({"input": 10, "output": 7, "cacheRead": 30})),
    ];
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("session.jsonl");
    let lines: String = journal.iter().map(|entry| format!("{entry}\n")).collect();
    std::fs::write(&path, lines).unwrap();

    announce(&state, "pi:response:event-first", now - 1_000, counts);
    assert_eq!(read(&state)["windows"][0]["cached_input_tokens"], 60);
    let parsed = PiFileState::default()
        .read(&path, now, DrainMode::Full, false, || true)
        .unwrap()
        .parsed
        .unwrap();
    assert!(parsed.set_aside.is_empty());
    state
        .ordered_write(|tx| {
            for message in parsed.messages {
                let mut request = map_message(message)?;
                // These are the recorded counterparts of managed runner steps.
                request.runner = Some("thalamus".into());
                record_event_in_tx(tx, &request, now, DeliveryPath::Read)
                    .map_err(|error| format!("{error:?}"))?;
            }
            Ok(((), true))
        })
        .unwrap();
    announce(&state, "pi:response:file-first", now - 1_000, counts);
    announce(&state, "pi:response:cached", now - 1_000, counts);

    let restarted = Speed::default();
    restarted.set_now_for_test(now);
    state
        .with_conn(|conn| restarted.load(conn).map_err(|error| error.to_string()))
        .unwrap();
    let _again = restarted.attach();
    restarted.lock().caught_up = true;
    let running = read(&state);
    for reply in [&running, &json!(restarted.reply())] {
        for window in reply["windows"].as_array().unwrap() {
            assert_eq!(window["steps"], 3);
            assert_eq!(window["output_tokens"], 21);
            assert_eq!(window["input_tokens"], 60);
            assert_eq!(window["cached_input_tokens"], 30);
        }
    }
    assert_eq!(json!(restarted.reply()), running);
}

#[test]
fn speed_leaves_out_warm_ups_in_either_order() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    let warm_up = |body: &mut Value| {
        body["output_tokens"] = json!(1);
        body["warm_up"] = json!(true);
    };
    announce(&state, "event-first", NOW - 1_000, warm_up);
    record(&state, "pi", "event-first", NOW - 6_000, Some(1));
    record(&state, "pi", "file-first", NOW - 6_000, Some(1));
    assert_eq!(totals(&read(&state), MINUTE), (1, 1));
    announce(&state, "file-first", NOW - 1_000, warm_up);
    assert_eq!(totals(&read(&state), HOUR), (0, 0));
}

#[test]
fn speed_never_takes_an_unreported_count_for_zero() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    announce(&state, "silent", NOW, |_| {});
    announce(&state, "no-cache-report", NOW, |body| {
        body["input_tokens"] = json!(30);
        body["output_tokens"] = json!(20);
        body["reasoning_tokens"] = json!(5);
        body["reasoning_included_in_output"] = json!(false);
    });
    let minute = &read(&state)["windows"][0];
    assert_eq!(minute["steps"], 2);
    assert_eq!(minute["steps_without_output"], 1);
    assert_eq!(minute["output_tokens"], 25, "reasoning is output");
    assert_eq!(minute["input_tokens"], 30);
    assert_eq!(minute["cached_input_tokens"], 0);

    // The record fills in what the event left out.
    record(&state, "pi", "silent", NOW - 5_000, Some(100));
    let minute = &read(&state)["windows"][0];
    assert_eq!(minute["steps_without_output"], 0);
    assert_eq!(minute["output_tokens"], 125);
}

/// Steps known only from a file count when they are recorded while recent.
/// Older ones count at their own time, so reading history isn't speed.
#[test]
fn speed_ignores_old_history_in_the_last_minute() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    record(&state, "codex", "recent", NOW - 119_999, Some(10));
    record(&state, "codex", "old", NOW - 120_000, Some(200));
    record(&state, "codex", "half-hour", NOW - 1_800_000, Some(3_000));
    record(
        &state,
        "codex",
        "yesterday",
        NOW - 2 * HOUR_MS,
        Some(40_000),
    );
    let reply = read(&state);
    assert_eq!(totals(&reply, 0), (1, 10));
    assert_eq!(totals(&reply, 1), (2, 210));
    assert_eq!(totals(&reply, 2), (3, 3_210));
}

#[test]
fn speed_keeps_two_harnesses_with_one_step_reference_apart() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    announce(&state, "same", NOW, output(5));
    announce(&state, "same", NOW, |body| {
        body["harness"] = json!("opencode");
        body["output_tokens"] = json!(7);
    });
    assert_eq!(totals(&read(&state), MINUTE), (2, 12));
}

#[test]
fn speed_is_live_only_while_attached_and_covers_the_time_since() {
    let state = test_state();
    state.speed().set_now_for_test(NOW);
    announce(&state, "before", NOW - 1_000, output(900));
    let reply = read(&state);
    assert_eq!(reply["live"], false);
    assert_eq!(covered(&reply), [0; 3]);
    assert_eq!(totals(&reply, HOUR), (0, 0));
    assert!(reply["windows"][0].get("tokens_per_second").is_none());

    let attached = state.speed().attach();
    let reply = read(&state);
    assert_eq!(reply["live"], true);
    assert_eq!(covered(&reply), [0; 3]);
    state.speed().set_now_for_test(NOW + 10_000);
    announce(&state, "after", NOW + 10_000, output(100));
    let reply = read(&state);
    assert_eq!(covered(&reply), [10_000; 3]);
    assert_eq!(totals(&reply, MINUTE), (1, 100));
    assert_eq!(reply["windows"][0]["tokens_per_second"], 10.0);
    let reply = read_at(&state, NOW + 100_000);
    assert_eq!(covered(&reply), [60_000, 100_000, 100_000]);

    drop(attached);
    let reply = read(&state);
    assert_eq!(reply["live"], false);
    assert_eq!(covered(&reply), [0; 3]);

    state.speed().set_now_for_test(NOW + 200_000);
    let _attached = state.speed().attach();
    let reply = read_at(&state, NOW + 205_000);
    assert_eq!(reply["live"], true);
    assert_eq!(covered(&reply), [5_000; 3]);
}

/// Once every reader that records steps has finished a read begun after the
/// attachment, the time before it has no hole any more.
#[test]
fn speed_covers_the_time_before_attaching_once_the_readers_caught_up() {
    let state = test_state();
    state.speed().set_now_for_test(NOW);
    state.rebuild_recent_steps();
    let _attached = state.speed().attach();
    state.speed().set_now_for_test(NOW + 10_000);
    // A step from the hole keeps its own time, though it just happened.
    record(&state, "opencode", "missed", NOW - 30_000, Some(4_000));
    assert_eq!(totals(&read(&state), HOUR), (0, 0));

    // `progress` is the Thalamus OpenCode reader's `pending_known`,
    // `pending_unknown`, consumed position and newest known position.
    let write = |progress: Option<[i64; 4]>, source: Option<(&str, i64)>| {
        state
            .ordered_write(|tx| {
                tx.execute("DELETE FROM source_runtime WHERE source_key NOT IN ('pi-thalamus','opencode-thalamus','codex','colliculus')", [])
                    .map_err(|error| error.to_string())?;
                for key in ["pi-thalamus", "opencode-thalamus", "codex", "colliculus"] {
                    ensure_runtime_row_in_tx(tx, key).map_err(|error| error.to_string())?;
                }
                if let Some((key, at)) = source {
                    mark_current_in_tx(tx, key, key, at)?;
                }
                if let Some(progress) = progress {
                    tx.execute(
                        "UPDATE source_runtime SET lineage='lineage',pending_known=?1,
                           pending_unknown=?2,consumed_ordinal=?3,high_water_ordinal=?4
                          WHERE source_key='opencode-thalamus'",
                        progress,
                    )
                    .map_err(|error| error.to_string())?;
                }
                Ok(((), true))
            })
            .unwrap();
        covered(&read(&state))
    };
    let succeed = |source| write(None, source);
    assert_eq!(succeed(None), [10_000; 3]);
    assert_eq!(succeed(Some(("pi-thalamus", NOW + 1_000))), [10_000; 3]);
    assert_eq!(succeed(Some(("opencode-thalamus", NOW - 1))), [10_000; 3]);
    // Records that are known and weren't read yet can be new steps.
    let opencode = Some(("opencode-thalamus", NOW + 2_000));
    assert_eq!(write(Some([1, 1, 4, 5]), opencode), [10_000; 3]);
    // While OpenCode 2 reads a large history again, its row looks like this
    // for hours. The new steps are read meanwhile.
    assert_eq!(write(Some([0, 1, 0, 1_000_000]), opencode), WINDOWS_MS);
    let reply = read(&state);
    assert_eq!(totals(&reply, MINUTE), (1, 4_000));
    assert_eq!(totals(&read_at(&state, NOW + 30_000), MINUTE), (0, 0));
}

#[test]
fn speed_lists_every_model_so_the_rows_add_up() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    for index in 0..25_u64 {
        announce(&state, &format!("step-{index}"), NOW, |body| {
            body["model"] = json!(format!("example-{index:02}"));
            // The last two tie, so their names decide.
            body["output_tokens"] = json!(if index == 24 { 23 } else { index } * 10);
        });
    }
    let reply = read(&state);
    let models = reply["windows"][2]["models"].as_array().unwrap();
    assert_eq!(models.len(), 25);
    let names: Vec<_> = models
        .iter()
        .map(|row| row["model"].as_str().unwrap())
        .collect();
    assert_eq!(names[..3], ["example-23", "example-24", "example-22"]);
    assert_eq!(names[24], "example-00");
    let sum = |member: &str| {
        models
            .iter()
            .map(|row| row[member].as_u64().unwrap())
            .sum::<u64>()
    };
    assert_eq!((sum("steps"), sum("output_tokens")), totals(&reply, HOUR));
}

#[test]
fn speed_refuses_an_unknown_member() {
    let (code, message) =
        dispatch(&test_state(), OP_SPEED_READ, json!({"window_ms": 1})).unwrap_err();
    assert_eq!(code, "malformed");
    assert!(message.starts_with("speed read params: "), "{message}");
}

/// An event counts and the read answers while another write holds the writer's
/// lock and the store's only connection.
#[test]
fn speed_answers_while_a_write_is_running() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    let (entered, writing) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let writer = std::thread::spawn({
        let state = state.clone();
        move || {
            state
                .ordered_write(|_| {
                    entered.send(()).unwrap();
                    let _ = released.recv();
                    Ok(((), false))
                })
                .unwrap();
        }
    });
    writing.recv_timeout(HANG_GUARD).unwrap();
    let intake = std::thread::spawn({
        let state = state.clone();
        move || announce(&state, "meanwhile", NOW, output(600))
    });
    let (answer, answered) = mpsc::channel();
    let reader = std::thread::spawn({
        let state = state.clone();
        move || loop {
            let reply = read(&state);
            if totals(&reply, MINUTE) == (1, 600) {
                let _ = answer.send(());
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    });
    let answered = answered.recv_timeout(HANG_GUARD);
    assert!(!writer.is_finished() && !intake.is_finished());
    drop(release);
    writer.join().unwrap();
    intake.join().unwrap();
    answered.expect("the read waited for the running write");
    reader.join().unwrap();
}

/// Beyond its room the memory drops the oldest steps and says so.
#[test]
fn speed_memory_is_bounded_and_covers_only_what_it_kept() {
    let speed = Speed::default();
    speed.set_now_for_test(NOW - HOUR_MS);
    let _attached = speed.attach();
    let facts = Facts {
        recorded: true,
        output: Some(1),
        prompt: Prompt::of(StepCounts::default()),
        provider: None,
        model: Some("example-large"),
        level: None,
    };
    let per_second = 500;
    let seconds = 600;
    let mut memory = speed.lock();
    for second in 1..=seconds {
        let now = NOW - (seconds - second) * 1_000;
        for index in 0..per_second {
            let step = memory.new_step(now, &facts);
            let key = (second.unsigned_abs(), u64::try_from(index).unwrap());
            memory.put(key, step, now);
            assert!(memory.steps.len() <= MAX_STEPS);
        }
    }
    drop(memory);
    speed.set_now_for_test(NOW);
    let reply = serde_json::json!(speed.reply());
    assert_eq!(totals(&reply, 0), (30_000, 30_000));
    assert_eq!(totals(&reply, 1), (150_000, 150_000));
    let [minute, five, hour] = covered(&reply);
    assert_eq!((minute, five), (60_000, 300_000));
    assert!((300_000..400_000).contains(&hour), "{hour}");
    let (steps, _) = totals(&reply, HOUR);
    assert_eq!(i64::try_from(steps).unwrap(), hour / 1_000 * per_second);
}

/// An answer whose event reports `sent_ms` from the request to the last content.
fn answer(tokens: u64, sent_ms: Option<u64>) -> impl FnOnce(&mut Value) {
    move |body| {
        body["output_tokens"] = json!(tokens);
        if let Some(ms) = sent_ms {
            body["sent_to_last_content_ms"] = json!(ms);
        }
    }
}

fn first_model(state: &SharedState) -> Value {
    let models = read(state)["windows"][0]["models"].clone();
    assert_eq!(models.as_array().unwrap().len(), 1, "{models}");
    models[0].clone()
}

/// The speed is all output over all time, so a short answer weighs little. How
/// late a provider starts to stream, or whether it streams at all, is no part
/// of it.
#[test]
fn answer_speed_is_output_over_the_time_since_the_request() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    for (step_ref, sent_ms) in [("a", 10_000), ("b", 10_000), ("c", 10_000), ("fast", 2_500)] {
        announce(&state, step_ref, NOW, |body| {
            answer(1_000, Some(sent_ms))(body);
            // Everything arrived in one piece.
            body["first_to_last_content_ms"] = json!(2);
        });
    }
    let row = first_model(&state);
    assert_eq!(row["answers_measured"], 4);
    assert_eq!(row["answer_tokens_per_second"], 123.1);
}

/// Without the reported time a step's whole duration stands in for it.
#[test]
fn answer_speed_uses_a_step_s_duration_when_the_event_has_no_better_time() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    for index in 0..4 {
        // Every step takes five seconds from its start to its end.
        announce(&state, &format!("whole{index}"), NOW, answer(1_000, None));
    }
    assert_eq!(first_model(&state)["answer_tokens_per_second"], 200.0);
    announce(&state, "sent", NOW, answer(1_000, Some(2_500)));
    let row = first_model(&state);
    assert_eq!(row["answers_measured"], 5);
    assert_eq!(row["answer_tokens_per_second"], 222.2);
}

/// An OpenCode step ends only after its tools ran, so its duration is not the
/// model's time.
#[test]
fn answer_speed_never_uses_the_duration_of_an_opencode_step() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    // Events name OpenCode 2 `opencode2`; the feed serves both as `opencode`.
    for (step_ref, harness) in [("a", "opencode"), ("b", "opencode"), ("c", "opencode2")] {
        announce(&state, step_ref, NOW, |body| {
            answer(1_000, None)(body);
            body["harness"] = json!(harness);
            body["started_at_ms"] = json!(NOW - 120_000);
        });
    }
    let row = first_model(&state);
    assert_eq!(row["steps"], 3);
    assert_eq!(row["answers_measured"], 0);
    assert!(row.get("answer_tokens_per_second").is_none());

    for step_ref in ["d", "e", "f"] {
        announce(&state, step_ref, NOW, |body| {
            answer(1_000, Some(8_000))(body);
            body["harness"] = json!("opencode");
            body["started_at_ms"] = json!(NOW - 120_000);
        });
    }
    let row = first_model(&state);
    assert_eq!(row["steps"], 6);
    assert_eq!(row["answers_measured"], 3);
    assert_eq!(row["answer_tokens_per_second"], 125.0);
}

#[test]
fn answer_speed_needs_three_whole_answers_of_some_length() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    announce(&state, "a", NOW, answer(300, Some(1_000)));
    announce(&state, "b", NOW, answer(900, Some(1_000)));
    announce(&state, "short", NOW, answer(299, Some(1_000)));
    announce(&state, "at-once", NOW, answer(500, Some(0)));
    announce(&state, "no-output", NOW, |body| {
        body["sent_to_last_content_ms"] = json!(1_000);
    });
    for status in ["failed", "cancelled", "interrupted", "a_later_status"] {
        announce(&state, status, NOW, |body| {
            answer(500, Some(1_000))(body);
            body["terminal_status"] = json!(status);
        });
    }
    announce(&state, "estimated", NOW, |body| {
        answer(500, Some(1_000))(body);
        body["terminal_status"] = json!("cancelled");
        body["estimated"] = json!(["output_tokens"]);
    });
    let row = first_model(&state);
    assert_eq!(row["steps"], 10);
    assert_eq!(row["answers_measured"], 2);
    assert!(row.get("answer_tokens_per_second").is_none());

    announce(&state, "c", NOW, answer(600, Some(2_000)));
    // The record of an answer already measured doesn't take it out again.
    record(&state, "pi", "c", NOW - 5_000, Some(600));
    let models = read(&state)["windows"][0]["models"].clone();
    let measured: u64 = models
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["answers_measured"].as_u64().unwrap())
        .sum();
    assert_eq!(measured, 3, "{models}");
}

/// The event alone rules out an answer with estimated counts, whatever its
/// status and before the feed has the step's row.
#[test]
fn answer_speed_leaves_out_estimated_counts_named_by_the_event() {
    let speed = Speed::default();
    speed.set_now_for_test(NOW - 60_000);
    let _attached = speed.attach();
    speed.set_now_for_test(NOW);
    let measured = || json!(speed.reply())["windows"][0]["models"][0]["answers_measured"].clone();
    let mut step = runner_step("reported", NOW, answer(1_000, Some(4_000)));
    speed.announced(&step, Some(4_000), true);
    assert_eq!(measured(), 1);
    step.step.step_ref = "estimated".into();
    step.estimated = vec!["output".into()];
    speed.announced(&step, Some(4_000), true);
    assert_eq!(measured(), 1);
    assert_eq!(json!(speed.reply())["windows"][0]["steps"], 2);
}

/// The level arrives with the record. The step then moves to the level's row.
#[test]
fn a_service_level_that_arrives_later_moves_the_step() {
    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    for step_ref in ["a", "b", "c", "standard", "downgraded"] {
        announce(&state, step_ref, NOW, answer(1_000, Some(4_000)));
    }
    assert_eq!(first_model(&state)["steps"], 5);
    for step_ref in ["a", "b", "c"] {
        record_levels(&state, step_ref, Some("ultrafast"), None);
    }
    record_levels(&state, "standard", None, Some("standard"));
    // Asked for fast, but the provider says it served standard.
    record_levels(&state, "downgraded", Some("fast"), Some("standard"));
    let reply = read(&state);
    assert_eq!(totals(&reply, MINUTE), (5, 5_000));
    let models = &reply["windows"][0]["models"];
    assert_eq!(
        *models,
        json!([
            {"provider": "example-ai", "model": "example-large", "service_tier": "ultrafast",
             "steps": 3, "output_tokens": 3_000, "tokens_per_second": 50.0,
             "answer_tokens_per_second": 250.0, "answers_measured": 3},
            {"provider": "example-ai", "model": "example-large",
             "steps": 2, "output_tokens": 2_000, "tokens_per_second": 33.3,
             "answers_measured": 2},
        ])
    );
}

/// After a start the last hour comes from the store, with all that is stored.
#[test]
fn speed_loads_the_last_hour_from_the_store() {
    let state = test_state();
    // Feed rows are committed at the real time, so the clock has to be real.
    let now = now_ms();
    state.speed().set_now_for_test(now - HOUR_MS);
    let _attached = state.speed().attach();
    state.speed().set_now_for_test(now);
    for index in 0..3 {
        announce(
            &state,
            &format!("s{index}"),
            now - 600_000,
            answer(1_000, None),
        );
    }
    record_levels(&state, "s0", Some("fast"), None);
    announce(&state, "recorded", now - 20_000, output(500));
    record(&state, "pi", "recorded", now - 25_000, Some(550));
    announce(&state, "silent", now - 10_000, |_| {});
    announce(&state, "stopped", now - 10_000, |body| {
        answer(500, None)(body);
        body["terminal_status"] = json!("cancelled");
    });
    announce(&state, "warm-up", now - 10_000, |body| {
        body["output_tokens"] = json!(1);
        body["warm_up"] = json!(true);
    });
    announce(&state, "tools-inside", now - 10_000, |body| {
        answer(800, None)(body);
        body["harness"] = json!("opencode");
    });
    record(&state, "codex", "file-only", now - 1_800_000, Some(70));

    let restarted = Speed::default();
    restarted.set_now_for_test(now);
    // An event that arrives before the load is not loaded over.
    let step = runner_step("s1", now - 600_000, answer(1_000, None));
    restarted.announced(&step, None, true);
    state
        .with_conn(|conn| {
            let load = |speed: &Speed| speed.load(conn).map_err(|error| error.to_string());
            load(&restarted)?;
            load(&restarted)
        })
        .unwrap();
    let _again = restarted.attach();
    restarted.lock().caught_up = true;
    let loaded = json!(restarted.reply());
    assert_eq!(loaded, read(&state));
    assert_eq!(totals(&loaded, HOUR), (8, 3_000 + 550 + 500 + 800 + 70));
    let measured: u64 = loaded["windows"][HOUR]["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["answers_measured"].as_u64().unwrap())
        .sum();
    assert_eq!(measured, 4, "three plain answers and the recorded one");
    assert_eq!(covered(&loaded), WINDOWS_MS);

    // The event of a step that a harness file already recorded can arrive before
    // the load, too. The recorded counts still win.
    let restarted = Speed::default();
    restarted.set_now_for_test(now);
    let step = runner_step("recorded", now - 20_000, output(500));
    restarted.announced(&step, None, true);
    state
        .with_conn(|conn| restarted.load(conn).map_err(|error| error.to_string()))
        .unwrap();
    let _again = restarted.attach();
    restarted.lock().caught_up = true;
    assert_eq!(json!(restarted.reply()), loaded);
}

/// Samples for the apps, made by the real event intake and the real handler.
#[test]
fn usage_speed_samples_match_the_real_handler() {
    let reply = |state: &SharedState| {
        let outcome = dispatch(state, OP_SPEED_READ, json!({}));
        let subc_client_rs::HandlerOutcome::Response(body) =
            crate::route_reply::from_dispatch(OP_SPEED_READ, outcome)
        else {
            panic!("speed read refused");
        };
        let mut bytes =
            serde_json::to_vec_pretty(&serde_json::from_slice::<Value>(&body).unwrap()).unwrap();
        bytes.push(b'\n');
        bytes
    };
    // Every model answers at its own pace, one step every so many seconds. The
    // last member says whether the runner reports `sent_to_last_content_ms`.
    let busy = |state: &SharedState, from_s: i64, to_s: i64| {
        for (harness, provider, model, every_s, tokens, pace, sent) in [
            ("pi", "example-ai", "example-large", 12, 1_450, 85, true),
            ("pi", "example-ai", "example-small", 20, 620, 190, true),
            ("pi", "sample-cloud", "sample-code", 30, 2_100, 120, false),
            (
                "opencode",
                "sample-cloud",
                "sample-tools",
                25,
                900,
                70,
                false,
            ),
            (
                "opencode",
                "sample-cloud",
                "sample-tools-timed",
                18,
                800,
                110,
                true,
            ),
        ] {
            for (index, age_s) in (0_u64..).zip((from_s..to_s).step_by(every_s)) {
                let step_ref = format!("{model}-{age_s}");
                let tokens = tokens + index * 37 % 400;
                announce(state, &step_ref, NOW - age_s * 1_000, |body| {
                    let answer_ms = tokens * 1_000 / pace;
                    // OpenCode's steps also hold a minute of tool time.
                    let tools_ms = if harness == "opencode" { 60_000 } else { 0 };
                    let took = i64::try_from(answer_ms + tools_ms).unwrap();
                    body["harness"] = json!(harness);
                    body["started_at_ms"] = json!(NOW - age_s * 1_000 - took);
                    body["provider"] = json!(provider);
                    body["model"] = json!(model);
                    body["input_tokens"] = json!(1_800);
                    body["cached_input_tokens"] = json!(96_000);
                    body["output_tokens"] = json!(tokens);
                    if sent {
                        body["sent_to_last_content_ms"] = json!(answer_ms);
                    }
                });
                if model == "example-small" && index % 3 == 0 {
                    record_levels(state, &step_ref, Some("ultrafast"), None);
                }
            }
        }
    };

    let state = test_state();
    let _attached = attached_for_an_hour(&state);
    busy(&state, 2, 3_590);
    announce(&state, "without-output", NOW - 5_000, |body| {
        body["model"] = json!("example-large");
        body["input_tokens"] = json!(900);
    });
    let busy_hour = reply(&state);
    let parsed: Value = serde_json::from_slice(&busy_hour).unwrap();
    for window in 0..3 {
        let window = &parsed["result"]["windows"][window];
        assert_eq!(window["steps_without_output"], 1);
        let models = window["models"].as_array().unwrap();
        assert_eq!(models.len(), 6);
        assert!(models.iter().any(|row| row["service_tier"] == "ultrafast"));
        let speed_of = |model: &str| {
            let row = models.iter().find(|row| row["model"] == model).unwrap();
            row.get("answer_tokens_per_second")
        };
        assert_eq!(speed_of("sample-tools"), None);
        assert!(speed_of("sample-tools-timed").is_some());
    }

    let quiet = test_state();
    let _quiet_attached = attached_for_an_hour(&quiet);
    busy(&quiet, 75, 3_590);
    let quiet_minute = reply(&quiet);
    let parsed: Value = serde_json::from_slice(&quiet_minute).unwrap();
    assert_eq!(parsed["result"]["live"], true);
    assert_eq!(totals(&parsed["result"], MINUTE), (0, 0));
    assert_eq!(parsed["result"]["windows"][0]["tokens_per_second"], 0.0);

    let started = test_state();
    started.speed().set_now_for_test(NOW - 25_000);
    let started_attached = started.speed().attach();
    started.speed().set_now_for_test(NOW);
    busy(&started, 2, 25);
    let just_started = reply(&started);
    let parsed: Value = serde_json::from_slice(&just_started).unwrap();
    assert_eq!(covered(&parsed["result"]), [25_000; 3]);

    drop(started_attached);
    let not_live = reply(&started);
    let parsed: Value = serde_json::from_slice(&not_live).unwrap();
    assert_eq!(parsed["result"]["live"], false);

    crate::step_feed::tests::check_step_feed_vector_set(
        "usage-speed-v1",
        "ASTROCYTE_REGENERATE_USAGE_SPEED",
        "# Output speed v1\n\n\
Synthetic samples from Astrocyte's `usage.speed.read` handler, after its real intake\n\
of runner step events. All names, times and counts are invented. Each reply has\n\
the windows of the last minute, five minutes and hour.\n\n\
- `reply-busy-hour.json`: several models, one of them also at the `ultrafast`\n\
  level, and a step that reported no output (`steps_without_output`). The steps\n\
  of `sample-tools` and `sample-tools-timed` ran in OpenCode, whose steps include\n\
  their tools' time. The events of `sample-tools` lack `sent_to_last_content_ms`,\n\
  so its `answer_tokens_per_second` is absent and `answers_measured` is 0. The\n\
  events of `sample-tools-timed` have it. Those of `sample-code` lack it too, but\n\
  ran in Pi, so the steps' durations are used.\n\
- `reply-quiet-minute.json`: nothing in the last minute of a busy hour. Its\n\
  figures are zero because nothing was produced, and `live` is true.\n\
- `reply-just-started.json`: 25 seconds after a start, before the readers have\n\
  caught up. `covered_ms` is smaller than every window.\n\
- `reply-not-live.json`: the Tracker is not receiving runners' events. Nothing\n\
  is covered, so there is no `tokens_per_second`; apps show nothing.\n\n\
Regenerate the files with `ASTROCYTE_REGENERATE_USAGE_SPEED=1 cargo test\n\
--workspace --locked usage_speed_samples_match_the_real_handler`, but only before\n\
the set is tagged and shared. Readers pin these bytes, so once the set is shared\n\
a change goes in a new versioned folder instead. The ordinary test compares the\n\
samples, SHA256SUMS and this README byte for byte.\n\n",
        [
            ("reply-busy-hour.json", busy_hour),
            ("reply-quiet-minute.json", quiet_minute),
            ("reply-just-started.json", just_started),
            ("reply-not-live.json", not_live),
        ],
    );
}
