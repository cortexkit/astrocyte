use super::*;
use astrocyte_core::run_event::{budget_ends, Kind, RunEvent, Runner};

fn named_step(id: &str, run: &str, nanos: u64, credential: &str) -> Value {
    let mut ask = step(id, nanos, None);
    ask["run_id"] = json!(run);
    ask["credential_id"] = json!(credential);
    ask
}

fn sign_in_limits(state: &SharedState) {
    ready(state, 50);
    state.0.desired.write().unwrap().config.spend_limits.sign_in = serde_json::from_value(json!({
        "k1":{"month_usd":5}, "k2":{"month_usd":5},
        "k3":{"month_usd":5}, "k4":{"month_usd":5}, "k5":{"month_usd":5}
    }))
    .unwrap();
}

async fn grant(
    state: &SharedState,
    runner: &str,
    request_id: &str,
    run: &str,
    key: &str,
) -> (String, String) {
    let ask = named_step(request_id, run, 6 * ONE_DOLLAR, key);
    let id = approve(state, &admit(state, &ask, runner, AT), ALLOW_RUN, None).await;
    let verdict = admit(state, &ask, runner, AT + 3);
    assert_eq!(verdict["decision"], "allow");
    assert!(saved(state, &id).first_use().is_some());
    (id, verdict["hold_id"].as_str().unwrap().into())
}

fn end(runner: Runner<'_>) -> RunEvent<'_> {
    RunEvent {
        event_key: "event:end",
        runner,
        kind: Kind::Ended,
        session_ref: "fixture",
        epoch: Some("1"),
        seq: Some(2),
        at_ms: AT + 10,
        terminal: Some("unknown free text"),
        error_class: None,
        body: br#"{ "outcome": "unknown free text" }"#,
    }
}

#[tokio::test]
async fn budget_end_evidence_live_end_is_applied_only_after_commit_and_on_a_new_hold_after_a_pause()
{
    for (spender, runner, header) in [
        (
            "broca",
            Runner::Broca {
                run_id: "run",
                session: None,
            },
            None,
        ),
        (
            "thalamus-harness",
            Runner::Thalamus {
                turn_id: "opaque-turn",
                harness: "pi",
                ended_at_ms: None,
            },
            Some("run"),
        ),
    ] {
        let state = test_state();
        sign_in_limits(&state);
        let (id, old) = grant(&state, spender, "first", "run", "k1").await;
        assert!(state.budget_release(&old, AT + 4));
        let now = AT + FORTY_MINUTES;
        let mut next = named_step("next", "run", 6 * ONE_DOLLAR, "k1");
        next["card"] = json!("never");
        let next_reply = admit(&state, &next, spender, now);
        assert_eq!(next_reply["decision"], "allow");
        let next_hold = next_reply["hold_id"].as_str().unwrap();
        assert_ne!(next_hold, old);

        let decoy = named_step("decoy", "opaque-turn", 6 * ONE_DOLLAR, "k2");
        let decoy_reply = admit(&state, &decoy, "thalamus-harness", now);
        let decoy_id = pending_id(&decoy_reply);
        let event = end(runner);
        let start = RunEvent {
            event_key: "event:start",
            kind: Kind::Started,
            ..event
        };
        crate::run_events::write_event(&state, &start, "start", header).unwrap();
        let execute = |sql: &str| {
            state
                .with_conn(|conn| conn.execute_batch(sql).map_err(|e| e.to_string()))
                .unwrap()
        };
        // The insert succeeds; the deferred constraint fails at COMMIT.
        execute("CREATE TABLE end_parent(id INTEGER PRIMARY KEY);
                 CREATE TABLE end_child(id INTEGER REFERENCES end_parent(id) DEFERRABLE INITIALLY DEFERRED);
                 CREATE TRIGGER reject_end AFTER INSERT ON run_event WHEN NEW.kind='ended'
                 BEGIN INSERT INTO end_child VALUES (1); END;");
        assert_eq!(
            crate::run_events::write_event(&state, &event, "failed", header),
            Err("runs store transaction failed")
        );
        assert_eq!(saved(&state, &id).state, "approved");
        assert_eq!(
            state
                .with_conn(|conn| conn
                    .query_row(
                        "SELECT COUNT(*) FROM run_event WHERE kind='ended'",
                        [],
                        |r| r.get::<_, i64>(0)
                    )
                    .map_err(|e| e.to_string()))
                .unwrap(),
            0
        );
        execute("DROP TRIGGER reject_end;");

        crate::run_events::write_event(&state, &event, "accepted", header).unwrap();
        assert_eq!(saved(&state, &id).state, "abandoned");
        assert_eq!(saved(&state, decoy_id).state, "pending");
        let mut later = named_step("later", "run", 1, "k1");
        later["hold_id"] = json!(next_hold);
        later["card"] = json!("never");
        assert_eq!(
            admit(&state, &later, spender, now + 1)["decision"],
            "refuse"
        );
        assert!(holds(&state, "later").is_none());
        assert_eq!(holds(&state, "next").unwrap().hold_id(), next_hold);
    }
}

#[tokio::test]
async fn budget_end_evidence_late_header_retires_only_the_original_runner_and_id() {
    let state = test_state();
    sign_in_limits(&state);
    let (target, _) = grant(&state, "thalamus-harness", "first", "run", "k1").await;
    let (other_runner, _) = grant(&state, "broca", "second", "run", "k2").await;
    let (other_run, _) = grant(&state, "thalamus-harness", "third", "Run", "k3").await;
    state.flush_budget_mirror().unwrap();
    let event = end(Runner::Thalamus {
        turn_id: "opaque-turn",
        harness: "pi",
        ended_at_ms: None,
    });
    let deliver = |event: &RunEvent<'_>, header| {
        crate::run_events::write_event(&state, event, "fixture", header).unwrap()
    };
    deliver(&event, None);
    deliver(
        &RunEvent {
            body: b"conflict",
            ..event
        },
        Some("run"),
    );
    assert_eq!(saved(&state, &target).state, "approved");
    deliver(&event, Some("run"));
    assert_eq!(saved(&state, &target).state, "abandoned");
    deliver(&event, Some("Run"));
    for id in [&other_runner, &other_run] {
        assert_eq!(saved(&state, id).state, "approved");
    }
    // The retirement has not been flushed. Recover it from the late ID alone.
    state.reload_budget_with_clock(|| AT + 11).unwrap();
    assert_eq!(saved(&state, &target).state, "abandoned");
    for id in [&other_runner, &other_run] {
        assert_eq!(saved(&state, id).state, "approved");
    }
}

#[tokio::test]
async fn budget_end_evidence_conflicting_segment_cannot_end_a_run() {
    use crate::refresher::{
        broca_source::{
            tests::{add_segment, create_store, source},
            BROCA_SOURCE_KEY,
        },
        drain_once,
    };
    for marked in [false, true] {
        let state = test_state();
        sign_in_limits(&state);
        let (card, _) = grant(&state, "broca", "grant", "run", "k1").await;
        state.flush_budget_mirror().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "store", 1);
        let mut segment: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/test-vectors/broca-refresh-spending-v1/warm-fact.json"
        )))
        .unwrap();
        segment["usage_in_attempts"] = json!(marked);
        segment["warm"] = json!(false);
        segment["fact_id"] = json!("same-id");
        segment["occurred_at_ms"] = json!(AT + 5);
        add_segment(&path, 1, "same-id", &segment.to_string());
        let source = source(&path);
        let drain = |now| drain_once(&state, &source, BROCA_SOURCE_KEY, 20, now).unwrap();
        assert_eq!(drain(AT + 6).consumed_ordinal, Some(1));
        assert_eq!(saved(&state, &card).state, "approved");

        // A replaced store repeats the ID with a different measurement and
        // a terminal reason. That reason belongs to the rejected copy.
        segment["usage"]["input_tokens"] = json!(99);
        segment["terminal_reason"] = json!("interrupted");
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute("UPDATE export_meta SET source_epoch=2", [])
            .unwrap();
        db.execute(
            "UPDATE export_facts SET segment_json=?1",
            [segment.to_string()],
        )
        .unwrap();
        let result = drain(AT + 7);
        if marked {
            let rejected = state.with_conn(|db| db.query_row(
                "SELECT count(*) FROM set_aside_record WHERE reason LIKE 'conflicting evidence for BROCA segment %'", [], |row| row.get::<_, i64>(0)
            ).map_err(|e| e.to_string())).unwrap();
            assert_eq!(rejected, 1);
        } else {
            assert_eq!(result.quarantined_redeliveries, 1);
        }
        assert_eq!(saved(&state, &card).state, "approved");
        state.reload_budget_with_clock(|| AT + 8).unwrap();
        assert_eq!(saved(&state, &card).state, "approved");
    }
}

#[tokio::test]
async fn budget_end_evidence_reload_retires_saved_authority_even_without_a_retirement_flush() {
    for (spender, runner, late) in [
        (
            "broca",
            Runner::Broca {
                run_id: "run",
                session: None,
            },
            false,
        ),
        (
            "thalamus-harness",
            Runner::Thalamus {
                turn_id: "turn",
                harness: "pi",
                ended_at_ms: None,
            },
            false,
        ),
        (
            "thalamus-harness",
            Runner::Thalamus {
                turn_id: "turn",
                harness: "pi",
                ended_at_ms: None,
            },
            true,
        ),
    ] {
        let state = test_state();
        sign_in_limits(&state);
        let (id, _) = grant(&state, spender, "first", "run", "k1").await;
        let (kept, _) = grant(&state, spender, "second", "turn", "k2").await;
        let answer = admit(
            &state,
            &named_step("answer", "run", 6 * ONE_DOLLAR, "k4"),
            spender,
            AT + 3,
        );
        let answer = approve(&state, &answer, ALLOW_RUN, None).await;
        state.publish_card_capabilities(Some(capabilities_with_presence(false)));
        let marked = admit(
            &state,
            &named_step("marked", "run", 6 * ONE_DOLLAR, "k5"),
            spender,
            AT + 3,
        );
        let marked_id = pending_id(&marked);
        assert!(run_question(&saved(&state, marked_id)).is_none());
        if late {
            approve(&state, &marked, ALLOW, None).await;
        }
        state.publish_card_capabilities(Some(capabilities_with_presence(true)));
        let pending = admit(
            &state,
            &named_step("pending", "run", 6 * ONE_DOLLAR, "k3"),
            spender,
            AT + 6,
        );
        let pending = pending_id(&pending);
        let sent = saved(&state, pending);
        assert_eq!(sent.state, "pending");
        assert!(run_question(&sent).is_some());
        assert_eq!(saved(&state, &answer).state, "approved");
        assert_eq!(
            saved(&state, marked_id).state,
            if late { "approved" } else { "pending" }
        );
        let mut ordinary = request("ordinary", 6, None);
        ordinary["credential_id"] = json!("k3");
        let ordinary = admit(&state, &ordinary, spender, AT + 6);
        let ordinary = pending_id(&ordinary);
        assert!(!saved(&state, ordinary).names_run());
        state.flush_budget_mirror().unwrap();
        let event = end(runner);
        state
            .ordered_write(|tx| {
                // Write evidence, but omit the in-memory callback as if the process
                // stopped after commit. The saved cards still show their old states.
                let header = (spender == "thalamus-harness" && !late).then_some("run");
                budget_ends::record_with_budget_ends(tx, &event, "first", AT, header)
                    .map_err(|e| e.to_string())?;
                if late {
                    let (outcome, _) = budget_ends::record_with_budget_ends(
                        tx,
                        &event,
                        "replayed",
                        AT,
                        Some("run"),
                    )
                    .map_err(|e| e.to_string())?;
                    assert_eq!(outcome, astrocyte_core::run_event::RecordOutcome::Replayed);
                }
                Ok(((), true))
            })
            .unwrap();
        assert_eq!(saved(&state, &id).state, "approved");
        state.reload_budget_with_clock(|| AT + 10).unwrap();
        for id in [id.as_str(), pending, &answer, marked_id] {
            assert_eq!(saved(&state, id).state, "abandoned", "{spender}: {id}");
        }
        assert_eq!(saved(&state, &kept).state, "approved");
        assert_eq!(saved(&state, ordinary).state, "pending");
        let record = serde_json::from_value(json!({
            "kind":"consent", "state":"answered", "elicitation_id":sent.elicitation_id.as_deref().unwrap_or("late-answer"),
            "requester_ref":pending, "answered_choice_id":ALLOW_RUN,"presence":"verified"
        }))
        .unwrap();
        let update = PeerUpdate::answer(&sent, record).unwrap();
        state.apply_peer_update(&sent, update, AT + 11, &|| AT + 11, false);
        reload_at(&state, AT + 12);
        assert_eq!(saved(&state, pending).state, "abandoned");
        assert!(holds(&state, "pending").is_none());
    }
}

#[tokio::test]
async fn budget_end_evidence_broca_warm_and_undated_segments_leave_grants_until_a_real_end() {
    use crate::refresher::{
        broca_source::{
            tests::{add_segment, create_store, source},
            BROCA_SOURCE_KEY,
        },
        drain_once, SourceClient,
    };

    for (marked, reread) in [(false, false), (true, false), (false, true), (true, true)] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("run-index.db");
        create_store(&path, "instance-a", 1);
        let state = test_state();
        sign_in_limits(&state);
        // A pre-upgrade row may have come from warming, even with a later time.
        state.ordered_write(|tx| {
            tx.execute("INSERT INTO run_end_learned(run_id,at_ms,terminal) VALUES ('run',?1,'legacy-warm')", [AT + 100]).map_err(|e| e.to_string())?;
            Ok(((), true))
        }).unwrap();
        let (card, _) = grant(&state, "broca", "grant", "run", "k1").await;
        reload_at(&state, AT + 4);
        assert_eq!(saved(&state, &card).state, "approved");

        let raw = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/test-vectors/broca-refresh-spending-v1/warm-fact.json"
        ));
        let mut segment: Value = serde_json::from_str(raw).unwrap();
        segment["run_id"] = json!("run");
        segment["usage_in_attempts"] = json!(marked);
        segment["terminal_reason"] = json!("interrupted");
        segment["fact_id"] = json!("warm");
        segment["occurred_at_ms"] = json!(AT + 6);
        add_segment(&path, 1, "warm", &segment.to_string());
        segment["fact_id"] = json!("undated");
        segment.as_object_mut().unwrap().remove("warm");
        segment.as_object_mut().unwrap().remove("occurred_at_ms");
        add_segment(&path, 2, "undated", &segment.to_string());
        let source = source(&path);
        drain_once(&state, &source, BROCA_SOURCE_KEY, 20, AT + 7).unwrap();
        assert_eq!(saved(&state, &card).state, "approved");
        let warm_checked = |db: &rusqlite::Connection| {
            db.query_row(
                "SELECT warm_checked FROM run_end_learned WHERE run_id='run'",
                [],
                |r| r.get::<_, i64>(0),
            )
            .map_err(|e| e.to_string())
        };
        assert_eq!(state.with_conn(warm_checked).unwrap(), 0);
        if !marked {
            assert_eq!(
                state
                    .with_conn(|db| db
                        .query_row(
                            "SELECT terminal_status FROM usage_event WHERE producer_ref='warm'",
                            [],
                            |r| r.get::<_, String>(0)
                        )
                        .map_err(|e| e.to_string()))
                    .unwrap(),
                "interrupted"
            );
        }
        segment["fact_id"] = json!("final");
        segment["occurred_at_ms"] = json!(AT + 8);
        let final_json = segment.to_string();
        add_segment(&path, 3, "final", if reread { "{}" } else { &final_json });
        drain_once(&state, &source, BROCA_SOURCE_KEY, 20, AT + 9).unwrap();
        if reread {
            assert_eq!(saved(&state, &card).state, "approved");
            rusqlite::Connection::open(&path)
                .unwrap()
                .execute(
                    "UPDATE export_facts SET segment_json=?1 WHERE fact_id='final'",
                    [final_json],
                )
                .unwrap();
            source.reread_set_aside(&state, AT + 10).unwrap();
        }
        assert_eq!(state.with_conn(warm_checked).unwrap(), 1);
        assert_eq!(
            saved(&state, &card).state,
            "abandoned",
            "marked={marked}, reread={reread}"
        );
        state.reload_budget_with_clock(|| AT + 11).unwrap();
        assert_eq!(saved(&state, &card).state, "abandoned");
    }
}

#[tokio::test]
async fn budget_end_evidence_frozen_thalamus_examples_work_with_or_without_headers_and_in_either_order(
) {
    use crate::refresher::{
        harness_drain::HarnessSource,
        thalamus_payer_source::{
            run_link_tests::{append_run_link, seed_frozen_end_examples},
            ThalamusPayerSource,
        },
    };

    for with_headers in [false, true] {
        let state = test_state();
        sign_in_limits(&state);
        let dir = tempfile::tempdir().unwrap();
        let payer = ThalamusPayerSource::from_data_home(dir.path().into());
        let (store, sample) = seed_frozen_end_examples(dir.path());
        // v1.1 contains the same stored data as v1 plus these notice headers.
        let heads = [
            (
                "run_sample_head",
                "b074c071d6d442497c87adc482ade789:turn_ended:4097",
            ),
            (
                "run_sample_worker",
                "f2085b8e3633e9b808e9ad8d2cd5831b:turn_ended:4097",
            ),
        ];
        let mut cards = Vec::new();
        for (i, ((run, _), turn)) in heads
            .iter()
            .zip(sample["turns"].as_array().unwrap())
            .enumerate()
        {
            assert_eq!(turn["run_id"], *run);
            let turn_id = turn["events"][1]["turn_id"].as_str().unwrap();
            assert_ne!(turn_id, *run);
            let key = format!("k{}", i + 1);
            let (card, _) = grant(&state, "thalamus-harness", run, run, &key).await;
            cards.push(card);
        }
        let turn_id = sample["turns"][0]["events"][1]["turn_id"].as_str().unwrap();
        let (decoy, _) = grant(&state, "thalamus-harness", "decoy", turn_id, "k3").await;
        let (also_linked, _) = grant(
            &state,
            "thalamus-harness",
            "also-linked",
            "also-linked",
            "k4",
        )
        .await;
        let mut extra = sample["payer_record"][1].clone();
        extra["attempt_id"] = json!("extra-attempt");
        extra["run_id"] = json!("also-linked");
        append_run_link(&store, &extra);
        state.flush_budget_mirror().unwrap();

        let deliver = |i: usize| {
            let (run, event_key) = heads[i];
            let body = &sample["turns"][i]["events"][1];
            let str_field = |field: &str| body[field].as_str().unwrap();
            let bytes = serde_json::to_vec(body).unwrap();
            let event = RunEvent {
                event_key,
                session_ref: str_field("session_ref"),
                seq: body["seq"].as_u64(),
                at_ms: body["at_ms"].as_i64().unwrap(),
                body: &bytes,
                terminal: body["outcome"].as_str(),
                ..end(Runner::Thalamus {
                    turn_id: str_field("turn_id"),
                    harness: str_field("harness"),
                    ended_at_ms: body["ended_at_ms"].as_i64(),
                })
            };
            crate::run_events::write_event(&state, &event, event_key, with_headers.then_some(run))
                .unwrap();
        };
        // The head ends before its payer link; the worker ends afterwards.
        deliver(0);
        assert_eq!(
            saved(&state, &cards[0]).state,
            if with_headers {
                "abandoned"
            } else {
                "approved"
            }
        );
        payer
            .drain_for_health(&state, AT + 11, &std::sync::atomic::AtomicBool::new(false))
            .unwrap();
        assert_eq!(saved(&state, &cards[0]).state, "abandoned");
        assert_eq!(saved(&state, &cards[1]).state, "approved");
        assert_eq!(saved(&state, &also_linked).state, "approved");
        deliver(1);
        assert_eq!(saved(&state, &cards[1]).state, "abandoned");
        assert_eq!(saved(&state, &also_linked).state, "abandoned");
        // Both approvals are still live on disk; reload must find the end
        // from the payer join even when the notices carried no run ID.
        state.reload_budget_with_clock(|| AT + 12).unwrap();
        for id in &cards {
            assert_eq!(saved(&state, id).state, "abandoned");
        }
        assert_eq!(saved(&state, &also_linked).state, "abandoned");
        assert_eq!(saved(&state, &decoy).state, "approved");
    }
}
