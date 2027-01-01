// Included into the tests of `opencode_v2_source.rs`: the calls OpenCode 2 makes
// itself to shorten a long chat, which are rows of type `compaction`.

mod compactions {
    use super::*;
    use crate::ops::{dispatch, OP_CACHE_SESSIONS, OP_CACHE_STEPS};
    use crate::refresher::opencode_source::OpenCodeSource;
    use astrocyte_core::cache_diagnostics as cache;
    use subc_client_rs::HandlerOutcome;

    const MINUTE: i64 = 60_000;
    const HOUR: i64 = 60 * MINUTE;
    const START: i64 = 1_000 * HOUR;
    /// Input, output, reasoning, cache read and cache write.
    const TOKENS: [i64; 5] = [120, 30, 7, 9_000, 400];

    /// OpenCode 2's own tables with their indexes, without the columns of
    /// `session_v2` that no reader looks at.
    fn store() -> (TempDir, PathBuf, Connection) {
        let temp = TempDir::new().unwrap();
        let path = temp.path().join("opencode.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "CREATE TABLE session_v2 (id text PRIMARY KEY,project_id text NOT NULL,parent_id text,
                fork_session_id text,slug text NOT NULL,directory text NOT NULL,path text,
                title text,version text NOT NULL,agent text,model text,
                time_created integer NOT NULL,time_updated integer NOT NULL);
             CREATE TABLE session_message (id text PRIMARY KEY,session_id text NOT NULL,
                type text NOT NULL,seq integer NOT NULL,time_created integer NOT NULL,
                time_updated integer NOT NULL,data text NOT NULL,
                CONSTRAINT fk_session_message_session_id FOREIGN KEY (session_id)
                    REFERENCES session_v2(id) ON DELETE CASCADE);
             CREATE UNIQUE INDEX session_message_session_seq_idx
                ON session_message (session_id,seq);
             CREATE INDEX session_message_session_type_seq_idx
                ON session_message (session_id,type,seq);
             CREATE INDEX session_message_session_time_created_id_idx
                ON session_message (session_id,time_created,id);
             CREATE INDEX session_message_time_created_idx ON session_message (time_created);",
        )
        .unwrap();
        session(&conn, "chat", START - HOUR);
        (temp, path, conn)
    }

    fn session(conn: &Connection, id: &str, created: i64) {
        conn.execute(
            "INSERT INTO session_v2(id,project_id,slug,directory,version,time_created,time_updated)
             VALUES (?1,'example-project',?1,'/work/example','2.6.7',?2,?2)",
            params![id, created],
        )
        .unwrap();
    }

    fn write(conn: &Connection, session: &str, id: &str, kind: &str, updated: i64, data: &Value) {
        conn.execute(
            "INSERT INTO session_message
             SELECT ?1,?2,?3,COALESCE(MAX(seq),0)+1,?4,?5,?6
             FROM session_message WHERE session_id=?2",
            params![
                id,
                session,
                kind,
                data["time"]["created"].as_i64().unwrap(),
                updated,
                data.to_string()
            ],
        )
        .unwrap();
    }

    /// Rewrite a row in place, as OpenCode does when a compaction ends.
    fn end(conn: &Connection, id: &str, updated: i64, data: &Value) {
        let changed = conn
            .execute(
                "UPDATE session_message SET time_updated=?2,data=?3 WHERE id=?1",
                params![id, updated, data.to_string()],
            )
            .unwrap();
        assert_eq!(changed, 1);
    }

    fn usage([input, output, reasoning, read, write]: [i64; 5]) -> Value {
        json!({"input": input, "output": output, "reasoning": reasoning,
            "cache": {"read": read, "write": write}})
    }

    fn reply(created: i64, tokens: [i64; 5]) -> Value {
        json!({"agent": "build", "content": [], "finish": "stop", "cost": 0.01,
            "model": {"id": "claude-sonnet-4", "providerID": "anthropic", "variant": "default"},
            "tokens": usage(tokens), "time": {"created": created, "completed": created + 500}})
    }

    fn running(created: i64) -> Value {
        json!({"status": "running", "reason": "auto", "summary": "",
            "time": {"created": created}})
    }

    fn completed(created: i64) -> Value {
        json!({"status": "completed", "reason": "auto", "summary": "An example summary",
            "model": {"id": "gpt-6.3-luna", "providerID": "openai"},
            "metadata": {"keepID": "msg_kept"}, "cost": 0.02, "tokens": usage(TOKENS),
            "time": {"created": created}})
    }

    fn failed(created: i64) -> Value {
        json!({"status": "failed", "reason": "manual", "cost": 0.02, "tokens": usage(TOKENS),
            "error": {"type": "compaction.failed", "message": "Compaction produced no summary"},
            "time": {"created": created}})
    }

    fn without_tokens(mut data: Value) -> Value {
        data.as_object_mut().unwrap().remove("tokens");
        data.as_object_mut().unwrap().remove("cost");
        data
    }

    #[derive(Debug, PartialEq)]
    struct Recorded {
        reference: String,
        session: String,
        work_class: Option<String>,
        at: i64,
        model: Option<(String, String)>,
        tokens: Vec<i64>,
        /// Whether anything describes the event as a step of the chat.
        detail: bool,
    }

    fn events(state: &SharedState) -> Vec<Recorded> {
        state
            .with_conn(|conn| {
                let mut statement = conn
                    .prepare(
                        "SELECT producer_ref,session,work_class,occurred_at_ms,provider,model,
                            EXISTS(SELECT 1 FROM step_detail d WHERE d.event_key=e.event_key)
                              OR EXISTS(SELECT 1 FROM step_message m WHERE m.event_key=e.event_key),
                            (SELECT json_group_array(q) FROM (SELECT (SELECT quantity_units
                                FROM measurement m WHERE m.event_key=e.event_key AND m.role=r.value) q
                              FROM json_each('[\"input\",\"output\",\"reasoning\",\"cache_read\",
                                               \"cache_write\"]') r))
                         FROM usage_event e WHERE producer='opencode' AND producer_lineage IS NULL
                         ORDER BY event_key",
                    )
                    .unwrap();
                let rows = statement
                    .query_map([], |row| {
                        Ok(Recorded {
                            reference: row.get(0)?,
                            session: row.get(1)?,
                            work_class: row.get(2)?,
                            at: row.get(3)?,
                            model: row
                                .get::<_, Option<String>>(4)?
                                .zip(row.get::<_, Option<String>>(5)?),
                            detail: row.get(6)?,
                            tokens: serde_json::from_str(&row.get::<_, String>(7)?).unwrap(),
                        })
                    })
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>();
                rows.map_err(|error| error.to_string())
            })
            .unwrap()
    }

    fn recorded(id: &str, at: i64, model: Option<(&str, &str)>) -> Recorded {
        Recorded {
            reference: format!("compaction:{id}"),
            session: "chat".into(),
            work_class: Some("compaction".into()),
            at,
            model: model.map(|(provider, model)| (provider.into(), model.into())),
            tokens: TOKENS.to_vec(),
            detail: false,
        }
    }

    const LUNA: Option<(&str, &str)> = Some(("openai", "gpt-6.3-luna"));

    /// How many calls are looked up again, and how many of them still run.
    fn waiting(source: &OpenCodeV2Source) -> (usize, usize) {
        let probe = source.follower.probe().unwrap();
        (probe.open, probe.flights)
    }

    fn fast(source: &OpenCodeV2Source, state: &SharedState, now: i64) -> Outcome {
        source
            .drain_in_lane(state, now, &STOP, DrainMode::Fast)
            .unwrap()
    }

    /// Both lanes and a repeated first read each read compactions.
    /// The failed one follows a reply and doesn't take the reply's model.
    #[test]
    fn finished_compactions_are_recorded_once_under_their_own_model() {
        let (_temp, path, conn) = store();
        write(
            &conn,
            "chat",
            "msg_1",
            "assistant",
            START,
            &reply(START, [1; 5]),
        );
        write(
            &conn,
            "chat",
            "msg_2",
            "compaction",
            START + 90,
            &completed(START + 10),
        );
        write(
            &conn,
            "chat",
            "msg_3",
            "compaction",
            START + 95,
            &failed(START + 91),
        );
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(read_all(&source, &state, START + 100).recorded, 3);
        write(
            &conn,
            "chat",
            "msg_4",
            "assistant",
            START + 101,
            &reply(START + 101, [1; 5]),
        );
        let mut unnamed = completed(START + 102);
        unnamed.as_object_mut().unwrap().remove("model");
        write(&conn, "chat", "msg_5", "compaction", START + 103, &unnamed);
        assert_eq!(fast(&source, &state, START + 104).recorded, 2);
        for id in ["compaction:msg_2", "compaction:msg_3", "compaction:msg_5"] {
            assert_eq!(recorded_root(&state, id).as_deref(), Some("/work/example"));
        }
        let expected = [
            recorded("msg_2", START + 10, LUNA),
            recorded("msg_3", START + 91, None),
            recorded("msg_5", START + 102, None),
        ];
        let compactions = |state| {
            let mut events = events(state);
            events.retain(|event| event.work_class.as_deref() == Some("compaction"));
            events
        };
        assert_eq!(compactions(&state), expected);

        // Neither a restart nor a reader that lost its position counts one again.
        let ledger = snapshot(&state);
        for (forget, met) in [(false, 0), (true, 5)] {
            if forget {
                forget_position(&state);
            }
            let again = read_all(&OpenCodeV2Source::at(&path), &state, START + 200);
            assert_eq!(again.recorded, 0);
            // All by the look-up that spares the ledger a delivery.
            assert_eq!(again.skipped_recorded, met);
        }
        assert_eq!(snapshot(&state), ledger);
    }

    /// A running compaction has no tokens, and even if a version stored some
    /// they would not be final: neither now nor after a quiet hour, when a reply
    /// counts as interrupted. When it ends, the next look at it records it.
    #[test]
    fn a_running_compaction_is_recorded_when_it_ends() {
        for (ended, model) in [(completed as fn(i64) -> Value, LUNA), (failed, None)] {
            for partial in [false, true] {
                for (quiet, restart) in [(1, false), (3 * HOUR, false), (3 * HOUR, true)] {
                    let case =
                        format!("{model:?}, partial {partial}, quiet {quiet}, restart {restart}");
                    let (_temp, path, conn) = store();
                    write(
                        &conn,
                        "chat",
                        "msg_1",
                        "assistant",
                        START,
                        &reply(START, [1; 5]),
                    );
                    let mut data = running(START);
                    if partial {
                        data["tokens"] = usage([1, 1, 1, 1, 1]);
                    }
                    write(&conn, "chat", "msg_2", "compaction", START, &data);
                    let state = test_state();
                    let mut source = OpenCodeV2Source::at(&path);
                    assert_eq!(read_all(&source, &state, START + 1).recorded, 1, "{case}");
                    assert_eq!(waiting(&source), (1, 1), "{case}");

                    let mut now = START + quiet;
                    if quiet > QUIET_WINDOW {
                        // The position goes past it meanwhile.
                        write(
                            &conn,
                            "chat",
                            "msg_3",
                            "assistant",
                            now,
                            &reply(now, [1; 5]),
                        );
                        fast(&source, &state, now);
                        read_all(&source, &state, now + 1);
                        now += MINUTE;
                        if restart {
                            source = OpenCodeV2Source::at(&path);
                            read_all(&source, &state, now);
                        }
                        source.drain(&state, now + 1, &STOP).unwrap();
                        assert_eq!(waiting(&source), (1, 0), "{case}");
                    }
                    fast(&source, &state, now + 2);
                    assert!(events(&state).iter().all(|event| event.detail), "{case}");

                    end(&conn, "msg_2", now + 3, &ended(START));
                    let outcome = if quiet > QUIET_WINDOW {
                        source.drain(&state, now + 3, &STOP).unwrap()
                    } else {
                        fast(&source, &state, now + 3)
                    };
                    assert_eq!(outcome.recorded, 1, "{case}");
                    assert_eq!(
                        events(&state).last(),
                        Some(&recorded("msg_2", START, model)),
                        "{case}"
                    );
                    assert_eq!(waiting(&source), (0, 0), "{case}");
                    assert_eq!(count(&state, "rejected_delivery"), 0, "{case}");
                }
            }
        }
    }

    /// The second look counts it like a reply, although no step names its message.
    #[test]
    fn a_compaction_that_only_the_second_look_finds_is_reported() {
        const DAY: i64 = 24 * HOUR;
        let (_temp, path, conn) = store();
        write(
            &conn,
            "chat",
            "msg_1",
            "user",
            START,
            &json!({"time": {"created": START}}),
        );
        let state = test_state();
        test_seam::set_page_limits(Some((100, 0)));
        test_seam::take_faults();
        let source = OpenCodeV2Source::at(&path);
        read_all(&source, &state, START);
        write(
            &conn,
            "chat",
            "msg_2",
            "user",
            START,
            &json!({"time": {"created": START}}),
        );
        read_all(&source, &state, START + 1);
        end(&conn, "msg_2", START + 2, &completed(START));
        conn.execute(
            "UPDATE session_message SET type='compaction' WHERE id='msg_2'",
            [],
        )
        .unwrap();
        for day in 1..=2 {
            assert!(test_seam::take_faults().is_empty());
            read_all(&source, &state, START + day * DAY);
        }
        test_seam::set_page_limits(None);
        assert_eq!(events(&state), [recorded("msg_2", START, LUNA)]);
        assert_eq!(test_seam::take_faults(), [(1, "msg_2".to_owned())]);
    }

    /// No provider was asked, so there is nothing to record or to wait for, not
    /// even for a reader that starts within the day it would wait for a reply.
    #[test]
    fn an_ended_compaction_without_tokens_is_not_looked_at_again() {
        let (_temp, path, conn) = store();
        write(
            &conn,
            "chat",
            "msg_1",
            "assistant",
            START,
            &reply(START, [1; 5]),
        );
        write(&conn, "chat", "msg_2", "compaction", START, &running(START));
        write(
            &conn,
            "chat",
            "msg_3",
            "compaction",
            START,
            &without_tokens(failed(START)),
        );
        // Written before compactions had a status.
        let mut old = without_tokens(completed(START));
        old.as_object_mut().unwrap().remove("status");
        write(&conn, "chat", "msg_4", "compaction", START, &old);
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(read_all(&source, &state, START + 1).recorded, 1);
        assert_eq!(waiting(&source), (1, 1));
        end(&conn, "msg_2", START + 2, &without_tokens(failed(START)));
        assert_eq!(fast(&source, &state, START + 3).recorded, 0);
        assert_eq!(waiting(&source), (0, 0));

        let now = START + 2 * HOUR;
        write(
            &conn,
            "chat",
            "msg_5",
            "assistant",
            now,
            &reply(now, [1; 5]),
        );
        read_all(&source, &state, now);
        for tick in 1..=2 {
            let restarted = OpenCodeV2Source::at(&path);
            read_all(&restarted, &state, now + tick);
            assert_eq!(waiting(&restarted), (0, 0));
        }
        assert_eq!(events(&state).len(), 2);
        assert_eq!(count(&state, "set_aside_record"), 0);
    }

    /// Tokens of a state that this version doesn't know may still grow, so they
    /// are kept as evidence instead of being recorded.
    #[test]
    fn a_compaction_in_an_unknown_state_is_set_aside() {
        let (_temp, path, conn) = store();
        let mut data = completed(START);
        data["status"] = json!("paused");
        write(&conn, "chat", "msg_1", "compaction", START, &data);
        let state = test_state();
        let source = OpenCodeV2Source::at(&path);
        assert_eq!(read_all(&source, &state, START + 1).recorded, 0);
        assert_eq!(count(&state, "set_aside_record"), 1);
    }

    /// A fork copies an ended compaction with its times and tokens under a new
    /// id, and rewrites the message id in its metadata. Whichever copy is read
    /// first counts, also when a failed one names no model to compare.
    #[test]
    fn a_forked_compaction_is_counted_once() {
        for ended in [completed, failed] {
            for order in [["chat", "fork"], ["fork", "chat"]] {
                let (_temp, path, conn) = store();
                session(&conn, "fork", START + MINUTE);
                let state = test_state();
                let source = OpenCodeV2Source::at(&path);
                let mut outcomes = Vec::new();
                for (tick, session) in (1..).zip(order) {
                    let mut data = ended(START);
                    data["metadata"] = json!({"keepID": format!("msg_{session}_1")});
                    let id = format!("msg_{session}_2");
                    write(&conn, session, &id, "compaction", START + 90, &data);
                    let outcome = source.drain(&state, START + 2 * MINUTE + tick, &STOP);
                    let outcome = outcome.unwrap();
                    outcomes.push((outcome.recorded, outcome.skipped_copies));
                }
                assert_eq!(outcomes, [(1, 0), (0, 1)], "{order:?}");
                // A new reader meets the copy again.
                forget_position(&state);
                read_all(&OpenCodeV2Source::at(&path), &state, START + HOUR);
                let events = events(&state);
                assert_eq!(events.len(), 1, "{order:?}");
                assert_eq!(events[0].session, order[0]);
            }
        }
    }

    /// OpenCode 1 stores its summaries as replies of the agent `compaction`. In a
    /// store with both generations' tables each reader keeps to its own.
    #[test]
    fn a_store_with_both_tables_counts_each_generations_compactions_once() {
        let (_temp, path, conn) = store();
        conn.execute_batch(
            "CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
                time_created INTEGER NOT NULL,time_updated INTEGER NOT NULL,data TEXT NOT NULL);",
        )
        .unwrap();
        let mut old = reply(START, TOKENS);
        old["role"] = json!("assistant");
        old["agent"] = json!("compaction");
        old["providerID"] = json!("openai");
        old["modelID"] = json!("gpt-6.3-luna");
        conn.execute(
            "INSERT INTO message VALUES ('msg_v1','chat',?1,?1,?2)",
            params![START, old.to_string()],
        )
        .unwrap();
        // OpenCode 2's migrated copy of the same summary, then one of its own.
        write(
            &conn,
            "chat",
            "msg_v1",
            "compaction",
            START,
            &completed(START),
        );
        write(
            &conn,
            "chat",
            "msg_v2",
            "compaction",
            START + 9,
            &completed(START + 5),
        );
        let state = test_state();
        OpenCodeSource::at(&path)
            .drain(&state, START + 10, &STOP)
            .unwrap();
        let outcome = OpenCodeV2Source::at(&path)
            .drain(&state, START + 10, &STOP)
            .unwrap();
        assert_eq!((outcome.recorded, outcome.skipped_legacy), (1, 1));
        let events = events(&state);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].reference, "msg_v1");
        assert!(events[0].detail, "OpenCode 1's summary stays a step");
        assert_eq!(events[0].work_class, events[1].work_class);
        assert_eq!(events[1], recorded("msg_v2", START + 5, LUNA));
    }

    /// Provider and model decide the price, also a mode in the model's name.
    #[test]
    fn a_compaction_is_recorded_under_the_same_names_as_a_reply() {
        let (_temp, path, conn) = store();
        let model = json!({"id": "gpt-6.3-luna-fast", "providerID": "openai-platform"});
        for (id, kind, mut data) in [
            ("msg_1", "assistant", reply(START, TOKENS)),
            ("msg_2", "compaction", completed(START + 1)),
        ] {
            data["model"] = model.clone();
            write(&conn, "chat", id, kind, START + 2, &data);
        }
        let state = test_state();
        read_all(&OpenCodeV2Source::at(&path), &state, START + 3);
        let events = events(&state);
        let named = Some(("openai".into(), "gpt-6.3-luna-fast".into()));
        assert_eq!([&events[0].model, &events[1].model], [&named, &named]);
        assert_eq!(events[0].tokens, events[1].tokens);
    }

    /// Between two replies a compaction with another prompt would look like a
    /// lost cache, and the reply after it like one that found its cache again.
    #[test]
    fn a_compaction_is_no_step_of_the_chat() {
        // Far ahead, so no step leaves the feed's day while the test runs.
        const AT: i64 = 4_000_000_000_000;
        let (_temp, path, conn) = store();
        let state = test_state();
        state.rebuild_recent_steps();
        let source = OpenCodeV2Source::at(&path);
        // The second reply reads less than the first one left in the cache.
        for (tick, (id, kind, data)) in (0..).zip([
            ("msg_1", "assistant", reply(AT, [10_000, 50, 0, 40_000, 0])),
            ("msg_2", "compaction", {
                let mut data = completed(AT + 1_000);
                data["tokens"] = usage([55_000, 900, 0, 0, 0]);
                data
            }),
            (
                "msg_3",
                "assistant",
                reply(AT + 2_000, [1_000, 50, 0, 45_000, 0]),
            ),
        ]) {
            let now = AT + tick * 1_000 + 600;
            write(&conn, "chat", id, kind, now, &data);
            assert_eq!(source.drain(&state, now, &STOP).unwrap().recorded, 1);
        }
        assert_eq!(count(&state, "usage_event"), 3);

        let request = json!({"harness":"opencode","session":"chat","origin":"unmanaged"});
        let query = serde_json::from_value::<cache::CacheStepsRequest>(request.clone())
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
        let served = dispatch(&state, OP_CACHE_STEPS, request.clone()).unwrap();
        assert_eq!(served, serde_json::to_value(stored).unwrap());
        let HandlerOutcome::Response(feed) = crate::step_feed::read_outcome(&state, request) else {
            panic!("the feed read was refused");
        };
        let feed = serde_json::from_slice::<Value>(&feed).unwrap();
        for rows in [&served["steps"], &feed["result"]["rows"]] {
            let rows = rows.as_array().unwrap();
            let seen = rows
                .iter()
                .map(|row| (row["step_ref"].as_str(), row["verdict"].as_str()))
                .collect::<Vec<_>>();
            assert_eq!(
                seen,
                [
                    (Some("msg_1"), Some("cold_start")),
                    (Some("msg_3"), Some("warning"))
                ]
            );
            // Of the first reply's 40,000 cached and 10,000 new tokens.
            assert_eq!(rows[1]["retention"], 0.9);
        }
        let sessions = dispatch(
            &state,
            OP_CACHE_SESSIONS,
            json!({"since_ms": AT - 1_000, "harness": "opencode", "origin": "unmanaged"}),
        )
        .unwrap();
        assert_eq!(sessions["sessions"][0]["steps"], 2);
        assert_eq!(sessions["sessions"][0]["busts"], 0);
    }

    /// The look-ups go through the primary key and the rowid, as they do for a
    /// reply, so a long history costs a waiting compaction nothing.
    #[test]
    fn waiting_for_a_compaction_costs_the_same_in_a_store_of_any_size() {
        let cost = |history: i64, pending: bool| {
            let (_temp, path, conn) = store();
            conn.execute(
                "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<?1)
                 INSERT INTO session_message SELECT 'msg_user_'||x,'chat','user',x,?2,?2,'{}' FROM n",
                params![history, START],
            )
            .unwrap();
            let kind = if pending { "compaction" } else { "user" };
            write(&conn, "chat", "msg_1", kind, START, &running(START));
            let state = test_state();
            let source = OpenCodeV2Source::at(&path);
            read_all(&source, &state, START + 1);
            for tick in 2..5 {
                fast(&source, &state, START + tick);
            }
            assert_eq!(waiting(&source), if pending { (1, 1) } else { (0, 0) });
            conn.execute("UPDATE session_message SET seq=seq WHERE id='msg_1'", [])
                .unwrap();
            let read = fast(&source, &state, START + 5);
            assert!(read.read);
            read.cost
        };
        // A changed database now checks older anchors from earlier pages.
        // With the same one-page history of anchors, total work must match.
        test_seam::set_page_limits(Some((6_000, 0)));
        assert_eq!(cost(100, true), cost(5_000, true));
        test_seam::set_page_limits(None);

        // With normal paging, isolate the compaction lookup from that common
        // check by changing the type of just the last row in each store.
        let lookup = |history| {
            let waiting = cost(history, true);
            let idle = cost(history, false);
            assert_eq!(waiting.fullscan_steps, idle.fullscan_steps);
            assert!(waiting.vm_steps > idle.vm_steps);
            waiting.vm_steps - idle.vm_steps
        };
        assert_eq!(lookup(100), lookup(5_000));
    }
}
