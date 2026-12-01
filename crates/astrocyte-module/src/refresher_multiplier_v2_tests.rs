fn bounded_page(cursor: i64, events: Vec<EventRecordRequest>, pending: bool) -> ExportPage {
    ExportPage {
        cursor: SourceCursor {
            lineage: "fake-opencode:1".into(),
            ordinal: cursor,
        },
        high_water: SourceCursor {
            lineage: "fake-opencode:1".into(),
            ordinal: 2,
        },
        events,
        broca_facts: Vec::new(),
        set_aside: Vec::new(),
        pending_known: 0,
        pending_unknown: pending,
    }
}

struct TwoPageSource {
    late: EventRecordRequest,
}
impl SourceClient for TwoPageSource {
    fn pull(&self, since: Option<SourceCursor>, limit: u32) -> Result<ExportPage, PullError> {
        assert_eq!(limit, 1);
        match since {
            None => Ok(bounded_page(1, Vec::new(), true)),
            Some(cursor) if cursor.ordinal == 1 => {
                Ok(bounded_page(2, vec![self.late.clone()], false))
            }
            _ => Err(PullError::InvalidResponse("unexpected cursor".into())),
        }
    }
}

#[test]
fn v2_bounded_drain_waits_for_older_pending_usage() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    seed_usage(&state);
    let mut wire = crate::wire_map::wire_fixture();
    wire["fact_id"] = json!("late-opencode");
    wire["provider"] = json!("openai");
    wire["model"] = json!("m");
    wire["occurred_at_ms"] = json!(DAY_START - DAY_MS);
    wire["usage"] = json!({"input_tokens": 1000});
    let mut late = crate::wire_map::map_fact(serde_json::from_value(wire).unwrap()).unwrap();
    late.producer = "opencode".into();
    late.producer_lineage = Some("fake-opencode:1".into());
    late.account_ref = Some("acct".into());
    late.charge_basis = astrocyte_core::fact::ChargeBasis::SubscriptionIncluded;
    let source = TwoPageSource { late };
    let mut stage = MultiplierStage::new(Some(fusiform));
    assert_eq!(
        drain_once(&state, &source, "opencode", 1, NOW)
            .unwrap()
            .events_recorded,
        0
    );
    let runtime = || {
        state.with_conn(|conn| conn.query_row("SELECT last_success_ms,pending_unknown FROM source_runtime WHERE source_key='opencode'", [], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))).map_err(|error| error.to_string())).unwrap()
    };
    assert_eq!(runtime(), (NOW, 1));
    stage.tick(&state, false, NOW);
    assert!(!observation_days(&state).contains(&DAY.to_string()));
    assert_eq!(
        drain_once(&state, &source, "opencode", 1, NOW + 60_000)
            .unwrap()
            .events_recorded,
        1
    );
    assert_eq!(runtime(), (NOW + 60_000, 0));
    stage.tick(&state, false, NOW + 60_000);
    assert_eq!(
        current_day_observations(&state),
        [("codex".into(), DAY.into(), 20_000_000)]
    );
}

fn seed_sweep_plan_calls(state: &SharedState) {
    seed_usage_with(state, false);
    state
        .ordered_write(|tx| {
            for index in 0..40 {
                let id = format!("plan-call-{index}");
                let at =
                    DAY_START - (index % 7 + 1) * DAY_MS + ((index / 7) % 4 * 6 + 3) * 3_600_000;
                tx.execute(
                    "INSERT INTO usage_event
                         (event_id,producer,producer_lineage,producer_ref,occurred_at_ms,
                          recorded_at_ms,provider,model,charge_basis,account_ref)
                     VALUES (?1,'opencode','lineage',?1,?2,?2,'openai','m',
                             'subscription_included','acct')",
                    params![id, at],
                )
                .map_err(|error| error.to_string())?;
                tx.execute(
                    "INSERT INTO measurement
                         (event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                     VALUES ((SELECT event_key FROM usage_event WHERE event_id=?1),
                             'input','token','billed','usage.input',1000,0)",
                    [id],
                )
                .map_err(|error| error.to_string())?;
            }
            Ok(((), true))
        })
        .unwrap();
}

fn sweep_day_report(state: &SharedState) -> serde_json::Value {
    let report = crate::ops::dispatch(
        state,
        crate::ops::OP_MULTIPLIER_REPORT,
        json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
    )
    .unwrap();
    assert_eq!(report["series"].as_array().unwrap().len(), 1);
    report["series"][0].clone()
}

#[test]
fn v2_maintenance_sweep_does_not_make_provider_day_ineligible() {
    use crate::refresher::opencode_v2_source::tests::consumed_sweep_fixture;

    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    seed_sweep_plan_calls(&state);
    let (_store, source) = consumed_sweep_fixture(&state, 500_000, DAY_START - 120_000);

    let deadline = DAY_START + MULTIPLIER_SOURCE_WAIT_MS;
    let stop = AtomicBool::new(false);
    let mut stage = MultiplierStage::new(Some(fusiform));
    // Finish the seed's overlap check before testing a maintenance-only pass.
    let previous_sweep_start = DAY_START + 60_000;
    source.require_full_pass();
    for _ in 0..10 {
        assert_eq!(
            source
                .drain(&state, previous_sweep_start, &stop)
                .unwrap()
                .recorded,
            0
        );
        if source.full_pass_reached_high_water() {
            break;
        }
    }
    assert!(source.full_pass_reached_high_water());
    let page = source.drain(&state, deadline, &stop).unwrap();
    assert_eq!(page.recorded, 0);
    assert!(!source.full_pass_reached_high_water());
    assert_eq!(
        page.multiplier_covered_through_ms,
        Some(previous_sweep_start)
    );
    stage.tick(&state, false, deadline);
    let row = sweep_day_report(&state);
    assert_eq!(row["api_nanos"], 400_000_000);
    assert!(row["eligibility_reasons"]
        .as_array()
        .unwrap()
        .iter()
        .all(|reason| reason == "source_backlog"));
    assert_eq!(
        (
            &row["routing_eligible"],
            &row["source_backlog"],
            &row["eligibility_reasons"],
        ),
        (&json!(true), &json!([]), &json!([])),
        "an unfinished maintenance sweep must not block an otherwise eligible day"
    );
}

#[test]
fn multiplier_cutoff_waits_for_in_place_completion_in_unscanned_window() {
    sweep_day_with_in_place_completion(false);
}

#[test]
fn v2_cutoff_publishes_when_a_row_lands_before_each_full_snapshot() {
    use crate::refresher::harness_drain::HarnessSource;
    use crate::refresher::opencode_v2_source::tests::consumed_sweep_fixture;

    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    seed_sweep_plan_calls(&state);
    let (store, source) = consumed_sweep_fixture(&state, 500_000, DAY_START - 120_000);
    let db = rusqlite::Connection::open(store.path().join("opencode.db")).unwrap();
    let stop = AtomicBool::new(false);
    let mut stage = MultiplierStage::new(Some(fusiform));
    let deadline = DAY_START + MULTIPLIER_SOURCE_WAIT_MS;
    // As in the eligibility control: a sweep starts on the first minute
    // after the interval end.
    source.require_full_pass();
    for minute in 1..=130 {
        let tick = DAY_START + minute * 60_000;
        source.drain_fast(&state, tick, &stop).unwrap();
        // The scheduler reads the fast lane and drains maintenance on
        // different ticks, and OpenCode finishes a call in between.
        let data = json!({"type":"assistant", "agent":"build", "finish":"stop",
            "model":{"providerID":"openai", "id":"m"}, "tokens":{"input":1000},
            "time":{"created":tick - 1_000, "completed":tick}});
        db.execute(
            "INSERT INTO session_message VALUES (?1,'session','assistant',?2,?3,?3,?4)",
            params![format!("late-{minute}"), 1_000_000 + minute, tick, data.to_string()],
        )
        .unwrap();
        source.drain(&state, tick, &stop).unwrap();
        stage.tick(&state, false, tick);
        let report = crate::ops::dispatch(
            &state,
            crate::ops::OP_MULTIPLIER_REPORT,
            json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
        )
        .unwrap();
        let row = &report["series"][0];
        if row["routing_eligible"] == json!(true) {
            assert_eq!(row["source_backlog"], json!([]));
            assert_eq!(row["api_nanos"], 400_000_000);
            assert!(tick < deadline, "eligible only at minute {minute}");
            eprintln!("a row before each full snapshot: the day was eligible at minute {minute}");
            return;
        }
    }
    panic!("the provider-day was still ineligible 130 minutes after the interval end");
}

#[test]
fn v2_day_becomes_eligible_while_calls_stream_at_every_full_tick() {
    use crate::refresher::harness_drain::HarnessSource;
    use crate::refresher::opencode_v2_source::tests::consumed_sweep_fixture;

    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    seed_sweep_plan_calls(&state);
    let (store, source) = consumed_sweep_fixture(&state, 500_000, DAY_START - 120_000);
    let db = rusqlite::Connection::open(store.path().join("opencode.db")).unwrap();
    let stop = AtomicBool::new(false);
    let mut stage = MultiplierStage::new(Some(fusiform));
    let deadline = DAY_START + MULTIPLIER_SOURCE_WAIT_MS;
    let mut last_cutoff = None;
    let mut last_row = json!(null);

    source.require_full_pass();
    for minute in 1..=130 {
        let tick = DAY_START + minute * 60_000;
        source.drain_fast(&state, tick, &stop).unwrap();
        if minute > 1 {
            let completed = json!({"type":"assistant", "agent":"build", "finish":"stop",
                "model":{"providerID":"openai", "id":"m"}, "tokens":{"input":1000},
                "time":{"created":tick - 61_000, "completed":tick}});
            assert_eq!(
                db.execute(
                    "UPDATE session_message SET time_updated=?1,data=?2 WHERE id=?3",
                    params![tick, completed.to_string(), format!("stream-{}", minute - 1)],
                )
                .unwrap(),
                1
            );
        }
        let created = tick - 1_000;
        let open = json!({"type":"assistant", "agent":"build",
            "model":{"providerID":"openai", "id":"m"}, "time":{"created":created}});
        db.execute(
            "INSERT INTO session_message VALUES (?1,'session','assistant',?2,?3,?4,?5)",
            params![format!("stream-{minute}"), 1_000_000 + minute, created, tick, open.to_string()],
        )
        .unwrap();

        let page = source.drain(&state, tick, &stop).unwrap();
        last_cutoff = page.multiplier_covered_through_ms;
        stage.tick(&state, false, tick);
        let report = crate::ops::dispatch(
            &state,
            crate::ops::OP_MULTIPLIER_REPORT,
            json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
        )
        .unwrap();
        last_row = report["series"][0].clone();
        if last_row["routing_eligible"] == json!(true) {
            assert_eq!(last_row["source_backlog"], json!([]));
            assert_eq!(last_row["api_nanos"], 400_000_000);
            assert!(last_cutoff.is_some_and(|cutoff| (DAY_START..created).contains(&cutoff)));
            assert!(tick < deadline, "eligible only at minute {minute}");
            return;
        }
    }
    panic!(
        "provider-day still ineligible at minute 130: cutoff {last_cutoff:?}, backlog {}",
        last_row["source_backlog"]
    );
}

#[test]
#[ignore = "synthetic provider-day hold measurement, run explicitly"]
fn v2_maintenance_sweep_measures_provider_day_hold_with_appends() {
    sweep_day_with_in_place_completion(true);
}

#[test]
fn v2_day_waits_for_a_call_open_across_the_interval_end() {
    use crate::refresher::harness_drain::HarnessSource;
    use crate::refresher::opencode_v2_source::tests::consumed_sweep_fixture;

    for completed_before_end in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let state = Arc::new(state::leased_test_state(&directory));
        publish_desired(&state, &directory);
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        seed_sweep_plan_calls(&state);
        let (store, source) = consumed_sweep_fixture(&state, 5, DAY_START);
        let db = rusqlite::Connection::open(store.path().join("opencode.db")).unwrap();
        let stop = AtomicBool::new(false);
        let mut stage = MultiplierStage::new(Some(fusiform));
        let started = DAY_START - 180_000;
        let first_tail = DAY_START + 120_000;
        let completed = if completed_before_end {
            DAY_START - 60_000
        } else {
            DAY_START + 180_000
        };
        let mut data = json!({"type":"assistant", "agent":"build", "finish":"stop",
            "model":{"providerID":"openai", "id":"m"}, "tokens":{"input":1000},
            "time":{"created":started}});
        if completed_before_end {
            data["time"]["completed"] = json!(completed);
        }
        // The row is first visible after the +1 minute sweep has committed.
        db.execute(
            "INSERT INTO session_message VALUES ('across-end','session','assistant',100,?1,?2,?3)",
            params![started, if completed_before_end { completed } else { first_tail }, data.to_string()],
        )
        .unwrap();
        source.drain_fast(&state, first_tail, &stop).unwrap();
        if !completed_before_end {
            stage.tick(&state, false, first_tail);
            assert!(
                !observation_days(&state).contains(&DAY.to_string()),
                "the provider-day opened while its in-day call was still streaming"
            );
            data["time"]["completed"] = json!(completed);
            db.execute(
                "UPDATE session_message SET time_updated=?1,data=?2 WHERE id='across-end'",
                params![completed, data.to_string()],
            )
            .unwrap();
            source.drain_fast(&state, completed, &stop).unwrap();
        }

        // A user-store call does not carry a plan account. Give the fixture
        // equivalent plan usage only after the actual source event is read.
        state
            .ordered_write(|tx| {
                assert_eq!(
                    tx.execute(
                        "INSERT INTO usage_event
                            (event_id,producer,producer_lineage,producer_ref,occurred_at_ms,
                             recorded_at_ms,provider,model,charge_basis,account_ref)
                         SELECT 'priced-across-end','opencode','fixture','priced-across-end',
                                occurred_at_ms,recorded_at_ms,provider,model,'subscription_included','acct'
                         FROM usage_event WHERE producer_ref='across-end' AND occurred_at_ms=?1",
                        [started],
                    )
                    .map_err(|error| error.to_string())?,
                    1
                );
                assert_eq!(
                    tx.execute(
                        "INSERT INTO measurement
                            (event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                         SELECT priced.event_key,role,unit,kind,source,quantity_units,quantity_exponent
                         FROM measurement JOIN usage_event actual USING (event_key)
                         JOIN usage_event priced ON priced.event_id='priced-across-end'
                         WHERE actual.producer_ref='across-end' AND role='input'",
                        [],
                    )
                    .map_err(|error| error.to_string())?,
                    1
                );
                Ok(((), true))
            })
            .unwrap();
        stage.tick(&state, false, completed.max(first_tail));
        let row = sweep_day_report(&state);
        assert_eq!(row["routing_eligible"], json!(true));
        assert_eq!(row["source_backlog"], json!([]));
        assert_eq!(row["api_nanos"], 410_000_000);
    }
}

#[test]
fn v2_day_waits_for_a_tracked_call_to_finish_after_front_prune() {
    use crate::refresher::harness_drain::HarnessSource;
    use crate::refresher::opencode_v2_source::{
        set_page_limits_for_tests, tests::consumed_sweep_fixture,
    };

    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    seed_sweep_plan_calls(&state);
    let (store, source) = consumed_sweep_fixture(&state, 5, DAY_START);
    let db = rusqlite::Connection::open(store.path().join("opencode.db")).unwrap();
    let stop = AtomicBool::new(false);
    let mut stage = MultiplierStage::new(Some(fusiform));
    let started = DAY_START - 180_000;
    let sweep_start = DAY_START + 120_000;
    let mut open = json!({"type":"assistant", "agent":"build", "finish":"stop",
        "model":{"providerID":"openai", "id":"m"}, "tokens":{"input":1000},
        "time":{"created":started}});
    db.execute_batch(
        "INSERT INTO session_v2 VALUES ('oldest','/old','/old');
         UPDATE session_message SET session_id='oldest' WHERE rowid=1;",
    )
    .unwrap();
    db.execute(
        "INSERT INTO session_message VALUES ('during-prune','session','assistant',100,?1,?2,?3)",
        params![started, sweep_start, open.to_string()],
    )
    .unwrap();
    db.execute(
        "INSERT INTO session_message VALUES ('later-1','session','user',101,?1,?1,'{}'),
                                            ('later-2','session','user',102,?1,?1,'{}')",
        [sweep_start + 1],
    )
    .unwrap();

    source.require_full_pass();
    set_page_limits_for_tests(Some((1, 1)));
    for _ in 0..10 {
        assert!(source.drain(&state, sweep_start + 2, &stop).unwrap().full);
        if source.sweep_probe().open == 1 {
            break;
        }
    }
    let before = source.sweep_probe();
    assert!(
        before.in_sweep,
        "the first open row must be read on a partial page"
    );
    assert_eq!(before.open, 1);
    stage.tick(&state, false, sweep_start + 2);
    assert!(current_day_observations(&state).is_empty());

    db.execute_batch(
        "DELETE FROM session_message WHERE session_id='oldest';
         DELETE FROM session_v2 WHERE id='oldest';",
    )
    .unwrap();
    source.drain_fast(&state, sweep_start + 3, &stop).unwrap();
    assert_eq!(
        source.sweep_probe().open,
        1,
        "a fast poll cannot decide file lineage"
    );
    assert!(source.drain(&state, sweep_start + 4, &stop).unwrap().full);
    assert_eq!(source.sweep_probe().open, 1, "the full sweep kept its open call");
    for _ in 0..20 {
        if source.full_pass_reached_high_water() {
            break;
        }
        assert!(source.drain(&state, sweep_start + 5, &stop).unwrap().full);
    }
    assert!(source.full_pass_reached_high_water());
    source.drain_fast(&state, sweep_start + 6, &stop).unwrap();

    let completed = sweep_start + 7;
    open["time"]["completed"] = json!(completed);
    db.execute(
        "UPDATE session_message SET time_updated=?1,data=?2 WHERE id='during-prune'",
        params![completed, open.to_string()],
    )
    .unwrap();
    stage.tick(&state, false, completed);
    assert!(
        current_day_observations(&state).is_empty(),
        "the in-day call is not read yet"
    );
    source.drain_fast(&state, completed, &stop).unwrap();
    set_page_limits_for_tests(None);
    let calls = state
        .with_conn(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM usage_event
                 WHERE producer_ref='during-prune' AND occurred_at_ms=?1",
                [started],
                |row| row.get::<_, i64>(0),
            )
            .map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(calls, 1);
    stage.tick(&state, false, completed);
    assert_eq!(sweep_day_report(&state)["routing_eligible"], json!(true));
}

fn sweep_day_with_in_place_completion(append_each_drain: bool) {
    use crate::refresher::harness_drain::HarnessSource;
    use crate::refresher::opencode_thalamus_source::OpenCodeThalamusSource;

    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    seed_sweep_plan_calls(&state);

    let home = std::fs::canonicalize(directory.path()).unwrap();
    let roots = home.join("cortexkit/thalamus-harness/opencode-sessions");
    let folder = roots.join("session");
    std::fs::create_dir_all(&folder).unwrap();
    let declare = |status, done_at_ms| {
        std::fs::write(
            roots.join("roots.json"),
            json!({"version": 1, "roots": [{"path": folder, "session_ref": "session",
                "owner_principal": "owner", "state": status, "done_at_ms": done_at_ms}]})
            .to_string(),
        )
        .unwrap();
    };
    declare("active", None);
    let db = rusqlite::Connection::open(folder.join("opencode.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE session_v2(id TEXT PRIMARY KEY,directory TEXT,path TEXT);
         CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
             type TEXT NOT NULL,seq INTEGER NOT NULL,time_created INTEGER NOT NULL,
             time_updated INTEGER NOT NULL,data TEXT NOT NULL);",
    )
    .unwrap();
    let created = DAY_START - 3 * 3_600_000;
    db.execute(
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<500000)
         INSERT INTO session_message SELECT 'user-'||x,'session','user',x,?1,?1,'{}' FROM n",
        [created],
    )
    .unwrap();
    let source = OpenCodeThalamusSource::from_data_home(home);
    let stop = AtomicBool::new(false);
    let drain = |tick| assert_eq!(source.drain_for_health(&state, tick, &stop).unwrap(), None);
    let runtime = || {
        state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT pending_unknown,multiplier_covered_through_ms FROM source_runtime
             WHERE source_key='opencode-thalamus'",
                    [],
                    |row| Ok((row.get::<_, bool>(0)?, row.get::<_, Option<i64>>(1)?)),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap()
    };
    let settled = DAY_START - 60_000;
    // The cold seed takes tight windows. Keep its clock fixed so no new sweep
    // starts before the rewrite, even after the seed reaches the high water.
    for _ in 0..500 {
        drain(DAY_START - 3_600_000);
    }
    let floor = state
        .with_conn(|conn| {
            conn.query_row(
        "SELECT open_row_floor FROM declared_store_cursor WHERE source_key='opencode-thalamus'",
        [], |row| row.get::<_, Option<i64>>(0),
    ).map_err(|error| error.to_string())
        })
        .unwrap();
    assert_eq!(floor, Some(500_000));

    // Settlement rewrites a history row without changing the rowid high water.
    let step = "user-450000";
    let data = json!({"type":"assistant", "agent":"build", "finish":"stop",
        "model":{"providerID":"openai", "id":"m"}, "tokens":{"input":1000},
        "time":{"created":created, "completed":settled}});
    assert_eq!(
        db.execute(
            "UPDATE session_message SET type='assistant',time_updated=?1,data=?2 WHERE id=?3",
            params![settled, data.to_string(), step],
        )
        .unwrap(),
        1
    );
    state
        .ordered_write(|tx| {
            tx.execute(
                "INSERT INTO thalamus_payer_session VALUES ('opencode','session','owner',0)",
                [],
            )
            .map_err(|error| error.to_string())?;
            tx.execute(
                "INSERT INTO thalamus_payer_record
                (attempt_id,seq,incarnation,harness,session,request_kind,step_ref,
                 recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref)
             VALUES (?1,1,'first','opencode','session','main',?1,?2,
                     'openai','m','subscription_included','vault-login','acct')",
                params![step, settled],
            )
            .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    let recorded = || {
        state.with_conn(|conn| conn.query_row(
        "SELECT COUNT(*) FROM usage_event WHERE producer_ref=?1 AND charge_basis='subscription_included'",
        [step], |row| row.get::<_, i64>(0),
    ).map_err(|error| error.to_string())).unwrap()
    };

    if !append_each_drain {
        declare("done", Some(settled));
    }
    let append = |tick| {
        if append_each_drain {
            db.execute(
                "INSERT INTO session_message VALUES (?1,'session','user',?2,?2,?2,'{}')",
                params![format!("append-{tick}"), tick],
            )
            .unwrap();
        }
    };
    let deadline = DAY_START + MULTIPLIER_SOURCE_WAIT_MS;
    append(deadline);
    drain(deadline);
    assert_eq!(
        recorded(),
        0,
        "the first drain has not read the rewritten call"
    );
    let (pending, cutoff) = runtime();
    assert!(pending);
    let mut stage = MultiplierStage::new(Some(fusiform));
    stage.tick(&state, false, deadline);
    let row = sweep_day_report(&state);
    assert_eq!(
        row["source_backlog"],
        json!(["opencode-thalamus"]),
        "cutoff: {cutoff:?}"
    );
    assert_eq!(row["routing_eligible"], false);
    assert_eq!(row["api_nanos"], 400_000_000);

    for minute in 1..10 {
        let tick = deadline + minute * 60_000;
        append(tick);
        drain(tick);
        let (pending, cutoff) = runtime();
        if !pending {
            assert_eq!(recorded(), 1);
            stage.tick(&state, false, tick);
            let latest = sweep_day_report(&state);
            assert_eq!(latest["source_backlog"], json!([]));
            assert_eq!(latest["routing_eligible"], true);
            assert_eq!(latest["api_nanos"], 410_000_000);
            eprintln!(
                "provider-day (append each drain: {append_each_drain}) held for {minute} minutes after the source wait deadline"
            );
            return;
        }
        assert!(cutoff.is_none_or(|cutoff| cutoff < DAY_START));
    }
    panic!("provider-day still held after ten maintenance drains");
}

#[test]
fn multiplier_declared_tail_reads_rows_added_during_first_sweep() {
    use crate::refresher::harness_drain::HarnessSource;
    use crate::refresher::opencode_thalamus_source::OpenCodeThalamusSource;

    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    seed_sweep_plan_calls(&state);

    let home = std::fs::canonicalize(directory.path()).unwrap();
    let roots = home.join("cortexkit/thalamus-harness/opencode-sessions");
    let folder = roots.join("session");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        roots.join("roots.json"),
        json!({"version": 1, "roots": [{"path": folder, "session_ref": "session",
            "owner_principal": "owner", "state": "active", "done_at_ms": null}]})
        .to_string(),
    )
    .unwrap();
    let db = rusqlite::Connection::open(folder.join("opencode.db")).unwrap();
    db.execute_batch(
        "CREATE TABLE session_v2(id TEXT PRIMARY KEY,directory TEXT,path TEXT);
         CREATE TABLE session_message(id TEXT PRIMARY KEY,session_id TEXT NOT NULL,
             type TEXT NOT NULL,seq INTEGER NOT NULL,time_created INTEGER NOT NULL,
             time_updated INTEGER NOT NULL,data TEXT NOT NULL);",
    )
    .unwrap();
    let created = DAY_START - 3 * 3_600_000;
    db.execute(
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<20000)
         INSERT INTO session_message SELECT 'user-'||x,'session','user',x,?1,?1,'{}' FROM n",
        [created],
    )
    .unwrap();
    let source = OpenCodeThalamusSource::from_data_home(home);
    let stop = AtomicBool::new(false);
    let drain = |tick| assert_eq!(source.drain_for_health(&state, tick, &stop).unwrap(), None);
    let deadline = DAY_START + MULTIPLIER_SOURCE_WAIT_MS;
    drain(deadline);

    // During the first sweep, a finished plan call arrives, followed by more
    // rows than a tail seeded from the top would read back.
    let step = "plan-step";
    let settled = DAY_START - 60_000;
    let data = json!({"type":"assistant", "agent":"build", "finish":"stop",
        "model":{"providerID":"openai", "id":"m"}, "tokens":{"input":1000},
        "time":{"created":DAY_START - 2 * 3_600_000, "completed":settled}});
    db.execute(
        "INSERT INTO session_message VALUES (?1,'session','assistant',20001,?2,?2,?3)",
        params![step, settled, data.to_string()],
    )
    .unwrap();
    db.execute(
        "WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<2500)
         INSERT INTO session_message SELECT 'later-'||x,'session','user',20001+x,?1,?1,'{}' FROM n",
        [deadline],
    )
    .unwrap();
    state
        .ordered_write(|tx| {
            tx.execute(
                "INSERT INTO thalamus_payer_session VALUES ('opencode','session','owner',0)",
                [],
            )
            .map_err(|error| error.to_string())?;
            tx.execute(
                "INSERT INTO thalamus_payer_record
                (attempt_id,seq,incarnation,harness,session,request_kind,step_ref,
                 recorded_at_ms,provider,model,charge_basis,auth_selection,account_ref)
             VALUES (?1,1,'first','opencode','session','main',?1,?2,
                     'openai','m','subscription_included','vault-login','acct')",
                params![step, settled],
            )
            .map_err(|error| error.to_string())?;
            Ok(((), true))
        })
        .unwrap();
    let recorded = || {
        state.with_conn(|conn| conn.query_row(
            "SELECT COUNT(*) FROM usage_event WHERE producer_ref=?1 AND charge_basis='subscription_included'",
            [step], |row| row.get::<_, i64>(0),
        ).map_err(|error| error.to_string())).unwrap()
    };

    let mut stage = MultiplierStage::new(Some(fusiform));
    for minute in 1..30 {
        let tick = deadline + minute * 60_000;
        drain(tick);
        stage.tick(&state, false, tick);
        let row = sweep_day_report(&state);
        if recorded() == 0 {
            assert_eq!(
                (&row["source_backlog"], &row["routing_eligible"]),
                (&json!(["opencode-thalamus"]), &json!(false)),
                "drain {minute}: the day is released before the plan call is read"
            );
            continue;
        }
        if row["routing_eligible"] == json!(true) {
            assert_eq!(row["source_backlog"], json!([]));
            assert_eq!(row["api_nanos"], 410_000_000);
            eprintln!("the provider-day was released on drain {minute}, after the call was read");
            return;
        }
    }
    panic!("the plan call was not read, or its day not released, within 30 drains");
}

#[test]
fn v2_served_plan_rows_keep_independent_eligible_heads_on_recompute() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    add_vault_plan(&state, "fixture:acct2", Some("acct2"), "pro_100");
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    seed_usage_with(&state, false);
    state.ordered_write(|tx| {
        tx.execute("INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider) SELECT provider,'acct2',pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider FROM window_sample", []).map_err(|error| error.to_string())?;
        for (prefix, account) in [("a", "acct"), ("b", "acct2")] {
          for index in 0..40 {
            let id = format!("{prefix}-{index}");
            tx.execute("INSERT INTO usage_event(event_id,producer,producer_lineage,producer_ref,occurred_at_ms,recorded_at_ms,provider,model,charge_basis,account_ref) VALUES (?1,'opencode','lineage',?1,?2,?2,'openai','m','subscription_included',?3)", params![id, DAY_START - (index % 7 + 1) * DAY_MS + ((index / 7) % 4 * 6 + 3) * 3_600_000, account]).map_err(|error| error.to_string())?;
            tx.execute("INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent) VALUES ((SELECT event_key FROM usage_event WHERE event_id=?1),'input','token','billed','usage.input',1000,0)", [id]).map_err(|error| error.to_string())?;
          }
        }
        Ok(((), true))
    }).unwrap();
    let first = recompute(&state, &fusiform, DAY, Some("codex"), NOW).unwrap();
    let second = recompute(&state, &fusiform, DAY, Some("codex"), NOW + 1).unwrap();
    assert_eq!(first["recomputed"].as_array().unwrap().len(), 2);
    for row in second["recomputed"].as_array().unwrap() {
        let old = first["recomputed"]
            .as_array()
            .unwrap()
            .iter()
            .find(|old| old["plan"] == row["plan"])
            .unwrap();
        assert_eq!(row["supersedes"], old["observation_id"]);
    }
    let report = crate::ops::dispatch(
        &state,
        crate::ops::OP_MULTIPLIER_REPORT,
        json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
    )
    .unwrap();
    assert_eq!(report["series"].as_array().unwrap().len(), 2);
    assert_eq!(report["latest"].as_array().unwrap().len(), 2);
    for row in report["series"].as_array().unwrap() {
        assert_eq!(row["api_nanos"], 400_000_000);
        assert_eq!(row["accounts_included_count"], 1);
        assert_eq!(row["routing_eligible"], true);
        assert!(row["eligibility_reasons"].as_array().unwrap().is_empty());
    }
}

#[test]
fn v2_credential_daily_stage_records_and_serves_the_plan_once() {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(state::leased_test_state(&directory));
    publish_desired(&state, &directory);
    add_vault_plan(&state, "apikey:one", None, "pro_20x");
    let fusiform = FakeFusiform::new(false);
    install_catalog(&state, &fusiform);
    state.ordered_write(|tx| {
        tx.execute("DELETE FROM source_runtime", []).map_err(|error| error.to_string())?;
        tx.execute("UPDATE cortexkit_schema_version SET applied_at_unix=0 WHERE namespace='astrocyte' AND version=68", []).map_err(|error| error.to_string())?;
        tx.execute("WITH RECURSIVE minutes(n) AS (VALUES (0) UNION ALL SELECT n+5 FROM minutes WHERE n<10080)
                    INSERT INTO credential_window_sample(provider,credential_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at,model_scope,api_provider)
                    SELECT 'credential-pool','apikey:one','primary',(?1 + n*60000)*1000000,n/240.0,10080,'2024-10-10T00:00:00Z','all','openai' FROM minutes", [DAY_START - 7 * DAY_MS]).map_err(|error| error.to_string())?;
        tx.execute("INSERT INTO usage_event (event_id,producer,producer_lineage,producer_ref,occurred_at_ms,recorded_at_ms,provider,model,charge_basis,resolved_credential)
                    VALUES ('e1','opencode','lineage','e1',?1,?1,'openai','m','subscription_included','apikey:one')", [DAY_START - 2 * DAY_MS]).map_err(|error| error.to_string())?;
        tx.execute("INSERT INTO measurement (event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                    VALUES ((SELECT event_key FROM usage_event WHERE event_id='e1'),'input','token','billed','usage.input',1000,0)", []).map_err(|error| error.to_string())?;
        Ok(((), true))
    }).unwrap();
    MultiplierStage::new(Some(fusiform.clone())).tick(&state, false, NOW);
    assert_eq!(current_day_observations(&state).len(), 1);
    MultiplierStage::new(Some(fusiform)).tick(&state, false, NOW + 60_000);
    assert_eq!(current_day_observations(&state).len(), 1);
    let report = crate::ops::dispatch(
        &state,
        crate::ops::OP_MULTIPLIER_REPORT,
        json!({"from_ms": DAY_START - 1, "to_ms": DAY_START + 1}),
    )
    .unwrap();
    assert_eq!(report["series"].as_array().unwrap().len(), 1);
    let row = &report["series"][0];
    assert_eq!(row["plan"], "openai/pro_20x");
    assert_eq!(row["input_tokens"], 1000);
    assert!(row["api_nanos"].as_i64().unwrap() > 0);
    assert_eq!(row["accounts_included"][0]["credential_ref"], "apikey:one");
    assert!(row["accounts_included"][0].get("account_ref").is_none());
}
