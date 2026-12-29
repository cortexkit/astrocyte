use astrocyte_core::multiplier::fleet::{read_multiplier_hours, MultiplierHoursReply};

fn finish_overlapping_days(stage: &mut MultiplierStage, state: &SharedState, now_ms: i64) -> i64 {
    // The seven overlapping provider-days together cover thirteen UTC days.
    let days = 13;
    for tick in 0..days {
        stage.tick(state, false, now_ms + tick);
    }
    now_ms + days
}

fn equality_local(
    provider: &str,
    fusiform: &Arc<FakeFusiform>,
    cut_ms: Option<i64>,
) -> SharedState {
    let state = direct_state();
    attest(&state);
    seed_usage(&state);
    install_catalog(&state, fusiform);
    state
        .ordered_write(|tx| {
            tx.execute("UPDATE window_sample SET provider=?1", [provider])
                .unwrap();
            if let Some(at) = cut_ms {
                astrocyte_core::vault_plan::append_in_tx(
                    tx,
                    &astrocyte_core::vault_plan::VaultPlan {
                        credential_id: "fixture:acct".into(),
                        provider: Some("openai".into()),
                        account_id: Some("acct".into()),
                        person_id: None,
                        plan_tier: Some("pro_100".into()),
                        plan_key: Some("openai/pro_100".into()),
                        source: "detected".into(),
                        effective_from_ms: at,
                        observed_at_ms: at,
                    },
                )
                .unwrap();
            }
            Ok(((), true))
        })
        .unwrap();
    rate_era_tick(&state, &mut RateBackoff::default()).unwrap();
    state
}

fn read_hours(
    state: &SharedState,
    request: &MultiplierHoursRequest,
    horizon: i64,
) -> MultiplierHoursReply {
    state
        .with_read_op(|tx| read_multiplier_hours(tx, request, horizon).map_err(multiplier_refusal))
        .unwrap()
}

#[test]
fn fleet_multiplier_day_split_writes_the_same_observations_as_the_week_read() {
    const BEHIND: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let fusiform = FakeFusiform::new(false);
    let cut = DAY_START - 2 * DAY_MS + 123;
    let remote = direct_state();
    add_stable_usage(&remote);
    remote.ordered_write(|tx| {
        for (id, account, at) in [("post-cut", "acct", cut + 1), ("other-login", "aaa", DAY_START - DAY_MS)] {
            tx.execute("INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,provider,model,charge_basis,account_ref,runner)
                        VALUES (?1,'opencode',?1,?2,?2,'openai','m','subscription_included',?3,'thalamus')", params![id, at, account]).unwrap();
            tx.execute("INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                        SELECT event_key,'input','token','billed','usage.input',1000,0 FROM usage_event WHERE event_id=?1", [id]).unwrap();
        }
        Ok(((), true))
    }).unwrap();
    install_catalog(&remote, &fusiform);
    rate_era_tick(&remote, &mut RateBackoff::default()).unwrap();

    let daemon = Daemon::start({
        let remote = remote.clone();
        move |target, mut request| {
            let remote = remote.clone();
            async move {
                if request["op"] == "route.open" {
                    return Reply::Invalid;
                }
                if target == "callosum" {
                    return roster(vec![
                        computer(REMOTE, "ready", Value::Null, true, true),
                        computer(BEHIND, "behind", Value::Null, true, true),
                    ]);
                }
                let horizon = if target == "fed:behind:astrocyte" {
                    DAY_START - 1
                } else {
                    DEADLINE
                };
                let params = request["params"].as_object_mut().unwrap();
                params.remove("v");
                params.remove("part");
                let day: MultiplierHoursRequest =
                    serde_json::from_value(request["params"].take()).unwrap();
                assert!(day.interval_end_ms - day.interval_start_ms <= DAY_MS);
                Reply::Result(json!(read_hours(&remote, &day, horizon)))
            }
        }
    });
    let mode = DayMode::Original {
        process_started_at_ms: DAY_START,
    };
    let days = [("codex", Some(cut)), ("second", None)];
    let stop = AtomicBool::new(false);
    let mut fixtures = Vec::new();
    let mut full_replies = Vec::new();
    let mut requests = Vec::new();
    for (provider, cut_ms) in days {
        let day = ProviderDay {
            provider,
            day: DAY,
            interval_start_ms: DAY_START - MULTIPLIER_INTERVAL_MS,
            interval_end_ms: DAY_START,
        };
        let old = equality_local(provider, &fusiform, cut_ms);
        let new = equality_local(provider, &fusiform, cut_ms);
        let prepare = |state| {
            prepare_multiplier_day(
                state,
                |request| read_plan_prices(Some(fusiform.as_ref()), request, |_| {}),
                day,
                DEADLINE,
                mode,
            )
            .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message))
        };
        let old_inputs = prepare(&old);
        let new_inputs = prepare(&new);
        let request = old_inputs.request.clone().unwrap();
        assert_eq!(request.cuts_ms, cut_ms.into_iter().collect::<Vec<_>>());
        assert_eq!(new_inputs.request.as_ref(), Some(&request));
        let ready = read_hours(&remote, &request, DEADLINE);
        let behind = read_hours(&remote, &request, DAY_START - 1);
        assert!(behind.is_pending(DAY_START));
        assert!(ready.slices.iter().all(|slice| {
            slice.start_ms.div_euclid(DAY_MS) == (slice.end_ms - 1).div_euclid(DAY_MS)
        }));
        full_replies.push((
            request.clone(),
            vec![(REMOTE.into(), ready), (BEHIND.into(), behind)],
        ));
        requests.push(request);
        fixtures.push((day, old, old_inputs, new, new_inputs));
    }
    let old_batch = Batch::from_weekly(full_replies);
    let asker = &fixtures[0].3;
    daemon.install(asker);
    let new_batch = Peer::new(asker)
        .unwrap()
        .fetch(asker, requests, &stop, FetchMode::Recompute)
        .unwrap();
    for (day, old, old_inputs, new, new_inputs) in fixtures {
        let request = old_inputs.request.as_ref();
        let (old_replies, old_missing) = old_batch.inputs(request, mode).unwrap();
        let (new_replies, new_missing) = new_batch.inputs(request, mode).unwrap();
        assert_eq!(
            old_replies, new_replies,
            "joined slices for {}",
            day.provider
        );
        assert_eq!(old_missing, [format!("computer:{BEHIND}")]);
        assert_eq!(old_missing, new_missing);
        for (state, inputs, batch) in [
            (&old, old_inputs, &old_batch),
            (&new, new_inputs, &new_batch),
        ] {
            let result = calculate_multiplier_day(state, inputs, DEADLINE, mode, batch)
                .unwrap_or_else(|error| panic!("{}: {}", error.code, error.message));
            assert!(matches!(
                record_multiplier_day(state, day, DEADLINE, mode, result, &stop),
                Ok(DailyOutcome::Recorded(_))
            ));
        }
        let rows = day_heads(&new);
        for row in &rows {
            assert_backlog(row, &format!("computer:{BEHIND}"));
        }
        let api_nanos: i64 = rows
            .iter()
            .map(|row| row["api_nanos"].as_i64().unwrap())
            .sum();
        assert!(
            api_nanos > 10_000_000,
            "remote calls should add API value: {rows:?}"
        );
        assert_eq!(
            all_rows(&new),
            all_rows(&old),
            "written observations for {}",
            day.provider
        );
    }
    assert_eq!(
        share_requests(&daemon).len(),
        16,
        "eight distinct parts per peer"
    );
}

fn share_requests(daemon: &Daemon) -> Vec<MultiplierHoursRequest> {
    daemon
        .requests()
        .into_iter()
        .filter(|(target, _)| target != "callosum")
        .map(|(_, mut request)| {
            let params = request["params"].as_object_mut().unwrap();
            assert_eq!(params.remove("v"), Some(json!(1)));
            assert_eq!(params.remove("part"), Some(json!("multiplier_hours")));
            serde_json::from_value(request["params"].take()).unwrap()
        })
        .collect()
}

fn week(provider: &str, cuts_ms: Vec<i64>) -> MultiplierHoursRequest {
    MultiplierHoursRequest {
        provider: provider.into(),
        interval_start_ms: DAY_START - MULTIPLIER_INTERVAL_MS,
        interval_end_ms: DAY_START,
        snapshot_at_ms: NOW,
        cuts_ms,
    }
}

#[test]
fn fleet_multiplier_cold_recompute_collects_seven_days_in_one_call() {
    let fusiform = FakeFusiform::new(false);
    let remote = direct_state();
    remote
        .ordered_write(|tx| {
            tx.execute("DELETE FROM source_runtime", []).unwrap();
            Ok(((), true))
        })
        .unwrap();
    add_stable_usage(&remote);
    install_catalog(&remote, &fusiform);
    rate_era_tick(&remote, &mut RateBackoff::default()).unwrap();

    let state = direct_state();
    attest(&state);
    seed_usage(&state);
    install_catalog(&state, &fusiform);
    let (daemon, _) = install_peer(&state, RemoteState::Clean, Some(remote));
    recompute(&state, &fusiform, DAY, Some("codex"), NOW).unwrap();
    let parts = share_requests(&daemon);
    assert_eq!(parts.len(), 7);
    assert_eq!(parts.last().unwrap().interval_end_ms, DAY_START);
    let row = head(&state);
    assert_eq!(row["source_backlog"], json!([]));
    assert_eq!(row["api_nanos"], 80_000_000);
}

/// A stage for which only the day before `NOW` is still due.
fn stage_with_one_day_due(fusiform: &Arc<FakeFusiform>) -> MultiplierStage {
    let mut stage = MultiplierStage::new(Some(fusiform.clone()));
    for back in 1..7 {
        let day = multiplier::utc_day(DAY_START - back * DAY_MS).unwrap();
        stage.recorded.insert(("codex".into(), day));
    }
    DAY_CAPTURE_COUNT.with(|count| count.set(0));
    stage
}

fn day_captures() -> usize {
    DAY_CAPTURE_COUNT.with(std::cell::Cell::get)
}

#[test]
fn fleet_multiplier_devices_off_measures_now_and_repairs_a_waiting_day_once() {
    for had_backlog in [false, true] {
        let state = direct_state();
        attest(&state);
        seed_usage(&state);
        // The same login and model also ran outside CortexKit. Measuring
        // locally must not add those tokens to the managed call's value.
        state.ordered_write(|tx| {
            tx.execute("INSERT INTO usage_event(event_id,producer,producer_ref,occurred_at_ms,recorded_at_ms,provider,model,charge_basis,account_ref)
                        VALUES ('outside','opencode','outside',?1,?1,'openai','m','subscription_included','acct')", [DAY_START - 2 * DAY_MS]).unwrap();
            tx.execute("INSERT INTO measurement(event_key,role,unit,kind,source,quantity_units,quantity_exponent)
                        SELECT event_key,'input','token','billed','usage.input',3000,0 FROM usage_event WHERE event_id='outside'", []).unwrap();
            Ok(((), true))
        }).unwrap();
        let fusiform = FakeFusiform::new(false);
        install_catalog(&state, &fusiform);
        let now = if had_backlog { DEADLINE + 1 } else { NOW };
        let old = had_backlog.then(|| {
            let (_daemon, _) = install_peer(&state, RemoteState::Transient, None);
            stage_with_one_day_due(&fusiform).tick(&state, false, DEADLINE);
            let row = head(&state);
            assert_backlog(&row, "computer:discovery");
            row["observation_id"].clone()
        });
        let daemon = Daemon::start(|target, request| async move {
            assert_eq!(target, "callosum");
            assert_eq!(request["op"], "route.open");
            Reply::Unavailable(json!({"state":"disabled", "expected_back":false}))
        });
        daemon.install(&state);
        let mut stage = stage_with_one_day_due(&fusiform);
        stage.tick(&state, false, now);
        assert_eq!(day_captures(), 1, "waiting day: {had_backlog}");
        let local = head(&state);
        assert_eq!(local["source_backlog"], json!([]));
        assert_eq!(local["api_nanos"], 10_000_000);
        if let Some(old) = old {
            assert_eq!(local["supersedes"], old);
        }
        let rows = all_rows(&state);
        stage.tick(&state, false, now + MultiplierStage::FLEET_RETRY_MAX_MS);
        assert_eq!(day_captures(), 1);
        assert_eq!(all_rows(&state), rows);
        recompute(&state, &fusiform, DAY, Some("codex"), now + 1).unwrap();
        let recalculated = head(&state);
        assert_eq!(recalculated["supersedes"], local["observation_id"]);
        assert_eq!(recalculated["source_backlog"], json!([]));
        assert_eq!(recalculated["api_nanos"], local["api_nanos"]);
        assert!(daemon.requests().is_empty());
    }
}

/// The peer's week arrives one day per tick. This computer's own week of calls
/// is of no use before the last one is there.
#[test]
fn fleet_multiplier_reads_a_stable_weeks_own_calls_once() {
    let fusiform = FakeFusiform::new(false);
    let remote = direct_state();
    remote
        .ordered_write(|tx| {
            tx.execute("DELETE FROM source_runtime", []).unwrap();
            Ok(((), true))
        })
        .unwrap();
    add_stable_usage(&remote);
    install_catalog(&remote, &fusiform);
    rate_era_tick(&remote, &mut RateBackoff::default()).unwrap();
    let asker = || {
        let state = direct_state();
        attest(&state);
        seed_usage(&state);
        install_catalog(&state, &fusiform);
        let (daemon, _) = install_peer(&state, RemoteState::Clean, Some(remote.clone()));
        (state, daemon)
    };

    let (state, daemon) = asker();
    let mut stage = stage_with_one_day_due(&fusiform);
    for tick in 1..=6 {
        stage.tick(&state, false, NOW);
        assert_eq!(share_requests(&daemon).len(), tick);
        assert!(all_rows(&state).is_empty());
        assert_eq!(day_captures(), 0, "tick {tick}");
    }
    stage.tick(&state, false, NOW);
    assert_eq!(share_requests(&daemon).len(), 7);
    assert_eq!(day_captures(), 1);
    stage.tick(&state, false, NOW);
    assert_eq!(day_captures(), 1, "a recorded day isn't read again");

    // An explicit recompute captures the day first and asks for all days at
    // once. It must come to the same figures.
    let (reference, _daemon) = asker();
    recompute(&reference, &fusiform, DAY, Some("codex"), NOW).unwrap();
    let (row, expected) = (head(&state), head(&reference));
    assert_eq!(row["api_nanos"], 80_000_000);
    for member in [
        "api_nanos",
        "subscription_nanos",
        "delta_percent",
        "multiplier",
        "fee_multiplier",
        "eligibility_reasons",
        "source_backlog",
    ] {
        assert_eq!(row[member], expected[member], "{member}");
    }
}

/// The plan changes while the last day is being fetched. The days that are there
/// don't break at that moment, so they can't be used for the new capture.
#[test]
fn fleet_multiplier_goes_on_collecting_when_the_capture_needs_other_cuts() {
    let cut = DAY_START - 2 * DAY_MS + 123;
    let fusiform = FakeFusiform::new(false);
    let state = direct_state();
    attest(&state);
    seed_usage(&state);
    install_catalog(&state, &fusiform);
    let daemon = Daemon::start({
        let state = state.clone();
        let first = Arc::new(AtomicBool::new(true));
        move |target, request| {
            let state = state.clone();
            let first = first.clone();
            async move {
                if request["op"] == "route.open" {
                    return Reply::Invalid;
                }
                if target == "callosum" {
                    return roster(vec![computer(REMOTE, "peer", Value::Null, true, true)]);
                }
                if request["params"]["interval_end_ms"] == DAY_START
                    && first.swap(false, Ordering::SeqCst)
                {
                    state
                        .ordered_write(|tx| {
                            astrocyte_core::vault_plan::append_in_tx(
                                tx,
                                &astrocyte_core::vault_plan::VaultPlan {
                                    credential_id: "fixture:acct".into(),
                                    provider: Some("openai".into()),
                                    account_id: Some("acct".into()),
                                    person_id: None,
                                    plan_tier: Some("pro_100".into()),
                                    plan_key: Some("openai/pro_100".into()),
                                    source: "detected".into(),
                                    effective_from_ms: cut,
                                    observed_at_ms: cut,
                                },
                            )
                            .unwrap();
                            Ok(((), true))
                        })
                        .unwrap();
                }
                Reply::Result(json!({"caught_up_at_ms":DAY_START,"slices":[]}))
            }
        }
    });
    daemon.install(&state);
    let mut stage = stage_with_one_day_due(&fusiform);
    for _ in 0..7 {
        stage.tick(&state, false, NOW);
    }
    assert_eq!(share_requests(&daemon).len(), 7);
    assert_eq!(day_captures(), 1);
    assert!(all_rows(&state).is_empty());

    stage.tick(&state, false, NOW);
    let parts = share_requests(&daemon);
    assert_eq!(
        parts.len(),
        8,
        "only the day with the cut is asked for again"
    );
    assert_eq!(parts[7].cuts_ms, [cut]);
    assert_eq!(day_captures(), 2);
    assert!(!all_rows(&state).is_empty());
}

#[test]
fn fleet_multiplier_deduplicates_days_but_not_different_cuts() {
    let state = direct_state();
    attest(&state);
    let (daemon, _) = install_peer(&state, RemoteState::Clean, None);
    let peer = Peer::new(&state).unwrap();
    let stop = AtomicBool::new(false);
    let mut memo = Memo::default();
    let requests: Vec<_> = (0..6)
        .map(|p| week(&format!("quota-{p}"), vec![]))
        .collect();
    for tick in 0..7 {
        let batch = peer
            .fetch(&state, requests.clone(), &stop, FetchMode::Tick(&mut memo))
            .unwrap();
        assert_eq!(share_requests(&daemon).len(), tick + 1);
        for request in &requests {
            match batch.inputs(Some(request), DayMode::SourceRepair) {
                Ok((replies, missing)) => {
                    assert_eq!(tick, 6);
                    assert_eq!(replies.len(), 1);
                    assert!(missing.is_empty());
                }
                Err(error) => {
                    assert!(tick < 6);
                    assert_eq!(error.code, "fleet_days_collecting");
                }
            }
        }
    }
    let plain = share_requests(&daemon);
    assert!(plain.iter().all(|day| day.provider == "quota-0"));
    assert_eq!(
        plain
            .iter()
            .map(|day| day.interval_start_ms)
            .collect::<Vec<_>>(),
        (1..=7)
            .rev()
            .map(|days| DAY_START - days * DAY_MS)
            .collect::<Vec<_>>()
    );
    assert!(plain
        .iter()
        .all(|day| day.interval_end_ms - day.interval_start_ms == DAY_MS));

    let mut distinct = requests;
    let cut = DAY_START - 3 * DAY_MS + 123;
    distinct[1].cuts_ms = vec![cut];
    let batch = peer
        .fetch(&state, distinct.clone(), &stop, FetchMode::Tick(&mut memo))
        .unwrap();
    let with_cut = share_requests(&daemon);
    assert_eq!(with_cut.len(), 8);
    assert_eq!(with_cut[7].provider, "quota-1");
    assert_eq!(with_cut[7].interval_start_ms, DAY_START - 3 * DAY_MS);
    assert_eq!(with_cut[7].cuts_ms, [cut]);
    let (first, _) = batch
        .inputs(Some(&distinct[0]), DayMode::SourceRepair)
        .unwrap();
    let (shared, _) = batch
        .inputs(Some(&distinct[2]), DayMode::SourceRepair)
        .unwrap();
    assert!(std::ptr::eq(first, shared));
}

#[test]
fn fleet_multiplier_memo_reuses_final_days_and_reasks_pending_and_expired_days() {
    let started = Instant::now();
    let state = direct_state();
    attest(&state);
    let (daemon, status) = install_peer(&state, RemoteState::Clean, None);
    let peer = Peer::new(&state).unwrap();
    let stop = AtomicBool::new(false);
    let mut memo = Memo::default();
    let request = week("codex", vec![]);
    for _ in 0..6 {
        peer.fetch(
            &state,
            vec![request.clone()],
            &stop,
            FetchMode::Tick(&mut memo),
        )
        .unwrap();
    }
    *status.lock().unwrap() = RemoteState::Pending;
    let pending = peer
        .fetch(
            &state,
            vec![request.clone()],
            &stop,
            FetchMode::Tick(&mut memo),
        )
        .unwrap();
    let Err(error) = pending.inputs(Some(&request), DayMode::SourceRepair) else {
        panic!("a pending last part must not contribute any slices");
    };
    assert_eq!(error.code, "source_reads_pending");
    assert!(error.message.contains(&format!("computer:{REMOTE}")));
    *status.lock().unwrap() = RemoteState::Clean;
    let complete = peer
        .fetch(
            &state,
            vec![request.clone()],
            &stop,
            FetchMode::Tick(&mut memo),
        )
        .unwrap();
    assert_eq!(
        complete
            .inputs(Some(&request), DayMode::SourceRepair)
            .unwrap()
            .0
            .len(),
        1
    );

    let mut next = request.clone();
    next.interval_start_ms += DAY_MS;
    next.interval_end_ms += DAY_MS;
    next.snapshot_at_ms += DAY_MS;
    let batch = peer
        .fetch(
            &state,
            vec![next.clone()],
            &stop,
            FetchMode::Tick(&mut memo),
        )
        .unwrap();
    assert_eq!(
        batch
            .inputs(Some(&next), DayMode::SourceRepair)
            .unwrap()
            .0
            .len(),
        1
    );
    let parts = share_requests(&daemon);
    assert_eq!(parts.len(), 9);
    assert_eq!(parts[6], parts[7]);
    assert_eq!(parts[8].interval_start_ms, DAY_START);

    memo.expire(started + Duration::from_secs(14 * 60));
    peer.fetch(
        &state,
        vec![next.clone()],
        &stop,
        FetchMode::Tick(&mut memo),
    )
    .unwrap();
    assert_eq!(share_requests(&daemon).len(), 9);
    memo.expire(Instant::now() + Duration::from_secs(15 * 60));
    peer.fetch(
        &state,
        vec![next.clone()],
        &stop,
        FetchMode::Tick(&mut memo),
    )
    .unwrap();
    let parts = share_requests(&daemon);
    assert_eq!(parts.len(), 10);
    assert_eq!(parts[9].interval_start_ms, next.interval_start_ms);
}
