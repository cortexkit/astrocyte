use super::{
    allowance_vectors::{seed, AT, KEY, NOW},
    *,
};

mod deadline;
mod fixture;
mod parity;
mod rejected;

const DAY: i64 = 86_400_000;
const NOVEMBER: i64 = 1_730_419_200_000;
const DECEMBER: i64 = NOVEMBER + 30 * DAY;
const JANUARY: i64 = DECEMBER + 31 * DAY;
const FEBRUARY: i64 = JANUARY + 31 * DAY;

fn params() -> Value {
    json!({
        "computers":"fleet", "timezone":"UTC", "grain":"day", "split":"model",
        "current":{"from_ms":AT,"to_ms":AT+1,"compare_to_ms":AT+1},
        "previous":{"from_ms":NOVEMBER+1,"to_ms":NOVEMBER+2,"compare_to_ms":NOVEMBER+1},
        "compare_grain":"hour", "lists":["provider","alfonso"],
    })
}

fn read(state: &SharedState, input: Value) -> ops::OpResult {
    ops::dispatch_with_clock(state, ops::OP_OVERVIEW, input, || NOW)
}

fn remote_entry(reply: &Value) -> &Value {
    &reply["computers"][1]
}

fn seed_plan(state: &SharedState) {
    seed(state, true);
    state.reconcile_budget_in_utc_for_test(NOW);
    state
        .with_conn(|conn| {
            for month in ["2024-11", "2025-01"] {
                conn.execute(
                    "INSERT OR IGNORE INTO vault_allowance_history VALUES(?1,?2,'0.01','usd',?3)",
                    (KEY, month, AT),
                )
                .unwrap();
                for key in 0..64 {
                    conn.execute(
                        "INSERT INTO vault_allowance_history VALUES(?1,?2,'0.01','usd',?3)",
                        (format!("apikey:anthropic:zz-{key:02}"), month, AT),
                    )
                    .unwrap();
                }
            }
            Ok(())
        })
        .unwrap();
}

fn peer_roster() -> Reply {
    roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)])
}

struct ReadCount {
    state: SharedState,
    reads: Arc<AtomicUsize>,
}

impl ReadCount {
    fn watch(state: &SharedState) -> Self {
        let reads = Arc::new(AtomicUsize::new(0));
        Self::arm(state, reads.clone());
        Self {
            state: state.clone(),
            reads,
        }
    }

    fn arm(state: &SharedState, reads: Arc<AtomicUsize>) {
        let next = state.clone();
        state.pause_next_read_for_test(move |conn| {
            if !conn.is_autocommit() {
                reads.fetch_add(1, Ordering::SeqCst);
            }
            Self::arm(&next, reads);
        });
    }

    fn get(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

impl Drop for ReadCount {
    fn drop(&mut self) {
        // Release the state reference held by the pending read hook.
        self.state.pause_next_read_for_test(|_| {});
    }
}

#[test]
fn overview_fleet_uses_one_clock_and_report_snapshot_after_the_usage_round() {
    let local = state(LOCAL);
    let peer = state(OWNER);
    seed_plan(&local);
    seed(&peer, false);
    let local_tx = ReadCount::watch(&local);
    let peer_tx = ReadCount::watch(&peer);
    let seen_local_tx = local_tx.reads.clone();
    let asking_state = local.clone();
    let daemon = Daemon::start(move |target, request| {
        let peer = peer.clone();
        let seen_local_tx = seen_local_tx.clone();
        let asking_state = asking_state.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                assert_eq!(seen_local_tx.load(Ordering::SeqCst), 0);
                return peer_roster();
            }
            // The local allowance snapshot must be closed before any peer call.
            assert_eq!(seen_local_tx.load(Ordering::SeqCst), 1);
            tokio::task::spawn_blocking(move || {
                asking_state
                    .with_conn(|conn| {
                        assert!(conn.is_autocommit());
                        Ok(())
                    })
                    .unwrap();
                dispatch_share_read(&peer, request["params"].clone())
            })
            .await
            .unwrap()
            .into()
        }
    });
    daemon.install(&local);

    let clock_reads = std::cell::Cell::new(0);
    let reply = ops::dispatch_with_clock(&local, ops::OP_OVERVIEW, params(), || {
        clock_reads.set(clock_reads.get() + 1);
        NOW
    })
    .unwrap();
    assert_eq!(clock_reads.get(), 1);
    assert_eq!(local_tx.get(), 2);
    assert_eq!(peer_tx.get(), 5);

    let requests = daemon.requests();
    assert_eq!(requests.len(), 6);
    assert_eq!(requests[0].0, "callosum");
    assert_eq!(requests[0].1["method"], "callosum.remote_providers_read");
    let mut keys = std::collections::BTreeMap::<i64, std::collections::BTreeSet<&str>>::new();
    let mut batches = std::collections::BTreeMap::<i64, Vec<usize>>::new();
    for (target, call) in &requests[1..5] {
        assert_eq!(target, "fed:owner:astrocyte");
        assert_eq!(call["method"], ops::OP_SHARE_READ);
        let part = &call["params"];
        assert_eq!(part["part"], "allowance_usage");
        assert_eq!(part["time_zone"], "UTC");
        assert_eq!(part["origin"], "cortexkit");
        let month = part["from_ms"].as_i64().unwrap();
        let end = match month {
            NOVEMBER => DECEMBER,
            JANUARY => FEBRUARY,
            _ => panic!("unexpected allowance month {month}"),
        };
        assert_eq!(part["to_ms"], end);
        let batch = part["keys"].as_array().unwrap();
        batches.entry(month).or_default().push(batch.len());
        for key in batch {
            assert_eq!(key["unit"], "usd");
            assert!(keys
                .entry(month)
                .or_default()
                .insert(key["credential"].as_str().unwrap()));
        }
    }
    let expected_keys: std::collections::BTreeSet<_> = std::iter::once(KEY.to_owned())
        .chain((0..64).map(|key| format!("apikey:anthropic:zz-{key:02}")))
        .collect();
    for month in [NOVEMBER, JANUARY] {
        batches.get_mut(&month).unwrap().sort_unstable();
        assert_eq!(batches[&month], [1, 64]);
        assert_eq!(
            keys[&month]
                .iter()
                .map(|key| (*key).to_owned())
                .collect::<std::collections::BTreeSet<_>>(),
            expected_keys
        );
    }
    let share = &requests[5].1["params"];
    assert_eq!(share["part"], "overview");
    assert_eq!(share["now_ms"], NOW);
    assert_eq!(share["where"]["origin"], json!(["cortexkit"]));
    assert!(share.get("computers").is_none());
    assert!(share["allowance"].is_object());
    assert_eq!(reply["first_recorded_ms"], AT);
    assert_eq!(reply["current"]["totals"][0]["total_nanos"], 2_000_000);
    assert_eq!(reply["current"]["rows"][0]["events_total"], 2);
    assert_eq!(reply["lists"]["provider"]["rows"][0]["events_total"], 2);
    assert_eq!(reply["lists"]["alfonso"]["rows"][0]["events_total"], 2);
    assert_eq!(reply["compare"]["rows"], json!([]));
    let date = ops::dispatch(&local, ops::OP_FIRST_RECORDED, json!({"computers":"this"})).unwrap();
    assert_eq!(date["first_recorded_ms"], reply["first_recorded_ms"]);
    assert_eq!(
        remote_entry(&reply),
        &json!({"computer":OWNER,"name":"Peer","included":true})
    );
}

fn record_synced_usage(local: &SharedState) {
    let written_at_ms = JANUARY + 14 * DAY;
    let totals = json!({
        "v":1, "computer":OWNER, "written_at_ms":written_at_ms, "time_zone":"UTC",
        "day_start_ms":written_at_ms, "month_start_ms":JANUARY, "managed_usage":true,
        "limits_fingerprint":"a".repeat(64), "scopes":[{"scope":"overall"}],
        "allowance_usage":{(KEY):{"unit":"usd", "days":[[14,"8000000"]]}}
    });
    assert!(local
        .receive_fleet_totals(
            &OWNER.parse().unwrap(),
            &serde_json::to_vec(&totals).unwrap(),
            NOW,
        )
        .unwrap());
}

#[test]
fn overview_fleet_keeps_complete_usage_but_discards_partial_or_invalid_usage() {
    // A failed share excludes the peer from every chart and breakdown. Its live
    // usage can still affect a local call's discount if it answered each query.
    for (usage_failure, reason, paid) in [
        (None, "error", 1_000_000),
        (Some("partial"), "busy", 4_000_000),
        (Some("invalid"), "error", 4_000_000),
    ] {
        let local = state(LOCAL);
        let peer = state(OWNER);
        seed_plan(&local);
        record_synced_usage(&local);
        seed(&peer, false);
        peer.with_conn(|conn| {
            conn.execute_batch("INSERT INTO usage_event(event_id,producer,producer_ref,charge_basis,occurred_at_ms,recorded_at_ms)
                VALUES ('early','fixture','early','unknown',-100,1)").unwrap();
            Ok(())
        }).unwrap();
        let daemon = Daemon::start(move |target, request| {
            let peer = peer.clone();
            async move {
                if open(&request) {
                    return Reply::Invalid;
                }
                if target == "callosum" {
                    return peer_roster();
                }
                let part = &request["params"];
                match part["part"].as_str().unwrap() {
                    "allowance_usage" => {
                        if part["from_ms"] == JANUARY && part["keys"].as_array().unwrap().len() == 1
                        {
                            match usage_failure {
                                Some("partial") => return Reply::Refusal("fed_busy", "busy"),
                                Some("invalid") => {
                                    return Reply::Result(
                                        json!({"unexpected-key": [["2025-01-15", "1"]]}),
                                    )
                                }
                                _ => {}
                            }
                        }
                        let reply = fixture::serve(peer, part.clone()).await;
                        if part["from_ms"] == JANUARY
                            && part["keys"].as_array().unwrap().len() == 64
                        {
                            assert_eq!(reply[KEY], json!([["2025-01-15", "6000000"]]));
                        }
                        Reply::Result(reply)
                    }
                    "overview" => {
                        let reply = tokio::task::spawn_blocking(move || {
                            dispatch_share_read(&peer, request["params"].clone())
                        })
                        .await
                        .unwrap()
                        .unwrap();
                        let mut part = fixture::unpack(&reply);
                        part.now_ms = NOW - 1;
                        Reply::Result(fixture::pack(&part))
                    }
                    "report" => Reply::Refusal("internal", "store is busy"),
                    other => panic!("unexpected share {other}"),
                }
            }
        });
        daemon.install(&local);
        let reply = read(&local, params()).unwrap();
        let entries = reply["computers"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["computer"], LOCAL);
        assert_eq!(
            remote_entry(&reply),
            &json!({"computer":OWNER,"name":"Peer","included":false,"reason":reason})
        );
        assert_eq!(reply["first_recorded_ms"], AT);
        for rows in [
            &reply["current"]["rows"],
            &reply["lists"]["provider"]["rows"],
            &reply["lists"]["alfonso"]["rows"],
        ] {
            assert_eq!(rows.as_array().unwrap().len(), 1);
            assert_eq!(rows[0]["events_total"], 1);
            assert_eq!(rows[0]["total_nanos"], paid);
        }
        assert_eq!(reply["compare"]["rows"], json!([]));
        let calls = daemon.requests();
        // The rejected batch arrived after the peer had already returned
        // nonzero live usage for the same month.
        let january_batches: Vec<_> = calls
            .iter()
            .filter_map(|(_, call)| {
                let part = &call["params"];
                (part["part"] == "allowance_usage" && part["from_ms"] == JANUARY)
                    .then(|| part["keys"].as_array().unwrap().len())
            })
            .collect();
        assert_eq!(january_batches, [64, 1]);
        assert_eq!(
            calls
                .iter()
                .filter(|(_, req)| req["params"]["part"] == "overview")
                .count(),
            usize::from(usage_failure.is_none())
        );
        if usage_failure.is_none() {
            let control = ops::dispatch_with_clock(
                &local,
                ops::OP_REPORT,
                json!({
                    "computers":"fleet", "grouping":["model"], "grain":"day", "timezone":"UTC",
                    "from_ms":AT, "to_ms":AT+1,
                }),
                || NOW,
            )
            .unwrap();
            assert_eq!(control["rows"][0]["total_nanos"], paid);
            assert_eq!(
                control["totals"][0]["total_nanos"],
                reply["current"]["totals"][0]["total_nanos"]
            );
        }
    }
}

#[test]
fn overview_fleet_skips_unmanaged_allowances_and_cancels_before_reporting() {
    let local = state(LOCAL);
    seed_plan(&local);
    let peer = state(OWNER);
    let gone = CancellationToken::new();
    let cancel = gone.clone();
    let daemon = Daemon::start(move |target, request| {
        let cancel = cancel.clone();
        let peer = peer.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return peer_roster();
            }
            let part = &request["params"];
            if part["part"] == "allowance_usage" {
                cancel.cancel();
                return Reply::Refusal("fed_busy", "busy");
            }
            assert_eq!(part["part"], "overview");
            assert_eq!(part["where"]["origin"], json!(["unmanaged"]));
            assert!(part.get("allowance").is_none());
            tokio::task::spawn_blocking(move || {
                dispatch_share_read(&peer, request["params"].clone())
            })
            .await
            .unwrap()
            .into()
        }
    });
    daemon.install(&local);

    let local_tx = ReadCount::watch(&local);
    let mut unmanaged = params();
    unmanaged["where"] = json!({"origin":["unmanaged"]});
    let reply = read(&local, unmanaged.clone()).unwrap();
    assert_eq!(local_tx.get(), 1);
    assert_eq!(remote_entry(&reply)["included"], true);
    let calls = daemon.requests();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].1["params"]["part"], "overview");

    unmanaged["credit_history"] = json!("shared");
    let mut shared = read(&local, unmanaged).unwrap();
    let warnings = shared.as_object_mut().unwrap().remove("credit_warnings");
    assert_eq!(warnings, Some(json!([])));
    assert_eq!(shared, reply);
    assert_eq!(local_tx.get(), 2);
    let calls = daemon.requests();
    assert!(calls[2..]
        .iter()
        .all(|(target, call)| target == "callosum" || call["params"]["part"] == "overview"));

    let cancelled = for_caller(&gone, || read(&local, params()));
    assert_eq!(cancelled.unwrap_err(), crate::abandoned_read::refusal());
    assert_eq!(local_tx.get(), 3);
    let after = daemon.requests();
    let peer_calls: Vec<_> = after[calls.len()..]
        .iter()
        .filter(|(target, _)| target != "callosum")
        .collect();
    assert!(!peer_calls.is_empty());
    assert!(peer_calls
        .iter()
        .all(|(_, req)| req["params"]["part"] == "allowance_usage"));
}

#[test]
fn overview_fleet_cancels_during_peer_report_without_opening_a_local_snapshot() {
    let local = state(LOCAL);
    let snapshots = ReadCount::watch(&local);
    let gone = CancellationToken::new();
    let cancel = gone.clone();
    let daemon = Daemon::start(move |target, call| {
        let cancel = cancel.clone();
        async move {
            if open(&call) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return peer_roster();
            }
            assert_eq!(call["params"]["part"], "overview");
            cancel.cancel();
            std::future::pending().await
        }
    });
    daemon.install(&local);
    let mut input = params();
    input["where"] = json!({"origin":["unmanaged"]});
    let cancelled = for_caller(&gone, || read(&local, input));
    assert_eq!(cancelled.unwrap_err(), crate::abandoned_read::refusal());
    assert_eq!(snapshots.get(), 0);
    assert_eq!(daemon.requests().len(), 2);
}
