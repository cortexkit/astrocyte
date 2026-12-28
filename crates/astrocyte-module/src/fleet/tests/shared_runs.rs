use super::{
    allowance_vectors::{AT, KEY, NOW},
    shared_credit::entry,
    *,
};
use astrocyte_core::ingest::{self, DeliveryPath, EventRecordRequest};

mod limits;

const DAY: i64 = 86_400_000;
const EARLIER: i64 = AT - 20 * DAY; // December 2024
const PAID: i64 = 6_000_000;

fn settings(state: &SharedState, month: &str, amount: &str, unit: &str) {
    state
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO vault_allowance_history VALUES(?1,?2,?3,?4,?5)",
                (KEY, month, amount, unit, NOW),
            )
            .map_err(|error| error.to_string())?;
            Ok(())
        })
        .unwrap();
}

fn priced(state: &SharedState, id: &str, run: Option<&str>, when: i64, key: &str, outside: bool) {
    state.ordered_write(|tx| {
        let mut event: EventRecordRequest = serde_json::from_value(json!({
            "producer":if outside {"opencode"} else {"broca"},"producer_ref":id,
            "provider":"anthropic","model":"fixture-model","session":run,"run_ref":run,
            "occurred_at_ms":when,"charge_basis":"metered_api","auth_selection":"fixture-alias",
            "measurements":[{"role":"input","unit":"token","kind":"billed",
                             "source":"fixture","quantity_units":1,"quantity_exponent":0}]
        })).unwrap();
        event.resolved_credential = Some(key.into());
        let id = ingest::record_event_in_tx(tx, &event, NOW, DeliveryPath::Read).unwrap().event_id;
        tx.execute("UPDATE usage_event SET pricing_generation=1,currency='USD' WHERE event_id=?1", [&id]).unwrap();
        tx.execute("INSERT INTO priced_charge(event_key,role,unit,pricing_generation,outcome,charge_basis,
            basis_covered,currency,charge_nanos,rate_units,rate_exponent,floor_state,catalog_source,
            resolved_at_ms,catalog_entry,origin,recorded_at_ms)
            SELECT event_key,'input','token',1,'priced','metered_api',0,'USD',?3,?3,9,'none',
                   'fixture',?2,'{}','pricing_pass',?2 FROM usage_event WHERE event_id=?1", (&id, NOW, PAID)).unwrap();
        astrocyte_core::execution::drain_batch(tx)?;
        Ok(((), true))
    }).unwrap();
}

fn list() -> Value {
    json!({"v":2,"from_ms":AT,"to_ms":AT+100,"computers":"fleet","credit_history":"shared","limit":1})
}

fn page(computer: &str, run: &str) -> Value {
    let mut params = detail(computer, run);
    params["credit_history"] = json!("shared");
    params["limit"] = json!(1);
    params["from_ms"] = json!(AT);
    params["to_ms"] = json!(AT + 100);
    params
}

fn summary(computer: &str, run: &str) -> Value {
    let mut params = page(computer, run);
    params.as_object_mut().unwrap().remove("limit");
    params["view"] = json!("summary");
    params
}

fn read(state: &SharedState, method: &str, params: Value) -> ops::OpResult {
    ops::dispatch_with_clock(state, method, params, || NOW)
}

async fn serve(peer: SharedState, params: Value) -> Value {
    assert!(params.get("credit_history").is_none());
    tokio::task::spawn_blocking(move || dispatch_share_read(&peer, params))
        .await
        .unwrap()
        .unwrap()
}

fn owner() -> Value {
    computer(OWNER, "owner", json!("Peer"), true, true)
}

fn usd(nanos: i64) -> Value {
    json!([{"currency":"USD","nanos":nanos}])
}

#[test]
fn shared_credit_runs_mixed_totals_use_only_cortexkit_witnesses() {
    let local = state(LOCAL);
    local.reconcile_budget_in_utc_for_test(NOW);
    settings(&local, "2025-01", "0.01", "usd");
    priced(&local, "past-local", None, AT - DAY, KEY, false);
    let peer = state(OWNER);
    priced(&peer, "past-peer", None, AT - DAY, KEY, false);
    priced(&peer, "outside", None, AT + 1, KEY, true);
    let daemon = Daemon::start(move |target, request| {
        let peer = peer.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![owner()]);
            }
            let params = request["params"].clone();
            let part = params["part"].as_str().unwrap();
            if part == "runs_list" {
                assert_eq!(params["include_unmanaged"], true);
                assert_eq!(
                    params["credit_conflicts"]["pairs"],
                    json!([[KEY, "2025-01"]])
                );
                assert!(params.get("allowance").is_none());
            }
            let mixed = part == "runs_list";
            let figures = serve(peer, params).await;
            if mixed {
                assert_eq!(figures["figures"]["rows"], json!([]));
                assert_eq!(figures["credit_hits"], json!([]));
                assert_eq!(figures["row_hits"], json!([]));
            }
            Reply::Result(figures)
        }
    });
    daemon.install(&local);
    let mut params = list();
    params["include_unmanaged"] = json!(true);
    let outside = read(&local, ops::OP_RUNS_LIST, params.clone()).unwrap();
    assert_eq!(outside["totals"]["cost"], usd(PAID));
    assert_eq!(outside["rows"], json!([]));
    assert_eq!(outside["credit_warnings"], json!([]));

    seed_run(&local, "selected", AT);
    priced(
        &local,
        "selected-paid",
        Some("selected"),
        AT + 1,
        KEY,
        false,
    );
    let mixed = read(&local, ops::OP_RUNS_LIST, params).unwrap();
    assert_eq!(mixed["totals"]["cost"], usd(2 * PAID));
    assert_eq!(mixed["totals"]["unmanaged"][0]["cost"], usd(PAID));
    assert_eq!(mixed["rows"].as_array().unwrap().len(), 1);
    assert_eq!(mixed["rows"][0]["whole"]["cost"], usd(PAID));
    assert_eq!(
        mixed["credit_warnings"],
        json!([{"month":"2025-01","keys":1}])
    );
    assert_eq!(entry(&mixed, OWNER)["included"], true);
    assert!(mixed.get("figures").is_none());
}

#[test]
fn shared_credit_runs_counts_whole_figures_only_for_returned_runs_and_the_detail_owner() {
    let local = state(LOCAL);
    local.reconcile_budget_in_utc_for_test(NOW);
    settings(&local, "2024-12", "1", "request");
    priced(&local, "historical-participant", None, EARLIER, KEY, false);
    seed_run(&local, "newer", AT + 50);
    priced(
        &local,
        "newer-paid",
        Some("newer"),
        AT + 55,
        "different",
        false,
    );

    let peer = state(OWNER);
    seed_run(&peer, "older", EARLIER);
    priced(&peer, "early", Some("older"), EARLIER + 2, KEY, false);
    priced(&peer, "in-range", Some("older"), AT + 5, "different", false);
    let invalid = Arc::new(AtomicBool::new(false));
    let rolled_back = invalid.clone();
    let daemon = Daemon::start(move |target, request| {
        let peer = peer.clone();
        let rolled_back = rolled_back.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![owner()]);
            }
            let params = request["params"].clone();
            let is_list = params["part"] == "runs_list";
            let is_detail_page = params["part"] == "runs_detail" && params.get("view").is_none();
            let mut answer = serve(peer, params).await;
            if is_list && rolled_back.load(Ordering::SeqCst) {
                // The credit hits are valid, but the revision is too old for this walk.
                answer["figures"]["revision"] = json!(-1);
            }
            if is_detail_page {
                answer["figures"]["future_field"] = json!("ignored on pages");
            }
            Reply::Result(answer)
        }
    });
    daemon.install(&local);

    let first = read(&local, ops::OP_RUNS_LIST, list()).unwrap();
    assert_eq!(first["rows"][0]["key"]["id"]["run_id"], "newer");
    assert_eq!(first["totals"]["cost"], usd(2 * PAID));
    assert_eq!(first["credit_warnings"], json!([]));
    let mut next = list();
    next["after"] = first["next"].clone();
    let second = read(&local, ops::OP_RUNS_LIST, next.clone()).unwrap();
    assert_eq!(second["rows"][0]["key"]["id"]["run_id"], "older");
    assert_eq!(second["rows"][0]["whole"]["cost"], usd(2 * PAID));
    assert_eq!(second["rows"][0]["range"]["cost"], usd(PAID));
    assert_eq!(second["totals"], first["totals"]);
    let warning = json!([{"month":"2024-12","keys":1}]);
    assert_eq!(second["credit_warnings"], warning);

    let mut legacy = next.clone();
    legacy.as_object_mut().unwrap().remove("credit_history");
    let legacy_reply = read(&local, ops::OP_RUNS_LIST, legacy).unwrap();
    assert_eq!(legacy_reply["rows"], second["rows"]);
    assert!(legacy_reply.get("credit_warnings").is_none());

    invalid.store(true, Ordering::SeqCst);
    let rejected = read(&local, ops::OP_RUNS_LIST, next).unwrap();
    assert_eq!(entry(&rejected, OWNER)["reason"], "error");
    assert_eq!(rejected["totals"]["cost"], usd(PAID));
    assert_eq!(rejected["credit_warnings"], json!([]));

    let summary = read(&local, ops::OP_RUNS_DETAIL, summary(OWNER, "older")).unwrap();
    let mut page = page(OWNER, "older");
    let first = read(&local, ops::OP_RUNS_DETAIL, page.clone()).unwrap();
    page["after"] = first["next"].clone();
    assert!(page["after"].is_string());
    let second = read(&local, ops::OP_RUNS_DETAIL, page).unwrap();
    assert_ne!(first["items"], second["items"]);
    for reply in [&summary, &first, &second] {
        assert_eq!(reply["row"]["whole"]["cost"], usd(2 * PAID));
        assert_eq!(reply["row"]["range"]["cost"], usd(PAID));
        assert_eq!(reply["credit_warnings"], warning);
        for field in ["figures", "credit_hits", "future_field"] {
            assert!(reply.get(field).is_none());
        }
    }
}

#[test]
fn shared_credit_runs_walk_uses_new_evidence_only_after_the_roster_cache_expires() {
    let local = state(LOCAL);
    local.reconcile_budget_in_utc_for_test(NOW);
    settings(&local, "2025-01", "0.01", "usd");
    for (id, when) in [("newer", AT + 50), ("older", AT + 2)] {
        seed_run(&local, id, when);
        priced(
            &local,
            &format!("paid-{id}"),
            Some(id),
            when + 2,
            KEY,
            false,
        );
    }
    let newly_paired = state(OTHER);
    seed_run(&newly_paired, "not-in-cursor", AT);
    priced(
        &newly_paired,
        "remote-paid",
        Some("not-in-cursor"),
        AT + 1,
        KEY,
        false,
    );
    let roster_changed = Arc::new(AtomicBool::new(false));
    let paired = roster_changed.clone();
    let daemon = Daemon::start(move |target, request| {
        let newly_paired = newly_paired.clone();
        let paired = paired.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(if paired.load(Ordering::SeqCst) {
                    vec![computer(OTHER, "other", json!("New peer"), true, true)]
                } else {
                    Vec::new()
                });
            }
            let params = request["params"].clone();
            assert!(matches!(
                params["part"].as_str(),
                Some("allowance_calendar" | "allowance_evidence")
            ));
            Reply::Result(serve(newly_paired, params).await)
        }
    });
    daemon.install(&local);
    let mut legacy = list();
    legacy.as_object_mut().unwrap().remove("credit_history");
    let first = read(&local, ops::OP_RUNS_LIST, legacy).unwrap();
    assert!(first.get("credit_warnings").is_none());
    assert_eq!(first["totals"]["cost"], usd(2_000_000));
    assert_eq!(first["rows"][0]["key"]["id"]["run_id"], "newer");

    roster_changed.store(true, Ordering::SeqCst);
    let mut second = list();
    second["after"] = first["next"].clone();
    let cached = read(&local, ops::OP_RUNS_LIST, second.clone()).unwrap();
    assert_eq!(cached["credit_warnings"], json!([]));
    assert_eq!(cached["totals"]["cost"], usd(2_000_000));
    assert_eq!(daemon.requests().len(), 1);

    local.fleet_client().expire_roster_for_test();
    let refreshed = read(&local, ops::OP_RUNS_LIST, second).unwrap();
    assert_eq!(
        refreshed["credit_warnings"],
        json!([{"month":"2025-01","keys":1}])
    );
    assert_eq!(refreshed["totals"]["cost"], usd(2 * PAID));
    assert_eq!(refreshed["rows"][0]["key"]["id"]["run_id"], "older");
    assert_eq!(refreshed["computers"].as_array().unwrap().len(), 1);
    assert_eq!(daemon.requests().len(), 4);
}

#[test]
fn shared_credit_runs_excludes_failed_evidence_but_a_healthy_owner_still_serves() {
    use crate::fleet::reads::PAUSE_SESSION_CLOCK;
    use std::sync::OnceLock;

    for (stalled, advance_ms, healthy_rounds, reason) in [
        ("allowance_calendar", 1_600, 1, "timeout"),
        ("allowance_evidence", 3_100, 2, "timeout"),
        ("oversized", 0, 0, "error"),
    ] {
        for (method, params) in [
            (ops::OP_RUNS_LIST, list()),
            (ops::OP_RUNS_DETAIL, summary(OWNER, "run")),
            (ops::OP_RUNS_DETAIL, summary(OTHER, "run")),
        ] {
            let local = state(LOCAL);
            local.reconcile_budget_in_utc_for_test(NOW);
            let retained = json!({
                "v":1,"computer":OTHER,"written_at_ms":NOW-1,"time_zone":"UTC",
                "day_start_ms":AT - DAY/2,"month_start_ms":AT - 14*DAY - DAY/2,
                "managed_usage":true,"limits_fingerprint":"a".repeat(64),
                "scopes":[{"scope":"overall"}],"allowance_usage":{(KEY):{"unit":"request","days":[[14,"8"]]}}
            });
            assert!(local
                .receive_fleet_totals(
                    &OTHER.parse().unwrap(),
                    &serde_json::to_vec(&retained).unwrap(),
                    NOW
                )
                .unwrap());

            let peer = state(OWNER);
            settings(&peer, "2025-01", "0.01", "usd");
            seed_run(&peer, "run", AT);
            priced(&peer, "paid", Some("run"), AT + 1, KEY, false);

            let clock = Arc::<OnceLock<tokio::runtime::Handle>>::default();
            assert!(PAUSE_SESSION_CLOCK.replace(Some(clock.clone())).is_none());
            let closed = Arc::new(tokio::sync::Notify::new());
            let ready = closed.clone();
            let count = AtomicUsize::new(0);
            let daemon = Daemon::start_with_close(
                move |target, request| {
                    let peer = peer.clone();
                    let ready = ready.clone();
                    let clock = clock.clone();
                    async move {
                        if open(&request) {
                            return Reply::Invalid;
                        }
                        if target == "callosum" {
                            return roster(vec![
                                owner(),
                                computer(OTHER, "other", json!("Unavailable"), true, true),
                            ]);
                        }
                        let params = request["params"].clone();
                        if target == "fed:owner:astrocyte" {
                            return Reply::Result(serve(peer, params).await);
                        }
                        if stalled == "oversized" {
                            assert_eq!(params["part"], "allowance_calendar");
                            return Reply::Result(
                                json!({"periods":[{"credential":KEY,"first":"1900-01","last":"2000-01"}]}),
                            );
                        }
                        if params["part"] == stalled {
                            tokio::time::timeout(HANG_GUARD, ready.notified())
                                .await
                                .unwrap();
                            let time = clock
                                .get()
                                .unwrap()
                                .spawn(tokio::time::advance(Duration::from_millis(advance_ms)));
                            if let Err(error) =
                                tokio::time::timeout(HANG_GUARD, time).await.unwrap()
                            {
                                assert!(error.is_cancelled(), "{error}");
                            }
                            return Reply::Invalid;
                        }
                        assert_eq!(params["part"], "allowance_calendar");
                        Reply::Result(json!({"periods":[]}))
                    }
                },
                move |target| {
                    if target == "fed:owner:astrocyte"
                        && count.fetch_add(1, Ordering::SeqCst) + 1 == healthy_rounds
                    {
                        closed.notify_one();
                    }
                },
            );
            daemon.install(&local);
            let unreachable_owner = params["key"]["computer"] == OTHER;
            let result = read(&local, method, params);
            if unreachable_owner {
                let error = result.unwrap_err();
                assert_eq!(error.0, "computer_unavailable");
                assert!(error.1.ends_with(reason), "{error:?}");
            } else {
                let reply = result.unwrap();
                // The non-owner's retained usage affects credit even when the
                // detail reply only describes its roster status.
                assert_eq!(
                    reply["credit_warnings"],
                    json!([{"month":"2025-01","keys":1}])
                );
                assert_eq!(entry(&reply, OWNER)["included"], true);
                if method == ops::OP_RUNS_LIST {
                    assert_eq!(entry(&reply, OTHER)["reason"], reason);
                    assert_eq!(reply["totals"]["cost"], usd(PAID));
                } else {
                    assert!(entry(&reply, OTHER).get("reason").is_none());
                    assert_eq!(reply["row"]["whole"]["cost"], usd(PAID));
                }
            }
            assert!(daemon.requests().iter().all(|(target, request)| {
                target != "fed:other:astrocyte"
                    || !matches!(
                        request["params"]["part"].as_str(),
                        Some("runs_list" | "runs_detail")
                    )
            }));
        }
    }
}
