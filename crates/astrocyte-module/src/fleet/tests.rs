use std::{
    future::Future,
    sync::{Arc, Mutex},
};
#[cfg(test)]
use std::{
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    time::Duration,
};

use serde_json::{json, Value};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{auth::authenticate_server, write_frame};
use tokio::io::AsyncWriteExt;
#[cfg(test)]
use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod allowance_vectors;
#[cfg(test)]
mod deadlines;
#[cfg(test)]
mod origin;
#[cfg(test)]
mod paid_extras_report;
#[cfg(test)]
mod report_rounds;
#[cfg(test)]
mod runs_summary;
#[cfg(test)]
mod shared_credit;
#[cfg(test)]
mod shared_runs;
#[cfg(test)]
mod synced_allowance;
#[cfg(test)]
mod worker_folders;

#[cfg(test)]
use super::client::{self, Discovery, Failure};
use crate::{
    ops,
    state::SharedState,
    test_support::{self, Background, HANG_GUARD},
};
#[cfg(test)]
use crate::{ops::dispatch_share_read, state::test_state};

#[cfg(test)]
const LOCAL: &str = "dddddddddddddddddddddddddddddddd";
#[cfg(test)]
const OWNER: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
#[cfg(test)]
const OTHER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

pub enum Reply {
    Result(Value),
    Refusal(&'static str, &'static str),
    Unavailable(Value),
    Invalid,
}

impl From<ops::OpResult> for Reply {
    fn from(outcome: ops::OpResult) -> Self {
        match outcome {
            Ok(value) => Self::Result(value),
            Err((code, message)) => panic!("fixture share refused: {code}: {message}"),
        }
    }
}

type RequestBytes = Vec<(String, Vec<u8>)>;

pub struct Daemon {
    path: std::path::PathBuf,
    requests: Arc<Mutex<RequestBytes>>,
    task: Option<Background<()>>,
}

impl Daemon {
    pub fn start<F, Fut>(respond: F) -> Self
    where
        F: Fn(String, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Reply> + Send + 'static,
    {
        Self::start_with_close(respond, |_| {})
    }

    fn start_with_close<F, Fut>(respond: F, closed: impl Fn(&str) + Send + Sync + 'static) -> Self
    where
        F: Fn(String, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Reply> + Send + 'static,
    {
        let (listener, path, connection) = test_support::fake_daemon("fleet", 11, 12);
        let requests = Arc::new(Mutex::new(Vec::new()));
        let received = requests.clone();
        let respond = Arc::new(respond);
        let closed = Arc::new(closed);
        let (release, mut released) = tokio::sync::oneshot::channel();
        let task = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                let mut tasks = tokio::task::JoinSet::new();
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut released => break,
                        joined = tasks.join_next(), if !tasks.is_empty() => { joined.unwrap().unwrap(); }
                        accepted = listener.accept() => {
                            let (mut stream, _) = accepted.unwrap();
                            let key = connection.key.clone();
                            let daemon_id = connection.daemon_id;
                            let daemon_ver = connection.daemon_ver.clone();
                            let received = received.clone();
                            let respond = respond.clone();
                            let closed = closed.clone();
                            tasks.spawn(async move {
                                authenticate_server(&mut stream, &key, &daemon_id, &daemon_ver, HANG_GUARD).await.ok()?;
                                let mut target = String::new();
                                while let Some(frame) = test_support::read_peer_request(&mut stream).await {
                                    let body: Value = serde_json::from_slice(&frame.body).unwrap();
                                    let (kind, body) = if frame.header.channel == 0 {
                                        assert_eq!(body["op"], "route.open");
                                        target = body["target"]["module_id"].as_str().unwrap().into();
                                        match respond(target.clone(), body).await {
                                            Reply::Refusal(code, message) => (FrameType::Error, json!({"code":code,"message":message})),
                                            Reply::Unavailable(detail) => (FrameType::Error, json!({"code":"target_unavailable","message":"unavailable","detail":detail})),
                                            _ => (FrameType::Response, json!({"op":"route.open","route_channel":7,"route_epoch":1})),
                                        }
                                    } else {
                                        received.lock().unwrap().push((target.clone(), frame.body.to_vec()));
                                        match respond(target.clone(), body).await {
                                            // Connected Devices answers with the body itself; a
                                            // Tracker share answers inside a `result` envelope.
                                            Reply::Result(result) if target == "callosum" => (FrameType::Response, result),
                                            Reply::Result(result) => (FrameType::Response, json!({"result":result})),
                                            Reply::Refusal(code, message) => (FrameType::Error, json!({"code":code,"message":message})),
                                            Reply::Unavailable(detail) => (FrameType::Error, json!({"code":"target_unavailable","message":"unavailable","detail":detail})),
                                            Reply::Invalid => (FrameType::Response, json!({"wrong":7})),
                                        }
                                    };
                                    let reply = Frame::build(kind, Flags::new(false, Priority::Passive, false), frame.header.channel,
                                        frame.header.epoch, frame.header.corr, serde_json::to_vec(&body).unwrap()).unwrap();
                                    write_frame(&mut stream, &reply).await.ok()?;
                                    stream.flush().await.ok()?;
                                }
                                closed(&target);
                                Some(())
                            });
                        }
                    }
                }
            });
        });
        Self {
            path,
            requests,
            task: Some(Background::new("fake fleet daemon", task, move || {
                let _ = release.send(());
            })),
        }
    }

    pub fn install(&self, state: &SharedState) {
        state.fleet_client().set_fixture(self.path.clone());
    }

    pub fn requests(&self) -> Vec<(String, Value)> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|(target, body)| (target.clone(), serde_json::from_slice(body).unwrap()))
            .collect()
    }

    #[cfg(test)]
    fn request_bytes(&self) -> RequestBytes {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        drop(self.task.take());
        let _ = std::fs::remove_file(&self.path);
    }
}

pub fn computer(id: &str, fingerprint: &str, name: Value, shared: bool, reachable: bool) -> Value {
    json!({"box_id": id, "fingerprint": fingerprint, "name": name, "reachable": reachable,
        "modules": if shared {vec!["astrocyte"]} else {vec!["insula"]}})
}

pub fn roster(computers: Vec<Value>) -> Reply {
    Reply::Result(json!({"version":"1", "computers":computers}))
}

#[cfg(test)]
fn state(id: &str) -> SharedState {
    let state = test_state();
    state.identify_budget_computer(Some(id.parse().unwrap()));
    state
}

#[cfg(test)]
fn open(request: &Value) -> bool {
    request["op"] == "route.open"
}

#[cfg(test)]
async fn serve_share(state: SharedState, params: Value) -> Value {
    tokio::task::spawn_blocking(move || dispatch_share_read(&state, params).unwrap())
        .await
        .unwrap()
}

#[cfg(test)]
fn run(state: &SharedState, method: &str, params: Value) -> ops::OpResult {
    ops::dispatch_with_clock(state, method, params, || 500)
}

/// Runs a served read for a caller that is gone once `gone` is set.
#[cfg(test)]
fn for_caller<T>(gone: &CancellationToken, read: impl FnOnce() -> T) -> T {
    use futures_util::FutureExt;
    // A fleet read opens a runtime of its own, so it can't run inside another.
    crate::abandoned_read::stop_reads_when(gone.clone(), async move { read() })
        .now_or_never()
        .expect("a dispatch never waits for another task")
}

#[cfg(test)]
fn quota() -> Value {
    json!({"computers":"fleet","from_ms":0,"to_ms":300,"grain":"hour"})
}

#[test]
fn fleet_discovery_failures_are_not_cached_and_this_never_discovers() {
    let daemon = Daemon::start(|target, request| async move {
        assert_eq!(target, "callosum");
        if open(&request) {
            return Reply::Invalid;
        }
        assert_eq!(
            request,
            json!({"method":"callosum.remote_providers_read","params":{}})
        );
        Reply::Refusal("not_permitted", "not yet admitted")
    });
    let state = test_state();
    daemon.install(&state);
    assert_eq!(
        run(&state, ops::OP_QUOTA_HISTORY, quota()).unwrap_err().0,
        "fleet_unavailable"
    );
    state.identify_budget_computer(Some(LOCAL.parse().unwrap()));
    let mut implicit = quota();
    implicit.as_object_mut().unwrap().remove("computers");
    let mut explicit = quota();
    explicit["computers"] = json!("this");
    assert_eq!(
        run(&state, ops::OP_QUOTA_HISTORY, implicit),
        run(&state, ops::OP_QUOTA_HISTORY, explicit)
    );
    assert!(daemon.requests().is_empty());
    for _ in 0..2 {
        assert_eq!(
            run(&state, ops::OP_QUOTA_HISTORY, quota()).unwrap_err().0,
            "fleet_unavailable"
        );
    }
    assert_eq!(daemon.requests().len(), 2);
}

#[tokio::test]
async fn fleet_discovery_reads_the_published_callosum_v1_3_roster() {
    // Callosum remote-providers-vectors-v1.3, commit 4a65aa0aeae5bee5be487233ead24cb2466c5037.
    // cases-v1.3.json SHA-256: e86023bae153c0b828fa56e2dcad848ada445a487a43aed4cd9c28556e848071.
    // Extract SHA-256: e9872f0f44b8b4344a41bab4028608c4d603a1a6084313ed2a6ae012c845a470.
    // The sample caller is reserved:prefrontal. The reply shape is the same for
    // reserved:astrocyte, whose admission Callosum implements since 4a65aa0a.
    // This test checks decoding, not Callosum's admission.
    let case: Value = serde_json::from_str(include_str!(
        "fixtures/callosum-v1.3-one-computer-away.json"
    ))
    .unwrap();
    assert_eq!(case["caller"], "reserved:prefrontal");
    let daemon = Daemon::start(move |module, request| {
        let case = case.clone();
        async move {
            assert_eq!(module, "callosum");
            if open(&request) {
                return Reply::Invalid;
            }
            assert_eq!(request, case["request"]);
            Reply::Result(case["reply"].clone())
        }
    });
    let state = state(LOCAL);
    daemon.install(&state);
    let client = state.fleet_client();
    let access = client.access(&state).unwrap();
    let Discovery::Roster(roster) = client.discover(&access).await else {
        panic!("expected a roster")
    };
    assert_eq!(roster.computers.len(), 1);
    assert_eq!(
        roster.computers[OWNER].fingerprint,
        "11111111111111111111111111111111"
    );
    let entry = roster.runs_roster().next().unwrap();
    assert_eq!(entry.computer, OWNER);
    assert_eq!(entry.name.as_deref(), Some("Fixture desktop"));
    assert_eq!(
        entry.unavailable.unwrap().reason,
        astrocyte_core::fleet_runs::Reason::NotShared
    );
}

#[tokio::test]
async fn fleet_discovery_distinguishes_the_three_published_callosum_v1_4_answers() {
    use astrocyte_core::fleet_runs::Reason;
    use sha2::{Digest, Sha256};

    // Connected Devices distinguishes an unknown module list from a known
    // list without the Tracker. Both can arrive while a computer is offline.
    // Source: callosum, remote-providers-vectors-v1.4, cases.json.
    let body = include_bytes!("fixtures/callosum-v1.4.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(body)),
        "5d41474ca60418320888a424d09c8a618bbffb26feb777febeac5092f4d50c74"
    );
    let samples: Value = serde_json::from_slice(body).unwrap();
    for case in samples["cases"].as_array().unwrap() {
        let sample = case.clone();
        let daemon = Daemon::start(move |module, request| {
            let sample = sample.clone();
            async move {
                assert_eq!(module, "callosum");
                if open(&request) {
                    return Reply::Invalid;
                }
                assert_eq!(request, sample["request"]);
                if let Some(error) = sample.get("refusal") {
                    assert_eq!(error["code"], "fed_not_ready");
                    return Reply::Refusal(
                        "fed_not_ready",
                        "the modules of the paired computers aren't known yet",
                    );
                }
                Reply::Result(sample["reply"].clone())
            }
        });
        let state = state(LOCAL);
        daemon.install(&state);
        let client = state.fleet_client();
        let access = client.access(&state).unwrap();
        let answer = client.discover(&access).await;
        let expected = match case["name"].as_str().unwrap() {
            "modules-not-known" => Reason::Offline,
            "modules-known-again" => Reason::NotShared,
            "not-ready" => {
                assert!(matches!(answer, Discovery::Transient));
                continue;
            }
            other => panic!("unknown discovery case {other}"),
        };
        let Discovery::Roster(roster) = answer else {
            panic!("expected a roster")
        };
        assert_eq!(roster.unavailable(OWNER).unwrap().reason, expected);
    }
}

#[tokio::test]
async fn fleet_discovery_caches_only_successes_for_thirty_seconds() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let asked = attempts.clone();
    let daemon = Daemon::start(move |_, request| {
        let asked = asked.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            match asked.fetch_add(1, Ordering::SeqCst) {
                0 => std::future::pending().await,
                1 => Reply::Refusal("fed_busy", "busy"),
                2 => Reply::Result(json!({"version":"2","computers":[{"box_id":"incomplete"}]})),
                3 => Reply::Refusal(
                    "fed_not_authorized",
                    "remote providers require reserved:prefrontal",
                ),
                4 => Reply::Refusal("unknown_module", "not installed"),
                _ => roster(vec![]),
            }
        }
    });
    let state = state(LOCAL);
    daemon.install(&state);
    let fleet = state.fleet_client();
    let access = fleet.access(&state).unwrap();
    assert!(matches!(
        fleet.discover(&access).await,
        Discovery::Transient
    ));
    assert!(matches!(
        fleet.discover(&access).await,
        Discovery::Transient
    ));
    assert!(matches!(
        fleet.discover(&access).await,
        Discovery::Transient
    ));
    assert!(matches!(fleet.discover(&access).await, Discovery::NoFleet));
    assert!(matches!(fleet.discover(&access).await, Discovery::NoFleet));
    let Discovery::Roster(first) = fleet.discover(&access).await else {
        panic!("expected a roster")
    };
    // Keep virtual time out of the socket exchange. It can otherwise advance
    // while the external fake daemon is about to respond.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(29)).await;
    let Discovery::Roster(cached) = fleet.discover(&access).await else {
        panic!("expected a cached roster")
    };
    assert!(Arc::ptr_eq(&first, &cached));
    assert_eq!(attempts.load(Ordering::SeqCst), 6);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::time::resume();
    assert!(matches!(
        fleet.discover(&access).await,
        Discovery::Roster(_)
    ));
    assert_eq!(attempts.load(Ordering::SeqCst), 7);
}

#[test]
fn fleet_reason_table_and_share_revocation_with_a_cached_roster() {
    let daemon = Daemon::start(|target, request| async move {
        const REPLIES: &[(&str, &str, &str)] = &[
            ("revoked", "fed_not_exposed", "off"),
            ("unlisted", "fed_not_exposed", "off"),
            ("not-known", "fed_not_ready", "starting"),
            ("gone", "unknown_module", "missing"),
            ("away", "fed_peer_away", "away"),
            ("busy", "fed_busy", "busy"),
            ("unknown", "unknown_method", "not served"),
            ("prefix", "malformed", "share_part_unsupported: share tag"),
            (
                "malformed",
                "malformed",
                "no share_part_unsupported at the start",
            ),
            (
                "no-member",
                "malformed",
                "share read params: unknown field `credit_conflicts`, expected one of `grouping`, `grain`",
            ),
            (
                "no-origin",
                "invalid_grouping",
                "unknown grouping dimension 'origin'",
            ),
            (
                "grouping",
                "invalid_grouping",
                "unknown grouping dimension 'color'",
            ),
            // What this version answers to an older one's report share. The
            // older one runs the same rule and must not name this computer.
            (
                "newer",
                "malformed",
                "share read params: report requires where.origin",
            ),
            ("large", "reply_too_large", "too large"),
            ("denied", "not_permitted", "denied"),
            ("odd", "unexpected", "other"),
        ];
        if open(&request) {
            if target == "fed:gone:astrocyte" {
                return Reply::Refusal("unknown_module", "missing");
            }
            assert_ne!(target, "fed:unshared:astrocyte");
            assert_ne!(target, "fed:offline:astrocyte");
            return Reply::Invalid;
        }
        if target == "callosum" {
            let mut peers: Vec<_> = REPLIES
                .iter()
                .filter(|(name, _, _)| !["unlisted", "not-known"].contains(name))
                .map(|(name, _, _)| computer(name, name, json!(name), true, true))
                .collect();
            peers.push(computer("unshared", "unshared", Value::Null, false, false));
            let mut offline = computer("offline", "offline", json!("Sleeping"), true, false);
            offline["away_since_ms"] = json!("123");
            peers.push(offline);
            peers.push(computer("invalid", "invalid", Value::Null, true, true));
            // Connected Devices hasn't learned these computers' modules yet. Its
            // earlier versions only leave the list empty.
            for (name, reachable, known) in [
                ("unlisted", true, None),
                ("unlisted-away", false, None),
                ("not-known", true, Some(false)),
                ("not-known-away", false, Some(false)),
            ] {
                let mut unlisted = computer(name, name, Value::Null, false, reachable);
                match known {
                    None => unlisted["modules"] = json!([]),
                    Some(known) => unlisted["modules_known"] = json!(known),
                }
                peers.push(unlisted);
            }
            return roster(peers);
        }
        let fingerprint = target
            .strip_prefix("fed:")
            .unwrap()
            .strip_suffix(":astrocyte")
            .unwrap();
        assert_eq!(request["method"], ops::OP_SHARE_READ);
        if let Some((_, code, message)) = REPLIES.iter().find(|(name, _, _)| *name == fingerprint) {
            Reply::Refusal(code, message)
        } else {
            Reply::Invalid
        }
    });
    let state = state(LOCAL);
    daemon.install(&state);
    for _ in 0..2 {
        let reply = run(&state, ops::OP_QUOTA_HISTORY, quota()).unwrap();
        let entries = reply["computers"].as_array().unwrap();
        assert_eq!(
            entries[0],
            json!({"computer":LOCAL,"name":null,"included":true})
        );
        assert!(entries[1..]
            .windows(2)
            .all(|pair| pair[0]["computer"].as_str() < pair[1]["computer"].as_str()));
        for (id, reason) in [
            ("revoked", "not_shared"),
            ("unshared", "not_shared"),
            ("gone", "offline"),
            ("offline", "offline"),
            ("away", "offline"),
            ("busy", "busy"),
            ("unknown", "older_build"),
            ("prefix", "older_build"),
            ("malformed", "error"),
            ("no-member", "older_build"),
            ("no-origin", "older_build"),
            ("grouping", "error"),
            ("newer", "error"),
            ("large", "error"),
            ("denied", "error"),
            ("odd", "error"),
            ("invalid", "error"),
            ("unlisted", "error"),
            ("not-known", "error"),
            ("unlisted-away", "offline"),
            ("not-known-away", "offline"),
        ] {
            let entry = entries
                .iter()
                .find(|entry| entry["computer"] == id)
                .unwrap();
            assert_eq!(entry["included"], false, "{id}");
            assert_eq!(entry["reason"], reason, "{id}");
            if id == "offline" {
                assert_eq!(entry["away_since_ms"], 123);
            } else {
                assert!(entry.get("away_since_ms").is_none());
            }
            assert!(entry.get("data_through_ms").is_none());
        }
    }
    let requests = daemon.requests();
    assert_eq!(
        requests
            .iter()
            .filter(|(target, _)| target == "callosum")
            .count(),
        1
    );
    assert_eq!(
        requests
            .iter()
            .filter(|(target, _)| target == "fed:revoked:astrocyte")
            .count(),
        2
    );
}

pub fn seed_run(state: &SharedState, id: &str, at: i64) {
    use astrocyte_core::{
        execution,
        run_event::{record_run_event, Kind, RunEvent, Runner},
    };
    state
        .ordered_write(|tx| {
            record_run_event(
                tx,
                &RunEvent {
                    event_key: id,
                    runner: Runner::Broca {
                        run_id: id,
                        session: Some(id),
                    },
                    kind: Kind::Started,
                    session_ref: id,
                    epoch: None,
                    seq: None,
                    at_ms: at,
                    terminal: None,
                    error_class: None,
                    body: id.as_bytes(),
                },
                "fleet fixture",
                500,
            )
            .unwrap();
            let event = serde_json::from_value(json!({
                "producer":"broca","producer_ref":id,"provider":"anthropic","model":"fixture-model",
                "session":id,"run_ref":id,"occurred_at_ms":at+1,"charge_basis":"metered_api",
                "measurements":[{"role":"input","unit":"token","kind":"billed",
                "source":"fixture","quantity_units":1,"quantity_exponent":0}]
            }))
            .unwrap();
            astrocyte_core::ingest::record_event_in_tx(
                tx,
                &event,
                500,
                astrocyte_core::ingest::DeliveryPath::Read,
            )
            .unwrap();
            execution::drain_batch(tx)?;
            Ok(((), true))
        })
        .unwrap();
}

#[cfg(test)]
fn detail(computer: &str, id: &str) -> Value {
    json!({"v":2,"computers":"fleet","key":{"computer":computer,
        "kind":"run","id":{"runner":"broca","run_id":id}},"limit":null})
}

#[test]
fn fleet_detail_reads_only_the_owner_and_uses_roster_for_the_other_entries() {
    let remote = state(OWNER);
    seed_run(&remote, "peer-run", 20);
    let daemon = Daemon::start(move |target, request| {
        let remote = remote.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            match target.as_str() {
                "callosum" => roster(vec![
                    computer(OTHER, "other", json!("Other"), true, true),
                    computer(OWNER, "owner", json!("Owner"), true, true),
                ]),
                "fed:owner:astrocyte" => {
                    let params = request["params"].clone();
                    assert_eq!(request["method"], ops::OP_SHARE_READ);
                    assert_eq!(params["part"], "runs_detail");
                    assert_eq!(params["now_ms"], 500);
                    assert!(params.get("limit").is_none());
                    if params["key"]["id"]["run_id"] == "gone" {
                        return Reply::Refusal("not_found", "owner says no such run");
                    }
                    if params["after"] == "bad" {
                        return Reply::Refusal("invalid_request", "owner rejected the cursor");
                    }
                    let mut part = dispatch_share_read(&remote, params).unwrap();
                    part["revision"] = json!(88);
                    part["row"]["whole"]["deduced"] = json!({"nanos": 99});
                    part["row"]["models"][0]["whole"]["fee_share"] = json!({"nanos": 99});
                    Reply::Result(part)
                }
                _ => panic!("a non-owner was called"),
            }
        }
    });
    let local = state(LOCAL);
    seed_run(&local, "local-run", 40);
    daemon.install(&local);
    let reply = run(&local, ops::OP_RUNS_DETAIL, detail(OWNER, "peer-run")).unwrap();
    assert_eq!(reply["row"]["key"]["computer"], OWNER);
    assert_eq!(reply["items"].as_array().unwrap().len(), 1);
    assert!(reply.get("revision").is_none());
    assert!(reply["row"]["whole"].get("deduced").is_none());
    assert!(reply["row"]["models"][0]["whole"]
        .get("fee_share")
        .is_none());
    assert_eq!(
        reply["computers"],
        json!([
            {"computer":LOCAL,"name":null,"included":true},
            {"computer":OWNER,"name":"Owner","included":true},
            {"computer":OTHER,"name":"Other","included":true}
        ])
    );
    assert_eq!(daemon.requests().len(), 2);
    let local_reply = run(&local, ops::OP_RUNS_DETAIL, detail(LOCAL, "local-run")).unwrap();
    assert_eq!(local_reply["row"]["key"]["computer"], LOCAL);
    assert_eq!(local_reply["computers"], reply["computers"]);
    assert_eq!(
        run(&local, ops::OP_RUNS_DETAIL, detail("unknown", "lost"))
            .unwrap_err()
            .0,
        "not_found"
    );
    assert_eq!(daemon.requests().len(), 2);
    assert_eq!(
        run(&local, ops::OP_RUNS_DETAIL, detail(OWNER, "gone")).unwrap_err(),
        ("not_found".into(), "owner says no such run".into())
    );
    let mut invalid = detail(OWNER, "peer-run");
    invalid["after"] = json!("bad");
    assert_eq!(
        run(&local, ops::OP_RUNS_DETAIL, invalid).unwrap_err(),
        ("invalid_request".into(), "owner rejected the cursor".into())
    );
    assert_eq!(daemon.requests().len(), 4);
}

/// The caller goes away while Connected Devices or the owner is being asked. The
/// owner's failure to answer then isn't what the read ends with, and nobody is
/// asked after the caller has left.
#[test]
fn a_cancelled_fleet_read_asks_no_further_computer_and_ends_as_cancelled() {
    for (cancelled_at, asked) in [("callosum", 1), ("fed:owner:astrocyte", 2)] {
        for (method, params) in [
            (ops::OP_RUNS_DETAIL, detail(OWNER, "run")),
            (ops::OP_QUOTA_HISTORY, quota()),
        ] {
            let gone = CancellationToken::new();
            let leaving = gone.clone();
            let daemon = Daemon::start(move |target, request| {
                let leaving = leaving.clone();
                async move {
                    if open(&request) {
                        return Reply::Invalid;
                    }
                    if target == cancelled_at {
                        leaving.cancel();
                    }
                    if target == "callosum" {
                        return roster(vec![computer(OWNER, "owner", Value::Null, true, true)]);
                    }
                    Reply::Refusal("internal", "store is busy")
                }
            });
            let local = state(LOCAL);
            daemon.install(&local);
            assert_eq!(
                for_caller(&gone, || run(&local, method, params)).unwrap_err(),
                crate::abandoned_read::refusal(),
                "{method} cancelled at {cancelled_at}"
            );
            assert_eq!(
                daemon.requests().len(),
                asked,
                "{method} cancelled at {cancelled_at}"
            );
        }
    }
}

#[test]
fn fleet_detail_refuses_an_offline_owner_and_needs_discovery_even_for_a_local_key() {
    let daemon = Daemon::start(|target, request| async move {
        assert_eq!(target, "callosum");
        if open(&request) {
            return Reply::Invalid;
        }
        roster(vec![computer(OWNER, "owner", Value::Null, true, false)])
    });
    let local = state(LOCAL);
    assert_eq!(
        run(&local, ops::OP_RUNS_DETAIL, detail(LOCAL, "unread"))
            .unwrap_err()
            .0,
        "fleet_unavailable"
    );
    daemon.install(&local);
    let (code, message) = run(&local, ops::OP_RUNS_DETAIL, detail(OWNER, "unread")).unwrap_err();
    assert_eq!(code, "computer_unavailable");
    assert!(message.ends_with("offline"));
    assert_eq!(daemon.requests().len(), 1);
}

#[cfg(test)]
fn seed_quota(state: &SharedState, at: i64, percent: i64) {
    state.with_conn(|conn| {
        conn.execute("INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,used_percent,window_minutes,resets_at) VALUES('claude','account','primary',?1,?2,300,'2026-11-01T05:00:00Z')",
            rusqlite::params![at * 1_000_000, percent]).map_err(|error| error.to_string())?;
        Ok(())
    }).unwrap();
}

#[test]
fn fleet_quota_and_runs_merge_parts_and_send_exhausted_figures_only() {
    let remote = state(OWNER);
    seed_quota(&remote, 40, 35);
    seed_run(&remote, "peer-run", 40);
    let daemon = Daemon::start(move |target, request| {
        let remote = remote.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)]);
            }
            assert_eq!(target, "fed:owner:astrocyte");
            dispatch_share_read(&remote, request["params"].clone()).into()
        }
    });
    let local = state(LOCAL);
    seed_quota(&local, 20, 45);
    seed_run(&local, "local-run", 20);
    daemon.install(&local);
    let quota = run(&local, ops::OP_QUOTA_HISTORY, quota()).unwrap();
    assert_eq!(quota["computers"][0]["data_through_ms"], 20);
    assert_eq!(quota["computers"][1]["data_through_ms"], 40, "{quota}");
    assert_eq!(quota["earliest_sample_ms"], 20);
    assert_eq!(quota["windows"].as_array().unwrap().len(), 1);
    assert_eq!(quota["windows"][0]["computer"], OWNER);
    assert_eq!(
        quota["windows"][0]["buckets"][0]["used_percent_max"],
        json!(35.0)
    );

    let mut list = json!({"v":2,"computers":"fleet","from_ms":0,"to_ms":300,"limit":1});
    let first = run(&local, ops::OP_RUNS_LIST, list.clone()).unwrap();
    assert_eq!(first["rows"][0]["key"]["computer"], OWNER);
    assert_eq!(first["revision"], first["computers"][0]["revision"]);
    list["after"] = first["next"].clone();
    assert!(list["after"].is_string());
    let second = run(&local, ops::OP_RUNS_LIST, list).unwrap();
    assert_eq!(second["rows"][0]["key"]["computer"], LOCAL);
    assert!(second.get("next").is_none());
    assert_eq!(first["totals"], second["totals"]);
    assert!(second["computers"][1]["revision"].is_number());
    let requests = daemon.requests();
    let next = &requests.last().unwrap().1["params"];
    assert_eq!(next["figures_only"], true);
    assert_eq!(next["position"]["computer"], OWNER);
    assert_eq!(next["first_revision"], first["computers"][1]["revision"]);
    assert!(next.get("after").is_none());
}

#[cfg(test)]
fn report_daemon(
    remote: SharedState,
    id: &'static str,
    both_shares: Arc<tokio::sync::Barrier>,
) -> Daemon {
    Daemon::start(move |target, request| {
        let both_shares = both_shares.clone();
        let remote = remote.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![computer(id, id, json!("Peer"), true, true)]);
            }
            assert_eq!(target, format!("fed:{id}:astrocyte"));
            tokio::time::timeout(HANG_GUARD, both_shares.wait())
                .await
                .unwrap();
            let mut part = tokio::task::spawn_blocking(move || {
                dispatch_share_read(&remote, request["params"].clone())
            })
            .await
            .unwrap()
            .unwrap();
            part["data_through_ms"] = json!(3_600_000);
            Reply::Result(part)
        }
    })
}

#[test]
fn simultaneous_fleet_reports_each_include_both_computers() {
    let local = state(LOCAL);
    let remote = state(OWNER);
    seed_run(&local, "local-run", 20);
    seed_run(&remote, "peer-run", 40);
    let both_shares = Arc::new(tokio::sync::Barrier::new(2));
    let to_remote = report_daemon(remote.clone(), OWNER, both_shares.clone());
    let to_local = report_daemon(local.clone(), LOCAL, both_shares);
    to_remote.install(&local);
    to_local.install(&remote);
    let report = |state: SharedState| {
        run(
            &state,
            ops::OP_REPORT,
            json!({"computers":"fleet","grouping":[],"grain":"day","timezone":"UTC"}),
        )
        .unwrap()
    };
    let peer = std::thread::spawn(move || report(remote));
    let first = report(local);
    let second = test_support::join_within(peer, "other fleet report");
    for (reply, local) in [(first, LOCAL), (second, OWNER)] {
        let entries = reply["computers"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["computer"], local);
        assert!(entries.iter().all(|entry| entry["included"] == true));
        assert_eq!(entries[1]["data_through_ms"], 3_600_000);
        assert_eq!(reply["totals"][0]["events_total"], 2);
        for entry in entries {
            assert_eq!(entry["totals"][0]["events_total"], 1);
            assert!(entry["ingest_freshness"].is_object());
        }
    }
}

#[test]
fn fleet_fanout_opens_all_routes_and_sends_all_first_parts_before_waiting() {
    let together = Arc::new(tokio::sync::Barrier::new(2));
    let daemon = Daemon::start(move |target, request| {
        let together = together.clone();
        async move {
            if open(&request) {
                return Reply::Invalid;
            }
            if target == "callosum" {
                return roster(vec![
                    computer(OWNER, "owner", Value::Null, true, true),
                    computer(OTHER, "other", Value::Null, true, true),
                ]);
            }
            tokio::time::timeout(HANG_GUARD, together.wait())
                .await
                .unwrap();
            if target == "fed:owner:astrocyte" {
                std::future::pending::<()>().await;
            }
            Reply::Result(json!({"windows":[],"earliest_sample_ms":null,"data_through_ms":80}))
        }
    });
    let local = state(LOCAL);
    daemon.install(&local);
    let reply = run(&local, ops::OP_QUOTA_HISTORY, quota()).unwrap();
    assert_eq!(
        reply["computers"][1],
        json!({"computer":OWNER,"name":null,"included":false,"reason":"timeout"})
    );
    assert_eq!(
        reply["computers"][2],
        json!({"computer":OTHER,"name":null,"included":true,"data_through_ms":80})
    );
    assert_eq!(daemon.requests().len(), 3);
}

#[tokio::test]
async fn fleet_analytics_deadline_covers_route_open_and_all_parts() {
    let daemon = Daemon::start(|target, request| async move {
        if target == "callosum" {
            return if open(&request) {
                Reply::Invalid
            } else {
                roster(vec![computer(OWNER, "owner", Value::Null, true, true)])
            };
        }
        if open(&request) {
            tokio::time::sleep(Duration::from_millis(850)).await;
            return Reply::Invalid;
        }
        let delay = if request["params"]["from_ms"] == 0 {
            350
        } else {
            2_300
        };
        tokio::time::sleep(Duration::from_millis(delay)).await;
        Reply::Result(json!({"windows":[],"earliest_sample_ms":null,"data_through_ms":80}))
    });
    let state = state(LOCAL);
    daemon.install(&state);
    let fleet = state.fleet_client();
    let access = fleet.access(&state).unwrap();
    let Discovery::Roster(roster) = fleet.discover(&access).await else {
        panic!("expected a roster")
    };
    let jobs = [
        (
            OWNER.into(),
            [0, 3_600_000]
                .into_iter()
                .map(|start| {
                    ops::share_read::encode(
                        ops::share_read::SharePart::Quota,
                        json!({
                            "from_ms":start,"to_ms":start + 3_600_000,"grain":"hour"
                        }),
                    )
                    .unwrap()
                })
                .collect(),
        ),
        (OTHER.into(), vec![json!({"unreachable":true})]),
    ]
    .into();
    let replies = client::fetch::<Value>(&access, &roster, jobs).await;
    assert!(matches!(replies[OWNER], Err(Failure::Timeout)));
    assert!(matches!(
        replies[OTHER],
        Err(Failure::Roster(
            astrocyte_core::fleet_runs::Reason::NotShared
        ))
    ));
    assert_eq!(
        daemon
            .requests()
            .iter()
            .filter(|(target, _)| target == "fed:owner:astrocyte")
            .count(),
        2
    );
    assert_eq!(daemon.requests().len(), 3);
}

#[test]
fn fleet_merged_size_is_refused_at_the_frame_boundary() {
    let daemon = Daemon::start(|target, request| async move {
        if open(&request) {
            return Reply::Invalid;
        }
        if target == "callosum" {
            return roster(vec![
                computer(OWNER, "owner", Value::Null, true, true),
                computer(OTHER, "other", Value::Null, true, true),
            ]);
        }
        let account = if target == "fed:owner:astrocyte" {
            "a"
        } else {
            "b"
        };
        Reply::Result(
            json!({"windows":[{"quota_provider":"claude","account":account.repeat(2_200_000),"pool":"primary",
            "buckets":[],"resets":[],"last_accepted_ms":20}],"earliest_sample_ms":20,"data_through_ms":20}),
        )
    });
    let local = state(LOCAL);
    daemon.install(&local);
    let outcome = run(&local, ops::OP_QUOTA_HISTORY, quota());
    let reply = outcome.as_ref().unwrap();
    assert!(reply["computers"]
        .as_array()
        .unwrap()
        .iter()
        .all(|computer| computer["included"] == true));
    assert_eq!(reply["windows"].as_array().unwrap().len(), 2);
    let reply_bytes = serde_json::to_vec(&json!({"result": reply})).unwrap().len();
    let method = ops::OP_QUOTA_HISTORY;
    let served =
        crate::route_reply::finish(method, crate::route_reply::from_dispatch(method, outcome));
    let subc_client_rs::HandlerOutcome::ErrorWithDetail {
        code,
        message,
        detail,
    } = served
    else {
        panic!("an oversized merged quota reply must be refused with its size");
    };
    assert_eq!(code, "reply_too_large");
    assert_eq!(
        message,
        "Read reply exceeds the frame limit; narrow the request"
    );
    assert_eq!(detail["reply_bytes"], reply_bytes);
    assert_eq!(
        detail["limit_bytes"],
        subc_protocol::MAX_DELIVERED_FRAME_LEN - subc_protocol::HEADER_LEN
    );
}
