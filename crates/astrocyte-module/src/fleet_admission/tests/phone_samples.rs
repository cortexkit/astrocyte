use super::*;
use crate::test_support::{computer, roster, seed_run, FleetDaemon, FleetReply};
use sha2::{Digest, Sha256};
use std::{
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

const CHANNEL: u16 = 5;
const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
const NOW: i64 = 3 * DAY;
const LOCAL_RUN: &str = "synthetic-local-run";
const PEER_RUN: &str = "synthetic-peer-run";
const DEVICE_FINGERPRINT: &str = "11111111111111111111111111111111";

struct RelayedFleet {
    local: ServingRoute,
    state: SharedState,
    fleet: FleetDaemon,
    peer: Arc<tokio::sync::Mutex<ServingRoute>>,
    _peer_outbound: FleetDaemon,
    peer_called_out: Arc<AtomicBool>,
}

impl RelayedFleet {
    async fn start(device: &str, class: FederatedPeerClass) -> Self {
        let state = test_state();
        state.set_dispatch_now_for_test(NOW);
        seed_run(&state, LOCAL_RUN, 30);

        let peer_state = test_state();
        seed_run(&peer_state, PEER_RUN, 20);
        peer_state
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO window_sample(provider,account_ref,pool_key,fetched_at_instant,
                        used_percent,window_minutes,resets_at) VALUES
                        ('claude','synthetic-quota-account','primary',20000000,45,300,'1970-01-01T05:00:00Z')",
                    [],
                )
                .unwrap();
                Ok(())
            })
            .unwrap();
        let peer_called_out = Arc::new(AtomicBool::new(false));
        let called_out = Arc::clone(&peer_called_out);
        let peer_outbound = FleetDaemon::start(move |_, _| {
            called_out.store(true, Ordering::SeqCst);
            async {
                FleetReply::Refusal("not_permitted", "A share read should not make peer calls")
            }
        });
        peer_outbound.install(&peer_state);
        let mut peer = ServingRoute::start_with(peer_state, PEER_BOX).await;
        peer.bind(
            CHANNEL,
            reserved("callosum"),
            &format!("fed-computer:{PEER_FINGERPRINT}"),
            Some(FederatedPeerClass::Computer),
            false,
        )
        .await;
        let peer = Arc::new(tokio::sync::Mutex::new(peer));
        let share_route = Arc::clone(&peer);
        let fleet = FleetDaemon::start(move |target, request| {
            let share_route = Arc::clone(&share_route);
            async move {
                if target == "callosum" {
                    if request["op"] == "route.open" {
                        return FleetReply::Invalid;
                    }
                    assert_eq!(request["method"], "callosum.remote_providers_read");
                    return roster(vec![computer(
                        PEER_BOX,
                        PEER_FINGERPRINT,
                        json!("Paired computer"),
                        true,
                        true,
                    )]);
                }
                assert_eq!(target, format!("fed:{PEER_FINGERPRINT}:astrocyte"));
                if request["op"] == "route.open" {
                    return FleetReply::Invalid;
                }
                assert_eq!(request["method"], ops::OP_SHARE_READ);
                assert!(request["params"].get("computers").is_none());
                let reply = share_route
                    .lock()
                    .await
                    .raw(CHANNEL, &serde_json::to_vec(&request).unwrap())
                    .await;
                let body = response_body(&reply, ops::OP_SHARE_READ);
                FleetReply::Result(body["result"].clone())
            }
        });
        fleet.install(&state);
        let mut local = ServingRoute::start_with(state.clone(), LOCAL_BOX).await;
        local
            .bind(
                CHANNEL,
                reserved("callosum"),
                &format!("fed-{device}:{DEVICE_FINGERPRINT}"),
                Some(class),
                false,
            )
            .await;
        Self {
            local,
            state,
            fleet,
            peer,
            _peer_outbound: peer_outbound,
            peer_called_out,
        }
    }

    async fn query(&mut self, method: &str, params: Value) -> Value {
        let request = json!({"method":method,"params":params});
        let reply = self
            .local
            .raw(CHANNEL, &serde_json::to_vec(&request).unwrap())
            .await;
        json!({"request":request,"reply":response_body(&reply, method)})
    }

    async fn merged_report(&mut self) -> Value {
        let exchange = self
            .query(
                ops::OP_REPORT,
                json!({"computers":"fleet","grouping":["model"],"grain":"day","timezone":"UTC","from_ms":0,"to_ms":DAY}),
            )
            .await;
        let reply = &exchange["reply"]["result"];
        let computers = reply["computers"].as_array().unwrap();
        assert_eq!(computers.len(), 2);
        for (entry, id) in computers.iter().zip([LOCAL_BOX, PEER_BOX]) {
            assert_eq!(entry["computer"], id);
            assert_eq!(entry["included"], true);
            assert_eq!(entry["totals"][0]["events_total"], 1);
        }
        assert_eq!(reply["rows"][0]["model"], "fixture-model");
        assert_eq!(reply["rows"][0]["events_total"], 2);
        let calls = self.fleet.requests();
        let [(discovery, _), (target, share)] = calls.as_slice() else {
            panic!("expected one discovery and one peer share read: {calls:?}");
        };
        assert_eq!(discovery, "callosum");
        assert_eq!(target, &format!("fed:{PEER_FINGERPRINT}:astrocyte"));
        assert_eq!(share["method"], ops::OP_SHARE_READ);
        assert_eq!(share["params"]["part"], "report");
        exchange
    }

    async fn watch_notice(&mut self) -> Value {
        let request = json!({"method":ops::OP_RUNS_SUBSCRIBE,"params":{"v":2}});
        let corr = 101;
        let mut frame = route_frame(
            FrameType::Request,
            CHANNEL,
            1,
            corr,
            serde_json::to_vec(&request).unwrap(),
        );
        frame.header.flags.0 |= subc_protocol::FLAG_SUBSCRIPTION;
        send(&mut self.local.stream, frame).await;
        timeout(HANG_GUARD, async {
            while self.state.runs_subscriptions_for_test() != 1 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the phone's Runs watch was not opened");
        seed_run(&self.state, "synthetic-watch-change", 50);
        let notice = self.local.reply(CHANNEL, corr).await;
        assert_eq!(notice.header.ty, FrameType::StreamData);
        let body: Value = serde_json::from_slice(&notice.body).unwrap();
        assert!(body["cursor"].as_str().unwrap().starts_with("runs2:"));
        assert!(body["revision"].as_i64().unwrap() > 0);
        send(
            &mut self.local.stream,
            route_frame(FrameType::Cancel, CHANNEL, 1, corr, Vec::new()),
        )
        .await;
        assert_refused(
            &self.local.reply(CHANNEL, corr).await,
            "cancelled",
            "the phone can close the watch",
        );
        json!({"request":request,"reply_type":"stream_data","reply":body})
    }

    async fn finish(self) {
        self.local.finish().await;
        drop(self.fleet);
        let peer = Arc::into_inner(self.peer).expect("fleet daemon released the share route");
        peer.into_inner().finish().await;
        assert!(
            !self.peer_called_out.load(Ordering::SeqCst),
            "the peer must answer share reads from its ledger without fleet discovery or fan-out"
        );
    }
}

fn response_body(reply: &Frame, method: &str) -> Value {
    assert_eq!(
        reply.header.ty,
        FrameType::Response,
        "{method}: {}",
        String::from_utf8_lossy(&reply.body)
    );
    serde_json::from_slice(&reply.body).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn fleet_report_served_to_paired_app_routes() {
    let mut fleet = RelayedFleet::start("app", FederatedPeerClass::App).await;
    fleet.merged_report().await;
    assert_fleet_runs_need_v2(&mut fleet.local, CHANNEL).await;
    fleet.finish().await;
}

fn run_key(computer: &str, run: &str) -> Value {
    json!({"computer":computer,"kind":"run","id":{"runner":"broca","run_id":run}})
}

#[tokio::test(flavor = "multi_thread")]
async fn analytics_phone_samples_match_served_handlers_and_sha256sums() {
    let mut fleet = RelayedFleet::start("phone", FederatedPeerClass::Phone).await;
    let mut report = fleet.merged_report().await;
    // Keep the published phone fixture on its original report shape.
    assert!(report["reply"]["result"]
        .as_object_mut()
        .unwrap()
        .remove("first_recorded_ms")
        .is_some_and(|date| date.is_i64()));
    assert_fleet_runs_need_v2(&mut fleet.local, CHANNEL).await;
    let quota = fleet
        .query(
            ops::OP_QUOTA_HISTORY,
            json!({"computers":"fleet","from_ms":0,"to_ms":HOUR,"grain":"hour"}),
        )
        .await;
    let window = &quota["reply"]["result"]["windows"][0];
    assert_eq!(window["computer"], PEER_BOX);
    assert_eq!(window["buckets"][0]["used_percent_max"], json!(45.0));
    let multiplier = fleet
        .query(ops::OP_MULTIPLIER_REPORT, json!({"from_ms":0,"to_ms":DAY}))
        .await;
    assert_eq!(
        multiplier["reply"]["result"],
        json!({"latest":[],"series":[]})
    );
    let list = fleet
        .query(
            ops::OP_RUNS_LIST,
            json!({"v":2,"computers":"fleet","from_ms":0,"to_ms":HOUR}),
        )
        .await;
    let runs = &list["reply"]["result"];
    assert_eq!(runs["totals"]["executions"], 2);
    assert_eq!(runs["rows"][0]["key"], run_key(LOCAL_BOX, LOCAL_RUN));
    assert_eq!(runs["rows"][1]["key"], run_key(PEER_BOX, PEER_RUN));
    let rows = fleet
        .query(
            ops::OP_RUNS_ROWS,
            json!({"v":2,"keys":[run_key(LOCAL_BOX, LOCAL_RUN)],"from_ms":0,"to_ms":HOUR}),
        )
        .await;
    assert_eq!(
        rows["reply"]["result"]["rows"][0]["key"],
        run_key(LOCAL_BOX, LOCAL_RUN)
    );
    let detail = fleet
        .query(
            ops::OP_RUNS_DETAIL,
            json!({"v":2,"computers":"fleet","key":run_key(PEER_BOX, PEER_RUN)}),
        )
        .await;
    assert_eq!(
        detail["reply"]["result"]["row"]["key"],
        run_key(PEER_BOX, PEER_RUN)
    );
    assert_eq!(
        detail["reply"]["result"]["items"].as_array().unwrap().len(),
        1
    );
    let mut notice = fleet.watch_notice().await;
    // The cursor is opaque. Its fourth part follows the figures' watermark, but
    // the published fixture was recorded when that part was zero here.
    let cursor = notice["reply"]["cursor"].as_str().unwrap().to_owned();
    let mut parts: Vec<_> = cursor.split(':').collect();
    assert_eq!(parts.len(), 5, "{cursor}");
    parts[3] = "0000000000000000";
    notice["reply"]["cursor"] = json!(parts.join(":"));
    fleet.finish().await;

    check_samples(json!({
        "caller":{"principal":"reserved:callosum","harness":format!("fed-phone:{DEVICE_FINGERPRINT}")},
        "exchanges":[report, quota, multiplier, list, rows, detail, notice]
    }));
}

fn check_samples(samples: Value) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("test-vectors")
        .join("analytics-phone-v1");
    let readme = std::fs::read(dir.join("README.md")).unwrap();
    let mut bytes = serde_json::to_vec_pretty(&samples).unwrap();
    bytes.push(b'\n');
    let hashes = format!(
        "{:x}  cases.json\n{:x}  README.md\n",
        Sha256::digest(&bytes),
        Sha256::digest(&readme)
    );
    if let Some(output) = std::env::var_os("ASTROCYTE_EXPORT_PHONE_SAMPLES") {
        let output = Path::new(&output);
        std::fs::create_dir_all(output).unwrap();
        std::fs::write(output.join("cases.json"), bytes).unwrap();
        std::fs::write(output.join("SHA256SUMS"), hashes).unwrap();
    } else {
        assert_eq!(std::fs::read(dir.join("cases.json")).unwrap(), bytes);
        assert_eq!(
            std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
            hashes
        );
    }
}
