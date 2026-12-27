use super::fetch::{open_fixture_route, respond};
use super::*;
use crate::ops::{dispatch_with_clock, OP_RUNS_LIST};
use crate::test_support::{fake_daemon, read_peer_request, HANG_GUARD};
use serde_json::Value;
use sha2::{Digest, Sha256};
use subc_protocol::FrameType;
use tokio::net::TcpListener;

macro_rules! vector {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/thalamus-turn-event-fetch-v1/",
            $name
        ))
    };
}

const STARTED: &[u8] = vector!("turn-started.json");
const ENDED: &[u8] = vector!("turn-ended.json");
const UNLISTED_MODULE: &[u8] = vector!("unlisted-module.json");
const UNLISTED_KIND: &[u8] = vector!("unlisted-kind.json");
const SESSION: &str = "1e9db6019be00d4ecb6da22d32891c31";
const TURN: &str = "885a12cc5519657cbe54302d55f78db2";
const START_KEY: &str = "1e9db6019be00d4ecb6da22d32891c31:turn_started:1";
const END_KEY: &str = "1e9db6019be00d4ecb6da22d32891c31:turn_ended:2";
const ABSENT_KEY: &str = "1e9db6019be00d4ecb6da22d32891c31:turn_ended:3";
const START_DIGEST: &str = "19e1663411399a8a0642fb4af680527fbec921d24de8ba3889601bdbcdc77ee2";
const END_DIGEST: &str = "45ebef521a5c096bdf89821cbbb535dd30d570dd60f5fefe39e5f2698fedf5e4";

#[test]
fn pinned_thalamus_turn_replies_match_checksums() {
    let manifest = vector!("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest)),
        "d0f0882053915202aaaabb155275421b4dbaca3ea40587493b34646b89fb7d07"
    );
    let computed = std::str::from_utf8(manifest)
        .unwrap()
        .lines()
        .map(|line| {
            let (_, name) = line.split_once("  ").unwrap();
            let bytes = match name {
                "turn-started.json" => STARTED,
                "turn-ended.json" => ENDED,
                "unlisted-module.json" => UNLISTED_MODULE,
                "unlisted-kind.json" => UNLISTED_KIND,
                _ => panic!("unexpected capture: {name}"),
            };
            format!("{:x}  {name}\n", Sha256::digest(bytes))
        })
        .collect::<String>();
    assert_eq!(computed.as_bytes(), manifest);
    assert_eq!(UNLISTED_MODULE, UNLISTED_KIND);
}

fn turn_claim(subject: &str, key: &str, digest: &str) -> SampleClaim {
    SampleClaim {
        event_key: key.into(),
        headers: BTreeMap::from([
            ("session_ref".into(), SESSION.into()),
            ("agent".into(), "demo-agent".into()),
        ]),
        sha256: digest.into(),
        subject: subject.into(),
    }
}

fn stored_turns(state: &SharedState) -> Vec<(String, Vec<u8>)> {
    state
        .with_conn(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT json_array(event_key,kind,turn_id,session_ref,harness,epoch,seq,at_ms,
                        terminal,run_id,session,budget_run_id),body FROM run_event WHERE runner='thalamus' ORDER BY seq",
                )
                .unwrap();
            Ok(stmt
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap())
        })
        .unwrap()
}

fn assert_turn_lifecycle(state: &SharedState, status: &str) -> Value {
    let list = dispatch_with_clock(
        state,
        OP_RUNS_LIST,
        json!({"v":2,"from_ms":900,"to_ms":1600,"where":{"runner":[{"runner":"thalamus"}]}}),
        || 1_600,
    )
    .unwrap();
    let rows = list["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(
        row["key"]["id"],
        json!({"runner":"thalamus","turn_id":TURN})
    );
    assert_eq!(row["start_source"], "runner");
    assert_eq!(row["status"], status);
    row["key"].clone()
}

#[tokio::test]
async fn thalamus_turn_notices_record_exact_bodies_and_share_the_runs_durable() {
    let Some(bus) = Bus::new().await else { return };
    let state = test_state();
    state.identify_budget_computer(Some(
        subc_protocol::MachineId::parse("00000000000000000000000000000001").unwrap(),
    ));
    bus.create_stream(&[RUNS_DURABLE]).await;
    let runs = bus.runs().await;
    let samples = load_samples();
    let broca = RecordingFetcher::new(&samples);

    let (listener, path, connection) = fake_daemon("thalamus-turn-events", 43, 44);
    let listener = TcpListener::from_std(listener).unwrap();
    let thalamus = ThalamusFetcher::new(Some(PeerAccess::Fixture(path.clone())));
    let (release, released) = tokio::sync::oneshot::channel();
    let daemon = async {
        let mut stream = open_fixture_route(&listener, &connection, 7, "thalamus-harness").await;
        let mut replies = vec![
            (START_KEY, "turn_started", FrameType::Response, STARTED),
            (END_KEY, "turn_ended", FrameType::Response, ENDED),
        ];
        replies.extend((0..LAST_DELIVERY).map(|attempt| {
            let bytes = if attempt % 2 == 0 {
                UNLISTED_MODULE
            } else {
                UNLISTED_KIND
            };
            (ABSENT_KEY, "turn_ended", FrameType::Error, bytes)
        }));
        for (key, name, kind, bytes) in replies {
            let request = read_peer_request(&mut stream).await.unwrap();
            assert_eq!(request.header.channel, 7);
            assert_eq!(request.header.epoch, 1);
            assert_eq!(
                serde_json::from_slice::<Value>(&request.body).unwrap(),
                json!({"method":"events_get","params":{"event_key":key,"event_name":name,"version":1}})
            );
            respond(&mut stream, &request, kind, bytes.to_vec()).await;
        }
        let _ = released.await;
    };
    let client = async {
        let nats = bus.connection.client();
        let tick = || pull_once(&state, &nats, &runs, &bus.subjects, &broca, &thalamus);
        bus.publish(&turn_claim(
            &bus.subjects.turn_started,
            START_KEY,
            START_DIGEST,
        ))
        .await;
        assert_eq!(tick().await.unwrap(), Duration::ZERO);
        let after_start = stored_turns(&state);
        assert_eq!(
            after_start.len(),
            1,
            "the first fetch must record the turn start"
        );
        assert_eq!(tick().await.unwrap(), IDLE_POLL);
        let key = assert_turn_lifecycle(&state, "running");

        bus.publish(&samples[0].claim_check).await;
        let mut ended = turn_claim(&bus.subjects.turn_ended, END_KEY, END_DIGEST);
        ended.headers.insert("run_id".into(), "budget-run".into());
        bus.publish(&ended).await;
        assert_eq!(tick().await.unwrap(), Duration::ZERO);
        assert_eq!(tick().await.unwrap(), Duration::ZERO);
        assert_eq!(assert_turn_lifecycle(&state, "succeeded"), key);
        assert_eq!(broca.calls.lock().unwrap().len(), 1);
        let broca_bytes = state
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT body FROM run_event WHERE runner='broca'",
                    [],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .map_err(|error| error.to_string())
            })
            .unwrap();
        assert_eq!(broca_bytes, samples[0].run_event_get.jcs.as_bytes());

        let stored = stored_turns(&state);
        assert_eq!(stored.len(), 2);
        for ((columns, bytes), (expected, reply, digest)) in stored.iter().zip([
            (
                json!([
                    START_KEY, "started", TURN, SESSION, "pi", "1", 1, 1000, null, null, null, null
                ]),
                STARTED,
                START_DIGEST,
            ),
            (
                json!([
                    END_KEY,
                    "ended",
                    TURN,
                    SESSION,
                    "pi",
                    "1",
                    2,
                    1500,
                    "completed",
                    null,
                    null,
                    "budget-run"
                ]),
                ENDED,
                END_DIGEST,
            ),
        ]) {
            assert_eq!(serde_json::from_str::<Value>(columns).unwrap(), expected);
            let captured: Value = serde_json::from_slice(reply).unwrap();
            assert_eq!(
                bytes,
                captured["result"]["body"].as_str().unwrap().as_bytes()
            );
            assert_eq!(ContentDigest::of_bytes(bytes).to_string(), digest);
        }

        bus.publish(&turn_claim(
            &bus.subjects.turn_ended,
            ABSENT_KEY,
            END_DIGEST,
        ))
        .await;
        loop {
            let delay = tick().await.unwrap();
            if delay == IDLE_POLL {
                break;
            }
            assert_eq!(stored_turns(&state), stored);
            time::sleep(delay).await;
        }
        assert_eq!(stored_turns(&state), stored);
        assert_eq!(
            evidence(&state),
            [(
                format!("{}:4", bus.stream_name()),
                "run_event_absent".into()
            )]
        );
        assert_eq!(runs.get_info().await.unwrap().num_ack_pending, 0);
        let _ = release.send(());
    };
    let outcome = time::timeout(HANG_GUARD, async { tokio::join!(daemon, client) }).await;
    std::fs::remove_file(path).unwrap();
    outcome.expect("Thalamus turn reader did not finish");
}
