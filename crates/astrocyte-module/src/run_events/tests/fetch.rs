use super::super::*;
use crate::test_support::{fake_daemon, read_peer_request, HANG_GUARD};
use serde_json::Value;
use sha2::{Digest, Sha256};
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{auth::authenticate_server, connection_file::ConnectionInfo, write_frame};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

macro_rules! vector {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/broca-run-event-module-fetch-v1/",
            $name
        ))
    };
}

const STARTED: &[u8] = vector!("astrocyte-run-started.json");
const ENDED: &[u8] = vector!("astrocyte-run-ended.json");
const UNLISTED_KIND: &[u8] = vector!("astrocyte-unlisted-kind.json");
const UNKNOWN_MODULE: &[u8] = vector!("unknown-module.json");
const STARTED_KEY: &str = "e82915cc00c5e13702e4d7961d5f8b2b338d05fc6e20f3c7fe5004ff203d520a";
const ENDED_KEY: &str = "1fc21138c644bcf83d5450166e72afce32b59afaf6819341ef9703b47264665f";
const SESSION: &str = "45be9dde76959cf166c270fdd74a4c0e";
const STARTED_DIGEST: &str = "df66439fd6b84b9fc9042a3d60fed7dfa0b2d79e1bca59678e948a6f88379c46";
const ENDED_DIGEST: &str = "b9fb82db8d661edbef1c107d84fa2c02692f033fee4c9962cea9d3c61d6702d1";

#[test]
fn pinned_broca_module_fetch_replies_match_checksums() {
    let manifest = vector!("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest)),
        "2b209cf3d618355fe959d410233f157f986dc04e8acbaa233ff0a8ca812dfc21"
    );
    let computed = [
        ("astrocyte-run-started.json", STARTED),
        ("astrocyte-run-ended.json", ENDED),
        ("astrocyte-unlisted-kind.json", UNLISTED_KIND),
        ("unknown-module.json", UNKNOWN_MODULE),
    ]
    .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
    .concat();
    assert_eq!(computed.as_bytes(), manifest);
}

#[test]
fn pinned_broca_module_fetch_found_replies_decode_exact_bodies() {
    for (reply, key, digest, seq, terminal) in [
        (STARTED, STARTED_KEY, STARTED_DIGEST, 1, None),
        (ENDED, ENDED_KEY, ENDED_DIGEST, 5, Some("completed")),
    ] {
        let claim = Claim {
            key,
            digest: digest.parse().unwrap(),
            session_ref: SESSION,
            session: None,
            run_id: "synthetic-run",
            epoch: "fixture",
            seq,
        };
        let bytes = decode_reply(reply, claim.key).unwrap();
        assert_eq!(ContentDigest::of_bytes(&bytes), claim.digest);
        let body = claim.decode_body(&bytes).unwrap();
        assert_eq!(body.at_ms, 1_797_196_567_544);
        assert_eq!(body.terminal.as_deref(), terminal);
    }
}

#[test]
fn pinned_broca_module_fetch_absent_replies_are_absent() {
    for reply in [UNLISTED_KIND, UNKNOWN_MODULE] {
        assert_eq!(decode_reply(reply, STARTED_KEY), Err("run_event_absent"));
    }
}

#[test]
fn invalid_broca_module_fetch_replies_are_unreadable() {
    for reply in [
        "not JSON",
        r#"{"state":"absent"}"#,
        r#"{"result":{"state":"refused"}}"#,
        r#"{"result":{"state":"found","jcs":"{}"}}"#,
        r#"{"result":{"state":"found","event_key":"key","jcs":{}}}"#,
    ] {
        assert_eq!(
            decode_reply(reply.as_bytes(), "key"),
            Err("run_event_unreadable_reply"),
            "{reply}"
        );
    }
}

pub(super) async fn respond(
    stream: &mut TcpStream,
    request: &Frame,
    kind: FrameType,
    bytes: Vec<u8>,
) {
    let response = Frame::build_with_version(
        request.header.ver,
        kind,
        Flags::new(false, Priority::Passive, false),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        bytes,
    )
    .unwrap();
    write_frame(stream, &response).await.unwrap();
    stream.flush().await.unwrap();
}

pub(super) async fn open_fixture_route(
    listener: &TcpListener,
    connection: &ConnectionInfo,
    channel: u16,
    module: &str,
) -> TcpStream {
    let mut stream = loop {
        let (mut stream, _) = listener.accept().await.unwrap();
        // A dropped SDK connection can cancel a reconnect before sending its
        // handshake. Only authenticated connections can open fixture routes.
        if authenticate_server(
            &mut stream,
            &connection.key,
            &connection.daemon_id,
            &connection.daemon_ver,
            HANG_GUARD,
        )
        .await
        .is_ok()
        {
            break stream;
        }
    };
    let open = read_peer_request(&mut stream).await.unwrap();
    let body: Value = serde_json::from_slice(&open.body).unwrap();
    assert_eq!(body["op"], "route.open");
    assert_eq!(
        body["target"],
        json!({"kind":"management_surface","module_id":module})
    );
    assert_eq!(
        body["identity"],
        json!({"harness":"astrocyte","session":"runs-reader"})
    );
    respond(
        &mut stream,
        &open,
        FrameType::Response,
        json!({"op":"route.open","route_channel":channel,"route_epoch":1})
            .to_string()
            .into_bytes(),
    )
    .await;
    stream
}

async fn read_fetch_request(stream: &mut TcpStream, channel: u16, event_key: &str) -> Frame {
    let request = read_peer_request(stream).await.unwrap();
    assert_eq!(request.header.channel, channel);
    assert_eq!(request.header.epoch, 1);
    assert_eq!(
        serde_json::from_slice::<Value>(&request.body).unwrap(),
        json!({"method":"run.event.get","params":{"event_key":event_key}})
    );
    request
}

#[tokio::test]
async fn broca_fetcher_first_fetch_binds_once_then_reuses_and_reopens_the_route() {
    let (listener, path, connection) = fake_daemon("broca-run-events", 41, 42);
    let listener = TcpListener::from_std(listener).unwrap();
    let fetcher = BrocaFetcher::new(Some(PeerAccess::Fixture(path.clone())));
    let (release, mut released) = tokio::sync::oneshot::channel();
    let daemon = async {
        let mut stream = open_fixture_route(&listener, &connection, 7, "broca").await;
        for (key, reply) in [
            (STARTED_KEY, STARTED),
            ("absent", UNLISTED_KIND),
            ("other", ENDED),
        ] {
            let request = read_fetch_request(&mut stream, 7, key).await;
            respond(&mut stream, &request, FrameType::Response, reply.to_vec()).await;
        }
        // Cut the connection during a request so a later fetch must open a new route.
        read_fetch_request(&mut stream, 7, ENDED_KEY).await;
        drop(stream);

        let mut reopened = open_fixture_route(&listener, &connection, 8, "broca").await;
        let request = read_fetch_request(&mut reopened, 8, ENDED_KEY).await;
        respond(&mut reopened, &request, FrameType::Response, ENDED.to_vec()).await;
        let _ = (&mut released).await;
    };
    let client = async {
        let first = fetcher.fetch(SESSION, STARTED_KEY).await.unwrap();
        assert_eq!(ContentDigest::of_bytes(&first).to_string(), STARTED_DIGEST);
        assert_eq!(
            fetcher.fetch("another-session", "absent").await,
            Err("run_event_absent")
        );
        assert_eq!(
            fetcher.fetch(SESSION, "other").await,
            Err("run_event_key_mismatch")
        );
        assert_eq!(
            fetcher.fetch(SESSION, ENDED_KEY).await,
            Err("run_event_fetch_unavailable")
        );
        let last = fetcher.fetch(SESSION, ENDED_KEY).await.unwrap();
        assert_eq!(ContentDigest::of_bytes(&last).to_string(), ENDED_DIGEST);
        let _ = release.send(());
    };
    let outcome = time::timeout(HANG_GUARD, async { tokio::join!(daemon, client) }).await;
    std::fs::remove_file(path).unwrap();
    outcome.expect("Model Runner route fixture did not finish");
}
