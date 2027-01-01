use std::{collections::BTreeMap, time::Instant};

use astrocyte_core::report::fleet;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use ruzstd::encoding::{compress_to_vec, CompressionLevel};
use subc_client_rs::HandlerOutcome;

use super::*;
use crate::{packed_share, route_reply};

fn packed_params() -> Value {
    let mut share = share_params(params());
    share["pack"] = json!("zstd");
    share
}

fn serve_one(respond: impl Fn(Value) -> Reply + Send + Sync + 'static) -> Daemon {
    let respond = Arc::new(respond);
    Daemon::start(move |target, request| {
        let respond = respond.clone();
        async move {
            if open(&request) {
                Reply::Invalid
            } else if target == "callosum" {
                roster(vec![computer(OWNER, "owner", json!("Peer"), true, true)])
            } else {
                respond(request)
            }
        }
    })
}

#[test]
fn packed_worker_folders_delivers_a_share_larger_than_one_frame_and_preserves_the_merge() {
    let local = fixture();
    let peer = state(OWNER);
    // The range reply repeats the project in every day row. The merged report
    // has just one row for it, so only the peer share needs compression.
    let repo = format!("/example/{}", "repository".repeat(18_000));
    let start = params()["from_ms"].as_i64().unwrap();
    for day in 0..31 {
        seed(
            &peer,
            &format!("day-{day}"),
            start + day * DAY,
            Some(&repo),
            1,
        );
    }
    let share = share_params(params());
    let remote = dispatch_share_read(&peer, share.clone()).unwrap();
    let local_part = dispatch_share_read(&local, share).unwrap();
    let plain_bytes = serde_json::to_vec(&remote).unwrap();
    assert!(
        plain_bytes.len() > route_reply::BODY_LIMIT,
        "{}",
        plain_bytes.len()
    );

    let wanted = fleet::merge(
        &serde_json::from_value(params()).unwrap(),
        NOW,
        LOCAL,
        BTreeMap::from([
            (OWNER.into(), serde_json::from_value(remote).unwrap()),
            (LOCAL.into(), serde_json::from_value(local_part).unwrap()),
        ]),
    )
    .unwrap();

    // With credit that is in dispute, the share has one more layer and is as large.
    let mut disputed = packed_params();
    disputed["credit_conflicts"] = json!({"time_zone":"UTC","pairs":[["sample-key","2025-01"]]});
    let disputed = routed_result(&peer, disputed);
    assert!(
        disputed["packed"]["bytes"].as_u64().unwrap() > u64::try_from(plain_bytes.len()).unwrap()
    );
    let packed = routed_result(&peer, packed_params());
    assert_eq!(packed["packed"]["bytes"], plain_bytes.len());
    let daemon = serve_one(move |request| {
        assert_eq!(request["params"], packed_params());
        Reply::Result(packed.clone())
    });
    daemon.install(&local);
    let mut query = params();
    query["computers"] = json!("fleet");
    let mut actual = report(&local, query);
    for id in [LOCAL, OWNER] {
        let computer = entry(&actual, id);
        assert_eq!(computer["included"], true);
        for (key, value) in serde_json::to_value(&wanted.computers[id])
            .unwrap()
            .as_object()
            .unwrap()
        {
            assert_eq!(computer.get(key), Some(value), "{id} {key}");
        }
    }
    actual.as_object_mut().unwrap().remove("computers");
    assert_eq!(actual, serde_json::to_value(wanted.report).unwrap());
}

fn assert_peer_error(reply: Value) {
    let local = fixture();
    let daemon = serve_one(move |request| {
        assert_eq!(request["params"]["pack"], "zstd");
        Reply::Result(reply.clone())
    });
    daemon.install(&local);
    let mut query = params();
    query["computers"] = json!("fleet");
    let answer = report(&local, query);
    assert_eq!(entry(&answer, OWNER)["reason"], "error");
    assert_eq!(entry(&answer, LOCAL)["included"], true);
    assert_eq!(answer["rows"], report(&local, params())["rows"]);
    assert_eq!(
        daemon
            .requests()
            .iter()
            .filter(|(_, req)| req["method"] == ops::OP_SHARE_READ)
            .count(),
        1,
        "do not retry without pack"
    );
}

fn raw_packed(json: &[u8]) -> Value {
    json!({"packed":{
        "bytes":json.len(), "zstd":STANDARD.encode(compress_to_vec(json, CompressionLevel::Fastest))
    }})
}

fn plain_result() -> Value {
    routed_result(&fixture(), share_params(params()))
}

#[test]
fn packed_worker_folders_rejects_a_missing_wrapper() {
    assert_peer_error(plain_result());
}

#[test]
fn packed_worker_folders_rejects_extra_wrapper_members() {
    let mut reply = packed_share::pack(&plain_result()).unwrap();
    reply["figures"] = plain_result();
    assert_peer_error(reply);
}

#[test]
fn packed_worker_folders_rejects_extra_packed_members() {
    let mut reply = packed_share::pack(&plain_result()).unwrap();
    reply["packed"]["extra"] = json!(true);
    assert_peer_error(reply);
}

#[test]
fn packed_worker_folders_rejects_incorrect_length() {
    let mut reply = packed_share::pack(&plain_result()).unwrap();
    let len = reply["packed"]["bytes"].as_u64().unwrap();
    for wrong in [len - 1, len + 1] {
        reply["packed"]["bytes"] = json!(wrong);
        assert_peer_error(reply.clone());
    }
}

#[test]
fn packed_worker_folders_rejects_broken_base64() {
    assert_peer_error(json!({"packed":{"zstd":"not base64","bytes":2}}));
}

#[test]
fn packed_worker_folders_rejects_base64_without_padding() {
    let json = serde_json::to_string(&plain_result()).unwrap();
    let mut reply = (0..8)
        .map(|n| raw_packed(format!("{json}{}", " ".repeat(n)).as_bytes()))
        .find(|reply| reply["packed"]["zstd"].as_str().unwrap().ends_with('='))
        .expect("a valid base64 reply with padding");
    let base64 = reply["packed"]["zstd"].as_str().unwrap();
    reply["packed"]["zstd"] = json!(base64.trim_end_matches('='));
    assert_peer_error(reply);
}

#[test]
fn packed_worker_folders_rejects_broken_zstd() {
    assert_peer_error(json!({"packed":{"zstd":"eA==","bytes":1}}));
}

#[test]
fn packed_worker_folders_rejects_a_truncated_zstd_frame() {
    let mut reply = packed_share::pack(&plain_result()).unwrap();
    let mut zstd = STANDARD
        .decode(reply["packed"]["zstd"].as_str().unwrap())
        .unwrap();
    zstd.pop().unwrap();
    reply["packed"]["zstd"] = json!(STANDARD.encode(zstd));
    assert_peer_error(reply);
}

#[test]
fn packed_worker_folders_rejects_a_wrong_checksum() {
    let mut reply = packed_share::pack(&plain_result()).unwrap();
    let mut zstd = STANDARD
        .decode(reply["packed"]["zstd"].as_str().unwrap())
        .unwrap();
    *zstd.last_mut().unwrap() ^= 1;
    reply["packed"]["zstd"] = json!(STANDARD.encode(zstd));
    let error = packed_share::unpack::<Value>(reply.clone()).unwrap_err();
    assert_eq!(error.to_string(), "packed report checksum mismatch");
    assert_peer_error(reply);
}

#[test]
fn packed_worker_folders_rejects_trailing_compressed_data() {
    let mut reply = packed_share::pack(&plain_result()).unwrap();
    let mut zstd = STANDARD
        .decode(reply["packed"]["zstd"].as_str().unwrap())
        .unwrap();
    zstd.extend(compress_to_vec(
        b"false".as_slice(),
        CompressionLevel::Fastest,
    ));
    reply["packed"]["zstd"] = json!(STANDARD.encode(zstd));
    assert_peer_error(reply);
}

#[test]
fn packed_worker_folders_rejects_trailing_json_data() {
    let json = serde_json::to_string(&plain_result()).unwrap() + "false";
    assert_peer_error(raw_packed(json.as_bytes()));
}

#[test]
fn packed_worker_folders_rejects_invalid_json() {
    assert_peer_error(raw_packed(b"{"));
}

#[test]
fn packed_worker_folders_rejects_json_of_the_wrong_part_shape() {
    assert_peer_error(raw_packed(br#"{"windows":[]}"#));
}

#[test]
fn packed_worker_folders_rejects_a_declared_length_over_64_mib() {
    let mut reply = packed_share::pack(&plain_result()).unwrap();
    reply["packed"]["bytes"] = json!(64 * 1024 * 1024 + 1);
    assert_peer_error(reply);
}

#[test]
fn packed_worker_folders_stops_a_small_expansion_over_64_mib_at_the_limit() {
    // A standard frame with a 128 KiB window and 512 full run-length blocks,
    // followed by a one-byte block. No expanded fixture needs to be allocated.
    let mut frame = vec![0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x38];
    let block = |bytes: u32, last| ((bytes << 3) | 2 | u32::from(last)).to_le_bytes();
    for _ in 0..512 {
        frame.extend_from_slice(&block(128 * 1024, false)[..3]);
        frame.push(b' ');
    }
    frame.extend_from_slice(&block(1, true)[..3]);
    frame.push(b' ');
    assert!(frame.len() < 3_000);

    for (bytes, reason) in [
        (64 * 1024 * 1024, "packed report length mismatch"),
        (64 * 1024 * 1024 + 1, "packed report exceeds 64 MiB"),
    ] {
        let reply = json!({"packed":{"zstd":STANDARD.encode(&frame),"bytes":bytes}});
        let error = packed_share::unpack::<Value>(reply.clone()).unwrap_err();
        assert_eq!(error.to_string(), reason);
        assert_peer_error(reply);
    }
}

#[test]
fn packed_worker_folders_refuses_an_oversized_packed_reply_with_its_packed_size() {
    let peer = state(OWNER);
    let mut bits = 29_u32;
    let noise: Vec<_> = (0..4 * 1024 * 1024)
        .map(|_| {
            bits ^= bits << 13;
            bits ^= bits >> 17;
            bits ^= bits << 5;
            bits.to_le_bytes()[0]
        })
        .collect();
    let root = format!("/example/{}", STANDARD.encode(noise));
    seed(&peer, "large", AT, Some(&root), 1);
    let params = packed_params();
    let packed = dispatch_share_read(&peer, params.clone()).unwrap();
    let bytes = serde_json::to_vec(&json!({"result":packed})).unwrap().len();
    assert!(bytes > route_reply::BODY_LIMIT, "{bytes}");

    let outcome = ops::share_read::dispatch_routed(&peer, params);
    let HandlerOutcome::ErrorWithDetail { code, detail, .. } =
        route_reply::finish(ops::OP_SHARE_READ, outcome)
    else {
        panic!("expected a refusal for the packed reply");
    };
    assert_eq!(code, "reply_too_large");
    assert_eq!(detail["reply_bytes"], bytes);
    assert_eq!(detail["limit_bytes"], route_reply::BODY_LIMIT);
    assert!(detail.get("packed").is_none());
}

#[test]
fn packed_worker_folders_keeps_wire_bytes_for_the_legacy_request_and_reply() {
    let local = fixture();
    let mut query = params();
    query.as_object_mut().unwrap().remove("worker_folders");
    let peer = fixture();
    let share = share_params(query.clone());
    let HandlerOutcome::Response(bytes) = ops::share_read::dispatch_routed(&peer, share) else {
        panic!("expected an ordinary response");
    };
    // Astrocyte 0.1.9 sent no `worker_folders` or packing preference. Both
    // directions retain the exact routed JSON for that request.
    assert_eq!(
        format!("{:x}", Sha256::digest(&bytes)),
        "e7fb4962593f74a3fe9add5408b6e1bacdcb23e01c5bead48e6fc22bd09c1446"
    );
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(reply["result"].get("packed").is_none());
    let daemon = serve_one(move |_| Reply::Result(reply["result"].clone()));
    daemon.install(&local);
    query["computers"] = json!("fleet");
    assert_eq!(entry(&report(&local, query), OWNER)["included"], true);
    const LEGACY: &[u8] = br#"{"method":"spend.share.read","params":{"from_ms":1735689600000,"grain":"range","grouping":["project"],"now_ms":1737028800000,"part":"report","timezone":"UTC","to_ms":1738368000000,"v":1,"where":{"origin":["cortexkit"]}}}"#;
    let remote_requests: Vec<_> = daemon
        .request_bytes()
        .into_iter()
        .filter_map(|(target, body)| (target == "fed:owner:astrocyte").then_some(body))
        .collect();
    assert_eq!(remote_requests, [LEGACY.to_vec()]);
}

#[test]
#[ignore = "synthetic month and three-month size and elapsed-time measurement"]
fn packed_worker_folders_measure_synthetic_months() {
    let peer = state(OWNER);
    let repos: Vec<_> = (0..40)
        .map(|i| format!("/example/repos/repository-{i:02}"))
        .collect();
    peer.ordered_write(|tx| {
        for repo in &repos {
            tx.execute("INSERT INTO summary_value(value) VALUES(?1)", [repo])
                .map_err(|error| error.to_string())?;
        }
        Ok(((), true))
    })
    .unwrap();
    let start = params()["from_ms"].as_i64().unwrap();
    for month in 0..3 {
        let first = start + i64::try_from(month).unwrap() * 31 * DAY;
        for (i, repo) in repos.iter().cycle().take(17_000).enumerate() {
            let path = checkout(repo, &format!("worker-{month}-{i:05}"));
            let day = i64::try_from(i % 31).unwrap();
            seed(
                &peer,
                &format!("checkout-{month}-{i}"),
                first + day * DAY,
                Some(&path),
                1,
            );
            if i < 2_000 {
                seed(
                    &peer,
                    &format!("repeat-{month}-{i}"),
                    first + (day + 1) % 31 * DAY,
                    Some(&path),
                    1,
                );
            }
        }
        for i in 0..1_000 {
            let folder = format!("/example/ordinary/folder-{i:04}");
            seed(
                &peer,
                &format!("ordinary-{month}-{i}"),
                first + (i % 31) * DAY,
                Some(&folder),
                1,
            );
        }
        if month == 1 {
            continue;
        }
        let mut share = share_params(params());
        share["to_ms"] = json!(first + 31 * DAY);
        share["now_ms"] = json!(first + 32 * DAY);
        let clock = Instant::now();
        let plain = dispatch_share_read(&peer, share.clone()).unwrap();
        let read = clock.elapsed();
        assert_eq!(plain["rows"].as_array().unwrap().len(), 2_240 * (month + 1));
        let plain_bytes = serde_json::to_vec(&json!({"result":&plain})).unwrap().len();
        let clock = Instant::now();
        let packed = packed_share::pack(&plain).unwrap();
        let pack = clock.elapsed();
        let packed_bytes = serde_json::to_vec(&json!({"result":&packed}))
            .unwrap()
            .len();
        let clock = Instant::now();
        let unpacked = packed_share::unpack::<fleet::ReportPart>(packed).unwrap();
        let unpack = clock.elapsed();
        assert_eq!(serde_json::to_value(unpacked).unwrap(), plain);
        println!("{} month(s): {plain_bytes} -> {packed_bytes} bytes; read {read:?}, pack {pack:?}, unpack {unpack:?}", month + 1);
    }
}
